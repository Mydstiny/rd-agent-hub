use futures_util::{SinkExt, StreamExt};
use hub_adapters::codex::CodexAdapter;
use hub_adapters::testing::fake_proc::FakeProcessSpawner;
use hub_core::paths::HubPaths;
use hub_core::pki::{extract_first_cert_der, extract_private_key_der};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_proto::{DeviceKind, PairRequest, PairResponse};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, ServerName};
use serde_json::{Value, json};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use ulid::Ulid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("rdhub-m3-core-{prefix}-{}", Ulid::new()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn gen_csr(cn: &str) -> (KeyPair, String) {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    let pem = params.serialize_request(&key).unwrap().pem().unwrap();
    (key, pem)
}

fn build_client_tls(ca_der: &[u8], id: Option<(&str, &KeyPair)>) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(ca_der.to_vec())).unwrap();
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots);
    let cfg = match id {
        Some((cert_pem, key)) => {
            let cert_der = extract_first_cert_der(cert_pem).unwrap();
            let key_der = extract_private_key_der(&key.serialize_pem()).unwrap();
            builder
                .with_client_auth_cert(vec![CertificateDer::from(cert_der)], key_der)
                .unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    Arc::new(cfg)
}

async fn tls_post(
    addr: SocketAddr,
    server_name: &str,
    tls_cfg: Arc<rustls::ClientConfig>,
    path: &str,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(server_name.to_string()).unwrap();
    let mut stream = TlsConnector::from(tls_cfg).connect(sni, tcp).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {server_name}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.flush().await.unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw).await;
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status: u16 = String::from_utf8_lossy(&raw[..sep])
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, raw[sep + 4..].to_vec())
}

#[tokio::test]
async fn hub_runtime_routes_ws_session_through_fixture_backed_codex_adapter() {
    let tmp = TempDir::new("ws-codex");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let proj_dir = root_dir.join("demo-proj");
    fs::create_dir_all(&proj_dir).unwrap();

    let codex_fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("hub-adapters/tests/fixtures/codex_session.ndjson");
    let spawner = FakeProcessSpawner::from_fixture_file(&codex_fixture).unwrap();
    let codex_adapter = Arc::new(CodexAdapter::with_spawner(
        spawner,
        PathBuf::from("/fake/codex"),
        None,
    ));

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![codex_adapter],
    )
    .await
    .unwrap();
    rt.add_root(&root_dir).unwrap();

    // Verify all real harness adapters are registered in HubRuntime!
    let reports = rt.doctor_reports();
    assert!(reports.len() >= 6);
    for expected in ["codex", "claude", "pi", "agy", "dsh", "workbuddy"] {
        let rep = reports
            .iter()
            .find(|r| serde_json::to_value(r.id).unwrap() == json!(expected))
            .expect("harness must be in doctor reports");
        assert!(
            rep.adapter_registered,
            "adapter for {expected} must be registered"
        );
    }

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();

    // Pair + connect mTLS WS
    let invite = rt.create_pair_invite().unwrap();
    let (key, csr) = gen_csr("M3Phone");
    let body = serde_json::to_vec(&PairRequest {
        code: invite.payload.k,
        csr,
        name: "M3Phone".to_string(),
        kind: DeviceKind::Phone,
    })
    .unwrap();
    let (st, resp_bytes) = tls_post(
        server.local_addr,
        rt.pki.server_name(),
        build_client_tls(rt.pki.ca_der(), None),
        "/v2/pair",
        &body,
    )
    .await;
    assert_eq!(st, 200);
    let pair: PairResponse = serde_json::from_slice(&resp_bytes).unwrap();

    let tls_auth = build_client_tls(rt.pki.ca_der(), Some((&pair.certificate, &key)));
    let tcp = TcpStream::connect(server.local_addr).await.unwrap();
    let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
    let tls_stream = TlsConnector::from(tls_auth)
        .connect(sni, tcp)
        .await
        .unwrap();
    let (mut ws, _) = tokio_tungstenite::client_async(
        format!("wss://{}/v2/ws", rt.pki.server_name()),
        tls_stream,
    )
    .await
    .unwrap();

    let mut events = Vec::new();
    let rpc = async |ws: &mut tokio_tungstenite::WebSocketStream<_>,
                     events: &mut Vec<Value>,
                     method: &str,
                     params: Value,
                     op: Option<&str>|
           -> Value {
        let id = Ulid::new().to_string();
        let mut frame = json!({ "t": "req", "id": id, "m": method, "p": params });
        if let Some(o) = op {
            frame["op"] = json!(o);
        }
        ws.send(WsMessage::Text(frame.to_string().into()))
            .await
            .unwrap();
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let WsMessage::Text(txt) = msg {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                if v["t"] == "ev" {
                    events.push(v);
                } else if v["t"] == "res" && v["id"] == id {
                    return v;
                }
            }
        }
    };

    assert_eq!(
        rpc(
            &mut ws,
            &mut events,
            "hub.hello",
            json!({
                "protocol": { "min": 2, "max": 2 },
                "client": { "app": "m3-test", "version": "1.0", "device": "Phone", "locale": "en-US" }
            }),
            None,
        )
        .await["ok"],
        true
    );

    let create_res = rpc(
        &mut ws,
        &mut events,
        "session.create",
        json!({ "harness": "codex", "root": root_dir, "path": "demo-proj" }),
        Some("op_cdx_create"),
    )
    .await;
    assert_eq!(
        create_res["ok"], true,
        "session.create failed: {create_res}"
    );
    let sid = create_res["r"]["sid"].as_str().unwrap().to_string();

    assert_eq!(
        rpc(
            &mut ws,
            &mut events,
            "session.watch",
            json!({ "sids": [&sid] }),
            None,
        )
        .await["ok"],
        true
    );

    let send_res = rpc(
        &mut ws,
        &mut events,
        "turn.send",
        json!({ "sid": sid, "input": { "text": "Run tests" }, "when": "now" }),
        Some("op_cdx_send"),
    )
    .await;
    assert_eq!(send_res["ok"], true);

    // Wait for approval.pending -> answer allow -> wait for question -> answer -> wait for turn.completed
    let mut approval_id = None;
    let mut question_id = None;
    let mut turn_done = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !turn_done {
        // Drain any buffered events first
        let batch: Vec<Value> = std::mem::take(&mut events);
        for ev in batch {
            if ev["k"] == "approval.pending"
                && ev["d"]["item"]["kind"] == "approval"
                && approval_id.is_none()
            {
                let aid = ev["d"]["item"]["approvalId"].as_str().unwrap().to_string();
                approval_id = Some(aid.clone());
                let res = rpc(
                    &mut ws,
                    &mut events,
                    "approval.answer",
                    json!({ "sid": sid, "approvalId": aid, "decision": "allow" }),
                    Some("op_cdx_apr"),
                )
                .await;
                assert_eq!(res["ok"], true, "approval.answer failed: {res}");
            } else if ev["k"] == "approval.pending"
                && ev["d"]["item"]["kind"] == "question"
                && question_id.is_none()
            {
                let qid = ev["d"]["item"]["questionId"].as_str().unwrap().to_string();
                question_id = Some(qid.clone());
                let res = rpc(
                    &mut ws,
                    &mut events,
                    "question.answer",
                    json!({
                        "sid": sid,
                        "questionId": qid,
                        "answers": { "target": { "options": ["debug"] } }
                    }),
                    Some("op_cdx_q"),
                )
                .await;
                assert_eq!(res["ok"], true, "question.answer failed: {res}");
            } else if ev["k"] == "turn.completed" {
                turn_done = true;
            }
        }
        if turn_done {
            break;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let msg = tokio::time::timeout(rem, ws.next())
            .await
            .expect("ws event timeout")
            .unwrap()
            .unwrap();
        if let WsMessage::Text(txt) = msg {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            if v["t"] == "ev" {
                events.push(v);
            }
        }
    }

    assert!(approval_id.is_some());
    assert!(question_id.is_some());

    // Read persisted session items & quota back from SQLite!
    let read_res = rpc(
        &mut ws,
        &mut events,
        "session.read",
        json!({ "sid": sid }),
        None,
    )
    .await;
    assert_eq!(read_res["ok"], true);
    let items = read_res["r"]["items"].as_array().unwrap();
    assert!(
        items
            .iter()
            .any(|it| it["kind"] == "assistant" && it["text"] == "All checks passed."),
        "persisted session must contain final Codex assistant message"
    );

    let quota_res = rpc(
        &mut ws,
        &mut events,
        "quota.read",
        json!({ "harness": "codex" }),
        None,
    )
    .await;
    assert_eq!(quota_res["ok"], true);
    assert_eq!(quota_res["r"]["quotas"][0]["state"], "ok");

    server.shutdown().await;
}
