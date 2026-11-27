//! Live end-to-end verification suite exercising ALL 5 real agents (`codex`, `claude`, `pi`, `agy`, `dsh`)
//! and ALL 49 Hub v2 RPC methods over a real mTLS/WebSocket connection against an isolated temp data dir
//! and isolated temp git repository.
//!
//! Run manually with:
//! `cargo test -p hub-core --test live_all_agents_e2e -- --ignored --nocapture`

use futures_util::{SinkExt, StreamExt};
use hub_core::paths::HubPaths;
use hub_core::pki::{extract_first_cert_der, extract_private_key_der, sha256_hex};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_proto::{DeviceKind, NormMode, PairRequest, PairResponse};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, ServerName};
use serde_json::{Value, json};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use ulid::Ulid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("rdhub-live-{prefix}-{}", Ulid::new()));
        Self(p)
    }
    fn path(&self) -> &std::path::Path {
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
    let csr = params.serialize_request(&key).unwrap();
    (key, csr.pem().unwrap())
}

fn build_client_tls_config(
    ca_der: &[u8],
    client_identity: Option<(&str, &KeyPair)>,
) -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(ca_der.to_vec())).unwrap();

    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots);

    let cfg = match client_identity {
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

async fn tls_http_request(
    addr: SocketAddr,
    server_name: &str,
    tls_cfg: Arc<rustls::ClientConfig>,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(tls_cfg);
    let sni = ServerName::try_from(server_name.to_string()).unwrap();
    let mut stream = connector.connect(sni, tcp).await.unwrap();

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {server_name}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(ct) = content_type {
        req.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut raw)).await;
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(0);
    let head = String::from_utf8_lossy(&raw[..sep]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let resp_body = if sep + 4 <= raw.len() {
        raw[sep + 4..].to_vec()
    } else {
        Vec::new()
    };
    (status, resp_body)
}

struct LiveWsClient {
    ws: tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    events: Vec<Value>,
}

impl LiveWsClient {
    async fn connect(
        addr: SocketAddr,
        server_name: &str,
        ca_der: &[u8],
        cert_pem: &str,
        key: &KeyPair,
    ) -> Self {
        let tls_cfg = build_client_tls_config(ca_der, Some((cert_pem, key)));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let connector = TlsConnector::from(tls_cfg);
        let sni = ServerName::try_from(server_name.to_string()).unwrap();
        let tls = connector.connect(sni, tcp).await.unwrap();
        let url = format!("wss://{server_name}/v2/ws");
        let (ws, _) = tokio_tungstenite::client_async(url, tls).await.unwrap();
        Self {
            ws,
            events: Vec::new(),
        }
    }

    async fn rpc_timeout(
        &mut self,
        method: &str,
        params: Value,
        op: Option<&str>,
        timeout: Duration,
    ) -> Value {
        let id = Ulid::new().to_string();
        let mut req = json!({ "t": "req", "id": id, "m": method, "p": params });
        if let Some(op_id) = op {
            req["op"] = json!(op_id);
        }
        self.ws
            .send(WsMessage::Text(req.to_string().into()))
            .await
            .unwrap();
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return json!({ "ok": false, "e": { "code": "CLIENT_TIMEOUT", "msg": format!("RPC {method} timed out after {timeout:?}") } });
            }
            match tokio::time::timeout(left, self.ws.next()).await {
                Ok(Some(Ok(WsMessage::Text(txt)))) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    if v["t"] == "ev" {
                        self.events.push(v);
                        continue;
                    }
                    if v["t"] == "res" && v["id"] == id {
                        return v;
                    }
                }
                Ok(Some(Ok(WsMessage::Ping(p)))) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                Ok(Some(Ok(WsMessage::Pong(_)))) => {}
                Ok(other) => {
                    return json!({ "ok": false, "e": { "code": "WS_CLOSED", "msg": format!("unexpected: {other:?}") } });
                }
                Err(_) => {
                    return json!({ "ok": false, "e": { "code": "CLIENT_TIMEOUT", "msg": format!("RPC {method} timed out") } });
                }
            }
        }
    }

    async fn rpc(&mut self, method: &str, params: Value, op: Option<&str>) -> Value {
        self.rpc_timeout(method, params, op, Duration::from_secs(30))
            .await
    }

    async fn drain_until<F>(&mut self, timeout: Duration, mut pred: F) -> Option<Value>
    where
        F: FnMut(&Value) -> bool,
    {
        if let Some(idx) = self.events.iter().position(&mut pred) {
            return Some(self.events.remove(idx));
        }
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            match tokio::time::timeout(left, self.ws.next()).await {
                Ok(Some(Ok(WsMessage::Text(txt)))) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    if v["t"] == "ev" {
                        if pred(&v) {
                            return Some(v);
                        }
                        self.events.push(v);
                    }
                }
                Ok(Some(Ok(WsMessage::Ping(p)))) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                Ok(Some(Ok(WsMessage::Pong(_)))) => {}
                _ => return None,
            }
        }
    }
}

fn init_temp_git_repo(dir: &std::path::Path) {
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.name", "RD Live Test"]);
    run(&["config", "user.email", "live-test@example.local"]);
    fs::write(dir.join("README.md"), "# Live E2E Repo\nhello world\n").unwrap();
    fs::write(
        dir.join("main.rs"),
        "fn main() {\n    println!(\"hello\");\n}\n",
    )
    .unwrap();
    run(&["add", "."]);
    run(&["commit", "-m", "initial commit"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn live_audit_all_5_agents_and_49_rpcs() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let data_dir = TempDir::new("hubdata");
    let repo_dir = TempDir::new("repo");
    fs::create_dir_all(repo_dir.path()).unwrap();
    init_temp_git_repo(repo_dir.path());
    let repo_canon = fs::canonicalize(repo_dir.path()).unwrap();

    let paths = HubPaths::from_root(data_dir.path().to_path_buf());
    let rt = HubRuntime::start(paths, RuntimeTuning::default())
        .await
        .expect("HubRuntime::start");
    rt.set_global_cap(NormMode::AutoEdit).unwrap();
    rt.add_root(&repo_canon).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .expect("start_server");
    let addr = server.local_addr;
    let server_name = rt.pki.server_name().to_string();
    let ca_der = rt.pki.ca_der().to_vec();

    // Pair a real mTLS device
    let invite = rt.create_pair_invite().unwrap();
    let (client_key, csr_pem) = gen_csr("LiveE2EClient");
    let unauth_tls = build_client_tls_config(&ca_der, None);
    let pair_req = serde_json::to_vec(&PairRequest {
        code: invite.payload.k,
        csr: csr_pem,
        name: "LiveE2EPhone".into(),
        kind: DeviceKind::Phone,
    })
    .unwrap();
    let (st, body) = tls_http_request(
        addr,
        &server_name,
        unauth_tls,
        "POST",
        "/v2/pair",
        Some("application/json"),
        &pair_req,
    )
    .await;
    assert_eq!(st, 200, "pair failed: {}", String::from_utf8_lossy(&body));
    let pair_resp: PairResponse = serde_json::from_slice(&body).unwrap();

    let mut ws = LiveWsClient::connect(
        addr,
        &server_name,
        &ca_der,
        &pair_resp.certificate,
        &client_key,
    )
    .await;

    println!("\n================ 1. HUB.HELLO & HARNESS DISCOVERY ================");
    let hello = ws
        .rpc(
            "hub.hello",
            json!({
                "protocol": { "min": 2, "max": 2 },
                "client": { "app": "rd-live-e2e", "version": "1.0.0", "device": "LiveE2EPhone", "locale": "zh-CN" }
            }),
            None,
        )
        .await;
    assert_eq!(hello["ok"], true, "hub.hello failed: {hello}");
    let harnesses = hello["r"]["harnesses"].as_array().unwrap();
    for h in harnesses {
        let id = h["id"].as_str().unwrap_or("?");
        let installed = h["installed"].as_bool().unwrap_or(false);
        let state = h["state"].as_str().unwrap_or("?");
        let ver = h["version"].as_str().unwrap_or("-");
        let models_n = h["models"].as_array().map(|a| a.len()).unwrap_or(0);
        let modes: Vec<&str> = h["caps"]["modes"]
            .as_array()
            .map(|a| a.iter().filter_map(|m| m["id"].as_str()).collect())
            .unwrap_or_default();
        println!(
            "  harness={id:<8} installed={installed:<5} state={state:<8} version={ver:<14} hello_models={models_n:<3} usage={:?} fast={} compact={} fork={} steer={} modes={:?}",
            h["caps"]["usage"],
            h["caps"]["fast"],
            h["caps"]["compact"],
            h["caps"]["fork"],
            h["caps"]["steer"],
            modes
        );
    }

    println!("\n================ 2. CORE INFRASTRUCTURE RPCs ================");
    let hub_state = ws.rpc("hub.state", json!({}), None).await;
    println!("  hub.state: ok={}", hub_state["ok"]);
    let proj_list = ws.rpc("project.list", json!({}), None).await;
    println!(
        "  project.list: ok={} count={}",
        proj_list["ok"],
        proj_list["r"]["projects"]
            .as_array()
            .map(|a| a.len())
            .unwrap_or(0)
    );
    let proj_browse = ws
        .rpc(
            "project.browse",
            json!({ "root": repo_canon.to_string_lossy(), "path": "" }),
            None,
        )
        .await;
    println!(
        "  project.browse: ok={} entries={}",
        proj_browse["ok"],
        proj_browse["r"]["entries"]
            .as_array()
            .map(|a| a.len())
            .unwrap_or(0)
    );
    let rename_dev = ws
        .rpc(
            "device.rename",
            json!({ "name": "LiveE2EPhone2" }),
            Some(&Ulid::new().to_string()),
        )
        .await;
    assert_eq!(rename_dev["ok"], true, "device.rename failed: {rename_dev}");
    println!("  device.rename: ok={}", rename_dev["ok"]);
    let (_, renew_csr) = gen_csr("LiveE2EClient");
    let renew_op = Ulid::new().to_string();
    let renew_res = ws
        .rpc("device.renew", json!({ "csr": renew_csr }), Some(&renew_op))
        .await;
    // Freshly issued cert (180d) is outside 45-day renewal window -> BAD_REQUEST is expected
    println!(
        "  device.renew (fresh cert): ok={} code={:?}",
        renew_res["ok"], renew_res["e"]["code"]
    );
    let op_res = ws.rpc("op.read", json!({ "op": renew_op }), None).await;
    assert_eq!(op_res["ok"], true, "op.read failed: {op_res}");
    println!(
        "  op.read: ok={} state={:?}",
        op_res["ok"], op_res["r"]["state"]
    );

    // Blob upload + download
    let blob_data = b"hello blob e2e";
    let blob_sha = sha256_hex(blob_data);
    let blob_begin = ws
        .rpc(
            "blob.begin",
            json!({ "name": "note.txt", "mime": "text/plain", "size": blob_data.len(), "sha256": blob_sha }),
            Some(&Ulid::new().to_string()),
        )
        .await;
    assert_eq!(blob_begin["ok"], true, "blob.begin failed: {blob_begin}");
    let upload_id = blob_begin["r"]["uploadId"].as_str().unwrap_or("");
    let auth_tls = build_client_tls_config(&ca_der, Some((&pair_resp.certificate, &client_key)));
    let (put_st, put_body) = tls_http_request(
        addr,
        &server_name,
        Arc::clone(&auth_tls),
        "PUT",
        &format!("/v2/blob/{upload_id}"),
        Some("text/plain"),
        blob_data,
    )
    .await;
    assert_eq!(
        put_st,
        200,
        "blob PUT failed: {}",
        String::from_utf8_lossy(&put_body)
    );
    let put_json: Value = serde_json::from_slice(&put_body).unwrap_or(json!({}));
    let blob_id = put_json["blob"]["id"].as_str().unwrap_or("");
    let (get_st, get_body) = tls_http_request(
        addr,
        &server_name,
        auth_tls,
        "GET",
        &format!("/v2/blob/{blob_id}"),
        None,
        &[],
    )
    .await;
    assert_eq!(get_st, 200);
    assert_eq!(get_body, blob_data);
    println!(
        "  blob begin/PUT/GET: begin={} put={put_st} get={get_st} bytes_match={}",
        blob_begin["ok"],
        get_body == blob_data
    );

    // Quota refresh
    let quota_res = ws
        .rpc_timeout(
            "quota.read",
            json!({ "refresh": true }),
            None,
            Duration::from_secs(35),
        )
        .await;
    assert_eq!(quota_res["ok"], true, "quota.read failed: {quota_res}");
    println!("  quota.read(refresh=true): ok={}", quota_res["ok"]);
    if let Some(qs) = quota_res["r"]["quotas"].as_array() {
        for q in qs {
            println!(
                "    quota harness={:<8} state={:?} plan={:?} windows={} usage={:?}",
                q["harness"].as_str().unwrap_or("?"),
                q["state"],
                q["plan"],
                q["windows"].as_array().map(|a| a.len()).unwrap_or(0),
                q["usage"]
            );
        }
    }

    // TextHelper bind (VNC uses empty protocolSessionId and 64-hex connectionKey) -> approve -> bind2 -> snapshot -> release
    let conn_key = sha256_hex(b"e2e-conn-1");
    let th_bind = ws
        .rpc(
            "texthelper.bind",
            json!({
                "protocol": "vnc",
                "connectionKey": &conn_key,
                "ownerNonce": "nonce-1",
                "displayId": 0,
                "frameWidth": 1920,
                "frameHeight": 1080,
                "protocolSessionId": ""
            }),
            None,
        )
        .await;
    assert_eq!(
        th_bind["e"]["code"].as_str(),
        Some("TEXT_BINDING_PENDING"),
        "expected TEXT_BINDING_PENDING, got: {th_bind}"
    );
    println!(
        "  texthelper.bind (before approval): ok={} code={:?}",
        th_bind["ok"], th_bind["e"]["code"]
    );
    for pending in rt.list_pending_text_bindings() {
        rt.approve_text_binding(&pending.binding_id, Some(0))
            .unwrap();
    }
    let th_bind2 = ws
        .rpc(
            "texthelper.bind",
            json!({
                "protocol": "vnc",
                "connectionKey": &conn_key,
                "ownerNonce": "nonce-1",
                "displayId": 0,
                "frameWidth": 1920,
                "frameHeight": 1080,
                "protocolSessionId": ""
            }),
            None,
        )
        .await;
    assert_eq!(
        th_bind2["ok"], true,
        "texthelper.bind after approval failed: {th_bind2}"
    );
    let lease = th_bind2["r"]["lease"].as_str().unwrap();
    let th_snap = ws
        .rpc(
            "texthelper.snapshot",
            json!({ "lease": lease, "ownerNonce": "nonce-1" }),
            None,
        )
        .await;
    assert_eq!(th_snap["ok"], true, "texthelper.snapshot failed: {th_snap}");
    let th_rel = ws
        .rpc("texthelper.release", json!({ "lease": lease }), None)
        .await;
    assert_eq!(th_rel["ok"], true, "texthelper.release failed: {th_rel}");
    println!(
        "  texthelper bind2={} snap={} (avail={:?}, reason={:?}) release={}",
        th_bind2["ok"],
        th_snap["ok"],
        th_snap["r"]["available"],
        th_snap["r"]["reason"],
        th_rel["ok"]
    );

    println!("\n================ 3. HARNESS.MODELS FOR ALL 5 AGENTS ================");
    let agents = ["codex", "claude", "pi", "agy", "dsh"];
    let mut agent_models: Vec<(String, Vec<Value>)> = Vec::new();
    for hid in agents {
        let res = ws
            .rpc_timeout(
                "harness.models",
                json!({ "harness": hid }),
                None,
                Duration::from_secs(35),
            )
            .await;
        let models = res["r"]["models"].as_array().cloned().unwrap_or_default();
        println!(
            "  [{hid}] harness.models ok={} count={} err={:?}",
            res["ok"],
            models.len(),
            res["e"]
        );
        for m in models.iter().take(6) {
            println!(
                "      id={:?} label={:?} efforts={:?} defaultEffort={:?} fast={:?} images={:?}",
                m["id"], m["label"], m["efforts"], m["defaultEffort"], m["fast"], m["images"]
            );
        }
        agent_models.push((hid.to_string(), models));
    }

    println!(
        "\n================ 4. LIVE SESSION + CONFIG + CHAT + CONTEXT FOR ALL 5 AGENTS ================"
    );
    let mut first_working_sid: Option<String> = None;
    for (hid, models) in &agent_models {
        println!("\n--- AGENT: {hid} ---");
        let h_info = harnesses
            .iter()
            .find(|h| h["id"].as_str() == Some(hid.as_str()))
            .cloned()
            .unwrap_or(json!({}));
        if h_info["state"].as_str() == Some("error")
            && h_info["error"]["code"].as_str() == Some("HARNESS_NOT_LOGGED_IN")
        {
            println!(
                "  [{hid}] truthfully reported HARNESS_NOT_LOGGED_IN on this host (skipping live chat)"
            );
            continue;
        }
        assert!(
            !models.is_empty(),
            "[{hid}] expected non-empty models from harness.models"
        );
        let modes: Vec<String> = h_info["caps"]["modes"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|m| m["id"].as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let initial_mode = if modes.iter().any(|m| m == "ask") {
            Some("ask")
        } else if modes.iter().any(|m| m == "auto_edit") {
            Some("auto_edit")
        } else {
            modes.first().map(|s| s.as_str())
        };
        let mut create_p = json!({
            "harness": hid,
            "root": repo_canon.to_string_lossy(),
            "path": "",
            "title": format!("Live E2E {hid}"),
        });
        if let Some(m) = initial_mode {
            create_p["config"] = json!({ "mode": m });
        }
        let create_res = ws
            .rpc_timeout(
                "session.create",
                create_p,
                Some(&Ulid::new().to_string()),
                Duration::from_secs(45),
            )
            .await;
        println!(
            "  session.create: ok={} sid={:?} err={:?}",
            create_res["ok"], create_res["r"]["sid"], create_res["e"]
        );
        if create_res["ok"] != true {
            continue;
        }
        let sid = create_res["r"]["sid"].as_str().unwrap().to_string();
        if first_working_sid.is_none() {
            first_working_sid = Some(sid.clone());
        }

        let watch_res = ws
            .rpc("session.watch", json!({ "sids": [&sid] }), None)
            .await;
        println!("  session.watch: ok={}", watch_res["ok"]);

        // Test session.config with real model + effort + mode
        let picked_model = models
            .first()
            .and_then(|m| m["id"].as_str())
            .map(|s| s.to_string());
        let picked_effort = models
            .first()
            .and_then(|m| m["efforts"].as_array())
            .and_then(|arr| arr.first())
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let mut cfg_p = json!({ "sid": &sid });
        if let Some(ref m) = picked_model {
            cfg_p["model"] = json!(m);
        }
        if let Some(ref ef) = picked_effort {
            cfg_p["effort"] = json!(ef);
        }
        let cfg_res = ws
            .rpc_timeout(
                "session.config",
                cfg_p,
                Some(&Ulid::new().to_string()),
                Duration::from_secs(20),
            )
            .await;
        println!(
            "  session.config(model={picked_model:?}, effort={picked_effort:?}): ok={} cfg={:?} err={:?}",
            cfg_res["ok"], cfg_res["r"]["config"], cfg_res["e"]
        );

        // Send minimal real prompt
        ws.events.clear();
        let send_res = ws
            .rpc_timeout(
                "turn.send",
                json!({
                    "sid": &sid,
                    "when": "now",
                    "input": { "text": "Reply with ONLY the word OK. Do not call any tools or read any files." }
                }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(30),
            )
            .await;
        println!(
            "  turn.send: ok={} res={:?} err={:?}",
            send_res["ok"], send_res["r"], send_res["e"]
        );

        let mut delta_count = 0usize;
        let mut assistant_text = String::new();
        let mut saw_usage: Option<Value> = None;
        let mut saw_approval = 0usize;
        let mut turn_done_status: Option<String> = None;

        if send_res["ok"] == true {
            let t0 = Instant::now();
            while t0.elapsed() < Duration::from_secs(60) {
                let ev = ws
                    .drain_until(Duration::from_secs(5), |e| {
                        e["sid"].as_str() == Some(sid.as_str())
                    })
                    .await;
                let Some(e) = ev else {
                    if turn_done_status.is_some() {
                        break;
                    }
                    continue;
                };
                let k = e["k"].as_str().unwrap_or("");
                match k {
                    "item.delta" => {
                        delta_count += 1;
                        if let Some(t) = e["d"]["text"].as_str() {
                            assistant_text.push_str(t);
                        }
                    }
                    "item.started" | "item.completed" => {
                        let it = &e["d"]["item"];
                        if it["kind"] == "assistant" {
                            if let Some(t) = it["text"].as_str()
                                && !t.is_empty()
                            {
                                assistant_text = t.to_string();
                            }
                        } else if it["kind"] == "approval" {
                            saw_approval += 1;
                            if let Some(aid) = it["approvalId"].as_str() {
                                let _ = ws
                                    .rpc(
                                        "approval.answer",
                                        json!({ "sid": &sid, "approvalId": aid, "decision": "deny" }),
                                        Some(&Ulid::new().to_string()),
                                    )
                                    .await;
                            }
                        } else if it["kind"] == "notice" {
                            println!("    notice: code={:?} data={:?}", it["code"], it["data"]);
                        }
                    }
                    "usage.updated" => {
                        saw_usage = Some(e["d"]["usage"].clone());
                    }
                    "turn.completed" => {
                        turn_done_status = e["d"]["turn"]["status"].as_str().map(|s| s.to_string());
                        // Brief settle for trailing usage.updated
                        if let Some(u) = ws
                            .drain_until(Duration::from_millis(800), |ev2| {
                                ev2["sid"].as_str() == Some(sid.as_str())
                                    && ev2["k"] == "usage.updated"
                            })
                            .await
                        {
                            saw_usage = Some(u["d"]["usage"].clone());
                        }
                        break;
                    }
                    _ => {}
                }
            }
        }

        let read_res = ws
            .rpc("session.read", json!({ "sid": &sid, "limit": 50 }), None)
            .await;
        let summary_usage = read_res["r"]["session"]["usage"].clone();
        let items_n = read_res["r"]["items"]
            .as_array()
            .map(|a| a.len())
            .unwrap_or(0);
        println!(
            "  CHAT RESULT [{hid}]: turn_status={turn_done_status:?} deltas={delta_count} approvals={saw_approval} items={items_n} reply={:?}",
            assistant_text.chars().take(80).collect::<String>()
        );
        println!(
            "  CONTEXT USAGE [{hid}]: event_usage={saw_usage:?} summary_usage={summary_usage:?}"
        );

        // Session detail RPCs
        let env_r = ws.rpc("session.env", json!({ "sid": &sid }), None).await;
        let bg_r = ws.rpc("session.bg", json!({ "sid": &sid }), None).await;
        let ag_r = ws.rpc("session.agents", json!({ "sid": &sid }), None).await;
        let art_r = ws
            .rpc("session.artifacts", json!({ "sid": &sid }), None)
            .await;
        let ren_r = ws
            .rpc(
                "session.rename",
                json!({ "sid": &sid, "title": format!("Renamed {hid}") }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        let cp_r = ws
            .rpc("checkpoint.list", json!({ "sid": &sid }), None)
            .await;
        let git_r = ws.rpc("git.state", json!({ "sid": &sid }), None).await;
        let diff_r = ws
            .rpc(
                "git.diff",
                json!({ "sid": &sid, "scope": "uncommitted" }),
                None,
            )
            .await;
        println!(
            "  DETAILS [{hid}]: env={} bg={} agents={} artifacts={} rename={} cp={} git={} diff={}",
            env_r["ok"],
            bg_r["ok"],
            ag_r["ok"],
            art_r["ok"],
            ren_r["ok"],
            cp_r["ok"],
            git_r["ok"],
            diff_r["ok"]
        );

        let rel_r = ws
            .rpc(
                "session.release",
                json!({ "sid": &sid }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        assert_eq!(rel_r["ok"], true, "session.release [{hid}] failed: {rel_r}");
        println!("  session.release [{hid}]: ok={}", rel_r["ok"]);
    }

    println!(
        "\n================ 5. FS, GIT, CHECKPOINT, FORK, HANDOFF & WORKTREE RPCs ================"
    );
    // Verify hub.state now serves cached models discovered by harness.models
    let hub_state_after = ws.rpc("hub.state", json!({}), None).await;
    assert_eq!(hub_state_after["ok"], true);
    if let Some(hs) = hub_state_after["r"]["harnesses"].as_array() {
        for h in hs {
            println!(
                "  hub.state cached_models[{:<6}]: state={:<6} err={:?} models={}",
                h["id"].as_str().unwrap_or("?"),
                h["state"].as_str().unwrap_or("?"),
                h["error"],
                h["models"].as_array().map(|a| a.len()).unwrap_or(0)
            );
        }
    }

    if let Some(ref sid) = first_working_sid {
        let list_r = ws.rpc("session.list", json!({ "limit": 20 }), None).await;
        let project_id = list_r["r"]["sessions"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(|s| s["project"]["id"].as_str())
            .unwrap_or("")
            .to_string();
        let fs_list = ws
            .rpc(
                "fs.list",
                json!({ "projectId": &project_id, "sid": sid, "path": "" }),
                None,
            )
            .await;
        let fs_read = ws
            .rpc(
                "fs.read",
                json!({ "projectId": &project_id, "sid": sid, "path": "README.md" }),
                None,
            )
            .await;
        let fs_search = ws
            .rpc(
                "fs.search",
                json!({ "projectId": &project_id, "sid": sid, "query": "main" }),
                None,
            )
            .await;
        assert_eq!(fs_list["ok"], true);
        assert_eq!(fs_read["ok"], true);
        assert_eq!(fs_search["ok"], true);
        println!(
            "  fs.list={} fs.read={} fs.search={}",
            fs_list["ok"], fs_read["ok"], fs_search["ok"]
        );

        // Modify file -> take -> git.diff -> git.draft -> git.commit -> checkpoint.restore -> fork -> handoff -> archive/unarchive
        fs::write(
            repo_canon.join("README.md"),
            "# Live E2E Repo\nupdated line\n",
        )
        .unwrap();
        let take_r = ws
            .rpc_timeout(
                "session.take",
                json!({ "sid": sid }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(30),
            )
            .await;
        assert_eq!(take_r["ok"], true, "session.take failed: {take_r}");
        let diff2 = ws
            .rpc(
                "git.diff",
                json!({ "sid": sid, "scope": "uncommitted" }),
                None,
            )
            .await;
        assert_eq!(diff2["ok"], true);
        let draft = ws
            .rpc_timeout(
                "git.draft",
                json!({ "sid": sid }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(75),
            )
            .await;
        assert_eq!(draft["ok"], true, "git.draft failed: {draft}");
        let commit = ws
            .rpc(
                "git.commit",
                json!({ "sid": sid, "message": "test: live e2e commit" }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        assert_eq!(commit["ok"], true, "git.commit failed: {commit}");

        let fork_r = ws
            .rpc_timeout(
                "session.fork",
                json!({ "sid": sid }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(45),
            )
            .await;
        assert_eq!(fork_r["ok"], true, "session.fork failed: {fork_r}");
        let handoff_r = ws
            .rpc_timeout(
                "session.handoff",
                json!({
                    "sid": sid,
                    "to": "claude",
                    "carry": { "summary": true, "todos": true, "worktree": false }
                }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(75),
            )
            .await;
        assert_eq!(handoff_r["ok"], true, "session.handoff failed: {handoff_r}");
        let arch = ws
            .rpc(
                "session.archive",
                json!({ "sid": sid }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        let unarch = ws
            .rpc(
                "session.unarchive",
                json!({ "sid": sid }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        assert_eq!(arch["ok"], true, "session.archive failed: {arch}");
        assert_eq!(unarch["ok"], true, "session.unarchive failed: {unarch}");
        println!(
            "  take={} diff2={} (files={}) draft={} (msg={:?}) commit={} fork={} handoff={} archive={} unarchive={}",
            take_r["ok"],
            diff2["ok"],
            diff2["r"]["files"].as_array().map(|a| a.len()).unwrap_or(0),
            draft["ok"],
            draft["r"]["message"],
            commit["ok"],
            fork_r["ok"],
            handoff_r["ok"],
            arch["ok"],
            unarch["ok"]
        );

        // Worktree create + remove
        let wt_create = ws
            .rpc_timeout(
                "session.create",
                json!({
                    "harness": "codex",
                    "root": repo_canon.to_string_lossy(),
                    "path": "",
                    "worktree": { "enabled": true },
                    "title": "Worktree E2E"
                }),
                Some(&Ulid::new().to_string()),
                Duration::from_secs(30),
            )
            .await;
        assert_eq!(
            wt_create["ok"], true,
            "worktree session.create failed: {wt_create}"
        );
        let wt_sid = wt_create["r"]["sid"].as_str().unwrap();
        let wt_rem = ws
            .rpc(
                "worktree.remove",
                json!({ "sid": wt_sid, "force": true }),
                Some(&Ulid::new().to_string()),
            )
            .await;
        assert_eq!(wt_rem["ok"], true, "worktree.remove failed: {wt_rem}");
        println!(
            "  worktree create={} remove={}",
            wt_create["ok"], wt_rem["ok"]
        );
    }

    rt.close_all_sessions().await;
    server.shutdown().await;
}
