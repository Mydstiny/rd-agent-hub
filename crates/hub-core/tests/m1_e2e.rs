use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::{SinkExt, StreamExt};
use hub_adapters::testing::echo::EchoAdapter;
use hub_core::error::HubError;
use hub_core::paths::HubPaths;
use hub_core::pki::{compute_sas, extract_first_cert_der, extract_private_key_der, sha256_hex};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_core::storage::now_ms;
use hub_proto::{
    ApprovalOption, ConnectionScope, DeviceKind, DeviceRole, ErrorCode, EventKind, NormMode,
    OpState, PairFinishRequest, PairRequest, PairResponse, PairRevealRequest, PairStartRequest,
    PairStartResponse, QuestionAnswer, SendWhen, SessionStatus, WS_CLOSE_REPLACED,
    WS_CLOSE_REVOKED,
};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::verify_tls13_signature;
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use ulid::Ulid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        Self(std::env::temp_dir().join(format!("rdhub-e2e-{prefix}-{}", Ulid::new())))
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

fn gen_csr(cn: &str) -> (KeyPair, String, Vec<u8>) {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    let csr = params.serialize_request(&key).unwrap();
    let pem = csr.pem().unwrap();
    let der = csr.der().to_vec();
    (key, pem, der)
}

#[derive(Debug)]
struct CaptureServerVerifier {
    captured_chain: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl ServerCertVerifier for CaptureServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let mut chain = vec![end_entity.to_vec()];
        for c in intermediates {
            chain.push(c.to_vec());
        }
        *self.captured_chain.lock().unwrap() = chain;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("tls 1.2 unexpected".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algs = rustls::crypto::ring::default_provider().signature_verification_algorithms;
        verify_tls13_signature(message, cert, dss, &algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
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
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, String, Vec<u8>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(tls_cfg);
    let sni = ServerName::try_from(server_name.to_string()).unwrap();
    let mut stream = connector.connect(sni, tcp).await.unwrap();

    let has_conn = extra_headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("connection"));
    let mut req = if has_conn {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {server_name}\r\nContent-Length: {}\r\n",
            body.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {server_name}\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        )
    };
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");

    stream.write_all(req.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let sep = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("http header read timeout")
            .unwrap();
        assert!(n > 0, "unexpected EOF before HTTP headers");
        raw.extend_from_slice(&buf[..n]);
    };
    let head_str = String::from_utf8_lossy(&raw[..sep]).into_owned();
    let content_len: Option<usize> = head_str.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        if k.eq_ignore_ascii_case("content-length") {
            v.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    if let Some(len) = content_len {
        let needed = sep + 4 + len;
        while raw.len() < needed {
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .expect("http body read timeout")
                .unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
        }
    } else if !head_str.starts_with("HTTP/1.1 204") {
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw)).await;
    }
    let resp_body = raw[sep + 4..].to_vec();
    let status: u16 = head_str
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, head_str, resp_body)
}

struct TestWsClient {
    ws: tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    buffered_events: Vec<Value>,
}

impl TestWsClient {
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
            buffered_events: Vec::new(),
        }
    }

    async fn rpc(&mut self, method: &str, params: Value, op: Option<&str>) -> Value {
        let id = Ulid::new().to_string();
        let mut req = json!({
            "t": "req",
            "id": id,
            "m": method,
            "p": params,
        });
        if let Some(op_id) = op {
            req["op"] = json!(op_id);
        }
        self.ws
            .send(WsMessage::Text(req.to_string().into()))
            .await
            .unwrap();

        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), self.ws.next())
                .await
                .expect("ws response timeout")
                .expect("ws stream open")
                .expect("ws frame ok");
            match msg {
                WsMessage::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    if v["t"] == "ev" {
                        self.buffered_events.push(v);
                        continue;
                    }
                    if v["t"] == "res" && v["id"] == id {
                        return v;
                    }
                }
                WsMessage::Ping(p) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                WsMessage::Pong(_) => {}
                other => panic!("unexpected ws frame while waiting for rpc {method}: {other:?}"),
            }
        }
    }

    async fn hello(&mut self, scope: Option<ConnectionScope>, resume_seq: Option<u64>) -> Value {
        let mut p = json!({
            "protocol": { "min": 2, "max": 2 },
            "client": {
                "app": "rd-test",
                "version": "1.0.0",
                "device": "TestPhone",
                "locale": "en-US"
            }
        });
        if let Some(s) = scope {
            p["scope"] = serde_json::to_value(s).unwrap();
        }
        if let Some(seq) = resume_seq {
            p["resume"] = json!({ "seq": seq });
        }
        self.rpc("hub.hello", p, None).await
    }

    async fn wait_for_event<F>(&mut self, timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        if let Some(idx) = self.buffered_events.iter().position(&mut pred) {
            return self.buffered_events.remove(idx);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = tokio::time::timeout(rem, self.ws.next())
                .await
                .expect("timed out waiting for event")
                .expect("ws closed early")
                .expect("ws error");
            match msg {
                WsMessage::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    if v["t"] == "ev" {
                        if pred(&v) {
                            return v;
                        }
                        self.buffered_events.push(v);
                    }
                }
                WsMessage::Ping(p) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                _ => {}
            }
        }
    }

    async fn wait_for_close(&mut self, timeout: Duration) -> (u16, Vec<Value>) {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut events = std::mem::take(&mut self.buffered_events);
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = tokio::time::timeout(rem, self.ws.next())
                .await
                .expect("timed out waiting for close")
                .expect("ws ended without close frame")
                .expect("ws error");
            match msg {
                WsMessage::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    events.push(v);
                }
                WsMessage::Close(Some(cf)) => {
                    return (u16::from(cf.code), events);
                }
                WsMessage::Close(None) => return (1005, events),
                _ => {}
            }
        }
    }
}

async fn pair_qr_over_https(
    rt: &Arc<HubRuntime>,
    addr: SocketAddr,
    name: &str,
    kind: DeviceKind,
) -> (KeyPair, PairResponse) {
    let invite = rt.create_pair_invite().unwrap();
    let (key, csr_pem, _) = gen_csr(name);
    let tls = build_client_tls_config(rt.pki.ca_der(), None);
    let req_body = serde_json::to_vec(&PairRequest {
        code: invite.payload.k,
        csr: csr_pem,
        name: name.to_string(),
        kind,
    })
    .unwrap();
    let (status, _, body) = tls_http_request(
        addr,
        rt.pki.server_name(),
        tls,
        "POST",
        "/v2/pair",
        &[("Content-Type", "application/json")],
        &req_body,
    )
    .await;
    assert_eq!(
        status,
        200,
        "pair failed: {}",
        String::from_utf8_lossy(&body)
    );
    let resp: PairResponse = serde_json::from_slice(&body).unwrap();
    (key, resp)
}

#[tokio::test]
async fn e2e_tls_probe_security_pairing_auth_and_renewal() {
    let tmp = TempDir::new("tls-pair-renew");
    let paths = HubPaths::from_root(tmp.path());
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        pair_finish_poll_timeout: Duration::from_millis(250),
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start_with_adapters(paths, tuning, vec![Arc::new(EchoAdapter::new())])
        .await
        .unwrap();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let server = start_server(Arc::clone(&rt), bind).await.unwrap();
    let addr = server.local_addr;

    // 1. Probe /v2/ca without client cert: verify TLS 1.3 + cert chain [server_cert, ca_cert] + HTTP 204
    let captured = Arc::new(Mutex::new(Vec::new()));
    let probe_cfg = Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(CaptureServerVerifier {
            captured_chain: Arc::clone(&captured),
        }))
        .with_no_client_auth(),
    );
    let (status, _, _) = tls_http_request(
        addr,
        rt.pki.server_name(),
        probe_cfg,
        "GET",
        "/v2/ca",
        &[],
        &[],
    )
    .await;
    assert_eq!(status, 204);
    let chain = captured.lock().unwrap().clone();
    assert_eq!(
        chain.len(),
        2,
        "TLS server MUST send [server_cert, ca_cert]"
    );
    assert_eq!(chain[0], rt.pki.server_der());
    assert_eq!(chain[1], rt.pki.ca_der());

    // 2. Reject Origin and Sec-Fetch-Site headers with HTTP 403
    let tls_no_auth = build_client_tls_config(rt.pki.ca_der(), None);
    let (s_origin, _, _) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "GET",
        "/v2/ca",
        &[("Origin", "https://evil.example")],
        &[],
    )
    .await;
    assert_eq!(s_origin, 403);
    let (s_fetch, _, _) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "GET",
        "/v2/ca",
        &[("Sec-Fetch-Site", "cross-site")],
        &[],
    )
    .await;
    assert_eq!(s_fetch, 403);

    // 3. Unauthenticated /v2/ws returns HTTP 401 JSON DEVICE_UNKNOWN before upgrade
    let (s_ws_noauth, _, body_noauth) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "GET",
        "/v2/ws",
        &[
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ],
        &[],
    )
    .await;
    assert_eq!(s_ws_noauth, 401);
    let err_json: Value = serde_json::from_slice(&body_noauth).unwrap();
    assert_eq!(err_json["error"], "DEVICE_UNKNOWN");

    // 4. Full SAS discovery pairing (start -> reveal -> finish 202 pending -> approve -> finish 200)
    let (sas_key, sas_csr_pem, sas_csr_der) = gen_csr("Harmony Pad");
    let phone_nonce = [0x42u8; 32];
    let commit = URL_SAFE_NO_PAD.encode(Sha256::digest(phone_nonce));
    let start_body = serde_json::to_vec(&PairStartRequest {
        csr: sas_csr_pem,
        name: "Harmony Pad".to_string(),
        kind: DeviceKind::Tablet,
        commit,
    })
    .unwrap();
    let (s_start, _, b_start) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "POST",
        "/v2/pair/start",
        &[("Content-Type", "application/json")],
        &start_body,
    )
    .await;
    assert_eq!(s_start, 200);
    let start_resp: PairStartResponse = serde_json::from_slice(&b_start).unwrap();
    assert_eq!(start_resp.instance, rt.pki.instance_id());

    let reveal_body = serde_json::to_vec(&PairRevealRequest {
        pair_id: start_resp.pair_id.clone(),
        phone_nonce: URL_SAFE_NO_PAD.encode(phone_nonce),
    })
    .unwrap();
    let (s_rev, _, _) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "POST",
        "/v2/pair/reveal",
        &[("Content-Type", "application/json")],
        &reveal_body,
    )
    .await;
    assert_eq!(s_rev, 200);

    // Check computed SAS matches client calculation
    let hub_nonce_raw = URL_SAFE_NO_PAD
        .decode(start_resp.hub_nonce.as_bytes())
        .unwrap();
    let client_sas = compute_sas(rt.pki.ca_der(), &sas_csr_der, &hub_nonce_raw, &phone_nonce);
    let host_view = rt.pending_pair_view().unwrap();
    assert_eq!(host_view.sas.as_deref(), Some(client_sas.as_str()));

    // Finish before approval returns 202 { "pending": true }
    let fin_body = serde_json::to_vec(&PairFinishRequest {
        pair_id: start_resp.pair_id.clone(),
    })
    .unwrap();
    let (s_fin_pend, _, b_fin_pend) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "POST",
        "/v2/pair/finish",
        &[("Content-Type", "application/json")],
        &fin_body,
    )
    .await;
    assert_eq!(s_fin_pend, 202);
    let pend_json: Value = serde_json::from_slice(&b_fin_pend).unwrap();
    assert_eq!(pend_json["pending"], true);

    // Approve on host -> finish returns 200 PairResponse
    rt.approve_pending_pair(&start_resp.pair_id).unwrap();
    let (s_fin_ok, _, b_fin_ok) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&tls_no_auth),
        "POST",
        "/v2/pair/finish",
        &[("Content-Type", "application/json")],
        &fin_body,
    )
    .await;
    assert_eq!(s_fin_ok, 200);
    let sas_pair_resp: PairResponse = serde_json::from_slice(&b_fin_ok).unwrap();

    // 5. Device cert renewal dual-fingerprint & promotion
    let mut ws_old = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &sas_pair_resp.certificate,
        &sas_key,
    )
    .await;
    let hello_res = ws_old.hello(None, None).await;
    assert_eq!(hello_res["ok"], true);

    // Renew rejected when >=45 days remain
    let (new_key, new_csr_pem, _) = gen_csr("Harmony Pad Renewed");
    let renew_too_early = ws_old
        .rpc(
            "device.renew",
            json!({ "csr": new_csr_pem }),
            Some("op_renew_early"),
        )
        .await;
    assert_eq!(renew_too_early["ok"], false);
    assert_eq!(renew_too_early["e"]["code"], "BAD_REQUEST");

    // Set DB expires_at to 20 days remaining -> renew succeeds
    rt.db
        .set_device_expires_at(&sas_pair_resp.device_id, now_ms() + 20 * 86_400 * 1000)
        .unwrap();
    let renew_ok = ws_old
        .rpc(
            "device.renew",
            json!({ "csr": new_csr_pem }),
            Some("op_renew_ok"),
        )
        .await;
    assert_eq!(renew_ok["ok"], true);
    let new_cert_pem = renew_ok["r"]["certificate"].as_str().unwrap().to_string();

    // Old cert STILL connects before new cert completes hub.hello
    let mut ws_old_again = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &sas_pair_resp.certificate,
        &sas_key,
    )
    .await;
    assert_eq!(ws_old_again.hello(None, None).await["ok"], true);

    // Previous ws_old must have received close 4001 (replaced by same device + scope)
    let (close_code, _) = ws_old.wait_for_close(Duration::from_secs(3)).await;
    assert_eq!(close_code, WS_CLOSE_REPLACED);

    // Connect with NEW cert and complete hub.hello -> promotes next_fingerprint
    let mut ws_new = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &new_cert_pem,
        &new_key,
    )
    .await;
    assert_eq!(ws_new.hello(None, None).await["ok"], true);

    // Now OLD cert is no longer recognized -> HTTP 401 DEVICE_UNKNOWN
    let old_tls = build_client_tls_config(
        rt.pki.ca_der(),
        Some((&sas_pair_resp.certificate, &sas_key)),
    );
    let (s_old_dead, _, b_old_dead) = tls_http_request(
        addr,
        rt.pki.server_name(),
        old_tls,
        "GET",
        "/v2/ws",
        &[
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ],
        &[],
    )
    .await;
    assert_eq!(s_old_dead, 401);
    assert_eq!(
        serde_json::from_slice::<Value>(&b_old_dead).unwrap()["error"],
        "DEVICE_UNKNOWN"
    );

    // 6. Revocation sends device.revoked + closes WS with 4003, and subsequent connect gets 401 DEVICE_REVOKED
    rt.revoke_device(&sas_pair_resp.device_id).unwrap();
    let (rev_code, rev_events) = ws_new.wait_for_close(Duration::from_secs(3)).await;
    assert_eq!(rev_code, WS_CLOSE_REVOKED);
    assert!(rev_events.iter().any(|e| e["k"] == "device.revoked"));

    let new_tls = build_client_tls_config(rt.pki.ca_der(), Some((&new_cert_pem, &new_key)));
    let (s_revoked, _, b_revoked) = tls_http_request(
        addr,
        rt.pki.server_name(),
        new_tls,
        "GET",
        "/v2/ws",
        &[
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ],
        &[],
    )
    .await;
    assert_eq!(s_revoked, 401);
    assert_eq!(
        serde_json::from_slice::<Value>(&b_revoked).unwrap()["error"],
        "DEVICE_REVOKED"
    );

    // 7. Expired device returns HTTP 401 DEVICE_EXPIRED
    let (exp_key, exp_pair) =
        pair_qr_over_https(&rt, addr, "ExpiringPhone", DeviceKind::Phone).await;
    rt.db
        .set_device_expires_at(&exp_pair.device_id, now_ms() - 1_000)
        .unwrap();
    let exp_tls = build_client_tls_config(rt.pki.ca_der(), Some((&exp_pair.certificate, &exp_key)));
    let (s_exp, _, b_exp) = tls_http_request(
        addr,
        rt.pki.server_name(),
        exp_tls,
        "GET",
        "/v2/ws",
        &[
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ],
        &[],
    )
    .await;
    assert_eq!(s_exp, 401);
    assert_eq!(
        serde_json::from_slice::<Value>(&b_exp).unwrap()["error"],
        "DEVICE_EXPIRED"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_ws_protocol_echo_adapter_approvals_queue_replay_and_blobs() {
    let tmp = TempDir::new("echo-full");
    let data_dir = tmp.path().join("hub-data");
    let proj_root = tmp.path().join("workspace");
    let proj_dir = proj_root.join("demo-app");
    fs::create_dir_all(&proj_dir).unwrap();
    fs::create_dir_all(proj_root.join("node_modules")).unwrap();
    fs::create_dir_all(proj_dir.join(".git")).unwrap();

    let paths = HubPaths::from_root(&data_dir);
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start_with_adapters(paths, tuning, vec![Arc::new(EchoAdapter::new())])
        .await
        .unwrap();
    rt.add_root(&proj_root).unwrap();

    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let server = start_server(Arc::clone(&rt), bind).await.unwrap();
    let addr = server.local_addr;

    // Pair two operator devices + one viewer device
    let (key1, dev1) = pair_qr_over_https(&rt, addr, "Mate80", DeviceKind::Phone).await;
    let (key2, dev2) = pair_qr_over_https(&rt, addr, "MatePad", DeviceKind::Tablet).await;
    let (key_viewer, dev_viewer) = pair_qr_over_https(&rt, addr, "ViewerPC", DeviceKind::Pc).await;
    rt.db
        .set_device_role_and_cap(&dev_viewer.device_id, DeviceRole::Viewer, None)
        .unwrap();

    // 1. Hello required & protocol negotiation
    let mut ws1 = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev1.certificate,
        &key1,
    )
    .await;
    let pre_hello = ws1.rpc("hub.state", json!({}), None).await;
    assert_eq!(pre_hello["ok"], false);
    assert_eq!(pre_hello["e"]["code"], "HELLO_REQUIRED");

    let bad_proto = ws1
        .rpc(
            "hub.hello",
            json!({
                "protocol": { "min": 1, "max": 1 },
                "client": { "app": "t", "version": "1", "device": "d", "locale": "en" }
            }),
            None,
        )
        .await;
    assert_eq!(bad_proto["ok"], false);
    assert_eq!(bad_proto["e"]["code"], "PROTOCOL_UNSUPPORTED");

    let hello1 = ws1.hello(None, None).await;
    assert_eq!(hello1["ok"], true);
    assert_eq!(hello1["r"]["protocol"], 2);
    let harnesses = hello1["r"]["harnesses"].as_array().unwrap();
    assert!(harnesses.iter().any(|h| h["id"] == "echo"));

    // 2. Texthelper scope coexists with full scope & enforces SCOPE_FORBIDDEN
    let mut ws1_th = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev1.certificate,
        &key1,
    )
    .await;
    let th_hello = ws1_th.hello(Some(ConnectionScope::Texthelper), None).await;
    assert_eq!(th_hello["ok"], true);
    assert_eq!(th_hello["r"]["harnesses"].as_array().unwrap().len(), 0);
    let th_forbid = ws1_th.rpc("session.list", json!({}), None).await;
    assert_eq!(th_forbid["ok"], false);
    assert_eq!(th_forbid["e"]["code"], "SCOPE_FORBIDDEN");
    assert_eq!(ws1_th.rpc("hub.state", json!({}), None).await["ok"], true);
    // Full connection ws1 is still alive!
    assert_eq!(ws1.rpc("hub.state", json!({}), None).await["ok"], true);

    // 3. Viewer role & cap enforcement
    let mut ws_viewer = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev_viewer.certificate,
        &key_viewer,
    )
    .await;
    assert_eq!(ws_viewer.hello(None, None).await["ok"], true);
    let viewer_create = ws_viewer
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": proj_root, "path": "demo-app" }),
            Some("op_v_create"),
        )
        .await;
    assert_eq!(viewer_create["ok"], false);
    assert_eq!(viewer_create["e"]["code"], "FORBIDDEN");
    // Viewer CAN rename its own device!
    let viewer_rename = ws_viewer
        .rpc(
            "device.rename",
            json!({ "name": "ViewerPC2" }),
            Some("op_v_rename"),
        )
        .await;
    assert_eq!(viewer_rename["ok"], true);

    // 4. project.browse filters ignored dirs and rejects traversal
    let browse_ok = ws1
        .rpc(
            "project.browse",
            json!({ "root": proj_root, "path": "." }),
            None,
        )
        .await;
    assert_eq!(browse_ok["ok"], true);
    let entries = browse_ok["r"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["name"], "demo-app");
    assert_eq!(entries[0]["isRepo"], true);

    let browse_escape = ws1
        .rpc(
            "project.browse",
            json!({ "root": proj_root, "path": "../.." }),
            None,
        )
        .await;
    assert_eq!(browse_escape["ok"], false);
    assert_eq!(browse_escape["e"]["code"], "PATH_OUTSIDE_ROOT");

    // 5. CAP_EXCEEDED check (default cap is auto_edit -> full mode must be rejected)
    let cap_fail = ws1
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": proj_root,
                "path": "demo-app",
                "config": { "mode": "full" }
            }),
            Some("op_cap_fail"),
        )
        .await;
    assert_eq!(cap_fail["ok"], false);
    assert_eq!(cap_fail["e"]["code"], "CAP_EXCEEDED");
    assert!(cap_fail["e"]["data"]["modes"].as_array().unwrap().len() >= 2);

    // 6. Idempotent write receipts (done + repeat + OP_CONFLICT + op.read)
    let create_params = json!({
        "harness": "echo",
        "root": proj_root,
        "path": "demo-app",
        "title": "Echo Joint Test"
    });
    let created = ws1
        .rpc("session.create", create_params.clone(), Some("op_create_1"))
        .await;
    assert_eq!(created["ok"], true);
    let sid = created["r"]["sid"].as_str().unwrap().to_string();

    // Exact replay returns identical sid
    let created_dup = ws1
        .rpc("session.create", create_params, Some("op_create_1"))
        .await;
    assert_eq!(created_dup["ok"], true);
    assert_eq!(created_dup["r"]["sid"].as_str().unwrap(), sid);

    // Same op with different params -> OP_CONFLICT
    let created_conflict = ws1
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": proj_root, "path": "demo-app", "title": "Different" }),
            Some("op_create_1"),
        )
        .await;
    assert_eq!(created_conflict["ok"], false);
    assert_eq!(created_conflict["e"]["code"], "OP_CONFLICT");

    let op_read = ws1
        .rpc("op.read", json!({ "op": "op_create_1" }), None)
        .await;
    assert_eq!(op_read["ok"], true);
    assert_eq!(
        op_read["r"]["state"],
        serde_json::to_value(OpState::Done).unwrap()
    );
    assert_eq!(op_read["r"]["result"]["sid"], sid);

    // 7. session.watch filtering + streaming /help & /tools
    let mut ws2 = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev2.certificate,
        &key2,
    )
    .await;
    assert_eq!(ws2.hello(None, None).await["ok"], true);

    // Watch cap > 8 rejected
    let too_many_watch = ws1
        .rpc(
            "session.watch",
            json!({ "sids": ["1", "2", "3", "4", "5", "6", "7", "8", "9"] }),
            None,
        )
        .await;
    assert_eq!(too_many_watch["ok"], false);
    assert_eq!(too_many_watch["e"]["code"], "BAD_REQUEST");

    // Only ws1 watches `sid`; ws2 does NOT watch `sid`
    assert_eq!(
        ws1.rpc("session.watch", json!({ "sids": [&sid] }), None)
            .await["ok"],
        true
    );

    let send_help = ws1
        .rpc(
            "turn.send",
            json!({
                "sid": sid,
                "input": { "text": "/help" },
                "when": SendWhen::Now
            }),
            Some("op_help"),
        )
        .await;
    assert_eq!(send_help["ok"], true);

    let delta_ev = ws1
        .wait_for_event(Duration::from_secs(5), |e| {
            e["k"] == "item.delta" && e["sid"] == sid
        })
        .await;
    assert_eq!(delta_ev["seq"], 0, "item.delta must have seq=0");
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // ws2 must NOT have received any detail events (`item.*` / `turn.*`)
    let _ = ws2
        .wait_for_event(Duration::from_secs(3), |e| e["k"] == "session.upserted")
        .await;
    assert!(
        !ws2.buffered_events
            .iter()
            .any(|e| e["k"] == "item.delta" || e["k"] == "turn.completed"),
        "unwatched connection must not receive detail events"
    );

    // Send /tools and verify agents + artifacts queries
    let send_tools = ws1
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/tools" }, "when": "now" }),
            Some("op_tools"),
        )
        .await;
    assert_eq!(send_tools["ok"], true);
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    let agents = ws1.rpc("session.agents", json!({ "sid": sid }), None).await;
    assert_eq!(agents["r"]["agents"].as_array().unwrap().len(), 1);
    let artifacts = ws1
        .rpc("session.artifacts", json!({ "sid": sid }), None)
        .await;
    assert!(artifacts["r"]["artifacts"].as_array().unwrap().len() >= 2);

    // 8. /approve multi-device first-wins + Hub queue auto-drain
    let send_apr = ws1
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/approve" }, "when": "now" }),
            Some("op_apr"),
        )
        .await;
    assert_eq!(send_apr["ok"], true);

    let apr_pending = ws1
        .wait_for_event(Duration::from_secs(5), |e| e["k"] == "approval.pending")
        .await;
    let approval_id = apr_pending["d"]["item"]["approvalId"]
        .as_str()
        .unwrap()
        .to_string();
    let approval_item_id = apr_pending["d"]["item"]["id"].as_str().unwrap().to_string();

    // While waiting on approval, session is busy -> `now` rejected with SESSION_BUSY, `queue` accepted!
    let busy_err = ws1
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "too soon" }, "when": "now" }),
            Some("op_busy"),
        )
        .await;
    assert_eq!(busy_err["ok"], false);
    assert_eq!(busy_err["e"]["code"], "SESSION_BUSY");

    let q1 = ws1
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "drop me" }, "when": "queue" }),
            Some("op_q1"),
        )
        .await;
    assert_eq!(q1["ok"], true);
    let q1_id = q1["r"]["queued"].as_str().unwrap().to_string();
    let q2 = ws1
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "queued follow-up" }, "when": "queue" }),
            Some("op_q2"),
        )
        .await;
    assert_eq!(q2["ok"], true);

    // Remove q1 via queue.remove -> only q2 remains
    let rem = ws1
        .rpc(
            "queue.remove",
            json!({ "sid": sid, "id": q1_id }),
            Some("op_qrem"),
        )
        .await;
    assert_eq!(rem["ok"], true);
    let bg = ws1.rpc("session.bg", json!({ "sid": sid }), None).await;
    assert_eq!(bg["r"]["bg"]["queue"].as_array().unwrap().len(), 1);

    // Device 1 approves -> succeeds; Device 2 attempts deny -> ALREADY_RESOLVED!
    let ans1 = ws1
        .rpc(
            "approval.answer",
            json!({
                "sid": sid,
                "approvalId": approval_id,
                "decision": ApprovalOption::Allow
            }),
            Some("op_ans1"),
        )
        .await;
    assert_eq!(ans1["ok"], true);
    assert_eq!(ans1["r"]["state"], "allowed");

    let ans2 = ws2
        .rpc(
            "approval.answer",
            json!({
                "sid": sid,
                "approvalId": approval_id,
                "decision": ApprovalOption::Deny
            }),
            Some("op_ans2"),
        )
        .await;
    assert_eq!(ans2["ok"], false);
    assert_eq!(ans2["e"]["code"], "ALREADY_RESOLVED");
    assert_eq!(ans2["e"]["data"]["state"], "allowed");

    // Verify approval.resolved uses the ITEM id (not approvalId) per 02-protocol.md §10
    let resolved_ev = ws2
        .wait_for_event(Duration::from_secs(5), |e| e["k"] == "approval.resolved")
        .await;
    assert_eq!(resolved_ev["d"]["id"], approval_item_id);

    // First turn completes AND queued follow-up automatically drains and completes!
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "item.completed"
            && e["sid"] == sid
            && e["d"]["item"]["kind"] == "assistant"
            && e["d"]["item"]["text"]
                .as_str()
                .is_some_and(|t| t.contains("queued follow-up"))
    })
    .await;
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // 9. /question & /plan full roundtrips
    assert_eq!(
        ws1.rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/question" }, "when": "now" }),
            Some("op_q_turn"),
        )
        .await["ok"],
        true
    );
    let q_ev = ws1
        .wait_for_event(Duration::from_secs(5), |e| {
            e["k"] == "approval.pending" && e["d"]["item"]["kind"] == "question"
        })
        .await;
    let question_id = q_ev["d"]["item"]["questionId"]
        .as_str()
        .unwrap()
        .to_string();
    let mut answers = BTreeMap::new();
    answers.insert(
        "target".to_string(),
        QuestionAnswer {
            options: vec!["wide".to_string()],
            other: None,
        },
    );
    let q_ans = ws1
        .rpc(
            "question.answer",
            json!({ "sid": sid, "questionId": question_id, "answers": answers }),
            Some("op_q_ans"),
        )
        .await;
    assert_eq!(q_ans["ok"], true);
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    assert_eq!(
        ws1.rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/plan" }, "when": "now" }),
            Some("op_plan_turn"),
        )
        .await["ok"],
        true
    );
    let plan_apr = ws1
        .wait_for_event(Duration::from_secs(5), |e| {
            e["k"] == "approval.pending" && e["d"]["item"]["akind"] == "plan"
        })
        .await;
    let plan_apr_id = plan_apr["d"]["item"]["approvalId"]
        .as_str()
        .unwrap()
        .to_string();
    let plan_item_id = plan_apr["d"]["item"]["body"].as_str().unwrap().to_string();
    assert_eq!(
        ws1.rpc(
            "approval.answer",
            json!({ "sid": sid, "approvalId": plan_apr_id, "decision": "allow" }),
            Some("op_plan_ok"),
        )
        .await["ok"],
        true
    );
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "item.updated"
            && e["d"]["id"] == plan_item_id
            && e["d"]["patch"]["state"] == "approved"
    })
    .await;
    ws1.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // 10. Verify session.read snapshot has persisted turns and items
    let read_res = ws1.rpc("session.read", json!({ "sid": sid }), None).await;
    assert_eq!(read_res["ok"], true);
    assert_eq!(
        read_res["r"]["session"]["status"],
        serde_json::to_value(SessionStatus::Idle).unwrap()
    );
    assert!(read_res["r"]["turns"].as_array().unwrap().len() >= 5);
    assert!(!read_res["r"]["items"].as_array().unwrap().is_empty());

    // 11. Blob two-step upload (reject mismatch -> accept valid -> download exact bytes)
    let payload = b"hello rd-agent-hub blob bytes";
    let sha = sha256_hex(payload);
    let begin = ws1
        .rpc(
            "blob.begin",
            json!({
                "name": "note.txt",
                "mime": "text/plain",
                "size": payload.len(),
                "sha256": sha
            }),
            Some("op_blob_bad"),
        )
        .await;
    assert_eq!(begin["ok"], true);
    let upload_bad = begin["r"]["uploadId"].as_str().unwrap().to_string();
    let dev1_tls = build_client_tls_config(rt.pki.ca_der(), Some((&dev1.certificate, &key1)));
    let (s_bad_put, _, b_bad_put) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&dev1_tls),
        "PUT",
        &format!("/v2/blob/{upload_bad}"),
        &[("Content-Type", "application/octet-stream")],
        b"wrong content bytes of diff!!",
    )
    .await;
    assert_eq!(s_bad_put, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&b_bad_put).unwrap()["error"],
        serde_json::to_value(ErrorCode::BlobRejected).unwrap()
    );

    let begin2 = ws1
        .rpc(
            "blob.begin",
            json!({
                "name": "note.txt",
                "mime": "text/plain",
                "size": payload.len(),
                "sha256": sha
            }),
            Some("op_blob_good"),
        )
        .await;
    let upload_good = begin2["r"]["uploadId"].as_str().unwrap().to_string();
    let (s_good_put, _, b_good_put) = tls_http_request(
        addr,
        rt.pki.server_name(),
        Arc::clone(&dev1_tls),
        "PUT",
        &format!("/v2/blob/{upload_good}"),
        &[("Content-Type", "application/octet-stream")],
        payload,
    )
    .await;
    assert_eq!(s_good_put, 200);
    let blob_id = serde_json::from_slice::<Value>(&b_good_put).unwrap()["blob"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(blob_id, sha);

    let (s_get, head_get, body_get) = tls_http_request(
        addr,
        rt.pki.server_name(),
        dev1_tls,
        "GET",
        &format!("/v2/blob/{blob_id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(s_get, 200);
    assert!(
        head_get
            .to_ascii_lowercase()
            .contains("content-type: text/plain")
    );
    assert_eq!(body_get, payload);

    // 12. Event resume replay (ok=true) and evicted resume (ok=false)
    let resume_from = rt.db.current_event_seq().unwrap();
    rt.publish_hub_updated().unwrap();
    rt.publish_hub_updated().unwrap();

    let mut ws_resume = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev2.certificate,
        &key2,
    )
    .await;
    let r_ok = ws_resume.hello(None, Some(resume_from)).await;
    assert_eq!(r_ok["ok"], true);
    assert_eq!(r_ok["r"]["resume"]["ok"], true);
    let replayed = ws_resume
        .wait_for_event(Duration::from_secs(3), |e| {
            e["k"] == "hub.updated" && e["seq"].as_u64().unwrap() > resume_from
        })
        .await;
    assert_eq!(replayed["seq"], resume_from + 1);

    // Evict older events -> resume from 0 must return resume.ok = false
    rt.db
        .prune_events(1, 3_600_000, 10_000_000, now_ms())
        .unwrap();
    let mut ws_evicted = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev2.certificate,
        &key2,
    )
    .await;
    let r_evicted = ws_evicted.hello(None, Some(0)).await;
    assert_eq!(r_evicted["ok"], true);
    assert_eq!(r_evicted["r"]["resume"]["ok"], false);

    // A backlog larger than half the outbound queue must not be replayed in one burst
    // (it used to overflow the queue and close the socket with 4008 on every reconnect).
    // The hub asks the client to resync instead and the connection stays open.
    let backlog_from = rt.db.current_event_seq().unwrap();
    // More than the whole queue: the old code overflowed here and closed with 4008.
    let burst = rt.tuning.outbound_queue_cap + 50;
    for _ in 0..burst {
        rt.publish_hub_updated().unwrap();
    }
    let mut ws_backlog = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev2.certificate,
        &key2,
    )
    .await;
    let r_backlog = ws_backlog.hello(None, Some(backlog_from)).await;
    assert_eq!(r_backlog["ok"], true);
    assert_eq!(r_backlog["r"]["resume"]["ok"], false);
    assert_eq!(
        r_backlog["r"]["seq"].as_u64().unwrap(),
        rt.db.current_event_seq().unwrap()
    );
    rt.publish_hub_updated().unwrap();
    let live = ws_backlog
        .wait_for_event(Duration::from_secs(3), |e| e["k"] == "hub.updated")
        .await;
    assert!(live["seq"].as_u64().unwrap() > backlog_from + burst as u64);

    // Also test global config change helper (NormMode) and EventKind sanity
    assert!(EventKind::HubUpdated.is_index_level());
    assert_eq!(NormMode::AutoEdit.rank(), 2);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_rate_limit_timeouts_session_lifecycle_and_interrupt_queue() {
    let tmp = TempDir::new("lifecycle-rl");
    let data_dir = tmp.path().join("hub-data");
    let proj_root = tmp.path().join("workspace");
    let proj_dir = proj_root.join("app1");
    fs::create_dir_all(&proj_dir).unwrap();

    let paths = HubPaths::from_root(&data_dir);
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ws_hello_timeout: Duration::from_millis(200),
        ws_idle_timeout: Duration::from_millis(350),
        ws_ping_interval: Duration::from_secs(10),
        ..RuntimeTuning::default()
    };
    let rt = HubRuntime::start_with_adapters(paths, tuning, vec![Arc::new(EchoAdapter::new())])
        .await
        .unwrap();
    rt.add_root(&proj_root).unwrap();

    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let server = start_server(Arc::clone(&rt), bind).await.unwrap();
    let addr = server.local_addr;

    // 1. Pair one device (uses 1 of 5/min pairing rate-limit slots)
    let (key, dev) = pair_qr_over_https(&rt, addr, "LifecyclePhone", DeviceKind::Phone).await;

    // 2. Test pairing rate limit: next 4 invalid requests get 401 PAIR_CODE_INVALID, 6th gets 429 TOO_MANY_REQUESTS
    let tls_no_auth = build_client_tls_config(rt.pki.ca_der(), None);
    let (_, bad_csr, _) = gen_csr("RLTest");
    let bad_body = serde_json::to_vec(&PairRequest {
        code: "invalid-code".to_string(),
        csr: bad_csr,
        name: "RL".to_string(),
        kind: DeviceKind::Phone,
    })
    .unwrap();
    for _ in 0..4 {
        let (st, _, _) = tls_http_request(
            addr,
            rt.pki.server_name(),
            Arc::clone(&tls_no_auth),
            "POST",
            "/v2/pair",
            &[("Content-Type", "application/json")],
            &bad_body,
        )
        .await;
        assert_eq!(st, 401);
    }
    let (st_6th, _, body_6th) = tls_http_request(
        addr,
        rt.pki.server_name(),
        tls_no_auth,
        "POST",
        "/v2/pair",
        &[("Content-Type", "application/json")],
        &bad_body,
    )
    .await;
    assert_eq!(st_6th, 429);
    assert_eq!(
        serde_json::from_slice::<Value>(&body_6th).unwrap()["error"],
        "TOO_MANY_REQUESTS"
    );

    // 3. WS hello timeout disconnects silent client within 200ms
    let mut silent_ws = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    let (hello_close_code, _) = silent_ws.wait_for_close(Duration::from_secs(2)).await;
    assert_eq!(hello_close_code, 1008);

    // 4. WS idle timeout disconnects idle post-hello client within 350ms
    let mut idle_ws = TestWsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    assert_eq!(idle_ws.hello(None, None).await["ok"], true);
    let (idle_close_code, _) = idle_ws.wait_for_close(Duration::from_secs(2)).await;
    assert_eq!(idle_close_code, 1001);

    // 5. Full session lifecycle & metadata queries on a fresh runtime with normal timeouts
    server.shutdown().await;
    rt.shutdown().await;
    drop(rt);
    let tuning2 = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    // Tasks of the closed connections still hold the first runtime, and with it the data folder's lock, for a moment.
    let started = std::time::Instant::now();
    let rt2 = loop {
        match HubRuntime::start_with_adapters(
            HubPaths::from_root(&data_dir),
            tuning2.clone(),
            vec![Arc::new(EchoAdapter::new())],
        )
        .await
        {
            Err(HubError::AlreadyRunning { .. }) if started.elapsed() < Duration::from_secs(5) => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            result => break result.unwrap(),
        }
    };
    let server2 = start_server(Arc::clone(&rt2), bind).await.unwrap();
    let addr2 = server2.local_addr;

    let mut ws = TestWsClient::connect(
        addr2,
        rt2.pki.server_name(),
        rt2.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    assert_eq!(ws.hello(None, None).await["ok"], true);

    let created = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": proj_root, "path": "app1", "title": "Lifecycle" }),
            Some("op_lc_create"),
        )
        .await;
    let sid = created["r"]["sid"].as_str().unwrap().to_string();

    // Rename, compact, config, env, models, quota, project.list
    assert_eq!(
        ws.rpc(
            "session.rename",
            json!({ "sid": sid, "title": "Renamed Session" }),
            Some("op_lc_ren"),
        )
        .await["ok"],
        true
    );
    assert_eq!(
        ws.rpc("session.compact", json!({ "sid": sid }), Some("op_lc_cmp"))
            .await["ok"],
        true
    );
    let cfg_res = ws
        .rpc(
            "session.config",
            json!({ "sid": sid, "mode": "ask", "effort": "high" }),
            Some("op_lc_cfg"),
        )
        .await;
    assert_eq!(cfg_res["ok"], true);
    assert_eq!(cfg_res["r"]["config"]["mode"], "ask");

    let env_res = ws.rpc("session.env", json!({ "sid": sid }), None).await;
    assert_eq!(env_res["ok"], true);
    assert!(
        !env_res["r"]["env"]["commands"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let models_res = ws
        .rpc("harness.models", json!({ "harness": "echo" }), None)
        .await;
    assert_eq!(models_res["ok"], true);
    assert_eq!(models_res["r"]["models"].as_array().unwrap().len(), 2);

    let quota_res = ws
        .rpc(
            "quota.read",
            json!({ "harness": "echo", "refresh": true }),
            None,
        )
        .await;
    assert_eq!(quota_res["ok"], true);
    assert_eq!(quota_res["r"]["quotas"].as_array().unwrap().len(), 1);

    let proj_list = ws.rpc("project.list", json!({}), None).await;
    assert_eq!(proj_list["ok"], true);
    assert_eq!(proj_list["r"]["projects"].as_array().unwrap().len(), 1);

    // Fork, handoff, release, take, archive, unarchive
    let fork_res = ws
        .rpc("session.fork", json!({ "sid": sid }), Some("op_lc_fork"))
        .await;
    assert_eq!(fork_res["ok"], true);
    let forked_sid = fork_res["r"]["sid"].as_str().unwrap().to_string();
    assert_ne!(forked_sid, sid);

    let handoff_res = ws
        .rpc(
            "session.handoff",
            json!({
                "sid": sid,
                "to": "echo",
                "carry": { "summary": true, "todos": true, "worktree": false }
            }),
            Some("op_lc_handoff"),
        )
        .await;
    assert_eq!(handoff_res["ok"], true);

    assert_eq!(
        ws.rpc("session.release", json!({ "sid": sid }), Some("op_lc_rel"))
            .await["ok"],
        true
    );
    let take_res = ws
        .rpc("session.take", json!({ "sid": sid }), Some("op_lc_take"))
        .await;
    assert_eq!(take_res["ok"], true);

    assert_eq!(
        ws.rpc("session.archive", json!({ "sid": sid }), Some("op_lc_arch"))
            .await["ok"],
        true
    );
    let list_arch = ws
        .rpc(
            "session.list",
            json!({ "filter": { "archived": true } }),
            None,
        )
        .await;
    assert!(
        list_arch["r"]["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["sid"] == sid)
    );
    assert_eq!(
        ws.rpc(
            "session.unarchive",
            json!({ "sid": sid }),
            Some("op_lc_unarch")
        )
        .await["ok"],
        true
    );

    // Verify native queue mode on EchoAdapter while a turn is active (P2-03 / P2-11)
    assert_eq!(
        ws.rpc("session.watch", json!({ "sids": [&sid] }), None)
            .await["ok"],
        true
    );
    rt2.config.write().unwrap().queue_mode = hub_proto::QueueMode::Native;
    let long_native = ws
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/long" }, "when": "now" }),
            Some("op_lc_long_nq"),
        )
        .await;
    assert_eq!(long_native["ok"], true);
    let nq = ws
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "native queued" }, "when": "queue" }),
            Some("op_lc_nq"),
        )
        .await;
    assert_eq!(nq["ok"], true);
    let nq_id = nq["r"]["queued"].as_str().unwrap().to_string();
    let bg_nq = ws.rpc("session.bg", json!({ "sid": sid }), None).await;
    assert_eq!(bg_nq["r"]["bg"]["queue"].as_array().unwrap().len(), 1);
    assert_eq!(
        ws.rpc(
            "queue.remove",
            json!({ "sid": sid, "id": nq_id }),
            Some("op_lc_nq_rem")
        )
        .await["ok"],
        true
    );
    assert_eq!(
        ws.rpc(
            "turn.interrupt",
            json!({ "sid": sid }),
            Some("op_lc_int_nq")
        )
        .await["ok"],
        true
    );
    ws.wait_for_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // Verify turn.interrupt preserves Hub-queued items and emits NoticeCode::Interrupted (P2-11)
    rt2.config.write().unwrap().queue_mode = hub_proto::QueueMode::Hub;
    let long_hub = ws
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "/long" }, "when": "now" }),
            Some("op_lc_long"),
        )
        .await;
    assert_eq!(long_hub["ok"], true);
    let hub_q = ws
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "stay queued after interrupt" }, "when": "queue" }),
            Some("op_lc_hq"),
        )
        .await;
    assert_eq!(hub_q["ok"], true);
    assert!(hub_q["r"]["queued"].as_str().is_some());

    let int_res = ws
        .rpc("turn.interrupt", json!({ "sid": sid }), Some("op_lc_int"))
        .await;
    assert_eq!(int_res["ok"], true);

    let completed_ev = ws
        .wait_for_event(Duration::from_secs(5), |e| {
            e["k"] == "turn.completed" && e["sid"] == sid
        })
        .await;
    assert_eq!(completed_ev["d"]["turn"]["status"], "interrupted");

    let notice_ev = ws
        .wait_for_event(Duration::from_secs(5), |e| {
            e["k"] == "item.completed"
                && e["sid"] == sid
                && e["d"]["item"]["kind"] == "notice"
                && e["d"]["item"]["code"] == "interrupted"
        })
        .await;
    assert_eq!(notice_ev["d"]["item"]["data"]["queued"], 1);

    let bg_after_int = ws.rpc("session.bg", json!({ "sid": sid }), None).await;
    assert_eq!(
        bg_after_int["r"]["bg"]["queue"].as_array().unwrap().len(),
        1,
        "Hub queue must be preserved after turn.interrupt"
    );

    server2.shutdown().await;
}

#[tokio::test]
async fn e2e_hub_set_cap_operator_only_persisted_and_broadcast() {
    let tmp = TempDir::new("set-cap");
    let paths = HubPaths::from_root(tmp.path());
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        ..RuntimeTuning::default()
    };
    let rt =
        HubRuntime::start_with_adapters(paths.clone(), tuning, vec![Arc::new(EchoAdapter::new())])
            .await
            .unwrap();
    // A fresh install starts at auto_edit.
    assert_eq!(rt.get_config().cap, NormMode::AutoEdit);
    rt.set_global_cap(NormMode::ReadOnly).unwrap();

    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let server = start_server(Arc::clone(&rt), bind).await.unwrap();
    let addr = server.local_addr;
    let (key_op, dev_op) = pair_qr_over_https(&rt, addr, "OpPad", DeviceKind::Tablet).await;
    let (key_v, dev_v) = pair_qr_over_https(&rt, addr, "ViewPc", DeviceKind::Pc).await;
    let (key_lim, dev_lim) = pair_qr_over_https(&rt, addr, "LimPhone", DeviceKind::Phone).await;
    rt.db
        .set_device_role_and_cap(&dev_v.device_id, DeviceRole::Viewer, None)
        .unwrap();
    rt.db
        .set_device_role_and_cap(
            &dev_lim.device_id,
            DeviceRole::Operator,
            Some(NormMode::AutoEdit),
        )
        .unwrap();

    let ca = rt.pki.ca_der().to_vec();
    let sn = rt.pki.server_name().to_string();
    let mut op = TestWsClient::connect(addr, &sn, &ca, &dev_op.certificate, &key_op).await;
    let mut viewer = TestWsClient::connect(addr, &sn, &ca, &dev_v.certificate, &key_v).await;
    let mut lim = TestWsClient::connect(addr, &sn, &ca, &dev_lim.certificate, &key_lim).await;
    assert_eq!(op.hello(None, None).await["ok"], true);
    assert_eq!(viewer.hello(None, None).await["ok"], true);
    assert_eq!(lim.hello(None, None).await["ok"], true);

    // Write method: an idempotency op id is required.
    let no_op = op.rpc("hub.setCap", json!({ "cap": "full" }), None).await;
    assert_eq!(no_op["e"]["code"], "BAD_REQUEST");

    // Only the four cap values are accepted.
    let bad = op
        .rpc("hub.setCap", json!({ "cap": "plan" }), Some("op_bad_cap"))
        .await;
    assert_eq!(bad["e"]["code"], "BAD_REQUEST");

    // Viewers cannot change the cap.
    let denied = viewer
        .rpc("hub.setCap", json!({ "cap": "full" }), Some("op_v_cap"))
        .await;
    assert_eq!(denied["ok"], false);
    assert_eq!(denied["e"]["code"], "FORBIDDEN");

    // A device limited to auto_edit cannot raise the global cap above that.
    let over = lim
        .rpc("hub.setCap", json!({ "cap": "full" }), Some("op_lim_cap"))
        .await;
    assert_eq!(over["e"]["code"], "CAP_EXCEEDED");

    // An operator can raise it even while the cap is read_only, and it is persisted.
    let raised = op
        .rpc("hub.setCap", json!({ "cap": "full" }), Some("op_cap_1"))
        .await;
    assert_eq!(raised["ok"], true, "{raised}");
    assert_eq!(raised["r"]["cap"], "full");
    assert_eq!(raised["r"]["previous"], "read_only");
    assert_eq!(rt.get_config().cap, NormMode::Full);
    assert_eq!(
        hub_core::config::HubConfig::load_read_only(&paths)
            .unwrap()
            .cap,
        NormMode::Full
    );

    // Every connected device sees the change via hub.updated.
    let ev = viewer
        .wait_for_event(Duration::from_secs(5), |v| {
            v["k"] == "hub.updated" && v["d"]["hub"]["cap"] == "full"
        })
        .await;
    assert_eq!(ev["d"]["hub"]["cap"], "full");

    // Replaying the same op returns the stored receipt; a no-op change reports previous == cap.
    let replay = op
        .rpc("hub.setCap", json!({ "cap": "full" }), Some("op_cap_1"))
        .await;
    assert_eq!(replay["r"]["previous"], "read_only");
    let same = lim
        .rpc("hub.setCap", json!({ "cap": "ask" }), Some("op_lim_cap_2"))
        .await;
    assert_eq!(same["r"]["cap"], "ask");
    assert_eq!(rt.get_config().cap, NormMode::Ask);

    server.shutdown().await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn skydive_mtls_local_opt_in_and_live_full_scope() {
    // No valid open/send/start request here: this test never invokes AX or an audio device.
    let tmp = TempDir::new("sky");
    let paths = HubPaths::from_root(tmp.path());
    let tuning = RuntimeTuning {
        skip_login_env_capture: true,
        enable_maintenance_loop: false,
        ..RuntimeTuning::default()
    };
    let rt =
        HubRuntime::start_with_adapters(paths.clone(), tuning, vec![Arc::new(EchoAdapter::new())])
            .await
            .unwrap();
    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let addr = server.local_addr;
    let ca = rt.pki.ca_der().to_vec();
    let sn = rt.pki.server_name().to_string();
    let (key, dev) = pair_qr_over_https(&rt, addr, "Fixture", DeviceKind::Tablet).await;
    let tls = build_client_tls_config(&ca, Some((&dev.certificate, &key)));
    let post = |data| tls_http_request(addr, &sn, tls.clone(), "POST", "/v2/skydive", &[], data);
    let inspect = |response: (u16, String, Vec<u8>)| {
        assert_eq!(response.0, 200);
        assert!(
            response
                .1
                .to_lowercase()
                .contains("cache-control: no-store")
        );
        let value: Value = serde_json::from_slice(&response.2).unwrap();
        assert_eq!(value["ok"], false);
        value["code"].as_str().unwrap().to_string()
    };
    let data = br#"{"op":"mic.stop","streamId":"fixture"}"#;
    assert_eq!(inspect(post(data).await), "FULL_REQUIRED");
    rt.set_global_cap(NormMode::Full).unwrap();
    assert_eq!(inspect(post(data).await), "DISABLED");
    rt.set_skydive_enabled(true).unwrap();
    assert!(
        hub_core::HubConfig::load_read_only(&paths)
            .unwrap()
            .skydive_enabled
    );
    assert_eq!(inspect(post(data).await), "FORBIDDEN");
    let mut helper = TestWsClient::connect(addr, &sn, &ca, &dev.certificate, &key).await;
    assert_eq!(
        helper.hello(Some(ConnectionScope::Texthelper), None).await["ok"],
        true
    );
    assert_eq!(inspect(post(data).await), "FORBIDDEN");
    let mut client = TestWsClient::connect(addr, &sn, &ca, &dev.certificate, &key).await;
    assert_eq!(client.hello(None, None).await["ok"], true);
    assert_eq!(inspect(post(data).await), "EXPIRED");
    assert_eq!(
        inspect(post(br#"{"op":"mic.data","streamId":"fixture","seq":0,"pcm":"AAA="}"#).await),
        "EXPIRED"
    );
    assert_eq!(
        inspect(post(br#"{"op":"open","invalid":true}"#).await),
        "BAD_REQUEST"
    );
    let oversized = [b' '; 32 * 1024 + 1];
    assert_eq!(inspect(post(&oversized).await), "BAD_REQUEST");
    rt.set_paused(true).unwrap();
    // Paused hubs drop newly accepted sockets before TLS, including this optional route.
    let socket = TcpStream::connect(addr).await.unwrap();
    let name = ServerName::try_from(sn.clone()).unwrap();
    assert!(
        TlsConnector::from(tls.clone())
            .connect(name, socket)
            .await
            .is_err()
    );
    rt.set_paused(false).unwrap();
    rt.db
        .set_device_role_and_cap(&dev.device_id, DeviceRole::Viewer, None)
        .unwrap();
    assert_eq!(inspect(post(data).await), "FORBIDDEN");
    rt.db
        .set_device_role_and_cap(
            &dev.device_id,
            DeviceRole::Operator,
            Some(NormMode::AutoEdit),
        )
        .unwrap();
    assert_eq!(inspect(post(data).await), "FULL_REQUIRED");
    rt.db
        .set_device_role_and_cap(&dev.device_id, DeviceRole::Operator, None)
        .unwrap();
    rt.set_skydive_enabled(false).unwrap();
    assert_eq!(inspect(post(data).await), "DISABLED");
    rt.revoke_device(&dev.device_id).unwrap();
    assert_eq!(post(data).await.0, 401);
    drop(client);
    drop(helper);
    server.shutdown().await;
}
