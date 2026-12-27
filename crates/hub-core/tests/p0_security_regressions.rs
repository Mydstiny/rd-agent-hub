use futures_util::{SinkExt, StreamExt};
use hub_adapters::testing::echo::EchoAdapter;
use hub_core::error::HubError;
use hub_core::git::{
    percent_encode_git_ref_url_path, percent_encode_url_segment, validate_git_ref,
    validate_git_remote, validate_relative_repo_path,
};
use hub_core::ipc::{InstanceLock, query_ipc, start_ipc_server};
use hub_core::paths::HubPaths;
use hub_core::pki::{extract_first_cert_der, extract_private_key_der, sha256_hex};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_core::sessions::validate_mode_against_cap;
use hub_core::storage::{Database, now_ms};
use hub_core::worktree::StoredWorktree;
use hub_proto::{
    Capabilities, ConnectionScope, DeviceKind, DeviceRole, ErrorCode, HarnessId, HarnessInfo,
    HarnessState, ModeInfo, NormMode, OpState, PairRequest, PairResponse, WS_CLOSE_REPLACED,
    WS_CLOSE_REVOKED,
};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, ServerName};
use serde_json::{Value, json};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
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
        let p = std::env::temp_dir().join(format!("rdhub-p0-{prefix}-{}", Ulid::new()));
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
    let sni = ServerName::try_from(server_name.to_string()).unwrap();
    let mut stream = TlsConnector::from(tls_cfg).connect(sni, tcp).await.unwrap();

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {server_name}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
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
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw)).await;
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response header separator");
    let head_str = String::from_utf8_lossy(&raw[..sep]).into_owned();
    let status: u16 = head_str
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, head_str, raw[sep + 4..].to_vec())
}

async fn pair_device(
    rt: &Arc<HubRuntime>,
    addr: SocketAddr,
    name: &str,
) -> (KeyPair, PairResponse) {
    let invite = rt.create_pair_invite().unwrap();
    let (key, csr) = gen_csr(name);
    let tls = build_client_tls(rt.pki.ca_der(), None);
    let body = serde_json::to_vec(&PairRequest {
        code: invite.payload.k,
        csr,
        name: name.to_string(),
        kind: DeviceKind::Phone,
    })
    .unwrap();
    let (st, _, resp) = tls_http_request(
        addr,
        rt.pki.server_name(),
        tls,
        "POST",
        "/v2/pair",
        &[("Content-Type", "application/json")],
        &body,
    )
    .await;
    assert_eq!(st, 200, "pair failed: {}", String::from_utf8_lossy(&resp));
    (key, serde_json::from_slice(&resp).unwrap())
}

struct WsClient {
    ws: tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    events: Vec<Value>,
}

impl WsClient {
    async fn connect(
        addr: SocketAddr,
        server_name: &str,
        ca_der: &[u8],
        cert_pem: &str,
        key: &KeyPair,
    ) -> Self {
        let tls = build_client_tls(ca_der, Some((cert_pem, key)));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let sni = ServerName::try_from(server_name.to_string()).unwrap();
        let stream = TlsConnector::from(tls).connect(sni, tcp).await.unwrap();
        let url = format!("wss://{server_name}/v2/ws");
        let (ws, _) = tokio_tungstenite::client_async(url, stream).await.unwrap();
        Self {
            ws,
            events: Vec::new(),
        }
    }

    async fn rpc(&mut self, method: &str, params: Value, op: Option<&str>) -> Value {
        let id = Ulid::new().to_string();
        let mut frame = json!({ "t": "req", "id": id, "m": method, "p": params });
        if let Some(o) = op {
            frame["op"] = json!(o);
        }
        self.ws
            .send(WsMessage::Text(frame.to_string().into()))
            .await
            .unwrap();
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), self.ws.next())
                .await
                .expect("rpc timeout")
                .expect("ws open")
                .expect("ws frame ok");
            match msg {
                WsMessage::Text(txt) => {
                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                    if v["t"] == "ev" {
                        self.events.push(v);
                        continue;
                    }
                    if v["t"] == "res" && v["id"] == id {
                        return v;
                    }
                }
                WsMessage::Ping(p) => {
                    let _ = self.ws.send(WsMessage::Pong(p)).await;
                }
                other => panic!("unexpected ws frame during {method}: {other:?}"),
            }
        }
    }

    async fn hello(&mut self, scope: Option<ConnectionScope>) -> Value {
        let mut p = json!({
            "protocol": { "min": 2, "max": 2 },
            "client": { "app": "p0-test", "version": "1.0", "device": "Phone", "locale": "en-US" }
        });
        if let Some(s) = scope {
            p["scope"] = serde_json::to_value(s).unwrap();
        }
        self.rpc("hub.hello", p, None).await
    }

    async fn wait_for_close_or_eof(&mut self, timeout: Duration) -> Option<u16> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                panic!("timed out waiting for WS close/EOF");
            }
            match tokio::time::timeout(rem, self.ws.next()).await {
                Ok(Some(Ok(WsMessage::Close(Some(cf))))) => return Some(u16::from(cf.code)),
                Ok(Some(Ok(WsMessage::Close(None)))) => return Some(1005),
                Ok(None) | Ok(Some(Err(_))) => return None,
                Ok(Some(Ok(WsMessage::Text(txt)))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        self.events.push(v);
                    }
                }
                Ok(Some(Ok(_))) => {}
                Err(_) => panic!("timed out waiting for WS close/EOF"),
            }
        }
    }
}

fn git_cmd(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .output()
        .expect("git failed to spawn");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_temp_git_repo(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    git_cmd(dir, &["init", "-b", "main"]);
    git_cmd(dir, &["config", "user.name", "RD Test"]);
    git_cmd(dir, &["config", "user.email", "rd-test@example.com"]);
    git_cmd(dir, &["config", "commit.gpgsign", "false"]);
    fs::write(dir.join("README.md"), "# P0 Test Repo\n").unwrap();
    git_cmd(dir, &["add", "-A"]);
    git_cmd(dir, &["commit", "-m", "init"]);
}

// ============================================================================
// P0-01: Pre-hello revocation, WS read loop termination, mid-session expiry,
// conditional cert promotion + stale cert kick, and blob PUT pre-auth & abort
// ============================================================================
#[tokio::test]
async fn p0_01_revocation_expiry_cert_rotation_and_blob_pre_auth() {
    let tmp = TempDir::new("p0-01");
    let data_dir = tmp.path().join("hub");
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ws_hello_timeout: Duration::from_secs(5),
            ws_idle_timeout: Duration::from_secs(30),
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let addr = server.local_addr;

    // 1. Pre-hello revocation window: upgrade WS, revoke BEFORE hub.hello -> immediately closed!
    let (key1, dev1) = pair_device(&rt, addr, "PreHelloPhone").await;
    let mut pre_hello_ws = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev1.certificate,
        &key1,
    )
    .await;
    rt.revoke_device(&dev1.device_id).unwrap();
    let close_code = pre_hello_ws
        .wait_for_close_or_eof(Duration::from_secs(2))
        .await;
    assert_eq!(close_code, Some(WS_CLOSE_REVOKED));
    assert_eq!(rt.active_connection_count(), 0);

    // 2. Post-hello revocation breaks WS read loop immediately even if client ignores Close and sends frames!
    let (key2, dev2) = pair_device(&rt, addr, "IgnoreClosePhone").await;
    let mut ws2 = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev2.certificate,
        &key2,
    )
    .await;
    assert_eq!(ws2.hello(None).await["ok"], true);
    assert_eq!(rt.active_connection_count(), 1);

    rt.revoke_device(&dev2.device_id).unwrap();
    // Malicious client ignores Close frame (never replies with Close) and keeps sending Ping + RPC frames.
    let _ = ws2.ws.send(WsMessage::Ping(vec![1, 2, 3].into())).await;
    let _ = ws2
        .ws
        .send(WsMessage::Text(
            json!({ "t": "req", "id": "after_rev", "m": "hub.state", "p": {} })
                .to_string()
                .into(),
        ))
        .await;
    // Server read loop MUST terminate immediately (either delivering Close(4003) or closing/resetting TCP).
    let code2 = ws2.wait_for_close_or_eof(Duration::from_secs(2)).await;
    assert!(
        matches!(code2, Some(WS_CLOSE_REVOKED) | None),
        "expected Close(4003) or immediate EOF/reset after revocation, got {code2:?}"
    );
    // Must not receive an ok response for after_rev
    assert!(
        !ws2.events
            .iter()
            .any(|f| f["id"] == "after_rev" && f["ok"] == true)
    );
    assert_eq!(rt.active_connection_count(), 0);

    // 3. Mid-session certificate expiry is enforced in dispatch_rpc!
    let (key3, dev3) = pair_device(&rt, addr, "ExpiringPhone").await;
    let mut ws3 = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev3.certificate,
        &key3,
    )
    .await;
    assert_eq!(ws3.hello(None).await["ok"], true);
    rt.db
        .set_device_expires_at(&dev3.device_id, now_ms() - 10_000)
        .unwrap();
    let expired_rpc = ws3.rpc("hub.state", json!({}), None).await;
    assert_eq!(expired_rpc["ok"], false);
    assert_eq!(expired_rpc["e"]["code"], "FORBIDDEN");

    // 4. Conditional promote_device_next_cert & kicking stale-cert connections (e.g. texthelper)
    let (key4_old, dev4) = pair_device(&rt, addr, "RenewPhone").await;
    // Place device inside 45-day renewal window
    rt.db
        .set_device_expires_at(&dev4.device_id, now_ms() + 10 * 86_400 * 1000)
        .unwrap();
    let mut ws4_full_old = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev4.certificate,
        &key4_old,
    )
    .await;
    assert_eq!(ws4_full_old.hello(None).await["ok"], true);

    let mut ws4_th_old = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev4.certificate,
        &key4_old,
    )
    .await;
    assert_eq!(
        ws4_th_old.hello(Some(ConnectionScope::Texthelper)).await["ok"],
        true
    );

    let (key4_new, csr4_new) = gen_csr("RenewPhone-New");
    let renew_res = ws4_full_old
        .rpc(
            "device.renew",
            json!({ "csr": csr4_new }),
            Some("op_renew_1"),
        )
        .await;
    assert_eq!(renew_res["ok"], true);
    let new_cert_pem = renew_res["r"]["certificate"].as_str().unwrap().to_string();

    // Conditional SQL check: promoting with a bogus fingerprint MUST fail (returns false)
    assert!(
        !rt.db
            .promote_device_next_cert(&dev4.device_id, "0000000000000000")
            .unwrap()
    );

    // Connect with the new cert and complete hub.hello -> promotes new cert and kicks OLD texthelper connection!
    let mut ws4_new = WsClient::connect(
        addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &new_cert_pem,
        &key4_new,
    )
    .await;
    assert_eq!(ws4_new.hello(None).await["ok"], true);

    let th_close = ws4_th_old
        .wait_for_close_or_eof(Duration::from_secs(2))
        .await;
    assert_eq!(th_close, Some(WS_CLOSE_REPLACED));
    let full_old_close = ws4_full_old
        .wait_for_close_or_eof(Duration::from_secs(2))
        .await;
    assert_eq!(full_old_close, Some(WS_CLOSE_REPLACED));

    // 5. Blob PUT pre-auth: unauthenticated client declares 10 MiB body and sends ZERO body bytes ->
    // MUST immediately get HTTP 401 without buffering!
    let tls_no_auth = build_client_tls(rt.pki.ca_der(), None);
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
    let mut stream = TlsConnector::from(tls_no_auth)
        .connect(sni, tcp)
        .await
        .unwrap();
    let req = format!(
        "PUT /v2/blob/unauth-upload HTTP/1.1\r\nHost: {}\r\nContent-Length: 10485760\r\n\r\n",
        rt.pki.server_name()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    // Do NOT send any body bytes — server must reject with 401 immediately!
    let mut resp_buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut resp_buf))
        .await
        .expect("unauthenticated PUT /v2/blob blocked waiting for body instead of immediate 401!")
        .unwrap();
    let resp_str = String::from_utf8_lossy(&resp_buf[..n]);
    assert!(
        resp_str.starts_with("HTTP/1.1 401"),
        "expected immediate 401, got: {resp_str}"
    );

    // 6. Blob PUT mid-upload revocation cancellation: start uploading half of body, revoke device ->
    // server immediately aborts stream and returns 401 DEVICE_REVOKED!
    let payload = vec![0x42u8; 64 * 1024];
    let payload_sha = sha256_hex(&payload);
    let begin = ws4_new
        .rpc(
            "blob.begin",
            json!({
                "name": "test.png",
                "mime": "image/png",
                "size": payload.len(),
                "sha256": payload_sha
            }),
            Some("op_blob_begin"),
        )
        .await;
    assert_eq!(begin["ok"], true);
    let upload_id = begin["r"]["uploadId"].as_str().unwrap().to_string();

    let tls_dev4 = build_client_tls(rt.pki.ca_der(), Some((&new_cert_pem, &key4_new)));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
    let mut put_stream = TlsConnector::from(tls_dev4)
        .connect(sni, tcp)
        .await
        .unwrap();
    let put_req = format!(
        "PUT /v2/blob/{upload_id} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\r\n",
        rt.pki.server_name(),
        payload.len()
    );
    put_stream.write_all(put_req.as_bytes()).await.unwrap();
    put_stream.write_all(&payload[..1024]).await.unwrap();
    put_stream.flush().await.unwrap();

    // Give server a moment to enter body-read loop, then revoke the device!
    tokio::time::sleep(Duration::from_millis(80)).await;
    rt.revoke_device(&dev4.device_id).unwrap();

    let mut abort_buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(2), put_stream.read(&mut abort_buf))
        .await
        .expect("mid-upload revocation did not abort PUT /v2/blob")
        .unwrap();
    let abort_str = String::from_utf8_lossy(&abort_buf[..n]);
    assert!(
        abort_str.starts_with("HTTP/1.1 401") && abort_str.contains("DEVICE_REVOKED"),
        "expected 401 DEVICE_REVOKED on mid-upload revocation, got: {abort_str}"
    );

    server.shutdown().await;
}

// ============================================================================
// P0-02: HTTP Slowloris header/body timeouts & unauthenticated concurrency cap
// ============================================================================
#[tokio::test]
async fn p0_02_http_slowloris_timeouts_and_unauth_semaphore() {
    let tmp = TempDir::new("p0-02");
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub")),
        RuntimeTuning {
            skip_login_env_capture: true,
            http_header_read_timeout: Duration::from_millis(300),
            http_unauth_body_timeout: Duration::from_millis(300),
            http_pair_finish_timeout: Duration::from_millis(600),
            max_concurrent_connections: 8,
            max_unauth_connections: 2,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let addr = server.local_addr;

    // Pair one legitimate device first
    let (dev_key, dev) = pair_device(&rt, addr, "LegitPhone").await;

    // 1. Slowloris header timeout: send incomplete HTTP headers -> server closes within ~1s
    let tls_no_auth = build_client_tls(rt.pki.ca_der(), None);
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
    let mut slow_hdr = TlsConnector::from(Arc::clone(&tls_no_auth))
        .connect(sni, tcp)
        .await
        .unwrap();
    slow_hdr
        .write_all(b"POST /v2/pair HTTP/1.1\r\nHost: localhost\r\nX-Slow: ")
        .await
        .unwrap();
    slow_hdr.flush().await.unwrap();

    let mut buf = [0u8; 256];
    let hdr_res = tokio::time::timeout(Duration::from_secs(2), slow_hdr.read(&mut buf))
        .await
        .expect("Slowloris header connection was NOT closed by header_read_timeout!");
    // Either EOF (0 bytes) or error (close_notify/reset) or 408 response
    let closed_or_408 = match hdr_res {
        Ok(0) | Err(_) => true,
        Ok(n) => String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 408"),
    };
    assert!(closed_or_408, "expected close or 408 on slowloris header");

    // 2. Slowloris body timeout on POST /v2/pair: complete headers, incomplete body -> 408 within ~1s!
    let tcp = TcpStream::connect(addr).await.unwrap();
    let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
    let mut slow_body = TlsConnector::from(Arc::clone(&tls_no_auth))
        .connect(sni, tcp)
        .await
        .unwrap();
    let req = format!(
        "POST /v2/pair HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{{\"code\":\"",
        rt.pki.server_name()
    );
    slow_body.write_all(req.as_bytes()).await.unwrap();
    slow_body.flush().await.unwrap();

    let mut body_resp = vec![0u8; 2048];
    let n = tokio::time::timeout(Duration::from_secs(2), slow_body.read(&mut body_resp))
        .await
        .expect("Slowloris body on /v2/pair was NOT aborted by body timeout!")
        .unwrap();
    let resp_str = String::from_utf8_lossy(&body_resp[..n]);
    assert!(
        resp_str.starts_with("HTTP/1.1 408"),
        "expected HTTP 408 on slow body, got: {resp_str}"
    );

    // 3. Dedicated unauthenticated concurrency cap (2) prevents starving paired devices!
    let rt_cap = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub-sem")),
        RuntimeTuning {
            skip_login_env_capture: true,
            http_header_read_timeout: Duration::from_secs(5),
            http_unauth_body_timeout: Duration::from_secs(5),
            max_concurrent_connections: 8,
            max_unauth_connections: 2,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    let srv_cap = start_server(
        Arc::clone(&rt_cap),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let addr_cap = srv_cap.local_addr;
    let (legit_key, legit_dev) = pair_device(&rt_cap, addr_cap, "PriorityPhone").await;
    let tls_unauth_cap = build_client_tls(rt_cap.pki.ca_der(), None);

    // Hold 2 unauthenticated slow connections (exhausting max_unauth_connections = 2)
    let mut held = Vec::new();
    for _ in 0..2 {
        let tcp = TcpStream::connect(addr_cap).await.unwrap();
        let sni = ServerName::try_from(rt_cap.pki.server_name().to_string()).unwrap();
        let mut s = TlsConnector::from(Arc::clone(&tls_unauth_cap))
            .connect(sni, tcp)
            .await
            .unwrap();
        s.write_all(b"POST /v2/pair HTTP/1.1\r\nHost: localhost\r\n")
            .await
            .unwrap();
        s.flush().await.unwrap();
        held.push(s);
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 3rd unauthenticated connection MUST be rejected immediately
    let tcp3 = TcpStream::connect(addr_cap).await.unwrap();
    let sni3 = ServerName::try_from(rt_cap.pki.server_name().to_string()).unwrap();
    let mut third_unauth = TlsConnector::from(Arc::clone(&tls_unauth_cap))
        .connect(sni3, tcp3)
        .await
        .unwrap();
    let _ = third_unauth
        .write_all(b"GET /v2/ca HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await;
    let mut b3 = [0u8; 64];
    let r3 = tokio::time::timeout(Duration::from_secs(1), third_unauth.read(&mut b3))
        .await
        .expect("3rd unauth connection should be dropped promptly");
    assert!(
        matches!(r3, Ok(0) | Err(_)),
        "expected 3rd unauth connection to be closed when unauth semaphore full, got {r3:?}"
    );

    // Meanwhile, paired mTLS device STILL succeeds immediately!
    let mut legit_ws = WsClient::connect(
        addr_cap,
        rt_cap.pki.server_name(),
        rt_cap.pki.ca_der(),
        &legit_dev.certificate,
        &legit_key,
    )
    .await;
    assert_eq!(legit_ws.hello(None).await["ok"], true);
    assert_eq!(legit_ws.rpc("hub.state", json!({}), None).await["ok"], true);

    drop(held);
    drop(dev_key);
    drop(dev);
    srv_cap.shutdown().await;
    server.shutdown().await;
}

// ============================================================================
// P0-03: Removed root bypass via `sid` blocked everywhere & closes active sessions
// ============================================================================
#[tokio::test]
async fn p0_03_removed_root_bypass_blocked_and_closes_managed_sessions() {
    let tmp = TempDir::new("p0-03");
    let root_a = tmp.path().join("root-a");
    let root_b = tmp.path().join("root-b");
    let repo_a = root_a.join("repo-a");
    let repo_b = root_b.join("repo-b");
    init_temp_git_repo(&repo_a);
    init_temp_git_repo(&repo_b);
    fs::write(repo_a.join("secret.txt"), "top secret\n").unwrap();
    fs::write(repo_b.join("public.txt"), "ok\n").unwrap();

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub")),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root_a).unwrap();
    rt.add_root(&root_b).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (key, dev) = pair_device(&rt, server.local_addr, "RootTestPhone").await;
    let mut ws = WsClient::connect(
        server.local_addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    assert_eq!(ws.hello(None).await["ok"], true);

    // Create managed sessions in both roots
    let sid_a = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_a, "path": "repo-a" }),
            Some("op_create_a"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();
    let sid_b = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_b, "path": "repo-b" }),
            Some("op_create_b"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();

    let proj_a_id = rt.db.get_session(&sid_a).unwrap().unwrap().project_id;
    let proj_b_id = rt.db.get_session(&sid_b).unwrap().unwrap().project_id;

    // Cross-project sid spoofing even while BOTH roots are allowed MUST fail!
    let spoof = ws
        .rpc(
            "fs.read",
            json!({ "projectId": proj_b_id, "sid": sid_a, "path": "secret.txt" }),
            None,
        )
        .await;
    assert_eq!(spoof["ok"], false);
    assert_eq!(spoof["e"]["code"], "BAD_REQUEST");

    assert_eq!(rt.managed_session_count().await, 2);

    // Now remove root_a!
    assert!(rt.remove_root(&root_a).await.unwrap());
    // Active managed session sid_a MUST be closed; sid_b stays managed!
    assert_eq!(rt.managed_session_count().await, 1);

    // session.list MUST hide sid_a and only show sid_b
    let list = ws.rpc("session.list", json!({}), None).await;
    assert_eq!(list["ok"], true);
    let sids: Vec<&str> = list["r"]["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["sid"].as_str())
        .collect();
    assert!(!sids.contains(&sid_a.as_str()));
    assert!(sids.contains(&sid_b.as_str()));

    // Every sid-based and projectId-based RPC on removed root_a MUST return PATH_OUTSIDE_ROOT!
    let checks = vec![
        ws.rpc("session.read", json!({ "sid": sid_a }), None).await,
        ws.rpc("session.take", json!({ "sid": sid_a }), Some("op_take_a"))
            .await,
        ws.rpc(
            "turn.send",
            json!({ "sid": sid_a, "input": { "text": "hi" }, "when": "now" }),
            Some("op_send_a"),
        )
        .await,
        ws.rpc("git.state", json!({ "sid": sid_a }), None).await,
        ws.rpc(
            "git.diff",
            json!({ "sid": sid_a, "scope": "uncommitted" }),
            None,
        )
        .await,
        ws.rpc("checkpoint.list", json!({ "sid": sid_a }), None)
            .await,
        ws.rpc(
            "fs.list",
            json!({ "projectId": proj_a_id, "sid": sid_a, "path": "." }),
            None,
        )
        .await,
        ws.rpc(
            "fs.read",
            json!({ "projectId": proj_b_id, "sid": sid_a, "path": "secret.txt" }),
            None,
        )
        .await,
        ws.rpc(
            "harness.models",
            json!({ "harness": "echo", "projectId": proj_a_id }),
            None,
        )
        .await,
    ];
    for (idx, res) in checks.iter().enumerate() {
        assert_eq!(
            res["ok"], false,
            "check #{idx} unexpectedly succeeded: {res}"
        );
        assert_eq!(
            res["e"]["code"], "PATH_OUTSIDE_ROOT",
            "check #{idx} wrong error code: {res}"
        );
    }

    // root_b remains completely functional
    let ok_b = ws
        .rpc(
            "fs.read",
            json!({ "projectId": proj_b_id, "sid": sid_b, "path": "public.txt" }),
            None,
        )
        .await;
    assert_eq!(ok_b["ok"], true);
    assert_eq!(ok_b["r"]["text"], "ok\n");

    server.shutdown().await;
}

// ============================================================================
// P0-04, P0-05, P1-06: Permission cap bypass, managed session re-check, pi modes
// ============================================================================
#[tokio::test]
async fn p0_04_p0_05_p1_06_permission_caps_and_pi_empty_modes() {
    // 1. Unit checks for validate_mode_against_cap (Codex, Claude, DSH, Pi)
    let codex_info = HarnessInfo {
        apps: Vec::new(),
        source: Default::default(),
        id: HarnessId::Codex,
        installed: true,
        enabled: true,
        version: Some("0.172.0".to_string()),
        untested: None,
        state: HarnessState::Ready,
        error: None,
        caps: hub_adapters::codex::codex_capabilities(),
        models: None,
    };
    // Unknown alias "danger-full-access" on Codex MUST return BAD_REQUEST (never Other rank=2!)
    let err_bypass =
        validate_mode_against_cap(&codex_info, "danger-full-access", NormMode::AutoEdit)
            .unwrap_err();
    assert_eq!(err_bypass.into_error_body().code, ErrorCode::BadRequest);
    // "native" has rank=3 -> CAP_EXCEEDED under auto_edit, allowed under full
    let err_native =
        validate_mode_against_cap(&codex_info, "native", NormMode::AutoEdit).unwrap_err();
    assert_eq!(err_native.into_error_body().code, ErrorCode::CapExceeded);
    assert_eq!(
        validate_mode_against_cap(&codex_info, "native", NormMode::Full)
            .unwrap()
            .id,
        "native"
    );

    // Claude canonical mapping: "auto_edit" resolves to canonical id "acceptEdits"
    let claude_info = HarnessInfo {
        apps: Vec::new(),
        source: Default::default(),
        id: HarnessId::Claude,
        installed: true,
        enabled: true,
        version: Some("2.1.0".to_string()),
        untested: None,
        state: HarnessState::Ready,
        error: None,
        caps: hub_adapters::claude::claude_capabilities(),
        models: None,
    };
    let resolved_claude =
        validate_mode_against_cap(&claude_info, "auto_edit", NormMode::AutoEdit).unwrap();
    assert_eq!(resolved_claude.id, "acceptEdits");
    assert_eq!(resolved_claude.norm, NormMode::AutoEdit);
    assert_eq!(
        validate_mode_against_cap(&claude_info, "bypassPermissions", NormMode::AutoEdit)
            .unwrap_err()
            .into_error_body()
            .code,
        ErrorCode::CapExceeded
    );

    // P1-06: `pi` with empty `modes: []` rejects ONLY under ReadOnly; allows Ask/AutoEdit/Full as "native"
    let pi_info = HarnessInfo {
        apps: Vec::new(),
        source: Default::default(),
        id: HarnessId::Pi,
        installed: true,
        enabled: true,
        version: Some("1.4.0".to_string()),
        untested: None,
        state: HarnessState::Ready,
        error: None,
        caps: hub_adapters::pi::pi_capabilities(),
        models: None,
    };
    let pi_ro = validate_mode_against_cap(&pi_info, "native", NormMode::ReadOnly).unwrap_err();
    assert_eq!(pi_ro.into_error_body().code, ErrorCode::CapExceeded);
    for cap in [NormMode::Ask, NormMode::AutoEdit, NormMode::Full] {
        let ok_create = validate_mode_against_cap(&pi_info, "auto_edit", cap).unwrap();
        assert_eq!(ok_create.id, "native");
        assert_eq!(ok_create.norm, NormMode::Native);
        let ok_resume = validate_mode_against_cap(&pi_info, "native", cap).unwrap();
        assert_eq!(ok_resume.id, "native");
        assert_eq!(ok_resume.norm, NormMode::Native);
    }

    // 2. End-to-end WS tests for P0-04 + P0-05 (managed session cap re-check)
    let tmp = TempDir::new("p0-04-05");
    let root = tmp.path().join("workspace");
    let proj = root.join("proj");
    fs::create_dir_all(&proj).unwrap();

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub")),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (key_a, dev_a) = pair_device(&rt, server.local_addr, "HighCapPhone").await;
    let (key_b, dev_b) = pair_device(&rt, server.local_addr, "LowCapTablet").await;
    // Device B is capped at Ask
    rt.update_device_role_and_cap(&dev_b.device_id, DeviceRole::Operator, Some(NormMode::Ask))
        .unwrap();

    let mut ws_a = WsClient::connect(
        server.local_addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev_a.certificate,
        &key_a,
    )
    .await;
    assert_eq!(ws_a.hello(None).await["ok"], true);
    let mut ws_b = WsClient::connect(
        server.local_addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev_b.certificate,
        &key_b,
    )
    .await;
    assert_eq!(ws_b.hello(None).await["ok"], true);

    // P0-04: under default auto_edit cap, unknown mode "danger-full-access" MUST fail BAD_REQUEST
    let bad_mode = ws_a
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root,
                "path": "proj",
                "config": { "mode": "danger-full-access" }
            }),
            Some("op_bad_mode"),
        )
        .await;
    assert_eq!(bad_mode["ok"], false);
    assert_eq!(bad_mode["e"]["code"], "BAD_REQUEST");

    // Raise global cap to Full and let Device A create a `full` managed session
    rt.set_global_cap(NormMode::Full).unwrap();
    let full_sid = ws_a
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root,
                "path": "proj",
                "config": { "mode": "full" }
            }),
            Some("op_full_create"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();

    // P0-05: Device B (cap=Ask) calls turn.send and session.take with config=None on ALREADY-MANAGED `full` session ->
    // MUST fail CAP_EXCEEDED with data.modes!
    let send_b = ws_b
        .rpc(
            "turn.send",
            json!({ "sid": full_sid, "input": { "text": "hello" }, "when": "now" }),
            Some("op_b_send"),
        )
        .await;
    assert_eq!(send_b["ok"], false);
    assert_eq!(send_b["e"]["code"], "CAP_EXCEEDED");
    assert!(send_b["e"]["data"]["modes"].is_array());

    let take_b = ws_b
        .rpc(
            "session.take",
            json!({ "sid": full_sid }),
            Some("op_b_take"),
        )
        .await;
    assert_eq!(take_b["ok"], false);
    assert_eq!(take_b["e"]["code"], "CAP_EXCEEDED");
    assert!(take_b["e"]["data"]["modes"].is_array());

    // Lower global cap to AutoEdit -> even Device A can no longer send without downgrading!
    rt.set_global_cap(NormMode::AutoEdit).unwrap();
    let send_a_blocked = ws_a
        .rpc(
            "turn.send",
            json!({ "sid": full_sid, "input": { "text": "after downgrade" }, "when": "now" }),
            Some("op_a_send_blocked"),
        )
        .await;
    assert_eq!(send_a_blocked["ok"], false);
    assert_eq!(send_a_blocked["e"]["code"], "CAP_EXCEEDED");

    // Passing explicit config.mode within cap ("ask") downgrades and succeeds!
    let send_b_downgrade = ws_b
        .rpc(
            "turn.send",
            json!({
                "sid": full_sid,
                "input": { "text": "downgraded" },
                "when": "now",
                "config": { "mode": "ask" }
            }),
            Some("op_b_downgrade"),
        )
        .await;
    assert_eq!(send_b_downgrade["ok"], true);

    server.shutdown().await;
}

// ============================================================================
// P0-06: Git option injection, pathspec magic, URL encoding, WORKTREE_DIRTY fail-closed
// ============================================================================
#[tokio::test]
async fn p0_06_git_option_injection_and_worktree_fail_closed() {
    // Unit checks on validate_git_ref, validate_git_remote, validate_relative_repo_path, URL encoding
    for bad_ref in [
        "",
        "--force",
        "--detach",
        "-b",
        ".",
        "..",
        "a..b",
        "a@{1}",
        "@",
        "/main",
        "main/",
        "main.lock",
        "a/.hidden",
        "a//b",
        "a b",
        "a~1",
        "a^2",
        "a:b",
        "a?b",
        "a*b",
        "a[0]",
        "a\\b",
        "bad\nref",
    ] {
        assert!(
            validate_git_ref(bad_ref).is_err(),
            "expected invalid git ref to be rejected: {bad_ref:?}"
        );
    }
    for ok_ref in ["main", "HEAD", "origin/main", "agent/codex-ab12", "v1.0.0"] {
        assert!(
            validate_git_ref(ok_ref).is_ok(),
            "expected valid git ref: {ok_ref:?}"
        );
    }
    assert!(validate_git_remote("--upload-pack=evil").is_err());
    assert!(validate_git_remote("origin").is_ok());

    assert_eq!(percent_encode_url_segment("a?b#c&d%e"), "a%3Fb%23c%26d%25e");
    assert_eq!(
        percent_encode_git_ref_url_path("feat/a+b#1"),
        "feat/a%2Bb%231"
    );

    let tmp = TempDir::new("p0-06");
    let root = tmp.path().join("workspace");
    let repo = root.join("demo");
    let wt_dir = tmp.path().join("worktrees");
    init_temp_git_repo(&repo);

    assert!(validate_relative_repo_path(&repo, ":/").is_err());
    assert!(validate_relative_repo_path(&repo, ":(top)README.md").is_err());
    assert!(validate_relative_repo_path(&repo, "../escape").is_err());
    assert!(validate_relative_repo_path(&repo, "README.md").is_ok());

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub")),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();
    rt.set_worktree_dir(wt_dir.to_string_lossy()).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (key, dev) = pair_device(&rt, server.local_addr, "GitTestPhone").await;
    let mut ws = WsClient::connect(
        server.local_addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    assert_eq!(ws.hello(None).await["ok"], true);

    // 1. Malicious worktree.base ("--force" / "--detach") MUST be rejected with BAD_REQUEST
    for bad_base in ["--force", "--detach", "-c", "main..evil"] {
        let res = ws
            .rpc(
                "session.create",
                json!({
                    "harness": "echo",
                    "root": root,
                    "path": "demo",
                    "worktree": { "enabled": true, "base": bad_base }
                }),
                Some(&format!("op_bad_base_{}", Ulid::new())),
            )
            .await;
        assert_eq!(res["ok"], false, "bad base {bad_base} should fail: {res}");
        assert_eq!(res["e"]["code"], "BAD_REQUEST");
    }

    // 2. Malicious worktree.branch ("." / "-x" / "HEAD") MUST be rejected with BAD_REQUEST
    for bad_branch in [".", "-x", "HEAD", "foo.lock", "a@{1}"] {
        let res = ws
            .rpc(
                "session.create",
                json!({
                    "harness": "echo",
                    "root": root,
                    "path": "demo",
                    "worktree": { "enabled": true, "branch": bad_branch }
                }),
                Some(&format!("op_bad_br_{}", Ulid::new())),
            )
            .await;
        assert_eq!(
            res["ok"], false,
            "bad branch {bad_branch} should fail: {res}"
        );
        assert_eq!(res["e"]["code"], "BAD_REQUEST");
    }

    // 3. Valid worktree creation, then test pathspec magic rejection + worktree.remove fail-closed!
    let created = ws
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root,
                "path": "demo",
                "worktree": { "enabled": true, "branch": "agent/p0-test", "base": "main" }
            }),
            Some("op_wt_ok"),
        )
        .await;
    assert_eq!(created["ok"], true, "valid worktree failed: {created}");
    let sid = created["r"]["sid"].as_str().unwrap().to_string();

    // Pathspec magic in git.commit and git.diff MUST be rejected!
    let bad_commit = ws
        .rpc(
            "git.commit",
            json!({ "sid": sid, "message": "test", "paths": [":/"] }),
            Some("op_bad_pathspec_commit"),
        )
        .await;
    assert_eq!(bad_commit["ok"], false);
    assert_eq!(bad_commit["e"]["code"], "BAD_REQUEST");

    let bad_diff = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "uncommitted", "path": ":(top)README.md" }),
            None,
        )
        .await;
    assert_eq!(bad_diff["ok"], false);
    assert_eq!(bad_diff["e"]["code"], "BAD_REQUEST");

    // git.pr with option-injection base MUST be rejected!
    git_cmd(
        &repo,
        &[
            "remote",
            "add",
            "origin",
            "https://github.com/example/demo.git",
        ],
    );
    let bad_pr = ws
        .rpc(
            "git.pr",
            json!({ "sid": sid, "title": "My PR", "base": "--draft" }),
            Some("op_bad_pr_base"),
        )
        .await;
    assert_eq!(bad_pr["ok"], false);
    assert_eq!(bad_pr["e"]["code"], "BAD_REQUEST");

    // worktree.remove fail-closed when `git log <base>..<branch>` fails (e.g., deleted/missing base ref)!
    let wt_info = rt.db.get_session_worktree_info(&sid).unwrap().unwrap();
    let broken_wt = StoredWorktree {
        path: wt_info.path.clone(),
        branch: wt_info.branch.clone(),
        base: "nonexistent-base-ref".to_string(),
    };
    rt.db
        .set_session_worktree_info(&sid, Some(&broken_wt))
        .unwrap();

    let rm_no_force = ws
        .rpc(
            "worktree.remove",
            json!({ "sid": sid, "force": false }),
            Some("op_rm_failclosed"),
        )
        .await;
    assert_eq!(rm_no_force["ok"], false);
    assert_eq!(
        rm_no_force["e"]["code"], "WORKTREE_DIRTY",
        "worktree.remove must fail closed with WORKTREE_DIRTY when git log fails: {rm_no_force}"
    );
    assert!(
        Path::new(&wt_info.path).exists(),
        "worktree directory must NOT be deleted when git log fails and force=false"
    );

    // With force=true it cleanly removes the worktree
    let rm_force = ws
        .rpc(
            "worktree.remove",
            json!({ "sid": sid, "force": true }),
            Some("op_rm_force"),
        )
        .await;
    assert_eq!(rm_force["ok"], true, "forced remove failed: {rm_force}");
    assert!(!Path::new(&wt_info.path).exists());

    server.shutdown().await;
}

// ============================================================================
// P0-07: Single-instance lock, read-only DB, and local IPC preserve running receipts
// ============================================================================
#[tokio::test]
async fn p0_07_read_only_db_single_instance_lock_and_local_ipc() {
    let tmp = TempDir::new("p0-07");
    let data_dir = tmp.path().join("hub");
    let paths = HubPaths::from_root(&data_dir);

    assert!(!InstanceLock::is_held(&paths));

    let rt = HubRuntime::start_with_adapters(
        paths.clone(),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    assert!(InstanceLock::is_held(&paths));

    let ipc = start_ipc_server(Arc::clone(&rt)).unwrap();

    // Insert an active in-flight `running` receipt
    assert!(
        rt.db
            .insert_running_receipt("dev1", "op_live_1", "turn.send", "hash_abc", now_ms())
            .unwrap()
    );

    // 1. A second HubRuntime::start on the same data_dir MUST fail with AlreadyRunning
    //    and MUST NOT corrupt the running receipt!
    let err = HubRuntime::start(
        paths.clone(),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
    )
    .await
    .err()
    .expect("second HubRuntime::start should fail while instance lock is held");
    assert!(
        matches!(err, HubError::AlreadyRunning { .. }),
        "expected AlreadyRunning error, got: {err:?}"
    );
    assert_eq!(
        rt.db
            .get_receipt("dev1", "op_live_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );

    // 2. Local IPC serves live status, doctor, storage, export-diagnostics without touching receipts
    let status = query_ipc(&paths, "status")
        .await
        .unwrap()
        .expect("IPC status response");
    assert_eq!(status["running"], true);
    assert_eq!(status["instance"], rt.pki.instance_id());

    let doctor = query_ipc(&paths, "doctor")
        .await
        .unwrap()
        .expect("IPC doctor response");
    assert_eq!(doctor["running"], true);
    assert_eq!(doctor["schemaVersion"], 1);

    let storage = query_ipc(&paths, "storage")
        .await
        .unwrap()
        .expect("IPC storage response");
    assert!(storage["dbBytes"].as_u64().unwrap_or(0) > 0);

    let diag = query_ipc(&paths, "export-diagnostics")
        .await
        .unwrap()
        .expect("IPC diagnostics response");
    assert_eq!(diag["instance"], rt.pki.instance_id());

    // 3. Opening DB read-only while daemon runs preserves running receipt and forbids writes
    let ro = Database::open_read_only(&paths.db_file()).unwrap();
    assert_eq!(
        ro.get_receipt("dev1", "op_live_1").unwrap().unwrap().state,
        OpState::Running
    );
    assert!(
        ro.set_meta("should_fail", "1").is_err(),
        "read-only DB must reject writes"
    );
    drop(ro);

    // Verify receipt is STILL running on live daemon
    assert_eq!(
        rt.db
            .get_receipt("dev1", "op_live_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );

    // 4. Shut down daemon -> lock released, IPC returns None, read-only open STILL preserves receipt,
    //    and restarting a fresh daemon recovers running -> unknown!
    ipc.shutdown().await;
    drop(rt);
    // Tasks that are ending may hold the runtime, and with it the lock, for a moment.
    let dropped = std::time::Instant::now();
    while InstanceLock::is_held(&paths) && dropped.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!InstanceLock::is_held(&paths));
    assert!(query_ipc(&paths, "status").await.unwrap().is_none());

    let ro_offline = Database::open_read_only(&paths.db_file()).unwrap();
    assert_eq!(
        ro_offline
            .get_receipt("dev1", "op_live_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );
    drop(ro_offline);

    // Fresh primary daemon startup acquires exclusive lock and recovers orphaned running receipt -> unknown
    let rt2 = HubRuntime::start_with_adapters(
        paths.clone(),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    assert_eq!(
        rt2.db
            .get_receipt("dev1", "op_live_1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Unknown
    );
}

#[test]
fn p0_04_mode_validation_rejects_arbitrary_unknown_strings_on_non_empty_caps() {
    let custom_info = HarnessInfo {
        apps: Vec::new(),
        source: Default::default(),
        id: HarnessId::Dsh,
        installed: true,
        enabled: true,
        version: Some("0.1.2".to_string()),
        untested: None,
        state: HarnessState::Ready,
        error: None,
        caps: Capabilities {
            modes: vec![
                ModeInfo {
                    id: "read-only".to_string(),
                    norm: NormMode::Ask,
                    rank: 1,
                    label_key: "mode.read_only".to_string(),
                },
                ModeInfo {
                    id: "workspace-write".to_string(),
                    norm: NormMode::AutoEdit,
                    rank: 2,
                    label_key: "mode.auto_edit".to_string(),
                },
                ModeInfo {
                    id: "danger-full-access".to_string(),
                    norm: NormMode::Full,
                    rank: 3,
                    label_key: "mode.full".to_string(),
                },
            ],
            ..Capabilities::default()
        },
        models: None,
    };

    // Known rank-3 mode rejected with CAP_EXCEEDED under AutoEdit
    let cap_err = validate_mode_against_cap(&custom_info, "danger-full-access", NormMode::AutoEdit)
        .unwrap_err();
    assert_eq!(cap_err.into_error_body().code, ErrorCode::CapExceeded);

    // Unknown mode rejected with BAD_REQUEST even under Full
    let bad_err =
        validate_mode_against_cap(&custom_info, "totally-made-up", NormMode::Full).unwrap_err();
    assert_eq!(bad_err.into_error_body().code, ErrorCode::BadRequest);
}

#[tokio::test]
async fn p0_04_session_config_forwards_canonical_resolved_mode_id() {
    use async_trait::async_trait;
    use hub_adapters::{
        AdapterError, AdapterResult, AppliedConfig, ApprovalDecision, BgSnapshot, ConfigPatch,
        EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef, ListQuery,
        LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq, ProbeResult,
        QuestionAnswers, QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode, SpectateHandle,
        TurnRef, UserInput,
    };
    use hub_proto::{Quota, QuotaState, SessionConfig};
    use std::sync::Mutex;

    struct RecordingLive {
        native_id: String,
        recorded_modes: Arc<Mutex<Vec<String>>>,
        _sink: EventSink,
    }

    #[async_trait]
    impl LiveSession for RecordingLive {
        fn native_id(&self) -> &str {
            &self.native_id
        }
        async fn send(&mut self, _input: UserInput, _mode: SendMode) -> AdapterResult<TurnRef> {
            Ok(TurnRef {
                turn_id: "t1".into(),
            })
        }
        async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
            Ok(Vec::new())
        }
        async fn remove_native_queued(&mut self, _id: &str) -> AdapterResult<()> {
            Ok(())
        }
        async fn interrupt(&mut self) -> AdapterResult<()> {
            Ok(())
        }
        async fn answer_approval(&mut self, _id: &str, _d: ApprovalDecision) -> AdapterResult<()> {
            Ok(())
        }
        async fn answer_question(&mut self, _id: &str, _a: QuestionAnswers) -> AdapterResult<()> {
            Ok(())
        }
        async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
            if let Some(m) = patch.mode.clone() {
                self.recorded_modes.lock().unwrap().push(m);
            }
            Ok(AppliedConfig {
                config: SessionConfig {
                    model: patch.model,
                    effort: patch.effort,
                    mode: patch.mode.unwrap_or_else(|| "acceptEdits".to_string()),
                    norm: NormMode::AutoEdit,
                    fast: patch.fast,
                },
            })
        }
        async fn compact(&mut self) -> AdapterResult<()> {
            Ok(())
        }
        async fn rename(&mut self, _title: &str) -> AdapterResult<()> {
            Ok(())
        }
        async fn agent_items(
            &mut self,
            _agent_id: &str,
            _page: PageReq,
        ) -> AdapterResult<HistoryPage> {
            Ok(HistoryPage {
                items: Vec::new(),
                more: false,
            })
        }
        async fn fork(&mut self, _at: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
            Err(AdapterError::Unsupported("fork".into()))
        }
        async fn rewind_conversation(
            &mut self,
            _before_turn: &TurnRef,
        ) -> AdapterResult<RewindOutcome> {
            Ok(RewindOutcome::Unsupported)
        }
        async fn background(&mut self) -> AdapterResult<BgSnapshot> {
            Ok(BgSnapshot::default())
        }
        async fn stop_background(&mut self, _task_id: &str) -> AdapterResult<()> {
            Ok(())
        }
        async fn close(self: Box<Self>) -> AdapterResult<()> {
            Ok(())
        }
    }

    struct RecordingClaudeLikeAdapter {
        recorded_modes: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl HarnessAdapter for RecordingClaudeLikeAdapter {
        fn id(&self) -> HarnessId {
            HarnessId::Claude
        }
        async fn probe(&self, _env: &LoginEnv) -> ProbeResult {
            ProbeResult {
                id: HarnessId::Claude,
                installed: true,
                executable: None,
                version: Some("2.1.0".into()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: hub_adapters::claude::claude_capabilities(),
                models: Vec::new(),
            }
        }
        async fn list_sessions(&self, _q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        }
        async fn read_history(
            &self,
            _native_id: &str,
            _page: PageReq,
        ) -> AdapterResult<HistoryPage> {
            Ok(HistoryPage {
                items: Vec::new(),
                more: false,
            })
        }
        async fn open(
            &self,
            spec: OpenSpec,
            sink: EventSink,
        ) -> AdapterResult<Box<dyn LiveSession>> {
            if let Some(m) = spec.config.mode {
                self.recorded_modes.lock().unwrap().push(m);
            }
            Ok(Box::new(RecordingLive {
                native_id: format!("rec_{}", Ulid::new()),
                recorded_modes: Arc::clone(&self.recorded_modes),
                _sink: sink,
            }))
        }
        async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
            Ok(Vec::new())
        }
        async fn spectate(
            &self,
            _native_id: &str,
            _sink: EventSink,
        ) -> AdapterResult<SpectateHandle> {
            Err(AdapterError::Unsupported("spectate".into()))
        }
        async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<hub_proto::ModelInfo>> {
            Ok(Vec::new())
        }
        async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
            Ok(QuotaSnapshot {
                quota: Quota {
                    harness: HarnessId::Claude,
                    plan: None,
                    updated_at: now_ms(),
                    windows: Vec::new(),
                    usage: None,
                    state: QuotaState::Unavailable,
                    limited: None,
                    reason: None,
                },
            })
        }
        async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
            Ok(EnvSnapshot::default())
        }
        async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
            Ok(())
        }
        async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
            Err(AdapterError::Unsupported("oneshot".into()))
        }
    }

    let tmp = TempDir::new("p0-04-canon");
    let root = tmp.path().join("workspace");
    let proj = root.join("proj");
    fs::create_dir_all(&proj).unwrap();

    let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.path().join("hub")),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(RecordingClaudeLikeAdapter {
            recorded_modes: Arc::clone(&recorded),
        })],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (key, dev) = pair_device(&rt, server.local_addr, "CanonPhone").await;
    let mut ws = WsClient::connect(
        server.local_addr,
        rt.pki.server_name(),
        rt.pki.ca_der(),
        &dev.certificate,
        &key,
    )
    .await;
    assert_eq!(ws.hello(None).await["ok"], true);

    // Create with canonical "ask" -> adapter receives "default"
    let created = ws
        .rpc(
            "session.create",
            json!({
                "harness": "claude",
                "root": root,
                "path": "proj",
                "config": { "mode": "ask" }
            }),
            Some("op_canon_create"),
        )
        .await;
    assert_eq!(created["ok"], true);
    let sid = created["r"]["sid"].as_str().unwrap().to_string();

    // Update via session.config with canonical "auto_edit" -> live.set_config MUST receive "acceptEdits" (never raw "auto_edit")!
    let cfg_res = ws
        .rpc(
            "session.config",
            json!({ "sid": sid, "mode": "auto_edit" }),
            Some("op_canon_cfg"),
        )
        .await;
    assert_eq!(cfg_res["ok"], true);
    assert_eq!(
        *recorded.lock().unwrap(),
        vec!["default".to_string(), "acceptEdits".to_string()]
    );

    server.shutdown().await;
}
