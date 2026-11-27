use futures_util::{SinkExt, StreamExt};
use hub_core::paths::HubPaths;
use hub_core::pki::{extract_first_cert_der, extract_private_key_der};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_proto::{
    ConnectionScope, DeviceKind, PairRequest, PairResponse, TextHelperInputKind, TextHelperRect,
};
use hub_texthelper::{
    DisplayGeometry, FocusKind, PermissionState, RawFocusObservation, TextHelperBackend,
    TextHelperManager,
};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, ServerName};
use serde_json::{Value, json};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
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
        let p = std::env::temp_dir().join(format!("rdhub-m7-{prefix}-{}", Ulid::new()));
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

struct MockTextHelperBackend {
    displays: Vec<DisplayGeometry>,
    obs: Mutex<RawFocusObservation>,
}

impl TextHelperBackend for MockTextHelperBackend {
    fn permission_state(&self) -> PermissionState {
        PermissionState::Granted
    }
    fn desktop_id(&self) -> String {
        "macos:console:501".to_string()
    }
    fn active_displays(&self) -> Vec<DisplayGeometry> {
        self.displays.clone()
    }
    fn observe_focus(&self) -> RawFocusObservation {
        self.obs.lock().unwrap().clone()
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

async fn connect_ws(
    rt: &Arc<HubRuntime>,
    addr: SocketAddr,
    pair: &PairResponse,
    key: &KeyPair,
    scope: ConnectionScope,
) -> tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>> {
    let tls_auth = build_client_tls(rt.pki.ca_der(), Some((&pair.certificate, key)));
    let tcp = TcpStream::connect(addr).await.unwrap();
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
    let hello = ws_rpc(
        &mut ws,
        "hub.hello",
        json!({
            "protocol": { "min": 2, "max": 2 },
            "scope": scope,
            "client": { "app": "rd-harmony", "version": "2.0", "device": "Mate80", "locale": "zh-CN" }
        }),
    )
    .await;
    assert_eq!(hello["ok"], true);
    ws
}

async fn ws_rpc(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    method: &str,
    params: Value,
) -> Value {
    let id = Ulid::new().to_string();
    let frame = json!({ "t": "req", "id": id, "m": method, "p": params });
    ws.send(WsMessage::Text(frame.to_string().into()))
        .await
        .unwrap();
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("ws rpc timeout")
            .expect("ws open")
            .expect("ws ok");
        if let WsMessage::Text(txt) = msg {
            let v: Value = serde_json::from_str(txt.as_str()).unwrap();
            if v["t"] == "res" && v["id"] == id {
                return v;
            }
        }
    }
}

#[tokio::test]
async fn m7_texthelper_ws_scope_binding_confirmation_snapshot_release_and_disconnect() {
    let tmp = TempDir::new("ws");
    let data_dir = tmp.path().join("hub-data");

    let display = DisplayGeometry {
        display_id: 0,
        label: "Built-in Retina (3024×1964)".to_string(),
        bounds_pt: TextHelperRect {
            x: 0.0,
            y: 0.0,
            width: 1512.0,
            height: 982.0,
        },
        pixels_width: 3024,
        pixels_height: 1964,
        scale_x: 2.0,
        scale_y: 2.0,
        physical_frame: TextHelperRect {
            x: 0.0,
            y: 0.0,
            width: 3024.0,
            height: 1964.0,
        },
        is_main: true,
    };

    let backend = Arc::new(MockTextHelperBackend {
        displays: vec![display.clone()],
        obs: Mutex::new(RawFocusObservation {
            available: true,
            reason: None,
            desktop_id: "macos:console:501".to_string(),
            rdp_session_id: None,
            display_id: Some(0),
            capture_rects: vec![display.physical_frame],
            desktop_rect: display.physical_frame,
            focus_kind: FocusKind::Editable,
            raw_focus_token: Some("9901:cafe:AXTextField".to_string()),
            editable: true,
            read_only: false,
            enabled: true,
            visible: true,
            input_kind: TextHelperInputKind::Text,
            control_rect_px: Some(TextHelperRect {
                x: 400.0,
                y: 600.0,
                width: 800.0,
                height: 60.0,
            }),
            caret_rect_px: Some(TextHelperRect {
                x: 420.0,
                y: 608.0,
                width: 0.0,
                height: 44.0,
            }),
        }),
    });

    let th_mgr = Arc::new(TextHelperManager::new(backend.clone()));
    let rt = HubRuntime::start_with_adapters_and_texthelper(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        Vec::new(),
        th_mgr,
    )
    .await
    .unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();

    // Pair device
    let invite = rt.create_pair_invite().unwrap();
    let (key, csr) = gen_csr("Mate80");
    let pair_body = serde_json::to_vec(&PairRequest {
        code: invite.payload.k,
        csr,
        name: "Mate80".to_string(),
        kind: DeviceKind::Phone,
    })
    .unwrap();
    let (st, resp_bytes) = tls_post(
        server.local_addr,
        rt.pki.server_name(),
        build_client_tls(rt.pki.ca_der(), None),
        "/v2/pair",
        &pair_body,
    )
    .await;
    assert_eq!(st, 200);
    let pair: PairResponse = serde_json::from_slice(&resp_bytes).unwrap();

    // Connect with scope: "texthelper"
    let mut ws = connect_ws(
        &rt,
        server.local_addr,
        &pair,
        &key,
        ConnectionScope::Texthelper,
    )
    .await;

    // 1. AI/git/fs/session RPCs MUST be rejected with SCOPE_FORBIDDEN
    for forbidden_method in ["session.list", "project.list", "quota.read"] {
        let resp = ws_rpc(&mut ws, forbidden_method, json!({})).await;
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["e"]["code"], "SCOPE_FORBIDDEN");
    }

    let conn_key = "b".repeat(64);
    let bind_params = json!({
        "protocol": "rustdesk",
        "connectionKey": conn_key,
        "ownerNonce": "owner_nonce_hex_1234",
        "displayId": 0,
        "frameWidth": 1512,
        "frameHeight": 982,
        "protocolSessionId": ""
    });

    // 2. Mismatched aspect ratio -> CAPTURE_BINDING_MISMATCH
    let mismatch = ws_rpc(
        &mut ws,
        "texthelper.bind",
        json!({
            "protocol": "rustdesk",
            "connectionKey": conn_key,
            "ownerNonce": "owner_nonce_hex_1234",
            "displayId": 0,
            "frameWidth": 1920,
            "frameHeight": 1080,
            "protocolSessionId": ""
        }),
    )
    .await;
    assert_eq!(mismatch["ok"], false);
    assert_eq!(mismatch["e"]["code"], "CAPTURE_BINDING_MISMATCH");

    // 3. First valid bind -> TEXT_BINDING_PENDING & queued in HubRuntime
    let pending_resp = ws_rpc(&mut ws, "texthelper.bind", bind_params.clone()).await;
    assert_eq!(pending_resp["ok"], false);
    assert_eq!(pending_resp["e"]["code"], "TEXT_BINDING_PENDING");
    let pending_list = rt.list_pending_text_bindings();
    assert_eq!(pending_list.len(), 1);
    let binding_id = pending_list[0].binding_id.clone();

    // Deny clears pending; calling bind again re-creates pending
    assert!(rt.deny_text_binding(&binding_id).unwrap());
    assert!(rt.list_pending_text_bindings().is_empty());
    let pending_resp2 = ws_rpc(&mut ws, "texthelper.bind", bind_params.clone()).await;
    assert_eq!(pending_resp2["e"]["code"], "TEXT_BINDING_PENDING");
    let binding_id2 = rt.list_pending_text_bindings()[0].binding_id.clone();

    // 4. Approve on host -> persists in SQLite text_bindings
    let approved = rt.approve_text_binding(&binding_id2, Some(0)).unwrap();
    assert_eq!(approved.id, binding_id2);
    assert_eq!(
        rt.list_text_bindings(Some(&pair.device_id)).unwrap().len(),
        1
    );

    // 5. Second texthelper.bind succeeds and matches HarmonyOS hubTextBinding 5-key contract
    let bind_ok = ws_rpc(&mut ws, "texthelper.bind", bind_params.clone()).await;
    assert_eq!(bind_ok["ok"], true, "bind failed: {bind_ok}");
    let r = bind_ok["r"].as_object().unwrap();
    assert_eq!(r.len(), 5, "hubTextBinding expects exact 5 keys");
    let lease = r["lease"].as_str().unwrap().to_string();
    assert_eq!(r["ttlMs"].as_u64().unwrap(), 15_000);
    assert_eq!(r["desktopBinding"].as_str().unwrap(), "macos:console:501");
    assert_eq!(r["bindingId"].as_str().unwrap(), binding_id2);
    assert_eq!(rt.texthelper_status().active_leases, 1);

    // 6. texthelper.snapshot returns exact 14-key HarmonyOS hubTextSnapshot contract
    let snap1 = ws_rpc(
        &mut ws,
        "texthelper.snapshot",
        json!({ "lease": lease, "ownerNonce": "owner_nonce_hex_1234" }),
    )
    .await;
    assert_eq!(snap1["ok"], true, "snapshot failed: {snap1}");
    let sr = snap1["r"].as_object().unwrap();
    assert_eq!(sr.len(), 14, "hubTextSnapshot expects exact 14 keys");
    assert_eq!(sr["sequence"], 1);
    assert_eq!(sr["available"], true);
    assert_eq!(sr["reason"], "ready");
    assert_eq!(sr["focus"], true);
    assert_eq!(sr["geometry"], true);
    let target = sr["target"].as_object().unwrap();
    assert_eq!(target.len(), 8);
    assert_eq!(target["inputKind"], "text");
    let token = target["focusToken"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    assert!(
        token
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );
    // Scaled from 3024x1964 -> 1512x982 (0.5x)
    assert_eq!(target["controlRect"]["x"].as_f64().unwrap(), 200.0);
    assert_eq!(target["controlRect"]["y"].as_f64().unwrap(), 300.0);
    assert_eq!(target["controlRect"]["width"].as_f64().unwrap(), 400.0);
    assert_eq!(target["controlRect"]["height"].as_f64().unwrap(), 30.0);
    assert!(target["caretRect"]["width"].as_f64().unwrap() >= 1.0);

    // 7. texthelper.release clears lease -> subsequent snapshot returns LEASE_EXPIRED
    let rel = ws_rpc(&mut ws, "texthelper.release", json!({ "lease": lease })).await;
    assert_eq!(rel["ok"], true);
    assert_eq!(rt.texthelper_status().active_leases, 0);
    let after_rel = ws_rpc(
        &mut ws,
        "texthelper.snapshot",
        json!({ "lease": lease, "ownerNonce": "owner_nonce_hex_1234" }),
    )
    .await;
    assert_eq!(after_rel["ok"], false);
    assert_eq!(after_rel["e"]["code"], "LEASE_EXPIRED");

    // 8. Re-bind, then close WS -> disconnect automatically releases leases!
    let bind2 = ws_rpc(&mut ws, "texthelper.bind", bind_params.clone()).await;
    assert_eq!(bind2["ok"], true);
    assert_eq!(rt.texthelper_status().active_leases, 1);
    let _ = ws.close(None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        rt.texthelper_status().active_leases,
        0,
        "WS disconnect must release owned texthelper leases"
    );

    // 9. Scope "full" can also bind, and disabling module returns MODULE_DISABLED
    let mut ws_full = connect_ws(&rt, server.local_addr, &pair, &key, ConnectionScope::Full).await;
    let bind_full = ws_rpc(&mut ws_full, "texthelper.bind", bind_params.clone()).await;
    assert_eq!(bind_full["ok"], true);
    assert_eq!(rt.texthelper_status().active_leases, 1);

    rt.set_text_helper_enabled(false).unwrap();
    assert_eq!(rt.texthelper_status().active_leases, 0);
    let disabled = ws_rpc(&mut ws_full, "texthelper.bind", bind_params).await;
    assert_eq!(disabled["ok"], false);
    assert_eq!(disabled["e"]["code"], "MODULE_DISABLED");

    // 10. Revoking persisted binding removes it from SQLite
    assert!(rt.revoke_text_binding(&binding_id2).unwrap());
    assert!(rt.list_text_bindings(None).unwrap().is_empty());

    server.shutdown().await;
}
