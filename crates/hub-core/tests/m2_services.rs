use futures_util::{SinkExt, StreamExt};
use hub_adapters::testing::echo::EchoAdapter;
use hub_core::diagnostics::sanitize_log_text;
use hub_core::paths::HubPaths;
use hub_core::pki::{extract_first_cert_der, extract_private_key_der};
use hub_core::runtime::{HubRuntime, RuntimeTuning};
use hub_core::server::start_server;
use hub_core::spectate::{LogTailChunk, read_log_delta};
use hub_core::storage::now_ms;
use hub_proto::{
    DeviceKind, HarnessId, NormMode, PairRequest, PairResponse, Quota, QuotaLimited, QuotaState,
    SessionControl,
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
        let p = std::env::temp_dir().join(format!("rdhub-m2-{prefix}-{}", Ulid::new()));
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

fn git_cmd(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .output()
        .expect("git command failed to start");
    assert!(
        out.status.success(),
        "git {:?} failed in {:?}: {}",
        args,
        dir,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_temp_git_repo(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    git_cmd(dir, &["init", "-b", "main"]);
    // Git for Windows turns autocrlf on system-wide; these tests compare file bytes.
    git_cmd(dir, &["config", "core.autocrlf", "false"]);
    git_cmd(dir, &["config", "user.name", "RD Test"]);
    git_cmd(dir, &["config", "user.email", "rd-test@example.com"]);
    git_cmd(dir, &["config", "commit.gpgsign", "false"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("README.md"), "# Demo Repo\n").unwrap();
    fs::write(
        dir.join("src/main.rs"),
        "fn main() {\n    println!(\"v1\");\n}\n",
    )
    .unwrap();
    git_cmd(dir, &["add", "-A"]);
    git_cmd(dir, &["commit", "-m", "initial commit"]);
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
) -> (u16, Vec<u8>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(tls_cfg);
    let sni = ServerName::try_from(server_name.to_string()).unwrap();
    let mut stream = connector.connect(sni, tcp).await.unwrap();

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
    let _ = stream.read_to_end(&mut raw).await;
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head_str = String::from_utf8_lossy(&raw[..sep]);
    let status: u16 = head_str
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

struct WsClient {
    ws: tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>,
    events: Vec<Value>,
}

impl WsClient {
    async fn pair_and_connect(
        rt: &Arc<HubRuntime>,
        addr: SocketAddr,
    ) -> (Self, KeyPair, PairResponse) {
        let invite = rt.create_pair_invite().unwrap();
        let (key, csr) = gen_csr("M2Tester");
        let tls = build_client_tls(rt.pki.ca_der(), None);
        let body = serde_json::to_vec(&PairRequest {
            code: invite.payload.k,
            csr,
            name: "M2Tester".to_string(),
            kind: DeviceKind::Tablet,
        })
        .unwrap();
        let (st, resp_bytes) = tls_http_request(
            addr,
            rt.pki.server_name(),
            tls,
            "POST",
            "/v2/pair",
            &[("Content-Type", "application/json")],
            &body,
        )
        .await;
        assert_eq!(st, 200);
        let pair: PairResponse = serde_json::from_slice(&resp_bytes).unwrap();

        let tls_auth = build_client_tls(rt.pki.ca_der(), Some((&pair.certificate, &key)));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let sni = ServerName::try_from(rt.pki.server_name().to_string()).unwrap();
        let tls_stream = TlsConnector::from(tls_auth)
            .connect(sni, tcp)
            .await
            .unwrap();
        let url = format!("wss://{}/v2/ws", rt.pki.server_name());
        let (ws, _) = tokio_tungstenite::client_async(url, tls_stream)
            .await
            .unwrap();
        let mut client = Self {
            ws,
            events: Vec::new(),
        };
        let hello = client
            .rpc(
                "hub.hello",
                json!({
                    "protocol": { "min": 2, "max": 2 },
                    "client": { "app": "m2-test", "version": "1.0", "device": "Pad", "locale": "en-US" }
                }),
                None,
            )
            .await;
        assert_eq!(hello["ok"], true);
        (client, key, pair)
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
            let msg = tokio::time::timeout(Duration::from_secs(10), self.ws.next())
                .await
                .expect("rpc timeout")
                .expect("ws open")
                .expect("ws ok");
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
                _ => {}
            }
        }
    }

    async fn wait_event<F>(&mut self, timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        if let Some(i) = self.events.iter().position(&mut pred) {
            return self.events.remove(i);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = tokio::time::timeout(rem, self.ws.next())
                .await
                .expect("event timeout")
                .expect("ws open")
                .expect("ws ok");
            if let WsMessage::Text(txt) = msg {
                let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                if v["t"] == "ev" {
                    if pred(&v) {
                        return v;
                    }
                    self.events.push(v);
                }
            }
        }
    }
}

#[tokio::test]
async fn m2_git_state_diff_draft_commit_push_and_pr() {
    let tmp = TempDir::new("git");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let repo_dir = root_dir.join("demo-repo");
    let non_repo_dir = root_dir.join("plain-dir");
    let bare_remote = tmp.path().join("origin.git");
    fs::create_dir_all(&non_repo_dir).unwrap();
    init_temp_git_repo(&repo_dir);
    fs::create_dir_all(&bare_remote).unwrap();
    git_cmd(&bare_remote, &["init", "--bare", "-b", "main"]);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root_dir).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (mut ws, key, pair) = WsClient::pair_and_connect(&rt, server.local_addr).await;

    // Non-repo session -> NOT_A_REPO
    let plain_sid = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_dir, "path": "plain-dir" }),
            Some("op_plain"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();
    let non_repo_res = ws.rpc("git.state", json!({ "sid": plain_sid }), None).await;
    assert_eq!(non_repo_res["ok"], false);
    assert_eq!(non_repo_res["e"]["code"], "NOT_A_REPO");

    // Git repo session
    let sid = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_dir, "path": "demo-repo" }),
            Some("op_repo"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();

    // project.list includes passive git branch & dirty flag
    let projects = ws.rpc("project.list", json!({}), None).await;
    let demo_proj = projects["r"]["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == "demo-repo")
        .unwrap();
    assert_eq!(demo_proj["git"]["branch"], "main");
    assert_eq!(demo_proj["git"]["dirty"], false);

    // Push without remote -> NO_REMOTE
    let no_rem = ws
        .rpc("git.push", json!({ "sid": sid }), Some("op_push_norem"))
        .await;
    assert_eq!(no_rem["ok"], false);
    assert_eq!(no_rem["e"]["code"], "NO_REMOTE");

    // Modify tracked file, add untracked file & binary file
    fs::write(
        repo_dir.join("src/main.rs"),
        "fn main() {\n    println!(\"v2\");\n    println!(\"more\");\n}\n",
    )
    .unwrap();
    fs::write(repo_dir.join("untracked.txt"), "hello untracked\nline2\n").unwrap();
    fs::write(repo_dir.join("asset.bin"), b"\x00\x01\x02\x03binary").unwrap();

    // git.state reflects all 3 changes
    let st = ws.rpc("git.state", json!({ "sid": sid }), None).await;
    assert_eq!(st["ok"], true);
    assert_eq!(st["r"]["git"]["branch"], "main");
    assert_eq!(st["r"]["git"]["files"].as_array().unwrap().len(), 3);

    // git.diff (uncommitted) includes untracked + binary WITHOUT touching user's real .git/index!
    let diff = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "uncommitted" }),
            None,
        )
        .await;
    assert_eq!(diff["ok"], true);
    let diff_files = diff["r"]["files"].as_array().unwrap();
    assert!(diff_files.iter().any(|f| f["path"] == "untracked.txt"));
    assert!(
        diff_files
            .iter()
            .any(|f| f["path"] == "asset.bin" && f["binary"] == true)
    );
    // Verify real user index was NOT modified by uncommitted snapshot!
    assert!(
        git_cmd(&repo_dir, &["diff", "--cached", "--name-only"])
            .trim()
            .is_empty()
    );

    // git.diff with specific path returns unified diff stored as a BlobRef downloadable over HTTPS!
    let diff_file = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "uncommitted", "path": "src/main.rs" }),
            None,
        )
        .await;
    assert_eq!(diff_file["ok"], true);
    let patch_blob_id = diff_file["r"]["patch"]["id"].as_str().unwrap();
    let auth_tls = build_client_tls(rt.pki.ca_der(), Some((&pair.certificate, &key)));
    let (blob_st, blob_bytes) = tls_http_request(
        server.local_addr,
        rt.pki.server_name(),
        auth_tls,
        "GET",
        &format!("/v2/blob/{patch_blob_id}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(blob_st, 200);
    let patch_text = String::from_utf8(blob_bytes).unwrap();
    assert!(patch_text.contains("-    println!(\"v1\");"));
    assert!(patch_text.contains("+    println!(\"v2\");"));

    // allPatches returns every file with its inline patch in one response (wire: camelCase).
    let batch = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "uncommitted", "allPatches": true }),
            None,
        )
        .await;
    assert_eq!(batch["ok"], true);
    assert_eq!(batch["r"]["truncated"], false);
    let batch_files = batch["r"]["files"].as_array().unwrap();
    let main_patch = batch_files
        .iter()
        .find(|f| f["path"] == "src/main.rs")
        .unwrap()["patch"]
        .as_str()
        .unwrap();
    assert!(main_patch.contains("+    println!(\"v2\");"));
    assert!(
        batch_files
            .iter()
            .find(|f| f["path"] == "untracked.txt")
            .unwrap()["patch"]
            .as_str()
            .unwrap()
            .contains("+hello untracked")
    );
    assert!(
        batch_files
            .iter()
            .find(|f| f["path"] == "asset.bin")
            .unwrap()
            .get("patch")
            .is_none()
    );

    // Path traversal on git.diff rejected with PATH_OUTSIDE_ROOT
    let bad_diff = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "uncommitted", "path": "../outside" }),
            None,
        )
        .await;
    assert_eq!(bad_diff["ok"], false);
    assert_eq!(bad_diff["e"]["code"], "PATH_OUTSIDE_ROOT");

    // git.draft invokes adapter oneshot() when available (<=72 chars first line; falls back cleanly on error)
    let draft = ws
        .rpc("git.draft", json!({ "sid": sid }), Some("op_draft"))
        .await;
    assert_eq!(draft["ok"], true);
    let draft_msg = draft["r"]["message"].as_str().unwrap();
    assert!(!draft_msg.trim().is_empty());
    assert!(draft_msg.lines().next().unwrap().chars().count() <= 72);

    // git.commit commits changes cleanly; second commit with clean tree fails cleanly
    let commit = ws
        .rpc(
            "git.commit",
            json!({ "sid": sid, "message": "feat: update main and add files" }),
            Some("op_commit1"),
        )
        .await;
    assert_eq!(commit["ok"], true);
    assert_eq!(commit["r"]["commit"].as_str().unwrap().len(), 40);
    assert!(commit["r"]["git"]["files"].as_array().unwrap().is_empty());

    let commit_empty = ws
        .rpc(
            "git.commit",
            json!({ "sid": sid, "message": "empty" }),
            Some("op_commit2"),
        )
        .await;
    assert_eq!(commit_empty["ok"], false);
    assert_eq!(commit_empty["e"]["code"], "GIT_FAILED");

    // Add bare remote and push cleanly
    git_cmd(
        &repo_dir,
        &["remote", "add", "origin", bare_remote.to_str().unwrap()],
    );
    let push_ok = ws
        .rpc("git.push", json!({ "sid": sid }), Some("op_push1"))
        .await;
    assert_eq!(push_ok["ok"], true);

    // Simulate non-fast-forward remote divergence -> PUSH_REJECTED
    let clone2 = tmp.path().join("clone2");
    git_cmd(
        tmp.path(),
        &[
            "clone",
            bare_remote.to_str().unwrap(),
            clone2.to_str().unwrap(),
        ],
    );
    git_cmd(&clone2, &["config", "user.name", "Other"]);
    git_cmd(&clone2, &["config", "user.email", "other@example.com"]);
    git_cmd(&clone2, &["config", "commit.gpgsign", "false"]);
    fs::write(clone2.join("remote_change.txt"), "remote\n").unwrap();
    git_cmd(&clone2, &["add", "-A"]);
    git_cmd(&clone2, &["commit", "-m", "remote commit"]);
    git_cmd(&clone2, &["push", "origin", "main"]);

    fs::write(repo_dir.join("local_diverge.txt"), "local\n").unwrap();
    assert_eq!(
        ws.rpc(
            "git.commit",
            json!({ "sid": sid, "message": "local diverge" }),
            Some("op_commit3"),
        )
        .await["ok"],
        true
    );
    let push_rej = ws
        .rpc("git.push", json!({ "sid": sid }), Some("op_push_rej"))
        .await;
    assert_eq!(push_rej["ok"], false);
    assert_eq!(push_rej["e"]["code"], "PUSH_REJECTED");

    // git.pr web URL fallback for Gitee remote (does not require external network!)
    git_cmd(
        &repo_dir,
        &[
            "remote",
            "set-url",
            "origin",
            "https://gitee.com/acme/demo.git",
        ],
    );
    let pr_gitee = ws
        .rpc(
            "git.pr",
            json!({ "sid": sid, "title": "Add feature" }),
            Some("op_pr_gitee"),
        )
        .await;
    assert_eq!(pr_gitee["ok"], true);
    assert_eq!(
        pr_gitee["r"]["url"],
        "https://gitee.com/acme/demo/pull/new/main"
    );

    // Branch diff scope works
    git_cmd(&repo_dir, &["checkout", "-b", "feat-x"]);
    fs::write(repo_dir.join("feat.txt"), "feature line\n").unwrap();
    let branch_diff = ws
        .rpc("git.diff", json!({ "sid": sid, "scope": "branch" }), None)
        .await;
    assert_eq!(branch_diff["ok"], true);
    assert!(
        branch_diff["r"]["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["path"] == "feat.txt")
    );

    server.shutdown().await;
}

#[tokio::test]
async fn m2_worktree_lifecycle_and_dirty_protection() {
    let tmp = TempDir::new("worktree");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let repo_dir = root_dir.join("my-repo");
    let wt_base = tmp.path().join("worktrees");
    init_temp_git_repo(&repo_dir);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.set_worktree_dir(wt_base.to_string_lossy().into_owned())
        .unwrap();
    rt.add_root(&root_dir).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (mut ws, _, _) = WsClient::pair_and_connect(&rt, server.local_addr).await;

    let created = ws
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root_dir,
                "path": "my-repo",
                "worktree": { "enabled": true, "branch": "agent/wt-test", "base": "main" }
            }),
            Some("op_wt_create"),
        )
        .await;
    assert_eq!(created["ok"], true);
    let sid = created["r"]["sid"].as_str().unwrap().to_string();

    let stored_wt = rt.db.get_session_worktree_info(&sid).unwrap().unwrap();
    assert_eq!(stored_wt.branch, "agent/wt-test");
    assert_eq!(stored_wt.base, "main");
    let wt_path = PathBuf::from(&stored_wt.path);
    assert!(wt_path.is_dir());

    // Uncommitted change in worktree -> worktree.remove without force returns WORKTREE_DIRTY
    fs::write(wt_path.join("dirty.txt"), "uncommitted").unwrap();
    let rm_dirty = ws
        .rpc("worktree.remove", json!({ "sid": sid }), Some("op_wt_rm1"))
        .await;
    assert_eq!(rm_dirty["ok"], false);
    assert_eq!(rm_dirty["e"]["code"], "WORKTREE_DIRTY");

    // Commit change (now unmerged commit ahead of main) -> STILL returns WORKTREE_DIRTY without force!
    assert_eq!(
        ws.rpc(
            "git.commit",
            json!({ "sid": sid, "message": "worktree commit" }),
            Some("op_wt_commit"),
        )
        .await["ok"],
        true
    );
    let rm_unmerged = ws
        .rpc("worktree.remove", json!({ "sid": sid }), Some("op_wt_rm2"))
        .await;
    assert_eq!(rm_unmerged["ok"], false);
    assert_eq!(rm_unmerged["e"]["code"], "WORKTREE_DIRTY");

    // With force=true -> succeeds and preserves the git branch!
    let rm_force = ws
        .rpc(
            "worktree.remove",
            json!({ "sid": sid, "force": true }),
            Some("op_wt_rm3"),
        )
        .await;
    assert_eq!(rm_force["ok"], true);
    assert!(!wt_path.exists());
    let branches = git_cmd(&repo_dir, &["branch", "--list", "agent/wt-test"]);
    assert!(branches.contains("agent/wt-test"));

    server.shutdown().await;
}

#[tokio::test]
async fn m2_checkpoint_snapshot_and_restore_preserves_index_head_and_ignored_files() {
    let tmp = TempDir::new("checkpoints");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let repo_dir = root_dir.join("cp-repo");
    init_temp_git_repo(&repo_dir);

    // Add .gitignore and an ignored file, plus a staged file in user's real .git/index
    fs::write(repo_dir.join(".gitignore"), "*.log\n").unwrap();
    git_cmd(&repo_dir, &["add", ".gitignore"]);
    git_cmd(&repo_dir, &["commit", "-m", "add gitignore"]);
    fs::write(repo_dir.join("debug.log"), "keep-ignored-v1\n").unwrap();
    fs::write(repo_dir.join("staged_by_user.txt"), "user-staged\n").unwrap();
    git_cmd(&repo_dir, &["add", "staged_by_user.txt"]);
    let head_before = git_cmd(&repo_dir, &["rev-parse", "HEAD"]);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root_dir).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (mut ws, _, _) = WsClient::pair_and_connect(&rt, server.local_addr).await;

    let sid = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_dir, "path": "cp-repo" }),
            Some("op_cp_create"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        ws.rpc("session.watch", json!({ "sids": [&sid] }), None)
            .await["ok"],
        true
    );

    // Turn 1 triggers automatic pre-turn checkpoint C1 + post-turn turn_end
    let t1 = ws
        .rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "turn one" }, "when": "now" }),
            Some("op_cp_t1"),
        )
        .await;
    assert_eq!(t1["ok"], true);
    let turn1_id = t1["r"]["turn"].as_str().unwrap().to_string();
    ws.wait_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // Verify HEAD and user's staged .git/index are untouched!
    assert_eq!(git_cmd(&repo_dir, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(
        git_cmd(&repo_dir, &["diff", "--cached", "--name-only"]).trim(),
        "staged_by_user.txt"
    );

    // Simulate edits after turn 1
    fs::write(
        repo_dir.join("src/main.rs"),
        "fn main() { /* v2 modified */ }\n",
    )
    .unwrap();
    fs::write(repo_dir.join("src/new_file.rs"), "pub fn extra() {}\n").unwrap();
    fs::write(repo_dir.join("debug.log"), "keep-ignored-v2\n").unwrap();

    // Turn 2 triggers checkpoint C2
    assert_eq!(
        ws.rpc(
            "turn.send",
            json!({ "sid": sid, "input": { "text": "turn two" }, "when": "now" }),
            Some("op_cp_t2"),
        )
        .await["ok"],
        true
    );
    ws.wait_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid
    })
    .await;

    // Verify git.diff(scope="turn") works cleanly for turn1
    let turn_diff = ws
        .rpc(
            "git.diff",
            json!({ "sid": sid, "scope": "turn", "turn": turn1_id }),
            None,
        )
        .await;
    assert_eq!(turn_diff["ok"], true);

    // checkpoint.list shows ONLY user-visible checkpoints (2 turn checkpoints; hides turn_end)
    let cps = ws.rpc("checkpoint.list", json!({ "sid": sid }), None).await;
    assert_eq!(cps["ok"], true);
    let cp_list = cps["r"]["checkpoints"].as_array().unwrap();
    assert_eq!(cp_list.len(), 2);
    let c1_id = cp_list[0]["id"].as_str().unwrap().to_string();

    // Restore code + conversation back to C1!
    let restored = ws
        .rpc(
            "checkpoint.restore",
            json!({ "sid": sid, "id": c1_id, "code": true, "conversation": true }),
            Some("op_cp_restore"),
        )
        .await;
    assert_eq!(restored["ok"], true);
    assert_eq!(restored["r"]["restored"]["code"], true);
    assert_eq!(restored["r"]["restored"]["conversation"], true);
    let safety_id = restored["r"]["safety"].as_str().unwrap().to_string();

    // Verify exact byte-for-byte restoration:
    assert_eq!(
        fs::read_to_string(repo_dir.join("src/main.rs")).unwrap(),
        "fn main() {\n    println!(\"v1\");\n}\n"
    );
    assert!(
        !repo_dir.join("src/new_file.rs").exists(),
        "newly added file must be deleted on restore"
    );
    assert_eq!(
        fs::read_to_string(repo_dir.join("debug.log")).unwrap(),
        "keep-ignored-v2\n",
        ".gitignored files must not be affected by restore"
    );
    assert_eq!(git_cmd(&repo_dir, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(
        git_cmd(&repo_dir, &["diff", "--cached", "--name-only"]).trim(),
        "staged_by_user.txt"
    );

    // Verify safety checkpoint can restore us right back to the post-edit state!
    let restore_safety = ws
        .rpc(
            "checkpoint.restore",
            json!({ "sid": sid, "id": safety_id, "code": true, "conversation": false }),
            Some("op_cp_safety"),
        )
        .await;
    assert_eq!(restore_safety["ok"], true);
    assert_eq!(
        fs::read_to_string(repo_dir.join("src/main.rs")).unwrap(),
        "fn main() { /* v2 modified */ }\n"
    );
    assert_eq!(
        fs::read_to_string(repo_dir.join("src/new_file.rs")).unwrap(),
        "pub fn extra() {}\n"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn m2_fs_list_read_search_and_path_escape_protection() {
    let tmp = TempDir::new("fs");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let proj_dir = root_dir.join("fs-app");
    let secret_dir = tmp.path().join("secret");
    init_temp_git_repo(&proj_dir);
    fs::create_dir_all(&secret_dir).unwrap();
    fs::write(secret_dir.join("top_secret.txt"), "nope").unwrap();

    fs::write(proj_dir.join(".gitignore"), "ignored_dir/\n*.log\n").unwrap();
    fs::create_dir_all(proj_dir.join("ignored_dir")).unwrap();
    fs::write(proj_dir.join("ignored_dir/skip.txt"), "skip").unwrap();
    fs::write(proj_dir.join("skip.log"), "log").unwrap();
    fs::write(
        proj_dir.join("src/lib.rs"),
        "pub fn alpha() -> i32 { 42 }\n",
    )
    .unwrap();
    fs::write(proj_dir.join("raw.bin"), b"\x89\x00\x01\x02binary").unwrap();
    fs::write(proj_dir.join("logo.png"), b"\x89PNG\r\n\x1a\nfake-png").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&secret_dir, proj_dir.join("escape_link")).unwrap();
    }

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.add_root(&root_dir).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (mut ws, _, _) = WsClient::pair_and_connect(&rt, server.local_addr).await;

    // Register project via session.create
    let _ = ws
        .rpc(
            "session.create",
            json!({ "harness": "echo", "root": root_dir, "path": "fs-app" }),
            Some("op_fs_sess"),
        )
        .await;
    let projects = ws.rpc("project.list", json!({}), None).await;
    let project_id = projects["r"]["projects"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // fs.list obeys .gitignore, hides .git, excludes escaping symlinks, dirs first, marks changed
    let listed = ws
        .rpc(
            "fs.list",
            json!({ "projectId": project_id, "path": "." }),
            None,
        )
        .await;
    assert_eq!(listed["ok"], true);
    let entries = listed["r"]["entries"].as_array().unwrap();
    assert!(!entries.iter().any(|e| e["name"] == ".git"));
    assert!(!entries.iter().any(|e| e["name"] == "ignored_dir"));
    assert!(!entries.iter().any(|e| e["name"] == "skip.log"));
    assert!(!entries.iter().any(|e| e["name"] == "escape_link"));
    assert_eq!(entries[0]["name"], "src");
    assert_eq!(entries[0]["dir"], true);
    assert_eq!(entries[0]["changed"], true);

    // fs.read text + language + truncation
    let read_rs = ws
        .rpc(
            "fs.read",
            json!({ "projectId": project_id, "path": "src/lib.rs", "maxBytes": 12 }),
            None,
        )
        .await;
    assert_eq!(read_rs["ok"], true);
    assert_eq!(read_rs["r"]["lang"], "rust");
    assert_eq!(read_rs["r"]["truncated"], true);
    assert_eq!(read_rs["r"]["text"], "pub fn alpha");

    // fs.read image returns BlobRef
    let read_png = ws
        .rpc(
            "fs.read",
            json!({ "projectId": project_id, "path": "logo.png" }),
            None,
        )
        .await;
    assert_eq!(read_png["ok"], true);
    assert_eq!(read_png["r"]["blob"]["mime"], "image/png");

    // fs.read binary -> FILE_NOT_PREVIEWABLE
    let read_bin = ws
        .rpc(
            "fs.read",
            json!({ "projectId": project_id, "path": "raw.bin" }),
            None,
        )
        .await;
    assert_eq!(read_bin["ok"], false);
    assert_eq!(read_bin["e"]["code"], "FILE_NOT_PREVIEWABLE");

    // fs.read escape -> PATH_OUTSIDE_ROOT
    let read_esc = ws
        .rpc(
            "fs.read",
            json!({ "projectId": project_id, "path": "../secret/top_secret.txt" }),
            None,
        )
        .await;
    assert_eq!(read_esc["ok"], false);
    assert_eq!(read_esc["e"]["code"], "PATH_OUTSIDE_ROOT");

    // fs.search fuzzy matches respecting .gitignore
    let search = ws
        .rpc(
            "fs.search",
            json!({ "projectId": project_id, "query": "mainrs", "limit": 10 }),
            None,
        )
        .await;
    assert_eq!(search["ok"], true);
    let paths = search["r"]["paths"].as_array().unwrap();
    assert_eq!(paths[0], "src/main.rs");
    let search_ignored = ws
        .rpc(
            "fs.search",
            json!({ "projectId": project_id, "query": "skip", "limit": 10 }),
            None,
        )
        .await;
    assert!(search_ignored["r"]["paths"].as_array().unwrap().is_empty());

    server.shutdown().await;
}

#[tokio::test]
async fn m2_handoff_quota_spectate_host_controls_and_diagnostics() {
    let tmp = TempDir::new("services");
    let data_dir = tmp.path().join("hub-data");
    let root_dir = tmp.path().join("workspace");
    let repo_dir = root_dir.join("svc-repo");
    let wt_base = tmp.path().join("worktrees");
    init_temp_git_repo(&repo_dir);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data_dir),
        RuntimeTuning {
            skip_login_env_capture: true,
            spectate_stop_grace: Duration::from_millis(80),
            ..RuntimeTuning::default()
        },
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    rt.set_worktree_dir(wt_base.to_string_lossy().into_owned())
        .unwrap();
    rt.add_root(&root_dir).unwrap();

    let server = start_server(
        Arc::clone(&rt),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .await
    .unwrap();
    let (mut ws, _, _) = WsClient::pair_and_connect(&rt, server.local_addr).await;

    // 1. Cross-harness handoff with summary + todos + carried worktree (pure local builder, zero extra LLM call)
    let sid1 = ws
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root_dir,
                "path": "svc-repo",
                "title": "Origin Session",
                "worktree": { "enabled": true, "branch": "agent/handoff-wt", "base": "main" }
            }),
            Some("op_ho_c1"),
        )
        .await["r"]["sid"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        ws.rpc("session.watch", json!({ "sids": [&sid1] }), None)
            .await["ok"],
        true
    );
    assert_eq!(
        ws.rpc(
            "turn.send",
            json!({ "sid": sid1, "input": { "text": "/tools" }, "when": "now" }),
            Some("op_ho_tools"),
        )
        .await["ok"],
        true
    );
    ws.wait_event(Duration::from_secs(5), |e| {
        e["k"] == "turn.completed" && e["sid"] == sid1
    })
    .await;

    let ho = ws
        .rpc(
            "session.handoff",
            json!({
                "sid": sid1,
                "to": "echo",
                "carry": { "summary": true, "todos": true, "worktree": true }
            }),
            Some("op_ho_run"),
        )
        .await;
    assert_eq!(ho["ok"], true);
    let sid2 = ho["r"]["sid"].as_str().unwrap().to_string();
    assert_eq!(
        rt.db.get_session_worktree_info(&sid2).unwrap(),
        rt.db.get_session_worktree_info(&sid1).unwrap(),
        "carried worktree must match source session"
    );
    // Verify handoff_from notice & UserVia::Handoff on target session
    tokio::time::sleep(Duration::from_millis(50)).await;
    let items2 = rt.db.list_all_items(&sid2).unwrap();
    assert!(items2.iter().any(|i| matches!(
        i.payload,
        hub_proto::ItemPayload::Notice {
            code: hub_proto::NoticeCode::HandoffFrom,
            ..
        }
    )));
    assert!(items2.iter().any(|i| matches!(
        i.payload,
        hub_proto::ItemPayload::User {
            via: hub_proto::UserVia::Handoff,
            ..
        }
    )));

    // 2. Quota & 7-day daily usage ledger
    let day_str = hub_core::quota::local_day_string();
    rt.db
        .add_daily_usage(HarnessId::Pi, &day_str, 12_500, 0.42)
        .unwrap();
    let quotas = ws.rpc("quota.read", json!({}), None).await;
    assert_eq!(quotas["ok"], true);
    let pi_quota = quotas["r"]["quotas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["harness"] == "pi")
        .expect("pi usage-only quota entry");
    assert_eq!(pi_quota["usage"]["tokensToday"], 12_500);
    assert_eq!(pi_quota["usage"]["daily"].as_array().unwrap().len(), 7);

    // Record limited quota snapshot -> emits quota.updated
    rt.record_quota_snapshot(Quota {
        harness: HarnessId::Echo,
        plan: Some("Dev".to_string()),
        updated_at: now_ms(),
        windows: Vec::new(),
        usage: None,
        state: QuotaState::Ok,
        limited: Some(QuotaLimited {
            resets_at: Some(now_ms() + 60_000),
        }),
        reason: None,
    })
    .await
    .unwrap();
    ws.wait_event(Duration::from_secs(3), |e| {
        e["k"] == "quota.updated" && e["d"]["quota"]["limited"].is_object()
    })
    .await;

    // 3. Spectate & LogTailWatcher
    let log_file = tmp.path().join("session.jsonl");
    fs::write(&log_file, "{\"line\":1}\n").unwrap();
    let mut off = fs::metadata(&log_file).unwrap().len();
    let mut inode = {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(fs::metadata(&log_file).unwrap().ino())
        }
        #[cfg(not(unix))]
        {
            None
        }
    };
    let mut f = fs::OpenOptions::new().append(true).open(&log_file).unwrap();
    use std::io::Write;
    writeln!(f, "{{\"line\":2}}").unwrap();
    drop(f);
    match read_log_delta(&log_file, &mut off, &mut inode) {
        Some(LogTailChunk::Appended { bytes, .. }) => {
            assert_eq!(String::from_utf8(bytes).unwrap(), "{\"line\":2}\n");
        }
        other => panic!("expected Appended chunk, got {other:?}"),
    }
    // Truncate -> Reset
    fs::write(&log_file, "{\"reset\":true}\n").unwrap();
    match read_log_delta(&log_file, &mut off, &mut inode) {
        Some(LogTailChunk::Reset { bytes }) => {
            assert_eq!(String::from_utf8(bytes).unwrap(), "{\"reset\":true}\n");
        }
        other => panic!("expected Reset chunk, got {other:?}"),
    }

    // Mark sid1 external & test watch-driven spectate start + grace stop
    assert_eq!(
        ws.rpc("session.release", json!({ "sid": sid1 }), Some("op_sp_rel"))
            .await["ok"],
        true
    );
    let mut row1 = rt.db.get_session(&sid1).unwrap().unwrap();
    row1.summary.control = SessionControl::External;
    rt.db
        .upsert_session(&row1.native_id, &row1.summary, false)
        .unwrap();

    assert_eq!(
        ws.rpc("session.watch", json!({ "sids": [&sid1] }), None)
            .await["ok"],
        true
    );
    assert!(rt.is_spectating(&sid1).await);
    ws.wait_event(Duration::from_secs(3), |e| {
        e["k"] == "spectate.state" && e["sid"] == sid1 && e["d"]["active"] == true
    })
    .await;

    // Unwatch -> stops after 80ms grace period
    assert_eq!(
        ws.rpc("session.watch", json!({ "sids": [] }), None).await["ok"],
        true
    );
    // Polled, not one fixed sleep: under load the 80 ms grace can end later than 160 ms after the request.
    let mut spectating = true;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        spectating = rt.is_spectating(&sid1).await;
        if !spectating {
            break;
        }
    }
    assert!(!spectating);

    // 4. Host-local config cap, harness toggle, storage stats, and redacted diagnostics export
    rt.set_global_cap(NormMode::Ask).unwrap();
    ws.wait_event(Duration::from_secs(3), |e| {
        e["k"] == "hub.updated" && e["d"]["hub"]["cap"] == "ask"
    })
    .await;
    let cap_blocked = ws
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root_dir,
                "path": "svc-repo",
                "config": { "mode": "auto_edit" }
            }),
            Some("op_cap_ask"),
        )
        .await;
    assert_eq!(cap_blocked["ok"], false);
    assert_eq!(cap_blocked["e"]["code"], "CAP_EXCEEDED");

    rt.set_harness_enabled(HarnessId::Echo, false).unwrap();
    ws.wait_event(Duration::from_secs(3), |e| {
        e["k"] == "harness.updated"
            && e["d"]["harness"]["id"] == "echo"
            && e["d"]["harness"]["enabled"] == false
    })
    .await;
    let disabled_err = ws
        .rpc(
            "session.create",
            json!({
                "harness": "echo",
                "root": root_dir,
                "path": "svc-repo",
                "config": { "mode": "ask" }
            }),
            Some("op_echo_off"),
        )
        .await;
    assert_eq!(disabled_err["ok"], false);
    assert_eq!(disabled_err["e"]["code"], "FORBIDDEN");

    // Storage stats & redacted diagnostics export
    let stats = rt.storage_stats().unwrap();
    assert!(stats.db_bytes > 0);
    assert_eq!(stats.table_counts.len(), 16);
    assert!(!stats.worktrees.is_empty());

    let dirty_log = concat!(
        "2026-11-27 INFO startup ok\n",
        "-----BEGIN PRIVATE KEY-----\nSECRET_KEY_BODY\n-----END PRIVATE KEY-----\n",
        "pair link rdhub://pair?d=SUPER_SECRET_INVITE\n",
        "auth header Bearer tok_secret_123 and sk-live999\n"
    );
    fs::write(rt.paths.logs_dir().join("hub.log.2026-11-27"), dirty_log).unwrap();
    let sanitized = sanitize_log_text(dirty_log);
    assert!(!sanitized.contains("SECRET_KEY_BODY"));
    assert!(!sanitized.contains("SUPER_SECRET_INVITE"));
    assert!(!sanitized.contains("tok_secret_123"));
    assert!(!sanitized.contains("sk-live999"));

    let diag_out = tmp.path().join("diagnostics.json");
    let bundle = rt.export_diagnostics(&diag_out).unwrap();
    assert_eq!(bundle.logs.len(), 1);
    let diag_raw = fs::read_to_string(&diag_out).unwrap();
    assert!(!diag_raw.contains("SECRET_KEY_BODY"));
    assert!(!diag_raw.contains("SUPER_SECRET_INVITE"));
    assert!(!diag_raw.contains("tok_secret_123"));
    assert!(!diag_raw.contains("Origin Session")); // zero DB conversation contents!

    server.shutdown().await;
}
