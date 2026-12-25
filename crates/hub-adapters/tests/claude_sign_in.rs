//! `claude auth login` as run by the Hub, against a fake `claude` on PATH.
#![cfg(unix)]

use hub_adapters::claude::ClaudeAdapter;
use hub_adapters::{HarnessAdapter, LoginEnv};
use hub_proto::HarnessState;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `$FAKE/mode` says how the login goes; `$FAKE/ok` stands for the stored login.
const FAKE_CLAUDE: &str = r#"#!/bin/sh
case "$1 $2" in
  "auth status")
    if [ -f "$FAKE/ok" ] || [ -n "$ANTHROPIC_API_KEY" ]; then echo '{"loggedIn":true}'
    else echo '{"loggedIn":false}'; fi ;;
  "auth login")
    echo "$3" > "$FAKE/args"
    cat > "$FAKE/stdin"
    case "$(cat "$FAKE/mode")" in
      browser) echo "Opening browser to sign in..."
        echo "If the browser didn't open, visit:"; echo "https://claude.invalid/manual?code=true"
        touch "$FAKE/ok" ;;
      url) printf 'Sign in at:\n\033]8;;https://claude.invalid/a?state=S\007link\033]8;;\007\n'
        echo "https://claude.invalid/second"; touch "$FAKE/ok" ;;
      refuse) echo "SECRET output"; exit 1 ;;
      hang) echo $$ > "$FAKE/pid"; exec sleep 60 ;;
    esac ;;
  *) echo "2.1.333 (Claude Code)" ;;
esac
"#;

struct Fake {
    dir: PathBuf,
    adapter: Arc<ClaudeAdapter>,
    env: BTreeMap<String, String>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Fake {
    async fn new(mode: &str) -> Self {
        let dir = std::env::temp_dir().join(hub_adapters::common::make_id("cldlogin"));
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("claude");
        std::fs::write(&exe, FAKE_CLAUDE).unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(dir.join("mode"), mode).unwrap();
        let d = dir.to_string_lossy().into_owned();
        let env: BTreeMap<String, String> = [
            ("PATH", format!("{d}:/usr/bin:/bin")),
            ("FAKE", d.clone()),
            ("CLAUDE_CONFIG_DIR", d),
        ]
        .map(|(k, v)| (k.to_string(), v))
        .into();
        let me = Self {
            dir,
            adapter: Arc::new(ClaudeAdapter::new(None)),
            env,
        };
        assert_eq!(me.state().await, HarnessState::Error, "signed out at first");
        me
    }

    async fn state(&self) -> HarnessState {
        let env = LoginEnv::from_map(self.env.clone());
        self.adapter.probe(&env).await.state
    }

    async fn sign_in(&self) -> (Result<(), String>, Vec<String>) {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&urls);
        let res = self
            .adapter
            .sign_in(Box::new(move |u| seen.lock().unwrap().push(u)))
            .await
            .map_err(|e| e.to_string());
        let urls = urls.lock().unwrap().clone();
        (res, urls)
    }
}

#[tokio::test]
async fn the_cli_opens_the_browser_itself() {
    let f = Fake::new("browser").await;
    assert!(f.adapter.supports_sign_in());
    let (res, urls) = f.sign_in().await;
    res.unwrap();
    assert!(urls.is_empty(), "no second page: {urls:?}");
    assert_eq!(
        std::fs::read_to_string(f.dir.join("args")).unwrap().trim(),
        "--claudeai"
    );
    assert_eq!(std::fs::read(f.dir.join("stdin")).unwrap(), b"");
    assert_eq!(f.state().await, HarnessState::Ready);
}

#[tokio::test]
async fn a_printed_address_is_opened_once() {
    let f = Fake::new("url").await;
    let (res, urls) = f.sign_in().await;
    res.unwrap();
    assert_eq!(urls, ["https://claude.invalid/a?state=S"]);
}

#[tokio::test]
async fn success_is_what_auth_status_says() {
    let f = Fake::new("refuse").await;
    let (res, _) = f.sign_in().await;
    let err = res.unwrap_err();
    assert!(!err.contains("SECRET"), "{err}");
}

#[tokio::test]
async fn a_key_in_the_environment_counts_as_signed_in() {
    let mut f = Fake::new("refuse").await;
    f.env.insert("ANTHROPIC_API_KEY".into(), "k".into());
    assert_eq!(f.state().await, HarnessState::Ready, "no sign-in button");
}

#[tokio::test]
async fn cancelling_ends_the_process() {
    let f = Fake::new("hang").await;
    let running = tokio::time::timeout(Duration::from_secs(1), f.sign_in()).await;
    assert!(running.is_err());
    let pid = std::fs::read_to_string(f.dir.join("pid")).unwrap();
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    for _ in 0..80 {
        if !alive() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the login process still runs");
}
