use hub_adapters::LoginEnv;
use std::collections::BTreeMap;
#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use tokio::process::Command;

#[cfg(unix)]
const ENV_CAPTURE_TIMEOUT: Duration = Duration::from_secs(5);
const ENV_MARKER: &[u8] = b"__RDHUB_ENV_START__\0";

/// Captures the user's login-shell environment in memory (03-hub.md section 4).
/// Never persists to disk and never logs variable values.
pub async fn capture_login_env() -> LoginEnv {
    #[cfg(unix)]
    {
        let user_shell = std::env::var("SHELL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/bin/sh".to_string());

        if let Some(vars) = run_shell_env(
            &user_shell,
            &["-ilc", "printf '__RDHUB_ENV_START__\\0'; env -0"],
        )
        .await
        {
            return LoginEnv::from_map(vars);
        }
        if let Some(vars) = run_shell_env(
            "/bin/sh",
            &["-lc", "printf '__RDHUB_ENV_START__\\0'; env -0"],
        )
        .await
        {
            return LoginEnv::from_map(vars);
        }
        LoginEnv::from_current_process()
    }
    #[cfg(not(unix))]
    {
        LoginEnv::from_current_process()
    }
}

#[cfg(unix)]
async fn run_shell_env(shell: &str, args: &[&str]) -> Option<BTreeMap<String, String>> {
    let mut cmd = Command::new(shell);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    let output = tokio::time::timeout(ENV_CAPTURE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let vars = parse_nul_env(&output.stdout);
    if vars.is_empty() { None } else { Some(vars) }
}

/// Parses NUL-delimited `KEY=VALUE` output (after optional start marker).
pub fn parse_nul_env(raw: &[u8]) -> BTreeMap<String, String> {
    let slice = if let Some(pos) = find_subslice(raw, ENV_MARKER) {
        &raw[pos + ENV_MARKER.len()..]
    } else {
        raw
    };

    let mut map = BTreeMap::new();
    for entry in slice.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        if let Some(eq_idx) = entry.iter().position(|&b| b == b'=') {
            let key_bytes = &entry[..eq_idx];
            let val_bytes = &entry[eq_idx + 1..];
            if is_valid_env_key(key_bytes)
                && let Ok(key) = std::str::from_utf8(key_bytes)
            {
                let val = String::from_utf8_lossy(val_bytes).into_owned();
                map.insert(key.to_string(), val);
            }
        }
    }
    map
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn is_valid_env_key(bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
}
