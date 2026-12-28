use crate::line_reader::{LineReader, MAX_LINE_BYTES};
use crate::proc::ManagedChild;
use crate::{AdapterError, AdapterResult, LoginEnv, UserInput};
use async_trait::async_trait;
use base64::Engine as _;
use hub_proto::{Capabilities, HarnessId, NativeQueueCap, ReadCap, RewindCap};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use ulid::Ulid;

pub const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
pub const RPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_REQUEST_TIMEOUT: Duration = RPC_REQUEST_TIMEOUT;
pub const EXTERNAL_ACTIVITY_WINDOW: Duration = Duration::from_secs(20);
pub const SPECTATE_FALLBACK_POLL: Duration = Duration::from_secs(1);

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn make_id(prefix: &str) -> String {
    format!("{prefix}_{}", Ulid::new())
}

/// Deterministic item/session id derived from a native key so spectate and managed runs
/// produce identical IDs without duplicates (03-hub.md section 12).
pub fn stable_id(prefix: &str, native_key: &str) -> String {
    let digest = hex::encode(Sha256::digest(native_key.as_bytes()));
    format!("{prefix}_{}", &digest[..20])
}

/// Encodes a workspace path as Claude Code does (non-alphanumeric characters -> `-`).
pub fn encode_claude_project_slug(cwd: &Path) -> String {
    cwd.to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

/// Encodes a workspace path as pi does (`--<path with / replaced by ->--`).
pub fn encode_dash_cwd_dir(cwd: &Path) -> String {
    let raw = cwd.to_string_lossy();
    let trimmed = raw.trim_start_matches(['/', '\\']);
    let replaced: String = trimmed
        .chars()
        .map(|c| {
            if c == '/' || c == '\\' || c == ':' {
                '-'
            } else {
                c
            }
        })
        .collect();
    format!("--{replaced}--")
}

/// Encodes a workspace path using DSH's exact `projectKey(cwd)` escaping (`P3-04`):
/// - Runs of `/`, `\`, `:` collapse into a single `-`.
/// - Safe ASCII characters `[A-Za-z0-9._-]` (excluding `~`) are preserved.
/// - All other characters (spaces, Unicode, `~`, etc.) are escaped per UTF-16 code unit as `~XXXX`.
/// - Leading `-` are stripped, empty falls back to `"root"`, truncated to 251 chars, wrapped in `--...--`.
pub fn encode_dsh_project_key(cwd: &Path) -> String {
    let raw = cwd.to_string_lossy();
    if raw.is_empty() {
        return "--root--".to_string();
    }
    let mut readable = String::with_capacity(raw.len() + 8);
    let mut separator_run = false;
    for unit in raw.encode_utf16() {
        if unit == u16::from(b'/') || unit == u16::from(b'\\') || unit == u16::from(b':') {
            if !separator_run {
                readable.push('-');
            }
            separator_run = true;
        } else if unit < 128
            && unit != u16::from(b'~')
            && matches!(unit as u8, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-')
        {
            readable.push(unit as u8 as char);
            separator_run = false;
        } else {
            readable.push_str(&format!("~{unit:04X}"));
            separator_run = false;
        }
    }
    let stripped = readable.trim_start_matches('-');
    let body = if stripped.is_empty() {
        "root"
    } else {
        stripped
    };
    let capped: String = body.chars().take(251).collect();
    format!("--{capped}--")
}

/// Locates an executable passively using optional manual override -> captured PATH -> standard bin dirs.
pub fn locate_binary(bin_name: &str, manual_path: Option<&str>, env: &LoginEnv) -> Option<PathBuf> {
    if let Some(manual) = manual_path.map(str::trim).filter(|s| !s.is_empty()) {
        let p = crate::expand_tilde_path(manual);
        if is_executable_file(&p) {
            return Some(p);
        }
    }

    if let Some(path_var) = env.get("PATH") {
        for dir in std::env::split_paths(path_var) {
            for candidate in exe_candidates(&dir, bin_name) {
                if is_executable_file(&candidate) {
                    return Some(candidate);
                }
            }
        }
    }

    for dir in fallback_bin_dirs() {
        for candidate in exe_candidates(&dir, bin_name) {
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }

    None
}

fn fallback_bin_dirs() -> Vec<PathBuf> {
    let mut dirs = vec![
        PathBuf::from("/opt/homebrew/bin"),
        PathBuf::from("/usr/local/bin"),
    ];
    if let Some(home) = dirs::home_dir() {
        dirs.push(home.join(".local/bin"));
        dirs.push(home.join(".npm-global/bin"));
        dirs.push(home.join(".bun/bin"));
        dirs.push(home.join(".volta/bin"));
    }
    #[cfg(target_os = "windows")]
    if let Some(data) = dirs::data_dir() {
        dirs.push(data.join("npm"));
    }
    dirs
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(windows)]
    {
        // npm installs an extensionless POSIX shell script next to `tool.cmd`; spawning it fails
        // with error 193, so only real Windows launchers count.
        path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
            ["exe", "cmd", "bat", "com"]
                .iter()
                .any(|x| e.eq_ignore_ascii_case(x))
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        true
    }
}

/// File names to try for `bin_name` inside one directory: on Windows the launcher extensions in
/// PATHEXT order (`.exe` first), elsewhere the bare name.
fn exe_candidates(dir: &Path, bin_name: &str) -> Vec<PathBuf> {
    #[cfg(windows)]
    {
        if Path::new(bin_name).extension().is_some() {
            return vec![dir.join(bin_name)];
        }
        ["exe", "cmd", "bat", "com"]
            .iter()
            .map(|ext| dir.join(format!("{bin_name}.{ext}")))
            .collect()
    }
    #[cfg(not(windows))]
    {
        vec![dir.join(bin_name)]
    }
}

/// Passively runs `<exe> --version` (5s timeout). Never triggers login or spends quota.
pub async fn probe_binary_version(exe: &Path, env: &LoginEnv) -> Option<String> {
    let mut cmd = Command::new(exe);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }

    let output = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let text = if !stdout.trim().is_empty() {
        stdout.trim()
    } else {
        stderr.trim()
    };
    extract_version_token(text).or_else(|| text.lines().next().map(|s| s.trim().to_string()))
}

pub fn extract_version_token(text: &str) -> Option<String> {
    for raw in text.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ',' | ';')) {
        let tok = raw.trim().trim_start_matches('v');
        if tok.split('.').count() >= 3 && tok.chars().next().is_some_and(|c| c.is_ascii_digit()) {
            return Some(tok.to_string());
        }
    }
    None
}

/// Classifies stderr/protocol error text into `NotLoggedIn` vs `Protocol`.
/// Never inspects credential files; relies solely on harness self-reported error text.
pub fn classify_harness_error(text: &str) -> AdapterError {
    let lower = text.to_ascii_lowercase();
    if lower.contains("not logged in")
        || lower.contains("login required")
        || lower.contains("authentication required")
        || lower.contains("unauthenticated")
        || lower.contains("sign in required")
        || lower.contains("please login")
        || lower.contains("run `claude login`")
        || lower.contains("run `codex login`")
        || lower.contains("api key is missing")
        || lower.contains("no api key")
        // Claude Code 2.1.x: "Failed to authenticate: OAuth session expired and could not be
        // refreshed", "Invalid API key · Please run /login", "OAuth token has expired".
        || lower.contains("failed to authenticate")
        || lower.contains("oauth session expired")
        || lower.contains("oauth token has expired")
        || lower.contains("oauth token revoked")
        || lower.contains("invalid api key")
        || lower.contains("please run /login")
        || lower.contains("use /login")
    {
        return AdapterError::NotLoggedIn;
    }
    AdapterError::Protocol(truncate_err(text, 300))
}

/// `data` of the `HarnessError` notice a failed turn leaves: `code` for the app, `message` as the
/// engine wrote it. The text may come from any model provider behind the engine, so a refused key is
/// recognised by what providers commonly write, and the text itself is always kept.
pub fn turn_failure_data(text: &str) -> Value {
    let refused = matches!(classify_harness_error(text), AdapterError::NotLoggedIn)
        || is_refused_credential(text);
    let code = if refused {
        "HARNESS_NOT_LOGGED_IN"
    } else {
        "HARNESS_PROTOCOL_ERROR"
    };
    json!({ "code": code, "message": truncate_err(text, 600) })
}

/// `data` of the notice left when the engine's process ended by itself.
pub fn exit_notice_data(stderr_tail: &str) -> Value {
    let code = match classify_harness_error(stderr_tail) {
        AdapterError::NotLoggedIn => "HARNESS_NOT_LOGGED_IN",
        _ => "HARNESS_CRASHED",
    };
    json!({ "code": code, "stderr": stderr_tail, "message": truncate_err(stderr_tail, 600) })
}

/// The reason given with `AdapterEvent::Exited`.
pub fn exit_reason(stderr_tail: &str) -> Option<String> {
    let text = truncate_err(stderr_tail, 300);
    (!text.is_empty()).then_some(text)
}

/// Only for the error text of a turn. In stderr the same words can be about an MCP server.
fn is_refused_credential(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "401 unauthorized",
        "error: 401",
        "error 401",
        "error code: 401",
        "http 401",
        "status 401",
        "status code 401",
        "status code: 401",
        "authentication_error",
        "invalid_api_key",
        "incorrect api key",
        "api key not valid",
        "invalid x-api-key",
        "invalid bearer token",
        "invalid authentication credentials",
    ]
    .iter()
    .any(|known| lower.contains(known))
}

/// A directory named by an environment variable. The login shell's value counts first: the engine
/// is started with it, while the Hub itself (started by the desktop) may not have it.
pub fn env_dir(env: &LoginEnv, key: &str) -> Option<PathBuf> {
    env.get(key)
        .map(ToString::to_string)
        .or_else(|| std::env::var(key).ok())
        .filter(|v| !v.trim().is_empty())
        .map(|v| crate::expand_tilde_path(v.trim()))
}

/// One attachment of a message, read and ready to be put into an engine's own format.
#[derive(Debug, Clone, PartialEq)]
pub enum ReadyAttachment {
    Image {
        mime: String,
        base64: String,
        path: PathBuf,
    },
    Pdf {
        name: String,
        base64: String,
    },
    /// The engine takes no such content inline: it gets the path and reads the file itself.
    File {
        name: String,
        mime: String,
        path: PathBuf,
    },
}

/// What an engine accepts inline; everything else is handed over as a path.
#[derive(Debug, Clone, Copy)]
pub struct InlineSupport {
    pub image: fn(mime: &str) -> bool,
    pub max_pdf_bytes: u64,
}

impl InlineSupport {
    pub const IMAGES_ONLY: Self = Self {
        image: |mime| mime.starts_with("image/"),
        max_pdf_bytes: 0,
    };
}

/// Reads all attachments before anything is sent. One that cannot be read fails the whole message:
/// leaving it out silently made the engine answer about a file it never got.
pub async fn read_attachments(
    input: &UserInput,
    inline: InlineSupport,
) -> AdapterResult<Vec<ReadyAttachment>> {
    let mut ready = Vec::with_capacity(input.attachment_paths.len());
    for (blob, path) in &input.attachment_paths {
        let name = blob.name.clone().unwrap_or_else(|| blob.id.clone());
        let unreadable = |e: std::io::Error| {
            AdapterError::Protocol(format!("attachment \"{name}\" could not be read: {e}"))
        };
        let encode = |bytes: Vec<u8>| base64::engine::general_purpose::STANDARD.encode(bytes);
        let size = tokio::fs::metadata(path).await.map_err(unreadable)?.len();
        if (inline.image)(&blob.mime) {
            let bytes = tokio::fs::read(path).await.map_err(unreadable)?;
            ready.push(ReadyAttachment::Image {
                mime: blob.mime.clone(),
                base64: encode(bytes),
                path: path.clone(),
            });
        } else if blob.mime == "application/pdf" && size <= inline.max_pdf_bytes {
            let bytes = tokio::fs::read(path).await.map_err(unreadable)?;
            ready.push(ReadyAttachment::Pdf {
                base64: encode(bytes),
                name,
            });
        } else {
            tokio::fs::File::open(path).await.map_err(unreadable)?;
            ready.push(ReadyAttachment::File {
                name,
                mime: blob.mime.clone(),
                path: path.clone(),
            });
        }
    }
    Ok(ready)
}

/// The message text plus a list of the files the engine has to open itself.
pub fn text_with_file_paths(text: &str, attachments: &[ReadyAttachment]) -> String {
    let mut out = text.to_string();
    let mut first = true;
    for a in attachments {
        if let ReadyAttachment::File { name, mime, path } = a {
            if std::mem::take(&mut first) {
                out.push_str("\n\nAttached files (saved on this computer, read them from there):");
            }
            out.push_str(&format!("\n- {name} ({mime}): {}", path.display()));
        }
    }
    out
}

/// `file://` URI of an absolute path, with the characters that end or split a URI escaped.
pub fn file_uri(path: &Path) -> String {
    let raw = path.to_string_lossy().replace('\\', "/");
    let mut out = String::from(if raw.starts_with('/') {
        "file://"
    } else {
        "file:///"
    });
    for c in raw.chars() {
        match c {
            ' ' => out.push_str("%20"),
            '%' => out.push_str("%25"),
            '#' => out.push_str("%23"),
            '?' => out.push_str("%3F"),
            c => out.push(c),
        }
    }
    out
}

pub fn truncate_err(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        trimmed.chars().take(max_chars).collect()
    }
}

pub fn is_file_recently_modified(path: &Path, within: Duration) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    let Ok(mtime) = meta.modified() else {
        return false;
    };
    SystemTime::now()
        .duration_since(mtime)
        .is_ok_and(|age| age <= within)
}

/// Tracks sessions recently released/closed by Hub so Hub's own writes right before
/// `session.release` are not falsely flagged as external desktop activity. Kept as long as an
/// unfinished turn in the session file can count as running.
#[derive(Default)]
pub struct RecentlyClosedTracker {
    closed_at: Mutex<HashMap<String, SystemTime>>,
}

impl RecentlyClosedTracker {
    pub fn record(&self, native_id: &str) {
        let mut g = self.closed_at.lock().unwrap();
        let now = SystemTime::now();
        g.retain(|_, t| {
            now.duration_since(*t).unwrap_or_default()
                <= crate::transcript_state::QUIET_TOOL_TIMEOUT + Duration::from_secs(60)
        });
        g.insert(native_id.to_string(), now);
    }

    /// Whether the last write to the session file was the Hub's own.
    pub fn wrote_last(&self, native_id: &str, path: &Path) -> bool {
        let Some(mtime) = std::fs::metadata(path).ok().and_then(|m| m.modified().ok()) else {
            return false;
        };
        self.closed_at
            .lock()
            .unwrap()
            .get(native_id)
            .is_some_and(|&closed| mtime <= closed + Duration::from_secs(1))
    }

    pub fn is_externally_modified(&self, native_id: &str, path: &Path) -> bool {
        let Ok(meta) = std::fs::metadata(path) else {
            return false;
        };
        let Ok(mtime) = meta.modified() else {
            return false;
        };
        let Ok(age) = SystemTime::now().duration_since(mtime) else {
            return false;
        };
        if age > EXTERNAL_ACTIVITY_WINDOW {
            return false;
        }
        !self.wrote_last(native_id, path)
    }
}

pub fn file_mtime_ms(path: &Path) -> i64 {
    std::fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or_else(now_ms)
}

/// Decodes a plain `.jsonl` or concatenated-frame zstd `.jsonl.zst` / `.jsonl.zstd` file
/// with a strict per-line byte ceiling (`MAX_LINE_BYTES`) so corrupt history cannot OOM Hub.
pub fn read_jsonl_or_zstd(path: &Path) -> AdapterResult<Vec<Value>> {
    read_jsonl_or_zstd_limit(path, None)
}

/// Decodes at most `max_values` JSON objects from the start of a `.jsonl` or `.jsonl.zst(d)` file.
/// Used by passive session metadata listing so large multi-megabyte transcripts are never fully read.
pub fn read_jsonl_or_zstd_head(path: &Path, max_values: usize) -> AdapterResult<Vec<Value>> {
    read_jsonl_or_zstd_limit(path, Some(max_values))
}

/// Hands every JSON line of a file to `each`, holding one line at a time.
pub fn for_each_jsonl_or_zstd(path: &Path, mut each: impl FnMut(Value)) -> AdapterResult<()> {
    with_jsonl_reader(path, |reader| {
        read_bounded_jsonl_lines(reader, None, &mut |v| {
            each(v);
            true
        })
    })
}

fn read_jsonl_or_zstd_limit(path: &Path, max_values: Option<usize>) -> AdapterResult<Vec<Value>> {
    let mut values = Vec::new();
    let max_raw_lines = max_values.map(|m| m.saturating_mul(4).max(64));
    if max_values == Some(0) {
        return Ok(values);
    }
    with_jsonl_reader(path, |reader| {
        read_bounded_jsonl_lines(reader, max_raw_lines, &mut |v| {
            values.push(v);
            max_values.is_none_or(|m| values.len() < m)
        })
    })?;
    Ok(values)
}

fn with_jsonl_reader(
    path: &Path,
    read: impl FnOnce(&mut dyn BufRead) -> AdapterResult<()>,
) -> AdapterResult<()> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    let file = File::open(path)?;
    if ext == "zst" || ext == "zstd" {
        let decoder = zstd::stream::Decoder::new(file)
            .map_err(|e| AdapterError::Protocol(format!("zstd decode error: {e}")))?;
        read(&mut BufReader::new(decoder))
    } else {
        read(&mut BufReader::new(file))
    }
}

/// Reads line by line until the end, `max_raw_lines`, or `each` answering `false`.
fn read_bounded_jsonl_lines(
    reader: &mut dyn BufRead,
    max_raw_lines: Option<usize>,
    each: &mut dyn FnMut(Value) -> bool,
) -> AdapterResult<()> {
    use crate::line_reader::MAX_LINE_BYTES;
    let mut buf = Vec::with_capacity(4096);
    let mut raw_lines = 0usize;
    loop {
        if let Some(raw_limit) = max_raw_lines
            && raw_lines >= raw_limit
        {
            break;
        }
        buf.clear();
        let mut oversized = false;
        loop {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                break;
            }
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                if !oversized && buf.len() + pos <= MAX_LINE_BYTES {
                    buf.extend_from_slice(&chunk[..pos]);
                } else {
                    oversized = true;
                }
                reader.consume(pos + 1);
                break;
            } else {
                let len = chunk.len();
                if !oversized && buf.len() + len <= MAX_LINE_BYTES {
                    buf.extend_from_slice(chunk);
                } else {
                    oversized = true;
                }
                reader.consume(len);
            }
        }
        if buf.is_empty() && !oversized {
            if reader.fill_buf()?.is_empty() {
                break;
            }
            continue;
        }
        raw_lines += 1;
        if oversized {
            continue;
        }
        if let Ok(line) = std::str::from_utf8(&buf) {
            let trimmed = line.trim();
            if !trimmed.is_empty()
                && let Ok(v) = serde_json::from_str::<Value>(trimmed)
                && !each(v)
            {
                break;
            }
        }
    }
    Ok(())
}

/// Spawn specification passed to `ProcessSpawner`.
#[derive(Debug, Clone)]
pub struct SpawnRequest {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub env: LoginEnv,
    pub extra_env: Vec<(String, String)>,
}

#[async_trait]
pub trait ProcessTerminator: Send + Sync {
    async fn terminate(&mut self);
}

struct RealTerminator(ManagedChild);

#[async_trait]
impl ProcessTerminator for RealTerminator {
    async fn terminate(&mut self) {
        self.0.terminate().await;
    }
}

/// Abstract bidirectional stdio transport (real child process OR in-memory `FakeProc` fixture replayer).
pub struct ProcessIo {
    pub stdin: Pin<Box<dyn AsyncWrite + Send>>,
    pub stdout: Pin<Box<dyn AsyncRead + Send>>,
    pub stderr: Option<Pin<Box<dyn AsyncRead + Send>>>,
    pub terminator: Box<dyn ProcessTerminator>,
}

#[async_trait]
pub trait ProcessSpawner: Send + Sync + 'static {
    async fn spawn(&self, req: SpawnRequest) -> AdapterResult<ProcessIo>;
}

/// Production spawner using `ManagedChild` (isolated process group, SIGTERM -> 1s -> SIGKILL).
#[derive(Debug, Default, Clone)]
pub struct RealProcessSpawner;

#[async_trait]
impl ProcessSpawner for RealProcessSpawner {
    async fn spawn(&self, req: SpawnRequest) -> AdapterResult<ProcessIo> {
        let mut merged_vars: std::collections::BTreeMap<String, String> = req
            .env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        if merged_vars.is_empty() {
            merged_vars = std::env::vars().collect();
        }
        for (k, v) in req.extra_env {
            merged_vars.insert(k, v);
        }
        let env = LoginEnv::from_map(merged_vars);
        let arg_refs: Vec<&str> = req.args.iter().map(String::as_str).collect();
        let mut child = ManagedChild::spawn(&req.program, &arg_refs, &req.cwd, &env)
            .map_err(|e| AdapterError::SpawnFailed(e.to_string()))?;

        let stdin = child
            .child_mut()
            .stdin
            .take()
            .ok_or_else(|| AdapterError::SpawnFailed("missing child stdin".into()))?;
        let stdout = child
            .child_mut()
            .stdout
            .take()
            .ok_or_else(|| AdapterError::SpawnFailed("missing child stdout".into()))?;
        let stderr = child.child_mut().stderr.take();

        Ok(ProcessIo {
            stdin: Box::pin(stdin),
            stdout: Box::pin(stdout),
            stderr: stderr.map(|s| Box::pin(s) as Pin<Box<dyn AsyncRead + Send>>),
            terminator: Box::new(RealTerminator(child)),
        })
    }
}

/// Incoming JSON-RPC 2.0 server message (either a notification or a server-initiated request).
#[derive(Debug, Clone)]
pub enum IncomingJsonRpc {
    Notification {
        method: String,
        params: Value,
    },
    ServerRequest {
        id: Value,
        method: String,
        params: Value,
    },
    Exited {
        stderr_tail: String,
    },
}

type PendingRpcMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, RpcFailure>>>>>;

/// Shared bidirectional JSON-RPC 2.0 line-protocol client used by Codex, Agy (ACP), and DSH (ACP).
pub struct JsonRpcClient {
    stdin: Arc<AsyncMutex<Pin<Box<dyn AsyncWrite + Send>>>>,
    pending: PendingRpcMap,
    next_id: AtomicU64,
    terminator: AsyncMutex<Option<Box<dyn ProcessTerminator>>>,
    exited: Arc<AtomicBool>,
}

/// Why a JSON-RPC request got no result.
#[derive(Debug)]
pub enum RpcFailure {
    /// The engine answered with an error; `message` is its own text.
    Refused { code: Option<i64>, message: String },
    /// The process is gone.
    Exited { stderr_tail: String },
    /// Not sent, or no answer in time.
    Local(AdapterError),
}

impl RpcFailure {
    fn into_adapter_error(self, method: &str) -> AdapterError {
        match self {
            RpcFailure::Refused {
                code: Some(-32601),
                message,
            } => AdapterError::Unsupported(format!("{method}: {}", truncate_err(&message, 200))),
            RpcFailure::Refused { message, .. } => classify_harness_error(&message),
            RpcFailure::Exited { stderr_tail } if stderr_tail.trim().is_empty() => {
                AdapterError::Protocol(format!("the engine exited during '{method}'"))
            }
            RpcFailure::Exited { stderr_tail } => classify_harness_error(&stderr_tail),
            RpcFailure::Local(e) => e,
        }
    }

    /// What to tell the user about a turn that failed this way.
    pub fn text(&self) -> String {
        match self {
            RpcFailure::Refused { message, .. } => message.clone(),
            RpcFailure::Exited { stderr_tail } => stderr_tail.clone(),
            RpcFailure::Local(e) => e.to_string(),
        }
    }
}

/// The message of a JSON-RPC error, with the detail many servers keep in `data` ("Internal error"
/// alone says nothing).
fn rpc_error_text(err: &Value) -> String {
    let message = err
        .get("message")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| err.to_string());
    let detail = err.get("data").and_then(|d| {
        d.as_str().or_else(|| {
            ["details", "message", "error", "reason"]
                .iter()
                .find_map(|k| d.get(k).and_then(Value::as_str))
        })
    });
    match detail.map(str::trim).filter(|d| !d.is_empty()) {
        Some(d) if !message.contains(d) => format!("{message}: {d}"),
        _ => message,
    }
}

impl JsonRpcClient {
    pub fn start(io: ProcessIo) -> (Arc<Self>, mpsc::UnboundedReceiver<IncomingJsonRpc>) {
        let stdin = Arc::new(AsyncMutex::new(io.stdin));
        let pending: PendingRpcMap = Arc::new(Mutex::new(HashMap::new()));
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();

        let stderr_buf = Arc::new(Mutex::new(String::new()));
        if let Some(stderr) = io.stderr {
            let buf_clone = Arc::clone(&stderr_buf);
            tokio::spawn(async move {
                let mut lr = LineReader::new(stderr);
                while let Ok(Some(line)) = lr.next_line_lossy().await {
                    let mut guard = buf_clone.lock().unwrap();
                    if guard.len() < 4096 {
                        if !guard.is_empty() {
                            guard.push('\n');
                        }
                        guard.push_str(&line);
                    }
                }
            });
        }

        let pending_reader = Arc::clone(&pending);
        let stderr_reader = Arc::clone(&stderr_buf);
        let exited = Arc::new(AtomicBool::new(false));
        let exited_reader = Arc::clone(&exited);
        tokio::spawn(async move {
            let mut reader = LineReader::new(io.stdout);
            while let Ok(Some(line)) = reader.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };

                let has_id = msg.get("id").is_some_and(|v| !v.is_null());
                let method = msg
                    .get("method")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);

                if let Some(m) = method {
                    let params = msg.get("params").cloned().unwrap_or(Value::Null);
                    if has_id {
                        let id = msg.get("id").cloned().unwrap();
                        let _ = ev_tx.send(IncomingJsonRpc::ServerRequest {
                            id,
                            method: m,
                            params,
                        });
                    } else {
                        let _ = ev_tx.send(IncomingJsonRpc::Notification { method: m, params });
                    }
                } else if has_id {
                    let id_key = rpc_id_key(msg.get("id").unwrap());
                    let tx = pending_reader.lock().unwrap().remove(&id_key);
                    if let Some(tx) = tx {
                        if let Some(err) = msg.get("error")
                            && !err.is_null()
                        {
                            let _ = tx.send(Err(RpcFailure::Refused {
                                code: err.get("code").and_then(Value::as_i64),
                                message: rpc_error_text(err),
                            }));
                        } else {
                            let res = msg.get("result").cloned().unwrap_or(Value::Null);
                            let _ = tx.send(Ok(res));
                        }
                    }
                }
            }

            // Process exited: fail all pending calls with stderr context
            settle_stderr(&stderr_reader).await;
            exited_reader.store(true, Ordering::SeqCst);
            let stderr_tail = stderr_reader.lock().unwrap().clone();
            let waiters: Vec<_> = pending_reader
                .lock()
                .unwrap()
                .drain()
                .map(|(_, tx)| tx)
                .collect();
            for tx in waiters {
                let _ = tx.send(Err(RpcFailure::Exited {
                    stderr_tail: stderr_tail.clone(),
                }));
            }
            let _ = ev_tx.send(IncomingJsonRpc::Exited { stderr_tail });
        });

        let client = Arc::new(Self {
            stdin,
            pending,
            next_id: AtomicU64::new(1),
            terminator: AsyncMutex::new(Some(io.terminator)),
            exited,
        });
        (client, ev_rx)
    }

    /// Whether the process behind this client is gone.
    pub fn has_exited(&self) -> bool {
        self.exited.load(Ordering::SeqCst)
    }

    pub async fn request(&self, method: &str, params: Value) -> AdapterResult<Value> {
        self.request_with_timeout(method, params, Some(DEFAULT_REQUEST_TIMEOUT))
            .await
    }

    /// Sends a JSON-RPC 2.0 request with an optional timeout (`P1-12`).
    /// Pass `timeout = None` for long-running turns (`session/prompt`) so they are bounded
    /// only by process exit or explicit session cancellation, never killed after 30s.
    pub async fn request_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> AdapterResult<Value> {
        self.call(method, params, timeout)
            .await
            .map_err(|e| e.into_adapter_error(method))
    }

    /// Like [`Self::request_with_timeout`], keeping the engine's own error text.
    pub async fn call(
        &self,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, RpcFailure> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let id_val = Value::from(id);
        let id_key = rpc_id_key(&id_val);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id_key.clone(), tx);
        // The reader fails what is pending once, when the process ends; nobody would answer a
        // request added after that.
        if self.has_exited() {
            self.pending.lock().unwrap().remove(&id_key);
            return Err(RpcFailure::Exited {
                stderr_tail: String::new(),
            });
        }

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "method": method,
            "params": params,
        });
        if let Err(e) = self.write_json(&payload).await {
            self.pending.lock().unwrap().remove(&id_key);
            return Err(RpcFailure::Local(e));
        }

        let closed = |_| {
            RpcFailure::Local(AdapterError::Protocol(format!(
                "JSON-RPC channel closed on '{method}'"
            )))
        };
        match timeout {
            Some(dur) => tokio::time::timeout(dur, rx)
                .await
                .map_err(|_| {
                    self.pending.lock().unwrap().remove(&id_key);
                    RpcFailure::Local(AdapterError::Protocol(format!(
                        "JSON-RPC request '{method}' timed out"
                    )))
                })?
                .map_err(closed)?,
            None => rx.await.map_err(closed)?,
        }
    }

    pub async fn notify(&self, method: &str, params: Value) -> AdapterResult<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        self.write_json(&payload).await
    }

    pub async fn respond_ok(&self, id: Value, result: Value) -> AdapterResult<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        });
        self.write_json(&payload).await
    }

    pub async fn respond_err(&self, id: Value, code: i64, message: &str) -> AdapterResult<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        });
        self.write_json(&payload).await
    }

    async fn write_json(&self, val: &Value) -> AdapterResult<()> {
        let mut line = serde_json::to_string(val)
            .map_err(|e| AdapterError::Protocol(format!("serialize rpc json: {e}")))?;
        line.push('\n');
        let mut guard = self.stdin.lock().await;
        guard.write_all(line.as_bytes()).await?;
        guard.flush().await?;
        Ok(())
    }

    pub async fn shutdown(&self) {
        if let Some(mut term) = self.terminator.lock().await.take() {
            term.terminate().await;
        }
    }
}

/// stdout can close a moment before the reason on stderr has been read; without this the reason was
/// lost by chance.
pub async fn settle_stderr(buf: &Mutex<String>) {
    let mut last = usize::MAX;
    for _ in 0..10 {
        let len = buf.lock().unwrap().len();
        if len > 0 && len == last {
            break;
        }
        last = len;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn rpc_id_key(v: &Value) -> String {
    match v {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        other => other.to_string(),
    }
}

/// Writes a single NDJSON object line to an `AsyncWrite` stream.
pub async fn write_ndjson_line<W: AsyncWrite + Unpin>(
    writer: &mut W,
    val: &Value,
) -> AdapterResult<()> {
    let mut line = serde_json::to_string(val)
        .map_err(|e| AdapterError::Protocol(format!("serialize ndjson: {e}")))?;
    line.push('\n');
    writer.write_all(line.as_bytes()).await?;
    writer.flush().await?;
    Ok(())
}

/// Runs a non-interactive read-only CLI invocation with strict timeout (`P1-18`).
pub async fn run_cli_oneshot(
    exe: &Path,
    args: &[String],
    cwd: &Path,
    env: &LoginEnv,
    extra_env: &[(&str, &str)],
    timeout_secs: u64,
) -> AdapterResult<String> {
    let mut cmd = Command::new(exe);
    cmd.args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let dur = Duration::from_secs(timeout_secs.clamp(5, 120));
    let output = tokio::time::timeout(dur, cmd.output())
        .await
        .map_err(|_| AdapterError::Protocol(format!("oneshot timed out after {}s", dur.as_secs())))?
        .map_err(|e| AdapterError::SpawnFailed(e.to_string()))?;

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        return Err(classify_harness_error(msg));
    }
    Ok(stdout)
}

/// Ends a short-lived helper process the gentle way: end of input first (the CLI finishes what it is
/// doing, which can include writing back a login it has just renewed), SIGKILL only after `grace`.
/// Killing a CLI in the middle of a token renewal can lose the new token and sign the user out.
pub async fn finish_helper_process(
    stdin: Option<tokio::process::ChildStdin>,
    mut child: tokio::process::Child,
    grace: Duration,
) {
    drop(stdin);
    if tokio::time::timeout(grace, child.wait()).await.is_err() {
        let _ = child.kill().await;
    }
}

#[cfg(unix)]
fn file_inode(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| m.ino())
}

#[cfg(not(unix))]
fn file_inode(_path: &Path) -> Option<u64> {
    None
}

/// Metadata fingerprint `(byte_len, mtime_nanos, inode)` used to skip redundant reads/decompressions
/// on `.zstd` or unchanged log files during `spectate()` (`P2-05`).
pub type FileSignature = (u64, u128, Option<u64>);

pub fn file_signature(path: &Path) -> Option<FileSignature> {
    let meta = std::fs::metadata(path).ok()?;
    let mtime_nanos = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    Some((meta.len(), mtime_nanos, file_inode(path)))
}

/// Which copy of a program is installed: where it really is, and which file that is. An update changes it even
/// when the path (or a link to it) stays the same.
pub type ProgramStamp = (PathBuf, FileSignature);

pub fn program_stamp(path: &Path) -> Option<ProgramStamp> {
    let real = std::fs::canonicalize(path).ok()?;
    let signature = file_signature(&real)?;
    Some((real, signature))
}

/// Returns `true` if `path`'s `(len, mtime, inode)` changed relative to `prev`, updating `prev`.
pub fn file_signature_changed(path: &Path, prev: &mut Option<FileSignature>) -> bool {
    let cur = file_signature(path);
    if cur.is_some() && cur != *prev {
        *prev = cur;
        true
    } else {
        false
    }
}

/// Incremental byte-offset JSONL tailer (`P2-05`).
/// Reads ONLY newly appended bytes since the previous poll, enforces `MAX_LINE_BYTES`, and resets
/// automatically if the file is truncated or replaced (inode change).
pub struct IncrementalJsonlCursor {
    path: PathBuf,
    offset: u64,
    inode: Option<u64>,
    partial: Vec<u8>,
    oversized: bool,
}

impl IncrementalJsonlCursor {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            offset: 0,
            inode: None,
            partial: Vec::with_capacity(4096),
            oversized: false,
        }
    }

    /// Reads newly appended complete JSONL lines since the last call.
    /// Returns `(parsed_values, was_reset)`. Does ZERO file reads if byte length & inode are unchanged.
    pub fn poll_new_values(&mut self) -> AdapterResult<(Vec<Value>, bool)> {
        let Ok(meta) = std::fs::metadata(&self.path) else {
            return Ok((Vec::new(), false));
        };
        let cur_len = meta.len();
        let cur_inode = file_inode(&self.path);

        let replaced = match (self.inode, cur_inode) {
            (Some(old), Some(new)) => old != new,
            _ => false,
        };
        let mut was_reset = false;
        if replaced || cur_len < self.offset {
            self.offset = 0;
            self.partial.clear();
            self.oversized = false;
            was_reset = true;
        }
        self.inode = cur_inode;

        if cur_len == self.offset {
            return Ok((Vec::new(), was_reset));
        }

        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(self.offset))?;
        let to_read = (cur_len - self.offset) as usize;
        let mut delta = Vec::with_capacity(to_read.min(256 * 1024));
        file.read_to_end(&mut delta)?;
        self.offset += delta.len() as u64;

        let mut values = Vec::new();
        for &b in &delta {
            if b == b'\n' {
                if !self.oversized {
                    if self.partial.last() == Some(&b'\r') {
                        self.partial.pop();
                    }
                    if let Ok(line) = std::str::from_utf8(&self.partial) {
                        let trimmed = line.trim();
                        if !trimmed.is_empty()
                            && let Ok(v) = serde_json::from_str::<Value>(trimmed)
                        {
                            values.push(v);
                        }
                    }
                }
                self.partial.clear();
                self.oversized = false;
            } else if !self.oversized {
                if self.partial.len() < MAX_LINE_BYTES {
                    self.partial.push(b);
                } else {
                    self.oversized = true;
                    self.partial.clear();
                }
            }
        }
        Ok((values, was_reset))
    }
}

/// Starts a non-recursive `notify` watcher on `path`'s parent directory, pushing wakeups onto `rx`
/// whenever filesystem activity touches the directory (`P2-05`). Falls back cleanly to `None` if
/// the OS watcher cannot be initialized (caller uses `SPECTATE_FALLBACK_POLL` >= 1s).
pub fn watch_path_changes(
    path: &Path,
) -> (Option<RecommendedWatcher>, mpsc::UnboundedReceiver<()>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let watch_dir = path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let watcher = notify::recommended_watcher(move |res: Result<Event, notify::Error>| {
        if res.is_ok() {
            let _ = tx.send(());
        }
    })
    .ok()
    .and_then(|mut w| {
        w.watch(&watch_dir, RecursiveMode::NonRecursive).ok()?;
        Some(w)
    });
    (watcher, rx)
}

/// Lightweight runtime capability downgrade cache (`04-adapters.md §0.5`, `P2-07`).
/// When a harness returns a method-not-found / unsupported error for an optional capability,
/// that capability is downgraded to `false` until the detected harness version changes.
#[derive(Debug, Default)]
pub struct CapabilityDowngradeCache {
    inner: RwLock<HashMap<HarnessId, (String, HashSet<String>)>>,
}

impl CapabilityDowngradeCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_downgrade(&self, harness: HarnessId, version: &str, cap_key: &str) {
        let mut guard = self.inner.write().unwrap();
        let entry = guard
            .entry(harness)
            .or_insert_with(|| (version.to_string(), HashSet::new()));
        if entry.0 != version {
            entry.0 = version.to_string();
            entry.1.clear();
        }
        entry.1.insert(cap_key.to_string());
    }

    pub fn is_downgraded(&self, harness: HarnessId, version: &str, cap_key: &str) -> bool {
        let guard = self.inner.read().unwrap();
        guard
            .get(&harness)
            .is_some_and(|(ver, set)| ver == version && set.contains(cap_key))
    }

    pub fn clear_for_version_change(&self, harness: HarnessId, current_version: &str) {
        let mut guard = self.inner.write().unwrap();
        if let Some((ver, _)) = guard.get(&harness)
            && ver != current_version
        {
            guard.remove(&harness);
        }
    }

    pub fn apply_to_capabilities(
        &self,
        harness: HarnessId,
        version: &str,
        caps: &mut Capabilities,
    ) {
        let downgraded: Vec<String> = {
            let guard = self.inner.read().unwrap();
            match guard.get(&harness) {
                Some((ver, set)) if ver == version => set.iter().cloned().collect(),
                _ => return,
            }
        };
        for key in downgraded {
            match key.as_str() {
                "fork" => caps.fork = false,
                "compact" => caps.compact = false,
                "rename" => caps.rename = false,
                "modeSwitch" => caps.mode_switch = false,
                "steer" => caps.steer = false,
                "fast" => caps.fast = false,
                "plan" => caps.plan = false,
                "spectate" => caps.spectate = false,
                "quotaWindows" => caps.quota_windows = false,
                "nativeQueue" => caps.native_queue = NativeQueueCap::Bool(false),
                "background" => caps.background = ReadCap::Bool(false),
                "rewindConversation" => caps.rewind_conversation = RewindCap::Bool(false),
                _ => {}
            }
            caps.reasons
                .insert(key, "cap.runtime.downgraded".to_string());
        }
    }
}

pub fn global_downgrade_cache() -> &'static CapabilityDowngradeCache {
    static CACHE: OnceLock<CapabilityDowngradeCache> = OnceLock::new();
    CACHE.get_or_init(CapabilityDowngradeCache::new)
}

/// Returns true when an `AdapterError` indicates an unsupported or missing RPC method
/// that should trigger a runtime capability downgrade (`04-adapters.md §0.5`).
pub fn is_method_unsupported_error(err: &AdapterError) -> bool {
    match err {
        AdapterError::Unsupported(_) => true,
        AdapterError::Protocol(msg) => {
            let lower = msg.to_ascii_lowercase();
            lower.contains("method not found")
                || lower.contains("unknown method")
                || lower.contains("unknown command")
                || lower.contains("not supported")
                || lower.contains("unsupported")
                || lower.contains("-32601")
        }
        _ => false,
    }
}

/// 从工具调用的参数对象里取给人看的目标：命令、路径、匹配模式、查询词或网址。只取第一行，最多 120 个字符。
pub fn input_target(input: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    let obj = input.as_object()?;
    for key in [
        "command",
        "cmd",
        "file_path",
        "path",
        "pattern",
        "query",
        "url",
        "glob",
    ] {
        let text = match obj.get(key) {
            Some(Value::String(v)) => v.clone(),
            Some(Value::Array(parts)) if parts.len() >= 3 => parts
                .last()
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" "),
            _ => continue,
        };
        let line = text.lines().map(str::trim).find(|l| !l.is_empty());
        if let Some(l) = line {
            return Some(l.chars().take(120).collect());
        }
    }
    None
}

#[cfg(test)]
mod failure_and_attachment_tests {
    use super::*;
    use hub_proto::BlobRef;

    #[test]
    fn a_refused_key_of_any_provider_is_recognised_and_stays_readable() {
        for text in [
            "API Error: 401 {\"error\":{\"message\":\"Incorrect API key provided: sk-***\",\"code\":\"invalid_api_key\"}}",
            "API Error: 400 API key not valid. Please pass a valid API key.",
            "unexpected status 401 Unauthorized: gateway says no",
            "Invalid API key · Please run /login",
        ] {
            let d = turn_failure_data(text);
            assert_eq!(d["code"], "HARNESS_NOT_LOGGED_IN", "{text}");
            assert_eq!(d["message"], text);
        }
        for text in [
            "API Error: 429 RESOURCE_EXHAUSTED",
            "API Error: 403 model gemini-3-pro is not allowed for this key",
            "model `gpt-5.4` not found",
        ] {
            assert_eq!(turn_failure_data(text)["code"], "HARNESS_PROTOCOL_ERROR");
        }
    }

    #[test]
    fn rpc_error_detail_is_not_lost() {
        assert_eq!(
            rpc_error_text(&json!({ "code": -32603, "message": "Internal error",
                "data": { "details": "quota exceeded" } })),
            "Internal error: quota exceeded"
        );
        assert_eq!(rpc_error_text(&json!({ "message": "plain" })), "plain");
    }

    #[tokio::test]
    async fn attachments_are_inlined_named_or_refused_never_dropped() {
        let dir = std::env::temp_dir().join(format!("rdhub att {}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        let blob = |id: &str, mime: &str, exists: bool| {
            let p = dir.join(id);
            if exists {
                std::fs::write(&p, b"data").unwrap();
            }
            let r = BlobRef {
                id: id.into(),
                mime: mime.into(),
                size: 4,
                name: Some(format!("{id}.file")),
                width: None,
                height: None,
            };
            (r, p)
        };
        let input = UserInput {
            text: "look".into(),
            attachment_paths: vec![
                blob("img", "image/png", true),
                blob("doc", "application/pdf", true),
                blob("log", "text/plain", true),
            ],
            refs: Vec::new(),
        };
        let ready = read_attachments(&input, InlineSupport::IMAGES_ONLY)
            .await
            .unwrap();
        assert!(matches!(&ready[0], ReadyAttachment::Image { base64, .. } if base64 == "ZGF0YQ=="));
        let text = text_with_file_paths("look", &ready);
        for id in ["doc", "log"] {
            assert!(text.contains(&dir.join(id).display().to_string()), "{text}");
        }
        assert!(file_uri(&dir).contains("rdhub%20att"));

        let pdf_ok = InlineSupport {
            max_pdf_bytes: 1000,
            ..InlineSupport::IMAGES_ONLY
        };
        let ready = read_attachments(&input, pdf_ok).await.unwrap();
        assert!(matches!(&ready[1], ReadyAttachment::Pdf { .. }));

        let gone = UserInput {
            attachment_paths: vec![blob("missing", "image/png", false)],
            ..Default::default()
        };
        let err = read_attachments(&gone, pdf_ok).await.unwrap_err();
        assert!(err.to_string().contains("missing.file"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod input_target_tests {
    use super::input_target;
    use serde_json::json;

    #[test]
    fn picks_command_then_path() {
        assert_eq!(
            input_target(&json!({"command": "ls -la\n"})).as_deref(),
            Some("ls -la")
        );
        assert_eq!(
            input_target(&json!({"pattern": "**/*.json"})).as_deref(),
            Some("**/*.json")
        );
        assert_eq!(input_target(&json!({"other": 1})), None);
        assert_eq!(input_target(&json!("str")), None);
    }
}

/// Added and removed lines of a unified diff.
pub(crate) fn count_diff_lines(diff: &str) -> (u32, u32) {
    let mut added = 0u32;
    let mut removed = 0u32;
    for line in diff.lines() {
        if line.starts_with('+') && !line.starts_with("+++") {
            added += 1;
        } else if line.starts_with('-') && !line.starts_with("---") {
            removed += 1;
        }
    }
    (added, removed)
}

/// Lines added and removed between two texts. Above `LINE_DIFF_CELLS` the changed middle counts as replaced whole.
pub(crate) fn count_line_changes(old: &str, new: &str) -> (u32, u32) {
    const LINE_DIFF_CELLS: usize = 4_000_000;
    let a: Vec<&str> = old.lines().collect();
    let b: Vec<&str> = new.lines().collect();
    let head = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let tail = a[head..]
        .iter()
        .rev()
        .zip(b[head..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let a = &a[head..a.len() - tail];
    let b = &b[head..b.len() - tail];
    let mut kept = 0usize;
    if !a.is_empty() && !b.is_empty() && a.len().saturating_mul(b.len()) <= LINE_DIFF_CELLS {
        let mut row = vec![0usize; b.len() + 1];
        for x in a {
            let mut diagonal = 0;
            for (k, y) in b.iter().enumerate() {
                let above = row[k + 1];
                row[k + 1] = if x == y {
                    diagonal + 1
                } else {
                    above.max(row[k])
                };
                diagonal = above;
            }
        }
        kept = row[b.len()];
    }
    ((b.len() - kept) as u32, (a.len() - kept) as u32)
}

/// What an edit or write tool call changes, read from its own arguments: replaced text, several edits, a patch, or
/// a whole file. (0, 0) when the arguments do not say; a made-up number is worse than none.
pub(crate) fn edit_line_counts(args: &Value) -> (u32, u32) {
    let text = |v: &Value, keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|k| v.get(*k).and_then(Value::as_str))
            .map(ToString::to_string)
    };
    let pair = |v: &Value| -> Option<(u32, u32)> {
        let new = text(v, &["new_string", "newText", "newString", "new_str"])?;
        let old = text(v, &["old_string", "oldText", "oldString", "old_str"]).unwrap_or_default();
        Some(count_line_changes(&old, &new))
    };
    if let Some(edits) = args.get("edits").and_then(Value::as_array) {
        return edits
            .iter()
            .filter_map(pair)
            .fold((0, 0), |sum, c| (sum.0 + c.0, sum.1 + c.1));
    }
    if let Some(counts) = pair(args) {
        return counts;
    }
    if let Some(patch) = text(args, &["patch", "diff"]) {
        return count_diff_lines(&patch);
    }
    text(args, &["content"])
        .map(|c| (c.lines().count() as u32, 0))
        .unwrap_or((0, 0))
}

#[cfg(test)]
mod line_count_tests {
    use super::{count_line_changes, edit_line_counts};
    use serde_json::json;

    #[test]
    fn a_replaced_line_is_one_added_and_one_removed() {
        assert_eq!(
            count_line_changes(
                "def add(a, b):\n    return a - b\n",
                "def add(a, b):\n    return a + b\n"
            ),
            (1, 1)
        );
        assert_eq!(count_line_changes("a\nb\nc", "a\nx\nb\nc"), (1, 0));
        assert_eq!(count_line_changes("a\nb\nc\nd", "b\nz\nd"), (1, 2));
        assert_eq!(count_line_changes("same", "same"), (0, 0));
    }

    #[test]
    fn counts_come_from_the_call_itself() {
        assert_eq!(
            edit_line_counts(&json!({"old_string": "a", "new_string": "b\nc"})),
            (2, 1)
        );
        assert_eq!(
            edit_line_counts(&json!({"edits": [
                {"oldText": "a", "newText": "b"}, {"oldText": "c\nd", "newText": ""}
            ]})),
            (1, 3)
        );
        assert_eq!(edit_line_counts(&json!({"content": "1\n2\n3\n"})), (3, 0));
        assert_eq!(
            edit_line_counts(&json!({"patch": "--- a\n+++ b\n-x\n+y\n+z"})),
            (2, 1)
        );
        assert_eq!(edit_line_counts(&json!({"path": "only"})), (0, 0));
    }
}
