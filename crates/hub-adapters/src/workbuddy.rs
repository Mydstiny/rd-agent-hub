//! WorkBuddy (Tencent's desktop AI app), driven through the CLI bundled inside the app.
//!
//! The CLI (`codebuddy`) speaks Claude Code's stream-json protocol, so live sessions use the
//! shared session and reader in `claude.rs` with [`StreamFlavor::WorkBuddy`]. Records on disk have
//! their own format (`workbuddy_history.rs`).
//!
//! Sign-in: the desktop app encrypts its login with a key only the app holds, and the Hub leaves
//! that alone. The CLI runs with `CODEBUDDY_AUTH_FILE_PATH` pointing at a file in the Hub's own data
//! directory, so the Hub has a separate sign-in while sessions stay shared with the app.

use crate::claude::{
    StreamSessionShared, claude_result_error_text, collect_jsonl_in_dir, make_uuid_v4,
    map_claude_mode, start_stream_session,
};
use crate::common::{
    FileSignature, ProcessIo, ProcessSpawner, ProcessTerminator, RealProcessSpawner,
    RecentlyClosedTracker, SpawnRequest, classify_harness_error, file_mtime_ms, file_signature,
    global_downgrade_cache, is_file_recently_modified, make_id, now_ms, truncate_err,
    write_ndjson_line,
};
use crate::history_cache::HistoryCache;
use crate::line_reader::LineReader;
use crate::stream_flavor::StreamFlavor;
use crate::transcript_state::{QUIET_TOOL_TIMEOUT, TranscriptStates, workbuddy_turn};
use crate::watch::spawn_watch;
use crate::workbuddy_history::{SessionWatch, history_items, last_usage, session_meta};
use crate::{
    AdapterError, AdapterResult, EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter,
    HistoryPage, ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page,
    PageReq, ProbeResult, QuotaSnapshot, SpectateHandle,
};
use async_trait::async_trait;
use hub_proto::{
    ApprovalCap, Capabilities, ComputerCap, EnvCapabilities, EnvState, HarnessErrorCode, HarnessId,
    HarnessState, ImageCap, ModeInfo, ModelInfo, NativeQueueCap, NormMode, Quota, QuotaState,
    ReadCap, RewindCap, SessionConfig, SessionUsage, StreamingCap, TurnStatus, UsageCap,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

const SIGN_IN_TIMEOUT: Duration = Duration::from_secs(300);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(20);
/// The CLI reports success slightly before its credential file is in place.
const AUTH_FILE_WAIT: Duration = Duration::from_secs(5);

pub fn workbuddy_capabilities() -> Capabilities {
    let mode = |id: &str, norm: NormMode, rank: u8, label: &str| ModeInfo {
        id: id.to_string(),
        norm,
        rank,
        label_key: format!("mode.{label}"),
    };
    let reasons = [
        ("fork", "cap.workbuddy.fork_unsupported"),
        ("rename", "cap.workbuddy.rename_unsupported"),
        ("rewindConversation", "cap.workbuddy.rewind_unsupported"),
    ];
    Capabilities {
        streaming: StreamingCap::Full,
        approvals: ApprovalCap::Bool(true),
        questions: ApprovalCap::Bool(true),
        modes: vec![
            mode("plan", NormMode::Plan, 0, "plan"),
            mode("default", NormMode::Ask, 1, "ask"),
            mode("acceptEdits", NormMode::AutoEdit, 2, "auto_edit"),
            mode("auto", NormMode::Other, 2, "auto"),
            mode("bypassPermissions", NormMode::Full, 3, "full"),
        ],
        mode_switch: true,
        fast: false,
        steer: true,
        interrupt: true,
        fork: false,
        compact: true,
        rename: false,
        native_queue: NativeQueueCap::Bool(false),
        subagents: ReadCap::Bool(false),
        computer: ComputerCap::Bool(false),
        plan: true,
        todo: false,
        background: ReadCap::Bool(false),
        env: EnvCapabilities {
            skills: false,
            plugins: false,
            mcp: true,
            commands: true,
        },
        rewind_conversation: RewindCap::Bool(false),
        quota_windows: false,
        usage: UsageCap::Bool(true),
        spectate: true,
        images: ImageCap::Bool(true),
        files: true,
        reasons: reasons
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<BTreeMap<_, _>>(),
    }
}

/// The app's Electron binary, run as Node, and the CLI script inside the app.
#[derive(Debug, Clone, PartialEq)]
struct WorkBuddyCli {
    program: PathBuf,
    script: PathBuf,
}

impl WorkBuddyCli {
    /// Looks for the CLI inside one app folder (`WorkBuddy.app`, or the Windows install folder).
    fn in_app(root: &Path) -> Option<Self> {
        let (resources, programs) = if cfg!(target_os = "macos") {
            let macos = root.join("Contents").join("MacOS");
            (
                root.join("Contents").join("Resources"),
                vec![macos.join("Electron"), macos.join("WorkBuddy")],
            )
        } else {
            (root.join("resources"), vec![root.join("WorkBuddy.exe")])
        };
        let script = resources
            .join("app.asar.unpacked")
            .join("cli")
            .join("bin")
            .join("codebuddy");
        let program = programs.into_iter().find(|p| p.is_file())?;
        script.is_file().then_some(Self { program, script })
    }

    /// A manual path may name anything inside the app: its binary or the CLI script.
    fn from_manual(path: &Path) -> Option<Self> {
        path.ancestors().find_map(Self::in_app)
    }

    fn locate(manual: Option<&Path>, env: &LoginEnv) -> Option<Self> {
        if let Some(found) = manual.and_then(Self::from_manual) {
            return Some(found);
        }
        default_app_folders(env)
            .iter()
            .find_map(|p| Self::in_app(p))
    }

    /// Version from the CLI's own `package.json`; nothing is started to read it.
    fn version(&self) -> Option<String> {
        let manifest = self.script.parent()?.parent()?.join("package.json");
        let v: Value = serde_json::from_slice(&std::fs::read(manifest).ok()?).ok()?;
        v.get("version")?.as_str().map(ToString::to_string)
    }
}

fn default_app_folders(env: &LoginEnv) -> Vec<PathBuf> {
    if cfg!(target_os = "macos") {
        let mut dirs = vec![PathBuf::from("/Applications/WorkBuddy.app")];
        dirs.extend(dirs::home_dir().map(|h| h.join("Applications").join("WorkBuddy.app")));
        dirs
    } else if cfg!(windows) {
        env.get("LOCALAPPDATA")
            .map(|d| PathBuf::from(d).join("Programs").join("WorkBuddy"))
            .into_iter()
            .collect()
    } else {
        Vec::new()
    }
}

/// The Hub's own WorkBuddy sign-in, as far as it can be told without opening it.
#[derive(Clone)]
struct AuthFile {
    path: PathBuf,
    /// State of the file when the service last refused it: signed out until it changes.
    rejected: Arc<Mutex<Option<FileSignature>>>,
}

impl AuthFile {
    fn signed_in(&self) -> bool {
        let Some(sig) = file_signature(&self.path) else {
            return false;
        };
        let mut marker = self.path.clone().into_os_string();
        marker.push(".logged-out");
        sig.0 > 0 && !Path::new(&marker).exists() && *self.rejected.lock().unwrap() != Some(sig)
    }

    fn mark_rejected(&self) {
        *self.rejected.lock().unwrap() = file_signature(&self.path);
    }

    /// Creates the containing folder, readable by this user only.
    fn prepare_dir(&self) -> std::io::Result<PathBuf> {
        let dir = self
            .path
            .parent()
            .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(dir)
    }
}

/// WorkBuddy adapter (`codebuddy -p --input-format stream-json --output-format stream-json ...`).
pub struct WorkBuddyAdapter {
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_cli: Option<WorkBuddyCli>,
    config_dir: Option<PathBuf>,
    auth: AuthFile,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    /// Context window per model id, from the CLI's model list.
    context_windows: Mutex<HashMap<String, u64>>,
    transcripts: Arc<TranscriptStates>,
    history: Arc<HistoryCache>,
}

impl WorkBuddyAdapter {
    /// `auth_file` is an absolute path in the Hub's data directory.
    pub fn new(manual_paths: crate::SharedManualPaths, auth_file: PathBuf) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_cli: None,
            config_dir: dirs::home_dir().map(|h| h.join(".workbuddy")),
            auth: AuthFile {
                path: auth_file,
                rejected: Arc::new(Mutex::new(None)),
            },
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            context_windows: Mutex::new(HashMap::new()),
            transcripts: Arc::new(TranscriptStates::new(workbuddy_turn)),
            history: Arc::new(HistoryCache::default()),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        config_dir: PathBuf,
        auth_file: PathBuf,
    ) -> Self {
        Self {
            spawner,
            fake_cli: Some(WorkBuddyCli {
                program: PathBuf::from("/fake/WorkBuddy"),
                script: PathBuf::from("/fake/cli/bin/codebuddy"),
            }),
            config_dir: Some(config_dir),
            ..Self::new(crate::new_shared_manual_paths(), auth_file)
        }
    }

    fn resolve_cli(&self, env: &LoginEnv) -> Option<WorkBuddyCli> {
        if let Some(ref fake) = self.fake_cli {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Workbuddy)
            .cloned();
        WorkBuddyCli::locate(manual.as_deref(), env)
    }

    /// The environment the desktop app gives its CLI, plus the Hub's own credential file.
    fn cli_env(&self) -> Vec<(String, String)> {
        let mut env: Vec<(String, String)> = [
            ("ELECTRON_RUN_AS_NODE", "1"),
            // Only the headless bundle ships with the app.
            ("CODEBUDDY_FORCE_LITE_WB_BUNDLE", "1"),
            ("CODEBUDDY_FORCE_HEADLESS_BUNDLE", "1"),
            ("CODEBUDDY_DISABLE_PRODUCT_CACHE", "1"),
            ("DISABLE_AUTOUPDATER", "1"),
            ("WORKBUDDY_DATA_FOLDER_NAME", ".workbuddy"),
            ("CODEBUDDY_PROJECT_CONFIG_DIR", ".workbuddy"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        if let Some(ref dir) = self.config_dir {
            let dir = dir.to_string_lossy();
            env.push(("CODEBUDDY_CONFIG_DIR".to_string(), dir.to_string()));
            env.push(("WORKBUDDY_CONFIG_DIR".to_string(), dir.to_string()));
        }
        env.push((
            "CODEBUDDY_AUTH_FILE_PATH".to_string(),
            self.auth.path.to_string_lossy().to_string(),
        ));
        env
    }

    async fn spawn_cli(
        &self,
        cwd: PathBuf,
        extra_args: Vec<String>,
        extra_env: Vec<(String, String)>,
    ) -> AdapterResult<ProcessIo> {
        let env = self.last_env.lock().unwrap().clone();
        let cli = self.resolve_cli(&env).ok_or(AdapterError::Missing)?;
        let mut args = vec![cli.script.to_string_lossy().into_owned()];
        args.extend(
            [
                "-p",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--verbose",
            ]
            .map(str::to_string),
        );
        args.extend(extra_args);
        let mut full_env = self.cli_env();
        full_env.extend(extra_env);
        self.spawner
            .spawn(SpawnRequest {
                program: cli.program,
                args,
                cwd,
                env,
                extra_env: full_env,
            })
            .await
    }

    /// A process for control requests or one prompt; it leaves no session behind.
    async fn control_channel(
        &self,
        cwd: PathBuf,
        extra_args: &[&str],
        extra_env: Vec<(String, String)>,
    ) -> AdapterResult<ControlChannel> {
        let mut args = vec!["--no-session-persistence".to_string()];
        args.extend(extra_args.iter().map(|a| (*a).to_string()));
        let io = self.spawn_cli(cwd, args, extra_env).await?;
        let mut channel = ControlChannel::new(io);
        // The reply carries account data; nothing of it is kept.
        channel.request(json!({ "subtype": "initialize" })).await?;
        Ok(channel)
    }

    fn remember_models(&self, reply: &Value) {
        let raw = reply
            .get("rawModels")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        // The app's own default leads: clients start new sessions with the first model of the list.
        let is_default = |m: &&Value| m.get("isDefault").and_then(Value::as_bool) == Some(true);
        let models: Vec<ModelInfo> = raw
            .iter()
            .filter(is_default)
            .chain(raw.iter().filter(|m| !is_default(m)))
            .filter_map(parse_model)
            .collect();
        if models.is_empty() {
            return;
        }
        *self.cached_models.lock().unwrap() = models;
        let mut windows = self.context_windows.lock().unwrap();
        for m in &raw {
            if let (Some(id), Some(n)) = (
                m.get("id").and_then(Value::as_str),
                m.get("maxInputTokens").and_then(Value::as_u64),
            ) {
                windows.insert(id.to_string(), n);
            }
        }
    }

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        find_session_file(self.config_dir.as_deref(), native_id)
    }
}

fn session_files(config_dir: Option<&Path>) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Some(entries) = config_dir.and_then(|d| std::fs::read_dir(d.join("projects")).ok()) {
        for entry in entries.flatten() {
            collect_jsonl_in_dir(&entry.path(), &mut files);
        }
    }
    files
}

fn find_session_file(config_dir: Option<&Path>, native_id: &str) -> Option<PathBuf> {
    session_files(config_dir)
        .into_iter()
        .find(|p| p.file_stem().and_then(|s| s.to_str()) == Some(native_id))
}

/// One entry of `get_available_models` → `rawModels`.
fn parse_model(m: &Value) -> Option<ModelInfo> {
    let id = m.get("id").and_then(Value::as_str)?.to_string();
    let reasoning = m.get("reasoning");
    let supports = m.get("supportsReasoning").and_then(Value::as_bool) == Some(true);
    let mut efforts: Vec<String> = reasoning
        .and_then(|r| r.get("supportedEfforts"))
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default();
    if efforts.is_empty() && supports {
        // Without a list the CLI lowers anything above "high" to "high".
        efforts = ["low", "medium", "high"].map(str::to_string).to_vec();
    }
    let default_effort = reasoning
        .and_then(|r| r.get("defaultEffort").or_else(|| r.get("effort")))
        .and_then(Value::as_str)
        .filter(|e| efforts.iter().any(|x| x == e))
        .map(ToString::to_string);
    Some(ModelInfo {
        label: m
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or(&id)
            .to_string(),
        id,
        efforts,
        default_effort,
        fast: None,
        images: m.get("supportsImages").and_then(Value::as_bool),
    })
}

/// Minimal client for a CLI process that runs no managed session.
struct ControlChannel {
    stdin: Pin<Box<dyn AsyncWrite + Send>>,
    lines: LineReader<Pin<Box<dyn AsyncRead + Send>>>,
    stderr: Arc<Mutex<String>>,
    terminator: Box<dyn ProcessTerminator>,
}

impl ControlChannel {
    fn new(io: ProcessIo) -> Self {
        let stderr = Arc::new(Mutex::new(String::new()));
        if let Some(mut pipe) = io.stderr {
            let kept = Arc::clone(&stderr);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                while let Ok(n) = pipe.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let mut g = kept.lock().unwrap();
                    if g.len() < 4096 {
                        g.push_str(&String::from_utf8_lossy(&buf[..n]));
                    }
                }
            });
        }
        Self {
            stdin: io.stdin,
            lines: LineReader::new(io.stdout),
            stderr,
            terminator: io.terminator,
        }
    }

    async fn send_request(&mut self, request: Value) -> AdapterResult<String> {
        let id = make_id("ctl");
        let frame = json!({ "type": "control_request", "request_id": id, "request": request });
        write_ndjson_line(&mut self.stdin, &frame).await?;
        Ok(id)
    }

    async fn next(&mut self) -> AdapterResult<Value> {
        loop {
            match self.lines.next_line().await {
                Ok(Some(line)) => {
                    if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                        return Ok(v);
                    }
                }
                Ok(None) | Err(_) => {
                    let text = self.stderr.lock().unwrap().clone();
                    return Err(if text.trim().is_empty() {
                        AdapterError::Protocol("workbuddy cli exited".to_string())
                    } else {
                        classify_harness_error(&text)
                    });
                }
            }
        }
    }

    async fn request(&mut self, request: Value) -> AdapterResult<Value> {
        let id = self.send_request(request).await?;
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            loop {
                if let Some(reply) = control_reply(&self.next().await?, &id) {
                    return reply;
                }
            }
        })
        .await
        .map_err(|_| AdapterError::Protocol("workbuddy control_request timed out".to_string()))?
    }

    async fn close(mut self) {
        self.terminator.terminate().await;
    }
}

/// The answer in `frame` to control request `id`, if that is what it is.
fn control_reply(frame: &Value, id: &str) -> Option<AdapterResult<Value>> {
    if frame.get("type").and_then(Value::as_str) != Some("control_response") {
        return None;
    }
    let resp = frame.get("response")?;
    if resp.get("request_id").and_then(Value::as_str) != Some(id) {
        return None;
    }
    if resp.get("subtype").and_then(Value::as_str) == Some("error") {
        let text = resp
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("control error");
        return Some(Err(classify_harness_error(text)));
    }
    Some(Ok(resp.get("response").cloned().unwrap_or(Value::Null)))
}

/// `Err` names only the reason code: the frame may also hold account data.
fn sign_in_outcome(success: bool, error: Option<&Value>) -> AdapterResult<()> {
    if success {
        return Ok(());
    }
    let code = error
        .and_then(|e| e.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("auth_failed");
    Err(AdapterError::Protocol(format!(
        "workbuddy sign-in failed: {}",
        truncate_err(code, 40)
    )))
}

impl WorkBuddyAdapter {
    async fn run_sign_in(
        &self,
        channel: &mut ControlChannel,
        open_url: &(dyn Fn(String) + Send + Sync),
    ) -> AdapterResult<()> {
        let id = channel
            .send_request(json!({ "subtype": "authenticate", "methodId": "external" }))
            .await?;
        loop {
            let frame = channel.next().await?;
            if let Some(reply) = control_reply(&frame, &id) {
                let reply = reply?;
                let ok = reply.get("success").and_then(Value::as_bool) == Some(true);
                return sign_in_outcome(ok, reply.get("error"));
            }
            let Some(req) = frame.get("request") else {
                continue;
            };
            match req.get("subtype").and_then(Value::as_str) {
                Some("auth_url_callback") => {
                    let url = req
                        .pointer("/authState/authUrl")
                        .and_then(Value::as_str)
                        .filter(|u| u.starts_with("https://"))
                        .ok_or_else(|| {
                            AdapterError::Protocol("workbuddy sent no usable sign-in page".into())
                        })?;
                    open_url(url.to_string());
                }
                Some("auth_result_callback") => {
                    let ok = req.get("success").and_then(Value::as_bool) == Some(true);
                    return sign_in_outcome(ok, req.get("error"));
                }
                _ => {}
            }
        }
    }
}

#[async_trait]
impl HarnessAdapter for WorkBuddyAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Workbuddy
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        let mut caps = workbuddy_capabilities();
        let Some(cli) = self.resolve_cli(env) else {
            return ProbeResult {
                id: HarnessId::Workbuddy,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps,
                models: Vec::new(),
            };
        };
        let version = cli.version();
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Workbuddy, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Workbuddy, v, &mut caps);
        }
        let (state, error) = if self.auth.signed_in() {
            (HarnessState::Ready, None)
        } else {
            (
                HarnessState::Error,
                Some(HarnessErrorCode::HarnessNotLoggedIn),
            )
        };
        ProbeResult {
            id: HarnessId::Workbuddy,
            installed: true,
            executable: Some(cli.program),
            version,
            untested: false,
            state,
            error,
            caps,
            models: self.cached_models.lock().unwrap().clone(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        let limit = if q.limit == 0 { 500 } else { q.limit.min(2000) };
        let mut items = Vec::new();
        if !q.archived {
            let config_dir = self.config_dir.clone();
            items = tokio::task::spawn_blocking(move || {
                let mut dated: Vec<(i64, PathBuf)> = session_files(config_dir.as_deref())
                    .into_iter()
                    .map(|p| (file_mtime_ms(&p), p))
                    .collect();
                dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));
                let mut metas: Vec<NativeSessionMeta> = dated
                    .iter()
                    .filter_map(|(_, p)| session_meta(p))
                    .filter(|m| match q.cwd {
                        Some(ref cwd) => m.cwd == *cwd,
                        None => m.cwd.exists(),
                    })
                    .take(limit)
                    .collect();
                metas.sort_by_key(|m| std::cmp::Reverse(m.updated_at));
                metas
            })
            .await
            .unwrap_or_default();
        }
        Ok(Page { items, next: None })
    }

    async fn read_history(&self, native_id: &str, page: PageReq) -> AdapterResult<HistoryPage> {
        let config_dir = self.config_dir.clone();
        let id = native_id.to_string();
        let parse_id = id.clone();
        self.history
            .read(
                native_id,
                page,
                move || {
                    let path = find_session_file(config_dir.as_deref(), &id)?;
                    let key = vec![(path.clone(), file_signature(&path)?)];
                    Some((path, key))
                },
                move |path| history_items(path, &parse_id),
            )
            .await
    }

    /// `None` until the model's context window is known (the CLI's model list was read once).
    async fn read_usage(&self, native_id: &str) -> Option<SessionUsage> {
        let path = self.find_session_file(native_id)?;
        let (model, used) = tokio::task::spawn_blocking(move || last_usage(&path))
            .await
            .ok()??;
        let context_window = *self.context_windows.lock().unwrap().get(&model?)?;
        Some(SessionUsage {
            context_used: used,
            context_window,
            cost_usd: None,
            tokens: None,
        })
    }

    async fn read_config(&self, native_id: &str) -> Option<SessionConfig> {
        let path = self.find_session_file(native_id)?;
        let meta = tokio::task::spawn_blocking(move || session_meta(&path))
            .await
            .ok()??;
        let mut config = meta.config;
        // The records do not say which permission mode a session is in. Named here, the stand-in replaced the
        // user's own choice each time the session was read after a Hub restart.
        config.mode = String::new();
        config.model.is_some().then_some(config)
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        if spec.fork {
            return Err(AdapterError::Unsupported("fork".to_string()));
        }
        if let Some(ref sid) = spec.native_id
            && let Some(path) = self.find_session_file(sid)
            && !self.active_sessions.lock().unwrap().contains(sid)
            && self
                .transcripts
                .busy_elsewhere(sid, &path, &self.recently_closed)
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }
        let env = self.last_env.lock().unwrap().clone();
        if self.resolve_cli(&env).is_none() {
            return Err(AdapterError::Missing);
        }
        if !self.auth.signed_in() {
            return Err(AdapterError::NotLoggedIn);
        }

        let mut args = vec!["--include-partial-messages".to_string()];
        let mut flag = |name: &str, value: &str| {
            args.push(name.to_string());
            args.push(value.to_string());
        };
        let (mode_id, norm) = match spec.config.mode.as_deref() {
            None | Some("native") => ("native", NormMode::Native),
            Some(m) => map_claude_mode(m),
        };
        if norm != NormMode::Native {
            flag("--permission-mode", mode_id);
        }
        let session_id = match spec.native_id {
            Some(id) => {
                flag("--resume", &id);
                id
            }
            None => {
                let id = make_uuid_v4();
                flag("--session-id", &id);
                id
            }
        };
        if let Some(ref model) = spec.config.model {
            flag("--model", model);
        }
        if let Some(ref effort) = spec.config.effort {
            flag("--effort", effort);
        }

        let io = self.spawn_cli(spec.cwd.clone(), args, Vec::new()).await?;
        let auth = self.auth.clone();
        let session = start_stream_session(
            io,
            session_id,
            spec.cwd,
            sink,
            SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: mode_id.to_string(),
                norm,
                fast: None,
            },
            StreamSessionShared {
                flavor: StreamFlavor::WorkBuddy,
                active_sessions: Arc::clone(&self.active_sessions),
                recently_closed: Arc::clone(&self.recently_closed),
                last_quota: Arc::new(Mutex::new(None)),
                last_env_snapshot: Arc::clone(&self.last_env_snapshot),
                cached_models: Arc::new(Mutex::new(Vec::new())),
                on_auth_error: Some(Arc::new(move || auth.mark_rejected())),
                on_model_answer: None,
            },
        );
        // Resuming replays the session's state after `initialize` and ends it with a stray
        // `result`; the second answer proves the replay was read before the first turn starts.
        let started = async {
            session
                .send_control_request(json!({ "subtype": "initialize" }))
                .await?;
            session
                .send_control_request(json!({ "subtype": "get_available_models" }))
                .await
        }
        .await;
        match started {
            Ok(models) => {
                self.remember_models(&models);
                Ok(Box::new(session))
            }
            Err(e) => {
                let _ = Box::new(session).close().await;
                Err(e)
            }
        }
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active = self.active_sessions.lock().unwrap().clone();
        let config_dir = self.config_dir.clone();
        let transcripts = Arc::clone(&self.transcripts);
        let closed = Arc::clone(&self.recently_closed);
        Ok(tokio::task::spawn_blocking(move || {
            session_files(config_dir.as_deref())
                .into_iter()
                .filter(|p| is_file_recently_modified(p, QUIET_TOOL_TIMEOUT))
                .filter_map(|p| {
                    let id = p.file_stem()?.to_str()?.to_string();
                    let busy =
                        !active.contains(&id) && transcripts.busy_elsewhere(&id, &p, &closed);
                    busy.then_some(ExternalActivity {
                        native_id: id,
                        pid: None,
                        busy: true,
                    })
                })
                .collect()
        })
        .await
        .unwrap_or_default())
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .find_session_file(native_id)
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let mut watch = SessionWatch::new(path.clone(), native_id);
        Ok(spawn_watch(path, sink, move || watch.poll()))
    }

    async fn models(&self, cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let cached = self.cached_models.lock().unwrap().clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        if !self.auth.signed_in() {
            return Err(AdapterError::NotLoggedIn);
        }
        let mut channel = self
            .control_channel(cwd.to_path_buf(), &[], Vec::new())
            .await?;
        let reply = channel
            .request(json!({ "subtype": "get_available_models" }))
            .await;
        channel.close().await;
        self.remember_models(&reply?);
        Ok(self.cached_models.lock().unwrap().clone())
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Workbuddy,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::Unavailable,
                limited: None,
                reason: Some("not_reported".to_string()),
            },
        })
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot {
            env: self.last_env_snapshot.lock().unwrap().clone(),
        })
    }

    async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("archive".to_string()))
    }

    async fn oneshot(&self, req: OneShotReq) -> AdapterResult<String> {
        if !self.auth.signed_in() {
            return Err(AdapterError::NotLoggedIn);
        }
        let limit = Duration::from_secs(req.timeout_secs.clamp(5, 120));
        let mut channel = self
            .control_channel(req.cwd, &["--permission-mode", "plan"], Vec::new())
            .await?;
        let run = async {
            let frame = json!({
                "type": "user",
                "message": { "role": "user", "content": req.prompt },
            });
            write_ndjson_line(&mut channel.stdin, &frame).await?;
            loop {
                let msg = channel.next().await?;
                match msg.get("type").and_then(Value::as_str) {
                    Some("result") => return Ok(msg),
                    // Nobody is there to answer: refuse, so the model finishes without the tool.
                    Some("control_request")
                        if msg.pointer("/request/subtype").and_then(Value::as_str)
                            == Some("can_use_tool") =>
                    {
                        let frame = json!({
                            "type": "control_response",
                            "response": {
                                "subtype": "success",
                                "request_id": msg.get("request_id"),
                                "response": StreamFlavor::WorkBuddy
                                    .deny(Some("answer without tools".to_string())),
                            }
                        });
                        write_ndjson_line(&mut channel.stdin, &frame).await?;
                    }
                    _ => {}
                }
            }
        };
        let result = tokio::time::timeout(limit, run).await.unwrap_or_else(|_| {
            Err(AdapterError::Protocol(format!(
                "oneshot timed out after {}s",
                limit.as_secs()
            )))
        });
        channel.close().await;
        let result = result?;
        if StreamFlavor::WorkBuddy.turn_status(&result, false) == TurnStatus::Failed {
            let text = claude_result_error_text(&result);
            let err = classify_harness_error(&text);
            if matches!(err, AdapterError::NotLoggedIn) {
                self.auth.mark_rejected();
            }
            return Err(err);
        }
        result
            .get("result")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .ok_or_else(|| {
                AdapterError::Protocol("workbuddy oneshot returned empty output".to_string())
            })
    }

    fn supports_sign_in(&self) -> bool {
        true
    }

    /// Signs the Hub in to WorkBuddy. The account data in the CLI's answers is never kept,
    /// logged or passed on; the CLI itself writes the credential file.
    async fn sign_in(&self, open_url: Box<dyn Fn(String) + Send + Sync>) -> AdapterResult<()> {
        let dir = self.auth.prepare_dir()?;
        // The CLI opens the page itself with `$BROWSER`, else the system browser. Elsewhere than on
        // Windows a no-op `$BROWSER` leaves that to `open_url`; on Windows the CLI keeps doing it.
        let (env, open_url): (Vec<_>, Box<dyn Fn(String) + Send + Sync>) = if cfg!(windows) {
            (Vec::new(), Box::new(|_| {}))
        } else {
            (
                vec![("BROWSER".to_string(), "/usr/bin/true".to_string())],
                open_url,
            )
        };
        let mut channel = self.control_channel(dir, &[], env).await?;
        let mut outcome = tokio::time::timeout(
            SIGN_IN_TIMEOUT,
            self.run_sign_in(&mut channel, open_url.as_ref()),
        )
        .await
        .unwrap_or_else(|_| {
            Err(AdapterError::Protocol(
                "workbuddy sign-in timed out".to_string(),
            ))
        });
        if outcome.is_ok() {
            let deadline = tokio::time::Instant::now() + AUTH_FILE_WAIT;
            while !self.auth.signed_in() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if !self.auth.signed_in() {
                outcome = Err(AdapterError::Protocol(
                    "workbuddy finished signing in but stored no sign-in".to_string(),
                ));
            }
        }
        channel.close().await;
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_entries_map_to_efforts_and_images() {
        let m = parse_model(&json!({"id":"m1","name":"M 1","supportsImages":true,
            "supportsReasoning":true,"reasoning":{"effort":"medium"}}))
        .unwrap();
        assert_eq!(m.label, "M 1");
        assert_eq!(m.efforts, ["low", "medium", "high"]);
        assert_eq!(m.default_effort.as_deref(), Some("medium"));
        assert_eq!(m.images, Some(true));
        let plain = parse_model(&json!({"id":"auto"})).unwrap();
        assert!(plain.efforts.is_empty() && plain.default_effort.is_none());
        assert_eq!(plain.label, "auto");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn locates_the_cli_from_any_path_inside_the_app() {
        let root = std::env::temp_dir()
            .join(make_id("wbapp"))
            .join("WorkBuddy.app");
        let program = root.join("Contents/MacOS/Electron");
        let script = root.join("Contents/Resources/app.asar.unpacked/cli/bin/codebuddy");
        for f in [&program, &script] {
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
            std::fs::write(f, "x").unwrap();
        }
        std::fs::write(
            root.join("Contents/Resources/app.asar.unpacked/cli/package.json"),
            r#"{"version":"2.185.0"}"#,
        )
        .unwrap();
        for manual in [&root, &program, &script] {
            let cli = WorkBuddyCli::from_manual(manual).unwrap();
            assert_eq!((&cli.program, &cli.script), (&program, &script));
            assert_eq!(cli.version().as_deref(), Some("2.185.0"));
        }
        assert!(WorkBuddyCli::from_manual(Path::new("/usr/bin/true")).is_none());
        let _ = std::fs::remove_dir_all(root.parent().unwrap());
    }

    /// The installed app's CLI with an empty configuration and no sign-in:
    /// `cargo test -p hub-adapters --lib installed_cli -- --ignored`.
    #[tokio::test]
    #[ignore = "starts the installed WorkBuddy CLI"]
    async fn installed_cli_opens_a_session_and_reports_the_missing_sign_in() {
        use crate::{AdapterEvent, ConfigPatch, SendMode, UserInput};
        let dir = std::env::temp_dir().join(make_id("wblive"));
        std::fs::create_dir_all(dir.join("cwd")).unwrap();
        let auth = dir.join("auth.info");
        std::fs::write(&auth, "{}").unwrap();
        let mut adapter = WorkBuddyAdapter::new(crate::new_shared_manual_paths(), auth);
        adapter.config_dir = Some(dir.join("config"));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let spec = OpenSpec {
            cwd: dir.join("cwd"),
            native_id: None,
            fork: false,
            title: None,
            config: ConfigPatch {
                mode: Some("ask".into()),
                effort: Some("low".into()),
                ..ConfigPatch::default()
            },
        };
        let mut session = adapter.open(spec, tx).await.unwrap();
        assert!(!adapter.models(&dir).await.unwrap().is_empty());
        for patch in [
            ConfigPatch {
                mode: Some("plan".into()),
                ..ConfigPatch::default()
            },
            ConfigPatch {
                model: Some("auto".into()),
                effort: Some("high".into()),
                ..ConfigPatch::default()
            },
        ] {
            session.set_config(patch).await.unwrap();
        }
        let input = UserInput {
            text: "hi".into(),
            ..UserInput::default()
        };
        session.send(input, SendMode::New).await.unwrap();
        let mut signed_out = false;
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(30), rx.recv());
            match ev.await.unwrap().unwrap() {
                AdapterEvent::Notice { data: Some(d), .. } => {
                    signed_out |= d["code"] == "HARNESS_NOT_LOGGED_IN";
                }
                AdapterEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        assert!(signed_out && !adapter.auth.signed_in());
        let id = session.native_id().to_string();
        session.close().await.unwrap();
        let history = adapter.read_history(&id, PageReq::default()).await.unwrap();
        assert!(!history.items.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
