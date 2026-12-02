use crate::agy::{
    AcpSessionRoute, extract_acp_config_defaults, handle_acp_permission_request,
    handle_acp_session_update, parse_acp_config_options_models, parse_acp_prompt_usage,
};
use crate::classify::classify_tool;
use crate::common::{
    IncomingJsonRpc, IncrementalJsonlCursor, JsonRpcClient, ProcessSpawner, RealProcessSpawner,
    RecentlyClosedTracker, SPECTATE_FALLBACK_POLL, SpawnRequest, VERSION_PROBE_TIMEOUT,
    classify_harness_error, encode_dash_cwd_dir, encode_dsh_project_key, file_mtime_ms,
    file_signature_changed, global_downgrade_cache, locate_binary, make_id, now_ms,
    probe_binary_version, read_jsonl_or_zstd, read_jsonl_or_zstd_head, run_cli_oneshot, stable_id,
    watch_path_changes,
};
use crate::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, BgSnapshot,
    ConfigPatch, EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef,
    ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq,
    ProbeResult, QuestionAnswers, QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode,
    SpectateHandle, TurnRef, UserInput,
};
use async_trait::async_trait;
use base64::Engine as _;
use hub_proto::{
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgState, Capabilities, ChangeOp,
    ComputerCap, EnvCapabilities, EnvState, HarnessId, HarnessState, ImageCap, Item, ItemPayload,
    ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState,
    Quota, QuotaState, ReadCap, RewindCap, SessionConfig, StreamingCap, SubagentState, TodoEntry,
    TodoItemState, ToolOutput, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, oneshot};

const DSH_SESSION_LOG_CANDIDATES: &[&str] = &[
    "session.jsonl.zstd",
    "session.jsonl.zst",
    "session.jsonl",
    "session.v4.jsonl.zstd",
    "session.v4.jsonl.zst",
    "session.v4.jsonl",
];

pub fn default_dsh_modes() -> Vec<ModeInfo> {
    vec![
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
    ]
}

pub fn dsh_capabilities(modes: Vec<ModeInfo>) -> Capabilities {
    let mut reasons = BTreeMap::new();
    reasons.insert(
        "modeSwitch".to_string(),
        "cap.dsh.preset_at_spawn".to_string(),
    );
    reasons.insert("steer".to_string(), "cap.acp.no_steer".to_string());
    reasons.insert(
        "quotaWindows".to_string(),
        "cap.dsh.no_quota_api".to_string(),
    );

    Capabilities {
        streaming: StreamingCap::Coarse,
        approvals: ApprovalCap::Bool(true),
        questions: ApprovalCap::Bool(false),
        modes,
        mode_switch: false,
        fast: false,
        steer: false,
        interrupt: true,
        fork: false,
        compact: false,
        rename: false,
        native_queue: NativeQueueCap::Bool(false),
        subagents: ReadCap::Read,
        computer: ComputerCap::Bool(false),
        plan: true,
        todo: true,
        background: ReadCap::Read,
        env: EnvCapabilities {
            skills: false,
            plugins: false,
            mcp: false,
            commands: false,
        },
        rewind_conversation: RewindCap::Bool(false),
        quota_windows: false,
        usage: UsageCap::Context,
        spectate: true,
        images: ImageCap::Route,
        files: true,
        reasons,
    }
}

fn classify_dsh_preset_fields(
    preset_id: &str,
    sandbox: Option<&str>,
    approval: Option<&str>,
) -> (NormMode, u8, &'static str) {
    match (sandbox, approval) {
        (Some("danger-full-access"), _) | (_, Some("never")) => (NormMode::Full, 3, "mode.full"),
        (Some("read-only"), _) => (NormMode::Ask, 1, "mode.read_only"),
        (Some("workspace-write"), Some("ask" | "on-request")) => {
            (NormMode::AutoEdit, 2, "mode.auto_edit")
        }
        (Some(_), _) | (_, Some(_)) => (NormMode::Other, 2, "mode.other"),
        (None, None) => match preset_id {
            "read-only" => (NormMode::Ask, 1, "mode.read_only"),
            "workspace-write" => (NormMode::AutoEdit, 2, "mode.auto_edit"),
            "danger-full-access" => (NormMode::Full, 3, "mode.full"),
            _ => (NormMode::Other, 2, "mode.other"),
        },
    }
}

fn map_dsh_preset(mode: &str, known_modes: &[ModeInfo]) -> (String, NormMode) {
    if let Some(found) = known_modes.iter().find(|m| m.id == mode) {
        return (found.id.clone(), found.norm);
    }
    match mode {
        "read-only" | "read_only" | "ask" | "plan" => ("read-only".to_string(), NormMode::Ask),
        "danger-full-access" | "full" => ("danger-full-access".to_string(), NormMode::Full),
        "workspace-write" | "auto_edit" | "auto-edit" => {
            ("workspace-write".to_string(), NormMode::AutoEdit)
        }
        other if !other.trim().is_empty() && other != "native" => {
            (other.to_string(), NormMode::Other)
        }
        _ => ("workspace-write".to_string(), NormMode::AutoEdit),
    }
}

/// Encodes a model selector for DSH ACP `session/set_config_option` (`P1-13`):
/// DSH expects opaque `JSON.stringify([provider, model])` when provider + model are present.
pub fn encode_dsh_model_value(model: &str) -> String {
    let trimmed = model.trim();
    if trimmed.starts_with('[')
        && let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed)
        && arr.len() == 2
        && arr.iter().all(|v| v.is_string())
    {
        return trimmed.to_string();
    }
    if let Some((provider, model_id)) = trimmed.split_once('/')
        && !provider.is_empty()
        && !model_id.is_empty()
    {
        return serde_json::to_string(&[provider, model_id])
            .unwrap_or_else(|_| trimmed.to_string());
    }
    trimmed.to_string()
}

/// Passively parses `dsh --profile acp --dump-config` YAML output to discover permission presets
/// and their `sandbox` / `approval` fields (`P1-13`, `04-adapters.md §6.2`).
pub fn parse_dsh_presets_from_dump(yaml_text: &str) -> Vec<ModeInfo> {
    let mut modes: Vec<ModeInfo> = Vec::new();
    let mut in_presets = false;
    let mut preset_indent: Option<usize> = None;
    let mut current_key: Option<(String, Option<String>, Option<String>)> = None;

    let flush_current = |cur: &mut Option<(String, Option<String>, Option<String>)>,
                         out: &mut Vec<ModeInfo>| {
        if let Some((key, sandbox, approval)) = cur.take()
            && !out.iter().any(|m| m.id == key)
        {
            let (norm, rank, label_key) =
                classify_dsh_preset_fields(&key, sandbox.as_deref(), approval.as_deref());
            out.push(ModeInfo {
                id: key,
                norm,
                rank,
                label_key: label_key.to_string(),
            });
        }
    };

    for line in yaml_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if trimmed == "presets:" {
            flush_current(&mut current_key, &mut modes);
            in_presets = true;
            preset_indent = Some(indent);
            continue;
        }
        if in_presets {
            let base = preset_indent.unwrap_or(0);
            if indent <= base {
                flush_current(&mut current_key, &mut modes);
                in_presets = false;
                continue;
            }
            if indent == base + 2
                && let Some(key) = trimmed.strip_suffix(':')
            {
                flush_current(&mut current_key, &mut modes);
                let key = key.trim().trim_matches(['"', '\'']).to_string();
                if !key.is_empty() {
                    current_key = Some((key, None, None));
                }
            } else if indent > base + 2
                && let Some((_, ref mut sandbox, ref mut approval)) = current_key
                && let Some((field, val)) = trimmed.split_once(':')
            {
                let f = field.trim();
                let v = val.trim().trim_matches(['"', '\'']).to_string();
                if f == "sandbox" && !v.is_empty() {
                    *sandbox = Some(v);
                } else if f == "approval" && !v.is_empty() {
                    *approval = Some(v);
                }
            }
        }
    }
    flush_current(&mut current_key, &mut modes);

    if modes.is_empty() {
        default_dsh_modes()
    } else {
        modes
    }
}

async fn run_dsh_dump_config(exe: &Path, flag: &str, env: &LoginEnv) -> Option<String> {
    let mut cmd = Command::new(exe);
    cmd.args(["--profile", "acp", flag])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    let out = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn probe_dsh_presets(exe: &Path, env: &LoginEnv) -> Vec<ModeInfo> {
    if let Some(text) = run_dsh_dump_config(exe, "--dump-config", env).await {
        return parse_dsh_presets_from_dump(&text);
    }
    if let Some(text) = run_dsh_dump_config(exe, "--dump-default-config", env).await {
        return parse_dsh_presets_from_dump(&text);
    }
    default_dsh_modes()
}

struct DshDaemon {
    rpc: Arc<JsonRpcClient>,
    routes: Arc<Mutex<HashMap<String, Arc<AcpSessionRoute>>>>,
}

impl DshDaemon {
    fn find_route(&self, params: &Value) -> Option<Arc<AcpSessionRoute>> {
        let sid = params.get("sessionId").and_then(Value::as_str);
        let guard = self.routes.lock().unwrap();
        if let Some(id) = sid
            && let Some(r) = guard.get(id)
        {
            return Some(Arc::clone(r));
        }
        if guard.len() == 1 {
            return guard.values().next().cloned();
        }
        None
    }
}

/// DeepSeek Harness (`dsh`) adapter — Scheme A ACP (`dsh --profile acp`, 04-adapters.md section 6).
/// Pools one ACP process per permission preset (`DSH_PERMISSION_MODE`); never modifies user config.
pub struct DshAdapter {
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    sessions_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    probed_modes: Mutex<Vec<ModeInfo>>,
    daemons: Arc<AsyncMutex<HashMap<String, Arc<DshDaemon>>>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
}

impl DshAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self::with_shared_manual_paths(crate::shared_manual_path_single(
            HarnessId::Dsh,
            manual_path,
        ))
    }

    pub fn with_shared_manual_paths(manual_paths: crate::SharedManualPaths) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            sessions_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            probed_modes: Mutex::new(default_dsh_modes()),
            daemons: Arc::new(AsyncMutex::new(HashMap::new())),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        sessions_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_paths: crate::new_shared_manual_paths(),
            spawner,
            fake_exe: Some(fake_exe),
            sessions_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            probed_modes: Mutex::new(default_dsh_modes()),
            daemons: Arc::new(AsyncMutex::new(HashMap::new())),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    fn sessions_root(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.sessions_dir_override {
            return Some(custom.clone());
        }
        if let Ok(dsh_home) = std::env::var("DSH_HOME")
            && !dsh_home.trim().is_empty()
        {
            return Some(PathBuf::from(dsh_home).join("sessions"));
        }
        dirs::home_dir().map(|h| h.join(".dsh").join("sessions"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Dsh)
            .map(|p| p.to_string_lossy().into_owned());
        locate_binary("dsh", manual.as_deref(), env)
    }

    async fn ensure_preset_daemon(
        &self,
        preset: &str,
        cwd: &Path,
    ) -> AdapterResult<Arc<DshDaemon>> {
        let mut pool = self.daemons.lock().await;
        if let Some(existing) = pool.get(preset) {
            return Ok(Arc::clone(existing));
        }

        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let io = self
            .spawner
            .spawn(SpawnRequest {
                program: exe,
                args: vec!["--profile".to_string(), "acp".to_string()],
                cwd: cwd.to_path_buf(),
                env,
                extra_env: vec![("DSH_PERMISSION_MODE".to_string(), preset.to_string())],
            })
            .await?;

        let (rpc, mut incoming_rx) = JsonRpcClient::start(io);
        let daemon = Arc::new(DshDaemon {
            rpc: Arc::clone(&rpc),
            routes: Arc::new(Mutex::new(HashMap::new())),
        });

        let daemon_loop = Arc::clone(&daemon);
        let daemons_map = Arc::clone(&self.daemons);
        let preset_key = preset.to_string();
        tokio::spawn(async move {
            while let Some(msg) = incoming_rx.recv().await {
                match msg {
                    IncomingJsonRpc::Notification { method, params } => {
                        if method == "session/update"
                            && let Some(route) = daemon_loop.find_route(&params)
                        {
                            handle_acp_session_update(&route, &params);
                        }
                    }
                    IncomingJsonRpc::ServerRequest { id, method, params } => {
                        if method == "session/request_permission"
                            && let Some(route) = daemon_loop.find_route(&params)
                        {
                            handle_acp_permission_request(&route, id, &params);
                        }
                    }
                    IncomingJsonRpc::Exited { stderr_tail } => {
                        if !stderr_tail.trim().is_empty() {
                            let code_str = match classify_harness_error(&stderr_tail) {
                                AdapterError::NotLoggedIn => "HARNESS_NOT_LOGGED_IN",
                                _ => "HARNESS_CRASHED",
                            };
                            let routes: Vec<_> = daemon_loop
                                .routes
                                .lock()
                                .unwrap()
                                .values()
                                .cloned()
                                .collect();
                            for r in routes {
                                let _ = r.sink.send(AdapterEvent::Notice {
                                    turn_id: r.active_turn_id(),
                                    level: NoticeLevel::Error,
                                    code: NoticeCode::HarnessError,
                                    data: Some(json!({ "code": code_str, "stderr": stderr_tail })),
                                });
                            }
                        }
                        let mut guard = daemons_map.lock().await;
                        if guard
                            .get(&preset_key)
                            .is_some_and(|d| Arc::ptr_eq(d, &daemon_loop))
                        {
                            guard.remove(&preset_key);
                        }
                        break;
                    }
                }
            }
        });

        rpc.request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": { "readTextFile": false, "writeTextFile": false },
                    "terminal": false
                },
                "clientInfo": {
                    "name": "rd-agent-hub",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        )
        .await?;

        pool.insert(preset.to_string(), Arc::clone(&daemon));
        Ok(daemon)
    }

    fn discover_session_files(&self, cwd_filter: Option<&Path>) -> Vec<(String, PathBuf)> {
        let Some(root) = self.sessions_root() else {
            return Vec::new();
        };
        discover_dsh_session_files_in(&root, cwd_filter)
    }

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        self.discover_session_files(None)
            .into_iter()
            .find(|(id, _)| id == native_id)
            .map(|(_, p)| p)
    }
}

fn discover_dsh_session_files_in(root: &Path, cwd_filter: Option<&Path>) -> Vec<(String, PathBuf)> {
    let mut results = Vec::new();
    let cwd_dirs: Vec<PathBuf> = if let Some(cwd) = cwd_filter {
        let primary = root.join(encode_dsh_project_key(cwd));
        let legacy = root.join(encode_dash_cwd_dir(cwd));
        if primary == legacy {
            vec![primary]
        } else {
            vec![primary, legacy]
        }
    } else {
        std::fs::read_dir(root)
            .ok()
            .map(|rd| {
                rd.flatten()
                    .map(|e| e.path())
                    .filter(|p| p.is_dir())
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut seen_sids = HashSet::new();
    for cwd_dir in cwd_dirs {
        let Ok(sess_dirs) = std::fs::read_dir(&cwd_dir) else {
            continue;
        };
        for entry in sess_dirs.flatten() {
            let p = entry.path();
            if p.is_dir()
                && let Some(sid) = p.file_name().and_then(|s| s.to_str())
            {
                if !seen_sids.insert(sid.to_string()) {
                    continue;
                }
                for candidate in DSH_SESSION_LOG_CANDIDATES {
                    let f = p.join(candidate);
                    if f.is_file() {
                        results.push((sid.to_string(), f));
                        break;
                    }
                }
            }
        }
    }
    results
}

#[async_trait]
impl HarnessAdapter for DshAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Dsh
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        if let Some(ref fake) = self.fake_exe {
            return ProbeResult {
                id: HarnessId::Dsh,
                installed: true,
                executable: Some(fake.clone()),
                version: Some("0.1.2-rc.1".to_string()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: dsh_capabilities(default_dsh_modes()),
                models: Vec::new(),
            };
        }

        let Some(exe) = self.resolve_exe(env) else {
            return ProbeResult {
                id: HarnessId::Dsh,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps: dsh_capabilities(default_dsh_modes()),
                models: Vec::new(),
            };
        };

        let version = probe_binary_version(&exe, env).await;
        let modes = probe_dsh_presets(&exe, env).await;
        *self.probed_modes.lock().unwrap() = modes.clone();
        let mut caps = dsh_capabilities(modes);
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Dsh, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Dsh, v, &mut caps);
        }
        ProbeResult {
            id: HarnessId::Dsh,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps,
            models: self.cached_models.lock().unwrap().clone(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        if q.archived {
            return Ok(Page {
                items: Vec::new(),
                next: None,
            });
        }
        let sessions_root = self.sessions_root();
        let want_cwd = q.cwd.clone();
        let limit = if q.limit == 0 { 500 } else { q.limit.min(2000) };
        let metas = tokio::task::spawn_blocking(move || {
            let Some(root) = sessions_root else {
                return Vec::new();
            };
            let mut files: Vec<(i64, String, PathBuf)> =
                discover_dsh_session_files_in(&root, want_cwd.as_deref())
                    .into_iter()
                    .map(|(sid, f)| (file_mtime_ms(&f), sid, f))
                    .collect();
            files.sort_by_key(|(ts, _, _)| std::cmp::Reverse(*ts));

            let max_scan = limit.saturating_mul(2).clamp(200, 3000);
            let mut metas = Vec::new();
            for (_, sid, path) in files.into_iter().take(max_scan) {
                if let Some(meta) = parse_dsh_session_meta(&sid, &path) {
                    metas.push(meta);
                    if metas.len() >= limit {
                        break;
                    }
                }
            }
            metas.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
            metas
        })
        .await
        .unwrap_or_default();
        Ok(Page {
            items: metas,
            next: None,
        })
    }

    async fn read_history(&self, native_id: &str, page: PageReq) -> AdapterResult<HistoryPage> {
        let path = self
            .find_session_file(native_id)
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let mut items = parse_dsh_history_items(&path, native_id)?;
        if let Some(before) = page.before {
            items.retain(|it| it.seq < before);
        }
        let limit = if page.limit == 0 { 200 } else { page.limit };
        let more = items.len() > limit;
        if more {
            let start = items.len() - limit;
            items = items.split_off(start);
        }
        Ok(HistoryPage { items, more })
    }

    async fn read_config(&self, native_id: &str) -> Option<SessionConfig> {
        let path = self.find_session_file(native_id)?;
        let known_modes = self.probed_modes.lock().unwrap().clone();
        tokio::task::spawn_blocking(move || dsh_session_config(&path, &known_modes))
            .await
            .ok()
            .flatten()
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        if spec.fork {
            return Err(AdapterError::Unsupported("fork".to_string()));
        }
        if let Some(ref sid) = spec.native_id
            && let Some(path) = self.find_session_file(sid)
            && self.recently_closed.is_externally_modified(sid, &path)
            && !self.active_sessions.lock().unwrap().contains(sid)
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }

        let known_modes = self.probed_modes.lock().unwrap().clone();
        let (preset, norm) = map_dsh_preset(
            spec.config.mode.as_deref().unwrap_or("workspace-write"),
            &known_modes,
        );
        let daemon = self.ensure_preset_daemon(&preset, &spec.cwd).await?;

        let res = if let Some(ref sid) = spec.native_id {
            daemon
                .rpc
                .request(
                    "session/resume",
                    json!({
                        "sessionId": sid,
                        "cwd": spec.cwd.to_string_lossy(),
                        "mcpServers": [],
                    }),
                )
                .await?
        } else {
            daemon
                .rpc
                .request(
                    "session/new",
                    json!({
                        "cwd": spec.cwd.to_string_lossy(),
                        "mcpServers": [],
                    }),
                )
                .await?
        };

        let mut default_model = None;
        let mut default_effort = None;
        if let Some(opts) = res.get("configOptions").and_then(Value::as_array) {
            let parsed = parse_acp_config_options_models(opts);
            if !parsed.is_empty() {
                *self.cached_models.lock().unwrap() = parsed;
            }
            let (m, e, _) = extract_acp_config_defaults(opts);
            default_model = m;
            default_effort = e;
        }

        let session_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .or(spec.native_id.as_deref())
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("dsh session/new missing sessionId".into()))?;

        let mut initial_config = SessionConfig {
            model: spec.config.model.clone().or(default_model),
            effort: spec.config.effort.clone().or(default_effort),
            mode: preset.clone(),
            norm,
            fast: None,
        };
        let route = Arc::new(
            AcpSessionRoute::new(sink, initial_config.clone()).with_shared_caches(
                Arc::clone(&self.cached_models),
                Arc::clone(&self.last_env_snapshot),
            ),
        );
        daemon
            .routes
            .lock()
            .unwrap()
            .insert(session_id.clone(), Arc::clone(&route));

        if let Some(ref model) = spec.config.model {
            let encoded = encode_dsh_model_value(model);
            if let Ok(v) = daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "model", "value": encoded }),
                )
                .await
                && let Some(opts) = v.get("configOptions").and_then(Value::as_array)
            {
                let (cm, _, _) = extract_acp_config_defaults(opts);
                if let Some(m) = cm {
                    initial_config.model = Some(m);
                }
            }
        }
        if let Some(ref effort) = spec.config.effort
            && let Ok(v) = daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "reasoning_effort", "value": effort }),
                )
                .await
            && let Some(opts) = v.get("configOptions").and_then(Value::as_array)
        {
            let (_, ce, _) = extract_acp_config_defaults(opts);
            if let Some(e) = ce {
                initial_config.effort = Some(e);
            }
        }
        *route.current_config.lock().unwrap() = initial_config.clone();

        self.active_sessions
            .lock()
            .unwrap()
            .insert(session_id.clone());

        Ok(Box::new(DshSession {
            native_id: session_id,
            daemon,
            route,
            active_sessions: Arc::clone(&self.active_sessions),
            recently_closed: Arc::clone(&self.recently_closed),
            config: initial_config,
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let mut out = Vec::new();
        for (sid, path) in self.discover_session_files(None) {
            if !active_set.contains(&sid)
                && self.recently_closed.is_externally_modified(&sid, &path)
            {
                out.push(ExternalActivity {
                    native_id: sid,
                    pid: None,
                    busy: true,
                });
            }
        }
        Ok(out)
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .find_session_file(native_id)
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let owned_id = native_id.to_string();
        let is_compressed = path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"));
        let (tx, mut rx) = oneshot::channel();
        tokio::spawn(async move {
            let (_watcher, mut fs_rx) = watch_path_changes(&path);
            let mut seen = HashSet::new();
            let mut sig = None;
            let mut cursor = IncrementalJsonlCursor::new(path.clone());
            let mut all_entries: Vec<Value> = Vec::new();

            loop {
                let updated = if is_compressed {
                    if file_signature_changed(&path, &mut sig) {
                        if let Ok(items) = parse_dsh_history_items(&path, &owned_id) {
                            for item in items {
                                if seen.insert(item.id.clone()) {
                                    let _ = sink.send(AdapterEvent::ItemCompleted { item });
                                }
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    match cursor.poll_new_values() {
                        Ok((new_vals, was_reset)) => {
                            if was_reset {
                                all_entries.clear();
                                seen.clear();
                            }
                            if !new_vals.is_empty() || was_reset {
                                all_entries.extend(new_vals);
                                let items = parse_dsh_entries_to_items(&all_entries, &owned_id);
                                for item in items {
                                    if seen.insert(item.id.clone()) {
                                        let _ = sink.send(AdapterEvent::ItemCompleted { item });
                                    }
                                }
                                true
                            } else {
                                false
                            }
                        }
                        Err(_) => false,
                    }
                };
                let _ = updated;

                tokio::select! {
                    _ = &mut rx => break,
                    maybe_ev = fs_rx.recv() => {
                        if maybe_ev.is_none() {
                            tokio::time::sleep(SPECTATE_FALLBACK_POLL).await;
                        }
                    }
                    _ = tokio::time::sleep(SPECTATE_FALLBACK_POLL) => {}
                }
            }
        });
        Ok(SpectateHandle::new(tx))
    }

    async fn models(&self, cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let cached = self.cached_models.lock().unwrap().clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        // Discover real models & reasoning_effort options from a zero-quota ACP `session/new` probe.
        let daemon = self.ensure_preset_daemon("workspace-write", cwd).await?;
        let res = daemon
            .rpc
            .request(
                "session/new",
                json!({
                    "cwd": cwd.to_string_lossy(),
                    "mcpServers": [],
                }),
            )
            .await?;
        if let Some(sid) = res.get("sessionId").and_then(Value::as_str) {
            let _ = daemon
                .rpc
                .request("session/close", json!({ "sessionId": sid }))
                .await;
        }
        if let Some(opts) = res.get("configOptions").and_then(Value::as_array) {
            let parsed = parse_acp_config_options_models(opts);
            if !parsed.is_empty() {
                *self.cached_models.lock().unwrap() = parsed.clone();
                return Ok(parsed);
            }
        }
        Ok(Vec::new())
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Dsh,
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
        Ok(EnvSnapshot {
            env: EnvState::default(),
        })
    }

    async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("archive".to_string()))
    }

    async fn oneshot(&self, req: OneShotReq) -> AdapterResult<String> {
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let args = vec!["--profile".to_string(), "headless".to_string(), req.prompt];
        let stdout = run_cli_oneshot(
            &exe,
            &args,
            &req.cwd,
            &env,
            &[("DSH_PERMISSION_MODE", "read-only")],
            req.timeout_secs,
        )
        .await?;
        let trimmed = stdout.trim().to_string();
        if trimmed.is_empty() {
            return Err(AdapterError::Protocol(
                "dsh oneshot returned empty output".into(),
            ));
        }
        Ok(trimmed)
    }
}

struct DshSession {
    native_id: String,
    daemon: Arc<DshDaemon>,
    route: Arc<AcpSessionRoute>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    config: SessionConfig,
}

#[async_trait]
impl LiveSession for DshSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        if mode != SendMode::New {
            return Err(AdapterError::Unsupported("steer".to_string()));
        }

        let turn_id = make_id("turn");
        let idx = self.route.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
        *self.route.current_turn.lock().unwrap() = Some(turn_id.clone());
        let ts = now_ms();

        let _ = self.route.sink.send(AdapterEvent::TurnStarted {
            turn_id: turn_id.clone(),
            index: idx,
            started_at: ts,
        });

        let user_item = Item {
            id: make_id("it"),
            turn: turn_id.clone(),
            seq: self.route.next_seq(),
            ts,
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::User {
                text: input.text.clone(),
                attachments: input
                    .attachment_paths
                    .iter()
                    .map(|(b, _)| b.clone())
                    .collect(),
                refs: input.refs.clone(),
                via: UserVia::Device,
                device: None,
            },
        };
        let _ = self.route.sink.send(AdapterEvent::ItemStarted {
            item: user_item.clone(),
        });
        let _ = self
            .route
            .sink
            .send(AdapterEvent::ItemCompleted { item: user_item });

        let mut prompt_blocks = vec![json!({ "type": "text", "text": input.text })];
        // DSH ACP expects base64 `image` content blocks for images (P1-13)
        for (blob, path) in &input.attachment_paths {
            if blob.mime.starts_with("image/")
                && let Ok(bytes) = std::fs::read(path)
            {
                let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                prompt_blocks.push(json!({
                    "type": "image",
                    "data": b64,
                    "mimeType": blob.mime,
                }));
            } else {
                prompt_blocks.push(json!({
                    "type": "resource_link",
                    "uri": format!("file://{}", path.to_string_lossy()),
                    "mimeType": blob.mime,
                    "name": blob.name.clone().unwrap_or_else(|| blob.id.clone()),
                }));
            }
        }

        let rpc = Arc::clone(&self.daemon.rpc);
        let route = Arc::clone(&self.route);
        let sid = self.native_id.clone();
        let tid = turn_id.clone();
        tokio::spawn(async move {
            // Long-running turns & approval waits must NEVER time out after 30s (P1-12)
            let res = rpc
                .request_with_timeout(
                    "session/prompt",
                    json!({
                        "sessionId": sid,
                        "prompt": prompt_blocks,
                    }),
                    None,
                )
                .await;
            route.flush_streams();
            let status = match res {
                Ok(v) => {
                    if let Some(usage) = parse_acp_prompt_usage(&v) {
                        let _ = route.sink.send(AdapterEvent::UsageUpdated { usage });
                    }
                    match v.get("stopReason").and_then(Value::as_str) {
                        Some("cancelled") => TurnStatus::Interrupted,
                        Some("error") => TurnStatus::Failed,
                        _ => TurnStatus::Completed,
                    }
                }
                Err(_) => TurnStatus::Failed,
            };
            let _ = route.sink.send(AdapterEvent::TurnCompleted {
                turn_id: tid,
                status,
                ended_at: now_ms(),
            });
        });

        Ok(TurnRef { turn_id })
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(Vec::new())
    }

    async fn remove_native_queued(&mut self, _id: &str) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("nativeQueue".to_string()))
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        self.daemon
            .rpc
            .notify("session/cancel", json!({ "sessionId": self.native_id }))
            .await
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let pending = self
            .route
            .pending_permissions
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let response = if let Some((_, opt_id)) = pending
            .option_map
            .iter()
            .find(|(opt, _)| *opt == d.decision)
        {
            json!({
                "outcome": {
                    "outcome": "selected",
                    "optionId": opt_id,
                }
            })
        } else {
            json!({ "outcome": { "outcome": "cancelled" } })
        };

        self.daemon.rpc.respond_ok(pending.rpc_id, response).await?;

        let state = match d.decision {
            ApprovalOption::Allow => ApprovalState::Allowed,
            ApprovalOption::AllowTurn => ApprovalState::AllowedTurn,
            ApprovalOption::Deny => ApprovalState::Denied,
        };
        let _ = self.route.sink.send(AdapterEvent::ApprovalResolved {
            item_id: pending.item_id,
            approval_id: id.to_string(),
            state,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn answer_question(&mut self, _id: &str, _a: QuestionAnswers) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("questions".to_string()))
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if patch.mode.is_some() {
            return Err(AdapterError::Unsupported("modeSwitch".to_string()));
        }
        if let Some(model) = patch.model {
            let encoded = encode_dsh_model_value(&model);
            let resp = self
                .daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "model", "value": encoded }),
                )
                .await?;
            self.config.model = Some(encoded);
            if let Some(opts) = resp.get("configOptions").and_then(Value::as_array) {
                let (cm, _, _) = extract_acp_config_defaults(opts);
                if let Some(m) = cm {
                    self.config.model = Some(m);
                }
            }
        }
        if let Some(effort) = patch.effort {
            let resp = self
                .daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "reasoning_effort", "value": effort }),
                )
                .await?;
            self.config.effort = Some(effort);
            if let Some(opts) = resp.get("configOptions").and_then(Value::as_array) {
                let (_, ce, _) = extract_acp_config_defaults(opts);
                if let Some(e) = ce {
                    self.config.effort = Some(e);
                }
            }
        }
        *self.route.current_config.lock().unwrap() = self.config.clone();
        let _ = self.route.sink.send(AdapterEvent::ConfigChanged {
            config: self.config.clone(),
        });
        Ok(AppliedConfig {
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("compact".to_string()))
    }

    async fn rename(&mut self, _title: &str) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("rename".to_string()))
    }

    async fn agent_items(&mut self, _agent_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn fork(&mut self, _at: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
        Err(AdapterError::Unsupported("fork".to_string()))
    }

    async fn rewind_conversation(
        &mut self,
        _before_turn: &TurnRef,
    ) -> AdapterResult<RewindOutcome> {
        Ok(RewindOutcome::Unsupported)
    }

    async fn background(&mut self) -> AdapterResult<BgSnapshot> {
        Ok(BgSnapshot {
            bg: BgState::default(),
        })
    }

    async fn stop_background(&mut self, _task_id: &str) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("background".to_string()))
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.recently_closed.record(&self.native_id);
        let _ = self
            .daemon
            .rpc
            .request("session/close", json!({ "sessionId": self.native_id }))
            .await;
        self.daemon.routes.lock().unwrap().remove(&self.native_id);
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        Ok(())
    }
}

fn dsh_event_ts(v: &Value) -> i64 {
    v.get("time")
        .or_else(|| v.get("ts"))
        .or_else(|| v.get("createdAt"))
        .and_then(Value::as_i64)
        .unwrap_or_else(now_ms)
}

fn dsh_event_data(v: &Value) -> &Value {
    v.get("data").filter(|d| d.is_object()).unwrap_or(v)
}

fn dsh_extract_model_value(val: &Value) -> Option<String> {
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return None;
        }
        if trimmed.starts_with('[')
            && trimmed.ends_with(']')
            && let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed)
            && let Some(m) = arr.get(1).and_then(Value::as_str)
            && !m.trim().is_empty()
        {
            return Some(m.trim().to_string());
        }
        return Some(trimmed.to_string());
    }
    if let Some(arr) = val.as_array()
        && let Some(m) = arr.get(1).and_then(Value::as_str)
        && !m.trim().is_empty()
    {
        return Some(m.trim().to_string());
    }
    None
}

fn dsh_extract_config_from_entry(
    v: &Value,
    known_modes: &[ModeInfo],
    model: &mut Option<String>,
    effort: &mut Option<String>,
    mode: &mut String,
    norm: &mut NormMode,
) {
    let data = dsh_event_data(v);
    let kind = v
        .get("type")
        .or_else(|| v.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("");
    match kind {
        "permission/preset" => {
            if let Some(preset) = data
                .get("preset")
                .or_else(|| data.get("name"))
                .and_then(Value::as_str)
            {
                let (m, n) = map_dsh_preset(preset, known_modes);
                *mode = m;
                *norm = n;
            }
        }
        "request/header" => {
            if let Some(cfg) = data.pointer("/header/config") {
                if let Some(m) = cfg.get("model").and_then(dsh_extract_model_value) {
                    *model = Some(m);
                }
                if let Some(e) = cfg
                    .get("reasoningEffort")
                    .or_else(|| cfg.get("reasoning_effort"))
                    .or_else(|| cfg.get("thinkingLevel"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    *effort = Some(e.to_string());
                }
            }
        }
        "assistant/message" => {
            if let Some(m) = data
                .pointer("/message/source/model")
                .or_else(|| data.pointer("/source/model"))
                .and_then(dsh_extract_model_value)
            {
                *model = Some(m);
            }
        }
        _ => {}
    }
}

fn dsh_session_config(path: &Path, known_modes: &[ModeInfo]) -> Option<SessionConfig> {
    let entries = read_jsonl_or_zstd(path).ok()?;
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;
    let mut mode = "workspace-write".to_string();
    let mut norm = NormMode::AutoEdit;
    for v in &entries {
        dsh_extract_config_from_entry(
            v,
            known_modes,
            &mut model,
            &mut effort,
            &mut mode,
            &mut norm,
        );
    }
    if model.is_none() && effort.is_none() {
        return None;
    }
    Some(SessionConfig {
        model,
        effort,
        mode,
        norm,
        fast: None,
    })
}

fn parse_dsh_session_meta(native_id: &str, path: &Path) -> Option<NativeSessionMeta> {
    let entries = read_jsonl_or_zstd_head(path, 64).ok()?;
    let mut cwd = None;
    let mut title = None;
    let mut turns = 0u32;
    let mut created_at: Option<i64> = None;
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;
    let mut mode = "workspace-write".to_string();
    let mut norm = NormMode::AutoEdit;
    let default_modes = default_dsh_modes();

    for v in &entries {
        let data = dsh_event_data(v);
        dsh_extract_config_from_entry(
            v,
            &default_modes,
            &mut model,
            &mut effort,
            &mut mode,
            &mut norm,
        );
        if created_at.is_none()
            && let Some(ts) = v
                .get("createdAt")
                .or_else(|| v.get("time"))
                .and_then(Value::as_i64)
        {
            created_at = Some(ts);
        }
        if cwd.is_none()
            && let Some(c) = v
                .get("cwd")
                .or_else(|| data.get("cwd"))
                .and_then(Value::as_str)
        {
            cwd = Some(PathBuf::from(c));
        }
        let kind = v
            .get("type")
            .or_else(|| v.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if kind == "session/title"
            && let Some(t) = data
                .get("title")
                .or_else(|| v.get("title"))
                .and_then(Value::as_str)
            && !t.trim().is_empty()
        {
            title = Some(t.trim().to_string());
        }
        if kind == "user/message" && is_real_dsh_user_message(v) {
            turns += 1;
            if title.is_none() {
                title = extract_dsh_text(v)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.chars().take(60).collect());
            }
        }
    }

    let mtime_ms = file_mtime_ms(path);

    Some(NativeSessionMeta {
        native_id: native_id.to_string(),
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at: created_at.unwrap_or(mtime_ms),
        updated_at: mtime_ms,
        turn_count: turns,
        config: SessionConfig {
            model,
            effort,
            mode,
            norm,
            fast: None,
        },
        archived: false,
    })
}

fn is_real_dsh_user_message(v: &Value) -> bool {
    let data = dsh_event_data(v);
    let source = data.get("source").or_else(|| v.get("source"));
    match source.and_then(|s| s.get("kind")).and_then(Value::as_str) {
        None | Some("user") => true,
        Some(_) => false,
    }
}

fn extract_content_blocks_text(val: Option<&Value>, want_kind: &str) -> Option<String> {
    match val {
        Some(Value::String(s)) if want_kind == "text" => Some(s.clone()),
        Some(Value::Array(arr)) => {
            let parts: Vec<&str> = arr
                .iter()
                .filter_map(|b| {
                    let btype = b.get("type").and_then(Value::as_str).unwrap_or("");
                    if want_kind == "text"
                        && (btype == "text" || btype == "output_text" || btype.is_empty())
                    {
                        b.get("text").and_then(Value::as_str)
                    } else if want_kind == "reasoning"
                        && (btype == "thinking" || btype == "reasoning")
                    {
                        b.get("thinking")
                            .or_else(|| b.get("text"))
                            .and_then(Value::as_str)
                    } else {
                        None
                    }
                })
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join("\n"))
            }
        }
        _ => None,
    }
}

fn extract_dsh_text(v: &Value) -> Option<String> {
    let data = dsh_event_data(v);
    data.get("text")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| extract_content_blocks_text(data.get("content"), "text"))
        .or_else(|| {
            data.get("message")
                .and_then(|m| extract_content_blocks_text(m.get("content"), "text"))
        })
        .or_else(|| {
            v.get("text")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .or_else(|| extract_content_blocks_text(v.get("content"), "text"))
        .or_else(|| {
            v.get("payload")
                .and_then(|p| p.get("text"))
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
}

fn extract_dsh_reasoning(v: &Value) -> Option<String> {
    let data = dsh_event_data(v);
    data.get("reasoning")
        .or_else(|| data.get("thinking"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .or_else(|| extract_content_blocks_text(data.get("content"), "reasoning"))
        .or_else(|| {
            v.get("reasoning")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
}

/// Parses DSH JSONL / concatenated-frame `.jsonl.zstd` logs into unified Items (`P1-13`, `04-adapters.md §6.1`).
pub fn parse_dsh_history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let entries = read_jsonl_or_zstd(path)?;
    Ok(parse_dsh_entries_to_items(&entries, native_id))
}

pub fn parse_dsh_entries_to_items(entries: &[Value], native_id: &str) -> Vec<Item> {
    let mut tracked: Vec<(Option<u64>, Item)> = Vec::new();
    let mut tool_index_by_call_id: HashMap<String, usize> = HashMap::new();
    let mut seq = 0u64;
    let mut turn_idx = 0u32;

    for (idx, v) in entries.iter().enumerate() {
        let ts = dsh_event_ts(v);
        let ev_seq = v.get("seq").and_then(Value::as_u64);
        let data = dsh_event_data(v);

        // Handle DSH compaction surface replacement (`surfaceOp: { op: "replace", start, end }`)
        if let Some(surf) = v.get("surfaceOp")
            && surf.get("op").and_then(Value::as_str) == Some("replace")
        {
            if let (Some(start), Some(end)) = (
                surf.get("start").and_then(Value::as_u64),
                surf.get("end").and_then(Value::as_u64),
            ) {
                tracked.retain(|(src_seq, _)| match src_seq {
                    Some(s) => !(*s >= start && *s <= end),
                    None => true,
                });
                // Rebuild tool call index after compaction retention
                tool_index_by_call_id.clear();
            }
            seq += 1;
            let summary_data = data
                .get("summary")
                .or_else(|| v.get("summary"))
                .cloned()
                .or_else(|| extract_dsh_text(v).map(Value::String));
            tracked.push((
                ev_seq,
                Item {
                    id: stable_id("dsh", &format!("{native_id}:{idx}:compact")),
                    turn: format!("turn_{}", turn_idx.max(1)),
                    seq,
                    ts,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Notice {
                        level: NoticeLevel::Info,
                        code: NoticeCode::Compacted,
                        data: summary_data,
                    },
                },
            ));
            continue;
        }

        let kind = v
            .get("type")
            .or_else(|| v.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or("");

        match kind {
            "user/message" => {
                if !is_real_dsh_user_message(v) {
                    continue;
                }
                if let Some(text) = extract_dsh_text(v)
                    && !text.is_empty()
                {
                    turn_idx += 1;
                    seq += 1;
                    tracked.push((
                        ev_seq,
                        Item {
                            id: stable_id("dsh", &format!("{native_id}:{idx}:u")),
                            turn: format!("turn_{turn_idx}"),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::User {
                                text,
                                attachments: Vec::new(),
                                refs: Vec::new(),
                                via: UserVia::Desktop,
                                device: None,
                            },
                        },
                    ));
                }
            }
            "assistant/message" => {
                if let Some(reasoning) = extract_dsh_reasoning(v)
                    && !reasoning.is_empty()
                {
                    seq += 1;
                    tracked.push((
                        ev_seq,
                        Item {
                            id: stable_id("dsh", &format!("{native_id}:{idx}:r")),
                            turn: format!("turn_{}", turn_idx.max(1)),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Reasoning { text: reasoning },
                        },
                    ));
                }
                if let Some(text) = extract_dsh_text(v)
                    && !text.is_empty()
                {
                    seq += 1;
                    tracked.push((
                        ev_seq,
                        Item {
                            id: stable_id("dsh", &format!("{native_id}:{idx}:a")),
                            turn: format!("turn_{}", turn_idx.max(1)),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Assistant { text },
                        },
                    ));
                }
            }
            "tool/call" => {
                let name = data
                    .get("name")
                    .or_else(|| data.get("toolName"))
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string();
                let call_id = data
                    .get("toolCallId")
                    .or_else(|| data.get("callId"))
                    .or_else(|| data.get("id"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let class = classify_tool(&name, None);
                let target = data
                    .get("target")
                    .or_else(|| {
                        data.get("arguments")
                            .or_else(|| data.get("input"))
                            .and_then(|a| {
                                a.get("command")
                                    .or_else(|| a.get("path"))
                                    .or_else(|| a.get("file_path"))
                            })
                    })
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                seq += 1;
                let pos = tracked.len();
                tracked.push((
                    ev_seq,
                    Item {
                        id: call_id
                            .as_deref()
                            .map(|cid| stable_id("dsh", &format!("{native_id}:tc:{cid}")))
                            .unwrap_or_else(|| stable_id("dsh", &format!("{native_id}:{idx}:t"))),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Tool {
                            category: class.category,
                            name: name.clone(),
                            verb_key: class.verb_key.to_string(),
                            target: target.clone(),
                            output: data.get("output").and_then(Value::as_str).map(|s| {
                                ToolOutput {
                                    text: s.to_string(),
                                    truncated: false,
                                    blob: None,
                                }
                            }),
                            stats: None,
                            images: None,
                        },
                    },
                ));
                if let Some(cid) = call_id {
                    tool_index_by_call_id.insert(cid, pos);
                }
                if matches!(name.as_str(), "edit" | "write" | "apply_patch") && !target.is_empty() {
                    seq += 1;
                    tracked.push((
                        ev_seq,
                        Item {
                            id: stable_id("dsh", &format!("{native_id}:{idx}:chg")),
                            turn: format!("turn_{}", turn_idx.max(1)),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Change {
                                path: target,
                                op: ChangeOp::Modify,
                                added: 1,
                                removed: 0,
                            },
                        },
                    ));
                }
            }
            "tool/result" => {
                let call_id = data
                    .get("toolCallId")
                    .or_else(|| data.get("callId"))
                    .and_then(Value::as_str);
                let out_text = data
                    .get("output")
                    .or_else(|| data.get("result"))
                    .and_then(|o| {
                        o.as_str()
                            .map(ToString::to_string)
                            .or_else(|| extract_content_blocks_text(Some(o), "text"))
                    })
                    .or_else(|| extract_dsh_text(v))
                    .unwrap_or_default();
                let is_err = data
                    .get("isError")
                    .or_else(|| data.get("error"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if let Some(cid) = call_id
                    && let Some(&pos) = tool_index_by_call_id.get(cid)
                    && let Some((_, item)) = tracked.get_mut(pos)
                {
                    if is_err {
                        item.status = ItemStatus::Failed;
                    }
                    if let ItemPayload::Tool { ref mut output, .. } = item.payload {
                        *output = Some(ToolOutput {
                            text: out_text,
                            truncated: false,
                            blob: None,
                        });
                    }
                }
            }
            "todo/write" => {
                if let Some(arr) = data.get("todos").and_then(Value::as_array) {
                    let todos: Vec<TodoEntry> = arr
                        .iter()
                        .filter_map(|t| {
                            let text = t
                                .get("text")
                                .or_else(|| t.get("content"))
                                .and_then(Value::as_str)?
                                .to_string();
                            let state = match t.get("status").and_then(Value::as_str) {
                                Some("completed") | Some("done") => TodoItemState::Done,
                                Some("in_progress") | Some("active") => TodoItemState::Active,
                                _ => TodoItemState::Pending,
                            };
                            Some(TodoEntry { text, state })
                        })
                        .collect();
                    seq += 1;
                    tracked.push((
                        ev_seq,
                        Item {
                            id: stable_id("dsh", &format!("{native_id}:{idx}:todo")),
                            turn: format!("turn_{}", turn_idx.max(1)),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Todo { items: todos },
                        },
                    ));
                }
            }
            "plan/mode" => {
                let md = extract_dsh_text(v).unwrap_or_default();
                seq += 1;
                tracked.push((
                    ev_seq,
                    Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:plan")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Plan {
                            markdown: md,
                            state: PlanState::Proposed,
                        },
                    },
                ));
            }
            "subagent/descriptor" => {
                let aid = data
                    .get("agentId")
                    .or_else(|| data.get("sessionId"))
                    .and_then(Value::as_str)
                    .unwrap_or("sub")
                    .to_string();
                let name = data
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("subagent")
                    .to_string();
                seq += 1;
                tracked.push((
                    ev_seq,
                    Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:sub")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Subagent {
                            agent_id: aid,
                            name,
                            parent: None,
                            state: SubagentState::Done,
                            summary: data
                                .get("summary")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            tools: 0,
                            started_at: ts,
                            ended_at: Some(ts),
                        },
                    },
                ));
            }
            "approval/asked" | "approval/decided" => {
                let apr_id = data
                    .get("approvalId")
                    .or_else(|| data.get("callId"))
                    .and_then(Value::as_str)
                    .unwrap_or("apr")
                    .to_string();
                let state = match data.get("decision").and_then(Value::as_str) {
                    Some("allow") | Some("allowed") | Some("allowed-once") => {
                        ApprovalState::Allowed
                    }
                    Some("deny") | Some("denied") | Some("rejected") => ApprovalState::Denied,
                    _ => ApprovalState::Pending,
                };
                seq += 1;
                tracked.push((
                    ev_seq,
                    Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:apr")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Approval {
                            approval_id: apr_id,
                            akind: ApprovalKind::Command,
                            title: data
                                .get("title")
                                .and_then(Value::as_str)
                                .unwrap_or("Approval")
                                .to_string(),
                            body: extract_dsh_text(v).unwrap_or_default(),
                            preview: None,
                            options: vec![ApprovalOption::Deny, ApprovalOption::Allow],
                            state,
                            by: None,
                        },
                    },
                ));
            }
            _ => {}
        }
    }

    tracked.into_iter().map(|(_, item)| item).collect()
}
