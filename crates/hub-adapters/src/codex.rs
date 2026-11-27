use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, IncomingJsonRpc, JsonRpcClient, ProcessSpawner, RealProcessSpawner,
    SpawnRequest, classify_harness_error, is_file_recently_modified, locate_binary, make_id,
    now_ms, probe_binary_version, read_jsonl_or_zstd, stable_id,
};
use crate::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, BgSnapshot,
    ConfigPatch, EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef,
    ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq,
    ProbeResult, QuestionAnswers, QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode,
    SpectateHandle, TurnRef, UserInput,
};
use async_trait::async_trait;
use hub_proto::{
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgState, BgTerminal, Capabilities,
    ChangeOp, ComputerCap, EnvCapabilities, EnvMcp, EnvMcpState, EnvPlugin, EnvSkill, EnvState,
    HarnessId, HarnessState, ImageCap, Item, ItemPayload, ItemStatus, ModeInfo, ModelInfo,
    NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState, QuestionOption, QuestionPrompt,
    QuestionState, Quota, QuotaLimited, QuotaState, QuotaWindow, QuotaWindowKind, ReadCap,
    RewindCap, SessionConfig, SessionUsage, StreamingCap, SubagentState, TodoEntry, TodoItemState,
    ToolOutput, ToolStats, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub fn codex_capabilities() -> Capabilities {
    Capabilities {
        streaming: StreamingCap::Full,
        approvals: ApprovalCap::Bool(true),
        questions: ApprovalCap::Bool(true),
        modes: vec![
            ModeInfo {
                id: "read_only".to_string(),
                norm: NormMode::ReadOnly,
                rank: 0,
                label_key: "mode.read_only".to_string(),
            },
            ModeInfo {
                id: "plan".to_string(),
                norm: NormMode::Plan,
                rank: 0,
                label_key: "mode.plan".to_string(),
            },
            ModeInfo {
                id: "ask".to_string(),
                norm: NormMode::Ask,
                rank: 1,
                label_key: "mode.ask".to_string(),
            },
            ModeInfo {
                id: "auto_edit".to_string(),
                norm: NormMode::AutoEdit,
                rank: 2,
                label_key: "mode.auto_edit".to_string(),
            },
            ModeInfo {
                id: "full".to_string(),
                norm: NormMode::Full,
                rank: 3,
                label_key: "mode.full".to_string(),
            },
        ],
        mode_switch: true,
        fast: true,
        steer: true,
        interrupt: true,
        fork: true,
        compact: true,
        rename: true,
        native_queue: NativeQueueCap::Bool(true),
        subagents: ReadCap::Bool(true),
        computer: ComputerCap::Bool(false),
        plan: true,
        todo: true,
        background: ReadCap::Bool(true),
        env: EnvCapabilities {
            skills: true,
            plugins: true,
            mcp: true,
            commands: false,
        },
        rewind_conversation: RewindCap::Bool(true),
        quota_windows: true,
        usage: UsageCap::Bool(true),
        spectate: true,
        images: ImageCap::Bool(true),
        files: true,
        reasons: BTreeMap::new(),
    }
}

fn map_codex_mode(mode: &str) -> (&'static str, NormMode, &'static str, &'static str) {
    match mode {
        "read_only" | "read-only" => ("read_only", NormMode::ReadOnly, "on-request", "read-only"),
        "plan" => ("plan", NormMode::Plan, "on-request", "read-only"),
        "ask" | "untrusted" => ("ask", NormMode::Ask, "untrusted", "workspace-write"),
        "full" | "danger-full-access" => ("full", NormMode::Full, "never", "danger-full-access"),
        _ => (
            "auto_edit",
            NormMode::AutoEdit,
            "on-request",
            "workspace-write",
        ),
    }
}

#[derive(Debug, Clone)]
struct PendingServerReq {
    rpc_id: Value,
    method: String,
    item_id: String,
}

struct SessionRoute {
    sink: EventSink,
    seq: AtomicU64,
    turn_index: AtomicU64,
    current_turn_id: Mutex<Option<String>>,
    item_offsets: Mutex<HashMap<String, usize>>,
    pending_approvals: Mutex<HashMap<String, PendingServerReq>>,
    pending_questions: Mutex<HashMap<String, PendingServerReq>>,
}

impl SessionRoute {
    fn new(sink: EventSink) -> Self {
        Self {
            sink,
            seq: AtomicU64::new(0),
            turn_index: AtomicU64::new(0),
            current_turn_id: Mutex::new(None),
            item_offsets: Mutex::new(HashMap::new()),
            pending_approvals: Mutex::new(HashMap::new()),
            pending_questions: Mutex::new(HashMap::new()),
        }
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn active_turn_id(&self) -> String {
        self.current_turn_id
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "turn_0".to_string())
    }
}

struct CodexDaemon {
    rpc: Arc<JsonRpcClient>,
    routes: Arc<Mutex<HashMap<String, Arc<SessionRoute>>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
}

impl CodexDaemon {
    fn find_route(&self, params: &Value) -> Option<Arc<SessionRoute>> {
        let tid = params.get("threadId").and_then(Value::as_str).or_else(|| {
            params
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
        });
        let guard = self.routes.lock().unwrap();
        if let Some(id) = tid
            && let Some(route) = guard.get(id)
        {
            return Some(Arc::clone(route));
        }
        if guard.len() == 1 {
            return guard.values().next().cloned();
        }
        None
    }
}

/// Codex App Server adapter (`codex app-server` JSON-RPC 2.0 over stdio, 04-adapters.md section 2).
pub struct CodexAdapter {
    manual_path: Option<String>,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    codex_home_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    daemon: Arc<AsyncMutex<Option<Arc<CodexDaemon>>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
}

impl CodexAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self {
            manual_path,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            codex_home_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            last_quota: Arc::new(Mutex::new(None)),
        }
    }

    /// Creates an adapter backed by a custom `ProcessSpawner` (e.g. `FakeProcessSpawner`) for offline replay tests.
    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        codex_home_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_path: None,
            spawner,
            fake_exe: Some(fake_exe),
            codex_home_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            last_quota: Arc::new(Mutex::new(None)),
        }
    }

    fn codex_home(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.codex_home_override {
            return Some(custom.clone());
        }
        if let Ok(env_home) = std::env::var("CODEX_HOME")
            && !env_home.trim().is_empty()
        {
            return Some(PathBuf::from(env_home));
        }
        dirs::home_dir().map(|h| h.join(".codex"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        locate_binary("codex", self.manual_path.as_deref(), env)
    }

    async fn ensure_daemon(&self, cwd: &Path) -> AdapterResult<Arc<CodexDaemon>> {
        let mut guard = self.daemon.lock().await;
        if let Some(ref d) = *guard {
            return Ok(Arc::clone(d));
        }

        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let io = self
            .spawner
            .spawn(SpawnRequest {
                program: exe,
                args: vec!["app-server".to_string()],
                cwd: cwd.to_path_buf(),
                env,
                extra_env: Vec::new(),
            })
            .await?;

        let (rpc, mut incoming_rx) = JsonRpcClient::start(io);
        let daemon = Arc::new(CodexDaemon {
            rpc: Arc::clone(&rpc),
            routes: Arc::new(Mutex::new(HashMap::new())),
            last_quota: Arc::clone(&self.last_quota),
        });

        let daemon_for_loop = Arc::clone(&daemon);
        let daemon_slot = Arc::clone(&self.daemon);
        tokio::spawn(async move {
            while let Some(msg) = incoming_rx.recv().await {
                match msg {
                    IncomingJsonRpc::Notification { method, params } => {
                        handle_codex_notification(&daemon_for_loop, &method, &params);
                    }
                    IncomingJsonRpc::ServerRequest { id, method, params } => {
                        handle_codex_server_request(&daemon_for_loop, id, &method, &params);
                    }
                    IncomingJsonRpc::Exited { stderr_tail } => {
                        let code_str = match classify_harness_error(&stderr_tail) {
                            AdapterError::NotLoggedIn => "HARNESS_NOT_LOGGED_IN",
                            _ => "HARNESS_CRASHED",
                        };
                        let routes: Vec<Arc<SessionRoute>> = daemon_for_loop
                            .routes
                            .lock()
                            .unwrap()
                            .values()
                            .cloned()
                            .collect();
                        for route in routes {
                            let turn_id = route.active_turn_id();
                            let _ = route.sink.send(AdapterEvent::Notice {
                                turn_id,
                                level: NoticeLevel::Error,
                                code: NoticeCode::HarnessError,
                                data: Some(json!({
                                    "code": code_str,
                                    "stderr": stderr_tail,
                                })),
                            });
                        }
                        *daemon_slot.lock().await = None;
                        break;
                    }
                }
            }
        });

        // Handshake: initialize + initialized
        rpc.request(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "rd-agent-hub",
                    "title": "RD Agent Hub",
                    "version": env!("CARGO_PKG_VERSION")
                },
                "capabilities": {
                    "experimentalApi": true
                }
            }),
        )
        .await?;
        rpc.notify("initialized", json!({})).await?;

        *guard = Some(Arc::clone(&daemon));
        Ok(daemon)
    }

    fn discover_local_rollouts(&self) -> Vec<PathBuf> {
        let Some(home) = self.codex_home() else {
            return Vec::new();
        };
        let sessions_dir = home.join("sessions");
        let mut files = Vec::new();
        collect_rollout_files(&sessions_dir, &mut files);
        files
    }
}

fn collect_rollout_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rollout_files(&path, out);
        } else if let Some(name) = path.file_name().and_then(|s| s.to_str())
            && (name.ends_with(".jsonl") || name.ends_with(".jsonl.zst"))
        {
            out.push(path);
        }
    }
}

#[async_trait]
impl HarnessAdapter for CodexAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Codex
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        if let Some(ref fake) = self.fake_exe {
            return ProbeResult {
                id: HarnessId::Codex,
                installed: true,
                executable: Some(fake.clone()),
                version: Some("0.171.0".to_string()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: codex_capabilities(),
                models: Vec::new(),
            };
        }

        let Some(exe) = self.resolve_exe(env) else {
            return ProbeResult {
                id: HarnessId::Codex,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps: codex_capabilities(),
                models: Vec::new(),
            };
        };

        let version = probe_binary_version(&exe, env).await;
        ProbeResult {
            id: HarnessId::Codex,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: codex_capabilities(),
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        // Use live daemon if already running; otherwise scan local rollout files passively.
        let running = self.daemon.lock().await.clone();
        if let Some(daemon) = running {
            let mut params = json!({
                "archived": q.archived,
                "limit": q.limit.clamp(1, 200),
            });
            if let Some(ref cwd) = q.cwd {
                params["cwd"] = Value::String(cwd.to_string_lossy().into_owned());
            }
            if let Some(ref cur) = q.cursor {
                params["cursor"] = Value::String(cur.clone());
            }
            if let Ok(res) = daemon.rpc.request("thread/list", params).await {
                let mut items = Vec::new();
                if let Some(arr) = res
                    .get("data")
                    .or_else(|| res.get("threads"))
                    .and_then(Value::as_array)
                {
                    for entry in arr {
                        if let Some(meta) = parse_codex_thread_meta(entry) {
                            items.push(meta);
                        }
                    }
                }
                let next = res
                    .get("nextCursor")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                return Ok(Page { items, next });
            }
        }

        let mut metas = Vec::new();
        for path in self.discover_local_rollouts() {
            if let Some(meta) = parse_codex_rollout_meta(&path) {
                if q.archived != meta.archived {
                    continue;
                }
                if let Some(ref want_cwd) = q.cwd
                    && &meta.cwd != want_cwd
                {
                    continue;
                }
                metas.push(meta);
            }
        }
        metas.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
        if q.limit > 0 && metas.len() > q.limit {
            metas.truncate(q.limit);
        }
        Ok(Page {
            items: metas,
            next: None,
        })
    }

    async fn read_history(&self, native_id: &str, page: PageReq) -> AdapterResult<HistoryPage> {
        for path in self.discover_local_rollouts() {
            if let Some(meta) = parse_codex_rollout_meta(&path)
                && meta.native_id == native_id
            {
                let mut items = parse_codex_rollout_items(&path, native_id)?;
                if let Some(before) = page.before {
                    items.retain(|it| it.seq < before);
                }
                let limit = if page.limit == 0 { 200 } else { page.limit };
                let more = items.len() > limit;
                if more {
                    let start = items.len() - limit;
                    items = items.split_off(start);
                }
                return Ok(HistoryPage { items, more });
            }
        }

        // Fallback to live daemon thread/read if running
        if let Some(daemon) = self.daemon.lock().await.clone()
            && let Ok(res) = daemon
                .rpc
                .request(
                    "thread/read",
                    json!({ "threadId": native_id, "includeTurns": true }),
                )
                .await
        {
            let items = parse_codex_thread_read_items(&res, native_id);
            return Ok(HistoryPage { items, more: false });
        }

        Err(AdapterError::NotFound(native_id.to_string()))
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        let daemon = self.ensure_daemon(&spec.cwd).await?;
        let (mode_id, norm, approval_policy, sandbox) =
            map_codex_mode(spec.config.mode.as_deref().unwrap_or("auto_edit"));

        let mut req_params = json!({
            "cwd": spec.cwd.to_string_lossy(),
            "approvalPolicy": approval_policy,
            "sandbox": sandbox,
        });
        if let Some(ref model) = spec.config.model {
            req_params["model"] = Value::String(model.clone());
        }

        let res = match (&spec.native_id, spec.fork) {
            (Some(tid), true) => {
                req_params["threadId"] = Value::String(tid.clone());
                daemon.rpc.request("thread/fork", req_params).await?
            }
            (Some(tid), false) => {
                req_params["threadId"] = Value::String(tid.clone());
                daemon.rpc.request("thread/resume", req_params).await?
            }
            (None, _) => daemon.rpc.request("thread/start", req_params).await?,
        };

        let thread_id = res
            .get("thread")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .or_else(|| res.get("threadId").and_then(Value::as_str))
            .or(spec.native_id.as_deref())
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("codex open missing thread id".to_string()))?;

        let route = Arc::new(SessionRoute::new(sink));
        daemon
            .routes
            .lock()
            .unwrap()
            .insert(thread_id.clone(), Arc::clone(&route));

        let model = res
            .get("model")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or(spec.config.model);
        let effort = res
            .get("reasoningEffort")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .or(spec.config.effort);

        Ok(Box::new(CodexSession {
            native_id: thread_id,
            cwd: spec.cwd,
            daemon,
            route,
            config: SessionConfig {
                model,
                effort,
                mode: mode_id.to_string(),
                norm,
                fast: spec.config.fast,
            },
            native_queue: Vec::new(),
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let managed_ids: HashSet<String> = match self.daemon.lock().await.clone() {
            Some(d) => d.routes.lock().unwrap().keys().cloned().collect(),
            None => HashSet::new(),
        };
        let mut active = Vec::new();
        for path in self.discover_local_rollouts() {
            if is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
                && let Some(meta) = parse_codex_rollout_meta(&path)
                && !managed_ids.contains(&meta.native_id)
            {
                active.push(ExternalActivity {
                    native_id: meta.native_id,
                    pid: None,
                    busy: true,
                });
            }
        }
        Ok(active)
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .discover_local_rollouts()
            .into_iter()
            .find(|p| parse_codex_rollout_meta(p).is_some_and(|m| m.native_id == native_id))
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;

        let native_owned = native_id.to_string();
        let (tx, mut rx) = oneshot::channel();
        tokio::spawn(async move {
            let mut seen_ids = HashSet::new();
            loop {
                if let Ok(items) = parse_codex_rollout_items(&path, &native_owned) {
                    for item in items {
                        if seen_ids.insert(item.id.clone()) {
                            let _ = sink.send(AdapterEvent::ItemCompleted { item });
                        }
                    }
                }
                tokio::select! {
                    _ = &mut rx => break,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
                }
            }
        });
        Ok(SpectateHandle::new(tx))
    }

    async fn models(&self, cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let daemon = self.ensure_daemon(cwd).await?;
        let res = daemon
            .rpc
            .request("model/list", json!({ "includeHidden": false }))
            .await?;
        let mut models = Vec::new();
        if let Some(arr) = res
            .get("data")
            .or_else(|| res.get("models"))
            .and_then(Value::as_array)
        {
            for m in arr {
                let Some(id) = m
                    .get("id")
                    .or_else(|| m.get("model"))
                    .and_then(Value::as_str)
                else {
                    continue;
                };
                let label = m
                    .get("displayName")
                    .or_else(|| m.get("label"))
                    .and_then(Value::as_str)
                    .unwrap_or(id)
                    .to_string();
                let efforts: Vec<String> = m
                    .get("supportedReasoningEfforts")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|e| {
                                e.as_str()
                                    .or_else(|| e.get("reasoningEffort").and_then(Value::as_str))
                                    .map(ToString::to_string)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let default_effort = m
                    .get("defaultReasoningEffort")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                models.push(ModelInfo {
                    id: id.to_string(),
                    label,
                    efforts,
                    default_effort,
                    fast: Some(true),
                    images: Some(true),
                });
            }
        }
        Ok(models)
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        // Passive if daemon isn't running yet; live RPC when daemon is already active!
        if let Some(daemon) = self.daemon.lock().await.clone()
            && let Ok(res) = daemon
                .rpc
                .request("account/rateLimits/read", json!({}))
                .await
            && let Some(q) = parse_codex_rate_limits(&res)
        {
            *self.last_quota.lock().unwrap() = Some(q.clone());
            return Ok(QuotaSnapshot { quota: q });
        }

        if let Some(cached) = self.last_quota.lock().unwrap().clone() {
            return Ok(QuotaSnapshot { quota: cached });
        }

        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Codex,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::NeedsRun,
                limited: None,
            },
        })
    }

    async fn environment(&self, cwd: &Path) -> AdapterResult<EnvSnapshot> {
        let daemon = self.ensure_daemon(cwd).await?;
        let mut env = EnvState::default();

        if let Ok(res) = daemon
            .rpc
            .request("skills/list", json!({ "cwds": [cwd.to_string_lossy()] }))
            .await
            && let Some(arr) = res.get("data").and_then(Value::as_array)
        {
            for entry in arr {
                if let Some(skills) = entry.get("skills").and_then(Value::as_array) {
                    for s in skills {
                        if let Some(name) = s.get("name").and_then(Value::as_str) {
                            env.skills.push(EnvSkill {
                                name: name.to_string(),
                                source: s
                                    .get("scope")
                                    .and_then(Value::as_str)
                                    .unwrap_or("user")
                                    .to_string(),
                            });
                        }
                    }
                }
            }
        }

        if let Ok(res) = daemon
            .rpc
            .request("plugin/list", json!({ "cwds": [cwd.to_string_lossy()] }))
            .await
            && let Some(arr) = res.get("marketplaces").and_then(Value::as_array)
        {
            for mp in arr {
                if let Some(plugins) = mp.get("plugins").and_then(Value::as_array) {
                    for p in plugins {
                        if let Some(name) = p.get("name").and_then(Value::as_str) {
                            let enabled = p.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                            env.plugins.push(EnvPlugin {
                                name: name.to_string(),
                                state: if enabled { "active" } else { "disabled" }.to_string(),
                            });
                        }
                    }
                }
            }
        }

        if let Ok(res) = daemon.rpc.request("mcpServerStatus/list", json!({})).await
            && let Some(arr) = res.get("data").and_then(Value::as_array)
        {
            for m in arr {
                if let Some(name) = m.get("name").and_then(Value::as_str) {
                    let state = match m.get("authStatus").and_then(Value::as_str) {
                        Some("notLoggedIn") | Some("needsAuth") => EnvMcpState::NeedsAuth,
                        Some("failed") | Some("error") => EnvMcpState::Failed,
                        Some("disabled") => EnvMcpState::Disabled,
                        _ => EnvMcpState::Connected,
                    };
                    let tools = m
                        .get("tools")
                        .and_then(Value::as_object)
                        .map(|o| o.len() as u32);
                    env.mcp.push(EnvMcp {
                        name: name.to_string(),
                        state,
                        tools,
                    });
                }
            }
        }

        Ok(EnvSnapshot { env })
    }

    async fn set_archived(&self, native_id: &str, archived: bool) -> AdapterResult<()> {
        let daemon = self.ensure_daemon(Path::new(".")).await?;
        let method = if archived {
            "thread/archive"
        } else {
            "thread/unarchive"
        };
        daemon
            .rpc
            .request(method, json!({ "threadId": native_id }))
            .await?;
        Ok(())
    }

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Err(AdapterError::Unsupported("oneshot".to_string()))
    }
}

struct CodexSession {
    native_id: String,
    cwd: PathBuf,
    daemon: Arc<CodexDaemon>,
    route: Arc<SessionRoute>,
    config: SessionConfig,
    native_queue: Vec<QueuedMessage>,
}

#[async_trait]
impl LiveSession for CodexSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        let mut codex_inputs = vec![json!({ "type": "text", "text": input.text })];
        for (blob, path) in &input.attachment_paths {
            if blob.mime.starts_with("image/") {
                codex_inputs.push(json!({
                    "type": "localImage",
                    "path": path.to_string_lossy(),
                }));
            }
        }

        match mode {
            SendMode::NativeQueue => {
                let qid = make_id("q");
                let res = self
                    .daemon
                    .rpc
                    .request(
                        "thread/queue/add",
                        json!({
                            "threadId": self.native_id,
                            "input": codex_inputs,
                        }),
                    )
                    .await;
                let id = res
                    .ok()
                    .and_then(|v| v.get("id").and_then(Value::as_str).map(ToString::to_string))
                    .unwrap_or(qid);
                self.native_queue.push(QueuedMessage {
                    id: id.clone(),
                    text: input.text,
                    ts: now_ms(),
                });
                Ok(TurnRef { turn_id: id })
            }
            SendMode::Steer => {
                let expected_turn = self.route.active_turn_id();
                let res = self
                    .daemon
                    .rpc
                    .request(
                        "turn/steer",
                        json!({
                            "threadId": self.native_id,
                            "expectedTurnId": expected_turn,
                            "input": codex_inputs,
                        }),
                    )
                    .await?;
                let turn_id = res
                    .get("turnId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or(expected_turn);
                Ok(TurnRef { turn_id })
            }
            SendMode::New => {
                let (_, _, approval_policy, sandbox) = map_codex_mode(&self.config.mode);
                let mut params = json!({
                    "threadId": self.native_id,
                    "input": codex_inputs,
                    "approvalPolicy": approval_policy,
                    "sandboxPolicy": { "type": sandbox },
                });
                if let Some(ref model) = self.config.model {
                    params["model"] = Value::String(model.clone());
                }
                if let Some(ref effort) = self.config.effort {
                    params["effort"] = Value::String(effort.clone());
                }
                if self.config.fast == Some(true) {
                    params["serviceTier"] = Value::String("fast".to_string());
                }
                let res = self.daemon.rpc.request("turn/start", params).await?;
                let turn_id = res
                    .get("turn")
                    .and_then(|t| t.get("id"))
                    .and_then(Value::as_str)
                    .or_else(|| res.get("turnId").and_then(Value::as_str))
                    .map(ToString::to_string)
                    .unwrap_or_else(|| make_id("turn"));
                *self.route.current_turn_id.lock().unwrap() = Some(turn_id.clone());
                Ok(TurnRef { turn_id })
            }
        }
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(self.native_queue.clone())
    }

    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()> {
        let _ = self
            .daemon
            .rpc
            .request(
                "thread/queue/delete",
                json!({ "threadId": self.native_id, "id": id }),
            )
            .await;
        let before = self.native_queue.len();
        self.native_queue.retain(|q| q.id != id);
        if self.native_queue.len() == before {
            Err(AdapterError::NotFound(id.to_string()))
        } else {
            Ok(())
        }
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        let turn_id = self.route.active_turn_id();
        self.daemon
            .rpc
            .request(
                "turn/interrupt",
                json!({ "threadId": self.native_id, "turnId": turn_id }),
            )
            .await?;
        Ok(())
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let req = self
            .route
            .pending_approvals
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let response = if req.method == "mcpServer/elicitation/request" {
            let action = match d.decision {
                ApprovalOption::Deny => "decline",
                _ => "accept",
            };
            json!({ "action": action })
        } else if req.method == "item/permissions/requestApproval" {
            let scope = match d.decision {
                ApprovalOption::AllowTurn => "session",
                _ => "turn",
            };
            if d.decision == ApprovalOption::Deny {
                json!({ "permissions": {}, "scope": "turn" })
            } else {
                json!({ "permissions": { "granted": true }, "scope": scope })
            }
        } else {
            let decision = match d.decision {
                ApprovalOption::Allow => "accept",
                ApprovalOption::AllowTurn => "acceptForSession",
                ApprovalOption::Deny => "decline",
            };
            json!({ "decision": decision })
        };

        self.daemon.rpc.respond_ok(req.rpc_id, response).await?;
        let state = match d.decision {
            ApprovalOption::Allow => ApprovalState::Allowed,
            ApprovalOption::AllowTurn => ApprovalState::AllowedTurn,
            ApprovalOption::Deny => ApprovalState::Denied,
        };
        let _ = self.route.sink.send(AdapterEvent::ApprovalResolved {
            item_id: req.item_id,
            approval_id: id.to_string(),
            state,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn answer_question(&mut self, id: &str, a: QuestionAnswers) -> AdapterResult<()> {
        let req = self
            .route
            .pending_questions
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let mut answers_obj = serde_json::Map::new();
        for (qid, ans) in a.answers {
            let mut vals = ans.options;
            if let Some(other) = ans.other
                && !other.is_empty()
            {
                vals.push(other);
            }
            answers_obj.insert(qid, json!({ "answers": vals }));
        }

        self.daemon
            .rpc
            .respond_ok(req.rpc_id, json!({ "answers": answers_obj }))
            .await?;
        let _ = self.route.sink.send(AdapterEvent::QuestionResolved {
            item_id: req.item_id,
            question_id: id.to_string(),
            state: QuestionState::Answered,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if let Some(model) = patch.model {
            self.config.model = Some(model);
        }
        if let Some(effort) = patch.effort {
            self.config.effort = Some(effort);
        }
        if let Some(mode) = patch.mode {
            let (mode_id, norm, _, _) = map_codex_mode(&mode);
            self.config.mode = mode_id.to_string();
            self.config.norm = norm;
        }
        if let Some(fast) = patch.fast {
            self.config.fast = Some(fast);
        }
        let _ = self.route.sink.send(AdapterEvent::ConfigChanged {
            config: self.config.clone(),
        });
        Ok(AppliedConfig {
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        self.daemon
            .rpc
            .request(
                "thread/compact/start",
                json!({ "threadId": self.native_id }),
            )
            .await?;
        Ok(())
    }

    async fn rename(&mut self, title: &str) -> AdapterResult<()> {
        self.daemon
            .rpc
            .request(
                "thread/name/set",
                json!({ "threadId": self.native_id, "name": title }),
            )
            .await?;
        let _ = self.route.sink.send(AdapterEvent::TitleChanged {
            title: title.to_string(),
        });
        Ok(())
    }

    async fn agent_items(&mut self, _agent_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn fork(&mut self, _at: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
        let res = self
            .daemon
            .rpc
            .request(
                "thread/fork",
                json!({
                    "threadId": self.native_id,
                    "cwd": self.cwd.to_string_lossy(),
                }),
            )
            .await?;
        let new_id = res
            .get("thread")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .or_else(|| res.get("threadId").and_then(Value::as_str))
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("codex fork missing thread id".into()))?;
        let now = now_ms();
        Ok(NativeSessionMeta {
            native_id: new_id,
            cwd: self.cwd.clone(),
            title: None,
            created_at: now,
            updated_at: now,
            turn_count: self.route.turn_index.load(Ordering::SeqCst) as u32,
            config: self.config.clone(),
            archived: false,
        })
    }

    async fn rewind_conversation(
        &mut self,
        _before_turn: &TurnRef,
    ) -> AdapterResult<RewindOutcome> {
        self.daemon
            .rpc
            .request(
                "thread/rollback",
                json!({ "threadId": self.native_id, "numTurns": 1 }),
            )
            .await?;
        let _ = self.route.sink.send(AdapterEvent::Notice {
            turn_id: self.route.active_turn_id(),
            level: NoticeLevel::Info,
            code: NoticeCode::Rewound,
            data: None,
        });
        Ok(RewindOutcome::InPlace)
    }

    async fn background(&mut self) -> AdapterResult<BgSnapshot> {
        let mut bg = BgState::default();
        if let Ok(res) = self
            .daemon
            .rpc
            .request(
                "thread/backgroundTerminals/list",
                json!({ "threadId": self.native_id }),
            )
            .await
            && let Some(arr) = res
                .get("terminals")
                .or_else(|| res.get("data"))
                .and_then(Value::as_array)
        {
            for t in arr {
                if let Some(id) = t.get("id").and_then(Value::as_str) {
                    bg.terminals.push(BgTerminal {
                        id: id.to_string(),
                        command: t
                            .get("command")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        cwd: t
                            .get("cwd")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        started_at: t
                            .get("startedAt")
                            .and_then(Value::as_i64)
                            .unwrap_or_else(now_ms),
                        note: t
                            .get("note")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                    });
                }
            }
        }
        Ok(BgSnapshot { bg })
    }

    async fn stop_background(&mut self, task_id: &str) -> AdapterResult<()> {
        let _ = self
            .daemon
            .rpc
            .request(
                "thread/backgroundTerminals/clean",
                json!({ "threadId": self.native_id, "terminalId": task_id }),
            )
            .await;
        Ok(())
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.daemon.routes.lock().unwrap().remove(&self.native_id);
        Ok(())
    }
}

fn handle_codex_notification(daemon: &CodexDaemon, method: &str, params: &Value) {
    if method == "account/rateLimits/updated" {
        if let Some(quota) = parse_codex_rate_limits(params) {
            *daemon.last_quota.lock().unwrap() = Some(quota.clone());
            let routes: Vec<Arc<SessionRoute>> =
                daemon.routes.lock().unwrap().values().cloned().collect();
            for route in routes {
                let _ = route.sink.send(AdapterEvent::QuotaUpdated {
                    quota: quota.clone(),
                });
            }
        }
        return;
    }

    let Some(route) = daemon.find_route(params) else {
        return;
    };

    match method {
        "turn/started" => {
            let turn_id = params
                .get("turn")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .or_else(|| params.get("turnId").and_then(Value::as_str))
                .map(ToString::to_string)
                .unwrap_or_else(|| make_id("turn"));
            let idx = route.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
            *route.current_turn_id.lock().unwrap() = Some(turn_id.clone());
            let _ = route.sink.send(AdapterEvent::TurnStarted {
                turn_id,
                index: idx,
                started_at: now_ms(),
            });
        }
        "turn/completed" => {
            let turn_id = params
                .get("turn")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .or_else(|| params.get("turnId").and_then(Value::as_str))
                .map(ToString::to_string)
                .unwrap_or_else(|| route.active_turn_id());
            let status_str = params
                .get("turn")
                .and_then(|t| t.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("completed");
            let status = match status_str {
                "interrupted" => TurnStatus::Interrupted,
                "failed" => TurnStatus::Failed,
                _ => TurnStatus::Completed,
            };
            if let Some(err) = params.get("turn").and_then(|t| t.get("error"))
                && !err.is_null()
            {
                let err_str = err.to_string().to_ascii_lowercase();
                if err_str.contains("usagelimit") || err_str.contains("rate_limit") {
                    let _ = route.sink.send(AdapterEvent::Notice {
                        turn_id: turn_id.clone(),
                        level: NoticeLevel::Warn,
                        code: NoticeCode::UsageLimited,
                        data: Some(err.clone()),
                    });
                }
            }
            let _ = route.sink.send(AdapterEvent::TurnCompleted {
                turn_id,
                status,
                ended_at: now_ms(),
            });
        }
        "item/started" => {
            if let Some(raw_item) = params.get("item") {
                let turn_id = params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| route.active_turn_id());
                for item in convert_codex_item(raw_item, &turn_id, &route, ItemStatus::Running) {
                    let _ = route.sink.send(AdapterEvent::ItemStarted { item });
                }
            }
        }
        "item/completed" => {
            if let Some(raw_item) = params.get("item") {
                let turn_id = params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| route.active_turn_id());
                let ty = raw_item.get("type").and_then(Value::as_str).unwrap_or("");
                if ty == "enteredReviewMode" || ty == "exitedReviewMode" {
                    let code = if ty == "enteredReviewMode" {
                        NoticeCode::ReviewStarted
                    } else {
                        NoticeCode::ReviewFinished
                    };
                    let _ = route.sink.send(AdapterEvent::Notice {
                        turn_id,
                        level: NoticeLevel::Info,
                        code,
                        data: raw_item.get("review").cloned(),
                    });
                    return;
                }
                if ty == "contextCompaction" {
                    let _ = route.sink.send(AdapterEvent::Notice {
                        turn_id,
                        level: NoticeLevel::Info,
                        code: NoticeCode::Compacted,
                        data: None,
                    });
                    return;
                }
                for item in convert_codex_item(raw_item, &turn_id, &route, ItemStatus::Done) {
                    let _ = route.sink.send(AdapterEvent::ItemCompleted { item });
                }
            }
        }
        "item/agentMessage/delta"
        | "item/reasoning/delta"
        | "item/reasoning/textDelta"
        | "item/reasoning/summaryTextDelta"
        | "item/plan/delta"
        | "item/commandExecution/outputDelta"
        | "item/fileChange/outputDelta" => {
            if let Some(item_id) = params.get("itemId").and_then(Value::as_str)
                && let Some(delta) = params.get("delta").and_then(Value::as_str)
            {
                let mut offsets = route.item_offsets.lock().unwrap();
                let off = *offsets.get(item_id).unwrap_or(&0);
                offsets.insert(item_id.to_string(), off + delta.chars().count());
                let _ = route.sink.send(AdapterEvent::ItemDelta {
                    id: item_id.to_string(),
                    off,
                    text: delta.to_string(),
                });
            }
        }
        "turn/plan/updated" => {
            if let Some(plan_arr) = params.get("plan").and_then(Value::as_array) {
                let todos: Vec<TodoEntry> = plan_arr
                    .iter()
                    .filter_map(|p| {
                        let text = p.get("step").and_then(Value::as_str)?.to_string();
                        let state = match p.get("status").and_then(Value::as_str) {
                            Some("completed") => TodoItemState::Done,
                            Some("inProgress") | Some("in_progress") => TodoItemState::Active,
                            _ => TodoItemState::Pending,
                        };
                        Some(TodoEntry { text, state })
                    })
                    .collect();
                let turn_id = params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| route.active_turn_id());
                let item = Item {
                    id: format!("todo_{turn_id}"),
                    turn: turn_id,
                    seq: route.next_seq(),
                    ts: now_ms(),
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Todo { items: todos },
                };
                let _ = route.sink.send(AdapterEvent::ItemCompleted { item });
            }
        }
        "thread/tokenUsage/updated" => {
            let tu = params.get("tokenUsage").unwrap_or(params);
            let last = tu.get("last").or_else(|| tu.get("total")).unwrap_or(tu);
            let used = last.get("totalTokens").and_then(Value::as_u64).unwrap_or(0);
            let window = tu
                .get("modelContextWindow")
                .and_then(Value::as_u64)
                .unwrap_or(200_000);
            let total_tokens = tu
                .get("total")
                .and_then(|t| t.get("totalTokens"))
                .and_then(Value::as_u64)
                .or(Some(used));
            let _ = route.sink.send(AdapterEvent::UsageUpdated {
                usage: SessionUsage {
                    context_used: used,
                    context_window: window,
                    cost_usd: None,
                    tokens: total_tokens,
                },
            });
        }
        "thread/compacted" => {
            let _ = route.sink.send(AdapterEvent::Notice {
                turn_id: route.active_turn_id(),
                level: NoticeLevel::Info,
                code: NoticeCode::Compacted,
                data: None,
            });
        }
        "model/rerouted" => {
            let _ = route.sink.send(AdapterEvent::Notice {
                turn_id: route.active_turn_id(),
                level: NoticeLevel::Info,
                code: NoticeCode::ModelRerouted,
                data: Some(params.clone()),
            });
        }
        "thread/name/updated" => {
            if let Some(title) = params
                .get("threadName")
                .or_else(|| params.get("name"))
                .and_then(Value::as_str)
            {
                let _ = route.sink.send(AdapterEvent::TitleChanged {
                    title: title.to_string(),
                });
            }
        }
        "error" => {
            let _ = route.sink.send(AdapterEvent::Notice {
                turn_id: route.active_turn_id(),
                level: NoticeLevel::Error,
                code: NoticeCode::HarnessError,
                data: Some(params.clone()),
            });
        }
        _ => {}
    }
}

fn handle_codex_server_request(daemon: &CodexDaemon, rpc_id: Value, method: &str, params: &Value) {
    let Some(route) = daemon.find_route(params) else {
        return;
    };
    let turn_id = params
        .get("turnId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| route.active_turn_id());
    let item_id = params
        .get("itemId")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| make_id("it"));

    match method {
        "item/commandExecution/requestApproval"
        | "item/fileChange/requestApproval"
        | "item/permissions/requestApproval"
        | "mcpServer/elicitation/request" => {
            let approval_id = make_id("apr");
            let (akind, title, body, options) = match method {
                "item/commandExecution/requestApproval" => {
                    let cmd = params
                        .get("command")
                        .and_then(Value::as_str)
                        .unwrap_or("Run command")
                        .to_string();
                    (
                        ApprovalKind::Command,
                        format!("Run {cmd}"),
                        params
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or(&cmd)
                            .to_string(),
                        vec![
                            ApprovalOption::Deny,
                            ApprovalOption::AllowTurn,
                            ApprovalOption::Allow,
                        ],
                    )
                }
                "item/fileChange/requestApproval" => {
                    let reason = params
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("Apply file changes")
                        .to_string();
                    (
                        ApprovalKind::Change,
                        "Approve file changes".to_string(),
                        reason,
                        vec![
                            ApprovalOption::Deny,
                            ApprovalOption::AllowTurn,
                            ApprovalOption::Allow,
                        ],
                    )
                }
                "mcpServer/elicitation/request" => {
                    let srv = params
                        .get("serverName")
                        .and_then(Value::as_str)
                        .unwrap_or("MCP server");
                    let msg = params
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    (
                        ApprovalKind::Mcp,
                        format!("MCP request: {srv}"),
                        msg,
                        vec![ApprovalOption::Deny, ApprovalOption::Allow],
                    )
                }
                _ => {
                    let reason = params
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("Additional permissions requested")
                        .to_string();
                    (
                        ApprovalKind::Permission,
                        "Permission request".to_string(),
                        reason,
                        vec![
                            ApprovalOption::Deny,
                            ApprovalOption::AllowTurn,
                            ApprovalOption::Allow,
                        ],
                    )
                }
            };

            route.pending_approvals.lock().unwrap().insert(
                approval_id.clone(),
                PendingServerReq {
                    rpc_id,
                    method: method.to_string(),
                    item_id: item_id.clone(),
                },
            );

            let _ = route.sink.send(AdapterEvent::ApprovalRequested {
                item_id,
                turn_id,
                approval_id,
                akind,
                title,
                body,
                preview: None,
                options,
            });
        }
        "item/tool/requestUserInput" => {
            let question_id = make_id("q");
            let questions: Vec<QuestionPrompt> = params
                .get("questions")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|q| {
                            let id = q.get("id").and_then(Value::as_str)?.to_string();
                            let text = q
                                .get("question")
                                .or_else(|| q.get("header"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let options: Vec<QuestionOption> = q
                                .get("options")
                                .and_then(Value::as_array)
                                .map(|opts| {
                                    opts.iter()
                                        .filter_map(|o| {
                                            let label = o.get("label").and_then(Value::as_str)?;
                                            Some(QuestionOption {
                                                id: label.to_string(),
                                                label: label.to_string(),
                                                desc: o
                                                    .get("description")
                                                    .and_then(Value::as_str)
                                                    .map(ToString::to_string),
                                            })
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let allow_other =
                                q.get("isOther").and_then(Value::as_bool).unwrap_or(true);
                            Some(QuestionPrompt {
                                id,
                                text,
                                multi: false,
                                allow_other,
                                options,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();

            route.pending_questions.lock().unwrap().insert(
                question_id.clone(),
                PendingServerReq {
                    rpc_id,
                    method: method.to_string(),
                    item_id: item_id.clone(),
                },
            );

            let _ = route.sink.send(AdapterEvent::QuestionAsked {
                item_id,
                turn_id,
                question_id,
                questions,
            });
        }
        _ => {}
    }
}

fn convert_codex_item(
    raw: &Value,
    turn_id: &str,
    route: &SessionRoute,
    default_status: ItemStatus,
) -> Vec<Item> {
    let id = raw
        .get("id")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| make_id("it"));
    let ty = raw.get("type").and_then(Value::as_str).unwrap_or("");
    let ts = now_ms();
    let status = match raw.get("status").and_then(Value::as_str) {
        Some("inProgress") | Some("running") => ItemStatus::Running,
        Some("failed") => ItemStatus::Failed,
        Some("declined") | Some("cancelled") => ItemStatus::Cancelled,
        Some("completed") => ItemStatus::Done,
        _ => default_status,
    };

    match ty {
        "userMessage" => {
            let text = raw
                .get("content")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|p| p.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .or_else(|| {
                    raw.get("text")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                })
                .unwrap_or_default();
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::User {
                    text,
                    attachments: Vec::new(),
                    refs: Vec::new(),
                    via: UserVia::Device,
                    device: None,
                },
            }]
        }
        "agentMessage" => {
            let text = raw
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Assistant { text },
            }]
        }
        "reasoning" => {
            let text = raw
                .get("summary")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    raw.get("content").and_then(Value::as_array).map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                })
                .unwrap_or_default();
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Reasoning { text },
            }]
        }
        "commandExecution" => {
            let cmd = raw
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let class = classify_tool("commandExecution", None);
            let output = raw
                .get("aggregatedOutput")
                .and_then(Value::as_str)
                .map(|s| ToolOutput {
                    text: s.to_string(),
                    truncated: false,
                    blob: None,
                });
            let stats = Some(ToolStats {
                exit_code: raw
                    .get("exitCode")
                    .and_then(Value::as_i64)
                    .map(|v| v as i32),
                duration_ms: raw.get("durationMs").and_then(Value::as_u64),
                ..ToolStats::default()
            });
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Tool {
                    category: class.category,
                    name: "commandExecution".to_string(),
                    verb_key: class.verb_key.to_string(),
                    target: cmd,
                    output,
                    stats,
                    images: None,
                },
            }]
        }
        "fileChange" => {
            let mut out = Vec::new();
            if let Some(changes) = raw.get("changes").and_then(Value::as_array)
                && !changes.is_empty()
            {
                for (idx, ch) in changes.iter().enumerate() {
                    let path = ch
                        .get("path")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let op = match ch.get("kind").and_then(Value::as_str) {
                        Some("add") | Some("create") => ChangeOp::Create,
                        Some("delete") => ChangeOp::Delete,
                        Some("rename") => ChangeOp::Rename,
                        _ => ChangeOp::Modify,
                    };
                    let diff = ch.get("diff").and_then(Value::as_str).unwrap_or("");
                    let (added, removed) = count_diff_lines(diff);
                    out.push(Item {
                        id: if idx == 0 {
                            id.clone()
                        } else {
                            format!("{id}_{idx}")
                        },
                        turn: turn_id.to_string(),
                        seq: route.next_seq(),
                        ts,
                        status,
                        agent: None,
                        payload: ItemPayload::Change {
                            path,
                            op,
                            added,
                            removed,
                        },
                    });
                }
            }
            out
        }
        "mcpToolCall" | "dynamicToolCall" => {
            let server = raw.get("server").and_then(Value::as_str).unwrap_or("");
            let tool = raw.get("tool").and_then(Value::as_str).unwrap_or(ty);
            let full_name = if server.is_empty() {
                tool.to_string()
            } else {
                format!("mcp__{server}__{tool}")
            };
            let class = classify_tool(&full_name, Some(server));
            let output = raw.get("result").map(|r| ToolOutput {
                text: r.to_string(),
                truncated: false,
                blob: None,
            });
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Tool {
                    category: class.category,
                    name: full_name,
                    verb_key: class.verb_key.to_string(),
                    target: tool.to_string(),
                    output,
                    stats: raw
                        .get("durationMs")
                        .and_then(Value::as_u64)
                        .map(|d| ToolStats {
                            duration_ms: Some(d),
                            ..ToolStats::default()
                        }),
                    images: None,
                },
            }]
        }
        "webSearch" => {
            let query = raw
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let class = classify_tool("webSearch", None);
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Tool {
                    category: class.category,
                    name: "webSearch".to_string(),
                    verb_key: class.verb_key.to_string(),
                    target: query,
                    output: None,
                    stats: None,
                    images: None,
                },
            }]
        }
        "plan" => {
            let markdown = raw
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Plan {
                    markdown,
                    state: PlanState::Proposed,
                },
            }]
        }
        "collabAgentToolCall" => {
            let agent_id = raw
                .get("receiverThreadIds")
                .and_then(Value::as_array)
                .and_then(|a| a.first())
                .and_then(Value::as_str)
                .unwrap_or(&id)
                .to_string();
            let state = match status {
                ItemStatus::Running => SubagentState::Running,
                ItemStatus::Failed => SubagentState::Failed,
                ItemStatus::Cancelled => SubagentState::Cancelled,
                ItemStatus::Done => SubagentState::Done,
            };
            vec![Item {
                id,
                turn: turn_id.to_string(),
                seq: route.next_seq(),
                ts,
                status,
                agent: None,
                payload: ItemPayload::Subagent {
                    agent_id,
                    name: raw
                        .get("tool")
                        .and_then(Value::as_str)
                        .unwrap_or("subagent")
                        .to_string(),
                    parent: raw
                        .get("senderThreadId")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    state,
                    summary: raw
                        .get("prompt")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    tools: 0,
                    started_at: ts,
                    ended_at: if status == ItemStatus::Running {
                        None
                    } else {
                        Some(ts)
                    },
                },
            }]
        }
        _ => Vec::new(),
    }
}

fn count_diff_lines(diff: &str) -> (u32, u32) {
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

fn parse_codex_rate_limits(val: &Value) -> Option<Quota> {
    let rl = val.get("rateLimits").unwrap_or(val);
    let mut windows = Vec::new();
    if let Some(primary) = rl.get("primary")
        && let Some(used) = primary.get("usedPercent").and_then(Value::as_f64)
    {
        windows.push(QuotaWindow {
            kind: QuotaWindowKind::FiveHours,
            label: None,
            used_percent: used,
            resets_at: primary
                .get("resetsAt")
                .and_then(Value::as_i64)
                .map(|s| if s < 10_000_000_000 { s * 1000 } else { s }),
        });
    }
    if let Some(secondary) = rl.get("secondary")
        && let Some(used) = secondary.get("usedPercent").and_then(Value::as_f64)
    {
        windows.push(QuotaWindow {
            kind: QuotaWindowKind::Week,
            label: None,
            used_percent: used,
            resets_at: secondary
                .get("resetsAt")
                .and_then(Value::as_i64)
                .map(|s| if s < 10_000_000_000 { s * 1000 } else { s }),
        });
    }
    if windows.is_empty() {
        return None;
    }
    let limited = windows
        .iter()
        .find(|w| w.used_percent >= 100.0)
        .map(|w| QuotaLimited {
            resets_at: w.resets_at,
        });
    Some(Quota {
        harness: HarnessId::Codex,
        plan: rl
            .get("planType")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        updated_at: now_ms(),
        windows,
        usage: None,
        state: QuotaState::Ok,
        limited,
    })
}

fn parse_codex_thread_meta(entry: &Value) -> Option<NativeSessionMeta> {
    let id = entry.get("id").and_then(Value::as_str)?.to_string();
    let cwd = PathBuf::from(entry.get("cwd").and_then(Value::as_str).unwrap_or("."));
    let created = entry
        .get("createdAt")
        .and_then(Value::as_i64)
        .map(|s| if s < 10_000_000_000 { s * 1000 } else { s })
        .unwrap_or_else(now_ms);
    let updated = entry
        .get("updatedAt")
        .and_then(Value::as_i64)
        .map(|s| if s < 10_000_000_000 { s * 1000 } else { s })
        .unwrap_or(created);
    Some(NativeSessionMeta {
        native_id: id,
        cwd,
        title: entry
            .get("name")
            .or_else(|| entry.get("preview"))
            .and_then(Value::as_str)
            .map(ToString::to_string),
        created_at: created,
        updated_at: updated,
        turn_count: entry
            .get("turns")
            .and_then(Value::as_array)
            .map(|a| a.len() as u32)
            .unwrap_or(0),
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "auto_edit".to_string(),
            norm: NormMode::AutoEdit,
            fast: None,
        },
        archived: false,
    })
}

fn parse_codex_rollout_meta(path: &Path) -> Option<NativeSessionMeta> {
    let lines = read_jsonl_or_zstd(path).ok()?;
    let mut native_id = None;
    let mut cwd = None;
    let mut title = None;
    let mut turns = 0u32;

    for v in &lines {
        if v.get("type").and_then(Value::as_str) == Some("session_meta") {
            let p = v.get("payload").unwrap_or(v);
            if let Some(id) = p.get("id").and_then(Value::as_str) {
                native_id = Some(id.to_string());
            }
            if let Some(c) = p.get("cwd").and_then(Value::as_str) {
                cwd = Some(PathBuf::from(c));
            }
        }
        if v.get("type").and_then(Value::as_str) == Some("response_item") {
            let p = v.get("payload").unwrap_or(v);
            if p.get("role").and_then(Value::as_str) == Some("user") {
                turns += 1;
                if title.is_none() {
                    title = extract_codex_message_text(p)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.chars().take(60).collect());
                }
            }
        }
    }

    let id = native_id.or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .map(ToString::to_string)
    })?;
    let mtime_ms = std::fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or_else(now_ms);

    Some(NativeSessionMeta {
        native_id: id,
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at: mtime_ms,
        updated_at: mtime_ms,
        turn_count: turns,
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "auto_edit".to_string(),
            norm: NormMode::AutoEdit,
            fast: None,
        },
        archived: false,
    })
}

pub fn parse_codex_rollout_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let lines = read_jsonl_or_zstd(path)?;
    let mut items = Vec::new();
    let mut seq = 0u64;
    let mut turn_idx = 0u32;

    for (line_idx, v) in lines.iter().enumerate() {
        if v.get("type").and_then(Value::as_str) != Some("response_item") {
            continue;
        }
        let Some(p) = v.get("payload") else {
            continue;
        };
        let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
        let ts = now_ms();

        match ptype {
            "message" => {
                let role = p.get("role").and_then(Value::as_str).unwrap_or("");
                let text = extract_codex_message_text(p).unwrap_or_default();
                if text.is_empty() {
                    continue;
                }
                if role == "user" {
                    turn_idx += 1;
                    seq += 1;
                    items.push(Item {
                        id: stable_id("cdx", &format!("{native_id}:line:{line_idx}")),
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
                    });
                } else if role == "assistant" {
                    seq += 1;
                    items.push(Item {
                        id: stable_id("cdx", &format!("{native_id}:line:{line_idx}")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Assistant { text },
                    });
                }
            }
            "reasoning" => {
                let text = p
                    .get("summary")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| {
                                x.get("text").and_then(Value::as_str).or_else(|| x.as_str())
                            })
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                    .unwrap_or_default();
                if !text.is_empty() {
                    seq += 1;
                    items.push(Item {
                        id: stable_id("cdx", &format!("{native_id}:line:{line_idx}")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Reasoning { text },
                    });
                }
            }
            "function_call" | "custom_tool_call" => {
                let name = p
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string();
                let class = classify_tool(&name, None);
                let target = p
                    .get("arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .chars()
                    .take(120)
                    .collect();
                seq += 1;
                items.push(Item {
                    id: stable_id("cdx", &format!("{native_id}:line:{line_idx}")),
                    turn: format!("turn_{}", turn_idx.max(1)),
                    seq,
                    ts,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Tool {
                        category: class.category,
                        name,
                        verb_key: class.verb_key.to_string(),
                        target,
                        output: None,
                        stats: None,
                        images: None,
                    },
                });
            }
            _ => {}
        }
    }

    Ok(items)
}

fn extract_codex_message_text(payload: &Value) -> Option<String> {
    if let Some(arr) = payload.get("content").and_then(Value::as_array) {
        let joined = arr
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        if !joined.is_empty() {
            return Some(joined);
        }
    }
    payload
        .get("text")
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn parse_codex_thread_read_items(res: &Value, _native_id: &str) -> Vec<Item> {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let route = SessionRoute::new(tx);
    let mut items = Vec::new();
    if let Some(turns) = res
        .get("thread")
        .and_then(|t| t.get("turns"))
        .and_then(Value::as_array)
    {
        for turn in turns {
            let tid = turn.get("id").and_then(Value::as_str).unwrap_or("turn_1");
            if let Some(raw_items) = turn.get("items").and_then(Value::as_array) {
                for raw in raw_items {
                    items.extend(convert_codex_item(raw, tid, &route, ItemStatus::Done));
                }
            }
        }
    }
    items
}
