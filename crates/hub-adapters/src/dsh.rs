use crate::agy::{AcpSessionRoute, handle_acp_permission_request, handle_acp_session_update};
use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, IncomingJsonRpc, JsonRpcClient, ProcessSpawner, RealProcessSpawner,
    SpawnRequest, VERSION_PROBE_TIMEOUT, classify_harness_error, encode_dash_cwd_dir,
    is_file_recently_modified, locate_binary, make_id, now_ms, probe_binary_version,
    read_jsonl_or_zstd, stable_id,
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
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgState, Capabilities, ChangeOp,
    ComputerCap, EnvCapabilities, EnvState, HarnessId, HarnessState, ImageCap, Item, ItemPayload,
    ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState,
    Quota, QuotaState, ReadCap, RewindCap, SessionConfig, StreamingCap, SubagentState, TodoEntry,
    TodoItemState, ToolOutput, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tokio::process::Command;
use tokio::sync::oneshot;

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
        streaming: StreamingCap::Full,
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
            commands: true,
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

fn map_dsh_preset(mode: &str) -> (&'static str, NormMode) {
    match mode {
        "read-only" | "read_only" | "ask" | "plan" => ("read-only", NormMode::Ask),
        "danger-full-access" | "full" => ("danger-full-access", NormMode::Full),
        _ => ("workspace-write", NormMode::AutoEdit),
    }
}

/// Passively parses `dsh --profile acp --dump-config` YAML output to discover permission presets.
pub fn parse_dsh_presets_from_dump(yaml_text: &str) -> Vec<ModeInfo> {
    let mut modes = Vec::new();
    let mut in_presets = false;
    let mut preset_indent: Option<usize> = None;

    for line in yaml_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if trimmed == "presets:" {
            in_presets = true;
            preset_indent = Some(indent);
            continue;
        }
        if in_presets {
            let base = preset_indent.unwrap_or(0);
            if indent <= base {
                in_presets = false;
                continue;
            }
            // Direct child key under presets: (e.g. `read-only:`, `workspace-write:`)
            if indent == base + 2
                && let Some(key) = trimmed.strip_suffix(':')
            {
                let key = key.trim().trim_matches(['"', '\'']);
                let (norm, rank, label_key) = match key {
                    "read-only" => (NormMode::Ask, 1, "mode.read_only"),
                    "workspace-write" => (NormMode::AutoEdit, 2, "mode.auto_edit"),
                    "danger-full-access" => (NormMode::Full, 3, "mode.full"),
                    _ => (NormMode::Other, 2, "mode.other"),
                };
                if !modes.iter().any(|m: &ModeInfo| m.id == key) {
                    modes.push(ModeInfo {
                        id: key.to_string(),
                        norm,
                        rank,
                        label_key: label_key.to_string(),
                    });
                }
            }
        }
    }

    if modes.is_empty() {
        default_dsh_modes()
    } else {
        modes
    }
}

async fn probe_dsh_presets(exe: &Path, env: &LoginEnv) -> Vec<ModeInfo> {
    let mut cmd = Command::new(exe);
    cmd.args(["--profile", "acp", "--dump-config"])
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

    let Ok(Ok(out)) = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output()).await else {
        return default_dsh_modes();
    };
    if !out.status.success() {
        return default_dsh_modes();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    parse_dsh_presets_from_dump(&text)
}

/// DeepSeek Harness (`dsh`) adapter — Scheme A ACP (`dsh --profile acp`, 04-adapters.md section 6).
/// Selects permission preset via `DSH_PERMISSION_MODE` env var per process; never modifies user config.
pub struct DshAdapter {
    manual_path: Option<String>,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    sessions_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
}

impl DshAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self {
            manual_path,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            sessions_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        sessions_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_path: None,
            spawner,
            fake_exe: Some(fake_exe),
            sessions_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    fn sessions_root(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.sessions_dir_override {
            return Some(custom.clone());
        }
        dirs::home_dir().map(|h| h.join(".dsh").join("sessions"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        locate_binary("dsh", self.manual_path.as_deref(), env)
    }

    fn discover_session_files(&self, cwd_filter: Option<&Path>) -> Vec<(String, PathBuf)> {
        let Some(root) = self.sessions_root() else {
            return Vec::new();
        };
        let mut results = Vec::new();
        let cwd_dirs: Vec<PathBuf> = if let Some(cwd) = cwd_filter {
            vec![root.join(encode_dash_cwd_dir(cwd))]
        } else {
            std::fs::read_dir(&root)
                .ok()
                .map(|rd| {
                    rd.flatten()
                        .map(|e| e.path())
                        .filter(|p| p.is_dir())
                        .collect()
                })
                .unwrap_or_default()
        };

        for cwd_dir in cwd_dirs {
            let Ok(sess_dirs) = std::fs::read_dir(&cwd_dir) else {
                continue;
            };
            for entry in sess_dirs.flatten() {
                let p = entry.path();
                if p.is_dir()
                    && let Some(sid) = p.file_name().and_then(|s| s.to_str())
                {
                    for candidate in [
                        "session.v4.jsonl.zstd",
                        "session.v4.jsonl.zst",
                        "session.v4.jsonl",
                    ] {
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

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        self.discover_session_files(None)
            .into_iter()
            .find(|(id, _)| id == native_id)
            .map(|(_, p)| p)
    }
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
        ProbeResult {
            id: HarnessId::Dsh,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: dsh_capabilities(modes),
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        if q.archived {
            return Ok(Page {
                items: Vec::new(),
                next: None,
            });
        }
        let mut metas = Vec::new();
        for (sid, path) in self.discover_session_files(q.cwd.as_deref()) {
            if let Some(meta) = parse_dsh_session_meta(&sid, &path) {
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

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        if spec.fork {
            return Err(AdapterError::Unsupported("fork".to_string()));
        }
        if let Some(ref sid) = spec.native_id
            && let Some(path) = self.find_session_file(sid)
            && is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
            && !self.active_sessions.lock().unwrap().contains(sid)
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }

        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let (preset, norm) =
            map_dsh_preset(spec.config.mode.as_deref().unwrap_or("workspace-write"));

        let io = self
            .spawner
            .spawn(SpawnRequest {
                program: exe,
                args: vec!["--profile".to_string(), "acp".to_string()],
                cwd: spec.cwd.clone(),
                env,
                extra_env: vec![("DSH_PERMISSION_MODE".to_string(), preset.to_string())],
            })
            .await?;

        let (rpc, mut incoming_rx) = JsonRpcClient::start(io);
        let route = Arc::new(AcpSessionRoute::new(sink));

        let route_loop = Arc::clone(&route);
        tokio::spawn(async move {
            while let Some(msg) = incoming_rx.recv().await {
                match msg {
                    IncomingJsonRpc::Notification { method, params } => {
                        if method == "session/update" {
                            handle_acp_session_update(&route_loop, &params);
                        }
                    }
                    IncomingJsonRpc::ServerRequest { id, method, params } => {
                        if method == "session/request_permission" {
                            handle_acp_permission_request(&route_loop, id, &params);
                        }
                    }
                    IncomingJsonRpc::Exited { stderr_tail } => {
                        if !stderr_tail.trim().is_empty() {
                            let code_str = match classify_harness_error(&stderr_tail) {
                                AdapterError::NotLoggedIn => "HARNESS_NOT_LOGGED_IN",
                                _ => "HARNESS_CRASHED",
                            };
                            let _ = route_loop.sink.send(AdapterEvent::Notice {
                                turn_id: route_loop.active_turn_id(),
                                level: NoticeLevel::Error,
                                code: NoticeCode::HarnessError,
                                data: Some(json!({ "code": code_str, "stderr": stderr_tail })),
                            });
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

        let res = if let Some(ref sid) = spec.native_id {
            rpc.request(
                "session/resume",
                json!({
                    "sessionId": sid,
                    "cwd": spec.cwd.to_string_lossy(),
                    "mcpServers": [],
                }),
            )
            .await?
        } else {
            rpc.request(
                "session/new",
                json!({
                    "cwd": spec.cwd.to_string_lossy(),
                    "mcpServers": [],
                }),
            )
            .await?
        };

        let session_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .or(spec.native_id.as_deref())
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("dsh session/new missing sessionId".into()))?;

        if let Some(ref model) = spec.config.model {
            let _ = rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "model", "value": model }),
                )
                .await;
        }
        if let Some(ref effort) = spec.config.effort {
            let _ = rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "reasoning_effort", "value": effort }),
                )
                .await;
        }

        self.active_sessions
            .lock()
            .unwrap()
            .insert(session_id.clone());

        Ok(Box::new(DshSession {
            native_id: session_id,
            rpc,
            route,
            active_sessions: Arc::clone(&self.active_sessions),
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: preset.to_string(),
                norm,
                fast: None,
            },
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let mut out = Vec::new();
        for (sid, path) in self.discover_session_files(None) {
            if is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
                && !active_set.contains(&sid)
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
        let (tx, mut rx) = oneshot::channel();
        tokio::spawn(async move {
            let mut seen = HashSet::new();
            loop {
                if let Ok(items) = parse_dsh_history_items(&path, &owned_id) {
                    for item in items {
                        if seen.insert(item.id.clone()) {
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

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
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

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Err(AdapterError::Unsupported("oneshot".to_string()))
    }
}

struct DshSession {
    native_id: String,
    rpc: Arc<JsonRpcClient>,
    route: Arc<AcpSessionRoute>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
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
        // DSH images capability is `route` (resource_link to staged path)
        for (blob, path) in &input.attachment_paths {
            prompt_blocks.push(json!({
                "type": "resource_link",
                "uri": format!("file://{}", path.to_string_lossy()),
                "mimeType": blob.mime,
                "name": blob.name.clone().unwrap_or_else(|| blob.id.clone()),
            }));
        }

        let rpc = Arc::clone(&self.rpc);
        let route = Arc::clone(&self.route);
        let sid = self.native_id.clone();
        let tid = turn_id.clone();
        tokio::spawn(async move {
            let res = rpc
                .request(
                    "session/prompt",
                    json!({
                        "sessionId": sid,
                        "prompt": prompt_blocks,
                    }),
                )
                .await;
            route.flush_streams();
            let status = match res {
                Ok(v) => match v.get("stopReason").and_then(Value::as_str) {
                    Some("cancelled") => TurnStatus::Interrupted,
                    Some("error") => TurnStatus::Failed,
                    _ => TurnStatus::Completed,
                },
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
        self.rpc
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

        self.rpc.respond_ok(pending.rpc_id, response).await?;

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
            let _ = self
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "model", "value": model }),
                )
                .await;
            self.config.model = Some(model);
        }
        if let Some(effort) = patch.effort {
            let _ = self
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "reasoning_effort", "value": effort }),
                )
                .await;
            self.config.effort = Some(effort);
        }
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
        let _ = self
            .rpc
            .request("session/close", json!({ "sessionId": self.native_id }))
            .await;
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        self.rpc.shutdown().await;
        Ok(())
    }
}

fn parse_dsh_session_meta(native_id: &str, path: &Path) -> Option<NativeSessionMeta> {
    let entries = read_jsonl_or_zstd(path).ok()?;
    let mut cwd = None;
    let mut title = None;
    let mut turns = 0u32;

    for v in &entries {
        if cwd.is_none()
            && let Some(c) = v.get("cwd").and_then(Value::as_str)
        {
            cwd = Some(PathBuf::from(c));
        }
        let kind = v
            .get("kind")
            .or_else(|| v.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if kind == "user/message" && is_real_dsh_user_message(v) {
            turns += 1;
            if title.is_none() {
                title = extract_dsh_text(v)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.chars().take(60).collect());
            }
        }
    }

    let mtime_ms = std::fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or_else(now_ms);

    Some(NativeSessionMeta {
        native_id: native_id.to_string(),
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at: mtime_ms,
        updated_at: mtime_ms,
        turn_count: turns,
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "workspace-write".to_string(),
            norm: NormMode::AutoEdit,
            fast: None,
        },
        archived: false,
    })
}

fn is_real_dsh_user_message(v: &Value) -> bool {
    match v
        .get("source")
        .and_then(|s| s.get("kind"))
        .and_then(Value::as_str)
    {
        None | Some("user") => true,
        Some(_) => false,
    }
}

fn extract_dsh_text(v: &Value) -> Option<String> {
    v.get("text")
        .or_else(|| v.get("content"))
        .or_else(|| v.get("payload").and_then(|p| p.get("text")))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

/// Parses DSH v4 JSONL / concatenated-frame `.v4.jsonl.zstd` logs into unified Items (04-adapters.md section 6.3).
pub fn parse_dsh_history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let entries = read_jsonl_or_zstd(path)?;
    let mut items = Vec::new();
    let mut seq = 0u64;
    let mut turn_idx = 0u32;

    for (idx, v) in entries.iter().enumerate() {
        let ts = v.get("ts").and_then(Value::as_i64).unwrap_or_else(now_ms);

        // Handle DSH compaction surface replacement (`surfaceOp: { op: "replace" }`)
        if v.get("surfaceOp")
            .and_then(|s| s.get("op"))
            .and_then(Value::as_str)
            == Some("replace")
        {
            seq += 1;
            items.push(Item {
                id: stable_id("dsh", &format!("{native_id}:{idx}:compact")),
                turn: format!("turn_{}", turn_idx.max(1)),
                seq,
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Notice {
                    level: NoticeLevel::Info,
                    code: NoticeCode::Compacted,
                    data: v.get("summary").cloned(),
                },
            });
            continue;
        }

        let kind = v
            .get("kind")
            .or_else(|| v.get("type"))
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
                    items.push(Item {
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
                    });
                }
            }
            "assistant/message" => {
                if let Some(reasoning) = v.get("reasoning").and_then(Value::as_str)
                    && !reasoning.is_empty()
                {
                    seq += 1;
                    items.push(Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:r")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Reasoning {
                            text: reasoning.to_string(),
                        },
                    });
                }
                if let Some(text) = extract_dsh_text(v)
                    && !text.is_empty()
                {
                    seq += 1;
                    items.push(Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:a")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Assistant { text },
                    });
                }
            }
            "tool/call" => {
                let name = v
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string();
                let class = classify_tool(&name, None);
                let target = v
                    .get("target")
                    .or_else(|| {
                        v.get("arguments")
                            .and_then(|a| a.get("command").or_else(|| a.get("path")))
                    })
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                seq += 1;
                items.push(Item {
                    id: stable_id("dsh", &format!("{native_id}:{idx}:t")),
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
                        output: v.get("output").and_then(Value::as_str).map(|s| ToolOutput {
                            text: s.to_string(),
                            truncated: false,
                            blob: None,
                        }),
                        stats: None,
                        images: None,
                    },
                });
                if matches!(name.as_str(), "edit" | "write" | "apply_patch") && !target.is_empty() {
                    seq += 1;
                    items.push(Item {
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
                    });
                }
            }
            "todo/write" => {
                if let Some(arr) = v.get("todos").and_then(Value::as_array) {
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
                    items.push(Item {
                        id: stable_id("dsh", &format!("{native_id}:{idx}:todo")),
                        turn: format!("turn_{}", turn_idx.max(1)),
                        seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Todo { items: todos },
                    });
                }
            }
            "plan/mode" => {
                let md = extract_dsh_text(v).unwrap_or_default();
                seq += 1;
                items.push(Item {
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
                });
            }
            "subagent/descriptor" => {
                let aid = v
                    .get("agentId")
                    .and_then(Value::as_str)
                    .unwrap_or("sub")
                    .to_string();
                let name = v
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("subagent")
                    .to_string();
                seq += 1;
                items.push(Item {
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
                        summary: v
                            .get("summary")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        tools: 0,
                        started_at: ts,
                        ended_at: Some(ts),
                    },
                });
            }
            "approval/asked" | "approval/decided" => {
                let apr_id = v
                    .get("approvalId")
                    .and_then(Value::as_str)
                    .unwrap_or("apr")
                    .to_string();
                let state = match v.get("decision").and_then(Value::as_str) {
                    Some("allow") | Some("allowed") => ApprovalState::Allowed,
                    Some("deny") | Some("denied") => ApprovalState::Denied,
                    _ => ApprovalState::Pending,
                };
                seq += 1;
                items.push(Item {
                    id: stable_id("dsh", &format!("{native_id}:{idx}:apr")),
                    turn: format!("turn_{}", turn_idx.max(1)),
                    seq,
                    ts,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Approval {
                        approval_id: apr_id,
                        akind: ApprovalKind::Command,
                        title: v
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
                });
            }
            _ => {}
        }
    }

    Ok(items)
}
