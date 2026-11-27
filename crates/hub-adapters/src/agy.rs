use crate::classify::classify_tool;
use crate::common::{
    IncomingJsonRpc, JsonRpcClient, ProcessSpawner, RealProcessSpawner, SpawnRequest,
    classify_harness_error, locate_binary, make_id, now_ms, probe_binary_version,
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
    ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvState, HarnessId, HarnessState,
    ImageCap, Item, ItemPayload, ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode,
    NoticeCode, NoticeLevel, Quota, QuotaState, ReadCap, RewindCap, SessionConfig, SessionUsage,
    StreamingCap, TodoEntry, TodoItemState, ToolOutput, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as AsyncMutex;

pub fn agy_capabilities() -> Capabilities {
    let mut reasons = BTreeMap::new();
    reasons.insert("spectate".to_string(), "cap.agy.no_public_log".to_string());
    reasons.insert(
        "quotaWindows".to_string(),
        "cap.agy.private_quota".to_string(),
    );
    reasons.insert("steer".to_string(), "cap.acp.no_steer".to_string());

    Capabilities {
        streaming: StreamingCap::Full,
        approvals: ApprovalCap::Bool(true),
        questions: ApprovalCap::Bool(false),
        modes: vec![
            ModeInfo {
                id: "plan".to_string(),
                norm: NormMode::Plan,
                rank: 0,
                label_key: "mode.plan".to_string(),
            },
            ModeInfo {
                id: "default".to_string(),
                norm: NormMode::Ask,
                rank: 1,
                label_key: "mode.ask".to_string(),
            },
            ModeInfo {
                id: "accept-edits".to_string(),
                norm: NormMode::AutoEdit,
                rank: 2,
                label_key: "mode.auto_edit".to_string(),
            },
            ModeInfo {
                id: "auto".to_string(),
                norm: NormMode::Other,
                rank: 2,
                label_key: "mode.auto".to_string(),
            },
        ],
        mode_switch: true,
        fast: false,
        steer: false,
        interrupt: true,
        fork: false,
        compact: false,
        rename: false,
        native_queue: NativeQueueCap::Bool(false),
        subagents: ReadCap::Bool(false),
        computer: ComputerCap::Bool(false),
        plan: true,
        todo: true,
        background: ReadCap::Bool(false),
        env: EnvCapabilities {
            skills: false,
            plugins: false,
            mcp: false,
            commands: true,
        },
        rewind_conversation: RewindCap::Bool(false),
        quota_windows: false,
        usage: UsageCap::Bool(true),
        spectate: false,
        images: ImageCap::Bool(true),
        files: true,
        reasons,
    }
}

fn map_agy_mode(mode: &str) -> (&'static str, NormMode) {
    match mode {
        "plan" | "read_only" => ("plan", NormMode::Plan),
        "default" | "ask" => ("default", NormMode::Ask),
        "auto" => ("auto", NormMode::Other),
        _ => ("accept-edits", NormMode::AutoEdit),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PendingAcpPermission {
    pub rpc_id: Value,
    pub item_id: String,
    pub option_map: Vec<(ApprovalOption, String)>,
}

pub(crate) struct AcpStreamBuf {
    pub item_id: String,
    pub seq: u64,
    pub text: String,
    pub off: usize,
}

pub(crate) struct AcpSessionRoute {
    pub sink: EventSink,
    pub seq: AtomicU64,
    pub turn_index: AtomicU64,
    pub current_turn: Mutex<Option<String>>,
    pub active_assistant: Mutex<Option<AcpStreamBuf>>,
    pub active_thought: Mutex<Option<AcpStreamBuf>>,
    pub active_tools: Mutex<HashMap<String, Item>>,
    pub pending_permissions: Mutex<HashMap<String, PendingAcpPermission>>,
    pub last_env: Mutex<EnvState>,
}

impl AcpSessionRoute {
    pub fn new(sink: EventSink) -> Self {
        Self {
            sink,
            seq: AtomicU64::new(0),
            turn_index: AtomicU64::new(0),
            current_turn: Mutex::new(None),
            active_assistant: Mutex::new(None),
            active_thought: Mutex::new(None),
            active_tools: Mutex::new(HashMap::new()),
            pending_permissions: Mutex::new(HashMap::new()),
            last_env: Mutex::new(EnvState::default()),
        }
    }

    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn active_turn_id(&self) -> String {
        self.current_turn
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "turn_1".to_string())
    }

    pub fn flush_streams(&self) {
        let turn_id = self.active_turn_id();
        if let Some(buf) = self.active_thought.lock().unwrap().take() {
            let _ = self.sink.send(AdapterEvent::ItemCompleted {
                item: Item {
                    id: buf.item_id,
                    turn: turn_id.clone(),
                    seq: buf.seq,
                    ts: now_ms(),
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Reasoning { text: buf.text },
                },
            });
        }
        if let Some(buf) = self.active_assistant.lock().unwrap().take() {
            let _ = self.sink.send(AdapterEvent::ItemCompleted {
                item: Item {
                    id: buf.item_id,
                    turn: turn_id,
                    seq: buf.seq,
                    ts: now_ms(),
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Assistant { text: buf.text },
                },
            });
        }
    }
}

/// Shared ACP `session/update` notification handler used by both Agy and DSH.
pub(crate) fn handle_acp_session_update(route: &AcpSessionRoute, params: &Value) {
    let Some(upd) = params.get("update") else {
        return;
    };
    let kind = upd
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    let turn_id = route.active_turn_id();

    match kind {
        "agent_message_chunk" => {
            if let Some(text) = extract_acp_content_text(upd.get("content"))
                && !text.is_empty()
            {
                let mut guard = route.active_assistant.lock().unwrap();
                let buf = guard.get_or_insert_with(|| {
                    let item_id = make_id("it");
                    let seq = route.next_seq();
                    let _ = route.sink.send(AdapterEvent::ItemStarted {
                        item: Item {
                            id: item_id.clone(),
                            turn: turn_id.clone(),
                            seq,
                            ts: now_ms(),
                            status: ItemStatus::Running,
                            agent: None,
                            payload: ItemPayload::Assistant {
                                text: String::new(),
                            },
                        },
                    });
                    AcpStreamBuf {
                        item_id,
                        seq,
                        text: String::new(),
                        off: 0,
                    }
                });
                let off = buf.off;
                buf.off += text.chars().count();
                buf.text.push_str(&text);
                let _ = route.sink.send(AdapterEvent::ItemDelta {
                    id: buf.item_id.clone(),
                    off,
                    text,
                });
            }
        }
        "agent_thought_chunk" => {
            if let Some(text) = extract_acp_content_text(upd.get("content"))
                && !text.is_empty()
            {
                let mut guard = route.active_thought.lock().unwrap();
                let buf = guard.get_or_insert_with(|| {
                    let item_id = make_id("it");
                    let seq = route.next_seq();
                    let _ = route.sink.send(AdapterEvent::ItemStarted {
                        item: Item {
                            id: item_id.clone(),
                            turn: turn_id.clone(),
                            seq,
                            ts: now_ms(),
                            status: ItemStatus::Running,
                            agent: None,
                            payload: ItemPayload::Reasoning {
                                text: String::new(),
                            },
                        },
                    });
                    AcpStreamBuf {
                        item_id,
                        seq,
                        text: String::new(),
                        off: 0,
                    }
                });
                let off = buf.off;
                buf.off += text.chars().count();
                buf.text.push_str(&text);
                let _ = route.sink.send(AdapterEvent::ItemDelta {
                    id: buf.item_id.clone(),
                    off,
                    text,
                });
            }
        }
        "tool_call" => {
            route.flush_streams();
            let call_id = upd
                .get("toolCallId")
                .and_then(Value::as_str)
                .map(ToString::to_string)
                .unwrap_or_else(|| make_id("tool"));
            let title = upd
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let raw_kind = upd.get("kind").and_then(Value::as_str).unwrap_or(&title);
            let class = classify_tool(raw_kind, Some(&title));
            let item = Item {
                id: call_id.clone(),
                turn: turn_id,
                seq: route.next_seq(),
                ts: now_ms(),
                status: ItemStatus::Running,
                agent: None,
                payload: ItemPayload::Tool {
                    category: class.category,
                    name: raw_kind.to_string(),
                    verb_key: class.verb_key.to_string(),
                    target: title,
                    output: None,
                    stats: None,
                    images: None,
                },
            };
            route
                .active_tools
                .lock()
                .unwrap()
                .insert(call_id, item.clone());
            let _ = route.sink.send(AdapterEvent::ItemStarted { item });
        }
        "tool_call_update" => {
            let call_id = upd.get("toolCallId").and_then(Value::as_str).unwrap_or("");
            let status_str = upd.get("status").and_then(Value::as_str).unwrap_or("");
            let finished = matches!(status_str, "completed" | "failed" | "cancelled");

            let out_text = upd
                .get("content")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|c| {
                            c.get("content")
                                .and_then(|inner| inner.get("text"))
                                .or_else(|| c.get("text"))
                                .and_then(Value::as_str)
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .unwrap_or_default();

            let mut tools = route.active_tools.lock().unwrap();
            if let Some(mut item) = if finished {
                tools.remove(call_id)
            } else {
                tools.get(call_id).cloned()
            } {
                item.status = match status_str {
                    "failed" => ItemStatus::Failed,
                    "cancelled" => ItemStatus::Cancelled,
                    "completed" => ItemStatus::Done,
                    _ => ItemStatus::Running,
                };
                if !out_text.is_empty()
                    && let ItemPayload::Tool { ref mut output, .. } = item.payload
                {
                    *output = Some(ToolOutput {
                        text: out_text,
                        truncated: false,
                        blob: None,
                    });
                }
                if finished {
                    let _ = route.sink.send(AdapterEvent::ItemCompleted { item });
                } else {
                    let _ = route.sink.send(AdapterEvent::ItemUpdated {
                        id: item.id.clone(),
                        patch: json!({ "status": item.status }),
                    });
                }
            }

            // Emit Change items if ACP content carries file diffs
            if finished && let Some(arr) = upd.get("content").and_then(Value::as_array) {
                for (i, c) in arr.iter().enumerate() {
                    if c.get("type").and_then(Value::as_str) == Some("diff")
                        && let Some(path) = c.get("path").and_then(Value::as_str)
                    {
                        let _ = route.sink.send(AdapterEvent::ItemCompleted {
                            item: Item {
                                id: format!("chg_{call_id}_{i}"),
                                turn: turn_id.clone(),
                                seq: route.next_seq(),
                                ts: now_ms(),
                                status: ItemStatus::Done,
                                agent: None,
                                payload: ItemPayload::Change {
                                    path: path.to_string(),
                                    op: ChangeOp::Modify,
                                    added: 1,
                                    removed: 0,
                                },
                            },
                        });
                    }
                }
            }
        }
        "plan" => {
            if let Some(entries) = upd.get("entries").and_then(Value::as_array) {
                let todos: Vec<TodoEntry> = entries
                    .iter()
                    .filter_map(|e| {
                        let text = e.get("content").and_then(Value::as_str)?.to_string();
                        let state = match e.get("status").and_then(Value::as_str) {
                            Some("completed") => TodoItemState::Done,
                            Some("in_progress") => TodoItemState::Active,
                            _ => TodoItemState::Pending,
                        };
                        Some(TodoEntry { text, state })
                    })
                    .collect();
                let _ = route.sink.send(AdapterEvent::ItemCompleted {
                    item: Item {
                        id: format!("todo_{turn_id}"),
                        turn: turn_id,
                        seq: route.next_seq(),
                        ts: now_ms(),
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Todo { items: todos },
                    },
                });
            }
        }
        "available_commands_update" => {
            if let Some(arr) = upd.get("availableCommands").and_then(Value::as_array) {
                let cmds: Vec<EnvCommand> = arr
                    .iter()
                    .filter_map(|c| {
                        let name = c.get("name").and_then(Value::as_str)?;
                        Some(EnvCommand {
                            name: if name.starts_with('/') {
                                name.to_string()
                            } else {
                                format!("/{name}")
                            },
                            desc: c
                                .get("description")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            source: EnvCommandSource::Builtin,
                        })
                    })
                    .collect();
                let env = EnvState {
                    commands: cmds,
                    ..EnvState::default()
                };
                *route.last_env.lock().unwrap() = env.clone();
                let _ = route.sink.send(AdapterEvent::EnvChanged { env });
            }
        }
        "usage_update" => {
            let used = upd.get("used").and_then(Value::as_u64).unwrap_or(0);
            let size = upd.get("size").and_then(Value::as_u64).unwrap_or(200_000);
            let cost = upd
                .get("cost")
                .and_then(|c| c.get("amount"))
                .and_then(Value::as_f64);
            let _ = route.sink.send(AdapterEvent::UsageUpdated {
                usage: SessionUsage {
                    context_used: used,
                    context_window: size,
                    cost_usd: cost,
                    tokens: Some(used),
                },
            });
        }
        "current_mode_update" => {
            if let Some(mode_id) = upd.get("currentModeId").and_then(Value::as_str) {
                let (_, norm) = map_agy_mode(mode_id);
                let _ = route.sink.send(AdapterEvent::ConfigChanged {
                    config: SessionConfig {
                        model: None,
                        effort: None,
                        mode: mode_id.to_string(),
                        norm,
                        fast: None,
                    },
                });
            }
        }
        "session_info_update" => {
            if let Some(title) = upd.get("title").and_then(Value::as_str) {
                let _ = route.sink.send(AdapterEvent::TitleChanged {
                    title: title.to_string(),
                });
            }
        }
        _ => {}
    }
}

/// Shared ACP `session/request_permission` handler used by Agy and DSH.
pub(crate) fn handle_acp_permission_request(
    route: &AcpSessionRoute,
    rpc_id: Value,
    params: &Value,
) {
    let approval_id = make_id("apr");
    let item_id = make_id("it");
    let turn_id = route.active_turn_id();

    let tool_call = params.get("toolCall").unwrap_or(params);
    let title = tool_call
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("Approve action")
        .to_string();
    let kind_str = tool_call.get("kind").and_then(Value::as_str).unwrap_or("");
    let akind = match kind_str {
        "execute" => ApprovalKind::Command,
        "edit" | "delete" => ApprovalKind::Change,
        _ => ApprovalKind::Permission,
    };

    let mut option_map: Vec<(ApprovalOption, String)> = Vec::new();
    let mut options = Vec::new();
    if let Some(arr) = params.get("options").and_then(Value::as_array) {
        for opt in arr {
            let Some(opt_id) = opt.get("optionId").and_then(Value::as_str) else {
                continue;
            };
            let okind = opt.get("kind").and_then(Value::as_str).unwrap_or("");
            let mapped = match okind {
                "allow_once" => Some(ApprovalOption::Allow),
                "allow_always" => Some(ApprovalOption::AllowTurn),
                "reject_once" | "reject_always" => Some(ApprovalOption::Deny),
                _ => None,
            };
            if let Some(m) = mapped
                && !option_map.iter().any(|(existing, _)| *existing == m)
            {
                option_map.push((m, opt_id.to_string()));
                options.push(m);
            }
        }
    }
    if options.is_empty() {
        options = vec![ApprovalOption::Deny, ApprovalOption::Allow];
    }

    route.pending_permissions.lock().unwrap().insert(
        approval_id.clone(),
        PendingAcpPermission {
            rpc_id,
            item_id: item_id.clone(),
            option_map,
        },
    );

    let _ = route.sink.send(AdapterEvent::ApprovalRequested {
        item_id,
        turn_id,
        approval_id,
        akind,
        title: title.clone(),
        body: title,
        preview: None,
        options,
    });
}

fn extract_acp_content_text(val: Option<&Value>) -> Option<String> {
    let v = val?;
    if let Some(s) = v.get("text").and_then(Value::as_str) {
        return Some(s.to_string());
    }
    if let Some(s) = v.as_str() {
        return Some(s.to_string());
    }
    None
}

struct AgyDaemon {
    rpc: Arc<JsonRpcClient>,
    routes: Arc<Mutex<HashMap<String, Arc<AcpSessionRoute>>>>,
}

impl AgyDaemon {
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

/// Antigravity CLI (`agy`) adapter using ACP JSON-RPC 2.0 (`agy acp --stdio`, 04-adapters.md section 5).
pub struct AgyAdapter {
    manual_path: Option<String>,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    presence_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    daemon: Arc<AsyncMutex<Option<Arc<AgyDaemon>>>>,
}

impl AgyAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self {
            manual_path,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            presence_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        presence_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_path: None,
            spawner,
            fake_exe: Some(fake_exe),
            presence_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
        }
    }

    fn presence_dir(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.presence_dir_override {
            return Some(custom.clone());
        }
        dirs::home_dir().map(|h| {
            h.join(".gemini")
                .join("antigravity-cli")
                .join("conversations")
                .join("presence")
        })
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        locate_binary("agy", self.manual_path.as_deref(), env)
    }

    async fn ensure_daemon(&self, cwd: &Path) -> AdapterResult<Arc<AgyDaemon>> {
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
                args: vec!["acp".to_string(), "--stdio".to_string()],
                cwd: cwd.to_path_buf(),
                env,
                extra_env: Vec::new(),
            })
            .await?;

        let (rpc, mut incoming_rx) = JsonRpcClient::start(io);
        let daemon = Arc::new(AgyDaemon {
            rpc: Arc::clone(&rpc),
            routes: Arc::new(Mutex::new(HashMap::new())),
        });

        let daemon_loop = Arc::clone(&daemon);
        let daemon_slot = Arc::clone(&self.daemon);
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
                        *daemon_slot.lock().await = None;
                        break;
                    }
                }
            }
        });

        // ACP initialize handshake with fs/terminal disabled so agy uses its native tools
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

        *guard = Some(Arc::clone(&daemon));
        Ok(daemon)
    }

    fn is_presence_locked(&self, native_id: &str) -> bool {
        let Some(dir) = self.presence_dir() else {
            return false;
        };
        dir.join(format!("{native_id}.lock")).exists()
    }
}

#[async_trait]
impl HarnessAdapter for AgyAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Agy
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        if let Some(ref fake) = self.fake_exe {
            return ProbeResult {
                id: HarnessId::Agy,
                installed: true,
                executable: Some(fake.clone()),
                version: Some("1.5.16".to_string()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: agy_capabilities(),
                models: Vec::new(),
            };
        }

        let Some(exe) = self.resolve_exe(env) else {
            return ProbeResult {
                id: HarnessId::Agy,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps: agy_capabilities(),
                models: Vec::new(),
            };
        };

        let version = probe_binary_version(&exe, env).await;
        ProbeResult {
            id: HarnessId::Agy,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: agy_capabilities(),
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        let Some(daemon) = self.daemon.lock().await.clone() else {
            return Ok(Page {
                items: Vec::new(),
                next: None,
            });
        };
        let mut params = json!({});
        if let Some(ref cwd) = q.cwd {
            params["cwd"] = Value::String(cwd.to_string_lossy().into_owned());
        }
        let res = daemon.rpc.request("session/list", params).await?;
        let mut items = Vec::new();
        if let Some(arr) = res.get("sessions").and_then(Value::as_array) {
            for s in arr {
                if let Some(id) = s.get("sessionId").and_then(Value::as_str) {
                    let now = now_ms();
                    items.push(NativeSessionMeta {
                        native_id: id.to_string(),
                        cwd: PathBuf::from(s.get("cwd").and_then(Value::as_str).unwrap_or(".")),
                        title: s
                            .get("title")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        created_at: now,
                        updated_at: now,
                        turn_count: 0,
                        config: SessionConfig {
                            model: None,
                            effort: None,
                            mode: "accept-edits".to_string(),
                            norm: NormMode::AutoEdit,
                            fast: None,
                        },
                        archived: false,
                    });
                }
            }
        }
        Ok(Page { items, next: None })
    }

    async fn read_history(&self, _native_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        if spec.fork {
            return Err(AdapterError::Unsupported("fork".to_string()));
        }
        if let Some(ref id) = spec.native_id
            && self.is_presence_locked(id)
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }

        let daemon = self.ensure_daemon(&spec.cwd).await?;
        let (mode_id, norm) = map_agy_mode(spec.config.mode.as_deref().unwrap_or("accept-edits"));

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

        let session_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .or(spec.native_id.as_deref())
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("agy session/new missing sessionId".into()))?;

        let route = Arc::new(AcpSessionRoute::new(sink));
        daemon
            .routes
            .lock()
            .unwrap()
            .insert(session_id.clone(), Arc::clone(&route));

        // Apply requested mode/model if provided
        let _ = daemon
            .rpc
            .request(
                "session/set_mode",
                json!({ "sessionId": session_id, "modeId": mode_id }),
            )
            .await;

        if let Some(ref model) = spec.config.model {
            let _ = daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "model", "value": model }),
                )
                .await;
        }

        Ok(Box::new(AgySession {
            native_id: session_id,
            daemon,
            route,
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: mode_id.to_string(),
                norm,
                fast: None,
            },
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let Some(dir) = self.presence_dir() else {
            return Ok(Vec::new());
        };
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Ok(Vec::new());
        };
        let mut active = Vec::new();
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) == Some("lock")
                && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
            {
                active.push(ExternalActivity {
                    native_id: stem.to_string(),
                    pid: None,
                    busy: true,
                });
            }
        }
        Ok(active)
    }

    async fn spectate(&self, _native_id: &str, _sink: EventSink) -> AdapterResult<SpectateHandle> {
        Err(AdapterError::Unsupported("spectate".to_string()))
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        Ok(Vec::new())
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Agy,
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

struct AgySession {
    native_id: String,
    daemon: Arc<AgyDaemon>,
    route: Arc<AcpSessionRoute>,
    config: SessionConfig,
}

#[async_trait]
impl LiveSession for AgySession {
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
            }
        }

        // Run ACP session/prompt asynchronously so updates & permission requests flow concurrently.
        let rpc = Arc::clone(&self.daemon.rpc);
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
        if let Some(mode) = patch.mode {
            let (mode_id, norm) = map_agy_mode(&mode);
            self.daemon
                .rpc
                .request(
                    "session/set_mode",
                    json!({ "sessionId": self.native_id, "modeId": mode_id }),
                )
                .await?;
            self.config.mode = mode_id.to_string();
            self.config.norm = norm;
        }
        if let Some(model) = patch.model {
            let _ = self
                .daemon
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
                .daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "thought_level", "value": effort }),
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
            .daemon
            .rpc
            .request("session/close", json!({ "sessionId": self.native_id }))
            .await;
        self.daemon.routes.lock().unwrap().remove(&self.native_id);
        Ok(())
    }
}
