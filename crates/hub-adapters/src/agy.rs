use crate::agy_local;
use crate::classify::classify_tool;
use crate::common::{
    IncomingJsonRpc, IncrementalJsonlCursor, InlineSupport, JsonRpcClient, ProcessSpawner,
    ProgramStamp, ReadyAttachment, RealProcessSpawner, RpcFailure, SpawnRequest,
    VERSION_PROBE_TIMEOUT, edit_line_counts, exit_notice_data, exit_reason, file_uri,
    global_downgrade_cache, locate_binary, make_id, now_ms, probe_binary_version, program_stamp,
    read_attachments, run_cli_oneshot, text_with_file_paths, turn_failure_data,
};
use crate::watch::spawn_watch;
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
    ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvState, HarnessId, HarnessState,
    ImageCap, Item, ItemPayload, ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode,
    NoticeCode, NoticeLevel, Quota, QuotaState, QuotaWindow, QuotaWindowKind, ReadCap, RewindCap,
    SessionConfig, SessionUsage, StreamingCap, TodoEntry, TodoItemState, ToolCategory, ToolOutput,
    TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::process::Command;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

pub fn agy_capabilities() -> Capabilities {
    let mut reasons = BTreeMap::new();
    reasons.insert(
        "subagents".to_string(),
        "cap.agy.subagents_read_only".to_string(),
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
        subagents: ReadCap::Read,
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
        quota_windows: true,
        usage: UsageCap::Bool(true),
        spectate: true,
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
    /// The turn updates are shown under; stays after the turn ended.
    pub current_turn: Mutex<Option<String>>,
    /// The turn that still has to end. Whoever takes it reports the end.
    open_turn: Mutex<Option<String>>,
    /// The user stopped the turn: ACP wants every permission still asked for it answered with
    /// `cancelled`.
    stopping: AtomicBool,
    pub current_config: Mutex<SessionConfig>,
    pub active_assistant: Mutex<Option<AcpStreamBuf>>,
    pub active_thought: Mutex<Option<AcpStreamBuf>>,
    pub active_tools: Mutex<HashMap<String, Item>>,
    pub pending_permissions: Mutex<HashMap<String, PendingAcpPermission>>,
    pub last_env: Mutex<EnvState>,
    pub shared_models: Option<Arc<Mutex<Vec<ModelInfo>>>>,
    pub shared_env: Option<Arc<Mutex<EnvState>>>,
}

impl AcpSessionRoute {
    pub fn new(sink: EventSink, initial_config: SessionConfig) -> Self {
        Self {
            sink,
            seq: AtomicU64::new(0),
            turn_index: AtomicU64::new(0),
            current_turn: Mutex::new(None),
            open_turn: Mutex::new(None),
            stopping: AtomicBool::new(false),
            current_config: Mutex::new(initial_config),
            active_assistant: Mutex::new(None),
            active_thought: Mutex::new(None),
            active_tools: Mutex::new(HashMap::new()),
            pending_permissions: Mutex::new(HashMap::new()),
            last_env: Mutex::new(EnvState::default()),
            shared_models: None,
            shared_env: None,
        }
    }

    pub fn with_shared_caches(
        mut self,
        shared_models: Arc<Mutex<Vec<ModelInfo>>>,
        shared_env: Arc<Mutex<EnvState>>,
    ) -> Self {
        self.shared_models = Some(shared_models);
        self.shared_env = Some(shared_env);
        self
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

    /// Opens a turn and shows the user's message in it.
    fn begin_turn(&self, input: &UserInput) -> String {
        let turn_id = make_id("turn");
        let ts = now_ms();
        *self.current_turn.lock().unwrap() = Some(turn_id.clone());
        *self.open_turn.lock().unwrap() = Some(turn_id.clone());
        self.stopping.store(false, Ordering::SeqCst);
        let _ = self.sink.send(AdapterEvent::TurnStarted {
            turn_id: turn_id.clone(),
            index: self.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1,
            started_at: ts,
        });
        let user_item = Item {
            id: make_id("it"),
            turn: turn_id.clone(),
            seq: self.next_seq(),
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
        let _ = self.sink.send(AdapterEvent::ItemStarted {
            item: user_item.clone(),
        });
        let _ = self
            .sink
            .send(AdapterEvent::ItemCompleted { item: user_item });
        turn_id
    }

    /// Ends the turn with the outcome of its `session/prompt`.
    fn finish_prompt(&self, turn_id: &str, outcome: Result<Value, RpcFailure>) {
        // The process is gone: `daemon_exited` says so, once for the whole session.
        if matches!(outcome, Err(RpcFailure::Exited { .. })) {
            return;
        }
        self.flush_streams();
        {
            let mut open = self.open_turn.lock().unwrap();
            if open.as_deref() != Some(turn_id) {
                return;
            }
            *open = None;
        }
        let mut failure: Option<String> = None;
        let status = match outcome {
            Ok(v) => {
                if let Some(usage) = parse_acp_prompt_usage(&v) {
                    let _ = self.sink.send(AdapterEvent::UsageUpdated { usage });
                }
                match v.get("stopReason").and_then(Value::as_str) {
                    Some("cancelled") => TurnStatus::Interrupted,
                    Some("error") => {
                        let text = ["/error/message", "/error", "/message", "/_meta/error"]
                            .iter()
                            .find_map(|p| v.pointer(p).and_then(Value::as_str))
                            .unwrap_or(
                                "The engine ended the turn with an error and gave no reason.",
                            );
                        failure = Some(text.to_string());
                        TurnStatus::Failed
                    }
                    _ => TurnStatus::Completed,
                }
            }
            // Some engines answer a cancelled prompt with an error.
            Err(_) if self.stopping.load(Ordering::SeqCst) => TurnStatus::Interrupted,
            Err(e) => {
                failure = Some(e.text());
                TurnStatus::Failed
            }
        };
        if let Some(text) = failure {
            let _ = self.sink.send(AdapterEvent::Notice {
                turn_id: turn_id.to_string(),
                level: NoticeLevel::Error,
                code: NoticeCode::HarnessError,
                data: Some(turn_failure_data(&text)),
            });
        }
        let _ = self.sink.send(AdapterEvent::TurnCompleted {
            turn_id: turn_id.to_string(),
            status,
            ended_at: now_ms(),
        });
    }

    /// The process serving this session ended by itself.
    pub(crate) fn daemon_exited(&self, stderr_tail: &str) {
        self.flush_streams();
        let was_running = self.open_turn.lock().unwrap().take().is_some();
        if was_running || !stderr_tail.trim().is_empty() {
            let _ = self.sink.send(AdapterEvent::Notice {
                turn_id: self.active_turn_id(),
                level: NoticeLevel::Error,
                code: NoticeCode::HarnessError,
                data: Some(exit_notice_data(stderr_tail)),
            });
        }
        let _ = self.sink.send(AdapterEvent::Exited {
            reason: exit_reason(stderr_tail),
        });
    }

    /// Stops the running turn: first every open permission request is answered with `cancelled`
    /// (the engine waits for that), then the turn is cancelled.
    pub(crate) async fn cancel_turn(
        &self,
        rpc: &JsonRpcClient,
        session_id: &str,
    ) -> AdapterResult<()> {
        self.stopping.store(true, Ordering::SeqCst);
        let open: Vec<_> = self.pending_permissions.lock().unwrap().drain().collect();
        for (approval_id, pending) in open {
            rpc.respond_ok(pending.rpc_id, acp_cancelled_outcome())
                .await?;
            let _ = self.sink.send(AdapterEvent::ApprovalResolved {
                item_id: pending.item_id,
                approval_id,
                state: ApprovalState::Cancelled,
                by: None,
            });
        }
        rpc.notify("session/cancel", json!({ "sessionId": session_id }))
            .await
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

fn acp_cancelled_outcome() -> Value {
    json!({ "outcome": { "outcome": "cancelled" } })
}

pub(crate) type AcpRoutes = Mutex<HashMap<String, Arc<AcpSessionRoute>>>;

/// The session a message is about. Only a message that names no session may fall back to the one
/// open session; one about an unknown session belongs to nobody here.
fn find_acp_route(routes: &AcpRoutes, params: &Value) -> Option<Arc<AcpSessionRoute>> {
    let guard = routes.lock().unwrap();
    match params.get("sessionId").and_then(Value::as_str) {
        Some(id) => guard.get(id).cloned(),
        None if guard.len() == 1 => guard.values().next().cloned(),
        None => None,
    }
}

pub(crate) fn handle_acp_notification(routes: &AcpRoutes, method: &str, params: &Value) {
    if method == "session/update"
        && let Some(route) = find_acp_route(routes, params)
    {
        handle_acp_session_update(&route, params);
    }
}

/// Every request gets an answer: one left open would hold up the turn for good.
pub(crate) fn handle_acp_request(
    routes: &AcpRoutes,
    rpc: &Arc<JsonRpcClient>,
    rpc_id: Value,
    method: &str,
    params: &Value,
) {
    let rpc = Arc::clone(rpc);
    if method != "session/request_permission" {
        let why = format!("{method} is not supported by RD Agent Hub");
        tokio::spawn(async move {
            let _ = rpc.respond_err(rpc_id, -32601, &why).await;
        });
        return;
    }
    match find_acp_route(routes, params) {
        Some(route) if route.stopping.load(Ordering::SeqCst) => {
            tokio::spawn(async move {
                let _ = rpc.respond_ok(rpc_id, acp_cancelled_outcome()).await;
            });
        }
        Some(route) => handle_acp_permission_request(&route, rpc_id, params),
        None => {
            tokio::spawn(async move {
                let _ = rpc
                    .respond_err(rpc_id, -32602, "no open session with this id")
                    .await;
            });
        }
    }
}

/// Sends one message as an ACP prompt. Its answer, which ends the turn, arrives in the background
/// so that updates and permission requests keep flowing. `link_files`: the engine opens
/// `resource_link` blocks; the others get the paths in the text.
pub(crate) async fn send_acp_prompt(
    rpc: &Arc<JsonRpcClient>,
    route: &Arc<AcpSessionRoute>,
    session_id: &str,
    input: UserInput,
    link_files: bool,
) -> AdapterResult<TurnRef> {
    let attachments = read_attachments(&input, InlineSupport::IMAGES_ONLY).await?;
    let text = if link_files {
        input.text.clone()
    } else {
        text_with_file_paths(&input.text, &attachments)
    };
    let mut blocks = vec![json!({ "type": "text", "text": text })];
    for attachment in attachments {
        match attachment {
            ReadyAttachment::Image { mime, base64, .. } => {
                blocks.push(json!({ "type": "image", "data": base64, "mimeType": mime }));
            }
            ReadyAttachment::File { name, mime, path } if link_files => {
                blocks.push(json!({
                    "type": "resource_link",
                    "uri": file_uri(&path),
                    "mimeType": mime,
                    "name": name,
                }));
            }
            _ => {}
        }
    }
    if rpc.has_exited() {
        return Err(AdapterError::Protocol(
            "the engine's process has ended".to_string(),
        ));
    }
    let turn_id = route.begin_turn(&input);
    let (rpc, route) = (Arc::clone(rpc), Arc::clone(route));
    let (tid, params) = (
        turn_id.clone(),
        json!({ "sessionId": session_id, "prompt": blocks }),
    );
    tokio::spawn(async move {
        // Long-running turns & approval waits must NEVER time out after 30s (P1-12)
        let outcome = rpc.call("session/prompt", params, None).await;
        route.finish_prompt(&tid, outcome);
    });
    Ok(TurnRef { turn_id })
}

/// Registers an opened session with its process, unless that ended in the meantime: its end was
/// then announced already, to everyone but this session.
pub(crate) fn register_acp_route(
    routes: &AcpRoutes,
    rpc: &JsonRpcClient,
    session_id: &str,
    route: &Arc<AcpSessionRoute>,
) -> AdapterResult<()> {
    routes
        .lock()
        .unwrap()
        .insert(session_id.to_string(), Arc::clone(route));
    if rpc.has_exited() {
        routes.lock().unwrap().remove(session_id);
        return Err(AdapterError::Protocol(
            "the engine's process ended while the session was opening".to_string(),
        ));
    }
    Ok(())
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
            // ACP 的 kind 只有粗分类；DSH 常报 kind = "other"，真正的工具名（bash、glob…）在 title 里。
            let acp_kind = upd.get("kind").and_then(Value::as_str).unwrap_or("");
            let raw_kind: &str = if acp_kind.is_empty() || acp_kind == "other" {
                &title
            } else {
                acp_kind
            };
            let class = classify_tool(raw_kind, Some(&title));
            // 目标优先取实际参数（命令、路径、匹配模式），取不到才用标题。
            let target = upd
                .get("rawInput")
                .and_then(crate::common::input_target)
                .unwrap_or_else(|| title.clone());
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
                    target,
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
            if status_str == "completed"
                && let Some(arr) = upd.get("content").and_then(Value::as_array)
            {
                for (i, c) in arr.iter().enumerate() {
                    if c.get("type").and_then(Value::as_str) == Some("diff")
                        && let Some(path) = c.get("path").and_then(Value::as_str)
                    {
                        let (added, removed) = edit_line_counts(c);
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
                                    added,
                                    removed,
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
                if let Some(ref shared_env) = route.shared_env {
                    *shared_env.lock().unwrap() = env.clone();
                }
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
            if let Some(mode_id) = upd
                .get("currentModeId")
                .or_else(|| upd.get("modeId"))
                .and_then(Value::as_str)
            {
                let (_, norm) = map_agy_mode(mode_id);
                // Merge into existing SessionConfig so `model`, `effort`, and `fast` are NEVER wiped (P1-17)
                let merged = {
                    let mut cfg = route.current_config.lock().unwrap();
                    cfg.mode = mode_id.to_string();
                    cfg.norm = norm;
                    cfg.clone()
                };
                let _ = route
                    .sink
                    .send(AdapterEvent::ConfigChanged { config: merged });
            }
        }
        "config_option_update" => {
            let mut changed = false;
            if let Some(opts) = upd.get("configOptions").and_then(Value::as_array) {
                let extracted_models = parse_acp_config_options_models(opts);
                if !extracted_models.is_empty()
                    && let Some(ref shared_models) = route.shared_models
                {
                    *shared_models.lock().unwrap() = extracted_models;
                }
                let mut cfg = route.current_config.lock().unwrap();
                for opt in opts {
                    let cat = opt
                        .get("category")
                        .or_else(|| opt.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if let Some(val) = opt.get("currentValue").and_then(Value::as_str) {
                        match cat {
                            "model" => {
                                cfg.model = Some(val.to_string());
                                changed = true;
                            }
                            "thought_level" | "reasoning_effort" => {
                                cfg.effort = Some(val.to_string());
                                changed = true;
                            }
                            _ => {}
                        }
                    }
                }
                if changed {
                    let _ = route.sink.send(AdapterEvent::ConfigChanged {
                        config: cfg.clone(),
                    });
                }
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
/// Resolves full detail (title, tool category, command/path body) from `toolCall` or `route.active_tools`
/// when ACP sends only `{ toolCall: { toolCallId } }` (real DSH behavior, `P1-13`).
pub(crate) fn handle_acp_permission_request(
    route: &AcpSessionRoute,
    rpc_id: Value,
    params: &Value,
) {
    let approval_id = make_id("apr");
    let item_id = make_id("it");
    let turn_id = route.active_turn_id();

    let tool_call = params.get("toolCall").unwrap_or(params);
    let call_id = tool_call
        .get("toolCallId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let matched_tool = if !call_id.is_empty() {
        route.active_tools.lock().unwrap().get(call_id).cloned()
    } else {
        None
    };

    let (fallback_title, fallback_kind, fallback_body) = match &matched_tool {
        Some(Item {
            payload:
                ItemPayload::Tool {
                    category,
                    name,
                    target,
                    ..
                },
            ..
        }) => {
            let akind = match category {
                ToolCategory::Command => ApprovalKind::Command,
                ToolCategory::Edit => ApprovalKind::Change,
                ToolCategory::Mcp => ApprovalKind::Mcp,
                _ => ApprovalKind::Permission,
            };
            let t = if !target.is_empty() {
                target.clone()
            } else {
                format!("Allow {name}")
            };
            let b = if !target.is_empty() {
                format!("{name}: {target}")
            } else {
                name.clone()
            };
            (Some(t), Some(akind), Some(b))
        }
        _ => (None, None, None),
    };

    let title = tool_call
        .get("title")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string)
        .or(fallback_title)
        .unwrap_or_else(|| "Approve action".to_string());

    let akind = match tool_call.get("kind").and_then(Value::as_str) {
        Some("execute") => ApprovalKind::Command,
        Some("edit") | Some("delete") => ApprovalKind::Change,
        Some("mcp") => ApprovalKind::Mcp,
        Some(_) => ApprovalKind::Permission,
        None => fallback_kind.unwrap_or(ApprovalKind::Permission),
    };

    let body = params
        .get("reason")
        .or_else(|| tool_call.get("description"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            tool_call.get("rawInput").and_then(|ri| {
                ri.get("command")
                    .or_else(|| ri.get("path"))
                    .or_else(|| ri.get("file_path"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .or_else(|| {
                        if ri.is_object() || ri.is_string() {
                            Some(ri.to_string())
                        } else {
                            None
                        }
                    })
            })
        })
        .or_else(|| {
            tool_call
                .get("locations")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|l| l.get("path"))
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .or(fallback_body)
        .unwrap_or_else(|| title.clone());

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
        title,
        body,
        preview: None,
        options,
    });
}

pub(crate) fn parse_acp_config_options_models(opts: &[Value]) -> Vec<ModelInfo> {
    let mut efforts: Vec<String> = Vec::new();
    let mut default_effort: Option<String> = None;
    for opt in opts {
        let cat = opt
            .get("category")
            .or_else(|| opt.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if cat == "thought_level" || cat == "reasoning_effort" {
            default_effort = opt
                .get("currentValue")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            if let Some(arr) = opt.get("options").and_then(Value::as_array) {
                for o in arr {
                    if let Some(v) = o.get("value").and_then(Value::as_str) {
                        efforts.push(v.to_string());
                    }
                }
            }
        }
    }

    fn push_model_opt(
        o: &Value,
        efforts: &[String],
        default_effort: &Option<String>,
        models: &mut Vec<ModelInfo>,
    ) {
        if let Some(nested) = o.get("options").and_then(Value::as_array) {
            for child in nested {
                push_model_opt(child, efforts, default_effort, models);
            }
            return;
        }
        if let Some(val) = o.get("value").and_then(Value::as_str) {
            let label = o
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(val)
                .to_string();
            models.push(ModelInfo {
                id: val.to_string(),
                label,
                efforts: efforts.to_vec(),
                default_effort: default_effort.clone(),
                fast: None,
                images: Some(true),
            });
        }
    }

    let mut models = Vec::new();
    for opt in opts {
        let cat = opt
            .get("category")
            .or_else(|| opt.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if cat == "model"
            && let Some(arr) = opt.get("options").and_then(Value::as_array)
        {
            for o in arr {
                push_model_opt(o, &efforts, &default_effort, &mut models);
            }
        }
    }
    models
}

pub(crate) fn extract_acp_config_defaults(
    opts: &[Value],
) -> (Option<String>, Option<String>, Option<String>) {
    let mut model = None;
    let mut effort = None;
    let mut mode = None;
    for opt in opts {
        let cat = opt
            .get("category")
            .or_else(|| opt.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some(val) = opt
            .get("currentValue")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        match cat {
            "model" => model = Some(val.to_string()),
            "thought_level" | "reasoning_effort" => effort = Some(val.to_string()),
            "mode" => mode = Some(val.to_string()),
            _ => {}
        }
    }
    (model, effort, mode)
}

pub(crate) fn parse_acp_prompt_usage(res: &Value) -> Option<SessionUsage> {
    let u = res
        .get("usage")
        .or_else(|| res.get("_meta").and_then(|m| m.get("usage")))?;
    let input = u
        .get("inputTokens")
        .or_else(|| u.get("input_tokens"))
        .or_else(|| u.get("promptTokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = u
        .get("cachedReadTokens")
        .or_else(|| u.get("cache_read_input_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_create = u
        .get("cachedWriteTokens")
        .or_else(|| u.get("cache_creation_input_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output = u
        .get("outputTokens")
        .or_else(|| u.get("output_tokens"))
        .or_else(|| u.get("completionTokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = u
        .get("totalTokens")
        .or_else(|| u.get("total_tokens"))
        .or_else(|| u.get("used"))
        .and_then(Value::as_u64)
        .unwrap_or(input + cached + cache_create + output);
    if total == 0 {
        return None;
    }
    let window = u
        .get("contextWindow")
        .or_else(|| u.get("size"))
        .and_then(Value::as_u64)
        .filter(|&w| w > 0)
        .unwrap_or(200_000);
    let cost = u
        .get("costUsd")
        .or_else(|| u.get("cost").and_then(|c| c.get("amount")))
        .and_then(Value::as_f64);
    Some(SessionUsage {
        context_used: total,
        context_window: window,
        cost_usd: cost,
        tokens: Some(total),
    })
}

const AGY_EFFORT_ORDER: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

fn split_agy_effort_suffix(id: &str) -> Option<(&str, &str)> {
    for &eff in AGY_EFFORT_ORDER {
        if let Some(base) = id.strip_suffix(&format!("-{eff}"))
            && !base.is_empty()
        {
            return Some((base, eff));
        }
    }
    None
}

fn strip_effort_paren_label(label: &str) -> String {
    let trimmed = label.trim();
    if let Some(open) = trimmed.rfind(" (")
        && trimmed.ends_with(')')
    {
        let inner = &trimmed[open + 2..trimmed.len() - 1];
        if matches!(
            inner.to_ascii_lowercase().as_str(),
            "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "extra" | "max"
        ) {
            return trimmed[..open].trim().to_string();
        }
    }
    trimmed.to_string()
}

fn order_efforts(efforts: &mut Vec<String>) {
    efforts.sort_by_key(|e| {
        AGY_EFFORT_ORDER
            .iter()
            .position(|&x| x == e.as_str())
            .unwrap_or(AGY_EFFORT_ORDER.len())
    });
    efforts.dedup();
}

/// Combines `configOptions` (authoritative base models + default thought level) with
/// `models.availableModels` (exact per-model supported efforts) from `agy` `session/new`.
pub(crate) fn parse_agy_session_models(res: &Value) -> Vec<ModelInfo> {
    let mut variant_efforts: HashMap<String, Vec<String>> = HashMap::new();
    let mut raw_variants: Vec<(String, String)> = Vec::new();
    if let Some(arr) = res
        .get("models")
        .and_then(|m| m.get("availableModels"))
        .and_then(Value::as_array)
    {
        for m in arr {
            let Some(id) = m.get("modelId").and_then(Value::as_str) else {
                continue;
            };
            let name = m.get("name").and_then(Value::as_str).unwrap_or(id);
            raw_variants.push((id.to_string(), name.to_string()));
            if let Some((base, eff)) = split_agy_effort_suffix(id) {
                variant_efforts
                    .entry(base.to_string())
                    .or_default()
                    .push(eff.to_string());
            }
        }
    }
    for effs in variant_efforts.values_mut() {
        order_efforts(effs);
    }

    if let Some(opts) = res.get("configOptions").and_then(Value::as_array) {
        let mut models = parse_acp_config_options_models(opts);
        if !models.is_empty() {
            if !raw_variants.is_empty() {
                for m in &mut models {
                    if let Some(effs) = variant_efforts.get(&m.id) {
                        m.efforts = effs.clone();
                        if let Some(ref def) = m.default_effort
                            && !effs.contains(def)
                        {
                            m.default_effort = effs.first().cloned();
                        }
                    } else if raw_variants.iter().any(|(vid, _)| vid == &m.id) {
                        // Standalone model with no effort variants (e.g. Orchestrator or GPT-OSS 120B)
                        m.efforts.clear();
                        m.default_effort = None;
                    }
                }
            }
            return models;
        }
    }

    group_agy_model_variants(&raw_variants)
}

fn group_agy_model_variants(entries: &[(String, String)]) -> Vec<ModelInfo> {
    let mut base_efforts: HashMap<String, Vec<String>> = HashMap::new();
    let mut base_labels: HashMap<String, String> = HashMap::new();
    for (id, label) in entries {
        if let Some((base, eff)) = split_agy_effort_suffix(id) {
            base_efforts
                .entry(base.to_string())
                .or_default()
                .push(eff.to_string());
            base_labels
                .entry(base.to_string())
                .or_insert_with(|| strip_effort_paren_label(label));
        }
    }
    for effs in base_efforts.values_mut() {
        order_efforts(effs);
    }

    let mut out = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (id, label) in entries {
        if let Some((base, _)) = split_agy_effort_suffix(id)
            && let Some(effs) = base_efforts.get(base)
            && effs.len() >= 2
        {
            if seen.insert(base.to_string()) {
                let default_effort = if effs.iter().any(|e| e == "high") {
                    Some("high".to_string())
                } else {
                    effs.first().cloned()
                };
                out.push(ModelInfo {
                    id: base.to_string(),
                    label: base_labels
                        .get(base)
                        .cloned()
                        .unwrap_or_else(|| base.to_string()),
                    efforts: effs.clone(),
                    default_effort,
                    fast: None,
                    images: Some(true),
                });
            }
            continue;
        }
        if seen.insert(id.clone()) {
            out.push(ModelInfo {
                id: id.clone(),
                label: label.clone(),
                efforts: Vec::new(),
                default_effort: None,
                fast: None,
                images: Some(true),
            });
        }
    }
    out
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
    /// The program it runs: another one is there after an update.
    program: Option<ProgramStamp>,
}

/// Antigravity CLI (`agy`) adapter using ACP JSON-RPC 2.0 (`agy acp --stdio`, 04-adapters.md section 5).
pub struct AgyAdapter {
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    presence_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    daemon: Arc<AsyncMutex<Option<Arc<AgyDaemon>>>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
}

impl AgyAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self::with_shared_manual_paths(crate::shared_manual_path_single(
            HarnessId::Agy,
            manual_path,
        ))
    }

    pub fn with_shared_manual_paths(manual_paths: crate::SharedManualPaths) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            presence_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        presence_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_paths: crate::new_shared_manual_paths(),
            spawner,
            fake_exe: Some(fake_exe),
            presence_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    fn presence_dir(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.presence_dir_override {
            return Some(custom.clone());
        }
        // `agy` 1.5 keeps presence locks in `~/.gemini/antigravity-cli/presence` (the old
        // `conversations/presence` path no longer exists, so nothing was ever detected).
        dirs::home_dir().map(|h| h.join(".gemini").join("antigravity-cli").join("presence"))
    }

    /// 会话的创建与更新时间。ACP 的 `session/list` 条目里有 `updatedAt` 就用它；没有时用对话文件
    /// （命令行与桌面端各一个目录）的修改与创建时间；都拿不到就返回 0。
    /// 绝不能用当前时间：那会让 Hub 每次索引都认为会话变了，每分钟重新广播一遍（2026-11-28 实测
    /// 一晚上积压了五千多条 `session.upserted`）。
    fn session_times(&self, id: &str, entry: &Value) -> (i64, i64) {
        let from_acp = entry.get("updatedAt").and_then(|v| match v {
            Value::String(t) => chrono::DateTime::parse_from_rfc3339(t)
                .ok()
                .map(|d| d.timestamp_millis()),
            Value::Number(n) => n.as_i64(),
            _ => None,
        });
        let mut dirs_to_try: Vec<PathBuf> = Vec::new();
        if let Some(presence) = self.presence_dir()
            && let Some(cli_dir) = presence.parent()
        {
            dirs_to_try.push(cli_dir.join("conversations"));
            dirs_to_try.push(cli_dir.to_path_buf());
        }
        if self.presence_dir_override.is_none()
            && let Some(home) = dirs::home_dir()
        {
            dirs_to_try.push(
                home.join(".gemini")
                    .join("antigravity")
                    .join("conversations"),
            );
        }
        let file_meta = dirs_to_try
            .iter()
            .find_map(|d| std::fs::metadata(d.join(format!("{id}.db"))).ok());
        let to_ms = |t: std::io::Result<std::time::SystemTime>| -> Option<i64> {
            t.ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
        };
        let file_updated = file_meta.as_ref().and_then(|m| to_ms(m.modified()));
        let file_created = file_meta.as_ref().and_then(|m| to_ms(m.created()));
        let updated = from_acp.or(file_updated).unwrap_or(0);
        let created = file_created.unwrap_or(updated);
        (created, updated)
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Agy)
            .map(|p| p.to_string_lossy().into_owned());
        locate_binary("agy", manual.as_deref(), env)
    }

    async fn ensure_daemon(&self, cwd: &Path) -> AdapterResult<Arc<AgyDaemon>> {
        let mut guard = self.daemon.lock().await;
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env);
        let program = exe.as_deref().and_then(program_stamp);
        if let Some(ref d) = *guard {
            let updated = program.is_some() && program != d.program;
            if !(updated && d.routes.lock().unwrap().is_empty()) {
                return Ok(Arc::clone(d));
            }
            // Updated, and nothing runs on the old one.
            if let Some(old) = guard.take() {
                old.rpc.shutdown().await;
            }
        }
        let exe = exe.ok_or(AdapterError::Missing)?;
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
            program,
        });

        let daemon_loop = Arc::clone(&daemon);
        let daemon_slot = Arc::clone(&self.daemon);
        tokio::spawn(async move {
            while let Some(msg) = incoming_rx.recv().await {
                match msg {
                    IncomingJsonRpc::Notification { method, params } => {
                        handle_acp_notification(&daemon_loop.routes, &method, &params);
                    }
                    IncomingJsonRpc::ServerRequest { id, method, params } => {
                        handle_acp_request(
                            &daemon_loop.routes,
                            &daemon_loop.rpc,
                            id,
                            &method,
                            &params,
                        );
                    }
                    IncomingJsonRpc::Exited { stderr_tail } => {
                        {
                            let mut slot = daemon_slot.lock().await;
                            if slot.as_ref().is_some_and(|d| Arc::ptr_eq(d, &daemon_loop)) {
                                *slot = None;
                            }
                        }
                        // After the slot is empty: a session reopened at once gets a new process.
                        let routes: Vec<_> = daemon_loop.routes.lock().unwrap().drain().collect();
                        for (_, route) in routes {
                            route.daemon_exited(&stderr_tail);
                        }
                        break;
                    }
                }
            }
        });

        // ACP initialize handshake with fs/terminal disabled so agy uses its native tools
        let ready = rpc
            .request(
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
            .await;
        if let Err(e) = ready {
            // Nobody else owns the process yet.
            rpc.shutdown().await;
            return Err(e);
        }

        *guard = Some(Arc::clone(&daemon));
        Ok(daemon)
    }

    fn is_presence_locked(&self, native_id: &str) -> bool {
        let Some(dir) = self.presence_dir() else {
            return false;
        };
        agy_local::presence_lock_held(&dir.join(format!("{native_id}.lock")))
    }

    /// Real `~/.gemini` records are only consulted when the adapter is not pointed at a test dir.
    fn uses_real_home(&self) -> bool {
        self.presence_dir_override.is_none()
    }
}

/// `CAPABILITY_UNAVAILABLE` `data.cap` for a conversation owned by the Antigravity desktop app:
/// `agy acp` refuses to load or resume it, so it can only be watched, not continued, from the Hub.
pub const AGY_DESKTOP_RESUME_CAP: &str = "resume_antigravity_app_session";

/// Items replayed when spectating starts; later changes are all sent.
const SPECTATE_INITIAL_REPLAY: usize = 200;

fn map_other_app_error(err: AdapterError) -> AdapterError {
    match err {
        AdapterError::Protocol(ref msg) if msg.contains("belongs to another app") => {
            AdapterError::Unsupported(AGY_DESKTOP_RESUME_CAP.to_string())
        }
        other => other,
    }
}

/// Applies `before` / `limit` paging to a full item list (newest page last).
fn page_tail(mut items: Vec<Item>, page: &PageReq) -> HistoryPage {
    if let Some(before) = page.before {
        items.retain(|it| it.seq < before);
    }
    let limit = if page.limit == 0 { 200 } else { page.limit };
    let more = items.len() > limit;
    if more {
        let start = items.len() - limit;
        items = items.split_off(start);
    }
    HistoryPage { items, more }
}

/// Reads the latest `PLANNER_RESPONSE` model from `~/.gemini/antigravity/brain/<id>/.system_generated/logs/transcript.jsonl`
/// and splits any trailing effort suffix (`-xhigh`, `-high`, `-medium`, `-low`, `-max`).
fn agy_brain_transcript_config(native_id: &str) -> Option<SessionConfig> {
    use std::io::{Read, Seek, SeekFrom};
    let path = agy_local::brain_transcript_path(native_id)?;
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    const TAIL: u64 = 256 * 1024;
    let start = len.saturating_sub(TAIL);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    f.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    for line in text.lines().rev() {
        if !line.contains("\"PLANNER_RESPONSE\"") || !line.contains("\"model\"") {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if v.get("type").and_then(Value::as_str) != Some("PLANNER_RESPONSE") {
            continue;
        }
        let Some(raw_model) = v
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let (model, effort) = if let Some((base, eff)) = split_agy_effort_suffix(raw_model) {
            (base.to_string(), Some(eff.to_string()))
        } else {
            (raw_model.to_string(), None)
        };
        return Some(SessionConfig {
            model: Some(model),
            effort,
            mode: "accept-edits".to_string(),
            norm: NormMode::AutoEdit,
            fast: None,
        });
    }
    None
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
        let mut caps = agy_capabilities();
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Agy, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Agy, v, &mut caps);
        }
        ProbeResult {
            id: HarnessId::Agy,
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
        // Start ACP daemon on demand when `agy` is installed (P1-17)
        let cwd = q.cwd.as_deref().unwrap_or(Path::new("."));
        let daemon = match self.ensure_daemon(cwd).await {
            Ok(d) => d,
            Err(AdapterError::Missing) => {
                return Ok(Page {
                    items: Vec::new(),
                    next: None,
                });
            }
            Err(e) => return Err(e),
        };
        let mut params = json!({});
        if let Some(ref cwd) = q.cwd {
            params["cwd"] = Value::String(cwd.to_string_lossy().into_owned());
        }
        if let Some(ref cur) = q.cursor {
            params["cursor"] = Value::String(cur.clone());
        }
        if q.limit > 0 {
            params["limit"] = json!(q.limit.min(500));
        }
        let res = daemon.rpc.request("session/list", params).await?;
        let mut items = Vec::new();
        if let Some(arr) = res.get("sessions").and_then(Value::as_array) {
            let allow_brain = self.presence_dir_override.is_none();
            for s in arr {
                if let Some(id) = s.get("sessionId").and_then(Value::as_str) {
                    let (created_at, updated_at) = self.session_times(id, s);
                    let config = if allow_brain {
                        agy_brain_transcript_config(id)
                    } else {
                        None
                    }
                    .unwrap_or_else(|| SessionConfig {
                        model: None,
                        effort: None,
                        mode: "accept-edits".to_string(),
                        norm: NormMode::AutoEdit,
                        fast: None,
                    });
                    let app = allow_brain.then(|| agy_local::owner_app(id)).flatten();
                    items.push(NativeSessionMeta {
                        native_id: id.to_string(),
                        cwd: PathBuf::from(s.get("cwd").and_then(Value::as_str).unwrap_or(".")),
                        title: s
                            .get("title")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        created_at,
                        updated_at,
                        turn_count: 0,
                        config,
                        archived: false,
                        app,
                    });
                }
            }
        }
        let next = res
            .get("nextCursor")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok(Page { items, next })
    }

    async fn read_history(&self, native_id: &str, page: PageReq) -> AdapterResult<HistoryPage> {
        if self.uses_real_home() {
            let owned = native_id.to_string();
            let desktop_items = tokio::task::spawn_blocking(move || {
                if agy_local::is_desktop_app_conversation(&owned) {
                    agy_local::read_transcript_items(&owned, None)
                } else {
                    None
                }
            })
            .await
            .ok()
            .flatten();
            if let Some(items) = desktop_items {
                return Ok(page_tail(items, &page));
            }
        }
        // Replay history via ACP `session/load` on an on-demand daemon (P1-17)
        let daemon = self.ensure_daemon(Path::new(".")).await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let temp_route = Arc::new(AcpSessionRoute::new(
            tx,
            SessionConfig {
                model: None,
                effort: None,
                mode: "accept-edits".to_string(),
                norm: NormMode::AutoEdit,
                fast: None,
            },
        ));
        let prev_route = daemon
            .routes
            .lock()
            .unwrap()
            .insert(native_id.to_string(), Arc::clone(&temp_route));

        let load_res = daemon
            .rpc
            .request(
                "session/load",
                json!({
                    "sessionId": native_id,
                    "cwd": ".",
                    "mcpServers": [],
                }),
            )
            .await;

        temp_route.flush_streams();
        {
            let mut routes = daemon.routes.lock().unwrap();
            if let Some(prev) = prev_route {
                routes.insert(native_id.to_string(), prev);
            } else {
                routes.remove(native_id);
            }
        }
        if let Err(err) = load_res {
            // Desktop-app conversations cannot be loaded by the CLI: read the transcript instead.
            if self.uses_real_home() {
                let owned = native_id.to_string();
                if let Ok(Some(items)) = tokio::task::spawn_blocking(move || {
                    agy_local::read_transcript_items(&owned, None)
                })
                .await
                {
                    return Ok(page_tail(items, &page));
                }
            }
            return Err(err);
        }

        let mut items = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            if let AdapterEvent::ItemCompleted { item } = ev {
                items.push(item);
            }
        }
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
        if self.presence_dir_override.is_some() {
            return None;
        }
        let id = native_id.to_string();
        tokio::task::spawn_blocking(move || agy_brain_transcript_config(&id))
            .await
            .ok()
            .flatten()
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
        if let Some(ref id) = spec.native_id
            && self.uses_real_home()
        {
            let owned = id.clone();
            let desktop =
                tokio::task::spawn_blocking(move || agy_local::is_desktop_app_conversation(&owned))
                    .await
                    .unwrap_or(false);
            if desktop {
                return Err(AdapterError::Unsupported(
                    AGY_DESKTOP_RESUME_CAP.to_string(),
                ));
            }
        }

        let daemon = self.ensure_daemon(&spec.cwd).await?;
        let requested_native = matches!(spec.config.mode.as_deref(), None | Some("native"));
        let (mode_id, norm) = if requested_native {
            ("accept-edits", NormMode::Native)
        } else {
            map_agy_mode(spec.config.mode.as_deref().unwrap_or("accept-edits"))
        };

        let res = if let Some(ref sid) = spec.native_id {
            // Try `session/resume`, falling back to `session/load` when unsupported (P1-17)
            let params = json!({
                "sessionId": sid,
                "cwd": spec.cwd.to_string_lossy(),
                "mcpServers": [],
            });
            match daemon.rpc.request("session/resume", params.clone()).await {
                Ok(v) => v,
                Err(_) => daemon
                    .rpc
                    .request("session/load", params)
                    .await
                    .map_err(map_other_app_error)?,
            }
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

        let parsed_models = parse_agy_session_models(&res);
        if !parsed_models.is_empty() {
            *self.cached_models.lock().unwrap() = parsed_models;
        }

        let (default_model, default_effort, default_mode) = res
            .get("configOptions")
            .and_then(Value::as_array)
            .map(|opts| extract_acp_config_defaults(opts))
            .unwrap_or((None, None, None));

        let session_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .or(spec.native_id.as_deref())
            .map(ToString::to_string)
            .ok_or_else(|| AdapterError::Protocol("agy session/new missing sessionId".into()))?;

        let mut initial_config = SessionConfig {
            model: spec.config.model.clone().or(default_model).or_else(|| {
                res.get("models")
                    .and_then(|m| m.get("currentModelId"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            }),
            effort: spec.config.effort.clone().or(default_effort),
            mode: if requested_native {
                default_mode
                    .or_else(|| {
                        res.get("modes")
                            .and_then(|m| m.get("currentModeId"))
                            .and_then(Value::as_str)
                            .map(ToString::to_string)
                    })
                    .unwrap_or_else(|| "native".to_string())
            } else {
                mode_id.to_string()
            },
            norm,
            fast: None,
        };
        let route = Arc::new(
            AcpSessionRoute::new(sink, initial_config.clone()).with_shared_caches(
                Arc::clone(&self.cached_models),
                Arc::clone(&self.last_env_snapshot),
            ),
        );
        register_acp_route(&daemon.routes, &daemon.rpc, &session_id, &route)?;

        // Apply requested mode/model/effort if provided
        if !requested_native {
            let _ = daemon
                .rpc
                .request(
                    "session/set_mode",
                    json!({ "sessionId": session_id, "modeId": mode_id }),
                )
                .await;
        }

        if let Some(ref model) = spec.config.model {
            let resp = match daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "model", "value": model }),
                )
                .await
            {
                Ok(v) => Some(v),
                Err(_) => daemon
                    .rpc
                    .request(
                        "session/set_model",
                        json!({ "sessionId": session_id, "modelId": model }),
                    )
                    .await
                    .ok(),
            };
            if let Some(v) = resp
                && let Some(opts) = v.get("configOptions").and_then(Value::as_array)
            {
                let (m, e, _) = extract_acp_config_defaults(opts);
                if let Some(cm) = m {
                    initial_config.model = Some(cm);
                }
                if spec.config.effort.is_none()
                    && let Some(ce) = e
                {
                    initial_config.effort = Some(ce);
                }
            }
        }
        if let Some(ref effort) = spec.config.effort
            && let Ok(v) = daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": "thought_level", "value": effort }),
                )
                .await
            && let Some(opts) = v.get("configOptions").and_then(Value::as_array)
        {
            let (_, e, _) = extract_acp_config_defaults(opts);
            if let Some(ce) = e {
                initial_config.effort = Some(ce);
            }
        }
        *route.current_config.lock().unwrap() = initial_config.clone();

        Ok(Box::new(AgySession {
            native_id: session_id,
            daemon,
            route,
            config: initial_config,
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let dir = self.presence_dir();
        let real_home = self.uses_real_home();
        let active = tokio::task::spawn_blocking(move || {
            let mut active: Vec<ExternalActivity> = Vec::new();
            // CLI sessions: a presence lock that is actually held (stale lock files stay behind).
            if let Some(dir) = dir
                && let Ok(entries) = std::fs::read_dir(&dir)
            {
                for entry in entries.flatten() {
                    let p = entry.path();
                    if p.extension().and_then(|s| s.to_str()) == Some("lock")
                        && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
                        && agy_local::presence_lock_held(&p)
                    {
                        active.push(ExternalActivity {
                            native_id: stem.to_string(),
                            pid: None,
                            busy: true,
                        });
                    }
                }
            }
            // Desktop app conversations: run status from the summary database.
            if real_home {
                for id in agy_local::busy_top_level_ids() {
                    if !active.iter().any(|a| a.native_id == id) {
                        active.push(ExternalActivity {
                            native_id: id,
                            pid: None,
                            busy: true,
                        });
                    }
                }
            }
            active
        })
        .await
        .unwrap_or_default();
        Ok(active)
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .uses_real_home()
            .then(|| agy_local::brain_transcript_path(native_id))
            .flatten()
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let owned_id = native_id.to_string();
        let mut cursor = IncrementalJsonlCursor::new(path.clone());
        let mut lines: Vec<Value> = Vec::new();
        let mut sent: HashMap<String, Item> = HashMap::new();
        Ok(spawn_watch(path, sink, move || {
            let Ok((new_vals, was_reset)) = cursor.poll_new_values() else {
                return Vec::new();
            };
            if was_reset {
                lines.clear();
                sent.clear();
            }
            if new_vals.is_empty() && !was_reset {
                return Vec::new();
            }
            lines.extend(new_vals);
            let items = agy_local::transcript_items(&lines, &owned_id, None);
            // First pass: replay only the tail (a long desktop conversation has thousands of
            // steps; older ones are read through session.read paging).
            let replay_from = if sent.is_empty() {
                items.len().saturating_sub(SPECTATE_INITIAL_REPLAY)
            } else {
                0
            };
            let mut events = Vec::new();
            for (i, item) in items.into_iter().enumerate() {
                // Re-send an item whose status or tool output changed.
                if sent.get(&item.id) != Some(&item) {
                    sent.insert(item.id.clone(), item.clone());
                    if i >= replay_from {
                        events.push(AdapterEvent::ItemCompleted { item });
                    }
                }
            }
            events
        }))
    }

    async fn list_subagents(&self, native_id: &str) -> AdapterResult<Vec<Item>> {
        if !self.uses_real_home() {
            return Ok(Vec::new());
        }
        let owned = native_id.to_string();
        Ok(
            tokio::task::spawn_blocking(move || agy_local::subagent_items(&owned))
                .await
                .unwrap_or_default(),
        )
    }

    async fn read_subagent_items(
        &self,
        _native_id: &str,
        agent_id: &str,
        page: PageReq,
    ) -> AdapterResult<HistoryPage> {
        if !self.uses_real_home() {
            return Ok(HistoryPage {
                items: Vec::new(),
                more: false,
            });
        }
        let owned = agent_id.to_string();
        let items = tokio::task::spawn_blocking(move || {
            agy_local::read_transcript_items(&owned, Some(&owned))
        })
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
        Ok(page_tail(items, &page))
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let cached = self.cached_models.lock().unwrap().clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        // Passive fallback: run `agy models` CLI when installed (not fake_exe)
        if self.fake_exe.is_none() {
            let env = self.last_env.lock().unwrap().clone();
            if let Some(exe) = self.resolve_exe(&env) {
                let mut cmd = Command::new(&exe);
                cmd.arg("models")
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
                if let Ok(Ok(out)) = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output()).await
                    && out.status.success()
                {
                    let text = String::from_utf8_lossy(&out.stdout);
                    let parsed = parse_agy_models_cli_output(&text);
                    if !parsed.is_empty() {
                        *self.cached_models.lock().unwrap() = parsed.clone();
                        return Ok(parsed);
                    }
                }
            }
        }
        Ok(Vec::new())
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        // `agy usage` reads the account's limits without a prompt or a conversation (agy 1.6 and newer).
        let env = self.last_env.lock().unwrap().clone();
        let reason = match self.resolve_exe(&env) {
            None => None,
            Some(exe) => {
                let args = ["usage".to_string(), "--json".to_string()];
                let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/"));
                match run_cli_oneshot(&exe, &args, &home, &env, &[], AGY_USAGE_TIMEOUT_SECS).await {
                    Ok(out) => match parse_agy_usage(&out) {
                        Some(quota) => return Ok(QuotaSnapshot { quota }),
                        None => Some("probe_failed".to_string()),
                    },
                    Err(AdapterError::NotLoggedIn) => Some("not_logged_in".to_string()),
                    Err(_) => Some("probe_failed".to_string()),
                }
            }
        };
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Agy,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::Unavailable,
                limited: None,
                reason,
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
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let args = vec![
            "-p".to_string(),
            req.prompt,
            "--output-format".to_string(),
            "json".to_string(),
            "--mode".to_string(),
            "plan".to_string(),
        ];
        let stdout = run_cli_oneshot(&exe, &args, &req.cwd, &env, &[], req.timeout_secs).await?;
        let trimmed = stdout.trim();
        if let Ok(val) = serde_json::from_str::<Value>(trimmed)
            && let Some(text) = val
                .get("result")
                .or_else(|| val.get("response"))
                .or_else(|| val.get("text"))
                .or_else(|| val.get("content"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return Ok(text.to_string());
        }
        if trimmed.is_empty() {
            return Err(AdapterError::Protocol(
                "agy oneshot returned empty output".into(),
            ));
        }
        Ok(trimmed.to_string())
    }
}

const AGY_USAGE_TIMEOUT_SECS: u64 = 20;

/// `agy usage --json`: per model group, the part of each limit that is left.
fn parse_agy_usage(stdout: &str) -> Option<Quota> {
    let v: Value = serde_json::from_str(stdout.trim()).ok()?;
    let mut windows = Vec::new();
    for group in v.pointer("/command/data/groups")?.as_array()? {
        let first = windows.len();
        let label = group
            .get("name")
            .and_then(Value::as_str)
            .map(|n| n.trim_end_matches(" Models").trim_end_matches(" models"));
        for b in group.get("buckets").and_then(Value::as_array)? {
            let Some(left) = b.get("remaining_fraction").and_then(Value::as_f64) else {
                continue;
            };
            windows.push(QuotaWindow {
                kind: match b.get("window").and_then(Value::as_str) {
                    Some("5h") => QuotaWindowKind::FiveHours,
                    Some("weekly") => QuotaWindowKind::Week,
                    Some("monthly") => QuotaWindowKind::Month,
                    _ => QuotaWindowKind::Other,
                },
                label: label.map(ToString::to_string),
                used_percent: ((1.0 - left.clamp(0.0, 1.0)) * 1000.0).round() / 10.0,
                resets_at: b
                    .get("reset_time")
                    .and_then(Value::as_str)
                    .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                    .map(|t| t.timestamp_millis()),
            });
        }
        windows[first..].sort_by_key(|w| w.kind != QuotaWindowKind::FiveHours);
    }
    if windows.is_empty() {
        return None;
    }
    Some(Quota {
        harness: HarnessId::Agy,
        plan: None,
        updated_at: now_ms(),
        windows,
        usage: None,
        state: QuotaState::Ok,
        limited: None,
        reason: None,
    })
}

fn parse_agy_models_cli_output(stdout: &str) -> Vec<ModelInfo> {
    let trimmed = stdout.trim();
    if let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed) {
        let entries: Vec<(String, String)> = arr
            .iter()
            .filter_map(|v| {
                let id = v
                    .as_str()
                    .or_else(|| v.get("id").and_then(Value::as_str))
                    .or_else(|| v.get("modelId").and_then(Value::as_str))
                    .or_else(|| v.get("name").and_then(Value::as_str))?;
                let label = v
                    .get("displayName")
                    .or_else(|| v.get("label"))
                    .or_else(|| v.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or(id);
                Some((id.to_string(), label.to_string()))
            })
            .collect();
        return group_agy_model_variants(&entries);
    }
    let mut entries: Vec<(String, String)> = Vec::new();
    for line in trimmed.lines() {
        let l = line.trim().trim_start_matches(['-', '*', '•']).trim();
        let lower = l.to_ascii_lowercase();
        if l.is_empty()
            || lower.starts_with("fetching")
            || lower.starts_with("available")
            || lower.starts_with("model")
            || lower.starts_with("loading")
        {
            continue;
        }
        let (id, label) = if let Some((left, right)) = l.split_once('\t') {
            let id = left.trim();
            let lbl = right.trim();
            (id, if lbl.is_empty() { id } else { lbl })
        } else {
            let mut parts = l.split_whitespace();
            let Some(id) = parts.next() else { continue };
            let rest = l[id.len()..].trim();
            (id, if rest.is_empty() { id } else { rest })
        };
        if !id.is_empty() && !entries.iter().any(|(existing, _)| existing == id) {
            entries.push((id.to_string(), label.to_string()));
        }
    }
    group_agy_model_variants(&entries)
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

        send_acp_prompt(&self.daemon.rpc, &self.route, &self.native_id, input, false).await
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(Vec::new())
    }

    async fn remove_native_queued(&mut self, _id: &str) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("nativeQueue".to_string()))
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        self.route
            .cancel_turn(&self.daemon.rpc, &self.native_id)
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
            acp_cancelled_outcome()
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
        let requested_effort = patch.effort.clone();
        if let Some(model) = patch.model {
            let resp = match self
                .daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "model", "value": model }),
                )
                .await
            {
                Ok(v) => v,
                Err(first_err) => self
                    .daemon
                    .rpc
                    .request(
                        "session/set_model",
                        json!({ "sessionId": self.native_id, "modelId": model }),
                    )
                    .await
                    .map_err(|_| first_err)?,
            };
            self.config.model = Some(model);
            if let Some(opts) = resp.get("configOptions").and_then(Value::as_array) {
                let (cm, ce, _) = extract_acp_config_defaults(opts);
                if let Some(m) = cm {
                    self.config.model = Some(m);
                }
                if requested_effort.is_none()
                    && let Some(e) = ce
                {
                    self.config.effort = Some(e);
                }
            }
        }
        if let Some(effort) = requested_effort {
            let resp = self
                .daemon
                .rpc
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": self.native_id, "configId": "thought_level", "value": effort }),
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
        let _ = self
            .daemon
            .rpc
            .request("session/close", json!({ "sessionId": self.native_id }))
            .await;
        self.daemon.routes.lock().unwrap().remove(&self.native_id);
        Ok(())
    }
}

#[cfg(test)]
mod usage_tests {
    use super::*;

    #[test]
    fn usage_command_becomes_one_window_per_group_and_period() {
        let out = r#"{"command":{"name":"usage","data":{"groups":[
            {"name":"Gemini Models","buckets":[
                {"id":"gemini-weekly","window":"weekly","remaining_fraction":0.52,"reset_time":"2026-12-28T09:00:00Z"},
                {"id":"gemini-5h","window":"5h","remaining_fraction":0.93,"reset_time":"2026-12-25T14:00:00Z"}]},
            {"name":"Claude and GPT models","buckets":[
                {"id":"3p-weekly","window":"weekly","remaining_fraction":1},
                {"id":"3p-5h","window":"5h"}]}]}}}"#;
        let quota = parse_agy_usage(out).unwrap();
        let got: Vec<_> = quota
            .windows
            .iter()
            .map(|w| {
                (
                    w.kind,
                    w.label.as_deref().unwrap(),
                    w.used_percent,
                    w.resets_at.is_some(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (QuotaWindowKind::FiveHours, "Gemini", 7.0, true),
                (QuotaWindowKind::Week, "Gemini", 48.0, true),
                (QuotaWindowKind::Week, "Claude and GPT", 0.0, false),
            ]
        );
        assert!(parse_agy_usage("Unknown command: usage").is_none());
        assert!(parse_agy_usage(r#"{"command":{"data":{"groups":[]}}}"#).is_none());
    }
}
