use crate::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, BgSnapshot,
    ConfigPatch, EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef,
    ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq,
    ProbeResult, QuestionAnswers, QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode,
    SpectateHandle, TurnRef, UserInput,
};
use async_trait::async_trait;
use hub_proto::{
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, ArtifactKind, BgState, Capabilities,
    ChangeOp, ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvMcp, EnvMcpState,
    EnvPlugin, EnvSkill, EnvState, HarnessId, HarnessState, ImageCap, Item, ItemPayload,
    ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState,
    QuestionOption, QuestionPrompt, QuestionState, Quota, QuotaState, QuotaWindow, QuotaWindowKind,
    ReadCap, RewindCap, SessionConfig, SessionUsage, StreamingCap, SubagentState, TodoEntry,
    TodoItemState, ToolCategory, ToolOutput, ToolStats, TurnStatus, UsageCap, UserVia,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use ulid::Ulid;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Dev-only Echo adapter (`HarnessId::Echo`, 08-testing-acceptance.md section 1).
/// Drives scripted realistic timelines (reasoning, streaming text, tools, changes, todos,
/// subagents, approvals, questions, plans, artifacts, usage & quota) without consuming real quota.
pub struct EchoAdapter {
    sessions: Arc<Mutex<Vec<NativeSessionMeta>>>,
}

impl Default for EchoAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl EchoAdapter {
    pub fn new() -> Self {
        Self {
            sessions: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn capabilities() -> Capabilities {
        Capabilities {
            streaming: StreamingCap::Full,
            approvals: ApprovalCap::Bool(true),
            questions: ApprovalCap::Bool(true),
            modes: vec![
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
                    id: "plan".to_string(),
                    norm: NormMode::Plan,
                    rank: 0,
                    label_key: "mode.plan".to_string(),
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
            computer: ComputerCap::Actions,
            plan: true,
            todo: true,
            background: ReadCap::Bool(true),
            env: EnvCapabilities {
                skills: true,
                plugins: true,
                mcp: true,
                commands: true,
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

    pub fn default_models() -> Vec<ModelInfo> {
        vec![
            ModelInfo {
                id: "echo-standard".to_string(),
                label: "Echo Standard".to_string(),
                efforts: vec!["low".into(), "medium".into(), "high".into()],
                default_effort: Some("medium".into()),
                fast: Some(true),
                images: Some(true),
            },
            ModelInfo {
                id: "echo-fast".to_string(),
                label: "Echo Fast".to_string(),
                efforts: vec!["low".into(), "medium".into()],
                default_effort: Some("low".into()),
                fast: Some(true),
                images: Some(true),
            },
        ]
    }
}

#[async_trait]
impl HarnessAdapter for EchoAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Echo
    }

    async fn probe(&self, _env: &LoginEnv) -> ProbeResult {
        ProbeResult {
            id: HarnessId::Echo,
            installed: true,
            executable: None,
            version: Some("0.1.0-dev".to_string()),
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: Self::capabilities(),
            models: Self::default_models(),
        }
    }

    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        let guard = self.sessions.lock().unwrap();
        let items = guard
            .iter()
            .filter(|s| s.archived == q.archived)
            .filter(|s| q.cwd.as_ref().is_none_or(|cwd| &s.cwd == cwd))
            .cloned()
            .collect();
        Ok(Page { items, next: None })
    }

    async fn read_history(&self, _native_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        let native_id = spec
            .native_id
            .unwrap_or_else(|| format!("echo_{}", Ulid::new()));
        let now = now_ms();
        let config = SessionConfig {
            model: spec.config.model.or_else(|| Some("echo-standard".into())),
            effort: spec.config.effort.or_else(|| Some("medium".into())),
            mode: spec.config.mode.unwrap_or_else(|| "auto_edit".into()),
            norm: NormMode::AutoEdit,
            fast: spec.config.fast.or(Some(false)),
        };
        let meta = NativeSessionMeta {
            native_id: native_id.clone(),
            cwd: spec.cwd.clone(),
            title: spec.title.clone(),
            created_at: now,
            updated_at: now,
            turn_count: 0,
            config: config.clone(),
            archived: false,
            app: None,
        };
        self.sessions.lock().unwrap().push(meta);

        Ok(Box::new(EchoSession {
            native_id,
            cwd: spec.cwd,
            sink,
            config,
            turn_counter: Arc::new(AtomicU64::new(0)),
            seq_counter: Arc::new(AtomicU64::new(0)),
            interrupted: Arc::new(AtomicBool::new(false)),
            pending_approvals: Arc::new(Mutex::new(BTreeMap::new())),
            pending_questions: Arc::new(Mutex::new(BTreeMap::new())),
            native_queue: Vec::new(),
            sessions_store: Arc::clone(&self.sessions),
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        Ok(Vec::new())
    }

    async fn spectate(&self, _native_id: &str, _sink: EventSink) -> AdapterResult<SpectateHandle> {
        let (tx, _rx) = oneshot::channel();
        Ok(SpectateHandle::new(tx))
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        Ok(Self::default_models())
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        let now = now_ms();
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Echo,
                plan: Some("Dev Test".to_string()),
                updated_at: now,
                windows: vec![
                    QuotaWindow {
                        kind: QuotaWindowKind::FiveHours,
                        label: None,
                        used_percent: 24.0,
                        resets_at: Some(now + 3 * 3600 * 1000),
                    },
                    QuotaWindow {
                        kind: QuotaWindowKind::Week,
                        label: None,
                        used_percent: 41.0,
                        resets_at: Some(now + 4 * 86_400 * 1000),
                    },
                ],
                usage: None,
                state: QuotaState::Ok,
                limited: None,
                reason: None,
            },
        })
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot {
            env: EnvState {
                skills: vec![EnvSkill {
                    name: "echo-demo".to_string(),
                    source: "builtin".to_string(),
                }],
                plugins: vec![EnvPlugin {
                    name: "echo-plugin".to_string(),
                    state: "active".to_string(),
                }],
                mcp: vec![EnvMcp {
                    name: "echo-mcp".to_string(),
                    state: EnvMcpState::Connected,
                    tools: Some(3),
                }],
                commands: vec![
                    EnvCommand {
                        name: "/help".to_string(),
                        desc: Some("List Echo adapter test scripts".to_string()),
                        source: EnvCommandSource::Builtin,
                    },
                    EnvCommand {
                        name: "/approve".to_string(),
                        desc: Some("Trigger a command approval card".to_string()),
                        source: EnvCommandSource::Builtin,
                    },
                    EnvCommand {
                        name: "/question".to_string(),
                        desc: Some("Trigger a structured question card".to_string()),
                        source: EnvCommandSource::Builtin,
                    },
                    EnvCommand {
                        name: "/plan".to_string(),
                        desc: Some("Trigger a plan proposal and approval".to_string()),
                        source: EnvCommandSource::Builtin,
                    },
                    EnvCommand {
                        name: "/tools".to_string(),
                        desc: Some(
                            "Emit tool calls, diff changes, todos, and subagent".to_string(),
                        ),
                        source: EnvCommandSource::Builtin,
                    },
                    EnvCommand {
                        name: "/long".to_string(),
                        desc: Some(
                            "Stream a long response for scrolling & interrupt tests".to_string(),
                        ),
                        source: EnvCommandSource::Builtin,
                    },
                ],
            },
        })
    }

    async fn set_archived(&self, native_id: &str, archived: bool) -> AdapterResult<()> {
        let mut guard = self.sessions.lock().unwrap();
        if let Some(s) = guard.iter_mut().find(|s| s.native_id == native_id) {
            s.archived = archived;
            Ok(())
        } else {
            Err(AdapterError::NotFound(native_id.to_string()))
        }
    }

    async fn oneshot(&self, req: OneShotReq) -> AdapterResult<String> {
        let first_line = req.prompt.lines().next().unwrap_or("Update changes").trim();
        Ok(format!(
            "Echo oneshot: {}",
            first_line.chars().take(50).collect::<String>()
        ))
    }
}

type PendingApprovalMap = Arc<Mutex<BTreeMap<String, oneshot::Sender<ApprovalDecision>>>>;
type PendingQuestionMap = Arc<Mutex<BTreeMap<String, oneshot::Sender<QuestionAnswers>>>>;

struct EchoSession {
    native_id: String,
    cwd: PathBuf,
    sink: EventSink,
    config: SessionConfig,
    turn_counter: Arc<AtomicU64>,
    seq_counter: Arc<AtomicU64>,
    interrupted: Arc<AtomicBool>,
    pending_approvals: PendingApprovalMap,
    pending_questions: PendingQuestionMap,
    native_queue: Vec<QueuedMessage>,
    sessions_store: Arc<Mutex<Vec<NativeSessionMeta>>>,
}

impl EchoSession {
    fn next_seq(counter: &AtomicU64) -> u64 {
        counter.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn map_norm(mode: &str) -> NormMode {
        match mode {
            "read_only" => NormMode::ReadOnly,
            "ask" => NormMode::Ask,
            "auto_edit" => NormMode::AutoEdit,
            "plan" => NormMode::Plan,
            "full" => NormMode::Full,
            "native" => NormMode::Native,
            _ => NormMode::Other,
        }
    }
}

#[async_trait]
impl LiveSession for EchoSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        if mode == SendMode::NativeQueue {
            let id = format!("q_{}", Ulid::new());
            self.native_queue.push(QueuedMessage {
                id: id.clone(),
                text: input.text,
                ts: now_ms(),
            });
            return Ok(TurnRef { turn_id: id });
        }

        self.interrupted.store(false, Ordering::SeqCst);
        let idx = self.turn_counter.fetch_add(1, Ordering::SeqCst) as u32 + 1;
        let turn_id = format!("turn_{}", Ulid::new());
        let started_at = now_ms();

        let _ = self.sink.send(AdapterEvent::TurnStarted {
            turn_id: turn_id.clone(),
            index: idx,
            started_at,
        });

        let user_item = Item {
            id: format!("it_{}", Ulid::new()),
            turn: turn_id.clone(),
            seq: Self::next_seq(&self.seq_counter),
            ts: started_at,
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
                via: if mode == SendMode::Steer {
                    UserVia::Steer
                } else {
                    UserVia::Device
                },
                device: None,
            },
        };
        let _ = self.sink.send(AdapterEvent::ItemStarted {
            item: user_item.clone(),
        });
        let _ = self
            .sink
            .send(AdapterEvent::ItemCompleted { item: user_item });

        let sink = self.sink.clone();
        let seq_counter = Arc::clone(&self.seq_counter);
        let interrupted = Arc::clone(&self.interrupted);
        let pending_approvals = Arc::clone(&self.pending_approvals);
        let pending_questions = Arc::clone(&self.pending_questions);
        let turn_clone = turn_id.clone();
        let prompt = input.text.trim().to_string();

        tokio::spawn(async move {
            run_echo_script(
                prompt,
                turn_clone,
                sink,
                seq_counter,
                interrupted,
                pending_approvals,
                pending_questions,
            )
            .await;
        });

        Ok(TurnRef { turn_id })
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(self.native_queue.clone())
    }

    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()> {
        let before = self.native_queue.len();
        self.native_queue.retain(|q| q.id != id);
        if self.native_queue.len() == before {
            Err(AdapterError::NotFound(id.to_string()))
        } else {
            Ok(())
        }
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        self.interrupted.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let tx = self.pending_approvals.lock().unwrap().remove(id);
        match tx {
            Some(sender) => {
                let _ = sender.send(d);
                Ok(())
            }
            None => Err(AdapterError::NotFound(id.to_string())),
        }
    }

    async fn answer_question(&mut self, id: &str, a: QuestionAnswers) -> AdapterResult<()> {
        let tx = self.pending_questions.lock().unwrap().remove(id);
        match tx {
            Some(sender) => {
                let _ = sender.send(a);
                Ok(())
            }
            None => Err(AdapterError::NotFound(id.to_string())),
        }
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if let Some(model) = patch.model {
            self.config.model = Some(model);
        }
        if let Some(effort) = patch.effort {
            self.config.effort = Some(effort);
        }
        if let Some(mode) = patch.mode {
            self.config.norm = Self::map_norm(&mode);
            self.config.mode = mode;
        }
        if let Some(fast) = patch.fast {
            self.config.fast = Some(fast);
        }
        let _ = self.sink.send(AdapterEvent::ConfigChanged {
            config: self.config.clone(),
        });
        Ok(AppliedConfig {
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        let _ = self.sink.send(AdapterEvent::Notice {
            turn_id: format!("turn_{}", Ulid::new()),
            level: NoticeLevel::Info,
            code: NoticeCode::Compacted,
            data: None,
        });
        Ok(())
    }

    async fn rename(&mut self, title: &str) -> AdapterResult<()> {
        let mut guard = self.sessions_store.lock().unwrap();
        if let Some(s) = guard.iter_mut().find(|s| s.native_id == self.native_id) {
            s.title = Some(title.to_string());
        }
        let _ = self.sink.send(AdapterEvent::TitleChanged {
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
        let now = now_ms();
        let meta = NativeSessionMeta {
            native_id: format!("echo_{}", Ulid::new()),
            cwd: self.cwd.clone(),
            title: Some("Forked echo session".to_string()),
            created_at: now,
            updated_at: now,
            turn_count: self.turn_counter.load(Ordering::SeqCst) as u32,
            config: self.config.clone(),
            archived: false,
            app: None,
        };
        self.sessions_store.lock().unwrap().push(meta.clone());
        Ok(meta)
    }

    async fn rewind_conversation(
        &mut self,
        _before_turn: &TurnRef,
    ) -> AdapterResult<RewindOutcome> {
        let _ = self.sink.send(AdapterEvent::Notice {
            turn_id: format!("turn_{}", Ulid::new()),
            level: NoticeLevel::Info,
            code: NoticeCode::Rewound,
            data: None,
        });
        Ok(RewindOutcome::InPlace)
    }

    async fn background(&mut self) -> AdapterResult<BgSnapshot> {
        Ok(BgSnapshot {
            bg: BgState::default(),
        })
    }

    async fn stop_background(&mut self, _task_id: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.interrupted.store(true, Ordering::SeqCst);
        Ok(())
    }
}

async fn emit_streaming_assistant(
    sink: &EventSink,
    seq_counter: &AtomicU64,
    interrupted: &AtomicBool,
    turn_id: &str,
    chunks: &[&str],
) -> bool {
    emit_paced_assistant(
        sink,
        seq_counter,
        interrupted,
        turn_id,
        chunks,
        Duration::ZERO,
    )
    .await
}

/// `/long` takes about a second: without a pause it is over before a fast machine sends the next message.
const LONG_CHUNK_PACE: Duration = Duration::from_millis(25);

async fn emit_paced_assistant(
    sink: &EventSink,
    seq_counter: &AtomicU64,
    interrupted: &AtomicBool,
    turn_id: &str,
    chunks: &[&str],
    pace: Duration,
) -> bool {
    let id = format!("it_{}", Ulid::new());
    let seq = EchoSession::next_seq(seq_counter);
    let ts = now_ms();
    let _ = sink.send(AdapterEvent::ItemStarted {
        item: Item {
            id: id.clone(),
            turn: turn_id.to_string(),
            seq,
            ts,
            status: ItemStatus::Running,
            agent: None,
            payload: ItemPayload::Assistant {
                text: String::new(),
            },
        },
    });

    let mut full = String::new();
    let mut off = 0usize;
    for chunk in chunks {
        if interrupted.load(Ordering::SeqCst) {
            let _ = sink.send(AdapterEvent::ItemCompleted {
                item: Item {
                    id,
                    turn: turn_id.to_string(),
                    seq,
                    ts,
                    status: ItemStatus::Cancelled,
                    agent: None,
                    payload: ItemPayload::Assistant { text: full },
                },
            });
            return false;
        }
        let _ = sink.send(AdapterEvent::ItemDelta {
            id: id.clone(),
            off,
            text: (*chunk).to_string(),
        });
        full.push_str(chunk);
        off += chunk.chars().count();
        if pace.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(pace).await;
        }
    }

    let _ = sink.send(AdapterEvent::ItemCompleted {
        item: Item {
            id,
            turn: turn_id.to_string(),
            seq,
            ts,
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::Assistant { text: full },
        },
    });
    true
}

async fn run_echo_script(
    prompt: String,
    turn_id: String,
    sink: EventSink,
    seq_counter: Arc<AtomicU64>,
    interrupted: Arc<AtomicBool>,
    pending_approvals: PendingApprovalMap,
    pending_questions: PendingQuestionMap,
) {
    let completed = match prompt.as_str() {
        "/help" => {
            emit_streaming_assistant(
                &sink,
                &seq_counter,
                &interrupted,
                &turn_id,
                &[
                    "Available Echo test scripts:\n",
                    "- `/approve` — command approval card\n",
                    "- `/question` — structured question card\n",
                    "- `/plan` — plan proposal & confirmation\n",
                    "- `/tools` — tools, file changes, todos, subagent & artifact\n",
                    "- `/long` — long streaming text for scroll & interrupt tests\n",
                ],
            )
            .await
        }
        "/approve" => {
            let approval_id = format!("apr_{}", Ulid::new());
            let item_id = format!("it_{}", Ulid::new());
            let (tx, rx) = oneshot::channel();
            pending_approvals
                .lock()
                .unwrap()
                .insert(approval_id.clone(), tx);

            let _ = sink.send(AdapterEvent::ApprovalRequested {
                item_id: item_id.clone(),
                turn_id: turn_id.clone(),
                approval_id: approval_id.clone(),
                akind: ApprovalKind::Command,
                title: "Run cargo test --workspace".to_string(),
                body: "cargo test --workspace".to_string(),
                preview: None,
                options: vec![
                    ApprovalOption::Deny,
                    ApprovalOption::AllowTurn,
                    ApprovalOption::Allow,
                ],
            });

            match rx.await {
                Ok(decision) => {
                    let state = match decision.decision {
                        ApprovalOption::Allow => ApprovalState::Allowed,
                        ApprovalOption::AllowTurn => ApprovalState::AllowedTurn,
                        ApprovalOption::Deny => ApprovalState::Denied,
                    };
                    let _ = sink.send(AdapterEvent::ApprovalResolved {
                        item_id,
                        approval_id,
                        state,
                        by: Some("Echo".to_string()),
                    });
                    let msg = match state {
                        ApprovalState::Denied => "Approval denied. Command was skipped.",
                        _ => "Approval granted. Command exited with code 0.",
                    };
                    emit_streaming_assistant(&sink, &seq_counter, &interrupted, &turn_id, &[msg])
                        .await
                }
                Err(_) => false,
            }
        }
        "/question" => {
            let question_id = format!("q_{}", Ulid::new());
            let item_id = format!("it_{}", Ulid::new());
            let (tx, rx) = oneshot::channel();
            pending_questions
                .lock()
                .unwrap()
                .insert(question_id.clone(), tx);

            let _ = sink.send(AdapterEvent::QuestionAsked {
                item_id: item_id.clone(),
                turn_id: turn_id.clone(),
                question_id: question_id.clone(),
                questions: vec![QuestionPrompt {
                    id: "target".to_string(),
                    text: "Which layout mode should we test first?".to_string(),
                    multi: false,
                    allow_other: true,
                    options: vec![
                        QuestionOption {
                            id: "compact".to_string(),
                            label: "Phone compact".to_string(),
                            desc: Some("Single pane + cover".to_string()),
                        },
                        QuestionOption {
                            id: "wide".to_string(),
                            label: "PC three-column".to_string(),
                            desc: Some("List + session + inspector".to_string()),
                        },
                    ],
                }],
            });

            match rx.await {
                Ok(ans) => {
                    let _ = sink.send(AdapterEvent::QuestionResolved {
                        item_id,
                        question_id,
                        state: QuestionState::Answered,
                        by: Some("Echo".to_string()),
                    });
                    let summary = format!("Received {} answer(s).", ans.answers.len());
                    emit_streaming_assistant(
                        &sink,
                        &seq_counter,
                        &interrupted,
                        &turn_id,
                        &[&summary],
                    )
                    .await
                }
                Err(_) => false,
            }
        }
        "/plan" => {
            let plan_id = format!("it_{}", Ulid::new());
            let plan_item = Item {
                id: plan_id.clone(),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts: now_ms(),
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Plan {
                    markdown: "## Plan\n1. Inspect protocol schema\n2. Implement handler\n3. Verify unit tests"
                        .to_string(),
                    state: PlanState::Proposed,
                },
            };
            let _ = sink.send(AdapterEvent::ItemStarted {
                item: plan_item.clone(),
            });
            let _ = sink.send(AdapterEvent::ItemCompleted { item: plan_item });

            let approval_id = format!("apr_{}", Ulid::new());
            let apr_item_id = format!("it_{}", Ulid::new());
            let (tx, rx) = oneshot::channel();
            pending_approvals
                .lock()
                .unwrap()
                .insert(approval_id.clone(), tx);
            let _ = sink.send(AdapterEvent::ApprovalRequested {
                item_id: apr_item_id.clone(),
                turn_id: turn_id.clone(),
                approval_id: approval_id.clone(),
                akind: ApprovalKind::Plan,
                title: "Proceed with plan".to_string(),
                body: plan_id,
                preview: None,
                options: vec![ApprovalOption::Deny, ApprovalOption::Allow],
            });
            match rx.await {
                Ok(d) => {
                    let state = if d.decision == ApprovalOption::Deny {
                        ApprovalState::Denied
                    } else {
                        ApprovalState::Allowed
                    };
                    let _ = sink.send(AdapterEvent::ApprovalResolved {
                        item_id: apr_item_id,
                        approval_id,
                        state,
                        by: None,
                    });
                    emit_streaming_assistant(
                        &sink,
                        &seq_counter,
                        &interrupted,
                        &turn_id,
                        &["Plan decision recorded."],
                    )
                    .await
                }
                Err(_) => false,
            }
        }
        "/tools" => {
            let ts = now_ms();
            let tool = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Tool {
                    category: ToolCategory::Read,
                    name: "Read".to_string(),
                    verb_key: "tool.read".to_string(),
                    target: "crates/hub-proto/src/lib.rs".to_string(),
                    output: Some(ToolOutput {
                        text: "pub const PROTOCOL_VERSION: u32 = 2;".to_string(),
                        truncated: false,
                        blob: None,
                    }),
                    stats: Some(ToolStats {
                        lines: Some(120),
                        duration_ms: Some(12),
                        ..ToolStats::default()
                    }),
                    images: None,
                },
            };
            let _ = sink.send(AdapterEvent::ItemStarted { item: tool.clone() });
            let _ = sink.send(AdapterEvent::ItemCompleted { item: tool });

            let change = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Change {
                    path: "src/main.rs".to_string(),
                    op: ChangeOp::Modify,
                    added: 12,
                    removed: 3,
                },
            };
            let _ = sink.send(AdapterEvent::ItemCompleted { item: change });

            let todo = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Todo {
                    items: vec![
                        TodoEntry {
                            text: "Inspect source".to_string(),
                            state: TodoItemState::Done,
                        },
                        TodoEntry {
                            text: "Run tests".to_string(),
                            state: TodoItemState::Active,
                        },
                    ],
                },
            };
            let _ = sink.send(AdapterEvent::ItemCompleted { item: todo });

            let sub = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Subagent {
                    agent_id: "sub_1".to_string(),
                    name: "Code Reviewer".to_string(),
                    parent: None,
                    state: SubagentState::Done,
                    summary: Some("All checks passed.".to_string()),
                    tools: 4,
                    started_at: ts,
                    ended_at: Some(ts + 800),
                },
            };
            let _ = sink.send(AdapterEvent::ItemCompleted { item: sub });

            let art = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Artifact {
                    artifact_id: format!("art_{}", Ulid::new()),
                    akind: ArtifactKind::Document,
                    title: "Verification summary".to_string(),
                    blob: None,
                    path: Some("README.md".to_string()),
                },
            };
            let _ = sink.send(AdapterEvent::ItemCompleted { item: art });

            emit_streaming_assistant(
                &sink,
                &seq_counter,
                &interrupted,
                &turn_id,
                &["Completed tool, change, todo, subagent, and artifact showcase."],
            )
            .await
        }
        "/long" => {
            let chunks: Vec<&str> = (0..40)
                .map(|_| "Streaming paragraph chunk for smooth scrolling and interrupt testing. ")
                .collect();
            emit_paced_assistant(
                &sink,
                &seq_counter,
                &interrupted,
                &turn_id,
                &chunks,
                LONG_CHUNK_PACE,
            )
            .await
        }
        _ => {
            let reasoning = Item {
                id: format!("it_{}", Ulid::new()),
                turn: turn_id.clone(),
                seq: EchoSession::next_seq(&seq_counter),
                ts: now_ms(),
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Reasoning {
                    text: "Preparing echo response.".to_string(),
                },
            };
            let _ = sink.send(AdapterEvent::ItemStarted {
                item: reasoning.clone(),
            });
            let _ = sink.send(AdapterEvent::ItemCompleted { item: reasoning });

            let reply = format!("Echo: {prompt}");
            emit_streaming_assistant(&sink, &seq_counter, &interrupted, &turn_id, &[&reply]).await
        }
    };

    let _ = sink.send(AdapterEvent::UsageUpdated {
        usage: SessionUsage {
            context_used: 4_200,
            context_window: 200_000,
            cost_usd: Some(0.0),
            tokens: Some(320),
        },
    });

    let _ = sink.send(AdapterEvent::TurnCompleted {
        turn_id,
        status: if completed {
            TurnStatus::Completed
        } else {
            TurnStatus::Interrupted
        },
        ended_at: now_ms(),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn echo_adapter_probe_and_basic_turn() {
        let adapter = EchoAdapter::new();
        let probe = adapter.probe(&LoginEnv::default()).await;
        assert!(probe.installed);
        assert_eq!(probe.id, HarnessId::Echo);
        assert_eq!(probe.state, HarnessState::Ready);

        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut session = adapter
            .open(
                OpenSpec {
                    cwd: PathBuf::from("/tmp"),
                    native_id: None,
                    fork: false,
                    title: Some("Test".into()),
                    config: ConfigPatch::default(),
                },
                tx,
            )
            .await
            .unwrap();

        let _turn = session
            .send(
                UserInput {
                    text: "hello world".into(),
                    ..UserInput::default()
                },
                SendMode::New,
            )
            .await
            .unwrap();

        let mut saw_delta = false;
        let mut saw_complete = false;
        while let Some(ev) = rx.recv().await {
            match ev {
                AdapterEvent::ItemDelta { text, .. } => {
                    if text.contains("hello world") {
                        saw_delta = true;
                    }
                }
                AdapterEvent::TurnCompleted { status, .. } => {
                    assert_eq!(status, TurnStatus::Completed);
                    saw_complete = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_delta);
        assert!(saw_complete);
    }

    #[tokio::test]
    async fn echo_adapter_approval_and_question_roundtrip() {
        let adapter = EchoAdapter::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut session = adapter
            .open(
                OpenSpec {
                    cwd: PathBuf::from("/tmp"),
                    native_id: None,
                    fork: false,
                    title: None,
                    config: ConfigPatch::default(),
                },
                tx,
            )
            .await
            .unwrap();

        session
            .send(
                UserInput {
                    text: "/approve".into(),
                    ..UserInput::default()
                },
                SendMode::New,
            )
            .await
            .unwrap();

        let approval_id = loop {
            match rx.recv().await.unwrap() {
                AdapterEvent::ApprovalRequested { approval_id, .. } => break approval_id,
                _ => continue,
            }
        };

        session
            .answer_approval(
                &approval_id,
                ApprovalDecision {
                    decision: ApprovalOption::Allow,
                    note: None,
                },
            )
            .await
            .unwrap();

        let mut resolved = false;
        while let Some(ev) = rx.recv().await {
            match ev {
                AdapterEvent::ApprovalResolved { state, .. } => {
                    assert_eq!(state, ApprovalState::Allowed);
                    resolved = true;
                }
                AdapterEvent::TurnCompleted { status, .. } => {
                    assert_eq!(status, TurnStatus::Completed);
                    break;
                }
                _ => {}
            }
        }
        assert!(resolved);
    }

    #[tokio::test]
    async fn echo_adapter_tools_and_config_and_queue() {
        let adapter = EchoAdapter::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut session = adapter
            .open(
                OpenSpec {
                    cwd: PathBuf::from("/tmp"),
                    native_id: None,
                    fork: false,
                    title: None,
                    config: ConfigPatch::default(),
                },
                tx,
            )
            .await
            .unwrap();

        let applied = session
            .set_config(ConfigPatch {
                mode: Some("plan".into()),
                ..ConfigPatch::default()
            })
            .await
            .unwrap();
        assert_eq!(applied.config.norm, NormMode::Plan);

        let q = session
            .send(
                UserInput {
                    text: "queued message".into(),
                    ..UserInput::default()
                },
                SendMode::NativeQueue,
            )
            .await
            .unwrap();
        assert_eq!(session.native_queue().await.unwrap().len(), 1);
        session.remove_native_queued(&q.turn_id).await.unwrap();
        assert!(session.native_queue().await.unwrap().is_empty());

        session
            .send(
                UserInput {
                    text: "/tools".into(),
                    ..UserInput::default()
                },
                SendMode::New,
            )
            .await
            .unwrap();

        let mut saw_subagent = false;
        while let Some(ev) = rx.recv().await {
            match ev {
                AdapterEvent::ItemCompleted {
                    item:
                        Item {
                            payload: ItemPayload::Subagent { .. },
                            ..
                        },
                } => saw_subagent = true,
                AdapterEvent::TurnCompleted { .. } => break,
                _ => {}
            }
        }
        assert!(saw_subagent);
    }
}
