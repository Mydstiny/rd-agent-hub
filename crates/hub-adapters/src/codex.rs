use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, IncomingJsonRpc, IncrementalJsonlCursor, InlineSupport,
    JsonRpcClient, ProcessSpawner, ProgramStamp, ReadyAttachment, RealProcessSpawner,
    RecentlyClosedTracker, SpawnRequest, count_diff_lines, env_dir, exit_notice_data, exit_reason,
    file_mtime_ms, file_signature, file_signature_changed, global_downgrade_cache,
    is_file_recently_modified, is_method_unsupported_error, locate_binary, make_id, now_ms,
    probe_binary_version, program_stamp, read_attachments, read_jsonl_or_zstd,
    read_jsonl_or_zstd_head, rpc_id_key, run_cli_oneshot, stable_id, text_with_file_paths,
    turn_failure_data,
};
use crate::history_cache::HistoryCache;
use crate::tool_results::{SplitToolResult, bounded_tool_output, split_tool_result};
use crate::transcript_state::{QUIET_TOOL_TIMEOUT, TranscriptStates, codex_turn};
use crate::watch::{WatchEmitter, spawn_watch};
use crate::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, BgSnapshot,
    ConfigPatch, EnvSnapshot, EventSink, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef,
    ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq,
    ProbeResult, QuestionAnswers, QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode,
    SpectateHandle, TurnRef, UserInput,
};
use async_trait::async_trait;
use hub_proto::{
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgQueueItem, BgState, BgTerminal,
    Capabilities, ChangeOp, ComputerCap, EnvCapabilities, EnvMcp, EnvMcpState, EnvPlugin, EnvSkill,
    EnvState, HarnessId, HarnessState, ImageCap, Item, ItemPayload, ItemStatus, ModeInfo,
    ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState, QuestionOption,
    QuestionPrompt, QuestionState, Quota, QuotaLimited, QuotaState, QuotaWindow, QuotaWindowKind,
    ReadCap, RewindCap, SessionConfig, SessionUsage, StreamingCap, SubagentState, TodoEntry,
    TodoItemState, ToolOutput, ToolStats, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex as AsyncMutex;

pub const CODEX_INTERRUPT_TIMEOUT: Duration = Duration::from_secs(5);
const CODEX_BACKOFF_MAX_SECS: u64 = 30;
const CODEX_HEALTHY_RESET_SECS: u64 = 30;

/// Exponential crash-restart backoff: 1s, 2s, 4s, 8s, 16s, capped at 30s (`04-adapters.md §2.1`, `P1-16`).
pub fn codex_backoff_duration(consecutive_crashes: u32) -> Duration {
    if consecutive_crashes == 0 {
        return Duration::ZERO;
    }
    let shift = (consecutive_crashes - 1).min(5);
    let secs = (1u64 << shift).min(CODEX_BACKOFF_MAX_SECS);
    Duration::from_secs(secs)
}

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
        // Computer use (the `cua` agent) shows up as Computer tool items; the Hub only reads them.
        computer: ComputerCap::Actions,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CodexModeSpec {
    pub id: &'static str,
    pub norm: NormMode,
    pub approval_policy: Option<&'static str>,
    pub sandbox_mode: Option<&'static str>,
    pub sandbox_policy_type: Option<&'static str>,
    pub collaboration_mode: Option<&'static str>,
}

/// Maps Hub mode IDs to exact Codex app-server parameters (`P1-16`, `04-adapters.md §2.6`):
/// - `native`: omits all policy overrides to preserve user's `~/.codex/config.toml`
/// - `read_only` / `ask`: `on-request` + `read-only` / `readOnly`
/// - `plan`: `on-request` + `read-only` / `readOnly` + `collaborationMode: "plan"`
/// - `auto_edit`: `on-request` + `workspace-write` / `workspaceWrite`
/// - `full`: `never` + `danger-full-access` / `dangerFullAccess`
fn map_codex_mode(mode: &str) -> CodexModeSpec {
    match mode {
        "native" => CodexModeSpec {
            id: "native",
            norm: NormMode::Native,
            approval_policy: None,
            sandbox_mode: None,
            sandbox_policy_type: None,
            collaboration_mode: None,
        },
        "read_only" | "read-only" => CodexModeSpec {
            id: "read_only",
            norm: NormMode::ReadOnly,
            approval_policy: Some("on-request"),
            sandbox_mode: Some("read-only"),
            sandbox_policy_type: Some("readOnly"),
            collaboration_mode: None,
        },
        "plan" => CodexModeSpec {
            id: "plan",
            norm: NormMode::Plan,
            approval_policy: Some("on-request"),
            sandbox_mode: Some("read-only"),
            sandbox_policy_type: Some("readOnly"),
            collaboration_mode: Some("plan"),
        },
        "ask" => CodexModeSpec {
            id: "ask",
            norm: NormMode::Ask,
            approval_policy: Some("on-request"),
            sandbox_mode: Some("read-only"),
            sandbox_policy_type: Some("readOnly"),
            collaboration_mode: None,
        },
        "full" | "danger-full-access" => CodexModeSpec {
            id: "full",
            norm: NormMode::Full,
            approval_policy: Some("never"),
            sandbox_mode: Some("danger-full-access"),
            sandbox_policy_type: Some("dangerFullAccess"),
            collaboration_mode: None,
        },
        _ => CodexModeSpec {
            id: "auto_edit",
            norm: NormMode::AutoEdit,
            approval_policy: Some("on-request"),
            sandbox_mode: Some("workspace-write"),
            sandbox_policy_type: Some("workspaceWrite"),
            collaboration_mode: None,
        },
    }
}

#[derive(Debug, Clone)]
struct PendingServerReq {
    rpc_id: Value,
    method: String,
    item_id: String,
    requested_permissions: Option<Value>,
    elicitation_schema: Option<Value>,
}

struct SessionRoute {
    sink: EventSink,
    seq: AtomicU64,
    turn_index: AtomicU64,
    current_turn_id: Mutex<Option<String>>,
    turn_history: Mutex<Vec<String>>,
    item_offsets: Mutex<HashMap<String, usize>>,
    pending_approvals: Mutex<HashMap<String, PendingServerReq>>,
    pending_questions: Mutex<HashMap<String, PendingServerReq>>,
    /// The thread's own queue, as last heard from the app-server.
    native_queue: Mutex<Vec<QueuedMessage>>,
    /// The error text last shown, so the end of the turn does not repeat it.
    shown_error: Mutex<Option<String>>,
}

impl SessionRoute {
    fn new(sink: EventSink) -> Self {
        Self {
            sink,
            seq: AtomicU64::new(0),
            turn_index: AtomicU64::new(0),
            current_turn_id: Mutex::new(None),
            turn_history: Mutex::new(Vec::new()),
            item_offsets: Mutex::new(HashMap::new()),
            pending_approvals: Mutex::new(HashMap::new()),
            pending_questions: Mutex::new(HashMap::new()),
            native_queue: Mutex::new(Vec::new()),
            shown_error: Mutex::new(None),
        }
    }

    /// The app-server closed one of its requests itself (the turn was stopped, someone else
    /// answered): nobody can answer it here any more.
    fn withdraw_request(&self, rpc_id: &Value) {
        let wanted = rpc_id_key(rpc_id);
        let take = |map: &Mutex<HashMap<String, PendingServerReq>>| {
            let mut map = map.lock().unwrap();
            let id = map
                .iter()
                .find(|(_, r)| rpc_id_key(&r.rpc_id) == wanted)
                .map(|(id, _)| id.clone())?;
            map.remove(&id).map(|r| (id, r.item_id))
        };
        if let Some((approval_id, item_id)) = take(&self.pending_approvals) {
            let _ = self.sink.send(AdapterEvent::ApprovalResolved {
                item_id,
                approval_id,
                state: ApprovalState::Cancelled,
                by: None,
            });
        }
        if let Some((question_id, item_id)) = take(&self.pending_questions) {
            let _ = self.sink.send(AdapterEvent::QuestionResolved {
                item_id,
                question_id,
                state: QuestionState::Cancelled,
                by: None,
            });
        }
    }

    fn record_turn(&self, turn_id: &str) {
        let mut hist = self.turn_history.lock().unwrap();
        if hist.last().map(String::as_str) != Some(turn_id) && !hist.iter().any(|t| t == turn_id) {
            hist.push(turn_id.to_string());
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

#[derive(Default)]
struct CrashBackoffState {
    consecutive_crashes: u32,
    next_allowed_spawn: Option<Instant>,
    daemon_started_at: Option<Instant>,
}

struct CodexDaemon {
    rpc: Arc<JsonRpcClient>,
    routes: Arc<Mutex<HashMap<String, Arc<SessionRoute>>>>,
    /// Subagent thread → the thread that spawned it.
    parents: Mutex<HashMap<String, String>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    /// `auth.json`'s mtime when this app-server started. It reads the account once at startup, so after the user
    /// switches accounts it keeps answering (or failing) for the old one.
    auth_stamp: Option<SystemTime>,
    /// The program it runs: another one is there after an update or a change of source.
    program: Option<ProgramStamp>,
    /// The `auth.json` it was started with, to tell whether the account has changed since.
    auth_file: Option<PathBuf>,
    /// Set before the Hub stops this app-server on purpose (account switch, one-shot quota read, failed handshake):
    /// its exit is then not a crash — no notices, no backoff, and the shared slot is left alone.
    retired: AtomicBool,
    /// The threads it lists; a new app-server lists them in full first.
    listing: Arc<crate::codex_listing::CodexListing>,
}

impl CodexDaemon {
    /// The session a message is about. Only a message that names no thread may fall back to the
    /// one open session; one about an unknown thread belongs to nobody here.
    fn find_route(&self, params: &Value) -> Option<Arc<SessionRoute>> {
        let guard = self.routes.lock().unwrap();
        match codex_thread_id(params) {
            Some(id) => guard.get(id).cloned(),
            None if guard.len() == 1 => guard.values().next().cloned(),
            None => None,
        }
    }

    /// The open session a subagent thread works for.
    fn find_parent_route(&self, params: &Value) -> Option<Arc<SessionRoute>> {
        let mut id = codex_thread_id(params)?.to_string();
        let parents = self.parents.lock().unwrap();
        let routes = self.routes.lock().unwrap();
        // Bounded in case the records ever form a circle.
        for _ in 0..16 {
            id = parents.get(&id)?.clone();
            if let Some(route) = routes.get(&id) {
                return Some(Arc::clone(route));
            }
        }
        None
    }

    fn remember_parent(&self, thread: &Value) {
        let parent = thread
            .get("parentThreadId")
            .or_else(|| thread.pointer("/source/subAgent/thread_spawn/parent_thread_id"))
            .and_then(Value::as_str);
        if let (Some(id), Some(parent)) = (thread.get("id").and_then(Value::as_str), parent) {
            self.parents
                .lock()
                .unwrap()
                .insert(id.to_string(), parent.to_string());
        }
    }
}

fn codex_thread_id(params: &Value) -> Option<&str> {
    params
        .get("threadId")
        .or_else(|| params.pointer("/thread/id"))
        .and_then(Value::as_str)
}

/// Codex App Server adapter (`codex app-server` JSON-RPC 2.0 over stdio, 04-adapters.md section 2).
pub struct CodexAdapter {
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    codex_home_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    daemon: Arc<AsyncMutex<Option<Arc<CodexDaemon>>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    /// The login (`auth_stamp`) `last_quota` was read under.
    last_quota_stamp: Mutex<Option<SystemTime>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    crash_backoff: Arc<Mutex<CrashBackoffState>>,
    interrupt_timeout: Duration,
    rollouts: Arc<TranscriptStates>,
    history: Arc<HistoryCache>,
}

impl CodexAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self::with_shared_manual_paths(crate::shared_manual_path_single(
            HarnessId::Codex,
            manual_path,
        ))
    }

    pub fn with_shared_manual_paths(manual_paths: crate::SharedManualPaths) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            codex_home_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            last_quota: Arc::new(Mutex::new(None)),
            last_quota_stamp: Mutex::new(None),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            crash_backoff: Arc::new(Mutex::new(CrashBackoffState::default())),
            interrupt_timeout: CODEX_INTERRUPT_TIMEOUT,
            rollouts: Arc::new(TranscriptStates::new(codex_turn)),
            history: Arc::new(HistoryCache::default()),
        }
    }

    /// Creates an adapter backed by a custom `ProcessSpawner` (e.g. `FakeProcessSpawner`) for offline replay tests.
    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        codex_home_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_paths: crate::new_shared_manual_paths(),
            spawner,
            fake_exe: Some(fake_exe),
            codex_home_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            daemon: Arc::new(AsyncMutex::new(None)),
            last_quota: Arc::new(Mutex::new(None)),
            last_quota_stamp: Mutex::new(None),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            crash_backoff: Arc::new(Mutex::new(CrashBackoffState::default())),
            interrupt_timeout: CODEX_INTERRUPT_TIMEOUT,
            rollouts: Arc::new(TranscriptStates::new(codex_turn)),
            history: Arc::new(HistoryCache::default()),
        }
    }

    /// Configures a shorter interrupt timeout for deterministic unit tests.
    pub fn with_interrupt_timeout(mut self, timeout: Duration) -> Self {
        self.interrupt_timeout = timeout;
        self
    }

    fn codex_home(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.codex_home_override {
            return Some(custom.clone());
        }
        let env = self.last_env.lock().unwrap().clone();
        env_dir(&env, "CODEX_HOME").or_else(|| dirs::home_dir().map(|h| h.join(".codex")))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Codex)
            .map(|p| p.to_string_lossy().into_owned());
        locate_binary("codex", manual.as_deref(), env)
            .or_else(|| crate::desktop_apps::bundled_engine(HarnessId::Codex))
    }

    /// Whether a new process would run another program than `running`. One that is gone for the moment (an update
    /// in progress) does not count.
    fn program_changed(&self, running: &Option<ProgramStamp>) -> bool {
        let env = self.last_env.lock().unwrap().clone();
        let now = self.resolve_exe(&env).and_then(|exe| program_stamp(&exe));
        now.is_some() && now != *running
    }

    /// Whether another Codex (terminal, editor, desktop app) runs a turn in this thread.
    async fn is_busy_elsewhere(&self, thread_id: &str) -> bool {
        if let Some(daemon) = self.daemon.lock().await.as_ref()
            && daemon.routes.lock().unwrap().contains_key(thread_id)
        {
            return false;
        }
        let Some(home) = self.codex_home() else {
            return false;
        };
        let rollouts = Arc::clone(&self.rollouts);
        let closed = Arc::clone(&self.recently_closed);
        let id = thread_id.to_string();
        tokio::task::spawn_blocking(move || {
            let mut files = Vec::new();
            collect_rollout_files(&home.join("sessions"), &mut files);
            files
                .iter()
                .any(|p| codex_rollout_is_named(p, &id) && rollouts.busy_elsewhere(&id, p, &closed))
        })
        .await
        .unwrap_or(false)
    }

    /// Modification time of the Codex login (`$CODEX_HOME/auth.json`); it changes when the user switches accounts.
    fn auth_stamp(&self) -> Option<SystemTime> {
        codex_auth_stamp(&self.codex_home()?.join("auth.json"))
    }

    async fn ensure_daemon(&self, cwd: &Path) -> AdapterResult<Arc<CodexDaemon>> {
        let mut guard = self.daemon.lock().await;
        if let Some(ref d) = *guard {
            let switched = d.auth_stamp != self.auth_stamp() || self.program_changed(&d.program);
            let idle = d.routes.lock().unwrap().is_empty();
            if !(switched && idle) {
                return Ok(Arc::clone(d));
            }
            // The account or the program changed and nothing runs on the old app-server: replace it, so models, new
            // sessions and quota all follow the account and version the user has now.
            if let Some(old) = guard.take() {
                old.retired.store(true, Ordering::SeqCst);
                old.rpc.shutdown().await;
            }
            *self.last_quota.lock().unwrap() = None;
        }

        // Apply exponential backoff if a previous app-server crashed recently (P1-16)
        let wait_until = self.crash_backoff.lock().unwrap().next_allowed_spawn;
        if let Some(deadline) = wait_until {
            let now = Instant::now();
            if deadline > now {
                tokio::time::sleep(deadline.saturating_duration_since(now)).await;
            }
        }

        let daemon = self.spawn_daemon(cwd, true).await?;
        *guard = Some(Arc::clone(&daemon));
        Ok(daemon)
    }

    /// Starts `codex app-server` and completes the handshake. `shared`: the adapter's long-lived app-server (its
    /// crashes feed the backoff and empty the shared slot); otherwise a one-shot the caller stops itself. A failed
    /// handshake stops the process instead of leaving it running unowned.
    async fn spawn_daemon(&self, cwd: &Path, shared: bool) -> AdapterResult<Arc<CodexDaemon>> {
        let auth_stamp = self.auth_stamp();
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let program = program_stamp(&exe);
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
            parents: Mutex::new(HashMap::new()),
            last_quota: Arc::clone(&self.last_quota),
            auth_stamp,
            program,
            auth_file: self.codex_home().map(|h| h.join("auth.json")),
            retired: AtomicBool::new(false),
            listing: Arc::default(),
        });

        if shared {
            let mut bo = self.crash_backoff.lock().unwrap();
            bo.daemon_started_at = Some(Instant::now());
            bo.next_allowed_spawn = None;
        }

        let daemon_for_loop = Arc::clone(&daemon);
        let daemon_slot = Arc::clone(&self.daemon);
        let backoff_slot = Arc::clone(&self.crash_backoff);
        let recently_closed = Arc::clone(&self.recently_closed);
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
                        if !shared || daemon_for_loop.retired.load(Ordering::SeqCst) {
                            break;
                        }
                        let routes: Vec<(String, Arc<SessionRoute>)> =
                            daemon_for_loop.routes.lock().unwrap().drain().collect();
                        for (thread_id, route) in &routes {
                            // Its rollout may end in the middle of a turn nobody runs any more.
                            recently_closed.record(thread_id);
                            let active_turn = route.current_turn_id.lock().unwrap().take();
                            let turn_id =
                                active_turn.clone().unwrap_or_else(|| "turn_0".to_string());
                            let _ = route.sink.send(AdapterEvent::Notice {
                                turn_id: turn_id.clone(),
                                level: NoticeLevel::Error,
                                code: NoticeCode::HarnessError,
                                data: Some(exit_notice_data(&stderr_tail)),
                            });
                            if let Some(tid) = active_turn {
                                let _ = route.sink.send(AdapterEvent::TurnCompleted {
                                    turn_id: tid,
                                    status: TurnStatus::Failed,
                                    ended_at: now_ms(),
                                });
                            }
                        }
                        {
                            let mut bo = backoff_slot.lock().unwrap();
                            let was_healthy = bo.daemon_started_at.is_some_and(|t| {
                                t.elapsed() >= Duration::from_secs(CODEX_HEALTHY_RESET_SECS)
                            });
                            bo.consecutive_crashes = if was_healthy {
                                1
                            } else {
                                bo.consecutive_crashes.saturating_add(1)
                            };
                            let delay = codex_backoff_duration(bo.consecutive_crashes);
                            bo.next_allowed_spawn = Some(Instant::now() + delay);
                            bo.daemon_started_at = None;
                        }
                        let mut slot = daemon_slot.lock().await;
                        if slot
                            .as_ref()
                            .is_some_and(|d| Arc::ptr_eq(d, &daemon_for_loop))
                        {
                            *slot = None;
                        }
                        drop(slot);
                        // Last, so that a session reopened at once gets a new app-server.
                        for (_, route) in &routes {
                            let _ = route.sink.send(AdapterEvent::Exited {
                                reason: exit_reason(&stderr_tail),
                            });
                        }
                        break;
                    }
                }
            }
        });

        // Handshake: initialize + initialized (clientInfo.name uses underscore per P3-04 & 04-adapters.md §2.1)
        let handshake = async {
            rpc.request(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "rd_agent_hub",
                        "title": "RD Agent Hub",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "capabilities": {
                        "experimentalApi": true
                    }
                }),
            )
            .await?;
            rpc.notify("initialized", json!({})).await
        };
        if let Err(e) = handshake.await {
            daemon.retired.store(true, Ordering::SeqCst);
            rpc.shutdown().await;
            return Err(e);
        }
        Ok(daemon)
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

/// The rollout whose file name carries the thread id, newest first; files named otherwise are
/// opened, the 400 most recent ones.
fn find_codex_rollout(home: &Path, thread_id: &str) -> Option<PathBuf> {
    let mut files = Vec::new();
    collect_rollout_files(&home.join("sessions"), &mut files);
    let mut dated: Vec<(i64, PathBuf)> =
        files.into_iter().map(|p| (file_mtime_ms(&p), p)).collect();
    dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));
    let named = dated
        .iter()
        .position(|(_, p)| codex_rollout_is_named(p, thread_id));
    if let Some(i) = named {
        return Some(dated.swap_remove(i).1);
    }
    dated
        .into_iter()
        .take(400)
        .map(|(_, p)| p)
        .find(|p| parse_codex_rollout_meta(p).is_some_and(|m| m.native_id == thread_id))
}

fn codex_rollout_is_named(path: &Path, thread_id: &str) -> bool {
    path.file_name()
        .and_then(|s| s.to_str())
        .is_some_and(|n| n.contains(thread_id))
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
        let mut caps = codex_capabilities();
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Codex, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Codex, v, &mut caps);
        }
        ProbeResult {
            id: HarnessId::Codex,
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
        let codex_home = self.codex_home();
        let defaults = read_codex_user_defaults(codex_home.as_deref());
        let names = read_codex_thread_names(codex_home.as_deref());
        // Start app-server daemon on demand when Codex is installed (P1-16); fall back to rollout scan if unavailable.
        let daemon_cwd = q.cwd.as_deref().unwrap_or(Path::new("."));
        if let Ok(daemon) = self.ensure_daemon(daemon_cwd).await {
            // Everything at once, as the Hub asks every minute: kept and brought up to date cheaply. Other queries
            // are always answered in full: Codex's index would pick by the old folder.
            if q.cwd.is_none()
                && !q.archived
                && q.cursor.is_none()
                && q.limit >= crate::codex_listing::PAGE
                && let Some(rows) = daemon.listing.rows(&daemon.rpc).await
            {
                let items = codex_listed_metas(&rows, codex_home, &defaults, &names).await;
                return Ok(Page { items, next: None });
            }
            let mut params = json!({
                "archived": q.archived,
                "limit": q.limit.clamp(1, crate::codex_listing::PAGE),
                "sourceKinds": ["cli", "vscode", "appServer"],
            });
            if let Some(ref cwd) = q.cwd {
                params["cwd"] = Value::String(cwd.to_string_lossy().into_owned());
            }
            if let Some(ref cur) = q.cursor {
                params["cursor"] = Value::String(cur.clone());
            }
            if let Ok(res) = daemon.rpc.request("thread/list", params).await {
                let rows = res
                    .get("data")
                    .or_else(|| res.get("threads"))
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let items = codex_listed_metas(rows, codex_home, &defaults, &names).await;
                let next = res
                    .get("nextCursor")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                return Ok(Page { items, next });
            }
        }

        let archived = q.archived;
        let want_cwd = q.cwd.clone();
        let limit = if q.limit == 0 { 500 } else { q.limit.min(2000) };
        let metas = tokio::task::spawn_blocking(move || {
            let Some(home) = codex_home else {
                return Vec::new();
            };
            let mut files = Vec::new();
            collect_rollout_files(&home.join("sessions"), &mut files);
            let mut dated: Vec<(i64, PathBuf)> =
                files.into_iter().map(|p| (file_mtime_ms(&p), p)).collect();
            dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));

            let max_scan = if want_cwd.is_some() {
                limit.saturating_mul(4).clamp(400, 3000)
            } else {
                limit.saturating_mul(2).clamp(200, 3000)
            };
            let mut metas = Vec::new();
            for (_, path) in dated.into_iter().take(max_scan) {
                if let Some(head) = parse_codex_rollout_head(&path, &defaults, &names) {
                    if head.subagent {
                        continue;
                    }
                    let meta = head.meta;
                    if archived != meta.archived {
                        continue;
                    }
                    if let Some(ref cwd) = want_cwd
                        && &meta.cwd != cwd
                    {
                        continue;
                    }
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
        let codex_home = self.codex_home();
        let want_id = native_id.to_string();
        let parse_id = want_id.clone();
        let found = self
            .history
            .read(
                native_id,
                page,
                move || {
                    let path = find_codex_rollout(&codex_home?, &want_id)?;
                    let key = vec![(path.clone(), file_signature(&path)?)];
                    Some((path, key))
                },
                move |path| parse_codex_rollout_items(path, &parse_id),
            )
            .await;
        if !matches!(found, Err(AdapterError::NotFound(_))) {
            return found;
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

    async fn list_subagents(&self, native_id: &str) -> AdapterResult<Vec<Item>> {
        let Some(home) = self.codex_home() else {
            return Ok(Vec::new());
        };
        let parent = native_id.to_string();
        Ok(
            tokio::task::spawn_blocking(move || codex_subagent_items(&home, &parent, now_ms()))
                .await
                .unwrap_or_default(),
        )
    }

    async fn read_subagent_items(
        &self,
        native_id: &str,
        agent_id: &str,
        page: PageReq,
    ) -> AdapterResult<HistoryPage> {
        // Codex subagents are threads of their own: read the child's rollout, but only for a
        // child recorded under this parent.
        let Some(home) = self.codex_home() else {
            return Err(AdapterError::NotFound(agent_id.to_string()));
        };
        let (parent, child) = (native_id.to_string(), agent_id.to_string());
        let known = tokio::task::spawn_blocking(move || {
            codex_subagent_items(&home, &parent, 0)
                .iter()
                .any(|it| matches!(&it.payload, ItemPayload::Subagent { agent_id, .. } if *agent_id == child))
        })
        .await
        .unwrap_or(false);
        if !known {
            return Err(AdapterError::NotFound(agent_id.to_string()));
        }
        let mut hist = self.read_history(agent_id, page).await?;
        for it in &mut hist.items {
            it.agent = Some(agent_id.to_string());
        }
        Ok(hist)
    }

    async fn read_usage(&self, native_id: &str) -> Option<SessionUsage> {
        let codex_home = self.codex_home()?;
        let want_id = native_id.to_string();
        tokio::task::spawn_blocking(move || {
            let mut files = Vec::new();
            collect_rollout_files(&codex_home.join("sessions"), &mut files);
            let path = files.into_iter().find(|p| {
                p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|n| n.contains(&want_id))
            })?;
            codex_rollout_tail_usage(&path)
        })
        .await
        .ok()
        .flatten()
    }

    async fn read_config(&self, native_id: &str) -> Option<SessionConfig> {
        let codex_home = self.codex_home()?;
        let want_id = native_id.to_string();
        tokio::task::spawn_blocking(move || {
            let defaults = read_codex_user_defaults(Some(&codex_home));
            let mut files = Vec::new();
            collect_rollout_files(&codex_home.join("sessions"), &mut files);
            let path = files.into_iter().find(|p| {
                p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|n| n.contains(&want_id))
            })?;
            codex_rollout_tail_config(&path, &defaults)
        })
        .await
        .ok()
        .flatten()
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        if let Some(ref tid) = spec.native_id
            && !spec.fork
            && self.is_busy_elsewhere(tid).await
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }
        let daemon = self.ensure_daemon(&spec.cwd).await?;
        let default_mode = if spec.native_id.is_some() {
            "native"
        } else {
            "auto_edit"
        };
        let mode_spec = map_codex_mode(spec.config.mode.as_deref().unwrap_or(default_mode));

        let mut req_params = json!({
            "cwd": spec.cwd.to_string_lossy(),
        });
        // Preserve user config when mode is `native` (do not send policy overrides, P1-16)
        if let Some(approval_policy) = mode_spec.approval_policy {
            req_params["approvalPolicy"] = Value::String(approval_policy.to_string());
        }
        if let Some(sandbox_mode) = mode_spec.sandbox_mode {
            req_params["sandbox"] = Value::String(sandbox_mode.to_string());
        }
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
        // Seed ordered turn history from resumed/forked thread if returned
        if let Some(turns) = res
            .get("thread")
            .and_then(|t| t.get("turns"))
            .and_then(Value::as_array)
        {
            for t in turns {
                if let Some(tid) = t.get("id").and_then(Value::as_str) {
                    route.record_turn(tid);
                }
            }
        }
        daemon
            .routes
            .lock()
            .unwrap()
            .insert(thread_id.clone(), Arc::clone(&route));
        if daemon.rpc.has_exited() {
            // It died in between: its end was already announced, to everyone but this session.
            daemon.routes.lock().unwrap().remove(&thread_id);
            return Err(AdapterError::Protocol(
                "the Codex app-server ended while the session was opening".to_string(),
            ));
        }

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
            recently_closed: Arc::clone(&self.recently_closed),
            config: SessionConfig {
                model,
                effort,
                mode: mode_spec.id.to_string(),
                norm: mode_spec.norm,
                fast: spec.config.fast,
            },
            interrupt_timeout: self.interrupt_timeout,
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let managed_ids: HashSet<String> = match self.daemon.lock().await.clone() {
            Some(d) => d.routes.lock().unwrap().keys().cloned().collect(),
            None => HashSet::new(),
        };
        let codex_home = self.codex_home();
        let recently_closed = Arc::clone(&self.recently_closed);
        let rollouts = Arc::clone(&self.rollouts);
        let active = tokio::task::spawn_blocking(move || {
            let Some(home) = codex_home else {
                return Vec::new();
            };
            let mut paths = Vec::new();
            collect_rollout_files(&home.join("sessions"), &mut paths);
            let mut active = Vec::new();
            for path in paths {
                // Fast mtime pre-filter before opening/decompressing historical rollouts.
                if !is_file_recently_modified(&path, QUIET_TOOL_TIMEOUT)
                    || !rollouts.busy_elsewhere("", &path, &recently_closed)
                {
                    continue;
                }
                // Subagent threads (guardian reviewers, spawned workers) have no session row.
                if let Some(head) =
                    parse_codex_rollout_head(&path, &CodexUserDefaults::default(), &HashMap::new())
                    && !head.subagent
                    && !managed_ids.contains(&head.meta.native_id)
                    && !recently_closed.wrote_last(&head.meta.native_id, &path)
                {
                    active.push(ExternalActivity {
                        native_id: head.meta.native_id,
                        pid: None,
                        busy: true,
                    });
                }
            }
            active
        })
        .await
        .unwrap_or_default();
        Ok(active)
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let codex_home = self.codex_home();
        let want_id = native_id.to_string();
        let path = tokio::task::spawn_blocking(move || find_codex_rollout(&codex_home?, &want_id))
            .await
            .ok()
            .flatten()
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;

        let native_owned = native_id.to_string();
        let is_compressed = path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"));
        if is_compressed {
            // Compressed rollouts are archived and rarely change: re-parse on a new signature,
            // but still push by content version so a later result is never dropped (B14).
            let (mut sig, mut emitter) = (None, WatchEmitter::new());
            return Ok(spawn_watch(path.clone(), sink, move || {
                if !file_signature_changed(&path, &mut sig) {
                    return Vec::new();
                }
                parse_codex_rollout_items(&path, &native_owned)
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|item| emitter.event_for(item))
                    .collect()
            }));
        }
        let mut watch = CodexRolloutWatch::new(path.clone(), &native_owned);
        Ok(spawn_watch(path, sink, move || watch.poll()))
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
        // Prioritize user's configured default model & reasoning effort from ~/.codex/config.toml
        let defaults = read_codex_user_defaults(self.codex_home().as_deref());
        if let Some(ref def_model) = defaults.model
            && let Some(pos) = models.iter().position(|m| m.id == *def_model)
        {
            if let Some(ref def_effort) = defaults.effort {
                if !models[pos].efforts.is_empty() && !models[pos].efforts.contains(def_effort) {
                    models[pos].efforts.push(def_effort.clone());
                }
                models[pos].default_effort = Some(def_effort.clone());
            }
            if pos > 0 {
                let picked = models.remove(pos);
                models.insert(0, picked);
            }
        }
        if !models.is_empty() {
            *self.cached_models.lock().unwrap() = models.clone();
        }
        Ok(models)
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        // Start app-server daemon on demand when Codex is installed so quota is always readable (P1-16, 04-adapters §2.6)
        let stamp = self.auth_stamp();
        if let Ok(daemon) = self.ensure_daemon(Path::new(".")).await {
            let read = if daemon.auth_stamp == stamp {
                daemon
                    .rpc
                    .request("account/rateLimits/read", json!({}))
                    .await
            } else {
                // The account changed while a session still runs on the shared app-server (it keeps the old login
                // until it is idle): read the new account's limits from a one-shot app-server.
                match self.spawn_daemon(Path::new("."), false).await {
                    Ok(once) => {
                        let res = once.rpc.request("account/rateLimits/read", json!({})).await;
                        once.retired.store(true, Ordering::SeqCst);
                        once.rpc.shutdown().await;
                        res
                    }
                    Err(e) => Err(e),
                }
            };
            if let Ok(res) = read
                && let Some(q) = parse_codex_rate_limits(&res)
            {
                *self.last_quota.lock().unwrap() = Some(q.clone());
                *self.last_quota_stamp.lock().unwrap() = stamp;
                return Ok(QuotaSnapshot { quota: q });
            }
        }

        // The last good reading, unless it belongs to the account the user switched away from.
        if *self.last_quota_stamp.lock().unwrap() == stamp
            && let Some(cached) = self.last_quota.lock().unwrap().clone()
        {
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
                reason: None,
            },
        })
    }

    async fn environment(&self, cwd: &Path) -> AdapterResult<EnvSnapshot> {
        let daemon = self.ensure_daemon(cwd).await?;
        let mut env = EnvState::default();
        let cwd_str = cwd.to_string_lossy().into_owned();
        let env_timeout = Some(Duration::from_secs(5));

        let (skills_res, plugins_res, mcp_res) = tokio::join!(
            daemon.rpc.request_with_timeout(
                "skills/list",
                json!({ "cwds": [&cwd_str] }),
                env_timeout
            ),
            daemon.rpc.request_with_timeout(
                "plugin/list",
                json!({ "cwds": [&cwd_str] }),
                env_timeout
            ),
            daemon
                .rpc
                .request_with_timeout("mcpServerStatus/list", json!({}), env_timeout),
        );

        if let Ok(res) = skills_res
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

        if let Ok(res) = plugins_res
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

        if let Ok(res) = mcp_res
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

    async fn hidden_sessions(&self, native_ids: &[String]) -> Vec<String> {
        let Some(home) = self.codex_home() else {
            return Vec::new();
        };
        if native_ids.is_empty() {
            return Vec::new();
        }
        let ids = native_ids.to_vec();
        tokio::task::spawn_blocking(move || codex_hidden_session_ids(&home, &ids, true))
            .await
            .unwrap_or_default()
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

    async fn oneshot(&self, req: OneShotReq) -> AdapterResult<String> {
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let args = vec![
            "exec".to_string(),
            "--json".to_string(),
            "-s".to_string(),
            "read-only".to_string(),
            "--skip-git-repo-check".to_string(),
            "--ephemeral".to_string(),
            "-c".to_string(),
            "model_reasoning_effort=\"low\"".to_string(),
            req.prompt,
        ];
        let stdout = run_cli_oneshot(&exe, &args, &req.cwd, &env, &[], req.timeout_secs).await?;
        let mut last_assistant: Option<String> = None;
        for line in stdout.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
                if let Some(item) = v.get("item")
                    && matches!(
                        item.get("type").and_then(Value::as_str),
                        Some("agent_message" | "agentMessage" | "message")
                    )
                    && let Some(text) = item
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .or_else(|| extract_codex_message_text(item))
                {
                    last_assistant = Some(text);
                } else if v.get("type").and_then(Value::as_str) == Some("response_item")
                    && let Some(p) = v.get("payload")
                    && p.get("role").and_then(Value::as_str) == Some("assistant")
                    && let Some(text) = extract_codex_message_text(p)
                    && !text.trim().is_empty()
                {
                    last_assistant = Some(text.trim().to_string());
                }
            }
        }
        last_assistant
            .or_else(|| {
                let t = stdout.trim();
                if t.is_empty() || t.starts_with('{') {
                    None
                } else {
                    Some(t.to_string())
                }
            })
            .ok_or_else(|| {
                AdapterError::Protocol("codex oneshot produced no assistant message".into())
            })
    }
}

struct CodexSession {
    native_id: String,
    cwd: PathBuf,
    daemon: Arc<CodexDaemon>,
    route: Arc<SessionRoute>,
    recently_closed: Arc<RecentlyClosedTracker>,
    config: SessionConfig,
    interrupt_timeout: Duration,
}

#[async_trait]
impl LiveSession for CodexSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        // Codex opens every file itself: images as `localImage`, others from the path in the text.
        let inline = InlineSupport {
            image: |_| false,
            max_pdf_bytes: 0,
        };
        let (images, files): (Vec<_>, Vec<_>) = read_attachments(&input, inline)
            .await?
            .into_iter()
            .partition(
                |a| matches!(a, ReadyAttachment::File { mime, .. } if mime.starts_with("image/")),
            );
        let mut codex_inputs =
            vec![json!({ "type": "text", "text": text_with_file_paths(&input.text, &files) })];
        for image in images {
            if let ReadyAttachment::File { path, .. } = image {
                codex_inputs.push(json!({ "type": "localImage", "path": path.to_string_lossy() }));
            }
        }

        match mode {
            SendMode::NativeQueue => {
                // A refusal is an error: a message counted as queued would never have run.
                let res = self
                    .daemon
                    .rpc
                    .request(
                        "thread/queue/add",
                        json!({
                            "threadId": self.native_id,
                            "clientUserMessageId": make_id("msg"),
                            "input": codex_inputs,
                        }),
                    )
                    .await?;
                let id = res
                    .pointer("/queuedSubmission/id")
                    .or_else(|| res.get("id"))
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| make_id("q"));
                let mut queue = self.route.native_queue.lock().unwrap();
                if !queue.iter().any(|q| q.id == id) {
                    queue.push(QueuedMessage {
                        id: id.clone(),
                        text: input.text,
                        ts: now_ms(),
                    });
                }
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
                let mode_spec = map_codex_mode(&self.config.mode);
                let mut params = json!({
                    "threadId": self.native_id,
                    "input": codex_inputs,
                });
                if let Some(approval_policy) = mode_spec.approval_policy {
                    params["approvalPolicy"] = Value::String(approval_policy.to_string());
                }
                if let Some(sandbox_policy_type) = mode_spec.sandbox_policy_type {
                    params["sandboxPolicy"] = json!({ "type": sandbox_policy_type });
                }
                if let Some(collab_mode) = mode_spec.collaboration_mode {
                    let mut settings = json!({
                        "model": self.config.model.clone().unwrap_or_default(),
                        "developer_instructions": Value::Null,
                    });
                    if let Some(ref eff) = self.config.effort {
                        settings["reasoning_effort"] = Value::String(eff.clone());
                    }
                    params["collaborationMode"] = json!({
                        "mode": collab_mode,
                        "settings": settings,
                    });
                }
                if let Some(ref model) = self.config.model {
                    params["model"] = Value::String(model.clone());
                }
                if let Some(ref effort) = self.config.effort {
                    params["effort"] = Value::String(effort.clone());
                }
                // The app-server keeps a tier for the following turns: only null takes it back.
                match self.config.fast {
                    Some(true) => params["serviceTier"] = Value::String("fast".to_string()),
                    Some(false) => params["serviceTier"] = Value::Null,
                    None => {}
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
                self.route.record_turn(&turn_id);
                Ok(TurnRef { turn_id })
            }
        }
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(self.route.native_queue.lock().unwrap().clone())
    }

    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()> {
        let known = |q: &QueuedMessage| q.id == id;
        if !self.route.native_queue.lock().unwrap().iter().any(known) {
            return Err(AdapterError::NotFound(id.to_string()));
        }
        self.daemon
            .rpc
            .request(
                "thread/queue/delete",
                json!({ "threadId": self.native_id, "queuedSubmissionId": id }),
            )
            .await?;
        self.route
            .native_queue
            .lock()
            .unwrap()
            .retain(|q| !known(q));
        Ok(())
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

        // 5s interrupt timeout watchdog (`04-adapters.md §2.3`, `P1-16`):
        // if `turn/completed` does not arrive within timeout, mark turn interrupted and emit `InterruptTimeout`.
        let route = Arc::clone(&self.route);
        let watched_turn = turn_id;
        let timeout = self.interrupt_timeout;
        tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let timed_out = {
                let mut cur = route.current_turn_id.lock().unwrap();
                if cur.as_deref() == Some(watched_turn.as_str()) {
                    *cur = None;
                    true
                } else {
                    false
                }
            };
            if timed_out {
                let _ = route.sink.send(AdapterEvent::Notice {
                    turn_id: watched_turn.clone(),
                    level: NoticeLevel::Warn,
                    code: NoticeCode::InterruptTimeout,
                    data: None,
                });
                let _ = route.sink.send(AdapterEvent::TurnCompleted {
                    turn_id: watched_turn,
                    status: TurnStatus::Interrupted,
                    ended_at: now_ms(),
                });
            }
        });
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

        let response = if req.method == "item/permissions/requestApproval" {
            // `permissions/requestApproval` MUST ALWAYS use `scope: "turn"` (NEVER `"session"`, P1-16, 04-adapters §2.5)
            if d.decision == ApprovalOption::Deny {
                json!({ "permissions": {}, "scope": "turn" })
            } else {
                let granted = req.requested_permissions.unwrap_or_else(|| json!({}));
                json!({ "permissions": granted, "scope": "turn" })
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

        let response_payload = if req.method == "mcpServer/elicitation/request" {
            if a.answers.is_empty() {
                json!({ "action": "decline" })
            } else {
                let mut content_obj = serde_json::Map::new();
                let schema_props = req
                    .elicitation_schema
                    .as_ref()
                    .and_then(|s| s.get("properties"))
                    .and_then(Value::as_object);
                for (qid, ans) in a.answers {
                    let raw_str = if let Some(other) = ans.other
                        && !other.is_empty()
                    {
                        other
                    } else {
                        ans.options.join(", ")
                    };
                    let field_ty = schema_props
                        .and_then(|p| p.get(&qid))
                        .and_then(|f| f.get("type"))
                        .and_then(Value::as_str);
                    let typed_val = match field_ty {
                        Some("boolean") => Value::Bool(matches!(
                            raw_str.to_ascii_lowercase().as_str(),
                            "true" | "yes" | "1" | "on"
                        )),
                        Some("integer") => raw_str
                            .parse::<i64>()
                            .map(Value::from)
                            .unwrap_or(Value::String(raw_str)),
                        Some("number") => raw_str
                            .parse::<f64>()
                            .ok()
                            .and_then(serde_json::Number::from_f64)
                            .map(Value::Number)
                            .unwrap_or(Value::String(raw_str)),
                        _ => Value::String(raw_str),
                    };
                    content_obj.insert(qid, typed_val);
                }
                json!({ "action": "accept", "content": Value::Object(content_obj) })
            }
        } else {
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
            json!({ "answers": answers_obj })
        };

        self.daemon
            .rpc
            .respond_ok(req.rpc_id, response_payload)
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
            let mode_spec = map_codex_mode(&mode);
            self.config.mode = mode_spec.id.to_string();
            self.config.norm = mode_spec.norm;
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
            app: None,
        })
    }

    async fn rewind_conversation(&mut self, before_turn: &TurnRef) -> AdapterResult<RewindOutcome> {
        // Compute accurate multi-turn count from tracked turn history (NEVER hardcode `1`, P1-16)
        let mut num_turns: Option<usize> = {
            let hist = self.route.turn_history.lock().unwrap();
            hist.iter()
                .position(|t| t == &before_turn.turn_id)
                .map(|idx| hist.len() - idx)
        };

        // First try Codex 0.171.0 `thread/revert { threadId, beforeTurnId }`
        let revert_res = self
            .daemon
            .rpc
            .request(
                "thread/revert",
                json!({
                    "threadId": self.native_id,
                    "beforeTurnId": before_turn.turn_id,
                }),
            )
            .await;

        if let Err(err) = revert_res {
            if is_method_unsupported_error(&err)
                || err.to_string().to_ascii_lowercase().contains("paginated")
            {
                // Fall back to `thread/rollback` with accurate multi-turn `numTurns`
                if num_turns.is_none()
                    && let Ok(read_res) = self
                        .daemon
                        .rpc
                        .request(
                            "thread/read",
                            json!({ "threadId": self.native_id, "includeTurns": true }),
                        )
                        .await
                    && let Some(turns) = read_res
                        .get("thread")
                        .and_then(|t| t.get("turns"))
                        .and_then(Value::as_array)
                {
                    let ids: Vec<String> = turns
                        .iter()
                        .filter_map(|t| {
                            t.get("id").and_then(Value::as_str).map(ToString::to_string)
                        })
                        .collect();
                    if let Some(pos) = ids.iter().position(|id| id == &before_turn.turn_id) {
                        num_turns = Some(ids.len() - pos);
                    }
                }
                let turns_to_drop = num_turns.ok_or_else(|| {
                    AdapterError::NotFound(format!(
                        "cannot compute rollback turn count for '{}'",
                        before_turn.turn_id
                    ))
                })?;
                self.daemon
                    .rpc
                    .request(
                        "thread/rollback",
                        json!({
                            "threadId": self.native_id,
                            "numTurns": turns_to_drop,
                        }),
                    )
                    .await?;
            } else {
                return Err(err);
            }
        }

        // Prune rolled-back turns from local history
        {
            let mut hist = self.route.turn_history.lock().unwrap();
            if let Some(pos) = hist.iter().position(|t| t == &before_turn.turn_id) {
                hist.truncate(pos);
            }
        }

        let _ = self.route.sink.send(AdapterEvent::Notice {
            turn_id: self.route.active_turn_id(),
            level: NoticeLevel::Info,
            code: NoticeCode::Rewound,
            data: None,
        });
        Ok(RewindOutcome::InPlace)
    }

    async fn background(&mut self) -> AdapterResult<BgSnapshot> {
        Ok(BgSnapshot {
            bg: BgState {
                terminals: codex_background_terminals(&self.daemon.rpc, &self.native_id).await,
                ..BgState::default()
            },
        })
    }

    async fn stop_background(&mut self, task_id: &str) -> AdapterResult<()> {
        // Use `thread/backgroundTerminals/terminate` with `processId` (NOT `clean`, P1-16)
        self.daemon
            .rpc
            .request(
                "thread/backgroundTerminals/terminate",
                json!({ "threadId": self.native_id, "processId": task_id }),
            )
            .await?;
        Ok(())
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.recently_closed.record(&self.native_id);
        self.daemon.routes.lock().unwrap().remove(&self.native_id);
        Ok(())
    }
}

async fn codex_background_terminals(rpc: &JsonRpcClient, thread_id: &str) -> Vec<BgTerminal> {
    let answer = rpc
        .request_with_timeout(
            "thread/backgroundTerminals/list",
            json!({ "threadId": thread_id }),
            Some(Duration::from_secs(5)),
        )
        .await
        .unwrap_or(Value::Null);
    let list = answer
        .get("terminals")
        .or_else(|| answer.get("data"))
        .and_then(Value::as_array);
    list.into_iter()
        .flatten()
        .filter_map(|t| {
            let str_of = |k: &str| t.get(k).and_then(Value::as_str).map(ToString::to_string);
            Some(BgTerminal {
                id: str_of("processId").or_else(|| str_of("id"))?,
                command: str_of("command").unwrap_or_default(),
                cwd: str_of("cwd").unwrap_or_default(),
                started_at: t
                    .get("startedAt")
                    .and_then(Value::as_i64)
                    .unwrap_or_else(now_ms),
                note: str_of("note"),
            })
        })
        .collect()
}

/// `thread/queue/changed` names only the thread: read what is still queued and pass it on.
async fn refresh_codex_queue(rpc: Arc<JsonRpcClient>, route: Arc<SessionRoute>, thread_id: String) {
    let Ok(answer) = rpc
        .request("thread/queue/list", json!({ "threadId": thread_id }))
        .await
    else {
        return;
    };
    let Some(list) = answer.get("data").and_then(Value::as_array) else {
        return;
    };
    let queue = {
        let mut known = route.native_queue.lock().unwrap();
        let queue: Vec<QueuedMessage> = list
            .iter()
            .filter_map(|q| {
                let id = q.get("id").and_then(Value::as_str)?;
                if let Some(same) = known.iter().find(|k| k.id == id) {
                    return Some(same.clone());
                }
                let text = q
                    .get("input")
                    .and_then(Value::as_array)?
                    .iter()
                    .find_map(|i| i.get("text").and_then(Value::as_str))
                    .unwrap_or("");
                Some(QueuedMessage {
                    id: id.to_string(),
                    text: text.to_string(),
                    ts: now_ms(),
                })
            })
            .collect();
        *known = queue.clone();
        queue
    };
    let bg = BgState {
        terminals: codex_background_terminals(&rpc, &thread_id).await,
        queue: queue
            .into_iter()
            .map(|q| BgQueueItem {
                id: q.id,
                text: q.text,
                ts: q.ts,
            })
            .collect(),
        ..BgState::default()
    };
    let _ = route.sink.send(AdapterEvent::BgChanged { bg });
}

/// `data` of an error notice: the engine's own fields plus the `code` and `message` every engine's
/// failures have. The login error may come from any provider set up in Codex.
fn codex_error_data(fields: &Value, err: &Value) -> Value {
    let str_of = |k: &str| err.get(k).and_then(Value::as_str).unwrap_or("").trim();
    let (message, details) = (str_of("message"), str_of("additionalDetails"));
    let text = if details.is_empty() || message.contains(details) {
        message.to_string()
    } else {
        format!("{message}: {details}")
    };
    let mut data = turn_failure_data(&text);
    let info = err.get("codexErrorInfo").unwrap_or(&Value::Null);
    let refused = info.as_str() == Some("unauthorized")
        || info.as_object().is_some_and(|kinds| {
            kinds
                .values()
                .any(|k| k.get("httpStatusCode").and_then(Value::as_u64) == Some(401))
        });
    if refused {
        data["code"] = Value::String("HARNESS_NOT_LOGGED_IN".to_string());
    }
    if let (Some(data), Some(fields)) = (data.as_object_mut(), fields.as_object()) {
        for (k, v) in fields {
            data.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }
    data
}

fn codex_auth_stamp(auth_file: &Path) -> Option<SystemTime> {
    std::fs::metadata(auth_file).ok()?.modified().ok()
}

fn handle_codex_notification(daemon: &Arc<CodexDaemon>, method: &str, params: &Value) {
    if method == "account/rateLimits/updated" {
        // An app-server started before an account switch reports the old account's limits: ignore those.
        let current = daemon
            .auth_file
            .as_deref()
            .is_none_or(|f| codex_auth_stamp(f) == daemon.auth_stamp);
        if current && let Some(quota) = parse_codex_rate_limits(params) {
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

    if method == "thread/started"
        && let Some(thread) = params.get("thread")
    {
        daemon.remember_parent(thread);
    }
    if method == "serverRequest/resolved" {
        // A subagent's request is shown in its parent's session.
        let route = daemon
            .find_route(params)
            .or_else(|| daemon.find_parent_route(params));
        if let (Some(route), Some(id)) = (route, params.get("requestId")) {
            route.withdraw_request(id);
        }
        return;
    }

    let Some(route) = daemon.find_route(params) else {
        return;
    };

    match method {
        "thread/queue/changed" => {
            if let Some(id) = codex_thread_id(params) {
                tokio::spawn(refresh_codex_queue(
                    Arc::clone(&daemon.rpc),
                    route,
                    id.to_string(),
                ));
            }
        }
        "turn/started" => {
            *route.shown_error.lock().unwrap() = None;
            let turn_id = params
                .get("turn")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .or_else(|| params.get("turnId").and_then(Value::as_str))
                .map(ToString::to_string)
                .unwrap_or_else(|| make_id("turn"));
            let idx = route.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
            *route.current_turn_id.lock().unwrap() = Some(turn_id.clone());
            route.record_turn(&turn_id);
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
            // Clear active turn so any 5s interrupt watchdog knows completion arrived
            {
                let mut cur = route.current_turn_id.lock().unwrap();
                if cur.as_deref() == Some(turn_id.as_str()) {
                    *cur = None;
                }
            }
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
                } else if status == TurnStatus::Failed {
                    let data = codex_error_data(err, err);
                    let text = data["message"].as_str().unwrap_or("").to_string();
                    let shown = route.shown_error.lock().unwrap().take();
                    if !text.is_empty() && shown.as_deref() != Some(text.as_str()) {
                        let _ = route.sink.send(AdapterEvent::Notice {
                            turn_id: turn_id.clone(),
                            level: NoticeLevel::Error,
                            code: NoticeCode::HarnessError,
                            data: Some(data),
                        });
                    }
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
            let data = codex_error_data(params, params.get("error").unwrap_or(params));
            *route.shown_error.lock().unwrap() = data["message"].as_str().map(str::to_string);
            let _ = route.sink.send(AdapterEvent::Notice {
                turn_id: route.active_turn_id(),
                level: NoticeLevel::Error,
                code: NoticeCode::HarnessError,
                data: Some(data),
            });
        }
        _ => {}
    }
}

/// Answers a request nobody here can answer. Left open it would hold up the turn for good.
fn refuse_request(rpc: &Arc<JsonRpcClient>, rpc_id: Value, code: i64, why: String) {
    let rpc = Arc::clone(rpc);
    tokio::spawn(async move {
        let _ = rpc.respond_err(rpc_id, code, &why).await;
    });
}

fn handle_codex_server_request(
    daemon: &Arc<CodexDaemon>,
    rpc_id: Value,
    method: &str,
    params: &Value,
) {
    let own = daemon.find_route(params);
    let from_subagent = own.is_none();
    let Some(route) = own.or_else(|| daemon.find_parent_route(params)) else {
        refuse_request(
            &daemon.rpc,
            rpc_id,
            -32602,
            format!("{method}: no open session for this thread"),
        );
        return;
    };
    let id_of = |key: &str| {
        params
            .get(key)
            .and_then(Value::as_str)
            // A subagent's turns and items are not in its parent's timeline.
            .filter(|_| !from_subagent)
            .map(ToString::to_string)
    };
    let turn_id = id_of("turnId").unwrap_or_else(|| route.active_turn_id());
    let item_id = id_of("itemId").unwrap_or_else(|| make_id("it"));

    match method {
        "item/commandExecution/requestApproval"
        | "item/fileChange/requestApproval"
        | "item/permissions/requestApproval" => {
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
                    requested_permissions: params.get("permissions").cloned(),
                    elicitation_schema: None,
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
        "mcpServer/elicitation/request" => {
            // Map MCP elicitation requests to `Question` items (NOT `Approval`, P1-16, 04-adapters §2.5)
            let question_id = make_id("q");
            let srv = params
                .get("serverName")
                .and_then(Value::as_str)
                .unwrap_or("MCP server");
            let msg = params
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Provide requested input");
            let schema = params.get("requestedSchema").cloned();
            let mut questions = Vec::new();
            if let Some(props) = schema
                .as_ref()
                .and_then(|s| s.get("properties"))
                .and_then(Value::as_object)
            {
                for (field_name, field_schema) in props {
                    let field_title = field_schema
                        .get("title")
                        .or_else(|| field_schema.get("description"))
                        .and_then(Value::as_str)
                        .unwrap_or(field_name);
                    let field_type = field_schema
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("string");
                    let mut options = Vec::new();
                    if let Some(enum_vals) = field_schema.get("enum").and_then(Value::as_array) {
                        for v in enum_vals {
                            if let Some(s) = v.as_str() {
                                options.push(QuestionOption {
                                    id: s.to_string(),
                                    label: s.to_string(),
                                    desc: None,
                                });
                            }
                        }
                    } else if let Some(one_of) = field_schema.get("oneOf").and_then(Value::as_array)
                    {
                        for v in one_of {
                            if let Some(c) = v.get("const").and_then(Value::as_str) {
                                let label = v.get("title").and_then(Value::as_str).unwrap_or(c);
                                options.push(QuestionOption {
                                    id: c.to_string(),
                                    label: label.to_string(),
                                    desc: None,
                                });
                            }
                        }
                    } else if field_type == "boolean" {
                        options.push(QuestionOption {
                            id: "true".to_string(),
                            label: "Yes".to_string(),
                            desc: None,
                        });
                        options.push(QuestionOption {
                            id: "false".to_string(),
                            label: "No".to_string(),
                            desc: None,
                        });
                    }
                    let allow_other = options.is_empty();
                    questions.push(QuestionPrompt {
                        id: field_name.clone(),
                        text: format!("{srv}: {field_title}"),
                        multi: field_type == "array",
                        allow_other,
                        options,
                    });
                }
            }
            if questions.is_empty() {
                questions.push(QuestionPrompt {
                    id: "response".to_string(),
                    text: format!("{srv}: {msg}"),
                    multi: false,
                    allow_other: true,
                    options: Vec::new(),
                });
            }

            route.pending_questions.lock().unwrap().insert(
                question_id.clone(),
                PendingServerReq {
                    rpc_id,
                    method: method.to_string(),
                    item_id: item_id.clone(),
                    requested_permissions: None,
                    elicitation_schema: schema,
                },
            );

            let _ = route.sink.send(AdapterEvent::QuestionAsked {
                item_id,
                turn_id,
                question_id,
                questions,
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
                    requested_permissions: None,
                    elicitation_schema: None,
                },
            );

            let _ = route.sink.send(AdapterEvent::QuestionAsked {
                item_id,
                turn_id,
                question_id,
                questions,
            });
        }
        _ => refuse_request(
            &daemon.rpc,
            rpc_id,
            -32601,
            format!("{method} is not supported by RD Agent Hub"),
        ),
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
            // B15: text parts joined and capped, screenshots split into `images` references,
            // instead of the whole result (base64 included) as one JSON string.
            let mut split = raw
                .get("result")
                .filter(|r| !r.is_null())
                .map(split_tool_result)
                .unwrap_or_default();
            if split.output.is_none()
                && let Some(msg) = raw.get("error").and_then(|e| {
                    e.get("message")
                        .and_then(Value::as_str)
                        .or_else(|| e.as_str())
                })
            {
                split.output = bounded_tool_output(msg);
            }
            let status = if split.is_error && status == ItemStatus::Done {
                ItemStatus::Failed
            } else {
                status
            };
            let output = split.output;
            let images = split.images;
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
                    images,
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

/// 按窗口时长判断是 5 小时、每周还是每月，而不是按 primary / secondary 的位置。
/// 有些套餐（实测 `prolite`）只有一个窗口，而且它放在 primary 里却是周窗口：按位置判断会把
/// 「136 小时后重置」的周额度标成「5 小时窗口」。
fn codex_window_kind(w: &Value, fallback: QuotaWindowKind) -> QuotaWindowKind {
    match w.get("windowDurationMins").and_then(Value::as_i64) {
        Some(m) if m > 0 && m <= 6 * 60 => QuotaWindowKind::FiveHours,
        Some(m) if (6 * 24 * 60..=8 * 24 * 60).contains(&m) => QuotaWindowKind::Week,
        Some(m) if (28 * 24 * 60..=31 * 24 * 60).contains(&m) => QuotaWindowKind::Month,
        Some(m) if m > 0 => QuotaWindowKind::Other,
        _ => fallback,
    }
}

fn parse_codex_rate_limits(val: &Value) -> Option<Quota> {
    let rl = val.get("rateLimits").unwrap_or(val);
    let mut windows = Vec::new();
    if let Some(primary) = rl.get("primary")
        && let Some(used) = primary.get("usedPercent").and_then(Value::as_f64)
    {
        windows.push(QuotaWindow {
            kind: codex_window_kind(primary, QuotaWindowKind::FiveHours),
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
            kind: codex_window_kind(secondary, QuotaWindowKind::Week),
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
        reason: None,
    })
}

#[derive(Debug, Clone, Default)]
struct CodexUserDefaults {
    model: Option<String>,
    effort: Option<String>,
    sandbox_mode: Option<String>,
    approval_policy: Option<String>,
    service_tier: Option<String>,
}

/// Reads only non-secret model/effort/sandbox/service_tier defaults from `~/.codex/config.toml`.
fn read_codex_user_defaults(codex_home: Option<&Path>) -> CodexUserDefaults {
    let mut out = CodexUserDefaults::default();
    let Some(path) = codex_home.map(|h| h.join("config.toml")) else {
        return out;
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return out;
    };
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // Only inspect top-level keys before the first `[section]` header.
        if line.starts_with('[') {
            break;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = parse_toml_basic_string(v);
        let Some(val) = val.filter(|s| !s.is_empty()) else {
            continue;
        };
        match key {
            "model" => out.model = Some(val),
            "model_reasoning_effort" => out.effort = Some(val),
            "sandbox_mode" => out.sandbox_mode = Some(val),
            "approval_policy" => out.approval_policy = Some(val),
            "service_tier" => out.service_tier = Some(val),
            _ => {}
        }
    }
    out
}

fn parse_toml_basic_string(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix('"') {
        let end = rest.find('"')?;
        return Some(rest[..end].trim().to_string());
    }
    if let Some(rest) = trimmed.strip_prefix('\'') {
        let end = rest.find('\'')?;
        return Some(rest[..end].trim().to_string());
    }
    let no_comment = trimmed.split('#').next().unwrap_or("").trim();
    if no_comment.is_empty() {
        None
    } else {
        Some(no_comment.to_string())
    }
}

fn codex_mode_from_fields(
    collab_mode: Option<&str>,
    sandbox: Option<&str>,
    approval: Option<&str>,
) -> (&'static str, NormMode) {
    if collab_mode.is_some_and(|m| m.eq_ignore_ascii_case("plan")) {
        return ("plan", NormMode::Plan);
    }
    if let Some(sb) = sandbox {
        let low = sb.to_ascii_lowercase();
        if low.contains("danger") || low.contains("full-access") || low.contains("fullaccess") {
            return ("full", NormMode::Full);
        }
        if low.contains("read-only") || low.contains("readonly") {
            return ("read_only", NormMode::ReadOnly);
        }
        if low.contains("workspace") {
            return ("auto_edit", NormMode::AutoEdit);
        }
    }
    if approval.is_some_and(|a| a.eq_ignore_ascii_case("never")) {
        return ("full", NormMode::Full);
    }
    ("auto_edit", NormMode::AutoEdit)
}

fn codex_turn_context_config(payload: &Value, defaults: &CodexUserDefaults) -> SessionConfig {
    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| defaults.model.clone());
    let effort = payload
        .get("effort")
        .or_else(|| payload.get("reasoning_effort"))
        .or_else(|| payload.pointer("/collaboration_mode/settings/reasoning_effort"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| defaults.effort.clone());
    let collab_mode = payload
        .pointer("/collaboration_mode/mode")
        .and_then(Value::as_str);
    let sandbox = payload
        .pointer("/sandbox_policy/type")
        .or_else(|| payload.get("sandbox_mode"))
        .or_else(|| payload.get("sandbox"))
        .and_then(Value::as_str)
        .or(defaults.sandbox_mode.as_deref());
    let approval = payload
        .get("approval_policy")
        .and_then(Value::as_str)
        .or(defaults.approval_policy.as_deref());
    let (mode, norm) = codex_mode_from_fields(collab_mode, sandbox, approval);
    let fast = payload
        .get("service_tier")
        .and_then(Value::as_str)
        .or(defaults.service_tier.as_deref())
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.eq_ignore_ascii_case("fast"));
    SessionConfig {
        model,
        effort,
        mode: mode.to_string(),
        norm,
        fast,
    }
}

/// Latest `turn_context` config from the last 512 KB of a rollout file (with head fallback).
fn codex_rollout_tail_config(path: &Path, defaults: &CodexUserDefaults) -> Option<SessionConfig> {
    let is_zst = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"));
    if !is_zst && let Some(cfg) = codex_rollout_latest_config(path, defaults) {
        return Some(cfg);
    }
    let lines = read_jsonl_or_zstd_head(path, 64).ok()?;
    for v in lines.iter().rev() {
        if v.get("type").and_then(Value::as_str) == Some("turn_context")
            && let Some(p) = v.get("payload")
        {
            return Some(codex_turn_context_config(p, defaults));
        }
    }
    None
}

/// The session's current settings, read backwards from the end of the rollout. A single running turn can write
/// hundreds of MB of tool output after its `turn_context`, so the scan walks back chunk by chunk until it finds one
/// (a fixed tail window fell back to the first turn's model). `thread_settings_applied` events written after that
/// `turn_context` (a model or effort switch mid-turn) override its model, effort and service tier.
fn codex_rollout_latest_config(path: &Path, defaults: &CodexUserDefaults) -> Option<SessionConfig> {
    use std::io::{Read, Seek, SeekFrom};
    const CHUNK: u64 = 4 * 1024 * 1024;
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let mut end = len;
    // Bytes of a line cut at the chunk boundary, carried into the next (earlier) chunk.
    let mut carry: Vec<u8> = Vec::new();
    let mut settings: Option<Value> = None;
    while end > 0 {
        let start = end.saturating_sub(CHUNK);
        f.seek(SeekFrom::Start(start)).ok()?;
        let mut buf = vec![0u8; (end - start) as usize];
        f.read_exact(&mut buf).ok()?;
        buf.extend_from_slice(&carry);
        // Everything before the first newline may be the tail of a line that starts in the previous chunk.
        let cut = if start > 0 {
            buf.iter()
                .position(|&c| c == b'\n')
                .map_or(buf.len(), |i| i + 1)
        } else {
            0
        };
        carry = buf[..cut].to_vec();
        for line in buf[cut..].split(|&c| c == b'\n').rev() {
            // Settings lines are small; tool output lines can be many MB and are skipped unread.
            if line.len() > 512 * 1024 {
                continue;
            }
            let is_ctx = contains_bytes(line, b"\"turn_context\"");
            let is_settings = !is_ctx && contains_bytes(line, b"thread_settings_applied");
            if !is_ctx && !is_settings {
                continue;
            }
            let Ok(v) = serde_json::from_slice::<Value>(line) else {
                continue;
            };
            if is_ctx
                && v.get("type").and_then(Value::as_str) == Some("turn_context")
                && let Some(p) = v.get("payload")
            {
                let mut cfg = codex_turn_context_config(p, defaults);
                if let Some(ts) = settings.as_ref() {
                    apply_codex_thread_settings(&mut cfg, ts);
                }
                return Some(cfg);
            }
            if is_settings
                && settings.is_none()
                && v.pointer("/payload/type").and_then(Value::as_str)
                    == Some("thread_settings_applied")
                && let Some(ts) = v.pointer("/payload/thread_settings")
            {
                settings = Some(ts.clone());
            }
        }
        end = start;
    }
    // No turn_context at all: settings alone still name the model.
    settings.map(|ts| codex_turn_context_config(&ts, defaults))
}

fn apply_codex_thread_settings(cfg: &mut SessionConfig, ts: &Value) {
    let text = |k: &str| {
        ts.get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    };
    if let Some(m) = text("model") {
        cfg.model = Some(m);
    }
    if let Some(e) = text("reasoning_effort").or_else(|| text("effort")) {
        cfg.effort = Some(e);
    }
    if let Some(t) = text("service_tier") {
        cfg.fast = Some(t.eq_ignore_ascii_case("fast"));
    }
}

fn contains_bytes(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// `thread/list` entries as session metadata, without subagents.
async fn codex_listed_metas(
    rows: &[Value],
    codex_home: Option<PathBuf>,
    defaults: &CodexUserDefaults,
    names: &HashMap<String, String>,
) -> Vec<NativeSessionMeta> {
    let mut items: Vec<NativeSessionMeta> = rows
        .iter()
        .filter_map(|entry| parse_codex_thread_meta(entry, defaults, names))
        .collect();
    // The entries may not say what spawned a thread: check the rest against Codex's thread index
    // so subagents never reach the session list.
    if let Some(home) = codex_home
        && !items.is_empty()
    {
        let ids: Vec<String> = items.iter().map(|m| m.native_id.clone()).collect();
        let hidden: HashSet<String> =
            tokio::task::spawn_blocking(move || codex_hidden_session_ids(&home, &ids, false))
                .await
                .unwrap_or_default()
                .into_iter()
                .collect();
        items.retain(|m| !hidden.contains(&m.native_id));
    }
    items
}

/// One `thread/list` entry as session metadata; `None` for subagent threads, which are not
/// conversations of their own (see [`codex_thread_is_subagent`]).
fn parse_codex_thread_meta(
    entry: &Value,
    defaults: &CodexUserDefaults,
    names: &HashMap<String, String>,
) -> Option<NativeSessionMeta> {
    if codex_thread_is_subagent(entry) {
        return None;
    }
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

    let config = entry
        .get("path")
        .and_then(Value::as_str)
        .map(Path::new)
        .and_then(|p| codex_rollout_tail_config(p, defaults))
        .unwrap_or_else(|| {
            let model = entry
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let effort = entry
                .get("reasoningEffort")
                .or_else(|| entry.get("effort"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            let sandbox = entry
                .get("sandbox")
                .or_else(|| entry.pointer("/sandboxPolicy/type"))
                .and_then(Value::as_str)
                .or(defaults.sandbox_mode.as_deref());
            let approval = entry
                .get("approvalPolicy")
                .and_then(Value::as_str)
                .or(defaults.approval_policy.as_deref());
            let (mode, norm) = codex_mode_from_fields(None, sandbox, approval);
            let fast = entry
                .get("serviceTier")
                .and_then(Value::as_str)
                .map(|s| s.eq_ignore_ascii_case("fast"));
            SessionConfig {
                model,
                effort,
                mode: mode.to_string(),
                norm,
                fast,
            }
        });

    // Codex's own name, then the sidebar name from `session_index.jsonl`, then the preview —
    // unless the preview is injected context (AGENTS.md, `<environment_context>`…).
    let title = entry
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string)
        .or_else(|| names.get(&id).cloned())
        .or_else(|| {
            entry
                .get("preview")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty() && !is_codex_injected_text(s))
                .map(ToString::to_string)
        });

    Some(NativeSessionMeta {
        native_id: id,
        cwd,
        title,
        created_at: created,
        updated_at: updated,
        turn_count: entry
            .get("turns")
            .and_then(Value::as_array)
            .map(|a| a.len() as u32)
            .unwrap_or(0),
        config,
        archived: false,
        app: codex_thread_app(entry),
    })
}

/// The app a thread was started in. Codex Desktop signs its records; the editor extension and the desktop app share
/// the `vscode` source.
fn codex_thread_app(meta: &Value) -> Option<hub_proto::HarnessApp> {
    use hub_proto::HarnessApp::{Cli, Desktop};
    let text = |k: &str| meta.get(k).and_then(Value::as_str).unwrap_or("");
    if text("originator").contains("Desktop") {
        return Some(Desktop);
    }
    match text("source") {
        "vscode" | "appServer" => Some(Desktop),
        "cli" | "exec" => Some(Cli),
        _ => None,
    }
}

fn parse_codex_rollout_meta(path: &Path) -> Option<NativeSessionMeta> {
    parse_codex_rollout_head(path, &CodexUserDefaults::default(), &HashMap::new()).map(|h| h.meta)
}

/// Head of a Codex rollout: its session metadata, and whether the thread is a subagent rather
/// than a conversation the user started (see [`codex_thread_is_subagent`]).
struct CodexRolloutHead {
    meta: NativeSessionMeta,
    subagent: bool,
}

/// Whether a Codex thread is a subagent — a guardian approval reviewer, a spawned worker, a
/// compaction or review helper — rather than a conversation the user started. Accepts a rollout
/// `session_meta` payload (snake_case) and an app-server `thread/list` entry (camelCase).
///
/// `source` decides whenever it is present. A plain kind (`cli`, `vscode`, `exec`, `appServer`)
/// is a user thread even when `thread_source` says `subagent`: Codex Desktop wrote that on some
/// user threads, and its own sidebar lists them. `{"subagent": …}` (`{"subAgent": …}` over the
/// app-server) is a subagent. Without `source`, a guardian `thread_source` or a parent thread id
/// marks one. A user fork records `forked_from_id`, not a parent thread id, and keeps its plain
/// `source`, so forks stay listed.
fn codex_thread_is_subagent(meta: &Value) -> bool {
    let is_subagent_kind = |s: &str| s.to_ascii_lowercase().starts_with("subagent");
    match meta.get("source") {
        Some(Value::String(s)) => return is_subagent_kind(s),
        Some(Value::Object(o)) => return o.keys().any(|k| is_subagent_kind(k)),
        _ => {}
    }
    let thread_source = meta
        .get("thread_source")
        .or_else(|| meta.get("threadSource"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if matches!(thread_source, "guardian_review" | "guardianReview") {
        return true;
    }
    let has_parent = meta
        .get("parent_thread_id")
        .or_else(|| meta.get("parentThreadId"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    has_parent && thread_source != "user"
}

/// Thread names from `session_index.jsonl` (what Codex Desktop shows in its sidebar), keyed by
/// thread id. A thread renamed later appears again further down, so the last line wins.
fn read_codex_thread_names(home: Option<&Path>) -> HashMap<String, String> {
    let mut names = HashMap::new();
    let Some(home) = home else {
        return names;
    };
    let Ok(raw) = std::fs::read_to_string(home.join("session_index.jsonl")) else {
        return names;
    };
    for line in raw.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if let (Some(id), Some(name)) = (
            v.get("id").and_then(Value::as_str),
            v.get("thread_name").and_then(Value::as_str),
        ) && !name.trim().is_empty()
        {
            names.insert(id.to_string(), name.trim().to_string());
        }
    }
    names
}

fn parse_codex_rollout_head(
    path: &Path,
    defaults: &CodexUserDefaults,
    names: &HashMap<String, String>,
) -> Option<CodexRolloutHead> {
    let lines = read_jsonl_or_zstd_head(path, 64).ok()?;
    let mut native_id = None;
    let mut cwd = None;
    let mut first_message = None;
    let mut turns = 0u32;
    let mut head_config: Option<SessionConfig> = None;
    let mut subagent = false;
    let mut app = None;

    for v in &lines {
        match v.get("type").and_then(Value::as_str) {
            Some("session_meta") => {
                let p = v.get("payload").unwrap_or(v);
                if let Some(id) = p.get("id").and_then(Value::as_str) {
                    native_id = Some(id.to_string());
                }
                if let Some(c) = p.get("cwd").and_then(Value::as_str) {
                    cwd = Some(PathBuf::from(c));
                }
                subagent |= codex_thread_is_subagent(p);
                app = codex_thread_app(p).or(app);
            }
            Some("turn_context") => {
                if let Some(p) = v.get("payload") {
                    head_config = Some(codex_turn_context_config(p, defaults));
                }
            }
            Some("response_item") => {
                let p = v.get("payload").unwrap_or(v);
                if p.get("role").and_then(Value::as_str) == Some("user") {
                    // AGENTS.md, `<environment_context>` and other harness-injected context is
                    // stored as user messages: it is neither a turn nor a usable title.
                    let text = extract_codex_message_text(p).unwrap_or_default();
                    if is_codex_injected_user_message(p, &text) {
                        continue;
                    }
                    turns += 1;
                    if first_message.is_none() && !text.trim().is_empty() {
                        first_message = Some(text.trim().chars().take(60).collect::<String>());
                    }
                }
            }
            _ => {}
        }
    }

    let id = native_id.or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .map(ToString::to_string)
    })?;
    let mtime_ms = file_mtime_ms(path);
    let config = head_config.unwrap_or_else(|| {
        let (mode, norm) = codex_mode_from_fields(
            None,
            defaults.sandbox_mode.as_deref(),
            defaults.approval_policy.as_deref(),
        );
        SessionConfig {
            model: defaults.model.clone(),
            effort: defaults.effort.clone(),
            mode: mode.to_string(),
            norm,
            fast: defaults
                .service_tier
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("fast")),
        }
    });
    let title = names.get(&id).cloned().or(first_message);

    Some(CodexRolloutHead {
        meta: NativeSessionMeta {
            native_id: id,
            cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
            title,
            created_at: mtime_ms,
            updated_at: mtime_ms,
            turn_count: turns,
            config,
            archived: false,
            app,
        },
        subagent,
    })
}

/// Of `ids`, the Codex subagent threads. Looks each one up in Codex's thread index
/// (`state_<n>.sqlite`); with `scan_rollouts`, threads the index does not hold are decided by
/// the `session_meta` line of their rollout.
fn codex_hidden_session_ids(home: &Path, ids: &[String], scan_rollouts: bool) -> Vec<String> {
    let mut hidden = Vec::new();
    let mut unresolved: Vec<&String> = Vec::new();
    let conn = codex_state_db(home).and_then(|db| {
        rusqlite::Connection::open_with_flags(
            &db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .ok()
    });
    let mut stmt = conn.as_ref().and_then(|c| {
        c.prepare("SELECT source, thread_source FROM threads WHERE id = ?1")
            .ok()
    });
    for id in ids {
        let row = stmt.as_mut().and_then(|s| {
            s.query_row([id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })
            .ok()
        });
        match row {
            Some((source, thread_source)) => {
                // `source` is a bare kind (`vscode`) or JSON text (`{"subagent":{…}}`).
                let source =
                    serde_json::from_str::<Value>(&source).unwrap_or(Value::String(source));
                let meta = json!({ "source": source, "thread_source": thread_source });
                if codex_thread_is_subagent(&meta) {
                    hidden.push(id.clone());
                }
            }
            None => unresolved.push(id),
        }
    }
    if unresolved.is_empty() || !scan_rollouts {
        return hidden;
    }
    let mut files = Vec::new();
    collect_rollout_files(&home.join("sessions"), &mut files);
    collect_rollout_files(&home.join("archived_sessions"), &mut files);
    for id in unresolved {
        let Some(path) = files.iter().find(|p| {
            p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.contains(id.as_str()))
        }) else {
            continue;
        };
        let is_subagent = read_jsonl_or_zstd_head(path, 1)
            .ok()
            .and_then(|lines| lines.into_iter().next())
            .filter(|v| v.get("type").and_then(Value::as_str) == Some("session_meta"))
            .is_some_and(|v| codex_thread_is_subagent(v.get("payload").unwrap_or(&v)));
        if is_subagent {
            hidden.push(id.clone());
        }
    }
    hidden
}

pub fn parse_codex_rollout_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let lines = read_jsonl_or_zstd(path)?;
    Ok(parse_codex_rollout_entries(&lines, native_id))
}

/// Parses Codex rollout JSONL entries into Items, preserving native `id`/`call_id` so spectated
/// and managed timelines produce identical `item.id` values with zero duplicates (`P2-05`).
///
/// History view: a call whose output never arrived is shown as done, as before.
pub fn parse_codex_rollout_entries(lines: &[Value], native_id: &str) -> Vec<Item> {
    let mut parser = CodexRolloutParser::new(native_id);
    let mut items: Vec<Item> = Vec::new();
    let mut pos_by_id: HashMap<String, usize> = HashMap::new();
    let mut apply = |items: &mut Vec<Item>, change: RolloutChange| match change {
        RolloutChange::New(item) => {
            if matches!(item.payload, ItemPayload::Tool { .. }) {
                pos_by_id.insert(item.id.clone(), items.len());
            }
            items.push(item);
        }
        RolloutChange::Updated(item) => {
            if let Some(&i) = pos_by_id.get(&item.id) {
                items[i] = item;
            }
        }
    };
    for v in lines {
        for change in parser.push(v) {
            apply(&mut items, change);
        }
    }
    for item in parser.close_open_calls(ItemStatus::Done) {
        apply(&mut items, RolloutChange::Updated(item));
    }
    items
}

/// Spectate state for one plain rollout file (C04): the cursor keeps the byte offset and any
/// incomplete trailing line, the parser keeps its counters and open calls, the emitter keeps the
/// last pushed version per item. Only a replaced or truncated file starts over.
pub(crate) struct CodexRolloutWatch {
    path: PathBuf,
    native_id: String,
    cursor: IncrementalJsonlCursor,
    parser: CodexRolloutParser,
    emitter: WatchEmitter,
    primed: bool,
}

impl CodexRolloutWatch {
    pub(crate) fn new(path: PathBuf, native_id: &str) -> Self {
        Self {
            cursor: IncrementalJsonlCursor::new(path.clone()),
            path,
            native_id: native_id.to_string(),
            parser: CodexRolloutParser::new(native_id),
            emitter: WatchEmitter::new(),
            primed: false,
        }
    }

    /// Reads only what was appended since the last poll and returns the events to push.
    pub(crate) fn poll(&mut self) -> Vec<AdapterEvent> {
        let Ok((values, was_reset)) = self.cursor.poll_new_values() else {
            return Vec::new();
        };
        if was_reset {
            self.parser = CodexRolloutParser::new(&self.native_id);
            self.emitter.clear();
        }
        // Coalesce per poll: a call and its result read together go out once, as the result.
        let mut batch: Vec<Item> = Vec::new();
        let mut pos: HashMap<String, usize> = HashMap::new();
        let mut take = |item: Item, batch: &mut Vec<Item>| match pos.get(&item.id) {
            Some(&i) => batch[i] = item,
            None => {
                pos.insert(item.id.clone(), batch.len());
                batch.push(item);
            }
        };
        for v in &values {
            for change in self.parser.push(v) {
                let (RolloutChange::New(item) | RolloutChange::Updated(item)) = change;
                take(item, &mut batch);
            }
        }
        if !self.primed {
            self.primed = true;
            // Opening an idle session: a call left without output is not still running.
            if !is_file_recently_modified(&self.path, EXTERNAL_ACTIVITY_WINDOW) {
                for item in self.parser.close_open_calls(ItemStatus::Done) {
                    take(item, &mut batch);
                }
            }
        }
        batch
            .into_iter()
            .filter_map(|item| self.emitter.event_for(item))
            .collect()
    }
}

/// What one rollout line did to the timeline.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RolloutChange {
    New(Item),
    /// A later version of an item already reported (a tool call's result or end).
    Updated(Item),
}

/// Incremental Codex rollout parser: feed lines as they are appended, keep only the counters and
/// the tool calls still waiting for output (C04). Produces exactly the items a whole-file parse
/// produces, whatever the chunking.
pub(crate) struct CodexRolloutParser {
    native_id: String,
    line_idx: usize,
    seq: u64,
    turn_idx: u32,
    // 每行自带的时间；没有时沿用上一行，保证同一份记录每次解析出的条目完全一致。
    last_ts: i64,
    /// Tool calls without output yet, by `call_id` (B14).
    open_calls: HashMap<String, Item>,
    /// Calls closed without output; a late output still lands on them.
    settled_calls: HashMap<String, Item>,
}

/// Calls that were closed without a result are kept by id so a result that arrives later still updates them
/// (a long build that writes nothing for a while, a parallel tool finishing after the next prompt). Bounded:
/// the oldest are forgotten first.
const SETTLED_CALLS_MAX: usize = 256;

fn remember_settled(settled: &mut HashMap<String, Item>, id: String, item: Item) {
    settled.insert(id, item);
    while settled.len() > SETTLED_CALLS_MAX {
        let Some(oldest) = settled
            .iter()
            .min_by_key(|(_, item)| item.seq)
            .map(|(id, _)| id.clone())
        else {
            break;
        };
        settled.remove(&oldest);
    }
}

impl CodexRolloutParser {
    pub(crate) fn new(native_id: &str) -> Self {
        Self {
            native_id: native_id.to_string(),
            line_idx: 0,
            seq: 0,
            turn_idx: 0,
            last_ts: 0,
            open_calls: HashMap::new(),
            settled_calls: HashMap::new(),
        }
    }

    /// Ends every call still waiting for output and returns their final versions.
    pub(crate) fn close_open_calls(&mut self, status: ItemStatus) -> Vec<Item> {
        let mut closed: Vec<Item> = Vec::with_capacity(self.open_calls.len());
        for (call_id, mut item) in self.open_calls.drain() {
            item.status = status;
            remember_settled(&mut self.settled_calls, call_id, item.clone());
            closed.push(item);
        }
        closed.sort_by_key(|i| i.seq);
        closed
    }

    pub(crate) fn push(&mut self, v: &Value) -> Vec<RolloutChange> {
        let line_idx = self.line_idx;
        self.line_idx += 1;
        let mut changes = Vec::new();
        if v.get("type").and_then(Value::as_str) == Some("event_msg") {
            // The turn ended: calls that never got output are over too.
            let status = match v.pointer("/payload/type").and_then(Value::as_str) {
                Some("task_complete") => Some(ItemStatus::Done),
                Some("turn_aborted") => Some(ItemStatus::Cancelled),
                _ => None,
            };
            if let Some(status) = status {
                changes.extend(
                    self.close_open_calls(status)
                        .into_iter()
                        .map(RolloutChange::Updated),
                );
            }
            return changes;
        }
        self.push_response_item(v, line_idx, &mut changes);
        changes
    }

    fn push_response_item(&mut self, v: &Value, line_idx: usize, changes: &mut Vec<RolloutChange>) {
        let native_id = self.native_id.as_str();
        if v.get("type").and_then(Value::as_str) != Some("response_item") {
            return;
        }
        let Some(p) = v.get("payload") else {
            return;
        };
        let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(line_ts) = v
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        {
            self.last_ts = line_ts.timestamp_millis();
        }
        let ts = self.last_ts;
        let native_item_id = p
            .get("id")
            .or_else(|| p.get("call_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| stable_id("cdx", &format!("{native_id}:line:{line_idx}")));

        match ptype {
            "message" => {
                let role = p.get("role").and_then(Value::as_str).unwrap_or("");
                let text = extract_codex_message_text(p).unwrap_or_default();
                if text.is_empty() {
                    return;
                }
                if role == "user" {
                    // Codex 把 AGENTS.md、环境信息、目标提醒等上下文也写成 user 消息；它们不是用户说的话。
                    if is_codex_injected_user_message(p, &text) {
                        return;
                    }
                    // A new turn: calls the previous one left without output are over.
                    changes.extend(
                        self.close_open_calls(ItemStatus::Done)
                            .into_iter()
                            .map(RolloutChange::Updated),
                    );
                    self.turn_idx += 1;
                    self.seq += 1;
                    changes.push(RolloutChange::New(Item {
                        id: native_item_id,
                        turn: format!("turn_{}", self.turn_idx),
                        seq: self.seq,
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
                    }));
                } else if role == "assistant" {
                    self.seq += 1;
                    changes.push(RolloutChange::New(Item {
                        id: native_item_id,
                        turn: format!("turn_{}", self.turn_idx.max(1)),
                        seq: self.seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Assistant { text },
                    }));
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
                    self.seq += 1;
                    changes.push(RolloutChange::New(Item {
                        id: native_item_id,
                        turn: format!("turn_{}", self.turn_idx.max(1)),
                        seq: self.seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Reasoning { text },
                    }));
                }
            }
            "function_call" | "custom_tool_call" => {
                let base_name = p.get("name").and_then(Value::as_str).unwrap_or("tool");
                // Namespaced tools (`mcp__cua_repl` / `js`, `collaboration` / `spawn_agent`): keep
                // the MCP server in the name and let the namespace steer the category, so the
                // computer-use agent lands under Computer instead of Other.
                let namespace = p
                    .get("namespace")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let name = match namespace {
                    Some(ns) if ns.starts_with("mcp__") => format!("{ns}__{base_name}"),
                    _ => base_name.to_string(),
                };
                // code 模式下 `exec` 里只调用了 `tools.view_image(...)` 时，按查看图片归类，而不是「执行命令」。
                let input = p.get("input").and_then(Value::as_str).unwrap_or("");
                let class = if name == "exec"
                    && input.contains("tools.view_image(")
                    && !input.contains("tools.exec_command(")
                {
                    classify_tool("view_image", None)
                } else {
                    classify_tool(base_name, namespace)
                };
                let target = codex_call_target(p);
                let call_id = p
                    .get("call_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                self.seq += 1;
                let item = Item {
                    id: native_item_id,
                    turn: format!("turn_{}", self.turn_idx.max(1)),
                    seq: self.seq,
                    ts,
                    // Started, not finished: the output line (or the turn's end) settles it.
                    // A call without a call_id can never get output, so it is final as written.
                    status: if call_id.is_some() {
                        ItemStatus::Running
                    } else {
                        ItemStatus::Done
                    },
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
                };
                if let Some(call_id) = call_id {
                    self.open_calls.insert(call_id.to_string(), item.clone());
                }
                changes.push(RolloutChange::New(item));
            }
            "function_call_output" | "custom_tool_call_output" => {
                let Some(mut item) = p.get("call_id").and_then(Value::as_str).and_then(|c| {
                    self.open_calls
                        .remove(c)
                        .or_else(|| self.settled_calls.remove(c))
                }) else {
                    return;
                };
                let result = codex_call_result(p);
                let exit_code = codex_call_exit_code(p);
                item.status = if result.is_error || exit_code.is_some_and(|c| c != 0) {
                    ItemStatus::Failed
                } else {
                    ItemStatus::Done
                };
                if let ItemPayload::Tool {
                    output,
                    images,
                    stats,
                    ..
                } = &mut item.payload
                {
                    *output = result.output;
                    *images = result.images;
                    if exit_code.is_some() {
                        *stats = Some(ToolStats {
                            exit_code,
                            ..ToolStats::default()
                        });
                    }
                }
                changes.push(RolloutChange::Updated(item));
            }
            _ => {}
        }
    }
}

/// Newest `state_<n>.sqlite` in the Codex home (the thread index Codex Desktop and the CLI share).
fn codex_state_db(home: &Path) -> Option<PathBuf> {
    std::fs::read_dir(home)
        .ok()?
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let n = name
                .strip_prefix("state_")?
                .strip_suffix(".sqlite")?
                .parse::<u32>()
                .ok()?;
            Some((n, e.path()))
        })
        .max_by_key(|(n, _)| *n)
        .map(|(_, p)| p)
}

/// Subagent threads spawned by `parent` (`thread_spawn_edges` joined with `threads`). An `open`
/// edge whose child thread was updated in the last two minutes counts as running.
pub(crate) fn codex_subagent_items(home: &Path, parent: &str, now: i64) -> Vec<Item> {
    const RUNNING_WINDOW_MS: i64 = 120_000;
    let Some(db) = codex_state_db(home) else {
        return Vec::new();
    };
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        &db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT e.child_thread_id, e.status, t.agent_nickname, t.agent_role, t.agent_path,          t.title, t.first_user_message, t.created_at_ms, t.updated_at_ms          FROM thread_spawn_edges e LEFT JOIN threads t ON t.id = e.child_thread_id          WHERE e.parent_thread_id = ?1 ORDER BY COALESCE(t.created_at_ms, 0) LIMIT 500",
    ) else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([parent], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<i64>>(7)?,
            r.get::<_, Option<i64>>(8)?,
        ))
    }) else {
        return Vec::new();
    };
    let non_empty = |v: Option<String>| v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    rows.flatten()
        .enumerate()
        .map(
            |(i, (child, status, nick, role, path, title, first_msg, created, updated))| {
                let created = created.unwrap_or(0);
                let updated = updated.unwrap_or(created);
                let running = status == "open" && now > 0 && now - updated < RUNNING_WINDOW_MS;
                let label = non_empty(nick)
                    .or_else(|| non_empty(path.clone()))
                    .or_else(|| non_empty(role.clone()))
                    .unwrap_or_else(|| format!("agent {}", &child[..child.len().min(8)]));
                let name = match non_empty(path) {
                    Some(p) if !label.contains(&p) => format!("{label} ({p})"),
                    _ => label,
                };
                Item {
                    id: stable_id("codex_sub", &format!("{parent}:{child}")),
                    turn: "turn_1".to_string(),
                    seq: i as u64 + 1,
                    ts: created,
                    status: if running {
                        ItemStatus::Running
                    } else {
                        ItemStatus::Done
                    },
                    agent: None,
                    payload: ItemPayload::Subagent {
                        agent_id: child,
                        name,
                        parent: Some(parent.to_string()),
                        state: if running {
                            SubagentState::Running
                        } else {
                            SubagentState::Done
                        },
                        summary: non_empty(title)
                            .or_else(|| non_empty(first_msg))
                            .map(|s| s.chars().take(400).collect()),
                        tools: 0,
                        started_at: created,
                        ended_at: (!running).then_some(updated),
                    },
                }
            },
        )
        .collect()
}

/// Context usage from the newest `token_count` event in the last 512 KB of a plain rollout file.
fn codex_rollout_tail_usage(path: &Path) -> Option<SessionUsage> {
    use std::io::{Read, Seek, SeekFrom};
    if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"))
    {
        return None;
    }
    const TAIL: u64 = 512 * 1024;
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(TAIL);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    f.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    text.lines()
        .rev()
        .filter(|l| l.contains("\"token_count\""))
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find_map(|v| codex_token_count_usage(v.get("payload")?))
}

/// `event_msg/token_count`: the last request's total is what currently sits in the context window.
fn codex_token_count_usage(p: &Value) -> Option<SessionUsage> {
    if p.get("type").and_then(Value::as_str) != Some("token_count") {
        return None;
    }
    let info = p.get("info")?;
    let window = info.get("model_context_window").and_then(Value::as_u64)?;
    let used = info
        .get("last_token_usage")
        .and_then(|u| u.get("total_tokens"))
        .and_then(Value::as_u64)?;
    let total = info
        .get("total_token_usage")
        .and_then(|u| u.get("total_tokens"))
        .and_then(Value::as_u64);
    Some(SessionUsage {
        context_used: used,
        context_window: window,
        cost_usd: None,
        tokens: total,
    })
}

/// 工具输出：`output` 可能是字符串，也可能是 `[{type:"input_text", text}, {type:"input_image", …}]`
/// 片段数组（截图类工具）。文字只留前 16 KB，超出时标记截断（完整内容仍在电脑上的记录里）；
/// 图片拆成 `images` 引用，不再混进文字（B15）。
fn codex_call_result(p: &Value) -> SplitToolResult {
    match p.get("output") {
        Some(Value::String(s)) => SplitToolResult {
            output: bounded_tool_output(s),
            ..SplitToolResult::default()
        },
        Some(v @ (Value::Array(_) | Value::Object(_))) => split_tool_result(v),
        _ => SplitToolResult::default(),
    }
}

/// Exit code a shell-style call reported in its output, when it says so:
/// `Process exited with code N` / `Exit code: N` in the header lines, or the older JSON
/// `{"output": "...", "metadata": {"exit_code": N}}` string.
fn codex_call_exit_code(p: &Value) -> Option<i32> {
    let s = p.get("output").and_then(Value::as_str)?;
    if s.starts_with('{')
        && let Ok(v) = serde_json::from_str::<Value>(s)
        && let Some(code) = v.pointer("/metadata/exit_code").and_then(Value::as_i64)
    {
        return Some(code as i32);
    }
    for line in s.lines().take(6) {
        let line = line.trim();
        let rest = line
            .strip_prefix("Process exited with code ")
            .or_else(|| line.strip_prefix("Exit code: "));
        if let Some(code) = rest.and_then(|r| r.trim().parse::<i32>().ok()) {
            return Some(code);
        }
    }
    None
}

/// 从记录里的一次工具调用取出给人看的目标：命令、路径或查询词。
/// `function_call` 的参数在 `arguments`（JSON 字符串），`custom_tool_call` 的在 `input`（自由文本）。
/// 以前只读 `arguments`，Codex 的 `exec` 自定义工具因此全都没有目标，时间线上只剩一排排「执行命令」。
fn codex_call_target(p: &Value) -> String {
    let raw = p
        .get("arguments")
        .and_then(Value::as_str)
        .or_else(|| p.get("input").and_then(Value::as_str))
        .unwrap_or("");
    let mut picked: Option<String> = None;
    if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(raw) {
        for key in [
            "cmd",
            "command",
            "path",
            "file_path",
            "query",
            "pattern",
            "url",
        ] {
            match obj.get(key) {
                Some(Value::String(v)) if !v.trim().is_empty() => {
                    picked = Some(v.clone());
                    break;
                }
                Some(Value::Array(parts)) if !parts.is_empty() => {
                    let joined = parts
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(" ");
                    // `["bash", "-lc", "<脚本>"]` 这种包装只留真正的命令。
                    let shown = parts
                        .last()
                        .and_then(Value::as_str)
                        .filter(|_| parts.len() >= 3)
                        .map(ToString::to_string)
                        .unwrap_or(joined);
                    if !shown.trim().is_empty() {
                        picked = Some(shown);
                        break;
                    }
                }
                _ => {}
            }
        }
    }
    // Codex 的 code 模式把调用写成 JS：`await tools.exec_command({cmd:"…"})`，取出里面真正的命令或路径。
    let text = picked
        .or_else(|| js_call_string_arg(raw))
        .unwrap_or_else(|| raw.to_string());
    let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines.clone().next().unwrap_or("");
    // Scripts often open with `r=.local/…`, `set -euo pipefail` or a comment; show the first real command.
    let line = lines.find(|l| !is_shell_preamble(l)).unwrap_or(first);
    line.chars().take(120).collect()
}

fn is_shell_preamble(line: &str) -> bool {
    if line.starts_with('#') || line.starts_with("set -") || line == "{" {
        return true;
    }
    let mut parts = line.splitn(2, '=');
    let (Some(name), Some(value)) = (parts.next(), parts.next()) else {
        return false;
    };
    let name = name.strip_prefix("export ").unwrap_or(name);
    !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && !value.contains(' ')
}

/// 在 code 模式的 JS 片段里找第一个 `cmd:"…"`（其次 `command`/`path`/`file_path`/`query`/`url`）的字符串值。
fn js_call_string_arg(src: &str) -> Option<String> {
    if !src.contains("tools.") {
        return None;
    }
    for key in ["cmd", "command", "path", "file_path", "query", "url"] {
        let mut from = 0;
        while let Some(pos) = src[from..].find(key) {
            let start = from + pos;
            from = start + key.len();
            let before_ok = start == 0
                || !src[..start]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_');
            if !before_ok {
                continue;
            }
            let rest = src[from..].trim_start_matches(['"', '\'']);
            let rest = rest.trim_start();
            let Some(rest) = rest.strip_prefix(':') else {
                continue;
            };
            let rest = rest.trim_start();
            let mut chars = rest.chars();
            let Some(quote) = chars.next().filter(|c| matches!(c, '"' | '\'' | '`')) else {
                continue;
            };
            let mut out = String::new();
            let mut escaped = false;
            for c in chars {
                if escaped {
                    out.push(match c {
                        'n' => '\n',
                        't' => '\t',
                        other => other,
                    });
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == quote {
                    break;
                } else {
                    out.push(c);
                }
            }
            if !out.trim().is_empty() {
                return Some(out);
            }
        }
    }
    None
}

/// Codex 注入到对话里的上下文（AGENTS.md、`<environment_context>`、目标提醒等）以 user 消息落盘。
/// 新版记录在 `internal_chat_message_metadata_passthrough.content_item_metadata[].provenance.type`
/// 标注来源，只有含 `user` 来源的才是用户输入；旧版没有元数据时按固定开头识别。
fn is_codex_injected_user_message(payload: &Value, text: &str) -> bool {
    if let Some(meta) = payload
        .get("internal_chat_message_metadata_passthrough")
        .and_then(|m| m.get("content_item_metadata"))
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
    {
        return !meta.iter().any(|m| {
            m.get("provenance")
                .and_then(|p| p.get("type"))
                .and_then(Value::as_str)
                == Some("user")
        });
    }
    is_codex_injected_text(text)
}

/// Fixed openings of the context Codex injects as user messages (AGENTS.md, environment, …).
fn is_codex_injected_text(text: &str) -> bool {
    let head = text.trim_start();
    [
        "# AGENTS.md instructions for ",
        "<environment_context>",
        "<user_instructions>",
        "<codex_internal_context",
        "<permissions instructions>",
    ]
    .iter()
    .any(|prefix| head.starts_with(prefix))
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

#[cfg(test)]
mod rollout_config_tests {
    #[test]
    fn latest_settings_win_even_after_many_mb_of_output() {
        let dir = std::env::temp_dir().join(format!("rd-hub-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rollout-x.jsonl");
        let mut text = String::new();
        let line = |v: serde_json::Value| format!("{v}\n");
        text += &line(serde_json::json!({"type":"turn_context","payload":{
            "model":"gpt-6.1-terra","effort":"high","approval_policy":"on-request"}}));
        // A turn's worth of tool output well past any fixed tail window.
        let filler = "x".repeat(300 * 1024);
        for _ in 0..40 {
            text += &line(serde_json::json!({"type":"response_item","payload":{
                "type":"custom_tool_call_output","output": filler}}));
        }
        text += &line(
            serde_json::json!({"type":"event_msg","payload":{"type":"thread_settings_applied",
            "thread_settings":{"model":"gpt-6.2-astra","reasoning_effort":"ultra","service_tier":"default"}}}),
        );
        text += &line(serde_json::json!({"type":"response_item","payload":{
            "type":"custom_tool_call_output","output": filler}}));
        std::fs::write(&path, text).unwrap();
        let cfg =
            super::codex_rollout_tail_config(&path, &super::CodexUserDefaults::default()).unwrap();
        assert_eq!(cfg.model.as_deref(), Some("gpt-6.2-astra"));
        assert_eq!(cfg.effort.as_deref(), Some("ultra"));
        assert_eq!(cfg.fast, Some(false));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod call_target_tests {
    #[test]
    fn shell_preamble_lines_are_skipped() {
        let p = serde_json::json!({"input": "r=.local/phase10\nset -euo pipefail\njq '.items' \"$r/state.json\""});
        assert_eq!(
            super::codex_call_target(&p),
            "jq '.items' \"$r/state.json\""
        );
        let p = serde_json::json!({"input": "x=1"});
        assert_eq!(super::codex_call_target(&p), "x=1");
    }

    #[test]
    fn token_count_gives_context_usage() {
        let p = serde_json::json!({"type":"token_count","info":{
            "total_token_usage":{"total_tokens":90000},
            "last_token_usage":{"total_tokens":28652},
            "model_context_window":475000}});
        let u = super::codex_token_count_usage(&p).unwrap();
        assert_eq!(
            (u.context_used, u.context_window, u.tokens),
            (28652, 475000, Some(90000))
        );
        assert!(
            super::codex_token_count_usage(&serde_json::json!({"type":"token_count","info":null}))
                .is_none()
        );
    }

    #[test]
    fn code_mode_view_image_is_read() {
        let lines = vec![
            serde_json::json!({"timestamp":"2026-11-27T16:26:07.873Z","type":"response_item","payload":{
            "type":"custom_tool_call","id":"ctc_v","call_id":"call_v","name":"exec",
            "input":"const i=await tools.view_image({path:\"/tmp/a.png\"});image(i.image_url)"}}),
        ];
        let items = super::parse_codex_rollout_entries(&lines, "n");
        match &items[0].payload {
            hub_proto::ItemPayload::Tool {
                verb_key, target, ..
            } => {
                assert_eq!(verb_key, "tool.view_image");
                assert_eq!(target, "/tmp/a.png");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn rollout_items_use_line_time_and_attach_output() {
        let lines = vec![
            serde_json::json!({"timestamp":"2026-11-27T16:26:07.873Z","type":"response_item","payload":{
                "type":"custom_tool_call","id":"ctc_1","call_id":"call_1","name":"exec",
                "input":"const r=await tools.exec_command({cmd:\"ls\"});"}}),
            serde_json::json!({"timestamp":"2026-11-27T16:26:08.000Z","type":"response_item","payload":{
                "type":"custom_tool_call_output","call_id":"call_1",
                "output":[{"type":"input_text","text":"a\nb\n"}]}}),
        ];
        let items = super::parse_codex_rollout_entries(&lines, "n");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].ts, 1_795_796_767_873);
        let again = super::parse_codex_rollout_entries(&lines, "n");
        assert_eq!(items, again);
        match &items[0].payload {
            hub_proto::ItemPayload::Tool { target, output, .. } => {
                assert_eq!(target, "ls");
                assert_eq!(output.as_ref().map(|o| o.text.as_str()), Some("a\nb"));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// 新版记录同时写 `event_msg/item_completed` 和 `response_item`；只按 `response_item` 解析，
    /// 且 Codex 注入的上下文（AGENTS.md、环境信息、目标提醒）不算用户消息、也不开新 turn。
    #[test]
    fn rollout_skips_injected_context_and_event_duplicates() {
        let user_meta = |kind: &str, prov: &str| {
            serde_json::json!({"turn_id":"t","content_item_kinds":[kind],
                "content_item_metadata":[{"provenance":{"type":prov}}]})
        };
        let lines = vec![
            serde_json::json!({"timestamp":"2026-11-17T04:43:44.000Z","type":"response_item","payload":{
                "type":"message","id":"msg_u1","role":"user",
                "internal_chat_message_metadata_passthrough": user_meta("user.text","user"),
                "content":[{"type":"input_text","text":"port the game"}]}}),
            serde_json::json!({"timestamp":"2026-11-17T04:43:44.001Z","type":"event_msg","payload":{
                "type":"item_completed","turn_id":"t","item":{"type":"UserMessage","id":"ev_u1",
                "content":[{"type":"text","text":"port the game"}]}}}),
            serde_json::json!({"timestamp":"2026-11-17T04:43:45.000Z","type":"response_item","payload":{
                "type":"message","id":"msg_ctx","role":"user",
                "internal_chat_message_metadata_passthrough": user_meta("agents_md.instructions","agents_md"),
                "content":[{"type":"input_text","text":"# AGENTS.md instructions for /p"},
                           {"type":"input_text","text":"<environment_context></environment_context>"}]}}),
            serde_json::json!({"timestamp":"2026-11-17T04:43:46.000Z","type":"response_item","payload":{
                "type":"message","id":"msg_goal","role":"user",
                "internal_chat_message_metadata_passthrough": user_meta("goal.internal_context","harness"),
                "content":[{"type":"input_text","text":"<codex_internal_context source=\"goal\">go on"}]}}),
            // Older records carry no metadata: recognised by their fixed opening.
            serde_json::json!({"timestamp":"2026-11-17T04:43:47.000Z","type":"response_item","payload":{
                "type":"message","role":"user",
                "content":[{"type":"input_text","text":"<environment_context>\n<cwd>/p</cwd>"}]}}),
            serde_json::json!({"timestamp":"2026-11-17T04:43:48.000Z","type":"event_msg","payload":{
                "type":"item_completed","turn_id":"t","item":{"type":"AgentMessage","id":"ev_a1",
                "content":[{"type":"Text","text":"done"}]}}}),
            serde_json::json!({"timestamp":"2026-11-17T04:43:48.001Z","type":"response_item","payload":{
                "type":"message","id":"msg_a1","role":"assistant",
                "content":[{"type":"output_text","text":"done"}]}}),
        ];
        let items = super::parse_codex_rollout_entries(&lines, "n");
        let ids: Vec<&str> = items.iter().map(|it| it.id.as_str()).collect();
        assert_eq!(ids, ["msg_u1", "msg_a1"]);
        assert!(items.iter().all(|it| it.turn == "turn_1"));
        assert_eq!(items[1].seq, 2);
    }

    #[test]
    fn code_mode_js_takes_inner_command() {
        let p = serde_json::json!({
            "input": "const q=await tools.exec_command({cmd:\"date '+%H'\\njq .\", yield_time_ms:1000});"
        });
        assert_eq!(super::codex_call_target(&p), "date '+%H'");
        let p = serde_json::json!({
            "input": "const i=await tools.view_image({path:\"/tmp/a.png\"});image(i.image_url)"
        });
        assert_eq!(super::codex_call_target(&p), "/tmp/a.png");
    }

    use super::codex_call_target;
    use serde_json::json;

    #[test]
    fn custom_tool_input_uses_first_line() {
        let p = json!({"type": "custom_tool_call", "name": "exec", "input": "\n  cargo test -p hub-core\nmore"});
        assert_eq!(codex_call_target(&p), "cargo test -p hub-core");
    }

    #[test]
    fn function_call_arguments_pick_command() {
        let p = json!({"arguments": "{\"cmd\": \"git status\", \"workdir\": \"/x\"}"});
        assert_eq!(codex_call_target(&p), "git status");
        let p = json!({"arguments": "{\"command\": [\"bash\", \"-lc\", \"ls -la\"]}"});
        assert_eq!(codex_call_target(&p), "ls -la");
        let p = json!({"arguments": "{\"path\": \"src/main.rs\"}"});
        assert_eq!(codex_call_target(&p), "src/main.rs");
    }

    #[test]
    fn empty_stays_empty() {
        assert_eq!(codex_call_target(&json!({})), "");
    }
}

#[cfg(test)]
mod window_kind_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn single_weekly_primary_window_is_labelled_week() {
        let q = parse_codex_rate_limits(&json!({"rateLimits": {"primary": {
            "usedPercent": 94.0, "windowDurationMins": 10080, "resetsAt": 1796327584
        }}}))
        .unwrap();
        assert_eq!(q.windows.len(), 1);
        assert_eq!(q.windows[0].kind, QuotaWindowKind::Week);
    }

    #[test]
    fn usual_pair_keeps_five_hours_and_week() {
        let q = parse_codex_rate_limits(&json!({"rateLimits": {
            "primary": {"usedPercent": 10.0, "windowDurationMins": 300},
            "secondary": {"usedPercent": 20.0, "windowDurationMins": 10080}
        }}))
        .unwrap();
        assert_eq!(q.windows[0].kind, QuotaWindowKind::FiveHours);
        assert_eq!(q.windows[1].kind, QuotaWindowKind::Week);
    }

    #[test]
    fn missing_duration_falls_back_to_position() {
        let q = parse_codex_rate_limits(&json!({"primary": {"usedPercent": 1.0}})).unwrap();
        assert_eq!(q.windows[0].kind, QuotaWindowKind::FiveHours);
    }
}

#[cfg(test)]
mod subagent_index_tests {
    use super::codex_subagent_items;
    use hub_proto::{ItemPayload, SubagentState};

    #[test]
    fn spawn_edges_become_subagent_items() {
        let home = std::env::temp_dir().join(format!("rdhub-codex-sub-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        // An older index next to the current one must be ignored.
        std::fs::write(home.join("state_4.sqlite"), b"").unwrap();
        let conn = rusqlite::Connection::open(home.join("state_5.sqlite")).unwrap();
        conn.execute_batch(
            "CREATE TABLE thread_spawn_edges (parent_thread_id TEXT NOT NULL, child_thread_id TEXT NOT NULL PRIMARY KEY, status TEXT NOT NULL);
             CREATE TABLE threads (id TEXT PRIMARY KEY, title TEXT NOT NULL DEFAULT '', first_user_message TEXT NOT NULL DEFAULT '',
               agent_nickname TEXT, agent_role TEXT, agent_path TEXT, created_at_ms INTEGER, updated_at_ms INTEGER);
             INSERT INTO thread_spawn_edges VALUES ('p', 'c1', 'closed'), ('p', 'c2', 'open'), ('other', 'c3', 'open');
             INSERT INTO threads VALUES ('c1', '', 'Clean the cache', 'Darwin', NULL, '/root/cleanup', 1000, 2000);
             INSERT INTO threads VALUES ('c2', 'Review', '', 'Euclid', NULL, NULL, 3000, 9000);",
        )
        .unwrap();
        drop(conn);
        let items = codex_subagent_items(&home, "p", 10_000);
        assert_eq!(items.len(), 2);
        match &items[0].payload {
            ItemPayload::Subagent {
                agent_id,
                name,
                state,
                summary,
                ..
            } => {
                assert_eq!(agent_id, "c1");
                assert_eq!(name, "Darwin (/root/cleanup)");
                assert_eq!(*state, SubagentState::Done);
                assert_eq!(summary.as_deref(), Some("Clean the cache"));
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(
            &items[1].payload,
            ItemPayload::Subagent {
                state: SubagentState::Running,
                ..
            }
        ));
        // Long after the last update an `open` edge is no longer running.
        let later = codex_subagent_items(&home, "p", 10_000_000);
        assert!(matches!(
            &later[1].payload,
            ItemPayload::Subagent {
                state: SubagentState::Done,
                ..
            }
        ));
        let _ = std::fs::remove_dir_all(&home);
    }
}

#[cfg(test)]
mod subagent_filter_tests {
    use super::{
        CodexUserDefaults, codex_hidden_session_ids, codex_thread_is_subagent,
        parse_codex_rollout_head, parse_codex_thread_meta, read_codex_thread_names,
    };
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};

    fn temp_home(label: &str) -> PathBuf {
        let home = std::env::temp_dir().join(format!(
            "rdhub-codex-{label}-{}-{}",
            std::process::id(),
            super::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join("sessions/2026/12/02")).unwrap();
        home
    }

    fn guardian_meta(id: &str) -> Value {
        json!({
            "id": id,
            "session_id": "01a19753-parent",
            "parent_thread_id": "01a19753-parent",
            "cwd": "/work/dsp",
            "source": {"subagent": {"other": "guardian"}},
            "thread_source": "guardian_review"
        })
    }

    fn user_message(text: &str) -> Value {
        json!({"type": "response_item", "payload": {
            "type": "message", "role": "user",
            "content": [{"type": "input_text", "text": text}]
        }})
    }

    fn write_rollout(home: &Path, id: &str, meta: Value, rest: &[Value]) -> PathBuf {
        let path = home.join(format!(
            "sessions/2026/12/02/rollout-2026-12-02T17-51-51-{id}.jsonl"
        ));
        let mut text = format!("{}\n", json!({"type": "session_meta", "payload": meta}));
        for v in rest {
            text += &format!("{v}\n");
        }
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn subagent_threads_are_told_apart_from_user_threads_and_forks() {
        // Guardian approval reviewer and a spawned worker, as Codex writes their rollouts.
        assert!(codex_thread_is_subagent(&guardian_meta("g")));
        assert!(codex_thread_is_subagent(&json!({
            "source": {"subagent": {"thread_spawn": {"parent_thread_id": "p", "depth": 1}}},
            "thread_source": "subagent", "parent_thread_id": "p"
        })));
        // A user thread Codex Desktop marked `thread_source: subagent`, and a user fork.
        assert!(!codex_thread_is_subagent(
            &json!({"source": "vscode", "thread_source": "subagent"})
        ));
        assert!(!codex_thread_is_subagent(&json!({
            "source": "vscode", "thread_source": "agent_forked_thread", "forked_from_id": "p"
        })));
        assert!(!codex_thread_is_subagent(
            &json!({"source": "exec", "thread_source": "user"})
        ));
        // app-server `thread/list` entries spell it in camelCase.
        assert!(codex_thread_is_subagent(
            &json!({"source": {"subAgent": {"other": "guardian"}}})
        ));
        assert!(codex_thread_is_subagent(
            &json!({"source": "subAgentOther"})
        ));
        assert!(!codex_thread_is_subagent(&json!({"source": "appServer"})));
        // Without `source`, the guardian kind or a parent thread decides.
        assert!(codex_thread_is_subagent(
            &json!({"threadSource": "guardian_review"})
        ));
        assert!(codex_thread_is_subagent(&json!({"parentThreadId": "p"})));
        assert!(!codex_thread_is_subagent(&json!({"forked_from_id": "p"})));
        assert!(!codex_thread_is_subagent(&json!({})));
    }

    #[test]
    fn rollout_scan_flags_guardian_and_titles_past_injected_context() {
        let home = temp_home("head");
        let agents = "# AGENTS.md instructions for /work/dsp\n\n<INSTRUCTIONS>…</INSTRUCTIONS>";
        let guardian = write_rollout(
            &home,
            "01a2362a-guardian",
            guardian_meta("01a2362a-guardian"),
            &[
                user_message(agents),
                user_message("Approve `rm -rf build`?"),
            ],
        );
        let user = write_rollout(
            &home,
            "01a2-user",
            json!({"id": "01a2-user", "cwd": "/work/dsp", "source": "vscode", "thread_source": "user"}),
            &[
                user_message(agents),
                user_message(
                    "<environment_context>\n  <cwd>/work/dsp</cwd>\n</environment_context>",
                ),
                user_message("Fix the FFT window"),
            ],
        );
        let defaults = CodexUserDefaults::default();
        let none = HashMap::new();

        let head = parse_codex_rollout_head(&guardian, &defaults, &none).unwrap();
        assert!(head.subagent);

        let head = parse_codex_rollout_head(&user, &defaults, &none).unwrap();
        assert!(!head.subagent);
        assert_eq!(head.meta.title.as_deref(), Some("Fix the FFT window"));
        assert_eq!(head.meta.turn_count, 1);

        // The sidebar name from `session_index.jsonl` wins over the first message.
        std::fs::write(
            home.join("session_index.jsonl"),
            concat!(
                "{\"id\":\"01a2-user\",\"thread_name\":\"Old name\",\"updated_at\":\"2026-12-01T00:00:00Z\"}\n",
                "{\"id\":\"01a2-user\",\"thread_name\":\"FFT window fix\",\"updated_at\":\"2026-12-02T00:00:00Z\"}\n",
                "not json\n",
            ),
        )
        .unwrap();
        let names = read_codex_thread_names(Some(&home));
        let head = parse_codex_rollout_head(&user, &defaults, &names).unwrap();
        assert_eq!(head.meta.title.as_deref(), Some("FFT window fix"));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn thread_list_drops_subagents_and_skips_injected_previews() {
        let defaults = CodexUserDefaults::default();
        let mut names = HashMap::new();
        let guardian = json!({
            "id": "g", "cwd": "/work", "preview": "# AGENTS.md instructions for /work",
            "source": {"subAgent": {"other": "guardian"}}, "parentThreadId": "p"
        });
        assert!(parse_codex_thread_meta(&guardian, &defaults, &names).is_none());

        let injected = json!({
            "id": "u", "cwd": "/work", "source": "vscode",
            "preview": "# AGENTS.md instructions for /work\n…"
        });
        let meta = parse_codex_thread_meta(&injected, &defaults, &names).unwrap();
        assert_eq!(meta.title, None);
        names.insert("u".to_string(), "Port the parser".to_string());
        let meta = parse_codex_thread_meta(&injected, &defaults, &names).unwrap();
        assert_eq!(meta.title.as_deref(), Some("Port the parser"));

        let named =
            json!({"id": "n", "cwd": "/work", "source": "cli", "name": "Mine", "preview": "hi"});
        let meta = parse_codex_thread_meta(&named, &defaults, &names).unwrap();
        assert_eq!(meta.title.as_deref(), Some("Mine"));
        let plain = json!({"id": "q", "cwd": "/work", "source": "cli", "preview": "hi"});
        let meta = parse_codex_thread_meta(&plain, &defaults, &names).unwrap();
        assert_eq!(meta.title.as_deref(), Some("hi"));
    }

    #[test]
    fn hidden_ids_come_from_the_thread_index_and_rollout_heads() {
        let home = temp_home("hidden");
        let conn = rusqlite::Connection::open(home.join("state_5.sqlite")).unwrap();
        conn.execute_batch(
            r#"CREATE TABLE threads (id TEXT PRIMARY KEY, source TEXT NOT NULL, thread_source TEXT);
             INSERT INTO threads VALUES ('guardian', '{"subagent":{"other":"guardian"}}', 'guardian_review');
             INSERT INTO threads VALUES ('worker', '{"subagent":{"thread_spawn":{"parent_thread_id":"p"}}}', 'subagent');
             INSERT INTO threads VALUES ('user', 'vscode', 'user');
             INSERT INTO threads VALUES ('legacy-user', 'vscode', 'subagent');"#,
        )
        .unwrap();
        drop(conn);
        // Not in the index: decided by the rollout head.
        write_rollout(
            &home,
            "rollout-only-guardian",
            guardian_meta("rollout-only-guardian"),
            &[],
        );
        write_rollout(
            &home,
            "rollout-only-user",
            json!({"id": "rollout-only-user", "cwd": "/work", "source": "cli"}),
            &[],
        );
        let ids: Vec<String> = [
            "guardian",
            "worker",
            "user",
            "legacy-user",
            "rollout-only-guardian",
            "rollout-only-user",
            "unknown",
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        let mut hidden = codex_hidden_session_ids(&home, &ids, true);
        hidden.sort();
        assert_eq!(hidden, vec!["guardian", "rollout-only-guardian", "worker"]);
        // The listing path only consults the index.
        let mut hidden = codex_hidden_session_ids(&home, &ids, false);
        hidden.sort();
        assert_eq!(hidden, vec!["guardian", "worker"]);
        let _ = std::fs::remove_dir_all(&home);
    }
}

#[cfg(test)]
mod account_switch_tests {
    use super::*;
    use crate::testing::fake_proc::{FakeProcessSpawner, FixtureStep};
    use serde_json::json;

    fn app_server(used: f64) -> Vec<FixtureStep> {
        vec![
            FixtureStep::In {
                expect: json!({"method": "initialize"}),
            },
            FixtureStep::Out {
                line: json!({"jsonrpc": "2.0", "id": "$last_id", "result": {}}),
            },
            FixtureStep::In {
                expect: json!({"method": "initialized"}),
            },
            FixtureStep::In {
                expect: json!({"method": "account/rateLimits/read"}),
            },
            FixtureStep::Out {
                line: json!({"jsonrpc": "2.0", "id": "$last_id", "result": {"rateLimits": {"primary": {
                    "usedPercent": used, "windowDurationMins": 10080, "resetsAt": 1800000000
                }}}}),
            },
        ]
    }

    fn touch(auth: &Path, secs: u64) {
        std::fs::write(auth, format!("{{\"n\":{secs}}}")).unwrap();
        let f = std::fs::File::options().write(true).open(auth).unwrap();
        f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    }

    #[tokio::test]
    async fn quota_follows_an_account_switch() {
        let home = std::env::temp_dir().join(format!("rdhub-codex-auth-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let auth = home.join("auth.json");
        touch(&auth, 1_700_000_000);

        let spawner =
            FakeProcessSpawner::from_multiple_scripts(vec![app_server(97.0), app_server(5.0)]);
        let adapter = CodexAdapter::with_spawner(
            spawner.clone(),
            PathBuf::from("/fake/codex"),
            Some(home.clone()),
        );
        let q = adapter.quota().await.unwrap().quota;
        assert_eq!(q.windows[0].used_percent, 97.0);

        // The user logs into another account: the idle app-server is replaced and the new limits show up.
        touch(&auth, 1_700_000_500);
        let q = adapter.quota().await.unwrap().quota;
        assert_eq!(q.windows[0].used_percent, 5.0);
        assert_eq!(spawner.captured_spawns().len(), 2);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[tokio::test]
    async fn no_old_account_quota_when_the_new_one_cannot_be_read() {
        let home = std::env::temp_dir().join(format!("rdhub-codex-auth2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let auth = home.join("auth.json");
        touch(&auth, 1_700_000_000);

        // Only one app-server script: the respawn after the switch fails.
        let spawner = FakeProcessSpawner::from_multiple_scripts(vec![app_server(97.0)]);
        let adapter = CodexAdapter::with_spawner(
            spawner.clone(),
            PathBuf::from("/fake/codex"),
            Some(home.clone()),
        );
        assert_eq!(
            adapter.quota().await.unwrap().quota.windows[0].used_percent,
            97.0
        );
        touch(&auth, 1_700_000_500);
        let q = adapter.quota().await.unwrap().quota;
        assert!(
            q.windows.is_empty(),
            "stale quota of the previous account: {q:?}"
        );
        let _ = std::fs::remove_dir_all(&home);
    }
}

#[cfg(test)]
mod rollout_watch_tests {
    //! B14 / C04 / B15: the watch path tails a rollout incrementally and pushes every new
    //! version of a tool call (start, result, failure) under its one id.
    use super::*;
    use base64::Engine as _;
    use std::io::Write;

    fn line(v: Value) -> String {
        format!("{v}\n")
    }

    fn png_data_url(tag: &str) -> String {
        let mut b = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".to_vec();
        b.extend_from_slice(&4u32.to_be_bytes());
        b.extend_from_slice(&2u32.to_be_bytes());
        b.extend_from_slice(tag.as_bytes());
        format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(b)
        )
    }

    /// A multi-turn rollout: commands that succeed and fail, a screenshot tool, an aborted turn.
    fn history(rounds: usize) -> String {
        let mut s = String::new();
        for r in 0..rounds {
            let ts = |sec: usize| format!("2026-12-16T10:{:02}:{:02}.000Z", r % 60, sec);
            let ri = |payload: Value, sec: usize| {
                line(json!({"timestamp": ts(sec), "type": "response_item", "payload": payload}))
            };
            s += &ri(
                json!({"type":"message","role":"user","id":format!("u{r}"),
                "content":[{"type":"input_text","text":format!("第 {r} 轮：检查构建")}]}),
                0,
            );
            s += &ri(
                json!({"type":"reasoning","id":format!("rs{r}"),
                "summary":[{"type":"summary_text","text":"先看看目录"}]}),
                1,
            );
            s += &ri(
                json!({"type":"function_call","name":"exec_command","call_id":format!("ok{r}"),
                "arguments": json!({"cmd": format!("ls -la dir{r}")}).to_string()}),
                2,
            );
            s += &ri(
                json!({"type":"function_call_output","call_id":format!("ok{r}"),
                "output":"Chunk ID: 1\nWall time: 0.1 seconds\nProcess exited with code 0\nOutput:\nfile.txt"}),
                3,
            );
            s += &ri(
                json!({"type":"custom_tool_call","name":"js","namespace":"mcp__cua_repl",
                "call_id":format!("shot{r}"),"input":"await tools.screenshot()"}),
                4,
            );
            s += &ri(
                json!({"type":"custom_tool_call_output","call_id":format!("shot{r}"),
                "output":[{"type":"input_text","text":"截图完成"},
                          {"type":"input_image","image_url": png_data_url(&format!("r{r}"))}]}),
                5,
            );
            s += &ri(
                json!({"type":"function_call","name":"exec_command","call_id":format!("bad{r}"),
                "arguments": json!({"cmd":"cargo build"}).to_string()}),
                6,
            );
            s += &ri(
                json!({"type":"function_call_output","call_id":format!("bad{r}"),
                "output":"Process exited with code 101\nOutput:\nerror[E0425]"}),
                7,
            );
            s += &ri(
                json!({"type":"message","role":"assistant","id":format!("a{r}"),
                "content":[{"type":"output_text","text":"构建失败，原因如下"}]}),
                8,
            );
            s += &line(
                json!({"timestamp": ts(9), "type":"event_msg","payload":{"type":"task_complete"}}),
            );
            s += &ri(
                json!({"type":"function_call","name":"exec_command","call_id":format!("cut{r}"),
                "arguments": json!({"cmd":"sleep 100"}).to_string()}),
                10,
            );
            s += &line(
                json!({"timestamp": ts(11), "type":"event_msg","payload":{"type":"turn_aborted"}}),
            );
        }
        s
    }

    fn temp_path(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("rdhub-cdx-watch-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("rollout-2026-12-16T10-00-00-n.jsonl")
    }

    /// Appends `text` in `chunks` byte slices (splitting lines and UTF-8 characters), polling
    /// after each; returns the final timeline (first-seen order, latest version per id) and the
    /// number of events pushed.
    fn run_watch(text: &str, chunks: usize, tag: &str) -> (Vec<Item>, usize) {
        let path = temp_path(tag);
        std::fs::write(&path, "").unwrap();
        let mut watch = CodexRolloutWatch::new(path.clone(), "n");
        let bytes = text.as_bytes();
        let step = bytes.len().div_ceil(chunks).max(1);
        let mut order: Vec<String> = Vec::new();
        let mut latest: HashMap<String, Item> = HashMap::new();
        let mut events = 0usize;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        for piece in bytes.chunks(step) {
            file.write_all(piece).unwrap();
            file.flush().unwrap();
            for ev in watch.poll() {
                events += 1;
                let item = match ev {
                    AdapterEvent::ItemStarted { item } | AdapterEvent::ItemCompleted { item } => {
                        item
                    }
                    other => panic!("unexpected {other:?}"),
                };
                if !latest.contains_key(&item.id) {
                    order.push(item.id.clone());
                }
                latest.insert(item.id.clone(), item);
            }
        }
        // A quiet poll pushes nothing new.
        assert!(watch.poll().is_empty());
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
        (
            order
                .into_iter()
                .map(|id| latest.remove(&id).unwrap())
                .collect(),
            events,
        )
    }

    fn tool_of(items: &[Item], id: &str) -> Item {
        items.iter().find(|i| i.id == id).cloned().unwrap()
    }

    #[test]
    fn chunked_appends_match_whole_file_parse() {
        let text = history(12);
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let batch = parse_codex_rollout_entries(&lines, "n");
        let (one, _) = run_watch(&text, 1, "1");
        let (ten, _) = run_watch(&text, 10, "10");
        let (thousand, _) = run_watch(&text, 1000, "1000");
        assert_eq!(one, batch);
        assert_eq!(ten, batch);
        assert_eq!(thousand, batch);

        // One item per call id, with its settled state.
        let ok = tool_of(&batch, "ok3");
        assert_eq!(ok.status, ItemStatus::Done);
        let bad = tool_of(&batch, "bad3");
        assert_eq!(bad.status, ItemStatus::Failed);
        let ItemPayload::Tool { stats, output, .. } = &bad.payload else {
            panic!()
        };
        assert_eq!(stats.as_ref().unwrap().exit_code, Some(101));
        assert!(output.as_ref().unwrap().text.contains("E0425"));
        assert_eq!(tool_of(&batch, "cut3").status, ItemStatus::Cancelled);
        let shot = tool_of(&batch, "shot3");
        let ItemPayload::Tool { output, images, .. } = &shot.payload else {
            panic!()
        };
        assert_eq!(output.as_ref().unwrap().text, "截图完成");
        let img = &images.as_ref().unwrap()[0];
        assert_eq!(
            (img.mime.as_str(), img.width, img.height),
            ("image/png", Some(4), Some(2))
        );
        assert_eq!(batch.iter().filter(|i| i.id == "shot3").count(), 1);
    }

    #[test]
    fn late_result_updates_the_same_call() {
        let path = temp_path("late");
        let call = line(
            json!({"type":"response_item","payload":{"type":"function_call",
            "name":"exec_command","call_id":"c1","arguments":"{\"cmd\":\"make\"}"}}),
        );
        let out = line(
            json!({"type":"response_item","payload":{"type":"function_call_output",
            "call_id":"c1","output":"Process exited with code 0\nOutput:\nbuilt"}}),
        );
        std::fs::write(&path, &call).unwrap();
        let mut watch = CodexRolloutWatch::new(path.clone(), "n");

        let first = watch.poll();
        assert_eq!(first.len(), 1);
        let AdapterEvent::ItemStarted { item } = &first[0] else {
            panic!("{first:?}")
        };
        assert_eq!((item.id.as_str(), item.status), ("c1", ItemStatus::Running));

        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        // Half a line first: nothing until the newline arrives.
        f.write_all(&out.as_bytes()[..20]).unwrap();
        assert!(watch.poll().is_empty());
        f.write_all(&out.as_bytes()[20..]).unwrap();
        let second = watch.poll();
        assert_eq!(second.len(), 1);
        let AdapterEvent::ItemCompleted { item } = &second[0] else {
            panic!("{second:?}")
        };
        assert_eq!((item.id.as_str(), item.status), ("c1", ItemStatus::Done));
        let ItemPayload::Tool { output, .. } = &item.payload else {
            panic!()
        };
        assert!(output.as_ref().unwrap().text.ends_with("built"));
        assert!(watch.poll().is_empty());

        // A replaced (shorter) file is parsed again from the start.
        std::fs::write(&path, &call).unwrap();
        let again = watch.poll();
        assert!(matches!(&again[..], [AdapterEvent::ItemStarted { item }] if item.id == "c1"));
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_call_closed_while_quiet_still_takes_its_late_output() {
        // A long build writes nothing for a while; a watcher that starts then closes the open call so it does
        // not spin forever. When the command finally ends, its output must still reach the same item.
        let mut parser = CodexRolloutParser::new("n");
        let call = json!({"type":"response_item","payload":{"type":"function_call",
            "name":"exec_command","call_id":"slow","arguments":"{\"cmd\":\"cargo build\"}"}});
        let started = parser.push(&call);
        assert!(
            matches!(&started[..], [RolloutChange::New(item)] if item.status == ItemStatus::Running)
        );
        let closed = parser.close_open_calls(ItemStatus::Done);
        assert_eq!(closed.len(), 1);
        assert_eq!(
            (closed[0].id.as_str(), closed[0].status),
            ("slow", ItemStatus::Done)
        );

        let out = json!({"type":"response_item","payload":{"type":"function_call_output",
            "call_id":"slow","output":"Process exited with code 101\nOutput:\nerror[E0425]"}});
        let late = parser.push(&out);
        let [RolloutChange::Updated(item)] = &late[..] else {
            panic!("late output was dropped")
        };
        assert_eq!(
            (item.id.as_str(), item.status),
            ("slow", ItemStatus::Failed)
        );
        let ItemPayload::Tool { output, .. } = &item.payload else {
            panic!()
        };
        assert!(output.as_ref().unwrap().text.contains("E0425"));
        // Only once: a duplicate output line finds nothing to update.
        assert!(parser.push(&out).is_empty());

        // The memory of closed calls is bounded.
        for i in 0..(SETTLED_CALLS_MAX + 40) {
            let call = json!({"type":"response_item","payload":{"type":"function_call",
                "name":"exec_command","call_id":format!("c{i}"),"arguments":"{\"cmd\":\"true\"}"}});
            parser.push(&call);
            parser.close_open_calls(ItemStatus::Done);
        }
        assert_eq!(parser.settled_calls.len(), SETTLED_CALLS_MAX);
    }

    #[test]
    fn mcp_tool_call_splits_screenshot_and_caps_text() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let route = SessionRoute::new(tx);
        let png = png_data_url("mcp");
        let data = png.split_once(',').unwrap().1.to_string();
        let raw = json!({
            "type": "mcpToolCall", "id": "m1", "server": "browser", "tool": "screenshot",
            "status": "completed",
            "result": {"content": [
                {"type": "text", "text": "x".repeat(40 * 1024)},
                {"type": "image", "data": data, "mimeType": "image/png"}
            ]}
        });
        let items = convert_codex_item(&raw, "t1", &route, ItemStatus::Done);
        let ItemPayload::Tool { output, images, .. } = &items[0].payload else {
            panic!()
        };
        let output = output.as_ref().unwrap();
        assert!(output.truncated);
        assert!(output.text.len() <= crate::tool_results::TOOL_OUTPUT_MAX_BYTES);
        assert!(!output.text.contains("base64") && !output.text.contains("iVBOR"));
        assert_eq!(images.as_ref().unwrap().len(), 1);

        let failed = json!({"type": "mcpToolCall", "id": "m2", "server": "s", "tool": "t",
            "status": "failed", "result": null, "error": {"message": "tool crashed"}});
        let items = convert_codex_item(&failed, "t1", &route, ItemStatus::Done);
        assert_eq!(items[0].status, ItemStatus::Failed);
        let ItemPayload::Tool { output, .. } = &items[0].payload else {
            panic!()
        };
        assert_eq!(output.as_ref().unwrap().text, "tool crashed");
    }
}
