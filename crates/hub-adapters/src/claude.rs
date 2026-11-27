use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, ProcessSpawner, ProcessTerminator, RPC_REQUEST_TIMEOUT,
    RealProcessSpawner, SpawnRequest, classify_harness_error, encode_claude_project_slug,
    is_file_recently_modified, locate_binary, make_id, now_ms, probe_binary_version,
    read_jsonl_or_zstd, stable_id, write_ndjson_line,
};
use crate::line_reader::LineReader;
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
    ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvMcp, EnvMcpState, EnvPlugin,
    EnvSkill, EnvState, HarnessId, HarnessState, ImageCap, Item, ItemPayload, ItemStatus, ModeInfo,
    ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState, QuestionOption,
    QuestionPrompt, QuestionState, Quota, QuotaLimited, QuotaState, QuotaWindow, QuotaWindowKind,
    ReadCap, RewindCap, SessionConfig, SessionUsage, StreamingCap, SubagentState, TodoEntry,
    TodoItemState, ToolOutput, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWrite;
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub fn claude_capabilities() -> Capabilities {
    Capabilities {
        streaming: StreamingCap::Full,
        approvals: ApprovalCap::Bool(true),
        questions: ApprovalCap::Bool(true),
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
                id: "acceptEdits".to_string(),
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
            ModeInfo {
                id: "bypassPermissions".to_string(),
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
        native_queue: NativeQueueCap::Bool(false),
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

fn map_claude_mode(mode: &str) -> (&'static str, NormMode) {
    match mode {
        "plan" | "read_only" => ("plan", NormMode::Plan),
        "default" | "ask" => ("default", NormMode::Ask),
        "auto" => ("auto", NormMode::Other),
        "bypassPermissions" | "full" => ("bypassPermissions", NormMode::Full),
        _ => ("acceptEdits", NormMode::AutoEdit),
    }
}

type PendingControlMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

#[derive(Debug, Clone)]
struct PendingClaudeControl {
    request_id: String,
    item_id: String,
    tool_input: Value,
}

/// Claude Code adapter (`claude -p --input-format stream-json --output-format stream-json ...`, 04-adapters.md section 3).
pub struct ClaudeAdapter {
    manual_path: Option<String>,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    config_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
}

impl ClaudeAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self {
            manual_path,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            config_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            last_quota: Arc::new(Mutex::new(None)),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        config_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_path: None,
            spawner,
            fake_exe: Some(fake_exe),
            config_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            last_quota: Arc::new(Mutex::new(None)),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
        }
    }

    fn config_dir(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.config_dir_override {
            return Some(custom.clone());
        }
        if let Ok(env_dir) = std::env::var("CLAUDE_CONFIG_DIR")
            && !env_dir.trim().is_empty()
        {
            return Some(PathBuf::from(env_dir));
        }
        dirs::home_dir().map(|h| h.join(".claude"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        locate_binary("claude", self.manual_path.as_deref(), env)
    }

    fn discover_session_files(&self, cwd_filter: Option<&Path>) -> Vec<PathBuf> {
        let Some(root) = self.config_dir().map(|d| d.join("projects")) else {
            return Vec::new();
        };
        let mut files = Vec::new();
        if let Some(cwd) = cwd_filter {
            let slug = encode_claude_project_slug(cwd);
            collect_jsonl_in_dir(&root.join(slug), &mut files);
        } else if let Ok(entries) = std::fs::read_dir(&root) {
            for entry in entries.flatten() {
                if entry.path().is_dir() {
                    collect_jsonl_in_dir(&entry.path(), &mut files);
                }
            }
        }
        files
    }

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        let want_name = format!("{native_id}.jsonl");
        self.discover_session_files(None).into_iter().find(|p| {
            p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n == want_name)
        })
    }
}

fn collect_jsonl_in_dir(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("jsonl") {
            out.push(p);
        }
    }
}

#[async_trait]
impl HarnessAdapter for ClaudeAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Claude
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        if let Some(ref fake) = self.fake_exe {
            return ProbeResult {
                id: HarnessId::Claude,
                installed: true,
                executable: Some(fake.clone()),
                version: Some("2.1.311".to_string()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: claude_capabilities(),
                models: Vec::new(),
            };
        }

        let Some(exe) = self.resolve_exe(env) else {
            return ProbeResult {
                id: HarnessId::Claude,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps: claude_capabilities(),
                models: Vec::new(),
            };
        };

        let version = probe_binary_version(&exe, env).await;
        ProbeResult {
            id: HarnessId::Claude,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: claude_capabilities(),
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
        for path in self.discover_session_files(q.cwd.as_deref()) {
            if let Some(meta) = parse_claude_session_meta(&path) {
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
        let mut items = parse_claude_history_items(&path, native_id)?;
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
        // Refuse taking over a desktop-active Claude session unless forking
        if let Some(ref sid) = spec.native_id
            && !spec.fork
            && let Some(path) = self.find_session_file(sid)
            && is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
            && !self.active_sessions.lock().unwrap().contains(sid)
        {
            return Err(AdapterError::SessionBusyElsewhere);
        }

        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let (mode_id, norm) = map_claude_mode(spec.config.mode.as_deref().unwrap_or("acceptEdits"));

        let session_id = match (&spec.native_id, spec.fork) {
            (Some(id), false) => id.clone(),
            _ => make_uuid_v4(),
        };

        let mut args = vec![
            "-p".to_string(),
            "--input-format".to_string(),
            "stream-json".to_string(),
            "--output-format".to_string(),
            "stream-json".to_string(),
            "--verbose".to_string(),
            "--include-partial-messages".to_string(),
            "--permission-prompt-tool".to_string(),
            "stdio".to_string(),
            "--permission-mode".to_string(),
            mode_id.to_string(),
        ];

        match (&spec.native_id, spec.fork) {
            (Some(orig), true) => {
                args.push("--resume".to_string());
                args.push(orig.clone());
                args.push("--fork-session".to_string());
                args.push("--session-id".to_string());
                args.push(session_id.clone());
            }
            (Some(orig), false) => {
                args.push("--resume".to_string());
                args.push(orig.clone());
            }
            (None, _) => {
                args.push("--session-id".to_string());
                args.push(session_id.clone());
            }
        }
        if let Some(ref model) = spec.config.model {
            args.push("--model".to_string());
            args.push(model.clone());
        }

        let io = self
            .spawner
            .spawn(SpawnRequest {
                program: exe,
                args,
                cwd: spec.cwd.clone(),
                env,
                extra_env: Vec::new(),
            })
            .await?;

        self.active_sessions
            .lock()
            .unwrap()
            .insert(session_id.clone());

        let stdin = Arc::new(AsyncMutex::new(io.stdin));
        let pending_controls: PendingControlMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let seq = Arc::new(AtomicU64::new(0));
        let turn_index = Arc::new(AtomicU64::new(0));
        let current_turn = Arc::new(Mutex::new(None::<String>));

        let stderr_buf = Arc::new(Mutex::new(String::new()));
        if let Some(stderr) = io.stderr {
            let buf = Arc::clone(&stderr_buf);
            tokio::spawn(async move {
                let mut lr = LineReader::new(stderr);
                while let Ok(Some(line)) = lr.next_line().await {
                    let mut g = buf.lock().unwrap();
                    if g.len() < 4096 {
                        if !g.is_empty() {
                            g.push('\n');
                        }
                        g.push_str(&line);
                    }
                }
            });
        }

        let reader_ctx = ClaudeReaderCtx {
            sink: sink.clone(),
            seq: Arc::clone(&seq),
            current_turn: Arc::clone(&current_turn),
            pending_controls: Arc::clone(&pending_controls),
            pending_approvals: Arc::clone(&pending_approvals),
            pending_questions: Arc::clone(&pending_questions),
            last_quota: Arc::clone(&self.last_quota),
            last_env_snapshot: Arc::clone(&self.last_env_snapshot),
            stderr_buf,
        };
        tokio::spawn(run_claude_reader(io.stdout, reader_ctx));

        let session = ClaudeSession {
            native_id: session_id,
            cwd: spec.cwd,
            stdin,
            terminator: AsyncMutex::new(Some(io.terminator)),
            sink,
            seq,
            turn_index,
            current_turn,
            pending_controls,
            pending_approvals,
            pending_questions,
            active_sessions: Arc::clone(&self.active_sessions),
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: mode_id.to_string(),
                norm,
                fast: spec.config.fast,
            },
        };

        // Send initialize control request (non-fatal if CLI does not require explicit initialize)
        let _ = session
            .send_control_request(json!({ "subtype": "initialize" }))
            .await;

        Ok(Box::new(session))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let mut out = Vec::new();
        for path in self.discover_session_files(None) {
            if is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
                && let Some(meta) = parse_claude_session_meta(&path)
                && !active_set.contains(&meta.native_id)
            {
                out.push(ExternalActivity {
                    native_id: meta.native_id,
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
                if let Ok(items) = parse_claude_history_items(&path, &owned_id) {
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
        Ok(vec![
            ModelInfo {
                id: "claude-opus-4-6".to_string(),
                label: "Claude Opus 4.6".to_string(),
                efforts: vec!["low".into(), "medium".into(), "high".into(), "max".into()],
                default_effort: Some("high".into()),
                fast: Some(true),
                images: Some(true),
            },
            ModelInfo {
                id: "claude-sonnet-4-6".to_string(),
                label: "Claude Sonnet 4.6".to_string(),
                efforts: vec!["low".into(), "medium".into(), "high".into()],
                default_effort: Some("medium".into()),
                fast: Some(true),
                images: Some(true),
            },
            ModelInfo {
                id: "claude-haiku-4-5".to_string(),
                label: "Claude Haiku 4.5".to_string(),
                efforts: vec!["low".into(), "medium".into()],
                default_effort: Some("low".into()),
                fast: Some(true),
                images: Some(true),
            },
        ])
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        if let Some(cached) = self.last_quota.lock().unwrap().clone() {
            return Ok(QuotaSnapshot { quota: cached });
        }
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Claude,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::NeedsRun,
                limited: None,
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

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Err(AdapterError::Unsupported("oneshot".to_string()))
    }
}

struct ClaudeSession {
    native_id: String,
    cwd: PathBuf,
    stdin: Arc<AsyncMutex<Pin<Box<dyn AsyncWrite + Send>>>>,
    terminator: AsyncMutex<Option<Box<dyn ProcessTerminator>>>,
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    pending_controls: PendingControlMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    config: SessionConfig,
}

impl ClaudeSession {
    async fn send_control_request(&self, request: Value) -> AdapterResult<Value> {
        let req_id = make_id("ctl");
        let (tx, rx) = oneshot::channel();
        self.pending_controls
            .lock()
            .unwrap()
            .insert(req_id.clone(), tx);

        let frame = json!({
            "type": "control_request",
            "request_id": req_id,
            "request": request,
        });
        {
            let mut guard = self.stdin.lock().await;
            if let Err(e) = write_ndjson_line(&mut *guard, &frame).await {
                self.pending_controls.lock().unwrap().remove(&req_id);
                return Err(e);
            }
        }

        let res = tokio::time::timeout(RPC_REQUEST_TIMEOUT, rx)
            .await
            .map_err(|_| {
                self.pending_controls.lock().unwrap().remove(&req_id);
                AdapterError::Protocol("claude control_request timed out".to_string())
            })?
            .map_err(|_| AdapterError::Protocol("claude control channel closed".to_string()))?;

        match res {
            Ok(val) => Ok(val),
            Err(err_msg) => Err(classify_harness_error(&err_msg)),
        }
    }

    async fn send_control_response(&self, request_id: &str, response: Value) -> AdapterResult<()> {
        let frame = json!({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": request_id,
                "response": response,
            }
        });
        let mut guard = self.stdin.lock().await;
        write_ndjson_line(&mut *guard, &frame).await
    }
}

#[async_trait]
impl LiveSession for ClaudeSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        if mode == SendMode::NativeQueue {
            return Err(AdapterError::Unsupported("nativeQueue".to_string()));
        }
        let turn_id = make_id("turn");
        let idx = self.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
        *self.current_turn.lock().unwrap() = Some(turn_id.clone());
        let ts = now_ms();

        let _ = self.sink.send(AdapterEvent::TurnStarted {
            turn_id: turn_id.clone(),
            index: idx,
            started_at: ts,
        });

        let user_item = Item {
            id: make_id("it"),
            turn: turn_id.clone(),
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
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

        // Build content array with optional base64 images
        let mut content_blocks = Vec::new();
        for (blob, path) in &input.attachment_paths {
            if blob.mime.starts_with("image/")
                && let Ok(bytes) = std::fs::read(path)
            {
                let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                content_blocks.push(json!({
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": blob.mime,
                        "data": b64,
                    }
                }));
            }
        }
        content_blocks.push(json!({ "type": "text", "text": input.text }));

        let content_val = if content_blocks.len() == 1 {
            Value::String(input.text)
        } else {
            Value::Array(content_blocks)
        };

        let frame = json!({
            "type": "user",
            "session_id": self.native_id,
            "message": {
                "role": "user",
                "content": content_val,
            }
        });
        let mut guard = self.stdin.lock().await;
        write_ndjson_line(&mut *guard, &frame).await?;
        Ok(TurnRef { turn_id })
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(Vec::new())
    }

    async fn remove_native_queued(&mut self, _id: &str) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("nativeQueue".to_string()))
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        let _ = self
            .send_control_request(json!({ "subtype": "interrupt" }))
            .await;
        Ok(())
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let pending = self
            .pending_approvals
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let response = match d.decision {
            ApprovalOption::Allow => json!({
                "behavior": "allow",
                "updatedInput": pending.tool_input,
            }),
            ApprovalOption::AllowTurn => json!({
                "behavior": "allow",
                "updatedInput": pending.tool_input,
                "updatedPermissions": [{ "type": "setMode", "mode": "acceptEdits" }],
            }),
            ApprovalOption::Deny => json!({
                "behavior": "deny",
                "message": d.note.unwrap_or_else(|| "Denied by user".to_string()),
            }),
        };

        self.send_control_response(&pending.request_id, response)
            .await?;

        let state = match d.decision {
            ApprovalOption::Allow => ApprovalState::Allowed,
            ApprovalOption::AllowTurn => ApprovalState::AllowedTurn,
            ApprovalOption::Deny => ApprovalState::Denied,
        };
        let _ = self.sink.send(AdapterEvent::ApprovalResolved {
            item_id: pending.item_id,
            approval_id: id.to_string(),
            state,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn answer_question(&mut self, id: &str, a: QuestionAnswers) -> AdapterResult<()> {
        let pending = self
            .pending_questions
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let mut answers_map = serde_json::Map::new();
        for (qid, ans) in a.answers {
            let val = if let Some(other) = ans.other
                && !other.is_empty()
            {
                other
            } else {
                ans.options.join(", ")
            };
            answers_map.insert(qid, Value::String(val));
        }

        let mut updated_input = pending.tool_input;
        if let Some(obj) = updated_input.as_object_mut() {
            obj.insert("answers".to_string(), Value::Object(answers_map));
        }

        self.send_control_response(
            &pending.request_id,
            json!({
                "behavior": "allow",
                "updatedInput": updated_input,
            }),
        )
        .await?;

        let _ = self.sink.send(AdapterEvent::QuestionResolved {
            item_id: pending.item_id,
            question_id: id.to_string(),
            state: QuestionState::Answered,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if let Some(mode) = patch.mode {
            let (mode_id, norm) = map_claude_mode(&mode);
            let _ = self
                .send_control_request(json!({
                    "subtype": "set_permission_mode",
                    "mode": mode_id,
                }))
                .await;
            self.config.mode = mode_id.to_string();
            self.config.norm = norm;
        }
        if let Some(model) = patch.model {
            let _ = self
                .send_control_request(json!({
                    "subtype": "set_model",
                    "model": model,
                }))
                .await;
            self.config.model = Some(model);
        }
        if let Some(effort) = patch.effort {
            self.config.effort = Some(effort);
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
        let frame = json!({
            "type": "user",
            "session_id": self.native_id,
            "message": { "role": "user", "content": "/compact" }
        });
        let mut guard = self.stdin.lock().await;
        write_ndjson_line(&mut *guard, &frame).await
    }

    async fn rename(&mut self, title: &str) -> AdapterResult<()> {
        let _ = self
            .send_control_request(json!({
                "subtype": "rename_session",
                "title": title,
            }))
            .await;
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
        Ok(NativeSessionMeta {
            native_id: make_uuid_v4(),
            cwd: self.cwd.clone(),
            title: None,
            created_at: now,
            updated_at: now,
            turn_count: self.turn_index.load(Ordering::SeqCst) as u32,
            config: self.config.clone(),
            archived: false,
        })
    }

    async fn rewind_conversation(
        &mut self,
        _before_turn: &TurnRef,
    ) -> AdapterResult<RewindOutcome> {
        let _ = self.sink.send(AdapterEvent::Notice {
            turn_id: self
                .current_turn
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| "turn_0".to_string()),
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

    async fn stop_background(&mut self, task_id: &str) -> AdapterResult<()> {
        let _ = self
            .send_control_request(json!({
                "subtype": "stop_task",
                "task_id": task_id,
            }))
            .await;
        Ok(())
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        if let Some(mut term) = self.terminator.lock().await.take() {
            term.terminate().await;
        }
        Ok(())
    }
}

struct ClaudeReaderCtx {
    sink: EventSink,
    seq: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    pending_controls: PendingControlMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
    stderr_buf: Arc<Mutex<String>>,
}

struct StreamingBlockState {
    item_id: String,
    is_thinking: bool,
    text: String,
    off: usize,
    seq: u64,
}

async fn run_claude_reader(
    stdout: Pin<Box<dyn tokio::io::AsyncRead + Send>>,
    ctx: ClaudeReaderCtx,
) {
    let mut reader = LineReader::new(stdout);
    let mut blocks: HashMap<u64, StreamingBlockState> = HashMap::new();
    let mut tools_by_use_id: HashMap<String, Item> = HashMap::new();

    while let Ok(Some(line)) = reader.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let ty = msg.get("type").and_then(Value::as_str).unwrap_or("");
        let turn_id = ctx
            .current_turn
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "turn_1".to_string());

        match ty {
            "control_response" => {
                if let Some(resp) = msg.get("response")
                    && let Some(req_id) = resp.get("request_id").and_then(Value::as_str)
                    && let Some(tx) = ctx.pending_controls.lock().unwrap().remove(req_id)
                {
                    if resp.get("subtype").and_then(Value::as_str) == Some("error") {
                        let err_s = resp
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("control error")
                            .to_string();
                        let _ = tx.send(Err(err_s));
                    } else {
                        let _ = tx.send(Ok(resp.get("response").cloned().unwrap_or(Value::Null)));
                    }
                }
            }
            "control_request" => {
                let Some(request_id) = msg.get("request_id").and_then(Value::as_str) else {
                    continue;
                };
                let Some(req) = msg.get("request") else {
                    continue;
                };
                if req.get("subtype").and_then(Value::as_str) == Some("can_use_tool") {
                    let tool_name = req
                        .get("tool_name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool");
                    let tool_input = req.get("input").cloned().unwrap_or(json!({}));
                    let item_id = make_id("it");

                    if tool_name == "AskUserQuestion" {
                        let question_id = make_id("q");
                        let questions = parse_claude_questions(&tool_input);
                        ctx.pending_questions.lock().unwrap().insert(
                            question_id.clone(),
                            PendingClaudeControl {
                                request_id: request_id.to_string(),
                                item_id: item_id.clone(),
                                tool_input,
                            },
                        );
                        let _ = ctx.sink.send(AdapterEvent::QuestionAsked {
                            item_id,
                            turn_id,
                            question_id,
                            questions,
                        });
                    } else if tool_name == "ExitPlanMode" {
                        let plan_md = tool_input
                            .get("plan")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let plan_item = Item {
                            id: make_id("it"),
                            turn: turn_id.clone(),
                            seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                            ts: now_ms(),
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Plan {
                                markdown: plan_md.clone(),
                                state: PlanState::Proposed,
                            },
                        };
                        let _ = ctx
                            .sink
                            .send(AdapterEvent::ItemCompleted { item: plan_item });

                        let approval_id = make_id("apr");
                        ctx.pending_approvals.lock().unwrap().insert(
                            approval_id.clone(),
                            PendingClaudeControl {
                                request_id: request_id.to_string(),
                                item_id: item_id.clone(),
                                tool_input,
                            },
                        );
                        let _ = ctx.sink.send(AdapterEvent::ApprovalRequested {
                            item_id,
                            turn_id,
                            approval_id,
                            akind: ApprovalKind::Plan,
                            title: "Approve plan".to_string(),
                            body: plan_md,
                            preview: None,
                            options: vec![ApprovalOption::Deny, ApprovalOption::Allow],
                        });
                    } else {
                        let approval_id = make_id("apr");
                        let akind = match tool_name {
                            "Bash" => ApprovalKind::Command,
                            "Edit" | "Write" | "MultiEdit" => ApprovalKind::Change,
                            n if n.starts_with("mcp__") => ApprovalKind::Mcp,
                            _ => ApprovalKind::Permission,
                        };
                        let body = tool_input
                            .get("command")
                            .or_else(|| tool_input.get("file_path"))
                            .and_then(Value::as_str)
                            .map(ToString::to_string)
                            .unwrap_or_else(|| tool_input.to_string());
                        ctx.pending_approvals.lock().unwrap().insert(
                            approval_id.clone(),
                            PendingClaudeControl {
                                request_id: request_id.to_string(),
                                item_id: item_id.clone(),
                                tool_input,
                            },
                        );
                        let _ = ctx.sink.send(AdapterEvent::ApprovalRequested {
                            item_id,
                            turn_id,
                            approval_id,
                            akind,
                            title: format!("Allow {tool_name}"),
                            body,
                            preview: None,
                            options: vec![
                                ApprovalOption::Deny,
                                ApprovalOption::AllowTurn,
                                ApprovalOption::Allow,
                            ],
                        });
                    }
                }
            }
            "system" => {
                let subtype = msg.get("subtype").and_then(Value::as_str).unwrap_or("");
                match subtype {
                    "init" => {
                        let env_state = parse_claude_init_env(&msg);
                        *ctx.last_env_snapshot.lock().unwrap() = env_state.clone();
                        let _ = ctx.sink.send(AdapterEvent::EnvChanged { env: env_state });
                    }
                    "compact_boundary" => {
                        let _ = ctx.sink.send(AdapterEvent::Notice {
                            turn_id,
                            level: NoticeLevel::Info,
                            code: NoticeCode::Compacted,
                            data: None,
                        });
                    }
                    "task_started" | "task_updated" | "task_notification" => {
                        let agent_id = msg
                            .get("task_id")
                            .and_then(Value::as_str)
                            .unwrap_or("task")
                            .to_string();
                        let state = match subtype {
                            "task_notification" => SubagentState::Done,
                            _ => SubagentState::Running,
                        };
                        let item = Item {
                            id: format!("sub_{agent_id}"),
                            turn: turn_id,
                            seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                            ts: now_ms(),
                            status: if state == SubagentState::Running {
                                ItemStatus::Running
                            } else {
                                ItemStatus::Done
                            },
                            agent: None,
                            payload: ItemPayload::Subagent {
                                agent_id,
                                name: msg
                                    .get("description")
                                    .and_then(Value::as_str)
                                    .unwrap_or("subagent")
                                    .to_string(),
                                parent: None,
                                state,
                                summary: msg
                                    .get("summary")
                                    .and_then(Value::as_str)
                                    .map(ToString::to_string),
                                tools: 0,
                                started_at: now_ms(),
                                ended_at: if state == SubagentState::Running {
                                    None
                                } else {
                                    Some(now_ms())
                                },
                            },
                        };
                        let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                    }
                    _ => {}
                }
            }
            "stream_event" => {
                if let Some(ev) = msg.get("event") {
                    let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
                    let idx = ev.get("index").and_then(Value::as_u64).unwrap_or(0);
                    match ev_type {
                        "content_block_start" => {
                            let btype = ev
                                .get("content_block")
                                .and_then(|b| b.get("type"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if btype == "text" || btype == "thinking" {
                                let is_thinking = btype == "thinking";
                                let item_id = make_id("it");
                                let seq_num = ctx.seq.fetch_add(1, Ordering::SeqCst) + 1;
                                let payload = if is_thinking {
                                    ItemPayload::Reasoning {
                                        text: String::new(),
                                    }
                                } else {
                                    ItemPayload::Assistant {
                                        text: String::new(),
                                    }
                                };
                                let _ = ctx.sink.send(AdapterEvent::ItemStarted {
                                    item: Item {
                                        id: item_id.clone(),
                                        turn: turn_id,
                                        seq: seq_num,
                                        ts: now_ms(),
                                        status: ItemStatus::Running,
                                        agent: None,
                                        payload,
                                    },
                                });
                                blocks.insert(
                                    idx,
                                    StreamingBlockState {
                                        item_id,
                                        is_thinking,
                                        text: String::new(),
                                        off: 0,
                                        seq: seq_num,
                                    },
                                );
                            }
                        }
                        "content_block_delta" => {
                            if let Some(state) = blocks.get_mut(&idx) {
                                let delta_text = ev
                                    .get("delta")
                                    .and_then(|d| {
                                        d.get("text")
                                            .or_else(|| d.get("thinking"))
                                            .and_then(Value::as_str)
                                    })
                                    .unwrap_or("");
                                if !delta_text.is_empty() {
                                    let off = state.off;
                                    state.off += delta_text.chars().count();
                                    state.text.push_str(delta_text);
                                    let _ = ctx.sink.send(AdapterEvent::ItemDelta {
                                        id: state.item_id.clone(),
                                        off,
                                        text: delta_text.to_string(),
                                    });
                                }
                            }
                        }
                        "content_block_stop" => {
                            if let Some(state) = blocks.remove(&idx) {
                                let payload = if state.is_thinking {
                                    ItemPayload::Reasoning { text: state.text }
                                } else {
                                    ItemPayload::Assistant { text: state.text }
                                };
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                                    item: Item {
                                        id: state.item_id,
                                        turn: turn_id,
                                        seq: state.seq,
                                        ts: now_ms(),
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload,
                                    },
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
            "assistant" => {
                if let Some(content) = msg
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    let parent_agent = msg
                        .get("parent_tool_use_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    for block in content {
                        let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                        if btype == "tool_use" {
                            let use_id = block
                                .get("id")
                                .and_then(Value::as_str)
                                .map(ToString::to_string)
                                .unwrap_or_else(|| make_id("tool"));
                            let name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_string();
                            let input = block.get("input").cloned().unwrap_or(json!({}));

                            if name == "TodoWrite" {
                                let todos = parse_claude_todos(&input);
                                let item = Item {
                                    id: use_id,
                                    turn: turn_id.clone(),
                                    seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                                    ts: now_ms(),
                                    status: ItemStatus::Done,
                                    agent: parent_agent.clone(),
                                    payload: ItemPayload::Todo { items: todos },
                                };
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                                continue;
                            }

                            let class = classify_tool(&name, None);
                            let target = input
                                .get("command")
                                .or_else(|| input.get("file_path"))
                                .or_else(|| input.get("pattern"))
                                .or_else(|| input.get("description"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();

                            let item = Item {
                                id: use_id.clone(),
                                turn: turn_id.clone(),
                                seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                                ts: now_ms(),
                                status: ItemStatus::Running,
                                agent: parent_agent.clone(),
                                payload: ItemPayload::Tool {
                                    category: class.category,
                                    name: name.clone(),
                                    verb_key: class.verb_key.to_string(),
                                    target: target.clone(),
                                    output: None,
                                    stats: None,
                                    images: None,
                                },
                            };
                            tools_by_use_id.insert(use_id.clone(), item.clone());
                            let _ = ctx.sink.send(AdapterEvent::ItemStarted { item });

                            if matches!(name.as_str(), "Edit" | "Write" | "MultiEdit")
                                && !target.is_empty()
                            {
                                let change_item = Item {
                                    id: format!("chg_{use_id}"),
                                    turn: turn_id.clone(),
                                    seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                                    ts: now_ms(),
                                    status: ItemStatus::Done,
                                    agent: parent_agent.clone(),
                                    payload: ItemPayload::Change {
                                        path: target,
                                        op: if name == "Write" {
                                            ChangeOp::Create
                                        } else {
                                            ChangeOp::Modify
                                        },
                                        added: 1,
                                        removed: 0,
                                    },
                                };
                                let _ = ctx
                                    .sink
                                    .send(AdapterEvent::ItemCompleted { item: change_item });
                            }
                        }
                    }
                }
            }
            "user" => {
                if let Some(content) = msg
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    for block in content {
                        if block.get("type").and_then(Value::as_str) == Some("tool_result")
                            && let Some(use_id) = block.get("tool_use_id").and_then(Value::as_str)
                            && let Some(mut item) = tools_by_use_id.remove(use_id)
                        {
                            let is_err = block
                                .get("is_error")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            item.status = if is_err {
                                ItemStatus::Failed
                            } else {
                                ItemStatus::Done
                            };
                            let text = extract_tool_result_text(block.get("content"));
                            if let ItemPayload::Tool { ref mut output, .. } = item.payload {
                                *output = Some(ToolOutput {
                                    text,
                                    truncated: false,
                                    blob: None,
                                });
                            }
                            let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                        }
                    }
                }
            }
            "rate_limit_event" => {
                if let Some(info) = msg.get("rate_limit_info") {
                    let quota = parse_claude_rate_limit(info);
                    let is_rejected =
                        info.get("status").and_then(Value::as_str) == Some("rejected");
                    *ctx.last_quota.lock().unwrap() = Some(quota.clone());
                    let _ = ctx.sink.send(AdapterEvent::QuotaUpdated { quota });
                    if is_rejected {
                        let _ = ctx.sink.send(AdapterEvent::Notice {
                            turn_id,
                            level: NoticeLevel::Warn,
                            code: NoticeCode::UsageLimited,
                            data: Some(info.clone()),
                        });
                    }
                }
            }
            "result" => {
                if let Some(usage) = msg.get("usage") {
                    let input_t = usage
                        .get("input_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let cache_read = usage
                        .get("cache_read_input_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let output_t = usage
                        .get("output_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let total = input_t + cache_read + output_t;
                    let cost = msg.get("total_cost_usd").and_then(Value::as_f64);
                    let _ = ctx.sink.send(AdapterEvent::UsageUpdated {
                        usage: SessionUsage {
                            context_used: total,
                            context_window: 200_000,
                            cost_usd: cost,
                            tokens: Some(total),
                        },
                    });
                }

                let is_error = msg
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let subtype = msg.get("subtype").and_then(Value::as_str).unwrap_or("");
                let status = if subtype == "interrupted" {
                    TurnStatus::Interrupted
                } else if is_error {
                    TurnStatus::Failed
                } else {
                    TurnStatus::Completed
                };
                let _ = ctx.sink.send(AdapterEvent::TurnCompleted {
                    turn_id,
                    status,
                    ended_at: now_ms(),
                });
            }
            _ => {}
        }
    }

    // EOF: fail any pending control calls and report crash if stderr non-empty
    let stderr_tail = ctx.stderr_buf.lock().unwrap().clone();
    let waiters: Vec<_> = ctx
        .pending_controls
        .lock()
        .unwrap()
        .drain()
        .map(|(_, tx)| tx)
        .collect();
    for tx in waiters {
        let _ = tx.send(Err(stderr_tail.clone()));
    }
    if !stderr_tail.trim().is_empty() {
        let code_str = match classify_harness_error(&stderr_tail) {
            AdapterError::NotLoggedIn => "HARNESS_NOT_LOGGED_IN",
            _ => "HARNESS_CRASHED",
        };
        let turn_id = ctx
            .current_turn
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "turn_0".to_string());
        let _ = ctx.sink.send(AdapterEvent::Notice {
            turn_id,
            level: NoticeLevel::Error,
            code: NoticeCode::HarnessError,
            data: Some(json!({ "code": code_str, "stderr": stderr_tail })),
        });
    }
}

fn parse_claude_questions(input: &Value) -> Vec<QuestionPrompt> {
    input
        .get("questions")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .enumerate()
                .map(|(i, q)| {
                    let id = q
                        .get("header")
                        .or_else(|| q.get("id"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .unwrap_or_else(|| format!("q_{i}"));
                    let text = q
                        .get("question")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let multi = q
                        .get("multiSelect")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let options = q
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
                    QuestionPrompt {
                        id,
                        text,
                        multi,
                        allow_other: true,
                        options,
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_claude_todos(input: &Value) -> Vec<TodoEntry> {
    input
        .get("todos")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    let text = t.get("content").and_then(Value::as_str)?.to_string();
                    let state = match t.get("status").and_then(Value::as_str) {
                        Some("completed") => TodoItemState::Done,
                        Some("in_progress") => TodoItemState::Active,
                        _ => TodoItemState::Pending,
                    };
                    Some(TodoEntry { text, state })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_claude_init_env(msg: &Value) -> EnvState {
    let mut env = EnvState::default();
    if let Some(arr) = msg.get("skills").and_then(Value::as_array) {
        for s in arr {
            if let Some(name) = s.as_str().or_else(|| s.get("name").and_then(Value::as_str)) {
                env.skills.push(EnvSkill {
                    name: name.to_string(),
                    source: "claude".to_string(),
                });
            }
        }
    }
    if let Some(arr) = msg.get("plugins").and_then(Value::as_array) {
        for p in arr {
            if let Some(name) = p.as_str().or_else(|| p.get("name").and_then(Value::as_str)) {
                env.plugins.push(EnvPlugin {
                    name: name.to_string(),
                    state: "active".to_string(),
                });
            }
        }
    }
    if let Some(arr) = msg.get("mcp_servers").and_then(Value::as_array) {
        for m in arr {
            if let Some(name) = m.get("name").and_then(Value::as_str) {
                let state = match m.get("status").and_then(Value::as_str) {
                    Some("needs_auth") => EnvMcpState::NeedsAuth,
                    Some("failed") | Some("error") => EnvMcpState::Failed,
                    Some("disabled") => EnvMcpState::Disabled,
                    _ => EnvMcpState::Connected,
                };
                env.mcp.push(EnvMcp {
                    name: name.to_string(),
                    state,
                    tools: None,
                });
            }
        }
    }
    if let Some(arr) = msg.get("slash_commands").and_then(Value::as_array) {
        for c in arr {
            if let Some(name) = c.as_str() {
                env.commands.push(EnvCommand {
                    name: if name.starts_with('/') {
                        name.to_string()
                    } else {
                        format!("/{name}")
                    },
                    desc: None,
                    source: EnvCommandSource::Builtin,
                });
            }
        }
    }
    env
}

fn parse_claude_rate_limit(info: &Value) -> Quota {
    let rtype = info
        .get("rateLimitType")
        .and_then(Value::as_str)
        .unwrap_or("five_hour");
    let kind = match rtype {
        "seven_day" | "seven_day_opus" | "seven_day_sonnet" => QuotaWindowKind::Week,
        "five_hour" => QuotaWindowKind::FiveHours,
        _ => QuotaWindowKind::Other,
    };
    let used_pct = info
        .get("utilization")
        .and_then(Value::as_f64)
        .map(|u| if u <= 1.0 { u * 100.0 } else { u })
        .unwrap_or(0.0);
    let resets_at = info
        .get("resetsAt")
        .and_then(Value::as_i64)
        .map(|s| if s < 10_000_000_000 { s * 1000 } else { s });
    let limited = if info.get("status").and_then(Value::as_str) == Some("rejected") {
        Some(QuotaLimited { resets_at })
    } else {
        None
    };
    Quota {
        harness: HarnessId::Claude,
        plan: None,
        updated_at: now_ms(),
        windows: vec![QuotaWindow {
            kind,
            label: None,
            used_percent: used_pct,
            resets_at,
        }],
        usage: None,
        state: QuotaState::Ok,
        limited,
    }
}

fn extract_tool_result_text(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

fn parse_claude_session_meta(path: &Path) -> Option<NativeSessionMeta> {
    let native_id = path.file_stem()?.to_str()?.to_string();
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
        if v.get("type").and_then(Value::as_str) == Some("user")
            && v.get("isMeta").and_then(Value::as_bool) != Some(true)
        {
            turns += 1;
            if title.is_none() {
                title = extract_claude_user_text(v)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.chars().take(60).collect());
            }
        }
        if v.get("type").and_then(Value::as_str) == Some("summary")
            && let Some(s) = v.get("summary").and_then(Value::as_str)
        {
            title = Some(s.to_string());
        }
    }

    let mtime_ms = std::fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or_else(now_ms);

    Some(NativeSessionMeta {
        native_id,
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at: mtime_ms,
        updated_at: mtime_ms,
        turn_count: turns,
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "acceptEdits".to_string(),
            norm: NormMode::AutoEdit,
            fast: None,
        },
        archived: false,
    })
}

pub fn parse_claude_history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let entries = read_jsonl_or_zstd(path)?;
    let mut items = Vec::new();
    let mut seq = 0u64;
    let mut turn_idx = 0u32;

    for (idx, v) in entries.iter().enumerate() {
        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
        let ts = now_ms();
        match ty {
            "user" => {
                if let Some(text) = extract_claude_user_text(v)
                    && !text.is_empty()
                {
                    turn_idx += 1;
                    seq += 1;
                    items.push(Item {
                        id: stable_id("cld", &format!("{native_id}:{idx}:u")),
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
            "assistant" => {
                if let Some(blocks) = v
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    for (bidx, block) in blocks.iter().enumerate() {
                        let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                        match btype {
                            "text" => {
                                let text = block.get("text").and_then(Value::as_str).unwrap_or("");
                                if !text.is_empty() {
                                    seq += 1;
                                    items.push(Item {
                                        id: stable_id("cld", &format!("{native_id}:{idx}:{bidx}")),
                                        turn: format!("turn_{}", turn_idx.max(1)),
                                        seq,
                                        ts,
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload: ItemPayload::Assistant {
                                            text: text.to_string(),
                                        },
                                    });
                                }
                            }
                            "thinking" => {
                                let text =
                                    block.get("thinking").and_then(Value::as_str).unwrap_or("");
                                if !text.is_empty() {
                                    seq += 1;
                                    items.push(Item {
                                        id: stable_id("cld", &format!("{native_id}:{idx}:{bidx}")),
                                        turn: format!("turn_{}", turn_idx.max(1)),
                                        seq,
                                        ts,
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload: ItemPayload::Reasoning {
                                            text: text.to_string(),
                                        },
                                    });
                                }
                            }
                            "tool_use" => {
                                let name = block
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or("tool")
                                    .to_string();
                                let class = classify_tool(&name, None);
                                let target = block
                                    .get("input")
                                    .and_then(|i| {
                                        i.get("command")
                                            .or_else(|| i.get("file_path"))
                                            .and_then(Value::as_str)
                                    })
                                    .unwrap_or("")
                                    .to_string();
                                seq += 1;
                                items.push(Item {
                                    id: stable_id("cld", &format!("{native_id}:{idx}:{bidx}")),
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
                }
            }
            _ => {}
        }
    }

    Ok(items)
}

fn extract_claude_user_text(entry: &Value) -> Option<String> {
    let content = entry.get("message")?.get("content")?;
    match content {
        Value::String(s) => Some(s.clone()),
        Value::Array(arr) => {
            let parts: Vec<&str> = arr
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
                .filter_map(|b| b.get("text").and_then(Value::as_str))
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

fn make_uuid_v4() -> String {
    let ulid_bytes = ulid::Ulid::new().to_bytes();
    let mut b = ulid_bytes;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}
