use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, ProcessSpawner, ProcessTerminator, RPC_REQUEST_TIMEOUT,
    RealProcessSpawner, SpawnRequest, classify_harness_error, encode_dash_cwd_dir,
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
    ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvState, HarnessId, HarnessState,
    ImageCap, Item, ItemPayload, ItemStatus, ModelInfo, NativeQueueCap, NormMode, NoticeCode,
    NoticeLevel, QuestionOption, QuestionPrompt, QuestionState, Quota, QuotaState, ReadCap,
    RewindCap, SessionConfig, SessionUsage, StreamingCap, ToolOutput, TurnStatus, UsageCap,
    UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWrite;
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub fn pi_capabilities() -> Capabilities {
    let mut reasons = BTreeMap::new();
    reasons.insert(
        "approvals".to_string(),
        "cap.pi.extension_required".to_string(),
    );
    reasons.insert("modes".to_string(), "cap.pi.no_builtin_modes".to_string());
    reasons.insert(
        "quotaWindows".to_string(),
        "cap.pi.api_provider".to_string(),
    );

    Capabilities {
        streaming: StreamingCap::Full,
        approvals: ApprovalCap::Extension,
        questions: ApprovalCap::Extension,
        modes: Vec::new(),
        mode_switch: false,
        fast: false,
        steer: true,
        interrupt: true,
        fork: true,
        compact: true,
        rename: true,
        native_queue: NativeQueueCap::ClearOnly,
        subagents: ReadCap::Bool(false),
        computer: ComputerCap::Bool(false),
        plan: false,
        todo: false,
        background: ReadCap::Bool(false),
        env: EnvCapabilities {
            skills: true,
            plugins: true,
            mcp: false,
            commands: true,
        },
        rewind_conversation: RewindCap::Fork,
        quota_windows: false,
        usage: UsageCap::Bool(true),
        spectate: true,
        images: ImageCap::Bool(true),
        files: true,
        reasons,
    }
}

type PendingCmdMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

#[derive(Debug, Clone)]
struct PendingPiUi {
    request_id: String,
    item_id: String,
}

/// Pi coding agent adapter (`pi --mode rpc` NDJSON stdio, 04-adapters.md section 4).
pub struct PiAdapter {
    manual_path: Option<String>,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    sessions_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
}

impl PiAdapter {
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
        if let Ok(agent_dir) = std::env::var("PI_CODING_AGENT_DIR")
            && !agent_dir.trim().is_empty()
        {
            return Some(PathBuf::from(agent_dir).join("sessions"));
        }
        dirs::home_dir().map(|h| h.join(".pi").join("agent").join("sessions"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        locate_binary("pi", self.manual_path.as_deref(), env)
    }

    fn discover_session_files(&self, cwd_filter: Option<&Path>) -> Vec<PathBuf> {
        let Some(root) = self.sessions_root() else {
            return Vec::new();
        };
        let mut files = Vec::new();
        if let Some(cwd) = cwd_filter {
            let encoded = encode_dash_cwd_dir(cwd);
            collect_pi_jsonl(&root.join(encoded), &mut files);
        } else if let Ok(entries) = std::fs::read_dir(&root) {
            for entry in entries.flatten() {
                if entry.path().is_dir() {
                    collect_pi_jsonl(&entry.path(), &mut files);
                }
            }
        }
        files
    }

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        self.discover_session_files(None).into_iter().find(|p| {
            parse_pi_session_meta(p).is_some_and(|m| m.native_id == native_id)
                || p.file_stem().and_then(|s| s.to_str()).is_some_and(|stem| {
                    stem == native_id || stem.ends_with(&format!("_{native_id}"))
                })
        })
    }
}

fn collect_pi_jsonl(dir: &Path, out: &mut Vec<PathBuf>) {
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
impl HarnessAdapter for PiAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Pi
    }

    async fn probe(&self, env: &LoginEnv) -> ProbeResult {
        *self.last_env.lock().unwrap() = env.clone();
        if let Some(ref fake) = self.fake_exe {
            return ProbeResult {
                id: HarnessId::Pi,
                installed: true,
                executable: Some(fake.clone()),
                version: Some("1.4.0".to_string()),
                untested: false,
                state: HarnessState::Ready,
                error: None,
                caps: pi_capabilities(),
                models: Vec::new(),
            };
        }

        let Some(exe) = self.resolve_exe(env) else {
            return ProbeResult {
                id: HarnessId::Pi,
                installed: false,
                executable: None,
                version: None,
                untested: false,
                state: HarnessState::Missing,
                error: None,
                caps: pi_capabilities(),
                models: Vec::new(),
            };
        };

        let version = probe_binary_version(&exe, env).await;
        ProbeResult {
            id: HarnessId::Pi,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: pi_capabilities(),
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
            if let Some(meta) = parse_pi_session_meta(&path) {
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
        let mut items = parse_pi_history_items(&path, native_id)?;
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
        let session_id = match (&spec.native_id, spec.fork) {
            (Some(id), false) => id.clone(),
            _ => make_id("pi"),
        };

        let mut args = vec!["--mode".to_string(), "rpc".to_string()];
        match (&spec.native_id, spec.fork) {
            (Some(orig), true) => {
                args.push("--fork".to_string());
                args.push(orig.clone());
            }
            (Some(orig), false) => {
                args.push("--session".to_string());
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
        if let Some(ref effort) = spec.config.effort {
            args.push("--thinking".to_string());
            args.push(effort.clone());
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
        let pending_cmds: PendingCmdMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_approvals: Arc<Mutex<HashMap<String, PendingPiUi>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_questions: Arc<Mutex<HashMap<String, PendingPiUi>>> =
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

        let reader_ctx = PiReaderCtx {
            sink: sink.clone(),
            seq: Arc::clone(&seq),
            turn_index: Arc::clone(&turn_index),
            current_turn: Arc::clone(&current_turn),
            pending_cmds: Arc::clone(&pending_cmds),
            pending_approvals: Arc::clone(&pending_approvals),
            pending_questions: Arc::clone(&pending_questions),
            stderr_buf,
        };
        tokio::spawn(run_pi_reader(io.stdout, reader_ctx));

        let mut session = PiSession {
            native_id: session_id,
            cwd: spec.cwd,
            stdin,
            terminator: AsyncMutex::new(Some(io.terminator)),
            sink,
            seq,
            turn_index,
            current_turn,
            pending_cmds,
            pending_approvals,
            pending_questions,
            active_sessions: Arc::clone(&self.active_sessions),
            native_queue: Vec::new(),
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: "native".to_string(),
                norm: NormMode::Native,
                fast: None,
            },
        };

        if let Ok(state) = session.call_cmd("get_state", json!({})).await {
            if let Some(id) = state.get("sessionId").and_then(Value::as_str) {
                session
                    .active_sessions
                    .lock()
                    .unwrap()
                    .remove(&session.native_id);
                session.native_id = id.to_string();
                session
                    .active_sessions
                    .lock()
                    .unwrap()
                    .insert(id.to_string());
            }
            if let Some(m) = state
                .get("model")
                .and_then(|m| m.get("id").or(Some(m)))
                .and_then(Value::as_str)
            {
                session.config.model = Some(m.to_string());
            }
            if let Some(t) = state.get("thinkingLevel").and_then(Value::as_str) {
                session.config.effort = Some(t.to_string());
            }
        }

        Ok(Box::new(session))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let mut out = Vec::new();
        for path in self.discover_session_files(None) {
            if is_file_recently_modified(&path, EXTERNAL_ACTIVITY_WINDOW)
                && let Some(meta) = parse_pi_session_meta(&path)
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
                if let Ok(items) = parse_pi_history_items(&path, &owned_id) {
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
                harness: HarnessId::Pi,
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

struct PiSession {
    native_id: String,
    cwd: PathBuf,
    stdin: Arc<AsyncMutex<Pin<Box<dyn AsyncWrite + Send>>>>,
    terminator: AsyncMutex<Option<Box<dyn ProcessTerminator>>>,
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    pending_cmds: PendingCmdMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    native_queue: Vec<QueuedMessage>,
    config: SessionConfig,
}

impl PiSession {
    async fn call_cmd(&self, cmd_type: &str, mut body: Value) -> AdapterResult<Value> {
        let req_id = make_id("pi_cmd");
        let (tx, rx) = oneshot::channel();
        self.pending_cmds.lock().unwrap().insert(req_id.clone(), tx);

        if let Some(obj) = body.as_object_mut() {
            obj.insert("id".to_string(), Value::String(req_id.clone()));
            obj.insert("type".to_string(), Value::String(cmd_type.to_string()));
        }

        {
            let mut guard = self.stdin.lock().await;
            if let Err(e) = write_ndjson_line(&mut *guard, &body).await {
                self.pending_cmds.lock().unwrap().remove(&req_id);
                return Err(e);
            }
        }

        let res = tokio::time::timeout(RPC_REQUEST_TIMEOUT, rx)
            .await
            .map_err(|_| {
                self.pending_cmds.lock().unwrap().remove(&req_id);
                AdapterError::Protocol(format!("pi command '{cmd_type}' timed out"))
            })?
            .map_err(|_| AdapterError::Protocol(format!("pi channel closed on '{cmd_type}'")))?;

        match res {
            Ok(data) => Ok(data),
            Err(err_msg) => Err(classify_harness_error(&err_msg)),
        }
    }
}

#[async_trait]
impl LiveSession for PiSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        let mut images = Vec::new();
        for (blob, path) in &input.attachment_paths {
            if blob.mime.starts_with("image/")
                && let Ok(bytes) = std::fs::read(path)
            {
                let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                images.push(json!({
                    "type": "image",
                    "data": b64,
                    "mimeType": blob.mime,
                }));
            }
        }

        match mode {
            SendMode::NativeQueue => {
                let mut payload = json!({ "message": input.text });
                if !images.is_empty() {
                    payload["images"] = Value::Array(images);
                }
                let _ = self.call_cmd("follow_up", payload).await?;
                let qid = make_id("q");
                self.native_queue.push(QueuedMessage {
                    id: qid.clone(),
                    text: input.text,
                    ts: now_ms(),
                });
                Ok(TurnRef { turn_id: qid })
            }
            SendMode::Steer => {
                let mut payload = json!({ "message": input.text });
                if !images.is_empty() {
                    payload["images"] = Value::Array(images);
                }
                let _ = self.call_cmd("steer", payload).await?;
                let turn_id = self
                    .current_turn
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| make_id("turn"));
                Ok(TurnRef { turn_id })
            }
            SendMode::New => {
                let turn_id = make_id("turn");
                *self.current_turn.lock().unwrap() = Some(turn_id.clone());
                let ts = now_ms();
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

                let mut payload = json!({ "message": input.text });
                if !images.is_empty() {
                    payload["images"] = Value::Array(images);
                }
                self.call_cmd("prompt", payload).await?;
                Ok(TurnRef { turn_id })
            }
        }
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
        let _ = self.call_cmd("abort", json!({})).await;
        Ok(())
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let pending = self
            .pending_approvals
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let confirmed = d.decision != ApprovalOption::Deny;
        let frame = json!({
            "type": "extension_ui_response",
            "id": pending.request_id,
            "confirmed": confirmed,
        });
        {
            let mut guard = self.stdin.lock().await;
            write_ndjson_line(&mut *guard, &frame).await?;
        }

        let state = if confirmed {
            ApprovalState::Allowed
        } else {
            ApprovalState::Denied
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

        let val = a
            .answers
            .values()
            .next()
            .map(|ans| {
                if let Some(ref other) = ans.other
                    && !other.is_empty()
                {
                    other.clone()
                } else {
                    ans.options.join(", ")
                }
            })
            .unwrap_or_default();

        let frame = json!({
            "type": "extension_ui_response",
            "id": pending.request_id,
            "value": val,
        });
        {
            let mut guard = self.stdin.lock().await;
            write_ndjson_line(&mut *guard, &frame).await?;
        }

        let _ = self.sink.send(AdapterEvent::QuestionResolved {
            item_id: pending.item_id,
            question_id: id.to_string(),
            state: QuestionState::Answered,
            by: Some("Hub".to_string()),
        });
        Ok(())
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if let Some(model) = patch.model {
            let (provider, model_id) = match model.split_once('/') {
                Some((p, m)) => (p.to_string(), m.to_string()),
                None => ("default".to_string(), model.clone()),
            };
            let _ = self
                .call_cmd(
                    "set_model",
                    json!({ "provider": provider, "modelId": model_id }),
                )
                .await;
            self.config.model = Some(model);
        }
        if let Some(effort) = patch.effort {
            let _ = self
                .call_cmd("set_thinking_level", json!({ "level": effort }))
                .await;
            self.config.effort = Some(effort);
        }
        let _ = self.sink.send(AdapterEvent::ConfigChanged {
            config: self.config.clone(),
        });
        Ok(AppliedConfig {
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        let _ = self.call_cmd("compact", json!({})).await?;
        let _ = self.sink.send(AdapterEvent::Notice {
            turn_id: self
                .current_turn
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| "turn_0".to_string()),
            level: NoticeLevel::Info,
            code: NoticeCode::Compacted,
            data: None,
        });
        Ok(())
    }

    async fn rename(&mut self, title: &str) -> AdapterResult<()> {
        let _ = self
            .call_cmd("set_session_name", json!({ "name": title }))
            .await?;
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

    async fn fork(&mut self, at: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
        let entry_id = at.map(|a| a.item_id).unwrap_or_default();
        let data = self
            .call_cmd("fork", json!({ "entryId": entry_id }))
            .await?;
        let new_id = data
            .get("sessionId")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| make_id("pi_fork"));
        let now = now_ms();
        Ok(NativeSessionMeta {
            native_id: new_id,
            cwd: self.cwd.clone(),
            title: None,
            created_at: now,
            updated_at: now,
            turn_count: self.turn_index.load(Ordering::SeqCst) as u32,
            config: self.config.clone(),
            archived: false,
        })
    }

    async fn rewind_conversation(&mut self, before_turn: &TurnRef) -> AdapterResult<RewindOutcome> {
        let data = self
            .call_cmd("fork", json!({ "entryId": before_turn.turn_id }))
            .await?;
        let new_id = data
            .get("sessionId")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| make_id("pi_rewind"));
        Ok(RewindOutcome::Forked {
            new_native_id: new_id,
        })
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
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        if let Some(mut term) = self.terminator.lock().await.take() {
            term.terminate().await;
        }
        Ok(())
    }
}

struct PiReaderCtx {
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    pending_cmds: PendingCmdMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    stderr_buf: Arc<Mutex<String>>,
}

struct PiStreamText {
    item_id: String,
    is_thinking: bool,
    seq: u64,
    text: String,
    off: usize,
}

async fn run_pi_reader(stdout: Pin<Box<dyn tokio::io::AsyncRead + Send>>, ctx: PiReaderCtx) {
    let mut reader = LineReader::new(stdout);
    let mut active_text: Option<PiStreamText> = None;
    let mut active_thinking: Option<PiStreamText> = None;
    let mut active_tools: HashMap<String, Item> = HashMap::new();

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
            "response" => {
                if let Some(id) = msg.get("id").and_then(Value::as_str)
                    && let Some(tx) = ctx.pending_cmds.lock().unwrap().remove(id)
                {
                    let ok = msg.get("success").and_then(Value::as_bool).unwrap_or(false);
                    if ok {
                        let data = msg.get("data").cloned().unwrap_or(Value::Null);
                        if msg.get("command").and_then(Value::as_str) == Some("get_commands")
                            && let Some(cmds) = data.get("commands").and_then(Value::as_array)
                        {
                            let env_cmds = cmds
                                .iter()
                                .filter_map(|c| {
                                    Some(EnvCommand {
                                        name: c.get("name")?.as_str()?.to_string(),
                                        desc: c
                                            .get("description")
                                            .and_then(Value::as_str)
                                            .map(ToString::to_string),
                                        source: match c.get("source").and_then(Value::as_str) {
                                            Some("skill") => EnvCommandSource::Skill,
                                            Some("prompt") => EnvCommandSource::Prompt,
                                            Some("extension") => EnvCommandSource::Extension,
                                            _ => EnvCommandSource::Builtin,
                                        },
                                    })
                                })
                                .collect();
                            let _ = ctx.sink.send(AdapterEvent::EnvChanged {
                                env: EnvState {
                                    commands: env_cmds,
                                    ..EnvState::default()
                                },
                            });
                        }
                        let _ = tx.send(Ok(data));
                    } else {
                        let err = msg
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("pi command failed")
                            .to_string();
                        let _ = tx.send(Err(err));
                    }
                }
            }
            "agent_start" => {
                let idx = ctx.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
                let tid = ctx.current_turn.lock().unwrap().clone().unwrap_or_else(|| {
                    let t = make_id("turn");
                    *ctx.current_turn.lock().unwrap() = Some(t.clone());
                    t
                });
                let _ = ctx.sink.send(AdapterEvent::TurnStarted {
                    turn_id: tid,
                    index: idx,
                    started_at: now_ms(),
                });
            }
            "message_update" => {
                if let Some(ev) = msg.get("assistantMessageEvent") {
                    let ety = ev.get("type").and_then(Value::as_str).unwrap_or("");
                    match ety {
                        "text_start" | "text_delta" => {
                            let delta = ev.get("delta").and_then(Value::as_str).unwrap_or("");
                            let st = active_text.get_or_insert_with(|| {
                                let item_id = make_id("it");
                                let seq = ctx.seq.fetch_add(1, Ordering::SeqCst) + 1;
                                let _ = ctx.sink.send(AdapterEvent::ItemStarted {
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
                                PiStreamText {
                                    item_id,
                                    is_thinking: false,
                                    seq,
                                    text: String::new(),
                                    off: 0,
                                }
                            });
                            if !delta.is_empty() {
                                let off = st.off;
                                st.off += delta.chars().count();
                                st.text.push_str(delta);
                                let _ = ctx.sink.send(AdapterEvent::ItemDelta {
                                    id: st.item_id.clone(),
                                    off,
                                    text: delta.to_string(),
                                });
                            }
                        }
                        "text_end" => {
                            if let Some(st) = active_text.take() {
                                let final_text = ev
                                    .get("content")
                                    .and_then(Value::as_str)
                                    .map(ToString::to_string)
                                    .unwrap_or(st.text);
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                                    item: Item {
                                        id: st.item_id,
                                        turn: turn_id,
                                        seq: st.seq,
                                        ts: now_ms(),
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload: ItemPayload::Assistant { text: final_text },
                                    },
                                });
                            }
                        }
                        "thinking_start" | "thinking_delta" => {
                            let delta = ev.get("delta").and_then(Value::as_str).unwrap_or("");
                            let st = active_thinking.get_or_insert_with(|| {
                                let item_id = make_id("it");
                                let seq = ctx.seq.fetch_add(1, Ordering::SeqCst) + 1;
                                let _ = ctx.sink.send(AdapterEvent::ItemStarted {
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
                                PiStreamText {
                                    item_id,
                                    is_thinking: true,
                                    seq,
                                    text: String::new(),
                                    off: 0,
                                }
                            });
                            if !delta.is_empty() {
                                let off = st.off;
                                st.off += delta.chars().count();
                                st.text.push_str(delta);
                                let _ = ctx.sink.send(AdapterEvent::ItemDelta {
                                    id: st.item_id.clone(),
                                    off,
                                    text: delta.to_string(),
                                });
                            }
                        }
                        "thinking_end" => {
                            if let Some(st) = active_thinking.take() {
                                let final_text = ev
                                    .get("content")
                                    .and_then(Value::as_str)
                                    .map(ToString::to_string)
                                    .unwrap_or(st.text);
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                                    item: Item {
                                        id: st.item_id,
                                        turn: turn_id,
                                        seq: st.seq,
                                        ts: now_ms(),
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload: ItemPayload::Reasoning { text: final_text },
                                    },
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
            "message_end" => {
                if let Some(st) = active_thinking.take() {
                    let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                        item: Item {
                            id: st.item_id,
                            turn: turn_id.clone(),
                            seq: st.seq,
                            ts: now_ms(),
                            status: ItemStatus::Done,
                            agent: None,
                            payload: if st.is_thinking {
                                ItemPayload::Reasoning { text: st.text }
                            } else {
                                ItemPayload::Assistant { text: st.text }
                            },
                        },
                    });
                }
                if let Some(st) = active_text.take() {
                    let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                        item: Item {
                            id: st.item_id,
                            turn: turn_id.clone(),
                            seq: st.seq,
                            ts: now_ms(),
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Assistant { text: st.text },
                        },
                    });
                }
                if let Some(usage) = msg.get("message").and_then(|m| m.get("usage")) {
                    let total = usage
                        .get("totalTokens")
                        .and_then(Value::as_u64)
                        .unwrap_or_else(|| {
                            usage.get("input").and_then(Value::as_u64).unwrap_or(0)
                                + usage.get("output").and_then(Value::as_u64).unwrap_or(0)
                        });
                    let cost = usage
                        .get("cost")
                        .and_then(|c| c.get("total"))
                        .and_then(Value::as_f64);
                    let _ = ctx.sink.send(AdapterEvent::UsageUpdated {
                        usage: SessionUsage {
                            context_used: total,
                            context_window: 200_000,
                            cost_usd: cost,
                            tokens: Some(total),
                        },
                    });
                }
            }
            "tool_execution_start" => {
                let call_id = msg
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| make_id("tool"));
                let name = msg
                    .get("toolName")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string();
                let class = classify_tool(&name, None);
                let target = msg
                    .get("args")
                    .and_then(|a| {
                        a.get("path")
                            .or_else(|| a.get("command"))
                            .or_else(|| a.get("pattern"))
                            .and_then(Value::as_str)
                    })
                    .unwrap_or("")
                    .to_string();
                let item = Item {
                    id: call_id.clone(),
                    turn: turn_id.clone(),
                    seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                    ts: now_ms(),
                    status: ItemStatus::Running,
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
                active_tools.insert(call_id, item.clone());
                let _ = ctx.sink.send(AdapterEvent::ItemStarted { item });
            }
            "tool_execution_end" => {
                let call_id = msg.get("toolCallId").and_then(Value::as_str).unwrap_or("");
                if let Some(mut item) = active_tools.remove(call_id) {
                    let is_err = msg.get("isError").and_then(Value::as_bool).unwrap_or(false);
                    item.status = if is_err {
                        ItemStatus::Failed
                    } else {
                        ItemStatus::Done
                    };
                    let out_text = msg
                        .get("result")
                        .and_then(|r| r.get("content"))
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|p| p.get("text").and_then(Value::as_str))
                                .collect::<Vec<_>>()
                                .join("\n")
                        })
                        .or_else(|| msg.get("result").map(|v| v.to_string()))
                        .unwrap_or_default();
                    let (tool_name, tool_target) = match item.payload {
                        ItemPayload::Tool {
                            ref name,
                            ref target,
                            ref mut output,
                            ..
                        } => {
                            *output = Some(ToolOutput {
                                text: out_text,
                                truncated: false,
                                blob: None,
                            });
                            (name.clone(), target.clone())
                        }
                        _ => (String::new(), String::new()),
                    };
                    let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                    if matches!(tool_name.as_str(), "edit" | "write") && !tool_target.is_empty() {
                        let _ = ctx.sink.send(AdapterEvent::ItemCompleted {
                            item: Item {
                                id: format!("chg_{call_id}"),
                                turn: turn_id,
                                seq: ctx.seq.fetch_add(1, Ordering::SeqCst) + 1,
                                ts: now_ms(),
                                status: ItemStatus::Done,
                                agent: None,
                                payload: ItemPayload::Change {
                                    path: tool_target,
                                    op: if tool_name == "write" {
                                        ChangeOp::Create
                                    } else {
                                        ChangeOp::Modify
                                    },
                                    added: 1,
                                    removed: 0,
                                },
                            },
                        });
                    }
                }
            }
            "agent_end" => {
                let aborted = msg.get("aborted").and_then(Value::as_bool).unwrap_or(false);
                let _ = ctx.sink.send(AdapterEvent::TurnCompleted {
                    turn_id,
                    status: if aborted {
                        TurnStatus::Interrupted
                    } else {
                        TurnStatus::Completed
                    },
                    ended_at: now_ms(),
                });
            }
            "auto_compaction_end" => {
                let _ = ctx.sink.send(AdapterEvent::Notice {
                    turn_id,
                    level: NoticeLevel::Info,
                    code: NoticeCode::Compacted,
                    data: None,
                });
            }
            "extension_ui_request" => {
                let Some(req_id) = msg.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                let title = msg
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or("Pi Extension")
                    .to_string();
                let item_id = make_id("it");

                if method == "confirm" {
                    let approval_id = make_id("apr");
                    let body = msg
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    ctx.pending_approvals.lock().unwrap().insert(
                        approval_id.clone(),
                        PendingPiUi {
                            request_id: req_id.to_string(),
                            item_id: item_id.clone(),
                        },
                    );
                    let _ = ctx.sink.send(AdapterEvent::ApprovalRequested {
                        item_id,
                        turn_id,
                        approval_id,
                        akind: ApprovalKind::Permission,
                        title,
                        body,
                        preview: None,
                        options: vec![ApprovalOption::Deny, ApprovalOption::Allow],
                    });
                } else if matches!(method, "select" | "input" | "editor") {
                    let question_id = make_id("q");
                    let options = msg
                        .get("options")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|o| {
                                    let label = o
                                        .as_str()
                                        .or_else(|| o.get("label").and_then(Value::as_str))?;
                                    Some(QuestionOption {
                                        id: label.to_string(),
                                        label: label.to_string(),
                                        desc: None,
                                    })
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    ctx.pending_questions.lock().unwrap().insert(
                        question_id.clone(),
                        PendingPiUi {
                            request_id: req_id.to_string(),
                            item_id: item_id.clone(),
                        },
                    );
                    let _ = ctx.sink.send(AdapterEvent::QuestionAsked {
                        item_id,
                        turn_id,
                        question_id,
                        questions: vec![QuestionPrompt {
                            id: "value".to_string(),
                            text: title,
                            multi: false,
                            allow_other: method != "select",
                            options,
                        }],
                    });
                }
            }
            _ => {}
        }
    }

    let stderr_tail = ctx.stderr_buf.lock().unwrap().clone();
    let waiters: Vec<_> = ctx
        .pending_cmds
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

fn parse_pi_session_meta(path: &Path) -> Option<NativeSessionMeta> {
    let entries = read_jsonl_or_zstd(path).ok()?;
    let mut native_id = None;
    let mut cwd = None;
    let mut title = None;
    let mut turns = 0u32;

    for v in &entries {
        match v.get("type").and_then(Value::as_str) {
            Some("session") => {
                if let Some(id) = v.get("id").and_then(Value::as_str) {
                    native_id = Some(id.to_string());
                }
                if let Some(c) = v.get("cwd").and_then(Value::as_str) {
                    cwd = Some(PathBuf::from(c));
                }
            }
            Some("session_info") => {
                if let Some(name) = v.get("name").and_then(Value::as_str) {
                    title = Some(name.to_string());
                }
            }
            Some("message") => {
                if let Some(m) = v.get("message")
                    && m.get("role").and_then(Value::as_str) == Some("user")
                {
                    turns += 1;
                    if title.is_none() {
                        title = extract_pi_msg_text(m)
                            .filter(|s| !s.is_empty())
                            .map(|s| s.chars().take(60).collect());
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
            mode: "native".to_string(),
            norm: NormMode::Native,
            fast: None,
        },
        archived: false,
    })
}

/// Parses Pi's tree-structured JSONL by walking from the latest leaf back to root via `parentId`.
pub fn parse_pi_history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let entries = read_jsonl_or_zstd(path)?;
    let mut by_id: HashMap<String, &Value> = HashMap::new();
    let mut last_node_id: Option<String> = None;

    for v in &entries {
        if let Some(id) = v.get("id").and_then(Value::as_str)
            && v.get("type").and_then(Value::as_str) != Some("session")
        {
            by_id.insert(id.to_string(), v);
            last_node_id = Some(id.to_string());
        }
    }

    // Reconstruct active branch leaf -> root, then reverse
    let mut branch: Vec<&Value> = Vec::new();
    if let Some(mut cur) = last_node_id {
        let mut visited = HashSet::new();
        while visited.insert(cur.clone()) {
            if let Some(node) = by_id.get(&cur) {
                branch.push(node);
                if let Some(parent) = node.get("parentId").and_then(Value::as_str) {
                    cur = parent.to_string();
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        branch.reverse();
    } else {
        branch.extend(entries.iter());
    }

    let mut items = Vec::new();
    let mut seq = 0u64;
    let mut turn_idx = 0u32;

    for (idx, v) in branch.into_iter().enumerate() {
        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
        let node_id = v.get("id").and_then(Value::as_str).unwrap_or("");
        let ts = now_ms();

        match ty {
            "compaction" => {
                seq += 1;
                items.push(Item {
                    id: stable_id("pi", &format!("{native_id}:{node_id}:{idx}")),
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
            }
            "message" => {
                let Some(m) = v.get("message") else {
                    continue;
                };
                let role = m.get("role").and_then(Value::as_str).unwrap_or("");
                if role == "user" {
                    if let Some(text) = extract_pi_msg_text(m)
                        && !text.is_empty()
                    {
                        turn_idx += 1;
                        seq += 1;
                        items.push(Item {
                            id: stable_id("pi", &format!("{native_id}:{node_id}:{idx}")),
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
                } else if role == "assistant" {
                    if let Some(arr) = m.get("content").and_then(Value::as_array) {
                        for (bidx, block) in arr.iter().enumerate() {
                            let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                            match btype {
                                "text" => {
                                    let text =
                                        block.get("text").and_then(Value::as_str).unwrap_or("");
                                    if !text.is_empty() {
                                        seq += 1;
                                        items.push(Item {
                                            id: stable_id(
                                                "pi",
                                                &format!("{native_id}:{node_id}:{bidx}"),
                                            ),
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
                                            id: stable_id(
                                                "pi",
                                                &format!("{native_id}:{node_id}:{bidx}"),
                                            ),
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
                                "toolCall" => {
                                    let name = block
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or("tool")
                                        .to_string();
                                    let class = classify_tool(&name, None);
                                    seq += 1;
                                    items.push(Item {
                                        id: stable_id(
                                            "pi",
                                            &format!("{native_id}:{node_id}:{bidx}"),
                                        ),
                                        turn: format!("turn_{}", turn_idx.max(1)),
                                        seq,
                                        ts,
                                        status: ItemStatus::Done,
                                        agent: None,
                                        payload: ItemPayload::Tool {
                                            category: class.category,
                                            name,
                                            verb_key: class.verb_key.to_string(),
                                            target: String::new(),
                                            output: None,
                                            stats: None,
                                            images: None,
                                        },
                                    });
                                }
                                _ => {}
                            }
                        }
                    } else if let Some(text) = extract_pi_msg_text(m)
                        && !text.is_empty()
                    {
                        seq += 1;
                        items.push(Item {
                            id: stable_id("pi", &format!("{native_id}:{node_id}:{idx}")),
                            turn: format!("turn_{}", turn_idx.max(1)),
                            seq,
                            ts,
                            status: ItemStatus::Done,
                            agent: None,
                            payload: ItemPayload::Assistant { text },
                        });
                    }
                }
            }
            _ => {}
        }
    }

    Ok(items)
}

fn extract_pi_msg_text(msg: &Value) -> Option<String> {
    match msg.get("content") {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Array(arr)) => {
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
