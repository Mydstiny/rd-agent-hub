use crate::classify::classify_tool;
use crate::common::{
    InlineSupport, ProcessSpawner, ProcessTerminator, RPC_REQUEST_TIMEOUT, ReadyAttachment,
    RealProcessSpawner, RecentlyClosedTracker, SpawnRequest, VERSION_PROBE_TIMEOUT,
    classify_harness_error, edit_line_counts, encode_dash_cwd_dir, env_dir, exit_notice_data,
    exit_reason, file_mtime_ms, file_signature, file_signature_changed, global_downgrade_cache,
    is_file_recently_modified, locate_binary, make_id, now_ms, probe_binary_version,
    read_attachments, read_jsonl_or_zstd, read_jsonl_or_zstd_head, run_cli_oneshot, settle_stderr,
    stable_id, text_with_file_paths, turn_failure_data, write_ndjson_line,
};
use crate::history_cache::HistoryCache;
use crate::line_reader::LineReader;
use crate::transcript_state::{QUIET_TOOL_TIMEOUT, TranscriptStates, pi_turn};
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
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgQueueItem, BgState, Capabilities,
    ChangeOp, ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvState,
    HarnessErrorCode, HarnessId, HarnessState, ImageCap, Item, ItemPayload, ItemStatus, ModelInfo,
    NativeQueueCap, NormMode, NoticeCode, NoticeLevel, QuestionOption, QuestionPrompt,
    QuestionState, Quota, QuotaState, ReadCap, RewindCap, SessionConfig, SessionUsage,
    StreamingCap, ToolOutput, TurnStatus, UsageCap, UserVia,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWrite;
use tokio::process::Command;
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
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    sessions_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    model_providers: Arc<Mutex<HashMap<String, String>>>,
    model_context_windows: Arc<Mutex<HashMap<String, u64>>>,
    cached_env: Arc<Mutex<EnvState>>,
    session_files: Arc<TranscriptStates>,
    history: Arc<HistoryCache>,
}

impl PiAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self::with_shared_manual_paths(crate::shared_manual_path_single(HarnessId::Pi, manual_path))
    }

    pub fn with_shared_manual_paths(manual_paths: crate::SharedManualPaths) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            sessions_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            model_providers: Arc::new(Mutex::new(HashMap::new())),
            model_context_windows: Arc::new(Mutex::new(HashMap::new())),
            cached_env: Arc::new(Mutex::new(EnvState::default())),
            session_files: Arc::new(TranscriptStates::new(pi_turn)),
            history: Arc::new(HistoryCache::default()),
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
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            model_providers: Arc::new(Mutex::new(HashMap::new())),
            model_context_windows: Arc::new(Mutex::new(HashMap::new())),
            cached_env: Arc::new(Mutex::new(EnvState::default())),
            session_files: Arc::new(TranscriptStates::new(pi_turn)),
            history: Arc::new(HistoryCache::default()),
        }
    }

    fn sessions_root(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.sessions_dir_override {
            return Some(custom.clone());
        }
        let env = self.last_env.lock().unwrap().clone();
        env_dir(&env, "PI_CODING_AGENT_DIR")
            .or_else(|| dirs::home_dir().map(|h| h.join(".pi").join("agent")))
            .map(|d| d.join("sessions"))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Pi)
            .map(|p| p.to_string_lossy().into_owned());
        locate_binary("pi", manual.as_deref(), env)
    }

    /// Looks through the session files on a blocking thread: telling them apart means opening them.
    async fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        let root = self.sessions_root()?;
        let id = native_id.to_string();
        tokio::task::spawn_blocking(move || find_pi_session_file(&root, &id))
            .await
            .ok()
            .flatten()
    }
}

fn pi_session_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(root) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                collect_pi_jsonl(&entry.path(), &mut files);
            }
        }
    }
    files
}

fn find_pi_session_file(root: &Path, native_id: &str) -> Option<PathBuf> {
    pi_session_files(root).into_iter().find(|p| {
        parse_pi_session_meta(p).is_some_and(|m| m.native_id == native_id)
            || p.file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|stem| stem == native_id || stem.ends_with(&format!("_{native_id}")))
    })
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

#[derive(Debug, PartialEq)]
pub(crate) enum PiCliModelsResult {
    NotLoggedIn,
    Models {
        models: Vec<ModelInfo>,
        providers: HashMap<String, String>,
        context_windows: HashMap<String, u64>,
    },
    Unknown,
}

fn parse_pi_token_size(raw: &str) -> Option<u64> {
    let s = raw.trim().to_ascii_uppercase();
    if let Some(num) = s.strip_suffix('M') {
        let f: f64 = num.parse().ok()?;
        return Some((f * 1_000_000.0).round() as u64);
    }
    if let Some(num) = s.strip_suffix('K') {
        let f: f64 = num.parse().ok()?;
        return Some((f * 1_000.0).round() as u64);
    }
    s.replace(',', "").parse::<u64>().ok()
}

pub(crate) fn parse_pi_list_models_output(output: &str) -> PiCliModelsResult {
    let lower = output.to_ascii_lowercase();
    if lower.contains("no models available") || lower.contains("use /login") {
        return PiCliModelsResult::NotLoggedIn;
    }

    let mut models = Vec::new();
    let mut providers = HashMap::new();
    let mut context_windows = HashMap::new();

    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.starts_with('─') {
            continue;
        }
        let cols: Vec<&str> = trimmed.split_whitespace().collect();
        if cols.len() < 2 {
            continue;
        }
        if cols[0].eq_ignore_ascii_case("provider") && cols[1].eq_ignore_ascii_case("model") {
            continue;
        }
        let provider = cols[0];
        let model_id = cols[1];
        if provider.contains(':') || model_id.starts_with('[') {
            continue;
        }
        let full_id = if model_id.contains('/') {
            model_id.to_string()
        } else {
            providers.insert(model_id.to_string(), provider.to_string());
            format!("{provider}/{model_id}")
        };
        let ctx_win = cols.get(2).and_then(|c| parse_pi_token_size(c));
        if let Some(cw) = ctx_win
            && cw > 0
        {
            context_windows.insert(full_id.clone(), cw);
            context_windows.insert(model_id.to_string(), cw);
        }
        let thinking = cols
            .get(4)
            .is_some_and(|c| c.eq_ignore_ascii_case("yes") || c.eq_ignore_ascii_case("true"));
        let images = cols
            .get(5)
            .map(|c| c.eq_ignore_ascii_case("yes") || c.eq_ignore_ascii_case("true"));
        models.push(ModelInfo {
            id: full_id.clone(),
            label: format!("{model_id} ({provider})"),
            efforts: if thinking {
                vec![
                    "off".into(),
                    "minimal".into(),
                    "low".into(),
                    "medium".into(),
                    "high".into(),
                    "xhigh".into(),
                ]
            } else {
                Vec::new()
            },
            default_effort: if thinking {
                Some("medium".into())
            } else {
                None
            },
            fast: None,
            images,
        });
    }

    if models.is_empty() {
        PiCliModelsResult::Unknown
    } else {
        PiCliModelsResult::Models {
            models,
            providers,
            context_windows,
        }
    }
}

async fn run_pi_list_models(exe: &Path, env: &LoginEnv) -> PiCliModelsResult {
    let mut cmd = Command::new(exe);
    cmd.arg("--list-models")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    let Ok(Ok(out)) = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output()).await else {
        return PiCliModelsResult::Unknown;
    };
    let mut combined = String::from_utf8_lossy(&out.stdout).into_owned();
    if !out.stderr.is_empty() {
        combined.push('\n');
        combined.push_str(&String::from_utf8_lossy(&out.stderr));
    }
    parse_pi_list_models_output(&combined)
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
        let mut caps = pi_capabilities();
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Pi, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Pi, v, &mut caps);
        }

        let (state, error) = match run_pi_list_models(&exe, env).await {
            PiCliModelsResult::NotLoggedIn => (
                HarnessState::Error,
                Some(HarnessErrorCode::HarnessNotLoggedIn),
            ),
            PiCliModelsResult::Models {
                models,
                providers,
                context_windows,
            } => {
                *self.cached_models.lock().unwrap() = models;
                self.model_providers.lock().unwrap().extend(providers);
                self.model_context_windows
                    .lock()
                    .unwrap()
                    .extend(context_windows);
                (HarnessState::Ready, None)
            }
            PiCliModelsResult::Unknown => (HarnessState::Ready, None),
        };

        ProbeResult {
            id: HarnessId::Pi,
            installed: true,
            executable: Some(exe),
            version,
            untested: false,
            state,
            error,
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
            let mut files = Vec::new();
            if let Some(cwd) = want_cwd.as_deref() {
                let encoded = encode_dash_cwd_dir(cwd);
                collect_pi_jsonl(&root.join(encoded), &mut files);
            } else if let Ok(entries) = std::fs::read_dir(&root) {
                for entry in entries.flatten() {
                    if entry.path().is_dir() {
                        collect_pi_jsonl(&entry.path(), &mut files);
                    }
                }
            }
            let mut dated: Vec<(i64, PathBuf)> =
                files.into_iter().map(|p| (file_mtime_ms(&p), p)).collect();
            dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));

            let max_scan = limit.saturating_mul(2).clamp(200, 3000);
            let mut metas = Vec::new();
            for (_, path) in dated.into_iter().take(max_scan) {
                if let Some(meta) = parse_pi_session_meta(&path) {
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
        let root = self.sessions_root();
        let id = native_id.to_string();
        let parse_id = id.clone();
        self.history
            .read(
                native_id,
                page,
                move || {
                    let path = find_pi_session_file(&root?, &id)?;
                    let key = vec![(path.clone(), file_signature(&path)?)];
                    Some((path, key))
                },
                move |path| parse_pi_history_items(path, &parse_id),
            )
            .await
    }

    async fn read_config(&self, native_id: &str) -> Option<SessionConfig> {
        let path = self.find_session_file(native_id).await?;
        tokio::task::spawn_blocking(move || pi_session_tail_config(&path))
            .await
            .ok()
            .flatten()
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        let existing_file = match spec.native_id {
            Some(ref sid) => self.find_session_file(sid).await,
            None => None,
        };
        if let Some(ref sid) = spec.native_id
            && !spec.fork
            && let Some(ref path) = existing_file
            && !self.active_sessions.lock().unwrap().contains(sid)
            && self
                .session_files
                .busy_elsewhere(sid, path, &self.recently_closed)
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
        let native_queue = Arc::new(Mutex::new(Vec::<QueuedMessage>::new()));
        let entry_ids = Arc::new(Mutex::new(HashMap::<String, String>::new()));
        let known_entry_ids = Arc::new(Mutex::new(HashSet::<String>::new()));
        let latest_user_entry_id = Arc::new(Mutex::new(None::<String>));
        let current_provider = Arc::new(Mutex::new(None::<String>));

        // Seed real entryId map if resuming an existing on-disk session
        if let (Some(existing_id), Some(path)) = (spec.native_id.clone(), existing_file) {
            let (ids, known, latest) = (
                Arc::clone(&entry_ids),
                Arc::clone(&known_entry_ids),
                Arc::clone(&latest_user_entry_id),
            );
            let _ = tokio::task::spawn_blocking(move || {
                seed_pi_entry_ids_from_file(&path, &existing_id, &ids, &known, &latest);
            })
            .await;
        }

        let stderr_buf = Arc::new(Mutex::new(String::new()));
        if let Some(stderr) = io.stderr {
            let buf = Arc::clone(&stderr_buf);
            tokio::spawn(async move {
                let mut lr = LineReader::new(stderr);
                while let Ok(Some(line)) = lr.next_line_lossy().await {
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

        let current_model_id: Arc<Mutex<Option<String>>> =
            Arc::new(Mutex::new(spec.config.model.clone()));
        let last_user_item_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let turn_open = Arc::new(AtomicBool::new(false));
        let unshown_prompt = Arc::new(Mutex::new(None::<Item>));
        let closing = Arc::new(AtomicBool::new(false));
        let exited = Arc::new(AtomicBool::new(false));
        let live_id = Arc::new(Mutex::new(session_id.clone()));
        let reader_ctx = PiReaderCtx {
            sink: sink.clone(),
            seq: Arc::clone(&seq),
            turn_index: Arc::clone(&turn_index),
            current_turn: Arc::clone(&current_turn),
            last_user_item_id: Arc::clone(&last_user_item_id),
            pending_cmds: Arc::clone(&pending_cmds),
            pending_approvals: Arc::clone(&pending_approvals),
            pending_questions: Arc::clone(&pending_questions),
            native_queue: Arc::clone(&native_queue),
            entry_ids: Arc::clone(&entry_ids),
            known_entry_ids: Arc::clone(&known_entry_ids),
            latest_user_entry_id: Arc::clone(&latest_user_entry_id),
            cached_models: Arc::clone(&self.cached_models),
            model_providers: Arc::clone(&self.model_providers),
            model_context_windows: Arc::clone(&self.model_context_windows),
            current_model_id: Arc::clone(&current_model_id),
            cached_env: Arc::clone(&self.cached_env),
            stderr_buf,
            turn_open: Arc::clone(&turn_open),
            unshown_prompt: Arc::clone(&unshown_prompt),
            closing: Arc::clone(&closing),
            exited: Arc::clone(&exited),
            live_id: Arc::clone(&live_id),
            active_sessions: Arc::clone(&self.active_sessions),
            recently_closed: Arc::clone(&self.recently_closed),
        };
        tokio::spawn(run_pi_reader(io.stdout, reader_ctx));

        let mut session = PiSession {
            native_id: session_id,
            cwd: spec.cwd,
            sessions_root: self.sessions_root(),
            stdin,
            terminator: AsyncMutex::new(Some(io.terminator)),
            sink,
            seq,
            turn_index,
            current_turn,
            last_user_item_id,
            pending_cmds,
            pending_approvals,
            pending_questions,
            active_sessions: Arc::clone(&self.active_sessions),
            recently_closed: Arc::clone(&self.recently_closed),
            native_queue,
            entry_ids,
            known_entry_ids,
            latest_user_entry_id,
            model_providers: Arc::clone(&self.model_providers),
            current_provider,
            current_model_id,
            turn_open,
            unshown_prompt,
            closing,
            exited,
            live_id,
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: "native".to_string(),
                norm: NormMode::Native,
                fast: None,
            },
        };

        let state = session.call_cmd("get_state", json!({})).await;
        if session.exited.load(Ordering::SeqCst) {
            // It did not start (bad settings, no provider): say so now.
            return Err(state.err().unwrap_or_else(|| {
                AdapterError::Protocol("the pi process ended while opening".to_string())
            }));
        }
        if let Ok(state) = state {
            if let Some(id) = state.get("sessionId").and_then(Value::as_str) {
                session
                    .active_sessions
                    .lock()
                    .unwrap()
                    .remove(&session.native_id);
                session.native_id = id.to_string();
                *session.live_id.lock().unwrap() = id.to_string();
                session
                    .active_sessions
                    .lock()
                    .unwrap()
                    .insert(id.to_string());
            }
            if let Some(m_obj) = state.get("model") {
                if let Some(p) = m_obj.get("provider").and_then(Value::as_str)
                    && !p.is_empty()
                {
                    *session.current_provider.lock().unwrap() = Some(p.to_string());
                }
                if let Some(m) = m_obj
                    .get("id")
                    .or(Some(m_obj))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("unknown"))
                {
                    if let Some((prov, bare)) = m.split_once('/') {
                        *session.current_provider.lock().unwrap() = Some(prov.to_string());
                        session
                            .model_providers
                            .lock()
                            .unwrap()
                            .insert(bare.to_string(), prov.to_string());
                    } else if let Some(prov) = m_obj.get("provider").and_then(Value::as_str) {
                        session
                            .model_providers
                            .lock()
                            .unwrap()
                            .insert(m.to_string(), prov.to_string());
                    }
                    session.config.model = Some(m.to_string());
                    *session.current_model_id.lock().unwrap() = Some(m.to_string());
                }
            }
            if let Some(t) = state.get("thinkingLevel").and_then(Value::as_str) {
                session.config.effort = Some(t.to_string());
            }
            if let Some(eid) = state.get("leafEntryId").and_then(Value::as_str) {
                session
                    .known_entry_ids
                    .lock()
                    .unwrap()
                    .insert(eid.to_string());
            }
        }

        // Fire-and-forget discovery of available models and commands (`P1-14`):
        // responses are handled asynchronously in `run_pi_reader` without blocking `open()`.
        session
            .send_async_cmd("get_available_models", json!({}))
            .await;
        session.send_async_cmd("get_commands", json!({})).await;

        Ok(Box::new(session))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let root = self.sessions_root();
        let recently_closed = Arc::clone(&self.recently_closed);
        let session_files = Arc::clone(&self.session_files);
        let out = tokio::task::spawn_blocking(move || {
            let paths = root.map(|r| pi_session_files(&r)).unwrap_or_default();
            let mut out = Vec::new();
            for path in paths {
                if !is_file_recently_modified(&path, QUIET_TOOL_TIMEOUT) {
                    continue;
                }
                if let Some(meta) = parse_pi_session_meta(&path)
                    && !active_set.contains(&meta.native_id)
                    && session_files.busy_elsewhere(&meta.native_id, &path, &recently_closed)
                {
                    out.push(ExternalActivity {
                        native_id: meta.native_id,
                        pid: None,
                        busy: true,
                    });
                }
            }
            out
        })
        .await
        .unwrap_or_default();
        Ok(out)
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .find_session_file(native_id)
            .await
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let owned_id = native_id.to_string();
        // Push by content version, not first sight of an id: a later tool result under the same id
        // must reach the timeline (B14).
        let (mut seen, mut sig) = (WatchEmitter::new(), None);
        Ok(spawn_watch(path.clone(), sink, move || {
            if !file_signature_changed(&path, &mut sig) {
                return Vec::new();
            }
            parse_pi_history_items(&path, &owned_id)
                .unwrap_or_default()
                .into_iter()
                .filter_map(|item| seen.event_for(item))
                .collect()
        }))
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let cached = self.cached_models.lock().unwrap().clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        if self.fake_exe.is_none() {
            let env = self.last_env.lock().unwrap().clone();
            if let Some(exe) = self.resolve_exe(&env) {
                match run_pi_list_models(&exe, &env).await {
                    PiCliModelsResult::NotLoggedIn => return Err(AdapterError::NotLoggedIn),
                    PiCliModelsResult::Models {
                        models,
                        providers,
                        context_windows,
                    } => {
                        *self.cached_models.lock().unwrap() = models.clone();
                        self.model_providers.lock().unwrap().extend(providers);
                        self.model_context_windows
                            .lock()
                            .unwrap()
                            .extend(context_windows);
                        return Ok(models);
                    }
                    PiCliModelsResult::Unknown => {}
                }
            }
        }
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
                reason: Some("api_billed".to_string()),
            },
        })
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot {
            env: self.cached_env.lock().unwrap().clone(),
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
            "--no-session".to_string(),
            "--mode".to_string(),
            "json".to_string(),
            "--tools".to_string(),
            "read,grep,find,ls".to_string(),
            "--".to_string(),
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
                if v.get("type").and_then(Value::as_str) == Some("message_end")
                    && let Some(m) = v.get("message")
                    && m.get("role").and_then(Value::as_str) == Some("assistant")
                    && let Some(text) = extract_pi_msg_text(m)
                    && !text.trim().is_empty()
                {
                    last_assistant = Some(text.trim().to_string());
                } else if v.get("type").and_then(Value::as_str) == Some("agent_end")
                    && let Some(msgs) = v.get("messages").and_then(Value::as_array)
                {
                    for m in msgs.iter().rev() {
                        if m.get("role").and_then(Value::as_str) == Some("assistant")
                            && let Some(text) = extract_pi_msg_text(m)
                            && !text.trim().is_empty()
                        {
                            last_assistant = Some(text.trim().to_string());
                            break;
                        }
                    }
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
                AdapterError::Protocol("pi oneshot produced no assistant message".into())
            })
    }
}

struct PiSession {
    native_id: String,
    cwd: PathBuf,
    sessions_root: Option<PathBuf>,
    stdin: Arc<AsyncMutex<Pin<Box<dyn AsyncWrite + Send>>>>,
    terminator: AsyncMutex<Option<Box<dyn ProcessTerminator>>>,
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    last_user_item_id: Arc<Mutex<Option<String>>>,
    pending_cmds: PendingCmdMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    native_queue: Arc<Mutex<Vec<QueuedMessage>>>,
    entry_ids: Arc<Mutex<HashMap<String, String>>>,
    known_entry_ids: Arc<Mutex<HashSet<String>>>,
    latest_user_entry_id: Arc<Mutex<Option<String>>>,
    model_providers: Arc<Mutex<HashMap<String, String>>>,
    current_provider: Arc<Mutex<Option<String>>>,
    current_model_id: Arc<Mutex<Option<String>>>,
    turn_open: Arc<AtomicBool>,
    unshown_prompt: Arc<Mutex<Option<Item>>>,
    /// Set by `close()`: the end of the process is then wanted.
    closing: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
    live_id: Arc<Mutex<String>>,
    config: SessionConfig,
}

impl PiSession {
    async fn send_async_cmd(&self, cmd_type: &str, mut body: Value) {
        let req_id = make_id("pi_bg");
        if let Some(obj) = body.as_object_mut() {
            obj.insert("id".to_string(), Value::String(req_id));
            obj.insert("type".to_string(), Value::String(cmd_type.to_string()));
        }
        let mut guard = self.stdin.lock().await;
        let _ = write_ndjson_line(&mut *guard, &body).await;
    }

    fn refresh_entry_ids_from_disk(&self) {
        let Some(ref root) = self.sessions_root else {
            return;
        };
        let mut files = Vec::new();
        collect_pi_jsonl(&root.join(encode_dash_cwd_dir(&self.cwd)), &mut files);
        if files.is_empty()
            && let Ok(entries) = std::fs::read_dir(root)
        {
            for e in entries.flatten() {
                if e.path().is_dir() {
                    collect_pi_jsonl(&e.path(), &mut files);
                }
            }
        }
        if let Some(path) = files.into_iter().find(|p| {
            parse_pi_session_meta(p).is_some_and(|m| m.native_id == self.native_id)
                || p.file_stem().and_then(|s| s.to_str()).is_some_and(|stem| {
                    stem == self.native_id || stem.ends_with(&format!("_{}", self.native_id))
                })
        }) {
            seed_pi_entry_ids_from_file(
                &path,
                &self.native_id,
                &self.entry_ids,
                &self.known_entry_ids,
                &self.latest_user_entry_id,
            );
        }
    }

    fn resolve_real_entry_id(&self, key: Option<&str>) -> AdapterResult<String> {
        let lookup = |k: Option<&str>| -> Option<String> {
            match k {
                Some(ref_id) => {
                    if let Some(mapped) = self.entry_ids.lock().unwrap().get(ref_id) {
                        return Some(mapped.clone());
                    }
                    if self.known_entry_ids.lock().unwrap().contains(ref_id) {
                        return Some(ref_id.to_string());
                    }
                    None
                }
                None => self.latest_user_entry_id.lock().unwrap().clone(),
            }
        };
        if let Some(found) = lookup(key) {
            return Ok(found);
        }
        self.refresh_entry_ids_from_disk();
        lookup(key).ok_or_else(|| {
            let desc = key.unwrap_or("latest user turn");
            AdapterError::NotFound(format!(
                "no real pi entryId recorded for '{desc}'; cannot fork without a valid entryId"
            ))
        })
    }

    async fn resolve_forked_session_id(&self, fork_data: &Value) -> AdapterResult<String> {
        if fork_data.get("cancelled").and_then(Value::as_bool) == Some(true) {
            return Err(AdapterError::Protocol(
                "pi fork was cancelled by extension".to_string(),
            ));
        }
        if let Some(id) = fork_data
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return Ok(id.to_string());
        }
        // Real pi 1.4.0 `fork` switches the process to the forked session and returns `{ text, cancelled }`.
        // Query `get_state` to obtain the real forked `sessionId` (NEVER fabricate a random UUID!).
        let state = self.call_cmd("get_state", json!({})).await?;
        state
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .ok_or_else(|| {
                AdapterError::Protocol("pi get_state after fork returned no sessionId".to_string())
            })
    }
    async fn call_cmd(&self, cmd_type: &str, mut body: Value) -> AdapterResult<Value> {
        let req_id = make_id("pi_cmd");
        let (tx, rx) = oneshot::channel();
        self.pending_cmds.lock().unwrap().insert(req_id.clone(), tx);
        // The reader fails the open commands once, when the process ends.
        if self.exited.load(Ordering::SeqCst) {
            self.pending_cmds.lock().unwrap().remove(&req_id);
            return Err(AdapterError::Protocol(
                "the pi process has ended".to_string(),
            ));
        }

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
        let attachments = read_attachments(&input, InlineSupport::IMAGES_ONLY).await?;
        let mut payload = json!({ "message": text_with_file_paths(&input.text, &attachments) });
        let images: Vec<Value> = attachments
            .iter()
            .filter_map(|a| match a {
                ReadyAttachment::Image { mime, base64, .. } => {
                    Some(json!({ "type": "image", "data": base64, "mimeType": mime }))
                }
                _ => None,
            })
            .collect();
        if !images.is_empty() {
            payload["images"] = Value::Array(images);
        }

        match mode {
            SendMode::NativeQueue => {
                let _ = self.call_cmd("follow_up", payload).await?;
                let qid = make_id("q");
                self.native_queue.lock().unwrap().push(QueuedMessage {
                    id: qid.clone(),
                    text: input.text,
                    ts: now_ms(),
                });
                Ok(TurnRef { turn_id: qid })
            }
            SendMode::Steer => {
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
                let user_item_id = make_id("it");
                *self.last_user_item_id.lock().unwrap() = Some(user_item_id.clone());
                let user_item = Item {
                    id: user_item_id,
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
                // Shown once pi has accepted the message; the reader does it as soon as the answer
                // arrives, so that it comes before the turn's first event.
                *self.unshown_prompt.lock().unwrap() = Some(user_item);
                self.turn_open.store(true, Ordering::SeqCst);
                let accepted = self.call_cmd("prompt", payload).await;
                match accepted {
                    Ok(_) => {
                        show_pi_prompt(&self.sink, &self.unshown_prompt);
                        Ok(TurnRef { turn_id })
                    }
                    Err(e) => {
                        if self.unshown_prompt.lock().unwrap().take().is_some() {
                            self.turn_open.store(false, Ordering::SeqCst);
                            *self.current_turn.lock().unwrap() = None;
                        }
                        Err(e)
                    }
                }
            }
        }
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(self.native_queue.lock().unwrap().clone())
    }

    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()> {
        // pi only supports clearing the entire queue (`clear_queue`, NativeQueueCap::ClearOnly, P1-14)
        if id != "*" {
            return Err(AdapterError::Unsupported(
                "pi only supports clearing the entire native queue".to_string(),
            ));
        }
        let _ = self.call_cmd("clear_queue", json!({})).await?;
        self.native_queue.lock().unwrap().clear();
        let _ = self.sink.send(AdapterEvent::BgChanged {
            bg: BgState::default(),
        });
        Ok(())
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        self.call_cmd("abort", json!({})).await.map(|_| ())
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
                Some((p, m)) if !p.is_empty() && !m.is_empty() => (p.to_string(), m.to_string()),
                _ => {
                    // Resolve provider from discovered model catalog or active session provider —
                    // NEVER send hardcoded invalid provider `"default"` (P3-04)!
                    let resolved = self
                        .model_providers
                        .lock()
                        .unwrap()
                        .get(&model)
                        .cloned()
                        .or_else(|| self.current_provider.lock().unwrap().clone());
                    match resolved {
                        Some(p) => (p, model.clone()),
                        None => {
                            return Err(AdapterError::Protocol(format!(
                                "pi set_model requires 'provider/modelId' format (unknown provider for '{model}')"
                            )));
                        }
                    }
                }
            };
            self.call_cmd(
                "set_model",
                json!({ "provider": provider, "modelId": model_id }),
            )
            .await?;
            *self.current_provider.lock().unwrap() = Some(provider.clone());
            let full = format!("{provider}/{model_id}");
            *self.current_model_id.lock().unwrap() = Some(full.clone());
            self.config.model = Some(full);
        }
        if let Some(effort) = patch.effort {
            self.call_cmd("set_thinking_level", json!({ "level": effort }))
                .await?;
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
        let entry_id = self.resolve_real_entry_id(at.as_ref().map(|a| a.item_id.as_str()))?;
        let data = self
            .call_cmd("fork", json!({ "entryId": entry_id }))
            .await?;
        let new_id = self.resolve_forked_session_id(&data).await?;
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
            app: Some(hub_proto::HarnessApp::Cli),
        })
    }

    async fn rewind_conversation(&mut self, before_turn: &TurnRef) -> AdapterResult<RewindOutcome> {
        let entry_id = self.resolve_real_entry_id(Some(&before_turn.turn_id))?;
        let data = self
            .call_cmd("fork", json!({ "entryId": entry_id }))
            .await?;
        let new_id = self.resolve_forked_session_id(&data).await?;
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
        self.closing.store(true, Ordering::SeqCst);
        self.recently_closed.record(&self.native_id);
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        if let Some(mut term) = self.terminator.lock().await.take() {
            term.terminate().await;
        }
        // pi may write to the session file while it leaves.
        self.recently_closed.record(&self.native_id);
        Ok(())
    }
}

struct PiReaderCtx {
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: Arc<AtomicU64>,
    current_turn: Arc<Mutex<Option<String>>>,
    last_user_item_id: Arc<Mutex<Option<String>>>,
    pending_cmds: PendingCmdMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingPiUi>>>,
    native_queue: Arc<Mutex<Vec<QueuedMessage>>>,
    entry_ids: Arc<Mutex<HashMap<String, String>>>,
    known_entry_ids: Arc<Mutex<HashSet<String>>>,
    latest_user_entry_id: Arc<Mutex<Option<String>>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    model_providers: Arc<Mutex<HashMap<String, String>>>,
    model_context_windows: Arc<Mutex<HashMap<String, u64>>>,
    current_model_id: Arc<Mutex<Option<String>>>,
    cached_env: Arc<Mutex<EnvState>>,
    stderr_buf: Arc<Mutex<String>>,
    turn_open: Arc<AtomicBool>,
    unshown_prompt: Arc<Mutex<Option<Item>>>,
    closing: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
    live_id: Arc<Mutex<String>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
}

fn show_pi_prompt(sink: &EventSink, unshown: &Mutex<Option<Item>>) {
    let mut unshown = unshown.lock().unwrap();
    if let Some(item) = unshown.take() {
        let _ = sink.send(AdapterEvent::ItemStarted { item: item.clone() });
        let _ = sink.send(AdapterEvent::ItemCompleted { item });
    }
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
    let mut edit_counts: HashMap<String, (u32, u32)> = HashMap::new();
    // How the last answer of the model ended: pi settles a failed turn like any other.
    let mut model_error: Option<String> = None;
    let mut model_aborted = false;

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
                let ok = msg.get("success").and_then(Value::as_bool).unwrap_or(false);
                let data = msg.get("data").cloned().unwrap_or(Value::Null);
                let cmd_name = msg.get("command").and_then(Value::as_str).unwrap_or("");
                if ok && cmd_name == "prompt" {
                    show_pi_prompt(&ctx.sink, &ctx.unshown_prompt);
                }
                if ok {
                    if cmd_name == "get_commands"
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
                        let env = EnvState {
                            commands: env_cmds,
                            ..EnvState::default()
                        };
                        *ctx.cached_env.lock().unwrap() = env.clone();
                        let _ = ctx.sink.send(AdapterEvent::EnvChanged { env });
                    } else if cmd_name == "get_available_models"
                        && let Some(models_arr) = data.get("models").and_then(Value::as_array)
                    {
                        let mut parsed = Vec::new();
                        let mut prov_map = ctx.model_providers.lock().unwrap();
                        for m in models_arr {
                            let Some(id) = m.get("id").and_then(Value::as_str) else {
                                continue;
                            };
                            let provider = m.get("provider").and_then(Value::as_str).unwrap_or("");
                            let full_id = if !provider.is_empty() && !id.contains('/') {
                                prov_map.insert(id.to_string(), provider.to_string());
                                format!("{provider}/{id}")
                            } else {
                                if let Some((p, bare)) = id.split_once('/') {
                                    prov_map.insert(bare.to_string(), p.to_string());
                                }
                                id.to_string()
                            };
                            let label = m
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or(&full_id)
                                .to_string();
                            let reasoning =
                                m.get("reasoning").and_then(Value::as_bool).unwrap_or(false);
                            if let Some(cw) = m
                                .get("contextWindow")
                                .or_else(|| m.get("context_window"))
                                .and_then(Value::as_u64)
                                .filter(|&w| w > 0)
                            {
                                let mut cw_map = ctx.model_context_windows.lock().unwrap();
                                cw_map.insert(full_id.clone(), cw);
                                cw_map.insert(id.to_string(), cw);
                            }
                            let images = m
                                .get("input")
                                .and_then(Value::as_array)
                                .map(|a| a.iter().any(|x| x.as_str() == Some("image")));
                            parsed.push(ModelInfo {
                                id: full_id,
                                label,
                                efforts: if reasoning {
                                    vec![
                                        "off".into(),
                                        "minimal".into(),
                                        "low".into(),
                                        "medium".into(),
                                        "high".into(),
                                        "xhigh".into(),
                                    ]
                                } else {
                                    Vec::new()
                                },
                                default_effort: if reasoning {
                                    Some("medium".into())
                                } else {
                                    None
                                },
                                fast: None,
                                images,
                            });
                        }
                        *ctx.cached_models.lock().unwrap() = parsed;
                    }
                }
                if let Some(id) = msg.get("id").and_then(Value::as_str)
                    && let Some(tx) = ctx.pending_cmds.lock().unwrap().remove(id)
                {
                    if ok {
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
            "entry_appended" => {
                if let Some(entry) = msg.get("entry")
                    && let Some(eid) = entry.get("id").and_then(Value::as_str)
                {
                    ctx.known_entry_ids.lock().unwrap().insert(eid.to_string());
                    let is_user = entry
                        .get("message")
                        .and_then(|m| m.get("role"))
                        .or_else(|| entry.get("role"))
                        .and_then(Value::as_str)
                        == Some("user");
                    if is_user {
                        *ctx.latest_user_entry_id.lock().unwrap() = Some(eid.to_string());
                        let mut map = ctx.entry_ids.lock().unwrap();
                        map.insert(turn_id.clone(), eid.to_string());
                        if let Some(uid) = ctx.last_user_item_id.lock().unwrap().clone() {
                            map.insert(uid, eid.to_string());
                        }
                    }
                }
            }
            "message_start" => {
                if let Some(eid) = msg
                    .get("entryId")
                    .or_else(|| msg.get("id"))
                    .or_else(|| msg.get("message").and_then(|m| m.get("entryId")))
                    .or_else(|| msg.get("message").and_then(|m| m.get("id")))
                    .and_then(Value::as_str)
                {
                    ctx.known_entry_ids.lock().unwrap().insert(eid.to_string());
                    let is_user = msg
                        .get("message")
                        .and_then(|m| m.get("role"))
                        .and_then(Value::as_str)
                        == Some("user");
                    if is_user {
                        *ctx.latest_user_entry_id.lock().unwrap() = Some(eid.to_string());
                        let mut map = ctx.entry_ids.lock().unwrap();
                        map.insert(turn_id.clone(), eid.to_string());
                        if let Some(uid) = ctx.last_user_item_id.lock().unwrap().clone() {
                            map.insert(uid, eid.to_string());
                        }
                    }
                }
            }
            "queue_update" => {
                let ts = now_ms();
                let mut queued = Vec::new();
                let mut bg_items = Vec::new();
                if let Some(arr) = msg.get("followUp").and_then(Value::as_array) {
                    for (idx, v) in arr.iter().enumerate() {
                        if let Some(text) = v.as_str() {
                            let id = format!("pi_fu_{idx}");
                            queued.push(QueuedMessage {
                                id: id.clone(),
                                text: text.to_string(),
                                ts,
                            });
                            bg_items.push(BgQueueItem {
                                id,
                                text: text.to_string(),
                                ts,
                            });
                        }
                    }
                }
                *ctx.native_queue.lock().unwrap() = queued;
                let _ = ctx.sink.send(AdapterEvent::BgChanged {
                    bg: BgState {
                        queue: bg_items,
                        ..BgState::default()
                    },
                });
            }
            "agent_start" => {
                show_pi_prompt(&ctx.sink, &ctx.unshown_prompt);
                model_error = None;
                model_aborted = false;
                let idx = ctx.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1;
                // Not opened by a prompt from here (a queued follow-up): a turn of its own.
                let continues = ctx.turn_open.swap(true, Ordering::SeqCst);
                let tid = {
                    let mut current = ctx.current_turn.lock().unwrap();
                    match current.clone().filter(|_| continues) {
                        Some(t) => t,
                        None => current.insert(make_id("turn")).clone(),
                    }
                };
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
                if msg.pointer("/message/role").and_then(Value::as_str) == Some("assistant") {
                    let str_of = |p: &str| msg.pointer(p).and_then(Value::as_str);
                    let stop = str_of("/message/stopReason");
                    model_aborted = stop == Some("aborted");
                    model_error = (stop == Some("error")).then(|| {
                        str_of("/message/errorMessage")
                            .unwrap_or("The model request failed and pi gave no reason.")
                            .to_string()
                    });
                }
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
                                + usage.get("cacheRead").and_then(Value::as_u64).unwrap_or(0)
                                + usage.get("cacheWrite").and_then(Value::as_u64).unwrap_or(0)
                                + usage.get("output").and_then(Value::as_u64).unwrap_or(0)
                        });
                    let cost = usage
                        .get("cost")
                        .and_then(|c| c.get("total"))
                        .and_then(Value::as_f64);
                    let active_model = msg
                        .get("message")
                        .and_then(|m| m.get("model"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .or_else(|| ctx.current_model_id.lock().unwrap().clone());
                    let context_window = usage
                        .get("contextWindow")
                        .and_then(Value::as_u64)
                        .filter(|&w| w > 0)
                        .or_else(|| {
                            active_model.as_deref().and_then(|mid| {
                                let cw_map = ctx.model_context_windows.lock().unwrap();
                                cw_map.get(mid).copied().or_else(|| {
                                    mid.split_once('/')
                                        .and_then(|(_, bare)| cw_map.get(bare).copied())
                                })
                            })
                        })
                        .unwrap_or(200_000);
                    let _ = ctx.sink.send(AdapterEvent::UsageUpdated {
                        usage: SessionUsage {
                            context_used: total,
                            context_window,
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
                if let Some(args) = msg.get("args") {
                    edit_counts.insert(call_id.clone(), edit_line_counts(args));
                }
                active_tools.insert(call_id, item.clone());
                let _ = ctx.sink.send(AdapterEvent::ItemStarted { item });
            }
            "tool_execution_end" => {
                let call_id = msg.get("toolCallId").and_then(Value::as_str).unwrap_or("");
                let (added, removed) = edit_counts.remove(call_id).unwrap_or((0, 0));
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
                    if !is_err
                        && matches!(tool_name.as_str(), "edit" | "write")
                        && !tool_target.is_empty()
                    {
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
                                    added,
                                    removed,
                                },
                            },
                        });
                    }
                }
            }
            "agent_end" => {
                // `agent_end` only marks a low-level run boundary; automatic retries, compaction,
                // or follow-up work may still follow. Wait for `agent_settled` to finish the turn (P1-14).
            }
            "agent_settled" => {
                let aborted = std::mem::take(&mut model_aborted)
                    || msg.get("aborted").and_then(Value::as_bool).unwrap_or(false);
                let error = model_error.take().filter(|_| !aborted);
                ctx.turn_open.store(false, Ordering::SeqCst);
                if let Some(ref text) = error {
                    let _ = ctx.sink.send(AdapterEvent::Notice {
                        turn_id: turn_id.clone(),
                        level: NoticeLevel::Error,
                        code: NoticeCode::HarnessError,
                        data: Some(turn_failure_data(text)),
                    });
                }
                let _ = ctx.sink.send(AdapterEvent::TurnCompleted {
                    turn_id,
                    status: if aborted {
                        TurnStatus::Interrupted
                    } else if error.is_some() {
                        TurnStatus::Failed
                    } else {
                        TurnStatus::Completed
                    },
                    ended_at: now_ms(),
                });
            }
            "compaction_end" => {
                let aborted = msg.get("aborted").and_then(Value::as_bool).unwrap_or(false);
                if !aborted {
                    let _ = ctx.sink.send(AdapterEvent::Notice {
                        turn_id,
                        level: NoticeLevel::Info,
                        code: NoticeCode::Compacted,
                        data: msg.get("result").cloned(),
                    });
                }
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

    // The channel does not close by itself: the session object holds a sender.
    settle_stderr(&ctx.stderr_buf).await;
    ctx.exited.store(true, Ordering::SeqCst);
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
    if ctx.closing.load(Ordering::SeqCst) {
        return;
    }
    let live_id = ctx.live_id.lock().unwrap().clone();
    ctx.recently_closed.record(&live_id);
    ctx.active_sessions.lock().unwrap().remove(&live_id);
    if !stderr_tail.trim().is_empty() || ctx.turn_open.load(Ordering::SeqCst) {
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
            data: Some(exit_notice_data(&stderr_tail)),
        });
    }
    let _ = ctx.sink.send(AdapterEvent::Exited {
        reason: exit_reason(&stderr_tail),
    });
}

fn pi_format_model_id(provider: Option<&str>, model: &str) -> Option<String> {
    let m = model.trim();
    if m.is_empty() || m.eq_ignore_ascii_case("unknown") {
        return None;
    }
    if m.contains('/') {
        return Some(m.to_string());
    }
    match provider.map(str::trim).filter(|p| !p.is_empty()) {
        Some(p) => Some(format!("{p}/{m}")),
        None => Some(m.to_string()),
    }
}

fn pi_extract_config_from_entry(
    v: &Value,
    model: &mut Option<String>,
    effort: &mut Option<String>,
) {
    match v.get("type").and_then(Value::as_str) {
        Some("model_change") => {
            if let Some(mid) = v.get("modelId").and_then(Value::as_str) {
                let prov = v.get("provider").and_then(Value::as_str);
                if let Some(full) = pi_format_model_id(prov, mid) {
                    *model = Some(full);
                }
            }
        }
        Some("thinking_level_change") => {
            if let Some(lvl) = v
                .get("thinkingLevel")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                *effort = Some(lvl.to_string());
            }
        }
        Some("message") => {
            if let Some(m) = v.get("message")
                && m.get("role").and_then(Value::as_str) == Some("assistant")
                && let Some(mid) = m.get("model").and_then(Value::as_str)
            {
                let prov = m.get("provider").and_then(Value::as_str);
                if let Some(full) = pi_format_model_id(prov, mid) {
                    *model = Some(full);
                }
            }
        }
        _ => {}
    }
}

fn pi_session_tail_config(path: &Path) -> Option<SessionConfig> {
    use std::io::{Read, Seek, SeekFrom};
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;

    if let Ok(mut f) = std::fs::File::open(path)
        && let Ok(meta) = f.metadata()
    {
        const TAIL: u64 = 256 * 1024;
        let len = meta.len();
        let start = len.saturating_sub(TAIL);
        if f.seek(SeekFrom::Start(start)).is_ok() {
            let mut buf = Vec::with_capacity((len - start) as usize);
            if f.read_to_end(&mut buf).is_ok() {
                let text = String::from_utf8_lossy(&buf);
                for line in text.lines().rev() {
                    if !line.contains("\"model_change\"")
                        && !line.contains("\"thinking_level_change\"")
                        && !line.contains("\"assistant\"")
                    {
                        continue;
                    }
                    let Ok(v) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    let mut m_tmp = None;
                    let mut e_tmp = None;
                    pi_extract_config_from_entry(&v, &mut m_tmp, &mut e_tmp);
                    if model.is_none() && m_tmp.is_some() {
                        model = m_tmp;
                    }
                    if effort.is_none() && e_tmp.is_some() {
                        effort = e_tmp;
                    }
                    if model.is_some() && effort.is_some() {
                        break;
                    }
                }
            }
        }
    }

    if (model.is_none() || effort.is_none())
        && let Ok(head) = read_jsonl_or_zstd_head(path, 64)
    {
        for v in head.iter().rev() {
            let mut m_tmp = None;
            let mut e_tmp = None;
            pi_extract_config_from_entry(v, &mut m_tmp, &mut e_tmp);
            if model.is_none() && m_tmp.is_some() {
                model = m_tmp;
            }
            if effort.is_none() && e_tmp.is_some() {
                effort = e_tmp;
            }
            if model.is_some() && effort.is_some() {
                break;
            }
        }
    }

    if model.is_none() && effort.is_none() {
        return None;
    }
    Some(SessionConfig {
        model,
        effort,
        mode: "native".to_string(),
        norm: NormMode::Native,
        fast: None,
    })
}

fn parse_pi_session_meta(path: &Path) -> Option<NativeSessionMeta> {
    let entries = read_jsonl_or_zstd_head(path, 64).ok()?;
    let mut native_id = None;
    let mut cwd = None;
    let mut title = None;
    let mut turns = 0u32;
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;

    for v in &entries {
        pi_extract_config_from_entry(v, &mut model, &mut effort);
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
    let mtime_ms = file_mtime_ms(path);

    Some(NativeSessionMeta {
        native_id: id,
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at: mtime_ms,
        updated_at: mtime_ms,
        turn_count: turns,
        config: SessionConfig {
            model,
            effort,
            mode: "native".to_string(),
            norm: NormMode::Native,
            fast: None,
        },
        archived: false,
        app: Some(hub_proto::HarnessApp::Cli),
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

fn seed_pi_entry_ids_from_file(
    path: &Path,
    native_id: &str,
    entry_ids: &Mutex<HashMap<String, String>>,
    known_entry_ids: &Mutex<HashSet<String>>,
    latest_user_entry_id: &Mutex<Option<String>>,
) {
    let Ok(entries) = read_jsonl_or_zstd(path) else {
        return;
    };
    let mut map = entry_ids.lock().unwrap();
    let mut known = known_entry_ids.lock().unwrap();
    let mut latest = latest_user_entry_id.lock().unwrap();
    let mut turn_idx = 0u32;
    for (idx, v) in entries.iter().enumerate() {
        let Some(eid) = v.get("id").and_then(Value::as_str) else {
            continue;
        };
        if v.get("type").and_then(Value::as_str) == Some("session") {
            continue;
        }
        known.insert(eid.to_string());
        if v.get("type").and_then(Value::as_str) == Some("message")
            && v.get("message")
                .and_then(|m| m.get("role"))
                .and_then(Value::as_str)
                == Some("user")
        {
            turn_idx += 1;
            let turn_key = format!("turn_{turn_idx}");
            let item_key = stable_id("pi", &format!("{native_id}:{eid}:{idx}"));
            map.insert(turn_key, eid.to_string());
            map.insert(item_key, eid.to_string());
            *latest = Some(eid.to_string());
        }
    }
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
