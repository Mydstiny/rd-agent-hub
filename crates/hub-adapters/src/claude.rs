use crate::classify::classify_tool;
use crate::claude_live::{ClaudeLive, ClaudeResult};
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, IncrementalJsonlCursor, InlineSupport, ProcessIo, ProcessSpawner,
    ProcessTerminator, RPC_REQUEST_TIMEOUT, ReadyAttachment, RealProcessSpawner,
    RecentlyClosedTracker, SpawnRequest, VERSION_PROBE_TIMEOUT, classify_harness_error,
    edit_line_counts, encode_claude_project_slug, env_dir, exit_notice_data, exit_reason,
    file_mtime_ms, file_signature, finish_helper_process, for_each_jsonl_or_zstd,
    global_downgrade_cache, is_file_recently_modified, locate_binary, make_id, now_ms,
    probe_binary_version, read_attachments, read_jsonl_or_zstd_head, run_cli_oneshot,
    settle_stderr, stable_id, text_with_file_paths, truncate_err, turn_failure_data,
    write_ndjson_line,
};
use crate::history_cache::{HistoryCache, HistoryKey};
use crate::line_reader::LineReader;
use crate::stream_flavor::StreamFlavor;
use crate::tool_results::split_tool_result;
use crate::transcript_state::{QUIET_TOOL_TIMEOUT, TranscriptStates, claude_turn};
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
    ApprovalCap, ApprovalKind, ApprovalOption, ApprovalState, BgState, Capabilities, ChangeOp,
    ComputerCap, EnvCapabilities, EnvCommand, EnvCommandSource, EnvMcp, EnvMcpState, EnvPlugin,
    EnvSkill, EnvState, HarnessErrorCode, HarnessId, HarnessState, ImageCap, Item, ItemPayload,
    ItemStatus, ModeInfo, ModelInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PlanState,
    QuestionOption, QuestionPrompt, QuestionState, Quota, QuotaLimited, QuotaState, QuotaWindow,
    QuotaWindowKind, ReadCap, RewindCap, SessionConfig, SessionUsage, StreamingCap, SubagentState,
    TodoEntry, TodoItemState, TurnStatus, UsageCap, UserVia,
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

pub fn claude_capabilities() -> Capabilities {
    let mut reasons = BTreeMap::new();
    reasons.insert(
        "fork".to_string(),
        "cap.claude.fork_unsupported".to_string(),
    );
    reasons.insert(
        "rewindConversation".to_string(),
        "cap.claude.rewind_unsupported".to_string(),
    );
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
        fork: false,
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
        rewind_conversation: RewindCap::Bool(false),
        quota_windows: true,
        usage: UsageCap::Bool(true),
        spectate: true,
        images: ImageCap::Bool(true),
        files: true,
        reasons,
    }
}

pub(crate) fn map_claude_mode(mode: &str) -> (&'static str, NormMode) {
    match mode {
        "plan" | "read_only" => ("plan", NormMode::Plan),
        "default" | "ask" | "manual" => ("default", NormMode::Ask),
        "auto" => ("auto", NormMode::Other),
        "bypassPermissions" | "full" => ("bypassPermissions", NormMode::Full),
        _ => ("acceptEdits", NormMode::AutoEdit),
    }
}

/// Filters incoming Claude `permission_suggestions` so `AllowTurn` NEVER escalates beyond
/// the session's active permission mode cap and NEVER persists edits to settings files (`P1-15`).
pub fn filter_safe_claude_suggestions(suggestions: &[Value], session_norm: NormMode) -> Vec<Value> {
    if matches!(session_norm, NormMode::ReadOnly | NormMode::Plan) {
        return Vec::new();
    }
    let max_rank = session_norm.rank();
    suggestions
        .iter()
        .filter(|s| {
            // Reject any suggestion targeting persistent settings files
            if let Some(dest) = s.get("destination").and_then(Value::as_str)
                && matches!(dest, "userSettings" | "projectSettings" | "localSettings")
            {
                return false;
            }
            match s.get("type").and_then(Value::as_str) {
                Some("setMode") => {
                    let Some(target_mode) = s.get("mode").and_then(Value::as_str) else {
                        return false;
                    };
                    let (_, target_norm) = map_claude_mode(target_mode);
                    target_norm.rank() <= max_rank
                }
                Some("addRules" | "replaceRules" | "addDirectories") => true,
                _ => false,
            }
        })
        .cloned()
        .collect()
}

fn default_claude_models() -> Vec<ModelInfo> {
    vec![
        ModelInfo {
            id: "claude-opus-4-6".to_string(),
            label: "Claude Opus 4.6".to_string(),
            efforts: vec![
                "low".into(),
                "medium".into(),
                "high".into(),
                "xhigh".into(),
                "max".into(),
            ],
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
    ]
}

fn parse_claude_models_array(arr: &[Value]) -> Vec<ModelInfo> {
    arr.iter()
        .filter_map(|m| {
            let id = m
                .get("value")
                .or_else(|| m.get("id"))
                .or_else(|| m.get("model"))
                .and_then(Value::as_str)?;
            let label = m
                .get("displayName")
                .or_else(|| m.get("label"))
                .and_then(Value::as_str)
                .unwrap_or(id)
                .to_string();
            let efforts: Vec<String> = m
                .get("supportedEffortLevels")
                .or_else(|| m.get("efforts"))
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let default_effort = m
                .get("defaultEffortLevel")
                .and_then(Value::as_str)
                .map(ToString::to_string)
                .or_else(|| {
                    if efforts.iter().any(|e| e == "high") {
                        Some("high".to_string())
                    } else {
                        efforts.first().cloned()
                    }
                });
            let fast = m.get("supportsFastMode").and_then(Value::as_bool);
            Some(ModelInfo {
                id: id.to_string(),
                label,
                efforts,
                default_effort,
                fast,
                images: Some(true),
            })
        })
        .collect()
}

type PendingControlMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

#[derive(Debug, Clone)]
struct PendingClaudeControl {
    request_id: String,
    item_id: String,
    tool_input: Value,
    permission_suggestions: Vec<Value>,
}

/// Claude Code adapter (`claude -p --input-format stream-json --output-format stream-json ...`, 04-adapters.md section 3).
pub struct ClaudeAdapter {
    manual_paths: crate::SharedManualPaths,
    spawner: Arc<dyn ProcessSpawner>,
    fake_exe: Option<PathBuf>,
    config_dir_override: Option<PathBuf>,
    last_env: Mutex<LoginEnv>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    /// When the last zero-prompt `get_usage` probe ran (rate-limits it, see [`USAGE_PROBE_MIN_INTERVAL`]).
    usage_probe_at: Mutex<Option<std::time::Instant>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    transcripts: Arc<TranscriptStates>,
    history: Arc<HistoryCache>,
    /// What the last turn showed about the login: the model answered, or the credentials were
    /// refused. See [`ClaudeAdapter::probe`].
    turn_login: Arc<Mutex<Option<bool>>>,
}

/// Minimum spacing between two `get_usage` probes (each spawns the CLI, which runs the user's
/// SessionStart hooks and asks claude.ai's usage endpoint once).
const USAGE_PROBE_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(120);

impl ClaudeAdapter {
    pub fn new(manual_path: Option<String>) -> Self {
        Self::with_shared_manual_paths(crate::shared_manual_path_single(
            HarnessId::Claude,
            manual_path,
        ))
    }

    pub fn with_shared_manual_paths(manual_paths: crate::SharedManualPaths) -> Self {
        Self {
            manual_paths,
            spawner: Arc::new(RealProcessSpawner),
            fake_exe: None,
            config_dir_override: None,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            last_quota: Arc::new(Mutex::new(None)),
            usage_probe_at: Mutex::new(None),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            transcripts: Arc::new(TranscriptStates::new(claude_turn)),
            history: Arc::new(HistoryCache::default()),
            turn_login: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_spawner(
        spawner: Arc<dyn ProcessSpawner>,
        fake_exe: PathBuf,
        config_dir_override: Option<PathBuf>,
    ) -> Self {
        Self {
            manual_paths: crate::new_shared_manual_paths(),
            spawner,
            fake_exe: Some(fake_exe),
            config_dir_override,
            last_env: Mutex::new(LoginEnv::from_current_process()),
            active_sessions: Arc::new(Mutex::new(HashSet::new())),
            recently_closed: Arc::new(RecentlyClosedTracker::default()),
            last_quota: Arc::new(Mutex::new(None)),
            usage_probe_at: Mutex::new(None),
            last_env_snapshot: Arc::new(Mutex::new(EnvState::default())),
            cached_models: Arc::new(Mutex::new(Vec::new())),
            transcripts: Arc::new(TranscriptStates::new(claude_turn)),
            history: Arc::new(HistoryCache::default()),
            turn_login: Arc::new(Mutex::new(None)),
        }
    }

    fn config_dir(&self) -> Option<PathBuf> {
        if let Some(ref custom) = self.config_dir_override {
            return Some(custom.clone());
        }
        let env = self.last_env.lock().unwrap().clone();
        env_dir(&env, "CLAUDE_CONFIG_DIR").or_else(|| dirs::home_dir().map(|h| h.join(".claude")))
    }

    fn resolve_exe(&self, env: &LoginEnv) -> Option<PathBuf> {
        if let Some(ref fake) = self.fake_exe {
            return Some(fake.clone());
        }
        let manual = self
            .manual_paths
            .read()
            .unwrap()
            .get(&HarnessId::Claude)
            .map(|p| p.to_string_lossy().into_owned());
        locate_binary("claude", manual.as_deref(), env)
            .or_else(|| crate::desktop_apps::bundled_engine(HarnessId::Claude))
    }

    fn find_session_file(&self, native_id: &str) -> Option<PathBuf> {
        find_claude_session_file(self.config_dir().as_deref(), native_id)
    }
}

/// All transcripts of all projects.
fn claude_session_files(config_dir: Option<&Path>) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Some(entries) = config_dir.and_then(|d| std::fs::read_dir(d.join("projects")).ok()) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                collect_jsonl_in_dir(&entry.path(), &mut files);
            }
        }
    }
    files
}

fn find_claude_session_file(config_dir: Option<&Path>, native_id: &str) -> Option<PathBuf> {
    let want_name = format!("{native_id}.jsonl");
    claude_session_files(config_dir).into_iter().find(|p| {
        p.file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n == want_name)
    })
}

/// The files a session's history is made of, as they are now.
fn claude_history_key(path: &Path, native_id: &str) -> Option<HistoryKey> {
    let mut key = vec![(path.to_path_buf(), file_signature(path)?)];
    for file in claude_subagent_files(path, native_id) {
        for f in [file.with_extension("meta.json"), file] {
            if let Some(sig) = file_signature(&f) {
                key.push((f, sig));
            }
        }
    }
    Some(key)
}

pub(crate) fn collect_jsonl_in_dir(dir: &Path, out: &mut Vec<PathBuf>) {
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
        let mut caps = claude_capabilities();
        if let Some(ref v) = version {
            global_downgrade_cache().clear_for_version_change(HarnessId::Claude, v);
            global_downgrade_cache().apply_to_capabilities(HarnessId::Claude, v, &mut caps);
        }
        // An expired login used to read as "ready": every message then failed with no way to tell why.
        // The CLI answers for the user's own settings only. A provider and key set in a project's
        // `.claude/settings.json` are unknown to it here, so a turn that did get an answer counts more.
        let signed_out = claude_signed_in(&exe, env).await == Some(false)
            && *self.turn_login.lock().unwrap() != Some(true);
        let (state, error) = if signed_out {
            (
                HarnessState::Error,
                Some(HarnessErrorCode::HarnessNotLoggedIn),
            )
        } else {
            (HarnessState::Ready, None)
        };
        ProbeResult {
            id: HarnessId::Claude,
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
        let config_dir = self.config_dir();
        let want_cwd = q.cwd.clone();
        let limit = if q.limit == 0 { 500 } else { q.limit.min(2000) };
        let metas = tokio::task::spawn_blocking(move || {
            let Some(root) = config_dir.as_ref().map(|d| d.join("projects")) else {
                return Vec::new();
            };
            let mut files = Vec::new();
            if let Some(cwd) = want_cwd.as_deref() {
                let slug = encode_claude_project_slug(cwd);
                collect_jsonl_in_dir(&root.join(slug), &mut files);
            } else if let Ok(entries) = std::fs::read_dir(&root) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        // Skip ephemeral OS temp dirs so real workspace projects aren't crowded out.
                        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                        if name.starts_with("-private-var-folders-")
                            || name.starts_with("-var-folders-")
                            || name.starts_with("-tmp-")
                        {
                            continue;
                        }
                        collect_jsonl_in_dir(&path, &mut files);
                    }
                }
            }
            let mut dated: Vec<(i64, PathBuf)> =
                files.into_iter().map(|p| (file_mtime_ms(&p), p)).collect();
            dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));

            let defaults = read_claude_user_defaults(config_dir.as_deref());
            let max_scan = limit.saturating_mul(2).clamp(200, 3000);
            let mut metas = Vec::new();
            for (_, path) in dated.into_iter().take(max_scan) {
                if let Some(meta) = parse_claude_session_meta_with_defaults(&path, &defaults) {
                    if want_cwd.is_none() && !meta.cwd.exists() {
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
        let config_dir = self.config_dir();
        let id = native_id.to_string();
        let parse_id = id.clone();
        self.history
            .read(
                native_id,
                page,
                move || {
                    let path = find_claude_session_file(config_dir.as_deref(), &id)?;
                    let key = claude_history_key(&path, &id)?;
                    Some((path, key))
                },
                move |path| parse_claude_history_items(path, &parse_id),
            )
            .await
    }

    async fn read_config(&self, native_id: &str) -> Option<SessionConfig> {
        let path = self.find_session_file(native_id)?;
        let config_dir = self.config_dir();
        tokio::task::spawn_blocking(move || {
            let defaults = read_claude_user_defaults(config_dir.as_deref());
            claude_session_tail_config(&path, &defaults)
        })
        .await
        .ok()
        .flatten()
    }

    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>> {
        // Refuse taking over a desktop-active Claude session unless forking
        if let Some(ref sid) = spec.native_id
            && !spec.fork
            && !self.active_sessions.lock().unwrap().contains(sid)
        {
            let (config_dir, sid) = (self.config_dir(), sid.clone());
            let transcripts = Arc::clone(&self.transcripts);
            let closed = Arc::clone(&self.recently_closed);
            let busy = tokio::task::spawn_blocking(move || {
                find_claude_session_file(config_dir.as_deref(), &sid)
                    .is_some_and(|path| transcripts.busy_elsewhere(&sid, &path, &closed))
            })
            .await
            .unwrap_or(false);
            if busy {
                return Err(AdapterError::SessionBusyElsewhere);
            }
        }

        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        let is_native_mode = matches!(spec.config.mode.as_deref(), None | Some("native"));
        let (mode_id, norm) = if is_native_mode {
            ("native", NormMode::Native)
        } else {
            map_claude_mode(spec.config.mode.as_deref().unwrap_or("acceptEdits"))
        };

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
            "--forward-subagent-text".to_string(),
            "--permission-prompt-tool".to_string(),
            "stdio".to_string(),
        ];
        // Native mode preserves user's default settings without overriding `--permission-mode` (P1-15)
        if !is_native_mode {
            args.push("--permission-mode".to_string());
            args.push(mode_id.to_string());
        }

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

        let (refused, answered) = (Arc::clone(&self.turn_login), Arc::clone(&self.turn_login));
        let session = start_stream_session(
            io,
            session_id,
            spec.cwd,
            sink,
            SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: mode_id.to_string(),
                norm,
                fast: spec.config.fast,
            },
            StreamSessionShared {
                flavor: StreamFlavor::Claude,
                replays: false,
                active_sessions: Arc::clone(&self.active_sessions),
                recently_closed: Arc::clone(&self.recently_closed),
                last_quota: Arc::clone(&self.last_quota),
                last_env_snapshot: Arc::clone(&self.last_env_snapshot),
                cached_models: Arc::clone(&self.cached_models),
                on_auth_error: Some(Arc::new(move || *refused.lock().unwrap() = Some(false))),
                on_model_answer: Some(Arc::new(move || *answered.lock().unwrap() = Some(true))),
            },
        );

        // Send initialize control request and harvest discovered models if present
        let init_ok = match session
            .send_control_request(json!({ "subtype": "initialize" }))
            .await
        {
            Ok(init_resp) => {
                if let Some(models_arr) = init_resp.get("models").and_then(Value::as_array) {
                    let parsed = parse_claude_models_array(models_arr);
                    if !parsed.is_empty() {
                        *self.cached_models.lock().unwrap() = parsed;
                    }
                }
                true
            }
            // It did not start (bad settings, no login on some versions): say so now rather than
            // hand out a session without a process.
            Err(e) if session.exited.load(Ordering::SeqCst) => return Err(e),
            Err(_) => false,
        };

        // Apply requested initial effort / fast settings if provided (skip if initialize failed/timed out)
        if init_ok
            && let Some(req) = session
                .flavor
                .settings_request(session.config.effort.as_deref(), session.config.fast)
        {
            let _ = session.send_control_request(req).await;
        }

        Ok(Box::new(session))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        let active_set = self.active_sessions.lock().unwrap().clone();
        let mut by_id: HashMap<String, ExternalActivity> = HashMap::new();

        // Sessions the CLI lists are judged by it alone.
        let mut listed: HashSet<String> = HashSet::new();

        // 1. Query `claude agents --json` (bounded 5s timeout, fail-safe, P1-15)
        if self.fake_exe.is_none() {
            let env = self.last_env.lock().unwrap().clone();
            if let Some(exe) = self.resolve_exe(&env) {
                let mut cmd = Command::new(&exe);
                cmd.args(["agents", "--json"])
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
                    for act in parse_claude_agents_json(&text) {
                        listed.insert(act.native_id.clone());
                        if !active_set.contains(&act.native_id) {
                            by_id.insert(act.native_id.clone(), act);
                        }
                    }
                }
            }
        }

        // 2. Sessions the CLI does not list (desktop app, editors, scripts): their transcript says
        // whether a turn is running, also while a long command writes nothing.
        let config_dir = self.config_dir();
        let transcripts = Arc::clone(&self.transcripts);
        let recently_closed = Arc::clone(&self.recently_closed);
        let recent_ext = tokio::task::spawn_blocking(move || {
            claude_session_files(config_dir.as_deref())
                .into_iter()
                .filter(|path| is_file_recently_modified(path, QUIET_TOOL_TIMEOUT))
                .filter_map(|path| {
                    let native_id = path.file_stem()?.to_str()?.to_string();
                    let busy = !active_set.contains(&native_id)
                        && !listed.contains(&native_id)
                        && transcripts.busy_elsewhere(&native_id, &path, &recently_closed);
                    busy.then_some(ExternalActivity {
                        native_id,
                        pid: None,
                        busy: true,
                    })
                })
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();
        for act in recent_ext {
            by_id.entry(act.native_id.clone()).or_insert(act);
        }
        Ok(by_id.into_values().collect())
    }

    async fn list_subagents(&self, native_id: &str) -> AdapterResult<Vec<Item>> {
        let Some(path) = self.find_session_file(native_id) else {
            return Ok(Vec::new());
        };
        let owned = native_id.to_string();
        Ok(tokio::task::spawn_blocking(move || {
            parse_claude_subagent_items(&path, &owned)
                .into_iter()
                .filter(|it| matches!(it.payload, ItemPayload::Subagent { .. }))
                .collect()
        })
        .await
        .unwrap_or_default())
    }

    async fn read_subagent_items(
        &self,
        native_id: &str,
        agent_id: &str,
        page: PageReq,
    ) -> AdapterResult<HistoryPage> {
        if agent_id.is_empty() || agent_id.contains('/') || agent_id.contains("..") {
            return Err(AdapterError::NotFound(agent_id.to_string()));
        }
        let session = self
            .find_session_file(native_id)
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let file = session
            .parent()
            .map(|p| {
                p.join(native_id)
                    .join("subagents")
                    .join(format!("{agent_id}.jsonl"))
            })
            .filter(|f| f.is_file())
            .ok_or_else(|| AdapterError::NotFound(agent_id.to_string()))?;
        let (nid, aid) = (native_id.to_string(), agent_id.to_string());
        let mut items = tokio::task::spawn_blocking(move || -> AdapterResult<Vec<Item>> {
            parse_claude_file_to_items(&file, &format!("{nid}:{aid}"), Some(&aid))
        })
        .await
        .map_err(|e| AdapterError::Internal(e.to_string()))??;
        if let Some(before) = page.before {
            items.retain(|it| it.seq < before);
        }
        let limit = if page.limit == 0 { 200 } else { page.limit };
        let more = items.len() > limit;
        if more {
            items = items.split_off(items.len() - limit);
        }
        Ok(HistoryPage { items, more })
    }

    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle> {
        let path = self
            .find_session_file(native_id)
            .ok_or_else(|| AdapterError::NotFound(native_id.to_string()))?;
        let mut watch = ClaudeTranscriptWatch::new(path.clone(), native_id);
        Ok(spawn_watch(path, sink, move || watch.poll()))
    }

    async fn models(&self, cwd: &Path) -> AdapterResult<Vec<ModelInfo>> {
        let cached = self.cached_models.lock().unwrap().clone();
        if !cached.is_empty() {
            return Ok(cached);
        }
        // Zero-quota initialize probe on real Claude CLI to harvest live installed models + effort levels
        let mut models = Vec::new();
        if self.fake_exe.is_none() {
            let env = self.last_env.lock().unwrap().clone();
            if let Some(exe) = self.resolve_exe(&env)
                && let Some(probed) = probe_claude_models_via_init(&exe, cwd, &env).await
                && !probed.is_empty()
            {
                models = probed;
            }
        }
        if models.is_empty() {
            models = default_claude_models();
        }
        // Enrich with non-secret local defaults (settings.json) and real recently-used models from transcripts
        let config_dir = self.config_dir();
        let merged = tokio::task::spawn_blocking(move || {
            merge_claude_observed_models(models, config_dir.as_deref())
        })
        .await
        .unwrap_or_else(|_| default_claude_models());
        if !merged.is_empty() {
            *self.cached_models.lock().unwrap() = merged.clone();
        }
        Ok(merged)
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        // Ask the installed CLI for its own /usage data (`get_usage` control request): no prompt is
        // sent and the Hub never touches the CLI's credentials — the CLI answers with its plan and
        // claude.ai rate-limit windows, or says why it has none.
        let due = self.fake_exe.is_none() && {
            let mut at = self.usage_probe_at.lock().unwrap();
            let now = std::time::Instant::now();
            match *at {
                Some(prev) if now.duration_since(prev) < USAGE_PROBE_MIN_INTERVAL => false,
                _ => {
                    *at = Some(now);
                    true
                }
            }
        };
        let mut probe_reason: Option<&'static str> = None;
        if due {
            let env = self.last_env.lock().unwrap().clone();
            let cwd = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/"));
            match self.resolve_exe(&env) {
                Some(exe) => match probe_claude_usage(&exe, &cwd, &env).await {
                    ClaudeUsageProbe::Quota(q) => {
                        let merged = {
                            let mut guard = self.last_quota.lock().unwrap();
                            let merged = merge_probe_with_live(*q, guard.as_ref());
                            *guard = Some(merged.clone());
                            merged
                        };
                        return Ok(QuotaSnapshot { quota: merged });
                    }
                    ClaudeUsageProbe::NoWindows(reason) => probe_reason = Some(reason),
                    ClaudeUsageProbe::Failed => probe_reason = Some("probe_failed"),
                },
                None => probe_reason = Some("probe_failed"),
            }
        }
        if let Some(cached) = self.last_quota.lock().unwrap().clone()
            && !cached.windows.is_empty()
        {
            return Ok(QuotaSnapshot { quota: cached });
        }
        let state = match probe_reason {
            Some("not_logged_in") | Some("no_plan_limits") => QuotaState::Unavailable,
            _ => QuotaState::NeedsRun,
        };
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Claude,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state,
                limited: None,
                reason: Some(probe_reason.unwrap_or("needs_run").to_string()),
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
            "--permission-mode".to_string(),
            "plan".to_string(),
            "--no-session-persistence".to_string(),
        ];
        let stdout = run_cli_oneshot(&exe, &args, &req.cwd, &env, &[], req.timeout_secs).await?;
        let trimmed = stdout.trim();
        if let Ok(val) = serde_json::from_str::<Value>(trimmed)
            && let Some(text) = val
                .get("result")
                .or_else(|| val.get("text"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return Ok(text.to_string());
        }
        if trimmed.is_empty() {
            return Err(AdapterError::Protocol(
                "claude oneshot returned empty output".into(),
            ));
        }
        Ok(trimmed.to_string())
    }

    fn supports_sign_in(&self) -> bool {
        true
    }

    async fn sign_in(&self, open_url: Box<dyn Fn(String) + Send + Sync>) -> AdapterResult<()> {
        let env = self.last_env.lock().unwrap().clone();
        let exe = self.resolve_exe(&env).ok_or(AdapterError::Missing)?;
        run_claude_sign_in(&exe, &env, open_url.as_ref()).await?;
        *self.turn_login.lock().unwrap() = None;
        Ok(())
    }
}

pub fn parse_claude_agents_json(stdout: &str) -> Vec<ExternalActivity> {
    let Ok(val) = serde_json::from_str::<Value>(stdout.trim()) else {
        return Vec::new();
    };
    let Some(arr) = val
        .as_array()
        .or_else(|| val.get("agents").and_then(Value::as_array))
        .or_else(|| val.get("sessions").and_then(Value::as_array))
    else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|entry| {
            let sid = entry
                .get("sessionId")
                .or_else(|| entry.get("session_id"))
                .or_else(|| entry.get("id"))
                .and_then(Value::as_str)?
                .to_string();
            let pid = entry
                .get("pid")
                .and_then(Value::as_u64)
                .and_then(|p| u32::try_from(p).ok());
            let explicit_active = entry
                .get("active")
                .or_else(|| entry.get("running"))
                .and_then(Value::as_bool);
            let status = entry
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("busy");
            let busy = match explicit_active {
                Some(v) => v,
                None => !matches!(status, "idle" | "completed" | "stopped" | "exited"),
            };
            Some(ExternalActivity {
                native_id: sid,
                pid,
                busy,
            })
        })
        .collect()
}

/// Adapter state a stream-json session shares with its adapter.
pub(crate) struct StreamSessionShared {
    pub(crate) flavor: StreamFlavor,
    /// The CLI first repeats the resumed conversation and closes that with a `result` of its own.
    pub(crate) replays: bool,
    pub(crate) active_sessions: Arc<Mutex<HashSet<String>>>,
    pub(crate) recently_closed: Arc<RecentlyClosedTracker>,
    pub(crate) last_quota: Arc<Mutex<Option<Quota>>>,
    pub(crate) last_env_snapshot: Arc<Mutex<EnvState>>,
    pub(crate) cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    /// Called when a turn failed because the CLI is not signed in.
    pub(crate) on_auth_error: Option<LoginHook>,
    /// Called when a model answered: the credentials in use are good.
    pub(crate) on_model_answer: Option<LoginHook>,
}

pub(crate) type LoginHook = Arc<dyn Fn() + Send + Sync>;

/// Attaches the shared reader and session to a freshly spawned stream-json CLI.
/// The caller sends `initialize`.
pub(crate) fn start_stream_session(
    io: ProcessIo,
    native_id: String,
    cwd: PathBuf,
    sink: EventSink,
    config: SessionConfig,
    shared: StreamSessionShared,
) -> ClaudeSession {
    shared
        .active_sessions
        .lock()
        .unwrap()
        .insert(native_id.clone());

    let stdin = Arc::new(AsyncMutex::new(io.stdin));
    let pending_controls: PendingControlMap = Arc::new(Mutex::new(HashMap::new()));
    let pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let seq = Arc::new(AtomicU64::new(0));
    let live = Arc::new(ClaudeLive::new(sink.clone(), Arc::clone(&seq)));
    let closing = Arc::new(AtomicBool::new(false));
    let exited = Arc::new(AtomicBool::new(false));
    let session_norm = Arc::new(Mutex::new(config.norm));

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

    let reader_ctx = ClaudeReaderCtx {
        sink: sink.clone(),
        seq,
        live: Arc::clone(&live),
        session_norm: Arc::clone(&session_norm),
        pending_controls: Arc::clone(&pending_controls),
        pending_approvals: Arc::clone(&pending_approvals),
        pending_questions: Arc::clone(&pending_questions),
        flavor: shared.flavor,
        replays: shared.replays,
        on_auth_error: shared.on_auth_error,
        on_model_answer: shared.on_model_answer,
        last_quota: shared.last_quota,
        last_env_snapshot: shared.last_env_snapshot,
        cached_models: shared.cached_models,
        stderr_buf,
        native_id: native_id.clone(),
        active_sessions: Arc::clone(&shared.active_sessions),
        recently_closed: Arc::clone(&shared.recently_closed),
        closing: Arc::clone(&closing),
        exited: Arc::clone(&exited),
    };
    tokio::spawn(run_claude_reader(io.stdout, reader_ctx));

    ClaudeSession {
        flavor: shared.flavor,
        native_id,
        cwd,
        stdin,
        terminator: AsyncMutex::new(Some(io.terminator)),
        sink,
        live,
        closing,
        exited,
        session_norm,
        pending_controls,
        pending_approvals,
        pending_questions,
        active_sessions: shared.active_sessions,
        recently_closed: shared.recently_closed,
        config,
    }
}

pub(crate) struct ClaudeSession {
    flavor: StreamFlavor,
    native_id: String,
    cwd: PathBuf,
    stdin: Arc<AsyncMutex<Pin<Box<dyn AsyncWrite + Send>>>>,
    terminator: AsyncMutex<Option<Box<dyn ProcessTerminator>>>,
    sink: EventSink,
    live: Arc<ClaudeLive>,
    /// Set by `close()`: the end of the process is then wanted.
    closing: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
    session_norm: Arc<Mutex<NormMode>>,
    pending_controls: PendingControlMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    config: SessionConfig,
}

/// Image types the Messages API takes; others go to the CLI as a file path.
fn claude_inline_image(mime: &str) -> bool {
    matches!(
        mime,
        "image/png" | "image/jpeg" | "image/gif" | "image/webp"
    )
}

/// How long stopping waits for the CLI to withdraw a message it has not started.
const WITHDRAW_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The `content` of a user message: attachments first, then the text.
fn claude_message_content(text: &str, attachments: &[ReadyAttachment]) -> Value {
    let text = text_with_file_paths(text, attachments);
    let mut blocks: Vec<Value> = attachments
        .iter()
        .filter_map(|a| match a {
            ReadyAttachment::Image { mime, base64, .. } => Some(json!({
                "type": "image",
                "source": { "type": "base64", "media_type": mime, "data": base64 },
            })),
            ReadyAttachment::Pdf { name, base64 } => Some(json!({
                "type": "document",
                "title": name,
                "source": { "type": "base64", "media_type": "application/pdf", "data": base64 },
            })),
            ReadyAttachment::File { .. } => None,
        })
        .collect();
    if blocks.is_empty() {
        return Value::String(text);
    }
    blocks.push(json!({ "type": "text", "text": text }));
    Value::Array(blocks)
}

impl ClaudeSession {
    /// Writes one user message. `priority`: the CLI's own `now` (cuts the running turn short) or
    /// `later` (waits in its queue).
    async fn write_user_message(
        &self,
        uuid: &str,
        content: Value,
        priority: Option<&str>,
    ) -> AdapterResult<()> {
        let mut frame = json!({
            "type": "user",
            "session_id": self.native_id,
            "message": { "role": "user", "content": content }
        });
        if self.flavor == StreamFlavor::Claude {
            frame["uuid"] = Value::String(uuid.to_string());
        }
        if let Some(p) = priority {
            frame["priority"] = Value::String(p.to_string());
        }
        let mut guard = self.stdin.lock().await;
        write_ndjson_line(&mut *guard, &frame).await
    }

    pub(crate) async fn send_control_request(&self, request: Value) -> AdapterResult<Value> {
        let req_id = make_id("ctl");
        let (tx, rx) = oneshot::channel();
        self.pending_controls
            .lock()
            .unwrap()
            .insert(req_id.clone(), tx);
        // The reader fails the open requests once, when the process ends.
        if self.exited.load(Ordering::SeqCst) {
            self.pending_controls.lock().unwrap().remove(&req_id);
            return Err(AdapterError::Protocol(format!(
                "the {} process has ended",
                self.flavor.label()
            )));
        }

        let frame = json!({
            "type": "control_request",
            "request_id": req_id,
            "request": self.flavor.control_request(request, &self.native_id),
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
                AdapterError::Protocol(format!("{} control_request timed out", self.flavor.label()))
            })?
            .map_err(|_| {
                AdapterError::Protocol(format!("{} control channel closed", self.flavor.label()))
            })?;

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
        let attachments = read_attachments(
            &input,
            InlineSupport {
                image: claude_inline_image,
                max_pdf_bytes: self.flavor.max_inline_pdf_bytes(),
            },
        )
        .await?;
        let content = claude_message_content(&input.text, &attachments);
        let uuid = make_uuid_v4();

        // Native Claude queue using `priority: "later"` semantics (P1-15, decision 32 #9)
        if mode == SendMode::NativeQueue {
            self.live.queue_push(&uuid, input);
            if let Err(e) = self.write_user_message(&uuid, content, Some("later")).await {
                self.live.queue_remove(&uuid);
                return Err(e);
            }
            return Ok(TurnRef { turn_id: uuid });
        }

        // WorkBuddy steers through a control request that can be refused (no turn is running). The
        // message joins the running turn and gets no result of its own.
        if mode == SendMode::Steer && self.flavor == StreamFlavor::WorkBuddy {
            let blocks = match content {
                Value::Array(blocks) => Value::Array(blocks),
                text => json!([{ "type": "text", "text": text }]),
            };
            let reply = self
                .send_control_request(json!({ "subtype": "steer", "content_blocks": blocks }))
                .await?;
            if reply.get("steered").and_then(Value::as_bool) != Some(true) {
                return Err(AdapterError::Protocol(
                    "workbuddy did not accept the steer message".to_string(),
                ));
            }
            return Ok(TurnRef {
                turn_id: self.live.joined(&input),
            });
        }

        let (via, priority) = match mode {
            SendMode::Steer => (UserVia::Steer, Some("now")),
            _ => (UserVia::Device, None),
        };
        let turn_id = self.live.begin(&uuid, &input, via);
        match self.write_user_message(&uuid, content, priority).await {
            Ok(()) => {
                self.live.written(&uuid);
                Ok(TurnRef { turn_id })
            }
            Err(e) => {
                self.live.not_written(&uuid);
                Err(e)
            }
        }
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(self.live.queue())
    }

    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()> {
        if !self.live.queue().iter().any(|q| q.id == id) {
            return Err(AdapterError::NotFound(id.to_string()));
        }
        let answer = self
            .send_control_request(json!({
                "subtype": "cancel_async_message",
                "message_uuid": id,
            }))
            .await?;
        if answer.get("cancelled").and_then(Value::as_bool) == Some(false) {
            // Too late: the CLI has already taken it.
            return Err(AdapterError::NotFound(id.to_string()));
        }
        self.live.queue_remove(id);
        Ok(())
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        for uuid in self.live.interrupt_requested() {
            let withdraw = self.send_control_request(json!({
                "subtype": "cancel_async_message",
                "message_uuid": uuid,
            }));
            let _ = tokio::time::timeout(WITHDRAW_TIMEOUT, withdraw).await;
        }
        let stopped = self
            .send_control_request(json!({ "subtype": "interrupt" }))
            .await;
        if stopped.is_err() {
            self.live.interrupt_failed();
        }
        stopped.map(|_| ())
    }

    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()> {
        let pending = self
            .pending_approvals
            .lock()
            .unwrap()
            .remove(id)
            .ok_or_else(|| AdapterError::NotFound(id.to_string()))?;

        let response = match d.decision {
            ApprovalOption::Allow => self.flavor.allow(pending.tool_input, Vec::new()),
            ApprovalOption::AllowTurn => {
                // Constrain AllowTurn strictly to safe `permission_suggestions` within current mode cap
                // — NEVER hardcode `setMode: acceptEdits` that would bypass `Ask`! (P1-15)
                let safe = filter_safe_claude_suggestions(
                    &pending.permission_suggestions,
                    self.config.norm,
                );
                self.flavor.allow(pending.tool_input, safe)
            }
            ApprovalOption::Deny => self.flavor.deny(d.note),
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
            self.flavor.allow(updated_input, Vec::new()),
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
            self.send_control_request(json!({
                "subtype": "set_permission_mode",
                "mode": mode_id,
            }))
            .await?;
            self.config.mode = mode_id.to_string();
            self.config.norm = norm;
            *self.session_norm.lock().unwrap() = norm;
        }
        if let Some(model) = patch.model {
            let _ = self
                .send_control_request(json!({
                    "subtype": "set_model",
                    "model": model,
                }))
                .await?;
            self.config.model = Some(model);
        }
        if let Some(req) = self
            .flavor
            .settings_request(patch.effort.as_deref(), patch.fast)
        {
            let reply = self.send_control_request(req).await?;
            if let Some(err) = self.flavor.settings_error(&reply) {
                return Err(AdapterError::Protocol(err));
            }
            if let Some(effort) = patch.effort {
                self.config.effort = Some(effort);
            }
            if let Some(fast) = patch.fast {
                self.config.fast = Some(fast);
            }
        }
        let _ = self.sink.send(AdapterEvent::ConfigChanged {
            config: self.config.clone(),
        });
        Ok(AppliedConfig {
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        self.write_user_message(&make_uuid_v4(), Value::String("/compact".into()), None)
            .await
    }

    async fn rename(&mut self, title: &str) -> AdapterResult<()> {
        if self.flavor == StreamFlavor::WorkBuddy {
            return Err(AdapterError::Unsupported("rename".to_string()));
        }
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
        // Live stream-json session fork is not supported; NEVER fabricate a fake UUID (P1-15)
        let _ = &self.cwd;
        Err(AdapterError::Unsupported("fork".to_string()))
    }

    async fn rewind_conversation(
        &mut self,
        _before_turn: &TurnRef,
    ) -> AdapterResult<RewindOutcome> {
        // NEVER return fake `InPlace` on a no-op (would delete SQLite history in rpc_services.rs, P1-15)
        Ok(RewindOutcome::Unsupported)
    }

    async fn background(&mut self) -> AdapterResult<BgSnapshot> {
        Ok(BgSnapshot {
            bg: BgState {
                queue: Vec::new(),
                ..self.live.background()
            },
        })
    }

    async fn stop_background(&mut self, task_id: &str) -> AdapterResult<()> {
        if self.flavor == StreamFlavor::WorkBuddy {
            return Err(AdapterError::Unsupported("background".to_string()));
        }
        self.send_control_request(json!({
            "subtype": "stop_task",
            "task_id": task_id,
        }))
        .await?;
        Ok(())
    }

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        self.closing.store(true, Ordering::SeqCst);
        self.recently_closed.record(&self.native_id);
        self.active_sessions.lock().unwrap().remove(&self.native_id);
        if let Some(mut term) = self.terminator.lock().await.take() {
            term.terminate().await;
        }
        // The CLI may write to the transcript while it leaves.
        self.recently_closed.record(&self.native_id);
        Ok(())
    }
}

struct ClaudeReaderCtx {
    flavor: StreamFlavor,
    replays: bool,
    on_auth_error: Option<LoginHook>,
    on_model_answer: Option<LoginHook>,
    sink: EventSink,
    seq: Arc<AtomicU64>,
    live: Arc<ClaudeLive>,
    session_norm: Arc<Mutex<NormMode>>,
    pending_controls: PendingControlMap,
    pending_approvals: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    pending_questions: Arc<Mutex<HashMap<String, PendingClaudeControl>>>,
    last_quota: Arc<Mutex<Option<Quota>>>,
    last_env_snapshot: Arc<Mutex<EnvState>>,
    cached_models: Arc<Mutex<Vec<ModelInfo>>>,
    stderr_buf: Arc<Mutex<String>>,
    native_id: String,
    active_sessions: Arc<Mutex<HashSet<String>>>,
    recently_closed: Arc<RecentlyClosedTracker>,
    closing: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
}

impl ClaudeReaderCtx {
    fn item(&self, turn: &str, agent: Option<String>, payload: ItemPayload) -> Item {
        Item {
            id: make_id("it"),
            turn: turn.to_string(),
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
            ts: now_ms(),
            status: ItemStatus::Done,
            agent,
            payload,
        }
    }

    /// The CLI withdrew a permission or question it had asked (the turn was stopped, a hook
    /// answered): nobody can answer it any more.
    fn withdraw_request(&self, request_id: &str) {
        let take = |map: &Mutex<HashMap<String, PendingClaudeControl>>| {
            let mut map = map.lock().unwrap();
            let id = map
                .iter()
                .find(|(_, p)| p.request_id == request_id)
                .map(|(id, _)| id.clone())?;
            map.remove(&id).map(|p| (id, p.item_id))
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
}

/// Which text (answers and thinking) of the running turn has been shown while it streamed. The CLI repeats every
/// streamed message as a whole `assistant` frame; text that never streamed (slash commands, the
/// CLI's own messages, a provider without streaming) comes in that frame only.
#[derive(Default)]
struct ShownText {
    message_ids: HashSet<String>,
    texts: Vec<String>,
    frames: HashSet<String>,
}

impl ShownText {
    /// Whether this text of an `assistant` frame still has to be shown.
    fn is_new(&self, message_id: Option<&str>, text: &str, streaming: &str) -> bool {
        if message_id.is_some_and(|id| self.frames.contains(&format!("{id}:{text}"))) {
            return false;
        }
        match message_id {
            Some(id) if !self.message_ids.is_empty() => !self.message_ids.contains(id),
            _ => text != streaming && !self.texts.iter().any(|t| t == text),
        }
    }
}

struct StreamingBlockState {
    /// Empty until the block has text.
    item_id: String,
    is_thinking: bool,
    text: String,
    off: usize,
    seq: u64,
    /// Where the current block begins in `text` (an item can be made of several blocks).
    block_start: usize,
}

impl StreamingBlockState {
    fn new(is_thinking: bool) -> Self {
        Self {
            item_id: String::new(),
            is_thinking,
            text: String::new(),
            off: 0,
            seq: 0,
            block_start: 0,
        }
    }

    fn item(&self, turn_id: &str, status: ItemStatus, text: String) -> Item {
        Item {
            id: self.item_id.clone(),
            turn: turn_id.to_string(),
            seq: self.seq,
            ts: now_ms(),
            status,
            agent: None,
            payload: if self.is_thinking {
                ItemPayload::Reasoning { text }
            } else {
                ItemPayload::Assistant { text }
            },
        }
    }

    fn start(&mut self, ctx: &ClaudeReaderCtx, turn_id: &str) {
        self.item_id = make_id("it");
        self.seq = ctx.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let item = self.item(turn_id, ItemStatus::Running, String::new());
        let _ = ctx.sink.send(AdapterEvent::ItemStarted { item });
    }

    fn finish(self, ctx: &ClaudeReaderCtx, turn_id: &str) {
        let item = self.item(turn_id, ItemStatus::Done, self.text.clone());
        let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
    }
}

fn finish_held_text(
    held: &mut Option<StreamingBlockState>,
    ctx: &ClaudeReaderCtx,
    turn_id: &str,
    shown: &mut ShownText,
) {
    if let Some(state) = held.take() {
        // The whole reply is known as shown too: the engine repeats it in one piece afterwards.
        shown.texts.push(state.text.clone());
        state.finish(ctx, turn_id);
    }
}

/// How long a helper `claude` process may take to leave after its input ends.
const HELPER_EXIT_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether the CLI says it is signed in (`claude auth status`, read-only, no request sent).
/// `None` when this version has no such command or its answer cannot be read.
async fn claude_signed_in(exe: &Path, env: &LoginEnv) -> Option<bool> {
    let mut cmd = Command::new(exe);
    cmd.args(["auth", "status"])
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
    let out = tokio::time::timeout(std::time::Duration::from_secs(8), cmd.output())
        .await
        .ok()?
        .ok()?;
    parse_claude_auth_status(&String::from_utf8_lossy(&out.stdout))
}

/// Time to finish signing in in the browser.
const SIGN_IN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// Ends the sign-in process gently, also when the sign-in is cancelled by dropping it: at that
/// moment the CLI may be storing the login it has just received.
struct SignInProcess(Option<tokio::process::Child>);

impl Drop for SignInProcess {
    fn drop(&mut self) {
        if let (Some(child), Ok(rt)) = (self.0.take(), tokio::runtime::Handle::try_current()) {
            rt.spawn(finish_helper_process(None, child, HELPER_EXIT_GRACE));
        }
    }
}

/// The first `https` address in a line of terminal output (it may sit inside a hyperlink escape).
fn first_https_url(line: &str) -> Option<&str> {
    let rest = &line[line.find("https://")?..];
    let end = rest
        .find(|c: char| c.is_whitespace() || c.is_control() || matches!(c, '"' | '\'' | '<' | '>'))
        .unwrap_or(rest.len());
    Some(&rest[..end])
}

/// Runs `claude auth login`: the CLI opens the browser and waits for the browser's answer itself.
/// Its output holds one-time codes: it is neither logged nor put into errors.
async fn run_claude_sign_in(
    exe: &Path,
    env: &LoginEnv,
    open_url: &(dyn Fn(String) + Send + Sync),
) -> AdapterResult<()> {
    let mut cmd = Command::new(exe);
    cmd.args(["auth", "login", "--claudeai"])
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
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| AdapterError::SpawnFailed(e.to_string()))?;
    let stdout = child.stdout.take();
    let mut process = SignInProcess(Some(child));
    let run = async {
        if let Some(stdout) = stdout {
            let mut lines = LineReader::new(stdout);
            // The address printed next to "Opening browser" leads to a page that shows a code to
            // paste, which nobody could: opening it as well would only confuse.
            let mut page_shown = false;
            while let Ok(Some(line)) = lines.next_line_lossy().await {
                if line.to_ascii_lowercase().contains("opening browser") {
                    page_shown = true;
                }
                if !page_shown && let Some(url) = first_https_url(&line) {
                    page_shown = true;
                    open_url(url.to_string());
                }
            }
        }
        if let Some(child) = process.0.as_mut() {
            let _ = child.wait().await;
        }
    };
    let finished = tokio::time::timeout(SIGN_IN_TIMEOUT, run).await.is_ok();
    if let Some(child) = process.0.take() {
        finish_helper_process(None, child, HELPER_EXIT_GRACE).await;
    }
    // Only the CLI's own word counts, not how the process ended.
    if claude_signed_in(exe, env).await == Some(true) {
        return Ok(());
    }
    Err(AdapterError::Protocol(
        if finished {
            "claude sign-in did not finish"
        } else {
            "claude sign-in timed out"
        }
        .to_string(),
    ))
}

pub(crate) fn parse_claude_auth_status(stdout: &str) -> Option<bool> {
    serde_json::from_str::<Value>(stdout.trim())
        .ok()?
        .get("loggedIn")?
        .as_bool()
}

/// The reason a failed turn gives in its `result` frame: `result`, else the `errors` list.
pub(crate) fn claude_result_error_text(msg: &Value) -> String {
    let direct = msg
        .get("result")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if !direct.is_empty() {
        return truncate_err(direct, 600);
    }
    let joined = msg
        .get("errors")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    if !joined.trim().is_empty() {
        return truncate_err(&joined, 600);
    }
    // e.g. `error_max_turns`, which says nothing else.
    msg.get("subtype")
        .and_then(Value::as_str)
        .filter(|s| s.starts_with("error"))
        .unwrap_or_default()
        .to_string()
}

async fn probe_claude_models_via_init(
    exe: &Path,
    cwd: &Path,
    env: &LoginEnv,
) -> Option<Vec<ModelInfo>> {
    let mut cmd = Command::new(exe);
    cmd.args([
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--permission-prompt-tool",
        "stdio",
        "--no-session-persistence",
    ])
    .current_dir(cwd)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;

    let req_id = make_id("ctl_probe");
    let frame = json!({
        "type": "control_request",
        "request_id": req_id,
        "request": { "subtype": "initialize" },
    });
    if write_ndjson_line(&mut stdin, &frame).await.is_err() {
        let _ = child.kill().await;
        return None;
    }

    let mut reader = LineReader::new(stdout);
    let result = tokio::time::timeout(std::time::Duration::from_secs(6), async {
        while let Ok(Some(line)) = reader.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            if msg.get("type").and_then(Value::as_str) == Some("control_response")
                && let Some(resp) = msg.get("response")
                && resp.get("request_id").and_then(Value::as_str) == Some(req_id.as_str())
            {
                let models = resp
                    .get("response")
                    .and_then(|r| r.get("models"))
                    .and_then(Value::as_array)
                    .map(|arr| parse_claude_models_array(arr))
                    .unwrap_or_default();
                return Some(models);
            }
        }
        None
    })
    .await
    .ok()
    .flatten();

    finish_helper_process(Some(stdin), child, HELPER_EXIT_GRACE).await;
    result
}

pub(crate) fn parse_claude_usage_tokens(usage: &Value) -> u64 {
    let input_t = usage
        .get("input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_create = usage
        .get("cache_creation_input_tokens")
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
    input_t + cache_create + cache_read + output_t
}

pub(crate) fn extract_claude_context_window(msg: &Value) -> u64 {
    if let Some(mu) = msg.get("modelUsage").and_then(Value::as_object) {
        let mut best: u64 = 0;
        for entry in mu.values() {
            if let Some(cw) = entry
                .get("contextWindow")
                .or_else(|| entry.get("context_window"))
                .and_then(Value::as_u64)
                && cw > best
            {
                best = cw;
            }
        }
        if best > 0 {
            return best;
        }
    }
    200_000
}

async fn run_claude_reader(
    stdout: Pin<Box<dyn tokio::io::AsyncRead + Send>>,
    ctx: ClaudeReaderCtx,
) {
    let mut reader = LineReader::new(stdout);
    let mut blocks: HashMap<u64, StreamingBlockState> = HashMap::new();
    // A finished text block, kept open until it is clear that the next one does not continue it.
    let mut held: Option<StreamingBlockState> = None;
    let mut tools_by_use_id: HashMap<String, Item> = HashMap::new();
    // File changes wait for their tool's result: a refused or failed edit changed nothing.
    let mut changes_by_use_id: HashMap<String, Item> = HashMap::new();
    let mut last_call_context_used: Option<u64> = None;
    let mut stop_line_seen = false;
    let mut shown = ShownText::default();
    // What the CLI repeats of a resumed conversation can still be coming when the first turn is sent. Its
    // `result` must not end that turn, nor its messages appear a second time.
    let mut replaying = ctx.replays;
    // An API error the CLI wrote as an assistant message; the `result` normally repeats it.
    let mut error_message: Option<String> = None;

    while let Ok(Some(line)) = reader.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let ty = msg.get("type").and_then(Value::as_str).unwrap_or("");
        if replaying {
            let failed = msg.get("is_error").and_then(Value::as_bool) == Some(true);
            match ty {
                "assistant" | "user" => continue,
                "result" if !failed => {
                    replaying = false;
                    continue;
                }
                // Repeated messages come whole: text that streams in, a question to the user or a
                // failure is the new turn, from a CLI that repeated nothing.
                "stream_event" | "control_request" | "result" => replaying = false,
                _ => {}
            }
        }
        // Nothing was sent yet: it belongs to no turn.
        if ctx.flavor == StreamFlavor::WorkBuddy
            && matches!(ty, "assistant" | "user" | "stream_event" | "result")
            && ctx.live.last_turn().is_none()
        {
            continue;
        }
        if matches!(
            ty,
            "stream_event" | "assistant" | "control_request" | "result"
        ) {
            ctx.live.activity();
        }
        let turn_id = ctx.live.last_turn().unwrap_or_else(|| "turn_1".to_string());

        match ty {
            "control_cancel_request" => {
                if let Some(request_id) = msg.get("request_id").and_then(Value::as_str) {
                    ctx.withdraw_request(request_id);
                }
            }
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
                    let permission_suggestions: Vec<Value> = req
                        .get("permission_suggestions")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let item_id = make_id("it");

                    if tool_name == "AskUserQuestion" {
                        let question_id = make_id("q");
                        let questions = ctx
                            .flavor
                            .question_prompts(parse_claude_questions(&tool_input));
                        ctx.pending_questions.lock().unwrap().insert(
                            question_id.clone(),
                            PendingClaudeControl {
                                request_id: request_id.to_string(),
                                item_id: item_id.clone(),
                                tool_input,
                                permission_suggestions: Vec::new(),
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
                                permission_suggestions: Vec::new(),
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
                            "Bash" | "PowerShell" => ApprovalKind::Command,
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
                        let cur_norm = *ctx.session_norm.lock().unwrap();
                        let has_safe_suggestions =
                            !filter_safe_claude_suggestions(&permission_suggestions, cur_norm)
                                .is_empty();
                        let mut options = vec![ApprovalOption::Deny];
                        if has_safe_suggestions && ctx.flavor.turn_scoped_approval() {
                            options.push(ApprovalOption::AllowTurn);
                        }
                        options.push(ApprovalOption::Allow);
                        ctx.pending_approvals.lock().unwrap().insert(
                            approval_id.clone(),
                            PendingClaudeControl {
                                request_id: request_id.to_string(),
                                item_id: item_id.clone(),
                                tool_input,
                                permission_suggestions,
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
                            options,
                        });
                    }
                }
            }
            "system" => {
                let subtype = msg.get("subtype").and_then(Value::as_str).unwrap_or("");
                match subtype {
                    "init" => {
                        if let Some(models_arr) = msg.get("models").and_then(Value::as_array) {
                            let parsed = parse_claude_models_array(models_arr);
                            if !parsed.is_empty() {
                                *ctx.cached_models.lock().unwrap() = parsed;
                            }
                        }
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
                    "command_lifecycle" => {
                        let str_of = |k: &str| msg.get(k).and_then(Value::as_str);
                        if let (Some(uuid), Some(fate)) = (str_of("command_uuid"), str_of("state"))
                        {
                            ctx.live.lifecycle(uuid, fate);
                        }
                    }
                    "local_command_output" => {
                        if let Some(text) = msg
                            .get("content")
                            .and_then(Value::as_str)
                            .filter(|t| !t.trim().is_empty())
                        {
                            let payload = ItemPayload::Assistant {
                                text: text.to_string(),
                            };
                            let item = ctx.item(&turn_id, None, payload);
                            let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                        }
                    }
                    "background_tasks_changed" => ctx.live.task_frame(subtype, &msg),
                    "task_started" | "task_updated" | "task_notification" => {
                        let known = msg
                            .get("task_id")
                            .and_then(Value::as_str)
                            .and_then(|id| ctx.live.task(id));
                        ctx.live.task_frame(subtype, &msg);
                        if let Some(item) =
                            claude_subagent_item(&msg, subtype, known, &turn_id, &ctx.seq)
                        {
                            let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                        }
                    }
                    _ => {}
                }
            }
            "stream_event" => {
                if let Some(ev) = msg.get("event") {
                    let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
                    let idx = ev.get("index").and_then(Value::as_u64).unwrap_or(0);
                    match ev_type {
                        "message_start" => {
                            finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
                            if let Some(id) = ev.pointer("/message/id").and_then(Value::as_str) {
                                shown.message_ids.insert(id.to_string());
                            }
                        }
                        "content_block_start" => {
                            let btype = ev
                                .get("content_block")
                                .and_then(|b| b.get("type"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if btype == "text" || btype == "thinking" {
                                // Its item starts with its first text: engines open blocks they leave empty.
                                blocks.insert(idx, StreamingBlockState::new(btype == "thinking"));
                            } else {
                                finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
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
                                    if state.item_id.is_empty() {
                                        match held.take() {
                                            // One reply cut into two text blocks (WorkBuddy, now and then
                                            // before the last full stop) stays one item.
                                            Some(prev) if !state.is_thinking => *state = prev,
                                            prev => {
                                                held = prev;
                                                finish_held_text(
                                                    &mut held, &ctx, &turn_id, &mut shown,
                                                );
                                                state.start(&ctx, &turn_id);
                                            }
                                        }
                                        state.block_start = state.text.len();
                                    }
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
                            if let Some(state) = blocks.remove(&idx)
                                && !state.item_id.is_empty()
                            {
                                shown
                                    .texts
                                    .push(state.text[state.block_start..].to_string());
                                if state.is_thinking {
                                    state.finish(&ctx, &turn_id);
                                } else {
                                    held = Some(state);
                                }
                            }
                        }
                        "message_stop" => {
                            finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
                        }
                        _ => {}
                    }
                }
            }
            "assistant" => {
                // The line WorkBuddy writes for a stop carries no call of its own.
                let stop_line = ctx.flavor.is_stop_line(&msg);
                if stop_line {
                    stop_line_seen = true;
                }
                if !stop_line && let Some(u) = msg.get("message").and_then(|m| m.get("usage")) {
                    let call_ctx = ctx.flavor.usage_tokens(u);
                    if call_ctx > 0 {
                        last_call_context_used = Some(call_ctx);
                    }
                }
                if let Some(content) = msg
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    let parent_agent = msg
                        .get("parent_tool_use_id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    let is_repeat = msg
                        .get("uuid")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !shown.frames.insert(id.to_string()));
                    let is_error_message = msg.get("error").is_some_and(|e| !e.is_null())
                        || msg.get("isApiErrorMessage").and_then(Value::as_bool) == Some(true);
                    for block in content {
                        let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                        if matches!(btype, "text" | "thinking") && !is_repeat {
                            let is_thinking = btype == "thinking";
                            let text = block.get(btype).and_then(Value::as_str).unwrap_or("");
                            let streaming = blocks
                                .values()
                                .map(|b| b.text.as_str())
                                .find(|t| *t == text)
                                .unwrap_or("");
                            let message_id = msg.pointer("/message/id").and_then(Value::as_str);
                            // Placeholders the CLI writes where the model said nothing.
                            let is_filler = matches!(
                                text.trim(),
                                "" | "(no content)" | "No response requested."
                            ) || stop_line;
                            // WorkBuddy does not mark its message about a refused sign-in.
                            let is_refusal = ctx.flavor == StreamFlavor::WorkBuddy
                                && msg
                                    .pointer("/message/usage/output_tokens")
                                    .and_then(Value::as_u64)
                                    .unwrap_or(0)
                                    == 0
                                && turn_failure_data(text)["code"] == "HARNESS_NOT_LOGGED_IN";
                            if !is_thinking && (is_error_message || is_refusal) {
                                error_message = Some(text.to_string());
                            } else if !is_filler && shown.is_new(message_id, text, streaming) {
                                if let Some(id) = message_id {
                                    shown.frames.insert(format!("{id}:{text}"));
                                }
                                finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
                                let text = text.to_string();
                                let payload = if is_thinking {
                                    ItemPayload::Reasoning { text }
                                } else {
                                    ItemPayload::Assistant { text }
                                };
                                let item = ctx.item(&turn_id, parent_agent.clone(), payload);
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                            }
                        }
                        if btype == "tool_use" {
                            finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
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
                                let (added, removed) = edit_line_counts(&input);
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
                                        added,
                                        removed,
                                    },
                                };
                                changes_by_use_id.insert(use_id.clone(), change_item);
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
                            apply_claude_tool_result(&mut item, block);
                            let done = item.status == ItemStatus::Done;
                            let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                            if let Some(mut change) = changes_by_use_id.remove(use_id)
                                && done
                            {
                                change.seq = ctx.seq.fetch_add(1, Ordering::SeqCst) + 1;
                                change.ts = now_ms();
                                let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item: change });
                            }
                        }
                    }
                }
            }
            "rate_limit_event" => {
                if let Some(info) = msg.get("rate_limit_info") {
                    let event_quota = parse_claude_rate_limit(info);
                    let is_rejected =
                        info.get("status").and_then(Value::as_str) == Some("rejected");
                    let quota = {
                        let mut guard = ctx.last_quota.lock().unwrap();
                        let merged = merge_live_rate_limit(guard.as_ref(), event_quota);
                        *guard = Some(merged.clone());
                        merged
                    };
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
                finish_held_text(&mut held, &ctx, &turn_id, &mut shown);
                // A gateway may leave `usage` out, or send null or zeros: the last known context
                // then stays as it is.
                let total = msg.get("usage").map_or(0, |u| ctx.flavor.usage_tokens(u));
                // `total` adds up every call of the turn. For WorkBuddy that is no context size, least of all
                // after a stop, so an unknown size leaves the last known one standing.
                let context_used = last_call_context_used.take().unwrap_or_else(|| {
                    if ctx.flavor == StreamFlavor::Claude {
                        total
                    } else {
                        0
                    }
                });
                if context_used > 0 {
                    let _ = ctx.sink.send(AdapterEvent::UsageUpdated {
                        usage: SessionUsage {
                            context_used,
                            context_window: extract_claude_context_window(&msg),
                            // WorkBuddy always writes 0: it bills credits, not dollars.
                            cost_usd: msg
                                .get("total_cost_usd")
                                .and_then(Value::as_f64)
                                .filter(|_| ctx.flavor == StreamFlavor::Claude),
                            tokens: (total > 0).then_some(total),
                        },
                    });
                }

                let status = if std::mem::take(&mut stop_line_seen) {
                    TurnStatus::Interrupted
                } else {
                    ctx.flavor
                        .turn_status(&msg, ctx.live.is_interrupt_requested())
                };
                let api_error = error_message.take();
                let mut notice = None;
                if status == TurnStatus::Failed {
                    // The CLI reports API and login failures only here (its own error message has no
                    // stream events), so without this the user saw a turn stop with no reason.
                    let mut text = claude_result_error_text(&msg);
                    if text.is_empty() || text.starts_with("error_") {
                        text = api_error.unwrap_or(text);
                    }
                    if !text.is_empty() {
                        let data = turn_failure_data(&text);
                        if data["code"] == "HARNESS_NOT_LOGGED_IN" {
                            ctx.on_auth_error.iter().for_each(|hook| hook());
                        }
                        notice = Some(AdapterEvent::Notice {
                            turn_id: turn_id.clone(),
                            level: NoticeLevel::Error,
                            code: NoticeCode::HarnessError,
                            data: Some(data),
                        });
                    }
                } else {
                    if status == TurnStatus::Completed && context_used > 0 {
                        ctx.on_model_answer.iter().for_each(|hook| hook());
                    }
                    if status == TurnStatus::Completed
                        && let Some(text) = api_error
                    {
                        let item = ctx.item(&turn_id, None, ItemPayload::Assistant { text });
                        let _ = ctx.sink.send(AdapterEvent::ItemCompleted { item });
                    }
                }
                ctx.live.result(ClaudeResult {
                    status,
                    answers: msg
                        .get("user_message_uuids")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(ToString::to_string)
                                .collect()
                        }),
                    self_started: msg.pointer("/origin/kind").and_then(Value::as_str)
                        == Some("task-notification"),
                    notice,
                    cut_short: msg.get("subtype").and_then(Value::as_str)
                        == Some("error_during_execution"),
                });
                shown = ShownText::default();
            }
            _ => {}
        }
    }

    // EOF: fail any pending control calls, then tell the Hub that the process is gone. The channel
    // does not close by itself: the session object holds a sender.
    settle_stderr(&ctx.stderr_buf).await;
    ctx.exited.store(true, Ordering::SeqCst);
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
    if ctx.closing.load(Ordering::SeqCst) {
        return;
    }
    ctx.recently_closed.record(&ctx.native_id);
    ctx.active_sessions.lock().unwrap().remove(&ctx.native_id);
    if !stderr_tail.trim().is_empty() || ctx.live.has_open_turn() {
        let _ = ctx.sink.send(AdapterEvent::Notice {
            turn_id: ctx.live.last_turn().unwrap_or_else(|| "turn_0".to_string()),
            level: NoticeLevel::Error,
            code: NoticeCode::HarnessError,
            data: Some(exit_notice_data(&stderr_tail)),
        });
    }
    let _ = ctx.sink.send(AdapterEvent::Exited {
        reason: exit_reason(&stderr_tail),
    });
}

/// The timeline row of a subagent from one `task_*` frame; `known` is what earlier frames said of
/// it. Shells and other tasks are listed with the background tasks, not here.
fn claude_subagent_item(
    msg: &Value,
    subtype: &str,
    known: Option<(String, Option<String>, i64)>,
    turn_id: &str,
    seq: &AtomicU64,
) -> Option<Item> {
    let str_of = |k: &str| msg.get(k).and_then(Value::as_str);
    let (known_name, known_kind, started_at) =
        known.unwrap_or_else(|| (String::new(), None, now_ms()));
    let kind = str_of("task_type").map(ToString::to_string).or(known_kind);
    if kind.is_some_and(|k| k != "local_agent") {
        return None;
    }
    let status = if subtype == "task_updated" {
        msg.pointer("/patch/status").and_then(Value::as_str)
    } else {
        str_of("status")
    };
    let state = match (subtype, status) {
        (_, Some("failed")) => SubagentState::Failed,
        (_, Some("killed" | "stopped")) => SubagentState::Cancelled,
        (_, Some("completed")) | ("task_notification", _) => SubagentState::Done,
        _ => SubagentState::Running,
    };
    let running = state == SubagentState::Running;
    let agent_id = str_of("task_id").unwrap_or("task").to_string();
    Some(Item {
        id: format!("sub_{agent_id}"),
        turn: turn_id.to_string(),
        seq: seq.fetch_add(1, Ordering::SeqCst) + 1,
        ts: now_ms(),
        status: if running {
            ItemStatus::Running
        } else {
            ItemStatus::Done
        },
        agent: None,
        payload: ItemPayload::Subagent {
            agent_id,
            name: str_of("description")
                .map(ToString::to_string)
                .or(Some(known_name).filter(|n| !n.is_empty()))
                .unwrap_or_else(|| "subagent".to_string()),
            parent: None,
            state,
            summary: str_of("summary").map(ToString::to_string),
            tools: msg
                .pointer("/usage/tool_uses")
                .and_then(Value::as_u64)
                .unwrap_or(0) as u32,
            started_at,
            ended_at: (!running).then(now_ms),
        },
    })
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
        reason: None,
    }
}

/// Outcome of one zero-prompt `get_usage` probe.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ClaudeUsageProbe {
    /// Plan and/or windows reported by the CLI.
    Quota(Box<Quota>),
    /// The CLI answered but has no plan windows; the reason code goes to `Quota.reason`.
    NoWindows(&'static str),
    /// The CLI could not be asked (spawn failure, timeout, unknown control request).
    Failed,
}

/// Spawns the CLI in stream-json mode, sends `initialize` + `get_usage` control requests and
/// closes it again. Sends no prompt and reads no credential file: the CLI uses its own sign-in.
async fn probe_claude_usage(exe: &Path, cwd: &Path, env: &LoginEnv) -> ClaudeUsageProbe {
    let mut cmd = Command::new(exe);
    cmd.args([
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--permission-prompt-tool",
        "stdio",
        "--no-session-persistence",
    ])
    .current_dir(cwd)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    let Ok(mut child) = cmd.spawn() else {
        return ClaudeUsageProbe::Failed;
    };
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        let _ = child.kill().await;
        return ClaudeUsageProbe::Failed;
    };
    let init_id = make_id("ctl_usage_init");
    let usage_id = make_id("ctl_usage");
    for frame in [
        json!({ "type": "control_request", "request_id": init_id, "request": { "subtype": "initialize" } }),
        json!({ "type": "control_request", "request_id": usage_id, "request": { "subtype": "get_usage" } }),
    ] {
        if write_ndjson_line(&mut stdin, &frame).await.is_err() {
            let _ = child.kill().await;
            return ClaudeUsageProbe::Failed;
        }
    }
    let mut reader = LineReader::new(stdout);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let mut account: Option<Value> = None;
        while let Ok(Some(line)) = reader.next_line().await {
            let Ok(msg) = serde_json::from_str::<Value>(line.trim()) else {
                continue;
            };
            if msg.get("type").and_then(Value::as_str) != Some("control_response") {
                continue;
            }
            let Some(resp) = msg.get("response") else {
                continue;
            };
            let rid = resp.get("request_id").and_then(Value::as_str);
            if rid == Some(init_id.as_str()) {
                account = resp.pointer("/response/account").cloned();
            } else if rid == Some(usage_id.as_str()) {
                if resp.get("subtype").and_then(Value::as_str) != Some("success") {
                    return ClaudeUsageProbe::Failed;
                }
                let body = resp.get("response").cloned().unwrap_or(Value::Null);
                return parse_claude_get_usage(&body, account.as_ref(), now_ms());
            }
        }
        ClaudeUsageProbe::Failed
    })
    .await
    .unwrap_or(ClaudeUsageProbe::Failed);
    finish_helper_process(Some(stdin), child, HELPER_EXIT_GRACE).await;
    outcome
}

/// Parses a `get_usage` control response (Claude Code 2.1.x `/usage` data) into a quota.
/// `account` is the `initialize` response's `account` object (`tokenSource`, `apiKeySource`), used
/// only to tell "not signed in" from "signed in with an API key".
pub(crate) fn parse_claude_get_usage(
    body: &Value,
    account: Option<&Value>,
    now: i64,
) -> ClaudeUsageProbe {
    let plan = body
        .get("subscription_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let mut windows = Vec::new();
    if let Some(rl) = body.get("rate_limits").filter(|v| v.is_object()) {
        let fixed: [(&str, QuotaWindowKind, Option<&str>); 4] = [
            ("five_hour", QuotaWindowKind::FiveHours, None),
            ("seven_day", QuotaWindowKind::Week, None),
            ("seven_day_opus", QuotaWindowKind::Week, Some("Opus")),
            ("seven_day_sonnet", QuotaWindowKind::Week, Some("Sonnet")),
        ];
        for (key, kind, label) in fixed {
            if let Some(w) = rl.get(key).and_then(|w| usage_window(w, kind, label)) {
                windows.push(w);
            }
        }
        if let Some(arr) = rl.get("model_scoped").and_then(Value::as_array) {
            for m in arr {
                let label = m
                    .get("display_name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(w) = usage_window(m, QuotaWindowKind::Week, label) {
                    windows.push(w);
                }
            }
        }
    }
    if windows.is_empty() && plan.is_none() {
        let token_source = account
            .and_then(|a| a.get("tokenSource"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let api_key_source = account
            .and_then(|a| a.get("apiKeySource"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let signed_out = (token_source.is_empty() || token_source == "none")
            && (api_key_source.is_empty() || api_key_source == "none");
        return ClaudeUsageProbe::NoWindows(if signed_out {
            "not_logged_in"
        } else {
            "no_plan_limits"
        });
    }
    let limited = windows
        .iter()
        .filter(|w| w.used_percent >= 100.0)
        .map(|w| w.resets_at)
        .max()
        .map(|resets_at| QuotaLimited { resets_at });
    let reason = windows.is_empty().then(|| "no_plan_limits".to_string());
    ClaudeUsageProbe::Quota(Box::new(Quota {
        harness: HarnessId::Claude,
        plan,
        updated_at: now,
        windows,
        usage: None,
        state: QuotaState::Ok,
        limited,
        reason,
    }))
}

fn usage_window(w: &Value, kind: QuotaWindowKind, label: Option<&str>) -> Option<QuotaWindow> {
    let used = w.get("utilization").and_then(Value::as_f64)?;
    let resets_at = w
        .get("resets_at")
        .and_then(Value::as_str)
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|d| d.timestamp_millis());
    Some(QuotaWindow {
        kind,
        label: label.map(ToString::to_string),
        used_percent: used.clamp(0.0, 100.0),
        resets_at,
    })
}

/// A fresh probe wins, but keeps a newer `limited` flag seen live on a running turn.
fn merge_probe_with_live(mut probe: Quota, live: Option<&Quota>) -> Quota {
    if probe.limited.is_none()
        && let Some(prev) = live
        && let Some(ref lim) = prev.limited
        && lim.resets_at.is_some_and(|r| r > probe.updated_at)
    {
        probe.limited = Some(lim.clone());
    }
    probe
}

/// A live `rate_limit_event` carries one window: update that window in the last known quota
/// (keeping the plan and the other windows) instead of replacing the whole quota.
fn merge_live_rate_limit(prev: Option<&Quota>, event: Quota) -> Quota {
    let Some(prev) = prev.filter(|p| !p.windows.is_empty()) else {
        return event;
    };
    let mut merged = prev.clone();
    for w in event.windows {
        match merged
            .windows
            .iter_mut()
            .find(|x| x.kind == w.kind && x.label == w.label)
        {
            Some(slot) => *slot = w,
            None => merged.windows.push(w),
        }
    }
    merged.updated_at = event.updated_at;
    merged.limited = event.limited;
    merged.state = QuotaState::Ok;
    merged.reason = None;
    merged
}

fn claude_entry_ts_ms(v: &Value) -> Option<i64> {
    let ty = v.get("type").and_then(Value::as_str)?;
    if ty != "user" && ty != "assistant" {
        return None;
    }
    v.get("timestamp")
        .and_then(Value::as_str)
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.timestamp_millis())
}

/// Time of the last user/assistant line, read from the last 256 KB of a plain JSONL file.
fn last_conversation_ts_ms(path: &Path) -> Option<i64> {
    use std::io::{Read, Seek, SeekFrom};
    if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"))
    {
        return None;
    }
    const TAIL: u64 = 256 * 1024;
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(TAIL);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    f.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let mut lines = text.lines();
    if start > 0 {
        lines.next(); // first line may be cut in half
    }
    lines
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| claude_entry_ts_ms(&v))
        .max()
}

#[derive(Debug, Clone, Default)]
struct ClaudeUserDefaults {
    model: Option<String>,
    effort: Option<String>,
    fast: Option<bool>,
    mode: Option<String>,
}

/// Reads ONLY non-secret model/effort/fastMode/permission-mode defaults from `~/.claude/settings.json`.
/// Explicitly ignores `env`, `apiKeyHelper`, and any credential/hook fields.
fn read_claude_user_defaults(config_dir: Option<&Path>) -> ClaudeUserDefaults {
    let mut out = ClaudeUserDefaults::default();
    let Some(path) = config_dir.map(|d| d.join("settings.json")) else {
        return out;
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return out;
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return out;
    };
    if let Some(m) = val
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.model = Some(m.to_string());
    }
    if let Some(e) = val
        .get("effortLevel")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.effort = Some(e.to_string());
    }
    if let Some(f) = val.get("fastMode").and_then(Value::as_bool) {
        out.fast = Some(f);
    }
    if let Some(pm) = val
        .pointer("/permissions/defaultMode")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.mode = Some(pm.to_string());
    }
    out
}

fn claude_valid_model_id(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty()
        || s == "<synthetic>"
        || s.eq_ignore_ascii_case("unknown")
        || s.eq_ignore_ascii_case("none")
    {
        return None;
    }
    Some(s.to_string())
}

fn claude_entry_model(v: &Value) -> Option<String> {
    if v.get("type").and_then(Value::as_str) != Some("assistant") {
        return None;
    }
    v.pointer("/message/model")
        .and_then(Value::as_str)
        .and_then(claude_valid_model_id)
}

fn claude_session_tail_config(path: &Path, defaults: &ClaudeUserDefaults) -> Option<SessionConfig> {
    use std::io::{Read, Seek, SeekFrom};
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;
    let mut mode_raw: Option<String> = None;

    let is_zst = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"));
    if !is_zst
        && let Ok(mut f) = std::fs::File::open(path)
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
                    if !line.contains("\"model\"")
                        && !line.contains("\"permissionMode\"")
                        && !line.contains("\"effortLevel\"")
                    {
                        continue;
                    }
                    let Ok(v) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    if model.is_none() {
                        model = claude_entry_model(&v);
                    }
                    if effort.is_none()
                        && let Some(e) = v
                            .get("effortLevel")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    {
                        effort = Some(e.to_string());
                    }
                    if mode_raw.is_none()
                        && let Some(m) = v
                            .get("permissionMode")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    {
                        mode_raw = Some(m.to_string());
                    }
                    if model.is_some() && effort.is_some() && mode_raw.is_some() {
                        break;
                    }
                }
            }
        }
    }

    // The mode is written with the user's messages: a long turn leaves none in the tail.
    if (model.is_none() || mode_raw.is_none())
        && let Ok(head) = read_jsonl_or_zstd_head(path, 128)
    {
        for v in head.iter().rev() {
            if model.is_none() {
                model = claude_entry_model(v);
            }
            if mode_raw.is_none()
                && let Some(m) = v
                    .get("permissionMode")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                mode_raw = Some(m.to_string());
            }
            if model.is_some() && mode_raw.is_some() {
                break;
            }
        }
    }

    let final_model = model.or_else(|| defaults.model.clone());
    let final_effort = effort.or_else(|| defaults.effort.clone());
    let (mode, norm) = match mode_raw.as_deref().or(defaults.mode.as_deref()) {
        Some(m) => {
            let (id, n) = map_claude_mode(m);
            (id.to_string(), n)
        }
        None => ("acceptEdits".to_string(), NormMode::AutoEdit),
    };
    if final_model.is_none()
        && final_effort.is_none()
        && defaults.fast.is_none()
        && mode_raw.is_none()
    {
        return None;
    }
    Some(SessionConfig {
        model: final_model,
        effort: final_effort,
        mode,
        norm,
        fast: defaults.fast,
    })
}

/// Claude's own ids and aliases, also as other clouds write them (`us.anthropic.claude-…`).
fn is_claude_model(id: &str) -> bool {
    let id = id.to_ascii_lowercase();
    ["claude", "opus", "sonnet", "haiku", "fable"]
        .iter()
        .any(|name| id.contains(name))
}

fn format_claude_model_label(id: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    let tokens: Vec<&str> = id.split('-').filter(|t| !t.is_empty()).collect();
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens[i];
        // Skip trailing 8-digit date stamp
        if tok.len() == 8 && tok.chars().all(|c| c.is_ascii_digit()) {
            i += 1;
            continue;
        }
        // Merge consecutive single/double-digit version tokens like "5", "5" -> "5.5"
        if tok.len() <= 2
            && tok.chars().all(|c| c.is_ascii_digit())
            && i + 1 < tokens.len()
            && tokens[i + 1].len() <= 2
            && tokens[i + 1].chars().all(|c| c.is_ascii_digit())
        {
            parts.push(format!("{}.{}", tok, tokens[i + 1]));
            i += 2;
            continue;
        }
        let mut chars = tok.chars();
        if let Some(first) = chars.next() {
            parts.push(format!("{}{}", first.to_ascii_uppercase(), chars.as_str()));
        }
        i += 1;
    }
    if parts.is_empty() {
        id.to_string()
    } else {
        parts.join(" ")
    }
}

fn merge_claude_observed_models(
    mut models: Vec<ModelInfo>,
    config_dir: Option<&Path>,
) -> Vec<ModelInfo> {
    let defaults = read_claude_user_defaults(config_dir);
    let mut observed: Vec<String> = Vec::new();
    if let Some(ref def_m) = defaults.model
        && let Some(clean) = claude_valid_model_id(def_m)
    {
        observed.push(clean);
    }

    // Scan up to 24 newest local Claude session JSONL files to include models actually used on this computer
    if let Some(root) = config_dir.map(|d| d.join("projects"))
        && let Ok(entries) = std::fs::read_dir(&root)
    {
        let mut files = Vec::new();
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if name.starts_with("-private-var-folders-")
                    || name.starts_with("-var-folders-")
                    || name.starts_with("-tmp-")
                {
                    continue;
                }
                collect_jsonl_in_dir(&p, &mut files);
            }
        }
        let mut dated: Vec<(i64, PathBuf)> =
            files.into_iter().map(|p| (file_mtime_ms(&p), p)).collect();
        dated.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));
        for (_, path) in dated.into_iter().take(24) {
            if let Some(cfg) = claude_session_tail_config(&path, &ClaudeUserDefaults::default())
                && let Some(m) = cfg.model
                && !observed.iter().any(|x| x == &m)
            {
                observed.push(m);
            }
        }
    }

    let mut prepended = Vec::new();
    for m_id in observed {
        if let Some(pos) = models.iter().position(|x| x.id == m_id) {
            if let Some(ref def_eff) = defaults.effort
                && defaults.model.as_deref() == Some(m_id.as_str())
            {
                if !models[pos].efforts.is_empty() && !models[pos].efforts.contains(def_eff) {
                    models[pos].efforts.push(def_eff.clone());
                }
                models[pos].default_effort = Some(def_eff.clone());
            }
            continue;
        }
        // Another provider's model behind a gateway: nothing is known about its efforts.
        if !is_claude_model(&m_id) {
            prepended.push(ModelInfo {
                id: m_id.clone(),
                label: m_id,
                efforts: Vec::new(),
                default_effort: None,
                fast: Some(false),
                images: None,
            });
            continue;
        }
        let default_effort = defaults
            .effort
            .clone()
            .unwrap_or_else(|| "high".to_string());
        prepended.push(ModelInfo {
            id: m_id.clone(),
            label: format_claude_model_label(&m_id),
            efforts: vec![
                "low".into(),
                "medium".into(),
                "high".into(),
                "xhigh".into(),
                "max".into(),
            ],
            default_effort: Some(default_effort),
            fast: Some(true),
            images: Some(true),
        });
    }
    prepended.extend(models);
    // Keep user's explicit settings.json default model at index 0 if present
    if let Some(ref def_m) = defaults.model
        && let Some(pos) = prepended.iter().position(|x| x.id == *def_m)
        && pos > 0
    {
        let picked = prepended.remove(pos);
        prepended.insert(0, picked);
    }
    prepended
}

#[cfg(test)]
fn parse_claude_session_meta(path: &Path) -> Option<NativeSessionMeta> {
    parse_claude_session_meta_with_defaults(path, &ClaudeUserDefaults::default())
}

fn parse_claude_session_meta_with_defaults(
    path: &Path,
    defaults: &ClaudeUserDefaults,
) -> Option<NativeSessionMeta> {
    let native_id = path.file_stem()?.to_str()?.to_string();
    let entries = read_jsonl_or_zstd_head(path, 128).ok()?;
    let mut cwd = None;
    let mut custom_title = None;
    let mut summary_title = None;
    let mut first_user_title = None;
    let mut turns = 0u32;
    let mut app = None;

    for v in &entries {
        if app.is_none()
            && let Some(e) = v.get("entrypoint").and_then(Value::as_str)
        {
            app = Some(if e.contains("desktop") {
                hub_proto::HarnessApp::Desktop
            } else {
                hub_proto::HarnessApp::Cli
            });
        }
        if cwd.is_none()
            && let Some(c) = v.get("cwd").and_then(Value::as_str)
        {
            cwd = Some(PathBuf::from(c));
        }
        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
        if ty == "custom-title"
            && let Some(t) = v
                .get("customTitle")
                .or_else(|| v.get("title"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            custom_title = Some(t.to_string());
        } else if ty == "summary"
            && let Some(s) = v
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            summary_title = Some(s.to_string());
        } else if ty == "user"
            && v.get("isMeta").and_then(Value::as_bool) != Some(true)
            && let Some(txt) = extract_claude_user_text(v).filter(|s| !s.trim().is_empty())
        {
            turns += 1;
            if first_user_title.is_none() {
                first_user_title = Some(txt.trim().chars().take(60).collect());
            }
        }
    }

    let title = custom_title.or(summary_title).or(first_user_title);
    let mtime_ms = file_mtime_ms(path);
    let created_at = entries
        .iter()
        .find_map(claude_entry_ts_ms)
        .unwrap_or(mtime_ms);
    // Claude Code appends bookkeeping lines (cost/usage summaries) when it shuts down, which bumps the
    // file mtime of sessions nobody touched. Use the last user/assistant entry's own time instead.
    let updated_at = last_conversation_ts_ms(path)
        .unwrap_or(mtime_ms)
        .max(created_at);

    // A long conversation may have switched model or permission mode since its first lines.
    let config = claude_session_tail_config(path, defaults).unwrap_or_else(|| SessionConfig {
        model: None,
        effort: None,
        mode: "acceptEdits".to_string(),
        norm: NormMode::AutoEdit,
        fast: None,
    });

    Some(NativeSessionMeta {
        native_id,
        cwd: cwd.unwrap_or_else(|| PathBuf::from(".")),
        title,
        created_at,
        updated_at,
        turn_count: turns,
        config,
        archived: false,
        app,
    })
}

pub fn parse_claude_history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let items = parse_claude_file_to_items(path, native_id, None)?;
    Ok(merge_subagent_items(
        items,
        parse_claude_subagent_items(path, native_id),
    ))
}

/// Puts what subagents did where it happened in the conversation. Behind it, the newest page of a
/// conversation held nothing but old subagent steps.
fn merge_subagent_items(main: Vec<Item>, sub_items: Vec<Item>) -> Vec<Item> {
    let mut last_ts = 0;
    let mut subs: Vec<(i64, Item)> = sub_items
        .into_iter()
        .map(|it| {
            if it.ts > 0 {
                last_ts = it.ts;
            }
            (last_ts, it)
        })
        .collect();
    subs.sort_by_key(|(ts, _)| *ts);
    let mut subs = subs.into_iter().peekable();
    let mut out: Vec<Item> = Vec::with_capacity(main.len() + subs.len());
    for it in main {
        while let Some((_, sub)) = subs.next_if(|(ts, _)| !out.is_empty() && it.ts > *ts) {
            out.push(sub);
        }
        out.push(it);
    }
    out.extend(subs.map(|(_, sub)| sub));
    for (seq, it) in (1u64..).zip(out.iter_mut()) {
        it.seq = seq;
    }
    out
}

fn parse_claude_subagent_items(session_jsonl: &Path, native_id: &str) -> Vec<Item> {
    let mut out = Vec::new();
    for file in claude_subagent_files(session_jsonl, native_id) {
        let Some(stem) = file.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let agent_id = stem.to_string();
        let scope = format!("{native_id}:{agent_id}");
        let Ok(sub_items) = parse_claude_file_to_items(&file, &scope, Some(&agent_id)) else {
            continue;
        };
        let tool_count = sub_items
            .iter()
            .filter(|it| matches!(it.payload, ItemPayload::Tool { .. }))
            .count() as u32;
        let first_ts = sub_items.first().map(|it| it.ts);
        let prompt = sub_items.iter().find_map(|it| match &it.payload {
            ItemPayload::User { text, .. } if !text.trim().is_empty() => {
                Some(text.trim().chars().take(400).collect::<String>())
            }
            _ => None,
        });
        out.push(claude_subagent_summary_item(
            native_id, &agent_id, &file, tool_count, first_ts, prompt,
        ));
        out.extend(sub_items);
    }
    out
}

/// The summary row for one subagent transcript (`agent-<id>.jsonl`).
fn claude_subagent_summary_item(
    native_id: &str,
    agent_id: &str,
    file: &Path,
    tool_count: u32,
    first_ts: Option<i64>,
    prompt: Option<String>,
) -> Item {
    let ts = file_mtime_ms(file);
    let started_at = first_ts.unwrap_or(ts);
    let (name, agent_type) = claude_subagent_meta(&file.with_extension("meta.json"));
    Item {
        id: stable_id("cld_sub", &format!("{native_id}:{agent_id}")),
        turn: "turn_1".to_string(),
        seq: 0,
        ts,
        status: ItemStatus::Done,
        agent: None,
        payload: ItemPayload::Subagent {
            agent_id: agent_id.to_string(),
            name: match (name, agent_type) {
                (Some(n), Some(t)) => format!("{n} ({t})"),
                (Some(n), None) => n,
                (None, Some(t)) => format!("{t} {agent_id}"),
                (None, None) => agent_id.to_string(),
            },
            parent: None,
            state: SubagentState::Done,
            summary: prompt,
            tools: tool_count,
            started_at,
            ended_at: Some(ts),
        },
    }
}

/// `agent-*.jsonl` files under `<project>/<native_id>/subagents/`, sorted.
fn claude_subagent_files(session_jsonl: &Path, native_id: &str) -> Vec<PathBuf> {
    let Some(parent) = session_jsonl.parent() else {
        return Vec::new();
    };
    let Ok(rd) = std::fs::read_dir(parent.join(native_id).join("subagents")) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = rd
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && p.extension().and_then(|s| s.to_str()) == Some("jsonl")
                && p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|n| n.starts_with("agent-"))
        })
        .collect();
    files.sort();
    files
}

/// Collects item versions read in one poll, keeping one (the latest) per id in first-seen order.
#[derive(Default)]
struct PollBatch {
    items: Vec<Item>,
    pos: HashMap<String, usize>,
}

impl PollBatch {
    fn take(&mut self, item: Item) {
        match self.pos.get(&item.id) {
            Some(&i) => self.items[i] = item,
            None => {
                self.pos.insert(item.id.clone(), self.items.len());
                self.items.push(item);
            }
        }
    }
}

/// Incremental tail of one subagent transcript.
struct ClaudeSubagentTail {
    agent_id: String,
    file: PathBuf,
    cursor: IncrementalJsonlCursor,
    parser: ClaudeEntriesParser,
}

/// Spectate state for one Claude transcript and its subagents (C04). Each file keeps its own
/// byte offset and incomplete trailing line (in the cursor) and parser state; only a replaced or
/// truncated file is parsed again from the start. Subagent files are tailed the same way rather
/// than re-read in full whenever the main transcript changes.
pub(crate) struct ClaudeTranscriptWatch {
    path: PathBuf,
    native_id: String,
    cursor: IncrementalJsonlCursor,
    parser: ClaudeEntriesParser,
    subagents: BTreeMap<PathBuf, ClaudeSubagentTail>,
    emitter: WatchEmitter,
    primed: bool,
}

impl ClaudeTranscriptWatch {
    pub(crate) fn new(path: PathBuf, native_id: &str) -> Self {
        Self {
            cursor: IncrementalJsonlCursor::new(path.clone()),
            path,
            native_id: native_id.to_string(),
            parser: ClaudeEntriesParser::new(native_id, None),
            subagents: BTreeMap::new(),
            emitter: WatchEmitter::new(),
            primed: false,
        }
    }

    /// Reads only what was appended since the last poll and returns the events to push.
    pub(crate) fn poll(&mut self) -> Vec<AdapterEvent> {
        let mut batch = PollBatch::default();
        let first = !self.primed;
        self.primed = true;
        // Opening an idle session: a call left without a result is not still running.
        let idle = first && !is_file_recently_modified(&self.path, EXTERNAL_ACTIVITY_WINDOW);

        if let Ok((values, was_reset)) = self.cursor.poll_new_values() {
            if was_reset {
                self.parser = ClaudeEntriesParser::new(&self.native_id, None);
                self.subagents.clear();
                self.emitter.clear();
            }
            for v in &values {
                for change in self.parser.push(v) {
                    batch.take(change.into_item());
                }
            }
        }
        if idle {
            for item in self.parser.close_open_tools(ItemStatus::Done) {
                batch.take(item);
            }
        }

        for file in claude_subagent_files(&self.path, &self.native_id) {
            if !self.subagents.contains_key(&file) {
                let Some(agent_id) = file.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                let agent_id = agent_id.to_string();
                let scope = format!("{}:{agent_id}", self.native_id);
                self.subagents.insert(
                    file.clone(),
                    ClaudeSubagentTail {
                        parser: ClaudeEntriesParser::new(&scope, Some(&agent_id)),
                        cursor: IncrementalJsonlCursor::new(file.clone()),
                        agent_id,
                        file: file.clone(),
                    },
                );
            }
            let Some(tail) = self.subagents.get_mut(&file) else {
                continue;
            };
            let Ok((values, was_reset)) = tail.cursor.poll_new_values() else {
                continue;
            };
            if was_reset {
                let scope = format!("{}:{}", self.native_id, tail.agent_id);
                tail.parser = ClaudeEntriesParser::new(&scope, Some(&tail.agent_id));
            }
            let mut sub = PollBatch::default();
            for v in &values {
                for change in tail.parser.push(v) {
                    sub.take(change.into_item());
                }
            }
            if first && !is_file_recently_modified(&tail.file, EXTERNAL_ACTIVITY_WINDOW) {
                for item in tail.parser.close_open_tools(ItemStatus::Done) {
                    sub.take(item);
                }
            }
            if values.is_empty() && !was_reset && sub.items.is_empty() {
                continue;
            }
            batch.take(claude_subagent_summary_item(
                &self.native_id,
                &tail.agent_id,
                &tail.file,
                tail.parser.tool_count,
                tail.parser.first_ts,
                tail.parser.first_prompt.clone(),
            ));
            for item in sub.items {
                batch.take(item);
            }
        }

        batch
            .items
            .into_iter()
            .filter_map(|item| self.emitter.event_for(item))
            .collect()
    }
}

/// `(description, agentType)` from a subagent's `agent-<id>.meta.json`, when present.
fn claude_subagent_meta(path: &Path) -> (Option<String>, Option<String>) {
    let Some(v) = std::fs::read(path)
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
    else {
        return (None, None);
    };
    let get = |k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    };
    (get("description"), get("agentType"))
}

/// History view of a Claude transcript. A tool call whose result never arrived is shown as done.
/// Reads line by line: the parsed lines of a long transcript take many times the file's size.
fn parse_claude_file_to_items(
    path: &Path,
    native_id: &str,
    agent_scope: Option<&str>,
) -> AdapterResult<Vec<Item>> {
    let mut parser = ClaudeEntriesParser::new(native_id, agent_scope);
    let mut items: Vec<Item> = Vec::new();
    let mut pos_by_id: HashMap<String, usize> = HashMap::new();
    let mut apply = |items: &mut Vec<Item>, change: ClaudeChange| match change {
        ClaudeChange::New(item) => {
            if matches!(item.payload, ItemPayload::Tool { .. }) {
                pos_by_id.insert(item.id.clone(), items.len());
            }
            items.push(item);
        }
        ClaudeChange::Updated(item) => {
            if let Some(&i) = pos_by_id.get(&item.id) {
                items[i] = item;
            }
        }
    };
    for_each_jsonl_or_zstd(path, |v| {
        for change in parser.push(&v) {
            apply(&mut items, change);
        }
    })?;
    for item in parser.close_open_tools(ItemStatus::Done) {
        apply(&mut items, ClaudeChange::Updated(item));
    }
    Ok(items)
}

/// What one transcript line did to the timeline.
#[derive(Debug, Clone, PartialEq)]
enum ClaudeChange {
    New(Item),
    /// A later version of a tool call already reported (its result, failure or end).
    Updated(Item),
}

impl ClaudeChange {
    fn into_item(self) -> Item {
        match self {
            ClaudeChange::New(i) | ClaudeChange::Updated(i) => i,
        }
    }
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

/// Incremental Claude transcript parser (C04): keeps counters and the tool calls still waiting
/// for a result, never the lines themselves. Any chunking of the same transcript yields the same
/// items as a whole-file parse.
struct ClaudeEntriesParser {
    native_id: String,
    agent_scope: Option<String>,
    idx: usize,
    seq: u64,
    turn_idx: u32,
    // 条目时间取记录行自带的 timestamp（缺失时沿用上一行），同一份记录每次解析结果一致。
    last_ts: i64,
    /// Tool calls without a result yet, by `tool_use_id` (B14).
    open_tools: HashMap<String, Item>,
    /// Calls closed without a result; a late result still lands on them.
    settled_tools: HashMap<String, Item>,
    /// Tool calls seen so far (for the subagent summary row).
    tool_count: u32,
    first_ts: Option<i64>,
    first_prompt: Option<String>,
}

impl ClaudeEntriesParser {
    fn new(native_id: &str, agent_scope: Option<&str>) -> Self {
        Self {
            native_id: native_id.to_string(),
            agent_scope: agent_scope.map(ToString::to_string),
            idx: 0,
            seq: 0,
            turn_idx: 0,
            last_ts: 0,
            open_tools: HashMap::new(),
            settled_tools: HashMap::new(),
            tool_count: 0,
            first_ts: None,
            first_prompt: None,
        }
    }

    /// Ends every call still waiting for a result and returns their final versions.
    fn close_open_tools(&mut self, status: ItemStatus) -> Vec<Item> {
        let mut closed: Vec<Item> = Vec::with_capacity(self.open_tools.len());
        for (use_id, mut item) in self.open_tools.drain() {
            item.status = status;
            remember_settled(&mut self.settled_tools, use_id, item.clone());
            closed.push(item);
        }
        closed.sort_by_key(|i| i.seq);
        closed
    }

    fn note(&mut self, change: &ClaudeChange) {
        if let ClaudeChange::New(item) = change {
            self.first_ts.get_or_insert(item.ts);
            match &item.payload {
                ItemPayload::Tool { .. } => self.tool_count += 1,
                ItemPayload::User { text, .. }
                    if self.first_prompt.is_none() && !text.trim().is_empty() =>
                {
                    self.first_prompt = Some(text.trim().chars().take(400).collect());
                }
                _ => {}
            }
        }
    }

    fn push(&mut self, v: &Value) -> Vec<ClaudeChange> {
        let mut changes = Vec::new();
        self.push_entry(v, &mut changes);
        for c in &changes {
            self.note(c);
        }
        changes
    }

    fn push_entry(&mut self, v: &Value, changes: &mut Vec<ClaudeChange>) {
        let idx = self.idx;
        self.idx += 1;
        let native_id = self.native_id.clone();
        // Skip internal Claude meta entries (`isMeta: true`, P3-04)
        if v.get("isMeta").and_then(Value::as_bool) == Some(true) {
            return;
        }
        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(line_ts) = v
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        {
            self.last_ts = line_ts.timestamp_millis();
        }
        let ts = self.last_ts;
        let parent_agent = self.agent_scope.clone().or_else(|| {
            v.get("parent_tool_use_id")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        });

        match ty {
            "user" => {
                // First attach any `tool_result` blocks to their matching `tool_use` items (P3-04)
                if let Some(arr) = v
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    for block in arr {
                        if block.get("type").and_then(Value::as_str) == Some("tool_result")
                            && let Some(use_id) = block.get("tool_use_id").and_then(Value::as_str)
                            && let Some(mut tool_item) = self
                                .open_tools
                                .remove(use_id)
                                .or_else(|| self.settled_tools.remove(use_id))
                        {
                            apply_claude_tool_result(&mut tool_item, block);
                            changes.push(ClaudeChange::Updated(tool_item));
                        }
                    }
                }
                if let Some(text) = extract_claude_user_text(v)
                    && !text.is_empty()
                {
                    // A new prompt: calls the previous turn left without a result are over.
                    changes.extend(
                        self.close_open_tools(ItemStatus::Done)
                            .into_iter()
                            .map(ClaudeChange::Updated),
                    );
                    self.turn_idx += 1;
                    self.seq += 1;
                    changes.push(ClaudeChange::New(Item {
                        id: stable_id("cld", &format!("{native_id}:{idx}:u")),
                        turn: format!("turn_{}", self.turn_idx),
                        seq: self.seq,
                        ts,
                        status: ItemStatus::Done,
                        agent: parent_agent,
                        payload: ItemPayload::User {
                            text,
                            attachments: Vec::new(),
                            refs: Vec::new(),
                            via: UserVia::Desktop,
                            device: None,
                        },
                    }));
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
                                    self.seq += 1;
                                    changes.push(ClaudeChange::New(Item {
                                        id: stable_id("cld", &format!("{native_id}:{idx}:{bidx}")),
                                        turn: format!("turn_{}", self.turn_idx.max(1)),
                                        seq: self.seq,
                                        ts,
                                        status: ItemStatus::Done,
                                        agent: parent_agent.clone(),
                                        payload: ItemPayload::Assistant {
                                            text: text.to_string(),
                                        },
                                    }));
                                }
                            }
                            "thinking" => {
                                let text =
                                    block.get("thinking").and_then(Value::as_str).unwrap_or("");
                                if !text.is_empty() {
                                    self.seq += 1;
                                    changes.push(ClaudeChange::New(Item {
                                        id: stable_id("cld", &format!("{native_id}:{idx}:{bidx}")),
                                        turn: format!("turn_{}", self.turn_idx.max(1)),
                                        seq: self.seq,
                                        ts,
                                        status: ItemStatus::Done,
                                        agent: parent_agent.clone(),
                                        payload: ItemPayload::Reasoning {
                                            text: text.to_string(),
                                        },
                                    }));
                                }
                            }
                            "tool_use" => {
                                let use_id = block
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .map(ToString::to_string);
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
                                self.seq += 1;
                                let item = Item {
                                    id: use_id.clone().unwrap_or_else(|| {
                                        stable_id("cld", &format!("{native_id}:{idx}:{bidx}"))
                                    }),
                                    turn: format!("turn_{}", self.turn_idx.max(1)),
                                    seq: self.seq,
                                    ts,
                                    // Started; its `tool_result` (or the turn's end) settles it.
                                    status: if use_id.is_some() {
                                        ItemStatus::Running
                                    } else {
                                        ItemStatus::Done
                                    },
                                    agent: parent_agent.clone(),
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
                                if let Some(uid) = use_id {
                                    self.open_tools.insert(uid, item.clone());
                                }
                                changes.push(ClaudeChange::New(item));
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

/// Settles a tool call from its `tool_result` block: failed when `is_error`, text capped,
/// screenshots split into `images` references (B15).
fn apply_claude_tool_result(item: &mut Item, block: &Value) {
    let mut split = block
        .get("content")
        .map(split_tool_result)
        .unwrap_or_default();
    if block.get("is_error").and_then(Value::as_bool) == Some(true) {
        split.is_error = true;
    }
    item.status = if split.is_error {
        ItemStatus::Failed
    } else {
        ItemStatus::Done
    };
    if let ItemPayload::Tool { output, images, .. } = &mut item.payload {
        *output = split.output;
        *images = split.images;
    }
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

pub(crate) fn make_uuid_v4() -> String {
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

#[cfg(test)]
mod session_time_tests {
    use super::*;

    fn step(id: &str, ts: i64, turn: &str, agent: Option<&str>) -> Item {
        let mut it: Item = serde_json::from_value(json!({
            "id": id, "turn": turn, "seq": 0, "ts": ts, "status": "done", "kind": "assistant", "text": id
        }))
        .unwrap();
        it.agent = agent.map(ToString::to_string);
        it
    }

    #[test]
    fn subagent_steps_sit_where_they_happened() {
        let main = vec![
            step("ask", 10, "turn_1", None),
            step("start", 20, "turn_1", None),
            step("later", 90, "turn_2", None),
        ];
        let subs = vec![
            step("b1", 40, "turn_1", Some("b")),
            step("b2", 0, "turn_1", Some("b")),
            step("a1", 30, "turn_1", Some("a")),
            step("c1", 95, "turn_1", Some("c")),
        ];
        let out = merge_subagent_items(main, subs);
        let ids: Vec<&str> = out.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, ["ask", "start", "a1", "b1", "b2", "later", "c1"]);
        assert!(out.iter().map(|i| i.seq).eq(1..=7));
    }

    #[test]
    fn a_listed_session_shows_the_model_and_app_it_uses_now() {
        let dir = std::env::temp_dir().join(format!("rdhub-claude-tail-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("21111111-2222-3333-4444-555555555555.jsonl");
        let line = |model: &str| {
            format!(
                "{{\"type\":\"assistant\",\"entrypoint\":\"claude-desktop\",\"timestamp\":\"2026-11-27T12:00:05.000Z\",\"message\":{{\"role\":\"assistant\",\"model\":\"{model}\",\"content\":[]}}}}\n"
            )
        };
        std::fs::write(&p, line("claude-fable-5-2") + &line("claude-opus-5-6")).unwrap();
        let meta = parse_claude_session_meta(&p).unwrap();
        assert_eq!(meta.config.model.as_deref(), Some("claude-opus-5-6"));
        assert_eq!(meta.app, Some(hub_proto::HarnessApp::Desktop));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_long_turn_does_not_hide_the_mode_of_a_session() {
        let dir = std::env::temp_dir().join(format!("rdhub-claude-mode-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("31111111-2222-3333-4444-555555555555.jsonl");
        let user = "{\"type\":\"user\",\"permissionMode\":\"plan\",\"cwd\":\"/tmp\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n";
        let filler = format!(
            "{{\"type\":\"assistant\",\"message\":{{\"role\":\"assistant\",\"model\":\"claude-opus-5-6\",\"content\":[{{\"type\":\"text\",\"text\":\"{}\"}}]}}}}\n",
            "x".repeat(300 * 1024)
        );
        std::fs::write(&p, format!("{user}{filler}{filler}")).unwrap();
        let defaults = ClaudeUserDefaults {
            mode: Some("bypassPermissions".into()),
            ..Default::default()
        };
        let config = claude_session_tail_config(&p, &defaults).unwrap();
        assert_eq!(config.norm, NormMode::Plan);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bookkeeping_tail_does_not_bump_updated_at() {
        let dir = std::env::temp_dir().join(format!("rdhub-claude-ts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("11111111-2222-3333-4444-555555555555.jsonl");
        std::fs::write(
            &p,
            concat!(
                "{\"type\":\"user\",\"timestamp\":\"2026-11-27T12:00:00.000Z\",\"cwd\":\"/tmp\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
                "{\"type\":\"assistant\",\"timestamp\":\"2026-11-27T12:00:05.000Z\",\"message\":{\"role\":\"assistant\",\"content\":[]}}\n",
                "{\"type\":\"session-stats\",\"totalCostUSD\":1.0}\n"
            ),
        )
        .unwrap();
        let meta = super::parse_claude_session_meta(&p).unwrap();
        assert_eq!(meta.created_at, 1_795_780_800_000);
        assert_eq!(meta.updated_at, 1_795_780_805_000);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod other_provider_tests {
    use super::*;

    #[test]
    fn a_model_of_another_provider_is_offered_without_claims() {
        let dir = std::env::temp_dir().join(format!("rdhub-cld-prov-{}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("settings.json"),
            r#"{"model":"gemini-3-pro","effortLevel":"high"}"#,
        )
        .unwrap();
        let models = merge_claude_observed_models(default_claude_models(), Some(&dir));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            (models[0].id.as_str(), models[0].label.as_str()),
            ("gemini-3-pro", "gemini-3-pro")
        );
        assert!(models[0].efforts.is_empty());
        assert_eq!(models[0].fast, Some(false));
        for id in ["opus[1m]", "us.anthropic.claude-opus-5-5-v1:0"] {
            assert!(is_claude_model(id));
        }
    }

    #[test]
    fn results_are_read_without_the_optional_fields() {
        let status = |v: Value| StreamFlavor::Claude.turn_status(&v, false);
        assert_eq!(status(json!({ "type": "result" })), TurnStatus::Completed);
        assert_eq!(
            status(json!({ "subtype": "error_max_turns" })),
            TurnStatus::Failed
        );
        assert_eq!(
            status(json!({ "subtype": "success", "terminal_reason": "aborted_tools" })),
            TurnStatus::Interrupted
        );
        assert_eq!(parse_claude_usage_tokens(&Value::Null), 0);
        assert_eq!(
            claude_result_error_text(&json!({ "subtype": "error_max_turns" })),
            "error_max_turns"
        );
    }
}

#[cfg(test)]
mod usage_probe_tests {
    use super::{
        ClaudeUsageProbe, merge_live_rate_limit, parse_claude_get_usage, parse_claude_rate_limit,
    };
    use hub_proto::{QuotaState, QuotaWindowKind};
    use serde_json::json;

    #[test]
    fn get_usage_with_plan_windows_maps_every_bucket() {
        let body = json!({
            "subscription_type": "max",
            "rate_limits_available": true,
            "rate_limits": {
                "five_hour": { "utilization": 42.5, "resets_at": "2026-12-02T12:00:00Z" },
                "seven_day": { "utilization": 10.0, "resets_at": "2026-12-08T00:00:00Z" },
                "seven_day_opus": null,
                "model_scoped": [{ "display_name": "Fable", "utilization": 3.0, "resets_at": null }]
            }
        });
        let ClaudeUsageProbe::Quota(q) = parse_claude_get_usage(&body, None, 1) else {
            panic!("expected quota");
        };
        assert_eq!(q.plan.as_deref(), Some("max"));
        assert_eq!(q.state, QuotaState::Ok);
        assert_eq!(q.reason, None);
        assert_eq!(q.windows.len(), 3);
        assert_eq!(q.windows[0].kind, QuotaWindowKind::FiveHours);
        assert_eq!(q.windows[0].used_percent, 42.5);
        assert_eq!(q.windows[0].resets_at, Some(1_796_212_800_000));
        assert_eq!(q.windows[2].label.as_deref(), Some("Fable"));
        assert!(q.limited.is_none());
    }

    #[test]
    fn get_usage_without_windows_reports_a_reason() {
        let body = json!({ "subscription_type": null, "rate_limits_available": false, "rate_limits": null });
        let signed_out = json!({ "tokenSource": "none", "apiProvider": "firstParty" });
        assert_eq!(
            parse_claude_get_usage(&body, Some(&signed_out), 1),
            ClaudeUsageProbe::NoWindows("not_logged_in")
        );
        let api_key = json!({ "tokenSource": "none", "apiKeySource": "user_settings" });
        assert_eq!(
            parse_claude_get_usage(&body, Some(&api_key), 1),
            ClaudeUsageProbe::NoWindows("no_plan_limits")
        );
    }

    #[test]
    fn live_rate_limit_event_updates_one_window_and_keeps_plan() {
        let body = json!({
            "subscription_type": "pro",
            "rate_limits": {
                "five_hour": { "utilization": 5.0, "resets_at": null },
                "seven_day": { "utilization": 20.0, "resets_at": null }
            }
        });
        let ClaudeUsageProbe::Quota(base) = parse_claude_get_usage(&body, None, 1) else {
            panic!("expected quota");
        };
        let ev =
            parse_claude_rate_limit(&json!({ "rateLimitType": "five_hour", "utilization": 0.5 }));
        let merged = merge_live_rate_limit(Some(&base), ev);
        assert_eq!(merged.plan.as_deref(), Some("pro"));
        assert_eq!(merged.windows.len(), 2);
        assert_eq!(merged.windows[0].used_percent, 50.0);
        assert_eq!(merged.windows[1].used_percent, 20.0);
    }
}

#[cfg(test)]
mod transcript_watch_tests {
    //! B14 / C04 / B15 for Claude: incremental tail of the transcript and its subagents, tool
    //! calls pushed again when their result lands.
    use super::*;
    use base64::Engine as _;
    use std::io::Write;

    fn line(v: Value) -> String {
        format!("{v}\n")
    }

    fn png_b64(tag: &str) -> String {
        let mut b = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".to_vec();
        b.extend_from_slice(&7u32.to_be_bytes());
        b.extend_from_slice(&5u32.to_be_bytes());
        b.extend_from_slice(tag.as_bytes());
        base64::engine::general_purpose::STANDARD.encode(b)
    }

    fn transcript(rounds: usize, prefix: &str) -> String {
        let mut s = String::new();
        for r in 0..rounds {
            let ts = |sec: usize| format!("2026-12-16T11:{:02}:{:02}.000Z", r % 60, sec);
            let id = |k: &str| format!("{prefix}{k}{r}");
            s += &line(json!({"type":"user","timestamp":ts(0),
                "message":{"role":"user","content":format!("第 {r} 轮：看一下页面")}}));
            s += &line(
                json!({"type":"assistant","timestamp":ts(1),"message":{"content":[
                    {"type":"thinking","thinking":"先截图"},
                    {"type":"text","text":"好的"},
                    {"type":"tool_use","id":id("ok"),"name":"Bash","input":{"command":"ls"}},
                    {"type":"tool_use","id":id("shot"),"name":"mcp__browser__screenshot","input":{}}
                ]}}),
            );
            s += &line(
                json!({"type":"user","timestamp":ts(2),"message":{"content":[
                {"type":"tool_result","tool_use_id":id("ok"),"content":"a.txt\nb.txt"}]}}),
            );
            s += &line(
                json!({"type":"user","timestamp":ts(3),"message":{"content":[
                {"type":"tool_result","tool_use_id":id("shot"),"content":[
                    {"type":"text","text":"截图完成"},
                    {"type":"image","source":{"type":"base64","media_type":"image/png","data":png_b64(&id("img"))}}
                ]}]}}),
            );
            s += &line(
                json!({"type":"assistant","timestamp":ts(4),"message":{"content":[
                {"type":"tool_use","id":id("bad"),"name":"Bash","input":{"command":"rm -rf /"}}]}}),
            );
            s += &line(
                json!({"type":"user","timestamp":ts(5),"message":{"content":[
                {"type":"tool_result","tool_use_id":id("bad"),"is_error":true,"content":"denied"}]}}),
            );
            s += &line(
                json!({"type":"user","timestamp":ts(6),"isMeta":true,"message":{"content":"meta"}}),
            );
        }
        s
    }

    struct Fixture {
        dir: PathBuf,
        main: PathBuf,
        sub: PathBuf,
    }

    fn fixture(tag: &str) -> Fixture {
        let dir =
            std::env::temp_dir().join(format!("rdhub-cld-watch-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sub_dir = dir.join("sess").join("subagents");
        std::fs::create_dir_all(&sub_dir).unwrap();
        let main = dir.join("sess.jsonl");
        let sub = sub_dir.join("agent-a1.jsonl");
        std::fs::write(&main, "").unwrap();
        std::fs::write(&sub, "").unwrap();
        Fixture { dir, main, sub }
    }

    type Timeline = BTreeMap<String, Item>;

    fn normalized(items: Vec<Item>) -> Timeline {
        items
            .into_iter()
            .map(|mut i| {
                // The Hub assigns seq; history renumbers subagent rows.
                i.seq = 0;
                (i.id.clone(), i)
            })
            .collect()
    }

    /// Appends both files in `chunks` slices, polling after each; returns the final timeline.
    fn run_watch(main_text: &str, sub_text: &str, chunks: usize, tag: &str) -> (Timeline, Fixture) {
        let fx = fixture(tag);
        let mut watch = ClaudeTranscriptWatch::new(fx.main.clone(), "sess");
        let mut latest: Vec<Item> = Vec::new();
        let mut mf = std::fs::OpenOptions::new()
            .append(true)
            .open(&fx.main)
            .unwrap();
        let mut sf = std::fs::OpenOptions::new()
            .append(true)
            .open(&fx.sub)
            .unwrap();
        let (m, s) = (main_text.as_bytes(), sub_text.as_bytes());
        let (ms, ss) = (
            m.len().div_ceil(chunks).max(1),
            s.len().div_ceil(chunks).max(1),
        );
        for k in 0..chunks {
            if let Some(piece) = m.chunks(ms).nth(k) {
                mf.write_all(piece).unwrap();
            }
            if let Some(piece) = s.chunks(ss).nth(k) {
                sf.write_all(piece).unwrap();
            }
            for ev in watch.poll() {
                match ev {
                    AdapterEvent::ItemStarted { item } | AdapterEvent::ItemCompleted { item } => {
                        latest.push(item)
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        // Later versions overwrite earlier ones when collected into the map.
        (normalized(latest), fx)
    }

    #[test]
    fn auth_status_reads_signed_in_and_ignores_what_it_does_not_know() {
        assert_eq!(
            parse_claude_auth_status("{\n \"loggedIn\": false,\n \"authMethod\": \"none\"\n}"),
            Some(false)
        );
        assert_eq!(parse_claude_auth_status("{\"loggedIn\":true}"), Some(true));
        assert_eq!(
            parse_claude_auth_status("error: unknown command 'auth'"),
            None
        );
        assert_eq!(parse_claude_auth_status("{}"), None);
    }

    #[test]
    fn chunked_appends_match_history_parse_including_subagents() {
        let main = transcript(8, "m");
        let sub = transcript(3, "s");
        let mut results = Vec::new();
        for chunks in [1usize, 10, 1000] {
            let (timeline, fx) = run_watch(&main, &sub, chunks, &chunks.to_string());
            let batch = normalized(parse_claude_history_items(&fx.main, "sess").unwrap());
            // Summary row timestamps come from the file's mtime: compare the rest.
            let strip = |t: &Timeline| -> Timeline {
                t.iter()
                    .map(|(k, v)| {
                        let mut v = v.clone();
                        if let ItemPayload::Subagent { ended_at, .. } = &mut v.payload {
                            *ended_at = None;
                            v.ts = 0;
                        }
                        (k.clone(), v)
                    })
                    .collect()
            };
            assert_eq!(strip(&timeline), strip(&batch), "chunks={chunks}");
            results.push(strip(&timeline));
            let _ = std::fs::remove_dir_all(&fx.dir);
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[1], results[2]);

        let t = &results[2];
        assert_eq!(t["mok3"].status, ItemStatus::Done);
        assert_eq!(t["mbad3"].status, ItemStatus::Failed);
        let ItemPayload::Tool { output, images, .. } = &t["mshot3"].payload else {
            panic!()
        };
        assert_eq!(output.as_ref().unwrap().text, "截图完成");
        let img = &images.as_ref().unwrap()[0];
        assert_eq!((img.width, img.height), (Some(7), Some(5)));
        // Subagent rows carry their own scope.
        assert_eq!(t["sok1"].agent.as_deref(), Some("agent-a1"));
        let summary = t
            .values()
            .find(|i| matches!(i.payload, ItemPayload::Subagent { .. }))
            .unwrap();
        let ItemPayload::Subagent { tools, .. } = &summary.payload else {
            panic!()
        };
        assert_eq!(*tools, 9);
    }

    #[test]
    fn late_tool_result_is_pushed_for_the_same_id() {
        let fx = fixture("late");
        let call = line(json!({"type":"assistant","message":{"content":[
            {"type":"tool_use","id":"tu1","name":"Bash","input":{"command":"make"}}]}}));
        let result = line(json!({"type":"user","message":{"content":[
            {"type":"tool_result","tool_use_id":"tu1","content":"built"}]}}));
        std::fs::write(&fx.main, &call).unwrap();
        let mut watch = ClaudeTranscriptWatch::new(fx.main.clone(), "sess");
        let first = watch.poll();
        assert!(
            matches!(&first[..], [AdapterEvent::ItemStarted { item }] if item.id == "tu1" && item.status == ItemStatus::Running),
            "{first:?}"
        );
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&fx.main)
            .unwrap();
        f.write_all(result.as_bytes()).unwrap();
        let second = watch.poll();
        let [AdapterEvent::ItemCompleted { item }] = &second[..] else {
            panic!("{second:?}")
        };
        assert_eq!((item.id.as_str(), item.status), ("tu1", ItemStatus::Done));
        let ItemPayload::Tool { output, .. } = &item.payload else {
            panic!()
        };
        assert_eq!(output.as_ref().unwrap().text, "built");
        assert!(watch.poll().is_empty());
        let _ = std::fs::remove_dir_all(&fx.dir);
    }
}
