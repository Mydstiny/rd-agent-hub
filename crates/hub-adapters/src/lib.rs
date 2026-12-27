pub mod agy;
mod agy_local;
pub mod classify;
pub mod claude;
mod claude_live;
pub mod codex;
mod codex_listing;
pub mod common;
pub mod desktop_apps;
pub mod dsh;
mod history_cache;
pub mod line_reader;
pub mod pi;
pub mod proc;
mod stream_flavor;
pub mod testing;
pub mod tool_results;
mod transcript_state;
pub mod watch;
pub mod workbuddy;
pub mod workbuddy_history;

use async_trait::async_trait;
use hub_proto::{
    ApprovalKind, ApprovalOption, ApprovalState, BgState, BlobRef, Capabilities, EnvState,
    HarnessErrorCode, HarnessId, HarnessState, Item, ModelInfo, NormMode, NoticeCode, NoticeLevel,
    QuestionAnswer, QuestionPrompt, QuestionState, Quota, SessionConfig, SessionUsage, TurnStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use thiserror::Error;
use tokio::sync::mpsc;

/// Shared runtime-updatable manual executable paths per harness (P1-23).
pub type SharedManualPaths = Arc<RwLock<HashMap<HarnessId, PathBuf>>>;

pub fn new_shared_manual_paths() -> SharedManualPaths {
    Arc::new(RwLock::new(HashMap::new()))
}

pub fn shared_manual_path_single(id: HarnessId, manual_path: Option<String>) -> SharedManualPaths {
    let map = new_shared_manual_paths();
    if let Some(raw) = manual_path {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            map.write().unwrap().insert(id, expand_tilde_path(trimmed));
        }
    }
    map
}

pub fn expand_tilde_path(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = dirs::home_dir()
    {
        return home;
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = dirs::home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(raw)
}

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("unsupported capability: {0}")]
    Unsupported(String),
    #[error("harness not installed")]
    Missing,
    #[error("harness not logged in")]
    NotLoggedIn,
    #[error("session is busy")]
    SessionBusy,
    #[error("session is busy elsewhere")]
    SessionBusyElsewhere,
    #[error("not found: {0}")]
    NotFound(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("process spawn failed: {0}")]
    SpawnFailed(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("internal adapter error: {0}")]
    Internal(String),
}

pub type AdapterResult<T> = Result<T, AdapterError>;

/// Captured login-shell environment. Held in memory only; never logged or persisted.
#[derive(Clone, Default)]
pub struct LoginEnv {
    vars: BTreeMap<String, String>,
}

impl LoginEnv {
    pub fn from_map(vars: BTreeMap<String, String>) -> Self {
        Self { vars }
    }

    pub fn from_current_process() -> Self {
        Self {
            vars: std::env::vars().collect(),
        }
    }

    /// Environment names are case-insensitive on Windows (`std::env::vars` yields `Path`, not
    /// `PATH`), so fall back to a case-insensitive match there.
    pub fn get(&self, key: &str) -> Option<&str> {
        if let Some(v) = self.vars.get(key) {
            return Some(v.as_str());
        }
        if cfg!(windows) {
            return self
                .vars
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.as_str());
        }
        None
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.vars.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

impl std::fmt::Debug for LoginEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoginEnv")
            .field("var_count", &self.vars.len())
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub id: HarnessId,
    pub installed: bool,
    pub executable: Option<PathBuf>,
    pub version: Option<String>,
    pub untested: bool,
    pub state: HarnessState,
    pub error: Option<HarnessErrorCode>,
    pub caps: Capabilities,
    pub models: Vec<ModelInfo>,
}

#[derive(Debug, Clone, Default)]
pub struct ListQuery {
    pub cwd: Option<PathBuf>,
    pub archived: bool,
    pub cursor: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NativeSessionMeta {
    pub native_id: String,
    pub cwd: PathBuf,
    pub title: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub turn_count: u32,
    pub config: SessionConfig,
    pub archived: bool,
    /// The app the record comes from, where the record says so.
    pub app: Option<hub_proto::HarnessApp>,
}

#[derive(Debug, Clone, Default)]
pub struct PageReq {
    pub before: Option<u64>,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct HistoryPage {
    pub items: Vec<Item>,
    pub more: bool,
}

#[derive(Debug, Clone)]
pub struct OpenSpec {
    pub cwd: PathBuf,
    pub native_id: Option<String>,
    pub fork: bool,
    pub title: Option<String>,
    pub config: ConfigPatch,
}

#[derive(Debug, Clone)]
pub struct ExternalActivity {
    pub native_id: String,
    pub pid: Option<u32>,
    pub busy: bool,
}

pub struct SpectateHandle {
    cancel_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl SpectateHandle {
    pub fn new(cancel_tx: tokio::sync::oneshot::Sender<()>) -> Self {
        Self {
            cancel_tx: Some(cancel_tx),
        }
    }

    pub fn stop(mut self) {
        if let Some(tx) = self.cancel_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for SpectateHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.cancel_tx.take() {
            let _ = tx.send(());
        }
    }
}

#[derive(Debug, Clone)]
pub struct QuotaSnapshot {
    pub quota: Quota,
}

#[derive(Debug, Clone, Default)]
pub struct EnvSnapshot {
    pub env: EnvState,
}

#[derive(Debug, Clone)]
pub struct OneShotReq {
    pub cwd: PathBuf,
    pub prompt: String,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Default)]
pub struct UserInput {
    pub text: String,
    pub attachment_paths: Vec<(BlobRef, PathBuf)>,
    pub refs: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendMode {
    New,
    Steer,
    NativeQueue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnRef {
    pub turn_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedMessage {
    pub id: String,
    pub text: String,
    pub ts: i64,
}

#[derive(Debug, Clone)]
pub struct ApprovalDecision {
    pub decision: ApprovalOption,
    pub note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct QuestionAnswers {
    pub answers: BTreeMap<String, QuestionAnswer>,
}

#[derive(Debug, Clone, Default)]
pub struct ConfigPatch {
    pub model: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
    pub fast: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct AppliedConfig {
    pub config: SessionConfig,
}

#[derive(Debug, Clone)]
pub struct ItemRef {
    pub item_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewindOutcome {
    InPlace,
    Forked { new_native_id: String },
    Unsupported,
}

#[derive(Debug, Clone, Default)]
pub struct BgSnapshot {
    pub bg: BgState,
}

/// Normalized events emitted by adapters into hub-core (04-adapters.md section 1).
#[derive(Debug, Clone)]
pub enum AdapterEvent {
    /// The process or daemon behind this live session is gone (not sent after an intentional `close()`).
    /// The channel itself may stay open: the live session object holds a sender too.
    Exited {
        reason: Option<String>,
    },
    TurnStarted {
        turn_id: String,
        index: u32,
        started_at: i64,
    },
    TurnCompleted {
        turn_id: String,
        status: TurnStatus,
        ended_at: i64,
    },
    ItemStarted {
        item: Item,
    },
    ItemDelta {
        id: String,
        off: usize,
        text: String,
    },
    ItemUpdated {
        id: String,
        patch: Value,
    },
    ItemCompleted {
        item: Item,
    },
    ApprovalRequested {
        item_id: String,
        turn_id: String,
        approval_id: String,
        akind: ApprovalKind,
        title: String,
        body: String,
        preview: Option<BlobRef>,
        options: Vec<ApprovalOption>,
    },
    ApprovalResolved {
        item_id: String,
        approval_id: String,
        state: ApprovalState,
        by: Option<String>,
    },
    QuestionAsked {
        item_id: String,
        turn_id: String,
        question_id: String,
        questions: Vec<QuestionPrompt>,
    },
    QuestionResolved {
        item_id: String,
        question_id: String,
        state: QuestionState,
        by: Option<String>,
    },
    TitleChanged {
        title: String,
    },
    UsageUpdated {
        usage: SessionUsage,
    },
    QuotaUpdated {
        quota: Quota,
    },
    ConfigChanged {
        config: SessionConfig,
    },
    BgChanged {
        bg: BgState,
    },
    EnvChanged {
        env: EnvState,
    },
    Notice {
        turn_id: String,
        level: NoticeLevel,
        code: NoticeCode,
        data: Option<Value>,
    },
}

pub type EventSink = mpsc::UnboundedSender<AdapterEvent>;

/// Validate whether a requested mode rank is permitted under a device's cap.
pub fn mode_allowed_under_cap(requested_rank: u8, cap: NormMode) -> bool {
    requested_rank <= cap.rank()
}

#[async_trait]
pub trait HarnessAdapter: Send + Sync + 'static {
    fn id(&self) -> HarnessId;

    /// Passive probe: locate executable, version, and capabilities.
    /// Must never trigger sign-in, send messages, or start MCP servers.
    async fn probe(&self, env: &LoginEnv) -> ProbeResult;

    /// List existing local sessions (read-only).
    async fn list_sessions(&self, q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>>;

    /// Of `native_ids` — cached sessions the latest [`HarnessAdapter::list_sessions`] did not
    /// return — the ones the harness positively identifies as not being user conversations
    /// (Codex guardian reviewers and spawned subagents). The Hub drops those from its session list.
    /// Ids the harness cannot place must not be returned.
    async fn hidden_sessions(&self, _native_ids: &[String]) -> Vec<String> {
        Vec::new()
    }

    /// Read persisted session history normalized to unified Items.
    async fn read_history(&self, native_id: &str, page: PageReq) -> AdapterResult<HistoryPage>;

    /// Latest context usage recorded in a session's own history (for sessions the Hub did not start).
    async fn read_usage(&self, _native_id: &str) -> Option<hub_proto::SessionUsage> {
        None
    }

    /// Latest model / reasoning effort / permission mode recorded in a session's own history
    /// (for sessions started or modified outside the Hub).
    async fn read_config(&self, _native_id: &str) -> Option<hub_proto::SessionConfig> {
        None
    }

    /// Subagents of a session, read from the harness's own records (`ItemPayload::Subagent` items
    /// whose `agent_id` can be passed to [`HarnessAdapter::read_subagent_items`]). Used for sessions
    /// started outside the Hub, whose cached items rarely contain every subagent.
    async fn list_subagents(&self, _native_id: &str) -> AdapterResult<Vec<Item>> {
        Ok(Vec::new())
    }

    /// The items of one subagent of `native_id`, read from the harness's own records.
    async fn read_subagent_items(
        &self,
        _native_id: &str,
        _agent_id: &str,
        _page: PageReq,
    ) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    /// Create or resume a managed session.
    async fn open(&self, spec: OpenSpec, sink: EventSink) -> AdapterResult<Box<dyn LiveSession>>;

    /// Detect sessions currently running outside Hub.
    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>>;

    /// Read-only spectate of an externally active session.
    async fn spectate(&self, native_id: &str, sink: EventSink) -> AdapterResult<SpectateHandle>;

    async fn models(&self, cwd: &Path) -> AdapterResult<Vec<ModelInfo>>;
    async fn quota(&self) -> AdapterResult<QuotaSnapshot>;
    async fn environment(&self, cwd: &Path) -> AdapterResult<EnvSnapshot>;

    async fn set_archived(&self, native_id: &str, archived: bool) -> AdapterResult<()>;

    async fn oneshot(&self, req: OneShotReq) -> AdapterResult<String>;

    /// Whether [`HarnessAdapter::sign_in`] is implemented.
    fn supports_sign_in(&self) -> bool {
        false
    }

    /// Runs the harness's own interactive sign-in on this computer and returns once it finished.
    /// `open_url` shows a sign-in page in the default browser. Dropping the future cancels it.
    ///
    /// Local only: the Hub's own window starts it, never a request from a paired device.
    async fn sign_in(&self, _open_url: Box<dyn Fn(String) + Send + Sync>) -> AdapterResult<()> {
        Err(AdapterError::Unsupported("sign_in".to_string()))
    }
}

#[async_trait]
pub trait LiveSession: Send {
    fn native_id(&self) -> &str;
    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef>;
    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>>;
    async fn remove_native_queued(&mut self, id: &str) -> AdapterResult<()>;
    async fn interrupt(&mut self) -> AdapterResult<()>;
    async fn answer_approval(&mut self, id: &str, d: ApprovalDecision) -> AdapterResult<()>;
    async fn answer_question(&mut self, id: &str, a: QuestionAnswers) -> AdapterResult<()>;
    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig>;
    async fn compact(&mut self) -> AdapterResult<()>;
    async fn rename(&mut self, title: &str) -> AdapterResult<()>;
    async fn agent_items(&mut self, agent_id: &str, page: PageReq) -> AdapterResult<HistoryPage>;
    async fn fork(&mut self, at: Option<ItemRef>) -> AdapterResult<NativeSessionMeta>;
    async fn rewind_conversation(&mut self, before_turn: &TurnRef) -> AdapterResult<RewindOutcome>;
    async fn background(&mut self) -> AdapterResult<BgSnapshot>;
    async fn stop_background(&mut self, task_id: &str) -> AdapterResult<()>;
    async fn close(self: Box<Self>) -> AdapterResult<()>;
}

#[cfg(test)]
mod parser_tests {
    use crate::agy::{
        extract_acp_config_defaults, parse_acp_config_options_models, parse_acp_prompt_usage,
        parse_agy_session_models,
    };
    use crate::claude::{extract_claude_context_window, parse_claude_usage_tokens};
    use crate::pi::{PiCliModelsResult, parse_pi_list_models_output};
    use serde_json::json;

    #[test]
    fn dsh_grouped_config_options_and_defaults_parse_cleanly() {
        let opts = json!([
            {
                "id": "model",
                "category": "model",
                "currentValue": "[\"deepseek-official\",\"deepseek-v4-flash\"]",
                "options": [
                    {
                        "group": "deepseek-official",
                        "name": "DeepSeek",
                        "options": [
                            { "value": "[\"deepseek-official\",\"deepseek-v4-flash\"]", "name": "DeepSeek-V4-Flash" },
                            { "value": "[\"deepseek-official\",\"deepseek-v4-pro\"]", "name": "DeepSeek-V4-Pro" }
                        ]
                    }
                ]
            },
            {
                "id": "reasoning_effort",
                "category": "thought_level",
                "currentValue": "high",
                "options": [
                    { "value": "off", "name": "Off" },
                    { "value": "low", "name": "Low" },
                    { "value": "high", "name": "High" },
                    { "value": "max", "name": "Max" }
                ]
            }
        ]);
        let arr = opts.as_array().unwrap();
        let models = parse_acp_config_options_models(arr);
        assert_eq!(models.len(), 2);
        assert_eq!(
            models[0].id,
            "[\"deepseek-official\",\"deepseek-v4-flash\"]"
        );
        assert_eq!(models[0].label, "DeepSeek-V4-Flash");
        assert_eq!(models[0].efforts, vec!["off", "low", "high", "max"]);
        assert_eq!(models[0].default_effort.as_deref(), Some("high"));

        let (m, e, mode) = extract_acp_config_defaults(arr);
        assert_eq!(
            m.as_deref(),
            Some("[\"deepseek-official\",\"deepseek-v4-flash\"]")
        );
        assert_eq!(e.as_deref(), Some("high"));
        assert_eq!(mode, None);
    }

    #[test]
    fn agy_session_models_combines_config_options_and_per_model_efforts() {
        let res = json!({
            "models": {
                "currentModelId": "gemini-4-neon-high",
                "availableModels": [
                    { "modelId": "gemini-4-neon-low", "name": "Gemini 4 Neon (Low)" },
                    { "modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)" },
                    { "modelId": "gemini-4-neon-xhigh", "name": "Gemini 4 Neon (XHigh)" },
                    { "modelId": "gemini-4-carbon-low", "name": "Gemini 4 Carbon (Low)" },
                    { "modelId": "gemini-4-carbon-high", "name": "Gemini 4 Carbon (High)" },
                    { "modelId": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)" }
                ]
            },
            "configOptions": [
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gemini-4-neon",
                    "options": [
                        { "value": "gemini-4-neon", "name": "Gemini 4 Neon" },
                        { "value": "gemini-4-carbon", "name": "Gemini 4 Carbon" },
                        { "value": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)" }
                    ]
                },
                {
                    "id": "thought_level",
                    "category": "thought_level",
                    "currentValue": "high",
                    "options": [
                        { "value": "low", "name": "Low" },
                        { "value": "medium", "name": "Medium" },
                        { "value": "high", "name": "High" },
                        { "value": "xhigh", "name": "Extra" }
                    ]
                }
            ]
        });
        let models = parse_agy_session_models(&res);
        assert_eq!(models.len(), 3);
        assert_eq!(models[0].id, "gemini-4-neon");
        assert_eq!(models[0].efforts, vec!["low", "high", "xhigh"]);
        assert_eq!(models[1].id, "gemini-4-carbon");
        assert_eq!(models[1].efforts, vec!["low", "high"]);
        assert_eq!(models[2].id, "gemini-pro-orchestrator-neon");
        assert!(models[2].efforts.is_empty());

        let u = parse_acp_prompt_usage(&json!({
            "stopReason": "end_turn",
            "usage": { "inputTokens": 1200, "cachedReadTokens": 800, "outputTokens": 50, "contextWindow": 1000000 }
        }))
        .unwrap();
        assert_eq!(u.context_used, 2050);
        assert_eq!(u.context_window, 1_000_000);
    }

    #[test]
    fn claude_usage_includes_cache_creation_and_model_context_window() {
        let usage = json!({
            "input_tokens": 3,
            "cache_creation_input_tokens": 24800,
            "cache_read_input_tokens": 5100,
            "output_tokens": 4
        });
        assert_eq!(parse_claude_usage_tokens(&usage), 29907);

        let result_msg = json!({
            "type": "result",
            "modelUsage": {
                "claude-opus-5-5": { "contextWindow": 1000000 }
            }
        });
        assert_eq!(extract_claude_context_window(&result_msg), 1_000_000);
        assert_eq!(extract_claude_context_window(&json!({})), 200_000);
    }

    #[test]
    fn pi_list_models_parses_logged_out_and_logged_in_tables() {
        let out_unauth =
            "No models available. Use /login to log into a provider via OAuth or API key.\n";
        assert_eq!(
            parse_pi_list_models_output(out_unauth),
            PiCliModelsResult::NotLoggedIn
        );

        let out_table = "\
provider    model                  context  max-out  thinking  images
anthropic   claude-sonnet-4-6      200K     64K      yes       yes
openai      gpt-5.2                1M       128K     yes       no
";
        match parse_pi_list_models_output(out_table) {
            PiCliModelsResult::Models {
                models,
                providers,
                context_windows,
            } => {
                assert_eq!(models.len(), 2);
                assert_eq!(models[0].id, "anthropic/claude-sonnet-4-6");
                assert_eq!(
                    models[0].efforts,
                    vec!["off", "minimal", "low", "medium", "high", "xhigh"]
                );
                assert_eq!(models[0].images, Some(true));
                assert_eq!(models[1].id, "openai/gpt-5.2");
                assert_eq!(models[1].images, Some(false));
                assert_eq!(providers.get("gpt-5.2").map(String::as_str), Some("openai"));
                assert_eq!(
                    context_windows.get("anthropic/claude-sonnet-4-6"),
                    Some(&200_000)
                );
                assert_eq!(context_windows.get("openai/gpt-5.2"), Some(&1_000_000));
            }
            other => panic!("expected Models, got {other:?}"),
        }
    }
}
