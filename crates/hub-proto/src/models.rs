use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Harness identifiers (02-protocol.md section 7).
/// `echo` is only emitted by dev builds with `dev-echo` enabled and only shown in HarmonyOS Debug builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HarnessId {
    Codex,
    Claude,
    Pi,
    Agy,
    Dsh,
    Workbuddy,
    Echo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PairAddressKind {
    Lan,
    Tailscale,
    Easytier,
    Wireguard,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PairAddress {
    pub t: PairAddressKind,
    pub h: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub d: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum DeviceKind {
    Phone,
    Tablet,
    Pc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum DeviceRole {
    Operator,
    Viewer,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PairInvitePayload {
    pub v: u32,
    pub i: String,
    pub n: String,
    pub p: u16,
    pub c: String,
    pub k: String,
    pub e: u64,
    pub a: Vec<PairAddress>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairRequest {
    pub code: String,
    pub csr: String,
    pub name: String,
    pub kind: DeviceKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairResponse {
    pub device_id: String,
    pub certificate: String,
    pub instance: String,
    pub server_name: String,
    pub name: String,
    pub addresses: Vec<PairAddress>,
    pub role: DeviceRole,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairStartRequest {
    pub csr: String,
    pub name: String,
    pub kind: DeviceKind,
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairStartResponse {
    pub pair_id: String,
    pub hub_nonce: String,
    pub expires: u64,
    pub instance: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairRevealRequest {
    pub pair_id: String,
    pub phone_nonce: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairRevealResponse {
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairFinishRequest {
    pub pair_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PairFinishPendingResponse {
    pub pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HostOs {
    Mac,
    Win,
    Linux,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolRange {
    pub min: u32,
    pub max: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NormMode {
    Native,
    ReadOnly,
    Ask,
    AutoEdit,
    Plan,
    Full,
    Other,
}

impl NormMode {
    pub fn rank(self) -> u8 {
        match self {
            Self::ReadOnly | Self::Plan => 0,
            Self::Ask => 1,
            Self::AutoEdit | Self::Other => 2,
            Self::Full | Self::Native => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum QueueMode {
    Hub,
    Native,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubDefaults {
    pub mode: NormMode,
    pub worktree: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubFeatures {
    pub text_helper: bool,
    pub gh: bool,
    /// `queue.promote` is available: 「立即发送」 sends a queued message under its own id with its
    /// attachments, refs and comments. Older Hubs omit the field (= false).
    #[serde(default)]
    pub queue_promote: bool,
    /// The Hub tracks dispatch state of its queue (`bg.queueMeta`: queued, dispatching, failed,
    /// unknown) and keeps a message until the engine accepted it.
    #[serde(default)]
    pub queue_dispatch_state: bool,
    /// `turn.interrupt` takes the expected `turn` and answers with `TurnInterruptResult`; it fails
    /// with `CAPABILITY_UNAVAILABLE` instead of claiming a stop it cannot deliver.
    #[serde(default)]
    pub interrupt_by_turn: bool,
    /// `harness.setSource` and `session.openInApp` are available.
    #[serde(default)]
    pub harness_source: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubInfo {
    pub instance: String,
    pub name: String,
    pub os: HostOs,
    pub version: String,
    pub protocol: ProtocolRange,
    pub addresses: Vec<PairAddress>,
    pub roots: Vec<String>,
    pub cap: NormMode,
    pub defaults: HubDefaults,
    pub features: HubFeatures,
    pub queue_mode: QueueMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HarnessState {
    Ready,
    Starting,
    Error,
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HarnessErrorCode {
    HarnessNotLoggedIn,
    HarnessSpawnFailed,
    HarnessCrashed,
    HarnessProtocolError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessError {
    pub code: HarnessErrorCode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModeInfo {
    pub id: String,
    pub norm: NormMode,
    pub rank: u8,
    pub label_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelInfo {
    pub id: String,
    pub label: String,
    pub efforts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingCap {
    Full,
    Coarse,
}

impl Serialize for StreamingCap {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Full => s.serialize_bool(true),
            Self::Coarse => s.serialize_str("coarse"),
        }
    }
}

impl<'de> Deserialize<'de> for StreamingCap {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = Value::deserialize(d)?;
        match v {
            Value::Bool(true) => Ok(Self::Full),
            Value::String(ref s) if s == "coarse" => Ok(Self::Coarse),
            _ => Err(serde::de::Error::custom("expected true or \"coarse\"")),
        }
    }
}

impl JsonSchema for StreamingCap {
    fn schema_name() -> String {
        "StreamingCap".to_string()
    }

    fn json_schema(_g: &mut schemars::r#gen::SchemaGenerator) -> schemars::schema::Schema {
        use schemars::schema::{InstanceType, Schema, SchemaObject, SubschemaValidation};
        let true_schema = Schema::Object(SchemaObject {
            instance_type: Some(InstanceType::Boolean.into()),
            enum_values: Some(vec![Value::Bool(true)]),
            ..Default::default()
        });
        let str_schema = Schema::Object(SchemaObject {
            instance_type: Some(InstanceType::String.into()),
            enum_values: Some(vec![Value::String("coarse".to_string())]),
            ..Default::default()
        });
        Schema::Object(SchemaObject {
            subschemas: Some(Box::new(SubschemaValidation {
                any_of: Some(vec![true_schema, str_schema]),
                ..Default::default()
            })),
            ..Default::default()
        })
    }
}

macro_rules! bool_or_str_cap {
    ($name:ident, $variant:ident, $lit:literal) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name {
            Bool(bool),
            $variant,
        }

        impl Default for $name {
            fn default() -> Self {
                Self::Bool(false)
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                match self {
                    Self::Bool(b) => s.serialize_bool(*b),
                    Self::$variant => s.serialize_str($lit),
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let v = Value::deserialize(d)?;
                match v {
                    Value::Bool(b) => Ok(Self::Bool(b)),
                    Value::String(ref s) if s == $lit => Ok(Self::$variant),
                    _ => Err(serde::de::Error::custom(concat!(
                        "expected boolean or \"",
                        $lit,
                        "\""
                    ))),
                }
            }
        }

        impl JsonSchema for $name {
            fn schema_name() -> String {
                stringify!($name).to_string()
            }
            fn json_schema(g: &mut schemars::r#gen::SchemaGenerator) -> schemars::schema::Schema {
                use schemars::schema::{InstanceType, Schema, SchemaObject, SubschemaValidation};
                let bool_schema = g.subschema_for::<bool>();
                let str_schema = Schema::Object(SchemaObject {
                    instance_type: Some(InstanceType::String.into()),
                    enum_values: Some(vec![Value::String($lit.to_string())]),
                    ..Default::default()
                });
                Schema::Object(SchemaObject {
                    subschemas: Some(Box::new(SubschemaValidation {
                        any_of: Some(vec![bool_schema, str_schema]),
                        ..Default::default()
                    })),
                    ..Default::default()
                })
            }
        }
    };
}

bool_or_str_cap!(ApprovalCap, Extension, "extension");
bool_or_str_cap!(NativeQueueCap, ClearOnly, "clear_only");
bool_or_str_cap!(ReadCap, Read, "read");
bool_or_str_cap!(ComputerCap, Actions, "actions");
bool_or_str_cap!(RewindCap, Fork, "fork");
bool_or_str_cap!(UsageCap, Context, "context");
bool_or_str_cap!(ImageCap, Route, "route");

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvCapabilities {
    pub skills: bool,
    pub plugins: bool,
    pub mcp: bool,
    pub commands: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    pub streaming: StreamingCap,
    pub approvals: ApprovalCap,
    pub questions: ApprovalCap,
    pub modes: Vec<ModeInfo>,
    pub mode_switch: bool,
    pub fast: bool,
    pub steer: bool,
    pub interrupt: bool,
    pub fork: bool,
    pub compact: bool,
    pub rename: bool,
    pub native_queue: NativeQueueCap,
    pub subagents: ReadCap,
    pub computer: ComputerCap,
    pub plan: bool,
    pub todo: bool,
    pub background: ReadCap,
    pub env: EnvCapabilities,
    pub rewind_conversation: RewindCap,
    pub quota_windows: bool,
    pub usage: UsageCap,
    pub spectate: bool,
    pub images: ImageCap,
    pub files: bool,
    pub reasons: BTreeMap<String, String>,
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            streaming: StreamingCap::Full,
            approvals: ApprovalCap::Bool(false),
            questions: ApprovalCap::Bool(false),
            modes: Vec::new(),
            mode_switch: false,
            fast: false,
            steer: false,
            interrupt: true,
            fork: false,
            compact: false,
            rename: true,
            native_queue: NativeQueueCap::Bool(false),
            subagents: ReadCap::Bool(false),
            computer: ComputerCap::Bool(false),
            plan: false,
            todo: false,
            background: ReadCap::Bool(false),
            env: EnvCapabilities::default(),
            rewind_conversation: RewindCap::Bool(false),
            quota_windows: false,
            usage: UsageCap::Bool(false),
            spectate: false,
            images: ImageCap::Bool(false),
            files: true,
            reasons: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessInfo {
    pub id: HarnessId,
    pub installed: bool,
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub untested: Option<bool>,
    pub state: HarnessState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HarnessError>,
    pub caps: Capabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<ModelInfo>>,
    /// Which of the engine's apps are on this computer. Older Hubs omit it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub apps: Vec<HarnessApp>,
    /// Whose conversations are listed, and whose program is preferred (`harness.setSource`).
    #[serde(default)]
    pub source: HarnessSource,
}

/// One of the apps an engine comes as: its command line tool, or its desktop app.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HarnessApp {
    Cli,
    Desktop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum HarnessSource {
    #[default]
    Both,
    Cli,
    Desktop,
}

impl HarnessSource {
    /// Whether conversations of `app` are shown. One whose app is not known always is.
    pub fn shows(self, app: Option<HarnessApp>) -> bool {
        !matches!(
            (self, app),
            (Self::Cli, Some(HarnessApp::Desktop)) | (Self::Desktop, Some(HarnessApp::Cli))
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectGit {
    pub branch: String,
    pub dirty: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub id: String,
    pub name: String,
    pub path: String,
    pub root: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git: Option<ProjectGit>,
    pub last_active_at: i64,
    pub harnesses: Vec<HarnessId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Idle,
    Running,
    AwaitingApproval,
    AwaitingInput,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SessionControl {
    Managed,
    Resumable,
    External,
    Archived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SessionOrigin {
    Hub,
    Desktop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionProjectRef {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionLive {
    pub kind: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionWorktree {
    pub branch: String,
    pub base: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub mode: String,
    pub norm: NormMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsage {
    pub context_used: u64,
    pub context_window: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionPending {
    pub approvals: u32,
    pub questions: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionChange {
    pub files: u32,
    pub added: u32,
    pub removed: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionSummary {
    pub sid: String,
    pub harness: HarnessId,
    pub project: SessionProjectRef,
    pub title: String,
    pub status: SessionStatus,
    pub status_since: i64,
    pub control: SessionControl,
    pub origin: SessionOrigin,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live: Option<SessionLive>,
    pub created_at: i64,
    pub updated_at: i64,
    pub turn_count: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<SessionWorktree>,
    pub config: SessionConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<SessionUsage>,
    pub pending: SessionPending,
    pub queued: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<SessionChange>,
    pub spectatable: bool,
    /// The app the conversation belongs to; absent for those started from a phone or tablet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<HarnessApp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TurnStatus {
    Running,
    Completed,
    Interrupted,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub id: String,
    pub index: u32,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<i64>,
    pub status: TurnStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ItemStatus {
    Running,
    Done,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BlobRef {
    pub id: String,
    pub mime: String,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum UserVia {
    Device,
    Desktop,
    Steer,
    Queue,
    Comments,
    Handoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ToolCategory {
    Read,
    Search,
    Edit,
    Command,
    Web,
    Mcp,
    Browser,
    Computer,
    Task,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutput {
    pub text: String,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob: Option<BlobRef>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lines: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matches: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub added: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub removed: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ChangeOp {
    Modify,
    Create,
    Delete,
    Rename,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PlanState {
    Proposed,
    Approved,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TodoItemState {
    Pending,
    Active,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TodoEntry {
    pub text: String,
    pub state: TodoItemState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SubagentState {
    Running,
    Done,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalKind {
    Command,
    Change,
    Permission,
    Mcp,
    Plan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalOption {
    Allow,
    AllowTurn,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalState {
    Pending,
    Allowed,
    AllowedTurn,
    Denied,
    Expired,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuestionOption {
    pub id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuestionPrompt {
    pub id: String,
    pub text: String,
    pub multi: bool,
    pub allow_other: bool,
    pub options: Vec<QuestionOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum QuestionState {
    Pending,
    Answered,
    Expired,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuestionAnswer {
    pub options: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub other: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ArtifactKind {
    Image,
    Document,
    Walkthrough,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum NoticeLevel {
    Info,
    Warn,
    Error,
}

/// NoticeItem.code values (02-protocol.md line 317).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NoticeCode {
    Compacted,
    Interrupted,
    InterruptTimeout,
    UsageLimited,
    ModelRerouted,
    HandoffFrom,
    HandoffTo,
    Rewound,
    ExternalStarted,
    ExternalFinished,
    HarnessRestarted,
    ReviewStarted,
    ReviewFinished,
    HarnessError,
}

impl NoticeCode {
    pub const ALL: &'static [&'static str] = &[
        "compacted",
        "interrupted",
        "interrupt_timeout",
        "usage_limited",
        "model_rerouted",
        "handoff_from",
        "handoff_to",
        "rewound",
        "external_started",
        "external_finished",
        "harness_restarted",
        "review_started",
        "review_finished",
        "harness_error",
    ];
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Item {
    pub id: String,
    pub turn: String,
    pub seq: u64,
    pub ts: i64,
    pub status: ItemStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(flatten)]
    pub payload: ItemPayload,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ItemPayload {
    #[serde(rename_all = "camelCase")]
    User {
        text: String,
        attachments: Vec<BlobRef>,
        refs: Vec<String>,
        via: UserVia,
        #[serde(skip_serializing_if = "Option::is_none")]
        device: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Assistant { text: String },
    #[serde(rename_all = "camelCase")]
    Reasoning { text: String },
    #[serde(rename_all = "camelCase")]
    Tool {
        category: ToolCategory,
        name: String,
        verb_key: String,
        target: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        output: Option<ToolOutput>,
        #[serde(skip_serializing_if = "Option::is_none")]
        stats: Option<ToolStats>,
        #[serde(skip_serializing_if = "Option::is_none")]
        images: Option<Vec<BlobRef>>,
    },
    #[serde(rename_all = "camelCase")]
    Change {
        path: String,
        op: ChangeOp,
        added: u32,
        removed: u32,
    },
    #[serde(rename_all = "camelCase")]
    Plan { markdown: String, state: PlanState },
    #[serde(rename_all = "camelCase")]
    Todo { items: Vec<TodoEntry> },
    #[serde(rename_all = "camelCase")]
    Subagent {
        agent_id: String,
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent: Option<String>,
        state: SubagentState,
        #[serde(skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        tools: u32,
        started_at: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        ended_at: Option<i64>,
    },
    #[serde(rename_all = "camelCase")]
    Approval {
        approval_id: String,
        akind: ApprovalKind,
        title: String,
        body: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        preview: Option<BlobRef>,
        options: Vec<ApprovalOption>,
        state: ApprovalState,
        #[serde(skip_serializing_if = "Option::is_none")]
        by: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Question {
        question_id: String,
        questions: Vec<QuestionPrompt>,
        state: QuestionState,
        #[serde(skip_serializing_if = "Option::is_none")]
        by: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        answers: Option<BTreeMap<String, QuestionAnswer>>,
    },
    #[serde(rename_all = "camelCase")]
    Artifact {
        artifact_id: String,
        akind: ArtifactKind,
        title: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        blob: Option<BlobRef>,
        #[serde(skip_serializing_if = "Option::is_none")]
        path: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Notice {
        level: NoticeLevel,
        code: NoticeCode,
        #[serde(skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
    },
    #[serde(rename_all = "camelCase")]
    Checkpoint { cp_id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum QuotaWindowKind {
    #[serde(rename = "5h")]
    FiveHours,
    Week,
    Month,
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaWindow {
    pub kind: QuotaWindowKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub used_percent: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaModelUsage {
    pub model: String,
    pub tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub requests: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_percent: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaUsage {
    pub tokens_today: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_today: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_7d: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_30d: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    pub daily: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_7d: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_30d: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_hit_percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_7d: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions_7d: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<QuotaModelUsage>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum QuotaState {
    Ok,
    Unavailable,
    NeedsRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaLimited {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Quota {
    pub harness: HarnessId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    pub updated_at: i64,
    pub windows: Vec<QuotaWindow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<QuotaUsage>,
    pub state: QuotaState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limited: Option<QuotaLimited>,
    /// Machine-readable reason why `plan` / `windows` are missing, so a client can explain it
    /// instead of showing an empty card. Known values: `not_logged_in` (the harness CLI on the
    /// computer has no sign-in), `no_plan_limits` (signed in with an API key / third-party provider:
    /// plan windows do not apply), `needs_run` (the harness only reports limits while a turn runs),
    /// `probe_failed` (the harness could not be asked). Absent when windows are present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitWorktree {
    pub path: String,
    pub managed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitFile {
    pub path: String,
    pub op: String,
    pub added: u32,
    pub removed: u32,
    pub staged: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitPr {
    pub number: u32,
    pub url: String,
    pub title: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checks: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitState {
    pub branch: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    pub ahead: u32,
    pub behind: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<GitWorktree>,
    pub files: Vec<GitFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pr: Option<GitPr>,
    /// `true` when `files` lists only the first [`crate::MAX_UNTRACKED_LISTED`] untracked files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
    /// Total number of untracked files when the untracked listing was capped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub untracked_total: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Checkpoint {
    pub id: String,
    pub turn: String,
    pub index: u32,
    pub ts: i64,
    pub label: String,
    pub files: u32,
    pub conversation: RewindCap,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgTerminal {
    pub id: String,
    pub command: String,
    pub cwd: String,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgGoal {
    pub id: String,
    pub text: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgSchedule {
    pub id: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgQueueItem {
    pub id: String,
    pub text: String,
    pub ts: i64,
}

/// Dispatch state of one Hub-queued message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum QueueItemState {
    /// Waiting for the session to become idle.
    Queued,
    /// Handed to the engine; removed once the engine accepted it.
    Dispatching,
    /// The engine or the Hub refused it; it stays in place with `error` until the user sends or removes it.
    Failed,
    /// The Hub restarted while it was being handed over, so whether the engine got it is unknown.
    /// It is never sent again on its own.
    Unknown,
}

/// Extra facts about a Hub-queued message, keyed by queue id. Hubs with
/// `HubFeatures.queueDispatchState` add them to the serialized `bg` object as `bg.queueMeta`
/// (engine-native queue entries have none).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgQueueMeta {
    pub id: String,
    pub state: QueueItemState,
    /// Error code of the last failed hand-over.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// `TurnSendParams.clientOp` of the send that queued it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op: Option<String>,
    pub attachments: u32,
    pub refs: u32,
    pub comments: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgState {
    pub terminals: Vec<BgTerminal>,
    pub goals: Vec<BgGoal>,
    pub schedules: Vec<BgSchedule>,
    pub queue: Vec<BgQueueItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvSkill {
    pub name: String,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvPlugin {
    pub name: String,
    pub state: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EnvMcpState {
    Connected,
    NeedsAuth,
    Failed,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvMcp {
    pub name: String,
    pub state: EnvMcpState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum EnvCommandSource {
    Builtin,
    Skill,
    Prompt,
    Extension,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvCommand {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desc: Option<String>,
    pub source: EnvCommandSource,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvState {
    pub skills: Vec<EnvSkill>,
    pub plugins: Vec<EnvPlugin>,
    pub mcp: Vec<EnvMcp>,
    pub commands: Vec<EnvCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsEntry {
    pub name: String,
    pub dir: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed: Option<bool>,
}
