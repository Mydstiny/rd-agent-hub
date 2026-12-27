use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::errors::ErrorBody;
use crate::events::EventKind;
use crate::models::{
    ApprovalOption, BgState, BlobRef, Checkpoint, DeviceRole, EnvState, FsEntry, GitPr, GitState,
    HarnessId, HarnessInfo, HarnessSource, HubInfo, Item, ModelInfo, NormMode, Project,
    ProtocolRange, QuestionAnswer, Quota, SessionConfig, SessionControl, SessionSummary, Turn,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RequestTag {
    Req,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ResponseTag {
    Res,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum EventTag {
    Ev,
}

/// All RPC method names defined in Hub Protocol v2 (02-protocol.md section 8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub enum MethodName {
    #[serde(rename = "hub.hello")]
    HubHello,
    #[serde(rename = "blob.begin")]
    BlobBegin,
    #[serde(rename = "hub.state")]
    HubState,
    #[serde(rename = "hub.setCap")]
    HubSetCap,
    #[serde(rename = "harness.setSource")]
    HarnessSetSource,
    #[serde(rename = "session.openInApp")]
    SessionOpenInApp,
    #[serde(rename = "op.read")]
    OpRead,
    #[serde(rename = "device.renew")]
    DeviceRenew,
    #[serde(rename = "device.rename")]
    DeviceRename,
    #[serde(rename = "harness.models")]
    HarnessModels,
    #[serde(rename = "quota.read")]
    QuotaRead,
    #[serde(rename = "project.list")]
    ProjectList,
    #[serde(rename = "project.browse")]
    ProjectBrowse,
    #[serde(rename = "fs.list")]
    FsList,
    #[serde(rename = "fs.read")]
    FsRead,
    #[serde(rename = "fs.search")]
    FsSearch,
    #[serde(rename = "session.list")]
    SessionList,
    #[serde(rename = "session.read")]
    SessionRead,
    #[serde(rename = "session.watch")]
    SessionWatch,
    #[serde(rename = "session.create")]
    SessionCreate,
    #[serde(rename = "session.take")]
    SessionTake,
    #[serde(rename = "session.release")]
    SessionRelease,
    #[serde(rename = "session.rename")]
    SessionRename,
    #[serde(rename = "session.archive")]
    SessionArchive,
    #[serde(rename = "session.unarchive")]
    SessionUnarchive,
    #[serde(rename = "session.fork")]
    SessionFork,
    #[serde(rename = "session.compact")]
    SessionCompact,
    #[serde(rename = "session.config")]
    SessionConfig,
    #[serde(rename = "session.handoff")]
    SessionHandoff,
    #[serde(rename = "session.agents")]
    SessionAgents,
    #[serde(rename = "session.agentItems")]
    SessionAgentItems,
    #[serde(rename = "session.artifacts")]
    SessionArtifacts,
    #[serde(rename = "session.bg")]
    SessionBg,
    #[serde(rename = "session.bgStop")]
    SessionBgStop,
    #[serde(rename = "session.env")]
    SessionEnv,
    #[serde(rename = "turn.send")]
    TurnSend,
    #[serde(rename = "turn.interrupt")]
    TurnInterrupt,
    #[serde(rename = "queue.remove")]
    QueueRemove,
    /// Sends one Hub-queued message now under its original queue id, with its attachments, refs and
    /// comments. Optional: only Hubs whose `HubFeatures.queuePromote` is true accept it.
    #[serde(rename = "queue.promote")]
    QueuePromote,
    #[serde(rename = "approval.answer")]
    ApprovalAnswer,
    #[serde(rename = "question.answer")]
    QuestionAnswer,
    #[serde(rename = "git.state")]
    GitState,
    #[serde(rename = "git.diff")]
    GitDiff,
    #[serde(rename = "git.draft")]
    GitDraft,
    #[serde(rename = "git.commit")]
    GitCommit,
    #[serde(rename = "git.push")]
    GitPush,
    #[serde(rename = "git.pr")]
    GitPr,
    #[serde(rename = "worktree.remove")]
    WorktreeRemove,
    #[serde(rename = "checkpoint.list")]
    CheckpointList,
    #[serde(rename = "checkpoint.restore")]
    CheckpointRestore,
    #[serde(rename = "texthelper.bind")]
    TexthelperBind,
    #[serde(rename = "texthelper.snapshot")]
    TexthelperSnapshot,
    #[serde(rename = "texthelper.release")]
    TexthelperRelease,
}

impl MethodName {
    pub const ALL: &'static [&'static str] = &[
        "hub.hello",
        "blob.begin",
        "hub.state",
        "hub.setCap",
        "harness.setSource",
        "session.openInApp",
        "op.read",
        "device.renew",
        "device.rename",
        "harness.models",
        "quota.read",
        "project.list",
        "project.browse",
        "fs.list",
        "fs.read",
        "fs.search",
        "session.list",
        "session.read",
        "session.watch",
        "session.create",
        "session.take",
        "session.release",
        "session.rename",
        "session.archive",
        "session.unarchive",
        "session.fork",
        "session.compact",
        "session.config",
        "session.handoff",
        "session.agents",
        "session.agentItems",
        "session.artifacts",
        "session.bg",
        "session.bgStop",
        "session.env",
        "turn.send",
        "turn.interrupt",
        "queue.remove",
        "queue.promote",
        "approval.answer",
        "question.answer",
        "git.state",
        "git.diff",
        "git.draft",
        "git.commit",
        "git.push",
        "git.pr",
        "worktree.remove",
        "checkpoint.list",
        "checkpoint.restore",
        "texthelper.bind",
        "texthelper.snapshot",
        "texthelper.release",
    ];

    pub fn requires_op(self) -> bool {
        matches!(
            self,
            Self::BlobBegin
                | Self::HubSetCap
                | Self::HarnessSetSource
                | Self::SessionOpenInApp
                | Self::DeviceRenew
                | Self::DeviceRename
                | Self::SessionCreate
                | Self::SessionTake
                | Self::SessionRelease
                | Self::SessionRename
                | Self::SessionArchive
                | Self::SessionUnarchive
                | Self::SessionFork
                | Self::SessionCompact
                | Self::SessionConfig
                | Self::SessionHandoff
                | Self::SessionBgStop
                | Self::TurnSend
                | Self::TurnInterrupt
                | Self::QueueRemove
                | Self::QueuePromote
                | Self::ApprovalAnswer
                | Self::QuestionAnswer
                | Self::GitDraft
                | Self::GitCommit
                | Self::GitPush
                | Self::GitPr
                | Self::WorktreeRemove
                | Self::CheckpointRestore
        )
    }

    /// Write methods that need an operator device whose effective cap is not `read_only`.
    /// `hub.setCap` is exempt from the cap half (it is how a `read_only` cap is raised again) and
    /// checks the operator role itself.
    pub fn requires_operator(self) -> bool {
        self.requires_op()
            && !matches!(
                self,
                Self::DeviceRenew | Self::DeviceRename | Self::HubSetCap
            )
    }

    pub fn allowed_in_texthelper_scope(self) -> bool {
        matches!(
            self,
            Self::HubHello
                | Self::HubState
                | Self::DeviceRenew
                | Self::TexthelperBind
                | Self::TexthelperSnapshot
                | Self::TexthelperRelease
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ClientFrame {
    pub t: RequestTag,
    pub id: String,
    pub m: MethodName,
    pub p: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ServerFrame {
    Response {
        t: ResponseTag,
        id: String,
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        r: Option<Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        e: Option<ErrorBody>,
    },
    Event {
        t: EventTag,
        seq: u64,
        ts: i64,
        k: EventKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        sid: Option<String>,
        d: Value,
    },
}

// --- 8.1 Connection & global ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionScope {
    #[default]
    Full,
    Texthelper,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HelloClientInfo {
    pub app: String,
    pub version: String,
    pub device: String,
    pub locale: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HelloResumeReq {
    pub seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubHelloParams {
    pub protocol: ProtocolRange,
    pub client: HelloClientInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<ConnectionScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<HelloResumeReq>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HelloDeviceSummary {
    pub id: String,
    pub name: String,
    pub role: DeviceRole,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HelloResumeResult {
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubHelloResult {
    pub protocol: u32,
    pub hub: HubInfo,
    pub device: HelloDeviceSummary,
    pub harnesses: Vec<HarnessInfo>,
    pub quotas: Vec<Quota>,
    pub seq: u64,
    pub resume: HelloResumeResult,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BlobBeginParams {
    pub name: String,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BlobBeginResult {
    pub upload_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubStateResult {
    pub hub: HubInfo,
    pub harnesses: Vec<HarnessInfo>,
    pub quotas: Vec<Quota>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum OpState {
    Running,
    Done,
    Failed,
    Unknown,
    NotFound,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OpReadParams {
    pub op: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OpReadResult {
    pub state: OpState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeviceRenewParams {
    pub csr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeviceRenewResult {
    pub certificate: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeviceRenameParams {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelsParams {
    pub harness: HarnessId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelsResult {
    pub models: Vec<ModelInfo>,
}

/// `harness.setSource`: whose conversations of an engine are listed on this computer.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSetSourceParams {
    pub harness: HarnessId,
    pub source: HarnessSource,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSetSourceResult {
    pub harness: HarnessInfo,
}

/// `hub.setCap` params: the new global permission cap for the computer (persisted to
/// `config.toml`, broadcast as `hub.updated` with `HubInfo.cap`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubSetCapParams {
    pub cap: NormMode,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubSetCapResult {
    /// The cap now in force.
    pub cap: NormMode,
    /// The cap before this call (equal to `cap` when nothing changed).
    pub previous: NormMode,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaReadParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub harness: Option<HarnessId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaReadResult {
    pub quotas: Vec<Quota>,
}

// --- 8.2 Projects & files ---

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectListResult {
    pub projects: Vec<Project>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectBrowseParams {
    pub root: String,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectBrowseEntry {
    pub name: String,
    pub dir: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_repo: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_sessions: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectBrowseResult {
    pub entries: Vec<ProjectBrowseEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsListParams {
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsListResult {
    pub entries: Vec<FsEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsReadParams {
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsReadResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob: Option<BlobRef>,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsSearchParams {
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
    pub query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FsSearchResult {
    pub paths: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial: Option<bool>,
}

// --- 8.3 Sessions & 8.4 Turns ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum CommentSide {
    New,
    Old,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InlineComment {
    pub path: String,
    pub line: u32,
    pub side: CommentSide,
    pub text: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SendInput {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attachments: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refs: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comments: Option<Vec<InlineComment>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigPatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionListFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub harness: Option<HarnessId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub control: Option<SessionControl>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionListParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<SessionListFilter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionListResult {
    pub sessions: Vec<SessionSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionReadParams {
    pub sid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tail: Option<bool>,
    /// Upper bound for the serialized items of one page. Older clients omit it and get the Hub's
    /// safe default, which keeps a page well under the 4 MiB WebSocket message limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionReadResult {
    pub session: SessionSummary,
    pub turns: Vec<Turn>,
    pub items: Vec<Item>,
    pub more: bool,
    pub seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionWatchParams {
    pub sids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeOption {
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionCreateParams {
    pub harness: HarnessId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeOption>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<SessionConfigPatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first: Option<SendInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SidResult {
    pub sid: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionTakeParams {
    pub sid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fork: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<SessionConfigPatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SidParams {
    pub sid: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionRenameParams {
    pub sid: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkParams {
    pub sid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_item: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigParams {
    pub sid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fast: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigResult {
    pub config: SessionConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HandoffCarry {
    pub summary: bool,
    pub todos: bool,
    pub worktree: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionHandoffParams {
    pub sid: String,
    pub to: HarnessId,
    pub carry: HandoffCarry,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<SessionConfigPatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionAgentsResult {
    pub agents: Vec<Item>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionAgentItemsParams {
    pub sid: String,
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionAgentItemsResult {
    pub items: Vec<Item>,
    pub more: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionArtifactsResult {
    pub artifacts: Vec<Item>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionBgResult {
    pub bg: BgState,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionBgStopParams {
    pub sid: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionEnvResult {
    pub env: EnvState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SendWhen {
    Now,
    Steer,
    Queue,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnSendParams {
    pub sid: String,
    pub input: SendInput,
    pub when: SendWhen,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<SessionConfigPatch>,
    /// The client's operation id for this send. When the Hub queues the message it keeps this id
    /// next to the queue entry (`bg.queueMeta[].op`), so the client can match its pending row to the
    /// Hub entry even if `bg.updated` arrives before the RPC result. Older Hubs ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_op: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnSendResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueRemoveParams {
    pub sid: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueuePromoteParams {
    pub sid: String,
    /// Hub queue id from `bg.queue[].id`.
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnInterruptParams {
    pub sid: String,
    /// The turn the user meant to stop. When it is no longer the active turn the Hub interrupts
    /// nothing and answers `state: "ended"`. Older Hubs ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum InterruptState {
    /// The engine was asked to stop. The real outcome is the turn's terminal status
    /// (`turn.completed`), or the session leaving `external` for a desktop session.
    Requested,
    /// The targeted turn was already over (or another turn is running now); nothing was sent.
    Ended,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnInterruptResult {
    pub state: InterruptState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalAnswerParams {
    pub sid: String,
    pub approval_id: String,
    pub decision: ApprovalOption,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StateResult {
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuestionAnswerParams {
    pub sid: String,
    pub question_id: String,
    pub answers: BTreeMap<String, QuestionAnswer>,
}

// --- 8.5 Git, worktrees, checkpoints ---

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitStateResult {
    pub git: GitState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum DiffScope {
    Turn,
    Uncommitted,
    Branch,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffParams {
    pub sid: String,
    pub scope: DiffScope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// When `true` and `path` is absent, every text file in `files` carries its unified `-U3`
    /// patch inline (`GitDiffFile.patch`) so clients need a single round trip. Patches share a
    /// total budget of [`crate::MAX_ALL_PATCHES_BYTES`]; files beyond it keep their stats, get
    /// `patchOmitted: true`, and the result reports `truncated: true`. Ignored when `path` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub all_patches: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffFile {
    pub path: String,
    pub op: String,
    pub added: u32,
    pub removed: u32,
    pub binary: bool,
    /// Inline unified patch text (only with `allPatches: true`; absent for binary files).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<String>,
    /// `true` when the patch was left out because the response patch budget ran out or the
    /// single file was too large (only with `allPatches: true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_omitted: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffResult {
    pub files: Vec<GitDiffFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub patch: Option<BlobRef>,
    /// Single-path mode: the patch blob was cut at 2 MiB. `allPatches` mode: at least one patch
    /// was omitted for budget, or the untracked file list was capped (see `untrackedTotal`).
    pub truncated: bool,
    /// Total number of untracked files when the listed untracked files were capped at
    /// [`crate::MAX_UNTRACKED_LISTED`]; absent when every untracked file is listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub untracked_total: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitDraftResult {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitParams {
    pub sid: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paths: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitResult {
    pub commit: String,
    pub git: GitState,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitPrParams {
    pub sid: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitPrResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pr: Option<GitPr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeRemoveParams {
    pub sid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointListResult {
    pub checkpoints: Vec<Checkpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointRestoreParams {
    pub sid: String,
    pub id: String,
    pub code: bool,
    pub conversation: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointRestoredDetail {
    pub code: bool,
    pub conversation: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sid: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointRestoreResult {
    pub restored: CheckpointRestoredDetail,
    pub safety: String,
}

// --- 8.6 Text Input Helper ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TextHelperProtocol {
    Rdp,
    Rustdesk,
    Vnc,
    Moonlight,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperBindParams {
    pub protocol: TextHelperProtocol,
    pub connection_key: String,
    pub owner_nonce: String,
    pub display_id: u32,
    pub frame_width: u32,
    pub frame_height: u32,
    pub protocol_session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperBindResult {
    pub lease: String,
    pub ttl_ms: u64,
    pub runtime: String,
    pub desktop_binding: String,
    pub binding_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperSnapshotParams {
    pub lease: String,
    pub owner_nonce: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperRect {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TextHelperInputKind {
    Password,
    Text,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperTarget {
    pub focus_token: String,
    pub editable: bool,
    pub read_only: bool,
    pub enabled: bool,
    pub visible: bool,
    pub input_kind: TextHelperInputKind,
    pub control_rect: Option<TextHelperRect>,
    pub caret_rect: Option<TextHelperRect>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperSnapshotResult {
    pub runtime: String,
    pub binding_id: String,
    pub desktop_binding: String,
    pub protocol_session_id: String,
    pub display_id: u32,
    pub frame_width: u32,
    pub frame_height: u32,
    pub owner_nonce: String,
    pub sequence: u64,
    pub available: bool,
    pub reason: String,
    pub focus: bool,
    pub geometry: bool,
    pub target: Option<TextHelperTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperReleaseParams {
    pub lease: String,
}
