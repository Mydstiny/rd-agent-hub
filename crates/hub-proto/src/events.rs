use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{
    BgState, EnvState, GitState, HarnessInfo, HubInfo, Item, Quota, SessionSummary, SessionUsage,
    Turn,
};

/// Event kinds pushed on the primary WebSocket channel (02-protocol.md section 10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub enum EventKind {
    #[serde(rename = "session.upserted")]
    SessionUpserted,
    #[serde(rename = "session.removed")]
    SessionRemoved,
    #[serde(rename = "approval.pending")]
    ApprovalPending,
    #[serde(rename = "approval.resolved")]
    ApprovalResolved,
    #[serde(rename = "quota.updated")]
    QuotaUpdated,
    #[serde(rename = "harness.updated")]
    HarnessUpdated,
    #[serde(rename = "hub.updated")]
    HubUpdated,
    #[serde(rename = "device.revoked")]
    DeviceRevoked,
    #[serde(rename = "sync.reset")]
    SyncReset,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "turn.completed")]
    TurnCompleted,
    #[serde(rename = "item.started")]
    ItemStarted,
    #[serde(rename = "item.completed")]
    ItemCompleted,
    #[serde(rename = "item.updated")]
    ItemUpdated,
    #[serde(rename = "item.delta")]
    ItemDelta,
    #[serde(rename = "usage.updated")]
    UsageUpdated,
    #[serde(rename = "git.updated")]
    GitUpdated,
    #[serde(rename = "bg.updated")]
    BgUpdated,
    #[serde(rename = "env.updated")]
    EnvUpdated,
    #[serde(rename = "spectate.state")]
    SpectateState,
}

impl EventKind {
    pub const ALL: &'static [&'static str] = &[
        "session.upserted",
        "session.removed",
        "approval.pending",
        "approval.resolved",
        "quota.updated",
        "harness.updated",
        "hub.updated",
        "device.revoked",
        "sync.reset",
        "turn.started",
        "turn.completed",
        "item.started",
        "item.completed",
        "item.updated",
        "item.delta",
        "usage.updated",
        "git.updated",
        "bg.updated",
        "env.updated",
        "spectate.state",
    ];

    pub fn is_persistent(self) -> bool {
        !matches!(self, Self::ItemDelta)
    }

    pub fn is_index_level(self) -> bool {
        matches!(
            self,
            Self::SessionUpserted
                | Self::SessionRemoved
                | Self::ApprovalPending
                | Self::ApprovalResolved
                | Self::QuotaUpdated
                | Self::HarnessUpdated
                | Self::HubUpdated
                | Self::DeviceRevoked
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpsertedEvent {
    pub session: SessionSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionRemovedEvent {
    pub sid: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalPendingEvent {
    pub sid: String,
    pub item: Item,
    pub title: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PendingResolutionKind {
    Approval,
    Question,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalResolvedEvent {
    pub sid: String,
    pub id: String,
    pub kind: PendingResolutionKind,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QuotaUpdatedEvent {
    pub quota: Quota,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HarnessUpdatedEvent {
    pub harness: HarnessInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubUpdatedEvent {
    pub hub: HubInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnEvent {
    pub turn: Turn,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ItemEvent {
    pub item: Item,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ItemUpdatedEvent {
    pub id: String,
    pub patch: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ItemDeltaEvent {
    pub id: String,
    pub off: usize,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UsageUpdatedEvent {
    pub usage: SessionUsage,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitUpdatedEvent {
    pub git: GitState,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BgUpdatedEvent {
    pub bg: BgState,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnvUpdatedEvent {
    pub env: EnvState,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SpectateStateEvent {
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
