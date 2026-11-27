use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Protocol error codes (02-protocol.md section 11).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    HelloRequired,
    ProtocolUnsupported,
    BadRequest,
    Forbidden,
    CapExceeded,
    NotFound,
    PathOutsideRoot,
    HarnessMissing,
    HarnessNotReady,
    HarnessNotLoggedIn,
    HarnessSpawnFailed,
    HarnessCrashed,
    HarnessProtocolError,
    CapabilityUnavailable,
    SessionBusy,
    SessionBusyElsewhere,
    SessionNotManaged,
    AlreadyResolved,
    Expired,
    OpConflict,
    TooManyRequests,
    TooManySessions,
    NotARepo,
    GitFailed,
    WorktreeDirty,
    PushRejected,
    NoRemote,
    CheckpointUnavailable,
    FileTooLarge,
    FileNotPreviewable,
    BlobRejected,
    UsageLimited,
    PairBusy,
    PairExpired,
    PairDenied,
    PairDisabled,
    PairCommitMismatch,
    PairCodeInvalid,
    PairLimit,
    ModuleDisabled,
    ScopeForbidden,
    TextBindingPending,
    CaptureBindingMismatch,
    LeaseExpired,
    LeaseLimit,
    Internal,
}

impl ErrorCode {
    pub const ALL: &'static [&'static str] = &[
        "HELLO_REQUIRED",
        "PROTOCOL_UNSUPPORTED",
        "BAD_REQUEST",
        "FORBIDDEN",
        "CAP_EXCEEDED",
        "NOT_FOUND",
        "PATH_OUTSIDE_ROOT",
        "HARNESS_MISSING",
        "HARNESS_NOT_READY",
        "HARNESS_NOT_LOGGED_IN",
        "HARNESS_SPAWN_FAILED",
        "HARNESS_CRASHED",
        "HARNESS_PROTOCOL_ERROR",
        "CAPABILITY_UNAVAILABLE",
        "SESSION_BUSY",
        "SESSION_BUSY_ELSEWHERE",
        "SESSION_NOT_MANAGED",
        "ALREADY_RESOLVED",
        "EXPIRED",
        "OP_CONFLICT",
        "TOO_MANY_REQUESTS",
        "TOO_MANY_SESSIONS",
        "NOT_A_REPO",
        "GIT_FAILED",
        "WORKTREE_DIRTY",
        "PUSH_REJECTED",
        "NO_REMOTE",
        "CHECKPOINT_UNAVAILABLE",
        "FILE_TOO_LARGE",
        "FILE_NOT_PREVIEWABLE",
        "BLOB_REJECTED",
        "USAGE_LIMITED",
        "PAIR_BUSY",
        "PAIR_EXPIRED",
        "PAIR_DENIED",
        "PAIR_DISABLED",
        "PAIR_COMMIT_MISMATCH",
        "PAIR_CODE_INVALID",
        "PAIR_LIMIT",
        "MODULE_DISABLED",
        "SCOPE_FORBIDDEN",
        "TEXT_BINDING_PENDING",
        "CAPTURE_BINDING_MISMATCH",
        "LEASE_EXPIRED",
        "LEASE_LIMIT",
        "INTERNAL",
    ];
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub msg: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Device authentication failure codes returned in HTTP 401 bodies (03-hub.md section 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeviceAuthErrorCode {
    DeviceUnknown,
    DeviceRevoked,
    DeviceExpired,
}
