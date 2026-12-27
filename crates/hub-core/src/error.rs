use hub_proto::{ErrorBody, ErrorCode};
use serde_json::Value;
use std::path::PathBuf;
use thiserror::Error;
use ulid::Ulid;

#[derive(Debug, Error)]
pub enum HubError {
    #[error("insecure data directory permissions at {path}: {reason}")]
    InsecurePermissions { path: PathBuf, reason: String },

    #[error("unsupported database schema version {found} (max supported {max_supported})")]
    UnsupportedSchemaVersion { found: u32, max_supported: u32 },

    #[error("another RD Agent Hub instance is already running for data directory {path}")]
    AlreadyRunning { path: PathBuf },

    #[error("protocol error {code:?}: {msg}")]
    Protocol {
        code: ErrorCode,
        msg: String,
        data: Option<Value>,
    },

    #[error("config error: {0}")]
    Config(String),

    #[error("pki error: {0}")]
    Pki(String),

    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type HubResult<T> = Result<T, HubError>;

impl HubError {
    pub fn protocol(code: ErrorCode, msg: impl Into<String>) -> Self {
        Self::Protocol {
            code,
            msg: msg.into(),
            data: None,
        }
    }

    pub fn protocol_with_data(code: ErrorCode, msg: impl Into<String>, data: Value) -> Self {
        Self::Protocol {
            code,
            msg: msg.into(),
            data: Some(data),
        }
    }

    pub fn into_error_body(self) -> ErrorBody {
        match self {
            Self::Protocol { code, msg, data } => ErrorBody { code, msg, data },
            other => {
                let ref_id = short_error_ref();
                tracing::error!(error_ref = %ref_id, err = %other, "internal hub error");
                ErrorBody {
                    code: ErrorCode::Internal,
                    msg: "Internal hub error".to_string(),
                    data: Some(serde_json::json!({ "ref": ref_id })),
                }
            }
        }
    }
}

pub fn short_error_ref() -> String {
    let id = Ulid::new().to_string();
    id[id.len().saturating_sub(8)..].to_lowercase()
}
