pub mod blobs;
pub mod checkpoints;
pub mod config;
pub mod diagnostics;
pub mod env;
pub mod error;
pub mod fs_service;
pub mod git;
pub mod mdns;
pub mod network;
pub mod pairing;
pub mod paths;
pub mod pki;
pub mod probe;
pub mod quota;
pub mod rpc_services;
pub mod runtime;
pub mod server;
pub mod sessions;
pub mod spectate;
pub mod storage;
pub mod worktree;
pub mod ws_session;

pub use config::{CompatMatrix, HarnessConfigEntry, HubConfig, ModulesConfig};
pub use diagnostics::{DiagnosticBundle, StorageStats};
pub use error::{HubError, HubResult};
pub use hub_adapters::HarnessAdapter;
pub use hub_texthelper::{
    ApprovedBinding, PendingTextBinding, PermissionState, TextHelperBackend, TextHelperManager,
    TextHelperStatus,
};
pub use mdns::MdnsAdvertiser;
pub use paths::HubPaths;
pub use pki::{PkiManager, compute_sas};
pub use runtime::{HubRuntime, RuntimeTuning};
pub use server::{RunningServer, start_server};
pub use spectate::{LogTailChunk, LogTailWatcher};
pub use worktree::{StoredWorktree, WorktreeDiskUsage};

use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Initializes daily-rolling file logging inside `paths.logs_dir()` plus stderr output (03-hub.md section 18).
pub fn init_logging(paths: &HubPaths, level: &str) -> Option<WorkerGuard> {
    let _ = paths.ensure_and_validate();
    let file_appender = tracing_appender::rolling::daily(paths.logs_dir(), "hub.log");
    let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));

    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(non_blocking)
                .with_ansi(false),
        )
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .try_init();

    Some(guard)
}
