pub mod blobs;
pub mod checkpoints;
pub mod config;
pub mod diagnostics;
pub mod env;
pub mod error;
pub mod fs_service;
pub mod git;
mod history;
pub mod ipc;
mod lifecycle;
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
mod skydive;
pub mod spectate;
pub mod storage;
pub mod usage_scanner;
pub mod worktree;
pub mod ws_session;

pub use config::{CompatMatrix, HarnessConfigEntry, HubConfig, ModulesConfig};
pub use diagnostics::{DiagnosticBundle, StorageStats};
pub use error::{HubError, HubResult};
pub use hub_adapters::HarnessAdapter;
pub use hub_texthelper::AccessRequest;
pub use hub_texthelper::{
    ApprovedBinding, PendingTextBinding, PermissionState, TextHelperBackend, TextHelperManager,
    TextHelperStatus,
};
pub use ipc::{InstanceLock, RunningIpcServer, query_ipc, start_ipc_server};
pub use mdns::MdnsAdvertiser;
pub use paths::HubPaths;
pub use pki::{PkiManager, compute_sas};
pub use runtime::{HubRuntime, RuntimeTuning};
pub use server::{RunningServer, start_server};
pub use skydive::SKYDIVE_BUNDLE_ID;
pub use spectate::{LogTailChunk, LogTailWatcher};
pub use worktree::{StoredWorktree, WorktreeDiskUsage};

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Maximum per-day log file size (20 MiB, 03-hub.md section 18).
pub const MAX_DAILY_LOG_BYTES: u64 = 20 * 1024 * 1024;
/// Log retention window in days (7 days, 03-hub.md section 18).
pub const LOG_RETENTION_DAYS: u64 = 7;

struct BoundedDailyLogWriter {
    logs_dir: PathBuf,
    current_day: String,
    file: Option<File>,
    written_bytes: u64,
    capped_notified: bool,
}

impl BoundedDailyLogWriter {
    fn new(logs_dir: PathBuf) -> Self {
        Self {
            logs_dir,
            current_day: String::new(),
            file: None,
            written_bytes: 0,
            capped_notified: false,
        }
    }

    fn ensure_file(&mut self) -> std::io::Result<()> {
        let today = chrono::Local::now().format("%Y-%m-%d").to_string();
        if self.current_day == today && self.file.is_some() {
            return Ok(());
        }
        self.current_day = today.clone();
        self.capped_notified = false;
        let path = self.logs_dir.join(format!("hub.log.{today}"));
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let f = opts.open(&path)?;
        let _ = paths::enforce_file_mode_0600(&path);
        self.written_bytes = f.metadata().map(|m| m.len()).unwrap_or(0);
        self.file = Some(f);
        Ok(())
    }
}

impl Write for BoundedDailyLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.ensure_file()?;
        if self.written_bytes >= MAX_DAILY_LOG_BYTES {
            if !self.capped_notified
                && let Some(ref mut f) = self.file
            {
                let _ = f.write_all(b"\n[log daily 20 MiB cap reached; further entries suppressed until tomorrow]\n");
                self.capped_notified = true;
            }
            return Ok(buf.len());
        }
        let Some(ref mut f) = self.file else {
            return Ok(buf.len());
        };
        let remaining = (MAX_DAILY_LOG_BYTES - self.written_bytes) as usize;
        let to_write = buf.len().min(remaining);
        f.write_all(&buf[..to_write])?;
        self.written_bytes += to_write as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if let Some(ref mut f) = self.file {
            f.flush()?;
        }
        Ok(())
    }
}

/// Removes `hub.log*` files older than `max_days` inside `paths.logs_dir()`.
pub fn cleanup_old_logs(paths: &HubPaths, max_days: u64) -> usize {
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(max_days.saturating_mul(86_400)))
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let mut removed = 0usize;
    let Ok(entries) = fs::read_dir(paths.logs_dir()) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with("hub.log") {
            continue;
        }
        if let Ok(meta) = fs::metadata(&p)
            && let Ok(mtime) = meta.modified()
            && mtime < cutoff
            && fs::remove_file(&p).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Initializes daily-rolling bounded file logging (7-day retention, 20 MiB/day cap)
/// inside `paths.logs_dir()` plus stderr output (03-hub.md section 18).
pub fn init_logging(paths: &HubPaths, level: &str) -> Option<WorkerGuard> {
    let _ = paths.ensure_and_validate();
    let _ = cleanup_old_logs(paths, LOG_RETENTION_DAYS);
    let file_writer = BoundedDailyLogWriter::new(paths.logs_dir());
    let (non_blocking, guard) = tracing_appender::non_blocking(file_writer);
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
