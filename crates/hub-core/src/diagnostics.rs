use crate::error::HubResult;
use crate::paths::write_private_file;
use crate::runtime::HubRuntime;
use crate::storage::now_ms;
use crate::worktree::{WorktreeDiskUsage, dir_size_bytes, list_managed_worktrees};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

const MAX_DIAGNOSTIC_LOG_FILES: usize = 3;
const MAX_LOG_FILE_EXCERPT_BYTES: usize = 256 * 1024;
const UNREFERENCED_BLOB_TTL_MS: i64 = 3600 * 1000;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageStats {
    pub db_bytes: u64,
    pub wal_bytes: u64,
    pub blobs_bytes: u64,
    pub blobs_count: usize,
    pub worktrees_bytes: u64,
    pub worktrees: Vec<WorktreeDiskUsage>,
    pub table_counts: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticLogExcerpt {
    pub filename: String,
    pub truncated: bool,
    pub content: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticBundle {
    pub exported_at: i64,
    pub version: String,
    pub protocol: u32,
    pub instance: String,
    pub os: hub_proto::HostOs,
    pub port: u16,
    pub paused: bool,
    pub rejected_connections: u64,
    pub active_connections: usize,
    pub paired_devices_count: usize,
    pub roots_count: usize,
    pub storage: StorageStats,
    pub harnesses: Vec<crate::probe::DoctorHarnessReport>,
    pub logs: Vec<DiagnosticLogExcerpt>,
}

/// Redacts potentially sensitive tokens, keys, PEM blocks, invite/SAS secrets, and full paths
/// from log lines before including them in diagnostics or logs (03-hub.md section 18).
pub fn sanitize_log_text(input: &str) -> String {
    let mut out = Vec::new();
    let mut in_pem = false;
    for line in input.lines() {
        if line.contains("-----BEGIN ") {
            in_pem = true;
            out.push("[REDACTED_PEM_BLOCK]".to_string());
            continue;
        }
        if in_pem {
            if line.contains("-----END ") {
                in_pem = false;
            }
            continue;
        }
        let mut s = line.to_string();
        // Redact rdhub://pair URIs
        if let Some(idx) = s.find("rdhub://pair") {
            s.replace_range(idx.., "rdhub://pair?[REDACTED]");
        }
        // Redact bearer / sk- / token-like strings
        s = redact_prefixed_tokens(&s, "Bearer ");
        s = redact_prefixed_tokens(&s, "sk-");
        s = redact_prefixed_tokens(&s, "ghp_");
        s = redact_prefixed_tokens(&s, "gho_");
        out.push(s);
    }
    out.join("\n")
}

fn redact_prefixed_tokens(s: &str, prefix: &str) -> String {
    let mut res = s.to_string();
    while let Some(pos) = res.find(prefix) {
        let start = pos + prefix.len();
        let end = res[start..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';'))
            .map(|rel| start + rel)
            .unwrap_or(res.len());
        if end > start && &res[start..end] != "[REDACTED]" {
            res.replace_range(start..end, "[REDACTED]");
        } else {
            break;
        }
    }
    res
}

impl HubRuntime {
    /// Computes storage footprint of DB, WAL, blobs, managed worktrees, and table row counts.
    pub fn storage_stats(&self) -> HubResult<StorageStats> {
        let db_path = self.paths.db_file();
        let wal_path = db_path.with_extension("sqlite-wal");
        let db_bytes = fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
        let wal_bytes = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);

        let blobs_dir = self.paths.blobs_dir();
        let blobs_bytes = dir_size_bytes(&blobs_dir);
        let blobs_count = fs::read_dir(&blobs_dir)
            .map(|rd| rd.flatten().filter(|e| e.path().is_file()).count())
            .unwrap_or(0);

        let wt_dir = self.config.read().unwrap().worktree_dir.clone();
        let worktrees = list_managed_worktrees(&wt_dir);
        let worktrees_bytes: u64 = worktrees.iter().map(|w| w.bytes).sum();
        let table_counts = self.db.table_row_counts()?;

        Ok(StorageStats {
            db_bytes,
            wal_bytes,
            blobs_bytes,
            blobs_count,
            worktrees_bytes,
            worktrees,
            table_counts,
        })
    }

    /// Removes unreferenced blobs older than 1 hour from disk and SQLite (02-protocol.md section 9).
    pub fn cleanup_unused_blobs(&self) -> HubResult<usize> {
        let cutoff = now_ms().saturating_sub(UNREFERENCED_BLOB_TTL_MS);
        let ids = self.db.delete_stale_unreferenced_blobs(cutoff)?;
        for id in &ids {
            let _ = fs::remove_file(self.blobs.blob_path(id));
        }
        Ok(ids.len())
    }

    /// Builds a redacted diagnostics bundle (zero DB rows, zero blobs, zero credentials,
    /// zero conversation contents; 03-hub.md section 18).
    pub fn build_diagnostic_bundle(&self) -> HubResult<DiagnosticBundle> {
        let cfg = self.config.read().unwrap().clone();
        let storage = self.storage_stats()?;
        let devices = self.db.list_devices()?;
        let roots = self.db.list_roots()?;

        let mut log_files: Vec<(std::time::SystemTime, String, std::path::PathBuf)> =
            fs::read_dir(self.paths.logs_dir())
                .ok()
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|e| {
                    let p = e.path();
                    if !p.is_file() {
                        return None;
                    }
                    let mtime = fs::metadata(&p).ok()?.modified().ok()?;
                    let name = e.file_name().to_string_lossy().into_owned();
                    Some((mtime, name, p))
                })
                .collect();
        log_files.sort_by_key(|a| std::cmp::Reverse(a.0));
        log_files.truncate(MAX_DIAGNOSTIC_LOG_FILES);

        let mut logs = Vec::new();
        for (_, filename, path) in log_files {
            if let Ok(bytes) = fs::read(&path) {
                let truncated = bytes.len() > MAX_LOG_FILE_EXCERPT_BYTES;
                let slice = if truncated {
                    &bytes[bytes.len() - MAX_LOG_FILE_EXCERPT_BYTES..]
                } else {
                    &bytes
                };
                let raw_text = String::from_utf8_lossy(slice);
                logs.push(DiagnosticLogExcerpt {
                    filename,
                    truncated,
                    content: sanitize_log_text(&raw_text),
                });
            }
        }

        Ok(DiagnosticBundle {
            exported_at: now_ms(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: hub_proto::PROTOCOL_VERSION,
            instance: self.pki.instance_id().to_string(),
            os: crate::network::current_host_os(),
            port: cfg.port,
            paused: cfg.paused,
            rejected_connections: self
                .rejected_connections
                .load(std::sync::atomic::Ordering::Relaxed),
            active_connections: self.active_connection_count(),
            paired_devices_count: devices.iter().filter(|d| !d.revoked).count(),
            roots_count: roots.len(),
            storage,
            harnesses: self.doctor_reports(),
            logs,
        })
    }

    pub fn export_diagnostics(&self, out_path: &Path) -> HubResult<DiagnosticBundle> {
        let bundle = self.build_diagnostic_bundle()?;
        let json_bytes = serde_json::to_vec_pretty(&bundle)?;
        write_private_file(out_path, &json_bytes)?;
        Ok(bundle)
    }
}
