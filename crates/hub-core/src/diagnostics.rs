use crate::config::HubConfig;
use crate::error::HubResult;
use crate::paths::{HubPaths, write_private_file};
use crate::probe::DoctorHarnessReport;
use crate::runtime::HubRuntime;
use crate::storage::{Database, now_ms};
use crate::worktree::{WorktreeDiskUsage, dir_size_bytes, list_managed_worktrees};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

const MAX_DIAGNOSTIC_LOG_FILES: usize = 3;
const MAX_LOG_FILE_EXCERPT_BYTES: usize = 256 * 1024;
const UNREFERENCED_BLOB_TTL_MS: i64 = 3600 * 1000;
const BLOB_SWEEP_KEY: &str = "blob_sweep_at";
const BLOB_SWEEP_INTERVAL_MS: i64 = 24 * 3600 * 1000;
const ARCHIVED_RETENTION_MS: i64 = 30 * 24 * 3600 * 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticLogExcerpt {
    pub filename: String,
    pub truncated: bool,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub harnesses: Vec<DoctorHarnessReport>,
    pub logs: Vec<DiagnosticLogExcerpt>,
}

/// Redacts potentially sensitive tokens, keys, PEM blocks, invite/SAS secrets, fingerprints,
/// and full paths from log lines before including them in diagnostics or logs (03-hub.md section 18).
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
        // Redact all rdhub://pair URIs
        s = redact_prefixed_tokens(&s, "rdhub://pair?");
        s = redact_prefixed_tokens(&s, "rdhub://pair");
        // Redact bearer / API keys / tokens
        for prefix in [
            "Bearer ",
            "sk-",
            "ghp_",
            "gho_",
            "github_pat_",
            "xoxb-",
            "xoxp-",
        ] {
            s = redact_prefixed_tokens(&s, prefix);
        }
        // Redact SAS codes and explicit fingerprint fields
        for prefix in [
            "sas=",
            "SAS=",
            "sas: ",
            "SAS: ",
            "\"sas\":\"",
            "\"sas\": \"",
            "caFingerprint=",
            "\"caFingerprint\":\"",
            "\"caFingerprint\": \"",
            "fingerprint=",
            "\"fingerprint\":\"",
            "\"fingerprint\": \"",
        ] {
            s = redact_prefixed_tokens(&s, prefix);
        }
        // Redact 64-hex SHA-256 digests/fingerprints
        s = redact_hex64_tokens(&s);
        // Redact absolute host paths
        s = redact_absolute_paths(&s);
        out.push(s);
    }
    out.join("\n")
}

fn redact_prefixed_tokens(s: &str, prefix: &str) -> String {
    const MARKER: &str = "[REDACTED]";
    let mut res = s.to_string();
    let mut search_from = 0usize;
    while search_from < res.len() {
        let Some(rel_pos) = res[search_from..].find(prefix) else {
            break;
        };
        let pos = search_from + rel_pos;
        let start = pos + prefix.len();
        let end = res[start..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | ')' | '}'))
            .map(|rel| start + rel)
            .unwrap_or(res.len());
        if end > start {
            if &res[start..end] != MARKER {
                res.replace_range(start..end, MARKER);
                search_from = start + MARKER.len();
            } else {
                search_from = end;
            }
        } else {
            search_from = start;
        }
    }
    res
}

fn redact_hex64_tokens(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_hexdigit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                i += 1;
            }
            let len = i - start;
            let prev_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
            let next_ok = i == bytes.len() || !bytes[i].is_ascii_alphanumeric();
            if len == 64 && prev_ok && next_ok {
                out.push_str("[REDACTED_HASH]");
            } else {
                out.push_str(&s[start..i]);
            }
        } else {
            let ch = s[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

fn redact_absolute_paths(s: &str) -> String {
    let mut res = s.to_string();
    for prefix in [
        "/Users/",
        "/home/",
        "/Volumes/",
        "/private/var/",
        "/var/folders/",
        "C:\\Users\\",
        "C:/Users/",
    ] {
        let mut search_from = 0usize;
        while search_from < res.len() {
            let Some(rel_pos) = res[search_from..].find(prefix) else {
                break;
            };
            let pos = search_from + rel_pos;
            let end = res[pos..]
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | ')' | ']' | '}')
                })
                .map(|rel| pos + rel)
                .unwrap_or(res.len());
            let path_slice = &res[pos..end];
            let basename = path_slice
                .rsplit(['/', '\\'])
                .next()
                .filter(|b| !b.is_empty())
                .unwrap_or("path");
            let replacement = format!("<redacted>/{basename}");
            res.replace_range(pos..end, &replacement);
            search_from = pos + replacement.len();
        }
    }
    res
}

fn sanitize_storage_stats_for_bundle(mut stats: StorageStats) -> StorageStats {
    for wt in &mut stats.worktrees {
        let segs: Vec<&str> = wt
            .path
            .split(['/', '\\'])
            .filter(|s| !s.is_empty())
            .collect();
        let tail = if segs.len() >= 2 {
            format!("{}/{}", segs[segs.len() - 2], segs[segs.len() - 1])
        } else if let Some(last) = segs.last() {
            (*last).to_string()
        } else {
            "worktree".to_string()
        };
        wt.path = format!("<worktree>/{tail}");
    }
    stats
}

fn sanitize_harnesses_for_bundle(
    mut harnesses: Vec<DoctorHarnessReport>,
) -> Vec<DoctorHarnessReport> {
    for h in &mut harnesses {
        if let Some(ref exe) = h.executable {
            let basename = Path::new(exe)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("binary");
            h.executable = Some(format!("<redacted>/{basename}"));
        }
    }
    harnesses
}

/// Computes storage statistics strictly read-only (safe for offline `hub-cli` without touching DB writes).
pub fn compute_storage_stats_read_only(
    paths: &HubPaths,
    cfg: &HubConfig,
    db: Option<&Database>,
) -> HubResult<StorageStats> {
    let db_path = paths.db_file();
    let wal_path = db_path.with_extension("sqlite-wal");
    let db_bytes = fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
    let wal_bytes = fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);

    let blobs_dir = paths.blobs_dir();
    let blobs_bytes = dir_size_bytes(&blobs_dir);
    let blobs_count = fs::read_dir(&blobs_dir)
        .map(|rd| rd.flatten().filter(|e| e.path().is_file()).count())
        .unwrap_or(0);

    let worktrees = list_managed_worktrees(&cfg.worktree_dir);
    let worktrees_bytes: u64 = worktrees.iter().map(|w| w.bytes).sum();
    let table_counts = match db {
        Some(d) => d.table_row_counts()?,
        None => BTreeMap::new(),
    };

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

/// Collects sanitized log excerpts strictly read-only from `paths.logs_dir()`.
pub fn collect_redacted_log_excerpts(paths: &HubPaths) -> Vec<DiagnosticLogExcerpt> {
    let mut log_files: Vec<(std::time::SystemTime, String, std::path::PathBuf)> =
        fs::read_dir(paths.logs_dir())
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let p = e.path();
                if !p.is_file() {
                    return None;
                }
                let name = e.file_name().to_string_lossy().into_owned();
                if !name.starts_with("hub.log") {
                    return None;
                }
                let mtime = fs::metadata(&p).ok()?.modified().ok()?;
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
    logs
}

/// Builds a redacted diagnostics bundle strictly read-only when the daemon is stopped.
pub fn build_diagnostic_bundle_read_only(
    paths: &HubPaths,
    cfg: &HubConfig,
    db: Option<&Database>,
    harnesses: Vec<DoctorHarnessReport>,
) -> HubResult<DiagnosticBundle> {
    let storage =
        sanitize_storage_stats_for_bundle(compute_storage_stats_read_only(paths, cfg, db)?);
    let harnesses = sanitize_harnesses_for_bundle(harnesses);
    let (instance, paired_devices_count, roots_count) = match db {
        Some(d) => {
            let inst = d
                .get_meta("instance_id")?
                .unwrap_or_else(|| "uninitialized".to_string());
            let devs = d.list_devices()?;
            let roots = d.list_roots()?;
            (
                inst,
                devs.iter().filter(|d| !d.revoked).count(),
                roots.len(),
            )
        }
        None => ("uninitialized".to_string(), 0, 0),
    };

    Ok(DiagnosticBundle {
        exported_at: now_ms(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: hub_proto::PROTOCOL_VERSION,
        instance,
        os: crate::network::current_host_os(),
        port: cfg.port,
        paused: cfg.paused,
        rejected_connections: 0,
        active_connections: 0,
        paired_devices_count,
        roots_count,
        storage,
        harnesses,
        logs: collect_redacted_log_excerpts(paths),
    })
}

impl HubRuntime {
    /// Computes storage footprint of DB, WAL, blobs, managed worktrees, and table row counts.
    pub fn storage_stats(&self) -> HubResult<StorageStats> {
        let cfg = self.config.read().unwrap().clone();
        compute_storage_stats_read_only(&self.paths, &cfg, Some(&self.db))
    }

    /// Removes unreferenced blobs older than 1 hour and archived-session exclusive blobs
    /// older than 30 days from disk and SQLite (02-protocol.md section 9). Reads every item body:
    /// call it from a blocking thread. The maintenance loop uses [`HubRuntime::sweep_blobs`].
    pub fn cleanup_unused_blobs(&self) -> HubResult<usize> {
        let now = now_ms();
        // Recorded before the work: a sweep that keeps failing must not retry every minute.
        self.db.set_meta(BLOB_SWEEP_KEY, &now.to_string())?;
        let mut ids = self
            .db
            .delete_stale_unreferenced_blobs(now.saturating_sub(UNREFERENCED_BLOB_TTL_MS))?;
        ids.extend(
            self.db
                .delete_archived_exclusive_blobs(now.saturating_sub(ARCHIVED_RETENTION_MS))?,
        );
        self.remove_blob_files(&ids)?;
        Ok(ids.len())
    }

    /// What the maintenance loop runs every minute: expired uploads each time, the rest of
    /// [`HubRuntime::cleanup_unused_blobs`] once a day. Returns whether the daily part ran.
    pub fn sweep_blobs(&self) -> HubResult<bool> {
        let now = now_ms();
        let last = self
            .db
            .get_meta(BLOB_SWEEP_KEY)?
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        // `abs`: a clock that was set back must not stop the sweep for good.
        if (now - last).abs() >= BLOB_SWEEP_INTERVAL_MS {
            self.cleanup_unused_blobs()?;
            return Ok(true);
        }
        let ids = self
            .db
            .delete_stale_unreferenced_blobs(now.saturating_sub(UNREFERENCED_BLOB_TTL_MS))?;
        self.remove_blob_files(&ids)?;
        Ok(false)
    }

    fn remove_blob_files(&self, ids: &[String]) -> HubResult<()> {
        for id in ids {
            // Stored again in the meantime: the file is in use.
            if self.db.get_blob(id)?.is_none() {
                let _ = fs::remove_file(self.blobs.blob_path(id));
            }
        }
        Ok(())
    }

    /// Removes checkpoints older than 30 days from SQLite and their git refs.
    pub async fn cleanup_old_checkpoints(&self) -> HubResult<usize> {
        let cutoff = now_ms().saturating_sub(ARCHIVED_RETENTION_MS);
        let deleted = self.db.delete_old_checkpoints(cutoff)?;
        let env = self.login_env.read().unwrap().clone();
        for cp in &deleted {
            if let Ok((cwd, _, _)) = self.resolve_session_paths(&cp.sid) {
                let _ =
                    crate::checkpoints::delete_checkpoint_refs_for_id(&cwd, &env, &cp.sid, &cp.id)
                        .await;
            }
        }
        Ok(deleted.len())
    }

    /// Builds a redacted diagnostics bundle (zero DB rows, zero blobs, zero credentials,
    /// zero conversation contents; 03-hub.md section 18).
    pub fn build_diagnostic_bundle(&self) -> HubResult<DiagnosticBundle> {
        let cfg = self.config.read().unwrap().clone();
        let storage = sanitize_storage_stats_for_bundle(self.storage_stats()?);
        let devices = self.db.list_devices()?;
        let roots = self.db.list_roots()?;
        let logs = collect_redacted_log_excerpts(&self.paths);

        Ok(DiagnosticBundle {
            exported_at: now_ms(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: hub_proto::PROTOCOL_VERSION,
            instance: self.pki.instance_id().to_string(),
            os: crate::network::current_host_os(),
            port: self.current_port(),
            paused: cfg.paused,
            rejected_connections: self
                .rejected_connections
                .load(std::sync::atomic::Ordering::Relaxed),
            active_connections: self.active_connection_count(),
            paired_devices_count: devices.iter().filter(|d| !d.revoked).count(),
            roots_count: roots.len(),
            storage,
            harnesses: sanitize_harnesses_for_bundle(self.doctor_reports()),
            logs,
        })
    }

    pub fn export_diagnostics(&self, out_path: &Path) -> HubResult<DiagnosticBundle> {
        let bundle = self.build_diagnostic_bundle()?;
        let json_bytes = serde_json::to_vec_pretty(&bundle)?;
        write_private_file(out_path, &json_bytes)?;
        Ok(bundle)
    }

    /// Exports a redacted `.zip` diagnostics archive containing `diagnostics.json`
    /// and separate redacted `logs/<filename>` files.
    pub fn export_diagnostics_zip(&self, out_path: &Path) -> HubResult<DiagnosticBundle> {
        let bundle = self.build_diagnostic_bundle()?;
        let json_bytes = serde_json::to_vec_pretty(&bundle)?;
        let mut entries: Vec<(String, Vec<u8>)> =
            vec![("diagnostics.json".to_string(), json_bytes)];
        for log in &bundle.logs {
            entries.push((
                format!("logs/{}", log.filename),
                log.content.as_bytes().to_vec(),
            ));
        }
        let zip_bytes = build_stored_zip(&entries);
        write_private_file(out_path, &zip_bytes)?;
        Ok(bundle)
    }
}

/// Pure-Rust ZIP archive writer (store method 0, IEEE CRC-32) with zero external dependencies.
pub fn build_stored_zip(entries: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for (name, data) in entries {
        let local_offset = out.len() as u32;
        let crc = crc32_ieee(data);
        let size = data.len() as u32;
        let name_bytes = name.as_bytes();
        let name_len = name_bytes.len() as u16;

        // Local file header
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes()); // version needed
        out.extend_from_slice(&0x0800u16.to_le_bytes()); // UTF-8 filename flag
        out.extend_from_slice(&0u16.to_le_bytes()); // method 0 = store
        out.extend_from_slice(&0u16.to_le_bytes()); // mod time
        out.extend_from_slice(&0u16.to_le_bytes()); // mod date
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // extra len
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(data);

        // Central directory header
        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&20u16.to_le_bytes()); // version made by
        central.extend_from_slice(&20u16.to_le_bytes()); // version needed
        central.extend_from_slice(&0x0800u16.to_le_bytes()); // UTF-8 flag
        central.extend_from_slice(&0u16.to_le_bytes()); // method 0
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&crc.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&name_len.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes()); // extra len
        central.extend_from_slice(&0u16.to_le_bytes()); // comment len
        central.extend_from_slice(&0u16.to_le_bytes()); // disk start
        central.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
        central.extend_from_slice(&0u32.to_le_bytes()); // external attrs
        central.extend_from_slice(&local_offset.to_le_bytes());
        central.extend_from_slice(name_bytes);
    }

    let central_offset = out.len() as u32;
    let central_size = central.len() as u32;
    let count = entries.len() as u16;
    out.extend_from_slice(&central);

    // End of central directory record
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // disk number
    out.extend_from_slice(&0u16.to_le_bytes()); // central dir disk
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&central_size.to_le_bytes());
    out.extend_from_slice(&central_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // comment len
    out
}

fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}
