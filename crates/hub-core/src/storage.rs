use crate::error::{HubError, HubResult};
use crate::paths::enforce_sqlite_sidecar_modes;
use hub_proto::{
    BlobRef, DeviceKind, DeviceRole, ErrorBody, EventKind, HarnessId, Item, NormMode, OpState,
    Project, Quota, SendInput, SessionControl, SessionPending, SessionStatus, SessionSummary, Turn,
    TurnStatus,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde_json::Value;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub const CURRENT_SCHEMA_VERSION: u32 = 1;
pub const EVENT_RETENTION_MAX_ROWS: usize = 50_000;
pub const EVENT_RETENTION_MAX_AGE_MS: i64 = 48 * 3600 * 1000;
pub const EVENT_RETENTION_MAX_BYTES: usize = 128 * 1024 * 1024;
pub const RECEIPT_RETENTION_MAX_AGE_MS: i64 = 24 * 3600 * 1000;
pub const RECEIPT_RETENTION_MAX_PER_DEVICE: usize = 5_000;
/// `last_error` of a queue head that waits because the turn before it failed.
pub const QUEUE_HELD_ERROR: &str = "PREVIOUS_TURN_FAILED";
const DRAIN_PENDING_PREFIX: &str = "desktop_drain:";
/// Item bodies read per step while looking for blob references.
const BLOB_SCAN_BATCH: i64 = 200;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct DeviceRecord {
    pub id: String,
    pub name: String,
    pub kind: DeviceKind,
    pub fingerprint: String,
    pub expires_at: i64,
    pub next_fingerprint: Option<String>,
    pub next_expires_at: Option<i64>,
    pub role: DeviceRole,
    pub cap: Option<NormMode>,
    pub created_at: i64,
    pub last_seen_at: i64,
    pub revoked: bool,
}

#[derive(Debug, Clone)]
pub struct StoredEvent {
    pub seq: u64,
    pub ts: i64,
    pub kind: EventKind,
    pub sid: Option<String>,
    pub body: Value,
}

#[derive(Debug, Clone)]
pub struct ReceiptRecord {
    pub device_id: String,
    pub op: String,
    pub method: String,
    pub params_hash: String,
    pub state: OpState,
    pub result_json: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct QueueRow {
    pub id: String,
    pub sid: String,
    pub device_id: String,
    pub input: SendInput,
    pub created_at: i64,
    /// Dispatch state; a row leaves the table only after the engine accepted it (A04).
    pub state: hub_proto::QueueItemState,
    /// `TurnSendParams.clientOp` of the send that queued it.
    pub client_op: Option<String>,
    /// Error code of the last failed hand-over.
    pub last_error: Option<String>,
}

/// Columns added to `queue` after v1 shipped. Added idempotently WITHOUT bumping `user_version`
/// (like `SECONDARY_INDEXES_SQL`): an older Hub build still opens the database and ignores them.
fn ensure_queue_dispatch_columns(conn: &Connection) -> HubResult<()> {
    let mut have: Vec<String> = Vec::new();
    {
        let mut stmt = conn.prepare("PRAGMA table_info(queue)")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
        for row in rows {
            have.push(row?);
        }
    }
    let wanted: [(&str, &str); 4] = [
        (
            "state",
            "ALTER TABLE queue ADD COLUMN state TEXT NOT NULL DEFAULT 'queued'",
        ),
        ("client_op", "ALTER TABLE queue ADD COLUMN client_op TEXT"),
        ("last_error", "ALTER TABLE queue ADD COLUMN last_error TEXT"),
        (
            "dispatch_started_at",
            "ALTER TABLE queue ADD COLUMN dispatch_started_at INTEGER",
        ),
    ];
    for (col, sql) in wanted {
        if !have.iter().any(|c| c == col) {
            conn.execute_batch(sql)?;
        }
    }
    Ok(())
}

fn queue_state_from_db(s: &str) -> hub_proto::QueueItemState {
    match s {
        "dispatching" => hub_proto::QueueItemState::Dispatching,
        "failed" => hub_proto::QueueItemState::Failed,
        "unknown" => hub_proto::QueueItemState::Unknown,
        _ => hub_proto::QueueItemState::Queued,
    }
}

fn queue_state_to_db(s: hub_proto::QueueItemState) -> &'static str {
    match s {
        hub_proto::QueueItemState::Queued => "queued",
        hub_proto::QueueItemState::Dispatching => "dispatching",
        hub_proto::QueueItemState::Failed => "failed",
        hub_proto::QueueItemState::Unknown => "unknown",
    }
}

const QUEUE_ROW_COLUMNS: &str =
    "id, sid, device_id, input_json, created_at, state, client_op, last_error";

fn queue_row_from_sql(r: &rusqlite::Row<'_>) -> rusqlite::Result<(QueueRow, String)> {
    let input_json: String = r.get(3)?;
    let state: String = r.get(5)?;
    Ok((
        QueueRow {
            id: r.get(0)?,
            sid: r.get(1)?,
            device_id: r.get(2)?,
            input: SendInput {
                text: String::new(),
                attachments: None,
                refs: None,
                comments: None,
            },
            created_at: r.get(4)?,
            state: queue_state_from_db(&state),
            client_op: r.get(6)?,
            last_error: r.get(7)?,
        },
        input_json,
    ))
}

fn finish_queue_row(parts: (QueueRow, String)) -> HubResult<QueueRow> {
    let (mut row, input_json) = parts;
    row.input = serde_json::from_str(&input_json)?;
    Ok(row)
}

#[derive(Debug, Clone)]
pub struct ProjectRow {
    pub id: String,
    pub path: String,
    pub name: String,
    pub root: String,
    pub last_active_at: i64,
    pub hidden: bool,
}

#[derive(Debug, Clone)]
pub struct SessionRow {
    pub sid: String,
    pub harness: HarnessId,
    pub native_id: String,
    pub project_id: String,
    pub summary: SessionSummary,
    pub archived: bool,
}

#[derive(Debug, Clone)]
pub struct BlobRow {
    pub id: String,
    pub mime: String,
    pub size: u64,
    pub name: Option<String>,
    pub created_at: i64,
    pub ref_count: i64,
    pub upload_state: String,
}

#[derive(Debug, Clone)]
pub struct CheckpointRow {
    pub id: String,
    pub sid: String,
    pub turn: String,
    pub commit_sha: String,
    pub created_at: i64,
    pub files: u32,
    pub kind: String,
}

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
    /// Separate read-only WAL connection for list-style reads (UI snapshots, device/root lists)
    /// so they never queue behind the writer mutex. `None` falls back to `conn`.
    reader: Option<Arc<Mutex<Connection>>>,
}

/// Secondary indexes added after v1 shipped. They are created idempotently on every open
/// WITHOUT bumping `user_version`, so an older Hub build can still open the same database
/// (it simply ignores the extra indexes) if the user downgrades.
const SECONDARY_INDEXES_SQL: &str = "
    CREATE INDEX IF NOT EXISTS idx_events_sid ON events(sid);
    CREATE INDEX IF NOT EXISTS idx_turns_sid_idx ON turns(sid, idx);
    CREATE INDEX IF NOT EXISTS idx_checkpoints_sid_created ON checkpoints(sid, created_at);
    CREATE INDEX IF NOT EXISTS idx_queue_sid ON queue(sid);
";

impl Database {
    /// Opens the SQLite database read-write and migrates schema if needed.
    /// Does NOT touch in-flight `running` receipts; only the primary daemon holding
    /// the exclusive `InstanceLock` should call `recover_inflight_receipts()`.
    pub fn open(path: &Path) -> HubResult<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;

        let user_version: u32 = conn.query_row("PRAGMA user_version;", [], |row| row.get(0))?;
        if user_version > CURRENT_SCHEMA_VERSION {
            return Err(HubError::UnsupportedSchemaVersion {
                found: user_version,
                max_supported: CURRENT_SCHEMA_VERSION,
            });
        }
        if user_version < 1 {
            migrate_v1(&conn)?;
        }
        conn.execute_batch(SECONDARY_INDEXES_SQL)?;
        ensure_queue_dispatch_columns(&conn)?;

        enforce_sqlite_sidecar_modes(path)?;
        let reader = open_reader_connection(path).map(|c| Arc::new(Mutex::new(c)));

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            reader,
        })
    }

    /// Connection for read-only list queries: the dedicated WAL reader when available.
    fn read_conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        match &self.reader {
            Some(r) => r.lock().unwrap(),
            None => self.conn.lock().unwrap(),
        }
    }

    /// Names of all indexes (diagnostics and tests).
    pub fn index_names(&self) -> HubResult<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Whether list reads go through a separate read-only connection.
    pub fn has_reader_connection(&self) -> bool {
        self.reader.is_some()
    }

    /// Runs `PRAGMA wal_checkpoint(TRUNCATE)`, returning `(busy, log_frames, checkpointed)`.
    pub fn wal_checkpoint_truncate(&self) -> HubResult<(i64, i64, i64)> {
        let conn = self.conn.lock().unwrap();
        let res = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?;
        Ok(res)
    }

    /// Opens an existing SQLite database strictly read-only (`SQLITE_OPEN_READ_ONLY` + `query_only = ON`).
    /// Safe for inspection tools when the daemon is stopped (never modifies schema or receipts).
    pub fn open_read_only(path: &Path) -> HubResult<Self> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA query_only = ON;",
        )?;

        let user_version: u32 = conn.query_row("PRAGMA user_version;", [], |row| row.get(0))?;
        if user_version > CURRENT_SCHEMA_VERSION {
            return Err(HubError::UnsupportedSchemaVersion {
                found: user_version,
                max_supported: CURRENT_SCHEMA_VERSION,
            });
        }

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            reader: None,
        })
    }

    /// Converts orphaned in-flight receipts from a prior crash/restart to `unknown` (02-protocol.md section 5.3).
    /// MUST ONLY be called by the single-instance primary daemon holding `InstanceLock`!
    pub fn recover_inflight_receipts(&self) -> HubResult<usize> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE receipts SET state = 'unknown' WHERE state = 'running'",
            [],
        )?;
        Ok(updated)
    }

    /// Resets zombie `managed`/`running`/`awaiting_*` sessions left behind by a prior daemon crash
    /// to `resumable`/`idle` on startup (P1-05). MUST ONLY be called while holding `InstanceLock`.
    pub fn reset_zombie_sessions(&self) -> HubResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<(String, String)> = {
            let mut stmt = tx.prepare(
                "SELECT sid, summary_json FROM sessions
                 WHERE archived = 0
                   AND (control = 'managed'
                        OR (control != 'external' AND status IN ('running', 'awaiting_approval', 'awaiting_input')))",
            )?;
            let mapped =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            let mut out = Vec::new();
            for row in mapped {
                out.push(row?);
            }
            out
        };

        let now = now_ms();
        let mut count = 0usize;
        for (sid, summary_json) in rows {
            settle_open_items(&tx, &sid)?;
            if let Ok(mut summary) = serde_json::from_str::<SessionSummary>(&summary_json) {
                if summary.control == SessionControl::Managed {
                    summary.control = SessionControl::Resumable;
                }
                if matches!(
                    summary.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingInput
                ) {
                    summary.status = SessionStatus::Idle;
                    summary.status_since = now;
                    hold_queue(&tx, &sid)?;
                }
                summary.live = None;
                summary.pending = SessionPending::default();
                summary.updated_at = now;
                let next_json = serde_json::to_string(&summary)?;
                tx.execute(
                    "UPDATE sessions
                     SET control = ?1, status = ?2, updated_at = ?3, summary_json = ?4
                     WHERE sid = ?5",
                    params![
                        encode_session_control(summary.control),
                        encode_session_status(summary.status),
                        now,
                        next_json,
                        sid,
                    ],
                )?;
                count += 1;
            }
        }
        // Also mark any orphaned running turns as failed
        tx.execute(
            "UPDATE turns SET status = 'failed', ended_at = COALESCE(ended_at, ?1) WHERE status = 'running'",
            [now],
        )?;
        tx.commit()?;
        Ok(count)
    }

    pub fn schema_version(&self) -> HubResult<u32> {
        let conn = self.conn.lock().unwrap();
        let v: u32 = conn.query_row("PRAGMA user_version;", [], |row| row.get(0))?;
        Ok(v)
    }

    pub fn journal_mode(&self) -> HubResult<String> {
        let conn = self.conn.lock().unwrap();
        let m: String = conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))?;
        Ok(m)
    }

    pub fn table_names(&self) -> HubResult<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    // --- meta ---

    pub fn get_meta(&self, key: &str) -> HubResult<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let val = conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()?;
        Ok(val)
    }

    pub fn delete_meta(&self, key: &str) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM meta WHERE key = ?1", [key])?;
        Ok(())
    }

    pub fn set_meta(&self, key: &str, value: &str) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // --- devices ---

    /// Atomically checks active device count < `max_devices` and inserts `dev` inside an IMMEDIATE transaction (P1-11).
    pub fn insert_device_if_under_limit(
        &self,
        dev: &DeviceRecord,
        max_devices: usize,
    ) -> HubResult<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count: i64 =
            tx.query_row("SELECT COUNT(*) FROM devices WHERE revoked = 0", [], |r| {
                r.get(0)
            })?;
        if (count as usize) >= max_devices {
            tx.rollback()?;
            return Ok(false);
        }
        tx.execute(
            "INSERT INTO devices (
                id, name, kind, fingerprint, expires_at,
                next_fingerprint, next_expires_at, role, cap,
                created_at, last_seen_at, revoked
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                dev.id,
                dev.name,
                encode_device_kind(dev.kind),
                dev.fingerprint,
                dev.expires_at,
                dev.next_fingerprint,
                dev.next_expires_at,
                encode_device_role(dev.role),
                dev.cap.map(encode_norm_mode),
                dev.created_at,
                dev.last_seen_at,
                if dev.revoked { 1i64 } else { 0i64 },
            ],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn insert_device(&self, dev: &DeviceRecord) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO devices (
                id, name, kind, fingerprint, expires_at,
                next_fingerprint, next_expires_at, role, cap,
                created_at, last_seen_at, revoked
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                dev.id,
                dev.name,
                encode_device_kind(dev.kind),
                dev.fingerprint,
                dev.expires_at,
                dev.next_fingerprint,
                dev.next_expires_at,
                encode_device_role(dev.role),
                dev.cap.map(encode_norm_mode),
                dev.created_at,
                dev.last_seen_at,
                if dev.revoked { 1i64 } else { 0i64 },
            ],
        )?;
        Ok(())
    }

    pub fn count_active_devices(&self) -> HubResult<usize> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM devices WHERE revoked = 0", [], |r| {
            r.get(0)
        })?;
        Ok(n as usize)
    }

    pub fn list_devices(&self) -> HubResult<Vec<DeviceRecord>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT id, name, kind, fingerprint, expires_at,
                    next_fingerprint, next_expires_at, role, cap,
                    created_at, last_seen_at, revoked
             FROM devices ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map([], map_device_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_device(&self, id: &str) -> HubResult<Option<DeviceRecord>> {
        let conn = self.conn.lock().unwrap();
        let dev = conn
            .query_row(
                "SELECT id, name, kind, fingerprint, expires_at,
                        next_fingerprint, next_expires_at, role, cap,
                        created_at, last_seen_at, revoked
                 FROM devices WHERE id = ?1",
                [id],
                map_device_row,
            )
            .optional()?;
        Ok(dev)
    }

    /// Looks up a device by either its active `fingerprint` or pending `next_fingerprint`.
    /// Returns `(device, matched_next_fingerprint)`.
    pub fn find_device_by_fingerprint(
        &self,
        fingerprint: &str,
    ) -> HubResult<Option<(DeviceRecord, bool)>> {
        let conn = self.conn.lock().unwrap();
        let dev = conn
            .query_row(
                "SELECT id, name, kind, fingerprint, expires_at,
                        next_fingerprint, next_expires_at, role, cap,
                        created_at, last_seen_at, revoked
                 FROM devices WHERE fingerprint = ?1 OR next_fingerprint = ?1",
                [fingerprint],
                map_device_row,
            )
            .optional()?;
        Ok(dev.map(|d| {
            let is_next = d.next_fingerprint.as_deref() == Some(fingerprint);
            (d, is_next)
        }))
    }

    pub fn set_device_next_cert(
        &self,
        device_id: &str,
        next_fingerprint: &str,
        next_expires_at: i64,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE devices SET next_fingerprint = ?1, next_expires_at = ?2 WHERE id = ?3",
            params![next_fingerprint, next_expires_at, device_id],
        )?;
        Ok(())
    }

    /// Promotes `next_fingerprint` to `fingerprint` once the renewed certificate completes `hub.hello`.
    pub fn promote_device_next_cert(
        &self,
        device_id: &str,
        next_fingerprint: &str,
    ) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices
             SET fingerprint = next_fingerprint,
                 expires_at = next_expires_at,
                 next_fingerprint = NULL,
                 next_expires_at = NULL
             WHERE id = ?1
               AND next_fingerprint = ?2
               AND next_expires_at IS NOT NULL
               AND revoked = 0",
            params![device_id, next_fingerprint],
        )?;
        Ok(updated > 0)
    }

    pub fn touch_device_last_seen(&self, device_id: &str, ts_ms: i64) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE devices SET last_seen_at = ?1 WHERE id = ?2",
            params![ts_ms, device_id],
        )?;
        Ok(())
    }

    pub fn rename_device(&self, device_id: &str, name: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices SET name = ?1 WHERE id = ?2",
            params![name, device_id],
        )?;
        Ok(updated > 0)
    }

    pub fn set_device_role_and_cap(
        &self,
        device_id: &str,
        role: DeviceRole,
        cap: Option<NormMode>,
    ) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices SET role = ?1, cap = ?2 WHERE id = ?3",
            params![
                encode_device_role(role),
                cap.map(encode_norm_mode),
                device_id
            ],
        )?;
        Ok(updated > 0)
    }

    pub fn set_device_expires_at(&self, device_id: &str, expires_at: i64) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices SET expires_at = ?1 WHERE id = ?2",
            params![expires_at, device_id],
        )?;
        Ok(updated > 0)
    }

    pub fn revoke_device(&self, device_id: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn.execute(
            "UPDATE devices SET revoked = 1 WHERE id = ?1 AND revoked = 0",
            [device_id],
        )?;
        Ok(updated > 0)
    }

    // --- invites ---

    /// Replaces any existing invite with a single new hashed invite (02-protocol.md section 4.1).
    pub fn replace_invite(&self, code_hash: &str, expires_at_secs: i64) -> HubResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM invites", [])?;
        tx.execute(
            "INSERT INTO invites (code_hash, expires_at) VALUES (?1, ?2)",
            params![code_hash, expires_at_secs],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Atomically looks up and burns an invite code hash.
    /// Returns `Ok(Some(true))` if valid and burned, `Ok(Some(false))` if found but expired (also deleted),
    /// and `Ok(None)` if unknown.
    pub fn consume_invite(&self, code_hash: &str, now_secs_i64: i64) -> HubResult<Option<bool>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let expires_at: Option<i64> = tx
            .query_row(
                "SELECT expires_at FROM invites WHERE code_hash = ?1",
                [code_hash],
                |r| r.get(0),
            )
            .optional()?;
        let Some(exp) = expires_at else {
            tx.commit()?;
            return Ok(None);
        };
        tx.execute("DELETE FROM invites WHERE code_hash = ?1", [code_hash])?;
        tx.commit()?;
        Ok(Some(exp >= now_secs_i64))
    }

    // --- roots ---

    pub fn add_root(&self, canonical_path: &str, added_at: i64) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO roots (path, added_at) VALUES (?1, ?2)",
            params![canonical_path, added_at],
        )?;
        Ok(())
    }

    pub fn remove_root(&self, canonical_path: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute("DELETE FROM roots WHERE path = ?1", [canonical_path])?;
        Ok(n > 0)
    }

    pub fn list_roots(&self) -> HubResult<Vec<String>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare("SELECT path FROM roots ORDER BY added_at ASC")?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // --- projects ---

    pub fn upsert_project(&self, p: &ProjectRow) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO projects (id, path, name, root, last_active_at, hidden)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(path) DO UPDATE SET
               name = excluded.name,
               root = excluded.root,
               last_active_at = MAX(projects.last_active_at, excluded.last_active_at),
               hidden = excluded.hidden",
            params![
                p.id,
                p.path,
                p.name,
                p.root,
                p.last_active_at,
                if p.hidden { 1i64 } else { 0i64 }
            ],
        )?;
        Ok(())
    }

    pub fn get_project(&self, id: &str) -> HubResult<Option<ProjectRow>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, path, name, root, last_active_at, hidden FROM projects WHERE id = ?1",
                [id],
                |r| {
                    Ok(ProjectRow {
                        id: r.get(0)?,
                        path: r.get(1)?,
                        name: r.get(2)?,
                        root: r.get(3)?,
                        last_active_at: r.get(4)?,
                        hidden: r.get::<_, i64>(5)? != 0,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn find_project_by_path(&self, canonical_path: &str) -> HubResult<Option<ProjectRow>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, path, name, root, last_active_at, hidden FROM projects WHERE path = ?1",
                [canonical_path],
                |r| {
                    Ok(ProjectRow {
                        id: r.get(0)?,
                        path: r.get(1)?,
                        name: r.get(2)?,
                        root: r.get(3)?,
                        last_active_at: r.get(4)?,
                        hidden: r.get::<_, i64>(5)? != 0,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_projects(&self) -> HubResult<Vec<ProjectRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, path, name, root, last_active_at, hidden
             FROM projects WHERE hidden = 0 ORDER BY last_active_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(ProjectRow {
                id: r.get(0)?,
                path: r.get(1)?,
                name: r.get(2)?,
                root: r.get(3)?,
                last_active_at: r.get(4)?,
                hidden: r.get::<_, i64>(5)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // --- sessions ---

    pub fn upsert_session(
        &self,
        native_id: &str,
        summary: &SessionSummary,
        archived: bool,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let config_json = serde_json::to_string(&summary.config)?;
        let usage_json = summary
            .usage
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let worktree_json = summary
            .worktree
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let summary_json = serde_json::to_string(summary)?;

        conn.execute(
            "INSERT INTO sessions (
                sid, harness, native_id, project_id, title, status, control, origin,
                created_at, updated_at, turn_count, config_json, usage_json,
                worktree_json, archived, summary_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
             ON CONFLICT(sid) DO UPDATE SET
                title = excluded.title,
                status = excluded.status,
                control = excluded.control,
                updated_at = excluded.updated_at,
                turn_count = excluded.turn_count,
                config_json = excluded.config_json,
                usage_json = excluded.usage_json,
                worktree_json = CASE
                    WHEN excluded.worktree_json IS NULL THEN NULL
                    WHEN sessions.worktree_json IS NOT NULL THEN sessions.worktree_json
                    ELSE excluded.worktree_json
                END,
                archived = excluded.archived,
                summary_json = excluded.summary_json",
            params![
                summary.sid,
                encode_harness_id(summary.harness),
                native_id,
                summary.project.id,
                summary.title,
                encode_session_status(summary.status),
                encode_session_control(summary.control),
                encode_session_origin(summary.origin),
                summary.created_at,
                summary.updated_at,
                summary.turn_count as i64,
                config_json,
                usage_json,
                worktree_json,
                if archived { 1i64 } else { 0i64 },
                summary_json,
            ],
        )?;
        Ok(())
    }

    /// Deletes a session row; its turns, items, queue and checkpoints go with it
    /// (`ON DELETE CASCADE`). Returns whether a row was deleted.
    pub fn delete_session(&self, sid: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute("DELETE FROM sessions WHERE sid = ?1", [sid])?;
        Ok(n > 0)
    }

    pub fn get_session(&self, sid: &str) -> HubResult<Option<SessionRow>> {
        let conn = self.conn.lock().unwrap();
        query_session_row(&conn, sid)
    }

    /// One consistent `session.read` page: the session row, the page of items (bounded by both
    /// `limit` and `max_item_bytes`), the turns the page refers to and the event high-water mark,
    /// all read while holding the writer connection. Every item/turn write happens before the event
    /// that announces it, so every event with `seq <= snapshot.seq` is already reflected here, and
    /// every later event is strictly newer than this snapshot.
    pub fn read_session_snapshot(
        &self,
        sid: &str,
        before_seq: Option<u64>,
        limit: usize,
        max_item_bytes: usize,
        tail_only: bool,
    ) -> HubResult<Option<SessionSnapshot>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let Some(row) = query_session_row(&tx, sid)? else {
            return Ok(None);
        };
        let seq = tx
            .query_row("SELECT value FROM meta WHERE key = 'event_seq'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        let budget = max_item_bytes.max(1);
        let mut raw_items: Vec<String> = Vec::new();
        let mut used = 0usize;
        let mut more = false;
        {
            let (sql, fetch) = if tail_only {
                (
                    "SELECT body_json FROM items WHERE sid = ?1 AND status = 'running' AND seq < ?2
                     ORDER BY seq DESC LIMIT ?3",
                    i64::MAX,
                )
            } else {
                (
                    // What subagents did is read with `session.agentItems`; here it would fill whole
                    // pages with items the conversation does not show.
                    "SELECT body_json FROM items WHERE sid = ?1 AND seq < ?2
                     AND json_extract(body_json, '$.agent') IS NULL
                     ORDER BY seq DESC LIMIT ?3",
                    (limit.max(1) + 1) as i64,
                )
            };
            let upper = before_seq
                .filter(|_| !tail_only)
                .map(|b| b.min(i64::MAX as u64) as i64)
                .unwrap_or(i64::MAX);
            let mut stmt = tx.prepare(sql)?;
            let rows = stmt.query_map(params![sid, upper, fetch], |r| r.get::<_, String>(0))?;
            for raw in rows {
                let raw = raw?;
                let full_by_count = !tail_only && raw_items.len() >= limit.max(1);
                // Always deliver at least one item so a single oversized item cannot stall paging.
                let full_by_bytes = !raw_items.is_empty() && used + raw.len() > budget;
                if full_by_count || full_by_bytes {
                    more = !tail_only;
                    break;
                }
                used += raw.len();
                raw_items.push(raw);
            }
        }
        raw_items.reverse();
        let mut items: Vec<Item> = Vec::with_capacity(raw_items.len());
        for raw in raw_items {
            items.push(serde_json::from_str(&raw)?);
        }

        let all_turns = query_turns(&tx, sid)?;
        let referenced: std::collections::HashSet<&str> =
            items.iter().map(|i| i.turn.as_str()).collect();
        let latest_page = before_seq.is_none() && !tail_only;
        let turns: Vec<Turn> = if latest_page {
            // The latest page also carries every newer turn (one may have started without items
            // yet) and any running turn; older turns arrive with the page that refers to them.
            let floor = all_turns
                .iter()
                .filter(|t| referenced.contains(t.id.as_str()))
                .map(|t| t.index)
                .min();
            let tail_from = all_turns.len().saturating_sub(SNAPSHOT_TAIL_TURNS);
            all_turns
                .iter()
                .enumerate()
                .filter(|(pos, t)| {
                    referenced.contains(t.id.as_str())
                        || t.status == TurnStatus::Running
                        || match floor {
                            Some(f) => t.index >= f,
                            None => *pos >= tail_from,
                        }
                })
                .map(|(_, t)| t.clone())
                .collect()
        } else {
            all_turns
                .iter()
                .filter(|t| {
                    referenced.contains(t.id.as_str())
                        || (tail_only && t.status == TurnStatus::Running)
                })
                .cloned()
                .collect()
        };
        tx.commit()?;
        Ok(Some(SessionSnapshot {
            row,
            turns,
            items,
            more,
            seq,
        }))
    }
}

/// Turns returned with a latest page that has no items of its own.
const SNAPSHOT_TAIL_TURNS: usize = 20;

/// Result of [`Database::read_session_snapshot`].
#[derive(Debug, Clone)]
pub struct SessionSnapshot {
    pub row: SessionRow,
    pub turns: Vec<Turn>,
    pub items: Vec<Item>,
    pub more: bool,
    pub seq: u64,
}

/// Turns of a session, oldest first. Adapters used to restart their numbering with every process, so stored
/// `idx` values can repeat: the order is `(started_at, rowid)` and a repeated index is lifted above the one
/// before it, which leaves correctly numbered sessions unchanged.
fn query_turns(conn: &Connection, sid: &str) -> HubResult<Vec<Turn>> {
    let mut stmt = conn.prepare(
        "SELECT id, idx, started_at, ended_at, status, checkpoint
         FROM turns WHERE sid = ?1 ORDER BY started_at ASC, rowid ASC",
    )?;
    let rows = stmt.query_map([sid], |r| {
        let status_s: String = r.get(4)?;
        Ok(Turn {
            id: r.get(0)?,
            index: r.get::<_, i64>(1)? as u32,
            started_at: r.get(2)?,
            ended_at: r.get(3)?,
            status: decode_turn_status(&status_s),
            checkpoint: r.get(5)?,
        })
    })?;
    let mut out: Vec<Turn> = Vec::new();
    for r in rows {
        let mut turn = r?;
        if let Some(prev) = out.last() {
            turn.index = turn.index.max(prev.index + 1);
        }
        out.push(turn);
    }
    Ok(out)
}

fn query_session_row(conn: &Connection, sid: &str) -> HubResult<Option<SessionRow>> {
    let row = conn
        .query_row(
            "SELECT sid, harness, native_id, project_id, summary_json, archived
             FROM sessions WHERE sid = ?1",
            [sid],
            |r| {
                let harness_str: String = r.get(1)?;
                let summary_json: String = r.get(4)?;
                let archived = r.get::<_, i64>(5)? != 0;
                Ok((
                    r.get::<_, String>(0)?,
                    harness_str,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    summary_json,
                    archived,
                ))
            },
        )
        .optional()?;
    match row {
        Some((sid, harness_str, native_id, project_id, summary_json, archived)) => {
            let Some(harness) = decode_harness_id(&harness_str) else {
                return Ok(None);
            };
            let summary: SessionSummary = serde_json::from_str(&summary_json)?;
            Ok(Some(SessionRow {
                sid,
                harness,
                native_id,
                project_id,
                summary,
                archived,
            }))
        }
        None => Ok(None),
    }
}

impl Database {
    pub fn find_session_by_native(
        &self,
        harness: HarnessId,
        native_id: &str,
    ) -> HubResult<Option<SessionRow>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT sid, harness, native_id, project_id, summary_json, archived
                 FROM sessions WHERE harness = ?1 AND native_id = ?2",
                params![encode_harness_id(harness), native_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, i64>(5)? != 0,
                    ))
                },
            )
            .optional()?;
        match row {
            Some((sid, harness_str, native_id, project_id, summary_json, archived)) => {
                let Some(h) = decode_harness_id(&harness_str) else {
                    return Ok(None);
                };
                let summary: SessionSummary = serde_json::from_str(&summary_json)?;
                Ok(Some(SessionRow {
                    sid,
                    harness: h,
                    native_id,
                    project_id,
                    summary,
                    archived,
                }))
            }
            None => Ok(None),
        }
    }

    pub fn list_sessions(&self) -> HubResult<Vec<SessionRow>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT sid, harness, native_id, project_id, summary_json, archived
             FROM sessions ORDER BY updated_at DESC",
        )?;
        let raw_rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)? != 0,
            ))
        })?;
        let mut out = Vec::new();
        for row in raw_rows {
            let (sid, harness_str, native_id, project_id, summary_json, archived) = row?;
            let Some(harness) = decode_harness_id(&harness_str) else {
                continue;
            };
            let summary: SessionSummary = serde_json::from_str(&summary_json)?;
            out.push(SessionRow {
                sid,
                harness,
                native_id,
                project_id,
                summary,
                archived,
            });
        }
        Ok(out)
    }

    // --- turns & items ---

    pub fn upsert_turn(&self, sid: &str, turn: &Turn) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO turns (id, sid, idx, started_at, ended_at, status, checkpoint)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(id) DO UPDATE SET
               ended_at = excluded.ended_at,
               status = excluded.status,
               checkpoint = excluded.checkpoint",
            params![
                turn.id,
                sid,
                turn.index as i64,
                turn.started_at,
                turn.ended_at,
                encode_turn_status(turn.status),
                turn.checkpoint,
            ],
        )?;
        Ok(())
    }

    pub fn list_turns(&self, sid: &str) -> HubResult<Vec<Turn>> {
        query_turns(&self.conn.lock().unwrap(), sid)
    }

    /// Stores `turn`, numbering it after every turn the session already has (the index an adapter reports
    /// restarts with its process). A turn that is already stored keeps its index. Returns the index used.
    pub fn insert_turn_numbered(&self, sid: &str, turn: &mut Turn) -> HubResult<u32> {
        {
            let conn = self.conn.lock().unwrap();
            let turns = query_turns(&conn, sid)?;
            turn.index = match turns.iter().find(|t| t.id == turn.id) {
                Some(known) => known.index,
                None => turns.last().map_or(1, |t| t.index + 1),
            };
        }
        self.upsert_turn(sid, turn)?;
        Ok(turn.index)
    }

    pub fn upsert_item(&self, sid: &str, item: &Item) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let body_json = serde_json::to_string(item)?;
        let kind = item_kind_str(item);
        let status = encode_item_status(item.status);
        conn.execute(
            "INSERT INTO items (id, sid, turn, seq, kind, status, agent, ts, body_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
               status = excluded.status,
               body_json = excluded.body_json",
            params![
                item.id,
                sid,
                item.turn,
                item.seq as i64,
                kind,
                status,
                item.agent,
                item.ts,
                body_json,
            ],
        )?;
        Ok(())
    }

    /// Merges a JSON patch object into an existing stored item and persists it (P1-02).
    pub fn patch_item(&self, sid: &str, item_id: &str, patch: &Value) -> HubResult<bool> {
        let Some(patch_obj) = patch.as_object() else {
            return Ok(false);
        };
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let raw: Option<String> = tx
            .query_row(
                "SELECT body_json FROM items WHERE id = ?1 AND sid = ?2",
                params![item_id, sid],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw_str) = raw else {
            return Ok(false);
        };
        let mut val: Value = serde_json::from_str(&raw_str)?;
        if let Some(obj) = val.as_object_mut() {
            for (k, v) in patch_obj {
                // Never allow patch to corrupt immutable identity/ordering fields
                if matches!(k.as_str(), "id" | "turn" | "seq" | "kind") {
                    continue;
                }
                obj.insert(k.clone(), v.clone());
            }
        }
        // Validate round-trip to Item before saving
        let updated: Item = serde_json::from_value(val)?;
        let body_json = serde_json::to_string(&updated)?;
        let status = encode_item_status(updated.status);
        tx.execute(
            "UPDATE items SET status = ?1, body_json = ?2 WHERE id = ?3 AND sid = ?4",
            params![status, body_json, item_id, sid],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn get_item(&self, item_id: &str) -> HubResult<Option<Item>> {
        let conn = self.conn.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT body_json FROM items WHERE id = ?1",
                [item_id],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(s) => Ok(Some(serde_json::from_str(&s)?)),
            None => Ok(None),
        }
    }

    pub fn list_items(
        &self,
        sid: &str,
        before_seq: Option<u64>,
        limit: usize,
        tail_only: bool,
    ) -> HubResult<(Vec<Item>, bool)> {
        let conn = self.conn.lock().unwrap();
        if tail_only {
            let mut stmt = conn.prepare(
                "SELECT body_json FROM items
                 WHERE sid = ?1 AND status = 'running'
                 ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([sid], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for raw in rows {
                out.push(serde_json::from_str(&raw?)?);
            }
            return Ok((out, false));
        }

        let fetch_limit = (limit.max(1) + 1) as i64;
        let mut raw_items = Vec::new();
        if let Some(before) = before_seq {
            let mut stmt = conn.prepare(
                "SELECT body_json FROM items
                 WHERE sid = ?1 AND seq < ?2
                 ORDER BY seq DESC LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![sid, before as i64, fetch_limit], |r| {
                r.get::<_, String>(0)
            })?;
            for r in rows {
                raw_items.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT body_json FROM items
                 WHERE sid = ?1
                 ORDER BY seq DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![sid, fetch_limit], |r| r.get::<_, String>(0))?;
            for r in rows {
                raw_items.push(r?);
            }
        }

        let more = raw_items.len() > limit;
        if more {
            raw_items.truncate(limit);
        }
        raw_items.reverse();
        let mut out = Vec::with_capacity(raw_items.len());
        for raw in raw_items {
            out.push(serde_json::from_str(&raw)?);
        }
        Ok((out, more))
    }

    pub fn list_all_items(&self, sid: &str) -> HubResult<Vec<Item>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT body_json FROM items WHERE sid = ?1 ORDER BY seq ASC")?;
        let rows = stmt.query_map([sid], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for raw in rows {
            out.push(serde_json::from_str(&raw?)?);
        }
        Ok(out)
    }

    /// Writes a re-ordered item set for one session in a single transaction: rows in `delete_ids`
    /// are removed, every item in `items` is inserted or fully overwritten (including `seq`, `turn`
    /// and `ts`). Rows that belong to a different session are never touched, so forked sessions that
    /// share native item ids cannot steal each other's rows.
    pub fn rewrite_session_items(
        &self,
        sid: &str,
        items: &[Item],
        delete_ids: &[String],
    ) -> HubResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut del = tx.prepare("DELETE FROM items WHERE id = ?1 AND sid = ?2")?;
            for id in delete_ids {
                del.execute(params![id, sid])?;
            }
            let mut up = tx.prepare(
                "INSERT INTO items (id, sid, turn, seq, kind, status, agent, ts, body_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(id) DO UPDATE SET
                   turn = excluded.turn,
                   seq = excluded.seq,
                   kind = excluded.kind,
                   status = excluded.status,
                   agent = excluded.agent,
                   ts = excluded.ts,
                   body_json = excluded.body_json
                 WHERE items.sid = excluded.sid",
            )?;
            for item in items {
                up.execute(params![
                    item.id,
                    sid,
                    item.turn,
                    item.seq as i64,
                    item_kind_str(item),
                    encode_item_status(item.status),
                    item.agent,
                    item.ts,
                    serde_json::to_string(item)?,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn next_item_seq(&self, sid: &str) -> HubResult<u64> {
        let conn = self.conn.lock().unwrap();
        let max_seq: Option<i64> =
            conn.query_row("SELECT MAX(seq) FROM items WHERE sid = ?1", [sid], |r| {
                r.get(0)
            })?;
        Ok(max_seq.unwrap_or(0) as u64 + 1)
    }

    // --- queue ---

    pub fn enqueue_message(
        &self,
        id: &str,
        sid: &str,
        device_id: &str,
        input: &SendInput,
        created_at: i64,
        client_op: Option<&str>,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let input_json = serde_json::to_string(input)?;
        conn.execute(
            "INSERT INTO queue (id, sid, device_id, input_json, created_at, state, client_op)
             VALUES (?1, ?2, ?3, ?4, ?5, 'queued', ?6)",
            params![id, sid, device_id, input_json, created_at, client_op],
        )?;
        Ok(())
    }

    pub fn list_queue(&self, sid: &str) -> HubResult<Vec<QueueRow>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT {QUEUE_ROW_COLUMNS}
             FROM queue WHERE sid = ?1 ORDER BY created_at ASC, rowid ASC"
        ))?;
        let rows = stmt.query_map([sid], queue_row_from_sql)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(finish_queue_row(row?)?);
        }
        Ok(out)
    }

    pub fn get_queue_item(&self, sid: &str, id: &str) -> HubResult<Option<QueueRow>> {
        let conn = self.conn.lock().unwrap();
        let parts = conn
            .query_row(
                &format!("SELECT {QUEUE_ROW_COLUMNS} FROM queue WHERE sid = ?1 AND id = ?2"),
                params![sid, id],
                queue_row_from_sql,
            )
            .optional()?;
        parts.map(finish_queue_row).transpose()
    }

    /// Claims the head of the session's queue for dispatch: marks it `dispatching` and returns it, keeping
    /// the row (and its full input) in place until `settle_queue_dispatched` or `release_queue_claim`.
    /// Returns `None` when the queue is empty or its head is not `queued` (being sent, failed or
    /// unknown): the queue never skips ahead of a message the user still has to decide about.
    pub fn claim_next_queue(&self, sid: &str) -> HubResult<Option<QueueRow>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let parts = tx
            .query_row(
                &format!(
                    "SELECT {QUEUE_ROW_COLUMNS}
                     FROM queue WHERE sid = ?1 ORDER BY created_at ASC, rowid ASC LIMIT 1"
                ),
                [sid],
                queue_row_from_sql,
            )
            .optional()?;
        let Some(parts) = parts else {
            tx.commit()?;
            return Ok(None);
        };
        if parts.0.state != hub_proto::QueueItemState::Queued {
            tx.commit()?;
            return Ok(None);
        }
        tx.execute(
            "UPDATE queue SET state = 'dispatching', dispatch_started_at = ?2 WHERE id = ?1",
            params![parts.0.id, now_ms()],
        )?;
        tx.commit()?;
        let mut row = finish_queue_row(parts)?;
        row.state = hub_proto::QueueItemState::Dispatching;
        Ok(Some(row))
    }

    /// Claims one specific queue entry (「立即发送」). Entries already being sent are refused (`None`);
    /// failed and unknown ones can be claimed because the user asks for them explicitly.
    pub fn claim_queue_item(&self, sid: &str, id: &str) -> HubResult<Option<QueueRow>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let parts = tx
            .query_row(
                &format!("SELECT {QUEUE_ROW_COLUMNS} FROM queue WHERE sid = ?1 AND id = ?2"),
                params![sid, id],
                queue_row_from_sql,
            )
            .optional()?;
        let Some(parts) = parts else {
            tx.commit()?;
            return Ok(None);
        };
        if parts.0.state == hub_proto::QueueItemState::Dispatching {
            tx.commit()?;
            return Ok(None);
        }
        tx.execute(
            "UPDATE queue SET state = 'dispatching', dispatch_started_at = ?2 WHERE id = ?1",
            params![parts.0.id, now_ms()],
        )?;
        tx.commit()?;
        // The row is returned as it was the instant before the claim (state and last error read in the same
        // transaction), so a failed hand-over can put back exactly that — not what an earlier read saw.
        Ok(Some(finish_queue_row(parts)?))
    }

    /// The engine accepted a claimed entry: it leaves the queue now, and only now.
    pub fn settle_queue_dispatched(&self, sid: &str, id: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "DELETE FROM queue WHERE sid = ?1 AND id = ?2 AND state = 'dispatching'",
            params![sid, id],
        )?;
        Ok(n > 0)
    }

    /// Puts a claimed entry back where it was (its `created_at` / rowid order never changed), as
    /// `queued` to be retried or `failed` with the error code until the user acts.
    pub fn release_queue_claim(
        &self,
        sid: &str,
        id: &str,
        state: hub_proto::QueueItemState,
        error: Option<&str>,
    ) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE queue SET state = ?3, last_error = ?4, dispatch_started_at = NULL
             WHERE sid = ?1 AND id = ?2 AND state = 'dispatching'",
            params![sid, id, queue_state_to_db(state), error],
        )?;
        Ok(n > 0)
    }

    /// After an unclean stop, entries still `dispatching` may or may not have reached the engine.
    /// They become `unknown`: kept with their full input and never re-sent automatically, so a
    /// message runs at most once. Call only from the daemon holding the instance lock.
    pub fn recover_inflight_queue(&self) -> HubResult<usize> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE queue SET state = 'unknown', last_error = 'QUEUE_DISPATCH_UNKNOWN',
             dispatch_started_at = NULL WHERE state = 'dispatching'",
            [],
        )?;
        Ok(n)
    }

    /// Removes a queue entry unless it is being handed to the engine right now (`Err(SessionBusy)`).
    pub fn remove_queue_item(&self, sid: &str, id: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "DELETE FROM queue WHERE sid = ?1 AND id = ?2 AND state != 'dispatching'",
            params![sid, id],
        )?;
        if n == 0 {
            let dispatching: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM queue WHERE sid = ?1 AND id = ?2 AND state = 'dispatching'",
                    params![sid, id],
                    |r| r.get(0),
                )
                .optional()?;
            if dispatching.is_some() {
                return Err(HubError::protocol(
                    hub_proto::ErrorCode::SessionBusy,
                    "queued message is being sent right now",
                ));
            }
        }
        Ok(n > 0)
    }

    /// The queue stops because the turn before it failed: its head says so (`failed`,
    /// [`QUEUE_HELD_ERROR`]) until the user acts or a later turn completes. Returns whether a row changed.
    pub fn hold_queue_after_failed_turn(&self, sid: &str) -> HubResult<bool> {
        hold_queue(&self.conn.lock().unwrap(), sid)
    }

    /// Undoes [`Database::hold_queue_after_failed_turn`].
    pub fn resume_held_queue(&self, sid: &str) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE queue SET state = 'queued', last_error = NULL
             WHERE sid = ?1 AND state = 'failed' AND last_error = ?2",
            params![sid, QUEUE_HELD_ERROR],
        )?;
        Ok(n > 0)
    }

    /// Remembers (across restarts) that `sid` has messages waiting for its desktop turn to end.
    pub fn set_desktop_drain_pending(&self, sid: &str) -> HubResult<()> {
        self.set_meta(&format!("{DRAIN_PENDING_PREFIX}{sid}"), "1")
    }

    pub fn clear_desktop_drain_pending(&self, sid: &str) -> HubResult<()> {
        self.delete_meta(&format!("{DRAIN_PENDING_PREFIX}{sid}"))
    }

    /// Sessions whose queue is waiting for the desktop: marked ones, and external sessions with a queue
    /// written by an older Hub.
    pub fn desktop_drain_pending(&self) -> HubResult<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT substr(key, {}) FROM meta WHERE key GLOB '{DRAIN_PENDING_PREFIX}*'
             UNION
             SELECT q.sid FROM queue q JOIN sessions s ON s.sid = q.sid
              WHERE s.control = 'external' AND s.archived = 0 AND q.state = 'queued'",
            DRAIN_PENDING_PREFIX.len() + 1
        ))?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn count_queue(&self, sid: &str) -> HubResult<u32> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM queue WHERE sid = ?1", [sid], |r| {
            r.get(0)
        })?;
        Ok(n as u32)
    }

    // --- events ---

    pub fn current_event_seq(&self) -> HubResult<u64> {
        let conn = self.conn.lock().unwrap();
        let seq = conn
            .query_row("SELECT value FROM meta WHERE key = 'event_seq'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        Ok(seq)
    }

    pub fn append_event(
        &self,
        kind: EventKind,
        sid: Option<&str>,
        body: &Value,
        ts: i64,
    ) -> HubResult<StoredEvent> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let cur: u64 = tx
            .query_row("SELECT value FROM meta WHERE key = 'event_seq'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let next = cur + 1;
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('event_seq', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [next.to_string()],
        )?;
        let kind_str = serde_json::to_value(kind)?
            .as_str()
            .unwrap_or("sync.reset")
            .to_string();
        let body_json = serde_json::to_string(body)?;
        tx.execute(
            "INSERT INTO events (seq, ts, kind, sid, body_json) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![next as i64, ts, kind_str, sid, body_json],
        )?;
        tx.commit()?;

        Ok(StoredEvent {
            seq: next,
            ts,
            kind,
            sid: sid.map(ToString::to_string),
            body: body.clone(),
        })
    }

    /// Prunes the persistent event log to enforce max rows, max age, and max byte size
    /// (02-protocol.md section 5.4).
    pub fn prune_events(
        &self,
        max_rows: usize,
        max_age_ms: i64,
        max_bytes: usize,
        now: i64,
    ) -> HubResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let mut deleted = 0usize;

        // 1. Age cutoff
        let cutoff = now.saturating_sub(max_age_ms);
        deleted += tx.execute("DELETE FROM events WHERE ts < ?1", [cutoff])?;

        // 2. Max rows cutoff
        let count: i64 = tx.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
        if count as usize > max_rows {
            let excess = count - max_rows as i64;
            deleted += tx.execute(
                "DELETE FROM events WHERE seq IN (SELECT seq FROM events ORDER BY seq ASC LIMIT ?1)",
                [excess],
            )?;
        }

        // 3. Max byte size cutoff
        let total_bytes: i64 = tx.query_row(
            "SELECT COALESCE(SUM(LENGTH(CAST(body_json AS BLOB)) + LENGTH(CAST(kind AS BLOB)) + 32), 0) FROM events",
            [],
            |r| r.get(0),
        )?;
        if total_bytes as usize > max_bytes {
            let mut to_remove = total_bytes as usize - max_bytes;
            let mut seqs_to_delete = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT seq, LENGTH(CAST(body_json AS BLOB)) + LENGTH(CAST(kind AS BLOB)) + 32
                     FROM events ORDER BY seq ASC",
                )?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let seq: i64 = row.get(0)?;
                    let sz: i64 = row.get(1)?;
                    seqs_to_delete.push(seq);
                    if sz as usize >= to_remove {
                        break;
                    }
                    to_remove -= sz as usize;
                }
            }
            if let Some(&max_del_seq) = seqs_to_delete.last() {
                deleted += tx.execute("DELETE FROM events WHERE seq <= ?1", [max_del_seq])?;
            }
        }

        tx.commit()?;
        Ok(deleted)
    }

    /// Checks whether resuming from `since_seq` is possible without gaps, and if so returns
    /// all stored events with `seq > since_seq`.
    pub fn events_since(&self, since_seq: u64) -> HubResult<Option<Vec<StoredEvent>>> {
        let conn = self.conn.lock().unwrap();
        let current_seq: u64 = conn
            .query_row("SELECT value FROM meta WHERE key = 'event_seq'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        if since_seq > current_seq {
            return Ok(None);
        }
        if since_seq == current_seq {
            return Ok(Some(Vec::new()));
        }

        let min_seq: Option<i64> =
            conn.query_row("SELECT MIN(seq) FROM events", [], |r| r.get(0))?;
        let Some(min_seq) = min_seq else {
            // Current seq > since_seq, yet event log is empty -> events were evicted!
            return Ok(None);
        };

        // All events (since_seq + 1 ..= current_seq) must still be present.
        if (min_seq as u64) > since_seq + 1 {
            return Ok(None);
        }

        let mut stmt = conn.prepare(
            "SELECT seq, ts, kind, sid, body_json FROM events WHERE seq > ?1 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map([since_seq as i64], |r| {
            Ok((
                r.get::<_, i64>(0)? as u64,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (seq, ts, kind_str, sid, body_json) = row?;
            let kind: EventKind = serde_json::from_value(Value::String(kind_str))?;
            let body: Value = serde_json::from_str(&body_json)?;
            out.push(StoredEvent {
                seq,
                ts,
                kind,
                sid,
                body,
            });
        }
        Ok(Some(out))
    }

    // --- receipts ---

    pub fn get_receipt(&self, device_id: &str, op: &str) -> HubResult<Option<ReceiptRecord>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT device_id, op, method, params_hash, state, result_json, created_at
                 FROM receipts WHERE device_id = ?1 AND op = ?2",
                params![device_id, op],
                |r| {
                    let state_str: String = r.get(4)?;
                    Ok(ReceiptRecord {
                        device_id: r.get(0)?,
                        op: r.get(1)?,
                        method: r.get(2)?,
                        params_hash: r.get(3)?,
                        state: decode_op_state(&state_str),
                        result_json: r.get(5)?,
                        created_at: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn insert_running_receipt(
        &self,
        device_id: &str,
        op: &str,
        method: &str,
        params_hash: &str,
        created_at: i64,
    ) -> HubResult<bool> {
        let conn = self.conn.lock().unwrap();
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO receipts (device_id, op, method, params_hash, state, result_json, created_at)
             VALUES (?1, ?2, ?3, ?4, 'running', NULL, ?5)",
            params![device_id, op, method, params_hash, created_at],
        )?;
        Ok(inserted > 0)
    }

    pub fn complete_receipt_done(
        &self,
        device_id: &str,
        op: &str,
        result: &Value,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let json = serde_json::to_string(result)?;
        conn.execute(
            "UPDATE receipts SET state = 'done', result_json = ?1 WHERE device_id = ?2 AND op = ?3",
            params![json, device_id, op],
        )?;
        Ok(())
    }

    pub fn complete_receipt_failed(
        &self,
        device_id: &str,
        op: &str,
        error: &ErrorBody,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let json = serde_json::to_string(error)?;
        conn.execute(
            "UPDATE receipts SET state = 'failed', result_json = ?1 WHERE device_id = ?2 AND op = ?3",
            params![json, device_id, op],
        )?;
        Ok(())
    }

    pub fn prune_receipts(
        &self,
        device_id: &str,
        max_age_ms: i64,
        max_per_device: usize,
        now: i64,
    ) -> HubResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let cutoff = now.saturating_sub(max_age_ms);
        let mut deleted = tx.execute(
            "DELETE FROM receipts WHERE created_at < ?1 AND state != 'running'",
            [cutoff],
        )?;
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM receipts WHERE device_id = ?1",
            [device_id],
            |r| r.get(0),
        )?;
        if count as usize > max_per_device {
            let excess = count - max_per_device as i64;
            deleted += tx.execute(
                "DELETE FROM receipts WHERE rowid IN (
                    SELECT rowid FROM receipts
                    WHERE device_id = ?1 AND state != 'running'
                    ORDER BY created_at ASC, rowid ASC
                    LIMIT ?2
                 )",
                params![device_id, excess],
            )?;
        }
        tx.commit()?;
        Ok(deleted)
    }

    // --- blobs ---

    pub fn upsert_blob(&self, blob: &BlobRow) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO blobs (id, mime, size, name, created_at, ref_count, upload_state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(id) DO UPDATE SET
               mime = excluded.mime,
               size = excluded.size,
               name = COALESCE(excluded.name, blobs.name),
               created_at = excluded.created_at,
               upload_state = excluded.upload_state",
            params![
                blob.id,
                blob.mime,
                blob.size as i64,
                blob.name,
                blob.created_at,
                blob.ref_count,
                blob.upload_state,
            ],
        )?;
        Ok(())
    }

    pub fn get_blob(&self, id: &str) -> HubResult<Option<BlobRow>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, mime, size, name, created_at, ref_count, upload_state
                 FROM blobs WHERE id = ?1",
                [id],
                |r| {
                    Ok(BlobRow {
                        id: r.get(0)?,
                        mime: r.get(1)?,
                        size: r.get::<_, i64>(2)? as u64,
                        name: r.get(3)?,
                        created_at: r.get(4)?,
                        ref_count: r.get(5)?,
                        upload_state: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn increment_blob_ref(&self, id: &str) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE blobs SET ref_count = ref_count + 1 WHERE id = ?1",
            [id],
        )?;
        Ok(())
    }

    // --- quotas & usage_daily ---

    pub fn upsert_quota(&self, quota: &Quota) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let body_json = serde_json::to_string(quota)?;
        conn.execute(
            "INSERT INTO quotas (harness, body_json, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(harness) DO UPDATE SET body_json = excluded.body_json, updated_at = excluded.updated_at",
            params![encode_harness_id(quota.harness), body_json, quota.updated_at],
        )?;
        Ok(())
    }

    pub fn list_quotas(&self) -> HubResult<Vec<Quota>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare("SELECT body_json FROM quotas ORDER BY harness ASC")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for raw in rows {
            out.push(serde_json::from_str(&raw?)?);
        }
        Ok(out)
    }

    pub fn add_daily_usage(
        &self,
        harness: HarnessId,
        day: &str,
        tokens: u64,
        cost: f64,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO usage_daily (harness, day, tokens, cost) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(harness, day) DO UPDATE SET
               tokens = usage_daily.tokens + excluded.tokens,
               cost = usage_daily.cost + excluded.cost",
            params![encode_harness_id(harness), day, tokens as i64, cost],
        )?;
        Ok(())
    }

    pub fn list_daily_usage(
        &self,
        harness: HarnessId,
        since_day: &str,
    ) -> HubResult<Vec<(String, u64, f64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT day, tokens, cost FROM usage_daily
             WHERE harness = ?1 AND day >= ?2 ORDER BY day ASC",
        )?;
        let rows = stmt.query_map(params![encode_harness_id(harness), since_day], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)? as u64,
                r.get::<_, f64>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // --- session worktree path metadata ---

    pub fn set_session_worktree_info(
        &self,
        sid: &str,
        wt: Option<&crate::worktree::StoredWorktree>,
    ) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        let json = wt.map(serde_json::to_string).transpose()?;
        conn.execute(
            "UPDATE sessions SET worktree_json = ?1 WHERE sid = ?2",
            params![json, sid],
        )?;
        Ok(())
    }

    pub fn get_session_worktree_info(
        &self,
        sid: &str,
    ) -> HubResult<Option<crate::worktree::StoredWorktree>> {
        let conn = self.conn.lock().unwrap();
        let raw: Option<Option<String>> = conn
            .query_row(
                "SELECT worktree_json FROM sessions WHERE sid = ?1",
                [sid],
                |r| r.get(0),
            )
            .optional()?;
        let Some(Some(text)) = raw else {
            return Ok(None);
        };
        Ok(serde_json::from_str(&text).ok())
    }

    // --- checkpoints ---

    pub fn insert_checkpoint(&self, cp: &CheckpointRow) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO checkpoints (id, sid, turn, commit_sha, created_at, files, kind)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                cp.id,
                cp.sid,
                cp.turn,
                cp.commit_sha,
                cp.created_at,
                cp.files as i64,
                cp.kind,
            ],
        )?;
        Ok(())
    }

    pub fn update_checkpoint_turn(&self, cp_id: &str, turn_id: &str) -> HubResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE checkpoints SET turn = ?1 WHERE id = ?2",
            params![turn_id, cp_id],
        )?;
        Ok(())
    }

    pub fn get_checkpoint(&self, id: &str) -> HubResult<Option<CheckpointRow>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, sid, turn, commit_sha, created_at, files, kind
                 FROM checkpoints WHERE id = ?1",
                [id],
                |r| {
                    Ok(CheckpointRow {
                        id: r.get(0)?,
                        sid: r.get(1)?,
                        turn: r.get(2)?,
                        commit_sha: r.get(3)?,
                        created_at: r.get(4)?,
                        files: r.get::<_, i64>(5)? as u32,
                        kind: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_checkpoints(
        &self,
        sid: &str,
        include_turn_end: bool,
    ) -> HubResult<Vec<CheckpointRow>> {
        let conn = self.conn.lock().unwrap();
        let sql = if include_turn_end {
            "SELECT id, sid, turn, commit_sha, created_at, files, kind
             FROM checkpoints WHERE sid = ?1 ORDER BY created_at ASC, rowid ASC"
        } else {
            "SELECT id, sid, turn, commit_sha, created_at, files, kind
             FROM checkpoints WHERE sid = ?1 AND kind != 'turn_end'
             ORDER BY created_at ASC, rowid ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([sid], |r| {
            Ok(CheckpointRow {
                id: r.get(0)?,
                sid: r.get(1)?,
                turn: r.get(2)?,
                commit_sha: r.get(3)?,
                created_at: r.get(4)?,
                files: r.get::<_, i64>(5)? as u32,
                kind: r.get(6)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Allocates a strictly monotonic checkpoint sequence number per session (P1-08).
    pub fn next_checkpoint_seq(&self, sid: &str) -> HubResult<u64> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let key = format!("cp_seq:{sid}");
        let cur: u64 = tx
            .query_row("SELECT value FROM meta WHERE key = ?1", [&key], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let existing_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM checkpoints WHERE sid = ?1",
            [sid],
            |r| r.get(0),
        )?;
        let next = cur.max(existing_count as u64) + 1;
        tx.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, next.to_string()],
        )?;
        tx.commit()?;
        Ok(next)
    }

    pub fn count_checkpoints_all(&self, sid: &str) -> HubResult<usize> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM checkpoints WHERE sid = ?1",
            [sid],
            |r| r.get(0),
        )?;
        Ok(n as usize)
    }

    pub fn find_turn_checkpoints(
        &self,
        sid: &str,
        turn_id: &str,
    ) -> HubResult<(Option<CheckpointRow>, Option<CheckpointRow>)> {
        let all = self.list_checkpoints(sid, true)?;
        let start = all
            .iter()
            .find(|c| c.turn == turn_id && c.kind == "turn")
            .cloned();
        let end = all
            .iter()
            .rev()
            .find(|c| c.turn == turn_id && c.kind == "turn_end")
            .cloned();
        Ok((start, end))
    }

    /// Prunes checkpoints counting ONLY user-visible checkpoints (`kind != 'turn_end'`) toward
    /// `max_keep` (50), while protecting `protected_id` from eviction (P1-08).
    /// Also removes internal `turn_end` checkpoints older than the oldest surviving visible checkpoint.
    pub fn prune_checkpoints(
        &self,
        sid: &str,
        max_keep: usize,
        protected_id: Option<&str>,
    ) -> HubResult<Vec<CheckpointRow>> {
        let visible = self.list_checkpoints(sid, false)?;
        if visible.len() <= max_keep {
            return Ok(Vec::new());
        }
        let excess = visible.len() - max_keep;
        let mut to_delete = Vec::new();
        for cp in &visible {
            if to_delete.len() >= excess {
                break;
            }
            if protected_id == Some(cp.id.as_str()) {
                continue;
            }
            to_delete.push(cp.clone());
        }
        let deleted_ids: std::collections::HashSet<&str> =
            to_delete.iter().map(|c| c.id.as_str()).collect();
        let oldest_kept_ts = visible
            .iter()
            .find(|c| !deleted_ids.contains(c.id.as_str()))
            .map(|c| c.created_at);

        // Also prune internal `turn_end` checkpoints older than oldest kept visible checkpoint
        if let Some(cutoff_ts) = oldest_kept_ts {
            let all = self.list_checkpoints(sid, true)?;
            for cp in all {
                if cp.kind == "turn_end" && cp.created_at < cutoff_ts {
                    to_delete.push(cp);
                }
            }
        }

        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        for cp in &to_delete {
            tx.execute("DELETE FROM checkpoints WHERE id = ?1", [&cp.id])?;
        }
        tx.commit()?;
        Ok(to_delete)
    }

    /// Deletes checkpoints older than `older_than_ms` across all sessions (30-day retention, P2-06).
    pub fn delete_old_checkpoints(&self, older_than_ms: i64) -> HubResult<Vec<CheckpointRow>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let rows: Vec<CheckpointRow> = {
            let mut stmt = tx.prepare(
                "SELECT id, sid, turn, commit_sha, created_at, files, kind
                 FROM checkpoints WHERE created_at < ?1",
            )?;
            let mapped = stmt.query_map([older_than_ms], |r| {
                Ok(CheckpointRow {
                    id: r.get(0)?,
                    sid: r.get(1)?,
                    turn: r.get(2)?,
                    commit_sha: r.get(3)?,
                    created_at: r.get(4)?,
                    files: r.get::<_, i64>(5)? as u32,
                    kind: r.get(6)?,
                })
            })?;
            let mut out = Vec::new();
            for r in mapped {
                out.push(r?);
            }
            out
        };
        for cp in &rows {
            tx.execute("DELETE FROM checkpoints WHERE id = ?1", [&cp.id])?;
        }
        tx.commit()?;
        Ok(rows)
    }

    /// Removes turns and items from `turn_id` onward when rewinding conversation in-place.
    pub fn delete_turns_and_items_from(&self, sid: &str, turn_id: &str) -> HubResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let target: Option<(i64, i64)> = tx
            .query_row(
                "SELECT started_at, rowid FROM turns WHERE sid = ?1 AND id = ?2",
                params![sid, turn_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((started_at, rowid)) = target {
            let first_seq: Option<i64> = tx.query_row(
                "SELECT MIN(seq) FROM items WHERE sid = ?1 AND turn = ?2",
                params![sid, turn_id],
                |r| r.get(0),
            )?;
            tx.execute(
                "DELETE FROM items WHERE sid = ?1 AND turn IN (
                    SELECT id FROM turns WHERE sid = ?1 AND (started_at, rowid) >= (?2, ?3)
                 )",
                params![sid, started_at, rowid],
            )?;
            tx.execute(
                "DELETE FROM turns WHERE sid = ?1 AND (started_at, rowid) >= (?2, ?3)",
                params![sid, started_at, rowid],
            )?;
            // Work done on the computer after that point belongs to no Hub turn.
            if let Some(first_seq) = first_seq {
                tx.execute(
                    "DELETE FROM items WHERE sid = ?1 AND seq >= ?2 AND kind != 'notice'
                       AND turn NOT IN (SELECT id FROM turns WHERE sid = ?1)",
                    params![sid, first_seq],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    // --- blob cleanup & diagnostics ---

    pub fn delete_stale_unreferenced_blobs(&self, older_than_ms: i64) -> HubResult<Vec<String>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let mut ids = Vec::new();
        {
            let mut stmt =
                tx.prepare("SELECT id FROM blobs WHERE ref_count <= 0 AND created_at < ?1")?;
            let rows = stmt.query_map([older_than_ms], |r| r.get::<_, String>(0))?;
            for r in rows {
                ids.push(r?);
            }
        }
        // An attachment is only counted once its message is handed to the engine; until then the queue
        // entry is the reference.
        drop_queued_blobs(&tx, &mut ids)?;
        for id in &ids {
            tx.execute("DELETE FROM blobs WHERE id = ?1", [id])?;
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Deletes blobs older than `older_than_ms` (e.g. 30 days) that are NOT referenced by any
    /// active (non-archived) or recently archived session's items (P2-01).
    ///
    /// Reads every live item body, so it is for a daily background run on a blocking thread. Bodies are read
    /// in small batches through a read-only connection of its own and never kept, so nothing else waits for it.
    pub fn delete_archived_exclusive_blobs(&self, older_than_ms: i64) -> HubResult<Vec<String>> {
        let mut candidates: std::collections::HashMap<String, i64> = {
            let conn = self.read_conn();
            let mut stmt = conn.prepare("SELECT id, ref_count FROM blobs WHERE created_at < ?1")?;
            let rows = stmt.query_map([older_than_ms], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let mut out = std::collections::HashMap::new();
            for r in rows {
                let (id, refs): (String, i64) = r?;
                // Only content hashes can be looked for below; leave anything else alone.
                if crate::blobs::is_valid_sha256_hex(&id) {
                    out.insert(id, refs);
                }
            }
            out
        };
        let own = {
            let conn = self.read_conn();
            conn.path().map(Path::new).and_then(open_reader_connection)
        }
        .map(Mutex::new);
        let mut after = 0i64;
        while !candidates.is_empty() {
            let conn = match &own {
                Some(own) => own.lock().unwrap(),
                None => self.read_conn(),
            };
            // CROSS JOIN keeps `items` as the outer loop, so each batch continues at `rowid`.
            let mut stmt = conn.prepare_cached(
                "SELECT i.rowid, i.body_json
                 FROM items i CROSS JOIN sessions s ON s.sid = i.sid
                 WHERE i.rowid > ?1 AND (s.archived = 0 OR s.updated_at >= ?2)
                 ORDER BY i.rowid LIMIT ?3",
            )?;
            let mut rows = stmt.query(params![after, older_than_ms, BLOB_SCAN_BATCH])?;
            let mut n = 0;
            while let Some(row) = rows.next()? {
                n += 1;
                after = row.get(0)?;
                let body = row.get_ref(1)?.as_bytes().unwrap_or_default();
                forget_referenced_blobs(body, &mut candidates);
            }
            if n < BLOB_SCAN_BATCH {
                break;
            }
        }
        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let mut ids: Vec<String> = candidates.keys().cloned().collect();
        drop_queued_blobs(&tx, &mut ids)?;
        let mut deleted = Vec::new();
        for id in ids {
            // Used again while the scan ran: a new use refreshes `created_at` or raises `ref_count`.
            let n = tx.execute(
                "DELETE FROM blobs WHERE id = ?1 AND created_at < ?2 AND ref_count = ?3",
                params![id, older_than_ms, candidates[&id]],
            )?;
            if n > 0 {
                deleted.push(id);
            }
        }
        tx.commit()?;
        Ok(deleted)
    }

    /// Marks a stored blob as used now, so a cleanup that is running does not take it.
    pub fn touch_blob(&self, id: &str) -> HubResult<()> {
        let now = now_ms();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE blobs SET created_at = ?2 WHERE id = ?1 AND created_at < ?3",
            params![id, now, now - 24 * 3600 * 1000],
        )?;
        Ok(())
    }

    pub fn table_row_counts(&self) -> HubResult<std::collections::BTreeMap<String, usize>> {
        let tables = self.table_names()?;
        let conn = self.conn.lock().unwrap();
        let mut counts = std::collections::BTreeMap::new();
        for tbl in tables {
            let sql = format!("SELECT COUNT(*) FROM \"{tbl}\"");
            if let Ok(n) = conn.query_row(&sql, [], |r| r.get::<_, i64>(0)) {
                counts.insert(tbl, n as usize);
            }
        }
        Ok(counts)
    }

    // --- text_bindings (M7 Text Input Helper) ---

    pub fn upsert_text_binding(&self, binding: &hub_texthelper::ApprovedBinding) -> HubResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO text_bindings (
                id, device_id, protocol, connection_key, display_id,
                frame_width, frame_height, desktop_binding, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
                desktop_binding = excluded.desktop_binding",
            params![
                binding.id,
                binding.device_id,
                encode_text_protocol(binding.protocol),
                binding.connection_key,
                i64::from(binding.display_id),
                i64::from(binding.frame_width),
                i64::from(binding.frame_height),
                binding.desktop_binding,
                binding.created_at,
            ],
        )?;
        let meta_key = format!("text_binding_meta:{}", binding.id);
        let meta_json = serde_json::to_string(binding)?;
        tx.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![meta_key, meta_json],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn find_text_binding(
        &self,
        device_id: &str,
        protocol: hub_proto::TextHelperProtocol,
        connection_key: &str,
        display_id: u32,
        frame_width: u32,
        frame_height: u32,
    ) -> HubResult<Option<hub_texthelper::ApprovedBinding>> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(String, String, i64)> = conn
            .query_row(
                "SELECT id, desktop_binding, created_at FROM text_bindings
                 WHERE device_id = ?1 AND protocol = ?2 AND connection_key = ?3
                   AND display_id = ?4 AND frame_width = ?5 AND frame_height = ?6
                 ORDER BY created_at DESC LIMIT 1",
                params![
                    device_id,
                    encode_text_protocol(protocol),
                    connection_key,
                    i64::from(display_id),
                    i64::from(frame_width),
                    i64::from(frame_height),
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;

        let Some((id, desktop_binding, created_at)) = row else {
            return Ok(None);
        };
        let meta_key = format!("text_binding_meta:{id}");
        let meta_json: Option<String> = conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [&meta_key], |r| {
                r.get(0)
            })
            .optional()?;
        if let Some(raw) = meta_json
            && let Ok(parsed) = serde_json::from_str::<hub_texthelper::ApprovedBinding>(&raw)
        {
            return Ok(Some(parsed));
        }
        Ok(Some(hub_texthelper::ApprovedBinding {
            id,
            device_id: device_id.to_string(),
            protocol,
            connection_key: connection_key.to_string(),
            display_id,
            frame_width,
            frame_height,
            desktop_binding,
            capture_kind: hub_texthelper::CaptureKind::Monitor,
            physical_frame: hub_proto::TextHelperRect {
                x: 0.0,
                y: 0.0,
                width: f64::from(frame_width),
                height: f64::from(frame_height),
            },
            bound_display_id: Some(display_id),
            label: format!("Display ({frame_width}×{frame_height})"),
            created_at,
        }))
    }

    pub fn list_text_bindings(
        &self,
        device_id: Option<&str>,
    ) -> HubResult<Vec<hub_texthelper::ApprovedBinding>> {
        struct TextBindingDbRow {
            id: String,
            device_id: String,
            protocol: String,
            connection_key: String,
            display_id: u32,
            frame_width: u32,
            frame_height: u32,
            desktop_binding: String,
            created_at: i64,
        }
        fn map_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<TextBindingDbRow> {
            Ok(TextBindingDbRow {
                id: r.get(0)?,
                device_id: r.get(1)?,
                protocol: r.get(2)?,
                connection_key: r.get(3)?,
                display_id: r.get::<_, i64>(4)? as u32,
                frame_width: r.get::<_, i64>(5)? as u32,
                frame_height: r.get::<_, i64>(6)? as u32,
                desktop_binding: r.get(7)?,
                created_at: r.get(8)?,
            })
        }

        let conn = self.read_conn();
        let rows: Vec<TextBindingDbRow> = if let Some(dev) = device_id {
            let mut stmt = conn.prepare(
                "SELECT id, device_id, protocol, connection_key, display_id,
                        frame_width, frame_height, desktop_binding, created_at
                 FROM text_bindings WHERE device_id = ?1 ORDER BY created_at DESC",
            )?;
            let mapped = stmt.query_map([dev], map_row)?;
            mapped.collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, device_id, protocol, connection_key, display_id,
                        frame_width, frame_height, desktop_binding, created_at
                 FROM text_bindings ORDER BY created_at DESC",
            )?;
            let mapped = stmt.query_map([], map_row)?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let meta_key = format!("text_binding_meta:{}", row.id);
            let meta_json: Option<String> = conn
                .query_row("SELECT value FROM meta WHERE key = ?1", [&meta_key], |r| {
                    r.get(0)
                })
                .optional()?;
            if let Some(raw) = meta_json
                && let Ok(parsed) = serde_json::from_str::<hub_texthelper::ApprovedBinding>(&raw)
            {
                out.push(parsed);
                continue;
            }
            out.push(hub_texthelper::ApprovedBinding {
                id: row.id,
                device_id: row.device_id,
                protocol: decode_text_protocol(&row.protocol),
                connection_key: row.connection_key,
                display_id: row.display_id,
                frame_width: row.frame_width,
                frame_height: row.frame_height,
                desktop_binding: row.desktop_binding,
                capture_kind: hub_texthelper::CaptureKind::Monitor,
                physical_frame: hub_proto::TextHelperRect {
                    x: 0.0,
                    y: 0.0,
                    width: f64::from(row.frame_width),
                    height: f64::from(row.frame_height),
                },
                bound_display_id: Some(row.display_id),
                label: format!("Display ({}×{})", row.frame_width, row.frame_height),
                created_at: row.created_at,
            });
        }
        Ok(out)
    }

    pub fn delete_text_binding(&self, binding_id: &str) -> HubResult<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let affected = tx.execute("DELETE FROM text_bindings WHERE id = ?1", [binding_id])?;
        let meta_key = format!("text_binding_meta:{binding_id}");
        tx.execute("DELETE FROM meta WHERE key = ?1", [&meta_key])?;
        tx.commit()?;
        Ok(affected > 0)
    }

    pub fn delete_device_text_bindings(&self, device_id: &str) -> HubResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let mut ids = Vec::new();
        {
            let mut stmt = tx.prepare("SELECT id FROM text_bindings WHERE device_id = ?1")?;
            let rows = stmt.query_map([device_id], |r| r.get::<_, String>(0))?;
            for r in rows {
                ids.push(r?);
            }
        }
        for id in &ids {
            let meta_key = format!("text_binding_meta:{id}");
            tx.execute("DELETE FROM meta WHERE key = ?1", [&meta_key])?;
        }
        let affected = tx.execute(
            "DELETE FROM text_bindings WHERE device_id = ?1",
            [device_id],
        )?;
        tx.commit()?;
        Ok(affected)
    }
}

fn encode_text_protocol(p: hub_proto::TextHelperProtocol) -> &'static str {
    match p {
        hub_proto::TextHelperProtocol::Rdp => "rdp",
        hub_proto::TextHelperProtocol::Rustdesk => "rustdesk",
        hub_proto::TextHelperProtocol::Vnc => "vnc",
        hub_proto::TextHelperProtocol::Moonlight => "moonlight",
    }
}

fn decode_text_protocol(s: &str) -> hub_proto::TextHelperProtocol {
    match s {
        "rdp" => hub_proto::TextHelperProtocol::Rdp,
        "vnc" => hub_proto::TextHelperProtocol::Vnc,
        "moonlight" => hub_proto::TextHelperProtocol::Moonlight,
        _ => hub_proto::TextHelperProtocol::Rustdesk,
    }
}

/// Takes out of `candidates` every blob id that `body` mentions.
fn forget_referenced_blobs(body: &[u8], candidates: &mut std::collections::HashMap<String, i64>) {
    const ID_LEN: usize = 64;
    let mut run = 0usize;
    for (i, b) in body.iter().enumerate() {
        if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
            run = 0;
            continue;
        }
        run += 1;
        if run >= ID_LEN
            && let Ok(id) = std::str::from_utf8(&body[i + 1 - ID_LEN..=i])
        {
            candidates.remove(id);
        }
    }
}

/// Drops from `ids` the blobs attached to messages that are still in a queue.
fn drop_queued_blobs(conn: &Connection, ids: &mut Vec<String>) -> HubResult<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let mut stmt = conn.prepare("SELECT input_json FROM queue")?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
    for row in rows {
        let input = row?;
        ids.retain(|id| !input.contains(id.as_str()));
    }
    Ok(())
}

fn hold_queue(conn: &Connection, sid: &str) -> HubResult<bool> {
    let n = conn.execute(
        "UPDATE queue SET state = 'failed', last_error = ?2
         WHERE state = 'queued' AND rowid = (
             SELECT rowid FROM queue WHERE sid = ?1 ORDER BY created_at ASC, rowid ASC LIMIT 1)",
        params![sid, QUEUE_HELD_ERROR],
    )?;
    Ok(n > 0)
}

/// Ends an item nothing will finish any more. Requests nobody can answer become `cancelled`, everything else
/// takes `status`; `partial` is streamed text that was never stored. Returns `false` when it was not open.
pub(crate) fn settle_open_item(
    item: &mut Item,
    status: hub_proto::ItemStatus,
    partial: Option<String>,
) -> bool {
    use hub_proto::{ApprovalState, ItemPayload, ItemStatus, QuestionState, SubagentState};
    if item.status != ItemStatus::Running {
        return false;
    }
    item.status = status;
    match &mut item.payload {
        ItemPayload::Approval { state, .. } => {
            item.status = ItemStatus::Done;
            if *state == ApprovalState::Pending {
                *state = ApprovalState::Cancelled;
            }
        }
        ItemPayload::Question { state, .. } => {
            item.status = ItemStatus::Done;
            if *state == QuestionState::Pending {
                *state = QuestionState::Cancelled;
            }
        }
        ItemPayload::Subagent { state, .. } if *state == SubagentState::Running => {
            *state = SubagentState::Cancelled;
        }
        ItemPayload::Assistant { text } | ItemPayload::Reasoning { text } => {
            if let Some(partial) = partial.filter(|p| p.len() > text.len()) {
                *text = partial;
            }
        }
        _ => {}
    }
    true
}

fn settle_open_items(conn: &Connection, sid: &str) -> HubResult<Vec<Item>> {
    let bodies: Vec<String> = {
        let mut stmt =
            conn.prepare("SELECT body_json FROM items WHERE sid = ?1 AND status = 'running'")?;
        let rows = stmt.query_map([sid], |r| r.get(0))?;
        rows.collect::<Result<_, _>>()?
    };
    let mut settled = Vec::new();
    for body in bodies {
        let Ok(mut item) = serde_json::from_str::<Item>(&body) else {
            continue;
        };
        if settle_open_item(&mut item, hub_proto::ItemStatus::Cancelled, None) {
            conn.execute(
                "UPDATE items SET status = ?1, body_json = ?2 WHERE id = ?3 AND sid = ?4",
                params![
                    encode_item_status(item.status),
                    serde_json::to_string(&item)?,
                    item.id,
                    sid
                ],
            )?;
            settled.push(item);
        }
    }
    Ok(settled)
}

/// Opens the secondary read-only connection used by [`Database::read_conn`]. Failure is not
/// fatal: reads then share the writer connection as before.
fn open_reader_connection(path: &Path) -> Option<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    conn.execute_batch(
        "PRAGMA busy_timeout = 5000;
         PRAGMA query_only = ON;",
    )
    .ok()?;
    Some(conn)
}

/// Idempotent v1 schema migration creating all 16 tables from 03-hub.md section 5.
fn migrate_v1(conn: &Connection) -> HubResult<()> {
    conn.execute_batch(
        "BEGIN IMMEDIATE;
         CREATE TABLE IF NOT EXISTS meta (
             key TEXT PRIMARY KEY,
             value TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS devices (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL,
             kind TEXT NOT NULL,
             fingerprint TEXT NOT NULL UNIQUE,
             expires_at INTEGER NOT NULL,
             next_fingerprint TEXT UNIQUE,
             next_expires_at INTEGER,
             role TEXT NOT NULL,
             cap TEXT,
             created_at INTEGER NOT NULL,
             last_seen_at INTEGER NOT NULL,
             revoked INTEGER NOT NULL DEFAULT 0
         );

         CREATE TABLE IF NOT EXISTS invites (
             code_hash TEXT PRIMARY KEY,
             expires_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS roots (
             path TEXT PRIMARY KEY,
             added_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS projects (
             id TEXT PRIMARY KEY,
             path TEXT NOT NULL UNIQUE,
             name TEXT NOT NULL,
             root TEXT NOT NULL,
             last_active_at INTEGER NOT NULL,
             hidden INTEGER NOT NULL DEFAULT 0
         );

         CREATE TABLE IF NOT EXISTS sessions (
             sid TEXT PRIMARY KEY,
             harness TEXT NOT NULL,
             native_id TEXT NOT NULL,
             project_id TEXT NOT NULL,
             title TEXT NOT NULL,
             status TEXT NOT NULL,
             control TEXT NOT NULL,
             origin TEXT NOT NULL,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL,
             turn_count INTEGER NOT NULL DEFAULT 0,
             config_json TEXT NOT NULL,
             usage_json TEXT,
             worktree_json TEXT,
             archived INTEGER NOT NULL DEFAULT 0,
             summary_json TEXT NOT NULL
         );
         CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_harness_native
             ON sessions(harness, native_id);

         CREATE TABLE IF NOT EXISTS turns (
             id TEXT PRIMARY KEY,
             sid TEXT NOT NULL,
             idx INTEGER NOT NULL,
             started_at INTEGER NOT NULL,
             ended_at INTEGER,
             status TEXT NOT NULL,
             checkpoint TEXT,
             FOREIGN KEY(sid) REFERENCES sessions(sid) ON DELETE CASCADE
         );

         CREATE TABLE IF NOT EXISTS items (
             id TEXT PRIMARY KEY,
             sid TEXT NOT NULL,
             turn TEXT NOT NULL,
             seq INTEGER NOT NULL,
             kind TEXT NOT NULL,
             status TEXT NOT NULL,
             agent TEXT,
             ts INTEGER NOT NULL,
             body_json TEXT NOT NULL,
             FOREIGN KEY(sid) REFERENCES sessions(sid) ON DELETE CASCADE
         );
         CREATE INDEX IF NOT EXISTS idx_items_sid_seq ON items(sid, seq);

         CREATE TABLE IF NOT EXISTS queue (
             id TEXT PRIMARY KEY,
             sid TEXT NOT NULL,
             device_id TEXT NOT NULL,
             input_json TEXT NOT NULL,
             created_at INTEGER NOT NULL,
             FOREIGN KEY(sid) REFERENCES sessions(sid) ON DELETE CASCADE
         );

         CREATE TABLE IF NOT EXISTS events (
             seq INTEGER PRIMARY KEY,
             ts INTEGER NOT NULL,
             kind TEXT NOT NULL,
             sid TEXT,
             body_json TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS receipts (
             device_id TEXT NOT NULL,
             op TEXT NOT NULL,
             method TEXT NOT NULL,
             params_hash TEXT NOT NULL,
             state TEXT NOT NULL,
             result_json TEXT,
             created_at INTEGER NOT NULL,
             PRIMARY KEY(device_id, op)
         );

         CREATE TABLE IF NOT EXISTS blobs (
             id TEXT PRIMARY KEY,
             mime TEXT NOT NULL,
             size INTEGER NOT NULL,
             name TEXT,
             created_at INTEGER NOT NULL,
             ref_count INTEGER NOT NULL DEFAULT 0,
             upload_state TEXT NOT NULL
         );

         CREATE TABLE IF NOT EXISTS checkpoints (
             id TEXT PRIMARY KEY,
             sid TEXT NOT NULL,
             turn TEXT NOT NULL,
             commit_sha TEXT NOT NULL,
             created_at INTEGER NOT NULL,
             files INTEGER NOT NULL DEFAULT 0,
             kind TEXT NOT NULL,
             FOREIGN KEY(sid) REFERENCES sessions(sid) ON DELETE CASCADE
         );

         CREATE TABLE IF NOT EXISTS quotas (
             harness TEXT PRIMARY KEY,
             body_json TEXT NOT NULL,
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS usage_daily (
             harness TEXT NOT NULL,
             day TEXT NOT NULL,
             tokens INTEGER NOT NULL DEFAULT 0,
             cost REAL NOT NULL DEFAULT 0.0,
             PRIMARY KEY(harness, day)
         );

         CREATE TABLE IF NOT EXISTS text_bindings (
             id TEXT PRIMARY KEY,
             device_id TEXT NOT NULL,
             protocol TEXT NOT NULL,
             connection_key TEXT NOT NULL,
             display_id INTEGER NOT NULL,
             frame_width INTEGER NOT NULL,
             frame_height INTEGER NOT NULL,
             desktop_binding TEXT NOT NULL,
             created_at INTEGER NOT NULL
         );

         PRAGMA user_version = 1;
         COMMIT;",
    )?;
    Ok(())
}

fn map_device_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<DeviceRecord> {
    let kind_s: String = r.get(2)?;
    let role_s: String = r.get(7)?;
    let cap_s: Option<String> = r.get(8)?;
    Ok(DeviceRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        kind: decode_device_kind(&kind_s),
        fingerprint: r.get(3)?,
        expires_at: r.get(4)?,
        next_fingerprint: r.get(5)?,
        next_expires_at: r.get(6)?,
        role: decode_device_role(&role_s),
        cap: cap_s.as_deref().map(decode_norm_mode),
        created_at: r.get(9)?,
        last_seen_at: r.get(10)?,
        revoked: r.get::<_, i64>(11)? != 0,
    })
}

pub fn encode_device_kind(k: DeviceKind) -> &'static str {
    match k {
        DeviceKind::Phone => "phone",
        DeviceKind::Tablet => "tablet",
        DeviceKind::Pc => "pc",
    }
}

fn decode_device_kind(s: &str) -> DeviceKind {
    match s {
        "tablet" => DeviceKind::Tablet,
        "pc" => DeviceKind::Pc,
        _ => DeviceKind::Phone,
    }
}

pub fn encode_device_role(r: DeviceRole) -> &'static str {
    match r {
        DeviceRole::Operator => "operator",
        DeviceRole::Viewer => "viewer",
    }
}

fn decode_device_role(s: &str) -> DeviceRole {
    match s {
        "viewer" => DeviceRole::Viewer,
        _ => DeviceRole::Operator,
    }
}

pub fn encode_norm_mode(m: NormMode) -> &'static str {
    match m {
        NormMode::Native => "native",
        NormMode::ReadOnly => "read_only",
        NormMode::Ask => "ask",
        NormMode::AutoEdit => "auto_edit",
        NormMode::Plan => "plan",
        NormMode::Full => "full",
        NormMode::Other => "other",
    }
}

fn decode_norm_mode(s: &str) -> NormMode {
    match s {
        "native" => NormMode::Native,
        "read_only" => NormMode::ReadOnly,
        "ask" => NormMode::Ask,
        "auto_edit" => NormMode::AutoEdit,
        "plan" => NormMode::Plan,
        "full" => NormMode::Full,
        _ => NormMode::Other,
    }
}

fn encode_harness_id(h: HarnessId) -> &'static str {
    match h {
        HarnessId::Codex => "codex",
        HarnessId::Claude => "claude",
        HarnessId::Pi => "pi",
        HarnessId::Agy => "agy",
        HarnessId::Dsh => "dsh",
        HarnessId::Workbuddy => "workbuddy",
        HarnessId::Echo => "echo",
    }
}

fn decode_harness_id(s: &str) -> Option<HarnessId> {
    match s {
        "codex" => Some(HarnessId::Codex),
        "claude" => Some(HarnessId::Claude),
        "pi" => Some(HarnessId::Pi),
        "agy" => Some(HarnessId::Agy),
        "dsh" => Some(HarnessId::Dsh),
        "workbuddy" => Some(HarnessId::Workbuddy),
        #[cfg(any(debug_assertions, test, feature = "dev-echo"))]
        "echo" => Some(HarnessId::Echo),
        _ => None,
    }
}

fn encode_session_status(s: SessionStatus) -> &'static str {
    match s {
        SessionStatus::Idle => "idle",
        SessionStatus::Running => "running",
        SessionStatus::AwaitingApproval => "awaiting_approval",
        SessionStatus::AwaitingInput => "awaiting_input",
        SessionStatus::Error => "error",
    }
}

fn encode_session_control(c: SessionControl) -> &'static str {
    match c {
        SessionControl::Managed => "managed",
        SessionControl::Resumable => "resumable",
        SessionControl::External => "external",
        SessionControl::Archived => "archived",
    }
}

fn encode_session_origin(o: hub_proto::SessionOrigin) -> &'static str {
    match o {
        hub_proto::SessionOrigin::Hub => "hub",
        hub_proto::SessionOrigin::Desktop => "desktop",
    }
}

fn encode_turn_status(s: TurnStatus) -> &'static str {
    match s {
        TurnStatus::Running => "running",
        TurnStatus::Completed => "completed",
        TurnStatus::Interrupted => "interrupted",
        TurnStatus::Failed => "failed",
    }
}

fn decode_turn_status(s: &str) -> TurnStatus {
    match s {
        "running" => TurnStatus::Running,
        "interrupted" => TurnStatus::Interrupted,
        "failed" => TurnStatus::Failed,
        _ => TurnStatus::Completed,
    }
}

fn encode_item_status(s: hub_proto::ItemStatus) -> &'static str {
    match s {
        hub_proto::ItemStatus::Running => "running",
        hub_proto::ItemStatus::Done => "done",
        hub_proto::ItemStatus::Failed => "failed",
        hub_proto::ItemStatus::Cancelled => "cancelled",
    }
}

fn item_kind_str(item: &Item) -> &'static str {
    use hub_proto::ItemPayload::*;
    match item.payload {
        User { .. } => "user",
        Assistant { .. } => "assistant",
        Reasoning { .. } => "reasoning",
        Tool { .. } => "tool",
        Change { .. } => "change",
        Plan { .. } => "plan",
        Todo { .. } => "todo",
        Subagent { .. } => "subagent",
        Approval { .. } => "approval",
        Question { .. } => "question",
        Artifact { .. } => "artifact",
        Notice { .. } => "notice",
        Checkpoint { .. } => "checkpoint",
    }
}

fn decode_op_state(s: &str) -> OpState {
    match s {
        "running" => OpState::Running,
        "done" => OpState::Done,
        "failed" => OpState::Failed,
        "unknown" => OpState::Unknown,
        _ => OpState::NotFound,
    }
}

impl From<BlobRow> for BlobRef {
    fn from(b: BlobRow) -> Self {
        Self {
            id: b.id,
            mime: b.mime,
            size: b.size,
            name: b.name,
            width: None,
            height: None,
        }
    }
}

impl ProjectRow {
    pub fn to_proto(&self, display_path: String, harnesses: Vec<HarnessId>) -> Project {
        Project {
            id: self.id.clone(),
            name: self.name.clone(),
            path: display_path,
            root: self.root.clone(),
            git: None,
            last_active_at: self.last_active_at,
            harnesses,
        }
    }
}
