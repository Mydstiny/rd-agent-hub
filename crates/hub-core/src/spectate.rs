use crate::error::{HubError, HubResult};
use crate::runtime::HubRuntime;
use crate::storage::now_ms;
use hub_adapters::{AdapterEvent, SpectateHandle};
use hub_proto::{
    EventKind, NoticeCode, NoticeLevel, SessionControl, SessionStatus, SpectateStateEvent,
};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

/// Incremental log-file change emitted by `LogTailWatcher` (03-hub.md section 12).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogTailChunk {
    /// Newly appended bytes starting at byte offset.
    Appended { offset: u64, bytes: Vec<u8> },
    /// File was truncated or replaced (inode changed); caller should reset and emit `sync.reset`.
    Reset { bytes: Vec<u8> },
}

/// Watches a single session log file using `notify` and reads appended bytes incrementally.
/// Detects truncation or file replacement (inode change on Unix) and emits `LogTailChunk::Reset`.
pub struct LogTailWatcher {
    _watcher: RecommendedWatcher,
    pub rx: mpsc::UnboundedReceiver<LogTailChunk>,
}

impl LogTailWatcher {
    pub fn watch(path: PathBuf) -> HubResult<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        let initial_offset = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let initial_inode = file_inode(&path);
        let state = Arc::new(std::sync::Mutex::new((initial_offset, initial_inode)));

        let target_path = path.clone();
        let watch_dir = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));

        let state_cb = Arc::clone(&state);
        let mut watcher = notify::recommended_watcher(move |res: Result<Event, notify::Error>| {
            if res.is_err() {
                return;
            }
            let mut guard = state_cb.lock().unwrap();
            let (ref mut offset, ref mut prev_inode) = *guard;
            if let Some(chunk) = read_log_delta(&target_path, offset, prev_inode) {
                let _ = tx.send(chunk);
            }
        })
        .map_err(|e| HubError::Internal(format!("notify watcher init failed: {e}")))?;

        watcher
            .watch(&watch_dir, RecursiveMode::NonRecursive)
            .map_err(|e| HubError::Internal(format!("notify watch failed: {e}")))?;

        Ok(Self {
            _watcher: watcher,
            rx,
        })
    }
}

pub fn read_log_delta(
    path: &Path,
    offset: &mut u64,
    prev_inode: &mut Option<u64>,
) -> Option<LogTailChunk> {
    let meta = fs::metadata(path).ok()?;
    let cur_len = meta.len();
    let cur_inode = file_inode(path);

    let replaced = match (*prev_inode, cur_inode) {
        (Some(old), Some(new)) => old != new,
        (None, Some(_)) => true,
        _ => false,
    };

    if replaced || cur_len < *offset {
        let bytes = fs::read(path).ok()?;
        *offset = bytes.len() as u64;
        *prev_inode = cur_inode;
        return Some(LogTailChunk::Reset { bytes });
    }

    if cur_len == *offset {
        return None;
    }

    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(*offset)).ok()?;
    let mut bytes = Vec::with_capacity((cur_len - *offset) as usize);
    file.read_to_end(&mut bytes).ok()?;
    let start_off = *offset;
    *offset = start_off + bytes.len() as u64;
    if bytes.is_empty() {
        None
    } else {
        Some(LogTailChunk::Appended {
            offset: start_off,
            bytes,
        })
    }
}

#[cfg(unix)]
fn file_inode(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).ok().map(|m| m.ino())
}

#[cfg(not(unix))]
fn file_inode(_path: &Path) -> Option<u64> {
    None
}

/// How long the events of one transcript change are collected before they are applied together.
const SPECTATE_BATCH_WINDOW: Duration = Duration::from_millis(40);
/// Most item events one batch sends one by one. A larger one (a transcript replayed from its start) is
/// stored and announced with a single `sync.reset`: each connection only holds 1024 frames.
const SPECTATE_BATCH_MAX_EVENTS: usize = 64;

struct ActiveSpectate {
    _handle: SpectateHandle,
    pump: tokio::task::JoinHandle<()>,
    stop_task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for ActiveSpectate {
    fn drop(&mut self) {
        // What the adapter still has queued must not reach a session the Hub now runs itself.
        self.pump.abort();
    }
}

enum SpectateOut {
    Event(EventKind, serde_json::Value),
    Delta(String, usize, String),
}

/// Tracks active spectate tasks for `external` sessions (03-hub.md section 12).
pub struct SpectateManager {
    active: AsyncMutex<HashMap<String, ActiveSpectate>>,
    stop_grace: Duration,
}

impl Default for SpectateManager {
    fn default() -> Self {
        Self::new(Duration::from_secs(30))
    }
}

impl SpectateManager {
    pub fn new(stop_grace: Duration) -> Self {
        Self {
            active: AsyncMutex::new(HashMap::new()),
            stop_grace,
        }
    }

    pub async fn active_count(&self) -> usize {
        self.active.lock().await.len()
    }

    pub async fn is_active(&self, sid: &str) -> bool {
        self.active.lock().await.contains_key(sid)
    }

    pub async fn stop(&self, sid: &str) -> bool {
        let mut guard = self.active.lock().await;
        if let Some(mut entry) = guard.remove(sid) {
            if let Some(stop_task) = entry.stop_task.take() {
                stop_task.abort();
            }
            true
        } else {
            false
        }
    }
}

impl HubRuntime {
    /// Reconciles active spectate tasks whenever `session.watch` or connection state changes.
    /// Starts spectating any watched `external` session whose adapter supports spectate,
    /// and schedules stop 30s after the last watcher leaves.
    pub async fn sync_spectate_watchers(self: &Arc<Self>) {
        let watched_sids: HashSet<String> = {
            let conns = self.connections.read().unwrap();
            let mut set = HashSet::new();
            for handle in conns.values() {
                for sid in handle.watched.read().unwrap().iter() {
                    set.insert(sid.clone());
                }
            }
            set
        };

        // Start spectating watched external sessions that aren't active yet
        for sid in &watched_sids {
            let Ok(Some(row)) = self.db.get_session(sid) else {
                continue;
            };
            if row.summary.control != SessionControl::External || !row.summary.spectatable {
                continue;
            }
            let mut active = self.spectate.active.lock().await;
            if let Some(entry) = active.get_mut(sid) {
                if let Some(stop_task) = entry.stop_task.take() {
                    stop_task.abort();
                }
                continue;
            }
            drop(active);

            let Ok(adapter) = self.get_adapter(row.harness) else {
                continue;
            };
            let (tx, mut rx) = mpsc::unbounded_channel();
            match adapter.spectate(&row.native_id, tx).await {
                Ok(handle) => {
                    // Pump spectated events into SQLite items + detail events
                    let rt_pump = Arc::clone(self);
                    let pump = tokio::spawn(async move {
                        // Adapters replay the whole transcript first. Bring the cache up to date with it
                        // before, so that the replay is mostly known, and learn which entries are the Hub's
                        // own turns: the cache has those under other ids.
                        let force = rt_pump
                            .db
                            .list_turns(&row.sid)
                            .is_ok_and(|turns| !turns.is_empty());
                        let hub_made = Arc::new(
                            rt_pump
                                .sync_history(&row.sid, &row, force)
                                .await
                                .map(|sync| sync.hub_made)
                                .unwrap_or_default(),
                        );
                        while let Some(first) = rx.recv().await {
                            let mut batch = vec![first];
                            tokio::time::sleep(SPECTATE_BATCH_WINDOW).await;
                            while let Ok(ev) = rx.try_recv() {
                                batch.push(ev);
                            }
                            if rt_pump.sessions.contains(&row.sid).await {
                                continue;
                            }
                            let (rt, sid) = (Arc::clone(&rt_pump), row.sid.clone());
                            let hub_made = Arc::clone(&hub_made);
                            let _ = tokio::task::spawn_blocking(move || {
                                rt.apply_spectate_batch(&sid, batch, &hub_made)
                            })
                            .await;
                        }
                    });
                    self.spectate.active.lock().await.insert(
                        sid.clone(),
                        ActiveSpectate {
                            _handle: handle,
                            pump,
                            stop_task: None,
                        },
                    );
                    let _ = self.publish_event(
                        EventKind::SpectateState,
                        Some(sid),
                        serde_json::to_value(SpectateStateEvent {
                            active: true,
                            reason: None,
                        })
                        .unwrap_or_else(|_| json!({ "active": true })),
                    );
                }
                Err(_) => {
                    let _ = self.publish_event(
                        EventKind::SpectateState,
                        Some(sid),
                        serde_json::to_value(SpectateStateEvent {
                            active: false,
                            reason: Some("spectate_unavailable".to_string()),
                        })
                        .unwrap_or_else(|_| json!({ "active": false })),
                    );
                }
            }
        }

        // Schedule stop for any active spectate whose session is no longer watched
        let grace = self.spectate.stop_grace;
        let mut active = self.spectate.active.lock().await;
        let to_schedule: Vec<String> = active
            .keys()
            .filter(|sid| !watched_sids.contains(*sid))
            .cloned()
            .collect();
        for sid in to_schedule {
            if let Some(entry) = active.get_mut(&sid)
                && entry.stop_task.is_none()
            {
                let rt_stop = Arc::clone(self);
                let sid_stop = sid.clone();
                entry.stop_task = Some(tokio::spawn(async move {
                    tokio::time::sleep(grace).await;
                    let removed = rt_stop.spectate.active.lock().await.remove(&sid_stop);
                    if removed.is_some() {
                        let _ = rt_stop.publish_event(
                            EventKind::SpectateState,
                            Some(&sid_stop),
                            serde_json::to_value(SpectateStateEvent {
                                active: false,
                                reason: Some("no_watchers".to_string()),
                            })
                            .unwrap_or_else(|_| json!({ "active": false })),
                        );
                    }
                }));
            }
        }
    }

    fn apply_spectate_batch(
        &self,
        sid: &str,
        batch: Vec<AdapterEvent>,
        hub_made: &HashSet<String>,
    ) {
        let mut out = Vec::new();
        for ev in batch {
            self.apply_spectate_event(sid, ev, hub_made, &mut out);
        }
        let events = out
            .iter()
            .filter(|o| matches!(o, SpectateOut::Event(..)))
            .count();
        if events > SPECTATE_BATCH_MAX_EVENTS {
            let _ = self.publish_event(EventKind::SyncReset, Some(sid), json!({}));
            return;
        }
        for o in out {
            match o {
                SpectateOut::Event(kind, val) => {
                    let _ = self.publish_event(kind, Some(sid), val);
                }
                SpectateOut::Delta(id, off, text) => {
                    self.publish_ephemeral_delta(sid, &id, off, text);
                }
            }
        }
    }

    /// Stores one spectated event and adds what clients have to hear about it to `out`.
    fn apply_spectate_event(
        &self,
        sid: &str,
        ev: AdapterEvent,
        hub_made: &HashSet<String>,
        out: &mut Vec<SpectateOut>,
    ) {
        match ev {
            AdapterEvent::ItemStarted { mut item } => {
                if hub_made.contains(&item.id) {
                    return;
                }
                item.seq = self
                    .db
                    .get_item(&item.id)
                    .ok()
                    .flatten()
                    .map(|existing| existing.seq)
                    .unwrap_or_else(|| self.db.next_item_seq(sid).unwrap_or(1));
                self.blobs.adopt_tool_images(&self.db, &item);
                let _ = self.db.upsert_item(sid, &item);
                if let Ok(val) = serde_json::to_value(hub_proto::ItemEvent { item }) {
                    out.push(SpectateOut::Event(EventKind::ItemStarted, val));
                }
            }
            AdapterEvent::ItemUpdated { id, patch } => {
                if hub_made.contains(&id) {
                    return;
                }
                let _ = self.db.patch_item(sid, &id, &patch);
                if let Ok(val) = serde_json::to_value(hub_proto::ItemUpdatedEvent { id, patch }) {
                    out.push(SpectateOut::Event(EventKind::ItemUpdated, val));
                }
            }
            AdapterEvent::ItemCompleted { mut item } => {
                if hub_made.contains(&item.id) {
                    return;
                }
                let existing = self.db.get_item(&item.id).ok().flatten();
                item.seq = existing
                    .as_ref()
                    .map(|e| e.seq)
                    .unwrap_or_else(|| self.db.next_item_seq(sid).unwrap_or(1));
                // 观看开始时适配器会把整份记录重放一遍；内容没变的条目不再落库和广播，
                // 否则每次打开长会话都会刷出上万条 item.completed。
                if let Some(e) = &existing
                    && serde_json::to_value(e).ok() == serde_json::to_value(&item).ok()
                {
                    return;
                }
                self.blobs.adopt_tool_images(&self.db, &item);
                let _ = self.db.upsert_item(sid, &item);
                if let Ok(val) = serde_json::to_value(hub_proto::ItemEvent { item }) {
                    out.push(SpectateOut::Event(EventKind::ItemCompleted, val));
                }
            }
            AdapterEvent::ItemDelta { id, off, text } => {
                if !hub_made.contains(&id) {
                    out.push(SpectateOut::Delta(id, off, text));
                }
            }
            AdapterEvent::Notice {
                turn_id,
                level,
                code,
                data,
            } => {
                let _ = self.emit_notice_item(sid, &turn_id, level, code, data);
            }
            _ => {}
        }
    }

    /// Passively polls `external_activity()` across registered adapters and transitions
    /// non-managed sessions between `resumable` and `external` (03-hub.md section 7.2).
    pub async fn poll_external_activity(self: &Arc<Self>) -> HubResult<()> {
        let mut busy_native: HashSet<(hub_proto::HarnessId, String)> = HashSet::new();
        // A harness that could not answer says nothing about its sessions: they stay as they are.
        let mut unknown: HashSet<hub_proto::HarnessId> = HashSet::new();
        for (&harness_id, adapter) in &self.adapters {
            match adapter.external_activity().await {
                Ok(list) => busy_native.extend(
                    list.into_iter()
                        .filter(|act| act.busy)
                        .map(|act| (harness_id, act.native_id)),
                ),
                Err(_) => {
                    unknown.insert(harness_id);
                }
            }
        }

        let db = self.db.clone();
        let sessions = tokio::task::spawn_blocking(move || db.list_sessions())
            .await
            .map_err(|e| HubError::Internal(e.to_string()))??;
        let now = now_ms();
        for mut row in sessions {
            if row.archived
                || unknown.contains(&row.harness)
                || self.sessions.contains(&row.sid).await
            {
                continue;
            }
            let is_busy_ext = busy_native.contains(&(row.harness, row.native_id.clone()));
            if is_busy_ext && row.summary.control == SessionControl::Resumable {
                row.summary.control = SessionControl::External;
                row.summary.status = SessionStatus::Running;
                row.summary.status_since = now;
                row.summary.updated_at = now;
                self.db
                    .upsert_session(&row.native_id, &row.summary, false)?;
                self.publish_session_upserted(&row.summary)?;
                let _ = self.emit_notice_item(
                    &row.sid,
                    "",
                    NoticeLevel::Info,
                    NoticeCode::ExternalStarted,
                    None,
                );
            } else if !is_busy_ext && row.summary.control == SessionControl::External {
                row.summary.control = SessionControl::Resumable;
                row.summary.status = SessionStatus::Idle;
                row.summary.status_since = now;
                row.summary.updated_at = now;
                self.db
                    .upsert_session(&row.native_id, &row.summary, false)?;
                self.publish_session_upserted(&row.summary)?;
                let _ = self.emit_notice_item(
                    &row.sid,
                    "",
                    NoticeLevel::Info,
                    NoticeCode::ExternalFinished,
                    None,
                );
                if self.db.count_queue(&row.sid).unwrap_or(0) > 0 {
                    let _ = self.db.set_desktop_drain_pending(&row.sid);
                }
            }
        }

        self.drain_desktop_queues(|harness, native_id| {
            unknown.contains(&harness) || busy_native.contains(&(harness, native_id.to_string()))
        })
        .await?;
        self.sync_spectate_watchers().await;
        Ok(())
    }
}
