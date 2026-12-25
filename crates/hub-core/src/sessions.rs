use crate::error::{HubError, HubResult};
use crate::lifecycle::cancel_open_requests;
use crate::paths::{display_path_with_tilde, resolve_within_roots};
use crate::pki::sha256_hex;
use crate::runtime::{HubRuntime, RequestContext};
use crate::storage::{ProjectRow, now_ms};
use crate::worktree::StoredWorktree;
use futures_util::future::join_all;
use hub_adapters::{
    AdapterError, AdapterEvent, ApprovalDecision, ConfigPatch, HarnessAdapter, ItemRef,
    LiveSession, OpenSpec, PageReq, QuestionAnswers, SendMode, UserInput, mode_allowed_under_cap,
};
use hub_proto::{
    ApprovalAnswerParams, ApprovalKind, ApprovalOption, ApprovalPendingEvent,
    ApprovalResolvedEvent, ApprovalState, BgQueueItem, BgState, EnvUpdatedEvent, ErrorCode,
    EventKind, HarnessApp, HarnessId, HarnessInfo, HarnessState, Item, ItemDeltaEvent, ItemEvent,
    ItemPayload, ItemStatus, ItemUpdatedEvent, MAX_ATTACHMENTS_PER_MESSAGE, MAX_MESSAGE_TEXT_BYTES,
    ModeInfo, NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PendingResolutionKind, PlanState,
    QuestionAnswerParams, QuestionState, QueueMode, QueueRemoveParams, SendInput, SendWhen,
    SessionAgentItemsParams, SessionAgentItemsResult, SessionAgentsResult, SessionArtifactsResult,
    SessionBgStopParams, SessionConfig, SessionConfigParams, SessionConfigResult, SessionControl,
    SessionCreateParams, SessionEnvResult, SessionForkParams, SessionHandoffParams,
    SessionListParams, SessionListResult, SessionLive, SessionOrigin, SessionPending,
    SessionProjectRef, SessionReadParams, SessionReadResult, SessionRenameParams, SessionStatus,
    SessionSummary, SessionTakeParams, SidParams, SidResult, StateResult, Turn, TurnEvent,
    TurnSendParams, TurnSendResult, TurnStatus, UsageUpdatedEvent, UserVia,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc};
use ulid::Ulid;

use crate::history::ITEM_PARSER_REV;

const DELTA_COALESCE_WINDOW: Duration = Duration::from_millis(50);
const MAX_PER_SESSION_PROCESSES: usize = 6;
/// How long taking a session over waits for its history to be read; opening it later reads the rest.
const TAKE_HISTORY_WAIT: Duration = Duration::from_secs(10);
const CLOSE_INTERRUPT_WAIT: Duration = Duration::from_secs(5);
const PLAN_PROCEED_PROMPT_ZH: &str = include_str!("plan/proceed_prompt.zh-CN.txt");
const PLAN_PROCEED_PROMPT_EN: &str = include_str!("plan/proceed_prompt.en-US.txt");
const HANDOFF_SUMMARY_PROMPT: &str = include_str!("handoff/summary_prompt.txt");
const MAX_HANDOFF_TRANSCRIPT_BYTES: usize = 80 * 1024;
/// `session.read` item budget when the client sends no `maxBytes` (older apps). The app's
/// WebSocket layer rejects messages over 4 MiB, so a page stays well below that.
const SESSION_READ_DEFAULT_MAX_BYTES: usize = 2 * 1024 * 1024;
const SESSION_READ_MIN_MAX_BYTES: usize = 64 * 1024;
const SESSION_READ_MAX_MAX_BYTES: usize = 3 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct PendingApprovalRecord {
    pub item_id: String,
    pub akind: ApprovalKind,
    pub body: String,
    pub in_flight: bool,
    pub resolved: bool,
    pub final_state: Option<ApprovalState>,
    pub synthetic_plan: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingQuestionRecord {
    pub item_id: String,
    pub in_flight: bool,
    pub resolved: bool,
    pub final_state: Option<QuestionState>,
}

pub(crate) struct ManagedSession {
    pub sid: String,
    pub harness: HarnessId,
    pub native_id: String,
    pub cwd: PathBuf,
    pub live: AsyncMutex<Option<Box<dyn LiveSession>>>,
    pub state: std::sync::Mutex<ManagedSessionState>,
    pub turn_done_notify: Notify,
}

/// The first line of a message with something on it, short enough for a list row.
fn title_from_message(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    truncate_chars(line, 60)
}

/// How long an idle session with background work (a dev server, a build) is kept open.
const BACKGROUND_WORK_GRACE: Duration = Duration::from_secs(6 * 3600);

impl ManagedSession {
    /// Cleanly closes the underlying `LiveSession`: optionally sends `interrupt()` and waits
    /// up to 5s for an active turn to finish before taking ownership and awaiting `close()`.
    pub(crate) async fn close_live(&self, interrupt_first: bool) {
        if interrupt_first {
            let is_active = {
                let st = self.state.lock().unwrap();
                st.current_turn_id.is_some() || st.dispatching
            };
            if is_active {
                let notified = self.turn_done_notify.notified();
                tokio::pin!(notified);
                {
                    let mut live_guard = self.live.lock().await;
                    if let Some(live) = live_guard.as_mut() {
                        let _ = live.interrupt().await;
                    }
                }
                let still_active = {
                    let st = self.state.lock().unwrap();
                    st.current_turn_id.is_some() || st.dispatching
                };
                if still_active {
                    let _ = tokio::time::timeout(CLOSE_INTERRUPT_WAIT, notified).await;
                }
            }
        }
        let taken = {
            let mut live_guard = self.live.lock().await;
            live_guard.take()
        };
        if let Some(live_box) = taken {
            let _ = tokio::time::timeout(CLOSE_INTERRUPT_WAIT, live_box.close()).await;
        }
    }
}

pub(crate) struct ManagedSessionState {
    pub summary: SessionSummary,
    pub last_activity: Instant,
    pub current_turn_id: Option<String>,
    pub dispatching: bool,
    pub interrupt_gen: u64,
    pub pending_checkpoint_id: Option<String>,
    pub pending_approvals: HashMap<String, PendingApprovalRecord>,
    pub pending_questions: HashMap<String, PendingQuestionRecord>,
    pub running_item_texts: HashMap<String, String>,
    pub last_upserted_at: Option<Instant>,
    pub interrupted_preserves_queue: bool,
    pub pending_via_overrides: VecDeque<SentMessage>,
    pub item_via_overrides: HashMap<String, SentMessage>,
    pub next_item_seq: u64,
    pub item_seqs: HashMap<String, u64>,
    pub accounted_tokens: u64,
    pub accounted_cost_usd: f64,
    pub last_bg: BgState,
    pub last_device_name: Option<String>,
    pub pre_plan_mode: Option<(String, NormMode)>,
    pub last_plan_item_in_turn: Option<(String, String)>,
    pub had_native_plan_approval_in_turn: bool,
    /// The turn an error notice has already explained.
    pub explained_turn: Option<String>,
    /// The last turn that failed without one, and when.
    pub unexplained_failure: Option<(String, Instant)>,
    /// Taken out of [`SessionManager`]: late events must not touch the session row any more.
    pub detached: bool,
}

/// A message on its way to the engine.
pub(crate) struct OutgoingInput {
    pub sent: UserInput,
    /// The text the conversation shows: `sent.text` without what the Hub adds for the engine.
    pub shown: String,
}

impl From<UserInput> for OutgoingInput {
    fn from(sent: UserInput) -> Self {
        let shown = sent.text.clone();
        Self { sent, shown }
    }
}

/// What the Hub knows about a message the engine is about to echo as a user item.
#[derive(Debug, Clone)]
pub(crate) struct SentMessage {
    pub via: UserVia,
    pub device: Option<String>,
    pub sent: String,
    pub shown: String,
    pub refs: Vec<String>,
}

pub struct SessionManager {
    pub(crate) managed: AsyncMutex<HashMap<String, Arc<ManagedSession>>>,
    take_locks: std::sync::Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    pub fn new() -> Self {
        Self {
            managed: AsyncMutex::new(HashMap::new()),
            take_locks: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub async fn managed_count(&self) -> usize {
        self.managed.lock().await.len()
    }

    pub(crate) async fn get(&self, sid: &str) -> Option<Arc<ManagedSession>> {
        self.managed.lock().await.get(sid).cloned()
    }

    pub(crate) async fn contains(&self, sid: &str) -> bool {
        self.managed.lock().await.contains_key(sid)
    }

    pub(crate) fn sid_lock(&self, sid: &str) -> Arc<AsyncMutex<()>> {
        let mut guard = self.take_locks.lock().unwrap();
        if guard.len() > 256 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(sid.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub async fn active_session_devices(&self) -> HashMap<String, String> {
        let guard = self.managed.lock().await;
        let mut out = HashMap::new();
        for (sid, sess) in guard.iter() {
            if let Some(dev) = sess.state.lock().unwrap().last_device_name.clone() {
                out.insert(sid.clone(), dev);
            }
        }
        out
    }
}

impl HubRuntime {
    pub async fn close_all_sessions(&self) {
        let _ = self.maintenance_shutdown.send(true);
        let sessions: Vec<Arc<ManagedSession>> = {
            let mut guard = self.sessions.managed.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        join_all(sessions.into_iter().map(|sess| async move {
            sess.close_live(true).await;
            let mut summary = {
                let mut st = sess.state.lock().unwrap();
                st.detached = true;
                st.summary.control = SessionControl::Resumable;
                st.summary.status = SessionStatus::Idle;
                st.summary.pending = SessionPending::default();
                st.summary.live = None;
                st.summary.updated_at = now_ms();
                st.summary.clone()
            };
            summary.control = SessionControl::Resumable;
            self.settle_detached(&sess);
            let _ = self.db.upsert_session(&sess.native_id, &summary, false);
        }))
        .await;
    }

    /// Evicts idle managed sessions that have been inactive for at least `idle_for`.
    pub async fn evict_idle_managed_sessions(&self, idle_for: Duration) -> usize {
        let candidates: Vec<Arc<ManagedSession>> = {
            let mut guard = self.sessions.managed.lock().await;
            let stale_sids: Vec<String> = guard
                .iter()
                .filter_map(|(sid, sess)| {
                    let st = sess.state.lock().unwrap();
                    let is_idle = (st.summary.status == SessionStatus::Idle
                        || st.summary.status == SessionStatus::Error)
                        && !st.dispatching
                        && st.current_turn_id.is_none();
                    // Closing the session ends what it left running in the background: wait for that, within reason.
                    let limit = if st.last_bg.terminals.is_empty() {
                        idle_for
                    } else {
                        idle_for.max(BACKGROUND_WORK_GRACE)
                    };
                    if is_idle && st.last_activity.elapsed() >= limit {
                        Some(sid.clone())
                    } else {
                        None
                    }
                })
                .collect();
            stale_sids
                .into_iter()
                .filter_map(|sid| guard.remove(&sid))
                .collect()
        };

        let count = candidates.len();
        for evicted in candidates {
            evicted.close_live(false).await;
            let summary = {
                let mut st = evicted.state.lock().unwrap();
                st.detached = true;
                st.summary.control = SessionControl::Resumable;
                st.summary.live = None;
                st.summary.updated_at = now_ms();
                st.summary.clone()
            };
            let _ = self.db.upsert_session(&evicted.native_id, &summary, false);
            let _ = self.publish_session_upserted(&summary);
        }
        count
    }

    /// Synchronizes local desktop sessions from ready harnesses under current `allowed_roots`
    /// using deterministic `h_<sha256[:20]>` session IDs (03-hub.md section 7.2).
    pub async fn sync_local_sessions(self: &Arc<Self>) -> HubResult<usize> {
        let allowed_roots: Vec<PathBuf> = self
            .db
            .list_roots()?
            .into_iter()
            .filter_map(|r| std::fs::canonicalize(r).ok())
            .collect();
        if allowed_roots.is_empty() {
            return Ok(0);
        }

        let active_harnesses: Vec<HarnessInfo> = self
            .harness_cache
            .read()
            .unwrap()
            .iter()
            .filter(|h| {
                // Antigravity's desktop conversations are read from its files, without `agy`.
                let files_only =
                    h.id == HarnessId::Agy && !h.installed && h.apps.contains(&HarnessApp::Desktop);
                (h.installed || files_only)
                    && h.enabled
                    && (files_only
                        || h.state == HarnessState::Ready
                        || h.error.as_ref().is_some_and(|e| {
                            e.code == hub_proto::HarnessErrorCode::HarnessNotLoggedIn
                        }))
            })
            .cloned()
            .collect();

        let mut synced = 0usize;
        for h_info in active_harnesses {
            let Ok(adapter) = self.get_adapter(h_info.id) else {
                continue;
            };
            let mut all_metas = Vec::new();
            let mut seen_native: HashSet<String> = HashSet::new();
            let mut cursor: Option<String> = None;
            for _page_idx in 0..15 {
                let Ok(Ok(page)) = tokio::time::timeout(
                    Duration::from_secs(15),
                    adapter.list_sessions(hub_adapters::ListQuery {
                        cwd: None,
                        archived: false,
                        cursor: cursor.clone(),
                        limit: 500,
                    }),
                )
                .await
                else {
                    break;
                };
                if page.items.is_empty() {
                    break;
                }
                for meta in page.items {
                    if seen_native.insert(meta.native_id.clone()) {
                        all_metas.push(meta);
                    }
                }
                let next = page.next.filter(|c| !c.is_empty());
                if next.is_none() || next == cursor || all_metas.len() >= 3000 {
                    break;
                }
                cursor = next;
            }
            if h_info.id == HarnessId::Agy {
                for meta in scan_agy_cli_summary_db() {
                    if seen_native.insert(meta.native_id.clone()) {
                        all_metas.push(meta);
                    }
                }
            }
            self.drop_hidden_desktop_sessions(h_info.id, adapter.as_ref(), &seen_native)
                .await;

            let default_mode_id = h_info
                .caps
                .modes
                .iter()
                .find(|m| m.norm == NormMode::AutoEdit)
                .or_else(|| {
                    h_info
                        .caps
                        .modes
                        .iter()
                        .find(|m| m.norm == NormMode::Native)
                })
                .or_else(|| h_info.caps.modes.iter().find(|m| m.norm == NormMode::Ask))
                .or_else(|| h_info.caps.modes.first())
                .map(|m| (m.id.clone(), m.norm))
                .unwrap_or_else(|| ("native".to_string(), NormMode::Native));
            let default_model = h_info
                .models
                .as_ref()
                .and_then(|ms| ms.first().map(|m| (m.id.clone(), m.default_effort.clone())));

            for meta in all_metas {
                if meta.archived {
                    continue;
                }
                let Ok(canon_cwd) = std::fs::canonicalize(&meta.cwd) else {
                    continue;
                };
                let Some(matched_root) = allowed_roots.iter().find(|r| canon_cwd.starts_with(r))
                else {
                    continue;
                };
                let rel = canon_cwd
                    .strip_prefix(matched_root)
                    .ok()
                    .and_then(|p| p.to_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(".");
                let root_str = matched_root.to_string_lossy().to_string();
                let Ok(project_row) =
                    self.resolve_or_register_project(None, Some(&root_str), Some(rel))
                else {
                    continue;
                };

                if let Some(mut existing) =
                    self.db.find_session_by_native(h_info.id, &meta.native_id)?
                {
                    if existing.archived || self.sessions.contains(&existing.sid).await {
                        continue;
                    }
                    let mut changed = false;
                    if meta.app.is_some() && existing.summary.app != meta.app {
                        existing.summary.app = meta.app;
                        changed = true;
                    }
                    // Capability upgrades (e.g. Antigravity transcripts became spectatable).
                    if existing.summary.spectatable != h_info.caps.spectate {
                        existing.summary.spectatable = h_info.caps.spectate;
                        changed = true;
                    }
                    if let Some(ref t) = meta.title
                        && !t.trim().is_empty()
                        && existing.summary.title != *t
                    {
                        existing.summary.title = t.clone();
                        changed = true;
                    }
                    // 不由 Hub 持有的会话，以 harness 自己给出的时间为准（可以往回改）。
                    // 只取较大值会把错误的时间永久留下：旧版 Antigravity 适配器把更新时间填成「当前时间」，
                    // 这些会话从此一直排在列表最前面。
                    if meta.updated_at > 0 && meta.updated_at != existing.summary.updated_at {
                        existing.summary.updated_at = meta.updated_at;
                        changed = true;
                    }
                    // Refresh model/effort/fast/mode from real desktop transcripts for unmanaged sessions
                    if let Some(ref m) = meta.config.model
                        && !m.trim().is_empty()
                        && existing.summary.config.model.as_deref() != Some(m.as_str())
                    {
                        existing.summary.config.model = Some(m.clone());
                        changed = true;
                    }
                    if let Some(ref eff) = meta.config.effort
                        && !eff.trim().is_empty()
                        && existing.summary.config.effort.as_deref() != Some(eff.as_str())
                    {
                        existing.summary.config.effort = Some(eff.clone());
                        changed = true;
                    }
                    if let Some(fast) = meta.config.fast
                        && existing.summary.config.fast != Some(fast)
                    {
                        existing.summary.config.fast = Some(fast);
                        changed = true;
                    }
                    if !meta.config.mode.trim().is_empty()
                        && existing.summary.config.norm == NormMode::ReadOnly
                        && meta.config.norm != NormMode::ReadOnly
                    {
                        existing.summary.config.mode = meta.config.mode.clone();
                        existing.summary.config.norm = meta.config.norm;
                        changed = true;
                    }
                    if changed {
                        self.db
                            .upsert_session(&existing.native_id, &existing.summary, false)?;
                        let _ = self.publish_session_upserted(&existing.summary);
                    }
                    continue;
                }

                let hash_input = format!(
                    "{}:{}",
                    crate::config::HubConfig::harness_key(h_info.id),
                    meta.native_id
                );
                let sid = format!("h_{}", &sha256_hex(hash_input.as_bytes())[..20]);
                let now = now_ms();
                let created_at = if meta.created_at > 0 {
                    meta.created_at
                } else {
                    now
                };
                let updated_at = if meta.updated_at > 0 {
                    meta.updated_at
                } else {
                    created_at
                };
                let resolved_model = meta
                    .config
                    .model
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| default_model.as_ref().map(|(id, _)| id.clone()));
                let resolved_effort = meta
                    .config
                    .effort
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| {
                        if meta.config.model.is_none() {
                            default_model.as_ref().and_then(|(_, eff)| eff.clone())
                        } else {
                            None
                        }
                    });
                let (resolved_mode, resolved_norm) = if !meta.config.mode.trim().is_empty() {
                    (meta.config.mode.clone(), meta.config.norm)
                } else {
                    (default_mode_id.0.clone(), default_mode_id.1)
                };
                let summary = SessionSummary {
                    sid,
                    harness: h_info.id,
                    project: SessionProjectRef {
                        id: project_row.id,
                        name: project_row.name,
                    },
                    title: meta.title.unwrap_or_default(),
                    status: SessionStatus::Idle,
                    status_since: updated_at,
                    control: SessionControl::Resumable,
                    origin: SessionOrigin::Desktop,
                    live: None,
                    created_at,
                    updated_at,
                    turn_count: meta.turn_count,
                    worktree: None,
                    config: SessionConfig {
                        model: resolved_model,
                        effort: resolved_effort,
                        mode: resolved_mode,
                        norm: resolved_norm,
                        fast: meta.config.fast,
                    },
                    usage: None,
                    pending: SessionPending::default(),
                    queued: 0,
                    change: None,
                    spectatable: h_info.caps.spectate,
                    app: meta.app,
                };
                self.db.upsert_session(&meta.native_id, &summary, false)?;
                let _ = self.publish_session_upserted(&summary);
                synced += 1;
            }
        }
        Ok(synced)
    }

    /// Removes cached desktop sessions of `harness` that the latest listing left out and the
    /// harness identifies as not being user conversations — Codex guardian reviewers and spawned
    /// subagents, which older listings stored (titled with the injected AGENTS.md text).
    /// Sessions the Hub runs, Hub-started sessions, and ids the harness cannot place stay.
    async fn drop_hidden_desktop_sessions(
        &self,
        harness: HarnessId,
        adapter: &dyn HarnessAdapter,
        listed: &HashSet<String>,
    ) {
        let Ok(rows) = self.db.list_sessions() else {
            return;
        };
        let mut candidates: HashMap<String, String> = HashMap::new();
        for row in rows {
            if row.harness != harness
                || row.summary.origin != SessionOrigin::Desktop
                || listed.contains(&row.native_id)
                || self.sessions.contains(&row.sid).await
            {
                continue;
            }
            candidates.insert(row.native_id, row.sid);
        }
        if candidates.is_empty() {
            return;
        }
        let ids: Vec<String> = candidates.keys().cloned().collect();
        let hidden = adapter.hidden_sessions(&ids).await;
        let mut removed = 0usize;
        for native_id in hidden {
            let Some(sid) = candidates.get(&native_id) else {
                continue;
            };
            if self.sessions.contains(sid).await {
                continue;
            }
            self.spectate.stop(sid).await;
            if self.db.delete_session(sid).unwrap_or(false) {
                let _ = self.publish_session_removed(sid);
                removed += 1;
            }
        }
        if removed > 0 {
            tracing::info!(?harness, removed, "dropped cached subagent sessions");
        }
    }

    pub(crate) async fn handle_session_list(
        &self,
        params: SessionListParams,
    ) -> HubResult<SessionListResult> {
        let limit = params.limit.unwrap_or(100).clamp(1, 500) as usize;
        let offset = params
            .cursor
            .as_deref()
            .and_then(|c| c.parse::<usize>().ok())
            .unwrap_or(0);

        let allowed_roots: Vec<PathBuf> = self
            .db
            .list_roots()?
            .into_iter()
            .filter_map(|r| std::fs::canonicalize(r).ok())
            .collect();
        let allowed_project_ids: std::collections::HashSet<String> = self
            .db
            .list_projects()?
            .into_iter()
            .filter(|pr| {
                std::fs::canonicalize(&pr.path)
                    .ok()
                    .is_some_and(|p| allowed_roots.iter().any(|r| p.starts_with(r)))
            })
            .map(|pr| pr.id)
            .collect();

        let all = self.db.list_sessions()?;
        let filtered: Vec<SessionSummary> = all
            .into_iter()
            .filter(|row| {
                if !allowed_project_ids.contains(&row.project_id)
                    || self.is_hidden_by_source(&row.summary)
                {
                    return false;
                }
                if let Some(ref f) = params.filter {
                    if let Some(h) = f.harness
                        && row.harness != h
                    {
                        return false;
                    }
                    if let Some(ref pid) = f.project_id
                        && &row.project_id != pid
                    {
                        return false;
                    }
                    if let Some(ctrl) = f.control
                        && row.summary.control != ctrl
                    {
                        return false;
                    }
                    if let Some(arch) = f.archived
                        && row.archived != arch
                    {
                        return false;
                    }
                }
                true
            })
            .map(|r| r.summary)
            .collect();

        let total = filtered.len();
        let page: Vec<SessionSummary> = filtered.into_iter().skip(offset).take(limit).collect();
        let next = if offset + page.len() < total {
            Some((offset + page.len()).to_string())
        } else {
            None
        };

        Ok(SessionListResult {
            sessions: page,
            next,
        })
    }

    pub(crate) async fn handle_session_read(
        &self,
        params: SessionReadParams,
    ) -> HubResult<SessionReadResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let limit = params.limit.unwrap_or(80).clamp(1, 500) as usize;
        let max_bytes = params
            .max_bytes
            .map(|b| b as usize)
            .unwrap_or(SESSION_READ_DEFAULT_MAX_BYTES)
            .clamp(SESSION_READ_MIN_MAX_BYTES, SESSION_READ_MAX_MAX_BYTES);
        let tail = params.tail.unwrap_or(false);
        let managed = self.sessions.contains(&params.sid).await;

        // Everything below that awaits an adapter only rewrites the item cache. The page, its turns
        // and the event high-water mark are read afterwards in one snapshot, so an event published
        // while an adapter read was in flight is either inside the page or newer than `seq`.

        // 从没被 Hub 接管过的会话（没有 turn 记录）里，除提示条目外的所有条目都来自 harness 自己的记录。
        // 这类会话按源记录整份同步进缓存：先到的「电脑端开始了新操作」等提示不会再挡住历史，
        // 「加载更早」也直接从缓存分页，不必每页重读一遍源文件。
        let mut before = params.before;
        // Hub 接管过的会话只补上 Hub 自己那些 turn 之外、在电脑上做的部分。
        let synced = !managed && {
            match self.sync_history(&params.sid, &row, false).await {
                Some(sync) => {
                    before = before.map(|b| sync.remap.map_before(b));
                    true
                }
                None => false,
            }
        };

        // For non-managed desktop/resumable/external sessions with 0 persisted items,
        // lazily fall back to adapter.read_history and persist them into SQLite (P1-03).
        let mut hydrated_more = false;
        if !synced && params.before.is_none() && !managed {
            let cache_empty = self
                .db
                .list_items(&params.sid, None, 1, false)?
                .0
                .is_empty();
            if cache_empty {
                if let Ok(adapter) = self.get_adapter(row.harness)
                    && let Ok(page) = adapter
                        .read_history(
                            &row.native_id,
                            PageReq {
                                before: None,
                                limit,
                            },
                        )
                        .await
                    && !page.items.is_empty()
                {
                    let start_seq = self.db.next_item_seq(&params.sid)?;
                    for (next_seq, mut item) in (start_seq..).zip(page.items) {
                        item.seq = next_seq;
                        self.blobs.adopt_tool_images(&self.db, &item);
                        let _ = self.db.upsert_item(&params.sid, &item);
                    }
                    hydrated_more = page.more;
                }
            } else {
                let _ = self
                    .refresh_stale_items(&params.sid, row.harness, &row.native_id)
                    .await;
            }
        }

        let snapshot = self
            .db
            .read_session_snapshot(&params.sid, before, limit, max_bytes, tail)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let seq = snapshot.seq;
        let turns = snapshot.turns;
        let mut items = snapshot.items;
        let more = snapshot.more || hydrated_more;
        let row = snapshot.row;

        // Overlay latest in-memory streaming text for any running items.
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let st = managed.state.lock().unwrap();
            for item in items
                .iter_mut()
                .filter(|it| it.status == ItemStatus::Running)
            {
                if let Some(live_text) = st.running_item_texts.get(&item.id) {
                    match &mut item.payload {
                        ItemPayload::Assistant { text } | ItemPayload::Reasoning { text } => {
                            *text = live_text.clone();
                        }
                        _ => {}
                    }
                }
            }
        }

        // Sessions started outside the Hub never stream usage or config events; read the latest context usage
        // and real model / reasoning effort / mode from the harness's own history so the composer & context ring
        // always reflect the computer's true selection.
        let mut session = row.summary.clone();
        if !self.sessions.contains(&params.sid).await
            && let Ok(adapter) = self.get_adapter(row.harness)
        {
            let mut summary_changed = false;
            if let Some(usage) = adapter.read_usage(&row.native_id).await
                && session.usage.as_ref() != Some(&usage)
            {
                session.usage = Some(usage);
                summary_changed = true;
            }
            if let Some(fresh_cfg) = adapter.read_config(&row.native_id).await {
                if let Some(ref m) = fresh_cfg.model
                    && !m.trim().is_empty()
                    && session.config.model.as_deref() != Some(m.as_str())
                {
                    session.config.model = Some(m.clone());
                    summary_changed = true;
                }
                if let Some(ref eff) = fresh_cfg.effort
                    && !eff.trim().is_empty()
                    && session.config.effort.as_deref() != Some(eff.as_str())
                {
                    session.config.effort = Some(eff.clone());
                    summary_changed = true;
                }
                if let Some(fast) = fresh_cfg.fast
                    && session.config.fast != Some(fast)
                {
                    session.config.fast = Some(fast);
                    summary_changed = true;
                }
                if !fresh_cfg.mode.trim().is_empty()
                    && (session.config.mode != fresh_cfg.mode
                        || session.config.norm != fresh_cfg.norm)
                {
                    session.config.mode = fresh_cfg.mode;
                    session.config.norm = fresh_cfg.norm;
                    summary_changed = true;
                }
            }
            if summary_changed {
                let _ = self
                    .db
                    .upsert_session(&row.native_id, &session, row.archived);
                let _ = self.publish_session_upserted(&session);
            }
        }

        // `seq` is the snapshot's high-water mark. Summary changes read from the adapter just above
        // were published as `session.upserted` events after it, so clients replay them in order.
        Ok(SessionReadResult {
            session,
            turns,
            items,
            more,
            seq,
        })
    }

    /// 外部会话的条目是早先按旧解析规则缓存的；解析规则升级后（例如补上命令目标），
    /// 打开会话时按源文件重新解析一次，只改写已缓存条目的内容，保留原有 seq。
    /// 每个会话按 `ITEM_PARSER_REV` 只做一次，返回是否改写了任何条目。
    async fn refresh_stale_items(
        &self,
        sid: &str,
        harness: hub_proto::HarnessId,
        native_id: &str,
    ) -> bool {
        let key = format!("item_parser_rev:{sid}");
        if self.db.get_meta(&key).ok().flatten().as_deref() == Some(ITEM_PARSER_REV) {
            return false;
        }
        let Ok(adapter) = self.get_adapter(harness) else {
            return false;
        };
        let Ok(page) = adapter
            .read_history(
                native_id,
                PageReq {
                    before: None,
                    limit: usize::MAX,
                },
            )
            .await
        else {
            return false;
        };
        let mut changed = 0usize;
        for mut item in page.items {
            let Ok(Some(existing)) = self.db.get_item(&item.id) else {
                continue;
            };
            item.seq = existing.seq;
            item.turn = existing.turn.clone();
            let same = serde_json::to_value(&existing).ok() == serde_json::to_value(&item).ok();
            if !same && self.db.upsert_item(sid, &item).is_ok() {
                changed += 1;
            }
        }
        let _ = self.db.set_meta(&key, ITEM_PARSER_REV);
        if changed > 0 {
            tracing::info!(sid, changed, "refreshed cached items from source");
        }
        changed > 0
    }

    pub(crate) async fn handle_session_create(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionCreateParams,
    ) -> HubResult<SidResult> {
        self.create_session_internal(ctx, params, None).await
    }

    pub(crate) async fn create_session_internal(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionCreateParams,
        reuse_worktree: Option<StoredWorktree>,
    ) -> HubResult<SidResult> {
        self.ensure_harness_writable(params.harness)?;
        let adapter = self.get_adapter(params.harness)?;
        let harness_info = self.get_harness_info(params.harness).await?;

        // Resolve project path strictly within allowed roots
        let project_row = self.resolve_or_register_project(
            params.project_id.as_deref(),
            params.root.as_deref(),
            params.path.as_deref(),
        )?;

        // Validate requested mode against device effective cap
        let effective_cap = self.effective_cap_for(ctx.device.cap);
        let default_mode_str = {
            let cfg = self.config.read().unwrap();
            crate::storage::encode_norm_mode(cfg.default_mode).to_string()
        };
        let requested_mode = params
            .config
            .as_ref()
            .and_then(|c| c.mode.clone())
            .unwrap_or(default_mode_str);
        let resolved_mode =
            validate_mode_against_cap(&harness_info, &requested_mode, effective_cap)?;

        // Enforce managed session limit & per-engine sub-cap (evicting oldest idle if possible)
        self.ensure_managed_capacity(params.harness).await?;

        let reused_worktree = reuse_worktree.is_some();
        // Reuse carried worktree (handoff) or create a new managed git worktree when requested
        let stored_worktree = if let Some(wt) = reuse_worktree {
            Some(wt)
        } else if let Some(ref wt_opt) = params.worktree
            && wt_opt.enabled
        {
            let wt_base = self.config.read().unwrap().worktree_dir.clone();
            let env = self.login_env.read().unwrap().clone();
            let wt = crate::worktree::create_session_worktree(
                std::path::Path::new(&project_row.path),
                &wt_base,
                params.harness,
                wt_opt.branch.as_deref(),
                wt_opt.base.as_deref(),
                &env,
            )
            .await?;
            Some(wt)
        } else {
            None
        };

        let created_worktree = stored_worktree.clone().filter(|_| !reused_worktree);

        let effective_cwd = stored_worktree
            .as_ref()
            .map(|w| PathBuf::from(&w.path))
            .unwrap_or_else(|| PathBuf::from(&project_row.path));

        let (tx, rx) = mpsc::unbounded_channel();
        let open_patch = ConfigPatch {
            model: params.config.as_ref().and_then(|c| c.model.clone()),
            effort: params.config.as_ref().and_then(|c| c.effort.clone()),
            mode: Some(resolved_mode.id.clone()),
            fast: params.config.as_ref().and_then(|c| c.fast),
        };
        let live = match adapter
            .open(
                OpenSpec {
                    cwd: effective_cwd.clone(),
                    native_id: None,
                    fork: false,
                    title: params.title.clone(),
                    config: open_patch,
                },
                tx,
            )
            .await
        {
            Ok(live) => live,
            Err(err) => {
                if let Some(wt) = &created_worktree {
                    self.discard_unused_worktree(Path::new(&project_row.path), wt)
                        .await;
                }
                return Err(self.engine_error(params.harness, err));
            }
        };

        let sid = Ulid::new().to_string();
        let native_id = live.native_id().to_string();
        let now = now_ms();
        let title = params
            .title
            .clone()
            .filter(|t| !t.trim().is_empty())
            .or_else(|| {
                params
                    .first
                    .as_ref()
                    .map(|f| f.text.trim().chars().take(40).collect::<String>())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_default();

        let config = SessionConfig {
            model: params
                .config
                .as_ref()
                .and_then(|c| c.model.clone())
                .or_else(|| {
                    harness_info
                        .models
                        .as_ref()
                        .and_then(|ms| ms.first().map(|m| m.id.clone()))
                }),
            effort: params.config.as_ref().and_then(|c| c.effort.clone()),
            mode: resolved_mode.id,
            norm: resolved_mode.norm,
            fast: params.config.as_ref().and_then(|c| c.fast),
        };

        let summary = SessionSummary {
            sid: sid.clone(),
            harness: params.harness,
            project: SessionProjectRef {
                id: project_row.id.clone(),
                name: project_row.name.clone(),
            },
            title,
            status: SessionStatus::Idle,
            status_since: now,
            control: SessionControl::Managed,
            origin: SessionOrigin::Hub,
            live: None,
            created_at: now,
            updated_at: now,
            turn_count: 0,
            worktree: stored_worktree.as_ref().map(|w| w.to_summary()),
            config,
            usage: None,
            pending: SessionPending::default(),
            queued: 0,
            change: None,
            spectatable: harness_info.caps.spectate,
            app: None,
        };

        self.db.upsert_session(&native_id, &summary, false)?;
        if let Some(ref wt) = stored_worktree {
            self.db.set_session_worktree_info(&sid, Some(wt))?;
        }

        let initial_next_seq = self.db.next_item_seq(&sid).unwrap_or(1);
        let managed = Arc::new(ManagedSession {
            sid: sid.clone(),
            harness: params.harness,
            native_id,
            cwd: effective_cwd,
            live: AsyncMutex::new(Some(live)),
            turn_done_notify: Notify::new(),
            state: std::sync::Mutex::new(ManagedSessionState {
                summary: summary.clone(),
                last_activity: Instant::now(),
                current_turn_id: None,
                dispatching: false,
                interrupt_gen: 0,
                pending_checkpoint_id: None,
                pending_approvals: HashMap::new(),
                pending_questions: HashMap::new(),
                running_item_texts: HashMap::new(),
                last_upserted_at: Some(Instant::now()),
                interrupted_preserves_queue: false,
                pending_via_overrides: VecDeque::new(),
                item_via_overrides: HashMap::new(),
                next_item_seq: initial_next_seq,
                item_seqs: HashMap::new(),
                accounted_tokens: 0,
                accounted_cost_usd: 0.0,
                last_bg: BgState::default(),
                last_device_name: Some(ctx.device.name.clone()),
                pre_plan_mode: if summary.config.norm != NormMode::Plan {
                    Some((summary.config.mode.clone(), summary.config.norm))
                } else {
                    None
                },
                last_plan_item_in_turn: None,
                had_native_plan_approval_in_turn: false,
                explained_turn: None,
                unexplained_failure: None,
                detached: false,
            }),
        });

        self.sessions
            .managed
            .lock()
            .await
            .insert(sid.clone(), Arc::clone(&managed));

        self.spawn_session_event_pump(Arc::clone(&managed), rx);
        self.publish_session_upserted(&summary)?;

        if let Some(first) = params.first {
            let sent = self
                .handle_turn_send(
                    ctx,
                    TurnSendParams {
                        sid: sid.clone(),
                        input: first,
                        when: SendWhen::Now,
                        config: None,
                        client_op: None,
                    },
                )
                .await;
            if let Err(err) = sent {
                self.discard_failed_session(&managed).await;
                if let Some(wt) = &created_worktree {
                    self.discard_unused_worktree(Path::new(&project_row.path), wt)
                        .await;
                }
                return Err(err);
            }
        }

        Ok(SidResult { sid })
    }

    pub(crate) async fn handle_session_take(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionTakeParams,
    ) -> HubResult<SidResult> {
        self.handle_session_take_inner(ctx, params, false).await
    }

    pub(crate) async fn handle_session_take_inner(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionTakeParams,
        allow_external: bool,
    ) -> HubResult<SidResult> {
        let _sid_guard = self.sessions.sid_lock(&params.sid).lock_owned().await;
        let (effective_cwd, _, src_wt) = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if !allow_external
            && row.summary.control == SessionControl::External
            && !params.fork.unwrap_or(false)
        {
            return Err(HubError::protocol(
                ErrorCode::SessionBusyElsewhere,
                "session is active externally; pass fork=true to fork",
            ));
        }
        if !params.fork.unwrap_or(false) {
            // Also when the desktop turn is over: spectating goes on while a client watches, and would show
            // everything the Hub does from now on a second time.
            self.spectate.stop(&params.sid).await;
        }

        // If already managed and not forking, enforce calling device's effective cap
        // against the session's current (or requested) mode, apply optional config, and return.
        if !params.fork.unwrap_or(false)
            && let Some(managed) = self.sessions.get(&params.sid).await
        {
            let harness_info = self.get_harness_info(managed.harness).await?;
            let effective_cap = self.effective_cap_for(ctx.device.cap);
            if params
                .config
                .as_ref()
                .and_then(|c| c.mode.as_ref())
                .is_none()
            {
                let current_mode = managed.state.lock().unwrap().summary.config.mode.clone();
                validate_mode_against_cap(&harness_info, &current_mode, effective_cap)?;
            }
            if let Some(cfg_patch) = params.config {
                self.handle_session_config(
                    ctx,
                    SessionConfigParams {
                        sid: params.sid.clone(),
                        model: cfg_patch.model,
                        effort: cfg_patch.effort,
                        mode: cfg_patch.mode,
                        fast: cfg_patch.fast,
                    },
                )
                .await?;
            }
            let final_mode = managed.state.lock().unwrap().summary.config.mode.clone();
            validate_mode_against_cap(&harness_info, &final_mode, effective_cap)?;
            return Ok(SidResult { sid: params.sid });
        }

        let adapter = self.get_adapter(row.harness)?;
        let harness_info = self.get_harness_info(row.harness).await?;
        let effective_cap = self.effective_cap_for(ctx.device.cap);

        let target_mode_id = params
            .config
            .as_ref()
            .and_then(|c| c.mode.clone())
            .unwrap_or_else(|| row.summary.config.mode.clone());
        let resolved_mode =
            validate_mode_against_cap(&harness_info, &target_mode_id, effective_cap)?;

        self.ensure_managed_capacity(row.harness).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let is_fork = params.fork.unwrap_or(false);
        if !is_fork {
            // Work done on the computer goes into the conversation before the Hub adds its own after it.
            let _ = tokio::time::timeout(
                TAKE_HISTORY_WAIT,
                self.sync_history(&params.sid, &row, false),
            )
            .await;
        }
        let live = adapter
            .open(
                OpenSpec {
                    cwd: effective_cwd.clone(),
                    native_id: Some(row.native_id.clone()),
                    fork: is_fork,
                    title: Some(row.summary.title.clone()),
                    config: ConfigPatch {
                        model: params
                            .config
                            .as_ref()
                            .and_then(|c| c.model.clone())
                            .or_else(|| row.summary.config.model.clone()),
                        effort: params
                            .config
                            .as_ref()
                            .and_then(|c| c.effort.clone())
                            .or_else(|| row.summary.config.effort.clone()),
                        mode: Some(resolved_mode.id.clone()),
                        fast: params
                            .config
                            .as_ref()
                            .and_then(|c| c.fast)
                            .or(row.summary.config.fast),
                    },
                },
                tx,
            )
            .await
            .map_err(|err| self.engine_error(row.harness, err))?;

        let sid = if is_fork {
            Ulid::new().to_string()
        } else {
            row.sid.clone()
        };
        let native_id = live.native_id().to_string();
        let now = now_ms();
        let mut summary = row.summary.clone();
        summary.sid = sid.clone();
        summary.control = SessionControl::Managed;
        summary.updated_at = now;
        // Whatever ran on the computer is not this engine's turn: it starts out idle.
        summary.status = SessionStatus::Idle;
        summary.status_since = now;
        summary.pending = SessionPending::default();
        summary.live = None;
        if is_fork {
            summary.queued = 0;
            summary.created_at = now;
            summary.origin = SessionOrigin::Hub;
        }
        summary.config.mode = resolved_mode.id;
        summary.config.norm = resolved_mode.norm;
        if let Some(ref c) = params.config {
            if let Some(ref m) = c.model {
                summary.config.model = Some(m.clone());
            }
            if let Some(ref e) = c.effort {
                summary.config.effort = Some(e.clone());
            }
            if let Some(f) = c.fast {
                summary.config.fast = Some(f);
            }
        }

        self.db.upsert_session(&native_id, &summary, false)?;
        if is_fork && src_wt.is_some() {
            self.db.set_session_worktree_info(&sid, src_wt.as_ref())?;
        }

        let initial_next_seq = self.db.next_item_seq(&sid).unwrap_or(1);
        let prev_tokens = summary.usage.as_ref().and_then(|u| u.tokens).unwrap_or(0);
        let prev_cost = summary
            .usage
            .as_ref()
            .and_then(|u| u.cost_usd)
            .unwrap_or(0.0);
        let managed = Arc::new(ManagedSession {
            sid: sid.clone(),
            harness: row.harness,
            native_id,
            cwd: effective_cwd,
            live: AsyncMutex::new(Some(live)),
            turn_done_notify: Notify::new(),
            state: std::sync::Mutex::new(ManagedSessionState {
                summary: summary.clone(),
                last_activity: Instant::now(),
                current_turn_id: None,
                dispatching: false,
                interrupt_gen: 0,
                pending_checkpoint_id: None,
                pending_approvals: HashMap::new(),
                pending_questions: HashMap::new(),
                running_item_texts: HashMap::new(),
                last_upserted_at: Some(Instant::now()),
                interrupted_preserves_queue: false,
                pending_via_overrides: VecDeque::new(),
                item_via_overrides: HashMap::new(),
                next_item_seq: initial_next_seq,
                item_seqs: HashMap::new(),
                accounted_tokens: prev_tokens,
                accounted_cost_usd: prev_cost,
                last_bg: BgState::default(),
                last_device_name: Some(ctx.device.name.clone()),
                pre_plan_mode: if summary.config.norm != NormMode::Plan {
                    Some((summary.config.mode.clone(), summary.config.norm))
                } else {
                    None
                },
                last_plan_item_in_turn: None,
                had_native_plan_approval_in_turn: false,
                explained_turn: None,
                unexplained_failure: None,
                detached: false,
            }),
        });

        self.sessions
            .managed
            .lock()
            .await
            .insert(sid.clone(), Arc::clone(&managed));
        self.spawn_session_event_pump(Arc::clone(&managed), rx);
        self.publish_session_upserted(&summary)?;

        Ok(SidResult { sid })
    }

    pub(crate) async fn handle_session_release(&self, params: SidParams) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed = {
            let mut guard = self.sessions.managed.lock().await;
            let Some(sess) = guard.get(&params.sid) else {
                return Err(HubError::protocol(
                    ErrorCode::SessionNotManaged,
                    "session is not managed",
                ));
            };
            {
                let st = sess.state.lock().unwrap();
                if (st.summary.status != SessionStatus::Idle
                    && st.summary.status != SessionStatus::Error)
                    || st.dispatching
                {
                    return Err(HubError::protocol(
                        ErrorCode::SessionBusy,
                        "cannot release session while a turn is running",
                    ));
                }
            }
            guard.remove(&params.sid).unwrap()
        };

        managed.close_live(false).await;

        let mut summary = {
            let mut st = managed.state.lock().unwrap();
            st.detached = true;
            st.summary.control = SessionControl::Resumable;
            st.summary.live = None;
            st.summary.updated_at = now_ms();
            st.summary.clone()
        };
        summary.control = SessionControl::Resumable;
        self.db
            .upsert_session(&managed.native_id, &summary, false)?;
        self.publish_session_upserted(&summary)?;
        Ok(json!({}))
    }

    /// `session.openInApp`: shows a conversation in its desktop app, on this computer's screen.
    pub(crate) async fn handle_session_open_in_app(&self, params: SidParams) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let link = hub_adapters::desktop_apps::is_installed(row.harness)
            .then(|| hub_adapters::desktop_apps::conversation_link(row.harness, &row.native_id))
            .flatten()
            .ok_or_else(|| {
                HubError::protocol(
                    ErrorCode::CapabilityUnavailable,
                    "this engine has no desktop app here",
                )
            })?;
        let mut cmd = if cfg!(target_os = "macos") {
            tokio::process::Command::new("/usr/bin/open")
        } else if cfg!(windows) {
            let mut c = tokio::process::Command::new("rundll32");
            c.arg("url.dll,FileProtocolHandler");
            c
        } else {
            tokio::process::Command::new("xdg-open")
        };
        let opened = tokio::time::timeout(Duration::from_secs(10), cmd.arg(link).status()).await;
        if !matches!(opened, Ok(Ok(s)) if s.success()) {
            return Err(HubError::protocol(
                ErrorCode::CapabilityUnavailable,
                "the desktop app could not be opened",
            ));
        }
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_rename(
        &self,
        params: SessionRenameParams,
    ) -> HubResult<Value> {
        let title = params.title.trim();
        if title.is_empty() || title.chars().count() > 120 {
            return Err(HubError::protocol_with_data(
                ErrorCode::BadRequest,
                "session title must be 1..=120 chars",
                json!({ "field": "title" }),
            ));
        }

        let _ = self.resolve_session_paths(&params.sid)?;
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut live_guard = managed.live.lock().await;
            if let Some(live) = live_guard.as_mut() {
                let _ = live.rename(title).await;
            }
            let mut st = managed.state.lock().unwrap();
            st.summary.title = title.to_string();
            st.summary.updated_at = now_ms();
            row.summary = st.summary.clone();
        } else {
            row.summary.title = title.to_string();
            row.summary.updated_at = now_ms();
        }

        self.db
            .upsert_session(&row.native_id, &row.summary, row.archived)?;
        self.publish_session_upserted(&row.summary)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_archive(
        &self,
        params: SidParams,
        archived: bool,
    ) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if archived {
            let removed = self.sessions.managed.lock().await.remove(&params.sid);
            if let Some(managed) = removed {
                managed.close_live(true).await;
                managed.state.lock().unwrap().detached = true;
                self.settle_detached(&managed);
                // The turn that was stopped may have changed the row.
                if let Some(fresh) = self.db.get_session(&params.sid)? {
                    row = fresh;
                }
            }
        }
        if let Ok(adapter) = self.get_adapter(row.harness) {
            let _ = adapter.set_archived(&row.native_id, archived).await;
        }

        row.archived = archived;
        row.summary.control = if archived {
            SessionControl::Archived
        } else {
            SessionControl::Resumable
        };
        // Nothing runs in a session that goes into or comes out of the archive.
        if !matches!(
            row.summary.status,
            SessionStatus::Idle | SessionStatus::Error
        ) {
            row.summary.status = SessionStatus::Idle;
            row.summary.status_since = now_ms();
        }
        row.summary.pending = SessionPending::default();
        row.summary.live = None;
        row.summary.updated_at = now_ms();
        self.db
            .upsert_session(&row.native_id, &row.summary, archived)?;
        self.publish_session_upserted(&row.summary)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_fork(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionForkParams,
    ) -> HubResult<SidResult> {
        let (_, _, src_wt) = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        let managed = self.sessions.get(&params.sid).await;
        if let Some(sess) = managed {
            let meta = {
                let mut live_guard = sess.live.lock().await;
                let live = live_guard.as_mut().ok_or_else(|| {
                    HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
                })?;
                live.fork(params.at_item.map(|item_id| ItemRef { item_id }))
                    .await
                    .map_err(map_adapter_error)?
            };
            let new_sid = Ulid::new().to_string();
            let now = now_ms();
            let mut summary = row.summary.clone();
            summary.sid = new_sid.clone();
            summary.title = meta
                .title
                .unwrap_or_else(|| format!("{} (fork)", row.summary.title));
            summary.control = SessionControl::Resumable;
            summary.status = SessionStatus::Idle;
            summary.status_since = now;
            summary.created_at = now;
            summary.updated_at = now;
            summary.pending = SessionPending::default();
            summary.live = None;
            summary.origin = SessionOrigin::Hub;
            summary.queued = 0;
            self.db.upsert_session(&meta.native_id, &summary, false)?;
            self.db
                .set_session_worktree_info(&new_sid, src_wt.as_ref())?;
            self.publish_session_upserted(&summary)?;
            Ok(SidResult { sid: new_sid })
        } else {
            self.handle_session_take(
                ctx,
                SessionTakeParams {
                    sid: params.sid,
                    fork: Some(true),
                    config: None,
                },
            )
            .await
        }
    }

    pub(crate) async fn handle_session_compact(&self, params: SidParams) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed = self
            .sessions
            .managed
            .lock()
            .await
            .get(&params.sid)
            .cloned()
            .ok_or_else(|| {
                HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
            })?;
        self.ensure_harness_writable(managed.harness)?;
        let mut live_guard = managed.live.lock().await;
        let live = live_guard.as_mut().ok_or_else(|| {
            HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
        })?;
        live.compact().await.map_err(map_adapter_error)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_config(
        &self,
        ctx: &RequestContext,
        params: SessionConfigParams,
    ) -> HubResult<SessionConfigResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;
        let harness_info = self.get_harness_info(row.harness).await?;
        let effective_cap = self.effective_cap_for(ctx.device.cap);

        let mut next_config = row.summary.config.clone();
        let mut resolved_mode_id: Option<String> = None;
        if let Some(ref mode_id) = params.mode {
            let resolved = validate_mode_against_cap(&harness_info, mode_id, effective_cap)?;
            resolved_mode_id = Some(resolved.id.clone());
            next_config.mode = resolved.id;
            next_config.norm = resolved.norm;
        }
        if let Some(ref model) = params.model {
            next_config.model = Some(model.clone());
        }
        if let Some(ref effort) = params.effort {
            next_config.effort = Some(effort.clone());
        }
        if let Some(fast) = params.fast {
            next_config.fast = Some(fast);
        }

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let applied = {
                let mut live_guard = managed.live.lock().await;
                let live = live_guard.as_mut().ok_or_else(|| {
                    HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
                })?;
                live.set_config(ConfigPatch {
                    model: params.model,
                    effort: params.effort,
                    mode: resolved_mode_id,
                    fast: params.fast,
                })
                .await
                .map_err(map_adapter_error)?
            };
            next_config = applied.config;
            let mut st = managed.state.lock().unwrap();
            if st.summary.config.norm != NormMode::Plan && next_config.norm == NormMode::Plan {
                st.pre_plan_mode = Some((st.summary.config.mode.clone(), st.summary.config.norm));
            } else if next_config.norm != NormMode::Plan {
                st.pre_plan_mode = Some((next_config.mode.clone(), next_config.norm));
            }
            st.summary.config = next_config.clone();
            st.summary.updated_at = now_ms();
            row.summary = st.summary.clone();
        } else {
            row.summary.config = next_config.clone();
            row.summary.updated_at = now_ms();
        }

        self.db
            .upsert_session(&row.native_id, &row.summary, row.archived)?;
        self.publish_session_upserted(&row.summary)?;
        Ok(SessionConfigResult {
            config: next_config,
        })
    }

    pub(crate) async fn handle_session_handoff(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionHandoffParams,
    ) -> HubResult<SidResult> {
        let src = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "source session not found"))?;
        if src.summary.status != SessionStatus::Idle && src.summary.status != SessionStatus::Error {
            return Err(HubError::protocol(
                ErrorCode::SessionBusy,
                "source session must be idle before handoff",
            ));
        }

        let (src_cwd, _, src_wt) = self.resolve_session_paths(&params.sid)?;
        let items = self.db.list_all_items(&params.sid)?;
        let mut parts = Vec::new();

        if params.carry.summary {
            // Try read-only source adapter oneshot() summary first (03-hub.md §13),
            // falling back to local structured summary on error or empty response.
            let oneshot_summary = if !items.is_empty()
                && let Ok(adapter) = self.get_adapter(src.harness)
            {
                let prompt = build_handoff_summary_prompt(&items);
                adapter
                    .oneshot(hub_adapters::OneShotReq {
                        cwd: src_cwd.clone(),
                        prompt,
                        timeout_secs: 60,
                    })
                    .await
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            } else {
                None
            };

            if let Some(summary_text) = oneshot_summary {
                parts.push(format!(
                    "Handoff summary from '{}' ({:?}):\n{}",
                    src.summary.title, src.harness, summary_text
                ));
            } else {
                let mut recent_exchanges: Vec<String> = items
                    .iter()
                    .rev()
                    .filter_map(|it| match &it.payload {
                        ItemPayload::User { text, .. } => {
                            Some(format!("User: {}", truncate_chars(text.trim(), 240)))
                        }
                        ItemPayload::Assistant { text } => {
                            Some(format!("Assistant: {}", truncate_chars(text.trim(), 400)))
                        }
                        _ => None,
                    })
                    .take(6)
                    .collect();
                recent_exchanges.reverse();
                if !recent_exchanges.is_empty() {
                    parts.push(format!(
                        "Handoff summary from '{}' ({:?}):\n{}",
                        src.summary.title,
                        src.harness,
                        recent_exchanges.join("\n---\n")
                    ));
                }
                if let Some(plan_md) = items.iter().rev().find_map(|it| match &it.payload {
                    ItemPayload::Plan { markdown, .. } => Some(markdown.clone()),
                    _ => None,
                }) {
                    parts.push(format!("Active plan:\n{}", truncate_chars(&plan_md, 600)));
                }
            }
            let env = self.login_env.read().unwrap().clone();
            if let Ok(git) = crate::git::collect_git_state(&src_cwd, &env, src_wt.as_ref()).await {
                let mut git_block = format!("Git branch: {}", git.branch);
                if !git.files.is_empty() {
                    git_block.push_str("\nChanged files:");
                    for f in git.files.iter().take(20) {
                        git_block.push_str(&format!(
                            "\n- [{}] {} (+{}/-{})",
                            f.op, f.path, f.added, f.removed
                        ));
                    }
                }
                parts.push(git_block);
            }
        }
        if params.carry.todos
            && let Some(todos) = items.iter().rev().find_map(|it| match &it.payload {
                ItemPayload::Todo { items } => Some(items),
                _ => None,
            })
        {
            let open: Vec<String> = todos
                .iter()
                .filter(|t| t.state != hub_proto::TodoItemState::Done)
                .map(|t| format!("- {}", t.text))
                .collect();
            if !open.is_empty() {
                parts.push(format!("Open todos:\n{}", open.join("\n")));
            }
        }

        let first_text = if parts.is_empty() {
            format!("Handoff from session {}", src.summary.title)
        } else {
            parts.join("\n\n")
        };

        // Create target session directly inside the reused worktree cwd when `carry.worktree` is true (P1-07)
        let reuse_wt = if params.carry.worktree {
            src_wt.clone()
        } else {
            None
        };
        let target_title = if src.summary.title.trim().is_empty() {
            None
        } else {
            Some(src.summary.title.clone())
        };
        let created = self
            .create_session_internal(
                ctx,
                SessionCreateParams {
                    harness: params.to,
                    project_id: Some(src.project_id),
                    root: None,
                    path: None,
                    title: target_title,
                    worktree: None,
                    config: params.config,
                    first: None,
                },
                reuse_wt,
            )
            .await?;

        self.emit_notice_item(
            &created.sid,
            "",
            NoticeLevel::Info,
            NoticeCode::HandoffFrom,
            Some(json!({ "sid": params.sid, "harness": src.harness })),
        )?;

        if let Some(managed) = self.sessions.get(&created.sid).await {
            let user_input = UserInput {
                text: first_text,
                attachment_paths: Vec::new(),
                refs: Vec::new(),
            };
            let sent = self
                .dispatch_turn_to_managed(
                    &managed,
                    user_input,
                    SendMode::New,
                    UserVia::Handoff,
                    Some(ctx.device.name.clone()),
                )
                .await;
            if let Err(err) = sent {
                self.discard_failed_session(&managed).await;
                return Err(err);
            }
        }
        self.emit_notice_item(
            &params.sid,
            "",
            NoticeLevel::Info,
            NoticeCode::HandoffTo,
            Some(json!({ "sid": created.sid, "harness": params.to })),
        )?;

        Ok(created)
    }

    pub(crate) async fn handle_session_agents(
        &self,
        params: SidParams,
    ) -> HubResult<SessionAgentsResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let mut agents: Vec<Item> = self
            .db
            .list_all_items(&params.sid)?
            .into_iter()
            .filter(|i| matches!(i.payload, ItemPayload::Subagent { .. }))
            .collect();
        // Cached items only hold the pages a client has opened (and Codex rollouts never carry
        // subagent items): also ask the harness's own records, which list every subagent.
        let managed = self.sessions.contains(&params.sid).await;
        if let Ok(adapter) = self.get_adapter(row.harness)
            && let Ok(Ok(native)) = tokio::time::timeout(
                Duration::from_secs(10),
                adapter.list_subagents(&row.native_id),
            )
            .await
        {
            merge_subagent_items(&mut agents, native, !managed);
        }
        Ok(SessionAgentsResult { agents })
    }

    pub(crate) async fn handle_session_agent_items(
        &self,
        params: SessionAgentItemsParams,
    ) -> HubResult<SessionAgentItemsResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let limit = params.limit.unwrap_or(80).clamp(1, 500) as usize;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut live_guard = managed.live.lock().await;
            if let Some(live) = live_guard.as_mut()
                && let Ok(page) = live
                    .agent_items(
                        &params.agent_id,
                        PageReq {
                            before: params.before,
                            limit,
                        },
                    )
                    .await
                && !page.items.is_empty()
            {
                return Ok(SessionAgentItemsResult {
                    items: page.items,
                    more: page.more,
                });
            }
        }

        let all = self.db.list_all_items(&params.sid)?;
        let matching: Vec<Item> = all
            .into_iter()
            .filter(|i| i.agent.as_deref() == Some(params.agent_id.as_str()))
            .filter(|i| params.before.is_none_or(|b| i.seq < b))
            .collect();
        if matching.is_empty()
            && let Some(row) = self.db.get_session(&params.sid)?
            && let Ok(adapter) = self.get_adapter(row.harness)
            && let Ok(Ok(page)) = tokio::time::timeout(
                Duration::from_secs(15),
                adapter.read_subagent_items(
                    &row.native_id,
                    &params.agent_id,
                    PageReq {
                        before: params.before,
                        limit,
                    },
                ),
            )
            .await
            && !page.items.is_empty()
        {
            return Ok(SessionAgentItemsResult {
                items: page.items,
                more: page.more,
            });
        }
        let more = matching.len() > limit;
        let start = matching.len().saturating_sub(limit);
        Ok(SessionAgentItemsResult {
            items: matching[start..].to_vec(),
            more,
        })
    }

    pub(crate) async fn handle_session_artifacts(
        &self,
        params: SidParams,
    ) -> HubResult<SessionArtifactsResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let items = self.db.list_all_items(&params.sid)?;
        let artifacts = items
            .into_iter()
            .filter(|i| {
                matches!(
                    i.payload,
                    ItemPayload::Plan { .. }
                        | ItemPayload::Todo { .. }
                        | ItemPayload::Artifact { .. }
                )
            })
            .collect();
        Ok(SessionArtifactsResult { artifacts })
    }

    /// `SessionBgResult`, with `bg.queueMeta` for the Hub-queued entries (see `bg_json_with_queue_meta`).
    pub(crate) async fn handle_session_bg(&self, params: SidParams) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let mut bg = BgState::default();
        if let Some(managed) = self.sessions.get(&params.sid).await {
            bg = managed.state.lock().unwrap().last_bg.clone();
            bg.queue.clear();
            let mut live_guard = managed.live.lock().await;
            if let Some(live) = live_guard.as_mut() {
                if let Ok(snap) = live.background().await {
                    bg = snap.bg;
                }
                if let Ok(native_q) = live.native_queue().await {
                    let mut seen: HashSet<String> = bg.queue.iter().map(|q| q.id.clone()).collect();
                    for q in native_q {
                        if seen.insert(q.id.clone()) {
                            bg.queue.push(BgQueueItem {
                                id: q.id,
                                text: q.text,
                                ts: q.ts,
                            });
                        }
                    }
                }
            }
        }
        let meta = merge_hub_queue_into_bg(&mut bg, self.db.list_queue(&params.sid)?);
        Ok(json!({ "bg": bg_json_with_queue_meta(&bg, &meta)? }))
    }

    pub(crate) async fn handle_session_bg_stop(
        &self,
        params: SessionBgStopParams,
    ) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed = self
            .sessions
            .managed
            .lock()
            .await
            .get(&params.sid)
            .cloned()
            .ok_or_else(|| {
                HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
            })?;
        self.ensure_harness_writable(managed.harness)?;
        let mut live_guard = managed.live.lock().await;
        let live = live_guard.as_mut().ok_or_else(|| {
            HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
        })?;
        live.stop_background(&params.id)
            .await
            .map_err(map_adapter_error)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_env(
        &self,
        params: SidParams,
    ) -> HubResult<SessionEnvResult> {
        let (cwd, _, _) = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let adapter = self.get_adapter(row.harness)?;
        let snap = adapter.environment(&cwd).await.map_err(map_adapter_error)?;
        Ok(SessionEnvResult { env: snap.env })
    }

    pub(crate) async fn handle_turn_send(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: TurnSendParams,
    ) -> HubResult<TurnSendResult> {
        validate_send_input(&params.input)?;
        let _ = self.resolve_session_paths(&params.sid)?;

        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        let mut took_external_now = false;
        if row.summary.control == SessionControl::External {
            // Enforce calling device's effective permission cap even while computer is running externally.
            let harness_info = self.get_harness_info(row.harness).await?;
            let effective_cap = self.effective_cap_for(ctx.device.cap);
            let target_mode = params
                .config
                .as_ref()
                .and_then(|c| c.mode.as_deref())
                .unwrap_or(row.summary.config.mode.as_str());
            validate_mode_against_cap(&harness_info, target_mode, effective_cap)?;

            if params.when == SendWhen::Queue {
                let qid = format!("q_{}", Ulid::new());
                self.db.enqueue_message(
                    &qid,
                    &params.sid,
                    &ctx.device.id,
                    &params.input,
                    now_ms(),
                    params.client_op.as_deref(),
                )?;
                self.db.set_desktop_drain_pending(&params.sid)?;
                self.publish_unmanaged_queue_state(
                    &params.sid,
                    &row.native_id,
                    row.summary.clone(),
                )?;
                return Ok(TurnSendResult {
                    turn: None,
                    queued: Some(qid),
                });
            }

            // Now / Steer while computer is active: try seamless takeover; if the desktop CLI holds an
            // exclusive lock, gracefully enqueue in the Hub DB so the follow-up fires automatically.
            match self
                .handle_session_take_inner(
                    ctx,
                    SessionTakeParams {
                        sid: params.sid.clone(),
                        fork: Some(false),
                        config: params.config.clone(),
                    },
                    true,
                )
                .await
            {
                Ok(_) => {
                    took_external_now = true;
                }
                Err(HubError::Protocol {
                    code: ErrorCode::SessionBusyElsewhere,
                    ..
                }) => {
                    let qid = format!("q_{}", Ulid::new());
                    self.db.enqueue_message(
                        &qid,
                        &params.sid,
                        &ctx.device.id,
                        &params.input,
                        now_ms(),
                        params.client_op.as_deref(),
                    )?;
                    self.db.set_desktop_drain_pending(&params.sid)?;
                    self.publish_unmanaged_queue_state(
                        &params.sid,
                        &row.native_id,
                        row.summary.clone(),
                    )?;
                    return Ok(TurnSendResult {
                        turn: None,
                        queued: Some(qid),
                    });
                }
                Err(err) => return Err(err),
            }
        }

        // Auto-take resumable sessions; for already-managed sessions, ALWAYS re-check
        // the calling device's effective permission cap against current (or patched) mode.
        let existing_managed = self.sessions.get(&params.sid).await;
        let managed = match existing_managed {
            Some(m) => {
                let harness_info = self.get_harness_info(m.harness).await?;
                let effective_cap = self.effective_cap_for(ctx.device.cap);
                if params
                    .config
                    .as_ref()
                    .and_then(|c| c.mode.as_ref())
                    .is_none()
                {
                    let current_mode = m.state.lock().unwrap().summary.config.mode.clone();
                    validate_mode_against_cap(&harness_info, &current_mode, effective_cap)?;
                }
                if let Some(cfg_patch) = params.config.clone() {
                    self.handle_session_config(
                        ctx,
                        SessionConfigParams {
                            sid: params.sid.clone(),
                            model: cfg_patch.model,
                            effort: cfg_patch.effort,
                            mode: cfg_patch.mode,
                            fast: cfg_patch.fast,
                        },
                    )
                    .await?;
                }
                let final_mode = m.state.lock().unwrap().summary.config.mode.clone();
                validate_mode_against_cap(&harness_info, &final_mode, effective_cap)?;
                m
            }
            None => {
                self.handle_session_take(
                    ctx,
                    SessionTakeParams {
                        sid: params.sid.clone(),
                        fork: Some(false),
                        config: params.config.clone(),
                    },
                )
                .await?;
                self.sessions
                    .get(&params.sid)
                    .await
                    .ok_or_else(|| HubError::Internal("session missing after auto-take".into()))?
            }
        };

        let harness_info = self.get_harness_info(managed.harness).await?;
        let (current_status, is_dispatching, interrupted_preserves) = {
            let st = managed.state.lock().unwrap();
            (
                st.summary.status,
                st.dispatching,
                st.interrupted_preserves_queue,
            )
        };

        match params.when {
            SendWhen::Now => {
                if (current_status != SessionStatus::Idle && current_status != SessionStatus::Error)
                    || is_dispatching
                {
                    return Err(HubError::protocol(
                        ErrorCode::SessionBusy,
                        "session already has an active turn",
                    ));
                }
                let via = if params
                    .input
                    .comments
                    .as_ref()
                    .is_some_and(|c| !c.is_empty())
                {
                    UserVia::Comments
                } else {
                    UserVia::Device
                };
                let user_input = self.build_adapter_user_input(&managed.cwd, &params.input)?;
                let turn_id = self
                    .dispatch_turn_to_managed(
                        &managed,
                        user_input,
                        SendMode::New,
                        via,
                        Some(ctx.device.name.clone()),
                    )
                    .await?;
                Ok(TurnSendResult {
                    turn: Some(turn_id),
                    queued: None,
                })
            }
            SendWhen::Steer => {
                if !harness_info.caps.steer && !took_external_now {
                    return Err(HubError::protocol_with_data(
                        ErrorCode::CapabilityUnavailable,
                        "harness does not support steering",
                        json!({ "cap": "steer" }),
                    ));
                }
                if (current_status == SessionStatus::Idle || current_status == SessionStatus::Error)
                    && !is_dispatching
                {
                    if took_external_now {
                        let user_input =
                            self.build_adapter_user_input(&managed.cwd, &params.input)?;
                        let turn_id = self
                            .dispatch_turn_to_managed(
                                &managed,
                                user_input,
                                SendMode::New,
                                UserVia::Steer,
                                Some(ctx.device.name.clone()),
                            )
                            .await?;
                        return Ok(TurnSendResult {
                            turn: Some(turn_id),
                            queued: None,
                        });
                    }
                    return Err(HubError::protocol(
                        ErrorCode::BadRequest,
                        "steer requires an active running turn",
                    ));
                }
                let user_input = self.build_adapter_user_input(&managed.cwd, &params.input)?;
                let turn_id = self
                    .dispatch_turn_to_managed(
                        &managed,
                        user_input,
                        SendMode::Steer,
                        UserVia::Steer,
                        Some(ctx.device.name.clone()),
                    )
                    .await?;
                Ok(TurnSendResult {
                    turn: Some(turn_id),
                    queued: None,
                })
            }
            SendWhen::Queue => {
                let queue_mode = self.config.read().unwrap().queue_mode;
                let supports_native =
                    !matches!(harness_info.caps.native_queue, NativeQueueCap::Bool(false));
                if queue_mode == QueueMode::Native && supports_native {
                    let user_input = self.build_adapter_user_input(&managed.cwd, &params.input)?;
                    let is_idle = (current_status == SessionStatus::Idle
                        || current_status == SessionStatus::Error)
                        && !is_dispatching
                        && !interrupted_preserves;
                    if is_idle {
                        let turn_id = self
                            .dispatch_turn_to_managed(
                                &managed,
                                user_input,
                                SendMode::New,
                                UserVia::Device,
                                Some(ctx.device.name.clone()),
                            )
                            .await?;
                        return Ok(TurnSendResult {
                            turn: Some(turn_id),
                            queued: None,
                        });
                    }
                    let mut live_guard = managed.live.lock().await;
                    let live = live_guard.as_mut().ok_or_else(|| {
                        HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
                    })?;
                    let turn_ref = live
                        .send(user_input.sent, SendMode::NativeQueue)
                        .await
                        .map_err(|err| self.engine_error(managed.harness, err))?;
                    drop(live_guard);
                    self.refresh_bg_and_queue_count(&managed).await?;
                    return Ok(TurnSendResult {
                        turn: None,
                        queued: Some(turn_ref.turn_id),
                    });
                }

                // Hub-managed queue
                let qid = format!("q_{}", Ulid::new());
                self.db.enqueue_message(
                    &qid,
                    &params.sid,
                    &ctx.device.id,
                    &params.input,
                    now_ms(),
                    params.client_op.as_deref(),
                )?;
                // A new message is a sign to go on after a failed turn.
                let _ = self.db.resume_held_queue(&params.sid);
                self.refresh_bg_and_queue_count(&managed).await?;

                // If session is currently idle and was NOT paused by a prior interrupt, drain asynchronously.
                let should_drain_now = {
                    let st = managed.state.lock().unwrap();
                    (st.summary.status == SessionStatus::Idle
                        || st.summary.status == SessionStatus::Error)
                        && !st.dispatching
                        && !st.interrupted_preserves_queue
                };
                if should_drain_now {
                    let rt_drain = Arc::clone(self);
                    let m_drain = Arc::clone(&managed);
                    tokio::spawn(async move {
                        rt_drain.try_drain_next_queued(&m_drain).await;
                    });
                }

                Ok(TurnSendResult {
                    turn: None,
                    queued: Some(qid),
                })
            }
        }
    }

    /// Stops the running turn (A03). The answer only says whether a stop was delivered
    /// (`requested`) or there was nothing to stop (`ended`); the real outcome is the engine's
    /// terminal status. With `params.turn` set, a turn that already ended — or a newer turn that
    /// started meanwhile, e.g. when a request is retried after a reconnect — is never stopped.
    /// Engines that cannot interrupt, and desktop sessions without an exact process, get
    /// `CAPABILITY_UNAVAILABLE` (`data.hint = "origin"`): the user has to stop it where it runs.
    pub(crate) async fn handle_turn_interrupt(
        self: &Arc<Self>,
        params: hub_proto::TurnInterruptParams,
    ) -> HubResult<hub_proto::TurnInterruptResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed_opt = self.sessions.managed.lock().await.get(&params.sid).cloned();
        let Some(managed) = managed_opt else {
            let row = self
                .db
                .get_session(&params.sid)?
                .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
            if row.summary.control == SessionControl::External
                || row.summary.status == SessionStatus::Running
            {
                self.ensure_harness_writable(row.harness)?;
                self.interrupt_external_session(&params.sid).await?;
                return Ok(hub_proto::TurnInterruptResult {
                    state: hub_proto::InterruptState::Requested,
                    turn: params.turn.clone(),
                });
            }
            return Ok(hub_proto::TurnInterruptResult {
                state: hub_proto::InterruptState::Ended,
                turn: params.turn.clone(),
            });
        };
        self.ensure_harness_writable(managed.harness)?;
        let harness_info = self.get_harness_info(managed.harness).await?;
        if !harness_info.caps.interrupt {
            return Err(HubError::protocol_with_data(
                ErrorCode::CapabilityUnavailable,
                "harness cannot interrupt a running turn",
                json!({ "cap": "interrupt", "hint": "origin" }),
            ));
        }

        // Nothing to stop, or the turn the user saw is not the one running now.
        {
            let st = managed.state.lock().unwrap();
            let active = st.current_turn_id.is_some()
                || st.dispatching
                || matches!(
                    st.summary.status,
                    SessionStatus::Running
                        | SessionStatus::AwaitingApproval
                        | SessionStatus::AwaitingInput
                );
            let stale_target = match (&params.turn, &st.current_turn_id) {
                (Some(expected), Some(current)) => expected != current,
                (Some(_), None) => true,
                (None, _) => false,
            };
            if !active || stale_target {
                return Ok(hub_proto::TurnInterruptResult {
                    state: hub_proto::InterruptState::Ended,
                    turn: params.turn.clone(),
                });
            }
        }

        // Mark so queued messages are preserved rather than auto-drained when this turn interrupts.
        let (interrupt_gen, active_turn_id, not_sent_yet) = {
            let mut st = managed.state.lock().unwrap();
            st.interrupted_preserves_queue = true;
            st.interrupt_gen = st.interrupt_gen.wrapping_add(1);
            st.last_activity = Instant::now();
            (
                st.interrupt_gen,
                st.current_turn_id.clone(),
                st.dispatching && st.current_turn_id.is_none(),
            )
        };
        let sent = {
            let mut live_guard = managed.live.lock().await;
            match live_guard.as_mut() {
                Some(live) => live.interrupt().await.map_err(map_adapter_error),
                None => Err(HubError::protocol(
                    ErrorCode::SessionNotManaged,
                    "session is not managed",
                )),
            }
        };
        // A message still being prepared is dropped by `dispatch_turn_to_managed`; an engine that has nothing
        // to stop yet is no error then.
        if let Err(err) = sent
            && !not_sent_yet
        {
            // Nothing was stopped: the queue keeps draining as before.
            let mut st = managed.state.lock().unwrap();
            if st.interrupt_gen == interrupt_gen {
                st.interrupted_preserves_queue = false;
            }
            return Err(err);
        }

        // Emit `NoticeCode::InterruptTimeout` if the turn is still active after 5s (P1-05).
        let rt_timeout = Arc::clone(self);
        let managed_timeout = Arc::clone(&managed);
        let timeout_dur = self.tuning.interrupt_timeout;
        let requested_turn = active_turn_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(timeout_dur).await;
            let still_stuck = {
                let st = managed_timeout.state.lock().unwrap();
                st.interrupt_gen == interrupt_gen
                    && (st.current_turn_id.is_some() || st.dispatching)
            };
            if still_stuck && rt_timeout.sessions.contains(&managed_timeout.sid).await {
                let _ = rt_timeout.emit_notice_item(
                    &managed_timeout.sid,
                    active_turn_id.as_deref().unwrap_or(""),
                    NoticeLevel::Warn,
                    NoticeCode::InterruptTimeout,
                    None,
                );
            }
        });
        Ok(hub_proto::TurnInterruptResult {
            state: hub_proto::InterruptState::Requested,
            turn: requested_turn,
        })
    }

    pub(crate) async fn handle_queue_remove(
        self: &Arc<Self>,
        params: QueueRemoveParams,
    ) -> HubResult<Value> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if self.db.remove_queue_item(&params.sid, &params.id)? {
            if let Some(managed) = self.sessions.get(&params.sid).await {
                self.refresh_bg_and_queue_count(&managed).await?;
                // Removing a failed / unknown head unblocks the messages behind it.
                let should_drain = {
                    let st = managed.state.lock().unwrap();
                    (st.summary.status == SessionStatus::Idle
                        || st.summary.status == SessionStatus::Error)
                        && !st.dispatching
                        && !st.interrupted_preserves_queue
                };
                if should_drain {
                    let rt_drain = Arc::clone(self);
                    tokio::spawn(async move {
                        rt_drain.try_drain_next_queued(&managed).await;
                    });
                }
            } else {
                self.publish_unmanaged_queue_state(
                    &params.sid,
                    &row.native_id,
                    row.summary.clone(),
                )?;
            }
            return Ok(json!({}));
        }

        // Otherwise check native queue on managed session
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let harness_info = self.get_harness_info(managed.harness).await?;
            if harness_info.caps.native_queue == NativeQueueCap::ClearOnly && params.id != "*" {
                return Err(HubError::protocol_with_data(
                    ErrorCode::CapabilityUnavailable,
                    "harness native queue only supports clearing all items",
                    json!({ "cap": "nativeQueue" }),
                ));
            }
            let mut live_guard = managed.live.lock().await;
            let live = live_guard.as_mut().ok_or_else(|| {
                HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
            })?;
            live.remove_native_queued(&params.id)
                .await
                .map_err(map_adapter_error)?;
            drop(live_guard);
            self.refresh_bg_and_queue_count(&managed).await?;
            return Ok(json!({}));
        }

        Err(HubError::protocol(
            ErrorCode::NotFound,
            "queued item not found",
        ))
    }

    /// 「立即发送」 for one Hub-queued message (A05). The entry is claimed under its own id and
    /// steered into the running turn — or started as a new turn when the session is idle — with
    /// its stored attachments, refs and comments. It leaves the queue only after the engine
    /// accepted it; on any failure it stays where it was. Engine-native queue entries cannot be
    /// promoted (`CAPABILITY_UNAVAILABLE`, `cap = "queuePromote"`).
    pub(crate) async fn handle_queue_promote(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: hub_proto::QueuePromoteParams,
    ) -> HubResult<TurnSendResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        let Some(item) = self.db.get_queue_item(&params.sid, &params.id)? else {
            if let Some(managed) = self.sessions.get(&params.sid).await {
                let mut live_guard = managed.live.lock().await;
                if let Some(live) = live_guard.as_mut()
                    && let Ok(native) = live.native_queue().await
                    && native.iter().any(|q| q.id == params.id)
                {
                    return Err(HubError::protocol_with_data(
                        ErrorCode::CapabilityUnavailable,
                        "engine-native queue entries cannot be sent ahead",
                        json!({ "cap": "queuePromote" }),
                    ));
                }
            }
            return Err(HubError::protocol(
                ErrorCode::NotFound,
                "queued item not found",
            ));
        };
        if item.state == hub_proto::QueueItemState::Dispatching {
            return Err(HubError::protocol(
                ErrorCode::SessionBusy,
                "queued message is being sent right now",
            ));
        }

        // Same rules as `turn.send`: a desktop session is taken over (or refused while the desktop
        // holds it, leaving the message queued), and the caller's permission cap applies.
        let managed = match self.sessions.get(&params.sid).await {
            Some(m) => m,
            None => {
                self.handle_session_take_inner(
                    ctx,
                    SessionTakeParams {
                        sid: params.sid.clone(),
                        fork: Some(false),
                        config: None,
                    },
                    true,
                )
                .await?;
                self.sessions
                    .get(&params.sid)
                    .await
                    .ok_or_else(|| HubError::Internal("session missing after take".into()))?
            }
        };
        let harness_info = self.get_harness_info(managed.harness).await?;
        let effective_cap = self.effective_cap_for(ctx.device.cap);
        let (status, dispatching, current_mode) = {
            let st = managed.state.lock().unwrap();
            (
                st.summary.status,
                st.dispatching,
                st.summary.config.mode.clone(),
            )
        };
        validate_mode_against_cap(&harness_info, &current_mode, effective_cap)?;
        let idle =
            (status == SessionStatus::Idle || status == SessionStatus::Error) && !dispatching;
        let (mode, via) = if idle {
            let has_comments = item.input.comments.as_ref().is_some_and(|c| !c.is_empty());
            (
                SendMode::New,
                if has_comments {
                    UserVia::Comments
                } else {
                    UserVia::Device
                },
            )
        } else {
            if !harness_info.caps.steer {
                return Err(HubError::protocol_with_data(
                    ErrorCode::CapabilityUnavailable,
                    "harness does not support steering",
                    json!({ "cap": "steer" }),
                ));
            }
            (SendMode::Steer, UserVia::Steer)
        };

        let Some(claimed) = self.db.claim_queue_item(&params.sid, &params.id)? else {
            return Err(HubError::protocol(
                ErrorCode::SessionBusy,
                "queued message is being sent right now",
            ));
        };
        let _ = self.refresh_bg_and_queue_count(&managed).await;
        let outcome = match self.build_adapter_user_input(&managed.cwd, &claimed.input) {
            Ok(input) => {
                self.dispatch_turn_to_managed(
                    &managed,
                    input,
                    mode,
                    via,
                    Some(ctx.device.name.clone()),
                )
                .await
            }
            Err(err) => Err(err),
        };
        match outcome {
            Ok(turn_id) => {
                let _ = self.db.settle_queue_dispatched(&params.sid, &params.id);
                let _ = self.refresh_bg_and_queue_count(&managed).await;
                Ok(TurnSendResult {
                    turn: Some(turn_id),
                    queued: None,
                })
            }
            Err(err) => {
                // Back exactly as it was when it was claimed: same place, same state, same error. Not the
                // state read before the awaits above — an automatic hand-over may have failed in between,
                // and a `failed` entry put back as `queued` would be sent again without the user deciding.
                let _ = self.db.release_queue_claim(
                    &params.sid,
                    &params.id,
                    claimed.state,
                    claimed.last_error.as_deref(),
                );
                let _ = self.refresh_bg_and_queue_count(&managed).await;
                Err(err)
            }
        }
    }

    pub(crate) async fn handle_approval_answer(
        &self,
        ctx: &RequestContext,
        params: ApprovalAnswerParams,
    ) -> HubResult<StateResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed = self
            .sessions
            .managed
            .lock()
            .await
            .get(&params.sid)
            .cloned()
            .ok_or_else(|| {
                HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
            })?;
        self.ensure_harness_writable(managed.harness)?;

        let target_state = match params.decision {
            ApprovalOption::Allow => ApprovalState::Allowed,
            ApprovalOption::AllowTurn => ApprovalState::AllowedTurn,
            ApprovalOption::Deny => ApprovalState::Denied,
        };
        let state_str = approval_state_str(target_state).to_string();

        // Step 1: Claim in-flight guard atomically without mutating persisted state yet (P1-02).
        let is_synthetic_plan = {
            let mut st = managed.state.lock().unwrap();
            let Some(entry) = st.pending_approvals.get_mut(&params.approval_id) else {
                return Err(HubError::protocol(
                    ErrorCode::NotFound,
                    "approval request not found",
                ));
            };
            if entry.resolved {
                let final_s = entry
                    .final_state
                    .map(approval_state_str)
                    .unwrap_or("resolved");
                return Err(HubError::protocol_with_data(
                    ErrorCode::AlreadyResolved,
                    "approval already resolved by another device",
                    json!({ "state": final_s }),
                ));
            }
            if entry.in_flight {
                return Err(HubError::protocol_with_data(
                    ErrorCode::AlreadyResolved,
                    "approval answer is already being processed",
                    json!({ "state": "in_flight" }),
                ));
            }
            entry.in_flight = true;
            entry.synthetic_plan
        };

        // Step 2: Forward decision to live adapter FIRST (unless synthetic plan approval); roll back on error.
        let note_for_synthetic = params.note.clone();
        if !is_synthetic_plan {
            let forward_res = {
                let mut live_guard = managed.live.lock().await;
                match live_guard.as_mut() {
                    Some(live) => live
                        .answer_approval(
                            &params.approval_id,
                            ApprovalDecision {
                                decision: params.decision,
                                note: params.note,
                            },
                        )
                        .await
                        .map_err(map_adapter_error),
                    None => Err(HubError::protocol(
                        ErrorCode::SessionNotManaged,
                        "session is no longer managed",
                    )),
                }
            };
            if let Err(err) = forward_res {
                let mut st = managed.state.lock().unwrap();
                if let Some(entry) = st.pending_approvals.get_mut(&params.approval_id) {
                    entry.in_flight = false;
                }
                return Err(err);
            }
        }

        // Step 3: Commit state & broadcast only after adapter accepted the answer.
        let (item_id, akind, body, summary_after, pre_plan_mode) = {
            let mut st = managed.state.lock().unwrap();
            let Some(entry) = st.pending_approvals.get_mut(&params.approval_id) else {
                return Ok(StateResult { state: state_str });
            };
            entry.in_flight = false;
            entry.resolved = true;
            entry.final_state = Some(target_state);
            let item_id = entry.item_id.clone();
            let akind = entry.akind;
            let body = entry.body.clone();

            st.summary.pending.approvals = st.summary.pending.approvals.saturating_sub(1);
            recompute_session_status(&mut st);
            st.summary.updated_at = now_ms();
            st.last_activity = Instant::now();
            st.last_device_name = Some(ctx.device.name.clone());
            (
                item_id,
                akind,
                body,
                st.summary.clone(),
                st.pre_plan_mode.clone(),
            )
        };

        // Update persisted ApprovalItem
        if let Some(mut item) = self.db.get_item(&item_id)? {
            item.status = ItemStatus::Done;
            if let ItemPayload::Approval {
                ref mut state,
                ref mut by,
                ..
            } = item.payload
            {
                *state = target_state;
                *by = Some(ctx.device.name.clone());
            }
            self.db.upsert_item(&params.sid, &item)?;
            self.publish_event(
                EventKind::ItemCompleted,
                Some(&params.sid),
                serde_json::to_value(ItemEvent { item })?,
            )?;
        }

        // Plan confirmation also updates PlanItem.state (02-protocol.md section 8.4)
        if akind == ApprovalKind::Plan
            && let Some(mut plan_item) = self.db.get_item(&body)?
        {
            let new_plan_state = if target_state == ApprovalState::Denied {
                PlanState::Rejected
            } else {
                PlanState::Approved
            };
            if let ItemPayload::Plan { ref mut state, .. } = plan_item.payload {
                *state = new_plan_state;
            }
            self.db.upsert_item(&params.sid, &plan_item)?;
            self.publish_event(
                EventKind::ItemUpdated,
                Some(&params.sid),
                serde_json::to_value(ItemUpdatedEvent {
                    id: body,
                    patch: json!({ "state": new_plan_state }),
                })?,
            )?;
        }

        self.save_managed(&managed, &summary_after)?;
        self.publish_event(
            EventKind::ApprovalResolved,
            None,
            serde_json::to_value(ApprovalResolvedEvent {
                sid: params.sid.clone(),
                id: item_id,
                kind: PendingResolutionKind::Approval,
                state: state_str.clone(),
                by: Some(ctx.device.name.clone()),
            })?,
        )?;
        self.publish_managed(&managed, &summary_after)?;

        // Step 4: Synthetic plan approval follow-up (03-hub.md §7.2, P2-04).
        if is_synthetic_plan {
            if target_state != ApprovalState::Denied {
                let harness_info = self.get_harness_info(managed.harness).await?;
                let effective_cap = self.effective_cap_for(ctx.device.cap);
                let host_default = self.config.read().unwrap().default_mode;
                if let Some(target_mode) = resolve_post_plan_mode(
                    &harness_info,
                    pre_plan_mode.as_ref(),
                    host_default,
                    effective_cap,
                ) {
                    let applied = {
                        let mut live_guard = managed.live.lock().await;
                        if let Some(live) = live_guard.as_mut() {
                            live.set_config(ConfigPatch {
                                model: None,
                                effort: None,
                                mode: Some(target_mode.id.clone()),
                                fast: None,
                            })
                            .await
                            .ok()
                        } else {
                            None
                        }
                    };
                    let updated_summary = {
                        let mut st = managed.state.lock().unwrap();
                        if let Some(app) = applied {
                            st.summary.config = app.config;
                        } else {
                            st.summary.config.mode = target_mode.id;
                            st.summary.config.norm = target_mode.norm;
                        }
                        st.pre_plan_mode =
                            Some((st.summary.config.mode.clone(), st.summary.config.norm));
                        st.summary.updated_at = now_ms();
                        st.summary.clone()
                    };
                    let _ = self.save_managed(&managed, &updated_summary);
                    let _ = self.publish_managed(&managed, &updated_summary);
                }

                let proceed_text = if ctx.locale.to_ascii_lowercase().starts_with("zh") {
                    PLAN_PROCEED_PROMPT_ZH.trim().to_string()
                } else {
                    PLAN_PROCEED_PROMPT_EN.trim().to_string()
                };
                let _ = self
                    .dispatch_turn_to_managed(
                        &managed,
                        UserInput {
                            text: proceed_text,
                            attachment_paths: Vec::new(),
                            refs: Vec::new(),
                        },
                        SendMode::New,
                        UserVia::Device,
                        Some(ctx.device.name.clone()),
                    )
                    .await?;
            } else if let Some(note) = note_for_synthetic
                && !note.trim().is_empty()
            {
                let _ = self
                    .dispatch_turn_to_managed(
                        &managed,
                        UserInput {
                            text: note.trim().to_string(),
                            attachment_paths: Vec::new(),
                            refs: Vec::new(),
                        },
                        SendMode::New,
                        UserVia::Device,
                        Some(ctx.device.name.clone()),
                    )
                    .await?;
            }
        }

        Ok(StateResult { state: state_str })
    }

    pub(crate) async fn handle_question_answer(
        &self,
        ctx: &RequestContext,
        params: QuestionAnswerParams,
    ) -> HubResult<StateResult> {
        let _ = self.resolve_session_paths(&params.sid)?;
        let managed = self
            .sessions
            .managed
            .lock()
            .await
            .get(&params.sid)
            .cloned()
            .ok_or_else(|| {
                HubError::protocol(ErrorCode::SessionNotManaged, "session is not managed")
            })?;
        self.ensure_harness_writable(managed.harness)?;

        // Step 1: Claim in-flight guard atomically (P1-02).
        {
            let mut st = managed.state.lock().unwrap();
            let Some(entry) = st.pending_questions.get_mut(&params.question_id) else {
                return Err(HubError::protocol(
                    ErrorCode::NotFound,
                    "question request not found",
                ));
            };
            if entry.resolved {
                let final_s = entry
                    .final_state
                    .map(question_state_str)
                    .unwrap_or("answered");
                return Err(HubError::protocol_with_data(
                    ErrorCode::AlreadyResolved,
                    "question already answered by another device",
                    json!({ "state": final_s }),
                ));
            }
            if entry.in_flight {
                return Err(HubError::protocol_with_data(
                    ErrorCode::AlreadyResolved,
                    "question answer is already being processed",
                    json!({ "state": "in_flight" }),
                ));
            }
            entry.in_flight = true;
        }

        // Step 2: Forward answer to live adapter FIRST; roll back on error.
        let forward_res = {
            let mut live_guard = managed.live.lock().await;
            match live_guard.as_mut() {
                Some(live) => live
                    .answer_question(
                        &params.question_id,
                        QuestionAnswers {
                            answers: params.answers.clone(),
                        },
                    )
                    .await
                    .map_err(map_adapter_error),
                None => Err(HubError::protocol(
                    ErrorCode::SessionNotManaged,
                    "session is no longer managed",
                )),
            }
        };
        if let Err(err) = forward_res {
            let mut st = managed.state.lock().unwrap();
            if let Some(entry) = st.pending_questions.get_mut(&params.question_id) {
                entry.in_flight = false;
            }
            return Err(err);
        }

        // Step 3: Commit state & broadcast.
        let (item_id, summary_after) = {
            let mut st = managed.state.lock().unwrap();
            let Some(entry) = st.pending_questions.get_mut(&params.question_id) else {
                return Ok(StateResult {
                    state: "answered".to_string(),
                });
            };
            entry.in_flight = false;
            entry.resolved = true;
            entry.final_state = Some(QuestionState::Answered);
            let item_id = entry.item_id.clone();

            st.summary.pending.questions = st.summary.pending.questions.saturating_sub(1);
            recompute_session_status(&mut st);
            st.summary.updated_at = now_ms();
            st.last_activity = Instant::now();
            st.last_device_name = Some(ctx.device.name.clone());
            (item_id, st.summary.clone())
        };

        if let Some(mut item) = self.db.get_item(&item_id)? {
            item.status = ItemStatus::Done;
            if let ItemPayload::Question {
                ref mut state,
                ref mut by,
                ref mut answers,
                ..
            } = item.payload
            {
                *state = QuestionState::Answered;
                *by = Some(ctx.device.name.clone());
                *answers = Some(params.answers);
            }
            self.db.upsert_item(&params.sid, &item)?;
            self.publish_event(
                EventKind::ItemCompleted,
                Some(&params.sid),
                serde_json::to_value(ItemEvent { item })?,
            )?;
        }

        self.save_managed(&managed, &summary_after)?;
        self.publish_event(
            EventKind::ApprovalResolved,
            None,
            serde_json::to_value(ApprovalResolvedEvent {
                sid: params.sid.clone(),
                id: item_id,
                kind: PendingResolutionKind::Question,
                state: "answered".to_string(),
                by: Some(ctx.device.name.clone()),
            })?,
        )?;
        self.publish_managed(&managed, &summary_after)?;

        Ok(StateResult {
            state: "answered".to_string(),
        })
    }

    async fn dispatch_turn_to_managed(
        &self,
        managed: &Arc<ManagedSession>,
        input: impl Into<OutgoingInput>,
        mode: SendMode,
        via: UserVia,
        device_name: Option<String>,
    ) -> HubResult<String> {
        let input: OutgoingInput = input.into();
        // Atomically claim dispatching/Running state BEFORE `create_checkpoint` so concurrent
        // `turn.send(Now)` / `Queue` calls cannot double-dispatch (P1-05).
        let claimed_gen = if mode == SendMode::New {
            let mut st = managed.state.lock().unwrap();
            if st.dispatching
                || (st.summary.status != SessionStatus::Idle
                    && st.summary.status != SessionStatus::Error)
            {
                return Err(HubError::protocol(
                    ErrorCode::SessionBusy,
                    "session already has an active turn",
                ));
            }
            st.dispatching = true;
            st.interrupted_preserves_queue = false;
            // Named after its first message until the engine gives it a title (some never do over this protocol).
            if st.summary.title.trim().is_empty() {
                st.summary.title = title_from_message(&input.shown);
            }
            st.summary.status = SessionStatus::Running;
            st.summary.status_since = now_ms();
            st.last_activity = Instant::now();
            if let Some(ref d) = device_name {
                st.last_device_name = Some(d.clone());
            }
            Some(st.interrupt_gen)
        } else {
            let mut st = managed.state.lock().unwrap();
            st.last_activity = Instant::now();
            if let Some(ref d) = device_name {
                st.last_device_name = Some(d.clone());
            }
            None
        };

        // Save automatic pre-turn git checkpoint without touching HEAD or user index (03-hub.md section 7.3)
        let pre_turn_cp = if mode == SendMode::New {
            let env = self.login_env.read().unwrap().clone();
            crate::checkpoints::create_checkpoint_in(
                &self.db,
                &managed.cwd,
                &env,
                &self.paths.temp_dir(),
                &managed.sid,
                "pending",
                "turn",
                true,
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };

        let res = {
            let mut live_guard = managed.live.lock().await;
            {
                let mut st = managed.state.lock().unwrap();
                // Stop was pressed while the checkpoint was being made. Checked with the engine in hand: an
                // interrupt either raised `interrupt_gen` before this or reaches the engine after the message.
                if claimed_gen.is_some_and(|g| g != st.interrupt_gen) {
                    drop(st);
                    drop(live_guard);
                    return Ok(self.record_unsent_turn(
                        managed,
                        input,
                        via,
                        device_name,
                        pre_turn_cp.map(|cp| cp.id),
                    ));
                }
                st.pending_via_overrides.push_back(SentMessage {
                    via,
                    device: device_name,
                    sent: input.sent.text.clone(),
                    shown: input.shown,
                    refs: input.sent.refs.clone(),
                });
                if let Some(ref cp) = pre_turn_cp {
                    st.pending_checkpoint_id = Some(cp.id.clone());
                }
                st.last_activity = Instant::now();
            }
            match live_guard.as_mut() {
                Some(live) => live
                    .send(input.sent, mode)
                    .await
                    .map_err(|err| self.engine_error(managed.harness, err)),
                None => Err(HubError::protocol(
                    ErrorCode::SessionNotManaged,
                    "session is no longer managed",
                )),
            }
        };

        match res {
            Ok(turn_ref) => {
                if let Some(ref cp) = pre_turn_cp {
                    let _ = self.db.update_checkpoint_turn(&cp.id, &turn_ref.turn_id);
                }
                if mode == SendMode::New {
                    let mut st = managed.state.lock().unwrap();
                    st.dispatching = false;
                    if st.current_turn_id.is_none()
                        && st.summary.status != SessionStatus::Idle
                        && st.summary.status != SessionStatus::Error
                    {
                        st.current_turn_id = Some(turn_ref.turn_id.clone());
                    }
                }
                self.notify_ui_changed();
                Ok(turn_ref.turn_id)
            }
            Err(e) => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.pending_via_overrides.pop_back();
                    st.pending_checkpoint_id = None;
                    if mode == SendMode::New {
                        st.dispatching = false;
                        if st.current_turn_id.is_none() && !st.detached {
                            st.summary.status = SessionStatus::Idle;
                            st.summary.status_since = now_ms();
                        }
                    }
                    st.summary.clone()
                };
                // `running` may have gone out with a queue update meanwhile.
                let _ = self.save_managed(managed, &summary);
                let _ = self.publish_managed(managed, &summary);
                managed.turn_done_notify.notify_waiters();
                Err(e)
            }
        }
    }

    /// Sends the head of the Hub queue (A04). The entry is only marked `dispatching` while it is
    /// handed over and leaves the queue once the engine accepted it. A refusal because the session
    /// is busy puts it back as `queued` (it drains after the running turn); any other failure
    /// (unreadable attachment, engine error) keeps it in place as `failed` with the error code and
    /// holds the queue until the user sends or removes it.
    pub(crate) async fn try_drain_next_queued(&self, managed: &Arc<ManagedSession>) {
        let Ok(Some(next_row)) = self.db.claim_next_queue(&managed.sid) else {
            return;
        };
        let _ = self.refresh_bg_and_queue_count(managed).await;
        let device_name = self
            .db
            .get_device(&next_row.device_id)
            .ok()
            .flatten()
            .map(|d| d.name);
        let outcome = match self.build_adapter_user_input(&managed.cwd, &next_row.input) {
            Ok(user_input) => {
                self.dispatch_turn_to_managed(
                    managed,
                    user_input,
                    SendMode::New,
                    UserVia::Queue,
                    device_name,
                )
                .await
            }
            Err(err) => Err(err),
        };
        match outcome {
            Ok(_) => {
                let _ = self.db.settle_queue_dispatched(&managed.sid, &next_row.id);
            }
            Err(err) => {
                let (state, code) = queue_state_after_dispatch_error(err);
                let _ =
                    self.db
                        .release_queue_claim(&managed.sid, &next_row.id, state, code.as_deref());
            }
        }
        let _ = self.refresh_bg_and_queue_count(managed).await;
    }

    pub(crate) fn publish_unmanaged_queue_state(
        &self,
        sid: &str,
        native_id: &str,
        mut summary: SessionSummary,
    ) -> HubResult<()> {
        let hub_q = self.db.list_queue(sid)?;
        let mut bg = BgState::default();
        let meta = merge_hub_queue_into_bg(&mut bg, hub_q);
        summary.queued = bg.queue.len() as u32;
        summary.updated_at = now_ms();
        self.db.upsert_session(native_id, &summary, false)?;
        self.publish_event(
            EventKind::BgUpdated,
            Some(sid),
            json!({ "bg": bg_json_with_queue_meta(&bg, &meta)? }),
        )?;
        self.publish_session_upserted(&summary)?;
        Ok(())
    }

    /// Stops a turn running in a desktop CLI (A03). Only when the adapter names the exact process
    /// of this session does the Hub send it SIGINT (Ctrl+C in that terminal). The session state is
    /// NOT changed here: spectating continues and `poll_external_activity` reports the end once the
    /// engine really stopped. Without an exact process the Hub refuses with `CAPABILITY_UNAVAILABLE`
    /// (`hint = "origin"`) instead of claiming a stop, so the client can send the user to the desktop.
    pub(crate) async fn interrupt_external_session(self: &Arc<Self>, sid: &str) -> HubResult<()> {
        let row = self
            .db
            .get_session(sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;

        // Ctrl+C ends an interactive Claude Code instead of stopping its turn, and its list of running
        // sessions does not tell interactive ones from others.
        if row.harness == HarnessId::Claude {
            return Err(HubError::protocol_with_data(
                ErrorCode::CapabilityUnavailable,
                "this session runs in Claude Code on the computer; stop it there",
                json!({ "cap": "interrupt", "reason": "external_interactive", "hint": "origin" }),
            ));
        }

        let mut target_pid: Option<u32> = None;
        if let Ok(adapter) = self.get_adapter(row.harness)
            && let Ok(acts) = adapter.external_activity().await
        {
            for act in acts {
                if act.native_id == row.native_id
                    && let Some(pid) = act.pid
                    && pid > 1
                    && pid != std::process::id()
                {
                    target_pid = Some(pid);
                    break;
                }
            }
        }
        let unavailable = || {
            HubError::protocol_with_data(
                ErrorCode::CapabilityUnavailable,
                "the desktop process running this session is unknown; stop it on the computer",
                json!({ "cap": "interrupt", "reason": "external_process_unknown", "hint": "origin" }),
            )
        };
        let Some(pid) = target_pid else {
            return Err(unavailable());
        };
        #[cfg(unix)]
        {
            let delivered = tokio::process::Command::new("kill")
                .args(["-INT", &pid.to_string()])
                .status()
                .await
                .map(|s| s.success())
                .unwrap_or(false);
            if !delivered {
                return Err(unavailable());
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            Err(unavailable())
        }
    }

    async fn refresh_bg_and_queue_count(&self, managed: &Arc<ManagedSession>) -> HubResult<()> {
        let hub_q = self.db.list_queue(&managed.sid)?;
        let mut bg = managed.state.lock().unwrap().last_bg.clone();
        bg.queue.clear();
        {
            let mut live_guard = managed.live.lock().await;
            if let Some(live) = live_guard.as_mut() {
                if let Ok(snap) = live.background().await {
                    bg.terminals = snap.bg.terminals;
                    bg.goals = snap.bg.goals;
                    bg.schedules = snap.bg.schedules;
                }
                if let Ok(nq) = live.native_queue().await {
                    for q in nq {
                        bg.queue.push(BgQueueItem {
                            id: q.id,
                            text: q.text,
                            ts: q.ts,
                        });
                    }
                }
            }
        }
        let meta = merge_hub_queue_into_bg(&mut bg, hub_q);
        let total_queued = bg.queue.len() as u32;

        let summary = {
            let mut st = managed.state.lock().unwrap();
            st.last_bg = bg.clone();
            st.summary.queued = total_queued;
            st.summary.updated_at = now_ms();
            st.summary.clone()
        };
        self.save_managed(managed, &summary)?;
        self.publish_event(
            EventKind::BgUpdated,
            Some(&managed.sid),
            json!({ "bg": bg_json_with_queue_meta(&bg, &meta)? }),
        )?;
        self.publish_managed(managed, &summary)?;
        Ok(())
    }

    fn spawn_session_event_pump(
        self: &Arc<Self>,
        managed: Arc<ManagedSession>,
        mut rx: mpsc::UnboundedReceiver<AdapterEvent>,
    ) {
        let rt = Arc::clone(self);
        tokio::spawn(async move {
            let mut pending_deltas: HashMap<String, PendingDelta> = HashMap::new();
            let mut flush_deadline: Option<tokio::time::Instant> = None;

            loop {
                let event = if let Some(deadline) = flush_deadline {
                    tokio::select! {
                        biased;
                        maybe_ev = rx.recv() => maybe_ev,
                        _ = tokio::time::sleep_until(deadline) => {
                            flush_all_deltas(&rt, &managed.sid, &mut pending_deltas);
                            flush_deadline = None;
                            continue;
                        }
                    }
                } else {
                    rx.recv().await
                };

                let Some(ev) = event else {
                    flush_all_deltas(&rt, &managed.sid, &mut pending_deltas);
                    rt.handle_engine_exit(&managed, None).await;
                    break;
                };

                match ev {
                    AdapterEvent::Exited { reason } => {
                        tracing::warn!(sid = %managed.sid, ?reason, "harness process behind the session exited");
                        flush_all_deltas(&rt, &managed.sid, &mut pending_deltas);
                        rt.handle_engine_exit(&managed, reason).await;
                        break;
                    }
                    AdapterEvent::ItemDelta { id, off, text } => {
                        {
                            let mut st = managed.state.lock().unwrap();
                            st.running_item_texts
                                .entry(id.clone())
                                .or_default()
                                .push_str(&text);
                        }
                        if let Some(existing) = pending_deltas.get_mut(&id) {
                            if existing.off + existing.text.chars().count() == off {
                                existing.text.push_str(&text);
                            } else {
                                let old = pending_deltas.remove(&id).unwrap();
                                rt.publish_ephemeral_delta(&managed.sid, &id, old.off, old.text);
                                pending_deltas.insert(id, PendingDelta { off, text });
                            }
                        } else {
                            pending_deltas.insert(id, PendingDelta { off, text });
                        }
                        if flush_deadline.is_none() {
                            flush_deadline =
                                Some(tokio::time::Instant::now() + DELTA_COALESCE_WINDOW);
                        }
                    }
                    other => {
                        // Flush buffered deltas before any non-delta event to preserve exact ordering.
                        if !pending_deltas.is_empty() {
                            flush_all_deltas(&rt, &managed.sid, &mut pending_deltas);
                            flush_deadline = None;
                        }
                        rt.process_adapter_event(&managed, other).await;
                    }
                }
            }
        });
    }

    async fn process_adapter_event(
        self: &Arc<Self>,
        managed: &Arc<ManagedSession>,
        ev: AdapterEvent,
    ) {
        let sid = managed.sid.clone();
        match ev {
            AdapterEvent::TurnStarted {
                turn_id,
                index,
                started_at,
            } => {
                let cp_id = managed.state.lock().unwrap().pending_checkpoint_id.take();
                if let Some(ref cid) = cp_id {
                    let _ = self.db.update_checkpoint_turn(cid, &turn_id);
                }
                let superseded = managed
                    .state
                    .lock()
                    .unwrap()
                    .current_turn_id
                    .clone()
                    .filter(|prev| *prev != turn_id);
                if let Some(prev) = superseded {
                    self.close_superseded_turn(&sid, &prev, started_at);
                }
                let mut turn = Turn {
                    id: turn_id.clone(),
                    index,
                    started_at,
                    ended_at: None,
                    status: TurnStatus::Running,
                    checkpoint: cp_id.clone(),
                };
                let _ = self.db.insert_turn_numbered(&sid, &mut turn);
                let index = turn.index;
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.current_turn_id = Some(turn_id.clone());
                    st.dispatching = false;
                    st.last_plan_item_in_turn = None;
                    st.had_native_plan_approval_in_turn = false;
                    st.summary.turn_count = st.summary.turn_count.max(index);
                    st.summary.status = SessionStatus::Running;
                    st.summary.status_since = started_at;
                    st.summary.updated_at = started_at;
                    st.last_activity = Instant::now();
                    st.summary.clone()
                };
                let _ = self.save_managed(managed, &summary);
                if let Ok(val) = serde_json::to_value(TurnEvent { turn }) {
                    let _ = self.publish_event(EventKind::TurnStarted, Some(&sid), val);
                }
                if let Some(cid) = cp_id {
                    let cp_item_id = format!("it_{}", Ulid::new());
                    let seq = self.allocate_managed_item_seq(managed, &cp_item_id);
                    let cp_item = Item {
                        id: cp_item_id,
                        turn: turn_id,
                        seq,
                        ts: started_at,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Checkpoint { cp_id: cid },
                    };
                    let _ = self.db.upsert_item(&sid, &cp_item);
                    if let Ok(val) = serde_json::to_value(ItemEvent { item: cp_item }) {
                        let _ = self.publish_event(EventKind::ItemCompleted, Some(&sid), val);
                    }
                }
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::TurnCompleted {
                turn_id,
                status,
                ended_at,
            } => {
                // Record internal `turn_end` checkpoint & refresh Git state (03-hub.md section 7.3)
                let env = self.login_env.read().unwrap().clone();
                let _ = crate::checkpoints::create_checkpoint_in(
                    &self.db,
                    &managed.cwd,
                    &env,
                    &self.paths.temp_dir(),
                    &sid,
                    &turn_id,
                    "turn_end",
                    true,
                )
                .await;
                let wt = self.db.get_session_worktree_info(&sid).ok().flatten();
                let refreshed_git = crate::git::collect_git_state(&managed.cwd, &env, wt.as_ref())
                    .await
                    .ok();

                let existing_turns = self.db.list_turns(&sid).unwrap_or_default();
                let prev = existing_turns.into_iter().find(|t| t.id == turn_id);
                let mut turn = Turn {
                    id: turn_id.clone(),
                    index: 0,
                    started_at: prev.as_ref().map(|t| t.started_at).unwrap_or(ended_at),
                    ended_at: Some(ended_at),
                    status,
                    checkpoint: prev.and_then(|t| t.checkpoint),
                };
                let _ = self.db.insert_turn_numbered(&sid, &mut turn);

                let (summary, was_interrupted, synth_plan_item_id, cancelled) = {
                    let mut st = managed.state.lock().unwrap();
                    st.current_turn_id = None;
                    st.dispatching = false;
                    // Nobody can answer a request of a turn that is over.
                    let cancelled = cancel_open_requests(&mut st);
                    st.unexplained_failure = (status == TurnStatus::Failed
                        && st.explained_turn.as_ref() != Some(&turn_id))
                    .then(|| (turn_id.clone(), Instant::now()));
                    st.summary.live = None;
                    st.summary.updated_at = ended_at;
                    if let Some(ref g) = refreshed_git {
                        st.summary.change = crate::git::compute_session_change(g);
                    }
                    st.last_activity = Instant::now();
                    let new_status = match status {
                        TurnStatus::Failed => SessionStatus::Error,
                        _ => SessionStatus::Idle,
                    };
                    if st.summary.status != new_status {
                        st.summary.status = new_status;
                        st.summary.status_since = ended_at;
                    }
                    let interrupted =
                        status == TurnStatus::Interrupted || st.interrupted_preserves_queue;
                    let synth_plan = if status == TurnStatus::Completed
                        && !st.had_native_plan_approval_in_turn
                        && st.summary.config.norm == NormMode::Plan
                    {
                        st.last_plan_item_in_turn.take().and_then(|(pt, pid)| {
                            if pt.is_empty() || pt == turn_id {
                                Some(pid)
                            } else {
                                None
                            }
                        })
                    } else {
                        st.last_plan_item_in_turn = None;
                        None
                    };
                    st.had_native_plan_approval_in_turn = false;
                    (st.summary.clone(), interrupted, synth_plan, cancelled)
                };
                managed.turn_done_notify.notify_waiters();
                self.publish_cancelled_requests(&sid, cancelled);
                self.settle_running_items(managed, status, false);

                let _ = self.save_managed(managed, &summary);
                if let Some(git) = refreshed_git
                    && let Ok(val) = serde_json::to_value(hub_proto::GitUpdatedEvent { git })
                {
                    let _ = self.publish_event(EventKind::GitUpdated, Some(&sid), val);
                }
                if let Ok(val) = serde_json::to_value(TurnEvent { turn }) {
                    let _ = self.publish_event(EventKind::TurnCompleted, Some(&sid), val);
                }

                // Synthesize plan approval when a Plan-mode turn finishes with a proposed PlanItem
                // without a native plan approval request (Codex plan mode, 03-hub.md §7.2, P2-04).
                let mut synthesized_pending = false;
                if let Some(plan_item_id) = synth_plan_item_id {
                    let approval_id = format!("plan_{}", Ulid::new());
                    let item_id = format!("it_{}", Ulid::new());
                    let seq = self.allocate_managed_item_seq(managed, &item_id);
                    let approval_item = Item {
                        id: item_id.clone(),
                        turn: turn_id.clone(),
                        seq,
                        ts: ended_at,
                        status: ItemStatus::Running,
                        agent: None,
                        payload: ItemPayload::Approval {
                            approval_id: approval_id.clone(),
                            akind: ApprovalKind::Plan,
                            title: "Plan approval".to_string(),
                            body: plan_item_id.clone(),
                            preview: None,
                            options: vec![ApprovalOption::Deny, ApprovalOption::Allow],
                            state: ApprovalState::Pending,
                            by: None,
                        },
                    };
                    let _ = self.db.upsert_item(&sid, &approval_item);
                    let (synth_summary, session_title) = {
                        let mut st = managed.state.lock().unwrap();
                        st.pending_approvals.insert(
                            approval_id,
                            PendingApprovalRecord {
                                item_id,
                                akind: ApprovalKind::Plan,
                                body: plan_item_id,
                                in_flight: false,
                                resolved: false,
                                final_state: None,
                                synthetic_plan: true,
                            },
                        );
                        st.summary.pending.approvals += 1;
                        st.summary.status = SessionStatus::AwaitingApproval;
                        st.summary.status_since = ended_at;
                        st.summary.updated_at = ended_at;
                        st.summary.live = Some(SessionLive {
                            kind: "approval".to_string(),
                            text: "Waiting approval: Plan".to_string(),
                        });
                        (st.summary.clone(), st.summary.title.clone())
                    };
                    synthesized_pending = true;
                    let _ = self.save_managed(managed, &synth_summary);
                    if let Ok(val) = serde_json::to_value(ItemEvent {
                        item: approval_item.clone(),
                    }) {
                        let _ = self.publish_event(EventKind::ItemStarted, Some(&sid), val);
                    }
                    if let Ok(val) = serde_json::to_value(ApprovalPendingEvent {
                        sid: sid.clone(),
                        item: approval_item,
                        title: session_title,
                    }) {
                        let _ = self.publish_event(EventKind::ApprovalPending, None, val);
                    }
                    let _ = self.publish_managed(managed, &synth_summary);
                } else {
                    let _ = self.publish_managed(managed, &summary);
                }

                let queued_count = self.db.count_queue(&sid).unwrap_or(0);
                if queued_count > 0 && !synthesized_pending {
                    if was_interrupted {
                        // Preserve queue on interrupt and emit notice (03-hub.md section 7.3)
                        let _ = self.emit_notice_item(
                            &sid,
                            &turn_id,
                            NoticeLevel::Info,
                            NoticeCode::Interrupted,
                            Some(json!({ "queued": queued_count })),
                        );
                    } else if status == TurnStatus::Failed {
                        // The queue stops here; its head says so.
                        if self.db.hold_queue_after_failed_turn(&sid).unwrap_or(false) {
                            let _ = self.refresh_bg_and_queue_count(managed).await;
                        }
                    } else if status == TurnStatus::Completed {
                        let _ = self.db.resume_held_queue(&sid);
                        let rt_drain = Arc::clone(self);
                        let m_drain = Arc::clone(managed);
                        tokio::spawn(async move {
                            rt_drain.try_drain_next_queued(&m_drain).await;
                        });
                    }
                }
            }
            AdapterEvent::ItemStarted { mut item } => {
                apply_item_overrides(managed, &mut item, false);
                item.seq = self.allocate_managed_item_seq(managed, &item.id);
                self.blobs.adopt_tool_images(&self.db, &item);
                let _ = self.db.upsert_item(&sid, &item);
                let maybe_summary = update_live_from_item(managed, &item);
                if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                    let _ = self.publish_event(EventKind::ItemStarted, Some(&sid), val);
                }
                if let Some(summary) = maybe_summary {
                    let _ = self.save_managed(managed, &summary);
                    let _ = self.publish_managed(managed, &summary);
                }
            }
            AdapterEvent::ItemUpdated { id, patch } => {
                let _ = self.db.patch_item(&sid, &id, &patch);
                if let Ok(val) = serde_json::to_value(ItemUpdatedEvent { id, patch }) {
                    let _ = self.publish_event(EventKind::ItemUpdated, Some(&sid), val);
                }
            }
            AdapterEvent::ItemCompleted { mut item } => {
                apply_item_overrides(managed, &mut item, true);
                item.seq = self.allocate_managed_item_seq(managed, &item.id);
                {
                    let mut st = managed.state.lock().unwrap();
                    st.running_item_texts.remove(&item.id);
                    if matches!(
                        item.payload,
                        ItemPayload::Plan {
                            state: PlanState::Proposed,
                            ..
                        }
                    ) {
                        st.last_plan_item_in_turn = Some((item.turn.clone(), item.id.clone()));
                    }
                    st.last_activity = Instant::now();
                }
                self.blobs.adopt_tool_images(&self.db, &item);
                let _ = self.db.upsert_item(&sid, &item);
                if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                    let _ = self.publish_event(EventKind::ItemCompleted, Some(&sid), val);
                }
            }
            AdapterEvent::ApprovalRequested {
                item_id,
                turn_id,
                approval_id,
                akind,
                title,
                body,
                preview,
                options,
            } => {
                let seq = self.allocate_managed_item_seq(managed, &item_id);
                let ts = now_ms();
                let item = Item {
                    id: item_id.clone(),
                    turn: turn_id,
                    seq,
                    ts,
                    status: ItemStatus::Running,
                    agent: None,
                    payload: ItemPayload::Approval {
                        approval_id: approval_id.clone(),
                        akind,
                        title: title.clone(),
                        body: body.clone(),
                        preview,
                        options,
                        state: ApprovalState::Pending,
                        by: None,
                    },
                };
                let _ = self.db.upsert_item(&sid, &item);

                let (summary, session_title) = {
                    let mut st = managed.state.lock().unwrap();
                    if akind == ApprovalKind::Plan {
                        st.had_native_plan_approval_in_turn = true;
                    }
                    st.pending_approvals.insert(
                        approval_id,
                        PendingApprovalRecord {
                            item_id,
                            akind,
                            body,
                            in_flight: false,
                            resolved: false,
                            final_state: None,
                            synthetic_plan: false,
                        },
                    );
                    st.summary.pending.approvals += 1;
                    st.summary.status = SessionStatus::AwaitingApproval;
                    st.summary.status_since = ts;
                    st.summary.updated_at = ts;
                    st.summary.live = Some(SessionLive {
                        kind: "approval".to_string(),
                        text: truncate_chars(&format!("Waiting approval: {title}"), 120),
                    });
                    st.last_activity = Instant::now();
                    (st.summary.clone(), st.summary.title.clone())
                };
                let _ = self.save_managed(managed, &summary);
                if let Ok(val) = serde_json::to_value(ItemEvent { item: item.clone() }) {
                    let _ = self.publish_event(EventKind::ItemStarted, Some(&sid), val);
                }
                if let Ok(val) = serde_json::to_value(ApprovalPendingEvent {
                    sid: sid.clone(),
                    item,
                    title: session_title,
                }) {
                    let _ = self.publish_event(EventKind::ApprovalPending, None, val);
                }
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::ApprovalResolved {
                item_id,
                approval_id,
                state,
                by,
            } => {
                // Skip if already resolved via `approval.answer`.
                let maybe_summary = {
                    let mut st = managed.state.lock().unwrap();
                    if let Some(entry) = st.pending_approvals.get_mut(&approval_id) {
                        if entry.resolved {
                            None
                        } else {
                            entry.resolved = true;
                            entry.in_flight = false;
                            entry.final_state = Some(state);
                            st.summary.pending.approvals =
                                st.summary.pending.approvals.saturating_sub(1);
                            recompute_session_status(&mut st);
                            st.summary.updated_at = now_ms();
                            Some(st.summary.clone())
                        }
                    } else {
                        None
                    }
                };
                if let Some(summary) = maybe_summary {
                    if let Ok(Some(mut item)) = self.db.get_item(&item_id) {
                        item.status = ItemStatus::Done;
                        if let ItemPayload::Approval {
                            state: ref mut s,
                            by: ref mut b,
                            ..
                        } = item.payload
                        {
                            *s = state;
                            *b = by.clone();
                        }
                        let _ = self.db.upsert_item(&sid, &item);
                        if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                            let _ = self.publish_event(EventKind::ItemCompleted, Some(&sid), val);
                        }
                    }
                    let _ = self.save_managed(managed, &summary);
                    if let Ok(val) = serde_json::to_value(ApprovalResolvedEvent {
                        sid: sid.clone(),
                        id: item_id,
                        kind: PendingResolutionKind::Approval,
                        state: approval_state_str(state).to_string(),
                        by,
                    }) {
                        let _ = self.publish_event(EventKind::ApprovalResolved, None, val);
                    }
                    let _ = self.publish_managed(managed, &summary);
                }
            }
            AdapterEvent::QuestionAsked {
                item_id,
                turn_id,
                question_id,
                questions,
            } => {
                let seq = self.allocate_managed_item_seq(managed, &item_id);
                let ts = now_ms();
                let item = Item {
                    id: item_id.clone(),
                    turn: turn_id,
                    seq,
                    ts,
                    status: ItemStatus::Running,
                    agent: None,
                    payload: ItemPayload::Question {
                        question_id: question_id.clone(),
                        questions,
                        state: QuestionState::Pending,
                        by: None,
                        answers: None,
                    },
                };
                let _ = self.db.upsert_item(&sid, &item);

                let (summary, session_title) = {
                    let mut st = managed.state.lock().unwrap();
                    st.pending_questions.insert(
                        question_id,
                        PendingQuestionRecord {
                            item_id,
                            in_flight: false,
                            resolved: false,
                            final_state: None,
                        },
                    );
                    st.summary.pending.questions += 1;
                    st.summary.status = SessionStatus::AwaitingInput;
                    st.summary.status_since = ts;
                    st.summary.updated_at = ts;
                    st.summary.live = Some(SessionLive {
                        kind: "question".to_string(),
                        text: "Waiting for input".to_string(),
                    });
                    st.last_activity = Instant::now();
                    (st.summary.clone(), st.summary.title.clone())
                };
                let _ = self.save_managed(managed, &summary);
                if let Ok(val) = serde_json::to_value(ItemEvent { item: item.clone() }) {
                    let _ = self.publish_event(EventKind::ItemStarted, Some(&sid), val);
                }
                if let Ok(val) = serde_json::to_value(ApprovalPendingEvent {
                    sid: sid.clone(),
                    item,
                    title: session_title,
                }) {
                    let _ = self.publish_event(EventKind::ApprovalPending, None, val);
                }
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::QuestionResolved {
                item_id,
                question_id,
                state,
                by,
            } => {
                let maybe_summary = {
                    let mut st = managed.state.lock().unwrap();
                    if let Some(entry) = st.pending_questions.get_mut(&question_id) {
                        if entry.resolved {
                            None
                        } else {
                            entry.resolved = true;
                            entry.in_flight = false;
                            entry.final_state = Some(state);
                            st.summary.pending.questions =
                                st.summary.pending.questions.saturating_sub(1);
                            recompute_session_status(&mut st);
                            st.summary.updated_at = now_ms();
                            Some(st.summary.clone())
                        }
                    } else {
                        None
                    }
                };
                if let Some(summary) = maybe_summary {
                    if let Ok(Some(mut item)) = self.db.get_item(&item_id) {
                        item.status = ItemStatus::Done;
                        if let ItemPayload::Question {
                            state: ref mut s,
                            by: ref mut b,
                            ..
                        } = item.payload
                        {
                            *s = state;
                            *b = by.clone();
                        }
                        let _ = self.db.upsert_item(&sid, &item);
                        if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                            let _ = self.publish_event(EventKind::ItemCompleted, Some(&sid), val);
                        }
                    }
                    let _ = self.save_managed(managed, &summary);
                    if let Ok(val) = serde_json::to_value(ApprovalResolvedEvent {
                        sid: sid.clone(),
                        id: item_id,
                        kind: PendingResolutionKind::Question,
                        state: question_state_str(state).to_string(),
                        by,
                    }) {
                        let _ = self.publish_event(EventKind::ApprovalResolved, None, val);
                    }
                    let _ = self.publish_managed(managed, &summary);
                }
            }
            AdapterEvent::TitleChanged { title } => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.title = title;
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.save_managed(managed, &summary);
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::UsageUpdated { usage } => {
                let (summary, delta_tokens, delta_cost) = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.usage = Some(usage.clone());
                    st.summary.updated_at = now_ms();
                    let d_toks = match usage.tokens {
                        Some(toks) if toks > st.accounted_tokens => {
                            let d = toks - st.accounted_tokens;
                            st.accounted_tokens = toks;
                            d
                        }
                        _ => 0,
                    };
                    let d_cost = match usage.cost_usd {
                        Some(cost) if cost > st.accounted_cost_usd + 1e-9 => {
                            let d = cost - st.accounted_cost_usd;
                            st.accounted_cost_usd = cost;
                            d
                        }
                        _ => 0.0,
                    };
                    (st.summary.clone(), d_toks, d_cost)
                };
                let _ = self.save_managed(managed, &summary);
                if delta_tokens > 0 || delta_cost > 0.0 {
                    let day = crate::quota::local_day_string();
                    let _ =
                        self.db
                            .add_daily_usage(managed.harness, &day, delta_tokens, delta_cost);
                }
                if let Ok(val) = serde_json::to_value(UsageUpdatedEvent { usage }) {
                    let _ = self.publish_event(EventKind::UsageUpdated, Some(&sid), val);
                }
            }
            AdapterEvent::QuotaUpdated { quota } => {
                let _ = self.record_quota_snapshot(quota).await;
            }
            AdapterEvent::ConfigChanged { config } => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    if st.summary.config.norm != NormMode::Plan && config.norm == NormMode::Plan {
                        st.pre_plan_mode =
                            Some((st.summary.config.mode.clone(), st.summary.config.norm));
                    } else if config.norm != NormMode::Plan {
                        st.pre_plan_mode = Some((config.mode.clone(), config.norm));
                    }
                    st.summary.config = config;
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.save_managed(managed, &summary);
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::BgChanged { mut bg } => {
                // Merge Hub SQLite queue into adapter BgState and keep summary.queued synced (P2-03).
                let meta = match self.db.list_queue(&sid) {
                    Ok(hub_q) => merge_hub_queue_into_bg(&mut bg, hub_q),
                    Err(_) => Vec::new(),
                };
                let total_queued = bg.queue.len() as u32;
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.last_bg = bg.clone();
                    st.summary.queued = total_queued;
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.save_managed(managed, &summary);
                if let Ok(val) = bg_json_with_queue_meta(&bg, &meta) {
                    let _ =
                        self.publish_event(EventKind::BgUpdated, Some(&sid), json!({ "bg": val }));
                }
                let _ = self.publish_managed(managed, &summary);
            }
            AdapterEvent::EnvChanged { env } => {
                if let Ok(val) = serde_json::to_value(EnvUpdatedEvent { env }) {
                    let _ = self.publish_event(EventKind::EnvUpdated, Some(&sid), val);
                }
            }
            AdapterEvent::Notice {
                turn_id,
                level,
                code,
                data,
            } => {
                let signed_out = code == NoticeCode::HarnessError
                    && data
                        .as_ref()
                        .and_then(|d| d.get("code"))
                        .and_then(Value::as_str)
                        == Some("HARNESS_NOT_LOGGED_IN");
                if signed_out {
                    self.request_auth_recheck(managed.harness);
                }
                if code == NoticeCode::HarnessError && level == NoticeLevel::Error {
                    let mut st = managed.state.lock().unwrap();
                    if st
                        .unexplained_failure
                        .as_ref()
                        .is_some_and(|(t, _)| *t == turn_id)
                    {
                        st.unexplained_failure = None;
                    }
                    st.explained_turn = Some(turn_id.clone());
                }
                let _ = self.emit_notice_item(&sid, &turn_id, level, code, data);
            }
            // Both are handled by the pump itself.
            AdapterEvent::ItemDelta { .. } | AdapterEvent::Exited { .. } => {}
        }
    }

    pub(crate) fn allocate_managed_item_seq(&self, managed: &ManagedSession, item_id: &str) -> u64 {
        let mut st = managed.state.lock().unwrap();
        if let Some(&existing) = st.item_seqs.get(item_id) {
            return existing;
        }
        if let Ok(Some(existing)) = self.db.get_item(item_id) {
            st.item_seqs.insert(item_id.to_string(), existing.seq);
            st.next_item_seq = st.next_item_seq.max(existing.seq + 1);
            return existing.seq;
        }
        let db_next = self.db.next_item_seq(&managed.sid).unwrap_or(1);
        let seq = st.next_item_seq.max(db_next).max(1);
        st.next_item_seq = seq + 1;
        st.item_seqs.insert(item_id.to_string(), seq);
        seq
    }

    pub(crate) fn emit_notice_item(
        &self,
        sid: &str,
        turn_id: &str,
        level: NoticeLevel,
        code: NoticeCode,
        data: Option<Value>,
    ) -> HubResult<()> {
        let seq = self.db.next_item_seq(sid)?;
        let item = Item {
            id: format!("it_{}", Ulid::new()),
            turn: turn_id.to_string(),
            seq,
            ts: now_ms(),
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::Notice { level, code, data },
        };
        self.db.upsert_item(sid, &item)?;
        self.publish_event(
            EventKind::ItemCompleted,
            Some(sid),
            serde_json::to_value(ItemEvent { item })?,
        )?;
        Ok(())
    }

    fn build_adapter_user_input(&self, cwd: &Path, input: &SendInput) -> HubResult<OutgoingInput> {
        let mut text = input.text.clone();
        if let Some(ref comments) = input.comments
            && !comments.is_empty()
        {
            text.push_str("\n\nInline comments:\n");
            for c in comments {
                let side = match c.side {
                    hub_proto::CommentSide::New => "new",
                    hub_proto::CommentSide::Old => "old",
                };
                let snippet = read_source_line_snippet(cwd, &c.path, c.line);
                if let Some(src_line) = snippet {
                    text.push_str(&format!(
                        "- {}:{}: ({}) {}\n  > {}\n",
                        c.path, c.line, side, c.text, src_line
                    ));
                } else {
                    text.push_str(&format!("- {}:{}: ({}) {}\n", c.path, c.line, side, c.text));
                }
            }
        }

        let mut attachment_paths = Vec::new();
        if let Some(ref ids) = input.attachments {
            for blob_id in ids {
                let Some(row) = self.db.get_blob(blob_id)? else {
                    return Err(HubError::protocol(
                        ErrorCode::NotFound,
                        format!("attachment blob {blob_id} not found"),
                    ));
                };
                let _ = self.db.increment_blob_ref(blob_id);
                attachment_paths.push((row.into(), self.blobs.blob_path(blob_id)));
            }
        }

        let refs = input.refs.clone().unwrap_or_default();
        let shown = text.clone();
        append_ref_mentions(&mut text, &refs);
        Ok(OutgoingInput {
            sent: UserInput {
                text,
                attachment_paths,
                refs,
            },
            shown,
        })
    }

    /// Maps an engine error for the client. One about the login makes the Hub ask the engine for its state
    /// again, as a failed turn does.
    fn engine_error(&self, harness: HarnessId, err: AdapterError) -> HubError {
        if matches!(err, AdapterError::NotLoggedIn) {
            self.request_auth_recheck(harness);
        }
        map_adapter_error(err)
    }

    async fn ensure_managed_capacity(&self, harness: HarnessId) -> HubResult<()> {
        // 1. Enforce 6-process per-engine sub-cap for `claude`, `pi` and `workbuddy` (P1-04).
        if matches!(
            harness,
            HarnessId::Claude | HarnessId::Pi | HarnessId::Workbuddy
        ) {
            let evicted_sub = {
                let mut guard = self.sessions.managed.lock().await;
                let same_count = guard.values().filter(|s| s.harness == harness).count();
                if same_count >= MAX_PER_SESSION_PROCESSES {
                    let candidate = guard
                        .iter()
                        .filter(|(_, sess)| sess.harness == harness)
                        .filter_map(|(sid, sess)| {
                            let st = sess.state.lock().unwrap();
                            if (st.summary.status == SessionStatus::Idle
                                || st.summary.status == SessionStatus::Error)
                                && !st.dispatching
                            {
                                // One with background work goes only when nothing else can.
                                let working = !st.last_bg.terminals.is_empty();
                                Some((sid.clone(), (working, st.last_activity)))
                            } else {
                                None
                            }
                        })
                        .min_by_key(|(_, ts)| *ts)
                        .map(|(sid, _)| sid);
                    let Some(evict_sid) = candidate else {
                        return Err(HubError::protocol(
                            ErrorCode::TooManySessions,
                            format!(
                                "per-engine managed session limit ({MAX_PER_SESSION_PROCESSES}) reached for {harness:?}"
                            ),
                        ));
                    };
                    guard.remove(&evict_sid)
                } else {
                    None
                }
            };
            if let Some(evicted) = evicted_sub {
                evicted.close_live(false).await;
                let mut summary = {
                    let mut st = evicted.state.lock().unwrap();
                    st.detached = true;
                    st.summary.clone()
                };
                summary.control = SessionControl::Resumable;
                summary.live = None;
                let _ = self.db.upsert_session(&evicted.native_id, &summary, false);
                let _ = self.publish_session_upserted(&summary);
            }
        }

        // 2. Enforce global managed session cap.
        let max_sessions = self.config.read().unwrap().max_managed_sessions;
        let evicted_global = {
            let mut guard = self.sessions.managed.lock().await;
            if guard.len() < max_sessions {
                return Ok(());
            }

            // Reclaim least recently active idle session
            let candidate = guard
                .iter()
                .filter_map(|(sid, sess)| {
                    let st = sess.state.lock().unwrap();
                    if (st.summary.status == SessionStatus::Idle
                        || st.summary.status == SessionStatus::Error)
                        && !st.dispatching
                    {
                        let working = !st.last_bg.terminals.is_empty();
                        Some((sid.clone(), (working, st.last_activity)))
                    } else {
                        None
                    }
                })
                .min_by_key(|(_, ts)| *ts)
                .map(|(sid, _)| sid);

            let Some(evict_sid) = candidate else {
                return Err(HubError::protocol(
                    ErrorCode::TooManySessions,
                    "managed session limit reached and all sessions are active",
                ));
            };

            guard.remove(&evict_sid)
        };

        if let Some(evicted) = evicted_global {
            evicted.close_live(false).await;
            let mut summary = {
                let mut st = evicted.state.lock().unwrap();
                st.detached = true;
                st.summary.clone()
            };
            summary.control = SessionControl::Resumable;
            summary.live = None;
            let _ = self.db.upsert_session(&evicted.native_id, &summary, false);
            let _ = self.publish_session_upserted(&summary);
        }
        Ok(())
    }

    pub(crate) fn resolve_or_register_project(
        &self,
        project_id: Option<&str>,
        root: Option<&str>,
        path: Option<&str>,
    ) -> HubResult<ProjectRow> {
        let allowed_roots: Vec<PathBuf> = self
            .db
            .list_roots()?
            .into_iter()
            .map(PathBuf::from)
            .collect();

        if let Some(pid) = project_id {
            let row = self
                .db
                .get_project(pid)?
                .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "project not found"))?;
            // Verify project still falls within allowed roots
            let _ = resolve_within_roots(&allowed_roots, std::path::Path::new(&row.path), ".")?;
            return Ok(row);
        }

        let root_str = root.ok_or_else(|| {
            HubError::protocol_with_data(
                ErrorCode::BadRequest,
                "either projectId or root+path is required",
                json!({ "field": "root" }),
            )
        })?;
        let rel_path = path.unwrap_or(".");
        let base_root = crate::paths::expand_tilde(root_str);
        let canon = resolve_within_roots(&allowed_roots, &base_root, rel_path)?;
        if !canon.is_dir() {
            return Err(HubError::protocol(
                ErrorCode::BadRequest,
                "project path must be a directory",
            ));
        }

        let canon_str = canon.to_string_lossy().into_owned();
        if let Some(existing) = self.db.find_project_by_path(&canon_str)? {
            return Ok(existing);
        }

        let id = sha256_hex(canon_str.as_bytes())[..16].to_string();
        let name = canon
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("project")
            .to_string();
        let matched_root = allowed_roots
            .iter()
            .filter_map(|r| std::fs::canonicalize(r).ok())
            .find(|r| canon.starts_with(r))
            .map(|r| display_path_with_tilde(&r))
            .unwrap_or_else(|| display_path_with_tilde(&base_root));

        let row = ProjectRow {
            id,
            path: canon_str,
            name,
            root: matched_root,
            last_active_at: now_ms(),
            hidden: false,
        };
        self.db.upsert_project(&row)?;
        Ok(row)
    }

    pub(crate) fn ensure_harness_writable(&self, harness: HarnessId) -> HubResult<()> {
        if !self.config.read().unwrap().is_harness_enabled(harness) {
            return Err(HubError::protocol(
                ErrorCode::Forbidden,
                "harness is disabled on host",
            ));
        }
        Ok(())
    }

    pub(crate) fn get_adapter(&self, harness: HarnessId) -> HubResult<Arc<dyn HarnessAdapter>> {
        self.adapters.get(&harness).cloned().ok_or_else(|| {
            HubError::protocol(
                ErrorCode::HarnessMissing,
                format!("no adapter registered for harness {harness:?}"),
            )
        })
    }
}

struct PendingDelta {
    off: usize,
    text: String,
}

fn flush_all_deltas(rt: &HubRuntime, sid: &str, pending: &mut HashMap<String, PendingDelta>) {
    for (id, delta) in pending.drain() {
        rt.publish_ephemeral_delta(sid, &id, delta.off, delta.text);
    }
}

impl HubRuntime {
    pub(crate) fn publish_ephemeral_delta(&self, sid: &str, id: &str, off: usize, text: String) {
        if let Ok(val) = serde_json::to_value(ItemDeltaEvent {
            id: id.to_string(),
            off,
            text,
        }) {
            self.broadcast_ephemeral_event(EventKind::ItemDelta, Some(sid), val);
        }
    }
}

/// Names the project files attached with @ to the engine, one `@path` line each: that is how every engine
/// takes a file reference, and none of them reads `UserInput::refs`.
fn append_ref_mentions(text: &mut String, refs: &[String]) {
    let mut first = true;
    for path in refs {
        let path = path.trim();
        if path.is_empty() || path.chars().any(char::is_control) {
            continue;
        }
        let mention = if path.contains(char::is_whitespace) {
            format!("@\"{path}\"")
        } else {
            format!("@{path}")
        };
        // Already written by the user.
        if text.split_whitespace().any(|w| w == mention)
            || (mention.starts_with("@\"") && text.contains(&mention))
        {
            continue;
        }
        if !text.is_empty() {
            text.push_str(if first { "\n\n" } else { "\n" });
        }
        text.push_str(&mention);
        first = false;
    }
}

fn apply_item_overrides(managed: &ManagedSession, item: &mut Item, is_completed: bool) {
    if let ItemPayload::User {
        ref mut text,
        ref mut refs,
        ref mut via,
        ref mut device,
        ..
    } = item.payload
    {
        let mut st = managed.state.lock().unwrap();
        let ov = if is_completed {
            st.item_via_overrides
                .remove(&item.id)
                .or_else(|| st.pending_via_overrides.pop_front())
        } else if let Some(val) = st.pending_via_overrides.pop_front() {
            st.item_via_overrides.insert(item.id.clone(), val.clone());
            Some(val)
        } else {
            st.item_via_overrides.get(&item.id).cloned()
        };
        if let Some(msg) = ov {
            *via = msg.via;
            *device = msg.device;
            // The engine echoes what it was sent; the conversation shows what the user wrote.
            if msg.sent != msg.shown && text.trim() == msg.sent.trim() {
                *text = msg.shown;
            }
            if refs.is_empty() {
                *refs = msg.refs;
            }
        }
    }
}

fn read_source_line_snippet(cwd: &Path, rel_path: &str, line: u32) -> Option<String> {
    if line == 0 || crate::git::validate_relative_repo_path(cwd, rel_path).is_err() {
        return None;
    }
    let full = cwd.join(rel_path);
    let meta = std::fs::metadata(&full).ok()?;
    if !meta.is_file() || meta.len() > 2 * 1024 * 1024 {
        return None;
    }
    let content = std::fs::read_to_string(&full).ok()?;
    content
        .lines()
        .nth((line - 1) as usize)
        .map(|l| truncate_chars(l.trim(), 200))
        .filter(|l| !l.is_empty())
}

fn update_live_from_item(managed: &ManagedSession, item: &Item) -> Option<SessionSummary> {
    let live = match &item.payload {
        ItemPayload::Tool {
            verb_key, target, ..
        } => Some(SessionLive {
            kind: "tool".to_string(),
            text: truncate_chars(&format!("{verb_key} {target}"), 120),
        }),
        ItemPayload::Assistant { .. } => Some(SessionLive {
            kind: "assistant".to_string(),
            text: "Replying".to_string(),
        }),
        ItemPayload::Reasoning { .. } => Some(SessionLive {
            kind: "reasoning".to_string(),
            text: "Thinking".to_string(),
        }),
        _ => None,
    }?;

    let mut st = managed.state.lock().unwrap();
    st.summary.live = Some(live);
    st.summary.updated_at = now_ms();
    let now = Instant::now();
    let should_emit = st
        .last_upserted_at
        .is_none_or(|t| now.duration_since(t) >= Duration::from_millis(500));
    if should_emit {
        st.last_upserted_at = Some(now);
        Some(st.summary.clone())
    } else {
        None
    }
}

fn recompute_session_status(st: &mut ManagedSessionState) {
    let next = if st.summary.pending.approvals > 0 {
        SessionStatus::AwaitingApproval
    } else if st.summary.pending.questions > 0 {
        SessionStatus::AwaitingInput
    } else if st.current_turn_id.is_some() {
        SessionStatus::Running
    } else {
        SessionStatus::Idle
    };
    if st.summary.status != next {
        st.summary.status = next;
        st.summary.status_since = now_ms();
    }
}

pub fn validate_mode_against_cap(
    harness_info: &HarnessInfo,
    requested_mode: &str,
    effective_cap: NormMode,
) -> HubResult<ModeInfo> {
    let modes = &harness_info.caps.modes;
    if modes.is_empty() {
        // Harnesses without built-in permission modes (e.g. `pi`, Decision 32 #6):
        // reject ONLY under read_only (rank 0); allow ask / auto_edit / full as "native".
        if matches!(effective_cap, NormMode::ReadOnly | NormMode::Plan) {
            return Err(HubError::protocol_with_data(
                ErrorCode::CapExceeded,
                "harness without permission modes is not allowed under read_only cap",
                json!({ "modes": [] }),
            ));
        }
        return Ok(ModeInfo {
            id: "native".to_string(),
            norm: NormMode::Native,
            rank: NormMode::Native.rank(),
            label_key: "mode.native".to_string(),
        });
    }

    let allowed: Vec<&ModeInfo> = modes
        .iter()
        .filter(|m| mode_allowed_under_cap(m.rank, effective_cap))
        .collect();

    let found = if let Some(exact) = modes.iter().find(|m| m.id == requested_mode) {
        exact.clone()
    } else if requested_mode == "native" {
        ModeInfo {
            id: "native".to_string(),
            norm: NormMode::Native,
            rank: 3,
            label_key: "mode.native".to_string(),
        }
    } else if let Some(want_norm) = parse_canonical_norm_mode(requested_mode)
        && let Some(matched) = modes.iter().find(|m| m.norm == want_norm)
    {
        matched.clone()
    } else {
        return Err(HubError::protocol_with_data(
            ErrorCode::BadRequest,
            format!(
                "unrecognized permission mode '{requested_mode}' for harness {:?}",
                harness_info.id
            ),
            json!({ "field": "mode", "modes": allowed }),
        ));
    };

    if !mode_allowed_under_cap(found.rank, effective_cap) {
        return Err(HubError::protocol_with_data(
            ErrorCode::CapExceeded,
            format!(
                "mode '{}' (rank {}) exceeds cap {:?} (rank {})",
                found.id,
                found.rank,
                effective_cap,
                effective_cap.rank()
            ),
            json!({ "modes": allowed }),
        ));
    }

    Ok(found)
}

fn parse_canonical_norm_mode(s: &str) -> Option<NormMode> {
    match s {
        "read_only" => Some(NormMode::ReadOnly),
        "plan" => Some(NormMode::Plan),
        "ask" => Some(NormMode::Ask),
        "auto_edit" => Some(NormMode::AutoEdit),
        "full" => Some(NormMode::Full),
        _ => None,
    }
}

fn validate_send_input(input: &SendInput) -> HubResult<()> {
    if input.text.len() > MAX_MESSAGE_TEXT_BYTES {
        return Err(HubError::protocol_with_data(
            ErrorCode::FileTooLarge,
            "message text exceeds 256 KiB limit",
            json!({ "field": "input.text" }),
        ));
    }
    if let Some(ref att) = input.attachments
        && att.len() > MAX_ATTACHMENTS_PER_MESSAGE
    {
        return Err(HubError::protocol_with_data(
            ErrorCode::BadRequest,
            "attachments exceed limit of 8 per message",
            json!({ "field": "input.attachments" }),
        ));
    }
    Ok(())
}

/// Merges subagent items read from the harness into the cached ones, keyed by `agent_id`.
/// `prefer_native` (sessions the Hub does not run) lets the harness's newer state win; for a
/// session the Hub runs, the live cached item stays and only missing subagents are added.
fn merge_subagent_items(cached: &mut Vec<Item>, native: Vec<Item>, prefer_native: bool) {
    fn agent_key(it: &Item) -> Option<&str> {
        match &it.payload {
            ItemPayload::Subagent { agent_id, .. } => Some(agent_id.as_str()),
            _ => None,
        }
    }
    for item in native {
        let Some(key) = agent_key(&item).map(ToString::to_string) else {
            continue;
        };
        match cached
            .iter_mut()
            .find(|c| agent_key(c) == Some(key.as_str()))
        {
            Some(existing) if prefer_native => {
                let (id, seq, turn) = (existing.id.clone(), existing.seq, existing.turn.clone());
                *existing = item;
                existing.id = id;
                existing.seq = seq;
                existing.turn = turn;
            }
            Some(_) => {}
            None => cached.push(item),
        }
    }
}

/// Appends Hub-queued rows not already listed (engine-native entries come first) to `bg.queue` and
/// returns their dispatch facts for `bg.queueMeta`.
fn merge_hub_queue_into_bg(
    bg: &mut BgState,
    rows: Vec<crate::storage::QueueRow>,
) -> Vec<hub_proto::BgQueueMeta> {
    let mut seen: HashSet<String> = bg.queue.iter().map(|q| q.id.clone()).collect();
    let mut meta = Vec::new();
    for q in rows {
        if !seen.insert(q.id.clone()) {
            continue;
        }
        meta.push(hub_proto::BgQueueMeta {
            id: q.id.clone(),
            state: q.state,
            error: q.last_error.clone(),
            op: q.client_op.clone(),
            attachments: q.input.attachments.as_ref().map_or(0, |a| a.len() as u32),
            refs: q.input.refs.as_ref().map_or(0, |r| r.len() as u32),
            comments: q.input.comments.as_ref().map_or(0, |c| c.len() as u32),
        });
        bg.queue.push(BgQueueItem {
            id: q.id,
            text: q.input.text,
            ts: q.created_at,
        });
    }
    meta
}

/// Serialized `BgState` plus `queueMeta` (Hub queue dispatch state, `HubFeatures.queueDispatchState`).
/// The field rides on the JSON object rather than on `BgState` itself because adapters build
/// `BgState` literals; clients that do not know it ignore it.
fn bg_json_with_queue_meta(bg: &BgState, meta: &[hub_proto::BgQueueMeta]) -> HubResult<Value> {
    let mut val = serde_json::to_value(bg)?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert("queueMeta".to_string(), serde_json::to_value(meta)?);
    }
    Ok(val)
}

/// Where a queue entry goes after a failed hand-over: back to `queued` when the session was only
/// busy or not running here (it drains later), otherwise `failed` with the error code.
pub(crate) fn queue_state_after_dispatch_error(
    err: HubError,
) -> (hub_proto::QueueItemState, Option<String>) {
    let body = err.into_error_body();
    match body.code {
        ErrorCode::SessionBusy | ErrorCode::SessionBusyElsewhere | ErrorCode::SessionNotManaged => {
            (hub_proto::QueueItemState::Queued, None)
        }
        code => {
            let name = serde_json::to_value(code)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| "INTERNAL".to_string());
            (hub_proto::QueueItemState::Failed, Some(name))
        }
    }
}

fn map_adapter_error(err: AdapterError) -> HubError {
    match err {
        AdapterError::Unsupported(cap) => HubError::protocol_with_data(
            ErrorCode::CapabilityUnavailable,
            format!("capability unavailable: {cap}"),
            json!({ "cap": cap }),
        ),
        AdapterError::Missing => HubError::protocol(ErrorCode::HarnessMissing, "harness missing"),
        AdapterError::NotLoggedIn => {
            HubError::protocol(ErrorCode::HarnessNotLoggedIn, "harness not logged in")
        }
        AdapterError::SessionBusy => HubError::protocol(ErrorCode::SessionBusy, "session is busy"),
        AdapterError::SessionBusyElsewhere => {
            HubError::protocol(ErrorCode::SessionBusyElsewhere, "session is busy elsewhere")
        }
        AdapterError::NotFound(m) => HubError::protocol(ErrorCode::NotFound, m),
        AdapterError::Protocol(m) => HubError::protocol(ErrorCode::HarnessProtocolError, m),
        AdapterError::SpawnFailed(m) => HubError::protocol(ErrorCode::HarnessSpawnFailed, m),
        AdapterError::Io(e) => HubError::Io(e),
        AdapterError::Internal(m) => HubError::Internal(m),
    }
}

fn approval_state_str(s: ApprovalState) -> &'static str {
    match s {
        ApprovalState::Pending => "pending",
        ApprovalState::Allowed => "allowed",
        ApprovalState::AllowedTurn => "allowed_turn",
        ApprovalState::Denied => "denied",
        ApprovalState::Expired => "expired",
        ApprovalState::Cancelled => "cancelled",
    }
}

fn question_state_str(s: QuestionState) -> &'static str {
    match s {
        QuestionState::Pending => "pending",
        QuestionState::Answered => "answered",
        QuestionState::Expired => "expired",
        QuestionState::Cancelled => "cancelled",
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

/// Resolves the target mode when exiting Plan mode after synthetic plan approval (03-hub.md §7.2).
/// Restores `pre_plan_mode` when permitted by `effective_cap`; otherwise selects the highest-rank
/// non-Plan mode permitted by `effective_cap`.
fn resolve_post_plan_mode(
    harness_info: &HarnessInfo,
    pre_plan: Option<&(String, NormMode)>,
    host_default: NormMode,
    effective_cap: NormMode,
) -> Option<ModeInfo> {
    let modes = &harness_info.caps.modes;
    if modes.is_empty() {
        return None;
    }
    let allowed_non_plan: Vec<&ModeInfo> = modes
        .iter()
        .filter(|m| m.norm != NormMode::Plan && mode_allowed_under_cap(m.rank, effective_cap))
        .collect();
    if allowed_non_plan.is_empty() {
        return None;
    }

    if let Some((prev_id, prev_norm)) = pre_plan
        && *prev_norm != NormMode::Plan
    {
        if let Some(m) = allowed_non_plan
            .iter()
            .find(|m| m.id == *prev_id || m.norm == *prev_norm)
        {
            return Some((*m).clone());
        }
        // Previous mode exceeded the device cap -> clamp to highest allowed mode under cap.
        return allowed_non_plan.into_iter().max_by_key(|m| m.rank).cloned();
    }

    if host_default != NormMode::Plan
        && let Some(m) = allowed_non_plan.iter().find(|m| m.norm == host_default)
    {
        return Some((*m).clone());
    }

    allowed_non_plan.into_iter().max_by_key(|m| m.rank).cloned()
}

/// Builds a bounded plain-text transcript (last 200 items, <= 80 KiB) for `session.handoff` oneshot.
fn build_handoff_summary_prompt(items: &[Item]) -> String {
    let start = items.len().saturating_sub(200);
    let mut transcript = String::new();
    for it in &items[start..] {
        let line = match &it.payload {
            ItemPayload::User { text, .. } => format!("User: {}\n", text.trim()),
            ItemPayload::Assistant { text } => format!("Assistant: {}\n", text.trim()),
            ItemPayload::Tool {
                verb_key, target, ..
            } => format!("Tool ({verb_key} {target})\n"),
            ItemPayload::Plan { markdown, .. } => format!("Plan:\n{}\n", markdown.trim()),
            ItemPayload::Todo { items } => {
                let list: Vec<String> = items
                    .iter()
                    .map(|t| format!("[{:?}] {}", t.state, t.text))
                    .collect();
                format!("Todo: {}\n", list.join("; "))
            }
            _ => continue,
        };
        if transcript.len() + line.len() > MAX_HANDOFF_TRANSCRIPT_BYTES {
            let remaining = MAX_HANDOFF_TRANSCRIPT_BYTES.saturating_sub(transcript.len());
            if remaining > 0 {
                let mut cut = remaining.min(line.len());
                while cut > 0 && !line.is_char_boundary(cut) {
                    cut -= 1;
                }
                transcript.push_str(&line[..cut]);
            }
            break;
        }
        transcript.push_str(&line);
    }

    format!(
        "{}\n\nSession transcript:\n{}",
        HANDOFF_SUMMARY_PROMPT.trim(),
        transcript
    )
}

/// Read-only supplement for Antigravity CLI conversations stored in
/// `~/.gemini/antigravity-cli/conversation_summaries.db` so older sessions beyond the ACP daemon's
/// default page are discovered (still strictly filtered by `allowed_roots` in `sync_local_sessions`).
fn scan_agy_cli_summary_db() -> Vec<hub_adapters::NativeSessionMeta> {
    let Some(home) = dirs::home_dir() else {
        return Vec::new();
    };
    // The CLI's index and the Antigravity desktop app's own index: conversations started in the
    // desktop app are listed (read-only: `agy acp` cannot resume them) and their run status shows.
    let mut out: Vec<hub_adapters::NativeSessionMeta> = Vec::new();
    for app_dir in ["antigravity-cli", "antigravity"] {
        let db_path = home
            .join(".gemini")
            .join(app_dir)
            .join("conversation_summaries.db");
        for meta in scan_agy_summary_db_at(&db_path) {
            if !out.iter().any(|m| m.native_id == meta.native_id) {
                out.push(meta);
            }
        }
    }
    out
}

fn scan_agy_summary_db_at(db_path: &Path) -> Vec<hub_adapters::NativeSessionMeta> {
    if !db_path.is_file() {
        return Vec::new();
    }
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Vec::new();
    };
    // Older versions have no `app_data_dir`.
    let sql = |owner: &str| {
        format!(
            "SELECT conversation_id, title, workspace_uris, \
             COALESCE(CAST(strftime('%s', last_modified_time) AS INTEGER) * 1000, 0), \
             COALESCE(step_count, 0), {owner} \
             FROM conversation_summaries \
             WHERE COALESCE(parent_conversation_id, '') = '' \
             ORDER BY last_modified_time DESC LIMIT 1000"
        )
    };
    let Ok(mut stmt) = conn
        .prepare(&sql("COALESCE(app_data_dir, '')"))
        .or_else(|_| conn.prepare(&sql("''")))
    else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, String>(5)?,
        ))
    }) else {
        return Vec::new();
    };

    let mut out = Vec::new();
    for item in rows.flatten() {
        let (id, title, uris_raw, updated_ms, steps, app_data_dir) = item;
        if id.trim().is_empty() || uris_raw.trim().is_empty() {
            continue;
        }
        let Ok(uris) = serde_json::from_str::<Vec<String>>(&uris_raw) else {
            continue;
        };
        let mut best_cwd: Option<PathBuf> = None;
        for u in uris {
            let Some(raw_path) = u.strip_prefix("file://") else {
                continue;
            };
            let decoded = percent_decode_file_uri(raw_path);
            let pb = PathBuf::from(&decoded);
            if !pb.is_dir() {
                continue;
            }
            if decoded.starts_with("/tmp")
                || decoded.starts_with("/private/tmp")
                || decoded.starts_with("/private/var/folders")
            {
                continue;
            }
            best_cwd = Some(pb);
            break;
        }
        let Some(cwd) = best_cwd else {
            continue;
        };
        let clean_title = title.trim();
        out.push(hub_adapters::NativeSessionMeta {
            native_id: id,
            cwd,
            title: if clean_title.is_empty() {
                None
            } else {
                Some(clean_title.to_string())
            },
            created_at: updated_ms,
            updated_at: updated_ms,
            turn_count: steps.max(0) as u32,
            config: SessionConfig {
                model: None,
                effort: None,
                mode: "accept-edits".to_string(),
                norm: NormMode::AutoEdit,
                fast: None,
            },
            archived: false,
            app: match app_data_dir.as_str() {
                "" => None,
                "antigravity" => Some(HarnessApp::Desktop),
                _ => Some(HarnessApp::Cli),
            },
        });
    }
    out
}

fn percent_decode_file_uri(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod subagent_merge_tests {
    use super::merge_subagent_items;
    use hub_proto::{Item, ItemPayload, ItemStatus, SubagentState};

    fn sub(id: &str, agent: &str, state: SubagentState, seq: u64) -> Item {
        Item {
            id: id.to_string(),
            turn: "turn_1".to_string(),
            seq,
            ts: 0,
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::Subagent {
                agent_id: agent.to_string(),
                name: agent.to_string(),
                parent: None,
                state,
                summary: None,
                tools: 0,
                started_at: 0,
                ended_at: None,
            },
        }
    }

    #[test]
    fn harness_records_fill_in_and_refresh_cached_subagents() {
        let mut cached = vec![sub("cached-a", "a", SubagentState::Running, 40)];
        let native = vec![
            sub("n-a", "a", SubagentState::Done, 1),
            sub("n-b", "b", SubagentState::Running, 2),
        ];
        merge_subagent_items(&mut cached, native.clone(), true);
        assert_eq!(cached.len(), 2);
        assert_eq!(cached[0].id, "cached-a");
        assert_eq!(cached[0].seq, 40);
        assert!(matches!(
            cached[0].payload,
            ItemPayload::Subagent {
                state: SubagentState::Done,
                ..
            }
        ));
        // A session the Hub runs keeps its live item and only gains missing subagents.
        let mut live = vec![sub("live-a", "a", SubagentState::Running, 7)];
        merge_subagent_items(&mut live, native, false);
        assert_eq!(live.len(), 2);
        assert!(matches!(
            live[0].payload,
            ItemPayload::Subagent {
                state: SubagentState::Running,
                ..
            }
        ));
    }
}
