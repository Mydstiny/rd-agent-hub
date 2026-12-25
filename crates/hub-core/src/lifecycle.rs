//! What has to happen when a turn, an engine process or a hand-over ends: open requests are cancelled, open
//! items closed, waiting messages held or sent.

use crate::error::{HubError, HubResult};
use crate::runtime::{HubRuntime, RequestContext};
use crate::sessions::{
    ManagedSession, ManagedSessionState, OutgoingInput, queue_state_after_dispatch_error,
};
use crate::storage::{now_ms, settle_open_item};
use crate::worktree::StoredWorktree;
use hub_proto::{
    ApprovalResolvedEvent, ApprovalState, ErrorCode, EventKind, HarnessId, Item, ItemEvent,
    ItemPayload, ItemStatus, NoticeCode, NoticeLevel, PendingResolutionKind, QuestionState,
    QueueItemState, SessionControl, SessionPending, SessionStatus, SessionSummary,
    SessionTakeParams, Turn, TurnEvent, TurnStatus, UserVia,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use ulid::Ulid;

/// How long the engine may take to close after its process is gone.
const DEAD_ENGINE_CLOSE_WAIT: Duration = Duration::from_secs(10);
/// A turn that failed this shortly before its engine left failed because of that.
const FAILED_BY_EXIT_WINDOW: Duration = Duration::from_secs(10);
/// Tries of a desktop queue hand-over before the message is marked failed (a busy desktop does not count).
const DRAIN_MAX_FAILURES: u32 = 5;

/// One desktop queue hand-over that has to be tried again.
#[derive(Debug, Default)]
pub(crate) struct DrainRetry {
    in_flight: bool,
    failures: u32,
    not_before: Option<Instant>,
}

/// Item ids of requests that just lost their last chance to be answered.
#[derive(Default)]
pub(crate) struct CancelledRequests {
    approvals: Vec<String>,
    questions: Vec<String>,
}

/// Marks every unanswered approval and question as cancelled and empties the pending counters. The changes
/// still have to be published with [`HubRuntime::publish_cancelled_requests`].
pub(crate) fn cancel_open_requests(st: &mut ManagedSessionState) -> CancelledRequests {
    let mut out = CancelledRequests::default();
    for entry in st.pending_approvals.values_mut().filter(|e| !e.resolved) {
        entry.resolved = true;
        entry.in_flight = false;
        entry.final_state = Some(ApprovalState::Cancelled);
        out.approvals.push(entry.item_id.clone());
    }
    for entry in st.pending_questions.values_mut().filter(|e| !e.resolved) {
        entry.resolved = true;
        entry.in_flight = false;
        entry.final_state = Some(QuestionState::Cancelled);
        out.questions.push(entry.item_id.clone());
    }
    st.summary.pending = SessionPending::default();
    out
}

impl HubRuntime {
    /// Stores a managed session's summary, unless the session is no longer managed: its row then belongs to
    /// whoever took it out (release, archive, a new take), and a late event must not overwrite it.
    pub(crate) fn save_managed(
        &self,
        managed: &ManagedSession,
        summary: &SessionSummary,
    ) -> HubResult<()> {
        let st = managed.state.lock().unwrap();
        if st.detached {
            return Ok(());
        }
        self.db.upsert_session(&managed.native_id, summary, false)
    }

    /// Announces a managed session's summary under the same condition as [`HubRuntime::save_managed`].
    pub(crate) fn publish_managed(
        &self,
        managed: &ManagedSession,
        summary: &SessionSummary,
    ) -> HubResult<()> {
        if managed.state.lock().unwrap().detached {
            return Ok(());
        }
        self.publish_session_upserted(summary)
    }

    fn publish_item_completed(&self, sid: &str, item: Item) {
        let _ = self.db.upsert_item(sid, &item);
        if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
            let _ = self.publish_event(EventKind::ItemCompleted, Some(sid), val);
        }
    }

    pub(crate) fn publish_cancelled_requests(&self, sid: &str, cancelled: CancelledRequests) {
        let approvals = cancelled
            .approvals
            .into_iter()
            .map(|id| (id, PendingResolutionKind::Approval));
        let questions = cancelled
            .questions
            .into_iter()
            .map(|id| (id, PendingResolutionKind::Question));
        for (item_id, kind) in approvals.chain(questions) {
            if let Ok(Some(mut item)) = self.db.get_item(&item_id) {
                item.status = ItemStatus::Done;
                match &mut item.payload {
                    ItemPayload::Approval { state, .. } => *state = ApprovalState::Cancelled,
                    ItemPayload::Question { state, .. } => *state = QuestionState::Cancelled,
                    _ => {}
                }
                self.publish_item_completed(sid, item);
            }
            if let Ok(val) = serde_json::to_value(ApprovalResolvedEvent {
                sid: sid.to_string(),
                id: item_id,
                kind,
                state: "cancelled".to_string(),
                by: None,
            }) {
                let _ = self.publish_event(EventKind::ApprovalResolved, None, val);
            }
        }
    }

    /// Closes the items a finished turn left open. After a normal end only text that was still streaming:
    /// commands and subagents may go on in the background. After a stop or a failure the commands too, and with
    /// `engine_gone` everything.
    pub(crate) fn settle_running_items(
        &self,
        managed: &ManagedSession,
        turn_status: TurnStatus,
        engine_gone: bool,
    ) {
        let ended_well = turn_status == TurnStatus::Completed && !engine_gone;
        let status = if ended_well {
            ItemStatus::Done
        } else {
            ItemStatus::Cancelled
        };
        let mut settled = Vec::new();
        {
            // Read and written under one lock: the event pump and whoever closes the session may both get
            // here, and only the first one has the streamed text.
            let mut st = managed.state.lock().unwrap();
            let Ok((open, _)) = self.db.list_items(&managed.sid, None, 1, true) else {
                return;
            };
            for mut item in open {
                let close = match item.payload {
                    ItemPayload::Assistant { .. } | ItemPayload::Reasoning { .. } => true,
                    // Requests are cancelled on their own, subagents may go on in the background.
                    ItemPayload::Approval { .. }
                    | ItemPayload::Question { .. }
                    | ItemPayload::Subagent { .. } => engine_gone,
                    _ => !ended_well,
                };
                if !close {
                    continue;
                }
                let partial = st.running_item_texts.remove(&item.id);
                if settle_open_item(&mut item, status, partial) {
                    let _ = self.db.upsert_item(&managed.sid, &item);
                    settled.push(item);
                }
            }
        }
        for item in settled {
            if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                let _ = self.publish_event(EventKind::ItemCompleted, Some(&managed.sid), val);
            }
        }
    }

    /// Ends a turn the engine will not report on any more.
    fn close_turn(&self, sid: &str, turn_id: &str, status: TurnStatus, ended_at: i64) {
        let prev = self
            .db
            .list_turns(sid)
            .unwrap_or_default()
            .into_iter()
            .find(|t| t.id == turn_id);
        if prev
            .as_ref()
            .is_some_and(|t| t.status != TurnStatus::Running)
        {
            return;
        }
        let mut turn = prev.unwrap_or(Turn {
            id: turn_id.to_string(),
            index: 0,
            started_at: ended_at,
            ended_at: None,
            status,
            checkpoint: None,
        });
        turn.status = status;
        turn.ended_at = Some(ended_at);
        let _ = self.db.insert_turn_numbered(sid, &mut turn);
        if let Ok(val) = serde_json::to_value(TurnEvent { turn }) {
            let _ = self.publish_event(EventKind::TurnCompleted, Some(sid), val);
        }
    }

    /// A newer turn started while `turn_id` was still open (a steered message gets a turn of its own).
    pub(crate) fn close_superseded_turn(&self, sid: &str, turn_id: &str, at: i64) {
        let open = self
            .db
            .list_turns(sid)
            .unwrap_or_default()
            .iter()
            .any(|t| t.id == turn_id && t.status == TurnStatus::Running);
        if open {
            self.close_turn(sid, turn_id, TurnStatus::Completed, at);
        }
    }

    /// Closes what a session that was taken out of management while it ran left open. `close_live` has run:
    /// normally the engine reported the end itself and this finds nothing.
    pub(crate) fn settle_detached(&self, managed: &ManagedSession) {
        let (turn, cancelled) = {
            let mut st = managed.state.lock().unwrap();
            st.dispatching = false;
            (st.current_turn_id.take(), cancel_open_requests(&mut st))
        };
        self.publish_cancelled_requests(&managed.sid, cancelled);
        self.settle_running_items(managed, TurnStatus::Interrupted, true);
        if let Some(turn) = turn {
            self.close_turn(&managed.sid, &turn, TurnStatus::Interrupted, now_ms());
        }
    }

    /// The engine behind a managed session is gone (process exit, daemon lost, closed channel). While idle
    /// that is no news: the session goes back to `resumable`. During a turn the turn fails, everything it left
    /// open is closed and a notice says why, unless the adapter already did (P1-05).
    pub(crate) async fn handle_engine_exit(
        self: &Arc<Self>,
        managed: &Arc<ManagedSession>,
        reason: Option<String>,
    ) {
        // A take that starts now has to wait: closing the old engine would otherwise unregister the new one.
        let _sid_guard = self.sessions.sid_lock(&managed.sid).lock_owned().await;
        {
            let mut guard = self.sessions.managed.lock().await;
            if !guard
                .get(&managed.sid)
                .is_some_and(|existing| Arc::ptr_eq(existing, managed))
            {
                return;
            }
            guard.remove(&managed.sid);
        }
        // Not just dropped: `close()` is what makes the adapter forget the session.
        if tokio::time::timeout(DEAD_ENGINE_CLOSE_WAIT, managed.close_live(false))
            .await
            .is_err()
        {
            tracing::warn!(sid = %managed.sid, "closing an engine that exited timed out");
        }

        let sid = managed.sid.as_str();
        let now = now_ms();
        let (active_turn, in_turn, explain, cancelled, summary) = {
            let mut st = managed.state.lock().unwrap();
            st.detached = true;
            let active_turn = st.current_turn_id.take();
            let in_turn = active_turn.is_some() || st.dispatching;
            st.dispatching = false;
            let explain = if in_turn {
                let turn = active_turn.clone().unwrap_or_default();
                (st.explained_turn.as_ref() != Some(&turn)).then_some(turn)
            } else {
                // The adapter ended the turn before it reported the exit, without saying why.
                st.unexplained_failure
                    .take()
                    .filter(|(_, at)| at.elapsed() < FAILED_BY_EXIT_WINDOW)
                    .map(|(turn, _)| turn)
            };
            let cancelled = cancel_open_requests(&mut st);
            let next = if in_turn || st.summary.status == SessionStatus::Error {
                SessionStatus::Error
            } else {
                SessionStatus::Idle
            };
            if st.summary.status != next {
                st.summary.status = next;
                st.summary.status_since = now;
            }
            st.summary.control = SessionControl::Resumable;
            st.summary.live = None;
            st.summary.updated_at = now;
            (active_turn, in_turn, explain, cancelled, st.summary.clone())
        };
        managed.turn_done_notify.notify_waiters();

        self.publish_cancelled_requests(sid, cancelled);
        self.settle_running_items(managed, TurnStatus::Failed, true);
        if let Some(turn) = &active_turn {
            self.close_turn(sid, turn, TurnStatus::Failed, now);
        }
        if let Some(turn) = explain {
            let message = reason
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .unwrap_or_else(|| "the engine process exited unexpectedly".to_string());
            let _ = self.emit_notice_item(
                sid,
                &turn,
                NoticeLevel::Error,
                NoticeCode::HarnessError,
                Some(json!({ "code": "HARNESS_CRASHED", "message": message })),
            );
        }
        let held = in_turn && self.db.hold_queue_after_failed_turn(sid).unwrap_or(false);
        if held {
            let _ = self.publish_unmanaged_queue_state(sid, &managed.native_id, summary);
        } else {
            let _ = self.db.upsert_session(&managed.native_id, &summary, false);
            let _ = self.publish_session_upserted(&summary);
        }
    }

    /// The user pressed Stop before the engine got the message: the message stays in the conversation as an
    /// interrupted turn. Returns the id of that turn.
    pub(crate) fn record_unsent_turn(
        &self,
        managed: &ManagedSession,
        input: OutgoingInput,
        via: UserVia,
        device: Option<String>,
        checkpoint: Option<String>,
    ) -> String {
        let sid = managed.sid.as_str();
        let now = now_ms();
        let turn_id = format!("turn_{}", Ulid::new());
        if let Some(cp) = &checkpoint {
            let _ = self.db.update_checkpoint_turn(cp, &turn_id);
        }
        let mut turn = Turn {
            id: turn_id.clone(),
            index: 0,
            started_at: now,
            ended_at: None,
            status: TurnStatus::Running,
            checkpoint,
        };
        let _ = self.db.insert_turn_numbered(sid, &mut turn);
        if let Ok(val) = serde_json::to_value(TurnEvent { turn: turn.clone() }) {
            let _ = self.publish_event(EventKind::TurnStarted, Some(sid), val);
        }
        let id = format!("it_{}", Ulid::new());
        let item = Item {
            seq: self.allocate_managed_item_seq(managed, &id),
            id,
            turn: turn_id.clone(),
            ts: now,
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::User {
                text: input.shown,
                attachments: input
                    .sent
                    .attachment_paths
                    .into_iter()
                    .map(|(b, _)| b)
                    .collect(),
                refs: input.sent.refs,
                via,
                device,
            },
        };
        self.publish_item_completed(sid, item);
        let summary = {
            let mut st = managed.state.lock().unwrap();
            st.dispatching = false;
            st.pending_checkpoint_id = None;
            st.summary.status = SessionStatus::Idle;
            st.summary.status_since = now;
            st.summary.updated_at = now;
            st.summary.turn_count = st.summary.turn_count.max(turn.index);
            st.summary.clone()
        };
        managed.turn_done_notify.notify_waiters();
        let _ = self.save_managed(managed, &summary);
        self.close_turn(sid, &turn_id, TurnStatus::Interrupted, now);
        let queued = self.db.count_queue(sid).unwrap_or(0);
        let _ = self.emit_notice_item(
            sid,
            &turn_id,
            NoticeLevel::Info,
            NoticeCode::Interrupted,
            (queued > 0).then(|| json!({ "queued": queued })),
        );
        let _ = self.publish_managed(managed, &summary);
        turn_id
    }

    /// Takes back a session whose first message could not be sent, so that trying again does not leave a
    /// second, empty one behind.
    pub(crate) async fn discard_failed_session(&self, managed: &Arc<ManagedSession>) {
        self.sessions.managed.lock().await.remove(&managed.sid);
        managed.close_live(true).await;
        managed.state.lock().unwrap().detached = true;
        if self.db.delete_session(&managed.sid).unwrap_or(false) {
            let _ = self.publish_session_removed(&managed.sid);
        }
    }

    /// Removes a worktree that was made for a session that never came to be, with its branch. Anything in it
    /// that is not in `base` keeps both.
    pub(crate) async fn discard_unused_worktree(&self, repo: &Path, wt: &StoredWorktree) {
        let env = self.login_env.read().unwrap().clone();
        match crate::worktree::remove_session_worktree(repo, wt, false, &env).await {
            Ok(()) => crate::worktree::delete_unused_branch(repo, wt, &env).await,
            Err(err) => tracing::warn!(%err, "kept the worktree of a session that failed to start"),
        }
    }

    /// Sends the messages that were queued for a desktop turn once `busy` no longer names their session.
    /// Runs on every external-activity poll, so a hand-over that fails is tried again later.
    pub(crate) async fn drain_desktop_queues(
        self: &Arc<Self>,
        busy: impl Fn(HarnessId, &str) -> bool,
    ) -> HubResult<()> {
        for sid in self.db.desktop_drain_pending()? {
            let waiting = match self.db.get_session(&sid)? {
                Some(row) if !row.archived && !self.sessions.contains(&sid).await => {
                    if busy(row.harness, &row.native_id) {
                        continue;
                    }
                    // A failed or unknown head waits for the user.
                    self.db
                        .list_queue(&sid)?
                        .first()
                        .is_some_and(|q| q.state == QueueItemState::Queued)
                }
                // A managed session sends its queue after its own turns.
                _ => false,
            };
            if !waiting {
                self.db.clear_desktop_drain_pending(&sid)?;
                self.desktop_drains.lock().unwrap().remove(&sid);
                continue;
            }
            {
                let mut drains = self.desktop_drains.lock().unwrap();
                let entry = drains.entry(sid.clone()).or_default();
                if entry.in_flight || entry.not_before.is_some_and(|t| Instant::now() < t) {
                    continue;
                }
                entry.in_flight = true;
            }
            let rt = Arc::clone(self);
            tokio::spawn(async move { rt.run_desktop_drain(&sid).await });
        }
        Ok(())
    }

    async fn run_desktop_drain(self: &Arc<Self>, sid: &str) {
        let Err(err) = self.drain_desktop_queue(sid).await else {
            let _ = self.db.clear_desktop_drain_pending(sid);
            self.desktop_drains.lock().unwrap().remove(sid);
            return;
        };
        tracing::info!(sid, %err, "queued message not handed over yet");
        // Someone else's turn or a full Hub passes by itself; anything else counts as a failed try.
        let waits = matches!(
            &err,
            HubError::Protocol {
                code: ErrorCode::SessionBusy
                    | ErrorCode::SessionBusyElsewhere
                    | ErrorCode::TooManySessions,
                ..
            }
        );
        // Trying again changes nothing.
        let refused = matches!(
            &err,
            HubError::Protocol {
                code: ErrorCode::Forbidden | ErrorCode::CapExceeded | ErrorCode::PathOutsideRoot,
                ..
            }
        );
        let failures = {
            let mut drains = self.desktop_drains.lock().unwrap();
            let entry = drains.entry(sid.to_string()).or_default();
            entry.in_flight = false;
            if refused {
                entry.failures = DRAIN_MAX_FAILURES;
            } else if !waits {
                entry.failures += 1;
            }
            entry.not_before = (entry.failures > 1)
                .then(|| Instant::now() + Duration::from_secs(5 << entry.failures.min(6)));
            entry.failures
        };
        if failures < DRAIN_MAX_FAILURES {
            return;
        }
        self.desktop_drains.lock().unwrap().remove(sid);
        let _ = self.db.clear_desktop_drain_pending(sid);
        if let Ok(Some(head)) = self.db.claim_next_queue(sid) {
            let (state, code) = queue_state_after_dispatch_error(err);
            let _ = self
                .db
                .release_queue_claim(sid, &head.id, state, code.as_deref());
            if let Ok(Some(row)) = self.db.get_session(sid) {
                let _ = self.publish_unmanaged_queue_state(sid, &row.native_id, row.summary);
            }
        }
    }

    async fn drain_desktop_queue(self: &Arc<Self>, sid: &str) -> HubResult<()> {
        let Some(first) = self.db.list_queue(sid)?.into_iter().next() else {
            return Ok(());
        };
        let device = self
            .db
            .get_device(&first.device_id)?
            .filter(|d| !d.revoked && d.role != hub_proto::DeviceRole::Viewer)
            .ok_or_else(|| {
                HubError::protocol(
                    ErrorCode::Forbidden,
                    "the device that queued this message may no longer send",
                )
            })?;
        let ctx = RequestContext {
            conn_id: "hub_external_drain".to_string(),
            device,
            peer_fingerprint: String::new(),
            matched_next_cert: false,
            scope: hub_proto::ConnectionScope::Full,
            locale: "zh-CN".to_string(),
        };
        self.handle_session_take_inner(
            &ctx,
            SessionTakeParams {
                sid: sid.to_string(),
                fork: Some(false),
                config: None,
            },
            true,
        )
        .await?;
        if let Some(managed) = self.sessions.get(sid).await {
            self.try_drain_next_queued(&managed).await;
        }
        Ok(())
    }
}
