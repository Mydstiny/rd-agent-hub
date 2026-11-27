use crate::error::{HubError, HubResult};
use crate::paths::{display_path_with_tilde, resolve_within_roots};
use crate::pki::sha256_hex;
use crate::runtime::{HubRuntime, RequestContext};
use crate::storage::{ProjectRow, now_ms};
use hub_adapters::{
    AdapterError, AdapterEvent, ApprovalDecision, ConfigPatch, HarnessAdapter, ItemRef,
    LiveSession, OpenSpec, PageReq, QuestionAnswers, SendMode, UserInput, mode_allowed_under_cap,
};
use hub_proto::{
    ApprovalAnswerParams, ApprovalKind, ApprovalOption, ApprovalPendingEvent,
    ApprovalResolvedEvent, ApprovalState, BgQueueItem, BgState, BgUpdatedEvent, EnvUpdatedEvent,
    ErrorCode, EventKind, HarnessId, HarnessInfo, Item, ItemDeltaEvent, ItemEvent, ItemPayload,
    ItemStatus, ItemUpdatedEvent, MAX_ATTACHMENTS_PER_MESSAGE, MAX_MESSAGE_TEXT_BYTES, ModeInfo,
    NativeQueueCap, NormMode, NoticeCode, NoticeLevel, PendingResolutionKind, PlanState,
    QuestionAnswerParams, QuestionState, QueueMode, QueueRemoveParams, QuotaUpdatedEvent,
    SendInput, SendWhen, SessionAgentItemsParams, SessionAgentItemsResult, SessionAgentsResult,
    SessionArtifactsResult, SessionBgResult, SessionBgStopParams, SessionConfig,
    SessionConfigParams, SessionConfigResult, SessionControl, SessionCreateParams,
    SessionEnvResult, SessionForkParams, SessionHandoffParams, SessionListParams,
    SessionListResult, SessionLive, SessionOrigin, SessionPending, SessionProjectRef,
    SessionReadParams, SessionReadResult, SessionRenameParams, SessionStatus, SessionSummary,
    SessionTakeParams, SidParams, SidResult, StateResult, Turn, TurnEvent, TurnSendParams,
    TurnSendResult, TurnStatus, UsageUpdatedEvent, UserVia,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use ulid::Ulid;

const DELTA_COALESCE_WINDOW: Duration = Duration::from_millis(50);

#[derive(Debug, Clone)]
pub(crate) struct PendingApprovalRecord {
    pub item_id: String,
    pub akind: ApprovalKind,
    pub body: String,
    pub resolved: bool,
    pub final_state: Option<ApprovalState>,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingQuestionRecord {
    pub item_id: String,
    pub resolved: bool,
    pub final_state: Option<QuestionState>,
}

pub(crate) struct ManagedSession {
    pub sid: String,
    pub harness: HarnessId,
    pub native_id: String,
    pub cwd: PathBuf,
    pub live: AsyncMutex<Box<dyn LiveSession>>,
    pub state: std::sync::Mutex<ManagedSessionState>,
}

pub(crate) struct ManagedSessionState {
    pub summary: SessionSummary,
    pub last_activity: Instant,
    pub current_turn_id: Option<String>,
    pub pending_checkpoint_id: Option<String>,
    pub pending_approvals: HashMap<String, PendingApprovalRecord>,
    pub pending_questions: HashMap<String, PendingQuestionRecord>,
    pub running_item_texts: HashMap<String, String>,
    pub last_upserted_at: Option<Instant>,
    pub interrupted_preserves_queue: bool,
    pub pending_via_override: Option<(UserVia, Option<String>)>,
    pub item_via_overrides: HashMap<String, (UserVia, Option<String>)>,
}

pub struct SessionManager {
    pub(crate) managed: AsyncMutex<HashMap<String, Arc<ManagedSession>>>,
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
}

impl HubRuntime {
    pub async fn close_all_sessions(&self) {
        let sessions: Vec<Arc<ManagedSession>> = {
            let mut guard = self.sessions.managed.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        for sess in sessions {
            let mut live_guard = sess.live.lock().await;
            let _ = live_guard.interrupt().await;
            // Note: LiveSession::close consumes Box<Self>; here we interrupt gracefully on shutdown.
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

        let all = self.db.list_sessions()?;
        let filtered: Vec<SessionSummary> = all
            .into_iter()
            .filter(|row| {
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
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let turns = self.db.list_turns(&params.sid)?;
        let limit = params.limit.unwrap_or(80).clamp(1, 500) as usize;
        let tail = params.tail.unwrap_or(false);
        let (mut items, more) = self
            .db
            .list_items(&params.sid, params.before, limit, tail)?;

        // Overlay latest in-memory streaming text for any running items.
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let st = managed.state.lock().unwrap();
            for item in &mut items {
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

        let seq = self.db.current_event_seq()?;
        Ok(SessionReadResult {
            session: row.summary,
            turns,
            items,
            more,
            seq,
        })
    }

    pub(crate) async fn handle_session_create(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionCreateParams,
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

        // Enforce managed session limit (evicting oldest idle if possible)
        self.ensure_managed_capacity().await?;

        // Create managed git worktree when requested (03-hub.md section 9.1)
        let stored_worktree = if let Some(ref wt_opt) = params.worktree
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
        let live = adapter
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
            .map_err(map_adapter_error)?;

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
            .unwrap_or_else(|| "session.untitled".to_string());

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
        };

        self.db.upsert_session(&native_id, &summary, false)?;
        if let Some(ref wt) = stored_worktree {
            self.db.set_session_worktree_info(&sid, Some(wt))?;
        }

        let managed = Arc::new(ManagedSession {
            sid: sid.clone(),
            harness: params.harness,
            native_id,
            cwd: effective_cwd,
            live: AsyncMutex::new(live),
            state: std::sync::Mutex::new(ManagedSessionState {
                summary: summary.clone(),
                last_activity: Instant::now(),
                current_turn_id: None,
                pending_checkpoint_id: None,
                pending_approvals: HashMap::new(),
                pending_questions: HashMap::new(),
                running_item_texts: HashMap::new(),
                last_upserted_at: Some(Instant::now()),
                interrupted_preserves_queue: false,
                pending_via_override: None,
                item_via_overrides: HashMap::new(),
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
            let _ = self
                .handle_turn_send(
                    ctx,
                    TurnSendParams {
                        sid: sid.clone(),
                        input: first,
                        when: SendWhen::Now,
                        config: None,
                    },
                )
                .await?;
        }

        Ok(SidResult { sid })
    }

    pub(crate) async fn handle_session_take(
        self: &Arc<Self>,
        ctx: &RequestContext,
        params: SessionTakeParams,
    ) -> HubResult<SidResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if row.summary.control == SessionControl::External && !params.fork.unwrap_or(false) {
            return Err(HubError::protocol(
                ErrorCode::SessionBusyElsewhere,
                "session is active externally; pass fork=true to fork",
            ));
        }

        // If already managed and not forking, apply optional config and return.
        if !params.fork.unwrap_or(false) && self.sessions.contains(&params.sid).await {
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

        self.ensure_managed_capacity().await?;
        let (effective_cwd, _, _) = self.resolve_session_paths(&row.sid)?;
        let (tx, rx) = mpsc::unbounded_channel();
        let is_fork = params.fork.unwrap_or(false);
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
            .map_err(map_adapter_error)?;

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

        let managed = Arc::new(ManagedSession {
            sid: sid.clone(),
            harness: row.harness,
            native_id,
            cwd: effective_cwd,
            live: AsyncMutex::new(live),
            state: std::sync::Mutex::new(ManagedSessionState {
                summary: summary.clone(),
                last_activity: Instant::now(),
                current_turn_id: None,
                pending_checkpoint_id: None,
                pending_approvals: HashMap::new(),
                pending_questions: HashMap::new(),
                running_item_texts: HashMap::new(),
                last_upserted_at: Some(Instant::now()),
                interrupted_preserves_queue: false,
                pending_via_override: None,
                item_via_overrides: HashMap::new(),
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
                if st.summary.status != SessionStatus::Idle
                    && st.summary.status != SessionStatus::Error
                {
                    return Err(HubError::protocol(
                        ErrorCode::SessionBusy,
                        "cannot release session while a turn is running",
                    ));
                }
            }
            guard.remove(&params.sid).unwrap()
        };

        let mut summary = {
            let mut st = managed.state.lock().unwrap();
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

        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut live = managed.live.lock().await;
            let _ = live.rename(title).await;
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
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if archived {
            self.sessions.managed.lock().await.remove(&params.sid);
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
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        let managed = self.sessions.get(&params.sid).await;
        if let Some(sess) = managed {
            let meta = {
                let mut live = sess.live.lock().await;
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
            summary.queued = 0;
            self.db.upsert_session(&meta.native_id, &summary, false)?;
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
        let mut live = managed.live.lock().await;
        live.compact().await.map_err(map_adapter_error)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_config(
        &self,
        ctx: &RequestContext,
        params: SessionConfigParams,
    ) -> HubResult<SessionConfigResult> {
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;
        let harness_info = self.get_harness_info(row.harness).await?;
        let effective_cap = self.effective_cap_for(ctx.device.cap);

        let mut next_config = row.summary.config.clone();
        if let Some(ref mode_id) = params.mode {
            let resolved = validate_mode_against_cap(&harness_info, mode_id, effective_cap)?;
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
                let mut live = managed.live.lock().await;
                live.set_config(ConfigPatch {
                    model: params.model,
                    effort: params.effort,
                    mode: params.mode,
                    fast: params.fast,
                })
                .await
                .map_err(map_adapter_error)?
            };
            next_config = applied.config;
            let mut st = managed.state.lock().unwrap();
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

        // Pure local structured handoff summary builder — zero extra LLM call / zero quota spend!
        if params.carry.summary {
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

        // Create target session without auto-sending `first` yet so we can attach carried worktree & UserVia::Handoff
        let created = self
            .handle_session_create(
                ctx,
                SessionCreateParams {
                    harness: params.to,
                    project_id: Some(src.project_id),
                    root: None,
                    path: None,
                    title: Some(format!("{} (handoff)", src.summary.title)),
                    worktree: None,
                    config: params.config,
                    first: None,
                },
            )
            .await?;

        if params.carry.worktree
            && let Some(ref wt) = src_wt
        {
            self.db.set_session_worktree_info(&created.sid, Some(wt))?;
            if let Some(managed) = self.sessions.get(&created.sid).await {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.worktree = Some(wt.to_summary());
                    st.summary.clone()
                };
                self.db
                    .upsert_session(&managed.native_id, &summary, false)?;
                self.publish_session_upserted(&summary)?;
            }
        }

        self.emit_notice_item(
            &params.sid,
            "",
            NoticeLevel::Info,
            NoticeCode::HandoffTo,
            Some(json!({ "sid": created.sid, "harness": params.to })),
        )?;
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
            let _ = self
                .dispatch_turn_to_managed(
                    &managed,
                    user_input,
                    SendMode::New,
                    UserVia::Handoff,
                    Some(ctx.device.name.clone()),
                )
                .await?;
        }

        Ok(created)
    }

    pub(crate) async fn handle_session_agents(
        &self,
        params: SidParams,
    ) -> HubResult<SessionAgentsResult> {
        let _ = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let items = self.db.list_all_items(&params.sid)?;
        let agents = items
            .into_iter()
            .filter(|i| matches!(i.payload, ItemPayload::Subagent { .. }))
            .collect();
        Ok(SessionAgentsResult { agents })
    }

    pub(crate) async fn handle_session_agent_items(
        &self,
        params: SessionAgentItemsParams,
    ) -> HubResult<SessionAgentItemsResult> {
        let _ = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let limit = params.limit.unwrap_or(80).clamp(1, 500) as usize;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut live = managed.live.lock().await;
            if let Ok(page) = live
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
        let _ = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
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

    pub(crate) async fn handle_session_bg(&self, params: SidParams) -> HubResult<SessionBgResult> {
        let _ = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let mut bg = BgState::default();
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut live = managed.live.lock().await;
            if let Ok(snap) = live.background().await {
                bg = snap.bg;
            }
            if let Ok(native_q) = live.native_queue().await {
                for q in native_q {
                    bg.queue.push(BgQueueItem {
                        id: q.id,
                        text: q.text,
                        ts: q.ts,
                    });
                }
            }
        }
        for q in self.db.list_queue(&params.sid)? {
            bg.queue.push(BgQueueItem {
                id: q.id,
                text: q.input.text,
                ts: q.created_at,
            });
        }
        Ok(SessionBgResult { bg })
    }

    pub(crate) async fn handle_session_bg_stop(
        &self,
        params: SessionBgStopParams,
    ) -> HubResult<Value> {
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
        let mut live = managed.live.lock().await;
        live.stop_background(&params.id)
            .await
            .map_err(map_adapter_error)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_session_env(
        &self,
        params: SidParams,
    ) -> HubResult<SessionEnvResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let cwd = if let Some(managed) = self.sessions.get(&params.sid).await {
            managed.cwd.clone()
        } else {
            let project = self
                .db
                .get_project(&row.project_id)?
                .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "project not found"))?;
            PathBuf::from(project.path)
        };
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

        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if row.summary.control == SessionControl::External {
            return Err(HubError::protocol(
                ErrorCode::SessionBusyElsewhere,
                "session is running externally on desktop",
            ));
        }

        // Auto-take resumable sessions
        let existing_managed = self.sessions.get(&params.sid).await;
        let managed = match existing_managed {
            Some(m) => {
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
        let current_status = managed.state.lock().unwrap().summary.status;

        match params.when {
            SendWhen::Now => {
                if current_status != SessionStatus::Idle && current_status != SessionStatus::Error {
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
                let user_input = self.build_adapter_user_input(&params.input)?;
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
                if !harness_info.caps.steer {
                    return Err(HubError::protocol_with_data(
                        ErrorCode::CapabilityUnavailable,
                        "harness does not support steering",
                        json!({ "cap": "steer" }),
                    ));
                }
                if current_status == SessionStatus::Idle || current_status == SessionStatus::Error {
                    return Err(HubError::protocol(
                        ErrorCode::BadRequest,
                        "steer requires an active running turn",
                    ));
                }
                let user_input = self.build_adapter_user_input(&params.input)?;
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
                    let user_input = self.build_adapter_user_input(&params.input)?;
                    let mut live = managed.live.lock().await;
                    let turn_ref = live
                        .send(user_input, SendMode::NativeQueue)
                        .await
                        .map_err(map_adapter_error)?;
                    drop(live);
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
                )?;
                self.refresh_bg_and_queue_count(&managed).await?;

                // If session is currently idle and was NOT paused by a prior interrupt, drain immediately.
                let should_drain_now = {
                    let st = managed.state.lock().unwrap();
                    (st.summary.status == SessionStatus::Idle
                        || st.summary.status == SessionStatus::Error)
                        && !st.interrupted_preserves_queue
                };
                if should_drain_now {
                    self.try_drain_next_queued(&managed).await;
                }

                Ok(TurnSendResult {
                    turn: None,
                    queued: Some(qid),
                })
            }
        }
    }

    pub(crate) async fn handle_turn_interrupt(&self, params: SidParams) -> HubResult<Value> {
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

        // Mark so queued messages are preserved rather than auto-drained when this turn interrupts.
        {
            let mut st = managed.state.lock().unwrap();
            st.interrupted_preserves_queue = true;
            st.last_activity = Instant::now();
        }
        let mut live = managed.live.lock().await;
        live.interrupt().await.map_err(map_adapter_error)?;
        Ok(json!({}))
    }

    pub(crate) async fn handle_queue_remove(&self, params: QueueRemoveParams) -> HubResult<Value> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if self.db.remove_queue_item(&params.sid, &params.id)? {
            if let Some(managed) = self.sessions.get(&params.sid).await {
                self.refresh_bg_and_queue_count(&managed).await?;
            }
            return Ok(json!({}));
        }

        // Otherwise check native queue on managed session
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let harness_info = self.get_harness_info(managed.harness).await?;
            if harness_info.caps.native_queue == NativeQueueCap::ClearOnly {
                return Err(HubError::protocol_with_data(
                    ErrorCode::CapabilityUnavailable,
                    "harness native queue only supports clearing all items",
                    json!({ "cap": "nativeQueue" }),
                ));
            }
            let mut live = managed.live.lock().await;
            live.remove_native_queued(&params.id)
                .await
                .map_err(map_adapter_error)?;
            drop(live);
            self.refresh_bg_and_queue_count(&managed).await?;
            return Ok(json!({}));
        }

        Err(HubError::protocol(
            ErrorCode::NotFound,
            "queued item not found",
        ))
    }

    pub(crate) async fn handle_approval_answer(
        &self,
        ctx: &RequestContext,
        params: ApprovalAnswerParams,
    ) -> HubResult<StateResult> {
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

        // First-wins atomic check & transition
        let (item_id, akind, body, summary_after) = {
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
            entry.resolved = true;
            entry.final_state = Some(target_state);
            let item_id = entry.item_id.clone();
            let akind = entry.akind;
            let body = entry.body.clone();

            st.summary.pending.approvals = st.summary.pending.approvals.saturating_sub(1);
            recompute_session_status(&mut st);
            st.summary.updated_at = now_ms();
            st.last_activity = Instant::now();
            (item_id, akind, body, st.summary.clone())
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

        self.db
            .upsert_session(&managed.native_id, &summary_after, false)?;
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
        self.publish_session_upserted(&summary_after)?;

        // Forward decision to live adapter
        let mut live = managed.live.lock().await;
        let _ = live
            .answer_approval(
                &params.approval_id,
                ApprovalDecision {
                    decision: params.decision,
                    note: params.note,
                },
            )
            .await;

        Ok(StateResult { state: state_str })
    }

    pub(crate) async fn handle_question_answer(
        &self,
        ctx: &RequestContext,
        params: QuestionAnswerParams,
    ) -> HubResult<StateResult> {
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

        let (item_id, summary_after) = {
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
            entry.resolved = true;
            entry.final_state = Some(QuestionState::Answered);
            let item_id = entry.item_id.clone();

            st.summary.pending.questions = st.summary.pending.questions.saturating_sub(1);
            recompute_session_status(&mut st);
            st.summary.updated_at = now_ms();
            st.last_activity = Instant::now();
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
                *answers = Some(params.answers.clone());
            }
            self.db.upsert_item(&params.sid, &item)?;
            self.publish_event(
                EventKind::ItemCompleted,
                Some(&params.sid),
                serde_json::to_value(ItemEvent { item })?,
            )?;
        }

        self.db
            .upsert_session(&managed.native_id, &summary_after, false)?;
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
        self.publish_session_upserted(&summary_after)?;

        let mut live = managed.live.lock().await;
        let _ = live
            .answer_question(
                &params.question_id,
                QuestionAnswers {
                    answers: params.answers,
                },
            )
            .await;

        Ok(StateResult {
            state: "answered".to_string(),
        })
    }

    async fn dispatch_turn_to_managed(
        &self,
        managed: &Arc<ManagedSession>,
        input: UserInput,
        mode: SendMode,
        via: UserVia,
        device_name: Option<String>,
    ) -> HubResult<String> {
        // Save automatic pre-turn git checkpoint without touching HEAD or user index (03-hub.md section 7.3)
        let pre_turn_cp = if mode == SendMode::New {
            let env = self.login_env.read().unwrap().clone();
            crate::checkpoints::create_checkpoint(
                &self.db,
                &managed.cwd,
                &env,
                &managed.sid,
                "pending",
                "turn",
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };

        {
            let mut st = managed.state.lock().unwrap();
            st.interrupted_preserves_queue = false;
            st.pending_via_override = Some((via, device_name));
            if let Some(ref cp) = pre_turn_cp {
                st.pending_checkpoint_id = Some(cp.id.clone());
            }
            st.last_activity = Instant::now();
            // Mark running eagerly so concurrent `turn.send(Now)` sees SESSION_BUSY immediately.
            if mode == SendMode::New && st.summary.status == SessionStatus::Idle {
                st.summary.status = SessionStatus::Running;
                st.summary.status_since = now_ms();
            }
        }
        let mut live = managed.live.lock().await;
        let res = live.send(input, mode).await;
        match res {
            Ok(turn_ref) => {
                if let Some(ref cp) = pre_turn_cp {
                    let _ = self.db.update_checkpoint_turn(&cp.id, &turn_ref.turn_id);
                }
                Ok(turn_ref.turn_id)
            }
            Err(e) => {
                let mut st = managed.state.lock().unwrap();
                st.pending_via_override = None;
                st.pending_checkpoint_id = None;
                if st.current_turn_id.is_none() {
                    st.summary.status = SessionStatus::Idle;
                    st.summary.status_since = now_ms();
                }
                Err(map_adapter_error(e))
            }
        }
    }

    async fn try_drain_next_queued(&self, managed: &Arc<ManagedSession>) {
        let Ok(Some(next_row)) = self.db.pop_oldest_queue(&managed.sid) else {
            return;
        };
        let _ = self.refresh_bg_and_queue_count(managed).await;
        let device_name = self
            .db
            .get_device(&next_row.device_id)
            .ok()
            .flatten()
            .map(|d| d.name);
        if let Ok(user_input) = self.build_adapter_user_input(&next_row.input) {
            let _ = self
                .dispatch_turn_to_managed(
                    managed,
                    user_input,
                    SendMode::New,
                    UserVia::Queue,
                    device_name,
                )
                .await;
        }
    }

    async fn refresh_bg_and_queue_count(&self, managed: &Arc<ManagedSession>) -> HubResult<()> {
        let hub_q = self.db.list_queue(&managed.sid)?;
        let mut bg = BgState::default();
        let mut total_queued = hub_q.len() as u32;
        for q in hub_q {
            bg.queue.push(BgQueueItem {
                id: q.id,
                text: q.input.text,
                ts: q.created_at,
            });
        }
        {
            let mut live = managed.live.lock().await;
            if let Ok(nq) = live.native_queue().await {
                total_queued += nq.len() as u32;
                for q in nq {
                    bg.queue.push(BgQueueItem {
                        id: q.id,
                        text: q.text,
                        ts: q.ts,
                    });
                }
            }
        }

        let summary = {
            let mut st = managed.state.lock().unwrap();
            st.summary.queued = total_queued;
            st.summary.updated_at = now_ms();
            st.summary.clone()
        };
        self.db
            .upsert_session(&managed.native_id, &summary, false)?;
        self.publish_event(
            EventKind::BgUpdated,
            Some(&managed.sid),
            serde_json::to_value(BgUpdatedEvent { bg })?,
        )?;
        self.publish_session_upserted(&summary)?;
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
                    break;
                };

                match ev {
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

    async fn process_adapter_event(&self, managed: &Arc<ManagedSession>, ev: AdapterEvent) {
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
                let turn = Turn {
                    id: turn_id.clone(),
                    index,
                    started_at,
                    ended_at: None,
                    status: TurnStatus::Running,
                    checkpoint: cp_id.clone(),
                };
                let _ = self.db.upsert_turn(&sid, &turn);
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.current_turn_id = Some(turn_id.clone());
                    st.summary.turn_count = st.summary.turn_count.max(index);
                    st.summary.status = SessionStatus::Running;
                    st.summary.status_since = started_at;
                    st.summary.updated_at = started_at;
                    st.last_activity = Instant::now();
                    st.summary.clone()
                };
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                if let Ok(val) = serde_json::to_value(TurnEvent { turn }) {
                    let _ = self.publish_event(EventKind::TurnStarted, Some(&sid), val);
                }
                if let Some(cid) = cp_id {
                    let seq = self.db.next_item_seq(&sid).unwrap_or(1);
                    let cp_item = Item {
                        id: format!("it_{}", Ulid::new()),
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
                let _ = self.publish_session_upserted(&summary);
            }
            AdapterEvent::TurnCompleted {
                turn_id,
                status,
                ended_at,
            } => {
                // Record internal `turn_end` checkpoint & refresh Git state (03-hub.md section 7.3)
                let env = self.login_env.read().unwrap().clone();
                let _ = crate::checkpoints::create_checkpoint(
                    &self.db,
                    &managed.cwd,
                    &env,
                    &sid,
                    &turn_id,
                    "turn_end",
                )
                .await;
                let wt = self.db.get_session_worktree_info(&sid).ok().flatten();
                let refreshed_git = crate::git::collect_git_state(&managed.cwd, &env, wt.as_ref())
                    .await
                    .ok();

                let existing_turns = self.db.list_turns(&sid).unwrap_or_default();
                let prev = existing_turns.into_iter().find(|t| t.id == turn_id);
                let turn = Turn {
                    id: turn_id.clone(),
                    index: prev.as_ref().map(|t| t.index).unwrap_or(1),
                    started_at: prev.as_ref().map(|t| t.started_at).unwrap_or(ended_at),
                    ended_at: Some(ended_at),
                    status,
                    checkpoint: prev.and_then(|t| t.checkpoint),
                };
                let _ = self.db.upsert_turn(&sid, &turn);

                let (summary, was_interrupted) = {
                    let mut st = managed.state.lock().unwrap();
                    st.current_turn_id = None;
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
                    (st.summary.clone(), interrupted)
                };
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                if let Some(git) = refreshed_git
                    && let Ok(val) = serde_json::to_value(hub_proto::GitUpdatedEvent { git })
                {
                    let _ = self.publish_event(EventKind::GitUpdated, Some(&sid), val);
                }
                if let Ok(val) = serde_json::to_value(TurnEvent { turn }) {
                    let _ = self.publish_event(EventKind::TurnCompleted, Some(&sid), val);
                }
                let _ = self.publish_session_upserted(&summary);

                let queued_count = self.db.count_queue(&sid).unwrap_or(0);
                if queued_count > 0 {
                    if was_interrupted {
                        // Preserve queue on interrupt and emit notice (03-hub.md section 7.3)
                        let _ = self.emit_notice_item(
                            &sid,
                            &turn_id,
                            NoticeLevel::Info,
                            NoticeCode::Interrupted,
                            Some(json!({ "queued": queued_count })),
                        );
                    } else if status == TurnStatus::Completed {
                        self.try_drain_next_queued(managed).await;
                    }
                }
            }
            AdapterEvent::ItemStarted { mut item } => {
                apply_item_overrides(managed, &mut item, false);
                let _ = self.db.upsert_item(&sid, &item);
                let maybe_summary = update_live_from_item(managed, &item);
                if let Ok(val) = serde_json::to_value(ItemEvent { item }) {
                    let _ = self.publish_event(EventKind::ItemStarted, Some(&sid), val);
                }
                if let Some(summary) = maybe_summary {
                    let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                    let _ = self.publish_session_upserted(&summary);
                }
            }
            AdapterEvent::ItemUpdated { id, patch } => {
                if let Ok(val) = serde_json::to_value(ItemUpdatedEvent { id, patch }) {
                    let _ = self.publish_event(EventKind::ItemUpdated, Some(&sid), val);
                }
            }
            AdapterEvent::ItemCompleted { mut item } => {
                apply_item_overrides(managed, &mut item, true);
                {
                    let mut st = managed.state.lock().unwrap();
                    st.running_item_texts.remove(&item.id);
                    st.last_activity = Instant::now();
                }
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
                let seq = self.db.next_item_seq(&sid).unwrap_or(1);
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
                    st.pending_approvals.insert(
                        approval_id,
                        PendingApprovalRecord {
                            item_id,
                            akind,
                            body,
                            resolved: false,
                            final_state: None,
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
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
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
                let _ = self.publish_session_upserted(&summary);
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
                    let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                    if let Ok(val) = serde_json::to_value(ApprovalResolvedEvent {
                        sid: sid.clone(),
                        id: item_id,
                        kind: PendingResolutionKind::Approval,
                        state: approval_state_str(state).to_string(),
                        by,
                    }) {
                        let _ = self.publish_event(EventKind::ApprovalResolved, None, val);
                    }
                    let _ = self.publish_session_upserted(&summary);
                }
            }
            AdapterEvent::QuestionAsked {
                item_id,
                turn_id,
                question_id,
                questions,
            } => {
                let seq = self.db.next_item_seq(&sid).unwrap_or(1);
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
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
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
                let _ = self.publish_session_upserted(&summary);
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
                    let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                    if let Ok(val) = serde_json::to_value(ApprovalResolvedEvent {
                        sid: sid.clone(),
                        id: item_id,
                        kind: PendingResolutionKind::Question,
                        state: question_state_str(state).to_string(),
                        by,
                    }) {
                        let _ = self.publish_event(EventKind::ApprovalResolved, None, val);
                    }
                    let _ = self.publish_session_upserted(&summary);
                }
            }
            AdapterEvent::TitleChanged { title } => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.title = title;
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                let _ = self.publish_session_upserted(&summary);
            }
            AdapterEvent::UsageUpdated { usage } => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.usage = Some(usage.clone());
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                if let Some(toks) = usage.tokens {
                    let day = current_utc_day_string();
                    let _ = self.db.add_daily_usage(
                        managed.harness,
                        &day,
                        toks,
                        usage.cost_usd.unwrap_or(0.0),
                    );
                }
                if let Ok(val) = serde_json::to_value(UsageUpdatedEvent { usage }) {
                    let _ = self.publish_event(EventKind::UsageUpdated, Some(&sid), val);
                }
            }
            AdapterEvent::QuotaUpdated { quota } => {
                let _ = self.db.upsert_quota(&quota);
                if let Ok(val) = serde_json::to_value(QuotaUpdatedEvent { quota }) {
                    let _ = self.publish_event(EventKind::QuotaUpdated, None, val);
                }
            }
            AdapterEvent::ConfigChanged { config } => {
                let summary = {
                    let mut st = managed.state.lock().unwrap();
                    st.summary.config = config;
                    st.summary.updated_at = now_ms();
                    st.summary.clone()
                };
                let _ = self.db.upsert_session(&managed.native_id, &summary, false);
                let _ = self.publish_session_upserted(&summary);
            }
            AdapterEvent::BgChanged { bg } => {
                if let Ok(val) = serde_json::to_value(BgUpdatedEvent { bg }) {
                    let _ = self.publish_event(EventKind::BgUpdated, Some(&sid), val);
                }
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
                let _ = self.emit_notice_item(&sid, &turn_id, level, code, data);
            }
            AdapterEvent::ItemDelta { .. } => {}
        }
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

    fn build_adapter_user_input(&self, input: &SendInput) -> HubResult<UserInput> {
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
                text.push_str(&format!("- {}:{}: ({}) {}\n", c.path, c.line, side, c.text));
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

        Ok(UserInput {
            text,
            attachment_paths,
            refs: input.refs.clone().unwrap_or_default(),
        })
    }

    async fn ensure_managed_capacity(&self) -> HubResult<()> {
        let max_sessions = self.config.read().unwrap().max_managed_sessions;
        let mut guard = self.sessions.managed.lock().await;
        if guard.len() < max_sessions {
            return Ok(());
        }

        // Reclaim least recently active idle session
        let candidate = guard
            .iter()
            .filter_map(|(sid, sess)| {
                let st = sess.state.lock().unwrap();
                if st.summary.status == SessionStatus::Idle
                    || st.summary.status == SessionStatus::Error
                {
                    Some((sid.clone(), st.last_activity))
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

        if let Some(evicted) = guard.remove(&evict_sid) {
            let mut summary = evicted.state.lock().unwrap().summary.clone();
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

fn apply_item_overrides(managed: &ManagedSession, item: &mut Item, is_completed: bool) {
    if let ItemPayload::User {
        ref mut via,
        ref mut device,
        ..
    } = item.payload
    {
        let mut st = managed.state.lock().unwrap();
        let ov = if is_completed {
            st.item_via_overrides
                .remove(&item.id)
                .or_else(|| st.pending_via_override.take())
        } else if let Some(val) = st.pending_via_override.take() {
            st.item_via_overrides.insert(item.id.clone(), val.clone());
            Some(val)
        } else {
            st.item_via_overrides.get(&item.id).cloned()
        };
        if let Some((override_via, override_dev)) = ov {
            *via = override_via;
            *device = override_dev;
        }
    }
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
        let norm = parse_norm_mode_fallback(requested_mode);
        if !mode_allowed_under_cap(norm.rank(), effective_cap) {
            return Err(HubError::protocol_with_data(
                ErrorCode::CapExceeded,
                "requested mode exceeds device permission cap",
                json!({ "modes": [] }),
            ));
        }
        return Ok(ModeInfo {
            id: requested_mode.to_string(),
            norm,
            rank: norm.rank(),
            label_key: format!("mode.{requested_mode}"),
        });
    }

    let found = modes
        .iter()
        .find(|m| m.id == requested_mode)
        .or_else(|| {
            let want_norm = parse_norm_mode_fallback(requested_mode);
            modes.iter().find(|m| m.norm == want_norm)
        })
        .cloned()
        .unwrap_or_else(|| {
            let norm = parse_norm_mode_fallback(requested_mode);
            ModeInfo {
                id: requested_mode.to_string(),
                norm,
                rank: norm.rank(),
                label_key: format!("mode.{requested_mode}"),
            }
        });

    if !mode_allowed_under_cap(found.rank, effective_cap) {
        let allowed: Vec<&ModeInfo> = modes
            .iter()
            .filter(|m| mode_allowed_under_cap(m.rank, effective_cap))
            .collect();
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

fn parse_norm_mode_fallback(s: &str) -> NormMode {
    match s {
        "read_only" => NormMode::ReadOnly,
        "plan" => NormMode::Plan,
        "ask" => NormMode::Ask,
        "auto_edit" => NormMode::AutoEdit,
        "full" => NormMode::Full,
        "native" => NormMode::Native,
        _ => NormMode::Other,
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

fn current_utc_day_string() -> String {
    let now = time::OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}",
        now.year(),
        now.month() as u8,
        now.day()
    )
}
