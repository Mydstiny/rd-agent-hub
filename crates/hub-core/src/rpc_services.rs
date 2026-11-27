use crate::checkpoints::{list_visible_checkpoints, restore_checkpoint_code};
use crate::error::{HubError, HubResult};
use crate::fs_service::{fs_list, fs_read, fs_search};
use crate::git::{
    build_temp_snapshot_tree, changed_rel_paths, collect_git_state, compute_diff_between_refs,
    compute_session_change, draft_commit_message, ensure_git_repo, git_commit, git_pr, git_push,
    has_head_commit, resolve_branch_merge_base,
};
use crate::paths::resolve_within_roots;
use crate::runtime::HubRuntime;
use crate::storage::now_ms;
use crate::worktree::{StoredWorktree, remove_session_worktree};
use hub_adapters::{RewindOutcome, TurnRef};
use hub_proto::{
    CheckpointListResult, CheckpointRestoreParams, CheckpointRestoreResult,
    CheckpointRestoredDetail, DiffScope, ErrorCode, EventKind, FsListParams, FsListResult,
    FsReadParams, FsReadResult, FsSearchParams, FsSearchResult, GitCommitParams, GitCommitResult,
    GitDiffParams, GitDiffResult, GitDraftResult, GitPrParams, GitPrResult, GitStateResult,
    GitUpdatedEvent, NoticeCode, NoticeLevel, RewindCap, SessionControl, SessionPending,
    SessionStatus, SidParams, WorktreeRemoveParams,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use ulid::Ulid;

const EMPTY_TREE_OID: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

impl HubRuntime {
    /// Resolves `(effective_cwd, project_dir, stored_worktree)` for a session.
    pub(crate) fn resolve_session_paths(
        &self,
        sid: &str,
    ) -> HubResult<(PathBuf, PathBuf, Option<StoredWorktree>)> {
        let row = self
            .db
            .get_session(sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let project = self
            .db
            .get_project(&row.project_id)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "project not found"))?;
        let project_dir = PathBuf::from(&project.path);
        let stored_wt = self.db.get_session_worktree_info(sid)?;
        let effective = match &stored_wt {
            Some(wt) => PathBuf::from(&wt.path),
            None => project_dir.clone(),
        };
        Ok((effective, project_dir, stored_wt))
    }

    /// Resolves the authorized base directory for `fs.*` calls (session worktree if `sid` given, else project dir).
    fn resolve_fs_base(&self, project_id: &str, sid: Option<&str>) -> HubResult<PathBuf> {
        if let Some(s) = sid {
            let (effective, _, _) = self.resolve_session_paths(s)?;
            return Ok(effective);
        }
        let project = self
            .db
            .get_project(project_id)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "project not found"))?;
        let allowed_roots: Vec<PathBuf> = self
            .db
            .list_roots()?
            .into_iter()
            .map(PathBuf::from)
            .collect();
        resolve_within_roots(&allowed_roots, std::path::Path::new(&project.path), ".")
    }

    // --- Git RPCs (02-protocol.md section 8.5, 03-hub.md section 9) ---

    pub(crate) async fn handle_git_state(&self, params: SidParams) -> HubResult<GitStateResult> {
        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();
        let git = collect_git_state(&cwd, &env, wt.as_ref()).await?;
        Ok(GitStateResult { git })
    }

    pub(crate) async fn handle_git_diff(&self, params: GitDiffParams) -> HubResult<GitDiffResult> {
        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();
        ensure_git_repo(&cwd, &env).await?;

        let (base_ref, target_ref) = match params.scope {
            DiffScope::Uncommitted => {
                let base = if has_head_commit(&cwd, &env).await {
                    "HEAD".to_string()
                } else {
                    EMPTY_TREE_OID.to_string()
                };
                let target = build_temp_snapshot_tree(&cwd, &env).await?;
                (base, target)
            }
            DiffScope::Turn => {
                let turn_id = match params.turn {
                    Some(t) => t,
                    None => {
                        let turns = self.db.list_turns(&params.sid)?;
                        turns.last().map(|t| t.id.clone()).ok_or_else(|| {
                            HubError::protocol(ErrorCode::NotFound, "session has no turns")
                        })?
                    }
                };
                let (start_cp, end_cp) = self.db.find_turn_checkpoints(&params.sid, &turn_id)?;
                let start_sha = start_cp.map(|c| c.commit_sha).ok_or_else(|| {
                    HubError::protocol(
                        ErrorCode::CheckpointUnavailable,
                        "no checkpoint recorded for requested turn",
                    )
                })?;
                let target = match end_cp {
                    Some(c) => c.commit_sha,
                    None => build_temp_snapshot_tree(&cwd, &env).await?,
                };
                (start_sha, target)
            }
            DiffScope::Branch => {
                let base =
                    resolve_branch_merge_base(&cwd, &env, wt.as_ref().map(|w| w.base.as_str()))
                        .await?;
                let target = build_temp_snapshot_tree(&cwd, &env).await?;
                (base, target)
            }
        };

        compute_diff_between_refs(
            &cwd,
            &env,
            &base_ref,
            &target_ref,
            params.path.as_deref(),
            &self.blobs,
            &self.db,
        )
        .await
    }

    pub(crate) async fn handle_git_draft(&self, params: SidParams) -> HubResult<GitDraftResult> {
        let (cwd, _, _) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();
        // Pure local heuristic drafter — NEVER calls a real LLM or consumes quota!
        draft_commit_message(&cwd, &env).await
    }

    pub(crate) async fn handle_git_commit(
        &self,
        params: GitCommitParams,
    ) -> HubResult<GitCommitResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;
        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();

        let res = git_commit(
            &cwd,
            &env,
            &params.message,
            params.paths.as_deref(),
            wt.as_ref(),
        )
        .await?;

        self.broadcast_git_and_change_update(&params.sid, &res.git)
            .await;
        Ok(res)
    }

    pub(crate) async fn handle_git_push(&self, params: SidParams) -> HubResult<GitStateResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;
        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();

        let res = git_push(&cwd, &env, wt.as_ref()).await?;
        self.broadcast_git_and_change_update(&params.sid, &res.git)
            .await;
        Ok(res)
    }

    pub(crate) async fn handle_git_pr(&self, params: GitPrParams) -> HubResult<GitPrResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;
        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();

        let base = params
            .base
            .as_deref()
            .or_else(|| wt.as_ref().map(|w| w.base.as_str()));
        git_pr(
            &cwd,
            &env,
            &params.title,
            params.body.as_deref(),
            base,
            wt.as_ref(),
        )
        .await
    }

    // --- Worktree RPC ---

    pub(crate) async fn handle_worktree_remove(
        &self,
        params: WorktreeRemoveParams,
    ) -> HubResult<Value> {
        let mut row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let st = managed.state.lock().unwrap();
            if st.summary.status != SessionStatus::Idle && st.summary.status != SessionStatus::Error
            {
                return Err(HubError::protocol(
                    ErrorCode::SessionBusy,
                    "cannot remove worktree while session has an active turn",
                ));
            }
        }

        let (_, project_dir, wt_opt) = self.resolve_session_paths(&params.sid)?;
        let Some(wt) = wt_opt else {
            return Err(HubError::protocol(
                ErrorCode::NotFound,
                "session does not have a managed worktree",
            ));
        };

        let env = self.login_env.read().unwrap().clone();
        remove_session_worktree(&project_dir, &wt, params.force.unwrap_or(false), &env).await?;

        self.db.set_session_worktree_info(&params.sid, None)?;
        row.summary.worktree = None;
        row.summary.updated_at = now_ms();
        self.db
            .upsert_session(&row.native_id, &row.summary, row.archived)?;
        if let Some(managed) = self.sessions.get(&params.sid).await {
            let mut st = managed.state.lock().unwrap();
            st.summary.worktree = None;
            st.summary.updated_at = row.summary.updated_at;
        }
        self.publish_session_upserted(&row.summary)?;
        Ok(json!({}))
    }

    // --- Checkpoint RPCs ---

    pub(crate) async fn handle_checkpoint_list(
        &self,
        params: SidParams,
    ) -> HubResult<CheckpointListResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        let rewind_cap = self
            .get_harness_info(row.harness)
            .await
            .map(|h| h.caps.rewind_conversation)
            .unwrap_or(RewindCap::Bool(false));
        let checkpoints = list_visible_checkpoints(&self.db, &params.sid, rewind_cap)?;
        Ok(CheckpointListResult { checkpoints })
    }

    pub(crate) async fn handle_checkpoint_restore(
        &self,
        params: CheckpointRestoreParams,
    ) -> HubResult<CheckpointRestoreResult> {
        let row = self
            .db
            .get_session(&params.sid)?
            .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "session not found"))?;
        self.ensure_harness_writable(row.harness)?;

        if let Some(managed) = self.sessions.get(&params.sid).await {
            let st = managed.state.lock().unwrap();
            if st.summary.status != SessionStatus::Idle && st.summary.status != SessionStatus::Error
            {
                return Err(HubError::protocol(
                    ErrorCode::SessionBusy,
                    "cannot restore checkpoint while session is running",
                ));
            }
        }

        let target_cp = self
            .db
            .get_checkpoint(&params.id)?
            .filter(|c| c.sid == params.sid)
            .ok_or_else(|| {
                HubError::protocol(
                    ErrorCode::CheckpointUnavailable,
                    "checkpoint not found or already cleaned up",
                )
            })?;

        let (cwd, _, wt) = self.resolve_session_paths(&params.sid)?;
        let env = self.login_env.read().unwrap().clone();

        // Always create a safety checkpoint first; restore code if requested.
        let safety_cp = if params.code {
            let safety =
                restore_checkpoint_code(&self.db, &cwd, &env, &params.sid, &target_cp).await?;
            if let Ok(git) = collect_git_state(&cwd, &env, wt.as_ref()).await {
                self.broadcast_git_and_change_update(&params.sid, &git)
                    .await;
            }
            safety
        } else {
            crate::checkpoints::create_checkpoint(
                &self.db,
                &cwd,
                &env,
                &params.sid,
                &target_cp.turn,
                "safety",
            )
            .await?
            .ok_or_else(|| {
                HubError::protocol(
                    ErrorCode::CheckpointUnavailable,
                    "project is not a git repository",
                )
            })?
        };

        let mut conv_result = json!(false);
        let mut forked_sid: Option<String> = None;

        if params.conversation
            && let Some(managed) = self.sessions.get(&params.sid).await
        {
            let outcome = {
                let mut live = managed.live.lock().await;
                live.rewind_conversation(&TurnRef {
                    turn_id: target_cp.turn.clone(),
                })
                .await
            };
            match outcome {
                Ok(RewindOutcome::InPlace) => {
                    self.db
                        .delete_turns_and_items_from(&params.sid, &target_cp.turn)?;
                    let _ = self.emit_notice_item(
                        &params.sid,
                        "",
                        NoticeLevel::Info,
                        NoticeCode::Rewound,
                        Some(json!({ "checkpointId": params.id })),
                    );
                    let _ = self.publish_event(EventKind::SyncReset, Some(&params.sid), json!({}));
                    conv_result = json!(true);
                }
                Ok(RewindOutcome::Forked { new_native_id }) => {
                    let new_sid = Ulid::new().to_string();
                    let now = now_ms();
                    let mut summary = row.summary.clone();
                    summary.sid = new_sid.clone();
                    summary.control = SessionControl::Resumable;
                    summary.status = SessionStatus::Idle;
                    summary.status_since = now;
                    summary.created_at = now;
                    summary.updated_at = now;
                    summary.pending = SessionPending::default();
                    summary.queued = 0;
                    self.db.upsert_session(&new_native_id, &summary, false)?;
                    self.publish_session_upserted(&summary)?;
                    conv_result = json!("forked");
                    forked_sid = Some(new_sid);
                }
                Ok(RewindOutcome::Unsupported) | Err(_) => {
                    conv_result = json!(false);
                }
            }
        }

        Ok(CheckpointRestoreResult {
            restored: CheckpointRestoredDetail {
                code: params.code,
                conversation: conv_result,
                sid: forked_sid,
            },
            safety: safety_cp.id,
        })
    }

    // --- Files RPCs (02-protocol.md section 8.2, 03-hub.md section 10) ---

    pub(crate) async fn handle_fs_list(&self, params: FsListParams) -> HubResult<FsListResult> {
        let base = self.resolve_fs_base(&params.project_id, params.sid.as_deref())?;
        let env = self.login_env.read().unwrap().clone();
        let changed = changed_rel_paths(&base, &env).await;
        fs_list(&base, &params.path, &changed)
    }

    pub(crate) async fn handle_fs_read(&self, params: FsReadParams) -> HubResult<FsReadResult> {
        let base = self.resolve_fs_base(&params.project_id, params.sid.as_deref())?;
        fs_read(&base, &params.path, params.max_bytes, &self.blobs, &self.db)
    }

    pub(crate) async fn handle_fs_search(
        &self,
        params: FsSearchParams,
    ) -> HubResult<FsSearchResult> {
        let base = self.resolve_fs_base(&params.project_id, params.sid.as_deref())?;
        fs_search(&base, &params.query, params.limit)
    }

    pub(crate) async fn broadcast_git_and_change_update(
        &self,
        sid: &str,
        git: &hub_proto::GitState,
    ) {
        let change = compute_session_change(git);
        if let Ok(Some(mut row)) = self.db.get_session(sid) {
            row.summary.change = change.clone();
            row.summary.updated_at = now_ms();
            let _ = self
                .db
                .upsert_session(&row.native_id, &row.summary, row.archived);
            if let Some(managed) = self.sessions.get(sid).await {
                let mut st = managed.state.lock().unwrap();
                st.summary.change = change;
                st.summary.updated_at = row.summary.updated_at;
            }
            let _ = self.publish_session_upserted(&row.summary);
        }
        if let Ok(val) = serde_json::to_value(GitUpdatedEvent { git: git.clone() }) {
            let _ = self.publish_event(EventKind::GitUpdated, Some(sid), val);
        }
    }
}
