use crate::error::{HubError, HubResult};
use crate::git::{
    build_temp_snapshot_tree, has_head_commit, is_git_repo, run_git, run_git_checked,
};
use crate::storage::{CheckpointRow, Database, now_ms};
use hub_adapters::LoginEnv;
use hub_proto::{Checkpoint, ErrorCode, RewindCap};
use std::fs;
use std::path::Path;
use std::time::Duration;
use ulid::Ulid;

pub const MAX_CHECKPOINTS_PER_SESSION: usize = 50;
const CP_TIMEOUT: Duration = Duration::from_secs(30);

/// Creates a git checkpoint commit referenced under `refs/rd-agent-hub/cp/<sid>/<seq>`
/// using a temporary `GIT_INDEX_FILE` without touching `HEAD`, `.git/index`, or branches
/// (03-hub.md section 9.4).
pub async fn create_checkpoint(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
    turn_id: &str,
    kind: &str,
) -> HubResult<Option<CheckpointRow>> {
    if !is_git_repo(cwd, env).await {
        return Ok(None);
    }

    let tree = build_temp_snapshot_tree(cwd, env).await?;
    let msg = format!("rd-agent-hub checkpoint {sid} {turn_id}");

    let commit_sha = if has_head_commit(cwd, env).await {
        run_git_checked(
            cwd,
            env,
            &["commit-tree", &tree, "-p", "HEAD", "-m", &msg],
            CP_TIMEOUT,
            &[],
        )
        .await?
        .trim()
        .to_string()
    } else {
        run_git_checked(
            cwd,
            env,
            &["commit-tree", &tree, "-m", &msg],
            CP_TIMEOUT,
            &[],
        )
        .await?
        .trim()
        .to_string()
    };

    let seq = db.count_checkpoints_all(sid)? + 1;
    let id = format!("cp_{}", Ulid::new());
    let ref_name = format!("refs/rd-agent-hub/cp/{sid}/{seq}_{id}");
    run_git_checked(
        cwd,
        env,
        &["update-ref", &ref_name, &commit_sha],
        CP_TIMEOUT,
        &[],
    )
    .await?;

    let files_out = run_git_checked(
        cwd,
        env,
        &["ls-tree", "-r", "--name-only", &tree],
        CP_TIMEOUT,
        &[],
    )
    .await?;
    let file_count = files_out.lines().filter(|l| !l.trim().is_empty()).count() as u32;

    let row = CheckpointRow {
        id,
        sid: sid.to_string(),
        turn: turn_id.to_string(),
        commit_sha,
        created_at: now_ms(),
        files: file_count,
        kind: kind.to_string(),
    };
    db.insert_checkpoint(&row)?;

    // Enforce retention cap of 50 checkpoints per session (03-hub.md section 9.4)
    let evicted = db.prune_checkpoints(sid, MAX_CHECKPOINTS_PER_SESSION)?;
    for old_cp in evicted {
        let _ = delete_checkpoint_refs_for_id(cwd, env, sid, &old_cp.id).await;
    }

    Ok(Some(row))
}

/// Restores working tree code to `target_cp`:
/// 1. Saves a safety checkpoint `S` first so restore is always reversible.
/// 2. Deletes files that were added between `target_cp` and `S` (`--diff-filter=A`).
/// 3. Runs `git restore --source=<target_cp> --worktree -- .` (leaving `.git/index` and `HEAD` untouched).
pub async fn restore_checkpoint_code(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
    target_cp: &CheckpointRow,
) -> HubResult<CheckpointRow> {
    if !is_git_repo(cwd, env).await {
        return Err(HubError::protocol(
            ErrorCode::CheckpointUnavailable,
            "project is not a git repository",
        ));
    }

    let safety = create_checkpoint(db, cwd, env, sid, &target_cp.turn, "safety")
        .await?
        .ok_or_else(|| {
            HubError::protocol(
                ErrorCode::CheckpointUnavailable,
                "failed to create safety checkpoint",
            )
        })?;

    // Compute files present in safety `S` that were NOT present in checkpoint `C` and delete them.
    let added_out = run_git_checked(
        cwd,
        env,
        &[
            "diff",
            "--name-only",
            "--diff-filter=A",
            &target_cp.commit_sha,
            &safety.commit_sha,
        ],
        CP_TIMEOUT,
        &[],
    )
    .await?;

    let canon_root = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    for rel in added_out.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let full = canon_root.join(rel);
        if full.exists() {
            if full.is_dir() {
                let _ = fs::remove_dir_all(&full);
            } else {
                let _ = fs::remove_file(&full);
            }
            // Remove empty parent directories strictly inside repo root
            let mut cur = full.parent();
            while let Some(parent) = cur {
                if parent == canon_root || !parent.starts_with(&canon_root) {
                    break;
                }
                if fs::remove_dir(parent).is_err() {
                    break;
                }
                cur = parent.parent();
            }
        }
    }

    // Restore worktree ONLY (never modifies user's .git/index or HEAD!)
    let source_arg = format!("--source={}", target_cp.commit_sha);
    run_git_checked(
        cwd,
        env,
        &["restore", &source_arg, "--worktree", "--", "."],
        CP_TIMEOUT,
        &[],
    )
    .await?;

    Ok(safety)
}

/// Lists user-visible checkpoints (`turn` and `safety`; hides internal `turn_end`).
pub fn list_visible_checkpoints(
    db: &Database,
    sid: &str,
    rewind_cap: RewindCap,
) -> HubResult<Vec<Checkpoint>> {
    let rows = db.list_checkpoints(sid, false)?;
    let mut out = Vec::with_capacity(rows.len());
    for (idx, row) in rows.into_iter().enumerate() {
        let label = if row.kind == "safety" {
            "Safety backup before restore".to_string()
        } else {
            format!("Before turn {}", idx + 1)
        };
        out.push(Checkpoint {
            id: row.id,
            turn: row.turn,
            index: (idx + 1) as u32,
            ts: row.created_at,
            label,
            files: row.files,
            conversation: rewind_cap,
        });
    }
    Ok(out)
}

pub async fn delete_all_session_checkpoint_refs(
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
) -> HubResult<usize> {
    if !is_git_repo(cwd, env).await {
        return Ok(0);
    }
    let prefix = format!("refs/rd-agent-hub/cp/{sid}/");
    let out = run_git(
        cwd,
        env,
        &["for-each-ref", "--format=%(refname)", &prefix],
        CP_TIMEOUT,
        &[],
    )
    .await?;
    if !out.success {
        return Ok(0);
    }
    let mut deleted = 0usize;
    for refname in String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
    {
        if run_git(cwd, env, &["update-ref", "-d", refname], CP_TIMEOUT, &[])
            .await
            .is_ok_and(|o| o.success)
        {
            deleted += 1;
        }
    }
    Ok(deleted)
}

async fn delete_checkpoint_refs_for_id(
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
    cp_id: &str,
) -> HubResult<()> {
    let prefix = format!("refs/rd-agent-hub/cp/{sid}/");
    let out = run_git(
        cwd,
        env,
        &["for-each-ref", "--format=%(refname)", &prefix],
        CP_TIMEOUT,
        &[],
    )
    .await?;
    if out.success {
        let suffix = format!("_{cp_id}");
        for refname in String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::trim)
            .filter(|l| l.ends_with(&suffix))
        {
            let _ = run_git(cwd, env, &["update-ref", "-d", refname], CP_TIMEOUT, &[]).await;
        }
    }
    Ok(())
}
