use crate::error::{HubError, HubResult};
use crate::git::{
    build_temp_snapshot_tree_in, git_failed_err, has_head_commit, is_git_repo, run_git,
    run_git_checked,
};
use crate::storage::{CheckpointRow, Database, now_ms};
use hub_adapters::LoginEnv;
use hub_proto::{Checkpoint, ErrorCode, RewindCap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use ulid::Ulid;

pub const MAX_CHECKPOINTS_PER_SESSION: usize = 50;
const CP_TIMEOUT: Duration = Duration::from_secs(30);

/// Creates a git checkpoint commit referenced under `refs/rd-agent-hub/cp/<sid>/<seq>_<id>`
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
    create_checkpoint_in(
        db,
        cwd,
        env,
        &std::env::temp_dir(),
        sid,
        turn_id,
        kind,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn create_checkpoint_in(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
    sid: &str,
    turn_id: &str,
    kind: &str,
    prune: bool,
) -> HubResult<Option<CheckpointRow>> {
    if !is_git_repo(cwd, env).await {
        return Ok(None);
    }

    let tree = build_temp_snapshot_tree_in(cwd, env, temp_dir).await?;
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

    let seq = db.next_checkpoint_seq(sid)?;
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

    if prune {
        prune_session_checkpoints(db, cwd, env, sid, None).await?;
    }

    Ok(Some(row))
}

/// Enforces the 50 user-visible checkpoints limit per session while protecting `protected_id`.
pub async fn prune_session_checkpoints(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
    protected_id: Option<&str>,
) -> HubResult<usize> {
    let evicted = db.prune_checkpoints(sid, MAX_CHECKPOINTS_PER_SESSION, protected_id)?;
    let count = evicted.len();
    for old_cp in evicted {
        let _ = delete_checkpoint_refs_for_id(cwd, env, sid, &old_cp.id).await;
    }
    Ok(count)
}

/// Restores working tree code to `target_cp`:
/// 1. Resolves git top-level directory (`--show-toplevel`) so subdirectory sessions work cleanly.
/// 2. Saves a safety checkpoint `S` first (recording the latest turn, without premature pruning).
/// 3. Deletes files added between `target_cp` and `S` using `git diff --no-renames -z --diff-filter=A`.
/// 4. Runs `git restore --source=<target_cp> --worktree -- .` in top-level (leaving `.git/index` and `HEAD` untouched).
/// 5. Prunes excess checkpoints AFTER restore while protecting `target_cp.id`.
pub async fn restore_checkpoint_code(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    sid: &str,
    target_cp: &CheckpointRow,
) -> HubResult<CheckpointRow> {
    restore_checkpoint_code_in(db, cwd, env, &std::env::temp_dir(), sid, target_cp).await
}

pub async fn restore_checkpoint_code_in(
    db: &Database,
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
    sid: &str,
    target_cp: &CheckpointRow,
) -> HubResult<CheckpointRow> {
    if !is_git_repo(cwd, env).await {
        return Err(HubError::protocol(
            ErrorCode::CheckpointUnavailable,
            "project is not a git repository",
        ));
    }

    let toplevel_str =
        run_git_checked(cwd, env, &["rev-parse", "--show-toplevel"], CP_TIMEOUT, &[]).await?;
    let toplevel = PathBuf::from(toplevel_str.trim());
    let canon_root = fs::canonicalize(&toplevel).unwrap_or_else(|_| toplevel.clone());

    let latest_turn = db
        .list_turns(sid)?
        .last()
        .map(|t| t.id.clone())
        .unwrap_or_else(|| target_cp.turn.clone());

    let safety = create_checkpoint_in(
        db,
        &canon_root,
        env,
        temp_dir,
        sid,
        &latest_turn,
        "safety",
        false,
    )
    .await?
    .ok_or_else(|| {
        HubError::protocol(
            ErrorCode::CheckpointUnavailable,
            "failed to create safety checkpoint",
        )
    })?;

    // Compute files present in safety `S` that were NOT present in checkpoint `C` and delete them.
    let added_out = run_git(
        &canon_root,
        env,
        &[
            "diff",
            "--no-renames",
            "-z",
            "--name-only",
            "--diff-filter=A",
            &target_cp.commit_sha,
            &safety.commit_sha,
            "--",
        ],
        CP_TIMEOUT,
        &[],
    )
    .await?;
    if !added_out.success {
        return Err(git_failed_err(&added_out.stderr));
    }

    for raw_path in added_out
        .stdout
        .split(|&b| b == 0)
        .filter(|p| !p.is_empty())
    {
        let rel = String::from_utf8_lossy(raw_path);
        let full = canon_root.join(rel.as_ref());
        if full.symlink_metadata().is_ok() {
            if full.is_dir() && !full.is_symlink() {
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
        &canon_root,
        env,
        &["restore", &source_arg, "--worktree", "--", "."],
        CP_TIMEOUT,
        &[],
    )
    .await?;

    // Prune after restore succeeds while protecting the restore target.
    let _ = prune_session_checkpoints(db, &canon_root, env, sid, Some(&target_cp.id)).await;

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

pub(crate) async fn delete_checkpoint_refs_for_id(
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
