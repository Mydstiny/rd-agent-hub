use crate::error::{HubError, HubResult};
use crate::git::{
    ensure_git_repo, run_git, run_git_checked, validate_git_ref, validate_git_ref_checked,
};
use crate::paths::expand_tilde;
use hub_adapters::LoginEnv;
use hub_proto::{ErrorCode, HarnessId, SessionWorktree};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;
use std::time::Duration;

const WORKTREE_TIMEOUT: Duration = Duration::from_secs(30);

/// Persisted in `sessions.worktree_json` so Hub tracks both git metadata and managed filesystem path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredWorktree {
    pub path: String,
    pub branch: String,
    pub base: String,
}

impl StoredWorktree {
    pub fn to_summary(&self) -> SessionWorktree {
        SessionWorktree {
            branch: self.branch.clone(),
            base: self.base.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeDiskUsage {
    pub path: String,
    pub bytes: u64,
}

/// Creates a managed git worktree for a session (03-hub.md section 9.1).
pub async fn create_session_worktree(
    repo_dir: &Path,
    worktree_base_dir: &str,
    harness: HarnessId,
    branch_opt: Option<&str>,
    base_opt: Option<&str>,
    env: &LoginEnv,
) -> HubResult<StoredWorktree> {
    ensure_git_repo(repo_dir, env).await?;

    let base = match base_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(b) => validate_git_ref_checked(repo_dir, env, b, false).await?,
        None => {
            let out = run_git(
                repo_dir,
                env,
                &["rev-parse", "--abbrev-ref", "HEAD"],
                WORKTREE_TIMEOUT,
                &[],
            )
            .await?;
            let b = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if out.success && !b.is_empty() && b != "HEAD" {
                validate_git_ref(&b)?
            } else {
                "HEAD".to_string()
            }
        }
    };

    let branch = match branch_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(b) => validate_branch_name(repo_dir, env, b).await?,
        None => {
            let suffix = random_alnum4();
            let h = crate::config::HubConfig::harness_key(harness);
            format!("agent/{h}-{suffix}")
        }
    };

    let repo_name = repo_dir
        .file_name()
        .and_then(|s| s.to_str())
        .map(sanitize_path_segment)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "repo".to_string());
    let branch_dir = sanitize_path_segment(&branch);
    if branch_dir.is_empty() {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git branch name",
        ));
    }
    let base_root = expand_tilde(worktree_base_dir);
    let target = base_root.join(repo_name).join(branch_dir);

    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }

    let target_str = target.to_string_lossy().into_owned();
    run_git_checked(
        repo_dir,
        env,
        &["worktree", "add", "-b", &branch, "--", &target_str, &base],
        WORKTREE_TIMEOUT,
        &[],
    )
    .await?;

    let canon = fs::canonicalize(&target).unwrap_or(target);
    Ok(StoredWorktree {
        path: canon.to_string_lossy().into_owned(),
        branch,
        base,
    })
}

/// Removes a managed git worktree while leaving its git branch intact (03-hub.md section 9.1).
/// Returns `WORKTREE_DIRTY` if uncommitted changes or unmerged commits exist and `force == false`.
pub async fn remove_session_worktree(
    repo_dir: &Path,
    wt: &StoredWorktree,
    force: bool,
    env: &LoginEnv,
) -> HubResult<()> {
    let wt_path = Path::new(&wt.path);
    if !wt_path.exists() {
        let _ = run_git(repo_dir, env, &["worktree", "prune"], WORKTREE_TIMEOUT, &[]).await;
        return Ok(());
    }

    if !force {
        let status = run_git_checked(
            wt_path,
            env,
            &["status", "--porcelain"],
            WORKTREE_TIMEOUT,
            &[],
        )
        .await?;
        if !status.trim().is_empty() {
            return Err(HubError::protocol(
                ErrorCode::WorktreeDirty,
                "worktree has uncommitted changes; pass force=true to remove",
            ));
        }

        if validate_git_ref(&wt.base).is_err() || validate_git_ref(&wt.branch).is_err() {
            return Err(HubError::protocol(
                ErrorCode::WorktreeDirty,
                "invalid worktree ref metadata; pass force=true to remove",
            ));
        }

        let range = format!("{}..{}", wt.base, wt.branch);
        let log_out = run_git(
            repo_dir,
            env,
            &["log", "--oneline", &range, "--"],
            WORKTREE_TIMEOUT,
            &[],
        )
        .await?;
        // Fail closed: if `git log` fails, we cannot prove commits are merged into base.
        if !log_out.success {
            return Err(HubError::protocol_with_data(
                ErrorCode::WorktreeDirty,
                "unable to verify unmerged commits in worktree; pass force=true to remove",
                serde_json::json!({ "detail": log_out.stderr.trim() }),
            ));
        }
        if !String::from_utf8_lossy(&log_out.stdout).trim().is_empty() {
            return Err(HubError::protocol(
                ErrorCode::WorktreeDirty,
                "worktree branch has unmerged commits; pass force=true to remove",
            ));
        }
    }

    let mut args = vec!["worktree", "remove"];
    if force {
        args.push("--force");
    }
    args.push("--");
    args.push(&wt.path);
    run_git_checked(repo_dir, env, &args, WORKTREE_TIMEOUT, &[]).await?;
    Ok(())
}

/// Deletes the branch of a worktree that [`remove_session_worktree`] just removed without `force`: that
/// proved the branch holds nothing `base` does not have.
pub async fn delete_unused_branch(repo_dir: &Path, wt: &StoredWorktree, env: &LoginEnv) {
    let _ = run_git(
        repo_dir,
        env,
        &["branch", "-D", "--", &wt.branch],
        WORKTREE_TIMEOUT,
        &[],
    )
    .await;
}

/// Lists managed worktrees under `worktree_base_dir` along with their recursive disk usage.
pub fn list_managed_worktrees(worktree_base_dir: &str) -> Vec<WorktreeDiskUsage> {
    let root = expand_tilde(worktree_base_dir);
    let Ok(repos) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for repo_entry in repos.flatten() {
        let repo_path = repo_entry.path();
        if !repo_path.is_dir() {
            continue;
        }
        let Ok(branches) = fs::read_dir(&repo_path) else {
            continue;
        };
        for branch_entry in branches.flatten() {
            let wt_path = branch_entry.path();
            if wt_path.is_dir() {
                let bytes = dir_size_bytes(&wt_path);
                out.push(WorktreeDiskUsage {
                    path: wt_path.to_string_lossy().into_owned(),
                    bytes,
                });
            }
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        let Ok(meta) = fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            total = total.saturating_add(dir_size_bytes(&p));
        } else {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn random_alnum4() -> String {
    const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::thread_rng();
    (0..4)
        .map(|_| {
            let idx = rng.gen_range(0..CHARS.len());
            CHARS[idx] as char
        })
        .collect()
}

async fn validate_branch_name(repo_dir: &Path, env: &LoginEnv, branch: &str) -> HubResult<String> {
    if branch.len() > 100 || branch.eq_ignore_ascii_case("HEAD") {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git branch name",
        ));
    }
    let validated = validate_git_ref_checked(repo_dir, env, branch, true).await?;
    if sanitize_path_segment(&validated).is_empty() {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git branch name",
        ));
    }
    Ok(validated)
}

fn sanitize_path_segment(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect::<String>()
        .trim_matches('.')
        .to_string()
}
