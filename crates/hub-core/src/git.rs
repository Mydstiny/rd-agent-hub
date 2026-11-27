use crate::blobs::BlobStore;
use crate::error::{HubError, HubResult};
use crate::paths::{resolve_within_roots, write_private_file};
use crate::pki::sha256_hex;
use crate::probe::locate_binary;
use crate::storage::{BlobRow, Database, now_ms};
use crate::worktree::StoredWorktree;
use hub_adapters::LoginEnv;
use hub_proto::{
    BlobRef, ErrorCode, GitCommitResult, GitDiffFile, GitDiffResult, GitDraftResult, GitFile,
    GitPr, GitPrResult, GitState, GitStateResult, GitWorktree, MAX_DIFF_BYTES, ProjectGit,
    SessionChange,
};
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use ulid::Ulid;

const GIT_DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const GIT_PUSH_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_STDERR_DETAIL_CHARS: usize = 500;

pub struct GitOutput {
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: String,
}

/// Executes the host `git` binary with `-c core.quotepath=off`, `GIT_TERMINAL_PROMPT=0`,
/// and `LC_ALL=C` (03-hub.md section 9).
pub async fn run_git(
    cwd: &Path,
    env: &LoginEnv,
    args: &[&str],
    timeout: Duration,
    extra_env: &[(&str, &str)],
) -> HubResult<GitOutput> {
    let mut cmd = Command::new("git");
    cmd.arg("-c")
        .arg("core.quotepath=off")
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let has_env = env.get("PATH").is_some();
    if has_env {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    cmd.env("GIT_TERMINAL_PROMPT", "0");
    cmd.env("LC_ALL", "C");
    for (k, v) in extra_env {
        cmd.env(k, v);
    }

    let output = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| {
            HubError::protocol_with_data(
                ErrorCode::GitFailed,
                "git command timed out",
                json!({ "detail": "git command timed out" }),
            )
        })?
        .map_err(|e| {
            HubError::protocol_with_data(
                ErrorCode::GitFailed,
                format!("failed to spawn git: {e}"),
                json!({ "detail": truncate_detail(&e.to_string()) }),
            )
        })?;

    Ok(GitOutput {
        success: output.status.success(),
        stdout: output.stdout,
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

pub async fn run_git_checked(
    cwd: &Path,
    env: &LoginEnv,
    args: &[&str],
    timeout: Duration,
    extra_env: &[(&str, &str)],
) -> HubResult<String> {
    let out = run_git(cwd, env, args, timeout, extra_env).await?;
    if !out.success {
        return Err(git_failed_err(&out.stderr));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub fn git_failed_err(stderr: &str) -> HubError {
    HubError::protocol_with_data(
        ErrorCode::GitFailed,
        "git command failed",
        json!({ "detail": truncate_detail(stderr.trim()) }),
    )
}

fn truncate_detail(s: &str) -> String {
    if s.chars().count() <= MAX_STDERR_DETAIL_CHARS {
        s.to_string()
    } else {
        s.chars().take(MAX_STDERR_DETAIL_CHARS).collect()
    }
}

pub async fn is_git_repo(cwd: &Path, env: &LoginEnv) -> bool {
    if !cwd.is_dir() {
        return false;
    }
    run_git(
        cwd,
        env,
        &["rev-parse", "--is-inside-work-tree"],
        Duration::from_secs(5),
        &[],
    )
    .await
    .is_ok_and(|o| o.success && String::from_utf8_lossy(&o.stdout).trim() == "true")
}

pub async fn ensure_git_repo(cwd: &Path, env: &LoginEnv) -> HubResult<()> {
    if !is_git_repo(cwd, env).await {
        return Err(HubError::protocol(
            ErrorCode::NotARepo,
            "directory is not inside a git repository",
        ));
    }
    Ok(())
}

pub async fn has_head_commit(cwd: &Path, env: &LoginEnv) -> bool {
    run_git(
        cwd,
        env,
        &["rev-parse", "--verify", "HEAD"],
        Duration::from_secs(5),
        &[],
    )
    .await
    .is_ok_and(|o| o.success)
}

/// Passive git summary (`branch`, `dirty`) for `project.list`.
pub async fn probe_project_git(cwd: &Path, env: &LoginEnv) -> Option<ProjectGit> {
    if !is_git_repo(cwd, env).await {
        return None;
    }
    let branch_out = run_git(
        cwd,
        env,
        &["rev-parse", "--abbrev-ref", "HEAD"],
        Duration::from_secs(5),
        &[],
    )
    .await
    .ok()?;
    let branch = if branch_out.success {
        String::from_utf8_lossy(&branch_out.stdout)
            .trim()
            .to_string()
    } else {
        "HEAD".to_string()
    };
    let status_out = run_git(
        cwd,
        env,
        &["status", "--porcelain"],
        Duration::from_secs(5),
        &[],
    )
    .await
    .ok()?;
    let dirty = !String::from_utf8_lossy(&status_out.stdout)
        .trim()
        .is_empty();
    Some(ProjectGit { branch, dirty })
}

struct TempIndexGuard {
    path: PathBuf,
}

impl TempIndexGuard {
    fn new_in(temp_dir: &Path) -> HubResult<Self> {
        let _ = crate::paths::create_private_dir(temp_dir);
        let p = temp_dir.join(format!("rdhub-idx-{}", Ulid::new()));
        Ok(Self { path: p })
    }
}

impl Drop for TempIndexGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Builds a git tree OID capturing the full working directory (including untracked files,
/// respecting `.gitignore`) using an isolated temporary `GIT_INDEX_FILE` inside `temp_dir`.
/// NEVER touches the user's real `.git/index` or `HEAD` (03-hub.md section 9.4).
pub async fn build_temp_snapshot_tree_in(
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
) -> HubResult<String> {
    ensure_git_repo(cwd, env).await?;
    let guard = TempIndexGuard::new_in(temp_dir)?;
    let idx_str = guard.path.to_string_lossy().into_owned();
    let extra = [("GIT_INDEX_FILE", idx_str.as_str())];

    if has_head_commit(cwd, env).await {
        run_git_checked(
            cwd,
            env,
            &["read-tree", "HEAD"],
            GIT_DEFAULT_TIMEOUT,
            &extra,
        )
        .await?;
    }
    run_git_checked(cwd, env, &["add", "-A"], GIT_DEFAULT_TIMEOUT, &extra).await?;
    let tree = run_git_checked(cwd, env, &["write-tree"], GIT_DEFAULT_TIMEOUT, &extra).await?;
    Ok(tree.trim().to_string())
}

pub async fn build_temp_snapshot_tree(cwd: &Path, env: &LoginEnv) -> HubResult<String> {
    build_temp_snapshot_tree_in(cwd, env, &std::env::temp_dir()).await
}

/// Collects complete `GitState` for a session's working directory.
pub async fn collect_git_state(
    cwd: &Path,
    env: &LoginEnv,
    stored_worktree: Option<&StoredWorktree>,
) -> HubResult<GitState> {
    ensure_git_repo(cwd, env).await?;

    let branch_out = run_git(
        cwd,
        env,
        &["rev-parse", "--abbrev-ref", "HEAD"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let branch = if branch_out.success {
        String::from_utf8_lossy(&branch_out.stdout)
            .trim()
            .to_string()
    } else {
        // Unborn HEAD (no commits yet): read symbolic-ref
        let sym = run_git(
            cwd,
            env,
            &["symbolic-ref", "--short", "HEAD"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        )
        .await?;
        let s = String::from_utf8_lossy(&sym.stdout).trim().to_string();
        if s.is_empty() { "HEAD".to_string() } else { s }
    };

    let upstream_out = run_git(
        cwd,
        env,
        &["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let upstream = if upstream_out.success {
        let s = String::from_utf8_lossy(&upstream_out.stdout)
            .trim()
            .to_string();
        if s.is_empty() { None } else { Some(s) }
    } else {
        None
    };

    let (ahead, behind) = if let Some(ref up) = upstream
        && validate_git_ref(up).is_ok()
    {
        let range = format!("{up}...HEAD");
        let lr = run_git(
            cwd,
            env,
            &["rev-list", "--left-right", "--count", &range, "--"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        )
        .await?;
        if lr.success {
            let text = String::from_utf8_lossy(&lr.stdout);
            let mut parts = text.split_whitespace();
            let b = parts
                .next()
                .and_then(|x| x.parse::<u32>().ok())
                .unwrap_or(0);
            let a = parts
                .next()
                .and_then(|x| x.parse::<u32>().ok())
                .unwrap_or(0);
            (a, b)
        } else {
            (0, 0)
        }
    } else {
        (0, 0)
    };

    let remote_out = run_git(cwd, env, &["remote"], GIT_DEFAULT_TIMEOUT, &[]).await?;
    let remote = if remote_out.success {
        let remotes: Vec<String> = String::from_utf8_lossy(&remote_out.stdout)
            .lines()
            .map(|l| l.trim().to_string())
            .filter(|l| !l.is_empty())
            .collect();
        if remotes.iter().any(|r| r == "origin") {
            Some("origin".to_string())
        } else {
            remotes.into_iter().next()
        }
    } else {
        None
    };

    let base = stored_worktree
        .map(|w| w.base.clone())
        .or_else(|| upstream.clone());
    let worktree = stored_worktree.map(|w| GitWorktree {
        path: w.path.clone(),
        managed: true,
    });

    let files = collect_working_files(cwd, env).await?;

    Ok(GitState {
        branch,
        base,
        ahead,
        behind,
        remote,
        worktree,
        files,
        pr: None,
    })
}

async fn collect_working_files(cwd: &Path, env: &LoginEnv) -> HubResult<Vec<GitFile>> {
    let mut files = Vec::new();
    let has_head = has_head_commit(cwd, env).await;

    // 1. Staged changes (supports both normal HEAD and unborn HEAD via empty tree)
    let staged_args_numstat: &[&str] = if has_head {
        &["diff", "--cached", "--numstat"]
    } else {
        &[
            "diff",
            "--cached",
            "--numstat",
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
        ]
    };
    let staged_args_status: &[&str] = if has_head {
        &["diff", "--cached", "--name-status"]
    } else {
        &[
            "diff",
            "--cached",
            "--name-status",
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
        ]
    };
    let staged_numstat = run_git(cwd, env, staged_args_numstat, GIT_DEFAULT_TIMEOUT, &[]).await?;
    let staged_status = run_git(cwd, env, staged_args_status, GIT_DEFAULT_TIMEOUT, &[]).await?;
    if staged_numstat.success && staged_status.success {
        for df in merge_numstat_and_status(
            &String::from_utf8_lossy(&staged_numstat.stdout),
            &String::from_utf8_lossy(&staged_status.stdout),
        ) {
            files.push(GitFile {
                path: df.path,
                op: df.op,
                added: df.added,
                removed: df.removed,
                staged: true,
            });
        }
    }

    // 2. Unstaged tracked changes
    let unstaged_numstat =
        run_git(cwd, env, &["diff", "--numstat"], GIT_DEFAULT_TIMEOUT, &[]).await?;
    let unstaged_status = run_git(
        cwd,
        env,
        &["diff", "--name-status"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if unstaged_numstat.success && unstaged_status.success {
        for df in merge_numstat_and_status(
            &String::from_utf8_lossy(&unstaged_numstat.stdout),
            &String::from_utf8_lossy(&unstaged_status.stdout),
        ) {
            files.push(GitFile {
                path: df.path,
                op: df.op,
                added: df.added,
                removed: df.removed,
                staged: false,
            });
        }
    }

    // 3. Untracked files (respecting .gitignore)
    let untracked_out = run_git(
        cwd,
        env,
        &["ls-files", "--others", "--exclude-standard"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if untracked_out.success {
        for rel in String::from_utf8_lossy(&untracked_out.stdout)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
        {
            let full = cwd.join(rel);
            let added = count_text_lines_if_small(&full);
            files.push(GitFile {
                path: rel.to_string(),
                op: "create".to_string(),
                added,
                removed: 0,
                staged: false,
            });
        }
    }

    Ok(files)
}

fn count_text_lines_if_small(path: &Path) -> u32 {
    const MAX_UNTRACKED_COUNT_BYTES: u64 = 2 * 1024 * 1024;
    let Ok(meta) = fs::metadata(path) else {
        return 0;
    };
    if !meta.is_file() || meta.len() > MAX_UNTRACKED_COUNT_BYTES {
        return 0;
    }
    let Ok(bytes) = fs::read(path) else {
        return 0;
    };
    if bytes.iter().take(8192).any(|&b| b == 0) {
        return 0;
    }
    bytes.iter().filter(|&&b| b == b'\n').count() as u32
        + u32::from(!bytes.is_empty() && !bytes.ends_with(b"\n"))
}

pub fn compute_session_change(git: &GitState) -> Option<SessionChange> {
    if git.files.is_empty() {
        return None;
    }
    let unique: HashSet<&str> = git.files.iter().map(|f| f.path.as_str()).collect();
    let added: u32 = git.files.iter().map(|f| f.added).sum();
    let removed: u32 = git.files.iter().map(|f| f.removed).sum();
    Some(SessionChange {
        files: unique.len() as u32,
        added,
        removed,
    })
}

pub async fn changed_rel_paths(cwd: &Path, env: &LoginEnv) -> HashSet<String> {
    if !is_git_repo(cwd, env).await {
        return HashSet::new();
    }
    match collect_working_files(cwd, env).await {
        Ok(list) => list.into_iter().map(|f| f.path).collect(),
        Err(_) => HashSet::new(),
    }
}

/// Computes diff between `base_ref` and `target_ref` (both can be commit SHAs or tree OIDs).
/// When `path_opt` is set, stores the `-U3` unified patch (capped at 2 MiB) in `BlobStore`.
pub async fn compute_diff_between_refs(
    cwd: &Path,
    env: &LoginEnv,
    base_ref: &str,
    target_ref: &str,
    path_opt: Option<&str>,
    blobs: &BlobStore,
    db: &Database,
) -> HubResult<GitDiffResult> {
    validate_git_ref(base_ref)?;
    validate_git_ref(target_ref)?;
    let numstat = run_git_checked(
        cwd,
        env,
        &["diff", "--numstat", base_ref, target_ref, "--"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let name_status = run_git_checked(
        cwd,
        env,
        &["diff", "--name-status", base_ref, target_ref, "--"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let files = merge_numstat_and_status(&numstat, &name_status);

    let mut truncated = false;
    let patch = if let Some(rel_path) = path_opt {
        validate_relative_repo_path(cwd, rel_path)?;
        let is_binary = files
            .iter()
            .find(|f| f.path == rel_path)
            .is_some_and(|f| f.binary);
        if is_binary {
            None
        } else {
            let out = run_git(
                cwd,
                env,
                &["diff", "-U3", base_ref, target_ref, "--", rel_path],
                GIT_DEFAULT_TIMEOUT,
                &[("GIT_LITERAL_PATHSPECS", "1")],
            )
            .await?;
            if !out.success {
                return Err(git_failed_err(&out.stderr));
            }
            let mut patch_bytes = out.stdout;
            if patch_bytes.len() > MAX_DIFF_BYTES {
                truncated = true;
                let marker = b"\n... [diff truncated at 2 MiB]\n";
                let keep = MAX_DIFF_BYTES.saturating_sub(marker.len());
                patch_bytes.truncate(keep);
                patch_bytes.extend_from_slice(marker);
            }
            let blob_ref = store_internal_blob(
                blobs,
                db,
                &patch_bytes,
                "text/x-diff",
                Some(format!("{rel_path}.diff")),
            )?;
            Some(blob_ref)
        }
    } else {
        None
    };

    Ok(GitDiffResult {
        files,
        patch,
        truncated,
    })
}

/// Computes `DiffScope::Branch` merge-base ref against explicit base or common default branch.
pub async fn resolve_branch_merge_base(
    cwd: &Path,
    env: &LoginEnv,
    preferred_base: Option<&str>,
) -> HubResult<String> {
    ensure_git_repo(cwd, env).await?;
    let mut candidates = Vec::new();
    if let Some(b) = preferred_base {
        candidates.push(validate_git_ref(b)?);
    }
    candidates.push("origin/main".to_string());
    candidates.push("main".to_string());
    candidates.push("origin/master".to_string());
    candidates.push("master".to_string());

    for cand in candidates {
        let out = run_git(
            cwd,
            env,
            &["merge-base", &cand, "HEAD"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        )
        .await?;
        if out.success {
            let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !sha.is_empty() {
                return Ok(sha);
            }
        }
    }

    // Fallback to initial root commit or HEAD
    let root = run_git(
        cwd,
        env,
        &["rev-list", "--max-parents=0", "HEAD"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if root.success {
        let sha = String::from_utf8_lossy(&root.stdout)
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if !sha.is_empty() {
            return Ok(sha);
        }
    }
    Ok("HEAD".to_string())
}

const GIT_DRAFT_PROMPT: &str = include_str!("git/draft_prompt.txt");
const MAX_DRAFT_DIFF_BYTES: usize = 60 * 1024;

/// Builds a bounded prompt for `git.draft` (uncommitted diff capped at 60 KiB + recent 10 commit subjects).
/// Returns `Ok(None)` when the working tree has no uncommitted changes.
pub async fn build_git_draft_prompt_in(
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
) -> HubResult<Option<String>> {
    ensure_git_repo(cwd, env).await?;
    let tree = build_temp_snapshot_tree_in(cwd, env, temp_dir).await?;
    let empty_tree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
    let has_head = has_head_commit(cwd, env).await;
    let base = if has_head { "HEAD" } else { empty_tree };

    let diff_out = run_git(
        cwd,
        env,
        &["diff", "--no-color", "-U3", base, &tree, "--"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if !diff_out.success {
        return Err(git_failed_err(&diff_out.stderr));
    }
    if diff_out.stdout.is_empty() {
        return Ok(None);
    }

    let diff_truncated = diff_out.stdout.len() > MAX_DRAFT_DIFF_BYTES;
    let diff_slice = if diff_truncated {
        &diff_out.stdout[..MAX_DRAFT_DIFF_BYTES]
    } else {
        &diff_out.stdout
    };
    let diff_text = String::from_utf8_lossy(diff_slice);

    let recent_commits = if has_head {
        run_git(
            cwd,
            env,
            &["log", "-n", "10", "--pretty=format:%s"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        )
        .await
        .ok()
        .filter(|o| o.success)
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
    } else {
        None
    };

    let mut prompt = String::from(GIT_DRAFT_PROMPT.trim());
    if let Some(commits) = recent_commits {
        prompt.push_str("\n\nRecent commits:\n");
        prompt.push_str(&commits);
    }
    prompt.push_str("\n\nUncommitted diff:\n");
    prompt.push_str(&diff_text);
    if diff_truncated {
        prompt.push_str("\n... [diff truncated at 60 KiB]\n");
    }
    Ok(Some(prompt))
}

/// Cleans a raw oneshot commit message (strips optional markdown fences and clamps first line <= 72 chars).
pub fn sanitize_oneshot_commit_message(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let unfenced = if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest.split_once('\n').map(|(_, b)| b).unwrap_or(rest);
        after_lang
            .trim()
            .strip_suffix("```")
            .unwrap_or(after_lang)
            .trim()
    } else {
        trimmed
    };
    if unfenced.is_empty() {
        return None;
    }
    let mut lines = unfenced.lines();
    let first = truncate_chars(lines.next()?.trim(), 72);
    if first.is_empty() {
        return None;
    }
    let mut out = vec![first];
    for line in lines {
        out.push(line.trim_end().to_string());
    }
    while out.last().is_some_and(|l| l.is_empty()) {
        out.pop();
    }
    Some(out.join("\n"))
}

/// Pure local heuristic commit message drafter (fallback when oneshot is unavailable or fails).
pub async fn draft_commit_message(cwd: &Path, env: &LoginEnv) -> HubResult<GitDraftResult> {
    draft_commit_message_in(cwd, env, &std::env::temp_dir()).await
}

pub async fn draft_commit_message_in(
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
) -> HubResult<GitDraftResult> {
    ensure_git_repo(cwd, env).await?;
    let tree = build_temp_snapshot_tree_in(cwd, env, temp_dir).await?;
    let empty_tree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
    let base = if has_head_commit(cwd, env).await {
        "HEAD"
    } else {
        empty_tree
    };
    let numstat = run_git_checked(
        cwd,
        env,
        &["diff", "--numstat", base, &tree, "--"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let status = run_git_checked(
        cwd,
        env,
        &["diff", "--name-status", base, &tree, "--"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    let files = merge_numstat_and_status(&numstat, &status);

    if files.is_empty() {
        return Ok(GitDraftResult {
            message: "Update files".to_string(),
            fallback: Some(true),
        });
    }

    let subject = if files.len() == 1 {
        let f = &files[0];
        let verb = match f.op.as_str() {
            "create" => "Add",
            "delete" => "Remove",
            "rename" => "Rename",
            _ => "Update",
        };
        truncate_chars(&format!("{verb} {}", f.path), 72)
    } else {
        let common_dir = common_top_dir(&files);
        match common_dir {
            Some(dir) => truncate_chars(&format!("Update {} files in {dir}", files.len()), 72),
            None => format!("Update {} files", files.len()),
        }
    };

    let mut lines = vec![subject, String::new()];
    for f in files.iter().take(12) {
        lines.push(format!(
            "- {} {} (+{}/-{})",
            f.op, f.path, f.added, f.removed
        ));
    }
    if files.len() > 12 {
        lines.push(format!("- ... and {} more file(s)", files.len() - 12));
    }

    Ok(GitDraftResult {
        message: lines.join("\n"),
        fallback: Some(true),
    })
}

fn common_top_dir(files: &[GitDiffFile]) -> Option<String> {
    let mut first_dir: Option<&str> = None;
    for f in files {
        let dir = f.path.split('/').next()?;
        if !f.path.contains('/') {
            return None;
        }
        match first_dir {
            None => first_dir = Some(dir),
            Some(d) if d != dir => return None,
            _ => {}
        }
    }
    first_dir.map(ToString::to_string)
}

/// Stages requested paths (or `-A`) and commits using the user's native git config & hooks.
pub async fn git_commit(
    cwd: &Path,
    env: &LoginEnv,
    message: &str,
    paths: Option<&[String]>,
    stored_worktree: Option<&StoredWorktree>,
) -> HubResult<GitCommitResult> {
    ensure_git_repo(cwd, env).await?;
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return Err(HubError::protocol_with_data(
            ErrorCode::BadRequest,
            "commit message cannot be empty",
            json!({ "field": "message" }),
        ));
    }

    if let Some(list) = paths
        && !list.is_empty()
    {
        for rel in list {
            validate_relative_repo_path(cwd, rel)?;
        }
        let mut args = vec!["add", "--"];
        let refs: Vec<&str> = list.iter().map(String::as_str).collect();
        args.extend(refs);
        run_git_checked(
            cwd,
            env,
            &args,
            GIT_DEFAULT_TIMEOUT,
            &[("GIT_LITERAL_PATHSPECS", "1")],
        )
        .await?;
    } else {
        run_git_checked(cwd, env, &["add", "-A"], GIT_DEFAULT_TIMEOUT, &[]).await?;
    }

    // Verify there is something staged to commit
    let diff_cached = run_git(
        cwd,
        env,
        &["diff", "--cached", "--quiet"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if diff_cached.success {
        return Err(HubError::protocol_with_data(
            ErrorCode::GitFailed,
            "nothing to commit",
            json!({ "detail": "nothing to commit", "reason": "nothing_to_commit" }),
        ));
    }

    let message_arg = format!("--message={trimmed}");
    let commit_out = run_git(
        cwd,
        env,
        &["commit", &message_arg],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if !commit_out.success {
        return Err(git_failed_err(&commit_out.stderr));
    }

    let commit = run_git_checked(cwd, env, &["rev-parse", "HEAD"], GIT_DEFAULT_TIMEOUT, &[])
        .await?
        .trim()
        .to_string();
    let git = collect_git_state(cwd, env, stored_worktree).await?;
    Ok(GitCommitResult { commit, git })
}

/// Pushes current branch to remote (`origin` or first configured remote).
pub async fn git_push(
    cwd: &Path,
    env: &LoginEnv,
    stored_worktree: Option<&StoredWorktree>,
) -> HubResult<GitStateResult> {
    ensure_git_repo(cwd, env).await?;
    let state = collect_git_state(cwd, env, stored_worktree).await?;
    let Some(remote) = state.remote.clone() else {
        return Err(HubError::protocol(
            ErrorCode::NoRemote,
            "repository has no configured remote",
        ));
    };

    let remote = validate_git_remote(&remote)?;
    let branch = validate_git_ref(&state.branch)?;
    let out = run_git(
        cwd,
        env,
        &["push", "-u", "--", &remote, &branch],
        GIT_PUSH_TIMEOUT,
        &[],
    )
    .await?;
    if !out.success {
        let lower = out.stderr.to_ascii_lowercase();
        if lower.contains("rejected")
            || lower.contains("non-fast-forward")
            || lower.contains("fetch first")
        {
            return Err(HubError::protocol_with_data(
                ErrorCode::PushRejected,
                "push rejected by remote",
                json!({ "detail": truncate_detail(out.stderr.trim()) }),
            ));
        }
        return Err(git_failed_err(&out.stderr));
    }

    let refreshed = collect_git_state(cwd, env, stored_worktree).await?;
    Ok(GitStateResult { git: refreshed })
}

/// Creates a PR via `gh` when authenticated, or returns the GitHub/Gitee compare web URL fallback.
pub async fn git_pr(
    cwd: &Path,
    env: &LoginEnv,
    title: &str,
    body: Option<&str>,
    base: Option<&str>,
    stored_worktree: Option<&StoredWorktree>,
) -> HubResult<GitPrResult> {
    ensure_git_repo(cwd, env).await?;
    if title.trim().is_empty() {
        return Err(HubError::protocol_with_data(
            ErrorCode::BadRequest,
            "PR title cannot be empty",
            json!({ "field": "title" }),
        ));
    }

    let validated_base = match base.map(str::trim).filter(|s| !s.is_empty()) {
        Some(b) => Some(validate_git_ref(b)?),
        None => None,
    };
    let state = collect_git_state(cwd, env, stored_worktree).await?;
    let Some(remote_raw) = state.remote.clone() else {
        return Err(HubError::protocol(
            ErrorCode::NoRemote,
            "repository has no configured remote",
        ));
    };
    let remote = validate_git_remote(&remote_raw)?;
    let branch = validate_git_ref(&state.branch)?;
    let remote_url = run_git_checked(
        cwd,
        env,
        &["remote", "get-url", "--", &remote],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?
    .trim()
    .to_string();

    // Check if `gh` is available AND authenticated; only invoke `gh pr create` for GitHub remotes.
    if let Some(gh_exe) = locate_binary("gh", None, env)
        && parse_github_owner_repo(&remote_url).is_some()
        && check_gh_auth(&gh_exe, cwd, env).await
    {
        let mut cmd = Command::new(&gh_exe);
        cmd.arg("pr")
            .arg("create")
            .arg(format!("--title={}", title.trim()))
            .arg(format!("--body={}", body.unwrap_or("")))
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(ref b) = validated_base {
            cmd.arg(format!("--base={b}"));
        }
        if env.get("PATH").is_some() {
            cmd.env_clear();
            for (k, v) in env.iter() {
                cmd.env(k, v);
            }
        }
        match tokio::time::timeout(GIT_DEFAULT_TIMEOUT, cmd.output()).await {
            Ok(Ok(out)) if out.status.success() => {
                let pr_url = String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .rev()
                    .find(|l| l.starts_with("http"))
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let number = pr_url
                    .rsplit('/')
                    .next()
                    .and_then(|s| s.parse::<u32>().ok())
                    .unwrap_or(0);
                return Ok(GitPrResult {
                    pr: Some(GitPr {
                        number,
                        url: pr_url,
                        title: title.trim().to_string(),
                        state: "open".to_string(),
                        checks: None,
                    }),
                    url: None,
                });
            }
            Ok(Ok(out)) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                let msg = if stderr.trim().is_empty() {
                    String::from_utf8_lossy(&out.stdout).into_owned()
                } else {
                    stderr.into_owned()
                };
                return Err(git_failed_err(&msg));
            }
            Ok(Err(e)) => {
                return Err(git_failed_err(&format!("failed to invoke gh: {e}")));
            }
            Err(_) => {
                return Err(git_failed_err("gh pr create timed out"));
            }
        }
    }

    // Fallback to web compare URL for GitHub or Gitee (03-hub.md section 9.3)
    if let Some((owner, repo)) = parse_github_owner_repo(&remote_url) {
        let base_branch = validated_base.as_deref().unwrap_or("main");
        let url = format!(
            "https://github.com/{}/{}/compare/{}...{}?expand=1",
            percent_encode_url_segment(&owner),
            percent_encode_url_segment(&repo),
            percent_encode_git_ref_url_path(base_branch),
            percent_encode_git_ref_url_path(&branch),
        );
        return Ok(GitPrResult {
            pr: None,
            url: Some(url),
        });
    }
    if let Some((owner, repo)) = parse_gitee_owner_repo(&remote_url) {
        let url = format!(
            "https://gitee.com/{}/{}/pull/new/{}",
            percent_encode_url_segment(&owner),
            percent_encode_url_segment(&repo),
            percent_encode_git_ref_url_path(&branch),
        );
        return Ok(GitPrResult {
            pr: None,
            url: Some(url),
        });
    }

    Err(HubError::protocol_with_data(
        ErrorCode::CapabilityUnavailable,
        "unsupported git hosting platform for PR creation",
        json!({ "cap": "git.pr" }),
    ))
}

async fn check_gh_auth(gh_exe: &Path, cwd: &Path, env: &LoginEnv) -> bool {
    let mut cmd = Command::new(gh_exe);
    cmd.args(["auth", "status"])
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if env.get("PATH").is_some() {
        cmd.env_clear();
        for (k, v) in env.iter() {
            cmd.env(k, v);
        }
    }
    tokio::time::timeout(Duration::from_secs(5), cmd.status())
        .await
        .ok()
        .and_then(|r| r.ok())
        .is_some_and(|s| s.success())
}

pub fn parse_github_owner_repo(remote_url: &str) -> Option<(String, String)> {
    parse_host_owner_repo(remote_url, "github.com")
}

pub fn parse_gitee_owner_repo(remote_url: &str) -> Option<(String, String)> {
    parse_host_owner_repo(remote_url, "gitee.com")
}

fn parse_host_owner_repo(remote_url: &str, host: &str) -> Option<(String, String)> {
    let s = remote_url
        .trim()
        .trim_end_matches('/')
        .trim_end_matches(".git");
    let rest = if let Some(r) = s.strip_prefix(&format!("git@{host}:")) {
        r
    } else if let Some(r) = s.strip_prefix(&format!("https://{host}/")) {
        r
    } else if let Some(r) = s.strip_prefix(&format!("http://{host}/")) {
        r
    } else {
        s.strip_prefix(&format!("ssh://git@{host}/"))?
    };
    let mut parts = rest.split('/');
    let owner = parts.next()?.trim();
    let repo = parts.next()?.trim();
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some((owner.to_string(), repo.to_string()))
}

/// Strictly validates a git ref / revision name (branch, base ref, commit OID, `HEAD`, `origin/main`).
/// Rejects leading `-`, `.`, `..`, `@{`, control chars, whitespace, git ref special chars,
/// and invalid component prefixes/suffixes (`.` / `.lock`).
pub fn validate_git_ref(raw: &str) -> HubResult<String> {
    if raw.is_empty() || raw.len() > 200 {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git ref name",
        ));
    }
    if raw == "@"
        || raw.starts_with('-')
        || raw.starts_with('.')
        || raw.starts_with('/')
        || raw.ends_with('/')
        || raw.ends_with('.')
        || raw.ends_with(".lock")
        || raw.contains("..")
        || raw.contains("//")
        || raw.contains("@{")
    {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git ref name",
        ));
    }
    if raw.chars().any(|c| {
        c.is_ascii_control()
            || c.is_whitespace()
            || matches!(c, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
    }) {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git ref name",
        ));
    }
    for part in raw.split('/') {
        if part.is_empty()
            || part == "."
            || part == ".."
            || part.starts_with('.')
            || part.ends_with(".lock")
        {
            return Err(HubError::protocol(
                ErrorCode::BadRequest,
                "invalid git ref name",
            ));
        }
    }
    Ok(raw.to_string())
}

/// Validates a git ref lexically AND via `git check-ref-format`.
pub async fn validate_git_ref_checked(
    cwd: &Path,
    env: &LoginEnv,
    raw: &str,
    as_branch: bool,
) -> HubResult<String> {
    let valid = validate_git_ref(raw)?;
    let args: [&str; 3] = if as_branch {
        ["check-ref-format", "--branch", &valid]
    } else {
        ["check-ref-format", "--allow-onelevel", &valid]
    };
    let out = run_git(cwd, env, &args, Duration::from_secs(5), &[]).await?;
    if !out.success {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git ref format",
        ));
    }
    Ok(valid)
}

/// Strictly validates a git remote name (rejects leading `-`, whitespace, control chars, separators).
pub fn validate_git_remote(raw: &str) -> HubResult<String> {
    if raw.is_empty()
        || raw.len() > 128
        || raw.starts_with('-')
        || raw.contains("..")
        || raw.chars().any(|c| {
            c.is_ascii_control()
                || c.is_whitespace()
                || matches!(c, '/' | '\\' | ':' | '?' | '*' | '[')
        })
    {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "invalid git remote name",
        ));
    }
    Ok(raw.to_string())
}

pub fn percent_encode_url_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn percent_encode_git_ref_url_path(s: &str) -> String {
    s.split('/')
        .map(percent_encode_url_segment)
        .collect::<Vec<_>>()
        .join("/")
}

pub fn validate_relative_repo_path(repo_root: &Path, rel: &str) -> HubResult<()> {
    if rel.is_empty() || rel.contains('\0') || rel.starts_with(':') {
        return Err(HubError::protocol(ErrorCode::BadRequest, "invalid path"));
    }
    let p = Path::new(rel);
    if p.is_absolute()
        || p.components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(HubError::protocol(
            ErrorCode::PathOutsideRoot,
            "path escapes repository root",
        ));
    }
    // If file currently exists on disk, also ensure symlink target doesn't escape repo_root.
    let full = repo_root.join(p);
    if full.exists() {
        let _ = resolve_within_roots(&[repo_root.to_path_buf()], repo_root, rel)?;
    }
    Ok(())
}

pub fn store_internal_blob(
    blobs: &BlobStore,
    db: &Database,
    bytes: &[u8],
    mime: &str,
    name: Option<String>,
) -> HubResult<BlobRef> {
    let sha = sha256_hex(bytes);
    let target = blobs.blob_path(&sha);
    if !target.exists() {
        write_private_file(&target, bytes)?;
    }
    let row = BlobRow {
        id: sha,
        mime: mime.to_string(),
        size: bytes.len() as u64,
        name,
        created_at: now_ms(),
        ref_count: 1,
        upload_state: "ready".to_string(),
    };
    db.upsert_blob(&row)?;
    Ok(BlobRef::from(row))
}

pub fn merge_numstat_and_status(numstat: &str, name_status: &str) -> Vec<GitDiffFile> {
    let mut ops: BTreeMap<String, String> = BTreeMap::new();
    for line in name_status.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() >= 2 {
            let code = parts[0];
            let (op, path) = if code.starts_with('R') && parts.len() >= 3 {
                ("rename", parts[2])
            } else if code.starts_with('A') {
                ("create", parts[1])
            } else if code.starts_with('D') {
                ("delete", parts[1])
            } else {
                ("modify", parts[1])
            };
            ops.insert(path.to_string(), op.to_string());
        }
    }

    let mut out = Vec::new();
    for line in numstat.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() < 3 {
            continue;
        }
        let (added, removed, binary) = if parts[0] == "-" && parts[1] == "-" {
            (0, 0, true)
        } else {
            (
                parts[0].parse::<u32>().unwrap_or(0),
                parts[1].parse::<u32>().unwrap_or(0),
                false,
            )
        };
        let raw_path = parts[2..].join("\t");
        // Normalize rename format `a/{old => new}` or `{old => new}` if present
        let path = normalize_numstat_rename_path(&raw_path);
        let op = ops
            .get(&path)
            .cloned()
            .unwrap_or_else(|| "modify".to_string());
        out.push(GitDiffFile {
            path,
            op,
            added,
            removed,
            binary,
        });
    }
    out
}

fn normalize_numstat_rename_path(raw: &str) -> String {
    if let (Some(open), Some(arrow), Some(close)) = (raw.find('{'), raw.find(" => "), raw.find('}'))
        && open < arrow
        && arrow < close
    {
        let prefix = &raw[..open];
        let new_part = &raw[arrow + 4..close];
        let suffix = &raw[close + 1..];
        return format!("{prefix}{new_part}{suffix}").replace("//", "/");
    }
    if let Some((_, rhs)) = raw.split_once(" => ") {
        return rhs.to_string();
    }
    raw.to_string()
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}
