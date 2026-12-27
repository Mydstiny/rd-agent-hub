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
    GitPr, GitPrResult, GitState, GitStateResult, GitWorktree, MAX_ALL_PATCHES_BYTES,
    MAX_DIFF_BYTES, MAX_UNTRACKED_LISTED, ProjectGit, SessionChange,
};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};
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
    // Read-only queries must not take `.git/index.lock` for an opportunistic index refresh: the
    // Hub runs several in parallel and must never make the user's own git command fail.
    cmd.env("GIT_OPTIONAL_LOCKS", "0");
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

/// How long a positive "this directory is inside a work tree" answer is reused.
const REPO_CACHE_TTL: Duration = Duration::from_secs(60);
/// `git rev-parse` budget for the repo check. The old 5 s budget turned a slow spawn (Hub start-up,
/// a busy disk, a first macOS volume-access check) into a false `NOT_A_REPO`.
const REPO_CHECK_TIMEOUT: Duration = Duration::from_secs(15);

fn repo_cache() -> &'static std::sync::Mutex<HashMap<PathBuf, Instant>> {
    static CACHE: OnceLock<std::sync::Mutex<HashMap<PathBuf, Instant>>> = OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// Finds the nearest `.git` entry (directory, or file for linked worktrees / submodules) at or
/// above `cwd`. Pure filesystem walk, no process spawn. Symlinked and `~`-free absolute paths are
/// canonicalized first so a session recorded under a symlinked path finds the real repository.
pub fn find_dot_git(cwd: &Path) -> Option<PathBuf> {
    let start = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    start
        .ancestors()
        .map(|dir| dir.join(".git"))
        .find(|candidate| fs::symlink_metadata(candidate).is_ok())
}

/// Whether `cwd` is inside a git work tree. `Ok(false)` is a definite "no"; a git process that
/// cannot be spawned or does not answer in time is an error (`GIT_FAILED`), never `false`.
pub async fn git_repo_status(cwd: &Path, env: &LoginEnv) -> HubResult<bool> {
    if !cwd.is_dir() {
        return Ok(false);
    }
    let key = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    // `GIT_DIR` / `GIT_WORK_TREE` in the login environment can point anywhere: let git decide.
    let custom_git_dir = env.get("GIT_DIR").is_some() || env.get("GIT_WORK_TREE").is_some();
    if !custom_git_dir && find_dot_git(&key).is_none() {
        return Ok(false);
    }
    if let Some(at) = repo_cache().lock().unwrap().get(&key)
        && at.elapsed() < REPO_CACHE_TTL
    {
        return Ok(true);
    }
    let out = run_git(
        cwd,
        env,
        &["rev-parse", "--is-inside-work-tree"],
        REPO_CHECK_TIMEOUT,
        &[],
    )
    .await?;
    let inside = out.success && String::from_utf8_lossy(&out.stdout).trim() == "true";
    let mut cache = repo_cache().lock().unwrap();
    if inside {
        if cache.len() > 512 {
            cache.retain(|_, at| at.elapsed() < REPO_CACHE_TTL);
        }
        cache.insert(key, Instant::now());
    } else {
        cache.remove(&key);
    }
    Ok(inside)
}

pub async fn is_git_repo(cwd: &Path, env: &LoginEnv) -> bool {
    git_repo_status(cwd, env).await.unwrap_or(false)
}

pub async fn ensure_git_repo(cwd: &Path, env: &LoginEnv) -> HubResult<()> {
    if !git_repo_status(cwd, env).await? {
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

    // Independent queries run in parallel: on a large repository the listing dominates and the
    // small rev-parse / remote calls finish under it instead of queueing in front of it.
    let (branch_out, upstream_out, remote_out, working) = tokio::join!(
        run_git(
            cwd,
            env,
            &["rev-parse", "--abbrev-ref", "HEAD"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        ),
        run_git(
            cwd,
            env,
            &["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        ),
        run_git(cwd, env, &["remote"], GIT_DEFAULT_TIMEOUT, &[]),
        collect_working_files(cwd, env),
    );
    let (branch_out, upstream_out, remote_out, working) =
        (branch_out?, upstream_out?, remote_out?, working?);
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

    let capped = working.untracked_capped();
    let untracked_total = working.untracked_total as u32;

    Ok(GitState {
        branch,
        base,
        ahead,
        behind,
        remote,
        worktree,
        files: working.files,
        pr: None,
        truncated: capped.then_some(true),
        untracked_total: capped.then_some(untracked_total),
    })
}

/// Working-tree change listing with the untracked part capped at [`MAX_UNTRACKED_LISTED`].
pub(crate) struct WorkingFiles {
    pub files: Vec<GitFile>,
    /// Untracked files actually listed in `files`.
    pub untracked_listed: usize,
    /// All untracked (non-ignored) files in the working tree.
    pub untracked_total: usize,
}

impl WorkingFiles {
    pub fn untracked_capped(&self) -> bool {
        self.untracked_total > self.untracked_listed
    }
}

/// Lists untracked, non-ignored files (`git ls-files --others --exclude-standard`).
async fn list_untracked(cwd: &Path, env: &LoginEnv) -> HubResult<Vec<String>> {
    let out = run_git(
        cwd,
        env,
        &["ls-files", "-z", "--others", "--exclude-standard"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await?;
    if !out.success {
        return Ok(Vec::new());
    }
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect())
}

/// Total bytes read from disk to count lines of untracked files in one call.
const MAX_UNTRACKED_COUNT_TOTAL_BYTES: u64 = 64 * 1024 * 1024;

/// Counts lines of untracked files on a blocking thread, bounded by a total read budget.
async fn count_untracked_lines(cwd: &Path, rels: Vec<String>) -> Vec<(String, u32)> {
    let cwd = cwd.to_path_buf();
    let fallback = rels.clone();
    tokio::task::spawn_blocking(move || {
        let mut budget = MAX_UNTRACKED_COUNT_TOTAL_BYTES;
        rels.into_iter()
            .map(|rel| {
                let full = cwd.join(&rel);
                let size = fs::metadata(&full).map(|m| m.len()).unwrap_or(0);
                let lines = if size <= budget {
                    budget -= size;
                    count_text_lines_if_small(&full)
                } else {
                    0
                };
                (rel, lines)
            })
            .collect()
    })
    .await
    .unwrap_or_else(|_| fallback.into_iter().map(|r| (r, 0)).collect())
}

pub(crate) async fn collect_working_files(cwd: &Path, env: &LoginEnv) -> HubResult<WorkingFiles> {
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
    let (staged_numstat, staged_status, unstaged_numstat, unstaged_status, untracked) = tokio::join!(
        run_git(cwd, env, staged_args_numstat, GIT_DEFAULT_TIMEOUT, &[]),
        run_git(cwd, env, staged_args_status, GIT_DEFAULT_TIMEOUT, &[]),
        run_git(cwd, env, &["diff", "--numstat"], GIT_DEFAULT_TIMEOUT, &[]),
        run_git(
            cwd,
            env,
            &["diff", "--name-status"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        ),
        list_untracked(cwd, env),
    );
    let (staged_numstat, staged_status, unstaged_numstat, unstaged_status, mut untracked) = (
        staged_numstat?,
        staged_status?,
        unstaged_numstat?,
        unstaged_status?,
        untracked?,
    );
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

    // 3. Untracked files (respecting .gitignore), capped so huge trees (e.g. 64k generated files)
    //    never balloon `git.state` / `git.updated` payloads. Line counting runs off the runtime.
    let untracked_total = untracked.len();
    untracked.truncate(MAX_UNTRACKED_LISTED);
    let untracked_listed = untracked.len();
    for (rel, added) in count_untracked_lines(cwd, untracked).await {
        files.push(GitFile {
            path: rel,
            op: "create".to_string(),
            added,
            removed: 0,
            staged: false,
        });
    }

    Ok(WorkingFiles {
        files,
        untracked_listed,
        untracked_total,
    })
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
    // When the untracked listing was capped, count the unlisted untracked files too.
    let unlisted = match git.untracked_total {
        Some(total) => {
            let listed_untracked = git
                .files
                .iter()
                .filter(|f| f.op == "create" && !f.staged)
                .count() as u32;
            total.saturating_sub(listed_untracked)
        }
        None => 0,
    };
    Some(SessionChange {
        files: unique.len() as u32 + unlisted,
        added,
        removed,
    })
}

pub async fn changed_rel_paths(cwd: &Path, env: &LoginEnv) -> HashSet<String> {
    if !is_git_repo(cwd, env).await {
        return HashSet::new();
    }
    match collect_working_files(cwd, env).await {
        Ok(list) => list.files.into_iter().map(|f| f.path).collect(),
        Err(_) => HashSet::new(),
    }
}

/// Computes diff between `base_ref` and `target_ref` (both can be commit SHAs or tree OIDs).
/// When `path_opt` is set, stores the `-U3` unified patch (capped at 2 MiB) in `BlobStore`.
/// When `all_patches` is set (and `path_opt` is not), every file carries its patch inline within
/// the [`MAX_ALL_PATCHES_BYTES`] budget. `extra_env` is passed to every git invocation (used to
/// point git at the read-only snapshot object directory).
#[allow(clippy::too_many_arguments)]
pub async fn compute_diff_between_refs(
    cwd: &Path,
    env: &LoginEnv,
    base_ref: &str,
    target_ref: &str,
    path_opt: Option<&str>,
    all_patches: bool,
    extra_env: &[(&str, &str)],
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
        extra_env,
    )
    .await?;
    let name_status = run_git_checked(
        cwd,
        env,
        &["diff", "--name-status", base_ref, target_ref, "--"],
        GIT_DEFAULT_TIMEOUT,
        extra_env,
    )
    .await?;
    let mut files = merge_numstat_and_status(&numstat, &name_status);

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
            let mut env_with_literal: Vec<(&str, &str)> = extra_env.to_vec();
            env_with_literal.push(("GIT_LITERAL_PATHSPECS", "1"));
            let out = run_git(
                cwd,
                env,
                &["diff", "-U3", base_ref, target_ref, "--", rel_path],
                GIT_DEFAULT_TIMEOUT,
                &env_with_literal,
            )
            .await?;
            if !out.success {
                return Err(git_failed_err(&out.stderr));
            }
            let (blob_ref, cut) = store_patch_blob(blobs, db, out.stdout, rel_path)?;
            truncated = cut;
            Some(blob_ref)
        }
    } else {
        if all_patches && !files.is_empty() {
            let out = run_git(
                cwd,
                env,
                &["diff", "--no-color", "-U3", base_ref, target_ref, "--"],
                GIT_DEFAULT_TIMEOUT,
                extra_env,
            )
            .await?;
            if !out.success {
                return Err(git_failed_err(&out.stderr));
            }
            let sections = assign_patch_sections(&files, split_patch_sections(&out.stdout));
            let mut budget = MAX_ALL_PATCHES_BYTES;
            for (file, section) in files.iter_mut().zip(sections) {
                truncated |= attach_patch(file, section, &mut budget);
            }
        }
        None
    };

    Ok(GitDiffResult {
        files,
        patch,
        truncated,
        untracked_total: None,
    })
}

/// Stores a single-file patch as an internal blob, cutting it at [`MAX_DIFF_BYTES`].
fn store_patch_blob(
    blobs: &BlobStore,
    db: &Database,
    mut patch_bytes: Vec<u8>,
    rel_path: &str,
) -> HubResult<(BlobRef, bool)> {
    let mut truncated = false;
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
    Ok((blob_ref, truncated))
}

/// Attaches `section` as the inline patch of `file` if it fits the remaining budget (measured as
/// the JSON-escaped length, since that is what goes over the wire). Returns `true` when a patch
/// had to be omitted.
fn attach_patch(file: &mut GitDiffFile, section: Option<Vec<u8>>, budget: &mut usize) -> bool {
    if file.binary {
        return false;
    }
    let Some(bytes) = section else {
        return false;
    };
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let wire_len = serde_json::to_string(&text)
        .map(|t| t.len())
        .unwrap_or(usize::MAX);
    if wire_len <= *budget {
        *budget -= wire_len;
        file.patch = Some(text);
        false
    } else {
        file.patch_omitted = Some(true);
        true
    }
}

/// Splits a multi-file `git diff` output into per-file sections, each starting at `diff --git `.
/// Returns `(header_line, section_bytes)` pairs.
fn split_patch_sections(patch: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut out: Vec<(String, Vec<u8>)> = Vec::new();
    let mut pos = 0;
    while pos < patch.len() {
        let line_end = patch[pos..]
            .iter()
            .position(|&b| b == b'\n')
            .map(|i| pos + i + 1)
            .unwrap_or(patch.len());
        let line = &patch[pos..line_end];
        if line.starts_with(b"diff --git ") {
            let header = String::from_utf8_lossy(line).trim_end().to_string();
            out.push((header, line.to_vec()));
        } else if let Some((_, cur)) = out.last_mut() {
            cur.extend_from_slice(line);
        }
        pos = line_end;
    }
    out
}

/// Unquotes a git C-style quoted path (`"a\tb"`), returning the raw string otherwise.
fn git_unquote(raw: &str) -> String {
    let Some(inner) = raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) else {
        return raw.to_string();
    };
    let bytes = inner.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b != b'\\' || i + 1 >= bytes.len() {
            out.push(b);
            i += 1;
            continue;
        }
        let n = bytes[i + 1];
        match n {
            b'n' => out.push(b'\n'),
            b't' => out.push(b'\t'),
            b'r' => out.push(b'\r'),
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'v' => out.push(0x0b),
            b'0'..=b'7'
                if i + 4 <= bytes.len()
                    && bytes[i + 1..i + 4]
                        .iter()
                        .all(|c| (b'0'..=b'7').contains(c)) =>
            {
                let v = bytes[i + 1..i + 4]
                    .iter()
                    .fold(0u32, |acc, c| acc * 8 + u32::from(c - b'0'));
                out.push(v as u8);
                i += 4;
                continue;
            }
            other => out.push(other),
        }
        i += 2;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Extracts the post-image path from a `diff --git a/X b/Y` header. Tries every ` b/` split
/// (paths may contain spaces) and returns the candidates, longest-prefix first.
fn header_target_candidates(header: &str) -> Vec<String> {
    let Some(rest) = header.strip_prefix("diff --git ") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if rest.ends_with('"')
        && let Some(idx) = rest.rfind(" \"b/")
    {
        let quoted = &rest[idx + 1..];
        let unq = git_unquote(quoted);
        if let Some(p) = unq.strip_prefix("b/") {
            out.push(p.to_string());
        }
    }
    let mut search = 0;
    while let Some(i) = rest[search..].find(" b/") {
        let at = search + i;
        out.push(rest[at + 3..].to_string());
        search = at + 1;
    }
    out
}

/// Maps patch sections to `files` (same order as numstat). Sections are matched by the header's
/// post-image path; when that fails for any section and the counts line up, falls back to order.
fn assign_patch_sections(
    files: &[GitDiffFile],
    sections: Vec<(String, Vec<u8>)>,
) -> Vec<Option<Vec<u8>>> {
    let index: HashMap<&str, usize> = files
        .iter()
        .enumerate()
        .map(|(i, f)| (f.path.as_str(), i))
        .collect();
    let mut out: Vec<Option<Vec<u8>>> = vec![None; files.len()];
    let same_len = sections.len() == files.len();
    let mut unmatched: Vec<(usize, Vec<u8>)> = Vec::new();
    for (pos, (header, bytes)) in sections.into_iter().enumerate() {
        let hit = header_target_candidates(&header)
            .into_iter()
            .find_map(|c| index.get(c.as_str()).copied());
        match hit {
            Some(i) if out[i].is_none() => out[i] = Some(bytes),
            _ => unmatched.push((pos, bytes)),
        }
    }
    if same_len {
        for (pos, bytes) in unmatched {
            if out[pos].is_none() {
                out[pos] = Some(bytes);
            }
        }
    }
    out
}

/// Diffs `base_ref` against the live working tree (tracked changes via `git diff <base>` plus
/// untracked files rendered as additions) WITHOUT building a snapshot tree: nothing is hashed
/// into the user's object store and nothing touches `.git/index`. Used for `DiffScope::Uncommitted`.
pub async fn compute_worktree_diff(
    cwd: &Path,
    env: &LoginEnv,
    base_ref: &str,
    path_opt: Option<&str>,
    all_patches: bool,
    blobs: &BlobStore,
    db: &Database,
) -> HubResult<GitDiffResult> {
    validate_git_ref(base_ref)?;
    let numstat_args = ["diff", "--numstat", base_ref, "--"];
    let status_args = ["diff", "--name-status", base_ref, "--"];
    let (numstat, name_status, untracked) = tokio::join!(
        run_git_checked(cwd, env, &numstat_args, GIT_DEFAULT_TIMEOUT, &[]),
        run_git_checked(cwd, env, &status_args, GIT_DEFAULT_TIMEOUT, &[]),
        list_untracked(cwd, env),
    );
    let tracked = merge_numstat_and_status(&numstat?, &name_status?);
    let mut untracked = untracked?;
    let untracked_total = untracked.len();

    if let Some(rel_path) = path_opt {
        validate_relative_repo_path(cwd, rel_path)?;
        let is_untracked = untracked.iter().any(|u| u == rel_path);
        untracked.truncate(MAX_UNTRACKED_LISTED);
        let untracked_listed = untracked.len();
        let mut files = tracked;
        let infos = scan_untracked(cwd, untracked, false).await;
        files.extend(infos.into_iter().map(|u| u.file));
        sort_diff_files(&mut files);

        let binary = files
            .iter()
            .find(|f| f.path == rel_path)
            .is_some_and(|f| f.binary);
        let mut too_large = false;
        let patch_bytes = if binary {
            None
        } else if is_untracked {
            let full = cwd.join(rel_path);
            let rel = rel_path.to_string();
            let rendered = tokio::task::spawn_blocking(move || {
                render_untracked_patch(&full, &rel, MAX_DIFF_BYTES)
            })
            .await
            .ok()
            .flatten();
            match rendered {
                Some(r) if r.cut => {
                    too_large = true;
                    None
                }
                Some(r) => Some(r.patch),
                None => None,
            }
        } else {
            let out = run_git(
                cwd,
                env,
                &["diff", "-U3", base_ref, "--", rel_path],
                GIT_DEFAULT_TIMEOUT,
                &[("GIT_LITERAL_PATHSPECS", "1")],
            )
            .await?;
            if !out.success {
                return Err(git_failed_err(&out.stderr));
            }
            Some(out.stdout)
        };
        let (patch, truncated) = match patch_bytes {
            Some(bytes) => {
                let (blob, cut) = store_patch_blob(blobs, db, bytes, rel_path)?;
                (Some(blob), cut)
            }
            None => (None, too_large),
        };
        return Ok(GitDiffResult {
            files,
            patch,
            truncated,
            untracked_total: (untracked_total > untracked_listed).then_some(untracked_total as u32),
        });
    }

    untracked.truncate(MAX_UNTRACKED_LISTED);
    let untracked_listed = untracked.len();
    let mut truncated = untracked_total > untracked_listed;

    let mut tracked_sections: Vec<Option<Vec<u8>>> = vec![None; tracked.len()];
    if all_patches && !tracked.is_empty() {
        let out = run_git(
            cwd,
            env,
            &["diff", "--no-color", "-U3", base_ref, "--"],
            GIT_DEFAULT_TIMEOUT,
            &[],
        )
        .await?;
        if !out.success {
            return Err(git_failed_err(&out.stderr));
        }
        tracked_sections = assign_patch_sections(&tracked, split_patch_sections(&out.stdout));
    }

    let untracked_infos = scan_untracked(cwd, untracked, all_patches).await;

    // Merge tracked + untracked in path order (git's own ordering) and spend the patch budget
    // in that order so the response is stable.
    let mut entries: Vec<(GitDiffFile, Option<Vec<u8>>, bool)> = tracked
        .into_iter()
        .zip(tracked_sections)
        .map(|(f, s)| (f, s, false))
        .collect();
    entries.extend(
        untracked_infos
            .into_iter()
            .map(|u| (u.file, u.patch, u.too_large)),
    );
    entries.sort_by(|a, b| a.0.path.as_bytes().cmp(b.0.path.as_bytes()));

    let mut budget = MAX_ALL_PATCHES_BYTES;
    let mut files = Vec::with_capacity(entries.len());
    for (mut file, section, too_large) in entries {
        if all_patches {
            if too_large && !file.binary {
                file.patch_omitted = Some(true);
                truncated = true;
            } else {
                truncated |= attach_patch(&mut file, section, &mut budget);
            }
        }
        files.push(file);
    }

    Ok(GitDiffResult {
        files,
        patch: None,
        truncated,
        untracked_total: (untracked_total > untracked_listed).then_some(untracked_total as u32),
    })
}

fn sort_diff_files(files: &mut [GitDiffFile]) {
    files.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
}

struct UntrackedDiffInfo {
    file: GitDiffFile,
    patch: Option<Vec<u8>>,
    /// The file exceeded the per-file inline patch limit, so no patch was rendered.
    too_large: bool,
}

/// Reads untracked files on a blocking thread: line counts, binary detection and (optionally)
/// rendered "new file" patches, all bounded by [`MAX_UNTRACKED_COUNT_TOTAL_BYTES`].
async fn scan_untracked(
    cwd: &Path,
    rels: Vec<String>,
    with_patches: bool,
) -> Vec<UntrackedDiffInfo> {
    let cwd = cwd.to_path_buf();
    let fallback = rels.clone();
    let blank = |rel: String| UntrackedDiffInfo {
        file: GitDiffFile {
            path: rel,
            op: "create".to_string(),
            added: 0,
            removed: 0,
            binary: false,
            patch: None,
            patch_omitted: None,
        },
        patch: None,
        too_large: false,
    };
    tokio::task::spawn_blocking(move || {
        let mut read_budget = MAX_UNTRACKED_COUNT_TOTAL_BYTES as usize;
        rels.into_iter()
            .map(|rel| {
                let full = cwd.join(&rel);
                let limit = MAX_ALL_PATCHES_BYTES.min(read_budget);
                match render_untracked_patch(&full, &rel, limit) {
                    Some(r) if !r.cut => {
                        read_budget = read_budget.saturating_sub(r.read_bytes);
                        UntrackedDiffInfo {
                            file: GitDiffFile {
                                path: rel,
                                op: "create".to_string(),
                                added: r.lines,
                                removed: 0,
                                binary: r.binary,
                                patch: None,
                                patch_omitted: None,
                            },
                            patch: if with_patches && !r.binary {
                                Some(r.patch)
                            } else {
                                None
                            },
                            too_large: false,
                        }
                    }
                    Some(r) => {
                        let mut info = blank(rel);
                        info.file.binary = r.binary;
                        info.too_large = true;
                        info
                    }
                    None => blank(rel),
                }
            })
            .collect()
    })
    .await
    .unwrap_or_else(|_| fallback.into_iter().map(blank).collect())
}

struct RenderedUntracked {
    patch: Vec<u8>,
    lines: u32,
    binary: bool,
    /// The file was larger than the requested limit; `patch` holds a cut placeholder.
    cut: bool,
    read_bytes: usize,
}

/// Renders an untracked file as a git-style "new file" patch without touching git's object
/// store. Files larger than `limit` bytes are not read (`cut = true`).
fn render_untracked_patch(full: &Path, rel: &str, limit: usize) -> Option<RenderedUntracked> {
    let meta = fs::symlink_metadata(full).ok()?;
    let (content, mode) = if meta.file_type().is_symlink() {
        let target = fs::read_link(full).ok()?;
        (target.to_string_lossy().into_owned().into_bytes(), "120000")
    } else if meta.is_file() {
        if meta.len() as usize > limit {
            let mut head = vec![0u8; 8000.min(meta.len() as usize)];
            let binary = fs::File::open(full)
                .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut head))
                .map(|_| head.contains(&0))
                .unwrap_or(false);
            return Some(RenderedUntracked {
                patch: Vec::new(),
                lines: 0,
                binary,
                cut: true,
                read_bytes: 0,
            });
        }
        let bytes = fs::read(full).ok()?;
        (bytes, untracked_file_mode(&meta))
    } else {
        return None;
    };
    let read_bytes = content.len();
    let binary = content.iter().take(8000).any(|&b| b == 0);
    let mut patch = format!("diff --git a/{rel} b/{rel}\nnew file mode {mode}\n").into_bytes();
    if binary {
        patch.extend_from_slice(format!("Binary files /dev/null and b/{rel} differ\n").as_bytes());
        return Some(RenderedUntracked {
            patch,
            lines: 0,
            binary: true,
            cut: false,
            read_bytes,
        });
    }
    let lines = content.iter().filter(|&&b| b == b'\n').count() as u32
        + u32::from(!content.is_empty() && !content.ends_with(b"\n"));
    if lines > 0 {
        patch.extend_from_slice(format!("--- /dev/null\n+++ b/{rel}\n").as_bytes());
        let range = if lines == 1 {
            "+1".to_string()
        } else {
            format!("+1,{lines}")
        };
        patch.extend_from_slice(format!("@@ -0,0 {range} @@\n").as_bytes());
        for line in content.split_inclusive(|&b| b == b'\n') {
            patch.push(b'+');
            patch.extend_from_slice(line);
        }
        if !content.ends_with(b"\n") {
            patch.extend_from_slice(b"\n\\ No newline at end of file\n");
        }
    }
    Some(RenderedUntracked {
        patch,
        lines,
        binary: false,
        cut: false,
        read_bytes,
    })
}

#[cfg(unix)]
fn untracked_file_mode(meta: &fs::Metadata) -> &'static str {
    use std::os::unix::fs::PermissionsExt;
    if meta.permissions().mode() & 0o111 != 0 {
        "100755"
    } else {
        "100644"
    }
}

#[cfg(not(unix))]
fn untracked_file_mode(_meta: &fs::Metadata) -> &'static str {
    "100644"
}

/// Read-only snapshot of the working tree for `git diff <base> <tree>`: the tree OID plus the
/// environment (`GIT_INDEX_FILE`, `GIT_OBJECT_DIRECTORY`, `GIT_ALTERNATE_OBJECT_DIRECTORIES`)
/// every follow-up git call must use to read its objects.
pub struct ReadonlySnapshot {
    pub tree: String,
    pub env: Vec<(String, String)>,
}

impl ReadonlySnapshot {
    pub fn env_refs(&self) -> Vec<(&str, &str)> {
        self.env
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }
}

struct SnapshotCacheEntry {
    head: String,
    index_mtime: Option<SystemTime>,
    built: Instant,
    tree: String,
}

type SnapshotSlot = Arc<tokio::sync::Mutex<Option<SnapshotCacheEntry>>>;

/// Reuse a built snapshot tree for this long when HEAD and the real index are unchanged.
const SNAPSHOT_CACHE_TTL: Duration = Duration::from_secs(3);
/// Recreate the persistent snapshot index/object dir after this age so stray objects never pile up.
const SNAPSHOT_DIR_MAX_AGE: Duration = Duration::from_secs(6 * 3600);

fn snapshot_slots() -> &'static std::sync::Mutex<HashMap<PathBuf, SnapshotSlot>> {
    static SLOTS: OnceLock<std::sync::Mutex<HashMap<PathBuf, SnapshotSlot>>> = OnceLock::new();
    SLOTS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

async fn git_path_output(cwd: &Path, env: &LoginEnv, args: &[&str]) -> HubResult<PathBuf> {
    let out = run_git_checked(cwd, env, args, GIT_DEFAULT_TIMEOUT, &[]).await?;
    let p = PathBuf::from(out.trim());
    Ok(if p.is_absolute() { p } else { cwd.join(p) })
}

/// Builds a snapshot tree of the working directory (tracked + untracked, honouring `.gitignore`)
/// for read-only diffs. Unlike [`build_temp_snapshot_tree_in`] it:
/// - keeps a persistent per-worktree temp index, so git's stat cache lets `add -A` rehash only
///   changed files instead of the whole tree;
/// - writes new blobs into a private object directory under `temp_dir` (the repo's objects are
///   reachable as an alternate), so read-only diffs never add loose objects to the user's repo;
/// - caches the resulting tree for [`SNAPSHOT_CACHE_TTL`] keyed by HEAD + real index mtime.
pub async fn build_readonly_snapshot_tree(
    cwd: &Path,
    env: &LoginEnv,
    temp_dir: &Path,
) -> HubResult<ReadonlySnapshot> {
    ensure_git_repo(cwd, env).await?;
    let git_dir = git_path_output(cwd, env, &["rev-parse", "--git-dir"]).await?;
    let common_dir = git_path_output(cwd, env, &["rev-parse", "--git-common-dir"]).await?;
    let repo_objects =
        fs::canonicalize(common_dir.join("objects")).unwrap_or_else(|_| common_dir.join("objects"));
    let head = run_git(
        cwd,
        env,
        &["rev-parse", "--verify", "-q", "HEAD"],
        GIT_DEFAULT_TIMEOUT,
        &[],
    )
    .await
    .ok()
    .filter(|o| o.success)
    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    .unwrap_or_default();
    let index_mtime = fs::metadata(git_dir.join("index"))
        .and_then(|m| m.modified())
        .ok();

    let key = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let slot = {
        let mut slots = snapshot_slots().lock().unwrap();
        Arc::clone(slots.entry(key.clone()).or_default())
    };
    let mut cached = slot.lock().await;
    if let Some(entry) = cached.as_ref()
        && entry.head == head
        && entry.index_mtime == index_mtime
        && entry.built.elapsed() < SNAPSHOT_CACHE_TTL
    {
        let tree = entry.tree.clone();
        drop(cached);
        return Ok(readonly_snapshot(
            tree,
            &snapshot_dir(temp_dir, &key),
            &repo_objects,
        ));
    }

    let dir = snapshot_dir(temp_dir, &key);
    let stamp = dir.join("created");
    let expired = fs::metadata(&stamp)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_none_or(|age| age > SNAPSHOT_DIR_MAX_AGE);
    if expired {
        let _ = fs::remove_dir_all(&dir);
    }
    let _ = crate::paths::create_private_dir(temp_dir);
    crate::paths::create_private_dir(&dir.join("objects"))?;
    if expired {
        write_private_file(&stamp, b"")?;
    }

    let snap = readonly_snapshot(String::new(), &dir, &repo_objects);
    let extra = snap.env_refs();
    let head_file = dir.join("head");
    let index_file = dir.join("index");
    let last_head = fs::read_to_string(&head_file).unwrap_or_default();
    if last_head != head || !index_file.exists() {
        // HEAD moved (or first use): start from HEAD's tree so tracked-but-ignored files stay.
        let _ = fs::remove_file(&index_file);
        if !head.is_empty() {
            run_git_checked(
                cwd,
                env,
                &["read-tree", "HEAD"],
                GIT_DEFAULT_TIMEOUT,
                &extra,
            )
            .await?;
        }
        write_private_file(&head_file, head.as_bytes())?;
    }
    run_git_checked(cwd, env, &["add", "-A"], GIT_DEFAULT_TIMEOUT, &extra).await?;
    let tree = run_git_checked(cwd, env, &["write-tree"], GIT_DEFAULT_TIMEOUT, &extra)
        .await?
        .trim()
        .to_string();
    *cached = Some(SnapshotCacheEntry {
        head,
        index_mtime,
        built: Instant::now(),
        tree: tree.clone(),
    });
    drop(cached);
    Ok(readonly_snapshot(tree, &dir, &repo_objects))
}

fn snapshot_dir(temp_dir: &Path, key: &Path) -> PathBuf {
    let digest = sha256_hex(key.to_string_lossy().as_bytes());
    temp_dir.join(format!("rdhub-snap-{}", &digest[..16]))
}

fn readonly_snapshot(tree: String, dir: &Path, repo_objects: &Path) -> ReadonlySnapshot {
    ReadonlySnapshot {
        tree,
        env: vec![
            (
                "GIT_INDEX_FILE".to_string(),
                dir.join("index").to_string_lossy().into_owned(),
            ),
            (
                "GIT_OBJECT_DIRECTORY".to_string(),
                dir.join("objects").to_string_lossy().into_owned(),
            ),
            (
                "GIT_ALTERNATE_OBJECT_DIRECTORIES".to_string(),
                repo_objects.to_string_lossy().into_owned(),
            ),
        ],
    }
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
    let snap = build_readonly_snapshot_tree(cwd, env, temp_dir).await?;
    let tree = snap.tree.clone();
    let snap_env = snap.env_refs();
    let empty_tree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
    let has_head = has_head_commit(cwd, env).await;
    let base = if has_head { "HEAD" } else { empty_tree };

    let diff_out = run_git(
        cwd,
        env,
        &["diff", "--no-color", "-U3", base, &tree, "--"],
        GIT_DEFAULT_TIMEOUT,
        &snap_env,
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
    let snap = build_readonly_snapshot_tree(cwd, env, temp_dir).await?;
    let tree = snap.tree.clone();
    let snap_env = snap.env_refs();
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
        &snap_env,
    )
    .await?;
    let status = run_git_checked(
        cwd,
        env,
        &["diff", "--name-status", base, &tree, "--"],
        GIT_DEFAULT_TIMEOUT,
        &snap_env,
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
            patch: None,
            patch_omitted: None,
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
