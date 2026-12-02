//! `git.diff` batch mode (`allPatches`), working-tree diff without snapshot objects, read-only
//! snapshot isolation, and the capped untracked listing for `git.state`.

use hub_adapters::LoginEnv;
use hub_core::blobs::BlobStore;
use hub_core::git::{
    build_readonly_snapshot_tree, collect_git_state, compute_diff_between_refs,
    compute_session_change, compute_worktree_diff, ensure_git_repo, find_dot_git, git_repo_status,
};
use hub_core::paths::{HubPaths, create_private_dir};
use hub_core::storage::Database;
use hub_proto::{MAX_ALL_PATCHES_BYTES, MAX_UNTRACKED_LISTED};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use ulid::Ulid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("rdhub-gdb-{prefix}-{}", Ulid::new()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_repo(dir: &Path) {
    fs::create_dir_all(dir.join("src")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "RD Test"]);
    git(dir, &["config", "user.email", "rd-test@example.com"]);
    git(dir, &["config", "commit.gpgsign", "false"]);
    fs::write(dir.join("README.md"), "# Demo\n").unwrap();
    fs::write(dir.join("src/main.rs"), "fn main() {\n    v1();\n}\n").unwrap();
    fs::write(dir.join("gone.txt"), "bye\n").unwrap();
    fs::write(dir.join("with space.txt"), "a\n").unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init"]);
}

fn loose_object_count(repo: &Path) -> usize {
    let out = git(repo, &["count-objects"]);
    out.split_whitespace().next().unwrap().parse().unwrap()
}

struct Fixture {
    _tmp: TempDir,
    repo: PathBuf,
    temp: PathBuf,
    blobs: BlobStore,
    db: Database,
}

fn fixture(name: &str) -> Fixture {
    let tmp = TempDir::new(name);
    let repo = tmp.0.join("repo");
    init_repo(&repo);
    let hub = tmp.0.join("hub");
    create_private_dir(&hub).unwrap();
    let paths = HubPaths::from_root(&hub);
    let blobs = BlobStore::new(&paths);
    let db = Database::open(&paths.db_file()).unwrap();
    let temp = tmp.0.join("tmp");
    Fixture {
        repo,
        temp,
        blobs,
        db,
        _tmp: tmp,
    }
}

#[tokio::test]
async fn uncommitted_all_patches_returns_every_patch_without_writing_objects() {
    let f = fixture("all");
    let env = LoginEnv::default();
    fs::write(
        f.repo.join("src/main.rs"),
        "fn main() {\n    v2();\n    more();\n}\n",
    )
    .unwrap();
    fs::write(f.repo.join("with space.txt"), "a\nb\n").unwrap();
    fs::remove_file(f.repo.join("gone.txt")).unwrap();
    fs::write(f.repo.join("new.txt"), "one\ntwo").unwrap();
    fs::write(f.repo.join("blob.bin"), b"\x00\x01\x02bin").unwrap();
    let before = loose_object_count(&f.repo);

    // Legacy shape: no allPatches -> stats only.
    let plain = compute_worktree_diff(&f.repo, &env, "HEAD", None, false, &f.blobs, &f.db)
        .await
        .unwrap();
    assert_eq!(plain.files.len(), 5);
    assert!(plain.files.iter().all(|x| x.patch.is_none()));
    assert!(!plain.truncated);
    assert!(plain.untracked_total.is_none());

    let res = compute_worktree_diff(&f.repo, &env, "HEAD", None, true, &f.blobs, &f.db)
        .await
        .unwrap();
    assert!(!res.truncated);
    let paths: Vec<&str> = res.files.iter().map(|x| x.path.as_str()).collect();
    assert_eq!(
        paths,
        vec![
            "blob.bin",
            "gone.txt",
            "new.txt",
            "src/main.rs",
            "with space.txt"
        ]
    );
    let by = |p: &str| res.files.iter().find(|x| x.path == p).unwrap();
    assert!(by("blob.bin").binary && by("blob.bin").patch.is_none());
    let main = by("src/main.rs").patch.as_deref().unwrap();
    assert!(main.contains("-    v1();") && main.contains("+    v2();"));
    assert!(by("gone.txt").patch.as_deref().unwrap().contains("-bye"));
    assert_eq!(by("gone.txt").op, "delete");
    assert!(
        by("with space.txt")
            .patch
            .as_deref()
            .unwrap()
            .contains("+b")
    );
    let new = by("new.txt");
    assert_eq!((new.op.as_str(), new.added), ("create", 2));
    let new_patch = new.patch.as_deref().unwrap();
    assert!(new_patch.contains("--- /dev/null\n+++ b/new.txt\n@@ -0,0 +1,2 @@\n+one\n+two\n"));
    assert!(new_patch.ends_with("\\ No newline at end of file\n"));

    // Nothing hashed into the user's object store, real index untouched.
    assert_eq!(loose_object_count(&f.repo), before);
    assert!(
        git(&f.repo, &["diff", "--cached", "--name-only"])
            .trim()
            .is_empty()
    );

    // Single-path request on an untracked file still returns a patch blob.
    let single = compute_worktree_diff(
        &f.repo,
        &env,
        "HEAD",
        Some("new.txt"),
        false,
        &f.blobs,
        &f.db,
    )
    .await
    .unwrap();
    assert!(single.patch.is_some());
    assert!(single.files.iter().all(|x| x.patch.is_none()));
}

#[tokio::test]
async fn all_patches_respects_total_budget() {
    let f = fixture("budget");
    let env = LoginEnv::default();
    // Three ~700 KiB text files: only two fit in the 1.5 MiB budget.
    let line = "x".repeat(99) + "\n";
    let big = line.repeat(7 * 1024);
    for name in ["a.txt", "b.txt", "c.txt"] {
        fs::write(f.repo.join(name), &big).unwrap();
    }
    let res = compute_worktree_diff(&f.repo, &env, "HEAD", None, true, &f.blobs, &f.db)
        .await
        .unwrap();
    assert!(res.truncated);
    let with_patch = res.files.iter().filter(|x| x.patch.is_some()).count();
    let omitted = res
        .files
        .iter()
        .filter(|x| x.patch_omitted == Some(true))
        .count();
    assert_eq!((with_patch, omitted), (2, 1));
    let total: usize = res
        .files
        .iter()
        .filter_map(|x| x.patch.as_ref())
        .map(|p| p.len())
        .sum();
    assert!(total <= MAX_ALL_PATCHES_BYTES);
    assert!(res.files.iter().all(|x| x.added == 7 * 1024));
}

#[tokio::test]
async fn readonly_snapshot_diff_keeps_repo_object_store_clean() {
    let f = fixture("snap");
    let env = LoginEnv::default();
    fs::write(f.repo.join("src/main.rs"), "fn main() {}\n").unwrap();
    fs::write(f.repo.join("untracked.rs"), "pub fn x() {}\n").unwrap();
    let before = loose_object_count(&f.repo);

    let snap = build_readonly_snapshot_tree(&f.repo, &env, &f.temp)
        .await
        .unwrap();
    let extra = snap.env_refs();
    let res = compute_diff_between_refs(
        &f.repo, &env, "HEAD", &snap.tree, None, true, &extra, &f.blobs, &f.db,
    )
    .await
    .unwrap();
    let paths: Vec<&str> = res.files.iter().map(|x| x.path.as_str()).collect();
    assert_eq!(paths, vec!["src/main.rs", "untracked.rs"]);
    assert!(res.files.iter().all(|x| x.patch.is_some()));
    assert!(
        res.files[1]
            .patch
            .as_deref()
            .unwrap()
            .contains("+pub fn x() {}")
    );
    assert_eq!(loose_object_count(&f.repo), before);

    // Second call within the cache window reuses the same tree; an edit after HEAD moves is seen.
    let again = build_readonly_snapshot_tree(&f.repo, &env, &f.temp)
        .await
        .unwrap();
    assert_eq!(again.tree, snap.tree);
    git(&f.repo, &["add", "-A"]);
    git(&f.repo, &["commit", "-m", "two"]);
    let after_commit = build_readonly_snapshot_tree(&f.repo, &env, &f.temp)
        .await
        .unwrap();
    let head_tree = git(&f.repo, &["rev-parse", "HEAD^{tree}"]);
    assert_eq!(after_commit.tree, head_tree.trim());
}

#[tokio::test]
async fn git_state_caps_untracked_listing() {
    let f = fixture("cap");
    let env = LoginEnv::default();
    let gen_dir = f.repo.join("gen");
    fs::create_dir_all(&gen_dir).unwrap();
    let total = MAX_UNTRACKED_LISTED + 25;
    for i in 0..total {
        fs::write(gen_dir.join(format!("f{i:05}.txt")), "l\n").unwrap();
    }
    fs::write(f.repo.join("README.md"), "# Demo\nchanged\n").unwrap();

    let state = collect_git_state(&f.repo, &env, None).await.unwrap();
    assert_eq!(state.truncated, Some(true));
    assert_eq!(state.untracked_total, Some(total as u32));
    let untracked = state.files.iter().filter(|x| x.op == "create").count();
    assert_eq!(untracked, MAX_UNTRACKED_LISTED);
    assert!(state.files.iter().any(|x| x.path == "README.md"));
    let change = compute_session_change(&state).unwrap();
    assert_eq!(change.files as usize, total + 1);

    let diff = compute_worktree_diff(&f.repo, &env, "HEAD", None, false, &f.blobs, &f.db)
        .await
        .unwrap();
    assert!(diff.truncated);
    assert_eq!(diff.untracked_total, Some(total as u32));
    assert_eq!(diff.files.len(), MAX_UNTRACKED_LISTED + 1);

    // Small trees keep the old wire shape (no cap fields).
    let g = fixture("nocap");
    fs::write(g.repo.join("one.txt"), "1\n").unwrap();
    let small = collect_git_state(&g.repo, &env, None).await.unwrap();
    assert_eq!(small.truncated, None);
    assert_eq!(small.untracked_total, None);
    assert_eq!(small.files[0].added, 1);
}

#[tokio::test]
async fn repo_detection_handles_subdirs_symlinks_linked_worktrees_and_plain_dirs() {
    let tmp = TempDir::new("repo-detect");
    let repo = tmp.0.join("repo");
    init_repo(&repo);
    let env = LoginEnv::from_current_process();

    // Subdirectory of a repository (sessions imported with a nested cwd).
    let sub = repo.join("src");
    assert!(find_dot_git(&sub).is_some());
    assert!(git_repo_status(&sub, &env).await.unwrap());

    // A symlink pointing at the repository (e.g. ~/Developer/x -> /Volumes/.../x).
    #[cfg(unix)]
    {
        let link = tmp.0.join("link-to-repo");
        std::os::unix::fs::symlink(&repo, &link).unwrap();
        assert!(git_repo_status(&link, &env).await.unwrap());
        ensure_git_repo(&link, &env).await.unwrap();
    }

    // A linked worktree has a `.git` *file*.
    let wt = tmp.0.join("wt");
    git(
        &repo,
        &["worktree", "add", "-b", "feature", wt.to_str().unwrap()],
    );
    assert!(fs::metadata(wt.join(".git")).unwrap().is_file());
    let state = collect_git_state(&wt, &env, None).await.unwrap();
    assert_eq!(state.branch, "feature");

    // A plain directory answers NOT_A_REPO at once, without spawning git.
    let plain = tmp.0.join("plain");
    fs::create_dir_all(&plain).unwrap();
    if find_dot_git(&plain).is_none() {
        let started = std::time::Instant::now();
        assert!(!git_repo_status(&plain, &env).await.unwrap());
        assert!(started.elapsed() < std::time::Duration::from_millis(200));
        let err = ensure_git_repo(&plain, &env).await.unwrap_err();
        assert!(format!("{err:?}").contains("NotARepo"), "{err:?}");
    }
}
