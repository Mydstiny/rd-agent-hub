use crate::error::{HubError, HubResult};
use hub_proto::ErrorCode;
use std::collections::VecDeque;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

/// Directory names hidden from `project.browse` (03-hub.md section 8).
pub const IGNORED_BROWSE_DIRS: &[&str] = &[
    "node_modules",
    "target",
    "dist",
    "build",
    ".git",
    ".hg",
    ".svn",
    "__pycache__",
    ".venv",
    "venv",
    ".next",
    ".nuxt",
    ".cache",
    "out",
    "coverage",
    ".idea",
    ".vscode",
];

const MAX_SYMLINK_HOPS: usize = 40;

pub fn is_ignored_browse_dir(name: &str) -> bool {
    name.starts_with('.') || IGNORED_BROWSE_DIRS.contains(&name)
}

/// Manages the Hub data directory layout and POSIX/Windows permission enforcement (03-hub.md section 3).
#[derive(Debug, Clone)]
pub struct HubPaths {
    root: PathBuf,
}

impl HubPaths {
    pub fn default_os() -> HubResult<Self> {
        let base = dirs::data_dir()
            .ok_or_else(|| HubError::Config("cannot determine OS data directory".to_string()))?;
        #[cfg(any(target_os = "macos", target_os = "windows"))]
        let dir = base.join("RD Agent Hub");
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        let dir = base.join("rd-agent-hub");
        Ok(Self { root: dir })
    }

    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn config_file(&self) -> PathBuf {
        self.root.join("config.toml")
    }

    pub fn db_file(&self) -> PathBuf {
        self.root.join("hub.sqlite")
    }

    pub fn pki_dir(&self) -> PathBuf {
        self.root.join("pki")
    }

    pub fn ca_key(&self) -> PathBuf {
        self.pki_dir().join("ca.key")
    }

    pub fn ca_pem(&self) -> PathBuf {
        self.pki_dir().join("ca.pem")
    }

    pub fn server_key(&self) -> PathBuf {
        self.pki_dir().join("server.key")
    }

    pub fn server_pem(&self) -> PathBuf {
        self.pki_dir().join("server.pem")
    }

    /// The Hub's own WorkBuddy sign-in, written by WorkBuddy's CLI. The Hub never reads it.
    pub fn workbuddy_auth_file(&self) -> PathBuf {
        self.root.join("workbuddy").join("auth.info")
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.root.join("blobs")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.root.join("logs")
    }

    pub fn temp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    pub fn lock_file(&self) -> PathBuf {
        self.root.join("hub.lock")
    }

    pub fn ipc_socket_path(&self) -> PathBuf {
        self.root.join("hub.sock")
    }

    pub fn ipc_endpoint_file(&self) -> PathBuf {
        self.root.join("hub.ipc")
    }

    /// Creates required directories with `0700`/private ACL permissions and fail-closed validates
    /// ownership and permissions on the data root, subdirectories, and existing sensitive files.
    pub fn ensure_and_validate(&self) -> HubResult<()> {
        let dirs_to_check = [
            self.root.clone(),
            self.pki_dir(),
            self.blobs_dir(),
            self.logs_dir(),
            self.temp_dir(),
        ];

        for dir in &dirs_to_check {
            if dir.exists() {
                validate_private_path(dir, true)?;
            } else {
                create_private_dir(dir)?;
                validate_private_path(dir, true)?;
            }
        }

        let db_file = self.db_file();
        let wal_file = db_file.with_extension("sqlite-wal");
        let shm_file = db_file.with_extension("sqlite-shm");
        // Ensure existing SQLite sidecars are tightened before validation.
        let _ = enforce_sqlite_sidecar_modes(&db_file);

        let sensitive_files = [
            self.config_file(),
            db_file,
            wal_file,
            shm_file,
            self.ca_key(),
            self.ca_pem(),
            self.server_key(),
            self.server_pem(),
        ];
        for file in &sensitive_files {
            if file.exists() {
                validate_private_path(file, false)?;
            }
        }

        Ok(())
    }
}

#[cfg(unix)]
fn current_euid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: `geteuid` is always safe to call and has no invariants.
    unsafe { geteuid() }
}

#[cfg(windows)]
fn current_windows_principal() -> HubResult<String> {
    if let Ok(out) = std::process::Command::new("whoami")
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        && out.status.success()
    {
        let line = String::from_utf8_lossy(&out.stdout);
        // Format: "DOMAIN\User","S-1-5-21-..."
        if let Some(sid) = line
            .trim()
            .rsplit(',')
            .next()
            .map(|s| s.trim().trim_matches('"'))
            && sid.starts_with("S-1-")
        {
            return Ok(format!("*{sid}"));
        }
    }
    std::env::var("USERNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| HubError::InsecurePermissions {
            path: PathBuf::from("."),
            reason: "unable to determine current Windows user for ACL tightening".to_string(),
        })
}

#[cfg(windows)]
fn tighten_windows_acl(path: &Path, is_dir: bool) -> HubResult<()> {
    let principal = current_windows_principal()?;
    let grant = if is_dir {
        format!("{principal}:(OI)(CI)F")
    } else {
        format!("{principal}:F")
    };
    let out = std::process::Command::new("icacls")
        .arg(path)
        .arg("/inheritance:r")
        .arg("/grant:r")
        .arg(&grant)
        .output()
        .map_err(|e| HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: format!("failed to invoke icacls: {e}"),
        })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: format!("icacls failed: {stderr}"),
        });
    }
    Ok(())
}

#[cfg(unix)]
pub fn create_private_dir(path: &Path) -> HubResult<()> {
    use std::os::unix::fs::DirBuilderExt;
    use std::os::unix::fs::PermissionsExt;

    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(windows)]
pub fn create_private_dir(path: &Path) -> HubResult<()> {
    fs::create_dir_all(path)?;
    tighten_windows_acl(path, true)?;
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn create_private_dir(path: &Path) -> HubResult<()> {
    fs::create_dir_all(path)?;
    Ok(())
}

#[cfg(unix)]
pub fn validate_private_path(path: &Path, expect_dir: bool) -> HubResult<()> {
    use std::os::unix::fs::MetadataExt;

    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "symlink is not permitted in Hub data directory".to_string(),
        });
    }
    if expect_dir && !meta.is_dir() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected directory".to_string(),
        });
    }
    if !expect_dir && !meta.is_file() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected regular file".to_string(),
        });
    }

    let expected_uid = current_euid();
    if meta.uid() != expected_uid {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: format!(
                "owner uid {} does not match current user {}",
                meta.uid(),
                expected_uid
            ),
        });
    }

    let mode = meta.mode() & 0o777;
    if (mode & 0o077) != 0 {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: format!(
                "mode {:04o} exposes group/other permissions (expected {:04o})",
                mode,
                if expect_dir { 0o700 } else { 0o600 }
            ),
        });
    }

    Ok(())
}

#[cfg(windows)]
pub fn validate_private_path(path: &Path, expect_dir: bool) -> HubResult<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "symlink is not permitted in Hub data directory".to_string(),
        });
    }
    if expect_dir && !meta.is_dir() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected directory".to_string(),
        });
    }
    if !expect_dir && !meta.is_file() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected regular file".to_string(),
        });
    }

    let out = std::process::Command::new("icacls")
        .arg(path)
        .output()
        .map_err(|e| HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: format!("failed to inspect ACL via icacls: {e}"),
        })?;
    if !out.status.success() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "icacls inspection failed".to_string(),
        });
    }
    let text = String::from_utf8_lossy(&out.stdout).to_ascii_lowercase();
    for forbidden in ["everyone:", "builtin\\users:", "authenticated users:"] {
        if text.contains(forbidden) {
            return Err(HubError::InsecurePermissions {
                path: path.to_path_buf(),
                reason: format!("ACL exposes path to {forbidden}"),
            });
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn validate_private_path(path: &Path, expect_dir: bool) -> HubResult<()> {
    let meta = fs::symlink_metadata(path)?;
    if expect_dir && !meta.is_dir() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected directory".to_string(),
        });
    }
    if !expect_dir && !meta.is_file() {
        return Err(HubError::InsecurePermissions {
            path: path.to_path_buf(),
            reason: "expected regular file".to_string(),
        });
    }
    Ok(())
}

/// Writes bytes to a file with strict `0600` permissions on Unix or private ACL on Windows.
pub fn write_private_file(path: &Path, data: &[u8]) -> HubResult<()> {
    if let Some(parent) = path.parent()
        && !parent.exists()
    {
        create_private_dir(parent)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(data)?;
        file.flush()?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(windows)]
    {
        let mut file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.write_all(data)?;
        file.flush()?;
        drop(file);
        tighten_windows_acl(path, false)?;
    }
    #[cfg(not(any(unix, windows)))]
    {
        let mut file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        file.write_all(data)?;
        file.flush()?;
    }
    Ok(())
}

pub fn enforce_file_mode_0600(path: &Path) -> HubResult<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if path.exists() {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        }
    }
    #[cfg(windows)]
    {
        if path.exists() {
            tighten_windows_acl(path, false)?;
        }
    }
    #[cfg(not(any(unix, windows)))]
    let _ = path;
    Ok(())
}

/// Enforces private permissions (`0600` on Unix, owner-only ACL on Windows) on `hub.sqlite`,
/// `hub.sqlite-wal`, and `hub.sqlite-shm` (P2-02).
pub fn enforce_sqlite_sidecar_modes(db_path: &Path) -> HubResult<()> {
    enforce_file_mode_0600(db_path)?;
    let wal = db_path.with_extension("sqlite-wal");
    if wal.exists() {
        enforce_file_mode_0600(&wal)?;
    }
    let shm = db_path.with_extension("sqlite-shm");
    if shm.exists() {
        enforce_file_mode_0600(&shm)?;
    }
    Ok(())
}

/// Replaces the user's home directory prefix with `~` for display in protocol responses.
pub fn display_path_with_tilde(path: &Path) -> String {
    if let Some(home) = dirs::home_dir()
        && let Ok(rest) = path.strip_prefix(&home)
    {
        if rest.as_os_str().is_empty() {
            return "~".to_string();
        }
        return format!("~/{}", rest.to_string_lossy());
    }
    path.to_string_lossy().into_owned()
}

/// Expands a leading `~` or `~/` using the current user's home directory.
pub fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = dirs::home_dir()
    {
        return home;
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = dirs::home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(raw)
}

/// Canonicalizes a path relative to `base` and guarantees the resolved target stays
/// strictly within at least one canonicalized root in `allowed_roots` (03-hub.md section 8).
///
/// Correctly handles:
/// - macOS `/var` -> `/private/var` symlinks even for non-existent children (P3-02)
/// - dangling symlinks pointing outside allowed roots -> `PATH_OUTSIDE_ROOT` (P2-06)
pub fn resolve_within_roots(
    allowed_roots: &[PathBuf],
    base: &Path,
    requested: &str,
) -> HubResult<PathBuf> {
    if requested.contains('\0') {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "path contains NUL byte",
        ));
    }

    let canon_roots: Vec<PathBuf> = allowed_roots
        .iter()
        .filter_map(|r| fs::canonicalize(r).ok())
        .collect();
    if canon_roots.is_empty() {
        return Err(HubError::protocol(
            ErrorCode::PathOutsideRoot,
            "no allowed roots are configured",
        ));
    }

    let expanded = expand_tilde(requested);
    let candidate = if requested.is_empty() || requested == "." {
        base.to_path_buf()
    } else if expanded.is_absolute() {
        expanded
    } else {
        base.join(expanded)
    };

    let canonical = match fs::canonicalize(&candidate) {
        Ok(c) => c,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let resolved = resolve_symlinks_and_normalize(&candidate)?;
            if !canon_roots.iter().any(|r| resolved.starts_with(r)) {
                return Err(HubError::protocol(
                    ErrorCode::PathOutsideRoot,
                    "requested path is outside allowed roots",
                ));
            }
            return Err(HubError::protocol(
                ErrorCode::NotFound,
                "requested path does not exist",
            ));
        }
        Err(_) => {
            return Err(HubError::protocol(
                ErrorCode::PathOutsideRoot,
                "requested path cannot be resolved within allowed roots",
            ));
        }
    };

    if canon_roots.iter().any(|r| canonical.starts_with(r)) {
        Ok(canonical)
    } else {
        Err(HubError::protocol(
            ErrorCode::PathOutsideRoot,
            "requested path escapes allowed roots",
        ))
    }
}

/// Incrementally resolves symlinks (including ancestor symlinks like `/var` -> `/private/var`
/// and dangling symlinks) and normalizes `.` / `..` without requiring the final target to exist.
fn resolve_symlinks_and_normalize(path: &Path) -> HubResult<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };

    let mut queue: VecDeque<std::ffi::OsString> = VecDeque::new();
    let mut cur = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => cur.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => queue.push_back(std::ffi::OsString::from("..")),
            Component::Normal(s) => queue.push_back(s.to_os_string()),
        }
    }

    let mut hops = 0usize;
    while let Some(seg) = queue.pop_front() {
        if seg == ".." {
            cur.pop();
            continue;
        }
        cur.push(&seg);
        if let Ok(meta) = fs::symlink_metadata(&cur)
            && meta.file_type().is_symlink()
        {
            hops += 1;
            if hops > MAX_SYMLINK_HOPS {
                return Err(HubError::protocol(
                    ErrorCode::PathOutsideRoot,
                    "symlink resolution exceeded maximum depth",
                ));
            }
            let target = fs::read_link(&cur).map_err(|_| {
                HubError::protocol(ErrorCode::PathOutsideRoot, "failed to read symlink target")
            })?;
            cur.pop();
            let mut prefix_items = Vec::new();
            for tc in target.components() {
                match tc {
                    Component::Prefix(p) => {
                        cur.clear();
                        cur.push(p.as_os_str());
                    }
                    Component::RootDir => {
                        if cfg!(unix) {
                            cur.clear();
                        }
                        cur.push(tc.as_os_str());
                    }
                    Component::CurDir => {}
                    Component::ParentDir => prefix_items.push(std::ffi::OsString::from("..")),
                    Component::Normal(s) => prefix_items.push(s.to_os_string()),
                }
            }
            for item in prefix_items.into_iter().rev() {
                queue.push_front(item);
            }
        }
    }

    Ok(cur)
}

/// Validates protocol identifiers matching `[A-Za-z0-9_-]{1,64}` (02-protocol.md section 12).
pub fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
