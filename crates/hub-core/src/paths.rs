use crate::error::{HubError, HubResult};
use hub_proto::ErrorCode;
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

pub fn is_ignored_browse_dir(name: &str) -> bool {
    name.starts_with('.') || IGNORED_BROWSE_DIRS.contains(&name)
}

/// Manages the Hub data directory layout and POSIX permission enforcement (03-hub.md section 3).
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

    pub fn blobs_dir(&self) -> PathBuf {
        self.root.join("blobs")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.root.join("logs")
    }

    /// Creates required directories with `0700` permissions and fail-closed validates
    /// ownership and permissions on the data root, subdirectories, and existing sensitive files.
    pub fn ensure_and_validate(&self) -> HubResult<()> {
        let dirs_to_check = [
            self.root.clone(),
            self.pki_dir(),
            self.blobs_dir(),
            self.logs_dir(),
        ];

        for dir in &dirs_to_check {
            if dir.exists() {
                validate_private_path(dir, true)?;
            } else {
                create_private_dir(dir)?;
                validate_private_path(dir, true)?;
            }
        }

        let sensitive_files = [
            self.config_file(),
            self.db_file(),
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

#[cfg(not(unix))]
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

#[cfg(not(unix))]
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

/// Writes bytes to a file with strict `0600` permissions on Unix.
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
    #[cfg(not(unix))]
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
    #[cfg(not(unix))]
    let _ = path;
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
        // Reject explicit traversal if base itself is not canonicalized yet, still resolve via canonicalize.
        base.join(expanded)
    };

    // First verify logical normalization doesn't escape if target doesn't exist yet.
    let canonical = match fs::canonicalize(&candidate) {
        Ok(c) => c,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            // Check lexical parent to distinguish PATH_OUTSIDE_ROOT from NOT_FOUND.
            let lex = lexical_normalize(&candidate);
            let inside_lex = canon_roots.iter().any(|r| lex.starts_with(r));
            if !inside_lex {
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

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    out
}

/// Validates protocol identifiers matching `[A-Za-z0-9_-]{1,64}` (02-protocol.md section 12).
pub fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
