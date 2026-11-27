use crate::blobs::BlobStore;
use crate::error::{HubError, HubResult};
use crate::git::store_internal_blob;
use crate::paths::resolve_within_roots;
use crate::storage::Database;
use hub_proto::{
    ErrorCode, FsEntry, FsListResult, FsReadResult, FsSearchResult, MAX_BLOB_DOWNLOAD_BYTES,
    MAX_FS_READ_BYTES,
};
use ignore::WalkBuilder;
use nucleo_matcher::pattern::{CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config as MatcherConfig, Matcher, Utf32Str};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

const MAX_LIST_ENTRIES: usize = 1_000;
const MAX_SEARCH_SCAN_FILES: usize = 200_000;
const BINARY_PROBE_BYTES: usize = 8 * 1024;

/// Resolves `requested` strictly within `base_dir` (which is an authorized project or worktree root).
pub fn resolve_within_base(base_dir: &Path, requested: &str) -> HubResult<PathBuf> {
    let canon_base = fs::canonicalize(base_dir)
        .map_err(|_| HubError::protocol(ErrorCode::NotFound, "base directory does not exist"))?;
    resolve_within_roots(std::slice::from_ref(&canon_base), &canon_base, requested)
}

/// Implements `fs.list` (03-hub.md section 10):
/// respects `.gitignore`, hides `.git`, excludes escaping symlinks, directories first sorted by name, max 1000 items.
pub fn fs_list(
    base_dir: &Path,
    rel_path: &str,
    changed_paths: &HashSet<String>,
) -> HubResult<FsListResult> {
    let canon_base = fs::canonicalize(base_dir)
        .map_err(|_| HubError::protocol(ErrorCode::NotFound, "project directory does not exist"))?;
    let target = resolve_within_base(&canon_base, rel_path)?;
    if !target.is_dir() {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "fs.list target must be a directory",
        ));
    }

    let walker = WalkBuilder::new(&target)
        .max_depth(Some(1))
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .require_git(false)
        .follow_links(false)
        .build();

    let mut entries = Vec::new();
    for entry in walker.flatten() {
        let path = entry.path();
        if path == target {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == ".git" {
            continue;
        }

        // Verify canonical path stays within base_dir (reject symlinks escaping root)
        let Ok(canon_child) = fs::canonicalize(path) else {
            continue;
        };
        if !canon_child.starts_with(&canon_base) {
            continue;
        }

        let is_dir = canon_child.is_dir();
        let size = if is_dir {
            None
        } else {
            fs::metadata(&canon_child).ok().map(|m| m.len())
        };

        let rel_from_base = canon_child
            .strip_prefix(&canon_base)
            .ok()
            .map(|p| p.to_string_lossy().replace('\\', "/"));
        let is_changed = rel_from_base.as_deref().is_some_and(|r| {
            changed_paths.contains(r)
                || (is_dir
                    && changed_paths
                        .iter()
                        .any(|c| c.starts_with(&format!("{r}/"))))
        });

        entries.push(FsEntry {
            name,
            dir: is_dir,
            size,
            changed: if is_changed { Some(true) } else { None },
        });
    }

    entries.sort_by(|a, b| b.dir.cmp(&a.dir).then_with(|| a.name.cmp(&b.name)));
    entries.truncate(MAX_LIST_ENTRIES);
    Ok(FsListResult { entries })
}

/// Implements `fs.read` (03-hub.md section 10):
/// text preview up to 512 KiB, images returned as BlobRef, binary files rejected with `FILE_NOT_PREVIEWABLE`.
pub fn fs_read(
    base_dir: &Path,
    rel_path: &str,
    max_bytes: Option<usize>,
    blobs: &BlobStore,
    db: &Database,
) -> HubResult<FsReadResult> {
    let target = resolve_within_base(base_dir, rel_path)?;
    if !target.is_file() {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "fs.read target must be a regular file",
        ));
    }

    let ext = target
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    if let Some(img_mime) = image_mime_for_ext(&ext) {
        let meta = fs::metadata(&target)?;
        if meta.len() as usize > MAX_BLOB_DOWNLOAD_BYTES {
            return Err(HubError::protocol(
                ErrorCode::FileTooLarge,
                "image file exceeds 16 MiB download limit",
            ));
        }
        let bytes = fs::read(&target)?;
        let name = target
            .file_name()
            .and_then(|s| s.to_str())
            .map(ToString::to_string);
        let blob = store_internal_blob(blobs, db, &bytes, img_mime, name)?;
        return Ok(FsReadResult {
            text: None,
            blob: Some(blob),
            truncated: false,
            lang: None,
        });
    }

    let limit = max_bytes
        .unwrap_or(MAX_FS_READ_BYTES)
        .clamp(1, MAX_FS_READ_BYTES);
    let mut file = File::open(&target)?;
    let mut buf = Vec::with_capacity((limit + 1).min(64 * 1024));
    file.by_ref()
        .take((limit + 1) as u64)
        .read_to_end(&mut buf)?;

    let probe_len = buf.len().min(BINARY_PROBE_BYTES);
    if buf[..probe_len].contains(&0) {
        return Err(HubError::protocol(
            ErrorCode::FileNotPreviewable,
            "binary file cannot be previewed as text",
        ));
    }

    let truncated = buf.len() > limit;
    if truncated {
        buf.truncate(limit);
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    let lang = detect_language(&target, &ext);

    Ok(FsReadResult {
        text: Some(text),
        blob: None,
        truncated,
        lang,
    })
}

/// Implements `fs.search` (03-hub.md section 10):
/// `.gitignore`-aware walk + `nucleo-matcher` fuzzy path scoring, capped at 200,000 scanned files.
pub fn fs_search(base_dir: &Path, query: &str, limit: Option<usize>) -> HubResult<FsSearchResult> {
    let canon_base = fs::canonicalize(base_dir)
        .map_err(|_| HubError::protocol(ErrorCode::NotFound, "project directory does not exist"))?;
    let max_results = limit.unwrap_or(20).clamp(1, 200);
    let trimmed = query.trim();

    let walker = WalkBuilder::new(&canon_base)
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .require_git(false)
        .follow_links(false)
        .filter_entry(|e| e.file_name() != ".git")
        .build();

    let mut candidates = Vec::new();
    let mut partial = false;
    for entry in walker.flatten() {
        let path = entry.path();
        if path == canon_base || !entry.file_type().is_some_and(|ft| ft.is_file()) {
            continue;
        }
        if candidates.len() >= MAX_SEARCH_SCAN_FILES {
            partial = true;
            break;
        }
        if let Ok(rel) = path.strip_prefix(&canon_base) {
            candidates.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }

    if trimmed.is_empty() {
        candidates.sort();
        candidates.truncate(max_results);
        return Ok(FsSearchResult {
            paths: candidates,
            partial: if partial { Some(true) } else { None },
        });
    }

    let mut matcher = Matcher::new(MatcherConfig::DEFAULT.match_paths());
    let pattern = Pattern::parse(trimmed, CaseMatching::Smart, Normalization::Smart);
    let mut utf32_buf = Vec::new();
    let mut scored: Vec<(u32, String)> = Vec::new();

    for rel in candidates {
        let haystack = Utf32Str::new(&rel, &mut utf32_buf);
        if let Some(score) = pattern.score(haystack, &mut matcher) {
            scored.push((score, rel));
        }
    }

    scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.len().cmp(&b.1.len()))
            .then_with(|| a.1.cmp(&b.1))
    });
    let paths: Vec<String> = scored
        .into_iter()
        .take(max_results)
        .map(|(_, p)| p)
        .collect();

    Ok(FsSearchResult {
        paths,
        partial: if partial { Some(true) } else { None },
    })
}

fn image_mime_for_ext(ext: &str) -> Option<&'static str> {
    match ext {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "svg" => Some("image/svg+xml"),
        _ => None,
    }
}

fn detect_language(path: &Path, ext: &str) -> Option<String> {
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if fname == "dockerfile" {
        return Some("dockerfile".to_string());
    }
    if fname == "makefile" {
        return Some("makefile".to_string());
    }
    let lang = match ext {
        "rs" => "rust",
        "ts" | "tsx" | "mts" | "cts" => "typescript",
        "ets" => "arkts",
        "js" | "jsx" | "mjs" | "cjs" => "javascript",
        "svelte" => "svelte",
        "py" => "python",
        "go" => "go",
        "c" | "h" => "c",
        "cc" | "cpp" | "cxx" | "hpp" => "cpp",
        "java" => "java",
        "kt" => "kotlin",
        "swift" => "swift",
        "json" | "json5" | "jsonc" => "json",
        "toml" => "toml",
        "yaml" | "yml" => "yaml",
        "md" | "markdown" => "markdown",
        "sh" | "bash" | "zsh" => "shell",
        "sql" => "sql",
        "html" | "htm" => "html",
        "css" | "scss" => "css",
        "xml" => "xml",
        "diff" | "patch" => "diff",
        _ => return None,
    };
    Some(lang.to_string())
}
