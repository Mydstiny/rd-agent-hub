use crate::error::{HubError, HubResult};
use crate::paths::{HubPaths, write_private_file};
use crate::pki::sha256_hex;
use crate::storage::{BlobRow, Database, now_ms};
use crate::worktree::dir_size_bytes;
use hub_proto::{
    BlobBeginParams, BlobBeginResult, BlobRef, ErrorCode, Item, ItemPayload,
    MAX_BLOB_DOWNLOAD_BYTES, MAX_FILE_UPLOAD_BYTES, MAX_IMAGE_UPLOAD_BYTES,
};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use ulid::Ulid;

const PENDING_UPLOAD_TTL_MS: i64 = 3600 * 1000;
const MAX_PENDING_UPLOADS_TOTAL: usize = 64;
const MAX_PENDING_UPLOADS_PER_DEVICE: usize = 16;
const MAX_BLOBS_TOTAL_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone)]
struct PendingUpload {
    device_id: String,
    name: String,
    mime: String,
    size: u64,
    sha256: String,
    created_at: i64,
}

pub struct BlobStore {
    blobs_dir: PathBuf,
    pending: Mutex<HashMap<String, PendingUpload>>,
}

impl BlobStore {
    pub fn new(paths: &HubPaths) -> Self {
        Self {
            blobs_dir: paths.blobs_dir(),
            pending: Mutex::new(HashMap::new()),
        }
    }

    fn base_mime(mime: &str) -> String {
        mime.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    }

    pub fn is_allowed_mime(mime: &str) -> bool {
        let base = Self::base_mime(mime);
        matches!(
            base.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "application/pdf"
        ) || (cfg!(target_os = "macos") && base == "image/heic")
            || base.starts_with("text/")
    }

    pub fn is_image_mime(mime: &str) -> bool {
        let base = Self::base_mime(mime);
        matches!(
            base.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "image/heic"
        )
    }

    pub fn begin_upload(
        &self,
        device_id: &str,
        params: BlobBeginParams,
    ) -> HubResult<BlobBeginResult> {
        let base_mime = Self::base_mime(&params.mime);
        if base_mime == "image/heic" && !cfg!(target_os = "macos") {
            return Err(HubError::protocol(
                ErrorCode::BlobRejected,
                "image/heic is not supported on this platform",
            ));
        }
        if !Self::is_allowed_mime(&params.mime) {
            return Err(HubError::protocol(
                ErrorCode::BlobRejected,
                format!("unsupported MIME type: {}", params.mime),
            ));
        }

        let max_size = if Self::is_image_mime(&params.mime) {
            MAX_IMAGE_UPLOAD_BYTES as u64
        } else {
            MAX_FILE_UPLOAD_BYTES as u64
        };
        if params.size == 0 || params.size > max_size {
            return Err(HubError::protocol(
                ErrorCode::FileTooLarge,
                format!(
                    "blob size {} exceeds allowed range 1..={}",
                    params.size, max_size
                ),
            ));
        }

        let sha = params.sha256.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha) {
            return Err(HubError::protocol_with_data(
                ErrorCode::BadRequest,
                "sha256 must be 64 lowercase hex characters",
                serde_json::json!({ "field": "sha256" }),
            ));
        }

        let now = now_ms();
        let upload_id = Ulid::new().to_string();
        let mut guard = self.pending.lock().unwrap();
        guard.retain(|_, v| now.saturating_sub(v.created_at) < PENDING_UPLOAD_TTL_MS);
        let device_count = guard.values().filter(|v| v.device_id == device_id).count();
        if guard.len() >= MAX_PENDING_UPLOADS_TOTAL
            || device_count >= MAX_PENDING_UPLOADS_PER_DEVICE
        {
            return Err(HubError::protocol(
                ErrorCode::TooManyRequests,
                "too many pending blob uploads",
            ));
        }
        guard.insert(
            upload_id.clone(),
            PendingUpload {
                device_id: device_id.to_string(),
                name: params.name,
                mime: params.mime,
                size: params.size,
                sha256: sha,
                created_at: now,
            },
        );
        Ok(BlobBeginResult { upload_id })
    }

    pub fn complete_upload(
        &self,
        db: &Database,
        device_id: &str,
        upload_id: &str,
        bytes: &[u8],
    ) -> HubResult<BlobRef> {
        let pending = {
            let mut guard = self.pending.lock().unwrap();
            let Some(item) = guard.get(upload_id) else {
                return Err(HubError::protocol(
                    ErrorCode::NotFound,
                    "unknown or expired uploadId",
                ));
            };
            if item.device_id != device_id {
                return Err(HubError::protocol(
                    ErrorCode::Forbidden,
                    "uploadId belongs to another device",
                ));
            }
            guard.remove(upload_id).unwrap()
        };

        if now_ms().saturating_sub(pending.created_at) >= PENDING_UPLOAD_TTL_MS {
            return Err(HubError::protocol(
                ErrorCode::Expired,
                "upload reservation expired",
            ));
        }

        if bytes.len() as u64 != pending.size {
            return Err(HubError::protocol(
                ErrorCode::BlobRejected,
                format!(
                    "uploaded size {} does not match declared size {}",
                    bytes.len(),
                    pending.size
                ),
            ));
        }

        let actual_sha = sha256_hex(bytes);
        if actual_sha != pending.sha256 {
            return Err(HubError::protocol(
                ErrorCode::BlobRejected,
                "uploaded content SHA-256 mismatch",
            ));
        }

        let base_mime = Self::base_mime(&pending.mime);
        let (final_mime, final_bytes, final_sha, final_name) = if base_mime == "image/heic" {
            let converted = convert_heic_to_jpeg(&self.blobs_dir, bytes)?;
            if converted.len() > MAX_IMAGE_UPLOAD_BYTES {
                return Err(HubError::protocol(
                    ErrorCode::FileTooLarge,
                    "converted JPEG exceeds maximum image upload size",
                ));
            }
            let sha = sha256_hex(&converted);
            let name = if pending.name.to_ascii_lowercase().ends_with(".heic") {
                format!("{}.jpg", &pending.name[..pending.name.len() - 5])
            } else {
                pending.name.clone()
            };
            ("image/jpeg".to_string(), converted, sha, name)
        } else {
            (
                pending.mime.clone(),
                bytes.to_vec(),
                actual_sha,
                pending.name.clone(),
            )
        };

        let target = self.blob_path(&final_sha);
        if !target.exists() {
            let current_total = dir_size_bytes(&self.blobs_dir);
            if current_total.saturating_add(final_bytes.len() as u64) > MAX_BLOBS_TOTAL_BYTES {
                return Err(HubError::protocol(
                    ErrorCode::BlobRejected,
                    "blob storage quota exceeded (512 MiB)",
                ));
            }
            write_private_file(&target, &final_bytes)?;
        }

        let row = BlobRow {
            id: final_sha,
            mime: final_mime,
            size: final_bytes.len() as u64,
            name: Some(final_name),
            created_at: now_ms(),
            ref_count: 0,
            upload_state: "ready".to_string(),
        };
        db.upsert_blob(&row)?;

        Ok(BlobRef::from(row))
    }

    /// Images inside tool results (MCP screenshots, computer-use captures) are decoded by the adapters, which cannot
    /// reach this store: they wait in a bounded in-process spool under their content hash, the same id a stored blob
    /// gets. This moves one onto disk; `true` when the blob is in the store afterwards.
    pub fn adopt_tool_image(&self, db: &Database, id: &str) -> bool {
        if matches!(db.get_blob(id), Ok(Some(_))) {
            let _ = db.touch_blob(id);
            return true;
        }
        let Some(spooled) = hub_adapters::tool_results::take_spooled_tool_image(id) else {
            return false;
        };
        crate::git::store_internal_blob(self, db, &spooled.bytes, &spooled.mime, None).is_ok()
    }

    /// Persists the spooled images a timeline item refers to, so its references keep resolving after the spool
    /// has moved on.
    pub fn adopt_tool_images(&self, db: &Database, item: &Item) {
        if let ItemPayload::Tool {
            images: Some(images),
            ..
        } = &item.payload
        {
            for image in images {
                self.adopt_tool_image(db, &image.id);
            }
        }
    }

    pub fn get_blob(&self, db: &Database, id: &str) -> HubResult<(String, Vec<u8>)> {
        let sha = id.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha) {
            return Err(HubError::protocol(ErrorCode::NotFound, "invalid blob id"));
        }
        let row = match db.get_blob(&sha)? {
            Some(row) => row,
            // A screenshot a tool returned may still be waiting in the adapters' spool (see `adopt_tool_image`).
            None if self.adopt_tool_image(db, &sha) => db
                .get_blob(&sha)?
                .ok_or_else(|| HubError::protocol(ErrorCode::NotFound, "blob not found"))?,
            None => return Err(HubError::protocol(ErrorCode::NotFound, "blob not found")),
        };
        if row.size > MAX_BLOB_DOWNLOAD_BYTES as u64 {
            return Err(HubError::protocol(
                ErrorCode::FileTooLarge,
                "blob exceeds 16 MiB download limit",
            ));
        }
        let path = self.blob_path(&sha);
        let bytes = fs::read(&path)
            .map_err(|_| HubError::protocol(ErrorCode::NotFound, "blob file missing on disk"))?;
        if bytes.len() > MAX_BLOB_DOWNLOAD_BYTES {
            return Err(HubError::protocol(
                ErrorCode::FileTooLarge,
                "blob exceeds 16 MiB download limit",
            ));
        }
        Ok((row.mime, bytes))
    }

    pub fn blob_path(&self, id: &str) -> PathBuf {
        self.blobs_dir.join(id)
    }
}

pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(target_os = "macos")]
fn convert_heic_to_jpeg(work_dir: &std::path::Path, heic_bytes: &[u8]) -> HubResult<Vec<u8>> {
    struct CleanupPaths(Vec<PathBuf>);
    impl Drop for CleanupPaths {
        fn drop(&mut self) {
            for p in &self.0 {
                let _ = fs::remove_file(p);
            }
        }
    }

    let id = Ulid::new().to_string();
    let in_path = work_dir.join(format!(".tmp-heic-{id}.heic"));
    let out_path = work_dir.join(format!(".tmp-heic-{id}.jpg"));
    let _cleanup = CleanupPaths(vec![in_path.clone(), out_path.clone()]);
    write_private_file(&in_path, heic_bytes)?;

    let status = std::process::Command::new("/usr/bin/sips")
        .args(["-s", "format", "jpeg"])
        .arg(&in_path)
        .arg("--out")
        .arg(&out_path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(|e| {
            HubError::protocol(
                ErrorCode::BlobRejected,
                format!("HEIC conversion failed: {e}"),
            )
        })?;
    if !status.success() {
        return Err(HubError::protocol(
            ErrorCode::BlobRejected,
            "failed to convert image/heic to JPEG",
        ));
    }
    fs::read(&out_path).map_err(|_| {
        HubError::protocol(
            ErrorCode::BlobRejected,
            "converted JPEG output missing after sips",
        )
    })
}

#[cfg(not(target_os = "macos"))]
fn convert_heic_to_jpeg(_work_dir: &std::path::Path, _heic_bytes: &[u8]) -> HubResult<Vec<u8>> {
    Err(HubError::protocol(
        ErrorCode::BlobRejected,
        "image/heic is not supported on this platform",
    ))
}
