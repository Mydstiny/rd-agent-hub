use crate::error::{HubError, HubResult};
use crate::paths::{HubPaths, write_private_file};
use crate::pki::sha256_hex;
use crate::storage::{BlobRow, Database, now_ms};
use hub_proto::{
    BlobBeginParams, BlobBeginResult, BlobRef, ErrorCode, MAX_BLOB_DOWNLOAD_BYTES,
    MAX_FILE_UPLOAD_BYTES, MAX_IMAGE_UPLOAD_BYTES,
};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use ulid::Ulid;

const PENDING_UPLOAD_TTL_MS: i64 = 3600 * 1000;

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

    pub fn is_allowed_mime(mime: &str) -> bool {
        let base = mime
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        matches!(
            base.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "image/heic" | "application/pdf"
        ) || base.starts_with("text/")
    }

    pub fn is_image_mime(mime: &str) -> bool {
        let base = mime
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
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
            let Some(item) = guard.remove(upload_id) else {
                return Err(HubError::protocol(
                    ErrorCode::NotFound,
                    "unknown or expired uploadId",
                ));
            };
            item
        };

        if pending.device_id != device_id {
            return Err(HubError::protocol(
                ErrorCode::Forbidden,
                "uploadId belongs to another device",
            ));
        }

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

        let target = self.blob_path(&actual_sha);
        if !target.exists() {
            write_private_file(&target, bytes)?;
        }

        let row = BlobRow {
            id: actual_sha.clone(),
            mime: pending.mime.clone(),
            size: pending.size,
            name: Some(pending.name.clone()),
            created_at: now_ms(),
            ref_count: 0,
            upload_state: "ready".to_string(),
        };
        db.upsert_blob(&row)?;

        Ok(BlobRef::from(row))
    }

    pub fn get_blob(&self, db: &Database, id: &str) -> HubResult<(String, Vec<u8>)> {
        let sha = id.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha) {
            return Err(HubError::protocol(ErrorCode::NotFound, "invalid blob id"));
        }
        let Some(row) = db.get_blob(&sha)? else {
            return Err(HubError::protocol(ErrorCode::NotFound, "blob not found"));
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
