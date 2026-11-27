use crate::geometry::{
    CAPTURE_FRAME_EPSILON, map_rect_to_capture_px, match_display_candidates, rect_matches_within,
};
use crate::{
    CaptureKind, DisplayCandidate, FocusKind, PermissionState, TextHelperBackend, is_valid_reason,
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hub_proto::{
    TEXT_HELPER_LEASE_TTL_MS, TEXT_HELPER_MAX_LEASES_GLOBAL, TEXT_HELPER_MAX_LEASES_PER_DEVICE,
    TextHelperBindParams, TextHelperBindResult, TextHelperProtocol, TextHelperRect,
    TextHelperSnapshotParams, TextHelperSnapshotResult, TextHelperTarget,
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use ulid::Ulid;

pub const PENDING_BINDING_TTL_MS: i64 = 120_000;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn random_token_b64url(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(buf)
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[derive(Debug, Error)]
pub enum TextHelperError {
    #[error("invalid request: {0}")]
    BadRequest(String),
    #[error("capture binding mismatch: {0}")]
    CaptureBindingMismatch(String),
    #[error("text binding approval pending")]
    BindingPending { pending: Box<PendingTextBinding> },
    #[error("lease limit reached")]
    LeaseLimit,
    #[error("lease expired or invalid")]
    LeaseExpired,
    #[error("pending binding not found: {0}")]
    NotFound(String),
}

/// Persisted & approved capture binding for a `(device_id, protocol, connection_key, display, frame)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovedBinding {
    pub id: String,
    pub device_id: String,
    pub protocol: TextHelperProtocol,
    pub connection_key: String,
    pub display_id: u32,
    pub frame_width: u32,
    pub frame_height: u32,
    pub desktop_binding: String,
    pub capture_kind: CaptureKind,
    pub physical_frame: TextHelperRect,
    pub bound_display_id: Option<u32>,
    pub label: String,
    pub created_at: i64,
}

/// Pending user-confirmation card shown in the host tray panel when a device first binds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTextBinding {
    pub binding_id: String,
    pub device_id: String,
    pub device_name: String,
    pub protocol: TextHelperProtocol,
    pub connection_key: String,
    pub display_id: u32,
    pub frame_width: u32,
    pub frame_height: u32,
    pub protocol_session_id: String,
    pub desktop_binding: String,
    pub candidates: Vec<DisplayCandidate>,
    pub created_at: i64,
    pub expires_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperStatus {
    pub permission: PermissionState,
    pub active_leases: usize,
    pub pending_bindings: usize,
    pub desktop_id: String,
}

struct ActiveLease {
    device_id: String,
    conn_id: String,
    owner_nonce: String,
    protocol_session_id: String,
    binding: ApprovedBinding,
    expires_at: Instant,
    sequence: u64,
}

struct ManagerState {
    leases: HashMap<String, ActiveLease>,
    pending: HashMap<String, PendingTextBinding>,
}

/// Manages TextHelper leases, pending confirmation requests, and privacy-enforcing snapshot mapping.
pub struct TextHelperManager {
    runtime_token: String,
    backend: Arc<dyn TextHelperBackend>,
    ttl: Duration,
    max_per_device: usize,
    max_global: usize,
    state: Mutex<ManagerState>,
}

impl TextHelperManager {
    pub fn new(backend: Arc<dyn TextHelperBackend>) -> Self {
        Self::with_limits(
            backend,
            Duration::from_millis(TEXT_HELPER_LEASE_TTL_MS),
            TEXT_HELPER_MAX_LEASES_PER_DEVICE,
            TEXT_HELPER_MAX_LEASES_GLOBAL,
        )
    }

    pub fn with_limits(
        backend: Arc<dyn TextHelperBackend>,
        ttl: Duration,
        max_per_device: usize,
        max_global: usize,
    ) -> Self {
        Self {
            runtime_token: random_token_b64url(24),
            backend,
            ttl,
            max_per_device: max_per_device.max(1),
            max_global: max_global.max(1),
            state: Mutex::new(ManagerState {
                leases: HashMap::new(),
                pending: HashMap::new(),
            }),
        }
    }

    pub fn runtime_token(&self) -> &str {
        &self.runtime_token
    }

    pub fn backend(&self) -> &Arc<dyn TextHelperBackend> {
        &self.backend
    }

    pub fn permission_state(&self) -> PermissionState {
        self.backend.permission_state()
    }

    pub fn status(&self) -> TextHelperStatus {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        TextHelperStatus {
            permission: self.backend.permission_state(),
            active_leases: guard.leases.len(),
            pending_bindings: guard.pending.len(),
            desktop_id: self.backend.desktop_id(),
        }
    }

    pub fn active_lease_count(&self) -> usize {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        guard.leases.len()
    }

    pub fn list_pending_bindings(&self) -> Vec<PendingTextBinding> {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        let mut items: Vec<_> = guard.pending.values().cloned().collect();
        items.sort_by_key(|p| p.created_at);
        items
    }

    /// Validates `texthelper.bind` parameters per appendix-a B3 and HarmonyOS `RemoteTextHelperWirePolicy`.
    pub fn validate_bind_params(params: &TextHelperBindParams) -> Result<(), TextHelperError> {
        if params.connection_key.len() != 64
            || !params
                .connection_key
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(TextHelperError::BadRequest(
                "connectionKey must be 64 lowercase hex characters".to_string(),
            ));
        }
        if params.owner_nonce.is_empty()
            || params.owner_nonce.len() > 100
            || !params
                .owner_nonce
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(TextHelperError::BadRequest(
                "invalid ownerNonce format".to_string(),
            ));
        }
        if params.frame_width == 0
            || params.frame_width > 32_768
            || params.frame_height == 0
            || params.frame_height > 32_768
        {
            return Err(TextHelperError::BadRequest(
                "frameWidth and frameHeight must be between 1 and 32768".to_string(),
            ));
        }
        if params.protocol == TextHelperProtocol::Rdp {
            let valid = params
                .protocol_session_id
                .strip_prefix("rdp:")
                .is_some_and(|digits| {
                    !digits.is_empty()
                        && digits.len() <= 10
                        && digits.bytes().all(|b| b.is_ascii_digit())
                });
            if !valid {
                return Err(TextHelperError::BadRequest(
                    "rdp protocolSessionId must match rdp:<digits>".to_string(),
                ));
            }
        } else if !params.protocol_session_id.is_empty() {
            return Err(TextHelperError::BadRequest(
                "protocolSessionId must be empty for non-RDP protocols".to_string(),
            ));
        }
        Ok(())
    }

    /// Acquires or renews a TextHelper lease.
    /// If `approved_binding` is `None`, matches active displays against the stream frame:
    /// - No display matches within ±0.005 aspect ratio -> `CaptureBindingMismatch`.
    /// - >=1 display matches -> creates/refreshes a `PendingTextBinding` and returns `BindingPending`.
    pub fn bind(
        &self,
        device_id: &str,
        device_name: &str,
        conn_id: &str,
        params: &TextHelperBindParams,
        approved_binding: Option<ApprovedBinding>,
    ) -> Result<TextHelperBindResult, TextHelperError> {
        Self::validate_bind_params(params)?;

        let Some(binding) = approved_binding else {
            let displays = self.backend.active_displays();
            let candidates = match_display_candidates(
                &displays,
                params.display_id,
                params.frame_width,
                params.frame_height,
            );
            if candidates.is_empty() {
                return Err(TextHelperError::CaptureBindingMismatch(
                    "no active display matches the requested capture aspect ratio".to_string(),
                ));
            }

            let desktop_binding = self.backend.desktop_id();
            let now = now_ms();
            let mut guard = self.state.lock().unwrap();
            purge_expired(&mut guard);

            // Deduplicate identical pending requests from the same device & stream geometry.
            if let Some(existing) = guard.pending.values_mut().find(|p| {
                p.device_id == device_id
                    && p.protocol == params.protocol
                    && p.connection_key == params.connection_key
                    && p.display_id == params.display_id
                    && p.frame_width == params.frame_width
                    && p.frame_height == params.frame_height
            }) {
                existing.expires_at = now + PENDING_BINDING_TTL_MS;
                existing.candidates = candidates;
                return Err(TextHelperError::BindingPending {
                    pending: Box::new(existing.clone()),
                });
            }

            let pending = PendingTextBinding {
                binding_id: format!("tb_{}", Ulid::new()),
                device_id: device_id.to_string(),
                device_name: device_name.to_string(),
                protocol: params.protocol,
                connection_key: params.connection_key.clone(),
                display_id: params.display_id,
                frame_width: params.frame_width,
                frame_height: params.frame_height,
                protocol_session_id: params.protocol_session_id.clone(),
                desktop_binding,
                candidates,
                created_at: now,
                expires_at: now + PENDING_BINDING_TTL_MS,
            };
            guard
                .pending
                .insert(pending.binding_id.clone(), pending.clone());
            return Err(TextHelperError::BindingPending {
                pending: Box::new(pending),
            });
        };

        // Ensure the approved binding still matches the requested dimensions & connection key
        if binding.device_id != device_id
            || binding.protocol != params.protocol
            || binding.connection_key != params.connection_key
            || binding.display_id != params.display_id
            || binding.frame_width != params.frame_width
            || binding.frame_height != params.frame_height
        {
            return Err(TextHelperError::CaptureBindingMismatch(
                "approved binding does not match requested capture parameters".to_string(),
            ));
        }

        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);

        // Re-bind with same (device, owner_nonce) replaces prior lease cleanly (appendix-a B3).
        guard
            .leases
            .retain(|_, l| !(l.device_id == device_id && l.owner_nonce == params.owner_nonce));

        let per_device_count = guard
            .leases
            .values()
            .filter(|l| l.device_id == device_id)
            .count();
        if per_device_count >= self.max_per_device || guard.leases.len() >= self.max_global {
            return Err(TextHelperError::LeaseLimit);
        }

        let lease_id = random_token_b64url(32);
        let ttl_ms = self.ttl.as_millis() as u64;
        let desktop_binding = binding.desktop_binding.clone();
        let binding_id = binding.id.clone();

        guard.leases.insert(
            lease_id.clone(),
            ActiveLease {
                device_id: device_id.to_string(),
                conn_id: conn_id.to_string(),
                owner_nonce: params.owner_nonce.clone(),
                protocol_session_id: params.protocol_session_id.clone(),
                binding,
                expires_at: Instant::now() + self.ttl,
                sequence: 0,
            },
        );

        Ok(TextHelperBindResult {
            lease: lease_id,
            ttl_ms,
            runtime: self.runtime_token.clone(),
            desktop_binding,
            binding_id,
        })
    }

    /// Consumes a pending binding and builds the `ApprovedBinding` record to persist in SQLite.
    pub fn take_approved_binding(
        &self,
        binding_id: &str,
        candidate_index: Option<usize>,
    ) -> Result<ApprovedBinding, TextHelperError> {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        let pending = guard
            .pending
            .remove(binding_id)
            .ok_or_else(|| TextHelperError::NotFound(binding_id.to_string()))?;

        let idx = candidate_index.unwrap_or(0);
        let chosen = pending
            .candidates
            .get(idx)
            .or_else(|| pending.candidates.first())
            .ok_or_else(|| {
                TextHelperError::CaptureBindingMismatch("no display candidates available".into())
            })?;

        Ok(ApprovedBinding {
            id: pending.binding_id,
            device_id: pending.device_id,
            protocol: pending.protocol,
            connection_key: pending.connection_key,
            display_id: pending.display_id,
            frame_width: pending.frame_width,
            frame_height: pending.frame_height,
            desktop_binding: pending.desktop_binding,
            capture_kind: chosen.capture_kind,
            physical_frame: chosen.physical_frame,
            bound_display_id: chosen.display_id,
            label: chosen.label.clone(),
            created_at: now_ms(),
        })
    }

    pub fn deny_pending_binding(&self, binding_id: &str) -> bool {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        guard.pending.remove(binding_id).is_some()
    }

    /// Captures a privacy-redacted focus & geometry snapshot for an active lease.
    pub fn snapshot(
        &self,
        device_id: &str,
        params: &TextHelperSnapshotParams,
    ) -> Result<TextHelperSnapshotResult, TextHelperError> {
        if params.lease.is_empty()
            || params.lease.len() > 100
            || params.owner_nonce.is_empty()
            || params.owner_nonce.len() > 100
        {
            return Err(TextHelperError::BadRequest(
                "invalid lease or ownerNonce".to_string(),
            ));
        }

        // 1. Validate lease before calling backend
        let (binding, protocol_session_id) = {
            let mut guard = self.state.lock().unwrap();
            purge_expired(&mut guard);
            let Some(lease) = guard.leases.get(&params.lease) else {
                return Err(TextHelperError::LeaseExpired);
            };
            if lease.device_id != device_id || lease.owner_nonce != params.owner_nonce {
                return Err(TextHelperError::LeaseExpired);
            }
            (lease.binding.clone(), lease.protocol_session_id.clone())
        };

        // 2. Query OS accessibility / focus metadata outside the mutex
        let obs = self.backend.observe_focus();

        // 3. Re-validate lease and advance monotonic sequence WITHOUT renewing TTL (P1-19: ONLY bind() renews lease).
        let sequence = {
            let mut guard = self.state.lock().unwrap();
            purge_expired(&mut guard);
            let Some(lease) = guard.leases.get_mut(&params.lease) else {
                return Err(TextHelperError::LeaseExpired);
            };
            if lease.device_id != device_id || lease.owner_nonce != params.owner_nonce {
                return Err(TextHelperError::LeaseExpired);
            }
            lease.sequence += 1;
            lease.sequence
        };

        let make_result = |available: bool, reason: &str, focus: bool, geometry: bool, target| {
            TextHelperSnapshotResult {
                runtime: self.runtime_token.clone(),
                binding_id: binding.id.clone(),
                desktop_binding: binding.desktop_binding.clone(),
                protocol_session_id: protocol_session_id.clone(),
                display_id: binding.display_id,
                frame_width: binding.frame_width,
                frame_height: binding.frame_height,
                owner_nonce: params.owner_nonce.clone(),
                sequence,
                available,
                reason: reason.to_string(),
                focus,
                geometry,
                target,
            }
        };

        // Exact appendix-a B4 validation pipeline:
        // 1. Provider unavailable / permission denied / locked / screen_locked / unsupported
        if !obs.available {
            let reason = obs
                .reason
                .as_deref()
                .filter(|r| {
                    matches!(
                        *r,
                        "denied" | "unsupported" | "locked" | "screen_locked" | "unavailable"
                    )
                })
                .unwrap_or("unavailable");
            return Ok(make_result(false, reason, false, false, None));
        }

        // 2. RDP session match
        if binding.protocol == TextHelperProtocol::Rdp {
            let expected = obs
                .rdp_session_id
                .map(|id| format!("rdp:{id}"))
                .unwrap_or_default();
            if expected != protocol_session_id {
                return Ok(make_result(
                    false,
                    "protocol-session-mismatch",
                    false,
                    false,
                    None,
                ));
            }
        }

        // 3. Desktop ID match
        if obs.desktop_id != binding.desktop_binding {
            return Ok(make_result(false, "desktop-mismatch", false, false, None));
        }

        // 4. Enrolled capture frame still matches active monitor / desktop within 0.001
        let capture_ok =
            match binding.capture_kind {
                CaptureKind::Monitor => obs.capture_rects.iter().take(32).any(|r| {
                    rect_matches_within(*r, binding.physical_frame, CAPTURE_FRAME_EPSILON)
                }),
                CaptureKind::Desktop => rect_matches_within(
                    obs.desktop_rect,
                    binding.physical_frame,
                    CAPTURE_FRAME_EPSILON,
                ),
            };
        if !capture_ok {
            return Ok(make_result(false, "capture-mismatch", false, false, None));
        }

        // 5. Optional provider-reported display_id check
        if let Some(obs_disp) = obs.display_id
            && let Some(bound_disp) = binding.bound_display_id
            && obs_disp != bound_disp
        {
            return Ok(make_result(false, "display-mismatch", false, false, None));
        }

        // 6. Unknown control
        if obs.focus_kind == FocusKind::Unknown {
            return Ok(make_result(true, "unsupported-control", true, false, None));
        }

        // 7. Non-editable / readOnly / disabled / invisible
        if obs.focus_kind != FocusKind::Editable
            || !obs.editable
            || obs.read_only
            || !obs.enabled
            || !obs.visible
        {
            return Ok(make_result(true, "no-editable-focus", true, false, None));
        }

        // 8. Opaque focusToken salted with per-boot runtime token (64 lowercase hex)
        let Some(raw_token) = obs.raw_focus_token.as_deref() else {
            return Ok(make_result(false, "unavailable", false, false, None));
        };
        if raw_token.is_empty() || raw_token.len() > 512 {
            return Ok(make_result(false, "unavailable", false, false, None));
        }
        let salted_token = sha256_hex(format!("{}:{raw_token}", self.runtime_token).as_bytes());

        // 9. Map global physical rects into remote stream pixels `[0..frame_width, 0..frame_height]`
        let control_rect = obs.control_rect_px.and_then(|r| {
            map_rect_to_capture_px(
                r,
                binding.physical_frame,
                binding.frame_width,
                binding.frame_height,
            )
        });
        let caret_rect = obs.caret_rect_px.and_then(|r| {
            map_rect_to_capture_px(
                r,
                binding.physical_frame,
                binding.frame_width,
                binding.frame_height,
            )
        });

        if control_rect.is_none() && caret_rect.is_none() {
            return Ok(make_result(true, "outside-capture", true, false, None));
        }

        // 10. Ready — rebuild every field from scratch with strict constants (appendix-a B7)
        debug_assert!(is_valid_reason("ready"));
        let target = TextHelperTarget {
            focus_token: salted_token,
            editable: true,
            read_only: false,
            enabled: true,
            visible: true,
            input_kind: obs.input_kind,
            control_rect,
            caret_rect,
        };
        Ok(make_result(true, "ready", true, true, Some(target)))
    }

    pub fn release(&self, device_id: &str, lease_id: &str) -> bool {
        let mut guard = self.state.lock().unwrap();
        purge_expired(&mut guard);
        if guard
            .leases
            .get(lease_id)
            .is_some_and(|l| l.device_id == device_id)
        {
            guard.leases.remove(lease_id);
            true
        } else {
            false
        }
    }

    pub fn release_for_connection(&self, conn_id: &str) -> usize {
        let mut guard = self.state.lock().unwrap();
        let before = guard.leases.len();
        guard.leases.retain(|_, l| l.conn_id != conn_id);
        before - guard.leases.len()
    }

    pub fn release_for_device(&self, device_id: &str) -> usize {
        let mut guard = self.state.lock().unwrap();
        let before = guard.leases.len();
        guard.leases.retain(|_, l| l.device_id != device_id);
        guard.pending.retain(|_, p| p.device_id != device_id);
        before - guard.leases.len()
    }

    pub fn release_for_binding(&self, binding_id: &str) -> usize {
        let mut guard = self.state.lock().unwrap();
        let before = guard.leases.len();
        guard.leases.retain(|_, l| l.binding.id != binding_id);
        before - guard.leases.len()
    }

    pub fn release_all_leases(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.leases.clear();
    }
}

fn purge_expired(state: &mut ManagerState) {
    let now_inst = Instant::now();
    state.leases.retain(|_, l| l.expires_at > now_inst);
    let now = now_ms();
    state.pending.retain(|_, p| p.expires_at > now);
}
