use crate::error::{HubError, HubResult};
use crate::pki::{PkiManager, ValidatedCsr, compute_sas, sha256_hex};
use crate::storage::{Database, DeviceRecord, now_ms, now_secs};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hub_proto::{
    DeviceKind, DeviceRole, ErrorCode, INVITE_TTL_SECS, MAX_PAIRED_DEVICES, PROTOCOL_VERSION,
    PairAddress, PairFinishPendingResponse, PairFinishRequest, PairInvitePayload, PairRequest,
    PairResponse, PairRevealRequest, PairRevealResponse, PairStartRequest, PairStartResponse,
};
use qrcode::QrCode;
use qrcode::render::unicode;
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use ulid::Ulid;

pub const PAIR_RATE_LIMIT_MAX_PER_MIN: usize = 5;
pub const PAIR_FINISH_LONG_POLL_SECS: u64 = 25;

#[derive(Debug, Clone)]
pub struct GeneratedInvite {
    pub payload: PairInvitePayload,
    pub uri: String,
    pub qr_unicode: String,
    pub expires_at: u64,
}

#[derive(Debug, Clone)]
pub struct PendingPairView {
    pub pair_id: String,
    pub device_name: String,
    pub device_kind: DeviceKind,
    pub sas: Option<String>,
    pub expires_at: u64,
    pub decision: PendingPairDecision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingPairDecision {
    Pending,
    Approved,
    Denied,
}

struct PendingDiscoveryPair {
    pair_id: String,
    device_name: String,
    device_kind: DeviceKind,
    validated_csr: ValidatedCsr,
    commit_raw: [u8; 32],
    hub_nonce_raw: [u8; 32],
    sas: Option<String>,
    expires_at: u64,
    decision: PendingPairDecision,
}

pub enum PairFinishOutcome {
    Completed(PairResponse),
    Pending(PairFinishPendingResponse),
}

pub struct PairingManager {
    rate_limiter: Mutex<HashMap<IpAddr, VecDeque<Instant>>>,
    pending_pair: Mutex<Option<PendingDiscoveryPair>>,
    pair_notify: Arc<Notify>,
}

impl Default for PairingManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PairingManager {
    pub fn new() -> Self {
        Self {
            rate_limiter: Mutex::new(HashMap::new()),
            pending_pair: Mutex::new(None),
            pair_notify: Arc::new(Notify::new()),
        }
    }

    /// Enforces 5 requests/minute per peer IP on `/v2/pair` and `/v2/pair/start` (03-hub.md section 6).
    pub fn check_rate_limit(&self, peer_ip: IpAddr) -> HubResult<()> {
        let normalized_ip = match peer_ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(peer_ip),
            IpAddr::V4(_) => peer_ip,
        };
        let now = Instant::now();
        let window = Duration::from_secs(60);
        let mut map = self.rate_limiter.lock().unwrap();
        let entries = map.entry(normalized_ip).or_default();
        while let Some(&front) = entries.front() {
            if now.duration_since(front) >= window {
                entries.pop_front();
            } else {
                break;
            }
        }
        if entries.len() >= PAIR_RATE_LIMIT_MAX_PER_MIN {
            return Err(HubError::protocol(
                ErrorCode::TooManyRequests,
                "pairing rate limit exceeded (5/min per IP)",
            ));
        }
        entries.push_back(now);
        Ok(())
    }

    /// Generates a single-use 120s QR/link invite and persists only SHA-256(code) in SQLite.
    pub fn create_invite(
        &self,
        db: &Database,
        pki: &PkiManager,
        host_name: &str,
        port: u16,
        addresses: Vec<PairAddress>,
    ) -> HubResult<GeneratedInvite> {
        let mut raw_code = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut raw_code);
        let code = URL_SAFE_NO_PAD.encode(raw_code);
        let code_hash = sha256_hex(code.as_bytes());
        let expires_at = now_secs() + INVITE_TTL_SECS;

        db.replace_invite(&code_hash, expires_at as i64)?;

        let payload = PairInvitePayload {
            v: PROTOCOL_VERSION,
            i: pki.instance_id().to_string(),
            n: host_name.to_string(),
            p: port,
            c: pki.ca_fingerprint_b64url(),
            k: code,
            e: expires_at,
            a: addresses.into_iter().take(8).collect(),
        };

        let json = serde_json::to_vec(&payload)?;
        let encoded = URL_SAFE_NO_PAD.encode(json);
        let uri = format!("rdhub://pair?d={encoded}");

        let qr_unicode = QrCode::new(uri.as_bytes())
            .map(|q| {
                q.render::<unicode::Dense1x2>()
                    .dark_color(unicode::Dense1x2::Light)
                    .light_color(unicode::Dense1x2::Dark)
                    .build()
            })
            .unwrap_or_default();

        Ok(GeneratedInvite {
            payload,
            uri,
            qr_unicode,
            expires_at,
        })
    }

    /// Handles `POST /v2/pair` (02-protocol.md section 4.1):
    /// validates name & CSR, checks `< 16` devices, atomically burns invite BEFORE signing CSR.
    pub fn redeem_qr_pair(
        &self,
        db: &Database,
        pki: &PkiManager,
        host_name: &str,
        addresses: Vec<PairAddress>,
        req: PairRequest,
    ) -> HubResult<PairResponse> {
        validate_device_name(&req.name)?;
        let validated_csr = pki.validate_csr(&req.csr)?;

        if db.count_active_devices()? >= MAX_PAIRED_DEVICES {
            return Err(HubError::protocol(
                ErrorCode::PairLimit,
                "maximum paired devices limit (16) reached",
            ));
        }

        let code_hash = sha256_hex(req.code.as_bytes());
        match db.consume_invite(&code_hash, now_secs() as i64)? {
            None => {
                return Err(HubError::protocol(
                    ErrorCode::PairCodeInvalid,
                    "invalid or already used pairing code",
                ));
            }
            Some(false) => {
                return Err(HubError::protocol(
                    ErrorCode::PairExpired,
                    "pairing invite has expired",
                ));
            }
            Some(true) => {}
        }

        finalize_new_device(
            db,
            pki,
            host_name,
            addresses,
            &req.name,
            req.kind,
            &validated_csr,
        )
    }

    /// Handles `POST /v2/pair/start` (02-protocol.md section 4.2).
    pub fn start_discovery_pair(
        &self,
        db: &Database,
        pki: &PkiManager,
        discovery_enabled: bool,
        req: PairStartRequest,
    ) -> HubResult<PairStartResponse> {
        if !discovery_enabled {
            return Err(HubError::protocol(
                ErrorCode::PairDisabled,
                "discovery pairing is disabled",
            ));
        }
        validate_device_name(&req.name)?;
        let validated_csr = pki.validate_csr(&req.csr)?;

        let commit_bytes = URL_SAFE_NO_PAD
            .decode(req.commit.as_bytes())
            .map_err(|_| HubError::protocol(ErrorCode::BadRequest, "invalid base64url commit"))?;
        let commit_raw: [u8; 32] = commit_bytes.try_into().map_err(|_| {
            HubError::protocol(ErrorCode::BadRequest, "commit must decode to 32 bytes")
        })?;

        if db.count_active_devices()? >= MAX_PAIRED_DEVICES {
            return Err(HubError::protocol(
                ErrorCode::PairLimit,
                "maximum paired devices limit (16) reached",
            ));
        }

        let now = now_secs();
        let mut slot = self.pending_pair.lock().unwrap();
        if let Some(existing) = slot.as_ref() {
            if existing.expires_at > now {
                return Err(HubError::protocol(
                    ErrorCode::PairBusy,
                    "another discovery pairing request is already active",
                ));
            }
            *slot = None;
        }

        let pair_id = Ulid::new().to_string();
        let mut hub_nonce_raw = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut hub_nonce_raw);
        let hub_nonce = URL_SAFE_NO_PAD.encode(hub_nonce_raw);
        let expires = now + INVITE_TTL_SECS;

        *slot = Some(PendingDiscoveryPair {
            pair_id: pair_id.clone(),
            device_name: req.name,
            device_kind: req.kind,
            validated_csr,
            commit_raw,
            hub_nonce_raw,
            sas: None,
            expires_at: expires,
            decision: PendingPairDecision::Pending,
        });

        Ok(PairStartResponse {
            pair_id,
            hub_nonce,
            expires,
            instance: pki.instance_id().to_string(),
        })
    }

    /// Handles `POST /v2/pair/reveal` (02-protocol.md section 4.2).
    pub fn reveal_discovery_pair(
        &self,
        pki: &PkiManager,
        req: PairRevealRequest,
    ) -> HubResult<PairRevealResponse> {
        let phone_nonce_bytes =
            URL_SAFE_NO_PAD
                .decode(req.phone_nonce.as_bytes())
                .map_err(|_| {
                    HubError::protocol(ErrorCode::BadRequest, "invalid base64url phoneNonce")
                })?;
        let phone_nonce_raw: [u8; 32] = phone_nonce_bytes.try_into().map_err(|_| {
            HubError::protocol(ErrorCode::BadRequest, "phoneNonce must decode to 32 bytes")
        })?;

        let now = now_secs();
        let mut slot = self.pending_pair.lock().unwrap();
        let Some(pending) = slot.as_mut() else {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "no active pairing session",
            ));
        };
        if pending.pair_id != req.pair_id {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "unknown or expired pairId",
            ));
        }
        if pending.expires_at <= now {
            *slot = None;
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "pairing session expired",
            ));
        }
        if pending.decision != PendingPairDecision::Pending {
            return Err(HubError::protocol(
                ErrorCode::BadRequest,
                "pairing session has already been decided",
            ));
        }

        let actual_commit: [u8; 32] = Sha256::digest(phone_nonce_raw).into();
        if actual_commit != pending.commit_raw {
            *slot = None;
            self.pair_notify.notify_waiters();
            return Err(HubError::protocol(
                ErrorCode::PairCommitMismatch,
                "phoneNonce does not match committed hash",
            ));
        }

        let sas = compute_sas(
            pki.ca_der(),
            &pending.validated_csr.csr_der,
            &pending.hub_nonce_raw,
            &phone_nonce_raw,
        );
        pending.sas = Some(sas);
        Ok(PairRevealResponse { ok: true })
    }

    pub fn pending_pair_view(&self) -> Option<PendingPairView> {
        let now = now_secs();
        let slot = self.pending_pair.lock().unwrap();
        let p = slot.as_ref()?;
        if p.expires_at <= now {
            return None;
        }
        Some(PendingPairView {
            pair_id: p.pair_id.clone(),
            device_name: p.device_name.clone(),
            device_kind: p.device_kind,
            sas: p.sas.clone(),
            expires_at: p.expires_at,
            decision: p.decision,
        })
    }

    pub fn approve_pending_pair(&self, pair_id: &str) -> HubResult<()> {
        let now = now_secs();
        let mut slot = self.pending_pair.lock().unwrap();
        let Some(pending) = slot.as_mut() else {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "no pending pairing request",
            ));
        };
        if pending.pair_id != pair_id || pending.expires_at <= now {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "pending pairing request not found or expired",
            ));
        }
        if pending.sas.is_none() {
            return Err(HubError::protocol(
                ErrorCode::BadRequest,
                "pairing request has not completed reveal yet",
            ));
        }
        pending.decision = PendingPairDecision::Approved;
        self.pair_notify.notify_waiters();
        Ok(())
    }

    pub fn deny_pending_pair(&self, pair_id: &str) -> HubResult<()> {
        let mut slot = self.pending_pair.lock().unwrap();
        let Some(pending) = slot.as_mut() else {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "no pending pairing request",
            ));
        };
        if pending.pair_id != pair_id {
            return Err(HubError::protocol(
                ErrorCode::PairExpired,
                "pending pairing request not found",
            ));
        }
        pending.decision = PendingPairDecision::Denied;
        self.pair_notify.notify_waiters();
        Ok(())
    }

    /// Handles `POST /v2/pair/finish` long-polling up to `wait_timeout` (default 25s).
    pub async fn finish_discovery_pair(
        &self,
        db: &Database,
        pki: &PkiManager,
        host_name: &str,
        addresses: Vec<PairAddress>,
        req: PairFinishRequest,
        wait_timeout: Duration,
    ) -> HubResult<PairFinishOutcome> {
        let deadline = tokio::time::Instant::now() + wait_timeout;
        loop {
            // Register notification BEFORE checking state to avoid missed wakeups.
            let notified = self.pair_notify.notified();
            tokio::pin!(notified);

            enum Step {
                Wait(u64),
                Approved(String, DeviceKind, ValidatedCsr),
                Denied,
                Expired,
            }

            let step = {
                let now = now_secs();
                let mut slot = self.pending_pair.lock().unwrap();
                match slot.as_ref() {
                    None => Step::Expired,
                    Some(p) if p.pair_id != req.pair_id => Step::Expired,
                    Some(p) if p.expires_at <= now => {
                        *slot = None;
                        Step::Expired
                    }
                    Some(p) if p.decision == PendingPairDecision::Denied => {
                        *slot = None;
                        Step::Denied
                    }
                    Some(p) if p.decision == PendingPairDecision::Approved => {
                        let p = slot.take().unwrap();
                        Step::Approved(p.device_name, p.device_kind, p.validated_csr)
                    }
                    Some(p) => Step::Wait(p.expires_at),
                }
            };

            match step {
                Step::Approved(name, kind, csr) => {
                    if db.count_active_devices()? >= MAX_PAIRED_DEVICES {
                        return Err(HubError::protocol(
                            ErrorCode::PairLimit,
                            "maximum paired devices limit (16) reached",
                        ));
                    }
                    let resp =
                        finalize_new_device(db, pki, host_name, addresses, &name, kind, &csr)?;
                    return Ok(PairFinishOutcome::Completed(resp));
                }
                Step::Denied => {
                    return Err(HubError::protocol(
                        ErrorCode::PairDenied,
                        "pairing request denied on host",
                    ));
                }
                Step::Expired => {
                    return Err(HubError::protocol(
                        ErrorCode::PairExpired,
                        "pairing request expired",
                    ));
                }
                Step::Wait(expires_at) => {
                    let now = now_secs();
                    let secs_left = expires_at.saturating_sub(now);
                    let exp_deadline = tokio::time::Instant::now() + Duration::from_secs(secs_left);
                    let next_deadline = deadline.min(exp_deadline);
                    let now_inst = tokio::time::Instant::now();
                    if now_inst >= deadline {
                        return Ok(PairFinishOutcome::Pending(PairFinishPendingResponse {
                            pending: true,
                        }));
                    }
                    let wait_for = next_deadline.saturating_duration_since(now_inst);
                    match tokio::time::timeout(wait_for, notified).await {
                        Ok(()) => continue,
                        Err(_) => {
                            if tokio::time::Instant::now() >= deadline {
                                return Ok(PairFinishOutcome::Pending(PairFinishPendingResponse {
                                    pending: true,
                                }));
                            }
                            continue;
                        }
                    }
                }
            }
        }
    }
}

pub fn validate_device_name(name: &str) -> HubResult<()> {
    let trimmed = name.trim();
    let count = trimmed.chars().count();
    if count == 0 || count > 40 {
        return Err(HubError::protocol_with_data(
            ErrorCode::BadRequest,
            "device name must be 1 to 40 characters",
            serde_json::json!({ "field": "name" }),
        ));
    }
    Ok(())
}

fn finalize_new_device(
    db: &Database,
    pki: &PkiManager,
    host_name: &str,
    addresses: Vec<PairAddress>,
    name: &str,
    kind: DeviceKind,
    validated_csr: &ValidatedCsr,
) -> HubResult<PairResponse> {
    let issued = pki.issue_device_cert_from_validated(validated_csr)?;
    let device_id = Ulid::new().to_string();
    let now = now_ms();

    let rec = DeviceRecord {
        id: device_id.clone(),
        name: name.trim().to_string(),
        kind,
        fingerprint: issued.fingerprint,
        expires_at: issued.expires_at_ms,
        next_fingerprint: None,
        next_expires_at: None,
        role: DeviceRole::Operator,
        cap: None,
        created_at: now,
        last_seen_at: now,
        revoked: false,
    };
    if !db.insert_device_if_under_limit(&rec, MAX_PAIRED_DEVICES)? {
        return Err(HubError::protocol(
            ErrorCode::PairLimit,
            "maximum paired devices limit (16) reached",
        ));
    }

    Ok(PairResponse {
        device_id,
        certificate: issued.cert_pem,
        instance: pki.instance_id().to_string(),
        server_name: pki.server_name().to_string(),
        name: host_name.to_string(),
        addresses,
        role: DeviceRole::Operator,
    })
}
