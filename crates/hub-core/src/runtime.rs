use crate::blobs::BlobStore;
use crate::config::{CompatMatrix, HubConfig};
use crate::env::capture_login_env;
use crate::error::{HubError, HubResult};
use crate::git::probe_project_git;
use crate::network::{current_host_os, discover_local_addresses, local_host_name};
use crate::pairing::{GeneratedInvite, PairingManager, PendingPairView, validate_device_name};
use crate::paths::{
    HubPaths, display_path_with_tilde, expand_tilde, is_ignored_browse_dir, is_valid_identifier,
    resolve_within_roots,
};
use crate::pki::{PkiManager, cert_is_time_valid, sha256_hex};
use crate::probe::{DoctorHarnessReport, EngineVersions, has_gh_cli, probe_all_harnesses};
use crate::sessions::SessionManager;
use crate::spectate::SpectateManager;
use crate::storage::{
    Database, DeviceRecord, EVENT_RETENTION_MAX_AGE_MS, EVENT_RETENTION_MAX_BYTES,
    EVENT_RETENTION_MAX_ROWS, RECEIPT_RETENTION_MAX_AGE_MS, RECEIPT_RETENTION_MAX_PER_DEVICE,
    StoredEvent, now_ms, now_secs,
};
use hub_adapters::{HarnessAdapter, LoginEnv};
use hub_proto::{
    BlobBeginParams, ConnectionScope, DEVICE_CERT_RENEW_WINDOW_DAYS, DeviceAuthErrorCode,
    DeviceRenameParams, DeviceRenewParams, DeviceRenewResult, DeviceRole, ErrorBody, ErrorCode,
    EventKind, EventTag, HarnessErrorCode, HarnessId, HarnessInfo, HarnessModelsParams,
    HarnessModelsResult, HarnessSetSourceParams, HarnessSetSourceResult, HarnessSource,
    HarnessUpdatedEvent, HelloDeviceSummary, HelloResumeResult, HubDefaults, HubFeatures,
    HubHelloParams, HubHelloResult, HubInfo, HubSetCapParams, HubSetCapResult, HubStateResult,
    HubUpdatedEvent, MAX_WATCHED_SESSIONS, MethodName, NormMode, OpReadParams, OpReadResult,
    OpState, PROTOCOL_VERSION, PairAddress, ProjectBrowseEntry, ProjectBrowseParams,
    ProjectBrowseResult, ProjectListResult, ProtocolRange, QueueMode, QuotaReadParams, ResponseTag,
    ServerFrame, SessionControl, SessionOrigin, SessionRemovedEvent, SessionSummary,
    SessionUpsertedEvent, SessionWatchParams, WS_CLOSE_BACKPRESSURE, WS_CLOSE_REPLACED,
    WS_CLOSE_REVOKED, WS_HUB_IDLE_TIMEOUT_SECS, WS_PING_INTERVAL_SECS,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{Notify, broadcast, oneshot, watch};
use ulid::Ulid;

pub const DEFAULT_OUTBOUND_QUEUE_CAP: usize = 1024;
pub const DEFAULT_MAX_CONCURRENT_CONNECTIONS: usize = 64;
pub const DEFAULT_MAX_UNAUTH_CONNECTIONS: usize = 16;

#[derive(Debug, Clone)]
pub struct RuntimeTuning {
    pub ws_hello_timeout: Duration,
    pub ws_ping_interval: Duration,
    pub ws_idle_timeout: Duration,
    pub outbound_queue_cap: usize,
    pub pair_finish_poll_timeout: Duration,
    pub spectate_stop_grace: Duration,
    pub skip_login_env_capture: bool,
    pub http_header_read_timeout: Duration,
    pub http_unauth_body_timeout: Duration,
    pub http_pair_finish_timeout: Duration,
    pub http_blob_upload_timeout: Duration,
    pub max_concurrent_connections: usize,
    pub max_unauth_connections: usize,
    pub interrupt_timeout: Duration,
    pub idle_session_timeout: Duration,
    pub defer_initial_probes: bool,
    pub enable_maintenance_loop: bool,
    pub enable_local_usage_scan: bool,
}

impl Default for RuntimeTuning {
    fn default() -> Self {
        Self {
            ws_hello_timeout: Duration::from_secs(5),
            ws_ping_interval: Duration::from_secs(WS_PING_INTERVAL_SECS),
            ws_idle_timeout: Duration::from_secs(WS_HUB_IDLE_TIMEOUT_SECS),
            outbound_queue_cap: DEFAULT_OUTBOUND_QUEUE_CAP,
            pair_finish_poll_timeout: Duration::from_secs(
                crate::pairing::PAIR_FINISH_LONG_POLL_SECS,
            ),
            spectate_stop_grace: Duration::from_secs(30),
            skip_login_env_capture: false,
            http_header_read_timeout: Duration::from_secs(10),
            http_unauth_body_timeout: Duration::from_secs(10),
            http_pair_finish_timeout: Duration::from_secs(30),
            http_blob_upload_timeout: Duration::from_secs(60),
            max_concurrent_connections: DEFAULT_MAX_CONCURRENT_CONNECTIONS,
            max_unauth_connections: DEFAULT_MAX_UNAUTH_CONNECTIONS,
            interrupt_timeout: Duration::from_secs(5),
            idle_session_timeout: Duration::from_secs(600),
            defer_initial_probes: false,
            enable_maintenance_loop: true,
            enable_local_usage_scan: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RequestContext {
    pub conn_id: String,
    pub device: DeviceRecord,
    pub peer_fingerprint: String,
    pub matched_next_cert: bool,
    pub scope: ConnectionScope,
    pub locale: String,
}

#[derive(Debug, Clone)]
pub enum OutboundMsg {
    Frame { text: String, is_delta: bool },
    Close { code: u16, reason: String },
}

struct OutboundQueueInner {
    items: VecDeque<OutboundMsg>,
    live_paused: bool,
    buffered_live: Vec<(u64, String)>,
    closed: bool,
    capacity: usize,
}

/// Bounded per-connection outbound queue (1024 frames): drops queued `item.delta` on overflow,
/// and if still full closes the connection with code `4008` (03-hub.md section 6).
pub struct OutboundQueue {
    inner: Mutex<OutboundQueueInner>,
    notify: Notify,
}

impl OutboundQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(OutboundQueueInner {
                items: VecDeque::with_capacity(capacity.min(1024)),
                live_paused: false,
                buffered_live: Vec::new(),
                closed: false,
                capacity: capacity.max(1),
            }),
            notify: Notify::new(),
        }
    }

    /// Buffers incoming live broadcast events until `release_live` is called after `hub.hello` + replay (P1-02).
    pub fn pause_live(&self) {
        self.inner.lock().unwrap().live_paused = true;
    }

    pub fn push_live_event(&self, seq: u64, text: String) -> bool {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed {
            return false;
        }
        if guard.live_paused {
            if guard.buffered_live.len() < guard.capacity.saturating_mul(2) {
                guard.buffered_live.push((seq, text));
            }
            return true;
        }
        let ok = Self::push_locked(&mut guard, text, false);
        drop(guard);
        self.notify.notify_one();
        ok
    }

    /// Flushes buffered live events strictly after `max_replayed_seq` in order (deduplicating `seq <= max_replayed_seq`).
    pub fn release_live(&self, max_replayed_seq: u64) {
        let mut guard = self.inner.lock().unwrap();
        guard.live_paused = false;
        let buffered = std::mem::take(&mut guard.buffered_live);
        for (seq, text) in buffered {
            if seq > max_replayed_seq && !guard.closed {
                Self::push_locked(&mut guard, text, false);
            }
        }
        drop(guard);
        self.notify.notify_one();
    }

    fn push_locked(guard: &mut OutboundQueueInner, text: String, is_delta: bool) -> bool {
        if guard.closed {
            return false;
        }
        if guard.items.len() >= guard.capacity {
            // Drop queued item.delta frames first
            guard
                .items
                .retain(|m| !matches!(m, OutboundMsg::Frame { is_delta: true, .. }));
            if guard.items.len() >= guard.capacity {
                tracing::warn!(
                    capacity = guard.capacity,
                    "outbound queue overflow, closing websocket"
                );
                guard.closed = true;
                guard.items.clear();
                guard.items.push_back(OutboundMsg::Close {
                    code: WS_CLOSE_BACKPRESSURE,
                    reason: "outbound queue overflow".to_string(),
                });
                return false;
            }
        }
        guard.items.push_back(OutboundMsg::Frame { text, is_delta });
        true
    }

    pub fn push_frame(&self, text: String, is_delta: bool) -> bool {
        let mut guard = self.inner.lock().unwrap();
        let ok = Self::push_locked(&mut guard, text, is_delta);
        drop(guard);
        self.notify.notify_one();
        ok
    }

    pub fn push_close(&self, code: u16, reason: impl Into<String>) {
        let reason = reason.into();
        let mut guard = self.inner.lock().unwrap();
        if guard.closed {
            return;
        }
        guard.closed = true;
        tracing::info!(code, reason = %reason, "websocket closing");
        guard.items.push_back(OutboundMsg::Close { code, reason });
        drop(guard);
        self.notify.notify_one();
    }

    pub fn push_frame_then_close(&self, text: String, code: u16, reason: impl Into<String>) {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed {
            return;
        }
        guard.closed = true;
        guard.items.push_back(OutboundMsg::Frame {
            text,
            is_delta: false,
        });
        guard.items.push_back(OutboundMsg::Close {
            code,
            reason: reason.into(),
        });
        drop(guard);
        self.notify.notify_one();
    }

    pub async fn pop(&self) -> Option<OutboundMsg> {
        loop {
            let notified = self.notify.notified();
            {
                let mut guard = self.inner.lock().unwrap();
                if let Some(msg) = guard.items.pop_front() {
                    return Some(msg);
                }
                if guard.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

pub struct ConnectionHandle {
    pub conn_id: String,
    pub device_id: String,
    pub peer_fingerprint: String,
    pub scope: ConnectionScope,
    pub outbound: Arc<OutboundQueue>,
    pub cancel_tx: watch::Sender<bool>,
    pub watched: RwLock<HashSet<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ConnKey {
    pub device_id: String,
    pub is_texthelper: bool,
}

impl ConnKey {
    pub fn new(device_id: impl Into<String>, scope: ConnectionScope) -> Self {
        Self {
            device_id: device_id.into(),
            is_texthelper: scope == ConnectionScope::Texthelper,
        }
    }
}

pub struct HubRuntime {
    pub paths: HubPaths,
    pub config: RwLock<HubConfig>,
    pub compat: CompatMatrix,
    pub db: Database,
    pub pki: PkiManager,
    pub pairing: PairingManager,
    pub blobs: BlobStore,
    pub host_name: RwLock<String>,
    pub login_env: RwLock<LoginEnv>,
    pub manual_paths: hub_adapters::SharedManualPaths,
    pub adapters: HashMap<HarnessId, Arc<dyn HarnessAdapter>>,
    pub(crate) harness_cache: RwLock<Vec<HarnessInfo>>,
    pub(crate) doctor_cache: RwLock<Vec<DoctorHarnessReport>>,
    engine_versions: RwLock<HashMap<HarnessId, EngineVersions>>,
    /// What was installed when each engine was last probed.
    engine_stamps: Mutex<HashMap<HarnessId, InstallStamp>>,
    /// Sign-ins in progress, each with the sender that cancels it (taken once used).
    sign_ins: Mutex<HashMap<HarnessId, Option<oneshot::Sender<()>>>>,
    pub(crate) connections: RwLock<HashMap<ConnKey, Arc<ConnectionHandle>>>,
    pub(crate) device_revocations: Mutex<HashMap<String, watch::Sender<bool>>>,
    pub(crate) inflight_ops: Mutex<HashMap<(String, String), watch::Sender<bool>>>,
    pub(crate) sessions: SessionManager,
    pub(crate) spectate: SpectateManager,
    #[cfg(target_os = "macos")]
    pub(crate) skydive: crate::skydive::Bridge,
    pub texthelper: Arc<hub_texthelper::TextHelperManager>,
    pub rejected_connections: AtomicU64,
    pub tuning: RuntimeTuning,
    pub(crate) bound_port: AtomicU64,
    pub(crate) quota_refresh_at: Mutex<HashMap<HarnessId, std::time::Instant>>,
    /// Held from numbering an event to queueing it on every connection, so all of them see `seq` in order.
    publish_order: Mutex<()>,
    /// Desktop queue hand-overs in progress and the ones waiting for their next try, by session.
    pub(crate) desktop_drains: Mutex<HashMap<String, crate::lifecycle::DrainRetry>>,
    auth_recheck: Mutex<HashSet<HarnessId>>,
    auth_recheck_wake: Arc<Notify>,
    /// Someone needs the harnesses' own sessions listed soon: a client came, a folder was added.
    local_sync_wake: Arc<Notify>,
    pub(crate) usage_scanner: Arc<crate::usage_scanner::UsageScanner>,
    pub(crate) ui_notify_tx: broadcast::Sender<()>,
    /// A paired device asked for the Accessibility guide; the menu-bar app takes it and shows it.
    access_guide_asked: std::sync::atomic::AtomicBool,
    server_status: RwLock<(bool, Option<String>)>,
    pub(crate) maintenance_shutdown: watch::Sender<bool>,
    maintenance_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    _instance_lock: crate::ipc::InstanceLock,
}

impl Drop for HubRuntime {
    fn drop(&mut self) {
        let _ = self.maintenance_shutdown.send(true);
    }
}

/// How often the engines' files are looked at for an install or update. Reads file metadata only.
const ENGINE_WATCH_INTERVAL: Duration = Duration::from_secs(10);
/// How often the advertised network addresses are re-read to detect interface changes.
const NETWORK_WATCH_INTERVAL: Duration = Duration::from_secs(10);
const SIGNED_OUT_REPROBE_INTERVAL: Duration = Duration::from_secs(30);
/// Minimum spacing between idle `PRAGMA wal_checkpoint(TRUNCATE)` runs.
const WAL_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(600);
/// How often the harnesses' own sessions are listed while no client is connected; with one, every minute.
const UNWATCHED_SYNC_INTERVAL: Duration = Duration::from_secs(600);
/// A client that connects this soon after a listing (a flaky network) waits for the next minute's.
const CONNECT_SYNC_MIN_AGE: Duration = Duration::from_secs(15);

/// Whether the minute's maintenance lists the harnesses' own sessions.
fn local_sync_due(clients: usize, since_last: Duration) -> bool {
    clients > 0 || since_last >= UNWATCHED_SYNC_INTERVAL
}

/// Ends the "sign-in in progress" state however the sign-in stopped.
struct SignInGuard(Arc<HubRuntime>, HarnessId);

impl Drop for SignInGuard {
    fn drop(&mut self) {
        self.0.sign_ins.lock().unwrap().remove(&self.1);
        self.0.notify_ui_changed();
    }
}

type InstallStamp = Vec<Option<hub_adapters::common::ProgramStamp>>;

fn apply_preferred_paths(config: &HubConfig, paths: &hub_adapters::SharedManualPaths) {
    let mut map = paths.write().unwrap();
    map.clear();
    for id in crate::probe::REAL_HARNESSES {
        if let Some(p) = config.preferred_harness_path(id) {
            map.insert(id, p);
        }
    }
}

impl HubRuntime {
    pub async fn start(paths: HubPaths, tuning: RuntimeTuning) -> HubResult<Arc<Self>> {
        Self::start_with_adapters(paths, tuning, Vec::new()).await
    }

    pub async fn start_with_adapters(
        paths: HubPaths,
        tuning: RuntimeTuning,
        extra_adapters: Vec<Arc<dyn HarnessAdapter>>,
    ) -> HubResult<Arc<Self>> {
        let texthelper = Arc::new(hub_texthelper::TextHelperManager::new(
            hub_texthelper::default_backend(),
        ));
        Self::start_with_adapters_and_texthelper(paths, tuning, extra_adapters, texthelper).await
    }

    pub async fn start_with_adapters_and_texthelper(
        paths: HubPaths,
        tuning: RuntimeTuning,
        extra_adapters: Vec<Arc<dyn HarnessAdapter>>,
        texthelper: Arc<hub_texthelper::TextHelperManager>,
    ) -> HubResult<Arc<Self>> {
        paths.ensure_and_validate()?;
        let instance_lock = crate::ipc::InstanceLock::try_acquire(&paths)?;
        let config = HubConfig::load_or_create(&paths)?;
        let db = Database::open(&paths.db_file())?;
        // Only the primary daemon holding the exclusive InstanceLock recovers orphaned in-flight receipts
        // and resets zombie managed/running sessions from prior unclean termination (P1-05).
        let _ = db.recover_inflight_receipts()?;
        // Queue entries caught mid-hand-over become `unknown`: kept for the user, never re-sent on their own.
        let _ = db.recover_inflight_queue()?;
        let _ = db.reset_zombie_sessions()?;
        let pki = PkiManager::load_or_init(&paths, &db)?;
        let compat = CompatMatrix::load_default();
        let blobs = BlobStore::new(&paths);
        // Screenshots inside tool results are decoded by the adapters while they parse; hand each one to the blob
        // store right then, so a history with hundreds of them keeps every reference alive (the adapters' own
        // spool only holds the latest few). Best effort: a failed write leaves the spool and `adopt_tool_image`.
        {
            let sink_store = BlobStore::new(&paths);
            let sink_db = db.clone();
            hub_adapters::tool_results::set_tool_image_sink(Some(Box::new(
                move |_id: &str, mime: &str, bytes: &[u8]| {
                    let _ =
                        crate::git::store_internal_blob(&sink_store, &sink_db, bytes, mime, None);
                },
            )));
        }
        let login_env = if tuning.skip_login_env_capture {
            LoginEnv::from_current_process()
        } else {
            capture_login_env().await
        };

        let manual_paths = hub_adapters::new_shared_manual_paths();
        apply_preferred_paths(&config, &manual_paths);

        let mut adapters: HashMap<HarnessId, Arc<dyn HarnessAdapter>> = HashMap::new();
        adapters.insert(
            HarnessId::Codex,
            Arc::new(hub_adapters::codex::CodexAdapter::with_shared_manual_paths(
                Arc::clone(&manual_paths),
            )),
        );
        adapters.insert(
            HarnessId::Claude,
            Arc::new(
                hub_adapters::claude::ClaudeAdapter::with_shared_manual_paths(Arc::clone(
                    &manual_paths,
                )),
            ),
        );
        adapters.insert(
            HarnessId::Pi,
            Arc::new(hub_adapters::pi::PiAdapter::with_shared_manual_paths(
                Arc::clone(&manual_paths),
            )),
        );
        adapters.insert(
            HarnessId::Agy,
            Arc::new(hub_adapters::agy::AgyAdapter::with_shared_manual_paths(
                Arc::clone(&manual_paths),
            )),
        );
        adapters.insert(
            HarnessId::Dsh,
            Arc::new(hub_adapters::dsh::DshAdapter::with_shared_manual_paths(
                Arc::clone(&manual_paths),
            )),
        );
        adapters.insert(
            HarnessId::Workbuddy,
            Arc::new(hub_adapters::workbuddy::WorkBuddyAdapter::new(
                Arc::clone(&manual_paths),
                paths.workbuddy_auth_file(),
            )),
        );
        #[cfg(feature = "dev-echo")]
        {
            adapters.insert(
                HarnessId::Echo,
                Arc::new(hub_adapters::testing::echo::EchoAdapter::new()),
            );
        }
        for adapter in extra_adapters {
            adapters.insert(adapter.id(), adapter);
        }

        let bound_port = config.port;
        let spectate_grace = tuning.spectate_stop_grace;
        let defer_probes = tuning.defer_initial_probes;
        let enable_maint = tuning.enable_maintenance_loop;
        let (ui_notify_tx, _) = broadcast::channel(64);
        let (maintenance_shutdown, _) = watch::channel(false);

        let rt = Arc::new(Self {
            paths,
            config: RwLock::new(config),
            compat,
            db,
            pki,
            pairing: PairingManager::new(),
            blobs,
            host_name: RwLock::new(local_host_name()),
            login_env: RwLock::new(login_env),
            manual_paths,
            adapters,
            harness_cache: RwLock::new(Vec::new()),
            doctor_cache: RwLock::new(Vec::new()),
            engine_versions: RwLock::new(HashMap::new()),
            engine_stamps: Mutex::new(HashMap::new()),
            sign_ins: Mutex::new(HashMap::new()),
            connections: RwLock::new(HashMap::new()),
            device_revocations: Mutex::new(HashMap::new()),
            inflight_ops: Mutex::new(HashMap::new()),
            sessions: SessionManager::new(),
            spectate: SpectateManager::new(spectate_grace),
            #[cfg(target_os = "macos")]
            skydive: crate::skydive::Bridge::default(),
            texthelper,
            rejected_connections: AtomicU64::new(0),
            tuning,
            bound_port: AtomicU64::new(u64::from(bound_port)),
            quota_refresh_at: Mutex::new(HashMap::new()),
            publish_order: Mutex::new(()),
            desktop_drains: Mutex::new(HashMap::new()),
            auth_recheck: Mutex::new(HashSet::new()),
            auth_recheck_wake: Arc::new(Notify::new()),
            local_sync_wake: Arc::new(Notify::new()),
            usage_scanner: Arc::new(crate::usage_scanner::UsageScanner::default_os()),
            ui_notify_tx,
            access_guide_asked: std::sync::atomic::AtomicBool::new(false),
            server_status: RwLock::new((false, None)),
            maintenance_shutdown,
            maintenance_handle: Mutex::new(None),
            _instance_lock: instance_lock,
        });

        if defer_probes {
            let rt_bg = Arc::clone(&rt);
            tokio::spawn(async move {
                rt_bg.refresh_probes().await;
                let _ = rt_bg.sync_local_sessions().await;
            });
        } else {
            rt.refresh_probes().await;
        }

        if enable_maint {
            rt.spawn_maintenance_loop();
        }
        Ok(rt)
    }

    /// True when no session is running or waiting on the user: a safe moment for maintenance
    /// such as truncating the SQLite WAL.
    fn is_idle_for_maintenance(&self) -> bool {
        self.list_sessions_summary().is_ok_and(|sessions| {
            !sessions.iter().any(|s| {
                matches!(
                    s.status,
                    hub_proto::SessionStatus::Running
                        | hub_proto::SessionStatus::AwaitingApproval
                        | hub_proto::SessionStatus::AwaitingInput
                )
            })
        })
    }

    fn spawn_maintenance_loop(self: &Arc<Self>) {
        let rt_weak = Arc::downgrade(self);
        let mut shutdown_rx = self.maintenance_shutdown.subscribe();
        let defer_probes = self.tuning.defer_initial_probes;
        let idle_timeout = self.tuning.idle_session_timeout;
        // Its own handle: waiting on it must not keep the runtime alive.
        let auth_wake = Arc::clone(&self.auth_recheck_wake);
        let sync_wake = Arc::clone(&self.local_sync_wake);

        let handle = tokio::spawn(async move {
            let mut last_sync = tokio::time::Instant::now();
            let mut sync_wanted = false;
            if !defer_probes && let Some(rt) = rt_weak.upgrade() {
                tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return;
                        }
                    }
                    _ = rt.sync_local_sessions() => {}
                }
            }

            let mut ext_tick = tokio::time::interval(Duration::from_secs(5));
            ext_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ext_tick.tick().await;

            let mut maint_tick = tokio::time::interval(Duration::from_secs(60));
            maint_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            maint_tick.tick().await;

            let mut quota_tick = tokio::time::interval(Duration::from_secs(600));
            quota_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            quota_tick.tick().await;

            // Clients warn about a signed-out harness: look again soon after the user signs in.
            let mut signin_tick = tokio::time::interval(SIGNED_OUT_REPROBE_INTERVAL);
            signin_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            signin_tick.tick().await;

            let mut last_wal_checkpoint = std::time::Instant::now();

            // Watch the advertised address list (Tailscale / EasyTier / Wi-Fi coming and going) and
            // push hub.updated so connected clients learn new endpoints without re-pairing.
            let mut engine_tick = tokio::time::interval(ENGINE_WATCH_INTERVAL);
            engine_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            engine_tick.tick().await;
            let mut engines_pending = HashMap::new();
            let mut net_tick = tokio::time::interval(NETWORK_WATCH_INTERVAL);
            net_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            net_tick.tick().await;
            let mut last_addresses = tokio::task::spawn_blocking(discover_local_addresses)
                .await
                .unwrap_or_default();

            loop {
                tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = ext_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        // Without a client only messages waiting for a desktop turn need this.
                        if rt.active_connection_count() > 0
                            || rt.db.desktop_drain_pending().is_ok_and(|p| !p.is_empty())
                        {
                            tokio::select! {
                                biased;
                                res = shutdown_rx.changed() => {
                                    if res.is_err() || *shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                                _ = rt.poll_external_activity() => {}
                            }
                        }
                    }
                    _ = maint_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        tokio::select! {
                            biased;
                            res = shutdown_rx.changed() => {
                                if res.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            _ = async {
                                let clients = rt.active_connection_count();
                                if sync_wanted || local_sync_due(clients, last_sync.elapsed()) {
                                    sync_wanted = false;
                                    last_sync = tokio::time::Instant::now();
                                    let _ = rt.sync_local_sessions().await;
                                }
                                let _ = rt.evict_idle_managed_sessions(idle_timeout).await;
                                let _ = rt.cleanup_old_checkpoints().await;
                                let rt_files = Arc::clone(&rt);
                                let _ = tokio::task::spawn_blocking(move || {
                                    if let Err(err) = rt_files.sweep_blobs() {
                                        tracing::warn!(%err, "blob sweep failed");
                                    }
                                    crate::cleanup_old_logs(&rt_files.paths, 7);
                                    let _ = rt_files.pki.renew_server_cert_if_needed(&rt_files.paths);
                                })
                                .await;
                                if last_wal_checkpoint.elapsed() >= WAL_CHECKPOINT_INTERVAL
                                    && rt.is_idle_for_maintenance()
                                {
                                    last_wal_checkpoint = std::time::Instant::now();
                                    let db = rt.db.clone();
                                    match tokio::task::spawn_blocking(move || {
                                        db.wal_checkpoint_truncate()
                                    })
                                    .await
                                    {
                                        Ok(Ok((busy, frames, done))) => tracing::debug!(
                                            busy, frames, done, "wal checkpoint (truncate)"
                                        ),
                                        Ok(Err(e)) => {
                                            tracing::warn!(error = %e, "wal checkpoint failed")
                                        }
                                        Err(_) => {}
                                    }
                                }
                            } => {}
                        }
                    }
                    _ = sync_wake.notified() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        if last_sync.elapsed() < CONNECT_SYNC_MIN_AGE {
                            sync_wanted = true;
                            continue;
                        }
                        last_sync = tokio::time::Instant::now();
                        tokio::select! {
                            biased;
                            res = shutdown_rx.changed() => {
                                if res.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            _ = async {
                                // What runs right now comes first; listing can take seconds.
                                let _ = rt.poll_external_activity().await;
                                let _ = rt.sync_local_sessions().await;
                            } => {}
                        }
                    }
                    _ = auth_wake.notified() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        let ids: Vec<HarnessId> =
                            rt.auth_recheck.lock().unwrap().drain().collect();
                        for id in ids {
                            tokio::select! {
                                biased;
                                res = shutdown_rx.changed() => {
                                    if res.is_err() || *shutdown_rx.borrow() {
                                        return;
                                    }
                                }
                                _ = rt.reprobe_harness(id) => {}
                            }
                        }
                    }
                    _ = signin_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        if rt.active_connection_count() > 0 {
                            for id in rt.signed_out_harnesses() {
                                tokio::select! {
                                    biased;
                                    res = shutdown_rx.changed() => {
                                        if res.is_err() || *shutdown_rx.borrow() {
                                            return;
                                        }
                                    }
                                    _ = rt.reprobe_harness(id) => {}
                                }
                            }
                        }
                    }
                    _ = engine_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        let look = {
                            let rt = Arc::clone(&rt);
                            let mut pending = std::mem::take(&mut engines_pending);
                            tokio::task::spawn_blocking(move || {
                                let changed = rt.changed_engines(&mut pending);
                                (changed, pending)
                            })
                        };
                        let Ok((changed, pending)) = look.await else { continue; };
                        engines_pending = pending;
                        for id in changed {
                            tracing::info!(harness = ?id, "engine installed, updated or removed; probing again");
                            tokio::select! {
                                biased;
                                res = shutdown_rx.changed() => {
                                    if res.is_err() || *shutdown_rx.borrow() {
                                        return;
                                    }
                                }
                                _ = rt.reprobe_harness(id) => {}
                            }
                        }
                    }
                    _ = net_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        let Ok(addrs) = tokio::task::spawn_blocking(discover_local_addresses).await
                        else {
                            continue;
                        };
                        if addrs != last_addresses {
                            tracing::info!(
                                old = ?last_addresses.iter().map(|a| a.h.as_str()).collect::<Vec<_>>(),
                                new = ?addrs.iter().map(|a| a.h.as_str()).collect::<Vec<_>>(),
                                "advertised addresses changed; publishing hub.updated"
                            );
                            last_addresses = addrs;
                            let _ = rt.publish_hub_updated();
                            rt.notify_ui_changed();
                        }
                    }
                    _ = quota_tick.tick() => {
                        let Some(rt) = rt_weak.upgrade() else { break; };
                        if rt.active_connection_count() > 0 {
                            tokio::select! {
                                biased;
                                res = shutdown_rx.changed() => {
                                    if res.is_err() || *shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                                _ = rt.refresh_all_quotas_passive() => {}
                            }
                        }
                    }
                }
            }
        });
        *self.maintenance_handle.lock().unwrap() = Some(handle);
    }

    /// Gracefully stops background maintenance tasks and closes all managed live sessions.
    pub async fn shutdown(&self) {
        let _ = self.maintenance_shutdown.send(true);
        let handle = self.maintenance_handle.lock().unwrap().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        self.close_all_sessions().await;
    }

    pub fn set_bound_port(&self, port: u16) {
        self.bound_port.store(u64::from(port), Ordering::SeqCst);
        self.notify_ui_changed();
    }

    pub fn current_port(&self) -> u16 {
        self.bound_port.load(Ordering::SeqCst) as u16
    }

    pub fn set_server_status(&self, listening: bool, error: Option<String>) {
        *self.server_status.write().unwrap() = (listening, error);
        self.notify_ui_changed();
    }

    pub fn server_status(&self) -> (bool, Option<String>) {
        self.server_status.read().unwrap().clone()
    }

    pub fn subscribe_ui_updates(&self) -> broadcast::Receiver<()> {
        self.ui_notify_tx.subscribe()
    }

    /// Shows how to allow Accessibility on this computer, for a paired device that needs it.
    #[cfg(target_os = "macos")]
    pub(crate) fn ask_access_guide(&self) {
        self.access_guide_asked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify_ui_changed();
    }

    /// True once after [`Self::ask_access_guide`].
    pub fn take_access_guide_request(&self) -> bool {
        self.access_guide_asked
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    pub fn notify_ui_changed(&self) {
        let _ = self.ui_notify_tx.send(());
    }

    pub async fn active_session_devices(&self) -> HashMap<String, String> {
        self.sessions.active_session_devices().await
    }

    pub fn host_name(&self) -> String {
        self.host_name.read().unwrap().clone()
    }

    pub fn set_host_name(&self, name: impl Into<String>) {
        *self.host_name.write().unwrap() = name.into();
        self.notify_ui_changed();
    }

    /// Finds the engines again, then reads their quotas and usage, which takes seconds more.
    pub async fn refresh_probes(&self) {
        self.detect_engines().await;
        self.refresh_quotas_and_usage().await;
    }

    /// Finds the engines again: where they are, which version, whether they can be used.
    pub async fn detect_engines(&self) {
        if !self.tuning.skip_login_env_capture {
            let fresh_env = capture_login_env().await;
            *self.login_env.write().unwrap() = fresh_env;
        }
        let cfg = self.config.read().unwrap().clone();
        let env = self.login_env.read().unwrap().clone();
        futures_util::future::join_all(
            crate::probe::REAL_HARNESSES.map(|id| self.update_engine_choice(id, &cfg, &env)),
        )
        .await;
        let (mut infos, reports) =
            probe_all_harnesses(&cfg, &self.compat, &env, &self.adapters).await;

        // Devices that connected while this ran got an empty list: tell them now, before the quotas,
        // which take seconds more.
        let changed: Vec<HarnessInfo> = {
            // The user may have chosen another source while the probe ran.
            for info in &mut infos {
                info.source = self.config.read().unwrap().harness_source(info.id);
            }
            let mut cache = self.harness_cache.write().unwrap();
            let changed = infos
                .iter()
                .filter(|i| !cache.contains(i))
                .cloned()
                .collect();
            *cache = infos;
            changed
        };
        *self.doctor_cache.write().unwrap() = reports;
        for harness in changed {
            if let Ok(val) = serde_json::to_value(HarnessUpdatedEvent { harness }) {
                let _ = self.publish_event(EventKind::HarnessUpdated, None, val);
            }
        }
        self.notify_ui_changed();
    }

    pub async fn refresh_quotas_and_usage(&self) {
        for adapter in self.adapters.values() {
            if let Ok(snap) = adapter.quota().await {
                let _ = self.record_quota_snapshot(snap.quota).await;
            }
        }
        // Passively scan local public session logs for model & token usage (CCS-style, read-only)
        self.refresh_local_usage_stats(false).await;
        self.notify_ui_changed();
    }

    /// Decides which program the engine's adapter runs, and notes what is installed now.
    async fn update_engine_choice(&self, id: HarnessId, cfg: &HubConfig, env: &LoginEnv) {
        let stamp = crate::probe::install_stamp(id, cfg, env);
        let choice = crate::probe::choose_engine(id, cfg, env).await;
        {
            // The user may have chosen something else while the programs answered; that choice probes again itself.
            let now = self.config.read().unwrap();
            if now.harness_source(id) != cfg.harness_source(id)
                || now.manual_harness_path(id) != cfg.manual_harness_path(id)
            {
                return;
            }
            let mut paths = self.manual_paths.write().unwrap();
            match choice.path {
                Some(p) => paths.insert(id, p),
                None => paths.remove(&id),
            };
        }
        self.engine_versions
            .write()
            .unwrap()
            .insert(id, choice.versions);
        self.engine_stamps.lock().unwrap().insert(id, stamp);
    }

    /// The versions of the engine's command line and desktop app, when both are here.
    pub fn engine_versions(&self, id: HarnessId) -> EngineVersions {
        self.engine_versions
            .read()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }

    /// Engines installed, updated or removed since they were last probed. `pending` holds what the last look saw:
    /// one counts only once it has stopped changing, as an installer takes a while.
    fn changed_engines(&self, pending: &mut HashMap<HarnessId, InstallStamp>) -> Vec<HarnessId> {
        let cfg = self.config.read().unwrap().clone();
        let env = self.login_env.read().unwrap().clone();
        let known = self.engine_stamps.lock().unwrap().clone();
        let mut changed = Vec::new();
        for (id, old) in known {
            let now = crate::probe::install_stamp(id, &cfg, &env);
            if now == old {
                pending.remove(&id);
            } else if pending.get(&id) == Some(&now) {
                pending.remove(&id);
                changed.push(id);
            } else {
                pending.insert(id, now);
            }
        }
        changed
    }

    /// Probes one harness again and tells everyone when its state changed.
    pub async fn reprobe_harness(&self, id: HarnessId) {
        let Ok(adapter) = self.get_adapter(id) else {
            return;
        };
        let cfg = self.config.read().unwrap().clone();
        let env = self.login_env.read().unwrap().clone();
        self.update_engine_choice(id, &cfg, &env).await;
        let (mut fresh, report) =
            crate::probe::probe_one_harness(&cfg, &self.compat, &env, adapter.as_ref()).await;
        // The path and version shown on this computer.
        if let Some(slot) = self
            .doctor_cache
            .write()
            .unwrap()
            .iter_mut()
            .find(|r| r.id == id)
        {
            let enabled = slot.enabled;
            *slot = DoctorHarnessReport { enabled, ..report };
        }
        let known_models = self
            .harness_cache
            .read()
            .unwrap()
            .iter()
            .find(|h| h.id == id)
            .and_then(|h| h.models.clone());
        if fresh.models.is_none() {
            fresh.models = known_models;
        }
        self.store_harness_info(fresh);
    }

    /// A turn failed on its login: ask the harness itself again now instead of trusting the error text (a
    /// wrong key in one project's settings says nothing about the others).
    pub(crate) fn request_auth_recheck(&self, id: HarnessId) {
        self.auth_recheck.lock().unwrap().insert(id);
        self.auth_recheck_wake.notify_one();
    }

    fn store_harness_info(&self, mut fresh: HarnessInfo) {
        // The user may have chosen another source while the probe ran.
        fresh.source = self.config.read().unwrap().harness_source(fresh.id);
        {
            let mut cache = self.harness_cache.write().unwrap();
            let Some(slot) = cache.iter_mut().find(|h| h.id == fresh.id) else {
                return;
            };
            if slot.state == fresh.state
                && slot.error.as_ref().map(|e| e.code) == fresh.error.as_ref().map(|e| e.code)
                && slot.version == fresh.version
                && slot.apps == fresh.apps
                && slot.source == fresh.source
            {
                return;
            }
            *slot = fresh.clone();
        }
        for r in self.doctor_cache.write().unwrap().iter_mut() {
            if r.id == fresh.id {
                r.state = fresh.state;
            }
        }
        if let Ok(val) = serde_json::to_value(HarnessUpdatedEvent { harness: fresh }) {
            let _ = self.publish_event(EventKind::HarnessUpdated, None, val);
        }
        self.notify_ui_changed();
    }

    fn signed_out_harnesses(&self) -> Vec<HarnessId> {
        self.harness_cache
            .read()
            .unwrap()
            .iter()
            .filter(|h| {
                h.enabled
                    && h.error
                        .as_ref()
                        .is_some_and(|e| e.code == HarnessErrorCode::HarnessNotLoggedIn)
            })
            .map(|h| h.id)
            .collect()
    }

    pub fn harness_supports_sign_in(&self, id: HarnessId) -> bool {
        self.adapters.get(&id).is_some_and(|a| a.supports_sign_in())
    }

    pub fn harness_sign_in_running(&self, id: HarnessId) -> bool {
        self.sign_ins.lock().unwrap().contains_key(&id)
    }

    /// Runs a harness's own sign-in on this computer, one at a time per harness.
    ///
    /// For the Hub's own window only: no protocol method calls this, so a paired device cannot
    /// make this computer open a sign-in page.
    pub async fn harness_sign_in(
        self: &Arc<Self>,
        id: HarnessId,
        open_url: Box<dyn Fn(String) + Send + Sync>,
    ) -> HubResult<()> {
        let adapter = self.get_adapter(id)?;
        let cancelled = {
            let mut running = self.sign_ins.lock().unwrap();
            if running.contains_key(&id) {
                return Err(HubError::protocol(
                    ErrorCode::OpConflict,
                    "a sign-in for this harness is already in progress",
                ));
            }
            let (tx, rx) = oneshot::channel();
            running.insert(id, Some(tx));
            rx
        };
        // Also clears the entry when the caller drops this future.
        let _guard = SignInGuard(Arc::clone(self), id);
        self.notify_ui_changed();
        let outcome = tokio::select! {
            res = adapter.sign_in(open_url) => Some(res),
            _ = cancelled => None,
        };
        match outcome {
            Some(Ok(())) => {
                self.reprobe_harness(id).await;
                Ok(())
            }
            Some(Err(e)) => Err(HubError::protocol(
                ErrorCode::HarnessNotLoggedIn,
                format!("sign-in failed: {e}"),
            )),
            None => Ok(()),
        }
    }

    /// Returns `false` when no sign-in was running.
    pub fn cancel_harness_sign_in(&self, id: HarnessId) -> bool {
        let tx = self
            .sign_ins
            .lock()
            .unwrap()
            .get_mut(&id)
            .and_then(Option::take);
        tx.is_some_and(|tx| tx.send(()).is_ok())
    }

    pub async fn get_harness_info(&self, id: HarnessId) -> HubResult<HarnessInfo> {
        let guard = self.harness_cache.read().unwrap();
        guard
            .iter()
            .find(|h| h.id == id)
            .cloned()
            .ok_or_else(|| HubError::protocol(ErrorCode::HarnessMissing, "harness not found"))
    }

    pub fn doctor_reports(&self) -> Vec<DoctorHarnessReport> {
        self.doctor_cache.read().unwrap().clone()
    }

    pub fn harness_infos(&self) -> Vec<HarnessInfo> {
        self.harness_cache.read().unwrap().clone()
    }

    pub fn online_device_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .connections
            .read()
            .unwrap()
            .keys()
            .map(|k| k.device_id.clone())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn list_quotas(&self) -> HubResult<Vec<hub_proto::Quota>> {
        self.list_enriched_quotas(None)
    }

    pub fn list_sessions_summary(&self) -> HubResult<Vec<SessionSummary>> {
        Ok(self
            .db
            .list_sessions()?
            .into_iter()
            .map(|r| r.summary)
            .collect())
    }

    pub fn rename_device(&self, device_id: &str, name: &str) -> HubResult<()> {
        validate_device_name(name)?;
        self.db.rename_device(device_id, name.trim())?;
        let _ = self.publish_hub_updated();
        self.notify_ui_changed();
        Ok(())
    }

    // --- Host-Local Management APIs (Tauri panel & hub-cli ONLY; never remote WS RPCs) ---

    pub fn list_roots(&self) -> HubResult<Vec<String>> {
        self.db.list_roots()
    }

    pub fn add_root(&self, path: &std::path::Path) -> HubResult<PathBuf> {
        let canon = fs::canonicalize(path)?;
        if !canon.is_dir() {
            return Err(HubError::Config(
                "root path must be a directory".to_string(),
            ));
        }
        // Prevent adding Hub's own data directory or any ancestor of it (protects ca.key & hub.sqlite; P2-08).
        let hub_root =
            fs::canonicalize(self.paths.root()).unwrap_or_else(|_| self.paths.root().to_path_buf());
        if canon == hub_root || canon.starts_with(&hub_root) || hub_root.starts_with(&canon) {
            return Err(HubError::Config(
                "cannot add Hub data directory or an ancestor directory as a project root"
                    .to_string(),
            ));
        }
        self.db.add_root(&canon.to_string_lossy(), now_ms())?;
        let _ = self.publish_hub_updated();
        self.local_sync_wake.notify_one();
        self.notify_ui_changed();
        Ok(canon)
    }

    pub async fn remove_root(&self, path: &std::path::Path) -> HubResult<bool> {
        let canon = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let mut removed = self.db.remove_root(&canon.to_string_lossy())?;
        if !removed {
            removed = self.db.remove_root(&path.to_string_lossy())?;
        }
        if removed {
            let allowed_roots: Vec<PathBuf> = self
                .db
                .list_roots()?
                .into_iter()
                .filter_map(|r| fs::canonicalize(r).ok())
                .collect();

            // Close any active managed sessions whose project path is no longer within allowed roots.
            let affected_sids: Vec<String> = {
                let guard = self.sessions.managed.lock().await;
                let mut to_close = Vec::new();
                for sid in guard.keys() {
                    let still_allowed = self
                        .db
                        .get_session(sid)
                        .ok()
                        .flatten()
                        .and_then(|row| self.db.get_project(&row.project_id).ok().flatten())
                        .and_then(|pr| fs::canonicalize(&pr.path).ok())
                        .is_some_and(|p| allowed_roots.iter().any(|r| p.starts_with(r)));
                    if !still_allowed {
                        to_close.push(sid.clone());
                    }
                }
                to_close
            };

            for sid in &affected_sids {
                if let Some(sess) = self.sessions.managed.lock().await.remove(sid) {
                    sess.close_live(true).await;
                    let summary = {
                        let mut st = sess.state.lock().unwrap();
                        st.detached = true;
                        st.summary.control = hub_proto::SessionControl::Resumable;
                        st.summary.status = hub_proto::SessionStatus::Idle;
                        st.summary.pending = Default::default();
                        st.summary.live = None;
                        st.summary.updated_at = now_ms();
                        st.summary.clone()
                    };
                    self.settle_detached(&sess);
                    let _ = self.db.upsert_session(&sess.native_id, &summary, false);
                    let _ = self.publish_session_let_go(&summary);
                }
                let _ = self.spectate.stop(sid).await;
            }

            // Also stop spectate & remove from watched sets for any non-managed sessions outside remaining roots.
            let all_outside_sids: HashSet<String> = self
                .db
                .list_sessions()
                .unwrap_or_default()
                .into_iter()
                .filter(|row| {
                    let allowed = self
                        .db
                        .get_project(&row.project_id)
                        .ok()
                        .flatten()
                        .and_then(|pr| fs::canonicalize(&pr.path).ok())
                        .is_some_and(|p| allowed_roots.iter().any(|r| p.starts_with(r)));
                    !allowed
                })
                .map(|row| row.sid)
                .collect();

            for sid in &all_outside_sids {
                let _ = self.spectate.stop(sid).await;
            }
            if !all_outside_sids.is_empty() {
                let conns: Vec<Arc<ConnectionHandle>> = {
                    let map = self.connections.read().unwrap();
                    map.values().cloned().collect()
                };
                for conn in conns {
                    let mut watched = conn.watched.write().unwrap();
                    watched.retain(|sid| !all_outside_sids.contains(sid));
                }
            }

            let _ = self.publish_hub_updated();
        }
        Ok(removed)
    }

    pub fn list_devices(&self) -> HubResult<Vec<DeviceRecord>> {
        self.db.list_devices()
    }

    pub fn update_device_role_and_cap(
        &self,
        device_id: &str,
        role: DeviceRole,
        cap: Option<NormMode>,
    ) -> HubResult<bool> {
        let updated = self.db.set_device_role_and_cap(device_id, role, cap)?;
        if updated {
            #[cfg(target_os = "macos")]
            if role != DeviceRole::Operator || self.effective_cap_for(cap) != NormMode::Full {
                self.skydive.release(device_id, None);
            }
            let _ = self.publish_hub_updated();
        }
        Ok(updated)
    }

    pub fn get_config(&self) -> HubConfig {
        self.config.read().unwrap().clone()
    }

    pub fn set_global_cap(&self, cap: NormMode) -> HubResult<()> {
        self.set_global_cap_by(cap, None).map(|_| ())
    }

    /// Persists a new global permission cap, logs who changed it (`device` is `None` for the
    /// local tray UI), and broadcasts `hub.updated` so every connected device sees the new
    /// `HubInfo.cap`. Returns the previous cap.
    pub fn set_global_cap_by(
        &self,
        cap: NormMode,
        device: Option<(&str, &str)>,
    ) -> HubResult<NormMode> {
        let (cfg, old) = {
            let mut guard = self.config.write().unwrap();
            let old = guard.cap;
            guard.cap = cap;
            (guard.clone(), old)
        };
        #[cfg(target_os = "macos")]
        if cap != NormMode::Full {
            self.skydive.disconnect();
        }
        if let Err(err) = cfg.save(&self.paths) {
            // Keep memory and disk in agreement: a cap that could not be persisted is not applied.
            self.config.write().unwrap().cap = old;
            return Err(err);
        }
        match device {
            Some((id, name)) => tracing::info!(
                device = id,
                name,
                old = ?old,
                new = ?cap,
                "global permission cap changed remotely"
            ),
            None => tracing::info!(old = ?old, new = ?cap, "global permission cap changed"),
        }
        let _ = self.publish_hub_updated();
        Ok(old)
    }

    /// `hub.setCap`: an operator device changes the computer's global permission cap.
    /// Viewers are refused; a device with its own per-device cap cannot raise the global cap
    /// above that override (it could not use the extra permission itself either).
    pub(crate) fn handle_hub_set_cap(
        &self,
        ctx: &RequestContext,
        params: HubSetCapParams,
    ) -> HubResult<HubSetCapResult> {
        if ctx.device.role != DeviceRole::Operator {
            return Err(HubError::protocol(
                ErrorCode::Forbidden,
                "only operator devices can change the permission cap",
            ));
        }
        if !matches!(
            params.cap,
            NormMode::ReadOnly | NormMode::Ask | NormMode::AutoEdit | NormMode::Full
        ) {
            return Err(HubError::protocol_with_data(
                ErrorCode::BadRequest,
                "cap must be read_only, ask, auto_edit or full",
                json!({ "field": "cap" }),
            ));
        }
        if let Some(dev_cap) = ctx.device.cap
            && params.cap.rank() > dev_cap.rank()
        {
            return Err(HubError::protocol_with_data(
                ErrorCode::CapExceeded,
                "requested cap is above this device's own cap",
                json!({ "deviceCap": dev_cap }),
            ));
        }
        let current = self.config.read().unwrap().cap;
        if current == params.cap {
            return Ok(HubSetCapResult {
                cap: current,
                previous: current,
            });
        }
        let previous =
            self.set_global_cap_by(params.cap, Some((&ctx.device.id, &ctx.device.name)))?;
        Ok(HubSetCapResult {
            cap: params.cap,
            previous,
        })
    }

    pub fn set_discovery_pairing(&self, enabled: bool) -> HubResult<()> {
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.discovery_pairing = enabled;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        let _ = self.publish_hub_updated();
        Ok(())
    }

    pub fn set_paused(&self, paused: bool) -> HubResult<()> {
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.paused = paused;
            guard.clone()
        };
        #[cfg(target_os = "macos")]
        if paused {
            self.skydive.disconnect();
        }
        cfg.save(&self.paths)?;
        let _ = self.publish_hub_updated();
        Ok(())
    }

    pub fn set_queue_mode(&self, queue_mode: QueueMode) -> HubResult<()> {
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.queue_mode = queue_mode;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        let _ = self.publish_hub_updated();
        Ok(())
    }

    pub fn set_text_helper_enabled(&self, enabled: bool) -> HubResult<()> {
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.modules.text_helper = enabled;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        if !enabled {
            self.texthelper.release_all_leases();
        }
        let _ = self.publish_hub_updated();
        Ok(())
    }

    pub fn texthelper_status(&self) -> hub_texthelper::TextHelperStatus {
        self.texthelper.status()
    }

    pub fn list_pending_text_bindings(&self) -> Vec<hub_texthelper::PendingTextBinding> {
        self.texthelper.list_pending_bindings()
    }

    pub fn approve_text_binding(
        &self,
        binding_id: &str,
        candidate_index: Option<usize>,
    ) -> HubResult<hub_texthelper::ApprovedBinding> {
        let approved = self
            .texthelper
            .take_approved_binding(binding_id, candidate_index)
            .map_err(map_texthelper_error)?;
        self.db.upsert_text_binding(&approved)?;
        Ok(approved)
    }

    pub fn deny_text_binding(&self, binding_id: &str) -> HubResult<bool> {
        Ok(self.texthelper.deny_pending_binding(binding_id))
    }

    pub fn list_text_bindings(
        &self,
        device_id: Option<&str>,
    ) -> HubResult<Vec<hub_texthelper::ApprovedBinding>> {
        self.db.list_text_bindings(device_id)
    }

    pub fn revoke_text_binding(&self, binding_id: &str) -> HubResult<bool> {
        self.texthelper.release_for_binding(binding_id);
        self.db.delete_text_binding(binding_id)
    }

    /// Asks for Accessibility: with Skydive only, or with every app (the text input helper).
    pub fn request_accessibility(&self, skydive: bool) -> HubResult<hub_texthelper::AccessRequest> {
        let app = skydive.then_some(crate::skydive::BUNDLE_ID);
        hub_texthelper::request_accessibility(app, self.first_request_of_this_build())
            .map_err(|msg| HubError::protocol(ErrorCode::CapabilityUnavailable, msg))
    }

    /// True once per installed build: macOS ties a permission to the build it was given to.
    fn first_request_of_this_build(&self) -> bool {
        let Some(build) = std::env::current_exe()
            .and_then(std::fs::metadata)
            .ok()
            .and_then(|m| {
                let at = m
                    .modified()
                    .ok()?
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()?;
                Some(format!("{}-{}", m.len(), at.as_millis()))
            })
        else {
            return false;
        };
        let note = self.paths.root().join("access-build");
        let known = std::fs::read_to_string(&note).is_ok_and(|b| b == build);
        !known && std::fs::write(&note, build).is_ok()
    }

    pub fn accessibility_allowed(&self, skydive: bool) -> bool {
        if skydive {
            hub_texthelper::is_accessibility_trusted_for(crate::skydive::BUNDLE_ID)
        } else {
            hub_texthelper::is_accessibility_trusted(false)
        }
    }

    pub fn set_worktree_dir(&self, dir: impl Into<String>) -> HubResult<()> {
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.worktree_dir = dir.into();
            guard.clone()
        };
        cfg.save(&self.paths)?;
        let _ = self.publish_hub_updated();
        self.notify_ui_changed();
        Ok(())
    }

    pub fn set_port(&self, port: u16) -> HubResult<()> {
        if port < 1024 {
            return Err(HubError::Config(
                "port must be between 1024 and 65535".to_string(),
            ));
        }
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.port = port;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        self.notify_ui_changed();
        Ok(())
    }

    pub fn set_log_level(&self, level: impl Into<String>) -> HubResult<()> {
        let lvl = level.into().trim().to_ascii_lowercase();
        if !matches!(lvl.as_str(), "error" | "warn" | "info" | "debug" | "trace") {
            return Err(HubError::Config(format!("invalid log level: {lvl}")));
        }
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.log_level = lvl;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        self.notify_ui_changed();
        Ok(())
    }

    pub fn set_language(&self, lang: impl Into<String>) -> HubResult<()> {
        let l = lang.into().trim().to_string();
        if !matches!(l.as_str(), "system" | "zh-CN" | "en") {
            return Err(HubError::Config(format!("unsupported language: {l}")));
        }
        let cfg = {
            let mut guard = self.config.write().unwrap();
            guard.language = l;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        self.notify_ui_changed();
        Ok(())
    }

    pub fn set_harness_enabled(&self, id: HarnessId, enabled: bool) -> HubResult<()> {
        let key = HubConfig::harness_key(id).to_string();
        let cfg = {
            let mut guard = self.config.write().unwrap();
            let entry = guard.harness.entry(key).or_default();
            entry.enabled = enabled;
            guard.clone()
        };
        cfg.save(&self.paths)?;

        let updated_info = {
            let mut cache = self.harness_cache.write().unwrap();
            let mut found = None;
            for h in cache.iter_mut() {
                if h.id == id {
                    h.enabled = enabled;
                    found = Some(h.clone());
                }
            }
            found
        };
        if let Some(harness) = updated_info {
            let val = serde_json::to_value(HarnessUpdatedEvent { harness })?;
            let _ = self.publish_event(EventKind::HarnessUpdated, None, val);
        }
        self.notify_ui_changed();
        Ok(())
    }

    /// Whether the user chose not to see conversations of the app this one belongs to. One the Hub
    /// holds stays visible.
    pub(crate) fn is_hidden_by_source(&self, summary: &SessionSummary) -> bool {
        summary.origin == SessionOrigin::Desktop
            && summary.control != SessionControl::Managed
            && !self
                .config
                .read()
                .unwrap()
                .harness_source(summary.harness)
                .shows(summary.app)
    }

    /// `harness.setSource`: command line, desktop app, or both.
    pub async fn set_harness_source(
        &self,
        id: HarnessId,
        source: HarnessSource,
    ) -> HubResult<HarnessInfo> {
        let current = self.get_harness_info(id).await?;
        let cfg = {
            let mut guard = self.config.write().unwrap();
            let key = HubConfig::harness_key(id).to_string();
            guard.harness.entry(key).or_default().source = source;
            guard.clone()
        };
        cfg.save(&self.paths)?;
        if current.source == source {
            return Ok(current);
        }
        let harness = {
            let mut cache = self.harness_cache.write().unwrap();
            let slot = cache.iter_mut().find(|h| h.id == id);
            slot.map(|h| {
                h.source = source;
                h.clone()
            })
            .unwrap_or(HarnessInfo { source, ..current })
        };
        let val = serde_json::to_value(HarnessUpdatedEvent {
            harness: harness.clone(),
        })?;
        let _ = self.publish_event(EventKind::HarnessUpdated, None, val);
        self.notify_ui_changed();
        // The other program may be another version, or signed in differently.
        self.reprobe_harness(id).await;
        self.get_harness_info(id).await
    }

    pub async fn set_harness_path(&self, id: HarnessId, path: String) -> HubResult<()> {
        let trimmed = path.trim().to_string();
        if !trimmed.is_empty() {
            let expanded = expand_tilde(&trimmed);
            if !crate::probe::is_executable_file(&expanded) {
                return Err(HubError::Config(format!(
                    "harness executable not found or not executable: {}",
                    expanded.display()
                )));
            }
        }
        let key = HubConfig::harness_key(id).to_string();
        let cfg = {
            let mut guard = self.config.write().unwrap();
            let entry = guard.harness.entry(key).or_default();
            entry.path = trimmed.clone();
            guard.clone()
        };
        cfg.save(&self.paths)?;
        self.refresh_probes().await;
        if let Ok(harness) = self.get_harness_info(id).await {
            let val = serde_json::to_value(HarnessUpdatedEvent { harness })?;
            let _ = self.publish_event(EventKind::HarnessUpdated, None, val);
        }
        self.notify_ui_changed();
        Ok(())
    }

    pub async fn active_spectate_count(&self) -> usize {
        self.spectate.active_count().await
    }

    pub async fn is_spectating(&self, sid: &str) -> bool {
        self.spectate.is_active(sid).await
    }

    pub fn create_pair_invite(&self) -> HubResult<GeneratedInvite> {
        let addrs = self.advertised_addresses();
        self.pairing.create_invite(
            &self.db,
            &self.pki,
            &self.host_name(),
            self.current_port(),
            addrs,
        )
    }

    pub fn pending_pair_view(&self) -> Option<PendingPairView> {
        self.pairing.pending_pair_view()
    }

    pub fn approve_pending_pair(&self, pair_id: &str) -> HubResult<()> {
        let res = self.pairing.approve_pending_pair(pair_id);
        self.notify_ui_changed();
        res
    }

    pub fn deny_pending_pair(&self, pair_id: &str) -> HubResult<()> {
        let res = self.pairing.deny_pending_pair(pair_id);
        self.notify_ui_changed();
        res
    }

    pub fn advertised_addresses(&self) -> Vec<PairAddress> {
        discover_local_addresses()
    }

    pub fn effective_cap_for(&self, device_cap: Option<NormMode>) -> NormMode {
        self.config.read().unwrap().effective_cap(device_cap)
    }

    pub fn build_hub_info(&self, device_cap: Option<NormMode>) -> HubInfo {
        let cfg = self.config.read().unwrap().clone();
        let roots = self
            .db
            .list_roots()
            .unwrap_or_default()
            .into_iter()
            .map(|r| display_path_with_tilde(std::path::Path::new(&r)))
            .collect();
        let env = self.login_env.read().unwrap();
        let gh = has_gh_cli(&env);
        HubInfo {
            instance: self.pki.instance_id().to_string(),
            name: self.host_name(),
            os: current_host_os(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: ProtocolRange {
                min: PROTOCOL_VERSION,
                max: PROTOCOL_VERSION,
            },
            addresses: self.advertised_addresses(),
            roots,
            cap: cfg.effective_cap(device_cap),
            defaults: HubDefaults {
                mode: cfg.default_mode,
                worktree: cfg.default_worktree,
            },
            features: HubFeatures {
                text_helper: cfg.modules.text_helper,
                gh,
                queue_promote: true,
                queue_dispatch_state: true,
                interrupt_by_turn: true,
                harness_source: true,
            },
            queue_mode: cfg.queue_mode,
        }
    }

    /// Authenticates an mTLS client certificate DER against `devices` table + X.509 validity.
    pub fn authenticate_client_cert(
        &self,
        cert_der: Option<&[u8]>,
    ) -> Result<(DeviceRecord, bool), DeviceAuthErrorCode> {
        let Some(der) = cert_der else {
            return Err(DeviceAuthErrorCode::DeviceUnknown);
        };
        let fp = sha256_hex(der);
        let Ok(Some((dev, is_next))) = self.db.find_device_by_fingerprint(&fp) else {
            return Err(DeviceAuthErrorCode::DeviceUnknown);
        };
        if dev.revoked {
            return Err(DeviceAuthErrorCode::DeviceRevoked);
        }
        let now = now_ms();
        let db_expires = if is_next {
            dev.next_expires_at.unwrap_or(0)
        } else {
            dev.expires_at
        };
        if db_expires <= now || !cert_is_time_valid(der, now_secs() as i64) {
            return Err(DeviceAuthErrorCode::DeviceExpired);
        }
        Ok((dev, is_next))
    }

    /// Subscribes to immediate revocation signals for a `device_id`.
    /// Callers MUST also verify DB state after subscribing to avoid check-then-subscribe races.
    pub fn subscribe_device_revocation(&self, device_id: &str) -> watch::Receiver<bool> {
        let mut map = self.device_revocations.lock().unwrap();
        if let Some(tx) = map.get(device_id) {
            return tx.subscribe();
        }
        let already_revoked = self
            .db
            .get_device(device_id)
            .ok()
            .flatten()
            .is_some_and(|d| d.revoked);
        let (tx, rx) = watch::channel(already_revoked);
        map.insert(device_id.to_string(), tx);
        rx
    }

    /// Re-verifies that `device_id` exists, is not revoked, that `peer_fingerprint` matches
    /// either the active or pending-next certificate fingerprint, and that the matching cert
    /// has not expired.
    pub fn verify_device_fingerprint_active(
        &self,
        device_id: &str,
        peer_fingerprint: &str,
    ) -> Result<(DeviceRecord, bool), DeviceAuthErrorCode> {
        let Ok(Some(dev)) = self.db.get_device(device_id) else {
            return Err(DeviceAuthErrorCode::DeviceUnknown);
        };
        if dev.revoked {
            return Err(DeviceAuthErrorCode::DeviceRevoked);
        }
        let now = now_ms();
        if dev.fingerprint == peer_fingerprint {
            if dev.expires_at <= now {
                return Err(DeviceAuthErrorCode::DeviceExpired);
            }
            return Ok((dev, false));
        }
        if dev.next_fingerprint.as_deref() == Some(peer_fingerprint) {
            if dev.next_expires_at.unwrap_or(0) <= now {
                return Err(DeviceAuthErrorCode::DeviceExpired);
            }
            return Ok((dev, true));
        }
        Err(DeviceAuthErrorCode::DeviceUnknown)
    }

    /// Revokes a device, immediately emits `device.revoked` + `Close(4003)` on active WS
    /// connections, and triggers per-device revocation cancellation so read loops & uploads abort.
    pub fn revoke_device(&self, device_id: &str) -> HubResult<bool> {
        let changed = self.db.revoke_device(device_id)?;
        self.texthelper.release_for_device(device_id);
        #[cfg(target_os = "macos")]
        self.skydive.release(device_id, None);
        let _ = self.db.delete_device_text_bindings(device_id);
        let ts = now_ms();
        let revoked_frame = ServerFrame::Event {
            t: EventTag::Ev,
            seq: self.db.current_event_seq().unwrap_or(0),
            ts,
            k: EventKind::DeviceRevoked,
            sid: None,
            d: json!({}),
        };
        let revoked_text = serde_json::to_string(&revoked_frame)?;

        let targets: Vec<Arc<ConnectionHandle>> = {
            let mut map = self.connections.write().unwrap();
            let keys: Vec<ConnKey> = map
                .keys()
                .filter(|k| k.device_id == device_id)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };

        // Enqueue `device.revoked` + Close(4003) BEFORE waking cancel channels so the
        // outbound queue always carries the revocation event before closing.
        for conn in &targets {
            if conn.scope == ConnectionScope::Full {
                conn.outbound.push_frame_then_close(
                    revoked_text.clone(),
                    WS_CLOSE_REVOKED,
                    "device revoked",
                );
            } else {
                conn.outbound.push_close(WS_CLOSE_REVOKED, "device revoked");
            }
        }
        {
            let mut map = self.device_revocations.lock().unwrap();
            let tx = map
                .entry(device_id.to_string())
                .or_insert_with(|| watch::channel(true).0);
            let _ = tx.send(true);
        }
        for conn in targets {
            let _ = conn.cancel_tx.send(true);
        }
        self.notify_ui_changed();
        Ok(changed)
    }

    /// Kicks all active connections of `device_id` that were authenticated with an older certificate
    /// fingerprint once a renewed certificate has been promoted.
    fn kick_device_stale_cert_connections(&self, device_id: &str, active_fingerprint: &str) {
        let stale: Vec<Arc<ConnectionHandle>> = {
            let mut map = self.connections.write().unwrap();
            let keys: Vec<ConnKey> = map
                .iter()
                .filter(|(k, v)| {
                    k.device_id == device_id && v.peer_fingerprint != active_fingerprint
                })
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        for conn in stale {
            self.texthelper.release_for_connection(&conn.conn_id);
            conn.outbound
                .push_close(WS_CLOSE_REPLACED, "certificate rotated");
            let _ = conn.cancel_tx.send(true);
        }
    }

    pub fn register_connection(&self, handle: Arc<ConnectionHandle>) {
        let key = ConnKey::new(handle.device_id.clone(), handle.scope);
        let prev = {
            let mut map = self.connections.write().unwrap();
            map.insert(key, handle)
        };
        if let Some(old) = prev {
            old.outbound
                .push_close(WS_CLOSE_REPLACED, "replaced by newer connection");
            let _ = old.cancel_tx.send(true);
            #[cfg(target_os = "macos")]
            if old.scope == ConnectionScope::Full {
                self.skydive.release(&old.device_id, Some(&old.conn_id));
            }
        }
        // Without a client the list was refreshed only now and then.
        self.local_sync_wake.notify_one();
        self.notify_ui_changed();
    }

    pub fn unregister_connection(&self, device_id: &str, scope: ConnectionScope, conn_id: &str) {
        self.texthelper.release_for_connection(conn_id);
        #[cfg(target_os = "macos")]
        if scope == ConnectionScope::Full {
            self.skydive.release(device_id, Some(conn_id));
        }
        let mut map = self.connections.write().unwrap();
        let key = ConnKey::new(device_id, scope);
        if map.get(&key).is_some_and(|c| c.conn_id == conn_id) {
            map.remove(&key);
        }
        drop(map);
        self.notify_ui_changed();
    }

    pub fn active_connection_count(&self) -> usize {
        self.connections.read().unwrap().len()
    }

    pub async fn managed_session_count(&self) -> usize {
        self.sessions.managed_count().await
    }

    pub fn set_watched_sids(
        &self,
        device_id: &str,
        scope: ConnectionScope,
        conn_id: &str,
        sids: Vec<String>,
    ) -> HubResult<()> {
        if sids.len() > MAX_WATCHED_SESSIONS {
            return Err(HubError::protocol_with_data(
                ErrorCode::BadRequest,
                format!("cannot watch more than {MAX_WATCHED_SESSIONS} sessions"),
                json!({ "field": "sids" }),
            ));
        }
        let map = self.connections.read().unwrap();
        let key = ConnKey::new(device_id, scope);
        if let Some(handle) = map.get(&key)
            && handle.conn_id == conn_id
        {
            let mut watched = handle.watched.write().unwrap();
            watched.clear();
            for s in sids {
                watched.insert(s);
            }
        }
        Ok(())
    }

    /// Persists an event into SQLite with a monotonic `seq`, prunes old events if needed,
    /// and dispatches it to eligible active connections (index vs detail subscription rules).
    pub fn publish_event(
        &self,
        kind: EventKind,
        sid: Option<&str>,
        body: Value,
    ) -> HubResult<StoredEvent> {
        let ts = now_ms();
        let stored = {
            let _order = self.publish_order.lock().unwrap();
            let stored = self.db.append_event(kind, sid, &body, ts)?;
            self.dispatch_stored_event(&stored);
            stored
        };
        if stored.seq.is_multiple_of(500) {
            // Sums up the whole event log: not on an async worker.
            let db = self.db.clone();
            let prune = move || {
                let _ = db.prune_events(
                    EVENT_RETENTION_MAX_ROWS,
                    EVENT_RETENTION_MAX_AGE_MS,
                    EVENT_RETENTION_MAX_BYTES,
                    ts,
                );
            };
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => drop(handle.spawn_blocking(prune)),
                Err(_) => prune(),
            }
        }
        self.notify_ui_changed();
        Ok(stored)
    }

    pub fn publish_session_upserted(&self, summary: &SessionSummary) -> HubResult<()> {
        if self.is_hidden_by_source(summary) {
            return Ok(());
        }
        self.publish_session_let_go(summary)
    }

    /// The Hub no longer holds this conversation. Devices saw it until now, so they are told even if its
    /// source is one the user chose not to see: it leaves their list with the next listing.
    pub(crate) fn publish_session_let_go(&self, summary: &SessionSummary) -> HubResult<()> {
        let val = serde_json::to_value(SessionUpsertedEvent {
            session: summary.clone(),
        })?;
        self.publish_event(EventKind::SessionUpserted, None, val)?;
        Ok(())
    }

    pub fn publish_session_removed(&self, sid: &str) -> HubResult<()> {
        let val = serde_json::to_value(SessionRemovedEvent {
            sid: sid.to_string(),
        })?;
        self.publish_event(EventKind::SessionRemoved, None, val)?;
        Ok(())
    }

    pub fn publish_hub_updated(&self) -> HubResult<()> {
        let hub = self.build_hub_info(None);
        let val = serde_json::to_value(HubUpdatedEvent { hub })?;
        self.publish_event(EventKind::HubUpdated, None, val)?;
        Ok(())
    }

    pub(crate) fn broadcast_ephemeral_event(
        &self,
        kind: EventKind,
        sid: Option<&str>,
        body: Value,
    ) {
        let frame = ServerFrame::Event {
            t: EventTag::Ev,
            seq: 0,
            ts: now_ms(),
            k: kind,
            sid: sid.map(ToString::to_string),
            d: body,
        };
        let Ok(text) = serde_json::to_string(&frame) else {
            return;
        };
        let is_delta = kind == EventKind::ItemDelta;
        let conns: Vec<Arc<ConnectionHandle>> = {
            let map = self.connections.read().unwrap();
            map.values().cloned().collect()
        };
        for conn in conns {
            if conn.scope != ConnectionScope::Full {
                continue;
            }
            if let Some(target_sid) = sid
                && !conn.watched.read().unwrap().contains(target_sid)
            {
                continue;
            }
            conn.outbound.push_frame(text.clone(), is_delta);
        }
    }

    fn format_stored_event_for_device(
        &self,
        ev: &StoredEvent,
        device_cap: Option<NormMode>,
    ) -> Option<String> {
        let body = if ev.kind == EventKind::HubUpdated {
            let mut parsed: HubUpdatedEvent = serde_json::from_value(ev.body.clone()).ok()?;
            parsed.hub.cap = self.effective_cap_for(device_cap);
            serde_json::to_value(parsed).ok()?
        } else {
            ev.body.clone()
        };
        let frame = ServerFrame::Event {
            t: EventTag::Ev,
            seq: ev.seq,
            ts: ev.ts,
            k: ev.kind,
            sid: ev.sid.clone(),
            d: body,
        };
        serde_json::to_string(&frame).ok()
    }

    fn dispatch_stored_event(&self, ev: &StoredEvent) {
        let is_hub_updated = ev.kind == EventKind::HubUpdated;
        let shared_text = if is_hub_updated {
            None
        } else {
            let frame = ServerFrame::Event {
                t: EventTag::Ev,
                seq: ev.seq,
                ts: ev.ts,
                k: ev.kind,
                sid: ev.sid.clone(),
                d: ev.body.clone(),
            };
            serde_json::to_string(&frame).ok()
        };
        if !is_hub_updated && shared_text.is_none() {
            return;
        }
        let is_index =
            ev.kind.is_index_level() || (ev.kind == EventKind::SyncReset && ev.sid.is_none());

        let conns: Vec<Arc<ConnectionHandle>> = {
            let map = self.connections.read().unwrap();
            map.values().cloned().collect()
        };
        for conn in conns {
            if conn.scope != ConnectionScope::Full {
                continue;
            }
            if !is_index {
                let Some(ref target_sid) = ev.sid else {
                    continue;
                };
                if !conn.watched.read().unwrap().contains(target_sid) {
                    continue;
                }
            }
            let text = if is_hub_updated {
                let dev_cap = self
                    .db
                    .get_device(&conn.device_id)
                    .ok()
                    .flatten()
                    .and_then(|d| d.cap);
                let Some(t) = self.format_stored_event_for_device(ev, dev_cap) else {
                    continue;
                };
                t
            } else {
                shared_text.clone().unwrap()
            };
            conn.outbound.push_live_event(ev.seq, text);
        }
    }

    /// Executes `hub.hello`, performs protocol negotiation, re-verifies device revocation/expiry,
    /// atomically promotes renewed certs (kicking stale-cert connections), pauses live broadcast,
    /// enqueues `hello` response + `replay_frames` in strict order, and releases deduplicated live events (P1-02).
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_hub_hello(
        &self,
        conn_id: &str,
        req_id: &str,
        device: &mut DeviceRecord,
        peer_fingerprint: &str,
        matched_next_cert: bool,
        outbound: Arc<OutboundQueue>,
        cancel_tx: watch::Sender<bool>,
        params: HubHelloParams,
    ) -> HubResult<(ConnectionScope, String)> {
        if params.protocol.min > PROTOCOL_VERSION || params.protocol.max < PROTOCOL_VERSION {
            return Err(HubError::protocol(
                ErrorCode::ProtocolUnsupported,
                format!(
                    "unsupported protocol range {}..={}, hub supports {}",
                    params.protocol.min, params.protocol.max, PROTOCOL_VERSION
                ),
            ));
        }

        // Re-verify device is not revoked, not expired, and still matches peer_fingerprint
        // (closes pre-hello revocation / expiry race window).
        let (fresh_dev, is_next) = self
            .verify_device_fingerprint_active(&device.id, peer_fingerprint)
            .map_err(|code| {
                HubError::protocol(
                    ErrorCode::Forbidden,
                    match code {
                        DeviceAuthErrorCode::DeviceRevoked => "device has been revoked",
                        DeviceAuthErrorCode::DeviceExpired => "device certificate has expired",
                        DeviceAuthErrorCode::DeviceUnknown => {
                            "device certificate is no longer valid"
                        }
                    },
                )
            })?;
        *device = fresh_dev;

        // Promote renewed certificate conditionally on first successful hub.hello (02-protocol.md section 8.1)
        if (matched_next_cert || is_next)
            && self
                .db
                .promote_device_next_cert(&device.id, peer_fingerprint)?
        {
            self.kick_device_stale_cert_connections(&device.id, peer_fingerprint);
            if let Some(refreshed) = self.db.get_device(&device.id)? {
                *device = refreshed;
            }
        }
        let _ = self.db.touch_device_last_seen(&device.id, now_ms());

        let scope = params.scope.unwrap_or(ConnectionScope::Full);
        let locale = params.client.locale.clone();

        // Pause live broadcasts BEFORE registering connection so no live event can overtake
        // the `hub.hello` response or `replay_frames` (P1-02).
        outbound.pause_live();
        let handle = Arc::new(ConnectionHandle {
            conn_id: conn_id.to_string(),
            device_id: device.id.clone(),
            peer_fingerprint: peer_fingerprint.to_string(),
            scope,
            outbound: Arc::clone(&outbound),
            cancel_tx,
            watched: RwLock::new(HashSet::new()),
        });
        self.register_connection(handle);

        // Re-verify after registration to close any concurrent revocation race window.
        if self
            .verify_device_fingerprint_active(&device.id, peer_fingerprint)
            .is_err()
        {
            self.unregister_connection(&device.id, scope, conn_id);
            outbound.release_live(u64::MAX);
            return Err(HubError::protocol(
                ErrorCode::Forbidden,
                "device revoked or expired during handshake",
            ));
        }

        let current_seq = self.db.current_event_seq()?;
        let mut max_replayed_seq = current_seq;
        let mut replay_frames = Vec::new();
        let resume_ok = if scope == ConnectionScope::Full {
            if let Some(resume) = params.resume {
                match self.db.events_since(resume.seq)? {
                    Some(events) => {
                        for ev in events {
                            if ev.seq > max_replayed_seq {
                                max_replayed_seq = ev.seq;
                            }
                            // Only index-level events (and global sync.reset) are pushed before session.watch
                            let is_index = ev.kind.is_index_level()
                                || (ev.kind == EventKind::SyncReset && ev.sid.is_none());
                            if is_index
                                && let Some(text) =
                                    self.format_stored_event_for_device(&ev, device.cap)
                            {
                                replay_frames.push(text);
                            }
                        }
                        // 补发的帧会一次性进入这条连接的发送队列。积压太多时（例如设备离线一夜，
                        // 期间会话索引反复刷新）整批补发会撑爆队列、连接以 4008 被断开，客户端随即
                        // 重连、再次撑爆，形成死循环。超过队列一半时改为要求客户端整体重拉
                        // （resume.ok = false，见 02-protocol.md 5.4）。
                        let replay_limit = (self.tuning.outbound_queue_cap / 2).max(64);
                        if replay_frames.len() > replay_limit {
                            tracing::info!(
                                backlog = replay_frames.len(),
                                limit = replay_limit,
                                "resume backlog too large, asking client to resync"
                            );
                            replay_frames.clear();
                            max_replayed_seq = current_seq;
                            false
                        } else {
                            true
                        }
                    }
                    None => false,
                }
            } else {
                true
            }
        } else {
            true
        };

        let (harnesses, quotas) = if scope == ConnectionScope::Full {
            (
                self.harness_cache.read().unwrap().clone(),
                self.list_enriched_quotas(None)?,
            )
        } else {
            (Vec::new(), Vec::new())
        };

        let result = HubHelloResult {
            protocol: PROTOCOL_VERSION,
            hub: self.build_hub_info(device.cap),
            device: HelloDeviceSummary {
                id: device.id.clone(),
                name: device.name.clone(),
                role: device.role,
            },
            harnesses,
            quotas,
            seq: max_replayed_seq,
            resume: HelloResumeResult { ok: resume_ok },
        };

        let hello_frame = ServerFrame::Response {
            t: ResponseTag::Res,
            id: req_id.to_string(),
            ok: true,
            r: Some(serde_json::to_value(result)?),
            e: None,
        };
        outbound.push_frame(serde_json::to_string(&hello_frame)?, false);
        for ev_text in replay_frames {
            outbound.push_frame(ev_text, false);
        }
        outbound.release_live(max_replayed_seq);

        Ok((scope, locale))
    }

    /// Dispatches an authenticated, post-hello RPC method with scope, role, cap, and idempotent receipt handling.
    /// Failures are logged at `warn` with the method, session id (when present), duration and error code.
    pub async fn dispatch_rpc(
        self: &Arc<Self>,
        ctx: &RequestContext,
        method: MethodName,
        params: Value,
        op: Option<String>,
    ) -> Result<Value, ErrorBody> {
        let started = std::time::Instant::now();
        let sid = params
            .get("sid")
            .and_then(Value::as_str)
            .map(str::to_string);
        let res = self.dispatch_rpc_inner(ctx, method, params, op).await;
        if let Err(err) = &res {
            let method_name = serde_json::to_value(method)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| format!("{method:?}"));
            let code = serde_json::to_value(err.code)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| format!("{:?}", err.code));
            tracing::warn!(
                method = %method_name,
                sid = sid.as_deref().unwrap_or("-"),
                device = %ctx.device.id,
                duration_ms = started.elapsed().as_millis() as u64,
                code = %code,
                msg = %err.msg,
                "rpc failed"
            );
        }
        res
    }

    async fn dispatch_rpc_inner(
        self: &Arc<Self>,
        ctx: &RequestContext,
        method: MethodName,
        params: Value,
        op: Option<String>,
    ) -> Result<Value, ErrorBody> {
        // Scope enforcement
        if ctx.scope == ConnectionScope::Texthelper && !method.allowed_in_texthelper_scope() {
            return Err(ErrorBody {
                code: ErrorCode::ScopeForbidden,
                msg: "method is not allowed on texthelper-scoped connection".to_string(),
                data: None,
            });
        }

        // Refresh latest device record from DB and re-verify revocation, expiry, and cert fingerprint
        // so live revocation, expiry, cert rotation, and role/cap changes take effect immediately.
        let (latest_device, _) =
            match self.verify_device_fingerprint_active(&ctx.device.id, &ctx.peer_fingerprint) {
                Ok(pair) => pair,
                Err(code) => {
                    return Err(ErrorBody {
                        code: ErrorCode::Forbidden,
                        msg: match code {
                            DeviceAuthErrorCode::DeviceRevoked => {
                                "device not found or revoked".to_string()
                            }
                            DeviceAuthErrorCode::DeviceExpired => {
                                "device certificate has expired".to_string()
                            }
                            DeviceAuthErrorCode::DeviceUnknown => {
                                "device certificate is no longer active".to_string()
                            }
                        },
                        data: None,
                    });
                }
            };
        let mut live_ctx = ctx.clone();
        live_ctx.device = latest_device;

        // Role & read-only cap enforcement (device.renew & device.rename are exempt)
        if method.requires_operator() {
            let eff_cap = self.effective_cap_for(live_ctx.device.cap);
            if live_ctx.device.role == DeviceRole::Viewer || eff_cap == NormMode::ReadOnly {
                return Err(ErrorBody {
                    code: ErrorCode::Forbidden,
                    msg: "write method forbidden for viewer or read_only cap".to_string(),
                    data: None,
                });
            }
        }

        // Idempotent receipt handling for all write methods
        if method.requires_op() {
            let Some(op_id) = op else {
                return Err(ErrorBody {
                    code: ErrorCode::BadRequest,
                    msg: "write method requires an idempotency 'op' identifier".to_string(),
                    data: Some(json!({ "field": "op" })),
                });
            };
            if !is_valid_identifier(&op_id) {
                return Err(ErrorBody {
                    code: ErrorCode::BadRequest,
                    msg: "invalid 'op' identifier format".to_string(),
                    data: Some(json!({ "field": "op" })),
                });
            }
            return self
                .execute_with_receipt(&live_ctx, method, params, &op_id)
                .await;
        }

        self.execute_method(&live_ctx, method, params)
            .await
            .map_err(HubError::into_error_body)
    }

    async fn execute_with_receipt(
        self: &Arc<Self>,
        ctx: &RequestContext,
        method: MethodName,
        params: Value,
        op_id: &str,
    ) -> Result<Value, ErrorBody> {
        struct InflightOpGuard {
            rt: Arc<HubRuntime>,
            key: (String, String),
            tx: watch::Sender<bool>,
        }
        impl Drop for InflightOpGuard {
            fn drop(&mut self) {
                {
                    let mut map = self.rt.inflight_ops.lock().unwrap();
                    if map
                        .get(&self.key)
                        .is_some_and(|existing| existing.same_channel(&self.tx))
                    {
                        map.remove(&self.key);
                    }
                }
                let _ = self.tx.send(true);
            }
        }

        let method_name = serde_json::to_value(method)
            .ok()
            .and_then(|v| v.as_str().map(ToString::to_string))
            .unwrap_or_else(|| format!("{method:?}"));
        let params_hash = sha256_hex(canonical_json(&params).as_bytes());
        let key = (ctx.device.id.clone(), op_id.to_string());

        // Lossless watch-channel loop: waiters can never miss a completion signal and losing
        // racers can never delete the winner's key (P1-01).
        let _inflight_guard = loop {
            match self.db.get_receipt(&ctx.device.id, op_id) {
                Ok(Some(rec)) => {
                    if rec.params_hash != params_hash || rec.method != method_name {
                        return Err(ErrorBody {
                            code: ErrorCode::OpConflict,
                            msg: "op id was already used with different method or parameters"
                                .to_string(),
                            data: None,
                        });
                    }
                    match rec.state {
                        OpState::Done => {
                            let val = rec
                                .result_json
                                .as_deref()
                                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                                .unwrap_or_else(|| json!({}));
                            return Ok(val);
                        }
                        OpState::Failed => {
                            let err = rec
                                .result_json
                                .as_deref()
                                .and_then(|s| serde_json::from_str::<ErrorBody>(s).ok())
                                .unwrap_or(ErrorBody {
                                    code: ErrorCode::Internal,
                                    msg: "operation previously failed".to_string(),
                                    data: None,
                                });
                            return Err(err);
                        }
                        OpState::Unknown => {
                            return Err(ErrorBody {
                                code: ErrorCode::OpConflict,
                                msg: "operation outcome is unknown after hub restart; inspect via op.read"
                                    .to_string(),
                                data: None,
                            });
                        }
                        OpState::Running => {
                            let maybe_rx = {
                                let map = self.inflight_ops.lock().unwrap();
                                map.get(&key).map(watch::Sender::subscribe)
                            };
                            if let Some(mut rx) = maybe_rx {
                                if !*rx.borrow() {
                                    let _ = rx.changed().await;
                                }
                                continue;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                        OpState::NotFound => {}
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(e.into_error_body()),
            }

            // Atomically claim the in-flight slot before touching SQLite.
            let guard_or_waiter = {
                let mut map = self.inflight_ops.lock().unwrap();
                if let Some(existing) = map.get(&key) {
                    Err(existing.subscribe())
                } else {
                    let (tx, _rx) = watch::channel(false);
                    map.insert(key.clone(), tx.clone());
                    Ok(InflightOpGuard {
                        rt: Arc::clone(self),
                        key: key.clone(),
                        tx,
                    })
                }
            };

            let guard = match guard_or_waiter {
                Ok(g) => g,
                Err(mut rx) => {
                    if !*rx.borrow() {
                        let _ = rx.changed().await;
                    }
                    continue;
                }
            };

            match self.db.insert_running_receipt(
                &ctx.device.id,
                op_id,
                &method_name,
                &params_hash,
                now_ms(),
            ) {
                Ok(true) => break guard,
                Ok(false) => {
                    // Receipt row already exists in DB; drop our own guard safely and re-read DB.
                    drop(guard);
                    continue;
                }
                Err(e) => {
                    drop(guard);
                    return Err(e.into_error_body());
                }
            }
        };

        let outcome = self
            .execute_method(ctx, method, params)
            .await
            .map_err(HubError::into_error_body);

        match &outcome {
            Ok(val) => {
                let _ = self.db.complete_receipt_done(&ctx.device.id, op_id, val);
            }
            Err(err) => {
                let _ = self.db.complete_receipt_failed(&ctx.device.id, op_id, err);
            }
        }
        let _ = self.db.prune_receipts(
            &ctx.device.id,
            RECEIPT_RETENTION_MAX_AGE_MS,
            RECEIPT_RETENTION_MAX_PER_DEVICE,
            now_ms(),
        );

        // `_inflight_guard` drops right here, removing `key` and broadcasting `true` to all waiters.
        outcome
    }

    async fn execute_method(
        self: &Arc<Self>,
        ctx: &RequestContext,
        method: MethodName,
        params: Value,
    ) -> HubResult<Value> {
        match method {
            MethodName::HubHello => Err(HubError::protocol(
                ErrorCode::BadRequest,
                "hub.hello already completed on this connection",
            )),
            MethodName::HubState => {
                let (harnesses, quotas) = if ctx.scope == ConnectionScope::Full {
                    (
                        self.harness_cache.read().unwrap().clone(),
                        self.list_enriched_quotas(None)?,
                    )
                } else {
                    (Vec::new(), Vec::new())
                };
                Ok(serde_json::to_value(HubStateResult {
                    hub: self.build_hub_info(ctx.device.cap),
                    harnesses,
                    quotas,
                })?)
            }
            MethodName::HubSetCap => {
                let p: HubSetCapParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_hub_set_cap(ctx, p)?)?)
            }
            MethodName::HarnessSetSource => {
                let p: HarnessSetSourceParams = parse_params(params)?;
                let harness = self.set_harness_source(p.harness, p.source).await?;
                Ok(serde_json::to_value(HarnessSetSourceResult { harness })?)
            }
            MethodName::SessionOpenInApp => {
                let p: hub_proto::SidParams = parse_params(params)?;
                self.handle_session_open_in_app(p).await
            }
            MethodName::OpRead => {
                let p: OpReadParams = parse_params(params)?;
                let res = match self.db.get_receipt(&ctx.device.id, &p.op)? {
                    None => OpReadResult {
                        state: OpState::NotFound,
                        result: None,
                        error: None,
                    },
                    Some(rec) => match rec.state {
                        OpState::Done => OpReadResult {
                            state: OpState::Done,
                            result: rec
                                .result_json
                                .as_deref()
                                .and_then(|s| serde_json::from_str(s).ok()),
                            error: None,
                        },
                        OpState::Failed => OpReadResult {
                            state: OpState::Failed,
                            result: None,
                            error: rec
                                .result_json
                                .as_deref()
                                .and_then(|s| serde_json::from_str(s).ok()),
                        },
                        other => OpReadResult {
                            state: other,
                            result: None,
                            error: None,
                        },
                    },
                };
                Ok(serde_json::to_value(res)?)
            }
            MethodName::DeviceRenew => {
                let p: DeviceRenewParams = parse_params(params)?;
                let remaining_ms = ctx.device.expires_at.saturating_sub(now_ms());
                let window_ms = i64::from(DEVICE_CERT_RENEW_WINDOW_DAYS) * 86_400 * 1000;
                if remaining_ms >= window_ms {
                    return Err(HubError::protocol(
                        ErrorCode::BadRequest,
                        "device certificate is not within the 45-day renewal window",
                    ));
                }
                let issued = self.pki.issue_device_cert(&p.csr)?;
                self.db.set_device_next_cert(
                    &ctx.device.id,
                    &issued.fingerprint,
                    issued.expires_at_ms,
                )?;
                Ok(serde_json::to_value(DeviceRenewResult {
                    certificate: issued.cert_pem,
                })?)
            }
            MethodName::DeviceRename => {
                let p: DeviceRenameParams = parse_params(params)?;
                validate_device_name(&p.name)?;
                self.db.rename_device(&ctx.device.id, p.name.trim())?;
                let _ = self.publish_hub_updated();
                self.notify_ui_changed();
                Ok(json!({}))
            }
            MethodName::BlobBegin => {
                let p: BlobBeginParams = parse_params(params)?;
                let res = self.blobs.begin_upload(&ctx.device.id, p)?;
                Ok(serde_json::to_value(res)?)
            }
            MethodName::HarnessModels => {
                let p: HarnessModelsParams = parse_params(params)?;
                let adapter = self.get_adapter(p.harness)?;
                let cwd = if let Some(ref pid) = p.project_id {
                    let pr = self.db.get_project(pid)?.ok_or_else(|| {
                        HubError::protocol(ErrorCode::NotFound, "project not found")
                    })?;
                    let allowed_roots: Vec<PathBuf> = self
                        .db
                        .list_roots()?
                        .into_iter()
                        .map(PathBuf::from)
                        .collect();
                    resolve_within_roots(&allowed_roots, std::path::Path::new(&pr.path), ".")?
                } else {
                    self.db
                        .list_roots()?
                        .into_iter()
                        .next()
                        .map(PathBuf::from)
                        .unwrap_or_else(std::env::temp_dir)
                };
                let models = adapter.models(&cwd).await.map_err(|e| match e {
                    hub_adapters::AdapterError::NotLoggedIn => HubError::protocol(
                        ErrorCode::HarnessNotLoggedIn,
                        "harness is not logged in",
                    ),
                    hub_adapters::AdapterError::Missing => HubError::protocol(
                        ErrorCode::HarnessMissing,
                        "harness binary is not installed",
                    ),
                    other => HubError::protocol(
                        ErrorCode::HarnessNotReady,
                        format!("failed to load models: {other}"),
                    ),
                })?;
                if !models.is_empty() {
                    let mut cache = self.harness_cache.write().unwrap();
                    if let Some(info) = cache.iter_mut().find(|h| h.id == p.harness) {
                        info.models = Some(models.clone());
                    }
                }
                Ok(serde_json::to_value(HarnessModelsResult { models })?)
            }
            MethodName::QuotaRead => {
                let p: QuotaReadParams = parse_params_or_default(params)?;
                Ok(serde_json::to_value(self.handle_quota_read(p).await?)?)
            }
            MethodName::ProjectList => {
                let allowed_roots: Vec<PathBuf> = self
                    .db
                    .list_roots()?
                    .into_iter()
                    .filter_map(|r| fs::canonicalize(r).ok())
                    .collect();
                // Auto-register any git repos at depth 1 or depth 2 inside allowed roots so
                // nested workspace folders (e.g. Developer/Projects/RemoteDesktop) appear automatically.
                let existing_rows = self.db.list_projects()?;
                for root in &allowed_roots {
                    let root_str = root.to_string_lossy().to_string();
                    let mut found_child_repo = false;
                    let mut registered_count = 0usize;
                    if let Ok(entries) = fs::read_dir(root) {
                        let mut child_dirs: Vec<PathBuf> = entries
                            .flatten()
                            .map(|e| e.path())
                            .filter(|p| {
                                p.is_dir()
                                    && p.file_name()
                                        .and_then(|n| n.to_str())
                                        .map(|n| {
                                            !n.starts_with('.')
                                                && n != "node_modules"
                                                && n != "target"
                                                && n != "build"
                                        })
                                        .unwrap_or(false)
                            })
                            .collect();
                        child_dirs.sort();
                        for child in child_dirs.into_iter().take(64) {
                            if registered_count >= 120 {
                                break;
                            }
                            if child.join(".git").exists() {
                                found_child_repo = true;
                                registered_count += 1;
                                if let Some(rel) = child.file_name().and_then(|n| n.to_str()) {
                                    let _ = self.resolve_or_register_project(
                                        None,
                                        Some(&root_str),
                                        Some(rel),
                                    );
                                }
                            } else if let Ok(sub_entries) = fs::read_dir(&child) {
                                let mut sub_dirs: Vec<PathBuf> = sub_entries
                                    .flatten()
                                    .map(|e| e.path())
                                    .filter(|p| {
                                        p.is_dir()
                                            && p.file_name()
                                                .and_then(|n| n.to_str())
                                                .map(|n| {
                                                    !n.starts_with('.')
                                                        && n != "node_modules"
                                                        && n != "target"
                                                        && n != "build"
                                                })
                                                .unwrap_or(false)
                                    })
                                    .collect();
                                sub_dirs.sort();
                                for sub in sub_dirs.into_iter().take(48) {
                                    if registered_count >= 120 {
                                        break;
                                    }
                                    if sub.join(".git").exists() {
                                        found_child_repo = true;
                                        registered_count += 1;
                                        if let Ok(rel_path) = sub.strip_prefix(root)
                                            && let Some(rel) = rel_path.to_str()
                                        {
                                            let _ = self.resolve_or_register_project(
                                                None,
                                                Some(&root_str),
                                                Some(rel),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let has_existing_in_root = existing_rows.iter().any(|r| {
                        fs::canonicalize(&r.path)
                            .map(|p| p.starts_with(root))
                            .unwrap_or(false)
                    });
                    if root.join(".git").exists() || (!found_child_repo && !has_existing_in_root) {
                        let _ = self.resolve_or_register_project(None, Some(&root_str), Some("."));
                    }
                }
                let sessions = self.db.list_sessions()?;
                let rows = self.db.list_projects()?;
                let env = self.login_env.read().unwrap().clone();
                let mut projects = Vec::new();
                for row in rows {
                    let Ok(canon) = fs::canonicalize(&row.path) else {
                        continue;
                    };
                    if !allowed_roots.iter().any(|r| canon.starts_with(r)) {
                        continue;
                    }
                    let mut harnesses: Vec<HarnessId> = sessions
                        .iter()
                        .filter(|s| s.project_id == row.id)
                        .map(|s| s.harness)
                        .collect();
                    harnesses.sort_by_key(|h| format!("{h:?}"));
                    harnesses.dedup();
                    let mut proj = row.to_proto(display_path_with_tilde(&canon), harnesses);
                    proj.git = probe_project_git(&canon, &env).await;
                    projects.push(proj);
                }
                Ok(serde_json::to_value(ProjectListResult { projects })?)
            }
            MethodName::ProjectBrowse => {
                let p: ProjectBrowseParams = parse_params(params)?;
                let allowed_roots: Vec<PathBuf> = self
                    .db
                    .list_roots()?
                    .into_iter()
                    .map(PathBuf::from)
                    .collect();
                let root_path = expand_tilde(&p.root);
                let target_dir = resolve_within_roots(&allowed_roots, &root_path, &p.path)?;
                if !target_dir.is_dir() {
                    return Err(HubError::protocol(
                        ErrorCode::BadRequest,
                        "browse target is not a directory",
                    ));
                }
                let canon_roots: Vec<PathBuf> = allowed_roots
                    .iter()
                    .filter_map(|r| fs::canonicalize(r).ok())
                    .collect();
                let projects = self.db.list_projects()?;
                let project_paths: HashSet<String> =
                    projects.into_iter().map(|pr| pr.path).collect();

                let mut entries = Vec::new();
                for entry in fs::read_dir(&target_dir)? {
                    let Ok(entry) = entry else { continue };
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if is_ignored_browse_dir(&name) {
                        continue;
                    }
                    let Ok(child_canon) = fs::canonicalize(entry.path()) else {
                        continue;
                    };
                    // Exclude symlinks pointing outside allowed roots (03-hub.md section 8)
                    if !canon_roots.iter().any(|r| child_canon.starts_with(r)) {
                        continue;
                    }
                    if !child_canon.is_dir() {
                        continue;
                    }
                    let is_repo = child_canon.join(".git").exists();
                    let has_sessions =
                        project_paths.contains(&child_canon.to_string_lossy().into_owned());
                    entries.push(ProjectBrowseEntry {
                        name,
                        dir: true,
                        is_repo: if is_repo { Some(true) } else { None },
                        has_sessions: if has_sessions { Some(true) } else { None },
                    });
                }
                entries.sort_by(|a, b| a.name.cmp(&b.name));
                entries.truncate(500);
                Ok(serde_json::to_value(ProjectBrowseResult { entries })?)
            }
            MethodName::SessionList => {
                let p: hub_proto::SessionListParams = parse_params_or_default(params)?;
                Ok(serde_json::to_value(self.handle_session_list(p).await?)?)
            }
            MethodName::SessionRead => {
                let p: hub_proto::SessionReadParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_session_read(p).await?)?)
            }
            MethodName::SessionWatch => {
                let p: SessionWatchParams = parse_params(params)?;
                self.set_watched_sids(&ctx.device.id, ctx.scope, &ctx.conn_id, p.sids)?;
                self.sync_spectate_watchers().await;
                Ok(json!({}))
            }
            MethodName::SessionCreate => {
                let p: hub_proto::SessionCreateParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_create(ctx, p).await?,
                )?)
            }
            MethodName::SessionTake => {
                let p: hub_proto::SessionTakeParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_take(ctx, p).await?,
                )?)
            }
            MethodName::SessionRelease => {
                let p: hub_proto::SidParams = parse_params(params)?;
                self.handle_session_release(p).await
            }
            MethodName::SessionRename => {
                let p: hub_proto::SessionRenameParams = parse_params(params)?;
                self.handle_session_rename(p).await
            }
            MethodName::SessionArchive => {
                let p: hub_proto::SidParams = parse_params(params)?;
                self.handle_session_archive(p, true).await
            }
            MethodName::SessionUnarchive => {
                let p: hub_proto::SidParams = parse_params(params)?;
                self.handle_session_archive(p, false).await
            }
            MethodName::SessionFork => {
                let p: hub_proto::SessionForkParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_fork(ctx, p).await?,
                )?)
            }
            MethodName::SessionCompact => {
                let p: hub_proto::SidParams = parse_params(params)?;
                self.handle_session_compact(p).await
            }
            MethodName::SessionConfig => {
                let p: hub_proto::SessionConfigParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_config(ctx, p).await?,
                )?)
            }
            MethodName::SessionHandoff => {
                let p: hub_proto::SessionHandoffParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_handoff(ctx, p).await?,
                )?)
            }
            MethodName::SessionAgents => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_session_agents(p).await?)?)
            }
            MethodName::SessionAgentItems => {
                let p: hub_proto::SessionAgentItemsParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_agent_items(p).await?,
                )?)
            }
            MethodName::SessionArtifacts => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_session_artifacts(p).await?,
                )?)
            }
            MethodName::SessionBg => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_session_bg(p).await?)?)
            }
            MethodName::SessionBgStop => {
                let p: hub_proto::SessionBgStopParams = parse_params(params)?;
                self.handle_session_bg_stop(p).await
            }
            MethodName::SessionEnv => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_session_env(p).await?)?)
            }
            MethodName::TurnSend => {
                let p: hub_proto::TurnSendParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_turn_send(ctx, p).await?)?)
            }
            MethodName::TurnInterrupt => {
                let p: hub_proto::TurnInterruptParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_turn_interrupt(p).await?)?)
            }
            MethodName::QueueRemove => {
                let p: hub_proto::QueueRemoveParams = parse_params(params)?;
                self.handle_queue_remove(p).await
            }
            MethodName::QueuePromote => {
                let p: hub_proto::QueuePromoteParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_queue_promote(ctx, p).await?,
                )?)
            }
            MethodName::ApprovalAnswer => {
                let p: hub_proto::ApprovalAnswerParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_approval_answer(ctx, p).await?,
                )?)
            }
            MethodName::QuestionAnswer => {
                let p: hub_proto::QuestionAnswerParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_question_answer(ctx, p).await?,
                )?)
            }
            MethodName::TexthelperBind => {
                if !self.config.read().unwrap().modules.text_helper {
                    return Err(HubError::protocol(
                        ErrorCode::ModuleDisabled,
                        "texthelper module is disabled on host",
                    ));
                }
                let p: hub_proto::TextHelperBindParams = parse_params(params)?;
                let approved = self.db.find_text_binding(
                    &ctx.device.id,
                    p.protocol,
                    &p.connection_key,
                    p.display_id,
                    p.frame_width,
                    p.frame_height,
                )?;
                let res = self
                    .texthelper
                    .bind(&ctx.device.id, &ctx.device.name, &ctx.conn_id, &p, approved)
                    .map_err(|e| {
                        self.notify_ui_changed();
                        map_texthelper_error(e)
                    })?;
                self.notify_ui_changed();
                Ok(serde_json::to_value(res)?)
            }
            MethodName::TexthelperSnapshot => {
                if !self.config.read().unwrap().modules.text_helper {
                    return Err(HubError::protocol(
                        ErrorCode::ModuleDisabled,
                        "texthelper module is disabled on host",
                    ));
                }
                let p: hub_proto::TextHelperSnapshotParams = parse_params(params)?;
                let res = self
                    .texthelper
                    .snapshot(&ctx.device.id, &p)
                    .map_err(map_texthelper_error)?;
                Ok(serde_json::to_value(res)?)
            }
            MethodName::TexthelperRelease => {
                if !self.config.read().unwrap().modules.text_helper {
                    return Err(HubError::protocol(
                        ErrorCode::ModuleDisabled,
                        "texthelper module is disabled on host",
                    ));
                }
                let p: hub_proto::TextHelperReleaseParams = parse_params(params)?;
                let _ = self.texthelper.release(&ctx.device.id, &p.lease);
                Ok(json!({}))
            }
            MethodName::FsList => {
                let p: hub_proto::FsListParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_fs_list(p).await?)?)
            }
            MethodName::FsRead => {
                let p: hub_proto::FsReadParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_fs_read(p).await?)?)
            }
            MethodName::FsSearch => {
                let p: hub_proto::FsSearchParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_fs_search(p).await?)?)
            }
            MethodName::GitState => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_state(p).await?)?)
            }
            MethodName::GitDiff => {
                let p: hub_proto::GitDiffParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_diff(p).await?)?)
            }
            MethodName::GitDraft => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_draft(p).await?)?)
            }
            MethodName::GitCommit => {
                let p: hub_proto::GitCommitParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_commit(p).await?)?)
            }
            MethodName::GitPush => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_push(p).await?)?)
            }
            MethodName::GitPr => {
                let p: hub_proto::GitPrParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_git_pr(p).await?)?)
            }
            MethodName::WorktreeRemove => {
                let p: hub_proto::WorktreeRemoveParams = parse_params(params)?;
                self.handle_worktree_remove(p).await
            }
            MethodName::CheckpointList => {
                let p: hub_proto::SidParams = parse_params(params)?;
                Ok(serde_json::to_value(self.handle_checkpoint_list(p).await?)?)
            }
            MethodName::CheckpointRestore => {
                let p: hub_proto::CheckpointRestoreParams = parse_params(params)?;
                Ok(serde_json::to_value(
                    self.handle_checkpoint_restore(ctx, p).await?,
                )?)
            }
        }
    }
}

fn map_texthelper_error(err: hub_texthelper::TextHelperError) -> HubError {
    match err {
        hub_texthelper::TextHelperError::BadRequest(msg) => {
            HubError::protocol(ErrorCode::BadRequest, msg)
        }
        hub_texthelper::TextHelperError::CaptureBindingMismatch(msg) => {
            HubError::protocol(ErrorCode::CaptureBindingMismatch, msg)
        }
        hub_texthelper::TextHelperError::BindingPending { pending } => {
            HubError::protocol_with_data(
                ErrorCode::TextBindingPending,
                "device texthelper binding awaits confirmation on host",
                json!({
                    "bindingId": pending.binding_id,
                    "expiresAt": pending.expires_at,
                    "candidates": pending.candidates.len(),
                }),
            )
        }
        hub_texthelper::TextHelperError::LeaseLimit => {
            HubError::protocol(ErrorCode::LeaseLimit, "texthelper lease limit reached")
        }
        hub_texthelper::TextHelperError::LeaseExpired => HubError::protocol(
            ErrorCode::LeaseExpired,
            "texthelper lease expired or invalid",
        ),
        hub_texthelper::TextHelperError::NotFound(id) => {
            HubError::protocol(ErrorCode::NotFound, format!("text binding not found: {id}"))
        }
    }
}

fn parse_params<T: serde::de::DeserializeOwned>(val: Value) -> HubResult<T> {
    serde_json::from_value(val).map_err(|e| {
        HubError::protocol(
            ErrorCode::BadRequest,
            format!("invalid request params: {e}"),
        )
    })
}

fn parse_params_or_default<T: serde::de::DeserializeOwned + Default>(val: Value) -> HubResult<T> {
    if val.is_null() {
        return Ok(T::default());
    }
    parse_params(val)
}

/// Deterministic canonical JSON representation (recursively sorted object keys) for receipt parameter hashing.
pub fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            for (idx, k) in keys.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap_or_default());
                out.push(':');
                out.push_str(&canonical_json(&map[k]));
            }
            out.push('}');
            out
        }
        Value::Array(arr) => {
            let mut out = String::from("[");
            for (idx, v) in arr.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&canonical_json(v));
            }
            out.push(']');
            out
        }
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

pub fn make_conn_id() -> String {
    format!("conn_{}", Ulid::new())
}

#[cfg(test)]
mod local_sync_tests {
    use super::*;

    #[test]
    fn sessions_are_listed_every_minute_only_for_a_client() {
        let minute = Duration::from_secs(60);
        assert!(local_sync_due(1, minute));
        assert!(!local_sync_due(0, minute));
        assert!(!local_sync_due(0, 9 * minute));
        assert!(local_sync_due(0, 10 * minute));
    }
}
