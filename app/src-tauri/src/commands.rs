use crate::tray_icon::TrayVisualState;
use crate::updater::UpdateInfoDto;
use hub_core::pairing::PendingPairView;
use hub_core::{
    ApprovedBinding, HubRuntime, MdnsAdvertiser, PendingTextBinding, PermissionState, StorageStats,
};
use hub_proto::{
    DeviceKind, DeviceRole, HarnessApp, HarnessErrorCode, HarnessId, HarnessSource, HarnessState,
    NormMode, PairAddress, QueueMode, Quota, SessionStatus,
};
use qrcode::{Color, QrCode};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;
use tauri::{AppHandle, Emitter, LogicalSize, Manager, Size, State};
use tauri_plugin_autostart::ManagerExt;

#[derive(Clone)]
pub struct AppHubState {
    pub runtime: Arc<HubRuntime>,
    pub started_at: Instant,
    pub mdns: Arc<Mutex<Option<MdnsAdvertiser>>>,
    pub in_modal_dialog: Arc<AtomicBool>,
    pub update_info: Arc<RwLock<Option<UpdateInfoDto>>>,
    pub autostart_enabled: Arc<AtomicBool>,
    /// Last snapshot built for the popover, returned instantly when the panel opens.
    pub snapshot_cache: Arc<Mutex<Option<HubSnapshotDto>>>,
    /// A background snapshot refresh is in flight (coalesces open storms).
    pub snapshot_refreshing: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineRowDto {
    pub id: String,
    pub display_name: String,
    pub installed: bool,
    /// Which of its apps are here: command line, desktop app.
    pub apps: Vec<HarnessApp>,
    /// Whose conversations devices see.
    pub source: HarnessSource,
    pub enabled: bool,
    pub version: Option<String>,
    /// Both set when the command line and a desktop app with its own engine are here.
    pub cli_version: Option<String>,
    pub desktop_version: Option<String>,
    pub untested: bool,
    pub state: HarnessState,
    /// Installed, but its CLI has no sign-in.
    pub signed_out: bool,
    /// The Hub can run this harness's sign-in from here.
    pub supports_sign_in: bool,
    pub signing_in: bool,
    pub executable: Option<String>,
    pub manual_path: String,
    pub running_sessions: usize,
    pub quota: Option<Quota>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveSessionDto {
    pub sid: String,
    pub engine_id: String,
    pub engine_name: String,
    pub title: String,
    pub project_name: String,
    pub status: SessionStatus,
    pub pending_approvals: u32,
    pub pending_questions: u32,
    pub updated_at: i64,
    pub last_device_name: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedDeviceDto {
    pub id: String,
    pub name: String,
    pub kind: DeviceKind,
    pub role: DeviceRole,
    pub cap: Option<NormMode>,
    pub last_seen_at: i64,
    pub created_at: i64,
    pub online: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TextHelperUiStateDto {
    pub enabled: bool,
    pub permission: PermissionState,
    pub active_leases: usize,
    pub desktop_id: String,
    pub approved_bindings: Vec<ApprovedBinding>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingSasDto {
    pub pair_id: String,
    pub device_name: String,
    pub device_kind: DeviceKind,
    pub sas: Option<String>,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HubSnapshotDto {
    pub version: String,
    pub protocol: u32,
    pub instance_id: String,
    pub host_name: String,
    pub server_name: String,
    pub ca_fingerprint: String,
    pub port: u16,
    pub configured_port: u16,
    pub listening: bool,
    pub server_error: Option<String>,
    pub paused: bool,
    pub uptime_secs: u64,
    pub dev_echo_enabled: bool,
    pub addresses: Vec<PairAddress>,
    pub active_connections: usize,
    pub rejected_connections: u64,
    pub global_cap: NormMode,
    pub discovery_pairing: bool,
    pub skydive_enabled: Option<bool>,
    /// Whether macOS lets the Hub control Skydive.
    pub skydive_allowed: Option<bool>,
    pub queue_mode: QueueMode,
    pub worktree_dir: String,
    pub log_level: String,
    pub language: String,
    pub autostart_enabled: bool,
    pub roots: Vec<String>,
    pub suggested_roots: Vec<String>,
    pub engines: Vec<EngineRowDto>,
    /// Sessions that are running or waiting on the user, over the whole table.
    pub active_sessions_count: usize,
    /// Newest sessions regardless of state (the "All" filter).
    pub recent_sessions: Vec<ActiveSessionDto>,
    /// Running / awaiting sessions, filtered before paging (the "Running" filter).
    /// Same predicate as `active_sessions_count`; capped at `OVERVIEW_ACTIVE_LIMIT`.
    pub active_sessions: Vec<ActiveSessionDto>,
    pub devices: Vec<PairedDeviceDto>,
    pub texthelper: TextHelperUiStateDto,
    pub pending_sas: Option<PendingSasDto>,
    pub pending_text_bindings: Vec<PendingTextBinding>,
    pub update_info: Option<UpdateInfoDto>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QrPairDto {
    pub pair_link: String,
    pub svg_qr: String,
    pub expires_at_ms: i64,
    pub sas_hint: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportDiagDto {
    pub path: String,
    pub log_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearCacheDto {
    pub removed_blobs: usize,
    pub removed_checkpoints: usize,
    pub storage: StorageStats,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FirewallStatusDto {
    pub listening: bool,
    pub port: u16,
    pub firewall_state: String,
    pub detail: String,
}

pub fn engine_display_name(id: HarnessId) -> &'static str {
    match id {
        HarnessId::Codex => "Codex",
        HarnessId::Claude => "Claude Code",
        HarnessId::Pi => "pi",
        HarnessId::Agy => "Antigravity",
        HarnessId::Dsh => "DSH",
        HarnessId::Workbuddy => "WorkBuddy",
        HarnessId::Echo => "Echo (Dev)",
    }
}

pub fn engine_id_str(id: HarnessId) -> &'static str {
    match id {
        HarnessId::Codex => "codex",
        HarnessId::Claude => "claude",
        HarnessId::Pi => "pi",
        HarnessId::Agy => "agy",
        HarnessId::Dsh => "dsh",
        HarnessId::Workbuddy => "workbuddy",
        HarnessId::Echo => "echo",
    }
}

fn parse_engine_id(raw: &str) -> Result<HarnessId, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "codex" => Ok(HarnessId::Codex),
        "claude" => Ok(HarnessId::Claude),
        "pi" => Ok(HarnessId::Pi),
        "agy" => Ok(HarnessId::Agy),
        "dsh" => Ok(HarnessId::Dsh),
        "workbuddy" => Ok(HarnessId::Workbuddy),
        #[cfg(feature = "dev-echo")]
        "echo" => Ok(HarnessId::Echo),
        other => Err(format!("unknown coding AI id: {other}")),
    }
}

fn parse_cap(raw: &str) -> Result<NormMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "read_only" | "readonly" => Ok(NormMode::ReadOnly),
        "ask" => Ok(NormMode::Ask),
        "auto_edit" | "autoedit" | "workspace" => Ok(NormMode::AutoEdit),
        "full" | "bypass" => Ok(NormMode::Full),
        other => Err(format!("invalid permission cap: {other}")),
    }
}

fn parse_role(raw: &str) -> Result<DeviceRole, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "operator" => Ok(DeviceRole::Operator),
        "viewer" => Ok(DeviceRole::Viewer),
        other => Err(format!("invalid device role: {other}")),
    }
}

fn parse_queue_mode(raw: &str) -> Result<QueueMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "hub" => Ok(QueueMode::Hub),
        "native" => Ok(QueueMode::Native),
        other => Err(format!("invalid queue mode: {other}")),
    }
}

/// Computes the monochrome tray icon visual state from current runtime state.
pub fn compute_tray_state(rt: &HubRuntime) -> TrayVisualState {
    let (listening, server_err) = rt.server_status();
    if !listening && server_err.is_some() {
        return TrayVisualState::Error;
    }
    if rt.get_config().paused {
        return TrayVisualState::Paused;
    }
    if rt.pending_pair_view().is_some() || !rt.list_pending_text_bindings().is_empty() {
        return TrayVisualState::Attention;
    }
    if let Ok(sessions) = rt.list_sessions_summary() {
        if sessions.iter().any(|s| {
            matches!(
                s.status,
                SessionStatus::AwaitingApproval | SessionStatus::AwaitingInput
            )
        }) {
            return TrayVisualState::Attention;
        }
        if sessions.iter().any(|s| s.status == SessionStatus::Running) {
            return TrayVisualState::Running;
        }
    }
    TrayVisualState::Idle
}

/// Suggests common existing developer project directories for onboarding Step 3 (P1-20).
fn discover_suggested_roots(existing_roots: &[String], hub_root: &std::path::Path) -> Vec<String> {
    let Some(home) = dirs::home_dir() else {
        return Vec::new();
    };
    let canon_hub = std::fs::canonicalize(hub_root).unwrap_or_else(|_| hub_root.to_path_buf());
    let existing_canon: Vec<PathBuf> = existing_roots
        .iter()
        .filter_map(|r| std::fs::canonicalize(r).ok())
        .collect();

    let candidates = [
        "Developer",
        "Projects",
        "Code",
        "code",
        "workspace",
        "Workspace",
        "src",
        "repos",
        "GitHub",
    ];
    let mut out = Vec::new();
    for name in candidates {
        let p = home.join(name);
        if !p.is_dir() {
            continue;
        }
        let Ok(canon) = std::fs::canonicalize(&p) else {
            continue;
        };
        if canon == canon_hub
            || canon.starts_with(&canon_hub)
            || canon_hub.starts_with(&canon)
            || existing_canon.iter().any(|e| e == &canon)
        {
            continue;
        }
        out.push(canon.to_string_lossy().into_owned());
        if out.len() >= 4 {
            break;
        }
    }
    out
}

/// Builds a crisp, scannable monochrome SVG QR code directly in Rust.
pub fn render_qr_svg(content: &str) -> Result<String, String> {
    let code = QrCode::new(content.as_bytes()).map_err(|e| format!("QR encode failed: {e}"))?;
    let width = code.width();
    let quiet = 4usize;
    let total = width + quiet * 2;

    let mut path_data = String::new();
    for y in 0..width {
        for x in 0..width {
            if code[(x, y)] == Color::Dark {
                path_data.push_str(&format!("M{},{}h1v1h-1z", x + quiet, y + quiet));
            }
        }
    }

    Ok(format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {total} {total}" shape-rendering="crispEdges"><rect width="100%" height="100%" fill="#ffffff"/><path d="{path_data}" fill="#111111"/></svg>"##
    ))
}

/// Rows shown under the overview's "All" filter.
pub(crate) const OVERVIEW_RECENT_LIMIT: usize = 10;
/// Rows shown under the overview's "Running" filter.
pub(crate) const OVERVIEW_ACTIVE_LIMIT: usize = 50;

/// Running or waiting on the user: what the overview counts and lists as "running".
pub(crate) fn overview_session_is_active(status: SessionStatus) -> bool {
    matches!(
        status,
        SessionStatus::Running | SessionStatus::AwaitingApproval | SessionStatus::AwaitingInput
    )
}

pub(crate) struct OverviewSessions<T> {
    pub active_count: usize,
    pub recent: Vec<T>,
    pub active: Vec<T>,
}

/// Splits the (newest-first) session table into the overview's two lists. The active list
/// is filtered over the whole table and only then truncated, and `active_count` uses the
/// same predicate, so the number on the filter pill always matches the rows behind it
/// (up to the cap).
pub(crate) fn split_overview_sessions<T: Clone>(
    sessions: Vec<T>,
    status: impl Fn(&T) -> SessionStatus,
    recent_limit: usize,
    active_limit: usize,
) -> OverviewSessions<T> {
    let mut active_count = 0usize;
    let mut active = Vec::new();
    for s in &sessions {
        if overview_session_is_active(status(s)) {
            active_count += 1;
            if active.len() < active_limit {
                active.push(s.clone());
            }
        }
    }
    let recent = sessions.into_iter().take(recent_limit).collect();
    OverviewSessions {
        active_count,
        recent,
        active,
    }
}

pub async fn build_snapshot(state: &AppHubState) -> Result<HubSnapshotDto, String> {
    let rt = &state.runtime;
    let cfg = rt.get_config();
    let (listening, server_error) = rt.server_status();
    let reports = rt.doctor_reports();
    let quotas = rt.list_quotas().unwrap_or_default();
    let sessions = rt.list_sessions_summary().unwrap_or_default();
    let session_devices = rt.active_session_devices().await;
    let online_ids = rt.online_device_ids();
    let devices_raw = rt.list_devices().map_err(|e| e.to_string())?;
    let roots = rt.list_roots().map_err(|e| e.to_string())?;
    let suggested_roots = discover_suggested_roots(&roots, rt.paths.root());
    let th_status = rt.texthelper_status();
    let approved_bindings = rt.list_text_bindings(None).unwrap_or_default();
    let pending_text_bindings = rt.list_pending_text_bindings();
    let pending_sas = rt
        .pending_pair_view()
        .map(|p: PendingPairView| PendingSasDto {
            pair_id: p.pair_id,
            device_name: p.device_name,
            device_kind: p.device_kind,
            sas: p.sas,
            expires_at_ms: (p.expires_at * 1000) as i64,
        });

    let infos = rt.harness_infos();
    let engines: Vec<EngineRowDto> = reports
        .into_iter()
        .map(|rep| {
            let running_sessions = sessions
                .iter()
                .filter(|s| s.harness == rep.id && s.status == SessionStatus::Running)
                .count();
            let quota = quotas.iter().find(|q| q.harness == rep.id).cloned();
            let manual_path = cfg.manual_harness_path(rep.id).unwrap_or("").to_string();
            let versions = rt.engine_versions(rep.id);
            EngineRowDto {
                cli_version: versions.cli,
                desktop_version: versions.desktop,
                id: engine_id_str(rep.id).to_string(),
                display_name: engine_display_name(rep.id).to_string(),
                installed: rep.installed,
                apps: infos
                    .iter()
                    .find(|h| h.id == rep.id)
                    .map(|h| h.apps.clone())
                    .unwrap_or_default(),
                source: cfg.harness_source(rep.id),
                enabled: rep.enabled,
                version: rep.version,
                untested: rep.untested,
                state: rep.state,
                signed_out: infos.iter().any(|h| {
                    h.id == rep.id
                        && h.error
                            .as_ref()
                            .is_some_and(|e| e.code == HarnessErrorCode::HarnessNotLoggedIn)
                }),
                supports_sign_in: rt.harness_supports_sign_in(rep.id),
                signing_in: rt.harness_sign_in_running(rep.id),
                executable: rep.executable,
                manual_path,
                running_sessions,
                quota,
            }
        })
        .collect();

    // The "running / needs you" count and the list it opens share one predicate and are
    // filtered over the whole table before paging, so an older running session that falls
    // outside the newest ten still shows up when the user taps the number.
    let overview = split_overview_sessions(
        sessions,
        |s| s.status,
        OVERVIEW_RECENT_LIMIT,
        OVERVIEW_ACTIVE_LIMIT,
    );
    let active_sessions_count = overview.active_count;
    let to_dto = |s: hub_proto::SessionSummary| {
        let last_device_name = session_devices.get(&s.sid).cloned();
        ActiveSessionDto {
            sid: s.sid,
            engine_id: engine_id_str(s.harness).to_string(),
            engine_name: engine_display_name(s.harness).to_string(),
            title: s.title,
            project_name: s.project.name,
            status: s.status,
            pending_approvals: s.pending.approvals,
            pending_questions: s.pending.questions,
            updated_at: s.updated_at,
            last_device_name,
        }
    };
    let recent_sessions: Vec<ActiveSessionDto> = overview.recent.into_iter().map(to_dto).collect();
    let active_sessions: Vec<ActiveSessionDto> = overview.active.into_iter().map(to_dto).collect();

    let devices: Vec<PairedDeviceDto> = devices_raw
        .into_iter()
        .filter(|d| !d.revoked)
        .map(|d| {
            let online = online_ids.iter().any(|id| id == &d.id);
            PairedDeviceDto {
                id: d.id,
                name: d.name,
                kind: d.kind,
                role: d.role,
                cap: d.cap,
                last_seen_at: d.last_seen_at,
                created_at: d.created_at,
                online,
            }
        })
        .collect();

    let update_info = state.update_info.read().unwrap().clone();
    let autostart_enabled = state.autostart_enabled.load(Ordering::Relaxed);

    Ok(HubSnapshotDto {
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: hub_proto::PROTOCOL_VERSION,
        instance_id: rt.pki.instance_id().to_string(),
        host_name: rt.host_name(),
        server_name: rt.pki.server_name().to_string(),
        ca_fingerprint: rt.pki.ca_fingerprint_b64url().to_string(),
        port: rt.current_port(),
        configured_port: cfg.port,
        listening,
        server_error,
        paused: cfg.paused,
        uptime_secs: state.started_at.elapsed().as_secs(),
        dev_echo_enabled: cfg!(feature = "dev-echo"),
        addresses: rt.advertised_addresses(),
        active_connections: rt.active_connection_count(),
        rejected_connections: rt.rejected_connections.load(Ordering::Relaxed),
        global_cap: cfg.cap,
        discovery_pairing: cfg.discovery_pairing,
        skydive_enabled: cfg!(target_os = "macos").then_some(cfg.skydive_enabled),
        skydive_allowed: cfg!(target_os = "macos").then(|| rt.accessibility_allowed(true)),
        queue_mode: cfg.queue_mode,
        worktree_dir: cfg.worktree_dir,
        log_level: cfg.log_level,
        language: cfg.language,
        autostart_enabled,
        roots,
        suggested_roots,
        engines,
        active_sessions_count,
        recent_sessions,
        active_sessions,
        devices,
        texthelper: TextHelperUiStateDto {
            enabled: cfg.modules.text_helper,
            permission: th_status.permission,
            active_leases: th_status.active_leases,
            desktop_id: th_status.desktop_id,
            approved_bindings,
        },
        pending_sas,
        pending_text_bindings,
        update_info,
    })
}

fn emit_state_changed(app: &AppHandle) {
    let _ = app.emit("hub-state-changed", ());
}

/// Builds a fresh snapshot and stores it as the cached copy.
pub async fn build_and_cache_snapshot(state: &AppHubState) -> Result<HubSnapshotDto, String> {
    let snap = build_snapshot(state).await?;
    *state.snapshot_cache.lock().unwrap() = Some(snap.clone());
    Ok(snap)
}

/// `preferCached: true` (panel open / first paint) returns the last built snapshot immediately
/// and refreshes it in the background, delivering the fresh copy through the `hub-snapshot`
/// event. Without it (after user actions) the snapshot is always built fresh.
#[tauri::command]
pub async fn hub_snapshot(
    app: AppHandle,
    state: State<'_, AppHubState>,
    prefer_cached: Option<bool>,
) -> Result<HubSnapshotDto, String> {
    // Re-read the login item every time the panel asks: the user may have removed it in System
    // Settings → General → Login Items (or Task Manager → Startup apps) behind our back.
    if let Ok(enabled) = app.autolaunch().is_enabled() {
        state.autostart_enabled.store(enabled, Ordering::Relaxed);
    }
    if prefer_cached.unwrap_or(false) {
        let cached = state.snapshot_cache.lock().unwrap().clone();
        if let Some(mut snap) = cached {
            snap.autostart_enabled = state.autostart_enabled.load(Ordering::Relaxed);
            if !state.snapshot_refreshing.swap(true, Ordering::SeqCst) {
                let st: AppHubState = (*state).clone();
                let app_bg = app.clone();
                tauri::async_runtime::spawn(async move {
                    let fresh = build_and_cache_snapshot(&st).await;
                    st.snapshot_refreshing.store(false, Ordering::SeqCst);
                    if let Ok(fresh) = fresh {
                        let _ = app_bg.emit("hub-snapshot", fresh);
                    }
                });
            }
            return Ok(snap);
        }
    }
    build_and_cache_snapshot(&state).await
}

/// The popover page registered its listeners and rendered its first snapshot: reveal it now.
#[tauri::command]
pub fn popover_ui_ready(app: AppHandle) {
    crate::popover_ui_became_ready(&app);
}

/// On-demand asynchronous storage stats command (avoids recursive disk scans during regular snapshots; P1-21).
#[tauri::command]
pub async fn hub_storage_stats(state: State<'_, AppHubState>) -> Result<StorageStats, String> {
    let rt = Arc::clone(&state.runtime);
    tokio::task::spawn_blocking(move || rt.storage_stats().map_err(|e| e.to_string()))
        .await
        .map_err(|e| format!("storage stats task failed: {e}"))?
}

#[tauri::command]
pub async fn clear_hub_cache(
    app: AppHandle,
    state: State<'_, AppHubState>,
) -> Result<ClearCacheDto, String> {
    let rt = Arc::clone(&state.runtime);
    let removed_blobs = rt.cleanup_unused_blobs().map_err(|e| e.to_string())?;
    let removed_checkpoints = rt
        .cleanup_old_checkpoints()
        .await
        .map_err(|e| e.to_string())?;
    let rt_stats = Arc::clone(&state.runtime);
    let storage =
        tokio::task::spawn_blocking(move || rt_stats.storage_stats().map_err(|e| e.to_string()))
            .await
            .map_err(|e| format!("storage stats task failed: {e}"))??;
    emit_state_changed(&app);
    Ok(ClearCacheDto {
        removed_blobs,
        removed_checkpoints,
        storage,
    })
}

#[tauri::command]
pub fn start_qr_pair(state: State<'_, AppHubState>) -> Result<QrPairDto, String> {
    let inv = state
        .runtime
        .create_pair_invite()
        .map_err(|e| e.to_string())?;
    let svg_qr = render_qr_svg(&inv.uri)?;
    Ok(QrPairDto {
        pair_link: inv.uri,
        svg_qr,
        expires_at_ms: (inv.expires_at * 1000) as i64,
        sas_hint: state.runtime.pki.ca_fingerprint_b64url()[..8].to_string(),
    })
}

#[tauri::command]
pub fn approve_sas_pair(
    app: AppHandle,
    state: State<'_, AppHubState>,
    pair_id: String,
) -> Result<(), String> {
    state
        .runtime
        .approve_pending_pair(&pair_id)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn deny_sas_pair(
    app: AppHandle,
    state: State<'_, AppHubState>,
    pair_id: String,
) -> Result<(), String> {
    state
        .runtime
        .deny_pending_pair(&pair_id)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn approve_text_binding(
    app: AppHandle,
    state: State<'_, AppHubState>,
    binding_id: String,
    candidate_index: Option<usize>,
) -> Result<ApprovedBinding, String> {
    let res = state
        .runtime
        .approve_text_binding(&binding_id, candidate_index)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(res)
}

#[tauri::command]
pub fn deny_text_binding(
    app: AppHandle,
    state: State<'_, AppHubState>,
    binding_id: String,
) -> Result<bool, String> {
    let res = state
        .runtime
        .deny_text_binding(&binding_id)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(res)
}

#[tauri::command]
pub fn revoke_text_binding(
    app: AppHandle,
    state: State<'_, AppHubState>,
    binding_id: String,
) -> Result<bool, String> {
    let res = state
        .runtime
        .revoke_text_binding(&binding_id)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(res)
}

#[tauri::command]
pub fn set_global_cap(
    app: AppHandle,
    state: State<'_, AppHubState>,
    cap: String,
) -> Result<(), String> {
    let parsed = parse_cap(&cap)?;
    state
        .runtime
        .set_global_cap(parsed)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_skydive_enabled(
    app: AppHandle,
    state: State<'_, AppHubState>,
    enabled: bool,
) -> Result<(), String> {
    state
        .runtime
        .set_skydive_enabled(enabled)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_discovery_pairing(
    app: AppHandle,
    state: State<'_, AppHubState>,
    enabled: bool,
) -> Result<(), String> {
    state
        .runtime
        .set_discovery_pairing(enabled)
        .map_err(|e| e.to_string())?;
    if let Ok(mut guard) = state.mdns.lock()
        && let Some(ref mut adv) = *guard
    {
        let _ = adv.update_pair_flag(enabled);
    }
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_queue_mode(
    app: AppHandle,
    state: State<'_, AppHubState>,
    mode: String,
) -> Result<(), String> {
    let parsed = parse_queue_mode(&mode)?;
    state
        .runtime
        .set_queue_mode(parsed)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_hub_port(
    app: AppHandle,
    state: State<'_, AppHubState>,
    port: u16,
) -> Result<(), String> {
    state.runtime.set_port(port).map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_worktree_dir(
    app: AppHandle,
    state: State<'_, AppHubState>,
    dir: String,
) -> Result<(), String> {
    let trimmed = dir.trim();
    if trimmed.is_empty() {
        return Err("worktree directory cannot be empty".to_string());
    }
    state
        .runtime
        .set_worktree_dir(trimmed)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_log_level(
    app: AppHandle,
    state: State<'_, AppHubState>,
    level: String,
) -> Result<(), String> {
    state
        .runtime
        .set_log_level(level)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_language(
    app: AppHandle,
    state: State<'_, AppHubState>,
    language: String,
) -> Result<(), String> {
    state
        .runtime
        .set_language(language)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_autostart_enabled(
    app: AppHandle,
    state: State<'_, AppHubState>,
    enabled: bool,
) -> Result<bool, String> {
    let mgr = app.autolaunch();
    if enabled {
        mgr.enable().map_err(|e| e.to_string())?;
        quote_windows_run_entry(&app);
    } else {
        mgr.disable().map_err(|e| e.to_string())?;
    }
    let actual = mgr.is_enabled().unwrap_or(enabled);
    state.autostart_enabled.store(actual, Ordering::Relaxed);
    emit_state_changed(&app);
    Ok(actual)
}

/// `auto-launch` writes the Windows Run value as `C:\path with spaces\app.exe --silent` with no
/// quotes, and the default install folder (`%LOCALAPPDATA%\RD Agent Hub`) has spaces. Rewrite the
/// current-user value with a quoted path so the shell never has to guess where the exe ends.
/// No-op on other platforms.
pub(crate) fn quote_windows_run_entry(app: &AppHandle) {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let Ok(exe) = std::env::current_exe() else {
            return;
        };
        let name = app.package_info().name.clone();
        let value = format!("\"{}\" --silent", exe.display());
        let status = std::process::Command::new("reg")
            .args([
                "add",
                r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run",
                "/v",
                &name,
                "/t",
                "REG_SZ",
                "/d",
                &value,
                "/f",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .status();
        if let Err(e) = status {
            tracing::warn!("could not quote the login Run entry: {e}");
        }
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = app;
    }
}

#[tauri::command]
pub async fn check_for_updates(
    app: AppHandle,
    state: State<'_, AppHubState>,
) -> Result<UpdateInfoDto, String> {
    let active_sessions = state
        .runtime
        .list_sessions_summary()
        .unwrap_or_default()
        .iter()
        .filter(|s| {
            matches!(
                s.status,
                SessionStatus::Running
                    | SessionStatus::AwaitingApproval
                    | SessionStatus::AwaitingInput
            )
        })
        .count();
    let info = crate::updater::check_for_updates(active_sessions).await;
    *state.update_info.write().unwrap() = Some(info.clone());
    emit_state_changed(&app);
    Ok(info)
}

#[tauri::command]
pub async fn check_firewall_status(
    state: State<'_, AppHubState>,
) -> Result<FirewallStatusDto, String> {
    let (listening, err) = state.runtime.server_status();
    let port = state.runtime.current_port();
    if !listening {
        return Ok(FirewallStatusDto {
            listening: false,
            port,
            firewall_state: "error".to_string(),
            detail: err.unwrap_or_else(|| "Hub server is not listening".to_string()),
        });
    }

    let (firewall_state, detail) = tokio::task::spawn_blocking(move || probe_os_firewall(port))
        .await
        .unwrap_or_else(|_| ("unknown".to_string(), format!("Listening on port {port}")));
    Ok(FirewallStatusDto {
        listening,
        port,
        firewall_state,
        detail,
    })
}

fn probe_os_firewall(port: u16) -> (String, String) {
    #[cfg(target_os = "macos")]
    {
        let out = std::process::Command::new("/usr/libexec/ApplicationFirewall/socketfilterfw")
            .arg("--getglobalstate")
            .output();
        if let Ok(o) = out {
            let txt = String::from_utf8_lossy(&o.stdout);
            if txt.to_ascii_lowercase().contains("enabled") {
                return (
                    "enabled".to_string(),
                    format!("macOS Firewall enabled · ensure RD Agent Hub is allowed on :{port}"),
                );
            }
            if txt.to_ascii_lowercase().contains("disabled") {
                return (
                    "open".to_string(),
                    format!("macOS Firewall disabled · LAN connections accepted on :{port}"),
                );
            }
        }
        ("unknown".to_string(), format!("Listening on :{port}"))
    }
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let out = std::process::Command::new("netsh")
            .args(["advfirewall", "show", "allprofiles", "state"])
            .creation_flags(CREATE_NO_WINDOW)
            .output();
        if let Ok(o) = out {
            let txt = String::from_utf8_lossy(&o.stdout);
            // `State  ON` per profile; compare whole tokens so words such as "CONFIGURATION" do
            // not count. Localised Windows prints translated states and falls through to unknown.
            if txt.split_whitespace().any(|w| w.eq_ignore_ascii_case("ON")) {
                return (
                    "enabled".to_string(),
                    format!(
                        "Windows Firewall active · ensure TCP :{port} is allowed on Private network"
                    ),
                );
            }
        }
        ("unknown".to_string(), format!("Listening on :{port}"))
    }
    #[cfg(target_os = "linux")]
    {
        let out = std::process::Command::new("ufw").arg("status").output();
        if let Ok(o) = out {
            let txt = String::from_utf8_lossy(&o.stdout);
            if txt.contains("Status: active") {
                if txt.contains(&port.to_string()) {
                    return (
                        "open".to_string(),
                        format!("UFW active and port {port} is allowed"),
                    );
                }
                return (
                    "enabled".to_string(),
                    format!("UFW active · allow port {port}/tcp for LAN access"),
                );
            }
        }
        ("unknown".to_string(), format!("Listening on :{port}"))
    }
}

/// Opens a sign-in page in the default browser. The URL carries a one-time state, so it is not logged.
fn open_in_browser(url: String) {
    if !url.starts_with("https://") {
        return;
    }
    #[cfg(target_os = "macos")]
    let mut cmd = std::process::Command::new("/usr/bin/open");
    #[cfg(windows)]
    let mut cmd = {
        let mut c = std::process::Command::new("rundll32");
        c.arg("url.dll,FileProtocolHandler");
        c
    };
    #[cfg(not(any(target_os = "macos", windows)))]
    let mut cmd = std::process::Command::new("xdg-open");
    match cmd.arg(url).spawn() {
        // Reap it without blocking the sign-in.
        Ok(mut child) => {
            std::thread::spawn(move || child.wait());
        }
        Err(e) => tracing::warn!("cannot open the browser: {e}"),
    }
}

/// Signs a harness in on this computer; returns when the sign-in finished, failed or was cancelled.
/// With `cancel` it stops the one in progress instead. Only this window can call it: the network
/// protocol has no counterpart.
#[tauri::command]
pub async fn harness_sign_in(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
    cancel: Option<bool>,
) -> Result<(), String> {
    let hid = parse_engine_id(&id)?;
    if cancel == Some(true) {
        state.runtime.cancel_harness_sign_in(hid);
        return Ok(());
    }
    let rt = Arc::clone(&state.runtime);
    let res = rt
        .harness_sign_in(hid, Box::new(open_in_browser))
        .await
        .map_err(|e| e.to_string());
    emit_state_changed(&app);
    res
}

#[tauri::command]
pub fn set_harness_enabled(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
    enabled: bool,
) -> Result<(), String> {
    let hid = parse_engine_id(&id)?;
    state
        .runtime
        .set_harness_enabled(hid, enabled)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

/// Whose conversations of an engine devices see: its command line, its desktop app, or both.
#[tauri::command]
pub async fn set_harness_source(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
    source: HarnessSource,
) -> Result<(), String> {
    let hid = parse_engine_id(&id)?;
    state
        .runtime
        .set_harness_source(hid, source)
        .await
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub async fn set_harness_path(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
    path: String,
) -> Result<(), String> {
    let hid = parse_engine_id(&id)?;
    state
        .runtime
        .set_harness_path(hid, path)
        .await
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub async fn refresh_engines(app: AppHandle, state: State<'_, AppHubState>) -> Result<(), String> {
    state.runtime.detect_engines().await;
    emit_state_changed(&app);
    // Quotas and usage take seconds more and update the panel when they are there.
    let runtime = Arc::clone(&state.runtime);
    tauri::async_runtime::spawn(async move { runtime.refresh_quotas_and_usage().await });
    Ok(())
}

#[tauri::command]
pub async fn refresh_usage_stats(
    app: AppHandle,
    state: State<'_, AppHubState>,
) -> Result<(), String> {
    state.runtime.refresh_local_usage_stats(true).await;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn add_project_root(
    app: AppHandle,
    state: State<'_, AppHubState>,
    path: String,
) -> Result<String, String> {
    let p = hub_core::paths::expand_tilde(path.trim());
    let canon = state.runtime.add_root(&p).map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(canon.to_string_lossy().into_owned())
}

#[tauri::command]
pub async fn remove_project_root(
    app: AppHandle,
    state: State<'_, AppHubState>,
    path: String,
) -> Result<bool, String> {
    let p = PathBuf::from(path.trim());
    let removed = state
        .runtime
        .remove_root(&p)
        .await
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(removed)
}

/// Cross-platform native folder picker guarded by `in_modal_dialog` so focus-loss never hides the popover (P1-24).
#[tauri::command]
pub async fn pick_folder_dialog(state: State<'_, AppHubState>) -> Result<Option<String>, String> {
    struct ModalGuard(Arc<AtomicBool>);
    impl Drop for ModalGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    state.in_modal_dialog.store(true, Ordering::SeqCst);
    let _guard = ModalGuard(Arc::clone(&state.in_modal_dialog));

    let picked = tokio::task::spawn_blocking(|| {
        rfd::FileDialog::new()
            .set_title("Select a project folder for RD Agent Hub")
            .pick_folder()
    })
    .await
    .map_err(|e| format!("folder dialog failed: {e}"))?;

    Ok(picked.map(|p| p.to_string_lossy().into_owned()))
}

#[tauri::command]
pub fn update_device(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
    name: Option<String>,
    role: String,
    cap: Option<String>,
) -> Result<(), String> {
    if let Some(n) = name
        && !n.trim().is_empty()
    {
        state
            .runtime
            .rename_device(&id, &n)
            .map_err(|e| e.to_string())?;
    }
    let parsed_role = parse_role(&role)?;
    let parsed_cap = match cap {
        Some(ref s) if !s.trim().is_empty() && s != "global" => Some(parse_cap(s)?),
        _ => None,
    };
    state
        .runtime
        .update_device_role_and_cap(&id, parsed_role, parsed_cap)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn revoke_device(
    app: AppHandle,
    state: State<'_, AppHubState>,
    id: String,
) -> Result<bool, String> {
    let removed = state
        .runtime
        .revoke_device(&id)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(removed)
}

#[tauri::command]
pub fn set_texthelper_enabled(
    app: AppHandle,
    state: State<'_, AppHubState>,
    enabled: bool,
) -> Result<(), String> {
    state
        .runtime
        .set_text_helper_enabled(enabled)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

/// Asks for Accessibility: with Skydive only, or with every app. When that takes System Settings, a strip beside it
/// shows the steps.
#[tauri::command]
pub async fn request_accessibility(
    app: AppHandle,
    state: State<'_, AppHubState>,
    skydive: bool,
) -> Result<(), String> {
    let runtime = Arc::clone(&state.runtime);
    let rt = Arc::clone(&runtime);
    let asked = tokio::task::spawn_blocking(move || rt.request_accessibility(skydive))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    #[cfg(target_os = "macos")]
    if asked == hub_core::AccessRequest::Settings {
        crate::access_panel::show(&app, &runtime, skydive, true);
    }
    #[cfg(not(target_os = "macos"))]
    let _ = asked;
    emit_state_changed(&app);
    Ok(())
}

#[tauri::command]
pub fn set_paused(
    app: AppHandle,
    state: State<'_, AppHubState>,
    paused: bool,
) -> Result<(), String> {
    state
        .runtime
        .set_paused(paused)
        .map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(())
}

/// Exports redacted diagnostics `.zip` outside `logs/` (Downloads/Desktop/temp dir; P1-10).
#[tauri::command]
pub fn export_diagnostics(state: State<'_, AppHubState>) -> Result<ExportDiagDto, String> {
    let ts = hub_core::storage::now_secs();
    let out_dir = dirs::download_dir()
        .or_else(dirs::desktop_dir)
        .unwrap_or_else(std::env::temp_dir);
    let out_path = out_dir.join(format!("rd-agent-hub-diagnostics-{ts}.zip"));
    let bundle = state
        .runtime
        .export_diagnostics_zip(&out_path)
        .map_err(|e| e.to_string())?;
    Ok(ExportDiagDto {
        path: out_path.to_string_lossy().into_owned(),
        log_count: bundle.logs.len(),
    })
}

#[tauri::command]
pub fn hide_popover(app: AppHandle) {
    if let Some(win) = app.get_webview_window("popover") {
        crate::begin_hide_popover(&win);
    }
}

#[tauri::command]
pub fn resize_popover(app: AppHandle, height: f64) {
    if let Some(win) = app.get_webview_window("popover") {
        let clamped = height.clamp(380.0, 640.0);
        let _ = win.set_size(Size::Logical(LogicalSize::new(
            crate::POPOVER_WIDTH_LOGICAL,
            clamped,
        )));
    }
}

/// Native material drawn behind the popover WebView ("glass", "vibrancy", "acrylic", "mica" or
/// "none"), so the UI can switch to translucent layers only when something real is behind them.
#[tauri::command]
pub fn popover_material() -> &'static str {
    crate::popover_material_name()
}

#[tauri::command]
pub fn quit_app(app: AppHandle) {
    app.exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qr_svg_and_cap_aliases_work() {
        let svg = render_qr_svg("rdhub://pair?d=eyJ2IjoyfQ").unwrap();
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("<path d=\"M"));
        assert!(svg.ends_with("</svg>"));

        assert_eq!(parse_cap("read_only").unwrap(), NormMode::ReadOnly);
        assert_eq!(parse_cap("ask").unwrap(), NormMode::Ask);
        assert_eq!(parse_cap("workspace").unwrap(), NormMode::AutoEdit);
        assert_eq!(parse_cap("auto_edit").unwrap(), NormMode::AutoEdit);
        assert_eq!(parse_cap("full").unwrap(), NormMode::Full);
        assert_eq!(parse_cap("bypass").unwrap(), NormMode::Full);
    }

    #[test]
    fn overview_running_filter_reaches_older_active_sessions() {
        // Ten newer finished sessions, then one older running session (newest first).
        let mut table: Vec<(String, SessionStatus)> = (0..10)
            .map(|i| (format!("done-{i}"), SessionStatus::Idle))
            .collect();
        table.push(("old-running".to_string(), SessionStatus::Running));
        table.push(("old-error".to_string(), SessionStatus::Error));
        table.push(("old-approval".to_string(), SessionStatus::AwaitingApproval));

        let out =
            split_overview_sessions(table, |s| s.1, OVERVIEW_RECENT_LIMIT, OVERVIEW_ACTIVE_LIMIT);
        assert_eq!(out.recent.len(), 10);
        assert!(out.recent.iter().all(|s| s.0.starts_with("done-")));
        // The pill's number and the rows behind it come from the same predicate.
        assert_eq!(out.active_count, 2);
        let sids: Vec<&str> = out.active.iter().map(|s| s.0.as_str()).collect();
        assert_eq!(sids, vec!["old-running", "old-approval"]);
    }

    #[test]
    fn overview_active_list_is_capped_but_count_is_not() {
        let table: Vec<SessionStatus> = (0..7).map(|_| SessionStatus::AwaitingInput).collect();
        let out = split_overview_sessions(table, |s| *s, 3, 4);
        assert_eq!(out.active_count, 7);
        assert_eq!(out.active.len(), 4);
        assert_eq!(out.recent.len(), 3);
    }

    #[test]
    fn echo_engine_is_feature_gated() {
        let res = parse_engine_id("echo");
        #[cfg(feature = "dev-echo")]
        assert_eq!(res.unwrap(), HarnessId::Echo);
        #[cfg(not(feature = "dev-echo"))]
        assert!(res.is_err());
    }
}
