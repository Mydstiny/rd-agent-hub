use crate::tray_icon::TrayVisualState;
use hub_core::pairing::PendingPairView;
use hub_core::{ApprovedBinding, HubRuntime, PendingTextBinding, PermissionState, StorageStats};
use hub_proto::{
    DeviceKind, DeviceRole, HarnessId, HarnessState, NormMode, PairAddress, QueueMode, Quota,
    QuotaState, SessionStatus,
};
use qrcode::{Color, QrCode};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tauri::{AppHandle, Emitter, State};

pub struct AppHubState {
    pub runtime: Arc<HubRuntime>,
    pub started_at: Instant,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineRowDto {
    pub id: String,
    pub display_name: String,
    pub installed: bool,
    pub enabled: bool,
    pub version: Option<String>,
    pub untested: bool,
    pub state: HarnessState,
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
    pub paused: bool,
    pub uptime_secs: u64,
    pub dev_echo_enabled: bool,
    pub addresses: Vec<PairAddress>,
    pub active_connections: usize,
    pub rejected_connections: u64,
    pub global_cap: NormMode,
    pub discovery_pairing: bool,
    pub queue_mode: QueueMode,
    pub roots: Vec<String>,
    pub engines: Vec<EngineRowDto>,
    pub active_sessions_count: usize,
    pub recent_sessions: Vec<ActiveSessionDto>,
    pub devices: Vec<PairedDeviceDto>,
    pub texthelper: TextHelperUiStateDto,
    pub pending_sas: Option<PendingSasDto>,
    pub pending_text_bindings: Vec<PendingTextBinding>,
    pub storage: StorageStats,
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

pub fn engine_display_name(id: HarnessId) -> &'static str {
    match id {
        HarnessId::Codex => "Codex",
        HarnessId::Claude => "Claude Code",
        HarnessId::Pi => "pi",
        HarnessId::Agy => "Antigravity",
        HarnessId::Dsh => "DSH",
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

pub fn build_snapshot(rt: &HubRuntime, started_at: Instant) -> Result<HubSnapshotDto, String> {
    let cfg = rt.get_config();
    let reports = rt.doctor_reports();
    let quotas = rt.list_quotas().unwrap_or_default();
    let sessions = rt.list_sessions_summary().unwrap_or_default();
    let online_ids = rt.online_device_ids();
    let devices_raw = rt.list_devices().map_err(|e| e.to_string())?;
    let roots = rt.list_roots().map_err(|e| e.to_string())?;
    let storage = rt.storage_stats().map_err(|e| e.to_string())?;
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

    let engines: Vec<EngineRowDto> = reports
        .into_iter()
        .map(|rep| {
            let running_sessions = sessions
                .iter()
                .filter(|s| s.harness == rep.id && s.status == SessionStatus::Running)
                .count();
            let quota = quotas
                .iter()
                .find(|q| q.harness == rep.id && q.state == QuotaState::Ok)
                .cloned();
            let manual_path = cfg.manual_harness_path(rep.id).unwrap_or("").to_string();
            EngineRowDto {
                id: engine_id_str(rep.id).to_string(),
                display_name: engine_display_name(rep.id).to_string(),
                installed: rep.installed,
                enabled: rep.enabled,
                version: rep.version,
                untested: rep.untested,
                state: rep.state,
                executable: rep.executable,
                manual_path,
                running_sessions,
                quota,
            }
        })
        .collect();

    let active_sessions_count = sessions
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

    let recent_sessions: Vec<ActiveSessionDto> = sessions
        .into_iter()
        .take(5)
        .map(|s| ActiveSessionDto {
            sid: s.sid,
            engine_id: engine_id_str(s.harness).to_string(),
            engine_name: engine_display_name(s.harness).to_string(),
            title: s.title,
            project_name: s.project.name,
            status: s.status,
            pending_approvals: s.pending.approvals,
            pending_questions: s.pending.questions,
            updated_at: s.updated_at,
        })
        .collect();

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

    Ok(HubSnapshotDto {
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocol: hub_proto::PROTOCOL_VERSION,
        instance_id: rt.pki.instance_id().to_string(),
        host_name: rt.host_name(),
        server_name: rt.pki.server_name().to_string(),
        ca_fingerprint: rt.pki.ca_fingerprint_b64url().to_string(),
        port: rt.current_port(),
        paused: cfg.paused,
        uptime_secs: started_at.elapsed().as_secs(),
        dev_echo_enabled: cfg!(feature = "dev-echo"),
        addresses: rt.advertised_addresses(),
        active_connections: rt.active_connection_count(),
        rejected_connections: rt
            .rejected_connections
            .load(std::sync::atomic::Ordering::Relaxed),
        global_cap: cfg.cap,
        discovery_pairing: cfg.discovery_pairing,
        queue_mode: cfg.queue_mode,
        roots,
        engines,
        active_sessions_count,
        recent_sessions,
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
        storage,
    })
}

fn emit_state_changed(app: &AppHandle) {
    let _ = app.emit("hub-state-changed", ());
}

#[tauri::command]
pub fn hub_snapshot(state: State<'_, AppHubState>) -> Result<HubSnapshotDto, String> {
    build_snapshot(&state.runtime, state.started_at)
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
pub fn set_discovery_pairing(
    app: AppHandle,
    state: State<'_, AppHubState>,
    enabled: bool,
) -> Result<(), String> {
    state
        .runtime
        .set_discovery_pairing(enabled)
        .map_err(|e| e.to_string())?;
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
    state.runtime.refresh_probes().await;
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
pub fn remove_project_root(
    app: AppHandle,
    state: State<'_, AppHubState>,
    path: String,
) -> Result<bool, String> {
    let p = PathBuf::from(path.trim());
    let removed = state.runtime.remove_root(&p).map_err(|e| e.to_string())?;
    emit_state_changed(&app);
    Ok(removed)
}

#[tauri::command]
pub async fn pick_folder_dialog() -> Result<Option<String>, String> {
    #[cfg(target_os = "macos")]
    {
        let out = tokio::process::Command::new("/usr/bin/osascript")
            .args([
                "-e",
                r#"POSIX path of (choose folder with prompt "Select a project folder for RD Agent Hub")"#,
            ])
            .output()
            .await
            .map_err(|e| format!("folder dialog failed: {e}"))?;
        if !out.status.success() {
            return Ok(None);
        }
        let path = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if path.is_empty() {
            Ok(None)
        } else {
            Ok(Some(path.trim_end_matches('/').to_string()))
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        Ok(None)
    }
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

#[tauri::command]
pub fn open_accessibility_settings(state: State<'_, AppHubState>) -> Result<(), String> {
    state
        .runtime
        .open_accessibility_settings()
        .map_err(|e| e.to_string())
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

#[tauri::command]
pub fn export_diagnostics(state: State<'_, AppHubState>) -> Result<ExportDiagDto, String> {
    let ts = hub_core::storage::now_secs();
    let out_dir = state.runtime.paths.logs_dir();
    let out_path = out_dir.join(format!("rd-agent-hub-diagnostics-{ts}.json"));
    let bundle = state
        .runtime
        .export_diagnostics(&out_path)
        .map_err(|e| e.to_string())?;
    Ok(ExportDiagDto {
        path: out_path.to_string_lossy().into_owned(),
        log_count: bundle.logs.len(),
    })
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
}
