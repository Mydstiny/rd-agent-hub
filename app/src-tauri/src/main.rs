#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod tray_icon;

use commands::{AppHubState, compute_tray_state};
use hub_core::{HubPaths, HubRuntime, MdnsAdvertiser, RuntimeTuning, init_logging, start_server};
use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tauri::menu::{MenuBuilder, MenuItemBuilder};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, PhysicalPosition, WebviewWindow, WindowEvent};
use tray_icon::{TrayVisualState, build_tray_image};

const TRAY_ID: &str = "rd-agent-hub-tray";
const POPOVER_LABEL: &str = "popover";
const POPOVER_WIDTH_LOGICAL: f64 = 400.0;

fn resolve_hub_paths() -> HubPaths {
    if let Ok(dir) = env::var("RD_AGENT_HUB_DATA_DIR")
        && !dir.trim().is_empty()
    {
        return HubPaths::from_root(PathBuf::from(dir));
    }
    HubPaths::default_os().unwrap_or_else(|_| HubPaths::from_root(PathBuf::from(".rd-agent-hub")))
}

fn tray_rect_to_physical_anchor(rect: tauri::Rect, scale: f64) -> Option<(f64, f64)> {
    match (rect.position, rect.size) {
        (tauri::Position::Physical(pos), tauri::Size::Physical(sz)) => Some((
            pos.x as f64 + sz.width as f64 / 2.0,
            pos.y as f64 + sz.height as f64,
        )),
        (tauri::Position::Logical(pos), tauri::Size::Logical(sz)) => Some((
            (pos.x + sz.width / 2.0) * scale,
            (pos.y + sz.height) * scale,
        )),
        _ => None,
    }
}

fn position_and_show_popover(win: &WebviewWindow, anchor: Option<(f64, f64)>) {
    let monitor_opt = win
        .current_monitor()
        .ok()
        .flatten()
        .or_else(|| win.primary_monitor().ok().flatten());
    let scale = monitor_opt
        .as_ref()
        .map(|m| m.scale_factor())
        .unwrap_or_else(|| win.scale_factor().unwrap_or(2.0));
    let win_w = (POPOVER_WIDTH_LOGICAL * scale) as i32;
    let margin = (14.0 * scale) as i32;

    let (m_x, m_y, m_w) = if let Some(ref m) = monitor_opt {
        (m.position().x, m.position().y, m.size().width as i32)
    } else {
        (0, 0, (1440.0 * scale) as i32)
    };

    let min_x = m_x + margin;
    let max_x = (m_x + m_w - win_w - margin).max(min_x);
    let default_y = m_y + (34.0 * scale) as i32;

    // Validate that the tray anchor is actually near the top menu bar (ignores unlaid-out
    // NSStatusItem rects or bottom-up Cocoa coords at startup).
    let valid_anchor = anchor.filter(|(ax, ay)| {
        *ax > (m_x as f64 + 8.0 * scale)
            && *ax < (m_x as f64 + m_w as f64)
            && *ay >= (m_y as f64)
            && *ay <= (m_y as f64 + 120.0 * scale)
    });

    let (x, y) = if let Some((ax, ay)) = valid_anchor {
        let clamped_x = (ax as i32 - win_w / 2).clamp(min_x, max_x);
        let clamped_y = (ay as i32 + (6.0 * scale) as i32)
            .clamp(m_y + (30.0 * scale) as i32, m_y + (84.0 * scale) as i32);
        (clamped_x, clamped_y)
    } else {
        (max_x, default_y)
    };

    let _ = win.set_position(PhysicalPosition::new(x, y));
    let _ = win.show();
    let _ = win.set_focus();
}

fn toggle_popover(app: &AppHandle, anchor: Option<(f64, f64)>) {
    if let Some(win) = app.get_webview_window(POPOVER_LABEL) {
        let visible = win.is_visible().unwrap_or(false);
        if visible {
            let _ = win.hide();
        } else {
            position_and_show_popover(&win, anchor);
        }
    }
}

fn show_popover(app: &AppHandle) {
    if let Some(win) = app.get_webview_window(POPOVER_LABEL) {
        position_and_show_popover(&win, None);
    }
}

fn main() {
    let show_window_on_start =
        env::var("RD_AGENT_HUB_SHOW_WINDOW").is_ok_and(|v| v == "1" || v == "true");
    let disable_mdns = env::var("RD_AGENT_HUB_NO_MDNS").is_ok_and(|v| v == "1" || v == "true");
    let port_override = env::var("RD_AGENT_HUB_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok());

    let paths = resolve_hub_paths();
    let _log_guard = init_logging(&paths, "info");

    // Start dedicated Tokio runtime hosting HubRuntime, mTLS server, and mDNS advertiser.
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to create tokio runtime");

    let (hub_runtime, mut server_handle, mut mdns_handle) = tokio_rt.block_on(async move {
        let rt = HubRuntime::start(paths, RuntimeTuning::default())
            .await
            .expect("failed to start HubRuntime");

        let port = port_override.unwrap_or_else(|| rt.get_config().port);
        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
        let server = match start_server(Arc::clone(&rt), bind_addr).await {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::error!("failed to bind RD Agent Hub server on port {port}: {e}");
                None
            }
        };

        let mdns = if disable_mdns {
            None
        } else {
            let actual_port = server.as_ref().map(|s| s.local_addr.port()).unwrap_or(port);
            let discovery = rt.get_config().discovery_pairing;
            match MdnsAdvertiser::start(
                rt.pki.instance_id(),
                &rt.host_name(),
                actual_port,
                discovery,
            ) {
                Ok(adv) => Some(adv),
                Err(e) => {
                    tracing::warn!("mDNS advertiser unavailable: {e}");
                    None
                }
            }
        };

        (rt, server, mdns)
    });

    let app_state = AppHubState {
        runtime: Arc::clone(&hub_runtime),
        started_at: Instant::now(),
    };
    let monitor_rt = Arc::clone(&hub_runtime);
    let monitor_tokio = Arc::new(tokio_rt);
    let monitor_tokio_bg = Arc::clone(&monitor_tokio);

    let app = tauri::Builder::default()
        .manage(app_state)
        .invoke_handler(tauri::generate_handler![
            commands::hub_snapshot,
            commands::start_qr_pair,
            commands::approve_sas_pair,
            commands::deny_sas_pair,
            commands::approve_text_binding,
            commands::deny_text_binding,
            commands::revoke_text_binding,
            commands::set_global_cap,
            commands::set_discovery_pairing,
            commands::set_queue_mode,
            commands::set_harness_enabled,
            commands::set_harness_path,
            commands::refresh_engines,
            commands::add_project_root,
            commands::remove_project_root,
            commands::pick_folder_dialog,
            commands::update_device,
            commands::revoke_device,
            commands::set_texthelper_enabled,
            commands::open_accessibility_settings,
            commands::set_paused,
            commands::export_diagnostics,
            commands::quit_app,
        ])
        .setup(move |app| {
            #[cfg(target_os = "macos")]
            {
                app.set_activation_policy(tauri::ActivationPolicy::Accessory);
            }

            let open_item = MenuItemBuilder::with_id("open", "Open Panel").build(app)?;
            let pair_item = MenuItemBuilder::with_id("pair", "Pair New Device").build(app)?;
            let pause_item = MenuItemBuilder::with_id("pause", "Pause / Resume Hub").build(app)?;
            let quit_item = MenuItemBuilder::with_id("quit", "Quit RD Agent Hub").build(app)?;
            let menu = MenuBuilder::new(app)
                .items(&[&open_item, &pair_item, &pause_item, &quit_item])
                .build()?;

            let initial_state = compute_tray_state(&monitor_rt);
            let mut tray_builder = TrayIconBuilder::with_id(TRAY_ID)
                .icon(build_tray_image(initial_state))
                .tooltip("RD Agent Hub")
                .menu(&menu)
                .show_menu_on_left_click(false)
                .on_menu_event({
                    let rt_menu = Arc::clone(&monitor_rt);
                    move |app, event| match event.id().as_ref() {
                        "open" => show_popover(app),
                        "pair" => {
                            show_popover(app);
                            let _ = app.emit("hub-navigate-tab", "pair");
                        }
                        "pause" => {
                            let paused = rt_menu.get_config().paused;
                            let _ = rt_menu.set_paused(!paused);
                            let _ = app.emit("hub-state-changed", ());
                        }
                        "quit" => {
                            app.exit(0);
                        }
                        _ => {}
                    }
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        rect,
                        ..
                    } = event
                    {
                        let scale = tray
                            .app_handle()
                            .get_webview_window(POPOVER_LABEL)
                            .and_then(|w| w.scale_factor().ok())
                            .unwrap_or(2.0);
                        let anchor = tray_rect_to_physical_anchor(rect, scale);
                        toggle_popover(tray.app_handle(), anchor);
                    }
                });

            #[cfg(target_os = "macos")]
            {
                tray_builder = tray_builder.icon_as_template(true);
            }

            let _tray = tray_builder.build(app)?;

            // Auto-hide popover when focus leaves (unless RD_AGENT_HUB_SHOW_WINDOW=1).
            // On first run (no paired devices or no allowed roots yet), open popover immediately
            // so the user sees the menu-bar onboarding panel instead of a silent background launch.
            let is_first_run = monitor_rt
                .db
                .list_devices()
                .map(|d| d.is_empty())
                .unwrap_or(true)
                || monitor_rt
                    .list_roots()
                    .map(|r| r.is_empty())
                    .unwrap_or(true);
            if let Some(win) = app.get_webview_window(POPOVER_LABEL) {
                if show_window_on_start || is_first_run {
                    let scale = win.scale_factor().unwrap_or(2.0);
                    let anchor = _tray
                        .rect()
                        .ok()
                        .flatten()
                        .and_then(|rect| tray_rect_to_physical_anchor(rect, scale));
                    position_and_show_popover(&win, anchor);
                    if let Ok(start_tab) = env::var("RD_AGENT_HUB_START_TAB")
                        && !start_tab.trim().is_empty()
                    {
                        let handle_nav = app.handle().clone();
                        monitor_tokio_bg.spawn(async move {
                            tokio::time::sleep(Duration::from_millis(650)).await;
                            let _ = handle_nav.emit("hub-navigate-tab", start_tab.trim());
                        });
                    }
                }
                let win_clone = win.clone();
                win.on_window_event(move |event| {
                    if let WindowEvent::Focused(false) = event
                        && !show_window_on_start
                    {
                        let _ = win_clone.hide();
                    }
                });
            }

            // Live background monitor: pushes tray icon state updates, emits `hub-state-changed`,
            // and automatically pops open the panel when incoming SAS / TextHelper confirmation arrives!
            let app_handle = app.handle().clone();
            let rt_poll = Arc::clone(&monitor_rt);
            monitor_tokio_bg.spawn(async move {
                let mut prev_tray = initial_state;
                let mut prev_sas_id: Option<String> = None;
                let mut prev_th_ids: Vec<String> = Vec::new();
                let mut prev_conn_count = 0usize;

                loop {
                    tokio::time::sleep(Duration::from_millis(900)).await;

                    let cur_tray = compute_tray_state(&rt_poll);
                    let cur_sas_id = rt_poll.pending_pair_view().map(|v| v.pair_id);
                    let cur_th_ids: Vec<String> = rt_poll
                        .list_pending_text_bindings()
                        .into_iter()
                        .map(|b| b.binding_id)
                        .collect();
                    let cur_conn_count = rt_poll.active_connection_count();

                    if cur_tray != prev_tray {
                        if let Some(tray) = app_handle.tray_by_id(TRAY_ID) {
                            let _ = tray.set_icon(Some(build_tray_image(cur_tray)));
                            let tip = match cur_tray {
                                TrayVisualState::Idle => "RD Agent Hub",
                                TrayVisualState::Running => "RD Agent Hub · Session running",
                                TrayVisualState::Attention => "RD Agent Hub · Needs confirmation",
                                TrayVisualState::Paused => "RD Agent Hub · Paused",
                            };
                            let _ = tray.set_tooltip(Some(tip));
                        }
                        prev_tray = cur_tray;
                    }

                    // Auto-open popover when a brand-new SAS or TextHelper request arrives (03-hub.md §16.3)
                    let new_sas = cur_sas_id.is_some() && cur_sas_id != prev_sas_id;
                    let new_th = cur_th_ids.iter().any(|id| !prev_th_ids.contains(id));
                    if new_sas || new_th {
                        show_popover(&app_handle);
                    }

                    if new_sas
                        || new_th
                        || cur_sas_id != prev_sas_id
                        || cur_th_ids != prev_th_ids
                        || cur_conn_count != prev_conn_count
                    {
                        let _ = app_handle.emit("hub-state-changed", ());
                    } else {
                        // Light periodic UI heartbeat for countdown bars & session status
                        let _ = app_handle.emit("hub-state-changed", ());
                    }

                    prev_sas_id = cur_sas_id;
                    prev_th_ids = cur_th_ids;
                    prev_conn_count = cur_conn_count;
                }
            });

            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error building RD Agent Hub app");

    app.run(move |_handle, event| {
        if let tauri::RunEvent::Exit = event {
            if let Some(adv) = mdns_handle.take() {
                adv.stop();
            }
            if let Some(srv) = server_handle.take() {
                monitor_tokio.block_on(srv.shutdown());
            }
            monitor_tokio.block_on(hub_runtime.close_all_sessions());
        }
    });
}
