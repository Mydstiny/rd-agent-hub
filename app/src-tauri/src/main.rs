#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod tray_icon;
mod updater;

use commands::{AppHubState, compute_tray_state};
use hub_core::{
    HubConfig, HubPaths, HubRuntime, MdnsAdvertiser, RuntimeTuning, init_logging, start_ipc_server,
    start_server,
};
use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tauri::menu::{MenuBuilder, MenuItemBuilder};
use tauri::tray::{MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};
use tauri::{
    AppHandle, Emitter, Manager, PhysicalPosition, WebviewUrl, WebviewWindow, WebviewWindowBuilder,
    WindowEvent,
};
use tauri_plugin_autostart::{MacosLauncher, ManagerExt};
use tray_icon::{TrayVisualState, build_tray_image_ex};

const TRAY_ID: &str = "rd-agent-hub-tray";
const POPOVER_LABEL: &str = "popover";
const POPOVER_WIDTH_LOGICAL: f64 = 388.0;
const POPOVER_HEIGHT_LOGICAL: f64 = 600.0;
#[cfg(target_os = "macos")]
const POPOVER_CORNER_RADIUS: f64 = 18.0;
/// After the popover WebView is created, wait at most this long for the page's `popover_ui_ready`
/// before showing the window anyway, so a slow first paint never leaves the panel hidden.
const POPOVER_READY_FALLBACK_MS: u64 = 400;
/// Delay before pre-creating the hidden popover WebView after launch (normal / silent login).
const POPOVER_PREWARM_DELAY_SECS: u64 = 3;
const POPOVER_PREWARM_DELAY_SILENT_SECS: u64 = 20;
/// Popover open fade (spec 03-hub §16.2: 160 ms ease-out in, 120 ms ease-in out).
const POPOVER_FADE_IN_MS: u64 = 160;
const POPOVER_FADE_OUT_MS: u64 = 120;
const POPOVER_FADE_FRAME_MS: u64 = 16;

/// Bumped by every fade so an in-flight fade aborts as soon as a newer one starts (interruptible).
static POPOVER_FADE_GEN: AtomicU64 = AtomicU64::new(0);
/// True between the start of a fade-out and the actual `hide()`; a show during this window reverses it.
static POPOVER_HIDING: AtomicBool = AtomicBool::new(false);
/// Last alpha written to the native window, as `f64` bits, so a reversed fade starts where it is.
static POPOVER_ALPHA_BITS: AtomicU64 = AtomicU64::new(1.0f64.to_bits());
/// The current popover WebView has signalled `popover_ui_ready` (listeners + first snapshot).
static POPOVER_UI_READY: AtomicBool = AtomicBool::new(false);
/// A reveal was requested before the page was ready; whoever clears it first shows the window.
static POPOVER_REVEAL_PENDING: AtomicBool = AtomicBool::new(false);
/// When the popover last started closing because it lost focus (ms since UNIX epoch). Clicking the
/// menu-bar icon blurs the popover on mouse-down, before the tray `Click` (mouse-up) arrives; that
/// click must count as "close", not reopen the popover that is fading out.
static POPOVER_BLUR_HIDE_AT_MS: AtomicU64 = AtomicU64::new(0);
/// The Accessibility guide is on screen: the popover stays while the user works in System Settings.
pub(crate) static ACCESS_GUIDE_OPEN: AtomicBool = AtomicBool::new(false);
/// A tray click this soon after a blur-close belongs to the same gesture.
const TRAY_CLICK_AFTER_BLUR_MS: u64 = 400;
const UPDATE_CHECK_INTERVAL_SECS: u64 = 24 * 3600;

fn now_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Clone)]
struct PopoverLifecycle {
    window_fallback_mode: bool,
    show_window_on_start: bool,
    in_modal_dialog: Arc<AtomicBool>,
    hide_gen: Arc<AtomicU64>,
}

#[cfg(target_os = "linux")]
fn linux_has_status_notifier_watcher() -> bool {
    if env::var("RD_AGENT_HUB_NO_TRAY").is_ok_and(|v| v == "1" || v == "true") {
        return false;
    }
    let check_cmd = |bin: &str, args: &[&str]| -> Option<bool> {
        let out = std::process::Command::new(bin)
            .args(args)
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .ok()?;
        if !out.status.success() {
            return Some(false);
        }
        let text = String::from_utf8_lossy(&out.stdout);
        Some(text.contains("boolean true") || text.contains("(true,)"))
    };
    if let Some(has) = check_cmd(
        "dbus-send",
        &[
            "--session",
            "--dest=org.freedesktop.DBus",
            "--type=method_call",
            "--print-reply",
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus.NameHasOwner",
            "string:org.kde.StatusNotifierWatcher",
        ],
    ) {
        return has;
    }
    if let Some(has) = check_cmd(
        "gdbus",
        &[
            "call",
            "--session",
            "--dest",
            "org.freedesktop.DBus",
            "--object-path",
            "/org/freedesktop/DBus",
            "--method",
            "org.freedesktop.DBus.NameHasOwner",
            "org.kde.StatusNotifierWatcher",
        ],
    ) {
        return has;
    }
    false
}

/// True for a packaged app (a macOS `.app` bundle, or a Windows exe outside a cargo `target`
/// directory), false for `cargo run` / `cargo tauri dev` binaries.
fn is_installed_build() -> bool {
    let Ok(exe) = env::current_exe() else {
        return false;
    };
    let path = exe.to_string_lossy().replace('\\', "/");
    if cfg!(target_os = "macos") {
        path.contains(".app/Contents/MacOS/")
    } else {
        !path.contains("/target/debug/") && !path.contains("/target/release/")
    }
}

fn resolve_hub_paths() -> HubPaths {
    if let Ok(dir) = env::var("RD_AGENT_HUB_DATA_DIR")
        && !dir.trim().is_empty()
    {
        return HubPaths::from_root(PathBuf::from(dir));
    }
    HubPaths::default_os().unwrap_or_else(|_| HubPaths::from_root(PathBuf::from(".rd-agent-hub")))
}

fn tray_rect_to_physical_anchor(rect: tauri::Rect, scale: f64) -> Option<(f64, f64, f64)> {
    match (rect.position, rect.size) {
        (tauri::Position::Physical(pos), tauri::Size::Physical(sz)) => Some((
            pos.x as f64 + sz.width as f64 / 2.0,
            pos.y as f64,
            sz.height as f64,
        )),
        (tauri::Position::Logical(pos), tauri::Size::Logical(sz)) => Some((
            (pos.x + sz.width / 2.0) * scale,
            pos.y * scale,
            sz.height * scale,
        )),
        _ => None,
    }
}

fn apply_tray_icon(tray: &TrayIcon, state: TrayVisualState, running_dim: bool, is_zh: bool) {
    let _ = tray.set_icon(Some(build_tray_image_ex(state, running_dim)));
    #[cfg(target_os = "macos")]
    {
        // Always re-assert template mode after every `set_icon` on macOS (P1-24).
        let _ = tray.set_icon_as_template(true);
    }
    let tip = match (state, is_zh) {
        (TrayVisualState::Idle, true) => "RD Agent Hub",
        (TrayVisualState::Running, true) => "RD Agent Hub · 会话运行中",
        (TrayVisualState::Attention, true) => "RD Agent Hub · 需要确认",
        (TrayVisualState::Paused, true) => "RD Agent Hub · 已暂停",
        (TrayVisualState::Error, true) => "RD Agent Hub · 监听异常",
        (TrayVisualState::Idle, false) => "RD Agent Hub",
        (TrayVisualState::Running, false) => "RD Agent Hub · Session running",
        (TrayVisualState::Attention, false) => "RD Agent Hub · Needs confirmation",
        (TrayVisualState::Paused, false) => "RD Agent Hub · Paused",
        (TrayVisualState::Error, false) => "RD Agent Hub · Listener error",
    };
    let _ = tray.set_tooltip(Some(tip));
}

fn detect_is_zh(lang_pref: &str) -> bool {
    if lang_pref == "zh-CN" {
        return true;
    }
    if lang_pref == "en" {
        return false;
    }
    for var in ["LC_ALL", "LC_MESSAGES", "LANG"] {
        if let Ok(val) = env::var(var)
            && !val.trim().is_empty()
        {
            return val.to_ascii_lowercase().starts_with("zh");
        }
    }
    true
}

fn position_and_show_popover(win: &WebviewWindow, anchor: Option<(f64, f64, f64)>) {
    let monitor_opt = win
        .current_monitor()
        .ok()
        .flatten()
        .or_else(|| win.primary_monitor().ok().flatten());
    let scale = monitor_opt
        .as_ref()
        .map(|m| m.scale_factor())
        .unwrap_or_else(|| win.scale_factor().unwrap_or(2.0));
    let outer_sz = win.outer_size().ok();
    let win_w = outer_sz
        .map(|s| s.width as i32)
        .unwrap_or((POPOVER_WIDTH_LOGICAL * scale) as i32);
    let win_h = outer_sz
        .map(|s| s.height as i32)
        .unwrap_or((POPOVER_HEIGHT_LOGICAL * scale) as i32);
    let margin = (14.0 * scale) as i32;

    let (m_x, m_y, m_w, m_h) = if let Some(ref m) = monitor_opt {
        (
            m.position().x,
            m.position().y,
            m.size().width as i32,
            m.size().height as i32,
        )
    } else {
        (0, 0, (1440.0 * scale) as i32, (900.0 * scale) as i32)
    };

    // Clamp to the work area (screen minus menu bar / taskbar / Dock, on whichever edge they sit)
    // so the panel never covers a left, top or right taskbar.
    let (wa_x, wa_y, wa_w, wa_h) = if let Some(ref m) = monitor_opt {
        let wa = m.work_area();
        (
            wa.position.x,
            wa.position.y,
            wa.size.width as i32,
            wa.size.height as i32,
        )
    } else {
        (m_x, m_y, m_w, m_h)
    };
    let edge_gap = (6.0 * scale) as i32;
    let min_x = wa_x + margin;
    let max_x = (wa_x + wa_w - win_w - margin).max(min_x);
    let min_y = wa_y + edge_gap;
    let max_y = (wa_y + wa_h - win_h - edge_gap).max(min_y);

    let (x, y) = if let Some((ax, ay_top, ah)) = anchor.filter(|(ax, ay, _)| {
        *ax >= (m_x as f64)
            && *ax <= (m_x as f64 + m_w as f64)
            && *ay >= (m_y as f64)
            && *ay <= (m_y as f64 + m_h as f64)
    }) {
        let clamped_x = (ax as i32 - win_w / 2).clamp(min_x, max_x);
        let monitor_mid_y = m_y as f64 + m_h as f64 / 2.0;
        let gap = (8.0 * scale) as i32;
        let raw_y = if ay_top > monitor_mid_y {
            // Bottom taskbar (Windows / bottom Linux panel): position ABOVE the tray icon (P1-24).
            ay_top as i32 - win_h - gap
        } else {
            // Top menu bar (macOS / top Linux panel): position BELOW the tray icon.
            (ay_top + ah) as i32 + gap
        };
        (clamped_x, raw_y.clamp(min_y, max_y))
    } else if cfg!(target_os = "windows") {
        // No tray rect: bottom-right corner of the work area, i.e. just above a bottom taskbar.
        (max_x, max_y)
    } else {
        (max_x, min_y)
    };

    let _ = win.set_position(PhysicalPosition::new(x, y));
    reveal_popover(win);
}

/// Writes the native window alpha. Must run on the main thread. The NSWindow alpha covers the
/// vibrancy material and the window shadow, so the whole popover fades as one surface; other
/// platforms only record the value and let the WebView's CSS fade carry the motion.
fn set_popover_alpha(win: &WebviewWindow, alpha: f64) {
    POPOVER_ALPHA_BITS.store(alpha.to_bits(), Ordering::SeqCst);
    #[cfg(target_os = "macos")]
    {
        let Ok(ptr) = win.ns_window() else {
            return;
        };
        if ptr.is_null() {
            return;
        }
        // SAFETY: `ns_window` returns the live `NSWindow*` owned by this webview window, and every
        // caller runs on the main thread (window events, tray events or `run_on_main_thread`).
        unsafe {
            let obj = &*(ptr as *const objc2::runtime::AnyObject);
            let _: () = objc2::msg_send![obj, setAlphaValue: alpha];
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = win;
    }
}

/// Animates the popover alpha from its current value to `to`; a newer fade cancels this one.
/// With `hide_at_end` the window is hidden (and its alpha restored) once the fade completes.
fn animate_popover_alpha(
    win: &WebviewWindow,
    to: f64,
    duration_ms: u64,
    ease_in: bool,
    hide_at_end: bool,
) {
    let generation = POPOVER_FADE_GEN.fetch_add(1, Ordering::SeqCst) + 1;
    let from = f64::from_bits(POPOVER_ALPHA_BITS.load(Ordering::SeqCst));
    let win = win.clone();
    std::thread::spawn(move || {
        let frames = (duration_ms / POPOVER_FADE_FRAME_MS).max(1);
        for i in 1..=frames {
            std::thread::sleep(Duration::from_millis(POPOVER_FADE_FRAME_MS));
            if POPOVER_FADE_GEN.load(Ordering::SeqCst) != generation {
                return;
            }
            let t = i as f64 / frames as f64;
            let eased = if ease_in {
                t * t * t
            } else {
                1.0 - (1.0 - t).powi(3)
            };
            let alpha = from + (to - from) * eased;
            let w = win.clone();
            let _ = win.run_on_main_thread(move || {
                if POPOVER_FADE_GEN.load(Ordering::SeqCst) == generation {
                    set_popover_alpha(&w, alpha);
                }
            });
        }
        if hide_at_end {
            let w = win.clone();
            let _ = win.run_on_main_thread(move || {
                if POPOVER_FADE_GEN.load(Ordering::SeqCst) == generation {
                    let _ = w.hide();
                    set_popover_alpha(&w, 1.0);
                    POPOVER_HIDING.store(false, Ordering::SeqCst);
                }
            });
        }
    });
}

/// Shows the popover once its page is ready. A freshly created WebView is kept hidden until the
/// page calls `popover_ui_ready` (or [`POPOVER_READY_FALLBACK_MS`] passes), so the user never sees
/// a blank or "Connecting…" panel fade in.
fn reveal_popover(win: &WebviewWindow) {
    if POPOVER_UI_READY.load(Ordering::SeqCst) {
        reveal_popover_now(win);
        return;
    }
    if POPOVER_REVEAL_PENDING.swap(true, Ordering::SeqCst) {
        return;
    }
    let win = win.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(POPOVER_READY_FALLBACK_MS));
        let w = win.clone();
        let _ = win.run_on_main_thread(move || {
            if POPOVER_REVEAL_PENDING.swap(false, Ordering::SeqCst) {
                tracing::debug!("popover ui-ready timed out; revealing anyway");
                reveal_popover_now(&w);
            }
        });
    });
}

/// Called by the `popover_ui_ready` command: marks the page ready and performs a pending reveal.
pub(crate) fn popover_ui_became_ready(app: &AppHandle) {
    POPOVER_UI_READY.store(true, Ordering::SeqCst);
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        if POPOVER_REVEAL_PENDING.swap(false, Ordering::SeqCst)
            && let Some(win) = handle.get_webview_window(POPOVER_LABEL)
        {
            reveal_popover_now(&win);
        }
    });
}

/// Shows and focuses the popover with the open fade, reversing a fade-out that is still running.
fn reveal_popover_now(win: &WebviewWindow) {
    POPOVER_HIDING.store(false, Ordering::SeqCst);
    if !win.is_visible().unwrap_or(false) {
        set_popover_alpha(win, 0.0);
    }
    let _ = win.show();
    let _ = win.set_focus();
    let _ = win.emit("hub-popover-shown", ());
    animate_popover_alpha(win, 1.0, POPOVER_FADE_IN_MS, false, false);
}

/// Starts the close fade (the WebView gets `hub-popover-hiding` to play its exit) and hides the
/// window when it ends. Returns false when the popover was not visible.
fn begin_hide_popover(win: &WebviewWindow) -> bool {
    if !win.is_visible().unwrap_or(false) {
        return false;
    }
    if POPOVER_HIDING.swap(true, Ordering::SeqCst) {
        return true;
    }
    ACCESS_GUIDE_OPEN.store(false, Ordering::SeqCst);
    let _ = win.emit("hub-popover-hiding", ());
    animate_popover_alpha(win, 0.0, POPOVER_FADE_OUT_MS, true, true);
    true
}

/// Visible and not already on its way out.
fn popover_is_open(win: &WebviewWindow) -> bool {
    win.is_visible().unwrap_or(false) && !POPOVER_HIDING.load(Ordering::SeqCst)
}

fn attach_popover_handlers(win: &WebviewWindow, life: &PopoverLifecycle) {
    let win_clone = win.clone();
    let life_clone = life.clone();
    win.on_window_event(move |event| match event {
        WindowEvent::Focused(false) => {
            if !life_clone.show_window_on_start
                && !life_clone.window_fallback_mode
                && !life_clone.in_modal_dialog.load(Ordering::SeqCst)
                && !ACCESS_GUIDE_OPEN.load(Ordering::SeqCst)
                && popover_is_open(&win_clone)
                && begin_hide_popover(&win_clone)
            {
                POPOVER_BLUR_HIDE_AT_MS.store(now_epoch_ms(), Ordering::SeqCst);
            }
        }
        WindowEvent::CloseRequested { api, .. } if !life_clone.window_fallback_mode => {
            api.prevent_close();
            begin_hide_popover(&win_clone);
        }
        _ => {}
    });
}

/// Minimal CoreGraphics geometry with Objective-C encodings, so the glass installer can call
/// `-[NSView bounds]` / `-[NSView initWithFrame:]` through plain `msg_send!`.
#[cfg(target_os = "macos")]
mod cg {
    use objc2::encode::{Encode, Encoding};

    #[repr(C)]
    #[derive(Clone, Copy, Debug, Default)]
    pub struct CGPoint {
        pub x: f64,
        pub y: f64,
    }
    #[repr(C)]
    #[derive(Clone, Copy, Debug, Default)]
    pub struct CGSize {
        pub width: f64,
        pub height: f64,
    }
    #[repr(C)]
    #[derive(Clone, Copy, Debug, Default)]
    pub struct CGRect {
        pub origin: CGPoint,
        pub size: CGSize,
    }

    // SAFETY: the layouts above are `#[repr(C)]` and match CoreGraphics' 64-bit definitions.
    unsafe impl Encode for CGPoint {
        const ENCODING: Encoding = Encoding::Struct("CGPoint", &[f64::ENCODING, f64::ENCODING]);
    }
    unsafe impl Encode for CGSize {
        const ENCODING: Encoding = Encoding::Struct("CGSize", &[f64::ENCODING, f64::ENCODING]);
    }
    unsafe impl Encode for CGRect {
        const ENCODING: Encoding =
            Encoding::Struct("CGRect", &[CGPoint::ENCODING, CGSize::ENCODING]);
    }
}

/// Puts a native Liquid Glass `NSGlassEffectView` (macOS 26+) behind the transparent WKWebView.
/// The class is looked up at runtime, so the same binary still runs on older macOS; returns false
/// there (or on any failure) and the caller falls back to the HudWindow vibrancy material.
/// Must run on the main thread.
#[cfg(target_os = "macos")]
fn install_liquid_glass(win: &WebviewWindow) -> bool {
    use objc2::msg_send;
    use objc2::runtime::{AnyClass, AnyObject, Bool};

    if env::var("RD_AGENT_HUB_NO_GLASS").is_ok_and(|v| v == "1" || v == "true") {
        return false;
    }
    let Some(glass_cls) = AnyClass::get(c"NSGlassEffectView") else {
        return false;
    };
    let Ok(ptr) = win.ns_window() else {
        return false;
    };
    if ptr.is_null() {
        return false;
    }
    // SAFETY: `ns_window` is the live NSWindow of this webview window and we are on the main
    // thread. Every selector used here exists on NSView / NSGlassEffectView (checked with
    // `respondsToSelector:` where it is newer than NSView). `alloc`+`initWithFrame:` returns a +1
    // reference that the superview retains on `addSubview:`, so we balance it with `release`.
    unsafe {
        let ns_window = &*(ptr as *const AnyObject);
        let content: *mut AnyObject = msg_send![ns_window, contentView];
        let Some(content) = content.as_ref() else {
            return false;
        };

        // Already installed (window effects re-applied after a recreate or a theme change).
        let subviews: *mut AnyObject = msg_send![content, subviews];
        if let Some(subviews) = subviews.as_ref() {
            let count: usize = msg_send![subviews, count];
            for i in 0..count {
                let view: *mut AnyObject = msg_send![subviews, objectAtIndex: i];
                if let Some(view) = view.as_ref() {
                    let is_glass: Bool = msg_send![view, isKindOfClass: glass_cls];
                    if is_glass.as_bool() {
                        return true;
                    }
                }
            }
        }

        let bounds: cg::CGRect = msg_send![content, bounds];
        let alloc: *mut AnyObject = msg_send![glass_cls, alloc];
        let glass: *mut AnyObject = msg_send![alloc, initWithFrame: bounds];
        let Some(glass) = glass.as_ref() else {
            return false;
        };
        // NSViewWidthSizable (2) | NSViewHeightSizable (16): follow every popover resize.
        let _: () = msg_send![glass, setAutoresizingMask: 18usize];
        let can_round: Bool = msg_send![glass, respondsToSelector: objc2::sel!(setCornerRadius:)];
        if can_round.as_bool() {
            let _: () = msg_send![glass, setCornerRadius: POPOVER_CORNER_RADIUS];
        }
        // NSGlassEffectViewStyleRegular (0): the frosted variant meant for panels with text.
        let can_style: Bool = msg_send![glass, respondsToSelector: objc2::sel!(setStyle:)];
        if can_style.as_bool() {
            let _: () = msg_send![glass, setStyle: 0isize];
        }
        // NSWindowBelow (-1) relative to nil: behind the WKWebView that wry already added.
        let nil: *const AnyObject = std::ptr::null();
        let _: () = msg_send![content, addSubview: glass, positioned: -1isize, relativeTo: nil];
        let _: () = msg_send![glass, release];
        // The shadow follows the glass shape only after the window recomputes it.
        let _: () = msg_send![ns_window, invalidateShadow];
    }
    true
}

/// Native material behind the popover WebView: 0 none, 1 Liquid Glass, 2 vibrancy, 3 acrylic,
/// 4 mica. Read by the UI through `popover_material` so CSS can pick matching translucent layers.
static POPOVER_MATERIAL: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

fn announce_material(material: u8) {
    POPOVER_MATERIAL.store(material, Ordering::SeqCst);
}

pub(crate) fn popover_material_name() -> &'static str {
    match POPOVER_MATERIAL.load(Ordering::SeqCst) {
        1 => "glass",
        2 => "vibrancy",
        3 => "acrylic",
        4 => "mica",
        _ => "none",
    }
}

fn apply_popover_vibrancy(win: &WebviewWindow, window_fallback_mode: bool) {
    if window_fallback_mode {
        return;
    }
    #[cfg(target_os = "macos")]
    {
        if install_liquid_glass(win) {
            let _ = win.set_effects(None);
            announce_material(1);
        } else {
            let effects = tauri::window::EffectsBuilder::new()
                .effect(tauri::window::Effect::HudWindow)
                .state(tauri::window::EffectState::Active)
                .radius(POPOVER_CORNER_RADIUS)
                .build();
            let _ = win.set_effects(Some(effects));
            announce_material(2);
        }
    }
    #[cfg(target_os = "windows")]
    {
        let acrylic = tauri::window::EffectsBuilder::new()
            .effect(tauri::window::Effect::Acrylic)
            .build();
        if win.set_effects(Some(acrylic)).is_ok() {
            announce_material(3);
        } else {
            let mica = tauri::window::EffectsBuilder::new()
                .effect(tauri::window::Effect::Mica)
                .build();
            if win.set_effects(Some(mica)).is_ok() {
                announce_material(4);
            }
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        let _ = win;
    }
}

fn ensure_popover_window(app: &AppHandle, life: &PopoverLifecycle) -> Option<WebviewWindow> {
    if let Some(win) = app.get_webview_window(POPOVER_LABEL) {
        return Some(win);
    }

    let mut builder =
        WebviewWindowBuilder::new(app, POPOVER_LABEL, WebviewUrl::App("index.html".into()))
            .title("RD Agent Hub")
            .inner_size(POPOVER_WIDTH_LOGICAL, POPOVER_HEIGHT_LOGICAL)
            .resizable(false)
            .decorations(life.window_fallback_mode)
            .shadow(true)
            .always_on_top(!life.window_fallback_mode)
            .skip_taskbar(!life.window_fallback_mode)
            .visible(false);

    #[cfg(not(target_os = "linux"))]
    {
        builder = builder.transparent(true);
    }
    #[cfg(target_os = "linux")]
    {
        builder = builder.transparent(false);
    }

    // A new page must signal `popover_ui_ready` before the window is revealed.
    POPOVER_UI_READY.store(false, Ordering::SeqCst);
    match builder.build() {
        Ok(win) => {
            apply_popover_vibrancy(&win, life.window_fallback_mode);
            attach_popover_handlers(&win, life);
            Some(win)
        }
        Err(e) => {
            tracing::error!("failed to recreate popover webview window: {e}");
            None
        }
    }
}

fn toggle_popover(app: &AppHandle, life: &PopoverLifecycle, anchor: Option<(f64, f64, f64)>) {
    if let Some(win) = app.get_webview_window(POPOVER_LABEL)
        && popover_is_open(&win)
    {
        begin_hide_popover(&win);
        return;
    }
    // The click that just blurred the popover (mouse-down on the icon) already started closing it.
    let blur_at = POPOVER_BLUR_HIDE_AT_MS.swap(0, Ordering::SeqCst);
    if blur_at != 0 && now_epoch_ms().saturating_sub(blur_at) < TRAY_CLICK_AFTER_BLUR_MS {
        return;
    }
    // The WebView stays alive once created (see `ensure_popover_window`); recreate on demand only
    // if it is missing (never created yet, or closed by the system).
    life.hide_gen.fetch_add(1, Ordering::SeqCst);
    if let Some(win) = ensure_popover_window(app, life) {
        if life.window_fallback_mode {
            let _ = win.unminimize();
            let _ = win.show();
            let _ = win.set_focus();
        } else {
            position_and_show_popover(&win, anchor);
        }
        let _ = app.emit("hub-state-changed", ());
    }
}

fn show_popover(app: &AppHandle, life: &PopoverLifecycle, anchor: Option<(f64, f64, f64)>) {
    life.hide_gen.fetch_add(1, Ordering::SeqCst);
    if let Some(win) = ensure_popover_window(app, life) {
        if life.window_fallback_mode {
            let _ = win.unminimize();
            let _ = win.show();
            let _ = win.set_focus();
        } else {
            position_and_show_popover(&win, anchor);
        }
        let _ = app.emit("hub-state-changed", ());
    }
}

fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let show_window_on_start =
        env::var("RD_AGENT_HUB_SHOW_WINDOW").is_ok_and(|v| v == "1" || v == "true");
    let launched_silently = env::args().any(|a| a == "--silent" || a == "--background");
    let disable_mdns = env::var("RD_AGENT_HUB_NO_MDNS").is_ok_and(|v| v == "1" || v == "true");
    let port_override = env::var("RD_AGENT_HUB_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok());

    let paths = resolve_hub_paths();
    let initial_cfg = HubConfig::load_read_only(&paths).unwrap_or_default();
    let _log_guard = init_logging(&paths, &initial_cfg.log_level);

    // Start dedicated Tokio runtime hosting HubRuntime, mTLS server, local IPC, and mDNS advertiser.
    let tokio_rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => Arc::new(rt),
        Err(e) => {
            eprintln!("RD Agent Hub failed to initialize async runtime: {e}");
            std::process::exit(1);
        }
    };

    let startup = tokio_rt.block_on(async {
        let tuning = RuntimeTuning {
            defer_initial_probes: true,
            ..RuntimeTuning::default()
        };
        let rt = HubRuntime::start(paths, tuning).await?;

        let port = port_override.unwrap_or_else(|| rt.get_config().port);
        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
        let server = match start_server(Arc::clone(&rt), bind_addr).await {
            Ok(s) => {
                rt.set_bound_port(s.local_addr.port());
                rt.set_server_status(true, None);
                tracing::info!(
                    "RD Agent Hub listening on port {} (instance={})",
                    s.local_addr.port(),
                    rt.pki.instance_id()
                );
                Some(s)
            }
            Err(e) => {
                let msg = format!("port {port} bind failed: {e}");
                tracing::error!("failed to bind RD Agent Hub server: {msg}");
                rt.set_server_status(false, Some(msg));
                None
            }
        };

        let ipc = match start_ipc_server(Arc::clone(&rt)) {
            Ok(srv) => Some(srv),
            Err(e) => {
                tracing::warn!("local control IPC unavailable: {e}");
                None
            }
        };

        // Never broadcast mDNS when the Hub server failed to bind (P1-23).
        let mdns = if let Some(ref srv) = server
            && !disable_mdns
        {
            let actual_port = srv.local_addr.port();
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
        } else {
            None
        };

        Ok::<_, hub_core::HubError>((rt, server, ipc, mdns))
    });

    let (hub_runtime, mut server_handle, mut ipc_handle, mdns_opt) = match startup {
        Ok(tuple) => tuple,
        Err(e) => {
            tracing::error!("RD Agent Hub startup error: {e}");
            eprintln!("RD Agent Hub could not start: {e}");
            std::process::exit(1);
        }
    };

    let mdns_shared = Arc::new(Mutex::new(mdns_opt));
    let in_modal_dialog = Arc::new(AtomicBool::new(false));
    let update_info_shared = Arc::new(RwLock::new(None));
    let autostart_shared = Arc::new(AtomicBool::new(false));
    let hide_gen = Arc::new(AtomicU64::new(0));

    let app_state = AppHubState {
        runtime: Arc::clone(&hub_runtime),
        started_at: Instant::now(),
        mdns: Arc::clone(&mdns_shared),
        in_modal_dialog: Arc::clone(&in_modal_dialog),
        update_info: Arc::clone(&update_info_shared),
        autostart_enabled: Arc::clone(&autostart_shared),
        snapshot_cache: Arc::new(Mutex::new(None)),
        snapshot_refreshing: Arc::new(AtomicBool::new(false)),
    };

    let monitor_rt = Arc::clone(&hub_runtime);
    let monitor_tokio = Arc::clone(&tokio_rt);
    let monitor_tokio_bg = Arc::clone(&tokio_rt);
    let mdns_for_exit = Arc::clone(&mdns_shared);
    let update_for_bg = Arc::clone(&update_info_shared);
    let autostart_for_setup = Arc::clone(&autostart_shared);
    let in_modal_for_setup = Arc::clone(&in_modal_dialog);
    let hide_gen_for_setup = Arc::clone(&hide_gen);
    let window_fallback_shared = Arc::new(AtomicBool::new(false));
    let window_fallback_for_setup = Arc::clone(&window_fallback_shared);
    let window_fallback_for_exit = Arc::clone(&window_fallback_shared);

    let single_instance_life = Arc::new(Mutex::new(None::<PopoverLifecycle>));
    let single_instance_life_cb = Arc::clone(&single_instance_life);
    #[cfg(target_os = "macos")]
    let reopen_life_cb = Arc::clone(&single_instance_life);

    let app = tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(move |app, args, _cwd| {
            let silent = args.iter().any(|a| a == "--silent" || a == "--background");
            if silent {
                return;
            }
            if let Ok(guard) = single_instance_life_cb.lock()
                && let Some(ref life) = *guard
            {
                show_popover(app, life, None);
            } else if let Some(win) = app.get_webview_window(POPOVER_LABEL) {
                reveal_popover(&win);
            }
        }))
        .plugin(tauri_plugin_autostart::init(
            MacosLauncher::LaunchAgent,
            Some(vec!["--silent"]),
        ))
        .manage(app_state)
        .invoke_handler(tauri::generate_handler![
            commands::hub_snapshot,
            commands::hub_storage_stats,
            commands::clear_hub_cache,
            commands::start_qr_pair,
            commands::approve_sas_pair,
            commands::deny_sas_pair,
            commands::approve_text_binding,
            commands::deny_text_binding,
            commands::revoke_text_binding,
            commands::set_global_cap,
            commands::set_discovery_pairing,
            commands::set_skydive_enabled,
            commands::set_queue_mode,
            commands::set_hub_port,
            commands::set_worktree_dir,
            commands::set_log_level,
            commands::set_language,
            commands::set_autostart_enabled,
            commands::check_for_updates,
            commands::check_firewall_status,
            commands::set_harness_enabled,
            commands::set_harness_source,
            commands::harness_sign_in,
            commands::set_harness_path,
            commands::refresh_engines,
            commands::refresh_usage_stats,
            commands::add_project_root,
            commands::remove_project_root,
            commands::pick_folder_dialog,
            commands::update_device,
            commands::revoke_device,
            commands::set_texthelper_enabled,
            commands::open_accessibility_settings,
            commands::accessibility_granted,
            commands::renew_accessibility_request,
            commands::set_access_guide_open,
            commands::access_guide_open,
            commands::set_paused,
            commands::export_diagnostics,
            commands::hide_popover,
            commands::resize_popover,
            commands::popover_material,
            commands::popover_ui_ready,
            commands::quit_app,
        ])
        .setup(move |app| {
            #[cfg(target_os = "macos")]
            {
                app.set_activation_policy(tauri::ActivationPolicy::Accessory);
            }

            if let Ok(enabled) = app.autolaunch().is_enabled() {
                autostart_for_setup.store(enabled, Ordering::Relaxed);
                // An installed build re-registers itself so the login item follows the app when it
                // was moved or replaced (it stores an absolute path); dev builds never touch it.
                if enabled && is_installed_build() && app.autolaunch().enable().is_ok() {
                    commands::quote_windows_run_entry(app.handle());
                }
            }

            let is_zh = detect_is_zh(&monitor_rt.get_config().language);
            let open_item = MenuItemBuilder::with_id(
                "open",
                if is_zh { "打开面板" } else { "Open Panel" },
            )
            .build(app)?;
            let pair_item = MenuItemBuilder::with_id(
                "pair",
                if is_zh { "配对新设备" } else { "Pair New Device" },
            )
            .build(app)?;
            let pause_item = MenuItemBuilder::with_id(
                "pause",
                if is_zh {
                    "暂停 / 恢复服务"
                } else {
                    "Pause / Resume Hub"
                },
            )
            .build(app)?;
            let quit_item = MenuItemBuilder::with_id(
                "quit",
                if is_zh {
                    "退出 RD Agent Hub"
                } else {
                    "Quit RD Agent Hub"
                },
            )
            .build(app)?;
            let menu = MenuBuilder::new(app)
                .items(&[&open_item, &pair_item, &pause_item, &quit_item])
                .build()?;

            let initial_state = compute_tray_state(&monitor_rt);

            // Detect tray support on Linux before wiring lifecycle
            #[cfg(target_os = "linux")]
            let has_tray = linux_has_status_notifier_watcher();
            #[cfg(not(target_os = "linux"))]
            let has_tray = true;

            let life = PopoverLifecycle {
                window_fallback_mode: !has_tray,
                show_window_on_start,
                in_modal_dialog: Arc::clone(&in_modal_for_setup),
                hide_gen: Arc::clone(&hide_gen_for_setup),
            };
            *single_instance_life.lock().unwrap() = Some(life.clone());

            let life_menu = life.clone();
            let life_tray = life.clone();
            #[cfg_attr(not(target_os = "macos"), allow(unused_mut))]
            let mut tray_builder = TrayIconBuilder::with_id(TRAY_ID)
                .icon(build_tray_image_ex(initial_state, false))
                .tooltip("RD Agent Hub")
                .menu(&menu)
                .show_menu_on_left_click(false)
                .on_menu_event({
                    let rt_menu = Arc::clone(&monitor_rt);
                    move |app, event| match event.id().as_ref() {
                        "open" => show_popover(app, &life_menu, None),
                        "pair" => {
                            show_popover(app, &life_menu, None);
                            let _ = app.emit("hub-navigate-tab", "pair");
                        }
                        "pause" => {
                            let paused = rt_menu.get_config().paused;
                            let _ = rt_menu.set_paused(!paused);
                        }
                        "quit" => {
                            app.exit(0);
                        }
                        _ => {}
                    }
                })
                .on_tray_icon_event(move |tray, event| {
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
                        toggle_popover(tray.app_handle(), &life_tray, anchor);
                    }
                });

            #[cfg(target_os = "macos")]
            {
                tray_builder = tray_builder.icon_as_template(true);
            }

            let tray_opt = if has_tray {
                match tray_builder.build(app) {
                    Ok(tray) => {
                        apply_tray_icon(&tray, initial_state, false, is_zh);
                        Some(tray)
                    }
                    Err(e) => {
                        tracing::warn!("tray icon unavailable ({e}); falling back to visible window");
                        None
                    }
                }
            } else {
                None
            };

            let mut final_life = life;
            if tray_opt.is_none() {
                final_life.window_fallback_mode = true;
                *single_instance_life.lock().unwrap() = Some(final_life.clone());
            }
            window_fallback_for_setup.store(final_life.window_fallback_mode, Ordering::SeqCst);

            let is_first_run = monitor_rt
                .db
                .list_devices()
                .map(|d| d.is_empty())
                .unwrap_or(true)
                || monitor_rt
                    .list_roots()
                    .map(|r| r.is_empty())
                    .unwrap_or(true);
            let has_server_err = !monitor_rt.server_status().0;

            // The popover WebView is created lazily (tauri.conf.json declares no windows): a silent
            // login launch, or a normal launch of an already configured Hub, starts with no WebView
            // at all and lives only in the menu bar / tray until the icon is clicked.
            let should_show = final_life.window_fallback_mode
                || show_window_on_start
                || (!launched_silently && (is_first_run || has_server_err));
            if should_show && let Some(win) = ensure_popover_window(app.handle(), &final_life) {
                if final_life.window_fallback_mode {
                    let _ = win.center();
                    let _ = win.show();
                    let _ = win.set_focus();
                } else {
                    let scale = win.scale_factor().unwrap_or(2.0);
                    let anchor = tray_opt
                        .as_ref()
                        .and_then(|t| t.rect().ok().flatten())
                        .and_then(|rect| tray_rect_to_physical_anchor(rect, scale));
                    position_and_show_popover(&win, anchor);
                }

                if let Ok(start_tab) = env::var("RD_AGENT_HUB_START_TAB")
                    && !start_tab.trim().is_empty()
                {
                    let handle_nav = app.handle().clone();
                    monitor_tokio_bg.spawn(async move {
                        tokio::time::sleep(Duration::from_millis(650)).await;
                        let _ = handle_nav.emit("hub-navigate-tab", start_tab.trim());
                    });
                }
            } else {
                tracing::info!(
                    "starting in the menu bar only (silent={launched_silently}, first_run={is_first_run})"
                );
                if !final_life.window_fallback_mode {
                    // Pre-create the hidden popover WebView (and a cached snapshot) shortly after
                    // launch so the first tray click does not cold-start WKWebView on the main thread.
                    let delay = if launched_silently {
                        POPOVER_PREWARM_DELAY_SILENT_SECS
                    } else {
                        POPOVER_PREWARM_DELAY_SECS
                    };
                    let handle_warm = app.handle().clone();
                    let life_warm = final_life.clone();
                    let state_warm: AppHubState = (*app.state::<AppHubState>()).clone();
                    monitor_tokio_bg.spawn(async move {
                        tokio::time::sleep(Duration::from_secs(delay)).await;
                        let _ = commands::build_and_cache_snapshot(&state_warm).await;
                        let handle_main = handle_warm.clone();
                        let _ = handle_warm.run_on_main_thread(move || {
                            if handle_main.get_webview_window(POPOVER_LABEL).is_none() {
                                let _ = ensure_popover_window(&handle_main, &life_warm);
                            }
                        });
                    });
                }
            }

            // Event-driven background monitor: zero 900ms polling! Driven by `HubRuntime::subscribe_ui_updates()`,
            // only emits `hub-state-changed` when the popover is actually visible, and runs 2s tray breathing
            // ONLY when `TrayVisualState::Running` (P1-21, P3-05).
            let app_handle = app.handle().clone();
            let rt_events = Arc::clone(&monitor_rt);
            let life_events = final_life.clone();
            monitor_tokio_bg.spawn(async move {
                let mut ui_rx = rt_events.subscribe_ui_updates();
                let mut prev_tray = initial_state;
                let mut running_dim = false;
                let mut prev_sas_id: Option<String> = rt_events.pending_pair_view().map(|v| v.pair_id);
                let mut prev_th_ids: Vec<String> = rt_events
                    .list_pending_text_bindings()
                    .into_iter()
                    .map(|b| b.binding_id)
                    .collect();
                let mut last_emit = Instant::now() - Duration::from_secs(1);

                loop {
                    let breathe_dur = if prev_tray == TrayVisualState::Running {
                        Duration::from_secs(2)
                    } else {
                        Duration::from_secs(3600)
                    };

                    let triggered_by_breathe = tokio::select! {
                        res = ui_rx.recv() => {
                            match res {
                                Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => false,
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            }
                        }
                        _ = tokio::time::sleep(breathe_dur) => true,
                    };

                    let cur_tray = compute_tray_state(&rt_events);
                    let cur_is_zh = detect_is_zh(&rt_events.get_config().language);

                    if cur_tray != prev_tray {
                        running_dim = false;
                        if let Some(tray) = app_handle.tray_by_id(TRAY_ID) {
                            apply_tray_icon(&tray, cur_tray, running_dim, cur_is_zh);
                        }
                        prev_tray = cur_tray;
                    } else if triggered_by_breathe && cur_tray == TrayVisualState::Running {
                        running_dim = !running_dim;
                        if let Some(tray) = app_handle.tray_by_id(TRAY_ID) {
                            apply_tray_icon(&tray, cur_tray, running_dim, cur_is_zh);
                        }
                        continue;
                    }

                    let cur_sas_id = rt_events.pending_pair_view().map(|v| v.pair_id);
                    let cur_th_ids: Vec<String> = rt_events
                        .list_pending_text_bindings()
                        .into_iter()
                        .map(|b| b.binding_id)
                        .collect();

                    let new_sas = cur_sas_id.is_some() && cur_sas_id != prev_sas_id;
                    let new_th = cur_th_ids.iter().any(|id| !prev_th_ids.contains(id));
                    if new_sas || new_th {
                        show_popover(&app_handle, &life_events, None);
                    }
                    if rt_events.take_access_guide_request() {
                        ACCESS_GUIDE_OPEN.store(true, Ordering::SeqCst);
                        show_popover(&app_handle, &life_events, None);
                        let _ = app_handle.emit("hub-access-guide", ());
                    }

                    prev_sas_id = cur_sas_id;
                    prev_th_ids = cur_th_ids;

                    // Only emit `hub-state-changed` when popover exists and is visible, throttled >=250ms.
                    let visible = app_handle
                        .get_webview_window(POPOVER_LABEL)
                        .and_then(|w| w.is_visible().ok())
                        .unwrap_or(false);
                    if visible && (new_sas || new_th || last_emit.elapsed() >= Duration::from_millis(250)) {
                        last_emit = Instant::now();
                        let _ = app_handle.emit("hub-state-changed", ());
                    }
                }
            });

            // Passive 24h update check task (notify-only, never auto-installs; P1-22).
            let rt_upd = Arc::clone(&monitor_rt);
            let app_upd = app.handle().clone();
            monitor_tokio_bg.spawn(async move {
                tokio::time::sleep(Duration::from_secs(15)).await;
                loop {
                    let active_cnt = rt_upd
                        .list_sessions_summary()
                        .unwrap_or_default()
                        .iter()
                        .filter(|s| {
                            matches!(
                                s.status,
                                hub_proto::SessionStatus::Running
                                    | hub_proto::SessionStatus::AwaitingApproval
                                    | hub_proto::SessionStatus::AwaitingInput
                            )
                        })
                        .count();
                    let info = updater::check_for_updates(active_cnt).await;
                    let available = info.update_available;
                    *update_for_bg.write().unwrap() = Some(info);
                    if available {
                        let visible = app_upd
                            .get_webview_window(POPOVER_LABEL)
                            .and_then(|w| w.is_visible().ok())
                            .unwrap_or(false);
                        if visible {
                            let _ = app_upd.emit("hub-state-changed", ());
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(UPDATE_CHECK_INTERVAL_SECS)).await;
                }
            });

            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error building RD Agent Hub app");

    let mut log_guard_for_exit = _log_guard;
    #[cfg_attr(not(target_os = "macos"), allow(unused_variables))]
    app.run(move |handle, event| match event {
        #[cfg(target_os = "macos")]
        tauri::RunEvent::Reopen {
            has_visible_windows,
            ..
        } => {
            if !has_visible_windows {
                if let Ok(guard) = reopen_life_cb.lock()
                    && let Some(ref life) = *guard
                {
                    show_popover(handle, life, None);
                } else if let Some(win) = handle.get_webview_window(POPOVER_LABEL) {
                    reveal_popover(&win);
                }
            }
        }
        tauri::RunEvent::ExitRequested { api, code, .. } => {
            // Keep the menu-bar tray daemon alive when idle WebView teardown destroys the
            // popover window (`code == None`). Allow exit on explicit `app.exit(...)` (tray Quit)
            // or when running in Linux window-fallback mode without a system tray.
            if code.is_none() && !window_fallback_for_exit.load(Ordering::SeqCst) {
                api.prevent_exit();
            }
        }
        tauri::RunEvent::Exit => {
            tracing::info!("RD Agent Hub shutting down");
            if let Ok(mut guard) = mdns_for_exit.lock()
                && let Some(adv) = guard.take()
            {
                adv.stop();
            }
            if let Some(ipc) = ipc_handle.take() {
                monitor_tokio.block_on(ipc.shutdown());
            }
            if let Some(srv) = server_handle.take() {
                monitor_tokio.block_on(srv.shutdown());
            }
            monitor_tokio.block_on(hub_runtime.close_all_sessions());
            drop(log_guard_for_exit.take());
        }
        _ => {}
    });
}
