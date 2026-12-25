//! The strip beside System Settings from which the user drags the Hub into the Accessibility list.
use std::ffi::{CString, c_char};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use tauri::{AppHandle, Emitter};

unsafe extern "C" {
    fn rd_access_panel_show(texts: *const *const c_char, done: extern "C" fn(bool));
}

type Return = Box<dyn Fn(&AppHandle) + Send + Sync>;

static APP: OnceLock<AppHandle> = OnceLock::new();
/// Brings the popover back; set once at start.
static RETURN: Mutex<Option<Return>> = Mutex::new(None);
/// The flow started in the popover, so it ends there.
static FROM_POPOVER: AtomicBool = AtomicBool::new(false);

const ZH: [&str; 8] = [
    "把 RD Agent Hub 拖进列表",
    "按住图标拖过去。已经在列表里的话，打开开关就行",
    "拖到列表里再松手",
    "用触控 ID 或密码确认",
    "确认后这里会自动显示已授权",
    "辅助功能已授权",
    "远程桌面和 Skydive 可以用了",
    "关闭",
];
const EN: [&str; 8] = [
    "Drag RD Agent Hub into the list",
    "Hold the icon and drag it over. If it is already listed, just turn on its switch",
    "Let go over the list",
    "Confirm with Touch ID or password",
    "This changes to Allowed by itself",
    "Accessibility allowed",
    "Remote desktop and Skydive can use it now",
    "Close",
];

pub(crate) fn on_return(show: impl Fn(&AppHandle) + Send + Sync + 'static) {
    *RETURN.lock().unwrap() = Some(Box::new(show));
}

extern "C" fn finished(granted: bool) {
    // Called by AppKit on the main thread; nothing may unwind into it.
    let _ = std::panic::catch_unwind(|| {
        let Some(app) = APP.get() else { return };
        let _ = app.emit("hub-state-changed", ());
        if granted
            && FROM_POPOVER.swap(false, Ordering::SeqCst)
            && let Some(show) = RETURN.lock().unwrap().as_ref()
        {
            show(app);
        }
    });
}

/// Shows the strip once System Settings is on screen. It leaves by itself when the permission is there or
/// Settings is closed.
pub(crate) fn show(app: &AppHandle, zh: bool, from_popover: bool) {
    let _ = APP.set(app.clone());
    FROM_POPOVER.store(from_popover, Ordering::SeqCst);
    let _ = app.run_on_main_thread(move || {
        let words: Vec<CString> = if zh { ZH } else { EN }
            .iter()
            .map(|s| CString::new(*s).unwrap_or_default())
            .collect();
        let texts: Vec<*const c_char> = words.iter().map(|s| s.as_ptr()).collect();
        // The strip copies the eight texts before this returns.
        unsafe { rd_access_panel_show(texts.as_ptr(), finished) };
    });
}
