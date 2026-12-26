//! The strip beside System Settings that shows how to allow Accessibility on this version of macOS.
use hub_core::HubRuntime;
use std::ffi::{CString, c_char};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use tauri::{AppHandle, Emitter};

unsafe extern "C" {
    fn rd_access_mode() -> i32;
    fn rd_access_panel_show(
        texts: *const *const c_char,
        target: *const c_char,
        check: extern "C" fn() -> bool,
        done: extern "C" fn(bool),
    );
}

type Return = Box<dyn Fn(&AppHandle) + Send + Sync>;

static HUB: OnceLock<(AppHandle, Arc<HubRuntime>)> = OnceLock::new();
/// Brings the popover back; set once at start.
static RETURN: Mutex<Option<Return>> = Mutex::new(None);
/// The flow started in the popover, so it ends there.
static FROM_POPOVER: AtomicBool = AtomicBool::new(false);
/// Asked for control of Skydive only, not of every app.
static SKYDIVE: AtomicBool = AtomicBool::new(false);

/// Title and hint of the first step, title while the icon is dragged, title and hint of the second step.
fn steps(mode: i32, skydive: bool, zh: bool) -> [&'static str; 5] {
    match (mode, skydive, zh) {
        // The buttons are named as macOS 27.3 names them; its Chinese version has most of them in English.
        (2, false, true) => [
            "点列表底部的「＋」，选 RD Agent Hub",
            "没有直接列出它的话，就到「应用程序」里选",
            "",
            "点左边的 Override System Protections",
            "往下翻，把每一项的 OK 都点掉，再点 Allow，最后输入密码",
        ],
        (2, false, false) => [
            "Click + under the list and choose RD Agent Hub",
            "If it is not offered there, choose it in Applications",
            "",
            "Click Override System Protections on the left",
            "Scroll down, click OK beside every item, then Allow, and enter your password",
        ],
        (2, true, true) => [
            "点列表底部的「＋」，选 RD Agent Hub",
            "列表里已经有它的话，点它右边的 ⓘ",
            "",
            "点「选取App」，把 Skydive 拖进去",
            "它在隐藏文件夹里，搜不到。拖进选取窗口，再点「打开」",
        ],
        (2, true, false) => [
            "Click + under the list and choose RD Agent Hub",
            "If it is already listed, click the ⓘ beside it",
            "",
            "Click Choose Apps and drag Skydive in",
            "It is in a hidden folder and cannot be searched for. Drop it on the panel, then click Open",
        ],
        (1, _, true) => [
            "打开 RD Agent Hub 的开关",
            "在列表里找到它，打开右边的开关，再输入密码",
            "",
            "",
            "",
        ],
        (1, _, false) => [
            "Turn on the switch of RD Agent Hub",
            "Find it in the list, turn on its switch and enter your password",
            "",
            "",
            "",
        ],
        (_, _, true) => [
            "把 RD Agent Hub 拖进列表",
            "按住图标拖过去。已经在列表里的话，打开开关就行",
            "拖到列表里再松手",
            "用触控 ID 或密码确认",
            "确认后这里会自动显示已授权",
        ],
        (_, _, false) => [
            "Drag RD Agent Hub into the list",
            "Hold the icon and drag it over. If it is already listed, just turn on its switch",
            "Let go over the list",
            "Confirm with Touch ID or password",
            "This changes to Allowed by itself",
        ],
    }
}

fn done(mode: i32, skydive: bool, zh: bool) -> [&'static str; 3] {
    match (skydive, zh) {
        // macOS allows a single app only for a while at first; without the lasting choice a restart of the Hub ends it.
        (true, true) if mode == 2 => [
            "把 Skydive 改成 At Any Time",
            "现在已经能用，但不改的话，Hub 重开后要重新授权",
            "关闭",
        ],
        (true, false) if mode == 2 => [
            "Set Skydive to At Any Time",
            "It works now, but otherwise you must allow it again when the Hub restarts",
            "Close",
        ],
        (true, true) => ["已授权", "可以从手机给 Skydive 发指令了", "关闭"],
        (false, true) => ["已授权", "远程桌面会跟随输入框和光标", "关闭"],
        (true, false) => [
            "Allowed",
            "You can send instructions to Skydive now",
            "Close",
        ],
        (false, false) => [
            "Allowed",
            "Remote desktop follows the text field and caret now",
            "Close",
        ],
    }
}

pub(crate) fn on_return(show: impl Fn(&AppHandle) + Send + Sync + 'static) {
    *RETURN.lock().unwrap() = Some(Box::new(show));
}

extern "C" fn allowed() -> bool {
    HUB.get()
        .is_some_and(|(_, rt)| rt.accessibility_allowed(SKYDIVE.load(Ordering::SeqCst)))
}

extern "C" fn finished(granted: bool) {
    // Called by AppKit on the main thread; nothing may unwind into it.
    let _ = std::panic::catch_unwind(|| {
        let Some((app, _)) = HUB.get() else { return };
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
pub(crate) fn show(app: &AppHandle, rt: &Arc<HubRuntime>, skydive: bool, from_popover: bool) {
    let _ = HUB.set((app.clone(), Arc::clone(rt)));
    let zh = crate::detect_is_zh(&rt.get_config().language);
    let _ = app.run_on_main_thread(move || {
        SKYDIVE.store(skydive, Ordering::SeqCst);
        FROM_POPOVER.store(from_popover, Ordering::SeqCst);
        let mode = unsafe { rd_access_mode() };
        let words: Vec<CString> = steps(mode, skydive, zh)
            .iter()
            .chain(done(mode, skydive, zh).iter())
            .map(|s| CString::new(*s).unwrap_or_default())
            .collect();
        let texts: Vec<*const c_char> = words.iter().map(|s| s.as_ptr()).collect();
        // The strip copies the eight texts before this returns.
        let target = if skydive {
            hub_core::SKYDIVE_BUNDLE_ID.as_ptr()
        } else {
            std::ptr::null()
        };
        unsafe { rd_access_panel_show(texts.as_ptr(), target, allowed, finished) };
    });
}
