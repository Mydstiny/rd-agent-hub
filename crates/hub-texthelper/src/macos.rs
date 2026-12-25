use crate::geometry::{compute_desktop_rect, has_mixed_dpi_scales, map_point_rect_to_physical_px};
use crate::{
    AccessRequest, DisplayGeometry, FocusKind, PermissionState, RawFocusObservation,
    TextHelperBackend,
};
use hub_proto::{TextHelperInputKind, TextHelperRect};
use std::ffi::{CStr, c_char, c_void};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

type CFTypeRef = *const c_void;
type CFStringRef = *const c_void;
type CFDictionaryRef = *const c_void;
type CFBooleanRef = *const c_void;
type CFIndex = isize;
type CFHashCode = usize;
type AXUIElementRef = *const c_void;
type AXValueRef = *const c_void;
type AXError = i32;
type CGDirectDisplayID = u32;
type CGError = i32;
type PidT = i32;

const K_AX_ERROR_SUCCESS: AXError = 0;
const K_CG_ERROR_SUCCESS: CGError = 0;
const K_CF_STRING_ENCODING_UTF8: u32 = 0x0800_0100;
const K_AX_VALUE_CGPOINT: u32 = 1;
const K_AX_VALUE_CGSIZE: u32 = 2;
const K_AX_VALUE_CGRECT: u32 = 3;
const K_AX_VALUE_CFRANGE: u32 = 4;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct CGPoint {
    x: f64,
    y: f64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct CGSize {
    width: f64,
    height: f64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct CGRect {
    origin: CGPoint,
    size: CGSize,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
struct CFRange {
    location: CFIndex,
    length: CFIndex,
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFBooleanTrue: CFBooleanRef;
    static kCFTypeDictionaryKeyCallBacks: c_void;
    static kCFTypeDictionaryValueCallBacks: c_void;

    fn CFRelease(cf: CFTypeRef);
    fn CFHash(cf: CFTypeRef) -> CFHashCode;
    fn CFGetTypeID(cf: CFTypeRef) -> usize;
    fn CFStringGetTypeID() -> usize;
    fn CFBooleanGetTypeID() -> usize;
    fn CFBooleanGetValue(boolean: CFBooleanRef) -> u8;
    fn CFStringCreateWithBytes(
        alloc: CFTypeRef,
        bytes: *const u8,
        num_bytes: CFIndex,
        encoding: u32,
        is_external_representation: u8,
    ) -> CFStringRef;
    fn CFStringGetLength(the_string: CFStringRef) -> CFIndex;
    fn CFStringGetMaximumSizeForEncoding(length: CFIndex, encoding: u32) -> CFIndex;
    fn CFStringGetCString(
        the_string: CFStringRef,
        buffer: *mut u8,
        buffer_size: CFIndex,
        encoding: u32,
    ) -> u8;
    fn CFDictionaryCreate(
        allocator: CFTypeRef,
        keys: *const CFTypeRef,
        values: *const CFTypeRef,
        num_values: CFIndex,
        key_callbacks: *const c_void,
        value_callbacks: *const c_void,
    ) -> CFDictionaryRef;
    fn CFDictionaryGetValue(the_dict: CFDictionaryRef, key: CFTypeRef) -> CFTypeRef;
}

#[link(name = "ApplicationServices", kind = "framework")]
unsafe extern "C" {
    static kAXTrustedCheckOptionPrompt: CFStringRef;

    fn AXIsProcessTrusted() -> u8;
    fn AXIsProcessTrustedWithOptions(options: CFDictionaryRef) -> u8;
    fn AXUIElementCreateSystemWide() -> AXUIElementRef;
    fn AXUIElementCopyAttributeValue(
        element: AXUIElementRef,
        attribute: CFStringRef,
        value: *mut CFTypeRef,
    ) -> AXError;
    fn AXUIElementCopyParameterizedAttributeValue(
        element: AXUIElementRef,
        parameterized_attribute: CFStringRef,
        parameter: CFTypeRef,
        result: *mut CFTypeRef,
    ) -> AXError;
    fn AXUIElementIsAttributeSettable(
        element: AXUIElementRef,
        attribute: CFStringRef,
        settable: *mut u8,
    ) -> AXError;
    fn AXUIElementGetPid(element: AXUIElementRef, pid: *mut PidT) -> AXError;
    fn AXValueGetValue(value: AXValueRef, value_type: u32, value_ptr: *mut c_void) -> u8;
}

#[link(name = "CoreGraphics", kind = "framework")]
unsafe extern "C" {
    fn CGGetActiveDisplayList(
        max_displays: u32,
        active_displays: *mut CGDirectDisplayID,
        display_count: *mut u32,
    ) -> CGError;
    fn CGMainDisplayID() -> CGDirectDisplayID;
    fn CGDisplayBounds(display: CGDirectDisplayID) -> CGRect;
    fn CGDisplayPixelsWide(display: CGDirectDisplayID) -> usize;
    fn CGDisplayPixelsHigh(display: CGDirectDisplayID) -> usize;
    fn CGSessionCopyCurrentDictionary() -> CFDictionaryRef;
}

unsafe extern "C" {
    fn getuid() -> u32;
    fn proc_pidpath(pid: PidT, buffer: *mut c_void, buffersize: u32) -> i32;
}

/// RAII wrapper around any owned CoreFoundation object; calls `CFRelease` automatically on drop.
struct CfGuard(CFTypeRef);

impl CfGuard {
    fn new(ptr: CFTypeRef) -> Option<Self> {
        if ptr.is_null() { None } else { Some(Self(ptr)) }
    }

    fn as_ptr(&self) -> CFTypeRef {
        self.0
    }
}

impl Drop for CfGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { CFRelease(self.0) };
        }
    }
}

fn cf_str(s: &str) -> Option<CfGuard> {
    let ptr = unsafe {
        CFStringCreateWithBytes(
            ptr::null(),
            s.as_ptr(),
            s.len() as CFIndex,
            K_CF_STRING_ENCODING_UTF8,
            0,
        )
    };
    CfGuard::new(ptr)
}

fn cf_string_to_rust(cf: CFTypeRef) -> Option<String> {
    if cf.is_null() {
        return None;
    }
    unsafe {
        if CFGetTypeID(cf) != CFStringGetTypeID() {
            return None;
        }
        let len = CFStringGetLength(cf);
        let max_bytes = CFStringGetMaximumSizeForEncoding(len, K_CF_STRING_ENCODING_UTF8) + 1;
        if max_bytes <= 0 || max_bytes > 4096 {
            return None;
        }
        let mut buf = vec![0u8; max_bytes as usize];
        if CFStringGetCString(cf, buf.as_mut_ptr(), max_bytes, K_CF_STRING_ENCODING_UTF8) == 0 {
            return None;
        }
        let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        String::from_utf8(buf[..nul].to_vec()).ok()
    }
}

fn cf_bool_to_rust(cf: CFTypeRef) -> Option<bool> {
    if cf.is_null() {
        return None;
    }
    unsafe {
        if CFGetTypeID(cf) != CFBooleanGetTypeID() {
            return None;
        }
        Some(CFBooleanGetValue(cf) != 0)
    }
}

fn copy_ax_attr(el: AXUIElementRef, attr_name: &str) -> Option<CfGuard> {
    let key = cf_str(attr_name)?;
    let mut out: CFTypeRef = ptr::null();
    let err = unsafe { AXUIElementCopyAttributeValue(el, key.as_ptr(), &mut out) };
    if err != K_AX_ERROR_SUCCESS {
        return None;
    }
    CfGuard::new(out)
}

fn is_ax_attr_settable(el: AXUIElementRef, attr_name: &str) -> Option<bool> {
    let key = cf_str(attr_name)?;
    let mut settable: u8 = 0;
    let err = unsafe { AXUIElementIsAttributeSettable(el, key.as_ptr(), &mut settable) };
    if err != K_AX_ERROR_SUCCESS {
        return None;
    }
    Some(settable != 0)
}

fn is_screen_locked() -> bool {
    let Some(dict) = CfGuard::new(unsafe { CGSessionCopyCurrentDictionary() }) else {
        return false;
    };
    if let Some(key) = cf_str("CGSSessionScreenIsLocked") {
        let val = unsafe { CFDictionaryGetValue(dict.as_ptr(), key.as_ptr()) };
        if cf_bool_to_rust(val).unwrap_or(false) {
            return true;
        }
    }
    if let Some(key) = cf_str("kCGSSessionOnConsoleKey") {
        let val = unsafe { CFDictionaryGetValue(dict.as_ptr(), key.as_ptr()) };
        if cf_bool_to_rust(val) == Some(false) {
            return true;
        }
    }
    false
}

/// Returns `true` when the given macOS executable path or bundle identifier belongs to
/// `com.apple.loginwindow` or the macOS lock/screensaver engine (`P1-19`).
pub(crate) fn is_loginwindow_bundle_or_path(ident: &str) -> bool {
    let lower = ident.to_ascii_lowercase();
    lower.contains("com.apple.loginwindow")
        || lower.contains("loginwindow.app")
        || lower.contains("screensaverengine.app")
        || lower.ends_with("/loginwindow")
}

fn process_path_for_pid(pid: PidT) -> Option<String> {
    if pid <= 0 {
        return None;
    }
    let mut buf = vec![0u8; 4096];
    let len = unsafe { proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if len <= 0 {
        return None;
    }
    let end = (len as usize).min(buf.len());
    let nul = buf[..end].iter().position(|&b| b == 0).unwrap_or(end);
    String::from_utf8(buf[..nul].to_vec()).ok()
}

fn is_pid_loginwindow(pid: PidT) -> bool {
    process_path_for_pid(pid).is_some_and(|p| is_loginwindow_bundle_or_path(&p))
}

/// macOS 27.3 lets the user allow single apps, and `AXIsProcessTrusted` is then true as soon as any one is. Its two new
/// constants are looked up at run time, because the Hub also runs on systems without them.
fn per_app_constants() -> Option<(CFTypeRef, CFTypeRef)> {
    unsafe extern "C" {
        fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    }
    const RTLD_DEFAULT: isize = -2;
    let constant = |name: &CStr| unsafe {
        let at = dlsym(RTLD_DEFAULT as *mut c_void, name.as_ptr()).cast::<CFTypeRef>();
        (!at.is_null()).then(|| *at).filter(|v| !v.is_null())
    };
    Some((
        constant(c"kAXTrustedCheckOptionTargetBundleIdentifier")?,
        constant(c"kAXTrustedCheckTargetAllApplications")?,
    ))
}

fn trusted_with(options: &[(CFTypeRef, CFTypeRef)]) -> bool {
    let keys: Vec<CFTypeRef> = options.iter().map(|o| o.0).collect();
    let vals: Vec<CFTypeRef> = options.iter().map(|o| o.1).collect();
    unsafe {
        let made = CFDictionaryCreate(
            ptr::null(),
            keys.as_ptr(),
            vals.as_ptr(),
            keys.len() as _,
            &kCFTypeDictionaryKeyCallBacks,
            &kCFTypeDictionaryValueCallBacks,
        );
        match CfGuard::new(made) {
            Some(guard) => AXIsProcessTrustedWithOptions(guard.as_ptr()) != 0,
            None => AXIsProcessTrusted() != 0,
        }
    }
}

/// Whether macOS lets this process use Accessibility: with every app, or with `app` (a bundle id) only.
/// With `prompt` the system may ask the user; without it this is passive and never shows UI.
fn trusted(app: Option<&str>, prompt: bool) -> bool {
    let mut options: Vec<(CFTypeRef, CFTypeRef)> = Vec::new();
    if prompt {
        options.push(unsafe {
            (
                kAXTrustedCheckOptionPrompt as CFTypeRef,
                kCFBooleanTrue as CFTypeRef,
            )
        });
    }
    let named = app.and_then(cf_str);
    if let Some((key, every_app)) = per_app_constants() {
        let target = named
            .as_ref()
            .map_or(every_app, |n| n.as_ptr() as CFTypeRef);
        options.push((key, target));
    }
    if options.is_empty() {
        return unsafe { AXIsProcessTrusted() != 0 };
    }
    trusted_with(&options)
}

/// Checks trust for every app, as following the text cursor needs.
pub fn is_accessibility_trusted(prompt: bool) -> bool {
    trusted(None, prompt)
}

pub fn is_accessibility_trusted_for(app: &str) -> bool {
    trusted(Some(app), false)
}

/// The app's own bundle id, as in `tauri.conf.json`; the reset below never touches another app's entry.
const BUNDLE_ID: &str = "com.remotedesktop.agenthub";

pub fn request_accessibility(app: Option<&str>, new_build: bool) -> Result<AccessRequest, String> {
    static ASKED: AtomicBool = AtomicBool::new(false);
    if trusted(app, false) {
        return Ok(AccessRequest::Granted);
    }
    let any = unsafe { AXIsProcessTrusted() } != 0;
    // An entry of an earlier build is void. One made since is the user's work, even when it allows nothing yet.
    if new_build && !any {
        let _ = std::process::Command::new("/usr/bin/tccutil")
            .args(["reset", "Accessibility", BUNDLE_ID])
            .output();
    }
    let per_app = per_app_constants().is_some();
    if per_app {
        // Lists this app under 「Recently Requested」. Once the user has let it control some app, the system asks
        // about another one by itself; before that it stays silent, and the app has to be added in the settings.
        trusted(app, true);
        if app.is_some() && any && !ASKED.swap(true, Ordering::SeqCst) {
            return Ok(AccessRequest::Asked);
        }
    }
    open_accessibility_settings()?;
    Ok(AccessRequest::Settings)
}

/// Opens macOS System Settings -> Privacy & Security -> Accessibility.
pub fn open_accessibility_settings() -> Result<(), String> {
    let status = std::process::Command::new("/usr/bin/open")
        .arg("x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility")
        .status()
        .map_err(|e| format!("failed to launch System Settings: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("open exited with status {status}"))
    }
}

fn query_active_displays() -> Vec<DisplayGeometry> {
    let mut ids = [0u32; 32];
    let mut count: u32 = 0;
    let err = unsafe { CGGetActiveDisplayList(32, ids.as_mut_ptr(), &mut count) };
    if err != K_CG_ERROR_SUCCESS || count == 0 {
        return Vec::new();
    }
    let main_id = unsafe { CGMainDisplayID() };
    let mut out = Vec::with_capacity(count as usize);

    for (idx, &cg_id) in ids[..count as usize].iter().enumerate() {
        let bounds = unsafe { CGDisplayBounds(cg_id) };
        let px_w = unsafe { CGDisplayPixelsWide(cg_id) } as u32;
        let px_h = unsafe { CGDisplayPixelsHigh(cg_id) } as u32;
        if bounds.size.width <= 0.0 || bounds.size.height <= 0.0 || px_w == 0 || px_h == 0 {
            continue;
        }
        let scale_x = f64::from(px_w) / bounds.size.width;
        let scale_y = f64::from(px_h) / bounds.size.height;
        let bounds_pt = TextHelperRect {
            x: bounds.origin.x,
            y: bounds.origin.y,
            width: bounds.size.width,
            height: bounds.size.height,
        };
        let physical_frame = TextHelperRect {
            x: bounds.origin.x * scale_x,
            y: bounds.origin.y * scale_y,
            width: f64::from(px_w),
            height: f64::from(px_h),
        };
        let is_main = cg_id == main_id;
        let label = if is_main {
            format!("Main Display ({px_w}×{px_h})")
        } else {
            format!("Display {} ({px_w}×{px_h})", idx + 1)
        };
        out.push(DisplayGeometry {
            display_id: idx as u32,
            label,
            bounds_pt,
            pixels_width: px_w,
            pixels_height: px_h,
            scale_x,
            scale_y,
            physical_frame,
            is_main,
        });
    }
    out
}

/// Native macOS Accessibility + CoreGraphics TextHelper backend.
/// PRIVACY INVARIANT: Never reads `kAXValueAttribute`, selected text, labels, or window titles.
#[derive(Debug, Default)]
pub struct MacOsTextHelperBackend;

impl TextHelperBackend for MacOsTextHelperBackend {
    fn permission_state(&self) -> PermissionState {
        if is_accessibility_trusted(false) {
            PermissionState::Granted
        } else {
            PermissionState::Denied
        }
    }

    fn desktop_id(&self) -> String {
        format!("macos:console:{}", unsafe { getuid() })
    }

    fn active_displays(&self) -> Vec<DisplayGeometry> {
        query_active_displays()
    }

    fn observe_focus(&self) -> RawFocusObservation {
        let desktop_id = self.desktop_id();
        if !is_accessibility_trusted(false) {
            return RawFocusObservation::unavailable(desktop_id, "denied");
        }
        if is_screen_locked() {
            return RawFocusObservation::unavailable(desktop_id, "screen_locked");
        }

        let displays = query_active_displays();
        if has_mixed_dpi_scales(&displays) {
            return RawFocusObservation::unavailable(desktop_id, "unsupported");
        }
        let Some(desktop_rect) = compute_desktop_rect(&displays) else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };
        let capture_rects: Vec<TextHelperRect> =
            displays.iter().map(|d| d.physical_frame).collect();

        let Some(sys_wide) = CfGuard::new(unsafe { AXUIElementCreateSystemWide() }) else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };

        // Focused application PID (used to verify frontmost app and detect com.apple.loginwindow)
        let front_pid = copy_ax_attr(sys_wide.as_ptr(), "AXFocusedApplication").and_then(|app| {
            let mut pid: PidT = 0;
            let err = unsafe { AXUIElementGetPid(app.as_ptr(), &mut pid) };
            if err == K_AX_ERROR_SUCCESS && pid > 0 {
                Some(pid)
            } else {
                None
            }
        });
        if front_pid.is_some_and(is_pid_loginwindow) {
            return RawFocusObservation::unavailable(desktop_id, "screen_locked");
        }

        let Some(focused) = copy_ax_attr(sys_wide.as_ptr(), "AXFocusedUIElement") else {
            return RawFocusObservation {
                available: true,
                reason: None,
                desktop_id,
                rdp_session_id: None,
                display_id: None,
                capture_rects,
                desktop_rect,
                focus_kind: FocusKind::NonText,
                raw_focus_token: None,
                editable: false,
                read_only: true,
                enabled: false,
                visible: false,
                input_kind: TextHelperInputKind::Text,
                control_rect_px: None,
                caret_rect_px: None,
            };
        };

        let mut el_pid: PidT = 0;
        let pid_err = unsafe { AXUIElementGetPid(focused.as_ptr(), &mut el_pid) };
        if pid_err != K_AX_ERROR_SUCCESS || el_pid <= 0 {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        }
        if is_pid_loginwindow(el_pid) {
            return RawFocusObservation::unavailable(desktop_id, "screen_locked");
        }
        if let Some(fpid) = front_pid
            && fpid != el_pid
        {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        }

        let role = copy_ax_attr(focused.as_ptr(), "AXRole")
            .and_then(|v| cf_string_to_rust(v.as_ptr()))
            .unwrap_or_default();
        let subrole = copy_ax_attr(focused.as_ptr(), "AXSubrole")
            .and_then(|v| cf_string_to_rust(v.as_ptr()))
            .unwrap_or_default();

        let input_kind = if subrole == "AXSecureTextField" {
            TextHelperInputKind::Password
        } else {
            TextHelperInputKind::Text
        };

        // Classify role & check editability strictly via AXUIElementIsAttributeSettable("AXValue")
        // — NEVER read the actual value!
        let (focus_kind, editable, read_only) = match role.as_str() {
            "AXTextField" | "AXTextArea" | "AXSearchField" | "AXComboBox" => {
                match is_ax_attr_settable(focused.as_ptr(), "AXValue") {
                    Some(true) => (FocusKind::Editable, true, false),
                    Some(false) => (FocusKind::ReadOnly, false, true),
                    None => return RawFocusObservation::unavailable(desktop_id, "unavailable"),
                }
            }
            "AXButton" | "AXCheckBox" | "AXRadioButton" | "AXMenuItem" | "AXLink"
            | "AXTabGroup" | "AXToolbar" | "AXWindow" | "AXScrollArea" => {
                (FocusKind::NonText, false, true)
            }
            _ => (FocusKind::Unknown, false, true),
        };

        let enabled = copy_ax_attr(focused.as_ptr(), "AXEnabled")
            .and_then(|v| cf_bool_to_rust(v.as_ptr()))
            .unwrap_or(false);

        let cf_hash = unsafe { CFHash(focused.as_ptr()) };
        let raw_focus_token = Some(format!("{el_pid}:{cf_hash:x}:{role}"));

        // Control rect: AXPosition + AXSize (in screen points) -> physical pixels
        let control_rect_px = read_ax_control_rect(focused.as_ptr())
            .and_then(|pt| map_point_rect_to_physical_px(pt, &displays));

        // Caret rect: only when AXSelectedTextRange has length == 0, via AXBoundsForRange
        let caret_rect_px = read_ax_caret_rect(focused.as_ptr())
            .and_then(|pt| map_point_rect_to_physical_px(pt, &displays));

        RawFocusObservation {
            available: true,
            reason: None,
            desktop_id,
            rdp_session_id: None,
            display_id: None,
            capture_rects,
            desktop_rect,
            focus_kind,
            raw_focus_token,
            editable,
            read_only,
            enabled,
            visible: true,
            input_kind,
            control_rect_px,
            caret_rect_px,
        }
    }
}

fn read_ax_control_rect(el: AXUIElementRef) -> Option<TextHelperRect> {
    let pos_val = copy_ax_attr(el, "AXPosition")?;
    let size_val = copy_ax_attr(el, "AXSize")?;

    let mut pos = CGPoint::default();
    let mut size = CGSize::default();
    let pos_ok = unsafe {
        AXValueGetValue(
            pos_val.as_ptr(),
            K_AX_VALUE_CGPOINT,
            ptr::addr_of_mut!(pos).cast(),
        ) != 0
    };
    let size_ok = unsafe {
        AXValueGetValue(
            size_val.as_ptr(),
            K_AX_VALUE_CGSIZE,
            ptr::addr_of_mut!(size).cast(),
        ) != 0
    };
    if !pos_ok || !size_ok {
        return None;
    }
    Some(TextHelperRect {
        x: pos.x,
        y: pos.y,
        width: size.width,
        height: size.height,
    })
}

fn read_ax_caret_rect(el: AXUIElementRef) -> Option<TextHelperRect> {
    let range_val = copy_ax_attr(el, "AXSelectedTextRange")?;
    let mut range = CFRange::default();
    let ok = unsafe {
        AXValueGetValue(
            range_val.as_ptr(),
            K_AX_VALUE_CFRANGE,
            ptr::addr_of_mut!(range).cast(),
        ) != 0
    };
    if !ok || range.length != 0 {
        return None;
    }

    let param_key = cf_str("AXBoundsForRange")?;
    let mut out: CFTypeRef = ptr::null();
    let err = unsafe {
        AXUIElementCopyParameterizedAttributeValue(
            el,
            param_key.as_ptr(),
            range_val.as_ptr(),
            &mut out,
        )
    };
    if err != K_AX_ERROR_SUCCESS {
        return None;
    }
    let bounds_val = CfGuard::new(out)?;
    let mut rect = CGRect::default();
    let rect_ok = unsafe {
        AXValueGetValue(
            bounds_val.as_ptr(),
            K_AX_VALUE_CGRECT,
            ptr::addr_of_mut!(rect).cast(),
        ) != 0
    };
    if !rect_ok {
        return None;
    }
    Some(TextHelperRect {
        x: rect.origin.x,
        y: rect.origin.y,
        width: rect.size.width,
        height: rect.size.height,
    })
}
