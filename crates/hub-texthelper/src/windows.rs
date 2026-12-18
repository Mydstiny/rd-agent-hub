//! Native Windows UI Automation (UIA) TextHelper backend (appendix-a Part B B6, P1-19).
//!
//! PRIVACY INVARIANT: Reads ONLY control type, enabled, offscreen, password flag,
//! bounding/caret rectangles, `ValuePattern.CurrentIsReadOnly`, and `TextPattern`
//! selection caret bounding rectangle / read-only attribute.
//! NEVER reads `ValuePattern.CurrentValue`, `TextPattern.GetText`, labels, or window titles.

use crate::geometry::compute_desktop_rect;
use crate::{DisplayGeometry, FocusKind, PermissionState, RawFocusObservation, TextHelperBackend};
use hub_proto::{TextHelperInputKind, TextHelperRect};
use std::ffi::c_void;
use std::ptr;
use windows::Win32::Foundation::{HANDLE, HWND, LPARAM, RECT, TRUE};
use windows::Win32::Graphics::Gdi::{
    EnumDisplayMonitors, GetMonitorInfoW, HDC, HMONITOR, MONITORINFO, MONITORINFOEXW,
};
use windows::Win32::System::Com::{
    CLSCTX_INPROC_SERVER, COINIT_APARTMENTTHREADED, CoCreateInstance, CoInitializeEx,
    CoUninitialize,
};
use windows::Win32::System::Ole::{
    SafeArrayAccessData, SafeArrayDestroy, SafeArrayGetLBound, SafeArrayGetUBound,
    SafeArrayUnaccessData,
};
use windows::Win32::System::StationsAndDesktops::{
    CloseDesktop, DESKTOP_ACCESS_FLAGS, DESKTOP_CONTROL_FLAGS, GetThreadDesktop,
    GetUserObjectInformationW, HDESK, OpenInputDesktop, UOI_NAME,
};
// In `windows` 0.62 this one lives with the Remote Desktop APIs, not with Threading.
use windows::Win32::System::RemoteDesktop::ProcessIdToSessionId;
use windows::Win32::System::Threading::{GetCurrentProcessId, GetCurrentThreadId};
use windows::Win32::System::Variant::VT_BOOL;
use windows::Win32::UI::Accessibility::{
    CUIAutomation, IUIAutomation, IUIAutomationElement, IUIAutomationTextPattern,
    IUIAutomationValuePattern, UIA_ButtonControlTypeId, UIA_CheckBoxControlTypeId,
    UIA_ComboBoxControlTypeId, UIA_DocumentControlTypeId, UIA_EditControlTypeId,
    UIA_HyperlinkControlTypeId, UIA_IsReadOnlyAttributeId, UIA_ListItemControlTypeId,
    UIA_MenuItemControlTypeId, UIA_RadioButtonControlTypeId, UIA_TabItemControlTypeId,
    UIA_TextPatternId, UIA_TreeItemControlTypeId, UIA_ValuePatternId,
};
use windows::Win32::UI::HiDpi::{
    AreDpiAwarenessContextsEqual, DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2,
    GetThreadDpiAwarenessContext, SetThreadDpiAwarenessContext,
};
use windows::Win32::UI::WindowsAndMessaging::{GetForegroundWindow, MONITORINFOF_PRIMARY};
use windows::core::BOOL;
use windows::core::Interface;

const DESKTOP_READOBJECTS: u32 = 0x0001;

struct ComApartmentGuard {
    should_uninit: bool,
}

impl ComApartmentGuard {
    fn enter() -> Option<Self> {
        let hr = unsafe { CoInitializeEx(None, COINIT_APARTMENTTHREADED) };
        if hr.is_ok() {
            Some(Self {
                should_uninit: true,
            })
        } else if hr.0 as u32 == 0x8001_0106 {
            // RPC_E_CHANGED_MODE: thread already initialized COM in another apartment.
            Some(Self {
                should_uninit: false,
            })
        } else {
            None
        }
    }
}

impl Drop for ComApartmentGuard {
    fn drop(&mut self) {
        if self.should_uninit {
            unsafe { CoUninitialize() };
        }
    }
}

fn current_session_id() -> u32 {
    let mut sid: u32 = 0;
    let pid = unsafe { GetCurrentProcessId() };
    let _ = unsafe { ProcessIdToSessionId(pid, &mut sid) };
    sid
}

fn desktop_name(hdesk: HDESK) -> Option<String> {
    if hdesk.is_invalid() {
        return None;
    }
    let mut buf = [0u16; 256];
    let mut needed: u32 = 0;
    let ok = unsafe {
        GetUserObjectInformationW(
            HANDLE(hdesk.0),
            UOI_NAME,
            Some(buf.as_mut_ptr().cast::<c_void>()),
            (buf.len() * std::mem::size_of::<u16>()) as u32,
            Some(&mut needed),
        )
    };
    if ok.is_err() {
        return None;
    }
    let nul = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    let name = String::from_utf16_lossy(&buf[..nul]);
    if name.is_empty() { None } else { Some(name) }
}

fn current_thread_desktop_name() -> String {
    let tid = unsafe { GetCurrentThreadId() };
    unsafe { GetThreadDesktop(tid) }
        .ok()
        .and_then(desktop_name)
        .unwrap_or_else(|| "Default".to_string())
}

fn is_input_desktop_locked(expected_name: &str) -> bool {
    let Ok(input_desk) = (unsafe {
        OpenInputDesktop(
            DESKTOP_CONTROL_FLAGS(0),
            false,
            DESKTOP_ACCESS_FLAGS(DESKTOP_READOBJECTS),
        )
    }) else {
        return true;
    };
    let name = desktop_name(input_desk);
    let _ = unsafe { CloseDesktop(input_desk) };
    match name {
        Some(n) => !n.eq_ignore_ascii_case(expected_name),
        None => true,
    }
}

fn ensure_per_monitor_dpi_v2() -> bool {
    unsafe {
        let _ = SetThreadDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2);
        let cur = GetThreadDpiAwarenessContext();
        AreDpiAwarenessContextsEqual(cur, DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2).as_bool()
    }
}

unsafe extern "system" fn monitor_enum_cb(
    hmon: HMONITOR,
    _hdc: HDC,
    _rc: *mut RECT,
    lparam: LPARAM,
) -> BOOL {
    let out = unsafe { &mut *(lparam.0 as *mut Vec<DisplayGeometry>) };
    if out.len() >= 32 {
        return BOOL(0);
    }
    let mut info = MONITORINFOEXW {
        monitorInfo: MONITORINFO {
            cbSize: std::mem::size_of::<MONITORINFOEXW>() as u32,
            ..Default::default()
        },
        ..Default::default()
    };
    let ok = unsafe { GetMonitorInfoW(hmon, ptr::addr_of_mut!(info).cast::<MONITORINFO>()) };
    if ok.as_bool() {
        let rc = info.monitorInfo.rcMonitor;
        let width = (rc.right - rc.left).max(0) as u32;
        let height = (rc.bottom - rc.top).max(0) as u32;
        if width > 0 && height > 0 {
            let idx = out.len() as u32;
            let is_main = (info.monitorInfo.dwFlags & MONITORINFOF_PRIMARY) != 0;
            let physical_frame = TextHelperRect {
                x: f64::from(rc.left),
                y: f64::from(rc.top),
                width: f64::from(width),
                height: f64::from(height),
            };
            let label = if is_main {
                format!("Main Display ({width}×{height})")
            } else {
                format!("Display {} ({width}×{height})", idx + 1)
            };
            out.push(DisplayGeometry {
                display_id: idx,
                label,
                bounds_pt: physical_frame,
                pixels_width: width,
                pixels_height: height,
                scale_x: 1.0,
                scale_y: 1.0,
                physical_frame,
                is_main,
            });
        }
    }
    TRUE
}

fn query_active_displays() -> Vec<DisplayGeometry> {
    let mut displays: Vec<DisplayGeometry> = Vec::new();
    let lparam = LPARAM(ptr::addr_of_mut!(displays) as isize);
    let _ = unsafe { EnumDisplayMonitors(None, None, Some(monitor_enum_cb), lparam) };
    displays
}

fn rect_to_helper(rc: RECT) -> Option<TextHelperRect> {
    let w = f64::from(rc.right - rc.left);
    let h = f64::from(rc.bottom - rc.top);
    if w < 0.0 || h <= 0.0 {
        return None;
    }
    Some(TextHelperRect {
        x: f64::from(rc.left),
        y: f64::from(rc.top),
        width: w,
        height: h,
    })
}

fn belongs_to_foreground(uia: &IUIAutomation, el: &IUIAutomationElement, fg_hwnd: HWND) -> bool {
    if fg_hwnd.0.is_null() {
        return false;
    }
    if let Ok(hwnd) = unsafe { el.CurrentNativeWindowHandle() }
        && hwnd == fg_hwnd
    {
        return true;
    }
    let Ok(walker) = (unsafe { uia.ControlViewWalker() }) else {
        return false;
    };
    let mut cur = el.clone();
    for _ in 0..16 {
        let Ok(parent) = (unsafe { walker.GetParentElement(&cur) }) else {
            break;
        };
        if let Ok(hwnd) = unsafe { parent.CurrentNativeWindowHandle() }
            && hwnd == fg_hwnd
        {
            return true;
        }
        cur = parent;
    }
    false
}

fn read_runtime_id_token(el: &IUIAutomationElement) -> Option<String> {
    let sa = unsafe { el.GetRuntimeId() }.ok()?;
    if sa.is_null() {
        return None;
    }
    let result = (|| -> Option<String> {
        let lb = unsafe { SafeArrayGetLBound(sa, 1) }.ok()?;
        let ub = unsafe { SafeArrayGetUBound(sa, 1) }.ok()?;
        if ub < lb {
            return None;
        }
        let len = (ub - lb + 1).min(32) as usize;
        let mut raw_ptr: *mut c_void = ptr::null_mut();
        unsafe { SafeArrayAccessData(sa, &mut raw_ptr) }.ok()?;
        let parts = if raw_ptr.is_null() {
            None
        } else {
            let slice = unsafe { std::slice::from_raw_parts(raw_ptr.cast::<i32>(), len) };
            Some(
                slice
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join("."),
            )
        };
        let _ = unsafe { SafeArrayUnaccessData(sa) };
        parts
    })();
    let _ = unsafe { SafeArrayDestroy(sa) };
    result
}

fn read_uia_caret_and_readonly(
    el: &IUIAutomationElement,
) -> (Option<TextHelperRect>, Option<bool>) {
    // 1. Check ValuePattern.CurrentIsReadOnly ONLY — NEVER call CurrentValue!
    let mut is_ro: Option<bool> = None;
    if let Ok(unk) = unsafe { el.GetCurrentPattern(UIA_ValuePatternId) }
        && let Ok(vp) = unk.cast::<IUIAutomationValuePattern>()
        && let Ok(ro) = unsafe { vp.CurrentIsReadOnly() }
    {
        is_ro = Some(ro.as_bool());
    }

    // 2. Check TextPattern selection degenerate caret rect & IsReadOnly attribute — NEVER call GetText!
    let mut caret_rect: Option<TextHelperRect> = None;
    if let Ok(unk) = unsafe { el.GetCurrentPattern(UIA_TextPatternId) }
        && let Ok(tp) = unk.cast::<IUIAutomationTextPattern>()
        && let Ok(ranges) = unsafe { tp.GetSelection() }
        && let Ok(len) = unsafe { ranges.Length() }
        && len > 0
        && let Ok(range) = unsafe { ranges.GetElement(0) }
    {
        if is_ro.is_none()
            && let Ok(var) = unsafe { range.GetAttributeValue(UIA_IsReadOnlyAttributeId) }
            && unsafe { var.Anonymous.Anonymous.vt } == VT_BOOL
        {
            is_ro = Some(unsafe { var.Anonymous.Anonymous.Anonymous.boolVal.as_bool() });
        }

        if let Ok(sa) = unsafe { range.GetBoundingRectangles() }
            && !sa.is_null()
        {
            if let (Ok(lb), Ok(ub)) = (unsafe { SafeArrayGetLBound(sa, 1) }, unsafe {
                SafeArrayGetUBound(sa, 1)
            }) && ub - lb + 1 >= 4
            {
                let mut raw_ptr: *mut c_void = ptr::null_mut();
                if unsafe { SafeArrayAccessData(sa, &mut raw_ptr) }.is_ok() {
                    if !raw_ptr.is_null() {
                        let vals = unsafe { std::slice::from_raw_parts(raw_ptr.cast::<f64>(), 4) };
                        let (x, y, w, h) = (vals[0], vals[1], vals[2], vals[3]);
                        if x.is_finite()
                            && y.is_finite()
                            && w.is_finite()
                            && h.is_finite()
                            && w >= 0.0
                            && h > 0.0
                        {
                            caret_rect = Some(TextHelperRect {
                                x,
                                y,
                                width: w,
                                height: h,
                            });
                        }
                    }
                    let _ = unsafe { SafeArrayUnaccessData(sa) };
                }
            }
            let _ = unsafe { SafeArrayDestroy(sa) };
        }
    }

    (caret_rect, is_ro)
}

#[derive(Debug, Default)]
pub struct WindowsTextHelperBackend;

impl TextHelperBackend for WindowsTextHelperBackend {
    fn permission_state(&self) -> PermissionState {
        PermissionState::Granted
    }

    fn desktop_id(&self) -> String {
        let sid = current_session_id();
        let desk = current_thread_desktop_name();
        format!("windows:{sid}:{desk}")
    }

    fn active_displays(&self) -> Vec<DisplayGeometry> {
        let _ = ensure_per_monitor_dpi_v2();
        query_active_displays()
    }

    fn observe_focus(&self) -> RawFocusObservation {
        let sid = current_session_id();
        let desk_name = current_thread_desktop_name();
        let desktop_id = format!("windows:{sid}:{desk_name}");

        if !ensure_per_monitor_dpi_v2() {
            return RawFocusObservation::unavailable(desktop_id, "unsupported");
        }
        if is_input_desktop_locked(&desk_name) {
            return RawFocusObservation::unavailable(desktop_id, "locked");
        }

        let displays = query_active_displays();
        let Some(desktop_rect) = compute_desktop_rect(&displays) else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };
        let capture_rects: Vec<TextHelperRect> =
            displays.iter().map(|d| d.physical_frame).collect();

        let Some(_com) = ComApartmentGuard::enter() else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };
        let Ok(uia): Result<IUIAutomation, _> =
            (unsafe { CoCreateInstance(&CUIAutomation, None, CLSCTX_INPROC_SERVER) })
        else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };

        let Ok(focused) = (unsafe { uia.GetFocusedElement() }) else {
            return RawFocusObservation {
                available: true,
                reason: None,
                desktop_id,
                rdp_session_id: Some(sid),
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

        let fg_hwnd = unsafe { GetForegroundWindow() };
        if !belongs_to_foreground(&uia, &focused, fg_hwnd) {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        }

        let control_type = unsafe { focused.CurrentControlType() }.unwrap_or_default();
        let enabled = unsafe { focused.CurrentIsEnabled() }
            .map(|b| b.as_bool())
            .unwrap_or(false);
        let offscreen = unsafe { focused.CurrentIsOffscreen() }
            .map(|b| b.as_bool())
            .unwrap_or(false);
        let is_password = unsafe { focused.CurrentIsPassword() }
            .map(|b| b.as_bool())
            .unwrap_or(false);
        let control_rect_px = unsafe { focused.CurrentBoundingRectangle() }
            .ok()
            .and_then(rect_to_helper);

        let (caret_rect_px, pattern_ro) = read_uia_caret_and_readonly(&focused);

        let (focus_kind, editable, read_only) = if control_type == UIA_EditControlTypeId
            || control_type == UIA_DocumentControlTypeId
            || control_type == UIA_ComboBoxControlTypeId
        {
            match pattern_ro {
                Some(true) => (FocusKind::ReadOnly, false, true),
                Some(false) => (FocusKind::Editable, true, false),
                None if control_type == UIA_EditControlTypeId => (FocusKind::Editable, true, false),
                None => (FocusKind::Unknown, false, true),
            }
        } else if control_type == UIA_ButtonControlTypeId
            || control_type == UIA_CheckBoxControlTypeId
            || control_type == UIA_RadioButtonControlTypeId
            || control_type == UIA_MenuItemControlTypeId
            || control_type == UIA_HyperlinkControlTypeId
            || control_type == UIA_TabItemControlTypeId
            || control_type == UIA_ListItemControlTypeId
            || control_type == UIA_TreeItemControlTypeId
        {
            (FocusKind::NonText, false, true)
        } else {
            (FocusKind::Unknown, false, true)
        };

        let pid = unsafe { focused.CurrentProcessId() }.unwrap_or(0);
        let raw_focus_token =
            read_runtime_id_token(&focused).map(|rid| format!("{pid}:{rid}:{}", control_type.0));

        let input_kind = if is_password {
            TextHelperInputKind::Password
        } else {
            TextHelperInputKind::Text
        };

        RawFocusObservation {
            available: true,
            reason: None,
            desktop_id,
            rdp_session_id: Some(sid),
            display_id: None,
            capture_rects,
            desktop_rect,
            focus_kind,
            raw_focus_token,
            editable,
            read_only,
            enabled,
            visible: !offscreen,
            input_kind,
            control_rect_px,
            caret_rect_px,
        }
    }
}

pub fn is_accessibility_trusted(_prompt: bool) -> bool {
    true
}

pub fn open_accessibility_settings() -> Result<(), String> {
    Err("accessibility settings shortcut is only available on macOS".to_string())
}
