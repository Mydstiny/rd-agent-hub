//! Native Linux AT-SPI2 (X11 only) TextHelper backend (appendix-a Part B B6, P1-19).
//!
//! PRIVACY INVARIANT: Reads ONLY AT-SPI2 role, state set (`FOCUSED`/`EDITABLE`/`ENABLED`/`SHOWING`),
//! component bounding extents, and caret character extents.
//! NEVER calls `Text.GetText`, `Text.GetSelection`, or reads accessible names/descriptions/titles.

use crate::geometry::{compute_desktop_rect, has_mixed_dpi_scales};
use crate::{DisplayGeometry, FocusKind, PermissionState, RawFocusObservation, TextHelperBackend};
use hub_proto::{TextHelperInputKind, TextHelperRect};
use std::collections::VecDeque;
use std::process::Command;
use zbus::blocking::{Connection, Proxy, connection::Builder};
use zbus::zvariant::OwnedObjectPath;

// AT-SPI2 role constants (from atspi-constants.h)
const ATSPI_ROLE_ENTRY: u32 = 17;
const ATSPI_ROLE_PASSWORD_TEXT: u32 = 39;
const ATSPI_ROLE_TEXT: u32 = 60;
const ATSPI_ROLE_PUSH_BUTTON: u32 = 43;
const ATSPI_ROLE_CHECK_BOX: u32 = 7;
const ATSPI_ROLE_RADIO_BUTTON: u32 = 44;
const ATSPI_ROLE_MENU_ITEM: u32 = 35;
const ATSPI_ROLE_LINK: u32 = 88;
const ATSPI_ROLE_PAGE_TAB: u32 = 37;
const ATSPI_ROLE_LIST_ITEM: u32 = 31;

// AT-SPI2 state bit indices (u32 bitset: word = bit / 32, mask = 1 << (bit % 32))
const ATSPI_STATE_EDITABLE: u32 = 7;
const ATSPI_STATE_ENABLED: u32 = 8;
const ATSPI_STATE_FOCUSED: u32 = 12;
const ATSPI_STATE_SHOWING: u32 = 27;

// AT-SPI2 coordinate space: 0 = ATSPI_COORD_TYPE_SCREEN
const ATSPI_COORD_TYPE_SCREEN: u32 = 0;

const MAX_DFS_NODES: usize = 512;
const MAX_CHILDREN_PER_NODE: usize = 64;
const MAX_ENVIRON_BYTES: usize = 32 * 1024;

fn is_wayland_session() -> bool {
    std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty())
        || std::env::var("XDG_SESSION_TYPE")
            .ok()
            .is_some_and(|v| v.eq_ignore_ascii_case("wayland"))
}

fn current_x11_display() -> Option<String> {
    std::env::var("DISPLAY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn has_state(states: &[u32], state_id: u32) -> bool {
    let word = (state_id / 32) as usize;
    let bit = state_id % 32;
    states
        .get(word)
        .is_some_and(|&mask| (mask & (1u32 << bit)) != 0)
}

fn query_x11_monitors() -> Vec<DisplayGeometry> {
    // Parse `xrandr --listmonitors` passively (no X11 C dependency required).
    let Ok(out) = Command::new("xrandr").arg("--listmonitors").output() else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut displays = Vec::new();
    for line in text.lines().skip(1) {
        if displays.len() >= 32 {
            break;
        }
        // Format: ` 0: +*DP-1 1920/527x1080/296+0+0  DP-1`
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 3 {
            continue;
        }
        let is_main = parts[1].contains('*');
        if let Some((w, h, x, y)) = parse_xrandr_geometry(parts[2]) {
            let idx = displays.len() as u32;
            let frame = TextHelperRect {
                x: f64::from(x),
                y: f64::from(y),
                width: f64::from(w),
                height: f64::from(h),
            };
            let label = if is_main {
                format!("Main Display ({w}×{h})")
            } else {
                format!("Display {} ({w}×{h})", idx + 1)
            };
            displays.push(DisplayGeometry {
                display_id: idx,
                label,
                bounds_pt: frame,
                pixels_width: w,
                pixels_height: h,
                scale_x: 1.0,
                scale_y: 1.0,
                physical_frame: frame,
                is_main,
            });
        }
    }
    displays
}

fn parse_xrandr_geometry(geom: &str) -> Option<(u32, u32, i32, i32)> {
    // Example: `1920/527x1080/296+0+0` or `1920x1080+1920+0`
    let (size_part, pos_part) = geom.split_once('+')?;
    let (w_raw, h_raw) = size_part.split_once('x')?;
    let w: u32 = w_raw.split('/').next()?.parse().ok()?;
    let h: u32 = h_raw.split('/').next()?.parse().ok()?;
    let (x_raw, y_raw) = pos_part.split_once('+')?;
    let x: i32 = x_raw.parse().ok()?;
    let y: i32 = y_raw.parse().ok()?;
    if w == 0 || h == 0 {
        return None;
    }
    Some((w, h, x, y))
}

fn pid_matches_display(pid: u32, expected_display: &str) -> bool {
    if pid == 0 {
        return false;
    }
    let path = format!("/proc/{pid}/environ");
    let Ok(bytes) = std::fs::read(&path) else {
        return false;
    };
    let slice = &bytes[..bytes.len().min(MAX_ENVIRON_BYTES)];
    for entry in slice.split(|&b| b == 0) {
        if let Ok(s) = std::str::from_utf8(entry)
            && let Some(val) = s.strip_prefix("DISPLAY=")
        {
            return val == expected_display;
        }
    }
    false
}

fn connect_atspi_bus() -> Option<Connection> {
    let session = Connection::session().ok()?;
    let proxy = Proxy::new(&session, "org.a11y.Bus", "/org/a11y/bus", "org.a11y.Bus").ok()?;
    let addr: String = proxy.call("GetAddress", &()).ok()?;
    if addr.trim().is_empty() {
        return None;
    }
    Builder::address(addr.as_str()).ok()?.build().ok()
}

struct FocusedNode {
    bus_name: String,
    path: String,
    role: u32,
    states: Vec<u32>,
}

fn find_focused_node(conn: &Connection) -> Option<FocusedNode> {
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    queue.push_back((
        "org.a11y.atspi.Registry".to_string(),
        "/org/a11y/atspi/accessible/root".to_string(),
    ));
    let mut visited = 0usize;

    while let Some((bus, path)) = queue.pop_front() {
        if visited >= MAX_DFS_NODES {
            break;
        }
        visited += 1;

        let Ok(acc) = Proxy::new(
            conn,
            bus.as_str(),
            path.as_str(),
            "org.a11y.atspi.Accessible",
        ) else {
            continue;
        };

        let states: Vec<u32> = acc.call("GetState", &()).unwrap_or_default();
        if has_state(&states, ATSPI_STATE_FOCUSED) {
            let role: u32 = acc.call("GetRole", &()).unwrap_or(0);
            return Some(FocusedNode {
                bus_name: bus.clone(),
                path: path.clone(),
                role,
                states,
            });
        }

        let child_count: i32 = acc.get_property("ChildCount").unwrap_or(0);
        let limit = child_count.clamp(0, MAX_CHILDREN_PER_NODE as i32);
        for idx in 0..limit {
            if let Ok((child_bus, child_path)) =
                acc.call::<_, _, (String, OwnedObjectPath)>("GetChildAtIndex", &(idx,))
                && !child_bus.is_empty()
            {
                queue.push_back((child_bus, child_path.as_str().to_string()));
            }
        }
    }

    None
}

fn query_bus_pid(conn: &Connection, bus_name: &str) -> Option<u32> {
    let dbus = Proxy::new(
        conn,
        "org.freedesktop.DBus",
        "/org/freedesktop/DBus",
        "org.freedesktop.DBus",
    )
    .ok()?;
    dbus.call("GetConnectionUnixProcessID", &(bus_name,)).ok()
}

fn query_component_extents(conn: &Connection, bus: &str, path: &str) -> Option<TextHelperRect> {
    let comp = Proxy::new(conn, bus, path, "org.a11y.atspi.Component").ok()?;
    let (x, y, w, h): (i32, i32, i32, i32) =
        comp.call("GetExtents", &(ATSPI_COORD_TYPE_SCREEN,)).ok()?;
    if w < 0 || h <= 0 {
        return None;
    }
    Some(TextHelperRect {
        x: f64::from(x),
        y: f64::from(y),
        width: f64::from(w),
        height: f64::from(h),
    })
}

fn query_caret_extents(conn: &Connection, bus: &str, path: &str) -> Option<TextHelperRect> {
    // ONLY queries caret offset and character bounding box — NEVER calls GetText!
    let text_iface = Proxy::new(conn, bus, path, "org.a11y.atspi.Text").ok()?;
    let offset: i32 = text_iface.get_property("CaretOffset").ok()?;
    if offset < 0 {
        return None;
    }
    let (x, y, w, h): (i32, i32, i32, i32) = text_iface
        .call("GetCharacterExtents", &(offset, ATSPI_COORD_TYPE_SCREEN))
        .ok()?;
    if w < 0 || h <= 0 {
        return None;
    }
    Some(TextHelperRect {
        x: f64::from(x),
        y: f64::from(y),
        width: f64::from(w),
        height: f64::from(h),
    })
}

#[derive(Debug, Default)]
pub struct LinuxTextHelperBackend;

impl TextHelperBackend for LinuxTextHelperBackend {
    fn permission_state(&self) -> PermissionState {
        if is_wayland_session() || current_x11_display().is_none() {
            PermissionState::Unsupported
        } else {
            PermissionState::Granted
        }
    }

    fn desktop_id(&self) -> String {
        if is_wayland_session() {
            return "linux:wayland:unsupported".to_string();
        }
        match current_x11_display() {
            Some(disp) => format!("linux:x11:{disp}"),
            None => "linux:headless:unsupported".to_string(),
        }
    }

    fn active_displays(&self) -> Vec<DisplayGeometry> {
        if is_wayland_session() || current_x11_display().is_none() {
            return Vec::new();
        }
        query_x11_monitors()
    }

    fn observe_focus(&self) -> RawFocusObservation {
        let desktop_id = self.desktop_id();
        if is_wayland_session() {
            return RawFocusObservation::unavailable(desktop_id, "unsupported");
        }
        let Some(x11_display) = current_x11_display() else {
            return RawFocusObservation::unavailable(desktop_id, "unsupported");
        };

        let displays = query_x11_monitors();
        if has_mixed_dpi_scales(&displays) {
            return RawFocusObservation::unavailable(desktop_id, "unsupported");
        }
        let Some(desktop_rect) = compute_desktop_rect(&displays) else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };
        let capture_rects: Vec<TextHelperRect> =
            displays.iter().map(|d| d.physical_frame).collect();

        let Some(conn) = connect_atspi_bus() else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };

        let Some(node) = find_focused_node(&conn) else {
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

        let Some(pid) = query_bus_pid(&conn, &node.bus_name) else {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        };
        if !pid_matches_display(pid, &x11_display) {
            return RawFocusObservation::unavailable(desktop_id, "unavailable");
        }

        let is_editable_state = has_state(&node.states, ATSPI_STATE_EDITABLE);
        let enabled = has_state(&node.states, ATSPI_STATE_ENABLED);
        let visible = has_state(&node.states, ATSPI_STATE_SHOWING);

        let (focus_kind, editable, read_only) = match node.role {
            ATSPI_ROLE_ENTRY | ATSPI_ROLE_TEXT | ATSPI_ROLE_PASSWORD_TEXT => {
                if is_editable_state {
                    (FocusKind::Editable, true, false)
                } else {
                    (FocusKind::ReadOnly, false, true)
                }
            }
            ATSPI_ROLE_PUSH_BUTTON
            | ATSPI_ROLE_CHECK_BOX
            | ATSPI_ROLE_RADIO_BUTTON
            | ATSPI_ROLE_MENU_ITEM
            | ATSPI_ROLE_LINK
            | ATSPI_ROLE_PAGE_TAB
            | ATSPI_ROLE_LIST_ITEM => (FocusKind::NonText, false, true),
            _ => (FocusKind::Unknown, false, true),
        };

        let input_kind = if node.role == ATSPI_ROLE_PASSWORD_TEXT {
            TextHelperInputKind::Password
        } else {
            TextHelperInputKind::Text
        };

        let control_rect_px = query_component_extents(&conn, &node.bus_name, &node.path);
        let caret_rect_px = query_caret_extents(&conn, &node.bus_name, &node.path);
        let raw_focus_token = Some(format!(
            "{pid}:{}:{}:{}",
            node.bus_name, node.path, node.role
        ));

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
            visible,
            input_kind,
            control_rect_px,
            caret_rect_px,
        }
    }
}

pub fn is_accessibility_trusted(_prompt: bool) -> bool {
    !is_wayland_session() && current_x11_display().is_some()
}

pub fn open_accessibility_settings() -> Result<(), String> {
    Err("accessibility settings shortcut is only available on macOS".to_string())
}
