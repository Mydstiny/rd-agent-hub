//! Free Remote Text Input Helper module (`hub-texthelper`, 03-hub.md §15 & appendix-a Part B).
//!
//! PRIVACY INVARIANT: Only collects focused-control editability, password vs text kind,
//! bounding/caret rectangles, and a per-boot salted focus token. Never reads field text,
//! selected text, accessibility labels, or window titles.

pub mod geometry;
pub mod manager;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
mod stub;
#[cfg(target_os = "windows")]
mod windows;

use hub_proto::{TextHelperInputKind, TextHelperRect};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub use geometry::{
    ASPECT_RATIO_TOLERANCE, CAPTURE_FRAME_EPSILON, MIXED_DPI_SCALE_EPSILON, aspect_ratio_matches,
    compute_desktop_rect, has_mixed_dpi_scales, map_point_rect_to_physical_px,
    map_rect_to_capture_px, match_display_candidates, rect_matches_within,
};
pub use manager::{
    ApprovedBinding, PENDING_BINDING_TTL_MS, PendingTextBinding, TextHelperError,
    TextHelperManager, TextHelperStatus,
};

pub const VALID_REASONS: &[&str] = &[
    "ready",
    "no-editable-focus",
    "denied",
    "unsupported",
    "locked",
    "screen_locked",
    "unavailable",
    "outside-capture",
    "desktop-mismatch",
    "display-mismatch",
    "capture-mismatch",
    "unsupported-control",
    "protocol-session-mismatch",
];

pub fn is_valid_reason(reason: &str) -> bool {
    VALID_REASONS.contains(&reason)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionState {
    Granted,
    Denied,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CaptureKind {
    Monitor,
    Desktop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FocusKind {
    Editable,
    ReadOnly,
    NonText,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DisplayGeometry {
    pub display_id: u32,
    pub label: String,
    pub bounds_pt: TextHelperRect,
    pub pixels_width: u32,
    pub pixels_height: u32,
    pub scale_x: f64,
    pub scale_y: f64,
    pub physical_frame: TextHelperRect,
    pub is_main: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DisplayCandidate {
    pub capture_kind: CaptureKind,
    pub display_id: Option<u32>,
    pub label: String,
    pub physical_frame: TextHelperRect,
    pub bounds_pt: Option<TextHelperRect>,
    pub scale_x: f64,
    pub scale_y: f64,
    pub pixels_width: u32,
    pub pixels_height: u32,
}

/// Raw OS-level focus observation. Never contains any text value, selection, label, or title.
#[derive(Debug, Clone)]
pub struct RawFocusObservation {
    pub available: bool,
    pub reason: Option<String>,
    pub desktop_id: String,
    pub rdp_session_id: Option<u32>,
    pub display_id: Option<u32>,
    pub capture_rects: Vec<TextHelperRect>,
    pub desktop_rect: TextHelperRect,
    pub focus_kind: FocusKind,
    pub raw_focus_token: Option<String>,
    pub editable: bool,
    pub read_only: bool,
    pub enabled: bool,
    pub visible: bool,
    pub input_kind: TextHelperInputKind,
    pub control_rect_px: Option<TextHelperRect>,
    pub caret_rect_px: Option<TextHelperRect>,
}

impl RawFocusObservation {
    pub fn unavailable(desktop_id: String, reason: &str) -> Self {
        Self {
            available: false,
            reason: Some(reason.to_string()),
            desktop_id,
            rdp_session_id: None,
            display_id: None,
            capture_rects: Vec::new(),
            desktop_rect: TextHelperRect {
                x: 0.0,
                y: 0.0,
                width: 0.0,
                height: 0.0,
            },
            focus_kind: FocusKind::NonText,
            raw_focus_token: None,
            editable: false,
            read_only: true,
            enabled: false,
            visible: false,
            input_kind: TextHelperInputKind::Text,
            control_rect_px: None,
            caret_rect_px: None,
        }
    }
}

/// Cross-platform OS focus & display metadata provider.
pub trait TextHelperBackend: Send + Sync + 'static {
    fn permission_state(&self) -> PermissionState;
    fn desktop_id(&self) -> String;
    fn active_displays(&self) -> Vec<DisplayGeometry>;
    fn observe_focus(&self) -> RawFocusObservation;
}

/// Returns the native platform TextHelper backend (macOS AX, Windows UIA, Linux AT-SPI2, or stub).
pub fn default_backend() -> Arc<dyn TextHelperBackend> {
    #[cfg(target_os = "macos")]
    {
        Arc::new(macos::MacOsTextHelperBackend)
    }
    #[cfg(target_os = "windows")]
    {
        Arc::new(windows::WindowsTextHelperBackend)
    }
    #[cfg(target_os = "linux")]
    {
        Arc::new(linux::LinuxTextHelperBackend)
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
    {
        Arc::new(stub::StubTextHelperBackend)
    }
}

/// Checks OS Accessibility trust passively (`prompt = false`) or prompts user (`prompt = true`).
pub fn is_accessibility_trusted(prompt: bool) -> bool {
    #[cfg(target_os = "macos")]
    {
        macos::is_accessibility_trusted(prompt)
    }
    #[cfg(target_os = "windows")]
    {
        windows::is_accessibility_trusted(prompt)
    }
    #[cfg(target_os = "linux")]
    {
        linux::is_accessibility_trusted(prompt)
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
    {
        stub::is_accessibility_trusted(prompt)
    }
}

/// What happened when Accessibility was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessRequest {
    /// It is allowed already.
    Granted,
    /// The system asks the user itself (macOS 27.3 and later, for a single app).
    Asked,
    /// System Settings is open where the user can allow it.
    Settings,
}

/// Whether this process may use Accessibility with one app; before macOS 27.3 that is the same as with every app.
pub fn is_accessibility_trusted_for(app: &str) -> bool {
    #[cfg(target_os = "macos")]
    {
        macos::is_accessibility_trusted_for(app)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = app;
        is_accessibility_trusted(false)
    }
}

/// Asks for Accessibility with every app, or with `app` only, in the way this system offers. With `new_build`
/// a void entry of the build before is dropped first; allowing it stays with the user. Asked for one app a second
/// time, it opens the settings, because the system does not repeat a question that was put off.
pub fn request_accessibility(app: Option<&str>, new_build: bool) -> Result<AccessRequest, String> {
    #[cfg(target_os = "macos")]
    {
        macos::request_accessibility(app, new_build)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (app, new_build);
        open_accessibility_settings().map(|()| AccessRequest::Settings)
    }
}

/// Opens macOS System Settings -> Privacy & Security -> Accessibility.
pub fn open_accessibility_settings() -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        macos::open_accessibility_settings()
    }
    #[cfg(target_os = "windows")]
    {
        windows::open_accessibility_settings()
    }
    #[cfg(target_os = "linux")]
    {
        linux::open_accessibility_settings()
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
    {
        stub::open_accessibility_settings()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hub_proto::{TextHelperBindParams, TextHelperProtocol, TextHelperSnapshotParams};
    use std::sync::Mutex;
    use std::time::Duration;

    struct FakeBackend {
        permission: PermissionState,
        desktop_id: String,
        displays: Vec<DisplayGeometry>,
        obs: Mutex<RawFocusObservation>,
    }

    impl TextHelperBackend for FakeBackend {
        fn permission_state(&self) -> PermissionState {
            self.permission
        }
        fn desktop_id(&self) -> String {
            self.desktop_id.clone()
        }
        fn active_displays(&self) -> Vec<DisplayGeometry> {
            self.displays.clone()
        }
        fn observe_focus(&self) -> RawFocusObservation {
            self.obs.lock().unwrap().clone()
        }
    }

    fn make_display(
        id: u32,
        x_pt: f64,
        y_pt: f64,
        w_pt: f64,
        h_pt: f64,
        scale: f64,
        is_main: bool,
    ) -> DisplayGeometry {
        let px_w = (w_pt * scale) as u32;
        let px_h = (h_pt * scale) as u32;
        DisplayGeometry {
            display_id: id,
            label: format!("Display {id}"),
            bounds_pt: TextHelperRect {
                x: x_pt,
                y: y_pt,
                width: w_pt,
                height: h_pt,
            },
            pixels_width: px_w,
            pixels_height: px_h,
            scale_x: scale,
            scale_y: scale,
            physical_frame: TextHelperRect {
                x: x_pt * scale,
                y: y_pt * scale,
                width: f64::from(px_w),
                height: f64::from(px_h),
            },
            is_main,
        }
    }

    #[test]
    fn validates_known_reason_codes() {
        assert!(is_valid_reason("ready"));
        assert!(is_valid_reason("no-editable-focus"));
        assert!(!is_valid_reason("arbitrary"));
    }

    #[test]
    fn coordinate_scaling_1x_2x_retina_and_multi_display_offset() {
        let main_2x = make_display(0, 0.0, 0.0, 1512.0, 982.0, 2.0, true);
        let ext_1x = make_display(1, 1512.0, 0.0, 1920.0, 1080.0, 1.0, false);
        let displays = vec![main_2x.clone(), ext_1x.clone()];

        // 2x Retina display: point (100, 200, 300, 40) -> physical (200, 400, 600, 80)
        let phys_main = map_point_rect_to_physical_px(
            TextHelperRect {
                x: 100.0,
                y: 200.0,
                width: 300.0,
                height: 40.0,
            },
            &displays,
        )
        .unwrap();
        assert_eq!(phys_main.x, 200.0);
        assert_eq!(phys_main.y, 400.0);
        assert_eq!(phys_main.width, 600.0);
        assert_eq!(phys_main.height, 80.0);

        // Downscaled remote stream (1512x982) scales 2x physical back to 0.5x stream pixels
        let stream_rect =
            map_rect_to_capture_px(phys_main, main_2x.physical_frame, 1512, 982).unwrap();
        assert!((stream_rect.x - 100.0).abs() < 0.01);
        assert!((stream_rect.y - 200.0).abs() < 0.01);
        assert!((stream_rect.width - 300.0).abs() < 0.01);
        assert!((stream_rect.height - 40.0).abs() < 0.01);

        // Secondary 1x display offset at x=1512pt: point (1612, 50, 0, 22) (zero-width caret!)
        let phys_ext = map_point_rect_to_physical_px(
            TextHelperRect {
                x: 1612.0,
                y: 50.0,
                width: 0.0,
                height: 22.0,
            },
            &displays,
        )
        .unwrap();
        let stream_caret =
            map_rect_to_capture_px(phys_ext, ext_1x.physical_frame, 1920, 1080).unwrap();
        assert!((stream_caret.x - 100.0).abs() < 0.01);
        assert!((stream_caret.y - 50.0).abs() < 0.01);
        assert!(
            stream_caret.width >= 1.0,
            "zero-width caret must survive with width >= 1"
        );
        assert!((stream_caret.height - 22.0).abs() < 0.01);
    }

    #[test]
    fn aspect_ratio_matching_tolerance() {
        let d = make_display(0, 0.0, 0.0, 1920.0, 1080.0, 1.0, true);
        // 16:9 exact & within ±0.005 (e.g. 1280x720 = 1.7778, 1920x1082 = 1.7745 diff ~0.0033)
        assert!(aspect_ratio_matches(1920.0, 1080.0, 1280.0, 720.0));
        assert!(!match_display_candidates(std::slice::from_ref(&d), 0, 1920, 1082).is_empty());
        // Outside ±0.005 (diff ~0.02 -> 1920x1092 has ratio 1.7582, diff 0.0195)
        assert!(!aspect_ratio_matches(1920.0, 1080.0, 1920.0, 1092.0));
        assert!(match_display_candidates(&[d], 0, 1920, 1092).is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_passive_backend_probe_links_and_returns_valid_state() {
        let backend = default_backend();
        assert!(backend.desktop_id().starts_with("macos:console:"));
        let perm = backend.permission_state();
        assert!(matches!(
            perm,
            PermissionState::Granted | PermissionState::Denied
        ));
        let obs = backend.observe_focus();
        if let Some(ref reason) = obs.reason {
            assert!(is_valid_reason(reason), "unexpected reason: {reason}");
        }
    }

    #[test]
    fn binding_confirmation_lease_ttl_limit_password_and_privacy_invariants() {
        let disp = make_display(0, 0.0, 0.0, 1920.0, 1080.0, 1.0, true);
        let initial_obs = RawFocusObservation {
            available: true,
            reason: None,
            desktop_id: "macos:console:501".to_string(),
            rdp_session_id: None,
            display_id: Some(0),
            capture_rects: vec![disp.physical_frame],
            desktop_rect: disp.physical_frame,
            focus_kind: FocusKind::Editable,
            raw_focus_token: Some("4242:abcd:AXTextField".to_string()),
            editable: true,
            read_only: false,
            enabled: true,
            visible: true,
            input_kind: TextHelperInputKind::Password,
            control_rect_px: Some(TextHelperRect {
                x: 100.0,
                y: 200.0,
                width: 400.0,
                height: 36.0,
            }),
            caret_rect_px: Some(TextHelperRect {
                x: 120.0,
                y: 204.0,
                width: 0.0,
                height: 28.0,
            }),
        };
        let backend = Arc::new(FakeBackend {
            permission: PermissionState::Granted,
            desktop_id: "macos:console:501".to_string(),
            displays: vec![disp],
            obs: Mutex::new(initial_obs),
        });

        let mgr = TextHelperManager::with_limits(backend.clone(), Duration::from_millis(800), 2, 2);

        let conn_key = "a".repeat(64);
        let bind_req = TextHelperBindParams {
            protocol: TextHelperProtocol::Rustdesk,
            connection_key: conn_key.clone(),
            owner_nonce: "nonce_01".to_string(),
            display_id: 0,
            frame_width: 1920,
            frame_height: 1080,
            protocol_session_id: String::new(),
        };

        // 1. Mismatched aspect ratio -> CaptureBindingMismatch
        let bad_req = TextHelperBindParams {
            frame_height: 1200,
            ..bind_req.clone()
        };
        assert!(matches!(
            mgr.bind("dev1", "Mate80", "c1", &bad_req, None),
            Err(TextHelperError::CaptureBindingMismatch(_))
        ));

        // 2. First bind without approved record -> BindingPending
        let pending = match mgr.bind("dev1", "Mate80", "c1", &bind_req, None) {
            Err(TextHelperError::BindingPending { pending }) => pending,
            other => panic!("expected BindingPending, got {other:?}"),
        };
        assert_eq!(mgr.list_pending_bindings().len(), 1);

        // 3. Approve -> bind succeeds -> snapshot returns salted 64-hex token & password inputKind
        let approved = mgr
            .take_approved_binding(&pending.binding_id, Some(0))
            .unwrap();
        let bound = mgr
            .bind("dev1", "Mate80", "c1", &bind_req, Some(approved.clone()))
            .unwrap();
        assert_eq!(bound.binding_id, approved.id);
        assert_eq!(bound.desktop_binding, "macos:console:501");

        let snap = mgr
            .snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_01".to_string(),
                },
            )
            .unwrap();
        assert_eq!(snap.sequence, 1);
        assert_eq!(snap.reason, "ready");
        let target = snap.target.as_ref().unwrap();
        assert_eq!(target.input_kind, TextHelperInputKind::Password);
        assert_eq!(target.focus_token.len(), 64);
        assert_ne!(target.focus_token, "4242:abcd:AXTextField");
        // Serialized snapshot must contain ZERO raw token or text keys
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(!snap_json.contains("4242:abcd"));
        assert!(!snap_json.contains("\"value\""));
        assert!(!snap_json.contains("\"title\""));

        // 4. Switch observation to NonText -> no-editable-focus & target: None
        backend.obs.lock().unwrap().focus_kind = FocusKind::NonText;
        let snap2 = mgr
            .snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_01".to_string(),
                },
            )
            .unwrap();
        assert_eq!(snap2.sequence, 2);
        assert_eq!(snap2.reason, "no-editable-focus");
        assert!(snap2.target.is_none());

        // 5. Lease limit enforcement (max_global = 2)
        let req2 = TextHelperBindParams {
            owner_nonce: "nonce_02".to_string(),
            ..bind_req.clone()
        };
        let req3 = TextHelperBindParams {
            owner_nonce: "nonce_03".to_string(),
            ..bind_req.clone()
        };
        mgr.bind("dev1", "Mate80", "c1", &req2, Some(approved.clone()))
            .unwrap();
        assert!(matches!(
            mgr.bind("dev1", "Mate80", "c1", &req3, Some(approved.clone())),
            Err(TextHelperError::LeaseLimit)
        ));

        // 6. Lease TTL expiry (80ms)
        std::thread::sleep(Duration::from_millis(900));
        assert!(matches!(
            mgr.snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_01".to_string(),
                },
            ),
            Err(TextHelperError::LeaseExpired)
        ));

        // 7. Release by connection clears active leases
        let bound_c2 = mgr
            .bind("dev1", "Mate80", "conn_x", &bind_req, Some(approved))
            .unwrap();
        assert_eq!(mgr.active_lease_count(), 1);
        assert_eq!(mgr.release_for_connection("conn_x"), 1);
        assert_eq!(mgr.active_lease_count(), 0);
        assert!(!mgr.release("dev1", &bound_c2.lease));
    }

    #[test]
    fn snapshot_does_not_renew_lease_only_bind_renews() {
        let disp = make_display(0, 0.0, 0.0, 1920.0, 1080.0, 1.0, true);
        let obs = RawFocusObservation {
            available: true,
            reason: None,
            desktop_id: "macos:console:501".to_string(),
            rdp_session_id: None,
            display_id: Some(0),
            capture_rects: vec![disp.physical_frame],
            desktop_rect: disp.physical_frame,
            focus_kind: FocusKind::Editable,
            raw_focus_token: Some("99:ab:AXTextField".to_string()),
            editable: true,
            read_only: false,
            enabled: true,
            visible: true,
            input_kind: TextHelperInputKind::Text,
            control_rect_px: Some(TextHelperRect {
                x: 50.0,
                y: 50.0,
                width: 200.0,
                height: 30.0,
            }),
            caret_rect_px: None,
        };
        let backend = Arc::new(FakeBackend {
            permission: PermissionState::Granted,
            desktop_id: "macos:console:501".to_string(),
            displays: vec![disp],
            obs: Mutex::new(obs),
        });

        let mgr = TextHelperManager::with_limits(backend, Duration::from_millis(2000), 2, 2);
        let req = TextHelperBindParams {
            protocol: TextHelperProtocol::Rustdesk,
            connection_key: "b".repeat(64),
            owner_nonce: "nonce_nonrenew".to_string(),
            display_id: 0,
            frame_width: 1920,
            frame_height: 1080,
            protocol_session_id: String::new(),
        };
        let pending = match mgr.bind("dev1", "Mate80", "c1", &req, None) {
            Err(TextHelperError::BindingPending { pending }) => pending,
            other => panic!("expected BindingPending, got {other:?}"),
        };
        let approved = mgr
            .take_approved_binding(&pending.binding_id, Some(0))
            .unwrap();
        let bound = mgr
            .bind("dev1", "Mate80", "c1", &req, Some(approved.clone()))
            .unwrap();

        // Call snapshot() repeatedly before TTL expires — MUST NOT extend the 2 s lease (P1-19).
        std::thread::sleep(Duration::from_millis(500));
        let s1 = mgr
            .snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_nonrenew".to_string(),
                },
            )
            .unwrap();
        assert_eq!(s1.sequence, 1);

        std::thread::sleep(Duration::from_millis(500));
        let s2 = mgr
            .snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_nonrenew".to_string(),
                },
            )
            .unwrap();
        assert_eq!(s2.sequence, 2);

        // Total elapsed ~2.2 s > 2 s TTL (even though last snapshot was only 1.2 s ago!) -> MUST be expired.
        std::thread::sleep(Duration::from_millis(1200));
        assert!(matches!(
            mgr.snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: bound.lease.clone(),
                    owner_nonce: "nonce_nonrenew".to_string(),
                },
            ),
            Err(TextHelperError::LeaseExpired)
        ));

        // Explicit bind() renews lease cleanly
        let renewed = mgr
            .bind("dev1", "Mate80", "c1", &req, Some(approved))
            .unwrap();
        let s3 = mgr
            .snapshot(
                "dev1",
                &TextHelperSnapshotParams {
                    lease: renewed.lease,
                    owner_nonce: "nonce_nonrenew".to_string(),
                },
            )
            .unwrap();
        assert_eq!(s3.reason, "ready");
    }

    #[test]
    fn mixed_dpi_scale_validation_detects_inconsistent_scales() {
        let retina = make_display(0, 0.0, 0.0, 1512.0, 982.0, 2.0, true);
        let std_ext = make_display(1, 1512.0, 0.0, 1920.0, 1080.0, 1.0, false);
        let retina_2 = make_display(1, 1512.0, 0.0, 1512.0, 982.0, 2.0, false);
        let slight_drift_ok = make_display(1, 1512.0, 0.0, 1512.0, 982.0, 2.0005, false);
        let slight_drift_bad = make_display(1, 1512.0, 0.0, 1512.0, 982.0, 2.002, false);

        assert!(!has_mixed_dpi_scales(std::slice::from_ref(&retina)));
        assert!(!has_mixed_dpi_scales(&[retina.clone(), retina_2]));
        assert!(!has_mixed_dpi_scales(&[retina.clone(), slight_drift_ok]));
        assert!(has_mixed_dpi_scales(&[retina.clone(), std_ext]));
        assert!(has_mixed_dpi_scales(&[retina, slight_drift_bad]));

        let mut aniso = make_display(0, 0.0, 0.0, 1920.0, 1080.0, 1.0, true);
        aniso.scale_y = 1.5;
        assert!(has_mixed_dpi_scales(&[aniso]));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_loginwindow_detection_matches_lock_processes() {
        assert!(macos::is_loginwindow_bundle_or_path(
            "com.apple.loginwindow"
        ));
        assert!(macos::is_loginwindow_bundle_or_path(
            "/System/Library/CoreServices/loginwindow.app/Contents/MacOS/loginwindow"
        ));
        assert!(macos::is_loginwindow_bundle_or_path(
            "/System/Library/CoreServices/ScreenSaverEngine.app/Contents/MacOS/ScreenSaverEngine"
        ));
        assert!(!macos::is_loginwindow_bundle_or_path(
            "/System/Applications/Utilities/Terminal.app/Contents/MacOS/Terminal"
        ));
    }

    #[test]
    fn all_reason_codes_routed_by_snapshot_pipeline() {
        let disp = make_display(0, 0.0, 0.0, 1920.0, 1080.0, 1.0, true);
        let base_obs = RawFocusObservation {
            available: true,
            reason: None,
            desktop_id: "windows:2:Default".to_string(),
            rdp_session_id: Some(2),
            display_id: Some(0),
            capture_rects: vec![disp.physical_frame],
            desktop_rect: disp.physical_frame,
            focus_kind: FocusKind::Editable,
            raw_focus_token: Some("100:1.2.3:Edit".to_string()),
            editable: true,
            read_only: false,
            enabled: true,
            visible: true,
            input_kind: TextHelperInputKind::Text,
            control_rect_px: Some(TextHelperRect {
                x: 100.0,
                y: 100.0,
                width: 300.0,
                height: 32.0,
            }),
            caret_rect_px: None,
        };
        let backend = Arc::new(FakeBackend {
            permission: PermissionState::Granted,
            desktop_id: "windows:2:Default".to_string(),
            displays: vec![disp.clone()],
            obs: Mutex::new(base_obs.clone()),
        });
        let mgr = TextHelperManager::with_limits(backend.clone(), Duration::from_secs(15), 4, 4);

        let rdp_req = TextHelperBindParams {
            protocol: TextHelperProtocol::Rdp,
            connection_key: "c".repeat(64),
            owner_nonce: "nonce_reasons".to_string(),
            display_id: 0,
            frame_width: 1920,
            frame_height: 1080,
            protocol_session_id: "rdp:2".to_string(),
        };
        let pending = match mgr.bind("dev1", "Mate80", "c1", &rdp_req, None) {
            Err(TextHelperError::BindingPending { pending }) => pending,
            other => panic!("expected BindingPending, got {other:?}"),
        };
        let approved = mgr
            .take_approved_binding(&pending.binding_id, Some(0))
            .unwrap();
        let bound = mgr
            .bind("dev1", "Mate80", "c1", &rdp_req, Some(approved))
            .unwrap();

        let snap_reason = |obs: RawFocusObservation| -> String {
            *backend.obs.lock().unwrap() = obs;
            let res = mgr
                .snapshot(
                    "dev1",
                    &TextHelperSnapshotParams {
                        lease: bound.lease.clone(),
                        owner_nonce: "nonce_reasons".to_string(),
                    },
                )
                .unwrap();
            assert!(
                is_valid_reason(&res.reason),
                "invalid reason {}",
                res.reason
            );
            res.reason
        };

        // 1. ready
        assert_eq!(snap_reason(base_obs.clone()), "ready");

        // 2-6. unavailable provider reasons: denied, unsupported, locked, screen_locked, unavailable
        for r in [
            "denied",
            "unsupported",
            "locked",
            "screen_locked",
            "unavailable",
        ] {
            assert_eq!(
                snap_reason(RawFocusObservation::unavailable(
                    "windows:2:Default".to_string(),
                    r
                )),
                r
            );
        }

        // 7. protocol-session-mismatch
        let mut o = base_obs.clone();
        o.rdp_session_id = Some(9);
        assert_eq!(snap_reason(o), "protocol-session-mismatch");

        // 8. desktop-mismatch
        let mut o = base_obs.clone();
        o.desktop_id = "windows:2:Winlogon".to_string();
        assert_eq!(snap_reason(o), "desktop-mismatch");

        // 9. capture-mismatch
        let mut o = base_obs.clone();
        o.capture_rects = vec![TextHelperRect {
            x: 0.0,
            y: 0.0,
            width: 1280.0,
            height: 720.0,
        }];
        assert_eq!(snap_reason(o), "capture-mismatch");

        // 10. display-mismatch
        let mut o = base_obs.clone();
        o.display_id = Some(1);
        assert_eq!(snap_reason(o), "display-mismatch");

        // 11. unsupported-control
        let mut o = base_obs.clone();
        o.focus_kind = FocusKind::Unknown;
        assert_eq!(snap_reason(o), "unsupported-control");

        // 12. no-editable-focus
        let mut o = base_obs.clone();
        o.read_only = true;
        assert_eq!(snap_reason(o), "no-editable-focus");

        // 13. outside-capture
        let mut o = base_obs;
        o.control_rect_px = Some(TextHelperRect {
            x: 3000.0,
            y: 3000.0,
            width: 200.0,
            height: 30.0,
        });
        assert_eq!(snap_reason(o), "outside-capture");
    }
}
