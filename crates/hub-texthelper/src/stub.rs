use crate::{DisplayGeometry, PermissionState, RawFocusObservation, TextHelperBackend};

/// Cross-platform stub backend for non-macOS hosts until Windows UIA / Linux AT-SPI backends land.
#[derive(Debug, Default)]
pub struct StubTextHelperBackend;

impl TextHelperBackend for StubTextHelperBackend {
    fn permission_state(&self) -> PermissionState {
        PermissionState::Unsupported
    }

    fn desktop_id(&self) -> String {
        format!("{}:unsupported", std::env::consts::OS)
    }

    fn active_displays(&self) -> Vec<DisplayGeometry> {
        Vec::new()
    }

    fn observe_focus(&self) -> RawFocusObservation {
        RawFocusObservation::unavailable(self.desktop_id(), "unsupported")
    }
}

pub fn is_accessibility_trusted(_prompt: bool) -> bool {
    false
}

pub fn open_accessibility_settings() -> Result<(), String> {
    Err("accessibility settings shortcut is only available on macOS".to_string())
}
