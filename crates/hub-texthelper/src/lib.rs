//! Free Remote Text Input Helper module (implemented in full in M7; M0 provides module skeleton & policy constants).

pub const VALID_REASONS: &[&str] = &[
    "ready",
    "no-editable-focus",
    "denied",
    "unsupported",
    "locked",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_known_reason_codes() {
        assert!(is_valid_reason("ready"));
        assert!(is_valid_reason("no-editable-focus"));
        assert!(!is_valid_reason("arbitrary"));
    }
}
