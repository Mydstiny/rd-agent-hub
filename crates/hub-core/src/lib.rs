pub use hub_adapters::HarnessAdapter;
use hub_proto::{DEFAULT_MAX_MANAGED_SESSIONS, DEFAULT_PORT, NormMode, QueueMode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Persistent Hub configuration (`config.toml`, 03-hub.md section 21).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubConfig {
    pub port: u16,
    pub paused: bool,
    pub cap: NormMode,
    pub default_mode: NormMode,
    pub default_worktree: bool,
    pub discovery_pairing: bool,
    pub worktree_dir: String,
    pub log_level: String,
    pub language: String,
    pub max_managed_sessions: usize,
    pub queue_mode: QueueMode,
    pub modules: ModulesConfig,
    #[serde(default)]
    pub harness: BTreeMap<String, HarnessConfigEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModulesConfig {
    pub text_helper: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessConfigEntry {
    pub enabled: bool,
    pub path: String,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            paused: false,
            cap: NormMode::AutoEdit,
            default_mode: NormMode::AutoEdit,
            default_worktree: true,
            discovery_pairing: true,
            worktree_dir: "~/.rd-agent-hub/worktrees".to_string(),
            log_level: "info".to_string(),
            language: "system".to_string(),
            max_managed_sessions: DEFAULT_MAX_MANAGED_SESSIONS,
            queue_mode: QueueMode::Hub,
            modules: ModulesConfig { text_helper: true },
            harness: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_round_trips_toml() {
        let cfg = HubConfig::default();
        let text = toml::to_string_pretty(&cfg).unwrap();
        let parsed: HubConfig = toml::from_str(&text).unwrap();
        assert_eq!(parsed, cfg);
        assert_eq!(parsed.port, 9450);
        assert_eq!(parsed.cap, NormMode::AutoEdit);
        assert_eq!(parsed.queue_mode, QueueMode::Hub);
    }
}
