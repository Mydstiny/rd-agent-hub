use crate::error::{HubError, HubResult};
use crate::paths::{HubPaths, write_private_file};
use hub_proto::{
    DEFAULT_MAX_MANAGED_SESSIONS, DEFAULT_PORT, HarnessId, HarnessSource, NormMode, QueueMode,
};
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Persistent Hub configuration (`config.toml`, 03-hub.md section 21).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HubConfig {
    pub port: u16,
    pub paused: bool,
    pub cap: NormMode,
    pub default_mode: NormMode,
    pub default_worktree: bool,
    pub discovery_pairing: bool,
    /// Local opt-in only. Never set through the network protocol.
    pub skydive_enabled: bool,
    pub worktree_dir: String,
    pub log_level: String,
    pub language: String,
    pub max_managed_sessions: usize,
    pub queue_mode: QueueMode,
    pub modules: ModulesConfig,
    pub harness: BTreeMap<String, HarnessConfigEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModulesConfig {
    pub text_helper: bool,
}

impl Default for ModulesConfig {
    fn default() -> Self {
        Self { text_helper: true }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HarnessConfigEntry {
    pub enabled: bool,
    pub path: String,
    /// Whose conversations are listed and whose program is preferred.
    pub source: HarnessSource,
}

impl Default for HarnessConfigEntry {
    fn default() -> Self {
        Self {
            enabled: true,
            path: String::new(),
            source: HarnessSource::Both,
        }
    }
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
            skydive_enabled: false,
            worktree_dir: "~/.rd-agent-hub/worktrees".to_string(),
            log_level: "info".to_string(),
            language: "system".to_string(),
            max_managed_sessions: DEFAULT_MAX_MANAGED_SESSIONS,
            queue_mode: QueueMode::Hub,
            modules: ModulesConfig::default(),
            harness: BTreeMap::new(),
        }
    }
}

impl HubConfig {
    pub fn load_or_create(paths: &HubPaths) -> HubResult<Self> {
        let cfg_path = paths.config_file();
        if cfg_path.exists() {
            let text = fs::read_to_string(&cfg_path)?;
            let parsed: HubConfig = toml::from_str(&text)
                .map_err(|e| HubError::Config(format!("failed to parse config.toml: {e}")))?;
            Ok(parsed)
        } else {
            let cfg = Self::default();
            cfg.save(paths)?;
            Ok(cfg)
        }
    }

    /// Reads `config.toml` without creating or modifying any files on disk.
    pub fn load_read_only(paths: &HubPaths) -> HubResult<Self> {
        let cfg_path = paths.config_file();
        if cfg_path.exists() {
            let text = fs::read_to_string(&cfg_path)?;
            let parsed: HubConfig = toml::from_str(&text)
                .map_err(|e| HubError::Config(format!("failed to parse config.toml: {e}")))?;
            Ok(parsed)
        } else {
            Ok(Self::default())
        }
    }

    pub fn save(&self, paths: &HubPaths) -> HubResult<()> {
        let text = toml::to_string_pretty(self)
            .map_err(|e| HubError::Config(format!("failed to serialize config.toml: {e}")))?;
        write_private_file(&paths.config_file(), text.as_bytes())
    }

    /// Computes effective cap for a device: the lower permission rank of global cap and device override.
    pub fn effective_cap(&self, device_cap: Option<NormMode>) -> NormMode {
        match device_cap {
            Some(dev) if dev.rank() < self.cap.rank() => dev,
            _ => self.cap,
        }
    }

    pub fn harness_key(id: HarnessId) -> &'static str {
        match id {
            HarnessId::Codex => "codex",
            HarnessId::Claude => "claude",
            HarnessId::Pi => "pi",
            HarnessId::Agy => "agy",
            HarnessId::Dsh => "dsh",
            HarnessId::Workbuddy => "workbuddy",
            HarnessId::Echo => "echo",
        }
    }

    pub fn is_harness_enabled(&self, id: HarnessId) -> bool {
        self.harness
            .get(Self::harness_key(id))
            .is_none_or(|e| e.enabled)
    }

    pub fn harness_source(&self, id: HarnessId) -> HarnessSource {
        self.harness
            .get(Self::harness_key(id))
            .map(|e| e.source)
            .unwrap_or_default()
    }

    /// The program an adapter should try first as far as the settings alone say: the user's own path, else the
    /// desktop app's engine when the user chose the desktop app. `probe::choose_engine` also compares versions.
    pub fn preferred_harness_path(&self, id: HarnessId) -> Option<PathBuf> {
        if let Some(p) = self.manual_harness_path(id) {
            return Some(crate::paths::expand_tilde(p));
        }
        (self.harness_source(id) == HarnessSource::Desktop)
            .then(|| hub_adapters::desktop_apps::bundled_engine(id))
            .flatten()
    }

    pub fn manual_harness_path(&self, id: HarnessId) -> Option<&str> {
        self.harness
            .get(Self::harness_key(id))
            .map(|e| e.path.trim())
            .filter(|s| !s.is_empty())
    }
}

/// Embedded fallback copy of workspace `compat.toml`.
pub const EMBEDDED_COMPAT_TOML: &str = include_str!("../../../compat.toml");

#[derive(Debug, Clone, Deserialize)]
struct CompatEntry {
    tested: String,
}

#[derive(Debug, Clone)]
pub struct CompatMatrix {
    ranges: BTreeMap<String, VersionReq>,
}

impl CompatMatrix {
    pub fn load_default() -> Self {
        Self::from_toml_str(EMBEDDED_COMPAT_TOML).unwrap_or_else(|_| Self {
            ranges: BTreeMap::new(),
        })
    }

    pub fn load_file(path: &Path) -> HubResult<Self> {
        let content = fs::read_to_string(path)?;
        Self::from_toml_str(&content)
    }

    pub fn from_toml_str(content: &str) -> HubResult<Self> {
        let parsed: BTreeMap<String, CompatEntry> = toml::from_str(content)
            .map_err(|e| HubError::Config(format!("failed to parse compat.toml: {e}")))?;
        let mut ranges = BTreeMap::new();
        for (name, entry) in parsed {
            let req = VersionReq::parse(&entry.tested).map_err(|e| {
                HubError::Config(format!(
                    "invalid semver range for {name} in compat.toml: {e}"
                ))
            })?;
            ranges.insert(name, req);
        }
        Ok(Self { ranges })
    }

    /// Returns `true` when the detected version is outside the tested range in `compat.toml`.
    /// Never rejects a harness; only toggles `HarnessInfo.untested` (03-hub.md section 4).
    pub fn is_untested(&self, id: HarnessId, version: &Version) -> bool {
        let key = HubConfig::harness_key(id);
        match self.ranges.get(key) {
            // A range never matches a pre-release of a version inside it, and DSH has only those.
            Some(req) => {
                let release = Version::new(version.major, version.minor, version.patch);
                !req.matches(version) && !req.matches(&release)
            }
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_and_partial_configs_default_the_global_cap_to_auto_edit() {
        assert_eq!(HubConfig::default().cap, NormMode::AutoEdit);
        let root = std::env::temp_dir().join(format!("rdhub-cfg-cap-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let paths = HubPaths::from_root(&root);
        // First run: no config.toml yet, the written file carries auto_edit.
        let created = HubConfig::load_or_create(&paths).unwrap();
        assert_eq!(created.cap, NormMode::AutoEdit);
        let text = fs::read_to_string(paths.config_file()).unwrap();
        assert!(text.contains("cap = \"auto_edit\""), "{text}");
        // An older config.toml without a `cap` key also reads as auto_edit.
        fs::write(paths.config_file(), "port = 9450\n").unwrap();
        assert_eq!(
            HubConfig::load_read_only(&paths).unwrap().cap,
            NormMode::AutoEdit
        );
        let _ = fs::remove_dir_all(&root);
    }
}
