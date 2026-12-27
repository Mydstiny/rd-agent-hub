use crate::config::{CompatMatrix, HubConfig};
use crate::paths::HubPaths;
use hub_adapters::{HarnessAdapter, LoginEnv, ProbeResult};
use hub_proto::{Capabilities, HarnessApp, HarnessError, HarnessId, HarnessInfo, HarnessState};
use semver::Version;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

pub const REAL_HARNESSES: [HarnessId; 6] = [
    HarnessId::Codex,
    HarnessId::Claude,
    HarnessId::Pi,
    HarnessId::Agy,
    HarnessId::Dsh,
    HarnessId::Workbuddy,
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DoctorHarnessReport {
    pub id: HarnessId,
    pub installed: bool,
    pub enabled: bool,
    pub adapter_registered: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub executable: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub untested: bool,
    pub state: HarnessState,
}

pub fn harness_binary_name(id: HarnessId) -> Option<&'static str> {
    match id {
        HarnessId::Codex => Some("codex"),
        HarnessId::Claude => Some("claude"),
        HarnessId::Pi => Some("pi"),
        HarnessId::Agy => Some("agy"),
        HarnessId::Dsh => Some("dsh"),
        // Lives inside the desktop app, not on PATH; only its adapter can find it.
        HarnessId::Workbuddy | HarnessId::Echo => None,
    }
}

/// Locates a binary passively using manual override -> captured PATH -> standard candidate directories.
pub fn locate_binary(bin_name: &str, manual_path: Option<&str>, env: &LoginEnv) -> Option<PathBuf> {
    if let Some(manual) = manual_path {
        let trimmed = manual.trim();
        if !trimmed.is_empty() {
            let p = crate::paths::expand_tilde(trimmed);
            if is_executable_file(&p) {
                return Some(p);
            }
        }
    }

    if let Some(path_var) = env.get("PATH") {
        for dir in std::env::split_paths(path_var) {
            for candidate in exe_candidates(&dir, bin_name) {
                if is_executable_file(&candidate) {
                    return Some(candidate);
                }
            }
        }
    }

    for dir in fallback_bin_dirs() {
        for candidate in exe_candidates(&dir, bin_name) {
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }

    None
}

fn fallback_bin_dirs() -> Vec<PathBuf> {
    let mut dirs = vec![
        PathBuf::from("/opt/homebrew/bin"),
        PathBuf::from("/usr/local/bin"),
    ];
    if let Some(home) = dirs::home_dir() {
        dirs.push(home.join(".local/bin"));
        dirs.push(home.join(".npm-global/bin"));
        dirs.push(home.join(".bun/bin"));
        dirs.push(home.join(".volta/bin"));
    }
    #[cfg(target_os = "windows")]
    if let Some(data) = dirs::data_dir() {
        dirs.push(data.join("npm"));
    }
    dirs
}

pub fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(windows)]
    {
        // npm installs an extensionless POSIX shell script next to `tool.cmd`; spawning it fails
        // with error 193, so only real Windows launchers count.
        path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
            ["exe", "cmd", "bat", "com"]
                .iter()
                .any(|x| e.eq_ignore_ascii_case(x))
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        true
    }
}

/// File names to try for `bin_name` inside one directory: on Windows the launcher extensions in
/// PATHEXT order (`.exe` first), elsewhere the bare name.
fn exe_candidates(dir: &Path, bin_name: &str) -> Vec<PathBuf> {
    #[cfg(windows)]
    {
        if Path::new(bin_name).extension().is_some() {
            return vec![dir.join(bin_name)];
        }
        ["exe", "cmd", "bat", "com"]
            .iter()
            .map(|ext| dir.join(format!("{bin_name}.{ext}")))
            .collect()
    }
    #[cfg(not(windows))]
    {
        vec![dir.join(bin_name)]
    }
}

/// Runs `<exe> --version` passively (5s timeout). Never triggers login or sends messages.
pub async fn probe_binary_version(exe: &Path, env: &LoginEnv) -> Option<String> {
    let mut cmd = Command::new(exe);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd.env_clear();
    for (k, v) in env.iter() {
        cmd.env(k, v);
    }

    let output = tokio::time::timeout(VERSION_PROBE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = if !stdout.trim().is_empty() {
        stdout.trim()
    } else {
        stderr.trim()
    };
    if combined.is_empty() {
        return None;
    }

    if let Some(ver) = parse_semver_from_output(combined) {
        Some(ver.to_string())
    } else {
        combined.lines().next().map(|l| l.trim().to_string())
    }
}

/// Extracts the first SemVer version token from `--version` output (handles prefixes like `v1.4.0`, `codex-cli 0.171.0`, `0.1.2-rc.1`).
pub fn parse_semver_from_output(text: &str) -> Option<Version> {
    for raw_token in text.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ',' | ';')) {
        let token = raw_token.trim().trim_start_matches('v');
        if token.is_empty() || !token.as_bytes()[0].is_ascii_digit() {
            continue;
        }
        if let Ok(ver) = Version::parse(token) {
            return Some(ver);
        }
    }
    None
}

/// Passively probes one registered harness.
pub async fn probe_one_harness(
    config: &HubConfig,
    compat: &CompatMatrix,
    env: &LoginEnv,
    adapter: &dyn HarnessAdapter,
) -> (HarnessInfo, DoctorHarnessReport) {
    let id = adapter.id();
    let enabled = config.is_harness_enabled(id);
    let mut pr = adapter.probe(env).await;
    if let Some(ver) = pr.version.as_deref().and_then(parse_semver_from_output) {
        pr.untested = compat.is_untested(id, &ver);
    }
    let report = DoctorHarnessReport {
        id,
        installed: pr.installed,
        enabled,
        adapter_registered: true,
        executable: pr
            .executable
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        version: pr.version.clone(),
        untested: pr.untested,
        state: pr.state,
    };
    (probe_result_to_info(pr, config, env), report)
}

/// Passively probes all real harnesses and any registered adapters (such as `EchoAdapter` in `dev-echo`).
pub async fn probe_all_harnesses(
    config: &HubConfig,
    compat: &CompatMatrix,
    env: &LoginEnv,
    adapters: &HashMap<HarnessId, Arc<dyn HarnessAdapter>>,
) -> (Vec<HarnessInfo>, Vec<DoctorHarnessReport>) {
    let mut infos = Vec::new();
    let mut reports = Vec::new();

    for id in REAL_HARNESSES {
        let enabled = config.is_harness_enabled(id);
        if let Some(adapter) = adapters.get(&id) {
            let (info, report) = probe_one_harness(config, compat, env, adapter.as_ref()).await;
            reports.push(report);
            infos.push(info);
        } else {
            let bin_name = harness_binary_name(id).unwrap_or("");
            let manual = config.manual_harness_path(id);
            let exe = locate_binary(bin_name, manual, env);
            let (installed, version, untested) = if let Some(ref exe_path) = exe {
                let ver_str = probe_binary_version(exe_path, env).await;
                let untested = ver_str
                    .as_deref()
                    .and_then(parse_semver_from_output)
                    .is_some_and(|v| compat.is_untested(id, &v));
                (true, ver_str, untested)
            } else {
                (false, None, false)
            };
            let state = HarnessState::Missing;
            reports.push(DoctorHarnessReport {
                id,
                installed,
                enabled,
                adapter_registered: false,
                executable: exe.as_ref().map(|p| p.to_string_lossy().into_owned()),
                version: version.clone(),
                untested,
                state,
            });
            infos.push(HarnessInfo {
                id,
                installed,
                enabled,
                version,
                untested: if untested { Some(true) } else { None },
                state,
                error: None,
                caps: Capabilities::default(),
                models: None,
                apps: Vec::new(),
                source: config.harness_source(id),
            });
        }
    }

    // Include dev-echo adapter if registered (only present under `test` or `feature = "dev-echo"`).
    if let Some(echo_adapter) = adapters.get(&HarnessId::Echo) {
        let enabled = config.is_harness_enabled(HarnessId::Echo);
        let pr = echo_adapter.probe(env).await;
        reports.push(DoctorHarnessReport {
            id: HarnessId::Echo,
            installed: pr.installed,
            enabled,
            adapter_registered: true,
            executable: None,
            version: pr.version.clone(),
            untested: false,
            state: pr.state,
        });
        infos.push(probe_result_to_info(pr, config, env));
    }

    (infos, reports)
}

/// Which of the engine's apps are on this computer.
fn installed_apps(
    id: HarnessId,
    executable: Option<&Path>,
    config: &HubConfig,
    env: &LoginEnv,
) -> Vec<HarnessApp> {
    let mut apps = Vec::new();
    let on_path = harness_binary_name(id)
        .and_then(|bin| locate_binary(bin, config.manual_harness_path(id), env))
        .or_else(|| {
            executable
                .filter(|_| harness_binary_name(id).is_some())
                .map(Path::to_path_buf)
        });
    if on_path.is_some() && on_path != hub_adapters::desktop_apps::bundled_engine(id) {
        apps.push(HarnessApp::Cli);
    }
    if hub_adapters::desktop_apps::is_installed(id) {
        apps.push(HarnessApp::Desktop);
    }
    apps
}

fn probe_result_to_info(pr: ProbeResult, config: &HubConfig, env: &LoginEnv) -> HarnessInfo {
    HarnessInfo {
        apps: installed_apps(pr.id, pr.executable.as_deref(), config, env),
        source: config.harness_source(pr.id),
        id: pr.id,
        installed: pr.installed,
        enabled: config.is_harness_enabled(pr.id),
        version: pr.version,
        untested: if pr.untested { Some(true) } else { None },
        state: pr.state,
        error: pr.error.map(|code| HarnessError { code }),
        caps: pr.caps,
        models: if pr.models.is_empty() {
            None
        } else {
            Some(pr.models)
        },
    }
}

pub fn has_gh_cli(env: &LoginEnv) -> bool {
    locate_binary("gh", None, env).is_some()
}

/// Passively probes all built-in harnesses strictly read-only (no DB writes, no lock required).
pub async fn probe_harnesses_read_only(
    paths: &HubPaths,
    config: &HubConfig,
    compat: &CompatMatrix,
    env: &LoginEnv,
) -> Vec<DoctorHarnessReport> {
    let mut adapters: HashMap<HarnessId, Arc<dyn HarnessAdapter>> = HashMap::new();
    adapters.insert(
        HarnessId::Codex,
        Arc::new(hub_adapters::codex::CodexAdapter::new(
            config
                .manual_harness_path(HarnessId::Codex)
                .map(ToString::to_string),
        )),
    );
    adapters.insert(
        HarnessId::Claude,
        Arc::new(hub_adapters::claude::ClaudeAdapter::new(
            config
                .manual_harness_path(HarnessId::Claude)
                .map(ToString::to_string),
        )),
    );
    adapters.insert(
        HarnessId::Pi,
        Arc::new(hub_adapters::pi::PiAdapter::new(
            config
                .manual_harness_path(HarnessId::Pi)
                .map(ToString::to_string),
        )),
    );
    adapters.insert(
        HarnessId::Agy,
        Arc::new(hub_adapters::agy::AgyAdapter::new(
            config
                .manual_harness_path(HarnessId::Agy)
                .map(ToString::to_string),
        )),
    );
    adapters.insert(
        HarnessId::Dsh,
        Arc::new(hub_adapters::dsh::DshAdapter::new(
            config
                .manual_harness_path(HarnessId::Dsh)
                .map(ToString::to_string),
        )),
    );
    adapters.insert(
        HarnessId::Workbuddy,
        Arc::new(hub_adapters::workbuddy::WorkBuddyAdapter::new(
            hub_adapters::shared_manual_path_single(
                HarnessId::Workbuddy,
                config
                    .manual_harness_path(HarnessId::Workbuddy)
                    .map(ToString::to_string),
            ),
            paths.workbuddy_auth_file(),
        )),
    );
    #[cfg(feature = "dev-echo")]
    {
        adapters.insert(
            HarnessId::Echo,
            Arc::new(hub_adapters::testing::echo::EchoAdapter::new()),
        );
    }
    let (_, reports) = probe_all_harnesses(config, compat, env, &adapters).await;
    reports
}
