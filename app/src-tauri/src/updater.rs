use semver::Version;
use serde::{Deserialize, Serialize};
use std::env;
use std::time::Duration;

const DEFAULT_PRIMARY_MANIFEST_URL: &str =
    "https://github.com/remotedesktop/rd-agent-hub/releases/latest/download/latest.json";
const DEFAULT_MIRROR_MANIFEST_URL: &str =
    "https://gitee.com/remotedesktop/rd-agent-hub/releases/download/latest/latest.json";
const UPDATE_CHECK_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateInfoDto {
    pub current_version: String,
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub download_url: Option<String>,
    pub notes: Option<String>,
    pub checked_at: i64,
    pub active_sessions_warning: bool,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UpdateManifest {
    version: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    notes: Option<String>,
}

/// Passively checks GitHub Releases + Gitee mirror `latest.json` (notify-only, never auto-installs).
pub async fn check_for_updates(active_sessions_count: usize) -> UpdateInfoDto {
    let current = env!("CARGO_PKG_VERSION").to_string();
    let checked_at = hub_core::storage::now_ms();

    if env::var("RD_AGENT_HUB_DISABLE_UPDATE_CHECK").is_ok_and(|v| v == "1" || v == "true") {
        return UpdateInfoDto {
            current_version: current,
            latest_version: None,
            update_available: false,
            download_url: None,
            notes: None,
            checked_at,
            active_sessions_warning: active_sessions_count > 0,
            error: None,
        };
    }

    let primary = env::var("RD_AGENT_HUB_UPDATE_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_PRIMARY_MANIFEST_URL.to_string());
    let mirror = env::var("RD_AGENT_HUB_UPDATE_MIRROR_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_MIRROR_MANIFEST_URL.to_string());

    let client = match reqwest::Client::builder()
        .timeout(UPDATE_CHECK_TIMEOUT)
        .user_agent(format!("rd-agent-hub/{current}"))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return UpdateInfoDto {
                current_version: current,
                latest_version: None,
                update_available: false,
                download_url: None,
                notes: None,
                checked_at,
                active_sessions_warning: active_sessions_count > 0,
                error: Some(format!("update client init failed: {e}")),
            };
        }
    };

    let mut last_err = None;
    for url in [primary, mirror] {
        match fetch_manifest(&client, &url).await {
            Ok(manifest) => {
                let latest_str = manifest.version.trim().trim_start_matches('v').to_string();
                let update_available = match (Version::parse(&current), Version::parse(&latest_str))
                {
                    (Ok(cur), Ok(lat)) => lat > cur,
                    _ => false,
                };
                return UpdateInfoDto {
                    current_version: current,
                    latest_version: Some(latest_str),
                    update_available,
                    download_url: manifest.url,
                    notes: manifest.notes,
                    checked_at,
                    active_sessions_warning: active_sessions_count > 0,
                    error: None,
                };
            }
            Err(e) => last_err = Some(e),
        }
    }

    UpdateInfoDto {
        current_version: current,
        latest_version: None,
        update_available: false,
        download_url: None,
        notes: None,
        checked_at,
        active_sessions_warning: active_sessions_count > 0,
        error: last_err,
    }
}

async fn fetch_manifest(client: &reqwest::Client, url: &str) -> Result<UpdateManifest, String> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status().as_u16()));
    }
    resp.json::<UpdateManifest>()
        .await
        .map_err(|e| format!("invalid manifest JSON: {e}"))
}
