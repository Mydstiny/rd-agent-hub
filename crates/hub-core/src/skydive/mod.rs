//! Optional local Mac controls. They never create a harness, infer a turn, or write a chat log.
use crate::runtime::{ConnKey, HubRuntime};
use axum::Json;
use hub_proto::{ConnectionScope, DeviceRole, NormMode};
use serde_json::{Value, json};
use std::sync::Arc;

#[cfg(target_os = "macos")]
mod mac;
#[cfg(target_os = "macos")]
pub(crate) use mac::Bridge;

/// The app the instructions go to; the only one the Hub needs to control for them.
pub(crate) const BUNDLE_ID: &str = "com.openai.sky.dive";
/// The same, for the menu-bar app's native code.
pub const SKYDIVE_BUNDLE_ID: &std::ffi::CStr = c"com.openai.sky.dive";

type Code = &'static str;

impl HubRuntime {
    /// Only the local menu-bar app exposes this setting, including on upgrades.
    pub fn set_skydive_enabled(&self, enabled: bool) -> crate::HubResult<()> {
        if enabled && !cfg!(target_os = "macos") {
            return Err(crate::HubError::Config("Skydive requires macOS".into()));
        }
        let mut config = self.config.write().unwrap();
        let mut next = config.clone();
        next.skydive_enabled = enabled;
        let result = next.save(&self.paths);
        // Even a failed disk write must stop a live session when turning off.
        if result.is_ok() || !enabled {
            *config = next;
        }
        drop(config);
        #[cfg(target_os = "macos")]
        if !enabled {
            self.skydive.disconnect();
        }
        result
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Lease {
    device: String,
    fingerprint: String,
    connection: String,
    #[cfg(target_os = "macos")]
    generation: u64,
}

impl Lease {
    pub(crate) fn acquire(
        rt: &HubRuntime,
        device: String,
        fingerprint: String,
    ) -> Result<Self, Code> {
        let mut lease = Self {
            device,
            fingerprint,
            connection: String::new(),
            #[cfg(target_os = "macos")]
            generation: rt.skydive.generation(),
        };
        lease.connection = lease.current_connection(rt)?;
        Ok(lease)
    }

    fn current_connection(&self, rt: &HubRuntime) -> Result<String, Code> {
        let (device, _) = rt
            .verify_device_fingerprint_active(&self.device, &self.fingerprint)
            .map_err(|_| "FORBIDDEN")?;
        if device.role != DeviceRole::Operator {
            return Err("FORBIDDEN");
        }
        let cfg = rt.config.read().unwrap();
        if cfg.paused {
            return Err("FORBIDDEN");
        }
        if cfg.effective_cap(device.cap) != NormMode::Full {
            return Err("FULL_REQUIRED");
        }
        if !cfg!(target_os = "macos") {
            return Err("UNSUPPORTED");
        }
        if !cfg.skydive_enabled {
            return Err("DISABLED");
        }
        drop(cfg);
        let key = ConnKey::new(&self.device, ConnectionScope::Full);
        let connections = rt.connections.read().unwrap();
        let live = connections.get(&key).ok_or("FORBIDDEN")?;
        if live.peer_fingerprint != self.fingerprint
            || *live.cancel_tx.borrow()
            || live.cancel_tx.is_closed()
        {
            return Err("FORBIDDEN");
        }
        Ok(live.conn_id.clone())
    }

    fn check(&self, rt: &HubRuntime) -> Result<(), Code> {
        #[cfg(target_os = "macos")]
        if self.generation != rt.skydive.generation() {
            return Err("EXPIRED");
        }
        if self.connection != self.current_connection(rt)? {
            return Err("EXPIRED");
        }
        Ok(())
    }
}

pub(crate) fn failure(code: Code) -> Json<Value> {
    Json(json!({"ok":false,"code":code}))
}

pub(crate) async fn dispatch(rt: Arc<HubRuntime>, lease: Lease, bytes: Vec<u8>) -> Json<Value> {
    if let Err(code) = lease.check(&rt) {
        return failure(code);
    }
    #[cfg(target_os = "macos")]
    {
        let Ok(request) = serde_json::from_slice::<mac::Request>(&bytes) else {
            return failure("BAD_REQUEST");
        };
        // Do not let slow AX or HAL calls occupy the async executor.
        let Ok(guard) = Arc::clone(&rt.skydive.slots).try_acquire_owned() else {
            return failure("BUSY");
        };
        match tokio::task::spawn_blocking(move || {
            let _guard = guard;
            lease.check(&rt)?;
            rt.skydive.handle(&rt, &lease, request)
        })
        .await
        {
            Ok(Ok(body)) => Json(body),
            Ok(Err(code)) => failure(code),
            Err(_) => failure("OUTCOME_UNKNOWN"),
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = bytes;
        failure("UNSUPPORTED")
    }
}
