use crate::error::{HubError, HubResult};
use crate::network::current_host_os;
use hub_proto::{HostOs, MDNS_SERVICE_TYPE, PROTOCOL_VERSION};
use mdns_sd::{ServiceDaemon, ServiceInfo};
use std::collections::HashMap;

pub struct MdnsAdvertiser {
    daemon: ServiceDaemon,
    fullname: String,
    instance_name: String,
    host_name: String,
    port: u16,
    instance_id: String,
    display_name: String,
}

impl MdnsAdvertiser {
    pub fn start(
        instance_id: &str,
        display_name: &str,
        port: u16,
        discovery_pairing: bool,
    ) -> HubResult<Self> {
        let daemon = ServiceDaemon::new()
            .map_err(|e| HubError::Internal(format!("mdns daemon init failed: {e}")))?;
        let trimmed_name = truncate_utf8_bytes(display_name, 40);
        let instance_name = if trimmed_name.is_empty() {
            format!("rdhub-{instance_id}")
        } else {
            trimmed_name.clone()
        };
        let host_name = format!("hub-{instance_id}.local.");
        let props = build_txt_properties(instance_id, &trimmed_name, discovery_pairing);

        let info = ServiceInfo::new(
            MDNS_SERVICE_TYPE,
            &instance_name,
            &host_name,
            "",
            port,
            props,
        )
        .map_err(|e| HubError::Internal(format!("mdns service info error: {e}")))?
        .enable_addr_auto();

        let fullname = info.get_fullname().to_string();
        daemon
            .register(info)
            .map_err(|e| HubError::Internal(format!("mdns register failed: {e}")))?;

        Ok(Self {
            daemon,
            fullname,
            instance_name,
            host_name,
            port,
            instance_id: instance_id.to_string(),
            display_name: trimmed_name,
        })
    }

    pub fn update_pair_flag(&mut self, discovery_pairing: bool) -> HubResult<()> {
        let props = build_txt_properties(&self.instance_id, &self.display_name, discovery_pairing);
        let info = ServiceInfo::new(
            MDNS_SERVICE_TYPE,
            &self.instance_name,
            &self.host_name,
            "",
            self.port,
            props,
        )
        .map_err(|e| HubError::Internal(format!("mdns service info update error: {e}")))?
        .enable_addr_auto();
        self.fullname = info.get_fullname().to_string();
        self.daemon
            .register(info)
            .map_err(|e| HubError::Internal(format!("mdns re-register failed: {e}")))?;
        Ok(())
    }

    pub fn fullname(&self) -> &str {
        &self.fullname
    }

    pub fn stop(self) {
        let _ = self.daemon.unregister(&self.fullname);
        let _ = self.daemon.shutdown();
    }
}

pub fn build_txt_properties(
    instance_id: &str,
    display_name: &str,
    discovery_pairing: bool,
) -> HashMap<String, String> {
    let os_str = match current_host_os() {
        HostOs::Mac => "mac",
        HostOs::Win => "win",
        HostOs::Linux => "linux",
    };
    let mut props = HashMap::new();
    props.insert("v".to_string(), PROTOCOL_VERSION.to_string());
    props.insert("id".to_string(), instance_id.to_string());
    props.insert("n".to_string(), truncate_utf8_bytes(display_name, 40));
    props.insert("os".to_string(), os_str.to_string());
    props.insert(
        "pair".to_string(),
        if discovery_pairing { "1" } else { "0" }.to_string(),
    );
    props
}

/// Truncates a string to at most `max_bytes` bytes on a valid UTF-8 character boundary.
pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = 0;
    for (idx, ch) in s.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    s[..end].to_string()
}
