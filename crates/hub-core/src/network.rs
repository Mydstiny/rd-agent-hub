use hub_proto::{HostOs, PairAddress, PairAddressKind};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Returns `true` only for loopback, RFC1918 private IPv4, CGNAT (100.64/10),
/// and IPv6 ULA (`fc00::/7`). Rejects link-local (`169.254/16`, `fe80::/10`) and all public IPs
/// (03-hub.md section 6, 07-security-privacy.md section 1).
pub fn is_allowed_peer_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_allowed_ipv4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_allowed_ipv4(mapped);
            }
            is_allowed_ipv6(v6)
        }
    }
}

fn is_allowed_ipv4(v4: Ipv4Addr) -> bool {
    let [a, b, _, _] = v4.octets();
    // Loopback 127.0.0.0/8
    if a == 127 {
        return true;
    }
    // Reject link-local 169.254.0.0/16 explicitly
    if a == 169 && b == 254 {
        return false;
    }
    // RFC1918: 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16
    if a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) {
        return true;
    }
    // CGNAT / Tailscale: 100.64.0.0/10
    if a == 100 && (64..=127).contains(&b) {
        return true;
    }
    false
}

fn is_allowed_ipv6(v6: Ipv6Addr) -> bool {
    if v6.is_loopback() {
        return true;
    }
    let seg0 = v6.segments()[0];
    // Reject link-local fe80::/10 explicitly
    if (seg0 & 0xffc0) == 0xfe80 {
        return false;
    }
    // ULA fc00::/7
    (seg0 & 0xfe00) == 0xfc00
}

pub fn current_host_os() -> HostOs {
    #[cfg(target_os = "macos")]
    {
        HostOs::Mac
    }
    #[cfg(target_os = "windows")]
    {
        HostOs::Win
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        HostOs::Linux
    }
}

pub fn local_host_name() -> String {
    if let Ok(name) = std::env::var("HOSTNAME")
        && !name.trim().is_empty()
    {
        return name.trim().to_string();
    }
    if let Ok(name) = std::env::var("COMPUTERNAME")
        && !name.trim().is_empty()
    {
        return name.trim().to_string();
    }
    #[cfg(unix)]
    {
        if let Ok(out) = std::process::Command::new("hostname").output()
            && out.status.success()
        {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !s.is_empty() {
                return s.trim_end_matches(".local").to_string();
            }
        }
    }
    "RD Agent Hub".to_string()
}

/// Discovers non-loopback LAN and virtual-mesh IP addresses on this host (up to 8,
/// ordered LAN first, then Tailscale / EasyTier / WireGuard / Other).
pub fn discover_local_addresses() -> Vec<PairAddress> {
    let Ok(ifaces) = if_addrs::get_if_addrs() else {
        return Vec::new();
    };

    let mut entries: Vec<(u8, PairAddress)> = Vec::new();
    let mut seen_hosts = std::collections::HashSet::new();

    for iface in ifaces {
        if iface.is_loopback() {
            continue;
        }
        let ip = iface.ip();
        if !is_allowed_peer_ip(ip) {
            continue;
        }
        let host = ip.to_string();
        if !seen_hosts.insert(host.clone()) {
            continue;
        }

        let name_lower = iface.name.to_ascii_lowercase();
        let (priority, kind) = classify_interface(&name_lower, ip);
        entries.push((
            priority,
            PairAddress {
                t: kind,
                h: host,
                d: None,
            },
        ));
    }

    entries.sort_by_key(|(prio, addr)| (*prio, addr.h.clone()));
    entries.into_iter().take(8).map(|(_, a)| a).collect()
}

fn is_easytier_iface(name_lower: &str) -> bool {
    if name_lower.contains("easytier") {
        return true;
    }
    if name_lower == "et" || name_lower.starts_with("et-") || name_lower.starts_with("et_") {
        return true;
    }
    if let Some(rest) = name_lower.strip_prefix("et") {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

fn classify_interface(name_lower: &str, ip: IpAddr) -> (u8, PairAddressKind) {
    if let IpAddr::V4(v4) = ip {
        let [a, b, _, _] = v4.octets();
        // Check explicit EasyTier and WireGuard interface names before CGNAT/utun heuristics
        // because EasyTier and WireGuard tunnels may also use 100.64.0.0/10 or RFC1918 ranges.
        // Never misclassify Linux Ethernet (`eth0`, `eth1`) or macOS (`en0`) as EasyTier (P1-10).
        if is_easytier_iface(name_lower) || (a == 10 && b == 126) {
            return (2, PairAddressKind::Easytier);
        }
        if name_lower.contains("wg") || name_lower.contains("wireguard") {
            return (3, PairAddressKind::Wireguard);
        }
        if a == 100 && (64..=127).contains(&b) {
            return (1, PairAddressKind::Tailscale);
        }
        if name_lower.starts_with("utun") || name_lower.starts_with("tun") {
            return (4, PairAddressKind::Other);
        }
        return (0, PairAddressKind::Lan);
    }
    // IPv6 ULA
    if let IpAddr::V6(v6) = ip {
        let segs = v6.segments();
        // Tailscale IPv6 ULA prefix: fd7a:115c:a1e0::/48
        if segs[0] == 0xfd7a && segs[1] == 0x115c && segs[2] == 0xa1e0 {
            return (5, PairAddressKind::Tailscale);
        }
    }
    if is_easytier_iface(name_lower) {
        (6, PairAddressKind::Easytier)
    } else if name_lower.contains("wg") || name_lower.contains("wireguard") {
        (7, PairAddressKind::Wireguard)
    } else if name_lower.contains("tailscale") {
        (5, PairAddressKind::Tailscale)
    } else if name_lower.starts_with("utun") || name_lower.starts_with("tun") {
        (8, PairAddressKind::Other)
    } else {
        (4, PairAddressKind::Lan)
    }
}

/// Discovers local IP addresses suitable for inclusion in the Server TLS certificate SANs.
pub fn server_cert_san_ips() -> Vec<IpAddr> {
    let mut ips = vec![
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ];
    for addr in discover_local_addresses() {
        if let Ok(ip) = addr.h.parse::<IpAddr>()
            && !ips.contains(&ip)
        {
            ips.push(ip);
        }
    }
    ips
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_lan_and_virtual_mesh_interfaces() {
        assert_eq!(
            classify_interface("en1", IpAddr::V4(Ipv4Addr::new(192, 168, 31, 186))),
            (0, PairAddressKind::Lan)
        );
        assert_eq!(
            classify_interface("eth0", IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))),
            (0, PairAddressKind::Lan)
        );
        assert_eq!(
            classify_interface(
                "eth1",
                IpAddr::V6(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1))
            ),
            (4, PairAddressKind::Lan)
        );
        assert_eq!(
            classify_interface("utun6", IpAddr::V4(Ipv4Addr::new(100, 120, 59, 60))),
            (1, PairAddressKind::Tailscale)
        );
        assert_eq!(
            classify_interface("et0", IpAddr::V4(Ipv4Addr::new(10, 126, 0, 5))),
            (2, PairAddressKind::Easytier)
        );
        assert_eq!(
            classify_interface("easytier0", IpAddr::V4(Ipv4Addr::new(100, 64, 0, 2))),
            (2, PairAddressKind::Easytier)
        );
        assert_eq!(
            classify_interface("wg0", IpAddr::V4(Ipv4Addr::new(10, 200, 0, 1))),
            (3, PairAddressKind::Wireguard)
        );
        assert!(is_allowed_peer_ip(IpAddr::V4(Ipv4Addr::new(
            100, 120, 59, 60
        ))));
        assert!(!is_allowed_peer_ip(IpAddr::V4(Ipv4Addr::new(
            198, 18, 0, 1
        ))));
        assert!(!is_allowed_peer_ip(IpAddr::V4(Ipv4Addr::new(
            169, 254, 1, 10
        ))));
    }
}
