//! Egress policy enforcement (SSRF protection for hosted/cloud execution).

use reqwest::Url;
use salt_error::{Result, SaltError};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};

/// Policy hook invoked before any outbound HTTP request is sent.
pub trait PolicyEnforcer: Send + Sync {
    /// Validates that the target URL is permitted by the active security policy.
    fn check_egress(&self, url: &str) -> Result<()>;
}

/// Permissive policy for local CLI execution where localhost/private targets are expected.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAllPolicy;

impl PolicyEnforcer for AllowAllPolicy {
    fn check_egress(&self, _url: &str) -> Result<()> {
        Ok(())
    }
}

/// Strict SSRF policy for hosted/cloud runners.
///
/// Blocks non-HTTP(S) schemes, `localhost`, `.local`/`.internal` hostnames,
/// loopback, RFC1918 private networks, link-local (`169.254.0.0/16`), and
/// IPv6 unique-local/link-local addresses.
#[derive(Debug, Default, Clone, Copy)]
pub struct SsrfPolicyEnforcer;

impl PolicyEnforcer for SsrfPolicyEnforcer {
    fn check_egress(&self, url: &str) -> Result<()> {
        let parsed = Url::parse(url)
            .map_err(|e| SaltError::policy(format!("invalid target URL `{url}`: {e}")))?;

        match parsed.scheme() {
            "http" | "https" => {}
            other => {
                return Err(SaltError::policy(format!(
                    "disallowed URL scheme `{other}`"
                )))
            }
        }

        let host = parsed
            .host_str()
            .ok_or_else(|| SaltError::policy("URL missing host"))?;
        let lower = host.to_ascii_lowercase();

        if lower == "localhost"
            || lower.ends_with(".localhost")
            || lower.ends_with(".local")
            || lower.ends_with(".internal")
        {
            return Err(SaltError::policy(format!(
                "blocked private/local host `{host}`"
            )));
        }

        // Strip brackets for IPv6 literals like `[::1]`.
        let ip_candidate = lower.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = ip_candidate.parse::<IpAddr>() {
            if is_disallowed_ip(ip) {
                return Err(SaltError::policy(format!(
                    "blocked private/reserved IP `{ip}`"
                )));
            }
        } else {
            // Resolve hostname and reject if any returned address is private/reserved.
            let port = parsed.port_or_known_default().unwrap_or(80);
            if let Ok(addrs) = (host, port).to_socket_addrs() {
                for addr in addrs {
                    if is_disallowed_ip(addr.ip()) {
                        return Err(SaltError::policy(format!(
                            "host `{host}` resolved to blocked IP `{}`",
                            addr.ip()
                        )));
                    }
                }
            }
        }

        Ok(())
    }
}

fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_v4(v4),
        IpAddr::V6(v6) => is_disallowed_v6(v6),
    }
}

fn is_disallowed_v4(ip: Ipv4Addr) -> bool {
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_unspecified()
        || ip.is_multicast()
        // Carrier-grade NAT 100.64.0.0/10
        || (ip.octets()[0] == 100 && (ip.octets()[1] & 0b1100_0000) == 64)
}

fn is_disallowed_v6(ip: Ipv6Addr) -> bool {
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        // Unique local (fc00::/7) or link-local (fe80::/10)
        || (ip.segments()[0] & 0xfe00) == 0xfc00
        || (ip.segments()[0] & 0xffc0) == 0xfe80
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_policy_blocks_localhost_and_metadata() {
        let policy = SsrfPolicyEnforcer;
        assert!(policy.check_egress("http://127.0.0.1:8080/admin").is_err());
        assert!(policy.check_egress("http://169.254.169.254/latest/meta-data/").is_err());
        assert!(policy.check_egress("http://10.0.0.5/internal").is_err());
        assert!(policy.check_egress("http://localhost:3000").is_err());
        assert!(policy.check_egress("http://[::1]:8080/").is_err());
        assert!(policy.check_egress("file:///etc/passwd").is_err());
    }

    #[test]
    fn ssrf_policy_allows_public_https() {
        let policy = SsrfPolicyEnforcer;
        assert!(policy.check_egress("https://httpbin.org/get").is_ok());
    }
}
