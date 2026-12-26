//! Host filter patterns for the allow and block lists

use std::net::{IpAddr, Ipv4Addr};

/// Strip port from a host string (e.g., "example.com:8080" -> "example.com").
/// Handles IPv4/hostname with optional port, IPv6 bracket notation
/// (e.g., "[::1]:8080"), and bare IPv6 (e.g., "::1").
fn strip_host_port(host: &str) -> &str {
    // IPv6 in brackets: [::1]:port or [::1]
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split_once(']').map(|(addr, _)| addr).unwrap_or(rest);
    }
    // Bare IPv6: contains multiple colons, not host:port
    if host.bytes().filter(|&b| b == b':').count() > 1 {
        return host;
    }
    // IPv4 or hostname with optional port
    host.rsplit_once(':').map(|(h, _)| h).unwrap_or(host)
}

/// "example.com." is the fully qualified spelling of "example.com"
fn strip_root_dot(host: &str) -> &str {
    host.strip_suffix('.').unwrap_or(host)
}

fn parse_ip(host: &str) -> Option<IpAddr> {
    // to_canonical: "::ffff:1.2.3.4" connects to 1.2.3.4
    host.parse::<IpAddr>().ok().map(|ip| ip.to_canonical())
}

/// The part of a pattern that is compared: "*.example.com", ".example.com" and
/// "example.com" are equivalent, as are "[::1]" and "::1".
fn pattern_host(pattern: &str) -> &str {
    let pattern = pattern
        .strip_prefix("*.")
        .or_else(|| pattern.strip_prefix('.'))
        .unwrap_or(pattern);
    let pattern = pattern
        .strip_prefix('[')
        .and_then(|p| p.strip_suffix(']'))
        .unwrap_or(pattern);
    strip_root_dot(pattern)
}

/// Whether a pattern can match anything at all. Rejects patterns with a scheme, port,
/// path or inner wildcard, which would otherwise silently disable a filter.
pub fn is_valid_pattern(pattern: &str) -> bool {
    let host = pattern_host(pattern);
    parse_ip(host).is_some()
        || (!host.is_empty()
            && !is_ambiguous_ip(host)
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')))
}

/// Match a hostname against a pattern using exact match or subdomain suffix.
/// Pattern "example.com" matches "example.com" and "sub.example.com"
/// but NOT "evil-example.com". IP addresses are compared by value.
/// Comparison is case-insensitive per RFC 4343 (DNS Name Case Insensitivity).
pub fn host_matches(host: &str, pattern: &str) -> bool {
    let host = strip_root_dot(strip_host_port(host)).as_bytes();
    let pattern = pattern_host(pattern);
    let host_ip = std::str::from_utf8(host).ok().and_then(parse_ip);
    if let (Some(host_ip), Some(pattern_ip)) = (host_ip, parse_ip(pattern)) {
        return host_ip == pattern_ip;
    }

    let pattern = pattern.as_bytes();
    let Some(prefix_len) = host.len().checked_sub(pattern.len()) else {
        return false;
    };
    let (prefix, suffix) = host.split_at(prefix_len);
    suffix.eq_ignore_ascii_case(pattern) && (prefix.is_empty() || prefix.ends_with(b"."))
}

/// Detect numeric spellings such as "2130706433", "0x7f.1" or "127.1". The system
/// resolver turns them into IPv4 addresses, so they would slip past an IP filter.
pub fn is_ambiguous_ip(host: &str) -> bool {
    let host = strip_root_dot(strip_host_port(host));
    if host.contains(':') || host.parse::<Ipv4Addr>().is_ok() {
        return false;
    }
    let last_label = host.rsplit('.').next().unwrap_or(host);
    let hex_digits = last_label
        .strip_prefix("0x")
        .or_else(|| last_label.strip_prefix("0X"));
    match hex_digits {
        Some(digits) => digits.bytes().all(|b| b.is_ascii_hexdigit()),
        None => !last_label.is_empty() && last_label.bytes().all(|b| b.is_ascii_digit()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_equivalent_spellings() {
        for pattern in [
            "example.com",
            ".example.com",
            "*.example.com",
            "Example.com.",
        ] {
            assert!(is_valid_pattern(pattern), "{}", pattern);
            for host in [
                "example.com",
                "a.example.com",
                "example.com.",
                "EXAMPLE.com.:80",
            ] {
                assert!(host_matches(host, pattern), "{} {}", host, pattern);
            }
            assert!(!host_matches("evil-example.com", pattern));
        }
    }

    #[test]
    fn test_ip_addresses_match_by_value() {
        for host in ["[::ffff:169.254.169.254]", "169.254.169.254:80"] {
            assert!(host_matches(host, "169.254.169.254"), "{}", host);
        }
        assert!(host_matches("[0:0:0:0:0:0:0:1]:80", "[::1]"));
        assert!(!host_matches("10.0.0.1", "0.0.0.1"));
    }

    #[test]
    fn test_ambiguous_ip() {
        for host in [
            "2852039166",
            "0xa9fea9fe",
            "127.1",
            "0x7f.0.0.0x1",
            "0177.0.0.1:80",
            "1.",
        ] {
            assert!(is_ambiguous_ip(host), "{}", host);
        }
        for host in [
            "127.0.0.1",
            "example.com",
            "[::1]:80",
            "1.example.com",
            "0xbad.org",
        ] {
            assert!(!is_ambiguous_ip(host), "{}", host);
        }
    }

    #[test]
    fn test_invalid_patterns() {
        for pattern in [
            "",
            "*",
            ".",
            "http://a.com",
            "a.com:80",
            "a.*.com",
            "a.com/x",
            "127.1",
        ] {
            assert!(!is_valid_pattern(pattern), "{}", pattern);
        }
    }

    #[test]
    fn test_host_matches() {
        assert!(host_matches("example.com", "example.com"));
        assert!(host_matches("sub.example.com", "example.com"));
        assert!(host_matches("deep.sub.example.com", "example.com"));
        assert!(!host_matches("evil-example.com", "example.com"));
        assert!(!host_matches("example.com.attacker.org", "example.com"));
        // Edge case: pattern longer than host
        assert!(!host_matches("com", "example.com"));
        // Host with port should still match
        assert!(host_matches("example.com:8080", "example.com"));
        assert!(host_matches("sub.example.com:443", "example.com"));
        assert!(!host_matches("evil-example.com:8080", "example.com"));
    }

    #[test]
    fn test_strip_host_port_ipv6() {
        // Bare IPv6 from uri.host() (brackets already stripped)
        assert_eq!(strip_host_port("::1"), "::1");
        assert_eq!(strip_host_port("2001:db8::1"), "2001:db8::1");
        // IPv6 bracket notation from Host header
        assert_eq!(strip_host_port("[::1]:8080"), "::1");
        assert_eq!(strip_host_port("[::1]"), "::1");
        assert_eq!(strip_host_port("[2001:db8::1]:443"), "2001:db8::1");
        // Regular IPv4/hostname unchanged
        assert_eq!(strip_host_port("example.com:8080"), "example.com");
        assert_eq!(strip_host_port("example.com"), "example.com");
        assert_eq!(strip_host_port("127.0.0.1:3128"), "127.0.0.1");
    }

    #[test]
    fn test_host_matches_ipv6() {
        // Bare IPv6 from uri.host()
        assert!(host_matches("::1", "::1"));
        assert!(host_matches("2001:db8::1", "2001:db8::1"));
        assert!(!host_matches("::1", "::2"));
        // Bracketed IPv6 from Host header
        assert!(host_matches("[::1]:8080", "::1"));
        assert!(host_matches("[2001:db8::1]:443", "2001:db8::1"));
    }

    #[test]
    fn test_host_matches_case_insensitive() {
        // RFC 4343: DNS names are case-insensitive
        assert!(host_matches("Example.COM", "example.com"));
        assert!(host_matches("example.com", "Example.COM"));
        assert!(host_matches("SUB.EXAMPLE.COM", "example.com"));
        assert!(host_matches("sub.Example.Com", "example.com"));
        assert!(host_matches("Sub.Example.Com:8080", "example.com"));
        assert!(!host_matches("evil-Example.COM", "example.com"));
    }
}
