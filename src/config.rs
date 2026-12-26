use crate::hosts::is_valid_pattern;
use std::env::VarError;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::sync::Semaphore;

/// Longest accepted timeout; deadlines far beyond it can't be represented
const MAX_TIMEOUT_SECONDS: u64 = 365 * 86400;

/// Parse size with units: B, KB, MB, GB, TB (case-insensitive)
/// Examples: "1GB", "512MB", "1024", "2.5GB"
fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim().to_uppercase();

    // Try direct parse first (plain number)
    if let Ok(num) = s.parse::<u64>() {
        return Some(num);
    }

    // Longer suffixes first: every unit ends in "B"
    let units = [
        ("TB", 1u64 << 40),
        ("GB", 1 << 30),
        ("MB", 1 << 20),
        ("KB", 1 << 10),
        ("B", 1),
    ];
    let (num_str, unit) = units
        .iter()
        .find_map(|(suffix, unit)| Some((s.strip_suffix(suffix)?, *unit)))?;

    // Parse the numeric part (supports decimals, rejects negative and out-of-range values)
    let bytes = num_str.trim().parse::<f64>().ok()? * unit as f64;
    (0.0..u64::MAX as f64)
        .contains(&bytes)
        .then_some(bytes as u64)
}

/// Parse duration with units: s, m, h, d (case-insensitive)
/// Examples: "5m", "2h", "7d", "300" (defaults to seconds)
fn parse_duration(s: &str) -> Option<u64> {
    let s = s.trim().to_lowercase();

    // Try direct parse first (plain number in seconds)
    if let Ok(num) = s.parse::<u64>() {
        return Some(num);
    }

    let units = [('d', 86400u64), ('h', 3600), ('m', 60), ('s', 1)];
    let (num_str, multiplier) = units
        .iter()
        .find_map(|(suffix, multiplier)| Some((s.strip_suffix(*suffix)?, *multiplier)))?;

    num_str.trim().parse::<u64>().ok()?.checked_mul(multiplier)
}

/// Parse a comma-separated list of host patterns. Patterns that can't match anything are
/// errors, because a filter that silently does nothing is worse than none.
fn parse_host_patterns(name: &str, value: &str) -> Result<Vec<String>, String> {
    let patterns: Vec<String> = value
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if let Some(invalid) = patterns.iter().find(|p| !is_valid_pattern(p)) {
        return Err(format!(
            "Invalid {} pattern '{}': expected a domain (example.com) or IP address without scheme, port or path",
            name, invalid
        ));
    }
    if patterns.is_empty() && !value.trim().is_empty() {
        return Err(format!("Invalid {} '{}': no host patterns", name, value));
    }
    Ok(patterns)
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind_addr: SocketAddr,
    pub cache: CacheConfig,
    pub apt: AptConfig,
    pub security: SecurityConfig,
}

#[derive(Debug, Clone)]
pub struct CacheConfig {
    /// Memory cache size in bytes (default: 1GB)
    pub memory_size: usize,

    /// Disk cache size in bytes (default: 100GB)
    pub disk_size: u64,

    /// Disk cache directory
    pub cache_dir: PathBuf,

    /// TTL for cache entries in seconds (default: 7 days)
    pub ttl_seconds: u64,
}

#[derive(Debug, Clone)]
pub struct AptConfig {
    /// Enable APT-specific optimizations
    pub enabled: bool,

    /// Cache package lists (default: 1 hour)
    pub list_ttl_seconds: u64,

    /// Cache .deb package files (default: 30 days)
    pub package_ttl_seconds: u64,

    /// Cache other APT files (default: 1 day)
    pub other_ttl_seconds: u64,
}

#[derive(Debug, Clone)]
pub struct SecurityConfig {
    /// Maximum request and response body size (default: 10GB for large packages)
    pub max_body_size: u64,

    /// Maximum concurrent connections, including tunnels and background downloads
    pub max_connections: usize,

    /// Timeout in seconds for connecting, response headers and stalled bodies
    pub timeout_seconds: u64,

    /// Only allow CONNECT to port 443
    pub strict_https: bool,

    /// Allowed host patterns (empty = allow all)
    pub allowed_hosts: Vec<String>,

    /// Blocked host patterns
    pub blocked_hosts: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:3128".parse().unwrap(),
            cache: CacheConfig::default(),
            apt: AptConfig::default(),
            security: SecurityConfig::default(),
        }
    }
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            memory_size: 1024 * 1024 * 1024,     // 1GB
            disk_size: 100 * 1024 * 1024 * 1024, // 100GB
            cache_dir: PathBuf::from("./cache"),
            ttl_seconds: 7 * 24 * 60 * 60, // 7 days
        }
    }
}

impl Default for AptConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            list_ttl_seconds: 60 * 60,              // 1 hour
            package_ttl_seconds: 30 * 24 * 60 * 60, // 30 days
            other_ttl_seconds: 24 * 60 * 60,        // 1 day
        }
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            max_body_size: 10 * 1024 * 1024 * 1024, // 10GB
            max_connections: 1000,
            timeout_seconds: 300, // 5 minutes
            strict_https: true,
            allowed_hosts: vec![],
            blocked_hosts: vec![],
        }
    }
}

impl Config {
    /// Load config from environment variables with SQUIDDISH_ prefix.
    /// Returns an error if any set variable has an invalid value.
    pub fn from_env() -> Result<Self, String> {
        let mut invalid = Vec::new();
        let config = Self::from_vars(|key| match std::env::var(key) {
            Ok(value) => Some(value),
            Err(VarError::NotPresent) => None,
            Err(VarError::NotUnicode(_)) => {
                invalid.push(key.to_string());
                None
            }
        })?;
        if invalid.is_empty() {
            Ok(config)
        } else {
            Err(format!("{} is not valid UTF-8", invalid.join(", ")))
        }
    }

    /// Load config from a variable lookup function.
    /// Returns an error if any provided variable has an invalid value.
    pub fn from_vars(mut get_var: impl FnMut(&str) -> Option<String>) -> Result<Self, String> {
        let mut config = Self::default();

        // Bind address
        if let Some(addr) = get_var("SQUIDDISH_BIND_ADDR") {
            config.bind_addr = addr
                .parse()
                .map_err(|e| format!("Invalid SQUIDDISH_BIND_ADDR '{}': {}", addr, e))?;
        }

        // Cache config
        if let Some(size) = get_var("SQUIDDISH_MEMORY_SIZE") {
            let bytes = parse_size(&size)
                .ok_or_else(|| format!("Invalid SQUIDDISH_MEMORY_SIZE '{}': expected number with optional unit (KB, MB, GB, TB)", size))?;
            config.cache.memory_size = usize::try_from(bytes).map_err(|_| {
                format!(
                    "SQUIDDISH_MEMORY_SIZE '{}' exceeds platform address space",
                    size
                )
            })?;
        }

        if let Some(size) = get_var("SQUIDDISH_DISK_SIZE") {
            config.cache.disk_size = parse_size(&size)
                .ok_or_else(|| format!("Invalid SQUIDDISH_DISK_SIZE '{}': expected number with optional unit (KB, MB, GB, TB)", size))?;
        }

        if let Some(dir) = get_var("SQUIDDISH_CACHE_DIR") {
            config.cache.cache_dir = dir.into();
        }

        if let Some(ttl) = get_var("SQUIDDISH_TTL") {
            config.cache.ttl_seconds = parse_duration(&ttl).ok_or_else(|| {
                format!(
                    "Invalid SQUIDDISH_TTL '{}': expected number with optional unit (s, m, h, d)",
                    ttl
                )
            })?;
        }

        // APT config
        if let Some(enabled) = get_var("SQUIDDISH_APT_ENABLED") {
            config.apt.enabled = enabled
                .parse()
                .map_err(|e| format!("Invalid SQUIDDISH_APT_ENABLED '{}': {}", enabled, e))?;
        }

        if let Some(ttl) = get_var("SQUIDDISH_APT_LIST_TTL") {
            config.apt.list_ttl_seconds = parse_duration(&ttl)
                .ok_or_else(|| format!("Invalid SQUIDDISH_APT_LIST_TTL '{}': expected number with optional unit (s, m, h, d)", ttl))?;
        }

        if let Some(ttl) = get_var("SQUIDDISH_APT_PACKAGE_TTL") {
            config.apt.package_ttl_seconds = parse_duration(&ttl)
                .ok_or_else(|| format!("Invalid SQUIDDISH_APT_PACKAGE_TTL '{}': expected number with optional unit (s, m, h, d)", ttl))?;
        }

        if let Some(ttl) = get_var("SQUIDDISH_APT_OTHER_TTL") {
            config.apt.other_ttl_seconds = parse_duration(&ttl)
                .ok_or_else(|| format!("Invalid SQUIDDISH_APT_OTHER_TTL '{}': expected number with optional unit (s, m, h, d)", ttl))?;
        }

        // Security config
        if let Some(size) = get_var("SQUIDDISH_MAX_BODY_SIZE") {
            config.security.max_body_size = parse_size(&size)
                .ok_or_else(|| format!("Invalid SQUIDDISH_MAX_BODY_SIZE '{}': expected number with optional unit (KB, MB, GB, TB)", size))?;
        }

        if let Some(conns) = get_var("SQUIDDISH_MAX_CONNECTIONS") {
            config.security.max_connections = conns
                .parse()
                .map_err(|e| format!("Invalid SQUIDDISH_MAX_CONNECTIONS '{}': {}", conns, e))?;
        }

        if let Some(timeout) = get_var("SQUIDDISH_TIMEOUT") {
            config.security.timeout_seconds = parse_duration(&timeout)
                .ok_or_else(|| format!("Invalid SQUIDDISH_TIMEOUT '{}': expected number with optional unit (s, m, h, d)", timeout))?;
        }

        if let Some(strict) = get_var("SQUIDDISH_STRICT_HTTPS") {
            config.security.strict_https = strict
                .parse()
                .map_err(|e| format!("Invalid SQUIDDISH_STRICT_HTTPS '{}': {}", strict, e))?;
        }

        if let Some(hosts) = get_var("SQUIDDISH_ALLOWED_HOSTS") {
            config.security.allowed_hosts = parse_host_patterns("SQUIDDISH_ALLOWED_HOSTS", &hosts)?;
        }

        if let Some(hosts) = get_var("SQUIDDISH_BLOCKED_HOSTS") {
            config.security.blocked_hosts = parse_host_patterns("SQUIDDISH_BLOCKED_HOSTS", &hosts)?;
        }

        if config.cache.cache_dir.as_os_str().is_empty() {
            return Err("SQUIDDISH_CACHE_DIR must not be empty".to_string());
        }

        // Validate that critical parameters are not zero
        if config.cache.memory_size == 0 {
            return Err("SQUIDDISH_MEMORY_SIZE must be greater than 0".to_string());
        }
        if config.cache.disk_size == 0 {
            return Err("SQUIDDISH_DISK_SIZE must be greater than 0".to_string());
        }
        if config.security.max_body_size == 0 {
            return Err("SQUIDDISH_MAX_BODY_SIZE must be greater than 0".to_string());
        }
        if config.security.max_connections == 0 {
            return Err("SQUIDDISH_MAX_CONNECTIONS must be greater than 0".to_string());
        }
        if config.security.max_connections > Semaphore::MAX_PERMITS {
            return Err(format!(
                "SQUIDDISH_MAX_CONNECTIONS must not exceed {}",
                Semaphore::MAX_PERMITS
            ));
        }
        if config.security.timeout_seconds == 0 {
            return Err("SQUIDDISH_TIMEOUT must be greater than 0".to_string());
        }
        if config.security.timeout_seconds > MAX_TIMEOUT_SECONDS {
            return Err("SQUIDDISH_TIMEOUT must not exceed 365 days".to_string());
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.bind_addr.port(), 3128);
        assert_eq!(config.cache.memory_size, 1024 * 1024 * 1024);
        assert!(config.apt.enabled);
        assert!(config.security.strict_https);
    }

    #[test]
    fn test_from_vars_valid() {
        let config = Config::from_vars(|key| match key {
            "SQUIDDISH_BIND_ADDR" => Some("0.0.0.0:8080".to_string()),
            "SQUIDDISH_MEMORY_SIZE" => Some("2GB".to_string()),
            "SQUIDDISH_STRICT_HTTPS" => Some("false".to_string()),
            _ => None,
        })
        .unwrap();

        assert_eq!(config.bind_addr.port(), 8080);
        assert_eq!(config.cache.memory_size, 2 * 1024 * 1024 * 1024);
        assert!(!config.security.strict_https);
    }

    #[test]
    fn test_from_vars_invalid_bind_addr() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_BIND_ADDR" => Some("garbage".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("SQUIDDISH_BIND_ADDR"));
    }

    #[test]
    fn test_from_vars_invalid_memory_size() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_MEMORY_SIZE" => Some("not_a_size".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("SQUIDDISH_MEMORY_SIZE"));
    }

    #[test]
    fn test_from_vars_invalid_bool() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_APT_ENABLED" => Some("maybe".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("SQUIDDISH_APT_ENABLED"));
    }

    #[test]
    fn test_from_vars_zero_max_connections() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_MAX_CONNECTIONS" => Some("0".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_from_vars_zero_timeout() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_TIMEOUT" => Some("0".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_parse_size() {
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("1KB"), Some(1024));
        assert_eq!(parse_size("1MB"), Some(1024 * 1024));
        assert_eq!(parse_size("1GB"), Some(1024 * 1024 * 1024));
        assert_eq!(
            parse_size("2.5GB"),
            Some((2.5 * 1024.0 * 1024.0 * 1024.0) as u64)
        );
        assert_eq!(parse_size("1TB"), Some(1024u64 * 1024 * 1024 * 1024));
        assert_eq!(parse_size("100mb"), Some(100 * 1024 * 1024)); // case insensitive
        assert_eq!(parse_size("invalid"), None);
        // Negative and infinite values should be rejected
        assert_eq!(parse_size("-1GB"), None);
        assert_eq!(parse_size("-100MB"), None);
        assert_eq!(parse_size("infGB"), None);
        assert_eq!(parse_size("infinityMB"), None);
    }

    #[test]
    fn test_from_vars_zero_memory_size() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_MEMORY_SIZE" => Some("0".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_from_vars_zero_disk_size() {
        let result = Config::from_vars(|key| match key {
            "SQUIDDISH_DISK_SIZE" => Some("0".to_string()),
            _ => None,
        });
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("greater than 0"));
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("60"), Some(60));
        assert_eq!(parse_duration("5s"), Some(5));
        assert_eq!(parse_duration("5m"), Some(5 * 60));
        assert_eq!(parse_duration("2h"), Some(2 * 3600));
        assert_eq!(parse_duration("7d"), Some(7 * 86400));
        assert_eq!(parse_duration("1D"), Some(86400)); // case insensitive
        assert_eq!(parse_duration("invalid"), None);
    }

    fn config_error(name: &str, value: &str) -> String {
        Config::from_vars(|key| (key == name).then(|| value.to_string()))
            .err()
            .unwrap_or_else(|| panic!("{}={} was accepted", name, value))
    }

    #[test]
    fn test_out_of_range_values_are_rejected() {
        assert_eq!(parse_duration("999999999999999999d"), None);
        assert_eq!(parse_size("99999999999TB"), None);
        assert_eq!(parse_size("nanGB"), None);
        assert_eq!(parse_size("GB"), None);
        for (name, value) in [
            ("SQUIDDISH_TTL", "999999999999999999d"),
            ("SQUIDDISH_MAX_CONNECTIONS", "18446744073709551615"),
            ("SQUIDDISH_TIMEOUT", "366d"),
            ("SQUIDDISH_CACHE_DIR", ""),
        ] {
            assert!(config_error(name, value).contains(name));
        }
    }

    #[test]
    fn test_host_patterns() {
        let config = Config::from_vars(|key| {
            (key == "SQUIDDISH_BLOCKED_HOSTS").then(|| "*.a.com, b.com,[::1],10.0.0.1".to_string())
        })
        .unwrap();
        assert_eq!(config.security.blocked_hosts.len(), 4);

        // Documented way to allow all hosts
        let empty = |key: &str| (key == "SQUIDDISH_ALLOWED_HOSTS").then(String::new);
        assert!(Config::from_vars(empty).is_ok());

        for value in ["http://a.com", "a.com:80", "*", ",", "ok.com,a.com/x"] {
            assert!(config_error("SQUIDDISH_ALLOWED_HOSTS", value).contains("ALLOWED_HOSTS"));
            assert!(config_error("SQUIDDISH_BLOCKED_HOSTS", value).contains("BLOCKED_HOSTS"));
        }
    }
}
