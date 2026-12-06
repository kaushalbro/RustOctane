use serde::Deserialize;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenTarget {
    Tcp(SocketAddr),
    Unix { path: PathBuf, mode: u32 },
}

impl ListenTarget {
    pub fn parse(listen_addr: &str, unix_socket_mode: &str) -> Result<Self, String> {
        if let Some(raw_path) = listen_addr.strip_prefix("unix:") {
            let trimmed = raw_path.trim();
            if trimmed.is_empty() {
                return Err("server.listen_addr 'unix:' path cannot be empty".to_string());
            }
            let mode = u32::from_str_radix(unix_socket_mode.trim_start_matches("0o"), 8)
                .map_err(|e| format!("invalid server.unix_socket_mode '{unix_socket_mode}': {e}"))?;
            if mode > 0o777 {
                return Err(format!(
                    "server.unix_socket_mode '{unix_socket_mode}' must be <= 0777"
                ));
            }
            return Ok(Self::Unix {
                path: PathBuf::from(trimmed),
                mode,
            });
        }

        let addr = listen_addr
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid server.listen_addr '{listen_addr}': {e}"))?;
        Ok(Self::Tcp(addr))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub security: SecurityConfig,
    pub shield: ShieldConfig,
    pub rate_limit: RateLimitConfig,
    pub concurrency: ConcurrencyConfig,
    pub cache: CacheConfig,
    pub metrics: MetricsConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub listen_addr: String,
    pub unix_socket_mode: String,
    pub upstream_url: String,
    pub upstream_timeout_secs: u64,
    pub body_read_timeout_secs: u64,
    pub pool_max_idle_per_host: usize,
    pub pool_idle_timeout_secs: u64,
    pub max_body_bytes: usize,
    pub max_response_buffer_bytes: usize,
    pub trust_proxy_headers: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    pub enabled: bool,
    pub add_default_headers: bool,
    pub strip_server_headers: bool,
    pub block_trace_method: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ShieldConfig {
    pub enabled: bool,
    pub status_code: u16,
    pub blocked_prefixes: Vec<String>,
    pub blocked_extensions: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RateLimitConfig {
    pub enabled: bool,
    pub default_rps: f64,
    pub default_burst: f64,
    pub rules: Vec<RateLimitRule>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RateLimitRule {
    pub prefix: String,
    pub rps: f64,
    pub burst: f64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ConcurrencyConfig {
    pub enabled: bool,
    pub global_max_in_flight: usize,
    pub global_queue_timeout_ms: u64,
    pub rules: Vec<ConcurrencyRule>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConcurrencyRule {
    pub prefix: String,
    pub max_concurrent: usize,
    pub queue_timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CacheConfig {
    pub enabled: bool,
    pub max_capacity_bytes: u64,
    pub max_object_bytes: usize,
    pub rules: Vec<CacheRule>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CacheRule {
    pub prefix: String,
    pub ttl_secs: u64,
    #[serde(default)]
    pub stale_secs: u64,
    #[serde(default = "default_true")]
    pub vary_by_auth: bool,
    #[serde(default = "default_true")]
    pub invalidate_on_writes: bool,
    #[serde(default = "default_true")]
    pub single_flight: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    pub health_path: String,
    pub loopback_only: bool,
}

fn default_true() -> bool {
    true
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            security: SecurityConfig::default(),
            shield: ShieldConfig::default(),
            rate_limit: RateLimitConfig::default(),
            concurrency: ConcurrencyConfig::default(),
            cache: CacheConfig::default(),
            metrics: MetricsConfig::default(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:8080".to_string(),
            unix_socket_mode: "0660".to_string(),
            upstream_url: "http://127.0.0.1:8000".to_string(),
            upstream_timeout_secs: 120,
            body_read_timeout_secs: 30,
            pool_max_idle_per_host: 64,
            pool_idle_timeout_secs: 60,
            max_body_bytes: 50 * 1024 * 1024,
            max_response_buffer_bytes: 10 * 1024 * 1024,
            trust_proxy_headers: true,
        }
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            add_default_headers: true,
            strip_server_headers: true,
            block_trace_method: true,
        }
    }
}

impl Default for ShieldConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            status_code: 403,
            blocked_prefixes: vec![
                "/.env".to_string(),
                "/.git".to_string(),
                "/.svn".to_string(),
                "/.hg".to_string(),
                "/wp-admin".to_string(),
                "/wp-login.php".to_string(),
                "/wp-content".to_string(),
                "/wp-includes".to_string(),
                "/xmlrpc.php".to_string(),
                "/phpmyadmin".to_string(),
                "/pma".to_string(),
                "/cgi-bin".to_string(),
            ],
            blocked_extensions: vec![
                ".asp".to_string(),
                ".aspx".to_string(),
                ".jsp".to_string(),
                ".cgi".to_string(),
            ],
        }
    }
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            default_rps: 40.0,
            default_burst: 80.0,
            rules: Vec::new(),
        }
    }
}

impl Default for ConcurrencyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            global_max_in_flight: 256,
            global_queue_timeout_ms: 15_000,
            rules: Vec::new(),
        }
    }
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_capacity_bytes: 64 * 1024 * 1024,
            max_object_bytes: 2 * 1024 * 1024,
            rules: Vec::new(),
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            health_path: "/_rustoctane/health".to_string(),
            loopback_only: true,
        }
    }
}

impl Config {
    /// Load configuration from a TOML file, or fall back to defaults if no path is given.
    pub fn load(path: Option<&Path>) -> Result<Self, String> {
        let cfg = match path {
            Some(p) => {
                let raw = fs::read_to_string(p)
                    .map_err(|e| format!("failed to read config {}: {e}", p.display()))?;
                toml::from_str::<Self>(&raw)
                    .map_err(|e| format!("invalid TOML in {}: {e}", p.display()))?
            }
            None => Self::default(),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        ListenTarget::parse(&self.server.listen_addr, &self.server.unix_socket_mode)?;

        let uri: hyper::Uri = self
            .server
            .upstream_url
            .parse()
            .map_err(|e| format!("invalid server.upstream_url '{}': {e}", self.server.upstream_url))?;

        if uri.scheme_str() != Some("http") {
            return Err("server.upstream_url must use http:// (Nginx terminates TLS)".to_string());
        }
        if uri.authority().is_none() {
            return Err("server.upstream_url must include a host".to_string());
        }
        if self.server.max_body_bytes == 0 {
            return Err("server.max_body_bytes must be > 0".to_string());
        }
        if !(400..=499).contains(&self.shield.status_code) {
            return Err("shield.status_code must be a 4xx HTTP status code".to_string());
        }
        if self.rate_limit.enabled {
            if self.rate_limit.default_rps <= 0.0 || self.rate_limit.default_burst <= 0.0 {
                return Err("rate_limit default_rps and default_burst must be > 0".to_string());
            }
            for rule in &self.rate_limit.rules {
                validate_route_prefix(&rule.prefix, "rate_limit.rules")?;
                if rule.rps <= 0.0 || rule.burst <= 0.0 {
                    return Err(format!("rate_limit rule '{}' rps/burst must be > 0", rule.prefix));
                }
            }
        }
        if self.concurrency.enabled {
            if self.concurrency.global_max_in_flight == 0 {
                return Err("concurrency.global_max_in_flight must be > 0".to_string());
            }
            for rule in &self.concurrency.rules {
                validate_route_prefix(&rule.prefix, "concurrency.rules")?;
                if rule.max_concurrent == 0 {
                    return Err(format!(
                        "concurrency rule '{}' max_concurrent must be > 0",
                        rule.prefix
                    ));
                }
            }
        }
        if self.cache.enabled {
            if self.cache.max_capacity_bytes == 0 || self.cache.max_object_bytes == 0 {
                return Err("cache capacity and max_object_bytes must be > 0".to_string());
            }
            for rule in &self.cache.rules {
                validate_route_prefix(&rule.prefix, "cache.rules")?;
                if rule.ttl_secs == 0 {
                    return Err(format!("cache rule '{}' ttl_secs must be > 0", rule.prefix));
                }
            }
        }
        if !self.metrics.health_path.starts_with('/') {
            return Err("metrics.health_path must start with '/'".to_string());
        }
        Ok(())
    }
}

fn validate_route_prefix(prefix: &str, section: &str) -> Result<(), String> {
    if !prefix.starts_with('/') {
        return Err(format!("{section} prefix '{prefix}' must start with '/'"));
    }
    Ok(())
}

/// Segment-aware route prefix match so `/reports` matches `/reports` and `/reports/daily`
/// without matching unrelated paths like `/reports-v2`.
pub fn route_matches_prefix(path: &str, prefix: &str) -> bool {
    if prefix == "/" {
        return true;
    }
    let normalized = prefix.trim_end_matches('/');
    path == normalized
        || path
            .strip_prefix(normalized)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        assert!(Config::default().validate().is_ok());
    }

    #[test]
    fn route_prefix_respects_segment_boundaries() {
        assert!(route_matches_prefix("/reports", "/reports"));
        assert!(route_matches_prefix("/reports/monthly/pdf", "/reports"));
        assert!(route_matches_prefix("/reports/daily", "/reports/"));
        assert!(!route_matches_prefix("/reports-v2", "/reports"));
        assert!(route_matches_prefix("/anything", "/"));
    }

    #[test]
    fn rejects_invalid_listen_addr() {
        let mut cfg = Config::default();
        cfg.server.listen_addr = "not-an-ip".to_string();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn parses_unix_socket_listen_target() {
        let mut cfg = Config::default();
        cfg.server.listen_addr = "unix:/run/rustoctane/rustoctane.sock".to_string();
        cfg.server.unix_socket_mode = "0660".to_string();
        assert!(cfg.validate().is_ok());

        let parsed = ListenTarget::parse(&cfg.server.listen_addr, &cfg.server.unix_socket_mode).unwrap();
        assert_eq!(
            parsed,
            ListenTarget::Unix {
                path: PathBuf::from("/run/rustoctane/rustoctane.sock"),
                mode: 0o660,
            }
        );

        cfg.server.listen_addr = "unix:   ".to_string();
        assert!(cfg.validate().is_err());

        cfg.server.listen_addr = "unix:/tmp/test.sock".to_string();
        cfg.server.unix_socket_mode = "0999".to_string();
        assert!(cfg.validate().is_err());
    }
}
