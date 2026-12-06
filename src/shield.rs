use crate::config::{RateLimitConfig, ShieldConfig, route_matches_prefix};
use hyper::HeaderMap;
use moka::sync::Cache;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Shield {
    enabled: bool,
    status_code: u16,
    blocked_prefixes: Vec<String>,
    blocked_extensions: Vec<String>,
}

impl Shield {
    pub fn new(cfg: &ShieldConfig) -> Self {
        Self {
            enabled: cfg.enabled,
            status_code: cfg.status_code,
            blocked_prefixes: cfg
                .blocked_prefixes
                .iter()
                .map(|s| s.to_ascii_lowercase())
                .collect(),
            blocked_extensions: cfg
                .blocked_extensions
                .iter()
                .map(|s| s.to_ascii_lowercase())
                .collect(),
        }
    }

    pub fn status_code(&self) -> u16 {
        self.status_code
    }

    /// Returns true if the path matches common scanner/exploit probe patterns.
    pub fn is_blocked(&self, path: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let normalized = normalize_path_for_shield(path);
        if self
            .blocked_prefixes
            .iter()
            .any(|prefix| normalized.starts_with(prefix))
        {
            return true;
        }
        let trimmed = normalized.trim_end_matches('/');
        self.blocked_extensions
            .iter()
            .any(|ext| trimmed.ends_with(ext))
    }
}

fn normalize_path_for_shield(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    let mut prev_slash = false;
    for ch in path.chars() {
        if ch == '/' {
            if !prev_slash {
                out.push('/');
                prev_slash = true;
            }
        } else {
            out.push(ch.to_ascii_lowercase());
            prev_slash = false;
        }
    }
    out
}

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn allow(&mut self, rps: f64, burst: f64, now: Instant) -> bool {
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * rps).min(burst);
        self.last_refill = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone)]
struct CompiledRateRule {
    prefix: String,
    rps: f64,
    burst: f64,
}

#[derive(Debug)]
pub struct RateLimiter {
    enabled: bool,
    default_rps: f64,
    default_burst: f64,
    rules: Vec<CompiledRateRule>,
    // Bounded cache auto-expires idle IPs so bot floods cannot leak memory.
    buckets: Cache<(IpAddr, usize), Arc<Mutex<TokenBucket>>>,
}

impl RateLimiter {
    pub fn new(cfg: &RateLimitConfig) -> Self {
        let rules = cfg
            .rules
            .iter()
            .map(|r| CompiledRateRule {
                prefix: r.prefix.clone(),
                rps: r.rps,
                burst: r.burst,
            })
            .collect();

        let buckets = Cache::builder()
            .max_capacity(100_000)
            .time_to_idle(Duration::from_secs(600))
            .build();

        Self {
            enabled: cfg.enabled,
            default_rps: cfg.default_rps,
            default_burst: cfg.default_burst,
            rules,
            buckets,
        }
    }

    pub fn check(&self, ip: IpAddr, path: &str) -> bool {
        if !self.enabled {
            return true;
        }
        let (bucket_id, rps, burst) = self
            .rules
            .iter()
            .enumerate()
            .find(|(_, rule)| route_matches_prefix(path, &rule.prefix))
            .map(|(idx, rule)| (idx, rule.rps, rule.burst))
            .unwrap_or((usize::MAX, self.default_rps, self.default_burst));

        let now = Instant::now();
        let entry = self.buckets.get_with((ip, bucket_id), || {
            Arc::new(Mutex::new(TokenBucket {
                tokens: burst,
                last_refill: now,
            }))
        });

        let mut guard = entry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.allow(rps, burst, now)
    }
}

/// Resolve client IP safely behind local Nginx (`REMOTE_ADDR` or rightmost `X-Forwarded-For`).
/// Only trusts forwarded headers when the TCP peer itself is loopback, and intentionally
/// prefers `REMOTE_ADDR` / rightmost `X-Forwarded-For` over `X-Real-IP` (since HestiaCP Nginx
/// sets `REMOTE_ADDR` and appends `X-Forwarded-For` without overwriting client-supplied `X-Real-IP`).
pub fn extract_client_ip(headers: &HeaderMap, peer: SocketAddr, trust_proxy_headers: bool) -> IpAddr {
    if !trust_proxy_headers || !peer.ip().is_loopback() {
        return peer.ip();
    }

    if let Some(ip) = headers
        .get("remote-addr")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<IpAddr>().ok())
    {
        return ip;
    }

    // Use the rightmost entry added by our local Nginx rather than spoofable leftmost client entries.
    if let Some(ip) = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|val| {
            val.rsplit(',')
                .filter_map(|part| part.trim().parse::<IpAddr>().ok())
                .next()
        })
    {
        return ip;
    }

    if let Some(ip) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<IpAddr>().ok())
    {
        return ip;
    }

    peer.ip()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RateLimitRule;

    #[test]
    fn shield_blocks_scanners_case_insensitively() {
        let shield = Shield::new(&ShieldConfig::default());
        assert!(shield.is_blocked("/.env"));
        assert!(shield.is_blocked("//.env"));
        assert!(shield.is_blocked("/.env.bak"));
        assert!(shield.is_blocked("/WP-LOGIN.PHP"));
        assert!(shield.is_blocked("/test/shell.aspx/"));
        assert!(!shield.is_blocked("/api/invoices"));
        assert!(!shield.is_blocked("/api/environment"));
    }

    #[test]
    fn rate_limiter_enforces_burst_and_route_rules() {
        let mut cfg = RateLimitConfig::default();
        cfg.default_rps = 1.0;
        cfg.default_burst = 2.0;
        cfg.rules.push(RateLimitRule {
            prefix: "/login".to_string(),
            rps: 1.0,
            burst: 1.0,
        });

        let limiter = RateLimiter::new(&cfg);
        let ip: IpAddr = "203.0.113.10".parse().unwrap();

        assert!(limiter.check(ip, "/login"));
        assert!(!limiter.check(ip, "/login"));
        // Separate bucket for default routes still allows 2 burst.
        assert!(limiter.check(ip, "/api/orders"));
        assert!(limiter.check(ip, "/api/orders"));
        assert!(!limiter.check(ip, "/api/orders"));
    }

    #[test]
    fn extracts_rightmost_xff_and_remote_addr() {
        let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            "10.0.0.1, 198.51.100.77".parse().unwrap(),
        );
        assert_eq!(
            extract_client_ip(&headers, peer, true),
            "198.51.100.77".parse::<IpAddr>().unwrap()
        );

        headers.insert("remote-addr", "198.51.100.99".parse().unwrap());
        headers.insert("x-real-ip", "127.0.0.1".parse().unwrap());
        assert_eq!(
            extract_client_ip(&headers, peer, true),
            "198.51.100.99".parse::<IpAddr>().unwrap()
        );
        // Non-loopback peer cannot spoof forwarded headers.
        let non_loopback_peer: SocketAddr = "203.0.113.5:50000".parse().unwrap();
        assert_eq!(
            extract_client_ip(&headers, non_loopback_peer, true),
            "203.0.113.5".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            extract_client_ip(&headers, peer, false),
            "127.0.0.1".parse::<IpAddr>().unwrap()
        );
    }
}
