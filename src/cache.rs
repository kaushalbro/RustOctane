use crate::config::{CacheConfig, CacheRule, route_matches_prefix};
use bytes::Bytes;
use dashmap::DashMap;
use hyper::header::{AUTHORIZATION, ACCEPT_ENCODING, CACHE_CONTROL, COOKIE, HOST, HeaderMap, SET_COOKIE, VARY};
use hyper::StatusCode;
use moka::Expiry;
use moka::future::Cache;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct CacheKey {
    pub rule_idx: usize,
    pub generation: u64,
    pub host: String,
    pub path_and_query: String,
    pub accept_encoding: String,
    pub auth_hash: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub fresh_until: Instant,
    pub total_ttl: Duration,
}

impl CachedResponse {
    pub fn approx_size(&self) -> u32 {
        let headers_bytes: usize = self
            .headers
            .iter()
            .map(|(k, v)| k.as_str().len() + v.as_bytes().len())
            .sum();
        (self.body.len() + headers_bytes + 64).min(u32::MAX as usize) as u32
    }

    pub fn is_stale(&self) -> bool {
        Instant::now() > self.fresh_until
    }
}

struct RuleExpiry;

impl Expiry<CacheKey, CachedResponse> for RuleExpiry {
    fn expire_after_create(
        &self,
        _key: &CacheKey,
        value: &CachedResponse,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(value.total_ttl)
    }

    fn expire_after_update(
        &self,
        _key: &CacheKey,
        value: &CachedResponse,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.total_ttl)
    }
}

#[derive(Debug)]
struct CompiledRule {
    rule: CacheRule,
    generation: AtomicU64,
}

#[derive(Debug, Clone)]
enum FlightOutcome {
    Cached(CachedResponse),
    Uncacheable,
}

#[derive(Debug)]
pub struct Flight {
    tx: watch::Sender<Option<FlightOutcome>>,
}

pub enum FlightRole {
    Leader(LeaderGuard),
    Follower(Arc<Flight>),
}

pub struct LeaderGuard {
    key: CacheKey,
    flight: Arc<Flight>,
    in_flight: Arc<DashMap<CacheKey, Arc<Flight>>>,
    completed: bool,
}

impl LeaderGuard {
    pub fn finish_cached(mut self, resp: CachedResponse) {
        self.completed = true;
        self.in_flight.remove(&self.key);
        let _ = self.flight.tx.send(Some(FlightOutcome::Cached(resp)));
    }

    pub fn finish_uncacheable(mut self) {
        self.completed = true;
        self.in_flight.remove(&self.key);
        let _ = self.flight.tx.send(Some(FlightOutcome::Uncacheable));
    }
}

impl Drop for LeaderGuard {
    fn drop(&mut self) {
        if !self.completed {
            // If the leader was cancelled (e.g., client disconnected), unblock waiting followers.
            self.in_flight.remove(&self.key);
            let _ = self.flight.tx.send(Some(FlightOutcome::Uncacheable));
        }
    }
}

pub struct SwrGuard {
    key: CacheKey,
    swr_refreshing: Arc<DashMap<CacheKey, ()>>,
}

impl Drop for SwrGuard {
    fn drop(&mut self) {
        self.swr_refreshing.remove(&self.key);
    }
}

pub struct ResponseCache {
    enabled: bool,
    max_object_bytes: usize,
    rules: Vec<CompiledRule>,
    store: Cache<CacheKey, CachedResponse>,
    in_flight: Arc<DashMap<CacheKey, Arc<Flight>>>,
    swr_refreshing: Arc<DashMap<CacheKey, ()>>,
}

impl ResponseCache {
    pub fn new(cfg: &CacheConfig) -> Self {
        let rules = cfg
            .rules
            .iter()
            .cloned()
            .map(|rule| CompiledRule {
                rule,
                generation: AtomicU64::new(0),
            })
            .collect();

        let store = Cache::builder()
            .max_capacity(cfg.max_capacity_bytes)
            .weigher(|_k: &CacheKey, v: &CachedResponse| -> u32 { v.approx_size() })
            .expire_after(RuleExpiry)
            .build();

        Self {
            enabled: cfg.enabled && !cfg.rules.is_empty(),
            max_object_bytes: cfg.max_object_bytes,
            rules,
            store,
            in_flight: Arc::new(DashMap::new()),
            swr_refreshing: Arc::new(DashMap::new()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn match_rule(&self, path: &str) -> Option<usize> {
        if !self.enabled {
            return None;
        }
        self.rules
            .iter()
            .position(|compiled| route_matches_prefix(path, &compiled.rule.prefix))
    }

    pub fn rule_ttl(&self, rule_idx: usize) -> Duration {
        Duration::from_secs(self.rules[rule_idx].rule.ttl_secs)
    }

    pub fn single_flight_enabled(&self, rule_idx: usize) -> bool {
        self.rules[rule_idx].rule.single_flight
    }

    pub fn build_key(&self, rule_idx: usize, path_and_query: &str, headers: &HeaderMap) -> CacheKey {
        let compiled = &self.rules[rule_idx];
        let generation = compiled.generation.load(Ordering::Acquire);
        let host = headers
            .get(HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let accept_encoding = headers
            .get(ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        let auth_hash = if compiled.rule.vary_by_auth {
            Some(hash_auth_headers(headers))
        } else {
            None
        };

        CacheKey {
            rule_idx,
            generation,
            host,
            path_and_query: path_and_query.to_string(),
            accept_encoding,
            auth_hash,
        }
    }

    pub async fn get(&self, key: &CacheKey) -> Option<CachedResponse> {
        self.store.get(key).await
    }

    pub async fn insert_if_cacheable(
        &self,
        key: CacheKey,
        status: StatusCode,
        headers: &HeaderMap,
        body: &Bytes,
    ) -> Option<CachedResponse> {
        if status != StatusCode::OK || body.len() > self.max_object_bytes {
            return None;
        }

        let rule = &self.rules[key.rule_idx].rule;
        if has_uncacheable_headers(headers, rule.vary_by_auth) {
            return None;
        }

        let fresh_dur = self.rule_ttl(key.rule_idx);
        let stale_dur = Duration::from_secs(rule.stale_secs);
        let entry = CachedResponse {
            status,
            headers: headers.clone(),
            body: body.clone(),
            fresh_until: Instant::now() + fresh_dur,
            total_ttl: fresh_dur + stale_dur,
        };
        self.store.insert(key, entry.clone()).await;
        Some(entry)
    }

    /// Claim exclusive permission to refresh a stale entry asynchronously in the background.
    pub fn try_claim_swr(&self, key: CacheKey) -> Option<SwrGuard> {
        use dashmap::mapref::entry::Entry;

        match self.swr_refreshing.entry(key.clone()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(slot) => {
                slot.insert(());
                Some(SwrGuard {
                    key,
                    swr_refreshing: Arc::clone(&self.swr_refreshing),
                })
            }
        }
    }

    /// Coordinate concurrent misses for the same key so only one upstream call runs.
    pub fn enter_single_flight(&self, key: CacheKey) -> FlightRole {
        use dashmap::mapref::entry::Entry;

        match self.in_flight.entry(key.clone()) {
            Entry::Occupied(existing) => FlightRole::Follower(Arc::clone(existing.get())),
            Entry::Vacant(slot) => {
                let (tx, _rx) = watch::channel(None);
                let flight = Arc::new(Flight { tx });
                slot.insert(Arc::clone(&flight));
                FlightRole::Leader(LeaderGuard {
                    key,
                    flight,
                    in_flight: Arc::clone(&self.in_flight),
                    completed: false,
                })
            }
        }
    }

    pub async fn wait_for_flight(flight: &Flight) -> Option<CachedResponse> {
        let mut rx = flight.tx.subscribe();
        let outcome = rx.wait_for(|val| val.is_some()).await.ok()?;
        match outcome.as_ref()? {
            FlightOutcome::Cached(resp) => Some(resp.clone()),
            FlightOutcome::Uncacheable => None,
        }
    }

    /// Increment generation counters for any rules matching a successful write path.
    pub fn invalidate_matching(&self, path: &str) -> usize {
        if !self.enabled {
            return 0;
        }
        let mut invalidated = 0;
        for compiled in &self.rules {
            if compiled.rule.invalidate_on_writes
                && (route_matches_prefix(path, &compiled.rule.prefix)
                    || route_matches_prefix(&compiled.rule.prefix, path))
            {
                compiled.generation.fetch_add(1, Ordering::Release);
                invalidated += 1;
            }
        }
        invalidated
    }
}

fn hash_auth_headers(headers: &HeaderMap) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for name in [AUTHORIZATION, COOKIE] {
        hasher.update(name.as_str().as_bytes());
        hasher.update(b":");
        for val in headers.get_all(&name) {
            hasher.update(val.as_bytes());
            hasher.update(b";");
        }
        hasher.update(b"\n");
    }
    hasher.finalize().into()
}

fn has_uncacheable_headers(headers: &HeaderMap, vary_by_auth: bool) -> bool {
    if headers.contains_key(SET_COOKIE) {
        return true;
    }
    for value in headers.get_all(VARY) {
        if let Ok(text) = value.to_str() {
            if text.split(',').any(|part| part.trim() == "*") {
                return true;
            }
        }
    }
    for value in headers.get_all(CACHE_CONTROL) {
        if let Ok(text) = value.to_str() {
            let lower = text.to_ascii_lowercase();
            if lower.contains("no-store") || (!vary_by_auth && lower.contains("private")) {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::header::HeaderValue;

    fn test_cache(vary_by_auth: bool) -> ResponseCache {
        let cfg = CacheConfig {
            enabled: true,
            max_capacity_bytes: 1024 * 1024,
            max_object_bytes: 65536,
            rules: vec![CacheRule {
                prefix: "/api/settings".to_string(),
                ttl_secs: 30,
                stale_secs: 0,
                vary_by_auth,
                invalidate_on_writes: true,
                single_flight: true,
            }],
        };
        ResponseCache::new(&cfg)
    }

    #[tokio::test]
    async fn never_caches_set_cookie_or_no_store() {
        let cache = test_cache(true);
        let key = cache.build_key(0, "/api/settings", &HeaderMap::new());
        let body = Bytes::from_static(b"{}");

        let mut with_cookie = HeaderMap::new();
        with_cookie.insert(SET_COOKIE, HeaderValue::from_static("sid=abc"));
        assert!(
            cache
                .insert_if_cacheable(key.clone(), StatusCode::OK, &with_cookie, &body)
                .await
                .is_none()
        );

        let mut no_store = HeaderMap::new();
        no_store.insert(CACHE_CONTROL, HeaderValue::from_static("no-store, max-age=0"));
        assert!(
            cache
                .insert_if_cacheable(key.clone(), StatusCode::OK, &no_store, &body)
                .await
                .is_none()
        );

        let mut vary_star = HeaderMap::new();
        vary_star.insert(VARY, HeaderValue::from_static("*"));
        assert!(
            cache
                .insert_if_cacheable(key.clone(), StatusCode::OK, &vary_star, &body)
                .await
                .is_none()
        );

        assert!(
            cache
                .insert_if_cacheable(key.clone(), StatusCode::OK, &HeaderMap::new(), &body)
                .await
                .is_some()
        );
        assert!(cache.get(&key).await.is_some());
    }

    #[tokio::test]
    async fn write_invalidation_bumps_generation() {
        let cache = test_cache(false);
        let headers = HeaderMap::new();
        let k1 = cache.build_key(0, "/api/settings", &headers);
        cache
            .insert_if_cacheable(k1.clone(), StatusCode::OK, &headers, &Bytes::from_static(b"v1"))
            .await;
        assert!(cache.get(&k1).await.is_some());

        assert_eq!(cache.invalidate_matching("/api/settings/1"), 1);
        let k2 = cache.build_key(0, "/api/settings", &headers);
        assert_ne!(k1.generation, k2.generation);
        assert!(cache.get(&k2).await.is_none());
    }

    #[test]
    fn vary_by_auth_isolates_user_keys() {
        let cache = test_cache(true);
        let mut h1 = HeaderMap::new();
        h1.insert(AUTHORIZATION, HeaderValue::from_static("Bearer user-a"));
        let mut h2 = HeaderMap::new();
        h2.insert(AUTHORIZATION, HeaderValue::from_static("Bearer user-b"));

        let k1 = cache.build_key(0, "/api/settings", &h1);
        let k2 = cache.build_key(0, "/api/settings", &h2);
        assert_ne!(k1, k2);
    }
}
