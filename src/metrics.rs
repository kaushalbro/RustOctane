use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[derive(Debug)]
pub struct Metrics {
    started_at: Instant,
    pub requests_total: AtomicU64,
    pub active_in_flight: AtomicU64,
    pub shield_blocked: AtomicU64,
    pub rate_limited: AtomicU64,
    pub concurrency_rejected: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub single_flight_coalesced: AtomicU64,
    pub cache_invalidations: AtomicU64,
    pub upstream_requests: AtomicU64,
    pub upstream_errors: AtomicU64,
    pub upstream_duration_micros_total: AtomicU64,
}

#[derive(Debug, Serialize)]
pub struct MetricsSnapshot {
    pub status: &'static str,
    pub uptime_secs: u64,
    pub requests_total: u64,
    pub active_in_flight: u64,
    pub shield_blocked: u64,
    pub rate_limited: u64,
    pub concurrency_rejected: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub single_flight_coalesced: u64,
    pub cache_invalidations: u64,
    pub upstream_requests: u64,
    pub upstream_errors: u64,
    pub upstream_avg_latency_ms: f64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            requests_total: AtomicU64::new(0),
            active_in_flight: AtomicU64::new(0),
            shield_blocked: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            concurrency_rejected: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            single_flight_coalesced: AtomicU64::new(0),
            cache_invalidations: AtomicU64::new(0),
            upstream_requests: AtomicU64::new(0),
            upstream_errors: AtomicU64::new(0),
            upstream_duration_micros_total: AtomicU64::new(0),
        }
    }

    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_upstream_latency(&self, micros: u64) {
        self.upstream_requests.fetch_add(1, Ordering::Relaxed);
        self.upstream_duration_micros_total
            .fetch_add(micros, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let up_reqs = self.upstream_requests.load(Ordering::Relaxed);
        let up_micros = self.upstream_duration_micros_total.load(Ordering::Relaxed);
        let avg_ms = if up_reqs == 0 {
            0.0
        } else {
            (up_micros as f64) / (up_reqs as f64) / 1000.0
        };

        MetricsSnapshot {
            status: "ok",
            uptime_secs: self.started_at.elapsed().as_secs(),
            requests_total: self.requests_total.load(Ordering::Relaxed),
            active_in_flight: self.active_in_flight.load(Ordering::Relaxed),
            shield_blocked: self.shield_blocked.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            concurrency_rejected: self.concurrency_rejected.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            single_flight_coalesced: self.single_flight_coalesced.load(Ordering::Relaxed),
            cache_invalidations: self.cache_invalidations.load(Ordering::Relaxed),
            upstream_requests: up_reqs,
            upstream_errors: self.upstream_errors.load(Ordering::Relaxed),
            upstream_avg_latency_ms: (avg_ms * 100.0).round() / 100.0,
        }
    }
}

/// RAII guard so `active_in_flight` always decrements even on early returns, cancellations,
/// or streaming responses that outlive `handle_request`.
pub struct InFlightGuard {
    metrics: Arc<Metrics>,
}

impl InFlightGuard {
    pub fn new(metrics: Arc<Metrics>) -> Self {
        metrics.active_in_flight.fetch_add(1, Ordering::Relaxed);
        Self { metrics }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.metrics.active_in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}
