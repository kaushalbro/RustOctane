use crate::config::{ConcurrencyConfig, route_matches_prefix};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

#[derive(Debug)]
struct RouteLimiter {
    prefix: String,
    semaphore: Arc<Semaphore>,
    queue_timeout: Duration,
}

#[derive(Debug)]
pub struct ConcurrencyGuard {
    enabled: bool,
    global_semaphore: Arc<Semaphore>,
    global_timeout: Duration,
    routes: Vec<RouteLimiter>,
}

pub struct ConcurrencyPermits {
    _route_permit: Option<OwnedSemaphorePermit>,
    _global_permit: Option<OwnedSemaphorePermit>,
}

impl ConcurrencyGuard {
    pub fn new(cfg: &ConcurrencyConfig) -> Self {
        let routes = cfg
            .rules
            .iter()
            .map(|r| RouteLimiter {
                prefix: r.prefix.clone(),
                semaphore: Arc::new(Semaphore::new(r.max_concurrent)),
                queue_timeout: Duration::from_millis(r.queue_timeout_ms),
            })
            .collect();

        Self {
            enabled: cfg.enabled,
            global_semaphore: Arc::new(Semaphore::new(cfg.global_max_in_flight)),
            global_timeout: Duration::from_millis(cfg.global_queue_timeout_ms),
            routes,
        }
    }

    pub async fn acquire(&self, path: &str) -> Result<ConcurrencyPermits, ()> {
        if !self.enabled {
            return Ok(ConcurrencyPermits {
                _route_permit: None,
                _global_permit: None,
            });
        }

        // Acquire the route-specific permit BEFORE the global permit so queued slow
        // routes (e.g. /reports/export) do not consume global in-flight slots.
        let route_permit = if let Some(rule) = self
            .routes
            .iter()
            .find(|r| route_matches_prefix(path, &r.prefix))
        {
            match timeout(rule.queue_timeout, Arc::clone(&rule.semaphore).acquire_owned()).await {
                Ok(Ok(permit)) => Some(permit),
                _ => return Err(()),
            }
        } else {
            None
        };

        let global_permit = match timeout(
            self.global_timeout,
            Arc::clone(&self.global_semaphore).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Some(permit),
            _ => return Err(()),
        };

        Ok(ConcurrencyPermits {
            _route_permit: route_permit,
            _global_permit: global_permit,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConcurrencyRule;

    #[tokio::test]
    async fn limits_slow_route_without_blocking_normal_routes() {
        let cfg = ConcurrencyConfig {
            enabled: true,
            global_max_in_flight: 2,
            global_queue_timeout_ms: 20,
            rules: vec![ConcurrencyRule {
                prefix: "/reports".to_string(),
                max_concurrent: 1,
                queue_timeout_ms: 20,
            }],
        };

        let guard = ConcurrencyGuard::new(&cfg);
        let p1 = guard.acquire("/reports/monthly").await.unwrap();
        // Second concurrent /reports request rejects after 20ms timeout.
        assert!(guard.acquire("/reports/yearly").await.is_err());
        // Normal ERP route still gets the remaining global slot.
        let p2 = guard.acquire("/api/invoices").await.unwrap();
        drop(p1);
        drop(p2);
    }
}
