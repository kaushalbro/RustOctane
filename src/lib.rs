pub mod cache;
pub mod concurrency;
pub mod config;
pub mod metrics;
pub mod proxy;
pub mod shield;

use axum::Router;
use proxy::AppState;

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .fallback(proxy::handle_request)
        .with_state(state)
}
