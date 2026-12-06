use rustoctane::build_router;
use rustoctane::config::Config;
use rustoctane::proxy::AppState;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rustoctane=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let config_path = resolve_config_path();
    let config = match Config::load(config_path.as_deref()) {
        Ok(cfg) => cfg,
        Err(err) => {
            error!("{err}");
            std::process::exit(1);
        }
    };

    let listen_addr = config.server.listen_addr.clone();
    let upstream_url = config.server.upstream_url.clone();
    let cache_enabled = config.cache.enabled && !config.cache.rules.is_empty();
    let cache_rules = config.cache.rules.len();
    let concurrency_rules = config.concurrency.rules.len();

    let state = AppState::new(config);
    let app = build_router(state).into_make_service_with_connect_info::<SocketAddr>();

    let listener = match TcpListener::bind(&listen_addr).await {
        Ok(l) => l,
        Err(err) => {
            error!("failed to bind {listen_addr}: {err}");
            std::process::exit(1);
        }
    };

    info!(
        listen = %listen_addr,
        upstream = %upstream_url,
        cache_enabled,
        cache_rules,
        concurrency_rules,
        "RustOctane gateway started"
    );

    if let Err(err) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        error!("server error: {err}");
        std::process::exit(1);
    }
}

fn resolve_config_path() -> Option<PathBuf> {
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--config" || arg == "-c" {
            if let Some(path) = args.next() {
                return Some(PathBuf::from(path));
            }
            error!("--config requires a file path");
            std::process::exit(1);
        }
        if let Some(path) = arg.strip_prefix("--config=") {
            return Some(PathBuf::from(path));
        }
    }

    if let Ok(path) = env::var("RUSTOCTANE_CONFIG") {
        if !path.trim().is_empty() {
            return Some(PathBuf::from(path));
        }
    }

    let default_local = PathBuf::from("config.toml");
    if default_local.exists() {
        Some(default_local)
    } else {
        None
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("shutdown signal received, draining connections");
}
