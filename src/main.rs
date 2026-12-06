use rustoctane::config::{Config, ListenTarget};
use rustoctane::proxy::AppState;
use rustoctane::shield::ClientPeer;
use rustoctane::{NoDelayTcpListener, build_router};
use std::env;
use std::path::PathBuf;
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("rustoctane=info"));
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

    let target = match ListenTarget::parse(&config.server.listen_addr, &config.server.unix_socket_mode)
    {
        Ok(t) => t,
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
    let app = build_router(state).into_make_service_with_connect_info::<ClientPeer>();

    info!(
        listen = %listen_addr,
        upstream = %upstream_url,
        mimalloc = cfg!(feature = "mimalloc"),
        cache_enabled,
        cache_rules,
        concurrency_rules,
        "RustOctane gateway started"
    );

    match target {
        ListenTarget::Tcp(addr) => {
            let listener = match TcpListener::bind(addr).await {
                Ok(l) => NoDelayTcpListener(l),
                Err(err) => {
                    error!("failed to bind {addr}: {err}");
                    std::process::exit(1);
                }
            };
            if let Err(err) = axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
            {
                error!("server error: {err}");
                std::process::exit(1);
            }
        }
        ListenTarget::Unix { path, mode } => {
            #[cfg(unix)]
            serve_unix(path, mode, app).await;
            #[cfg(not(unix))]
            {
                let _ = (path, mode, app);
                error!("unix domain sockets are only supported on Unix platforms");
                std::process::exit(1);
            }
        }
    }
}

#[cfg(unix)]
async fn serve_unix(
    path: PathBuf,
    mode: u32,
    app: axum::extract::connect_info::IntoMakeServiceWithConnectInfo<axum::Router, ClientPeer>,
) {
    use std::fs::{self, Permissions};
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::UnixListener;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(err) = fs::create_dir_all(parent) {
                error!("failed to create socket dir {}: {err}", parent.display());
                std::process::exit(1);
            }
        }
    }

    if path.exists() {
        if let Err(err) = fs::remove_file(&path) {
            error!("failed to remove stale socket {}: {err}", path.display());
            std::process::exit(1);
        }
    }

    let listener = match UnixListener::bind(&path) {
        Ok(l) => l,
        Err(err) => {
            error!("failed to bind unix socket {}: {err}", path.display());
            std::process::exit(1);
        }
    };

    if let Err(err) = fs::set_permissions(&path, Permissions::from_mode(mode)) {
        error!(
            "failed to set permissions {:o} on {}: {err}",
            mode,
            path.display()
        );
        std::process::exit(1);
    }

    let res = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    let _ = fs::remove_file(&path);

    if let Err(err) = res {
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
