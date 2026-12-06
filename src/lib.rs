pub mod cache;
pub mod concurrency;
pub mod config;
pub mod metrics;
pub mod proxy;
pub mod shield;

use axum::Router;
use axum::extract::connect_info::Connected;
use axum::serve::{IncomingStream, Listener};
use proxy::AppState;
use shield::ClientPeer;
use std::io;
use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::UnixListener;

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .fallback(proxy::handle_request)
        .with_state(state)
}

pub struct NoDelayTcpListener(pub TcpListener);

impl Listener for NoDelayTcpListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // Delegate to TcpListener's Listener impl which handles accept errors/backoff cleanly,
        // then disable Nagle's algorithm to avoid delayed-ACK stalls on small HTTP packets.
        let (stream, addr) = Listener::accept(&mut self.0).await;
        let _ = stream.set_nodelay(true);
        (stream, addr)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

impl Connected<IncomingStream<'_, NoDelayTcpListener>> for ClientPeer {
    fn connect_info(target: IncomingStream<'_, NoDelayTcpListener>) -> Self {
        Self::Tcp(*target.remote_addr())
    }
}

#[cfg(unix)]
impl Connected<IncomingStream<'_, UnixListener>> for ClientPeer {
    fn connect_info(_target: IncomingStream<'_, UnixListener>) -> Self {
        Self::Unix
    }
}
