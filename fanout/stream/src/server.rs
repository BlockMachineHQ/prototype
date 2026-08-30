//! Tonic transport serving of the `geyser.Geyser` service.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bm_bridge::Bridge;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use crate::proto::geyser::geyser_server::GeyserServer;
use crate::service::GeyserService;

/// Grace period for in-flight RPCs after a shutdown signal before the serve
/// future is dropped and connections are hard-closed. Graceful drain alone
/// waits for peer connection close, so a stuck subscriber must not be able to
/// block plugin shutdown indefinitely.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

pub(crate) async fn serve(
    listener: tokio::net::TcpListener,
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    bridge: Arc<Bridge>,
) {
    let incoming = TcpListenerStream::new(listener);
    let service = GeyserService::new(bridge, Arc::clone(&exit), Arc::clone(&shutdown));
    let server = Server::builder()
        .add_service(GeyserServer::new(service))
        .serve_with_incoming(incoming);
    tokio::select! {
        result = server => {
            if let Err(error) = result {
                tracing::error!(%error, "bm-stream server failed");
            }
        }
        () = signal_then_grace(exit, shutdown) => {
            tracing::debug!("bm-stream shutdown grace elapsed; forcing close");
        }
    }
}

/// Wait for either the caller's `exit` flag or the private `PluginHandle`
/// shutdown flag (poll cadence mirrors the metrics server's accept poll,
/// `lib/metrics/src/server.rs`), then hold the grace period open for in-flight
/// RPCs before returning to force the serve future closed.
async fn signal_then_grace(exit: Arc<AtomicBool>, shutdown: Arc<AtomicBool>) {
    loop {
        if exit.load(Ordering::Relaxed) || shutdown.load(Ordering::Relaxed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(SHUTDOWN_GRACE).await;
}
