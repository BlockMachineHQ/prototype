//! gRPC server (MS6). Yellowstone-compatible Subscribe streaming over the
//! [`UpdateBus`]. v0 surface: account + slot streams, Ping, GetVersion,
//! GetSlot, SubscribeReplayInfo. Tx + block streams and the unary
//! GetLatestBlockhash / IsBlockhashValid / GetBlockHeight RPCs are stubbed
//! per docs/stages.md MS6 row.
//!
//! Lifetime: this is the only subsystem in the binary that uses a multi-thread
//! tokio runtime. The runtime is constructed in [`serve`] and torn down when
//! the returned handle is dropped. The rest of the binary stays thread-based;
//! tokio is pulled in just to drive `tonic` + the `broadcast::Receiver` loop.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use tonic::transport::Server;

use crate::geyser::UpdateBus;
use crate::replay::ReplayDriver;

pub mod pb;
pub mod server;

use pb::geyser::geyser_server::GeyserServer;
use server::GeyserService;

pub struct GrpcHandle {
    thread: JoinHandle<()>,
    shutdown: Arc<AtomicBool>,
}

impl GrpcHandle {
    pub fn shutdown(self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.thread.join();
    }
}

/// Spawn the gRPC server on its own multi-thread tokio runtime in a dedicated
/// OS thread. Returns a handle whose `shutdown()` signals graceful shutdown
/// and joins the thread.
pub fn serve(
    bind: SocketAddr,
    bus: UpdateBus,
    driver: Option<Arc<ReplayDriver>>,
    snapshot_slot: u64,
) -> std::io::Result<GrpcHandle> {
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_thread = shutdown.clone();

    let thread = Builder::new()
        .name("solBlockMGrpc".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("solBlockMGrpcRt")
                .build()
                .expect("build grpc runtime");

            runtime.block_on(async move {
                let service = GeyserService::new(bus, driver, snapshot_slot);
                tracing::info!(addr = %bind, "starting grpc server");

                let shutdown_fut = async move {
                    while !shutdown_thread.load(Ordering::Relaxed) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                };

                let result = Server::builder()
                    .add_service(GeyserServer::new(service))
                    .serve_with_shutdown(bind, shutdown_fut)
                    .await;

                if let Err(e) = result {
                    tracing::error!(error = %e, "grpc server exited with error");
                } else {
                    tracing::info!("grpc server shut down");
                }
            });
        })?;

    Ok(GrpcHandle { thread, shutdown })
}
