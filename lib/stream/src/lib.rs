//! bm-stream — confirmed account-state egress (bm.stream.v1).
//!
//! A tonic gRPC server fed by a **bounded, drop-on-full** tap off the replay
//! feed. The design contract (docs/design/bm-stream-egress.md) is that the
//! egress must not affect replay **in any shape**:
//!
//! 1. On the replay critical path the feed does one thing: [`StreamTap::send`],
//!    a non-blocking `try_send` of an `Arc<SlotBatch>` (the Arc replaces a
//!    clone). It never blocks and never touches the metrics facade.
//! 2. Full channel ⇒ drop + counter, never `send`. Backpressure resolves toward
//!    the customer, never toward replay.
//! 3. The stream never reads the store (all bytes travel in the batch), so it
//!    never contends with replay's account reads. No historical backfill in v1.
//! 4. All real work — protobuf serialization, filtering, fan-out — runs on the
//!    dedicated `bmStreamPump` thread; the tonic runtime does socket/TLS only.
//! 5. Opt-in: no server ⇒ the feed holds `Option<StreamTap> = None` and takes a
//!    predictable not-taken branch.
//!
//! **Feature gating.** [`SlotBatch`] + [`StreamTap`] are always available and
//! tokio-free, so bm-replay depends on this crate without an async runtime in
//! its tree. The gRPC server (and the generated `pb` types) live behind the
//! `server` feature (bin/bm) / `client` feature (bin/stream-check).

mod batch;
mod tap;

pub use batch::SlotBatch;
pub use tap::StreamTap;

#[cfg(any(feature = "server", feature = "client"))]
/// Generated bm.stream.v1 types + server/client stubs. Behind `server`/`client`
/// so the tokio-free default build compiles no gRPC code.
pub mod pb {
    tonic::include_proto!("bm.stream.v1");
}

#[cfg(feature = "server")]
mod config;
#[cfg(feature = "server")]
mod metrics;
#[cfg(feature = "server")]
mod pump;
#[cfg(feature = "server")]
mod server;

#[cfg(feature = "server")]
pub use config::StreamConfig;

#[cfg(feature = "server")]
mod runtime {
    use std::io;
    use std::thread::JoinHandle;

    use tokio::net::TcpListener;
    use tokio::runtime::Builder;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    use crate::config::StreamConfig;
    use crate::pb;
    use crate::server::{AccountStreamSvc, Registry};
    use crate::StreamTap;

    /// The running egress: owns the pump thread + the gRPC runtime thread.
    /// Dropping it detaches them (process-lifetime); v1 has no graceful shutdown.
    pub struct StreamServer {
        _pump: JoinHandle<()>,
        _grpc: JoinHandle<()>,
    }

    impl StreamServer {
        /// Start the pump + gRPC server and hand back the [`StreamTap`] for the
        /// feed to hold. Binds **synchronously** so a bad `--stream-bind` fails
        /// fast here, not later on a background thread.
        pub fn spawn(cfg: StreamConfig) -> io::Result<(StreamServer, StreamTap)> {
            crate::metrics::describe();

            let (tap, rx) = StreamTap::channel(cfg.tap_capacity);
            let tap_dropped = tap.dropped_handle();
            let registry = Registry::default();

            // gRPC runtime: build it, bind synchronously (fail fast), then serve
            // on its own thread. The runtime is moved into that thread to stay
            // alive.
            let rt = Builder::new_multi_thread()
                .worker_threads(cfg.runtime_workers.max(1))
                .thread_name("bmStreamRt")
                .enable_all()
                .build()?;
            let listener = rt.block_on(async { TcpListener::bind(cfg.bind).await })?;
            let svc = AccountStreamSvc {
                registry: registry.clone(),
                subscriber_queue_cap: cfg.subscriber_queue_cap,
            };
            let grpc = std::thread::Builder::new()
                .name("bmStreamGrpc".into())
                .spawn(move || {
                    rt.block_on(async move {
                        let incoming = TcpListenerStream::new(listener);
                        let server = Server::builder()
                            .add_service(pb::account_stream_server::AccountStreamServer::new(svc))
                            .serve_with_incoming(incoming);
                        if let Err(e) = server.await {
                            tracing::error!("bm-stream gRPC server exited: {e}");
                        }
                    });
                })?;

            let pump = std::thread::Builder::new()
                .name("bmStreamPump".into())
                .spawn(move || crate::pump::run(rx, registry, tap_dropped))?;

            tracing::info!(bind = %cfg.bind, "bm-stream egress listening");
            Ok((StreamServer { _pump: pump, _grpc: grpc }, tap))
        }
    }
}

#[cfg(feature = "server")]
pub use runtime::StreamServer;
