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

mod batch;
mod config;
mod metrics;
mod pump;
mod server;

/// Generated bm.stream.v1 types + server/client stubs. Public so bin/stream-check
/// and customers can build against the same client.
pub mod pb {
    tonic::include_proto!("bm.stream.v1");
}

pub use batch::SlotBatch;
pub use config::StreamConfig;

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

use crossbeam_channel::Sender;
use tokio::net::TcpListener;
use tokio::runtime::Builder;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use server::{AccountStreamSvc, Registry};

/// Handle the feed holds to publish sealed slots. Cloneable and cheap; [`send`]
/// is non-blocking and drops on a full channel — it must never slow the replay
/// critical path.
///
/// [`send`]: StreamTap::send
#[derive(Clone)]
pub struct StreamTap {
    tx: Sender<Arc<SlotBatch>>,
    dropped: Arc<AtomicU64>,
}

impl StreamTap {
    /// Publish one sealed slot. Non-blocking: on a full channel (pump behind)
    /// the batch is dropped and a counter bumped — the replay thread never waits.
    #[inline]
    pub fn send(&self, batch: Arc<SlotBatch>) {
        if self.tx.try_send(batch).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Cumulative slots dropped at the tap. The pump publishes the delta to
    /// `bm_stream_tap_dropped_total`; this accessor is for the feed's own logs.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

/// The running egress: owns the pump thread + the gRPC runtime thread. Dropping
/// it detaches them (process-lifetime); v1 has no graceful shutdown.
pub struct StreamServer {
    _pump: JoinHandle<()>,
    _grpc: JoinHandle<()>,
}

impl StreamServer {
    /// Start the pump + gRPC server and hand back the [`StreamTap`] for the feed
    /// to hold. Binds **synchronously** so a bad `--stream-bind` fails fast here,
    /// not later on a background thread.
    pub fn spawn(cfg: StreamConfig) -> io::Result<(Self, StreamTap)> {
        metrics::describe();

        let (tx, rx) = crossbeam_channel::bounded::<Arc<SlotBatch>>(cfg.tap_capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let tap = StreamTap {
            tx,
            dropped: dropped.clone(),
        };

        let registry = Registry::default();

        // gRPC runtime: build it, bind synchronously (fail fast), then serve on
        // its own thread. The runtime is moved into that thread so it stays alive.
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
            .spawn(move || pump::run(rx, registry, dropped))?;

        tracing::info!(bind = %cfg.bind, "bm-stream egress listening");
        Ok((Self {
            _pump: pump,
            _grpc: grpc,
        }, tap))
    }
}
