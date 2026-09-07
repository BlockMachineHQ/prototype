//! Yellowstone-shaped gRPC plugin for the bm bridge.
//!
//! This crate is the wire-in point between the bm replayer's streaming and
//! query surfaces (`lib/bridge`) and gRPC clients. A dedicated plugin thread
//! owns a private tokio runtime (see [`runtime`]) and serves the Yellowstone
//! `geyser.Geyser` contract (`proto/geyser.proto`, plus its vendored
//! `solana-storage.proto` dependency).
//!
//! Connection to the bridge: [`spawn`] takes the shared `Arc<Bridge>` handle.
//! `Subscribe` serves **slot filters and account filters** — a subscription
//! gets bounded crossbeam receivers from the bridge hub (slot lifecycle)
//! and/or the accounts hub (net per-slot account-update batches), and
//! `spawn_blocking` forwarders hand events to the async response stream;
//! every other filter kind is refused until bm has a retention source. The
//! unary state methods (`GetSlot`, `GetBlockHeight`, `GetLatestBlockhash`,
//! `IsBlockhashValid`) pin one immutable commitment bank. `Ping`/`GetVersion`
//! report liveness. `SubscribeDeshred` and `SubscribeReplayInfo` stay refused (no
//! data source). Slot phases map bm-neutral bridge vocabulary to Yellowstone
//! statuses: only actual bank selection `Processed` maps to `PROCESSED`;
//! cluster `Confirmed` maps to `CONFIRMED`, `Rooted` to `FINALIZED`, and
//! `WindowComplete` to `COMPLETED`. Missing query banks are unavailable, with no
//! mutable-reader or watermark fallback. Accounts remain root-cadence updates.
//!
//! Containment contract: plugin code must never call the threads-only
//! substrate's sync helpers (`solana-net-utils` panics inside a runtime) or
//! take driver/fork-choice locks; replayer state arrives via crossbeam channels
//! and immutable bank pins. Wired into `bin/bm` behind opt-in `--stream-bind`;
//! replay owns the exact-bank publication adapter.

mod account_filters;
mod runtime;
mod server;
mod service;

/// Generated `geyser` contract types (plus the vendored `solana.storage`
/// messages they reference). Public so integration tests, health checks, and
/// future `bin/bm` wiring can use the client and update types.
pub mod proto;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bm_bridge::Bridge;

pub use crate::runtime::PluginHandle;

/// Spawn the gRPC streaming plugin server bound to `bind`, connected to
/// `bridge`.
///
/// Binds synchronously (so `:0` ports resolve via [`PluginHandle::local_addr`])
/// and serves on a dedicated plugin thread until `exit` is set or the returned
/// handle is dropped.
pub fn spawn(
    bind: SocketAddr,
    exit: Arc<AtomicBool>,
    bridge: Arc<Bridge>,
) -> std::io::Result<PluginHandle> {
    let listener = std::net::TcpListener::bind(bind)?;
    let addr = listener.local_addr()?;
    runtime::spawn_server("bm-stream", listener, addr, exit, bridge, server::serve)
}
