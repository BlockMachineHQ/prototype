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
//! unary methods (`GetSlot`, `GetBlockHeight`, `GetLatestBlockhash`,
//! `IsBlockhashValid`, `Ping`, `GetVersion`) read the bridge's lock-free
//! query view. `SubscribeDeshred` and `SubscribeReplayInfo` stay refused (no
//! data source). Slot phases map bm-neutral bridge vocabulary to Yellowstone
//! statuses: the transitional 52% `ConfirmedGate` and the cluster
//! exact-hash >2/3 `Confirmed` both map to `CONFIRMED` (the gate phase is
//! removed when the observer-bank runtime replaces the latch), and the unary
//! methods resolve `confirmed`/`finalized` to the cluster commitments —
//! neither is bm's 52% gate.
//!
//! Containment contract: plugin code must never call the threads-only
//! substrate's sync helpers (`solana-net-utils` panics inside a runtime) or
//! take substrate locks; replayer state arrives via crossbeam channels and
//! lock-free view reads from the bridge. Wired into `bin/bm` behind the
//! opt-in `--stream-bind` flag: the replay feed publishes slot-lifecycle
//! events and the view; the gossip vote listener publishes `ConfirmedGate`
//! latches.

mod account_filters;
mod mux;
mod runtime;
mod server;
mod service;

/// Generated `geyser` contract types (plus the vendored `solana.storage`
/// messages they reference). Public so integration tests, health checks, and
/// future `bin/bm` wiring can use the client and update types.
pub mod proto;

/// Metric names + `describe()` for the `/metrics` surface (registered by
/// `bin/bm` after the recorder is installed).
pub mod metrics;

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
