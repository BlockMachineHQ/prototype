//! JSON-RPC 2.0 query plugin for the bm bridge.
//!
//! This crate is the wire-in point between the bm replayer's query surface
//! (`lib/bridge`) and Solana-shaped RPC clients. A dedicated plugin thread
//! owns a private tokio runtime (see [`runtime`]) and serves JSON-RPC 2.0
//! over HTTP: the bridge view backs `getSlot` / `getBlockHeight` /
//! `getLatestBlockhash` / `isBlockhashValid`, the committed-account reader
//! backs `getAccountInfo` / `getBalance`, and `getHealth` / `getVersion`
//! are liveness. Everything else is method-not-found — bm serves only what
//! it has a source for.
//!
//! Documented deviations from a Solana RPC: `processed` resolves to the
//! Tower-votable frozen bank (agave `handle_votable_bank` semantics — the
//! session tower's last vote, leading the latch commit frontier by the
//! unconfirmed window; the committed frontier until its first selection);
//! `confirmed` resolves to bm's cluster commitment — the exact-`(slot,
//! hash)` >2/3 optimistically confirmed tip, published when a bm bank
//! freezes at the slot (session-local RAM state); `finalized` resolves to
//! bm's applied root (the verified supermajority root whose writes reached
//! the durable store); and bm's transitional 52% `ConfirmedGate` is a
//! separate bridge event, not a commitment;
//! `getBlockHeight` and the blockhash ring are level-agnostic; account
//! reads resolve through the replay overlay (committed-but-unapplied
//! writes included; root-lag below the applied root is correct by
//! construction — no optimistic durable commit exists); a store read
//! failure answers `-32603` rather than a missing account.
//!
//! Containment contract: plugin code must never call the threads-only
//! substrate's sync helpers (`solana-net-utils` panics inside a runtime) or
//! take substrate locks; replayer state arrives via the bridge's lock-free
//! view and its installed account reader only.

mod error;
mod methods;
mod runtime;
mod server;

/// Metric names + `describe()` for the `/metrics` surface (registered by
/// `bin/bm` after the recorder is installed).
pub mod metrics;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bm_bridge::Bridge;

pub use crate::runtime::PluginHandle;

/// Spawn the RPC plugin server bound to `bind`, connected to `bridge`.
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
    runtime::spawn_server("bm-plugin-rpc", listener, addr, exit, bridge, server::serve)
}
