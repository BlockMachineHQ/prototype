//! JSON-RPC 2.0 query plugin for the bm bridge.
//!
//! This crate is the wire-in point between the bm replayer's query surface
//! (`lib/bridge`) and Solana-shaped RPC clients. A dedicated plugin thread
//! owns a private tokio runtime (see [`runtime`]) and serves JSON-RPC 2.0
//! over HTTP: immutable commitment bank pins back `getSlot` / `getBlockHeight` /
//! `getLatestBlockhash` / `isBlockhashValid` / `getAccountInfo` / `getBalance`.
//! `getHealth` / `getVersion`
//! are liveness. Everything else is method-not-found — bm serves only what
//! it has a source for.
//!
//! Each state query resolves commitment once and holds that bank through the
//! response. No mutable canonical-reader or slot-watermark fallback exists.
//! Confirmed serves the published slot-keyed frozen bank, not an attested-hash
//! guess; finalized serves the published applied-root bank. Missing bank and
//! store failures answer `-32603`, never account absence. Shipped deviations
//! remain: omitted commitment means processed, omitted encoding means base64,
//! and latest-blockhash value includes a slot field. `minContextSlot` is checked
//! against the pinned bank, not a separately sampled watermark.
//!
//! Containment contract: plugin code must never call the threads-only
//! substrate's sync helpers (`solana-net-utils` panics inside a runtime) or
//! take driver/fork-choice locks; replayer state arrives via immutable bank
//! pins. Storage/preimage locks inside the bank account reader are allowed.

mod error;
mod methods;
mod runtime;
mod server;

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
