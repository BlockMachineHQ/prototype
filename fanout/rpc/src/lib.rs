//! JSON-RPC 2.0 query plugin for the bm bridge (scaffold).
//!
//! This crate is the wire-in point between the bm replayer's future query
//! surface (`lib/bridge`) and Solana-shaped RPC clients. Scaffold state: a
//! dedicated plugin thread owns a private tokio runtime (see [`runtime`]) and
//! serves JSON-RPC 2.0 over HTTP with `getHealth` and a `getVersion` stub.
//! Method handlers will consume the bridge view once `lib/bridge` lands.
//!
//! Containment contract: plugin code must never call the threads-only
//! substrate's sync helpers (`solana-net-utils` panics inside a runtime) or
//! take substrate locks; replayer state arrives via crossbeam channels from
//! the bridge. Not yet wired into `bin/bm`.

mod error;
mod methods;
mod runtime;
mod server;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

pub use crate::runtime::PluginHandle;

/// Spawn the RPC plugin server bound to `bind`.
///
/// Binds synchronously (so `:0` ports resolve via [`PluginHandle::local_addr`])
/// and serves on a dedicated plugin thread until `exit` is set or the returned
/// handle is dropped.
pub fn spawn(bind: SocketAddr, exit: Arc<AtomicBool>) -> std::io::Result<PluginHandle> {
    let listener = std::net::TcpListener::bind(bind)?;
    let addr = listener.local_addr()?;
    runtime::spawn_server("bm-plugin-rpc", listener, addr, exit, server::serve)
}
