//! Generated protobuf bindings. Two packages live in the same `OUT_DIR`:
//!
//! * `geyser` — the Yellowstone-compatible service surface from
//!   `proto/geyser.proto`,
//! * `solana.storage.confirmed_block` — the full Solana confirmed-block
//!   schema vendored from agave's `storage-proto/proto/confirmed_block.proto`.
//!   v0 only emits the account + slot variants of `SubscribeUpdate`, but the
//!   tx/block messages still need their nested types defined so the proto
//!   compiles and so MS6.next can wire them in without re-running codegen.
//!
//! The module layout matters: prost-build emits cross-package references as
//! relative paths through `super::*`. The generated `geyser.rs` looks up
//! `super::solana::storage::confirmed_block::Transaction`, so the
//! `solana::storage::confirmed_block` module has to live next to `geyser`
//! under the same parent (`pb`).

#![allow(clippy::all)]

pub mod geyser {
    tonic::include_proto!("geyser");
}

#[allow(dead_code)]
pub mod solana {
    pub mod storage {
        pub mod confirmed_block {
            tonic::include_proto!("solana.storage.confirmed_block");
        }
    }
}
