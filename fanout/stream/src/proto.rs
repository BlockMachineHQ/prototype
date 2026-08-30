//! Generated protobuf/gRPC types for the Yellowstone-shaped `geyser` contract
//! (see `proto/geyser.proto`) and its vendored `solana.storage` dependency
//! (`proto/solana-storage.proto`).
//!
//! prost generates cross-package references as `super::` chains, so every
//! package must be included at a module path mirroring its proto package
//! (`geyser` next to `solana::storage::confirmed_block`); a flat include of
//! `geyser.rs` would not resolve.

#[allow(clippy::all)]
pub mod geyser {
    tonic::include_proto!("geyser");
}

#[allow(clippy::all)]
pub mod solana {
    pub mod storage {
        pub mod confirmed_block {
            tonic::include_proto!("solana.storage.confirmed_block");
        }
    }
}
