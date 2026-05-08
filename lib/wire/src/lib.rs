//! BlockMachine wire boundary.
//!
//! - [`pb`]: protobuf-generated Yellowstone types (geyser + solana.storage).
//!   Consumed by the gRPC egress binary. Generated at build time; this
//!   crate does not run a tonic server itself.
//! - [`snapshot`]: blocking, length-delimited TCP protocol for fetching
//!   account state from `bin/snap`'s in-process [`SnapshotTable`]. Used by
//!   `bin/desh` (and any other binary that needs leader-schedule state)
//!   without dragging in `bm-snapshot`'s heavy server-side crates.

pub mod pb {
    /// Yellowstone geyser surface. `tonic::include_proto!` resolves
    /// generated files in `OUT_DIR` (set by `build.rs`).
    pub mod geyser {
        tonic::include_proto!("geyser");
    }

    /// `solana.storage.ConfirmedBlock` schema, imported by geyser.proto.
    /// prost emits one Rust module per protobuf package nesting level —
    /// `solana.storage.ConfirmedBlock` lands at
    /// `solana::storage::confirmed_block`.
    pub mod solana {
        pub mod storage {
            pub mod confirmed_block {
                tonic::include_proto!("solana.storage.confirmed_block");
            }
        }
    }
}

pub mod snapshot;
