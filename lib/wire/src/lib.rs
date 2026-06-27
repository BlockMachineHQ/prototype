//! BlockMachine wire boundary — protobuf-generated Yellowstone types
//! (geyser + solana.storage). Consumed by the future gRPC egress binary.
//! Generated at build time; this crate does not run a tonic server itself.

pub mod pb {
    /// Yellowstone geyser surface. `tonic::include_proto!` resolves
    /// generated files in `OUT_DIR` (set by `build.rs`).
    // prost-generated code: the `UpdateOneof` variants differ in size by design
    // (boxing them is the generator's call, not ours).
    #[allow(clippy::large_enum_variant)]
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
