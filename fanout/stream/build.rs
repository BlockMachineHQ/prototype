//! Compile `proto/geyser.proto` (plus its `proto/solana-storage.proto` import)
//! into the generated server/client modules (`src/proto.rs`). Both files must
//! be compiled together: geyser's update messages reference
//! `solana.storage.ConfirmedBlock` types, and prost resolves cross-package
//! references only against packages it generates.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/geyser.proto");
    println!("cargo:rerun-if-changed=proto/solana-storage.proto");
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &["proto/geyser.proto", "proto/solana-storage.proto"],
            &["proto"],
        )?;
    Ok(())
}
