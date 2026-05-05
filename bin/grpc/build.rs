fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Re-run only when the protos themselves change. tonic-build's default is
    // also fine but being explicit prevents needless rebuilds when only Rust
    // source under src/ changes.
    println!("cargo:rerun-if-changed=proto/geyser.proto");
    println!("cargo:rerun-if-changed=proto/solana-storage.proto");

    tonic_build::configure()
        .build_client(false)
        .compile(&["proto/geyser.proto"], &["proto"])?;

    Ok(())
}
