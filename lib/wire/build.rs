// tonic-build runs prost-build under the hood. We compile the geyser +
// solana-storage protos into one OUT_DIR so the future gRPC binary can
// `include_proto!` them via `bm_wire::pb`. The snapshot wire protocol does
// NOT use a .proto — it lives in src/snapshot/ as hand-rolled types so the
// crate can compile/link without protoc on hosts that only consume the
// snapshot client.
fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=proto/geyser.proto");
    println!("cargo:rerun-if-changed=proto/solana-storage.proto");

    // build_server = false: we only need types here. The actual gRPC server
    // will live in a binary and can compile its own server stub when it
    // needs one. Keeping server stubs out of bm-wire avoids forcing every
    // wire-types consumer to compile tonic's server scaffolding.
    tonic_build::configure()
        .build_server(false)
        .build_client(false)
        .compile(
            &["proto/geyser.proto", "proto/solana-storage.proto"],
            &["proto"],
        )
        .map_err(|e| std::io::Error::other(format!("compile geyser/storage protos: {e}")))?;

    Ok(())
}
