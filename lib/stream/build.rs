fn main() {
    // Only the server/client features compile the generated code, so only they
    // need protoc. The default (tokio-free) build — the one bm-replay pulls —
    // generates nothing and has no protoc dependency.
    let want = std::env::var_os("CARGO_FEATURE_SERVER").is_some()
        || std::env::var_os("CARGO_FEATURE_CLIENT").is_some();
    if !want {
        return;
    }
    // Same tonic-build pin as the rest of the workspace. Generates the server
    // (we serve it) and the client (bin/stream-check + customers consume it).
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(&["proto/bm_stream.proto"], &["proto"])
        .expect("compile bm.stream.v1 proto");
    println!("cargo:rerun-if-changed=proto/bm_stream.proto");
}
