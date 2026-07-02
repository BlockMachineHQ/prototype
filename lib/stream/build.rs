fn main() {
    // Same tonic-build pin as the rest of the workspace. Unlike the retired
    // bm-wire (server + client both off, types only), bm-stream generates the
    // server (we serve it) and the client (bin/stream-check + customers consume
    // it).
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile(&["proto/bm_stream.proto"], &["proto"])
        .expect("compile bm.stream.v1 proto");
    println!("cargo:rerun-if-changed=proto/bm_stream.proto");
}
