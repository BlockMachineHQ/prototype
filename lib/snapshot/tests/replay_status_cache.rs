// Compile/test the isolated replay module without editing replay/lib.rs. The
// module uses only the snapshot crate's pinned leaf dependencies, no SVM/Bank.
#[path = "../../replay/src/status_cache.rs"]
mod status_cache;
