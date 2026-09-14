//! Native Agave Bank replay with BM storage, ingress and fanout ownership.

pub mod commitment;
/// Native Bank execution and root ownership used by `native_driver`.
pub mod native;
pub mod native_bridge;
pub mod native_driver;
pub mod native_feed;
pub mod native_gossip;
pub mod native_ingress;
pub mod native_live;
pub mod native_metrics;
pub mod native_policy;

/// Signed transport batch. Native consensus owns signature, signer, root and
/// epoch intake; preserving the complete transaction preserves native ordering.
pub type GossipVoteBatch = Vec<solana_transaction::Transaction>;

/// Test-support: remove `prefix`-matching temp dirs older than an hour —
/// leaked fixture stores from crashed/unfinished test runs (each opens a
/// real store with a pre-allocated delta segment; leaks accumulate to
/// gigabytes on RAM-backed tmpfs hosts). Best-effort; ignores errors.
#[cfg(test)]
#[doc(hidden)]
pub fn sweep_stale_test_dirs(prefix: &str) {
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        - std::time::Duration::from_secs(3600);
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(prefix) {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
            .is_some_and(|m| m < cutoff);
        if stale {
            std::fs::remove_dir_all(entry.path()).ok();
        }
    }
}
pub use native_live::{forward_prefilter_max, spawn_spool_collector};
