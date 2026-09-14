//! Replay integration. `native_feed` owns the native Bank path; the application's
//! existing `feed` remains until its bootstrap and lifecycle callers migrate.

pub(crate) type ReplayTransaction =
    solana_runtime_transaction::runtime_transaction::RuntimeTransaction<
        solana_transaction::sanitized::SanitizedTransaction,
    >;

pub mod bankhash;
pub mod commitment;
pub mod confirmed;
pub mod driver;
pub mod fee_governor;
pub mod feed;
mod frozen_banks;
pub mod metrics;
/// Native Bank execution and root ownership used by `native_driver`.
pub mod native;
pub mod native_bridge;
pub mod native_driver;
pub mod native_feed;
pub mod native_gossip;
pub mod native_ingress;
pub mod native_live;
pub mod native_oracle;
pub mod overlay;
pub mod slot_params;
pub mod stakes;
pub mod status_cache;

// Private helpers below use `mod`; observer modules use `pub mod` and are public.
mod alt;
mod callback;
mod core_bpf_migration;
mod features;
mod fees;
mod locks;
pub mod observer;
pub mod observer_root;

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
mod oracle;
mod read_cache;
mod rewards;
mod scheduler;
pub mod shadow;
mod sysvars;
mod timestamp;
mod wait_metrics;
mod wall_metrics;

pub use driver::{
    APPLIED_ROOT_CHECKPOINT_SECTION, BankHashSeed, DriverSeed, EPOCH_SOURCE_CHECKPOINT_SECTION,
    EpochSource, EpochStakes, INFLATION_CHECKPOINT_SECTION, ReplayDriver, ResumeSeed,
};
pub use feed::{
    FeedExit, ReplayHarness, publish_cluster_confirmed, spawn_feed, spawn_spool_collector,
};
pub use native_live::forward_prefilter_max;
pub use overlay::{OverlayAccount, OverlayError, OverlayFlushWorker, OverlayReader, OverlayStore};
pub use stakes::{
    CHECKPOINT_SECTION as STAKES_CHECKPOINT_SECTION, ReplayStakesCache, ReplayStakesError,
    ReplayStakesSeed,
};
