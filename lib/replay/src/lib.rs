//! SVM-direct replay layer.

#[cfg(feature = "kernel")]
pub mod bankhash;
#[cfg(feature = "kernel")]
pub mod driver;
#[cfg(feature = "kernel")]
pub mod feed;
#[cfg(feature = "kernel")]
mod kernel;
#[cfg(feature = "kernel")]
pub mod metrics;
#[cfg(feature = "kernel")]
pub mod overlay;
#[cfg(feature = "ports")]
pub mod ports;
#[cfg(feature = "kernel")]
pub mod stakes;

// Internal-only helpers — not part of the crate's public API.
#[cfg(feature = "kernel")]
mod alt;
#[cfg(feature = "kernel")]
mod callback;
#[cfg(feature = "kernel")]
mod core_bpf_migration;
#[cfg(feature = "kernel")]
mod features;
#[cfg(feature = "kernel")]
mod fees;
#[cfg(feature = "kernel")]
mod locks;
#[cfg(feature = "kernel")]
mod oracle;
#[cfg(feature = "kernel")]
mod read_cache;
#[cfg(feature = "kernel")]
mod rewards;
#[cfg(feature = "kernel")]
mod scheduler;
#[cfg(feature = "kernel")]
mod sysvars;
#[cfg(feature = "kernel")]
mod timestamp;

#[cfg(feature = "kernel")]
pub use driver::{
    BankHashSeed, DriverSeed, EPOCH_SOURCE_CHECKPOINT_SECTION, EpochSource, EpochStakes,
    INFLATION_CHECKPOINT_SECTION, ReplayDriver, ResumeSeed,
};
#[cfg(feature = "kernel")]
pub use feed::{ReplayHarness, forward_prefilter_max, spawn_feed, spawn_spool_collector};
#[cfg(feature = "kernel")]
pub use overlay::{OverlayAccount, OverlayError, OverlayFlushWorker, OverlayStore};
#[cfg(feature = "kernel")]
pub use stakes::{
    CHECKPOINT_SECTION as STAKES_CHECKPOINT_SECTION, ReplayStakesCache, ReplayStakesError,
    ReplayStakesSeed,
};
