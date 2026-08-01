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
#[cfg(feature = "ports")]
pub mod ports;
#[cfg(feature = "ports")]
mod state;
#[cfg(feature = "ports")]
pub use state::{MemoryReplayState, MemoryReplayStateError};
#[cfg(feature = "kernel")]
pub mod stakes;

// Internal-only helpers — not part of the crate's public API.
#[cfg(feature = "kernel")]
mod core_bpf_migration;
#[cfg(feature = "kernel")]
mod current_slot;
#[cfg(feature = "kernel")]
mod features;
#[cfg(feature = "kernel")]
mod fees;
#[cfg(feature = "kernel")]
mod locks;
#[cfg(feature = "kernel")]
mod rewards;
#[cfg(feature = "kernel")]
mod scheduler;
#[cfg(feature = "kernel")]
mod sysvars;
#[cfg(all(test, feature = "kernel"))]
mod test_executor;
#[cfg(feature = "kernel")]
mod timestamp;

#[cfg(feature = "kernel")]
pub use driver::{
    BankHashSeed, DriverSeed, EPOCH_ARTIFACTS_CHECKPOINT_SECTION, INFLATION_CHECKPOINT_SECTION,
    ReplayDriver, ResumeSeed,
};
#[cfg(feature = "kernel")]
pub use feed::{BLOCK_ID_CHECKPOINT_SECTION, decode_block_ref, encode_block_ref};
#[cfg(feature = "kernel")]
pub use kernel::{
    AppliedBlock, AppliedVote, BlockPreflight, ExecutionStats, KernelError, PreparedBlock,
    ReplayKernel, ReplayResources,
};
#[cfg(feature = "kernel")]
pub use stakes::{
    CHECKPOINT_SECTION as STAKES_CHECKPOINT_SECTION, ReplayStakesCache, ReplayStakesError,
    ReplayStakesSeed,
};
