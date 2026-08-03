//! BlockMachine's production control plane.
//!
//! ATC owns cross-component ordering while the lower crates own their domain
//! mechanisms.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use thiserror::Error;

mod config;
mod epoch;
mod metrics;
mod process;
mod replay;

pub use config::{
    AtcConfig, AtcConfigError, GossipConfig, IngressConfig, ObservabilityConfig, ReplayConfig,
    SnapshotConfig, SpoolConfig, TvuConfig,
};

#[cfg(test)]
mod epoch_publication_tests;
#[cfg(test)]
mod replay_controller_tests;

const MIN_SHRED_RAM_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Clone)]
pub struct ShutdownToken(Arc<AtomicBool>);

impl ShutdownToken {
    pub fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    pub fn request(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn is_requested(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn flag(&self) -> Arc<AtomicBool> {
        self.0.clone()
    }
}

impl Default for ShutdownToken {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunOutcome {
    Shutdown,
    CleanHalt,
}

#[derive(Debug, Error)]
pub enum AtcError {
    #[error("ATC metrics recorder is process-global and has already been installed")]
    RecorderAlreadyInstalled,
    #[error("ATC runtime failed: {0}")]
    Runtime(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Run the complete process composition once.
///
/// The metrics recorder is process-global and installation is the first runtime
/// acquisition. Once installation succeeds it remains installed even if later
/// startup fails, so any subsequent call returns
/// [`AtcError::RecorderAlreadyInstalled`]. `run` is not a retry or restart API;
/// either operation requires a new process.
pub fn run(config: AtcConfig, shutdown: ShutdownToken) -> Result<RunOutcome, AtcError> {
    process::run(config, shutdown)
}
