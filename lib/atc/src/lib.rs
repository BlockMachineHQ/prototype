//! BlockMachine's production control plane.
//!
//! ATC owns cross-component ordering while the lower crates own their domain
//! mechanisms.

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use solana_keypair::Keypair;
use solana_net_utils::PortRange;
use solana_pubkey::Pubkey;
use thiserror::Error;

mod epoch;
mod metrics;
mod process;
mod replay;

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

pub struct GossipConfig {
    pub(crate) entrypoints: Vec<SocketAddr>,
    pub(crate) host: SocketAddr,
    pub(crate) identity: Arc<Keypair>,
    pub(crate) peer_discovery_timeout: Duration,
    pub(crate) peer_discovery_target: usize,
}

impl GossipConfig {
    pub fn new(
        entrypoints: Vec<SocketAddr>,
        host: SocketAddr,
        identity: Arc<Keypair>,
        peer_discovery_timeout: Duration,
        peer_discovery_target: usize,
    ) -> Self {
        Self {
            entrypoints,
            host,
            identity,
            peer_discovery_timeout,
            peer_discovery_target,
        }
    }
}

pub struct SnapshotConfig {
    pub(crate) archives_dir: PathBuf,
    pub(crate) ledger_dir: PathBuf,
    pub(crate) connect_timeout: Duration,
    pub(crate) probe_timeout: Duration,
    pub(crate) min_peer_kbps: u64,
}

impl SnapshotConfig {
    pub fn new(
        archives_dir: PathBuf,
        ledger_dir: PathBuf,
        connect_timeout: Duration,
        probe_timeout: Duration,
        min_peer_kbps: u64,
    ) -> Self {
        Self {
            archives_dir,
            ledger_dir,
            connect_timeout,
            probe_timeout,
            min_peer_kbps,
        }
    }
}

pub enum IngressConfig {
    Turbine { port_range: PortRange },
    Jito { bind_addr: SocketAddr },
}

pub struct TvuConfig {
    pub(crate) ingress: IngressConfig,
    pub(crate) num_sockets: usize,
    pub(crate) recv_buffer_bytes: Option<usize>,
    pub(crate) shreds_dir: Option<PathBuf>,
    pub(crate) shred_ram_slots: u64,
    pub(crate) shred_ram_bytes: u64,
    pub(crate) identity_spill_bytes: u64,
    pub(crate) repair: bool,
    pub(crate) repair_port: u16,
    pub(crate) repair_validators: Vec<Pubkey>,
}

impl TvuConfig {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ingress: IngressConfig,
        num_sockets: usize,
        recv_buffer_bytes: Option<usize>,
        shreds_dir: Option<PathBuf>,
        shred_ram_slots: u64,
        shred_ram_bytes: u64,
        identity_spill_bytes: u64,
        repair: bool,
        repair_port: u16,
        repair_validators: Vec<Pubkey>,
    ) -> Self {
        Self {
            ingress,
            num_sockets,
            recv_buffer_bytes,
            shreds_dir,
            shred_ram_slots,
            shred_ram_bytes,
            identity_spill_bytes,
            repair,
            repair_port,
            repair_validators,
        }
    }
}

pub struct ReplayConfig {
    pub(crate) execution_threads: usize,
    pub(crate) read_cache_bytes: usize,
    pub(crate) checkpoint_interval_slots: u64,
}

impl ReplayConfig {
    pub fn new(
        execution_threads: usize,
        read_cache_bytes: usize,
        checkpoint_interval_slots: u64,
    ) -> Self {
        Self {
            execution_threads,
            read_cache_bytes,
            checkpoint_interval_slots,
        }
    }
}

pub struct SpoolConfig {
    pub(crate) leader_window_behind: u64,
    pub(crate) leader_window_ahead: u64,
}

impl SpoolConfig {
    pub fn new(leader_window_behind: u64, leader_window_ahead: u64) -> Self {
        Self {
            leader_window_behind,
            leader_window_ahead,
        }
    }
}

pub struct ObservabilityConfig {
    pub(crate) metrics_bind: SocketAddr,
}

impl ObservabilityConfig {
    pub fn new(metrics_bind: SocketAddr) -> Self {
        Self { metrics_bind }
    }
}

pub struct AtcConfig {
    pub(crate) gossip: GossipConfig,
    pub(crate) snapshot: SnapshotConfig,
    pub(crate) tvu: TvuConfig,
    pub(crate) replay: ReplayConfig,
    pub(crate) spool: SpoolConfig,
    pub(crate) observability: ObservabilityConfig,
}

#[derive(Debug, Error)]
pub enum AtcConfigError {
    #[error("at least one gossip entrypoint is required")]
    NoEntrypoints,
    #[error("TVU socket count must be nonzero")]
    ZeroTvuSockets,
    #[error("shred RAM budget must be at least {MIN_SHRED_RAM_BYTES} bytes (512 MiB)")]
    ShredRamTooSmall,
    #[error("shred RAM budget must be even so its two bounded stores split exactly")]
    OddShredRamBudget,
    #[error("replay checkpoint interval must be nonzero")]
    ZeroCheckpointInterval,
}

impl AtcConfig {
    pub fn new(
        gossip: GossipConfig,
        snapshot: SnapshotConfig,
        tvu: TvuConfig,
        replay: ReplayConfig,
        spool: SpoolConfig,
        observability: ObservabilityConfig,
    ) -> Result<Self, AtcConfigError> {
        if gossip.entrypoints.is_empty() {
            return Err(AtcConfigError::NoEntrypoints);
        }
        if tvu.num_sockets == 0 {
            return Err(AtcConfigError::ZeroTvuSockets);
        }
        if tvu.shred_ram_bytes < MIN_SHRED_RAM_BYTES {
            return Err(AtcConfigError::ShredRamTooSmall);
        }
        if !tvu.shred_ram_bytes.is_multiple_of(2) {
            return Err(AtcConfigError::OddShredRamBudget);
        }
        if replay.checkpoint_interval_slots == 0 {
            return Err(AtcConfigError::ZeroCheckpointInterval);
        }
        Ok(Self {
            gossip,
            snapshot,
            tvu,
            replay,
            spool,
            observability,
        })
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
    #[error("required service failed: {0}")]
    RequiredService(#[source] Box<dyn std::error::Error + Send + Sync>),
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

#[cfg(test)]
mod config_tests {
    use super::*;

    fn config(shred_ram_bytes: u64) -> Result<AtcConfig, AtcConfigError> {
        AtcConfig::new(
            GossipConfig::new(
                vec!["127.0.0.1:8001".parse().unwrap()],
                "127.0.0.1:8002".parse().unwrap(),
                Arc::new(Keypair::new()),
                Duration::from_secs(1),
                1,
            ),
            SnapshotConfig::new(
                PathBuf::from("snapshots"),
                PathBuf::from("ledger"),
                Duration::from_secs(1),
                Duration::from_secs(1),
                1,
            ),
            TvuConfig::new(
                IngressConfig::Turbine {
                    port_range: (8000, 9000),
                },
                1,
                None,
                None,
                1,
                shred_ram_bytes,
                1,
                true,
                0,
                Vec::new(),
            ),
            ReplayConfig::new(1, 0, 1),
            SpoolConfig::new(1, 1),
            ObservabilityConfig::new("127.0.0.1:9100".parse().unwrap()),
        )
    }

    #[test]
    fn aggregate_config_rejects_unbounded_undersized_and_odd_shred_budgets() {
        assert!(matches!(config(0), Err(AtcConfigError::ShredRamTooSmall)));
        assert!(matches!(
            config(MIN_SHRED_RAM_BYTES - 1),
            Err(AtcConfigError::ShredRamTooSmall)
        ));
        assert!(config(MIN_SHRED_RAM_BYTES).is_ok());
        assert!(matches!(
            config(MIN_SHRED_RAM_BYTES + 1),
            Err(AtcConfigError::OddShredRamBudget)
        ));
    }

    #[test]
    fn shutdown_token_is_caller_owned_and_shared() {
        let token = ShutdownToken::new();
        let observer = token.clone();
        token.request();
        assert!(observer.is_requested());
    }
}
