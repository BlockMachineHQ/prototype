use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use solana_keypair::Keypair;
use solana_net_utils::PortRange;
use solana_pubkey::Pubkey;

use crate::MIN_SHRED_RAM_BYTES;

pub struct GossipConfig {
    pub entrypoints: Vec<SocketAddr>,
    pub host: SocketAddr,
    pub identity: Arc<Keypair>,
    pub peer_discovery_timeout: Duration,
    pub peer_discovery_target: usize,
}

pub struct SnapshotConfig {
    pub archives_dir: PathBuf,
    pub ledger_dir: PathBuf,
    pub connect_timeout: Duration,
    pub probe_timeout: Duration,
    pub min_peer_kbps: u64,
}

pub enum IngressConfig {
    Turbine { port_range: PortRange },
    Jito { bind_addr: SocketAddr },
}

pub struct TvuConfig {
    pub ingress: IngressConfig,
    pub num_sockets: usize,
    pub recv_buffer_bytes: Option<usize>,
    pub shreds_dir: Option<PathBuf>,
    pub shred_ram_slots: u64,
    pub shred_ram_bytes: u64,
    pub identity_spill_bytes: u64,
    pub repair: bool,
    pub repair_port: u16,
    pub repair_validators: Vec<Pubkey>,
}

pub struct ReplayConfig {
    pub execution_threads: usize,
    pub read_cache_bytes: usize,
    pub checkpoint_interval_slots: u64,
}

pub struct SpoolConfig {
    pub leader_window_behind: u64,
    pub leader_window_ahead: u64,
}

pub struct ObservabilityConfig {
    pub metrics_bind: SocketAddr,
}

pub struct AtcConfig {
    pub gossip: GossipConfig,
    pub snapshot: SnapshotConfig,
    pub tvu: TvuConfig,
    pub replay: ReplayConfig,
    pub spool: SpoolConfig,
    pub observability: ObservabilityConfig,
}

#[derive(Debug, thiserror::Error)]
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

#[cfg(test)]
mod config_tests {
    use super::*;
    use crate::ShutdownToken;

    fn config(shred_ram_bytes: u64) -> Result<AtcConfig, AtcConfigError> {
        AtcConfig::new(
            GossipConfig {
                entrypoints: vec!["127.0.0.1:8001".parse().unwrap()],
                host: "127.0.0.1:8002".parse().unwrap(),
                identity: Arc::new(Keypair::new()),
                peer_discovery_timeout: Duration::from_secs(1),
                peer_discovery_target: 1,
            },
            SnapshotConfig {
                archives_dir: PathBuf::from("snapshots"),
                ledger_dir: PathBuf::from("ledger"),
                connect_timeout: Duration::from_secs(1),
                probe_timeout: Duration::from_secs(1),
                min_peer_kbps: 1,
            },
            TvuConfig {
                ingress: IngressConfig::Turbine {
                    port_range: (8000, 9000),
                },
                num_sockets: 1,
                recv_buffer_bytes: None,
                shreds_dir: None,
                shred_ram_slots: 1,
                shred_ram_bytes,
                identity_spill_bytes: 1,
                repair: true,
                repair_port: 0,
                repair_validators: Vec::new(),
            },
            ReplayConfig {
                execution_threads: 1,
                read_cache_bytes: 0,
                checkpoint_interval_slots: 1,
            },
            SpoolConfig {
                leader_window_behind: 1,
                leader_window_ahead: 1,
            },
            ObservabilityConfig {
                metrics_bind: "127.0.0.1:9100".parse().unwrap(),
            },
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
