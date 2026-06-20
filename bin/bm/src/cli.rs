use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_net_utils::PortRange;
use solana_pubkey::Pubkey;

const DEFAULT_SHRED_DISK_CAP_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[derive(clap::Parser)]
#[command(version, about, long_about = None)]
pub struct CliArgs {
    // ---- Gossip / identity (both snap-phase discovery and TVU-phase
    //      ingest bind a GossipTable; identity + entrypoints are shared).
    /// Gossip entrypoints (host:port). Defaults to mainnet-beta.
    #[arg(
        long,
        env = "GOSSIP_ENTRYPOINT",
        value_delimiter = ',',
        value_parser = parse_addr,
        help_heading = "Gossip",
        default_values_t = [
            parse_addr("entrypoint.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
            parse_addr("entrypoint2.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
            parse_addr("entrypoint3.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
        ],
    )]
    pub entrypoints: Vec<SocketAddr>,

    /// Local UDP port to bind for gossip (0 = OS-assigned). IPv4 wildcard
    /// because mainnet entrypoints are v4-only and macOS won't route v4
    /// traffic over a v6 wildcard socket (Linux's dual-stack default hides
    /// this; on darwin it surfaces as EAFNOSUPPORT during ip-echo).
    #[arg(
        long,
        env = "GOSSIP_HOST",
        help_heading = "Gossip",
        default_value_t = parse_addr("0.0.0.0:0").expect("default gossip host must resolve"),
    )]
    pub gossip_host: SocketAddr,

    /// Identity keypair (path to a Solana keypair JSON file).
    #[arg(
        long,
        env = "IDENTITY",
        help_heading = "Gossip",
        default_value = "~/.config/solana/id.json",
        value_parser = parse_keypair,
    )]
    pub identity: Arc<Keypair>,

    /// How long to let the CRDS table populate before each phase proceeds.
    #[arg(
        long,
        env = "GOSSIP_PEER_DISCOVERY_TIMEOUT",
        help_heading = "Gossip",
        default_value = "480",
        value_parser = parse_secs,
    )]
    pub peer_discovery_timeout: Duration,

    /// Minimum CRDS peer count before each phase proceeds.
    #[arg(
        long,
        env = "GOSSIP_TARGET_PEER_COUNT",
        help_heading = "Gossip",
        default_value = "1000"
    )]
    pub peer_discovery_target: usize,

    // ---- Snapshot acquisition (Phase 1).
    /// Directory to download snapshot archives into.
    #[arg(
        long,
        env = "SNAPSHOT_ARCHIVES_DIR",
        help_heading = "Snapshot",
        default_value = "~/.blockmachine/snapshots",
        value_parser = parse_path,
    )]
    pub snapshot_archives_dir: PathBuf,

    /// Directory for the unpacked ledger. `<ledger_dir>/extracted/db/` holds
    /// the rocksdb AccountsStore; presence + non-zero bank_slot triggers
    /// reuse instead of a fresh download.
    #[arg(
        long,
        env = "LEDGER_DIR",
        help_heading = "Snapshot",
        default_value = "~/.blockmachine/ledger",
        value_parser = parse_path,
    )]
    pub ledger_dir: PathBuf,

    /// Per-request connect timeout for snapshot HTTP downloads.
    #[arg(
        long,
        env = "SNAPSHOT_CONNECT_TIMEOUT",
        help_heading = "Snapshot",
        default_value = "10",
        value_parser = parse_secs,
    )]
    pub snapshot_connect_timeout: Duration,

    /// Max time to wait for each peer's redirect response during discovery.
    #[arg(
        long,
        env = "SNAPSHOT_PROBE_TIMEOUT",
        help_heading = "Snapshot",
        default_value = "8",
        value_parser = parse_secs,
    )]
    pub snapshot_probe_timeout: Duration,

    /// Drop peers below this KB/s during throughput probe + watchdog.
    #[arg(
        long,
        env = "SNAPSHOT_MIN_PEER_KBPS",
        help_heading = "Snapshot",
        default_value = "200"
    )]
    pub snapshot_min_peer_kbps: u64,

    // ---- TVU ingest (Phase 3).
    /// TVU UDP port range. Mirrors agave's validator port range default.
    /// Multi-bind allocates `tvu_num_sockets` sockets within this range
    /// using SO_REUSEPORT.
    #[arg(
        long,
        env = "TVU_PORT_RANGE",
        help_heading = "TVU",
        default_value = "8000-10000",
        value_parser = parse_port_range,
    )]
    pub tvu_port_range: PortRange,

    /// Number of TVU UDP sockets to bind on the same port. The kernel
    /// fans turbine packets across them via SO_REUSEPORT, one receiver
    /// thread per socket.
    #[arg(
        long,
        env = "TVU_NUM_SOCKETS",
        help_heading = "TVU",
        default_value = "8"
    )]
    pub tvu_num_sockets: usize,

    /// Optional SO_RCVBUF size (bytes) for each TVU socket. Kernel will
    /// clamp to `net.core.rmem_max`. Leave unset to use the system default.
    #[arg(long, env = "TVU_RECV_BUFFER_BYTES", help_heading = "TVU")]
    pub tvu_recv_buffer_bytes: Option<usize>,

    /// Directory for transient disk-backed shreds. Defaults to
    /// `<ledger_dir>/shreds` when unset.
    #[arg(
        long,
        env = "SHREDS_DIR",
        help_heading = "TVU",
        value_parser = parse_path,
    )]
    pub shreds_dir: Option<PathBuf>,

    /// Disk cap in bytes for transient shred segments (0 = unlimited).
    #[arg(
        long = "shred-disk-cap",
        env = "SHRED_DISK_CAP",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_DISK_CAP_BYTES,
    )]
    pub shred_disk_cap_bytes: u64,

    /// Enable best-effort UDP repair.
    #[arg(long, help_heading = "TVU", default_value_t = true)]
    pub repair: bool,

    /// Disable best-effort UDP repair.
    #[arg(long, help_heading = "TVU", default_value_t = false)]
    pub no_repair: bool,

    /// Local UDP port for repair requests/responses (0 = OS-assigned).
    #[arg(long, env = "REPAIR_PORT", help_heading = "TVU", default_value_t = 0)]
    pub repair_port: u16,

    /// Preferred repair validator identity pubkeys. Repeatable.
    #[arg(
        long,
        env = "REPAIR_VALIDATORS",
        help_heading = "TVU",
        value_delimiter = ',',
        value_parser = parse_pubkey,
    )]
    pub repair_validators: Vec<Pubkey>,
}

pub fn parse_path(s: &str) -> Result<PathBuf, std::convert::Infallible> {
    Ok(expand_tilde(s))
}

pub fn parse_addr(s: &str) -> Result<SocketAddr, std::io::Error> {
    s.to_socket_addrs()?.next().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("no address resolved for {s}"),
        )
    })
}

pub fn parse_secs(s: &str) -> Result<Duration, std::num::ParseIntError> {
    s.parse::<u64>().map(Duration::from_secs)
}

pub fn parse_port_range(s: &str) -> Result<PortRange, String> {
    let (lo, hi) = s
        .split_once('-')
        .ok_or_else(|| format!("expected LO-HI, got {s:?}"))?;
    let lo = lo
        .parse::<u16>()
        .map_err(|e| format!("low port {lo:?}: {e}"))?;
    let hi = hi
        .parse::<u16>()
        .map_err(|e| format!("high port {hi:?}: {e}"))?;
    if lo >= hi {
        return Err(format!("port range must have lo < hi, got {lo}-{hi}"));
    }
    Ok((lo, hi))
}

pub fn parse_keypair(s: &str) -> Result<Arc<Keypair>, String> {
    let path = expand_tilde(s);
    solana_keypair::read_keypair_file(&path)
        .map_err(|e| format!("failed to read keypair from {}: {e}", path.display()))
        .map(Arc::new)
}

pub fn parse_pubkey(s: &str) -> Result<Pubkey, String> {
    s.parse::<Pubkey>()
        .map_err(|e| format!("invalid pubkey {s:?}: {e}"))
}

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(s)
}
