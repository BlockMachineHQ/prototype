use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_net_utils::PortRange;

/// Flags for the snapshot-free shred-reception probe. Gossip + TVU flags
/// mirror `bin/bm/src/cli.rs` (same `GOSSIP_HOST` requirement); the RPC and
/// leader-window groups are specific to bracketing the live tip.
#[derive(clap::Parser)]
#[command(version, about, long_about = None)]
pub struct CliArgs {
    // ---- Gossip / identity.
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

    /// Local UDP host:port to bind + advertise for gossip. MUST be a real
    /// public `ip:port` — the default `0.0.0.0:0` leaves ContactInfo without a
    /// gossip addr and `bind_tvu` then errors (see `socket.rs`). Set env
    /// `GOSSIP_HOST`.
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

    /// How long to let the CRDS table populate before binding TVU.
    #[arg(
        long,
        env = "GOSSIP_PEER_DISCOVERY_TIMEOUT",
        help_heading = "Gossip",
        default_value = "480",
        value_parser = parse_secs,
    )]
    pub peer_discovery_timeout: Duration,

    /// Minimum CRDS peer count before binding TVU.
    #[arg(
        long,
        env = "GOSSIP_TARGET_PEER_COUNT",
        help_heading = "Gossip",
        default_value = "1000"
    )]
    pub peer_discovery_target: usize,

    // ---- TVU sockets.
    /// TVU UDP port range. Multi-bind allocates `tvu_num_sockets` sockets
    /// within this range via SO_REUSEPORT.
    #[arg(
        long,
        env = "TVU_PORT_RANGE",
        help_heading = "TVU",
        default_value = "8000-10000",
        value_parser = parse_port_range,
    )]
    pub tvu_port_range: PortRange,

    /// Number of TVU UDP sockets to bind on the same port (one receiver
    /// thread each, kernel-fanned via SO_REUSEPORT).
    #[arg(
        long,
        env = "TVU_NUM_SOCKETS",
        help_heading = "TVU",
        default_value = "8"
    )]
    pub tvu_num_sockets: usize,

    /// Optional SO_RCVBUF size (bytes) for each TVU socket.
    #[arg(long, env = "TVU_RECV_BUFFER_BYTES", help_heading = "TVU")]
    pub tvu_recv_buffer_bytes: Option<usize>,

    // ---- RPC bootstrap (the heart of H2).
    /// Comma-separated RPC endpoint URLs (e.g. `http://host:8899`) to use for
    /// `getSlot` / `getSlotLeaders` instead of discovering them from gossip.
    #[arg(long, env = "RPC_PEERS", help_heading = "RPC", value_delimiter = ',')]
    pub rpc_peers: Vec<String>,

    /// How many RPC peers to cross-check per leader-schedule fetch. Per slot
    /// the majority leader wins; disagreements are counted + logged.
    #[arg(long, env = "RPC_QUORUM", help_heading = "RPC", default_value = "2")]
    pub rpc_quorum: usize,

    // ---- Leader window (brackets the live tip, unlike bm's snapshot slot).
    /// Slots below the tip to include in the prefilter window + leader map.
    #[arg(long, help_heading = "Leader window", default_value = "512")]
    pub leader_window_behind: u64,

    /// Slots above the tip to include in the prefilter window + leader map.
    #[arg(long, help_heading = "Leader window", default_value = "512")]
    pub leader_window_ahead: u64,

    /// Force a leader-map refresh at least this often (it also refreshes
    /// whenever the sliding window leaves the covered range).
    #[arg(
        long,
        help_heading = "Leader window",
        default_value = "30",
        value_parser = parse_secs,
    )]
    pub leader_refresh_interval: Duration,

    // ---- Optional repair (H5).
    /// Also run UDP repair against a dedicated window to compare pull-based
    /// reception with turbine.
    #[arg(long, help_heading = "Repair", default_value_t = false)]
    pub enable_repair: bool,

    /// Local UDP port for repair requests/responses (0 = OS-assigned).
    #[arg(
        long,
        env = "REPAIR_PORT",
        help_heading = "Repair",
        default_value_t = 0
    )]
    pub repair_port: u16,

    // ---- Runtime.
    /// Run for this many seconds, then exit. Unset = run until ctrl-c.
    #[arg(long, help_heading = "Runtime", value_parser = parse_secs)]
    pub duration: Option<Duration>,

    /// Consolidated metrics report cadence.
    #[arg(
        long,
        help_heading = "Runtime",
        default_value = "5",
        value_parser = parse_secs,
    )]
    pub report_interval: Duration,

    /// How often the tip tracker re-polls `getSlot` and slides the window.
    #[arg(
        long,
        help_heading = "Runtime",
        default_value = "1",
        value_parser = parse_secs,
    )]
    pub tip_poll_interval: Duration,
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

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(s)
}
