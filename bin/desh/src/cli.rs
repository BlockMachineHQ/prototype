use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_net_utils::PortRange;

#[derive(clap::Parser)]
#[command(version, about, long_about = None)]
pub struct CliArgs {
    /// Gossip entrypoints (host:port). Defaults to mainnet-beta.
    #[arg(
        long,
        env = "GOSSIP_ENTRYPOINT",
        value_delimiter = ',',
        value_parser = parse_addr,
        default_values_t = [
            parse_addr("entrypoint.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
            parse_addr("entrypoint2.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
            parse_addr("entrypoint3.mainnet-beta.solana.com:8001").expect("default entrypoint must resolve"),
        ],
    )]
    pub entrypoints: Vec<SocketAddr>,

    /// Local UDP port to bind for gossip (0 = OS-assigned). IPv4 wildcard
    /// matches `bin/snap`'s default — mainnet entrypoints are v4-only and
    /// macOS won't route v4 traffic over a v6 wildcard socket.
    #[arg(
        long,
        env = "GOSSIP_HOST",
        default_value_t = parse_addr("0.0.0.0:0").expect("default gossip host must resolve"),
    )]
    pub gossip_host: SocketAddr,

    /// Identity keypair (path to a Solana keypair JSON file). Used for
    /// signing CRDS messages we emit; shred sigverify checks shreds against
    /// the leader's identity, not this one.
    #[arg(
        long,
        env = "IDENTITY",
        default_value = "~/.config/solana/id.json",
        value_parser = parse_keypair,
    )]
    pub identity: Arc<Keypair>,

    /// How long to let the CRDS table populate before we proceed.
    #[arg(
        long,
        env = "GOSSIP_PEER_DISCOVERY_TIMEOUT",
        default_value = "360",
        value_parser = parse_secs,
    )]
    pub peer_discovery_timeout: Duration,

    /// Minimum CRDS peer count before we start TVU ingest.
    #[arg(long, env = "GOSSIP_TARGET_PEER_COUNT", default_value = "200")]
    pub peer_discovery_target: usize,

    /// `bin/snap`'s account-fetch TCP server. Source of truth for sysvars +
    /// stake/vote accounts used to build the leader schedule. This binary
    /// fails fast if it can't reach the server or the leader schedule
    /// can't be built — verified shred ingest needs `SlotPubkeys` populated
    /// before sigverify, otherwise every packet is discarded.
    #[arg(
        long,
        env = "SNAPSHOT_SERVER",
        default_value_t = parse_addr("127.0.0.1:9001").expect("default snapshot server must resolve"),
    )]
    pub snapshot_server: SocketAddr,

    /// TVU UDP port range. Mirrors agave's validator port range default.
    /// Multi-bind allocates `tvu_num_sockets` sockets within this range
    /// using SO_REUSEPORT.
    #[arg(
        long,
        env = "TVU_PORT_RANGE",
        default_value = "8000-10000",
        value_parser = parse_port_range,
    )]
    pub tvu_port_range: PortRange,

    /// Number of TVU UDP sockets to bind on the same port. The kernel
    /// fans turbine packets across them via SO_REUSEPORT, one receiver
    /// thread per socket.
    #[arg(long, env = "TVU_NUM_SOCKETS", default_value = "8")]
    pub tvu_num_sockets: usize,

    /// Optional SO_RCVBUF size (bytes) for each TVU socket. Kernel will
    /// clamp to `net.core.rmem_max`. Leave unset to use the system default.
    #[arg(long, env = "TVU_RECV_BUFFER_BYTES")]
    pub tvu_recv_buffer_bytes: Option<usize>,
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
    let lo = lo.parse::<u16>().map_err(|e| format!("low port {lo:?}: {e}"))?;
    let hi = hi.parse::<u16>().map_err(|e| format!("high port {hi:?}: {e}"))?;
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

fn expand_tilde(s: &str) -> std::path::PathBuf {
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return std::path::PathBuf::from(home).join(rest);
        }
    }
    std::path::PathBuf::from(s)
}
