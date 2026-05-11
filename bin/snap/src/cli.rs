use std::net::{SocketAddr, ToSocketAddrs};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_pubkey::Pubkey;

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

    /// Local UDP port to bind for gossip (0 = OS-assigned). Defaults to the
    /// IPv4 wildcard because mainnet entrypoints are v4-only and macOS won't
    /// route v4 traffic over a v6 wildcard socket (Linux's dual-stack default
    /// hides this; on darwin it surfaces as EAFNOSUPPORT during ip-echo).
    #[arg(
            long,
            env = "GOSSIP_HOST",
            default_value_t = parse_addr("0.0.0.0:0").expect("default ipv4 address must resolve"),
        )]
    pub gossip_host: SocketAddr,

    /// Identity of the gossip host (path to a Solana keypair JSON file).
    #[arg(
            long,
            env = "IDENTITY",
            default_value = "~/.config/solana/id.json",
            value_parser = parse_keypair,
        )]
    pub identity: Arc<Keypair>, // Note: Keypair clone is restricted intentionally to prevent leaks

    /// How long to let the CRDS table populate before printing peers.
    #[arg(
            long,
            env = "GOSSIP_PEER_DISCOVERY_TIMEOUT",
            default_value = "360",
            value_parser = parse_secs,
        )]
    pub peer_discovery_timeout: Duration,

    /// Minimum CRDS peer count before we proceed to snapshot selection.
    #[arg(long, env = "GOSSIP_TARGET_PEER_COUNT", default_value = "200")]
    pub peer_discovery_target: usize,

    /// Directory to download snapshot archives into.
    #[arg(
            long,
            env = "SNAPSHOT_ARCHIVES_DIR",
            default_value = "~/.blockmachine/snapshots",
            value_parser = parse_path,
        )]
    pub snapshot_archives_dir: PathBuf,

    /// Directory for the unpacked ledger: genesis archive, AccountsDb storage,
    /// and bank-snapshot scratch state. Distinct from the archives dir so we
    /// can scrub one without nuking the other.
    #[arg(
            long,
            env = "LEDGER_DIR",
            default_value = "~/.blockmachine/ledger",
            value_parser = parse_path,
        )]
    pub ledger_dir: PathBuf,

    // ---- snapshot tuning ----
    /// Per-request connect timeout for snapshot HTTP downloads.
    #[arg(
            long,
            env = "SNAPSHOT_CONNECT_TIMEOUT",
            default_value = "10",
            value_parser = parse_secs,
        )]
    pub snapshot_connect_timeout: Duration,

    /// Max time to wait for each peer's redirect response during discovery.
    #[arg(
            long,
            env = "SNAPSHOT_PROBE_TIMEOUT",
            default_value = "8",
            value_parser = parse_secs,
        )]
    pub snapshot_probe_timeout: Duration,

    /// Drop peers below this KB/s during throughput probe + watchdog.
    #[arg(long, env = "SNAPSHOT_MIN_PEER_KBPS", default_value = "200")]
    pub snapshot_min_peer_kbps: u64,

    /// TCP bind address for the snapshot account-fetch server. Default is
    /// the IPv4 wildcard on a high port — the server speaks the plain
    /// request/response protocol documented in `bm_snapshot::server`.
    #[arg(
            long,
            env = "SNAPSHOT_SERVER_BIND",
            default_value_t = parse_addr("0.0.0.0:9001").expect("default bind must resolve"),
        )]
    pub server_bind: SocketAddr,

    /// Skip gossip, download, and extraction. Rebuild the SnapshotTable
    /// from `<ledger_dir>/extracted` and start the server. Strict — fails
    /// if that directory isn't a previously extracted snapshot.
    #[arg(long = "re-use", env = "SNAPSHOT_REUSE", default_value_t = false)]
    pub reuse: bool,

    /// Maximum number of simultaneously-open append-vecs in the
    /// SnapshotTable's LRU. Sized below `ulimit -n` with margin for the
    /// server's per-connection TCP fds. Workloads that scan many distinct
    /// owners (heavy `ScanByOwner` traffic) benefit from a larger cap; the
    /// default is conservative for the typical 1024 default ulimit.
    #[arg(
        long,
        env = "MAX_OPEN_APPENDVECS",
        default_value = "512",
    )]
    pub max_open_appendvecs: NonZeroUsize,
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

pub fn parse_port_range(s: &str) -> Result<(u16, u16), String> {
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

pub fn parse_pubkey(s: &str) -> Result<Pubkey, String> {
    Pubkey::from_str(s).map_err(|e| format!("invalid pubkey {s:?}: {e}"))
}

pub fn parse_keypair(s: &str) -> Result<Arc<Keypair>, String> {
    let path = expand_tilde(s);

    solana_keypair::read_keypair_file(&path)
        .map_err(|e| format!("failed to read keypair from {}: {e}", path.display()))
        .map(Arc::new)
}

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(s)
}
