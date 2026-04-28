use std::net::{SocketAddr, ToSocketAddrs};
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
    pub identity: Arc<Keypair>, // Note: Keypair clone is restricted intentially to prevent leaks

    /// How long to let the CRDS table populate before printing peers.
    #[arg(
        long,
        env = "GOSSIP_WAIT_SECS",
        default_value = "30",
        value_parser = parse_secs,
    )]
    pub wait: Duration,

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

    /// Skip the snapshot download. Useful while iterating on gossip-only flows.
    #[arg(long, env = "SKIP_SNAPSHOT", default_value_t = false)]
    pub skip_snapshot: bool,

    /// Re-fetch the full snapshot even if a recent archive is already in
    /// `--snapshot-archives-dir`. Default: reuse whatever's on disk so dev
    /// loops don't pay the multi-GB download every run. The on-disk archive
    /// can drift behind head — pass this flag (or `rm` the archive) when you
    /// need fresh state, e.g. before a benchmark or correctness check.
    #[arg(long, env = "FORCE_SNAPSHOT_FETCH", default_value_t = false)]
    pub force_snapshot_fetch: bool,

    /// Inclusive-exclusive UDP port range to bind TVU sockets in (host order).
    /// Mirrors agave's `--dynamic-port-range` default. Picked once at startup
    /// and advertised in gossip ContactInfo for the rest of the process.
    #[arg(
        long,
        env = "TVU_PORT_RANGE",
        default_value = "8000-10000",
        value_parser = parse_port_range,
    )]
    pub tvu_port_range: (u16, u16),

    /// Number of UDP sockets to bind for TVU on the chosen port. Validators
    /// run several so the kernel can fan packets across CPUs via SO_REUSEPORT.
    #[arg(long, env = "TVU_SOCKETS", default_value_t = 4)]
    pub tvu_sockets: usize,

    /// SO_RCVBUF size for TVU sockets. Linux doubles whatever we set; default
    /// 32 MiB lands at ~64 MiB receive buffer. Bursty turbine deliveries can
    /// otherwise drop in-kernel before our receiver wakes up.
    #[arg(long, env = "TVU_RECV_BUFFER_BYTES", default_value_t = 32 * 1024 * 1024)]
    pub tvu_recv_buffer_bytes: usize,

    /// Pubkey(s) to look up via `Bank::get_account` after snapshot load. Repeat
    /// the flag or pass a comma-separated list. Sanity check for M2: results
    /// should match `getAccountInfo --commitment finalized` at the snapshot slot.
    #[arg(
        long,
        env = "QUERY_ACCOUNT",
        value_delimiter = ',',
        value_parser = parse_pubkey,
    )]
    pub query_account: Vec<Pubkey>,

    /// Program pubkey(s) to enumerate via the ProgramId secondary index after
    /// snapshot load. Sanity check that `accounts_db_config()` actually built
    /// the index. Result count should match `getProgramAccounts` at the same slot.
    #[arg(
        long,
        env = "QUERY_PROGRAM",
        value_delimiter = ',',
        value_parser = parse_pubkey,
    )]
    pub query_program: Vec<Pubkey>,

    /// Run the MS4 hand-crafted system-transfer demo against an in-memory
    /// store (no snapshot, no gossip). Validates the SVM driver wiring end-
    /// to-end on any machine. Exits after the demo completes.
    #[arg(long, env = "DEMO_TRANSFER", default_value_t = false)]
    pub demo_transfer: bool,

    /// Bind address for the Yellowstone-compatible gRPC server (MS6). v0
    /// serves plaintext h2 only — TLS is a v0.2 concern. Pair with
    /// `--no-grpc` to skip starting the server entirely (e.g. shred-only
    /// smoke tests).
    #[arg(
        long,
        env = "GRPC_BIND",
        default_value = "127.0.0.1:10000",
        value_parser = parse_addr,
    )]
    pub grpc_bind: SocketAddr,

    /// Disable the gRPC server. Useful for shred-only or snapshot-only smoke
    /// tests where the server would just bind a port for nothing.
    #[arg(long, env = "NO_GRPC", default_value_t = false)]
    pub no_grpc: bool,
}

fn parse_path(s: &str) -> Result<PathBuf, std::convert::Infallible> {
    Ok(expand_tilde(s))
}

fn parse_addr(s: &str) -> Result<SocketAddr, std::io::Error> {
    s.to_socket_addrs()?.next().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("no address resolved for {s}"),
        )
    })
}


fn parse_secs(s: &str) -> Result<Duration, std::num::ParseIntError> {
    s.parse::<u64>().map(Duration::from_secs)
}

fn parse_port_range(s: &str) -> Result<(u16, u16), String> {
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

fn parse_pubkey(s: &str) -> Result<Pubkey, String> {
    Pubkey::from_str(s).map_err(|e| format!("invalid pubkey {s:?}: {e}"))
}

fn parse_keypair(s: &str) -> Result<Arc<Keypair>, String> {
    let path = expand_tilde(s);

    solana_keypair::read_keypair_file(&path)
        .map_err(|e| format!("failed to read keypair from {}: {e}", path.display()))
        .map(Arc::new)
}

fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(s)
}
