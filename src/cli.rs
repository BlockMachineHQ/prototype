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

    /// Local UDP port to bind for gossip (0 = OS-assigned).
    #[arg(
        long,
        env = "GOSSIP_HOST",
        default_value_t = parse_addr("[::]:0").expect("default ipv6 address must resolve"),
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
