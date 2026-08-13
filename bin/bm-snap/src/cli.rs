use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::time::Duration;

#[derive(clap::Parser, Debug)]
#[command(version, about = "Long-running Solana snapshot cache")]
pub struct CliArgs {
    /// Persistent identity keypair. A separate identity is generated if absent.
    #[arg(long, env = "BM_SNAP_IDENTITY", default_value = "~/.blockmachine/snap/identity.json", value_parser = parse_path)]
    pub identity: PathBuf,

    /// Gossip entrypoints. Defaults to mainnet-beta.
    #[arg(long, env = "GOSSIP_ENTRYPOINT", value_delimiter = ',', value_parser = parse_addr,
        default_values_t = default_entrypoints())]
    pub entrypoints: Vec<SocketAddr>,

    /// Public gossip bind/advertisement address.
    #[arg(long, env = "GOSSIP_HOST", default_value = "0.0.0.0:0", value_parser = parse_addr)]
    pub gossip_host: SocketAddr,

    /// Generation-A mount directory.
    #[arg(long, env = "BM_SNAP_GENERATION_A", default_value = "~/.blockmachine/snap/a", value_parser = parse_path)]
    pub generation_a: PathBuf,

    /// Generation-B mount directory.
    #[arg(long, env = "BM_SNAP_GENERATION_B", default_value = "~/.blockmachine/snap/b", value_parser = parse_path)]
    pub generation_b: PathBuf,

    /// Small durable publication-state directory.
    #[arg(long, env = "BM_SNAP_STATE_DIR", default_value = "~/.blockmachine/snap/state", value_parser = parse_path)]
    pub state_dir: PathBuf,

    #[arg(long, env = "BM_SNAP_HTTP_BIND", default_value = "0.0.0.0:8080", value_parser = parse_addr)]
    pub http_bind: SocketAddr,

    #[arg(long, env = "BM_SNAP_METRICS_BIND", default_value = "127.0.0.1:9101", value_parser = parse_addr)]
    pub metrics_bind: SocketAddr,

    /// Maximum simultaneous archive HTTP connections.
    #[arg(long, env = "BM_SNAP_HTTP_THREADS", default_value_t = 8)]
    pub http_threads: usize,

    /// Maximum accepted HTTP request-header bytes.
    #[arg(long, env = "BM_SNAP_HTTP_HEADER_BYTES", default_value_t = 8192)]
    pub http_header_bytes: u64,

    /// Seconds before an unleased retired generation can be reused.
    #[arg(long, env = "BM_SNAP_RETIRE_GRACE", default_value = "2700", value_parser = parse_secs)]
    pub retire_grace: Duration,

    /// Main inventory/acquisition polling interval in seconds.
    #[arg(long, env = "BM_SNAP_SCAN_INTERVAL", default_value = "15", value_parser = parse_secs)]
    pub scan_interval: Duration,

    #[arg(long, env = "BM_SNAP_ALIAS_REFRESH", default_value = "60", value_parser = parse_secs)]
    pub alias_refresh: Duration,

    #[arg(long, env = "BM_SNAP_PEER_RETENTION", default_value = "600", value_parser = parse_secs)]
    pub peer_retention: Duration,

    #[arg(long, env = "BM_SNAP_QUALIFICATION_RETRY", default_value = "60", value_parser = parse_secs)]
    pub qualification_retry: Duration,

    /// Maximum projected duration for each archive. Slow peers are never used.
    #[arg(long, env = "BM_SNAP_MAX_DOWNLOAD_TIME", default_value = "1800", value_parser = parse_secs)]
    pub max_download_time: Duration,

    /// Maximum time to find an incremental after the selected full completes.
    #[arg(long, env = "BM_SNAP_INCREMENTAL_SEEK_TIMEOUT", default_value = "1800", value_parser = parse_secs)]
    pub incremental_seek_timeout: Duration,

    /// Disk bytes reserved beyond the selected full archive before acquisition.
    #[arg(long, env = "BM_SNAP_DISK_RESERVE_BYTES", default_value_t = 8 * 1024 * 1024 * 1024u64)]
    pub disk_reserve_bytes: u64,

    #[arg(long, env = "BM_SNAP_CONNECT_TIMEOUT", default_value = "10", value_parser = parse_secs)]
    pub connect_timeout: Duration,

    #[arg(long, env = "BM_SNAP_REQUEST_TIMEOUT", default_value = "8", value_parser = parse_secs)]
    pub request_timeout: Duration,

    /// Optional additional snapshot-cache base URLs.
    #[arg(long, env = "BM_SNAP_PEERS", value_delimiter = ',', value_parser = parse_snapshot_peer)]
    pub snapshot_peers: Vec<bm_snapshot::SnapshotPeer>,
}

impl CliArgs {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.generation_a != self.generation_b,
            "generation A and B directories must differ"
        );
        anyhow::ensure!(
            !self.generation_a.starts_with(&self.generation_b)
                && !self.generation_b.starts_with(&self.generation_a),
            "generation directories must not contain each other"
        );
        for generation in [&self.generation_a, &self.generation_b] {
            anyhow::ensure!(
                !self.state_dir.starts_with(generation) && !self.identity.starts_with(generation),
                "state and identity paths must be outside generation directories"
            );
        }
        anyhow::ensure!(
            self.http_threads > 0,
            "HTTP thread count must be greater than zero"
        );
        anyhow::ensure!(
            self.http_header_bytes >= 256,
            "HTTP header limit is too small"
        );
        anyhow::ensure!(
            !self.scan_interval.is_zero(),
            "scan interval must be greater than zero"
        );
        anyhow::ensure!(
            !self.max_download_time.is_zero(),
            "maximum download time must be greater than zero"
        );
        anyhow::ensure!(
            !self.incremental_seek_timeout.is_zero(),
            "incremental seek timeout must be greater than zero"
        );
        Ok(())
    }
}

fn default_entrypoints() -> Vec<SocketAddr> {
    [
        "entrypoint.mainnet-beta.solana.com:8001",
        "entrypoint2.mainnet-beta.solana.com:8001",
        "entrypoint3.mainnet-beta.solana.com:8001",
    ]
    .into_iter()
    .map(|value| parse_addr(value).expect("default entrypoint resolves"))
    .collect()
}

fn parse_path(value: &str) -> Result<PathBuf, std::convert::Infallible> {
    Ok(
        if let Some(rest) = value.strip_prefix("~/")
            && let Some(home) = std::env::var_os("HOME")
        {
            PathBuf::from(home).join(rest)
        } else {
            PathBuf::from(value)
        },
    )
}

fn parse_addr(value: &str) -> Result<SocketAddr, std::io::Error> {
    value.to_socket_addrs()?.next().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("no address resolved for {value}"),
        )
    })
}

fn parse_secs(value: &str) -> Result<Duration, std::num::ParseIntError> {
    value.parse().map(Duration::from_secs)
}

fn parse_snapshot_peer(value: &str) -> Result<bm_snapshot::SnapshotPeer, String> {
    bm_snapshot::SnapshotPeer::base_url(value).map_err(|error| error.to_string())
}
