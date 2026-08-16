use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_net_utils::PortRange;
use solana_pubkey::Pubkey;

// Experimental F3 hard capacities. These are containment defaults, not host-soak
// accepted tuning; count limits independently bound allocator/tiny-object attacks.
const DEFAULT_SHRED_MEMORY_BYTES: usize = 2 * 1024 * 1024 * 1024;
const DEFAULT_SHRED_MAX_SLOTS: usize = 1024;
const DEFAULT_SHRED_MAX_FEC_SETS: usize = 64 * 1024;
const DEFAULT_SHRED_MAX_SHREDS: usize = 1024 * 1024;
const DEFAULT_SHRED_MAX_CONFLICTS: usize = 1024;
const DEFAULT_REPAIR_CHANNEL_SHREDS: usize = 32 * 1024;

/// Where TVU shreds are sourced from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Ingress {
    /// Validator-style: bind + advertise TVU and receive the cluster's turbine
    /// firehose addressed to us.
    Turbine,
    /// Bind the private loopback `--jito-bind` port a local jito-shredstream-proxy
    /// forwards shreds to, and do NOT advertise TVU. Cuts inbound packet volume
    /// (and the kernel drops / wrong-window discards that scale with it); gossip
    /// stays connected for repair-peer discovery.
    Jito,
}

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
    /// the mmap+delta AccountsStore; presence + non-zero bank_slot triggers
    /// reuse instead of a fresh download.
    #[arg(
        long,
        env = "LEDGER_DIR",
        help_heading = "Snapshot",
        default_value = "~/.blockmachine/ledger",
        value_parser = parse_path,
    )]
    pub ledger_dir: PathBuf,

    /// Ignore any clean reusable store and download a fresh network snapshot.
    #[arg(long, env = "FRESH_SNAPSHOT", help_heading = "Snapshot")]
    pub fresh_snapshot: bool,

    /// Additional snapshot HTTP base URL. Repeatable. Each source must expose
    /// Agave's snapshot aliases and exact archive filenames.
    #[arg(
        long = "snapshot-peer",
        env = "SNAPSHOT_PEERS",
        value_delimiter = ',',
        help_heading = "Snapshot",
        value_parser = parse_snapshot_peer,
    )]
    pub snapshot_peers: Vec<bm_snapshot::SnapshotPeer>,

    /// Qualify only explicitly configured snapshot peers. Gossip remains live
    /// for bootstrap spool, tip tracking, and steady-state repair.
    #[arg(
        long = "snapshot-peer-only",
        env = "SNAPSHOT_PEER_ONLY",
        help_heading = "Snapshot",
        requires = "snapshot_peers"
    )]
    pub snapshot_peer_only: bool,

    /// Maximum time to seek over expanding CRDS and configured snapshot peers.
    #[arg(
        long,
        env = "SNAPSHOT_SEEK_TIMEOUT",
        help_heading = "Snapshot",
        default_value = "1800",
        value_parser = parse_secs,
    )]
    pub snapshot_seek_timeout: Duration,

    /// Per-request connect timeout for snapshot HTTP downloads.
    #[arg(
        long,
        env = "SNAPSHOT_CONNECT_TIMEOUT",
        help_heading = "Snapshot",
        default_value = "10",
        value_parser = parse_secs,
    )]
    pub snapshot_connect_timeout: Duration,

    /// Max time for each snapshot metadata request and redirect chain.
    #[arg(
        long,
        env = "SNAPSHOT_REQUEST_TIMEOUT",
        help_heading = "Snapshot",
        default_value = "8",
        value_parser = parse_secs,
    )]
    pub snapshot_request_timeout: Duration,

    /// Maximum projected time for each full or incremental archive download.
    /// Sources slower than this are never selected and seek expiry does not relax it.
    #[arg(
        long,
        long = "snapshot-max-download-time",
        env = "SNAPSHOT_MAX_DOWNLOAD_TIME",
        help_heading = "Snapshot",
        default_value = "1800",
        value_parser = parse_secs,
    )]
    pub snapshot_max_download_time: Duration,

    // ---- TVU ingest (Phase 3).
    /// Shred ingest source. `turbine` (default) binds + advertises TVU. `jito`
    /// binds the configured `--jito-bind` endpoint and does NOT advertise TVU,
    /// so the cluster never sends us the turbine firehose -- only the proxy's
    /// deduplicated forward arrives. The proxy is normally local, but a remote
    /// source may forward to a source-restricted public bind. Gossip stays
    /// connected for repair-peer discovery + shred_version.
    #[arg(
        long,
        env = "INGRESS",
        help_heading = "TVU",
        value_enum,
        default_value_t = Ingress::Turbine,
    )]
    pub ingress: Ingress,

    /// Address the Jito ShredStream proxy forwards shreds to (only used with
    /// `--ingress jito`). Must match the proxy's `--dest-ip-ports`.
    #[arg(
        long,
        env = "JITO_BIND",
        help_heading = "TVU",
        default_value_t = parse_addr("127.0.0.1:8001").expect("default jito bind must resolve"),
        value_parser = parse_addr,
    )]
    pub jito_bind: SocketAddr,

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

    /// Hard logical byte limit for the RAM-only shred cache, including fixed
    /// recovery and bounded repair-channel reservations. Experimental default 2 GiB.
    #[arg(
        long = "shred-memory-bytes",
        env = "SHRED_MEMORY_BYTES",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_MEMORY_BYTES,
    )]
    pub shred_memory_bytes: usize,

    /// Maximum tracked slots in the RAM-only shred cache (experimental).
    #[arg(
        long = "shred-max-slots",
        env = "SHRED_MAX_SLOTS",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_MAX_SLOTS,
    )]
    pub shred_max_slots: usize,

    /// Maximum active FEC sets retained across all slots (experimental).
    #[arg(
        long = "shred-max-fec-sets",
        env = "SHRED_MAX_FEC_SETS",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_MAX_FEC_SETS,
    )]
    pub shred_max_fec_sets: usize,

    /// Maximum retained data and coding shred records (experimental).
    #[arg(long, env = "SHRED_MAX_SHREDS", help_heading = "TVU", default_value_t = DEFAULT_SHRED_MAX_SHREDS)]
    pub shred_max_shreds: usize,

    /// Maximum retained ambiguous slot tombstones (experimental).
    #[arg(long, env = "SHRED_MAX_CONFLICTS", help_heading = "TVU", default_value_t = DEFAULT_SHRED_MAX_CONFLICTS)]
    pub shred_max_conflicts: usize,

    /// Payload element bound for the repair-to-decode channel. Its conservative
    /// byte envelope is reserved inside `--shred-memory-bytes`.
    #[arg(long, env = "REPAIR_CHANNEL_SHREDS", help_heading = "TVU", default_value_t = DEFAULT_REPAIR_CHANNEL_SHREDS)]
    pub repair_channel_shreds: usize,

    /// Disable best-effort UDP repair (repair is on by default).
    #[arg(
        long = "no-repair",
        action = clap::ArgAction::SetFalse,
        help_heading = "TVU",
    )]
    pub repair: bool,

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

    /// Worker threads for the parallel SVM replay-execution pool (`bmReplayExec`).
    /// 0 = auto (available parallelism minus a small reserve for gossip/ingest).
    /// Each non-conflicting entry group is executed across this pool, then
    /// committed in entry order.
    #[arg(
        long,
        env = "REPLAY_EXEC_THREADS",
        help_heading = "TVU",
        default_value_t = 0
    )]
    pub replay_exec_threads: usize,

    /// Byte budget for the W2 base read cache (agave `ReadOnlyAccountsCache`):
    /// hot base-store accounts are kept deserialized so repeated reads are an
    /// Arc-clone instead of an mmap base read + re-parse. `0` disables it (the
    /// A/B baseline). Default 4 GiB.
    ///
    /// Sizing (S3): at 2 GiB a live soak measured 83.6% hit with ~290k evicts —
    /// under-budget for the working set (and S2 made the parent-value read
    /// `store.get` hit this cache too). Raise via `REPLAY_READ_CACHE_BYTES` on a
    /// larger-RAM host and watch `base_cache_hit / (hit+miss)` and
    /// `base_cache_evicts` — grow the budget until evicts flatten and the hit
    /// rate plateaus (the box's real-RAM headroom over the ~7 GiB live set is the
    /// ceiling; the mmap base is page-cache-backed, not counted here).
    /// A short 32-GiB-host run exercised an 8-GiB override with no observed
    /// memory pressure or evictions, but did not compare it against 4 GiB, so
    /// the portable default remains 4 GiB.
    #[arg(
        long,
        env = "REPLAY_READ_CACHE_BYTES",
        help_heading = "TVU",
        default_value_t = 4 * 1024 * 1024 * 1024
    )]
    pub read_cache_bytes: usize,

    // ---- Spool bootstrap (parallel snapshot+TVU). On the network-fetch path,
    //      TVU spools live turbine into the shred window while the snapshot
    //      downloads. Zero RPC: the leader schedule comes from the manifest's
    //      frozen epoch stakes (captured mid-stream, early in the tar) and the
    //      live tip from the gossip vote-tip proxy.
    /// Slots below the live gossip tip to include in the spool prefilter
    /// window.
    #[arg(long, help_heading = "Spool", default_value = "512")]
    pub leader_window_behind: u64,

    /// Slots above the live gossip tip to include in the spool prefilter
    /// window.
    #[arg(long, help_heading = "Spool", default_value = "512")]
    pub leader_window_ahead: u64,

    // ---- Observability.
    /// TCP bind for the Prometheus `/metrics` pull endpoint. Served by a
    /// blocking std-only HTTP responder (no tokio). Exposes bm's internal
    /// pipeline state only — no external-RPC-derived metrics.
    #[arg(
        long,
        env = "BM_METRICS_BIND",
        help_heading = "Observability",
        default_value_t = parse_addr("0.0.0.0:9100").expect("default metrics bind must resolve"),
    )]
    pub metrics_bind: SocketAddr,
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

pub fn parse_snapshot_peer(s: &str) -> Result<bm_snapshot::SnapshotPeer, String> {
    bm_snapshot::SnapshotPeer::base_url(s).map_err(|error| error.to_string())
}

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn snapshot_peer_uses_singular_repeatable_flag() {
        let command = CliArgs::command();
        let argument = command
            .get_arguments()
            .find(|argument| argument.get_id() == "snapshot_peers")
            .unwrap();

        assert_eq!(argument.get_long(), Some("snapshot-peer"));
    }

    #[test]
    fn snapshot_peer_only_requires_a_configured_peer() {
        use clap::Parser;

        let error = CliArgs::try_parse_from(["bm", "--snapshot-peer-only"])
            .err()
            .unwrap();

        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
    }
}
