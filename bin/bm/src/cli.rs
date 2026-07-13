use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use solana_keypair::Keypair;
use solana_net_utils::PortRange;
use solana_pubkey::Pubkey;

// Frontier-anchored resident shred ring (docs/design/frontier-anchored-shred-ring.md).
// Zone H `(root, root+K]` is held RAM-resident so `take_slot` at the replay
// frontier never faults to disk; K = `--shred-ram-slots`. When resident payloads
// exceed `--shred-ram-bytes`, the farthest-from-frontier lead spills to disk as
// prefetch overflow (Zone C). 8192 slots ≈ 6.5 GB is a deep working set; the RAM
// budget bounds total residency (Zone H + un-spilled headroom) so the window can
// never grow into the page-cache-eviction death-spiral the disk-backed window hit.
const DEFAULT_SHRED_RAM_SLOTS: u64 = 8192;
const DEFAULT_SHRED_RAM_BYTES: u64 = 10 * 1024 * 1024 * 1024;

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
    /// Shred ingest source. `turbine` (default) binds + advertises TVU. `jito`
    /// binds the private `--jito-bind` loopback port a local jito-shredstream-proxy
    /// forwards to and does NOT advertise TVU, so the cluster never sends us the
    /// turbine firehose — only the proxy's deduplicated forward arrives. Gossip
    /// stays connected for repair-peer discovery + shred_version.
    #[arg(
        long,
        env = "INGRESS",
        help_heading = "TVU",
        value_enum,
        default_value_t = Ingress::Turbine,
    )]
    pub ingress: Ingress,

    /// Loopback address the Jito ShredStream proxy forwards shreds to (only used
    /// with `--ingress jito`). Must match the proxy's `--dest-ip-ports`.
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

    /// Directory for transient disk-backed shreds. Defaults to
    /// `<ledger_dir>/shreds` when unset. bm only ever deletes the `window/`
    /// subdirectory it creates (and marks) inside this path — an existing
    /// unmarked non-empty `window/`, a filesystem root, or `$HOME` is refused
    /// at startup.
    #[arg(
        long,
        env = "SHREDS_DIR",
        help_heading = "TVU",
        value_parser = parse_path,
    )]
    pub shreds_dir: Option<PathBuf>,

    /// Zone H width K: slots `(root, root+K]` kept RAM-resident so the replay
    /// frontier's `take_slot` never faults to disk. See
    /// docs/design/frontier-anchored-shred-ring.md.
    #[arg(
        long = "shred-ram-slots",
        env = "SHRED_RAM_SLOTS",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_RAM_SLOTS,
    )]
    pub shred_ram_slots: u64,

    /// Total resident RAM budget in bytes for shred payloads; the far-ahead lead
    /// beyond Zone H spills to disk (prefetch overflow) once exceeded (0 = never
    /// spill / whole window in RAM).
    #[arg(
        long = "shred-ram-bytes",
        env = "SHRED_RAM_BYTES",
        help_heading = "TVU",
        default_value_t = DEFAULT_SHRED_RAM_BYTES,
    )]
    pub shred_ram_bytes: u64,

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
    #[arg(
        long,
        env = "REPLAY_READ_CACHE_BYTES",
        help_heading = "TVU",
        default_value_t = 4 * 1024 * 1024 * 1024
    )]
    pub read_cache_bytes: usize,

    /// Slot-ID distance between durable COW account-store generations. An
    /// unclean restart restores the last generation and replays the later
    /// in-memory/queued suffix; lower values reduce that suffix at the cost of
    /// more frequent msync + state-index serialization. The bounded flush queue
    /// can add up to 64 sealed blocks (and skipped slots widen slot-ID distance).
    #[arg(
        long,
        env = "CHECKPOINT_INTERVAL_SLOTS",
        help_heading = "TVU",
        default_value_t = 512,
        value_parser = clap::value_parser!(u64).range(1..),
    )]
    pub checkpoint_interval_slots: u64,

    // ---- Spool bootstrap (parallel snapshot+TVU). On the network-fetch path,
    //      TVU spools live turbine to disk while the snapshot downloads; the
    //      leader schedule for that phase comes from RPC `getSlotLeaders`
    //      bracketing the live tip (the frozen manifest schedule isn't available
    //      until unpack finishes). Gossip-discovered validator RPCs serve only
    //      the minimal API (no getSlotLeaders → -32601), so a FULL-RPC endpoint
    //      is required here.
    /// Comma-separated full-RPC endpoint URLs (e.g. `https://host`) used for
    /// `getSlot` / `getSlotLeaders` during the spool phase. Defaults to the
    /// public mainnet RPC when unset.
    #[arg(long, env = "RPC_PEERS", help_heading = "Spool", value_delimiter = ',')]
    pub rpc_peers: Vec<String>,

    /// How many RPC peers to cross-check per leader-schedule fetch. Per slot the
    /// majority leader wins; disagreements are counted + logged.
    #[arg(long, env = "RPC_QUORUM", help_heading = "Spool", default_value = "2")]
    pub rpc_quorum: usize,

    /// Slots below the live tip to include in the spool prefilter window +
    /// leader map.
    #[arg(long, help_heading = "Spool", default_value = "512")]
    pub leader_window_behind: u64,

    /// Slots above the live tip to include in the spool prefilter window +
    /// leader map.
    #[arg(long, help_heading = "Spool", default_value = "512")]
    pub leader_window_ahead: u64,

    /// Force a spool leader-map refresh at least this often (it also refreshes
    /// whenever the sliding window leaves the covered range).
    #[arg(
        long,
        help_heading = "Spool",
        default_value = "30",
        value_parser = parse_secs,
    )]
    pub leader_refresh_interval: Duration,

    /// How often the spool tip tracker re-polls `getSlot` and slides the window.
    #[arg(
        long,
        help_heading = "Spool",
        default_value = "1",
        value_parser = parse_secs,
    )]
    pub tip_poll_interval: Duration,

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

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(s)
}
