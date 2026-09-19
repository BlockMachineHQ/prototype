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

/// An operator-pinned snapshot peer: the peer's identity plus the RPC HTTP
/// endpoint that serves snapshot redirects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotPeer {
    pub pubkey: Pubkey,
    pub rpc: SocketAddr,
}

#[derive(clap::Parser, Debug)]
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

    /// Local UDP address to bind for gossip (port 0 = OS-assigned). IPv4
    /// wildcard because mainnet entrypoints are v4-only and macOS won't route
    /// v4 traffic over a v6 wildcard socket (Linux's dual-stack default hides
    /// this; on darwin it surfaces as EAFNOSUPPORT during ip-echo). An
    /// unspecified host binds the wildcard and advertises the public IP
    /// discovered from the entrypoints' ip-echo servers.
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

    /// Genesis cache directory (default: ~/.blockmachine/genesis/<expected hash>).
    #[arg(long, env = "GENESIS_DIR", help_heading = "Snapshot", value_parser = parse_path)]
    pub genesis_dir: Option<PathBuf>,

    /// Network genesis hash; defaults to mainnet-beta, checked before store access.
    // https://docs.anza.xyz/clusters/available#mainnet-beta
    #[arg(
        long,
        env = "EXPECTED_GENESIS_HASH",
        help_heading = "Snapshot",
        default_value = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
    )]
    pub expected_genesis_hash: solana_hash::Hash,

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

    /// Native account/checkpoint directory. Existing output must be a compatible
    /// clean native checkpoint; interrupted and legacy stores are refused.
    #[arg(
        long,
        env = "LEDGER_DIR",
        help_heading = "Snapshot",
        default_value = "~/.blockmachine/ledger",
        value_parser = parse_path,
    )]
    pub ledger_dir: PathBuf,

    /// Download a network snapshot into an unused ledger directory. Existing
    /// stores are refused, never deleted or migrated.
    #[arg(long, env = "FRESH_SNAPSHOT", help_heading = "Snapshot")]
    pub fresh_snapshot: bool,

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

    /// Pin snapshot discovery to one peer (`pubkey@host:port`, where
    /// `host:port` is the peer's RPC HTTP endpoint serving snapshot
    /// redirects). The pinned peer is probed first; if it serves no
    /// compatible full + incremental pair, discovery falls back to the
    /// ordinary gossip sweep.
    #[arg(
        long,
        env = "SNAPSHOT_PEER",
        help_heading = "Snapshot",
        value_parser = parse_snapshot_peer,
    )]
    pub snapshot_peer: Option<SnapshotPeer>,

    /// Fail instead of falling back to gossip discovery when the pinned
    /// --snapshot-peer serves no compatible snapshot pair.
    #[arg(
        long,
        env = "SNAPSHOT_PEER_ONLY",
        requires = "snapshot_peer",
        help_heading = "Snapshot"
    )]
    pub snapshot_peer_only: bool,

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

    /// Native unified-scheduler handlers and verification-pool threads.
    /// 0 = auto (available parallelism minus a small reserve for gossip/ingest).
    #[arg(
        long,
        env = "REPLAY_EXEC_THREADS",
        help_heading = "TVU",
        default_value_t = 0
    )]
    pub replay_exec_threads: usize,

    /// Maximum slots replaying concurrently (admitted in-flight attempts).
    /// 1 keeps the historical fully-serial slot path; values above one
    /// dispatch additional ready slots to bounded replay workers.
    #[arg(
        long,
        env = "REPLAY_PIPELINE",
        help_heading = "TVU",
        default_value_t = 1
    )]
    pub replay_pipeline: usize,

    /// Account-view budget, including retained fork writes and restore
    /// scratch. Must be positive. This is not a whole-process RSS limit.
    #[arg(
        long,
        env = "ACCOUNT_VIEW_BYTES",
        help_heading = "TVU",
        default_value_t = 4 * 1024 * 1024 * 1024,
        value_parser = parse_account_view_bytes
    )]
    pub account_view_bytes: usize,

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

    /// Opt-in TCP bind for the JSON-RPC 2.0 query plugin (commitment-pinned
    /// bank reads on a private plugin thread). Bare `--rpc-bind`
    /// uses the loopback default; omitting the flag leaves the plugin off.
    #[arg(
        long,
        env = "BM_RPC_BIND",
        help_heading = "Observability",
        num_args(0..=1),
        default_missing_value = "127.0.0.1:8100",
        value_parser = parse_addr,
    )]
    pub rpc_bind: Option<SocketAddr>,

    /// Opt-in TCP bind for the Yellowstone-shaped `geyser.Geyser` gRPC
    /// streaming plugin (slot + account subscriptions and unary view queries
    /// on a private plugin thread). Bare `--stream-bind` uses the loopback
    /// default; omitting the flag leaves the plugin off.
    #[arg(
        long,
        env = "BM_STREAM_BIND",
        help_heading = "Observability",
        num_args(0..=1),
        default_missing_value = "127.0.0.1:8101",
        value_parser = parse_addr,
    )]
    pub stream_bind: Option<SocketAddr>,

    #[command(flatten)]
    pub bank_capture: crate::bank_capture::Config,
}

pub fn parse_path(s: &str) -> Result<PathBuf, std::convert::Infallible> {
    Ok(expand_tilde(s))
}

fn parse_account_view_bytes(s: &str) -> Result<usize, std::num::ParseIntError> {
    s.parse::<std::num::NonZeroUsize>().map(|bytes| bytes.get())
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

pub fn parse_snapshot_peer(s: &str) -> Result<SnapshotPeer, String> {
    let (pubkey, rpc) = s
        .rsplit_once('@')
        .ok_or_else(|| format!("expected pubkey@host:port, got {s:?}"))?;
    Ok(SnapshotPeer {
        pubkey: parse_pubkey(pubkey)?,
        rpc: parse_addr(rpc).map_err(|e| e.to_string())?,
    })
}

pub fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(s)
}

impl CliArgs {
    pub fn genesis_directory(&self) -> PathBuf {
        self.genesis_dir.clone().unwrap_or_else(|| {
            expand_tilde("~/.blockmachine/genesis").join(self.expected_genesis_hash.to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use solana_keypair::Keypair;

    /// `CliArgs` defaults resolve DNS (entrypoints) and read the identity file,
    /// so every parse test materializes both explicitly.
    fn parse(extra: &[&str]) -> Result<CliArgs, clap::Error> {
        let dir = tempfile::tempdir().unwrap();
        let identity_file = dir.path().join("id.json");
        solana_keypair::write_keypair_file(&Keypair::new(), &identity_file).unwrap();
        let identity = identity_file.to_str().unwrap();
        let mut args = vec![
            "bm".to_string(),
            "--entrypoints".to_string(),
            "127.0.0.1:8001".to_string(),
            "--identity".to_string(),
            identity.to_string(),
        ];
        args.extend(extra.iter().map(|s| (*s).to_string()));
        CliArgs::try_parse_from(args)
    }

    #[test]
    fn account_view_cli_accepts_positive_bytes_and_rejects_retired_or_invalid_input() {
        assert_eq!(
            parse(&[]).unwrap().account_view_bytes,
            4 * 1024 * 1024 * 1024
        );
        for bytes in ["1", "67108864", &usize::MAX.to_string()] {
            assert_eq!(
                parse(&["--account-view-bytes", bytes])
                    .unwrap()
                    .account_view_bytes,
                bytes.parse::<usize>().unwrap()
            );
        }
        for bytes in ["0", "-1", "4GiB", "18446744073709551616"] {
            assert!(parse(&["--account-view-bytes", bytes]).is_err(), "{bytes}");
        }
        assert!(parse(&["--account-view-bytes"]).is_err());
        assert_eq!(
            parse(&["--native-view-bytes", "67108864"])
                .unwrap_err()
                .kind(),
            clap::error::ErrorKind::UnknownArgument
        );
    }

    #[test]
    fn account_view_environment_contract() {
        // Isolated child processes avoid mutating the multithreaded test runner's
        // environment and exercise Clap's real env parsing and CLI precedence.
        const CASE: &str = "BM_TEST_ACCOUNT_VIEW_CASE";
        if let Ok(case) = std::env::var(CASE) {
            match case.as_str() {
                "current" => assert_eq!(parse(&[]).unwrap().account_view_bytes, 67108864),
                "retired" => assert_eq!(
                    parse(&[]).unwrap().account_view_bytes,
                    4 * 1024 * 1024 * 1024
                ),
                "invalid" => assert!(parse(&[]).is_err()),
                "override" => assert_eq!(
                    parse(&["--account-view-bytes", "1"])
                        .unwrap()
                        .account_view_bytes,
                    1
                ),
                _ => panic!("unexpected case {case}"),
            }
            return;
        }
        for (case, current) in [
            ("current", Some("67108864")),
            ("retired", None),
            ("invalid", Some("0")),
            ("invalid", Some("invalid")),
            ("override", Some("67108864")),
        ] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "cli::tests::account_view_environment_contract",
                    "--nocapture",
                ])
                .env(CASE, case)
                .env_remove("ACCOUNT_VIEW_BYTES")
                .env("NATIVE_VIEW_BYTES", "invalid-retired-input");
            if let Some(value) = current {
                child.env("ACCOUNT_VIEW_BYTES", value);
            }
            let output = child.output().unwrap();
            assert!(
                output.status.success(),
                "{case}: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn genesis_defaults_and_overrides() {
        let args = parse(&[]).unwrap();
        assert_eq!(
            args.expected_genesis_hash.to_string(),
            "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
        );
        assert_eq!(
            args.genesis_directory(),
            expand_tilde("~/.blockmachine/genesis").join(args.expected_genesis_hash.to_string())
        );
        let hash = solana_hash::Hash::new_unique().to_string();
        let args = parse(&["--expected-genesis-hash", &hash]).unwrap();
        assert_eq!(
            args.genesis_directory(),
            expand_tilde("~/.blockmachine/genesis").join(&hash)
        );
        let args = parse(&[
            "--genesis-dir",
            "/tmp/custom-genesis",
            "--expected-genesis-hash",
            &hash,
        ])
        .unwrap();
        assert_eq!(
            args.genesis_directory(),
            PathBuf::from("/tmp/custom-genesis")
        );
    }

    #[test]
    fn snapshot_peer_spec_parses_into_identity_and_rpc_endpoint() {
        let pubkey = Pubkey::new_unique().to_string();
        let spec = format!("{pubkey}@10.0.0.1:8899");
        let peer = parse_snapshot_peer(&spec).unwrap();
        assert_eq!(peer.pubkey.to_string(), pubkey);
        assert_eq!(peer.rpc, "10.0.0.1:8899".parse::<SocketAddr>().unwrap());
    }

    #[test]
    fn snapshot_peer_spec_rejects_malformed_input() {
        assert!(parse_snapshot_peer("10.0.0.1:8899").is_err());
        assert!(parse_snapshot_peer("not-a-pubkey@10.0.0.1:8899").is_err());
        assert!(
            parse_snapshot_peer(&format!(
                "{}@no-such-host.invalid:8899",
                Pubkey::new_unique()
            ))
            .is_err()
        );
    }

    #[test]
    fn snapshot_peer_flag_defaults_to_off() {
        let args = parse(&[]).unwrap();
        assert_eq!(args.snapshot_peer, None);
        assert!(!args.snapshot_peer_only);
    }

    #[test]
    fn snapshot_peer_only_requires_a_pinned_peer() {
        let err = parse(&["--snapshot-peer-only"]).unwrap_err();
        assert!(err.to_string().contains("--snapshot-peer"));
    }

    #[test]
    fn snapshot_peer_and_only_combine() {
        let pubkey = Pubkey::new_unique().to_string();
        let args = parse(&[
            "--snapshot-peer",
            &format!("{pubkey}@10.0.0.1:8899"),
            "--snapshot-peer-only",
        ])
        .unwrap();
        let peer = args.snapshot_peer.expect("pinned");
        assert_eq!(peer.pubkey.to_string(), pubkey);
        assert!(args.snapshot_peer_only);
    }
}
