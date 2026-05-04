use blockmachine::{
    gossip::GossipTable,
    snapshot::SnapshotManager,
};
use clap::Parser;
use cli::CliArgs;

mod cli {
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use blockmachine::cli::{parse_addr, parse_keypair, parse_path, parse_secs};
    use solana_keypair::Keypair;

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
        /// HTTP range-request connections per peer.
        #[arg(long, env = "SNAPSHOT_CONNECTIONS_PER_PEER", default_value = "16")]
        pub snapshot_connections_per_peer: usize,

        /// Per-request connect timeout for snapshot HTTP downloads.
        #[arg(
            long,
            env = "SNAPSHOT_CONNECT_TIMEOUT",
            default_value = "10",
            value_parser = parse_secs,
        )]
        pub snapshot_connect_timeout: Duration,

        /// Drop peers slower than this KB/s during the download.
        #[arg(long, env = "SNAPSHOT_MIN_PEER_KBPS", default_value = "200")]
        pub snapshot_min_peer_kbps: u64,

        /// Minimum chunk size when splitting the file for range requests.
        #[arg(long, env = "SNAPSHOT_MIN_CHUNK_SIZE", default_value = "4194304")]
        pub snapshot_min_chunk_size: u64,
    }
}

//pub mod geyser;
// pub mod query;
//pub mod replay;
//pub mod state;

// Plain sync entry. The pipeline (gossip, shred ingest, snapshot fetch+load,
// replay) is thread-based — agave's own model. tokio shows up as a scoped
// dependency only: `tokio::sync::broadcast` for the UpdateBus today, the
// snapshot phase below spins up its own runtime for the multi-source HTTP
// download and tears it down before replay starts, and the future grpc/
// subsystem (MS6) will own its own multi-thread runtime inside that module.
fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        snapshot_archives_dir,
        ledger_dir,
        snapshot_connections_per_peer,
        snapshot_connect_timeout,
        snapshot_min_peer_kbps,
        snapshot_min_chunk_size,
    } = CliArgs::parse();

    tracing::info!(?entrypoints, "joining gossip");
    let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    // Snapshot phase. Scoped tokio runtime — the multi-source downloader is
    // async, but main stays sync. Runtime drops at the end of this block so we
    // never carry it into replay.
    let snapshot_id = {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("snapshot-dl")
            .build()?;

        let (slot, hash) = rt.block_on(SnapshotManager::sync(
            &gossip_table,
            &snapshot_archives_dir,
            snapshot_connections_per_peer,
            snapshot_connect_timeout,
            snapshot_min_peer_kbps,
            snapshot_min_chunk_size,
        ))?;

        tracing::info!(slot, %hash, "snapshot ready");
        slot
    };

    // Gossip is no longer needed for snapshot selection. Keeping it alive past
    // this point only matters once shred ingest / turbine joins the pipeline,
    // which lives outside this binary today.
    gossip_table.shutdown();

    // Hand-off point for replay (MS3+). `ledger_dir` is where the unpacked
    // accounts/banks land; `snapshot_id.slot` is the bank we boot from.
    tracing::info!(
        ledger_dir = %ledger_dir.display(),
        snapshot_slot = snapshot_id,
        "snapshot phase complete; replay not yet wired",
    );

    let _ = ledger_dir; // silence unused until replay lands

    Ok(())
}
