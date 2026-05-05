mod cli;

use clap::Parser;
use bm_gossip::GossipTable;
use bm_snapshot::SnapshotManager;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt::init();

    let cli::CliArgs {
        entrypoints,
        gossip_host,
        identity,
        peer_discovery_timeout,
        peer_discovery_target,
        snapshot_archives_dir,
        ledger_dir,
        snapshot_connect_timeout,
        snapshot_probe_timeout,
        snapshot_min_peer_kbps,
    } = cli::CliArgs::parse();

    tracing::info!(?entrypoints, "joining gossip");

    let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
    gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
    gossip_table.print_peers();

    let discovered = SnapshotManager::discover(&gossip_table, snapshot_probe_timeout)?;

    // Free CRDS memory before the long download — at ~140 MB/min growth on
    // mainnet, gossip dominates RSS over a 30-min snapshot stream.
    gossip_table.shutdown();
    tracing::info!("gossip shut down; CRDS memory will release");

    SnapshotManager::fetch(
        &discovered,
        &snapshot_archives_dir,
        snapshot_connect_timeout,
        snapshot_min_peer_kbps,
    )?;

    tracing::info!(slot = discovered.slot, hash = %discovered.hash, "snapshot ready");

    tracing::info!(
        ledger_dir = %ledger_dir.display(),
        snapshot_slot = discovered.slot,
        "snapshot phase complete; replay not yet wired",
    );

    Ok(())
}
