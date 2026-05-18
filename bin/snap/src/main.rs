mod cli;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bm_gossip::GossipTable;
use clap::Parser;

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
        server_bind,
    } = cli::CliArgs::parse();

    let extract_dir = ledger_dir.join("extracted");
    let bank_slot_sidecar = extract_dir.join("bank_slot");

    let reader = if bank_slot_sidecar.exists() {
        tracing::info!(
            dir = %extract_dir.display(),
            "columnar store present; skipping gossip + download + unpack",
        );
        bm_snapshot::SnapshotReader::open(&extract_dir)?
    } else if let Some(archive_path) = bm_snapshot::find_archive(&snapshot_archives_dir) {
        tracing::info!(
            archive = %archive_path.display(),
            "snapshot archive present; skipping gossip + download",
        );
        bm_snapshot::unpack(&archive_path, &extract_dir)?
    } else {
        tracing::info!(?entrypoints, "joining gossip");

        let gossip_table = GossipTable::connect(identity, &entrypoints, gossip_host, None)?;
        gossip_table.wait_for_peers(peer_discovery_target, peer_discovery_timeout);
        gossip_table.print_peers();

        let (slot, hash, peers) = bm_snapshot::discover(&gossip_table, snapshot_probe_timeout)?;

        // Free CRDS memory before the long download — at ~140 MB/min growth on
        // mainnet, gossip dominates RSS over a 30-min snapshot stream.
        gossip_table.shutdown();
        tracing::info!("gossip shut down; CRDS memory will release");

        let archive_path = bm_snapshot::fetch(
            (slot, hash, peers),
            &snapshot_archives_dir,
            snapshot_connect_timeout,
            snapshot_min_peer_kbps,
        )?;

        tracing::info!(slot = slot, hash = %hash, "snapshot ready");

        bm_snapshot::unpack(&archive_path, &extract_dir)?
    };

    tracing::info!(
        bank_slot = reader.bank_slot(),
        accounts = reader.len(),
        "snapshot reader ready",
    );

    let server = bm_snapshot::SnapshotServer::bind(server_bind, Arc::new(reader))?;
    let bound = server.local_addr()?;
    let shutdown = server.shutdown_handle();

    ctrlc::set_handler(move || {
        shutdown.store(true, Ordering::Relaxed);
    })
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        format!("install ctrl-c handler: {e}").into()
    })?;

    tracing::info!(addr = %bound, "snapshot server ready; ctrl-c to stop");
    server.run()?;

    Ok(())
}
