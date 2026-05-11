mod discover;
mod fetch;
mod server;
mod table;
mod unpack;

pub use server::SnapshotServer;
pub use table::SnapshotTable;

use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Probe gossip-discovered RPC peers for the consensus snapshot. Holds
/// only `&GossipTable`; once this returns, the caller is free to
/// `gossip_table.shutdown()` while the download proceeds. CRDS keeps
/// growing as long as gossip is alive (~140 MB/min on mainnet), so
/// shutting it down before the long download phase is the right move
/// for binaries that don't need shred ingest.
pub fn discover(
    gossip_table: &GossipTable,
    probe_timeout: Duration,
) -> anyhow::Result<(Slot, Hash, Vec<(Pubkey, SocketAddr)>)> {
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(3))
        .timeout_read(probe_timeout)
        .build();

    let (slot, hash, peers) = discover::run(gossip_table, &agent)?;

    tracing::info!(slot, %hash, peers = peers.len(), "consensus snapshot");

    Ok((slot, hash, peers))
}

/// Throughput-probe + single-source download of the snapshot identified
/// by `discovered`. No gossip dependency — safe to call after shutdown.
/// Returns the path of the downloaded archive on disk.
pub fn fetch(
    (slot, hash, peers): (Slot, Hash, Vec<(Pubkey, SocketAddr)>),
    archives_dir: &Path,
    connect_timeout: Duration,
    min_kbps: u64,
) -> anyhow::Result<PathBuf> {
    std::fs::create_dir_all(archives_dir)?;

    let filename = format!("snapshot-{}-{}.tar.zst", slot, hash);
    let dest = archives_dir.join(&filename);

    let agent = ureq::AgentBuilder::new()
        .timeout_connect(connect_timeout)
        .build();

    fetch::run(&agent, &peers, &filename, &dest, min_kbps)?;
    Ok(dest)
}

/// Extract the archive, locate the bank slot, then build a `SnapshotTable`
/// — a bounded-FD `Pubkey → AccountSharedData` lookup over every append-vec
/// in the snapshot. `max_open_appendvecs` bounds the LRU of open AppendVecs
/// at serve time; size it below `ulimit -n` with margin for the server's
/// TCP fds.
pub fn unpack(
    archive_path: &Path,
    extract_dir: &Path,
    max_open_appendvecs: NonZeroUsize,
) -> anyhow::Result<SnapshotTable> {
    tracing::info!(
        archive = %archive_path.display(),
        dest = %extract_dir.display(),
        "extracting snapshot",
    );

    unpack::extract_archive(archive_path, extract_dir)?;

    let bank_slot = unpack::find_bank_slot(extract_dir)?;
    tracing::info!(bank_slot, "snapshot bank slot identified");

    let accounts_dir = extract_dir.join("accounts");
    let table = table::SnapshotTable::build(&accounts_dir, bank_slot, max_open_appendvecs)?;
    tracing::info!(indexed = table.len(), "snapshot table built");

    Ok(table)
}

/// Rebuild a `SnapshotTable` from a previously extracted snapshot directory.
/// Skips download and tar/zstd extraction entirely. Strict — fails if
/// `extract_dir/snapshots/<slot>/` isn't present.
pub fn reload(
    extract_dir: &Path,
    max_open_appendvecs: NonZeroUsize,
) -> anyhow::Result<SnapshotTable> {
    tracing::info!(
        dir = %extract_dir.display(),
        "reloading snapshot from extracted directory",
    );

    let bank_slot = unpack::find_bank_slot(extract_dir)?;
    tracing::info!(bank_slot, "snapshot bank slot identified");

    let accounts_dir = extract_dir.join("accounts");
    let table = table::SnapshotTable::build(&accounts_dir, bank_slot, max_open_appendvecs)?;
    tracing::info!(indexed = table.len(), "snapshot table built");

    Ok(table)
}
