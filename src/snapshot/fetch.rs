//! Pick a peer from gossip CRDS that's advertising the highest-slot full
//! snapshot, then HTTP-download the archive into `archives_dir`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use agave_snapshots::SnapshotArchiveKind;
use agave_snapshots::snapshot_hash::SnapshotHash;
use solana_clock::Slot;
use solana_download_utils::download_snapshot_archive;
use solana_gossip::cluster_info::ClusterInfo;
use solana_pubkey::Pubkey;

type AnyError = Box<dyn std::error::Error + Send + Sync>;

const KEEP_FULL: NonZeroUsize = NonZeroUsize::new(1).unwrap();
const KEEP_INCREMENTAL: NonZeroUsize = NonZeroUsize::new(1).unwrap();

#[derive(Debug)]
pub struct SnapshotPeer {
    pub pubkey: Pubkey,
    pub rpc_addr: SocketAddr,
    pub slot: Slot,
    pub hash: SnapshotHash,
}

/// Walk the public peer list, asking each peer for its advertised snapshot
/// hashes; pick the one with the highest full-snapshot slot that also has a
/// reachable RPC address.
pub fn pick_snapshot_peer(cluster_info: &ClusterInfo) -> Result<Option<SnapshotPeer>, AnyError> {
    let mut best: Option<SnapshotPeer> = None;

    for (peer, _last_updated) in cluster_info.all_peers() {
        let pubkey = *peer.pubkey();
        let Some(rpc) = peer.rpc() else { continue };
        let Some(hashes) = cluster_info.get_snapshot_hashes_for_node(&pubkey) else {
            continue;
        };
        let (slot, hash) = hashes.full;

        let better = best.as_ref().map(|b| slot > b.slot).unwrap_or(true);
        if better {
            best = Some(SnapshotPeer {
                pubkey,
                rpc_addr: rpc,
                slot,
                hash: SnapshotHash(hash),
            });
        }
    }

    Ok(best)
}

/// Download the full snapshot advertised by `peer` into `archives_dir`.
/// Returns the path to the downloaded archive.
pub fn fetch_full_snapshot(peer: &SnapshotPeer, archives_dir: &Path) -> Result<PathBuf, AnyError> {
    std::fs::create_dir_all(archives_dir)?;

    tracing::info!(
        peer = %peer.pubkey,
        rpc = %peer.rpc_addr,
        slot = peer.slot,
        hash = %peer.hash.0,
        "downloading full snapshot",
    );

    download_snapshot_archive(
        &peer.rpc_addr,
        archives_dir,
        archives_dir,
        (peer.slot, peer.hash),
        SnapshotArchiveKind::Full,
        KEEP_FULL,
        KEEP_INCREMENTAL,
        true,
        &mut None,
    )
    .map_err(|e| format!("snapshot download failed: {e}"))?;

    discovered_full_archive(archives_dir, peer.slot)
}

fn discovered_full_archive(archives_dir: &Path, slot: Slot) -> Result<PathBuf, AnyError> {
    for entry in std::fs::read_dir(archives_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&format!("snapshot-{slot}-")) {
            return Ok(entry.path());
        }
    }
    Err(format!("downloaded archive for slot {slot} not found in {archives_dir:?}").into())
}
