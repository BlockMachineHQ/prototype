//! Pick a peer from gossip CRDS that's advertising the highest-slot full
//! snapshot, then HTTP-download the archive into `archives_dir`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::Path;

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
    pub incremental: Option<(Slot, SnapshotHash)>,
}

impl SnapshotPeer {
    /// Slot of the freshest archive this peer advertises — incremental tip if
    /// it has one, otherwise the full base. Used for ranking peers.
    fn tip_slot(&self) -> Slot {
        self.incremental.map(|(s, _)| s).unwrap_or(self.slot)
    }
}

/// Walk the public peer list, asking each peer for its advertised snapshot
/// hashes; return all peers that advertise a full snapshot, sorted by tip
/// slot (incremental if present) descending so the freshest data wins.
pub fn pick_snapshot_peers(cluster_info: &ClusterInfo) -> Result<Vec<SnapshotPeer>, AnyError> {
    let mut peers: Vec<SnapshotPeer> = cluster_info
        .all_peers()
        .into_iter()
        .filter_map(|(peer, _)| {
            let pubkey = *peer.pubkey();
            let rpc = peer.rpc()?;
            let hashes = cluster_info.get_snapshot_hashes_for_node(&pubkey)?;
            let (slot, hash) = hashes.full;
            // Highest incremental wins — `(Slot, Hash)` sorts by slot first.
            // Same selection agave uses in validator/src/bootstrap.rs:1329.
            let incremental = hashes
                .incremental
                .into_iter()
                .max()
                .map(|(s, h)| (s, SnapshotHash(h)));
            Some(SnapshotPeer {
                pubkey,
                rpc_addr: rpc,
                slot,
                hash: SnapshotHash(hash),
                incremental,
            })
        })
        .collect();

    peers.sort_by(|a, b| b.tip_slot().cmp(&a.tip_slot()).then(b.slot.cmp(&a.slot)));
    Ok(peers)
}

/// Try each candidate peer in order until one serves the snapshot. Returns the
/// peer whose archive landed on disk so callers (e.g. the genesis fetcher) can
/// re-use the same RPC. Mainnet peers regularly drop RPC requests (firewall,
/// cold restart, port closed for non-known IPs), so a single unreachable peer
/// must not abort.
pub fn fetch_full_snapshot(
    peers: Vec<SnapshotPeer>,
    archives_dir: &Path,
) -> Result<SnapshotPeer, AnyError> {
    if peers.is_empty() {
        return Err("no snapshot peers to try".into());
    }
    std::fs::create_dir_all(archives_dir)?;

    let total = peers.len();
    let mut last_err: Option<String> = None;
    for (idx, peer) in peers.into_iter().enumerate() {
        tracing::info!(
            peer = %peer.pubkey,
            rpc = %peer.rpc_addr,
            slot = peer.slot,
            hash = %peer.hash.0,
            attempt = idx + 1,
            of = total,
            "downloading full snapshot",
        );

        match download_snapshot_archive(
            &peer.rpc_addr,
            archives_dir,
            archives_dir,
            (peer.slot, peer.hash),
            SnapshotArchiveKind::Full,
            KEEP_FULL,
            KEEP_INCREMENTAL,
            true,
            &mut None,
        ) {
            Ok(()) => return Ok(peer),
            Err(e) => {
                tracing::warn!(
                    peer = %peer.pubkey,
                    rpc = %peer.rpc_addr,
                    error = %e,
                    "snapshot peer failed, trying next",
                );
                last_err = Some(e.to_string());
            }
        }
    }

    Err(format!(
        "snapshot download failed across {} peer(s); last error: {}",
        total,
        last_err.as_deref().unwrap_or("(none)"),
    )
    .into())
}

/// Try to download the incremental snapshot the peer advertises (if any) on
/// top of an already-downloaded full archive. Non-fatal: if the peer doesn't
/// advertise one, or the HTTP fetch fails, the caller can still load from the
/// full alone — bank_forks_utils picks the highest matching pair on disk.
///
/// `peer.slot` is the full snapshot's slot, which is also the incremental's
/// base slot (see SnapshotArchiveKind::Incremental(base_slot)).
pub fn fetch_incremental_snapshot(
    peer: &SnapshotPeer,
    archives_dir: &Path,
) -> Result<bool, AnyError> {
    let Some((incr_slot, incr_hash)) = peer.incremental else {
        return Ok(false);
    };
    std::fs::create_dir_all(archives_dir)?;

    tracing::info!(
        peer = %peer.pubkey,
        rpc = %peer.rpc_addr,
        base_slot = peer.slot,
        slot = incr_slot,
        hash = %incr_hash.0,
        "downloading incremental snapshot",
    );

    match download_snapshot_archive(
        &peer.rpc_addr,
        archives_dir,
        archives_dir,
        (incr_slot, incr_hash),
        SnapshotArchiveKind::Incremental(peer.slot),
        KEEP_FULL,
        KEEP_INCREMENTAL,
        true,
        &mut None,
    ) {
        Ok(()) => Ok(true),
        Err(e) => {
            tracing::warn!(
                peer = %peer.pubkey,
                rpc = %peer.rpc_addr,
                error = %e,
                "incremental download failed; proceeding with full only",
            );
            Ok(false)
        }
    }
}
