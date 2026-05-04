pub mod fetch;

use crate::gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::error::Error;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

pub struct SnapshotManager;

impl SnapshotManager {
    /// End-to-end: gossip → consensus → speed-rank → multi-source download.
    /// Returns the (slot, hash) of the snapshot now sitting on disk.
    pub async fn sync(
        // Synced gossip table
        gossip_table: &GossipTable,
        //
        archives_dir: &Path,
        // Connection cap per peer during the actual download (the `-x` in aria2c).
        connections_per_peer: usize,
        // Per-request connect timeout.
        connect_timeout: Duration,
        // Drop peers slower than this in the ranking phase. 0 disables filtering.
        min_chunk_kbps: u64,
        // Minimum chunk size when splitting the file (the `--min-split-size`).
        min_chunk_size: u64,
    ) -> Result<(Slot, Hash), Box<dyn Error + Send + Sync>> {
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .connect_timeout(connect_timeout)
            .pool_max_idle_per_host(connections_per_peer)
            .build()?;

        std::fs::create_dir_all(archives_dir)?;

        // Get the best peers for concurrent download of the highest slot
        let (slot, hash, peers): (Slot, Hash, Vec<(Pubkey, SocketAddr)>) = {
            // 1. Group peers by (slot, hash) as we read from CRDS. Each bucket is a
            //    set of peers serving byte-identical snapshots — the invariant the
            //    multi-source download relies on.
            let mut buckets: HashMap<(Slot, Hash), Vec<(Pubkey, SocketAddr)>> = HashMap::new();

            for (peer, _) in gossip_table.all_peers() {
                let pubkey = *peer.pubkey();
                let Some(rpc_addr) = peer.rpc() else { continue };
                let Some(hashes) = gossip_table.get_snapshot_hashes_for_node(&pubkey) else {
                    continue;
                };
                let (slot, hash) = hashes.full;

                buckets
                    .entry((slot, hash))
                    .or_default()
                    .push((pubkey, rpc_addr));
            }

            if buckets.is_empty() {
                return Err("no snapshot peers found".into());
            }

            // 2. Pick the largest bucket — the (slot, hash) most of the cluster
            //    agrees on. Tiebreak by higher slot when bucket sizes match, so we
            //    prefer fresher snapshots among equally-popular ones.
            let ((slot, hash), peers) = buckets
                .into_iter()
                .max_by(|(key_a, peers_a), (key_b, peers_b)| {
                    peers_a
                        .len()
                        .cmp(&peers_b.len())
                        .then_with(|| key_a.0.cmp(&key_b.0))
                })
                .expect("non-empty by check above");

            (slot, hash, peers)
        };

        let name = format!("snapshot-{}-{}.tar.zst", slot, hash);

        fetch::run(
            &client,
            &peers,
            &name,
            &archives_dir,
            connections_per_peer,
            min_chunk_size,
            min_chunk_kbps,
        )
        .await?;

        Ok((slot, hash))
    }
}
