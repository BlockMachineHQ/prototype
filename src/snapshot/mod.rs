pub mod fetch;

use crate::gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::error::Error;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

const PROBE_CONCURRENCY: usize = 16;

pub struct SnapshotManager;

impl SnapshotManager {
    pub async fn sync(
        gossip_table: &GossipTable,
        archives_dir: &Path,
        connect_timeout: Duration,
        probe_timeout: Duration,
        min_kbps: u64,
    ) -> Result<(Slot, Hash), Box<dyn Error + Send + Sync>> {
        std::fs::create_dir_all(archives_dir)?;

        let probe_client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .connect_timeout(Duration::from_secs(3))
            .timeout(probe_timeout)
            .build()?;

        let download_client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .connect_timeout(connect_timeout)
            .build()?;

        let (slot, hash, peers) = discover_snapshot(gossip_table, &probe_client).await?;

        tracing::info!(slot, %hash, peers = peers.len(), "consensus snapshot");

        let filename = format!("snapshot-{}-{}.tar.zst", slot, hash);
        let dest = archives_dir.join(&filename);

        fetch::run(&download_client, &peers, &filename, &dest, min_kbps).await?;

        Ok((slot, hash))
    }
}

struct ProbeResult {
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
    resolved_name: String,
    slot: Slot,
    hash: Hash,
}

async fn discover_snapshot(
    gossip_table: &GossipTable,
    client: &reqwest::Client,
) -> Result<(Slot, Hash, Vec<(Pubkey, SocketAddr)>), Box<dyn Error + Send + Sync>> {
    let sem = Arc::new(Semaphore::new(PROBE_CONCURRENCY));
    let mut tasks = JoinSet::new();

    for (peer, _) in gossip_table.all_peers() {
        let pubkey = *peer.pubkey();
        let Some(rpc_addr) = peer.rpc() else { continue };
        let client = client.clone();
        let permit = sem.clone();
        tasks.spawn(async move {
            let _guard = permit.acquire().await;
            probe_peer(&client, pubkey, rpc_addr).await
        });
    }

    let mut buckets: HashMap<(Slot, Hash), Vec<(Pubkey, SocketAddr)>> = HashMap::new();

    while let Some(res) = tasks.join_next().await {
        if let Ok(Some(pr)) = res {
            tracing::info!(
                peer = %pr.pubkey,
                addr = %pr.rpc_addr,
                name = %pr.resolved_name,
                slot = pr.slot,
                "snapshot probe ok",
            );
            buckets
                .entry((pr.slot, pr.hash))
                .or_default()
                .push((pr.pubkey, pr.rpc_addr));
        }
    }

    if buckets.is_empty() {
        return Err("no reachable snapshot peers found".into());
    }

    let ((slot, hash), peers) = buckets
        .into_iter()
        .max_by(|(key_a, peers_a), (key_b, peers_b)| {
            peers_a
                .len()
                .cmp(&peers_b.len())
                .then_with(|| key_a.0.cmp(&key_b.0))
        })
        .expect("non-empty by check above");

    Ok((slot, hash, peers))
}

async fn probe_peer(
    client: &reqwest::Client,
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
) -> Option<ProbeResult> {
    let probe_url = format!("http://{}/snapshot.tar.bz2", rpc_addr);
    let resp = client.head(&probe_url).send().await.ok()?;

    if resp.status().as_u16() != 200 {
        return None;
    }

    let final_url = resp.url().as_str();
    let fname = final_url.rsplit('/').next()?;
    let (slot, hash) = parse_snapshot_name(fname)?;

    Some(ProbeResult {
        pubkey,
        rpc_addr,
        resolved_name: fname.to_string(),
        slot,
        hash,
    })
}

fn parse_snapshot_name(name: &str) -> Option<(Slot, Hash)> {
    let name = name.strip_suffix(".tar.zst")?;
    let name = name.strip_prefix("snapshot-")?;
    let (slot_str, hash_str) = name.split_once('-')?;
    let slot: Slot = slot_str.parse().ok()?;
    let hash_bytes = bs58::decode(hash_str).into_vec().ok()?;
    let bytes: [u8; 32] = hash_bytes.try_into().ok()?;
    Some((slot, Hash::from(bytes)))
}
