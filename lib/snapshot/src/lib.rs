pub mod fetch;
// pub mod loader;

use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::error::Error;
use std::net::SocketAddr;
use std::path::Path;
use std::thread;
use std::time::Duration;

const DISCOVERY_PARALLELISM: usize = 16;

pub struct SnapshotManager;

/// Output of `discover`. Holds enough state for `fetch` to run after gossip
/// has been shut down — peer set is captured by value.
pub struct Discovered {
    pub slot: Slot,
    pub hash: Hash,
    pub peers: Vec<(Pubkey, SocketAddr)>,
}

impl SnapshotManager {
    /// Probe gossip-discovered RPC peers for the consensus snapshot. Holds
    /// only `&GossipTable`; once this returns, the caller is free to
    /// `gossip_table.shutdown()` while the download proceeds. CRDS keeps
    /// growing as long as gossip is alive (~140 MB/min on mainnet), so
    /// shutting it down before the long download phase is the right move
    /// for binaries that don't need shred ingest.
    pub fn discover(
        gossip_table: &GossipTable,
        probe_timeout: Duration,
    ) -> Result<Discovered, Box<dyn Error + Send + Sync>> {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(3))
            .timeout_read(probe_timeout)
            .build();
        let (slot, hash, peers) = discover_snapshot(gossip_table, &agent)?;
        tracing::info!(slot, %hash, peers = peers.len(), "consensus snapshot");
        Ok(Discovered { slot, hash, peers })
    }

    /// Throughput-probe + single-source download of the snapshot identified
    /// by `discovered`. No gossip dependency — safe to call after shutdown.
    pub fn fetch(
        discovered: &Discovered,
        archives_dir: &Path,
        connect_timeout: Duration,
        min_kbps: u64,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        std::fs::create_dir_all(archives_dir)?;

        let filename = format!("snapshot-{}-{}.tar.zst", discovered.slot, discovered.hash);
        let dest = archives_dir.join(&filename);

        let agent = ureq::AgentBuilder::new()
            .timeout_connect(connect_timeout)
            .build();

        fetch::run(&agent, &discovered.peers, &filename, &dest, min_kbps)
    }
}

struct ProbeResult {
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
    resolved_name: String,
    slot: Slot,
    hash: Hash,
}

fn discover_snapshot(
    gossip_table: &GossipTable,
    agent: &ureq::Agent,
) -> Result<(Slot, Hash, Vec<(Pubkey, SocketAddr)>), Box<dyn Error + Send + Sync>> {
    let candidates: Vec<(Pubkey, SocketAddr)> = gossip_table
        .all_peers()
        .iter()
        .filter_map(|(peer, _)| peer.rpc().map(|addr| (*peer.pubkey(), addr)))
        .collect();

    // Fixed worker pool over a job queue. Mainnet CRDS yields ~2-3k RPC
    // candidates; spawning one OS thread per candidate (then gating their
    // I/O) reserves several GB of stack VA for threads that spend their
    // entire lives blocked on a permit. The pool size IS the concurrency
    // limit — no semaphore needed.
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<ProbeResult>();

    let results: Vec<ProbeResult> = thread::scope(|s| {
        for _ in 0..DISCOVERY_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            s.spawn(move || {
                while let Ok((pubkey, rpc_addr)) = job_rx.recv() {
                    if let Some(pr) = probe_peer(agent, pubkey, rpc_addr) {
                        let _ = res_tx.send(pr);
                    }
                }
            });
        }
        drop(res_tx);

        for cand in candidates {
            let _ = job_tx.send(cand);
        }
        drop(job_tx);

        res_rx.iter().collect()
    });

    let mut buckets: HashMap<(Slot, Hash), Vec<(Pubkey, SocketAddr)>> = HashMap::new();
    for pr in results {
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

fn probe_peer(
    agent: &ureq::Agent,
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
) -> Option<ProbeResult> {
    let probe_url = format!("http://{}/snapshot.tar.bz2", rpc_addr);
    let resp = agent.head(&probe_url).call().ok()?;

    if resp.status() != 200 {
        return None;
    }

    let final_url = resp.get_url();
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

