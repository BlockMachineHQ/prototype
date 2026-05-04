pub mod fetch;

use crate::gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::error::Error;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, mpsc};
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

    let gate = Arc::new(Gate::new(DISCOVERY_PARALLELISM));
    let (tx, rx) = mpsc::channel::<ProbeResult>();

    thread::scope(|s| {
        for (pubkey, rpc_addr) in candidates {
            let tx = tx.clone();
            let gate = gate.clone();
            s.spawn(move || {
                let _permit = gate.acquire();
                if let Some(pr) = probe_peer(agent, pubkey, rpc_addr) {
                    let _ = tx.send(pr);
                }
            });
        }
        drop(tx);
    });

    let mut buckets: HashMap<(Slot, Hash), Vec<(Pubkey, SocketAddr)>> = HashMap::new();
    for pr in rx.into_iter() {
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

// Counting semaphore over `Mutex<usize>` + `Condvar`. std doesn't ship one
// and a single 30-line impl beats pulling a dep. Used by both this module
// (RPC discovery probes) and `fetch` (throughput probes).
pub(super) struct Gate {
    cap: usize,
    state: Mutex<usize>,
    cv: Condvar,
}

impl Gate {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            cap,
            state: Mutex::new(0),
            cv: Condvar::new(),
        }
    }

    pub(super) fn acquire(self: &Arc<Self>) -> Permit<'_> {
        let mut g = self.state.lock().unwrap();
        while *g >= self.cap {
            g = self.cv.wait(g).unwrap();
        }
        *g += 1;
        Permit { gate: self }
    }
}

pub(super) struct Permit<'a> {
    gate: &'a Gate,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut g = self.gate.state.lock().unwrap();
        *g -= 1;
        self.gate.cv.notify_one();
    }
}
