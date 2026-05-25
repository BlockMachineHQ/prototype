use bm_gossip::GossipTable;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

// TODO: move this out to config
const DISCOVERY_PARALLELISM: usize = 16;

pub(super) fn run(
    gossip_table: &GossipTable,
    agent: &ureq::Agent,
) -> anyhow::Result<super::SnapshotPair> {
    let candidates: Vec<(Pubkey, SocketAddr)> = gossip_table
        .all_peers()
        .iter()
        .filter_map(|(peer, _)| peer.rpc().map(|addr| (*peer.pubkey(), addr)))
        .collect();
    let total = candidates.len();

    tracing::info!(candidates = total, "probing rpc peers for snapshot");

    // Fixed worker pool over a job queue. Mainnet CRDS yields ~2-3k RPC
    // candidates; spawning one OS thread per candidate (then gating their
    // I/O) reserves several GB of stack VA for threads that spend their
    // entire lives blocked on a permit. The pool size IS the concurrency
    // limit — no semaphore needed.
    let (job_tx, job_rx) = crossbeam_channel::unbounded::<(Pubkey, SocketAddr)>();
    let (res_tx, res_rx) = crossbeam_channel::unbounded::<ProbeResult>();

    let completed = AtomicUsize::new(0);
    let matched = AtomicUsize::new(0);
    let in_flight = AtomicUsize::new(0);

    let results: Vec<ProbeResult> = thread::scope(|s| {
        for i in 0..DISCOVERY_PARALLELISM {
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            let completed = &completed;
            let matched = &matched;
            let in_flight = &in_flight;
            thread::Builder::new()
                .name(format!("bm-snap-probe-{i:02}"))
                .spawn_scoped(s, move || {
                    while let Ok((pubkey, rpc_addr)) = job_rx.recv() {
                        in_flight.fetch_add(1, Ordering::Relaxed);
                        if let Some(pr) = probe_peer(agent, pubkey, rpc_addr) {
                            let _ = res_tx.send(pr);
                            matched.fetch_add(1, Ordering::Relaxed);
                        }
                        in_flight.fetch_sub(1, Ordering::Relaxed);
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                })
                .expect("spawn snap discover probe");
        }
        drop(res_tx);

        for cand in candidates {
            let _ = job_tx.send(cand);
        }
        drop(job_tx);

        // Heartbeat. Per-probe HEAD timeout is up to probe_timeout (~8s) and
        // there are thousands of candidates against 16 workers, so the phase
        // is otherwise silent for minutes — only successful probes log.
        // in_flight surfaces stuck-worker situations (e.g. all but one done,
        // one straggler running out the deadline).
        thread::Builder::new()
            .name("bm-snap-probe-tick".into())
            .spawn_scoped(s, || {
                loop {
                    thread::sleep(Duration::from_secs(3));
                    let done = completed.load(Ordering::Relaxed);
                    if done >= total {
                        break;
                    }
                    tracing::info!(
                        probed = done,
                        of = total,
                        in_flight = in_flight.load(Ordering::Relaxed),
                        matches = matched.load(Ordering::Relaxed),
                        "snapshot discovery progress",
                    );
                }
            })
            .expect("spawn snap discover heartbeat");

        res_rx.iter().collect()
    });

    select_pair(results)
}

fn select_pair(results: Vec<ProbeResult>) -> anyhow::Result<super::SnapshotPair> {
    let mut buckets: HashMap<PairKey, Vec<(Pubkey, SocketAddr)>> = HashMap::new();
    for pr in results {
        if pr.incremental.base_slot != pr.full.slot {
            continue;
        }

        tracing::info!(
            peer = %pr.pubkey,
            addr = %pr.rpc_addr,
            full_name = %pr.full_name,
            incremental_name = %pr.incremental_name,
            full_slot = pr.full.slot,
            incremental_slot = pr.incremental.slot,
            "snapshot probe ok",
        );
        buckets
            .entry(PairKey {
                full_slot: pr.full.slot,
                full_hash: pr.full.hash,
                incremental_slot: pr.incremental.slot,
                incremental_hash: pr.incremental.hash,
            })
            .or_default()
            .push((pr.pubkey, pr.rpc_addr));
    }

    if buckets.is_empty() {
        anyhow::bail!(
            "no reachable peers found with a compatible full + incremental snapshot pair"
        );
    }

    let (pair, peers) = buckets
        .into_iter()
        .max_by(|(pair_a, peers_a), (pair_b, peers_b)| {
            pair_a
                .incremental_slot
                .cmp(&pair_b.incremental_slot)
                .then_with(|| peers_a.len().cmp(&peers_b.len()))
                .then_with(|| pair_a.full_slot.cmp(&pair_b.full_slot))
        })
        .expect("non-empty by check above");

    Ok(super::SnapshotPair {
        full_slot: pair.full_slot,
        full_hash: pair.full_hash,
        incremental_slot: pair.incremental_slot,
        incremental_hash: pair.incremental_hash,
        peers,
    })
}

struct ProbeResult {
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
    full_name: String,
    incremental_name: String,
    full: FullSnapshotName,
    incremental: IncrementalSnapshotName,
}

fn probe_peer(agent: &ureq::Agent, pubkey: Pubkey, rpc_addr: SocketAddr) -> Option<ProbeResult> {
    let full_name = resolve_snapshot_name(agent, rpc_addr, "snapshot.tar.bz2")?;
    let incremental_name = resolve_snapshot_name(agent, rpc_addr, "incremental-snapshot.tar.bz2")?;
    let full = parse_full_snapshot_name(&full_name)?;
    let incremental = parse_incremental_snapshot_name(&incremental_name)?;

    if incremental.base_slot != full.slot {
        return None;
    }

    Some(ProbeResult {
        pubkey,
        rpc_addr,
        full_name,
        incremental_name,
        full,
        incremental,
    })
}

fn resolve_snapshot_name(
    agent: &ureq::Agent,
    rpc_addr: SocketAddr,
    endpoint: &str,
) -> Option<String> {
    let probe_url = format!("http://{}/{}", rpc_addr, endpoint);
    let resp = agent.head(&probe_url).call().ok()?;
    if resp.status() != 200 {
        return None;
    }
    let final_url = resp.get_url();
    final_url.rsplit('/').next().map(str::to_string)
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PairKey {
    full_slot: Slot,
    full_hash: Hash,
    incremental_slot: Slot,
    incremental_hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FullSnapshotName {
    pub slot: Slot,
    pub hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct IncrementalSnapshotName {
    pub base_slot: Slot,
    pub slot: Slot,
    pub hash: Hash,
}

pub(super) fn parse_full_snapshot_name(name: &str) -> Option<FullSnapshotName> {
    let name = name.strip_suffix(".tar.zst")?;
    let name = name.strip_prefix("snapshot-")?;
    let (slot_str, hash_str) = name.split_once('-')?;
    let slot: Slot = slot_str.parse().ok()?;
    let hash = parse_hash(hash_str)?;
    Some(FullSnapshotName { slot, hash })
}

pub(super) fn parse_incremental_snapshot_name(name: &str) -> Option<IncrementalSnapshotName> {
    let name = name.strip_suffix(".tar.zst")?;
    let name = name.strip_prefix("incremental-snapshot-")?;
    let (base_slot_str, rest) = name.split_once('-')?;
    let (slot_str, hash_str) = rest.split_once('-')?;
    let base_slot: Slot = base_slot_str.parse().ok()?;
    let slot: Slot = slot_str.parse().ok()?;
    let hash = parse_hash(hash_str)?;
    Some(IncrementalSnapshotName {
        base_slot,
        slot,
        hash,
    })
}

fn parse_hash(hash_str: &str) -> Option<Hash> {
    let hash_bytes = bs58::decode(hash_str).into_vec().ok()?;
    let bytes: [u8; 32] = hash_bytes.try_into().ok()?;
    Some(Hash::from(bytes))
}
