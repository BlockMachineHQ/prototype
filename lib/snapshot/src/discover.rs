use bm_gossip::{GossipServiceState, GossipTable};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::any::Any;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const DISCOVERY_PARALLELISM: usize = 16;
const CONTROL_POLL_INTERVAL: Duration = Duration::from_millis(50);
const PROGRESS_INTERVAL: Duration = Duration::from_secs(3);

/// A resolved incremental file plus the peers serving that exact `(slot, hash)`.
pub(super) type IncrementalBucket = (IncrementalSnapshotName, Vec<(Pubkey, SocketAddr)>);

#[derive(Debug, thiserror::Error)]
pub enum DiscoverError {
    #[error("failed to spawn snapshot discovery worker {worker}: {source}")]
    WorkerSpawn {
        worker: String,
        #[source]
        source: io::Error,
    },
    #[error("snapshot discovery worker {worker} panicked: {panic}")]
    WorkerPanic { worker: String, panic: String },
    #[error("no reachable peers found with a compatible full + incremental snapshot pair")]
    NoCompatiblePair,
}

enum PoolOutcome<T> {
    Complete(Vec<T>),
    Shutdown,
    ServiceTerminated,
}

enum WorkerMessage<T> {
    Match(T),
    Panicked { worker: String, panic: String },
    Finished,
}

pub(super) fn run(
    gossip_table: &GossipTable,
    agent: &ureq::Agent,
    cancelled: &AtomicBool,
) -> Result<super::DiscoverOutcome, DiscoverError> {
    let candidates: Vec<(Pubkey, SocketAddr)> = gossip_table
        .all_peers()
        .iter()
        .filter_map(|(peer, _)| peer.rpc().map(|addr| (*peer.pubkey(), addr)))
        .collect();
    let total = candidates.len();

    tracing::info!(candidates = total, "probing rpc peers for snapshot");

    let outcome = run_pool(
        candidates,
        "bm-snap-probe",
        cancelled,
        || gossip_table.service_state() == GossipServiceState::Terminated,
        |(pubkey, rpc_addr), stop| probe_peer(agent, pubkey, rpc_addr, stop),
        true,
    )?;

    match outcome {
        PoolOutcome::Complete(results) => select_pair(results).map(super::DiscoverOutcome::Pair),
        PoolOutcome::Shutdown => Ok(super::DiscoverOutcome::Shutdown),
        PoolOutcome::ServiceTerminated => Ok(super::DiscoverOutcome::GossipTerminated),
    }
}

/// Run a finite fixed-size probe pool. Jobs are queued only after every worker
/// has spawned, so partial startup can close the queue and join deterministically.
fn run_pool<J, T>(
    jobs: Vec<J>,
    worker_prefix: &str,
    cancelled: &AtomicBool,
    mut service_terminated: impl FnMut() -> bool,
    probe: impl Fn(J, &AtomicBool) -> Option<T> + Sync,
    log_progress: bool,
) -> Result<PoolOutcome<T>, DiscoverError>
where
    J: Send,
    T: Send,
{
    let total = jobs.len();
    let completed = AtomicUsize::new(0);
    let matched = AtomicUsize::new(0);
    let in_flight = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);

    thread::scope(|scope| {
        let (job_tx, job_rx) = crossbeam_channel::unbounded::<J>();
        let (res_tx, res_rx) = crossbeam_channel::unbounded::<WorkerMessage<T>>();

        let spawn_result = spawn_worker_set(DISCOVERY_PARALLELISM, |i| {
            let worker = format!("{worker_prefix}-{i:02}");
            let job_rx = job_rx.clone();
            let res_tx = res_tx.clone();
            let worker_for_thread = worker.clone();
            let stop = &stop;
            let completed = &completed;
            let matched = &matched;
            let in_flight = &in_flight;
            let probe = &probe;
            thread::Builder::new()
                .name(worker.clone())
                .spawn_scoped(scope, move || {
                    let result = catch_unwind(AssertUnwindSafe(|| {
                        while let Ok(job) = job_rx.recv() {
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                            in_flight.fetch_add(1, Ordering::Relaxed);
                            if let Some(result) = probe(job, stop) {
                                matched.fetch_add(1, Ordering::Relaxed);
                                let _ = res_tx.send(WorkerMessage::Match(result));
                            }
                            in_flight.fetch_sub(1, Ordering::Relaxed);
                            completed.fetch_add(1, Ordering::Relaxed);
                        }
                    }));
                    if let Err(panic) = result {
                        let _ = res_tx.send(WorkerMessage::Panicked {
                            worker: worker_for_thread,
                            panic: panic_message(panic),
                        });
                    }
                    let _ = res_tx.send(WorkerMessage::Finished);
                })
                .map(|_| ())
                .map_err(|source| DiscoverError::WorkerSpawn { worker, source })
        });
        if let Err(error) = spawn_result {
            stop.store(true, Ordering::Release);
            drop(job_tx);
            drop(res_tx);
            return Err(error);
        }
        drop(job_rx);
        drop(res_tx);

        for job in jobs {
            if cancelled.load(Ordering::Acquire) || service_terminated() {
                break;
            }
            if job_tx.send(job).is_err() {
                break;
            }
        }
        drop(job_tx);

        let mut results = Vec::new();
        let mut workers = DISCOVERY_PARALLELISM;
        let mut outcome = None;
        let mut next_progress = Instant::now() + PROGRESS_INTERVAL;
        while workers != 0 {
            if outcome.is_none() && cancelled.load(Ordering::Acquire) {
                stop.store(true, Ordering::Release);
                outcome = Some(PoolOutcome::Shutdown);
            } else if outcome.is_none() && service_terminated() {
                stop.store(true, Ordering::Release);
                outcome = Some(PoolOutcome::ServiceTerminated);
            }

            match res_rx.recv_timeout(CONTROL_POLL_INTERVAL) {
                Ok(WorkerMessage::Match(result)) => results.push(result),
                Ok(WorkerMessage::Finished) => workers -= 1,
                Ok(WorkerMessage::Panicked { worker, panic }) => {
                    stop.store(true, Ordering::Release);
                    while workers != 0 {
                        match res_rx.recv() {
                            Ok(WorkerMessage::Finished) => workers -= 1,
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                    return Err(DiscoverError::WorkerPanic { worker, panic });
                }
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
            }

            if log_progress && Instant::now() >= next_progress && workers != 0 {
                tracing::info!(
                    probed = completed.load(Ordering::Relaxed),
                    of = total,
                    in_flight = in_flight.load(Ordering::Relaxed),
                    matches = matched.load(Ordering::Relaxed),
                    "snapshot discovery progress",
                );
                next_progress = Instant::now() + PROGRESS_INTERVAL;
            }
        }

        if let Some(outcome) = outcome {
            Ok(outcome)
        } else if cancelled.load(Ordering::Acquire) {
            Ok(PoolOutcome::Shutdown)
        } else if service_terminated() {
            Ok(PoolOutcome::ServiceTerminated)
        } else {
            Ok(PoolOutcome::Complete(results))
        }
    })
}

fn spawn_worker_set(
    count: usize,
    mut spawn: impl FnMut(usize) -> Result<(), DiscoverError>,
) -> Result<(), DiscoverError> {
    for worker in 0..count {
        spawn(worker)?;
    }
    Ok(())
}

/// After the full snapshot is extracted, re-resolve the freshest compatible
/// incremental. This uses the same cancellation-aware, fully joined probe pool.
pub(super) fn resolve_latest_incremental(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    full_slot: Slot,
    cancelled: &AtomicBool,
) -> Result<Vec<IncrementalBucket>, DiscoverError> {
    let outcome = run_pool(
        peers.to_vec(),
        "bm-snap-reincr",
        cancelled,
        || false,
        |(pubkey, rpc_addr), stop| {
            if stop.load(Ordering::Acquire) {
                return None;
            }
            let name = resolve_snapshot_name(agent, rpc_addr, "incremental-snapshot.tar.bz2")
                .as_deref()
                .and_then(parse_incremental_snapshot_name)?;
            (name.base_slot == full_slot).then_some((name, pubkey, rpc_addr))
        },
        false,
    )?;

    let PoolOutcome::Complete(results) = outcome else {
        return Ok(Vec::new());
    };
    let mut buckets: HashMap<(Slot, Hash), IncrementalBucket> = HashMap::new();
    for (name, pubkey, addr) in results {
        buckets
            .entry((name.slot, name.hash))
            .or_insert_with(|| (name, Vec::new()))
            .1
            .push((pubkey, addr));
    }
    let mut out: Vec<IncrementalBucket> = buckets.into_values().collect();
    out.sort_by_key(|bucket| std::cmp::Reverse(bucket.0.slot));
    Ok(out)
}

fn select_pair(results: Vec<ProbeResult>) -> Result<super::SnapshotPair, DiscoverError> {
    let mut buckets: HashMap<PairKey, Vec<(Pubkey, SocketAddr)>> = HashMap::new();
    for result in results {
        if result.incremental.base_slot != result.full.slot {
            continue;
        }

        tracing::info!(
            peer = %result.pubkey,
            addr = %result.rpc_addr,
            full_name = %result.full_name,
            incremental_name = %result.incremental_name,
            full_slot = result.full.slot,
            incremental_slot = result.incremental.slot,
            "snapshot probe ok",
        );
        buckets
            .entry(PairKey {
                full_slot: result.full.slot,
                full_hash: result.full.hash,
                incremental_slot: result.incremental.slot,
                incremental_hash: result.incremental.hash,
            })
            .or_default()
            .push((result.pubkey, result.rpc_addr));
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
        .ok_or(DiscoverError::NoCompatiblePair)?;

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

fn probe_peer(
    agent: &ureq::Agent,
    pubkey: Pubkey,
    rpc_addr: SocketAddr,
    stop: &AtomicBool,
) -> Option<ProbeResult> {
    if stop.load(Ordering::Acquire) {
        return None;
    }
    let full_name = resolve_snapshot_name(agent, rpc_addr, "snapshot.tar.bz2")?;
    if stop.load(Ordering::Acquire) {
        return None;
    }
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
    let probe_url = format!("http://{rpc_addr}/{endpoint}");
    let response = agent.head(&probe_url).call().ok()?;
    if response.status() != 200 {
        return None;
    }
    response.get_url().rsplit('/').next().map(str::to_string)
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => match panic.downcast::<&'static str>() {
            Ok(message) => (*message).to_owned(),
            Err(_) => "non-string panic payload".to_owned(),
        },
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn one_job() -> Vec<()> {
        vec![()]
    }

    #[test]
    fn cancellation_stops_and_joins_the_pool() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let signal = cancelled.clone();
        let trigger_started = started.clone();
        let trigger = thread::spawn(move || {
            while !trigger_started.load(Ordering::Acquire) {
                thread::yield_now();
            }
            signal.store(true, Ordering::Release);
        });

        let outcome = run_pool(
            one_job(),
            "cancel-test",
            &cancelled,
            || false,
            |(), stop| {
                active.fetch_add(1, Ordering::Relaxed);
                started.store(true, Ordering::Release);
                while !stop.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                active.fetch_sub(1, Ordering::Relaxed);
                None::<()>
            },
            false,
        )
        .unwrap();
        trigger.join().unwrap();

        assert!(matches!(outcome, PoolOutcome::Shutdown));
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn service_termination_stops_and_joins_the_pool() {
        let cancelled = AtomicBool::new(false);
        let terminated = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let trigger_terminated = terminated.clone();
        let trigger_started = started.clone();
        let trigger = thread::spawn(move || {
            while !trigger_started.load(Ordering::Acquire) {
                thread::yield_now();
            }
            trigger_terminated.store(true, Ordering::Release);
        });

        let outcome = run_pool(
            one_job(),
            "termination-test",
            &cancelled,
            || terminated.load(Ordering::Acquire),
            |(), stop| {
                active.fetch_add(1, Ordering::Relaxed);
                started.store(true, Ordering::Release);
                while !stop.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                active.fetch_sub(1, Ordering::Relaxed);
                None::<()>
            },
            false,
        )
        .unwrap();
        trigger.join().unwrap();

        assert!(matches!(outcome, PoolOutcome::ServiceTerminated));
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn spawn_error_is_typed() {
        let error = spawn_worker_set(1, |_| {
            Err(DiscoverError::WorkerSpawn {
                worker: "probe-00".into(),
                source: io::Error::other("injected spawn failure"),
            })
        })
        .unwrap_err();

        assert!(matches!(
            error,
            DiscoverError::WorkerSpawn { worker, .. } if worker == "probe-00"
        ));
    }
}
