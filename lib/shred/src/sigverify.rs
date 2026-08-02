//! Shred signature verification between prefilter and FEC decode.
//!
//! Per batch:
//!   1. snapshot the live `SlotPubkeys` map,
//!   2. call `solana_ledger::sigverify_shreds::verify_shreds` on a rayon
//!      thread pool — that returns one `0/1` per packet,
//!   3. mark the losers via `Meta::set_discard` (sigverify does NOT mutate
//!      the discard bit itself; consumers honor it),
//!   4. forward the (partially-marked) batch downstream.
//!
//! The LRU cache is shared across calls (matches the agave shape) so that
//! a re-broadcast of the same shred is a constant-time hit. SlotPubkeys is
//! published as immutable `Arc` snapshots; whole epoch schedules are merged
//! copy-on-write so readers never observe a partial installation.

use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError, bounded};
use lazy_lru::LruCache;
use rayon::ThreadPool;
use solana_clock::Slot;
use solana_ledger::sigverify_shreds::{LruCache as SigverifyLru, SlotPubkeys, verify_shreds};
use solana_pubkey::Pubkey;
use solana_streamer::packet::PacketBatch;
use thiserror::Error;

use crate::metrics::{
    SIGVERIFY_ALREADY_DISCARDED, SIGVERIFY_DOWNSTREAM_DEPTH, SIGVERIFY_FAILED,
    SIGVERIFY_FORWARD_DROPPED, SIGVERIFY_HEARTBEAT, SIGVERIFY_NO_LEADER, SIGVERIFY_PACKETS,
    SIGVERIFY_SLOT_PUBKEYS,
};
use crate::{ShredServiceError, ShredServiceExit};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);
/// 64k entries. NOTE: agave uses `SIGVERIFY_LRU_CACHE_CAPACITY = 1 << 18`
/// (256 Ki, `turbine/src/sigverify_shreds.rs:45` at 4.1.1) — bm runs a quarter
/// of that. Capacity is perf-only (a miss re-verifies, never mis-verifies);
/// bump to `1 << 18` for parity if hit-rate profiling warrants the ~32 MiB.
/// Each entry is `(Signature, Pubkey, Hash)` ≈ 128 bytes; ~8 MiB at 64k.
const SIGVERIFY_CACHE_CAPACITY: usize = 64 * 1024;
/// Rayon pool size for sigverify. Tiny — sigverify is signature-bound, not
/// memory-bound, and oversubscribing the host's cores hurts when shred
/// receivers and replay want CPU too.
pub const SIGVERIFY_POOL_THREADS: usize = 4;

/// Shared, swappable map of `slot -> leader identity pubkey` consumed by
/// `verify_shreds`. Epoch schedules are installed atomically while retaining
/// the prior schedule needed by shreds that straddle the epoch boundary.
///
/// The map is held inside an `Arc` so `snapshot()` is O(1) — it clones only the
/// pointer, not the (epoch-sized) map. Publications leave in-flight snapshots
/// valid.
#[derive(Clone, Default)]
pub struct SharedSlotPubkeys {
    inner: Arc<RwLock<Arc<SlotPubkeys>>>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SlotPubkeysInstallError {
    #[error(
        "conflicting shred leaders for slot {slot}: installed {installed}, incoming {incoming}"
    )]
    ConflictingLeader {
        slot: Slot,
        installed: Pubkey,
        incoming: Pubkey,
    },
}

impl SharedSlotPubkeys {
    pub fn replace(&self, next: SlotPubkeys) {
        *self.inner.write().unwrap() = Arc::new(next);
    }

    /// Merge a schedule and optionally prune old slots as one publication.
    pub fn install(
        &self,
        schedule: SlotPubkeys,
        prune_before: Option<Slot>,
    ) -> Result<usize, SlotPubkeysInstallError> {
        self.update(|next| {
            for (&slot, &incoming) in &schedule {
                if let Some(&installed) = next.get(&slot)
                    && installed != incoming
                {
                    return Err(SlotPubkeysInstallError::ConflictingLeader {
                        slot,
                        installed,
                        incoming,
                    });
                }
            }
            if let Some(first_slot) = prune_before {
                next.retain(|slot, _| *slot >= first_slot);
            }
            for (slot, incoming) in schedule {
                if prune_before.is_none_or(|first_slot| slot >= first_slot) {
                    next.insert(slot, incoming);
                }
            }
            Ok(())
        })
    }

    pub fn validate_install(&self, schedule: &SlotPubkeys) -> Result<(), SlotPubkeysInstallError> {
        let installed = self.snapshot();
        for (&slot, &incoming) in schedule {
            if let Some(&current) = installed.get(&slot)
                && current != incoming
            {
                return Err(SlotPubkeysInstallError::ConflictingLeader {
                    slot,
                    installed: current,
                    incoming,
                });
            }
        }
        Ok(())
    }

    pub fn prune_before(&self, first_slot: Slot) -> usize {
        self.update(|next| {
            next.retain(|slot, _| *slot >= first_slot);
            Ok(())
        })
        .expect("pruning a leader schedule cannot conflict")
    }

    pub fn snapshot(&self) -> Arc<SlotPubkeys> {
        self.inner.read().unwrap().clone()
    }

    fn update(
        &self,
        update: impl FnOnce(&mut SlotPubkeys) -> Result<(), SlotPubkeysInstallError>,
    ) -> Result<usize, SlotPubkeysInstallError> {
        let mut current = self.inner.write().unwrap();
        let mut next = (**current).clone();
        update(&mut next)?;
        let size = next.len();
        *current = Arc::new(next);
        Ok(size)
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    fn leader(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    fn schedule(entries: &[(Slot, Pubkey)]) -> SlotPubkeys {
        entries.iter().copied().collect()
    }

    #[test]
    fn install_preserves_prior_and_current_schedules() {
        let shared = SharedSlotPubkeys::default();
        let prior_leader = leader(1);
        let current_leader = leader(2);

        assert_eq!(
            shared
                .install(schedule(&[(100, prior_leader), (101, prior_leader)]), None)
                .unwrap(),
            2
        );
        assert_eq!(
            shared
                .install(
                    schedule(&[(200, current_leader), (201, current_leader)]),
                    None,
                )
                .unwrap(),
            4
        );

        let installed = shared.snapshot();
        assert_eq!(installed.get(&100), Some(&prior_leader));
        assert_eq!(installed.get(&101), Some(&prior_leader));
        assert_eq!(installed.get(&200), Some(&current_leader));
        assert_eq!(installed.get(&201), Some(&current_leader));
    }

    #[test]
    fn install_prunes_before_bound() {
        let shared = SharedSlotPubkeys::default();
        let old_leader = leader(1);
        let retained_leader = leader(2);
        let incoming_leader = leader(3);
        shared
            .install(schedule(&[(99, old_leader), (100, retained_leader)]), None)
            .unwrap();

        assert_eq!(
            shared
                .install(schedule(&[(200, incoming_leader)]), Some(100))
                .unwrap(),
            2
        );

        let installed = shared.snapshot();
        assert!(!installed.contains_key(&99));
        assert_eq!(installed.get(&100), Some(&retained_leader));
        assert_eq!(installed.get(&200), Some(&incoming_leader));

        assert_eq!(shared.prune_before(200), 1);
        let pruned = shared.snapshot();
        assert!(!pruned.contains_key(&100));
        assert_eq!(pruned.get(&200), Some(&incoming_leader));
    }

    #[test]
    fn identical_overlap_is_idempotent() {
        let shared = SharedSlotPubkeys::default();
        let same_leader = leader(1);
        let next_leader = leader(2);
        shared
            .install(schedule(&[(100, same_leader)]), None)
            .unwrap();

        assert_eq!(
            shared
                .install(schedule(&[(100, same_leader), (101, next_leader)]), None,)
                .unwrap(),
            2
        );
        let installed = shared.snapshot();
        assert_eq!(installed.get(&100), Some(&same_leader));
        assert_eq!(installed.get(&101), Some(&next_leader));
    }

    #[test]
    fn conflicting_overlap_is_rejected_without_publication() {
        let shared = SharedSlotPubkeys::default();
        let installed_leader = leader(1);
        let conflicting_leader = leader(2);
        shared
            .install(schedule(&[(100, installed_leader)]), None)
            .unwrap();
        let before = shared.snapshot();

        assert_eq!(
            shared.install(
                schedule(&[(100, conflicting_leader), (101, conflicting_leader)]),
                Some(101),
            ),
            Err(SlotPubkeysInstallError::ConflictingLeader {
                slot: 100,
                installed: installed_leader,
                incoming: conflicting_leader,
            })
        );

        let after = shared.snapshot();
        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.get(&100), Some(&installed_leader));
        assert!(!after.contains_key(&101));
    }

    #[test]
    fn snapshot_retains_old_data_after_publication() {
        let shared = SharedSlotPubkeys::default();
        let old_leader = leader(1);
        let new_leader = leader(2);
        shared
            .install(schedule(&[(100, old_leader)]), None)
            .unwrap();
        let old_snapshot = shared.snapshot();

        shared
            .install(schedule(&[(200, new_leader)]), Some(200))
            .unwrap();

        let new_snapshot = shared.snapshot();
        assert_eq!(old_snapshot.get(&100), Some(&old_leader));
        assert!(!old_snapshot.contains_key(&200));
        assert!(!new_snapshot.contains_key(&100));
        assert_eq!(new_snapshot.get(&200), Some(&new_leader));
    }
}

pub struct ShredSigverify {
    inbox: Receiver<PacketBatch>,
    downstream: Sender<PacketBatch>,
    slot_pubkeys: SharedSlotPubkeys,
}

impl ShredSigverify {
    pub fn new(
        inbox: Receiver<PacketBatch>,
        slot_pubkeys: SharedSlotPubkeys,
    ) -> (Self, Receiver<PacketBatch>) {
        let (downstream, downstream_rx) = bounded::<PacketBatch>(8192);
        (
            Self {
                inbox,
                downstream,
                slot_pubkeys,
            },
            downstream_rx,
        )
    }

    pub fn run(
        self,
        pool: ThreadPool,
        exit: &AtomicBool,
    ) -> Result<ShredServiceExit, ShredServiceError> {
        let Self {
            inbox,
            downstream,
            slot_pubkeys,
        } = self;
        let cache = RwLock::new(SigverifyLru::new(SIGVERIFY_CACHE_CAPACITY));
        run_loop(inbox, downstream, slot_pubkeys, pool, cache, exit)
    }
}

fn run_loop(
    inbox: Receiver<PacketBatch>,
    downstream: Sender<PacketBatch>,
    slot_pubkeys: SharedSlotPubkeys,
    pool: ThreadPool,
    cache: RwLock<
        LruCache<
            (
                solana_signature::Signature,
                solana_pubkey::Pubkey,
                solana_hash::Hash,
            ),
            (),
        >,
    >,
    exit: &AtomicBool,
) -> Result<ShredServiceExit, ShredServiceError> {
    let mut last_log = Instant::now();

    // Hoist metric handles once (registry lookup here, not per packet); per-event
    // pushes are a single uncontended atomic (this thread is the only writer).
    // Counters pushed AT the event; the leader-map + depth gauges sampled at the
    // cadence tick, which runs even on a starved iteration.
    let hb = counter!(SIGVERIFY_HEARTBEAT);
    let m_packets = counter!(SIGVERIFY_PACKETS);
    let m_failed = counter!(SIGVERIFY_FAILED);
    let m_no_leader = counter!(SIGVERIFY_NO_LEADER);
    let m_already_discarded = counter!(SIGVERIFY_ALREADY_DISCARDED);
    let m_forward_dropped = counter!(SIGVERIFY_FORWARD_DROPPED);
    let g_downstream_depth = gauge!(SIGVERIFY_DOWNSTREAM_DEPTH);
    let g_slot_pubkeys = gauge!(SIGVERIFY_SLOT_PUBKEYS);

    while !exit.load(Ordering::Relaxed) {
        hb.increment(1);
        // Snapshot the leader map up front (O(1) — clones only the Arc) so the
        // cadence sample can publish its size even on a starved iteration.
        let leaders = slot_pubkeys.snapshot();

        if last_log.elapsed() >= LOG_CADENCE {
            g_downstream_depth.set(downstream.len() as f64);
            g_slot_pubkeys.set(leaders.len() as f64);
            tracing::info!(slot_pubkeys_size = leaders.len(), "shred sigverify window");
            last_log = Instant::now();
        }

        let mut batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) if exit.load(Ordering::Acquire) => {
                return Ok(ShredServiceExit::Shutdown);
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(ShredServiceError::InputDisconnected);
            }
        };

        // Skip the rayon roundtrip when sigverify can't possibly succeed — the
        // leader schedule hasn't been installed yet, the shred window has fully
        // advanced past it, etc. Mark everything discard so downstream stages
        // don't process unverified data, but still forward so the next stage sees
        // throughput.
        if leaders.is_empty() {
            for mut pkt in batch.iter_mut() {
                if !pkt.meta().discard() {
                    m_no_leader.increment(1);
                    pkt.meta_mut().set_discard(true);
                }
            }
            match downstream.try_send(batch) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => m_forward_dropped.increment(1),
                Err(TrySendError::Disconnected(_)) if exit.load(Ordering::Acquire) => {
                    return Ok(ShredServiceExit::Shutdown);
                }
                Err(TrySendError::Disconnected(_)) => {
                    return Err(ShredServiceError::OutputDisconnected);
                }
            }
            continue;
        }

        let batches = std::slice::from_ref(&batch);
        let results = verify_shreds(&pool, batches, &leaders, &cache);
        // results[0] is per-packet 0/1 for our single batch. verify_shreds
        // returns an empty inner Vec if rayon sees an empty batch — guard.
        let verdicts: &[u8] = results.first().map(|v| v.as_slice()).unwrap_or(&[]);

        for (i, mut pkt) in batch.iter_mut().enumerate() {
            m_packets.increment(1);
            if pkt.meta().discard() {
                m_already_discarded.increment(1);
                continue;
            }
            let passed = verdicts.get(i).copied().unwrap_or(0) == 1;
            if !passed {
                m_failed.increment(1);
                pkt.meta_mut().set_discard(true);
            }
        }

        // Best-effort forward — drop on full; sigverify is the expensive step, no
        // point queueing further.
        match downstream.try_send(batch) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => m_forward_dropped.increment(1),
            Err(TrySendError::Disconnected(_)) if exit.load(Ordering::Acquire) => {
                return Ok(ShredServiceExit::Shutdown);
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(ShredServiceError::OutputDisconnected);
            }
        }
    }
    Ok(ShredServiceExit::Shutdown)
}
