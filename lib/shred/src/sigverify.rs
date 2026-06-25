//! MS5 sigverify stage. Bridges the M3 prefilter to the (forthcoming) FEC
//! decode stage.
//!
//! Per batch:
//!   1. snapshot the live `SlotPubkeys` map (built from our Spike #12 leader
//!      schedule),
//!   2. call `solana_ledger::sigverify_shreds::verify_shreds` on a rayon
//!      thread pool — that returns one `0/1` per packet,
//!   3. mark the losers via `Meta::set_discard` (sigverify does NOT mutate
//!      the discard bit itself; consumers honor it),
//!   4. forward the (partially-marked) batch downstream.
//!
//! The LRU cache is shared across calls (matches the agave shape) so that
//! a re-broadcast of the same shred is a constant-time hit. SlotPubkeys is
//! held behind an `Arc<RwLock<...>>` so a future epoch refresher can swap
//! it in without restarting the stage.

use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use lazy_lru::LruCache;
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_ledger::sigverify_shreds::{LruCache as SigverifyLru, SlotPubkeys, verify_shreds};
use solana_streamer::packet::PacketBatch;

use crate::metrics::{
    SIGVERIFY_ALREADY_DISCARDED, SIGVERIFY_DOWNSTREAM_DEPTH, SIGVERIFY_FAILED,
    SIGVERIFY_FORWARD_DROPPED, SIGVERIFY_HEARTBEAT, SIGVERIFY_NO_LEADER, SIGVERIFY_PACKETS,
    SIGVERIFY_SLOT_PUBKEYS,
};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);
/// 64k entries — matches what agave's shred sigverifier uses. Each entry is
/// `(Signature, Pubkey, Hash)` ≈ 128 bytes; ~8 MiB of cache is fine.
const SIGVERIFY_CACHE_CAPACITY: usize = 64 * 1024;
/// Rayon pool size for sigverify. Tiny — sigverify is signature-bound, not
/// memory-bound, and oversubscribing the host's cores hurts when shred
/// receivers and the future SVM driver want CPU too.
const SIGVERIFY_POOL_THREADS: usize = 4;

/// Shared, swappable map of `slot -> leader identity pubkey` consumed by
/// `verify_shreds`. The leader schedule is built once per epoch (Spike #12);
/// the refresher periodically re-fills this map for the active slot window.
///
/// The map is held inside an `Arc` so `snapshot()` is O(1) — it clones only the
/// pointer, not the (epoch-sized) map. `replace` swaps in a fresh `Arc`, leaving
/// any in-flight snapshot valid.
#[derive(Clone, Default)]
pub struct SharedSlotPubkeys {
    inner: Arc<RwLock<Arc<SlotPubkeys>>>,
}

impl SharedSlotPubkeys {
    pub fn new(initial: SlotPubkeys) -> Self {
        Self {
            inner: Arc::new(RwLock::new(Arc::new(initial))),
        }
    }

    pub fn replace(&self, next: SlotPubkeys) {
        *self.inner.write().unwrap() = Arc::new(next);
    }

    pub fn snapshot(&self) -> Arc<SlotPubkeys> {
        self.inner.read().unwrap().clone()
    }

    pub fn len(&self) -> usize {
        self.inner.read().unwrap().len()
    }
}

pub struct ShredSigverify {
    pub downstream: Receiver<PacketBatch>,
    pub thread: JoinHandle<()>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    slot_pubkeys: SharedSlotPubkeys,
    exit: Arc<AtomicBool>,
) -> ShredSigverify {
    let (downstream_tx, downstream) = bounded::<PacketBatch>(8192);
    let pool = ThreadPoolBuilder::new()
        .num_threads(SIGVERIFY_POOL_THREADS)
        .thread_name(|i| format!("solBlockMShredSv{i:02}"))
        .build()
        .expect("build sigverify thread pool");
    let cache = RwLock::new(SigverifyLru::new(SIGVERIFY_CACHE_CAPACITY));

    let thread = Builder::new()
        .name("solBlockMShredSv".into())
        .spawn(move || run(inbox, downstream_tx, slot_pubkeys, pool, cache, exit))
        .expect("spawn sigverify");

    ShredSigverify { downstream, thread }
}

fn run(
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
    exit: Arc<AtomicBool>,
) {
    let mut last_log = Instant::now();
    let mut window_packets: u64 = 0;
    let mut window_failed: u64 = 0;
    let mut window_already_discarded: u64 = 0;
    let mut window_no_leader: u64 = 0;
    let mut window_forward_dropped: u64 = 0;

    while !exit.load(Ordering::Relaxed) {
        counter!(SIGVERIFY_HEARTBEAT).increment(1);
        let mut batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        // Skip the rayon roundtrip when sigverify can't possibly succeed —
        // the leader-schedule refresher hasn't filled the map yet, the shred
        // window has fully advanced past it, etc. Mark everything discard so
        // downstream stages don't process unverified data.
        let leaders = slot_pubkeys.snapshot();
        if leaders.is_empty() {
            for mut pkt in batch.iter_mut() {
                if !pkt.meta().discard() {
                    window_no_leader += 1;
                    pkt.meta_mut().set_discard(true);
                }
            }
            // Still forward — the next stage may want the metrics, and a
            // dropped batch hides the upstream throughput.
            if downstream.try_send(batch).is_err() {
                window_forward_dropped += 1;
            }
            continue;
        }

        let batches = std::slice::from_ref(&batch);
        let results = verify_shreds(&pool, batches, &leaders, &cache);
        // results[0] is per-packet 0/1 for our single batch. verify_shreds
        // returns an empty inner Vec if rayon sees an empty batch — guard.
        let verdicts: &[u8] = results.first().map(|v| v.as_slice()).unwrap_or(&[]);

        for (i, mut pkt) in batch.iter_mut().enumerate() {
            window_packets += 1;
            if pkt.meta().discard() {
                window_already_discarded += 1;
                continue;
            }
            let passed = verdicts.get(i).copied().unwrap_or(0) == 1;
            if !passed {
                window_failed += 1;
                pkt.meta_mut().set_discard(true);
            }
        }

        if last_log.elapsed() >= LOG_CADENCE {
            counter!(SIGVERIFY_PACKETS).increment(window_packets);
            counter!(SIGVERIFY_FAILED).increment(window_failed);
            counter!(SIGVERIFY_NO_LEADER).increment(window_no_leader);
            counter!(SIGVERIFY_ALREADY_DISCARDED).increment(window_already_discarded);
            counter!(SIGVERIFY_FORWARD_DROPPED).increment(window_forward_dropped);
            gauge!(SIGVERIFY_DOWNSTREAM_DEPTH).set(downstream.len() as f64);
            gauge!(SIGVERIFY_SLOT_PUBKEYS).set(leaders.len() as f64);
            tracing::info!(
                packets = window_packets,
                already_discarded = window_already_discarded,
                no_leader = window_no_leader,
                sigverify_failed = window_failed,
                kept = window_packets
                    .saturating_sub(window_already_discarded)
                    .saturating_sub(window_failed),
                slot_pubkeys_size = leaders.len(),
                "shred sigverify window"
            );
            window_packets = 0;
            window_failed = 0;
            window_already_discarded = 0;
            window_no_leader = 0;
            window_forward_dropped = 0;
            last_log = Instant::now();
        }

        // Best-effort forward — the FEC decode stage hasn't landed yet, so
        // the placeholder downstream is the drain in `shred::mod`. Drop on
        // full; sigverify is the expensive step, no point queueing further.
        if downstream.try_send(batch).is_err() {
            window_forward_dropped += 1;
        }
    }
}
