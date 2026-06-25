use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use solana_clock::Slot;
use solana_ledger::shred::{ShredFetchStats, should_discard_shred};
use solana_streamer::packet::{PacketBatch, PacketRefMut};

use crate::metrics::{
    PREFILTER_DISCARDED, PREFILTER_DOWNSTREAM_DEPTH, PREFILTER_FORWARD_DROPPED,
    PREFILTER_HEARTBEAT, PREFILTER_PACKETS, RECV_CHANNEL_DEPTH,
};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const STATS_CADENCE: Duration = Duration::from_secs(2);

/// Snapshot the prefilter's view of the world. Updated externally as we learn
/// the rooted slot from snapshot load and (later) the replay frontier.
///
/// The two predicates fed into `should_discard_shred` are bank-feature gates
/// in agave; until we have a bank, both stay false (don't enforce anything
/// yet). Wired through here so M5/M7 can flip them without touching this file.
#[derive(Clone)]
pub struct ShredFilterState {
    inner: Arc<ShredFilterInner>,
}

struct ShredFilterInner {
    root: std::sync::atomic::AtomicU64,
    max_slot: std::sync::atomic::AtomicU64,
    shred_version: u16,
}

impl ShredFilterState {
    pub fn new(shred_version: u16) -> Self {
        Self {
            inner: Arc::new(ShredFilterInner {
                root: std::sync::atomic::AtomicU64::new(0),
                max_slot: std::sync::atomic::AtomicU64::new(Slot::MAX),
                shred_version,
            }),
        }
    }

    pub fn set_root(&self, slot: Slot) {
        self.inner.root.store(slot, Ordering::Relaxed);
    }

    pub fn set_max_slot(&self, slot: Slot) {
        self.inner.max_slot.store(slot, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (Slot, Slot, u16) {
        (
            self.inner.root.load(Ordering::Relaxed),
            self.inner.max_slot.load(Ordering::Relaxed),
            self.inner.shred_version,
        )
    }
}

pub struct ShredPrefilter {
    pub downstream: Receiver<PacketBatch>,
    pub stats: Arc<Mutex<ShredFetchStats>>,
    pub thread: JoinHandle<()>,
}

/// Drain `inbox` (the receiver half of the TVU EvictingSender), run
/// `should_discard_shred` on every packet, mark losers via `Meta::set_discard`,
/// and forward the (possibly partially-marked) batch to `downstream`. Mirrors
/// agave's `ShredFetchStage::modify_packets` (`core/src/shred_fetch_stage.rs:63`).
///
/// We don't drop the entire batch when some packets fail — sigverify and
/// decoder downstream both honor `Meta::discard`, so per-packet marking lets
/// good shreds in the same recvmmsg burst keep flowing.
pub fn spawn(
    inbox: Receiver<PacketBatch>,
    state: ShredFilterState,
    exit: Arc<AtomicBool>,
) -> ShredPrefilter {
    let (downstream_tx, downstream) = bounded::<PacketBatch>(8192);
    let stats = Arc::new(Mutex::new(ShredFetchStats::default()));

    let thread_stats = stats.clone();
    let thread = Builder::new()
        .name("solBlockMShredPre".into())
        .spawn(move || run(inbox, downstream_tx, state, thread_stats, exit))
        .expect("spawn shred prefilter");

    ShredPrefilter {
        downstream,
        stats,
        thread,
    }
}

fn run(
    inbox: Receiver<PacketBatch>,
    downstream: Sender<PacketBatch>,
    state: ShredFilterState,
    stats: Arc<Mutex<ShredFetchStats>>,
    exit: Arc<AtomicBool>,
) {
    let mut last_log = Instant::now();
    let mut window_total: u64 = 0;
    let mut window_discarded: u64 = 0;
    let mut window_forward_dropped: u64 = 0;

    while !exit.load(Ordering::Relaxed) {
        counter!(PREFILTER_HEARTBEAT).increment(1);
        let mut batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

        let (root, max_slot, shred_version) = state.snapshot();
        // should_discard_shred panics on root>=max_slot via debug_assert. Keep
        // the invariant explicit in case a future caller pokes set_max_slot
        // backwards.
        let max_slot = max_slot.max(root.saturating_add(1));

        let mut local = stats.lock().unwrap();
        let mut batch_kept = 0usize;
        for mut pkt in batch.iter_mut() {
            window_total += 1;
            let discard = match &pkt {
                PacketRefMut::Packet(p) => should_discard_shred(
                    &**p,
                    root,
                    max_slot,
                    shred_version,
                    |_| false,
                    |_| false,
                    &mut local,
                ),
                PacketRefMut::Bytes(p) => should_discard_shred(
                    &**p,
                    root,
                    max_slot,
                    shred_version,
                    |_| false,
                    |_| false,
                    &mut local,
                ),
            };
            if discard {
                window_discarded += 1;
                pkt.meta_mut().set_discard(true);
            } else {
                batch_kept += 1;
            }
        }
        local.maybe_submit("blockmachine_shred_prefilter", STATS_CADENCE);
        drop(local);

        if last_log.elapsed() >= Duration::from_secs(5) {
            counter!(PREFILTER_PACKETS).increment(window_total);
            counter!(PREFILTER_DISCARDED).increment(window_discarded);
            counter!(PREFILTER_FORWARD_DROPPED).increment(window_forward_dropped);
            gauge!(RECV_CHANNEL_DEPTH).set(inbox.len() as f64);
            gauge!(PREFILTER_DOWNSTREAM_DEPTH).set(downstream.len() as f64);
            tracing::info!(
                packets = window_total,
                discarded = window_discarded,
                kept = window_total.saturating_sub(window_discarded),
                "shred prefilter window"
            );
            window_total = 0;
            window_discarded = 0;
            window_forward_dropped = 0;
            last_log = Instant::now();
        }

        // Skip batches with nothing in-window: every packet was discarded (during
        // catch-up the live tip runs thousands of slots ahead of the replay window,
        // so whole turbine batches fall outside [root, max_slot]). Both sigverify
        // and decode skip discarded packets, so forwarding such a batch does no
        // downstream work — it only burns a channel slot and, when the channel is
        // full, inflates the forward-drop counter into a scary-but-benign number.
        // Dropping it here also frees the sigverify/decode threads (and the CPU the
        // replay exec pool wants) from iterating empty batches. No in-window shred
        // is ever lost: a mixed batch (batch_kept > 0) is still forwarded intact.
        if batch_kept == 0 {
            continue;
        }
        // Best-effort forward — drop on full so a slow sigverify can't apply
        // backpressure to the kernel receive buffer. A dropped batch that DID carry
        // in-window shreds is a real bottleneck signal, so count it.
        if downstream.try_send(batch).is_err() {
            window_forward_dropped += 1;
        }
    }
}
