use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use solana_clock::Slot;
use solana_ledger::shred::{ShredFetchStats, layout, should_discard_shred};
use solana_streamer::packet::{PacketBatch, PacketRefMut};
use solana_streamer::streamer::StreamerReceiveStats;

use crate::metrics::{
    INGEST_LIVE_TIP_SLOT, PREFILTER_DISCARDED, PREFILTER_DOWNSTREAM_DEPTH, PREFILTER_FORWARD_DROPPED,
    PREFILTER_HEARTBEAT, PREFILTER_PACKETS, PREFILTER_SLOT_ABOVE_WINDOW, RECEIVE_DROPPED,
    RECV_CHANNEL_DEPTH,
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
    recv_stats: Arc<StreamerReceiveStats>,
    state: ShredFilterState,
    exit: Arc<AtomicBool>,
) -> ShredPrefilter {
    let (downstream_tx, downstream) = bounded::<PacketBatch>(8192);

    let thread = Builder::new()
        .name("solBlockMShredPre".into())
        .spawn(move || run(inbox, recv_stats, downstream_tx, state, exit))
        .expect("spawn shred prefilter");

    ShredPrefilter { downstream, thread }
}

fn run(
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    downstream: Sender<PacketBatch>,
    state: ShredFilterState,
    exit: Arc<AtomicBool>,
) {
    // Single-threaded stage: the agave `ShredFetchStats` accumulator lives here
    // (no sharing, so no lock) and self-submits to solana_metrics on its cadence.
    let mut fetch_stats = ShredFetchStats::default();
    let mut last_log = Instant::now();
    let mut window_total: u64 = 0;
    let mut window_discarded: u64 = 0;
    let mut window_forward_dropped: u64 = 0;
    // Live-tip + wasted-ingest accounting. `max_seen_slot` is monotone (the live
    // mainnet frontier under Jito); `window_above` is the per-interval count of
    // shreds discarded for running ahead of the replay window.
    let mut max_seen_slot: u64 = 0;
    let mut window_above: u64 = 0;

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

        let mut batch_kept = 0usize;
        for mut pkt in batch.iter_mut() {
            window_total += 1;
            // Cheapest possible live-tip capture: read the version (agave
            // shred::wire layout, fixed offset 77..79 — `get_version` is
            // pub(super), so the bytes are inlined) and slot (`layout::get_slot`,
            // offset 65..73) straight off the raw datagram — no shred-variant
            // parse, no allocation, no per-packet metric emit (emitted at the 5s
            // cadence below). The version gate drops foreign/garbage packets so
            // they can't poison the monotone live-tip max. We must read even
            // soon-to-be-discarded packets: during catch-up the live tip runs far
            // above [root, max_slot], so the ABOVE-window discards ARE the tip.
            if let Some(data) = pkt.as_ref().data(..) {
                let version = data.get(77..79).map(|b| u16::from_le_bytes([b[0], b[1]]));
                if version == Some(shred_version) {
                    if let Some(slot) = layout::get_slot(data) {
                        max_seen_slot = max_seen_slot.max(slot);
                        if slot > max_slot {
                            window_above += 1;
                        }
                    }
                }
            }
            let discard = match &pkt {
                PacketRefMut::Packet(p) => should_discard_shred(
                    &**p,
                    root,
                    max_slot,
                    shred_version,
                    |_| false,
                    |_| false,
                    &mut fetch_stats,
                ),
                PacketRefMut::Bytes(p) => should_discard_shred(
                    &**p,
                    root,
                    max_slot,
                    shred_version,
                    |_| false,
                    |_| false,
                    &mut fetch_stats,
                ),
            };
            if discard {
                window_discarded += 1;
                pkt.meta_mut().set_discard(true);
            } else {
                batch_kept += 1;
            }
        }
        fetch_stats.maybe_submit("blockmachine_shred_prefilter", STATS_CADENCE);

        if last_log.elapsed() >= Duration::from_secs(5) {
            counter!(PREFILTER_PACKETS).increment(window_total);
            counter!(PREFILTER_DISCARDED).increment(window_discarded);
            counter!(PREFILTER_FORWARD_DROPPED).increment(window_forward_dropped);
            counter!(PREFILTER_SLOT_ABOVE_WINDOW).increment(window_above);
            gauge!(RECV_CHANNEL_DEPTH).set(inbox.len() as f64);
            gauge!(PREFILTER_DOWNSTREAM_DEPTH).set(downstream.len() as f64);
            // Live mainnet tip (set only once we've seen a real shred) + the
            // receiver's evicted-packet total bridged from solana_streamer.
            if max_seen_slot > 0 {
                gauge!(INGEST_LIVE_TIP_SLOT).set(max_seen_slot as f64);
            }
            counter!(RECEIVE_DROPPED)
                .absolute(recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64);
            tracing::info!(
                packets = window_total,
                discarded = window_discarded,
                above_window = window_above,
                live_tip_slot = max_seen_slot,
                kept = window_total.saturating_sub(window_discarded),
                "shred prefilter window"
            );
            window_total = 0;
            window_discarded = 0;
            window_forward_dropped = 0;
            window_above = 0;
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
