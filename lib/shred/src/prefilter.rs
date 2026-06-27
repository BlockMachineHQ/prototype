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

    // Hoist metric handles once (the registry lookup happens here, not per
    // packet); per-event pushes are then a single uncontended atomic — this
    // thread is the only writer. Counters are pushed AT the event; gauges (which
    // sample current state) are set at the cadence tick below, which runs even on
    // a starved iteration.
    let hb = counter!(PREFILTER_HEARTBEAT);
    let m_packets = counter!(PREFILTER_PACKETS);
    let m_discarded = counter!(PREFILTER_DISCARDED);
    let m_above_window = counter!(PREFILTER_SLOT_ABOVE_WINDOW);
    let m_forward_dropped = counter!(PREFILTER_FORWARD_DROPPED);
    let m_receive_dropped = counter!(RECEIVE_DROPPED);
    let g_recv_depth = gauge!(RECV_CHANNEL_DEPTH);
    let g_downstream_depth = gauge!(PREFILTER_DOWNSTREAM_DEPTH);
    let g_live_tip = gauge!(INGEST_LIVE_TIP_SLOT);

    // Monotone highest shred slot seen = the live mainnet tip under Jito. Kept
    // across iterations and published to its gauge at the cadence.
    let mut max_seen_slot: u64 = 0;

    while !exit.load(Ordering::Relaxed) {
        hb.increment(1);

        // Sample gauges every cadence from a guaranteed tick (runs even when the
        // receive times out, so the live-tip + depth gauges never go stale).
        if last_log.elapsed() >= Duration::from_secs(5) {
            g_recv_depth.set(inbox.len() as f64);
            g_downstream_depth.set(downstream.len() as f64);
            if max_seen_slot > 0 {
                g_live_tip.set(max_seen_slot as f64);
            }
            m_receive_dropped
                .absolute(recv_stats.num_packets_dropped.load(Ordering::Relaxed) as u64);
            tracing::info!(live_tip_slot = max_seen_slot, "shred prefilter window");
            last_log = Instant::now();
        }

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
            m_packets.increment(1);
            // Cheapest possible live-tip capture: read the version (agave
            // shred::wire layout, fixed offset 77..79 — `get_version` is
            // pub(super), so the bytes are inlined) and slot (`layout::get_slot`,
            // offset 65..73) straight off the raw datagram — no shred-variant
            // parse, no allocation. The version gate drops foreign/garbage packets
            // so they can't poison the monotone live-tip max. We must read even
            // soon-to-be-discarded packets: during catch-up the live tip runs far
            // above [root, max_slot], so the ABOVE-window discards ARE the tip.
            if let Some(data) = pkt.as_ref().data(..) {
                let version = data.get(77..79).map(|b| u16::from_le_bytes([b[0], b[1]]));
                if version == Some(shred_version) {
                    if let Some(slot) = layout::get_slot(data) {
                        max_seen_slot = max_seen_slot.max(slot);
                        if slot > max_slot {
                            m_above_window.increment(1);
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
                m_discarded.increment(1);
                pkt.meta_mut().set_discard(true);
            } else {
                batch_kept += 1;
            }
        }
        fetch_stats.maybe_submit("blockmachine_shred_prefilter", STATS_CADENCE);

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
            m_forward_dropped.increment(1);
        }
    }
}
