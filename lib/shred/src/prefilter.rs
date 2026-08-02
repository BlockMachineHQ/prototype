use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError, bounded};
use solana_clock::Slot;
use solana_ledger::shred::layout;
use solana_streamer::packet::PacketBatch;
use solana_streamer::streamer::StreamerReceiveStats;

use crate::metrics::{
    INGEST_LIVE_TIP_SLOT, PREFILTER_DISCARDED, PREFILTER_DOWNSTREAM_DEPTH,
    PREFILTER_FORWARD_DROPPED, PREFILTER_HEARTBEAT, PREFILTER_PACKETS, PREFILTER_SLOT_ABOVE_WINDOW,
    RECEIVE_DROPPED, RECV_CHANNEL_DEPTH,
};
use crate::{ShredServiceError, ShredServiceExit};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);

/// bm-local shred discard gate.
///
/// agave 4.1 removed the public `should_discard_shred` free function: the logic
/// moved into a `Bank`-coupled `ShredFilterContext` and its structural getters
/// (`get_shred_variant`/`get_parent_offset`/`get_erasure_config`), the
/// `verify_shred_slots` helper, and even `ShredFetchStats`'s counter fields are
/// now `pub(super)`/`pub(crate)` — unreachable from a no-`Bank` crate like bm.
/// We therefore reproduce the subset agave applies that IS reachable through the
/// public `layout` API: the shred-version match (agave `layout::get_version`,
/// offset 77..79) and the `(root, max_slot]` slot window (agave's
/// `slot_out_of_range` / `verify_shred_slots` bounds, minus the code/data split
/// which needs the private variant getter). The deferred structural checks
/// (index bounds, FEC-set alignment, erasure config, parent offset) are non-hash
/// defense-in-depth. Sigverify rejects corrupt/unsigned shreds, but it does not
/// replace agave's structural checks for leader-signed inconsistencies (audit
/// §3.4): the window enforces agave's data/code index bounds and data `last_index`
/// guards, but still accepts conflicting coding erasure configs (parity backlog,
/// see docs/reports/2026-07-13-full-implementation-audit.md).
/// bm keeps its own
/// `PREFILTER_*` counters for
/// observability in place of the now-private `ShredFetchStats` fields.
fn should_discard_shred(data: &[u8], root: Slot, max_slot: Slot, shred_version: u16) -> bool {
    // Shred version must match our cluster (agave `layout::get_version`).
    match data.get(77..79).map(|b| u16::from_le_bytes([b[0], b[1]])) {
        Some(v) if v == shred_version => {}
        _ => return true,
    }
    // Slot must fall in the forward window (root, max_slot]. agave discards
    // `slot > max_slot` (out of range) and, per branch, `slot <= root`
    // (already-rooted); both bounds hold here without the variant split.
    match layout::get_slot(data) {
        Some(slot) => slot > max_slot || slot <= root,
        None => true,
    }
}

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
    inbox: Receiver<PacketBatch>,
    recv_stats: Arc<StreamerReceiveStats>,
    downstream: Sender<PacketBatch>,
    state: ShredFilterState,
}

/// Drain `inbox` (the receiver half of the TVU EvictingSender), run
/// `should_discard_shred` on every packet, mark losers via `Meta::set_discard`,
/// and forward the (possibly partially-marked) batch to `downstream`. Mirrors
/// agave's `ShredFetchStage::modify_packets` (`core/src/shred_fetch_stage.rs:63`).
///
/// We don't drop the entire batch when some packets fail — sigverify and
/// decoder downstream both honor `Meta::discard`, so per-packet marking lets
/// good shreds in the same recvmmsg burst keep flowing.
impl ShredPrefilter {
    pub fn new(
        inbox: Receiver<PacketBatch>,
        recv_stats: Arc<StreamerReceiveStats>,
        state: ShredFilterState,
    ) -> (Self, Receiver<PacketBatch>) {
        let (downstream, downstream_rx) = bounded::<PacketBatch>(8192);
        (
            Self {
                inbox,
                recv_stats,
                downstream,
                state,
            },
            downstream_rx,
        )
    }

    pub fn run(self, exit: &AtomicBool) -> Result<ShredServiceExit, ShredServiceError> {
        let Self {
            inbox,
            recv_stats,
            downstream,
            state,
        } = self;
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
                Err(RecvTimeoutError::Disconnected) if exit.load(Ordering::Acquire) => {
                    return Ok(ShredServiceExit::Shutdown);
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(ShredServiceError::InputDisconnected);
                }
            };

            let (root, max_slot, shred_version) = state.snapshot();
            // Keep root < max_slot: the discard gate treats the window as
            // (root, max_slot]. Guard in case a caller pokes set_max_slot backwards.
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
                let data = pkt.as_ref().data(..);
                if let Some(data) = data {
                    let version = data.get(77..79).map(|b| u16::from_le_bytes([b[0], b[1]]));
                    if version == Some(shred_version)
                        && let Some(slot) = layout::get_slot(data)
                    {
                        max_seen_slot = max_seen_slot.max(slot);
                        if slot > max_slot {
                            m_above_window.increment(1);
                        }
                    }
                }
                let discard =
                    data.is_none_or(|d| should_discard_shred(d, root, max_slot, shred_version));
                if discard {
                    m_discarded.increment(1);
                    pkt.meta_mut().set_discard(true);
                } else {
                    batch_kept += 1;
                }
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
}
