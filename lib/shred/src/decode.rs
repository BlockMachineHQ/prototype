use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use bincode::Options as _;
use crossbeam_channel::{Receiver, Sender, bounded, select, unbounded};
use solana_ledger::shred::layout;
use solana_streamer::packet::PacketBatch;

use crate::metrics::{
    DECODE_COMPLETED, DECODE_COMPLETION_DEPTH, DECODE_COMPLETION_DROPPED, DECODE_DUPLICATE,
    DECODE_HEARTBEAT, DECODE_IGNORED, DECODE_INSERTED, DECODE_PARSE_ERRORS, REPAIR_COMPLETED,
    REPAIR_COMPLETION_DROPPED, REPAIR_INSERTED, REPAIR_WINDOW_ERRORS, WINDOW_BYTES,
    WINDOW_COMPLETE_SLOTS, WINDOW_INCOMPLETE_SLOTS, WINDOW_PENDING_PROMOTIONS,
    WINDOW_PREFETCH_FAULTS, WINDOW_PROMOTIONS, WINDOW_RECOVERED, WINDOW_RESIDENT_BYTES,
    WINDOW_RESIDENT_SLOTS, WINDOW_SIBLING_BYTES, WINDOW_SIBLING_COMPLETIONS, WINDOW_SIBLING_DROPS,
    WINDOW_SIBLING_PROMOTIONS, WINDOW_SIBLING_SHREDS, WINDOW_SIBLING_SLOTS, WINDOW_SPAN_SLOTS,
};
use crate::window::{
    DuplicateRepair, InsertResult, RepairVersion, ShredWindow, SlotComplete, WindowError,
};

/// Local channel envelope, never a Solana repair wire message. Preserve the
/// request generation until the single inserter checks it under the window lock.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct RepairPayload {
    pub version: Option<RepairVersion>,
    pub duplicate: Option<DuplicateRepair>,
    pub payload: Vec<u8>,
}

pub(crate) fn insert_repair_message(
    window: &ShredWindow,
    message: &[u8],
) -> Result<InsertResult, WindowError> {
    let repair: RepairPayload = bincode::options()
        .with_fixint_encoding()
        .with_limit(message.len() as u64)
        .reject_trailing_bytes()
        .deserialize(message)
        .map_err(|_| WindowError::InvalidShred("invalid local repair envelope"))?;
    if let Some(ticket) = repair.duplicate {
        window.insert_duplicate_repair_payload(&repair.payload, ticket)
    } else {
        window.insert_repair_response(&repair.payload, repair.version)
    }
}

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);
/// Zone-H promotions drained per decode-loop iteration. Small so one pass never
/// parks this thread on disk for long; the queue is lossless, so throughput
/// comes from iteration frequency (per batch / per 500 ms tick), not batch size.
const PROMOTE_PER_ITERATION: usize = 4;
/// Bound on the repair->decode verified-shred hand-off. Sized like the socket
/// EvictingSender (~1.2 KB/shred, ~80 MB worst-case): deep enough to absorb a
/// response flood between decode iterations, bounded so a flood sheds at the
/// channel (dropped shreds are re-requested after the repair cooldown) instead
/// of growing without bound.
const REPAIR_INSERT_CHANNEL_SIZE: usize = 64 * 1024;

pub struct ShredDecode {
    pub downstream: Receiver<SlotComplete>,
    /// Producer half of the repair->decode hand-off: repair sigverifies its
    /// responses and forwards the payloads here, making decode the SINGLE
    /// window inserter (repair response admission still takes the window mutex).
    /// Messages are serialized `RepairPayload` envelopes, not bare shreds.
    pub repair_insert_tx: Sender<Vec<u8>>,
    pub thread: JoinHandle<()>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
) -> ShredDecode {
    // Unbounded: a `SlotComplete` is 48 bytes and losing one is fatal under fork
    // choice (the feed would never harvest votes for or select that slot), so the
    // completion stream must never drop. The window itself is disk-capped, so this
    // queue can't grow the on-disk footprint; only tiny tuples buffer here.
    let (downstream_tx, downstream) = unbounded::<SlotComplete>();
    let (repair_insert_tx, repair_insert_rx) = bounded::<Vec<u8>>(REPAIR_INSERT_CHANNEL_SIZE);
    let thread = Builder::new()
        .name("solBlockMShredDec".into())
        .spawn(move || run(inbox, repair_insert_rx, window, downstream_tx, exit))
        .expect("spawn shred decode");
    ShredDecode {
        downstream,
        repair_insert_tx,
        thread,
    }
}

fn run(
    inbox: Receiver<PacketBatch>,
    repair_inbox: Receiver<Vec<u8>>,
    window: ShredWindow,
    downstream: Sender<SlotComplete>,
    exit: Arc<AtomicBool>,
) {
    // Resolve every metric handle ONCE here. The expensive part of the `metrics`
    // facade is handle resolution (a registry mutex + hashmap lookup in
    // bm-metrics); pushing to an already-resolved handle is a single uncontended
    // atomic. So we hoist the handles and push counters AT the event — no
    // accumulator struct, no reset, and a counter can never be "skipped" by the
    // recv-timeout `continue`. Each counter is written only by this thread, so
    // there is no cross-thread contention. Window-state gauges are sampled at a
    // top-of-loop cadence that ticks even when this stage is starved of batches
    // (during catch-up REPAIR fills the window directly, not decode).
    let hb = counter!(DECODE_HEARTBEAT);
    let m_inserted = counter!(DECODE_INSERTED);
    let m_completed = counter!(DECODE_COMPLETED);
    let m_ignored = counter!(DECODE_IGNORED);
    let m_parse_errors = counter!(DECODE_PARSE_ERRORS);
    let m_duplicate = counter!(DECODE_DUPLICATE);
    let m_completion_dropped = counter!(DECODE_COMPLETION_DROPPED);
    let g_completion_depth = gauge!(DECODE_COMPLETION_DEPTH);
    let g_window_bytes = gauge!(WINDOW_BYTES);
    let m_window_recovered = counter!(WINDOW_RECOVERED);
    let g_window_incomplete = gauge!(WINDOW_INCOMPLETE_SLOTS);
    let g_window_complete = gauge!(WINDOW_COMPLETE_SLOTS);
    let g_window_span = gauge!(WINDOW_SPAN_SLOTS);
    let g_window_resident_bytes = gauge!(WINDOW_RESIDENT_BYTES);
    let g_window_resident_slots = gauge!(WINDOW_RESIDENT_SLOTS);
    let m_window_promotions = counter!(WINDOW_PROMOTIONS);
    let m_window_prefetch_faults = counter!(WINDOW_PREFETCH_FAULTS);
    let m_sibling_slots = counter!(WINDOW_SIBLING_SLOTS);
    let m_sibling_shreds = counter!(WINDOW_SIBLING_SHREDS);
    let m_sibling_drops = counter!(WINDOW_SIBLING_DROPS);
    let m_sibling_completions = counter!(WINDOW_SIBLING_COMPLETIONS);
    let m_sibling_promotions = counter!(WINDOW_SIBLING_PROMOTIONS);
    let g_sibling_bytes = gauge!(WINDOW_SIBLING_BYTES);
    let g_window_pending_promotions = gauge!(WINDOW_PENDING_PROMOTIONS);
    let m_repair_inserted = counter!(REPAIR_INSERTED);
    let m_repair_completed = counter!(REPAIR_COMPLETED);
    let m_repair_window_errors = counter!(REPAIR_WINDOW_ERRORS);
    let m_repair_completion_dropped = counter!(REPAIR_COMPLETION_DROPPED);

    let mut last_log = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        hb.increment(1);

        // Sample window-state gauges every cadence from a guaranteed tick (runs
        // even with no batch — repair fills the window during catch-up while
        // decode is starved). The cumulative window totals use `absolute`.
        if last_log.elapsed() >= LOG_CADENCE {
            // Read each accessor once (one lock acquisition each) and feed both
            // the gauges and the log line from the locals — the log previously
            // re-locked the window mutex for every field.
            let disk_bytes = window.disk_bytes();
            let recovered = window.recovered_total();
            let incomplete = window.incomplete_slots();
            window.emit_lock_profiles();
            let complete = window.complete_slots_above_root();
            let span = window.span_slots();
            let resident_bytes = window.resident_bytes();
            let resident_slots = window.resident_slots();
            let promotions = window.promotions_total();
            let prefetch_faults = window.prefetch_faults_total();
            let siblings = window.sibling_stats();
            g_completion_depth.set(downstream.len() as f64);
            g_window_bytes.set(disk_bytes as f64);
            m_window_recovered.absolute(recovered);
            g_window_incomplete.set(incomplete as f64);
            g_window_complete.set(complete as f64);
            g_window_span.set(span as f64);
            g_window_resident_bytes.set(resident_bytes as f64);
            g_window_resident_slots.set(resident_slots as f64);
            m_window_promotions.absolute(promotions);
            m_window_prefetch_faults.absolute(prefetch_faults);
            m_sibling_slots.absolute(siblings.slots);
            m_sibling_shreds.absolute(siblings.shreds);
            m_sibling_drops.absolute(siblings.drops);
            m_sibling_completions.absolute(siblings.completions);
            m_sibling_promotions.absolute(siblings.promotions);
            g_sibling_bytes.set(siblings.bytes as f64);
            g_window_pending_promotions.set(window.pending_promotions() as f64);
            tracing::info!(
                window_bytes = disk_bytes,
                resident_bytes,
                resident_slots,
                incomplete_slots = incomplete,
                complete_slots = complete,
                span_slots = span,
                promotions,
                prefetch_faults,
                sibling_slots = siblings.slots,
                sibling_shreds = siblings.shreds,
                sibling_drops = siblings.drops,
                sibling_bytes = siblings.bytes,
                "shred window"
            );
            last_log = Instant::now();
        }

        // Single-inserter select: turbine batches (sigverify) and repair-verified
        // payloads both land here, so only this thread ever inserts into the
        // window — repair floods queue in their bounded channel instead of
        // contending the window mutex against the feed. Both receivers stay
        // connected for the stage's lifetime (ShredStage holds a sender clone),
        // so a disconnect means teardown.
        select! {
            recv(inbox) -> msg => {
                let Ok(batch) = msg else { break };
                for pkt in batch.iter() {
                    if pkt.meta().discard() {
                        continue;
                    }
                    let Some(payload) = layout::get_shred(pkt) else {
                        m_parse_errors.increment(1);
                        continue;
                    };

                    match window.insert_payload(payload) {
                        Ok(InsertResult::Ignored) => m_ignored.increment(1),
                        Ok(InsertResult::Duplicate) => m_duplicate.increment(1),
                        Ok(InsertResult::Inserted) => m_inserted.increment(1),
                        Ok(InsertResult::Completed(complete)) => {
                            m_inserted.increment(1);
                            m_completed.increment(1);
                            // Unbounded send: only errors once every receiver has
                            // dropped (process shutdown). Counted so the metric
                            // still surfaces a genuinely disconnected feed.
                            if downstream.send(complete).is_err() {
                                m_completion_dropped.increment(1);
                            }
                        }
                        Err(error) => {
                            m_parse_errors.increment(1);
                            tracing::debug!(%error, "shred window insert failed");
                        }
                    }
                }
            }
            recv(repair_inbox) -> msg => {
                let Ok(payload) = msg else { break };
                match insert_repair_message(&window, &payload) {
                    Ok(InsertResult::Inserted) => m_repair_inserted.increment(1),
                    Ok(InsertResult::Completed(complete)) => {
                        m_repair_inserted.increment(1);
                        m_repair_completed.increment(1);
                        if downstream.send(complete).is_err() {
                            m_repair_completion_dropped.increment(1);
                        }
                    }
                    Ok(InsertResult::Duplicate | InsertResult::Ignored) => {}
                    Err(WindowError::Io(error)) => {
                        m_repair_window_errors.increment(1);
                        tracing::warn!(%error, "repair shred disk insert failed");
                    }
                    Err(error) => {
                        m_repair_window_errors.increment(1);
                        tracing::debug!(%error, "repair shred insert failed");
                    }
                }
            }
            default(RECV_TIMEOUT) => {}
        }

        for complete in window.drain_completions() {
            m_completed.increment(1);
            if downstream.send(complete).is_err() {
                m_completion_dropped.increment(1);
            }
        }

        // Drain queued Zone-H promotions (disk→RAM prefetch) here — off the
        // feed's critical path (prune_below only queues candidates now). Cheap
        // when the queue is empty (one brief lock); active only in spill regimes.
        if let Err(error) = window.promote_pending(PROMOTE_PER_ITERATION) {
            tracing::warn!(%error, "zone-H promotion failed");
        }
    }
}
