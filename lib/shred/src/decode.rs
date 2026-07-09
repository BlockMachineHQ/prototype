use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, unbounded};
use solana_ledger::shred::layout;
use solana_streamer::packet::PacketBatch;

use crate::metrics::{
    DECODE_COMPLETED, DECODE_COMPLETION_DEPTH, DECODE_COMPLETION_DROPPED, DECODE_DUPLICATE,
    DECODE_HEARTBEAT, DECODE_IGNORED, DECODE_INSERTED, DECODE_PARSE_ERRORS, WINDOW_BYTES,
    WINDOW_COMPLETE_SLOTS, WINDOW_INCOMPLETE_SLOTS, WINDOW_PREFETCH_FAULTS, WINDOW_PROMOTIONS,
    WINDOW_RECOVERED, WINDOW_RESIDENT_BYTES, WINDOW_RESIDENT_SLOTS, WINDOW_SPAN_SLOTS,
};
use crate::window::{InsertResult, ShredWindow, SlotComplete};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);

pub struct ShredDecode {
    pub downstream: Receiver<SlotComplete>,
    pub downstream_tx: Sender<SlotComplete>,
    pub thread: JoinHandle<()>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
) -> ShredDecode {
    // Unbounded: a `SlotComplete` is 16 bytes and losing one is fatal under fork
    // choice (the feed would never harvest votes for or select that slot), so the
    // completion stream must never drop. The window itself is disk-capped, so this
    // queue can't grow the on-disk footprint; only tiny tuples buffer here.
    let (downstream_tx, downstream) = unbounded::<SlotComplete>();
    let thread_tx = downstream_tx.clone();
    let thread = Builder::new()
        .name("solBlockMShredDec".into())
        .spawn(move || run(inbox, window, thread_tx, exit))
        .expect("spawn shred decode");
    ShredDecode {
        downstream,
        downstream_tx,
        thread,
    }
}

fn run(
    inbox: Receiver<PacketBatch>,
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
            let complete = window.complete_slots_above_root();
            let span = window.span_slots();
            let resident_bytes = window.resident_bytes();
            let resident_slots = window.resident_slots();
            let promotions = window.promotions_total();
            let prefetch_faults = window.prefetch_faults_total();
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
            tracing::info!(
                window_bytes = disk_bytes,
                resident_bytes,
                resident_slots,
                incomplete_slots = incomplete,
                complete_slots = complete,
                span_slots = span,
                promotions,
                prefetch_faults,
                "shred window"
            );
            last_log = Instant::now();
        }

        let batch = match inbox.recv_timeout(RECV_TIMEOUT) {
            Ok(b) => b,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };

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
                    // Unbounded send: only errors once every receiver has dropped
                    // (process shutdown). Counted so the metric still surfaces a
                    // genuinely disconnected feed.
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
}
