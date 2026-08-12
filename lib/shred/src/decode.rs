use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use crossbeam_channel::{Receiver, Sender, TrySendError, bounded, select};
use solana_ledger::shred::layout;
use solana_streamer::packet::PacketBatch;

use crate::metrics::{
    DECODE_COMPLETED, DECODE_DUPLICATE, DECODE_HEARTBEAT, DECODE_IGNORED, DECODE_INSERTED,
    DECODE_PARSE_ERRORS, REPAIR_COMPLETED, REPAIR_INSERTED, REPAIR_INVALIDATED,
    REPAIR_WINDOW_ERRORS, WINDOW_CAPACITY_DROPPED, WINDOW_COMPLETE_SLOTS, WINDOW_CONFLICTED_SLOTS,
    WINDOW_CONFLICTS, WINDOW_DECODE_WORKSPACE_RESERVED_BYTES, WINDOW_EVICTED, WINDOW_FEC_BYTES,
    WINDOW_FEC_SETS, WINDOW_INCOMPLETE_SLOTS, WINDOW_MEMORY_BYTES, WINDOW_MEMORY_LIMIT_BYTES,
    WINDOW_METADATA_BYTES, WINDOW_PAYLOAD_BYTES, WINDOW_READINESS_REVISION,
    WINDOW_READY_CANDIDATES, WINDOW_RECOVERED, WINDOW_RECOVERY_RESERVED_BYTES, WINDOW_SHREDS,
    WINDOW_SLOTS, WINDOW_SPAN_SLOTS, WINDOW_STALE_TOKEN, WINDOW_STRUCTURAL_REJECTED,
    WINDOW_WAKEUP_COALESCED,
};
use crate::{
    RepairInsert,
    window::{EvictionCause, InsertResult, ShredWindow, WindowError, WindowWake},
};

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(5);
const REPAIR_DRAIN_BURST: usize = 256;

struct RepairMetrics {
    inserted: ::metrics::Counter,
    completed: ::metrics::Counter,
    capacity_dropped: ::metrics::Counter,
    window_errors: ::metrics::Counter,
    stale: ::metrics::Counter,
    conflicts: ::metrics::Counter,
    structural: ::metrics::Counter,
    wakeup_coalesced: ::metrics::Counter,
}

pub struct ShredDecode {
    pub downstream: Receiver<WindowWake>,
    /// Producer half of the repair->decode hand-off: repair sigverifies its
    /// responses and forwards the payloads here, making decode the SINGLE
    /// window inserter (repair no longer contends the window mutex per shred).
    pub repair_insert_tx: Sender<RepairInsert>,
    pub thread: JoinHandle<()>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
) -> ShredDecode {
    // Readiness lives in ShredWindow. This capacity-1 channel only wakes consumers;
    // a full channel coalesces revisions without losing authoritative truth.
    let (downstream_tx, downstream) = bounded::<WindowWake>(1);
    let (repair_insert_tx, repair_insert_rx) =
        bounded::<RepairInsert>(window.repair_channel_shreds());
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
    repair_inbox: Receiver<RepairInsert>,
    window: ShredWindow,
    downstream: Sender<WindowWake>,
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
    let m_wakeup_coalesced = counter!(WINDOW_WAKEUP_COALESCED);
    let m_stale_token = counter!(WINDOW_STALE_TOKEN);
    let g_ready_candidates = gauge!(WINDOW_READY_CANDIDATES);
    let g_readiness_revision = gauge!(WINDOW_READINESS_REVISION);
    let g_memory = gauge!(WINDOW_MEMORY_BYTES);
    let g_memory_limit = gauge!(WINDOW_MEMORY_LIMIT_BYTES);
    let g_payload = gauge!(WINDOW_PAYLOAD_BYTES);
    let g_fec_bytes = gauge!(WINDOW_FEC_BYTES);
    let g_metadata = gauge!(WINDOW_METADATA_BYTES);
    let g_recovery_reserved = gauge!(WINDOW_RECOVERY_RESERVED_BYTES);
    let g_decode_workspace_reserved = gauge!(WINDOW_DECODE_WORKSPACE_RESERVED_BYTES);
    let g_slots = gauge!(WINDOW_SLOTS);
    let g_fec_sets = gauge!(WINDOW_FEC_SETS);
    let g_shreds = gauge!(WINDOW_SHREDS);
    let g_conflicts = gauge!(WINDOW_CONFLICTED_SLOTS);
    let m_evicted = [
        (
            EvictionCause::Memory,
            counter!(WINDOW_EVICTED, "unit" => "slot", "cause" => "memory"),
        ),
        (
            EvictionCause::SlotLimit,
            counter!(WINDOW_EVICTED, "unit" => "slot", "cause" => "slots"),
        ),
        (
            EvictionCause::FecSetLimit,
            counter!(WINDOW_EVICTED, "unit" => "slot", "cause" => "fec_sets"),
        ),
        (
            EvictionCause::ShredLimit,
            counter!(WINDOW_EVICTED, "unit" => "slot", "cause" => "shreds"),
        ),
        (
            EvictionCause::ConflictLimit,
            counter!(WINDOW_EVICTED, "unit" => "slot", "cause" => "conflicts"),
        ),
    ];
    let m_push_capacity_dropped = counter!(WINDOW_CAPACITY_DROPPED, "source" => "push");
    let m_repair_capacity_dropped = counter!(WINDOW_CAPACITY_DROPPED, "source" => "repair");
    let m_conflicts = counter!(WINDOW_CONFLICTS, "reason" => "candidate");
    let m_structural = counter!(WINDOW_STRUCTURAL_REJECTED, "reason" => "validation");
    let m_window_recovered = counter!(WINDOW_RECOVERED);
    let g_window_incomplete = gauge!(WINDOW_INCOMPLETE_SLOTS);
    let g_window_complete = gauge!(WINDOW_COMPLETE_SLOTS);
    let g_window_span = gauge!(WINDOW_SPAN_SLOTS);
    let repair_metrics = RepairMetrics {
        inserted: counter!(REPAIR_INSERTED),
        completed: counter!(REPAIR_COMPLETED),
        capacity_dropped: m_repair_capacity_dropped.clone(),
        window_errors: counter!(REPAIR_WINDOW_ERRORS),
        stale: counter!(REPAIR_INVALIDATED, "cause" => "stale_response"),
        conflicts: m_conflicts.clone(),
        structural: m_structural.clone(),
        wakeup_coalesced: m_wakeup_coalesced.clone(),
    };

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
            let memory = window.memory_bytes();
            let recovered = window.recovered_total();
            let incomplete = window.incomplete_slots();
            let complete = window.complete_slots_above_root();
            let span = window.span_slots();
            g_memory.set(memory as f64);
            g_memory_limit.set(window.memory_limit_bytes() as f64);
            g_payload.set(window.payload_bytes() as f64);
            g_fec_bytes.set(window.fec_bytes() as f64);
            g_metadata.set(window.metadata_bytes_estimate() as f64);
            g_recovery_reserved.set(window.recovery_reserved_bytes() as f64);
            g_decode_workspace_reserved.set(window.decode_workspace_reserved_bytes() as f64);
            g_slots.set(window.slot_count() as f64);
            g_fec_sets.set(window.fec_set_count() as f64);
            g_shreds.set(window.shred_count() as f64);
            g_conflicts.set(window.conflict_count() as f64);
            for (cause, metric) in &m_evicted {
                metric.absolute(window.evicted_total_for(*cause));
            }
            m_window_recovered.absolute(recovered);
            g_window_incomplete.set(incomplete as f64);
            g_window_complete.set(complete as f64);
            g_window_span.set(span as f64);
            m_stale_token.absolute(window.stale_tokens_total());
            g_ready_candidates.set(complete as f64);
            g_readiness_revision.set(window.readiness_revision() as f64);
            tracing::info!(
                memory_bytes = memory,
                memory_limit_bytes = window.memory_limit_bytes(),
                payload_bytes = window.payload_bytes(),
                fec_bytes = window.fec_bytes(),
                slots = window.slot_count(),
                fec_sets = window.fec_set_count(),
                shreds = window.shred_count(),
                incomplete_slots = incomplete,
                complete_slots = complete,
                span_slots = span,
                evicted = window.evicted_total(),
                capacity_dropped = window.capacity_dropped_total(),
                "RAM-only shred window"
            );
            last_log = Instant::now();
        }

        // Frontier repair must not be starved by a continuous stream of turbine
        // batches. Drain a bounded burst before returning to mixed selection;
        // the bound keeps live ingest responsive and preserves one cache writer.
        for _ in 0..REPAIR_DRAIN_BURST {
            let Ok(repair) = repair_inbox.try_recv() else {
                break;
            };
            insert_repair(&window, &downstream, repair, &repair_metrics);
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

                    let revision = window.readiness_revision();
                    match window.insert_payload(payload) {
                        Ok(InsertResult::Ignored) => m_ignored.increment(1),
                        Ok(InsertResult::Duplicate) => m_duplicate.increment(1),
                        Ok(InsertResult::Inserted) => m_inserted.increment(1),
                        Ok(InsertResult::Ready(_)) => {
                            m_inserted.increment(1);
                            m_completed.increment(1);
                        }
                        Ok(InsertResult::Evicted { ready, .. }) => {
                            m_inserted.increment(1);
                            if ready.is_some() {
                                m_completed.increment(1);
                            }
                        }
                        Ok(InsertResult::CapacityDropped) => m_push_capacity_dropped.increment(1),
                        Err(WindowError::AmbiguousSlot { .. }) => {
                            m_conflicts.increment(1);
                            m_parse_errors.increment(1);
                        }
                        Err(error) => {
                            m_structural.increment(1);
                            m_parse_errors.increment(1);
                            tracing::debug!(%error, "shred window insert failed");
                        }
                    }
                    if window.readiness_revision() != revision {
                        send_wake(&downstream, &window, &m_wakeup_coalesced);
                    }
                }
            }
            recv(repair_inbox) -> msg => {
                let Ok(repair) = msg else { break };
                insert_repair(&window, &downstream, repair, &repair_metrics);
            }
            default(RECV_TIMEOUT) => {}
        }
    }
}

fn insert_repair(
    window: &ShredWindow,
    downstream: &Sender<WindowWake>,
    repair: RepairInsert,
    metrics: &RepairMetrics,
) {
    let Some(expected_generation) = repair.expected_generation else {
        metrics.stale.increment(1);
        return;
    };
    let revision = window.readiness_revision();
    match window.insert_repair_payload(&repair.payload, expected_generation) {
        Ok(InsertResult::Inserted) => metrics.inserted.increment(1),
        Ok(InsertResult::Ready(_)) => {
            metrics.inserted.increment(1);
            metrics.completed.increment(1);
        }
        Ok(InsertResult::Evicted { ready, .. }) => {
            metrics.inserted.increment(1);
            if ready.is_some() {
                metrics.completed.increment(1);
            }
        }
        Ok(InsertResult::CapacityDropped) => metrics.capacity_dropped.increment(1),
        Ok(InsertResult::Duplicate | InsertResult::Ignored) => {}
        Err(WindowError::StaleRepairGeneration { .. }) => metrics.stale.increment(1),
        Err(WindowError::AmbiguousSlot { .. }) => {
            metrics.conflicts.increment(1);
            metrics.window_errors.increment(1);
        }
        Err(error) => {
            metrics.structural.increment(1);
            metrics.window_errors.increment(1);
            tracing::debug!(%error, "repair shred insert failed");
        }
    }
    if window.readiness_revision() != revision {
        send_wake(downstream, window, &metrics.wakeup_coalesced);
    }
}

fn send_wake(
    downstream: &Sender<WindowWake>,
    window: &ShredWindow,
    coalesced: &::metrics::Counter,
) {
    let wake = WindowWake {
        revision: window.readiness_revision(),
    };
    if matches!(downstream.try_send(wake), Err(TrySendError::Full(_))) {
        coalesced.increment(1);
    }
}
