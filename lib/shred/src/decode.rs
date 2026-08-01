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
    DECODE_COMPLETED, DECODE_COMPLETION_DEPTH, DECODE_COMPLETION_DISCONNECTED,
    DECODE_COMPLETION_DROPPED, DECODE_DUPLICATE, DECODE_HEARTBEAT, DECODE_IGNORED, DECODE_INSERTED,
    DECODE_PARSE_ERRORS, REPAIR_COMPLETED, REPAIR_COMPLETION_DISCONNECTED,
    REPAIR_COMPLETION_DROPPED, REPAIR_DECODE_DISCONNECTED, REPAIR_INSERTED, REPAIR_WINDOW_ERRORS,
    WINDOW_BYTES, WINDOW_COMPLETE_SLOTS, WINDOW_INCOMPLETE_SLOTS, WINDOW_PENDING_PROMOTIONS,
    WINDOW_PREFETCH_FAULTS, WINDOW_PROMOTIONS, WINDOW_RECOVERED, WINDOW_RESIDENT_BYTES,
    WINDOW_RESIDENT_SLOTS, WINDOW_SPAN_SLOTS,
};
use crate::window::{InsertResult, ShredWindow, WindowError};
use crate::{ShredServiceError, ShredServiceExit};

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
    pub downstream: Receiver<()>,
    /// Producer half of the repair->decode hand-off: repair sigverifies its
    /// responses and forwards the payloads here, making decode the SINGLE
    /// window inserter (repair no longer contends the window mutex per shred).
    pub repair_insert_tx: Sender<Vec<u8>>,
    pub thread: JoinHandle<Result<ShredServiceExit, ShredServiceError>>,
}

pub fn spawn(
    inbox: Receiver<PacketBatch>,
    window: ShredWindow,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
) -> ShredDecode {
    // Coalescing wakeup only. Selection rescans the authoritative identity
    // window on every wake and every 100 ms timeout, so losing an edge-triggered
    // notification cannot strand a complete version.
    let (downstream_tx, downstream) = bounded::<()>(1);
    let (repair_insert_tx, repair_insert_rx) = bounded::<Vec<u8>>(REPAIR_INSERT_CHANNEL_SIZE);
    let thread = Builder::new()
        .name("solBlockMShredDec".into())
        .spawn(move || run(inbox, repair_insert_rx, window, downstream_tx, exit, fatal))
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
    downstream: Sender<()>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
) -> Result<ShredServiceExit, ShredServiceError> {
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
    let m_completion_disconnected_live =
        counter!(DECODE_COMPLETION_DISCONNECTED, "outcome" => "live");
    let m_completion_disconnected_shutdown =
        counter!(DECODE_COMPLETION_DISCONNECTED, "outcome" => "shutdown");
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
    let g_window_pending_promotions = gauge!(WINDOW_PENDING_PROMOTIONS);
    let m_repair_inserted = counter!(REPAIR_INSERTED);
    let m_repair_completed = counter!(REPAIR_COMPLETED);
    let m_repair_window_errors = counter!(REPAIR_WINDOW_ERRORS);
    let m_repair_completion_dropped = counter!(REPAIR_COMPLETION_DROPPED);
    let m_repair_completion_disconnected_live =
        counter!(REPAIR_COMPLETION_DISCONNECTED, "outcome" => "live");
    let m_repair_completion_disconnected_shutdown =
        counter!(REPAIR_COMPLETION_DISCONNECTED, "outcome" => "shutdown");
    let m_repair_decode_disconnected_live =
        counter!(REPAIR_DECODE_DISCONNECTED, "side" => "consumer", "outcome" => "live");
    let m_repair_decode_disconnected_shutdown =
        counter!(REPAIR_DECODE_DISCONNECTED, "side" => "consumer", "outcome" => "shutdown");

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
                let batch = match msg {
                    Ok(batch) => batch,
                    Err(_) if exit.load(Ordering::Acquire) => return Ok(ShredServiceExit::Shutdown),
                    Err(_) => return Err(ShredServiceError::InputDisconnected),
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
                            let _ = complete;
                            if !notify_readiness(
                                &downstream,
                                &exit,
                                &fatal,
                                &m_completion_dropped,
                                &m_completion_disconnected_live,
                                &m_completion_disconnected_shutdown,
                            ) {
                                if exit.load(Ordering::Acquire) {
                                    return Ok(ShredServiceExit::Shutdown);
                                }
                            return Err(ShredServiceError::OutputDisconnected);
                            }
                        }
                        Err(error) => {
                            if mark_fatal_insert(&error, &exit, &fatal) {
                                tracing::error!(%error, "shred recording cannot recover; shutting down");
                                return Err(ShredServiceError::FatalInsert(error.to_string()));
                            }
                            m_parse_errors.increment(1);
                            tracing::debug!(%error, "shred window insert failed");
                        }
                    }
                }
            }
            recv(repair_inbox) -> msg => {
                let payload = match msg {
                    Ok(payload) => payload,
                    Err(_) if exit.load(Ordering::Acquire) => {
                        m_repair_decode_disconnected_shutdown.increment(1);
                        return Ok(ShredServiceExit::Shutdown);
                    }
                    Err(_) => {
                        m_repair_decode_disconnected_live.increment(1);
                        return Err(ShredServiceError::RepairInputDisconnected);
                    }
                };
                match window.insert_payload(&payload) {
                    Ok(InsertResult::Inserted) => m_repair_inserted.increment(1),
                    Ok(InsertResult::Completed(complete)) => {
                        m_repair_inserted.increment(1);
                        m_repair_completed.increment(1);
                        let _ = complete;
                        if !notify_readiness(
                            &downstream,
                            &exit,
                            &fatal,
                            &m_repair_completion_dropped,
                            &m_repair_completion_disconnected_live,
                            &m_repair_completion_disconnected_shutdown,
                        ) {
                            if exit.load(Ordering::Acquire) {
                                return Ok(ShredServiceExit::Shutdown);
                            }
                                return Err(ShredServiceError::OutputDisconnected);
                        }
                    }
                    Ok(InsertResult::Duplicate | InsertResult::Ignored) => {}
                    Err(error) => {
                        m_repair_window_errors.increment(1);
                        if mark_fatal_insert(&error, &exit, &fatal) {
                            tracing::error!(%error, "repair shred recording cannot recover; shutting down");
                            return Err(ShredServiceError::FatalInsert(error.to_string()));
                        } else {
                            tracing::debug!(%error, "repair shred insert failed");
                        }
                    }
                }
            }
            default(RECV_TIMEOUT) => {}
        }

        // Drain queued Zone-H promotions (disk→RAM prefetch) here — off the
        // feed's critical path (prune_below only queues candidates now). Cheap
        // when the queue is empty (one brief lock); active only in spill regimes.
        if let Err(error) = window.promote_pending(PROMOTE_PER_ITERATION) {
            tracing::warn!(%error, "zone-H promotion failed");
        }
    }
    Ok(ShredServiceExit::Shutdown)
}

fn notify_readiness(
    downstream: &Sender<()>,
    exit: &AtomicBool,
    fatal: &AtomicBool,
    coalesced: &::metrics::Counter,
    disconnected_live: &::metrics::Counter,
    disconnected_shutdown: &::metrics::Counter,
) -> bool {
    match downstream.try_send(()) {
        Ok(()) => true,
        Err(TrySendError::Full(())) => {
            coalesced.increment(1);
            true
        }
        Err(TrySendError::Disconnected(())) => {
            if exit.load(Ordering::Acquire) {
                disconnected_shutdown.increment(1);
            } else {
                disconnected_live.increment(1);
                tracing::error!("selection readiness receiver disconnected while live");
                fatal.store(true, Ordering::Release);
                exit.store(true, Ordering::Release);
            }
            false
        }
    }
}

fn is_fatal_insert_error(error: &WindowError) -> bool {
    matches!(error, WindowError::Io(_))
        || matches!(error, WindowError::Identity(error) if error.requires_fatal_insert_shutdown())
}

fn mark_fatal_insert(error: &WindowError, exit: &AtomicBool, fatal: &AtomicBool) -> bool {
    if !is_fatal_insert_error(error) {
        return false;
    }
    fatal.store(true, Ordering::Release);
    exit.store(true, Ordering::Release);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::IdentityError;
    use ::metrics::counter;

    #[test]
    fn identity_io_and_exhausted_spill_budget_are_fatal() {
        for error in [
            WindowError::Identity(IdentityError::Io(std::io::Error::other("ENOSPC"))),
            WindowError::Identity(IdentityError::SpillBudget {
                requested: 1,
                live: 10,
                limit: 10,
            }),
        ] {
            let exit = AtomicBool::new(false);
            let fatal = AtomicBool::new(false);
            assert!(mark_fatal_insert(&error, &exit, &fatal));
            assert!(exit.load(Ordering::Acquire));
            assert!(fatal.load(Ordering::Acquire));
        }
    }

    #[test]
    fn readiness_full_coalesces_but_disconnect_is_fatal_while_live() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            let (tx, rx) = bounded(1);
            tx.send(()).unwrap();
            let exit = AtomicBool::new(false);
            let fatal = AtomicBool::new(false);
            let coalesced = counter!(DECODE_COMPLETION_DROPPED);
            let disconnected_live = counter!(DECODE_COMPLETION_DISCONNECTED, "outcome" => "live");
            let disconnected_shutdown =
                counter!(DECODE_COMPLETION_DISCONNECTED, "outcome" => "shutdown");
            assert!(notify_readiness(
                &tx,
                &exit,
                &fatal,
                &coalesced,
                &disconnected_live,
                &disconnected_shutdown,
            ));
            assert!(!exit.load(Ordering::Acquire));
            assert!(!fatal.load(Ordering::Acquire));

            drop(rx);
            assert!(!notify_readiness(
                &tx,
                &exit,
                &fatal,
                &coalesced,
                &disconnected_live,
                &disconnected_shutdown,
            ));
            assert!(exit.load(Ordering::Acquire));
            assert!(fatal.load(Ordering::Acquire));
        });
        let rendered = collector.render();
        assert!(
            rendered.contains("\nbm_decode_completion_dropped_total 1\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("bm_decode_completion_disconnected_total{outcome=\"live\"} 1"),
            "{rendered}"
        );
        assert!(
            rendered.contains("bm_decode_completion_disconnected_total{outcome=\"shutdown\"} 0"),
            "{rendered}"
        );
    }
}
