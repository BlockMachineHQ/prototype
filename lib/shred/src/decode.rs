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
    WINDOW_CAP_EVICTED, WINDOW_CAP_OVERAGE_BYTES, WINDOW_COMPLETE_SLOTS, WINDOW_INCOMPLETE_SLOTS,
    WINDOW_RECOVERED, WINDOW_SPAN_SLOTS,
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

#[derive(Default)]
struct DecoderStats {
    inserted: u64,
    completed: u64,
    ignored: u64,
    parse_errors: u64,
    duplicate_shreds: u64,
    completion_dropped: u64,
}

fn run(
    inbox: Receiver<PacketBatch>,
    window: ShredWindow,
    downstream: Sender<SlotComplete>,
    exit: Arc<AtomicBool>,
) {
    let mut stats = DecoderStats::default();
    let mut last_log = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        counter!(DECODE_HEARTBEAT).increment(1);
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
                stats.parse_errors += 1;
                continue;
            };

            match window.insert_payload(payload) {
                Ok(InsertResult::Ignored) => stats.ignored += 1,
                Ok(InsertResult::Duplicate) => stats.duplicate_shreds += 1,
                Ok(InsertResult::Inserted) => stats.inserted += 1,
                Ok(InsertResult::Completed(complete)) => {
                    stats.inserted += 1;
                    stats.completed += 1;
                    // Unbounded send: only errors once every receiver has dropped
                    // (process shutdown). Counted so the metric still surfaces a
                    // genuinely disconnected feed.
                    if downstream.send(complete).is_err() {
                        stats.completion_dropped += 1;
                    }
                }
                Err(error) => {
                    stats.parse_errors += 1;
                    tracing::debug!(%error, "shred window insert failed");
                }
            }
        }

        if last_log.elapsed() >= LOG_CADENCE {
            counter!(DECODE_INSERTED).increment(stats.inserted);
            counter!(DECODE_COMPLETED).increment(stats.completed);
            counter!(DECODE_IGNORED).increment(stats.ignored);
            counter!(DECODE_PARSE_ERRORS).increment(stats.parse_errors);
            counter!(DECODE_DUPLICATE).increment(stats.duplicate_shreds);
            counter!(DECODE_COMPLETION_DROPPED).increment(stats.completion_dropped);
            gauge!(DECODE_COMPLETION_DEPTH).set(downstream.len() as f64);
            // Disk-window family — sampled here (decode holds the window) so the
            // per-shred hot path stays emit-free.
            gauge!(WINDOW_BYTES).set(window.disk_bytes() as f64);
            counter!(WINDOW_RECOVERED).absolute(window.recovered_total());
            counter!(WINDOW_CAP_EVICTED).absolute(window.cap_evicted_total());
            gauge!(WINDOW_CAP_OVERAGE_BYTES).set(window.cap_overage_bytes() as f64);
            gauge!(WINDOW_INCOMPLETE_SLOTS).set(window.incomplete_slots() as f64);
            gauge!(WINDOW_COMPLETE_SLOTS).set(window.complete_slots_above_root() as f64);
            gauge!(WINDOW_SPAN_SLOTS).set(window.span_slots() as f64);
            tracing::info!(
                inserted = stats.inserted,
                completed = stats.completed,
                ignored = stats.ignored,
                parse_errors = stats.parse_errors,
                duplicate_shreds = stats.duplicate_shreds,
                "shred disk window"
            );
            stats = DecoderStats::default();
            last_log = Instant::now();
        }
    }
}
