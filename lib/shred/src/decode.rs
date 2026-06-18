use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use solana_ledger::shred::layout;
use solana_streamer::packet::PacketBatch;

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
    let (downstream_tx, downstream) = bounded::<SlotComplete>(8192);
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
                    let _ = downstream.try_send(complete);
                }
                Err(error) => {
                    stats.parse_errors += 1;
                    tracing::debug!(%error, "shred window insert failed");
                }
            }
        }

        if last_log.elapsed() >= LOG_CADENCE {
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
