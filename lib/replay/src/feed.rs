use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use bm_shred::{ShredFilterState, ShredWindow, SlotComplete};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_clock::Slot;
use solana_entry::entry::{self, Entry, EntryType};
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_transaction::sanitized::{MessageHash, SanitizedTransaction};
use thiserror::Error;

use crate::alt::StoreAddressLoader;
use crate::driver::ReplayDriver;
use crate::overlay::OverlayError;

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(10);
const MAX_BUFFERED_SLOTS: usize = 512;
const REPLAY_VERIFY_THREADS: usize = 4;

#[derive(Debug, Error)]
enum ReplayFeedError {
    #[error("completed slot {slot} missing from shred window")]
    MissingCompletedSlot { slot: Slot },
    #[error(transparent)]
    Transaction(#[from] solana_transaction_error::TransactionError),
    #[error(transparent)]
    Overlay(#[from] OverlayError),
    #[error(transparent)]
    Window(#[from] bm_shred::WindowError),
}

struct FeedStats {
    completed_slots_seen: u64,
    stale_sets: u64,
    slots_replayed: u64,
    slots_skipped: u64,
    entries_replayed: u64,
    transactions_replayed: u64,
    buffered_slots_dropped: u64,
    last_log: Instant,
}

impl Default for FeedStats {
    fn default() -> Self {
        Self {
            completed_slots_seen: 0,
            stale_sets: 0,
            slots_replayed: 0,
            slots_skipped: 0,
            entries_replayed: 0,
            transactions_replayed: 0,
            buffered_slots_dropped: 0,
            last_log: Instant::now(),
        }
    }
}

pub fn spawn_feed(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmReplayFeed".into())
        .spawn(move || run(rx, window, driver, filter, exit))
        .expect("spawn replay feed")
}

fn run(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    exit: Arc<AtomicBool>,
) {
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPLAY_VERIFY_THREADS)
        .thread_name(|i| format!("bmReplayVerify{i:02}"))
        .build()
        .expect("build replay verification thread pool");
    let mut slots: BTreeMap<Slot, Slot> = BTreeMap::new();
    let mut stats = FeedStats::default();

    while !exit.load(Ordering::Relaxed) {
        match rx.recv_timeout(RECV_TIMEOUT) {
            Ok(complete) => {
                stats.completed_slots_seen += 1;
                if complete.slot <= driver.current_slot() {
                    stats.stale_sets += 1;
                    continue;
                }

                let slot = complete.slot;
                if let Some(parent_slot) = slots.get(&slot) {
                    if *parent_slot != complete.parent_slot {
                        tracing::error!(
                            slot,
                            first = *parent_slot,
                            second = complete.parent_slot,
                            "replay feed failed"
                        );
                        exit.store(true, Ordering::Relaxed);
                        break;
                    }
                } else {
                    slots.insert(slot, complete.parent_slot);
                }

                trim_slots(&mut slots, driver.current_slot(), &mut stats);
                if let Err(error) =
                    replay_ready_slots(&mut slots, &window, &driver, &filter, &pool, &mut stats)
                {
                    tracing::error!(%error, "replay feed failed");
                    exit.store(true, Ordering::Relaxed);
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        maybe_log(&mut stats, &slots, driver.current_slot());
    }
}

fn replay_ready_slots(
    slots: &mut BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    filter: &ShredFilterState,
    pool: &ThreadPool,
    stats: &mut FeedStats,
) -> Result<(), ReplayFeedError> {
    loop {
        let parent = driver.current_slot();
        let mut ready_slot = None;
        for (&slot, &parent_slot) in slots.iter() {
            if parent_slot == parent {
                ready_slot = Some(slot);
                break;
            }
        }
        let Some(slot) = ready_slot else {
            return Ok(());
        };

        slots.remove(&slot).expect("ready slot exists");
        let (_, entries) = window
            .take_slot(slot)?
            .ok_or(ReplayFeedError::MissingCompletedSlot { slot })?;
        // A transaction-level failure (an unresolvable address lookup table,
        // execution divergence from a not-yet-faithful replay environment) must
        // not tear down the whole pipeline. Log + skip the slot and keep going:
        // replay state diverges from here, but ingest/repair/decode stay alive so
        // we can see how far we get and what else breaks. Structural errors
        // (window/overlay/flush) below still propagate as fatal.
        //
        // A *panic* inside the SVM gets the same treatment — e.g. the bpf-loader's
        // builtin-to-core-BPF migration path (lib.rs:304) tripping over our
        // all-features-enabled / stale-sysvar environment unwinds rather than
        // returning Err, and would otherwise kill this thread and freeze replay
        // (root stops advancing → repair starves). catch_unwind is safe here: the
        // overlay locks are acquired/released per call (never held across execute),
        // and commit_results never runs on a panicking tx, so the driver stays
        // usable for the next slot.
        let replayed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            replay_slot(slot, parent, entries, driver, pool, stats)
        }));
        match replayed {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(slot, %error, "slot replay failed; skipping (replay state diverges)");
                stats.slots_skipped += 1;
            }
            Err(_) => {
                tracing::warn!(slot, "slot replay panicked; skipping (replay state diverges)");
                stats.slots_skipped += 1;
            }
        }
        driver.set_slot(slot);
        driver.store.check_flush_error()?;
        filter.set_root(slot);
        filter.set_max_slot(slot.saturating_add(1024));
        window.prune_below(slot)?;
    }
}

fn replay_slot(
    slot: Slot,
    parent_slot: Slot,
    entries: Vec<Entry>,
    driver: &ReplayDriver,
    pool: &ThreadPool,
    stats: &mut FeedStats,
) -> Result<(), ReplayFeedError> {
    let entry_count = entries.len() as u64;
    let tx_count = entries
        .iter()
        .map(|entry| entry.transactions.len() as u64)
        .sum::<u64>();
    // The slot's blockhash is its final entry hash. Synthesize the per-slot
    // sysvars (Clock/SlotHashes) for this slot BEFORE executing it, then record
    // its blockhash for the next child — recorded even if execution below fails,
    // so a skipped slot still contributes its slot number to SlotHashes.
    let block_hash = entries.last().map(|entry| entry.hash);
    driver.prepare_slot(slot, parent_slot)?;
    if let Some(hash) = block_hash {
        driver.record_block(slot, hash);
    }

    for entry in entries {
        if entry.transactions.is_empty() {
            continue;
        }
        let blockhash = entry.hash;
        let txs = sanitize_and_verify_entry(entry, driver, pool)?;
        driver.execute(slot, &txs, blockhash)?;
    }

    stats.slots_replayed += 1;
    stats.entries_replayed += entry_count;
    stats.transactions_replayed += tx_count;
    tracing::info!(
        slot,
        entries = entry_count,
        transactions = tx_count,
        "slot replayed"
    );
    Ok(())
}

fn sanitize_and_verify_entry(
    entry: Entry,
    driver: &ReplayDriver,
    pool: &ThreadPool,
) -> Result<Vec<SanitizedTransaction>, ReplayFeedError> {
    let num_txs = entry.transactions.len();
    let address_loader = StoreAddressLoader::new(driver.store.clone());
    let reserved_account_keys = HashSet::<Pubkey>::new();
    let validated = entry::validate_and_hash_transactions(
        vec![entry],
        num_txs,
        pool,
        |versioned_tx, _serialized_message| {
            RuntimeTransaction::<SanitizedTransaction>::try_create(
                versioned_tx,
                MessageHash::Compute,
                None,
                address_loader.clone(),
                &reserved_account_keys,
                true,
                true,
            )
        },
    )?;

    validated.unverified_signatures.verify()?;

    let mut sanitized = Vec::with_capacity(num_txs);
    for entry in validated.entries {
        match entry {
            EntryType::Transactions(transactions) => {
                sanitized.extend(
                    transactions
                        .into_iter()
                        .map(RuntimeTransaction::into_inner_transaction),
                );
            }
            EntryType::Tick(_hash) => {}
        }
    }
    Ok(sanitized)
}

fn trim_slots(slots: &mut BTreeMap<Slot, Slot>, current_slot: Slot, stats: &mut FeedStats) {
    slots.retain(|slot, _| *slot > current_slot);
    while slots.len() > MAX_BUFFERED_SLOTS {
        slots.pop_first();
        stats.buffered_slots_dropped += 1;
    }
}

fn maybe_log(stats: &mut FeedStats, slots: &BTreeMap<Slot, Slot>, current_slot: Slot) {
    if stats.last_log.elapsed() < LOG_CADENCE {
        return;
    }

    let next_replayable = slots
        .iter()
        .find_map(|(&slot, &parent_slot)| (parent_slot == current_slot).then_some(slot));
    tracing::info!(
        current_slot,
        buffered_slots = slots.len(),
        next_replayable,
        completed_slots_seen = stats.completed_slots_seen,
        stale_sets = stats.stale_sets,
        slots_replayed = stats.slots_replayed,
        slots_skipped = stats.slots_skipped,
        entries_replayed = stats.entries_replayed,
        transactions_replayed = stats.transactions_replayed,
        buffered_slots_dropped = stats.buffered_slots_dropped,
        "replay feed window",
    );

    stats.completed_slots_seen = 0;
    stats.stale_sets = 0;
    stats.slots_replayed = 0;
    stats.slots_skipped = 0;
    stats.entries_replayed = 0;
    stats.transactions_replayed = 0;
    stats.buffered_slots_dropped = 0;
    stats.last_log = Instant::now();
}
