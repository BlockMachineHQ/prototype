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
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_transaction::sanitized::{MessageHash, SanitizedTransaction};
use thiserror::Error;

use crate::alt::StoreAddressLoader;
use crate::driver::ReplayDriver;
use crate::oracle::{self, Oracle, Reconcile};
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

/// What a single slot's replay produced, fed into the vote oracle by the caller
/// (kept out of the `catch_unwind` so a partial/panicked slot never corrupts
/// the oracle).
struct SlotOutcome {
    entry_count: u64,
    tx_count: u64,
    /// bm's computed bank hash for this slot (None if bank-hash tracking is off
    /// or the slot had no blockhash to finalize against).
    computed_hash: Option<Hash>,
    /// `(voted_slot, attested_bank_hash)` harvested from this slot's vote txs.
    votes: Vec<(Slot, Hash)>,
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

    // Vote oracle: cluster-attested bank hashes vs bm's computed ones. The floor
    // is the snapshot slot — votes for earlier slots are irrelevant. Seed it with
    // the snapshot slot's manifest hash so the first cluster votes (which lag,
    // referencing recent slots) cross-check the manifest hash too.
    let mut oracle = Oracle::new(driver.current_slot());
    let mut first_match_logged = false;
    let mut first_mismatch_logged = false;
    if let Some((slot, hash)) = driver.snapshot_bank_hash() {
        oracle.observe_computed(slot, hash);
    }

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
                if let Err(error) = replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &mut stats,
                    &mut oracle,
                    &mut first_match_logged,
                    &mut first_mismatch_logged,
                ) {
                    tracing::error!(%error, "replay feed failed");
                    exit.store(true, Ordering::Relaxed);
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        maybe_log(&mut stats, &slots, driver.current_slot(), &oracle);
    }
}

#[allow(clippy::too_many_arguments)]
fn replay_ready_slots(
    slots: &mut BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    filter: &ShredFilterState,
    pool: &ThreadPool,
    stats: &mut FeedStats,
    oracle: &mut Oracle,
    first_match_logged: &mut bool,
    first_mismatch_logged: &mut bool,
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
        // A *panic* inside the SVM gets the same treatment — it unwinds rather
        // than returning Err, and would otherwise kill this thread and freeze
        // replay (root stops advancing → repair starves). catch_unwind is safe
        // here: the overlay locks are acquired/released per call (never held
        // across execute), the driver's bank-hash lock recovers from poison, and
        // commit_results never runs on a panicking tx, so the driver stays usable.
        let replayed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            replay_slot(slot, parent, entries, driver, pool)
        }));
        match replayed {
            Ok(Ok(outcome)) => {
                stats.slots_replayed += 1;
                stats.entries_replayed += outcome.entry_count;
                stats.transactions_replayed += outcome.tx_count;
                tracing::info!(
                    slot,
                    entries = outcome.entry_count,
                    transactions = outcome.tx_count,
                    "slot replayed"
                );
                reconcile_oracle(
                    slot,
                    &outcome,
                    oracle,
                    first_match_logged,
                    first_mismatch_logged,
                );
            }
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
        oracle.prune_below(slot);
    }
}

/// Feed a finished slot's computed hash + harvested votes into the oracle and
/// log the milestone transitions (first match, first divergence).
fn reconcile_oracle(
    slot: Slot,
    outcome: &SlotOutcome,
    oracle: &mut Oracle,
    first_match_logged: &mut bool,
    first_mismatch_logged: &mut bool,
) {
    if let Some(r) = outcome
        .computed_hash
        .and_then(|hash| oracle.observe_computed(slot, hash))
    {
        log_reconcile(r, first_match_logged, first_mismatch_logged);
    }
    for (voted_slot, hash) in &outcome.votes {
        if let Some(r) = oracle.observe_cluster_vote(*voted_slot, *hash) {
            log_reconcile(r, first_match_logged, first_mismatch_logged);
        }
    }
}

fn log_reconcile(r: Reconcile, first_match_logged: &mut bool, first_mismatch_logged: &mut bool) {
    match r {
        Reconcile::Match(slot) => {
            if !*first_match_logged {
                *first_match_logged = true;
                tracing::info!(slot, "bank-hash MATCH (first) — replayed state agrees with cluster vote");
            } else {
                tracing::debug!(slot, "bank-hash match");
            }
        }
        Reconcile::Mismatch {
            slot,
            computed,
            cluster,
        } => {
            if !*first_mismatch_logged {
                *first_mismatch_logged = true;
                tracing::info!(slot, %computed, %cluster, "bank-hash MISMATCH (first) — divergence from cluster");
            } else {
                tracing::debug!(slot, %computed, %cluster, "bank-hash mismatch");
            }
        }
    }
}

fn replay_slot(
    slot: Slot,
    parent_slot: Slot,
    entries: Vec<Entry>,
    driver: &ReplayDriver,
    pool: &ThreadPool,
) -> Result<SlotOutcome, ReplayFeedError> {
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

    let mut votes = Vec::new();
    for entry in entries {
        if entry.transactions.is_empty() {
            continue;
        }
        let blockhash = entry.hash;
        let txs = sanitize_and_verify_entry(entry, driver, pool)?;
        for tx in &txs {
            if let Some(pair) = oracle::vote_bank_hash(tx) {
                votes.push(pair);
            }
        }
        driver.execute(slot, &txs, blockhash)?;
    }

    // Freeze the slot: distribute fees, run incinerator, mark SlotHistory, then
    // compute + chain the bank hash. `block_hash` is the slot's last entry hash
    // (== agave's `last_blockhash`).
    let computed_hash = match block_hash {
        Some(last_blockhash) => driver.finalize_slot(slot, parent_slot, last_blockhash)?,
        None => None,
    };

    Ok(SlotOutcome {
        entry_count,
        tx_count,
        computed_hash,
        votes,
    })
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

fn maybe_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    current_slot: Slot,
    oracle: &Oracle,
) {
    if stats.last_log.elapsed() < LOG_CADENCE {
        return;
    }

    let next_replayable = slots
        .iter()
        .find_map(|(&slot, &parent_slot)| (parent_slot == current_slot).then_some(slot));
    let ostats = oracle.stats();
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
        bankhash_matched = ostats.matched,
        bankhash_mismatched = ostats.mismatched,
        bankhash_cluster_only = ostats.cluster_only,
        bankhash_pending = oracle.pending(),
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
