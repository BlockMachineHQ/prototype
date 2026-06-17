use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use bm_shred::{DecodedFecSet, ShredFilterState};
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
    #[error("slot {slot} has conflicting parent slots: {first} and {second}")]
    ConflictingParentSlots {
        slot: Slot,
        first: Slot,
        second: Slot,
    },
    #[error(
        "slot {slot} has overlapping or out-of-order shred range starting at {first_shred_index}; expected {expected}"
    )]
    ShredGap {
        slot: Slot,
        first_shred_index: u32,
        expected: u32,
    },
    #[error(transparent)]
    Transaction(#[from] solana_transaction_error::TransactionError),
    #[error(transparent)]
    Overlay(#[from] OverlayError),
}

#[derive(Default)]
struct SlotBuffer {
    parent_slot: Option<Slot>,
    sets: BTreeMap<u32, DecodedFecSet>,
    last_shred_index: Option<u32>,
    last_seen: Option<Instant>,
}

impl SlotBuffer {
    fn insert(&mut self, decoded: DecodedFecSet) -> Result<(), ReplayFeedError> {
        if let Some(parent_slot) = self.parent_slot {
            if parent_slot != decoded.parent_slot {
                return Err(ReplayFeedError::ConflictingParentSlots {
                    slot: decoded.slot,
                    first: parent_slot,
                    second: decoded.parent_slot,
                });
            }
        } else {
            self.parent_slot = Some(decoded.parent_slot);
        }

        if decoded.last_in_slot {
            self.last_shred_index = Some(decoded.last_shred_index);
        }
        self.last_seen = Some(Instant::now());
        self.sets
            .entry(decoded.first_shred_index)
            .or_insert(decoded);
        Ok(())
    }

    fn is_complete(&self) -> Result<bool, ReplayFeedError> {
        let Some(last_shred_index) = self.last_shred_index else {
            return Ok(false);
        };

        let mut expected = 0;
        for set in self.sets.values() {
            if set.first_shred_index > expected {
                return Ok(false);
            }
            if set.first_shred_index < expected {
                return Err(ReplayFeedError::ShredGap {
                    slot: set.slot,
                    first_shred_index: set.first_shred_index,
                    expected,
                });
            }
            if set.last_shred_index < set.first_shred_index {
                return Err(ReplayFeedError::ShredGap {
                    slot: set.slot,
                    first_shred_index: set.first_shred_index,
                    expected,
                });
            }
            expected = set.last_shred_index.saturating_add(1);
            if set.last_shred_index >= last_shred_index {
                return Ok(set.last_shred_index == last_shred_index);
            }
        }

        Ok(false)
    }

    fn into_entries(self) -> Vec<Entry> {
        self.sets
            .into_values()
            .flat_map(|set| set.entries)
            .collect()
    }
}

struct FeedStats {
    decoded_sets: u64,
    stale_sets: u64,
    slots_replayed: u64,
    entries_replayed: u64,
    transactions_replayed: u64,
    buffered_slots_dropped: u64,
    last_log: Instant,
}

impl Default for FeedStats {
    fn default() -> Self {
        Self {
            decoded_sets: 0,
            stale_sets: 0,
            slots_replayed: 0,
            entries_replayed: 0,
            transactions_replayed: 0,
            buffered_slots_dropped: 0,
            last_log: Instant::now(),
        }
    }
}

pub fn spawn_feed(
    rx: Receiver<DecodedFecSet>,
    driver: ReplayDriver,
    filter: ShredFilterState,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmReplayFeed".into())
        .spawn(move || run(rx, driver, filter, exit))
        .expect("spawn replay feed")
}

fn run(
    rx: Receiver<DecodedFecSet>,
    driver: ReplayDriver,
    filter: ShredFilterState,
    exit: Arc<AtomicBool>,
) {
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPLAY_VERIFY_THREADS)
        .thread_name(|i| format!("bmReplayVerify{i:02}"))
        .build()
        .expect("build replay verification thread pool");
    let mut slots: BTreeMap<Slot, SlotBuffer> = BTreeMap::new();
    let mut stats = FeedStats::default();

    while !exit.load(Ordering::Relaxed) {
        match rx.recv_timeout(RECV_TIMEOUT) {
            Ok(decoded) => {
                stats.decoded_sets += 1;
                if decoded.slot <= driver.current_slot() {
                    stats.stale_sets += 1;
                    continue;
                }

                let slot = decoded.slot;
                let insert_result = slots.entry(slot).or_default().insert(decoded);
                if let Err(error) = insert_result {
                    tracing::error!(%error, "replay feed failed");
                    exit.store(true, Ordering::Relaxed);
                    break;
                }

                trim_slots(&mut slots, driver.current_slot(), &mut stats);
                if let Err(error) =
                    replay_ready_slots(&mut slots, &driver, &filter, &pool, &mut stats)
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
    slots: &mut BTreeMap<Slot, SlotBuffer>,
    driver: &ReplayDriver,
    filter: &ShredFilterState,
    pool: &ThreadPool,
    stats: &mut FeedStats,
) -> Result<(), ReplayFeedError> {
    loop {
        let parent = driver.current_slot();
        let mut ready_slot = None;
        for (&slot, buffer) in slots.iter() {
            if buffer.parent_slot == Some(parent) && buffer.is_complete()? {
                ready_slot = Some(slot);
                break;
            }
        }
        let Some(slot) = ready_slot else {
            return Ok(());
        };

        let buffer = slots.remove(&slot).expect("ready slot exists");
        let entries = buffer.into_entries();
        replay_slot(slot, entries, driver, pool, stats)?;
        driver.set_slot(slot);
        driver.store.check_flush_error()?;
        filter.set_root(slot);
        filter.set_max_slot(slot.saturating_add(1024));
    }
}

fn replay_slot(
    slot: Slot,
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

fn trim_slots(slots: &mut BTreeMap<Slot, SlotBuffer>, current_slot: Slot, stats: &mut FeedStats) {
    slots.retain(|slot, _| *slot > current_slot);
    while slots.len() > MAX_BUFFERED_SLOTS {
        slots.pop_first();
        stats.buffered_slots_dropped += 1;
    }
}

fn maybe_log(stats: &mut FeedStats, slots: &BTreeMap<Slot, SlotBuffer>, current_slot: Slot) {
    if stats.last_log.elapsed() < LOG_CADENCE {
        return;
    }

    let buffered_sets = slots.values().map(|slot| slot.sets.len()).sum::<usize>();
    let next_replayable = slots
        .iter()
        .find_map(|(&slot, buffer)| (buffer.parent_slot == Some(current_slot)).then_some(slot));
    tracing::info!(
        current_slot,
        buffered_slots = slots.len(),
        buffered_sets,
        next_replayable,
        decoded_sets = stats.decoded_sets,
        stale_sets = stats.stale_sets,
        slots_replayed = stats.slots_replayed,
        entries_replayed = stats.entries_replayed,
        transactions_replayed = stats.transactions_replayed,
        buffered_slots_dropped = stats.buffered_slots_dropped,
        "replay feed window",
    );

    stats.decoded_sets = 0;
    stats.stale_sets = 0;
    stats.slots_replayed = 0;
    stats.entries_replayed = 0;
    stats.transactions_replayed = 0;
    stats.buffered_slots_dropped = 0;
    stats.last_log = Instant::now();
}
