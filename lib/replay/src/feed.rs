use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::{counter, gauge};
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
use crate::driver::{ReplayDriver, SanitizeParams};
use crate::metrics::{
    BANKHASH_CLUSTER_ONLY, BANKHASH_DISAGREEMENTS, BANKHASH_MATCHED, BANKHASH_MISMATCHED,
    BANKHASH_PENDING, CATCHUP_ETA_SECONDS, CATCHUP_PROGRESS_RATIO, CATCHUP_SECONDS,
    OVERLAY_FLUSH_BACKLOG, OVERLAY_FLUSH_ERROR, OVERLAY_HOT_ACCOUNTS, REPLAY_BUFFERED_DROPPED,
    REPLAY_BUFFERED_SLOTS, REPLAY_COMPLETED_SEEN, REPLAY_CURRENT_SLOT, REPLAY_ENTRIES,
    REPLAY_HEARTBEAT, REPLAY_LAG_SLOTS, REPLAY_PARENT_STALL, REPLAY_SLOTS, REPLAY_SLOTS_PER_SEC,
    REPLAY_STALE_SETS, REPLAY_TRANSACTIONS, TIP_SLOTS_PER_SEC,
};
use crate::oracle::{self, Oracle, Reconcile};
use crate::overlay::OverlayError;

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(10);
/// Max (slot → parent) reorder hints buffered ahead of the replay frontier.
/// Sized to hold a full parallel-bootstrap spool: replay starts at the snapshot
/// slot `S` and must buffer every completed slot up to the live tip
/// (~download-window slots, a few thousand) while repair fills the `[S, T0]`
/// seed gap that gates parent-contiguous progress. 8192 covers a long download
/// with margin; only a replay that falls permanently behind real-time (a
/// separate go/no-go failure) would exceed it.
const MAX_BUFFERED_SLOTS: usize = 8192;
const REPLAY_VERIFY_THREADS: usize = 4;
const RATE_EMA_ALPHA: f64 = 0.3;
const CAUGHT_UP_LAG_SLOTS: Slot = 50;

#[derive(Debug, Error)]
enum ReplayFeedError {
    #[error("completed slot {slot} missing from shred window")]
    MissingCompletedSlot { slot: Slot },
    /// The SVM panicked replaying a slot. `catch_unwind` converts the unwind into
    /// this fatal error rather than swallowing it — a slot that does not replay is
    /// a hard halt, not a skip (fidelity discipline).
    #[error("slot {slot} replay panicked")]
    SlotReplayPanicked { slot: Slot },
    /// bm's computed bank hash disagreed with the cluster-attested hash carried
    /// in a replayed vote. Fatal, mirroring agave: `Bank::freeze_and_verify_bank_hash`
    /// (runtime/src/bank.rs) and `ValidatorError::BankHashMismatch`
    /// (core/src/validator.rs) refuse to proceed past a frozen bank whose hash
    /// fails verification — they do not log-and-continue. `actual` is bm's
    /// computed hash, `expected` is the cluster's attested hash.
    #[error("bank hash mismatch for slot {slot}: actual={computed}, expected={cluster}")]
    BankHashMismatch {
        slot: Slot,
        computed: Hash,
        cluster: Hash,
    },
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
    /// `(vote_account, voted_slot, attested_bank_hash)` harvested from this
    /// slot's vote txs. The vote account is the oracle's stake-weight key.
    votes: Vec<(Pubkey, Slot, Hash)>,
}

struct FeedStats {
    completed_slots_seen: u64,
    stale_sets: u64,
    slots_replayed: u64,
    entries_replayed: u64,
    transactions_replayed: u64,
    buffered_slots_dropped: u64,
    last_log: Instant,
    catchup: CatchupStats,
}

impl FeedStats {
    fn new(initial_slot: Slot) -> Self {
        Self {
            completed_slots_seen: 0,
            stale_sets: 0,
            slots_replayed: 0,
            entries_replayed: 0,
            transactions_replayed: 0,
            buffered_slots_dropped: 0,
            last_log: Instant::now(),
            catchup: CatchupStats::new(initial_slot),
        }
    }
}

struct CatchupStats {
    initial_slot: Slot,
    start: Instant,
    last_tip_slot: Slot,
    replay_slots_per_sec: Option<f64>,
    tip_slots_per_sec: Option<f64>,
    caught_up: bool,
}

impl CatchupStats {
    fn new(initial_slot: Slot) -> Self {
        Self {
            initial_slot,
            start: Instant::now(),
            last_tip_slot: 0,
            replay_slots_per_sec: None,
            tip_slots_per_sec: None,
            caught_up: false,
        }
    }
}

/// Drain `SlotComplete`s into a (slot → parent) map until `stop` is set, then
/// return the accumulated map. Used during the parallel bootstrap to collect
/// every slot the window completes *while the snapshot is still downloading* —
/// the replay driver doesn't exist yet, but the completion signals must not be
/// dropped (decode `try_send`s onto a bounded channel, so an undrained channel
/// silently loses them). At hand-off the caller joins this and feeds the map to
/// [`spawn_feed`] as its `initial` seed, so replay knows about the whole spool.
/// Takes a *clone* of the decode receiver; the original is handed to `spawn_feed`
/// for live completions that arrive after the hand-off.
pub fn spawn_spool_collector(
    rx: Receiver<SlotComplete>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<BTreeMap<Slot, Slot>> {
    Builder::new()
        .name("bmSpoolCollect".into())
        .spawn(move || {
            let mut slots: BTreeMap<Slot, Slot> = BTreeMap::new();
            while !stop.load(Ordering::Relaxed) {
                match rx.recv_timeout(RECV_TIMEOUT) {
                    Ok(complete) => {
                        slots.entry(complete.slot).or_insert(complete.parent_slot);
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
            // Drain anything already queued so the hand-off loses nothing.
            while let Ok(complete) = rx.try_recv() {
                slots.entry(complete.slot).or_insert(complete.parent_slot);
            }
            slots
        })
        .expect("spawn spool collector")
}

pub fn spawn_feed(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmReplayFeed".into())
        .spawn(move || run(rx, window, driver, filter, initial, tip, exit))
        .expect("spawn replay feed")
}

fn run(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    exit: Arc<AtomicBool>,
) {
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPLAY_VERIFY_THREADS)
        .thread_name(|i| format!("bmReplayVerify{i:02}"))
        .build()
        .expect("build replay verification thread pool");
    // Seeded from the spool collector at the parallel-bootstrap hand-off: every
    // slot the window completed while the snapshot downloaded. Empty on a plain
    // (serial) start.
    let mut slots: BTreeMap<Slot, Slot> = initial;
    let mut stats = FeedStats::new(driver.current_slot());

    // Vote oracle: cluster-attested bank hashes vs bm's computed ones, weighted
    // by the frozen epoch stakes so a slot reconciles only once vote accounts
    // holding > DUPLICATE_THRESHOLD (52%) of stake agree on a hash — not on the
    // first vote seen. The floor is the snapshot slot — votes for earlier slots
    // are irrelevant. Seed it with the snapshot slot's manifest hash so the first
    // cluster votes (which lag, referencing recent slots) cross-check it too.
    let (stakes, total_stake) = driver.epoch_stake_weights().unwrap_or_default();
    let mut oracle = Oracle::new(driver.current_slot(), stakes, total_stake);
    if let Some((slot, hash)) = driver.snapshot_bank_hash() {
        oracle.observe_computed(slot, hash);
    }

    // Drop any seeded slots at/below the snapshot slot + cap the buffer, then
    // replay whatever is already parent-contiguous from the snapshot slot before
    // blocking on the live stream. With a spool seed nothing is usually ready yet
    // (the `[S, T0]` seed gap gates progress until repair fills it), but a seed
    // with no gap replays immediately rather than stalling until the next signal.
    trim_slots(&mut slots, driver.current_slot(), &mut stats);
    if let Err(error) = replay_ready_slots(
        &mut slots,
        &window,
        &driver,
        &filter,
        &pool,
        &mut stats,
        &mut oracle,
    ) {
        tracing::error!(%error, "replay feed halted — fatal divergence");
        fatal_halt(&exit);
    }

    while !exit.load(Ordering::Relaxed) {
        counter!(REPLAY_HEARTBEAT).increment(1);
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
                            "replay feed halted — slot reported two parents (ambiguous chain)"
                        );
                        fatal_halt(&exit);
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
                ) {
                    tracing::error!(%error, "replay feed halted — fatal divergence");
                    fatal_halt(&exit);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        maybe_log(&mut stats, &slots, &driver, &oracle, &tip);
    }
}

/// Terminate the whole process on a fatal replay divergence. Mirrors agave:
/// `ValidatorError::BankHashMismatch` (`core/src/validator.rs`) aborts the
/// validator and `replay_stage` exits with code 1 on unrecoverable conditions —
/// neither logs-and-continues, because every later slot would build on diverged
/// state. Flipping the shared `exit` alone is not enough here: the main thread is
/// parked on the 24 h watchdog and sibling ingest/repair threads keep spinning,
/// so the process would wedge instead of failing. Flip `exit` (so anything that
/// does observe it stops) then exit non-zero. The fatal log has already been
/// emitted by the caller; the fmt subscriber writes stderr synchronously, so it
/// is flushed before this returns.
fn fatal_halt(exit: &Arc<AtomicBool>) -> ! {
    exit.store(true, Ordering::Relaxed);
    std::process::exit(1);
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
        // Fidelity discipline (CLAUDE.md): a slot that does not replay to the
        // protocol-correct result is a HARD HALT, not a skip — pressing past it
        // (an unresolvable ALT, an execution divergence) builds every later slot
        // on diverged state. An SVM *panic* unwinds instead of returning Err;
        // catch_unwind converts it into the same fatal error rather than swallowing
        // it, and rather than letting it tear down only this thread (which would
        // freeze replay while ingest/repair keep spinning). The catch is sound:
        // overlay locks release per call (never held across execute), the driver's
        // bank-hash lock recovers from poison, and commit_results never runs on a
        // panicking tx, so the unwind leaves no half-applied slot.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            replay_slot(slot, parent, entries, driver, pool)
        }))
        .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;

        stats.slots_replayed += 1;
        stats.entries_replayed += outcome.entry_count;
        stats.transactions_replayed += outcome.tx_count;
        tracing::info!(
            slot,
            entries = outcome.entry_count,
            transactions = outcome.tx_count,
            "slot replayed"
        );
        reconcile_oracle(slot, &outcome, oracle)?;

        driver.set_slot(slot);
        driver.store.check_flush_error()?;
        filter.set_root(slot);
        filter.set_max_slot(slot.saturating_add(1024));
        window.prune_below(slot)?;
        oracle.prune_below(slot);
    }
}

/// Feed a finished slot's computed hash + harvested votes into the oracle. A
/// mismatch is FATAL and returns `BankHashMismatch`, matching agave's refusal to
/// proceed past a frozen bank whose hash fails verification (agave's verify is
/// likewise silent on success — the running match count lands in the periodic
/// summary line, not a per-slot log).
fn reconcile_oracle(
    slot: Slot,
    outcome: &SlotOutcome,
    oracle: &mut Oracle,
) -> Result<(), ReplayFeedError> {
    if let Some(r) = outcome
        .computed_hash
        .and_then(|hash| oracle.observe_computed(slot, hash))
    {
        check_reconcile(r)?;
    }
    for (voter, voted_slot, hash) in &outcome.votes {
        if let Some(r) = oracle.observe_cluster_vote(*voter, *voted_slot, *hash) {
            check_reconcile(r)?;
        }
    }
    Ok(())
}

fn check_reconcile(r: Reconcile) -> Result<(), ReplayFeedError> {
    match r {
        Reconcile::Match(slot) => {
            tracing::debug!(slot, "bank-hash match");
            Ok(())
        }
        Reconcile::Mismatch {
            slot,
            computed,
            cluster,
        } => Err(ReplayFeedError::BankHashMismatch {
            slot,
            computed,
            cluster,
        }),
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

    // One ALT loader per slot: snapshots this slot's SlotHashes for the table
    // activation/cooldown gating, shared cheaply (Arc) across every tx.
    let address_loader = driver.address_loader(slot);
    let sanitize = driver.sanitize_params();

    let mut votes = Vec::new();
    for entry in entries {
        if entry.transactions.is_empty() {
            continue;
        }
        let txs = sanitize_and_verify_entry(entry, &address_loader, sanitize, pool)?;
        for tx in &txs {
            if let Some(pair) = oracle::vote_bank_hash(tx) {
                votes.push(pair);
            }
        }
        driver.execute(slot, &txs)?;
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
    address_loader: &StoreAddressLoader,
    sanitize: &SanitizeParams,
    pool: &ThreadPool,
) -> Result<Vec<SanitizedTransaction>, ReplayFeedError> {
    let num_txs = entry.transactions.len();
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
                &sanitize.reserved_account_keys,
                sanitize.enable_static_instruction_limit,
                sanitize.enable_instruction_accounts_limit,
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
    driver: &ReplayDriver,
    oracle: &Oracle,
    tip: &AtomicU64,
) {
    if stats.last_log.elapsed() < LOG_CADENCE {
        return;
    }

    let interval = stats.last_log.elapsed();
    let interval_secs = interval.as_secs_f64().max(f64::EPSILON);
    let current_slot = driver.current_slot();
    let tip_slot = tip.load(Ordering::Relaxed);
    let next_replayable = slots
        .iter()
        .find_map(|(&slot, &parent_slot)| (parent_slot == current_slot).then_some(slot));
    let ostats = oracle.stats();

    let replay_rate = update_ema(
        &mut stats.catchup.replay_slots_per_sec,
        stats.slots_replayed as f64 / interval_secs,
    );
    let tip_delta = if tip_slot == 0 || stats.catchup.last_tip_slot == 0 {
        0
    } else {
        tip_slot.saturating_sub(stats.catchup.last_tip_slot)
    };
    let tip_rate = update_ema(
        &mut stats.catchup.tip_slots_per_sec,
        tip_delta as f64 / interval_secs,
    );
    stats.catchup.last_tip_slot = tip_slot;

    let mut lag_slots = None;
    let mut eta_seconds = None;
    let mut progress_ratio = None;
    if tip_slot > 0 {
        let lag = tip_slot.saturating_sub(current_slot);
        let denom = tip_slot.saturating_sub(stats.catchup.initial_slot);
        let progress = if denom == 0 {
            1.0
        } else {
            let advanced = current_slot
                .saturating_sub(stats.catchup.initial_slot)
                .min(denom);
            advanced as f64 / denom as f64
        };
        let closing_rate = replay_rate - tip_rate;
        let eta = if lag == 0 {
            0.0
        } else if closing_rate > 0.0 {
            lag as f64 / closing_rate
        } else {
            f64::INFINITY
        };

        gauge!(REPLAY_LAG_SLOTS).set(lag as f64);
        gauge!(CATCHUP_PROGRESS_RATIO).set(progress);
        gauge!(CATCHUP_ETA_SECONDS).set(eta);

        if !stats.catchup.caught_up && lag <= CAUGHT_UP_LAG_SLOTS {
            stats.catchup.caught_up = true;
            let seconds = stats.catchup.start.elapsed().as_secs_f64();
            gauge!(CATCHUP_SECONDS).set(seconds);
            tracing::info!(
                current_slot,
                tip_slot,
                lag,
                catchup_seconds = seconds,
                caught_up_lag_slots = CAUGHT_UP_LAG_SLOTS,
                "replay caught the gossip-vote tip proxy",
            );
        }

        lag_slots = Some(lag);
        eta_seconds = Some(eta);
        progress_ratio = Some(progress);
    }

    // Prometheus emission (cumulative counters via increment of the per-interval
    // delta; sampled gauges via set). PromQL derives rate/throughput.
    counter!(REPLAY_SLOTS).increment(stats.slots_replayed);
    counter!(REPLAY_ENTRIES).increment(stats.entries_replayed);
    counter!(REPLAY_TRANSACTIONS).increment(stats.transactions_replayed);
    counter!(REPLAY_COMPLETED_SEEN).increment(stats.completed_slots_seen);
    counter!(REPLAY_STALE_SETS).increment(stats.stale_sets);
    counter!(REPLAY_BUFFERED_DROPPED).increment(stats.buffered_slots_dropped);
    gauge!(REPLAY_CURRENT_SLOT).set(current_slot as f64);
    gauge!(REPLAY_BUFFERED_SLOTS).set(slots.len() as f64);
    gauge!(REPLAY_SLOTS_PER_SEC).set(replay_rate);
    gauge!(TIP_SLOTS_PER_SEC).set(tip_rate);
    // A genuine stall is *no forward progress over the whole interval*, not the
    // instantaneous "nothing ready right now" state. During normal repair-gated
    // catch-up the feed drains every ready slot then blocks on `recv`, so at any
    // emission instant `next_replayable` is almost always None while the buffer
    // still holds thousands of slots ahead of the seed gap — that is healthy, not
    // stalled. Only flag when the buffer is non-empty, nothing is replayable, AND
    // zero slots replayed since the last emission: the frontier slot the chain
    // waits on is genuinely not being delivered (repair wedged / no source).
    let parent_stalled =
        next_replayable.is_none() && !slots.is_empty() && stats.slots_replayed == 0;
    gauge!(REPLAY_PARENT_STALL).set(parent_stalled as u8 as f64);
    counter!(BANKHASH_MATCHED).absolute(ostats.matched);
    counter!(BANKHASH_MISMATCHED).absolute(ostats.mismatched);
    counter!(BANKHASH_CLUSTER_ONLY).absolute(ostats.cluster_only);
    counter!(BANKHASH_DISAGREEMENTS).absolute(ostats.cluster_disagreements);
    gauge!(BANKHASH_PENDING).set(oracle.pending() as f64);
    gauge!(OVERLAY_HOT_ACCOUNTS).set(driver.store.hot_len() as f64);
    gauge!(OVERLAY_FLUSH_BACKLOG).set(driver.store.flush_backlog() as f64);
    gauge!(OVERLAY_FLUSH_ERROR).set(driver.store.check_flush_error().is_err() as u8 as f64);

    tracing::info!(
        current_slot,
        buffered_slots = slots.len(),
        next_replayable,
        completed_slots_seen = stats.completed_slots_seen,
        stale_sets = stats.stale_sets,
        slots_replayed = stats.slots_replayed,
        entries_replayed = stats.entries_replayed,
        transactions_replayed = stats.transactions_replayed,
        buffered_slots_dropped = stats.buffered_slots_dropped,
        tip_slot,
        replay_lag_slots = lag_slots,
        replay_slots_per_sec = replay_rate,
        tip_slots_per_sec = tip_rate,
        catchup_eta_seconds = eta_seconds,
        catchup_progress_ratio = progress_ratio,
        bankhash_matched = ostats.matched,
        bankhash_mismatched = ostats.mismatched,
        bankhash_cluster_only = ostats.cluster_only,
        bankhash_pending = oracle.pending(),
        "replay feed window",
    );

    stats.completed_slots_seen = 0;
    stats.stale_sets = 0;
    stats.slots_replayed = 0;
    stats.entries_replayed = 0;
    stats.transactions_replayed = 0;
    stats.buffered_slots_dropped = 0;
    stats.last_log = Instant::now();
}

fn update_ema(slot: &mut Option<f64>, sample: f64) -> f64 {
    match *slot {
        Some(prev) => {
            let next = prev + RATE_EMA_ALPHA * (sample - prev);
            *slot = Some(next);
            next
        }
        None => {
            *slot = Some(sample);
            sample
        }
    }
}
