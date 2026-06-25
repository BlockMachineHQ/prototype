use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::{counter, gauge};
use bm_shred::{ForkChoice, ShredFilterState, ShredWindow, SlotComplete};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_clock::Slot;
use solana_entry::entry::{self, Entry, EntryType};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_transaction::sanitized::{MessageHash, SanitizedTransaction};
use thiserror::Error;

use crate::alt::StoreAddressLoader;
use crate::driver::{EntryExec, ReplayDriver, SanitizeParams};
use crate::locks::{EntryLocks, LockError, schedule_levels};
use crate::metrics::{
    BANKHASH_CLUSTER_ONLY, BANKHASH_DISAGREEMENTS, BANKHASH_MATCHED, BANKHASH_MISMATCHED,
    BANKHASH_PENDING, CATCHUP_ETA_SECONDS, CATCHUP_PROGRESS_RATIO, CATCHUP_SECONDS,
    FORKCHOICE_CONFIRMED_TIP, FORKCHOICE_TRACKED_SLOTS, OVERLAY_FLUSH_BACKLOG, OVERLAY_FLUSH_ERROR,
    OVERLAY_HOT_ACCOUNTS, REPLAY_APPLY_WRITES_CALLS, REPLAY_APPLY_WRITES_NS,
    REPLAY_BUFFERED_DROPPED, REPLAY_BUFFERED_SLOTS, REPLAY_COMMIT_COLLECT_NS, REPLAY_COMPLETED_SEEN,
    REPLAY_CURRENT_SLOT, REPLAY_ENTRIES, REPLAY_EXEC_GROUPS, REPLAY_EXECUTE_BATCHES,
    REPLAY_EXECUTE_CHECK_NS, REPLAY_EXECUTE_COMMIT_NS, REPLAY_EXECUTE_NS, REPLAY_EXECUTE_SVM_NS,
    REPLAY_FINALIZE_SLOT_NS, REPLAY_GATE_WAITING, REPLAY_HEARTBEAT, REPLAY_LAG_SLOTS,
    REPLAY_PARENT_STALL, REPLAY_PREPARE_SLOT_NS, REPLAY_SANITIZE_VERIFY_NS, REPLAY_SLOTS,
    REPLAY_SLOTS_PER_SEC, REPLAY_STAGED_WRITES, REPLAY_STALE_SETS, REPLAY_TAKE_SLOT_NS,
    REPLAY_TRANSACTIONS, REPLAY_VOTE_SCAN_NS, TIP_SLOTS_PER_SEC,
};
use crate::oracle::{self, Oracle, Reconcile};
use crate::overlay::OverlayError;

const RECV_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_CADENCE: Duration = Duration::from_secs(10);
/// How many completed slots above the frontier to peek for confirming votes each
/// selection pass. A vote for slot S lands in its descendants S+1…S+~30, so to
/// confirm the frontier's next child the harvest must reach a few tens of slots
/// past it; 128 covers that with margin (incl. multi-slot skip runs) while
/// bounding the per-pass peek scan. Each completed slot is peeked at most once
/// (tracked in `harvested`), so this caps confirmation *latency*, not total cost.
const HARVEST_WINDOW: Slot = 128;
/// Max (slot → parent) reorder hints buffered ahead of the replay frontier.
/// Sized to hold a full parallel-bootstrap spool: replay starts at the snapshot
/// slot `S` and must buffer every completed slot up to the live tip
/// (~download-window slots, a few thousand) while repair fills the `[S, T0]`
/// seed gap that gates parent-contiguous progress. 8192 covers a long download
/// with margin; only a replay that falls permanently behind real-time (a
/// separate go/no-go failure) would exceed it.
const MAX_BUFFERED_SLOTS: usize = 8192;
const REPLAY_VERIFY_THREADS: usize = 4;
/// Cores held back from the auto-sized `bmReplayExec` pool for gossip / shred
/// ingest / repair / the verify pool, so parallel execution doesn't starve them.
const REPLAY_EXEC_RESERVE_THREADS: usize = 2;
const RATE_EMA_ALPHA: f64 = 0.3;
const CAUGHT_UP_LAG_SLOTS: Slot = 50;
/// How long the replay frontier may stand still — while the buffer still holds
/// slots ahead of it — before the feed treats it as wedged rather than a normal
/// repair-gated pause. During healthy catch-up the frontier advances every slot,
/// so it never approaches this; only a slot the chain can never obtain (a
/// non-canonical fork that dead-ended, or shreds aged out of repair) holds it.
/// Generous so a merely slow-to-repair real slot isn't misjudged.
const STALL_WEDGE_TIMEOUT: Duration = Duration::from_secs(180);
/// Rate-limit for the "stalled on an unobtainable slot" warning (the non-fork
/// case, where repair might still recover the slot, so we warn but don't halt).
const WEDGE_WARN_INTERVAL: Duration = Duration::from_secs(30);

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
    /// An entry's transactions conflict among themselves (a dead block). Fatal,
    /// matching the fidelity discipline: bm does not guess an execution order.
    #[error(transparent)]
    Locks(#[from] LockError),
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
    profile: SlotProfile,
    /// bm's computed bank hash for this slot (None if bank-hash tracking is off
    /// or the slot had no blockhash to finalize against).
    computed_hash: Option<Hash>,
    /// `(vote_account, voted_slot, attested_bank_hash)` harvested from this
    /// slot's vote txs. The vote account is the oracle's stake-weight key.
    votes: Vec<(Pubkey, Slot, Hash)>,
}

#[derive(Clone, Copy, Default)]
struct SlotProfile {
    take_slot_ns: u64,
    prepare_slot_ns: u64,
    sanitize_verify_ns: u64,
    vote_scan_ns: u64,
    execute_ns: u64,
    execute_check_ns: u64,
    execute_svm_ns: u64,
    critical_path_svm_ns: u64,
    execute_commit_ns: u64,
    commit_collect_ns: u64,
    apply_writes_ns: u64,
    finalize_slot_ns: u64,
    execute_batches: u64,
    exec_groups: u64,
    apply_writes_calls: u64,
    staged_writes: u64,
}

impl SlotProfile {
    fn add(&mut self, other: SlotProfile) {
        self.take_slot_ns = self.take_slot_ns.saturating_add(other.take_slot_ns);
        self.prepare_slot_ns = self.prepare_slot_ns.saturating_add(other.prepare_slot_ns);
        self.sanitize_verify_ns = self
            .sanitize_verify_ns
            .saturating_add(other.sanitize_verify_ns);
        self.vote_scan_ns = self.vote_scan_ns.saturating_add(other.vote_scan_ns);
        self.execute_ns = self.execute_ns.saturating_add(other.execute_ns);
        self.execute_check_ns = self.execute_check_ns.saturating_add(other.execute_check_ns);
        self.execute_svm_ns = self.execute_svm_ns.saturating_add(other.execute_svm_ns);
        self.critical_path_svm_ns = self
            .critical_path_svm_ns
            .saturating_add(other.critical_path_svm_ns);
        self.execute_commit_ns = self
            .execute_commit_ns
            .saturating_add(other.execute_commit_ns);
        self.commit_collect_ns = self
            .commit_collect_ns
            .saturating_add(other.commit_collect_ns);
        self.apply_writes_ns = self.apply_writes_ns.saturating_add(other.apply_writes_ns);
        self.finalize_slot_ns = self.finalize_slot_ns.saturating_add(other.finalize_slot_ns);
        self.execute_batches = self.execute_batches.saturating_add(other.execute_batches);
        self.exec_groups = self.exec_groups.saturating_add(other.exec_groups);
        self.apply_writes_calls = self
            .apply_writes_calls
            .saturating_add(other.apply_writes_calls);
        self.staged_writes = self.staged_writes.saturating_add(other.staged_writes);
    }
}

struct FeedStats {
    completed_slots_seen: u64,
    stale_sets: u64,
    slots_replayed: u64,
    entries_replayed: u64,
    transactions_replayed: u64,
    buffered_slots_dropped: u64,
    profile: SlotProfile,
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
            profile: SlotProfile::default(),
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

#[allow(clippy::too_many_arguments)]
pub fn spawn_feed(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    fork_choice: Option<Arc<Mutex<ForkChoice>>>,
    exit: Arc<AtomicBool>,
    exec_threads: usize,
) -> JoinHandle<()> {
    Builder::new()
        .name("bmReplayFeed".into())
        .spawn(move || {
            run(
                rx,
                window,
                driver,
                filter,
                initial,
                tip,
                fork_choice,
                exit,
                exec_threads,
            )
        })
        .expect("spawn replay feed")
}

#[allow(clippy::too_many_arguments)]
fn run(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    fork_choice: Option<Arc<Mutex<ForkChoice>>>,
    exit: Arc<AtomicBool>,
    exec_threads: usize,
) {
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPLAY_VERIFY_THREADS)
        .thread_name(|i| format!("bmReplayVerify{i:02}"))
        .build()
        .expect("build replay verification thread pool");
    // Parallel SVM execution pool: a non-conflicting entry group is executed
    // across these threads, then committed in entry order. Auto-size to the box
    // minus a small reserve for gossip/ingest/repair when the operator doesn't
    // pin it explicitly.
    let exec_thread_count = if exec_threads == 0 {
        std::thread::available_parallelism()
            .map(|n| n.get().saturating_sub(REPLAY_EXEC_RESERVE_THREADS))
            .unwrap_or(1)
            .max(1)
    } else {
        exec_threads
    };
    let exec_pool = ThreadPoolBuilder::new()
        .num_threads(exec_thread_count)
        .thread_name(|i| format!("bmReplayExec{i:02}"))
        .build()
        .expect("build replay execution thread pool");
    tracing::info!(
        exec_threads = exec_thread_count,
        "replay execution pool ready"
    );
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
    if let Some((slot, hash)) = driver.chain_head() {
        oracle.observe_computed(slot, hash);
    }

    // Vote-driven fork choice (when present): replay only commits a child of the
    // frontier once cluster votes duplicate-confirm it, so bm never follows a
    // dead/abandoned branch. Seed it with the spool's (slot → parent) edges so the
    // tree is whole before the first selection. Absent (`None`) when bank-hash /
    // stake data is unavailable — then there is nothing to confirm against and the
    // feed falls back to legacy lowest-child selection.
    if let Some(fc) = &fork_choice {
        let mut guard = fc.lock().unwrap();
        for (&slot, &parent) in &slots {
            guard.insert(slot, parent);
        }
    }
    // Completed slots already peeked for votes (peek each at most once).
    let mut harvested: HashSet<Slot> = HashSet::new();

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
        &exec_pool,
        &mut stats,
        &mut oracle,
        fork_choice.as_deref(),
        &mut harvested,
        &tip,
    ) {
        tracing::error!(%error, "replay feed halted — fatal divergence");
        fatal_halt(&exit);
    }

    // Wedge detection: track when the frontier last advanced. The meaning of a
    // stall depends on whether fork choice is active. WITHOUT it (legacy mode) a
    // stall past STALL_WEDGE_TIMEOUT with a buffered fork signature is fatal — bm
    // committed a dead branch and cannot recover. WITH it, replay legitimately
    // *waits* at the frontier for confirmation, so a stall is benign (waiting for
    // votes or for repair to land the confirmed child) and only warned, never fatal.
    let mut last_advance_slot = driver.current_slot();
    let mut last_advance_at = Instant::now();
    let mut last_wedge_warn: Option<Instant> = None;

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
                    if let Some(fc) = &fork_choice {
                        fc.lock().unwrap().insert(slot, complete.parent_slot);
                    }
                }

                trim_slots(&mut slots, driver.current_slot(), &mut stats);
                if let Err(error) = replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    &mut stats,
                    &mut oracle,
                    fork_choice.as_deref(),
                    &mut harvested,
                    &tip,
                ) {
                    tracing::error!(%error, "replay feed halted — fatal divergence");
                    fatal_halt(&exit);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }

        maybe_log(
            &mut stats,
            &slots,
            &driver,
            &oracle,
            fork_choice.as_deref(),
            &tip,
        );

        // Wedge check. Reset the clock whenever the frontier advances; otherwise,
        // once it has been still past the timeout with a non-empty buffer, react.
        let current = driver.current_slot();
        if current != last_advance_slot {
            last_advance_slot = current;
            last_advance_at = Instant::now();
            last_wedge_warn = None;
        } else if !slots.is_empty() && last_advance_at.elapsed() >= STALL_WEDGE_TIMEOUT {
            if fork_choice.is_some() {
                // With fork choice, standing still at the frontier is the EXPECTED
                // behavior while waiting for the canonical child to duplicate-
                // confirm (or for repair to land its block) — bm deliberately
                // refuses to commit an unconfirmed child it cannot roll back. A
                // buffered slot forking from below the frontier is just an
                // abandoned minority branch we correctly did not follow, NOT a
                // wedge. So never halt here; only warn for visibility.
                if last_wedge_warn.is_none_or(|t| t.elapsed() >= WEDGE_WARN_INTERVAL) {
                    tracing::warn!(
                        current_slot = current,
                        stalled_secs = last_advance_at.elapsed().as_secs(),
                        buffered_slots = slots.len(),
                        "replay paused at frontier {current} for {}s: no child has duplicate-\
                         confirmed yet (waiting on cluster votes and/or repair of the confirmed \
                         child's block). Benign with fork choice; still making confirmation \
                         progress as votes arrive.",
                        last_advance_at.elapsed().as_secs(),
                    );
                    last_wedge_warn = Some(Instant::now());
                }
            } else if let Some((sibling, fork_parent)) = detect_fork(&slots, current) {
                // Legacy (no fork choice): a buffered slot ABOVE the frontier whose
                // parent is BELOW it proves the chain forked below us and we
                // followed the other (dead-ended) branch — fatal, bm already
                // committed the dead branch and cannot recover in place.
                tracing::error!(
                    current_slot = current,
                    stalled_secs = last_advance_at.elapsed().as_secs(),
                    buffered_slots = slots.len(),
                    fork_parent,
                    canonical_sibling = sibling,
                    "replay wedged on a NON-CANONICAL FORK: no progress past slot {current} for \
                     {}s. Buffered slot {sibling} forks from {fork_parent} (below the frontier), \
                     so the chain diverged at {fork_parent} and this replay followed a minority \
                     branch the cluster skipped + abandoned. bm has no fork choice and already \
                     committed the dead branch's state, so it cannot recover in place. Halting \
                     rather than spinning in the void.",
                    last_advance_at.elapsed().as_secs(),
                );
                fatal_halt(&exit);
            } else if last_wedge_warn.is_none_or(|t| t.elapsed() >= WEDGE_WARN_INTERVAL) {
                tracing::warn!(
                    current_slot = current,
                    stalled_secs = last_advance_at.elapsed().as_secs(),
                    buffered_slots = slots.len(),
                    "replay stalled: no progress past slot {current} for {}s with {} slots \
                     buffered — the next chain slot has not been received and repair has not \
                     landed it (may have aged out). Still trying.",
                    last_advance_at.elapsed().as_secs(),
                    slots.len(),
                );
                last_wedge_warn = Some(Instant::now());
            }
        }
    }
}

/// Wedge signature of a non-canonical fork: a buffered slot numbered ABOVE the
/// frontier whose parent is BELOW it. That means the chain forked at that parent
/// and this replay followed the other branch (which then dead-ended at the
/// frontier); the buffered slot is the sibling branch that continues. Returns
/// `(sibling_slot, fork_parent)`.
fn detect_fork(slots: &BTreeMap<Slot, Slot>, current_slot: Slot) -> Option<(Slot, Slot)> {
    slots
        .iter()
        .find(|&(&slot, &parent)| slot > current_slot && parent < current_slot)
        .map(|(&slot, &parent)| (slot, parent))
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
    exec_pool: &ThreadPool,
    stats: &mut FeedStats,
    oracle: &mut Oracle,
    fork_choice: Option<&Mutex<ForkChoice>>,
    harvested: &mut HashSet<Slot>,
    tip: &AtomicU64,
) -> Result<(), ReplayFeedError> {
    loop {
        let parent = driver.current_slot();
        // Confirmation-gated path: harvest the confirming votes that live in
        // buffered descendant blocks before deciding, so the canonical child can
        // cross 52% and be selected this pass.
        if let Some(fc) = fork_choice {
            harvest_votes(parent, window, slots, fc, harvested);
        }
        let Some(slot) = select_next(fork_choice, slots, parent) else {
            return Ok(());
        };

        slots.remove(&slot).expect("ready slot exists");
        let take_slot_start = Instant::now();
        let (_, entries) = window
            .take_slot(slot)?
            .ok_or(ReplayFeedError::MissingCompletedSlot { slot })?;
        let take_slot_ns = elapsed_ns(take_slot_start);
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
            replay_slot(slot, parent, entries, driver, pool, exec_pool, take_slot_ns)
        }))
        .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;

        stats.slots_replayed += 1;
        stats.entries_replayed += outcome.entry_count;
        stats.transactions_replayed += outcome.tx_count;
        stats.profile.add(outcome.profile);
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
        if let Some(fc) = fork_choice {
            fc.lock().unwrap().set_root(slot);
        }
        harvested.retain(|s| *s > slot);

        // Emit periodic metrics from inside the replay loop, not just the outer
        // recv loop. A parallel-bootstrap hand-off seeds thousands of contiguous
        // slots, so this function replays a long uninterrupted burst before the
        // outer loop's `maybe_log` ever runs again — leaving every replay / oracle
        // / overlay panel (including the bank-hash matched/mismatched fidelity
        // signal) at "No data" for the whole burst. `maybe_log` self-rate-limits
        // to LOG_CADENCE, so calling it per slot is cheap (an early return) yet
        // keeps the dashboard live throughout catch-up.
        counter!(REPLAY_HEARTBEAT).increment(1);
        maybe_log(stats, slots, driver, oracle, fork_choice, tip);
    }
}

/// Choose the next slot to commit from the frontier `parent`.
///
/// WITH fork choice: the duplicate-confirmed child whose block is buffered, or
/// `None` to wait. bm cannot roll back a commit, so it commits ONLY a confirmed
/// child — even a lone, uncontested child waits for 52%, because "the dead child
/// usually arrives first" and an unconfirmed lone child may be an abandoned
/// branch. A child confirmed by votes but not yet received (not in `slots`) also
/// waits — for repair to land its block.
///
/// WITHOUT fork choice (no stake data to confirm against): the lowest buffered
/// child of the frontier, in legacy parent-contiguous order.
fn select_next(
    fork_choice: Option<&Mutex<ForkChoice>>,
    slots: &BTreeMap<Slot, Slot>,
    parent: Slot,
) -> Option<Slot> {
    match fork_choice {
        Some(fc) => {
            let child = fc.lock().unwrap().confirmed_child(parent)?;
            slots.contains_key(&child).then_some(child)
        }
        None => slots
            .iter()
            .find_map(|(&slot, &parent_slot)| (parent_slot == parent).then_some(slot)),
    }
}

/// Peek completed buffered blocks in `(frontier, frontier + HARVEST_WINDOW]` and
/// fold their vote transactions into fork choice, so the canonical child of the
/// frontier can duplicate-confirm before bm commits it. Each completed slot is
/// peeked at most once (`harvested`), giving the accepted ~2× deshred of those
/// slots — cheap vs execution, and bounded to the window. Vote extraction is
/// ALT-free (votes carry their account in static keys), so peeking a slot bm has
/// not yet prepared sysvars/ALTs for is safe. The window lock is released by
/// `peek_entries` before fork choice is locked, so the two locks never nest.
fn harvest_votes(
    frontier: Slot,
    window: &ShredWindow,
    slots: &BTreeMap<Slot, Slot>,
    fork_choice: &Mutex<ForkChoice>,
    harvested: &mut HashSet<Slot>,
) {
    let hi = frontier.saturating_add(HARVEST_WINDOW);
    let pending: Vec<Slot> = slots
        .range(frontier.saturating_add(1)..=hi)
        .map(|(&slot, _)| slot)
        .filter(|slot| !harvested.contains(slot))
        .collect();
    for slot in pending {
        match window.peek_entries(slot) {
            Ok(Some(entries)) => {
                let mut fc = fork_choice.lock().unwrap();
                for entry in &entries {
                    for tx in &entry.transactions {
                        if let Some((voter, voted_slot, hash)) = oracle::vote_bank_hash_versioned(tx)
                        {
                            fc.add_vote(voter, voted_slot, hash);
                        }
                    }
                }
                drop(fc);
                harvested.insert(slot);
            }
            // Not complete yet (or just pruned) — retry on a later pass.
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(slot, %error, "vote-harvest peek failed");
            }
        }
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
    exec_pool: &ThreadPool,
    take_slot_ns: u64,
) -> Result<SlotOutcome, ReplayFeedError> {
    let mut profile = SlotProfile {
        take_slot_ns,
        ..SlotProfile::default()
    };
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
    let prepare_start = Instant::now();
    driver.prepare_slot(slot, parent_slot)?;
    profile.prepare_slot_ns = elapsed_ns(prepare_start);
    if let Some(hash) = block_hash {
        driver.record_block(slot, hash);
    }

    // One ALT loader per slot: snapshots this slot's SlotHashes for the table
    // activation/cooldown gating, shared cheaply (Arc) across every tx.
    let address_loader = driver.address_loader(slot);
    let sanitize = driver.sanitize_params();
    // Per-slot execution constants (parent blockhash + validity window), snapshot
    // once and shared by reference across the group's parallel executors.
    let exec_env = driver.slot_exec_env();
    // SIMD-83 gate is per-FeatureSet (stable across the slot): when active an
    // entry may legally write the same account from two transactions, sequenced
    // by the SVM, so the intra-entry conflict guard must not reject it.
    let relax_intrabatch_locks = driver.relax_intrabatch_locks();

    // Phase 1 — sanitize every entry, scan its votes for the oracle, and derive
    // its account-lock set (under SIMD-83 intra-entry conflicts are legal and
    // unioned; pre-SIMD-83 they hard-error as a dead block).
    let mut votes = Vec::new();
    let mut entry_txs: Vec<Vec<SanitizedTransaction>> = Vec::new();
    let mut entry_locks: Vec<EntryLocks> = Vec::new();
    for entry in entries {
        if entry.transactions.is_empty() {
            continue;
        }
        let sanitize_start = Instant::now();
        let txs = sanitize_and_verify_entry(entry, &address_loader, sanitize, pool)?;
        profile.sanitize_verify_ns = profile
            .sanitize_verify_ns
            .saturating_add(elapsed_ns(sanitize_start));
        let vote_start = Instant::now();
        for tx in &txs {
            if let Some(pair) = oracle::vote_bank_hash(tx) {
                votes.push(pair);
            }
        }
        profile.vote_scan_ns = profile.vote_scan_ns.saturating_add(elapsed_ns(vote_start));
        entry_locks.push(EntryLocks::from_entry(&txs, relax_intrabatch_locks)?);
        entry_txs.push(txs);
    }

    // Phase 2 — schedule entries into dependency levels. Entries sharing an
    // account where one writes land on different levels in slot order; entries on
    // the same level touch disjoint writable sets. Executing a level's entries in
    // parallel on `exec_pool` and committing them in any order therefore
    // reproduces the exact slot-ordered final state (the bank hash is over final
    // account values, schedule-independent), while exposing all the parallelism a
    // consecutive-run grouping left on the floor — independent entries that merely
    // straddle a conflict now run together. Levels execute in order; level L reads
    // the overlay state committed by levels < L (its only dependencies).
    let levels = schedule_levels(&entry_locks);
    let level_count = levels.iter().copied().max().map(|m| m + 1).unwrap_or(0);
    let mut buckets: Vec<Vec<Vec<SanitizedTransaction>>> = vec![Vec::new(); level_count];
    for (txs, &level) in entry_txs.into_iter().zip(levels.iter()) {
        buckets[level].push(txs);
    }
    for level_txs in buckets {
        if !level_txs.is_empty() {
            execute_and_commit_group(slot, driver, &exec_env, exec_pool, level_txs, &mut profile)?;
        }
    }

    // Freeze the slot: distribute fees, run incinerator, mark SlotHistory, then
    // compute + chain the bank hash. `block_hash` is the slot's last entry hash
    // (== agave's `last_blockhash`).
    let finalize_start = Instant::now();
    let computed_hash = match block_hash {
        Some(last_blockhash) => driver.finalize_slot(slot, parent_slot, last_blockhash)?,
        None => None,
    };
    profile.finalize_slot_ns = elapsed_ns(finalize_start);

    Ok(SlotOutcome {
        entry_count,
        tx_count,
        profile,
        computed_hash,
        votes,
    })
}

/// Execute one accumulated group's entries in parallel on `exec_pool`, then
/// commit them in entry order. The group's entries touch disjoint writable sets
/// (enforced by [`GroupLocks`]), so concurrent execution against the shared
/// pre-group overlay state yields byte-identical results to sequential
/// execution. The first error in entry order propagates (hard-halt parity with
/// agave's `first_err`).
fn execute_and_commit_group(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &crate::driver::SlotExecEnv,
    exec_pool: &ThreadPool,
    group_txs: Vec<Vec<SanitizedTransaction>>,
    profile: &mut SlotProfile,
) -> Result<(), ReplayFeedError> {
    let entry_count = group_txs.len() as u64;
    let execute_start = Instant::now();
    // par_iter preserves input order, so collecting keeps entry order for both
    // the first-error scan and the ordered commit.
    let results: Vec<Result<EntryExec, OverlayError>> = exec_pool.install(|| {
        group_txs
            .par_iter()
            .map(|txs| driver.execute_entry(exec_env, slot, txs))
            .collect()
    });
    let mut group = Vec::with_capacity(results.len());
    for result in results {
        group.push(result?);
    }
    profile.execute_ns = profile.execute_ns.saturating_add(elapsed_ns(execute_start));
    // Front-C instrumentation: the per-level critical path is the SLOWEST entry
    // in the level (the others overlap it on the pool). Summed across levels it
    // is the execute time a perfect (infinite-core, no-barrier) scheduler would
    // approach, so execute_svm_ns / critical_path_ns is the parallelism CEILING
    // available to a better scheduler vs the ~3.6x the level-barrier scheme gets.
    let mut level_max_svm = 0u64;
    for entry in &group {
        profile.execute_check_ns = profile.execute_check_ns.saturating_add(entry.check_ns);
        profile.execute_svm_ns = profile.execute_svm_ns.saturating_add(entry.svm_ns);
        profile.commit_collect_ns = profile.commit_collect_ns.saturating_add(entry.collect_ns);
        level_max_svm = level_max_svm.max(entry.svm_ns);
    }
    profile.critical_path_svm_ns = profile.critical_path_svm_ns.saturating_add(level_max_svm);
    profile.execute_batches = profile.execute_batches.saturating_add(entry_count);

    let commit_start = Instant::now();
    let applied = driver.commit_group(slot, group)?;
    profile.execute_commit_ns = profile
        .execute_commit_ns
        .saturating_add(elapsed_ns(commit_start));
    profile.apply_writes_ns = profile.apply_writes_ns.saturating_add(applied.ns);
    profile.apply_writes_calls = profile.apply_writes_calls.saturating_add(applied.calls);
    profile.staged_writes = profile.staged_writes.saturating_add(applied.staged_writes);
    profile.exec_groups = profile.exec_groups.saturating_add(1);
    Ok(())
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
    // On overflow drop the HIGHEST (furthest-ahead) slots, never the lowest.
    // Under confirmation gating the feed holds completed slots above the frontier
    // longer while their child confirms; the lowest of those is exactly the next
    // fork candidate replay is waiting on, so `pop_first` would strand the
    // frontier. The highest buffered slots are the least urgent (replay reaches
    // them last) and are cheaply re-obtained from turbine/repair if the backlog
    // ever recovers. A buffer this deep means replay has fallen catastrophically
    // behind real time — a separate go/no-go failure.
    while slots.len() > MAX_BUFFERED_SLOTS {
        slots.pop_last();
        stats.buffered_slots_dropped += 1;
    }
}

fn maybe_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
    fork_choice: Option<&Mutex<ForkChoice>>,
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

    // Fork-choice state (when active): the confirmed canonical tip, tree size, and
    // whether replay is holding for confirmation. `gate_waiting` is the benign
    // confirmation pause — distinct from `parent_stall`, which flags a missing
    // block. A confirmed child of the frontier that bm has not yet committed means
    // it is about to; no confirmed child while the buffer is non-empty means the
    // gate is waiting on votes/repair.
    let (fc_confirmed_tip, fc_tracked, gate_waiting) = match fork_choice {
        Some(fc) => {
            let guard = fc.lock().unwrap();
            let waiting = guard.confirmed_child(current_slot).is_none() && !slots.is_empty();
            (
                Some(guard.confirmed_tip()),
                Some(guard.tracked_slots()),
                waiting,
            )
        }
        None => (None, None, false),
    };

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
    counter!(REPLAY_TAKE_SLOT_NS).increment(stats.profile.take_slot_ns);
    counter!(REPLAY_PREPARE_SLOT_NS).increment(stats.profile.prepare_slot_ns);
    counter!(REPLAY_SANITIZE_VERIFY_NS).increment(stats.profile.sanitize_verify_ns);
    counter!(REPLAY_VOTE_SCAN_NS).increment(stats.profile.vote_scan_ns);
    counter!(REPLAY_EXECUTE_NS).increment(stats.profile.execute_ns);
    counter!(REPLAY_EXECUTE_CHECK_NS).increment(stats.profile.execute_check_ns);
    counter!(REPLAY_EXECUTE_SVM_NS).increment(stats.profile.execute_svm_ns);
    counter!(REPLAY_EXECUTE_COMMIT_NS).increment(stats.profile.execute_commit_ns);
    counter!(REPLAY_COMMIT_COLLECT_NS).increment(stats.profile.commit_collect_ns);
    counter!(REPLAY_APPLY_WRITES_NS).increment(stats.profile.apply_writes_ns);
    counter!(REPLAY_FINALIZE_SLOT_NS).increment(stats.profile.finalize_slot_ns);
    counter!(REPLAY_EXECUTE_BATCHES).increment(stats.profile.execute_batches);
    counter!(REPLAY_EXEC_GROUPS).increment(stats.profile.exec_groups);
    counter!(REPLAY_APPLY_WRITES_CALLS).increment(stats.profile.apply_writes_calls);
    counter!(REPLAY_STAGED_WRITES).increment(stats.profile.staged_writes);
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
    gauge!(REPLAY_GATE_WAITING).set(gate_waiting as u8 as f64);
    if let Some(confirmed_tip) = fc_confirmed_tip {
        gauge!(FORKCHOICE_CONFIRMED_TIP).set(confirmed_tip as f64);
    }
    if let Some(tracked) = fc_tracked {
        gauge!(FORKCHOICE_TRACKED_SLOTS).set(tracked as f64);
    }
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
        execute_batches = stats.profile.execute_batches,
        exec_groups = stats.profile.exec_groups,
        staged_writes = stats.profile.staged_writes,
        take_slot_ms = ns_to_ms(stats.profile.take_slot_ns),
        prepare_slot_ms = ns_to_ms(stats.profile.prepare_slot_ns),
        sanitize_verify_ms = ns_to_ms(stats.profile.sanitize_verify_ns),
        vote_scan_ms = ns_to_ms(stats.profile.vote_scan_ns),
        execute_ms = ns_to_ms(stats.profile.execute_ns),
        execute_check_ms = ns_to_ms(stats.profile.execute_check_ns),
        execute_svm_ms = ns_to_ms(stats.profile.execute_svm_ns),
        critical_path_svm_ms = ns_to_ms(stats.profile.critical_path_svm_ns),
        parallelism_ceiling = (stats.profile.execute_svm_ns as f64
            / (stats.profile.critical_path_svm_ns.max(1) as f64)),
        execute_commit_ms = ns_to_ms(stats.profile.execute_commit_ns),
        commit_collect_ms = ns_to_ms(stats.profile.commit_collect_ns),
        apply_writes_ms = ns_to_ms(stats.profile.apply_writes_ns),
        finalize_slot_ms = ns_to_ms(stats.profile.finalize_slot_ns),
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
    stats.profile = SlotProfile::default();
    stats.last_log = Instant::now();
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

fn ns_to_ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_fork_flags_a_dead_branch_wedge() {
        // Frontier stuck at 955 (followed the minority branch 952→953→954→955).
        // The canonical sibling 957 forks from 952, which is below the frontier.
        let mut slots = BTreeMap::new();
        slots.insert(957, 952); // canonical child of 952, numbered above the frontier
        slots.insert(958, 957);
        slots.insert(960, 958);
        assert_eq!(detect_fork(&slots, 955), Some((957, 952)));
    }

    #[test]
    fn detect_fork_ignores_a_healthy_forward_buffer() {
        // Frontier at 955; every buffered slot descends from the frontier or
        // higher (normal catch-up backlog) — no slot forks from below it.
        let mut slots = BTreeMap::new();
        slots.insert(956, 955);
        slots.insert(957, 956);
        slots.insert(958, 957);
        assert_eq!(detect_fork(&slots, 955), None);
    }

    #[test]
    fn detect_fork_ignores_a_buffered_dead_fork_below_the_frontier() {
        // A minority sibling that is itself BELOW the frontier (e.g. bm already
        // moved past the fork point on the canonical branch) is not a wedge — it
        // is just stale buffer, trimmed elsewhere. detect_fork only fires for a
        // sibling numbered ABOVE the frontier (the chain continuing past us).
        let mut slots = BTreeMap::new();
        slots.insert(953, 952); // below frontier 955
        assert_eq!(detect_fork(&slots, 955), None);
    }

    use std::collections::HashMap;

    use solana_hash::Hash;
    use solana_pubkey::Pubkey;

    fn stakes_10() -> (HashMap<Pubkey, u64>, u64) {
        let mut m = HashMap::new();
        for i in 0..10u8 {
            m.insert(Pubkey::new_from_array([i; 32]), 10);
        }
        (m, 100)
    }
    fn confirm(fc: &Mutex<ForkChoice>, slot: Slot, voters: u8) {
        let mut g = fc.lock().unwrap();
        for i in 0..voters {
            g.add_vote(Pubkey::new_from_array([i; 32]), slot, Hash::new_from_array([1; 32]));
        }
    }

    #[test]
    fn legacy_select_next_takes_lowest_child() {
        // No fork choice → lowest buffered child of the frontier, contiguous order.
        let mut slots = BTreeMap::new();
        slots.insert(101, 100);
        slots.insert(102, 100); // sibling; lower (101) must win
        slots.insert(103, 101);
        assert_eq!(select_next(None, &slots, 100), Some(101));
        // Nothing descends from 104 → wait.
        assert_eq!(select_next(None, &slots, 104), None);
    }

    #[test]
    fn gated_select_next_waits_until_confirmed() {
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        let mut slots = BTreeMap::new();
        slots.insert(101, 100);
        fc.lock().unwrap().insert(101, 100);
        // Buffered but unconfirmed → the gate holds (a lone child is NOT enough).
        assert_eq!(select_next(Some(&fc), &slots, 100), None);
        confirm(&fc, 101, 6); // 60 stake > 52
        assert_eq!(select_next(Some(&fc), &slots, 100), Some(101));
    }

    #[test]
    fn gated_select_next_skips_dead_branch_for_canonical_sibling() {
        // The wedge scenario: frontier 952; bm buffered a dead child 953 and the
        // canonical 957 (which skipped 954-956). Votes confirm only 957, so the
        // gate selects 957 and never the lower dead 953.
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(952, stakes, total));
        let mut slots = BTreeMap::new();
        for (slot, parent) in [(953u64, 952u64), (957, 952)] {
            slots.insert(slot, parent);
            fc.lock().unwrap().insert(slot, parent);
        }
        confirm(&fc, 957, 6);
        assert_eq!(select_next(Some(&fc), &slots, 952), Some(957));
    }

    #[test]
    fn gated_select_next_waits_for_confirmed_block_to_arrive() {
        // A child can confirm from votes before its own block is received; the gate
        // must still wait (we cannot replay a block we do not have).
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        let slots = BTreeMap::new(); // 101's block not buffered yet
        fc.lock().unwrap().insert(101, 100);
        confirm(&fc, 101, 6);
        assert_eq!(select_next(Some(&fc), &slots, 100), None);
    }
}
