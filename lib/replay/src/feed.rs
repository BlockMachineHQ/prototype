use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::{counter, gauge};
// HARVEST_WINDOW — the vote-acceptance window above the frontier — is defined
// once in `bm_shred::fork_choice`, shared with the gossip vote listener's gate.
use bm_shred::fork_choice::HARVEST_WINDOW;
use bm_shred::{ForkChoice, ShredFilterState, ShredWindow, SlotComplete};
use crossbeam_channel::{
    Receiver, RecvTimeoutError, Sender, TrySendError, bounded, never, unbounded,
};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
#[cfg(test)]
use serde::Serialize;
#[cfg(test)]
use solana_account::ReadableAccount;
use solana_clock::Slot;
use solana_entry::entry::{self, Entry, EntrySlice, EntryType, UnverifiedSignatures};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_transaction::sanitized::{MessageHash, SanitizedTransaction};
use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;
use thiserror::Error;

use crate::alt::StoreAddressLoader;
use crate::driver::{EntryExec, ReplayDriver, SanitizeParams};
use crate::kernel::{ReplayBlockResult, ReplayKernel, ReplayResources};
use crate::locks::{EntryLocks, LockError, critical_path_dag_ns};
use crate::metrics::{
    BANKHASH_CLUSTER_ONLY, BANKHASH_COMPUTED, BANKHASH_COMPUTED_UNRECONCILED,
    BANKHASH_DISAGREEMENTS, BANKHASH_MATCHED, BANKHASH_MISMATCHED, BANKHASH_OLDEST_UNRECONCILED,
    BANKHASH_PENDING, BANKHASH_RECONCILED, BM_FATAL, CATCHUP_ETA_SECONDS, CATCHUP_PROGRESS_RATIO,
    CATCHUP_SECONDS, FORKCHOICE_CONFIRMED_TIP, FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE,
    FORKCHOICE_HEAVIEST_TIP, FORKCHOICE_THRESHOLD_STAKE, FORKCHOICE_TRACKED_SLOTS,
    FORKCHOICE_UNKNOWN_EPOCH_VOTES, OVERLAY_BASE_CACHE_EVICTS, OVERLAY_BASE_CACHE_HIT,
    OVERLAY_BASE_CACHE_MISS, OVERLAY_BASE_CACHE_SEED, OVERLAY_DELTA_ALIVE_BYTES,
    OVERLAY_DELTA_ALLOCATIONS, OVERLAY_DELTA_CAPACITY_BYTES, OVERLAY_DELTA_OCCUPIED_SLOT_BYTES,
    OVERLAY_DELTA_PENDING_FREE_BYTES, OVERLAY_DELTA_READ_RETRIES, OVERLAY_DELTA_REUSED_ALLOCATIONS,
    OVERLAY_DELTA_SEGMENTS, OVERLAY_FLUSH_BACKLOG, OVERLAY_FLUSH_COMMIT_NS, OVERLAY_FLUSH_ERROR,
    OVERLAY_GET_BASE, OVERLAY_GET_HOT, OVERLAY_HOT_ACCOUNTS, REPLAY_APPLY_WRITES_CALLS,
    REPLAY_APPLY_WRITES_NS, REPLAY_BUFFERED_DROPPED, REPLAY_BUFFERED_SLOTS,
    REPLAY_CHECKPOINT_SEAL_NS, REPLAY_COMMIT_COLLECT_NS, REPLAY_COMPLETED_SEEN,
    REPLAY_CRITICAL_PATH_DAG_NS, REPLAY_DAG_CALC_NS, REPLAY_DURABLE_FRONTIER, REPLAY_ENTRIES,
    REPLAY_ENTRY_LOCKS_NS, REPLAY_EXEC_GROUPS, REPLAY_EXEC_POOL_THREADS, REPLAY_EXECUTE_BATCHES,
    REPLAY_EXECUTE_CHECK_NS, REPLAY_EXECUTE_COMMIT_NS, REPLAY_EXECUTE_NS, REPLAY_EXECUTE_SVM_NS,
    REPLAY_EXECUTED_FRONTIER, REPLAY_FEED_DISPATCH_NS, REPLAY_FINALIZE_SLOT_NS,
    REPLAY_FIRST_GAP_ABOVE_FRONTIER, REPLAY_FRONTIER_STALL_SECONDS, REPLAY_GATE_WAITING,
    REPLAY_HARVEST_VOTES_NS, REPLAY_HARVEST_WINDOW_BUFFERED, REPLAY_HEARTBEAT,
    REPLAY_HOUSEKEEPING_NS, REPLAY_LAG_SLOTS, REPLAY_ORACLE_RECONCILE_NS,
    REPLAY_ORACLE_RECONCILED_FRONTIER, REPLAY_PARENT_STALL, REPLAY_PREPARE_SLOT_NS,
    REPLAY_SANITIZE_VERIFY_NS, REPLAY_SLOTS, REPLAY_SLOTS_PER_SEC, REPLAY_STAGED_WRITES,
    REPLAY_STALE_SETS, REPLAY_SVM_LOAD_COUNT, REPLAY_SVM_LOAD_NS, REPLAY_TAKE_SLOT_NS,
    REPLAY_TRANSACTIONS, REPLAY_VOTE_SCAN_NS, REPLAY_VOTE_TIMESTAMP_NS, STORE_DISK_AVAILABLE_BYTES,
    TIP_SLOTS_PER_SEC,
};
use crate::oracle::{self, Oracle, Reconcile};
use crate::overlay::OverlayError;
use crate::scheduler::Scheduler;

/// Recv wait on the completion channel; also the gate-recheck cadence while the
/// channel is idle. 100 ms (was 500) so a child confirmed by the gossip vote
/// listener between SlotCompletes is committed within ~a tick instead of waiting
/// for the next completion. Costless during catch-up (the channel is never idle
/// there) and cheap at tip-hold (the Timeout pass re-peeks nothing — `harvested`
/// guards — so it is one fork-choice lock + a window range scan).
const RECV_TIMEOUT: Duration = Duration::from_millis(100);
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
/// Cores held back from the auto-sized `bmReplayExec` pool for gossip / shred
/// ingest / repair / the verify pool, so parallel execution doesn't starve them.
const REPLAY_EXEC_RESERVE_THREADS: usize = 2;
const RATE_EMA_ALPHA: f64 = 0.3;
const CAUGHT_UP_LAG_SLOTS: Slot = 50;
/// Slots of forward prefilter headroom beyond the observed tip. The tip estimate
/// (gossip votes) LAGS the true shred tip by a few slots, so admit turbine a
/// little past it; nothing valid exists further ahead (no leader has produced it)
/// and sigverify/shred-version reject anything spurious, so a generous margin
/// only ever widens the *accept* range, never lands garbage on disk. Kept tip-
/// relative (not unbounded) only so this pre-sigverify gate still drops far-future
/// spam before it costs sigverify cycles. See docs/design/continuous-spool-to-tip.md.
const FORWARD_TIP_MARGIN: Slot = 1024;
/// Floor for the forward prefilter window above the replay frontier, used before
/// the tip estimate has warmed (0). Preserves the pre-tip-tracking lookahead.
const MIN_FORWARD_SLOTS: Slot = 1024;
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

struct HarvestRequest {
    frontier: Slot,
    slots: Vec<Slot>,
}

struct ParsedHarvest {
    slot: Slot,
    votes: Vec<(Pubkey, Slot)>,
}

struct HarvestResult {
    frontier: Slot,
    elapsed_ns: u64,
    parsed: Vec<ParsedHarvest>,
    retryable: bool,
}

struct HarvestWorker {
    request_tx: Option<Sender<HarvestRequest>>,
    result_rx: Receiver<HarvestResult>,
    thread: Option<JoinHandle<()>>,
    cancel: Arc<AtomicBool>,
}

impl HarvestWorker {
    fn spawn(window: ShredWindow) -> std::io::Result<Self> {
        // Exactly one request may be queued while one is being parsed. The feed
        // tracks one in-flight request, so this is normally empty; the bound is
        // defense in depth against retaining window snapshots during shutdown.
        let (request_tx, request_rx) = bounded::<HarvestRequest>(1);
        let (result_tx, result_rx) = unbounded::<HarvestResult>();
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = cancel.clone();
        let thread = Builder::new()
            .name("bmReplayHarvest".into())
            .spawn(move || {
                while let Ok(request) = request_rx.recv() {
                    let start = Instant::now();
                    let frontier = request.frontier;
                    let mut parsed = Vec::with_capacity(request.slots.len());
                    let mut retryable = false;
                    for slot in request.slots {
                        if worker_cancel.load(Ordering::Relaxed) {
                            return;
                        }
                        match window.peek_entries(slot) {
                            Ok(Some(entries)) => {
                                let votes: Vec<(Pubkey, Slot)> = entries
                                    .iter()
                                    .flat_map(|entry| entry.transactions.iter())
                                    .filter_map(|tx| {
                                        oracle::vote_bank_hash_versioned(tx)
                                            .map(|(voter, voted_slot, _)| (voter, voted_slot))
                                    })
                                    .collect();
                                parsed.push(ParsedHarvest { slot, votes });
                            }
                            Ok(None) => retryable = true,
                            Err(error) => {
                                tracing::debug!(slot, %error, "vote-harvest peek failed");
                                retryable = true;
                            }
                        }
                    }

                    if result_tx
                        .send(HarvestResult {
                            frontier,
                            elapsed_ns: elapsed_ns(start),
                            parsed,
                            retryable,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            })?;
        Ok(Self {
            request_tx: Some(request_tx),
            result_rx,
            thread: Some(thread),
            cancel,
        })
    }

    fn request(&mut self, request: HarvestRequest) -> Result<(), ()> {
        self.request_tx
            .as_ref()
            .ok_or(())?
            .try_send(request)
            .map_err(|_| ())
    }
}

impl Drop for HarvestWorker {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.request_tx.take();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            tracing::error!("replay vote-harvest worker panicked; inline fallback was enabled");
        }
    }
}

struct HarvestState {
    worker: Option<HarvestWorker>,
    harvested: HashSet<Slot>,
    in_flight: bool,
    retry_not_before: Option<Instant>,
}

pub(crate) struct DagJob {
    pub(crate) entry_locks: Vec<EntryLocks>,
    pub(crate) svm_ns_by_entry: Vec<u64>,
}

struct DagResult {
    entry_ns: u64,
    calc_ns: u64,
}

struct DagWork {
    job: DagJob,
    profile: SlotProfile,
}

fn calculate_dag(job: DagJob) -> DagResult {
    let start = Instant::now();
    let entry_ns = critical_path_dag_ns(&job.entry_locks, &job.svm_ns_by_entry);
    DagResult {
        entry_ns,
        calc_ns: elapsed_ns(start),
    }
}

struct DagWorker {
    job_tx: Option<Sender<DagWork>>,
    result_rx: Receiver<SlotProfile>,
    thread: Option<JoinHandle<()>>,
}

impl DagWorker {
    fn spawn() -> std::io::Result<Self> {
        let (job_tx, job_rx) = bounded::<DagWork>(1);
        let (result_tx, result_rx) = unbounded::<SlotProfile>();
        let thread = Builder::new().name("bmReplayStats".into()).spawn(move || {
            while let Ok(mut work) = job_rx.recv() {
                let result = calculate_dag(work.job);
                work.profile.critical_path_dag_ns = result.entry_ns;
                work.profile.dag_calc_ns = result.calc_ns;
                if result_tx.send(work.profile).is_err() {
                    break;
                }
            }
        })?;
        Ok(Self {
            job_tx: Some(job_tx),
            result_rx,
            thread: Some(thread),
        })
    }
}

impl Drop for DagWorker {
    fn drop(&mut self) {
        self.job_tx.take();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            tracing::error!("replay stats worker panicked; inline DAG calculation was enabled");
        }
    }
}

struct DagState {
    worker: Option<DagWorker>,
}

type StaticTransaction = RuntimeTransaction<SanitizedVersionedTransaction>;

impl DagState {
    fn new() -> (Self, Receiver<SlotProfile>) {
        let worker = match DagWorker::spawn() {
            Ok(worker) => Some(worker),
            Err(error) => {
                tracing::error!(%error, "could not spawn replay stats worker; using inline DAG calculation");
                None
            }
        };
        tracing::info!(
            dag_calc = if worker.is_some() { "worker" } else { "inline" },
            "replay stats worker ready"
        );
        let results = worker
            .as_ref()
            .map(|worker| worker.result_rx.clone())
            .unwrap_or_else(never);
        (Self { worker }, results)
    }

    fn submit(&mut self, job: DagJob, profile: SlotProfile) -> Option<SlotProfile> {
        if let Some(worker) = &mut self.worker {
            match worker
                .job_tx
                .as_ref()
                .expect("live worker has sender")
                .try_send(DagWork { job, profile })
            {
                Ok(()) => return None,
                Err(TrySendError::Full(mut work)) => {
                    let result = calculate_dag(work.job);
                    work.profile.critical_path_dag_ns = result.entry_ns;
                    work.profile.dag_calc_ns = result.calc_ns;
                    return Some(work.profile);
                }
                Err(TrySendError::Disconnected(mut work)) => {
                    tracing::error!(
                        "replay stats worker stopped; falling back to inline DAG calculation"
                    );
                    self.worker.take();
                    let result = calculate_dag(work.job);
                    work.profile.critical_path_dag_ns = result.entry_ns;
                    work.profile.dag_calc_ns = result.calc_ns;
                    return Some(work.profile);
                }
            }
        }
        let result = calculate_dag(job);
        let mut profile = profile;
        profile.critical_path_dag_ns = result.entry_ns;
        profile.dag_calc_ns = result.calc_ns;
        Some(profile)
    }

    fn finish(&mut self) {
        self.worker.take();
    }
}

impl HarvestState {
    fn new(window: ShredWindow) -> Self {
        let worker = match HarvestWorker::spawn(window) {
            Ok(worker) => Some(worker),
            Err(error) => {
                tracing::error!(%error, "could not spawn replay vote harvester; using inline harvest");
                None
            }
        };
        tracing::info!(
            harvest = if worker.is_some() { "worker" } else { "inline" },
            "replay vote harvester ready"
        );
        Self {
            worker,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        }
    }

    fn results(&self) -> Receiver<HarvestResult> {
        self.worker
            .as_ref()
            .map(|worker| worker.result_rx.clone())
            .unwrap_or_else(never)
    }

    fn disable_worker(&mut self) {
        self.in_flight = false;
        if self.worker.take().is_some() {
            tracing::error!("replay vote-harvest worker stopped; falling back to inline harvest");
        }
    }

    fn run_or_request(
        &mut self,
        frontier: Slot,
        window: &ShredWindow,
        slots: &BTreeMap<Slot, Slot>,
        fork_choice: &Mutex<ForkChoice>,
    ) -> u64 {
        let hi = frontier.saturating_add(HARVEST_WINDOW);
        let window_slots: Vec<(Slot, Slot)> = slots
            .range(frontier.saturating_add(1)..=hi)
            .map(|(&slot, &parent)| (slot, parent))
            .collect();

        // Keep edge repair synchronous and atomic with selection. Parsing is the
        // expensive part; these idempotent inserts are cheap and must precede
        // next_action so a worker result can never relink stale edges after root
        // advance.
        {
            let mut fc = fork_choice.lock().unwrap();
            for &(slot, parent) in &window_slots {
                fc.insert(slot, parent);
            }
        }

        if let Some(worker) = &mut self.worker {
            if self.in_flight
                || self
                    .retry_not_before
                    .is_some_and(|not_before| Instant::now() < not_before)
            {
                return 0;
            }
            let candidates: Vec<Slot> = window_slots
                .iter()
                .map(|(slot, _)| *slot)
                .filter(|slot| !self.harvested.contains(slot))
                .collect();
            if candidates.is_empty() {
                return 0;
            }
            match worker.request(HarvestRequest {
                frontier,
                slots: candidates,
            }) {
                Ok(()) => {
                    self.in_flight = true;
                    return 0;
                }
                Err(()) => self.disable_worker(),
            }
        }

        let start = Instant::now();
        harvest_votes_inline(
            frontier,
            window,
            &window_slots,
            fork_choice,
            &mut self.harvested,
        );
        elapsed_ns(start)
    }

    fn apply_result(
        &mut self,
        result: HarvestResult,
        frontier: Slot,
        fork_choice: &Mutex<ForkChoice>,
    ) -> u64 {
        self.in_flight = false;
        self.retry_not_before = result.retryable.then(|| Instant::now() + RECV_TIMEOUT);
        if result.frontier != frontier {
            return result.elapsed_ns;
        }
        for parsed in result.parsed {
            let mut fc = fork_choice.lock().unwrap();
            if fc.root() != frontier {
                return result.elapsed_ns;
            }
            for (voter, voted_slot) in parsed.votes {
                fc.add_vote(voter, voted_slot);
            }
            drop(fc);
            self.harvested.insert(parsed.slot);
        }
        result.elapsed_ns
    }

    fn frontier_advanced(&mut self, frontier: Slot, fork_choice: &ForkChoice) {
        // set_root drops disconnected subtrees AND their vote weights. Forget
        // dedup state for those pruned slots so a later repair/relink reparses
        // their votes; descendants that survived under the new root remain
        // deduplicated.
        self.harvested
            .retain(|slot| *slot > frontier && fork_choice.contains_slot(*slot));
        self.retry_not_before = None;
    }
}

/// Forward extent of the prefilter window: keep accepting live turbine all the way
/// to the observed tip (+ margin) so the `[frontier, tip]` gap spools continuously
/// and replay drains it from below — instead of clipping to `frontier + 1024` and
/// discarding the band the download opened up, only to re-fetch it via repair.
/// Floored at `frontier + MIN_FORWARD_SLOTS` so a not-yet-warmed tip (0) still
/// admits the immediate lookahead. Shared with the bootstrap hand-off, which seeds
/// `max_slot` from the spool's RPC tip. See docs/design/continuous-spool-to-tip.md.
pub fn forward_prefilter_max(tip: Slot, frontier: Slot) -> Slot {
    tip.saturating_add(FORWARD_TIP_MARGIN)
        .max(frontier.saturating_add(MIN_FORWARD_SLOTS))
}

#[derive(Debug, Error)]
pub(crate) enum ReplayFeedError {
    #[error("completed slot {slot} missing from shred window")]
    MissingCompletedSlot { slot: Slot },
    /// The SVM panicked replaying a slot. `catch_unwind` converts the unwind into
    /// this fatal error rather than swallowing it — a slot that does not replay is
    /// a hard halt, not a skip (fidelity discipline).
    #[error("slot {slot} replay panicked")]
    SlotReplayPanicked { slot: Slot },
    /// A SUPPORTED epoch boundary failed while mutating durable/published state
    /// (artifact publication, catalog/leader installation). Distinct from the
    /// clean `FeedControl::EpochBoundary` halt: an intentionally unsupported
    /// transition stops BEFORE the boundary with exit zero, while this is a
    /// storage/integrity failure that must be fatal, never reported as a clean
    /// scope limit.
    #[error("epoch boundary at slot {slot} failed: {error}")]
    EpochAdvance { slot: Slot, error: String },
    /// `advance_epoch` panicked (leader-schedule build, stake activation,
    /// sigverify extension). Caught like an SVM panic so the feed thread never
    /// dies silently with `exit`/`fatal` unset (P0-9 boundary containment).
    #[error("epoch boundary advance panicked at slot {slot}")]
    EpochAdvancePanicked { slot: Slot },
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
    /// Block verification failed: the PoH entry-hash chain, the tick structure,
    /// or a transaction signature did not verify. Fatal, mirroring agave's
    /// `confirm_slot_entries` (`ledger/src/blockstore_processor.rs:1734`), which
    /// refuses to freeze a block whose entries fail verification
    /// (`BlockError::InvalidEntryHash` / tick errors / sigverify failure).
    #[error("block verification failed for slot {slot}: {reason}")]
    BlockVerify { slot: Slot, reason: &'static str },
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
#[derive(Clone, Copy, Default)]
pub(crate) struct SlotProfile {
    pub(crate) take_slot_ns: u64,
    pub(crate) prepare_slot_ns: u64,
    pub(crate) sanitize_verify_ns: u64,
    pub(crate) vote_scan_ns: u64,
    pub(crate) execute_ns: u64,
    pub(crate) execute_check_ns: u64,
    pub(crate) execute_svm_ns: u64,
    /// Phase 0: nanoseconds of `execute_svm_ns` spent in the store load path
    /// (the SVM callback's `OverlayStore::get`), and the load count. Load
    /// fraction = svm_load_ns / execute_svm_ns sizes the W2 read cache.
    pub(crate) svm_load_ns: u64,
    pub(crate) svm_load_count: u64,
    /// Phase 0: the true-DAG critical path — the longest weighted (svm_ns)
    /// write-conflict chain through the slot. This is the execution floor the
    /// dataflow scheduler approaches. True-DAG ceiling = execute_svm_ns /
    /// critical_path_dag_ns.
    pub(crate) critical_path_dag_ns: u64,
    /// T0: previously-untimed feed-thread-serial residue, itemized so the
    /// timed stages sum to ~the whole slot wall (what's left is genuine idle /
    /// gate wait). entry_locks_ns: Phase-1 per-entry lock-set builds.
    /// dag_calc_ns: computing the entry DAG critical path after execute.
    pub(crate) entry_locks_ns: u64,
    pub(crate) dag_calc_ns: u64,
    /// T0: per-pass feed-loop residue outside kernel execution. harvest_votes_ns
    /// accumulates across selection passes (including Wait passes), so per-slot
    /// division is amortized. oracle_reconcile_ns: `reconcile_oracle` (hash
    /// record + vote tally + retro reconciliation). checkpoint_seal_ns: the
    /// pending-oracle `checkpoint_blob` bincode + `seal_slot` handoff (added by
    /// Backlog #6 — measured here for the first time). housekeeping_ns:
    /// set_slot / flush-error check / prefilter root / window prune /
    /// fork-choice root / harvested retain.
    pub(crate) harvest_votes_ns: u64,
    pub(crate) oracle_reconcile_ns: u64,
    pub(crate) checkpoint_seal_ns: u64,
    pub(crate) housekeeping_ns: u64,
    pub(crate) execute_commit_ns: u64,
    pub(crate) commit_collect_ns: u64,
    pub(crate) apply_writes_ns: u64,
    /// S5: wall time the feed thread spends in the dataflow dispatch loop
    /// *excluding* the blocking `done_rx.recv()` (which is genuine parallel
    /// handler time) — i.e. profile accumulation + `Scheduler::finish` +
    /// `dispatch_runnable`. This is the residual feed-thread-serial cost after S2
    /// moved commit onto the handlers; `feed_dispatch_ns / execute_ns` is the
    /// fraction of the slot wall the single feed thread still serializes.
    pub(crate) feed_dispatch_ns: u64,
    pub(crate) finalize_slot_ns: u64,
    pub(crate) execute_batches: u64,
    pub(crate) exec_groups: u64,
    pub(crate) apply_writes_calls: u64,
    pub(crate) staged_writes: u64,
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
        self.svm_load_ns = self.svm_load_ns.saturating_add(other.svm_load_ns);
        self.svm_load_count = self.svm_load_count.saturating_add(other.svm_load_count);
        self.critical_path_dag_ns = self
            .critical_path_dag_ns
            .saturating_add(other.critical_path_dag_ns);
        self.entry_locks_ns = self.entry_locks_ns.saturating_add(other.entry_locks_ns);
        self.dag_calc_ns = self.dag_calc_ns.saturating_add(other.dag_calc_ns);
        self.harvest_votes_ns = self.harvest_votes_ns.saturating_add(other.harvest_votes_ns);
        self.oracle_reconcile_ns = self
            .oracle_reconcile_ns
            .saturating_add(other.oracle_reconcile_ns);
        self.checkpoint_seal_ns = self
            .checkpoint_seal_ns
            .saturating_add(other.checkpoint_seal_ns);
        self.housekeeping_ns = self.housekeeping_ns.saturating_add(other.housekeeping_ns);
        self.execute_commit_ns = self
            .execute_commit_ns
            .saturating_add(other.execute_commit_ns);
        self.commit_collect_ns = self
            .commit_collect_ns
            .saturating_add(other.commit_collect_ns);
        self.apply_writes_ns = self.apply_writes_ns.saturating_add(other.apply_writes_ns);
        self.feed_dispatch_ns = self.feed_dispatch_ns.saturating_add(other.feed_dispatch_ns);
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
    async_profiles: Receiver<SlotProfile>,
    /// Frontier-advance tracker (single source of truth, shared by the periodic
    /// `frontier_stall_seconds` metric AND the run-loop wedge check). Updated the
    /// instant the frontier advances in `replay_ready_slots`; NOT reset per log
    /// interval. A long elapsed here is a benign confirmation wait, or — near
    /// `STALL_WEDGE_TIMEOUT` — a genuine wedge.
    last_advance_at: Instant,
}

impl FeedStats {
    fn new(initial_slot: Slot, async_profiles: Receiver<SlotProfile>) -> Self {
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
            async_profiles,
            last_advance_at: Instant::now(),
        }
    }

    fn drain_async_profiles(&mut self) {
        while let Ok(profile) = self.async_profiles.try_recv() {
            self.profile.add(profile);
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
/// dropped (the decode→feed completion channel is unbounded, but an undrained
/// backlog would otherwise sit unseen until hand-off — the collector keeps the
/// (slot → parent) seed current). At hand-off the caller joins this and feeds the map to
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
    fork_choice: Arc<Mutex<ForkChoice>>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
    legacy_stake_weights: Option<(HashMap<Pubkey, u64>, u64)>,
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
                fatal,
                exec_threads,
                legacy_stake_weights,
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
    fork_choice: Arc<Mutex<ForkChoice>>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
    legacy_stake_weights: Option<(HashMap<Pubkey, u64>, u64)>,
) {
    let pool = ThreadPoolBuilder::new()
        .num_threads(REPLAY_VERIFY_THREADS)
        .thread_name(|i| format!("bmReplayVerify{i:02}"))
        .build()
        .expect("build replay verification thread pool");
    // Shared execution width: the dataflow scheduler uses this many scoped
    // handlers, and finalize_slot uses the Rayon pool for its lattice fold.
    // Auto-size to the box minus a small reserve for ingest/repair/verification.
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
    // Emit once: a gauge persists in the registry, so a single set is enough.
    gauge!(REPLAY_EXEC_POOL_THREADS).set(exec_thread_count as f64);
    tracing::info!(exec_threads = exec_thread_count, "replay execution ready");
    // Seeded from the spool collector at the parallel-bootstrap hand-off: every
    // slot the window completed while the snapshot downloaded. Empty on a plain
    // (serial) start.
    let mut slots: BTreeMap<Slot, Slot> = initial;
    let (mut dag, async_profiles) = DagState::new();
    let mut stats = FeedStats::new(driver.current_slot(), async_profiles);

    // Vote oracle: cluster-attested bank hashes vs bm's computed ones, weighted
    // by the frozen epoch stakes so a slot reconciles only once vote accounts
    // holding > DUPLICATE_THRESHOLD (52%) of stake agree on a hash — not on the
    // first vote seen. The floor is the snapshot slot — votes for earlier slots
    // are irrelevant. Seed it with the snapshot slot's manifest hash so the first
    // cluster votes (which lag, referencing recent slots) cross-check it too.
    let epoch_stake_catalog = driver.epoch_stake_catalog();
    let oracle_blob = driver.store.checkpoint_section(oracle::CHECKPOINT_SECTION);
    let mut oracle = match (driver.store.checkpoint_slot(), oracle_blob) {
        (Some(_), Some(blob)) => {
            match Oracle::restore_with_catalog(
                &blob,
                driver.current_slot(),
                epoch_stake_catalog.clone(),
                legacy_stake_weights.as_ref(),
            ) {
                Ok(oracle) => {
                    tracing::info!(
                        pending = oracle.pending(),
                        reconciled_frontier = oracle.reconciled_frontier(),
                        "restored pending bank-hash oracle state"
                    );
                    oracle
                }
                Err(error) => {
                    tracing::error!(%error, "replay feed halted — invalid oracle checkpoint");
                    fatal_halt(&exit, &fatal, "oracle_checkpoint");
                    return;
                }
            }
        }
        // Schema v8 forward checkpoints MUST carry pending oracle state. There
        // is no shipped compatibility case: accepting absence would silently
        // forget unreconciled computed hashes after restart (audit P0-1).
        (Some(checkpoint_slot), None) => {
            tracing::error!(checkpoint_slot, "forward checkpoint has no oracle section");
            fatal_halt(&exit, &fatal, "oracle_checkpoint");
            return;
        }
        (None, Some(_)) => {
            tracing::error!("oracle section present without a store checkpoint");
            fatal_halt(&exit, &fatal, "oracle_checkpoint");
            return;
        }
        (None, None) => {
            let mut oracle = Oracle::new_with_catalog(driver.current_slot(), epoch_stake_catalog);
            let (head_slot, head_hash) = driver.chain_head();
            oracle.observe_computed(head_slot, head_hash);
            oracle
        }
    };

    // Vote-driven fork choice: replay only commits a child of the frontier once
    // cluster votes duplicate-confirm it, so bm never follows a dead/abandoned
    // branch. Seed it with the spool's (slot → parent) edges so the tree is whole
    // before the first selection.
    {
        let mut guard = fork_choice.lock().unwrap();
        for (&slot, &parent) in &slots {
            guard.insert(slot, parent);
        }
    }
    let mut harvest = HarvestState::new(window.clone());

    // Drop any seeded slots at/below the snapshot slot + cap the buffer, then
    // replay whatever is already parent-contiguous from the snapshot slot before
    // blocking on the live stream. With a spool seed nothing is usually ready yet
    // (the `[S, T0]` seed gap gates progress until repair fills it), but a seed
    // with no gap replays immediately rather than stalling until the next signal.
    trim_slots(&mut slots, driver.current_slot(), &mut stats);
    match replay_ready_slots(
        &mut slots,
        &window,
        &driver,
        &filter,
        &pool,
        &exec_pool,
        exec_thread_count,
        &mut stats,
        &mut oracle,
        &fork_choice,
        &mut harvest,
        &mut dag,
        &tip,
    ) {
        Ok(FeedControl::Continue) => {}
        Ok(FeedControl::EpochBoundary { slot, epoch }) => {
            halt_at_epoch_boundary(&driver, slot, epoch, &exit);
            flush_metrics(
                &mut stats,
                &slots,
                &driver,
                &oracle,
                &fork_choice,
                &tip,
                &mut dag,
            );
            return;
        }
        Err(error) => {
            tracing::error!(%error, "replay feed halted — fatal divergence");
            fatal_halt(&exit, &fatal, fatal_reason(&error));
            flush_metrics(
                &mut stats,
                &slots,
                &driver,
                &oracle,
                &fork_choice,
                &tip,
                &mut dag,
            );
            return;
        }
    }

    // Wedge detection: the frontier's last-advance time lives in `stats` (updated
    // in `replay_ready_slots`, the one place it advances). Under fork choice,
    // standing still at the frontier is EXPECTED while waiting for the canonical
    // child to duplicate-confirm (or for repair to land its block) — bm refuses to
    // commit an unconfirmed child it cannot roll back. So a stall is benign and
    // only warned for visibility, never fatal. `wedge_seen_slot` is local
    // bookkeeping just to reset the warn rate-limiter when the frontier moves.
    let mut wedge_seen_slot = driver.current_slot();
    let mut last_wedge_warn: Option<Instant> = None;

    while !exit.load(Ordering::Relaxed) {
        counter!(REPLAY_HEARTBEAT).increment(1);
        let harvest_results = harvest.results();
        enum FeedEvent {
            Complete(Result<SlotComplete, crossbeam_channel::RecvError>),
            Harvest(Result<HarvestResult, crossbeam_channel::RecvError>),
            Timeout,
        }
        let event = crossbeam_channel::select! {
            recv(rx) -> result => FeedEvent::Complete(result),
            recv(harvest_results) -> result => FeedEvent::Harvest(result),
            default(RECV_TIMEOUT) => FeedEvent::Timeout,
        };
        match event {
            FeedEvent::Complete(Ok(complete)) => {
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
                        fatal_halt(&exit, &fatal, "ambiguous_parent");
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                } else {
                    slots.insert(slot, complete.parent_slot);
                    fork_choice
                        .lock()
                        .unwrap()
                        .insert(slot, complete.parent_slot);
                }

                trim_slots(&mut slots, driver.current_slot(), &mut stats);
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &mut harvest,
                    &mut dag,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(&driver, slot, epoch, &exit);
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                }
            }
            FeedEvent::Complete(Err(_)) => {
                handle_completion_disconnect(&exit, &fatal);
                break;
            }
            FeedEvent::Harvest(Ok(result)) => {
                let elapsed_ns = harvest.apply_result(result, driver.current_slot(), &fork_choice);
                stats.profile.harvest_votes_ns =
                    stats.profile.harvest_votes_ns.saturating_add(elapsed_ns);
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &mut harvest,
                    &mut dag,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(&driver, slot, epoch, &exit);
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                }
            }
            FeedEvent::Harvest(Err(_)) => {
                harvest.disable_worker();
                // Run the retained inline path immediately so a worker failure
                // cannot strand a child whose confirming votes are already on disk.
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &mut harvest,
                    &mut dag,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(&driver, slot, epoch, &exit);
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                }
            }
            FeedEvent::Timeout => {
                // Retry a transient harvest peek and re-check the commit gate
                // even when no new completion arrives. The verified gossip vote
                // listener mutates fork choice asynchronously at the same 100 ms
                // cadence; `retry_not_before` keeps deterministic peek failures
                // from spinning this loop.
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &mut harvest,
                    &mut dag,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(&driver, slot, epoch, &exit);
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            &driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return;
                    }
                }
            }
        }

        // Keep the forward prefilter window open to the live tip every iteration —
        // even while replay is wedged waiting on a confirmed child (no commit) — so
        // turbine keeps spooling ahead and nothing is discarded then re-repaired.
        filter.set_max_slot(forward_prefilter_max(
            tip.load(Ordering::Relaxed),
            driver.current_slot(),
        ));

        maybe_log(&mut stats, &slots, &driver, &oracle, &fork_choice, &tip);

        // Wedge check. Reset the warn rate-limiter whenever the frontier advances;
        // otherwise, once it has been still past the timeout with a non-empty
        // buffer, react. Stall timing comes from `stats.last_advance_at` (the
        // single source updated in `replay_ready_slots`).
        let current = driver.current_slot();
        if current != wedge_seen_slot {
            wedge_seen_slot = current;
            last_wedge_warn = None;
        } else if !slots.is_empty()
            && stats.last_advance_at.elapsed() >= STALL_WEDGE_TIMEOUT
            && last_wedge_warn.is_none_or(|t| t.elapsed() >= WEDGE_WARN_INTERVAL)
        {
            // A buffered slot forking from below the frontier is just an abandoned
            // minority branch fork choice correctly did not follow, NOT a wedge.
            // bm waits for the canonical child to duplicate-confirm (or for repair
            // to land its block); warn for visibility but never halt.
            //
            // Classify the pause precisely — the prior message lumped together two
            // very different states. Lock fork choice briefly to read the gate's
            // view (heaviest child + its subtree weight vs threshold).
            let (confirmed_child, heaviest, threshold, confirmed_tip) = {
                let fc = fork_choice.lock().unwrap();
                let heaviest = fc
                    .child_weights(current)
                    .into_iter()
                    .max_by_key(|(_, weight, _)| *weight);
                (
                    fc.confirmed_child(current),
                    heaviest,
                    fc.threshold(),
                    fc.confirmed_tip(),
                )
            };
            // Descendant coverage: how many of the next HARVEST_WINDOW slots (whose
            // vote txs confirm the frontier's child) are buffered, and the first
            // still-missing one — i.e. what repair must still land for confirmation.
            let hi = current.saturating_add(HARVEST_WINDOW);
            let buffered_in_window = slots.range(current.saturating_add(1)..=hi).count();
            let first_gap = (current.saturating_add(1)..=hi).find(|s| !slots.contains_key(s));

            // The two states the old log conflated:
            //   * a confirmed child whose BLOCK is not yet repaired (waiting on the
            //     child's own shreds), vs
            //   * a child whose block IS on disk but whose SUBTREE has not reached
            //     52% — confirming it needs its DESCENDANT vote-blocks, which are
            //     still being repaired (the dominant large-gap catch-up case).
            let reason = match confirmed_child {
                Some(child) if slots.contains_key(&child) => format!(
                    "confirmed child {child} is on disk — execute backlog, should advance shortly"
                ),
                Some(child) => format!(
                    "waiting on REPAIR of confirmed child {child}'s block (votes confirmed it; \
                     its shreds are not yet on disk)"
                ),
                None => match heaviest {
                    Some((child, weight, _)) => format!(
                        "child {child} on_disk={} but UNCONFIRMED (subtree_stake {weight} / \
                         threshold {threshold}, {:.2}x): confirming it needs 52% of stake to vote \
                         in its subtree, and its descendant vote-blocks are still being repaired",
                        slots.contains_key(&child),
                        weight as f64 / threshold.max(1) as f64,
                    ),
                    None => "no child block of the frontier received yet — waiting on repair of \
                             the next block"
                        .to_string(),
                },
            };

            tracing::warn!(
                current_slot = current,
                stalled_secs = stats.last_advance_at.elapsed().as_secs(),
                buffered_slots = slots.len(),
                confirmed_tip,
                buffered_in_window,
                first_gap_above_frontier = ?first_gap,
                "replay paused at frontier {current}: {reason}. Benign; bm commits only a \
                 duplicate-confirmed child it cannot roll back."
            );
            last_wedge_warn = Some(Instant::now());
        }
    }

    // Terminal flush for the remaining exit paths (external `exit` via Ctrl+C
    // and a disconnected completion channel): final counter deltas must not die
    // with the thread (Backlog #5).
    flush_metrics(
        &mut stats,
        &slots,
        &driver,
        &oracle,
        &fork_choice,
        &tip,
        &mut dag,
    );
}

/// Signal a fatal replay divergence and stop the feed. Mirrors agave:
/// `ValidatorError::BankHashMismatch` (`core/src/validator.rs`) aborts the
/// validator — it does not log-and-continue, because every later slot would
/// build on diverged state.
///
/// Unlike a raw `process::exit`, this flips `exit` (halting sibling
/// ingest/repair) AND `fatal`, then RETURNS so the caller can drop out of `run`.
/// The feed thread ending lets main's graceful shutdown drain the flush worker
/// and shutdown. A retroactive mismatch marks the store non-persistable; if its
/// slot already entered a durable COW generation, that generation is poisoned
/// and future resume is refused. `fatal` tells main to exit non-zero.
///
/// Sets `bm_fatal{reason=…}` FIRST (Backlog #5): the periodic emission may
/// never run again, so the cause must be scrapeable from the terminal state.
fn fatal_halt(exit: &Arc<AtomicBool>, fatal: &Arc<AtomicBool>, reason: &'static str) {
    gauge!(BM_FATAL, "reason" => reason).set(1.0);
    fatal.store(true, Ordering::Relaxed);
    exit.store(true, Ordering::Relaxed);
}

fn handle_completion_disconnect(exit: &Arc<AtomicBool>, fatal: &Arc<AtomicBool>) {
    if exit.load(Ordering::Relaxed) {
        return;
    }
    tracing::error!("replay feed halted — completion channel disconnected");
    fatal_halt(exit, fatal, "completion_channel_disconnected");
}

/// Stable, low-cardinality `bm_fatal{reason=…}` label for a feed error.
fn fatal_reason(error: &ReplayFeedError) -> &'static str {
    match error {
        ReplayFeedError::BankHashMismatch { .. } => "bank_hash_mismatch",
        ReplayFeedError::SlotReplayPanicked { .. } => "svm_panic",
        ReplayFeedError::EpochAdvance { .. } => "epoch_advance",
        ReplayFeedError::EpochAdvancePanicked { .. } => "epoch_advance_panic",
        ReplayFeedError::MissingCompletedSlot { .. } => "missing_completed_slot",
        ReplayFeedError::BlockVerify { .. } => "block_verify",
        ReplayFeedError::Transaction(_) => "transaction",
        ReplayFeedError::Locks(_) => "entry_locks",
        ReplayFeedError::Overlay(_) => "overlay",
        ReplayFeedError::Window(_) => "window",
    }
}

/// How a `replay_ready_slots` pass ended: nothing more is ready (keep running),
/// or replay hit a protocol edge it must stop at CLEANLY (exit zero — not a
/// divergence, so distinct from the `Err` fatal path).
#[derive(Debug, PartialEq, Eq)]
enum FeedControl {
    Continue,
    /// The selected boundary child failed epoch preflight. Reported before the
    /// slot was taken or prepared, so no boundary account state was committed.
    EpochBoundary {
        slot: Slot,
        epoch: u64,
    },
}

/// The feed's next move at frontier `parent`: replay the duplicate-confirmed
/// buffered child, stop at an epoch boundary bm cannot cross, or wait.
/// `beyond` is `ReplayDriver::epoch_beyond_support`, injected so the decision
/// composition (gate first, THEN the P0-6 boundary guard on the selected slot)
/// is unit-testable without a driver.
#[derive(Debug, PartialEq, Eq)]
enum NextAction {
    Replay(Slot),
    EpochBoundary { slot: Slot, epoch: u64 },
    Wait,
}

fn next_action(
    fork_choice: &Mutex<ForkChoice>,
    slots: &BTreeMap<Slot, Slot>,
    parent: Slot,
    beyond: impl Fn(Slot) -> Option<u64>,
) -> NextAction {
    match select_next(fork_choice, slots, parent) {
        Some(slot) => match beyond(slot) {
            Some(epoch) => NextAction::EpochBoundary { slot, epoch },
            None => NextAction::Replay(slot),
        },
        None => NextAction::Wait,
    }
}

/// Clean halt when boundary preflight lacks required structural state or sees
/// the documented Alpenglow exception. Fires before the boundary slot is taken
/// or prepared and sets `exit` (not `fatal`), so main persists the last valid
/// slot and exits zero.
fn halt_at_epoch_boundary(driver: &ReplayDriver, slot: Slot, new_epoch: u64, exit: &AtomicBool) {
    tracing::warn!(
        current_slot = driver.current_slot(),
        boundary_slot = slot,
        new_epoch,
        "replay reached an EPOCH BOUNDARY whose required structural state is unavailable or \
         whose Alpenglow transition is unsupported. Halting CLEANLY at the last valid slot \
         before taking the boundary block; not a divergence.",
    );
    exit.store(true, Ordering::Relaxed);
}

#[allow(clippy::too_many_arguments)]
fn replay_ready_slots(
    slots: &mut BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    filter: &ShredFilterState,
    pool: &ThreadPool,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    stats: &mut FeedStats,
    oracle: &mut Oracle,
    fork_choice: &Mutex<ForkChoice>,
    harvest: &mut HarvestState,
    dag: &mut DagState,
    tip: &AtomicU64,
) -> Result<FeedControl, ReplayFeedError> {
    loop {
        let parent = driver.current_slot();
        // Confirmation-gated: harvest the confirming votes that live in buffered
        // descendant blocks before deciding. The second deshred + vote parse runs
        // off the feed thread; the first pass may wait, then the worker's result
        // wakes the feed immediately. The inline path remains the fallback if the
        // worker is unavailable or exits.
        let harvest_ns = harvest.run_or_request(parent, window, slots, fork_choice);
        stats.profile.harvest_votes_ns = stats.profile.harvest_votes_ns.saturating_add(harvest_ns);
        let slot = match next_action(fork_choice, slots, parent, |s| {
            driver.epoch_beyond_support(s)
        }) {
            NextAction::Replay(slot) => slot,
            NextAction::EpochBoundary { slot, epoch } => {
                // The boundary path builds leader schedules, activates stakes,
                // and installs sigverify state — all outside `execute_block`'s
                // catch_unwind. Catch here too, so a boundary panic becomes a
                // supervised fatal halt instead of a silently dead feed thread
                // (P0-9). `Ok(false)` is the intentional fail-closed preflight
                // (clean halt); `Err` is a hard publication/integrity failure
                // and is FATAL — never reported as a clean scope limit.
                let advanced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver.advance_epoch(slot)
                }))
                .map_err(|_| ReplayFeedError::EpochAdvancePanicked { slot })?
                .map_err(|error| ReplayFeedError::EpochAdvance { slot, error })?;
                if advanced {
                    slot
                } else {
                    return Ok(FeedControl::EpochBoundary { slot, epoch });
                }
            }
            NextAction::Wait => return Ok(FeedControl::Continue),
        };

        slots.remove(&slot).expect("ready slot exists");
        let take_slot_start = Instant::now();
        let entries = window
            .take_slot(slot)?
            .ok_or(ReplayFeedError::MissingCompletedSlot { slot })?
            .1;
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
        let mut outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ReplayKernel::new(driver).execute_block(
                slot,
                parent,
                entries,
                ReplayResources {
                    verification_pool: pool,
                    execution_pool: exec_pool,
                    execution_width: exec_threads,
                },
            )
        }))
        .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;
        outcome.profile.take_slot_ns = take_slot_ns;

        stats.slots_replayed += 1;
        stats.entries_replayed += outcome.entry_count;
        stats.transactions_replayed += outcome.tx_count;
        let dag_job = outcome
            .dag_job
            .take()
            .expect("replayed slot has DAG inputs");
        if let Some(profile) = dag.submit(dag_job, std::mem::take(&mut outcome.profile)) {
            stats.profile.add(profile);
        }
        stats.drain_async_profiles();
        tracing::info!(
            slot,
            entries = outcome.entry_count,
            transactions = outcome.tx_count,
            "slot replayed"
        );
        let reconcile_start = Instant::now();
        reconcile_oracle(slot, &outcome, oracle, driver)?;
        stats.profile.oracle_reconcile_ns = stats
            .profile
            .oracle_reconcile_ns
            .saturating_add(elapsed_ns(reconcile_start));

        // Executed and oracle-reconciled are deliberately separate frontiers:
        // confirming votes normally arrive in descendants, so execution/seal
        // must continue while the oracle retains pending hashes. Persist that
        // pending state in the SAME slot checkpoint so a restart forgets no
        // validation work (audit P0-1 / Backlog #6). (T0: timed — the pending
        // blob is a per-seal bincode of the oracle's pending maps, serial on
        // the feed thread.)
        let seal_start = Instant::now();
        let mut checkpoint = outcome.checkpoint;
        checkpoint.sections.push((
            oracle::CHECKPOINT_SECTION.to_string(),
            oracle.checkpoint_blob(),
        ));
        driver.seal_slot(slot, checkpoint)?;
        stats.profile.checkpoint_seal_ns = stats
            .profile
            .checkpoint_seal_ns
            .saturating_add(elapsed_ns(seal_start));

        let housekeeping_start = Instant::now();
        driver.set_slot(slot);
        // Frontier advanced: stamp the single-source advance tracker (drives both
        // the stall metric and the run-loop wedge check).
        stats.last_advance_at = Instant::now();
        driver.store.check_flush_error()?;
        // Commit owns `root` (prune the window + advance the fork-choice root as
        // replay progresses). The forward `max_slot` is owned by the outer loop
        // (`run`), which tracks the live tip so turbine keeps spooling across the
        // whole `[frontier, tip]` gap instead of being clipped to `frontier + 1024`
        // — see docs/design/continuous-spool-to-tip.md.
        filter.set_root(slot);
        window.prune_below(slot)?;
        {
            let mut fc = fork_choice.lock().unwrap();
            fc.set_root(slot);
            harvest.frontier_advanced(slot, &fc);
        }
        stats.profile.housekeeping_ns = stats
            .profile
            .housekeeping_ns
            .saturating_add(elapsed_ns(housekeeping_start));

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

/// Choose the next slot to commit from the frontier `parent`: the duplicate-
/// confirmed child whose block is buffered, or `None` to wait. bm cannot roll
/// back a commit, so it commits ONLY a confirmed child — even a lone, uncontested
/// child waits for 52%, because "the dead child usually arrives first" and an
/// unconfirmed lone child may be an abandoned branch. A child confirmed by votes
/// but not yet received (not in `slots`) also waits — for repair to land its block.
fn select_next(
    fork_choice: &Mutex<ForkChoice>,
    slots: &BTreeMap<Slot, Slot>,
    parent: Slot,
) -> Option<Slot> {
    let child = fork_choice.lock().unwrap().confirmed_child(parent)?;
    slots.contains_key(&child).then_some(child)
}

/// Peek completed buffered blocks in `(frontier, frontier + HARVEST_WINDOW]` and
/// fold their vote transactions into fork choice, so the canonical child of the
/// frontier can cross 52% SUBTREE stake before bm commits it. Each completed slot
/// is peeked at most once (`harvested`), giving the accepted ~2× deshred of those
/// slots — cheap vs execution, and bounded to the window. Vote extraction is
/// ALT-free (votes carry their account in static keys, legacy AND v0), so peeking
/// a slot bm has not yet prepared sysvars/ALTs for is safe. The window lock is
/// released by `peek_entries` before fork choice is locked, so the two never nest.
///
/// NOTE (audit P0-2): these votes are RAW and execution-unverified — the peeked
/// blocks have not been replayed, so neither tx signatures nor vote-state
/// transitions are checked before the vote weights fork choice. The phase-5
/// gossip listener now supplies a second, signature-verified + authorized-signer
/// stream at 100 ms cadence, but this raw harvest remains the catch-up path;
/// replacing it with successfully executed replay votes is still P0-2 backlog.
fn harvest_votes_inline(
    _frontier: Slot,
    window: &ShredWindow,
    window_slots: &[(Slot, Slot)],
    fork_choice: &Mutex<ForkChoice>,
    harvested: &mut HashSet<Slot>,
) {
    // Re-link the window's buffered (slot → parent) edges into fork choice every
    // pass. `set_root` prunes the tree to the new root's subtree on each commit,
    // but a completed slot is delivered (and inserted) only ONCE — so a slot that
    // was pruned while disconnected (a gap below it not yet repaired) is never
    // re-inserted, leaving permanent holes that stop descendant votes from
    // propagating up to the frontier's child (`stake_voted_subtree` stays 0 and
    // the gate wedges). `insert` is idempotent, so re-linking the bounded window
    // each pass heals the tree as repair fills gaps, at negligible cost.
    {
        let mut fc = fork_choice.lock().unwrap();
        for &(slot, parent) in window_slots {
            fc.insert(slot, parent);
        }
    }

    for &(slot, _) in window_slots {
        if harvested.contains(&slot) {
            continue;
        }
        match window.peek_entries(slot) {
            Ok(Some(entries)) => {
                // Parse first, lock last: vote-tx parsing deep-clones ~0.5-1 KB
                // per candidate vote (oracle.rs's owned-Transaction bridge) and a
                // block is majority votes — doing it under the fork-choice mutex
                // held the repair thread's 10 Hz tick behind bincode work. The
                // vote set and its order are identical either way.
                let votes: Vec<(Pubkey, Slot)> = entries
                    .iter()
                    .flat_map(|entry| entry.transactions.iter())
                    .filter_map(|tx| {
                        oracle::vote_bank_hash_versioned(tx)
                            .map(|(voter, voted_slot, _hash)| (voter, voted_slot))
                    })
                    .collect();
                let mut fc = fork_choice.lock().unwrap();
                for (voter, voted_slot) in votes {
                    fc.add_vote(voter, voted_slot);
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
    outcome: &ReplayBlockResult,
    oracle: &mut Oracle,
    driver: &ReplayDriver,
) -> Result<(), ReplayFeedError> {
    if let Some(r) = oracle.observe_computed(slot, outcome.computed_hash) {
        check_reconcile(r, oracle, |slot, computed, cluster| {
            record_store_mismatch(driver, slot, computed, cluster)
        })?;
    }
    for (voter, voted_slot, hash) in &outcome.successful_votes {
        if let Some(r) = oracle.observe_cluster_vote(*voter, *voted_slot, *hash) {
            check_reconcile(r, oracle, |slot, computed, cluster| {
                record_store_mismatch(driver, slot, computed, cluster)
            })?;
        }
    }
    Ok(())
}

fn check_reconcile(
    r: Reconcile,
    oracle: &Oracle,
    on_mismatch: impl FnOnce(Slot, Hash, Hash),
) -> Result<(), ReplayFeedError> {
    match r {
        Reconcile::Match(slot) => {
            tracing::debug!(slot, "bank-hash match");
            Ok(())
        }
        Reconcile::Mismatch {
            slot,
            computed,
            cluster,
        } => {
            // Emit the headline counter AT reconciliation time (Backlog #5):
            // this error is fatal, so the next periodic emission may never run
            // — a mismatch must be scrapeable immediately, not sit at 0 on the
            // terminal scrape. The oracle already counted it (`stats.mismatched`
            // increments before `Reconcile::Mismatch` is returned).
            counter!(BANKHASH_MISMATCHED).absolute(oracle.stats().mismatched);
            on_mismatch(slot, computed, cluster);
            Err(ReplayFeedError::BankHashMismatch {
                slot,
                computed,
                cluster,
            })
        }
    }
}

fn record_store_mismatch(driver: &ReplayDriver, slot: Slot, computed: Hash, cluster: Hash) {
    let durable_frontier = driver.store.durable_slot();
    if let Err(error) =
        driver
            .store
            .record_bank_hash_mismatch(slot, computed.to_bytes(), cluster.to_bytes())
    {
        // The store sets its in-memory persist refusal BEFORE touching disk.
        // Even if evidence I/O fails, this process cannot publish newer
        // divergent state during shutdown.
        tracing::error!(slot, durable_frontier, %error, "failed to persist store poison evidence");
    }
}

/// Deterministic replay harness: drives the exact `ReplayKernel::execute_block`
/// path (PoH
/// entry-hash chain + tick structure + tx sig-verify overlapping the dataflow
/// scheduler execute, then finalize) outside a live feed. Exists so the
/// integrated epoch-boundary test in `bin/bm` (PROGRESS.md item 28) exercises
/// the literal production replay path against a synthetic store; the feed's
/// private error/outcome types stay private behind it.
pub struct ReplayHarness {
    pool: ThreadPool,
    exec_pool: ThreadPool,
    exec_threads: usize,
}

/// Deterministic observation of one selected block driven through the current
/// production replay function. Checkpoint maps are decoded and sorted so this
/// remains semantic even though their bincode byte order is noncanonical.
#[cfg(test)]
#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct ReplayCapture {
    slot: Slot,
    parent_slot: Slot,
    block_hash: Option<Hash>,
    terminal: ReplayCaptureTerminal,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Serialize)]
pub(crate) enum ReplayCaptureTerminal {
    Applied {
        computed_hash: Hash,
        checkpoint: Box<ReplayCheckpointState>,
        successful_votes: Vec<(Pubkey, Slot, Hash)>,
        accounts: Vec<(Pubkey, Option<ReplayAccountState>)>,
    },
    Fatal(String),
}

#[cfg(test)]
#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct ReplayCheckpointState {
    lt_hash: Vec<u16>,
    bank_hashes: Vec<(Slot, Hash)>,
    recent_blockhashes: Vec<Hash>,
    running_state: (u64, u64),
    inflation: Option<solana_inflation::Inflation>,
    unknown_sections: Vec<(String, Vec<u8>)>,
}

#[cfg(test)]
#[derive(Debug, PartialEq, Serialize)]
pub(crate) struct ReplayAccountState {
    modified_slot: Slot,
    lamports: u64,
    owner: Pubkey,
    executable: bool,
    rent_epoch: u64,
    data: Vec<u8>,
}

impl ReplayHarness {
    pub fn new(exec_threads: usize) -> Self {
        assert!(exec_threads > 0, "replay harness needs an execution thread");
        let pool = ThreadPoolBuilder::new()
            .num_threads(REPLAY_VERIFY_THREADS)
            .thread_name(|i| format!("bmHarnessVerify{i:02}"))
            .build()
            .expect("build harness verification thread pool");
        let exec_pool = ThreadPoolBuilder::new()
            .num_threads(exec_threads)
            .thread_name(|i| format!("bmHarnessExec{i:02}"))
            .build()
            .expect("build harness execution thread pool");
        Self {
            pool,
            exec_pool,
            exec_threads,
        }
    }

    /// Replay one completed slot's entries. Returns bm's computed bank hash +
    /// the unsealed resume checkpoint; the caller seals via
    /// `ReplayDriver::seal_slot`, exactly as the feed does after appending its
    /// oracle section. Any replay failure is returned as the feed's fatal
    /// error text — never tolerated or skipped.
    pub fn replay(
        &self,
        slot: Slot,
        parent_slot: Slot,
        entries: Vec<Entry>,
        driver: &ReplayDriver,
    ) -> Result<(Hash, bm_store::Checkpoint), String> {
        let outcome = ReplayKernel::new(driver)
            .execute_block(
                slot,
                parent_slot,
                entries,
                ReplayResources {
                    verification_pool: &self.pool,
                    execution_pool: &self.exec_pool,
                    execution_width: self.exec_threads,
                },
            )
            .map_err(|error| error.to_string())?;
        Ok((outcome.computed_hash, outcome.checkpoint))
    }

    /// Capture the semantic outputs needed to compare the selected-block path
    /// before and after structural replay changes. Account keys are observed in
    /// caller order after successful finalization; failures preserve the exact
    /// production error text and do not fabricate partial outputs.
    #[cfg(test)]
    pub(crate) fn capture(
        &self,
        slot: Slot,
        parent_slot: Slot,
        entries: Vec<Entry>,
        relevant_accounts: &[Pubkey],
        driver: &ReplayDriver,
    ) -> ReplayCapture {
        let block_hash = entries.last().map(|entry| entry.hash);
        let terminal = match ReplayKernel::new(driver).execute_block(
            slot,
            parent_slot,
            entries,
            ReplayResources {
                verification_pool: &self.pool,
                execution_pool: &self.exec_pool,
                execution_width: self.exec_threads,
            },
        ) {
            Ok(outcome) => {
                let mut relevant_accounts = relevant_accounts.to_vec();
                relevant_accounts.sort_unstable();
                relevant_accounts.dedup();
                ReplayCaptureTerminal::Applied {
                    computed_hash: outcome.computed_hash,
                    checkpoint: Box::new(decode_checkpoint(&outcome.checkpoint)),
                    successful_votes: outcome.successful_votes,
                    accounts: relevant_accounts
                        .into_iter()
                        .map(|pubkey| {
                            let state = driver
                                .store
                                .get(&pubkey)
                                .expect("capture finalized replay account")
                                .map(|account| ReplayAccountState {
                                    modified_slot: account.slot,
                                    lamports: account.account.lamports(),
                                    owner: *account.account.owner(),
                                    executable: account.account.executable(),
                                    rent_epoch: account.account.rent_epoch(),
                                    data: account.account.data().to_vec(),
                                });
                            (pubkey, state)
                        })
                        .collect(),
                }
            }
            Err(error) => ReplayCaptureTerminal::Fatal(error.to_string()),
        };
        ReplayCapture {
            slot,
            parent_slot,
            block_hash,
            terminal,
        }
    }
}

#[cfg(test)]
fn decode_checkpoint(checkpoint: &bm_store::Checkpoint) -> ReplayCheckpointState {
    let lt_hash = checkpoint
        .lt_hash
        .chunks_exact(2)
        .map(|bytes| u16::from_le_bytes([bytes[0], bytes[1]]))
        .collect();
    let mut bank_hashes: Vec<_> =
        bincode::deserialize::<HashMap<Slot, Hash>>(&checkpoint.bank_hashes)
            .expect("decode replay-produced bank-hash checkpoint")
            .into_iter()
            .collect();
    bank_hashes.sort_unstable_by_key(|(slot, _)| *slot);
    let recent_blockhashes =
        bincode::deserialize::<std::collections::VecDeque<Hash>>(&checkpoint.recent_blockhashes)
            .expect("decode replay-produced recent-blockhash checkpoint")
            .into_iter()
            .collect();
    let running_state = bincode::deserialize(&checkpoint.running_state)
        .expect("decode replay-produced running-state checkpoint");
    let inflation = checkpoint
        .sections
        .iter()
        .find(|(name, _)| name == crate::driver::INFLATION_CHECKPOINT_SECTION)
        .map(|(_, bytes)| {
            bincode::deserialize(bytes).expect("decode replay-produced inflation checkpoint")
        });
    let mut sections = checkpoint.sections.clone();
    sections.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    assert!(
        sections.windows(2).all(|pair| pair[0].0 != pair[1].0),
        "replay-produced checkpoint section names must be unique"
    );
    let unknown_sections = sections
        .into_iter()
        .filter(|(name, _)| name != crate::driver::INFLATION_CHECKPOINT_SECTION)
        .collect();
    ReplayCheckpointState {
        lt_hash,
        bank_hashes,
        recent_blockhashes,
        running_state,
        inflation,
        unknown_sections,
    }
}

pub(crate) fn final_entry_hash(slot: Slot, entries: &[Entry]) -> Result<Hash, ReplayFeedError> {
    entries
        .last()
        .map(|entry| entry.hash)
        .ok_or(ReplayFeedError::BlockVerify {
            slot,
            reason: "empty entry block",
        })
}

/// One entry handed to a dataflow handler thread for execution.
struct ExecJob {
    /// The entry's index in slot order — its scheduler task id and its slot in
    /// `svm_ns_by_entry`.
    id: usize,
    txs: Vec<SanitizedTransaction>,
}

/// A handler's result for one entry: the profile deltas from executing AND
/// committing it (S2 — the handler commits before signalling done, so commit runs
/// off the feed critical path). The feed only accumulates these + descheduling.
struct EntryDone {
    check_ns: u64,
    svm_ns: u64,
    load_ns: u64,
    load_count: u64,
    collect_ns: u64,
    commit_ns: u64,
    apply_ns: u64,
    apply_calls: u64,
    staged_writes: u64,
    vote_scan_ns: u64,
    votes: Vec<(Pubkey, Slot, Hash)>,
}

/// A handler's result for one entry.
struct ExecDone {
    id: usize,
    outcome: Result<EntryDone, ExecFail>,
}

/// Why a handler failed to produce an `EntryExec`. Both are fatal — fidelity
/// discipline halts on any slot that does not replay; the dataflow path catches
/// SVM panics in the handler (the feed's outer `catch_unwind` cannot reach the
/// handler threads) and converts them here, exactly as the serial path does.
enum ExecFail {
    Overlay(OverlayError),
    Panicked,
}

/// Execute a slot's entries with the continuous-dataflow scheduler.
///
/// A [`Scheduler`] (port of agave's unified scheduler, Fifo path) tracks per-
/// address conflicts and yields an entry as runnable the instant its last
/// conflicting predecessor finishes. `exec_threads` handler threads pull runnable
/// entries off a channel, execute them with `driver.execute_entry`, then
/// **commit them on the handler itself** (S2) before signalling done. The feed
/// only accumulates the returned profile deltas and calls `Scheduler::finish`,
/// which unblocks dependents — so a dependent is dispatched only after the
/// writer's commit (the writes are staged before `done` is sent, which
/// happens-before the feed's `finish`).
///
/// Committing on the handlers (agave commits on its scheduler handler threads in
/// relaxed order, `unified-scheduler-pool`) takes commit off the feed critical
/// path: measured, serial feed-thread commit was ~51% of the realized-vs-DAG-
/// ceiling gap. It is byte-identical because concurrently-committing entries touch
/// disjoint accounts and same-account writers commit in slot order (the
/// scheduler's dispatch discipline) — the exact invariant
/// `driver::apply_writes`' first-/last-write-wins capture needs. See
/// docs/design/wip-replay-execute-path.md (S2).
///
/// Handler threads are scoped to this slot (`std::thread::scope`): they borrow
/// `&driver`/`&exec_env` directly (no `Arc` plumbing) and are joined before the
/// slot freezes. Per-slot spawn cost is negligible against the slot's execute
/// wall.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_slot_dataflow(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &crate::driver::SlotExecEnv,
    exec_threads: usize,
    entry_txs: Vec<Vec<SanitizedTransaction>>,
    entry_locks: &[EntryLocks],
    svm_ns_by_entry: &mut [u64],
    profile: &mut SlotProfile,
    votes: &mut Vec<(Pubkey, Slot, Hash)>,
) -> Result<(), ReplayFeedError> {
    if entry_txs.is_empty() {
        return Ok(());
    }

    // Buffer every entry-task in slot order so the per-address FIFO queues
    // serialize conflicting writers in slot order (the lattice-capture invariant).
    let mut sched = Scheduler::new(exec_threads);
    for locks in entry_locks {
        sched.buffer(locks);
    }
    // Payloads indexed by task id; moved out of the Vec when an entry dispatches.
    let mut payloads = entry_txs;
    let mut votes_by_entry: Vec<Option<Vec<(Pubkey, Slot, Hash)>>> =
        (0..payloads.len()).map(|_| None).collect();

    let (job_tx, job_rx) = unbounded::<ExecJob>();
    let (done_tx, done_rx) = unbounded::<ExecDone>();

    let execute_start = Instant::now();
    let result = std::thread::scope(|scope| -> Result<(), ReplayFeedError> {
        for handler in 0..exec_threads.max(1) {
            let job_rx = job_rx.clone();
            let done_tx = done_tx.clone();
            std::thread::Builder::new()
                .name(format!("bmReplayFlow{handler:02}"))
                .spawn_scoped(scope, move || {
                    while let Ok(ExecJob { id, txs }) = job_rx.recv() {
                        // A handler runs on its own thread, outside the feed's
                        // outer catch_unwind, so catch SVM panics here and report
                        // them as fatal (never a silent skip). The handler both
                        // EXECUTES and COMMITS the entry (S2), so commit runs off
                        // the feed critical path; the commit is staged before
                        // `done` is sent, which the feed observes before it
                        // `finish`es the task and unblocks any dependent.
                        let outcome =
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                execute_and_commit_entry(driver, exec_env, slot, &txs)
                            })) {
                                Ok(Ok(done)) => Ok(done),
                                Ok(Err(error)) => Err(ExecFail::Overlay(error)),
                                Err(_) => Err(ExecFail::Panicked),
                            };
                        if done_tx.send(ExecDone { id, outcome }).is_err() {
                            break;
                        }
                    }
                })
                .expect("spawn replay handler thread");
        }
        // Drop the feed's spare clones so workers observe disconnect once the
        // dispatch `job_tx` is dropped at slot end (and `done_rx` below is the
        // sole receiver).
        drop(job_rx);
        drop(done_tx);

        // Initial dispatch: fill the handler slots with runnable entries.
        dispatch_runnable(&mut sched, &mut payloads, &job_tx);

        while sched.has_active() {
            let ExecDone { id, outcome } = done_rx.recv().expect("replay handler result channel");
            // Everything from here to the next `recv` is feed-thread-serial work
            // (S5): profile accumulation + finish + dispatch. The `recv` block
            // itself is parallel handler time and is deliberately excluded.
            let dispatch_start = Instant::now();
            let done = match outcome {
                Ok(done) => done,
                Err(ExecFail::Overlay(error)) => return Err(ReplayFeedError::Overlay(error)),
                Err(ExecFail::Panicked) => {
                    return Err(ReplayFeedError::SlotReplayPanicked { slot });
                }
            };

            // Accumulate the per-entry execute + commit profile (the handler
            // already did both). `execute_commit_ns` / `apply_writes_ns` are now
            // summed across the parallel handlers — vs `execute_ns` (the slot wall)
            // they show how much commit overlaps rather than serializing.
            profile.execute_check_ns = profile.execute_check_ns.saturating_add(done.check_ns);
            profile.execute_svm_ns = profile.execute_svm_ns.saturating_add(done.svm_ns);
            profile.svm_load_ns = profile.svm_load_ns.saturating_add(done.load_ns);
            profile.svm_load_count = profile.svm_load_count.saturating_add(done.load_count);
            profile.commit_collect_ns = profile.commit_collect_ns.saturating_add(done.collect_ns);
            profile.execute_commit_ns = profile.execute_commit_ns.saturating_add(done.commit_ns);
            profile.apply_writes_ns = profile.apply_writes_ns.saturating_add(done.apply_ns);
            profile.apply_writes_calls =
                profile.apply_writes_calls.saturating_add(done.apply_calls);
            profile.staged_writes = profile.staged_writes.saturating_add(done.staged_writes);
            profile.vote_scan_ns = profile.vote_scan_ns.saturating_add(done.vote_scan_ns);
            assert!(votes_by_entry[id].replace(done.votes).is_none());
            profile.execute_batches = profile.execute_batches.saturating_add(1);
            profile.exec_groups = profile.exec_groups.saturating_add(1);
            svm_ns_by_entry[id] = done.svm_ns;

            // Deschedule now that the handler has committed — this unblocks any
            // dependent, which the writer's now-staged writes make safe to run.
            sched.finish(id);
            dispatch_runnable(&mut sched, &mut payloads, &job_tx);
            profile.feed_dispatch_ns = profile
                .feed_dispatch_ns
                .saturating_add(elapsed_ns(dispatch_start));
        }
        // All entries done — drop the sender so handlers exit and the scope joins.
        drop(job_tx);
        Ok(())
    });
    // `execute_ns` is the parallel wall of the whole slot's execute (a single
    // measurement, not a sum), so realized parallelism is execute_svm_ns /
    // execute_ns.
    profile.execute_ns = profile.execute_ns.saturating_add(elapsed_ns(execute_start));
    result?;
    // Handlers complete out of order. Agave scans replayed entries in ledger
    // order; preserve that order so an equivocation cannot make first-threshold
    // hash latching scheduler-timing-dependent.
    for entry_votes in votes_by_entry {
        votes.extend(entry_votes.expect("every scheduled entry completed"));
    }
    Ok(())
}

/// Execute one entry and COMMIT it, on the handler thread (S2). Returns the
/// combined execute + commit profile deltas for the feed to accumulate. Commit
/// runs here (not on the feed) so it overlaps other handlers' execution; it is
/// staged before the caller signals `done`, so a dependent — unblocked only by
/// the feed's later `finish` — always observes the committed writes.
fn execute_and_commit_entry(
    driver: &ReplayDriver,
    exec_env: &crate::driver::SlotExecEnv,
    slot: Slot,
    txs: &[SanitizedTransaction],
) -> Result<EntryDone, OverlayError> {
    let exec = driver.execute_entry(exec_env, slot, txs)?;
    let (check_ns, svm_ns, load_ns, load_count, collect_ns) = (
        exec.check_ns,
        exec.svm_ns,
        exec.load_ns,
        exec.load_count,
        exec.collect_ns,
    );
    let vote_start = Instant::now();
    let mut votes = Vec::new();
    collect_successful_votes(txs, &exec, &mut votes);
    let vote_scan_ns = elapsed_ns(vote_start);
    let commit_start = Instant::now();
    let applied = driver.commit_group(slot, vec![exec])?;
    Ok(EntryDone {
        check_ns,
        svm_ns,
        load_ns,
        load_count,
        collect_ns,
        commit_ns: elapsed_ns(commit_start),
        apply_ns: applied.ns,
        apply_calls: applied.calls,
        staged_writes: applied.staged_writes,
        vote_scan_ns,
        votes,
    })
}

fn collect_successful_votes(
    txs: &[SanitizedTransaction],
    exec: &EntryExec,
    out: &mut Vec<(Pubkey, Slot, Hash)>,
) {
    for &index in &exec.successful_tx_indices {
        let tx = txs
            .get(index)
            .expect("successful transaction index must reference its entry");
        if let Some(vote) = oracle::vote_bank_hash(tx) {
            out.push(vote);
        }
    }
}

/// Dispatch every currently-runnable entry to a handler, up to the scheduler's
/// concurrency cap. Moves each entry's transactions out of `payloads` (retaining
/// its lock contexts inside the scheduler for the later deschedule).
fn dispatch_runnable(
    sched: &mut Scheduler,
    payloads: &mut [Vec<SanitizedTransaction>],
    job_tx: &Sender<ExecJob>,
) {
    while let Some(id) = sched.pop_runnable() {
        let txs = std::mem::take(&mut payloads[id]);
        job_tx
            .send(ExecJob { id, txs })
            .expect("replay handler job channel");
    }
}

fn create_static_transaction(
    versioned_tx: solana_transaction::versioned::VersionedTransaction,
    sanitize: &SanitizeParams,
) -> Result<StaticTransaction, solana_transaction_error::TransactionError> {
    if versioned_tx.message.instructions().len()
        > solana_transaction_context::MAX_INSTRUCTION_TRACE_LENGTH
    {
        return Err(solana_transaction_error::TransactionError::SanitizeFailure);
    }
    if sanitize.enable_instruction_accounts_limit
        && versioned_tx
            .message
            .instructions()
            .iter()
            .any(|instruction| {
                instruction.accounts.len()
                    > solana_transaction_context::MAX_ACCOUNTS_PER_INSTRUCTION
            })
    {
        return Err(solana_transaction_error::TransactionError::SanitizeFailure);
    }
    RuntimeTransaction::<SanitizedVersionedTransaction>::try_from(
        SanitizedVersionedTransaction::try_from(versioned_tx)?,
        MessageHash::Compute,
        None,
    )
}

/// Hash + sanitize one entry's transactions, WITHOUT verifying signatures. The
/// `unverified_signatures` are returned for the caller to verify asynchronously
/// (overlapping execute) — agave's `confirm_slot_entries` defers sig-verify off
/// the serial prefix the same way (blockstore_processor.rs:1892-1927). Borrows
/// `&entry` (cloning only its transactions) so the raw entry stays available for
/// the PoH entry-hash chain verify.
pub(crate) fn sanitize_entry(
    entry: &Entry,
    address_loader: &StoreAddressLoader,
    sanitize: &SanitizeParams,
    pool: &ThreadPool,
) -> Result<(Vec<SanitizedTransaction>, UnverifiedSignatures), ReplayFeedError> {
    let num_txs = entry.transactions.len();
    let cloned = Entry {
        num_hashes: entry.num_hashes,
        hash: entry.hash,
        transactions: entry.transactions.clone(),
    };
    let validated = entry::validate_and_hash_transactions(
        vec![cloned],
        num_txs,
        pool,
        |versioned_tx, _serialized_message| {
            RuntimeTransaction::<SanitizedTransaction>::try_from(
                create_static_transaction(versioned_tx, sanitize)?,
                address_loader.clone(),
                &sanitize.reserved_account_keys,
            )
        },
    )?;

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
    Ok((sanitized, validated.unverified_signatures))
}

/// Block verification that runs CONCURRENTLY with execute and is joined before
/// freeze — agave `confirm_slot_entries` (blockstore_processor.rs:1734). Three
/// checks, each fatal on failure (bm previously did only sig-verify, and inline,
/// so the PoH chain + tick structure were unverified 1:1 gaps):
///   1. tick structure (`verify_ticks`),
///   2. the PoH entry-hash chain (`EntrySlice::verify`, :1822-1846),
///   3. the deferred transaction signatures (:1892-1927).
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_block(
    slot: Slot,
    parent_slot: Slot,
    entries: &[Entry],
    poh_start_hash: &Hash,
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
    unverified: &[UnverifiedSignatures],
    pool: &ThreadPool,
) -> Result<(), ReplayFeedError> {
    verify_ticks(slot, parent_slot, entries, ticks_per_slot, hashes_per_tick)?;

    // PoH entry-hash chain from the parent slot's blockhash (agave's block start
    // hash). `EntrySlice::verify` is agave's own routine, reused verbatim.
    if !entries.verify(poh_start_hash, pool).status() {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "PoH entry-hash chain",
        });
    }

    // Deferred transaction signatures — verify the per-entry batches in parallel.
    let sigs_ok = pool.install(|| unverified.par_iter().all(|u| u.verify().is_ok()));
    if !sigs_ok {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "transaction signature",
        });
    }
    Ok(())
}

/// Port of agave `verify_ticks` (ledger/src/blockstore_processor.rs:1090) on the
/// **cumulative PoH tick-height** model — NOT "exactly `ticks_per_slot` per slot".
/// PoH is continuous across cluster-SKIPPED slots: a block whose parent is several
/// slots back (the skipped slots produced no block) carries the skipped slots'
/// ticks too, so its `tick_count` is `(slot - parent_slot) * ticks_per_slot`, not
/// `ticks_per_slot`. agave checks `bank.tick_height() + entries.tick_count()`
/// against `bank.max_tick_height()`, where a frozen bank's tick height is
/// `(slot + 1) * ticks_per_slot`. bm replays only COMPLETE slots, so `slot_full`
/// is implicitly true. (agave's alpenglow-migration early return is not reachable
/// on mainnet-beta and is intentionally omitted — see wip-replay-execute-path.md.)
fn verify_ticks(
    slot: Slot,
    parent_slot: Slot,
    entries: &[Entry],
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
) -> Result<(), ReplayFeedError> {
    let tick_count = entries.tick_count();
    // Parent (frozen) tick height + this block's ticks, vs this slot's max —
    // exactly agave's `next_bank_tick_height` vs `max_bank_tick_height`.
    let slot_start_tick_height = parent_slot.saturating_add(1).saturating_mul(ticks_per_slot);
    let max_tick_height = slot.saturating_add(1).saturating_mul(ticks_per_slot);
    let next_tick_height = slot_start_tick_height.saturating_add(tick_count);

    if next_tick_height > max_tick_height {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "too many ticks",
        });
    }
    // slot_full is always true for a taken (complete) slot → too few ticks is fatal.
    if next_tick_height < max_tick_height {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "too few ticks",
        });
    }
    // next == max: the last entry must be a tick (TrailingEntry).
    if entries.last().map(|e| !e.is_tick()).unwrap_or(false) {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "slot did not end with a tick",
        });
    }
    let mut tick_hash_count = 0u64;
    if !entries.verify_tick_hash_count(&mut tick_hash_count, hashes_per_tick.unwrap_or(0)) {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "invalid tick hash count",
        });
    }
    Ok(())
}

fn trim_slots(slots: &mut BTreeMap<Slot, Slot>, current_slot: Slot, stats: &mut FeedStats) {
    // O(log n + kept) split instead of an O(n) retain — this runs per received
    // completion against a buffer of up to MAX_BUFFERED_SLOTS entries.
    *slots = slots.split_off(&(current_slot + 1));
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

/// Force-emit the periodic metrics + log line, bypassing the cadence limiter.
/// The feed's terminal flush (Backlog #5): counter deltas accumulated since the
/// last cadence tick — and the terminal oracle counters — must reach the
/// registry before the thread ends, on EVERY exit path (fatal, epoch halt,
/// external exit, channel disconnect).
fn flush_metrics(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
    fork_choice: &Mutex<ForkChoice>,
    tip: &AtomicU64,
    dag: &mut DagState,
) {
    dag.finish();
    stats.drain_async_profiles();
    emit_log(stats, slots, driver, oracle, fork_choice, tip, true);
}

fn maybe_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
    fork_choice: &Mutex<ForkChoice>,
    tip: &AtomicU64,
) {
    emit_log(stats, slots, driver, oracle, fork_choice, tip, false);
}

#[allow(clippy::too_many_arguments)]
fn emit_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
    fork_choice: &Mutex<ForkChoice>,
    tip: &AtomicU64,
    force: bool,
) {
    if !force && stats.last_log.elapsed() < LOG_CADENCE {
        return;
    }

    // Async profiles carry their execute numerator and both DAG denominators as
    // one record, so cadence boundaries cannot split a ceiling ratio.
    stats.drain_async_profiles();

    let interval = stats.last_log.elapsed();
    let interval_secs = interval.as_secs_f64().max(f64::EPSILON);
    let current_slot = driver.current_slot();
    let tip_slot = tip.load(Ordering::Relaxed);
    let next_replayable = slots
        .iter()
        .find_map(|(&slot, &parent_slot)| (parent_slot == current_slot).then_some(slot));
    let ostats = oracle.stats();

    // Fork-choice state: the confirmed canonical tip, tree size, and whether
    // replay is holding for confirmation. `gate_waiting` is the benign
    // confirmation pause — distinct from `parent_stall`, which flags a missing
    // block. A confirmed child of the frontier that bm has not yet committed means
    // it is about to; no confirmed child while the buffer is non-empty means the
    // gate is waiting on votes/repair. The heaviest-child stake vs threshold shows
    // how close the gate is to releasing; heaviest_tip - confirmed_tip is the
    // confirmation lead. All read once under a single brief lock (cheap O(tree
    // depth) walks at the 10s cadence, not per slot).
    let (
        fc_confirmed_tip,
        fc_tracked,
        gate_waiting,
        fc_heaviest_tip,
        fc_threshold,
        fc_heaviest_child_stake,
        fc_unknown_epoch_votes,
    ) = {
        let guard = fork_choice.lock().unwrap();
        let waiting = guard.confirmed_child(current_slot).is_none() && !slots.is_empty();
        let heaviest_child_stake = guard
            .child_weights(current_slot)
            .into_iter()
            .map(|(_, stake, _)| stake)
            .max()
            .unwrap_or(0);
        (
            guard.confirmed_tip(),
            guard.tracked_slots(),
            waiting,
            guard.heaviest_tip(),
            guard.threshold(),
            heaviest_child_stake,
            guard.unknown_epoch_votes(),
        )
    };

    // Confirmation coverage above the frontier: how many of the next
    // HARVEST_WINDOW slots (whose vote txs confirm the frontier's child) are
    // buffered, and the first still-missing one — exactly what repair must land to
    // confirm the child (0 = no gap).
    let harvest_hi = current_slot.saturating_add(HARVEST_WINDOW);
    let harvest_window_buffered = slots
        .range(current_slot.saturating_add(1)..=harvest_hi)
        .count();
    let first_gap_above_frontier = (current_slot.saturating_add(1)..=harvest_hi)
        .find(|s| !slots.contains_key(s))
        .unwrap_or(0);
    let frontier_stall_seconds = stats.last_advance_at.elapsed().as_secs_f64();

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
        // Once within the caught-up band (the confirmation-gated slack behind the
        // live/unconfirmed tip), ETA is 0 — we are at the tip. A momentary
        // cluster-faster interval must NOT flip a caught-up node to +Inf; +Inf is
        // reserved for genuinely falling behind (lag beyond the band AND not closing).
        let eta = if lag <= CAUGHT_UP_LAG_SLOTS {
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
    counter!(REPLAY_FEED_DISPATCH_NS).increment(stats.profile.feed_dispatch_ns);
    counter!(REPLAY_FINALIZE_SLOT_NS).increment(stats.profile.finalize_slot_ns);
    counter!(REPLAY_EXECUTE_BATCHES).increment(stats.profile.execute_batches);
    counter!(REPLAY_EXEC_GROUPS).increment(stats.profile.exec_groups);
    counter!(REPLAY_APPLY_WRITES_CALLS).increment(stats.profile.apply_writes_calls);
    counter!(REPLAY_STAGED_WRITES).increment(stats.profile.staged_writes);
    counter!(REPLAY_CRITICAL_PATH_DAG_NS).increment(stats.profile.critical_path_dag_ns);
    counter!(REPLAY_ENTRY_LOCKS_NS).increment(stats.profile.entry_locks_ns);
    counter!(REPLAY_DAG_CALC_NS).increment(stats.profile.dag_calc_ns);
    counter!(REPLAY_HARVEST_VOTES_NS).increment(stats.profile.harvest_votes_ns);
    counter!(REPLAY_ORACLE_RECONCILE_NS).increment(stats.profile.oracle_reconcile_ns);
    counter!(REPLAY_CHECKPOINT_SEAL_NS).increment(stats.profile.checkpoint_seal_ns);
    counter!(REPLAY_HOUSEKEEPING_NS).increment(stats.profile.housekeeping_ns);
    counter!(REPLAY_SVM_LOAD_NS).increment(stats.profile.svm_load_ns);
    counter!(REPLAY_SVM_LOAD_COUNT).increment(stats.profile.svm_load_count);
    let read_stats = driver.store.take_read_stats();
    counter!(OVERLAY_GET_HOT).increment(read_stats.get_hot);
    counter!(OVERLAY_GET_BASE).increment(read_stats.get_base);
    counter!(OVERLAY_BASE_CACHE_HIT).increment(read_stats.base_cache_hit);
    counter!(OVERLAY_BASE_CACHE_MISS).increment(read_stats.base_cache_miss);
    counter!(OVERLAY_BASE_CACHE_EVICTS).increment(read_stats.base_cache_evicts);
    counter!(OVERLAY_BASE_CACHE_SEED).increment(read_stats.base_cache_seed);
    gauge!(REPLAY_EXECUTED_FRONTIER).set(current_slot as f64);
    gauge!(REPLAY_ORACLE_RECONCILED_FRONTIER).set(oracle.reconciled_frontier() as f64);
    gauge!(REPLAY_DURABLE_FRONTIER).set(driver.store.durable_slot() as f64);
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
    gauge!(FORKCHOICE_CONFIRMED_TIP).set(fc_confirmed_tip as f64);
    gauge!(FORKCHOICE_TRACKED_SLOTS).set(fc_tracked as f64);
    gauge!(FORKCHOICE_HEAVIEST_TIP).set(fc_heaviest_tip as f64);
    gauge!(FORKCHOICE_THRESHOLD_STAKE).set(fc_threshold as f64);
    gauge!(FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE).set(fc_heaviest_child_stake as f64);
    counter!(FORKCHOICE_UNKNOWN_EPOCH_VOTES).absolute(fc_unknown_epoch_votes);
    gauge!(REPLAY_HARVEST_WINDOW_BUFFERED).set(harvest_window_buffered as f64);
    gauge!(REPLAY_FIRST_GAP_ABOVE_FRONTIER).set(first_gap_above_frontier as f64);
    gauge!(REPLAY_FRONTIER_STALL_SECONDS).set(frontier_stall_seconds);
    counter!(BANKHASH_MATCHED).absolute(ostats.matched);
    counter!(BANKHASH_MISMATCHED).absolute(ostats.mismatched);
    counter!(BANKHASH_CLUSTER_ONLY).absolute(ostats.cluster_only);
    counter!(BANKHASH_DISAGREEMENTS).absolute(ostats.cluster_disagreements);
    counter!(BANKHASH_COMPUTED).absolute(ostats.computed);
    counter!(BANKHASH_RECONCILED).absolute(ostats.matched.saturating_add(ostats.mismatched));
    counter!(BANKHASH_COMPUTED_UNRECONCILED).absolute(ostats.computed_unreconciled);
    gauge!(BANKHASH_PENDING).set(oracle.pending() as f64);
    gauge!(BANKHASH_OLDEST_UNRECONCILED).set(oracle.oldest_unreconciled().unwrap_or(0) as f64);
    gauge!(OVERLAY_HOT_ACCOUNTS).set(driver.store.hot_len() as f64);
    gauge!(OVERLAY_FLUSH_BACKLOG).set(driver.store.flush_backlog() as f64);
    gauge!(OVERLAY_FLUSH_ERROR).set(driver.store.check_flush_error().is_err() as u8 as f64);
    let delta = driver.store.delta_stats();
    gauge!(OVERLAY_DELTA_SEGMENTS).set(delta.segments as f64);
    gauge!(OVERLAY_DELTA_ALIVE_BYTES).set(delta.alive_bytes as f64);
    gauge!(OVERLAY_DELTA_CAPACITY_BYTES).set(delta.capacity_bytes as f64);
    gauge!(OVERLAY_DELTA_OCCUPIED_SLOT_BYTES).set(delta.occupied_slot_bytes as f64);
    gauge!(OVERLAY_DELTA_PENDING_FREE_BYTES).set(delta.pending_free_bytes as f64);
    counter!(OVERLAY_DELTA_ALLOCATIONS).absolute(delta.allocations);
    counter!(OVERLAY_DELTA_REUSED_ALLOCATIONS).absolute(delta.reused);
    counter!(OVERLAY_DELTA_READ_RETRIES).absolute(delta.read_retries);
    gauge!(STORE_DISK_AVAILABLE_BYTES).set(delta.disk_available_bytes as f64);
    counter!(OVERLAY_FLUSH_COMMIT_NS).increment(driver.store.take_flush_commit_ns());
    counter!(REPLAY_VOTE_TIMESTAMP_NS).increment(driver.take_vote_timestamp_ns());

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
        svm_load_ms = ns_to_ms(stats.profile.svm_load_ns),
        load_fraction =
            (stats.profile.svm_load_ns as f64 / (stats.profile.execute_svm_ns.max(1) as f64)),
        critical_path_dag_ms = ns_to_ms(stats.profile.critical_path_dag_ns),
        dag_ceiling = (stats.profile.execute_svm_ns as f64
            / (stats.profile.critical_path_dag_ns.max(1) as f64)),
        entry_locks_ms = ns_to_ms(stats.profile.entry_locks_ns),
        dag_calc_ms = ns_to_ms(stats.profile.dag_calc_ns),
        harvest_votes_ms = ns_to_ms(stats.profile.harvest_votes_ns),
        oracle_reconcile_ms = ns_to_ms(stats.profile.oracle_reconcile_ns),
        checkpoint_seal_ms = ns_to_ms(stats.profile.checkpoint_seal_ns),
        housekeeping_ms = ns_to_ms(stats.profile.housekeeping_ns),
        // Summed SVM work / parallel execute wall.
        realized_parallelism =
            (stats.profile.execute_svm_ns as f64 / (stats.profile.execute_ns.max(1) as f64)),
        execute_commit_ms = ns_to_ms(stats.profile.execute_commit_ns),
        commit_collect_ms = ns_to_ms(stats.profile.commit_collect_ns),
        apply_writes_ms = ns_to_ms(stats.profile.apply_writes_ns),
        finalize_slot_ms = ns_to_ms(stats.profile.finalize_slot_ns),
        buffered_slots_dropped = stats.buffered_slots_dropped,
        tip_slot,
        forkchoice_confirmed_tip = fc_confirmed_tip,
        forkchoice_heaviest_tip = fc_heaviest_tip,
        gate_waiting,
        heaviest_child_stake = fc_heaviest_child_stake,
        threshold_stake = fc_threshold,
        harvest_window_buffered,
        first_gap_above_frontier,
        frontier_stall_secs = frontier_stall_seconds,
        replay_lag_slots = lag_slots,
        replay_slots_per_sec = replay_rate,
        tip_slots_per_sec = tip_rate,
        catchup_eta_seconds = eta_seconds,
        catchup_progress_ratio = progress_ratio,
        bankhash_matched = ostats.matched,
        bankhash_mismatched = ostats.mismatched,
        bankhash_cluster_only = ostats.cluster_only,
        bankhash_pending = oracle.pending(),
        bankhash_computed = ostats.computed,
        bankhash_reconciled = ostats.matched.saturating_add(ostats.mismatched),
        bankhash_computed_unreconciled = ostats.computed_unreconciled,
        oldest_unreconciled = oracle.oldest_unreconciled(),
        oracle_reconciled_frontier = oracle.reconciled_frontier(),
        durable_frontier = driver.store.durable_slot(),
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

    use std::collections::HashMap;
    use std::time::{SystemTime, UNIX_EPOCH};

    use bm_store::{AccountWrite, AccountsStore};
    use solana_clock::Clock;
    use solana_epoch_schedule::EpochSchedule;
    use solana_keypair::keypair_from_seed;
    use solana_message::Message;
    use solana_pubkey::Pubkey;
    use solana_rent::Rent;
    use solana_sdk_ids::sysvar;
    use solana_signer::Signer;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Transaction;

    use crate::driver::{BankHashSeed, DriverSeed};
    use crate::overlay::{OverlayFlushWorker, OverlayStore};

    // Turn an entry into a non-tick so trailing-entry verification can be
    // exercised without constructing a full valid transaction.
    trait CloneWithDummyTx {
        fn clone_with_dummy_tx(self) -> Entry;
    }

    impl CloneWithDummyTx for Entry {
        fn clone_with_dummy_tx(mut self) -> Entry {
            self.transactions
                .push(solana_transaction::versioned::VersionedTransaction::default());
            self
        }
    }

    fn replay_test_driver() -> (ReplayDriver, OverlayFlushWorker, std::path::PathBuf, Hash) {
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "bm-replay-feed-test-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let rent = Rent::default();
        let rent_data = bincode::serialize(&rent).unwrap();
        let recent_blockhashes_data = vec![0u8; crate::sysvars::RECENT_BLOCKHASHES_LEN];
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        base.commit_slot(
            1,
            &[
                AccountWrite {
                    pubkey: sysvar::rent::id(),
                    lamports: rent.minimum_balance(rent_data.len()).max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &rent_data,
                },
                AccountWrite {
                    pubkey: sysvar::recent_blockhashes::id(),
                    lamports: rent
                        .minimum_balance(crate::sysvars::RECENT_BLOCKHASHES_LEN)
                        .max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &recent_blockhashes_data,
                },
                AccountWrite {
                    pubkey: payer.pubkey(),
                    lamports: 2_000_000,
                    rent_epoch: 0,
                    owner: solana_sdk_ids::system_program::id(),
                    executable: false,
                    data: &[],
                },
                AccountWrite {
                    pubkey: solana_sdk_ids::system_program::id(),
                    lamports: 1,
                    rent_epoch: 0,
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    data: &[],
                },
            ],
            &[],
            None,
        )
        .unwrap();
        let (overlay, worker) = OverlayStore::spawn(base, 1024, 0, 512);

        let accounts_lt_hash = [0u16; 1024];
        let parent_hash = Hash::new_from_array([11; 32]);
        let last_blockhash = Hash::new_from_array([12; 32]);
        let bank_hash = crate::bankhash::bank_hash(
            &parent_hash,
            0,
            &last_blockhash,
            &crate::bankhash::AccountsLtHash::from_seed(accounts_lt_hash),
            &solana_hard_forks::HardForks::default(),
            1,
            0,
        );
        let epoch_schedule = EpochSchedule::default();
        let clock = Clock {
            slot: 1,
            epoch: epoch_schedule.get_epoch(1),
            leader_schedule_epoch: epoch_schedule.get_leader_schedule_epoch(1),
            ..Clock::default()
        };
        let bank_vote_pubkey = Pubkey::new_from_array([7; 32]);
        let epoch_stake_catalog = bm_epoch::EpochStakeCatalog::new(epoch_schedule.clone());
        epoch_stake_catalog
            .publish(
                bm_epoch::EpochStakeContext::new(
                    clock.epoch,
                    vec![bm_epoch::EpochStakeRecord {
                        vote_pubkey: bank_vote_pubkey,
                        stake: 11,
                        authorized_voter: Pubkey::new_from_array([8; 32]),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        if clock.leader_schedule_epoch != clock.epoch {
            epoch_stake_catalog
                .publish(
                    bm_epoch::EpochStakeContext::new(
                        clock.leader_schedule_epoch,
                        vec![bm_epoch::EpochStakeRecord {
                            vote_pubkey: Pubkey::new_from_array([9; 32]),
                            stake: 17,
                            authorized_voter: Pubkey::new_from_array([10; 32]),
                        }],
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let driver = ReplayDriver::new(
            Arc::new(overlay),
            clock,
            epoch_schedule,
            epoch_stake_catalog,
            None,
            DriverSeed::Manifest(Box::new(BankHashSeed {
                snapshot_slot: 1,
                accounts_lt_hash,
                bank_hash,
                parent_hash,
                parent_slot: 0,
                signature_count: 0,
                last_blockhash,
                ns_per_slot: 400_000_000,
                ticks_per_slot: 1,
                hashes_per_tick: Some(2),
                epoch_stakes: HashMap::from([(bank_vote_pubkey, (11, ()))]),
                leaders: Arc::new(HashMap::new()),
                capitalization: 0,
                block_height: 0,
                inflation: solana_inflation::Inflation::default(),
                slots_per_year: 1.0,
                recent_blockhashes: vec![last_blockhash],
                hard_forks: Vec::new(),
            })),
        );
        (driver, worker, dir, last_blockhash)
    }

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
            g.add_vote(Pubkey::new_from_array([i; 32]), slot);
        }
    }

    #[test]
    fn empty_entry_block_fails_verification() {
        assert!(matches!(
            final_entry_hash(2, &[]),
            Err(ReplayFeedError::BlockVerify {
                slot: 2,
                reason: "empty entry block"
            })
        ));
    }

    #[test]
    fn valid_replay_produces_concrete_hash_and_checkpoint() {
        let (driver, worker, dir, poh_start) = replay_test_driver();
        let verify_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let exec_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let outcome = ReplayKernel::new(&driver)
            .execute_block(
                2,
                1,
                vec![Entry::new(&poh_start, 2, vec![])],
                ReplayResources {
                    verification_pool: &verify_pool,
                    execution_pool: &exec_pool,
                    execution_width: 1,
                },
            )
            .unwrap();
        let ReplayBlockResult {
            computed_hash,
            checkpoint,
            ..
        } = outcome;
        let chained: HashMap<Slot, Hash> = bincode::deserialize(&checkpoint.bank_hashes).unwrap();

        assert_eq!(chained.get(&2), Some(&computed_hash));
        assert_eq!(
            driver.current_slot(),
            1,
            "replay alone must not advance the frontier"
        );
        assert!(!checkpoint.lt_hash.is_empty());
        assert!(!checkpoint.recent_blockhashes.is_empty());
        assert!(!checkpoint.running_state.is_empty());

        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn selected_block_capture(exec_threads: usize) -> ReplayCapture {
        let (driver, worker, dir, poh_start) = replay_test_driver();
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        let recipient = Pubkey::new_from_array([43; 32]);
        let message = Message::new(
            &[system_instruction::transfer(
                &payer.pubkey(),
                &recipient,
                900_000,
            )],
            Some(&payer.pubkey()),
        );
        let transaction = Transaction::new(&[&payer], message, poh_start);
        let transaction_entry = Entry::new(&poh_start, 1, vec![transaction]);
        let tick = Entry::new(&transaction_entry.hash, 1, vec![]);
        let entries = vec![transaction_entry, tick];
        let capture = ReplayHarness::new(exec_threads).capture(
            2,
            1,
            entries,
            &[
                sysvar::recent_blockhashes::id(),
                sysvar::clock::id(),
                payer.pubkey(),
                recipient,
                Pubkey::new_from_array([99; 32]),
            ],
            &driver,
        );
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        capture
    }

    #[test]
    fn selected_block_golden_is_exact_at_pool_widths_one_two_and_production() {
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        let recipient = Pubkey::new_from_array([43; 32]);
        let width_one = selected_block_capture(1);
        let width_two = selected_block_capture(2);
        let production_width = std::thread::available_parallelism()
            .map(|threads| {
                threads
                    .get()
                    .saturating_sub(REPLAY_EXEC_RESERVE_THREADS)
                    .max(1)
            })
            .unwrap_or(1);
        let width_production = selected_block_capture(production_width);
        assert_eq!(width_one, width_two);
        assert_eq!(width_one, width_production);
        let semantic_bytes = bincode::serialize(&width_one).unwrap();
        assert_eq!(
            blake3::hash(&semantic_bytes).to_hex().as_str(),
            "f10ac3ed457f2ea3d8e7c78c2d01a6b676de19436f71f844c84aad07b3d4650b"
        );
        assert_eq!(width_one.slot, 2);
        assert_eq!(width_one.parent_slot, 1);
        assert_eq!(
            width_one.block_hash,
            Some(
                "CFr1hHHmwCRDfYLY2ycjzst6TGzCCszjpkD9iiUfCvSt"
                    .parse()
                    .unwrap()
            )
        );
        assert!(
            matches!(&width_one.terminal, ReplayCaptureTerminal::Applied { .. }),
            "selected block must apply: {:?}",
            width_one.terminal
        );

        let ReplayCaptureTerminal::Applied {
            computed_hash,
            checkpoint,
            successful_votes,
            accounts,
        } = width_one.terminal
        else {
            panic!("selected block must apply")
        };
        assert_eq!(
            computed_hash,
            "2mU4gq4Ww5Tmaa1W4nHPBw2gNgKdK36CJoy3ZW4yQRQi"
                .parse()
                .unwrap()
        );
        assert_eq!(checkpoint.bank_hashes.len(), 2);
        assert_eq!(checkpoint.bank_hashes[1], (2, computed_hash));
        assert_eq!(checkpoint.recent_blockhashes.len(), 2);
        assert_eq!(
            checkpoint.recent_blockhashes[0],
            width_one.block_hash.unwrap()
        );
        assert_eq!(checkpoint.running_state, (941_560, 1));
        assert_eq!(checkpoint.lt_hash.len(), 1024);
        assert_eq!(
            checkpoint.inflation,
            Some(solana_inflation::Inflation::default())
        );
        assert!(checkpoint.unknown_sections.is_empty());
        assert!(successful_votes.is_empty());
        assert_eq!(accounts.len(), 5);
        let account = |pubkey| {
            accounts
                .iter()
                .find(|(key, _)| *key == pubkey)
                .expect("captured account key")
                .1
                .as_ref()
        };
        assert_eq!(
            account(sysvar::recent_blockhashes::id())
                .unwrap()
                .modified_slot,
            2
        );
        assert_eq!(account(sysvar::clock::id()).unwrap().modified_slot, 2);
        assert_eq!(account(payer.pubkey()).unwrap().modified_slot, 2);
        assert_eq!(account(payer.pubkey()).unwrap().lamports, 1_095_000);
        assert_eq!(account(recipient).unwrap().modified_slot, 2);
        assert_eq!(account(recipient).unwrap().lamports, 900_000);
        assert_eq!(account(Pubkey::new_from_array([99; 32])), None);
    }

    #[test]
    fn selected_block_golden_captures_exact_terminal_failure() {
        let (driver, worker, dir, _) = replay_test_driver();
        let capture = ReplayHarness::new(1).capture(2, 1, Vec::new(), &[], &driver);
        assert_eq!(capture.slot, 2);
        assert_eq!(capture.parent_slot, 1);
        assert_eq!(capture.block_hash, None);
        assert_eq!(
            capture.terminal,
            ReplayCaptureTerminal::Fatal(
                "block verification failed for slot 2: empty entry block".to_string()
            )
        );
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn gated_select_next_waits_until_confirmed() {
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        let mut slots = BTreeMap::new();
        slots.insert(101, 100);
        fc.lock().unwrap().insert(101, 100);
        // Buffered but unconfirmed → the gate holds (a lone child is NOT enough).
        assert_eq!(select_next(&fc, &slots, 100), None);
        confirm(&fc, 101, 6); // 60 stake > 52
        assert_eq!(select_next(&fc, &slots, 100), Some(101));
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
        assert_eq!(select_next(&fc, &slots, 952), Some(957));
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
        assert_eq!(select_next(&fc, &slots, 100), None);
    }

    // --- P0-6 proactive epoch halt (next_action composition) ---

    #[test]
    fn next_action_halts_before_a_beyond_support_slot_is_replayed() {
        // The confirmed canonical child lies in the next epoch: the feed must
        // report EpochBoundary — BEFORE take_slot/prepare, so no advance_epoch
        // runs and no boundary bank hash is ever computed.
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        let mut slots = BTreeMap::new();
        slots.insert(101, 100);
        fc.lock().unwrap().insert(101, 100);
        confirm(&fc, 101, 6);
        // Everything ≥ 101 is beyond the supported epoch.
        let beyond = |s: Slot| (s >= 101).then_some(7u64);
        assert_eq!(
            next_action(&fc, &slots, 100, beyond),
            NextAction::EpochBoundary {
                slot: 101,
                epoch: 7
            }
        );
    }

    #[test]
    fn next_action_replays_supported_slots_and_waits_unconfirmed() {
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        let mut slots = BTreeMap::new();
        slots.insert(101, 100);
        fc.lock().unwrap().insert(101, 100);
        let supported = |_: Slot| None;
        // Unconfirmed → Wait (the gate holds; the boundary guard never fires
        // on a slot that was not selected).
        assert_eq!(next_action(&fc, &slots, 100, supported), NextAction::Wait);
        confirm(&fc, 101, 6);
        assert_eq!(
            next_action(&fc, &slots, 100, supported),
            NextAction::Replay(101)
        );
    }

    #[test]
    fn stale_harvest_result_cannot_mutate_new_root() {
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(101, stakes, total));
        fc.lock().unwrap().insert(102, 101);
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: true,
            retry_not_before: None,
        };
        let result = HarvestResult {
            frontier: 100,
            elapsed_ns: 7,
            parsed: vec![ParsedHarvest {
                slot: 103,
                votes: vec![(Pubkey::new_from_array([0; 32]), 103)],
            }],
            retryable: false,
        };
        assert_eq!(harvest.apply_result(result, 101, &fc), 7);
        assert_eq!(fc.lock().unwrap().subtree_stake(102), 0);
        assert!(harvest.harvested.is_empty());
    }

    #[test]
    fn accepted_harvest_result_applies_and_marks_slot_once() {
        let (stakes, total) = stakes_10();
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        fc.lock().unwrap().insert(101, 100);
        let voter = Pubkey::new_from_array([0; 32]);
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: true,
            retry_not_before: None,
        };
        harvest.apply_result(
            HarvestResult {
                frontier: 100,
                elapsed_ns: 1,
                parsed: vec![ParsedHarvest {
                    slot: 101,
                    votes: vec![(voter, 101)],
                }],
                retryable: false,
            },
            100,
            &fc,
        );
        assert_eq!(fc.lock().unwrap().subtree_stake(101), 10);
        assert!(harvest.harvested.contains(&101));
    }

    #[test]
    fn root_prune_reharvests_relinked_votes_but_keeps_connected_dedup() {
        let (stakes, total) = stakes_10();
        let disconnected_voter = Pubkey::new_from_array([0; 32]);
        let fc = Mutex::new(ForkChoice::new(100, stakes, total));
        {
            let mut fc = fc.lock().unwrap();
            fc.insert(101, 100);
            fc.insert(103, 102); // Missing 102: disconnected from the root.
            fc.insert(104, 101); // Connected descendant survives the root move.
            fc.add_vote(disconnected_voter, 103);
            assert_eq!(fc.subtree_stake(103), 10);
        }
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::from([103, 104]),
            in_flight: true,
            retry_not_before: None,
        };

        {
            let mut fc = fc.lock().unwrap();
            fc.set_root(101);
            assert!(!fc.contains_slot(103));
            assert_eq!(fc.subtree_stake(103), 0);
            harvest.frontier_advanced(101, &fc);
        }
        assert!(!harvest.harvested.contains(&103));
        assert!(harvest.harvested.contains(&104));

        // Repair fills the missing edge. The pruned slot is reinserted and its
        // old vote block is now eligible for parsing under the current root.
        {
            let mut fc = fc.lock().unwrap();
            fc.insert(102, 101);
            fc.insert(103, 102);
        }
        harvest.apply_result(
            HarvestResult {
                frontier: 101,
                elapsed_ns: 1,
                parsed: vec![ParsedHarvest {
                    slot: 103,
                    votes: vec![(disconnected_voter, 103)],
                }],
                retryable: false,
            },
            101,
            &fc,
        );
        assert_eq!(fc.lock().unwrap().subtree_stake(102), 10);
        assert!(harvest.harvested.contains(&103));
    }

    // --- Backlog #5: fatal-path metrics truthfulness ---

    #[test]
    fn mismatch_counter_is_emitted_at_reconciliation_time() {
        // A fatal mismatch must be scrapeable IMMEDIATELY — the feed dies before
        // the next periodic emission, so the old cadence-only path could leave
        // the headline counter at 0 on the terminal scrape.
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        let computed = Hash::new_from_array([2; 32]);
        let cluster = Hash::new_from_array([1; 32]);
        oracle.observe_computed(5, computed);
        let mut reconcile = None;
        for i in 0..6u8 {
            reconcile = oracle.observe_cluster_vote(Pubkey::new_from_array([i; 32]), 5, cluster);
        }
        let r = reconcile.expect("6 of 10 voters (> 52%) reconciles");

        let collector = bm_metrics::Collector::default();
        let result = ::metrics::with_local_recorder(&collector, || {
            check_reconcile(r, &oracle, |_, _, _| {})
        });
        assert!(matches!(
            result,
            Err(ReplayFeedError::BankHashMismatch { slot: 5, .. })
        ));
        let out = collector.render();
        assert!(
            out.contains("bm_bankhash_mismatched_total 1"),
            "mismatch counter must be emitted at reconciliation time, got:\n{out}"
        );
    }

    #[test]
    fn fatal_halt_sets_bm_fatal_reason_and_both_flags() {
        let exit = Arc::new(AtomicBool::new(false));
        let fatal = Arc::new(AtomicBool::new(false));
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            fatal_halt(&exit, &fatal, "bank_hash_mismatch");
        });
        assert!(exit.load(Ordering::Relaxed));
        assert!(fatal.load(Ordering::Relaxed));
        let out = collector.render();
        assert!(
            out.contains("bm_fatal{reason=\"bank_hash_mismatch\"} 1"),
            "bm_fatal must carry the reason label, got:\n{out}"
        );
    }

    #[test]
    fn completion_disconnect_is_fatal_while_running() {
        let exit = Arc::new(AtomicBool::new(false));
        let fatal = Arc::new(AtomicBool::new(false));
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            handle_completion_disconnect(&exit, &fatal);
        });
        assert!(exit.load(Ordering::Relaxed));
        assert!(fatal.load(Ordering::Relaxed));
        let out = collector.render();
        assert!(
            out.contains("bm_fatal{reason=\"completion_channel_disconnected\"} 1"),
            "completion disconnect must record its fatal reason, got:\n{out}"
        );
    }

    #[test]
    fn completion_disconnect_is_nonfatal_after_shutdown_starts() {
        let exit = Arc::new(AtomicBool::new(true));
        let fatal = Arc::new(AtomicBool::new(false));
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            handle_completion_disconnect(&exit, &fatal);
        });
        assert!(exit.load(Ordering::Relaxed));
        assert!(!fatal.load(Ordering::Relaxed));
        assert!(!collector.render().contains("bm_fatal"));
    }

    // --- verify_ticks (agave blockstore_processor.rs:1090) ---

    // A real PoH tick chain: `ticks` ticks of `hashes_per_tick` hashes each,
    // chained from `start`. Mirrors how a slot's trailing ticks are built, so it
    // also passes `EntrySlice::verify`.
    fn tick_run(start: &Hash, ticks: u64, hashes_per_tick: u64) -> (Vec<Entry>, Hash) {
        let mut prev = *start;
        let mut out = Vec::new();
        for _ in 0..ticks {
            let e = Entry::new(&prev, hashes_per_tick, vec![]);
            prev = e.hash;
            out.push(e);
        }
        (out, prev)
    }

    #[test]
    fn verify_ticks_accepts_a_full_slot() {
        // Contiguous: slot 2, parent 1 → exactly ticks_per_slot ticks.
        let (entries, _) = tick_run(&Hash::default(), 64, 12_500);
        assert!(verify_ticks(2, 1, &entries, 64, Some(12_500)).is_ok());
    }

    #[test]
    fn verify_ticks_accepts_a_block_after_skipped_slots() {
        // The mainnet case that halted the first soak: slots 2..=4 were skipped,
        // so the block at slot 5 (parent 1) carries (5-1)*64 = 256 ticks — PoH is
        // continuous across skips. The cumulative-height model must accept it.
        let (entries, _) = tick_run(&Hash::default(), 256, 12_500);
        assert!(verify_ticks(5, 1, &entries, 64, Some(12_500)).is_ok());
        // One tick too many for that 4-slot span → too many.
        let (over, _) = tick_run(&Hash::default(), 257, 12_500);
        assert!(matches!(
            verify_ticks(5, 1, &over, 64, Some(12_500)),
            Err(ReplayFeedError::BlockVerify {
                reason: "too many ticks",
                ..
            })
        ));
    }

    #[test]
    fn verify_ticks_rejects_too_few_and_too_many() {
        let (few, _) = tick_run(&Hash::default(), 63, 12_500);
        assert!(matches!(
            verify_ticks(2, 1, &few, 64, Some(12_500)),
            Err(ReplayFeedError::BlockVerify {
                reason: "too few ticks",
                ..
            })
        ));
        let (many, _) = tick_run(&Hash::default(), 65, 12_500);
        assert!(matches!(
            verify_ticks(2, 1, &many, 64, Some(12_500)),
            Err(ReplayFeedError::BlockVerify {
                reason: "too many ticks",
                ..
            })
        ));
    }

    #[test]
    fn verify_ticks_rejects_wrong_hashes_per_tick() {
        // Right tick count, but each tick carries the wrong number of hashes.
        let (entries, _) = tick_run(&Hash::default(), 64, 10_000);
        assert!(matches!(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            Err(ReplayFeedError::BlockVerify {
                reason: "invalid tick hash count",
                ..
            })
        ));
    }

    #[test]
    fn verify_ticks_rejects_non_tick_trailing_entry() {
        // A full tick run then a trailing tx entry: tick_count stays 64 (== the
        // 1-slot span) but the last entry is not a tick → TrailingEntry.
        let (mut entries, last) = tick_run(&Hash::default(), 64, 12_500);
        entries.push(Entry::new(&last, 1, vec![]).clone_with_dummy_tx());
        assert!(matches!(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            Err(ReplayFeedError::BlockVerify {
                reason: "slot did not end with a tick",
                ..
            })
        ));
    }

    #[test]
    fn verify_ticks_hashes_per_tick_none_disables_hash_check() {
        // hashes_per_tick = None (0) ⇒ agave skips the per-tick hash count check.
        let (entries, _) = tick_run(&Hash::default(), 64, 1);
        assert!(verify_ticks(2, 1, &entries, 64, None).is_ok());
    }
}
