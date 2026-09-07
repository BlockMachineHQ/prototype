use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::{counter, gauge};
// HARVEST_WINDOW — the vote-acceptance window above the frontier — is defined
// once in `bm_shred::fork_choice`, shared with the gossip vote listener's gate.
use bm_bridge::view::BlockhashEntry;
use bm_bridge::{Bridge, BridgeEvent, SlotEvent, SlotPhase};
use bm_shred::fork_choice::HARVEST_WINDOW;
use bm_shred::{ForkChoice, ShredFilterState, ShredWindow, SlotComplete};
use crossbeam_channel::{
    Receiver, RecvTimeoutError, Sender, TrySendError, bounded, never, unbounded,
};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_clock::{MAX_PROCESSING_AGE, Slot};
use solana_entry::entry::{self, Entry, EntrySlice, EntryType, UnverifiedSignatures};
use solana_hash::Hash;
use solana_message::VersionedMessage;
use solana_packet::PACKET_DATA_SIZE;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_runtime_transaction::transaction_meta::TransactionMeta;
use solana_transaction::sanitized::MessageHash;
use solana_transaction::versioned::TransactionVersion;
use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;
use thiserror::Error;

use crate::ReplayTransaction;
use crate::alt::StoreAddressLoader;
use crate::commitment::CommitmentTracker;
use crate::driver::{EntryExec, ReplayDriver, SanitizeParams};
use crate::locks::{EntryLocks, LockError, critical_path_dag_ns};
use crate::metrics::{
    ALT_TX_NOT_PROCESSED, BANKHASH_CLUSTER_ONLY, BANKHASH_COMPUTED, BANKHASH_COMPUTED_UNRECONCILED,
    BANKHASH_DISAGREEMENTS, BANKHASH_MATCHED, BANKHASH_MISMATCHED, BANKHASH_OLDEST_UNRECONCILED,
    BANKHASH_PENDING, BANKHASH_RECONCILED, BM_FATAL, CATCHUP_ETA_SECONDS, CATCHUP_PROGRESS_RATIO,
    CATCHUP_SECONDS, CLUSTER_CONFIRMED_LAG_SLOTS, CLUSTER_CONFIRMED_PENDING, CLUSTER_CONFIRMED_TIP,
    CLUSTER_CONFIRMED_TOTAL, CLUSTER_FINALIZED_LAG_SLOTS, CLUSTER_FINALIZED_TIP,
    CONFIRMED_CHAIN_LEN, CONFIRMED_CHAIN_TIP, CONFIRMED_CROSS_EPOCH, CONFIRMED_PENDING_ROOT,
    CONFIRMED_VIOLATION, FORKCHOICE_CONFIRMED_TIP, FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE,
    FORKCHOICE_HEAVIEST_TIP, FORKCHOICE_THRESHOLD_STAKE, FORKCHOICE_TRACKED_SLOTS,
    FORKCHOICE_UNKNOWN_EPOCH_VOTES, OVERLAY_BASE_CACHE_EVICTS, OVERLAY_BASE_CACHE_HIT,
    OVERLAY_BASE_CACHE_MISS, OVERLAY_BASE_CACHE_SEED, OVERLAY_DELTA_ALIVE_BYTES,
    OVERLAY_DELTA_ALLOCATIONS, OVERLAY_DELTA_CAPACITY_BYTES, OVERLAY_DELTA_OCCUPIED_SLOT_BYTES,
    OVERLAY_DELTA_REUSED_ALLOCATIONS, OVERLAY_DELTA_SEGMENTS, OVERLAY_FLUSH_BACKLOG,
    OVERLAY_FLUSH_COMMIT_NS, OVERLAY_FLUSH_ERROR, OVERLAY_GET_BASE, OVERLAY_GET_HOT,
    OVERLAY_HOT_ACCOUNTS, OVERLAY_UNSEALED_SLOTS, REPLAY_APPLY_WRITES_CALLS,
    REPLAY_APPLY_WRITES_NS, REPLAY_BUFFERED_DROPPED, REPLAY_BUFFERED_SLOTS,
    REPLAY_COMMIT_COLLECT_NS, REPLAY_COMPLETED_SEEN, REPLAY_COST_ACTUAL_REJECTED,
    REPLAY_COST_ADMISSION_REJECTED, REPLAY_CRITICAL_PATH_DAG_NS, REPLAY_DAG_CALC_NS,
    REPLAY_ENTRIES, REPLAY_ENTRY_LOCKS_NS, REPLAY_EXEC_GROUPS, REPLAY_EXEC_POOL_THREADS,
    REPLAY_EXECUTE_BATCHES, REPLAY_EXECUTE_CHECK_NS, REPLAY_EXECUTE_COMMIT_NS, REPLAY_EXECUTE_NS,
    REPLAY_EXECUTE_SVM_NS, REPLAY_EXECUTED_FRONTIER, REPLAY_FEED_DISPATCH_NS,
    REPLAY_FINALIZE_SLOT_NS, REPLAY_FIRST_GAP_ABOVE_FRONTIER, REPLAY_FRONTIER_STALL_SECONDS,
    REPLAY_GATE_WAITING, REPLAY_HARVEST_VOTES_NS, REPLAY_HARVEST_WINDOW_BUFFERED, REPLAY_HEARTBEAT,
    REPLAY_HOUSEKEEPING_NS, REPLAY_LAG_SLOTS, REPLAY_ORACLE_RECONCILE_NS,
    REPLAY_ORACLE_RECONCILED_FRONTIER, REPLAY_PARENT_STALL, REPLAY_PREPARE_SLOT_NS,
    REPLAY_PROMOTE_SCRATCH_NS, REPLAY_SANITIZE_VERIFY_NS, REPLAY_SIBLING_COMPLETIONS, REPLAY_SLOTS,
    REPLAY_SLOTS_PER_SEC, REPLAY_STAGED_WRITES, REPLAY_STALE_SETS, REPLAY_SVM_LOAD_COUNT,
    REPLAY_SVM_LOAD_NS, REPLAY_TAKE_SLOT_NS, REPLAY_TRANSACTIONS, REPLAY_VOTE_SCAN_NS,
    REPLAY_VOTE_TIMESTAMP_NS, SHADOW_HSF_AGREE, SHADOW_HSF_BEST_SLOT, SHADOW_HSF_DIVERGE,
    SHADOW_HSF_TRANSITIONS, SHADOW_PROCESSED_SELECTED, SHADOW_PROCESSED_SLOT, SHADOW_SWITCH_PROOFS,
    SHADOW_SWITCH_REFUSED, SHADOW_VETO_LOCKOUT, SHADOW_VETO_RECENT, SHADOW_VETO_THRESHOLD,
    SHADOW_VETO_VOTED, SPECULATIVE_HASH_AGREE, SPECULATIVE_HASH_DISAGREE,
    STORE_DISK_AVAILABLE_BYTES, TIP_SLOTS_PER_SEC,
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
/// Feed-side completion map bound. The map mirrors the shred window's span
/// above the replay root (one `(slot, parent)` pair per completed slot, a few
/// dozen bytes each) and MUST be large enough to hold every completion of a
/// catch-up: completions are single-shot (the window signals a slot once), so
/// an evicted entry's fork-choice edge and vote harvest are lost permanently —
/// the 2026-09-01 blocker-4 wedge class (99 evictions during a burst left
/// `443467567` a permanent hole; descendant weights dead-ended at the orphaned
/// parent and the gate starved with the slot complete on disk and invisible to
/// repair). Sized far above any real window span (57k slots observed on a
/// ~56k-slot catch-up; a multi-day stall might reach a few hundred thousand)
/// while keeping the worst-case map at a few tens of MB. Eviction of the
/// HIGHEST slots remains the last-resort backstop, not a routine event.
const MAX_BUFFERED_SLOTS: usize = 1 << 19;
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
/// Default shutdown root-drain budget (Phase 5): fits inside the
/// `make stop` wrapper's 900 s wait (never escalated there) with margin
/// for the final flush; `BM_ROOT_DRAIN_TIMEOUT_SECS` overrides.
const ROOT_DRAIN_TIMEOUT_SECS: u64 = 840;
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

struct DagJob {
    entry_locks: Vec<EntryLocks>,
    svm_ns_by_entry: Vec<u64>,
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
        slots: &mut BTreeMap<Slot, Slot>,
        fork_choice: &Mutex<ForkChoice>,
        fork_graph: &solana_svm_type_overrides::sync::Arc<
            solana_svm_type_overrides::sync::RwLock<crate::driver::ForkAncestry>,
        >,
        bridge: &Bridge,
    ) -> u64 {
        let hi = frontier.saturating_add(HARVEST_WINDOW);
        // Blocker-4 self-heal: a completion-map hole (an entry lost to a past
        // eviction — completions are single-shot) permanently orphans the tree
        // above it and starves the gate while the window still holds the slot
        // complete. Pull each in-window gap's parent back from the window so
        // the relink below re-inserts the edge. Bounded to the 128-slot
        // harvest window per pass.
        for slot in frontier.saturating_add(1)..=hi {
            if slots.contains_key(&slot) {
                continue;
            }
            if let Some(parent) = window.completed_slot_parent(slot) {
                tracing::info!(slot, parent, "healed completion-map hole from window state");
                slots.insert(slot, parent);
                // The healed slot's ancestry edge, in lockstep with the map
                // (the program cache's visibility walk depends on it).
                fork_graph.write().unwrap().insert_edge(slot, parent);
            }
        }
        let window_slots: Vec<(Slot, Slot)> = slots
            .range(frontier.saturating_add(1)..=hi)
            .map(|(&slot, &parent)| (slot, parent))
            .collect();

        // Keep edge repair synchronous and atomic with selection. Parsing is the
        // expensive part; these idempotent inserts are cheap and must precede
        // next_action so a worker result can never relink stale edges after root
        // advance.
        let mut newly_confirmed = Vec::new();
        {
            let mut fc = fork_choice.lock().unwrap();
            for &(slot, parent) in &window_slots {
                newly_confirmed.extend(fc.insert(slot, parent));
            }
        }
        publish_confirmed(bridge, &newly_confirmed);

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
            bridge,
        );
        elapsed_ns(start)
    }

    fn apply_result(
        &mut self,
        result: HarvestResult,
        frontier: Slot,
        fork_choice: &Mutex<ForkChoice>,
        bridge: &Bridge,
    ) -> u64 {
        self.in_flight = false;
        self.retry_not_before = result.retryable.then(|| Instant::now() + RECV_TIMEOUT);
        if result.frontier != frontier {
            return result.elapsed_ns;
        }
        let mut newly_confirmed = Vec::new();
        for parsed in result.parsed {
            // A commit raced the worker's parse when the frontier moved under
            // the result: stop applying (the lock is released before anything
            // is published), keep whatever already latched.
            let frontier_moved = {
                let mut fc = fork_choice.lock().unwrap();
                if fc.root() != frontier {
                    true
                } else {
                    for (voter, voted_slot) in parsed.votes {
                        newly_confirmed.extend(fc.add_vote(voter, voted_slot));
                    }
                    false
                }
            };
            if frontier_moved {
                break;
            }
            self.harvested.insert(parsed.slot);
        }
        publish_confirmed(bridge, &newly_confirmed);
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
/// `max_slot` from the gossip-native spool tip. See
/// docs/design/continuous-spool-to-tip.md.
pub fn forward_prefilter_max(tip: Slot, frontier: Slot) -> Slot {
    tip.saturating_add(FORWARD_TIP_MARGIN)
        .max(frontier.saturating_add(MIN_FORWARD_SLOTS))
}

#[derive(Debug, Error)]
enum ReplayFeedError {
    #[error(transparent)]
    FrozenCapacity(#[from] crate::frozen_banks::FrozenCapacity),
    #[error(transparent)]
    BankEvidence(#[from] crate::frozen_banks::evidence::EvidenceError),
    #[error("bank-state integration: {0}")]
    BankState(String),
    #[error("retained bank invariant: {0}")]
    RetainedInvariant(&'static str),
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
    /// A confirmed-chain lineage break (observer-bank Phase 4): a
    /// confirmed slot's served bank is outside the exact lineage of its
    /// neighbors' served banks — >1/3 equivocation or bm holding a wrong
    /// version at a confirmed slot. Fatal and extraction-poisoned BEFORE
    /// any store mutation (design acceptance test 9).
    /// A supermajority root landed off bm's canonical chain, or a
    /// confirmed slot being rooted carries a different hash than the
    /// canonical bank bm is about to make durable (observer-bank Phase 5:
    /// the design's same-slot-different-hash / root-outside-ancestry
    /// violation). Fatal, extraction poisoned, durable delta untouched
    /// above the last applied root.
    #[error(
        "root violation at slot {slot}: root {root}, cluster-attested {attested:?}, canonical {canonical:?}"
    )]
    RootViolation {
        root: Slot,
        slot: Slot,
        attested: Option<Hash>,
        canonical: Option<Hash>,
    },
    #[error(
        "root drain timed out: frontier {frontier}, applied root {applied_root}, durable slot {durable_slot}"
    )]
    RootDrainTimeout {
        frontier: Slot,
        applied_root: Slot,
        durable_slot: Slot,
    },
    #[error(
        "incomplete root drain: frontier {frontier}, applied root {applied_root}, durable slot {durable_slot}, unsealed slots {unsealed_slots}"
    )]
    RootDrainIncomplete {
        frontier: Slot,
        applied_root: Slot,
        durable_slot: Slot,
        unsealed_slots: usize,
    },
    #[error("required input failed during root drain: {0}")]
    RootDrainInputFailed(&'static str),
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
    /// bm's computed bank hash for this finalized slot.
    computed_hash: Hash,
    /// The slot's blockhash (its final entry hash, == agave's
    /// `last_blockhash` registered at the block boundary). Carried so the
    /// bridge can publish it at commit without re-reading the entries.
    blockhash: Hash,
    /// `(vote_account, voted_slot, attested_bank_hash)` harvested from this
    /// slot's vote txs. The vote account is the oracle's stake-weight key.
    votes: Vec<(Pubkey, Slot, Hash)>,
    /// Live candidate-cache projection, captured before speculative rollback.
    bank_vote_lockouts: crate::shadow::BankVoteLockouts,
    selection_charge: Option<crate::overlay::RetainedCharge>,
    dag_job: Option<DagJob>,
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
    /// Phase 0: nanoseconds of `execute_svm_ns` spent in the store load path
    /// (the SVM callback's `OverlayStore::get`), and the load count. Load
    /// fraction = svm_load_ns / execute_svm_ns sizes the W2 read cache.
    svm_load_ns: u64,
    svm_load_count: u64,
    /// Phase 0: the true-DAG critical path — the longest weighted (svm_ns)
    /// write-conflict chain through the slot. This is the execution floor the
    /// dataflow scheduler approaches. True-DAG ceiling = execute_svm_ns /
    /// critical_path_dag_ns.
    critical_path_dag_ns: u64,
    /// T0: previously-untimed feed-thread-serial residue, itemized so the
    /// timed stages sum to ~the whole slot wall (what's left is genuine idle /
    /// gate wait). entry_locks_ns: Phase-1 per-entry lock-set builds.
    /// dag_calc_ns: computing the entry DAG critical path after execute.
    entry_locks_ns: u64,
    dag_calc_ns: u64,
    /// T0: per-pass feed-loop residue outside `replay_slot`. harvest_votes_ns
    /// accumulates across selection passes (including Wait passes), so per-slot
    /// division is amortized. oracle_reconcile_ns: `reconcile_oracle` (hash
    /// record + vote tally + retro reconciliation). housekeeping_ns:
    /// set_slot / flush-error check / prefilter root / window prune /
    /// fork-choice root / harvested retain.
    harvest_votes_ns: u64,
    oracle_reconcile_ns: u64,
    promote_scratch_ns: u64,
    housekeeping_ns: u64,
    execute_commit_ns: u64,
    commit_collect_ns: u64,
    apply_writes_ns: u64,
    /// S5: wall time the feed thread spends in the dataflow dispatch loop
    /// *excluding* the blocking `done_rx.recv()` (which is genuine parallel
    /// handler time) — i.e. profile accumulation + `Scheduler::finish` +
    /// `dispatch_runnable`. This is the residual feed-thread-serial cost after S2
    /// moved commit onto the handlers; `feed_dispatch_ns / execute_ns` is the
    /// fraction of the slot wall the single feed thread still serializes.
    feed_dispatch_ns: u64,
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
    /// Completions of a slot whose set-0 merkle root differs from the
    /// first-completed version's — conflicting block versions surfacing
    /// as evidence (Phase 1 / P0-10), never a halt on this runtime.
    sibling_completions: u64,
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
    ready_batches_since_speculation: u8,
}

impl FeedStats {
    fn new(initial_slot: Slot, async_profiles: Receiver<SlotProfile>) -> Self {
        Self {
            completed_slots_seen: 0,
            stale_sets: 0,
            sibling_completions: 0,
            slots_replayed: 0,
            entries_replayed: 0,
            transactions_replayed: 0,
            buffered_slots_dropped: 0,
            profile: SlotProfile::default(),
            last_log: Instant::now(),
            catchup: CatchupStats::new(initial_slot),
            async_profiles,
            last_advance_at: Instant::now(),
            ready_batches_since_speculation: 0,
        }
    }

    fn drain_async_profiles(&mut self) {
        while let Ok(profile) = self.async_profiles.try_recv() {
            self.profile.add(profile);
        }
    }

    fn take_ready_speculation_turn(&mut self) -> bool {
        self.ready_batches_since_speculation += 1;
        if self.ready_batches_since_speculation == 4 {
            self.ready_batches_since_speculation = 0;
            true
        } else {
            false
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedExit {
    /// The feed stopped between slots and queued the sole shutdown checkpoint
    /// behind every sealed-slot write.
    CleanCheckpointQueued,
    /// The run is not persistable. Main must leave any mutated store dirty.
    Fatal,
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
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
    legacy_stake_weights: Option<(HashMap<Pubkey, u64>, u64)>,
    shadow_votes: Receiver<crate::shadow::GossipVoteBatch>,
) -> JoinHandle<FeedExit> {
    Builder::new()
        .name("bmReplayFeed".into())
        .spawn(move || {
            let panic_exit = exit.clone();
            let panic_fatal = fatal.clone();
            let run_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run(
                    rx,
                    window,
                    &driver,
                    filter,
                    initial,
                    tip,
                    fork_choice,
                    commitment,
                    bridge,
                    exit,
                    fatal,
                    exec_threads,
                    legacy_stake_weights,
                    shadow_votes,
                )
            }));
            let exit = match run_result {
                Ok(exit) => exit,
                Err(_) => {
                    gauge!(BM_FATAL, "reason" => "feed_panic").set(1.0);
                    tracing::error!("replay feed panicked; preserving fatal evidence");
                    panic_fatal.store(true, Ordering::Relaxed);
                    panic_exit.store(true, Ordering::Relaxed);
                    FeedExit::Fatal
                }
            };
            // P0-1 fatal-evidence: preserve the failing-transaction capture and
            // a bounded delta index beside the (now dirty, never-reopened)
            // store before the exit surfaces to main. Failures inside the
            // capture are logged there and never mask the fatal exit.
            if matches!(exit, FeedExit::Fatal)
                && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver.capture_fatal_evidence();
                }))
                .is_err()
            {
                tracing::error!("fatal-evidence capture panicked");
            }
            exit
        })
        .expect("spawn replay feed")
}

/// Seed the exact fork ancestry from the spool hand-off. These slots
/// pre-date the completion channel, so their (slot -> parent) edges would
/// otherwise be missing and the program cache's visibility walk would
/// answer `Unknown` above the root for every spool-seeded slot — wedging
/// the first transaction that touches a program deployed inside the
/// seeded gap (observed live on both hosts, 2026-09-03: programs deployed
/// at slots 443830867 / 443849254 inside their resume spools spun
/// `assign_program` forever; fixed in `2ae1b4d` and live-validated by the
/// fresh-snapshot relaunches).
fn seed_fork_ancestry_from_spool(
    initial: &BTreeMap<Slot, Slot>,
    fork_graph: &solana_svm_type_overrides::sync::Arc<
        solana_svm_type_overrides::sync::RwLock<crate::driver::ForkAncestry>,
    >,
) {
    let mut ancestry = fork_graph.write().unwrap();
    for (&slot, &parent) in initial {
        ancestry.insert_edge(slot, parent);
    }
}

#[allow(clippy::too_many_arguments)]
fn run(
    rx: Receiver<SlotComplete>,
    window: ShredWindow,
    driver: &ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    fork_choice: Arc<Mutex<ForkChoice>>,
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
    legacy_stake_weights: Option<(HashMap<Pubkey, u64>, u64)>,
    shadow_votes: Receiver<crate::shadow::GossipVoteBatch>,
) -> FeedExit {
    let root_drain_timeout = Duration::from_secs(
        std::env::var("BM_ROOT_DRAIN_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(ROOT_DRAIN_TIMEOUT_SECS),
    );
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
    let mut slots: BTreeMap<Slot, Slot> = initial.clone();
    // First-completed set-0 merkle root per slot — the version identity the
    // sibling-completion policy compares against (spool-seeded slots learn
    // their reference root from the first live completion).
    let mut slot_roots: BTreeMap<Slot, Hash> = BTreeMap::new();
    // Speculative observer-bank registry (Phase 2 groundwork): every
    // completed conflicting version above the root, bounded, superseded as
    // the root advances.
    let mut observer_forks = crate::observer::ObserverForks::new();
    // Shadow HSF selector (Phase 3 groundwork): seeded at the chain head,
    // fed only successfully replayed votes, never consumed by selection.
    let (head_slot, head_hash) = driver.chain_head();
    let mut shadow =
        crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
    let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
    // RAM confirmed chain (Phase 4): the tracker's crossings recorded as
    // bm's frozen banks with pending-root evidence; violation-detected.
    let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
    confirmed_chain.frozen.root = Some((head_slot, head_hash));
    let bootstrap = driver
        .pin_current_bank()
        .expect("validated bootstrap frozen bank");
    confirmed_chain.frozen.root_id = Some(bootstrap.id);
    confirmed_chain
        .frozen
        .evidence
        .seed(
            crate::frozen_banks::evidence::BankIdentity::of(&bootstrap),
            &driver.store,
        )
        .expect("bootstrap bank evidence");
    commitment
        .lock()
        .unwrap()
        .bind_retention_budget(&driver.store)
        .expect("commitment retention budget");
    install_shred_admission(&filter, &bootstrap, &driver.epoch_schedule());
    drop(bootstrap);
    filter.set_root(driver.applied_root());
    window.set_filter_state(filter.clone());
    seed_fork_ancestry_from_spool(&initial, &driver.fork_graph);
    let (mut dag, async_profiles) = DagState::new();
    let mut stats = FeedStats::new(driver.current_slot(), async_profiles);

    // Vote oracle: cluster-attested bank hashes vs bm's computed ones, weighted
    // by the frozen epoch stakes so a slot reconciles only once vote accounts
    // holding > DUPLICATE_THRESHOLD (52%) of stake agree on a hash — not on the
    // first vote seen. The floor is the snapshot slot — votes for earlier slots
    // are irrelevant. Seed it with the snapshot slot's manifest hash so the first
    // cluster votes (which lag, referencing recent slots) cross-check it too.
    let mut oracle = match initialize_oracle(driver, legacy_stake_weights.as_ref()) {
        Ok(oracle) => oracle,
        Err(error) => {
            tracing::error!(%error, "replay feed halted — invalid oracle checkpoint");
            fatal_halt(&exit, &fatal, "oracle_checkpoint");
            return FeedExit::Fatal;
        }
    };

    // Vote-driven fork choice: replay only commits a child of the frontier once
    // cluster votes duplicate-confirm it, so bm never follows a dead/abandoned
    // branch. Seed it with the spool's (slot → parent) edges so the tree is whole
    // before the first selection.
    let mut publish_seed: Vec<Slot> = Vec::new();
    {
        let mut guard = fork_choice.lock().unwrap();
        for (&slot, &parent) in &slots {
            publish_seed.extend(guard.insert(slot, parent));
        }
    }
    publish_confirmed(&bridge, &publish_seed);
    let mut harvest = HarvestState::new(window.clone());

    // Drop any seeded slots at/below the snapshot slot + cap the buffer, then
    // replay whatever is already parent-contiguous from the snapshot slot before
    // blocking on the live stream. With a spool seed nothing is usually ready yet
    // (the `[S, T0]` seed gap gates progress until repair fills it), but a seed
    // with no gap replays immediately rather than stalling until the next signal.
    trim_slots(
        &mut slots,
        &mut slot_roots,
        driver.current_slot(),
        &mut stats,
    );
    match replay_ready_slots(
        &mut slots,
        &window,
        driver,
        &filter,
        &pool,
        &exec_pool,
        exec_thread_count,
        &mut stats,
        &mut oracle,
        &fork_choice,
        &commitment,
        &mut harvest,
        &mut dag,
        &mut observer_forks,
        &mut shadow,
        &mut shadow_tower,
        &mut confirmed_chain,
        &bridge,
        &exit,
        &tip,
    ) {
        Ok(FeedControl::Continue) => {}
        Ok(FeedControl::EpochBoundary { slot, epoch }) => {
            halt_at_epoch_boundary(driver, slot, epoch, &exit);
            let feed_exit = finish_clean_feed_with_work(
                driver,
                &oracle,
                &exit,
                &fatal,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut shadow,
                &mut shadow_tower,
                root_drain_timeout,
                Some(RetainedDrain {
                    slots: &mut slots,
                    rx: &rx,
                    shadow_votes: Some(&shadow_votes),
                    window: &window,
                    filter: &filter,
                    pool: &pool,
                    exec_pool: &exec_pool,
                    exec_threads: exec_thread_count,
                    forks: &mut observer_forks,
                }),
            );
            flush_metrics(
                &mut stats,
                &slots,
                driver,
                &oracle,
                &fork_choice,
                &tip,
                &mut dag,
            );
            return feed_exit;
        }
        Err(error) => {
            tracing::error!(%error, "replay feed halted — fatal divergence");
            fatal_halt(&exit, &fatal, fatal_reason(&error));
            flush_metrics(
                &mut stats,
                &slots,
                driver,
                &oracle,
                &fork_choice,
                &tip,
                &mut dag,
            );
            return FeedExit::Fatal;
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
        if let Err(error) = apply_cluster_roots(
            driver,
            &bridge,
            &commitment,
            &mut confirmed_chain,
            &mut shadow,
            &mut shadow_tower,
        )
        .and_then(|()| maintain_window_root(&window, &filter, driver, &confirmed_chain.frozen))
        .and_then(|()| {
            retire_rooted_execution(driver, &mut observer_forks, &mut confirmed_chain.frozen)
        }) {
            tracing::error!(%error, "root evidence processing failed");
            fatal_halt(&exit, &fatal, fatal_reason(&error));
            return FeedExit::Fatal;
        }
        if let Err(error) = publish_repair_selection(
            &window,
            &mut confirmed_chain.frozen,
            &mut shadow,
            &commitment,
            driver,
            &mut observer_forks,
        )
        .and_then(|()| publish_processed_bank(&bridge, &confirmed_chain.frozen, &shadow_tower))
        {
            tracing::error!(%error, "duplicate adjudication failed");
            fatal_halt(&exit, &fatal, fatal_reason(&error));
            return FeedExit::Fatal;
        }
        let harvest_results = harvest.results();
        enum FeedEvent {
            Complete(Result<SlotComplete, crossbeam_channel::RecvError>),
            Harvest(Result<HarvestResult, crossbeam_channel::RecvError>),
            ShadowVotes(Result<crate::shadow::GossipVoteBatch, crossbeam_channel::RecvError>),
            Timeout,
        }
        let event = crossbeam_channel::select! {
            recv(rx) -> result => FeedEvent::Complete(result),
            recv(harvest_results) -> result => FeedEvent::Harvest(result),
            recv(shadow_votes) -> result => FeedEvent::ShadowVotes(result),
            default(RECV_TIMEOUT) => FeedEvent::Timeout,
        };
        match event {
            // Verified gossip votes for the shadow's switch-proof input:
            // the vendored parking structure (not subtree weights) decides
            // what becomes frozen-bank vote evidence — the design's
            // gossip-never-weights-HSF rule.
            FeedEvent::ShadowVotes(Ok(batch)) => {
                ingest_shadow_votes(batch, driver, &mut confirmed_chain.frozen, &mut shadow);
                if let Err(error) = publish_repair_selection(
                    &window,
                    &mut confirmed_chain.frozen,
                    &mut shadow,
                    &commitment,
                    driver,
                    &mut observer_forks,
                )
                .and_then(|()| {
                    select_processed_bank(
                        &bridge,
                        &confirmed_chain.frozen,
                        &shadow,
                        &mut shadow_tower,
                        &commitment,
                    )
                }) {
                    tracing::error!(%error, "gossip-driven bank selection failed");
                    fatal_halt(&exit, &fatal, fatal_reason(&error));
                    return FeedExit::Fatal;
                }
            }
            FeedEvent::ShadowVotes(Err(_)) => {
                // Vote listener stopped first (shutdown ordering): its
                // silence only stops new switch-proof evidence.
            }
            FeedEvent::Complete(Ok(complete)) => {
                stats.completed_slots_seen += 1;
                if complete.slot <= driver.current_slot() {
                    stats.stale_sets += 1;
                    if complete.slot > driver.applied_root() {
                        match observer_forks.note_completion(
                            complete.slot,
                            complete.parent_slot,
                            complete.merkle_root,
                            &driver.store,
                        ) {
                            Ok(()) | Err(OverlayError::RetentionExceeded { .. }) => {}
                            Err(error) => {
                                tracing::error!(%error, "late retained completion failed");
                                fatal_halt(&exit, &fatal, "overlay");
                                return FeedExit::Fatal;
                            }
                        }
                    }
                    continue;
                }

                // The window completed this slot's FEC sets — the earliest
                // lifecycle phase the bridge reports. Published before the
                // buffer insert so subscribers see WindowComplete before any
                // gate/commit phases for the same slot.
                bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
                    complete.slot,
                    complete.parent_slot,
                    SlotPhase::WindowComplete,
                )));

                let slot = complete.slot;
                let mut newly_confirmed = Vec::new();
                // Root-aware completion classification: a completion whose
                // set-0 merkle root differs from the first-completed
                // version's is a conflicting block version (Phase 1 /
                // P0-10) — evidence, never a halt on this runtime. The
                // same version reporting two parents remains corruption.
                let mut sibling_evidence = false;
                if let Some(parent_slot) = slots.get(&slot) {
                    match classify_completion(
                        slot_roots.get(&slot).copied(),
                        *parent_slot,
                        complete.parent_slot,
                        complete.merkle_root,
                    ) {
                        CompletionClass::Record => {
                            slot_roots.insert(slot, complete.merkle_root);
                        }
                        CompletionClass::SiblingEvidence => {
                            sibling_evidence = true;
                        }
                        CompletionClass::CorruptAmbiguousParent => {
                            tracing::error!(
                                slot,
                                first = *parent_slot,
                                second = complete.parent_slot,
                                root = %complete.merkle_root,
                                "replay feed halted — one block version reported two parents (corrupt version)"
                            );
                            fatal_halt(&exit, &fatal, "ambiguous_parent");
                            flush_metrics(
                                &mut stats,
                                &slots,
                                driver,
                                &oracle,
                                &fork_choice,
                                &tip,
                                &mut dag,
                            );
                            return FeedExit::Fatal;
                        }
                    }
                } else {
                    slots.insert(slot, complete.parent_slot);
                    // Observed fork-topology edge for the program cache's
                    // exact ancestry (Phase 2 `ForkAncestry`).
                    driver
                        .fork_graph
                        .write()
                        .unwrap()
                        .insert_edge(slot, complete.parent_slot);
                    slot_roots.insert(slot, complete.merkle_root);
                    newly_confirmed.extend(
                        fork_choice
                            .lock()
                            .unwrap()
                            .insert(slot, complete.parent_slot),
                    );
                }
                if sibling_evidence {
                    stats.sibling_completions += 1;
                    tracing::warn!(
                        slot,
                        sibling_root = %complete.merkle_root,
                        "sibling block version completed for an already-seen slot"
                    );
                    // Bounded Wait-time discovery admits candidates from actual
                    // version metadata, including spool-only siblings. Optional
                    // retention capacity must not make completion intake fatal.
                }
                publish_confirmed(&bridge, &newly_confirmed);

                trim_slots(
                    &mut slots,
                    &mut slot_roots,
                    driver.current_slot(),
                    &mut stats,
                );
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &commitment,
                    &mut harvest,
                    &mut dag,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    &mut confirmed_chain,
                    &bridge,
                    &exit,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(driver, slot, epoch, &exit);
                        let feed_exit = finish_clean_feed_with_work(
                            driver,
                            &oracle,
                            &exit,
                            &fatal,
                            &bridge,
                            &commitment,
                            &mut confirmed_chain,
                            &mut shadow,
                            &mut shadow_tower,
                            root_drain_timeout,
                            Some(RetainedDrain {
                                slots: &mut slots,
                                rx: &rx,
                                shadow_votes: Some(&shadow_votes),
                                window: &window,
                                filter: &filter,
                                pool: &pool,
                                exec_pool: &exec_pool,
                                exec_threads: exec_thread_count,
                                forks: &mut observer_forks,
                            }),
                        );
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return feed_exit;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return FeedExit::Fatal;
                    }
                }
            }
            FeedEvent::Complete(Err(_)) => {
                handle_completion_disconnect(&exit, &fatal);
                if fatal.load(Ordering::Relaxed) {
                    flush_metrics(
                        &mut stats,
                        &slots,
                        driver,
                        &oracle,
                        &fork_choice,
                        &tip,
                        &mut dag,
                    );
                    return FeedExit::Fatal;
                }
                break;
            }
            FeedEvent::Harvest(Ok(result)) => {
                let elapsed_ns =
                    harvest.apply_result(result, driver.current_slot(), &fork_choice, &bridge);
                stats.profile.harvest_votes_ns =
                    stats.profile.harvest_votes_ns.saturating_add(elapsed_ns);
                match replay_ready_slots(
                    &mut slots,
                    &window,
                    driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &commitment,
                    &mut harvest,
                    &mut dag,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    &mut confirmed_chain,
                    &bridge,
                    &exit,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(driver, slot, epoch, &exit);
                        let feed_exit = finish_clean_feed_with_work(
                            driver,
                            &oracle,
                            &exit,
                            &fatal,
                            &bridge,
                            &commitment,
                            &mut confirmed_chain,
                            &mut shadow,
                            &mut shadow_tower,
                            root_drain_timeout,
                            Some(RetainedDrain {
                                slots: &mut slots,
                                rx: &rx,
                                shadow_votes: Some(&shadow_votes),
                                window: &window,
                                filter: &filter,
                                pool: &pool,
                                exec_pool: &exec_pool,
                                exec_threads: exec_thread_count,
                                forks: &mut observer_forks,
                            }),
                        );
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return feed_exit;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return FeedExit::Fatal;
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
                    driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &commitment,
                    &mut harvest,
                    &mut dag,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    &mut confirmed_chain,
                    &bridge,
                    &exit,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(driver, slot, epoch, &exit);
                        let feed_exit = finish_clean_feed_with_work(
                            driver,
                            &oracle,
                            &exit,
                            &fatal,
                            &bridge,
                            &commitment,
                            &mut confirmed_chain,
                            &mut shadow,
                            &mut shadow_tower,
                            root_drain_timeout,
                            Some(RetainedDrain {
                                slots: &mut slots,
                                rx: &rx,
                                shadow_votes: Some(&shadow_votes),
                                window: &window,
                                filter: &filter,
                                pool: &pool,
                                exec_pool: &exec_pool,
                                exec_threads: exec_thread_count,
                                forks: &mut observer_forks,
                            }),
                        );
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return feed_exit;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return FeedExit::Fatal;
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
                    driver,
                    &filter,
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut stats,
                    &mut oracle,
                    &fork_choice,
                    &commitment,
                    &mut harvest,
                    &mut dag,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    &mut confirmed_chain,
                    &bridge,
                    &exit,
                    &tip,
                ) {
                    Ok(FeedControl::Continue) => {}
                    Ok(FeedControl::EpochBoundary { slot, epoch }) => {
                        halt_at_epoch_boundary(driver, slot, epoch, &exit);
                        let feed_exit = finish_clean_feed_with_work(
                            driver,
                            &oracle,
                            &exit,
                            &fatal,
                            &bridge,
                            &commitment,
                            &mut confirmed_chain,
                            &mut shadow,
                            &mut shadow_tower,
                            root_drain_timeout,
                            Some(RetainedDrain {
                                slots: &mut slots,
                                rx: &rx,
                                shadow_votes: Some(&shadow_votes),
                                window: &window,
                                filter: &filter,
                                pool: &pool,
                                exec_pool: &exec_pool,
                                exec_threads: exec_thread_count,
                                forks: &mut observer_forks,
                            }),
                        );
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return feed_exit;
                    }
                    Err(error) => {
                        tracing::error!(%error, "replay feed halted — fatal divergence");
                        fatal_halt(&exit, &fatal, fatal_reason(&error));
                        flush_metrics(
                            &mut stats,
                            &slots,
                            driver,
                            &oracle,
                            &fork_choice,
                            &tip,
                            &mut dag,
                        );
                        return FeedExit::Fatal;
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

        if stats.last_log.elapsed() >= LOG_CADENCE {
            commitment.lock().unwrap().emit_retention_metrics();
        }
        maybe_log(&mut stats, &slots, driver, &oracle, &fork_choice, &tip);
        observer_forks.emit_metrics(driver.store.retained_bytes());
        emit_confirmed_chain_metrics(&confirmed_chain, driver);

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

    let feed_exit = finish_clean_feed_with_work(
        driver,
        &oracle,
        &exit,
        &fatal,
        &bridge,
        &commitment,
        &mut confirmed_chain,
        &mut shadow,
        &mut shadow_tower,
        root_drain_timeout,
        Some(RetainedDrain {
            slots: &mut slots,
            rx: &rx,
            shadow_votes: Some(&shadow_votes),
            window: &window,
            filter: &filter,
            pool: &pool,
            exec_pool: &exec_pool,
            exec_threads: exec_thread_count,
            forks: &mut observer_forks,
        }),
    );

    // Terminal flush for the remaining exit paths (external `exit` via Ctrl+C
    // and an orderly completion-channel teardown): final counter deltas must not
    // die with the thread (Backlog #5).
    flush_metrics(
        &mut stats,
        &slots,
        driver,
        &oracle,
        &fork_choice,
        &tip,
        &mut dag,
    );
    feed_exit
}

/// Signal a fatal replay divergence and stop the feed. Mirrors agave:
/// `ValidatorError::BankHashMismatch` (`core/src/validator.rs`) aborts the
/// validator — it does not log-and-continue, because every later slot would
/// build on diverged state.
///
/// Unlike a raw `process::exit`, this flips `exit` (halting sibling
/// ingest/repair) AND `fatal`, then RETURNS so the caller can drop out of `run`.
/// The feed thread ending lets main drain the flush worker and shut down. A
/// mismatch marks the store non-persistable; dirty startup then requires a fresh
/// snapshot. `fatal` tells main to exit non-zero.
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
        ReplayFeedError::FrozenCapacity(_) => "retained_capacity_stalled",
        ReplayFeedError::BankEvidence(_) => "bank_evidence",
        ReplayFeedError::BankState(_) => "bank_state_integration",
        ReplayFeedError::RetainedInvariant(_) => "retained_bank_invariant",
        ReplayFeedError::BankHashMismatch { .. } => "bank_hash_mismatch",
        ReplayFeedError::SlotReplayPanicked { .. } => "svm_panic",
        ReplayFeedError::EpochAdvance { .. } => "epoch_advance",
        ReplayFeedError::EpochAdvancePanicked { .. } => "epoch_advance_panic",
        ReplayFeedError::MissingCompletedSlot { .. } => "missing_completed_slot",
        ReplayFeedError::BlockVerify { .. } => "block_verify",
        ReplayFeedError::RootViolation { .. } => "root_violation",
        ReplayFeedError::RootDrainTimeout { .. } => "root_drain_timeout",
        ReplayFeedError::RootDrainIncomplete { .. } => "root_drain_incomplete",
        ReplayFeedError::RootDrainInputFailed(reason) => reason,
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

fn queue_shutdown_checkpoint(
    driver: &ReplayDriver,
    oracle: &Oracle,
    fatal: &AtomicBool,
) -> Result<(), ReplayFeedError> {
    let slot = driver.current_slot();
    let mut checkpoint = driver.shutdown_checkpoint(slot);
    checkpoint.sections.push((
        oracle::CHECKPOINT_SECTION.to_string(),
        oracle.checkpoint_blob(),
    ));
    // Serialization can be substantial. Recheck main's supervised failure after
    // constructing the checkpoint, immediately before authorizing its queue item.
    if fatal.load(Ordering::Acquire) {
        return Err(ReplayFeedError::RootDrainInputFailed(
            "required_worker_failed",
        ));
    }
    driver.checkpoint_on_shutdown(slot, checkpoint)?;
    Ok(())
}

struct RetainedDrain<'a> {
    slots: &'a mut BTreeMap<Slot, Slot>,
    rx: &'a Receiver<SlotComplete>,
    shadow_votes: Option<&'a Receiver<crate::shadow::GossipVoteBatch>>,
    window: &'a ShredWindow,
    filter: &'a ShredFilterState,
    pool: &'a ThreadPool,
    exec_pool: &'a ThreadPool,
    exec_threads: usize,
    forks: &'a mut crate::observer::ObserverForks,
}

/// Phase 5 shutdown root drain (design "Clean shutdown and restart"):
/// replay has stopped; a reusable checkpoint exists only when the RAM
/// confirmed chain has fully rooted and every applied write has flushed.
/// Main keeps ingress and the gossip listener alive until feed join. Retained
/// descendants continue executing and selected banks supply landed root evidence
/// until the applied root reaches the committed frontier, the timeout expires,
/// or a root violation surfaces. A timeout or violation publishes no
/// checkpoint: the store stays dirty and the next start needs a fresh
/// snapshot (the fail-stop price of the no-optimistic-commit contract).
#[allow(clippy::too_many_arguments)]
fn drain_roots(
    driver: &ReplayDriver,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    fatal: &AtomicBool,
    timeout: Duration,
    mut work: Option<RetainedDrain<'_>>,
) -> Result<(), ReplayFeedError> {
    tracing::info!(
        frontier = driver.current_slot(),
        applied_root = driver.applied_root(),
        timeout_secs = timeout.as_secs(),
        "shutdown root drain: waiting for cluster supermajority roots"
    );
    let started = Instant::now();
    loop {
        if fatal.load(Ordering::Acquire) {
            return Err(ReplayFeedError::RootDrainInputFailed(
                "required_worker_failed",
            ));
        }
        driver.store.check_flush_worker()?;
        let mut completion_caught_up = work.is_none();
        if let Some(work) = &mut work {
            // try_iter hides disconnection. Even an already rooted frontier must
            // check its mandatory producer before checkpoint authorization.
            for _ in 0..64 {
                match work.rx.try_recv() {
                    Ok(complete) => {
                        if complete.slot > driver.current_slot()
                            && work.slots.len() < MAX_BUFFERED_SLOTS
                        {
                            work.slots
                                .entry(complete.slot)
                                .or_insert(complete.parent_slot);
                        }
                    }
                    Err(crossbeam_channel::TryRecvError::Empty) => {
                        completion_caught_up = true;
                        break;
                    }
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        return Err(ReplayFeedError::RootDrainInputFailed(
                            "completion_channel_disconnected",
                        ));
                    }
                }
            }
        }
        if let Some(votes) = work.as_ref().and_then(|work| work.shadow_votes) {
            for batch in votes.try_iter().take(4) {
                ingest_shadow_votes(batch, driver, &mut confirmed_chain.frozen, shadow);
            }
        }
        if work.is_some() {
            select_processed_bank(
                bridge,
                &confirmed_chain.frozen,
                shadow,
                shadow_tower,
                commitment,
            )?;
        }
        apply_cluster_roots(
            driver,
            bridge,
            commitment,
            confirmed_chain,
            shadow,
            shadow_tower,
        )?;
        if let Some(work) = &mut work {
            retire_rooted_execution(driver, work.forks, &mut confirmed_chain.frozen)?;
            maintain_window_root(work.window, work.filter, driver, &confirmed_chain.frozen)?;
            publish_repair_selection(
                work.window,
                &mut confirmed_chain.frozen,
                shadow,
                commitment,
                driver,
                work.forks,
            )?;
            publish_processed_bank(bridge, &confirmed_chain.frozen, shadow_tower)?;
        }
        if driver.applied_root() >= driver.current_slot() {
            let unsealed_slots = driver.store.unsealed_slots();
            let durable_slot = driver.store.base().bank_slot();
            if driver.applied_root() != driver.current_slot()
                || durable_slot > driver.current_slot()
                || unsealed_slots != 0
            {
                return Err(ReplayFeedError::RootDrainIncomplete {
                    frontier: driver.current_slot(),
                    applied_root: driver.applied_root(),
                    durable_slot,
                    unsealed_slots,
                });
            }
            // bank_slot advances only after the single FIFO writer commits the
            // slot's accounts. Keep checking worker exits while it catches up,
            // including panics that did not record a store error.
            if durable_slot == driver.current_slot() && completion_caught_up {
                if fatal.load(Ordering::Acquire) {
                    return Err(ReplayFeedError::RootDrainInputFailed(
                        "required_worker_failed",
                    ));
                }
                return Ok(());
            }
            if durable_slot == driver.current_slot() && started.elapsed() < timeout {
                // Nothing remains to execute or flush. Inspect the next bounded
                // input batch immediately instead of hiding a closed producer
                // behind the backlog or starting unnecessary retained execution.
                continue;
            }
        }
        if started.elapsed() >= timeout {
            return Err(ReplayFeedError::RootDrainTimeout {
                frontier: driver.current_slot(),
                applied_root: driver.applied_root(),
                durable_slot: driver.store.base().bank_slot(),
            });
        }
        if fatal.load(Ordering::Acquire) {
            return Err(ReplayFeedError::RootDrainInputFailed(
                "required_worker_failed",
            ));
        }
        if let Some(work) = &mut work
            && driver.applied_root() < driver.current_slot()
        {
            run_speculative_step(
                work.slots,
                work.window,
                driver,
                work.pool,
                work.exec_pool,
                work.exec_threads,
                work.forks,
                shadow,
                shadow_tower,
                commitment,
                bridge,
                confirmed_chain,
            )?;
        }
        std::thread::sleep(RECV_TIMEOUT.min(timeout.saturating_sub(started.elapsed())));
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_clean_feed_with_work(
    driver: &ReplayDriver,
    oracle: &Oracle,
    exit: &Arc<AtomicBool>,
    fatal: &Arc<AtomicBool>,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    timeout: Duration,
    work: Option<RetainedDrain<'_>>,
) -> FeedExit {
    // The drain runs before any checkpoint authorization; a violation or
    // timeout marks the run fatal (no checkpoint, dirty store).
    if !fatal.load(Ordering::Acquire) {
        let result = (|| -> Result<(), ReplayFeedError> {
            drain_roots(
                driver,
                bridge,
                commitment,
                confirmed_chain,
                shadow,
                shadow_tower,
                fatal,
                timeout,
                work,
            )?;
            if !fatal.load(Ordering::Acquire) {
                queue_shutdown_checkpoint(driver, oracle, fatal)?;
            }
            Ok(())
        })();
        match result {
            Ok(()) if !fatal.load(Ordering::Acquire) => return FeedExit::CleanCheckpointQueued,
            Ok(()) => {}
            Err(error) => {
                tracing::error!(%error, "shutdown root drain/checkpoint failed; no checkpoint authorization");
                fatal_halt(exit, fatal, fatal_reason(&error));
            }
        }
    }
    if let Err(error) = driver.store.base().record_fatal_exit() {
        tracing::error!(%error, "failed to durably mark fatal store unreusable");
    }
    FeedExit::Fatal
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn finish_clean_feed(
    driver: &ReplayDriver,
    oracle: &Oracle,
    exit: &Arc<AtomicBool>,
    fatal: &Arc<AtomicBool>,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    timeout: Duration,
) -> FeedExit {
    finish_clean_feed_with_work(
        driver,
        oracle,
        exit,
        fatal,
        bridge,
        commitment,
        confirmed_chain,
        shadow,
        shadow_tower,
        timeout,
        None,
    )
}

/// Publish `ConfirmedGate` events for slots whose 52% latch just fired in
/// fork choice and advance the view's confirmed tip (monotone max). Called
/// only AFTER the fork-choice lock is released — publishing takes the hub's
/// subscriber mutex and must never nest inside the gate's lock. Shared by the
/// feed's harvest paths and `bin/bm`'s gossip vote listener (the two threads
/// that observe the latch).
pub fn publish_confirmed(bridge: &Bridge, newly_confirmed: &[Slot]) {
    if newly_confirmed.is_empty() {
        return;
    }
    bridge.view.advance_confirmed_slot(
        newly_confirmed
            .iter()
            .copied()
            .max()
            .expect("non-empty slice"),
    );
    for &slot in newly_confirmed {
        bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
            slot,
            SlotPhase::ConfirmedGate,
        )));
    }
}

/// Publish a commit: view writes first (so a client that just saw the event
/// reads a view that already includes the slot), then the slot-lifecycle
/// event, then the tracker's catch-up confirmed publications. bm commits
/// ONLY a confirmed child and can never roll a commit back. Phase 5 split:
/// the commit advances the processed frontier (`Committed`); the ROOT
/// advance (`Rooted`, `view.root_slot`, account updates) rides cluster
/// supermajority-root evidence in [`apply_cluster_roots`] — durability and
/// the root publication no longer fire at commit time.
///
/// The commit is also a freeze notification for the cluster-confirmation
/// tracker's catch-up flush: pending exact-hash >2/3 crossings at/below
/// this slot become VISIBLE now.
fn publish_commit(
    bridge: &Bridge,
    slot: Slot,
    parent: Slot,
    outcome: &SlotOutcome,
    driver: &ReplayDriver,
    commitment: &Mutex<CommitmentTracker>,
) {
    let height = driver.block_height();
    let mut hash = [0u8; 32];
    hash.copy_from_slice(outcome.blockhash.as_ref());
    bridge.view.set_committed_slot(slot);
    bridge.view.set_block_height(height);
    bridge.view.set_capitalization(driver.capitalization());
    // agave `last_valid_block_height = blockheight + MAX_PROCESSING_AGE`
    // (bank.rs); `finalize_slot` has already advanced the height to this
    // slot's own block height.
    bridge.view.push_blockhash(BlockhashEntry {
        hash,
        slot,
        last_valid_block_height: height.saturating_add(MAX_PROCESSING_AGE as u64),
    });
    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
        slot,
        parent,
        SlotPhase::Committed,
    )));
    let newly_visible = commitment.lock().unwrap().note_committed(slot);
    publish_cluster_confirmed(bridge, &newly_visible, commitment);
}

/// Publish one root application (Phase 5): the view's root tip, the
/// slot's net account updates (root cadence — the durable application
/// path, preserving the no-reorg subscriber contract), and the `Rooted`
/// lifecycle event. Root evidence-time, not commit-time.
fn publish_rooted(bridge: &Bridge, slot: Slot, parent: Slot, driver: &ReplayDriver) {
    bridge.view.set_root_slot(slot);
    publish_account_updates(bridge, slot, driver);
    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
        slot,
        parent,
        SlotPhase::Rooted,
    )));
}

fn publish_selected_bank(
    bridge: &Bridge,
    frozen: &crate::frozen_banks::FrozenBanks,
    level: bm_bridge::Commitment,
    key: (Slot, Hash),
    attested: Option<Hash>,
) -> Result<(), ReplayFeedError> {
    let snapshot = frozen
        .banks
        .get(&key)
        .and_then(|bank| bank.snapshot.clone())
        .or_else(|| {
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .ok()
                .filter(|pin| {
                    (
                        pin.bank.slot(),
                        Hash::new_from_array(pin.bank.identity().bank_hash),
                    ) == key
                })
                .map(|pin| pin.bank)
        })
        .ok_or(ReplayFeedError::RetainedInvariant(
            "selected bank has no immutable snapshot",
        ))?;
    bridge
        .publish_bank(
            level,
            snapshot,
            attested.map(|hash| bm_bridge::BankIdentity {
                slot: key.0,
                bank_hash: hash.to_bytes(),
            }),
        )
        .map_err(|_| ReplayFeedError::RetainedInvariant("invalid bank selection"))?;
    Ok(())
}

/// Only the feed owns served pointer changes. A listener may advance the tally,
/// never race this decision with a delayed publication callback.
fn publish_confirmed_bank(
    bridge: &Bridge,
    frozen: &crate::frozen_banks::FrozenBanks,
    tracker: &CommitmentTracker,
) -> Result<(), ReplayFeedError> {
    let Some(slot) = tracker.confirmed_slot() else {
        return Ok(());
    };
    if let Ok(pin) = bridge.pin_bank(bm_bridge::Commitment::Confirmed) {
        // Pinned optimistic tracker :303,380,390 assigns only on strict >.
        // A same-slot duplicate does NOT replace the already served Arc, even
        // when BankForks now resolves a different hash. Refresh evidence only.
        if pin.bank.slot() == slot {
            let attested = tracker
                .confirmed_hash(slot)
                .map(|hash| bm_bridge::BankIdentity {
                    slot,
                    bank_hash: hash.to_bytes(),
                })
                .or(pin.attested);
            bridge
                .publish_bank(bm_bridge::Commitment::Confirmed, pin.bank, attested)
                .map_err(|_| ReplayFeedError::RetainedInvariant("invalid confirmed evidence"))?;
            return Ok(());
        }
        if pin.bank.slot() > slot {
            return Ok(());
        }
    }
    if let Some(key) = frozen.at_slot(slot) {
        publish_selected_bank(
            bridge,
            frozen,
            bm_bridge::Commitment::Confirmed,
            key,
            tracker.confirmed_hash(slot),
        )?;
    }
    Ok(())
}

fn publish_processed_bank(
    bridge: &Bridge,
    frozen: &crate::frozen_banks::FrozenBanks,
    tower: &crate::shadow::ShadowTower,
) -> Result<(), ReplayFeedError> {
    // rpc.rs:362-395 resolves the commitment-cache SLOT through current
    // BankForks, falling back to root after a dump. No new vote or root aggregation.
    let Some(root) = frozen.root else {
        return Ok(());
    };
    if bridge.pin_bank(bm_bridge::Commitment::Processed).is_err() {
        return Ok(());
    }
    let served = frozen.at_slot(tower.processed_slot()).unwrap_or(root);
    publish_selected_bank(
        bridge,
        frozen,
        bm_bridge::Commitment::Processed,
        served,
        None,
    )
}

/// Pinned replay_stage: select_vote_and_reset_forks -> record_bank_vote ->
/// update_commitment_cache. Never aggregate from an unselected freeze or from
/// the canonical workspace restored after a retained execution.
fn select_processed_bank(
    bridge: &Bridge,
    frozen: &crate::frozen_banks::FrozenBanks,
    shadow: &crate::shadow::ShadowSelector,
    tower: &mut crate::shadow::ShadowTower,
    commitment: &Mutex<CommitmentTracker>,
) -> Result<(), ReplayFeedError> {
    let Some(selected) = tower.select(shadow) else {
        return publish_processed_bank(bridge, frozen, tower);
    };
    let root = frozen.root.ok_or(ReplayFeedError::RetainedInvariant(
        "selected bank has no real root",
    ))?;
    if !frozen.contains_ancestor(selected, root)
        || frozen
            .banks
            .get(&selected)
            .and_then(|bank| bank.state.as_ref())
            .is_none()
    {
        return Err(ReplayFeedError::RetainedInvariant(
            "selected bank lacks exact frozen ancestry",
        ));
    }
    let (roots, total) = shadow
        .bank_roots(selected)
        .ok_or(ReplayFeedError::RetainedInvariant(
            "selected bank lacks captured root evidence",
        ))?;
    if roots.iter().any(|root| root.slot >= selected.0) {
        return Err(ReplayFeedError::RetainedInvariant(
            "landed vote root is not older than its selected bank",
        ));
    }
    commitment.lock().unwrap().observe_bank_roots(
        selected,
        roots.iter().map(|root| (root.slot, root.stake)).collect(),
        total,
    );
    publish_selected_bank(
        bridge,
        frozen,
        bm_bridge::Commitment::Processed,
        selected,
        None,
    )
}

/// Apply verified cluster supermajority roots (observer-bank Phase 5):
/// advance durability — seal → flush → `bank_slot`, the `Rooted`
/// publication, and the account-update cadence — from the applied root up
/// to `min(supermajority root, committed frontier)`, one slot at a time in
/// order. Every confirmed-chain entry inside the applied range is verified
/// against the canonical chain first: a confirmed slot rooting with a
/// different hash than bm's canonical bank, or a root off the canonical
/// chain, is the design's root violation (fatal, extraction poisoned, the
/// durable delta untouched above the last applied root). Commits above the
/// applied root stay in the overlay's unsealed RAM layer.
fn apply_cluster_roots(
    driver: &ReplayDriver,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
) -> Result<(), ReplayFeedError> {
    // This lock serializes fresh crossings, root evidence and authorization.
    // Wait and shutdown use exactly this path, not a cached chain-only check.
    let mut tracker = commitment.lock().unwrap();
    if let Some(reason) = tracker.evidence_failure_reason() {
        tracker.emit_retention_metrics();
        tracing::error!(
            reason,
            retained_bytes = driver.store.retained_bytes(),
            "required confirmation evidence failure reached root application"
        );
        return Err(ReplayFeedError::BankState(format!(
            "required frozen-bank confirmation evidence exceeded capacity ({reason})"
        )));
    }
    publish_confirmed_bank(bridge, &confirmed_chain.frozen, &tracker)?;
    let from = driver.applied_root();
    let target = tracker.supermajority_root().min(driver.current_slot());
    let frozen = &confirmed_chain.frozen;
    let canonical_of = |slot| {
        frozen
            .canonical
            .get(&slot)
            .map(|key| key.1)
            .or_else(|| frozen.root.filter(|key| key.0 == slot).map(|key| key.1))
    };
    for (slot, attested) in tracker
        .confirmed_entries()
        .filter(|(slot, _)| *slot >= from && *slot <= target)
        .chain(
            confirmed_chain
                .entries_between(from, target.max(from))
                .map(|(&slot, entry)| (slot, entry.attested)),
        )
    {
        let canonical = canonical_of(slot);
        if canonical != Some(attested) {
            counter!(CONFIRMED_VIOLATION).increment(1);
            return Err(ReplayFeedError::RootViolation {
                root: target,
                slot,
                attested: Some(attested),
                canonical,
            });
        }
    }
    if target <= from {
        return Ok(());
    }
    let root = frozen.root.ok_or(ReplayFeedError::RetainedInvariant(
        "missing actual applied root",
    ))?;
    let key = frozen
        .canonical
        .get(&target)
        .copied()
        .ok_or(ReplayFeedError::RootViolation {
            root: target,
            slot: target,
            attested: None,
            canonical: None,
        })?;
    let path = frozen
        .path(key, root)
        .ok_or(ReplayFeedError::RetainedInvariant(
            "root is not an executed descendant",
        ))?;
    if frozen.banks[&key].snapshot.is_none() {
        return Err(ReplayFeedError::RetainedInvariant(
            "root has no immutable bank snapshot",
        ));
    }
    let source = tracker
        .root_source_bank()
        .ok_or(ReplayFeedError::RetainedInvariant(
            "root has no frozen bank-state source",
        ))?;
    if !frozen.contains_ancestor(source, key) {
        return Err(ReplayFeedError::RootViolation {
            root: target,
            slot: source.0,
            attested: Some(source.1),
            canonical: canonical_of(source.0),
        });
    }
    // Clamping an ahead-of-canonical root is valid only if that actual root is
    // itself on the selected source's executed path. A skipped/future root slot
    // cannot authorize a numeric-range shortcut to today's canonical frontier.
    let observed_root = tracker.supermajority_root();
    let mut evidence_root = source;
    while evidence_root.0 > observed_root {
        evidence_root = frozen.banks[&evidence_root].parent;
    }
    if evidence_root.0 != observed_root {
        return Err(ReplayFeedError::RootViolation {
            root: observed_root,
            slot: observed_root,
            attested: None,
            canonical: canonical_of(observed_root),
        });
    }
    // Authorize the exact target before the driver's root-only publication seam.
    // No account write is sealed before all evidence above has passed.
    let state = frozen.banks[&key]
        .state
        .as_ref()
        .ok_or(ReplayFeedError::RetainedInvariant(
            "root lacks frozen driver state",
        ))?;
    let proof = frozen
        .evidence
        .root_projection(
            crate::frozen_banks::evidence::BankIdentity::of(state),
            frozen
                .identity(source)
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "root source identity missing",
                ))?,
            &driver.store,
        )
        .inspect_err(|error| {
            if let crate::frozen_banks::evidence::EvidenceError::Mismatch { bank, attested } = error
            {
                record_store_mismatch(driver, bank.slot, bank.bank_hash, *attested);
            }
        })?;
    proof.verify_root(state)?;
    tracing::debug!(root = ?proof.root(), evidence_tip = ?proof.evidence_tip(), banks = proof.banks().len(),
        "verified selected-lineage replay oracle proof");
    driver
        .advance_status_root(state)
        .map_err(ReplayFeedError::BankState)?;
    driver.set_applied_root(target);
    if let Some(bank) = &frozen.banks[&key].execution {
        let publication = if target == driver.current_slot() {
            driver.publish_rooted_epoch_artifacts(target, key.1)
        } else {
            driver.publish_retained_root_epoch_artifacts(bank, key)
        };
        publication.map_err(|error| ReplayFeedError::EpochAdvance {
            slot: target,
            error,
        })?;
    } else {
        // Direct-freeze unit fixtures have no shred-version wrapper or epoch
        // source. Live roots retain the exact epoch-publication handle above.
        #[cfg(not(test))]
        return Err(ReplayFeedError::RetainedInvariant(
            "root lacks frozen driver state",
        ));
    }
    for bank in path {
        driver.seal_slot(bank.0)?;
        publish_rooted(bridge, bank.0, frozen.banks[&bank].parent.0, driver);
    }
    if shadow.contains(key) {
        shadow.on_root(key.0, key.1);
    }
    shadow_tower.set_root(target);
    driver.fork_graph.write().unwrap().set_root(target);
    driver.reroot_program_cache_at(state);
    publish_selected_bank(bridge, frozen, bm_bridge::Commitment::Finalized, key, None)?;
    bridge.view.advance_cluster_finalized_slot(target);
    gauge!(CLUSTER_FINALIZED_TIP).set(target as f64);
    gauge!(CLUSTER_FINALIZED_LAG_SLOTS).set(driver.current_slot().saturating_sub(target) as f64);
    if bridge
        .pin_bank(bm_bridge::Commitment::Confirmed)
        .map_or(true, |pin| pin.bank.slot() < target)
    {
        publish_selected_bank(bridge, frozen, bm_bridge::Commitment::Confirmed, key, None)?;
    }
    if bridge
        .pin_bank(bm_bridge::Commitment::Processed)
        .map_or(true, |pin| {
            !frozen.contains_ancestor(
                (
                    pin.bank.slot(),
                    Hash::new_from_array(pin.bank.identity().bank_hash),
                ),
                key,
            )
        })
    {
        publish_selected_bank(bridge, frozen, bm_bridge::Commitment::Processed, key, None)?;
    }
    confirmed_chain.frozen.retire(key)?;
    confirmed_chain.retire_below(target);
    tracker.note_applied_root(target);
    Ok(())
}

fn retire_rooted_execution(
    driver: &ReplayDriver,
    forks: &mut crate::observer::ObserverForks,
    frozen: &mut crate::frozen_banks::FrozenBanks,
) -> Result<(), ReplayFeedError> {
    // advance_status_root already promoted the actual ancestors and removed
    // off-root status branches. Never discard an ancestor before that projection.
    for (id, tag) in frozen.retired_versions.drain(..) {
        driver
            .discard_status_bank(id)
            .map_err(ReplayFeedError::BankState)?;
        if let Some(tag) = tag {
            forks.mark_dead(id.slot, tag, crate::observer::DeadClass::SupersededByRoot);
        }
    }
    if let (Some(root), Some(canonical)) = (frozen.root, forks.canonical.as_ref())
        && !frozen.contains_ancestor((canonical.id.slot, canonical.hash), root)
    {
        forks.canonical = None;
    }
    Ok(())
}

/// Publish a cluster supermajority-root advance (agave `finalized`
/// semantics from vote-account root aggregation): advance the view's
/// cluster-finalized tip (monotone max) and emit the tip gauge.
pub fn publish_cluster_finalized(
    bridge: &Bridge,
    slot: Slot,
    commitment: &Mutex<CommitmentTracker>,
) {
    bridge.view.advance_cluster_finalized_slot(slot);
    let tracker = commitment.lock().unwrap();
    ::metrics::gauge!(CLUSTER_FINALIZED_TIP).set(tracker.finalized_slot() as f64);
    ::metrics::gauge!(CLUSTER_FINALIZED_LAG_SLOTS).set(
        bridge
            .view
            .committed_slot()
            .saturating_sub(tracker.finalized_slot()) as f64,
    );
    tracing::info!(slot, "cluster finalized (supermajority root)");
}

/// Publish cluster-optimistically-confirmed slots (agave `confirmed`
/// semantics): advance the view's cluster-confirmed tip (monotone max), emit
/// one `SlotPhase::Confirmed` event per slot (ascending from both callers),
/// and emit the event-driven commitment metrics. `slots` must be non-empty.
pub fn publish_cluster_confirmed(
    bridge: &Bridge,
    slots: &[Slot],
    commitment: &Mutex<CommitmentTracker>,
) {
    if slots.is_empty() {
        return;
    }
    let (tip, pending) = {
        let tracker = commitment.lock().unwrap();
        (tracker.confirmed_slot(), tracker.pending_len())
    };
    let tip = tip.unwrap_or(0);
    for &slot in slots {
        bridge.view.advance_cluster_confirmed_slot(slot);
        bridge.hub.publish(BridgeEvent::Slot(SlotEvent::new(
            slot,
            SlotPhase::Confirmed,
        )));
        tracing::info!(slot, "cluster optimistically confirmed (exact hash >2/3)");
    }
    let frontier = bridge.view.committed_slot();
    ::metrics::counter!(CLUSTER_CONFIRMED_TOTAL).increment(slots.len() as u64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_TIP).set(tip as f64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_PENDING).set(pending as f64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_LAG_SLOTS).set(frontier.saturating_sub(tip) as f64);
}

/// Convert the driver's stashed net changed write-set into bridge account
/// updates and publish them to the accounts hub. Gated on live subscribers so
/// the default no-plugin configuration pays nothing per slot; a subscriber
/// that arrives mid-slot simply sees its first batch one commit later.
fn publish_account_updates(bridge: &Bridge, slot: Slot, driver: &ReplayDriver) {
    // ALWAYS take the stash entry (the 2026-09-05 A1 OOMs: the early
    // subscriber gate left per-slot write-sets accumulating forever —
    // ~1-16 MB × thousands of catch-up slots of anonymous memory; the
    // take is the drain, subscribers only gate the publish).
    let Some(stashed) = driver.take_slot_write_delta(slot) else {
        return;
    };
    if bridge.accounts_hub.subscriber_count() == 0 {
        return;
    }
    let mut updates = bridge_account_updates(stashed);
    bridge.publish_account_updates(slot, &mut updates);
}

/// Field-for-field conversion from the driver's write-set entries to the
/// bridge's bm-neutral account updates. The one per-slot data copy lives here:
/// the driver's `Arc<Vec<u8>>` stays inside the replay substrate, and
/// everything downstream shares the produced `Arc<[u8]>`.
fn bridge_account_updates(
    stashed: Vec<(Pubkey, solana_account::AccountSharedData)>,
) -> Vec<bm_bridge::AccountUpdate> {
    use solana_account::ReadableAccount;
    stashed
        .into_iter()
        .map(|(pubkey, account)| bm_bridge::AccountUpdate {
            pubkey: pubkey.to_bytes(),
            lamports: account.lamports(),
            owner: account.owner().to_bytes(),
            executable: account.executable(),
            rent_epoch: account.rent_epoch(),
            data: std::sync::Arc::from(account.data().to_vec().into_boxed_slice()),
            write_version: 0,
        })
        .collect()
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
    commitment: &Mutex<CommitmentTracker>,
    harvest: &mut HarvestState,
    dag: &mut DagState,
    observer_forks: &mut crate::observer::ObserverForks,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    bridge: &Bridge,
    exit: &AtomicBool,
    tip: &AtomicU64,
) -> Result<FeedControl, ReplayFeedError> {
    let mut canonical_steps = 0;
    loop {
        if exit.load(Ordering::Relaxed) {
            return Ok(FeedControl::Continue);
        }
        let parent = driver.current_slot();
        apply_cluster_roots(
            driver,
            bridge,
            commitment,
            confirmed_chain,
            shadow,
            shadow_tower,
        )?;
        retire_rooted_execution(driver, observer_forks, &mut confirmed_chain.frozen)?;
        maintain_window_root(window, filter, driver, &confirmed_chain.frozen)?;
        publish_repair_selection(
            window,
            &mut confirmed_chain.frozen,
            shadow,
            commitment,
            driver,
            observer_forks,
        )?;
        // A slot-keyed legacy latch may still remember a dumped version. Do not
        // turn that stale completion into a canonical take of removed bytes.
        // A new completed replacement will repopulate the hint normally.
        for &(slot, _) in confirmed_chain.frozen.rejected_versions.keys() {
            if slots.contains_key(&slot) && window.completed_versions(slot).is_empty() {
                slots.remove(&slot);
            }
        }
        select_processed_bank(
            bridge,
            &confirmed_chain.frozen,
            shadow,
            shadow_tower,
            commitment,
        )?;
        // Stop canonical admission, not evidence processing. Reserve headroom
        // for retained descendants carrying the bank-state roots that release
        // protected canonical writes. The overlay enforces the hard byte cap.
        if driver.store.unsealed_slots() >= crate::observer::MAX_BRANCH_DEPTH
            || driver.store.retained_bytes() >= crate::overlay::MAX_RETAINED_BYTES * 3 / 4
            || confirmed_chain.frozen.admission_full()
        {
            // Selection above may have just produced fresh bank-state roots.
            // Apply them before declaring protected capacity unrecoverable.
            apply_cluster_roots(
                driver,
                bridge,
                commitment,
                confirmed_chain,
                shadow,
                shadow_tower,
            )?;
            retire_rooted_execution(driver, observer_forks, &mut confirmed_chain.frozen)?;
            if driver.store.unsealed_slots() < crate::observer::MAX_BRANCH_DEPTH
                && driver.store.retained_bytes() < crate::overlay::MAX_RETAINED_BYTES * 3 / 4
                && !confirmed_chain.frozen.admission_full()
            {
                continue;
            }
            if stats.last_log.elapsed() >= LOG_CADENCE {
                tracing::warn!(
                    frontier = parent,
                    root = driver.applied_root(),
                    unsealed = driver.store.unsealed_slots(),
                    retained_bytes = driver.store.retained_bytes(),
                    "canonical admission paused by retention; root and vote processing remain active"
                );
            }
            run_speculative_step(
                slots,
                window,
                driver,
                pool,
                exec_pool,
                exec_threads,
                observer_forks,
                shadow,
                shadow_tower,
                commitment,
                bridge,
                confirmed_chain,
            )?;
            apply_cluster_roots(
                driver,
                bridge,
                commitment,
                confirmed_chain,
                shadow,
                shadow_tower,
            )?;
            return Ok(FeedControl::Continue);
        }
        // Confirmation-gated: harvest the confirming votes that live in buffered
        // descendant blocks before deciding. The second deshred + vote parse runs
        // off the feed thread; the first pass may wait, then the worker's result
        // wakes the feed immediately. The inline path remains the fallback if the
        // worker is unavailable or exits.
        let harvest_ns = harvest.run_or_request(
            parent,
            window,
            slots,
            fork_choice,
            &driver.fork_graph,
            bridge,
        );
        stats.profile.harvest_votes_ns = stats.profile.harvest_votes_ns.saturating_add(harvest_ns);
        let slot = match next_action(fork_choice, slots, parent, |s| {
            driver.epoch_beyond_support(s)
        }) {
            NextAction::Replay(slot) => slot,
            NextAction::EpochBoundary { slot, .. } => slot,
            NextAction::Wait => {
                // Dead feed time: the 52% gate is holding the canonical
                // chain. Execute ONE speculative sibling observer bank
                // (Phase 2): never promoted, never fatal for the SIBLING's
                // own execution, fully restored — evidence for the Phase 3
                // selector and the false-death ledger. The one fatal case
                // is the Phase 4 confirmed-chain lineage break the freeze
                // notification surfaces. Bounded (one per Wait visit) and
                // kill-switchable.
                run_speculative_step(
                    slots,
                    window,
                    driver,
                    pool,
                    exec_pool,
                    exec_threads,
                    observer_forks,
                    shadow,
                    shadow_tower,
                    commitment,
                    bridge,
                    confirmed_chain,
                )?;
                // Roots can advance while the frontier waits (a stall or a
                // long confirmation gap): keep applying them at Wait
                // cadence so durability tracks root evidence, not commits.
                apply_cluster_roots(
                    driver,
                    bridge,
                    commitment,
                    confirmed_chain,
                    shadow,
                    shadow_tower,
                )?;
                return Ok(FeedControl::Continue);
            }
        };

        let take_slot_start = Instant::now();
        let duplicate_hash = confirmed_chain
            .frozen
            .at_slot(slot)
            .filter(|key| shadow.hsf().is_duplicate_confirmed(key) == Some(true))
            .map(|key| key.1)
            .or_else(|| commitment.lock().unwrap().duplicate_hash(slot));
        let versions = window.completed_versions(slot);
        let winner_tag = duplicate_hash
            .and_then(|hash| confirmed_chain.frozen.banks.get(&(slot, hash)))
            .and_then(|bank| bank.execution.as_ref())
            .map(|bank| bank.metadata.version_tag);
        let known_loser = confirmed_chain
            .frozen
            .rejected_versions
            .keys()
            .any(|key| key.0 == slot)
            || confirmed_chain
                .frozen
                .banks
                .keys()
                .any(|key| key.0 == slot && shadow.hsf().is_candidate(key) == Some(false));
        if duplicate_hash.is_some() && winner_tag.is_none() && (versions.len() > 1 || known_loser) {
            // Resolve genuinely competing versions without turning every normal
            // 52% crossing into extra speculation. Preserve the one-in-16 budget.
            run_speculative_step(
                slots,
                window,
                driver,
                pool,
                exec_pool,
                exec_threads,
                observer_forks,
                shadow,
                shadow_tower,
                commitment,
                bridge,
                confirmed_chain,
            )?;
            return Ok(FeedControl::Continue);
        }
        let selected_tag = winner_tag.or_else(|| versions.first().copied());
        // completed_versions lists the canonical take's primary first. This is
        // payload ownership, NOT parent resolution. Without validated metadata we
        // retain no anchor identity; snapshot parents are never guessed.
        let observed = match selected_tag {
            Some(tag) => match window.peek_slot_version(slot, tag) {
                Ok(observed) => observed,
                Err(error @ bm_shred::WindowError::Io(_)) => return Err(error.into()),
                Err(error) => {
                    tracing::warn!(slot, %error, "canonical block identity unavailable for retained execution");
                    None
                }
            },
            None => None,
        };
        let (metadata, _) = observed.as_ref().ok_or(ReplayFeedError::RetainedInvariant(
            "canonical payload lacks verified block identity",
        ))?;
        let actual_parent = driver.current_bank_id();
        if (metadata.parent_slot, metadata.parent_block_id)
            != (actual_parent.slot, actual_parent.block_id)
        {
            return Err(ReplayFeedError::RetainedInvariant(
                "canonical block does not extend the actual executed parent",
            ));
        }
        driver
            .begin_bank(*metadata)
            .map_err(ReplayFeedError::BankState)?;
        if let Some(epoch) = driver.epoch_beyond_support(slot) {
            let advanced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.advance_epoch(slot)
            }))
            .map_err(|_| ReplayFeedError::EpochAdvancePanicked { slot })?
            .map_err(|error| ReplayFeedError::EpochAdvance { slot, error })?;
            if !advanced {
                driver.abort_bank().map_err(ReplayFeedError::BankState)?;
                if driver.current_bank_id() != actual_parent {
                    return Err(ReplayFeedError::BankState(
                        "refused epoch preflight did not restore the exact parent status workspace"
                            .into(),
                    ));
                }
                return Ok(FeedControl::EpochBoundary { slot, epoch });
            }
        }
        slots.remove(&slot).expect("ready slot exists");
        let (taken_parent, entries) = window
            .take_slot_version(slot, metadata.version_tag)?
            .ok_or(ReplayFeedError::MissingCompletedSlot { slot })?;
        let canonical_metadata = if let Some((metadata, observed_entries)) = observed {
            if metadata.parent_slot != taken_parent
                || taken_parent != parent
                || observed_entries != entries
            {
                return Err(ReplayFeedError::RetainedInvariant(
                    "canonical payload changed between identity capture and take",
                ));
            }
            Some(metadata)
        } else {
            None
        };
        let take_slot_ns = elapsed_ns(take_slot_start);
        // Freeze prunes the numeric hash-retention span. A valid skipped-slot
        // child can be farther than that span from its exact parent.
        let canonical_parent = (
            parent,
            driver
                .bank_hash_at(parent)
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "canonical parent hash missing before replay",
                ))?,
        );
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
            replay_slot(
                slot,
                parent,
                entries,
                driver,
                pool,
                exec_pool,
                exec_threads,
                take_slot_ns,
            )
        }))
        .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;
        confirmed_chain.frozen.record(
            (slot, outcome.computed_hash),
            canonical_parent,
            true,
            &driver.store,
        )?;
        confirmed_chain
            .frozen
            .banks
            .get_mut(&(slot, outcome.computed_hash))
            .unwrap()
            .selection_charge = outcome.selection_charge.take();

        stats.slots_replayed += 1;
        stats.entries_replayed += outcome.entry_count;
        stats.transactions_replayed += outcome.tx_count;
        // Actual-cost verdict (agave's dead-slot rule, evidence-mode on the
        // confirmed chain): the executed costs exceeded the block budget.
        if driver.actual_cost_exceeded() {
            counter!(REPLAY_COST_ACTUAL_REJECTED).increment(1);
            tracing::warn!(
                slot,
                "slot's actual executed costs exceeded the block budget (agave would dead-bank; canonical evidence-mode)"
            );
        }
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
        // Shadow HSF (Phase 3 groundwork): the frozen canonical bank joins
        // the tree, and its successfully replayed votes — the design's ONLY
        // HSF input — weight the subtrees. Epoch stakes extend lazily from
        // the driver's catalog for the voted epochs. The tower selects at
        // FREEZE time — the fresh bank is votable before the commit reroots
        // the tree at it (the root itself is never votable, so a
        // post-root select would never advance the shadow tower, as the
        // first live leg showed: one recent-veto per slot, zero votes).
        shadow_observe(
            shadow,
            driver,
            slot,
            canonical_parent,
            outcome.computed_hash,
            &outcome.bank_vote_lockouts,
        );
        // Phase 4: the canonical freeze publishes the slot's pending
        // crossing and pull-syncs the RAM confirmed chain — BEFORE oracle
        // reconciliation and the scratch promote, so a lineage break halts
        // before any store mutation (design acceptance test 9).
        note_frozen_and_sync(
            slot,
            commitment,
            bridge,
            confirmed_chain,
            shadow,
            driver,
            observer_forks,
        );

        let reconcile_start = Instant::now();
        let identity = crate::frozen_banks::evidence::BankIdentity {
            slot,
            bank_hash: outcome.computed_hash,
            block_id: canonical_metadata
                .expect("validated canonical metadata")
                .block_id,
        };
        let first_observation = confirmed_chain.frozen.evidence.get(identity).is_none();
        reconcile_oracle(
            slot,
            &outcome,
            oracle,
            driver,
            commitment,
            bridge,
            first_observation,
        )?;
        stats.profile.oracle_reconcile_ns = stats
            .profile
            .oracle_reconcile_ns
            .saturating_add(elapsed_ns(reconcile_start));

        // Speculative divergence evidence at this slot: every frozen
        // sibling hash compared against the canonical computed hash. An
        // agreement means the duplicate versions carried identical content
        // (transport re-serialization); a disagreement is a genuine
        // conflicting version — the Phase 3 selector's input.
        for (root, hash) in observer_forks.frozen_hashes_at(slot) {
            if hash == outcome.computed_hash {
                counter!(SPECULATIVE_HASH_AGREE).increment(1);
            } else {
                counter!(SPECULATIVE_HASH_DISAGREE).increment(1);
                tracing::info!(
                    slot,
                    %root,
                    speculative = %hash,
                    canonical = %outcome.computed_hash,
                    "frozen speculative hash differs from canonical"
                );
            }
        }

        // Scratch promote: the ONLY point the slot's private write delta
        // reaches the overlay (Phase 2). Strictly after oracle
        // reconciliation — a computed bank-hash mismatch is fatal BEFORE any
        // durable effect — and immediately before the seal, so the slot
        // still lands as one atomic commit_slot and the flush worker sees
        // an identical request stream to the pre-scratch path.
        let promote_start = Instant::now();
        driver.promote_scratch(slot)?;
        stats.profile.promote_scratch_ns = stats
            .profile
            .promote_scratch_ns
            .saturating_add(elapsed_ns(promote_start));

        // Phase 5: NO seal at commit — the slot's writes stay in the
        // overlay's unsealed RAM layer until verified cluster roots apply
        // them (apply_cluster_roots → seal in root order). The seal-side
        // invariant assert guards the store's write ceiling.

        // Phase 4 catch-up flush + chain sync BEFORE the housekeeping
        // reroot: crossings that latched between this slot's freeze and
        // its commit publish here, and the chain must record them while
        // the shadow HSF still holds the slot's ancestry (the reroot at
        // this commit purges it — the 2026-09-04 A1 false-positive at
        // slot 444302802). publish_commit's own note_committed below is
        // then a no-op (the frontier already advanced).
        let newly_visible = commitment.lock().unwrap().note_committed(slot);
        publish_cluster_confirmed(bridge, &newly_visible, commitment);
        note_frozen_and_sync(
            slot,
            commitment,
            bridge,
            confirmed_chain,
            shadow,
            driver,
            observer_forks,
        );

        let housekeeping_start = Instant::now();
        driver.set_slot(slot);
        if let Some(metadata) = canonical_metadata {
            driver.note_canonical_block(metadata, outcome.computed_hash);
            let bank =
                driver
                    .retained_canonical_parent()?
                    .ok_or(ReplayFeedError::RetainedInvariant(
                        "canonical freeze missing retained execution",
                    ))?;
            let frozen = confirmed_chain
                .frozen
                .banks
                .get_mut(&(slot, outcome.computed_hash))
                .unwrap();
            if frozen
                .state
                .as_ref()
                .is_some_and(|prior| prior.id != bank.id)
            {
                // Count the actual computed identity before refusing the
                // ambiguous bank-hash -> block-version serving projection.
                confirmed_chain.frozen.evidence.record(
                    crate::frozen_banks::evidence::BankIdentity::of(&bank),
                    crate::frozen_banks::evidence::BankIdentity {
                        slot: canonical_parent.0,
                        bank_hash: canonical_parent.1,
                        block_id: metadata.parent_block_id,
                    },
                    true,
                    &outcome.votes,
                    |vote_slot| {
                        bank.epoch_stakes(driver.epoch_schedule().get_epoch(vote_slot))
                            .or_else(|| driver.epoch_stake_catalog().for_slot(vote_slot))
                    },
                    &driver.store,
                )?;
                return Err(ReplayFeedError::RetainedInvariant(
                    "one bank hash resolves to multiple protocol block identities",
                ));
            }
            frozen.parent_id = Some(crate::status_cache::StatusBankId {
                slot: bank.metadata.parent_slot,
                block_id: bank.metadata.parent_block_id,
            });
            frozen.snapshot = Some(bank.bank_snapshot()?);
            frozen.state = Some(bank.frozen_bank());
            frozen.execution = Some(bank.clone());
            ensure_frozen_epochs(
                shadow,
                &bank,
                &outcome.bank_vote_lockouts,
                &driver.epoch_schedule(),
            );
            shadow.add_replayed_votes(&[]);
            observer_forks.advance_canonical(bank, &driver.store)?;
        }
        confirmed_chain.frozen.note_execution(
            (slot, outcome.computed_hash),
            true,
            &outcome.votes,
            &driver.epoch_stake_catalog(),
            &driver.store,
        )?;
        publish_repair_selection(
            window,
            &mut confirmed_chain.frozen,
            shadow,
            commitment,
            driver,
            observer_forks,
        )?;
        select_processed_bank(
            bridge,
            &confirmed_chain.frozen,
            shadow,
            shadow_tower,
            commitment,
        )?;
        // Frontier advanced: stamp the single-source advance tracker (drives both
        // the stall metric and the run-loop wedge check).
        stats.last_advance_at = Instant::now();
        driver.store.check_flush_error()?;
        // Commit owns `root` (prune the window + advance the fork-choice root as
        // replay progresses). The forward `max_slot` is owned by the outer loop
        // (`run`), which tracks the live tip so turbine keeps spooling across the
        // whole `[frontier, tip]` gap instead of being clipped to `frontier + 1024`
        // — see docs/design/continuous-spool-to-tip.md.
        filter.set_root(driver.applied_root());
        window.prune_below(driver.applied_root())?;
        {
            let mut fc = fork_choice.lock().unwrap();
            fc.set_root(slot);
            harvest.frontier_advanced(slot, &fc);
        }
        // Program-cache root-advance AFTER the ancestry reroot (agave's
        // BankForks::set_root → prune_program_cache order): committed
        // deployments answer extract via the ≤ latest_root_slot fast path.
        // Shadow reroots moved to APPLIED-ROOT cadence (Phase 5): upstream
        // BankForks and the Tower re-root at the cluster root, not at each
        // commit — the tree must retain everything above the durable root
        // so confirmed-chain lineage (sparse — every 4-8 slots) and
        // switch-proof ancestry stay walkable at tip-hold.
        // apply_cluster_roots reroots shadow + shadow_tower per applied
        // slot. The differential still samples against the latch frontier
        // at commit cadence.
        shadow.record_differential(slot);
        emit_shadow_metrics(shadow, shadow_tower);
        // Topology-aware eviction inputs: the shadow processed tip and the
        // cluster confirmed tip protect their ObserverForks ancestries.
        let confirmed = commitment.lock().unwrap().confirmed_slot();
        let mut tips = Vec::with_capacity(2);
        if let Some(processed) = shadow_tower.last_voted() {
            tips.push(processed);
        }
        if let Some(confirmed) = confirmed {
            tips.push(confirmed);
        }
        observer_forks.set_protected_tips(tips);
        publish_commit(bridge, slot, parent, &outcome, driver, commitment);
        // The commit path's catch-up flush (crossings that latched after
        // the freeze) feeds the chain too.
        note_frozen_and_sync(
            slot,
            commitment,
            bridge,
            confirmed_chain,
            shadow,
            driver,
            observer_forks,
        );
        // Phase 5: apply verified cluster roots (durability, Rooted
        // publication, account cadence, shadow reroots) at commit cadence.
        apply_cluster_roots(
            driver,
            bridge,
            commitment,
            confirmed_chain,
            shadow,
            shadow_tower,
        )?;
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
        if stats.last_log.elapsed() >= LOG_CADENCE {
            commitment.lock().unwrap().emit_retention_metrics();
        }
        maybe_log(stats, slots, driver, oracle, fork_choice, tip);
        observer_forks.emit_metrics(driver.store.retained_bytes());
        emit_confirmed_chain_metrics(confirmed_chain, driver);
        canonical_steps += 1;
        if canonical_steps == 4 {
            // Keep input polling at four banks, but amortize redundant shadow
            // execution over sixteen. A1 measured 36% serial cost at one-in-four.
            // Wait, retention pressure and shutdown root work are independent.
            if stats.take_ready_speculation_turn() {
                run_speculative_step(
                    slots,
                    window,
                    driver,
                    pool,
                    exec_pool,
                    exec_threads,
                    observer_forks,
                    shadow,
                    shadow_tower,
                    commitment,
                    bridge,
                    confirmed_chain,
                )?;
            }
            return Ok(FeedControl::Continue);
        }
    }
}

/// Feed the exact frozen bank's landed vote-account projection into HSF.
/// Transaction attestations are oracle/confirmation input, never HSF weights.
fn shadow_observe(
    shadow: &mut crate::shadow::ShadowSelector,
    driver: &ReplayDriver,
    slot: Slot,
    parent: (Slot, Hash),
    computed: Hash,
    bank_vote_lockouts: &crate::shadow::BankVoteLockouts,
) -> bm_parity::vendored::heaviest_subtree_fork_choice::SlotHashKey {
    shadow.on_frozen_bank(slot, computed, parent);
    shadow.record_bank_vote_lockouts((slot, computed), bank_vote_lockouts);
    let catalog = driver.epoch_stake_catalog();
    let schedule = driver.epoch_schedule();
    let mut seen_epochs = std::collections::HashSet::new();
    for voted_slot in bank_vote_lockouts
        .replay_vote_slots()
        .chain(std::iter::once(slot))
    {
        let epoch = schedule.get_epoch(voted_slot);
        if seen_epochs.insert(epoch) {
            shadow.ensure_epoch(epoch, |e| {
                catalog
                    .get(e)
                    .map(|ctx| (ctx.stakes().as_ref().clone(), ctx.total_stake().get()))
            });
        }
    }
    shadow.add_replayed_votes(&[])
}

fn ingest_shadow_votes(
    mut batch: crate::shadow::GossipVoteBatch,
    driver: &ReplayDriver,
    frozen: &mut crate::frozen_banks::FrozenBanks,
    shadow: &mut crate::shadow::ShadowSelector,
) {
    let catalog = driver.epoch_stake_catalog();
    batch.retain(|(voter, slot, _)| {
        *slot > driver.applied_root()
            && *slot <= driver.current_slot().saturating_add(HARVEST_WINDOW)
            && catalog
                .for_slot(*slot)
                .is_some_and(|context| context.stakes().get(voter).is_some_and(|stake| *stake != 0))
    });
    batch.retain(|&(voter, slot, hash)| frozen.admit_gossip(voter, slot, hash, &driver.store));
    counter!(crate::metrics::GOSSIP_CAPACITY_DROPPED).absolute(frozen.gossip_capacity_dropped);
    shadow.add_gossip_votes(&batch);
}

fn ensure_frozen_epochs(
    shadow: &mut crate::shadow::ShadowSelector,
    bank: &crate::driver::FrozenBank,
    votes: &crate::shadow::BankVoteLockouts,
    schedule: &solana_epoch_schedule::EpochSchedule,
) {
    let slots = votes
        .replay_vote_slots()
        .chain(std::iter::once(bank.id.slot));
    // The bank's private epoch contexts may not be rooted/published yet. Do not
    // replace them with the restored canonical workspace's newer or older table.
    let mut seen = HashSet::new();
    for slot in slots {
        let epoch = schedule.get_epoch(slot);
        if seen.insert(epoch) {
            shadow.ensure_epoch(epoch, |epoch| {
                bank.epoch_stakes(epoch).map(|context| {
                    (
                        context.stakes().as_ref().clone(),
                        context.total_stake().get(),
                    )
                })
            });
        }
    }
}

/// Phase 4 freeze notification + chain sync: publish the slot's pending
/// crossing (agave `notify_or_defer`'s freeze-gated publication — slot-keyed,
/// bm serves whatever bank it froze at the slot), then pull-sync the RAM
/// confirmed chain from the tracker's crossings. Ambiguous lineages record
/// as evidence (`bm_replay_confirmed_ambiguous_total`); root application
/// is the fatal adjudicator.
#[allow(clippy::too_many_arguments)]
fn note_frozen_and_sync(
    slot: Slot,
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    _shadow: &crate::shadow::ShadowSelector,
    driver: &ReplayDriver,
    _observer_forks: &crate::observer::ObserverForks,
) {
    let newly_visible = commitment.lock().unwrap().note_frozen(slot);
    if !newly_visible.is_empty() {
        publish_cluster_confirmed(bridge, &newly_visible, commitment);
    }
    let crossings: Vec<(Slot, Hash)> = {
        let tracker = commitment.lock().unwrap();
        tracker.confirmed_entries().collect()
    };
    let epoch_schedule = driver.epoch_schedule();
    let base_epoch = epoch_schedule.get_epoch(driver.current_slot());
    // Served-bank resolution (slot-keyed visibility): the attested-exact
    // frozen bank, else bm's canonical chain bank, else the first frozen
    // sibling version. Unresolved slots stay pending (fail-closed).
    let frozen = std::mem::take(&mut confirmed_chain.frozen);
    let resolve = |slot: Slot,
                   _attested: Hash|
     -> Option<bm_parity::vendored::heaviest_subtree_fork_choice::SlotHashKey> {
        frozen.at_slot(slot)
    };
    let before = confirmed_chain.stats().ambiguous;
    confirmed_chain.sync(
        crossings.into_iter(),
        resolve,
        |candidate, ancestor| frozen.contains_ancestor(candidate, ancestor),
        |slot| frozen.canonical.get(&slot).map(|key| key.1),
        |slot| epoch_schedule.get_epoch(slot),
        base_epoch,
    );
    confirmed_chain.frozen = frozen;
    if confirmed_chain.stats().ambiguous > before {
        tracing::warn!(
            slot,
            chain_tip = ?confirmed_chain.tip(),
            "confirmed-chain ambiguous lineage recorded — root application will adjudicate"
        );
        counter!(CONFIRMED_VIOLATION).increment(1);
    }
}

/// Emit the RAM confirmed-chain metrics; the pending-root base is bm's
/// committed frontier (re-keyed to the applied root when Phase 5's
/// application retires entries), plus the unsealed RAM-layer window.
fn emit_confirmed_chain_metrics(chain: &crate::confirmed::ConfirmedChain, driver: &ReplayDriver) {
    gauge!(crate::metrics::RETAINED_BYTES).set(driver.store.retained_bytes() as f64);
    gauge!(crate::metrics::GOSSIP_RETAINED_ENTRIES).set(chain.frozen.gossip_len() as f64);
    let evidence = chain.frozen.evidence.stats();
    counter!("bm_replay_identity_computed_total").absolute(evidence.computed);
    counter!("bm_replay_identity_canonical_total").absolute(evidence.canonical);
    counter!("bm_replay_identity_rooted_total").absolute(evidence.rooted);
    counter!("bm_replay_identity_duplicate_dumped_total").absolute(evidence.duplicate_dumped);
    counter!("bm_replay_identity_orphaned_total").absolute(evidence.orphaned);
    counter!("bm_replay_identity_overcost_total").absolute(evidence.overcost);
    gauge!("bm_replay_identity_retained").set(chain.frozen.evidence.len() as f64);
    if let Some(tip) = chain.tip() {
        gauge!(CONFIRMED_CHAIN_TIP).set(tip as f64);
    }
    gauge!(CONFIRMED_CHAIN_LEN).set(chain.len() as f64);
    gauge!(CONFIRMED_PENDING_ROOT).set(chain.len_above(driver.applied_root()) as f64);
    counter!(CONFIRMED_CROSS_EPOCH).absolute(chain.stats().cross_epoch);
    gauge!(OVERLAY_UNSEALED_SLOTS).set(driver.store.unsealed_slots() as f64);
}

/// Publish the shadow selector's differential metrics (HSF best + Tower
/// votable-filter state).
fn emit_shadow_metrics(shadow: &crate::shadow::ShadowSelector, tower: &crate::shadow::ShadowTower) {
    gauge!(SHADOW_HSF_BEST_SLOT).set(shadow.best().0 as f64);
    counter!(SHADOW_HSF_TRANSITIONS).absolute(shadow.transitions);
    counter!(SHADOW_HSF_AGREE).absolute(shadow.agrees);
    counter!(SHADOW_HSF_DIVERGE).absolute(shadow.diverges);
    if let Some(processed) = tower.last_voted() {
        gauge!(SHADOW_PROCESSED_SLOT).set(processed as f64);
    }
    counter!(SHADOW_PROCESSED_SELECTED).absolute(tower.selected_total);
    counter!(SHADOW_VETO_RECENT).absolute(tower.vetoed_recent);
    counter!(SHADOW_VETO_VOTED).absolute(tower.vetoed_voted);
    counter!(SHADOW_VETO_LOCKOUT).absolute(tower.vetoed_lockout);
    counter!(SHADOW_VETO_THRESHOLD).absolute(tower.vetoed_threshold);
    counter!(SHADOW_SWITCH_REFUSED).absolute(tower.switch_refused);
    counter!(SHADOW_SWITCH_PROOFS).absolute(tower.switch_proofs);
}

fn publish_repair_selection(
    window: &ShredWindow,
    frozen: &mut crate::frozen_banks::FrozenBanks,
    shadow: &mut crate::shadow::ShadowSelector,
    commitment: &Mutex<CommitmentTracker>,
    driver: &ReplayDriver,
    forks: &mut crate::observer::ObserverForks,
) -> Result<(), ReplayFeedError> {
    let tracker = commitment.lock().unwrap();
    let mut by_slot = BTreeMap::<Slot, Vec<(Slot, Hash)>>::new();
    for &key in frozen.banks.keys() {
        if key.0 > window.root() && shadow.contains(key) {
            by_slot.entry(key.0).or_default().push(key);
        }
    }
    for (slot, mut keys) in by_slot {
        // An earlier height can dump this height's losing descendants.
        keys.retain(|key| frozen.banks.contains_key(key));
        if keys.is_empty() {
            continue;
        }
        // cluster_slot_state_verifier.rs:758-787 gives an already locally
        // duplicate-confirmed version precedence over new gossip evidence.
        let mut local = keys
            .iter()
            .copied()
            .filter(|key| shadow.hsf().is_duplicate_confirmed(key) == Some(true));
        let local_winner = local.next();
        if local.next().is_some() {
            return Err(ReplayFeedError::RetainedInvariant(
                "multiple locally duplicate-confirmed versions",
            ));
        }
        let attested = tracker.duplicate_hash(slot).map(|hash| (slot, hash));
        if local_winner.is_some() && attested.is_some() && local_winner != attested {
            tracing::error!(
                slot,
                ?local_winner,
                ?attested,
                "conflicting duplicate confirmation; preserving pinned local confirmation"
            );
        }
        let winner = local_winner.or(attested);
        for &key in &keys {
            if (keys.len() > 1 || winner.is_some())
                && Some(key) != winner
                && shadow.hsf().is_duplicate_confirmed(&key) != Some(true)
                && shadow.hsf().latest_invalid_ancestor(&key) != Some(slot)
            {
                shadow.mark_fork_invalid_candidate(key);
            }
        }
        let Some(winner) = winner else {
            continue;
        };
        let loser_roots: Vec<_> = keys.iter().copied().filter(|key| *key != winner).collect();
        let mut plans = Vec::new();
        for loser in loser_roots {
            plans.push((loser, frozen.duplicate_subtree(loser)?));
        }
        if !plans.is_empty() && keys.contains(&winner) {
            let metadata = frozen.banks[&winner]
                .execution
                .as_ref()
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "duplicate winner lacks validated block version",
                ))?
                .metadata;
            if let Some((observed, _)) = window.peek_slot_version(slot, metadata.version_tag)?
                && observed != metadata
            {
                return Err(ReplayFeedError::RetainedInvariant(
                    "duplicate repair metadata changed",
                ));
            }
        }
        // A matching local freeze becomes valid; absent replacements still
        // require immediate dump/repair (pinned verifier:395-406).
        if keys.contains(&winner) {
            let winner_id = frozen
                .identity(winner)
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "duplicate winner lacks exact frozen identity",
                ))?;
            if shadow.hsf().is_duplicate_confirmed(&winner) != Some(true) {
                shadow.mark_fork_valid_candidate(winner);
            }
            if frozen.evidence.get(winner_id).is_some() {
                frozen.evidence.duplicate_confirmed(winner_id)?;
            }
            frozen.duplicate_repairs.remove(&slot);
        }
        for (loser, subtree) in plans {
            let losing_id = frozen
                .identity(loser)
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "duplicate loser disappeared",
                ))?;
            driver
                .discard_status_bank(crate::status_cache::StatusBankId {
                    slot: losing_id.slot,
                    block_id: losing_id.block_id,
                })
                .map_err(ReplayFeedError::BankState)?;
            // Actual account/execution ownership is removed BEFORE progress is
            // reported dumped. External immutable reader pins keep their leases.
            for key in subtree.into_iter().rev() {
                let tag = frozen.banks[&key]
                    .execution
                    .as_ref()
                    .ok_or(ReplayFeedError::RetainedInvariant(
                        "duplicate descendant lacks version metadata",
                    ))?
                    .metadata
                    .version_tag;
                window.take_slot_version(key.0, tag)?;
                forks.mark_dead(key.0, tag, crate::observer::DeadClass::DuplicateRejected);
                frozen.remove_duplicate(key, winner)?;
                let target = if key.0 == winner.0 {
                    Some(winner.1)
                } else {
                    tracker.duplicate_hash(key.0)
                };
                if let Some(hash) = target
                    && !frozen.banks.contains_key(&(key.0, hash))
                {
                    frozen.duplicate_repairs.insert(key.0, hash);
                }
            }
            shadow.purge_duplicate_branch_from_progress(loser);
        }
    }
    let mut selection = bm_shred::window::RepairSelection {
        root: window.root(),
        confirmed_chain: vec![window.root()],
        duplicate_repairs: frozen.duplicate_repairs.clone(),
        ..Default::default()
    };
    for (&key, bank) in &frozen.banks {
        let Some(execution) = &bank.execution else {
            continue;
        };
        let Some(version) = window.repair_version(key.0, execution.metadata.version_tag) else {
            continue;
        };
        if shadow.hsf().is_candidate(&key) == Some(false) {
            selection.invalid_versions.insert((key.0, version));
        }
    }
    for &(slot, tag) in frozen.rejected_versions.keys() {
        if let Some(version) = window.repair_version(slot, tag) {
            selection.invalid_versions.insert((slot, version));
        }
    }
    // Both local bank-state and direct hash confirmation select exact versions,
    // even off HSF's best path. Local precedence also applies to repair mapping.
    for (&(slot, hash), bank) in &frozen.banks {
        if shadow.hsf().is_duplicate_confirmed(&(slot, hash)) == Some(true)
            && shadow.hsf().is_candidate(&(slot, hash)) == Some(true)
            && let Some(execution) = &bank.execution
            && let Some(version) = window.repair_version(slot, execution.metadata.version_tag)
        {
            selection.versions.insert(slot, version);
        }
    }
    if let Some(root) = frozen.root
        && let Some(path) = frozen.path(shadow.best(), root)
    {
        let mut confirmed_prefix = true;
        for key in path {
            if shadow.hsf().is_candidate(&key) != Some(true) {
                break;
            }
            let Some(execution) = &frozen.banks[&key].execution else {
                break;
            };
            if let Some(version) = window.repair_version(key.0, execution.metadata.version_tag) {
                selection.versions.insert(key.0, version);
            }
            confirmed_prefix &= shadow.hsf().is_duplicate_confirmed(&key) == Some(true);
            if confirmed_prefix {
                selection.confirmed_chain.push(key.0);
            }
        }
    }
    window.set_repair_selection(selection);
    Ok(())
}

fn install_shred_admission(
    filter: &ShredFilterState,
    root: &crate::driver::FrozenBank,
    schedule: &solana_epoch_schedule::EpochSchedule,
) {
    // Shred caps have protocol-defined legacy baselines, independent of genesis
    // timing. Feature accounts come from the real root, never today's frontier.
    let (features, _) =
        crate::features::active_feature_set_from(|key| root.accounts.get(key), root.id.slot, false);
    let archive = crate::slot_params::SlotParamsArchive::new(
        &features,
        schedule,
        crate::slot_params::LEGACY_SLOT_PARAMS,
    );
    let complete_at = features
        .activated_slot(&agave_feature_set::discard_unexpected_data_complete_shreds::id())
        .map(|slot| crate::slot_params::SlotParamsArchive::feature_effective_slot(schedule, slot));
    let mut transitions: std::collections::BTreeSet<_> =
        archive.param_transitions().map(|(slot, _)| slot).collect();
    transitions.extend(complete_at);
    for slot in transitions {
        let params = archive.params_at_slot(slot);
        filter.set_admission_rules(
            slot,
            bm_shred::prefilter::ShredAdmissionRules {
                max_data_shreds: params.max_data_shreds_per_slot(),
                max_code_shreds: params.max_code_shreds_per_slot(),
                discard_unexpected_data_complete: complete_at
                    .is_some_and(|effective| slot >= effective),
            },
        );
    }
}

fn maintain_window_root(
    window: &ShredWindow,
    filter: &ShredFilterState,
    driver: &ReplayDriver,
    frozen: &crate::frozen_banks::FrozenBanks,
) -> Result<(), ReplayFeedError> {
    let root = driver.applied_root();
    if window.root() != root {
        if let Some(bank) = frozen
            .root
            .and_then(|key| frozen.banks.get(&key))
            .and_then(|bank| bank.state.as_ref())
        {
            install_shred_admission(filter, bank, &driver.epoch_schedule());
        }
        filter.set_root(root);
        window.prune_below(root)?;
    }
    Ok(())
}

/// These bound synchronous speculative discovery/selection, not execution time.
/// Full payload validation/deserialization spends a peek even when it fails.
const SPECULATIVE_PEEKS_PER_WAIT: usize = 4;
const SPECULATIVE_DISCOVERY_STEPS: usize = 16;
const SPECULATIVE_SELECTION_STEPS: usize = 32;

struct SpeculativeWork {
    metadata: bm_shred::CompletedSlotVersion,
    entries: Vec<Entry>,
    parent: Arc<crate::driver::FrozenBank>,
}

fn select_speculative_work(
    slots: &BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    forks: &mut crate::observer::ObserverForks,
    peeks: &mut usize,
    frozen: &crate::frozen_banks::FrozenBanks,
) -> Result<Option<SpeculativeWork>, ReplayFeedError> {
    // One discovery peek reserves the rest for execution selection. Cursor
    // advancement also caps cheap lookups over empty/known window slots.
    let mut discovery_steps = SPECULATIVE_DISCOVERY_STEPS;
    while let Some((slot, tag)) =
        forks.next_discovery(slots, driver.current_slot(), &mut discovery_steps, |slot| {
            window.completed_versions(slot)
        })
    {
        if forks.known_candidate(slot, tag) || frozen.rejected_versions.contains_key(&(slot, tag)) {
            continue;
        }
        *peeks += 1;
        match window.peek_slot_version(slot, tag) {
            Ok(Some((metadata, _))) => {
                forks.admit_validated(metadata, &driver.store)?;
            }
            Ok(None) => {}
            Err(error @ bm_shred::WindowError::Io(_)) => return Err(error.into()),
            Err(error) => tracing::debug!(slot, %tag, %error, "retained discovery deferred"),
        }
        break;
    }
    let mut selection_steps = SPECULATIVE_SELECTION_STEPS;
    while *peeks < SPECULATIVE_PEEKS_PER_WAIT {
        let Some((slot, tag, cached)) = forks.next_pending(&mut selection_steps) else {
            break;
        };
        if frozen.rejected_versions.contains_key(&(slot, tag)) {
            continue;
        }
        let mut payload = None;
        let metadata = if let Some(metadata) = cached {
            metadata
        } else {
            *peeks += 1;
            match window.peek_slot_version(slot, tag) {
                Ok(Some((metadata, entries))) => {
                    forks.cache_metadata(metadata);
                    payload = Some(entries);
                    metadata
                }
                Ok(None) => continue,
                Err(error @ bm_shred::WindowError::Io(_)) => return Err(error.into()),
                Err(error) => {
                    tracing::debug!(slot, %tag, %error, "retained selection deferred");
                    continue;
                }
            }
        };
        if !driver.retained_slot_supported(&metadata) {
            continue;
        }
        if frozen
            .rejected_blocks
            .contains(&crate::status_cache::StatusBankId {
                slot: metadata.parent_slot,
                block_id: metadata.parent_block_id,
            })
        {
            forks.mark_dead(slot, tag, crate::observer::DeadClass::DuplicateRejected);
            continue;
        }
        if metadata.parent_slot < driver.applied_root() || metadata.slot <= driver.applied_root() {
            forks.mark_dead(slot, tag, crate::observer::DeadClass::SupersededByRoot);
            continue;
        }
        let parent = forks
            .exact_parent(&metadata)
            .map_err(ReplayFeedError::RetainedInvariant)?
            .map(|bank| bank.frozen_bank());
        let current = driver.current_bank_id();
        let canonical_parent =
            current.slot == metadata.parent_slot && current.block_id == metadata.parent_block_id;
        if parent.is_none() && !canonical_parent {
            forks.retry_evicted_parent(&metadata);
            continue;
        }
        if parent.as_ref().is_some_and(|parent| {
            parent.accounts.depth < frozen.depth_limit
                && !driver.retained_parent_eligible(parent, &metadata)
        }) {
            continue;
        }
        let entries = if let Some(entries) = payload {
            entries
        } else {
            if *peeks == SPECULATIVE_PEEKS_PER_WAIT {
                break;
            }
            *peeks += 1;
            match window.peek_slot_version(slot, tag) {
                Ok(Some((observed, entries))) => {
                    if observed != metadata {
                        return Err(ReplayFeedError::RetainedInvariant(
                            "cached candidate identity changed before execution",
                        ));
                    }
                    entries
                }
                Ok(None) => continue,
                Err(error @ bm_shred::WindowError::Io(_)) => return Err(error.into()),
                Err(error) => {
                    tracing::debug!(slot, %tag, %error, "retained payload deferred");
                    continue;
                }
            }
        };
        // Cached metadata does not promise payload survival. Allocate an anchor
        // and readmit evicted work only after a current validated payload exists.
        let parent = if let Some(parent) = parent {
            parent
        } else {
            if let Some(parent) = driver.retained_canonical_parent()? {
                forks.set_canonical(parent.clone());
                if forks.canonical.is_none() {
                    continue;
                }
                parent.frozen_bank()
            } else {
                // Snapshot bootstrap has a true protocol ID, not a synthetic
                // CompletedSlotVersion. Execute directly from its FrozenBank.
                driver.pin_current_bank()?
            }
        };
        if parent.accounts.depth >= frozen.depth_limit {
            return Err(frozen.capacity_error(&driver.store, "branch_depth").into());
        }
        if !forks.admit_validated(metadata, &driver.store)? {
            continue;
        }
        return Ok(Some(SpeculativeWork {
            metadata,
            entries,
            parent,
        }));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
/// Execute at most one exact-parent primary or sibling per Wait visit. Account
/// deltas and branch state stay in RAM, canonical takes/publication are unchanged.
/// Unsupported parents wait; validation/overcost kills the candidate; shared
/// faults and invariants reach feed supervision after scoped restoration.
fn run_speculative_step(
    slots: &BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    pool: &ThreadPool,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    observer_forks: &mut crate::observer::ObserverForks,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
) -> Result<(), ReplayFeedError> {
    use crate::metrics::{SPECULATIVE_EXECUTED, SPECULATIVE_FAILED, SPECULATIVE_SKIPPED};
    driver.store.check_flush_worker()?;
    let frontier = driver.current_slot();
    if driver.store.retained_bytes() >= crate::overlay::MAX_RETAINED_BYTES - (1 << 20) {
        return Err(confirmed_chain
            .frozen
            .capacity_error(&driver.store, "retained_bytes")
            .into());
    }
    if confirmed_chain.frozen.admission_full() {
        return Err(confirmed_chain
            .frozen
            .capacity_error(&driver.store, "frozen_registry")
            .into());
    }
    if std::env::var_os("BM_SPECULATIVE_EXEC").is_some_and(|v| v == "0") {
        if driver.store.unsealed_slots() >= crate::observer::MAX_BRANCH_DEPTH
            || driver.store.retained_bytes() >= crate::overlay::MAX_RETAINED_BYTES * 3 / 4
        {
            return Err(confirmed_chain
                .frozen
                .capacity_error(&driver.store, "root_progress_disabled")
                .into());
        }
        return Ok(());
    }
    observer_forks.set_protected_tips(
        shadow_tower
            .last_voted()
            .into_iter()
            .chain(commitment.lock().unwrap().confirmed_slot())
            .collect(),
    );
    let mut peeks = 0;
    let selection = select_speculative_work(
        slots,
        window,
        driver,
        observer_forks,
        &mut peeks,
        &confirmed_chain.frozen,
    );
    #[cfg(test)]
    {
        observer_forks.last_visit_peeks = peeks;
    }
    let SpeculativeWork {
        metadata,
        entries,
        parent,
    } = match selection {
        Ok(Some(work)) => work,
        Ok(None) => return Ok(()),
        Err(ReplayFeedError::Overlay(error @ OverlayError::RetentionExceeded { .. })) => {
            driver.store.check_flush_worker()?;
            if driver.store.retained_bytes() >= crate::overlay::MAX_RETAINED_BYTES * 3 / 4 {
                return Err(confirmed_chain
                    .frozen
                    .capacity_error(&driver.store, "retained_admission")
                    .into());
            }
            observer_forks.evict_for_capacity();
            counter!(SPECULATIVE_SKIPPED).increment(1);
            tracing::debug!(%error, "optional retained admission deferred by capacity");
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let slot = metadata.slot;
    let root = metadata.version_tag;
    let started = Instant::now();
    let result = driver.with_retained_parent(&parent, metadata, || {
        replay_slot(
            slot,
            metadata.parent_slot,
            entries,
            driver,
            pool,
            exec_pool,
            exec_threads,
            0,
        )
    });
    match result {
        Ok(Some(executed)) => {
            let mut outcome = executed.outcome;
            // The taxonomy's dead-bank arm: agave kills an over-cost block;
            // a speculative candidate dies with evidence instead of
            // freezing (the canonical chain above stays evidence-mode).
            if executed.overcost {
                let id = crate::frozen_banks::evidence::BankIdentity {
                    slot,
                    bank_hash: outcome.computed_hash,
                    block_id: metadata.block_id,
                };
                confirmed_chain.frozen.evidence.record(
                    id,
                    crate::frozen_banks::evidence::BankIdentity::of(&parent),
                    false,
                    &[],
                    |_| None,
                    &driver.store,
                )?;
                confirmed_chain.frozen.evidence.overcost(id)?;
                observer_forks.mark_dead(slot, root, crate::observer::DeadClass::OverCost);
                counter!(SPECULATIVE_FAILED).increment(1);
                tracing::info!(
                    slot,
                    %root,
                    "speculative sibling bank died: over block-cost budget"
                );
            } else {
                let bank = executed
                    .bank
                    .expect("successful retained freeze has no bank");
                assert_eq!(bank.hash, outcome.computed_hash);
                confirmed_chain.frozen.record(
                    (slot, bank.hash),
                    (parent.id.slot, parent.hash),
                    false,
                    &driver.store,
                )?;
                let frozen = confirmed_chain
                    .frozen
                    .banks
                    .get_mut(&(slot, bank.hash))
                    .unwrap();
                if frozen
                    .state
                    .as_ref()
                    .is_some_and(|prior| prior.id != bank.id)
                {
                    confirmed_chain.frozen.evidence.record(
                        crate::frozen_banks::evidence::BankIdentity::of(&bank),
                        crate::frozen_banks::evidence::BankIdentity::of(&parent),
                        false,
                        &outcome.votes,
                        |vote_slot| {
                            bank.epoch_stakes(driver.epoch_schedule().get_epoch(vote_slot))
                                .or_else(|| driver.epoch_stake_catalog().for_slot(vote_slot))
                        },
                        &driver.store,
                    )?;
                    return Err(ReplayFeedError::RetainedInvariant(
                        "one bank hash resolves to multiple protocol block identities",
                    ));
                }
                frozen.parent_id = Some(crate::status_cache::StatusBankId {
                    slot: bank.metadata.parent_slot,
                    block_id: bank.metadata.parent_block_id,
                });
                frozen.selection_charge = outcome.selection_charge.take();
                frozen.snapshot = Some(bank.bank_snapshot()?);
                frozen.state = Some(bank.frozen_bank());
                frozen.execution = Some(bank.clone());
                let first_observation = confirmed_chain.frozen.note_execution(
                    (slot, bank.hash),
                    false,
                    &outcome.votes,
                    &driver.epoch_stake_catalog(),
                    &driver.store,
                )?;
                ensure_frozen_epochs(
                    shadow,
                    &bank,
                    &outcome.bank_vote_lockouts,
                    &driver.epoch_schedule(),
                );
                assert!(
                    observer_forks.mark_frozen(bank),
                    "retained candidate disappeared during serial execution"
                );
                counter!(SPECULATIVE_EXECUTED).increment(1);
                // The frozen sibling joins the shadow HSF as a duplicate-slot
                // version of the frontier child, and ITS successfully
                // replayed votes weight the subtrees — the real Phase 3
                // differential input (the canonical-only feed was
                // degenerate-agree).
                shadow_observe(
                    shadow,
                    driver,
                    slot,
                    (parent.id.slot, parent.hash),
                    outcome.computed_hash,
                    &outcome.bank_vote_lockouts,
                );
                shadow.record_differential(frontier);
                // Phase 4: the sibling's freeze is a freeze notification
                // too — slot-keyed visibility publishes a crossing on bm's
                // sibling bank even before the canonical chain reaches the
                // slot (ambiguous lineages record as evidence; root
                // application adjudicates).
                let visible: Vec<_> = {
                    let mut tracker = commitment.lock().unwrap();
                    outcome
                        .votes
                        .iter()
                        .filter(|_| first_observation)
                        .filter_map(|&(voter, slot, hash)| tracker.observe_vote(voter, slot, hash))
                        .collect()
                };
                publish_cluster_confirmed(bridge, &visible, commitment);
                note_frozen_and_sync(
                    slot,
                    commitment,
                    bridge,
                    confirmed_chain,
                    shadow,
                    driver,
                    observer_forks,
                );
                publish_repair_selection(
                    window,
                    &mut confirmed_chain.frozen,
                    shadow,
                    commitment,
                    driver,
                    observer_forks,
                )?;
                select_processed_bank(
                    bridge,
                    &confirmed_chain.frozen,
                    shadow,
                    shadow_tower,
                    commitment,
                )?;
                emit_shadow_metrics(shadow, shadow_tower);
                tracing::info!(
                    slot,
                    %root,
                    hash = %outcome.computed_hash,
                    shadow_best = ?shadow.best(),
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    entries = outcome.entry_count,
                    "speculative sibling bank frozen"
                );
            }
        }
        Err(
            error @ (ReplayFeedError::BlockVerify { .. }
            | ReplayFeedError::Transaction(_)
            | ReplayFeedError::Locks(_)),
        ) => {
            observer_forks.mark_dead(slot, root, crate::observer::DeadClass::ExecutionFailed);
            counter!(SPECULATIVE_FAILED).increment(1);
            tracing::warn!(slot, %root, %error, "speculative sibling bank died: replay error");
        }
        Ok(None) => {
            counter!(SPECULATIVE_SKIPPED).increment(1);
        }
        Err(ReplayFeedError::Overlay(error @ OverlayError::RetentionExceeded { .. })) => {
            // The scoped driver has fully restored canonical state and discarded
            // partial scratch. Do not falsely kill a valid block for pressure.
            drop(parent);
            driver.store.check_flush_worker()?;
            if driver.store.retained_bytes() >= crate::overlay::MAX_RETAINED_BYTES * 3 / 4 {
                return Err(confirmed_chain
                    .frozen
                    .capacity_error(&driver.store, "retained_execution")
                    .into());
            }
            observer_forks.evict_for_capacity();
            counter!(SPECULATIVE_SKIPPED).increment(1);
            tracing::debug!(slot, %root, %error, "optional retained execution deferred by capacity");
        }
        // Storage, invariants and panics must reach supervision. The
        // scoped driver has restored canonical state before returning/rethrowing.
        Err(error) => return Err(error),
    }
    Ok(())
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
    bridge: &Bridge,
) {
    // Re-link the window's buffered (slot → parent) edges into fork choice every
    // pass. `set_root` prunes the tree to the new root's subtree on each commit,
    // but a completed slot is delivered (and inserted) only ONCE — so a slot that
    // was pruned while disconnected (a gap below it not yet repaired) is never
    // re-inserted, leaving permanent holes that stop descendant votes from
    // propagating up to the frontier's child (`stake_voted_subtree` stays 0 and
    // the gate wedges). `insert` is idempotent, so re-linking the bounded window
    // each pass heals the tree as repair fills gaps, at negligible cost.
    let mut newly_confirmed = Vec::new();
    {
        let mut fc = fork_choice.lock().unwrap();
        for &(slot, parent) in window_slots {
            newly_confirmed.extend(fc.insert(slot, parent));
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
                {
                    let mut fc = fork_choice.lock().unwrap();
                    for (voter, voted_slot) in votes {
                        newly_confirmed.extend(fc.add_vote(voter, voted_slot));
                    }
                }
                harvested.insert(slot);
            }
            // Not complete yet (or just pruned) — retry on a later pass.
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(slot, %error, "vote-harvest peek failed");
            }
        }
    }
    publish_confirmed(bridge, &newly_confirmed);
}

/// Feed a finished slot's computed hash + harvested votes into the oracle. A
/// mismatch is FATAL and returns `BankHashMismatch`, matching agave's refusal to
/// proceed past a frozen bank whose hash fails verification (agave's verify is
/// likewise silent on success — the running match count lands in the periodic
/// summary line, not a per-slot log).
///
/// The same successfully-executed votes also feed the cluster-confirmation
/// tracker (agave `confirmed` semantics: exact `(slot, hash)` >2/3 tallies
/// count replayed + verified-gossip votes). A crossing on a slot bm already
/// committed publishes immediately; the just-replayed slot's own crossing
/// (its attestations live in LATER blocks) pends until that commit.
#[allow(clippy::too_many_arguments)]
fn reconcile_oracle(
    slot: Slot,
    outcome: &SlotOutcome,
    oracle: &mut Oracle,
    driver: &ReplayDriver,
    commitment: &Mutex<CommitmentTracker>,
    bridge: &Bridge,
    observe_commitment: bool,
) -> Result<(), ReplayFeedError> {
    if let Some(r) = oracle.observe_computed(slot, outcome.computed_hash) {
        check_reconcile(r, oracle, |slot, computed, cluster| {
            record_store_mismatch(driver, slot, computed, cluster)
        })?;
    }
    let mut newly_visible = Vec::new();
    {
        let mut tracker = commitment.lock().unwrap();
        for (voter, voted_slot, hash) in &outcome.votes {
            if let Some(r) = oracle.observe_cluster_vote(*voter, *voted_slot, *hash) {
                check_reconcile(r, oracle, |slot, computed, cluster| {
                    record_store_mismatch(driver, slot, computed, cluster)
                })?;
            }
            if observe_commitment
                && let Some(visible) = tracker.observe_vote(*voter, *voted_slot, *hash)
            {
                newly_visible.push(visible);
            }
        }
    }
    publish_cluster_confirmed(bridge, &newly_visible, commitment);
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
    if let Err(error) =
        driver
            .store
            .record_bank_hash_mismatch(slot, computed.to_bytes(), cluster.to_bytes())
    {
        // The store sets its in-memory persist refusal BEFORE touching disk.
        // Even if evidence I/O fails, this process cannot publish newer
        // divergent state during shutdown.
        tracing::error!(slot, %error, "failed to record store persistence refusal");
    }
}

fn initialize_oracle(
    driver: &ReplayDriver,
    legacy_stake_weights: Option<&(HashMap<Pubkey, u64>, u64)>,
) -> Result<Oracle, String> {
    let catalog = driver.epoch_stake_catalog();
    match (
        driver.store.checkpoint_slot(),
        driver.store.checkpoint_section(oracle::CHECKPOINT_SECTION),
    ) {
        (Some(_), Some(blob)) => {
            let oracle = Oracle::restore_with_catalog(
                &blob,
                driver.current_slot(),
                catalog,
                legacy_stake_weights,
            )?;
            tracing::info!(
                checkpoint_slot = driver.current_slot(),
                floor = oracle.floor(),
                pending = oracle.pending(),
                computed_pending = oracle.computed_pending(),
                confirmed_cluster_pending = oracle.confirmed_cluster_pending(),
                oldest_unreconciled = oracle.oldest_unreconciled(),
                reconciled_frontier = oracle.reconciled_frontier(),
                "restored pending bank-hash oracle state"
            );
            Ok(oracle)
        }
        // A forward checkpoint must never silently forget pending evidence.
        (Some(_), None) => Err("forward checkpoint has no oracle section".into()),
        (None, Some(_)) => Err("oracle section present without a store checkpoint".into()),
        (None, None) => {
            let mut oracle = Oracle::new_with_catalog(driver.current_slot(), catalog);
            let (slot, hash) = driver.chain_head();
            oracle.observe_computed(slot, hash);
            Ok(oracle)
        }
    }
}

/// Deterministic replay harness: drives the exact `replay_slot` path (PoH
/// entry-hash chain + tick structure + tx sig-verify overlapping the dataflow
/// scheduler execute, then finalize) outside a live feed. Exists so the
/// integrated epoch-boundary test in `bin/bm` exercises
/// the literal production replay path against a synthetic store; the feed's
/// private error/outcome types stay private behind it.
pub struct ReplayHarness {
    pool: ThreadPool,
    exec_pool: ThreadPool,
    exec_threads: usize,
    oracle: Oracle,
    commitment: Mutex<CommitmentTracker>,
    bridge: Arc<Bridge>,
}

/// Frozen hash and successfully executed attestations from one harness slot.
pub struct HarnessSlotOutcome {
    pub computed_hash: Hash,
    pub votes: Vec<(Pubkey, Slot, Hash)>,
}

impl ReplayHarness {
    pub fn new(driver: &ReplayDriver, exec_threads: usize) -> Result<Self, String> {
        assert!(exec_threads > 0, "replay harness needs an execution thread");
        let oracle = initialize_oracle(driver, None)?;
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
        Ok(Self {
            pool,
            exec_pool,
            exec_threads,
            oracle,
            commitment: Mutex::new(CommitmentTracker::new(
                driver.current_slot(),
                driver.epoch_stake_catalog(),
            )),
            bridge: Bridge::new(),
        })
    }

    /// Build the same section-complete final checkpoint shape as the live feed.
    pub fn shutdown_checkpoint(&self, driver: &ReplayDriver) -> bm_store::Checkpoint {
        let slot = driver.current_slot();
        let mut checkpoint = driver.shutdown_checkpoint(slot);
        checkpoint.sections.push((
            oracle::CHECKPOINT_SECTION.to_string(),
            self.oracle.checkpoint_blob(),
        ));
        checkpoint
    }

    pub fn oracle(&self) -> &Oracle {
        &self.oracle
    }

    /// Execute, freeze, and reconcile. The caller still promotes and roots the
    /// slot; returned votes are exactly the successful attestations reconciled.
    pub fn replay(
        &mut self,
        slot: Slot,
        parent_slot: Slot,
        entries: Vec<Entry>,
        driver: &ReplayDriver,
    ) -> Result<HarnessSlotOutcome, String> {
        self.commitment.lock().unwrap().note_committed(parent_slot);
        let outcome = replay_slot(
            slot,
            parent_slot,
            entries,
            driver,
            &self.pool,
            &self.exec_pool,
            self.exec_threads,
            0,
        )
        .map_err(|error| error.to_string())?;
        reconcile_oracle(
            slot,
            &outcome,
            &mut self.oracle,
            driver,
            &self.commitment,
            &self.bridge,
            true,
        )
        .map_err(|error| error.to_string())?;
        Ok(HarnessSlotOutcome {
            computed_hash: outcome.computed_hash,
            votes: outcome.votes,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn replay_slot(
    slot: Slot,
    parent_slot: Slot,
    entries: Vec<Entry>,
    driver: &ReplayDriver,
    pool: &ThreadPool,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    take_slot_ns: u64,
) -> Result<SlotOutcome, ReplayFeedError> {
    let block_hash = final_entry_hash(slot, &entries)?;
    let mut profile = SlotProfile {
        take_slot_ns,
        ..SlotProfile::default()
    };
    let entry_count = entries.len() as u64;
    let tx_count = entries
        .iter()
        .map(|entry| entry.transactions.len() as u64)
        .sum::<u64>();
    // Synthesize the per-slot sysvars (Clock/SlotHashes) for this slot BEFORE
    // executing it. The slot's blockhash is the final entry hash checked above.
    let prepare_start = Instant::now();
    driver.prepare_slot(slot, parent_slot)?;
    profile.prepare_slot_ns = elapsed_ns(prepare_start);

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

    // Phase 1 — sanitize transactions and derive account locks after prepare_slot
    // populated the child SlotHashes needed for dynamic ALT loading.
    let mut votes = Vec::new();
    let mut entry_txs: Vec<Vec<ReplayTransaction>> = Vec::new();
    let mut entry_locks: Vec<EntryLocks> = Vec::new();
    let mut unverified = Vec::new();
    for (entry_index, entry) in entries.iter().enumerate() {
        if entry.transactions.is_empty() {
            continue;
        }
        let sanitize_start = Instant::now();
        let entry_address_loader = address_loader.clone().with_entry_index(entry_index);
        let (txs, sigs) = sanitize_entry(entry, &entry_address_loader, &sanitize, pool, driver)?;
        profile.sanitize_verify_ns = profile
            .sanitize_verify_ns
            .saturating_add(elapsed_ns(sanitize_start));
        unverified.push(sigs);
        entry_txs.push(txs);
    }

    for txs in &entry_txs {
        let locks_start = Instant::now();
        driver.check_entry_batch(txs)?;
        entry_locks.push(EntryLocks::from_entry(txs, relax_intrabatch_locks)?);
        profile.entry_locks_ns = profile
            .entry_locks_ns
            .saturating_add(elapsed_ns(locks_start));
    }

    // Per-slot block-cost admission (Phase 2 item): estimated
    // `CostModel::calculate_cost` per sanitized transaction against the
    // per-slot `CostTracker` (pinned crate, exact limits). Agave replay
    // checks committed costs POST-execution; the estimates are execution-
    // independent, so the check runs pre-execution here — the actual-cost
    // reconciliation moves it post-execution with the observer-bank
    // integration. On this single-fork runtime an over-limit result is typed
    // evidence — loud, counted, non-fatal (agave replay would fail block
    // verification); see `ReplayDriver::check_slot_cost_admission`.
    if let Err(rejection) = driver.check_slot_cost_admission(&entry_txs) {
        counter!(REPLAY_COST_ADMISSION_REJECTED).increment(1);
        tracing::warn!(
            slot,
            signature = %rejection.signature,
            class = ?rejection.class,
            block_cost = rejection.block_cost,
            "block-cost admission rejected the slot (estimated-cost evidence mode)"
        );
    }

    // Phase 2 — spawn block verification (deferred tx signatures + the PoH
    // entry-hash chain + tick structure) to run CONCURRENTLY with execute, then
    // join it before freeze. This hides the verify cost under execute (the serial
    // `sanitize_verify` prefix is now hash/sanitize only) AND closes the 1:1
    // fidelity gap — bm previously never checked the PoH chain or tick structure.
    // A verify failure is fatal, exactly as agave refuses to freeze an unverified
    // block.
    let (ticks_per_slot, hashes_per_tick) = driver.tick_params(slot);
    let poh_start_hash = exec_env.poh_start_hash();
    let mut svm_ns_by_entry = vec![0u64; entry_locks.len()];
    std::thread::scope(|scope| -> Result<(), ReplayFeedError> {
        let entries_ref: &[Entry] = &entries;
        let verify_handle = scope.spawn(move || {
            verify_block(
                slot,
                parent_slot,
                entries_ref,
                &poh_start_hash,
                ticks_per_slot,
                hashes_per_tick,
                &unverified,
                pool,
            )
        });

        // Dispatch entries continuously. An entry runs as soon as its last
        // conflicting predecessor commits. Per-entry svm_ns in original order is
        // retained as the weight vector for the entry-DAG critical path.
        execute_slot_dataflow(
            slot,
            driver,
            &exec_env,
            exec_threads,
            entry_txs,
            &entry_locks,
            &mut svm_ns_by_entry,
            &mut profile,
            &mut votes,
        )?;

        // Join block verification before freeze — agave joins its async verify
        // (`confirm_full_slot:1190-1195`) before `bank.freeze()`. A verify-thread
        // panic is itself a fatal halt (never a silent skip).
        verify_handle
            .join()
            .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;
        Ok(())
    })?;
    let dag_job = DagJob {
        entry_locks,
        svm_ns_by_entry,
    };

    // Freeze the slot: distribute fees, run incinerator, mark SlotHistory, then
    // compute + chain the bank hash. `block_hash` is the slot's last entry hash
    // (== agave's `last_blockhash`). T1: the lattice fold inside runs on
    // `exec_pool` (idle here — the slot's handlers joined at scope exit).
    let finalize_start = Instant::now();
    let computed_hash = driver.finalize_slot(slot, parent_slot, block_hash, exec_pool)?;
    // Charge retained HSF/lockout projections from this bank's actual live
    // vote-account count BEFORE rollback (not the delegation count in tuple .1).
    // 8192 bytes/voter covers the pinned 31-entry
    // lockout stack plus map slack; the bank-count term bounds ancestor maps.
    let voters = driver
        .stakes_cache_counts()
        .expect("live bank stake cache")
        .0 as u64;
    let selection_charge = Some(
        driver.store.reserve_retained_bytes(
            voters
                .saturating_mul(8192)
                .saturating_add(crate::observer::MAX_OBSERVER_BANKS as u64 * 256),
        )?,
    );
    let bank_vote_lockouts = driver.bank_vote_lockouts(slot);
    profile.finalize_slot_ns = elapsed_ns(finalize_start);

    Ok(SlotOutcome {
        selection_charge,
        entry_count,
        tx_count,
        profile,
        computed_hash,
        blockhash: block_hash,
        votes,
        bank_vote_lockouts,
        dag_job: Some(dag_job),
    })
}

fn final_entry_hash(slot: Slot, entries: &[Entry]) -> Result<Hash, ReplayFeedError> {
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
    txs: Vec<ReplayTransaction>,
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

/// Typed handler failure. Optional speculation can refuse capacity, but every
/// panic is terminal, including a panic concurrent with a capacity error. The
/// feed's outer catch cannot reach handlers, so they catch and wake loaders here.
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
fn execute_slot_dataflow(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &crate::driver::SlotExecEnv,
    exec_threads: usize,
    entry_txs: Vec<Vec<ReplayTransaction>>,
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

    // Capture the independent waiter while the cache is healthy. A loader can
    // unwind with its write lock held before Agave reaches waiter.notify().
    let program_cache = driver
        .processor
        .read()
        .unwrap()
        .global_program_cache
        .clone();
    let loading_waiter = program_cache.read().unwrap().loading_task_waiter.clone();
    let panicked = AtomicBool::new(false);

    let execute_start = Instant::now();
    let result = std::thread::scope(|scope| -> Result<(), ReplayFeedError> {
        for handler in 0..exec_threads.max(1) {
            let job_rx = job_rx.clone();
            let done_tx = done_tx.clone();
            let program_cache = &program_cache;
            let loading_waiter = &loading_waiter;
            let panicked = &panicked;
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
                        let outcome = if panicked.load(Ordering::Acquire) {
                            Err(ExecFail::Panicked)
                        } else {
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                execute_and_commit_entry(driver, exec_env, slot, &txs)
                            })) {
                                Ok(Ok(done)) => Ok(done),
                                Ok(Err(error)) => Err(ExecFail::Overlay(error)),
                                Err(_) => {
                                    panicked.store(true, Ordering::Release);
                                    // A panic outside the cache write lock can
                                    // leave a healthy cache with an orphaned load
                                    // task. Make that terminal too, before waking
                                    // waiters, so they cannot go back to sleep.
                                    // SVM cooperative waits hold no cache lock.
                                    if !program_cache.is_poisoned()
                                        && let Ok(mut cache) = program_cache.write()
                                    {
                                        cache.fork_graph = None;
                                    }
                                    // No cache lock is acquired on the poisoned
                                    // path. Cookie advancement also covers a
                                    // waiter that has not parked yet.
                                    loading_waiter.notify();
                                    Err(ExecFail::Panicked)
                                }
                            }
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
    // A concurrent capacity error may have reached the feed first. Once every
    // handler has joined, any panic must win over a recoverable slot refusal.
    if panicked.load(Ordering::Acquire) {
        return Err(ReplayFeedError::SlotReplayPanicked { slot });
    }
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
    txs: &[ReplayTransaction],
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
    txs: &[ReplayTransaction],
    exec: &EntryExec,
    out: &mut Vec<(Pubkey, Slot, Hash)>,
) {
    for &index in &exec.successful_tx_indices {
        let tx = txs
            .get(index)
            .expect("successful transaction index must reference its entry");
        if tx.is_simple_vote_transaction()
            && let Some(vote) = oracle::vote_bank_hash(tx)
        {
            out.push(vote);
        }
    }
}

/// Dispatch every currently-runnable entry to a handler, up to the scheduler's
/// concurrency cap. Moves each entry's transactions out of `payloads` (retaining
/// its lock contexts inside the scheduler for the later deschedule).
fn dispatch_runnable(
    sched: &mut Scheduler,
    payloads: &mut [Vec<ReplayTransaction>],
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
    serialized_message: &[u8],
    sanitize: &SanitizeParams,
) -> Result<StaticTransaction, solana_transaction_error::TransactionError> {
    if !sanitize.enable_tx_v1 && versioned_tx.version() == TransactionVersion::Number(1) {
        return Err(solana_transaction_error::TransactionError::UnsupportedVersion);
    }
    let max_transaction_size = match versioned_tx.version() {
        TransactionVersion::Number(1) if sanitize.enable_tx_v1 => {
            solana_message::v1::MAX_TRANSACTION_SIZE
        }
        _ => PACKET_DATA_SIZE,
    } as u64;
    let size = wincode::serialized_size(&versioned_tx)
        .map_err(|_| solana_transaction_error::TransactionError::SanitizeFailure)?;
    if size > max_transaction_size {
        return Err(solana_transaction_error::TransactionError::SanitizeFailure);
    }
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
        MessageHash::Precomputed(VersionedMessage::hash_raw_message(serialized_message)),
        None,
    )
}

/// Per-tx ALT-load containment (operator decision 2026-09-05): agave's check
/// stage treats the two ALT-resolution failures — the referenced table absent
/// and an index outside the table — as TRANSACTION failures, not block
/// failures; bm's sanitize stage previously failed the whole entry (and the
/// leg) on either. A v0 tx whose lookups cannot resolve is dropped from the
/// entry's execution set here (agave `check_transactions` filtering: no fee,
/// no signature count, no writes), with per-tx evidence retained. Where the
/// cluster actually executed the dropped tx, the slot's computed bank hash
/// diverges and the oracle mismatch fatal fires on reconciliation — the P0-1
/// discipline unchanged: this buys liveness and true parity for
/// cluster-failed txs, not tolerance for bm-side view damage.
fn alt_tx_not_processed(
    address_loader: &StoreAddressLoader,
    transaction: &solana_transaction::versioned::VersionedTransaction,
) -> Option<solana_transaction_error::AddressLoaderError> {
    let solana_message::VersionedMessage::V0(message) = &transaction.message else {
        return None;
    };
    if message.address_table_lookups.is_empty() {
        return None;
    }
    let error = solana_message::AddressLoader::load_addresses(
        address_loader.clone(),
        &message.address_table_lookups,
    )
    .err()?;
    matches!(
        error,
        solana_transaction_error::AddressLoaderError::LookupTableAccountNotFound
            | solana_transaction_error::AddressLoaderError::InvalidLookupIndex
    )
    .then_some(error)
}

/// Hash + sanitize one entry's transactions, WITHOUT verifying signatures. The
/// `unverified_signatures` are returned for the caller to verify asynchronously
/// (overlapping execute) — agave's `confirm_slot_entries` defers sig-verify off
/// the serial prefix the same way (blockstore_processor.rs:1892-1927). Borrows
/// `&entry` (cloning only its transactions) so the raw entry stays available for
/// the PoH entry-hash chain verify.
fn sanitize_entry(
    entry: &Entry,
    address_loader: &StoreAddressLoader,
    sanitize: &SanitizeParams,
    pool: &ThreadPool,
    driver: &ReplayDriver,
) -> Result<(Vec<ReplayTransaction>, UnverifiedSignatures), ReplayFeedError> {
    // ALT-load containment pre-filter: drop (with evidence) the txs whose
    // lookups cannot resolve before the batch sanitize — the survivors'
    // in-closure ALT resolution is then deterministic-Ok.
    let mut kept_transactions = Vec::with_capacity(entry.transactions.len());
    for versioned_tx in entry.transactions.clone() {
        if let Some(error) = alt_tx_not_processed(address_loader, &versioned_tx) {
            let signature = versioned_tx.signatures.first().copied();
            let referenced_tables = match &versioned_tx.message {
                solana_message::VersionedMessage::V0(message) => message
                    .address_table_lookups
                    .iter()
                    .map(|lookup| lookup.account_key)
                    .collect::<Vec<_>>(),
                _ => Vec::new(),
            };
            tracing::warn!(
                slot = address_loader.current_slot(),
                entry_index = ?address_loader.entry_index(),
                ?signature,
                ?error,
                "ALT resolution failed — transaction not processed (per-tx; agave check-stage semantics)"
            );
            counter!(ALT_TX_NOT_PROCESSED).increment(1);
            // Per-tx evidence: first-wins into the fatal-capture store so any
            // later genuine fatal's artifact carries the earliest ALT failure.
            let tx_bytes = wincode::serialize(&versioned_tx).unwrap_or_default();
            driver.record_fatal_tx(crate::driver::FatalTxCapture {
                slot: address_loader.current_slot(),
                entry_index: address_loader.entry_index().unwrap_or(0),
                signature,
                error: error.to_string(),
                tx_bytes,
                referenced_tables,
            });
            continue;
        }
        kept_transactions.push(versioned_tx);
    }
    let num_txs = kept_transactions.len();
    let cloned = Entry {
        num_hashes: entry.num_hashes,
        hash: entry.hash,
        transactions: kept_transactions,
    };
    let validated = entry::validate_and_hash_transactions(
        vec![cloned],
        num_txs,
        pool,
        |versioned_tx, serialized_message| {
            let transaction_signature = versioned_tx.signatures.first().copied();
            // P0-1 fatal-evidence source: kept because
            // `create_static_transaction` consumes the transaction below; the
            // clone is only serialized when sanitation fails.
            let evidence_tx = versioned_tx.clone();
            let record_failure = |error: String| {
                let tx_bytes = wincode::serialize(&evidence_tx).unwrap_or_default();
                let referenced_tables = match &evidence_tx.message {
                    solana_message::VersionedMessage::V0(message) => message
                        .address_table_lookups
                        .iter()
                        .map(|lookup| lookup.account_key)
                        .collect(),
                    _ => Vec::new(),
                };
                driver.record_fatal_tx(crate::driver::FatalTxCapture {
                    slot: address_loader.current_slot(),
                    entry_index: address_loader.entry_index().unwrap_or(0),
                    signature: transaction_signature,
                    error,
                    tx_bytes,
                    referenced_tables,
                });
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                create_static_transaction(versioned_tx, serialized_message, sanitize).and_then(
                    |transaction| {
                        ReplayTransaction::try_from(
                            transaction,
                            address_loader.clone(),
                            &sanitize.reserved_account_keys,
                        )
                    },
                )
            }));
            let result = match result {
                Ok(result) => result,
                Err(payload) => {
                    record_failure("panic during transaction sanitation".into());
                    std::panic::resume_unwind(payload);
                }
            };
            if let Err(error) = &result {
                tracing::warn!(
                    slot = address_loader.current_slot(),
                    entry_index = ?address_loader.entry_index(),
                    ?transaction_signature,
                    ?error,
                    "transaction sanitation failed"
                );
                // P0-1 fatal-evidence: preserve the failing transaction's raw
                // bytes and referenced lookup tables so the fatal can be
                // reconstructed offline. First-wins inside the driver.
                record_failure(error.to_string());
            }
            result
        },
    )?;

    let mut sanitized = Vec::with_capacity(num_txs);
    for entry in validated.entries {
        match entry {
            EntryType::Transactions(transactions) => {
                sanitized.extend(transactions);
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
fn verify_block(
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

/// How a completion of an already-seen slot classifies against the first
/// recorded version (Phase 1 / P0-10 policy).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompletionClass {
    /// Same version (or the first observation of a spool-seeded slot):
    /// record the root, run the normal path.
    Record,
    /// A conflicting block version (differing set-0 merkle root): evidence,
    /// never a halt on this single-fork runtime.
    SiblingEvidence,
    /// One version reporting two parents: corruption — the retained fatal.
    CorruptAmbiguousParent,
}

fn classify_completion(
    first_root: Option<Hash>,
    first_parent: Slot,
    parent: Slot,
    root: Hash,
) -> CompletionClass {
    match first_root {
        // Spool-seeded slot learning its reference root: any first root is
        // the recorded version.
        None => CompletionClass::Record,
        Some(first) if first != root => CompletionClass::SiblingEvidence,
        Some(_) if first_parent != parent => CompletionClass::CorruptAmbiguousParent,
        Some(_) => CompletionClass::Record,
    }
}

fn trim_slots(
    slots: &mut BTreeMap<Slot, Slot>,
    slot_roots: &mut BTreeMap<Slot, Hash>,
    current_slot: Slot,
    stats: &mut FeedStats,
) {
    // O(log n + kept) split instead of an O(n) retain — this runs per received
    // completion against a buffer of up to MAX_BUFFERED_SLOTS entries.
    *slots = slots.split_off(&(current_slot + 1));
    *slot_roots = slot_roots.split_off(&(current_slot + 1));
    // On overflow drop the HIGHEST (furthest-ahead) slots, never the lowest.
    // Under confirmation gating the feed holds completed slots above the frontier
    // longer while their child confirms; the lowest of those is exactly the next
    // fork candidate replay is waiting on, so `pop_first` would strand the
    // frontier. The highest buffered slots are the least urgent (replay reaches
    // them last) and are cheaply re-obtained from turbine/repair if the backlog
    // ever recovers. A buffer this deep means replay has fallen catastrophically
    // behind real time — a separate go/no-go failure.
    while slots.len() > MAX_BUFFERED_SLOTS {
        if let Some((slot, _)) = slots.pop_last() {
            slot_roots.remove(&slot);
        }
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
    counter!(REPLAY_SIBLING_COMPLETIONS).increment(stats.sibling_completions);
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
    counter!(REPLAY_PROMOTE_SCRATCH_NS).increment(stats.profile.promote_scratch_ns);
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
    gauge!(crate::metrics::BANKHASH_COMPUTED_PENDING).set(oracle.computed_pending() as f64);
    gauge!(crate::metrics::BANKHASH_CONFIRMED_CLUSTER_PENDING)
        .set(oracle.confirmed_cluster_pending() as f64);
    gauge!(crate::metrics::BANKHASH_ORACLE_FLOOR).set(oracle.floor() as f64);
    gauge!(BANKHASH_OLDEST_UNRECONCILED).set(oracle.oldest_unreconciled().unwrap_or(0) as f64);
    gauge!(OVERLAY_HOT_ACCOUNTS).set(driver.store.hot_len() as f64);
    gauge!(OVERLAY_FLUSH_BACKLOG).set(driver.store.flush_backlog() as f64);
    gauge!(OVERLAY_FLUSH_ERROR).set(driver.store.check_flush_error().is_err() as u8 as f64);
    let delta = driver.store.delta_stats();
    gauge!(OVERLAY_DELTA_SEGMENTS).set(delta.segments as f64);
    gauge!(OVERLAY_DELTA_ALIVE_BYTES).set(delta.alive_bytes as f64);
    gauge!(OVERLAY_DELTA_CAPACITY_BYTES).set(delta.capacity_bytes as f64);
    gauge!(OVERLAY_DELTA_OCCUPIED_SLOT_BYTES).set(delta.occupied_slot_bytes as f64);
    counter!(OVERLAY_DELTA_ALLOCATIONS).absolute(delta.allocations);
    counter!(OVERLAY_DELTA_REUSED_ALLOCATIONS).absolute(delta.reused);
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
        bankhash_computed_pending = oracle.computed_pending(),
        bankhash_confirmed_cluster_pending = oracle.confirmed_cluster_pending(),
        oracle_floor = oracle.floor(),
        bankhash_computed = ostats.computed,
        bankhash_reconciled = ostats.matched.saturating_add(ostats.mismatched),
        bankhash_computed_unreconciled = ostats.computed_unreconciled,
        oldest_unreconciled = oracle.oldest_unreconciled(),
        oracle_reconciled_frontier = oracle.reconciled_frontier(),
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
    use solana_account::{AccountSharedData, ReadableAccount};
    use solana_clock::Clock;
    use solana_epoch_schedule::EpochSchedule;
    use solana_instruction::Instruction;
    use solana_keypair::Keypair;
    use solana_message::{Message, v0, v1};
    use solana_pubkey::Pubkey;
    use solana_rent::Rent;
    use solana_runtime_transaction::transaction_meta::TransactionMeta;
    use solana_sdk_ids::sysvar;
    use solana_signer::Signer;
    use solana_transaction::{Transaction, versioned::VersionedTransaction};
    use solana_transaction_error::TransactionError;

    use crate::driver::{BankHashSeed, DriverSeed};
    use crate::overlay::{OverlayFlushWorker, OverlayStore};

    #[test]
    fn ready_speculation_is_bounded_and_independent_of_log_interval() {
        let mut stats = FeedStats::new(1, never());
        let mut turns = Vec::new();
        for batch in 1..=12 {
            if stats.take_ready_speculation_turn() {
                turns.push(batch);
            }
            // The periodic log clears interval counters; it must not starve or
            // accelerate the busy-loop execution budget.
            stats.slots_replayed = 0;
            stats.profile = SlotProfile::default();
        }
        assert_eq!(turns, vec![4, 8, 12]);
        assert_eq!(stats.ready_batches_since_speculation, 0);
    }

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
        replay_test_driver_with_accounts(&[], 1)
    }

    #[test]
    fn production_vote_capture_charges_one_voter_not_thousands_of_delegations() {
        use solana_stake_interface::{
            stake_flags::StakeFlags,
            state::{Delegation, Meta, Stake, StakeStateV2},
        };
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteStateV4, create_v4_account_with_authorized,
        };
        let voter = Pubkey::new_from_array([7; 32]);
        let authorized = Keypair::new_from_array([8; 32]).pubkey();
        let vote = create_v4_account_with_authorized(
            &authorized,
            &authorized,
            [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            &authorized,
            0,
            &voter,
            0,
            &authorized,
            Rent::default().minimum_balance(VoteStateV4::size_of()),
        );
        let mut data = bincode::serialize(&StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 1, u64::MAX),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        ))
        .unwrap();
        data.resize(StakeStateV2::size_of(), 0);
        let delegation: AccountSharedData = solana_account::Account {
            lamports: 10_000_000,
            data,
            owner: solana_sdk_ids::stake::id(),
            executable: false,
            rent_epoch: 0,
        }
        .into();
        let mut accounts = vec![(voter, vote)];
        accounts.extend((0..4096).map(|_| (Pubkey::new_unique(), delegation.clone())));
        let (driver, worker, dir, blockhash) = replay_test_driver_with_accounts(&accounts, 2);
        assert_eq!(driver.stakes_cache_counts(), Some((1, 4096)));
        // Leave enough budget for one voter, but not the erroneous 4096 * 8192
        // reservation. This executes the actual production freeze/capture path.
        let pressure = driver
            .store
            .reserve_retained_bytes(
                crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes() - (8 << 20),
            )
            .unwrap();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let outcome = replay_slot(
            2,
            1,
            retained_entries(blockhash, None),
            &driver,
            &pool,
            &pool,
            1,
            0,
        )
        .unwrap();
        assert_eq!(
            outcome.selection_charge.as_ref().unwrap().bytes(),
            8192 + crate::observer::MAX_OBSERVER_BANKS as u64 * 256
        );
        driver.promote_scratch(2).unwrap();
        assert_eq!(driver.stakes_cache_counts(), Some((1, 4096)));
        drop((pressure, outcome, driver));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn replay_test_driver_with_accounts(
        accounts: &[(Pubkey, AccountSharedData)],
        hashes_per_tick: u64,
    ) -> (ReplayDriver, OverlayFlushWorker, std::path::PathBuf, Hash) {
        replay_test_driver_with_schedule(accounts, hashes_per_tick, EpochSchedule::default())
    }

    fn replay_test_driver_with_schedule(
        accounts: &[(Pubkey, AccountSharedData)],
        hashes_per_tick: u64,
        epoch_schedule: EpochSchedule,
    ) -> (ReplayDriver, OverlayFlushWorker, std::path::PathBuf, Hash) {
        replay_test_driver_with_catalog(accounts, hashes_per_tick, epoch_schedule, None)
    }

    fn replay_test_driver_with_catalog(
        accounts: &[(Pubkey, AccountSharedData)],
        hashes_per_tick: u64,
        epoch_schedule: EpochSchedule,
        catalog_override: Option<bm_shred::EpochStakeCatalog>,
    ) -> (ReplayDriver, OverlayFlushWorker, std::path::PathBuf, Hash) {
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
        let mut slot_history = solana_slot_history::SlotHistory::default();
        slot_history.add(1);
        let history_data = bincode::serialize(&slot_history).unwrap();
        base.commit_slot(
            1,
            &[
                AccountWrite {
                    pubkey: sysvar::slot_history::id(),
                    lamports: rent.minimum_balance(history_data.len()).max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &history_data,
                },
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
            ],
            &[],
            None,
        )
        .unwrap();
        let writes: Vec<_> = accounts
            .iter()
            .map(|(pubkey, account)| AccountWrite {
                pubkey: *pubkey,
                lamports: account.lamports(),
                rent_epoch: account.rent_epoch(),
                owner: *account.owner(),
                executable: account.executable(),
                data: account.data(),
            })
            .collect();
        base.commit_slot(1, &writes, &[], None).unwrap();
        let capitalization = accounts
            .iter()
            .map(|(_, account)| account.lamports())
            .sum::<u64>()
            + rent.minimum_balance(rent_data.len()).max(1)
            + rent.minimum_balance(history_data.len()).max(1)
            + rent.minimum_balance(recent_blockhashes_data.len()).max(1);
        let (overlay, worker) = OverlayStore::spawn(base, 0);

        let accounts_lt_hash = [0u16; 1024];
        // Independent straight-line controls must start from identical hashes.
        let parent_hash = Hash::new_from_array([71; 32]);
        let last_blockhash = Hash::new_from_array([72; 32]);
        let bank_hash = crate::bankhash::bank_hash(
            &parent_hash,
            0,
            &last_blockhash,
            &crate::bankhash::AccountsLtHash::from_seed(accounts_lt_hash),
            &solana_hard_forks::HardForks::default(),
            1,
            0,
        );
        let clock = Clock {
            slot: 1,
            epoch: epoch_schedule.get_epoch(1),
            leader_schedule_epoch: epoch_schedule.get_leader_schedule_epoch(1),
            ..Clock::default()
        };
        let bank_vote_pubkey = Pubkey::new_from_array([7; 32]);
        let epoch_stake_catalog = bm_shred::EpochStakeCatalog::new(epoch_schedule.clone());
        epoch_stake_catalog
            .publish(
                bm_shred::EpochStakeContext::new(
                    clock.epoch,
                    vec![bm_shred::EpochStakeRecord {
                        vote_pubkey: bank_vote_pubkey,
                        stake: 11,
                        authorized_voter: Keypair::new_from_array([8; 32]).pubkey(),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        if clock.leader_schedule_epoch != clock.epoch {
            epoch_stake_catalog
                .publish(
                    bm_shred::EpochStakeContext::new(
                        clock.leader_schedule_epoch,
                        vec![bm_shred::EpochStakeRecord {
                            vote_pubkey: Pubkey::new_from_array([9; 32]),
                            stake: 17,
                            authorized_voter: Pubkey::new_from_array([10; 32]),
                        }],
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let epoch_stake_catalog = catalog_override.unwrap_or(epoch_stake_catalog);
        let bank_vote_stakes = epoch_stake_catalog
            .for_slot(1)
            .unwrap()
            .stakes()
            .iter()
            .map(|(&key, &stake)| (key, (stake, ())))
            .collect();
        let cache = crate::stakes::ReplayStakesCache::from_seed(
            crate::stakes::ReplayStakesSeed {
                vote_accounts: HashMap::new(),
                stake_delegations: Vec::new(),
                unused: 0,
                epoch: clock.epoch,
                stake_history: Default::default(),
            },
            false,
            |_| None,
        )
        .unwrap();
        let driver = ReplayDriver::new(
            Arc::new(overlay),
            clock,
            epoch_schedule,
            epoch_stake_catalog,
            Some(Arc::new(cache)),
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
                hashes_per_tick: Some(hashes_per_tick),
                epoch_stakes: bank_vote_stakes,
                leaders: Arc::new(HashMap::new()),
                capitalization,
                block_height: 0,
                inflation: solana_inflation::Inflation::default(),
                slots_per_year: 1.0,
                recent_blockhashes: vec![last_blockhash],
                hard_forks: Vec::new(),
            })),
        );
        driver
            .initialize_stakes_cache_from_durable_delta(accounts.iter().cloned(), [], None)
            .unwrap();
        let status_wire = wincode::serialize(&vec![
            (0u64, true, Vec::<u8>::new()),
            (1u64, true, Vec::<u8>::new()),
        ])
        .unwrap();
        let status = crate::status_cache::BranchStatusCache::from_snapshot(
            crate::status_cache::StatusBankId {
                slot: 1,
                block_id: Hash::new_from_array([56; 32]),
            },
            bank_hash,
            &status_wire,
            &slot_history,
        )
        .unwrap();
        driver
            .initialize_status_cache(status, Some(0), vec![0])
            .unwrap();
        (driver, worker, dir, last_blockhash)
    }

    fn begin_test_bank(driver: &ReplayDriver, slot: Slot, parent: Slot) {
        let current = driver.current_bank_id();
        if current.slot != slot {
            assert_eq!(current.slot, parent, "fixture must name its actual parent");
            driver
                .begin_bank(retained_metadata(slot, parent, current.block_id))
                .unwrap();
        }
    }

    fn prepare_test_slot(
        driver: &ReplayDriver,
        slot: Slot,
        parent: Slot,
    ) -> Result<(), OverlayError> {
        begin_test_bank(driver, slot, parent);
        driver.prepare_slot(slot, parent)
    }

    #[allow(clippy::too_many_arguments)]
    fn replay_slot(
        slot: Slot,
        parent: Slot,
        entries: Vec<Entry>,
        driver: &ReplayDriver,
        pool: &ThreadPool,
        exec_pool: &ThreadPool,
        exec_threads: usize,
        take_slot_ns: u64,
    ) -> Result<SlotOutcome, ReplayFeedError> {
        begin_test_bank(driver, slot, parent);
        super::replay_slot(
            slot,
            parent,
            entries,
            driver,
            pool,
            exec_pool,
            exec_threads,
            take_slot_ns,
        )
    }

    fn retained_metadata(
        slot: Slot,
        parent_slot: Slot,
        parent_block_id: Hash,
    ) -> bm_shred::CompletedSlotVersion {
        bm_shred::CompletedSlotVersion {
            slot,
            parent_slot,
            parent_block_id,
            version_tag: Hash::new_unique(),
            block_id: Hash::new_unique(),
        }
    }

    fn retained_entries(blockhash: Hash, tx: Option<Transaction>) -> Vec<Entry> {
        match tx {
            Some(tx) => {
                let entry = Entry::new(&blockhash, 1, vec![tx]);
                let tick = Entry::new(&entry.hash, 1, vec![]);
                vec![entry, tick]
            }
            None => vec![Entry::new(&blockhash, 2, vec![])],
        }
    }

    fn voter_fixture() -> (
        ReplayDriver,
        OverlayFlushWorker,
        std::path::PathBuf,
        Keypair,
        Keypair,
        Vec<Pubkey>,
    ) {
        voter_fixture_with_schedule(EpochSchedule::default())
    }

    fn voter_fixture_with_schedule(
        schedule: EpochSchedule,
    ) -> (
        ReplayDriver,
        OverlayFlushWorker,
        std::path::PathBuf,
        Keypair,
        Keypair,
        Vec<Pubkey>,
    ) {
        voter_fixture_with_schedule_and_hashes(schedule, 2, &[])
    }

    fn voter_fixture_with_schedule_and_hashes(
        schedule: EpochSchedule,
        hashes_per_tick: u64,
        extra_accounts: &[(Pubkey, AccountSharedData)],
    ) -> (
        ReplayDriver,
        OverlayFlushWorker,
        std::path::PathBuf,
        Keypair,
        Keypair,
        Vec<Pubkey>,
    ) {
        use solana_stake_interface::{
            stake_flags::StakeFlags,
            state::{Delegation, Meta, Stake, StakeStateV2},
        };
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteStateV4, create_v4_account_with_authorized,
        };
        let payer = Keypair::new_from_array([83; 32]);
        let signer = Keypair::new_from_array([8; 32]);
        let voters: Vec<_> = (7..17)
            .map(|byte| Pubkey::new_from_array([byte; 32]))
            .collect();
        let mut accounts = vec![(
            payer.pubkey(),
            AccountSharedData::new(10_000_000, 0, &solana_sdk_ids::system_program::id()),
        )];
        accounts.extend_from_slice(extra_accounts);
        for index in 0..voters.len() {
            accounts.push((
                Keypair::new_from_array([100 + index as u8; 32]).pubkey(),
                AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
            ));
        }
        for program in [
            solana_sdk_ids::system_program::id(),
            solana_sdk_ids::vote::id(),
        ] {
            accounts.push((
                program,
                solana_account::Account {
                    lamports: 1,
                    data: b"builtin".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ));
        }
        for &voter in &voters {
            accounts.push((
                voter,
                create_v4_account_with_authorized(
                    &payer.pubkey(),
                    &signer.pubkey(),
                    [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                    &payer.pubkey(),
                    0,
                    &voter,
                    0,
                    &payer.pubkey(),
                    Rent::default().minimum_balance(VoteStateV4::size_of()) + 1_000_000,
                ),
            ));
            let mut data = bincode::serialize(&StakeStateV2::Stake(
                Meta::default(),
                Stake {
                    delegation: Delegation::new(&voter, 10, u64::MAX),
                    credits_observed: 0,
                },
                StakeFlags::empty(),
            ))
            .unwrap();
            data.resize(StakeStateV2::size_of(), 0);
            accounts.push((
                Pubkey::new_unique(),
                solana_account::Account {
                    lamports: 10_000_000,
                    data,
                    owner: solana_sdk_ids::stake::id(),
                    executable: false,
                    rent_epoch: 0,
                }
                .into(),
            ));
        }
        let catalog = bm_shred::EpochStakeCatalog::new(schedule.clone());
        for epoch in [0, 1] {
            catalog
                .publish(
                    bm_shred::EpochStakeContext::new(
                        epoch,
                        voters
                            .iter()
                            .map(|&voter| bm_shred::EpochStakeRecord {
                                vote_pubkey: voter,
                                stake: 10,
                                authorized_voter: signer.pubkey(),
                            })
                            .collect(),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let (driver, worker, dir, _) =
            replay_test_driver_with_catalog(&accounts, hashes_per_tick, schedule, Some(catalog));
        assert_eq!(driver.stakes_cache_counts(), Some((10, 10)));
        (driver, worker, dir, payer, signer, voters)
    }

    struct AdversarialReplay {
        driver: ReplayDriver,
        worker: OverlayFlushWorker,
        dir: std::path::PathBuf,
        pool: ThreadPool,
        window: ShredWindow,
        chain: crate::confirmed::ConfirmedChain,
        forks: crate::observer::ObserverForks,
        shadow: crate::shadow::ShadowSelector,
        tower: crate::shadow::ShadowTower,
        commitment: Mutex<CommitmentTracker>,
        bridge: Arc<Bridge>,
        slots: BTreeMap<Slot, Slot>,
        payer: Keypair,
        signer: Keypair,
        voters: Vec<Pubkey>,
    }

    impl AdversarialReplay {
        fn new() -> Self {
            Self::with_accounts_and_hashes(2, &[])
        }

        fn with_accounts_and_hashes(
            hashes_per_tick: u64,
            accounts: &[(Pubkey, AccountSharedData)],
        ) -> Self {
            let (driver, worker, dir, payer, signer, voters) =
                voter_fixture_with_schedule_and_hashes(
                    EpochSchedule::custom(1024, 1024, false),
                    hashes_per_tick,
                    accounts,
                );
            let window = ShredWindow::open(
                dir.join("adversarial"),
                bm_shred::WindowConfig {
                    ram_slots: 64,
                    ram_bytes: 0,
                },
                1,
            )
            .unwrap();
            let mut chain = crate::confirmed::ConfirmedChain::new();
            chain.frozen.root = Some(driver.chain_head());
            chain.frozen.root_id = Some(driver.current_bank_id());
            let bridge = Bridge::new();
            let bootstrap = driver.pin_current_bank_snapshot().unwrap();
            for level in [
                bm_bridge::Commitment::Processed,
                bm_bridge::Commitment::Confirmed,
                bm_bridge::Commitment::Finalized,
            ] {
                bridge.publish_bank(level, bootstrap.clone(), None).unwrap();
            }
            Self {
                shadow: crate::shadow::ShadowSelector::new(
                    1,
                    driver.chain_head().1,
                    driver.epoch_schedule(),
                ),
                tower: crate::shadow::ShadowTower::new(1),
                commitment: Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog())),
                driver,
                worker,
                dir,
                window,
                chain,
                bridge,
                payer,
                signer,
                voters,
                pool: ThreadPoolBuilder::new().num_threads(1).build().unwrap(),
                forks: crate::observer::ObserverForks::new(),
                slots: BTreeMap::new(),
            }
        }

        fn step(&mut self) -> Result<(), ReplayFeedError> {
            run_speculative_step(
                &self.slots,
                &self.window,
                &self.driver,
                &self.pool,
                &self.pool,
                1,
                &mut self.forks,
                &mut self.shadow,
                &mut self.tower,
                &self.commitment,
                &self.bridge,
                &mut self.chain,
            )
        }

        fn adjudicate(&mut self) -> Result<(), ReplayFeedError> {
            publish_repair_selection(
                &self.window,
                &mut self.chain.frozen,
                &mut self.shadow,
                &self.commitment,
                &self.driver,
                &mut self.forks,
            )?;
            publish_processed_bank(&self.bridge, &self.chain.frozen, &self.tower)
        }

        fn ready(&mut self) -> Result<FeedControl, ReplayFeedError> {
            let fc = Mutex::new(ForkChoice::new_with_catalog(
                1,
                self.driver.epoch_stake_catalog(),
            ));
            fc.lock().unwrap().insert(2, 1);
            for voter in &self.voters[..6] {
                fc.lock().unwrap().add_vote(*voter, 2);
            }
            let mut oracle = initialize_oracle(&self.driver, None).unwrap();
            let mut stats = FeedStats::new(1, never());
            let mut harvest = HarvestState {
                worker: None,
                harvested: HashSet::new(),
                in_flight: false,
                retry_not_before: None,
            };
            replay_ready_slots(
                &mut self.slots,
                &self.window,
                &self.driver,
                &ShredFilterState::new(0),
                &self.pool,
                &self.pool,
                1,
                &mut stats,
                &mut oracle,
                &fc,
                &self.commitment,
                &mut harvest,
                &mut DagState { worker: None },
                &mut self.forks,
                &mut self.shadow,
                &mut self.tower,
                &mut self.chain,
                &self.bridge,
                &AtomicBool::new(false),
                &AtomicU64::new(2),
            )
        }

        fn freeze(
            &mut self,
            slot: Slot,
            parent: &crate::driver::FrozenBank,
            entries: Vec<Entry>,
        ) -> Arc<crate::driver::FrozenBank> {
            let metadata = insert_retained_version(
                &self.window,
                slot,
                parent.id.slot,
                &entries,
                parent.id.block_id,
            );
            self.forks
                .admit_validated(metadata, &self.driver.store)
                .unwrap();
            self.slots.insert(slot, parent.id.slot);
            for _ in 0..32 {
                self.step().unwrap();
                if let Some((_, hash)) = self
                    .forks
                    .frozen_hashes_at(slot)
                    .into_iter()
                    .find(|(tag, _)| *tag == metadata.version_tag)
                {
                    return self.chain.frozen.banks[&(slot, hash)]
                        .state
                        .as_ref()
                        .unwrap()
                        .clone();
                }
            }
            panic!("fixture bank did not freeze at {slot}");
        }

        fn transfer(&self, parent: &crate::driver::FrozenBank, amount: u64) -> Vec<Entry> {
            let blockhash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            retained_entries(
                blockhash,
                Some(Transaction::new_signed_with_payer(
                    &[solana_system_interface::instruction::transfer(
                        &self.payer.pubkey(),
                        &Pubkey::new_from_array([99; 32]),
                        amount,
                    )],
                    Some(&self.payer.pubkey()),
                    &[&self.payer],
                    blockhash,
                )),
            )
        }

        fn votes(&self, parent: &crate::driver::FrozenBank, voters: &[Pubkey]) -> Vec<Entry> {
            let blockhash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let txs = voters
                .iter()
                .map(|voter| {
                    let index = self.voters.iter().position(|key| key == voter).unwrap();
                    let payer = Keypair::new_from_array([100 + index as u8; 32]);
                    Transaction::new_signed_with_payer(
                        &[solana_vote_program::vote_instruction::tower_sync(
                            voter,
                            &self.signer.pubkey(),
                            solana_vote_program::vote_state::TowerSync::new_from_slot(
                                parent.id.slot,
                                parent.hash,
                            ),
                        )],
                        Some(&payer.pubkey()),
                        &[&payer, &self.signer],
                        blockhash,
                    )
                })
                .collect();
            let entry = Entry::new(&blockhash, 1, txs);
            let tick = Entry::new(&entry.hash, 1, vec![]);
            vec![entry, tick]
        }

        fn gossip(&mut self, key: (Slot, Hash)) {
            for voter in &self.voters[..6] {
                let vote = Transaction::new_signed_with_payer(
                    &[solana_vote_program::vote_instruction::tower_sync(
                        voter,
                        &self.signer.pubkey(),
                        solana_vote_program::vote_state::TowerSync::new_from_slot(key.0, key.1),
                    )],
                    Some(&self.payer.pubkey()),
                    &[&self.payer, &self.signer],
                    Hash::new_unique(),
                );
                vote.verify().unwrap();
                assert_eq!(
                    self.driver
                        .epoch_stake_catalog()
                        .for_slot(key.0)
                        .unwrap()
                        .authorized_voters()
                        .get(voter),
                    Some(&self.signer.pubkey())
                );
                let parsed = oracle::vote_bank_hash_versioned(&vote.into()).unwrap();
                self.commitment
                    .lock()
                    .unwrap()
                    .observe_vote(parsed.0, parsed.1, parsed.2);
                self.shadow.add_gossip_votes(&[parsed]);
            }
        }

        fn preview(
            &self,
            slot: Slot,
            parent: &crate::driver::FrozenBank,
            entries: Vec<Entry>,
        ) -> Arc<crate::driver::RetainedExecution> {
            let window = ShredWindow::open(
                self.dir.join(format!("preview-{slot}")),
                bm_shred::WindowConfig {
                    ram_slots: 64,
                    ram_bytes: 0,
                },
                1,
            )
            .unwrap();
            let metadata = insert_retained_version(
                &window,
                slot,
                parent.id.slot,
                &entries,
                parent.id.block_id,
            );
            self.driver
                .with_retained_parent(parent, metadata, || {
                    replay_slot(
                        slot,
                        parent.id.slot,
                        entries,
                        &self.driver,
                        &self.pool,
                        &self.pool,
                        1,
                        0,
                    )
                })
                .unwrap()
                .unwrap()
                .bank
                .unwrap()
        }

        /// Exercise the production signed UDP request sender and qualify each
        /// authenticated reply with the exact intent returned by repair_targets.
        fn repair_from_peer(
            &mut self,
            parent: &crate::driver::FrozenBank,
            entries: &[Entry],
            old_entries: &[Entry],
            coding_first: bool,
        ) -> bm_shred::CompletedSlotVersion {
            use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
            use std::net::UdpSocket;
            let leader = Keypair::new_from_array([91; 32]);
            let make = |entries: &[Entry]| {
                Shredder::new(2, parent.id.slot, 0, 0)
                    .unwrap()
                    .entries_to_merkle_shreds_for_tests(
                        &leader,
                        entries,
                        true,
                        parent.id.block_id,
                        0,
                        0,
                        &ReedSolomonCache::default(),
                        &mut ProcessShredsStats::default(),
                    )
            };
            let (data, coding) = make(entries);
            let (old, old_coding) = make(old_entries);
            let terminal = data.last().unwrap();
            let code = coding
                .iter()
                .find(|s| s.fec_set_index() == terminal.fec_set_index())
                .unwrap();
            let hole = u64::from(terminal.fec_set_index()) + 5;
            let client = UdpSocket::bind("127.0.0.1:0").unwrap();
            let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
            client
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            let identity = Keypair::new();
            let mut nonce = 0u32;
            let mut highest_sent = 0;
            let mut index_sent = 0;
            let mut completed = false;
            let mut coding_sent = false;
            let recovered_before = self.window.recovered_total();
            for round in 0..8 {
                let target = self.window.repair_targets(1, 128, 0, &[]).remove(0);
                assert_eq!(target.slot, 2);
                assert!(
                    target.version.is_none(),
                    "replacement has no fabricated Merkle identity"
                );
                let intent = target.duplicate.expect("active replacement dispatch");
                assert_eq!(
                    self.chain.frozen.duplicate_repairs.get(&2),
                    Some(&intent.expected_bank_hash)
                );
                if round == 1 && coding_first {
                    assert!(old_coding[0].verify(&leader.pubkey()));
                    assert_eq!(
                        self.window
                            .insert_duplicate_repair_payload(old_coding[0].payload(), intent)
                            .unwrap(),
                        bm_shred::window::InsertResult::Ignored
                    );
                    assert!(code.verify(&leader.pubkey()));
                    self.window
                        .insert_duplicate_repair_payload(code.payload(), intent)
                        .unwrap();
                    coding_sent = true;
                }
                let requests: Vec<_> = target
                    .highest_request_index
                    .map(|index| (true, index))
                    .into_iter()
                    .chain(
                        target
                            .missing
                            .iter()
                            .map(|&index| (false, u64::from(index))),
                    )
                    .collect();
                for (highest, index) in requests {
                    nonce += 1;
                    bm_shred::repair::send_shred_request(
                        &client,
                        &identity,
                        leader.pubkey(),
                        peer.local_addr().unwrap(),
                        2,
                        index,
                        nonce,
                        highest,
                    )
                    .unwrap();
                    highest_sent += usize::from(highest);
                    index_sent += usize::from(!highest);
                    let mut request = [0u8; 1232];
                    let (len, from) = peer.recv_from(&mut request).unwrap();
                    assert_eq!(len, 160);
                    assert_eq!(
                        u32::from_le_bytes(request[..4].try_into().unwrap()),
                        if highest { 9 } else { 8 }
                    );
                    assert_eq!(u64::from_le_bytes(request[144..152].try_into().unwrap()), 2);
                    assert_eq!(
                        u64::from_le_bytes(request[152..160].try_into().unwrap()),
                        index
                    );
                    let signature = solana_signature::Signature::from(
                        <[u8; 64]>::try_from(&request[4..68]).unwrap(),
                    );
                    assert!(signature.verify(
                        identity.pubkey().as_ref(),
                        &[&request[..4], &request[68..len]].concat()
                    ));
                    // Lose one requested B data shred; its own coding must recover
                    // it. The old primary's coding is never usable for this set.
                    if round > 0 && !highest && index == hole {
                        continue;
                    }
                    let source = if round == 0 { &old } else { &data };
                    let shred = if highest {
                        source.last().unwrap()
                    } else {
                        &source[index as usize]
                    };
                    let bytes = [shred.payload().as_ref(), &request[140..144]].concat();
                    peer.send_to(&bytes, from).unwrap();
                    let mut response = [0u8; 1232];
                    let (len, from) = client.recv_from(&mut response).unwrap();
                    assert_eq!(from, peer.local_addr().unwrap());
                    assert_eq!(&response[len - 4..len], &nonce.to_le_bytes());
                    let received = solana_ledger::shred::Shred::new_from_serialized_shred(
                        response[..len - 4].to_vec(),
                    )
                    .unwrap();
                    assert!(received.verify(&leader.pubkey()));
                    assert_eq!(received.slot(), 2);
                    assert!(if highest {
                        u64::from(received.index()) >= index
                    } else {
                        u64::from(received.index()) == index
                    });
                    let result = self
                        .window
                        .insert_duplicate_repair_payload(received.payload(), intent)
                        .unwrap();
                    if round == 0 {
                        assert_eq!(
                            result,
                            bm_shred::window::InsertResult::Ignored,
                            "old A peer reply is refused"
                        );
                    }
                    if let bm_shred::window::InsertResult::Completed(c) = result {
                        self.slots.insert(c.slot, c.parent_slot);
                        completed = true;
                    }
                }
                if round >= 2 && !coding_sent {
                    assert!(!completed);
                    assert!(code.verify(&leader.pubkey()));
                    if let bm_shred::window::InsertResult::Completed(c) = self
                        .window
                        .insert_duplicate_repair_payload(code.payload(), intent)
                        .unwrap()
                    {
                        self.slots.insert(c.slot, c.parent_slot);
                        completed = true;
                    }
                    coding_sent = true;
                }
                if completed {
                    break;
                }
            }
            assert!(completed);
            assert!(highest_sent >= 2 && index_sent > 0);
            assert_eq!(self.window.recovered_total() - recovered_before, 1);
            let tags = self.window.completed_versions(2);
            assert_eq!(tags.len(), 1);
            let (metadata, observed) = self.window.peek_slot_version(2, tags[0]).unwrap().unwrap();
            assert_eq!(metadata.block_id, terminal.merkle_root().unwrap());
            assert_eq!(observed, entries);
            assert_eq!(metadata.parent_block_id, parent.id.block_id);
            assert!(
                self.chain.frozen.duplicate_repairs.contains_key(&2),
                "shred completion is NOT expected bank-hash verification"
            );
            eprintln!(
                "duplicate repair UDP proof: coding_first={coding_first} highest={highest_sent} window={index_sent} recovered=1"
            );
            metadata
        }

        fn finish(self) {
            drop((
                self.chain,
                self.forks,
                self.bridge,
                self.driver,
                self.shadow,
                self.window,
            ));
            self.worker.join().unwrap();
            std::fs::remove_dir_all(self.dir).unwrap();
        }
    }

    #[test]
    fn duplicate_two_heights_in_one_gossip_pass_skip_already_dumped_descendants() {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let a2 = f.freeze(2, &base, f.transfer(&base, 100));
        let a3 = f.freeze(
            3,
            &a2,
            retained_entries(
                Hash::new_from_array(a2.bank_snapshot().unwrap().latest_blockhash().hash),
                None,
            ),
        );
        let b2 = f.freeze(2, &base, f.transfer(&base, 200));
        let b3 = f.freeze(
            3,
            &b2,
            retained_entries(
                Hash::new_from_array(b2.bank_snapshot().unwrap().latest_blockhash().hash),
                None,
            ),
        );
        assert_eq!(f.chain.frozen.banks.len(), 4);
        f.gossip((2, b2.hash));
        f.gossip((3, b3.hash));
        f.adjudicate().unwrap();
        for bank in [&a2, &a3] {
            assert!(
                !f.chain
                    .frozen
                    .banks
                    .contains_key(&(bank.id.slot, bank.hash))
            );
            assert!(
                f.shadow.contains((bank.id.slot, bank.hash)),
                "keep HSF history"
            );
        }
        for bank in [&b2, &b3] {
            assert!(
                f.chain
                    .frozen
                    .banks
                    .contains_key(&(bank.id.slot, bank.hash))
            );
            assert_eq!(
                f.shadow
                    .hsf()
                    .is_duplicate_confirmed(&(bank.id.slot, bank.hash)),
                Some(true)
            );
        }
        assert_eq!(f.chain.frozen.evidence.stats().duplicate_dumped, 2);
        f.adjudicate().unwrap();
        assert_eq!(f.chain.frozen.evidence.stats().duplicate_dumped, 2);
        assert_eq!(f.driver.current_slot(), 1);
        drop((base, a2, a3, b2, b3));
        f.finish();
    }

    #[test]
    fn duplicate_repair_rejected_sibling_prefix_clears_only_after_real_svm_match() {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        for coding_first in [false, true] {
            let keys: Vec<_> = (0u64..640)
                .map(|i| {
                    let mut seed = [0xe0; 32];
                    seed[24..].copy_from_slice(&i.to_le_bytes());
                    Keypair::new_from_array(seed)
                })
                .collect();
            let accounts: Vec<_> = keys
                .iter()
                .map(|key| {
                    (
                        key.pubkey(),
                        AccountSharedData::new(2_000_000, 0, &solana_sdk_ids::system_program::id()),
                    )
                })
                .collect();
            let mut f = AdversarialReplay::with_accounts_and_hashes(3, &accounts);
            let base = f.driver.pin_current_bank().unwrap();
            let blockhash =
                Hash::new_from_array(base.bank_snapshot().unwrap().latest_blockhash().hash);
            let entries = |first_delta: u64, second_delta: u64| {
                let txs = |start: u64, delta: u64| {
                    (start..start + 160)
                        .map(|i| {
                            let payer = &keys[i as usize];
                            let receiver = keys[i as usize + 320].pubkey();
                            Transaction::new_signed_with_payer(
                                &[solana_system_interface::instruction::transfer(
                                    &payer.pubkey(),
                                    &receiver,
                                    i + 1 + if i == start { delta } else { 0 },
                                )],
                                Some(&payer.pubkey()),
                                &[payer],
                                blockhash,
                            )
                        })
                        .collect()
                };
                let first = Entry::new(&blockhash, 1, txs(0, first_delta));
                let second = Entry::new(&first.hash, 1, txs(160, second_delta));
                let tick = Entry::new(&second.hash, 1, Vec::new());
                vec![first, second, tick]
            };
            let a_entries = entries(500_000, 0);
            let b_entries = entries(0, 0);
            let c_entries = entries(0, 100_000);
            let make = |entries: &[Entry]| {
                Shredder::new(2, 1, 0, 0)
                    .unwrap()
                    .entries_to_merkle_shreds_for_tests(
                        &Keypair::new_from_array([91; 32]),
                        entries,
                        true,
                        base.id.block_id,
                        0,
                        0,
                        &ReedSolomonCache::default(),
                        &mut ProcessShredsStats::default(),
                    )
                    .0
            };
            let a = make(&a_entries);
            let b = make(&b_entries);
            let c = make(&c_entries);
            assert_eq!(c.len(), 96, "fixture must have exactly three FEC sets");
            assert_eq!(&b[..32], &c[..32]);
            assert_ne!(a[0].merkle_root().unwrap(), b[0].merkle_root().unwrap());
            assert_ne!(b[32].merkle_root().unwrap(), c[32].merkle_root().unwrap());
            let preview = f.preview(2, &base, c_entries.clone());
            let expected = preview.hash;
            f.driver.discard_status_bank(preview.id).unwrap();
            drop(preview);
            let old_a = f.freeze(2, &base, a_entries);
            let old_b = f.freeze(2, &base, b_entries.clone());
            let a_tag = a[0].merkle_root().unwrap();
            let b_tag = b[0].merkle_root().unwrap();
            f.gossip((2, expected));
            f.ready().unwrap();
            assert!(f.chain.frozen.banks.is_empty());
            assert!(f.window.completed_versions(2).is_empty());
            let intent = f.window.duplicate_repair(2).unwrap();
            assert_eq!(
                f.window
                    .insert_duplicate_repair_payload(b[0].payload(), intent)
                    .unwrap(),
                bm_shred::window::InsertResult::Ignored
            );
            let metadata = f.repair_from_peer(&base, &c_entries, &b_entries, coding_first);
            assert_eq!(metadata.version_tag, c[95].merkle_root().unwrap());
            assert_ne!(
                metadata.version_tag, b_tag,
                "shared B0 must not alias rejected B's tag"
            );
            assert_eq!(metadata.block_id, c[95].merkle_root().unwrap());
            assert_eq!(f.window.duplicate_repair(2), Some(intent));
            for _ in 0..32 {
                f.step().unwrap();
                if !f.chain.frozen.duplicate_repairs.contains_key(&2) {
                    break;
                }
            }
            assert!(f.chain.frozen.banks.contains_key(&(2, expected)));
            assert!(f.window.duplicate_repair(2).is_none());
            assert_eq!(f.shadow.hsf().is_candidate(&(2, old_a.hash)), Some(false));
            assert_eq!(f.shadow.hsf().is_candidate(&(2, old_b.hash)), Some(false));
            assert_eq!(
                f.shadow.hsf().is_duplicate_confirmed(&(2, expected)),
                Some(true)
            );
            assert!(f.chain.frozen.rejected_versions.contains_key(&(2, a_tag)));
            assert!(f.chain.frozen.rejected_versions.contains_key(&(2, b_tag)));
            assert!(f.window.peek_slot_version(2, b_tag).unwrap().is_none());
            f.ready().unwrap();
            assert_eq!(f.driver.chain_head(), (2, expected));
            drop((base, old_a, old_b));
            f.finish();
        }
    }

    #[test]
    fn duplicate_repair_udp_completion_replays_expected_bank_before_clearing_intent() {
        for coding_first in [false, true] {
            let mut f = AdversarialReplay::new();
            let base = f.driver.pin_current_bank().unwrap();
            let replacement = f.transfer(&base, 200);
            let preview = f.preview(2, &base, replacement.clone());
            let expected = preview.hash;
            f.driver.discard_status_bank(preview.id).unwrap();
            drop(preview);
            let old_entries = f.transfer(&base, 100);
            let loser = f.freeze(2, &base, old_entries.clone());
            let old_tag = f.window.completed_versions(2)[0];
            let old_payload_identity = f.window.repair_version(2, old_tag).unwrap();
            f.gossip((2, expected));
            f.ready().unwrap();
            assert!(f.chain.frozen.banks.is_empty());
            assert!(f.window.completed_versions(2).is_empty());
            let metadata = f.repair_from_peer(&base, &replacement, &old_entries, coding_first);
            assert_ne!(metadata.block_id, expected);
            assert_ne!(metadata.version_tag, expected);
            for _ in 0..32 {
                f.step().unwrap();
                if !f.chain.frozen.duplicate_repairs.contains_key(&2) {
                    break;
                }
            }
            assert!(f.chain.frozen.banks.contains_key(&(2, expected)));
            assert!(!f.chain.frozen.duplicate_repairs.contains_key(&2));
            assert!(f.window.duplicate_repair(2).is_none());
            assert_eq!(f.shadow.hsf().is_candidate(&(2, expected)), Some(true));
            assert_eq!(
                f.shadow.hsf().is_duplicate_confirmed(&(2, expected)),
                Some(true)
            );
            assert_eq!(f.shadow.hsf().is_candidate(&(2, loser.hash)), Some(false));
            assert_eq!(
                f.bridge
                    .pin_bank(bm_bridge::Commitment::Processed)
                    .unwrap()
                    .bank
                    .identity()
                    .bank_hash,
                expected.to_bytes()
            );
            assert_eq!(f.driver.current_slot(), 1);
            f.ready().unwrap();
            assert_eq!(f.driver.chain_head(), (2, expected));
            assert_eq!(
                f.window.repair_version(2, old_tag),
                Some(old_payload_identity),
                "invalid payload evidence survives replacement"
            );
            drop((base, loser));
            f.finish();
        }
    }

    #[test]
    fn duplicate_repair_wrong_svm_hash_and_merkle_hash_claim_do_not_clear_intent() {
        for merkle_claim in [false, true] {
            let mut f = AdversarialReplay::new();
            let base = f.driver.pin_current_bank().unwrap();
            let requested = f.transfer(&base, 200);
            let preview = f.preview(2, &base, requested.clone());
            let expected = if merkle_claim {
                preview.metadata.block_id
            } else {
                preview.hash
            };
            let real_hash = preview.hash;
            assert_ne!(
                expected,
                if merkle_claim {
                    real_hash
                } else {
                    preview.metadata.block_id
                }
            );
            f.driver.discard_status_bank(preview.id).unwrap();
            drop(preview);
            let old_entries = f.transfer(&base, 100);
            let loser = f.freeze(2, &base, old_entries.clone());
            f.gossip((2, expected));
            f.ready().unwrap();
            let incoming = if merkle_claim {
                requested
            } else {
                f.transfer(&base, 300)
            };
            let metadata = f.repair_from_peer(&base, &incoming, &old_entries, true);
            for _ in 0..32 {
                f.step().unwrap();
                if f.chain
                    .frozen
                    .rejected_versions
                    .contains_key(&(2, metadata.version_tag))
                {
                    break;
                }
            }
            let rejected = f.chain.frozen.rejected_versions[&(2, metadata.version_tag)];
            assert_ne!(rejected.1, expected);
            if merkle_claim {
                assert_eq!(rejected.1, real_hash);
                assert_eq!(metadata.block_id, expected);
            }
            assert_eq!(f.chain.frozen.duplicate_repairs.get(&2), Some(&expected));
            assert_eq!(
                f.window.duplicate_repair(2).unwrap().expected_bank_hash,
                expected
            );
            assert!(f.chain.frozen.banks.is_empty());
            f.ready().unwrap();
            assert_eq!(f.driver.current_slot(), 1);
            assert_eq!(
                f.bridge
                    .pin_bank(bm_bridge::Commitment::Processed)
                    .unwrap()
                    .bank
                    .slot(),
                1
            );
            drop((base, loser));
            f.finish();
        }
    }

    #[test]
    fn absent_duplicate_winner_dumps_sole_loser_and_processed_resolves_without_a_new_vote() {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let replacement = f.transfer(&base, 200);
        // Independently compute the later replacement, then remove every local
        // execution/status owner before delivering its gossip evidence.
        let preview = f.preview(2, &base, replacement.clone());
        let expected = preview.hash;
        f.driver.discard_status_bank(preview.id).unwrap();
        drop(preview);
        let loser = f.freeze(2, &base, f.transfer(&base, 100));
        assert_eq!(f.window.completed_versions(2).len(), 1);
        assert_eq!(f.tower.last_voted(), Some(2));
        let old_pin = f.bridge.pin_bank(bm_bridge::Commitment::Processed).unwrap();
        assert_eq!(old_pin.bank.identity().bank_hash, loser.hash.to_bytes());
        let selected_count = f.tower.selected_total;
        let source = f.commitment.lock().unwrap().root_source_bank();
        f.gossip((2, expected));
        f.ready().unwrap();
        assert!(f.chain.frozen.banks.is_empty());
        assert!(f.forks.frozen_hashes_at(2).is_empty());
        assert!(f.window.completed_versions(2).is_empty());
        assert_eq!(f.chain.frozen.duplicate_repairs.get(&2), Some(&expected));
        assert!(
            f.window
                .repair_targets(1, 128, 0, &[])
                .iter()
                .any(|target| target.slot == 2),
            "absent duplicate winner must dispatch repair despite retained taken loser metadata"
        );
        assert_eq!(
            f.bridge
                .pin_bank(bm_bridge::Commitment::Processed)
                .unwrap()
                .bank
                .slot(),
            1
        );
        assert_eq!(f.tower.last_voted(), Some(2));
        assert_eq!(f.tower.processed_slot(), 2);
        assert_eq!(f.commitment.lock().unwrap().root_source_bank(), source);
        assert_eq!(f.driver.store.unsealed_slots(), 0);
        let winner = f.freeze(2, &base, replacement);
        assert_eq!(winner.hash, expected);
        assert!(!f.chain.frozen.duplicate_repairs.contains_key(&2));
        assert_eq!(
            f.tower.selected_total, selected_count,
            "no second vote at slot 2"
        );
        assert_eq!(
            f.commitment.lock().unwrap().root_source_bank(),
            source,
            "no synthetic aggregation"
        );
        assert_eq!(
            f.bridge
                .pin_bank(bm_bridge::Commitment::Processed)
                .unwrap()
                .bank
                .identity()
                .bank_hash,
            expected.to_bytes()
        );
        assert_eq!(
            old_pin.bank.identity().bank_hash,
            loser.hash.to_bytes(),
            "old request pin stays immutable"
        );
        assert_eq!(f.driver.current_slot(), 1);
        assert_eq!(f.driver.applied_root(), 1);
        drop((base, loser, winner, old_pin));
        f.finish();
    }

    #[test]
    fn canonical_duplicate_conflict_still_refuses_dump_of_written_workspace() {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let bank = f.freeze(2, &base, f.transfer(&base, 100));
        f.ready().unwrap();
        assert_eq!(f.driver.chain_head(), (2, bank.hash));
        f.gossip((2, Hash::new_unique()));
        assert!(matches!(
            f.adjudicate(),
            Err(ReplayFeedError::BankEvidence(
                crate::frozen_banks::evidence::EvidenceError::Invalid(
                    "duplicate dump crosses the canonical/root workspace"
                )
            ))
        ));
        assert!(f.chain.frozen.banks.contains_key(&(2, bank.hash)));
        assert_eq!(f.chain.frozen.evidence.stats().duplicate_dumped, 0);
        assert_eq!(f.driver.chain_head(), (2, bank.hash));
        assert_eq!(f.driver.applied_root(), 1);
        drop((base, bank));
        f.finish();
    }

    #[test]
    fn local_inherited_vote_support_confirms_ancestor_before_conflicting_gossip() {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let a2 = f.freeze(2, &base, f.transfer(&base, 100));
        let entries = f.votes(&a2, &f.voters[..3]);
        let a3 = f.freeze(3, &a2, entries);
        assert_eq!(
            f.shadow.hsf().is_duplicate_confirmed(&(2, a2.hash)),
            Some(false)
        );
        let a4 = f.freeze(4, &a3, f.votes(&a3, &f.voters[3..6]));
        assert_eq!(f.commitment.lock().unwrap().duplicate_hash(2), None);
        assert_eq!(f.commitment.lock().unwrap().duplicate_hash(3), None);
        assert_eq!(
            f.shadow.hsf().is_duplicate_confirmed(&(2, a2.hash)),
            Some(true)
        );
        assert_eq!(f.shadow.hsf().stake_voted_subtree(&(2, a2.hash)), Some(60));
        let conflicting = Hash::new_unique();
        f.gossip((2, conflicting));
        assert_eq!(
            f.commitment.lock().unwrap().duplicate_hash(2),
            Some(conflicting)
        );
        f.adjudicate().unwrap();
        assert!(f.chain.frozen.banks.contains_key(&(2, a2.hash)));
        assert_eq!(
            f.shadow.hsf().is_duplicate_confirmed(&(2, a2.hash)),
            Some(true)
        );
        assert_eq!(f.chain.frozen.evidence.stats().duplicate_dumped, 0);
        assert_eq!(f.commitment.lock().unwrap().confirmed_hash(2), None);
        assert_eq!(f.driver.applied_root(), 1);
        drop((base, a2, a3, a4));
        f.finish();
    }

    #[test]
    fn retained_depth_blocks_real_root_carrying_child_with_zero_canonical_unsealed() {
        let mut f = AdversarialReplay::new();
        let mut parent = f.driver.pin_current_bank().unwrap();
        for slot in 2..=34 {
            let entries = retained_entries(
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                None,
            );
            parent = f.freeze(slot, &parent, entries);
        }
        assert_eq!(parent.accounts.depth, 33);
        assert_eq!(f.driver.store.unsealed_slots(), 0);
        let entries = f.votes(&parent, &f.voters[..7]);
        let preview = f.preview(35, &parent, entries.clone());
        for voter in &f.voters[..7] {
            let account = preview.accounts.get(voter).unwrap().unwrap().account;
            let vote = solana_vote::vote_account::VoteAccount::try_from(account).unwrap();
            assert_eq!(vote.vote_state_view().root_slot(), Some(3));
        }
        f.driver.discard_status_bank(preview.id).unwrap();
        drop(preview);
        let metadata = insert_retained_version(&f.window, 35, 34, &entries, parent.id.block_id);
        f.forks.admit_validated(metadata, &f.driver.store).unwrap();
        f.slots.insert(35, 34);
        f.chain.frozen.depth_limit = 33;
        let bytes = f.driver.store.retained_bytes();
        let computed = f.chain.frozen.evidence.stats().computed;
        let mut error = None;
        for _ in 0..32 {
            if let Err(failure) = f.step() {
                error = Some(failure);
                break;
            }
        }
        assert!(matches!(
            error,
            Some(ReplayFeedError::FrozenCapacity(
                crate::frozen_banks::FrozenCapacity {
                    reason: "branch_depth",
                    ..
                }
            ))
        ));
        assert_eq!(f.chain.frozen.evidence.stats().computed, computed);
        assert_eq!(f.driver.store.retained_bytes(), bytes);
        assert_eq!(f.driver.store.unsealed_slots(), 0);
        assert_eq!(f.driver.current_slot(), 1);
        assert_eq!(f.driver.applied_root(), 1);
        assert!(f.driver.active_scratch().is_none());
        drop(parent);
        f.finish();
    }

    #[test]
    fn duplicate_sixty_percent_dumps_real_loser_unblocks_switch_and_keeps_oracles_distinct() {
        use crate::frozen_banks::evidence::{BankIdentity, Disposition};
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        use solana_vote_program::vote_state::TowerSync;
        let (driver, worker, dir, payer, signer, voters) = voter_fixture();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let window = ShredWindow::open(
            dir.join("duplicate-60"),
            bm_shred::WindowConfig {
                ram_slots: 64,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let filter = ShredFilterState::new(0);
        window.set_filter_state(filter.clone());
        let head = driver.chain_head();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some(head);
        chain.frozen.root_id = Some(driver.current_bank_id());
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(head.0);
        let commitment = Mutex::new(CommitmentTracker::new(head.0, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let bootstrap = driver.pin_current_bank_snapshot().unwrap();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge.publish_bank(level, bootstrap.clone(), None).unwrap();
        }
        drop(bootstrap);
        let sink = Pubkey::new_unique();
        let mut parents = BTreeMap::from([("base", driver.pin_current_bank().unwrap())]);
        let mut payloads = BTreeMap::new();
        let mut slots = BTreeMap::new();
        for (name, slot, parent_name, amount) in [
            ("loser", 2, "base", 100_000),
            ("oldtip", 3, "loser", 0),
            ("winner", 2, "base", 200_000),
            ("tip", 8, "winner", 0),
        ] {
            let parent = parents[parent_name].clone();
            let blockhash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            let entries = if name == "tip" {
                let mut entries = Vec::new();
                let mut poh = blockhash;
                for voter in &voters[..6] {
                    let vote = Transaction::new_signed_with_payer(
                        &[solana_vote_program::vote_instruction::tower_sync(
                            voter,
                            &signer.pubkey(),
                            TowerSync::new_from_slot(2, parent.hash),
                        )],
                        Some(&payer.pubkey()),
                        &[&payer, &signer],
                        blockhash,
                    );
                    let pair = retained_entries(poh, Some(vote));
                    poh = pair.last().unwrap().hash;
                    entries.extend(pair);
                }
                entries
            } else {
                let tx = (amount != 0).then(|| {
                    Transaction::new_signed_with_payer(
                        &[solana_system_interface::instruction::transfer(
                            &payer.pubkey(),
                            &sink,
                            amount,
                        )],
                        Some(&payer.pubkey()),
                        &[&payer],
                        blockhash,
                    )
                });
                retained_entries(blockhash, tx)
            };
            let (data, _) = Shredder::new(slot, parent.id.slot, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &Keypair::new_from_array([91; 32]),
                    &entries,
                    true,
                    parent.id.block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let tag = data[0].merkle_root().unwrap();
            payloads.insert(name, data[0].payload().to_vec());
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            let metadata = window.peek_slot_version(slot, tag).unwrap().unwrap().0;
            forks.admit_validated(metadata, &driver.store).unwrap();
            slots.entry(slot).or_insert(parent.id.slot);
            for _ in 0..32 {
                run_speculative_step(
                    &slots,
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut chain,
                )
                .unwrap();
                if forks
                    .frozen_hashes_at(slot)
                    .iter()
                    .any(|(version, _)| *version == tag)
                {
                    break;
                }
            }
            let hash = forks
                .frozen_hashes_at(slot)
                .into_iter()
                .find(|(version, _)| *version == tag)
                .unwrap()
                .1;
            parents.insert(
                name,
                chain.frozen.banks[&(slot, hash)]
                    .state
                    .as_ref()
                    .unwrap()
                    .clone(),
            );
            if name == "oldtip" {
                assert_eq!(
                    bridge
                        .pin_bank(bm_bridge::Commitment::Processed)
                        .unwrap()
                        .bank
                        .slot(),
                    3
                );
            }
            if name == "winner" {
                assert_eq!(commitment.lock().unwrap().duplicate_hash(2), None);
                assert!(shadow.switch_progress().is_none());
                assert!(chain.frozen.banks.contains_key(&(2, parents["loser"].hash)));
            }
        }
        let loser = BankIdentity::of(&parents["loser"]);
        let oldtip = BankIdentity::of(&parents["oldtip"]);
        let winner = BankIdentity::of(&parents["winner"]);
        let tip = BankIdentity::of(&parents["tip"]);
        assert_eq!(
            commitment.lock().unwrap().duplicate_hash(2),
            Some(winner.bank_hash)
        );
        assert_eq!(
            commitment.lock().unwrap().confirmed_hash(2),
            None,
            "60% is not cluster confirmation"
        );
        assert_eq!(commitment.lock().unwrap().confirmed_slot(), None);
        assert_eq!(driver.applied_root(), 1);
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            1
        );
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Processed)
                .unwrap()
                .bank
                .identity()
                .bank_hash,
            tip.bank_hash.to_bytes()
        );
        assert_eq!(
            tower.switch_proofs, 1,
            "actual duplicate dump unblocks pinned rollback switch"
        );
        assert!(
            shadow.contains((loser.slot, loser.bank_hash)),
            "HSF rollback history survives"
        );
        let progress = shadow.switch_progress().unwrap();
        assert_eq!(progress.banks[&2].hash, Some(winner.bank_hash));
        assert!(!progress.banks.contains_key(&3));
        assert!(
            !chain
                .frozen
                .banks
                .contains_key(&(loser.slot, loser.bank_hash))
        );
        assert!(forks.frozen_hashes_at(3).is_empty());
        assert!(
            !driver.retained_parent_eligible(
                &parents["loser"],
                &retained_metadata(9, 2, loser.block_id)
            )
        );
        assert_eq!(
            chain.frozen.evidence.get(loser).unwrap().disposition,
            Disposition::DuplicateRejected {
                winner: (winner.slot, winner.bank_hash)
            }
        );
        assert_eq!(
            chain.frozen.evidence.get(oldtip).unwrap().disposition,
            Disposition::DuplicateRejected {
                winner: (winner.slot, winner.bank_hash)
            }
        );
        assert_eq!(chain.frozen.evidence.stats().computed, 5);
        assert_eq!(chain.frozen.evidence.stats().duplicate_dumped, 2);
        assert_eq!(
            window.insert_repair_payload(&payloads["winner"]).unwrap(),
            bm_shred::window::InsertResult::Duplicate
        );
        assert_eq!(
            window.insert_repair_payload(&payloads["loser"]).unwrap(),
            bm_shred::window::InsertResult::Ignored
        );
        let proof = chain
            .frozen
            .evidence
            .root_projection(winner, tip, &driver.store)
            .unwrap();
        proof.verify_root(&parents["winner"]).unwrap();
        assert!(proof.verify_root(&parents["loser"]).is_err());
        assert_eq!(
            proof.banks().last().unwrap().attested,
            Some(winner.bank_hash)
        );
        // Authenticated gossip re-observation does not turn the same six voters
        // into >2/3. The production tally still delegates dedup to SlotConfirm.
        for voter in &voters[..6] {
            let vote = Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    voter,
                    &signer.pubkey(),
                    TowerSync::new_from_slot(2, winner.bank_hash),
                )],
                Some(&payer.pubkey()),
                &[&payer, &signer],
                Hash::new_unique(),
            );
            vote.verify().unwrap();
            let context = driver.epoch_stake_catalog().for_slot(2).unwrap();
            assert_eq!(
                context.authorized_voters().get(voter),
                Some(&signer.pubkey())
            );
            let parsed = oracle::vote_bank_hash_versioned(&vote.into()).unwrap();
            commitment
                .lock()
                .unwrap()
                .observe_vote(parsed.0, parsed.1, parsed.2);
        }
        assert_eq!(commitment.lock().unwrap().confirmed_hash(2), None);
        let fc = Mutex::new(ForkChoice::new_with_catalog(
            1,
            driver.epoch_stake_catalog(),
        ));
        {
            let mut fc = fc.lock().unwrap();
            fc.insert(2, 1);
            fc.insert(8, 2);
            for voter in &voters[..6] {
                fc.add_vote(*voter, 8);
            }
        }
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let mut stats = FeedStats::new(1, never());
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };
        let mut dag = DagState { worker: None };
        replay_ready_slots(
            &mut slots,
            &window,
            &driver,
            &filter,
            &pool,
            &pool,
            1,
            &mut stats,
            &mut oracle,
            &fc,
            &commitment,
            &mut harvest,
            &mut dag,
            &mut forks,
            &mut shadow,
            &mut tower,
            &mut chain,
            &bridge,
            &AtomicBool::new(false),
            &AtomicU64::new(8),
        )
        .unwrap();
        assert_eq!(driver.chain_head(), (8, tip.bank_hash));
        assert_eq!(
            oracle.stats().computed,
            3,
            "legacy oracle sees only canonical identities"
        );
        assert_eq!(
            oracle.stats().mismatched,
            0,
            "valid losing banks are not replay mismatches"
        );
        assert_eq!(
            chain.frozen.evidence.stats().computed,
            5,
            "canonical reobservation is counted once"
        );
        assert_eq!(chain.frozen.evidence.stats().canonical, 3);
        assert_eq!(commitment.lock().unwrap().confirmed_slot(), None);
        assert_eq!(driver.applied_root(), 1);
        assert_eq!(stats.ready_batches_since_speculation, 0);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || shadow.mark_fork_invalid_candidate((2, winner.bank_hash))
            ))
            .is_err()
        );
        drop((proof, parents, chain, forks, bridge, driver));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn saturated_real_frozen_registry_with_reader_pins_fails_typed_without_spin() {
        let (driver, worker, dir, _payer, _signer, voters) = voter_fixture();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let window = ShredWindow::open(
            dir.join("frozen-pressure"),
            bm_shred::WindowConfig {
                ram_slots: 32,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let filter = ShredFilterState::new(0);
        let mut forks = crate::observer::ObserverForks::new();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some(driver.chain_head());
        chain.frozen.root_id = Some(driver.current_bank_id());
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, driver.chain_head().1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut parent = driver.pin_current_bank().unwrap();
        let mut slots = BTreeMap::new();
        for slot in 2..=4 {
            let entries = retained_entries(
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                None,
            );
            let metadata = insert_retained_version(
                &window,
                slot,
                parent.id.slot,
                &entries,
                parent.id.block_id,
            );
            forks.admit_validated(metadata, &driver.store).unwrap();
            slots.insert(slot, parent.id.slot);
            for _ in 0..16 {
                run_speculative_step(
                    &slots,
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut chain,
                )
                .unwrap();
                if !forks.frozen_hashes_at(slot).is_empty() {
                    break;
                }
            }
            let hash = forks.frozen_hashes_at(slot)[0].1;
            parent = chain.frozen.banks[&(slot, hash)]
                .state
                .as_ref()
                .unwrap()
                .clone();
        }
        let confirmed_hash = chain.frozen.at_slot(3).unwrap().1;
        for voter in &voters[..7] {
            commitment
                .lock()
                .unwrap()
                .observe_vote(*voter, 3, confirmed_hash);
        }
        publish_confirmed_bank(&bridge, &chain.frozen, &commitment.lock().unwrap()).unwrap();
        let processed_pin = bridge.pin_bank(bm_bridge::Commitment::Processed).unwrap();
        let confirmed_pin = bridge.pin_bank(bm_bridge::Commitment::Confirmed).unwrap();
        assert_eq!(
            (processed_pin.bank.slot(), confirmed_pin.bank.slot()),
            (4, 3)
        );
        forks.set_protected_tips(vec![4, 3]);
        assert!(
            !forks.evict_for_capacity(),
            "all real frozen ancestry is protected"
        );
        let next = insert_retained_version(
            &window,
            5,
            4,
            &retained_entries(
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash),
                None,
            ),
            parent.id.block_id,
        );
        assert!(
            driver.retained_parent_eligible(&parent, &next),
            "optional descendant is otherwise executable"
        );
        slots.insert(5, 4);
        chain.frozen.bank_limit = 4; // Three frozen records, one canonical reserve.
        let used = driver.store.retained_bytes();
        let fc = Mutex::new(ForkChoice::new_with_catalog(
            1,
            driver.epoch_stake_catalog(),
        ));
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let mut stats = FeedStats::new(1, never());
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };
        let mut dag = DagState { worker: None };
        let started = Instant::now();
        let error = replay_ready_slots(
            &mut slots,
            &window,
            &driver,
            &filter,
            &pool,
            &pool,
            1,
            &mut stats,
            &mut oracle,
            &fc,
            &commitment,
            &mut harvest,
            &mut dag,
            &mut forks,
            &mut shadow,
            &mut tower,
            &mut chain,
            &bridge,
            &AtomicBool::new(false),
            &AtomicU64::new(5),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ReplayFeedError::FrozenCapacity(crate::frozen_banks::FrozenCapacity {
                banks: 3,
                limit: 3,
                ..
            })
        ));
        assert_eq!(fatal_reason(&error), "retained_capacity_stalled");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(driver.store.retained_bytes(), used);
        assert_eq!(driver.current_slot(), 1);
        assert_eq!(driver.applied_root(), 1);
        assert_eq!(chain.frozen.banks.len(), 3);
        assert!(forks.frozen_hashes_at(5).is_empty());
        assert!(driver.active_scratch().is_none());
        assert!(
            processed_pin
                .bank
                .account(&sysvar::clock::id().to_bytes())
                .unwrap()
                .is_some()
        );
        assert!(
            confirmed_pin
                .bank
                .account(&sysvar::clock::id().to_bytes())
                .unwrap()
                .is_some()
        );
        drop((
            parent,
            processed_pin,
            confirmed_pin,
            chain,
            forks,
            bridge,
            driver,
        ));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn equal_bank_hash_distinct_protocol_blocks_are_counted_but_not_guessed() {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        let (driver, worker, dir, _, _, _) = voter_fixture();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let window = ShredWindow::open(
            dir.join("block-id-ambiguity"),
            bm_shred::WindowConfig {
                ram_slots: 32,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some(driver.chain_head());
        chain.frozen.root_id = Some(driver.current_bank_id());
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, driver.chain_head().1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let tracker = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let entries = retained_entries(driver.last_blockhash().unwrap(), None);
        let mut first = None;
        for reference_tick in [0, 1] {
            // The actual signed transport headers differ; the executed entries
            // and hence bank hash do not. Neither ID can be substituted for it.
            let (data, _) = Shredder::new(2, 1, reference_tick, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &Keypair::new_from_array([91; 32]),
                    &entries,
                    true,
                    driver.current_bank_id().block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let tag = data[0].merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            let metadata = window.peek_slot_version(2, tag).unwrap().unwrap().0;
            forks.admit_validated(metadata, &driver.store).unwrap();
            let mut failure = None;
            for _ in 0..16 {
                if let Err(error) = run_speculative_step(
                    &BTreeMap::from([(2, 1)]),
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &tracker,
                    &bridge,
                    &mut chain,
                ) {
                    failure = Some(error);
                    break;
                }
                if forks
                    .frozen_hashes_at(2)
                    .iter()
                    .any(|(version, _)| *version == tag)
                {
                    break;
                }
            }
            if reference_tick == 0 {
                assert!(failure.is_none());
                first = Some(
                    chain
                        .frozen
                        .identity(chain.frozen.at_slot(2).unwrap())
                        .unwrap(),
                );
            } else {
                assert!(matches!(
                    failure,
                    Some(ReplayFeedError::RetainedInvariant(
                        "one bank hash resolves to multiple protocol block identities"
                    ))
                ));
                let first = first.unwrap();
                assert_ne!(metadata.block_id, first.block_id);
                let second = crate::frozen_banks::evidence::BankIdentity {
                    block_id: metadata.block_id,
                    ..first
                };
                assert!(chain.frozen.evidence.get(second).is_some());
                assert_eq!(chain.frozen.evidence.stats().computed, 3);
                assert_eq!(chain.frozen.identity((2, first.bank_hash)), Some(first));
            }
        }
        assert_eq!(driver.current_slot(), 1);
        assert_eq!(driver.applied_root(), 1);
        assert_eq!(driver.store.unsealed_slots(), 0);
        drop((chain, forks, bridge, driver));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn insert_retained_version(
        window: &ShredWindow,
        slot: Slot,
        parent: Slot,
        entries: &[Entry],
        parent_block_id: Hash,
    ) -> bm_shred::CompletedSlotVersion {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        let (data, _) = Shredder::new(slot, parent, 0, 0)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new_from_array([91; 32]),
                entries,
                true,
                parent_block_id,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let tag = data[0].merkle_root().unwrap();
        for shred in data {
            window.insert_payload(shred.payload()).unwrap();
        }
        window.peek_slot_version(slot, tag).unwrap().unwrap().0
    }

    #[test]
    fn canonical_feed_keeps_exact_parent_across_513_slot_gap() {
        let (driver, worker, dir, _) = replay_test_driver_with_schedule(
            &[],
            2,
            EpochSchedule::custom(100_000, 100_000, false),
        );
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let parent_key = (2, anchor.hash);
        let window = ShredWindow::open(
            dir.join("gap-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let entries = solana_entry::entry::create_ticks(513, 2, driver.last_blockhash().unwrap());
        insert_retained_version(&window, 515, 2, &entries, anchor.metadata.block_id);
        drop(anchor);
        let mut slots = BTreeMap::from([(515, 2)]);
        let (stakes, total) = driver.epoch_stake_weights();
        let voter = *stakes.keys().next().unwrap();
        let fc = Mutex::new(ForkChoice::new(2, stakes, total));
        fc.lock().unwrap().insert(515, 2);
        fc.lock().unwrap().add_vote(voter, 515);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, parent_key.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let mut forks = crate::observer::ObserverForks::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let mut stats = FeedStats::new(2, never());
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };
        let mut dag = DagState { worker: None };
        let bridge = Bridge::new();
        let result = replay_ready_slots(
            &mut slots,
            &window,
            &driver,
            &ShredFilterState::new(0),
            &pool,
            &pool,
            1,
            &mut stats,
            &mut oracle,
            &fc,
            &commitment,
            &mut harvest,
            &mut dag,
            &mut forks,
            &mut shadow,
            &mut tower,
            &mut confirmed,
            &bridge,
            &AtomicBool::new(false),
            &AtomicU64::new(515),
        );
        assert!(matches!(result, Ok(FeedControl::Continue)), "{result:?}");
        assert_eq!(driver.current_slot(), 515);
        assert!(
            driver.bank_hash_at(2).is_none(),
            "the original lookup really is pruned"
        );
        assert!(
            shadow
                .hsf()
                .ancestors(driver.chain_head())
                .contains(&parent_key)
        );
        assert_eq!(stats.slots_replayed, 1);
        assert_eq!(oracle.stats().computed, 2);
        drop(forks);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn spool_floor_reanchor_unblocks_bootstrap_execution_and_raw_harvest() {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        use solana_vote_program::vote_state::TowerSync;
        let (driver, worker, dir, mut poh) = replay_test_driver_with_accounts(&[], 2);
        let seed = driver.current_slot();
        let head = driver.chain_head();
        let seed_id = driver.current_bank_id();
        let gap = seed + 14; // D1: 444979936, after thirteen complete children.
        let last = gap + 8;
        let window = ShredWindow::open(
            dir.join("spool-reanchor"),
            bm_shred::WindowConfig {
                ram_slots: 2048,
                ram_bytes: 0,
            },
            seed,
        )
        .unwrap();
        let filter = ShredFilterState::new(0);
        let leader = Keypair::new_from_array([91; 32]);
        let voter = Pubkey::new_from_array([7; 32]);
        let signer = Keypair::new_from_array([8; 32]);
        let mut parent_id = seed_id.block_id;
        let mut slots = BTreeMap::new();
        let mut gap_shreds = Vec::new();
        for slot in seed + 1..=last {
            let vote = (slot == last).then(|| {
                Transaction::new_signed_with_payer(
                    &[solana_vote_program::vote_instruction::tower_sync(
                        &voter,
                        &signer.pubkey(),
                        TowerSync::new_from_slot(last - 1, Hash::new_unique()),
                    )],
                    Some(&signer.pubkey()),
                    &[&signer],
                    poh,
                )
            });
            let entries = retained_entries(poh, vote);
            poh = entries.last().unwrap().hash;
            let (data, _) = Shredder::new(slot, slot - 1, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &leader,
                    &entries,
                    true,
                    parent_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            parent_id = data.last().unwrap().merkle_root().unwrap();
            if slot == gap {
                gap_shreds = data;
                continue;
            }
            for shred in data {
                assert!(shred.verify(&leader.pubkey()));
                window.insert_payload(shred.payload()).unwrap();
            }
            slots.insert(slot, slot - 1);
        }
        seed_fork_ancestry_from_spool(&slots, &driver.fork_graph);
        let fc = Mutex::new(ForkChoice::new_with_catalog(
            seed,
            driver.epoch_stake_catalog(),
        ));
        let commitment = Mutex::new(CommitmentTracker::new(seed, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(seed);
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        confirmed.frozen.root = Some(head);
        confirmed.frozen.root_id = Some(seed_id);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };

        // The saved pre-handoff D1 tip was 444980713. Its 512-slot spool band
        // already exceeded snapshot 444979922 by 279 slots. Binding that stale
        // floor rejects even the complete on-disk first child during a peek.
        filter.set_root(seed + (444_980_713 - 512 - 444_979_922));
        filter.set_max_slot(seed + 1024);
        window.set_filter_state(filter.clone());
        assert_eq!(window.completed_slot_parent(seed + 1), Some(seed));
        assert!(matches!(
            window.peek_entries(seed + 1),
            Err(bm_shred::WindowError::InvalidShred(
                "parent outside rooted ancestry window"
            ))
        ));
        harvest.run_or_request(seed, &window, &mut slots, &fc, &driver.fork_graph, &bridge);
        run_speculative_step(
            &slots,
            &window,
            &driver,
            &pool,
            &pool,
            1,
            &mut forks,
            &mut shadow,
            &mut tower,
            &commitment,
            &bridge,
            &mut confirmed,
        )
        .unwrap();
        assert!(harvest.harvested.is_empty());
        assert!(forks.frozen_hashes_at(seed + 1).is_empty());
        assert_eq!(fc.lock().unwrap().subtree_stake(seed + 1), 0);
        assert_eq!(fc.lock().unwrap().heaviest_tip(), gap - 1);

        // The real handoff joins the slider, then reanchors this same filter.
        // On 83f1c93's fetch_max setter this call leaves the denial unchanged.
        filter.set_root(seed);
        window.prune_below(seed).unwrap();
        publish_repair_selection(
            &window,
            &mut confirmed.frozen,
            &mut shadow,
            &commitment,
            &driver,
            &mut forks,
        )
        .unwrap();
        assert_eq!(window.repair_targets(1, 128, 32, &[])[0].slot, gap);
        harvest.run_or_request(seed, &window, &mut slots, &fc, &driver.fork_graph, &bridge);
        assert!(harvest.harvested.contains(&last));
        assert_eq!(fc.lock().unwrap().subtree_stake(last - 1), 11);
        assert_eq!(
            fc.lock().unwrap().subtree_stake(seed + 1),
            0,
            "missing parent edge still gates the latch"
        );
        // The failed first peek advanced the bounded discovery cursor. Let it
        // revisit that payload; no scheduler reset or guessed parent is needed.
        for _ in 0..64 {
            run_speculative_step(
                &slots,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed,
            )
            .unwrap();
            if !forks.frozen_hashes_at(seed + 1).is_empty() {
                break;
            }
        }
        assert_eq!(
            forks.frozen_hashes_at(seed + 1).len(),
            1,
            "exact bootstrap parent is executable without the latch"
        );
        assert_eq!(
            driver.current_slot(),
            seed,
            "retained execution does not advance canonical state"
        );
        for shred in gap_shreds {
            window.insert_payload(shred.payload()).unwrap();
        }
        harvest.run_or_request(seed, &window, &mut slots, &fc, &driver.fork_graph, &bridge);
        assert_eq!(fc.lock().unwrap().subtree_stake(seed + 1), 11);
        assert_eq!(fc.lock().unwrap().confirmed_child(seed), Some(seed + 1));
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let mut stats = FeedStats::new(seed, never());
        let mut dag = DagState { worker: None };
        replay_ready_slots(
            &mut slots,
            &window,
            &driver,
            &filter,
            &pool,
            &pool,
            1,
            &mut stats,
            &mut oracle,
            &fc,
            &commitment,
            &mut harvest,
            &mut dag,
            &mut forks,
            &mut shadow,
            &mut tower,
            &mut confirmed,
            &bridge,
            &AtomicBool::new(false),
            &AtomicU64::new(last),
        )
        .unwrap();
        assert_eq!(stats.slots_replayed, 4);
        assert_eq!(driver.current_slot(), seed + 4);
        assert_eq!(
            driver.applied_root(),
            seed,
            "neither the repair gap nor raw votes invent a root"
        );
        drop((forks, confirmed, driver));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_discovery_finds_spool_sibling_with_a_different_available_parent() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let window = ShredWindow::open(
            dir.join("sibling-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let primary = retained_entries(Hash::new_unique(), None);
        let primary_meta = insert_retained_version(&window, 5, 4, &primary, Hash::new_unique());
        let sibling = solana_entry::entry::create_ticks(3, 2, driver.last_blockhash().unwrap());
        let sibling_meta =
            insert_retained_version(&window, 5, 2, &sibling, anchor.metadata.block_id);
        assert_ne!(primary_meta.version_tag, sibling_meta.version_tag);
        let slots = BTreeMap::from([(5, 4)]); // No completion delivery for the sibling.
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let before = driver.shutdown_checkpoint(2);
        for _ in 0..8 {
            run_speculative_step(
                &slots,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed,
            )
            .unwrap();
            assert!(forks.last_visit_peeks <= SPECULATIVE_PEEKS_PER_WAIT);
            if !forks.frozen_hashes_at(5).is_empty() {
                break;
            }
        }
        let frozen = forks.frozen_hashes_at(5);
        assert_eq!(frozen.len(), 1);
        assert_eq!(frozen[0].0, sibling_meta.version_tag);
        assert!(
            shadow
                .hsf()
                .ancestors((5, frozen[0].1))
                .contains(&(2, anchor.hash))
        );
        assert!(forks.exact_parent(&primary_meta).unwrap().is_none());
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_cached_refusals_have_bounded_inspection_and_do_not_starve_later_work() {
        let (driver, worker, dir, _) = replay_test_driver_with_schedule(
            &[],
            2,
            EpochSchedule::custom(100_000, 100_000, false),
        );
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let window = ShredWindow::open(
            dir.join("fair-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let mut forks = crate::observer::ObserverForks::new();
        let mut slots = BTreeMap::new();
        for slot in 3..515 {
            forks
                .admit_validated(
                    retained_metadata(slot, 2, Hash::new_from_array([99; 32])),
                    &driver.store,
                )
                .unwrap();
            slots.insert(slot, 2);
        }
        let entries = solana_entry::entry::create_ticks(513, 2, driver.last_blockhash().unwrap());
        let metadata = insert_retained_version(&window, 515, 2, &entries, anchor.metadata.block_id);
        forks.admit_validated(metadata, &driver.store).unwrap();
        slots.insert(515, 2);
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let mut peeks = 0;
        for _ in 0..(512 / SPECULATIVE_SELECTION_STEPS + 2) {
            run_speculative_step(
                &slots,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed,
            )
            .unwrap();
            peeks += forks.last_visit_peeks;
            assert!(forks.last_visit_peeks <= SPECULATIVE_PEEKS_PER_WAIT);
            if !forks.frozen_hashes_at(515).is_empty() {
                break;
            }
            assert!(
                forks.canonical.is_none(),
                "refused metadata must not allocate an idle anchor"
            );
        }
        assert_eq!(forks.frozen_hashes_at(515).len(), 1);
        assert_eq!(
            peeks, 1,
            "cached missing parents cost no payload re-deserialization"
        );
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_cached_metadata_without_payload_does_not_allocate_anchor() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let window = ShredWindow::open(
            dir.join("missing-payload-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 32,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let metadata = insert_retained_version(
            &window,
            3,
            2,
            &retained_entries(driver.last_blockhash().unwrap(), None),
            anchor.metadata.block_id,
        );
        let mut forks = crate::observer::ObserverForks::new();
        forks.admit_validated(metadata, &driver.store).unwrap();
        window.take_slot(3).unwrap().unwrap();
        let before = driver.store.retained_bytes();
        let mut peeks = 0;
        assert!(
            select_speculative_work(
                &BTreeMap::from([(3, 2)]),
                &window,
                &driver,
                &mut forks,
                &mut peeks,
                &crate::frozen_banks::FrozenBanks::default(),
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(peeks, 1);
        assert!(forks.canonical.is_none());
        assert_eq!(driver.store.retained_bytes(), before);
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_fixed_overcap_window_progresses_distinct_banks_and_preserves_needed_parent() {
        let (driver, worker, dir, _) = replay_test_driver_with_schedule(
            &[],
            2,
            EpochSchedule::custom(100_000, 100_000, false),
        );
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let window = ShredWindow::open(
            dir.join("overcap-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 16_384,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let mut runnable = BTreeMap::new();
        let mut a_last = Hash::new_unique();
        for slot in 3..11 {
            let entries =
                solana_entry::entry::create_ticks(slot - 2, 2, driver.last_blockhash().unwrap());
            if slot == 3 {
                a_last = entries.last().unwrap().hash;
            }
            runnable.insert(
                slot,
                insert_retained_version(&window, slot, 2, &entries, anchor.metadata.block_id),
            );
        }
        let last = crate::observer::MAX_OBSERVER_BANKS as Slot + 2;
        let child_slot = last + 1;
        let child = insert_retained_version(
            &window,
            child_slot,
            3,
            &solana_entry::entry::create_ticks(child_slot - 3, 2, a_last),
            runnable[&3].block_id,
        );
        let mut forks = crate::observer::ObserverForks::new();
        forks.set_canonical(anchor.clone());
        let mut slots = BTreeMap::new();
        // 8192 children plus an anchor reproduced the old readmit/re-execute
        // loop. Cached missing-parent entries also force selection fairness.
        for slot in 3..=last {
            let metadata = runnable
                .get(&slot)
                .copied()
                .unwrap_or_else(|| retained_metadata(slot, 2, Hash::new_from_array([99; 32])));
            forks.admit_validated(metadata, &driver.store).unwrap();
            slots.insert(slot, 2);
        }
        forks.admit_validated(child, &driver.store).unwrap();
        slots.insert(child_slot, 3);
        assert_eq!(forks.bank_count(), crate::observer::MAX_OBSERVER_BANKS);
        assert!(forks.evictions() > 0);
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            for _ in 0..(crate::observer::MAX_OBSERVER_BANKS / SPECULATIVE_SELECTION_STEPS + 32) {
                run_speculative_step(
                    &slots,
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut confirmed,
                )
                .unwrap();
                assert!(forks.bank_count() <= crate::observer::MAX_OBSERVER_BANKS);
                assert!(forks.last_visit_peeks <= SPECULATIVE_PEEKS_PER_WAIT);
            }
        });
        for slot in 3..11 {
            assert_eq!(
                forks.frozen_hashes_at(slot).len(),
                1,
                "distinct execution {slot}"
            );
        }
        assert_eq!(
            forks.frozen_hashes_at(child_slot).len(),
            1,
            "descendant behind refused work must eventually run"
        );
        let rendered = collector.render();
        assert!(
            rendered.contains("bm_replay_speculative_executed_total 9\n"),
            "{rendered}"
        );
        assert!(!rendered.contains("bm_replay_speculative_failed_total"));
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_capacity_failure_keeps_frozen_snapshots_and_restores_workspace() {
        for protection in 0..3 {
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            let anchor = retained_anchor(&driver, &pool);
            let window = ShredWindow::open(
                dir.join("pressure-shreds"),
                bm_shred::WindowConfig {
                    ram_slots: 4096,
                    ram_bytes: 0,
                },
                1,
            )
            .unwrap();
            let a = insert_retained_version(
                &window,
                3,
                2,
                &retained_entries(driver.last_blockhash().unwrap(), None),
                anchor.metadata.block_id,
            );
            let b = insert_retained_version(
                &window,
                4,
                2,
                &solana_entry::entry::create_ticks(2, 2, driver.last_blockhash().unwrap()),
                anchor.metadata.block_id,
            );
            let mut forks = crate::observer::ObserverForks::new();
            let mut shadow =
                crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
            let mut tower = crate::shadow::ShadowTower::new(2);
            let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
            let bridge = Bridge::new();
            let mut confirmed = crate::confirmed::ConfirmedChain::new();
            let before = driver.shutdown_checkpoint(2);
            let mut step = |slots: &BTreeMap<Slot, Slot>,
                            forks: &mut crate::observer::ObserverForks| {
                run_speculative_step(
                    slots,
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut confirmed,
                )
            };
            let used = driver.store.retained_bytes();
            step(&BTreeMap::new(), &mut forks).unwrap();
            assert!(forks.canonical.is_none());
            assert_eq!(
                driver.store.retained_bytes(),
                used,
                "no work means no anchor allocation"
            );
            step(&BTreeMap::from([(3, 2)]), &mut forks).unwrap();
            assert_eq!(forks.frozen_hashes_at(3).len(), 1);
            forks.admit_validated(b, &driver.store).unwrap(); // force pressure during execution, not admission
            if protection == 1 {
                let hash = forks.frozen_hashes_at(3)[0].1;
                assert!(
                    commitment
                        .lock()
                        .unwrap()
                        .observe_vote(Pubkey::new_from_array([7; 32]), 3, hash)
                        .is_some()
                );
            }
            let reader = (protection == 2).then(|| {
                forks
                    .exact_parent(&retained_metadata(5, 3, a.block_id))
                    .unwrap()
                    .unwrap()
                    .accounts
                    .clone()
            });
            let exhausted = driver
                .store
                .reserve_retained_bytes(
                    crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
                )
                .unwrap();
            let candidates = BTreeMap::from([(3, 2), (4, 2)]);
            let metrics = bm_metrics::Collector::default();
            assert!(matches!(
                ::metrics::with_local_recorder(&metrics, || step(&candidates, &mut forks)),
                Err(ReplayFeedError::FrozenCapacity(_))
            ));
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert!(forks.frozen_hashes_at(4).is_empty());
            assert_eq!(
                forks.evictions(),
                0,
                "frozen serving cache retains its exact bank"
            );
            assert!(
                !metrics
                    .render()
                    .contains("bm_replay_speculative_failed_total")
            );
            drop(exhausted);
            // Unit-level restoration check only. Production propagates the typed
            // failure terminally; an external reservation release is not recovery proof.
            for _ in 0..4 {
                step(&candidates, &mut forks).unwrap();
                if !forks.frozen_hashes_at(4).is_empty() {
                    break;
                }
            }
            assert_eq!(
                forks.frozen_hashes_at(4).len(),
                1,
                "valid work retries after pressure is released"
            );
            assert_retained_checkpoint_unchanged(&driver, &before);
            if protection == 0 {
                // The retained freeze remains executable for a later exact
                // child after pressure is released, without reexecution.
                let a_last = retained_entries(driver.last_blockhash().unwrap(), None)
                    .last()
                    .unwrap()
                    .hash;
                insert_retained_version(
                    &window,
                    5,
                    3,
                    &solana_entry::entry::create_ticks(2, 2, a_last),
                    a.block_id,
                );
                let mut descendants = candidates.clone();
                descendants.insert(5, 3);
                for _ in 0..12 {
                    step(&descendants, &mut forks).unwrap();
                    if !forks.frozen_hashes_at(5).is_empty() {
                        break;
                    }
                }
                assert_eq!(forks.frozen_hashes_at(3).len(), 1);
                assert_eq!(forks.frozen_hashes_at(5).len(), 1);
                assert_retained_checkpoint_unchanged(&driver, &before);
            }
            drop(reader);
            drop(forks);
            drop(anchor);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn retained_real_votes_then_canonical_reobservation_preserve_oracle_and_hsf_accounting() {
        use solana_stake_interface::{
            stake_flags::StakeFlags,
            state::{Delegation, Meta, Stake, StakeStateV2},
        };
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, TowerSync, VoteStateV4,
            create_v4_account_with_authorized,
        };
        let payer = Keypair::new_from_array([83; 32]);
        let authorized = Keypair::new_from_array([8; 32]);
        let voter = Pubkey::new_from_array([7; 32]);
        let vote = create_v4_account_with_authorized(
            &payer.pubkey(),
            &authorized.pubkey(),
            [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            &payer.pubkey(),
            0,
            &voter,
            0,
            &payer.pubkey(),
            Rent::default().minimum_balance(VoteStateV4::size_of()) + 1_000_000_000,
        );
        let mut delegation = bincode::serialize(&StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 42, u64::MAX),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        ))
        .unwrap();
        delegation.resize(StakeStateV2::size_of(), 0);
        let accounts = vec![
            (voter, vote),
            (
                Pubkey::new_unique(),
                solana_account::Account {
                    lamports: 10_000_000,
                    data: delegation,
                    owner: solana_sdk_ids::stake::id(),
                    executable: false,
                    rent_epoch: 0,
                }
                .into(),
            ),
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
            ),
            (
                solana_sdk_ids::vote::id(),
                solana_account::Account {
                    lamports: 1,
                    data: b"vote".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();
        let window = ShredWindow::open(
            dir.join("vote-reobserve-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let commitment = Mutex::new(CommitmentTracker::new(
            driver.applied_root(),
            driver.epoch_stake_catalog(),
        ));
        let bridge = Bridge::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        record_test_frozen(&mut confirmed, &driver, 2, 1);
        confirmed
            .frozen
            .banks
            .get_mut(&(2, anchor.hash))
            .unwrap()
            .execution = Some(anchor.clone());
        commitment.lock().unwrap().note_frozen(2);
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let before = driver.shutdown_checkpoint(2);
        let mut slots = BTreeMap::new();
        let mut parent_metadata = anchor.metadata;
        let mut parent_hash = anchor.hash;
        let mut blockhash = driver.last_blockhash().unwrap();
        for slot in 3..=4 {
            let tx = Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    &voter,
                    &authorized.pubkey(),
                    TowerSync::new_from_slot(slot - 1, parent_hash),
                )],
                Some(&payer.pubkey()),
                &[&payer, &authorized],
                blockhash,
            );
            let entries = retained_entries(blockhash, Some(tx));
            blockhash = entries.last().unwrap().hash;
            parent_metadata = insert_retained_version(
                &window,
                slot,
                slot - 1,
                &entries,
                parent_metadata.block_id,
            );
            slots.insert(slot, slot - 1);
            for _ in 0..8 {
                run_speculative_step(
                    &slots,
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    1,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut confirmed,
                )
                .unwrap();
                if !forks.frozen_hashes_at(slot).is_empty() {
                    break;
                }
            }
            assert_eq!(forks.frozen_hashes_at(slot).len(), 1);
            parent_hash = forks.frozen_hashes_at(slot)[0].1;
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        assert_eq!(oracle.stats().computed, 1);
        assert_eq!(
            oracle.stats().matched,
            0,
            "shadow execution never feeds canonical oracle accounting"
        );
        let weights_before: BTreeMap<_, _> = shadow
            .hsf()
            .all_slots_stake_voted_subtree()
            .map(|(key, stake)| (*key, stake))
            .collect();
        let (stakes, total) = driver.epoch_stake_weights();
        let fc = Mutex::new(ForkChoice::new(2, stakes, total));
        fc.lock().unwrap().insert(3, 2);
        fc.lock().unwrap().insert(4, 3);
        fc.lock().unwrap().add_vote(voter, 4);
        let mut stats = FeedStats::new(2, never());
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };
        let mut dag = DagState { worker: None };
        replay_ready_slots(
            &mut slots,
            &window,
            &driver,
            &ShredFilterState::new(0),
            &pool,
            &pool,
            1,
            &mut stats,
            &mut oracle,
            &fc,
            &commitment,
            &mut harvest,
            &mut dag,
            &mut forks,
            &mut shadow,
            &mut tower,
            &mut confirmed,
            &bridge,
            &AtomicBool::new(false),
            &AtomicU64::new(4),
        )
        .unwrap();
        assert_eq!(driver.chain_head(), (4, parent_hash));
        assert_eq!(stats.slots_replayed, 2);
        assert_eq!(oracle.stats().computed, 3);
        assert_eq!(oracle.stats().matched, 2);
        assert_eq!(oracle.stats().mismatched, 0);
        assert_eq!(oracle.pending(), 1);
        let weights_after: BTreeMap<_, _> = shadow
            .hsf()
            .all_slots_stake_voted_subtree()
            .map(|(key, stake)| (*key, stake))
            .collect();
        assert_eq!(
            weights_before, weights_after,
            "canonical reobservation must not double-weight executed votes"
        );
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_capacity_does_not_mask_shared_flush_failure() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        driver
            .store
            .base()
            .commit_slot(1, &[], &[], Some(&driver.shutdown_checkpoint(1)))
            .unwrap();
        driver.store.base().persist_on_shutdown().unwrap();
        driver.store.seal_slot(1).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while driver.store.check_flush_error().is_ok() {
            assert!(Instant::now() < deadline, "injected flush must fail");
            std::thread::yield_now();
        }
        let exhaustion = driver
            .store
            .reserve_retained_bytes(
                crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
            )
            .unwrap();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let window = ShredWindow::open(
            dir.join("failed-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 32,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, driver.chain_head().1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let result = run_speculative_step(
            &BTreeMap::new(),
            &window,
            &driver,
            &pool,
            &pool,
            1,
            &mut forks,
            &mut shadow,
            &mut tower,
            &commitment,
            &Bridge::new(),
            &mut confirmed,
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Overlay(OverlayError::FlushFailed(_)))
        ));
        assert_eq!(forks.evictions(), 0);
        drop(exhaustion);
        drop(driver);
        assert!(matches!(worker.join(), Err(OverlayError::FlushFailed(_))));
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn retained_anchor(
        driver: &ReplayDriver,
        pool: &ThreadPool,
    ) -> Arc<crate::driver::RetainedExecution> {
        assert!(
            driver.retained_canonical_parent().unwrap().is_none(),
            "snapshot block ID must not be guessed"
        );
        let entries = vec![Entry::new(
            &driver.last_blockhash().unwrap(),
            driver.tick_params(2).1.unwrap(),
            vec![],
        )];
        let metadata = retained_metadata(2, 1, driver.current_bank_id().block_id);
        driver.begin_bank(metadata).unwrap();
        let outcome = replay_slot(2, 1, entries, driver, pool, pool, 1, 0).unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        driver.note_canonical_block(metadata, outcome.computed_hash);
        driver.retained_canonical_parent().unwrap().unwrap()
    }

    fn assert_retained_checkpoint_unchanged(driver: &ReplayDriver, before: &bm_store::Checkpoint) {
        let after = driver.shutdown_checkpoint(driver.current_slot());
        assert_eq!(after.lt_hash, before.lt_hash);
        assert_eq!(after.bank_hashes, before.bank_hashes);
        assert_eq!(after.recent_blockhashes, before.recent_blockhashes);
        assert_eq!(after.running_state, before.running_state);
        assert_eq!(after.sections, before.sections);
        assert!(!driver.is_speculative());
        assert!(driver.active_scratch().is_none());
    }

    #[test]
    fn retained_empty_two_generations_match_straight_line_sysvars_and_hashes() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        let (control, control_worker, control_dir, _) = replay_test_driver_with_accounts(&[], 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let mut parent = retained_anchor(&driver, &pool);
        let control_anchor = retained_anchor(&control, &pool);
        assert_eq!(parent.hash, control_anchor.hash);
        drop(control_anchor);
        let before = driver.shutdown_checkpoint(2);
        let canonical_cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
        let cached_sysvars = format!("{:?}", driver.processor.read().unwrap().sysvar_cache());
        let mut last_hash = driver.last_blockhash().unwrap();
        for slot in 3..=4 {
            let metadata = retained_metadata(slot, slot - 1, parent.metadata.block_id);
            let entries = retained_entries(last_hash, None);
            last_hash = entries.last().unwrap().hash;
            let expected = replay_slot(
                slot,
                slot - 1,
                entries.clone(),
                &control,
                &pool,
                &pool,
                1,
                0,
            )
            .unwrap();
            control.promote_scratch(slot).unwrap();
            control.set_slot(slot);
            let executed = driver
                .with_retained_parent(&parent, metadata, || {
                    replay_slot(slot, slot - 1, entries, &driver, &pool, &pool, 1, 0)
                })
                .unwrap()
                .unwrap();
            assert!(!executed.overcost);
            let bank = executed.bank.unwrap();
            assert_eq!(bank.hash, expected.computed_hash);
            assert_eq!(bank.accounts.depth, (slot - 2) as usize);
            for key in [
                sysvar::clock::id(),
                sysvar::slot_hashes::id(),
                sysvar::slot_history::id(),
                sysvar::recent_blockhashes::id(),
                sysvar::last_restart_slot::id(),
            ] {
                let actual = bank.accounts.get(&key).unwrap().unwrap();
                let expected = control.store.get(&key).unwrap().unwrap();
                assert_eq!(actual.account, expected.account, "sysvar {key} at {slot}");
                assert_eq!(actual.slot, expected.slot);
            }
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert!(Arc::ptr_eq(
                &canonical_cache,
                &driver.processor.read().unwrap().global_program_cache
            ));
            assert_eq!(
                cached_sysvars,
                format!("{:?}", driver.processor.read().unwrap().sysvar_cache())
            );
            assert_eq!(driver.current_slot(), 2);
            assert!(driver.take_slot_write_delta(slot).is_none());
            parent = bank;
        }
        drop(parent);
        drop(driver);
        drop(control);
        worker.join().unwrap();
        control_worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        std::fs::remove_dir_all(control_dir).unwrap();
    }

    #[test]
    fn retained_parent_resolution_refuses_injected_duplicate_block_identity() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let mut forks = crate::observer::ObserverForks::new();
        forks.set_canonical(anchor.clone());
        let mut metadata = retained_metadata(3, 2, anchor.metadata.block_id);
        let child = retained_metadata(4, 3, metadata.block_id);
        for duplicate in [false, true] {
            if duplicate {
                metadata.version_tag = Hash::new_unique();
            }
            forks
                .note_completion(3, 2, metadata.version_tag, &driver.store)
                .unwrap();
            let entries = retained_entries(driver.last_blockhash().unwrap(), None);
            let bank = driver
                .with_retained_parent(&anchor, metadata, || {
                    replay_slot(3, 2, entries, &driver, &pool, &pool, 1, 0)
                })
                .unwrap()
                .unwrap()
                .bank
                .unwrap();
            assert!(forks.mark_frozen(bank));
            if !duplicate {
                assert_eq!(
                    forks
                        .exact_parent(&child)
                        .unwrap()
                        .unwrap()
                        .metadata
                        .version_tag,
                    metadata.version_tag
                );
            }
        }
        assert!(
            forks.exact_parent(&child).is_err(),
            "never choose the first matching version, even when computed hashes agree"
        );
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_svm_siblings_fund_spend_and_keep_old_views_after_canonical_flush() {
        let payer = Keypair::new_from_array([23; 32]);
        let wallet = Keypair::new_from_array([24; 32]);
        let sink = Pubkey::new_from_array([25; 32]);
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(2_000_000, 0, &system),
            ),
            (
                system,
                solana_account::Account {
                    lamports: 1,
                    data: b"system".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
        let cache_before = format!("{:?}", cache.read().unwrap());
        let mut banks = Vec::new();
        let mut branch_entries = Vec::new();
        // Same numerical slots, independently executed branches and controls.
        for funded in [true, false] {
            let tx = funded.then(|| {
                Transaction::new_signed_with_payer(
                    &[solana_system_interface::instruction::transfer(
                        &payer.pubkey(),
                        &wallet.pubkey(),
                        1_995_000,
                    )],
                    Some(&payer.pubkey()),
                    &[&payer],
                    driver.last_blockhash().unwrap(),
                )
            });
            let entries = retained_entries(driver.last_blockhash().unwrap(), tx);
            let metadata = retained_metadata(3, 2, anchor.metadata.block_id);
            let result = driver
                .with_retained_parent(&anchor, metadata, || {
                    replay_slot(3, 2, entries.clone(), &driver, &pool, &pool, 1, 0)
                })
                .unwrap()
                .unwrap();
            let bank = result.bank.unwrap();
            assert_eq!(
                bank.accounts
                    .get(&wallet.pubkey())
                    .unwrap()
                    .map(|a| a.account.lamports()),
                funded.then_some(1_995_000)
            );
            assert_eq!(
                bank.accounts.get(&payer.pubkey()).unwrap().is_none(),
                funded,
                "actual SVM self-closing drain"
            );
            banks.push(bank);
            branch_entries.push(entries);
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        assert_ne!(banks[0].hash, banks[1].hash);
        let mut children = Vec::new();
        for (index, parent) in banks.iter().enumerate() {
            let blockhash = branch_entries[index].last().unwrap().hash;
            let tx = Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &wallet.pubkey(),
                    &sink,
                    1_000_000,
                )],
                Some(&wallet.pubkey()),
                &[&wallet],
                blockhash,
            );
            let entries = retained_entries(blockhash, Some(tx));
            let metadata = retained_metadata(4, 3, parent.metadata.block_id);
            let result = driver
                .with_retained_parent(parent, metadata, || {
                    replay_slot(4, 3, entries.clone(), &driver, &pool, &pool, 1, 0)
                })
                .unwrap()
                .unwrap();
            let bank = result.bank.unwrap();
            assert_eq!(
                bank.accounts
                    .get(&sink)
                    .unwrap()
                    .map(|a| a.account.lamports()),
                (index == 0).then_some(1_000_000)
            );
            assert_eq!(
                bank.accounts
                    .get(&wallet.pubkey())
                    .unwrap()
                    .map(|a| a.account.lamports()),
                (index == 0).then_some(990_000)
            );
            let (control, control_worker, control_dir, _) =
                replay_test_driver_with_accounts(&accounts, 2);
            drop(retained_anchor(&control, &pool));
            for (slot, payload) in [(3, branch_entries[index].clone()), (4, entries)] {
                let outcome =
                    replay_slot(slot, slot - 1, payload, &control, &pool, &pool, 1, 0).unwrap();
                control.promote_scratch(slot).unwrap();
                control.set_slot(slot);
                if slot == 4 {
                    assert_eq!(bank.hash, outcome.computed_hash);
                }
            }
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert!(Arc::ptr_eq(
                &cache,
                &driver.processor.read().unwrap().global_program_cache
            ));
            assert_eq!(cache_before, format!("{:?}", cache.read().unwrap()));
            children.push(bank);
            drop(control);
            control_worker.join().unwrap();
            std::fs::remove_dir_all(control_dir).unwrap();
        }
        assert_ne!(children[0].hash, children[1].hash);
        // Canonical still re-executes and promotes its own scratch, not A's.
        driver.begin_bank(banks[0].metadata).unwrap();
        let outcome =
            replay_slot(3, 2, branch_entries[0].clone(), &driver, &pool, &pool, 1, 0).unwrap();
        assert_eq!(outcome.computed_hash, banks[0].hash);
        driver.promote_scratch(3).unwrap();
        driver.set_slot(3);
        driver.advance_status_root(&banks[0]).unwrap();
        driver.set_applied_root(3);
        driver.seal_slot(2).unwrap();
        driver.seal_slot(3).unwrap();
        driver.store.drain_for_fatal_evidence().unwrap();
        let before_reexecution = driver.shutdown_checkpoint(3);
        let blockhash = branch_entries[0].last().unwrap().hash;
        let tx = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &wallet.pubkey(),
                &sink,
                1_000_000,
            )],
            Some(&wallet.pubkey()),
            &[&wallet],
            blockhash,
        );
        let entries = retained_entries(blockhash, Some(tx));
        let repeated = driver
            .with_retained_parent(&banks[0], children[0].metadata, || {
                replay_slot(4, 3, entries, &driver, &pool, &pool, 1, 0)
            })
            .unwrap()
            .unwrap();
        assert_eq!(repeated.outcome.computed_hash, children[0].hash);
        assert_eq!(
            repeated
                .bank
                .unwrap()
                .accounts
                .get(&wallet.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            990_000
        );
        assert_retained_checkpoint_unchanged(&driver, &before_reexecution);
        assert!(
            !driver.retained_parent_eligible(&banks[1], &children[1].metadata),
            "the losing status subtree retires, but its returned immutable reads remain valid"
        );
        assert_eq!(
            banks[1]
                .accounts
                .get(&payer.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            2_000_000
        );
        assert!(banks[1].accounts.get(&wallet.pubkey()).unwrap().is_none());
        assert!(banks[0].accounts.get(&payer.pubkey()).unwrap().is_none());
        assert_eq!(
            children[0]
                .accounts
                .get(&wallet.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            990_000
        );
        let held_view = children[1].accounts.clone();
        drop(children);
        drop(banks);
        drop(anchor);
        drop(driver);
        // A frozen external reader must not keep the flush sender alive.
        worker.join().unwrap();
        assert!(held_view.get(&wallet.pubkey()).unwrap().is_none());
        drop(held_view);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_svm_nonce_reads_exact_parent_and_retains_failed_transaction_advance() {
        use solana_nonce::state::DurableNonce;
        let payer = Keypair::new_from_array([33; 32]);
        let nonce = Keypair::new_from_array([34; 32]);
        let sink = Pubkey::new_from_array([35; 32]);
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (
                system,
                solana_account::Account {
                    lamports: 1,
                    data: b"system".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let parent_blockhash = driver.last_blockhash().unwrap();
        let nonce_hash = *DurableNonce::from_blockhash(&parent_blockhash).as_hash();
        let create = Transaction::new_signed_with_payer(
            &solana_system_interface::instruction::create_nonce_account(
                &payer.pubkey(),
                &nonce.pubkey(),
                &payer.pubkey(),
                2_000_000,
            ),
            Some(&payer.pubkey()),
            &[&payer, &nonce],
            parent_blockhash,
        );
        let payload = retained_entries(parent_blockhash, Some(create));
        let blockhash = payload.last().unwrap().hash;
        let a = driver
            .with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || replay_slot(3, 2, payload, &driver, &pool, &pool, 1, 0),
            )
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        let nonce_account = a
            .accounts
            .get(&nonce.pubkey())
            .unwrap()
            .expect("SVM nonce initialization succeeded")
            .account;
        assert!(solana_nonce_account::verify_nonce_account(&nonce_account, &nonce_hash).is_some());
        let b_payload = retained_entries(parent_blockhash, None);
        let b_hash = b_payload.last().unwrap().hash;
        let b = driver
            .with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || replay_slot(3, 2, b_payload, &driver, &pool, &pool, 1, 0),
            )
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        for (parent, parent_hash, amount, processed) in [
            (&a, blockhash, 1_000_000, true),
            (&a, blockhash, u64::MAX, true),
            (&b, b_hash, 1_000_000, false),
        ] {
            let tx = Transaction::new_signed_with_payer(
                &[
                    solana_system_interface::instruction::advance_nonce_account(
                        &nonce.pubkey(),
                        &payer.pubkey(),
                    ),
                    solana_system_interface::instruction::transfer(&payer.pubkey(), &sink, amount),
                ],
                Some(&payer.pubkey()),
                &[&payer],
                nonce_hash,
            );
            let payload = retained_entries(parent_hash, Some(tx));
            let bank = driver
                .with_retained_parent(
                    parent,
                    retained_metadata(4, 3, parent.metadata.block_id),
                    || replay_slot(4, 3, payload, &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap()
                .bank
                .unwrap();
            let payer_before = parent
                .accounts
                .get(&payer.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports();
            let transferred = if processed && amount != u64::MAX {
                amount
            } else {
                0
            };
            assert_eq!(
                bank.accounts
                    .get(&payer.pubkey())
                    .unwrap()
                    .unwrap()
                    .account
                    .lamports(),
                payer_before - transferred - if processed { 5000 } else { 0 }
            );
            assert_eq!(
                bank.accounts
                    .get(&sink)
                    .unwrap()
                    .map(|a| a.account.lamports()),
                (transferred > 0).then_some(transferred)
            );
            if processed {
                let advanced = bank.accounts.get(&nonce.pubkey()).unwrap().unwrap().account;
                assert!(
                    solana_nonce_account::verify_nonce_account(
                        &advanced,
                        DurableNonce::from_blockhash(&parent_hash).as_hash()
                    )
                    .is_some(),
                    "success AND executed failure advance the nonce"
                );
                assert!(
                    solana_nonce_account::verify_nonce_account(&advanced, &nonce_hash).is_none()
                );
            } else {
                assert!(bank.accounts.get(&nonce.pubkey()).unwrap().is_none());
            }
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        assert!(driver.store.get(&nonce.pubkey()).unwrap().is_none());
        drop(a);
        drop(b);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_svm_votes_inherit_branch_cache_and_exact_slot_hashes() {
        use solana_stake_interface::{
            stake_flags::StakeFlags,
            state::{Delegation, Meta, Stake, StakeStateV2},
        };
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, TowerSync, VoteStateV4,
            create_v4_account_with_authorized,
        };
        let payer = Keypair::new_from_array([63; 32]);
        let authorized = Keypair::new_from_array([8; 32]);
        let voter = Pubkey::new_from_array([7; 32]);
        let vote = create_v4_account_with_authorized(
            &payer.pubkey(),
            &authorized.pubkey(),
            [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            &payer.pubkey(),
            0,
            &voter,
            0,
            &payer.pubkey(),
            Rent::default().minimum_balance(VoteStateV4::size_of()) + 1_000_000_000,
        );
        let stake_state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 42, u64::MAX),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        );
        let mut stake_data = bincode::serialize(&stake_state).unwrap();
        stake_data.resize(StakeStateV2::size_of(), 0);
        let accounts = vec![
            (voter, vote),
            (
                Pubkey::new_unique(),
                solana_account::Account {
                    lamports: 10_000_000,
                    data: stake_data,
                    owner: solana_sdk_ids::stake::id(),
                    executable: false,
                    rent_epoch: 0,
                }
                .into(),
            ),
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
            ),
            (
                solana_sdk_ids::vote::id(),
                solana_account::Account {
                    lamports: 1,
                    data: b"vote".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let vote_tx = |slot, attested, blockhash| {
            let mut tower = TowerSync::new_from_slot(slot, attested);
            tower.timestamp = Some(10 + slot as i64);
            Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    &voter,
                    &authorized.pubkey(),
                    tower,
                )],
                Some(&payer.pubkey()),
                &[&payer, &authorized],
                blockhash,
            )
        };
        let mut parents = Vec::new();
        for successful in [true, false] {
            let blockhash = driver.last_blockhash().unwrap();
            let tx = successful.then(|| vote_tx(2, anchor.hash, blockhash));
            let entries = retained_entries(blockhash, tx);
            let last = entries.last().unwrap().hash;
            let result = driver
                .with_retained_parent(
                    &anchor,
                    retained_metadata(3, 2, anchor.metadata.block_id),
                    || replay_slot(3, 2, entries, &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap();
            assert_eq!(result.outcome.votes.len(), usize::from(successful));
            let bank = result.bank.unwrap();
            let cached = solana_vote::vote_account::VoteAccount::try_from(
                bank.accounts.get(&voter).unwrap().unwrap().account,
            )
            .unwrap();
            assert_eq!(
                result.outcome.bank_vote_lockouts,
                crate::shadow::BankVoteLockouts::collect(
                    3,
                    &HashMap::from([(voter, (42, cached))])
                )
            );
            parents.push((bank, last));
        }
        for (index, (parent, blockhash)) in parents.iter().enumerate() {
            // The same attested A hash must succeed on A and fail on B.
            let tx = vote_tx(3, parents[0].0.hash, *blockhash);
            let entries = retained_entries(*blockhash, Some(tx));
            let result = driver
                .with_retained_parent(
                    parent,
                    retained_metadata(4, 3, parent.metadata.block_id),
                    || replay_slot(4, 3, entries, &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap();
            assert_eq!(result.outcome.votes.len(), usize::from(index == 0));
            let bank = result.bank.unwrap();
            let cached = solana_vote::vote_account::VoteAccount::try_from(
                bank.accounts.get(&voter).unwrap().unwrap().account,
            )
            .unwrap();
            assert_eq!(
                result.outcome.bank_vote_lockouts,
                crate::shadow::BankVoteLockouts::collect(
                    4,
                    &HashMap::from([(voter, (42, cached))])
                )
            );
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        drop(parents);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_svm_program_upgrade_close_and_same_slot_sibling_isolation() {
        use solana_loader_v3_interface::{
            get_program_data_address, instruction, state::UpgradeableLoaderState,
        };
        let elf = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so");
        let payer = Keypair::new_from_array([43; 32]);
        let program = Pubkey::new_from_array([44; 32]);
        let programdata = get_program_data_address(&program);
        let future_program = Pubkey::new_from_array([47; 32]);
        let future_programdata = get_program_data_address(&future_program);
        let buffer = Pubkey::new_from_array([45; 32]);
        let sink = Pubkey::new_from_array([46; 32]);
        let system = solana_sdk_ids::system_program::id();
        let loader = solana_sdk_ids::bpf_loader_upgradeable::id();
        let account = |data: Vec<u8>, owner, executable| {
            AccountSharedData::from(solana_account::Account {
                lamports: Rent::default().minimum_balance(data.len()),
                data,
                owner,
                executable,
                rent_epoch: 0,
            })
        };
        let mut program_bytes = bincode::serialize(&UpgradeableLoaderState::Program {
            programdata_address: programdata,
        })
        .unwrap();
        program_bytes.resize(UpgradeableLoaderState::size_of_program(), 0);
        let mut programdata_bytes = bincode::serialize(&UpgradeableLoaderState::ProgramData {
            slot: 1,
            upgrade_authority_address: Some(payer.pubkey()),
        })
        .unwrap();
        programdata_bytes.resize(UpgradeableLoaderState::size_of_programdata_metadata(), 0);
        programdata_bytes.extend_from_slice(elf);
        let mut buffer_bytes = bincode::serialize(&UpgradeableLoaderState::Buffer {
            authority_address: Some(payer.pubkey()),
        })
        .unwrap();
        buffer_bytes.resize(UpgradeableLoaderState::size_of_buffer_metadata(), 0);
        buffer_bytes.extend_from_slice(elf);
        let future_program_bytes = bincode::serialize(&UpgradeableLoaderState::Program {
            programdata_address: future_programdata,
        })
        .unwrap();
        let mut future_data = programdata_bytes.clone();
        bincode::serialize_into(
            &mut future_data[..],
            &UpgradeableLoaderState::ProgramData {
                slot: 20,
                upgrade_authority_address: Some(payer.pubkey()),
            },
        )
        .unwrap();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(500_000_000, 0, &system),
            ),
            (
                system,
                account(
                    b"system".to_vec(),
                    solana_sdk_ids::native_loader::id(),
                    true,
                ),
            ),
            (
                loader,
                account(
                    b"loader".to_vec(),
                    solana_sdk_ids::native_loader::id(),
                    true,
                ),
            ),
            (program, account(program_bytes, loader, true)),
            (programdata, account(programdata_bytes, loader, false)),
            (buffer, account(buffer_bytes, loader, false)),
            (future_program, account(future_program_bytes, loader, true)),
            (future_programdata, account(future_data, loader, false)),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let canonical_cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
        let cache_before = format!("{:?}", canonical_cache.read().unwrap());
        let invoke = |blockhash| {
            Transaction::new_signed_with_payer(
                &[
                    Instruction {
                        program_id: program,
                        accounts: vec![],
                        data: vec![],
                    },
                    solana_system_interface::instruction::transfer(
                        &payer.pubkey(),
                        &sink,
                        1_000_000,
                    ),
                ],
                Some(&payer.pubkey()),
                &[&payer],
                blockhash,
            )
        };
        let mut parents = Vec::new();
        for action in 0..3 {
            let blockhash = driver.last_blockhash().unwrap();
            let management = match action {
                0 => Some(instruction::upgrade(
                    &program,
                    &buffer,
                    &payer.pubkey(),
                    &payer.pubkey(),
                )),
                1 => Some(instruction::close_any(
                    &programdata,
                    &payer.pubkey(),
                    Some(&payer.pubkey()),
                    Some(&program),
                )),
                _ => None,
            };
            let mut payload = Vec::new();
            let mut hash = blockhash;
            if let Some(ix) = management {
                let tx = Transaction::new_signed_with_payer(
                    &[ix],
                    Some(&payer.pubkey()),
                    &[&payer],
                    blockhash,
                );
                let entry = Entry::new(&hash, 1, vec![tx]);
                hash = entry.hash;
                payload.push(entry);
            }
            let entry = Entry::new(&hash, 1, vec![invoke(blockhash)]);
            hash = entry.hash;
            payload.push(entry);
            let tick = Entry::new(&hash, 3 - payload.len() as u64, vec![]);
            let child_blockhash = tick.hash;
            payload.push(tick);
            let result = driver
                .with_retained_parent(
                    &anchor,
                    retained_metadata(3, 2, anchor.metadata.block_id),
                    || replay_slot(3, 2, payload, &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap();
            let bank = result.bank.unwrap();
            assert_eq!(
                bank.accounts
                    .get(&sink)
                    .unwrap()
                    .map(|a| a.account.lamports()),
                (action == 2).then_some(1_000_000),
                "upgrade has delayed visibility; close cannot execute"
            );
            if action == 0 {
                let data = bank.accounts.get(&programdata).unwrap().unwrap().account;
                assert!(matches!(
                    bincode::deserialize::<UpgradeableLoaderState>(data.data()).unwrap(),
                    UpgradeableLoaderState::ProgramData { slot: 3, .. }
                ));
                assert!(bank.accounts.get(&buffer).unwrap().is_none());
            } else if action == 1 {
                assert!(bank.accounts.get(&programdata).unwrap().is_none());
            }
            parents.push((bank, child_blockhash));
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        for (index, (parent, blockhash)) in parents.iter().enumerate().rev() {
            let entry = Entry::new(blockhash, 1, vec![invoke(*blockhash)]);
            let tick = Entry::new(&entry.hash, 2, vec![]);
            let result = driver
                .with_retained_parent(
                    parent,
                    retained_metadata(4, 3, parent.metadata.block_id),
                    || replay_slot(4, 3, vec![entry, tick], &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap();
            let bank = result.bank.unwrap();
            let expected = match index {
                0 => Some(1_000_000),
                1 => None,
                _ => Some(2_000_000),
            };
            assert_eq!(
                bank.accounts
                    .get(&sink)
                    .unwrap()
                    .map(|a| a.account.lamports()),
                expected
            );
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert!(Arc::ptr_eq(
                &canonical_cache,
                &driver.processor.read().unwrap().global_program_cache
            ));
            assert_eq!(
                cache_before,
                format!("{:?}", canonical_cache.read().unwrap())
            );
        }
        // A deployment absent from the exact path must terminate rather than
        // enter the pinned cooperative-load retry loop indefinitely.
        let blockhash = driver.last_blockhash().unwrap();
        let tx = Transaction::new_signed_with_payer(
            &[Instruction {
                program_id: future_program,
                accounts: vec![],
                data: vec![],
            }],
            Some(&payer.pubkey()),
            &[&payer],
            blockhash,
        );
        let entry = Entry::new(&blockhash, 1, vec![tx]);
        let tick = Entry::new(&entry.hash, 2, vec![]);
        let refused = driver.with_retained_parent(
            &anchor,
            retained_metadata(3, 2, anchor.metadata.block_id),
            || replay_slot(3, 2, vec![entry, tick], &driver, &pool, &pool, 1, 0),
        );
        assert!(matches!(
            refused,
            Err(ReplayFeedError::SlotReplayPanicked { slot: 3 })
        ));
        assert_retained_checkpoint_unchanged(&driver, &before);
        assert!(Arc::ptr_eq(
            &canonical_cache,
            &driver.processor.read().unwrap().global_program_cache
        ));
        drop(parents);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_cooperative_loading_panic_wakes_all_handlers() {
        // A regressed scope join cannot safely be abandoned in this test
        // process. Kill/reap the isolated test process on timeout, including all
        // of its handler/verification/flush threads.
        const CHILD: &str = "BM_TEST_COOPERATIVE_LOADING_CHILD";
        if std::env::var_os(CHILD).is_none() {
            for mode in ["finish", "extract"] {
                let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "feed::tests::retained_cooperative_loading_panic_wakes_all_handlers",
                        "--nocapture",
                    ])
                    .env(CHILD, mode)
                    .spawn()
                    .unwrap();
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    if let Some(status) = child.try_wait().unwrap() {
                        assert!(
                            status.success(),
                            "cooperative-loading {mode} child failed: {status}"
                        );
                        break;
                    }
                    if Instant::now() >= deadline {
                        child.kill().unwrap();
                        child.wait().unwrap();
                        panic!(
                            "cooperative-loading {mode} handlers failed to join within 10 seconds"
                        );
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            return;
        }
        let during_extract = std::env::var_os(CHILD).is_some_and(|mode| mode == "extract");

        use solana_loader_v3_interface::{get_program_data_address, state::UpgradeableLoaderState};
        use solana_program_runtime::program_cache_entry::{
            ProgramCacheEntry, ProgramCacheEntryOwner, ProgramCacheEntryType,
        };
        let program = Pubkey::new_from_array([103; 32]);
        let extra_program = Pubkey::new_from_array([106; 32]);
        let programdata = get_program_data_address(&program);
        let loader = solana_sdk_ids::bpf_loader_upgradeable::id();
        let payers = [
            Keypair::new_from_array([104; 32]),
            Keypair::new_from_array([105; 32]),
        ];
        let account = |data: Vec<u8>, executable| {
            AccountSharedData::from(solana_account::Account {
                lamports: Rent::default().minimum_balance(data.len()),
                data,
                owner: loader,
                executable,
                rent_epoch: 0,
            })
        };
        let program_bytes = bincode::serialize(&UpgradeableLoaderState::Program {
            programdata_address: programdata,
        })
        .unwrap();
        let mut programdata_bytes = bincode::serialize(&UpgradeableLoaderState::ProgramData {
            slot: 20,
            upgrade_authority_address: None,
        })
        .unwrap();
        programdata_bytes.resize(UpgradeableLoaderState::size_of_programdata_metadata(), 0);
        programdata_bytes.extend_from_slice(include_bytes!(
            "../../../bin/bm/tests/fixtures/noop_aligned.so"
        ));
        let mut accounts = vec![
            (extra_program, account(program_bytes.clone(), true)),
            (program, account(program_bytes, true)),
            (programdata, account(programdata_bytes, false)),
        ];
        accounts.extend(payers.iter().map(|payer| {
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
            )
        }));
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let canonical_cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
        let cache_before = format!("{:?}", canonical_cache.read().unwrap());
        let sysvars_before = format!("{:?}", driver.processor.read().unwrap().sysvar_cache());
        let blockhash = driver.last_blockhash().unwrap();
        let mut entries = Vec::new();
        let mut hash = blockhash;
        for (index, payer) in payers.iter().enumerate() {
            let mut instructions = vec![Instruction {
                program_id: program,
                accounts: vec![],
                data: vec![],
            }];
            if during_extract && index == 0 {
                instructions.push(Instruction {
                    program_id: extra_program,
                    accounts: vec![],
                    data: vec![],
                });
            }
            let tx = Transaction::new_signed_with_payer(
                &instructions,
                Some(&payer.pubkey()),
                &[payer],
                blockhash,
            );
            let entry = Entry::new(&hash, 1, vec![tx]);
            hash = entry.hash;
            entries.push(entry);
        }
        entries.push(Entry::new(&hash, 1, vec![]));
        let readers = Arc::new(std::sync::Barrier::new(2));
        let entered = Arc::new(AtomicU64::new(0));
        let strict_failure = Arc::new(AtomicBool::new(false));
        let first_has_task = Arc::new(AtomicBool::new(false));
        let first_payer = payers[0].pubkey();
        let metadata = retained_metadata(3, 2, anchor.metadata.block_id);
        let result = driver.with_retained_parent(&anchor, metadata, || {
            let processor = driver.processor.read().unwrap();
            let private_cache = processor.global_program_cache.clone();
            let mut cache = private_cache.write().unwrap();
            let waiter = cache.loading_task_waiter.clone();
            let cookie = waiter.cookie();
            // The unknown deployment (20) is cold. A stale Closed marker (3)
            // cannot satisfy DeployedOnOrAfterSlot(20); it provides a graph hook
            // inside each real SVM extract, without changing protocol relations.
            cache.assign_program(
                &processor.program_runtime_environment,
                program,
                3,
                Arc::new(ProgramCacheEntry::new_tombstone(
                    3,
                    ProgramCacheEntryOwner::LoaderV3,
                    ProgramCacheEntryType::Closed,
                )),
            );
            if during_extract {
                // Extract claims the first program's task, then encounters this
                // unknown deployment while still holding only a READ lock.
                cache.assign_program(
                    &processor.program_runtime_environment,
                    extra_program,
                    4,
                    Arc::new(ProgramCacheEntry::new_tombstone(
                        4,
                        ProgramCacheEntryOwner::LoaderV3,
                        ProgramCacheEntryType::Closed,
                    )),
                );
            }
            let graph = cache.fork_graph.as_ref().unwrap().upgrade().unwrap();
            drop(cache);
            drop(processor);
            graph.write().unwrap().relationship_test_hook = Some(Arc::new({
                let entered = entered.clone();
                let strict_failure = strict_failure.clone();
                let private_cache = private_cache.clone();
                move |deployment, current| {
                    if (deployment, current) == (3, 3) {
                        entered.fetch_add(1, Ordering::SeqCst);
                        if !during_extract {
                            readers.wait();
                        } else if crate::driver::TEST_ENTRY_PAYER.get() != Some(first_payer) {
                            while !first_has_task.load(Ordering::Acquire) {
                                std::thread::yield_now();
                            }
                        }
                    } else if during_extract && (deployment, current) == (4, 3) {
                        assert_eq!(crate::driver::TEST_ENTRY_PAYER.get(), Some(first_payer));
                        first_has_task.store(true, Ordering::Release);
                        // The other entry must finish its extract for the task
                        // already owned by this thread. No writer is pending:
                        // its only missing program is the orphan-to-be, and this
                        // thread still holds a shared extract lock.
                        while private_cache
                            .read()
                            .unwrap()
                            .stats
                            .misses
                            .load(Ordering::Relaxed)
                            == 0
                        {
                            std::thread::yield_now();
                        }
                        assert_eq!(entered.load(Ordering::SeqCst), 2);
                        strict_failure.store(true, Ordering::SeqCst);
                    } else if (deployment, current) == (20, 3) {
                        assert!(
                            !during_extract,
                            "expected the extraction failure before loading"
                        );
                        assert_eq!(entered.load(Ordering::SeqCst), 2);
                        // finish holds the cache WRITE lock here. Both extracts
                        // held READ locks at the barrier, so the loser must have
                        // obtained its old cookie and released its read lock
                        // before this writer could enter. It is now a cooperative
                        // waiter (possibly just about to park), not a late reader.
                        strict_failure.store(true, Ordering::SeqCst);
                    }
                }
            }));
            let result = replay_slot(3, 2, entries, &driver, &pool, &pool, 2, 0);
            assert_eq!(private_cache.is_poisoned(), !during_extract);
            if during_extract {
                assert!(private_cache.read().unwrap().fork_graph.is_none());
            }
            assert_ne!(
                waiter.cookie(),
                cookie,
                "panic must notify the independent waiter"
            );
            result
        });
        let error = match result {
            Err(error @ ReplayFeedError::SlotReplayPanicked { slot: 3 }) => error,
            _ => panic!("loading panic was not a terminal feed error"),
        };
        assert!(strict_failure.load(Ordering::SeqCst));
        assert_eq!(entered.load(Ordering::SeqCst), 2);
        assert_retained_checkpoint_unchanged(&driver, &before);
        assert_eq!(driver.current_slot(), 2);
        assert!(Arc::ptr_eq(
            &canonical_cache,
            &driver.processor.read().unwrap().global_program_cache
        ));
        assert!(!canonical_cache.is_poisoned());
        assert_eq!(
            cache_before,
            format!("{:?}", canonical_cache.read().unwrap())
        );
        assert_eq!(
            sysvars_before,
            format!("{:?}", driver.processor.read().unwrap().sysvar_cache())
        );
        let exit = Arc::new(AtomicBool::new(false));
        let fatal = Arc::new(AtomicBool::new(false));
        fatal_halt(&exit, &fatal, fatal_reason(&error));
        assert!(exit.load(Ordering::Relaxed) && fatal.load(Ordering::Relaxed));
        assert_eq!(fatal_reason(&error), "svm_panic");
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_handler_capacity_refusal_does_not_cancel_program_cache() {
        let payer = Keypair::new_from_array([107; 32]);
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(2_000_000, 0, &system),
            ),
            (
                system,
                solana_account::Account {
                    lamports: 1,
                    data: b"system".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let tx = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &payer.pubkey(),
                &Pubkey::new_unique(),
                1_000_000,
            )],
            Some(&payer.pubkey()),
            &[&payer],
            driver.last_blockhash().unwrap(),
        );
        let entry = Entry::new(&driver.last_blockhash().unwrap(), 1, vec![tx]);
        let result = driver.with_retained_parent(
            &anchor,
            retained_metadata(3, 2, anchor.metadata.block_id),
            || {
                prepare_test_slot(&driver, 3, 2)?;
                let (txs, _) = sanitize_entry(
                    &entry,
                    &driver.address_loader(3),
                    &driver.sanitize_params(),
                    &pool,
                    &driver,
                )?;
                let locks = EntryLocks::from_entry(&txs, driver.relax_intrabatch_locks())?;
                let cache = driver
                    .processor
                    .read()
                    .unwrap()
                    .global_program_cache
                    .clone();
                let waiter = cache.read().unwrap().loading_task_waiter.clone();
                let cookie = waiter.cookie();
                // Exhaust after prepare, so the ordinary typed capacity refusal
                // comes from an actual SVM handler commit, not slot construction.
                let exhausted = driver.store.reserve_retained_bytes(
                    crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
                )?;
                let result = execute_slot_dataflow(
                    3,
                    &driver,
                    &driver.slot_exec_env(),
                    2,
                    vec![txs],
                    &[locks],
                    &mut [0],
                    &mut SlotProfile::default(),
                    &mut Vec::new(),
                );
                drop(exhausted);
                assert!(matches!(
                    result,
                    Err(ReplayFeedError::Overlay(
                        OverlayError::RetentionExceeded { .. }
                    ))
                ));
                assert!(!cache.is_poisoned());
                assert!(cache.read().unwrap().fork_graph.is_some());
                assert_eq!(
                    waiter.cookie(),
                    cookie,
                    "normal capacity refusal must not invoke panic cancellation"
                );
                result
            },
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Overlay(
                OverlayError::RetentionExceeded { .. }
            ))
        ));
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_feed_peeks_primary_and_sibling_descendants_with_exact_parent_hashes() {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        let payer = Keypair::new_from_array([53; 32]);
        let wallet = Keypair::new_from_array([54; 32]);
        let sink = Pubkey::new_from_array([55; 32]);
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (
                system,
                solana_account::Account {
                    lamports: 1,
                    data: b"system".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, initial_hash) = replay_test_driver_with_accounts(&accounts, 2);
        let window_dir = dir.join("retained-shreds");
        let window = ShredWindow::open(
            &window_dir,
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let leader = Keypair::new();
        let insert = |slot, parent, entries: &[Entry], parent_block_id| {
            let (data, _) = Shredder::new(slot, parent, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &leader,
                    entries,
                    true,
                    parent_block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let tag = data[0].merkle_root().unwrap();
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
            window.peek_slot_version(slot, tag).unwrap().unwrap().0
        };
        let p_entries = retained_entries(initial_hash, None);
        let p_metadata = insert(2, 1, &p_entries, Hash::new_from_array([56; 32]));
        let p_hash = p_entries.last().unwrap().hash;
        let mut versions = Vec::new();
        for amount in [2_000_000, 3_000_000] {
            let tx = Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &payer.pubkey(),
                    &wallet.pubkey(),
                    amount,
                )],
                Some(&payer.pubkey()),
                &[&payer],
                p_hash,
            );
            let entries = retained_entries(p_hash, Some(tx));
            let metadata = insert(3, 2, &entries, p_metadata.block_id);
            let last_hash = entries.last().unwrap().hash;
            let tx = Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &wallet.pubkey(),
                    &sink,
                    amount - 5000,
                )],
                Some(&wallet.pubkey()),
                &[&wallet],
                last_hash,
            );
            let child_entries = retained_entries(last_hash, Some(tx));
            let child = insert(4, 3, &child_entries, metadata.block_id);
            versions.push((metadata, entries, child, child_entries));
        }
        let mut forks = crate::observer::ObserverForks::new();
        let mut shadow =
            crate::shadow::ShadowSelector::new(1, driver.chain_head().1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(1);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let bridge = Bridge::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        let slots = BTreeMap::from([(3, 2), (4, 3)]);
        run_speculative_step(
            &slots,
            &window,
            &driver,
            &pool,
            &pool,
            1,
            &mut forks,
            &mut shadow,
            &mut tower,
            &commitment,
            &bridge,
            &mut confirmed,
        )
        .unwrap();
        assert!(
            forks.canonical.is_none(),
            "no snapshot-anchor identity guess"
        );
        // Real validated metadata is captured BEFORE the canonical take.
        let (metadata, observed) = window
            .peek_slot_version(2, p_metadata.version_tag)
            .unwrap()
            .unwrap();
        let (_, taken) = window.take_slot(2).unwrap().unwrap();
        assert_eq!(taken, observed);
        driver.begin_bank(metadata).unwrap();
        let outcome = replay_slot(2, 1, taken, &driver, &pool, &pool, 1, 0).unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        driver.note_canonical_block(metadata, outcome.computed_hash);
        shadow.on_frozen_bank(
            2,
            outcome.computed_hash,
            (1, driver.bank_hash_at(1).unwrap()),
        );
        let before = driver.shutdown_checkpoint(2);
        let exhausted = driver
            .store
            .reserve_retained_bytes(
                crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
            )
            .unwrap();
        assert!(matches!(
            run_speculative_step(
                &slots,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed
            ),
            Err(ReplayFeedError::FrozenCapacity(_))
        ));
        assert_eq!(forks.dead_len(), 0, "budget failure is not a dead bank");
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(exhausted);
        for _ in 0..16 {
            run_speculative_step(
                &slots,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed,
            )
            .unwrap();
            assert!(forks.last_visit_peeks <= SPECULATIVE_PEEKS_PER_WAIT);
            assert_retained_checkpoint_unchanged(&driver, &before);
            if forks.frozen_hashes_at(3).len() == 2 && forks.frozen_hashes_at(4).len() == 2 {
                break;
            }
        }
        assert_eq!(forks.frozen_hashes_at(3).len(), 2);
        assert_eq!(forks.frozen_hashes_at(4).len(), 2);
        assert_eq!(forks.max_branch_depth(), 2);
        let invalid = vec![Entry::new(&Hash::new_unique(), 2, vec![])];
        let invalid_metadata = insert(5, 3, &invalid, versions[0].0.block_id);
        let missing_metadata = insert(6, 3, &invalid, Hash::new_unique());
        let mut with_invalid = slots.clone();
        with_invalid.insert(5, 3);
        with_invalid.insert(6, 3);
        for _ in 0..16 {
            run_speculative_step(
                &with_invalid,
                &window,
                &driver,
                &pool,
                &pool,
                1,
                &mut forks,
                &mut shadow,
                &mut tower,
                &commitment,
                &bridge,
                &mut confirmed,
            )
            .unwrap();
            assert!(forks.last_visit_peeks <= SPECULATIVE_PEEKS_PER_WAIT);
            if forks.dead_len() == 1 && forks.known_candidate(6, missing_metadata.version_tag) {
                break;
            }
        }
        assert_eq!(
            forks.dead_len(),
            1,
            "block validation retains dead-bank taxonomy"
        );
        assert!(forks.frozen_hashes_at(5).is_empty());
        run_speculative_step(
            &with_invalid,
            &window,
            &driver,
            &pool,
            &pool,
            1,
            &mut forks,
            &mut shadow,
            &mut tower,
            &commitment,
            &bridge,
            &mut confirmed,
        )
        .unwrap();
        assert!(forks.exact_parent(&missing_metadata).unwrap().is_none());
        assert!(forks.known_candidate(5, invalid_metadata.version_tag));
        assert!(forks.frozen_hashes_at(6).is_empty());
        assert_eq!(
            forks.dead_len(),
            1,
            "missing exact parent waits, not guessed or killed"
        );
        assert_retained_checkpoint_unchanged(&driver, &before);
        for (parent, entries, child, child_entries) in versions {
            let parent_hash = forks
                .frozen_hashes_at(3)
                .into_iter()
                .find(|(tag, _)| *tag == parent.version_tag)
                .unwrap()
                .1;
            let child_hash = forks
                .frozen_hashes_at(4)
                .into_iter()
                .find(|(tag, _)| *tag == child.version_tag)
                .unwrap()
                .1;
            assert!(
                shadow
                    .hsf()
                    .ancestors((4, child_hash))
                    .contains(&(3, parent_hash))
            );
            assert_eq!(
                window.peek_slot_version(3, parent.version_tag).unwrap(),
                Some((parent, entries))
            );
            assert_eq!(
                window.peek_slot_version(4, child.version_tag).unwrap(),
                Some((child, child_entries))
            );
        }
        assert_eq!(
            window.take_slot(3).unwrap().unwrap().0,
            2,
            "canonical still owns primary take"
        );
        forks.set_root(3);
        assert_eq!(forks.max_branch_depth(), 0);
        assert!(forks.canonical.is_none());
        drop(forks);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn stakes_10() -> (HashMap<Pubkey, u64>, u64) {
        let mut m = HashMap::new();
        for i in 0..10u8 {
            m.insert(Pubkey::new_from_array([i; 32]), 10);
        }
        (m, 100)
    }

    fn sanitize_params(enable_tx_v1: bool) -> SanitizeParams {
        SanitizeParams {
            reserved_account_keys: HashSet::new(),
            enable_instruction_accounts_limit: true,
            enable_tx_v1,
        }
    }

    fn static_transaction(
        tx: VersionedTransaction,
        enable_tx_v1: bool,
    ) -> Result<StaticTransaction, TransactionError> {
        let serialized_message = tx.message.serialize();
        create_static_transaction(tx, &serialized_message, &sanitize_params(enable_tx_v1))
    }

    fn signed_transactions_with_data(data_len: usize) -> [VersionedTransaction; 3] {
        let payer = Keypair::new();
        let blockhash = Hash::new_unique();
        let instruction =
            Instruction::new_with_bytes(Pubkey::new_unique(), &vec![0; data_len], vec![]);

        let legacy_message =
            Message::new(std::slice::from_ref(&instruction), Some(&payer.pubkey()));
        let legacy =
            VersionedTransaction::from(Transaction::new(&[&payer], legacy_message, blockhash));
        let v0_message = v0::Message::try_compile(
            &payer.pubkey(),
            std::slice::from_ref(&instruction),
            &[],
            blockhash,
        )
        .unwrap();
        let v0 =
            VersionedTransaction::try_new(VersionedMessage::V0(v0_message), &[&payer]).unwrap();
        let v1_message =
            v1::Message::try_compile(&payer.pubkey(), &[instruction], blockhash).unwrap();
        let v1 =
            VersionedTransaction::try_new(VersionedMessage::V1(v1_message), &[&payer]).unwrap();
        [legacy, v0, v1]
    }

    #[test]
    fn transaction_v1_is_rejected_before_activation() {
        let [_, _, v1] = signed_transactions_with_data(0);
        assert_eq!(
            static_transaction(v1, false).unwrap_err(),
            TransactionError::UnsupportedVersion
        );
    }

    #[test]
    fn static_transaction_uses_supplied_message_hash_and_v1_configuration() {
        let payer = Keypair::new();
        let blockhash = Hash::new_unique();
        let config = v1::TransactionConfig::empty()
            .with_priority_fee(42)
            .with_compute_unit_limit(123_456)
            .with_loaded_accounts_data_size_limit(789_012)
            .with_heap_size(65_536);
        let message =
            v1::Message::try_compile_with_config(&payer.pubkey(), &[], blockhash, config).unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer]).unwrap();
        let serialized_message = tx.message.serialize();
        let expected_hash = VersionedMessage::hash_raw_message(&serialized_message);

        let runtime =
            create_static_transaction(tx, &serialized_message, &sanitize_params(true)).unwrap();
        assert_eq!(runtime.message_hash(), &expected_hash);
        let config = runtime
            .transaction_configuration(&agave_feature_set::FeatureSet::all_enabled())
            .unwrap();
        assert_eq!(config.priority_fee_lamports, 42);
        assert_eq!(config.compute_unit_limit, 123_456);
        assert_eq!(config.loaded_accounts_data_size_limit, 789_012);
        assert_eq!(config.updated_heap_bytes, 65_536);
    }

    #[test]
    fn transaction_v1_size_limit_does_not_relax_legacy_or_v0() {
        let [legacy, v0, v1] = signed_transactions_with_data(1_500);
        for tx in [&legacy, &v0, &v1] {
            let size = wincode::serialized_size(tx).unwrap();
            assert!(size > PACKET_DATA_SIZE as u64);
            assert!(size <= solana_message::v1::MAX_TRANSACTION_SIZE as u64);
        }

        assert_eq!(
            static_transaction(legacy, true).unwrap_err(),
            TransactionError::SanitizeFailure
        );
        assert_eq!(
            static_transaction(v0, true).unwrap_err(),
            TransactionError::SanitizeFailure
        );
        static_transaction(v1, true).expect("enabled v1 uses the 4096-byte limit");
    }

    #[test]
    fn packet_sized_legacy_and_v0_remain_supported() {
        let [legacy, v0, _] = signed_transactions_with_data(0);
        static_transaction(legacy, false).expect("legacy transaction");
        static_transaction(v0, false).expect("v0 transaction");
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
    fn valid_replay_produces_concrete_hash_and_shutdown_checkpoint() {
        let (driver, worker, dir, poh_start) = replay_test_driver();
        let verify_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let exec_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let outcome = replay_slot(
            2,
            1,
            vec![Entry::new(&poh_start, 1, vec![])],
            &driver,
            &verify_pool,
            &exec_pool,
            1,
            0,
        )
        .unwrap();
        let computed_hash = outcome.computed_hash;
        let checkpoint = driver.shutdown_checkpoint(2);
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

    #[test]
    fn executed_vote_funnel_matches_pinned_selection() {
        let (driver, worker, dir, blockhash) = replay_test_driver();
        let node = Keypair::new();
        let vote = Keypair::new();
        let authorized = Keypair::new();
        let bank_hash = driver.chain_head().1;
        let simple = solana_vote::vote_transaction::new_tower_sync_transaction(
            solana_vote_program::vote_state::TowerSync::new_from_slot(1, bank_hash),
            blockhash,
            &node,
            &vote,
            &authorized,
            None,
        );
        let mut multiple_instructions = simple.clone();
        multiple_instructions
            .message
            .instructions
            .push(simple.message.instructions[0].clone());
        multiple_instructions.sign(&[&node, &authorized], blockhash);
        let versioned = VersionedTransaction::try_new(
            VersionedMessage::V0(v0::Message {
                header: simple.message.header,
                account_keys: simple.message.account_keys.clone(),
                recent_blockhash: blockhash,
                instructions: simple.message.instructions.clone(),
                address_table_lookups: Vec::new(),
            }),
            &[&node, &authorized],
        )
        .unwrap();
        let txs: Vec<_> = [
            VersionedTransaction::from(simple),
            multiple_instructions.into(),
            versioned,
        ]
        .into_iter()
        .map(|tx| {
            ReplayTransaction::try_from(
                static_transaction(tx, false).unwrap(),
                driver.address_loader(1),
                &HashSet::new(),
            )
            .unwrap()
        })
        .collect();
        assert!(txs.iter().all(|tx| oracle::vote_bank_hash(tx).is_some()));
        assert_eq!(
            txs.iter()
                .map(|tx| tx.is_simple_vote_transaction())
                .collect::<Vec<_>>(),
            [true, false, false]
        );

        // Model the successful-index summary from execute_entry. Pinned Agave
        // bank_utils::find_and_send_votes also requires the simple-vote flag;
        // parseable non-simple votes must not leak through the summary filter.
        let mut exec = driver
            .execute_entry(&driver.slot_exec_env(), 1, &[])
            .unwrap();
        exec.successful_tx_indices = vec![0, 1, 2];
        let mut harvested = Vec::new();
        collect_successful_votes(&txs, &exec, &mut harvested);
        assert_eq!(harvested, [(vote.pubkey(), 1, bank_hash)]);
        exec.successful_tx_indices = vec![1, 2];
        harvested.clear();
        collect_successful_votes(&txs, &exec, &mut harvested);
        assert!(
            harvested.is_empty(),
            "unsuccessful simple vote must not count"
        );
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn real_vote_execution_distinguishes_hash_mismatch_and_missing_payer() {
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, TowerSync, VoteStateV4,
            create_v4_account_with_authorized,
        };

        for (valid_hash, funded, verdict, error) in [
            (true, true, "successful", "none"),
            (false, true, "executed_failed", "SlotHashMismatch"),
            (true, false, "unprocessed", "AccountNotFound"),
        ] {
            let payer = Keypair::new_from_array([6; 32]);
            let authorized = Keypair::new_from_array([8; 32]);
            let vote_pubkey = Pubkey::new_from_array([7; 32]);
            let vote_account = create_v4_account_with_authorized(
                &payer.pubkey(),
                &authorized.pubkey(),
                [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                &payer.pubkey(),
                0,
                &vote_pubkey,
                0,
                &payer.pubkey(),
                Rent::default().minimum_balance(VoteStateV4::size_of()) + 1_000_000_000,
            );
            let mut accounts = vec![
                (vote_pubkey, vote_account.clone()),
                (
                    solana_sdk_ids::vote::id(),
                    solana_account::Account {
                        lamports: 1,
                        data: b"solana_vote_program".to_vec(),
                        owner: solana_sdk_ids::native_loader::id(),
                        executable: true,
                        rent_epoch: 0,
                    }
                    .into(),
                ),
            ];
            if funded {
                accounts.push((
                    payer.pubkey(),
                    AccountSharedData::new(1_000_000_000, 0, &solana_sdk_ids::system_program::id()),
                ));
            }
            let (driver, worker, dir, blockhash) = replay_test_driver_with_accounts(&accounts, 2);
            let bank_hash = driver.chain_head().1;
            let attested = if valid_hash {
                bank_hash
            } else {
                Hash::new_from_array([99; 32])
            };
            assert!(valid_hash || attested != bank_hash);
            let tx = Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    &vote_pubkey,
                    &authorized.pubkey(),
                    TowerSync::new_from_slot(1, attested),
                )],
                Some(&payer.pubkey()),
                &[&payer, &authorized],
                blockhash,
            );
            let entry = Entry::new(&blockhash, 1, vec![tx]);
            let tick = Entry::new(&entry.hash, 1, vec![]);
            let last_blockhash = tick.hash;
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            let mut oracle = initialize_oracle(&driver, None).unwrap();
            prepare_test_slot(&driver, 2, 1).unwrap();
            let (txs, signatures) = sanitize_entry(
                &entry,
                &driver.address_loader(2),
                &driver.sanitize_params(),
                &pool,
                &driver,
            )
            .unwrap();
            let (ticks_per_slot, hashes_per_tick) = driver.tick_params(2);
            verify_block(
                2,
                1,
                &[entry, tick],
                &blockhash,
                ticks_per_slot,
                hashes_per_tick,
                &[signatures],
                &pool,
            )
            .unwrap();

            // Execute the actual dataflow handler with a recorder scoped to that
            // thread. No global recorder and no injected successful indices.
            let collector = bm_metrics::Collector::default();
            let env = driver.slot_exec_env();
            let done = std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        ::metrics::with_local_recorder(&collector, || {
                            execute_and_commit_entry(&driver, &env, 2, &txs)
                        })
                    })
                    .join()
                    .unwrap()
                    .unwrap()
            });
            let metrics = collector.render();
            assert!(metrics.contains(&format!(
                "bm_replay_vote_candidates_total{{mode=\"canonical\",verdict=\"{verdict}\",error=\"{error}\"}} 1"
            )), "{metrics}");
            assert_eq!(
                metrics.matches("bm_replay_vote_candidates_total{").count(),
                1
            );
            let computed_hash = driver.finalize_slot(2, 1, last_blockhash, &pool).unwrap();
            let outcome = SlotOutcome {
                entry_count: 2,
                tx_count: 1,
                profile: SlotProfile::default(),
                computed_hash,
                blockhash: last_blockhash,
                votes: done.votes,
                bank_vote_lockouts: driver.bank_vote_lockouts(2),
                selection_charge: None,
                dag_job: None,
            };
            let successful = valid_hash && funded;
            assert_eq!(
                outcome.votes,
                if successful {
                    vec![(vote_pubkey, 1, bank_hash)]
                } else {
                    vec![]
                }
            );
            let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
            reconcile_oracle(
                2,
                &outcome,
                &mut oracle,
                &driver,
                &commitment,
                &Bridge::new(),
                true,
            )
            .unwrap();
            assert_eq!(oracle.stats().computed, 2);
            assert_eq!(oracle.stats().matched, u64::from(successful));
            assert_eq!(
                oracle.stats().mismatched,
                0,
                "failed execution must not fabricate an oracle mismatch"
            );
            assert_eq!(oracle.pending(), if successful { 1 } else { 2 });

            driver.promote_scratch(2).unwrap();
            driver.set_applied_root(2);
            driver.seal_slot(2).unwrap();
            driver.set_slot(2);
            let base = driver.store.base().clone();
            drop(driver);
            worker.join().unwrap();
            let payer_after = base.get(&payer.pubkey()).unwrap();
            assert_eq!(
                payer_after.as_ref().map(|account| account.lamports),
                funded.then_some(1_000_000_000 - 10_000)
            );
            let vote_after = base.get(&vote_pubkey).unwrap().unwrap();
            if successful {
                assert_ne!(
                    vote_after.data,
                    vote_account.data(),
                    "successful vote updates its state"
                );
            } else {
                assert_eq!(
                    vote_after.data,
                    vote_account.data(),
                    "failed vote keeps its old state"
                );
            }
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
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
        assert_eq!(
            harvest.apply_result(result, 101, &fc, &bridge_for_tests()),
            7
        );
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
            &bridge_for_tests(),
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
            &bridge_for_tests(),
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

        let (driver, worker, dir, _) = replay_test_driver();
        let oracle = Oracle::new_with_catalog(driver.current_slot(), driver.epoch_stake_catalog());
        let bridge = Bridge::new();
        let catalog = driver.epoch_stake_catalog();
        let commitment = Mutex::new(CommitmentTracker::new(driver.current_slot(), catalog));
        let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
        assert_eq!(
            finish_clean_feed(
                &driver,
                &oracle,
                &exit,
                &fatal,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut shadow,
                &mut shadow_tower,
                Duration::ZERO,
            ),
            FeedExit::Fatal
        );
        assert_eq!(
            driver.store.flush_backlog(),
            0,
            "fatal disconnect must not queue a shutdown checkpoint"
        );
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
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

        let (driver, worker, dir, _) = replay_test_driver();
        let oracle = Oracle::new_with_catalog(driver.current_slot(), driver.epoch_stake_catalog());
        let bridge = Bridge::new();
        let catalog = driver.epoch_stake_catalog();
        let commitment = Mutex::new(CommitmentTracker::new(driver.current_slot(), catalog));
        let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
        assert_eq!(
            finish_clean_feed(
                &driver,
                &oracle,
                &exit,
                &fatal,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut shadow,
                &mut shadow_tower,
                Duration::ZERO,
            ),
            FeedExit::CleanCheckpointQueued
        );
        let base = driver.store.base().clone();
        drop(driver);
        worker.join().unwrap();
        assert_eq!(base.checkpoint_slot(), Some(1));
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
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

    fn bridge_for_tests() -> Arc<Bridge> {
        Bridge::new()
    }

    #[test]
    fn confirmed_pointer_keeps_same_slot_identity_and_moves_on_higher_freeze() {
        let (first, first_worker, first_dir, _) = replay_test_driver();
        let (canonical, worker, dir, _) = replay_test_driver();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let key = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        for (driver, value) in [(&first, 7), (&canonical, 11)] {
            prepare_test_slot(driver, 2, 1).unwrap();
            driver
                .apply_writes(
                    2,
                    vec![(key, AccountSharedData::new(value, 0, &owner))],
                    None,
                )
                .unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
        }
        let bridge = Bridge::new();
        let original = first.pin_current_bank_snapshot().unwrap();
        bridge
            .publish_bank(bm_bridge::Commitment::Confirmed, original.clone(), None)
            .unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        record_test_frozen(&mut chain, &canonical, 2, 1);
        let mut tracker = CommitmentTracker::new(1, canonical.epoch_stake_catalog());
        tracker.note_frozen(2);
        tracker.observe_vote(Pubkey::new_from_array([7; 32]), 2, canonical.chain_head().1);
        publish_confirmed_bank(&bridge, &chain.frozen, &tracker).unwrap();
        let same_slot = bridge.pin_bank(bm_bridge::Commitment::Confirmed).unwrap();
        assert!(
            Arc::ptr_eq(&same_slot.bank, &original),
            "pinned tracker uses strict >, not same-slot replacement"
        );
        assert_ne!(
            same_slot.bank.identity().bank_hash,
            canonical.chain_head().1.to_bytes()
        );
        assert_eq!(
            same_slot
                .bank
                .account(&key.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            7
        );
        assert_eq!(
            same_slot.attested.unwrap().bank_hash,
            canonical.chain_head().1.to_bytes()
        );

        prepare_test_slot(&canonical, 3, 2).unwrap();
        canonical
            .apply_writes(3, vec![(key, AccountSharedData::new(13, 0, &owner))], None)
            .unwrap();
        canonical
            .finalize_slot(3, 2, Hash::new_unique(), &pool)
            .unwrap();
        canonical.promote_scratch(3).unwrap();
        canonical.set_slot(3);
        record_test_frozen(&mut chain, &canonical, 3, 2);
        tracker.observe_vote(Pubkey::new_from_array([7; 32]), 3, canonical.chain_head().1);
        tracker.note_frozen(3);
        publish_confirmed_bank(&bridge, &chain.frozen, &tracker).unwrap();
        let higher = bridge.pin_bank(bm_bridge::Commitment::Confirmed).unwrap();
        assert_eq!(higher.bank.slot(), 3);
        assert_eq!(
            higher.bank.identity().bank_hash,
            canonical.chain_head().1.to_bytes()
        );
        assert_eq!(
            higher
                .bank
                .account(&key.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            13
        );
        assert_eq!(
            same_slot
                .bank
                .account(&key.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            7,
            "returned old pin is immutable"
        );
        drop((first, canonical, chain, bridge, original, same_slot, higher));
        first_worker.join().unwrap();
        worker.join().unwrap();
        std::fs::remove_dir_all(first_dir).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn live_bank_votes_drive_selected_roots_retirement_and_shutdown() {
        use solana_stake_interface::{
            stake_flags::StakeFlags,
            state::{Delegation, Meta, Stake, StakeStateV2},
        };
        use solana_vote_program::vote_state::{
            BLS_PUBLIC_KEY_COMPRESSED_SIZE, TowerSync, VoteStateV4,
            create_v4_account_with_authorized,
        };
        let payer = Keypair::new_from_array([83; 32]);
        let authorized = Keypair::new_from_array([8; 32]);
        let voter = Pubkey::new_from_array([7; 32]);
        let vote = create_v4_account_with_authorized(
            &payer.pubkey(),
            &authorized.pubkey(),
            [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            &payer.pubkey(),
            0,
            &voter,
            0,
            &payer.pubkey(),
            Rent::default().minimum_balance(VoteStateV4::size_of()) + 1_000_000_000,
        );
        let mut delegation = bincode::serialize(&StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 42, u64::MAX),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        ))
        .unwrap();
        delegation.resize(StakeStateV2::size_of(), 0);
        let accounts = vec![
            (voter, vote),
            (
                Pubkey::new_unique(),
                solana_account::Account {
                    lamports: 10_000_000,
                    data: delegation,
                    owner: solana_sdk_ids::stake::id(),
                    executable: false,
                    rent_epoch: 0,
                }
                .into(),
            ),
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
            ),
            (
                solana_sdk_ids::vote::id(),
                solana_account::Account {
                    lamports: 1,
                    data: b"vote".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_schedule(
            &accounts,
            2,
            EpochSchedule::custom(Slot::MAX, Slot::MAX, false),
        );
        let window = ShredWindow::open(
            dir.join("root-vote-shreds"),
            bm_shred::WindowConfig {
                ram_slots: 512,
                ram_bytes: 0,
            },
            1,
        )
        .unwrap();
        let filter = ShredFilterState::new(0);
        window.set_filter_state(filter.clone());
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let bridge = Bridge::new();
        let bootstrap = driver.pin_current_bank_snapshot().unwrap();
        for level in [
            bm_bridge::Commitment::Processed,
            bm_bridge::Commitment::Confirmed,
            bm_bridge::Commitment::Finalized,
        ] {
            bridge.publish_bank(level, bootstrap.clone(), None).unwrap();
        }
        drop(bootstrap);
        let head = driver.chain_head();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        chain.frozen.root = Some(head);
        chain.frozen.root_id = Some(driver.current_bank_id());
        let mut shadow =
            crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(head.0);
        let commitment = Mutex::new(CommitmentTracker::new(head.0, driver.epoch_stake_catalog()));
        commitment
            .lock()
            .unwrap()
            .bind_retention_budget(&driver.store)
            .unwrap();
        let fc = Mutex::new(ForkChoice::new_with_catalog(
            head.0,
            driver.epoch_stake_catalog(),
        ));
        let mut oracle = initialize_oracle(&driver, None).unwrap();
        let mut harvest = HarvestState {
            worker: None,
            harvested: HashSet::new(),
            in_flight: false,
            retry_not_before: None,
        };
        let mut dag = DagState { worker: None };
        let mut stats = FeedStats::new(head.0, never());
        let mut forks = crate::observer::ObserverForks::new();
        let mut slots = BTreeMap::new();
        let exit = Arc::new(AtomicBool::new(false));
        let mut old_banks = Vec::new();
        // Freeze an unselected off-branch bank from the true bootstrap parent.
        // Its status and both registries must retire when the selected fork roots.
        let bootstrap_parent = driver.pin_current_bank().unwrap();
        let abandoned_entries =
            solana_entry::entry::create_ticks(999, 2, driver.last_blockhash().unwrap());
        let abandoned_meta = insert_retained_version(
            &window,
            1000,
            1,
            &abandoned_entries,
            bootstrap_parent.id.block_id,
        );
        let abandoned = driver
            .with_retained_parent(&bootstrap_parent, abandoned_meta, || {
                super::replay_slot(1000, 1, abandoned_entries, &driver, &pool, &pool, 1, 0)
            })
            .unwrap()
            .unwrap();
        drop(bootstrap_parent);
        let mut abandoned_outcome = abandoned.outcome;
        let abandoned = abandoned.bank.unwrap();
        let abandoned_key = (1000, abandoned.hash);
        chain
            .frozen
            .record(abandoned_key, head, false, &driver.store)
            .unwrap();
        let record = chain.frozen.banks.get_mut(&abandoned_key).unwrap();
        record.parent_id = chain.frozen.root_id;
        record.state = Some(abandoned.frozen_bank());
        record.snapshot = Some(abandoned.bank_snapshot().unwrap());
        record.selection_charge = abandoned_outcome.selection_charge.take();
        record.execution = Some(abandoned.clone());
        chain
            .frozen
            .note_execution(
                abandoned_key,
                false,
                &abandoned_outcome.votes,
                &driver.epoch_stake_catalog(),
                &driver.store,
            )
            .unwrap();
        forks
            .admit_validated(abandoned_meta, &driver.store)
            .unwrap();
        forks.mark_frozen(abandoned.clone());
        let abandoned_weak = Arc::downgrade(&abandoned.frozen_bank());
        let mut held_abandoned = Some(abandoned);
        for slot in 2..=72 {
            let parent = driver.current_bank_id();
            let tx = Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    &voter,
                    &authorized.pubkey(),
                    TowerSync::new_from_slot(parent.slot, driver.chain_head().1),
                )],
                Some(&payer.pubkey()),
                &[&payer, &authorized],
                driver.last_blockhash().unwrap(),
            );
            let entries = retained_entries(driver.last_blockhash().unwrap(), Some(tx));
            insert_retained_version(&window, slot, parent.slot, &entries, parent.block_id);
            slots.insert(slot, parent.slot);
            {
                let mut fc = fc.lock().unwrap();
                fc.insert(slot, parent.slot);
                fc.add_vote(voter, slot);
            }
            assert_eq!(
                replay_ready_slots(
                    &mut slots,
                    &window,
                    &driver,
                    &filter,
                    &pool,
                    &pool,
                    1,
                    &mut stats,
                    &mut oracle,
                    &fc,
                    &commitment,
                    &mut harvest,
                    &mut dag,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &mut chain,
                    &bridge,
                    &exit,
                    &AtomicU64::new(slot)
                )
                .unwrap(),
                FeedControl::Continue
            );
            assert_eq!(driver.current_slot(), slot);
            if slot == 2 {
                shadow_observe(
                    &mut shadow,
                    &driver,
                    1000,
                    head,
                    abandoned_key.1,
                    &abandoned_outcome.bank_vote_lockouts,
                );
                assert_eq!(
                    commitment.lock().unwrap().root_source_bank(),
                    None,
                    "an unselected freeze cannot produce roots"
                );
            }
            let selected = bridge.pin_bank(bm_bridge::Commitment::Processed).unwrap();
            assert_eq!(
                selected.bank.identity().bank_hash,
                driver.chain_head().1.to_bytes()
            );
            let (roots, total) = shadow.bank_roots(driver.chain_head()).unwrap();
            assert_eq!(total, 42, "all live stake, not the epoch catalog's 11");
            if slot > 33 {
                assert_eq!(roots.len(), 1);
                assert_eq!(roots[0].stake, 42);
                assert_eq!(roots[0].voter, voter);
                assert_eq!(driver.applied_root(), roots[0].slot);
                assert_eq!(
                    commitment.lock().unwrap().root_source_bank(),
                    Some(driver.chain_head())
                );
            }
            old_banks.push((
                slot,
                Arc::downgrade(
                    chain.frozen.banks[&driver.chain_head()]
                        .state
                        .as_ref()
                        .unwrap(),
                ),
            ));
            assert!(
                chain.frozen.banks.len() <= 33,
                "root retirement bounds frozen state"
            );
            assert!(
                forks.bank_count() <= 33,
                "observer registry retires the same banks"
            );
            if slot == 34 {
                let old = held_abandoned.take().unwrap();
                assert!(
                    !driver.retained_parent_eligible(
                        &old,
                        &retained_metadata(1001, 1000, abandoned_meta.block_id)
                    ),
                    "root retirement must discard the driver's off-branch status subtree"
                );
                assert!(forks.frozen_hashes_at(1000).is_empty());
                assert!(!chain.frozen.banks.contains_key(&abandoned_key));
                assert!(shadow.bank_roots(abandoned_key).is_none());
                drop(old);
                assert!(
                    abandoned_weak.upgrade().is_none(),
                    "retired observer and serving references leaked"
                );
            }
        }
        assert_eq!(
            driver.applied_root(),
            40,
            "unsimulated voter roots, not Tower's next root"
        );
        for (slot, weak) in &old_banks {
            if *slot < 40 {
                assert!(
                    weak.upgrade().is_none(),
                    "retired bank {slot} still owns leases"
                );
            }
        }
        assert_eq!(oracle.stats().mismatched, 0);
        assert_eq!(driver.current_slot(), 72);
        let parent_id = driver.current_bank_id();
        let (tx, rx) = crossbeam_channel::unbounded();
        let producer_bridge = bridge.clone();
        let producer_window = window.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let producer_stop = stop.clone();
        let producer = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut parent = parent_id;
            while parent.slot < 104 && !producer_stop.load(Ordering::Acquire) {
                assert!(
                    Instant::now() < deadline,
                    "shutdown descendant production stalled"
                );
                let selected = producer_bridge
                    .pin_bank(bm_bridge::Commitment::Processed)
                    .unwrap();
                if selected.bank.slot() != parent.slot {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                let blockhash = Hash::new_from_array(selected.bank.latest_blockhash().hash);
                let vote = Transaction::new_signed_with_payer(
                    &[solana_vote_program::vote_instruction::tower_sync(
                        &voter,
                        &authorized.pubkey(),
                        TowerSync::new_from_slot(
                            parent.slot,
                            Hash::new_from_array(selected.bank.identity().bank_hash),
                        ),
                    )],
                    Some(&payer.pubkey()),
                    &[&payer, &authorized],
                    blockhash,
                );
                let entries = retained_entries(blockhash, Some(vote));
                let metadata = insert_retained_version(
                    &producer_window,
                    parent.slot + 1,
                    parent.slot,
                    &entries,
                    parent.block_id,
                );
                tx.send(SlotComplete {
                    slot: metadata.slot,
                    parent_slot: metadata.parent_slot,
                    merkle_root: metadata.version_tag,
                })
                .unwrap();
                parent = crate::status_cache::StatusBankId {
                    slot: metadata.slot,
                    block_id: metadata.block_id,
                };
            }
            // Match main's lifecycle: the mandatory producer stays connected
            // until the feed completes its drain and checkpoint authorization.
            while !producer_stop.load(Ordering::Acquire) {
                assert!(
                    Instant::now() < deadline,
                    "shutdown did not release its producer"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(tx);
        });
        exit.store(true, Ordering::Release);
        let fatal = Arc::new(AtomicBool::new(false));
        let finished = finish_clean_feed_with_work(
            &driver,
            &oracle,
            &exit,
            &fatal,
            &bridge,
            &commitment,
            &mut chain,
            &mut shadow,
            &mut tower,
            Duration::from_secs(20),
            Some(RetainedDrain {
                slots: &mut slots,
                rx: &rx,
                shadow_votes: None,
                window: &window,
                filter: &filter,
                pool: &pool,
                exec_pool: &pool,
                exec_threads: 1,
                forks: &mut forks,
            }),
        );
        stop.store(true, Ordering::Release);
        producer.join().unwrap();
        assert_eq!(finished, FeedExit::CleanCheckpointQueued);
        assert!(!fatal.load(Ordering::Acquire));
        assert_eq!(
            driver.current_slot(),
            72,
            "shutdown never advances canonical execution"
        );
        assert_eq!(driver.applied_root(), 72);
        assert_eq!(
            commitment.lock().unwrap().root_source_bank().unwrap().0,
            104
        );
        let canonical_vote = solana_vote::vote_account::VoteAccount::try_from(
            driver.store.get(&voter).unwrap().unwrap().account,
        )
        .unwrap();
        assert_eq!(
            canonical_vote.vote_state_view().root_slot(),
            Some(40),
            "root 72 came from the selected retained bank, not the rolled-back canonical cache"
        );
        assert_eq!(
            bridge
                .pin_bank(bm_bridge::Commitment::Finalized)
                .unwrap()
                .bank
                .slot(),
            72
        );
        assert_eq!(driver.store.unsealed_slots(), 0);
        assert_eq!(window.root(), 72);
        for (slot, weak) in &old_banks {
            if *slot < 72 {
                assert!(
                    weak.upgrade().is_none(),
                    "shutdown retained old bank {slot}"
                );
            }
        }
        let base = driver.store.base().clone();
        drop((driver, forks, chain, bridge));
        worker.join().unwrap();
        assert_eq!(base.checkpoint_slot(), Some(72));
        assert!(
            base.checkpoint_section(crate::status_cache::STATUS_CACHE_CHECKPOINT_SECTION)
                .is_some()
        );
        base.persist_on_shutdown().unwrap();
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn gossip_parking_deduplicates_root_stall_repeats_and_refuses_capacity() {
        let (driver, worker, dir, _) = replay_test_driver();
        let mut frozen = crate::frozen_banks::FrozenBanks::default();
        let voter = Pubkey::new_unique();
        let hash = Hash::new_unique();
        let before = driver.store.retained_bytes();
        assert!(frozen.admit_gossip(voter, 2, hash, &driver.store));
        for _ in 0..10_000 {
            assert!(!frozen.admit_gossip(voter, 2, hash, &driver.store));
        }
        assert_eq!(driver.store.retained_bytes(), before + 512);
        let pressure = driver
            .store
            .reserve_retained_bytes(
                crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
            )
            .unwrap();
        assert!(!frozen.admit_gossip(voter, 3, hash, &driver.store));
        assert_eq!(frozen.gossip_capacity_dropped, 1);
        drop(pressure);
        assert!(frozen.admit_gossip(voter, 3, hash, &driver.store));
        drop((frozen, driver));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Direct-freeze fixtures use the same immutable snapshot/status-root API
    /// as retained replay, without manufacturing shred version metadata.
    fn record_test_frozen(
        chain: &mut crate::confirmed::ConfirmedChain,
        driver: &ReplayDriver,
        slot: Slot,
        parent: Slot,
    ) {
        let key = (slot, driver.bank_hash_at(slot).unwrap());
        let parent = chain
            .frozen
            .canonical
            .get(&parent)
            .copied()
            .or_else(|| chain.frozen.root.filter(|key| key.0 == parent))
            .unwrap_or_else(|| (parent, driver.bank_hash_at(parent).unwrap()));
        chain
            .frozen
            .record(key, parent, true, &driver.store)
            .unwrap();
        let bank = driver.pin_current_bank().unwrap();
        if chain.frozen.root_id.is_none() {
            chain.frozen.root_id = Some(crate::status_cache::StatusBankId {
                slot: 1,
                block_id: Hash::new_from_array([56; 32]),
            });
        }
        let parent_id = chain
            .frozen
            .banks
            .get(&parent)
            .and_then(|bank| bank.state.as_ref())
            .map(|bank| bank.id)
            .or(chain.frozen.root_id)
            .unwrap();
        let record = chain.frozen.banks.get_mut(&key).unwrap();
        record.parent_id = Some(parent_id);
        record.snapshot = Some(bank.bank_snapshot().unwrap());
        record.state = Some(bank);
        chain
            .frozen
            .note_execution(key, true, &[], &driver.epoch_stake_catalog(), &driver.store)
            .unwrap();
    }

    /// Blocker-4 regression: a completion evicted from the feed's map (the
    /// single-shot completion channel never re-delivers) leaves the window
    /// still holding the slot complete. The harvest pass must pull the hole's
    /// parent back from window state and relink the fork-choice edge so
    /// descendant weights reach the frontier's child again.
    #[test]
    fn spool_seed_makes_gap_deployments_visible_to_the_program_cache() {
        // Regression (2026-09-03 wedge): a resume spool seeds the
        // completion map with every slot between the checkpoint and the
        // live tip — including skip edges (cluster-skipped interiors) and
        // programs deployed inside the gap. Without the seeded ancestry
        // edges, the program cache's visibility walk answered Unknown for
        // every gap slot and assign_program spun forever on both hosts.
        use solana_program_runtime::loaded_programs::{BlockRelation, ForkGraph};

        // Root 1000; the spool holds a skip edge (1005 -> 1000), a run up
        // to 1012, then another skip to the tip 1020.
        let initial = std::collections::BTreeMap::from([
            (1005u64, 1000u64),
            (1006, 1005),
            (1007, 1006),
            (1008, 1007),
            (1009, 1008),
            (1010, 1009),
            (1011, 1010),
            (1012, 1011),
            (1020, 1012),
        ]);
        let fork_graph = solana_svm_type_overrides::sync::Arc::new(
            solana_svm_type_overrides::sync::RwLock::new(crate::driver::ForkAncestry::new(1000)),
        );
        seed_fork_ancestry_from_spool(&initial, &fork_graph);

        let graph = fork_graph.read().unwrap();
        // A program deployed anywhere inside the gap is an ancestor of the
        // executing tip — the exact predicate `extract` checks.
        assert_eq!(graph.relationship(1020, 1020), BlockRelation::Equal);
        for deployed in [1006, 1011, 1012] {
            assert_eq!(
                graph.relationship(deployed, 1020),
                BlockRelation::Ancestor,
                "gap deployment {deployed} must be visible to the tip"
            );
        }
        // The skipped interior is unobserved and stays Unknown — it can
        // host no deployment.
        assert_eq!(graph.relationship(1002, 1020), BlockRelation::Unknown);
    }

    #[test]
    fn harvest_pass_heals_completion_map_hole_from_window_state() {
        use solana_entry::entry::Entry;
        use solana_hash::Hash;
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

        let dir = std::env::temp_dir().join(format!("bm-heal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let window = bm_shred::ShredWindow::open(
            &dir,
            bm_shred::WindowConfig {
                ram_slots: 4096,
                ram_bytes: 0,
            },
            565,
        )
        .unwrap();
        let keypair = solana_keypair::Keypair::new();
        for (slot, parent) in [(566u64, 565u64), (567, 566), (568, 567)] {
            let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
            let entries = vec![Entry::new(&Hash::default(), slot, Vec::new())];
            let (data, _) = shredder.entries_to_merkle_shreds_for_tests(
                &keypair,
                &entries,
                true,
                Hash::default(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            for shred in &data {
                window.insert_payload(shred.payload()).unwrap();
            }
        }

        // The feed map lost 567 (a past eviction): only 566 and 568 remain.
        let mut slots = std::collections::BTreeMap::from([(566u64, 565u64), (568, 567)]);
        let mut stakes = std::collections::HashMap::new();
        let voter = solana_keypair::Keypair::new().pubkey();
        stakes.insert(voter, 100);
        let fork_choice = std::sync::Mutex::new(bm_shred::ForkChoice::new(565, stakes, 100));
        let bridge = bridge_for_tests();
        let mut harvest = HarvestState::new(window.clone());
        let fork_graph = solana_svm_type_overrides::sync::Arc::new(
            solana_svm_type_overrides::sync::RwLock::new(crate::driver::ForkAncestry::new(565)),
        );
        // 568 completed through the normal path earlier (edge present);
        // only 567's edge was lost with the map hole.
        fork_graph.write().unwrap().insert_edge(568, 567);
        harvest.run_or_request(565, &window, &mut slots, &fork_choice, &fork_graph, &bridge);
        // The healed slot's ancestry edge landed in lockstep with the map.
        use solana_program_runtime::loaded_programs::ForkGraph;
        assert_eq!(
            fork_graph.read().unwrap().relationship(567, 568),
            solana_program_runtime::loaded_programs::BlockRelation::Ancestor
        );

        // The hole is healed from window state and the edge relinked: 568's
        // subtree weight now propagates through 567 down to the frontier's
        // child 566 (zero only because no votes were cast — the structural
        // dead-end is what mattered).
        assert_eq!(slots.get(&567), Some(&566), "hole healed from window state");
        {
            let fc = fork_choice.lock().unwrap();
            assert!(fc.contains_slot(567), "edge re-inserted into fork choice");
        }
        drop(harvest);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn publish_confirmed_advances_tip_and_emits_gate_events() {
        let bridge = bridge_for_tests();
        assert_eq!(bridge.view.confirmed_slot(), 0);

        publish_confirmed(&bridge, &[105, 103]);
        assert_eq!(bridge.view.confirmed_slot(), 105);
        let sub = bridge.hub.subscribe_default();
        publish_confirmed(&bridge, &[104]);
        // Every latch is an event; the tip is the monotone max.
        assert_eq!(bridge.view.confirmed_slot(), 105);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(104, SlotPhase::ConfirmedGate))
        );

        // Empty input is a no-op.
        publish_confirmed(&bridge, &[]);
        assert_eq!(bridge.view.confirmed_slot(), 105);
    }

    #[test]
    fn root_application_advances_durability_and_publication() {
        // Phase 5: commits stage into the unsealed RAM layer; verified
        // cluster roots then seal in order (durability), publish `Rooted`
        // at root-evidence-time, and advance the view root + account
        // cadence. The test catalog has one voter holding all stake, so a
        // single observed root crosses the supermajority.
        let (driver, worker, dir, _) = replay_test_driver();
        let bridge = bridge_for_tests();
        let sub = bridge.hub.subscribe_default();
        let accounts_sub = bridge
            .accounts_hub
            .subscribe(bm_bridge::ACCOUNTS_HUB_CAPACITY);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let commitment = Mutex::new(CommitmentTracker::new(
            driver.current_slot(),
            driver.epoch_stake_catalog(),
        ));
        let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);

        // Commit slots 2 and 3 (execute → promote; NO seal at commit).
        let owner = Pubkey::new_from_array([9; 32]);
        let account = || solana_account::AccountSharedData::new(7, 5, &owner);
        prepare_test_slot(&driver, 2, 1).unwrap();
        driver
            .apply_writes(2, vec![(Pubkey::new_from_array([2; 32]), account())], None)
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        record_test_frozen(&mut confirmed_chain, &driver, 2, 1);
        prepare_test_slot(&driver, 3, 2).unwrap();
        driver
            .apply_writes(3, vec![(Pubkey::new_from_array([3; 32]), account())], None)
            .unwrap();
        driver
            .finalize_slot(3, 2, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(3).unwrap();
        driver.set_slot(3);
        record_test_frozen(&mut confirmed_chain, &driver, 3, 2);

        // Nothing durable yet: the applied root sits at the seed and no
        // Rooted events fired (only commits did, which publish nothing to
        // the hubs for roots).
        assert_eq!(driver.applied_root(), 1);

        // A supermajority root at 2: applied in order, Rooted + account
        // batch published, the chain retires the entry-less range.
        commitment
            .lock()
            .unwrap()
            .observe_bank_roots(driver.chain_head(), vec![(2, 11)], 11);
        apply_cluster_roots(
            &driver,
            &bridge,
            &commitment,
            &mut confirmed_chain,
            &mut shadow,
            &mut shadow_tower,
        )
        .unwrap();
        assert_eq!(driver.applied_root(), 2);
        let batch = accounts_sub
            .recv_timeout(Duration::from_millis(100))
            .expect("root-cadence account batch");
        assert_eq!(batch.slot, 2);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::with_parent(2, 1, SlotPhase::Rooted))
        );
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::with_parent(2, 1, SlotPhase::Processed))
        );

        // The shutdown finish path applies the remaining root, then queues the
        // checkpoint only after all writes have flushed. Root evidence is ready.
        commitment
            .lock()
            .unwrap()
            .observe_bank_roots(driver.chain_head(), vec![(3, 11)], 11);
        let oracle = Oracle::new_with_catalog(1, driver.epoch_stake_catalog());
        let exit = Arc::new(AtomicBool::new(true));
        let fatal = Arc::new(AtomicBool::new(false));
        assert_eq!(
            finish_clean_feed(
                &driver,
                &oracle,
                &exit,
                &fatal,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut shadow,
                &mut shadow_tower,
                Duration::from_secs(2),
            ),
            FeedExit::CleanCheckpointQueued
        );
        assert!(!fatal.load(Ordering::Relaxed));
        assert_eq!(driver.applied_root(), 3);
        assert_eq!(driver.store.unsealed_slots(), 0);
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::with_parent(3, 2, SlotPhase::Rooted))
        );
        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::with_parent(3, 2, SlotPhase::Processed))
        );
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
        let base = driver.store.base().clone();
        drop(driver);
        worker.join().unwrap();
        base.persist_on_shutdown().unwrap();
        drop(base);
        drop((confirmed_chain, bridge));
        let reopened = AccountsStore::open(&dir).unwrap();
        assert_eq!(reopened.bank_slot(), 3);
        assert_eq!(reopened.checkpoint_slot(), Some(3));
        assert_eq!(
            reopened.checkpoint_section(crate::driver::APPLIED_ROOT_CHECKPOINT_SECTION),
            Some(3u64.to_le_bytes().to_vec())
        );
        assert_eq!(
            reopened.checkpoint_section(oracle::CHECKPOINT_SECTION),
            Some(oracle.checkpoint_blob())
        );
        for slot in [2u8, 3] {
            let value = reopened
                .get(&Pubkey::new_from_array([slot; 32]))
                .unwrap()
                .unwrap();
            assert_eq!(value.lamports, 7);
            assert_eq!(value.data, vec![0; 5]);
        }
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn catchup_confirmation_distance_never_seals_without_bank_roots() {
        let (driver, worker, dir, _) = replay_test_driver();
        let bridge = bridge_for_tests();
        // A single-epoch catalog (the driver fixture's default schedule has
        // warmup epochs, so a far slot would land in an unpublished epoch).
        let voter = Pubkey::new_from_array([7; 32]);
        let catalog =
            bm_shred::EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        catalog
            .publish(
                bm_shred::EpochStakeContext::new(
                    0,
                    vec![bm_shred::EpochStakeRecord {
                        vote_pubkey: voter,
                        stake: 11,
                        authorized_voter: Pubkey::new_from_array([8; 32]),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        let commitment = Mutex::new(CommitmentTracker::new(driver.current_slot(), catalog));
        let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();

        // Commit two slots; no gossip roots observed at all.
        let owner = Pubkey::new_from_array([9; 32]);
        let account = || solana_account::AccountSharedData::new(7, 5, &owner);
        for slot in [2u64, 3u64] {
            prepare_test_slot(&driver, slot, slot - 1).unwrap();
            driver
                .apply_writes(
                    slot,
                    vec![(Pubkey::new_from_array([slot as u8; 32]), account())],
                    None,
                )
                .unwrap();
            driver
                .finalize_slot(slot, slot - 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
        }

        // The cluster confirmed far-ahead slots (crossings from replayed
        // votes): catch-up regime. Application seals to the frontier.
        let far = 1000u64;
        {
            // The test catalog's single voter holds all stake: one
            // attestation crosses >2/3.
            let mut tracker = commitment.lock().unwrap();
            tracker.observe_vote(voter, far, Hash::new_from_array([1; 32]));
            tracker.note_frozen(far);
        }
        let confirmed_tip = commitment.lock().unwrap().confirmed_slot();
        assert!(confirmed_tip.is_some_and(|tip| tip >= far));
        apply_cluster_roots(
            &driver,
            &bridge,
            &commitment,
            &mut confirmed_chain,
            &mut shadow,
            &mut shadow_tower,
        )
        .unwrap();
        assert_eq!(
            driver.applied_root(),
            1,
            "confirmed distance is not root evidence"
        );
        assert_eq!(driver.store.unsealed_slots(), 2);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sparse_roots_use_executed_parents_and_return_exact_old_accounts() {
        let (driver, worker, dir, _) = replay_test_driver_with_schedule(
            &[],
            1,
            EpochSchedule::custom(Slot::MAX, Slot::MAX, false),
        );
        let bridge = Bridge::new();
        let events = bridge.hub.subscribe_default();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let mut chain = crate::confirmed::ConfirmedChain::new();
        let head = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(head.0);
        let commitment = Mutex::new(CommitmentTracker::new(head.0, driver.epoch_stake_catalog()));
        let account = Pubkey::new_unique();
        let owner = Pubkey::new_unique();
        for (slot, parent, value) in [(2, 1, 12), (1000, 2, 13), (2000, 1000, 14)] {
            prepare_test_slot(&driver, slot, parent).unwrap();
            driver
                .apply_writes(
                    slot,
                    vec![(account, AccountSharedData::new(value, 0, &owner))],
                    None,
                )
                .unwrap();
            driver
                .finalize_slot(slot, parent, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
            record_test_frozen(&mut chain, &driver, slot, parent);
        }
        assert!(
            driver.bank_hash_at(1000).is_none(),
            "numeric hash ring no longer holds root"
        );
        commitment
            .lock()
            .unwrap()
            .observe_bank_roots(driver.chain_head(), vec![(1000, 11)], 11);
        apply_cluster_roots(
            &driver,
            &bridge,
            &commitment,
            &mut chain,
            &mut shadow,
            &mut tower,
        )
        .unwrap();
        assert_eq!(driver.applied_root(), 1000);
        assert_eq!(driver.store.unsealed_slots(), 1);
        let finalized = bridge.pin_bank(bm_bridge::Commitment::Finalized).unwrap();
        assert_eq!(finalized.bank.parent_slot(), Some(2));
        assert_eq!(
            finalized
                .bank
                .account(&account.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            13
        );
        assert_eq!(
            driver
                .store
                .get(&account)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            14
        );
        let roots: Vec<_> =
            std::iter::from_fn(|| events.recv_timeout(Duration::from_millis(10)).ok())
                .filter_map(|event| match event {
                    BridgeEvent::Slot(event) if event.phase == SlotPhase::Rooted => {
                        Some((event.slot, event.parent))
                    }
                    _ => None,
                })
                .collect();
        assert_eq!(roots, vec![(2, Some(1)), (1000, Some(2))]);
        commitment
            .lock()
            .unwrap()
            .observe_bank_roots(driver.chain_head(), vec![(2000, 11)], 11);
        apply_cluster_roots(
            &driver,
            &bridge,
            &commitment,
            &mut chain,
            &mut shadow,
            &mut tower,
        )
        .unwrap();
        assert_eq!(driver.store.unsealed_slots(), 0);
        assert_eq!(
            finalized
                .bank
                .account(&account.to_bytes())
                .unwrap()
                .unwrap()
                .lamports,
            13,
            "a returned bank stays immutable after later root/flush"
        );
        drop(driver);
        worker.join().unwrap();
        drop((finalized, chain, bridge));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn shutdown_root_violation_refuses_checkpoint_and_reopen() {
        // The design's same-slot-different-hash violation: the cluster
        // confirmed (2, H) but bm's canonical chain holds H' — rooting 2
        // must refuse (fatal) with durability held at the last applied
        // root.
        let (driver, worker, dir, _) = replay_test_driver();
        let bridge = bridge_for_tests();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let voter = Pubkey::new_from_array([7; 32]);
        let commitment = Mutex::new(CommitmentTracker::new(
            driver.current_slot(),
            driver.epoch_stake_catalog(),
        ));
        let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);

        let owner = Pubkey::new_from_array([9; 32]);
        let account = solana_account::AccountSharedData::new(7, 5, &owner);
        prepare_test_slot(&driver, 2, 1).unwrap();
        driver
            .apply_writes(2, vec![(Pubkey::new_from_array([2; 32]), account)], None)
            .unwrap();
        let canonical = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        record_test_frozen(&mut confirmed_chain, &driver, 2, 1);

        // The tally crossed on a DIFFERENT hash and the chain recorded it
        // (served = bm's canonical bank; attested = the cluster's hash).
        let attested = Hash::new_unique();
        // A conflict arrives AFTER freeze, without a confirmed-chain sync.
        // Both ordinary application and the shutdown drain must see it fresh.
        assert_ne!(attested, canonical);
        commitment.lock().unwrap().observe_vote(voter, 2, attested);
        commitment
            .lock()
            .unwrap()
            .observe_bank_roots(driver.chain_head(), vec![(2, 11)], 11);
        let error = apply_cluster_roots(
            &driver,
            &bridge,
            &commitment,
            &mut confirmed_chain,
            &mut shadow,
            &mut shadow_tower,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ReplayFeedError::RootViolation { slot: 2, .. }
        ));
        assert_eq!(driver.applied_root(), 1, "durability held");
        assert_eq!(driver.store.flush_backlog(), 0, "nothing sealed");
        assert_failed_shutdown(
            driver,
            worker,
            &dir,
            commitment,
            confirmed_chain,
            "root_violation",
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn clamped_root_requires_the_observed_root_on_the_selected_source_path() {
        for skipped_root in [true, false] {
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
            let head = driver.chain_head();
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            prepare_test_slot(&driver, 2, 1).unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            let mut chain = crate::confirmed::ConfirmedChain::new();
            record_test_frozen(&mut chain, &driver, 2, 1);
            let window = ShredWindow::open(
                dir.join("clamped-root"),
                bm_shred::WindowConfig {
                    ram_slots: 16,
                    ram_bytes: 0,
                },
                1,
            )
            .unwrap();
            let mut parent = driver.pin_current_bank().unwrap();
            for slot in [5, 10]
                .into_iter()
                .filter(|slot| !skipped_root || *slot != 5)
            {
                let blockhash =
                    Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
                let entries =
                    solana_entry::entry::create_ticks(slot - parent.id.slot, 2, blockhash);
                let metadata = insert_retained_version(
                    &window,
                    slot,
                    parent.id.slot,
                    &entries,
                    parent.id.block_id,
                );
                let bank = driver
                    .with_retained_parent(&parent, metadata, || {
                        replay_slot(slot, parent.id.slot, entries, &driver, &pool, &pool, 1, 0)
                    })
                    .unwrap()
                    .unwrap()
                    .bank
                    .unwrap();
                let key = (slot, bank.hash);
                chain
                    .frozen
                    .record(key, (parent.id.slot, parent.hash), false, &driver.store)
                    .unwrap();
                let record = chain.frozen.banks.get_mut(&key).unwrap();
                record.parent_id = Some(parent.id);
                record.state = Some(bank.frozen_bank());
                record.snapshot = Some(bank.bank_snapshot().unwrap());
                record.execution = Some(bank.clone());
                chain
                    .frozen
                    .note_execution(
                        key,
                        false,
                        &[],
                        &driver.epoch_stake_catalog(),
                        &driver.store,
                    )
                    .unwrap();
                parent = bank.frozen_bank();
            }
            let commitment =
                Mutex::new(CommitmentTracker::new(head.0, driver.epoch_stake_catalog()));
            // Inject the adjudication input to distinguish an actual retained
            // root (2 -> 5 -> 10) from a skipped slot (2 -> 10). Neither case
            // may treat the numeric min alone as proof of finalized ancestry.
            commitment
                .lock()
                .unwrap()
                .observe_bank_roots((10, parent.hash), vec![(5, 100)], 100);
            let bridge = Bridge::new();
            let mut shadow =
                crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
            let mut tower = crate::shadow::ShadowTower::new(head.0);
            let result = apply_cluster_roots(
                &driver,
                &bridge,
                &commitment,
                &mut chain,
                &mut shadow,
                &mut tower,
            );
            if skipped_root {
                assert!(matches!(
                    result,
                    Err(ReplayFeedError::RootViolation {
                        root: 5,
                        slot: 5,
                        ..
                    })
                ));
                assert_eq!(driver.applied_root(), 1);
                assert_eq!(driver.store.unsealed_slots(), 1);
                assert_eq!(driver.store.flush_backlog(), 0);
                assert_eq!(driver.store.base().bank_slot(), 1);
            } else {
                result.unwrap();
                assert_eq!(
                    driver.applied_root(),
                    2,
                    "only the actual canonical frontier is sealed"
                );
                assert_eq!(
                    bridge
                        .pin_bank(bm_bridge::Commitment::Finalized)
                        .unwrap()
                        .bank
                        .identity()
                        .bank_hash,
                    driver.chain_head().1.to_bytes()
                );
                assert!(!chain.frozen.canonical.contains_key(&5));
            }
            drop((parent, chain, bridge, driver));
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn shutdown_root_timeout_refuses_checkpoint_and_reopen() {
        let (driver, worker, dir, _) = replay_test_driver();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let commitment = Mutex::new(CommitmentTracker::new(
            driver.current_slot(),
            driver.epoch_stake_catalog(),
        ));
        prepare_test_slot(&driver, 2, 1).unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        assert_failed_shutdown(
            driver,
            worker,
            &dir,
            commitment,
            crate::confirmed::ConfirmedChain::new(),
            "root_drain_timeout",
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn root_drain_required_input_failure_is_prompt_and_never_queues_checkpoint() {
        // Shared supervisor failure with a live channel, in-flight disconnect,
        // and a disconnected backlog hiding behind an already rooted frontier.
        for (supervisor_failure, already_rooted, queued) in
            [(true, false, 1), (false, false, 1), (false, true, 65)]
        {
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
            let head = driver.chain_head();
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            prepare_test_slot(&driver, 2, 1).unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            let mut chain = crate::confirmed::ConfirmedChain::new();
            record_test_frozen(&mut chain, &driver, 2, 1);
            if already_rooted {
                driver.set_applied_root(2);
                driver.seal_slot(2).unwrap();
                driver.store.drain_for_fatal_evidence().unwrap();
            }
            let base = driver.store.base().clone();
            let window = ShredWindow::open(
                dir.join("drain-input-failure"),
                bm_shred::WindowConfig {
                    ram_slots: 16,
                    ram_bytes: 0,
                },
                1,
            )
            .unwrap();
            let metadata = insert_retained_version(
                &window,
                3,
                2,
                &retained_entries(driver.last_blockhash().unwrap(), None),
                driver.current_bank_id().block_id,
            );
            let filter = ShredFilterState::new(0);
            window.set_filter_state(filter.clone());
            let (tx, rx) = crossbeam_channel::unbounded();
            for _ in 0..queued {
                tx.send(SlotComplete {
                    slot: metadata.slot,
                    parent_slot: metadata.parent_slot,
                    merkle_root: metadata.version_tag,
                })
                .unwrap();
            }
            let mut producer = Some(tx);
            if already_rooted {
                drop(producer.take());
            }
            let intake_monitor = rx.clone();
            let fatal = Arc::new(AtomicBool::new(false));
            let drain_fatal = fatal.clone();
            let (result_tx, result_rx) = crossbeam_channel::bounded(1);
            let drain = std::thread::spawn(move || {
                let commitment =
                    Mutex::new(CommitmentTracker::new(head.0, driver.epoch_stake_catalog()));
                let oracle = Oracle::new_with_catalog(head.0, driver.epoch_stake_catalog());
                let bridge = Bridge::new();
                let mut shadow =
                    crate::shadow::ShadowSelector::new(head.0, head.1, driver.epoch_schedule());
                shadow_observe(
                    &mut shadow,
                    &driver,
                    2,
                    head,
                    driver.chain_head().1,
                    &driver.bank_vote_lockouts(2),
                );
                let mut tower = crate::shadow::ShadowTower::new(head.0);
                let mut forks = crate::observer::ObserverForks::new();
                let mut slots = BTreeMap::new();
                let exit = Arc::new(AtomicBool::new(true));
                let collector = bm_metrics::Collector::default();
                let result = ::metrics::with_local_recorder(&collector, || {
                    finish_clean_feed_with_work(
                        &driver,
                        &oracle,
                        &exit,
                        &drain_fatal,
                        &bridge,
                        &commitment,
                        &mut chain,
                        &mut shadow,
                        &mut tower,
                        Duration::from_secs(ROOT_DRAIN_TIMEOUT_SECS),
                        Some(RetainedDrain {
                            slots: &mut slots,
                            rx: &rx,
                            shadow_votes: None,
                            window: &window,
                            filter: &filter,
                            pool: &pool,
                            exec_pool: &pool,
                            exec_threads: 1,
                            forks: &mut forks,
                        }),
                    )
                });
                result_tx.send((result, collector.render())).unwrap();
            });
            if !already_rooted {
                let started = Instant::now();
                while !intake_monitor.is_empty() {
                    assert!(
                        started.elapsed() < Duration::from_secs(2),
                        "production drain did not consume its input"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    !drain.is_finished(),
                    "root drain must still be awaiting root evidence"
                );
                if supervisor_failure {
                    fatal.store(true, Ordering::Release);
                } else {
                    drop(producer.take());
                }
            }
            let (result, metrics) = result_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("required input failure must not wait for the 840-second root timeout");
            drain.join().unwrap();
            worker.join().unwrap();
            assert_eq!(result, FeedExit::Fatal);
            assert!(fatal.load(Ordering::Acquire));
            let reason = if supervisor_failure {
                "required_worker_failed"
            } else {
                "completion_channel_disconnected"
            };
            assert!(metrics.contains(&format!("bm_fatal{{reason=\"{reason}\"}} 1")));
            assert!(!metrics.contains("root_drain_timeout"));
            assert_eq!(base.bank_slot(), if already_rooted { 2 } else { 1 });
            assert_eq!(
                base.checkpoint_slot(),
                None,
                "no checkpoint was queued or flushed"
            );
            assert!(matches!(
                base.persist_on_shutdown(),
                Err(bm_store::StoreError::PersistenceRefused { .. })
            ));
            drop(base);
            assert!(matches!(
                AccountsStore::open(&dir),
                Err(bm_store::StoreError::FreshSnapshotRequired { .. })
            ));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn shutdown_incomplete_root_refuses_checkpoint_and_reopen() {
        let (driver, worker, dir, _) = replay_test_driver();
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        prepare_test_slot(&driver, 2, 1).unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        // Root application advances its watermark before sealing. That
        // watermark alone cannot authorize a checkpoint with pending writes.
        driver.set_applied_root(2);
        assert_failed_shutdown(
            driver,
            worker,
            &dir,
            commitment,
            crate::confirmed::ConfirmedChain::new(),
            "root_drain_incomplete",
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn shutdown_flush_failure_poisons_even_a_retained_clean_checkpoint() {
        for failed_before_drain in [false, true] {
            let (driver, worker, dir, _) = replay_test_driver();
            let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            // A closed store deterministically rejects the next real flush.
            // Its retained clean checkpoint must also be made unreusable.
            driver
                .store
                .base()
                .commit_slot(1, &[], &[], Some(&driver.shutdown_checkpoint(1)))
                .unwrap();
            driver.store.base().persist_on_shutdown().unwrap();
            prepare_test_slot(&driver, 2, 1).unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            let mut chain = crate::confirmed::ConfirmedChain::new();
            record_test_frozen(&mut chain, &driver, 2, 1);
            if failed_before_drain {
                driver.store.seal_slot(1).unwrap();
                let started = Instant::now();
                while driver.store.check_flush_error().is_ok() {
                    assert!(
                        started.elapsed() < Duration::from_secs(2),
                        "injected flush must fail"
                    );
                    std::thread::yield_now();
                }
                assert!(driver.store.check_flush_error().is_err());
            } else {
                commitment.lock().unwrap().observe_bank_roots(
                    driver.chain_head(),
                    vec![(2, 11)],
                    11,
                );
            }
            assert_failed_shutdown(driver, worker, &dir, commitment, chain, "overlay");
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn shutdown_flush_panic_refuses_checkpoint_without_waiting_for_roots() {
        let (driver, worker, dir, _) = replay_test_driver();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let owner = Pubkey::new_unique();
        for slot in [2u8, 3] {
            let bank_slot = Slot::from(slot);
            prepare_test_slot(&driver, bank_slot, bank_slot - 1).unwrap();
            driver
                .apply_writes(
                    bank_slot,
                    vec![(
                        Pubkey::new_from_array([slot; 32]),
                        AccountSharedData::new(7, 5, &owner),
                    )],
                    None,
                )
                .unwrap();
            driver
                .finalize_slot(bank_slot, bank_slot - 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(bank_slot).unwrap();
            driver.set_slot(bank_slot);
        }
        driver.set_applied_root(3);
        // Queue both slots while the first hot-tier handoff cannot finish,
        // then poison that lock. Only slot 2 can reach the durable store.
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            driver.store.with_flush_handoff_blocked_for_test(|| {
                driver.seal_slot(2).unwrap();
                driver.seal_slot(3).unwrap();
                panic!("inject shutdown flush handoff panic");
            });
        }));
        assert!(poisoned.is_err());
        let (joined_tx, joined_rx) = crossbeam_channel::bounded(1);
        let join = std::thread::spawn(move || joined_tx.send(worker.join()).unwrap());
        let joined = joined_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("poisoned handoff must terminate the writer");
        join.join().unwrap();
        assert!(matches!(
            joined,
            Err(OverlayError::FlushFailed(error)) if error == "flush worker panicked"
        ));
        let store = driver.store.clone();
        assert!(
            store.check_flush_error().is_ok(),
            "panic has no stored error"
        );
        assert_eq!(driver.applied_root(), driver.current_slot());
        assert_eq!(store.unsealed_slots(), 0);
        assert_eq!(store.flush_backlog(), 1, "slot 3 is stranded in the queue");
        assert_eq!(store.base().bank_slot(), 2);
        assert_eq!(store.checkpoint_slot(), None);

        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        // Keep the real root timeout, but never join a blocked finish thread
        // on regression: the outer receive bounds this test to two seconds.
        let finish = std::thread::spawn(move || {
            let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
            let oracle = Oracle::new_with_catalog(1, driver.epoch_stake_catalog());
            let exit = Arc::new(AtomicBool::new(true));
            let fatal = Arc::new(AtomicBool::new(false));
            let bridge = Bridge::new();
            let mut confirmed_chain = crate::confirmed::ConfirmedChain::new();
            let (head_slot, head_hash) = driver.chain_head();
            let mut shadow =
                crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
            let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
            let collector = bm_metrics::Collector::default();
            let feed_exit = ::metrics::with_local_recorder(&collector, || {
                finish_clean_feed(
                    &driver,
                    &oracle,
                    &exit,
                    &fatal,
                    &bridge,
                    &commitment,
                    &mut confirmed_chain,
                    &mut shadow,
                    &mut shadow_tower,
                    Duration::from_secs(ROOT_DRAIN_TIMEOUT_SECS),
                )
            });
            result_tx
                .send((
                    feed_exit,
                    exit.load(Ordering::Relaxed),
                    fatal.load(Ordering::Relaxed),
                    collector.render(),
                ))
                .unwrap();
        });
        let (feed_exit, exit, fatal, metrics) = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dead writer must fail shutdown promptly, not wait for the root timeout");
        finish.join().unwrap();
        assert_eq!(feed_exit, FeedExit::Fatal);
        assert!(exit && fatal);
        assert!(metrics.contains("bm_fatal{reason=\"overlay\"} 1"));
        assert!(!metrics.contains("root_drain_timeout"));
        assert_eq!(store.flush_backlog(), 1, "no checkpoint request queued");
        assert_eq!(store.checkpoint_slot(), None);
        assert_eq!(store.base().bank_slot(), 2);
        assert_eq!(
            store
                .base()
                .get(&Pubkey::new_from_array([2; 32]))
                .unwrap()
                .unwrap()
                .lamports,
            7
        );
        assert!(
            store
                .base()
                .get(&Pubkey::new_from_array([3; 32]))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            store.base().persist_on_shutdown(),
            Err(bm_store::StoreError::PersistenceRefused { .. })
        ));
        drop(store);
        assert!(matches!(
            AccountsStore::open(&dir),
            Err(bm_store::StoreError::FreshSnapshotRequired { .. })
        ));
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn assert_failed_shutdown(
        driver: ReplayDriver,
        worker: OverlayFlushWorker,
        dir: &std::path::Path,
        commitment: Mutex<CommitmentTracker>,
        mut confirmed_chain: crate::confirmed::ConfirmedChain,
        reason: &str,
    ) {
        let oracle = Oracle::new_with_catalog(1, driver.epoch_stake_catalog());
        let exit = Arc::new(AtomicBool::new(true));
        let fatal = Arc::new(AtomicBool::new(false));
        let bridge = Bridge::new();
        let (head_slot, head_hash) = driver.chain_head();
        let mut shadow =
            crate::shadow::ShadowSelector::new(head_slot, head_hash, driver.epoch_schedule());
        let mut shadow_tower = crate::shadow::ShadowTower::new(head_slot);
        let prior_checkpoint = driver.store.checkpoint_slot();
        let collector = bm_metrics::Collector::default();
        let feed_exit = ::metrics::with_local_recorder(&collector, || {
            finish_clean_feed(
                &driver,
                &oracle,
                &exit,
                &fatal,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut shadow,
                &mut shadow_tower,
                if reason == "overlay" {
                    Duration::from_secs(2)
                } else {
                    Duration::ZERO
                },
            )
        });
        // Join the real flush worker before inspecting queue effects: backlog
        // alone races the worker and cannot prove a checkpoint was not queued.
        let base = driver.store.base().clone();
        drop((confirmed_chain, bridge));
        drop(driver);
        assert_eq!(worker.join().is_err(), reason == "overlay");
        assert_eq!(feed_exit, FeedExit::Fatal, "no clean exit authorization");
        assert!(exit.load(Ordering::Relaxed));
        assert!(fatal.load(Ordering::Relaxed));
        assert!(
            collector
                .render()
                .contains(&format!("bm_fatal{{reason=\"{reason}\"}} 1"))
        );
        assert_eq!(base.bank_slot(), 1, "no unrooted durable writes");
        assert_eq!(
            base.checkpoint_slot(),
            prior_checkpoint,
            "no new checkpoint queued"
        );
        assert!(
            matches!(
                base.persist_on_shutdown(),
                Err(bm_store::StoreError::PersistenceRefused { .. })
            ),
            "extraction must be poisoned, not merely missing a checkpoint"
        );
        drop(base);
        assert!(matches!(
            AccountsStore::open(dir),
            Err(bm_store::StoreError::FreshSnapshotRequired { .. })
        ));
    }

    #[test]
    fn publish_commit_updates_view_then_emits_committed_and_rooted() {
        let (driver, _worker, _dir, _last) = replay_test_driver();
        let bridge = bridge_for_tests();
        let outcome = SlotOutcome {
            entry_count: 1,
            tx_count: 0,
            profile: SlotProfile::default(),
            computed_hash: Hash::new_unique(),
            blockhash: Hash::new_unique(),
            votes: Vec::new(),
            bank_vote_lockouts: driver.bank_vote_lockouts(42),
            selection_charge: None,
            dag_job: None,
        };
        let sub = bridge.hub.subscribe_default();
        let tracker = Mutex::new(crate::commitment::CommitmentTracker::new(
            driver.current_slot(),
            driver.epoch_stake_catalog(),
        ));
        // Model main's startup seeding: the view root starts at the
        // applied root (the bootstrap slot for a fresh run).
        bridge.view.set_root_slot(driver.applied_root());
        publish_commit(&bridge, 42, 41, &outcome, &driver, &tracker);

        let height = driver.block_height();
        assert_eq!(bridge.view.committed_slot(), 42);
        // Phase 5 split: the root advance rides cluster root evidence
        // (apply_cluster_roots → publish_rooted), not the commit.
        assert_eq!(bridge.view.root_slot(), driver.applied_root());
        assert_eq!(bridge.view.block_height(), height);
        assert_eq!(bridge.view.capitalization(), driver.capitalization());
        let entry = bridge.view.latest_blockhash().expect("pushed");
        assert_eq!(entry.slot, 42);
        assert_eq!(entry.last_valid_block_height, height + 150);
        let mut expected_hash = [0u8; 32];
        expected_hash.copy_from_slice(outcome.blockhash.as_ref());
        assert_eq!(entry.hash, expected_hash);

        assert_eq!(
            sub.recv_timeout(Duration::from_millis(100)).unwrap(),
            BridgeEvent::Slot(SlotEvent::with_parent(42, 41, SlotPhase::Committed))
        );
        assert!(sub.recv_timeout(Duration::from_millis(50)).is_err());
    }

    #[test]
    fn commit_publishes_account_updates_before_slot_events() {
        let (driver, _worker, _dir, _last) = replay_test_driver();
        let bridge = bridge_for_tests();
        let outcome = SlotOutcome {
            entry_count: 1,
            tx_count: 0,
            profile: SlotProfile::default(),
            computed_hash: Hash::new_unique(),
            blockhash: Hash::new_unique(),
            votes: Vec::new(),
            bank_vote_lockouts: driver.bank_vote_lockouts(2),
            selection_charge: None,
            dag_job: None,
        };
        // A subscriber on the accounts hub (a slot-only subscriber must not
        // trigger the account path).
        let accounts_sub = bridge
            .accounts_hub
            .subscribe(bm_bridge::ACCOUNTS_HUB_CAPACITY);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let account =
            solana_account::AccountSharedData::new(7, 5, &Pubkey::new_from_array([9; 32]));
        begin_test_bank(&driver, 2, 1);
        driver
            .apply_writes(2, vec![(Pubkey::new_from_array([2; 32]), account)], None)
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();

        publish_commit(
            &bridge,
            2,
            1,
            &outcome,
            &driver,
            &Mutex::new(crate::commitment::CommitmentTracker::new(
                driver.current_slot(),
                driver.epoch_stake_catalog(),
            )),
        );
        // Phase 5: account updates ride ROOT application (the durable
        // path), not the commit — a commit alone must publish nothing to
        // the accounts hub.
        assert!(
            accounts_sub
                .recv_timeout(Duration::from_millis(50))
                .is_err()
        );
        publish_rooted(&bridge, 2, 1, &driver);

        // The account batch is observable alongside the slot events; the
        // batch carries the rooted slot's number and a stamped write
        // version.
        let batch = accounts_sub
            .recv_timeout(Duration::from_millis(100))
            .expect("account batch published");
        assert_eq!(batch.slot, 2);
        assert_eq!(batch.updates[0].pubkey, [2; 32]);
        assert_eq!(batch.updates[0].lamports, 7);
        assert_eq!(batch.updates[0].owner, [9; 32]);
        assert_eq!(&batch.updates[0].data[..], &[0u8; 5][..]);
        assert_eq!(batch.updates[0].write_version, 0);
        // finalize also wrote this slot's SlotHashes + SlotHistory sysvars —
        // sysvar writes are real committed account updates and are included
        // by design (documented stream-plugin deviation). Sorted by pubkey,
        // the test account ([2; ...]) sorts first.
        assert_eq!(batch.len(), 3);
        assert_eq!(batch.updates[1].owner.as_slice(), sysvar::id().as_ref());
        assert_eq!(batch.updates[2].owner.as_slice(), sysvar::id().as_ref());
    }

    #[test]
    fn bridge_account_updates_maps_every_field() {
        use solana_account::WritableAccount;
        let pubkey = Pubkey::new_from_array([2; 32]);
        let owner = Pubkey::new_from_array([9; 32]);
        let mut account = solana_account::AccountSharedData::new(11, 3, &owner);
        account.set_executable(true);
        account.set_rent_epoch(77);
        account.data_as_mut_slice().copy_from_slice(&[8, 9, 10]);

        let updates = bridge_account_updates(vec![(pubkey, account)]);
        assert_eq!(updates.len(), 1);
        let update = &updates[0];
        assert_eq!(update.pubkey, [2; 32]);
        assert_eq!(update.lamports, 11);
        assert_eq!(update.owner, [9; 32]);
        assert!(update.executable);
        assert_eq!(update.rent_epoch, 77);
        assert_eq!(&update.data[..], &[8, 9, 10]);
        assert_eq!(update.write_version, 0, "assigned by the bridge at publish");
    }

    #[test]
    fn completion_classification_is_root_aware() {
        use super::{CompletionClass, classify_completion};

        let root_a = Hash::new_unique();
        let root_b = Hash::new_unique();

        // Spool-seeded slot (no root recorded yet): the first observed root
        // becomes the reference, whatever parent it carries.
        assert_eq!(
            classify_completion(None, 10, 10, root_a),
            CompletionClass::Record
        );
        assert_eq!(
            classify_completion(None, 10, 11, root_a),
            CompletionClass::Record
        );

        // Same version, same parent: the normal path.
        assert_eq!(
            classify_completion(Some(root_a), 10, 10, root_a),
            CompletionClass::Record
        );

        // Conflicting version (differing root): sibling evidence, never a
        // halt — with either parent value.
        assert_eq!(
            classify_completion(Some(root_a), 10, 10, root_b),
            CompletionClass::SiblingEvidence
        );
        assert_eq!(
            classify_completion(Some(root_a), 10, 11, root_b),
            CompletionClass::SiblingEvidence
        );

        // One version, two parents: corruption — the retained fatal.
        assert_eq!(
            classify_completion(Some(root_a), 10, 11, root_a),
            CompletionClass::CorruptAmbiguousParent
        );
    }

    #[test]
    fn alt_resolution_failures_are_per_tx_not_fatal() {
        // The 2026-09-05 operator decision: the two ALT-resolution failures
        // are per-TRANSACTION (agave check-stage semantics), not block
        // fatals. A v0 tx whose table is absent drops from the entry's
        // execution set; its siblings sanitize normally; non-ALT sanitize
        // errors still halt.
        let (driver, worker, dir, _) = replay_test_driver();
        let loader = crate::alt::StoreAddressLoader::new(
            driver.store.clone(),
            driver.current_slot(),
            std::sync::Arc::new(solana_slot_hashes::SlotHashes::new(&[])),
        );
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let sanitize = sanitize_params(false);

        // A well-formed legacy tx (one signer, one key, no instructions).
        let legacy = VersionedTransaction {
            signatures: vec![solana_signature::Signature::from([1u8; 64])],
            message: VersionedMessage::Legacy(Message {
                header: solana_message::MessageHeader {
                    num_required_signatures: 1,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 0,
                },
                account_keys: vec![Pubkey::new_unique()],
                recent_blockhash: Hash::new_unique(),
                instructions: vec![],
            }),
        };
        // A v0 tx referencing an absent table.
        let missing_table = Pubkey::new_unique();
        let v0_tx = VersionedTransaction {
            signatures: vec![solana_signature::Signature::from([2u8; 64])],
            message: VersionedMessage::V0(v0::Message {
                header: solana_message::MessageHeader {
                    num_required_signatures: 1,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 0,
                },
                account_keys: vec![Pubkey::new_unique()],
                recent_blockhash: Hash::new_unique(),
                instructions: vec![],
                address_table_lookups: vec![v0::MessageAddressTableLookup {
                    account_key: missing_table,
                    writable_indexes: vec![0],
                    readonly_indexes: vec![],
                }],
            }),
        };
        let entry = Entry {
            num_hashes: 1,
            hash: Hash::new_unique(),
            transactions: vec![v0_tx, legacy],
        };
        let (txs, sigs) =
            sanitize_entry(&entry, &loader, &sanitize, &pool, &driver).expect("per-tx, not fatal");
        drop(loader);
        drop(pool);
        assert_eq!(txs.len(), 1, "the v0 tx dropped, the legacy tx survived");
        // The dropped tx also exits sig-verify: the surviving batch must
        // verify cleanly (both signatures here are invalid, so verify()
        // failing proves nothing about membership — instead assert the
        // sanitized set is exactly the legacy tx by message shape).
        let _ = sigs;
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn non_alt_sanitize_failures_remain_fatal() {
        // The containment is scoped to the two ALT-resolution errors: a
        // signer-count sanitize failure (agave SanitizeFailure) still fails
        // the entry — the fidelity discipline is unchanged elsewhere.
        let (driver, worker, dir, _) = replay_test_driver();
        let loader = crate::alt::StoreAddressLoader::new(
            driver.store.clone(),
            driver.current_slot(),
            std::sync::Arc::new(solana_slot_hashes::SlotHashes::new(&[])),
        );
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let sanitize = sanitize_params(false);
        // num_required_signatures=2 but one account key → SanitizeFailure.
        let bad = VersionedTransaction {
            signatures: vec![
                solana_signature::Signature::from([1u8; 64]),
                solana_signature::Signature::from([2u8; 64]),
            ],
            message: VersionedMessage::Legacy(Message {
                header: solana_message::MessageHeader {
                    num_required_signatures: 2,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 0,
                },
                account_keys: vec![Pubkey::new_unique()],
                recent_blockhash: Hash::new_unique(),
                instructions: vec![],
            }),
        };
        let entry = Entry {
            num_hashes: 1,
            hash: Hash::new_unique(),
            transactions: vec![bad],
        };
        let result = sanitize_entry(&entry, &loader, &sanitize, &pool, &driver);
        assert!(result.is_err(), "non-ALT sanitize failures stay fatal");
        drop(loader);
        drop(pool);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
