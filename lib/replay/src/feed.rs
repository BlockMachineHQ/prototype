use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::{counter, gauge};
use bm_bridge::{Bridge, BridgeEvent, SlotEvent, SlotPhase};
use bm_shred::{ShredFilterState, ShredWindow, SlotComplete};
use crossbeam_channel::{
    Receiver, RecvTimeoutError, Sender, TrySendError, bounded, never, unbounded,
};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_clock::Slot;
#[cfg(test)]
use solana_entry::entry::EntrySlice;
use solana_entry::entry::{self, Entry, EntryType, UnverifiedSignatures};
use solana_hash::Hash;
use solana_message::VersionedMessage;
use solana_packet::PACKET_DATA_SIZE;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_runtime_transaction::transaction_meta::TransactionMeta;
use solana_transaction::sanitized::MessageHash;
use solana_transaction::versioned::TransactionVersion;
use thiserror::Error;

use crate::ReplayTransaction;
use crate::alt::StoreAddressLoader;
use crate::commitment::CommitmentTracker;
use crate::driver::{EntryExec, ReplayDriver, SanitizeParams};
use crate::locks::{TransactionLocks, critical_path_dag_ns};
use crate::metrics::{
    APPLIED_ROOT_LEAD_SLOTS, BANKHASH_CLUSTER_ONLY, BANKHASH_COMPUTED,
    BANKHASH_COMPUTED_UNRECONCILED, BANKHASH_DISAGREEMENTS, BANKHASH_MATCHED, BANKHASH_MISMATCHED,
    BANKHASH_OLDEST_UNRECONCILED, BANKHASH_PENDING, BANKHASH_RECONCILED, BM_FATAL,
    CATCHUP_ETA_SECONDS, CATCHUP_PROGRESS_RATIO, CATCHUP_SECONDS, CLUSTER_CONFIRMED_LAG_SLOTS,
    CLUSTER_CONFIRMED_PENDING, CLUSTER_CONFIRMED_TIP, CLUSTER_CONFIRMED_TOTAL,
    CLUSTER_FINALIZED_LAG_SLOTS, CLUSTER_FINALIZED_TIP, CONFIRMED_CHAIN_LEN, CONFIRMED_CHAIN_TIP,
    CONFIRMED_CROSS_EPOCH, CONFIRMED_PENDING_ROOT, CONFIRMED_VIOLATION, OVERLAY_BASE_CACHE_EVICTS,
    OVERLAY_BASE_CACHE_HIT, OVERLAY_BASE_CACHE_MISS, OVERLAY_BASE_CACHE_SEED,
    OVERLAY_DELTA_ALIVE_BYTES, OVERLAY_DELTA_ALLOCATIONS, OVERLAY_DELTA_CAPACITY_BYTES,
    OVERLAY_DELTA_OCCUPIED_SLOT_BYTES, OVERLAY_DELTA_REUSED_ALLOCATIONS, OVERLAY_DELTA_SEGMENTS,
    OVERLAY_FLUSH_BACKLOG, OVERLAY_FLUSH_COMMIT_NS, OVERLAY_FLUSH_ERROR, OVERLAY_GET_BASE,
    OVERLAY_GET_HOT, OVERLAY_HOT_ACCOUNTS, OVERLAY_UNSEALED_SLOTS, REPLAY_APPLY_WRITES_CALLS,
    REPLAY_APPLY_WRITES_NS, REPLAY_BUFFERED_DROPPED, REPLAY_BUFFERED_SLOTS,
    REPLAY_COMMIT_COLLECT_NS, REPLAY_COMPLETED_SEEN, REPLAY_COST_ACTUAL_REJECTED,
    REPLAY_COST_ADMISSION_REJECTED, REPLAY_CRITICAL_PATH_DAG_NS, REPLAY_DAG_CALC_NS,
    REPLAY_ENTRIES, REPLAY_EXEC_GROUPS, REPLAY_EXEC_POOL_THREADS, REPLAY_EXECUTE_BATCHES,
    REPLAY_EXECUTE_CHECK_NS, REPLAY_EXECUTE_COMMIT_NS, REPLAY_EXECUTE_NS, REPLAY_EXECUTE_SVM_NS,
    REPLAY_EXECUTED_FRONTIER, REPLAY_FEED_DISPATCH_NS, REPLAY_FINALIZE_SLOT_NS,
    REPLAY_FRONTIER_STALL_SECONDS, REPLAY_HEARTBEAT, REPLAY_LAG_SLOTS,
    REPLAY_ORACLE_RECONCILED_FRONTIER, REPLAY_PARENT_STALL, REPLAY_PREPARE_SLOT_NS,
    REPLAY_SANITIZE_VERIFY_NS, REPLAY_SIBLING_COMPLETIONS, REPLAY_SLOTS, REPLAY_SLOTS_PER_SEC,
    REPLAY_STAGED_WRITES, REPLAY_STALE_SETS, REPLAY_SVM_LOAD_COUNT, REPLAY_SVM_LOAD_NS,
    REPLAY_TAKE_SLOT_NS, REPLAY_TRANSACTION_LOCKS_NS, REPLAY_TRANSACTIONS, REPLAY_VOTE_SCAN_NS,
    REPLAY_VOTE_TIMESTAMP_NS, ROOT_APPLIED_SUPERMAJORITY_TOTAL, ROOT_APPLIED_TOWER_TOTAL,
    SHADOW_HSF_BEST_SLOT, SHADOW_HSF_TRANSITIONS, SHADOW_PROCESSED_SELECTED, SHADOW_PROCESSED_SLOT,
    SHADOW_SWITCH_PROOFS, SHADOW_SWITCH_REFUSED, SHADOW_VETO_LOCKOUT, SHADOW_VETO_RECENT,
    SHADOW_VETO_THRESHOLD, SHADOW_VETO_VOTED, STORE_DISK_AVAILABLE_BYTES, TIP_SLOTS_PER_SEC,
};
use crate::oracle::{self, Oracle, Reconcile};
use crate::overlay::OverlayError;
#[cfg(test)]
use crate::scheduler::{Scheduler, Task, with_scheduler};
#[cfg(test)]
use native_execution::retained_bytes;

#[path = "native_execution.rs"]
mod native_execution;
pub(crate) use native_execution::NativeTaskHandler;
use native_execution::execute_slot_dataflow;
use solana_svm_transaction::svm_message::SVMMessage;

/// Idle retry cadence. Busy retained execution polls mandatory inputs every batch.
const RECV_TIMEOUT: Duration = Duration::from_millis(100);
const LOG_CADENCE: Duration = Duration::from_secs(10);
/// Max (slot → parent) reorder hints buffered ahead of the replay frontier.
/// Sized to hold a full parallel-bootstrap spool: replay starts at the snapshot
/// slot `S` and must buffer every completed slot up to the live tip
/// (~download-window slots, a few thousand) while repair fills the `[S, T0]`
/// seed gap that gates parent-contiguous progress. The 524,288-entry bound
/// accommodates long catch-up windows; exceeding it is a liveness failure.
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
/// Retained-budget high water (15/16 of the live limit): at or above it the
/// feed stops selecting new retained work while root application and
/// retirement drain the budget, resuming automatically below it.
fn retained_high_water(limit: u64) -> u64 {
    limit - (limit >> 4)
}
/// A sustained true retained-budget wedge — at high water with the applied
/// root static and charged bytes not falling — fails closed after this long.
/// Healthy drain shows root or byte progress within seconds; the timeout only
/// brands genuine wedges (no rootable evidence, retirement stalled).
const RETAINED_WEDGE_TIMEOUT: Duration = Duration::from_secs(180);

/// High-water deferral supervision for the shared retained budget. The
/// pre-cutover near-cap fatal assumed speculation was optional and a full
/// budget wedged the only sealing engine; post-cutover retained execution is
/// the only engine AND root application drains the budget, so approaching the
/// cap restricts selection to root-progress work. Fail-closed survives as the
/// sustained wedge: at high water, applied root unchanged, retained bytes not
/// falling. One root-progress admission per applied-root advance keeps
/// execution charges from starving the writer's own required root-application
/// reservation at the cap (the 2026-09-08 b203e4a P1 race: root validation
/// lost the last 11 MB at 8587055697 of 8589934592).
#[derive(Default)]
pub(crate) struct RetentionGuard {
    confirmation_path: ConfirmationPath,
    since: Option<Instant>,
    root: Slot,
    bytes: u64,
    /// Applied root at the last high-water root-progress admission; the
    /// admission valve closes until the root advances or pressure resets.
    admitted_at_root: Option<Slot>,
}

/// Compact, budgeted metadata only. The reverse path is built incrementally;
/// no execution is admitted until it reaches an authenticated retained parent.
#[derive(Default)]
struct ConfirmationPath {
    target: Option<crate::replay_admission::Certificate>,
    root: Slot,
    path: Vec<bm_shred::CompletedSlotVersion>,
    ready: bool,
    charge: Option<crate::overlay::RetainedCharge>,
}

enum ConfirmationSelection {
    Fallback,
    Wait,
    Exact(bm_shred::CompletedSlotVersion),
}

impl ConfirmationPath {
    fn select(
        &mut self,
        window: &ShredWindow,
        driver: &ReplayDriver,
        frozen: &crate::frozen_banks::FrozenBanks,
        commitment: &Mutex<CommitmentTracker>,
    ) -> Result<ConfirmationSelection, ReplayFeedError> {
        let root = driver.applied_root();
        let (target, speculative, confirmed_tip) = {
            let tracker = commitment.lock().unwrap();
            if let Some(reason) = tracker.evidence_failure_reason() {
                return Err(ReplayFeedError::RetainedInvariant(reason));
            }
            let Some(admission) = &tracker.admission else {
                return Ok(ConfirmationSelection::Fallback);
            };
            (
                admission.next_target(root),
                admission.speculative,
                admission.executed_tip(root),
            )
        };
        if self.target != target || self.root != root {
            self.path.clear();
            self.ready = false;
            self.target = target;
            self.root = root;
        }
        let Some(target) = target else {
            window.set_confirmation_repair(None);
            return Ok(if speculative {
                ConfirmationSelection::Fallback
            } else {
                ConfirmationSelection::Wait
            });
        };
        if self.charge.is_none() {
            match driver
                .store
                .reserve_retained_bytes(crate::observer::MAX_OBSERVER_BANKS as u64 * 512)
            {
                Ok(charge) => self.charge = Some(charge),
                Err(OverlayError::RetentionExceeded { .. }) => {
                    return Ok(ConfirmationSelection::Wait);
                }
                Err(error) => return Err(error.into()),
            }
        }
        let anchor = driver.current_bank_id();
        let retained = |slot, id| {
            (anchor.slot == slot && anchor.block_id == id)
                || frozen
                    .banks
                    .values()
                    .filter_map(|bank| bank.state.as_ref())
                    .any(|bank| bank.id.slot == slot && bank.id.block_id == id)
        };
        // Each visit validates at most four slots (each has a bounded number of
        // retained versions). Persist progress instead of rescanning long paths.
        for _ in 0..4 {
            if self.ready {
                break;
            }
            let (slot, id) = self
                .path
                .last()
                .map_or((target.slot, target.block_id), |m| {
                    (m.parent_slot, m.parent_block_id)
                });
            if retained(slot, id) {
                self.ready = true;
                break;
            }
            if slot <= root {
                return Err(ReplayFeedError::RetainedInvariant(
                    "certified ancestry conflicts with applied root",
                ));
            }
            window.set_confirmation_repair(Some((root, slot)));
            let mut found = None;
            for tag in window.completed_versions(slot) {
                match window.peek_slot_version(slot, tag) {
                    Ok(Some((metadata, _))) if metadata.block_id == id => {
                        found = Some(metadata);
                        break;
                    }
                    Err(error @ bm_shred::WindowError::Io(_)) => return Err(error.into()),
                    _ => {}
                }
            }
            let Some(metadata) = found else {
                return Ok(ConfirmationSelection::Wait);
            };
            if metadata.parent_slot >= metadata.slot {
                return Err(ReplayFeedError::RetainedInvariant(
                    "non-descending certified ancestry",
                ));
            }
            if self.path.len() >= crate::observer::MAX_OBSERVER_BANKS {
                return Err(ReplayFeedError::RetainedInvariant(
                    "certified ancestry metadata capacity",
                ));
            }
            self.path.push(metadata);
        }
        if !self.ready {
            return Ok(ConfirmationSelection::Wait);
        }
        while self
            .path
            .last()
            .is_some_and(|m| retained(m.slot, m.block_id))
        {
            self.path.pop();
        }
        let Some(metadata) = self.path.last().copied() else {
            return Ok(ConfirmationSelection::Wait);
        };
        if let Some(tip) = confirmed_tip {
            let parent_key = frozen
                .banks
                .iter()
                .find_map(|(key, bank)| {
                    bank.state
                        .as_ref()
                        .filter(|bank| {
                            bank.id.slot == metadata.parent_slot
                                && bank.id.block_id == metadata.parent_block_id
                        })
                        .map(|_| *key)
                })
                .or_else(|| {
                    (anchor.slot == metadata.parent_slot
                        && anchor.block_id == metadata.parent_block_id)
                        .then(|| driver.chain_head())
                });
            let Some(parent_key) = parent_key else {
                self.ready = false;
                return Ok(ConfirmationSelection::Wait);
            };
            let tip_id = frozen
                .banks
                .get(&tip)
                .and_then(|bank| bank.state.as_ref())
                .map(|bank| bank.id.block_id)
                .or_else(|| (tip == driver.chain_head()).then_some(anchor.block_id));
            let passes_tip = self
                .path
                .iter()
                .any(|m| m.slot == tip.0 && Some(m.block_id) == tip_id);
            if !passes_tip && parent_key != tip && !frozen.contains_ancestor(parent_key, tip) {
                return Err(ReplayFeedError::RetainedInvariant(
                    "certified ancestry conflicts with executed certificate",
                ));
            }
        }
        window.set_confirmation_repair(Some((root, metadata.slot)));
        if frozen
            .rejected_versions
            .contains_key(&(metadata.slot, metadata.version_tag))
            || frozen
                .rejected_candidates
                .contains_key(&(metadata.slot, metadata.version_tag))
        {
            return Err(ReplayFeedError::RetainedInvariant(
                "certified ancestry contains rejected payload",
            ));
        }
        Ok(ConfirmationSelection::Exact(metadata))
    }
}

impl RetentionGuard {
    /// Observe post-drain state. Returns true when the sustained-wedge
    /// timeout elapsed without root or retirement progress at high water.
    fn observe(&mut self, at_high_water: bool, root: Slot, bytes: u64, now: Instant) -> bool {
        if !at_high_water {
            self.since = None;
            self.admitted_at_root = None;
            return false;
        }
        let progressed = match self.since {
            None => true,
            Some(_) => root != self.root || bytes < self.bytes,
        };
        if progressed {
            self.since = Some(now);
            self.root = root;
            self.bytes = bytes;
            self.admitted_at_root = None;
            return false;
        }
        self.since
            .is_some_and(|since| now.duration_since(since) >= RETAINED_WEDGE_TIMEOUT)
    }

    /// At high water, root-progress work may execute only after the applied
    /// root advanced past the last such admission (or pressure reset): each
    /// admitted slot's freeze carries the vote evidence that moves the root,
    /// and one-at-a-time keeps the writer's required reservations solvent.
    fn may_admit_root_progress(&self, applied_root: Slot) -> bool {
        self.admitted_at_root
            .is_none_or(|admitted| applied_root > admitted)
    }

    fn note_root_progress_admission(&mut self, applied_root: Slot) {
        self.admitted_at_root = Some(applied_root);
    }
}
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
/// Default shutdown root-drain budget (Phase 5): fits inside the
/// `make stop` wrapper's 900 s wait (never escalated there) with margin
/// for the final flush; `BM_ROOT_DRAIN_TIMEOUT_SECS` overrides.
const ROOT_DRAIN_TIMEOUT_SECS: u64 = 840;

struct DagJob {
    transaction_locks: Vec<TransactionLocks>,
    svm_ns_by_transaction: Vec<u64>,
    _charge: crate::overlay::RetainedCharge,
}

struct DagResult {
    transaction_ns: u64,
    calc_ns: u64,
}

struct DagWork {
    job: DagJob,
    profile: SlotProfile,
}

fn calculate_dag(job: DagJob) -> DagResult {
    let start = Instant::now();
    let transaction_ns = critical_path_dag_ns(&job.transaction_locks, &job.svm_ns_by_transaction);
    DagResult {
        transaction_ns,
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
                work.profile.critical_path_dag_ns = result.transaction_ns;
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
                    work.profile.critical_path_dag_ns = result.transaction_ns;
                    work.profile.dag_calc_ns = result.calc_ns;
                    return Some(work.profile);
                }
                Err(TrySendError::Disconnected(mut work)) => {
                    tracing::error!(
                        "replay stats worker stopped; falling back to inline DAG calculation"
                    );
                    self.worker.take();
                    let result = calculate_dag(work.job);
                    work.profile.critical_path_dag_ns = result.transaction_ns;
                    work.profile.dag_calc_ns = result.calc_ns;
                    return Some(work.profile);
                }
            }
        }
        let result = calculate_dag(job);
        let mut profile = profile;
        profile.critical_path_dag_ns = result.transaction_ns;
        profile.dag_calc_ns = result.calc_ns;
        Some(profile)
    }

    fn finish(&mut self) {
        self.worker.take();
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
pub(crate) enum ReplayFeedError {
    #[error(transparent)]
    RootWrite(#[from] crate::observer_root::RootWriteError),
    #[error(transparent)]
    FrozenCapacity(#[from] crate::frozen_banks::FrozenCapacity),
    #[error(transparent)]
    BankEvidence(#[from] crate::frozen_banks::evidence::EvidenceError),
    #[error("bank-state integration: {0}")]
    BankState(String),
    #[error("retained bank invariant: {0}")]
    RetainedInvariant(&'static str),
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
    /// This is the legacy direct reconciliation error. Live selected-root
    /// mismatches propagate through typed `RootWrite::BankHashMismatch` with
    /// the same `bank_hash_mismatch` fatal reason.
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
    /// Shutdown root drain did not root the served confirmed obligation
    /// within `BM_ROOT_DRAIN_TIMEOUT_SECS`. No checkpoint is published and
    /// the store is not marked clean.
    #[error(
        "root drain timed out: frontier {frontier}, applied root {applied_root}, durable slot {durable_slot}"
    )]
    RootDrainTimeout {
        frontier: Slot,
        applied_root: Slot,
        durable_slot: Slot,
    },
    #[error("required input failed during root drain: {0}")]
    RootDrainInputFailed(&'static str),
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
pub(crate) struct SlotOutcome {
    entry_count: u64,
    tx_count: u64,
    profile: SlotProfile,
    /// bm's computed bank hash for this finalized slot.
    computed_hash: Hash,
    /// `(vote_account, voted_slot, attested_bank_hash)` harvested from this
    /// slot's vote txs. The vote account is the oracle's stake-weight key.
    votes: Vec<(Pubkey, Slot, Hash)>,
    identified_votes: Vec<crate::replay_admission::IdentifiedVote>,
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
    /// Nanoseconds inside the SVM account callback and its load count, including
    /// active scratch/retained-parent reads as well as the overlay/base path.
    /// This is not a measurement of base-cache-eligible reads alone.
    svm_load_ns: u64,
    svm_load_count: u64,
    /// Phase 0: the true-DAG critical path — the longest weighted (svm_ns)
    /// write-conflict chain through the slot. This is the execution floor the
    /// dataflow scheduler approaches. True-DAG ceiling = execute_svm_ns /
    /// critical_path_dag_ns.
    critical_path_dag_ns: u64,
    /// Admission and transaction lockset builds.
    /// dag_calc_ns: computing the transaction DAG after execute.
    transaction_locks_ns: u64,
    dag_calc_ns: u64,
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
        self.transaction_locks_ns = self
            .transaction_locks_ns
            .saturating_add(other.transaction_locks_ns);
        self.dag_calc_ns = self.dag_calc_ns.saturating_add(other.dag_calc_ns);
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
    /// instant the retained execution frontier advances in `run`; NOT reset per log
    /// interval. A long elapsed here is a benign confirmation wait, or — near
    /// `STALL_WEDGE_TIMEOUT` — a genuine wedge.
    last_advance_at: Instant,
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
    mut driver: ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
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
                    &mut driver,
                    filter,
                    initial,
                    tip,
                    commitment,
                    bridge,
                    exit,
                    fatal,
                    exec_threads,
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
    driver: &mut ReplayDriver,
    filter: ShredFilterState,
    initial: BTreeMap<Slot, Slot>,
    tip: Arc<AtomicU64>,
    commitment: Arc<Mutex<CommitmentTracker>>,
    bridge: Arc<Bridge>,
    exit: Arc<AtomicBool>,
    fatal: Arc<AtomicBool>,
    exec_threads: usize,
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
    // Shared execution workers: dataflow handlers borrow this persistent pool
    // per slot, then finalize_slot uses it for the lattice fold after they join.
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

    // The mutable borrow is acquired inside the owning thread, never in main.
    let mut writer = match crate::observer_root::ObserverRootWriter::enable(driver) {
        Ok(writer) => writer,
        Err(error) => {
            tracing::error!(%error, "observer authority acquisition failed");
            fatal_halt(&exit, &fatal, "observer_authority");
            return FeedExit::Fatal;
        }
    };
    let mut drain = None;
    let mut heal_cursor = head_slot;
    let mut retention = RetentionGuard::default();
    let mut wall = crate::wall_metrics::Wall::new("feed", crate::wall_metrics::FEED);
    let result = (|| -> Result<(), ReplayFeedError> {
        loop {
            wall.enter(0);
            counter!(REPLAY_HEARTBEAT).increment(1);
            if fatal.load(Ordering::Acquire) {
                return Err(ReplayFeedError::RootDrainInputFailed(
                    "required_worker_failed",
                ));
            }
            if exit.load(Ordering::Acquire) && drain.is_none() {
                drain = Some((Instant::now(), shutdown_obligation(&bridge, writer.root())?));
                bridge.stop_serving_banks();
            }
            writer.driver().store.check_flush_worker()?;
            let mut caught_up = false;
            wall.enter(1);
            for _ in 0..64 {
                match rx.try_recv() {
                    Ok(complete) => admit_completion(
                        complete,
                        &mut slots,
                        &mut slot_roots,
                        writer.driver(),
                        &bridge,
                        &mut stats,
                    )?,
                    Err(crossbeam_channel::TryRecvError::Empty) => {
                        caught_up = true;
                        break;
                    }
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        return Err(ReplayFeedError::RootDrainInputFailed(
                            "completion_channel_disconnected",
                        ));
                    }
                }
            }
            wall.enter(2);
            // Bounded drain-until-empty per iteration, mirroring the
            // completion channel above: a later bounded channel is a pressure
            // valve, not structural backlog.
            for _ in 0..64 {
                match shadow_votes.try_recv() {
                    Ok(batch) => ingest_shadow_votes(
                        batch,
                        writer.driver(),
                        &mut confirmed_chain.frozen,
                        &mut shadow,
                    ),
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        return Err(ReplayFeedError::RootDrainInputFailed(
                            "vote_listener_disconnected",
                        ));
                    }
                }
            }
            wall.enter(3);
            heal_completions(&mut slots, &window, writer.driver(), &mut heal_cursor);
            trim_slots(
                &mut slots,
                &mut slot_roots,
                writer.root().id.slot,
                &mut stats,
            );
            wall.enter(4);
            publish_repair_selection(
                &window,
                &mut confirmed_chain.frozen,
                &mut shadow,
                &commitment,
                writer.driver(),
                &mut observer_forks,
            )?;
            select_processed_bank(
                &bridge,
                &confirmed_chain.frozen,
                &mut shadow,
                &mut shadow_tower,
                &commitment,
            )?;
            wall.enter(5);
            apply_cluster_roots_with_pool(
                &mut writer,
                &bridge,
                &commitment,
                &mut confirmed_chain,
                &mut observer_forks,
                &mut shadow,
                &mut shadow_tower,
                drain.as_mut().map(|(_, obligation)| obligation),
                Some(&exec_pool),
            )?;
            wall.enter(3);
            maintain_window_root(
                &window,
                &filter,
                writer.driver(),
                &mut confirmed_chain.frozen,
                &mut shadow,
                &commitment,
                &mut observer_forks,
            )?;
            // Root adoption reconstructs the program cache graph. Restore spool
            // and repaired edges independently of vote processing.
            seed_fork_ancestry_from_spool(&slots, &writer.driver().fork_graph);
            if let Some((started, obligation)) = &mut drain {
                if obligation.rooted && caught_up {
                    return Ok(());
                }
                if started.elapsed() >= root_drain_timeout {
                    return Err(ReplayFeedError::RootDrainTimeout {
                        frontier: obligation.key.0,
                        applied_root: writer.root().id.slot,
                        durable_slot: writer.driver().store.base().bank_slot(),
                    });
                }
            }
            let mut executed = false;
            for _ in 0..4 {
                if drain.is_none() && exit.load(Ordering::Acquire) {
                    break;
                }
                wall.enter(6);
                let outcome = run_speculative_step(
                    &slots,
                    &window,
                    writer.driver(),
                    &pool,
                    &exec_pool,
                    exec_thread_count,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    &commitment,
                    &bridge,
                    &mut confirmed_chain,
                    &mut retention,
                )?;
                if let Some(mut outcome) = outcome {
                    executed = true;
                    stats.slots_replayed += 1;
                    stats.entries_replayed += outcome.entry_count;
                    stats.transactions_replayed += outcome.tx_count;
                    stats.last_advance_at = Instant::now();
                    if let Some(profile) =
                        dag.submit(outcome.dag_job.take().unwrap(), outcome.profile)
                    {
                        stats.profile.add(profile);
                    }
                }
                // Apply roots between banks so capacity never requires a fifth
                // execution before newly available root evidence is adjudicated.
                wall.enter(5);
                apply_cluster_roots_with_pool(
                    &mut writer,
                    &bridge,
                    &commitment,
                    &mut confirmed_chain,
                    &mut observer_forks,
                    &mut shadow,
                    &mut shadow_tower,
                    drain.as_mut().map(|(_, obligation)| obligation),
                    Some(&exec_pool),
                )?;
                wall.enter(3);
                maintain_window_root(
                    &window,
                    &filter,
                    writer.driver(),
                    &mut confirmed_chain.frozen,
                    &mut shadow,
                    &commitment,
                    &mut observer_forks,
                )?;
            }
            wall.enter(0);
            filter.set_max_slot(forward_prefilter_max(
                tip.load(Ordering::Relaxed),
                writer.root().id.slot,
            ));
            // Sustained-wedge supervision: fail closed only when the budget
            // sits at high water with no root advance and no charge release.
            let retained = writer.driver().store.retained_bytes();
            let high_water = retained_high_water(writer.driver().store.retained_limit());
            if retention.observe(
                retained >= high_water,
                writer.root().id.slot,
                retained,
                Instant::now(),
            ) {
                return Err(confirmed_chain
                    .frozen
                    .capacity_error(&writer.driver().store, "retained_wedge")
                    .into());
            }
            wall.enter(7);
            crate::store_access::poll();
            maybe_log(&mut stats, &slots, writer.driver(), writer.oracle(), &tip);
            observer_forks.emit_metrics(writer.driver().store.retained_bytes());
            emit_confirmed_chain_metrics(&confirmed_chain, writer.driver());
            wall.flush();
            if !executed && caught_up {
                wall.enter(8);
                std::thread::sleep(RECV_TIMEOUT);
            }
        }
    })();
    if result.is_ok() {
        wall.outcome("ok");
    }
    drop(wall);
    crate::store_access::finish();
    flush_metrics(
        &mut stats,
        &slots,
        writer.driver(),
        writer.oracle(),
        &tip,
        &mut dag,
    );
    match result.and_then(|()| {
        if fatal.load(Ordering::Acquire) {
            return Err(ReplayFeedError::RootDrainInputFailed(
                "required_worker_failed",
            ));
        }
        writer.finish().map_err(ReplayFeedError::from)
    }) {
        Ok(()) if !fatal.load(Ordering::Acquire) => FeedExit::CleanCheckpointQueued,
        result => {
            if let Err(error) = result {
                tracing::error!(%error, "observer feed failed; checkpoint refused");
                fatal_halt(&exit, &fatal, fatal_reason(&error));
            }
            bridge.stop_serving_banks();
            if let Err(error) = driver.store.base().record_fatal_exit() {
                tracing::error!(%error, "failed to mark store terminal");
            }
            FeedExit::Fatal
        }
    }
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

/// Stable, low-cardinality `bm_fatal{reason=…}` label for a feed error.
pub(crate) fn fatal_reason(error: &ReplayFeedError) -> &'static str {
    match error {
        ReplayFeedError::RootWrite(crate::observer_root::RootWriteError::BankHashMismatch {
            ..
        }) => "bank_hash_mismatch",
        ReplayFeedError::RootWrite(_) => "observer_root_write",
        ReplayFeedError::FrozenCapacity(_) => "retained_capacity_stalled",
        ReplayFeedError::BankEvidence(_) => "bank_evidence",
        ReplayFeedError::BankState(_) => "bank_state_integration",
        ReplayFeedError::RetainedInvariant(_) => "retained_bank_invariant",
        ReplayFeedError::BankHashMismatch { .. } => "bank_hash_mismatch",
        ReplayFeedError::SlotReplayPanicked { .. } => "svm_panic",
        ReplayFeedError::BlockVerify { .. } => "block_verify",
        ReplayFeedError::RootDrainTimeout { .. } => "root_drain_timeout",
        ReplayFeedError::RootDrainInputFailed(reason) => reason,
        ReplayFeedError::Transaction(_) => "transaction",
        ReplayFeedError::Overlay(_) => "overlay",
        ReplayFeedError::Window(_) => "window",
    }
}

pub(crate) struct ShutdownObligation {
    pub(crate) key: (Slot, Hash),
    pub(crate) rooted: bool,
}

pub(crate) fn shutdown_obligation(
    bridge: &Bridge,
    root: &crate::driver::FrozenBank,
) -> Result<ShutdownObligation, ReplayFeedError> {
    let pin = bridge
        .pin_bank(bm_bridge::Commitment::Confirmed)
        .map_err(|_| ReplayFeedError::RetainedInvariant("shutdown lacks served confirmed bank"))?;
    let key = (
        pin.bank.slot(),
        Hash::new_from_array(pin.bank.identity().bank_hash),
    );
    if key.0 < root.id.slot || (key.0 == root.id.slot && key.1 != root.hash) {
        return Err(ReplayFeedError::RetainedInvariant(
            "served confirmed bank conflicts with root",
        ));
    }
    Ok(ShutdownObligation {
        key,
        rooted: key == (root.id.slot, root.hash),
    })
}

fn admit_completion(
    complete: SlotComplete,
    slots: &mut BTreeMap<Slot, Slot>,
    slot_roots: &mut BTreeMap<Slot, Hash>,
    driver: &ReplayDriver,
    bridge: &Bridge,
    stats: &mut FeedStats,
) -> Result<(), ReplayFeedError> {
    stats.completed_slots_seen += 1;
    if complete.slot <= driver.applied_root() {
        stats.stale_sets += 1;
        return Ok(());
    }
    if let Some(parent) = slots.get(&complete.slot) {
        match classify_completion(
            slot_roots.get(&complete.slot).copied(),
            *parent,
            complete.parent_slot,
            complete.merkle_root,
        ) {
            CompletionClass::Record => {
                slot_roots.insert(complete.slot, complete.merkle_root);
            }
            CompletionClass::SiblingEvidence => stats.sibling_completions += 1,
            CompletionClass::CorruptAmbiguousParent => {
                return Err(ReplayFeedError::RetainedInvariant(
                    "one completed block version reported two parents",
                ));
            }
        }
    } else {
        slots.insert(complete.slot, complete.parent_slot);
        slot_roots.insert(complete.slot, complete.merkle_root);
    }
    driver
        .fork_graph
        .write()
        .unwrap()
        .insert_edge(complete.slot, complete.parent_slot);
    bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
        complete.slot,
        complete.parent_slot,
        SlotPhase::WindowComplete,
    )));
    Ok(())
}

fn heal_completions(
    slots: &mut BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    cursor: &mut Slot,
) {
    // Single-shot completion hints can be lost to a prior cap. Sweep bounded
    // chunks over the entire admission span, not a vote-relative window.
    let root = driver.applied_root();
    let high = slots
        .last_key_value()
        .map_or(root.saturating_add(1024), |(&slot, _)| slot);
    *cursor = (*cursor).max(root);
    for _ in 0..128 {
        *cursor = if *cursor >= high {
            root.saturating_add(1)
        } else {
            cursor.saturating_add(1)
        };
        if !slots.contains_key(cursor)
            && let Some(parent) = window.completed_slot_parent(*cursor)
        {
            slots.insert(*cursor, parent);
            driver
                .fork_graph
                .write()
                .unwrap()
                .insert_edge(*cursor, parent);
        }
    }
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
    let key = if tracker.admission.is_some() {
        tracker
            .confirmed_hash(slot)
            .map(|hash| (slot, hash))
            .filter(|key| frozen.banks.contains_key(key))
    } else {
        frozen.at_slot(slot)
    };
    if let Some(key) = key {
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
pub(crate) fn select_processed_bank(
    bridge: &Bridge,
    frozen: &crate::frozen_banks::FrozenBanks,
    shadow: &mut crate::shadow::ShadowSelector,
    tower: &mut crate::shadow::ShadowTower,
    commitment: &Mutex<CommitmentTracker>,
) -> Result<(), ReplayFeedError> {
    // Sample every live Tower selection attempt, including vetoed attempts;
    // periodic metric emission must not determine which transitions are seen.
    shadow.record_selection();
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

/// Resolve the selected bank's actual vote root through exact frozen ancestry.
/// Missing source/ancestry defers under the shared retention bound, never clamps.
///
/// Split-root contract (agave parity, 2026-09-08 audit): durability and
/// retirement follow the HIGHER of the cluster supermajority root and the
/// simulated tower's local 31-lockout root (pinned `handle_votable_bank`
/// roots at the LOCAL tower's cadence — identically for non-voting
/// observers — because rooting needs only a votable bank and rooting frees
/// memory; `highest_super_majority_root` is a read-side ancestor floor).
/// The served finalized pin, cluster-finalized view and its gauges advance
/// only with an exact supermajority-root snapshot on authenticated ancestry.
/// Unlike Agave's BankForks, the registry does not retain a historical serving
/// floor below its root; unavailable older finality preserves the last valid pin.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) fn apply_cluster_roots(
    writer: &mut crate::observer_root::ObserverRootWriter<'_>,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    forks: &mut crate::observer::ObserverForks,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    obligation: Option<&mut ShutdownObligation>,
) -> Result<(), ReplayFeedError> {
    apply_cluster_roots_with_pool(
        writer,
        bridge,
        commitment,
        confirmed_chain,
        forks,
        shadow,
        shadow_tower,
        obligation,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_cluster_roots_with_pool(
    writer: &mut crate::observer_root::ObserverRootWriter<'_>,
    bridge: &Bridge,
    commitment: &Mutex<CommitmentTracker>,
    confirmed_chain: &mut crate::confirmed::ConfirmedChain,
    forks: &mut crate::observer::ObserverForks,
    shadow: &mut crate::shadow::ShadowSelector,
    shadow_tower: &mut crate::shadow::ShadowTower,
    obligation: Option<&mut ShutdownObligation>,
    exec_pool: Option<&ThreadPool>,
) -> Result<(), ReplayFeedError> {
    // This lock serializes fresh crossings, root evidence and authorization.
    let mut wall = crate::wall_metrics::Wall::new("root", crate::wall_metrics::ROOT);
    // Wait and shutdown use exactly this path, not a cached chain-only check.
    let mut tracker = commitment.lock().unwrap();
    if let Some(reason) = tracker.evidence_failure_reason() {
        tracker.emit_retention_metrics();
        tracing::error!(
            reason,
            retained_bytes = writer.driver().store.retained_bytes(),
            "required confirmation evidence failure reached root application"
        );
        return Err(ReplayFeedError::BankState(format!(
            "required frozen-bank confirmation evidence exceeded capacity ({reason})"
        )));
    }
    publish_confirmed_bank(bridge, &confirmed_chain.frozen, &tracker)?;
    let from = writer.root().id.slot;
    let supermajority = tracker.supermajority_root();
    let frozen = &confirmed_chain.frozen;
    let prior = (from, writer.root().hash);
    // Finality can catch up to the already applied root without another tower
    // eviction. Authenticate the evidence source before retiring this snapshot.
    // Older roots absent from the registry cannot be reconstructed from current
    // bytes: retain the last valid served pin rather than guessing a history.
    if supermajority == from
        && bridge
            .pin_bank(bm_bridge::Commitment::Finalized)
            .map_or(true, |pin| pin.bank.slot() < supermajority)
        && tracker
            .root_source_bank()
            .is_some_and(|source| frozen.path(source, prior).is_some())
    {
        publish_rooted_finalized(
            bridge,
            writer.root().bank_snapshot()?,
            shadow_tower.processed_slot(),
        )?;
    }
    // Local-root parity: apply at the tower's eviction root when it leads
    // cluster finality (the common case during catch-up, where the
    // supermajority root observed in replayed vote accounts trails the
    // frontier by the full lag). Otherwise apply the supermajority root.
    let authorization = match shadow_tower.tower_root() {
        Some(tower) if tower.root > supermajority.max(from) => {
            crate::observer_root::RootAuthorization::Tower { voted: tower.voted }
        }
        _ => crate::observer_root::RootAuthorization::Supermajority,
    };
    let target = match authorization {
        crate::observer_root::RootAuthorization::Tower { .. } => {
            shadow_tower
                .tower_root()
                .expect("authorization matched a tower root")
                .root
        }
        crate::observer_root::RootAuthorization::Supermajority => supermajority,
    };
    if target <= from {
        wall.outcome("no_target");
        return Ok(());
    }
    let source_key = match authorization {
        crate::observer_root::RootAuthorization::Tower { voted } => Some(voted),
        crate::observer_root::RootAuthorization::Supermajority => tracker.root_source_bank(),
    };
    let Some(source_key) = source_key else {
        wall.outcome("deferred");
        return Ok(());
    };
    let Some(source) = frozen
        .banks
        .get(&source_key)
        .and_then(|bank| bank.state.clone())
    else {
        wall.outcome("deferred");
        return Ok(());
    };
    let Some(source_path) = frozen.path(source_key, prior) else {
        wall.outcome("deferred");
        return Ok(());
    };
    let Some(key) = source_path.iter().copied().find(|key| key.0 == target) else {
        wall.outcome("deferred");
        return Ok(());
    };
    let Some(state) = frozen.banks[&key].state.clone() else {
        wall.outcome("deferred");
        return Ok(());
    };
    let path = frozen
        .path(key, prior)
        .ok_or(ReplayFeedError::RetainedInvariant(
            "root ancestry disappeared",
        ))?;
    if let Some(obligation) = obligation.as_ref()
        && !obligation.rooted
        && target >= obligation.key.0
        && !path.contains(&obligation.key)
    {
        return Err(ReplayFeedError::RetainedInvariant(
            "selected root excludes served confirmed obligation",
        ));
    }
    let banks: Vec<_> = frozen
        .banks
        .values()
        .filter_map(|bank| bank.state.clone())
        .collect();
    tracing::info!(
        from,
        target,
        supermajority,
        path_len = path.len(),
        authorization = ?authorization,
        retained_bytes = writer.driver().store.retained_bytes(),
        "applying root"
    );
    wall.enter(1);
    writer.apply_authorized_root(&state, &source, &banks, &tracker, authorization)?;
    wall.enter(2);
    if let Some(obligation) = obligation {
        obligation.rooted |= path.contains(&obligation.key);
    }
    if let Some(served) = path.iter().copied().find(|key| key.0 == supermajority) {
        // Publish the final representation once. Bridge deliberately ignores
        // same-identity replacements, so publishing the old root delta first
        // would keep its old anchor alive despite a later rebase/republish.
        let snapshot = if served == key {
            writer.root().bank_snapshot()?
        } else {
            frozen.banks[&served]
                .snapshot
                .clone()
                .ok_or(ReplayFeedError::RetainedInvariant(
                    "finalized ancestor has no immutable snapshot",
                ))?
        };
        publish_rooted_finalized(bridge, snapshot, shadow_tower.processed_slot())?;
    }
    // Publish the exact submitted winner deltas, including zero-lamport deletes.
    // The driver's canonical publication stash is deliberately not consulted.
    for bank in &path {
        let frozen_bank = frozen.banks[bank].state.as_ref().unwrap();
        if bridge.accounts_hub.subscriber_count() != 0 {
            let writes = frozen_bank
                .accounts
                .root_delta()
                .iter()
                .map(|(key, delta)| {
                    (
                        *key,
                        match delta {
                            crate::observer::ScratchDelta::Write(account) => account.clone(),
                            crate::observer::ScratchDelta::Delete => {
                                solana_account::AccountSharedData::default()
                            }
                        },
                    )
                })
                .collect();
            let mut updates = bridge_account_updates(writes);
            updates.sort_unstable_by_key(|update| update.pubkey);
            bridge.publish_account_updates(bank.0, &mut updates);
        }
        bridge.view.set_root_slot(bank.0);
        bridge.hub.publish(BridgeEvent::Slot(SlotEvent::with_parent(
            bank.0,
            frozen.banks[bank].parent.0,
            SlotPhase::Rooted,
        )));
    }
    if shadow.contains(key) {
        shadow.on_root(key.0, key.1);
    }
    shadow_tower.set_root(target);
    writer.driver().fork_graph.write().unwrap().set_root(target);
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
    wall.enter(3);
    confirmed_chain.frozen.retire(key)?;
    // Replace the retained root's old account chain with the writer's new anchor.
    // Execution parents resolve through this registry, not ObserverForks' stale Arc.
    // Preserve the old execution's version tag: the NEXT retirement needs it
    // to mark the registry entry dead — a cleared tag leaks the bank's view
    // and its scratch charges (+35 MB per application, measured 2026-09-08).
    let root = confirmed_chain.frozen.banks.get_mut(&key).unwrap();
    let retired_tag = root
        .execution
        .as_ref()
        .map(|execution| execution.metadata.version_tag);
    root.state = Some(writer.root().clone());
    root.snapshot = Some(writer.root().bank_snapshot()?);
    root.execution = None;
    root.retired_tag = retired_tag.or(root.retired_tag);
    root.selection_charge = None;
    drop((banks, source, state));
    forks.refresh_rebased_execution(key, None);
    retire_rooted_execution(writer.driver(), forks, &mut confirmed_chain.frozen)?;
    wall.enter(4);
    writer.rebase_descendants_with_pool(&mut confirmed_chain.frozen, forks, exec_pool)?;
    wall.enter(5);
    confirmed_chain.retire_below(target);
    tracker.note_applied_root(target);
    match authorization {
        crate::observer_root::RootAuthorization::Supermajority => {
            counter!(ROOT_APPLIED_SUPERMAJORITY_TOTAL).increment(1);
        }
        crate::observer_root::RootAuthorization::Tower { .. } => {
            counter!(ROOT_APPLIED_TOWER_TOTAL).increment(1);
        }
    }
    gauge!(APPLIED_ROOT_LEAD_SLOTS).set(target.saturating_sub(supermajority) as f64);
    wall.outcome("applied");
    Ok(())
}

/// Caller supplies an authenticated, durably applied bank, never a slot-only
/// watermark. External readers keep their original immutable snapshot.
fn publish_rooted_finalized(
    bridge: &Bridge,
    snapshot: Arc<bm_bridge::BankSnapshot>,
    processed_slot: Slot,
) -> Result<(), ReplayFeedError> {
    let slot = snapshot.slot();
    if bridge
        .pin_bank(bm_bridge::Commitment::Finalized)
        .is_ok_and(|pin| pin.bank.slot() >= slot)
    {
        return Ok(());
    }
    bridge
        .publish_bank(bm_bridge::Commitment::Finalized, snapshot.clone(), None)
        .map_err(|_| ReplayFeedError::RetainedInvariant("invalid finalized selection"))?;
    bridge.view.advance_cluster_finalized_slot(slot);
    gauge!(CLUSTER_FINALIZED_TIP).set(slot as f64);
    gauge!(CLUSTER_FINALIZED_LAG_SLOTS).set(processed_slot.saturating_sub(slot) as f64);
    if bridge
        .pin_bank(bm_bridge::Commitment::Confirmed)
        .map_or(true, |pin| pin.bank.slot() < slot)
    {
        bridge
            .publish_bank(bm_bridge::Commitment::Confirmed, snapshot, None)
            .map_err(|_| ReplayFeedError::RetainedInvariant("invalid confirmed selection"))?;
    }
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
        if tracker.evidence_failed() {
            return;
        }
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
    let frontier = bridge
        .pin_bank(bm_bridge::Commitment::Processed)
        .map_or(bridge.view.root_slot(), |pin| pin.bank.slot());
    ::metrics::counter!(CLUSTER_CONFIRMED_TOTAL).increment(slots.len() as u64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_TIP).set(tip as f64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_PENDING).set(pending as f64);
    ::metrics::gauge!(CLUSTER_CONFIRMED_LAG_SLOTS).set(frontier.saturating_sub(tip) as f64);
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
/// as evidence (`bm_replay_confirmed_violation_total`, one per sync with new
/// ambiguity); root application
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
    let (crossings, exact): (Vec<(Slot, Hash)>, bool) = {
        let tracker = commitment.lock().unwrap();
        (
            tracker.confirmed_entries().collect(),
            tracker.admission.is_some(),
        )
    };
    let epoch_schedule = driver.epoch_schedule();
    let base_epoch = epoch_schedule.get_epoch(driver.current_slot());
    // Served-bank resolution (slot-keyed visibility): the attested-exact
    // frozen bank, else bm's canonical chain bank, else the first frozen
    // sibling version. Unresolved slots stay pending (fail-closed).
    let frozen = std::mem::take(&mut confirmed_chain.frozen);
    let resolve = |slot: Slot,
                   attested: Hash|
     -> Option<bm_parity::vendored::heaviest_subtree_fork_choice::SlotHashKey> {
        if exact {
            frozen
                .banks
                .contains_key(&(slot, attested))
                .then_some((slot, attested))
        } else {
            frozen.at_slot(slot)
        }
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
    gauge!(crate::metrics::RETAINED_LIMIT).set(driver.store.retained_limit() as f64);
    gauge!(crate::metrics::UNROOTED_SPAN_SLOTS)
        .set(driver.current_slot().saturating_sub(driver.applied_root()) as f64);
    gauge!(crate::metrics::FROZEN_BANK_COUNT).set(chain.frozen.banks.len() as f64);
    // Diagnostic per-owner breakdown of the same budget (admission
    // arithmetic unchanged): identifies the dominant retained-charge holder.
    for owner in crate::overlay::RetainedOwner::ALL {
        gauge!(crate::metrics::RETAINED_BYTES_OWNER, "owner" => owner.key())
            .set(driver.store.retained_owner_bytes(owner) as f64);
    }
    gauge!(crate::metrics::GOSSIP_RETAINED_ENTRIES).set(chain.frozen.gossip_len() as f64);
    let evidence = chain.frozen.evidence.stats();
    counter!(crate::metrics::IDENTITY_COMPUTED).absolute(evidence.computed);
    counter!(crate::metrics::IDENTITY_CANONICAL).absolute(evidence.canonical);
    counter!(crate::metrics::IDENTITY_ROOTED).absolute(evidence.rooted);
    counter!(crate::metrics::IDENTITY_DUPLICATE_DUMPED).absolute(evidence.duplicate_dumped);
    counter!(crate::metrics::IDENTITY_ORPHANED).absolute(evidence.orphaned);
    counter!(crate::metrics::IDENTITY_OVERCOST).absolute(evidence.overcost);
    gauge!(crate::metrics::IDENTITY_RETAINED).set(chain.frozen.evidence.len() as f64);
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
    // The pinned fatal wins over any duplicate-confirmed consumption below:
    // two distinct hashes both crossing 52% for one slot means the cluster
    // was split without a massive turbine failure
    // (core/src/replay_stage.rs:2660-2666 asserts; bm fails closed typed).
    if let Some((slot, latched, crossed)) = tracker.conflicting_duplicate_confirmed() {
        tracing::error!(
            slot,
            latched = %latched,
            crossed = %crossed,
            "conflicting duplicate-confirmed notification for an already-latched slot — not \
             possible without a massive turbine failure"
        );
        return Err(ReplayFeedError::RetainedInvariant(
            "conflicting duplicate-confirmed crossing",
        ));
    }
    let mut by_slot = BTreeMap::<Slot, Vec<(Slot, Hash)>>::new();
    for &key in frozen.banks.keys() {
        if key.0 > window.root() && shadow.contains(key) {
            by_slot.entry(key.0).or_default().push(key);
        }
    }
    for &(slot, _) in frozen.rejected_candidates.keys() {
        if slot > window.root() {
            by_slot.entry(slot).or_default();
        }
    }
    for (slot, mut keys) in by_slot {
        // An earlier height can dump this height's losing descendants.
        keys.retain(|key| frozen.banks.contains_key(key));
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
        } else if frozen
            .rejected_candidates
            .range((slot, Hash::default())..)
            .next()
            .is_some_and(|(key, _)| key.0 == slot)
        {
            frozen.duplicate_repairs.insert(slot, winner.1);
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
    // Reuse the bounded native-shaped discovery/duplicate repair path for a
    // certified target, including when our current complete version is wrong.
    // This expected BANK hash is not substituted for any shred/block identity.
    if let Some(target) = tracker
        .admission
        .as_ref()
        .and_then(|a| a.next_target(window.root()))
    {
        selection
            .duplicate_repairs
            .insert(target.slot, target.bank_hash);
    }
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
    for &(slot, tag) in frozen
        .rejected_versions
        .keys()
        .chain(frozen.rejected_candidates.keys())
    {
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

pub(crate) fn maintain_window_root(
    window: &ShredWindow,
    filter: &ShredFilterState,
    driver: &ReplayDriver,
    frozen: &mut crate::frozen_banks::FrozenBanks,
    shadow: &mut crate::shadow::ShadowSelector,
    commitment: &Mutex<CommitmentTracker>,
    forks: &mut crate::observer::ObserverForks,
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
        // Pruning invalidates the old root-qualified repair selection. Rebuild
        // from the authoritative post-root banks/HSF before another candidate
        // can run: otherwise sends and responses are refused throughout its
        // execution. Keep the window's fail-closed checks during this transition.
        publish_repair_selection(window, frozen, shadow, commitment, driver, forks)?;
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
    entries: bm_shred::CompletedSlotEntries,
    /// Only the peek that produced these entries (retrieval, validation and
    /// deserialization). Excludes discovery peeks and selection/admission work.
    take_slot_ns: u64,
    parent: Arc<crate::driver::FrozenBank>,
}

#[allow(clippy::too_many_arguments)]
fn select_speculative_work(
    slots: &BTreeMap<Slot, Slot>,
    window: &ShredWindow,
    driver: &ReplayDriver,
    forks: &mut crate::observer::ObserverForks,
    shadow: &crate::shadow::ShadowSelector,
    peeks: &mut usize,
    frozen: &crate::frozen_banks::FrozenBanks,
    root_progress_only: bool,
    mut exact: Option<bm_shred::CompletedSlotVersion>,
    confirmed_tip: Option<(Slot, Hash)>,
) -> Result<Option<SpeculativeWork>, ReplayFeedError> {
    // One discovery peek reserves the rest for execution selection. Cursor
    // advancement also caps cheap lookups over empty/known window slots.
    let directed = exact.is_some();
    let mut discovery_steps = if directed {
        0
    } else {
        SPECULATIVE_DISCOVERY_STEPS
    };
    while let Some((slot, tag)) =
        forks.next_discovery(slots, driver.current_slot(), &mut discovery_steps, |slot| {
            window.completed_versions(slot)
        })
    {
        if forks.known_candidate(slot, tag)
            || frozen.rejected_versions.contains_key(&(slot, tag))
            || frozen.rejected_candidates.contains_key(&(slot, tag))
        {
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
        let next = if directed {
            exact.take().map(|m| (m.slot, m.version_tag, Some(m)))
        } else {
            forks.next_pending(&mut selection_steps)
        };
        let Some((slot, tag, cached)) = next else {
            break;
        };
        if frozen.rejected_versions.contains_key(&(slot, tag))
            || frozen.rejected_candidates.contains_key(&(slot, tag))
        {
            continue;
        }
        let mut payload = None;
        let metadata = if let Some(metadata) = cached {
            metadata
        } else {
            *peeks += 1;
            let take_start = Instant::now();
            let taken = window
                .peek_slot_entry_batches(slot, tag)
                .map(|decoded| decoded.map(|entries| (entries.identity(), entries)));
            let take_slot_ns = elapsed_ns(take_start);
            match taken {
                Ok(Some((metadata, entries))) => {
                    forks.cache_metadata(metadata);
                    payload = Some((entries, take_slot_ns));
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
        let mut parents = frozen
            .banks
            .values()
            .filter_map(|bank| bank.state.as_ref())
            .filter(|bank| {
                bank.id.slot == metadata.parent_slot && bank.id.block_id == metadata.parent_block_id
            });
        let parent = parents.next().cloned();
        if parents.next().is_some() {
            return Err(ReplayFeedError::RetainedInvariant(
                "ambiguous protocol parent",
            ));
        }
        if root_progress_only {
            // High-water root-progress admission: the supermajority root's
            // evidence arrives through vote-account states in banks bm freezes
            // on the cluster-selected (vendored-HSF best) chain, so at high
            // water only children of that head may execute — one such freeze
            // jumps the root and retires the unrooted span, collapsing the
            // budget. Off-head branches wait below high water.
            let best = shadow.best();
            let extends_best = metadata.parent_slot == best.0
                && frozen
                    .banks
                    .get(&best)
                    .and_then(|bank| bank.state.as_ref())
                    .is_some_and(|bank| bank.id.block_id == metadata.parent_block_id);
            if !extends_best {
                continue;
            }
        }
        let current = driver.current_bank_id();
        let root_parent =
            current.slot == metadata.parent_slot && current.block_id == metadata.parent_block_id;
        if parent.is_none() && !root_parent {
            forks.retry_evicted_parent(&metadata);
            continue;
        }
        if !directed && let Some(tip) = confirmed_tip {
            let parent_key = parent
                .as_ref()
                .map_or(driver.chain_head(), |p| (p.id.slot, p.hash));
            if metadata.slot <= tip.0
                || (parent_key != tip && !frozen.contains_ancestor(parent_key, tip))
            {
                continue;
            }
        }
        if parent.as_ref().is_some_and(|parent| {
            parent.accounts.depth < frozen.depth_limit
                && !driver.retained_parent_eligible(parent, &metadata)
        }) {
            continue;
        }
        let (entries, take_slot_ns) = if let Some(payload) = payload {
            payload
        } else {
            if *peeks == SPECULATIVE_PEEKS_PER_WAIT {
                break;
            }
            *peeks += 1;
            let take_start = Instant::now();
            let taken = window
                .peek_slot_entry_batches(slot, tag)
                .map(|decoded| decoded.map(|entries| (entries.identity(), entries)));
            let take_slot_ns = elapsed_ns(take_start);
            match taken {
                Ok(Some((observed, entries))) => {
                    if observed != metadata {
                        return Err(ReplayFeedError::RetainedInvariant(
                            "cached candidate identity changed before execution",
                        ));
                    }
                    (entries, take_slot_ns)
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
            driver.pin_current_bank()?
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
            take_slot_ns,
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
pub(crate) fn run_speculative_step(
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
    retention: &mut RetentionGuard,
) -> Result<Option<SlotOutcome>, ReplayFeedError> {
    use crate::metrics::{SPECULATIVE_EXECUTED, SPECULATIVE_FAILED, SPECULATIVE_SKIPPED};
    let mut wall = crate::wall_metrics::Wall::new("candidate", crate::wall_metrics::CANDIDATE);
    driver.store.check_flush_worker()?;
    // Post-cutover high-water policy: retained execution is required, and the
    // drain valve (root application releasing the unrooted span) is fed by
    // vote-account states in newly frozen banks. Blanket deferral at the cap
    // closed that valve (the 2026-09-08 P1 wedge: root evidence stopped with
    // execution, nothing retired, budget pinned). Instead, selection at high
    // water continues restricted to children of the vendored-HSF best head,
    // ONE admission per applied-root advance: each admitted freeze carries the
    // vote evidence that moves the root, while the one-at-a-time valve keeps
    // execution charges from starving the writer's required root-application
    // reservation at the cap (the b203e4a P1 race). The feed's retention guard
    // still fails closed on a sustained true wedge.
    let root_progress_only =
        driver.store.retained_bytes() >= retained_high_water(driver.store.retained_limit());
    if root_progress_only && !retention.may_admit_root_progress(driver.applied_root()) {
        wall.outcome("high_water");
        counter!(SPECULATIVE_SKIPPED).increment(1);
        tracing::debug!(
            retained = driver.store.retained_bytes(),
            applied_root = driver.applied_root(),
            "root-progress admission waits for the next applied root"
        );
        return Ok(None);
    }
    if root_progress_only {
        tracing::debug!(
            retained = driver.store.retained_bytes(),
            "retained selection restricted to root-progress work at high water"
        );
    }
    if confirmed_chain.frozen.admission_full() {
        return Err(confirmed_chain
            .frozen
            .capacity_error(&driver.store, "frozen_registry")
            .into());
    }
    observer_forks.set_protected_tips(
        shadow_tower
            .last_voted()
            .into_iter()
            .chain(commitment.lock().unwrap().confirmed_slot())
            .collect(),
    );
    let directed = match retention.confirmation_path.select(
        window,
        driver,
        &confirmed_chain.frozen,
        commitment,
    )? {
        ConfirmationSelection::Exact(metadata) => Some(metadata),
        ConfirmationSelection::Fallback => None,
        ConfirmationSelection::Wait => {
            counter!(crate::metrics::ADMISSION_WAIT).increment(1);
            wall.outcome("confirmation_wait");
            return Ok(None);
        }
    };
    let mut peeks = 0;
    let confirmed_tip = commitment
        .lock()
        .unwrap()
        .admission
        .as_ref()
        .and_then(|a| a.executed_tip(driver.applied_root()));
    let selection = select_speculative_work(
        slots,
        window,
        driver,
        observer_forks,
        shadow,
        &mut peeks,
        &confirmed_chain.frozen,
        root_progress_only,
        directed,
        confirmed_tip,
    );
    #[cfg(test)]
    {
        observer_forks.last_visit_peeks = peeks;
    }
    let SpeculativeWork {
        metadata,
        entries,
        take_slot_ns,
        parent,
    } = match selection {
        Ok(Some(work)) => {
            if root_progress_only {
                retention.note_root_progress_admission(driver.applied_root());
            }
            work
        }
        Ok(None) => {
            if root_progress_only {
                counter!(SPECULATIVE_SKIPPED).increment(1);
            }
            wall.outcome("no_work");
            return Ok(None);
        }
        Err(ReplayFeedError::Overlay(error @ OverlayError::RetentionExceeded { .. })) => {
            driver.store.check_flush_worker()?;
            // Selection refusal under pressure is recoverable deferral: evict
            // optional work and let root application drain the budget. The
            // feed's retention guard owns the sustained-wedge fatal.
            observer_forks.evict_for_capacity();
            counter!(SPECULATIVE_SKIPPED).increment(1);
            tracing::debug!(%error, "optional retained admission deferred by capacity");
            wall.outcome("selection_capacity");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    // Selection is the bank boundary. Evidence arriving during payload discovery
    // gets another chance before a speculative bank starts execution.
    if directed.is_none()
        && commitment
            .lock()
            .unwrap()
            .admission
            .as_ref()
            .is_some_and(|a| a.next_target(driver.applied_root()).is_some())
    {
        return Ok(None);
    }
    let slot = metadata.slot;
    let root = metadata.version_tag;
    let started = Instant::now();
    counter!(crate::metrics::ADMISSION_EXECUTIONS, "mode" => if directed.is_some() { "confirmed_chain" } else { "speculative" }).increment(1);
    wall.enter(1);
    let result = driver.with_retained_parent(&parent, metadata, || {
        replay_slot(
            slot,
            metadata.parent_slot,
            entries,
            driver,
            pool,
            exec_pool,
            exec_threads,
            take_slot_ns,
        )
    });
    wall.enter(2);
    let mut disposition = "rejected";
    match result {
        Ok(Some(executed)) => {
            let mut outcome = executed.outcome;
            // The taxonomy's dead-bank arm: agave kills an over-cost block;
            // a speculative candidate dies with evidence instead of
            // freezing (the canonical chain above stays evidence-mode).
            if executed.overcost {
                if directed.is_some() {
                    return Err(ReplayFeedError::RetainedInvariant(
                        "certified ancestry exceeds block cost",
                    ));
                }
                confirmed_chain.frozen.reject_candidate(
                    metadata,
                    crate::observer::DeadClass::OverCost,
                    Some(outcome.computed_hash),
                    &driver.store,
                )?;
                window.take_slot_version(slot, root)?;
                counter!(REPLAY_COST_ACTUAL_REJECTED).increment(1);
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
                {
                    let mut tracker = commitment.lock().unwrap();
                    tracker.note_computed_bank(slot, metadata.block_id, bank.hash);
                    if let Some(reason) = tracker.evidence_failure_reason() {
                        return Err(ReplayFeedError::RetainedInvariant(reason));
                    }
                }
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
                // Phase 4: the sibling's freeze is a freeze notification
                // too — slot-keyed visibility publishes a crossing on bm's
                // sibling bank even before the canonical chain reaches the
                // slot (ambiguous lineages record as evidence; root
                // application adjudicates).
                let visible: Vec<_> = {
                    let mut tracker = commitment.lock().unwrap();
                    outcome
                        .identified_votes
                        .iter()
                        .filter(|_| first_observation)
                        .filter_map(|&vote| {
                            tracker
                                .observe_identified_vote(
                                    vote,
                                    crate::replay_admission::VoteSource::Replay,
                                )
                                .0
                        })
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
                wall.outcome("frozen");
                return Ok(Some(outcome));
            }
        }
        Err(error @ (ReplayFeedError::BlockVerify { .. } | ReplayFeedError::Transaction(_))) => {
            if directed.is_some() {
                return Err(error);
            }
            confirmed_chain.frozen.reject_candidate(
                metadata,
                crate::observer::DeadClass::ExecutionFailed,
                None,
                &driver.store,
            )?;
            window.take_slot_version(slot, root)?;
            observer_forks.mark_dead(slot, root, crate::observer::DeadClass::ExecutionFailed);
            counter!(SPECULATIVE_FAILED).increment(1);
            tracing::warn!(slot, %root, %error, "speculative sibling bank died: replay error");
        }
        Ok(None) => {
            counter!(SPECULATIVE_SKIPPED).increment(1);
            disposition = "parent_deferred";
        }
        Err(ReplayFeedError::Overlay(error @ OverlayError::RetentionExceeded { .. })) => {
            // The scoped driver has fully restored canonical state and discarded
            // partial scratch. Do not falsely kill a valid block for pressure:
            // evict optional work and defer while roots drain; the feed's
            // retention guard owns the sustained-wedge fatal.
            drop(parent);
            driver.store.check_flush_worker()?;
            observer_forks.evict_for_capacity();
            counter!(SPECULATIVE_SKIPPED).increment(1);
            tracing::debug!(slot, %root, %error, "optional retained execution deferred by capacity");
            disposition = "execution_capacity";
        }
        // Storage, invariants and panics must reach supervision. The
        // scoped driver has restored canonical state before returning/rethrowing.
        Err(error) => return Err(error),
    }
    publish_repair_selection(
        window,
        &mut confirmed_chain.frozen,
        shadow,
        commitment,
        driver,
        observer_forks,
    )?;
    wall.outcome(disposition);
    Ok(None)
}

/// Legacy direct replay/test helper; live selected-root reconciliation belongs
/// to `ObserverRootWriter` and propagates `RootWrite` errors instead.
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

    #[cfg(test)]
    pub(crate) fn execution_pool(&self) -> &ThreadPool {
        &self.exec_pool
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

/// Live inputs retain the decoder's exact batch/identity ownership throughout
/// replay. The synthetic harness has no shred boundaries and supplies one batch.
pub(crate) enum ReplayEntryInput {
    Completed(bm_shred::CompletedSlotEntries),
    Harness(Vec<Entry>),
}

impl From<bm_shred::CompletedSlotEntries> for ReplayEntryInput {
    fn from(entries: bm_shred::CompletedSlotEntries) -> Self {
        Self::Completed(entries)
    }
}

impl From<Vec<Entry>> for ReplayEntryInput {
    fn from(entries: Vec<Entry>) -> Self {
        Self::Harness(entries)
    }
}

impl ReplayEntryInput {
    fn entries(&self) -> &[Entry] {
        match self {
            Self::Completed(input) => input.entries(),
            Self::Harness(entries) => entries,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn replay_slot(
    slot: Slot,
    parent_slot: Slot,
    input: impl Into<ReplayEntryInput>,
    driver: &ReplayDriver,
    pool: &ThreadPool,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    take_slot_ns: u64,
) -> Result<SlotOutcome, ReplayFeedError> {
    let input = input.into();
    if let ReplayEntryInput::Completed(decoded) = &input {
        let identity = decoded.identity();
        if identity.slot != slot || identity.parent_slot != parent_slot {
            return Err(ReplayFeedError::RetainedInvariant(
                "entry batch identity does not match replay slot",
            ));
        }
    }
    let entries = input.entries();
    let mut wall = crate::wall_metrics::Wall::new("slot", crate::wall_metrics::SLOT);
    let block_hash = final_entry_hash(slot, entries)?;
    let mut profile = SlotProfile {
        take_slot_ns,
        ..SlotProfile::default()
    };
    let entry_count = entries.len() as u64;
    let tx_count = entries
        .iter()
        .map(|entry| entry.transactions.len() as u64)
        .sum::<u64>();
    // Reserve before preparation creates verification/evidence buffers or native
    // sanitized transactions. This charge outlives execution and verification;
    // scheduler and DAG allocations retain their own independent reservations.
    let _preparation_charge = driver
        .store
        .reserve_retained_bytes(preparation_retained_bytes(entries)?)?;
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

    // Compact native PoH input lets sanitation consume the transactions. Compute
    // the pure complete-slot tick result while raw entries are available, but
    // retain its existing propagation point until RA-4 orchestration is aligned.
    let (ticks_per_slot, hashes_per_tick) = driver.tick_params(slot);
    let tick_result = verify_ticks(slot, parent_slot, entries, ticks_per_slot, hashes_per_tick);
    let poh_entries = entry::entries_to_verification_data(entries);
    let (provenance, entries, ranges) = match input {
        ReplayEntryInput::Completed(input) => {
            let (identity, generation, entries, ranges) = input.into_parts();
            (Some((identity, generation)), entries, ranges)
        }
        ReplayEntryInput::Harness(entries) => (None, entries, Vec::new()),
    };
    // Retain actual shred ranges/finality and identity through the scoped replay.
    // Harness input has one synthetic entry batch, never synthetic shred ranges.
    let _provenance = provenance;
    let entry_ranges: Vec<_> = if ranges.is_empty() {
        std::iter::once(0..entries.len()).collect()
    } else {
        ranges.iter().map(|range| range.entries.clone()).collect()
    };
    let mut entries = entries.into_iter();

    // Phase 1 — sanitize transactions and derive account locks after prepare_slot
    // populated the child SlotHashes needed for dynamic ALT loading.
    let mut votes = Vec::new();
    let mut entry_txs: Vec<Vec<ReplayTransaction>> = Vec::new();
    let mut positions = Vec::new();
    let mut transaction_locks: Vec<TransactionLocks> = Vec::new();
    let mut unverified = Vec::new();
    wall.enter(1);
    for range in entry_ranges {
        let sanitize_start = Instant::now();
        let batch = entries.by_ref().take(range.len()).collect();
        let prepared = sanitize_owned_batch(
            batch,
            range.start,
            &address_loader,
            &sanitize,
            pool,
            driver,
            &_preparation_charge,
        );
        profile.sanitize_verify_ns = profile
            .sanitize_verify_ns
            .saturating_add(elapsed_ns(sanitize_start));
        let prepared = prepared?;
        unverified.push(prepared.unverified_signatures);
        for (offset, entry) in prepared.entries.into_iter().enumerate() {
            if let EntryType::Transactions(txs) = entry {
                positions.extend((0..txs.len()).map(|index| (range.start + offset, index)));
                entry_txs.push(txs);
            }
        }
    }
    assert!(
        entries.next().is_none(),
        "validated ranges cover owned input"
    );

    wall.enter(2);

    // The asynchronous DAG job owns its locksets beyond the coordinator's life.
    let request_count = entry_txs
        .iter()
        .flatten()
        .map(|tx| tx.account_keys().len())
        .sum::<usize>();
    let dag_charge = driver.store.reserve_retained_bytes(
        (request_count as u64)
            .saturating_mul(512)
            .saturating_add(tx_count.saturating_mul(256)),
    )?;
    let locks_start = Instant::now();
    for tx in entry_txs.iter().flatten() {
        transaction_locks.push(TransactionLocks::from_transaction(tx));
    }
    profile.transaction_locks_ns = profile
        .transaction_locks_ns
        .saturating_add(elapsed_ns(locks_start));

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
    let poh_start_hash = exec_env.poh_start_hash();
    let mut svm_ns_by_transaction = vec![0u64; transaction_locks.len()];
    let cache_sample = crate::svm_metrics::CacheSample::new(
        driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone(),
    );
    wall.enter(3);
    let execution_result = std::thread::scope(|scope| -> Result<(), ReplayFeedError> {
        let verify_handle = scope.spawn(move || {
            verify_prepared_block(
                slot,
                tick_result,
                &poh_entries,
                &poh_start_hash,
                &unverified,
                pool,
            )
        });

        // Admit original entries first, then dispatch singleton transactions.
        // Keep transaction SVM weights in ledger order for the measured DAG.
        let execution = {
            let _join_tail = wall.enter_on_drop(4);
            execute_slot_dataflow(
                slot,
                driver,
                &exec_env,
                exec_pool,
                exec_threads,
                entry_txs,
                &positions,
                &mut svm_ns_by_transaction,
                &mut profile,
                &mut votes,
            )
        };
        // Includes the implicit scoped join on an execution error. Preserve the
        // existing error/panic precedence rather than changing verification policy.
        execution?;

        // Join block verification before freeze — agave joins its async verify
        // (`confirm_full_slot:1190-1195`) before `bank.freeze()`. A verify-thread
        // panic is itself a fatal halt (never a silent skip).
        verify_handle
            .join()
            .map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })??;
        Ok(())
    });
    // post_execute covers native cache sample emission and execution-result
    // propagation. Stage indices are labels, not chronological ordering.
    wall.enter(6);
    drop(cache_sample);
    execution_result?;
    // freeze includes DAG-job/outcome construction and vote projection as well
    // as finalize_slot; keep this scope through the successful return.
    wall.enter(5);
    let dag_job = DagJob {
        _charge: dag_charge,
        transaction_locks,
        svm_ns_by_transaction,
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
        driver.store.reserve_retained_as(
            crate::overlay::RetainedOwner::Selection,
            voters
                .saturating_mul(8192)
                .saturating_add(crate::observer::MAX_OBSERVER_BANKS as u64 * 256),
        )?,
    );
    let bank_vote_lockouts = driver.bank_vote_lockouts(slot);
    profile.finalize_slot_ns = elapsed_ns(finalize_start);

    wall.outcome("ok");
    Ok(SlotOutcome {
        selection_charge,
        entry_count,
        tx_count,
        profile,
        computed_hash,
        votes: votes
            .iter()
            .map(crate::replay_admission::IdentifiedVote::bank_vote)
            .collect(),
        identified_votes: votes,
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

/// One native transaction task handed to a handler.
#[cfg(test)]
struct ExecJob {
    /// Dense transaction index, separate from original raw-entry coordinates.
    id: usize,
    task: Task,
    entry_index: usize,
    transaction_index: usize,
}

/// A handler's result for one transaction: deltas from executing AND
/// committing it (S2 — the handler commits before signalling done, so commit runs
/// off the feed critical path). The feed only accumulates these + descheduling.
struct TransactionDone {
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
    votes: Vec<crate::replay_admission::IdentifiedVote>,
}

/// A handler's result and the identical native task handle.
#[cfg(test)]
struct ExecDone {
    id: usize,
    task: Task,
    outcome: Result<TransactionDone, ExecFail>,
}

#[cfg(test)]
type TransactionVotes = Vec<crate::replay_admission::IdentifiedVote>;

/// Typed handler failure. Optional speculation can refuse capacity, but every
/// panic is terminal, including a panic concurrent with a capacity error. The
/// feed's outer catch cannot reach handlers, so they catch and wake loaders here.
#[cfg(test)]
enum ExecFail {
    Replay(ReplayFeedError),
    Panicked,
    Cancelled,
}

#[cfg(test)]
type CompletionHook = Arc<dyn Fn(usize, bool) + Send + Sync>;

#[cfg(test)]
thread_local! {
    static TEST_LEGACY_EXECUTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Per-coordinator scheduling seam; never changes a handler's actual result.
    static TEST_COMPLETION_HOOK: std::cell::RefCell<Option<CompletionHook>> = const { std::cell::RefCell::new(None) };
    static TEST_HANDLER_LIFETIME_HOOK: std::cell::RefCell<Option<HandlerLifetimeHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
type HandlerLifetimeHook = Arc<dyn Fn(bool) + Send + Sync>;

#[cfg(test)]
struct HandlerLifetimeGuard(Option<HandlerLifetimeHook>);

#[cfg(test)]
impl HandlerLifetimeGuard {
    fn new(hook: Option<HandlerLifetimeHook>) -> Self {
        let guard = Self(hook);
        if let Some(hook) = &guard.0 {
            hook(true);
        }
        guard
    }
}

#[cfg(test)]
impl Drop for HandlerLifetimeGuard {
    fn drop(&mut self) {
        if let Some(hook) = &self.0 {
            hook(false);
        }
    }
}

/// Execute admitted transactions with the native FIFO on one fresh scoped
/// coordinator thread per slot, with scoped handlers on the persistent Rayon pool.
/// Handlers borrow the native task transaction and finish every commit effect
/// before returning the same Task. Only then does the coordinator deschedule it.
/// On failure dispatch stops, queued work cancels, and all dispatched tasks drain
/// before native buffered tasks are cleared after worker join. Thread spawning
/// adds work; this is not a claim that the additional coordinator is free.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
#[allow(dead_code)]
fn execute_slot_dataflow_legacy(
    slot: Slot,
    driver: &ReplayDriver,
    exec_env: &crate::driver::SlotExecEnv,
    exec_pool: &ThreadPool,
    exec_threads: usize,
    entry_txs: Vec<Vec<ReplayTransaction>>,
    positions: &[(usize, usize)],
    svm_ns_by_transaction: &mut [u64],
    profile: &mut SlotProfile,
    votes: &mut Vec<crate::replay_admission::IdentifiedVote>,
) -> Result<(), ReplayFeedError> {
    assert!(exec_threads > 0, "replay execution width must be positive");
    assert!(
        exec_threads <= exec_pool.current_num_threads(),
        "replay execution width exceeds supplied pool capacity"
    );
    if entry_txs.is_empty() {
        return Ok(());
    }

    // Reserve entry-admission and scheduler metadata before any delivery. Native
    // lock/drain/retry ordering runs inside the worker scope so a valid prefix
    // can be submitted before a later entry fails admission.
    let task_count = entry_txs.iter().map(Vec::len).sum::<usize>();
    let request_count = entry_txs
        .iter()
        .flatten()
        .map(|tx| tx.account_keys().len())
        .sum();
    let charge = driver
        .store
        .reserve_retained_bytes(crate::scheduler::retained_bytes(task_count, request_count))?;
    assert_eq!(positions.len(), task_count);
    #[cfg(test)]
    let completion_hook = TEST_COMPLETION_HOOK.with(|hook| hook.borrow().clone());
    #[cfg(test)]
    let lifetime_hook = TEST_HANDLER_LIFETIME_HOOK.with(|hook| hook.borrow().clone());
    let execute_start = Instant::now();
    let result = with_scheduler(exec_threads, charge, |sched| {
        let mut votes_by_transaction: Vec<Option<TransactionVotes>> =
            (0..task_count).map(|_| None).collect();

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
        let cancelled = AtomicBool::new(false);
        struct CancelOnExit<'a>(&'a AtomicBool);
        impl Drop for CancelOnExit<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        // The native coordinator stays on its dedicated thread. `scope`/`install`
        // would move this blocking receive loop onto a worker needed by handlers
        // (and deadlock at width one). Only handler closures enter the pool.
        let mut delivery_error = None;
        let mut result = exec_pool.in_place_scope(|scope| -> Result<(), ReplayFeedError> {
            // Owned here, so any return/spawn/receive unwind disconnects idle workers
            // BEFORE the scope joins them.
            let job_tx = job_tx;
            let _cancel_on_exit = CancelOnExit(&cancelled);
            for _ in 0..exec_threads {
                let job_rx = job_rx.clone();
                let done_tx = done_tx.clone();
                let program_cache = &program_cache;
                let loading_waiter = &loading_waiter;
                let panicked = &panicked;
                let cancelled = &cancelled;
                let dispatch = tracing::dispatcher::get_default(Clone::clone);
                #[cfg(test)]
                let completion_hook = completion_hook.clone();
                #[cfg(test)]
                let lifetime_hook = lifetime_hook.clone();
                scope.spawn(move |_| {
                        #[cfg(test)]
                        let _lifetime = HandlerLifetimeGuard::new(lifetime_hook);
                        let _dispatch = tracing::dispatcher::set_default(&dispatch);
                        let _svm_timings = crate::svm_metrics::WorkerTimings::new();
                    while let Ok(ExecJob { id, task, entry_index, transaction_index }) = job_rx.recv() {
                        // A handler runs on its own thread, outside the feed's
                        // outer catch_unwind, so catch SVM panics here and report
                        // them as fatal (never a silent skip). The handler both
                        // EXECUTES and COMMITS the transaction, so commit runs off
                        // the feed critical path; the commit is staged before
                        // `done` is sent, which the feed observes before it
                        // `finish`es the task and unblocks any dependent.
                        let outcome = if panicked.load(Ordering::Acquire) {
                            Err(ExecFail::Panicked)
                        } else if cancelled.load(Ordering::Acquire) {
                            Err(ExecFail::Cancelled)
                        } else {
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                let result = execute_and_commit_entry(driver, exec_env, slot, std::slice::from_ref(task.transaction()), Some(crate::driver::TransactionPosition { task_id: id, entry_index, transaction_index }));
                                if let Err(error) = &result {
                                    tracing::warn!(slot, entry_index, transaction_index, task_id = id, %error, "transaction execution/commit failed");
                                }
                                result
                            })) {
                                Ok(Ok(done)) => Ok(done),
                                Ok(Err(error)) => Err(ExecFail::Replay(error)),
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
                        #[cfg(test)]
                        if let Some(hook) = &completion_hook {
                            hook(id, false);
                        }
                        if done_tx.send(ExecDone { id, task, outcome }).is_err() {
                            break;
                        }
                        #[cfg(test)]
                        if let Some(hook) = &completion_hook {
                            hook(id, true);
                        }
                    }
                });
            }
            // Drop the feed's spare clones so workers observe disconnect once the
            // dispatch `job_tx` is dropped at slot end (and `done_rx` below is the
            // sole receiver).
            drop(job_rx);
            drop(done_tx);

            let delivery_start = Instant::now();
            let mut submitted = 0;
            let delivery = crate::delivery::deliver_batches(
                entry_txs,
                driver.tx_account_lock_limit(),
                |transactions, indexes| {
                    // Observe already completed execution errors at submission.
                    // Healthy pending work does not impose an execution barrier
                    // between batches.
                    while let Ok(done) = done_rx.try_recv() {
                        record_completion(
                            slot, sched, done, &cancelled, profile,
                            &mut votes_by_transaction, svm_ns_by_transaction,
                        )?;
                    }
                    assert_eq!(indexes.start, submitted);
                    submitted = indexes.end;
                    for tx in transactions {
                        sched.buffer(tx);
                    }
                    dispatch_runnable(sched, positions, &job_tx);
                    Ok(())
                },
            );
            profile.transaction_locks_ns = profile.transaction_locks_ns
                .saturating_add(elapsed_ns(delivery_start));
            delivery_error = delivery.err();
            // An admission failure does not cancel the already submitted prefix.
            // Drain it before branch restoration; an observed execution failure
            // still aborts further dispatch through the ordinary failure path.
            if cancelled.load(Ordering::Acquire) {
                return Err(delivery_error.take().expect("observed execution failure"));
            }
            dispatch_runnable(sched, positions, &job_tx);

            while !sched.is_done() {
                let done = done_rx.recv().expect("replay handler result channel");
                // Everything from here to the next `recv` is feed-thread-serial work
                // (S5): profile accumulation + finish + dispatch. The `recv` block
                // itself is parallel handler time and is deliberately excluded.
                let dispatch_start = Instant::now();
                record_completion(
                    slot, sched, done, &cancelled, profile,
                    &mut votes_by_transaction, svm_ns_by_transaction,
                )?;

                // Descheduling above made committed writes visible to dependents.
                dispatch_runnable(sched, positions, &job_tx);
                profile.feed_dispatch_ns = profile
                    .feed_dispatch_ns
                    .saturating_add(elapsed_ns(dispatch_start));
            }
            // All tasks done: disconnect handlers before scope join.
            drop(job_tx);
            Ok(())
        });
        // A concurrent capacity error may have reached the feed first. Once every
        // handler has joined, any panic must win over a recoverable slot refusal.
        // Match pinned unified-scheduler-pool::abort_or_accumulate_result_with_timings:
        // retain the first OBSERVED transaction error, not Rayon's input-order batch
        // reduction. bm-only precedence: shared faults > proven invalidity > pressure.
        for done in done_rx.try_iter() {
            sched.finish(done.task);
            if let Err(ExecFail::Replay(error)) = done.outcome {
                match error {
                    error @ ReplayFeedError::Transaction(_) => {
                        if matches!(
                            &result,
                            Err(ReplayFeedError::Overlay(
                                OverlayError::RetentionExceeded { .. }
                            ))
                        ) {
                            result = Err(error);
                        }
                    }
                    ReplayFeedError::Overlay(OverlayError::RetentionExceeded { .. }) => {}
                    error => result = Err(error),
                }
            }
        }
        assert!(!sched.has_running());
        if panicked.load(Ordering::Acquire) {
            return Err(ReplayFeedError::SlotReplayPanicked { slot });
        }
        driver.store.check_flush_worker()?;
        // Admission/submission selected its error before the drain. Terminal
        // faults retain their existing precedence over invalid input.
        if let Some(error) = delivery_error
            && (result.is_ok()
                || matches!(
                    result,
                    Err(ReplayFeedError::Transaction(_))
                        | Err(ReplayFeedError::Overlay(
                            OverlayError::RetentionExceeded { .. }
                        ))
                ))
        {
            result = Err(error);
        }
        result?;
        // Handlers complete out of order. Agave scans replayed entries in ledger
        // order; preserve that order so an equivocation cannot make first-threshold
        // hash latching scheduler-timing-dependent.
        for transaction_votes in votes_by_transaction {
            votes.extend(transaction_votes.expect("every scheduled transaction completed"));
        }
        Ok(())
    });
    // Include the extra coordinator spawn/join, native buffering, worker scope,
    // and native cleanup in the execution wall rather than treating them as free.
    profile.execute_ns = profile.execute_ns.saturating_add(elapsed_ns(execute_start));
    result.map_err(|_| ReplayFeedError::SlotReplayPanicked { slot })?
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn record_completion(
    slot: Slot,
    sched: &mut Scheduler,
    done: ExecDone,
    cancelled: &AtomicBool,
    profile: &mut SlotProfile,
    votes_by_transaction: &mut [Option<TransactionVotes>],
    svm_ns_by_transaction: &mut [u64],
) -> Result<(), ReplayFeedError> {
    let ExecDone { id, task, outcome } = done;
    sched.finish(task);
    let done = match outcome {
        Ok(done) => done,
        Err(ExecFail::Replay(error)) => {
            cancelled.store(true, Ordering::Release);
            return Err(error);
        }
        Err(ExecFail::Panicked) => {
            cancelled.store(true, Ordering::Release);
            return Err(ReplayFeedError::SlotReplayPanicked { slot });
        }
        Err(ExecFail::Cancelled) => unreachable!("cancellation follows observed failure"),
    };
    profile.execute_check_ns = profile.execute_check_ns.saturating_add(done.check_ns);
    profile.execute_svm_ns = profile.execute_svm_ns.saturating_add(done.svm_ns);
    profile.svm_load_ns = profile.svm_load_ns.saturating_add(done.load_ns);
    profile.svm_load_count = profile.svm_load_count.saturating_add(done.load_count);
    profile.commit_collect_ns = profile.commit_collect_ns.saturating_add(done.collect_ns);
    profile.execute_commit_ns = profile.execute_commit_ns.saturating_add(done.commit_ns);
    profile.apply_writes_ns = profile.apply_writes_ns.saturating_add(done.apply_ns);
    profile.apply_writes_calls = profile.apply_writes_calls.saturating_add(done.apply_calls);
    profile.staged_writes = profile.staged_writes.saturating_add(done.staged_writes);
    profile.vote_scan_ns = profile.vote_scan_ns.saturating_add(done.vote_scan_ns);
    assert!(votes_by_transaction[id].replace(done.votes).is_none());
    profile.execute_batches = profile.execute_batches.saturating_add(1);
    profile.exec_groups = profile.exec_groups.saturating_add(1);
    svm_ns_by_transaction[id] = done.svm_ns;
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
    position: Option<crate::driver::TransactionPosition>,
) -> Result<TransactionDone, ReplayFeedError> {
    let mut exec = driver.execute_entry_at(exec_env, slot, txs, position)?;
    let actual_cost_inputs = std::mem::take(&mut exec.actual_cost_inputs);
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
    for (index, units, loaded_bytes) in actual_cost_inputs {
        driver
            .admit_actual_cost(&txs[index], units, loaded_bytes)
            .map_err(solana_transaction_error::TransactionError::from)?;
    }
    Ok(TransactionDone {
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
    out: &mut Vec<crate::replay_admission::IdentifiedVote>,
) {
    for &index in &exec.successful_tx_indices {
        let tx = txs
            .get(index)
            .expect("successful transaction index must reference its entry");
        if tx.is_simple_vote_transaction()
            && let Some((voter, vote, _, _)) =
                solana_vote::vote_parser::parse_sanitized_vote_transaction(tx)
            && let Some(vote) = crate::replay_admission::IdentifiedVote::from_parsed(voter, &vote)
        {
            out.push(vote);
        }
    }
}

/// Dispatch native transaction tasks up to the concurrency cap. The scheduler
/// retains the same handles for descheduling, including unwind cleanup.
#[cfg(test)]
fn dispatch_runnable(
    sched: &mut Scheduler,
    positions: &[(usize, usize)],
    job_tx: &Sender<ExecJob>,
) {
    while let Some(task) = sched.pop_runnable() {
        let id = task.task_id() as usize;
        let (entry_index, transaction_index) = positions[id];
        job_tx
            .send(ExecJob {
                id,
                task,
                entry_index,
                transaction_index,
            })
            .expect("replay handler job channel");
    }
}

/// Bank::verify_transaction_with_serialized_message(HashOnly) at Agave c39d0733,
/// with BM's exact-bank AddressLoader. The public native constructor owns all
/// instruction limits, static metadata, dynamic loading and reserved-key handling.
fn create_replay_transaction(
    versioned_tx: solana_transaction::versioned::VersionedTransaction,
    serialized_message: &[u8],
    sanitize: &SanitizeParams,
    address_loader: impl solana_message::AddressLoader,
) -> Result<ReplayTransaction, solana_transaction_error::TransactionError> {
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
    RuntimeTransaction::try_create(
        versioned_tx,
        MessageHash::Precomputed(VersionedMessage::hash_raw_message(serialized_message)),
        None,
        address_loader,
        &sanitize.reserved_account_keys,
        sanitize.enable_instruction_accounts_limit,
    )
}

/// Conservative expansion reservation at Agave de2305da. The serialized-size
/// term covers evidence bytes, native serialized messages, copied signatures,
/// instruction allocations and their vector slack. The per-transaction term
/// covers inline runtime metadata, native parallel collection intermediates,
/// signature SmallVecs, positions and allocation headers. ALT indexes can expand
/// one byte into a Pubkey plus writable metadata, so charge those separately.
/// This bounds preparation expansion, not the decoder's already allocated raw
/// input, account reads, scheduler, or DAG ownership. It is not an RSS estimate.
fn preparation_retained_bytes(entries: &[Entry]) -> Result<u64, ReplayFeedError> {
    let mut bytes = 4096u64.saturating_add((entries.len() as u64).saturating_mul(1024));
    for tx in entries.iter().flat_map(|entry| &entry.transactions) {
        let serialized = wincode::serialized_size(tx)
            .map_err(|error| ReplayFeedError::BankState(format!("preparation size: {error}")))?;
        let loaded = match &tx.message {
            VersionedMessage::V0(message) => message
                .address_table_lookups
                .iter()
                .map(|lookup| {
                    (lookup.writable_indexes.len() as u64)
                        .saturating_add(lookup.readonly_indexes.len() as u64)
                })
                .fold(0u64, u64::saturating_add),
            _ => 0,
        };
        bytes = bytes
            .saturating_add(serialized.saturating_mul(16))
            .saturating_add(4096)
            .saturating_add(loaded.saturating_mul(128));
    }
    Ok(bytes)
}

/// Consume one actual completed batch using native threshold, parallelism and
/// error selection. The caller reserves the full preparation lifetime before
/// constructing this batch. Evidence is temporary, serialized before ownership
/// transfer so even native failures before the callback retain exact input.
#[allow(clippy::too_many_arguments)]
fn sanitize_owned_batch(
    entries: Vec<Entry>,
    entry_offset: usize,
    address_loader: &StoreAddressLoader,
    sanitize: &SanitizeParams,
    pool: &ThreadPool,
    driver: &ReplayDriver,
    charge: &crate::overlay::RetainedCharge,
) -> Result<entry::ValidatedHashedTransactions<ReplayTransaction>, ReplayFeedError> {
    let evidence: Vec<Vec<Vec<u8>>> = entries
        .iter()
        .map(|entry| entry.transactions.iter().map(wincode::serialize).collect())
        .collect::<Result<_, _>>()
        .map_err(|error| ReplayFeedError::BankState(format!("preparation evidence: {error}")))?;
    let num_txs = entries.iter().map(|entry| entry.transactions.len()).sum();
    let record_failure = |index: entry::EntryTransactionIndex, error: String| {
        let tx_bytes = &evidence[index.entry_index][index.transaction_index];
        let tx: solana_transaction::versioned::VersionedTransaction =
            wincode::deserialize(tx_bytes).expect("self-serialized sanitation evidence");
        let entry_index = entry_offset + index.entry_index;
        let transaction_signature = tx.signatures.first().copied();
        tracing::warn!(
            slot = address_loader.current_slot(),
            entry_index,
            transaction_index = index.transaction_index,
            ?transaction_signature,
            %error,
            "transaction sanitation failed"
        );
        let referenced_tables = match &tx.message {
            VersionedMessage::V0(message) => message
                .address_table_lookups
                .iter()
                .map(|lookup| lookup.account_key)
                .collect(),
            _ => Vec::new(),
        };
        driver.record_fatal_tx(crate::driver::FatalTxCapture {
            _preparation_charge: Some(charge.clone()),
            slot: address_loader.current_slot(),
            entry_index,
            transaction_index: Some(index.transaction_index),
            signature: transaction_signature,
            error,
            tx_bytes: tx_bytes.clone(),
            referenced_tables,
        });
    };
    entry::validate_and_hash_transactions_with_indexes(
        entries,
        num_txs,
        pool,
        |index, versioned_tx, serialized_message| {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                create_replay_transaction(
                    versioned_tx,
                    serialized_message,
                    sanitize,
                    address_loader
                        .clone()
                        .with_entry_index(entry_offset + index.entry_index),
                )
            }));
            match result {
                Ok(result) => result,
                Err(payload) => {
                    record_failure(index, "panic during transaction sanitation".into());
                    std::panic::resume_unwind(payload);
                }
            }
        },
    )
    .map_err(|failure| {
        record_failure(failure.index, failure.error.to_string());
        ReplayFeedError::Transaction(failure.error)
    })
}

/// Compatibility for single-entry test fixtures; production moves whole batches.
#[cfg(test)]
fn sanitize_entry(
    entry: &Entry,
    address_loader: &StoreAddressLoader,
    sanitize: &SanitizeParams,
    pool: &ThreadPool,
    driver: &ReplayDriver,
) -> Result<(Vec<ReplayTransaction>, UnverifiedSignatures), ReplayFeedError> {
    let charge = driver
        .store
        .reserve_retained_bytes(preparation_retained_bytes(std::slice::from_ref(entry))?)?;
    let validated = sanitize_owned_batch(
        vec![entry.clone()],
        address_loader.entry_index().unwrap_or(0),
        address_loader,
        sanitize,
        pool,
        driver,
        &charge,
    )?;

    let sanitized = match validated
        .entries
        .into_iter()
        .next()
        .expect("one input entry")
    {
        EntryType::Transactions(transactions) => transactions,
        EntryType::Tick(_) => Vec::new(),
    };
    Ok((sanitized, validated.unverified_signatures))
}

/// Test adapter for raw complete-slot input.
#[cfg(test)]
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
    verify_prepared_block(
        slot,
        verify_ticks(slot, parent_slot, entries, ticks_per_slot, hashes_per_tick),
        &entry::entries_to_verification_data(entries),
        poh_start_hash,
        unverified,
        pool,
    )
}

/// Block verification that runs CONCURRENTLY with execute and is joined before
/// freeze — agave `confirm_slot_entries` (blockstore_processor.rs:1734). Three
/// checks, each fatal on failure (bm previously did only sig-verify, and inline,
/// so the PoH chain + tick structure were unverified 1:1 gaps):
///   1. tick structure (`verify_ticks`),
///   2. the PoH entry-hash chain (`EntrySlice::verify`, :1822-1846),
///   3. the deferred transaction signatures (:1892-1927).
fn verify_prepared_block(
    slot: Slot,
    tick_result: Result<(), ReplayFeedError>,
    entries: &[entry::EntryVerificationData],
    poh_start_hash: &Hash,
    unverified: &[UnverifiedSignatures],
    pool: &ThreadPool,
) -> Result<(), ReplayFeedError> {
    let mut wall = crate::wall_metrics::Wall::new("verify", crate::wall_metrics::VERIFY);
    tick_result?;
    wall.enter(1);

    // PoH entry-hash chain from the parent slot's blockhash (agave's block start
    // hash). `EntrySlice::verify` is agave's own routine, reused verbatim.
    if !entry::verify_entries_cpu_in_pool(entries, poh_start_hash, pool).status() {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "PoH entry-hash chain",
        });
    }

    // Deferred transaction signatures — verify the per-entry batches in parallel.
    wall.enter(2);
    let sigs_ok = pool.install(|| unverified.par_iter().all(|u| u.verify().is_ok()));
    if !sigs_ok {
        return Err(ReplayFeedError::BlockVerify {
            slot,
            reason: "transaction signature",
        });
    }
    wall.outcome("ok");
    Ok(())
}

/// Full-slot Tower adapter to pinned Agave's shared production tick validation.
/// A frozen parent's cumulative height includes skipped slots. Incremental bank
/// heights/finality and migration support remain separate integration work;
/// this caller still receives only complete Tower slots.
fn verify_ticks(
    slot: Slot,
    parent_slot: Slot,
    entries: &[Entry],
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
) -> Result<(), ReplayFeedError> {
    use solana_ledger::{
        block_error::BlockError,
        blockstore_processor::{TickVerificationContext, verify_ticks_with_context},
    };

    verify_ticks_with_context(
        TickVerificationContext {
            slot,
            tick_height: parent_slot.saturating_add(1).saturating_mul(ticks_per_slot),
            max_tick_height: slot.saturating_add(1).saturating_mul(ticks_per_slot),
            hashes_per_tick,
            alpenglow_ticks: false,
        },
        entries,
        true,
        &mut 0,
    )
    .map_err(|error| ReplayFeedError::BlockVerify {
        slot,
        // Preserve the feed's existing evidence labels; selection/order of the
        // underlying error and hash-count mutation now belong to native code.
        reason: match error {
            BlockError::TooManyTicks => "too many ticks",
            BlockError::TooFewTicks => "too few ticks",
            BlockError::TrailingEntry => "slot did not end with a tick",
            BlockError::InvalidTickHashCount => "invalid tick hash count",
            BlockError::InvalidLastTick => "invalid last tick",
            BlockError::Incomplete => "incomplete block",
            BlockError::InvalidEntryHash => "PoH entry-hash chain",
            BlockError::DuplicateBlock => "duplicate block",
        },
    })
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
    tip: &AtomicU64,
    dag: &mut DagState,
) {
    dag.finish();
    stats.drain_async_profiles();
    emit_log(stats, slots, driver, oracle, tip, true);
}

fn maybe_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
    tip: &AtomicU64,
) {
    emit_log(stats, slots, driver, oracle, tip, false);
}

#[allow(clippy::too_many_arguments)]
fn emit_log(
    stats: &mut FeedStats,
    slots: &BTreeMap<Slot, Slot>,
    driver: &ReplayDriver,
    oracle: &Oracle,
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
    counter!(REPLAY_TRANSACTION_LOCKS_NS).increment(stats.profile.transaction_locks_ns);
    counter!(REPLAY_DAG_CALC_NS).increment(stats.profile.dag_calc_ns);
    counter!(REPLAY_SVM_LOAD_NS).increment(stats.profile.svm_load_ns);
    counter!(REPLAY_SVM_LOAD_COUNT).increment(stats.profile.svm_load_count);
    let read_stats = driver.store.take_read_stats();
    counter!(crate::metrics::OVERLAY_GET_SCRATCH).increment(read_stats.get_scratch);
    gauge!(crate::metrics::OVERLAY_BASE_CACHE_BYTES).set(read_stats.base_cache_bytes as f64);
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
    let (records, encoded_bytes) = driver.store.base().backing_write_stats();
    counter!(crate::metrics::STORE_BACKING_RECORDS).absolute(records);
    counter!(crate::metrics::STORE_BACKING_ENCODED_BYTES).absolute(encoded_bytes);
    if let Some(ram) = driver.store.base().ram_stats() {
        for (stat, value) in [
            ("hits", ram.hits),
            ("misses", ram.misses),
            ("evictions", ram.evictions),
            ("publications", ram.publications),
            ("superseded_dirty", ram.superseded_dirty),
        ] {
            counter!(crate::metrics::STORE_RAM_EVENTS, "stat" => stat).absolute(value);
        }
        for (kind, value) in [
            ("resident_records", ram.resident_bytes),
            ("retired_records", ram.retired_bytes),
            ("containers", ram.container_bytes),
            ("workspace", ram.workspace_bytes),
        ] {
            gauge!(crate::metrics::STORE_RAM_BYTES, "kind" => kind).set(value as f64);
        }
        gauge!(crate::metrics::STORE_RAM_DIRTY).set(ram.dirty_entries as f64);
    }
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
        transaction_locks_ms = ns_to_ms(stats.profile.transaction_locks_ns),
        dag_calc_ms = ns_to_ms(stats.profile.dag_calc_ns),
        // Summed SVM work / parallel execute wall.
        realized_parallelism =
            (stats.profile.execute_svm_ns as f64 / (stats.profile.execute_ns.max(1) as f64)),
        execute_commit_ms = ns_to_ms(stats.profile.execute_commit_ns),
        commit_collect_ms = ns_to_ms(stats.profile.commit_collect_ns),
        apply_writes_ms = ns_to_ms(stats.profile.apply_writes_ns),
        finalize_slot_ms = ns_to_ms(stats.profile.finalize_slot_ns),
        buffered_slots_dropped = stats.buffered_slots_dropped,
        tip_slot,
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

    #[test]
    fn retention_guard_fails_closed_only_on_sustained_wedge() {
        let t0 = Instant::now();
        let mut guard = RetentionGuard::default();
        // Below high water never arms the clock.
        assert!(!guard.observe(false, 100, 5000, t0));
        assert!(!guard.observe(true, 100, 5000, t0 + Duration::from_secs(10)));
        // Root progress resets the wedge clock even at high water.
        assert!(!guard.observe(true, 101, 5000, t0 + Duration::from_secs(100)));
        assert!(!guard.observe(true, 101, 5000, t0 + Duration::from_secs(200)));
        // Byte release resets it too.
        assert!(!guard.observe(true, 101, 4999, t0 + Duration::from_secs(250)));
        assert!(!guard.observe(true, 101, 4999, t0 + Duration::from_secs(300)));
        // Static root and bytes at high water past the timeout is the wedge.
        assert!(guard.observe(
            true,
            101,
            4999,
            t0 + Duration::from_secs(300) + RETAINED_WEDGE_TIMEOUT
        ));
        // Dropping below high water clears the wedge arm.
        assert!(!guard.observe(false, 101, 4999, t0 + Duration::from_secs(600)));
        assert!(!guard.observe(true, 101, 4999, t0 + Duration::from_secs(700)));
    }

    #[test]
    fn retained_high_water_tracks_the_live_budget_limit() {
        assert_eq!(retained_high_water(8 << 30), (8 << 30) * 15 / 16);
        assert_eq!(retained_high_water(64 << 20), 60 << 20);
    }

    #[test]
    fn retention_guard_gates_one_root_progress_admission_per_root_advance() {
        let mut guard = RetentionGuard::default();
        // No admission yet: the valve is open.
        assert!(guard.may_admit_root_progress(100));
        guard.note_root_progress_admission(100);
        // Same applied root: closed (execution charges must not starve the
        // writer's required root-application reservation).
        assert!(!guard.may_admit_root_progress(100));
        // Root advance through observe() re-arms the valve.
        assert!(!guard.observe(true, 101, 5000, Instant::now()));
        assert!(guard.may_admit_root_progress(101));
        // A second admission closes it again until the root moves.
        guard.note_root_progress_admission(101);
        assert!(!guard.may_admit_root_progress(101));
        // An applied-root advance (even before observe) re-arms the valve.
        assert!(guard.may_admit_root_progress(102));
        guard.note_root_progress_admission(102);
        // Pressure falling below high water resets the valve outright.
        assert!(!guard.observe(false, 102, 4000, Instant::now()));
        assert!(guard.may_admit_root_progress(102));
    }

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
                fee_governor: Default::default(),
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

    fn certify_fixture(f: &AdversarialReplay, slot: Slot, hash: Hash, id: Hash) {
        for &voter in &f.voters[..7] {
            f.commitment.lock().unwrap().observe_identified_vote(
                crate::replay_admission::IdentifiedVote {
                    voter,
                    slot,
                    bank_hash: hash,
                    block_id: Some(id),
                },
                crate::replay_admission::VoteSource::Gossip,
            );
        }
    }

    #[test]
    fn confirmation_first_replays_only_certified_ancestry_and_waits_without_votes() {
        for speculative in [false, true] {
            let mut f = AdversarialReplay::new();
            f.commitment
                .lock()
                .unwrap()
                .enable_confirmation_first(speculative);
            let root = f.driver.pin_current_bank().unwrap();
            let first_entries = f.transfer(&root, 1);
            let first = f.preview(2, &root, first_entries.clone());
            let child_entries = f.transfer(&first, 2);
            let child = f.preview(3, &first, child_entries.clone());
            // Losing sibling is ready FIRST. Neither it nor the winning ancestor
            // carries its own confirmation; the exact child certificate guides us.
            let loser =
                insert_retained_version(&f.window, 2, 1, &f.transfer(&root, 9), root.id.block_id);
            let winner = insert_retained_version(&f.window, 2, 1, &first_entries, root.id.block_id);
            let target = insert_retained_version(&f.window, 3, 2, &child_entries, winner.block_id);
            assert_eq!(target.block_id, child.id.block_id);
            f.slots.extend([(2, 1), (3, 2)]);
            if !speculative {
                f.step().unwrap();
            }
            assert!(
                f.chain.frozen.banks.is_empty(),
                "strict mode must not execute to obtain votes"
            );
            certify_fixture(&f, 3, child.hash, target.block_id);
            let sub = f.bridge.hub.subscribe_default();
            f.step().unwrap();
            assert!(f.chain.frozen.banks.contains_key(&(2, first.hash)));
            assert!(
                f.forks
                    .frozen_hashes_at(2)
                    .iter()
                    .all(|(tag, _)| *tag != loser.version_tag)
            );
            f.step().unwrap();
            assert!(f.chain.frozen.banks.contains_key(&(3, child.hash)));
            let mut confirmed = Vec::new();
            while let Ok(BridgeEvent::Slot(event)) = sub.recv_timeout(Duration::from_millis(1)) {
                if event.phase == SlotPhase::Confirmed {
                    confirmed.push(event.slot);
                }
            }
            assert_eq!(
                confirmed,
                vec![3],
                "ancestor execution does not invent confirmation events"
            );
            for _ in 0..8 {
                f.step().unwrap();
            }
            assert_eq!(
                f.chain.frozen.banks.len(),
                2,
                "satisfied certificate must continue to exclude its losing ancestry"
            );
            drop(child);
            drop(first);
            drop(root);
            drop(sub);
            f.finish();
        }
    }

    #[test]
    fn confirmation_first_defaults_to_immediate_fallback_but_waits_for_known_missing_chain() {
        let mut f = AdversarialReplay::new();
        f.commitment.lock().unwrap().enable_confirmation_first(true);
        let root = f.driver.pin_current_bank().unwrap();
        let entries = f.transfer(&root, 1);
        insert_retained_version(&f.window, 2, 1, &entries, root.id.block_id);
        f.slots.insert(2, 1);
        for _ in 0..4 {
            f.step().unwrap();
        }
        assert_eq!(
            f.chain.frozen.banks.len(),
            1,
            "no grace period or confirmation prerequisite for fallback"
        );
        let sibling =
            insert_retained_version(&f.window, 4, 1, &f.transfer(&root, 9), root.id.block_id);
        f.slots.insert(4, 1);
        certify_fixture(&f, 5, Hash::new_unique(), Hash::new_unique());
        for _ in 0..4 {
            f.step().unwrap();
        }
        assert!(f.forks.frozen_hashes_at(4).is_empty());
        assert_eq!(f.window.repair_targets(1, 1, 1, &[])[0].slot, 5);
        assert!(
            f.window
                .peek_slot_version(4, sibling.version_tag)
                .unwrap()
                .is_some()
        );
        drop(root);
        f.finish();
    }

    #[test]
    fn confirmation_first_bounds_and_resumes_reverse_ancestry_discovery() {
        let f = AdversarialReplay::new();
        f.commitment
            .lock()
            .unwrap()
            .enable_confirmation_first(false);
        let root = f.driver.current_bank_id();
        let mut parent_id = root.block_id;
        let mut entry_hash = f.driver.last_blockhash().unwrap();
        let mut target = None;
        for slot in 2..=10 {
            let entries = retained_entries(entry_hash, None);
            entry_hash = entries.last().unwrap().hash;
            let metadata = insert_retained_version(&f.window, slot, slot - 1, &entries, parent_id);
            parent_id = metadata.block_id;
            target = Some(metadata);
        }
        certify_fixture(&f, 10, Hash::new_unique(), target.unwrap().block_id);
        let before = f.driver.store.retained_bytes();
        let mut cursor = ConfirmationPath::default();
        for length in [4, 8] {
            assert!(matches!(
                cursor
                    .select(&f.window, &f.driver, &f.chain.frozen, &f.commitment)
                    .unwrap(),
                ConfirmationSelection::Wait
            ));
            assert_eq!(cursor.path.len(), length);
        }
        let ConfirmationSelection::Exact(next) = cursor
            .select(&f.window, &f.driver, &f.chain.frozen, &f.commitment)
            .unwrap()
        else {
            panic!("complete ancestry required")
        };
        assert_eq!(next.slot, 2);
        assert!(f.driver.store.retained_bytes() > before);
        drop(cursor);
        assert_eq!(f.driver.store.retained_bytes(), before);
        f.finish();
    }

    #[test]
    fn confirmation_first_mismatched_target_never_publishes_confirmed() {
        let mut f = AdversarialReplay::new();
        f.commitment
            .lock()
            .unwrap()
            .enable_confirmation_first(false);
        let root = f.driver.pin_current_bank().unwrap();
        let metadata =
            insert_retained_version(&f.window, 2, 1, &f.transfer(&root, 1), root.id.block_id);
        f.slots.insert(2, 1);
        certify_fixture(&f, 2, Hash::new_unique(), metadata.block_id);
        let sub = f.bridge.hub.subscribe_default();
        assert!(matches!(
            f.step(),
            Err(ReplayFeedError::RetainedInvariant(
                "certified block bank hash mismatch"
            ))
        ));
        assert!(sub.recv_timeout(Duration::from_millis(1)).is_err());
        drop(root);
        drop(sub);
        f.finish();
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
                &mut RetentionGuard::default(),
            )
            .map(|_| ())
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

        fn ready(&mut self) -> Result<(), ReplayFeedError> {
            self.adjudicate()?;
            self.step()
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

    include!("feed_repair_rejection_tests.rs");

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
            // The winner's durable promotion is a writer-root decision; the
            // harness asserts the retained registry state above instead of a
            // canonical chain-head advance.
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
            // Retained winner is frozen, not canonically promoted; see the
            // rejected-prefix test above.
            assert!(f.chain.frozen.banks.contains_key(&(2, expected)));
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
    fn rooted_workspace_duplicate_conflict_still_refuses_dump() {
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let bank = f.freeze(2, &base, f.transfer(&base, 100));
        f.ready().unwrap();
        assert!(f.chain.frozen.banks.contains_key(&(2, bank.hash)));
        // The registry's rooted workspace may never be dumped as a duplicate
        // loser, even under a conflicting 52% crossing naming another version
        // of its slot. Rooted state is durable; rollback is not a dump.
        f.chain.frozen.root = Some((2, bank.hash));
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
        assert_eq!(f.driver.chain_head(), (1, f.driver.chain_head().1));
        assert_eq!(f.driver.applied_root(), 1);
        drop((base, bank));
        f.finish();
    }

    #[test]
    fn local_inherited_vote_support_confirms_ancestor_before_conflicting_gossip() {
        // Local-vs-gossip precedence only: bm's locally duplicate-confirmed
        // version wins over a FIRST cluster latch naming another hash
        // (cluster_slot_state_verifier.rs:756-786 logs and keeps local). The
        // cluster-vs-cluster split — a second distinct hash crossing 52%
        // against an existing tracker latch — is the separate pinned fatal
        // covered by
        // [`second_conflicting_crossing_fatals_the_feed_with_latch_unchanged`].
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
    fn second_conflicting_crossing_fatals_the_feed_with_latch_unchanged() {
        // Cluster-vs-cluster split: the tracker latches hash A at 52%, then a
        // second DISTINCT hash crosses 52% for the same slot. The pin asserts
        // fatal on that notification (replay_stage.rs:2660-2666 — not
        // possible without a massive turbine failure); bm's feed fails
        // closed typed from publish_repair_selection while the tracker latch
        // stays on the first crossing.
        let mut f = AdversarialReplay::new();
        let base = f.driver.pin_current_bank().unwrap();
        let latched = Hash::new_unique();
        f.gossip((2, latched));
        assert_eq!(
            f.commitment.lock().unwrap().duplicate_hash(2),
            Some(latched)
        );
        assert_eq!(
            f.commitment
                .lock()
                .unwrap()
                .conflicting_duplicate_confirmed(),
            None
        );
        let crossed = Hash::new_unique();
        f.gossip((2, crossed));
        assert_eq!(
            f.commitment.lock().unwrap().duplicate_hash(2),
            Some(latched),
            "the first 52% latch never moves"
        );
        assert_eq!(
            f.commitment
                .lock()
                .unwrap()
                .conflicting_duplicate_confirmed(),
            Some((2, latched, crossed))
        );
        assert!(matches!(
            f.adjudicate(),
            Err(ReplayFeedError::RetainedInvariant(
                "conflicting duplicate-confirmed crossing"
            ))
        ));
        assert_eq!(
            f.commitment.lock().unwrap().duplicate_hash(2),
            Some(latched)
        );
        assert_eq!(f.commitment.lock().unwrap().confirmed_hash(2), None);
        drop(base);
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
                    &mut RetentionGuard::default(),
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
            &mut RetentionGuard::default(),
        )
        .unwrap();
        assert_eq!(
            driver.current_slot(),
            1,
            "retained execution never advances the root workspace"
        );
        assert_eq!(
            chain.frozen.evidence.stats().computed,
            5,
            "retained reobservation is counted once"
        );
        assert_eq!(chain.frozen.evidence.stats().canonical, 1);
        assert_eq!(commitment.lock().unwrap().confirmed_slot(), None);
        assert_eq!(driver.applied_root(), 1);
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
                    &mut RetentionGuard::default(),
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
        let started = Instant::now();
        let error = run_speculative_step(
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
            &mut RetentionGuard::default(),
        )
        .err()
        .expect("capacity failure");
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
                    &mut RetentionGuard::default(),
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
        insert_retained_batches(window, slot, parent, &[entries], parent_block_id)
    }

    fn insert_retained_batches(
        window: &ShredWindow,
        slot: Slot,
        parent: Slot,
        batches: &[&[Entry]],
        mut parent_block_id: Hash,
    ) -> bm_shred::CompletedSlotVersion {
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let mut tag = None;
        let mut next_data = 0;
        let mut next_code = 0;
        for (index, entries) in batches.iter().enumerate() {
            let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
                &Keypair::new_from_array([91; 32]),
                entries,
                index + 1 == batches.len(),
                parent_block_id,
                next_data,
                next_code,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            tag.get_or_insert(data[0].merkle_root().unwrap());
            parent_block_id = data.last().unwrap().merkle_root().unwrap();
            next_data = data.last().unwrap().index() + 1;
            next_code = coding.last().unwrap().index() + 1;
            for shred in data {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        window
            .peek_slot_version(slot, tag.unwrap())
            .unwrap()
            .unwrap()
            .0
    }

    #[test]
    fn retained_feed_keeps_exact_parent_across_513_slot_gap() {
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
        let slots = BTreeMap::from([(515, 2)]);
        let commitment = Mutex::new(CommitmentTracker::new(1, driver.epoch_stake_catalog()));
        let mut shadow =
            crate::shadow::ShadowSelector::new(2, parent_key.1, driver.epoch_schedule());
        let mut tower = crate::shadow::ShadowTower::new(2);
        let mut forks = crate::observer::ObserverForks::new();
        let mut confirmed = crate::confirmed::ConfirmedChain::new();
        confirmed.frozen.root = Some(parent_key);
        confirmed.frozen.root_id = Some(driver.current_bank_id());
        let bridge = Bridge::new();
        let result = run_speculative_step(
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
            &mut RetentionGuard::default(),
        )
        .unwrap()
        .expect("no-vote sparse child executes");
        assert!(
            result.profile.take_slot_ns > 0,
            "the selected on-disk payload peek must reach the returned profile"
        );
        assert_eq!(
            shadow.transitions, 1,
            "a vetoed live selection still samples HSF"
        );
        select_processed_bank(
            &bridge,
            &confirmed.frozen,
            &mut shadow,
            &mut tower,
            &commitment,
        )
        .unwrap();
        assert_eq!(
            shadow.transitions, 1,
            "reselecting the same head is not a transition"
        );
        assert_eq!(driver.current_slot(), 2);
        assert!(
            shadow
                .hsf()
                .ancestors((515, result.computed_hash))
                .contains(&parent_key)
        );
        assert_eq!(
            confirmed.frozen.banks[&(515, result.computed_hash)].parent,
            parent_key
        );
        drop(forks);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn spool_floor_reanchor_unblocks_bootstrap_execution_and_healed_edges() {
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
            &mut RetentionGuard::default(),
        )
        .unwrap();
        assert!(forks.frozen_hashes_at(seed + 1).is_empty());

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
                &mut RetentionGuard::default(),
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
        heal_completions(&mut slots, &window, &driver, &mut seed.clone());
        assert_eq!(slots.get(&gap), Some(&(gap - 1)));
        for _ in 0..128 {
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
                &mut RetentionGuard::default(),
            )
            .unwrap();
        }
        assert!(!forks.frozen_hashes_at(gap).is_empty());
        assert_eq!(driver.current_slot(), seed);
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
                &mut RetentionGuard::default(),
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
                &mut RetentionGuard::default(),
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
        let shadow =
            crate::shadow::ShadowSelector::new(1, driver.chain_head().1, driver.epoch_schedule());
        assert!(
            select_speculative_work(
                &BTreeMap::from([(3, 2)]),
                &window,
                &driver,
                &mut forks,
                &shadow,
                &mut peeks,
                &crate::frozen_banks::FrozenBanks::default(),
                false,
                None,
                None,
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
                    &mut RetentionGuard::default(),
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
                    &mut RetentionGuard::default(),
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
            // A full budget defers selection at high water instead of the
            // pre-cutover typed fatal: retained execution is the only engine
            // and root application drains the budget (sustained-wedge fatal
            // belongs to the feed's retention guard).
            assert!(
                ::metrics::with_local_recorder(&metrics, || step(&candidates, &mut forks))
                    .unwrap()
                    .is_none(),
                "high-water pressure defers retained work, not a fatal"
            );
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
            assert!(
                metrics
                    .render()
                    .contains("bm_replay_speculative_skipped_total"),
                "high-water deferral counts a skip"
            );
            drop(exhausted);
            // Unit-level restoration check only. Production defers at high
            // water; an external reservation release is not drain proof.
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
    fn retained_real_vote_reobservation_preserves_oracle_and_hsf_accounting() {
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
        let oracle = initialize_oracle(&driver, None).unwrap();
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
                    &mut RetentionGuard::default(),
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
            &mut RetentionGuard::default(),
        )
        .unwrap();
        assert_eq!(driver.chain_head(), (2, anchor.hash));
        assert_eq!(oracle.stats().computed, 1);
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
        assert_eq!(oracle.pending(), 1);
        let weights_after: BTreeMap<_, _> = shadow
            .hsf()
            .all_slots_stake_voted_subtree()
            .map(|(key, stake)| (*key, stake))
            .collect();
        assert_eq!(
            weights_before, weights_after,
            "retained reobservation must not double-weight executed votes"
        );
        drop(forks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_attempt_shared_flush_failure_wins_after_restoration() {
        for exit in 0..4 {
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
            let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            let parent = retained_anchor(&driver, &pool);
            let before = driver.shutdown_checkpoint(2);
            let metadata = retained_metadata(3, 2, parent.metadata.block_id);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.with_retained_parent(&parent, metadata, || {
                    let entries = if exit == 0 {
                        let payer = Keypair::new();
                        let tx = VersionedTransaction::try_new(
                            VersionedMessage::V0(v0::Message {
                                header: solana_message::MessageHeader {
                                    num_required_signatures: 1,
                                    num_readonly_signed_accounts: 0,
                                    num_readonly_unsigned_accounts: 0,
                                },
                                account_keys: vec![payer.pubkey()],
                                recent_blockhash: driver.last_blockhash().unwrap(),
                                instructions: vec![],
                                address_table_lookups: vec![v0::MessageAddressTableLookup {
                                    account_key: Pubkey::new_unique(),
                                    writable_indexes: vec![0],
                                    readonly_indexes: vec![],
                                }],
                            }),
                            &[&payer],
                        )
                        .unwrap();
                        vec![Entry {
                            num_hashes: 1,
                            hash: Hash::new_unique(),
                            transactions: vec![tx],
                        }]
                    } else {
                        retained_entries(driver.last_blockhash().unwrap(), None)
                    };
                    let result = replay_slot(3, 2, entries, &driver, &pool, &pool, 1, 0);
                    if exit == 0 {
                        assert!(matches!(&result, Err(ReplayFeedError::Transaction(
                            solana_transaction_error::TransactionError::AddressLookupTableNotFound
                        ))));
                    } else {
                        assert!(result.is_ok());
                    }
                    // Fail the real worker only AFTER replay's local result,
                    // bypassing both entry-handler and successful-replay probes.
                    driver
                        .store
                        .base()
                        .commit_slot(2, &[], &[], Some(&before))
                        .unwrap();
                    driver.store.base().persist_on_shutdown().unwrap();
                    driver.store.seal_slot(2).unwrap();
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while driver.store.check_flush_error().is_ok() {
                        assert!(Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    match exit {
                        1 => Err(driver
                            .store
                            .reserve_retained_bytes(u64::MAX)
                            .err()
                            .unwrap()
                            .into()),
                        3 => panic!("terminal attempt panic"),
                        _ => result,
                    }
                })
            }));
            if exit == 3 {
                assert!(
                    result.is_err(),
                    "panic must not become a returned flush error"
                );
            } else {
                assert!(matches!(
                    result,
                    Ok(Err(ReplayFeedError::Overlay(OverlayError::FlushFailed(_))))
                ));
            }
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert_eq!(driver.current_bank_id(), parent.id);
            drop(parent);
            drop(driver);
            assert!(matches!(worker.join(), Err(OverlayError::FlushFailed(_))));
            std::fs::remove_dir_all(dir).unwrap();
        }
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
            &mut RetentionGuard::default(),
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Overlay(OverlayError::FlushFailed(_)))
        ));
        assert_eq!(forks.evictions(), 0);
        assert!(confirmed.frozen.rejected_candidates.is_empty());
        assert!(confirmed.frozen.duplicate_repairs.is_empty());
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
    fn transaction_failure_warns_at_info_with_original_ledger_coordinates() {
        struct LogWriter(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let payer = Keypair::new();
        let absent = Keypair::new();
        let sink = Pubkey::new_unique();
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (sink, AccountSharedData::new(1_000_000, 0, &system)),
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
            (
                solana_sdk_ids::address_lookup_table::id(),
                solana_account::Account {
                    lamports: 1,
                    data: b"alt".to_vec(),
                    owner: solana_sdk_ids::native_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }
                .into(),
            ),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let hash = driver.last_blockhash().unwrap();
        let transfer = |amount| {
            Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &payer.pubkey(),
                    &sink,
                    amount,
                )],
                Some(&payer.pubkey()),
                &[&payer],
                hash,
            )
        };
        let preceding = Entry::new(&hash, 1, (1..4).map(transfer).collect());
        let tick = Entry::new(&preceding.hash, 2, vec![]);
        let rejected = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                solana_sdk_ids::address_lookup_table::id(),
                &[],
                vec![solana_instruction::AccountMeta::new_readonly(
                    payer.pubkey(),
                    false,
                )],
            )],
            Some(&absent.pubkey()),
            &[&absent],
            hash,
        );
        let last = Entry::new(&tick.hash, 1, vec![transfer(4), rejected]);
        let final_tick = Entry::new(&last.hash, 2, vec![]);
        let entries = vec![preceding, tick, last, final_tick];
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let output = bytes.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .without_time()
            .with_writer(move || LogWriter(output.clone()))
            .finish();
        let result = tracing::subscriber::with_default(subscriber, || {
            driver.with_retained_parent(
                &anchor,
                retained_metadata(4, 2, anchor.metadata.block_id),
                || replay_slot(4, 2, entries, &driver, &pool, &pool, 2, 0),
            )
        });
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                solana_transaction_error::TransactionError::AccountNotFound
            ))
        ));
        let log = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
        assert!(!log.contains("DEBUG"));
        for message in [
            "transaction execution/commit failed",
            "missing-view probe on failed ALT-program tx",
            "ALT-program transaction not processed (check error)",
        ] {
            let line = log
                .lines()
                .find(|line| line.contains(message))
                .unwrap_or_else(|| panic!("missing INFO-visible WARN {message}: {log}"));
            for field in [
                "WARN",
                "slot=4",
                "task_id=4",
                "entry_index=2",
                "transaction_index=1",
            ] {
                assert!(line.contains(field), "missing {field}: {line}");
            }
        }
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn native_transaction_dataflow_prioritizes_unblocked_chain_with_real_svm_backlog() {
        let a = Keypair::new();
        let b = Keypair::new();
        let wallet = Keypair::new();
        let sink = Pubkey::new_unique();
        let other_sink = Pubkey::new_unique();
        let system = solana_sdk_ids::system_program::id();
        let mut accounts = vec![
            (a.pubkey(), AccountSharedData::new(50_000_000, 0, &system)),
            (b.pubkey(), AccountSharedData::new(50_000_000, 0, &system)),
            (sink, AccountSharedData::new(1_000_000, 0, &system)),
            (other_sink, AccountSharedData::new(1_000_000, 0, &system)),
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
        let backlog: Vec<_> = (0..8)
            .map(|_| (Keypair::new(), Pubkey::new_unique()))
            .collect();
        for (payer, recipient) in &backlog {
            accounts.push((
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ));
            accounts.push((*recipient, AccountSharedData::new(1_000_000, 0, &system)));
        }
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 4);
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let hash = driver.last_blockhash().unwrap();
        let transfer = |payer: &Keypair, recipient: &Pubkey, amount| {
            Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &payer.pubkey(),
                    recipient,
                    amount,
                )],
                Some(&payer.pubkey()),
                &[payer],
                hash,
            )
        };
        let first = Entry::new(
            &hash,
            1,
            vec![
                transfer(&a, &wallet.pubkey(), 2_000_000),
                // Admitted behind A while looking for the second runnable task.
                transfer(&wallet, &sink, 500_000),
                transfer(&b, &other_sink, 100),
            ],
        );
        let mut read_wallet = solana_system_interface::instruction::transfer(&a.pubkey(), &sink, 1);
        read_wallet
            .accounts
            .push(solana_instruction::AccountMeta::new_readonly(
                wallet.pubkey(),
                false,
            ));
        let mut remaining: Vec<_> = backlog
            .iter()
            .map(|(payer, recipient)| transfer(payer, recipient, 100))
            .collect();
        remaining.extend([
            Transaction::new_signed_with_payer(&[read_wallet], Some(&a.pubkey()), &[&a], hash),
            transfer(&wallet, &sink, 100_000),
            transfer(&b, &other_sink, 101),
            transfer(&a, &wallet.pubkey(), 200_000),
            transfer(&wallet, &sink, 100_001),
            // Processed instruction failure and FeesOnly must retain their fees.
            transfer(&a, &sink, u64::MAX),
            Transaction::new_signed_with_payer(
                &[solana_instruction::Instruction::new_with_bytes(
                    Pubkey::new_unique(),
                    &[],
                    vec![],
                )],
                Some(&b.pubkey()),
                &[&b],
                hash,
            ),
        ]);
        let second = Entry::new(&first.hash, 1, remaining);
        let tick = Entry::new(&second.hash, 2, vec![]);
        let entries = vec![first, second, tick];
        let mut banks = Vec::new();
        let window = ShredWindow::open(
            dir.join("batch-input"),
            bm_shred::WindowConfig {
                ram_slots: 8,
                ram_bytes: 0,
            },
            2,
        )
        .unwrap();
        let metadata = insert_retained_batches(
            &window,
            3,
            2,
            &[&entries[..1], &entries[1..2], &entries[2..]],
            anchor.metadata.block_id,
        );
        let mut status_sections = Vec::new();
        for width in [1, 2] {
            let (send, recv) = bounded(1);
            if width == 2 {
                let chain_completed = AtomicBool::new(false);
                TEST_COMPLETION_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Arc::new(move |id, sent| {
                        if id == 2 && !sent {
                            recv.recv_timeout(Duration::from_secs(10))
                                .expect("A-dependent must finish before B is released");
                        }
                        if id == 1 && !sent {
                            chain_completed.store(true, Ordering::Release);
                        }
                        // Native handlers may take independent work before the
                        // scheduler observes A's completion and makes its
                        // dependent runnable. Priority applies once unblocked;
                        // the former width-cap assertion prohibited a native
                        // interleaving. B remains gated on actual chain progress.
                        if id == 1 && sent {
                            assert!(chain_completed.load(Ordering::Acquire));
                            send.send(()).unwrap();
                        }
                    }))
                });
            }
            let result = driver.with_retained_parent(&anchor, metadata, || {
                let input = if width == 1 {
                    ReplayEntryInput::Harness(entries.clone())
                } else {
                    let decoded = window
                        .peek_slot_entry_batches(3, metadata.version_tag)
                        .unwrap()
                        .unwrap();
                    assert_eq!(decoded.ranges().len(), 3);
                    assert_eq!(decoded.ranges()[0].transactions, 0..3);
                    assert_eq!(decoded.ranges()[1].transactions, 3..18);
                    assert_eq!(decoded.ranges()[2].transactions, 18..18);
                    ReplayEntryInput::Completed(decoded)
                };
                // The width-one control uses flat harness input; the parallel
                // path retains actual shred batches through production replay.
                super::replay_slot(3, 2, input, &driver, &pool, &pool, width, 0)
            });
            TEST_COMPLETION_HOOK.with(|hook| *hook.borrow_mut() = None);
            let result = result.unwrap().unwrap();
            assert_eq!(result.outcome.entry_count, 3);
            assert_eq!(result.outcome.tx_count, 18);
            assert_eq!(result.outcome.profile.exec_groups, 18);
            assert_eq!(result.outcome.profile.execute_batches, 18);
            let bank = result.bank.unwrap();
            status_sections.push(driver.status_checkpoint_sections(&bank).unwrap());
            banks.push(bank);
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
        assert_eq!(banks[0].hash, banks[1].hash);
        assert_eq!(status_sections[0], status_sections[1]);
        assert_eq!(
            banks[0].bank_snapshot().unwrap().capitalization(),
            banks[1].bank_snapshot().unwrap().capitalization()
        );
        let keys: std::collections::BTreeSet<_> = accounts
            .iter()
            .map(|(key, _)| *key)
            .chain(
                banks
                    .iter()
                    .flat_map(|bank| bank.accounts.root_delta().keys().copied()),
            )
            .chain([wallet.pubkey()])
            .collect();
        for key in keys {
            assert_eq!(
                banks[0].accounts.get(&key).unwrap().map(|v| v.account),
                banks[1].accounts.get(&key).unwrap().map(|v| v.account),
            );
        }
        assert_eq!(
            banks[1]
                .accounts
                .get(&wallet.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            1_484_999
        );
        // Original PoH, signature, and tick fences must still prevent freeze.
        for case in 0..3 {
            let mut invalid = entries.clone();
            match case {
                0 => invalid[0].hash = Hash::new_unique(),
                1 => {
                    invalid[0].transactions[0].signatures[0] =
                        solana_signature::Signature::default();
                    // Signature bytes participate in PoH. Rebuild the ORIGINAL
                    // entry boundaries so this case fails only signature verification.
                    let mut previous = hash;
                    for entry in &mut invalid {
                        entry.hash =
                            entry::next_hash(&previous, entry.num_hashes, &entry.transactions);
                        previous = entry.hash;
                    }
                    assert!(invalid.verify(&hash, &pool).status());
                }
                _ => {
                    invalid.pop();
                }
            }
            let result = driver.with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || replay_slot(3, 2, invalid, &driver, &pool, &pool, 2, 0),
            );
            if case == 1 {
                assert!(matches!(
                    result,
                    Err(ReplayFeedError::BlockVerify {
                        slot: 3,
                        reason: "transaction signature"
                    })
                ));
            } else if case == 0 {
                assert!(matches!(
                    result,
                    Err(ReplayFeedError::BlockVerify {
                        slot: 3,
                        reason: "PoH entry-hash chain"
                    })
                ));
            } else {
                assert!(result.is_err());
            }
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert_eq!(banks[0].hash, banks[1].hash);
        }
        drop(banks);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    #[ignore = "manual matched-input native-session/legacy execution benchmark"]
    fn native_session_matched_input_benchmark() {
        let system = solana_sdk_ids::system_program::id();
        let payers: Vec<_> = (0..16).map(|_| Keypair::new()).collect();
        let sinks: Vec<_> = (0..64).map(|_| Pubkey::new_unique()).collect();
        let mut accounts: Vec<_> = payers
            .iter()
            .map(|payer| {
                (
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &system),
                )
            })
            .collect();
        accounts.extend(
            sinks
                .iter()
                .map(|sink| (*sink, AccountSharedData::new(1_000_000, 0, &system))),
        );
        let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        solana_account::WritableAccount::set_executable(&mut program, true);
        accounts.push((system, program));
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let verify = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let parent = retained_anchor(&driver, &verify);
        let hash = driver.last_blockhash().unwrap();
        let transactions = sinks
            .iter()
            .enumerate()
            .map(|(index, sink)| {
                solana_system_transaction::transfer(&payers[index % payers.len()], sink, 1, hash)
            })
            .collect();
        let entry = Entry::new(&hash, 1, transactions);
        let tick = Entry::new(&entry.hash, 1, vec![]);
        let payload = vec![entry, tick];
        let mut reference = None;
        for width in [1, 4] {
            let pool = ThreadPoolBuilder::new().num_threads(width).build().unwrap();
            for sample in 0..12 {
                let legacy = sample % 4 == 0 || sample % 4 == 3;
                TEST_LEGACY_EXECUTION.with(|flag| flag.set(legacy));
                let start = Instant::now();
                let result = driver.with_retained_parent(
                    &parent,
                    retained_metadata(3, 2, parent.metadata.block_id),
                    || replay_slot(3, 2, payload.clone(), &driver, &verify, &pool, width, 0),
                );
                TEST_LEGACY_EXECUTION.with(|flag| flag.set(false));
                let wall_ns = elapsed_ns(start);
                let result = result.unwrap().unwrap();
                let bank = result.bank.unwrap();
                if let Some(expected) = reference {
                    assert_eq!(bank.hash, expected);
                } else {
                    reference = Some(bank.hash);
                }
                if sample >= 4 {
                    println!(
                        "session_bench legacy={legacy} handlers={width} transactions=64 wall_ns={wall_ns} execute_ns={}",
                        result.outcome.profile.execute_ns
                    );
                }
            }
        }
        drop(parent);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn execution_lease_revokes_old_attempt_and_gates_checkpoint() {
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
        let slot = driver.current_slot();
        let first = driver.execution_lease();
        let stale = first.0.clone();
        let first_generation = stale.generation();
        stale.with_driver(|active| assert_eq!(active.current_bank_id(), driver.current_bank_id()));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || driver.shutdown_checkpoint(slot)
            ))
            .is_err()
        );
        drop(first);
        let next = driver.execution_lease();
        assert!(next.0.generation() > first_generation);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stale.with_driver(|_| ())))
                .is_err()
        );
        next.0
            .with_driver(|active| assert_eq!(active.current_bank_id(), driver.current_bank_id()));
        drop(next);
        driver.shutdown_checkpoint(slot);
        drop(stale);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn native_session_cost_failure_commits_before_error_without_releasing_dependent() {
        use solana_transaction_error::TransactionError;
        let payer = Keypair::new();
        let recipient = Keypair::new();
        let sink = Pubkey::new_unique();
        let system = solana_sdk_ids::system_program::id();
        let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        solana_account::WritableAccount::set_executable(&mut program, true);
        let accounts = [
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (
                recipient.pubkey(),
                AccountSharedData::new(1_000_000, 0, &system),
            ),
            (sink, AccountSharedData::new(1_000_000, 0, &system)),
            (system, program),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let parent = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let result = driver.with_retained_parent(
            &parent,
            retained_metadata(3, 2, parent.metadata.block_id),
            || {
                prepare_test_slot(&driver, 3, 2)?;
                driver.set_actual_cost_limits_for_test(0);
                let hash = driver.last_blockhash().unwrap();
                let entry = Entry::new(
                    &hash,
                    1,
                    vec![
                        solana_system_transaction::transfer(&payer, &recipient.pubkey(), 10, hash),
                        solana_system_transaction::transfer(&recipient, &sink, 5, hash),
                    ],
                );
                let (txs, signatures) = sanitize_entry(
                    &entry,
                    &driver.address_loader(3),
                    &driver.sanitize_params(),
                    &pool,
                    &driver,
                )?;
                signatures.verify()?;
                let outcome = execute_slot_dataflow(
                    3,
                    &driver,
                    &driver.slot_exec_env(),
                    &pool,
                    2,
                    vec![txs],
                    &[(0, 0), (0, 1)],
                    &mut [0, 0],
                    &mut SlotProfile::default(),
                    &mut Vec::new(),
                );
                let scratch = driver.active_scratch().unwrap();
                assert_eq!(
                    scratch
                        .get(&recipient.pubkey(), 3)
                        .unwrap()
                        .unwrap()
                        .account
                        .lamports(),
                    1_000_010
                );
                assert_eq!(
                    scratch.get(&sink, 3).unwrap().unwrap().account.lamports(),
                    1_000_000
                );
                outcome
            },
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                TransactionError::WouldExceedMaxBlockCostLimit
            ))
        ));
        assert!(driver.native_session.lock().unwrap().is_none());
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(parent);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn native_dataflow_reverse_completions_preserve_ledger_vote_order() {
        let (driver, worker, dir, _payer, signer, voters) = voter_fixture();
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let exec_pool = ThreadPoolBuilder::new()
            .num_threads(voters.len())
            .build()
            .unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let hash = driver.last_blockhash().unwrap();
        let txs = voters
            .iter()
            .enumerate()
            .map(|(index, voter)| {
                let payer = Keypair::new_from_array([100 + index as u8; 32]);
                Transaction::new_signed_with_payer(
                    &[solana_vote_program::vote_instruction::tower_sync(
                        voter,
                        &signer.pubkey(),
                        solana_vote_program::vote_state::TowerSync::new_from_slot(2, anchor.hash),
                    )],
                    Some(&payer.pubkey()),
                    &[&payer, &signer],
                    hash,
                )
            })
            .collect();
        let entry = Entry::new(&hash, 1, txs);
        let tick = Entry::new(&entry.hash, 1, vec![]);
        let gates: Vec<_> = (0..voters.len()).map(|_| bounded::<()>(1)).collect();
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = order.clone();
        TEST_COMPLETION_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Arc::new(move |id, sent| {
                if !sent && id + 1 < gates.len() {
                    gates[id + 1]
                        .1
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
                if sent {
                    observed.lock().unwrap().push(id);
                    gates[id].0.send(()).unwrap();
                }
            }))
        });
        let result = driver.with_retained_parent(
            &anchor,
            retained_metadata(3, 2, anchor.metadata.block_id),
            || {
                replay_slot(
                    3,
                    2,
                    vec![entry, tick],
                    &driver,
                    &pool,
                    &exec_pool,
                    voters.len(),
                    0,
                )
            },
        );
        TEST_COMPLETION_HOOK.with(|hook| *hook.borrow_mut() = None);
        let result = result.unwrap().unwrap();
        assert_eq!(
            *order.lock().unwrap(),
            (0..voters.len()).rev().collect::<Vec<_>>()
        );
        assert_eq!(
            result.outcome.votes,
            voters
                .iter()
                .map(|&voter| (voter, 2, anchor.hash))
                .collect::<Vec<_>>()
        );
        drop(result);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    // Returns true in the child; the parent bounds and reaps all worker threads.
    fn in_bounded_execution_child(test: &str, child_env: &str) -> bool {
        if std::env::var_os(child_env).is_none() {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(child_env, "1")
                .spawn()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success(), "{test} child failed: {status}");
                    return false;
                }
                if Instant::now() >= deadline {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    panic!("{test} failed to quiesce within 20 seconds");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        true
    }

    #[test]
    fn persistent_execution_workers_reuse_and_quiesce_after_rejection() {
        if !in_bounded_execution_child(
            "feed::tests::persistent_execution_workers_reuse_and_quiesce_after_rejection",
            "BM_TEST_PERSISTENT_EXECUTION_CHILD",
        ) {
            return;
        }

        for width in [1, 2] {
            let payer = Keypair::new();
            let absent = Keypair::new();
            let sink = Pubkey::new_unique();
            let system = solana_sdk_ids::system_program::id();
            let accounts = vec![
                (
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &system),
                ),
                (sink, AccountSharedData::new(1_000_000, 0, &system)),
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
            let verify_pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            let anchor = retained_anchor(&driver, &verify_pool);
            let before = driver.shutdown_checkpoint(2);
            let (started_tx, started_rx) = unbounded();
            let (exited_tx, exited_rx) = unbounded();
            let exec_pool = ThreadPoolBuilder::new()
                .num_threads(width)
                .start_handler(move |_| started_tx.send(std::thread::current().id()).unwrap())
                .exit_handler(move |_| {
                    // A failed assertion may have already dropped the receiver.
                    let _ = exited_tx.send(std::thread::current().id());
                })
                .build()
                .unwrap();
            let workers: std::collections::HashSet<_> = (0..width)
                .map(|_| started_rx.recv_timeout(Duration::from_secs(5)).unwrap())
                .collect();
            assert_eq!(workers.len(), width);
            let active = Arc::new(AtomicU64::new(0));
            let seen = Arc::new(Mutex::new(std::collections::HashSet::new()));
            TEST_HANDLER_LIFETIME_HOOK.with(|hook| {
                let active = active.clone();
                let seen = seen.clone();
                *hook.borrow_mut() = Some(Arc::new(move |starting| {
                    if starting {
                        assert!(
                            std::thread::current()
                                .name()
                                .unwrap()
                                .starts_with("solScHandle")
                        );
                        active.fetch_add(1, Ordering::SeqCst);
                        seen.lock().unwrap().insert(std::thread::current().id());
                    } else {
                        assert!(active.fetch_sub(1, Ordering::SeqCst) > 0);
                    }
                }));
            });
            let hash = driver.last_blockhash().unwrap();
            let transfer = |signer: &Keypair, amount| {
                Transaction::new_signed_with_payer(
                    &[solana_system_interface::instruction::transfer(
                        &signer.pubkey(),
                        &sink,
                        amount,
                    )],
                    Some(&signer.pubkey()),
                    &[signer],
                    hash,
                )
            };
            let mut successful = Vec::new();
            let metadata = retained_metadata(3, 2, anchor.metadata.block_id);
            let mut previous_scheduler = None;
            for reject in [false, false, true, false] {
                let txs = if reject {
                    // Shared sink orders the real outer failure after a commit;
                    // eight successors must be abandoned before restoration.
                    let mut txs = vec![transfer(&payer, 1), transfer(&absent, 2)];
                    txs.extend((3..11).map(|amount| transfer(&payer, amount)));
                    txs
                } else {
                    vec![transfer(&payer, 20)]
                };
                let entry = Entry::new(&hash, 1, txs);
                let tick = Entry::new(&entry.hash, 1, vec![]);
                let result = driver.with_retained_parent(
                    &anchor,
                    if reject {
                        retained_metadata(3, 2, anchor.metadata.block_id)
                    } else {
                        metadata
                    },
                    || {
                        replay_slot(
                            3,
                            2,
                            vec![entry, tick],
                            &driver,
                            &verify_pool,
                            &exec_pool,
                            width,
                            0,
                        )
                    },
                );
                assert_eq!(
                    active.load(Ordering::SeqCst),
                    0,
                    "handler outlived slot return"
                );
                assert!(!seen.lock().unwrap().is_empty());
                assert!(seen.lock().unwrap().len() <= width);
                seen.lock().unwrap().clear();
                let scheduler = driver
                    .native_session
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|(_, idle)| idle.id());
                if reject {
                    assert!(scheduler.is_none(), "aborted native session was reused");
                } else if let Some(previous) = previous_scheduler {
                    assert_eq!(
                        scheduler,
                        Some(previous),
                        "healthy native workers were recreated"
                    );
                }
                previous_scheduler = scheduler;
                assert!(started_rx.try_recv().is_err(), "unexpected new worker");
                assert!(exited_rx.try_recv().is_err(), "worker exited between slots");
                assert_retained_checkpoint_unchanged(&driver, &before);
                assert!(driver.active_scratch().is_none());
                if reject {
                    assert!(matches!(
                        result,
                        Err(ReplayFeedError::Transaction(
                            solana_transaction_error::TransactionError::AccountNotFound
                        ))
                    ));
                } else {
                    let bank = result.unwrap().unwrap().bank.unwrap();
                    assert_eq!(
                        bank.accounts
                            .get(&sink)
                            .unwrap()
                            .unwrap()
                            .account
                            .lamports(),
                        1_000_020
                    );
                    successful.push(bank);
                }
            }
            assert_eq!(successful[0].hash, successful[1].hash);
            assert_eq!(
                driver.status_checkpoint_sections(&successful[0]).unwrap(),
                driver.status_checkpoint_sections(&successful[1]).unwrap()
            );
            TEST_HANDLER_LIFETIME_HOOK.with(|hook| *hook.borrow_mut() = None);

            // Refuse invalid widths rather than silently shrinking concurrency,
            // even for empty input, before constructing any native tasks.
            for invalid in [0, width + 1] {
                assert!(
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        execute_slot_dataflow(
                            3,
                            &driver,
                            &driver.slot_exec_env(),
                            &exec_pool,
                            invalid,
                            vec![],
                            &[],
                            &mut [],
                            &mut SlotProfile::default(),
                            &mut Vec::new(),
                        )
                    }))
                    .is_err()
                );
            }
            drop(exec_pool);
            let exited: std::collections::HashSet<_> = (0..width)
                .map(|_| exited_rx.recv_timeout(Duration::from_secs(5)).unwrap())
                .collect();
            assert_eq!(exited, workers);
            drop(successful);
            drop(anchor);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn native_dataflow_partial_entry_failure_drains_and_restores_candidate() {
        let payer = Keypair::new();
        let absent = Keypair::new();
        let sink = Pubkey::new_unique();
        let system = solana_sdk_ids::system_program::id();
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (sink, AccountSharedData::new(1_000_000, 0, &system)),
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
        let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let hash = driver.last_blockhash().unwrap();
        let transfer = |payer: &Keypair, amount| {
            Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &payer.pubkey(),
                    &sink,
                    amount,
                )],
                Some(&payer.pubkey()),
                &[payer],
                hash,
            )
        };
        // Same entry: first commit succeeds; the absent payer then fails; eight
        // buffered successors sharing the sink must never be dispatched.
        let mut txs = vec![transfer(&payer, 1), transfer(&absent, 2)];
        txs.extend((3..11).map(|amount| transfer(&payer, amount)));
        let entry = Entry::new(&hash, 1, txs);
        let tick = Entry::new(&entry.hash, 1, vec![]);
        let completed = Arc::new(AtomicU64::new(0));
        let observed = completed.clone();
        TEST_COMPLETION_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Arc::new(move |id, sent| {
                if sent {
                    observed.fetch_or(1 << id, Ordering::SeqCst);
                }
            }))
        });
        let result = driver.with_retained_parent(
            &anchor,
            retained_metadata(3, 2, anchor.metadata.block_id),
            || replay_slot(3, 2, vec![entry, tick], &driver, &pool, &pool, 2, 0),
        );
        TEST_COMPLETION_HOOK.with(|hook| *hook.borrow_mut() = None);
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                solana_transaction_error::TransactionError::AccountNotFound
            ))
        ));
        assert_eq!(completed.load(Ordering::SeqCst), 0b11);
        assert_retained_checkpoint_unchanged(&driver, &before);
        assert_eq!(
            anchor
                .accounts
                .get(&sink)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            1_000_000
        );
        // A subsequent clean candidate on the same calling thread remains usable.
        let entries = retained_entries(hash, Some(transfer(&payer, 20)));
        let next = driver
            .with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || replay_slot(3, 2, entries, &driver, &pool, &pool, 2, 0),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            next.bank
                .as_ref()
                .unwrap()
                .accounts
                .get(&sink)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            1_000_020
        );
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(next);
        drop(anchor);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_transaction_rejection_matches_pinned_block_verification() {
        use solana_account::WritableAccount;
        use solana_address_lookup_table_interface::state::{AddressLookupTable, LookupTableMeta};
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        use solana_transaction_error::TransactionError;

        // Agave 3e51643: blockstore_processor::execute_batch calls get_first_error
        // on OUTER processing results before commit. confirm_slot_entries also
        // propagates ALT sanitation errors. Inner errors/FeesOnly still commit.
        for handlers in [1, 4] {
            for case in 0..8 {
                let payer = Keypair::new();
                let absent = Keypair::new();
                let recipient = Pubkey::new_unique();
                let table = Pubkey::new_unique();
                let system = solana_sdk_ids::system_program::id();
                let mut program =
                    AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
                program.set_executable(true);
                let table_data = AddressLookupTable {
                    meta: LookupTableMeta::default(),
                    addresses: std::borrow::Cow::Owned(vec![]),
                }
                .serialize_for_tests()
                .unwrap();
                let mut table_account = AccountSharedData::new(
                    1_000_000,
                    0,
                    &solana_sdk_ids::address_lookup_table::id(),
                );
                table_account.set_data_from_slice(&table_data);
                let accounts = vec![
                    (
                        payer.pubkey(),
                        AccountSharedData::new(50_000_000, 0, &system),
                    ),
                    (recipient, AccountSharedData::new(1_000_000, 0, &system)),
                    (system, program),
                    (table, table_account),
                ];
                let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
                let pool = ThreadPoolBuilder::new()
                    .num_threads(handlers)
                    .build()
                    .unwrap();
                let anchor = retained_anchor(&driver, &pool);
                let blockhash = driver.last_blockhash().unwrap();
                let signer = if case == 0 { &absent } else { &payer };
                let instructions = match case {
                    2 => vec![solana_instruction::Instruction::new_with_bytes(
                        solana_sdk_ids::compute_budget::id(),
                        &[255],
                        vec![],
                    )],
                    5 => vec![solana_instruction::Instruction::new_with_bytes(
                        Pubkey::new_unique(),
                        &[],
                        vec![],
                    )],
                    _ => vec![solana_system_interface::instruction::transfer(
                        &signer.pubkey(),
                        &recipient,
                        if case == 4 { u64::MAX } else { 1 },
                    )],
                };
                let tx = if case >= 6 {
                    VersionedTransaction::try_new(
                        VersionedMessage::V0(v0::Message {
                            header: solana_message::MessageHeader {
                                num_required_signatures: 1,
                                num_readonly_signed_accounts: 0,
                                num_readonly_unsigned_accounts: 0,
                            },
                            account_keys: vec![payer.pubkey()],
                            recent_blockhash: blockhash,
                            instructions: vec![],
                            address_table_lookups: vec![v0::MessageAddressTableLookup {
                                account_key: if case == 6 {
                                    Pubkey::new_unique()
                                } else {
                                    table
                                },
                                writable_indexes: vec![0],
                                readonly_indexes: vec![],
                            }],
                        }),
                        &[&payer],
                    )
                    .unwrap()
                } else {
                    Transaction::new_signed_with_payer(
                        &instructions,
                        Some(&signer.pubkey()),
                        &[signer],
                        if case == 1 {
                            Hash::new_unique()
                        } else {
                            blockhash
                        },
                    )
                    .into()
                };
                let expected = match case {
                    0 => Some(TransactionError::AccountNotFound),
                    1 => Some(TransactionError::BlockhashNotFound),
                    2 => Some(TransactionError::InstructionError(
                        0,
                        solana_instruction::error::InstructionError::InvalidInstructionData,
                    )),
                    3 => Some(TransactionError::AlreadyProcessed),
                    4 | 5 => None,
                    6 => Some(TransactionError::AddressLookupTableNotFound),
                    7 => Some(TransactionError::InvalidAddressLookupTableIndex),
                    _ => unreachable!(),
                };
                let first = Entry {
                    num_hashes: 1,
                    hash: solana_entry::entry::next_hash(&blockhash, 1, std::slice::from_ref(&tx)),
                    transactions: vec![tx.clone()],
                };
                let mut entries = vec![first];
                if case == 3 {
                    entries.push(Entry {
                        num_hashes: 1,
                        hash: solana_entry::entry::next_hash(
                            &entries.last().unwrap().hash,
                            1,
                            std::slice::from_ref(&tx),
                        ),
                        transactions: vec![tx],
                    });
                }
                entries.push(Entry::new(
                    &entries.last().unwrap().hash,
                    3 - entries.len() as u64,
                    vec![],
                ));
                let window = ShredWindow::open(
                    dir.join("rejection-window"),
                    bm_shred::WindowConfig {
                        ram_slots: 4096,
                        ram_bytes: 0,
                    },
                    1,
                )
                .unwrap();
                let (data, _) = Shredder::new(3, 2, 0, 0)
                    .unwrap()
                    .entries_to_merkle_shreds_for_tests(
                        &Keypair::new(),
                        &entries,
                        true,
                        anchor.metadata.block_id,
                        0,
                        0,
                        &ReedSolomonCache::default(),
                        &mut ProcessShredsStats::default(),
                    );
                let tag = data[0].merkle_root().unwrap();
                for shred in data {
                    window.insert_payload(shred.payload()).unwrap();
                }
                let metadata = window.peek_slot_version(3, tag).unwrap().unwrap().0;
                let before = driver.shutdown_checkpoint(2);
                let result = driver.with_retained_parent(&anchor, metadata, || {
                    replay_slot(3, 2, entries, &driver, &pool, &pool, handlers, 0)
                });
                match (&expected, result) {
                    (Some(expected), Err(ReplayFeedError::Transaction(actual))) => {
                        assert_eq!(&actual, expected, "case {case}, handlers {handlers}")
                    }
                    (None, Ok(Some(outcome))) => {
                        let bank = outcome.bank.unwrap();
                        assert!(outcome.outcome.votes.is_empty());
                        assert_eq!(
                            bank.accounts
                                .get(&payer.pubkey())
                                .unwrap()
                                .unwrap()
                                .account
                                .lamports(),
                            49_995_000
                        );
                        assert_eq!(
                            bank.accounts
                                .get(&recipient)
                                .unwrap()
                                .unwrap()
                                .account
                                .lamports(),
                            1_000_000
                        );
                    }
                    _ => {
                        panic!("wrong block verification result: case {case}, handlers {handlers}")
                    }
                }
                assert_retained_checkpoint_unchanged(&driver, &before);
                let mut forks = crate::observer::ObserverForks::new();
                let mut shadow =
                    crate::shadow::ShadowSelector::new(2, anchor.hash, driver.epoch_schedule());
                let mut tower = crate::shadow::ShadowTower::new(2);
                let commitment =
                    Mutex::new(CommitmentTracker::new(2, driver.epoch_stake_catalog()));
                let bridge = Bridge::new();
                let mut confirmed = crate::confirmed::ConfirmedChain::new();
                let result = run_speculative_step(
                    &BTreeMap::from([(3, 2)]),
                    &window,
                    &driver,
                    &pool,
                    &pool,
                    handlers,
                    &mut forks,
                    &mut shadow,
                    &mut tower,
                    &commitment,
                    &bridge,
                    &mut confirmed,
                    &mut RetentionGuard::default(),
                )
                .unwrap();
                assert_eq!(result.is_none(), expected.is_some(), "case {case}");
                assert_eq!(forks.dead_len(), usize::from(expected.is_some()));
                assert_eq!(
                    forks.frozen_hashes_at(3).len(),
                    usize::from(expected.is_none())
                );
                if expected.is_some() {
                    assert!(confirmed.frozen.banks.keys().all(|key| key.0 != 3));
                    assert_eq!(shadow.best(), (2, anchor.hash));
                    assert!(tower.last_voted().is_none());
                }
                assert_retained_checkpoint_unchanged(&driver, &before);
                drop(confirmed);
                drop(forks);
                drop(anchor);
                drop(window);
                drop(driver);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[test]
    fn retained_empty_two_generations_match_straight_line_sysvars_and_hashes() {
        use solana_program_runtime::loaded_programs::{BlockRelation, ForkGraph};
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
        let bridge = Bridge::new();
        let mut slots = BTreeMap::new();
        let mut slot_roots = BTreeMap::new();
        let (_, profiles) = DagState::new();
        let mut stats = FeedStats::new(2, profiles);
        let primary = Hash::new_unique();
        let sibling = Hash::new_unique();
        for (parent_slot, merkle_root) in [(2, primary), (1, sibling), (2, primary)] {
            admit_completion(
                SlotComplete {
                    slot: 3,
                    parent_slot,
                    merkle_root,
                },
                &mut slots,
                &mut slot_roots,
                &driver,
                &bridge,
                &mut stats,
            )
            .unwrap();
        }
        assert_eq!(stats.sibling_completions, 1);
        assert_eq!(slots.get(&3), Some(&2));
        assert_eq!(
            driver.fork_graph.read().unwrap().relationship(2, 3),
            BlockRelation::Unknown
        );
        // Both generations below execute from exact retained parents despite
        // conflicting shared completion edges. Hashes and all sysvars must match
        // the canonical control; the poisoned graph must never be copied in.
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
            let mut entries = retained_entries(blockhash, Some(tx));
            let mut metadata = retained_metadata(4, 3, parent.metadata.block_id);
            if index == 1 {
                assert!(matches!(
                    driver.with_retained_parent(parent, metadata, || {
                        replay_slot(4, 3, entries.clone(), &driver, &pool, &pool, 1, 0)
                    }),
                    Err(ReplayFeedError::Transaction(
                        solana_transaction_error::TransactionError::AccountNotFound
                    ))
                ));
                assert_retained_checkpoint_unchanged(&driver, &before);
                // Retain a valid empty sibling for the later isolation checks;
                // the unfunded spend itself cannot freeze under Agave replay.
                entries = retained_entries(blockhash, None);
                metadata = retained_metadata(4, 3, parent.metadata.block_id);
            }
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
            let metadata = retained_metadata(4, 3, parent.metadata.block_id);
            let mut previous = None;
            for width in [1, 2] {
                let exec_pool = ThreadPoolBuilder::new().num_threads(width).build().unwrap();
                let tx = Transaction::new_signed_with_payer(
                    &[
                        solana_system_interface::instruction::advance_nonce_account(
                            &nonce.pubkey(),
                            &payer.pubkey(),
                        ),
                        solana_system_interface::instruction::transfer(
                            &payer.pubkey(),
                            &sink,
                            amount,
                        ),
                    ],
                    Some(&payer.pubkey()),
                    &[&payer],
                    nonce_hash,
                );
                // Same-entry shared payer: the normal transaction must see the
                // nonce transaction's fee/rollback effects after singleton splitting.
                let normal = Transaction::new_signed_with_payer(
                    &[],
                    Some(&payer.pubkey()),
                    &[&payer],
                    parent_hash,
                );
                let entry = Entry::new(&parent_hash, 1, vec![tx, normal]);
                let tick = Entry::new(&entry.hash, 1, vec![]);
                let payload = vec![entry, tick];
                let result = driver.with_retained_parent(parent, metadata, || {
                    replay_slot(4, 3, payload, &driver, &pool, &exec_pool, width, 0)
                });
                if !processed {
                    assert!(matches!(
                        result,
                        Err(ReplayFeedError::Transaction(
                            solana_transaction_error::TransactionError::BlockhashNotFound
                        ))
                    ));
                    assert_retained_checkpoint_unchanged(&driver, &before);
                    continue;
                }
                let bank = result.unwrap().unwrap().bank.unwrap();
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
                    payer_before - transferred - if processed { 10_000 } else { 0 }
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
                        solana_nonce_account::verify_nonce_account(&advanced, &nonce_hash)
                            .is_none()
                    );
                } else {
                    assert!(bank.accounts.get(&nonce.pubkey()).unwrap().is_none());
                }
                assert_retained_checkpoint_unchanged(&driver, &before);
                let images: std::collections::BTreeMap<_, _> = bank
                    .accounts
                    .root_delta()
                    .keys()
                    .chain([payer.pubkey(), nonce.pubkey(), sink].iter())
                    .map(|key| {
                        (
                            *key,
                            bank.accounts.get(key).unwrap().map(|value| value.account),
                        )
                    })
                    .collect();
                let comparison = (
                    bank.hash,
                    images,
                    driver.status_checkpoint_sections(&bank).unwrap(),
                    bank.bank_snapshot().unwrap().capitalization(),
                );
                if let Some(previous) = &previous {
                    assert_eq!(previous, &comparison);
                }
                previous = Some(comparison);
            }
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
    fn native_delivery_executes_prefix_before_later_admission_failure() {
        use solana_account::WritableAccount;

        for width in [1, 2] {
            let payer = Keypair::new();
            let recipient = Pubkey::new_unique();
            let rejected_recipient = Pubkey::new_unique();
            let system = solana_sdk_ids::system_program::id();
            let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
            program.set_executable(true);
            let accounts = vec![
                (
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &system),
                ),
                (recipient, AccountSharedData::new(1_000_000, 0, &system)),
                (
                    rejected_recipient,
                    AccountSharedData::new(1_000_000, 0, &system),
                ),
                (system, program),
            ];
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
            let pool = ThreadPoolBuilder::new().num_threads(width).build().unwrap();
            let anchor = retained_anchor(&driver, &pool);
            let before = driver.shutdown_checkpoint(2);
            let parent_hash = driver.last_blockhash().unwrap();
            let prefix = Entry::new(
                &parent_hash,
                1,
                vec![solana_system_transaction::transfer(
                    &payer,
                    &recipient,
                    10,
                    parent_hash,
                )],
            );
            let duplicate =
                solana_system_transaction::transfer(&payer, &rejected_recipient, 20, parent_hash);
            let rejected = Entry::new(&prefix.hash, 1, vec![duplicate.clone(), duplicate]);
            let tick = Entry::new(&rejected.hash, 1, vec![]);
            let payload = vec![prefix, rejected, tick];
            let (ticks, hashes) = driver.tick_params(3);
            verify_ticks(3, 2, &payload, ticks, hashes).unwrap();
            let charged = driver.store.retained_bytes();
            let result = driver.with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || {
                    let result = replay_slot(3, 2, payload, &driver, &pool, &pool, width, 0);
                    // Inspect BEFORE restoration: an unchanged checkpoint alone
                    // cannot prove that native valid-prefix execution happened.
                    let scratch = driver.active_scratch().unwrap();
                    assert_eq!(
                        scratch
                            .get(&recipient, 3)
                            .unwrap()
                            .unwrap()
                            .account
                            .lamports(),
                        1_000_010
                    );
                    assert_eq!(
                        scratch
                            .get(&rejected_recipient, 3)
                            .unwrap()
                            .unwrap()
                            .account
                            .lamports(),
                        1_000_000
                    );
                    result
                },
            );
            assert!(matches!(
                result,
                Err(ReplayFeedError::Transaction(
                    solana_transaction_error::TransactionError::AlreadyProcessed
                ))
            ));
            assert_retained_checkpoint_unchanged(&driver, &before);
            assert_eq!(driver.store.retained_bytes(), charged);
            drop(anchor);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn duplicate_key_entry_rejects_before_execution_with_zero_side_effects() {
        use solana_account::WritableAccount;
        use solana_message::MessageHeader;
        use solana_message::compiled_instruction::CompiledInstruction;

        // Pinned block verification: a duplicate account key is an outer
        // batch-lock error (AccountLoadedTwice via validate_account_locks), so
        // the entry dies before execution — no fees, no writes, no status
        // cache, checkpoint byte-identical to the anchor's.
        let payer = Keypair::new();
        let system = solana_sdk_ids::system_program::id();
        let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        program.set_executable(true);
        let accounts = vec![
            (
                payer.pubkey(),
                AccountSharedData::new(50_000_000, 0, &system),
            ),
            (system, program),
        ];
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let parent_blockhash = driver.last_blockhash().unwrap();
        // A legacy transfer whose compiled message names the payer twice
        // (writable signer at 0, writable duplicate at 2). Properly signed —
        // the rejection must come from the lock stage, not verification.
        let transfer =
            solana_system_interface::instruction::transfer(&payer.pubkey(), &payer.pubkey(), 1);
        let message = Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 1,
            },
            account_keys: vec![payer.pubkey(), system, payer.pubkey()],
            recent_blockhash: parent_blockhash,
            instructions: vec![CompiledInstruction {
                program_id_index: 1,
                accounts: vec![0, 2],
                data: transfer.data,
            }],
        };
        let tx = Transaction::new(&[&payer], message, parent_blockhash);
        let payload = retained_entries(parent_blockhash, Some(tx));
        let result = driver.with_retained_parent(
            &anchor,
            retained_metadata(3, 2, anchor.metadata.block_id),
            || replay_slot(3, 2, payload, &driver, &pool, &pool, 1, 0),
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                solana_transaction_error::TransactionError::AccountLoadedTwice
            ))
        ));
        assert_retained_checkpoint_unchanged(&driver, &before);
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
        retained_svm_program_fixture(false);
    }

    #[test]
    fn same_entry_program_and_stake_commits_roll_back_on_outer_failure() {
        if !in_bounded_execution_child(
            "feed::tests::same_entry_program_and_stake_commits_roll_back_on_outer_failure",
            "BM_TEST_SBF_EXECUTION_CHILD",
        ) {
            return;
        }
        retained_svm_program_fixture(true);
    }

    fn retained_svm_program_fixture(reject_after_mutations: bool) {
        use solana_account::WritableAccount;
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
        let mut accounts = vec![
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
        let stake_key = Pubkey::new_unique();
        if reject_after_mutations {
            use solana_stake_interface::{
                stake_flags::StakeFlags,
                state::{Delegation, Meta, Stake, StakeStateV2},
            };
            #[allow(deprecated)] // Real serialized legacy reserve at the pinned rent.
            let meta = Meta {
                rent_exempt_reserve: Rent::default().minimum_balance(StakeStateV2::size_of()),
                ..Meta::default()
            };
            let mut data = bincode::serialize(&StakeStateV2::Stake(
                meta,
                Stake {
                    delegation: Delegation::new(&Pubkey::new_unique(), 42, u64::MAX),
                    credits_observed: 0,
                },
                StakeFlags::empty(),
            ))
            .unwrap();
            data.resize(StakeStateV2::size_of(), 0);
            let mut stake = account(data, solana_sdk_ids::stake::id(), false);
            stake.set_lamports(stake.lamports() + 42);
            accounts.push((stake_key, stake));
        }
        let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
        let driver = Arc::new(driver);
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let anchor = retained_anchor(&driver, &pool);
        let before = driver.shutdown_checkpoint(2);
        let canonical_cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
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
        if reject_after_mutations {
            use solana_svm_type_overrides::sync::Arc as SvmArc;
            let hash = driver.last_blockhash().unwrap();
            let entry = Entry::new(&hash, 1, vec![invoke(hash)]);
            let tick = Entry::new(&entry.hash, 2, vec![]);
            let parent = driver
                .with_retained_parent(
                    &anchor,
                    retained_metadata(3, 2, anchor.metadata.block_id),
                    || replay_slot(3, 2, vec![entry, tick], &driver, &pool, &pool, 1, 0),
                )
                .unwrap()
                .unwrap()
                .bank
                .unwrap();
            let original_program = driver.compiled_program_for_test(&program).unwrap();
            let parent_status = driver.status_checkpoint_sections(&parent).unwrap();
            let parent_capitalization = parent.bank_snapshot().unwrap().capitalization();
            let original_stake = driver
                .cached_stake_for_test(&stake_key)
                .expect("valid cached stake");
            let original_accounts: Vec<_> = [
                program,
                programdata,
                buffer,
                stake_key,
                payer.pubkey(),
                sink,
            ]
            .into_iter()
            .map(|key| {
                (
                    key,
                    parent
                        .accounts
                        .get(&key)
                        .unwrap()
                        .map(|value| value.account),
                )
            })
            .collect();
            let hash =
                Hash::new_from_array(parent.bank_snapshot().unwrap().latest_blockhash().hash);
            for width in [1, 2] {
                let absent = Keypair::new();
                let exec_pool = ThreadPoolBuilder::new().num_threads(width).build().unwrap();
                let active = Arc::new(AtomicU64::new(0));
                TEST_HANDLER_LIFETIME_HOOK.with(|hook| {
                    let active = active.clone();
                    *hook.borrow_mut() = Some(Arc::new(move |starting| {
                        if starting {
                            active.fetch_add(1, Ordering::SeqCst);
                        } else {
                            assert!(active.fetch_sub(1, Ordering::SeqCst) > 0);
                        }
                    }));
                });
                // Real SBF success -> rejected mutations -> identical SBF success
                // on ONE pool. Width one guarantees the same TLS VM scratch is
                // reused; the other width retains the parallel rollback coverage.
                let sibling_metadata = retained_metadata(4, 3, parent.metadata.block_id);
                let entry = Entry::new(&hash, 1, vec![invoke(hash)]);
                let tick = Entry::new(&entry.hash, 2, vec![]);
                let clean = driver
                    .with_retained_parent(&parent, sibling_metadata, || {
                        replay_slot(
                            4,
                            3,
                            vec![entry, tick],
                            &driver,
                            &pool,
                            &exec_pool,
                            width,
                            0,
                        )
                    })
                    .unwrap()
                    .unwrap()
                    .bank
                    .unwrap();
                assert_eq!(active.load(Ordering::SeqCst), 0);
                assert!(driver.active_scratch().is_none());
                assert_retained_checkpoint_unchanged(&driver, &before);
                let clean_status = driver.status_checkpoint_sections(&clean).unwrap();
                let txs = vec![
                    Transaction::new_signed_with_payer(
                        &[instruction::upgrade(
                            &program,
                            &buffer,
                            &payer.pubkey(),
                            &payer.pubkey(),
                        )],
                        Some(&payer.pubkey()),
                        &[&payer],
                        hash,
                    ),
                    Transaction::new_signed_with_payer(
                        &[solana_system_interface::instruction::transfer(
                            &payer.pubkey(),
                            &stake_key,
                            1000,
                        )],
                        Some(&payer.pubkey()),
                        &[&payer],
                        hash,
                    ),
                    // The stake write lock orders this OUTER failure after both
                    // singleton commits, even when two handlers are available.
                    Transaction::new_signed_with_payer(
                        &[solana_system_interface::instruction::transfer(
                            &absent.pubkey(),
                            &stake_key,
                            1,
                        )],
                        Some(&absent.pubkey()),
                        &[&absent],
                        hash,
                    ),
                ];
                let entry = Entry::new(&hash, 1, txs);
                let tick = Entry::new(&entry.hash, 2, vec![]);
                let committed = Arc::new(AtomicU64::new(0));
                let observed = committed.clone();
                let active_driver = driver.clone();
                let old_program = original_program.clone();
                let old_stake = original_stake.clone();
                TEST_COMPLETION_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Arc::new(move |id, sent| {
                        if sent {
                            return;
                        }
                        let scratch = active_driver.active_scratch().unwrap();
                        if id == 0 {
                            let data = scratch.get(&programdata, 4).unwrap().unwrap().account;
                            assert!(matches!(
                                bincode::deserialize::<UpgradeableLoaderState>(data.data())
                                    .unwrap(),
                                UpgradeableLoaderState::ProgramData { slot: 4, .. }
                            ));
                            assert!(scratch.get(&buffer, 4).unwrap().is_none());
                            let cache = active_driver
                                .processor
                                .read()
                                .unwrap()
                                .global_program_cache
                                .clone();
                            assert!(
                                cache.read().unwrap().get_flattened_entries().iter().any(
                                    |(key, _, entry)| {
                                        *key == program
                                            && entry.deployment_slot == 4
                                            && !SvmArc::ptr_eq(entry, &old_program)
                                    }
                                ),
                                "upgrade must reach the private compiled cache before failure"
                            );
                            observed.fetch_or(1, Ordering::SeqCst);
                        } else if id == 1 {
                            let cached = active_driver.cached_stake_for_test(&stake_key).unwrap();
                            assert_eq!(cached.lamports(), old_stake.lamports() + 1000);
                            assert_eq!(cached.data(), old_stake.data());
                            assert_eq!(
                                scratch.get(&stake_key, 4).unwrap().unwrap().account,
                                cached
                            );
                            observed.fetch_or(2, Ordering::SeqCst);
                        } else {
                            assert_eq!(observed.load(Ordering::SeqCst), 3);
                        }
                    }))
                });
                let result = driver.with_retained_parent(
                    &parent,
                    retained_metadata(4, 3, parent.metadata.block_id),
                    || {
                        replay_slot(
                            4,
                            3,
                            vec![entry, tick],
                            &driver,
                            &pool,
                            &exec_pool,
                            width,
                            0,
                        )
                    },
                );
                TEST_COMPLETION_HOOK.with(|hook| *hook.borrow_mut() = None);
                assert_eq!(active.load(Ordering::SeqCst), 0);
                assert!(driver.active_scratch().is_none());
                assert!(matches!(
                    result,
                    Err(ReplayFeedError::Transaction(
                        solana_transaction_error::TransactionError::AccountNotFound
                    ))
                ));
                assert_eq!(committed.load(Ordering::SeqCst), 3);
                assert_retained_checkpoint_unchanged(&driver, &before);
                assert!(driver.bank_hash_at(4).is_none());
                assert_eq!(
                    driver.cached_stake_for_test(&stake_key).unwrap(),
                    original_stake
                );
                assert_eq!(
                    driver.status_checkpoint_sections(&parent).unwrap(),
                    parent_status
                );
                assert_eq!(
                    parent.bank_snapshot().unwrap().capitalization(),
                    parent_capitalization
                );
                for (key, original) in &original_accounts {
                    assert_eq!(
                        &parent.accounts.get(key).unwrap().map(|value| value.account),
                        original
                    );
                }
                assert!(Arc::ptr_eq(
                    &canonical_cache,
                    &driver.processor.read().unwrap().global_program_cache
                ));
                assert!(
                    canonical_cache
                        .read()
                        .unwrap()
                        .get_slot_versions_for_tests(&program)
                        .iter()
                        .all(|entry| entry.deployment_slot < 4),
                    "rejected upgrade must be pruned before another bank can execute"
                );
                let entry = Entry::new(&hash, 1, vec![invoke(hash)]);
                let tick = Entry::new(&entry.hash, 2, vec![]);
                let sibling = driver
                    .with_retained_parent(&parent, sibling_metadata, || {
                        replay_slot(
                            4,
                            3,
                            vec![entry, tick],
                            &driver,
                            &pool,
                            &exec_pool,
                            width,
                            0,
                        )
                    })
                    .unwrap()
                    .unwrap()
                    .bank
                    .unwrap();
                TEST_HANDLER_LIFETIME_HOOK.with(|hook| *hook.borrow_mut() = None);
                assert_eq!(active.load(Ordering::SeqCst), 0);
                assert!(driver.active_scratch().is_none());
                assert_eq!(clean.hash, sibling.hash);
                assert_eq!(
                    clean.bank_snapshot().unwrap().capitalization(),
                    sibling.bank_snapshot().unwrap().capitalization()
                );
                assert_eq!(
                    driver.status_checkpoint_sections(&sibling).unwrap(),
                    clean_status
                );
                let keys: std::collections::BTreeSet<_> = accounts
                    .iter()
                    .map(|(key, _)| *key)
                    .chain(clean.accounts.root_delta().keys().copied())
                    .chain(sibling.accounts.root_delta().keys().copied())
                    .collect();
                for key in keys {
                    assert_eq!(
                        clean.accounts.get(&key).unwrap().map(|value| value.account),
                        sibling
                            .accounts
                            .get(&key)
                            .unwrap()
                            .map(|value| value.account)
                    );
                }
                assert_eq!(
                    sibling
                        .accounts
                        .get(&sink)
                        .unwrap()
                        .unwrap()
                        .account
                        .lamports(),
                    2_000_000
                );
                assert!(matches!(
                    driver.compiled_program_for_test(&program).unwrap().program,
                    solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(_)
                ));
                assert_eq!(
                    driver.status_checkpoint_sections(&parent).unwrap(),
                    parent_status
                );
                assert_retained_checkpoint_unchanged(&driver, &before);
            }
            drop(parent);
            drop(anchor);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
            return;
        }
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
        let exec_pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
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
            let result = replay_slot(3, 2, entries, &driver, &pool, &exec_pool, 2, 0);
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
        assert_eq!(canonical_cache.is_poisoned(), !during_extract);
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
    fn retained_handler_rejection_outranks_pressure_and_keeps_observed_error_order() {
        use solana_transaction_error::TransactionError;
        let exec_pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        for pressure in [false, true] {
            for first in [0, 1] {
                let payer = Keypair::new();
                let absent = Keypair::new();
                let accounts = [(
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &solana_sdk_ids::system_program::id()),
                )];
                let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 2);
                let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
                let parent = retained_anchor(&driver, &pool);
                let before = driver.shutdown_checkpoint(2);
                let result = driver.with_retained_parent(
                    &parent,
                    retained_metadata(3, 2, parent.metadata.block_id),
                    || {
                        prepare_test_slot(&driver, 3, 2)?;
                        let hash = driver.last_blockhash().unwrap();
                        let mut batches = Vec::new();
                        let mut locks = Vec::new();
                        for (signer, hash) in [
                            (&payer, if pressure { hash } else { Hash::new_unique() }),
                            (&absent, hash),
                            (&payer, Hash::new_unique()),
                        ] {
                            let entry = Entry::new(
                                &hash,
                                1,
                                vec![Transaction::new_signed_with_payer(
                                    &[],
                                    Some(&signer.pubkey()),
                                    &[signer],
                                    hash,
                                )],
                            );
                            let (txs, signatures) = sanitize_entry(
                                &entry,
                                &driver.address_loader(3),
                                &driver.sanitize_params(),
                                &pool,
                                &driver,
                            )?;
                            signatures.verify()?;
                            locks.push((locks.len(), 0));
                            batches.push(txs);
                        }
                        let exhausted = if pressure {
                            Some(
                                driver.store.reserve_retained_bytes(
                                    crate::overlay::MAX_RETAINED_BYTES
                                        - driver.store.retained_bytes()
                                        - retained_bytes(
                                            3,
                                            batches
                                                .iter()
                                                .flatten()
                                                .map(|tx| tx.account_keys().len())
                                                .sum(),
                                        ),
                                )?,
                            )
                        } else {
                            None
                        };
                        let (sent, received) = crossbeam_channel::bounded(1);
                        let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
                        let completed = Arc::new(AtomicU64::new(0));
                        let observed = completed.clone();
                        TEST_COMPLETION_HOOK.with(|hook| {
                            *hook.borrow_mut() = Some(Arc::new(move |id, after_send| {
                                assert!(id < 2, "buffered successor dispatched after failure");
                                // Both handlers have completed execute/commit before
                                // either error becomes observable to the coordinator.
                                if id == first && !after_send {
                                    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                                }
                                if id == first && after_send {
                                    sent.send(()).unwrap();
                                }
                                if id != first && !after_send {
                                    ready_tx.send(()).unwrap();
                                    received.recv_timeout(Duration::from_secs(5)).unwrap();
                                }
                                if after_send {
                                    observed.fetch_or(1 << id, Ordering::SeqCst);
                                }
                            }))
                        });
                        let result = execute_slot_dataflow(
                            3,
                            &driver,
                            &driver.slot_exec_env(),
                            &exec_pool,
                            2,
                            batches,
                            &locks,
                            &mut [0, 0, 0],
                            &mut SlotProfile::default(),
                            &mut Vec::new(),
                        );
                        TEST_COMPLETION_HOOK.with(|hook| *hook.borrow_mut() = None);
                        assert_ne!(completed.load(Ordering::SeqCst) & (1 << first), 0);
                        drop(exhausted);
                        result
                    },
                );
                let expected = if pressure || first == 1 {
                    TransactionError::AccountNotFound
                } else {
                    TransactionError::BlockhashNotFound
                };
                assert!(
                    matches!(result, Err(ReplayFeedError::Transaction(ref actual)) if *actual == expected)
                );
                assert_retained_checkpoint_unchanged(&driver, &before);
                assert!(driver.bank_hash_at(3).is_none());
                drop(parent);
                drop(driver);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[test]
    fn retained_handler_capacity_refusal_does_not_cancel_program_cache() {
        if !in_bounded_execution_child(
            "feed::tests::retained_handler_capacity_refusal_does_not_cancel_program_cache",
            "BM_TEST_TYPED_PRESSURE_CHILD",
        ) {
            return;
        }
        // main fences the process fatal in its global panic hook, even for
        // caught panics. A typed capacity refusal must never invoke that hook.
        let panic_count = Arc::new(AtomicU64::new(0));
        let observed_panics = panic_count.clone();
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            observed_panics.fetch_add(1, Ordering::SeqCst);
            previous(info);
        }));
        let exec_pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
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
                    crate::overlay::MAX_RETAINED_BYTES
                        - driver.store.retained_bytes()
                        - retained_bytes(
                            txs.len(),
                            txs.iter().map(|tx| tx.account_keys().len()).sum(),
                        ),
                )?;
                let result = execute_slot_dataflow(
                    3,
                    &driver,
                    &driver.slot_exec_env(),
                    &exec_pool,
                    2,
                    vec![txs],
                    &[(0, 0)],
                    &mut [0],
                    &mut SlotProfile::default(),
                    &mut Vec::new(),
                );
                drop(exhausted);
                assert_eq!(
                    panic_count.load(Ordering::SeqCst),
                    0,
                    "capacity refusal invoked process-fatal panic hook"
                );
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
            &mut RetentionGuard::default(),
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
        // A full budget defers selection at high water (pre-cutover typed
        // fatal removed); the sustained-wedge fatal belongs to the feed loop.
        assert!(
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
                &mut RetentionGuard::default()
            )
            .unwrap()
            .is_none(),
            "high-water pressure defers retained work, not a fatal"
        );
        assert_eq!(forks.dead_len(), 0, "budget pressure is not a dead bank");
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
                &mut RetentionGuard::default(),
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
                &mut RetentionGuard::default(),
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
            &mut RetentionGuard::default(),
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
    ) -> Result<ReplayTransaction, TransactionError> {
        let serialized_message = tx.message.serialize();
        create_replay_transaction(
            tx,
            &serialized_message,
            &sanitize_params(enable_tx_v1),
            solana_message::SimpleAddressLoader::Enabled(v0::LoadedAddresses::default()),
        )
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

        let runtime = create_replay_transaction(
            tx,
            &serialized_message,
            &sanitize_params(true),
            solana_message::SimpleAddressLoader::Disabled,
        )
        .unwrap();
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
            let bytes = tx.message.serialize();
            create_replay_transaction(
                tx,
                &bytes,
                &sanitize_params(false),
                driver.address_loader(1),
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
        assert_eq!(
            harvested
                .iter()
                .map(crate::replay_admission::IdentifiedVote::bank_vote)
                .collect::<Vec<_>>(),
            [(vote.pubkey(), 1, bank_hash)]
        );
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
            // The native vote program does not validate block_id. Preserve the
            // signed field only for successful votes; admission still needs a
            // stake quorum binding this ID, not just transaction success.
            let signed_block_id = Hash::new_unique();
            let mut tower_sync = TowerSync::new_from_slot(1, attested);
            tower_sync.block_id = signed_block_id;
            let tx = Transaction::new_signed_with_payer(
                &[solana_vote_program::vote_instruction::tower_sync(
                    &vote_pubkey,
                    &authorized.pubkey(),
                    tower_sync,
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
                            execute_and_commit_entry(&driver, &env, 2, &txs, None)
                        })
                    })
                    .join()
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
            if !funded {
                assert!(matches!(
                    done,
                    Err(ReplayFeedError::Transaction(
                        solana_transaction_error::TransactionError::AccountNotFound
                    ))
                ));
                assert_eq!(oracle.stats().computed, 1);
                driver.abort_bank().unwrap();
                drop(driver);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
                continue;
            }
            let done = done.unwrap();
            let computed_hash = driver.finalize_slot(2, 1, last_blockhash, &pool).unwrap();
            let outcome = SlotOutcome {
                entry_count: 2,
                tx_count: 1,
                profile: SlotProfile::default(),
                computed_hash,
                votes: done
                    .votes
                    .iter()
                    .map(crate::replay_admission::IdentifiedVote::bank_vote)
                    .collect(),
                identified_votes: done.votes,
                bank_vote_lockouts: driver.bank_vote_lockouts(2),
                selection_charge: None,
                dag_job: None,
            };
            let successful = valid_hash && funded;
            assert_eq!(
                outcome
                    .identified_votes
                    .iter()
                    .filter_map(|vote| vote.block_id)
                    .collect::<Vec<_>>(),
                if successful {
                    vec![signed_block_id]
                } else {
                    vec![]
                }
            );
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
    fn shared_native_tick_segments_preserve_cumulative_hash_count_and_finality() {
        use solana_ledger::{
            block_error::BlockError,
            blockstore_processor::{TickVerificationContext, verify_ticks_with_context},
        };

        let tx = solana_system_transaction::transfer(
            &solana_keypair::Keypair::new(),
            &Pubkey::new_unique(),
            1,
            Hash::default(),
        );
        let first = Entry::new(&Hash::default(), 1, vec![tx.clone()]);
        let first_tick = Entry::new(&first.hash, 3, vec![]);
        let second = Entry::new(&first_tick.hash, 2, vec![tx]);
        let last_tick = Entry::new(&second.hash, 2, vec![]);
        let entries = vec![first, first_tick, second, last_tick];
        let context = TickVerificationContext {
            slot: 2,
            tick_height: 4,
            max_tick_height: 6,
            hashes_per_tick: Some(4),
            alpenglow_ticks: false,
        };
        assert!(verify_ticks(2, 1, &entries, 2, Some(4)).is_ok());
        // Both DATA_COMPLETE boundaries split a tick's hash accumulation. Only
        // the terminal range is slot-full, even when all ranges arrived at once.
        let mut hashes = 0;
        let mut height = context.tick_height;
        for (range, full, expected_hashes) in [(0..1, false, 1), (1..3, false, 2), (3..4, true, 0)]
        {
            let batch = &entries[range];
            verify_ticks_with_context(
                TickVerificationContext {
                    tick_height: height,
                    ..context
                },
                batch,
                full,
                &mut hashes,
            )
            .unwrap();
            height += batch.tick_count();
            assert_eq!(hashes, expected_hashes);
        }
        assert_eq!(height, context.max_tick_height);
        assert_eq!(
            verify_ticks_with_context(context, &entries, false, &mut 0),
            Err(BlockError::InvalidLastTick)
        );
        assert_eq!(
            verify_ticks_with_context(context, &entries[..1], true, &mut 0),
            Err(BlockError::TooFewTicks)
        );
    }

    #[test]
    fn verify_ticks_accepts_a_full_slot() {
        // Contiguous: slot 2, parent 1 → exactly ticks_per_slot ticks.
        let (entries, _) = tick_run(&Hash::default(), 64, 12_500);
        assert!(verify_ticks(2, 1, &entries, 64, Some(12_500)).is_ok());
    }

    #[test]
    fn verification_wall_metrics_cover_success_and_early_failures() {
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let (valid, _) = tick_run(&Hash::default(), 2, 4);
        for failure in 0..3 {
            let mut entries = valid.clone();
            if failure == 1 {
                entries.pop();
            }
            if failure == 2 {
                entries[0].hash = Hash::new_unique();
            }
            let timings = bm_metrics::Collector::default();
            let result = metrics::with_local_recorder(&timings, || {
                verify_block(2, 1, &entries, &Hash::default(), 2, Some(4), &[], &pool)
            });
            assert_eq!(result.is_ok(), failure == 0);
            let timings = timings.render();
            crate::wall_metrics::assert_partition(&timings, "verify");
            let outcome = if failure == 0 { "ok" } else { "failed" };
            assert!(
                timings.contains(&format!("scope=\"verify\",outcome=\"{outcome}\"}} 1\n")),
                "{timings}"
            );
            if failure != 0 {
                assert!(
                    timings.contains("scope=\"verify\",stage=\"signatures\"} 0\n"),
                    "{timings}"
                );
            }
        }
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
    fn heal_pass_heals_completion_map_hole_from_window_state() {
        use solana_entry::entry::Entry;
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        use solana_program_runtime::loaded_programs::ForkGraph;

        let (driver, worker, driver_dir, _) = replay_test_driver();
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
        // 568 completed through the normal path earlier (edge present);
        // only 567's edge was lost with the map hole.
        driver.fork_graph.write().unwrap().insert_edge(568, 567);
        let mut cursor = 565;
        heal_completions(&mut slots, &window, &driver, &mut cursor);
        // The healed slot's ancestry edge landed in lockstep with the map.
        assert_eq!(
            driver.fork_graph.read().unwrap().relationship(567, 568),
            solana_program_runtime::loaded_programs::BlockRelation::Ancestor
        );
        assert_eq!(slots.get(&567), Some(&566), "hole healed from window state");
        assert_eq!(slots.len(), 3, "existing entries untouched");
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(driver_dir).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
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
    fn alt_resolution_failure_rejects_the_entire_entry() {
        // Pinned confirm_slot_entries propagates Bank transaction sanitation
        // errors rather than filtering the failing transaction out of the block.
        let (driver, worker, dir, _) = replay_test_driver();
        let loader = crate::alt::StoreAddressLoader::new(
            driver.store.clone(),
            driver.current_slot(),
            std::sync::Arc::new(solana_slot_hashes::SlotHashes::new(&[])),
        )
        .with_entry_index(7);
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
            transactions: vec![legacy.clone(), v0_tx, legacy],
        };
        assert!(matches!(
            sanitize_entry(&entry, &loader, &sanitize, &pool, &driver),
            Err(ReplayFeedError::Transaction(
                solana_transaction_error::TransactionError::AddressLookupTableNotFound
            ))
        ));
        let capture = driver
            .fatal_tx_capture()
            .expect("selected ALT error evidence");
        assert_eq!(capture.entry_index, 7);
        assert_eq!(capture.transaction_index, Some(1));
        assert_eq!(capture.referenced_tables, vec![missing_table]);
        assert_eq!(
            capture.tx_bytes,
            wincode::serialize(&entry.transactions[1]).unwrap()
        );
        drop(loader);
        drop(pool);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn owned_batch_preparation_matches_native_thresholds_and_preserves_poh() {
        let (driver, worker, dir, hash) = replay_test_driver();
        let pool = ThreadPoolBuilder::new().num_threads(4).build().unwrap();
        let loader = driver.address_loader(driver.current_slot());
        let sanitize = driver.sanitize_params();
        let payer = Keypair::new();
        for count in [0, 1, 199, 200, 201] {
            let mut previous = hash;
            let mut entries = vec![Entry::new(&previous, 1, vec![])];
            previous = entries[0].hash;
            for _ in 0..count {
                let tx = Transaction::new_signed_with_payer(
                    &[solana_system_interface::instruction::transfer(
                        &payer.pubkey(),
                        &Pubkey::new_unique(),
                        1,
                    )],
                    Some(&payer.pubkey()),
                    &[&payer],
                    hash,
                );
                let entry = Entry::new(&previous, 1, vec![tx]);
                previous = entry.hash;
                entries.push(entry);
            }
            entries.push(Entry::new(&previous, 1, vec![]));
            let native = entry::validate_and_hash_transactions(
                entries.clone(),
                count,
                &pool,
                |tx, bytes| create_replay_transaction(tx, bytes, &sanitize, loader.clone()),
            )
            .unwrap();
            let baseline = driver.store.retained_bytes();
            let charge = driver
                .store
                .reserve_retained_bytes(preparation_retained_bytes(&entries).unwrap())
                .unwrap();
            let poh = entry::entries_to_verification_data(&entries);
            let prepared =
                sanitize_owned_batch(entries, 17, &loader, &sanitize, &pool, &driver, &charge)
                    .unwrap();
            assert_eq!(prepared.entries.len(), count + 2);
            for (actual, expected) in prepared.entries.iter().zip(&native.entries) {
                match (actual, expected) {
                    (EntryType::Tick(a), EntryType::Tick(b)) => assert_eq!(a, b),
                    (EntryType::Transactions(a), EntryType::Transactions(b)) => {
                        assert_eq!(a.len(), b.len());
                        for (a, b) in a.iter().zip(b) {
                            assert_eq!(a.message_hash(), b.message_hash());
                            assert_eq!(a.account_keys(), b.account_keys());
                            assert_eq!(a.signature(), b.signature());
                        }
                    }
                    _ => panic!("native entry kind/order changed"),
                }
            }
            assert_eq!(
                prepared.unverified_signatures.verify(),
                native.unverified_signatures.verify()
            );
            assert!(entry::verify_entries_cpu_in_pool(&poh, &hash, &pool).status());
            assert_eq!(driver.store.retained_bytes(), baseline + charge.bytes());
            drop((prepared, poh, charge));
            assert_eq!(driver.store.retained_bytes(), baseline);
        }
        drop(loader);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn owned_batch_preparation_captures_selected_parallel_failure_after_move() {
        for parallel in [false, true] {
            let (driver, worker, dir, hash) = replay_test_driver();
            let pool = ThreadPoolBuilder::new().num_threads(4).build().unwrap();
            let loader = driver.address_loader(driver.current_slot());
            let sanitize = driver.sanitize_params();
            let payer = Keypair::new();
            let good =
                Transaction::new_signed_with_payer(&[], Some(&payer.pubkey()), &[&payer], hash);
            let mut bad: VersionedTransaction = good.clone().into();
            let VersionedMessage::Legacy(message) = &mut bad.message else {
                unreachable!()
            };
            message.header.num_required_signatures = 2;
            let evidence = wincode::serialize(&bad).unwrap();
            let count = if parallel { 200 } else { 3 };
            let mut entries: Vec<_> = (0..count)
                .map(|_| Entry::new(&hash, 1, vec![good.clone()]))
                .collect();
            entries.insert(0, Entry::new(&hash, 1, vec![]));
            entries[2].transactions[0] = bad.clone();
            entries[count].transactions[0] = bad;
            let baseline = driver.store.retained_bytes();
            let charge = driver
                .store
                .reserve_retained_bytes(preparation_retained_bytes(&entries).unwrap())
                .unwrap();
            let result =
                sanitize_owned_batch(entries, 37, &loader, &sanitize, &pool, &driver, &charge);
            assert!(matches!(
                result,
                Err(ReplayFeedError::Transaction(
                    TransactionError::SanitizeFailure
                ))
            ));
            let capture = driver.fatal_tx_capture().unwrap();
            assert!(capture.entry_index == 39 || (parallel && capture.entry_index == 37 + count));
            assert_eq!(capture.transaction_index, Some(0));
            assert_eq!(capture.tx_bytes, evidence);
            assert_eq!(capture.error, TransactionError::SanitizeFailure.to_string());
            let charged = charge.bytes();
            drop(charge);
            assert_eq!(driver.store.retained_bytes(), baseline + charged);
            assert_eq!(
                capture._preparation_charge.as_ref().unwrap().bytes(),
                charged
            );
            drop(capture);
            drop(loader);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn owned_batch_preparation_reservation_refuses_before_slot_mutation() {
        let (driver, worker, dir, hash) = replay_test_driver();
        let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let before = driver.shutdown_checkpoint(1);
        let baseline = driver.store.retained_bytes();
        let exhausted = driver
            .store
            .reserve_retained_bytes(crate::overlay::MAX_RETAINED_BYTES - baseline)
            .unwrap();
        let result = super::replay_slot(
            2,
            1,
            vec![Entry::new(&hash, 2, vec![])],
            &driver,
            &pool,
            &pool,
            1,
            0,
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Overlay(
                OverlayError::RetentionExceeded { .. }
            ))
        ));
        assert_eq!(driver.current_slot(), 1);
        assert!(driver.fatal_tx_capture().is_none());
        assert_retained_checkpoint_unchanged(&driver, &before);
        drop(exhausted);
        assert_eq!(driver.store.retained_bytes(), baseline);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn non_alt_sanitize_failures_remain_fatal() {
        // A signer-count sanitize failure still rejects the entire entry.
        let (driver, worker, dir, _) = replay_test_driver();
        let loader = crate::alt::StoreAddressLoader::new(
            driver.store.clone(),
            driver.current_slot(),
            std::sync::Arc::new(solana_slot_hashes::SlotHashes::new(&[])),
        )
        .with_entry_index(9);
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
        let capture = driver
            .fatal_tx_capture()
            .expect("pre-callback failure must have evidence");
        assert_eq!(capture.entry_index, 9);
        assert_eq!(capture.transaction_index, Some(0));
        assert_eq!(
            capture.tx_bytes,
            wincode::serialize(&entry.transactions[0]).unwrap()
        );
        assert_eq!(capture.error, TransactionError::SanitizeFailure.to_string());
        drop(loader);
        drop(pool);
        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
