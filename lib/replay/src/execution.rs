use crossbeam_channel::{Sender, unbounded};
use rayon::ThreadPool;
use rayon::prelude::*;
use solana_clock::Slot;
use solana_entry::entry::{EntryVerificationData, verify_entries_cpu_in_pool};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::{sync::Arc, time::Instant};
use thiserror::Error;

use crate::driver::ReplayDriver;
use crate::ports::{
    EntryLockFootprint, PreparedEntry, ReplayEntry, ReplayState, ReplayStateError,
    SlotExecutionConfig, TransactionExecutor,
};
use crate::scheduler::Scheduler;

pub const BLOCK_ID_CHECKPOINT_SECTION: &str = "tower_block_id_v1";
/// Canonical schema-10 checkpoint section carrying the versioned oracle blob.
/// Existing schema-10 writers used this name; restore must not alias or migrate
/// a differently named section because absence is a fail-closed checkpoint error.
pub const ORACLE_CHECKPOINT_SECTION: &str = "bankhash_oracle_v1";
const BLOCK_REF_CHECKPOINT_BYTES: usize = 8 + 32;

#[derive(Debug, Error)]
pub enum ReplayExecutionError {
    #[error("replay kernel is terminal after a prior failed child")]
    KernelTerminal,
    #[error("replay kernel already has an executing child")]
    ConcurrentExecution,
    #[error("selected block parent {parent_slot} does not match replay frontier {frontier}")]
    WrongParent { frontier: Slot, parent_slot: Slot },
    #[error("slot {slot} replay panicked")]
    SlotReplayPanicked { slot: Slot },
    #[error("block verification failed for slot {slot}: {reason}")]
    BlockVerify { slot: Slot, reason: &'static str },
    #[error("transaction executor failed: {0}")]
    Executor(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    State(#[from] ReplayStateError),
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SlotProfile {
    pub(crate) prepare_slot_ns: u64,
    pub(crate) sanitize_verify_ns: u64,
    pub(crate) vote_scan_ns: u64,
    pub(crate) execute_ns: u64,
    pub(crate) execute_check_ns: u64,
    pub(crate) execute_svm_ns: u64,
    pub(crate) svm_load_ns: u64,
    pub(crate) svm_load_count: u64,
    pub(crate) critical_path_dag_ns: u64,
    pub(crate) entry_locks_ns: u64,
    pub(crate) dag_calc_ns: u64,
    pub(crate) execute_commit_ns: u64,
    pub(crate) commit_collect_ns: u64,
    pub(crate) apply_writes_ns: u64,
    pub(crate) feed_dispatch_ns: u64,
    pub(crate) finalize_slot_ns: u64,
    pub(crate) execute_batches: u64,
    pub(crate) exec_groups: u64,
    pub(crate) apply_writes_calls: u64,
    pub(crate) staged_writes: u64,
}

pub(crate) struct DagJob {
    pub(crate) entry_locks: Vec<EntryLockFootprint>,
    pub(crate) svm_ns_by_entry: Vec<u64>,
}

pub fn encode_block_ref(block: crate::ports::BlockRef) -> [u8; BLOCK_REF_CHECKPOINT_BYTES] {
    let mut bytes = [0u8; BLOCK_REF_CHECKPOINT_BYTES];
    bytes[..8].copy_from_slice(&block.slot.to_le_bytes());
    bytes[8..].copy_from_slice(block.id.hash().as_ref());
    bytes
}

pub fn decode_block_ref(
    bytes: &[u8],
    checkpoint_slot: Slot,
) -> Result<crate::ports::BlockRef, String> {
    let (slot, hash) = if bytes.len() == 32 {
        (checkpoint_slot, bytes)
    } else if bytes.len() == BLOCK_REF_CHECKPOINT_BYTES {
        let slot = Slot::from_le_bytes(bytes[..8].try_into().unwrap());
        if checkpoint_slot != slot {
            return Err(format!(
                "block-ref checkpoint slot {slot} does not match state checkpoint slot {checkpoint_slot}"
            ));
        }
        (slot, &bytes[8..])
    } else {
        return Err(format!(
            "invalid block-ref checkpoint length {}",
            bytes.len()
        ));
    };
    Ok(crate::ports::BlockRef {
        slot,
        id: crate::ports::BlockId::new(Hash::new_from_array(hash.try_into().unwrap())),
    })
}

#[cfg(test)]
fn validate_selected_parent(
    block: crate::ports::BlockRef,
    parent: crate::ports::BlockRef,
    committed: crate::ports::BlockRef,
) -> Result<(), String> {
    if parent != committed {
        return Err(format!(
            "selected block {block:?} parent {parent:?} does not match committed block {committed:?}"
        ));
    }
    Ok(())
}

pub(crate) fn final_entry_hash(
    slot: Slot,
    entries: &[ReplayEntry],
) -> Result<Hash, ReplayExecutionError> {
    entries
        .last()
        .map(|entry| entry.hash)
        .ok_or(ReplayExecutionError::BlockVerify {
            slot,
            reason: "empty entry block",
        })
}

/// One entry handed to a dataflow handler thread for execution.
struct ExecJob<P> {
    /// The entry's index in slot order — its scheduler task id and its slot in
    /// `svm_ns_by_entry`.
    id: usize,
    prepared: Arc<P>,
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
    State(ReplayStateError),
    Executor(Box<dyn std::error::Error + Send + Sync>),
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
pub(crate) fn execute_slot_dataflow<
    S: ReplayState,
    E: TransactionExecutor<Transaction = solana_transaction::versioned::VersionedTransaction>,
>(
    slot: Slot,
    driver: &ReplayDriver<S, E>,
    slot_config: &SlotExecutionConfig,
    exec_threads: usize,
    prepared_entries: Vec<Arc<E::PreparedEntry>>,
    entry_locks: &[EntryLockFootprint],
    svm_ns_by_entry: &mut [u64],
    profile: &mut SlotProfile,
    votes: &mut Vec<(Pubkey, Slot, Hash)>,
) -> Result<(), ReplayExecutionError> {
    if prepared_entries.is_empty() {
        return Ok(());
    }

    // Buffer every entry-task in slot order so the per-address FIFO queues
    // serialize conflicting writers in slot order (the lattice-capture invariant).
    let mut sched = Scheduler::new(exec_threads);
    for locks in entry_locks {
        sched.buffer(locks);
    }
    // Payloads indexed by task id; moved out of the Vec when an entry dispatches.
    let mut payloads = prepared_entries.into_iter().map(Some).collect::<Vec<_>>();
    let mut votes_by_entry: Vec<Option<Vec<(Pubkey, Slot, Hash)>>> =
        (0..payloads.len()).map(|_| None).collect();

    let (job_tx, job_rx) = unbounded::<ExecJob<E::PreparedEntry>>();
    let (done_tx, done_rx) = unbounded::<ExecDone>();

    let execute_start = Instant::now();
    let result = std::thread::scope(|scope| -> Result<(), ReplayExecutionError> {
        for handler in 0..exec_threads.max(1) {
            let job_rx = job_rx.clone();
            let done_tx = done_tx.clone();
            std::thread::Builder::new()
                .name(format!("bmReplayFlow{handler:02}"))
                .spawn_scoped(scope, move || {
                    while let Ok(ExecJob { id, prepared }) = job_rx.recv() {
                        // A handler runs on its own thread, outside the feed's
                        // outer catch_unwind, so catch SVM panics here and report
                        // them as fatal (never a silent skip). The handler both
                        // EXECUTES and COMMITS the entry (S2), so commit runs off
                        // the feed critical path; the commit is staged before
                        // `done` is sent, which the feed observes before it
                        // `finish`es the task and unblocks any dependent.
                        let outcome =
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                execute_and_commit_entry(driver, slot_config, slot, &prepared)
                            })) {
                                Ok(Ok(done)) => Ok(done),
                                Ok(Err(error)) => Err(error),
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
                Err(ExecFail::State(error)) => return Err(ReplayExecutionError::State(error)),
                Err(ExecFail::Executor(error)) => {
                    return Err(ReplayExecutionError::Executor(error));
                }
                Err(ExecFail::Panicked) => {
                    return Err(ReplayExecutionError::SlotReplayPanicked { slot });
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
fn execute_and_commit_entry<
    S: ReplayState,
    E: TransactionExecutor<Transaction = solana_transaction::versioned::VersionedTransaction>,
>(
    driver: &ReplayDriver<S, E>,
    slot_config: &SlotExecutionConfig,
    slot: Slot,
    prepared: &E::PreparedEntry,
) -> Result<EntryDone, ExecFail> {
    let exec = driver
        .execute_entry(slot_config, prepared)
        .map_err(ExecFail::Executor)?;
    let (check_ns, svm_ns, load_ns, load_count, collect_ns) = (
        exec.timings.check_ns,
        exec.timings.svm_ns,
        exec.timings.account_load_ns,
        exec.timings.account_load_count,
        exec.timings.collect_ns,
    );
    let votes = exec
        .successful_votes
        .iter()
        .map(|vote| (vote.vote_account, vote.voted_slot, vote.bank_hash))
        .collect();
    let vote_scan_ns = exec.timings.vote_scan_ns;
    let commit_start = Instant::now();
    let applied = driver
        .commit_group(slot, vec![exec])
        .map_err(ExecFail::State)?;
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

/// Dispatch every currently-runnable entry to a handler, up to the scheduler's
/// concurrency cap. Moves each entry's transactions out of `payloads` (retaining
/// its lock contexts inside the scheduler for the later deschedule).
fn dispatch_runnable<P>(
    sched: &mut Scheduler,
    payloads: &mut [Option<Arc<P>>],
    job_tx: &Sender<ExecJob<P>>,
) {
    while let Some(id) = sched.pop_runnable() {
        let prepared = payloads[id].take().expect("prepared entry dispatched once");
        job_tx
            .send(ExecJob { id, prepared })
            .expect("replay handler job channel");
    }
}

/// Block verification that runs CONCURRENTLY with execute and is joined before
/// freeze — agave `confirm_slot_entries` (blockstore_processor.rs:1734). Three
/// checks, each fatal on failure (bm previously did only sig-verify, and inline,
/// so the PoH chain + tick structure were unverified 1:1 gaps):
///   1. tick structure (`verify_ticks`),
///   2. the PoH entry-hash chain (`verify_entries_cpu_in_pool`, :496-502),
///   3. the deferred transaction signatures (:1892-1927).
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_block<P: PreparedEntry>(
    slot: Slot,
    parent_slot: Slot,
    entries: &[ReplayEntry],
    poh_start_hash: &Hash,
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
    prepared_entries: &[Arc<P>],
    pool: &ThreadPool,
) -> Result<(), ReplayExecutionError> {
    verify_ticks(slot, parent_slot, entries, ticks_per_slot, hashes_per_tick)?;

    // Pinned Agave 4.1.2 `EntryVerificationData::from` +
    // `verify_entries_cpu_in_pool`: transaction count and every signature are
    // the exact record input after `num_hashes.saturating_sub(1)` PoH hashes.
    let verification_entries = entries
        .iter()
        .map(entry_verification_data)
        .collect::<Vec<_>>();
    if !verify_entries_cpu_in_pool(&verification_entries, poh_start_hash, pool).status() {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "PoH entry-hash chain",
        });
    }

    // Deferred transaction signatures — verify the per-entry batches in parallel.
    let sigs_ok = pool.install(|| {
        prepared_entries
            .par_iter()
            .all(|prepared| prepared.verify_signatures().is_ok())
    });
    if !sigs_ok {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "transaction signature",
        });
    }
    Ok(())
}

pub(crate) fn entry_verification_data(entry: &ReplayEntry) -> EntryVerificationData {
    EntryVerificationData {
        num_hashes: entry.num_hashes,
        hash: entry.hash,
        num_transactions: entry.transactions.len(),
        signatures: entry
            .transactions
            .iter()
            .flat_map(|transaction| transaction.signatures.iter().copied())
            .collect(),
    }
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
    entries: &[ReplayEntry],
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
) -> Result<(), ReplayExecutionError> {
    let tick_count = entries.iter().filter(|entry| entry.is_tick()).count() as u64;
    // Parent (frozen) tick height + this block's ticks, vs this slot's max —
    // exactly agave's `next_bank_tick_height` vs `max_bank_tick_height`.
    let slot_start_tick_height = parent_slot.saturating_add(1).saturating_mul(ticks_per_slot);
    let max_tick_height = slot.saturating_add(1).saturating_mul(ticks_per_slot);
    let next_tick_height = slot_start_tick_height.saturating_add(tick_count);

    if next_tick_height > max_tick_height {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "too many ticks",
        });
    }
    // slot_full is always true for a taken (complete) slot → too few ticks is fatal.
    if next_tick_height < max_tick_height {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "too few ticks",
        });
    }
    // next == max: the last entry must be a tick (TrailingEntry).
    if entries.last().map(|e| !e.is_tick()).unwrap_or(false) {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "slot did not end with a tick",
        });
    }
    if !verify_tick_hash_count(entries, hashes_per_tick.unwrap_or(0)) {
        return Err(ReplayExecutionError::BlockVerify {
            slot,
            reason: "invalid tick hash count",
        });
    }
    Ok(())
}

// Pinned Agave 4.1.2 `EntrySlice::verify_tick_hash_count` (entry/src/entry.rs):
// hashing-disabled behavior, saturating accumulation, zero-hash tick rejection,
// reset after each tick, and the trailing partial-count predicate are identical.
fn verify_tick_hash_count(entries: &[ReplayEntry], hashes_per_tick: u64) -> bool {
    if hashes_per_tick == 0 {
        return true;
    }
    let mut tick_hash_count = 0u64;
    for entry in entries {
        tick_hash_count = tick_hash_count.saturating_add(entry.num_hashes);
        if entry.is_tick() {
            if entry.num_hashes == 0 || tick_hash_count != hashes_per_tick {
                return false;
            }
            tick_hash_count = 0;
        }
    }
    tick_hash_count < hashes_per_tick
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod phase6_identity_tests {
    use super::*;
    use crate::ports::{BlockId, BlockRef};

    fn block(slot: Slot, byte: u8) -> BlockRef {
        BlockRef {
            slot,
            id: BlockId::new(Hash::new_from_array([byte; 32])),
        }
    }

    #[test]
    fn block_ref_checkpoint_round_trips_and_validates_durable_slot() {
        let committed = block(42, 7);
        let bytes = encode_block_ref(committed);
        assert_eq!(decode_block_ref(&bytes, 42).unwrap(), committed);
        assert!(decode_block_ref(&bytes, 41).is_err());
        assert_eq!(
            decode_block_ref(committed.id.hash().as_ref(), 42).unwrap(),
            committed
        );
    }

    #[test]
    fn selected_parent_requires_both_committed_slot_and_block_id() {
        let committed = block(42, 7);
        assert!(validate_selected_parent(block(43, 9), committed, committed).is_ok());
        assert!(validate_selected_parent(block(43, 9), block(41, 7), committed).is_err());
        assert!(validate_selected_parent(block(43, 9), block(42, 8), committed).is_err());
    }
}

#[cfg(test)]
mod verify_ticks_tests {
    use super::*;
    use solana_entry::entry::Entry;
    use solana_transaction::versioned::VersionedTransaction;

    fn replay_entry(entry: Entry) -> ReplayEntry {
        ReplayEntry {
            num_hashes: entry.num_hashes,
            hash: entry.hash,
            transactions: entry.transactions,
        }
    }

    fn tick_run(start: &Hash, ticks: u64, hashes_per_tick: u64) -> (Vec<ReplayEntry>, Hash) {
        let mut previous = *start;
        let mut entries = Vec::new();
        for _ in 0..ticks {
            let entry = Entry::new(&previous, hashes_per_tick, vec![]);
            previous = entry.hash;
            entries.push(replay_entry(entry));
        }
        (entries, previous)
    }

    fn assert_reason(result: Result<(), ReplayExecutionError>, expected: &'static str) {
        assert!(matches!(
            result,
            Err(ReplayExecutionError::BlockVerify { reason, .. }) if reason == expected
        ));
    }

    #[test]
    fn accepts_contiguous_full_slot() {
        let (entries, _) = tick_run(&Hash::default(), 64, 12_500);
        assert!(verify_ticks(2, 1, &entries, 64, Some(12_500)).is_ok());
    }

    #[test]
    fn accepts_skipped_slot_cumulative_tick_count() {
        let (entries, _) = tick_run(&Hash::default(), 256, 12_500);
        assert!(verify_ticks(5, 1, &entries, 64, Some(12_500)).is_ok());
    }

    #[test]
    fn rejects_too_few_ticks() {
        let (entries, _) = tick_run(&Hash::default(), 63, 12_500);
        assert_reason(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            "too few ticks",
        );
    }

    #[test]
    fn rejects_too_many_ticks() {
        let (entries, _) = tick_run(&Hash::default(), 65, 12_500);
        assert_reason(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            "too many ticks",
        );
    }

    #[test]
    fn rejects_wrong_hashes_per_tick() {
        let (entries, _) = tick_run(&Hash::default(), 64, 10_000);
        assert_reason(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            "invalid tick hash count",
        );
    }

    #[test]
    fn rejects_trailing_non_tick_entry() {
        let (mut entries, last) = tick_run(&Hash::default(), 64, 12_500);
        entries.push(ReplayEntry {
            num_hashes: 1,
            hash: last,
            transactions: vec![VersionedTransaction {
                signatures: vec![],
                message: Default::default(),
            }],
        });
        assert_reason(
            verify_ticks(2, 1, &entries, 64, Some(12_500)),
            "slot did not end with a tick",
        );
    }

    #[test]
    fn hashes_per_tick_none_disables_hash_count_check() {
        let (entries, _) = tick_run(&Hash::default(), 64, 1);
        assert!(verify_ticks(2, 1, &entries, 64, None).is_ok());
    }
}
