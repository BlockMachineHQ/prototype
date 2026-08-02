//! Public synchronous single-lineage replay kernel.

use std::{
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use ::metrics::{Counter, Gauge, counter, gauge};
use bm_epoch::{EpochExecutionData, GeneratedEpochData};
use rayon::ThreadPool;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;
use thiserror::Error;

use crate::driver::{EpochAdvance, ReplayDriver, ReserveChildError};
use crate::execution::{
    DagJob, ReplayExecutionError, SlotProfile, execute_slot_dataflow, final_entry_hash,
    verify_block,
};
use crate::locks::critical_path_dag_ns;
use crate::metrics::{
    REPLAY_APPLY_WRITES_CALLS, REPLAY_APPLY_WRITES_NS, REPLAY_COMMIT_COLLECT_NS,
    REPLAY_CRITICAL_PATH_DAG_NS, REPLAY_DAG_CALC_NS, REPLAY_ENTRIES, REPLAY_ENTRY_LOCKS_NS,
    REPLAY_EXEC_GROUPS, REPLAY_EXECUTE_BATCHES, REPLAY_EXECUTE_CHECK_NS, REPLAY_EXECUTE_COMMIT_NS,
    REPLAY_EXECUTE_NS, REPLAY_EXECUTE_SVM_NS, REPLAY_EXECUTED_FRONTIER, REPLAY_FEED_DISPATCH_NS,
    REPLAY_FINALIZE_SLOT_NS, REPLAY_PREPARE_SLOT_NS, REPLAY_SANITIZE_VERIFY_NS, REPLAY_SLOTS,
    REPLAY_STAGED_WRITES, REPLAY_SVM_LOAD_COUNT, REPLAY_SVM_LOAD_NS, REPLAY_TRANSACTIONS,
    REPLAY_VOTE_SCAN_NS,
};
use crate::ports::{
    BlockRef, PreparedEntry, ReplayApplied, ReplayBlock, ReplayCheckpoint, ReplayEntry,
    ReplayState, TransactionExecutor,
};

/// Caller-owned execution resources. Main constructs both pools and chooses
/// their widths; the kernel only borrows them for synchronous scoped work.
pub struct ReplayResources {
    pub verification_pool: ThreadPool,
    pub execution_pool: ThreadPool,
    pub execution_width: usize,
}

pub struct PreparedBlock {
    kernel: KernelIdentity,
    generation: u64,
    block: BlockRef,
    parent: BlockRef,
    entries: Option<Arc<[ReplayEntry]>>,
    terminal: Arc<AtomicBool>,
    abandon: Option<Arc<dyn Fn() + Send + Sync>>,
    armed: bool,
}

impl PreparedBlock {
    pub fn block(&self) -> BlockRef {
        self.block
    }
}

impl Drop for PreparedBlock {
    fn drop(&mut self) {
        if self.armed {
            self.abandon
                .take()
                .expect("armed prepared block owns abandonment callback")();
            self.terminal.store(true, Ordering::Release);
        }
    }
}

pub enum BlockPreflight {
    Ready(PreparedBlock),
    NeedsEpochPublication {
        prepared: PreparedBlock,
        generated: GeneratedEpochData,
    },
    CleanHalt {
        prepared: PreparedBlock,
        epoch: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AppliedVote {
    pub voter: Pubkey,
    pub slot: Slot,
    pub bank_hash: Hash,
}

/// Logical replay application result. This does not imply oracle acceptance,
/// checkpoint admission, durability, or a Solana commitment level.
pub struct AppliedBlock {
    kernel: KernelIdentity,
    generation: u64,
    pub block: BlockRef,
    pub parent: BlockRef,
    pub bank_hash: Hash,
    pub checkpoint: ReplayCheckpoint,
    pub successful_votes: Vec<AppliedVote>,
    pub stats: ExecutionStats,
    metric_values: ReplayMetricValues,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionStats {
    pub entries: u64,
    pub transactions: u64,
    pub critical_path_dag_ns: u64,
}

#[derive(Debug, Error)]
pub enum KernelError {
    #[error("child slot {slot} is not strictly after committed slot {committed_slot}")]
    NonForwardChild { slot: Slot, committed_slot: Slot },
    #[error("block token belongs to kernel {actual}, expected kernel {expected}")]
    WrongKernel { expected: u64, actual: u64 },
    #[error("block token lineage generation {actual} is stale; current generation is {expected}")]
    StaleGeneration { expected: u64, actual: u64 },
    #[error(
        "selected block {block:?} parent {parent:?} does not match committed block {committed:?}"
    )]
    WrongBlockParent {
        block: BlockRef,
        parent: BlockRef,
        committed: BlockRef,
    },
    #[error("epoch boundary at slot {slot} failed: {reason}")]
    Epoch { slot: Slot, reason: String },
    #[error("kernel has terminalized after an abandoned or failed child")]
    Terminal,
    #[error("committed block {block:?} still awaits external acknowledgement")]
    AcknowledgementPending { block: BlockRef },
    #[error(transparent)]
    Replay(#[from] ReplayExecutionError),
}

pub struct ReplayKernel<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>>
{
    driver: Arc<ReplayDriver<S, E>>,
    committed: RwLock<BlockRef>,
    identity: KernelIdentity,
    generation: AtomicU64,
    acknowledgement: Mutex<Option<(BlockRef, u64)>>,
    terminal: Arc<AtomicBool>,
    publication: RwLock<()>,
    metrics: ReplayMetrics,
}

struct ReplayMetrics {
    counters: [Counter; 23],
    executed_frontier: Gauge,
}

#[derive(Clone, Copy)]
struct ReplayMetricValues {
    counters: [u64; 23],
    executed_frontier: f64,
}

impl ReplayMetrics {
    fn resolve() -> Self {
        Self {
            counters: [
                counter!(REPLAY_SLOTS),
                counter!(REPLAY_ENTRIES),
                counter!(REPLAY_TRANSACTIONS),
                counter!(REPLAY_PREPARE_SLOT_NS),
                counter!(REPLAY_SANITIZE_VERIFY_NS),
                counter!(REPLAY_VOTE_SCAN_NS),
                counter!(REPLAY_EXECUTE_NS),
                counter!(REPLAY_EXECUTE_CHECK_NS),
                counter!(REPLAY_EXECUTE_SVM_NS),
                counter!(REPLAY_EXECUTE_COMMIT_NS),
                counter!(REPLAY_COMMIT_COLLECT_NS),
                counter!(REPLAY_APPLY_WRITES_NS),
                counter!(REPLAY_FEED_DISPATCH_NS),
                counter!(REPLAY_FINALIZE_SLOT_NS),
                counter!(REPLAY_EXECUTE_BATCHES),
                counter!(REPLAY_EXEC_GROUPS),
                counter!(REPLAY_APPLY_WRITES_CALLS),
                counter!(REPLAY_STAGED_WRITES),
                counter!(REPLAY_CRITICAL_PATH_DAG_NS),
                counter!(REPLAY_ENTRY_LOCKS_NS),
                counter!(REPLAY_DAG_CALC_NS),
                counter!(REPLAY_SVM_LOAD_NS),
                counter!(REPLAY_SVM_LOAD_COUNT),
            ],
            executed_frontier: gauge!(REPLAY_EXECUTED_FRONTIER),
        }
    }

    fn emit(&self, values: ReplayMetricValues) {
        for (counter, value) in self.counters.iter().zip(values.counters) {
            counter.increment(value);
        }
        self.executed_frontier.set(values.executed_frontier);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct KernelIdentity(u64);

static NEXT_KERNEL_ID: AtomicU64 = AtomicU64::new(1);

impl<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>>
    ReplayKernel<S, E>
{
    pub fn new(driver: ReplayDriver<S, E>, committed: BlockRef) -> Result<Self, KernelError> {
        let frontier = driver.current_slot();
        if frontier != committed.slot {
            return Err(KernelError::WrongBlockParent {
                block: committed,
                parent: committed,
                committed: BlockRef {
                    slot: frontier,
                    id: committed.id,
                },
            });
        }
        let identity = KernelIdentity(
            NEXT_KERNEL_ID
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                    next.checked_add(1)
                })
                .map_err(|_| KernelError::Replay(ReplayExecutionError::KernelTerminal))?,
        );
        let driver = Arc::new(driver);
        Ok(Self {
            driver,
            committed: RwLock::new(committed),
            identity,
            generation: AtomicU64::new(0),
            acknowledgement: Mutex::new(None),
            terminal: Arc::new(AtomicBool::new(false)),
            publication: RwLock::new(()),
            metrics: ReplayMetrics::resolve(),
        })
    }

    pub fn current_slot(&self) -> Slot {
        let _publication = self
            .publication
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.driver.current_slot()
    }

    pub fn chain_head(&self) -> (Slot, Hash) {
        let _publication = self
            .publication
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.driver.chain_head()
    }

    pub fn committed_block(&self) -> BlockRef {
        let _publication = self
            .publication
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.committed_block_unlocked()
    }

    fn committed_block_unlocked(&self) -> BlockRef {
        *self
            .committed
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn take_vote_timestamp_ns(&self) -> u64 {
        self.driver.take_vote_timestamp_ns()
    }

    pub fn epoch_execution_context_count(&self) -> usize {
        self.driver.epoch_execution_context_count()
    }

    pub fn preflight_block(&self, block: ReplayBlock) -> Result<BlockPreflight, KernelError> {
        self.require_live()?;
        let (block, parent, entries) = block.into_parts();
        let driver = self.driver.clone();
        let prepared = PreparedBlock {
            kernel: self.identity,
            generation: self.generation.load(Ordering::Acquire),
            block,
            parent,
            entries: Some(entries),
            terminal: self.terminal.clone(),
            abandon: Some(Arc::new(move || {
                driver.abort_current_slot();
                driver.mark_terminal();
            })),
            armed: true,
        };
        self.preflight_prepared(prepared)
    }

    pub fn resume_epoch(
        &self,
        prepared: PreparedBlock,
        execution: EpochExecutionData,
    ) -> Result<BlockPreflight, KernelError> {
        self.validate_prepared(&prepared)?;
        self.driver
            .install_epoch_execution_data(execution, true)
            .map_err(|reason| KernelError::Epoch {
                slot: prepared.block.slot,
                reason,
            })?;
        self.preflight_prepared(prepared)
    }

    fn preflight_prepared(&self, prepared: PreparedBlock) -> Result<BlockPreflight, KernelError> {
        self.validate_prepared(&prepared)?;
        validate_child(self.committed_block(), prepared.block, prepared.parent)?;
        let Some(epoch) = self.driver.epoch_beyond_support(prepared.block.slot) else {
            return Ok(BlockPreflight::Ready(prepared));
        };
        match self
            .driver
            .advance_epoch(prepared.block.slot)
            .map_err(|reason| KernelError::Epoch {
                slot: prepared.block.slot,
                reason,
            })? {
            EpochAdvance::Ready => Ok(BlockPreflight::Ready(prepared)),
            EpochAdvance::NeedsPublication(generated) => {
                Ok(BlockPreflight::NeedsEpochPublication {
                    prepared,
                    generated,
                })
            }
            EpochAdvance::CleanHalt => Ok(BlockPreflight::CleanHalt { prepared, epoch }),
        }
    }

    fn validate_prepared(&self, prepared: &PreparedBlock) -> Result<(), KernelError> {
        self.validate_token(prepared.kernel, prepared.generation)?;
        self.validate_current_lineage(prepared.block, prepared.parent)
    }

    fn validate_applied(&self, applied: &AppliedBlock) -> Result<(), KernelError> {
        self.validate_token(applied.kernel, applied.generation)?;
        let committed = self.committed_block();
        if committed != applied.block || self.driver.current_slot() != applied.block.slot {
            return Err(KernelError::WrongBlockParent {
                block: applied.block,
                parent: applied.parent,
                committed,
            });
        }
        if *self
            .acknowledgement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            != Some((applied.block, applied.generation))
        {
            return Err(KernelError::StaleGeneration {
                expected: self.generation.load(Ordering::Acquire),
                actual: applied.generation,
            });
        }
        Ok(())
    }

    fn validate_token(&self, kernel: KernelIdentity, generation: u64) -> Result<(), KernelError> {
        if kernel != self.identity {
            return Err(KernelError::WrongKernel {
                expected: self.identity.0,
                actual: kernel.0,
            });
        }
        let expected = self.generation.load(Ordering::Acquire);
        if generation != expected {
            return Err(KernelError::StaleGeneration {
                expected,
                actual: generation,
            });
        }
        Ok(())
    }

    fn validate_current_lineage(
        &self,
        block: BlockRef,
        parent: BlockRef,
    ) -> Result<(), KernelError> {
        let frontier = self.driver.current_slot();
        let committed = self.committed_block();
        if frontier != committed.slot {
            return Err(KernelError::WrongBlockParent {
                block,
                parent,
                committed,
            });
        }
        validate_child(committed, block, parent)
    }

    fn require_live(&self) -> Result<(), KernelError> {
        if self.terminal.load(Ordering::Acquire) {
            Err(KernelError::Terminal)
        } else if let Some((block, _)) = *self
            .acknowledgement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            Err(KernelError::AcknowledgementPending { block })
        } else {
            Ok(())
        }
    }

    pub fn execute_block(
        &self,
        mut prepared: PreparedBlock,
        resources: &ReplayResources,
    ) -> Result<AppliedBlock, KernelError> {
        self.require_live()?;
        self.validate_prepared(&prepared)?;
        let next_generation = prepared
            .generation
            .checked_add(1)
            .ok_or(KernelError::Terminal)?;
        let kernel = prepared.kernel;
        let block = prepared.block;
        let parent = prepared.parent;
        let entries = prepared
            .entries
            .take()
            .expect("validated prepared block owns entries");
        prepared.armed = false;
        drop(prepared.abandon.take());
        let staged = execute_driver(
            &self.driver,
            block.slot,
            parent.slot,
            entries,
            resources,
            |mut result| {
                let stats = calculate_execution_stats(&mut result);
                let metric_values = replay_metric_values(block.slot, &stats, &result.profile);
                AppliedBlock {
                    kernel,
                    generation: next_generation,
                    block,
                    parent,
                    bank_hash: result.computed_hash,
                    checkpoint: result.checkpoint,
                    successful_votes: result
                        .successful_votes
                        .into_iter()
                        .map(|(voter, slot, bank_hash)| AppliedVote {
                            voter,
                            slot,
                            bank_hash,
                        })
                        .collect(),
                    stats,
                    metric_values,
                }
            },
        )?;
        let _publication = self
            .publication
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let output = staged.commit()?;
        *self
            .committed
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = block;
        self.generation.store(next_generation, Ordering::Release);
        *self
            .acknowledgement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((block, next_generation));
        Ok(output)
    }

    /// Emit successful logical-application metrics after `execute_block` has
    /// returned, so recorder code cannot unwind the committed transaction.
    pub fn emit_execution_metrics(&self, applied: &AppliedBlock) -> Result<(), KernelError> {
        self.validate_applied(applied)?;
        self.metrics.emit(applied.metric_values);
        Ok(())
    }

    /// Release source authority only after main has accepted the full replay +
    /// oracle + epoch + BlockRef checkpoint candidate.
    pub fn acknowledge(&self, applied: AppliedBlock) -> Result<ReplayApplied, KernelError> {
        self.validate_applied(&applied)?;
        *self
            .acknowledgement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        Ok(ReplayApplied::new(applied.block))
    }
}

fn validate_child(
    committed: BlockRef,
    block: BlockRef,
    parent: BlockRef,
) -> Result<(), KernelError> {
    if block.slot <= committed.slot {
        return Err(KernelError::NonForwardChild {
            slot: block.slot,
            committed_slot: committed.slot,
        });
    }
    if parent != committed {
        return Err(KernelError::WrongBlockParent {
            block,
            parent,
            committed,
        });
    }
    Ok(())
}

fn calculate_execution_stats(result: &mut ReplayBlockResult) -> ExecutionStats {
    if let Some(dag) = result.dag_job.take() {
        let started = Instant::now();
        result.profile.critical_path_dag_ns =
            critical_path_dag_ns(&dag.entry_locks, &dag.svm_ns_by_entry);
        result.profile.dag_calc_ns = elapsed_ns(started);
    }
    ExecutionStats {
        entries: result.entry_count,
        transactions: result.tx_count,
        critical_path_dag_ns: result.profile.critical_path_dag_ns,
    }
}

fn replay_metric_values(
    slot: Slot,
    stats: &ExecutionStats,
    profile: &SlotProfile,
) -> ReplayMetricValues {
    ReplayMetricValues {
        counters: [
            1,
            stats.entries,
            stats.transactions,
            profile.prepare_slot_ns,
            profile.sanitize_verify_ns,
            profile.vote_scan_ns,
            profile.execute_ns,
            profile.execute_check_ns,
            profile.execute_svm_ns,
            profile.execute_commit_ns,
            profile.commit_collect_ns,
            profile.apply_writes_ns,
            profile.feed_dispatch_ns,
            profile.finalize_slot_ns,
            profile.execute_batches,
            profile.exec_groups,
            profile.apply_writes_calls,
            profile.staged_writes,
            stats.critical_path_dag_ns,
            profile.entry_locks_ns,
            profile.dag_calc_ns,
            profile.svm_load_ns,
            profile.svm_load_count,
        ],
        executed_frontier: slot as f64,
    }
}

pub(crate) struct ReplayBlockResult {
    pub(crate) computed_hash: Hash,
    pub(crate) checkpoint: ReplayCheckpoint,
    pub(crate) successful_votes: Vec<(Pubkey, Slot, Hash)>,
    pub(crate) entry_count: u64,
    pub(crate) tx_count: u64,
    pub(crate) profile: SlotProfile,
    pub(crate) dag_job: Option<DagJob>,
}

struct StagedExecution<
    'a,
    S: ReplayState,
    E: TransactionExecutor<Transaction = VersionedTransaction>,
    T,
> {
    driver: &'a ReplayDriver<S, E>,
    application: Option<crate::driver::PreparedStateApplication>,
    output: Option<T>,
    armed: bool,
}

impl<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>, T>
    StagedExecution<'_, S, E, T>
{
    fn commit(mut self) -> Result<T, ReplayExecutionError> {
        let application = self
            .application
            .take()
            .expect("staged execution owns its application");
        let output = self
            .output
            .take()
            .expect("staged execution owns its output");
        self.driver.apply_prepared_child(application)?;
        self.armed = false;
        Ok(output)
    }
}

impl<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>, T> Drop
    for StagedExecution<'_, S, E, T>
{
    fn drop(&mut self) {
        if self.armed {
            self.driver.abort_current_slot();
            self.driver.mark_terminal();
        }
    }
}

fn execute_driver<
    'a,
    S: ReplayState,
    E: TransactionExecutor<Transaction = VersionedTransaction>,
    T,
>(
    driver: &'a ReplayDriver<S, E>,
    slot: Slot,
    parent_slot: Slot,
    entries: Arc<[ReplayEntry]>,
    resources: &ReplayResources,
    build_output: impl FnOnce(ReplayBlockResult) -> T,
) -> Result<StagedExecution<'a, S, E, T>, ReplayExecutionError> {
    driver.reserve_child().map_err(|error| match error {
        ReserveChildError::Executing => ReplayExecutionError::ConcurrentExecution,
        ReserveChildError::Terminal => ReplayExecutionError::KernelTerminal,
    })?;
    let mut terminal = TerminalOnFailure {
        driver,
        armed: true,
    };
    let frontier = driver.current_slot();
    if parent_slot != frontier {
        return Err(ReplayExecutionError::WrongParent {
            frontier,
            parent_slot,
        });
    }
    let block_hash = final_entry_hash(slot, &entries)?;
    let mut profile = SlotProfile::default();
    let entry_count = entries.len() as u64;
    let tx_count = entries
        .iter()
        .map(|entry| entry.transactions.len() as u64)
        .sum::<u64>();

    let prepare_start = Instant::now();
    let slot_config = driver.prepare_slot(slot, parent_slot)?;
    profile.prepare_slot_ns = elapsed_ns(prepare_start);

    let mut votes = Vec::new();
    let mut prepared_entries = Vec::new();
    let mut entry_locks = Vec::new();
    for entry in entries.iter() {
        if entry.transactions.is_empty() {
            continue;
        }
        let sanitize_start = Instant::now();
        let prepared = driver
            .prepare_entry(&slot_config, &entry.transactions)
            .map_err(ReplayExecutionError::Executor)?;
        profile.sanitize_verify_ns = profile
            .sanitize_verify_ns
            .saturating_add(elapsed_ns(sanitize_start));
        let locks_start = Instant::now();
        entry_locks.push(prepared.lock_footprint().clone());
        profile.entry_locks_ns = profile
            .entry_locks_ns
            .saturating_add(elapsed_ns(locks_start));
        prepared_entries.push(Arc::new(prepared));
    }

    let (ticks_per_slot, hashes_per_tick) = driver.tick_params();
    let poh_start_hash = *slot_config.execution_blockhash();
    let mut svm_ns_by_entry = vec![0u64; entry_locks.len()];
    std::thread::scope(|scope| -> Result<(), ReplayExecutionError> {
        let entries_ref = entries.as_ref();
        let verification_entries = prepared_entries.clone();
        let verify_handle = scope.spawn(move || {
            verify_block(
                slot,
                parent_slot,
                entries_ref,
                &poh_start_hash,
                ticks_per_slot,
                hashes_per_tick,
                &verification_entries,
                &resources.verification_pool,
            )
        });

        execute_slot_dataflow(
            slot,
            driver,
            &slot_config,
            resources.execution_width,
            prepared_entries,
            &entry_locks,
            &mut svm_ns_by_entry,
            &mut profile,
            &mut votes,
        )?;

        verify_handle
            .join()
            .map_err(|_| ReplayExecutionError::BlockVerify {
                slot,
                reason: "verify thread panicked",
            })??;
        Ok(())
    })?;
    let dag_job = DagJob {
        entry_locks,
        svm_ns_by_entry,
    };

    let finalize_start = Instant::now();
    let (computed_hash, mut checkpoint) =
        driver.finalize_slot(slot, parent_slot, block_hash, &resources.execution_pool)?;
    profile.finalize_slot_ns = elapsed_ns(finalize_start);
    let application = driver.prepare_current_slot_application(slot, &mut checkpoint);
    let output = build_output(ReplayBlockResult {
        entry_count,
        tx_count,
        profile,
        computed_hash,
        checkpoint,
        successful_votes: votes,
        dag_job: Some(dag_job),
    });
    terminal.armed = false;
    Ok(StagedExecution {
        driver,
        application: Some(application),
        output: Some(output),
        armed: true,
    })
}

struct TerminalOnFailure<
    'a,
    S: ReplayState,
    E: TransactionExecutor<Transaction = VersionedTransaction>,
> {
    driver: &'a ReplayDriver<S, E>,
    armed: bool,
}

impl<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>> Drop
    for TerminalOnFailure<'_, S, E>
{
    fn drop(&mut self) {
        if self.armed {
            self.driver.abort_current_slot();
            self.driver.mark_terminal();
        }
    }
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod lineage_tests {
    use super::*;
    use std::collections::HashMap;

    use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
    use solana_clock::Clock;
    use solana_entry::entry::{Entry, EntryVerificationData};
    use solana_epoch_schedule::EpochSchedule;
    use solana_keypair::keypair_from_seed;
    use solana_message::Message;
    use solana_rent::Rent;
    use solana_sdk_ids::sysvar;
    use solana_signer::Signer;
    use solana_stake_interface::stake_history::StakeHistory;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Transaction;

    use crate::driver::{BankHashSeed, DriverSeed};
    use crate::ports::{AccountReader, BlockId, ReplayBlock, VersionedAccount};

    type TestKernel = ReplayKernel<crate::MemoryReplayState, crate::test_executor::TestExecutor>;

    fn block(slot: Slot, byte: u8) -> BlockRef {
        BlockRef {
            slot,
            id: BlockId::new(Hash::new_from_array([byte; 32])),
        }
    }

    fn test_kernel(byte: u8) -> (TestKernel, Hash) {
        test_kernel_with_boundary(byte, false)
    }

    fn test_kernel_with_boundary(byte: u8, ready_boundary: bool) -> (TestKernel, Hash) {
        let rent = Rent::default();
        let rent_data = bincode::serialize(&rent).unwrap();
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        let account = |lamports: u64, owner: Pubkey, executable: bool, data: &[u8]| {
            let mut account = AccountSharedData::new(lamports, data.len(), &owner);
            account.set_executable(executable);
            account.set_data_from_slice(data);
            account
        };
        let mut accounts = vec![
            (
                sysvar::rent::id(),
                account(
                    rent.minimum_balance(rent_data.len()).max(1),
                    sysvar::id(),
                    false,
                    &rent_data,
                ),
            ),
            (
                sysvar::recent_blockhashes::id(),
                account(
                    rent.minimum_balance(crate::sysvars::RECENT_BLOCKHASHES_LEN)
                        .max(1),
                    sysvar::id(),
                    false,
                    &vec![0; crate::sysvars::RECENT_BLOCKHASHES_LEN],
                ),
            ),
            (
                payer.pubkey(),
                account(2_000_000, solana_sdk_ids::system_program::id(), false, &[]),
            ),
            (
                solana_sdk_ids::system_program::id(),
                account(1, solana_sdk_ids::native_loader::id(), true, &[]),
            ),
        ];
        if ready_boundary {
            let stake_history = bincode::serialize(&StakeHistory::default()).unwrap();
            accounts.push((
                sysvar::stake_history::id(),
                account(
                    rent.minimum_balance(stake_history.len()).max(1),
                    sysvar::id(),
                    false,
                    &stake_history,
                ),
            ));
        }
        let state = Arc::new(crate::MemoryReplayState::new(
            1,
            accounts.into_iter().map(|(pubkey, account)| {
                (
                    pubkey,
                    VersionedAccount {
                        account,
                        modified_slot: 1,
                    },
                )
            }),
        ));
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
        let initial_epoch = clock.epoch;
        let vote = Pubkey::new_from_array([7; 32]);
        let catalog = bm_epoch::EpochStakeCatalog::new(epoch_schedule.clone());
        catalog
            .publish(
                bm_epoch::EpochStakeContext::new(
                    clock.epoch,
                    vec![bm_epoch::EpochStakeRecord {
                        vote_pubkey: vote,
                        stake: 11,
                        authorized_voter: Pubkey::new_from_array([8; 32]),
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        if clock.leader_schedule_epoch != clock.epoch {
            catalog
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
        let stakes_cache = ready_boundary.then(|| {
            Arc::new(
                bm_epoch::stakes::ReplayStakesCache::from_seed(
                    bm_epoch::stakes::ReplayStakesSeed {
                        vote_accounts: HashMap::new(),
                        stake_delegations: Vec::new(),
                        unused: 0,
                        epoch: clock.epoch,
                        stake_history: StakeHistory::default(),
                    },
                    |_| None,
                )
                .unwrap(),
            )
        });
        let driver = ReplayDriver::new(
            crate::test_executor::TestExecutor::default(),
            state,
            clock,
            epoch_schedule.clone(),
            catalog.clone(),
            stakes_cache,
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
                epoch_stakes: HashMap::from([(vote, (11, ()))]),
                leaders: Arc::new(HashMap::new()),
                capitalization: 0,
                block_height: 0,
                inflation: solana_inflation::Inflation::default(),
                slots_per_year: 1.0,
                recent_blockhashes: vec![last_blockhash],
                hard_forks: Vec::new(),
            })),
        );
        if ready_boundary {
            driver
                .initialize_stakes_cache_from_durable_delta(
                    Vec::<(Pubkey, AccountSharedData)>::new(),
                    Vec::<Pubkey>::new(),
                    None,
                )
                .unwrap();
            let boundary = epoch_schedule.get_first_slot_in_epoch(initial_epoch + 1);
            for epoch in [initial_epoch + 1, initial_epoch + 2] {
                if catalog.get(epoch).is_none() {
                    catalog
                        .publish(
                            bm_epoch::EpochStakeContext::new(
                                epoch,
                                vec![bm_epoch::EpochStakeRecord {
                                    vote_pubkey: Pubkey::new_from_array([epoch as u8 + 20; 32]),
                                    stake: 1,
                                    authorized_voter: Pubkey::new_from_array(
                                        [epoch as u8 + 30; 32],
                                    ),
                                }],
                            )
                            .unwrap(),
                        )
                        .unwrap();
                }
            }
            let boundary_epoch = epoch_schedule.get_epoch(boundary);
            let context = catalog.get(boundary_epoch).unwrap();
            driver
                .install_epoch_execution_data(
                    EpochExecutionData {
                        epoch: boundary_epoch,
                        artifact_identity: *blake3::hash(&boundary_epoch.to_le_bytes()).as_bytes(),
                        stakes: context,
                        vote_accounts: Arc::new(HashMap::new()),
                        leaders: Arc::new(HashMap::new()),
                        shred_leaders: Arc::new(bm_epoch::leaders::SlotPubkeys::default()),
                    },
                    false,
                )
                .unwrap();
        }
        (
            ReplayKernel::new(driver, block(1, byte)).unwrap(),
            last_blockhash,
        )
    }

    fn resources(width: usize) -> ReplayResources {
        ReplayResources {
            verification_pool: rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .unwrap(),
            execution_pool: rayon::ThreadPoolBuilder::new()
                .num_threads(width)
                .build()
                .unwrap(),
            execution_width: width,
        }
    }

    fn selected(block_ref: BlockRef, parent: BlockRef, entries: Vec<Entry>) -> ReplayBlock {
        let entries = entries
            .into_iter()
            .map(|entry| ReplayEntry {
                num_hashes: entry.num_hashes,
                hash: entry.hash,
                transactions: entry.transactions,
            })
            .collect::<Vec<_>>();
        ReplayBlock::new(block_ref, parent, entries.into(), 4096)
    }

    fn ready(kernel: &TestKernel, selected: ReplayBlock) -> PreparedBlock {
        match kernel.preflight_block(selected).unwrap() {
            BlockPreflight::Ready(prepared) => prepared,
            _ => panic!("intra-epoch test block must be ready"),
        }
    }

    #[test]
    fn stale_same_kernel_lineage_fails_after_exact_ack() {
        let (first, poh) = test_kernel(1);
        let parent = block(1, 1);
        let prepared = ready(
            &first,
            selected(block(2, 2), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let stale = ready(
            &first,
            selected(block(3, 3), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let applied = first.execute_block(prepared, &resources(1)).unwrap();
        first.acknowledge(applied).unwrap();
        assert!(matches!(
            first.execute_block(stale, &resources(1)),
            Err(KernelError::StaleGeneration {
                expected: 1,
                actual: 0
            })
        ));
    }

    #[test]
    fn cross_kernel_prepared_block_is_rejected_without_retiring_receiver() {
        let (first, poh) = test_kernel(1);
        let (second, _) = test_kernel(1);
        let parent = block(1, 1);
        let foreign = ready(
            &first,
            selected(block(2, 2), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let local = ready(
            &second,
            selected(block(2, 3), parent, vec![Entry::new(&poh, 2, vec![])]),
        );

        assert!(matches!(
            second.execute_block(foreign, &resources(1)),
            Err(KernelError::WrongKernel { .. })
        ));
        let applied = second.execute_block(local, &resources(1)).unwrap();
        assert_eq!(applied.block, block(2, 3));
        second.acknowledge(applied).unwrap();
    }

    #[test]
    fn cross_kernel_applied_block_is_rejected_without_retiring_receiver() {
        let (first, poh) = test_kernel(1);
        let (second, _) = test_kernel(1);
        let parent = block(1, 1);
        let foreign = first
            .execute_block(
                ready(
                    &first,
                    selected(block(2, 2), parent, vec![Entry::new(&poh, 2, vec![])]),
                ),
                &resources(1),
            )
            .unwrap();

        assert!(matches!(
            second.acknowledge(foreign),
            Err(KernelError::WrongKernel { .. })
        ));
        let local = second
            .execute_block(
                ready(
                    &second,
                    selected(block(2, 3), parent, vec![Entry::new(&poh, 2, vec![])]),
                ),
                &resources(1),
            )
            .unwrap();
        assert_eq!(local.block, block(2, 3));
        second.acknowledge(local).unwrap();
    }

    #[test]
    fn concurrent_child_is_refused_without_advancing_parent() {
        let (kernel, poh) = test_kernel(1);
        let prepared = ready(
            &kernel,
            selected(block(2, 2), block(1, 1), vec![Entry::new(&poh, 2, vec![])]),
        );
        kernel.driver.reserve_child().unwrap();

        assert!(matches!(
            kernel.execute_block(prepared, &resources(1)),
            Err(KernelError::Replay(
                ReplayExecutionError::ConcurrentExecution
            ))
        ));
        assert_eq!(kernel.current_slot(), 1);

        kernel.driver.abort_current_slot();
        kernel.driver.mark_terminal();
    }

    #[test]
    fn unacknowledged_applied_child_refuses_another_child() {
        let (kernel, poh) = test_kernel(1);
        let parent = block(1, 1);
        let first = ready(
            &kernel,
            selected(block(2, 2), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let second = ready(
            &kernel,
            selected(block(3, 3), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let applied = kernel.execute_block(first, &resources(1)).unwrap();
        drop(applied);

        assert!(matches!(
            kernel.execute_block(second, &resources(1)),
            Err(KernelError::AcknowledgementPending { .. })
        ));
        assert_eq!(kernel.current_slot(), 2, "applied child is not rolled back");
        assert_eq!(kernel.committed_block(), block(2, 2));
        assert_eq!(kernel.driver.state.frontier(), kernel.current_slot());
    }

    #[test]
    fn state_apply_failure_preserves_every_parent_companion_and_terminalizes() {
        let (kernel, poh) = test_kernel(1);
        let parent = block(1, 1);
        let prepared = ready(
            &kernel,
            selected(block(2, 2), parent, vec![Entry::new(&poh, 2, vec![])]),
        );
        let parent_chain = kernel.chain_head();
        let parent_clock = kernel
            .driver
            .state
            .load_account(&sysvar::clock::id())
            .unwrap();
        let parent_capitalization = kernel.driver.capitalization();
        let parent_block_height = kernel.driver.block_height();
        let parent_executor = kernel.driver.test_executor_lineage();
        let parent_block = kernel.committed_block();
        kernel.driver.state.fail_next_apply();

        assert!(matches!(
            kernel.execute_block(prepared, &resources(1)),
            Err(KernelError::Replay(ReplayExecutionError::State(_)))
        ));
        assert_eq!(kernel.current_slot(), parent.slot);
        assert_eq!(kernel.driver.state.frontier(), parent.slot);
        assert_eq!(kernel.chain_head(), parent_chain);
        assert_eq!(kernel.committed_block(), parent_block);
        assert_eq!(kernel.driver.capitalization(), parent_capitalization);
        assert_eq!(kernel.driver.block_height(), parent_block_height);
        assert_eq!(kernel.driver.test_executor_lineage(), parent_executor);
        assert_eq!(
            kernel
                .driver
                .state
                .load_account(&sysvar::clock::id())
                .unwrap(),
            parent_clock
        );
    }

    #[test]
    fn parent_views_remain_coherent_while_child_executes() {
        let (kernel, poh) = test_kernel(1);
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        let transaction = Transaction::new(
            &[&payer],
            Message::new(
                &[system_instruction::transfer(
                    &payer.pubkey(),
                    &Pubkey::new_from_array([44; 32]),
                    1,
                )],
                Some(&payer.pubkey()),
            ),
            poh,
        );
        let transaction_entry = Entry::new(&poh, 1, vec![transaction]);
        let tick = Entry::new(&transaction_entry.hash, 1, vec![]);
        let prepared = ready(
            &kernel,
            selected(block(2, 2), block(1, 1), vec![transaction_entry, tick]),
        );
        let parent_clock = kernel
            .driver
            .state
            .load_account(&sysvar::clock::id())
            .unwrap();
        let parent_chain = kernel.chain_head();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        kernel.driver.set_test_execute_hook(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });

        std::thread::scope(|scope| {
            let execution = scope.spawn(|| kernel.execute_block(prepared, &resources(1)));
            entered_rx.recv().unwrap();
            assert_eq!(kernel.current_slot(), 1);
            assert_eq!(kernel.committed_block(), block(1, 1));
            assert_eq!(kernel.chain_head(), parent_chain);
            assert_eq!(
                kernel
                    .driver
                    .state
                    .load_account(&sysvar::clock::id())
                    .unwrap(),
                parent_clock
            );
            release_tx.send(()).unwrap();
            let applied = execution.join().unwrap().unwrap();
            assert_eq!(kernel.current_slot(), 2);
            assert_eq!(kernel.driver.state.frontier(), 2);
            assert_eq!(kernel.committed_block(), applied.block);
        });
    }

    #[test]
    fn dropping_ready_epoch_boundary_discards_private_child_and_preserves_parent() {
        let (kernel, poh) = test_kernel_with_boundary(1, true);
        let boundary = EpochSchedule::default().get_first_slot_in_epoch(1);
        let parent_chain = kernel.chain_head();
        let parent_clock = kernel
            .driver
            .state
            .load_account(&sysvar::clock::id())
            .unwrap();
        let parent_capitalization = kernel.driver.capitalization();
        let parent_block_height = kernel.driver.block_height();
        let parent_executor = kernel.driver.test_executor_lineage();
        let outcome = kernel
            .preflight_block(selected(
                block(boundary, 2),
                block(1, 1),
                vec![Entry::new(&poh, 2, vec![])],
            ))
            .unwrap();
        assert!(matches!(&outcome, BlockPreflight::Ready(_)));
        assert!(kernel.driver.test_has_pending_epoch());
        assert!(kernel.driver.test_executor_has_child());
        drop(outcome);
        assert!(!kernel.driver.test_has_pending_epoch());
        assert!(!kernel.driver.test_executor_has_child());
        assert_eq!(kernel.current_slot(), 1);
        assert_eq!(kernel.driver.state.frontier(), 1);
        assert_eq!(kernel.committed_block(), block(1, 1));
        assert_eq!(kernel.chain_head(), parent_chain);
        assert_eq!(kernel.driver.epoch_beyond_support(boundary), Some(1));
        assert_eq!(kernel.driver.capitalization(), parent_capitalization);
        assert_eq!(kernel.driver.block_height(), parent_block_height);
        assert_eq!(kernel.driver.test_executor_lineage(), parent_executor);
        assert_eq!(
            kernel
                .driver
                .state
                .load_account(&sysvar::clock::id())
                .unwrap(),
            parent_clock
        );
        assert!(matches!(
            kernel.preflight_block(selected(
                block(2, 3),
                block(1, 1),
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::Terminal)
        ));
    }

    #[test]
    fn verification_failure_preserves_parent_and_makes_kernel_terminal() {
        let (kernel, poh) = test_kernel(1);
        let parent_clock = kernel
            .driver
            .state
            .load_account(&sysvar::clock::id())
            .unwrap()
            .map(|account| account.account);
        let mut invalid = Entry::new(&poh, 2, vec![]);
        invalid.hash = Hash::new_unique();
        let invalid = ready(&kernel, selected(block(2, 2), block(1, 1), vec![invalid]));
        let retry = ready(
            &kernel,
            selected(block(2, 3), block(1, 1), vec![Entry::new(&poh, 2, vec![])]),
        );

        assert!(matches!(
            kernel.execute_block(invalid, &resources(1)),
            Err(KernelError::Replay(
                ReplayExecutionError::BlockVerify { .. }
            ))
        ));
        assert_eq!(kernel.current_slot(), 1);
        assert_eq!(
            kernel
                .driver
                .state
                .load_account(&sysvar::clock::id())
                .unwrap()
                .map(|account| account.account),
            parent_clock
        );
        assert!(matches!(
            kernel.execute_block(retry, &resources(1)),
            Err(KernelError::Replay(ReplayExecutionError::KernelTerminal))
        ));
    }

    #[test]
    fn real_preflight_rejects_wrong_parent_id_and_nonforward_before_publication() {
        let (kernel, poh) = test_kernel(7);
        let committed = block(1, 7);
        assert!(matches!(
            kernel.preflight_block(selected(
                block(1, 8),
                committed,
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::NonForwardChild { .. })
        ));
        let (kernel, _) = test_kernel(7);
        assert!(matches!(
            kernel.preflight_block(selected(
                block(0, 8),
                committed,
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::NonForwardChild { .. })
        ));
        let (kernel, _) = test_kernel(7);
        assert!(matches!(
            kernel.preflight_block(selected(
                block(2, 8),
                block(1, 9),
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::WrongBlockParent { .. })
        ));
    }

    #[test]
    fn entry_verification_projection_matches_pinned_agave() {
        let transaction = solana_transaction::versioned::VersionedTransaction {
            signatures: vec![Default::default(), Default::default()],
            message: Default::default(),
        };
        let agave = Entry {
            num_hashes: 7,
            hash: Hash::new_unique(),
            transactions: vec![transaction],
        };
        let replay = ReplayEntry {
            num_hashes: agave.num_hashes,
            hash: agave.hash,
            transactions: agave.transactions.clone(),
        };
        assert_eq!(
            crate::execution::entry_verification_data(&replay),
            EntryVerificationData::from(&agave)
        );
    }

    #[test]
    fn selected_block_golden_is_exact_across_pool_widths() {
        fn capture(width: usize) -> (Hash, Vec<u8>, u64, Option<u64>) {
            let (kernel, poh) = test_kernel(1);
            let payer = keypair_from_seed(&[42; 32]).unwrap();
            let recipient = Pubkey::new_from_array([43; 32]);
            let transaction = Transaction::new(
                &[&payer],
                Message::new(
                    &[system_instruction::transfer(
                        &payer.pubkey(),
                        &recipient,
                        900_000,
                    )],
                    Some(&payer.pubkey()),
                ),
                poh,
            );
            let transaction_entry = Entry::new(&poh, 1, vec![transaction]);
            let tick = Entry::new(&transaction_entry.hash, 1, vec![]);
            let prepared = ready(
                &kernel,
                selected(block(2, 2), block(1, 1), vec![transaction_entry, tick]),
            );
            let applied = kernel.execute_block(prepared, &resources(width)).unwrap();
            let payer_lamports = kernel
                .driver
                .state
                .load_account(&payer.pubkey())
                .unwrap()
                .unwrap()
                .account
                .lamports();
            let recipient_lamports = kernel
                .driver
                .state
                .load_account(&recipient)
                .unwrap()
                .map(|account| account.account.lamports());
            let mut golden = blake3::Hasher::new();
            golden.update(applied.bank_hash.as_ref());
            for bytes in [
                &applied.checkpoint.lt_hash,
                &applied.checkpoint.bank_hashes,
                &applied.checkpoint.recent_blockhashes,
                &applied.checkpoint.running_state,
            ] {
                golden.update(&(bytes.len() as u64).to_le_bytes());
                golden.update(bytes);
            }
            for section in applied.checkpoint.sections.iter() {
                golden.update(&(section.name().len() as u64).to_le_bytes());
                golden.update(section.name().as_bytes());
                golden.update(&(section.data().len() as u64).to_le_bytes());
                golden.update(section.data());
            }
            for vote in &applied.successful_votes {
                golden.update(vote.voter.as_ref());
                golden.update(&vote.slot.to_le_bytes());
                golden.update(vote.bank_hash.as_ref());
            }
            golden.update(&applied.stats.entries.to_le_bytes());
            golden.update(&applied.stats.transactions.to_le_bytes());
            golden.update(&payer_lamports.to_le_bytes());
            golden.update(&recipient_lamports.unwrap_or(u64::MAX).to_le_bytes());
            let bytes = golden.finalize().as_bytes().to_vec();
            let bank_hash = applied.bank_hash;
            kernel.acknowledge(applied).unwrap();
            (bank_hash, bytes, payer_lamports, recipient_lamports)
        }

        let width_one = capture(1);
        let width_two = capture(2);
        let production_width = std::thread::available_parallelism()
            .map(|threads| threads.get().saturating_sub(2).max(1))
            .unwrap_or(1);
        let width_production = capture(production_width);
        assert_eq!(width_one, width_two);
        assert_eq!(width_one, width_production);
        assert_eq!(width_one.2, 2_000_000);
        assert_eq!(width_one.3, None);
        assert_eq!(
            width_one.0,
            "DgEGY96pkZxjRg2XT4tSqSwNnJMzZmDUQszv1F4cVxP5"
                .parse()
                .unwrap()
        );
        assert_eq!(
            blake3::hash(&width_one.1).to_hex().as_str(),
            "c30f2ecf2975d0c659bb602d4c9b1fb94a02fbbaabb93f341f1b20b7cd16ece7"
        );
    }
}
