//! Public synchronous single-lineage replay kernel.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use ::metrics::{counter, gauge};
use bm_epoch::{EpochExecutionData, GeneratedEpochData};
use rayon::ThreadPool;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;
use thiserror::Error;

use crate::driver::{AcknowledgeChildError, EpochAdvance, ReplayDriver, ReserveChildError};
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
    entries: Arc<[ReplayEntry]>,
}

impl PreparedBlock {
    pub fn block(&self) -> BlockRef {
        self.block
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
    #[error("replay driver acknowledgement failed: {0}")]
    DriverAcknowledgement(#[from] AcknowledgeChildError),
    #[error(transparent)]
    Replay(#[from] ReplayExecutionError),
}

pub struct ReplayKernel<S: ReplayState, E: TransactionExecutor<Transaction = VersionedTransaction>>
{
    driver: ReplayDriver<S, E>,
    committed: BlockRef,
    identity: KernelIdentity,
    generation: u64,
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
        Ok(Self {
            driver,
            committed,
            identity,
            generation: 0,
        })
    }

    pub fn current_slot(&self) -> Slot {
        self.driver.current_slot()
    }

    pub fn chain_head(&self) -> (Slot, Hash) {
        self.driver.chain_head()
    }

    pub fn take_vote_timestamp_ns(&self) -> u64 {
        self.driver.take_vote_timestamp_ns()
    }

    pub fn epoch_execution_context_count(&self) -> usize {
        self.driver.epoch_execution_context_count()
    }

    pub fn preflight_block(&self, block: ReplayBlock) -> Result<BlockPreflight, KernelError> {
        let (block, parent, entries) = block.into_parts();
        let prepared = PreparedBlock {
            kernel: self.identity,
            generation: self.generation,
            block,
            parent,
            entries,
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
        validate_child(self.committed, prepared.block, prepared.parent)?;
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
        validate_child(self.committed, applied.block, applied.parent)?;
        if self.driver.current_slot() != applied.block.slot {
            return Err(KernelError::WrongBlockParent {
                block: applied.block,
                parent: applied.parent,
                committed: self.committed,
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
        if generation != self.generation {
            return Err(KernelError::StaleGeneration {
                expected: self.generation,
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
        if frontier != self.committed.slot {
            return Err(KernelError::WrongBlockParent {
                block,
                parent,
                committed: self.committed,
            });
        }
        validate_child(self.committed, block, parent)
    }

    pub fn execute_block(
        &self,
        prepared: PreparedBlock,
        resources: &ReplayResources,
    ) -> Result<AppliedBlock, KernelError> {
        self.validate_prepared(&prepared)?;
        let PreparedBlock {
            kernel,
            generation,
            block,
            parent,
            entries,
        } = prepared;
        let mut result = execute_driver(&self.driver, block.slot, parent.slot, entries, resources)?;
        let stats = record_execution(block.slot, &mut result);
        Ok(AppliedBlock {
            kernel,
            generation,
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
        })
    }

    /// Release rollback/source authority only after main has accepted the full
    /// replay + oracle + epoch + BlockRef checkpoint candidate.
    pub fn acknowledge(&mut self, applied: AppliedBlock) -> Result<ReplayApplied, KernelError> {
        self.validate_applied(&applied)?;
        let next_generation = self
            .generation
            .checked_add(1)
            .ok_or(KernelError::Replay(ReplayExecutionError::KernelTerminal))?;
        self.driver.acknowledge_applied()?;
        self.committed = applied.block;
        self.generation = next_generation;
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

fn record_execution(slot: Slot, result: &mut ReplayBlockResult) -> ExecutionStats {
    if let Some(dag) = result.dag_job.take() {
        let started = Instant::now();
        result.profile.critical_path_dag_ns =
            critical_path_dag_ns(&dag.entry_locks, &dag.svm_ns_by_entry);
        result.profile.dag_calc_ns = elapsed_ns(started);
    }
    let profile = &result.profile;
    counter!(REPLAY_SLOTS).increment(1);
    counter!(REPLAY_ENTRIES).increment(result.entry_count);
    counter!(REPLAY_TRANSACTIONS).increment(result.tx_count);
    counter!(REPLAY_PREPARE_SLOT_NS).increment(profile.prepare_slot_ns);
    counter!(REPLAY_SANITIZE_VERIFY_NS).increment(profile.sanitize_verify_ns);
    counter!(REPLAY_VOTE_SCAN_NS).increment(profile.vote_scan_ns);
    counter!(REPLAY_EXECUTE_NS).increment(profile.execute_ns);
    counter!(REPLAY_EXECUTE_CHECK_NS).increment(profile.execute_check_ns);
    counter!(REPLAY_EXECUTE_SVM_NS).increment(profile.execute_svm_ns);
    counter!(REPLAY_EXECUTE_COMMIT_NS).increment(profile.execute_commit_ns);
    counter!(REPLAY_COMMIT_COLLECT_NS).increment(profile.commit_collect_ns);
    counter!(REPLAY_APPLY_WRITES_NS).increment(profile.apply_writes_ns);
    counter!(REPLAY_FEED_DISPATCH_NS).increment(profile.feed_dispatch_ns);
    counter!(REPLAY_FINALIZE_SLOT_NS).increment(profile.finalize_slot_ns);
    counter!(REPLAY_EXECUTE_BATCHES).increment(profile.execute_batches);
    counter!(REPLAY_EXEC_GROUPS).increment(profile.exec_groups);
    counter!(REPLAY_APPLY_WRITES_CALLS).increment(profile.apply_writes_calls);
    counter!(REPLAY_STAGED_WRITES).increment(profile.staged_writes);
    counter!(REPLAY_CRITICAL_PATH_DAG_NS).increment(profile.critical_path_dag_ns);
    counter!(REPLAY_ENTRY_LOCKS_NS).increment(profile.entry_locks_ns);
    counter!(REPLAY_DAG_CALC_NS).increment(profile.dag_calc_ns);
    counter!(REPLAY_SVM_LOAD_NS).increment(profile.svm_load_ns);
    counter!(REPLAY_SVM_LOAD_COUNT).increment(profile.svm_load_count);
    gauge!(REPLAY_EXECUTED_FRONTIER).set(slot as f64);
    ExecutionStats {
        entries: result.entry_count,
        transactions: result.tx_count,
        critical_path_dag_ns: profile.critical_path_dag_ns,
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

pub(crate) fn execute_driver<
    S: ReplayState,
    E: TransactionExecutor<Transaction = VersionedTransaction>,
>(
    driver: &ReplayDriver<S, E>,
    slot: Slot,
    parent_slot: Slot,
    entries: Arc<[ReplayEntry]>,
    resources: &ReplayResources,
) -> Result<ReplayBlockResult, ReplayExecutionError> {
    driver.reserve_child().map_err(|error| match error {
        ReserveChildError::Executing => ReplayExecutionError::ConcurrentExecution,
        ReserveChildError::Applied | ReserveChildError::Terminal => {
            ReplayExecutionError::KernelTerminal
        }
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
    driver.install_and_apply_current_slot(slot, &mut checkpoint)?;
    terminal.armed = false;

    Ok(ReplayBlockResult {
        entry_count,
        tx_count,
        profile,
        computed_hash,
        checkpoint,
        successful_votes: votes,
        dag_job: Some(dag_job),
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
    use std::sync::atomic::Ordering;

    use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
    use solana_clock::Clock;
    use solana_entry::entry::{Entry, EntryVerificationData};
    use solana_epoch_schedule::EpochSchedule;
    use solana_keypair::keypair_from_seed;
    use solana_message::Message;
    use solana_rent::Rent;
    use solana_sdk_ids::sysvar;
    use solana_signer::Signer;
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
        let rent = Rent::default();
        let rent_data = bincode::serialize(&rent).unwrap();
        let payer = keypair_from_seed(&[42; 32]).unwrap();
        let account = |lamports: u64, owner: Pubkey, executable: bool, data: &[u8]| {
            let mut account = AccountSharedData::new(lamports, data.len(), &owner);
            account.set_executable(executable);
            account.set_data_from_slice(data);
            account
        };
        let state = Arc::new(crate::MemoryReplayState::new(
            1,
            [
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
            ]
            .into_iter()
            .map(|(pubkey, account)| {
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
        let driver = ReplayDriver::new(
            crate::test_executor::TestExecutor::default(),
            state,
            clock,
            epoch_schedule,
            catalog,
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
        let (mut first, poh) = test_kernel(1);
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
        let (mut second, _) = test_kernel(1);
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
        let (mut second, _) = test_kernel(1);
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
            Err(KernelError::WrongBlockParent { .. })
        ));
        assert_eq!(kernel.current_slot(), 2, "applied child is not rolled back");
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
        let publication_hook = std::sync::atomic::AtomicUsize::new(0);
        let preflight = |selected| {
            let outcome = kernel.preflight_block(selected);
            if matches!(outcome, Ok(BlockPreflight::NeedsEpochPublication { .. })) {
                publication_hook.fetch_add(1, Ordering::Relaxed);
            }
            outcome
        };
        assert!(matches!(
            preflight(selected(
                block(1, 8),
                committed,
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::NonForwardChild { .. })
        ));
        assert!(matches!(
            preflight(selected(
                block(0, 8),
                committed,
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::NonForwardChild { .. })
        ));
        assert!(matches!(
            preflight(selected(
                block(2, 8),
                block(1, 9),
                vec![Entry::new(&poh, 2, vec![])],
            )),
            Err(KernelError::WrongBlockParent { .. })
        ));
        assert_eq!(publication_hook.load(Ordering::Relaxed), 0);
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
            let (mut kernel, poh) = test_kernel(1);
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
