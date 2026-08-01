//! Transitional synchronous replay-kernel compatibility shell.

use std::{sync::Arc, time::Instant};

use rayon::ThreadPool;
use solana_clock::Slot;
use solana_entry::entry::Entry;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::driver::{ReplayDriver, ReplayExecutor, ReserveChildError};
use crate::feed::{
    DagJob, ReplayFeedError, SlotProfile, execute_slot_dataflow, final_entry_hash, verify_block,
};
use crate::ports::{PreparedEntry, ReplayCheckpoint, ReplayState};

/// Caller-owned execution resources borrowed for one selected block.
pub(crate) struct ReplayResources<'a> {
    pub(crate) verification_pool: &'a ThreadPool,
    pub(crate) execution_pool: &'a ThreadPool,
    pub(crate) execution_width: usize,
}

/// Compatibility kernel over the current concrete replay driver.
pub(crate) struct ReplayKernel<'a, S: ReplayState, E: ReplayExecutor> {
    driver: &'a ReplayDriver<S, E>,
}

/// Transitional selected-block result consumed by the current feed and harness.
pub(crate) struct ReplayBlockResult {
    pub(crate) computed_hash: Hash,
    pub(crate) checkpoint: ReplayCheckpoint,
    pub(crate) successful_votes: Vec<(Pubkey, Slot, Hash)>,
    pub(crate) entry_count: u64,
    pub(crate) tx_count: u64,
    pub(crate) profile: SlotProfile,
    pub(crate) dag_job: Option<DagJob>,
}

impl<'a, S: ReplayState, E: ReplayExecutor> ReplayKernel<'a, S, E> {
    pub(crate) fn new(driver: &'a ReplayDriver<S, E>) -> Self {
        Self { driver }
    }

    /// Execute and finalize one already-selected block without sealing or
    /// advancing the feed frontier.
    pub(crate) fn execute_block(
        &self,
        slot: Slot,
        parent_slot: Slot,
        entries: Vec<Entry>,
        resources: ReplayResources<'_>,
    ) -> Result<ReplayBlockResult, ReplayFeedError> {
        self.driver.reserve_child().map_err(|error| match error {
            ReserveChildError::Executing => ReplayFeedError::ConcurrentExecution,
            ReserveChildError::Applied | ReserveChildError::Terminal => {
                ReplayFeedError::KernelTerminal
            }
        })?;
        let mut terminal = TerminalOnFailure {
            driver: self.driver,
            armed: true,
        };
        let frontier = self.driver.current_slot();
        if parent_slot != frontier {
            return Err(ReplayFeedError::WrongParent {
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
        let slot_config = self.driver.prepare_slot(slot, parent_slot)?;
        profile.prepare_slot_ns = elapsed_ns(prepare_start);

        let mut votes = Vec::new();
        let mut prepared_entries = Vec::new();
        let mut entry_locks = Vec::new();
        for entry in &entries {
            if entry.transactions.is_empty() {
                continue;
            }
            let sanitize_start = Instant::now();
            let prepared = self
                .driver
                .prepare_entry(&slot_config, &entry.transactions)
                .map_err(ReplayFeedError::Executor)?;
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

        let (ticks_per_slot, hashes_per_tick) = self.driver.tick_params();
        let poh_start_hash = *slot_config.execution_blockhash();
        let mut svm_ns_by_entry = vec![0u64; entry_locks.len()];
        std::thread::scope(|scope| -> Result<(), ReplayFeedError> {
            let entries_ref: &[Entry] = &entries;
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
                    resources.verification_pool,
                )
            });

            execute_slot_dataflow(
                slot,
                self.driver,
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
                .map_err(|_| ReplayFeedError::BlockVerify {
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
            self.driver
                .finalize_slot(slot, parent_slot, block_hash, resources.execution_pool)?;
        profile.finalize_slot_ns = elapsed_ns(finalize_start);

        // Install the complete child lineage first while rollback authority is
        // still armed. Logical publication is then the only fallible operation.
        self.driver
            .install_and_apply_current_slot(slot, &mut checkpoint)?;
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
}

struct TerminalOnFailure<'a, S: ReplayState, E: ReplayExecutor> {
    driver: &'a ReplayDriver<S, E>,
    armed: bool,
}

impl<S: ReplayState, E: ReplayExecutor> Drop for TerminalOnFailure<'_, S, E> {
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
