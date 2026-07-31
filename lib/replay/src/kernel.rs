//! Transitional synchronous replay-kernel compatibility shell.

use std::time::Instant;

use rayon::ThreadPool;
use solana_clock::Slot;
use solana_entry::entry::Entry;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::driver::ReplayDriver;
use crate::feed::{
    DagJob, ReplayFeedError, SlotProfile, execute_slot_dataflow, final_entry_hash, sanitize_entry,
    verify_block,
};
use crate::locks::EntryLocks;

/// Caller-owned execution resources borrowed for one selected block.
pub(crate) struct ReplayResources<'a> {
    pub(crate) verification_pool: &'a ThreadPool,
    pub(crate) execution_pool: &'a ThreadPool,
    pub(crate) execution_width: usize,
}

/// Compatibility kernel over the current concrete replay driver.
pub(crate) struct ReplayKernel<'a> {
    driver: &'a ReplayDriver,
}

/// Transitional selected-block result consumed by the current feed and harness.
pub(crate) struct ReplayBlockResult {
    pub(crate) computed_hash: Hash,
    pub(crate) checkpoint: bm_store::Checkpoint,
    pub(crate) successful_votes: Vec<(Pubkey, Slot, Hash)>,
    pub(crate) entry_count: u64,
    pub(crate) tx_count: u64,
    pub(crate) profile: SlotProfile,
    pub(crate) dag_job: Option<DagJob>,
}

impl<'a> ReplayKernel<'a> {
    pub(crate) fn new(driver: &'a ReplayDriver) -> Self {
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
        let block_hash = final_entry_hash(slot, &entries)?;
        let mut profile = SlotProfile::default();
        let entry_count = entries.len() as u64;
        let tx_count = entries
            .iter()
            .map(|entry| entry.transactions.len() as u64)
            .sum::<u64>();

        let prepare_start = Instant::now();
        self.driver.prepare_slot(slot, parent_slot)?;
        profile.prepare_slot_ns = elapsed_ns(prepare_start);

        let address_loader = self.driver.address_loader(slot);
        let sanitize = self.driver.sanitize_params();
        let exec_env = self.driver.slot_exec_env();
        let relax_intrabatch_locks = self.driver.relax_intrabatch_locks();

        let mut votes = Vec::new();
        let mut entry_txs = Vec::new();
        let mut entry_locks = Vec::new();
        let mut unverified = Vec::new();
        for entry in &entries {
            if entry.transactions.is_empty() {
                continue;
            }
            let sanitize_start = Instant::now();
            let (txs, sigs) = sanitize_entry(
                entry,
                &address_loader,
                &sanitize,
                resources.verification_pool,
            )?;
            profile.sanitize_verify_ns = profile
                .sanitize_verify_ns
                .saturating_add(elapsed_ns(sanitize_start));
            unverified.push(sigs);
            entry_txs.push(txs);
        }

        for txs in &entry_txs {
            let locks_start = Instant::now();
            entry_locks.push(EntryLocks::from_entry(txs, relax_intrabatch_locks)?);
            profile.entry_locks_ns = profile
                .entry_locks_ns
                .saturating_add(elapsed_ns(locks_start));
        }

        let (ticks_per_slot, hashes_per_tick) = self.driver.tick_params();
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
                    resources.verification_pool,
                )
            });

            execute_slot_dataflow(
                slot,
                self.driver,
                &exec_env,
                resources.execution_width,
                entry_txs,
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
        let (computed_hash, checkpoint) =
            self.driver
                .finalize_slot(slot, parent_slot, block_hash, resources.execution_pool)?;
        profile.finalize_slot_ns = elapsed_ns(finalize_start);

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

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}
