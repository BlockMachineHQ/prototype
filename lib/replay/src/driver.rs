use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};

use agave_syscalls::{
    create_program_runtime_environment_v1, create_program_runtime_environment_v2,
};
use solana_builtins::BUILTINS;
use solana_clock::{Clock, Slot};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_sdk_ids::sysvar;
use solana_slot_hashes::SlotHashes;
use solana_program_runtime::loaded_programs::{
    BlockRelation, ForkGraph, ProgramCacheEntry, ProgramRuntimeEnvironments,
};
use solana_pubkey::Pubkey;
use solana_svm::{
    account_loader::{CheckedTransactionDetails, TransactionCheckResult},
    transaction_processing_result::ProcessedTransaction,
    transaction_processor::{
        ExecutionRecordingConfig, LoadAndExecuteSanitizedTransactionsOutput,
        TransactionBatchProcessor, TransactionProcessingConfig, TransactionProcessingEnvironment,
    },
};
use solana_svm_feature_set::SVMFeatureSet;
use solana_svm_transaction::svm_message::{SVMMessage, SVMStaticMessage};
use solana_svm_type_overrides::sync::{Arc as SvmArc, RwLock as SvmRwLock};
use solana_transaction::sanitized::SanitizedTransaction;

use crate::callback::StoreCallback;
use crate::overlay::{OverlayError, OverlayStore};
use crate::sysvars::SlotSysvars;

pub struct SingleForkGraph;

impl ForkGraph for SingleForkGraph {
    /// Replay follows a single linear parent-contiguous chain (no forks), so any
    /// earlier slot is an ancestor of any later slot. The program cache's
    /// `extract` gates entry visibility on this: an entry whose `deployment_slot`
    /// is not `Equal`/`Ancestor` of the current batch slot is treated as
    /// out-of-branch and never resolved. Returning `Unknown` here was harmless
    /// while the processor slot was frozen at the snapshot slot (post-snapshot
    /// programs were never loaded), but once `prepare_slot` advances the slot via
    /// `new_from`, a program deployed/closed after the snapshot has
    /// `deployment_slot > latest_root_slot`, so `Unknown` makes `extract` loop
    /// forever in `replenish_program_cache` (observed: a program closed at
    /// 427307213 spun `assign_program` indefinitely). Reporting true linear
    /// ancestry resolves it.
    fn relationship(&self, a: Slot, b: Slot) -> BlockRelation {
        match a.cmp(&b) {
            std::cmp::Ordering::Equal => BlockRelation::Equal,
            std::cmp::Ordering::Less => BlockRelation::Ancestor,
            std::cmp::Ordering::Greater => BlockRelation::Descendant,
        }
    }
}

pub const LAMPORTS_PER_SIGNATURE: u64 = 5000;

pub struct ReplayDriver {
    pub store: Arc<OverlayStore>,
    /// Behind a Mutex because the processor's internal (slot, epoch) is private
    /// and only advanceable by replacing the whole processor via `new_from`
    /// (see `prepare_slot`), which needs `&self` interior mutability. The replay
    /// feed is single-threaded, so there is no contention.
    pub processor: Mutex<TransactionBatchProcessor<SingleForkGraph>>,
    pub fork_graph: SvmArc<SvmRwLock<SingleForkGraph>>,
    pub feature_set: SVMFeatureSet,
    epoch_schedule: EpochSchedule,
    /// Frozen total active stake for the snapshot's epoch (the manifest's
    /// `versioned_epoch_stakes` total). Feeds `TransactionProcessingEnvironment`
    /// so the `sol_get_epoch_stake` syscall sees a real value, not 0. Constant
    /// within the epoch, which is all a within-epoch catch-up replay spans.
    epoch_total_stake: u64,
    slot: AtomicU64,
    /// Running per-slot sysvars (Clock, SlotHashes). Behind a Mutex only for
    /// interior mutability under `&self`; the replay feed is single-threaded.
    sysvars: Mutex<SlotSysvars>,
    /// The most recently replayed (slot, blockhash), used as the SlotHashes
    /// placeholder hash for that slot when it becomes a parent.
    last_block: Mutex<Option<(Slot, Hash)>>,
}

impl ReplayDriver {
    pub fn new(
        store: Arc<OverlayStore>,
        clock: Clock,
        epoch_schedule: EpochSchedule,
        epoch_total_stake: u64,
    ) -> Self {
        let slot = clock.slot;
        let epoch = clock.epoch;
        let feature_set = SVMFeatureSet::all_enabled();
        let compute_budget = ComputeBudget::new_with_defaults(
            feature_set.raise_cpi_nesting_limit_to_8,
            feature_set.increase_cpi_account_info_limit,
        );
        let svm_budget = compute_budget.to_budget();

        let environments = ProgramRuntimeEnvironments {
            program_runtime_v1: SvmArc::new(
                create_program_runtime_environment_v1(&feature_set, &svm_budget, false, false)
                    .expect("v1 syscall registration cannot fail with vetted feature set"),
            ),
            program_runtime_v2: SvmArc::new(create_program_runtime_environment_v2(
                &svm_budget,
                false,
            )),
        };

        let fork_graph = SvmArc::new(SvmRwLock::new(SingleForkGraph));
        let mut processor =
            TransactionBatchProcessor::<SingleForkGraph>::new_uninitialized(slot, epoch);
        processor
            .global_program_cache
            .write()
            .unwrap()
            .set_fork_graph(SvmArc::downgrade(&fork_graph));
        processor.environments = environments;
        processor.set_execution_cost(compute_budget.to_cost());

        register_builtins(&processor, &feature_set);

        let sysvars = SlotSysvars::new(
            clock,
            read_sysvar_account(&store, &sysvar::clock::id()),
            read_slot_hashes(&store),
            read_sysvar_account(&store, &sysvar::slot_hashes::id()),
            epoch_schedule.clone(),
        );

        Self {
            store,
            processor: Mutex::new(processor),
            fork_graph,
            feature_set,
            epoch_schedule,
            epoch_total_stake,
            slot: AtomicU64::new(slot),
            sysvars: Mutex::new(sysvars),
            last_block: Mutex::new(None),
        }
    }

    pub fn current_slot(&self) -> Slot {
        self.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.slot.store(slot, Ordering::Relaxed);
    }

    /// Synthesize the per-slot sysvars for `slot` and refresh the SVM cache from
    /// them, BEFORE the slot's transactions execute (mirrors agave's
    /// `prepare_for_block_execution`). Staging the sysvar accounts into the
    /// overlay is what the cache refill reads back through `StoreCallback`.
    pub fn prepare_slot(&self, slot: Slot, parent_slot: Slot) -> Result<(), OverlayError> {
        let parent_hash = match *self.last_block.lock().unwrap() {
            Some((recorded, hash)) if recorded == parent_slot => Some(hash),
            _ => None,
        };
        let writes = self
            .sysvars
            .lock()
            .unwrap()
            .advance(slot, parent_slot, parent_hash);
        self.store.stage_commit(slot, writes, Vec::new())?;
        // Advance the SVM processor's internal (slot, epoch) to this slot. The
        // processor's slot is private and set once at construction, so the only
        // way to move it forward (keeping the shared program cache via Arc) is to
        // rebuild via `new_from`. Without this the per-batch program cache stays
        // frozen at the snapshot slot, and the bpf-loader deploy/upgrade path's
        // `assert_eq!(clock.slot, program_cache_for_tx_batch.slot())` (agave
        // solana-program-runtime deploy.rs `deploy_program!`) panics on every
        // slot that deploys or upgrades a program. It also unfreezes the program
        // cache's effective-slot gating so post-snapshot deploys resolve current.
        let epoch = self.epoch_schedule.get_epoch(slot);
        {
            let mut guard = self.processor.lock().unwrap();
            let advanced = guard.new_from(slot, epoch);
            *guard = advanced;
        }
        self.refresh_sysvar_cache();
        Ok(())
    }

    /// Record a replayed slot's blockhash (its final entry hash) so the next
    /// child slot can place it into SlotHashes as the parent's placeholder hash.
    pub fn record_block(&self, slot: Slot, blockhash: Hash) {
        *self.last_block.lock().unwrap() = Some((slot, blockhash));
    }

    pub fn refresh_sysvar_cache(&self) {
        let cb = StoreCallback {
            store: self.store.clone(),
        };
        let processor = self.processor.lock().unwrap();
        processor.reset_sysvar_cache();
        processor.fill_missing_sysvar_cache_entries(&cb);
    }

    pub fn execute(
        &self,
        slot: Slot,
        txs: &[SanitizedTransaction],
        blockhash: Hash,
    ) -> Result<LoadAndExecuteSanitizedTransactionsOutput, OverlayError> {
        self.set_slot(slot);
        let cb = StoreCallback {
            store: self.store.clone(),
        };

        let config = TransactionProcessingConfig {
            recording_config: ExecutionRecordingConfig {
                // DIAG (temporary): on for ALT-create failure logs in commit_results.
                enable_log_recording: true,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            ..Default::default()
        };

        let check_results: Vec<TransactionCheckResult> =
            txs.iter().map(|tx| Ok(default_check_result(tx))).collect();

        let output = {
            let processor = self.processor.lock().unwrap();
            let environment = TransactionProcessingEnvironment {
                blockhash,
                blockhash_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
                epoch_total_stake: self.epoch_total_stake,
                feature_set: self.feature_set,
                program_runtime_environments_for_execution: processor.environments.clone(),
                program_runtime_environments_for_deployment: processor.environments.clone(),
                rent: solana_rent::Rent::default(),
            };
            processor.load_and_execute_sanitized_transactions(
                &cb,
                txs,
                check_results,
                &environment,
                &config,
            )
        };
        self.commit_results(slot, txs, &output)?;
        Ok(output)
    }

    fn commit_results(
        &self,
        slot: Slot,
        txs: &[SanitizedTransaction],
        output: &LoadAndExecuteSanitizedTransactionsOutput,
    ) -> Result<(), OverlayError> {
        // DIAG (temporary): surface the fate of txs that invoke the ALT program
        // (Core BPF) — createLookupTable/extendLookupTable. Distinguishes a load
        // failure (program didn't resolve) from an execution failure (ran + errored).
        let alt_program = solana_sdk_ids::address_lookup_table::id();
        let mut writes = HashMap::new();
        for (tx, result) in txs.iter().zip(output.processing_results.iter()) {
            let touches_alt = tx.message().account_keys().iter().any(|k| k == &alt_program);
            let Ok(processed) = result else {
                if touches_alt {
                    tracing::warn!(target: "alt_diag", slot, sig = %tx.signature(), err = ?result.as_ref().err(), "ALT_TX_NOT_PROCESSED");
                }
                continue;
            };
            match processed {
                ProcessedTransaction::Executed(executed) => {
                    if touches_alt {
                        if executed.was_successful() {
                            tracing::warn!(target: "alt_diag", slot, sig = %tx.signature(), "ALT_TX_OK");
                        } else {
                            let logs: Vec<String> = executed
                                .execution_details
                                .log_messages
                                .iter()
                                .flatten()
                                .rev()
                                .take(4)
                                .cloned()
                                .collect();
                            tracing::warn!(target: "alt_diag", slot, sig = %tx.signature(), status = ?executed.execution_details.status, ?logs, "ALT_TX_EXEC_FAIL");
                        }
                    }
                    if executed.was_successful() {
                        for (index, (pubkey, account)) in
                            executed.loaded_transaction.accounts.iter().enumerate()
                        {
                            if tx.is_writable(index) {
                                writes.insert(*pubkey, account.clone());
                            }
                        }
                    } else {
                        for (pubkey, account) in
                            executed.loaded_transaction.rollback_accounts.iter()
                        {
                            writes.insert(*pubkey, account.clone());
                        }
                    }
                }
                ProcessedTransaction::FeesOnly(fees_only) => {
                    if touches_alt {
                        tracing::warn!(target: "alt_diag", slot, sig = %tx.signature(), err = ?fees_only.load_error, "ALT_TX_FEESONLY");
                    }
                    for (pubkey, account) in fees_only.rollback_accounts.iter() {
                        writes.insert(*pubkey, account.clone());
                    }
                }
            }
        }

        if writes.is_empty() {
            return Ok(());
        }
        self.store
            .stage_commit(slot, writes.into_iter().collect(), Vec::new())
    }
}

/// Read a sysvar account from the store as a template. Clock is guaranteed to
/// exist (the binary asserts it before constructing the driver); a missing
/// account falls back to a default, leaving that sysvar effectively unseeded.
fn read_sysvar_account(store: &OverlayStore, id: &Pubkey) -> solana_account::AccountSharedData {
    store
        .get(id)
        .ok()
        .flatten()
        .map(|overlay| overlay.account)
        .unwrap_or_default()
}

/// Seed the running SlotHashes ring from the snapshot's account so it carries
/// mainnet's real recent (slot, hash) pairs up to the snapshot slot; replay
/// only appends placeholder-hash entries for slots beyond it.
fn read_slot_hashes(store: &OverlayStore) -> SlotHashes {
    use solana_account::ReadableAccount;
    store
        .get(&sysvar::slot_hashes::id())
        .ok()
        .flatten()
        .and_then(|overlay| bincode::deserialize::<SlotHashes>(overlay.account.data()).ok())
        .unwrap_or_default()
}

fn default_check_result(tx: &SanitizedTransaction) -> CheckedTransactionDetails {
    use solana_program_runtime::execution_budget::{
        MAX_LOADED_ACCOUNTS_DATA_SIZE_BYTES, SVMTransactionExecutionAndFeeBudgetLimits,
        SVMTransactionExecutionBudget,
    };

    let signature_count = tx
        .num_transaction_signatures()
        .saturating_add(tx.num_ed25519_signatures())
        .saturating_add(tx.num_secp256k1_signatures())
        .saturating_add(tx.num_secp256r1_signatures());
    let fee = signature_count.saturating_mul(LAMPORTS_PER_SIGNATURE);

    CheckedTransactionDetails::new(
        None,
        SVMTransactionExecutionAndFeeBudgetLimits {
            budget: SVMTransactionExecutionBudget::new_with_defaults(false),
            loaded_accounts_data_size_limit: MAX_LOADED_ACCOUNTS_DATA_SIZE_BYTES,
            fee_details: solana_fee_structure::FeeDetails::new(fee, 0),
        },
    )
}

fn register_builtins(
    processor: &TransactionBatchProcessor<SingleForkGraph>,
    feature_set: &SVMFeatureSet,
) {
    for builtin in BUILTINS {
        if !is_builtin_enabled(builtin.enable_feature_id, feature_set) {
            continue;
        }
        processor.add_builtin(
            builtin.program_id,
            ProgramCacheEntry::new_builtin(0, builtin.name.len(), builtin.entrypoint),
        );
    }
}

fn is_builtin_enabled(enable_feature_id: Option<Pubkey>, feature_set: &SVMFeatureSet) -> bool {
    let Some(enable_feature_id) = enable_feature_id else {
        return true;
    };
    if enable_feature_id == solana_sdk_ids::loader_v4::id() {
        return feature_set.enable_loader_v4;
    }
    true
}
