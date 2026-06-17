use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agave_syscalls::{
    create_program_runtime_environment_v1, create_program_runtime_environment_v2,
};
use solana_builtins::BUILTINS;
use solana_clock::{Epoch, Slot};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_hash::Hash;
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

pub struct SingleForkGraph;

impl ForkGraph for SingleForkGraph {
    fn relationship(&self, _a: Slot, _b: Slot) -> BlockRelation {
        BlockRelation::Unknown
    }
}

pub const LAMPORTS_PER_SIGNATURE: u64 = 5000;

pub struct ReplayDriver {
    pub store: Arc<OverlayStore>,
    pub processor: TransactionBatchProcessor<SingleForkGraph>,
    pub fork_graph: SvmArc<SvmRwLock<SingleForkGraph>>,
    pub feature_set: SVMFeatureSet,
    slot: AtomicU64,
}

impl ReplayDriver {
    pub fn new(store: Arc<OverlayStore>, slot: Slot, epoch: Epoch) -> Self {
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

        Self {
            store,
            processor,
            fork_graph,
            feature_set,
            slot: AtomicU64::new(slot),
        }
    }

    pub fn current_slot(&self) -> Slot {
        self.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.slot.store(slot, Ordering::Relaxed);
    }

    pub fn refresh_sysvar_cache(&self) {
        let cb = StoreCallback {
            store: self.store.clone(),
        };
        self.processor.reset_sysvar_cache();
        self.processor.fill_missing_sysvar_cache_entries(&cb);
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

        let environment = TransactionProcessingEnvironment {
            blockhash,
            blockhash_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
            epoch_total_stake: 0,
            feature_set: self.feature_set,
            program_runtime_environments_for_execution: self.processor.environments.clone(),
            program_runtime_environments_for_deployment: self.processor.environments.clone(),
            rent: solana_rent::Rent::default(),
        };

        let config = TransactionProcessingConfig {
            recording_config: ExecutionRecordingConfig {
                enable_log_recording: false,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            ..Default::default()
        };

        let check_results: Vec<TransactionCheckResult> =
            txs.iter().map(|tx| Ok(default_check_result(tx))).collect();

        let output = self.processor.load_and_execute_sanitized_transactions(
            &cb,
            txs,
            check_results,
            &environment,
            &config,
        );
        self.commit_results(slot, txs, &output)?;
        Ok(output)
    }

    fn commit_results(
        &self,
        slot: Slot,
        txs: &[SanitizedTransaction],
        output: &LoadAndExecuteSanitizedTransactionsOutput,
    ) -> Result<(), OverlayError> {
        let mut writes = HashMap::new();
        for (tx, result) in txs.iter().zip(output.processing_results.iter()) {
            let Ok(processed) = result else {
                continue;
            };
            match processed {
                ProcessedTransaction::Executed(executed) => {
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
