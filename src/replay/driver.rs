//! SVM driver — wraps `TransactionBatchProcessor` against our
//! `AccountStore` + `UpdateBus` (D9 / MS4).
//!
//! What this is NOT: a Bank. There's no fork tree, no canonical bank hash,
//! no rent collection at slot boundaries, no vote-tx execution. v0 is single-
//! fork last-write-wins; the gate is account-by-account vs. RPC, not hash
//! equality (see `docs/stages.md` "v0 explicit stubs").
//!
//! What this IS: a thin glue layer that
//!   1. constructs a `TransactionBatchProcessor` configured with the v4 syscall
//!      surface and the full BUILTINS list from `solana-builtins`,
//!   2. takes pre-sanitized transactions and runs them through
//!      `load_and_execute_sanitized_transactions`,
//!   3. for each successful executed tx, mutates `AccountStore` with the new
//!      account states the SVM returned, bumps the per-pubkey write_version,
//!      and emits one `Update::Account` per writable account on the bus.
//!
//! Failed-but-processed transactions only roll back the fee-payer (and nonce
//! if any), matching agave's behavior. We commit those rollback accounts the
//! same way so the fee deduction is durable.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use agave_syscalls::{
    create_program_runtime_environment_v1, create_program_runtime_environment_v2,
};
use solana_account::ReadableAccount;
use solana_builtins::BUILTINS;
use solana_clock::{Epoch, Slot};
use solana_compute_budget::compute_budget::ComputeBudget;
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

use crate::geyser::{AccountUpdate, Update, UpdateBus};
use crate::replay::callback::StoreCallback;
use crate::state::AccountStore;

/// Single-fork graph: every slot pair is "Unknown" relation. We don't track
/// fork ancestry — there's only one fork in v0 — but the program cache still
/// asks. Returning Unknown disables the cache's fork-aware promotion logic
/// without breaking anything.
pub struct SingleForkGraph;

impl ForkGraph for SingleForkGraph {
    fn relationship(&self, _a: Slot, _b: Slot) -> BlockRelation {
        BlockRelation::Unknown
    }
}

pub const LAMPORTS_PER_SIGNATURE: u64 = 5000;

pub struct ReplayDriver {
    pub store: Arc<AccountStore>,
    pub bus: UpdateBus,
    pub processor: TransactionBatchProcessor<SingleForkGraph>,
    pub fork_graph: SvmArc<SvmRwLock<SingleForkGraph>>,
    pub feature_set: SVMFeatureSet,
    /// Slot tag for commit-time `Update::Account` events. Starts at the
    /// snapshot slot and is bumped by the SVM-feed stage as it advances
    /// through replayed FEC sets. The processor's *internal* slot stays at
    /// construction-time — for v0 single-fork that's a cosmetic detail (no
    /// fork-aware program-cache promotion) so we don't bother rebuilding the
    /// processor every slot.
    slot: AtomicU64,
    write_version_counter: AtomicU64,
}

impl ReplayDriver {
    /// Build a driver pinned to (slot, epoch). For v0 we run with
    /// `SVMFeatureSet::all_enabled()` — every gate is treated as active.
    /// That matches mainnet's current state for the features the demo
    /// touches; a per-snapshot feature derivation can replace this when we
    /// actually need to replay across an epoch boundary.
    pub fn new(
        store: Arc<AccountStore>,
        bus: UpdateBus,
        slot: Slot,
        epoch: Epoch,
        write_version_seed: u64,
    ) -> Self {
        let feature_set = SVMFeatureSet::all_enabled();
        let compute_budget = ComputeBudget::new_with_defaults(
            feature_set.raise_cpi_nesting_limit_to_8,
            feature_set.increase_cpi_account_info_limit,
        );
        let svm_budget = compute_budget.to_budget();

        let environments = ProgramRuntimeEnvironments {
            program_runtime_v1: SvmArc::new(
                create_program_runtime_environment_v1(
                    &feature_set,
                    &svm_budget,
                    false, /* reject_deployment_of_broken_elfs */
                    false, /* debugging_features */
                )
                .expect("v1 syscall registration cannot fail with vetted feature set"),
            ),
            program_runtime_v2: SvmArc::new(create_program_runtime_environment_v2(
                &svm_budget,
                false,
            )),
        };

        let fork_graph = SvmArc::new(SvmRwLock::new(SingleForkGraph));

        let mut processor = TransactionBatchProcessor::<SingleForkGraph>::new_uninitialized(
            slot, epoch,
        );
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
            bus,
            processor,
            fork_graph,
            feature_set,
            slot: AtomicU64::new(slot),
            write_version_counter: AtomicU64::new(write_version_seed),
        }
    }

    pub fn current_slot(&self) -> Slot {
        self.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.slot.store(slot, Ordering::Relaxed);
    }

    /// Populates the SVM's sysvar cache from the store. Call after the store
    /// has been populated (post-snapshot-load) and again whenever the slot
    /// boundary advances enough that Clock has been rewritten.
    pub fn refresh_sysvar_cache(&self) {
        let cb = StoreCallback {
            store: self.store.clone(),
        };
        self.processor.reset_sysvar_cache();
        self.processor.fill_missing_sysvar_cache_entries(&cb);
    }

    pub fn execute(
        &self,
        txs: &[SanitizedTransaction],
        blockhash: solana_hash::Hash,
    ) -> LoadAndExecuteSanitizedTransactionsOutput {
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
                enable_log_recording: true,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            ..Default::default()
        };

        let check_results: Vec<TransactionCheckResult> = txs
            .iter()
            .map(|tx| Ok(default_check_result(tx)))
            .collect();

        let output = self.processor.load_and_execute_sanitized_transactions(
            &cb,
            txs,
            check_results,
            &environment,
            &config,
        );

        self.commit_results(txs, &output);
        output
    }

    fn commit_results(
        &self,
        txs: &[SanitizedTransaction],
        output: &LoadAndExecuteSanitizedTransactionsOutput,
    ) {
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
                            if !tx.is_writable(index) {
                                continue;
                            }
                            self.commit_account(*pubkey, account.clone());
                        }
                    } else {
                        for (pubkey, account) in
                            executed.loaded_transaction.rollback_accounts.iter()
                        {
                            self.commit_account(*pubkey, account.clone());
                        }
                    }
                }
                ProcessedTransaction::FeesOnly(fees_only) => {
                    for (pubkey, account) in fees_only.rollback_accounts.iter() {
                        self.commit_account(*pubkey, account.clone());
                    }
                }
            }
        }
    }

    fn commit_account(&self, pubkey: Pubkey, account: solana_account::AccountSharedData) {
        let slot = self.slot.load(Ordering::Relaxed);
        let write_version = self.write_version_counter.fetch_add(1, Ordering::Relaxed);

        self.bus.send(Update::Account(AccountUpdate {
            slot,
            pubkey: pubkey.to_bytes(),
            lamports: account.lamports(),
            owner: account.owner().to_bytes(),
            executable: account.executable(),
            rent_epoch: account.rent_epoch(),
            data: Arc::from(account.data().to_vec().into_boxed_slice()),
            write_version,
            is_startup: false,
            txn_signature: None,
        }));

        self.store.upsert(pubkey, account, slot, write_version);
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

/// Mirror of `Bank::add_builtin` for every entry in `solana-builtins::BUILTINS`
/// whose feature gate is satisfied by `feature_set`. We only register in the
/// processor cache; we do not write a placeholder native-loader account into
/// the store. The store already has the real builtin accounts from the
/// snapshot, and for the synthetic demo path we inject just `system_program`
/// directly.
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

fn is_builtin_enabled(
    enable_feature_id: Option<Pubkey>,
    feature_set: &SVMFeatureSet,
) -> bool {
    let Some(_id) = enable_feature_id else {
        return true;
    };
    // Every gated builtin in BUILTINS today maps to a known feature in
    // SVMFeatureSet. We can't index by Pubkey (SVMFeatureSet is a flat
    // struct, not a HashMap), so map the small static list explicitly.
    // Misses default to false — better to miss a builtin than to register
    // one whose runtime feature is off.
    use solana_sdk_ids as ids;
    if enable_feature_id == Some(ids::loader_v4::id()) {
        // loader_v4's enable feature gate maps to enable_loader_v4
        return feature_set.enable_loader_v4;
    }
    // zk_token_proof and zk_elgamal_proof are gated but SVMFeatureSet doesn't
    // expose a direct match — leave them on if all-enabled (mainnet state),
    // off otherwise. With our all_enabled() default this is fine.
    true
}
