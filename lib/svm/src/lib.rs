//! Agave 4.1.2 transaction execution behind `bm_replay::ports`.
//!
//! The executor is synchronous and owns no threads or pools. Replay supplies the
//! account view and decides where calls execute and when returned effects commit.

mod alt;
mod callback;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, RwLock},
    time::Instant,
};

use agave_feature_set::{FeatureSet, limit_instruction_accounts, relax_intrabatch_account_locks};
use agave_reserved_account_keys::ReservedAccountKeys;
use alt::ReaderAddressLoader;
use bm_replay::ports::{
    AccountAccess, AccountAccessKind, AccountReader, AccountUpdate, EntryEffects,
    EntryLockFootprint, ExecuteEntry, ExecutedVote, ExecutionTimings, ExecutorError, FeeSummary,
    LoadedTransactionAccount, PrepareEntry, PreparedEntry, ProgramDeployment, SlotExecutionConfig,
    TransactionExecutor,
};
use callback::ReaderCallback;
use solana_account::ReadableAccount;
use solana_builtins::BUILTINS;
use solana_clock::{Epoch, Slot};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_compute_budget_instruction::compute_budget_instruction_details::ComputeBudgetInstructionDetails;
use solana_fee::{FeeFeatures, calculate_fee_details};
use solana_hash::Hash;
use solana_instruction::error::InstructionError;
use solana_nonce::state::DurableNonce;
use solana_nonce_account::verify_nonce_account;
use solana_program_runtime::{
    deploy::deploy_program,
    invoke_context::{EnvironmentConfig, InvokeContext},
    loaded_programs::{
        BlockRelation, ForkGraph, ProgramCacheForTxBatch, ProgramRuntimeEnvironment,
        ProgramRuntimeEnvironments,
    },
    program_cache_entry::ProgramCacheEntry,
    program_metrics::LoadProgramMetrics,
    sysvar_cache::SysvarCache,
};
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_sdk_ids::sysvar;
use solana_slot_hashes::SlotHashes;
use solana_svm::{
    account_loader::{CheckedTransactionDetails, TransactionCheckResult},
    transaction_processing_result::ProcessedTransaction,
    transaction_processor::{
        ExecutionRecordingConfig, TransactionBatchProcessor, TransactionProcessingConfig,
        TransactionProcessingEnvironment,
    },
};
use solana_svm_callback::InvokeContextCallback;
use solana_svm_feature_set::SVMFeatureSet;
use solana_svm_transaction::svm_message::{SVMMessage, SVMStaticMessage};
use solana_svm_type_overrides::sync::{Arc as SvmArc, RwLock as SvmRwLock};
use solana_syscalls::create_program_runtime_environment;
use solana_transaction::{
    sanitized::{MessageHash, SanitizedTransaction},
    versioned::VersionedTransaction,
};
use solana_transaction_context::transaction::TransactionContext;
use solana_transaction_error::AddressLoaderError;
use solana_transaction_error::TransactionError;
use solana_vote::vote_parser;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SvmError {
    #[error("executor epoch is not configured")]
    EpochNotConfigured,
    #[error("executor slot is not configured")]
    SlotNotConfigured,
    #[error("configured epoch {configured} does not match requested epoch {requested}")]
    EpochMismatch { configured: Epoch, requested: Epoch },
    #[error("configured slot {configured} does not match requested slot {requested}")]
    SlotMismatch { configured: Slot, requested: Slot },
    #[error("configured slot {slot} execution inputs do not match the request")]
    SlotConfigurationMismatch { slot: Slot },
    #[error("address loading failed: {0:?}")]
    AddressLoader(AddressLoaderError),
    #[error("transaction failed sanitization: {0}")]
    Transaction(#[from] TransactionError),
    #[error("intra-entry account lock conflict on {pubkey} (dead block)")]
    SelfConflict { pubkey: Pubkey },
    #[error("program deployment failed: {0}")]
    ProgramDeployment(#[from] InstructionError),
}

#[derive(Clone)]
struct EpochContext {
    epoch: Epoch,
    feature_set: Arc<FeatureSet>,
    svm_feature_set: SVMFeatureSet,
    reserved_account_keys: Arc<HashSet<Pubkey>>,
    enable_instruction_accounts_limit: bool,
    svm_stakes: Arc<bm_epoch::EpochStakeContext>,
    rent: solana_rent::Rent,
}

#[derive(Clone, Copy)]
pub struct LinearForkGraph;

impl ForkGraph for LinearForkGraph {
    fn relationship(&self, a: Slot, b: Slot) -> BlockRelation {
        match a.cmp(&b) {
            std::cmp::Ordering::Equal => BlockRelation::Equal,
            std::cmp::Ordering::Less => BlockRelation::Ancestor,
            std::cmp::Ordering::Greater => BlockRelation::Descendant,
        }
    }
}

pub struct SvmExecutor {
    lineage: RwLock<ExecutorLineage>,
    _fork_graph: SvmArc<SvmRwLock<LinearForkGraph>>,
}

struct ExecutorLineage {
    installed: Arc<ExecutorState>,
    child: Option<Arc<ExecutorState>>,
    rollback: Option<Arc<ExecutorState>>,
}

struct ExecutorState {
    processor: TransactionBatchProcessor<LinearForkGraph>,
    epoch: Option<Arc<EpochContext>>,
    slot: Option<SlotExecutionConfig>,
}

impl Default for SvmExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl SvmExecutor {
    fn lineage_read(&self) -> std::sync::RwLockReadGuard<'_, ExecutorLineage> {
        self.lineage
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lineage_write(&self) -> std::sync::RwLockWriteGuard<'_, ExecutorLineage> {
        self.lineage
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn new() -> Self {
        let fork_graph = SvmArc::new(SvmRwLock::new(LinearForkGraph));
        let processor = TransactionBatchProcessor::new_uninitialized(0, 0);
        processor
            .global_program_cache
            .write()
            .unwrap()
            .set_fork_graph(SvmArc::downgrade(&fork_graph));
        Self {
            lineage: RwLock::new(ExecutorLineage {
                installed: Arc::new(ExecutorState {
                    processor,
                    epoch: None,
                    slot: None,
                }),
                child: None,
                rollback: None,
            }),
            _fork_graph: fork_graph,
        }
    }

    fn active(&self) -> Arc<ExecutorState> {
        let lineage = self.lineage_read();
        lineage
            .child
            .clone()
            .unwrap_or_else(|| lineage.installed.clone())
    }

    fn epoch_context(&self) -> Result<Arc<EpochContext>, SvmError> {
        self.active()
            .epoch
            .clone()
            .ok_or(SvmError::EpochNotConfigured)
    }

    fn validate_slot(&self, requested: &SlotExecutionConfig) -> Result<(), SvmError> {
        let state = self.active();
        let configured = state.slot.as_ref().ok_or(SvmError::SlotNotConfigured)?;
        if configured.slot() != requested.slot() {
            return Err(SvmError::SlotMismatch {
                configured: configured.slot(),
                requested: requested.slot(),
            });
        }
        if configured.epoch() != requested.epoch() {
            return Err(SvmError::EpochMismatch {
                configured: configured.epoch(),
                requested: requested.epoch(),
            });
        }
        if configured != requested {
            return Err(SvmError::SlotConfigurationMismatch {
                slot: requested.slot(),
            });
        }
        Ok(())
    }
}

pub struct SvmPreparedEntry {
    transactions: Vec<SanitizedTransaction>,
    lock_footprint: EntryLockFootprint,
}

impl PreparedEntry for SvmPreparedEntry {
    type SignatureVerificationError = TransactionError;

    fn lock_footprint(&self) -> &EntryLockFootprint {
        &self.lock_footprint
    }

    fn transaction_count(&self) -> usize {
        self.transactions.len()
    }

    fn verify_signatures(&self) -> Result<(), Self::SignatureVerificationError> {
        for transaction in &self.transactions {
            transaction.verify()?;
        }
        Ok(())
    }
}

impl TransactionExecutor for SvmExecutor {
    type Transaction = VersionedTransaction;
    type PreparedEntry = SvmPreparedEntry;
    type Error = SvmError;

    fn configure_epoch(
        &self,
        config: &bm_replay::ports::EpochExecutionConfig,
    ) -> Result<(), Self::Error> {
        let mut feature_set = FeatureSet::default();
        for activation in config.feature_activations() {
            feature_set.activate(&activation.feature_id, activation.activated_at);
        }
        let svm_feature_set = feature_set.runtime_features();
        let mut reserved = ReservedAccountKeys::default();
        reserved.update_active_set(&feature_set);
        let enable_instruction_accounts_limit =
            feature_set.is_active(&limit_instruction_accounts::id());
        let (environment, compute_budget) = build_runtime(&svm_feature_set);

        let mut processor = TransactionBatchProcessor::new_uninitialized(0, config.epoch());
        processor
            .global_program_cache
            .write()
            .unwrap()
            .set_fork_graph(SvmArc::downgrade(&self._fork_graph));
        processor.program_runtime_environment = environment;
        processor.set_execution_cost(compute_budget.to_cost());
        register_builtins(&processor, &feature_set);
        let epoch = Arc::new(EpochContext {
            epoch: config.epoch(),
            feature_set: Arc::new(feature_set),
            svm_feature_set,
            reserved_account_keys: Arc::new(reserved.active),
            enable_instruction_accounts_limit,
            svm_stakes: config.svm_stakes().clone(),
            rent: config.rent().clone(),
        });
        self.lineage_write().installed = Arc::new(ExecutorState {
            processor,
            epoch: Some(epoch),
            slot: None,
        });
        Ok(())
    }

    fn begin_epoch_transition(
        &self,
        config: &bm_replay::ports::EpochExecutionConfig,
    ) -> Result<(), Self::Error> {
        let mut feature_set = FeatureSet::default();
        for activation in config.feature_activations() {
            feature_set.activate(&activation.feature_id, activation.activated_at);
        }
        let svm_feature_set = feature_set.runtime_features();
        let mut reserved = ReservedAccountKeys::default();
        reserved.update_active_set(&feature_set);
        let (environment, compute_budget) = build_runtime(&svm_feature_set);
        // Pinned Agave 4.1.2 `Bank::new_from_parent_with_options` derives the
        // child with `TransactionBatchProcessor::new_from`, preserving the
        // parent's global program cache and builtin lineage across an epoch.
        let active = self.active();
        let mut processor = active.processor.new_from(0, config.epoch());
        processor.set_program_runtime_environment(environment);
        processor.set_execution_cost(compute_budget.to_cost());
        register_builtins(&processor, &feature_set);
        let epoch = Arc::new(EpochContext {
            epoch: config.epoch(),
            feature_set: Arc::new(feature_set.clone()),
            svm_feature_set,
            reserved_account_keys: Arc::new(reserved.active),
            enable_instruction_accounts_limit: feature_set
                .is_active(&limit_instruction_accounts::id()),
            svm_stakes: config.svm_stakes().clone(),
            rent: config.rent().clone(),
        });
        let mut lineage = self.lineage_write();
        lineage.rollback = None;
        lineage.child = Some(Arc::new(ExecutorState {
            processor,
            epoch: Some(epoch),
            slot: None,
        }));
        Ok(())
    }

    fn begin_slot_transition(&self, config: &SlotExecutionConfig) -> Result<(), Self::Error> {
        let epoch = self.epoch_context()?;
        if epoch.epoch != config.epoch() {
            return Err(SvmError::EpochMismatch {
                configured: epoch.epoch,
                requested: config.epoch(),
            });
        }
        let active = self.active();
        let next = active.processor.new_from(config.slot(), config.epoch());
        let next = Arc::new(ExecutorState {
            processor: next,
            epoch: Some(epoch),
            slot: Some(config.clone()),
        });
        let mut lineage = self.lineage_write();
        lineage.child = Some(next);
        Ok(())
    }

    fn retire_rollback(&self) {
        self.lineage_write().rollback = None;
    }

    fn install_child(&self) {
        let mut lineage = self.lineage_write();
        if let Some(child) = lineage.child.take() {
            let parent = std::mem::replace(&mut lineage.installed, child);
            lineage.rollback = Some(parent);
        }
    }

    fn rollback_child(&self) {
        let mut lineage = self.lineage_write();
        if let Some(parent) = lineage.rollback.take() {
            lineage.installed = parent;
        } else {
            lineage.child = None;
        }
    }

    fn prepare_entry<A: AccountReader>(
        &self,
        request: PrepareEntry<'_, Self::Transaction>,
        accounts: &A,
    ) -> Result<Self::PreparedEntry, ExecutorError<Self::Error>> {
        self.validate_slot(request.slot)
            .map_err(ExecutorError::Executor)?;
        let epoch = self.epoch_context().map_err(ExecutorError::Executor)?;
        let reader_error = Arc::new(Mutex::new(None));
        let needs_slot_hashes = request
            .transactions
            .iter()
            .any(|transaction| transaction.message.address_table_lookups().is_some());
        let slot_hashes = if needs_slot_hashes {
            load_slot_hashes(accounts, &reader_error)?
        } else {
            SlotHashes::default()
        };
        let loader = ReaderAddressLoader::new(
            accounts,
            request.slot.slot(),
            Arc::new(slot_hashes),
            reader_error.clone(),
        );

        let mut transactions = Vec::with_capacity(request.transactions.len());
        for transaction in request.transactions {
            let runtime = RuntimeTransaction::<SanitizedTransaction>::try_create(
                transaction.clone(),
                MessageHash::Compute,
                None,
                loader.clone(),
                &epoch.reserved_account_keys,
                epoch.enable_instruction_accounts_limit,
            );
            if let Some(error) = reader_error.lock().unwrap().take() {
                return Err(ExecutorError::AccountReader(error));
            }
            let runtime =
                runtime.map_err(|error| ExecutorError::Executor(SvmError::Transaction(error)))?;
            transactions.push(runtime.into_inner_transaction());
        }

        if !epoch
            .feature_set
            .is_active(&relax_intrabatch_account_locks::id())
        {
            let mut writes = HashSet::new();
            let mut reads = HashSet::new();
            for transaction in &transactions {
                for (index, pubkey) in transaction.message().account_keys().iter().enumerate() {
                    if transaction.is_writable(index) {
                        if writes.contains(pubkey) || reads.contains(pubkey) {
                            return Err(ExecutorError::Executor(SvmError::SelfConflict {
                                pubkey: *pubkey,
                            }));
                        }
                    } else if writes.contains(pubkey) {
                        return Err(ExecutorError::Executor(SvmError::SelfConflict {
                            pubkey: *pubkey,
                        }));
                    }
                }
                for (index, pubkey) in transaction.message().account_keys().iter().enumerate() {
                    if transaction.is_writable(index) {
                        writes.insert(*pubkey);
                    } else {
                        reads.insert(*pubkey);
                    }
                }
            }
        }

        let footprint = EntryLockFootprint::new(transactions.iter().flat_map(|transaction| {
            transaction
                .message()
                .account_keys()
                .iter()
                .enumerate()
                .map(|(index, pubkey)| AccountAccess {
                    pubkey: *pubkey,
                    kind: if transaction.is_writable(index) {
                        AccountAccessKind::Writable
                    } else {
                        AccountAccessKind::Readonly
                    },
                })
                .collect::<Vec<_>>()
        }));
        Ok(SvmPreparedEntry {
            transactions,
            lock_footprint: footprint,
        })
    }

    fn execute_entry<A: AccountReader>(
        &self,
        request: ExecuteEntry<'_, Self::PreparedEntry>,
        accounts: &A,
    ) -> Result<EntryEffects, ExecutorError<Self::Error>> {
        self.validate_slot(request.slot)
            .map_err(ExecutorError::Executor)?;
        let epoch = self.epoch_context().map_err(ExecutorError::Executor)?;
        let reader_error = Arc::new(Mutex::new(None));
        let callback = ReaderCallback::new(
            accounts,
            epoch.feature_set.clone(),
            epoch.svm_stakes.clone(),
            reader_error.clone(),
        );
        let recent: HashSet<Hash> = request.slot.recent_blockhashes().iter().copied().collect();
        let next_nonce = DurableNonce::from_blockhash(request.slot.execution_blockhash());

        let check_start = Instant::now();
        let check_results: Vec<TransactionCheckResult> = request
            .prepared
            .transactions
            .iter()
            .map(|transaction| {
                check_transaction(
                    transaction,
                    &epoch.feature_set,
                    request.slot.lamports_per_signature(),
                    &recent,
                    &next_nonce,
                    accounts,
                    &reader_error,
                )
            })
            .collect();
        if let Some(error) = reader_error.lock().unwrap().take() {
            return Err(ExecutorError::AccountReader(error));
        }
        let check_ns = elapsed_ns(check_start);

        let processing_config = TransactionProcessingConfig {
            account_overrides: None,
            check_program_deployment_slot: true,
            log_messages_bytes_limit: None,
            limit_to_load_programs: false,
            recording_config: ExecutionRecordingConfig {
                enable_log_recording: false,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            drop_on_failure: false,
            all_or_nothing: false,
            strict_nonce_size_check: false,
        };
        let svm_start = Instant::now();
        let output = {
            let state = self.active();
            let processor = &state.processor;
            let environment = TransactionProcessingEnvironment {
                blockhash: *request.slot.execution_blockhash(),
                blockhash_lamports_per_signature: request.slot.lamports_per_signature(),
                alpenglow_migration_succeeded: false,
                epoch_total_stake: epoch.svm_stakes.total_stake().get(),
                feature_set: epoch.svm_feature_set,
                program_runtime_environments: ProgramRuntimeEnvironments::new(
                    processor.program_runtime_environment.clone(),
                    processor.program_runtime_environment_for_epoch(
                        request.slot.effective_deployment_epoch(),
                    ),
                ),
                rent: epoch.rent.clone(),
            };
            processor.load_and_execute_sanitized_transactions(
                &callback,
                &request.prepared.transactions,
                check_results,
                &environment,
                &processing_config,
            )
        };
        if let Some(error) = reader_error.lock().unwrap().take() {
            return Err(ExecutorError::AccountReader(error));
        }
        let svm_ns = elapsed_ns(svm_start);

        let collect_start = Instant::now();
        let mut writes = HashMap::new();
        let mut successful_transaction_indices = Vec::new();
        let mut successful_loaded_accounts = Vec::new();
        let mut successful_votes = Vec::new();
        let mut signature_count = 0u64;
        let mut transaction_fee = 0u64;
        let mut prioritization_fee = 0u64;
        let mut vote_scan_ns = 0u64;
        for (transaction_index, (transaction, result)) in request
            .prepared
            .transactions
            .iter()
            .zip(output.processing_results.iter())
            .enumerate()
        {
            let Ok(processed) = result else { continue };
            signature_count =
                signature_count.saturating_add(transaction.num_transaction_signatures());
            transaction_fee =
                transaction_fee.saturating_add(processed.fee_details().transaction_fee());
            prioritization_fee =
                prioritization_fee.saturating_add(processed.fee_details().prioritization_fee());
            match processed {
                ProcessedTransaction::Executed(executed) if executed.was_successful() => {
                    successful_transaction_indices.push(transaction_index);
                    for (account_index, (pubkey, account)) in executed
                        .loaded_transaction
                        .accounts
                        .iter()
                        .take(transaction.account_keys().len())
                        .enumerate()
                    {
                        successful_loaded_accounts.push(LoadedTransactionAccount {
                            transaction_index,
                            account_index,
                            pubkey: *pubkey,
                            account: account.clone(),
                        });
                    }
                    for (account_index, (pubkey, account)) in
                        executed.loaded_transaction.accounts.iter().enumerate()
                    {
                        if transaction.is_writable(account_index) {
                            writes.insert(*pubkey, account.clone());
                        }
                    }
                    let vote_scan_start = Instant::now();
                    let parsed_vote = vote_parser::parse_sanitized_vote_transaction(transaction)
                        .and_then(|(vote_account, vote, _, _)| {
                            vote.last_voted_slot_hash().map(|(voted_slot, bank_hash)| {
                                (vote_account, voted_slot, bank_hash)
                            })
                        });
                    vote_scan_ns = vote_scan_ns.saturating_add(elapsed_ns(vote_scan_start));
                    if let Some((vote_account, voted_slot, bank_hash)) = parsed_vote {
                        successful_votes.push(ExecutedVote {
                            transaction_index,
                            vote_account,
                            voted_slot,
                            bank_hash,
                        });
                    }
                }
                ProcessedTransaction::Executed(executed) => {
                    for (pubkey, account) in executed.loaded_transaction.rollback_accounts.iter() {
                        writes.insert(*pubkey, account.clone());
                    }
                }
                ProcessedTransaction::FeesOnly(fees_only) => {
                    for (pubkey, account) in fees_only.rollback_accounts.iter() {
                        writes.insert(*pubkey, account.clone());
                    }
                }
            }
        }
        let mut writes: Vec<_> = writes
            .into_iter()
            .map(|(pubkey, account)| AccountUpdate { pubkey, account })
            .collect();
        writes.sort_unstable_by_key(|update| update.pubkey);
        let writable_prestates = callback.take_initial_states();
        let (account_load_ns, account_load_count) = callback.load_stats();
        let collect_ns = elapsed_ns(collect_start);

        Ok(EntryEffects {
            writes,
            writable_prestates,
            successful_votes,
            successful_transaction_indices,
            successful_loaded_accounts,
            signature_count,
            fees: FeeSummary {
                transaction_fee,
                prioritization_fee,
            },
            timings: ExecutionTimings {
                check_ns,
                svm_ns,
                account_load_ns,
                account_load_count,
                vote_scan_ns,
                collect_ns,
            },
        })
    }

    fn refresh_sysvar_cache<A: AccountReader>(
        &self,
        accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>> {
        let epoch = self.epoch_context().map_err(ExecutorError::Executor)?;
        let reader_error = Arc::new(Mutex::new(None));
        let callback = ReaderCallback::new(
            accounts,
            epoch.feature_set.clone(),
            epoch.svm_stakes.clone(),
            reader_error.clone(),
        );
        let state = self.active();
        let processor = &state.processor;
        processor.reset_sysvar_cache();
        processor.fill_missing_sysvar_cache_entries(&callback);
        if let Some(error) = reader_error.lock().unwrap().take() {
            return Err(ExecutorError::AccountReader(error));
        }
        Ok(())
    }

    fn deploy_program<A: AccountReader>(
        &self,
        request: ProgramDeployment<'_>,
        accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>> {
        let epoch = self.epoch_context().map_err(ExecutorError::Executor)?;
        let mut batch_cache = ProgramCacheForTxBatch::new(request.slot);
        let state = self.active();
        let processor = &state.processor;
        let environment = ProgramRuntimeEnvironment::clone(&processor.program_runtime_environment);
        let compute_budget = ComputeBudget::new_with_defaults(false);
        let mut sysvar_cache = SysvarCache::default();
        let reader_error = Arc::new(Mutex::new(None));
        sysvar_cache.fill_missing_entries(|pubkey, set_sysvar| {
            match accounts.load_account(pubkey) {
                Ok(Some(account)) => set_sysvar(account.account.data()),
                Ok(None) => {}
                Err(error) => {
                    let mut first = reader_error.lock().unwrap();
                    if first.is_none() {
                        *first = Some(error);
                    }
                }
            }
        });
        if let Some(error) = reader_error.lock().unwrap().take() {
            return Err(ExecutorError::AccountReader(error));
        }

        struct DeploymentCallback;
        impl InvokeContextCallback for DeploymentCallback {}
        let runtime_environments = ProgramRuntimeEnvironments::new(
            ProgramRuntimeEnvironment::clone(&environment),
            ProgramRuntimeEnvironment::clone(&environment),
        );
        let mut transaction_context = TransactionContext::new(
            vec![],
            epoch.rent.clone(),
            compute_budget.max_instruction_stack_depth,
            compute_budget.max_instruction_trace_length,
            1,
        );
        let mut invoke_context = InvokeContext::new(
            &mut transaction_context,
            &mut batch_cache,
            EnvironmentConfig::new(
                Hash::default(),
                0,
                false,
                &DeploymentCallback,
                &epoch.svm_feature_set,
                &runtime_environments,
                &sysvar_cache,
            ),
            None,
            compute_budget.to_budget(),
            compute_budget.to_cost(),
        );
        let mut metrics = LoadProgramMetrics::default();
        deploy_program(
            invoke_context.get_log_collector(),
            &mut metrics,
            invoke_context.program_cache_for_tx_batch,
            ProgramRuntimeEnvironment::clone(&environment),
            false,
            &request.program_id,
            &request.loader,
            request.account_size,
            request.elf,
            request.slot,
        )
        .map_err(|error| ExecutorError::Executor(SvmError::ProgramDeployment(error)))?;
        metrics.submit_datapoint(&mut invoke_context.timings);
        processor.global_program_cache.write().unwrap().merge(
            &processor.program_runtime_environment,
            request.slot,
            &batch_cache.drain_modified_entries(),
        );
        Ok(())
    }

    fn remove_builtin_program(&self, program_id: &Pubkey) -> Result<(), Self::Error> {
        self.active()
            .processor
            .builtin_program_ids
            .write()
            .unwrap()
            .remove(program_id);
        Ok(())
    }
}

fn check_transaction<A: AccountReader>(
    transaction: &SanitizedTransaction,
    feature_set: &FeatureSet,
    lamports_per_signature: u64,
    recent_blockhashes: &HashSet<Hash>,
    next_nonce: &DurableNonce,
    accounts: &A,
    reader_error: &Arc<Mutex<Option<bm_replay::ports::ReplayStateError>>>,
) -> TransactionCheckResult {
    let limits = ComputeBudgetInstructionDetails::try_from(transaction.program_instructions_iter())
        .and_then(|details| details.sanitize_and_convert_to_compute_budget_limits(feature_set))?;
    let fee_details = calculate_fee_details(
        transaction,
        lamports_per_signature,
        limits.get_prioritization_fee(),
        FeeFeatures::from(feature_set),
    );
    let budget = limits.get_compute_budget_and_limits(
        limits.loaded_accounts_bytes,
        fee_details,
        feature_set.runtime_features().raise_cpi_nesting_limit_to_8,
    );
    let nonce_address = if recent_blockhashes.contains(transaction.recent_blockhash()) {
        None
    } else if transaction.recent_blockhash() == next_nonce.as_hash() {
        return Err(TransactionError::BlockhashNotFound);
    } else if let Some(address) = SVMMessage::get_durable_nonce(transaction) {
        let nonce_account = match accounts.load_account(address) {
            Ok(Some(account)) => account.account,
            Ok(None) => return Err(TransactionError::BlockhashNotFound),
            Err(error) => {
                let mut first = reader_error.lock().unwrap();
                if first.is_none() {
                    *first = Some(error);
                }
                return Err(TransactionError::BlockhashNotFound);
            }
        };
        if verify_nonce_account(&nonce_account, transaction.recent_blockhash()).is_none() {
            return Err(TransactionError::BlockhashNotFound);
        }
        Some(*address)
    } else {
        return Err(TransactionError::BlockhashNotFound);
    };
    Ok(CheckedTransactionDetails::new(nonce_address, budget))
}

fn load_slot_hashes<A: AccountReader>(
    accounts: &A,
    reader_error: &Arc<Mutex<Option<bm_replay::ports::ReplayStateError>>>,
) -> Result<SlotHashes, ExecutorError<SvmError>> {
    match accounts.load_account(&sysvar::slot_hashes::id()) {
        // Agave 4.1.2 `Bank::load_addresses_from_ref` maps every unavailable
        // SlotHashes cache value to this typed address-loader failure.
        Ok(Some(account)) => bincode::deserialize(account.account.data()).map_err(|_| {
            ExecutorError::Executor(SvmError::AddressLoader(
                AddressLoaderError::SlotHashesSysvarNotFound,
            ))
        }),
        Ok(None) => Err(ExecutorError::Executor(SvmError::AddressLoader(
            AddressLoaderError::SlotHashesSysvarNotFound,
        ))),
        Err(error) => {
            let mut first = reader_error.lock().unwrap();
            if first.is_none() {
                *first = Some(error);
            }
            Err(ExecutorError::AccountReader(
                reader_error.lock().unwrap().take().unwrap(),
            ))
        }
    }
}

fn build_runtime(features: &SVMFeatureSet) -> (ProgramRuntimeEnvironment, ComputeBudget) {
    let compute_budget = ComputeBudget::new_with_defaults(features.raise_cpi_nesting_limit_to_8);
    let environment =
        create_program_runtime_environment(features, &compute_budget.to_budget(), false, false)
            .expect("syscall registration cannot fail for a validated feature set");
    (environment, compute_budget)
}

fn register_builtins(
    processor: &TransactionBatchProcessor<LinearForkGraph>,
    feature_set: &FeatureSet,
) {
    for builtin in BUILTINS {
        if builtin
            .enable_feature_id
            .is_some_and(|feature_id| !feature_set.is_active(&feature_id))
        {
            continue;
        }
        processor.add_builtin(
            builtin.program_id,
            ProgramCacheEntry::new_builtin(0, builtin.name.len(), builtin.register_fn),
        );
    }
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::BTreeMap,
        fmt::{Display, Formatter},
    };

    use bm_epoch::{EpochStakeContext, EpochStakeRecord};
    use bm_replay::ports::{EpochExecutionConfig, VersionedAccount};
    use solana_account::{AccountSharedData, WritableAccount};
    use solana_keypair::keypair_from_seed;
    use solana_message::Message;
    use solana_signer::Signer;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Transaction;

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct MemoryError(Pubkey);

    impl Display for MemoryError {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "injected read failure for {}", self.0)
        }
    }

    impl std::error::Error for MemoryError {}

    struct MemoryReader {
        accounts: BTreeMap<Pubkey, VersionedAccount>,
        fail_on: Option<Pubkey>,
    }

    impl AccountReader for MemoryReader {
        fn load_account(
            &self,
            pubkey: &Pubkey,
        ) -> Result<Option<VersionedAccount>, bm_replay::ports::ReplayStateError> {
            if self.fail_on == Some(*pubkey) {
                return Err(bm_replay::ports::ReplayStateError::state(MemoryError(
                    *pubkey,
                )));
            }
            Ok(self.accounts.get(pubkey).cloned())
        }
    }

    fn configured_executor(blockhash: Hash) -> (SvmExecutor, SlotExecutionConfig) {
        let vote_pubkey = Pubkey::new_unique();
        let stakes = Arc::new(
            EpochStakeContext::new(
                1,
                vec![EpochStakeRecord {
                    vote_pubkey,
                    stake: 1,
                    authorized_voter: Pubkey::new_unique(),
                }],
            )
            .unwrap(),
        );
        let epoch = EpochExecutionConfig::new(0, stakes, [], solana_rent::Rent::default()).unwrap();
        let slot = SlotExecutionConfig::new(2, 1, 0, 0, blockhash, vec![blockhash], 5_000).unwrap();
        let executor = SvmExecutor::new();
        executor.configure_epoch(&epoch).unwrap();
        executor.begin_slot_transition(&slot).unwrap();
        executor.install_child();
        (executor, slot)
    }

    fn versioned(account: AccountSharedData, modified_slot: Slot) -> VersionedAccount {
        VersionedAccount {
            account,
            modified_slot,
        }
    }

    #[test]
    fn epoch_executor_child_aborts_or_installs_without_mutating_parent() {
        let blockhash = Hash::new_from_array([20; 32]);
        let (executor, parent_slot) = configured_executor(blockhash);
        let child_stakes = Arc::new(
            EpochStakeContext::new(
                2,
                vec![EpochStakeRecord {
                    vote_pubkey: Pubkey::new_unique(),
                    stake: 1,
                    authorized_voter: Pubkey::new_unique(),
                }],
            )
            .unwrap(),
        );
        let child_epoch =
            EpochExecutionConfig::new(1, child_stakes, [], solana_rent::Rent::default()).unwrap();
        let child_slot =
            SlotExecutionConfig::new(10, 2, 1, 1, blockhash, vec![blockhash], 5_000).unwrap();
        let parent_program_cache = executor.active().processor.global_program_cache.clone();

        executor.begin_epoch_transition(&child_epoch).unwrap();
        assert!(Arc::ptr_eq(
            &parent_program_cache,
            &executor.active().processor.global_program_cache,
        ));
        executor.begin_slot_transition(&child_slot).unwrap();
        executor.validate_slot(&child_slot).unwrap();
        executor.rollback_child();
        executor.validate_slot(&parent_slot).unwrap();
        assert!(matches!(
            executor.validate_slot(&child_slot),
            Err(SvmError::SlotMismatch {
                configured: 2,
                requested: 10
            })
        ));

        executor.begin_epoch_transition(&child_epoch).unwrap();
        executor.begin_slot_transition(&child_slot).unwrap();
        executor.install_child();
        executor.validate_slot(&child_slot).unwrap();
    }

    #[test]
    fn same_slot_requires_every_execution_input_to_match() {
        let blockhash = Hash::new_from_array([24; 32]);
        let (executor, configured) = configured_executor(blockhash);
        let variants = [
            SlotExecutionConfig::new(2, 0, 0, 0, blockhash, vec![blockhash], 5_000).unwrap(),
            SlotExecutionConfig::new(2, 1, 0, 1, blockhash, vec![blockhash], 5_000).unwrap(),
            SlotExecutionConfig::new(
                2,
                1,
                0,
                0,
                Hash::new_from_array([25; 32]),
                vec![Hash::new_from_array([25; 32])],
                5_000,
            )
            .unwrap(),
            SlotExecutionConfig::new(
                2,
                1,
                0,
                0,
                blockhash,
                vec![blockhash, Hash::new_from_array([26; 32])],
                5_000,
            )
            .unwrap(),
            SlotExecutionConfig::new(2, 1, 0, 0, blockhash, vec![blockhash], 6_000).unwrap(),
        ];

        executor.validate_slot(&configured).unwrap();
        for variant in variants {
            assert!(matches!(
                executor.validate_slot(&variant),
                Err(SvmError::SlotConfigurationMismatch { slot: 2 })
            ));
        }
    }

    #[test]
    fn missing_or_malformed_slot_hashes_is_typed_address_loader_failure() {
        let reader_error = Arc::new(Mutex::new(None));
        let missing = MemoryReader {
            accounts: BTreeMap::new(),
            fail_on: None,
        };
        assert!(matches!(
            load_slot_hashes(&missing, &reader_error),
            Err(ExecutorError::Executor(SvmError::AddressLoader(
                AddressLoaderError::SlotHashesSysvarNotFound
            )))
        ));

        let mut malformed_account = AccountSharedData::new(1, 1, &sysvar::id());
        malformed_account.set_data_from_slice(&[0xff]);
        let malformed = MemoryReader {
            accounts: BTreeMap::from([(
                sysvar::slot_hashes::id(),
                versioned(malformed_account, 1),
            )]),
            fail_on: None,
        };
        assert!(matches!(
            load_slot_hashes(&malformed, &Arc::new(Mutex::new(None))),
            Err(ExecutorError::Executor(SvmError::AddressLoader(
                AddressLoaderError::SlotHashesSysvarNotFound
            )))
        ));
    }

    #[test]
    fn poisoned_executor_lineage_does_not_break_owned_swaps_or_rollback() {
        let blockhash = Hash::new_from_array([22; 32]);
        let (executor, parent_slot) = configured_executor(blockhash);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = executor.lineage.write().unwrap();
            panic!("poison executor lineage");
        }));

        executor.validate_slot(&parent_slot).unwrap();
        let child_slot =
            SlotExecutionConfig::new(3, 2, 0, 0, blockhash, vec![blockhash], 5_000).unwrap();
        executor.begin_slot_transition(&child_slot).unwrap();
        executor.install_child();
        executor.validate_slot(&child_slot).unwrap();
        executor.rollback_child();
        executor.validate_slot(&parent_slot).unwrap();
    }

    #[test]
    fn mixed_success_executed_failure_and_fees_only_are_normalized_exactly() {
        const PAYER_LAMPORTS: u64 = 2_000_000;
        const CREATED_LAMPORTS: u64 = 1_000_000;
        const CREATED_SPACE: u64 = 8;

        let blockhash = Hash::new_from_array([21; 32]);
        let (executor, slot) = configured_executor(blockhash);
        let missing_payer = keypair_from_seed(&[1; 32]).unwrap();
        let create_payer = keypair_from_seed(&[2; 32]).unwrap();
        let created = keypair_from_seed(&[3; 32]).unwrap();
        let malformed_payer = keypair_from_seed(&[4; 32]).unwrap();
        let malformed_recipient = Pubkey::new_from_array([5; 32]);
        let created_owner = Pubkey::new_from_array([6; 32]);
        let missing_program = Pubkey::new_from_array([7; 32]);

        let payer_account =
            AccountSharedData::new(PAYER_LAMPORTS, 0, &solana_sdk_ids::system_program::id());
        let mut system_program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        system_program.set_executable(true);
        let reader = MemoryReader {
            accounts: BTreeMap::from([
                (missing_payer.pubkey(), versioned(payer_account.clone(), 11)),
                (create_payer.pubkey(), versioned(payer_account.clone(), 12)),
                (
                    malformed_payer.pubkey(),
                    versioned(payer_account.clone(), 13),
                ),
                (
                    solana_sdk_ids::system_program::id(),
                    versioned(system_program.clone(), 1),
                ),
            ]),
            fail_on: None,
        };
        let missing_program_tx = Transaction::new(
            &[&missing_payer],
            Message::new(
                &[solana_instruction::Instruction::new_with_bytes(
                    missing_program,
                    &[],
                    vec![],
                )],
                Some(&missing_payer.pubkey()),
            ),
            blockhash,
        );
        let create_tx = Transaction::new(
            &[&create_payer, &created],
            Message::new(
                &[system_instruction::create_account(
                    &create_payer.pubkey(),
                    &created.pubkey(),
                    CREATED_LAMPORTS,
                    CREATED_SPACE,
                    &created_owner,
                )],
                Some(&create_payer.pubkey()),
            ),
            blockhash,
        );
        let mut malformed_instruction =
            system_instruction::transfer(&malformed_payer.pubkey(), &malformed_recipient, 1);
        malformed_instruction.data = vec![0xff];
        let malformed_tx = Transaction::new(
            &[&malformed_payer],
            Message::new(&[malformed_instruction], Some(&malformed_payer.pubkey())),
            blockhash,
        );
        let transactions =
            [missing_program_tx, create_tx, malformed_tx].map(VersionedTransaction::from);
        let prepared = executor
            .prepare_entry(
                PrepareEntry {
                    slot: &slot,
                    transactions: &transactions,
                },
                &reader,
            )
            .unwrap();
        prepared.verify_signatures().unwrap();
        let effects = executor
            .execute_entry(
                ExecuteEntry {
                    slot: &slot,
                    prepared: &prepared,
                },
                &reader,
            )
            .unwrap();

        let mut expected_create_payer = payer_account.clone();
        expected_create_payer.set_lamports(PAYER_LAMPORTS - 10_000 - CREATED_LAMPORTS);
        expected_create_payer.set_rent_epoch(u64::MAX);
        let mut expected_created =
            AccountSharedData::new(CREATED_LAMPORTS, CREATED_SPACE as usize, &created_owner);
        expected_created.set_rent_epoch(u64::MAX);
        let mut expected_missing_payer = payer_account.clone();
        expected_missing_payer.set_lamports(PAYER_LAMPORTS - 5_000);
        let mut expected_malformed_payer = payer_account.clone();
        expected_malformed_payer.set_lamports(PAYER_LAMPORTS - 5_000);
        let expected = BTreeMap::from([
            (missing_payer.pubkey(), expected_missing_payer),
            (create_payer.pubkey(), expected_create_payer.clone()),
            (created.pubkey(), expected_created.clone()),
            (malformed_payer.pubkey(), expected_malformed_payer),
        ]);
        assert_eq!(
            effects
                .writes
                .iter()
                .map(|update| (update.pubkey, update.account.clone()))
                .collect::<BTreeMap<_, _>>(),
            expected
        );
        assert_eq!(effects.successful_transaction_indices, vec![1]);
        assert_eq!(effects.signature_count, 4);
        assert_eq!(effects.fees.transaction_fee, 20_000);
        assert_eq!(effects.fees.prioritization_fee, 0);
        assert_eq!(
            effects
                .writable_prestates
                .iter()
                .map(|state| (
                    state.pubkey,
                    state.account.as_ref().map(|a| a.modified_slot)
                ))
                .collect::<BTreeMap<_, _>>(),
            BTreeMap::from([
                (missing_payer.pubkey(), Some(11)),
                (create_payer.pubkey(), Some(12)),
                (created.pubkey(), None),
                (malformed_payer.pubkey(), Some(13)),
                (malformed_recipient, None),
            ])
        );
        assert_eq!(effects.successful_loaded_accounts.len(), 3);
        assert_eq!(effects.successful_loaded_accounts[0].transaction_index, 1);
        assert_eq!(effects.successful_loaded_accounts[0].account_index, 0);
        assert_eq!(
            effects.successful_loaded_accounts[0].account,
            expected_create_payer
        );
        assert_eq!(
            effects.successful_loaded_accounts[1].account,
            expected_created
        );
        assert_eq!(
            effects.successful_loaded_accounts[2].account,
            system_program
        );
    }

    #[test]
    fn callback_reader_error_is_returned_before_svm_results() {
        let blockhash = Hash::new_from_array([22; 32]);
        let (executor, slot) = configured_executor(blockhash);
        let payer = keypair_from_seed(&[9; 32]).unwrap();
        let recipient = Pubkey::new_unique();
        let transaction = VersionedTransaction::from(Transaction::new(
            &[&payer],
            Message::new(
                &[system_instruction::transfer(&payer.pubkey(), &recipient, 1)],
                Some(&payer.pubkey()),
            ),
            blockhash,
        ));
        let reader = MemoryReader {
            accounts: BTreeMap::new(),
            fail_on: Some(payer.pubkey()),
        };
        let prepared = executor
            .prepare_entry(
                PrepareEntry {
                    slot: &slot,
                    transactions: &[transaction],
                },
                &reader,
            )
            .unwrap();
        let error = executor
            .execute_entry(
                ExecuteEntry {
                    slot: &slot,
                    prepared: &prepared,
                },
                &reader,
            )
            .unwrap_err();
        assert!(matches!(error, ExecutorError::AccountReader(_)));
        assert!(error.to_string().contains(&payer.pubkey().to_string()));
    }

    #[test]
    fn simd83_exactly_gates_intra_entry_self_conflicts() {
        let blockhash = Hash::new_from_array([23; 32]);
        let payer = keypair_from_seed(&[10; 32]).unwrap();
        let transactions = [11u8, 12u8].map(|recipient| {
            VersionedTransaction::from(Transaction::new(
                &[&payer],
                Message::new(
                    &[system_instruction::transfer(
                        &payer.pubkey(),
                        &Pubkey::new_from_array([recipient; 32]),
                        1,
                    )],
                    Some(&payer.pubkey()),
                ),
                blockhash,
            ))
        });
        let reader = MemoryReader {
            accounts: BTreeMap::new(),
            fail_on: None,
        };

        let (executor, slot) = configured_executor(blockhash);
        assert!(matches!(
            executor.prepare_entry(
                PrepareEntry {
                    slot: &slot,
                    transactions: &transactions,
                },
                &reader,
            ),
            Err(ExecutorError::Executor(SvmError::SelfConflict { pubkey }))
                if pubkey == payer.pubkey()
        ));

        let stakes = Arc::new(
            EpochStakeContext::new(
                1,
                vec![EpochStakeRecord {
                    vote_pubkey: Pubkey::new_unique(),
                    stake: 1,
                    authorized_voter: Pubkey::new_unique(),
                }],
            )
            .unwrap(),
        );
        let epoch = EpochExecutionConfig::new(
            0,
            stakes,
            [bm_replay::ports::FeatureActivation {
                feature_id: relax_intrabatch_account_locks::id(),
                activated_at: 0,
            }],
            solana_rent::Rent::default(),
        )
        .unwrap();
        let executor = SvmExecutor::new();
        executor.configure_epoch(&epoch).unwrap();
        executor.begin_slot_transition(&slot).unwrap();
        executor.install_child();
        executor
            .prepare_entry(
                PrepareEntry {
                    slot: &slot,
                    transactions: &transactions,
                },
                &reader,
            )
            .expect("SIMD-83 permits ordered same-entry account reuse");
    }
}
