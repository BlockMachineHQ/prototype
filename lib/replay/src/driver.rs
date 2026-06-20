use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use agave_feature_set::{FeatureSet, raise_cpi_nesting_limit_to_8};
use agave_syscalls::{
    create_program_runtime_environment_v1, create_program_runtime_environment_v2,
};
use solana_builtins::BUILTINS;
use solana_clock::{Clock, Slot, UnixTimestamp};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_compute_budget_instruction::compute_budget_instruction_details::ComputeBudgetInstructionDetails;
use solana_epoch_schedule::EpochSchedule;
use solana_fee::{FeeFeatures, calculate_fee_details};
use solana_fee_structure::FeeBudgetLimits;
use solana_hash::Hash;
use solana_program_runtime::loaded_programs::{
    BlockRelation, ForkGraph, ProgramCacheEntry, ProgramRuntimeEnvironments,
};
use solana_pubkey::Pubkey;
use solana_sdk_ids::{incinerator, sysvar};
use solana_slot_hashes::SlotHashes;
use solana_slot_history::SlotHistory;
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
use solana_vote::vote_account::VoteAccount;

use crate::bankhash::{self, AccountsLtHash};
use crate::callback::StoreCallback;
use crate::features;
use crate::fees::{self, FeeCollector};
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
/// How many recent slots of the parent-hash chain to retain. Cluster-skipped
/// slots have no bank, so an actual parent is always a few slots back at most;
/// 512 matches the SlotHashes ring and comfortably bounds the map.
const CHAIN_RETAIN: Slot = 512;

/// Manifest-derived inputs that enable bit-identical bank-hash tracking. When
/// `None` (no snapshot archive present to parse), the driver still replays —
/// it just skips the lattice accumulator, fee distribution, and bank-hash
/// computation, behaving like the pre-retrofit driver.
pub struct BankHashSeed {
    pub snapshot_slot: Slot,
    /// Frozen accounts lattice hash from the manifest — the accumulator seed.
    pub accounts_lt_hash: [u16; 1024],
    /// The snapshot bank's own hash; seeds the parent-hash chain and the
    /// startup self-check.
    pub bank_hash: Hash,
    /// Snapshot bank's parent hash / per-slot signature count / final
    /// blockhash — only used by the startup self-check (recompute the
    /// snapshot's own bank hash from the seed and confirm it matches).
    pub parent_hash: Hash,
    pub signature_count: u64,
    pub last_blockhash: Hash,
    /// `ns_per_slot` from the manifest's bank timing (the stake-weighted
    /// timestamp's slot duration).
    pub ns_per_slot: u128,
    /// Frozen per-epoch vote stake weighting for the current epoch, keyed by
    /// vote pubkey. The unit payload mirrors agave's `(stake, VoteAccount)` map
    /// shape; only the stake matters to `calculate_stake_weighted_timestamp`.
    pub epoch_stakes: HashMap<Pubkey, (u64, ())>,
    /// Slot → leader identity pubkey (the fee-deposit recipient).
    pub leaders: Arc<HashMap<Slot, Pubkey>>,
}

/// Per-epoch + running state for bit-identical bank-hash tracking, present only
/// when a `BankHashSeed` was supplied.
struct BankHashState {
    /// Cumulative accounts lattice hash, mixed incrementally each slot.
    accumulator: AccountsLtHash,
    /// slot → bank hash (the verified-or-computed chain). Seeded with the
    /// snapshot slot's manifest hash; each finalized slot inserts its own.
    bank_hashes: HashMap<Slot, Hash>,
    epoch_stakes: HashMap<Pubkey, (u64, ())>,
    leaders: Arc<HashMap<Slot, Pubkey>>,
    // --- reset every slot in `prepare_slot` ---
    fee_collector: FeeCollector,
    signature_count: u64,
    /// Pubkeys written during the current slot — used to decide whether the
    /// incinerator was credited (and must be zeroed at freeze).
    touched: HashSet<Pubkey>,
}

pub struct ReplayDriver {
    pub store: Arc<OverlayStore>,
    /// Behind a Mutex because the processor's internal (slot, epoch) is private
    /// and only advanceable by replacing the whole processor via `new_from`
    /// (see `prepare_slot`), which needs `&self` interior mutability. The replay
    /// feed is single-threaded, so there is no contention.
    pub processor: Mutex<TransactionBatchProcessor<SingleForkGraph>>,
    pub fork_graph: SvmArc<SvmRwLock<SingleForkGraph>>,
    /// Real cluster feature set at the snapshot epoch (NOT `all_enabled`), used
    /// for per-tx fee/compute-budget derivation. Constant intra-epoch.
    feature_set: FeatureSet,
    /// SVM-side view of the same features, for the execution environment.
    svm_feature_set: SVMFeatureSet,
    epoch_schedule: EpochSchedule,
    /// Frozen total active stake for the snapshot's epoch (the manifest's
    /// `versioned_epoch_stakes` total). Feeds `TransactionProcessingEnvironment`
    /// so the `sol_get_epoch_stake` syscall sees a real value, not 0.
    epoch_total_stake: u64,
    rent: solana_rent::Rent,
    slot: AtomicU64,
    /// Running per-slot sysvars (Clock, SlotHashes, SlotHistory). Behind a Mutex
    /// only for interior mutability under `&self`; the feed is single-threaded.
    sysvars: Mutex<SlotSysvars>,
    /// Bank-hash machinery; `None` when no manifest seed was available.
    bankhash: Mutex<Option<BankHashState>>,
    /// Parent's blockhash, used as the SlotHashes placeholder ONLY when bank-hash
    /// tracking is disabled (no real parent-hash chain to draw from).
    last_block: Mutex<Option<(Slot, Hash)>>,
}

impl ReplayDriver {
    pub fn new(
        store: Arc<OverlayStore>,
        clock: Clock,
        epoch_schedule: EpochSchedule,
        epoch_total_stake: u64,
        seed: Option<BankHashSeed>,
    ) -> Self {
        let slot = clock.slot;
        let epoch = clock.epoch;

        // Real features active at the snapshot epoch — `all_enabled` would
        // activate not-yet-live features and diverge execution from the cluster.
        let feature_set = features::active_feature_set(&store, slot);
        let svm_feature_set = feature_set.runtime_features();

        let compute_budget = ComputeBudget::new_with_defaults(
            svm_feature_set.raise_cpi_nesting_limit_to_8,
            svm_feature_set.increase_cpi_account_info_limit,
        );
        let svm_budget = compute_budget.to_budget();

        let environments = ProgramRuntimeEnvironments {
            program_runtime_v1: SvmArc::new(
                create_program_runtime_environment_v1(&svm_feature_set, &svm_budget, false, false)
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

        register_builtins(&processor, &svm_feature_set);

        let ns_per_slot = seed
            .as_ref()
            .map(|s| s.ns_per_slot)
            // 400ms default if no manifest; only used for the (disabled) timestamp.
            .unwrap_or(400_000_000);
        let sysvars = SlotSysvars::new(
            clock,
            read_sysvar_account(&store, &sysvar::clock::id()),
            read_sysvar::<SlotHashes>(&store, &sysvar::slot_hashes::id()),
            read_sysvar_account(&store, &sysvar::slot_hashes::id()),
            read_sysvar::<SlotHistory>(&store, &sysvar::slot_history::id()),
            read_sysvar_account(&store, &sysvar::slot_history::id()),
            read_sysvar_account(&store, &sysvar::recent_blockhashes::id()),
            epoch_schedule.clone(),
            ns_per_slot,
        );

        let bankhash = seed.map(|seed| {
            let accumulator = AccountsLtHash::from_seed(seed.accounts_lt_hash);
            self_check(&accumulator, &seed);
            let mut bank_hashes = HashMap::new();
            bank_hashes.insert(seed.snapshot_slot, seed.bank_hash);
            BankHashState {
                accumulator,
                bank_hashes,
                epoch_stakes: seed.epoch_stakes,
                leaders: seed.leaders,
                fee_collector: FeeCollector::default(),
                signature_count: 0,
                touched: HashSet::new(),
            }
        });

        Self {
            store,
            processor: Mutex::new(processor),
            fork_graph,
            feature_set,
            svm_feature_set,
            epoch_schedule,
            epoch_total_stake,
            rent: solana_rent::Rent::default(),
            slot: AtomicU64::new(slot),
            sysvars: Mutex::new(sysvars),
            bankhash: Mutex::new(bankhash),
            last_block: Mutex::new(None),
        }
    }

    pub fn current_slot(&self) -> Slot {
        self.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.slot.store(slot, Ordering::Relaxed);
    }

    /// The snapshot slot's manifest bank hash (if bank-hash tracking is on), so
    /// the feed can seed its oracle and cross-check the manifest hash against
    /// cluster votes for the snapshot slot.
    pub fn snapshot_bank_hash(&self) -> Option<(Slot, Hash)> {
        let guard = lock_recover(&self.bankhash);
        let bh = guard.as_ref()?;
        // The chain currently holds exactly the snapshot slot at construction.
        bh.bank_hashes.iter().min_by_key(|(s, _)| **s).map(|(s, h)| (*s, *h))
    }

    /// Frozen `(vote_pubkey → delegated_stake)` + total active stake for the
    /// snapshot epoch, feeding the oracle's stake-weighted DUPLICATE_THRESHOLD
    /// check. `None` when bank-hash tracking is disabled (no manifest seed) —
    /// then there are no computed hashes to reconcile against anyway. The total
    /// is the manifest's frozen `epoch_total_stake`, the same denominator agave
    /// uses for duplicate confirmation.
    pub fn epoch_stake_weights(&self) -> Option<(HashMap<Pubkey, u64>, u64)> {
        let guard = lock_recover(&self.bankhash);
        let bh = guard.as_ref()?;
        let weights = bh
            .epoch_stakes
            .iter()
            .map(|(vote_pubkey, (stake, _))| (*vote_pubkey, *stake))
            .collect();
        Some((weights, self.epoch_total_stake))
    }

    /// Synthesize the per-slot sysvars for `slot`, mix them into the lattice,
    /// advance the SVM processor to this slot, and refresh the sysvar cache —
    /// BEFORE the slot's transactions execute (mirrors agave's
    /// `prepare_for_block_execution` / sysvar updates in `new_from_parent`).
    pub fn prepare_slot(&self, slot: Slot, parent_slot: Slot) -> Result<(), OverlayError> {
        let writes = self.advance_sysvars(slot, parent_slot);
        self.apply_writes(slot, writes)?;

        // Advance the SVM processor's internal (slot, epoch) to this slot. The
        // processor's slot is private and set once at construction, so the only
        // way to move it forward (keeping the shared program cache via Arc) is to
        // rebuild via `new_from`. Without this the bpf-loader deploy/upgrade
        // path's `assert_eq!(clock.slot, program_cache_for_tx_batch.slot())`
        // panics, and the program cache's effective-slot gating stays frozen.
        let epoch = self.epoch_schedule.get_epoch(slot);
        {
            let mut guard = self.processor.lock().unwrap();
            let advanced = guard.new_from(slot, epoch);
            *guard = advanced;
        }
        self.refresh_sysvar_cache();
        Ok(())
    }

    /// Build the bank-construction sysvar writes (SlotHashes + Clock), resetting
    /// the per-slot bank-hash counters in the process.
    fn advance_sysvars(&self, slot: Slot, parent_slot: Slot) -> Vec<(Pubkey, solana_account::AccountSharedData)> {
        let slots_per_epoch = self.epoch_schedule.slots_per_epoch;
        let mut bh_guard = lock_recover(&self.bankhash);
        let mut sysvars = self.sysvars.lock().unwrap();
        match bh_guard.as_mut() {
            Some(bh) => {
                bh.fee_collector.reset();
                bh.signature_count = 0;
                bh.touched.clear();
                let parent_hash = match bh.bank_hashes.get(&parent_slot) {
                    Some(hash) => *hash,
                    None => {
                        tracing::warn!(
                            slot,
                            parent_slot,
                            "parent bank hash absent from chain (skipped slot?); bank hash will diverge from here"
                        );
                        Hash::default()
                    }
                };
                let recent =
                    gather_recent_timestamps(&self.store, &bh.epoch_stakes, slot, slots_per_epoch);
                sysvars.advance(
                    slot,
                    parent_slot,
                    parent_hash,
                    &recent,
                    &bh.epoch_stakes,
                    &self.rent,
                )
            }
            None => {
                let parent_hash = match *self.last_block.lock().unwrap() {
                    Some((recorded, hash)) if recorded == parent_slot => hash,
                    _ => Hash::default(),
                };
                let empty_recent: HashMap<Pubkey, (Slot, UnixTimestamp)> = HashMap::new();
                let empty_stakes: HashMap<Pubkey, (u64, ())> = HashMap::new();
                sysvars.advance(
                    slot,
                    parent_slot,
                    parent_hash,
                    &empty_recent,
                    &empty_stakes,
                    &self.rent,
                )
            }
        }
    }

    /// Record a replayed slot's blockhash; only consulted as the SlotHashes
    /// placeholder when bank-hash tracking is disabled.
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
                enable_log_recording: false,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            ..Default::default()
        };

        // Real per-tx fee + compute-budget limits, so the payer is debited the
        // exact fee a validator charges (base signature fee + ceil priority fee)
        // and the loaded-accounts/CU budget gates execution identically. A
        // malformed compute-budget instruction set yields Err, dropping the tx
        // (not processed) exactly as agave's check does.
        let check_results: Vec<TransactionCheckResult> =
            txs.iter().map(|tx| self.check_result(tx)).collect();

        let output = {
            let processor = self.processor.lock().unwrap();
            let environment = TransactionProcessingEnvironment {
                blockhash,
                blockhash_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
                epoch_total_stake: self.epoch_total_stake,
                feature_set: self.svm_feature_set,
                program_runtime_environments_for_execution: processor.environments.clone(),
                program_runtime_environments_for_deployment: processor.environments.clone(),
                rent: self.rent.clone(),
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

    /// Per-tx fee + compute-budget limits, byte-exact to agave's
    /// `check_age_and_compute_budget_limits`.
    fn check_result(&self, tx: &SanitizedTransaction) -> TransactionCheckResult {
        let limits = ComputeBudgetInstructionDetails::try_from(tx.program_instructions_iter())
            .and_then(|details| {
                details.sanitize_and_convert_to_compute_budget_limits(&self.feature_set)
            })?;
        let fee_budget = FeeBudgetLimits::from(limits);
        let fee_details = calculate_fee_details(
            tx,
            false,
            LAMPORTS_PER_SIGNATURE,
            fee_budget.prioritization_fee,
            FeeFeatures::from(&self.feature_set),
        );
        let raise_cpi_limit = self.feature_set.is_active(&raise_cpi_nesting_limit_to_8::id());
        let budget_and_limits = limits.get_compute_budget_and_limits(
            fee_budget.loaded_accounts_data_size_limit,
            fee_details,
            raise_cpi_limit,
        );
        Ok(CheckedTransactionDetails::new(None, budget_and_limits))
    }

    fn commit_results(
        &self,
        slot: Slot,
        txs: &[SanitizedTransaction],
        output: &LoadAndExecuteSanitizedTransactionsOutput,
    ) -> Result<(), OverlayError> {
        // Accumulate the slot's signature count + collected fees over PROCESSED
        // transactions (agave keys this on `Ok` results — executed plus
        // fees-only, both fee-paying). signature_count uses only transaction
        // signatures (precompile sigs excluded), matching `hash_internal_state`.
        {
            let mut guard = lock_recover(&self.bankhash);
            if let Some(bh) = guard.as_mut() {
                for (tx, result) in txs.iter().zip(output.processing_results.iter()) {
                    if let Ok(processed) = result {
                        bh.signature_count = bh
                            .signature_count
                            .saturating_add(tx.num_transaction_signatures());
                        bh.fee_collector.accumulate(&processed.fee_details());
                    }
                }
            }
        }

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

        self.apply_writes(slot, writes.into_iter().collect())
    }

    /// Distribute the slot's fees, run the incinerator, mark the slot in
    /// SlotHistory, then compute + chain the bank hash. Returns the computed
    /// hash (the feed compares it against the vote oracle), or `None` when
    /// bank-hash tracking is disabled.
    pub fn finalize_slot(
        &self,
        slot: Slot,
        parent_slot: Slot,
        last_blockhash: Hash,
    ) -> Result<Option<Hash>, OverlayError> {
        // Snapshot the per-slot state we need (release the lock before overlay
        // reads / apply_writes, which re-acquires it).
        let (deposit, leader, signature_count, incinerator_touched, parent_hash) = {
            let guard = lock_recover(&self.bankhash);
            let Some(bh) = guard.as_ref() else {
                return Ok(None);
            };
            let (deposit, _burn) = bh.fee_collector.deposit_and_burn();
            (
                deposit,
                bh.leaders.get(&slot).copied(),
                bh.signature_count,
                bh.touched.contains(&incinerator::id()),
                bh.bank_hashes.get(&parent_slot).copied().unwrap_or_default(),
            )
        };

        let mut writes = Vec::new();
        // Leader fee credit (burned if no leader, non-system owner, or the
        // credit would leave the account rent-paying).
        if let (true, Some(leader)) = (deposit > 0, leader) {
            let account = self
                .store
                .get(&leader)?
                .map(|overlay| overlay.account)
                .unwrap_or_default();
            if let Some(updated) = fees::deposit_to_leader(&account, deposit, &self.rent) {
                writes.push((leader, updated));
            }
        }
        // Incinerator: if credited this slot, its balance is burned to zero.
        if incinerator_touched {
            writes.push((incinerator::id(), fees::incinerated()));
        }
        // SlotHistory marks the current slot present and RecentBlockhashes
        // registers this slot's blockhash (agave does both in freeze / at the
        // block boundary); the driver mixes both into the lattice below.
        writes.extend(
            self.sysvars
                .lock()
                .unwrap()
                .finalize(slot, last_blockhash, &self.rent),
        );

        self.apply_writes(slot, writes)?;

        // The lattice now reflects the frozen account state; assemble the hash.
        let mut guard = lock_recover(&self.bankhash);
        let bh = guard.as_mut().expect("bank-hash state present");
        let bank_hash =
            bankhash::bank_hash(&parent_hash, signature_count, &last_blockhash, &bh.accumulator);
        bh.bank_hashes.insert(slot, bank_hash);
        bh.bank_hashes
            .retain(|chained, _| *chained + CHAIN_RETAIN >= slot);
        Ok(Some(bank_hash))
    }

    /// The single chokepoint for staged account writes: read each account's
    /// pre-write state from the overlay, mix the change into the lattice
    /// (`mix_out(old); mix_in(new)`), record it as touched, then stage. Reading
    /// old-from-overlay BEFORE staging telescopes correctly — repeated writes to
    /// the same account in a slot net to mix_out(parent_state) + mix_in(final),
    /// matching agave's per-slot delta (old = parent value, new = slot-final).
    fn apply_writes(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, solana_account::AccountSharedData)>,
    ) -> Result<(), OverlayError> {
        if writes.is_empty() {
            return Ok(());
        }
        {
            let mut guard = lock_recover(&self.bankhash);
            if let Some(bh) = guard.as_mut() {
                for (pubkey, new) in &writes {
                    let old = self.store.get(pubkey)?.map(|overlay| overlay.account);
                    bh.accumulator.apply(pubkey, old.as_ref(), Some(new));
                    bh.touched.insert(*pubkey);
                }
            }
        }
        self.store.stage_commit(slot, writes, Vec::new())
    }
}

/// Recompute the snapshot bank's OWN hash from the manifest seed and confirm it
/// matches the manifest's recorded `bank_hash`. A MATCH proves the bank-hash
/// formula, the per-account lattice preimage, and the seed parsing are all
/// byte-exact against known-good cluster data — independent of replay fidelity.
fn self_check(accumulator: &AccountsLtHash, seed: &BankHashSeed) {
    let recomputed = bankhash::bank_hash(
        &seed.parent_hash,
        seed.signature_count,
        &seed.last_blockhash,
        accumulator,
    );
    if recomputed == seed.bank_hash {
        tracing::info!(
            slot = seed.snapshot_slot,
            bank_hash = %seed.bank_hash,
            "bank-hash self-check PASSED (formula + lattice seed verified against manifest)"
        );
    } else {
        tracing::error!(
            slot = seed.snapshot_slot,
            recomputed = %recomputed,
            manifest = %seed.bank_hash,
            "bank-hash self-check FAILED — formula/seed wrong; computed hashes will not match cluster"
        );
    }
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic mid-slot (caught by the feed's catch_unwind) can poison this lock;
    // the protected state is still structurally valid, so recover rather than
    // cascade a second panic that would kill the feed thread.
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Collect each staked vote account's live `(last_voted_slot, timestamp)` for
/// the stake-weighted Clock estimate. Iterating the frozen staked set (rather
/// than every live vote account) is byte-identical to agave: an unstaked vote
/// account contributes zero weight and cannot move the stake-weighted median.
fn gather_recent_timestamps(
    store: &OverlayStore,
    epoch_stakes: &HashMap<Pubkey, (u64, ())>,
    slot: Slot,
    slots_per_epoch: u64,
) -> HashMap<Pubkey, (Slot, UnixTimestamp)> {
    let mut recent = HashMap::with_capacity(epoch_stakes.len());
    for vote_pubkey in epoch_stakes.keys() {
        let Ok(Some(overlay)) = store.get(vote_pubkey) else {
            continue;
        };
        let Ok(vote_account) = VoteAccount::try_from(overlay.account) else {
            continue;
        };
        let last = vote_account.vote_state_view().last_timestamp();
        let Some(slot_delta) = slot.checked_sub(last.slot) else {
            continue;
        };
        if slot_delta <= slots_per_epoch {
            recent.insert(*vote_pubkey, (last.slot, last.timestamp));
        }
    }
    recent
}

/// Read a sysvar account from the store as a template. Clock is guaranteed to
/// exist (the binary asserts it before constructing the driver); a missing
/// account falls back to a default.
fn read_sysvar_account(store: &OverlayStore, id: &Pubkey) -> solana_account::AccountSharedData {
    store
        .get(id)
        .ok()
        .flatten()
        .map(|overlay| overlay.account)
        .unwrap_or_default()
}

/// Deserialize a sysvar value from its snapshot account (default if absent).
/// agave's stored sysvars are zero-padded past the live bytes, so this mirrors
/// agave's own `from_account` (plain bincode, trailing bytes ignored).
fn read_sysvar<T: serde::de::DeserializeOwned + Default>(
    store: &OverlayStore,
    id: &Pubkey,
) -> T {
    use solana_account::ReadableAccount;
    store
        .get(id)
        .ok()
        .flatten()
        .and_then(|overlay| bincode::deserialize::<T>(overlay.account.data()).ok())
        .unwrap_or_default()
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
