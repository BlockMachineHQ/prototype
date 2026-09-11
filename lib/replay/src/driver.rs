use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Instant;

use ::metrics::counter;
use agave_feature_set::{
    FeatureSet, limit_instruction_accounts, raise_block_limits_to_100m,
    raise_cpi_nesting_limit_to_8,
};
use agave_reserved_account_keys::ReservedAccountKeys;
use bm_shred::{CompletedSlotVersion, EpochStakeCatalog, EpochStakeContext};
use rayon::prelude::*;
use solana_account::{AccountSharedData, ReadableAccount, WritableAccount, accounts_equal};
use solana_accounts_db::account_locks::validate_account_locks;
use solana_builtins::BUILTINS;
use solana_clock::{Clock, Epoch, MAX_PROCESSING_AGE, Slot, UnixTimestamp};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_cost_model::cost_model::CostModel;
use solana_cost_model::cost_tracker::{CostTracker, CostTrackerError};
use solana_epoch_rewards::EpochRewards;
use solana_epoch_schedule::EpochSchedule;
use solana_fee::{FeeFeatures, calculate_fee_details};
use solana_fee_structure::FeeDetails;
use solana_hard_forks::HardForks;
use solana_hash::Hash;
use solana_instruction::error::InstructionError;
use solana_last_restart_slot::LastRestartSlot;
use solana_lattice_hash::lt_hash::LtHash;
use solana_leader_schedule::SlotLeader;
use solana_loader_v3_interface::state::UpgradeableLoaderState;
use solana_nonce::state::DurableNonce;
use solana_nonce_account::verify_nonce_account;
use solana_program_runtime::deploy::deploy_program;
use solana_program_runtime::execution_budget::{
    SVMTransactionExecutionAndFeeBudgetLimits, SVMTransactionExecutionBudget,
};
use solana_program_runtime::invoke_context::{EnvironmentConfig, InvokeContext};
use solana_program_runtime::loaded_programs::{
    BlockRelation, ForkGraph, ProgramCacheForTxBatch, ProgramRuntimeEnvironment,
    ProgramRuntimeEnvironments,
};
use solana_program_runtime::program_cache_entry::{
    DELAY_VISIBILITY_SLOT_OFFSET, ProgramCacheEntry,
};
use solana_program_runtime::program_metrics::LoadProgramMetrics;
use solana_program_runtime::sysvar_cache::SysvarCache;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::transaction_meta::TransactionMeta;
use solana_sdk_ids::{incinerator, sysvar};
use solana_slot_hashes::SlotHashes;
pub use solana_slot_history::SlotHistory;
use solana_stake_interface::stake_history::{SIZE as STAKE_HISTORY_SIZE, StakeHistory};
use solana_stake_interface::state::StakeStateV2;
use solana_svm::{
    account_loader::{CheckedTransactionDetails, TransactionCheckResult},
    transaction_processing_result::{ProcessedTransaction, TransactionProcessingResult},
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
use solana_transaction::sanitized::MAX_TX_ACCOUNT_LOCKS;
use solana_transaction_context::transaction::TransactionContext;
use solana_transaction_error::TransactionError;
use solana_vote::vote_account::VoteAccount;
use solana_vote_program::vote_state::VoteStateV4;

use crate::ReplayTransaction;
use crate::alt::StoreAddressLoader;
use crate::bankhash::{self, AccountsLtHash};
use crate::callback::StoreCallback;
use crate::features;
use crate::fees::{self, FeeCollector};
use crate::overlay::{OverlayError, OverlayStore, RetainedCharge};
use crate::rewards::{self, DelegatedVoteState, PointValue, StakeRewardItem};
use crate::slot_params::{SlotParamsArchive, archive_for_snapshot, check_matches_slot_params};
use crate::stakes::{BranchStakesDelta, ReplayStakesCache, ReplayVoteAccounts};
use crate::status_cache::{
    BranchStatusCache, ReexecutionToken, STATUS_CACHE_CHECKPOINT_SECTION, StatusBankId,
};
use crate::sysvars::{MAX_RECENT_BLOCKHASHES, SlotSysvars, parse_recent_blockhashes};

#[path = "cache_admission_metrics.rs"]
mod cache_admission_metrics;
#[path = "compiled_reuse.rs"]
mod compiled_reuse;
use compiled_reuse::{ActiveReuse, Discovery, Residency};

/// Slot-keyed ancestry adapter for the program cache's `ForkGraph` surface.
/// Above the root it walks observed `(slot → parent)` edges; at/below the root
/// it treats slot ordering as committed-chain ancestry. Missing edges can yield
/// `Unknown`; private retained execution enables the strict fault guard.
///
/// The shared graph cannot encode completion-version identity. Conflicting
/// parents poison that slot until root pruning: no observation order selects a
/// winner. Private execution builds a separate graph from the exact retained
/// parent's ancestry, never from this ambiguous completion inventory.
pub struct ForkAncestry {
    /// Highest committed slot; the chain `[0, root]` is linear and exact by
    /// ordering. Advanced (and pruned below) at each durable commit.
    root: Slot,
    /// Observed `slot → parent` edges for slots strictly above `root`.
    parents: HashMap<Slot, Option<Slot>>,
    /// A private cache contains only one exact retained path. Unknown visibility
    /// there is an account/ancestry fault, not permission to retry forever.
    strict: bool,
    #[cfg(test)]
    pub(crate) relationship_test_hook: Option<Arc<dyn Fn(Slot, Slot) + Send + Sync>>,
}

#[cfg(test)]
std::thread_local! {
    // Correlate a graph test hook with an entry, not a nondeterministically
    // assigned handler number. No runtime protocol state is changed.
    pub(crate) static TEST_ENTRY_PAYER: std::cell::Cell<Option<Pubkey>> = const { std::cell::Cell::new(None) };
}

impl ForkAncestry {
    pub fn new(root: Slot) -> Self {
        Self {
            root,
            parents: HashMap::new(),
            strict: false,
            #[cfg(test)]
            relationship_test_hook: None,
        }
    }

    /// Record a parent, or permanently mark the slot ambiguous on conflict.
    /// One optional edge per slot bounds ambiguity storage to the edge inventory.
    /// Edges at/below the root are ignored — the committed chain answers by ordering.
    pub fn insert_edge(&mut self, slot: Slot, parent: Slot) {
        if slot > self.root {
            self.parents
                .entry(slot)
                .and_modify(|known| {
                    if *known != Some(parent) {
                        *known = None;
                    }
                })
                .or_insert(Some(parent));
        }
    }

    /// Advance the committed root and drop the edges it subsumes.
    pub fn set_root(&mut self, root: Slot) {
        self.root = self.root.max(root);
        self.parents.retain(|&slot, _| slot > self.root);
    }

    fn relation(&self, a: Slot, b: Slot) -> BlockRelation {
        if self.parents.get(&a) == Some(&None) || self.parents.get(&b) == Some(&None) {
            return BlockRelation::Unknown;
        }
        if a == b {
            return BlockRelation::Equal;
        }
        let (hi, lo) = if a > b { (a, b) } else { (b, a) };
        // Walk the higher slot's parent chain: it either passes `lo` (lo is
        // an ancestor) or reaches the committed region at a join point `cur`
        // (decide by where `lo` lives relative to that point).
        let mut cur = hi;
        // Every hop consumes a distinct decreasing edge. Inspect the terminal
        // node too; a fixed 512-iteration cap rejected fully known deeper paths.
        for _ in 0..=self.parents.len() {
            if cur == lo {
                return if a == hi {
                    BlockRelation::Descendant
                } else {
                    BlockRelation::Ancestor
                };
            }
            if cur <= self.root {
                if lo <= self.root {
                    // Both resolve into the committed linear chain: `lo` is
                    // an ancestor iff it sits at/below hi's join point —
                    // above it, hi's branch forked off below `lo`.
                    return if lo <= cur {
                        if a == hi {
                            BlockRelation::Descendant
                        } else {
                            BlockRelation::Ancestor
                        }
                    } else {
                        BlockRelation::Unrelated
                    };
                }
                // `lo` is on an unrooted branch. If its own edge is observed,
                // the branches demonstrably diverged; if not, `lo`'s topology
                // is unknown and no claim may be made.
                return if self.parents.contains_key(&lo) {
                    BlockRelation::Unrelated
                } else {
                    BlockRelation::Unknown
                };
            }
            match self.parents.get(&cur) {
                Some(&Some(parent)) if parent < cur => cur = parent,
                _ => return BlockRelation::Unknown,
            }
        }
        BlockRelation::Unknown
    }
}

impl ForkGraph for ForkAncestry {
    /// See [`ForkAncestry`] — the exactness contract replacing the
    /// single-fork pure-ordering answer.
    fn relationship(&self, a: Slot, b: Slot) -> BlockRelation {
        #[cfg(test)]
        if let Some(hook) = &self.relationship_test_hook {
            hook(a, b);
        }
        let relation = self.relation(a, b);
        assert!(
            !self.strict
                || matches!(
                    relation,
                    BlockRelation::Equal | BlockRelation::Ancestor | BlockRelation::Descendant
                ),
            "unprovable private program deployment ancestry: {a} vs {b}: {relation:?}"
        );
        relation
    }
}

/// Ordinary FeeStructure pricing; blockhash/nonce fees come from the governor.
pub const LAMPORTS_PER_SIGNATURE: u64 = 5000;
pub const EPOCH_SOURCE_CHECKPOINT_SECTION: &str = "epoch_artifacts_v1";
const MAX_ALPENGLOW_VOTE_ACCOUNTS: usize = 2_000;
const VAT_TO_BURN_PER_EPOCH: u64 = 1_600_000_000;

/// `Bank::get_account_with_fixed_root` adapter for the core-BPF migration
/// checks: a store I/O error is a process fault (fail loud), never a "missing
/// account" that a warn-and-continue migration could paper over.
struct MigrationStoreReader<'a>(&'a ReplayDriver);

impl crate::core_bpf_migration::AccountReader for MigrationStoreReader<'_> {
    fn read(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        self.0
            .active_view(pubkey, self.0.current_slot())
            .unwrap_or_else(|error| {
                panic!("fatal store error reading {pubkey} during core-BPF migration: {error}")
            })
            .map(|overlay| overlay.account)
    }
}
/// Ledger coordinates for diagnostics, never indices into an SVM result slice.
#[derive(Clone, Copy)]
pub(crate) struct TransactionPosition {
    pub task_id: usize,
    pub entry_index: usize,
    pub transaction_index: usize,
}

/// Checkpoint section carrying the RUNNING inflation curve (the bank value,
/// post boundary transitions — Bank::compute_and_apply_new_feature_activations). A resume
/// restores it from here; a legacy checkpoint without the section is exact on
/// the manifest value, because every binary that wrote such checkpoints
/// refused inflation-transition boundaries outright.
pub const INFLATION_CHECKPOINT_SECTION: &str = "replay_inflation_v1";
/// Phase 5 root-application marker: the checkpoint's applied root. A
/// checkpointed store without it predates root application and is refused
/// on resume.
pub const APPLIED_ROOT_CHECKPOINT_SECTION: &str = "applied_root_v1";
pub const EXECUTED_ROOT_CHECKPOINT_SECTION: &str = "executed_root_v1";
pub const BLOCKHASH_AGES_CHECKPOINT_SECTION: &str = "blockhash_ages_v1";

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub struct ExecutedRoot {
    pub id: StatusBankId,
    pub bank_hash: Hash,
    pub parent_slot: Option<Slot>,
}
/// How many recent slots of the parent-hash chain to retain. Cluster-skipped
/// slots have no bank, so an actual parent is always a few slots back at most;
/// 512 matches the SlotHashes ring and comfortably bounds the map.
const CHAIN_RETAIN: Slot = 512;

/// Manifest-derived inputs that enable bit-identical bank-hash tracking.
pub struct BankHashSeed {
    pub fee_governor: crate::fee_governor::FeeGovernorState,
    pub snapshot_slot: Slot,
    /// Frozen accounts lattice hash from the manifest — the accumulator seed.
    pub accounts_lt_hash: [u16; 1024],
    /// The snapshot bank's own hash; seeds the parent-hash chain and the
    /// startup self-check.
    pub bank_hash: Hash,
    /// Snapshot bank's parent hash / per-slot signature count / final
    /// blockhash — used by the startup self-check. The signature count also
    /// drives the first child bank's fee governor.
    pub parent_hash: Hash,
    pub parent_slot: Slot,
    pub signature_count: u64,
    pub last_blockhash: Hash,
    /// `ns_per_slot` from the manifest's bank timing (the stake-weighted
    /// timestamp's slot duration).
    pub ns_per_slot: u128,
    /// `ticks_per_slot` / `hashes_per_tick` from the manifest's genesis PoH
    /// config — the constants agave's `verify_ticks` checks a block against
    /// (`ledger/src/blockstore_processor.rs:1090`). Constant intra-epoch.
    pub ticks_per_slot: u64,
    pub hashes_per_tick: Option<u64>,
    /// Frozen per-epoch vote stake weighting for the current epoch, keyed by
    /// vote pubkey. The unit payload mirrors agave's `(stake, VoteAccount)` map
    /// shape; only the stake matters to `calculate_stake_weighted_timestamp`.
    pub epoch_stakes: HashMap<Pubkey, (u64, ())>,
    /// Slot → leader identity pubkey (the fee-deposit recipient).
    pub leaders: Arc<HashMap<Slot, SlotLeader>>,
    /// Manifest bank `capitalization` (total lamport supply) at the snapshot
    /// slot — the running-supply seed (fee burn ↓ / reward mint ↑ from here).
    pub capitalization: u64,
    /// Manifest bank `block_height` at the snapshot slot — the running
    /// block-height seed (incremented per produced block).
    pub block_height: u64,
    /// Genesis inflation curve + `slots_per_year` from the manifest — the
    /// epoch-boundary total (`Bank::calculate_epoch_inflation_rewards`) depends on both.
    pub inflation: solana_inflation::Inflation,
    pub slots_per_year: f64,
    /// The real blockhash-validity window from the manifest's `blockhash_queue`
    /// (newest-first, `age <= MAX_PROCESSING_AGE` => 151 hashes). Seeds the
    /// check-stage recency window. The deprecated recent_blockhashes sysvar only
    /// exposes the newest 150, so it is missing the oldest valid (age-150) hash —
    /// which wrongly rejects the handful of txs referencing it on the first
    /// replayed slot. Must come from the queue, not the sysvar.
    pub recent_blockhashes: Vec<Hash>,
    /// Serialized manifest registrations `(slot, count)`, reconstructed into
    /// `HardForks` without losing duplicate registration counts.
    pub hard_forks: Vec<(Slot, usize)>,
}

/// Reconstructs a forward driver from a persisted resume checkpoint. The
/// lattice/chain/window come from the store's checkpoint blobs (written
/// atomically with the accounts at the resume slot); epoch stakes, leaders, and
/// the genesis timing baseline still come from the kept manifest. Effective
/// timing at the resume slot is reconstructed from the feature archive. No
/// `self_check` runs — it validates the manifest snapshot
/// seed, which is irrelevant when seeding from a persisted checkpoint.
pub struct ResumeSeed {
    pub fee_governor: crate::fee_governor::FeeGovernorState,
    /// The durable checkpoint slot (== store `bank_slot`); replay resumes at its
    /// first child.
    pub resume_slot: Slot,
    /// Persisted lattice accumulator (2048 little-endian bytes).
    pub accounts_lt_hash_bytes: Vec<u8>,
    /// Persisted serialized parent-hash chain (`HashMap<Slot, Hash>`).
    pub bank_hashes_bytes: Vec<u8>,
    /// Persisted serialized blockhash-validity window (`VecDeque<Hash>`).
    pub recent_blockhashes_bytes: Vec<u8>,
    /// Genesis slot-time baseline from the retained manifest.
    pub ns_per_slot: u128,
    /// `ticks_per_slot` / `hashes_per_tick` from the manifest's genesis PoH
    /// config.
    pub ticks_per_slot: u64,
    pub hashes_per_tick: Option<u64>,
    /// Frozen per-epoch vote stake weighting, keyed by vote pubkey.
    pub epoch_stakes: HashMap<Pubkey, (u64, ())>,
    /// Slot → leader identity pubkey (the fee-deposit recipient).
    pub leaders: Arc<HashMap<Slot, SlotLeader>>,
    /// Running `capitalization` + `block_height` at the RESUME slot, restored
    /// from the checkpoint's mandatory `running_state` blob.
    pub running_state: (u64, u64),
    /// Genesis inflation curve + `slots_per_year` (kept manifest, epoch-constant).
    pub inflation: solana_inflation::Inflation,
    pub slots_per_year: f64,
    /// Static manifest hard-fork registrations remain authoritative on resume.
    pub hard_forks: Vec<(Slot, usize)>,
}

/// Validate the opaque replay checkpoint blobs before driver construction. The
/// blockhash window is inspected but never normalized, truncated, or reordered;
/// a valid resume restores its actual queue-index ages, including gaps.
pub fn validate_resume_checkpoint_blobs(
    resume_slot: Slot,
    accounts_lt_hash_bytes: &[u8],
    bank_hashes_bytes: &[u8],
    recent_blockhashes_bytes: &[u8],
    block_height: u64,
    recent_blockhashes_sysvar_data: &[u8],
    blockhash_ages: &[u64],
) -> Result<(), String> {
    let expected_lt_hash_bytes = LtHash::NUM_ELEMENTS * 2;
    if accounts_lt_hash_bytes.len() != expected_lt_hash_bytes {
        return Err(format!(
            "lt_hash blob is {} bytes; expected {expected_lt_hash_bytes}",
            accounts_lt_hash_bytes.len()
        ));
    }

    let bank_hashes: HashMap<Slot, Hash> = bincode::deserialize(bank_hashes_bytes)
        .map_err(|error| format!("deserialize bank-hash chain: {error}"))?;
    if !bank_hashes.contains_key(&resume_slot) {
        return Err(format!(
            "bank-hash chain does not contain resume slot {resume_slot}"
        ));
    }

    let recent_blockhashes: VecDeque<Hash> = bincode::deserialize(recent_blockhashes_bytes)
        .map_err(|error| format!("deserialize recent-blockhash window: {error}"))?;
    let max_window_len = MAX_PROCESSING_AGE
        .checked_add(1)
        .ok_or_else(|| "maximum recent-blockhash window length overflow".to_string())?;
    let expected_window_len = blockhash_ages.len();
    if expected_window_len > max_window_len
        || blockhash_ages.first() != Some(&0)
        || blockhash_ages
            .iter()
            .any(|age| *age > MAX_PROCESSING_AGE as u64 || *age > block_height)
        || !blockhash_ages.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err("invalid checkpoint blockhash ages".into());
    }
    if recent_blockhashes.len() != expected_window_len {
        return Err(format!(
            "recent-blockhash window has {} entries; expected {expected_window_len} at block \
             height {block_height}",
            recent_blockhashes.len(),
        ));
    }

    let sysvar_entries = parse_recent_blockhashes(recent_blockhashes_sysvar_data)
        .map_err(|error| format!("parse RecentBlockhashes sysvar: {error}"))?;
    let expected_sysvar_len = expected_window_len.min(MAX_RECENT_BLOCKHASHES);
    if sysvar_entries.len() < expected_sysvar_len {
        return Err(format!(
            "RecentBlockhashes sysvar has {} entries; expected at least {expected_sysvar_len} at block \
             height {block_height}",
            sysvar_entries.len(),
        ));
    }
    for (index, ((sysvar_hash, _fee), checkpoint_hash)) in sysvar_entries
        .iter()
        .zip(recent_blockhashes.iter())
        .enumerate()
    {
        if sysvar_hash != checkpoint_hash {
            return Err(format!(
                "RecentBlockhashes sysvar hash {index} does not match the checkpoint window"
            ));
        }
    }

    Ok(())
}

/// How the driver seeds its bank-hash machinery at construction. A manifest is
/// mandatory — bm is a confirmed-commitment replayer, so there is always a frozen
/// lattice/stake seed to chain from. The manifest variant is boxed because
/// `BankHashSeed` embeds a 2 KiB lattice array.
pub enum DriverSeed {
    /// Pristine extract: seed lattice/chain/window from the snapshot manifest.
    Manifest(Box<BankHashSeed>),
    /// Resume from a persisted checkpoint at the store's forward `bank_slot`.
    Resume(Box<ResumeSeed>),
}

impl DriverSeed {
    fn ns_per_slot(&self) -> u128 {
        match self {
            DriverSeed::Manifest(seed) => seed.ns_per_slot,
            DriverSeed::Resume(resume) => resume.ns_per_slot,
        }
    }

    fn ticks_per_slot(&self) -> u64 {
        match self {
            DriverSeed::Manifest(seed) => seed.ticks_per_slot,
            DriverSeed::Resume(resume) => resume.ticks_per_slot,
        }
    }

    fn hashes_per_tick(&self) -> Option<u64> {
        match self {
            DriverSeed::Manifest(seed) => seed.hashes_per_tick,
            DriverSeed::Resume(resume) => resume.hashes_per_tick,
        }
    }

    /// Running `(capitalization, block_height)` seed. Manifest uses the snapshot
    /// bank's values; resume uses the mandatory checkpoint state.
    fn running_state(&self) -> (u64, u64) {
        match self {
            DriverSeed::Manifest(seed) => (seed.capitalization, seed.block_height),
            DriverSeed::Resume(resume) => resume.running_state,
        }
    }

    fn inflation(&self) -> (solana_inflation::Inflation, f64) {
        match self {
            DriverSeed::Manifest(seed) => (seed.inflation, seed.slots_per_year),
            DriverSeed::Resume(resume) => (resume.inflation, resume.slots_per_year),
        }
    }

    fn hard_forks(&self) -> &[(Slot, usize)] {
        match self {
            DriverSeed::Manifest(seed) => &seed.hard_forks,
            DriverSeed::Resume(resume) => &resume.hard_forks,
        }
    }
}

/// Inherited frozen state. Slot-local fees, costs and hash scratch never inherit.
#[derive(Clone)]
struct FrozenBranchState {
    fee_governor: crate::fee_governor::FeeGovernorState,
    slot: Slot,
    execution: Option<(StatusBankId, Option<Slot>)>,
    completion: Option<CompletedSlotVersion>,
    parent_hash: Option<Hash>,
    oracle_votes: Vec<(Pubkey, Slot, Hash)>,
    blockhash_ages: VecDeque<u64>,
    epoch: Arc<EpochContext>,
    runtime_environment: ProgramRuntimeEnvironment,
    program_cache: Option<Arc<FrozenProgramCache>>,
    upcoming_environment: (Epoch, Option<ProgramRuntimeEnvironment>),
    rewards: rewards::RewardStatus,
    reward_charge: Option<Arc<RetainedCharge>>,
    context_charge: Option<Arc<RetainedCharge>>,
    epoch_stakes: HashMap<Pubkey, (u64, ())>,
    leaders: Arc<HashMap<Slot, SlotLeader>>,
    capitalization: u64,
    block_height: u64,
    recent_blockhashes: VecDeque<Hash>,
    sysvars: SlotSysvars,
    accumulator: AccountsLtHash,
    bank_hashes: HashMap<Slot, Hash>,
    vote_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)>,
}

struct RetainedCompiledProgram {
    entry: SvmArc<ProgramCacheEntry>,
    receipt: Option<solana_svm::program_loader::VerifiedProgramReceipt>,
    _charge: RetainedCharge,
}

/// Exact-bank weak seed. Expiration is an optional cold miss, never a change to
/// accounts or visibility. The explicit strong variant is ONLY a test control.
enum FrozenCompiledSeed {
    Weak(std::sync::Weak<RetainedCompiledProgram>),
    #[cfg(test)]
    Strong(Arc<RetainedCompiledProgram>),
}

impl FrozenCompiledSeed {
    fn upgrade(&self) -> Option<Arc<RetainedCompiledProgram>> {
        match self {
            Self::Weak(program) => program.upgrade(),
            #[cfg(test)]
            Self::Strong(program) => Some(program.clone()),
        }
    }
}

/// Immutable, exact-bank cache seed. Never a shared ProgramCache/fork graph.
struct FrozenProgramCache {
    bank: StatusBankId,
    bank_hash: Hash,
    entries: Vec<(Pubkey, FrozenCompiledSeed)>,
    _charge: RetainedCharge,
}

/// Exact executed bank with sender-free accounts and a historical raw cache pin.
/// Only exact-parent compiled entries seed private caches; pinned account,
/// deployment, environment and delayed-visibility checks still run in the SVM.
pub(crate) struct RetainedExecution {
    pub metadata: CompletedSlotVersion,
    bank: Arc<FrozenBank>,
}

impl std::ops::Deref for RetainedExecution {
    type Target = FrozenBank;
    fn deref(&self) -> &Self::Target {
        &self.bank
    }
}

impl RetainedExecution {
    pub fn frozen_bank(&self) -> Arc<FrozenBank> {
        self.bank.clone()
    }
}

/// An exact frozen bank, including a snapshot bootstrap bank for which no shred
/// completion/version metadata exists. Holding it never retains a flush sender.
pub struct FrozenBank {
    account_identity: std::sync::Weak<crate::observer::FrozenAccountView>,
    driver_id: Arc<()>,
    pub id: StatusBankId,
    pub parent_slot: Option<Slot>,
    pub hash: Hash,
    pub anchor: (Slot, Hash),
    pub accounts: Arc<crate::observer::FrozenAccountView>,
    state: FrozenBranchState,
    stakes: Option<BranchStakesDelta>,
    ancestry: Vec<(Slot, Slot)>,
    _charge: RetainedCharge,
}

struct FrozenSnapshotReader {
    accounts: Arc<crate::observer::FrozenAccountView>,
    _charge: RetainedCharge,
}

impl bm_bridge::BankAccountReader for FrozenSnapshotReader {
    fn get(
        &self,
        pubkey: &[u8; 32],
    ) -> Result<Option<bm_bridge::BridgeAccount>, bm_bridge::AccountReadError> {
        self.accounts
            .get(&Pubkey::new_from_array(*pubkey))
            .map(|account| {
                account.map(|entry| bm_bridge::BridgeAccount {
                    lamports: entry.account.lamports(),
                    owner: entry.account.owner().to_bytes(),
                    executable: entry.account.executable(),
                    rent_epoch: entry.account.rent_epoch(),
                    data: entry.account.data().to_vec(),
                })
            })
            .map_err(|error| bm_bridge::AccountReadError::Store(error.to_string()))
    }
}

impl FrozenBank {
    #[cfg(test)]
    pub(crate) fn compiled_program_for_test(
        &self,
        key: &Pubkey,
    ) -> Option<(SvmArc<ProgramCacheEntry>, RetainedCharge)> {
        let cache = self.state.program_cache.as_ref()?;
        let index = cache
            .entries
            .binary_search_by_key(key, |(key, _)| *key)
            .ok()?;
        let program = cache.entries[index].1.upgrade()?;
        Some((program.entry.clone(), program._charge.clone()))
    }

    pub(crate) fn parent_hash(&self) -> Option<Hash> {
        self.state.parent_hash
    }
    pub(crate) fn oracle_votes(&self) -> &[(Pubkey, Slot, Hash)] {
        &self.state.oracle_votes
    }
    /// Negative fixture only: corrupt the oracle capture without changing the
    /// executed bank identity, parent, accounts or actual vote-root state.
    #[cfg(test)]
    pub(crate) fn inject_oracle_vote_for_test(&mut self, voter: Pubkey, slot: Slot, hash: Hash) {
        self.state.oracle_votes.push((voter, slot, hash));
    }
    pub fn completion(&self) -> Option<CompletedSlotVersion> {
        self.state.completion
    }
    pub fn epoch_stakes(&self, epoch: Epoch) -> Option<Arc<EpochStakeContext>> {
        if epoch == self.state.epoch.bank_stakes.epoch() {
            return Some(self.state.epoch.bank_stakes.clone());
        }
        if epoch == self.state.epoch.svm_stakes.epoch() {
            return Some(self.state.epoch.svm_stakes.clone());
        }
        self.state
            .epoch
            .frozen_epochs
            .get(&epoch)
            .map(|entry| entry.context.clone())
    }
    pub fn executed_root(&self) -> ExecutedRoot {
        ExecutedRoot {
            id: self.id,
            bank_hash: self.hash,
            parent_slot: self.parent_slot,
        }
    }

    pub fn bank_snapshot(&self) -> Result<Arc<bm_bridge::BankSnapshot>, OverlayError> {
        assert_eq!(
            self.id.slot, self.state.slot,
            "snapshot bank identity changed"
        );
        assert_eq!(
            self.state.bank_hashes.get(&self.id.slot),
            Some(&self.hash),
            "snapshot bank hash changed"
        );
        bank_snapshot(
            self.id.slot,
            self.hash,
            self.parent_slot,
            self.state.block_height,
            self.state.capitalization,
            &self.state.recent_blockhashes,
            &self.state.blockhash_ages,
            self.accounts.clone(),
        )
    }

    pub fn slot_history(&self) -> Result<SlotHistory, String> {
        let account = self
            .accounts
            .get(&sysvar::slot_history::id())
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "frozen bank has no SlotHistory".to_string())?;
        bincode::deserialize(account.account.data()).map_err(|e| format!("frozen SlotHistory: {e}"))
    }
}

#[allow(clippy::too_many_arguments)]
fn bank_snapshot(
    slot: Slot,
    hash: Hash,
    parent_slot: Option<Slot>,
    height: u64,
    capitalization: u64,
    hashes: &VecDeque<Hash>,
    ages: &VecDeque<u64>,
    accounts: Arc<crate::observer::FrozenAccountView>,
) -> Result<Arc<bm_bridge::BankSnapshot>, OverlayError> {
    assert_eq!(
        accounts.slot, slot,
        "snapshot account view belongs to another bank"
    );
    assert_eq!(hashes.len(), ages.len(), "bank recency ages missing");
    let blockhashes = hashes
        .iter()
        .zip(ages)
        .map(|(hash, age)| bm_bridge::BankBlockhash {
            hash: hash.to_bytes(),
            last_valid_block_height: height
                .checked_add(MAX_PROCESSING_AGE as u64)
                .and_then(|h| h.checked_sub(*age))
                .expect("blockhash height overflow"),
        })
        .collect();
    let charge = accounts
        .anchor
        .reserve_retained_bytes(1024 + hashes.len() as u64 * 128)?;
    Ok(Arc::new(
        bm_bridge::BankSnapshot::new(
            bm_bridge::BankIdentity {
                slot,
                bank_hash: hash.to_bytes(),
            },
            parent_slot,
            height,
            capitalization,
            blockhashes,
            Arc::new(FrozenSnapshotReader {
                accounts,
                _charge: charge,
            }),
        )
        .expect("validated frozen bank snapshot"),
    ))
}

struct StatusBankLifecycle {
    parent: Option<StatusBankId>,
    frozen_hash: Option<Hash>,
    charges: Vec<RetainedCharge>,
}

struct StatusRuntime {
    cache: BranchStatusCache,
    banks: HashMap<StatusBankId, StatusBankLifecycle>,
    root_charges: BTreeMap<Slot, Vec<RetainedCharge>>,
    bootstrap_roots: HashSet<Slot>,
    shared_charges: Vec<RetainedCharge>,
    roots_since_reprice: usize,
    attempt: Option<BankAttempt>,
}

struct BankAttempt {
    bank: StatusBankId,
    previous_execution: (StatusBankId, Option<Slot>),
    previous_completion: Option<CompletedSlotVersion>,
    previous_parent_hash: Option<Hash>,
    prior_hash: Option<Hash>,
    token: Option<ReexecutionToken>,
    charges: Vec<RetainedCharge>,
    frozen: bool,
}

impl StatusRuntime {
    fn descendants_including(&self, ancestor: StatusBankId) -> HashSet<StatusBankId> {
        let mut banks: Vec<_> = self.banks.iter().collect();
        banks.sort_unstable_by_key(|(id, _)| **id);
        let mut descendants = HashSet::from([ancestor]);
        for (&id, bank) in banks {
            if bank
                .parent
                .is_some_and(|parent| descendants.contains(&parent))
            {
                descendants.insert(id);
            }
        }
        descendants
    }
}

/// Frozen epoch inputs inherited by a bank. The map is copied only at an epoch
/// insertion; account payloads and contexts are shared, never rebuilt from the
/// live catalog when a retained parent executes.
struct BranchEpoch {
    context: Arc<EpochStakeContext>,
    vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    generated_at: Option<Slot>,
    published: AtomicBool,
}

pub(crate) struct SpeculativeOutcome<T> {
    pub outcome: T,
    pub bank: Option<Arc<RetainedExecution>>,
    pub overcost: bool,
}

/// Canonical workspace saved by move where possible, restored before returning
/// even a failed candidate. Epoch inputs and reward plans are immutable and shared;
/// each bank owns its distribution progress and runtime-environment selection.
pub(crate) struct SpeculativeSnapshot {
    state: FrozenBranchState,
    processor: TransactionBatchProcessor<ForkAncestry>,
    fee_collector: FeeCollector,
    signature_count: u64,
    touched: HashSet<Pubkey>,
    slot_initial: HashMap<Pubkey, Option<AccountSharedData>>,
    slot_final: HashMap<Pubkey, AccountSharedData>,
    cost_tracker: CostTracker,
    actual_cost_tracker: CostTracker,
    actual_cost_exceeded: bool,
    vote_timestamp_ns: u64,
    fatal_capture: Option<FatalTxCapture>,
    _program_map_charge: Option<RetainedCharge>,
}

struct BankHashState {
    fee_governor: crate::fee_governor::FeeGovernorState,
    /// Cumulative accounts lattice hash, mixed incrementally each slot.
    accumulator: AccountsLtHash,
    /// slot → bank hash (the verified-or-computed chain). Seeded with the
    /// snapshot slot's manifest hash; each finalized slot inserts its own.
    bank_hashes: HashMap<Slot, Hash>,
    /// Bank-epoch stakes used for timestamp and oracle semantics. This tuple map
    /// is derived from `EpochContext::bank_stakes` for the sysvar API.
    epoch_stakes: HashMap<Pubkey, (u64, ())>,
    leaders: Arc<HashMap<Slot, SlotLeader>>,
    /// Timestamp projection refreshed from the installed live vote cache before
    /// Clock synthesis and at freeze. Owner history can make that cache differ
    /// from final account images; raw descendant votes never feed this projection.
    vote_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)>,
    // --- reset every slot in `prepare_slot` ---
    fee_collector: FeeCollector,
    signature_count: u64,
    /// Pubkeys written during the current slot — used to decide whether the
    /// incinerator was credited (and must be zeroed at freeze).
    touched: HashSet<Pubkey>,
    /// bm's deferred-lattice adaptation for the current slot; pinned Agave uses
    /// async enqueue/finish updates. `slot_initial` is each modified account's
    /// pre-slot ("parent") value, captured first-write-wins; `slot_final` is its
    /// net post-slot value (last-write-wins). At freeze, `mix_slot_delta` folds
    /// the net delta into `accumulator` ONCE per account — vs the old per-write
    /// mix, which re-hashed full account data on every write.
    slot_initial: HashMap<Pubkey, Option<AccountSharedData>>,
    slot_final: HashMap<Pubkey, AccountSharedData>,
}

/// Transaction-sanitization parameters derived once from the real active
/// `FeatureSet`, mirroring agave's replay sanitize call site
/// (`Bank::verify_transaction_with_serialized_message`, runtime/src/bank.rs):
/// the two instruction-limit flags come from their feature gates and the
/// reserved-account-keys set is the bank's *active* set, NOT an empty set.
/// Constant intra-epoch (features only move at epoch boundaries).
pub struct SanitizeParams {
    /// `Bank::get_reserved_account_keys()` — the write-lock-demotion set.
    pub reserved_account_keys: HashSet<Pubkey>,
    /// `limit_instruction_accounts` gate: cap accounts per instruction.
    pub enable_instruction_accounts_limit: bool,
    /// `enable_tx_v1` gate: reject transaction-v1 before activation.
    pub enable_tx_v1: bool,
}

/// The frozen stakes + leader identities for one epoch, produced by an
/// [`EpochSource`] at a boundary. The catalog is authoritative for stake
/// semantics; this shape carries boundary leader wiring alongside the frozen
/// vote stakes.
pub struct EpochStakes {
    pub vote_stakes: HashMap<Pubkey, (u64, ())>,
    pub total_stake: u64,
    pub leaders: HashMap<Slot, SlotLeader>,
}

/// Supplies the per-epoch boundary data the driver needs to cross an epoch and
/// extends shred sigverify so the new epoch's shreds verify.
/// Implemented by the binary (`ManifestEpochSource`): it reads ONLY the frozen
/// `versioned_epoch_stakes` the manifest carries plus generated/restored epoch
/// artifacts derived from replay state. Kept as a trait so `lib/replay` stays
/// free of the manifest + shred-stage wiring.
pub trait EpochSource: Send + Sync {
    /// Frozen stakes + leaders for `epoch`, or `None` when neither manifest nor
    /// generated/restored state can supply it. The driver then declines to
    /// advance and the feed clean-halts.
    fn epoch_stakes(&self, epoch: u64) -> Option<EpochStakes>;
    /// The FROZEN vote accounts (keyed by vote pubkey) for `epoch` — agave's
    /// `EpochStakes(epoch).stakes().vote_accounts()`. Their `commission` field is
    /// the value as of that epoch-stake's computation (the START of epoch-1), which
    /// is exactly the lagged commission `delay_commission_updates` splits rewards
    /// with (`begin_partitioned_rewards`). `None` when the manifest doesn't carry
    /// `epoch`. Returns raw accounts (parsed to `VoteAccount` at the call site) so
    /// this trait stays free of `solana_vote`.
    fn epoch_vote_accounts(&self, epoch: u64) -> Option<HashMap<Pubkey, AccountSharedData>>;
    /// Pure RAM preparation. Must not publish to shared catalogs, sigverify,
    /// files, or checkpoint references. Unsupported sources fail closed.
    fn prepare_epoch(
        &self,
        _epoch: Epoch,
        _vote_accounts: &HashMap<Pubkey, (u64, AccountSharedData)>,
    ) -> Result<(EpochStakes, Arc<EpochStakeContext>), String> {
        Err("epoch source does not support isolated preparation".into())
    }
    /// Root-only publication of frozen epoch inputs. This mutates durable
    /// artifacts, shared stake catalogs and sigverify; never call it from
    /// speculative computation or attempt to roll its side effects back.
    fn publish_epoch(
        &self,
        epoch: Epoch,
        vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    ) -> Result<(), String>;
    /// Small durable references to immutable generated epoch artifacts. The
    /// artifact payloads are fsynced before publication; the final shutdown
    /// checkpoint carries only this compact reference set.
    fn checkpoint_blob(&self) -> Vec<u8>;
    /// Extend the shred-sigverify leader schedule to cover `epoch`, so its shreds
    /// pass sigverify. Called once, AFTER the driver has advanced into `epoch`.
    fn extend_sigverify(&self, epoch: u64);
}

/// Epoch-scoped execution state, replaced atomically at an epoch boundary. Held
/// behind `RwLock<Arc<EpochContext>>` on the driver: readers clone the `Arc`
/// (cheap pointer bump) so concurrent handler-thread executes never contend on a
/// lock, and the boundary swap takes the write lock BETWEEN slots — no execute in
/// flight — exactly the invariant the `processor.new_from` swap already relies on.
/// Intra-epoch this is constant, so behavior is identical to the old frozen
/// fields; the swap itself is the epoch-boundary line's job.
struct EpochContext {
    /// The epoch this context describes (the old `supported_epoch`).
    epoch: u64,
    /// Real cluster feature set active in this epoch (NOT `all_enabled`), used
    /// for per-tx fee/compute-budget derivation + precompile gating in the
    /// callback. `Arc` so the per-slot `StoreCallback` shares it without cloning.
    feature_set: Arc<FeatureSet>,
    /// SVM-side view of the same features, for the execution environment.
    svm_feature_set: SVMFeatureSet,
    /// Sanitize params (reserved keys + instruction-limit flags) from the real
    /// feature set; `Arc` so a slot can borrow it without cloning the key set.
    sanitize: Arc<SanitizeParams>,
    /// Bank epoch E stakes for Clock timestamp weighting and the vote oracle /
    /// fork-choice denominator.
    bank_stakes: Arc<EpochStakeContext>,
    /// Agave `current_epoch_stakes()` for SVM execution: the unconditional
    /// `epoch + 1` read (bank.rs:5277-5284 — "the stakes for the current epoch
    /// are stored at self.epoch_stakes[E + 1]"), NOT
    /// `get_leader_schedule_epoch(slot)`, which only equals E+1 when
    /// `leader_schedule_slot_offset == slots_per_epoch` (mainnet). Both the
    /// callback and `TransactionProcessingEnvironment` must use this same
    /// context.
    svm_stakes: Arc<EpochStakeContext>,
    /// On-chain Rent for this epoch. On mainnet-beta this equals the genesis
    /// default byte-for-byte; it only moves if a rent-changing feature activates
    /// (SIMD-0194/-0437, `features::rent_after_activations`), applied at the
    /// boundary swap with the sysvar account write landing in the boundary
    /// block (`apply_new_feature_activations`).
    rent: solana_rent::Rent,
    /// Inflation curve for this epoch — the manifest/checkpoint-seeded bank
    /// value (post any past transition), the reward multiplicand at a boundary.
    /// Moves only if `pico_inflation`/full-inflation newly activates
    /// (Bank::compute_and_apply_new_feature_activations; bm's `features::inflation_after_activations`); persisted
    /// per checkpoint (`INFLATION_CHECKPOINT_SECTION`) so a resume restores the
    /// running value exactly.
    inflation: solana_inflation::Inflation,
    /// The post-activation VAT-selected vote accounts used for this boundary's
    /// reward calculation. `None` only for the initial snapshot context; every
    /// context installed by `advance_epoch` carries the exact frozen snapshot.
    boundary_vote_accounts: Option<Arc<ReplayVoteAccounts>>,
    /// The same selected snapshot when `update_epoch_stakes` inserted a new
    /// leader-schedule epoch. Agave burns VAT only inside that insertion branch,
    /// so this marker prevents a duplicate burn if an unusual schedule already
    /// had the target context.
    vat_burn_vote_accounts: Option<Arc<ReplayVoteAccounts>>,
    /// SIMD-0232 block-revenue collectors for this epoch, keyed by the
    /// leader's VOTE address — from the frozen epoch-stakes vote accounts
    /// that built THIS epoch's leader schedule (agave
    /// `epoch_stakes.get(&self.epoch)`, fee_distribution.rs:127-137,
    /// explicitly NOT `current_epoch_stakes`). Built lazily on the first fee
    /// deposit with `custom_commission_collector` active (the epoch source is
    /// wired after construction); `None` per vote account = pre-v4 vote state
    /// without a collector → fall back to the leader identity.
    block_revenue_collectors: std::sync::OnceLock<Arc<HashMap<Pubkey, Option<Pubkey>>>>,
    /// Feature-derived activation epoch used by every stake warmup/cooldown
    /// calculation and cache mutation in this epoch.
    new_warmup_cooldown_rate_epoch: Option<Epoch>,
    /// Historical slot-parameter archive for this epoch — the full transition
    /// map from slot 0, rebuilt at every boundary with the post-activation
    /// feature set (pinned `Bank::refresh_slot_params`, runtime/src/bank.rs). Timestamps,
    /// PoH hashes-per-tick, and inflation math look up per slot, so the swap
    /// only matters when a slot-time gate newly activates.
    slot_params: Arc<SlotParamsArchive>,
    frozen_epochs: Arc<BTreeMap<Epoch, Arc<BranchEpoch>>>,
    retention: Mutex<std::sync::Weak<RetainedCharge>>,
    pending_features: Vec<Pubkey>,
    /// Ordered funding steps from the pretransition rent.
    rent_updates: Vec<solana_rent::Rent>,
}

pub struct ReplayDriver {
    pub(crate) timeline: Option<crate::feed::timeline::Control>,
    identity: Arc<()>,
    compiled_discovery: Option<Arc<Discovery>>,
    compiled_residency: Option<Residency>,
    // Not branch state: restoring the canonical branch must not release leases
    // while the private native processor still references recovered payloads.
    active_compiled_reuse: RwLock<Option<ActiveReuse>>,
    #[cfg(test)]
    disable_compiled_discovery: AtomicBool,
    #[cfg(test)]
    legacy_strong_compiled_owners: AtomicBool,
    #[cfg(test)]
    disable_ranked_cache_selection: AtomicBool,
    #[cfg(test)]
    disable_cache_ranking_history: AtomicBool,
    // Opt-in diagnostic policy; all loader fences and lifetime charges are shared
    // with the default selection. Kept atomic for same-input test comparisons.
    experimental_byte_cache_ranking: AtomicBool,
    status: Mutex<Option<StatusRuntime>>,
    pub store: Arc<OverlayStore>,
    /// Behind an `RwLock` so a group of entries can execute concurrently under a
    /// shared read lock (the global program cache is itself an internal
    /// `RwLock`, exactly as agave shares it across `par_iter`). The write lock is
    /// taken only by `prepare_slot`'s `new_from` swap — the processor's internal
    /// (slot, epoch) is private and only advanceable by replacing the whole
    /// processor (keeping the program cache via `Arc`). That swap runs before any
    /// of the slot's entries execute, so it never overlaps a group execute.
    pub processor: RwLock<TransactionBatchProcessor<ForkAncestry>>,
    pub fork_graph: SvmArc<SvmRwLock<ForkAncestry>>,
    /// Epoch-scoped state (features, bank/SVM stake contexts, rent, epoch number),
    /// swapped atomically at an epoch boundary. Readers go through `epoch_ctx()`;
    /// intra-epoch it never changes.
    /// The active slot's private write view (Phase 2 scratch execution):
    /// created by `prepare_slot`, staged by `apply_writes` (SVM + direct
    /// writes), read scratch-first by the load callback and ALT loader, and
    /// frozen into retained bank views in production. `observer_root` writes
    /// the selected root path through `OverlayStore::commit_observer_bank`.
    /// `promote_scratch` remains a legacy canonical/test path, not the live feed
    /// writer. `None` during construction/restore and between replay slots;
    /// only construction/restore may stage directly to the overlay.
    active_scratch: Mutex<Option<Arc<crate::observer::SpeculativeScratch>>>,
    active_parent: Mutex<Option<Arc<crate::observer::FrozenAccountView>>>,
    active_fork_graph: Mutex<Option<SvmArc<SvmRwLock<ForkAncestry>>>>,
    /// Set only from validated payload metadata captured before canonical take.
    canonical_block: Mutex<Option<(CompletedSlotVersion, Hash)>>,
    /// Immutable template payload charge, measured rather than assuming trusted
    /// snapshot accounts have only the usual padded sysvar sizes.
    sysvar_template_bytes: u64,
    /// Set permanently by the first prepare, including speculative replay.
    /// Discard/promotion must never restore the bootstrap direct-write allowance.
    replay_started: AtomicBool,
    /// Serial speculative execution borrows the live stakes cache under sparse
    /// undo and uses a private processor/cache. No canonical publication occurs.
    speculative: AtomicBool,
    /// Highest applied writer-root slot, initialized at the bootstrap/checkpoint
    /// slot. Production `observer_root` commits the selected retained path through
    /// `commit_observer_bank`, then adopts its root. Applied-root selection also
    /// permits the local tower root; it is distinct from served finalized state.
    applied_root: AtomicU64,
    epoch: RwLock<Arc<EpochContext>>,
    /// Shared frozen stake catalog. Construction and every dormant boundary
    /// advance require both the bank epoch and leader-schedule epoch contexts.
    epoch_stake_catalog: EpochStakeCatalog,
    /// Manifest-restored Agave stake cache. `None` keeps fixtures and callers
    /// that do not yet supply a manifest stake seed on the boundary-disabled
    /// path.
    stakes_cache: Option<Arc<ReplayStakesCache>>,
    /// The cache is usable only after the durable post-snapshot delta has been
    /// folded into its manifest seed.
    stakes_cache_ready: AtomicBool,
    stakes_cache_seed_slot: Slot,
    /// Source/coordinator for frozen stakes, generated artifact persistence, and
    /// shred-sigverify schedule publication. Wired before the feed starts;
    /// absence makes boundary preflight fail closed.
    epoch_source: Option<Arc<dyn EpochSource>>,
    epoch_schedule: EpochSchedule,
    /// Static hard-fork registrations restored from the mandatory manifest.
    /// Shared by every-slot LastRestartSlot updates and bank-hash assembly.
    hard_forks: Arc<HardForks>,
    /// Active serial bank workspace. Scoped retained execution installs inherited
    /// state and restores the canonical workspace before returning to the feed.
    branch: BranchLocalState,
    /// Genesis `ticks_per_slot` PoH constant for `verify_ticks` (agave
    /// `blockstore_processor.rs:1090`); constant for the whole run (a genesis
    /// knob, not part of the slot-time reduction tables). `hashes_per_tick`
    /// is per-slot from `EpochContext::slot_params`.
    ticks_per_slot: u64,
    /// Agave preserves a genesis `hashes_per_tick == None` across slot-time
    /// transitions rather than enabling PoH hashing from the transition table.
    hashes_per_tick_enabled: bool,
    /// P0-1 fatal-evidence: the first transaction whose processing failed
    /// fatally (first-wins — the feed halts right after), staged for the
    /// quarantine artifact `capture_fatal_evidence` writes.
    fatal_capture: Mutex<Option<FatalTxCapture>>,
    /// Where `capture_fatal_evidence` writes the quarantine artifact. `None`
    /// until main wires the run directory; capture then no-ops (logged).
    fatal_evidence_dir: Mutex<Option<std::path::PathBuf>>,
}

impl Drop for ReplayDriver {
    fn drop(&mut self) {
        // Defensive teardown for an abandoned/terminal private scope. Exclusive
        // driver ownership implies no handler can still borrow the processor.
        let active = self
            .active_compiled_reuse
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if active.is_some() {
            let private = std::mem::replace(
                self.processor.get_mut().unwrap_or_else(|p| p.into_inner()),
                TransactionBatchProcessor::new_uninitialized(0, 0),
            );
            drop(private);
        }
        drop(active);
    }
}

/// Active bank workspace plus canonical-only account publication state. Execution
/// windows are serial; entry handlers can still run concurrently within a bank.
struct BranchLocalState {
    program_cache: Mutex<Option<Arc<FrozenProgramCache>>>,
    execution: Mutex<Option<(StatusBankId, Option<Slot>)>>,
    completion: Mutex<Option<CompletedSlotVersion>>,
    parent_hash: Mutex<Option<Hash>>,
    oracle_votes: Mutex<Vec<(Pubkey, Slot, Hash)>>,
    blockhash_ages: Mutex<VecDeque<u64>>,
    /// Running total lamport supply — seeded from the manifest/checkpoint and
    /// maintained every slot (fee burn ↓ at freeze; reward mint ↑ at a boundary).
    /// The inflation-reward multiplicand at an epoch boundary, so it must be exact
    /// by the time the first boundary is reached (the vote oracle validates it
    /// there for free). Intra-epoch it feeds nothing bank-hash-affecting.
    capitalization: AtomicU64,
    /// Running block height — incremented once per PRODUCED block (every replayed
    /// slot; cluster-skipped slots never enter the feed). Partitioned epoch-reward
    /// distribution is indexed by block height, so this must be exact.
    block_height: AtomicU64,
    /// Partitioned-epoch-reward machine state (agave `EpochRewardStatus`):
    /// `Inactive` between epochs, `Active` while a boundary's rewards are being
    /// distributed block-by-block. Only the feed thread touches it (Mutex for
    /// interior mutability under `&self`).
    reward_status: Mutex<crate::rewards::RewardStatus>,
    /// The processor's slot view — the current replay frontier.
    slot: AtomicU64,
    /// Running per-slot sysvars (Clock, SlotHashes, SlotHistory). Behind a Mutex
    /// only for interior mutability under `&self`; the feed is single-threaded.
    sysvars: Mutex<SlotSysvars>,
    /// Bank-hash machinery, seeded from the manifest/checkpoint at construction.
    bankhash: Mutex<BankHashState>,
    /// WS1 in-RAM vote-timestamp filter cost, cumulative; swapped to 0 at the
    /// feed's metrics cadence (no hot-path facade emit).
    vote_timestamp_ns: AtomicU64,
    /// Newest-first ring of the last `MAX_PROCESSING_AGE + 1` registered slot
    /// blockhashes — agave's blockhash-queue validity window for the check
    /// stage. The front is the parent slot's blockhash (== agave's
    /// `last_blockhash()` during slot execution), used as the SVM environment
    /// blockhash and the `next_durable_nonce` seed; membership classifies a tx
    /// as normal-vs-durable-nonce. Updated at freeze (mode-independent).
    recent_blockhashes: Mutex<VecDeque<Hash>>,
    /// Unit-test adapter for canonical freeze assertions. Production retains
    /// account deltas only in the budgeted frozen bank views.
    #[cfg(test)]
    slot_write_delta: Mutex<BTreeMap<Slot, Vec<(Pubkey, AccountSharedData)>>>,
    /// Per-slot block-cost admission (agave `Bank::cost_tracker`, reset each
    /// bank): consumes the pinned `solana-cost-model` crate directly — exact
    /// upstream `CostTracker::try_add` semantics with the estimated
    /// `CostModel::calculate_cost` per sanitized transaction. Checked after
    /// the slot executes (agave's replay checks committed costs post-
    /// execution in `blockstore_processor::check_block_cost_limits`).
    cost_tracker: Mutex<CostTracker>,
    /// Actual-executed-cost tracker (agave `get_transaction_costs` +
    /// `check_block_cost_limits`): fed per PROCESSED transaction with real
    /// executed units + loaded data size after SVM execution. An over-limit
    /// result is what kills a block in agave replay; here it sets
    /// `actual_cost_exceeded` for the post-replay taxonomy split
    /// (speculative dead-bank vs canonical evidence).
    actual_cost_tracker: Mutex<CostTracker>,
    /// Set when `actual_cost_tracker.try_add` rejected; read after replay.
    actual_cost_exceeded: AtomicBool,
}

/// Typed block-cost admission rejection (per-slot `CostTracker::try_add`
/// failure): the upstream error class, the offending transaction's
/// signature, and the accumulated block cost at rejection.
#[derive(Debug, Clone)]
pub(crate) struct CostAdmissionRejection {
    pub class: CostTrackerError,
    pub signature: solana_signature::Signature,
    pub block_cost: u64,
}

/// The admission loop: estimated `CostModel::calculate_cost` per sanitized
/// transaction, replay order, first offender aborts (agave
/// `check_block_cost_limits` semantics).
pub(crate) fn admit_transactions<
    Tx: solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
>(
    tracker: &mut CostTracker,
    entry_txs: &[Vec<Tx>],
    feature_set: &FeatureSet,
) -> Result<(), CostAdmissionRejection> {
    for txs in entry_txs {
        for tx in txs {
            let cost = CostModel::calculate_cost(tx, feature_set);
            if let Err(class) = tracker.try_add(&cost) {
                return Err(CostAdmissionRejection {
                    class,
                    signature: tx.signature().to_owned(),
                    block_cost: tracker.block_cost(),
                });
            }
        }
    }
    Ok(())
}

/// The failing-transaction context preserved for the fatal-evidence artifact
/// (P0-1): enough to reconstruct the exact failure offline — the failing slot,
/// entry, signature, error, the raw transaction bytes, and every address
/// lookup table the message references.
#[derive(Clone, Debug)]
pub struct FatalTxCapture {
    pub slot: Slot,
    pub entry_index: usize,
    pub signature: Option<solana_signature::Signature>,
    pub error: String,
    /// Serialized failing `VersionedTransaction` (wincode), hex-encoded in the
    /// artifact.
    pub tx_bytes: Vec<u8>,
    /// Every `MessageAddressTableLookup.account_key` of the failing message.
    pub referenced_tables: Vec<Pubkey>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ApplyWritesProfile {
    pub(crate) ns: u64,
    pub(crate) calls: u64,
    pub(crate) staged_writes: u64,
}

// Transaction blockhash, message hash, first signature, and processed status.
type TransactionStatusUpdate = (Hash, Hash, [u8; 64], Result<(), TransactionError>);

/// What one entry's execution produced, returned by `execute_entry` for the
/// caller to commit in order. It holds no borrow of the driver's shared mutable
/// state (no bank-hash accumulator, no overlay staging), so a group of mutually
/// non-conflicting entries can be produced concurrently and committed afterwards
/// — the structural basis for multicore replay.
pub(crate) struct EntryExec {
    oracle_votes: Vec<(Pubkey, Slot, Hash)>,
    status_bank: Option<StatusBankId>,
    status_updates: Vec<TransactionStatusUpdate>,
    /// Net writable-account post-states (success) / rollback accounts (failure),
    /// deduped per pubkey in entry order (last writable tx wins, matching the
    /// previous `commit_results` collection).
    writes: Vec<(Pubkey, solana_account::AccountSharedData)>,
    /// D1: the pre-slot ("parent") value of every writable account this entry
    /// loaded, captured first-seen-wins by `StoreCallback::inspect_account`
    /// during loading (`None` == did not exist). A superset of `writes` (every
    /// writable loaded account, incl. failed-tx rollback accounts), so the
    /// commit's lattice pre-slot capture reads it directly instead of issuing a
    /// separate parent `store.get`.
    initial_states: HashMap<Pubkey, Option<solana_account::AccountSharedData>>,
    /// Sum of transaction signatures over PROCESSED txs (folded into the bank
    /// hash's signature count).
    signature_count: u64,
    /// Summed fee details over PROCESSED txs (leader credit + burn at freeze).
    fee: FeeDetails,
    /// Transaction indices whose SVM result was `Executed` AND successful.
    /// The feed uses exactly these to forward vote transactions to the bank-hash
    /// oracle (Agave `bank_utils::find_and_send_votes`: failed/fees-only votes
    /// never count toward cluster truth).
    pub(crate) successful_tx_indices: Vec<usize>,
    /// Agave `Bank::update_stakes_cache` input in transaction/account order:
    /// every message account loaded by a successful executed transaction.
    /// Failed executions and fees-only results contribute no entries.
    stake_cache_updates: Vec<(Pubkey, AccountSharedData)>,
    /// Successful program-management results, in transaction order. The SVM
    /// updates only its batch-local cache; Bank commit must merge these too.
    program_updates: Vec<HashMap<Pubkey, SvmArc<ProgramCacheEntry>>>,
    pub(crate) check_ns: u64,
    pub(crate) svm_ns: u64,
    /// Phase 0: nanoseconds of `svm_ns` spent in the store load path (the SVM
    /// callback's `OverlayStore::get`), and the number of such loads. Lets the
    /// feed derive the load fraction of execute time (W2 read-cache sizing).
    pub(crate) load_ns: u64,
    pub(crate) load_count: u64,
    pub(crate) collect_ns: u64,
}

/// Per-slot execution constants, computed once and shared (by reference) across
/// a group's parallel `execute_entry` calls. Hoisting these out of the per-entry
/// path removes a `recent_blockhashes` mutex lock + 151-entry `HashSet` clone
/// from every entry on every core — pure contention/work the slot doesn't vary.
pub(crate) struct SlotExecEnv {
    /// The PARENT slot's blockhash (agave's `bank.last_blockhash()` during slot
    /// execution); held constant for the whole slot.
    exec_blockhash: Hash,
    blockhash_fee: u64,
    /// The blockhash-queue validity window, used to classify a tx as
    /// normal-vs-durable-nonce.
    recent_set: HashSet<Hash>,
    /// `DurableNonce::from_blockhash(exec_blockhash)`, the nonce-advance seed.
    next_durable_nonce: DurableNonce,
}

impl SlotExecEnv {
    /// The parent slot's blockhash — the PoH chain `start_hash` for verifying
    /// this slot's entries (agave's block start hash = parent's last blockhash).
    pub(crate) fn poh_start_hash(&self) -> Hash {
        self.exec_blockhash
    }
}

impl ReplayDriver {
    pub(crate) fn observer_root_ready(&self) -> Result<Arc<FrozenBank>, String> {
        if self.is_speculative()
            || self.active_scratch().is_some()
            || self.current_slot() != self.applied_root()
            || self.store.unsealed_slots() != 0
        {
            return Err(
                "observer authority requires an idle, fully rooted canonical workspace".into(),
            );
        }
        {
            let status = self.status.lock().unwrap();
            let status = status.as_ref().ok_or("status cache not initialized")?;
            if status.attempt.is_some() || status.cache.root() != self.current_bank_id() {
                return Err("observer authority requires the exact applied status root".into());
            }
        }
        self.pin_current_bank().map_err(|e| e.to_string())
    }

    pub(crate) fn validate_observer_bank(
        &self,
        bank: &FrozenBank,
        live: bool,
    ) -> Result<(), String> {
        if !Arc::ptr_eq(&self.identity, &bank.driver_id)
            || !bank
                .account_identity
                .upgrade()
                .is_some_and(|accounts| Arc::ptr_eq(&accounts, &bank.accounts))
            || bank.id.slot != bank.state.slot
            || bank.accounts.slot != bank.id.slot
            || bank.state.bank_hashes.get(&bank.id.slot) != Some(&bank.hash)
            || bank.state.execution != Some((bank.id, bank.parent_slot))
        {
            return Err("foreign or inconsistent immutable bank identity".into());
        }
        if let Some(metadata) = bank.state.completion
            && (metadata.slot != bank.id.slot
                || metadata.block_id != bank.id.block_id
                || Some(metadata.parent_slot) != bank.parent_slot
                || bank.state.parent_hash.is_none())
        {
            return Err("frozen completion/parent identity mismatch".into());
        }
        if live {
            let status = self.status.lock().unwrap();
            let status = status.as_ref().ok_or("status cache not initialized")?;
            if status.attempt.is_some()
                || status.banks.get(&bank.id).and_then(|b| b.frozen_hash) != Some(bank.hash)
            {
                return Err("root path contains an unexecuted, retired, or active bank".into());
            }
        }
        Ok(())
    }

    pub(crate) fn observer_root_votes(
        &self,
        bank: &FrozenBank,
    ) -> Result<(Vec<(Slot, u64)>, u64), String> {
        self.validate_observer_bank(bank, true)?;
        let votes = self
            .ready_stakes_cache()
            .ok_or("stake cache unavailable")?
            .vote_accounts_at(
                bank.stakes
                    .as_ref()
                    .ok_or("frozen raw stake context unavailable")?,
            );
        let mut total = 0u64;
        let mut roots = Vec::new();
        for (_, (stake, vote)) in votes {
            total = total.checked_add(stake).ok_or("bank root stake overflow")?;
            if stake != 0
                && let Some(root) = vote.vote_state_view().root_slot()
            {
                roots.push((root, stake));
            }
        }
        if total == 0 {
            return Err("root source has zero live vote stake".into());
        }
        Ok((roots, total))
    }

    /// Called only by the explicit observer-root writer after its FIFO account
    /// flush. The same live cache is adopted with sparse historical preimages;
    /// neither final-account reconstruction nor canonical replay occurs.
    pub(crate) fn adopt_observer_root(&self, bank: &FrozenBank) -> Result<(), String> {
        self.validate_observer_bank(bank, true)?;
        if self.store.require_canonical_authority().is_ok()
            || self.is_speculative()
            || self.active_scratch().is_some()
        {
            return Err("root adoption requires exclusive observer authority between banks".into());
        }
        if self.store.base().bank_slot() != bank.id.slot || self.store.unsealed_slots() != 0 {
            return Err("selected root accounts have not drained through the sole writer".into());
        }
        self.ready_stakes_cache()
            .ok_or("stake cache unavailable")?
            .adopt_root(
                bank.stakes
                    .as_ref()
                    .ok_or("frozen raw stake context unavailable")?,
            )
            .map_err(|e| e.to_string())?;
        let mut processor =
            TransactionBatchProcessor::new_uninitialized(bank.id.slot, bank.state.epoch.epoch);
        processor.program_runtime_environment = bank.state.runtime_environment.clone();
        processor.set_execution_cost(
            ComputeBudget::new_with_defaults(
                bank.state
                    .epoch
                    .svm_feature_set
                    .raise_cpi_nesting_limit_to_8,
            )
            .to_cost(),
        );
        {
            let mut preparation = processor.epoch_boundary_preparation.write().unwrap();
            preparation.upcoming_epoch = bank.state.upcoming_environment.0;
            preparation.upcoming_environment = bank.state.upcoming_environment.1.clone();
            preparation.reroot(bank.state.epoch.epoch);
        }
        *self.fork_graph.write().unwrap() = ForkAncestry::new(bank.id.slot);
        {
            let mut programs = processor.global_program_cache.write().unwrap();
            programs.latest_root_slot = bank.id.slot;
            programs.set_fork_graph(SvmArc::downgrade(&self.fork_graph));
        }
        register_builtins(&processor, &bank.state.epoch.feature_set);
        self.install_branch_state(bank.state.clone());
        *self.processor.write().unwrap() = processor;
        self.canonical_block.lock().unwrap().take();
        #[cfg(test)]
        self.branch.slot_write_delta.lock().unwrap().clear();
        self.advance_status_root(bank)?;
        self.set_applied_root(bank.id.slot);
        self.publish_retained_root_epoch_artifacts(bank, (bank.id.slot, bank.hash))?;
        self.refresh_sysvar_cache(bank.id.slot);
        Ok(())
    }

    /// Mandatory startup seam. The cache was decoded from the selected snapshot
    /// or exact-root checkpoint; ages are actual queue-index differences.
    pub fn initialize_status_cache(
        &self,
        cache: BranchStatusCache,
        parent_slot: Option<Slot>,
        ages: Vec<u64>,
    ) -> Result<(), String> {
        if self.replay_started.load(Ordering::Acquire) || self.status.lock().unwrap().is_some() {
            return Err("status cache must be initialized exactly once before replay".into());
        }
        let root = cache.root();
        let (slot, hash) = self.chain_head();
        if root.slot != slot
            || slot != self.current_slot()
            || parent_slot.is_some_and(|p| p >= slot)
        {
            return Err("status bootstrap identity does not match the frozen driver".into());
        }
        if ages.len() != self.branch.recent_blockhashes.lock().unwrap().len()
            || ages.first() != Some(&0)
            || ages
                .iter()
                .any(|age| *age > MAX_PROCESSING_AGE as u64 || *age > self.block_height())
            || !ages.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err("invalid exact blockhash queue ages".into());
        }
        let history = self
            .store
            .get(&sysvar::slot_history::id())
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "mandatory bootstrap SlotHistory missing".to_string())?;
        let history: SlotHistory =
            bincode::deserialize(history.account.data()).map_err(|e| e.to_string())?;
        cache.validate_root(root, hash, &history)?;
        let root_sizes = cache.root_delta_retained_bytes();
        let delta_bytes = root_sizes.iter().map(|(_, bytes)| *bytes).sum::<u64>();
        let shared_bytes = cache
            .current_retained_bytes()
            .saturating_sub(delta_bytes)
            .saturating_mul(2)
            .saturating_add(4096);
        let mut shared_charges = Vec::new();
        // Small independent leases can be released without a transient second
        // reservation for the same allocation when the cache is repriced.
        let mut remaining = shared_bytes;
        while remaining != 0 {
            let bytes = remaining.min(64 << 10);
            shared_charges.push(
                self.store
                    .reserve_retained_bytes(bytes)
                    .map_err(|e| e.to_string())?,
            );
            remaining -= bytes;
        }
        let mut root_charges = BTreeMap::new();
        for (slot, bytes) in root_sizes {
            root_charges.insert(
                slot,
                vec![
                    self.store
                        .reserve_retained_bytes(bytes.saturating_mul(2).saturating_add(1024))
                        .map_err(|e| e.to_string())?,
                ],
            );
        }
        let bootstrap_roots = cache.roots().collect();
        *self.status.lock().unwrap() = Some(StatusRuntime {
            cache,
            banks: HashMap::from([(
                root,
                StatusBankLifecycle {
                    parent: None,
                    frozen_hash: Some(hash),
                    charges: Vec::new(),
                },
            )]),
            root_charges,
            bootstrap_roots,
            shared_charges,
            roots_since_reprice: 0,
            attempt: None,
        });
        *self.branch.execution.lock().unwrap() = Some((root, parent_slot));
        *self.branch.blockhash_ages.lock().unwrap() = ages.into();
        Ok(())
    }

    pub fn current_bank_id(&self) -> StatusBankId {
        self.branch
            .execution
            .lock()
            .unwrap()
            .expect("exact bank identity not initialized")
            .0
    }

    pub fn execution_epoch_stakes(&self) -> Arc<EpochStakeContext> {
        self.epoch_ctx().svm_stakes.clone()
    }

    /// Call before epoch preparation/replay, including empty banks. Neither a
    /// numeric parent slot nor a bank hash can replace the protocol block ID.
    pub fn begin_bank(&self, metadata: CompletedSlotVersion) -> Result<(), String> {
        if !self.is_speculative() {
            self.store
                .require_canonical_authority()
                .map_err(|e| e.to_string())?;
        }
        self.begin_bank_with_charge(metadata, None)
    }

    fn begin_bank_with_charge(
        &self,
        metadata: CompletedSlotVersion,
        charge: Option<RetainedCharge>,
    ) -> Result<(), String> {
        if self.active_scratch().is_some() {
            return Err("begin_bank with an active scratch".into());
        }
        let bank = StatusBankId {
            slot: metadata.slot,
            block_id: metadata.block_id,
        };
        let parent = StatusBankId {
            slot: metadata.parent_slot,
            block_id: metadata.parent_block_id,
        };
        let previous_execution = self
            .branch
            .execution
            .lock()
            .unwrap()
            .as_ref()
            .copied()
            .ok_or_else(|| "mandatory exact bootstrap identity is not initialized".to_string())?;
        let installed = previous_execution.0;
        if installed != parent && installed != bank {
            return Err("bank parent is not the installed exact execution workspace".into());
        }
        let mut status = self.status.lock().unwrap();
        let status = status
            .as_mut()
            .ok_or_else(|| "mandatory status cache is not initialized".to_string())?;
        if let Some(attempt) = &status.attempt {
            return if attempt.bank == bank
                && !attempt.frozen
                && *self.branch.completion.lock().unwrap() == Some(metadata)
            {
                Ok(())
            } else {
                Err("finish or abort the current bank attempt before beginning another".into())
            };
        }
        if self.chain_head().0 != parent.slot
            || status
                .banks
                .get(&parent)
                .and_then(|entry| entry.frozen_hash)
                != self.bank_hash_at(parent.slot)
        {
            return Err("bank parent is not an exact frozen workspace".into());
        }
        let charge = match charge {
            Some(charge) => charge,
            None => self
                .store
                .reserve_retained_as(crate::overlay::RetainedOwner::StatusBank, 1024)
                .map_err(|e| e.to_string())?,
        };
        let prior_hash = status.banks.get(&bank).and_then(|entry| entry.frozen_hash);
        let token = if status.banks.contains_key(&bank) {
            if status.banks[&bank].parent != Some(parent) || prior_hash.is_none() {
                return Err("reexecution requires the prior exact frozen parent and bank".into());
            }
            Some(status.cache.begin_reexecution(bank)?)
        } else {
            status.cache.register_bank(bank, parent)?;
            status.banks.insert(
                bank,
                StatusBankLifecycle {
                    parent: Some(parent),
                    frozen_hash: None,
                    charges: Vec::new(),
                },
            );
            None
        };
        let mut charges = vec![charge];
        if token.is_none() {
            status
                .banks
                .get_mut(&bank)
                .unwrap()
                .charges
                .append(&mut charges);
        }
        status.attempt = Some(BankAttempt {
            bank,
            previous_execution,
            previous_completion: *self.branch.completion.lock().unwrap(),
            previous_parent_hash: *self.branch.parent_hash.lock().unwrap(),
            prior_hash,
            token,
            charges,
            frozen: false,
        });
        *self.branch.execution.lock().unwrap() = Some((bank, Some(parent.slot)));
        *self.branch.completion.lock().unwrap() = Some(metadata);
        *self.branch.parent_hash.lock().unwrap() = self.bank_hash_at(parent.slot);
        Ok(())
    }

    pub fn discard_status_bank(&self, bank: StatusBankId) -> Result<(), String> {
        let mut status = lock_recover(&self.status);
        if status
            .as_ref()
            .and_then(|status| status.attempt.as_ref())
            .is_some_and(|attempt| attempt.bank == bank)
        {
            drop(status);
            return self.abort_bank();
        }
        let status = status
            .as_mut()
            .ok_or_else(|| "status cache not initialized".to_string())?;
        if !status.banks.contains_key(&bank) {
            return Ok(());
        }
        let removed = status.descendants_including(bank);
        status.cache.discard_subtree(bank)?;
        status.banks.retain(|id, _| !removed.contains(id));
        Ok(())
    }

    /// Abort the serial attempt, never a retained bank's subtree. A refused
    /// preflight restores the installed parent's identity; speculative callers
    /// also restore their complete workspace before returning/rethrowing.
    pub fn abort_bank(&self) -> Result<(), String> {
        let mut status = lock_recover(&self.status);
        let status = status
            .as_mut()
            .ok_or_else(|| "status cache not initialized".to_string())?;
        let Some(mut attempt) = status.attempt.take() else {
            return Ok(());
        };
        if let Some(token) = attempt.token.take() {
            status.cache.abort_reexecution(token)?;
        } else if attempt.prior_hash.is_none() {
            // A new attempt cannot have descendants: begin_bank fences every
            // graph insertion until the current attempt is finished.
            status.cache.discard_subtree(attempt.bank)?;
            status.banks.remove(&attempt.bank);
        }
        if self.active_scratch().is_none()
            && self.chain_head().0 == attempt.previous_execution.0.slot
        {
            *self.branch.execution.lock().unwrap() = Some(attempt.previous_execution);
            *self.branch.completion.lock().unwrap() = attempt.previous_completion;
            *self.branch.parent_hash.lock().unwrap() = attempt.previous_parent_hash;
        }
        Ok(())
    }

    fn freeze_status_bank(&self, bank: StatusBankId, hash: Hash) -> Result<(), String> {
        let mut status = self.status.lock().unwrap();
        let status = status.as_mut().expect("status initialized");
        let attempt = status
            .attempt
            .as_mut()
            .ok_or_else(|| "freeze without a bank attempt".to_string())?;
        if attempt.bank != bank || attempt.frozen {
            return Err("wrong or repeated bank attempt freeze".into());
        }
        if attempt.prior_hash.is_some_and(|prior| prior != hash) {
            return Err("reexecuted bank hash differs from its prior exact frozen bank".into());
        }
        if let Some(token) = attempt.token.take() {
            let charged = attempt
                .charges
                .iter()
                .map(RetainedCharge::bytes)
                .sum::<u64>();
            if token.retained_bytes() > charged {
                return Err("reexecution allocation exceeds reserved status charges".into());
            }
            status.cache.finish_reexecution(token)?;
            attempt.charges.clear();
        }
        attempt.frozen = true;
        status
            .banks
            .get_mut(&bank)
            .expect("status bank registered")
            .frozen_hash = Some(hash);
        Ok(())
    }

    fn finish_bank_attempt(&self) {
        let mut status = self.status.lock().unwrap();
        let status = status.as_mut().expect("status initialized");
        let attempt = status
            .attempt
            .take()
            .expect("missing bank attempt completion");
        assert!(attempt.token.is_none(), "unfinished status reexecution");
        assert!(
            attempt.prior_hash.is_none() || attempt.frozen,
            "reexecution was not frozen"
        );
    }

    /// Root adjudication owns authorization. This mutates only RAM status state,
    /// using the exact executed root's immutable SlotHistory and bank hash.
    pub fn advance_status_root(&self, bank: &FrozenBank) -> Result<(), String> {
        if self.is_speculative() || !Arc::ptr_eq(&self.identity, &bank.driver_id) {
            return Err("foreign or speculative status root publication".into());
        }
        let history = bank.slot_history()?;
        let mut status = self.status.lock().unwrap();
        let status = status
            .as_mut()
            .ok_or_else(|| "status cache not initialized".to_string())?;
        if status.banks.get(&bank.id).and_then(|b| b.frozen_hash) != Some(bank.hash) {
            return Err("status root is not the exact frozen bank".into());
        }
        let descendants = status.descendants_including(bank.id);
        let mut ancestors = HashSet::new();
        let mut cursor = Some(bank.id);
        while let Some(id) = cursor {
            ancestors.insert(id);
            cursor = status.banks.get(&id).and_then(|b| b.parent);
        }
        status.cache.advance_root(bank.id, bank.hash, &history)?;
        for id in ancestors {
            let charges =
                std::mem::take(&mut status.banks.get_mut(&id).expect("known ancestor").charges);
            status
                .root_charges
                .entry(id.slot)
                .or_default()
                .extend(charges);
        }
        status.banks.retain(|id, _| descendants.contains(id));
        status.banks.get_mut(&bank.id).unwrap().parent = None;
        let roots: HashSet<_> = status.cache.roots().collect();
        let expired: Vec<_> = status
            .root_charges
            .keys()
            .filter(|slot| !roots.contains(slot))
            .copied()
            .collect();
        for slot in expired {
            // Shared lookup capacity can outlive the root that allocated it.
            // Keep a reserve until measured repricing, not a permanent original
            // snapshot charge or a guessed share of the wire length.
            status
                .shared_charges
                .extend(status.root_charges.remove(&slot).unwrap());
        }
        let had_bootstrap = !status.bootstrap_roots.is_empty();
        status.bootstrap_roots.retain(|slot| roots.contains(slot));
        status.roots_since_reprice += 1;
        if status.roots_since_reprice >= 32 || (had_bootstrap && status.bootstrap_roots.is_empty())
        {
            let live = status
                .root_charges
                .values()
                .flatten()
                .chain(status.banks.values().flat_map(|bank| &bank.charges))
                .map(RetainedCharge::bytes)
                .sum::<u64>();
            let needed = status
                .cache
                .current_retained_bytes()
                .saturating_mul(2)
                .saturating_add(4096)
                .saturating_sub(live);
            let shared = status
                .shared_charges
                .iter()
                .map(RetainedCharge::bytes)
                .sum::<u64>();
            if needed > shared {
                status.shared_charges.push(
                    self.store
                        .reserve_retained_bytes(needed - shared)
                        .map_err(|e| e.to_string())?,
                );
            } else {
                let mut excess = shared - needed;
                status.shared_charges.retain(|charge| {
                    if charge.bytes() <= excess {
                        excess -= charge.bytes();
                        false
                    } else {
                        true
                    }
                });
            }
            status.roots_since_reprice = 0;
        }
        Ok(())
    }

    pub fn status_checkpoint_sections(
        &self,
        bank: &FrozenBank,
    ) -> Result<Vec<(String, Vec<u8>)>, String> {
        if !Arc::ptr_eq(&self.identity, &bank.driver_id) {
            return Err("foreign frozen bank".into());
        }
        let history = bank.slot_history()?;
        let status = self.status.lock().unwrap();
        let status = status
            .as_ref()
            .ok_or_else(|| "status cache not initialized".to_string())?;
        if status.banks.get(&bank.id).and_then(|b| b.frozen_hash) != Some(bank.hash) {
            return Err("status checkpoint bank not frozen".into());
        }
        let blob = status
            .cache
            .rooted_projection(bank.id, bank.hash, &history)?
            .checkpoint_blob()?;
        Ok(vec![
            (STATUS_CACHE_CHECKPOINT_SECTION.into(), blob),
            (
                EXECUTED_ROOT_CHECKPOINT_SECTION.into(),
                bincode::serialize(&bank.executed_root()).map_err(|e| e.to_string())?,
            ),
            (
                BLOCKHASH_AGES_CHECKPOINT_SECTION.into(),
                bincode::serialize(&bank.state.blockhash_ages).map_err(|e| e.to_string())?,
            ),
        ])
    }

    /// Bootstrap serving does not retain an execution context that still needs
    /// epoch-source attachment. It pins accounts and copies only serving fields.
    pub fn pin_current_bank_snapshot(&self) -> Result<Arc<bm_bridge::BankSnapshot>, OverlayError> {
        let (id, parent) = self
            .branch
            .execution
            .lock()
            .unwrap()
            .expect("bank identity required");
        let (slot, hash) = self.chain_head();
        assert_eq!(slot, id.slot);
        assert_eq!(self.current_slot(), slot);
        assert!(self.active_scratch().is_none() && !self.is_speculative());
        let accounts = crate::observer::FrozenAccountView::anchor(slot, self.store.pin_current()?)?;
        bank_snapshot(
            slot,
            hash,
            parent,
            self.block_height(),
            self.capitalization(),
            &self.branch.recent_blockhashes.lock().unwrap(),
            &self.branch.blockhash_ages.lock().unwrap(),
            accounts,
        )
    }

    pub fn new(
        store: Arc<OverlayStore>,
        clock: Clock,
        epoch_schedule: EpochSchedule,
        epoch_stake_catalog: EpochStakeCatalog,
        stakes_cache: Option<Arc<ReplayStakesCache>>,
        seed: DriverSeed,
    ) -> Self {
        let slot = clock.slot;
        let epoch = clock.epoch;
        let hard_forks = Arc::new(restore_hard_forks(seed.hard_forks()));
        assert_eq!(
            epoch_stake_catalog.epoch_schedule(),
            &epoch_schedule,
            "replay epoch schedule must match the epoch stake catalog"
        );
        // Agave reads the SVM ("current") epoch stakes at the unconditional
        // key `epoch + 1` (bank.rs:5277-5284), regardless of what
        // `get_leader_schedule_epoch(slot)` returns for warmup/offset schedules.
        let svm_stakes_epoch = epoch.saturating_add(1);
        let bank_stakes = epoch_stake_catalog
            .get(epoch)
            .unwrap_or_else(|| panic!("epoch stake catalog has no bank context for epoch {epoch}"));
        let svm_stakes = epoch_stake_catalog
            .get(svm_stakes_epoch)
            .unwrap_or_else(|| {
                panic!(
                    "epoch stake catalog has no SVM context for epoch \
                     {svm_stakes_epoch} (= replay epoch {epoch} + 1) at slot {slot}"
                )
            });
        let seed_stakes: HashMap<Pubkey, u64> = match &seed {
            DriverSeed::Manifest(seed) => seed
                .epoch_stakes
                .iter()
                .map(|(vote_pubkey, (stake, ()))| (*vote_pubkey, *stake))
                .collect(),
            DriverSeed::Resume(resume) => resume
                .epoch_stakes
                .iter()
                .map(|(vote_pubkey, (stake, ()))| (*vote_pubkey, *stake))
                .collect(),
        };
        assert_eq!(
            &seed_stakes,
            bank_stakes.stakes().as_ref(),
            "driver seed epoch-stakes must exactly match catalog epoch {epoch}"
        );
        let bank_epoch_stakes: HashMap<Pubkey, (u64, ())> = bank_stakes
            .stakes()
            .iter()
            .map(|(vote_pubkey, stake)| (*vote_pubkey, (*stake, ())))
            .collect();

        // Real features active at the snapshot epoch — `all_enabled` would
        // activate not-yet-live features and diverge execution from the cluster.
        let feature_set = features::active_feature_set(&store, slot);
        // `advance_epoch` refuses Alpenglow AT a boundary, but a snapshot taken
        // inside an epoch where it is already active would slip
        // past them and only surface as an oracle mismatch (fatal + store
        // poisoning) on the first divergent slot. Refuse at construction
        // instead: bm has no port of Alpenglow execution, so no slot of such an
        // epoch can replay
        // bit-faithfully. (The SIMD-0232 fee-collector switch IS ported —
        // `block_revenue_collector` resolves lazily once the epoch source is
        // wired, covering an already-active mid-epoch start too.)
        assert!(
            !feature_set.is_active(&agave_feature_set::alpenglow::id()),
            "alpenglow is active in the snapshot epoch — bm cannot replay it bit-faithfully; \
             refusing at startup instead of diverging (documented Alpenglow exception)"
        );
        // Historical slot-parameter archive (agave 4.2.1 `SlotParamsArchive`,
        // runtime/src/slot_params.rs): rebuilt from the feature-gate accounts
        // at construction — a gate activating in epoch E is effective from the
        // first slot of E+1. Baseline selection mirrors agave
        // `Bank::snapshot_restore_slot_params_baseline` (runtime/src/bank.rs): while
        // no reduction is effective the restored manifest timing is the
        // slot-0 truth; once one is, the mainnet-genesis (legacy) baseline
        // applies so pre-transition lookups stay correct.
        let is_resume = matches!(&seed, DriverSeed::Resume(_));
        let ns_per_slot = seed.ns_per_slot();
        let ticks_per_slot = seed.ticks_per_slot();
        let hashes_per_tick = seed.hashes_per_tick();
        let (inflation, slots_per_year) = seed.inflation();
        let restored_params = crate::slot_params::SlotParams::genesis_baseline(
            ns_per_slot,
            slots_per_year,
            hashes_per_tick,
            rewards::STAKE_ACCOUNT_STORES_PER_BLOCK,
        );
        let slot_params = Arc::new(archive_for_snapshot(
            &feature_set,
            &epoch_schedule,
            slot,
            restored_params,
        ));
        // Precise fail-closed replacing the previous broad slot-time halt
        // (pinned `Bank::assert_bank_matches_slot_params`, runtime/src/bank.rs): a
        // snapshot whose manifest timing disagrees with the params effective
        // at its slot has an inconsistent history and must not replay.
        // A pristine snapshot carries current bank timing fields and must match
        // them exactly. A schema-v10 resume checkpoint does not persist those
        // derived fields; reconstruct them from the durable feature accounts
        // instead of comparing the resume slot against the old manifest bank.
        if !is_resume {
            check_matches_slot_params(
                &slot_params,
                slot,
                ns_per_slot,
                slots_per_year,
                hashes_per_tick,
            )
            .unwrap_or_else(|error| panic!("fatal slot-time history inconsistency: {error}"));
        }
        let new_warmup_cooldown_rate_epoch =
            feature_set.new_warmup_cooldown_rate_epoch(&epoch_schedule);
        let use_fixed_point_stake_math =
            feature_set.is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id());
        if let Some(cache) = &stakes_cache {
            // Agave refreshes the deserialized delegation accounting only after
            // the active FeatureSet is available (`Bank::finish_init`). This
            // must precede durable-delta mutation replay so removals subtract
            // stake calculated with the same rate.
            cache.refresh_delegated_stakes(
                new_warmup_cooldown_rate_epoch,
                use_fixed_point_stake_math,
            );
        }
        let svm_feature_set = feature_set.runtime_features();

        // Sanitize params from the real feature set (agave bank.rs:5060-5099):
        // empty reserved keys / hardcoded `true` flags would diverge sanitize.
        let sanitize = derive_sanitize(&feature_set);
        // Shared with the epoch-boundary swap so both stay byte-identical.
        let (program_runtime_environment, compute_budget) = build_runtime(&svm_feature_set);

        let fork_graph = SvmArc::new(SvmRwLock::new(ForkAncestry::new(slot)));
        let mut processor =
            TransactionBatchProcessor::<ForkAncestry>::new_uninitialized(slot, epoch);
        processor
            .global_program_cache
            .write()
            .unwrap()
            .set_fork_graph(SvmArc::downgrade(&fork_graph));
        processor.program_runtime_environment = program_runtime_environment;
        processor.set_execution_cost(compute_budget.to_cost());

        // Builtin program gates live in the full agave FeatureSet; SVMFeatureSet
        // only carries runtime execution flags.
        register_builtins(&processor, &feature_set);

        // Running supply + block height (fee burn ↓ / reward mint ↑; per-block).
        let (capitalization, block_height) = seed.running_state();
        // F3: the REAL on-chain Rent, read from the store's Rent sysvar — not a
        // hardcoded `Rent::default()`. On mainnet-beta this equals the genesis
        // default byte-for-byte (so the bank hash is unchanged), but reading the
        // canonical value fails loud on a non-default-rent cluster instead of
        // silently diverging. Rent gates the leader fee-deposit rent check
        // (`fees::deposit_to_leader`), so a wrong value would corrupt the hash.
        let rent = read_sysvar_required::<solana_rent::Rent>(&store, &sysvar::rent::id(), "rent");
        // Seed the check-stage recency window. agave validates a tx's recent
        // blockhash against the bank's `blockhash_queue` with `age <=
        // MAX_PROCESSING_AGE` (blockhash_queue.rs:108) — the newest
        // MAX_PROCESSING_AGE + 1 = 151 hashes. The deprecated recent_blockhashes
        // SYSVAR exposes only the newest 150, so seeding from it drops the oldest
        // valid (age-150) hash and wrongly rejects the txs referencing it on the
        // first replayed slot (lost signatures + un-applied writes => bank-hash
        // divergence). Seed from the manifest's full `blockhash_queue` window
        // (pristine) or the byte-restored checkpoint window (resume). The account
        // itself is still read for SlotSysvars (it rewrites it each slot), but is
        // never a fallback source for the driver's validity window.
        let recent_blockhashes_account =
            read_sysvar_account(&store, &sysvar::recent_blockhashes::id());
        let recent_blockhashes = match &seed {
            DriverSeed::Manifest(s) => {
                assert_eq!(
                    s.recent_blockhashes.first(),
                    Some(&s.last_blockhash),
                    "manifest blockhash-validity window must be nonempty and start with last_hash"
                );
                VecDeque::from(s.recent_blockhashes.clone())
            }
            // Resume: the exact window as of the checkpoint slot, byte-restored.
            DriverSeed::Resume(resume) => {
                let window =
                    bincode::deserialize::<VecDeque<Hash>>(&resume.recent_blockhashes_bytes)
                        .expect("deserialize recent-blockhash window from checkpoint");
                assert!(
                    !window.is_empty(),
                    "recent-blockhash checkpoint window must not be empty"
                );
                window
            }
        };
        let clock_account = read_sysvar_account(&store, &sysvar::clock::id());
        let slot_hashes_account = read_sysvar_account(&store, &sysvar::slot_hashes::id());
        let slot_history_account = read_sysvar_account(&store, &sysvar::slot_history::id());
        let sysvar_template_bytes = [
            &clock_account,
            &slot_hashes_account,
            &slot_history_account,
            &recent_blockhashes_account,
        ]
        .into_iter()
        .map(|account| crate::overlay::retained_account_bytes(Some(account)))
        .fold(0u64, u64::saturating_add)
        .saturating_mul(2);
        let sysvars = SlotSysvars::new(
            clock,
            read_slot_hashes(&store),
            read_slot_history(&store),
            recent_blockhashes_account,
            epoch_schedule.clone(),
            slot_params.clone(),
        );

        let bankhash = match seed {
            DriverSeed::Manifest(seed) => {
                let seed = *seed;
                let accumulator = AccountsLtHash::from_seed(seed.accounts_lt_hash);
                self_check(&accumulator, &seed, &hard_forks);
                let mut bank_hashes = HashMap::new();
                bank_hashes.insert(seed.snapshot_slot, seed.bank_hash);
                let vote_timestamps = seed_vote_timestamps(&store, &bank_epoch_stakes);
                BankHashState {
                    fee_governor: seed.fee_governor,
                    accumulator,
                    bank_hashes,
                    epoch_stakes: bank_epoch_stakes,
                    leaders: seed.leaders,
                    vote_timestamps,
                    fee_collector: FeeCollector::default(),
                    signature_count: seed.signature_count,
                    touched: HashSet::new(),
                    slot_initial: HashMap::new(),
                    slot_final: HashMap::new(),
                }
            }
            DriverSeed::Resume(resume) => {
                let resume = *resume;
                // The store's Clock account (slot == checkpoint slot) drives
                // `slot`/`epoch` above; assert the checkpoint agrees so a
                // mismatched pairing fails loud rather than diverging.
                assert_eq!(
                    slot, resume.resume_slot,
                    "resume clock slot must match the persisted checkpoint slot"
                );
                let accumulator = AccountsLtHash::from_bytes(&resume.accounts_lt_hash_bytes);
                let bank_hashes: HashMap<Slot, Hash> =
                    bincode::deserialize(&resume.bank_hashes_bytes)
                        .expect("deserialize bank-hash chain from checkpoint");
                assert!(
                    bank_hashes.contains_key(&resume.resume_slot),
                    "resumed chain must contain the checkpoint slot's hash"
                );
                let vote_timestamps = seed_vote_timestamps(&store, &bank_epoch_stakes);
                BankHashState {
                    signature_count: resume.fee_governor.signature_count,
                    fee_governor: resume.fee_governor,
                    accumulator,
                    bank_hashes,
                    epoch_stakes: bank_epoch_stakes,
                    leaders: resume.leaders,
                    vote_timestamps,
                    fee_collector: FeeCollector::default(),
                    touched: HashSet::new(),
                    slot_initial: HashMap::new(),
                    slot_final: HashMap::new(),
                }
            }
        };

        let epoch_ctx = EpochContext {
            frozen_epochs: Arc::new(BTreeMap::new()),
            retention: Mutex::default(),
            pending_features: Vec::new(),
            rent_updates: Vec::new(),
            epoch,
            feature_set: Arc::new(feature_set),
            svm_feature_set,
            sanitize: Arc::new(sanitize),
            bank_stakes,
            svm_stakes,
            rent,
            inflation,
            boundary_vote_accounts: None,
            vat_burn_vote_accounts: None,
            block_revenue_collectors: std::sync::OnceLock::new(),
            new_warmup_cooldown_rate_epoch,
            slot_params: slot_params.clone(),
        };

        Self {
            compiled_discovery: Discovery::new(&store.retention_budget()),
            compiled_residency: Residency::new(&store.retention_budget()),
            #[cfg(test)]
            legacy_strong_compiled_owners: AtomicBool::new(false),
            timeline: crate::feed::timeline::Control::from_env(&store.retention_budget()),
            store,
            identity: Arc::new(()),
            active_compiled_reuse: RwLock::new(None),
            #[cfg(test)]
            disable_compiled_discovery: AtomicBool::new(false),
            #[cfg(test)]
            disable_ranked_cache_selection: AtomicBool::new(false),
            #[cfg(test)]
            disable_cache_ranking_history: AtomicBool::new(false),
            experimental_byte_cache_ranking: AtomicBool::new(
                std::env::var("BM_EXPERIMENTAL_BYTE_CACHE_RANKING").as_deref() == Ok("1"),
            ),
            status: Mutex::new(None),
            processor: RwLock::new(processor),
            fork_graph,
            active_scratch: Mutex::new(None),
            active_parent: Mutex::new(None),
            active_fork_graph: Mutex::new(None),
            canonical_block: Mutex::new(None),
            sysvar_template_bytes,
            replay_started: AtomicBool::new(false),
            speculative: AtomicBool::new(false),
            applied_root: AtomicU64::new(slot),
            epoch: RwLock::new(Arc::new(epoch_ctx)),
            epoch_stake_catalog,
            stakes_cache,
            stakes_cache_ready: AtomicBool::new(false),
            stakes_cache_seed_slot: slot,
            epoch_source: None,
            epoch_schedule,
            hard_forks,
            branch: BranchLocalState {
                program_cache: Mutex::new(None),
                execution: Mutex::new(None),
                completion: Mutex::new(None),
                parent_hash: Mutex::new(None),
                oracle_votes: Mutex::new(Vec::new()),
                blockhash_ages: Mutex::new(VecDeque::new()),
                capitalization: AtomicU64::new(capitalization),
                block_height: AtomicU64::new(block_height),
                reward_status: Mutex::new(crate::rewards::RewardStatus::Inactive),
                slot: AtomicU64::new(slot),
                sysvars: Mutex::new(sysvars),
                bankhash: Mutex::new(bankhash),
                vote_timestamp_ns: AtomicU64::new(0),
                recent_blockhashes: Mutex::new(recent_blockhashes),
                #[cfg(test)]
                slot_write_delta: Mutex::new(BTreeMap::new()),
                cost_tracker: Mutex::new(CostTracker::default()),
                actual_cost_tracker: Mutex::new(CostTracker::default()),
                actual_cost_exceeded: AtomicBool::new(false),
            },
            ticks_per_slot,
            hashes_per_tick_enabled: hashes_per_tick.is_some(),
            fatal_capture: Mutex::new(None),
            fatal_evidence_dir: Mutex::new(None),
        }
    }

    /// Wire the directory receiving the fatal-evidence quarantine artifact
    /// (single-threaded setup, before the feed starts).
    pub fn set_fatal_evidence_dir(&self, dir: std::path::PathBuf) {
        *self.fatal_evidence_dir.lock().unwrap() = Some(dir);
    }

    /// Stage the first fatally-failing transaction for the quarantine
    /// artifact. First-wins: the feed halts immediately after the first fatal,
    /// so later calls (e.g. from parallel verify) must not overwrite it.
    pub fn record_fatal_tx(&self, capture: FatalTxCapture) {
        let mut guard = self.fatal_capture.lock().unwrap();
        if guard.is_none() {
            *guard = Some(capture);
        }
    }

    /// Write the P0-1 fatal-evidence quarantine artifact next to the mutated
    /// (now dirty) store: the failing-transaction capture (slot, entry,
    /// signature, error, raw tx bytes, referenced tables), every hot-tier
    /// unsealed write, and a bounded index of the durable delta. This is a NEW
    /// sidecar file. Before capture, sealed writes drain normally and the store
    /// is durably marked unreusable; it is never reopened. An evidence write
    /// failure is logged without masking the fatal exit.
    pub fn capture_fatal_evidence(&self) {
        // A fatal before the first delta commit can otherwise leave a prior
        // clean checkpoint reusable. Poison it before attempting diagnostics.
        if let Err(error) = self.store.base().record_fatal_exit() {
            tracing::error!(%error, "failed to durably mark fatal store unreusable");
        }
        // The flush worker is still live here. A FIFO barrier makes the delta
        // snapshot stable and leaves only the failing slot's unsealed hot tier.
        if let Err(error) = self.store.drain_for_fatal_evidence() {
            tracing::error!(%error, "failed to drain sealed writes before fatal evidence");
        }
        let dir = self.fatal_evidence_dir.lock().unwrap().clone();
        let Some(dir) = dir else {
            tracing::info!("fatal-evidence capture skipped: no evidence directory wired");
            return;
        };
        let slot = self.current_slot();
        let path = dir.join(format!("fatal-evidence-slot-{slot}.txt"));
        match self.write_fatal_evidence(&path) {
            Ok(size) => tracing::error!(
                path = %path.display(),
                size_bytes = size,
                "fatal-evidence quarantine artifact written"
            ),
            Err(error) => tracing::error!(
                path = %path.display(),
                %error,
                "fatal-evidence quarantine artifact write FAILED"
            ),
        }
    }

    fn write_fatal_evidence(&self, path: &std::path::Path) -> Result<u64, String> {
        use std::io::{BufWriter, Write as _};

        /// Delta-index lines are capped so a pathological delta cannot fill the
        /// disk on top of an already-fatal run.
        const MAX_DELTA_LINES: usize = 2_000_000;
        const MAX_HOT_LINES: usize = 2_000_000;

        // Stream to a unique temporary inode. The completed inode is linked to
        // the final no-clobber name only after fsync, so a failed capture cannot
        // masquerade as a complete artifact or block a retry.
        let parent = path
            .parent()
            .ok_or_else(|| "fatal-evidence path has no parent".to_string())?;
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| "fatal-evidence path has no UTF-8 filename".to_string())?;
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let temp_path = parent.join(format!(".{file_name}.tmp-{}-{unique}", std::process::id()));
        let file = std::fs::File::create_new(&temp_path).map_err(|e| e.to_string())?;
        let mut out = BufWriter::new(file);
        let capture = self.fatal_capture.lock().unwrap().clone();
        writeln!(out, "bm-fatal-evidence v1").map_err(|e| e.to_string())?;
        writeln!(out, "bank_slot={}", self.store.base().bank_slot()).map_err(|e| e.to_string())?;
        writeln!(out, "current_slot={}", self.current_slot()).map_err(|e| e.to_string())?;
        match &capture {
            Some(capture) => {
                writeln!(out, "fatal_slot={}", capture.slot).map_err(|e| e.to_string())?;
                writeln!(out, "fatal_entry_index={}", capture.entry_index)
                    .map_err(|e| e.to_string())?;
                writeln!(
                    out,
                    "fatal_signature={}",
                    capture.signature.map(|s| s.to_string()).unwrap_or_default()
                )
                .map_err(|e| e.to_string())?;
                writeln!(out, "fatal_error={}", capture.error).map_err(|e| e.to_string())?;
                writeln!(out, "fatal_tx_wincode_hex={}", hex(&capture.tx_bytes))
                    .map_err(|e| e.to_string())?;
                // Blocker-3 probe (2026-09-04): every static key of the
                // failing tx through every tier — the payer's disappearance
                // anatomy (hot tombstone with its deleting slot / delta /
                // slab / absent) at the fatal moment.
                if let Ok(tx) = bincode::deserialize::<
                    solana_transaction::versioned::VersionedTransaction,
                >(&capture.tx_bytes)
                {
                    let keys: Vec<Pubkey> = tx
                        .message
                        .static_account_keys()
                        .iter()
                        .map(|key| Pubkey::new_from_array(key.to_bytes()))
                        .collect();
                    for key in keys {
                        writeln!(
                            out,
                            "fatal_static_key_probe={key} {}",
                            self.store.probe(&key)
                        )
                        .map_err(|e| e.to_string())?;
                    }
                }
                for table in &capture.referenced_tables {
                    writeln!(out, "fatal_referenced_table={table}").map_err(|e| e.to_string())?;
                    match self.store.get_with_location(table) {
                        Ok((Some(account), location)) => {
                            let summary = (account.account.owner()
                                == &solana_address_lookup_table_interface::program::id())
                                .then(|| crate::alt::table_write_summary(table, &account.account).1)
                                .flatten();
                            writeln!(
                                out,
                                "fatal_referenced_table_state={table} location={location:?} slot={} lamports={} owner={} len={} decoded={summary:?}",
                                account.slot,
                                account.account.lamports(),
                                account.account.owner(),
                                account.account.data().len(),
                            )
                            .map_err(|e| e.to_string())?;
                        }
                        Ok((None, location)) => writeln!(
                            out,
                            "fatal_referenced_table_state={table} location={location:?} absent=true"
                        )
                        .map_err(|e| e.to_string())?,
                        Err(error) => writeln!(
                            out,
                            "fatal_referenced_table_state={table} read_error={error}"
                        )
                        .map_err(|e| e.to_string())?,
                    }
                    // Scratch view: under scratch execution the failing slot's
                    // writes live in the active scratch, NOT the overlay — the
                    // sidecar reports both so the P0-1 evidence keeps the
                    // mid-slot state.
                    // A scratch invariant panic can poison its mutex. Keep this
                    // diagnostic failure local; execution must still fail closed.
                    let scratch_probe =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            self.active_scratch()
                                .map(|scratch| scratch.get(table, scratch.birth_slot()))
                        }));
                    match scratch_probe {
                        Ok(Some(Ok(Some(account)))) => writeln!(
                            out,
                            "fatal_referenced_table_scratch={table} slot={} lamports={} owner={} len={}",
                            account.slot,
                            account.account.lamports(),
                            account.account.owner(),
                            account.account.data().len(),
                        )
                        .map_err(|e| e.to_string())?,
                        Ok(Some(Ok(None))) => writeln!(
                            out,
                            "fatal_referenced_table_scratch={table} absent_or_shadow_deleted=true"
                        )
                        .map_err(|e| e.to_string())?,
                        Ok(Some(Err(error))) => writeln!(
                            out,
                            "fatal_referenced_table_scratch={table} read_error={error}"
                        )
                        .map_err(|e| e.to_string())?,
                        Ok(None) => {},
                        Err(_) => writeln!(
                            out,
                            "fatal_referenced_table_scratch={table} unavailable=poisoned_or_panicked"
                        )
                        .map_err(|e| e.to_string())?,
                    }
                }
            }
            None => writeln!(out, "fatal_tx=none-captured").map_err(|e| e.to_string())?,
        }

        // Hot tier: everything staged since the last seal (the failing slot's
        // writes never sealed).
        let (hot_count, hot) = self.store.hot_summaries(MAX_HOT_LINES);
        let hot_written = hot.len();
        writeln!(
            out,
            "hot_index_begin count={} truncated={}",
            hot_count,
            hot_count > hot_written
        )
        .map_err(|e| e.to_string())?;
        for (pubkey, summary) in &hot {
            match summary {
                crate::overlay::HotTierSummary::Tombstone { slot } => {
                    writeln!(out, "HOT {pubkey} slot={slot} TOMB").map_err(|e| e.to_string())?
                }
                crate::overlay::HotTierSummary::Account {
                    slot,
                    lamports,
                    owner,
                    data_len,
                } => writeln!(
                    out,
                    "HOT {pubkey} slot={slot} lamports={lamports} owner={owner} len={data_len}"
                )
                .map_err(|e| e.to_string())?,
            }
        }
        writeln!(out, "hot_index_end written={hot_written}").map_err(|e| e.to_string())?;

        // Durable delta index: every live delta key + tombstones. Metadata
        // only (lamports/owner/len/slot) — full account data is in the store.
        let index = self
            .store
            .base()
            .bounded_delta_account_index(MAX_DELTA_LINES)
            .map_err(|e| format!("delta scan: {e}"))?;
        writeln!(
            out,
            "delta_index_begin live={} tombstones={}",
            index.live_count, index.tombstone_count
        )
        .map_err(|e| e.to_string())?;
        let written = index.entries.len();
        let truncated = index.live_count + index.tombstone_count > written;
        for entry in index.entries {
            match entry {
                bm_store::DeltaAccountIndexEntry::Live {
                    pubkey,
                    modification_slot,
                    lamports,
                    owner,
                    data_len,
                } => writeln!(
                    out,
                    "DELTA {pubkey} slot={modification_slot} lamports={lamports} owner={owner} len={data_len}"
                )
                .map_err(|e| e.to_string())?,
                bm_store::DeltaAccountIndexEntry::Tombstone(pubkey) => {
                    writeln!(out, "DELTA_TOMB {pubkey}").map_err(|e| e.to_string())?
                }
            }
        }
        writeln!(
            out,
            "delta_index_end written={written} truncated={truncated}"
        )
        .map_err(|e| e.to_string())?;

        out.flush().map_err(|e| e.to_string())?;
        out.get_ref().sync_all().map_err(|e| e.to_string())?;
        let size = out
            .get_ref()
            .metadata()
            .map(|metadata| metadata.len())
            .map_err(|e| e.to_string())?;
        drop(out);
        // `hard_link` is an atomic no-clobber publication on the same
        // filesystem. Sync the directory after adding the final name and again
        // after best-effort removal of the temporary name.
        std::fs::hard_link(&temp_path, path).map_err(|e| e.to_string())?;
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| e.to_string())?;
        if let Err(error) = std::fs::remove_file(&temp_path) {
            tracing::warn!(path = %temp_path.display(), %error, "failed to remove published fatal-evidence temp link");
        }
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| e.to_string())?;
        Ok(size)
    }
    /// Wire the epoch coordinator before the feed starts (single-threaded setup).
    pub fn set_epoch_source(&mut self, source: Arc<dyn EpochSource>) {
        let mut frozen = BTreeMap::new();
        for (&epoch, context) in self.epoch_stake_catalog.snapshot().iter() {
            if let Some(accounts) = source.epoch_vote_accounts(epoch) {
                let vote_accounts = accounts
                    .into_iter()
                    .map(|(pubkey, account)| {
                        let stake = context.stakes().get(&pubkey).copied().unwrap_or(0);
                        (pubkey, (stake, account))
                    })
                    .collect();
                frozen.insert(
                    epoch,
                    Arc::new(BranchEpoch {
                        context: context.clone(),
                        vote_accounts,
                        generated_at: None,
                        published: AtomicBool::new(false),
                    }),
                );
            }
        }
        Arc::get_mut(&mut *self.epoch.write().unwrap())
            .expect("epoch source must be attached before retaining banks")
            .frozen_epochs = Arc::new(frozen);
        self.epoch_source = Some(source);
    }

    /// Fold the current durable post-snapshot delta into the manifest-restored
    /// stake cache. Call exactly once after construction and before the feed can
    /// move replay beyond the seed slot. Live values include every owner so
    /// Agave's owner-directed replacement behavior is preserved; tombstones are
    /// explicit because their former owner is no longer available.
    pub fn initialize_stakes_cache_from_durable_delta(
        &self,
        live_accounts: impl IntoIterator<Item = (Pubkey, AccountSharedData)>,
        tombstones: impl IntoIterator<Item = Pubkey>,
        checkpoint_blob: Option<&[u8]>,
    ) -> Result<(), String> {
        let Some(cache) = &self.stakes_cache else {
            return Ok(());
        };
        assert_eq!(
            self.current_slot(),
            self.stakes_cache_seed_slot,
            "stake cache durable-delta initialization must run before replay moves from slot {}",
            self.stakes_cache_seed_slot,
        );
        assert!(
            !self.stakes_cache_ready.load(Ordering::Acquire),
            "stake cache durable-delta initialization may run only once"
        );

        for (pubkey, account) in live_accounts {
            cache.check_and_store(
                &pubkey,
                &account,
                self.new_warmup_cooldown_rate_epoch(),
                self.use_fixed_point_stake_math(),
            );
        }
        for pubkey in tombstones {
            cache.apply_tombstone(
                &pubkey,
                self.new_warmup_cooldown_rate_epoch(),
                self.use_fixed_point_stake_math(),
            );
        }
        let expected_epoch = self.epoch_ctx().epoch;
        if let Some(blob) = checkpoint_blob {
            let durable_stake_history =
                read_sysvar::<StakeHistory>(&self.store, &sysvar::stake_history::id());
            cache.restore_checkpoint(
                blob,
                self.current_slot(),
                expected_epoch,
                &durable_stake_history,
                self.new_warmup_cooldown_rate_epoch(),
                self.use_fixed_point_stake_math(),
            )?;
        } else {
            if cache.epoch() != expected_epoch {
                return Err(format!(
                    "durable Clock epoch {expected_epoch} differs from manifest stake-cache \
                     epoch {} but checkpoint section {} is absent",
                    cache.epoch(),
                    crate::stakes::CHECKPOINT_SECTION,
                ));
            }
            cache.refresh_delegated_stakes(
                self.new_warmup_cooldown_rate_epoch(),
                self.use_fixed_point_stake_math(),
            );
        }
        self.stakes_cache_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// True only when a cache was supplied and its durable delta has been folded.
    pub fn stakes_cache_ready(&self) -> bool {
        self.stakes_cache.is_some() && self.stakes_cache_ready.load(Ordering::Acquire)
    }

    /// Current `(vote_accounts, stake_accounts)` cache counts for startup logs
    /// and future epoch-boundary preflight.
    pub fn stakes_cache_counts(&self) -> Option<(usize, usize)> {
        self.stakes_cache
            .as_ref()
            .map(|cache| (cache.vote_account_count(), cache.stake_account_count()))
    }

    #[cfg(test)]
    pub(crate) fn cached_stake_for_test(&self, key: &Pubkey) -> Option<AccountSharedData> {
        self.ready_stakes_cache()?
            .stake_accounts()
            .get(key)
            .map(|(account, _)| account.clone())
    }

    /// Agave does not serialize its million-entry partitioned reward plan in a
    /// snapshot. It reconstructs the remaining stake rewards from the durable
    /// active EpochRewards sysvar, the restored StakesCache, and frozen epoch
    /// vote-account snapshots (`recalculate_partitioned_rewards_if_active`).
    pub fn restore_partitioned_rewards_if_active(&self) -> Result<(), String> {
        assert!(
            !self.is_speculative(),
            "reward restore during retained execution"
        );
        let epoch_rewards_id = sysvar::epoch_rewards::id();
        let epoch_rewards = self
            .store
            .get(&epoch_rewards_id)
            .map_err(|error| format!("read EpochRewards sysvar: {error}"))?
            .map(|account| {
                bincode::deserialize::<EpochRewards>(account.account.data())
                    .map_err(|error| format!("deserialize EpochRewards sysvar: {error}"))
            })
            .transpose()?;
        let Some(epoch_rewards) = epoch_rewards else {
            *self.branch.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
            return Ok(());
        };
        if !epoch_rewards.active {
            *self.branch.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
            return Ok(());
        }

        let cache = self.ready_stakes_cache().ok_or_else(|| {
            "active EpochRewards requires a restored replay stake cache".to_string()
        })?;
        let source = self.epoch_source.as_ref().ok_or_else(|| {
            "active EpochRewards requires frozen epoch vote-account snapshots".to_string()
        })?;
        let feature_set = self.epoch_ctx().feature_set.clone();
        let current_epoch = cache.epoch();
        let rewarded_epoch = current_epoch.saturating_sub(1);
        let distribution_epoch = self
            .epoch_schedule
            .get_leader_schedule_epoch(self.current_slot());
        let distribution_accounts =
            source
                .epoch_vote_accounts(distribution_epoch)
                .ok_or_else(|| {
                    format!(
                        "active EpochRewards lacks frozen distribution vote accounts for epoch \
                     {distribution_epoch}"
                    )
                })?;
        let distribution_vote_accounts: HashMap<Pubkey, VoteAccount> = distribution_accounts
            .into_iter()
            .map(|(pubkey, account)| {
                VoteAccount::try_from(account)
                    .map(|vote_account| (pubkey, vote_account))
                    .map_err(|_| {
                        format!(
                            "invalid frozen distribution vote account {pubkey} for epoch \
                             {distribution_epoch}"
                        )
                    })
            })
            .collect::<Result<_, _>>()?;

        let commission_in_bps =
            feature_set.is_active(&agave_feature_set::commission_rate_in_basis_points::id());
        let custom_commission_collector =
            feature_set.is_active(&agave_feature_set::custom_commission_collector::id());
        let commissions_for = |epoch: Epoch| -> Result<HashMap<Pubkey, u16>, String> {
            source
                .epoch_vote_accounts(epoch)
                .unwrap_or_default()
                .into_iter()
                .map(|(pubkey, account)| {
                    VoteAccount::try_from(account)
                        .map(|vote_account| {
                            (
                                pubkey,
                                rewards::commission_bps(
                                    vote_account.vote_state_view(),
                                    commission_in_bps,
                                ),
                            )
                        })
                        .map_err(|_| {
                            format!(
                                "invalid frozen commission vote account {pubkey} for epoch {epoch}"
                            )
                        })
                })
                .collect()
        };
        let delay_commission =
            feature_set.is_active(&agave_feature_set::delay_commission_updates::id());
        let snapshot_commissions = if delay_commission {
            commissions_for(rewarded_epoch)?
        } else {
            HashMap::new()
        };
        let rewarded_commissions = if delay_commission {
            commissions_for(current_epoch)?
        } else {
            HashMap::new()
        };

        let point_value = PointValue {
            rewards: epoch_rewards.total_rewards,
            points: epoch_rewards.total_points,
        };
        let history = cache.history();
        let new_rate = feature_set.new_warmup_cooldown_rate_epoch(&self.epoch_schedule);
        let use_fixed_point_stake_math =
            feature_set.is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id());
        // SIMD-0392 restore parity (agave `recalculate_stake_rewards` →
        // `redeem_delegation_rewards` reads the same feature flags and the
        // restored bank's rent): the recalculated item set must reproduce the
        // fresh calculation exactly, or the resumed distribution diverges.
        let adjust_delegations_for_rent =
            feature_set.is_active(&agave_feature_set::relax_post_exec_min_balance_check::id());
        let rent = self.epoch_ctx().rent.clone();
        let mut all_stake_rewards = Vec::new();
        for (stake_pubkey, (account, state)) in cache.stake_accounts() {
            let StakeStateV2::Stake(_meta, stake, _flags) = &state else {
                continue;
            };
            let vote_pubkey = stake.delegation.voter_pubkey;
            let Some(vote_account) = distribution_vote_accounts.get(&vote_pubkey) else {
                // SIMD-0392 adjustment-only item for a vote account absent from
                // the distribution snapshot (Bank::redeem_delegation_rewards) —
                // identical to the fresh-boundary branch.
                if adjust_delegations_for_rent {
                    let status = crate::stakes::delegation_activation_status(
                        &stake.delegation,
                        rewarded_epoch,
                        &history,
                        new_rate,
                        use_fixed_point_stake_math,
                    );
                    if rewards::delegation_may_need_adjustment(
                        stake.delegation.stake,
                        stake.delegation.stake,
                        account.lamports(),
                        rent.minimum_balance(account.data().len()),
                        status,
                    ) {
                        all_stake_rewards.push(StakeRewardItem {
                            stake_pubkey,
                            new_stake: *stake,
                            stake_reward: 0,
                            commission_bps: (!custom_commission_collector).then_some(0),
                        });
                    }
                }
                continue;
            };
            let vote_state = vote_account.vote_state_view();
            let commission_bps = if delay_commission {
                rewards::delayed_commission_bps(
                    &snapshot_commissions,
                    &rewarded_commissions,
                    &vote_pubkey,
                    rewards::commission_bps(vote_state, commission_in_bps),
                )
            } else {
                rewards::commission_bps(vote_state, commission_in_bps)
            };
            let Some(redeemed) = rewards::redeem_rewards(
                &state,
                commission_bps,
                DelegatedVoteState::from(vote_state),
                rewards::CalculationEnvironment {
                    rewarded_epoch,
                    point_value: &point_value,
                    stake_history: &history,
                    new_rate_activation_epoch: new_rate,
                    commission_rate_in_basis_points: commission_in_bps,
                    adjust_delegations_for_rent,
                    use_fixed_point_stake_math,
                },
                account.lamports(),
                rent.minimum_balance(account.data().len()),
            ) else {
                continue;
            };
            all_stake_rewards.push(StakeRewardItem {
                stake_pubkey,
                new_stake: redeemed.stake,
                stake_reward: redeemed.staker_rewards,
                commission_bps: (!custom_commission_collector).then_some(commission_bps),
            });
        }

        let num_partitions = usize::try_from(epoch_rewards.num_partitions)
            .map_err(|_| "EpochRewards num_partitions does not fit usize".to_string())?;
        if num_partitions == 0 {
            return Err("active EpochRewards has zero partitions".into());
        }
        let distribution_end = epoch_rewards
            .distribution_starting_block_height
            .checked_add(epoch_rewards.num_partitions)
            .ok_or_else(|| "EpochRewards distribution block-height overflow".to_string())?;
        let next_block_height = self.block_height().saturating_add(1);
        if next_block_height < epoch_rewards.distribution_starting_block_height
            || next_block_height >= distribution_end
        {
            return Err(format!(
                "active EpochRewards range [{}, {distribution_end}) does not contain next block \
                 height {next_block_height}",
                epoch_rewards.distribution_starting_block_height,
            ));
        }
        let partitions = rewards::hash_rewards_into_partitions(
            all_stake_rewards
                .iter()
                .enumerate()
                .map(|(index, reward)| (index, reward.stake_pubkey)),
            &epoch_rewards.parent_blockhash,
            num_partitions,
        );
        let remaining_rewards = all_stake_rewards.len();
        *self.branch.reward_status.lock().unwrap() =
            crate::rewards::RewardStatus::Active(crate::rewards::ActiveRewards {
                plan: Arc::new(crate::rewards::RewardPlan {
                    distribution_starting_block_height: epoch_rewards
                        .distribution_starting_block_height,
                    parent_blockhash: epoch_rewards.parent_blockhash,
                    num_partitions,
                    all_stake_rewards,
                    partitions: std::sync::OnceLock::from(partitions),
                    total_points: epoch_rewards.total_points,
                    total_rewards: epoch_rewards.total_rewards,
                    retention: Mutex::default(),
                }),
                distributed_rewards: epoch_rewards.distributed_rewards,
            });
        tracing::info!(
            current_epoch,
            rewarded_epoch,
            distribution_epoch,
            remaining_rewards,
            num_partitions,
            next_block_height,
            "restored active partitioned epoch rewards",
        );
        Ok(())
    }

    /// Compute and install branch-local RAM epoch state between banks. No shared
    /// catalog, sigverify, file, or checkpoint-reference publication occurs here.
    /// `prepare_slot` applies the boundary account writes. Unsupported features
    /// and missing inherited contexts return false; invalid prepared inputs are
    /// hard errors. Root integration must call `publish_rooted_epoch_artifacts`.
    pub fn advance_epoch(&self, boundary_slot: Slot) -> Result<bool, String> {
        if !self.is_speculative() {
            self.store
                .require_canonical_authority()
                .map_err(|e| e.to_string())?;
        }
        let result = self.advance_epoch_inner(boundary_slot);
        if matches!(result, Ok(false) | Err(_)) && !self.is_speculative() {
            self.abort_bank()?;
        }
        result
    }

    fn advance_epoch_inner(&self, boundary_slot: Slot) -> Result<bool, String> {
        let new_epoch = self.epoch_schedule.get_epoch(boundary_slot);
        let old_context = self.epoch_ctx();
        if new_epoch <= old_context.epoch {
            return Ok(new_epoch == old_context.epoch);
        }
        if !self.stakes_cache_ready() {
            return Ok(false);
        }
        let Some(source) = self.epoch_source.clone() else {
            return Ok(false);
        };
        let Some(bank_epoch) = old_context.frozen_epochs.get(&new_epoch) else {
            return Ok(false);
        };
        let (stakes, prepared_context) =
            source.prepare_epoch(new_epoch, &bank_epoch.vote_accounts)?;
        if prepared_context.fingerprint() != bank_epoch.context.fingerprint() {
            return Err(format!(
                "prepared epoch {new_epoch} differs from the inherited frozen context"
            ));
        }

        // Generation is keyed by the leader-schedule epoch, exactly as agave
        // POPULATES epoch_stakes (bank.rs:1440-1441 `new_from_parent` →
        // `update_epoch_stakes(get_leader_schedule_epoch(slot))`). The SVM READ
        // below uses the unconditional `new_epoch + 1` (bank.rs:5277-5284); the
        // two agree on any schedule with `leader_schedule_slot_offset ==
        // slots_per_epoch` (mainnet), and a schedule where they diverge fails
        // loud at the read rather than silently substituting a context.
        let leader_schedule_epoch = self.epoch_schedule.get_leader_schedule_epoch(boundary_slot);
        let svm_stakes_epoch = new_epoch.saturating_add(1);
        let bank_stakes = bank_epoch.context.clone();
        let (feature_set, pending_features) = features::compute_feature_set_from(
            &old_context.feature_set,
            |key| self.active_view(key, boundary_slot),
            boundary_slot,
            true,
        );
        // `active_feature_set_with_pending` includes gates activating at this
        // boundary, so one check covers both pending and already-active
        // Alpenglow. It is the sole feature scope limit; every Tower-era
        // transition class is ported.
        if feature_set.is_active(&agave_feature_set::alpenglow::id()) {
            tracing::warn!(
                new_epoch,
                boundary_slot,
                pending = pending_features.contains(&agave_feature_set::alpenglow::id()),
                "Alpenglow consensus + block-format transition is unsupported",
            );
            return Ok(false);
        }
        if !pending_features.is_empty() {
            tracing::info!(
                new_epoch,
                boundary_slot,
                ?pending_features,
                "epoch boundary will activate pending features (generic gate-account write)",
            );
        }
        let new_warmup_cooldown_rate_epoch =
            feature_set.new_warmup_cooldown_rate_epoch(&self.epoch_schedule);
        let use_fixed_point_stake_math =
            feature_set.is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id());
        // Feature activation precedes reward and epoch-stakes calculation
        // (agave process_new_epoch, bank.rs:1749-1774), so VAT's balance floor
        // sees this boundary's post-activation rent.
        let rent_updates =
            solana_runtime::sysvar_updates::rent_activation_updates(&old_context.rent, |id| {
                pending_features.contains(id)
            });
        let rent = rent_updates.last().unwrap_or(&old_context.rent).clone();
        let cache = self
            .stakes_cache
            .as_ref()
            .expect("stakes_cache_ready requires a cache");
        let (stake_history, vote_accounts, delegated_stakes) = cache.calculate_activated_stake(
            new_epoch,
            new_warmup_cooldown_rate_epoch,
            use_fixed_point_stake_math,
        );
        let boundary_vote_accounts =
            if feature_set.is_active(&agave_feature_set::validator_admission_ticket::id()) {
                let minimum_vote_account_balance = rent.minimum_balance(VoteStateV4::size_of())
                    + if feature_set.is_active(&agave_feature_set::alpenglow::id()) {
                        VAT_TO_BURN_PER_EPOCH
                    } else {
                        0
                    };
                crate::stakes::clone_and_filter_vote_accounts_for_vat(
                    &vote_accounts,
                    MAX_ALPENGLOW_VOTE_ACCOUNTS,
                    minimum_vote_account_balance,
                )
            } else {
                vote_accounts.clone()
            };
        let mut frozen_epochs = (*old_context.frozen_epochs).clone();
        let publish_epoch = !frozen_epochs.contains_key(&leader_schedule_epoch);
        if publish_epoch {
            let frozen_vote_accounts = boundary_vote_accounts
                .iter()
                .map(|(&pubkey, (stake, vote_account))| {
                    (pubkey, (*stake, vote_account.account().clone()))
                })
                .collect();
            let (_, context) =
                source.prepare_epoch(leader_schedule_epoch, &frozen_vote_accounts)?;
            frozen_epochs.insert(
                leader_schedule_epoch,
                Arc::new(BranchEpoch {
                    context,
                    vote_accounts: frozen_vote_accounts,
                    generated_at: Some(boundary_slot),
                    published: AtomicBool::new(false),
                }),
            );
            // Pinned Bank::update_epoch_stakes retains five leader epochs.
            frozen_epochs.retain(|&epoch, _| epoch >= leader_schedule_epoch.saturating_sub(4));
        }
        // Agave `current_epoch_stakes()`: the unconditional `epoch + 1` read
        // (bank.rs:5277-5284). After a successful publication of the
        // leader-schedule epoch this must exist on a mainnet-shaped schedule;
        // its absence is an internal consistency failure (or a warmup/offset
        // schedule bm does not support), never a clean scope limit.
        let Some(svm_epoch) = frozen_epochs.get(&svm_stakes_epoch) else {
            return Err(format!(
                "epoch stake catalog lacks the SVM epoch {svm_stakes_epoch} (= new epoch \
                 {new_epoch} + 1) context after successful publication of leader-schedule \
                 epoch {leader_schedule_epoch}"
            ));
        };
        let svm_stakes = svm_epoch.context.clone();
        cache.activate_epoch(new_epoch, stake_history, vote_accounts, delegated_stakes);
        let svm_feature_set = feature_set.runtime_features();
        let sanitize = derive_sanitize(&feature_set);

        // Keep the inherited current environment and epoch prediction until
        // prepare_slot has run migrations. Native process_new_epoch installs
        // the post-activation environment only after begin_partitioned_rewards.

        // Update replay-side BANK epoch stakes, reseed the WS1 vote-timestamp map
        // for that vote set, and extend the fee-recipient leader map. The SVM
        // context remains deliberately distinct below.
        {
            let epoch_stakes: HashMap<Pubkey, (u64, ())> = bank_stakes
                .stakes()
                .iter()
                .map(|(vote_pubkey, stake)| (*vote_pubkey, (*stake, ())))
                .collect();
            let vote_timestamps = cache
                .vote_accounts()
                .iter()
                .filter_map(|(pubkey, (_, vote))| {
                    if !epoch_stakes.contains_key(pubkey) {
                        return None;
                    }
                    let timestamp = vote.vote_state_view().last_timestamp();
                    Some((*pubkey, (timestamp.slot, timestamp.timestamp)))
                })
                .collect();
            let mut bh = lock_recover(&self.branch.bankhash);
            bh.epoch_stakes = epoch_stakes;
            bh.vote_timestamps = vote_timestamps;
            let mut leaders = (*bh.leaders).clone();
            leaders.extend(stakes.leaders);
            let first_retained_slot = self
                .epoch_schedule
                .get_first_slot_in_epoch(leader_schedule_epoch.saturating_sub(4));
            leaders.retain(|slot, _| *slot >= first_retained_slot);
            bh.leaders = Arc::new(leaders);
        }

        // Rent + inflation transitions for features newly activating at this
        // boundary (Bank::compute_and_apply_new_feature_activations); both carry forward unchanged
        // otherwise — a no-op on current mainnet. The new values are installed
        // in the epoch context BEFORE `prepare_slot` runs the boundary block,
        // so the reward calculation and the rent sysvar write (which land in
        // that block) observe the post-activation state, exactly agave's
        // activation-first ordering (Bank::process_new_epoch in runtime/src/bank.rs).
        let inflation = features::inflation_after_activations(&pending_features, &feature_set)
            .unwrap_or(self.epoch_ctx().inflation);
        // Rebuild the slot-parameter archive with the post-activation feature
        // set, preserving the slot-0 baseline (agave `refresh_slot_params`,
        // Bank::compute_and_apply_new_feature_activations refreshes at each boundary). A
        // slot-time gate activated at this boundary becomes effective at the
        // first slot of the NEXT epoch; consumers look params up per slot, so
        // no further action is needed for the flip itself.
        let slot_params = Arc::new(SlotParamsArchive::new(
            &feature_set,
            &self.epoch_schedule,
            self.epoch_ctx().slot_params.baseline_params(),
        ));
        let boundary_vote_accounts = Arc::new(boundary_vote_accounts);
        let ctx = EpochContext {
            frozen_epochs: Arc::new(frozen_epochs),
            retention: Mutex::default(),
            pending_features,
            rent_updates,
            epoch: new_epoch,
            feature_set: Arc::new(feature_set),
            svm_feature_set,
            sanitize: Arc::new(sanitize),
            bank_stakes,
            svm_stakes,
            rent,
            inflation,
            boundary_vote_accounts: Some(boundary_vote_accounts.clone()),
            vat_burn_vote_accounts: publish_epoch.then_some(boundary_vote_accounts),
            block_revenue_collectors: std::sync::OnceLock::new(),
            new_warmup_cooldown_rate_epoch,
            slot_params: slot_params.clone(),
        };
        *self.epoch.write().unwrap() = Arc::new(ctx);
        // Keep the sysvars' piecewise timestamp math on the rebuilt archive.
        self.branch
            .sysvars
            .lock()
            .unwrap()
            .update_slot_params(slot_params);

        // Shared catalogs, sigverify and durable artifact references are updated
        // only by the explicit rooted publication seam, never by RAM computation.

        tracing::info!(
            new_epoch,
            boundary_slot,
            leader_schedule_epoch,
            bank_epoch_total_stake = self.epoch_ctx().bank_stakes.total_stake().get(),
            svm_epoch_total_stake = self.epoch_ctx().svm_stakes.total_stake().get(),
            "advanced replay across the epoch boundary",
        );
        Ok(true)
    }

    /// Root integration seam for the canonical workspace. The caller must first
    /// authorize this exact (slot, bank hash) as an applied cluster root. Merely
    /// freezing or selecting a bank never authorizes artifact publication.
    pub fn publish_rooted_epoch_artifacts(&self, slot: Slot, hash: Hash) -> Result<(), String> {
        if self.is_speculative()
            || slot > self.applied_root()
            || self.bank_hash_at(slot) != Some(hash)
        {
            return Err(
                "epoch artifact publication requires an exact applied canonical root".into(),
            );
        }
        self.publish_epoch_context(&self.epoch_ctx(), slot)
    }

    /// Root integration for an explicitly retained bank, including roots older
    /// than the canonical hash ring. `root` must come from the feed's verified
    /// root decision, not from the candidate itself. This publishes artifacts
    /// only; it does not adopt the bank or promote its account delta.
    pub(crate) fn publish_retained_root_epoch_artifacts(
        &self,
        bank: &FrozenBank,
        root: (Slot, Hash),
    ) -> Result<(), String> {
        if self.is_speculative()
            || !Arc::ptr_eq(&self.identity, &bank.driver_id)
            || root != (bank.id.slot, bank.hash)
            || root.0 != self.applied_root()
        {
            return Err(
                "epoch artifact publication requires the exact applied retained root".into(),
            );
        }
        self.publish_epoch_context(&bank.state.epoch, root.0)
    }

    fn publish_epoch_context(&self, context: &EpochContext, slot: Slot) -> Result<(), String> {
        let Some(source) = &self.epoch_source else {
            return Ok(());
        };
        for (&epoch, data) in context.frozen_epochs.iter() {
            if data.generated_at.is_some_and(|boundary| boundary <= slot)
                && !data.published.load(Ordering::Acquire)
            {
                if self
                    .epoch_stake_catalog
                    .get(epoch)
                    .is_some_and(|existing| existing.fingerprint() != data.context.fingerprint())
                {
                    return Err(format!(
                        "rooted epoch {epoch} conflicts with published context"
                    ));
                }
                // Source publication validates the full raw account artifact,
                // not just the stake/authorized-voter context fingerprint.
                source.publish_epoch(epoch, data.vote_accounts.clone())?;
                data.published.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    /// Clone the current epoch context (a cheap `Arc` bump). Readers use this so
    /// concurrent handler-thread executes never contend on the epoch lock; the
    /// boundary swap takes the write lock between slots.
    fn epoch_ctx(&self) -> Arc<EpochContext> {
        self.epoch.read().unwrap().clone()
    }

    fn new_warmup_cooldown_rate_epoch(&self) -> Option<Epoch> {
        self.epoch_ctx().new_warmup_cooldown_rate_epoch
    }

    fn use_fixed_point_stake_math(&self) -> bool {
        self.epoch_ctx()
            .feature_set
            .is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id())
    }

    /// Current running total lamport supply (capitalization).
    pub fn capitalization(&self) -> u64 {
        self.branch.capitalization.load(Ordering::Relaxed)
    }

    /// Current running block height (produced blocks since genesis).
    pub fn block_height(&self) -> u64 {
        self.branch.block_height.load(Ordering::Relaxed)
    }

    /// The newest registered blockhash (front of the recency window), if any —
    /// the value agave's `bank.last_blockhash()` returns at the frontier. The
    /// window is empty only before the first slot of a pristine chain.
    pub fn last_blockhash(&self) -> Option<Hash> {
        self.branch
            .recent_blockhashes
            .lock()
            .unwrap()
            .front()
            .copied()
    }

    /// The full recency window, newest-first (front ==
    /// [`ReplayDriver::last_blockhash`]). Holds up to `MAX_PROCESSING_AGE + 1`
    /// hashes — the same window the check stage validates against
    /// (`age <= MAX_PROCESSING_AGE`). Read once at startup to seed the
    /// bridge view; the live path keeps using `last_blockhash()`/the mutex
    /// directly.
    pub fn recent_blockhash_window(&self) -> Vec<Hash> {
        self.branch
            .recent_blockhashes
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect()
    }

    /// Cumulative WS1 vote-timestamp-filter nanoseconds since the last call,
    /// swapped to 0. Emitted at the feed's metrics cadence.
    pub fn take_vote_timestamp_ns(&self) -> u64 {
        self.branch.vote_timestamp_ns.swap(0, Ordering::Relaxed)
    }

    /// Sanitize parameters derived from the real active feature set (reserved
    /// keys + instruction-limit flags), consumed by the feed's transaction
    /// sanitization so it matches agave's replay sanitize call site.
    pub fn sanitize_params(&self) -> Arc<SanitizeParams> {
        self.epoch_ctx().sanitize.clone()
    }

    /// PoH constants for agave's `verify_ticks`: `ticks_per_slot` is the
    /// genesis constant; `hashes_per_tick` is looked up per slot from the
    /// historical slot-parameter archive (agave `Bank::hashes_per_tick()`,
    /// whose field flips at the effective epoch boundary,
    /// `Bank::apply_slot_time_persistent_changes` in runtime/src/bank.rs).
    pub fn tick_params(&self, slot: Slot) -> (u64, Option<u64>) {
        let hashes_per_tick = self.hashes_per_tick_enabled.then(|| {
            self.epoch_ctx()
                .slot_params
                .params_at_slot(slot)
                .hashes_per_tick()
                .expect("enabled PoH hashing has a per-slot hash count")
        });
        (self.ticks_per_slot, hashes_per_tick)
    }

    /// If `slot` is beyond the currently installed driver epoch, return its
    /// epoch. The feed then runs boundary preflight and either advances exactly
    /// once for the selected produced child or clean-halts before taking it.
    pub fn epoch_beyond_support(&self, slot: Slot) -> Option<u64> {
        let epoch = self.epoch_schedule.get_epoch(slot);
        (epoch > self.epoch_ctx().epoch).then_some(epoch)
    }

    /// Build an ALT loader for `slot` (== agave's `ancestors.max_slot()`),
    /// snapshotting the current SlotHashes sysvar (synthesized by `prepare_slot`)
    /// so the table activation/cooldown checks see the right slot state. Built
    /// once per slot; the `Arc<SlotHashes>` makes per-tx clones cheap.
    pub fn address_loader(&self, slot: Slot) -> StoreAddressLoader {
        let slot_hashes = Arc::new(self.branch.sysvars.lock().unwrap().slot_hashes_snapshot());
        let loader = StoreAddressLoader::new(self.store.clone(), slot, slot_hashes);
        match self.active_scratch() {
            Some(scratch) => loader.with_scratch(scratch),
            None => loader,
        }
    }

    pub fn current_slot(&self) -> Slot {
        self.branch.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.branch.slot.store(slot, Ordering::Relaxed);
    }

    /// Root-advance of the program cache at commit — bm's port of agave's
    /// `BankForks::set_root` → `Bank::prune_program_cache`
    /// (runtime/src/bank_forks.rs:542, runtime/src/bank.rs:1644-1657):
    /// reroot the global cache's `latest_root_slot` to the committed slot
    /// and prune orphan-fork deployments, so committed deployments answer
    /// `extract` via the `deployment_slot <= latest_root_slot` fast path
    /// instead of the fork-graph fallback (structural defense beyond the
    /// seeded-edge fix: the fallback is no longer load-bearing for the
    /// committed chain). Without this, the cache's root stays at the
    /// snapshot slot for the process lifetime.
    ///
    /// Deviations from agave, deliberate: the `epoch_boundary_preparation`
    /// reroot/environment prune stays with the epoch-swap work (`None`
    /// here prunes orphans only — agave's reroot returns `Some` only at an
    /// epoch boundary), and bm's single committed chain needs no
    /// `BankForks` fan-in. Called from the feed's commit housekeeping
    /// AFTER `fork_graph.set_root` (agave prunes with the graph already
    /// reroot'd), where no execution is in flight — the same feed-thread
    /// serialization the per-slot processor swap already relies on.
    pub fn reroot_program_cache(&self, root_slot: Slot) {
        let processor = self.processor.read().unwrap();
        let graph = self.fork_graph.read().unwrap();
        processor
            .global_program_cache
            .write()
            .unwrap()
            .prune(root_slot, None, &graph);
    }

    /// Pinned Bank::prune_program_cache, using the actual root's environment,
    /// not the potentially newer canonical workspace. Frozen private caches
    /// remain independent; this only reroots the shared canonical cache.
    pub fn reroot_program_cache_at(&self, root: &FrozenBank) {
        assert!(Arc::ptr_eq(&self.identity, &root.driver_id));
        assert!(!self.is_speculative());
        let processor = self.processor.read().unwrap();
        let crossed = processor
            .epoch_boundary_preparation
            .write()
            .unwrap()
            .reroot(root.state.epoch.epoch)
            .is_some();
        let environment = crossed.then(|| root.state.runtime_environment.clone());
        let graph = self.fork_graph.read().unwrap();
        processor
            .global_program_cache
            .write()
            .unwrap()
            .prune(root.id.slot, environment, &graph);
    }

    /// Cheap exact snapshot of the branch-local scalars (Phase 2
    /// observer-bank groundwork): the values a speculative observer bank
    /// freezes at creation from its parent. See
    /// [`crate::observer::BankScalars`].
    pub fn branch_scalars(&self) -> crate::observer::BankScalars {
        crate::observer::BankScalars {
            capitalization: self.branch.capitalization.load(Ordering::Relaxed),
            block_height: self.branch.block_height.load(Ordering::Relaxed),
            slot: self.branch.slot.load(Ordering::Relaxed),
            recent_blockhashes: self.branch.recent_blockhashes.lock().unwrap().clone(),
        }
    }

    /// The bank hash at the chain head (highest chained slot), so the feed seeds
    /// its oracle from the slot replay resumes at. On a pristine start the chain
    /// holds exactly the snapshot slot, so the head IS the snapshot slot + its
    /// manifest hash; on resume it is the checkpoint slot + its persisted hash.
    /// Cluster votes (which lag, near the tip) cross-check against this head.
    pub fn chain_head(&self) -> (Slot, Hash) {
        let bh = lock_recover(&self.branch.bankhash);
        bh.bank_hashes
            .iter()
            .max_by_key(|(s, _)| **s)
            .map(|(s, h)| (*s, *h))
            .expect("bank-hash chain is seeded with at least the snapshot/checkpoint slot")
    }

    /// Frozen `(vote_pubkey → delegated_stake)` + total active stake for the bank
    /// epoch E, feeding the oracle's + fork choice's stake-weighted
    /// DUPLICATE_THRESHOLD check. This deliberately does not use Agave's
    /// leader-schedule-epoch `current_epoch_stakes()` SVM context.
    pub fn epoch_stake_weights(&self) -> (HashMap<Pubkey, u64>, u64) {
        let ec = self.epoch_ctx();
        (
            ec.bank_stakes.stakes().as_ref().clone(),
            ec.bank_stakes.total_stake().get(),
        )
    }

    pub fn epoch_stake_catalog(&self) -> EpochStakeCatalog {
        self.epoch_stake_catalog.clone()
    }

    /// The committed chain's hash at `slot` (shadow-selector seed/parent
    /// keys; `None` outside the retained chain window).
    pub fn bank_hash_at(&self, slot: Slot) -> Option<Hash> {
        let bh = lock_recover(&self.branch.bankhash);
        bh.bank_hashes.get(&slot).copied()
    }

    /// The driver's epoch schedule (shadow selector).
    pub fn epoch_schedule(&self) -> EpochSchedule {
        self.epoch_schedule.clone()
    }

    /// Synthesize the per-slot sysvars for `slot`, mix them into the lattice,
    /// advance the SVM processor to this slot, and refresh the sysvar cache —
    /// BEFORE the slot's transactions execute (mirrors agave's
    /// `prepare_for_block_execution` / sysvar updates in `new_from_parent`).
    pub fn prepare_slot(&self, slot: Slot, parent_slot: Slot) -> Result<(), OverlayError> {
        if !self.is_speculative() {
            self.store.require_canonical_authority()?;
        }
        let (id, parent) = self
            .branch
            .execution
            .lock()
            .unwrap()
            .expect("prepare requires registered exact bank");
        assert_eq!(
            (id.slot, parent),
            (slot, Some(parent_slot)),
            "begin_bank must precede prepare_slot with exact parent"
        );
        if self.is_speculative() {
            let epoch = self.epoch_ctx().epoch;
            assert_eq!(
                self.epoch_schedule.get_epoch(slot),
                epoch,
                "speculative epoch transition"
            );
            self.active_fork_graph
                .lock()
                .unwrap()
                .as_ref()
                .expect("private processor graph missing")
                .write()
                .unwrap()
                .insert_edge(slot, parent_slot);
        }
        // Fresh private write view for the slot BEFORE anything can write:
        // every subsequent write this slot (sysvars, rewards, SVM groups)
        // stages here. Production freezes retained views and `observer_root`
        // commits the selected root path. Legacy `promote_scratch` uses this same
        // allocation point; no leftover scratch may be silently replaced.
        {
            let mut scratch = self.active_scratch.lock().unwrap();
            assert!(
                scratch.is_none(),
                "prepare_slot({slot}) with an unpromoted scratch"
            );
            let mut live = crate::observer::SpeculativeScratch::for_bank(
                self.store.clone(),
                slot,
                self.is_speculative(),
            );
            if let Some(parent) = self.active_parent.lock().unwrap().clone() {
                live = live.with_parent(parent);
            }
            let live = Arc::new(live);
            tracing::debug!(
                slot,
                scratch_id = live.id(),
                speculative = live.is_speculative(),
                "scratch prepared"
            );
            *scratch = Some(live);
            self.replay_started.store(true, Ordering::Release);
        }
        self.begin_slot();
        // Fresh block-cost trackers per slot — agave banks own one per bank
        // (`Bank::new` → `CostTracker::default()`), then immediately apply
        // the slot's era limits
        // (`Bank::apply_cost_tracker_limits_for_active_features` in runtime/src/bank.rs;
        // `SlotParams::cost_limits` → `set_limits`). Pinned `CostTrackerLimits::default`
        // uses MAX_BLOCK_UNITS = 60M (cost-model/src/block_cost_limits.rs).
        // Historical observation under an older default: ~59.8M block cost
        // exceeded the then-48M cap. It does not describe the current default;
        // the effective archived limits remain the admission envelope.
        {
            let ec = self.epoch_ctx();
            let limits = ec
                .slot_params
                .params_at_slot(slot)
                .cost_limits(ec.feature_set.is_active(&raise_block_limits_to_100m::id()));
            let mut tracker = self.branch.cost_tracker.lock().unwrap();
            *tracker = CostTracker::default();
            tracker.set_limits(limits);
            let mut actual = self.branch.actual_cost_tracker.lock().unwrap();
            *actual = CostTracker::default();
            actual.set_limits(limits);
        }
        self.branch
            .actual_cost_exceeded
            .store(false, Ordering::Relaxed);
        let epoch = self.epoch_schedule.get_epoch(slot);
        let parent_epoch = self.epoch_schedule.get_epoch(parent_slot);

        // Agave constructs the child processor at (slot, epoch) before any
        // boundary transition or bank-construction account write.
        {
            let mut guard = self.processor.write().unwrap();
            let advanced = guard.new_from(slot, epoch);
            *guard = advanced;
        }

        // Epoch-boundary partitioned rewards (agave `process_new_epoch`'s
        // `begin_partitioned_rewards` + `distribute_partitioned_epoch_rewards`, run
        // in `_new_from_parent` BEFORE the slot's txs). At the first slot of a new
        // epoch, compute + pay commissions + create the EpochRewards sysvar; then
        // every block pays one partition. Reward writes fold into THIS slot's
        // lattice delta (order-independent), read pre-tx account state. The epoch
        // context was already swapped by canonical preflight or the retained
        // execution scope. Sigverify publication belongs to root integration.
        //
        // Feature activation is the FIRST boundary action (agave
        // Pinned `Bank::process_new_epoch` in runtime/src/bank.rs runs
        // `compute_and_apply_new_feature_activations` before the stake/reward
        // machinery at :1753-1786): a feature activating at this boundary gates
        // the reward math computed moments later. bm reads that gating through
        // the epoch context's feature set — already swapped post-activation by
        // `advance_epoch` — so the account WRITES land here, in the boundary
        // block, before any transaction can observe the gate accounts.
        if epoch > parent_epoch {
            self.apply_new_feature_activations(slot)?;
            let ec = self.epoch_ctx();
            if let Some(vote_accounts) = &ec.vat_burn_vote_accounts {
                self.maybe_burn_vat_from_staked_accounts(slot, vote_accounts)?;
            }
            self.begin_partitioned_rewards(
                parent_epoch,
                slot,
                ec.boundary_vote_accounts.as_deref().expect(
                    "advance_epoch must install boundary vote accounts before prepare_slot",
                ),
            )?;
            let (environment, compute_budget) = build_runtime(&ec.svm_feature_set);
            let mut proc = self.processor.write().unwrap();
            proc.set_program_runtime_environment(environment);
            proc.set_execution_cost(compute_budget.to_cost());
        }
        self.distribute_partitioned_epoch_rewards(slot)?;

        // Agave writes SlotHashes, boundary-only StakeHistory, then Clock after
        // epoch processing and this block's partition distribution.
        let mut writes = self.advance_sysvars(slot, parent_slot)?;
        assert_eq!(writes.len(), 2, "SlotSysvars::advance write shape changed");
        let clock = writes.pop().expect("clock write");
        let slot_hashes = writes.pop().expect("SlotHashes write");
        self.store_sysvar_account(slot, slot_hashes.0, slot_hashes.1)?;
        if epoch > parent_epoch {
            self.write_stake_history(slot)?;
        }
        self.store_sysvar_account(slot, clock.0, clock.1)?;
        self.update_last_restart_slot(slot)?;
        self.refresh_sysvar_cache(slot);
        self.prepare_program_environment(slot);
        Ok(())
    }

    fn prepare_program_environment(&self, slot: Slot) {
        let (epoch, index) = self.epoch_schedule.get_epoch_and_slot_index(slot);
        let slots = self.epoch_schedule.get_slots_in_epoch(epoch);
        let preparation_slots =
            (solana_program_runtime::loaded_programs::MAX_LOADED_ENTRY_COUNT as u64).min(slots) / 2;
        let processor = self.processor.read().unwrap();
        let mut preparation = processor.epoch_boundary_preparation.write().unwrap();
        if (preparation.upcoming_epoch > epoch && preparation.upcoming_environment.is_some())
            || index.saturating_add(preparation_slots) < slots
        {
            return;
        }
        let (features, _) = features::compute_feature_set_from(
            &self.epoch_ctx().feature_set,
            |key| self.active_view(key, slot),
            slot,
            true,
        );
        let (environment, _) = build_runtime(&features.runtime_features());
        preparation.upcoming_epoch = epoch.saturating_add(1);
        preparation.programs_to_recompile.clear();
        preparation.upcoming_environment =
            Some(if *environment == *processor.program_runtime_environment {
                processor.program_runtime_environment.clone()
            } else {
                environment
            });
        // Private caches cold-load only this exact branch. Eager recompilation
        // changes cache residency, not execution or deployment environments.
    }

    fn begin_slot(&self) {
        self.branch.oracle_votes.lock().unwrap().clear();
        let mut bh = lock_recover(&self.branch.bankhash);
        bh.fee_collector.reset();
        let parent_signature_count = bh.signature_count;
        bh.fee_governor.derive_child(parent_signature_count);
        bh.signature_count = 0;
        bh.touched.clear();
        bh.slot_initial.clear();
        bh.slot_final.clear();
    }

    /// The generic feature-activation gate-account write, adapted from pinned
    /// agave `Bank::compute_and_apply_new_feature_activations`
    /// (runtime/src/bank.rs): every feature pending at this boundary gets
    /// `activated_at = Some(boundary_slot)` written into its gate account,
    /// staged into THIS slot's lattice fold (parent value via the non-SVM
    /// `apply_writes` capture — agave seeds the same lt-hash parent from
    /// ancestors in Bank::new_from_parent).
    ///
    /// Lamports are unchanged, so there is no capitalization adjustment, and
    /// gate accounts are neither stake nor vote accounts, so the direct
    /// stakes-cache mirror ignores them.
    ///
    /// The reserved-account-keys refresh that follows in agave
    /// (Bank::compute_and_apply_new_feature_activations) is covered structurally: `advance_epoch` rebuilt
    /// sanitize state via `derive_sanitize(post-activation feature_set)`,
    /// whose `ReservedAccountKeys::update_active_set` is the same call.
    fn apply_new_feature_activations(&self, slot: Slot) -> Result<(), OverlayError> {
        // Use exactly the newly activated set selected from this parent, not a
        // second reconstruction that could reconsider already-active gates.
        let pending = self.epoch_ctx().pending_features.clone();
        if pending.is_empty() {
            return Ok(());
        }
        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::with_capacity(pending.len());
        for feature_id in &pending {
            // `advance_epoch` refuses the sole feature scope limit before any
            // account mutation; reaching prepare with it is an invariant bug.
            assert_ne!(
                *feature_id,
                agave_feature_set::alpenglow::id(),
                "pending Alpenglow activation reached boundary prepare"
            );
            // Bank::compute_and_apply_new_feature_activations: a missing or unparseable gate
            // account is skipped (tolerant), and the write lands only if the
            // serialized Feature fits the existing account data.
            if let Some(overlay) = self.active_view(feature_id, slot)? {
                let mut account = overlay.account;
                if let Some(mut feature) =
                    solana_feature_gate_interface::state::from_account(&account)
                {
                    feature.activated_at = Some(slot);
                    if solana_feature_gate_interface::state::to_account(&feature, &mut account)
                        .is_some()
                    {
                        writes.push((*feature_id, account));
                    }
                    tracing::info!(%feature_id, slot, "feature activated");
                }
            }
        }
        self.apply_writes(slot, writes, None)?;

        if features::inflation_after_activations(&pending, &self.epoch_ctx().feature_set).is_some()
        {
            lock_recover(&self.branch.bankhash)
                .fee_governor
                .governor
                .burn_percent = solana_fee_calculator::DEFAULT_BURN_PERCENT;
        }

        // Each step must inherit the balance funded by its predecessor, even
        // though preflight has already installed the final epoch-context rent.
        for rent in &self.epoch_ctx().rent_updates {
            let id = sysvar::rent::id();
            let current = self.active_view(&id, slot)?.map(|entry| entry.account);
            let account = crate::sysvars::sysvar_account(current.as_ref(), rent, rent);
            self.store_sysvar_account(slot, id, account)?;
        }

        // Builtin program transitions (agave
        // `Bank::apply_new_builtin_program_feature_transitions`, runtime/src/bank.rs):
        // per builtin, first the enable, then a configured core-BPF migration;
        // then the stateless-builtin migrations; precompiles are assert-empty
        // at Cargo pin f03c7c3 (guard-tested in `features`).
        //
        // Enables: install each processor entry alongside its hash-bearing
        // ACCOUNT half, before that builtin's migration, as in native
        // `apply_new_builtin_program_feature_transitions` / `add_builtin_account`
        // (Bank::add_builtin). A genuine native-loader-owned account is kept
        // as-is; a squatter is burned + purged (Bank::burn_and_purge_account) and the
        // bogus executable native account (data = name, inherited-lamports
        // fallback 1, INITIAL_RENT_EPOCH) is stored with
        // `store_account_and_update_capitalization`'s delta. The squatter's
        // intermediate zero-lamport store is collapsed into the final account
        // write (state- and lattice-identical: the fold mixes the pre-slot
        // initial out and the final account in).
        //
        // Migrations: agave WARNS AND CONTINUES on a migration/upgrade failure
        // (Bank::apply_new_builtin_program_feature_transitions and
        // Bank::compute_and_apply_new_feature_activations; error-and-continue
        // 5690-5691) — bm reproduces log-and-continue as a DOCUMENTED
        // exception to the hard-error rule (halting where agave proceeds would
        // itself be a divergence), with the
        // `bm_replay_core_bpf_migration_failed_total` counter.
        let allow_prefunded = self
            .epoch_ctx()
            .feature_set
            .is_active(&agave_feature_set::relax_programdata_account_check_migration::id());
        for builtin in BUILTINS {
            if let Some(feature_id) = builtin.enable_feature_id
                && pending.contains(&feature_id)
            {
                let existing = self
                    .active_view(&builtin.program_id, slot)?
                    .map(|o| o.account);
                let genuine = existing
                    .as_ref()
                    .is_some_and(|a| solana_sdk_ids::native_loader::check_id(a.owner()));
                if !genuine {
                    if let Some(account) = &existing {
                        // Malicious squatter at the program id: burn its
                        // lamports (Bank::burn_and_purge_account).
                        self.branch
                            .capitalization
                            .fetch_sub(account.lamports(), Ordering::Relaxed);
                    }
                    let account = AccountSharedData::from(solana_account::Account {
                        // `inherit_specially_retained_account_fields(&None)`:
                        // RENT_UNADJUSTED_INITIAL_BALANCE = 1,
                        // INITIAL_RENT_EPOCH = 0 (Bank::add_builtin_account).
                        lamports: 1,
                        data: builtin.name.as_bytes().to_vec(),
                        owner: solana_sdk_ids::native_loader::id(),
                        executable: true,
                        rent_epoch: 0,
                    });
                    self.branch
                        .capitalization
                        .fetch_add(account.lamports(), Ordering::Relaxed);
                    tracing::info!(
                        name = builtin.name,
                        program_id = %builtin.program_id,
                        slot,
                        "builtin program enabled at epoch boundary"
                    );
                    self.apply_writes(slot, vec![(builtin.program_id, account)], None)?;
                }
                self.processor.read().unwrap().add_builtin(
                    builtin.program_id,
                    ProgramCacheEntry::new_builtin(
                        self.epoch_ctx()
                            .feature_set
                            .activated_slot(&feature_id)
                            .unwrap_or(0),
                        builtin.name.len(),
                        builtin.register_fn,
                    ),
                );
            }
            if let Some(config) = &builtin.core_bpf_migration_config
                && pending.contains(&config.feature_id)
                && let Err(error) = self.migrate_builtin_to_core_bpf(
                    slot,
                    &builtin.program_id,
                    config,
                    allow_prefunded,
                )
            {
                // Bank::apply_new_builtin_program_feature_transitions — warn and continue.
                counter!(crate::metrics::CORE_BPF_MIGRATION_FAILED).increment(1);
                tracing::warn!(
                    name = builtin.name,
                    slot,
                    %error,
                    "failed to migrate builtin to Core BPF (agave warns-and-continues)"
                );
            }
        }
        for stateless in solana_builtins::STATELESS_BUILTINS {
            if let Some(config) = &stateless.core_bpf_migration_config
                && pending.contains(&config.feature_id)
                && let Err(error) = self.migrate_builtin_to_core_bpf(
                    slot,
                    &stateless.program_id,
                    config,
                    allow_prefunded,
                )
            {
                // Bank::apply_new_builtin_program_feature_transitions — warn and continue.
                counter!(crate::metrics::CORE_BPF_MIGRATION_FAILED).increment(1);
                tracing::warn!(
                    name = stateless.name,
                    slot,
                    %error,
                    "failed to migrate stateless builtin to Core BPF \
                     (agave warns-and-continues)"
                );
            }
        }
        // p-token replacement (Bank::compute_and_apply_new_feature_activations) — warn-continue.
        if pending.contains(&agave_feature_set::replace_spl_token_with_p_token::id())
            && let Err(error) = self.upgrade_loader_v2_program_with_loader_v3_program(
                slot,
                &agave_feature_set::replace_spl_token_with_p_token::SPL_TOKEN_PROGRAM_ID,
                &agave_feature_set::replace_spl_token_with_p_token::PTOKEN_PROGRAM_BUFFER,
                allow_prefunded,
            )
        {
            counter!(crate::metrics::CORE_BPF_MIGRATION_FAILED).increment(1);
            tracing::warn!(
                slot,
                %error,
                "failed to replace SPL Token with p-token buffer \
                 (agave warns-and-continues)"
            );
        }
        // Stake v5 and v5.1 Core-BPF upgrades — error-and-continue. These are
        // separate buffers and execute in upstream order if both activate at
        // the same boundary, so v5.1 wins.
        if pending.contains(&agave_feature_set::upgrade_bpf_stake_program_to_v5::id())
            && let Err(error) = self.upgrade_core_bpf_program(
                slot,
                &solana_sdk_ids::stake::id(),
                &agave_feature_set::upgrade_bpf_stake_program_to_v5::buffer::id(),
                "upgrade_stake_program_to_v5",
            )
        {
            counter!(crate::metrics::CORE_BPF_MIGRATION_FAILED).increment(1);
            tracing::error!(
                slot,
                %error,
                "failed to upgrade Core BPF Stake program (agave errors-and-continues)"
            );
        }
        if pending.contains(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id())
            && let Err(error) = self.upgrade_core_bpf_program(
                slot,
                &solana_sdk_ids::stake::id(),
                &agave_feature_set::upgrade_bpf_stake_program_to_v5_1::buffer::id(),
                "upgrade_stake_program_to_v5_1",
            )
        {
            counter!(crate::metrics::CORE_BPF_MIGRATION_FAILED).increment(1);
            tracing::error!(
                slot,
                %error,
                "failed to upgrade Core BPF Stake program to v5.1 \
                 (agave errors-and-continues)"
            );
        }
        Ok(())
    }

    /// Verbatim `Bank::migrate_builtin_to_core_bpf`
    /// (runtime/src/bank/builtins/core_bpf_migration/mod.rs at f03c7c3).
    /// Native accounts-data-size delta tracking in that method is off-chain accounting bm does not
    /// keep (non-hash). A store fault while STAGING the migration writes is a
    /// process fault (panic → the feed's catch_unwind goes fatal), never a
    /// warn-and-continue migration error.
    fn migrate_builtin_to_core_bpf(
        &self,
        slot: Slot,
        builtin_program_id: &Pubkey,
        config: &solana_builtins::core_bpf_migration::CoreBpfMigrationConfig,
        allow_prefunded: bool,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration as mig;
        // Bank::migrate_builtin_to_core_bpf reports config.datapoint_name and slot.
        tracing::info!(
            name = config.datapoint_name,
            slot,
            "core-BPF builtin migration"
        );
        let reader = MigrationStoreReader(self);
        let target = mig::TargetBuiltin::new_checked(
            &reader,
            builtin_program_id,
            &config.migration_target,
            allow_prefunded,
        )?;
        let source = if let Some(expected_hash) = config.verified_build_hash {
            mig::SourceBuffer::new_checked_with_verified_build_hash(
                &reader,
                &config.source_buffer_address,
                expected_hash,
            )?
        } else {
            mig::SourceBuffer::new_checked(&reader, &config.source_buffer_address)?
        };
        let ec = self.epoch_ctx();
        // Bank::migrate_builtin_to_core_bpf: serialize before modifying anything.
        let new_target_program_account =
            mig::new_target_program_account(&ec.rent, &target.program_data_address)?;
        let new_target_program_data_account = mig::new_target_program_data_account(
            &ec.rent,
            slot,
            &source,
            config.upgrade_authority_address,
        )?;
        // Bank::migrate_builtin_to_core_bpf: ELF validation + program-cache deploy.
        self.directly_invoke_loader_v3_deploy(
            slot,
            &target.program_address,
            new_target_program_data_account.data(),
        )?;
        // Bank::migrate_builtin_to_core_bpf: capitalization burn/fund.
        let lamports_to_burn = mig::checked_add(
            target.program_account.lamports(),
            source.buffer_account.lamports(),
        )
        .and_then(|v| mig::checked_add(v, target.program_data_account_lamports))?;
        let lamports_to_fund = mig::checked_add(
            new_target_program_account.lamports(),
            new_target_program_data_account.lamports(),
        )?;
        self.update_migration_capitalization(lamports_to_burn, lamports_to_fund)?;
        // Store the new program accounts and clear the source buffer
        // (Bank::migrate_builtin_to_core_bpf). Clear-to-default is a zero-lamport write =
        // deletion; the lattice mixes the buffer out.
        self.apply_writes(
            slot,
            vec![
                (target.program_address, new_target_program_account),
                (target.program_data_address, new_target_program_data_account),
                (source.buffer_address, AccountSharedData::default()),
            ],
            None,
        )
        .unwrap_or_else(|error| {
            panic!("fatal store error staging core-BPF migration writes at slot {slot}: {error}")
        });
        // Remove the built-in from the processor's builtin registry
        // (Bank::migrate_builtin_to_core_bpf).
        self.processor
            .read()
            .unwrap()
            .builtin_program_ids
            .write()
            .unwrap()
            .remove(&target.program_address);
        Ok(())
    }

    /// Verbatim `Bank::upgrade_core_bpf_program`
    /// (runtime/src/bank/builtins/core_bpf_migration/mod.rs at f03c7c3).
    fn upgrade_core_bpf_program(
        &self,
        slot: Slot,
        core_bpf_program_address: &Pubkey,
        source_buffer_address: &Pubkey,
        datapoint_name: &'static str,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration as mig;
        tracing::info!(name = datapoint_name, slot, "core-BPF program upgrade");
        let reader = MigrationStoreReader(self);
        let target = mig::TargetCoreBpf::new_checked(&reader, core_bpf_program_address)?;
        let source = mig::SourceBuffer::new_checked(&reader, source_buffer_address)?;
        let ec = self.epoch_ctx();
        // Bank::upgrade_core_bpf_program serializes first; the upgrade keeps the
        // target's existing upgrade authority.
        let new_target_program_data_account = mig::new_target_program_data_account(
            &ec.rent,
            slot,
            &source,
            target.upgrade_authority_address,
        )?;
        self.directly_invoke_loader_v3_deploy(
            slot,
            &target.program_address,
            new_target_program_data_account.data(),
        )?;
        // Bank::upgrade_core_bpf_program capitalization: the program account is not
        // replaced — only the data account and the buffer are involved.
        let lamports_to_burn = mig::checked_add(
            target.program_data_account.lamports(),
            source.buffer_account.lamports(),
        )?;
        let lamports_to_fund = new_target_program_data_account.lamports();
        self.update_migration_capitalization(lamports_to_burn, lamports_to_fund)?;
        self.apply_writes(
            slot,
            vec![
                (target.program_data_address, new_target_program_data_account),
                (source.buffer_address, AccountSharedData::default()),
            ],
            None,
        )
        .unwrap_or_else(|error| {
            panic!("fatal store error staging core-BPF upgrade writes at slot {slot}: {error}")
        });
        Ok(())
    }

    /// Verbatim `Bank::upgrade_loader_v2_program_with_loader_v3_program`
    /// (runtime/src/bank/builtins/core_bpf_migration/mod.rs at f03c7c3).
    fn upgrade_loader_v2_program_with_loader_v3_program(
        &self,
        slot: Slot,
        loader_v2_bpf_program_address: &Pubkey,
        source_buffer_address: &Pubkey,
        allow_prefunded: bool,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration as mig;
        tracing::info!(slot, "loader-v2 → loader-v3 program replacement");
        let reader = MigrationStoreReader(self);
        let target =
            mig::TargetBpfV2::new_checked(&reader, loader_v2_bpf_program_address, allow_prefunded)?;
        let source = mig::SourceBuffer::new_checked(&reader, source_buffer_address)?;
        let ec = self.epoch_ctx();
        // Loader v2 programs have no upgrade authority — pass `None`
        // (Bank::upgrade_loader_v2_program_with_loader_v3_program).
        let new_target_program_account =
            mig::new_target_program_account(&ec.rent, &target.program_data_address)?;
        let new_target_program_data_account =
            mig::new_target_program_data_account(&ec.rent, slot, &source, None)?;
        self.directly_invoke_loader_v3_deploy(
            slot,
            &target.program_address,
            new_target_program_data_account.data(),
        )?;
        let lamports_to_burn = mig::checked_add(
            target.program_account.lamports(),
            source.buffer_account.lamports(),
        )
        .and_then(|v| mig::checked_add(v, target.program_data_account_lamports))?;
        let lamports_to_fund = mig::checked_add(
            new_target_program_account.lamports(),
            new_target_program_data_account.lamports(),
        )?;
        self.update_migration_capitalization(lamports_to_burn, lamports_to_fund)?;
        self.apply_writes(
            slot,
            vec![
                (target.program_address, new_target_program_account),
                (target.program_data_address, new_target_program_data_account),
                (source.buffer_address, AccountSharedData::default()),
            ],
            None,
        )
        .unwrap_or_else(|error| {
            panic!("fatal store error staging loader-v2 upgrade writes at slot {slot}: {error}")
        });
        Ok(())
    }

    /// Adapter of pinned `Bank::update_captalization` [sic]
    /// (runtime/src/bank/builtins/core_bpf_migration/mod.rs).
    fn update_migration_capitalization(
        &self,
        lamports_to_burn: u64,
        lamports_to_fund: u64,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration::CoreBpfMigrationError;
        match lamports_to_burn.cmp(&lamports_to_fund) {
            std::cmp::Ordering::Greater => {
                self.branch.capitalization.fetch_sub(
                    lamports_to_burn
                        .checked_sub(lamports_to_fund)
                        .ok_or(CoreBpfMigrationError::ArithmeticOverflow)?,
                    Ordering::Relaxed,
                );
            }
            std::cmp::Ordering::Less => {
                self.branch.capitalization.fetch_add(
                    lamports_to_fund
                        .checked_sub(lamports_to_burn)
                        .ok_or(CoreBpfMigrationError::ArithmeticOverflow)?,
                    Ordering::Relaxed,
                );
            }
            std::cmp::Ordering::Equal => (),
        }
        Ok(())
    }

    /// Verbatim `Bank::directly_invoke_loader_v3_deploy`
    /// (runtime/src/bank/builtins/core_bpf_migration/mod.rs): validate the ELF against the
    /// epoch-selected runtime environment through the REAL loader-v3 deploy path and
    /// merge the produced entry into the global program cache — a migrated
    /// program missing from the cache would diverge every subsequent slot.
    fn directly_invoke_loader_v3_deploy(
        &self,
        slot: Slot,
        program_id: &Pubkey,
        programdata: &[u8],
    ) -> Result<(), InstructionError> {
        let data_len = programdata.len();
        let programdata_metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        let elf = &programdata[programdata_metadata_size..];
        // Set up the batch cache as if processing a new transaction batch
        // (Bank::directly_invoke_loader_v3_deploy).
        let mut program_cache_for_tx_batch = ProgramCacheForTxBatch::new(slot);
        let proc = self.processor.read().unwrap();
        // Native selects a matching prediction, otherwise inherited CURRENT.
        // prepare_slot deliberately has not installed the new current yet;
        // the merge below also needs that inherited current, not the selection.
        let program_runtime_environment =
            proc.program_runtime_environment_for_epoch(self.epoch_schedule.get_epoch(slot));
        {
            // agave: `self.compute_budget().unwrap_or(new_with_defaults(false))`
            // (Bank::directly_invoke_loader_v3_deploy) — the runtime-config override is None on a
            // validator; the fallback hardcodes `simd_0268_active = false`.
            let compute_budget = ComputeBudget::new_with_defaults(false);
            let mut sysvar_cache = SysvarCache::default();
            sysvar_cache.fill_missing_entries(|pubkey, set_sysvar| {
                match self.active_view(pubkey, slot) {
                    Ok(Some(overlay)) => set_sysvar(overlay.account.data()),
                    Ok(None) => {}
                    Err(error) => panic!(
                        "fatal store error reading sysvar {pubkey} for migration deploy: {error}"
                    ),
                }
            });
            let ec = self.epoch_ctx();
            let mut dummy_transaction_context = TransactionContext::new(
                vec![],
                ec.rent.clone(),
                compute_budget.max_instruction_stack_depth,
                compute_budget.max_instruction_trace_length,
                1,
            );
            struct MockCallback {}
            impl InvokeContextCallback for MockCallback {}
            let program_runtime_environments = ProgramRuntimeEnvironments::new(
                ProgramRuntimeEnvironment::clone(&program_runtime_environment),
                ProgramRuntimeEnvironment::clone(&program_runtime_environment),
            );
            let mut dummy_invoke_context = InvokeContext::new(
                &mut dummy_transaction_context,
                &mut program_cache_for_tx_batch,
                EnvironmentConfig::new(
                    Hash::default(),
                    0,
                    false,
                    &MockCallback {},
                    // agave recomputes `self.feature_set.runtime_features()`
                    // (Bank::directly_invoke_loader_v3_deploy); `ec.svm_feature_set` is that value.
                    &ec.svm_feature_set,
                    &program_runtime_environments,
                    &sysvar_cache,
                ),
                None,
                compute_budget.to_budget(),
                compute_budget.to_cost(),
            );
            let mut load_program_metrics = LoadProgramMetrics::default();
            deploy_program(
                dummy_invoke_context.get_log_collector(),
                &mut load_program_metrics,
                dummy_invoke_context.program_cache_for_tx_batch,
                ProgramRuntimeEnvironment::clone(&program_runtime_environment),
                // explicitly continue to allow v0/v1/v2 for core migrations
                // (Bank::directly_invoke_loader_v3_deploy).
                false,
                program_id,
                &solana_sdk_ids::bpf_loader_upgradeable::id(),
                // Cache-entry size = program account + program data account
                // (Bank::directly_invoke_loader_v3_deploy).
                UpgradeableLoaderState::size_of_program().saturating_add(data_len),
                elf,
                slot,
            )?;
            load_program_metrics.submit_datapoint(&mut dummy_invoke_context.timings);
        }
        // Propagate modified entries (Bank::directly_invoke_loader_v3_deploy).
        proc.global_program_cache.write().unwrap().merge(
            &proc.program_runtime_environment,
            slot,
            &program_cache_for_tx_batch.drain_modified_entries(),
        );
        Ok(())
    }

    /// Native sysvar capitalization accounting, before staging. Never use this
    /// for SVM writes or rewards whose issuance/burn is accounted separately.
    fn store_sysvar_account(
        &self,
        slot: Slot,
        id: Pubkey,
        account: AccountSharedData,
    ) -> Result<(), OverlayError> {
        let old_balance = self
            .active_view(&id, slot)?
            .map_or(0, |a| a.account.lamports());
        self.branch.capitalization.fetch_add(
            account.lamports().wrapping_sub(old_balance),
            Ordering::Relaxed,
        );
        self.apply_writes(slot, vec![(id, account)], None)?;
        Ok(())
    }

    fn write_stake_history(&self, slot: Slot) -> Result<(), OverlayError> {
        let cache = self
            .ready_stakes_cache()
            .expect("epoch boundary requires a restored replay stake cache");
        let history = cache.history();
        let id = sysvar::stake_history::id();
        let current = self.active_view(&id, slot)?.map(|entry| entry.account);
        let account = crate::sysvars::sysvar_account_from_bytes(
            current.as_ref(),
            &bincode::serialize(&history).expect("serialize StakeHistory"),
            STAKE_HISTORY_SIZE,
            &self.epoch_ctx().rent,
        );
        self.store_sysvar_account(slot, id, account)?;
        Ok(())
    }

    /// Agave `Bank::update_last_restart_slot` (bank.rs:2314-2347): run for
    /// every bank and write only when the greatest registered fork at or below
    /// this slot differs from the stored sysvar value.
    fn update_last_restart_slot(&self, slot: Slot) -> Result<(), OverlayError> {
        let id = sysvar::last_restart_slot::id();
        let current_account = self.active_view(&id, slot)?.map(|entry| entry.account);
        let current_last_restart_slot = current_account
            .as_ref()
            .and_then(|account| bincode::deserialize::<LastRestartSlot>(account.data()).ok())
            .map(|value| value.last_restart_slot);
        let last_restart_slot = self
            .hard_forks
            .iter()
            .rev()
            .find(|(hard_fork, _)| *hard_fork <= slot)
            .map(|(slot, _)| *slot)
            .unwrap_or(0);

        if current_last_restart_slot == Some(last_restart_slot) {
            return Ok(());
        }

        let account = crate::sysvars::sysvar_account(
            current_account.as_ref(),
            &LastRestartSlot { last_restart_slot },
            &self.epoch_ctx().rent,
        );
        self.store_sysvar_account(slot, id, account)?;
        Ok(())
    }

    /// Pinned `Bank::get_inflation_start_slot` (runtime/src/bank.rs): the earliest
    /// full-inflation activation slot, else the `pico_inflation` activation,
    /// else 0.
    fn inflation_start_slot_raw(&self, feature_set: &FeatureSet) -> Slot {
        let mut slots: Vec<u64> = feature_set
            .full_inflation_features_enabled()
            .iter()
            .filter_map(|id| feature_set.activated_slot(id))
            .collect();
        slots.sort_unstable();
        slots.first().copied().unwrap_or_else(|| {
            feature_set
                .activated_slot(&agave_feature_set::pico_inflation::id())
                .unwrap_or(0)
        })
    }

    /// Pinned `Bank::inflation_start_slot_aligned_to_rewards` (runtime/src/bank.rs):
    /// the inflation start aligned to the first slot of the preceding epoch.
    fn inflation_start_slot_aligned_to_rewards(&self, feature_set: &FeatureSet) -> Slot {
        let activation = self.inflation_start_slot_raw(feature_set);
        self.epoch_schedule
            .get_first_slot_in_epoch(self.epoch_schedule.get_epoch(activation).saturating_sub(1))
    }

    /// Pinned `Bank::get_inflation_num_slots` (runtime/src/bank.rs): slots from the
    /// normalized inflation-start to the first slot of the current epoch.
    fn inflation_num_slots(&self, feature_set: &FeatureSet, current_epoch: u64) -> u64 {
        let inflation_start_slot = self.inflation_start_slot_aligned_to_rewards(feature_set);
        self.epoch_schedule
            .get_first_slot_in_epoch(current_epoch)
            .saturating_sub(inflation_start_slot)
    }

    /// Agave `maybe_burn_vat_from_staked_accounts` (bank.rs:2436-2487).
    /// This is called only for the selected snapshot that was newly published
    /// as `EpochStakes`; the dual feature gate remains intact even though bm's
    /// documented Alpenglow refusal currently makes the transfer unreachable.
    fn maybe_burn_vat_from_staked_accounts(
        &self,
        slot: Slot,
        vote_accounts: &ReplayVoteAccounts,
    ) -> Result<(), OverlayError> {
        let feature_set = &self.epoch_ctx().feature_set;
        if !feature_set.is_active(&agave_feature_set::alpenglow::id())
            || !feature_set.is_active(&agave_feature_set::validator_admission_ticket::id())
        {
            return Ok(());
        }

        debug_assert!(vote_accounts.len() <= MAX_ALPENGLOW_VOTE_ACCOUNTS);
        let mut accounts_to_store = Vec::with_capacity(vote_accounts.len() + 1);
        let mut total_vat = 0u64;
        for vote_pubkey in vote_accounts.keys() {
            let mut account = self
                .active_view(vote_pubkey, slot)?
                .unwrap_or_else(|| panic!("VAT-selected vote account {vote_pubkey} is missing"))
                .account;
            total_vat += VAT_TO_BURN_PER_EPOCH;
            account.set_lamports(
                account
                    .lamports()
                    .checked_sub(VAT_TO_BURN_PER_EPOCH)
                    .expect("vote accounts must be filtered to contain enough balance for the VAT"),
            );
            accounts_to_store.push((*vote_pubkey, account));
        }

        let incinerator_id = incinerator::id();
        let mut incinerator_account = self
            .active_view(&incinerator_id, slot)?
            .map(|entry| entry.account)
            .unwrap_or_default();
        incinerator_account.set_lamports(
            incinerator_account
                .lamports()
                .checked_add(total_vat)
                .unwrap(),
        );
        accounts_to_store.push((incinerator_id, incinerator_account));
        self.apply_writes(slot, accounts_to_store, None)?;
        tracing::info!(
            total_vat,
            "transferred validator admission tickets to incinerator"
        );
        Ok(())
    }

    /// Build the `EpochRewards` sysvar account bytes — mirrors agave's
    /// `create_account` (bincode-serialize into a zero-filled buffer, sysvar
    /// owner, lamports = `max(rent_min(len), inherited)`).
    fn build_epoch_rewards_account(&self, epoch_rewards: &EpochRewards) -> AccountSharedData {
        let template = self
            .active_view(&sysvar::epoch_rewards::id(), self.current_slot())
            .expect("read EpochRewards template")
            .map(|entry| entry.account);
        crate::sysvars::sysvar_account(template.as_ref(), epoch_rewards, &self.epoch_ctx().rent)
    }

    /// Pinned `Bank::begin_partitioned_rewards` (partitioned_epoch_rewards/calculation.rs): at the first slot
    /// of a new epoch, compute inflation rewards for `rewarded_epoch`, pay
    /// vote/commission accounts immediately, create the `EpochRewards` sysvar, and
    /// record the per-stake rewards for block-by-block distribution.
    ///
    /// NOTE (pending live 999+ boundary validation): when `delay_commission_updates`
    /// is active, the commission comes from the E2b prior-epoch snapshot below
    /// (`snapshot → rewarded → live` fallback in `Bank::redeem_delegation_rewards`);
    /// points use the live vote state in that pinned function.
    fn begin_partitioned_rewards(
        &self,
        rewarded_epoch: u64,
        boundary_slot: Slot,
        distribution_vote_accounts: &ReplayVoteAccounts,
    ) -> Result<(), OverlayError> {
        use crate::rewards::{
            self, ActiveRewards, DelegatedVoteState, PointValue, RewardStatus, StakeRewardItem,
        };
        use solana_vote::vote_account::VoteAccount;

        let ec = self.epoch_ctx();
        let feature_set = ec.feature_set.clone();

        // Agave calculates rewards from the activated cache's vote-account
        // snapshot, filtered through SIMD-0357 when VAT is active. The full live
        // stake cache remains unfiltered (bank.rs:1695-1710,1768-1769).
        let cache = self
            .ready_stakes_cache()
            .expect("epoch rewards require a restored replay stake cache");
        let vote_accounts: HashMap<Pubkey, VoteAccount> = distribution_vote_accounts
            .iter()
            .map(|(pubkey, (_stake, vote_account))| (*pubkey, vote_account.clone()))
            .collect();
        // Agave 4.2.1 removed the reward minimum-delegation filter. Every cached
        // stake delegation participates in both the points denominator and the
        // reward pass. The ACCOUNT is retained: SIMD-0392's adjustment predicate
        // needs each stake's current lamports and rent minimum
        // (Bank::redeem_delegation_rewards uses StakeAccount::lamports/data_len).
        let stake_accounts: Vec<(Pubkey, (solana_account::AccountSharedData, StakeStateV2))> =
            cache.stake_accounts().into_iter().collect();
        let stake_history = cache.history();
        let new_rate = feature_set.new_warmup_cooldown_rate_epoch(&self.epoch_schedule);
        let use_fixed_point_stake_math =
            feature_set.is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5_1::id());
        let commission_in_bps =
            feature_set.is_active(&agave_feature_set::commission_rate_in_basis_points::id());
        let custom_commission_collector =
            feature_set.is_active(&agave_feature_set::custom_commission_collector::id());
        // SIMD-0392 (Bank::redeem_delegation_rewards: `adjust_delegations_for_rent`,
        // read from the boundary bank's post-activation feature set).
        let adjust_delegations_for_rent =
            feature_set.is_active(&agave_feature_set::relax_post_exec_min_balance_check::id());
        // The boundary bank's post-activation rent (agave `self.rent_collector.rent`).
        let rent = ec.rent.clone();

        // E2b — `delay_commission_updates` (Bank::redeem_delegation_rewards). When
        // active, the reward split uses each vote account's commission from a
        // LAGGED epoch-stakes snapshot, not the live vote account (only the
        // commission source moves; the reward math still reads the live vote
        // state). Per-vote precedence: `snapshot(rewarded_epoch)` (= vote state at
        // the START of `rewarded_epoch-1`, agave `snapshot_epoch_vote_accounts`)
        // → `rewarded(rewarded_epoch+1)` (start of `rewarded_epoch`,
        // `rewarded_epoch_vote_accounts`) → live. The maps are the frozen
        // `EpochStakes.vote_accounts()` from the manifest, keyed by vote pubkey.
        let delay_commission =
            feature_set.is_active(&agave_feature_set::delay_commission_updates::id());
        let (snapshot_commissions, rewarded_commissions) = if delay_commission {
            // Native Bank::get_cached_vote_accounts makes both historical maps
            // optional; malformed accounts in a present map remain fatal.
            let commissions_for = |epoch: u64| -> Option<HashMap<Pubkey, u16>> {
                let accounts = &ec.frozen_epochs.get(&epoch)?.vote_accounts;
                Some(
                    accounts
                        .iter()
                        .map(|(pk, (_, acct))| {
                            // Every frozen epoch-stakes account passed
                            // `VoteAccount::try_from` at manifest parse /
                            // publish time; one failing HERE means a corrupt
                            // artifact, and silently dropping it would fall
                            // through to the wrong commission tier (the
                            // restore path already hard-errors on this).
                            let va = VoteAccount::try_from(acct.clone()).unwrap_or_else(|error| {
                                panic!("frozen epoch-{epoch} vote account {pk} is invalid: {error}")
                            });
                            (
                                *pk,
                                rewards::commission_bps(va.vote_state_view(), commission_in_bps),
                            )
                        })
                        .collect(),
                )
            };
            let snapshot = commissions_for(rewarded_epoch).unwrap_or_default();
            // The fallback tier is keyed by the CURRENT (boundary) epoch — agave
            // `rewarded_epoch_vote_accounts = epoch_stakes(self.epoch())`
            // (bank.rs:1672-1674), which equals `rewarded_epoch + 1` only when no
            // epoch was skipped whole. Best-effort (agave falls to the live vote
            // state per-account when it's absent too); the restore path already
            // keys by the current epoch.
            let rewarded =
                commissions_for(self.epoch_schedule.get_epoch(boundary_slot)).unwrap_or_default();
            (snapshot, rewarded)
        } else {
            (HashMap::new(), HashMap::new())
        };

        // Total points across all stake delegations (agave
        // calculate_reward_points_partitioned).
        let mut total_points: u128 = 0;
        for (_pk, (_account, state)) in &stake_accounts {
            let StakeStateV2::Stake(_m, stake, _f) = state else {
                continue;
            };
            let Some(va) = vote_accounts.get(&stake.delegation.voter_pubkey) else {
                continue;
            };
            let dvs = DelegatedVoteState::from(va.vote_state_view());
            total_points += rewards::calculate_points(
                state,
                dvs,
                &stake_history,
                new_rate,
                use_fixed_point_stake_math,
            );
        }

        // Inflation pool (Bank::calculate_epoch_inflation_rewards in runtime/src/bank.rs).
        // `slot_in_year` integrates PIECEWISE across historical slot-time
        // regimes from the inflation start (agave `slot_in_year_for_inflation`
        // → Bank::slot_range_duration_in_years in runtime/src/bank.rs);
        // `epoch_dur` uses the rewarded epoch's FIRST-slot params
        // (Bank::slots_per_year_for_epoch and Bank::epoch_duration_in_years).
        let capitalization = self.capitalization();
        let current_epoch = self.epoch_schedule.get_epoch(boundary_slot);
        let slot_params = &self.epoch_ctx().slot_params;
        let inflation_start_slot = self.inflation_start_slot_aligned_to_rewards(&feature_set);
        let inflation_num_slots = self.inflation_num_slots(&feature_set, current_epoch);
        let slot_in_year = crate::slot_params::slot_range_duration_in_years(
            slot_params,
            inflation_start_slot,
            inflation_start_slot + inflation_num_slots,
        );
        let epoch_dur = rewards::epoch_duration_in_years(
            self.epoch_schedule.get_slots_in_epoch(rewarded_epoch),
            slot_params
                .params_at_slot(self.epoch_schedule.get_first_slot_in_epoch(rewarded_epoch))
                .slots_per_year(),
        );
        let point_value = if total_points == 0 {
            PointValue {
                rewards: 0,
                points: 0,
            }
        } else {
            PointValue {
                rewards: rewards::inflation_validator_rewards(
                    &ec.inflation,
                    capitalization,
                    slot_in_year,
                    epoch_dur,
                ),
                points: total_points,
            }
        };

        // Redeem each stake: staker reward deferred, voter reward accrued to the
        // vote account's commission (paid now). With zero total points agave
        // never redeems at all — `calculate_reward_points_partitioned` returns
        // `None` (Bank::calculate_reward_points_partitioned) and
        // Bank::calculate_validator_rewards defaults to an EMPTY reward set —
        // so no credits-only stake writes happen and `num_partitions` is
        // computed from the empty set (= 1). Running the redeem loop here with
        // `PointValue{0,0}` would instead emit force-credit updates for every
        // delegation and a diverging hashed `num_partitions`.
        let mut all_stake_rewards: Vec<StakeRewardItem> = Vec::new();
        let mut commissions: HashMap<Pubkey, rewards::RewardCommission> = HashMap::new();
        let redeemable: &[(Pubkey, (solana_account::AccountSharedData, StakeStateV2))] =
            if total_points == 0 {
                &[]
            } else {
                &stake_accounts
            };
        for (pk, (account, state)) in redeemable {
            let StakeStateV2::Stake(_m, stake, _f) = state else {
                continue;
            };
            let vote_pubkey = stake.delegation.voter_pubkey;
            let Some(va) = vote_accounts.get(&vote_pubkey) else {
                // SIMD-0392 (Bank::redeem_delegation_rewards): with no vote
                // account there is no payout, but the delegation may still
                // need a rent cap at distribution — emit an adjustment-only
                // item carrying the UNMODIFIED stake (no credits advance, no
                // commission). Predicated exactly as agave:
                // `delegation_may_need_adjustment(stake, stake, lamports, min)`.
                if adjust_delegations_for_rent {
                    let status = crate::stakes::delegation_activation_status(
                        &stake.delegation,
                        rewarded_epoch,
                        &stake_history,
                        new_rate,
                        use_fixed_point_stake_math,
                    );
                    if rewards::delegation_may_need_adjustment(
                        stake.delegation.stake,
                        stake.delegation.stake,
                        account.lamports(),
                        rent.minimum_balance(account.data().len()),
                        status,
                    ) {
                        all_stake_rewards.push(StakeRewardItem {
                            stake_pubkey: *pk,
                            new_stake: *stake,
                            stake_reward: 0,
                            commission_bps: (!custom_commission_collector).then_some(0),
                        });
                        // Pinned adjustment-only rewards also contribute a zero
                        // external-collector entry, even when no payout exists.
                        let commission = rewards::RewardCommission {
                            commission_lamports: 0,
                            burned_lamports: 0,
                            is_vote_account: false,
                        };
                        commissions
                            .entry(vote_pubkey)
                            .and_modify(|dst| dst.accumulate(&commission))
                            .or_insert(commission);
                    }
                }
                continue;
            };
            let vsv = va.vote_state_view();
            // E2b: with `delay_commission_updates` active, split with the lagged
            // snapshot commission (snapshot → rewarded → live), else the live
            // commission (Bank::redeem_delegation_rewards). The reward MATH below
            // still uses the live `vsv`, as in that pinned function.
            let cbps = if delay_commission {
                rewards::delayed_commission_bps(
                    &snapshot_commissions,
                    &rewarded_commissions,
                    &vote_pubkey,
                    rewards::commission_bps(vsv, commission_in_bps),
                )
            } else {
                rewards::commission_bps(vsv, commission_in_bps)
            };
            let dvs = DelegatedVoteState::from(vsv);
            let Some(redeemed) = rewards::redeem_rewards(
                state,
                cbps,
                dvs,
                rewards::CalculationEnvironment {
                    rewarded_epoch,
                    point_value: &point_value,
                    stake_history: &stake_history,
                    new_rate_activation_epoch: new_rate,
                    commission_rate_in_basis_points: commission_in_bps,
                    adjust_delegations_for_rent,
                    use_fixed_point_stake_math,
                },
                account.lamports(),
                rent.minimum_balance(account.data().len()),
            ) else {
                continue;
            };
            let commission_pubkey = if custom_commission_collector {
                *vsv.inflation_rewards_collector().unwrap_or(&vote_pubkey)
            } else {
                vote_pubkey
            };
            let commission = rewards::RewardCommission {
                commission_lamports: redeemed.voter_rewards,
                burned_lamports: 0,
                is_vote_account: commission_pubkey == vote_pubkey,
            };
            // Zero commissions still affect merging and account validation.
            commissions
                .entry(commission_pubkey)
                .and_modify(|dst| dst.accumulate(&commission))
                .or_insert(commission);
            // Include EVERY redeemed stake (even a 0-lamport, credits-only update):
            // its Stake state changed, and agave counts it in num_rewards.
            all_stake_rewards.push(StakeRewardItem {
                stake_pubkey: *pk,
                new_stake: redeemed.stake,
                stake_reward: redeemed.staker_rewards,
                commission_bps: (!custom_commission_collector).then_some(cbps),
            });
        }

        // Pay vote/commission accounts immediately + grow capitalization.
        let paid = rewards::load_and_reward_commission_accounts(
            &commissions,
            custom_commission_collector,
            &ec.sanitize.reserved_account_keys,
            &rent,
            adjust_delegations_for_rent,
            |key| {
                self.active_view(key, boundary_slot)
                    .map(|entry| entry.map(|entry| entry.account))
            },
        )?;
        let minted_commissions =
            paid.distributed_lamports + paid.distributed_to_incinerator_lamports;
        let total_commissions = minted_commissions + paid.burned_lamports;
        // Pinned ordering: store commissions (including stake-cache effects),
        // check the pool, grow capitalization, then create the rewards sysvar.
        self.apply_writes(boundary_slot, paid.accounts, None)?;
        // "verify that we didn't pay any more than we expected to" — agave
        // Bank::distribute_reward_commissions in calculation.rs: the inflation
        // pool bounds commissions + deferred stake rewards.
        let total_stake_rewards: u64 = all_stake_rewards.iter().map(|item| item.stake_reward).sum();
        assert!(
            point_value.rewards >= total_commissions + total_stake_rewards,
            "epoch reward over-payment: pool {} < commissions {total_commissions} + stake \
             rewards {total_stake_rewards} (agave calculation.rs:249)",
            point_value.rewards,
        );
        self.branch
            .capitalization
            .fetch_add(minted_commissions, Ordering::Relaxed);

        // Partition count + distribution schedule (Bank::get_reward_distribution_num_blocks),
        // including the warmup-forces-1 branch. The
        // stores-per-block budget comes from the boundary slot's effective
        // params (Bank::apply_partitioned_epoch_rewards_config_for_active_features).
        // SlotParams::partitioned_epoch_rewards_stake_account_stores_per_block
        // in pinned runtime/src/slot_params.rs owns all five timing regimes.
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(current_epoch);
        let stores_per_block = self
            .epoch_ctx()
            .slot_params
            .params_at_slot(boundary_slot)
            .partitioned_epoch_rewards_stake_account_stores_per_block();
        let num_partitions = if self.epoch_schedule.warmup
            && current_epoch < self.epoch_schedule.first_normal_epoch
        {
            1
        } else {
            rewards::reward_distribution_num_blocks(
                all_stake_rewards.len(),
                slots_per_epoch,
                stores_per_block,
            ) as usize
        };
        // Bank::begin_partitioned_rewards (partitioned_epoch_rewards/calculation.rs):
        //   distribution_starting_block_height = self.block_height() + REWARD_CALCULATION_NUM_BLOCKS
        // where partitioned_epoch_rewards::REWARD_CALCULATION_NUM_BLOCKS == 1 and `self` is the
        // BOUNDARY bank, whose block_height was already incremented at
        // `new_from_parent` construction (= parent_block_height + 1). bm instead
        // increments block_height at FINALIZE, so during this pre-execution
        // `begin` the counter still holds the PARENT's height; the boundary
        // bank's canonical height is therefore `block_height() + 1`. This value
        // is written verbatim into the hashed EpochRewards sysvar, so the +1
        // convention shift is load-bearing for the boundary bank hash.
        let current_block_height = self.block_height() + 1;
        let distribution_starting_block_height = current_block_height + 1;
        // Seed = the boundary bank's last blockhash (== the parent slot's hash at
        // the front of the recency window, agave last_blockhash()).
        let parent_blockhash = *self
            .branch
            .recent_blockhashes
            .lock()
            .unwrap()
            .front()
            .expect("recency window seeded");

        // Bank::create_epoch_rewards_sysvar asserts this independently of
        // the over-payment check above.
        assert!(
            point_value.rewards >= total_commissions,
            "EpochRewards distributed_rewards {total_commissions} exceeds pool {} \
             (agave sysvar.rs:31)",
            point_value.rewards,
        );
        let epoch_rewards = EpochRewards {
            distribution_starting_block_height,
            num_partitions: num_partitions as u64,
            parent_blockhash,
            total_points,
            total_rewards: point_value.rewards,
            distributed_rewards: total_commissions,
            active: true,
        };
        let epoch_rewards_id = sysvar::epoch_rewards::id();
        let epoch_rewards_account = self.build_epoch_rewards_account(&epoch_rewards);
        self.store_sysvar_account(boundary_slot, epoch_rewards_id, epoch_rewards_account)?;

        tracing::info!(
            rewarded_epoch,
            boundary_slot,
            stake_rewards = all_stake_rewards.len(),
            num_partitions,
            total_rewards = point_value.rewards,
            total_commissions,
            burned_commissions = paid.burned_lamports,
            incinerator_commissions = paid.distributed_to_incinerator_lamports,
            "begin partitioned epoch rewards",
        );

        *self.branch.reward_status.lock().unwrap() = RewardStatus::Active(ActiveRewards {
            plan: Arc::new(rewards::RewardPlan {
                distribution_starting_block_height,
                parent_blockhash,
                num_partitions,
                all_stake_rewards,
                partitions: std::sync::OnceLock::new(),
                total_points,
                total_rewards: point_value.rewards,
                retention: Mutex::default(),
            }),
            distributed_rewards: total_commissions,
        });
        Ok(())
    }

    /// Pinned `Bank::distribute_partitioned_epoch_rewards` (partitioned_epoch_rewards/distribution.rs): each
    /// block after the boundary, pay one partition of stake accounts (indexed by
    /// block height), advance the sysvar, and on the last block deactivate it.
    fn distribute_partitioned_epoch_rewards(&self, slot: Slot) -> Result<(), OverlayError> {
        use crate::rewards::{self, RewardStatus};

        let mut guard = self.branch.reward_status.lock().unwrap();
        let RewardStatus::Active(active) = &mut *guard else {
            return Ok(());
        };
        // Canonical current-bank block height. bm increments block_height at
        // finalize (agave at construction), so the current bank's height during
        // this pre-execution hook is `block_height() + 1` — the same convention
        // used to set `distribution_starting_block_height` in `begin` above, so
        // the comparison + `partition_index` below match agave
        // (Bank::distribute_partitioned_epoch_rewards).
        let block_height = self.block_height() + 1;
        if block_height < active.distribution_starting_block_height {
            return Ok(());
        }
        // First distribution block: hash rewards into partitions using the sysvar
        // seed (the boundary bank's last blockhash).
        active.partitions.get_or_init(|| {
            let iter = active
                .all_stake_rewards
                .iter()
                .enumerate()
                .map(|(i, item)| (i, item.stake_pubkey));
            rewards::hash_rewards_into_partitions(
                iter,
                &active.parent_blockhash,
                active.num_partitions,
            )
        });
        let num_partition_blocks = active.partitions.get().unwrap().len() as u64;
        // agave asserts the distribution fits inside one epoch of blocks
        // (Bank::distribute_partitioned_epoch_rewards); the partition-count clamp guarantees it.
        assert!(
            self.epoch_schedule
                .get_slots_in_epoch(self.epoch_schedule.get_epoch(slot))
                > num_partition_blocks,
            "epoch reward distribution spans a whole epoch: {num_partition_blocks} partition \
             blocks (agave distribution.rs:102-108)",
        );
        let distribution_end = active.distribution_starting_block_height + num_partition_blocks;
        let partition_index = (block_height - active.distribution_starting_block_height) as usize;
        // SIMD-0392 (Bank::store_stake_accounts_in_partition, read per distribution block
        // from the current bank's feature snapshot; constant intra-epoch).
        let adjust_delegations_for_rent = self
            .epoch_ctx()
            .feature_set
            .is_active(&agave_feature_set::relax_post_exec_min_balance_check::id());
        let rent = self.epoch_ctx().rent.clone();

        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        let mut distributed: u64 = 0;
        let mut burned: u64 = 0;
        if block_height < distribution_end {
            let indices = active.partitions.get().unwrap()[partition_index].clone();
            for idx in indices {
                let item = &active.all_stake_rewards[idx];
                // agave reads the CURRENT stake account (from the StakesCache),
                // adds the reward lamports, and swaps in the pre-computed Stake.
                let Some(mut acct) = self
                    .ready_stakes_cache()
                    .and_then(|cache| cache.stake_account(&item.stake_pubkey))
                else {
                    burned = burned
                        .checked_add(item.stake_reward)
                        .expect("burned stake rewards overflow");
                    continue;
                };
                let StakeStateV2::Stake(meta, old_stake, flags) =
                    bincode::deserialize::<StakeStateV2>(acct.data()).unwrap_or_else(|error| {
                        panic!(
                            "partitioned reward stake account {} is invalid: {error}",
                            item.stake_pubkey
                        )
                    })
                else {
                    panic!(
                        "partitioned reward account {} is not delegated stake",
                        item.stake_pubkey
                    );
                };
                // agave adds the reward lamports FIRST, then either caps the
                // delegation against the account's CURRENT post-reward lamports
                // and CURRENT rent minimum (SIMD-0392, Bank::build_updated_stake_reward)
                // or asserts the legacy invariant in that function.
                // The account may have been funded between the boundary
                // calculation and this distribution block, so the cap must be
                // recomputed here — never at calculation time.
                if acct.checked_add_lamports(item.stake_reward).is_err() {
                    burned = burned
                        .checked_add(item.stake_reward)
                        .expect("burned stake rewards overflow");
                    continue;
                }
                let mut new_stake = item.new_stake;
                if adjust_delegations_for_rent {
                    let minimum_balance = rent.minimum_balance(acct.data().len());
                    // The rewarded epoch is right before the distribution epoch
                    // (Bank::build_updated_stake_reward).
                    let rewarded_epoch = self.epoch_schedule.get_epoch(slot).saturating_sub(1);
                    rewards::adjust_delegation_for_rent(
                        &mut new_stake.delegation,
                        rewarded_epoch,
                        item.new_stake.delegation.stake,
                        acct.lamports(),
                        minimum_balance,
                    );
                } else {
                    assert_eq!(
                        old_stake.delegation.stake.saturating_add(item.stake_reward),
                        item.new_stake.delegation.stake,
                        "stake reward delegation must be consistent with the updated stake \
                         account lamport balance (agave distribution.rs:278-282)"
                    );
                }
                // Agave stores the new stake state IN PLACE (`account.set_state`,
                // Bank::build_updated_stake_reward in partitioned_epoch_rewards/distribution.rs): bincode into
                // the EXISTING data buffer, length unchanged. Canonical stake
                // accounts are 200 bytes while `StakeStateV2::Stake` serializes to
                // 197 — replacing the buffer (`set_data_from_slice`) would shrink
                // the account and diverge the accounts lattice hash on the first
                // nonempty reward partition. A failed in-place write burns the
                // reward, as in pinned Bank::store_stake_accounts_in_partition
                // handling a Bank::build_updated_stake_reward error.
                let new_state = StakeStateV2::Stake(meta, new_stake, flags);
                if let Err(error) = serialize_stake_state_in_place(&mut acct, &new_state) {
                    tracing::error!(
                        stake_pubkey = %item.stake_pubkey,
                        reward = item.stake_reward,
                        %error,
                        "partitioned reward set_state failed; lamports burned",
                    );
                    burned = burned
                        .checked_add(item.stake_reward)
                        .expect("burned stake rewards overflow");
                    continue;
                }
                writes.push((item.stake_pubkey, acct));
                distributed = distributed
                    .checked_add(item.stake_reward)
                    .expect("distributed stake rewards overflow");
            }
        }
        self.branch
            .capitalization
            .fetch_add(distributed, Ordering::Relaxed);
        active.distributed_rewards = active
            .distributed_rewards
            .checked_add(distributed)
            .and_then(|total| total.checked_add(burned))
            .expect("EpochRewards distributed rewards overflow");
        // agave `EpochRewards::distribute` asserts the running total never
        // exceeds the pool (solana-epoch-rewards `distribute`).
        assert!(
            active.distributed_rewards <= active.total_rewards,
            "EpochRewards distributed {} exceeds total {} (EpochRewards::distribute invariant)",
            active.distributed_rewards,
            active.total_rewards,
        );

        self.apply_writes(slot, writes, None)?;
        let id = sysvar::epoch_rewards::id();
        let mut current = self.active_view(&id, slot)?.map(|entry| entry.account);
        // Native get_epoch_rewards_sysvar defaults missing/corrupt data, then
        // update asserts active. Never reconstruct valid bytes from the plan.
        let mut epoch_rewards: EpochRewards = current
            .as_ref()
            .and_then(|account| bincode::deserialize(account.data()).ok())
            .unwrap_or_default();
        if block_height < distribution_end {
            assert!(epoch_rewards.active);
            epoch_rewards.distribute(distributed + burned);
            let account = crate::sysvars::sysvar_account(current.as_ref(), &epoch_rewards, &rent);
            self.store_sysvar_account(slot, id, account.clone())?;
            current = Some(account);
        }
        let is_last = block_height.saturating_add(1) >= distribution_end;
        tracing::debug!(
            slot,
            partition_index,
            total_points = active.total_points,
            distributed,
            burned,
            is_last,
            "distributed partitioned epoch rewards",
        );
        if is_last {
            assert!(epoch_rewards.total_rewards >= epoch_rewards.distributed_rewards);
            epoch_rewards.active = false;
            let account = if self
                .epoch_ctx()
                .feature_set
                .is_active(&agave_feature_set::block_revenue_sharing::id())
            {
                // Closeout burns actual account excess, not unissued inflation.
                // Tower's intermediate update has no block-reward debit.
                let mut account = solana_account::create_account_shared_data_with_fields(
                    &epoch_rewards,
                    (
                        1,
                        current
                            .as_ref()
                            .map_or(solana_clock::INITIAL_RENT_EPOCH, |a| a.rent_epoch()),
                    ),
                );
                solana_runtime::sysvar_updates::adjust_sysvar_balance_for_rent(&rent, &mut account);
                account
            } else {
                crate::sysvars::sysvar_account(current.as_ref(), &epoch_rewards, &rent)
            };
            self.store_sysvar_account(slot, id, account)?;
            *guard = RewardStatus::Inactive;
        }
        Ok(())
    }

    /// Build the bank-construction sysvar writes (SlotHashes + Clock).
    fn advance_sysvars(
        &self,
        slot: Slot,
        parent_slot: Slot,
    ) -> Result<Vec<(Pubkey, solana_account::AccountSharedData)>, OverlayError> {
        let hashes = self.active_view(&sysvar::slot_hashes::id(), slot)?;
        let clock = self.active_view(&sysvar::clock::id(), slot)?;
        let slots_per_epoch = self.epoch_schedule.slots_per_epoch;
        let cached_timestamps = self.cached_vote_timestamps();
        let mut bh = lock_recover(&self.branch.bankhash);
        if let Some(timestamps) = cached_timestamps {
            bh.vote_timestamps = timestamps;
        }
        let mut sysvars = self.branch.sysvars.lock().unwrap();
        // The parent is the replay frontier, which fork choice only advances onto
        // a confirmed child — so its hash is always in the chain. An absent parent
        // is a logic bug, not a recoverable case (fidelity: assert, don't default).
        let parent_hash = *bh.bank_hashes.get(&parent_slot).unwrap_or_else(|| {
            panic!(
                "parent bank hash for slot {parent_slot} absent from chain while replaying \
                 {slot}; fork choice should only commit a child of the frontier"
            )
        });
        let vote_ts_start = Instant::now();
        let recent = gather_recent_timestamps(&bh.vote_timestamps, slot, slots_per_epoch);
        self.branch
            .vote_timestamp_ns
            .fetch_add(elapsed_ns(vote_ts_start), Ordering::Relaxed);
        Ok(sysvars.advance(
            slot,
            parent_slot,
            parent_hash,
            &recent,
            &bh.epoch_stakes,
            &self.epoch_ctx().rent,
            [
                hashes.as_ref().map(|a| &a.account),
                clock.as_ref().map(|a| &a.account),
            ],
        ))
    }

    /// Fill the processor's sysvar cache through the active scratch when one
    /// is live: `prepare_slot` has already staged this slot's sysvar writes
    /// there, and the cache must observe the SLOT's values (the pre-scratch
    /// path read them from the overlay hot tier). The bootstrap caller has
    /// no scratch and reads committed state, exactly as before.
    pub fn refresh_sysvar_cache(&self, slot: Slot) {
        let ec = self.epoch_ctx();
        let cb = StoreCallback::with_scratch(
            self.store.clone(),
            self.active_scratch(),
            slot,
            ec.feature_set.clone(),
            ec.svm_stakes.clone(),
        );
        let processor = self.processor.read().unwrap();
        processor.reset_sysvar_cache();
        processor.fill_missing_sysvar_cache_entries(&cb);
    }

    /// Fixture feature state only. Native batch admission is unconditional.
    #[cfg(test)]
    pub(crate) fn relax_intrabatch_locks(&self) -> bool {
        self.epoch_ctx()
            .feature_set
            .is_active(&agave_feature_set::relax_intrabatch_account_locks::id())
    }

    /// Pinned `Bank::get_transaction_account_lock_limit`
    /// (runtime/src/bank.rs:3621-3629): `increase_tx_account_lock_limit`
    /// lifts the per-transaction account-lock limit to `MAX_TX_ACCOUNT_LOCKS`
    /// (128); otherwise 64. bm has no RuntimeConfig
    /// `transaction_account_lock_limit` override, so only the feature branch
    /// applies.
    pub(crate) fn tx_account_lock_limit(&self) -> usize {
        if self
            .epoch_ctx()
            .feature_set
            .snapshot()
            .increase_tx_account_lock_limit
        {
            MAX_TX_ACCOUNT_LOCKS
        } else {
            64
        }
    }

    /// Pinned `Bank::try_lock_accounts_with_results` (bank.rs:3666-3692)
    /// feeding `Accounts::lock_accounts` (accounts-db/src/accounts.rs:463-470)
    /// with replay's already-sanitized, all-Ok lock inputs: per index, a
    /// duplicate full message hash is `AlreadyProcessed` first, then
    /// `account_locks::validate_account_locks` enforces the lock limit and
    /// key uniqueness (`TooManyAccountLocks` / `AccountLoadedTwice`) — the
    /// pinned first-error-per-index ordering. Duplicate hashes invalidate the
    /// batch even when SIMD-83 permits account conflicts.
    ///
    /// Call for EVERY entry before dispatching any entry to execution. Return
    /// this as a bank admission error, not a per-transaction check result: Agave
    /// rejects the entry without executing its first copy or charging fees
    /// (blockstore_processor.rs:4380-4414). This set never crosses entry/bank
    /// boundaries and does not read or mutate the transaction status cache.
    pub(crate) fn check_entry_batch(
        &self,
        txs: &[impl TransactionMeta + SVMMessage],
    ) -> Result<(), TransactionError> {
        let tx_account_lock_limit = self.tx_account_lock_limit();
        let mut message_hashes = HashSet::with_capacity(txs.len());
        for tx in txs {
            if !message_hashes.insert(tx.message_hash()) {
                return Err(TransactionError::AlreadyProcessed);
            }
            validate_account_locks(tx.account_keys(), tx_account_lock_limit)?;
        }
        Ok(())
    }

    /// Per-slot block-cost admission over the sanitized transactions, in
    /// replay order (Phase 2 item: per-bank `CostTracker::try_add` from the
    /// pinned crate — exact upstream cost-model math and limits). Mirrors
    /// agave's replay placement (`check_block_cost_limits`, post-execution,
    /// first offender aborts the batch).
    ///
    /// Single-fork deviation, deliberate: agave rejects the BLOCK when
    /// admission fails (dead-slot verification); bm cannot skip a confirmed
    /// block, so an over-limit result is typed evidence (the rejecting error
    /// class + the offending signature + block cost at rejection) — loud,
    /// counted, and non-fatal while admission runs on estimated costs. The
    /// fatal/dead-bank decision moves to the actual-executed-cost
    /// reconciliation with the observer-bank execution integration.
    pub(crate) fn check_slot_cost_admission(
        &self,
        entry_txs: &[Vec<ReplayTransaction>],
    ) -> Result<(), CostAdmissionRejection> {
        let feature_set = self.epoch_ctx().feature_set.clone();
        let mut tracker = self.branch.cost_tracker.lock().unwrap();
        admit_transactions(&mut tracker, entry_txs, &feature_set)
    }

    /// Feed one EXECUTED transaction's actual cost into the slot's
    /// actual-cost tracker — agave's replay verification costs
    /// (`get_transaction_costs` + `check_block_cost_limits`,
    /// ledger/src/blockstore_processor.rs:342-381): the cost model consumes
    /// the real executed units + loaded data size, and `try_add` enforces
    /// the block budget with first-offender semantics. Over-limit here is
    /// what kills a block in agave; bm's split is the drop-vs-halt taxonomy:
    /// a SPECULATIVE bank over limit dies (`DeadClass::OverCost`), the
    /// canonical single-fork path stays evidence-mode (it cannot skip a
    /// 52%-confirmed block).
    pub(crate) fn admit_actual_cost(
        &self,
        tx: &ReplayTransaction,
        executed_units: u64,
        loaded_accounts_data_size: u32,
    ) -> Result<(), CostTrackerError> {
        let ec = self.epoch_ctx();
        let cost = CostModel::calculate_cost_for_executed_transaction(
            tx,
            executed_units,
            loaded_accounts_data_size,
            &ec.feature_set,
        );
        let mut tracker = self.branch.actual_cost_tracker.lock().unwrap();
        tracker.try_add(&cost).map(|_| ())
    }

    /// Whether the slot's ACTUAL executed costs exceeded the block budget
    /// (checked after replay; evidence for canonical slots, dead-bank for
    /// speculative ones). Reset by the next `prepare_slot`.
    pub(crate) fn actual_cost_exceeded(&self) -> bool {
        self.branch.actual_cost_exceeded.load(Ordering::Relaxed)
    }

    /// Snapshot the slot's execution constants once, to share across a group's
    /// parallel `execute_entry` calls. The blockhash window only changes at slot
    /// freeze, so this is stable for the whole slot's execution.
    pub(crate) fn slot_exec_env(&self) -> SlotExecEnv {
        // The execution blockhash is the PARENT slot's blockhash, held constant
        // for the whole slot — exactly agave's `bank.last_blockhash()` during
        // slot execution (the slot's own blockhash is registered only at the
        // boundary tick, after all batches). It seeds durable-nonce derivation
        // (`DurableNonce::from_blockhash`), so it must NOT be the per-entry hash.
        let (exec_blockhash, recent_set) = {
            let window = self.branch.recent_blockhashes.lock().unwrap();
            // F3: fail loud on an empty window rather than seeding a zero
            // blockhash. The window is always seeded (manifest 151-entry queue,
            // then every finalize pushes the slot's hash), so empty is a bug — and
            // a zero head would silently mis-seed durable-nonce derivation AND the
            // S1 PoH entry-hash `start_hash`, spuriously failing verification.
            let head = *window.front().expect(
                "blockhash-validity window is empty — cannot derive the execution blockhash",
            );
            let set: HashSet<Hash> = window.iter().copied().collect();
            (head, set)
        };
        let next_durable_nonce = DurableNonce::from_blockhash(&exec_blockhash);
        SlotExecEnv {
            exec_blockhash,
            blockhash_fee: lock_recover(&self.branch.bankhash)
                .fee_governor
                .last_blockhash_fee,
            recent_set,
            next_durable_nonce,
        }
    }

    /// Execute one entry's transactions and collect the result, WITHOUT touching
    /// the bank-hash accumulator or staging to the overlay. `&self`-only and
    /// free of driver-shared mutation, so a group of mutually non-conflicting
    /// entries can be executed concurrently (the SVM call takes a processor read
    /// lock; account reads come from the overlay's pre-group state, which is safe
    /// because the group's writable sets are disjoint). The feed must validate
    /// every entry with `check_entry_batch` before starting these handlers.
    #[cfg(test)]
    pub(crate) fn execute_entry(
        &self,
        env: &SlotExecEnv,
        slot: Slot,
        txs: &[ReplayTransaction],
    ) -> Result<EntryExec, TransactionError> {
        self.execute_entry_at(env, slot, txs, None)
    }

    /// Production supplies singleton slices plus original raw-entry/transaction
    /// coordinates. Batch-local result indices remain local to `txs`.
    #[cfg(test)]
    pub(crate) fn execute_entry_at(
        &self,
        env: &SlotExecEnv,
        slot: Slot,
        txs: &[ReplayTransaction],
        position: Option<TransactionPosition>,
    ) -> Result<EntryExec, TransactionError> {
        self.execute_entry_timeline(env, slot, txs, position, &mut ())
    }

    pub(crate) fn timeline_metadata(&self) -> Option<CompletedSlotVersion> {
        *self.branch.completion.lock().unwrap()
    }

    pub(crate) fn execute_entry_timeline<T: crate::feed::timeline::Worker>(
        &self,
        env: &SlotExecEnv,
        slot: Slot,
        txs: &[ReplayTransaction],
        position: Option<TransactionPosition>,
        timeline: &mut T,
    ) -> Result<EntryExec, TransactionError> {
        let _position = tracing::debug_span!(
            "replay_transaction",
            task_id = position.map(|p| p.task_id),
            entry_index = position.map(|p| p.entry_index),
            transaction_index = position.map(|p| p.transaction_index),
        )
        .entered();
        #[cfg(test)]
        TEST_ENTRY_PAYER.set(txs.first().map(|tx| *tx.fee_payer()));
        let ec = self.epoch_ctx();
        let cb = StoreCallback::with_scratch(
            self.store.clone(),
            self.active_scratch(),
            slot,
            ec.feature_set.clone(),
            ec.svm_stakes.clone(),
        );

        // F3: every field set explicitly (no `..Default::default()` on a
        // protocol-execution config) so a new SVM field fails the build and forces
        // a review instead of silently taking a default. Values match agave's
        // startup block replay.
        let active_reuse = self.active_compiled_reuse.read().unwrap();
        let config = TransactionProcessingConfig {
            program_load_cache: active_reuse
                .as_ref()
                .filter(|reuse| reuse.discovery_enabled())
                .map(|reuse| reuse as &dyn solana_svm::program_loader::ProgramLoadCache),
            // No simulation account overrides during replay.
            account_overrides: None,
            // Agave's BankForks enables this during startup replay above the
            // snapshot root; bm's single-fork replay is always in that mode.
            check_program_deployment_slot: true,
            // Replay does not record logs.
            log_messages_bytes_limit: None,
            // Agave replay uses false (`runtime/src/bank.rs:4164`): failed
            // cooperative program-cache assignment retries loading instead of
            // failing the transaction as the banking path may.
            limit_to_load_programs: false,
            recording_config: ExecutionRecordingConfig {
                enable_log_recording: false,
                enable_return_data_recording: false,
                enable_cpi_recording: false,
                enable_transaction_balance_recording: false,
            },
            // A block commits its processed txs including fees-only failures;
            // agave replay does NOT drop-on-failure or all-or-nothing the batch.
            drop_on_failure: false,
            all_or_nothing: false,
            // Leader-side durable-nonce size filter; agave: "must not be enabled
            // for replay".
            strict_nonce_size_check: false,
        };

        // Real per-tx fee + compute-budget limits, so the payer is debited the
        // exact fee a validator charges (base signature fee + ceil priority fee)
        // and the loaded-accounts/CU budget gates execution identically. A
        // malformed compute-budget instruction set yields Err, dropping the tx
        // (not processed) exactly as agave's check does.
        let check_start = Instant::now();
        timeline.mark(crate::feed::timeline::CHECK);
        // `ec` is hoisted once per entry — check_result previously re-acquired
        // the epoch RwLock + Arc-bumped per transaction.
        let check_results: Vec<TransactionCheckResult> = txs
            .iter()
            .map(|tx| self.check_result(&ec, tx, &env.recent_set, &env.next_durable_nonce))
            .collect();
        let status_bank = self.current_bank_id();
        assert_eq!(
            status_bank.slot, slot,
            "transaction checked in a foreign bank"
        );
        let check_results = {
            let status = self.status.lock().unwrap();
            let cache = &status
                .as_ref()
                .expect("mandatory transaction status cache")
                .cache;
            txs.iter()
                .zip(check_results)
                .map(|(tx, prior)| {
                    cache
                        .check_transaction(
                            status_bank,
                            tx.message_hash(),
                            tx.recent_blockhash(),
                            prior,
                        )
                        .unwrap_or_else(|error| panic!("status check integration failed: {error}"))
                })
                .collect()
        };
        let check_ns = elapsed_ns(check_start);
        timeline.mark(crate::feed::timeline::CHECK_END);

        let svm_start = Instant::now();
        timeline.mark(crate::feed::timeline::SVM);
        let output = {
            let processor = self.processor.read().unwrap();
            let effective_epoch_of_deployments = self
                .epoch_schedule
                .get_epoch(slot.saturating_add(DELAY_VISIBILITY_SLOT_OFFSET));
            let environment = TransactionProcessingEnvironment {
                blockhash: env.exec_blockhash,
                blockhash_lamports_per_signature: env.blockhash_fee,
                // bm replays pre-alpenglow mainnet history; agave derives this
                // from `get_alpenglow_genesis_certificate().is_some()`, false here.
                alpenglow_migration_succeeded: false,
                epoch_total_stake: ec.svm_stakes.total_stake().get(),
                feature_set: ec.svm_feature_set,
                // agave 4.1: one paired execution+deployment env, mirroring
                // Bank::load_and_execute_transactions.
                program_runtime_environments: ProgramRuntimeEnvironments::new(
                    processor.program_runtime_environment.clone(),
                    processor.program_runtime_environment_for_epoch(effective_epoch_of_deployments),
                ),
                rent: ec.rent.clone(),
            };
            processor.load_and_execute_sanitized_transactions(
                &cb,
                txs,
                check_results,
                &environment,
                &config,
            )
        };
        let svm_ns = elapsed_ns(svm_start);
        timeline.mark(crate::feed::timeline::SVM_END);
        timeline.native(&output.execute_timings);
        record_svm_timings(
            &output,
            svm_ns,
            cb.load_ns.load(Ordering::Relaxed),
            if self.is_speculative() {
                "speculative"
            } else {
                "canonical"
            },
        );

        // Pinned ledger/blockstore_processor::get_first_error runs before batch
        // commit. Outer errors reject the bank; inner execution errors and
        // FeesOnly remain processed results. Keep diagnostics below, but collect
        // no commit effects (including costs) from a rejected batch.
        let first_error = output
            .processing_results
            .iter()
            .find_map(|result| result.as_ref().err().cloned());

        // Collect signature count + fees + writes over PROCESSED transactions
        // (agave keys this on `Ok` results — executed plus fees-only, both
        // fee-paying). signature_count uses only transaction signatures
        // (precompile sigs excluded), matching `hash_internal_state`. Writes
        // dedup per pubkey in tx order (last writable wins). No shared-state
        // mutation here — folding into the bank hash + staging happens in
        // `commit_group`.
        let collect_start = Instant::now();
        timeline.mark(crate::feed::timeline::COLLECT);
        let mut signature_count: u64 = 0;
        let mut transaction_fee: u64 = 0;
        let mut prioritization_fee: u64 = 0;
        let mut writes: HashMap<Pubkey, solana_account::AccountSharedData> = HashMap::new();
        let mut successful_tx_indices = Vec::new();
        let mut oracle_votes = Vec::new();
        let mut stake_cache_updates = Vec::new();
        let mut program_updates = Vec::new();
        let mut status_updates = Vec::new();
        let mut vote_funnel = [[0u64; VOTE_FUNNEL_ERRORS.len()]; VOTE_FUNNEL_VERDICTS.len()];
        for (tx_index, (tx, result)) in txs.iter().zip(output.processing_results.iter()).enumerate()
        {
            // Cached Agave shape flag, not a bank-hash payload parse. Count before
            // the unprocessed early exit; the successful-vote collector is unchanged.
            if tx.is_simple_vote_transaction() {
                let (verdict, error) = vote_funnel_verdict(result);
                vote_funnel[verdict][error] += 1;
            }
            // P0-1 ALT diagnostic: every transaction invoking the ALT builtin
            // (create/extend/deactivate/freeze/close) is recorded with its
            // outcome and resulting table writes, so a later missing/inactive
            // -table fatal can be traced to whether the mutating transaction
            // landed. Runs before the `continue` so not-processed txs are
            // recorded too.
            if tx
                .program_instructions_iter()
                .any(|(program_id, _)| program_id == &solana_sdk_ids::address_lookup_table::id())
            {
                let mut table_writes = Vec::new();
                let outcome = match result {
                    Ok(ProcessedTransaction::Executed(executed)) if executed.was_successful() => {
                        for (index, (pubkey, account)) in executed
                            .loaded_transaction
                            .accounts
                            .iter()
                            .take(tx.account_keys().len())
                            .enumerate()
                        {
                            if tx.is_writable(index)
                                && executed.loaded_transaction.touched_flags[index]
                                && account.owner() == &solana_sdk_ids::address_lookup_table::id()
                            {
                                table_writes.push(crate::alt::table_write_summary(pubkey, account));
                            }
                        }
                        crate::alt::AltTxAuditOutcome::ExecutedOk
                    }
                    Ok(ProcessedTransaction::Executed(executed)) => {
                        crate::alt::AltTxAuditOutcome::ExecutedFailed(format!(
                            "{:?}",
                            executed.execution_details.status
                        ))
                    }
                    Ok(ProcessedTransaction::FeesOnly(fees_only)) => {
                        crate::alt::AltTxAuditOutcome::FeesOnly(format!(
                            "{:?}",
                            fees_only.load_error
                        ))
                    }
                    Err(error) => crate::alt::AltTxAuditOutcome::NotProcessed(format!("{error:?}")),
                };
                let writable_static_keys: Vec<Pubkey> = (0..tx.static_account_keys().len())
                    .filter(|&index| tx.is_writable(index))
                    .filter_map(|index| tx.static_account_keys().get(index).copied())
                    .collect();
                // Blocker-3 probe (2026-09-04): a load-error outcome on an
                // ALT-program tx is the missing-view signature — probe every
                // writable static key (the fee payer first) through every
                // tier at this exact moment. A hot tombstone names the slot
                // that staged the delete; base=absent with no pending write
                // names a lost create/fund write.
                if matches!(
                    outcome,
                    crate::alt::AltTxAuditOutcome::FeesOnly(_)
                        | crate::alt::AltTxAuditOutcome::NotProcessed(_)
                ) {
                    for key in &writable_static_keys {
                        tracing::warn!(
                            slot,
                            task_id = position.map(|p| p.task_id),
                            entry_index = position.map(|p| p.entry_index),
                            transaction_index = position.map_or(tx_index, |p| p.transaction_index + tx_index),
                            tx_index = position.map_or(tx_index, |p| p.transaction_index + tx_index),
                            key = %key,
                            view = %self.store.probe(key),
                            "missing-view probe on failed ALT-program tx"
                        );
                    }
                }
                crate::alt::record_alt_program_outcome(
                    slot,
                    position.map_or(tx_index, |p| p.transaction_index + tx_index),
                    position,
                    tx.signature(),
                    outcome,
                    &table_writes,
                    &writable_static_keys,
                );
            }
            let Ok(processed) = result else {
                continue;
            };
            if first_error.is_some() {
                continue;
            }
            status_updates.push((
                *tx.recent_blockhash(),
                *tx.message_hash(),
                tx.signature().as_ref().try_into().expect("signature size"),
                processed.status(),
            ));
            // Actual-cost admission (agave replay's committed-cost
            // verification): every PROCESSED tx feeds its real executed
            // units + loaded data size into the slot's actual tracker.
            if self
                .admit_actual_cost(
                    tx,
                    processed.executed_units(),
                    processed.loaded_accounts_data_size(),
                )
                .is_err()
            {
                self.branch
                    .actual_cost_exceeded
                    .store(true, Ordering::Relaxed);
            }
            signature_count = signature_count.saturating_add(tx.num_transaction_signatures());
            let fee_details = processed.fee_details();
            transaction_fee = transaction_fee.saturating_add(fee_details.transaction_fee());
            prioritization_fee =
                prioritization_fee.saturating_add(fee_details.prioritization_fee());
            match processed {
                ProcessedTransaction::Executed(executed) => {
                    if executed.was_successful() {
                        successful_tx_indices.push(tx_index);
                        if let Some(vote) = crate::oracle::vote_bank_hash(tx) {
                            oracle_votes.push(vote);
                        }
                        if !executed.programs_modified_by_tx.is_empty() {
                            program_updates.push(executed.programs_modified_by_tx.clone());
                        }
                        stake_cache_updates.extend(
                            executed
                                .loaded_transaction
                                .accounts
                                .iter()
                                .take(tx.account_keys().len())
                                .cloned(),
                        );
                        for (index, (pubkey, account)) in executed
                            .loaded_transaction
                            .accounts
                            .iter()
                            .take(tx.account_keys().len())
                            .enumerate()
                        {
                            if tx.is_writable(index)
                                && executed.loaded_transaction.touched_flags[index]
                                && !(tx.is_invoked(index) && !tx.is_instruction_account(index))
                            {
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
        let mode = if self.is_speculative() {
            "speculative"
        } else {
            "canonical"
        };
        for (verdict, counts) in VOTE_FUNNEL_VERDICTS.into_iter().zip(vote_funnel) {
            for (error, count) in VOTE_FUNNEL_ERRORS.into_iter().zip(counts) {
                if count != 0 {
                    counter!(
                        crate::metrics::REPLAY_VOTE_CANDIDATES,
                        "mode" => mode, "verdict" => verdict, "error" => error
                    )
                    .increment(count);
                }
            }
        }
        let collect_ns = elapsed_ns(collect_start);
        timeline.mark(crate::feed::timeline::COLLECT_END);

        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(EntryExec {
            oracle_votes,
            status_bank: Some(status_bank),
            status_updates,
            writes: writes.into_iter().collect(),
            initial_states: cb.take_initial_states(),
            signature_count,
            fee: FeeDetails::new(transaction_fee, prioritization_fee),
            successful_tx_indices,
            stake_cache_updates,
            program_updates,
            check_ns,
            svm_ns,
            load_ns: cb.load_ns.load(std::sync::atomic::Ordering::Relaxed),
            load_count: cb.load_count.load(std::sync::atomic::Ordering::Relaxed),
            collect_ns,
        })
    }

    /// Commit an already-executed entry on the dataflow handler that executed it:
    /// fold its signature count + fees into the bank-hash state, then apply its
    /// writes (lattice pre/post capture + overlay stage). The scheduler dispatches
    /// an entry only after its conflicting predecessors finish, so concurrent
    /// commits touch disjoint accounts and same-account writers commit strictly in
    /// slot order. The folded counters are additive and the per-account lattice
    /// capture is disjoint, making the result identical to serial in-order commit.
    ///
    /// D1: the lattice pre-slot ("parent") value comes from each entry's captured
    /// `initial_states` (harvested at load via `inspect_account`), so the commit
    /// no longer issues a separate parent `store.get`.
    pub(crate) fn commit_group(
        &self,
        slot: Slot,
        group: Vec<EntryExec>,
    ) -> Result<ApplyWritesProfile, OverlayError> {
        {
            let mut bh = lock_recover(&self.branch.bankhash);
            for entry in &group {
                bh.signature_count = bh.signature_count.saturating_add(entry.signature_count);
                bh.fee_collector.accumulate(&entry.fee);
            }
        }

        let stakes_cache = self.ready_stakes_cache();
        let mut profile = ApplyWritesProfile::default();
        for entry in group {
            let applied = self.apply_writes(slot, entry.writes, Some(&entry.initial_states))?;
            self.branch
                .oracle_votes
                .lock()
                .unwrap()
                .extend(entry.oracle_votes);
            if let Some(cache) = stakes_cache {
                for (pubkey, account) in entry.stake_cache_updates {
                    cache.try_check_and_store(
                        &pubkey,
                        &account,
                        self.new_warmup_cooldown_rate_epoch(),
                        self.use_fixed_point_stake_math(),
                    )?;
                }
            }
            if !entry.program_updates.is_empty() {
                let processor = self.processor.read().unwrap();
                let mut cache = processor.global_program_cache.write().unwrap();
                for updates in entry.program_updates {
                    cache.merge(&processor.program_runtime_environment, slot, &updates);
                }
            }
            if !entry.status_updates.is_empty() {
                let bank = entry
                    .status_bank
                    .expect("processed statuses have no exact bank");
                assert_eq!(
                    bank,
                    self.current_bank_id(),
                    "status commit in foreign bank"
                );
                let charge = self.store.reserve_retained_as(
                    crate::overlay::RetainedOwner::StatusBank,
                    entry.status_updates.len() as u64 * 2048,
                )?;
                let mut status = self.status.lock().unwrap();
                let status = status.as_mut().expect("mandatory transaction status cache");
                for (blockhash, message, signature, result) in entry.status_updates {
                    status
                        .cache
                        .record_transaction(bank, &blockhash, &message, &signature, &Ok(result))
                        .unwrap_or_else(|error| {
                            panic!("status insertion integration failed: {error}")
                        });
                }
                if let Some(attempt) = status
                    .attempt
                    .as_mut()
                    .filter(|attempt| attempt.prior_hash.is_some())
                {
                    assert_eq!(attempt.bank, bank);
                    attempt.charges.push(charge);
                } else {
                    status
                        .banks
                        .get_mut(&bank)
                        .expect("registered status bank")
                        .charges
                        .push(charge);
                }
            }
            profile.ns = profile.ns.saturating_add(applied.ns);
            profile.calls = profile.calls.saturating_add(applied.calls);
            profile.staged_writes = profile.staged_writes.saturating_add(applied.staged_writes);
        }
        Ok(profile)
    }

    /// Per-tx check stage, byte-exact to agave's
    /// `check_age_and_compute_budget_limits` + `check_transaction_age`
    /// (runtime/src/bank/check_transactions.rs): compute-budget/fee limits, then
    /// blockhash-age classification into normal (nonce_address=None) vs
    /// durable-nonce (nonce_address=Some), else `BlockhashNotFound`.
    fn check_result(
        &self,
        ec: &EpochContext,
        tx: &ReplayTransaction,
        recent_set: &HashSet<Hash>,
        next_durable_nonce: &DurableNonce,
    ) -> TransactionCheckResult {
        let config = tx.transaction_configuration(&ec.feature_set)?;
        let fee_details = calculate_fee_details(
            tx,
            LAMPORTS_PER_SIGNATURE,
            config.priority_fee_lamports,
            FeeFeatures::from(&*ec.feature_set),
        );
        let raise_cpi_limit = ec
            .feature_set
            .is_active(&raise_cpi_nesting_limit_to_8::id());
        let budget_and_limits = SVMTransactionExecutionAndFeeBudgetLimits {
            budget: SVMTransactionExecutionBudget {
                compute_unit_limit: u64::from(config.compute_unit_limit),
                heap_size: config.updated_heap_bytes,
                ..SVMTransactionExecutionBudget::new_with_defaults(raise_cpi_limit)
            },
            loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
            fee_details,
        };
        let nonce_address = self.resolve_nonce(tx, recent_set, next_durable_nonce)?;
        Ok(CheckedTransactionDetails::new(
            nonce_address,
            budget_and_limits,
        ))
    }

    /// Classify a tx by blockhash age, mirroring agave `check_transaction_age`:
    /// `None` when its recent_blockhash is a valid recent blockhash (normal tx),
    /// `Some(nonce_address)` when it's a verifiable durable-nonce tx, else
    /// `Err(BlockhashNotFound)` (drop — matches agave dropping a stale tx).
    fn resolve_nonce(
        &self,
        tx: &impl SVMMessage,
        recent_set: &HashSet<Hash>,
        next_durable_nonce: &DurableNonce,
    ) -> Result<Option<Pubkey>, TransactionError> {
        if recent_set.contains(tx.recent_blockhash()) {
            return Ok(None);
        }
        if let Some(nonce_address) = self.check_nonce_validity(tx, next_durable_nonce) {
            return Ok(Some(nonce_address));
        }
        Err(TransactionError::BlockhashNotFound)
    }

    /// Port of agave `check_nonce_transaction_validity` + `load_message_nonce_data`
    /// (check_transactions.rs:197-226): the tx is a valid durable-nonce tx iff its
    /// stored nonce can still advance and the on-chain nonce account verifies
    /// against the tx's recent_blockhash. Returns the nonce account address.
    fn check_nonce_validity(
        &self,
        message: &impl SVMMessage,
        next_durable_nonce: &DurableNonce,
    ) -> Option<Pubkey> {
        let nonce_is_advanceable = message.recent_blockhash() != next_durable_nonce.as_hash();
        if !nonce_is_advanceable {
            return None;
        }
        // agave 4.1's `SVMMessage::get_durable_nonce` takes no arg — it now
        // enforces the writable-static-nonce-account requirement unconditionally
        // (the `require_static_nonce_account` gate is permanent). Fully-qualified
        // to select the trait method over any inherent one.
        let nonce_address = SVMMessage::get_durable_nonce(message)?;
        // A StoreError here is FATAL (masking it as `None` would misclassify the
        // tx as non-nonce and diverge); a genuinely absent account returns None.
        let nonce_account = self
            .active_view(
                nonce_address,
                self.active_scratch()
                    .map_or(self.current_slot(), |scratch| scratch.birth_slot()),
            )
            .unwrap_or_else(|e| {
                panic!("fatal store error reading nonce account {nonce_address}: {e}")
            })?
            .account;
        verify_nonce_account(&nonce_account, message.recent_blockhash())?;
        Some(*nonce_address)
    }

    /// agave `Bank::deposit_or_burn_fee`'s SIMD-0232 collector selection
    /// (fee_distribution.rs:121-147): the collector is the slot leader's vote
    /// account's `block_revenue_collector` — read from the epoch-stakes
    /// snapshot that built THIS epoch's leader schedule — with the leader
    /// identity as the pre-v4 fallback (a dormant pre-v4 vote state accruing
    /// stake has no collector field). The per-epoch map builds lazily on
    /// first use; a missing leader vote account is agave's own `.expect`
    /// (fee_distribution.rs:137).
    fn block_revenue_collector(&self, ec: &EpochContext, leader: &SlotLeader) -> Pubkey {
        let collectors = ec.block_revenue_collectors.get_or_init(|| {
            let accounts = &ec
                .frozen_epochs
                .get(&ec.epoch)
                .unwrap_or_else(|| {
                    panic!(
                        "custom_commission_collector active but epoch {} vote accounts are \
                     unavailable from the epoch source",
                        ec.epoch
                    )
                })
                .vote_accounts;
            let map = accounts
                .iter()
                .map(|(vote_pubkey, (_, account))| {
                    let va = VoteAccount::try_from(account.clone()).unwrap_or_else(|error| {
                        panic!(
                            "frozen epoch-{} vote account {vote_pubkey} is invalid: {error}",
                            ec.epoch
                        )
                    });
                    (
                        *vote_pubkey,
                        va.vote_state_view().block_revenue_collector().copied(),
                    )
                })
                .collect();
            Arc::new(map)
        });
        *collectors
            .get(&leader.vote_address)
            .expect("The vote account for the leader must exist")
            .as_ref()
            .unwrap_or(&leader.id)
    }

    /// Distribute the slot's fees, run the incinerator, mark the slot in
    /// SlotHistory, then compute + chain the bank hash. Returns the computed hash
    /// (the feed compares it against the vote oracle). `pool` is the exec pool
    /// the T1 parallel lattice fold runs on (idle at freeze — the slot's
    /// handlers have joined). This is bm's foreground net fold, not pinned
    /// Agave's async enqueue/finish implementation in bank/accounts_lt_hash.rs.
    pub fn finalize_slot(
        &self,
        slot: Slot,
        parent_slot: Slot,
        last_blockhash: Hash,
        pool: &rayon::ThreadPool,
    ) -> Result<Hash, OverlayError> {
        // Register this slot's blockhash into the recency window — agave does
        // this at the boundary tick, after all batches; the next slot then reads
        // it as its parent's `last_blockhash`.
        {
            let mut window = self.branch.recent_blockhashes.lock().unwrap();
            let mut ages = self.branch.blockhash_ages.lock().unwrap();
            assert_eq!(
                window.len(),
                ages.len(),
                "missing bank-local blockhash ages"
            );
            for age in ages.iter_mut() {
                *age = age.checked_add(1).expect("blockhash age overflow");
            }
            window.push_front(last_blockhash);
            ages.push_front(0);
            while ages
                .back()
                .is_some_and(|age| *age > MAX_PROCESSING_AGE as u64)
            {
                ages.pop_back();
                window.pop_back();
            }
        }

        let ec = self.epoch_ctx();

        // Snapshot the per-slot state we need (release the lock before overlay
        // reads / apply_writes, which re-acquires it).
        let (deposit, burn, leader, signature_count, parent_hash) = {
            let bh = lock_recover(&self.branch.bankhash);
            let (deposit, burn) = bh.fee_collector.deposit_and_burn();
            (
                deposit,
                burn,
                bh.leaders.get(&slot).copied(),
                bh.signature_count,
                *bh.bank_hashes.get(&parent_slot).unwrap_or_else(|| {
                    panic!(
                        "parent bank hash for slot {parent_slot} absent from chain while \
                         finalizing {slot}"
                    )
                }),
            )
        };

        // Running-supply accounting (agave `distribute_transaction_fee_details`
        // + `run_incinerator`): capitalization drops by the burned base-fee half,
        // by any leader deposit that could NOT be credited (no leader / non-system
        // owner / rent-paying → agave adds it to the burn), and by the incinerator
        // balance zeroed this slot. Leader-credited fees and the priority fee stay
        // in supply (they just move), so they don't change capitalization.
        let mut cap_burn = burn;

        let mut writes = Vec::new();
        // Fee credit (burned if no leader, or the deposit fails validation).
        // With SIMD-0232 (`custom_commission_collector`) active, the recipient
        // is the leader's block-revenue collector (fee_distribution.rs:121-147)
        // and validation is `check_collector_account` unless depositing to the
        // leader's own vote account; otherwise the legacy leader-identity path
        // (system owner + rent-transition guards). agave's RewardInfo push
        // (fee_distribution.rs:151-159) is RPC metadata, not hashed — skipped.
        if deposit > 0 {
            let credited = if let Some(leader) = leader {
                if ec
                    .feature_set
                    .is_active(&agave_feature_set::custom_commission_collector::id())
                {
                    let collector_id = self.block_revenue_collector(&ec, &leader);
                    let account = self
                        .active_view(&collector_id, slot)?
                        .map(|overlay| overlay.account)
                        .unwrap_or_default();
                    let relax = ec
                        .feature_set
                        .is_active(&agave_feature_set::relax_post_exec_min_balance_check::id());
                    match fees::deposit_to_collector(
                        &collector_id,
                        &account,
                        deposit,
                        collector_id == leader.vote_address,
                        &ec.sanitize.reserved_account_keys,
                        &ec.rent,
                        relax,
                    ) {
                        Ok(updated) => {
                            writes.push((collector_id, updated));
                            true
                        }
                        Err(error) => {
                            // agave debug-logs and burns (fee_distribution.rs:162-174).
                            tracing::debug!(slot, %collector_id, %error, "burned tx fee deposit");
                            false
                        }
                    }
                } else {
                    let account = self
                        .active_view(&leader.id, slot)?
                        .map(|overlay| overlay.account)
                        .unwrap_or_default();
                    let relax = ec
                        .feature_set
                        .is_active(&agave_feature_set::relax_post_exec_min_balance_check::id());
                    match fees::deposit_to_leader(&account, deposit, &ec.rent, relax) {
                        Some(updated) => {
                            writes.push((leader.id, updated));
                            true
                        }
                        None => false,
                    }
                }
            } else {
                false
            };
            if !credited {
                cap_burn = cap_burn.saturating_add(deposit);
            }
        }
        // Incinerator: if credited this slot, its balance is burned to zero — and
        // that balance leaves the total supply.
        // A fee collector can itself be the incinerator. The deposit must land
        // before testing modification and reading its balance (pinned freeze).
        self.apply_writes(slot, std::mem::take(&mut writes), None)?;
        if lock_recover(&self.branch.bankhash)
            .touched
            .contains(&incinerator::id())
        {
            let incinerator_balance = self
                .active_view(&incinerator::id(), slot)?
                .map(|overlay| overlay.account.lamports())
                .unwrap_or(0);
            cap_burn = cap_burn.saturating_add(incinerator_balance);
            writes.push((incinerator::id(), fees::incinerated()));
        }
        if cap_burn > 0 {
            self.branch
                .capitalization
                .fetch_sub(cap_burn, Ordering::Relaxed);
        }
        // One produced block per finalized slot (cluster-skipped slots never
        // reach the feed) — block height indexes partitioned epoch-reward
        // distribution, so it advances exactly here.
        self.branch.block_height.fetch_add(1, Ordering::Relaxed);

        // SlotHistory marks the current slot present and RecentBlockhashes
        // registers this slot's blockhash (agave does both in freeze / at the
        // block boundary); the driver mixes both into the lattice below.
        self.apply_writes(slot, writes, None)?;
        let history = self.active_view(&sysvar::slot_history::id(), slot)?;
        let recent = self.active_view(&sysvar::recent_blockhashes::id(), slot)?;
        let blockhash_fee = {
            let mut bh = lock_recover(&self.branch.bankhash);
            let fee = bh.fee_governor.governor.lamports_per_signature;
            bh.fee_governor.last_blockhash_fee = fee;
            fee
        };
        let sysvar_writes = self.branch.sysvars.lock().unwrap().finalize(
            slot,
            last_blockhash,
            blockhash_fee,
            &ec.rent,
            [
                history.as_ref().map(|a| &a.account),
                recent.as_ref().map(|a| &a.account),
            ],
        );
        for (id, account) in sysvar_writes {
            self.store_sysvar_account(slot, id, account)?;
        }

        // Freeze: fold bm's net delta ONCE, then assemble the bank hash. Pinned
        // Bank::finish_accounts_lt_hash_updates instead joins async updates.
        // Live root publication uses frozen account root_delta. Only unit tests
        // retain the canonical fold output, after releasing the bank-hash lock.
        let cached_timestamps = self.cached_vote_timestamps();
        let changed = {
            let mut guard = lock_recover(&self.branch.bankhash);
            let bh = &mut *guard;
            if let Some(scratch) = self.active_scratch() {
                assert_eq!(scratch.birth_slot(), slot, "foreign-scratch freeze");
                assert_eq!(
                    scratch.is_speculative(),
                    self.is_speculative(),
                    "scratch freeze mode mismatch"
                );
                // Compare raw keys AND values before the fold removes
                // unchanged rewrites. Scratch freezes under its write lock.
                scratch.freeze(&bh.slot_final);
            }
            let changed = Self::mix_slot_delta(bh, pool);
            if let Some(timestamps) = cached_timestamps {
                bh.vote_timestamps = timestamps;
            }
            let bank_hash = bankhash::bank_hash(
                &parent_hash,
                signature_count,
                &last_blockhash,
                &bh.accumulator,
                &self.hard_forks,
                slot,
                parent_slot,
            );
            bh.bank_hashes.insert(slot, bank_hash);
            bh.bank_hashes
                .retain(|chained, _| *chained + CHAIN_RETAIN >= slot);
            changed
        };
        #[cfg(not(test))]
        drop(changed);
        #[cfg(test)]
        if !self.is_speculative() {
            self.branch
                .slot_write_delta
                .lock()
                .unwrap()
                .insert(slot, changed);
        }
        // The hash was chained above; re-read it for the return without
        // re-deriving (the insert is authoritative).
        let bank_hash = lock_recover(&self.branch.bankhash)
            .bank_hashes
            .get(&slot)
            .copied()
            .expect("bank hash just chained for this slot");
        let bank = self.current_bank_id();
        assert_eq!(bank.slot, slot, "freezing foreign status bank");
        self.freeze_status_bank(bank, bank_hash)
            .unwrap_or_else(|error| panic!("status freeze failed: {error}"));
        Ok(bank_hash)
    }

    /// Capture the one reusable resume checkpoint after replay has stopped at a
    /// fully sealed slot boundary.
    pub fn shutdown_checkpoint(&self, slot: Slot) -> bm_store::Checkpoint {
        let guard = lock_recover(&self.branch.bankhash);
        let bh = &*guard;
        let lt_hash = bh.accumulator.to_bytes().to_vec();
        let bank_hashes = bincode::serialize(&bh.bank_hashes).expect("serialize bank-hash chain");
        let mut fee_governor = bh.fee_governor.clone();
        fee_governor.signature_count = bh.signature_count;
        drop(guard);

        // Read the window blob without holding the bank-hash lock (separate
        // mutex; never nest the two).
        let recent_blockhashes = {
            let window = self.branch.recent_blockhashes.lock().unwrap();
            bincode::serialize(&*window).expect("serialize recent-blockhash window")
        };

        // Persist the running epoch-boundary state (capitalization + block height)
        // as of this frozen slot, so a resume restores them exactly rather than
        // reseeding stale snapshot-slot values.
        let running_state = bincode::serialize(&(
            self.branch.capitalization.load(Ordering::Relaxed),
            self.branch.block_height.load(Ordering::Relaxed),
        ))
        .expect("serialize running epoch-boundary state");
        let mut sections = self
            .stakes_cache
            .as_ref()
            .filter(|_| self.stakes_cache_ready.load(Ordering::Acquire))
            .map(|cache| {
                vec![(
                    crate::stakes::CHECKPOINT_SECTION.to_string(),
                    cache.checkpoint_blob(slot),
                )]
            })
            .unwrap_or_default();
        if let Some(source) = &self.epoch_source {
            sections.push((
                EPOCH_SOURCE_CHECKPOINT_SECTION.to_string(),
                source.checkpoint_blob(),
            ));
        }
        sections.push((
            crate::fee_governor::CHECKPOINT_SECTION.into(),
            bincode::serialize(&fee_governor).expect("serialize fee governor"),
        ));
        // The running inflation curve travels with every checkpoint so a
        // resume after a boundary (Bank::compute_and_apply_new_feature_activations)
        // restores the exact bank value instead of the manifest's.
        sections.push((
            INFLATION_CHECKPOINT_SECTION.to_string(),
            bincode::serialize(&self.epoch_ctx().inflation).expect("serialize running inflation"),
        ));
        // Phase 5 root-semantics marker: this checkpoint's durability
        // frontier (the applied root). Resumes REQUIRE it — a checkpoint
        // from the older commit-equals-root semantics is refused under the
        // reuse-is-clean-only rule (its driver state and store frontier
        // predate root application).
        sections.push((
            APPLIED_ROOT_CHECKPOINT_SECTION.to_string(),
            self.applied_root().to_le_bytes().to_vec(),
        ));
        let (id, parent_slot) = self
            .branch
            .execution
            .lock()
            .unwrap()
            .expect("mandatory exact checkpoint identity");
        assert_eq!(
            id.slot, slot,
            "checkpoint must describe the exact current frozen bank"
        );
        let hash = self
            .bank_hash_at(slot)
            .expect("checkpoint bank hash missing");
        let history = self
            .active_view(&sysvar::slot_history::id(), slot)
            .expect("checkpoint SlotHistory read")
            .expect("checkpoint SlotHistory missing");
        let history: SlotHistory =
            bincode::deserialize(history.account.data()).expect("checkpoint SlotHistory decode");
        let status = self.status.lock().unwrap();
        let status = status.as_ref().expect("mandatory status checkpoint");
        assert_eq!(
            status.banks.get(&id).and_then(|bank| bank.frozen_hash),
            Some(hash),
            "checkpoint bank not frozen"
        );
        sections.push((
            STATUS_CACHE_CHECKPOINT_SECTION.into(),
            status
                .cache
                .rooted_projection(id, hash, &history)
                .and_then(|cache| cache.checkpoint_blob())
                .expect("exact rooted status checkpoint"),
        ));
        sections.push((
            EXECUTED_ROOT_CHECKPOINT_SECTION.into(),
            bincode::serialize(&ExecutedRoot {
                id,
                bank_hash: hash,
                parent_slot,
            })
            .expect("serialize executed root"),
        ));
        sections.push((
            BLOCKHASH_AGES_CHECKPOINT_SECTION.into(),
            bincode::serialize(&*self.branch.blockhash_ages.lock().unwrap())
                .expect("serialize exact queue ages"),
        ));

        bm_store::Checkpoint {
            lt_hash,
            bank_hashes,
            recent_blockhashes,
            running_state,
            sections,
        }
    }

    pub fn seal_slot(&self, slot: Slot) -> Result<(), OverlayError> {
        // Design acceptance test 15 (the durable store never receives a
        // write above the highest applied root): root application advances
        // `applied_root` to the verified target BEFORE sealing, so this
        // invariant assert is the halt-on-bug guard for every seal.
        // Real assert (not debug_assert): the gate's release tests must
        // exercise it too — this is design acceptance test 15's guard.
        assert!(
            slot <= self.applied_root.load(Ordering::Acquire),
            "seal_slot({slot}) above the applied root — the durable store must never \
             receive a write above the highest applied root"
        );
        self.store.seal_slot(slot)
    }

    /// The highest applied root (durability frontier).
    pub fn applied_root(&self) -> Slot {
        self.applied_root.load(Ordering::Acquire)
    }

    /// Advance the applied root (root application only; monotone max).
    pub fn set_applied_root(&self, slot: Slot) {
        self.applied_root.fetch_max(slot, Ordering::AcqRel);
    }

    /// True while a speculative observer bank executes (canonical-only
    /// consumers check this).
    pub fn is_speculative(&self) -> bool {
        self.speculative.load(Ordering::Relaxed)
    }

    /// Begin a speculative execution window (feed Wait-state only): snapshot
    /// branch state for `end_speculative` to restore. `prepare_slot` allocates
    /// the candidate's scratch. Refuses an unpromoted canonical scratch
    /// (a programming error — speculation runs only between slots) and an
    /// nested execution. Reward payloads are shared; progress is bank-local.
    #[cfg(test)]
    pub(crate) fn begin_speculative(&self) -> Option<SpeculativeSnapshot> {
        self.begin_speculative_from(None)
    }

    fn capture_branch_state(&self, slot: Slot) -> FrozenBranchState {
        let bh = lock_recover(&self.branch.bankhash);
        FrozenBranchState {
            fee_governor: crate::fee_governor::FeeGovernorState {
                signature_count: bh.signature_count,
                ..bh.fee_governor.clone()
            },
            program_cache: self.branch.program_cache.lock().unwrap().clone(),
            slot,
            execution: *self.branch.execution.lock().unwrap(),
            completion: *self.branch.completion.lock().unwrap(),
            parent_hash: *self.branch.parent_hash.lock().unwrap(),
            oracle_votes: self.branch.oracle_votes.lock().unwrap().clone(),
            blockhash_ages: self.branch.blockhash_ages.lock().unwrap().clone(),
            epoch: self.epoch_ctx(),
            runtime_environment: self
                .processor
                .read()
                .unwrap()
                .program_runtime_environment
                .clone(),
            upcoming_environment: {
                let processor = self.processor.read().unwrap();
                let preparation = processor.epoch_boundary_preparation.read().unwrap();
                (
                    preparation.upcoming_epoch,
                    preparation.upcoming_environment.clone(),
                )
            },
            rewards: self.branch.reward_status.lock().unwrap().clone(),
            reward_charge: None,
            context_charge: None,
            epoch_stakes: bh.epoch_stakes.clone(),
            leaders: bh.leaders.clone(),
            capitalization: self.capitalization(),
            block_height: self.block_height(),
            recent_blockhashes: self.branch.recent_blockhashes.lock().unwrap().clone(),
            sysvars: self.branch.sysvars.lock().unwrap().clone(),
            accumulator: bh.accumulator.clone(),
            bank_hashes: bh.bank_hashes.clone(),
            vote_timestamps: bh.vote_timestamps.clone(),
        }
    }

    fn install_branch_state(&self, state: FrozenBranchState) {
        *lock_recover(&self.branch.program_cache) = state.program_cache;
        *lock_recover(&self.branch.execution) = state.execution;
        *lock_recover(&self.branch.completion) = state.completion;
        *lock_recover(&self.branch.parent_hash) = state.parent_hash;
        *lock_recover(&self.branch.oracle_votes) = state.oracle_votes;
        *lock_recover(&self.branch.blockhash_ages) = state.blockhash_ages;
        *self
            .epoch
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = state.epoch;
        *lock_recover(&self.branch.reward_status) = state.rewards;
        self.set_slot(state.slot);
        self.branch
            .capitalization
            .store(state.capitalization, Ordering::Relaxed);
        self.branch
            .block_height
            .store(state.block_height, Ordering::Relaxed);
        *lock_recover(&self.branch.recent_blockhashes) = state.recent_blockhashes;
        *lock_recover(&self.branch.sysvars) = state.sysvars;
        let mut bh = lock_recover(&self.branch.bankhash);
        bh.epoch_stakes = state.epoch_stakes;
        bh.signature_count = state.fee_governor.signature_count;
        bh.fee_governor = state.fee_governor;
        bh.leaders = state.leaders;
        bh.accumulator = state.accumulator;
        bh.bank_hashes = state.bank_hashes;
        bh.vote_timestamps = state.vote_timestamps;
    }

    fn begin_speculative_from(&self, parent: Option<&FrozenBank>) -> Option<SpeculativeSnapshot> {
        {
            let scratch = self.active_scratch.lock().unwrap();
            assert!(
                scratch.is_none(),
                "speculative execution with an unpromoted canonical scratch"
            );
            assert!(!self.is_speculative(), "nested speculative execution");
        }
        let ec = parent.map_or_else(|| self.epoch_ctx(), |parent| parent.state.epoch.clone());
        let state = self.capture_branch_state(self.current_slot());
        let mut graph = ForkAncestry::new(parent.map_or(state.slot, |parent| parent.anchor.0));
        graph.strict = true;
        if let Some(parent) = parent {
            for &(slot, ancestor) in &parent.ancestry {
                graph.insert_edge(slot, ancestor);
            }
        }
        let graph = SvmArc::new(SvmRwLock::new(graph));
        let discovery_enabled = parent.is_some();
        #[cfg(test)]
        let discovery_enabled =
            discovery_enabled && !self.disable_compiled_discovery.load(Ordering::Relaxed);
        // Declare leases before the private processor: local unwinding must drop
        // the processor first, including panic during exact-parent assignment.
        let active_reuse = parent.and_then(|_| {
            ActiveReuse::new_private(
                discovery_enabled
                    .then(|| self.compiled_discovery.clone())
                    .flatten(),
                self.store.retention_budget(),
            )
        });
        let mut processor = TransactionBatchProcessor::new_uninitialized(state.slot, ec.epoch);
        processor.program_runtime_environment = parent.map_or_else(
            || state.runtime_environment.clone(),
            |parent| parent.state.runtime_environment.clone(),
        );
        {
            let inherited = parent.map_or(&state, |parent| &parent.state);
            let mut preparation = processor.epoch_boundary_preparation.write().unwrap();
            preparation.upcoming_epoch = inherited.upcoming_environment.0;
            preparation.upcoming_environment = inherited.upcoming_environment.1.clone();
        }
        processor.set_execution_cost(
            ComputeBudget::new_with_defaults(ec.svm_feature_set.raise_cpi_nesting_limit_to_8)
                .to_cost(),
        );
        {
            let mut cache = processor.global_program_cache.write().unwrap();
            cache.latest_root_slot = parent.map_or(state.slot, |parent| parent.anchor.0);
            cache.set_fork_graph(SvmArc::downgrade(&graph));
        }
        register_builtins(&processor, &ec.feature_set);
        let program_map_charge = parent.and_then(|parent| {
            let retained = parent.state.program_cache.as_ref()?;
            assert_eq!(
                (retained.bank, retained.bank_hash),
                (parent.id, parent.hash)
            );
            // One entry per key. Covers private HashMap buckets, minimum Vec
            // allocation and Arc handles conservatively; source index is opaque.
            let bytes = std::mem::size_of_val(&*processor.global_program_cache.read().unwrap())
                as u64
                + retained.entries.len() as u64 * 512;
            let charge = match self.reserve_program_cache_bytes(
                crate::overlay::RetainedOwner::ProgramCacheMetadata,
                bytes,
            ) {
                Ok(charge) => charge,
                Err(OverlayError::RetentionExceeded { .. }) => return None,
                Err(error) => panic!("compiled cache metadata reservation: {error}"),
            };
            let mut cache = processor.global_program_cache.write().unwrap();
            for (key, seed) in &retained.entries {
                let Some(program) = seed.upgrade() else {
                    continue;
                };
                if !active_reuse
                    .as_ref()
                    .is_some_and(|reuse| reuse.acquire(&program))
                {
                    continue;
                }
                // V1 ignores last_modification_slot, just as the pinned public
                // get_flattened_entries exporter returns zero for this field.
                assert!(!cache.assign_program(
                    &processor.program_runtime_environment,
                    *key,
                    0,
                    program.entry.clone()
                ));
            }
            Some(charge)
        });
        let cache = self
            .ready_stakes_cache()
            .expect("speculative execution requires the live stake cache");
        match parent.and_then(|parent| parent.stakes.as_ref()) {
            Some(delta) => cache.begin_speculative_from(delta),
            None => cache.begin_speculative(),
        }
        let mut bh = lock_recover(&self.branch.bankhash);
        // From here on defensive driver teardown owns the leases, before the
        // private processor can be installed in the driver by the snapshot swap.
        *self.active_compiled_reuse.write().unwrap() = active_reuse;
        let snapshot = SpeculativeSnapshot {
            _program_map_charge: program_map_charge,
            state,
            processor: std::mem::replace(&mut *self.processor.write().unwrap(), processor),
            fee_collector: bh.fee_collector,
            signature_count: bh.signature_count,
            touched: std::mem::take(&mut bh.touched),
            slot_initial: std::mem::take(&mut bh.slot_initial),
            slot_final: std::mem::take(&mut bh.slot_final),
            cost_tracker: std::mem::take(&mut *self.branch.cost_tracker.lock().unwrap()),
            actual_cost_tracker: std::mem::take(
                &mut *self.branch.actual_cost_tracker.lock().unwrap(),
            ),
            actual_cost_exceeded: self.actual_cost_exceeded(),
            vote_timestamp_ns: self.branch.vote_timestamp_ns.load(Ordering::Relaxed),
            fatal_capture: self.fatal_capture.lock().unwrap().take(),
        };
        *self.active_fork_graph.lock().unwrap() = Some(graph);
        *self.active_parent.lock().unwrap() = parent.map(|parent| parent.accounts.clone());
        self.speculative.store(true, Ordering::Relaxed);
        Some(snapshot)
    }

    fn end_speculative_noop(&self) {
        if let Some(scratch) = self.active_scratch.lock().unwrap().take() {
            assert!(
                scratch.is_speculative(),
                "discarding canonical scratch as speculative"
            );
            scratch.discard();
        }
        self.speculative.store(false, Ordering::Relaxed);
    }

    /// Restore canonical workspace immediately. A successful retained capture
    /// already detached its scratch; failures discard the remaining private view.
    pub(crate) fn end_speculative(&self, snapshot: SpeculativeSnapshot) {
        let abandoned_status = self
            .active_scratch()
            .is_some()
            .then(|| self.current_bank_id())
            .filter(|id| snapshot.state.execution.map(|(parent, _)| parent) != Some(*id));
        // Restore driver state even if a shared cache lock was poisoned. Such a
        // fault is terminal, never downgraded to a dead speculative candidate.
        let cache_restore = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.ready_stakes_cache()
                .expect("speculative execution requires the live stake cache")
                .end_speculative();
        }));
        self.end_speculative_noop();
        self.install_branch_state(snapshot.state);
        let status_restore = abandoned_status.map_or(Ok(()), |_| self.abort_bank());
        let private_processor = std::mem::replace(
            &mut *self
                .processor
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            snapshot.processor,
        );
        // Entry handlers and their native batch caches have joined/unwound before
        // this boundary. Destroy the last private cache BEFORE recovered leases.
        // Even a rejected/unfrozen bank can merge native counters into a shared
        // rediscovered entry. Do not carry an ambiguous history into the next
        // bank merely because freeze/ranking was skipped on this attempt. Source
        // and destination can both outlive this scope: suppression is permanent
        // for the Discovery lifetime, not a reset of just today's observations.
        if private_processor
            .global_program_cache
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .stats
            .reloads
            .load(Ordering::Relaxed)
            != 0
            && let Some(discovery) = &self.compiled_discovery
        {
            discovery.suppress_history();
        }
        drop(private_processor);
        drop(
            self.active_compiled_reuse
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .take(),
        );
        *lock_recover(&self.active_parent) = None;
        *lock_recover(&self.active_fork_graph) = None;
        *lock_recover(&self.branch.cost_tracker) = snapshot.cost_tracker;
        *lock_recover(&self.branch.actual_cost_tracker) = snapshot.actual_cost_tracker;
        self.branch
            .actual_cost_exceeded
            .store(snapshot.actual_cost_exceeded, Ordering::Relaxed);
        self.branch
            .vote_timestamp_ns
            .store(snapshot.vote_timestamp_ns, Ordering::Relaxed);
        *lock_recover(&self.fatal_capture) = snapshot.fatal_capture;
        let mut bh = lock_recover(&self.branch.bankhash);
        bh.fee_collector = snapshot.fee_collector;
        bh.signature_count = snapshot.signature_count;
        bh.touched = snapshot.touched;
        bh.slot_initial = snapshot.slot_initial;
        bh.slot_final = snapshot.slot_final;
        drop(bh);
        if let Err(panic) = cache_restore {
            std::panic::resume_unwind(panic);
        }
        status_restore.expect("discard unretained status attempt");
    }

    pub fn note_canonical_block(&self, metadata: CompletedSlotVersion, hash: Hash) {
        assert!(!self.is_speculative());
        assert_eq!((metadata.slot, hash), self.chain_head());
        assert_eq!(metadata.slot, self.current_slot());
        assert_eq!(
            self.current_bank_id(),
            StatusBankId {
                slot: metadata.slot,
                block_id: metadata.block_id
            }
        );
        assert_eq!(
            *self.branch.completion.lock().unwrap(),
            Some(metadata),
            "canonical completion differs from execution input"
        );
        *self.canonical_block.lock().unwrap() = Some((metadata, hash));
    }

    /// Test-support fixture: the live canonical anchor's identity, when the
    /// workspace sits exactly on a frozen canonical bank. Production anchors
    /// retained execution through the writer's adopted root.
    #[cfg(test)]
    pub(crate) fn retained_canonical_identity(&self) -> Option<(CompletedSlotVersion, Hash)> {
        if self.is_speculative() || self.active_scratch().is_some() {
            return None;
        }
        (*self.canonical_block.lock().unwrap()).filter(|(metadata, hash)| {
            (metadata.slot, *hash) == self.chain_head()
                && metadata.slot == self.current_slot()
                && self.epoch_ctx().epoch == self.epoch_schedule.get_epoch(metadata.slot)
        })
    }

    /// Test-support fixture: snapshot the live canonical bank as a retained
    /// execution handle for descendant fixtures.
    #[cfg(test)]
    pub(crate) fn retained_canonical_parent(
        &self,
    ) -> Result<Option<Arc<RetainedExecution>>, OverlayError> {
        let Some((metadata, _)) = self.retained_canonical_identity() else {
            return Ok(None);
        };
        Ok(Some(Arc::new(RetainedExecution {
            metadata,
            bank: self.pin_current_bank()?,
        })))
    }

    pub fn pin_current_bank(&self) -> Result<Arc<FrozenBank>, OverlayError> {
        assert!(
            self.active_scratch().is_none() && !self.is_speculative(),
            "pin only after freeze and canonical promotion"
        );
        let (id, parent_slot) = self
            .branch
            .execution
            .lock()
            .unwrap()
            .expect("exact bank identity required");
        let (slot, hash) = self.chain_head();
        assert_eq!((id.slot, self.current_slot()), (slot, slot));
        assert_eq!(self.epoch_ctx().epoch, self.epoch_schedule.get_epoch(slot));
        assert_eq!(
            self.status
                .lock()
                .unwrap()
                .as_ref()
                .expect("status initialized")
                .banks
                .get(&id)
                .and_then(|b| b.frozen_hash),
            Some(hash)
        );
        let accounts = crate::observer::FrozenAccountView::anchor(slot, self.store.pin_current()?)?;
        let mut state = self.capture_branch_state(slot);
        state.program_cache = state
            .program_cache
            .filter(|cache| cache.bank == id && cache.bank_hash == hash);
        state.reward_charge = state.rewards.retain(&accounts.anchor)?;
        state.context_charge = Some(self.retain_epoch_context(&state, &accounts.anchor)?);
        let stakes = self
            .ready_stakes_cache()
            .expect("retained parent requires stake cache")
            .pin_history(accounts.anchor.clone())?;
        let charge = accounts.anchor.reserve_retained_as(
            crate::overlay::RetainedOwner::BankState,
            self.retained_state_bytes(&state, None, 0),
        )?;
        Ok(Arc::new(FrozenBank {
            account_identity: Arc::downgrade(&accounts),
            driver_id: self.identity.clone(),
            id,
            parent_slot,
            hash,
            anchor: (slot, hash),
            accounts,
            state,
            stakes: Some(stakes),
            ancestry: Vec::new(),
            _charge: charge,
        }))
    }

    /// Rebuild a surviving bank after rooting, without reexecution or changing
    /// any frozen protocol state. The caller visits descendants parent-first.
    pub(crate) fn rebase_observer_execution(
        &self,
        bank: &FrozenBank,
        parent: &FrozenBank,
        root: &FrozenBank,
    ) -> Result<Arc<RetainedExecution>, crate::observer_root::RootWriteError> {
        self.rebase_observer_execution_prepared(bank, parent, root, None)
    }

    pub(crate) fn prepare_rebase_stakes<'a>(
        &self,
        banks: impl Iterator<Item = Option<&'a FrozenBank>> + Clone,
        root: &FrozenBank,
        pool: &rayon::ThreadPool,
    ) -> Option<crate::stakes::RebasedStakesBatch> {
        // Eligibility is optional: do not use asserting/recovering accessors
        // here. Poisoned or unavailable state must defer to ordered validation,
        // which may first report a structural error in an earlier bank.
        if self.is_speculative()
            || self.active_scratch.lock().ok()?.is_some()
            || self.applied_root() != root.id.slot
            || !self.stakes_cache_ready.load(Ordering::Acquire)
        {
            return None;
        }
        let current = self.branch.execution.lock().ok()?.as_ref()?.0;
        let head = {
            let bankhash = self.branch.bankhash.lock().ok()?;
            bankhash
                .bank_hashes
                .iter()
                .max_by_key(|(slot, _)| **slot)
                .map(|(slot, hash)| (*slot, *hash))?
        };
        if current != root.id || head != (root.id.slot, root.hash) {
            return None;
        }
        // Account-anchor currency uses an asserting overlay accessor. It is
        // checked in the required serial path, before consuming these deltas;
        // pure preparation neither reads nor publishes account views.
        self.stakes_cache.as_deref()?.try_rebase_histories(
            banks.map(|bank| bank?.stakes.as_ref()),
            root.stakes.as_ref()?,
            pool,
            &self.store.retention_budget(),
        )
    }

    pub(crate) fn rebase_observer_execution_prepared(
        &self,
        bank: &FrozenBank,
        parent: &FrozenBank,
        root: &FrozenBank,
        prepared: Option<(BranchStakesDelta, u64)>,
    ) -> Result<Arc<RetainedExecution>, crate::observer_root::RootWriteError> {
        use crate::observer_root::RootWriteError;
        for bank in [bank, parent, root] {
            self.validate_observer_bank(bank, true)
                .map_err(RootWriteError::Invalid)?;
        }
        let metadata = bank.completion().ok_or_else(|| {
            RootWriteError::Invalid("rebase requires an executed descendant".into())
        })?;
        if self.is_speculative()
            || self.active_scratch().is_some()
            || self.current_bank_id() != root.id
            || self.chain_head() != (root.id.slot, root.hash)
            || self.applied_root() != root.id.slot
            || root.anchor != (root.id.slot, root.hash)
            || root.accounts.depth != 0
            || !root.accounts.anchor.is_current()
            || parent.anchor != (root.id.slot, root.hash)
            || parent.ancestry.len() != parent.accounts.depth
            || metadata.parent_slot != parent.id.slot
            || metadata.parent_block_id != parent.id.block_id
            || bank.parent_hash() != Some(parent.hash)
        {
            return Err(RootWriteError::Invalid(
                "rebase parent/root identity mismatch".into(),
            ));
        }
        let accounts_start = std::time::Instant::now();
        let accounts = bank.accounts.rebase(parent.accounts.clone())?;
        let accounts_ns = elapsed_ns(accounts_start);
        let cache = self
            .ready_stakes_cache()
            .expect("rebase requires stake cache");
        let stakes_start = std::time::Instant::now();
        let (stakes, stakes_ns) = prepared.unwrap_or_else(|| {
            let stakes = cache.rebase_history(
                bank.stakes.as_ref().expect("executed stake history"),
                root.stakes.as_ref().expect("root stake history"),
            );
            (stakes, elapsed_ns(stakes_start))
        });
        let mut ancestry = parent.ancestry.clone();
        ancestry.push((metadata.slot, metadata.parent_slot));
        let charge_start = std::time::Instant::now();
        let charge = accounts.anchor.reserve_retained_as(
            crate::overlay::RetainedOwner::BankState,
            self.retained_state_bytes(&bank.state, Some(&stakes), ancestry.len()),
        )?;
        let charge_ns = elapsed_ns(charge_start);
        ::metrics::counter!("bm_replay_rebase_detail_ns_total", "stage" => "accounts")
            .increment(accounts_ns);
        ::metrics::counter!("bm_replay_rebase_detail_ns_total", "stage" => "stakes")
            .increment(stakes_ns);
        ::metrics::counter!("bm_replay_rebase_detail_ns_total", "stage" => "charge")
            .increment(charge_ns);
        ::metrics::counter!("bm_replay_rebase_detail_total", "stage" => "descendants").increment(1);
        let (undo_entries, override_keys) = bank
            .stakes
            .as_ref()
            .map(|stakes| stakes.rebase_work_counts())
            .unwrap_or((0, 0));
        ::metrics::counter!("bm_replay_rebase_detail_total", "stage" => "stakes_undo_entries")
            .increment(undo_entries);
        ::metrics::counter!("bm_replay_rebase_detail_total", "stage" => "stakes_override_keys")
            .increment(override_keys);
        Ok(Arc::new(RetainedExecution {
            metadata,
            bank: Arc::new(FrozenBank {
                account_identity: Arc::downgrade(&accounts),
                driver_id: self.identity.clone(),
                id: bank.id,
                parent_slot: bank.parent_slot,
                hash: bank.hash,
                anchor: root.anchor,
                accounts,
                state: bank.state.clone(),
                stakes: Some(stakes),
                ancestry,
                _charge: charge,
            }),
        }))
    }

    fn retained_state_bytes(
        &self,
        state: &FrozenBranchState,
        stakes: Option<&BranchStakesDelta>,
        depth: usize,
    ) -> u64 {
        // Fixed rings occupy <1 MiB; additionally count original template payloads
        // and deserialized state, map slack, stake payloads and actual ancestry.
        (1u64 << 20)
            .saturating_add(self.sysvar_template_bytes)
            .saturating_add((state.bank_hashes.capacity() as u64).saturating_mul(128))
            .saturating_add((state.vote_timestamps.capacity() as u64).saturating_mul(128))
            .saturating_add((state.epoch_stakes.capacity() as u64).saturating_mul(128))
            .saturating_add((state.oracle_votes.capacity() as u64).saturating_mul(128))
            .saturating_add(stakes.map_or(0, |delta| delta.retained_bytes() as u64))
            .saturating_add((depth as u64).saturating_mul(64))
    }

    /// Optional reuse only: inability to retain code must not reject a bank that
    /// otherwise fits. All workers have joined before this snapshot is taken.
    fn reserve_program_cache_bytes(
        &self,
        owner: crate::overlay::RetainedOwner,
        bytes: u64,
    ) -> Result<RetainedCharge, OverlayError> {
        let budget = self.store.retention_budget();
        let limit = budget.limit();
        ::metrics::gauge!(crate::metrics::PROGRAM_CACHE_QUOTA, "owner" => owner.key())
            .set(budget.cache_quota(owner).expect("cache owner") as f64);
        // The owner subquota applies across retained lifetimes, in addition to
        // preserving the feed's global 1/16 required-publication headroom.
        let result = budget.reserve_below_as(owner, bytes, limit - (limit >> 4));
        if matches!(&result, Err(OverlayError::RetentionExceeded { .. })) {
            counter!(crate::metrics::PROGRAM_CACHE_REFUSED, "owner" => owner.key()).increment(1);
        }
        result
    }

    // bm optional residency policy, not a protocol constant or visibility rule.
    const PROGRAM_CACHE_IDLE_SLOTS: Slot = 8;

    fn retain_program_cache(
        &self,
        parent: &FrozenBank,
        bank: StatusBankId,
        hash: Hash,
    ) -> Result<Option<Arc<FrozenProgramCache>>, OverlayError> {
        use cache_admission_metrics::{AdmissionMetrics, Outcome};
        use solana_program_runtime::loaded_programs::MAX_LOADED_ENTRY_COUNT;
        let mut admission = AdmissionMetrics::default();
        let legacy_owners = false;
        #[cfg(test)]
        let legacy_owners =
            legacy_owners || self.legacy_strong_compiled_owners.load(Ordering::Relaxed);
        // An unavailable optional capture must not leave stale pool owners
        // pinning publication runway indefinitely. Active leases still defer
        // every refund until the native private processor has been destroyed.
        let abandon_residency = || {
            if !legacy_owners && let Some(pool) = &self.compiled_residency {
                pool.retain(|_| false);
            }
        };
        if !legacy_owners && self.compiled_residency.is_none() {
            admission.count(Outcome::PoolUnavailable, 1);
            return Ok(None);
        }
        let processor = self.processor.read().unwrap();
        let cache = processor.global_program_cache.read().unwrap();
        let native_reloads = cache.stats.reloads.load(Ordering::Relaxed) != 0;
        // Suppress even if every candidate is excluded or optional metadata is
        // refused below. A receipt is not needed to recognize ambiguous lineage.
        if native_reloads && let Some(discovery) = &self.compiled_discovery {
            discovery.suppress_history();
        }
        let graph = cache
            .fork_graph
            .as_ref()
            .expect("private cache graph")
            .upgrade()
            .expect("live private graph");
        let graph = graph.read().unwrap();
        // f03c7c3: a fresh private cache starts with zero insertions. Every V1
        // slot-version insertion (including seeds, builtins, migration merges and
        // cooperative loads) increments insertions before inserting; replacement,
        // unloading and pruning cannot increase cardinality. Neither bm metrics
        // nor SVM resets these stats. Hold the read lock through export.
        // This counter is per private bank, not cumulative replay uptime. Native
        // loading and modified-entry merge add at most two versions per account
        // key per transaction (<=256 keys); cooperative retries of an existing
        // version do not add cardinality. replay_slot owns a finite decoded input,
        // not a stream capable of cycling a private bank forever. Even the <=57
        // usable VA bits of our x86_64/aarch64 targets, allowing just ONE 8-byte
        // handle per owned transaction, bound this by 2^63 insertions plus the
        // fixed seed/builtin/migration tables, below u64 wrap. Actual transaction
        // storage, block-cost limits and host RAM are much tighter bounds. No
        // upcoming-program queue is inherited/recompiled by this private path.
        // Checked arithmetic refuses bounds too large for optional scratch;
        // neither the reservation nor the proof assumes 512 resident entries.
        let Some(selection_bytes) =
            compiled_reuse::selection_bytes(cache.stats.insertions.load(Ordering::Relaxed))
        else {
            abandon_residency();
            return Ok(None);
        };
        let selection_charge = match self.reserve_program_cache_bytes(
            crate::overlay::RetainedOwner::ProgramCacheMetadata,
            selection_bytes,
        ) {
            Ok(charge) => charge,
            Err(OverlayError::RetentionExceeded { .. }) => {
                admission.count(Outcome::SelectionMetadata, 1);
                abandon_residency();
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut candidates = cache.get_flattened_entries();
        let active_reuse = self.active_compiled_reuse.read().unwrap();
        candidates.sort_unstable_by_key(|(key, _, _)| *key);
        candidates.dedup_by_key(|(key, _, _)| *key);
        admission.count(Outcome::Candidate, candidates.len());
        if candidates.is_empty() || candidates.len() > MAX_LOADED_ENTRY_COUNT {
            admission.count(Outcome::EntryLimit, candidates.len());
            abandon_residency();
            return Ok(None);
        }
        candidates.retain_mut(|(key, score, candidate)| {
            // This accessor is public and UNGATED in pin 39bf2ac despite its
            // name. Inspect the latest entry, not just the loaded exporter:
            // a newer close/unloaded/failed-verification entry must not expose
            // an older compiled version. Incompatible environments cold-load.
            let Some(entry) = cache.get_slot_versions_for_tests(key).last() else {
                admission.count(Outcome::LatestNotLoaded, 1);
                return false;
            };
            let solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(_) =
                &entry.program
            else {
                admission.count(Outcome::LatestNotLoaded, 1);
                return false;
            };
            let excluded = if entry.program.get_environment()
                != Some(&processor.program_runtime_environment)
            {
                Some(Outcome::Environment)
            } else if entry.deployment_slot > bank.slot {
                Some(Outcome::FutureDeployment)
            } else if
            // Shared sibling/future stats are policy hints only. Propagation
            // never updates access: genuine idle code expires after 8 slots.
            bank
                .slot
                .saturating_sub(entry.latest_access_slot.load(Ordering::Relaxed))
                > Self::PROGRAM_CACHE_IDLE_SLOTS
                && entry.deployment_slot != bank.slot
            {
                Some(Outcome::Idle)
            } else if entry.deployment_slot > cache.latest_root_slot
                && !matches!(
                    graph.relation(entry.deployment_slot, bank.slot),
                    BlockRelation::Equal | BlockRelation::Ancestor
                )
            {
                Some(Outcome::Ancestry)
            } else {
                None
            };
            if let Some(outcome) = excluded {
                admission.count(outcome, 1);
                return false;
            }
            *candidate = entry.clone();
            *score = entry.retention_score();
            let history_enabled = true;
            #[cfg(test)]
            let history_enabled =
                history_enabled && !self.disable_cache_ranking_history.load(Ordering::Relaxed);
            if history_enabled && let Some(discovery) = &self.compiled_discovery {
                // Inherited entries need not pass through the loader callback in
                // this private bank. Accept only their exact wrapper receipt;
                // otherwise use native-issued provenance from the active loader.
                let receipt = parent
                    .state
                    .program_cache
                    .as_ref()
                    .and_then(|cache| {
                        cache
                            .entries
                            .binary_search_by_key(key, |(key, _)| *key)
                            .ok()
                            .and_then(|index| cache.entries[index].1.upgrade())
                            .filter(|program| SvmArc::ptr_eq(&program.entry, entry))
                            .and_then(|program| program.receipt.clone())
                    })
                    .or_else(|| active_reuse.as_ref().and_then(|reuse| reuse.receipt(entry)));
                if let Some(receipt) = receipt {
                    *score = discovery
                        .ranking_score(
                            &receipt,
                            entry,
                            &processor.program_runtime_environment,
                            native_reloads,
                            &self.store.retention_budget(),
                        )
                        .unwrap_or(*score);
                }
            }
            true
        });
        if candidates.is_empty() {
            abandon_residency();
            return Ok(None);
        }
        // Experiment only: signed arithmetic preserves ordering even at early
        // slots. Penalize floor(log2(actual charged payload bytes)), retaining
        // native recovery/frequency/access and exact-identity history semantics.
        if self.experimental_byte_cache_ranking.load(Ordering::Relaxed) {
            let adjusted = |score: u64, entry: &SvmArc<ProgramCacheEntry>| {
                let solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(
                    executable,
                ) = &entry.program
                else {
                    unreachable!("filtered loaded candidate")
                };
                let bytes = executable
                    .mem_size()
                    .saturating_add(std::mem::size_of_val(entry.as_ref()))
                    .saturating_add(std::mem::size_of_val(entry.stats.as_ref()))
                    .saturating_add(std::mem::size_of::<RetainedCompiledProgram>())
                    .saturating_add(6 * std::mem::size_of::<usize>());
                i128::from(score) - i128::from(bytes.max(1).ilog2())
            };
            candidates.sort_unstable_by(|(ka, sa, a), (kb, sb, b)| {
                adjusted(*sb, b)
                    .cmp(&adjusted(*sa, a))
                    .then_with(|| ka.cmp(kb))
            });
        } else {
            candidates.sort_unstable_by(|(key_a, score_a, _), (key_b, score_b, _)| {
                score_b.cmp(score_a).then_with(|| key_a.cmp(key_b))
            });
        }
        // First determine the desired set, then drop unwanted pool owners BEFORE
        // trying new payload reservations. Imported private leases intentionally
        // survive: reclamation can wait until teardown and next-bank admission.
        let mut desired_bytes = self
            .store
            .retention_budget()
            .cache_quota(crate::overlay::RetainedOwner::ProgramCache)
            .expect("payload quota");
        let rank_selection = true;
        #[cfg(test)]
        let rank_selection =
            rank_selection && !self.disable_ranked_cache_selection.load(Ordering::Relaxed);
        candidates.retain(|(_, _, entry)| {
            let bytes = Self::compiled_payload_bytes(entry);
            if rank_selection {
                let Some(remaining) = desired_bytes.checked_sub(bytes) else {
                    admission.payload(Outcome::RankedOut, bytes);
                    return false;
                };
                desired_bytes = remaining;
            }
            true
        });
        if !legacy_owners && let Some(pool) = &self.compiled_residency {
            pool.retain(|entry| {
                candidates
                    .iter()
                    .any(|(_, _, selected)| SvmArc::ptr_eq(entry, selected))
            });
        }
        let metadata_bytes = (std::mem::size_of::<FrozenProgramCache>()
            + 2 * std::mem::size_of::<usize>()
            // Includes frozen weak-held wrapper/control blocks after payload
            // expiration, Vec backing and allocation/charge headers.
            + candidates.len() * 1024) as u64;
        let metadata_charge = match self.reserve_program_cache_bytes(
            crate::overlay::RetainedOwner::ProgramCacheMetadata,
            metadata_bytes,
        ) {
            Ok(charge) => charge,
            Err(OverlayError::RetentionExceeded { .. }) => {
                admission.count(Outcome::OutputMetadata, candidates.len());
                abandon_residency();
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut entries = Vec::with_capacity(candidates.len());
        for (key, _, entry) in candidates {
            let bytes = Self::compiled_payload_bytes(&entry);
            let inherited = parent.state.program_cache.as_ref().and_then(|cache| {
                cache
                    .entries
                    .binary_search_by_key(&key, |(key, _)| *key)
                    .ok()
                    .and_then(|index| cache.entries[index].1.upgrade())
                    .filter(|program| SvmArc::ptr_eq(&program.entry, &entry))
            });
            let source = if inherited.is_some() {
                Outcome::Inherited
            } else {
                Outcome::Rediscovered
            };
            let inherited = inherited.or_else(|| {
                active_reuse
                    .as_ref()
                    .and_then(|reuse| reuse.acquired(&entry))
            });
            let (retained, outcome) = if let Some(inherited) = inherited {
                (inherited, source)
            } else {
                // SBPF mem_size includes ELF/rodata/registry and JIT allocation.
                // Conservatively include entry/stat/Arc metadata as well.
                let charge = match self
                    .reserve_program_cache_bytes(crate::overlay::RetainedOwner::ProgramCache, bytes)
                {
                    Ok(charge) => charge,
                    Err(OverlayError::RetentionExceeded { .. }) => {
                        admission.payload(Outcome::PayloadRefused, bytes);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                (
                    Arc::new(RetainedCompiledProgram {
                        entry: entry.clone(),
                        receipt: active_reuse
                            .as_ref()
                            .and_then(|reuse| reuse.receipt(&entry)),
                        _charge: charge,
                    }),
                    Outcome::Admitted,
                )
            };
            // Also lease newly charged entries: an optional second capture or a
            // refused publication must not refund while this processor owns code.
            let leased = active_reuse
                .as_ref()
                .is_some_and(|reuse| reuse.acquire(&retained));
            // The explicit old-owner control also supports historical standalone
            // selector fixtures which have no running private processor scope.
            if !leased && !legacy_owners {
                admission.payload(Outcome::PrivateLeaseRefused, bytes);
                continue;
            }
            admission.payload(outcome, retained._charge.bytes());
            if retained.receipt.is_none() {
                admission.count(Outcome::MissingReceipt, 1);
            }
            if let Some(discovery) = &self.compiled_discovery {
                discovery.register(&retained, &self.store.retention_budget());
            }
            let seed = FrozenCompiledSeed::Weak(Arc::downgrade(&retained));
            #[cfg(test)]
            let seed = if legacy_owners {
                FrozenCompiledSeed::Strong(retained.clone())
            } else {
                seed
            };
            if !legacy_owners {
                self.compiled_residency
                    .as_ref()
                    .expect("resident owner")
                    .insert(retained);
            }
            entries.push((key, seed));
        }
        if entries.is_empty() {
            return Ok(None);
        }
        drop(selection_charge);
        entries.sort_unstable_by_key(|(key, _)| *key);
        Ok(Some(Arc::new(FrozenProgramCache {
            bank,
            bank_hash: hash,
            entries,
            _charge: metadata_charge,
        })))
    }

    fn compiled_payload_bytes(entry: &SvmArc<ProgramCacheEntry>) -> u64 {
        let solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(executable) =
            &entry.program
        else {
            unreachable!("filtered loaded candidate")
        };
        executable
            .mem_size()
            .saturating_add(std::mem::size_of_val(entry.as_ref()))
            .saturating_add(std::mem::size_of_val(entry.stats.as_ref()))
            .saturating_add(std::mem::size_of::<RetainedCompiledProgram>())
            .saturating_add(6 * std::mem::size_of::<usize>()) as u64
    }

    fn retain_epoch_context(
        &self,
        state: &FrozenBranchState,
        pin: &crate::overlay::PinnedOverlayReader,
    ) -> Result<Arc<RetainedCharge>, OverlayError> {
        let mut retained = state.epoch.retention.lock().unwrap();
        if let Some(charge) = retained.upgrade() {
            return Ok(charge);
        }
        let ec = &state.epoch;
        let mut bytes = (1u64 << 20)
            .saturating_add((state.leaders.capacity() as u64).saturating_mul(256))
            .saturating_add((ec.bank_stakes.records().len() as u64).saturating_mul(512))
            .saturating_add((ec.svm_stakes.records().len() as u64).saturating_mul(512));
        for data in ec.frozen_epochs.values() {
            bytes =
                bytes.saturating_add((data.vote_accounts.capacity() as u64).saturating_mul(1024));
            for (_, account) in data.vote_accounts.values() {
                bytes = bytes.saturating_add(crate::overlay::retained_account_bytes(Some(account)));
            }
        }
        if let Some(votes) = &ec.boundary_vote_accounts {
            bytes = bytes.saturating_add((votes.capacity() as u64).saturating_mul(2048));
            for (_, vote) in votes.values() {
                bytes = bytes.saturating_add(vote.account().capacity() as u64);
            }
        }
        let charge =
            Arc::new(pin.reserve_retained_as(crate::overlay::RetainedOwner::BankState, bytes)?);
        *retained = Arc::downgrade(&charge);
        Ok(charge)
    }

    pub(crate) fn retained_parent_eligible(
        &self,
        parent: &FrozenBank,
        metadata: &CompletedSlotVersion,
    ) -> bool {
        self.frozen_parent_eligible(parent, metadata)
    }

    /// A bootstrap root and an executed bank obey the same identity/ancestry
    /// fence. No shred completion is synthesized for the bootstrap parent.
    pub(crate) fn frozen_parent_eligible(
        &self,
        parent: &FrozenBank,
        metadata: &CompletedSlotVersion,
    ) -> bool {
        self.validate_observer_bank(parent, false).is_ok()
            && self.status.lock().unwrap().as_ref().and_then(|status| {
                status
                    .banks
                    .get(&parent.id)
                    .and_then(|bank| bank.frozen_hash)
            }) == Some(parent.hash)
            && parent.state.epoch.epoch == self.epoch_schedule.get_epoch(parent.state.slot)
            && self.ready_stakes_cache().is_some_and(|cache| {
                parent
                    .stakes
                    .as_ref()
                    .is_some_and(|stakes| cache.owns_history(stakes))
            })
            && metadata.parent_slot == parent.id.slot
            && metadata.parent_block_id == parent.id.block_id
            && parent.accounts.depth < crate::observer::max_branch_depth_limit()
            && metadata.slot > metadata.parent_slot
            && (self.epoch_schedule.get_epoch(metadata.slot) == parent.state.epoch.epoch
                || (self.epoch_source.is_some()
                    && parent
                        .state
                        .epoch
                        .frozen_epochs
                        .contains_key(&self.epoch_schedule.get_epoch(metadata.slot))))
    }

    /// Metadata-only ordering test. Exact parent/context eligibility is checked
    /// after parent resolution; it must not inherit the canonical epoch number.
    pub(crate) fn retained_slot_supported(&self, metadata: &CompletedSlotVersion) -> bool {
        metadata.slot > metadata.parent_slot
    }

    /// The only production speculative entry point. The callback executes and
    /// freezes through normal replay; every return/error/unwind restores canonical
    /// state. Protocol validation errors are classified by the feed, not here.
    pub(crate) fn with_retained_parent<T, E: From<OverlayError>>(
        &self,
        parent: &FrozenBank,
        metadata: CompletedSlotVersion,
        replay: impl FnOnce() -> Result<T, E>,
    ) -> Result<Option<SpeculativeOutcome<T>>, E> {
        self.with_frozen_parent(parent, metadata, replay)
    }

    pub(crate) fn with_frozen_parent<T, E: From<OverlayError>>(
        &self,
        parent: &FrozenBank,
        metadata: CompletedSlotVersion,
        replay: impl FnOnce() -> Result<T, E>,
    ) -> Result<Option<SpeculativeOutcome<T>>, E> {
        let mut wall = crate::wall_metrics::Wall::new("parent", crate::wall_metrics::PARENT);
        self.store.check_flush_worker()?;
        if !self.frozen_parent_eligible(parent, &metadata) {
            self.store.check_flush_worker()?;
            wall.outcome("ineligible");
            return Ok(None);
        }
        wall.enter(1);
        let Some(snapshot) = self.begin_speculative_from(Some(parent)) else {
            self.store.check_flush_worker()?;
            wall.outcome("busy");
            return Ok(None);
        };
        let mut registered = false;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wall.enter(2);
            self.install_branch_state(parent.state.clone());
            let status_charge = parent
                .accounts
                .anchor
                .reserve_retained_as(crate::overlay::RetainedOwner::StatusBank, 1024)?;
            self.begin_bank_with_charge(metadata, Some(status_charge))
                .unwrap_or_else(|error| panic!("begin exact retained bank: {error}"));
            registered = true;
            if self.epoch_schedule.get_epoch(metadata.slot) > self.epoch_ctx().epoch
                && !self
                    .advance_epoch(metadata.slot)
                    .unwrap_or_else(|error| panic!("isolated epoch preparation failed: {error}"))
            {
                return Ok(None);
            }
            wall.enter(3);
            let outcome = replay()?;
            wall.enter(4);
            self.store.check_flush_worker()?;
            let overcost = self.actual_cost_exceeded();
            let bank =
                if overcost {
                    None
                } else {
                    let mut state = self.capture_branch_state(metadata.slot);
                    state.reward_charge = state.rewards.retain(&parent.accounts.anchor)?;
                    state.context_charge =
                        Some(self.retain_epoch_context(&state, &parent.accounts.anchor)?);
                    let hash = *state
                        .bank_hashes
                        .get(&metadata.slot)
                        .expect("retained bank was not frozen");
                    let stakes = self.ready_stakes_cache().unwrap().capture_speculative();
                    let mut ancestry = parent.ancestry.clone();
                    ancestry.push((metadata.slot, metadata.parent_slot));
                    let charge = parent.accounts.anchor.reserve_retained_bytes(
                        self.retained_state_bytes(&state, Some(&stakes), ancestry.len()),
                    )?;
                    let scratch = self.active_scratch().expect("frozen bank has no scratch");
                    assert_eq!(scratch.birth_slot(), metadata.slot);
                    let accounts = scratch.take_frozen_view()?;
                    self.active_scratch.lock().unwrap().take();
                    state.program_cache = self.retain_program_cache(
                        parent,
                        StatusBankId {
                            slot: metadata.slot,
                            block_id: metadata.block_id,
                        },
                        hash,
                    )?;
                    Some(Arc::new(RetainedExecution {
                        metadata,
                        bank: Arc::new(FrozenBank {
                            account_identity: Arc::downgrade(&accounts),
                            driver_id: self.identity.clone(),
                            id: StatusBankId {
                                slot: metadata.slot,
                                block_id: metadata.block_id,
                            },
                            parent_slot: Some(metadata.parent_slot),
                            hash,
                            anchor: parent.anchor,
                            accounts,
                            state,
                            stakes: Some(stakes),
                            ancestry,
                            _charge: charge,
                        }),
                    }))
                };
            if bank.is_some() {
                self.finish_bank_attempt();
            }
            Ok(Some(SpeculativeOutcome {
                outcome,
                bank,
                overcost,
            }))
        }));
        wall.enter(5);
        let status_cleanup = if registered
            && !matches!(
                &result,
                Ok(Ok(Some(SpeculativeOutcome { bank: Some(_), .. })))
            ) {
            self.abort_bank()
        } else {
            Ok(())
        };
        let rejected_capture = lock_recover(&self.fatal_capture).take();
        self.end_speculative(snapshot);
        wall.enter(6);
        status_cleanup
            .unwrap_or_else(|error| panic!("discard failed retained status attempt: {error}"));
        // Recheck shared authority AFTER every non-panicking attempt and its
        // restoration, including sanitation errors and clean preflight refusals.
        let result = match result {
            Ok(result) => Ok(self.store.check_flush_worker().map_err(E::from).and(result)),
            Err(panic) => Err(panic),
        };
        if let Some(control) = &self.timeline {
            control.finish_bank(matches!(&result, Ok(Ok(Some(executed))) if executed.bank.is_some() && !executed.overcost));
        }
        if !matches!(&result, Ok(Ok(_)))
            && let Some(capture) = rejected_capture
        {
            // Preserve the attempt in the diagnostic stream, not the restored
            // workspace's first-fatal slot. A rejected sibling must not supply
            // transaction evidence for an unrelated later terminal failure.
            tracing::warn!(
                slot = metadata.slot,
                block_id = %metadata.block_id,
                version_tag = %metadata.version_tag,
                parent_slot = metadata.parent_slot,
                parent_block_id = %metadata.parent_block_id,
                ?capture,
                "retained rejection transaction evidence"
            );
        }
        match result {
            Ok(result) => {
                match &result {
                    Ok(Some(_)) => wall.outcome("ok"),
                    Ok(None) => wall.outcome("deferred"),
                    Err(_) => {}
                }
                result
            }
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// The active scratch, if canonical replay is mid-slot. Shared with the
    /// SVM load callback and ALT loader for scratch-first reads.
    pub fn active_scratch(&self) -> Option<Arc<crate::observer::SpeculativeScratch>> {
        self.active_scratch.lock().unwrap().clone()
    }

    /// The active slot and its exact parent, or the canonical overlay outside a
    /// retained window. Used by nonce checks, direct-write initials and freeze.
    fn active_view(
        &self,
        pubkey: &Pubkey,
        slot: Slot,
    ) -> bm_store::Result<Option<crate::overlay::OverlayAccount>> {
        match self.active_scratch() {
            Some(scratch) => scratch.get(pubkey, slot),
            None => match self.active_parent.lock().unwrap().as_ref() {
                Some(parent) => parent.get(pubkey),
                None => self.store.get(pubkey),
            },
        }
    }

    /// Stage writes into the active slot's scratch when one is live (the
    /// retained production path — root publication uses `observer_root` and
    /// `commit_observer_bank`; legacy canonical callers use `promote_scratch`),
    /// else straight into the overlay (the
    /// pre-feed construction/restore paths' original behavior). Last-write
    /// -wins per pubkey under both destinations, so semantics are
    /// identical; only the durability boundary moves.
    fn stage_active(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
        scratch: Option<Arc<crate::observer::SpeculativeScratch>>,
    ) -> Result<(), OverlayError> {
        match scratch {
            Some(scratch) => {
                // Blocker-3 fence: a write staged into a scratch born for a
                // DIFFERENT slot is the silent-loss anatomy — the write
                // rides a scratch that a later promote for ITS birth slot
                // will never take (or a speculative drop discards). Fail
                // loud with both slots named.
                assert_eq!(
                    scratch.birth_slot(),
                    slot,
                    "foreign-scratch write: staging slot {slot} into a scratch born for {}",
                    scratch.birth_slot(),
                );
                assert_eq!(
                    scratch.is_speculative(),
                    self.is_speculative(),
                    "scratch staging mode mismatch"
                );
                for (pubkey, account) in writes {
                    scratch.try_stage_write(pubkey, account)?;
                }
                Ok(())
            }
            None => {
                assert!(
                    !self.replay_started.load(Ordering::Acquire),
                    "missing replay scratch for write to slot {slot}"
                );
                self.store.stage_commit(slot, writes)
            }
        }
    }

    /// Legacy canonical/test promotion into the overlay's pending buffer,
    /// requiring canonical authority. The production feed uses retained views
    /// and `observer_root` calls `commit_observer_bank` for the selected root path;
    /// it does not call this method. Legacy root application seals writes later.
    /// Deletes map to a zero-lamport account: the overlay's delete encoding
    /// (a canonical slot's SVM closes already arrive as zero-lamport writes, so the
    /// explicit-delete arm is the promote path's completeness guarantee).
    /// Kept public for the cross-crate `bm` boundary parity harness: dependencies
    /// of a binary test are compiled without this library's `cfg(test)`.
    pub fn promote_scratch(&self, slot: Slot) -> Result<(), OverlayError> {
        self.store.require_canonical_authority()?;
        assert!(
            !self.is_speculative(),
            "cannot promote a speculative execution"
        );
        let scratch = self
            .active_scratch
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("missing canonical scratch for promotion of slot {slot}"));
        assert!(
            !scratch.is_speculative(),
            "cannot promote speculative scratch {}",
            scratch.id()
        );
        // Blocker-3 fence: promoting anything but this slot's scratch
        // strands every write the other scratch still holds.
        assert_eq!(
            scratch.birth_slot(),
            slot,
            "foreign-scratch promote: committing slot {slot} but the scratch was born for {}",
            scratch.birth_slot(),
        );
        let delta = scratch.take_writes();
        let writes = delta
            .into_iter()
            .map(|(pubkey, entry)| match entry {
                crate::observer::ScratchDelta::Write(account) => (pubkey, account),
                crate::observer::ScratchDelta::Delete => (pubkey, AccountSharedData::default()),
            })
            .collect();
        self.store.stage_commit(slot, writes)?;
        self.finish_bank_attempt();
        tracing::debug!(
            slot,
            scratch_id = scratch.id(),
            speculative = scratch.is_speculative(),
            "scratch promoted to pending"
        );
        Ok(())
    }

    pub fn checkpoint_on_shutdown(
        &self,
        slot: Slot,
        checkpoint: bm_store::Checkpoint,
    ) -> Result<(), OverlayError> {
        self.store.checkpoint_on_shutdown(slot, checkpoint)
    }

    /// The single chokepoint for staged account writes. Under W1 the lattice mix
    /// is **deferred to freeze** (`mix_slot_delta`): here we only capture each
    /// account's pre-slot state ONCE and record its net post-slot value, then stage.
    /// This replaces bm's old per-write hashing with a net fold over distinct
    /// accounts. It is an adaptation, not pinned Agave's async enqueue/finish
    /// flow (Bank::{enqueue_on_chain_accounts_lt_hash_updates,
    /// enqueue_off_chain_accounts_lt_hash_updates, finish_accounts_lt_hash_updates}).
    ///
    /// S2: `apply_writes` runs concurrently on the handler threads (the dataflow
    /// path commits each entry on the handler that executed it, off the feed
    /// critical path). The continuous-dataflow scheduler dispatches an entry
    /// only once its conflicting predecessors have finished, so:
    ///   - concurrently-running entries touch DISJOINT writable sets, and
    ///   - same-account writers run STRICTLY SEQUENTIALLY, in slot order.
    ///
    /// That is exactly the invariant the first-/last-write-wins capture needs.
    ///
    /// `initials` is D1's captured parent map for an SVM entry (`Some`) — the
    /// first-loaded value of every writable loaded account, harvested at load via
    /// `inspect_account`, so no separate parent `store.get` is needed and the
    /// whole entry commits under ONE bankhash-lock acquisition (the map lookup is
    /// a cheap Arc-backed clone). `None` for the non-SVM sysvar/fee/incinerator/
    /// reward writes, which never pass through the SVM: those resolve the active
    /// account view outside the lock when an initial value is still needed.
    pub(crate) fn apply_writes(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
        initials: Option<&HashMap<Pubkey, Option<AccountSharedData>>>,
    ) -> Result<ApplyWritesProfile, OverlayError> {
        if writes.is_empty() {
            return Ok(ApplyWritesProfile::default());
        }
        // Validate and retain the destination BEFORE touching hash inputs.
        // A missing scratch after promotion/discard is not bootstrap.
        let scratch = self.active_scratch();
        assert!(
            scratch.is_some() || !self.replay_started.load(Ordering::Acquire),
            "missing replay scratch for write to slot {slot}"
        );
        let start = Instant::now();
        let staged_writes = writes.len() as u64;
        // SVM writes are reflected through EntryExec's successful-transaction
        // account list, never through their net write-set (which also contains
        // failed/fees-only rollback accounts). Direct Bank::store_accounts-style
        // writes use this list after stage_commit succeeds.
        let direct_stakes_cache = initials
            .is_none()
            .then(|| self.ready_stakes_cache())
            .flatten();
        let direct_stake_updates = direct_stakes_cache.is_some().then(|| writes.clone());
        if let Some(map) = initials {
            let mut bh = lock_recover(&self.branch.bankhash);
            for (pubkey, new) in &writes {
                bh.slot_final.insert(*pubkey, new.clone());
                bh.touched.insert(*pubkey);
                if bh.slot_initial.contains_key(pubkey) {
                    // A later same-account writer this slot; the parent was
                    // captured by the first writer (first-seen-wins).
                    continue;
                }
                // A written account is always a writable loaded account, so it
                // MUST be in the captured map — a miss is a fidelity bug (fail
                // loud, never guess; the feed's catch_unwind converts the panic
                // into a fatal halt).
                let prev = map
                    .get(pubkey)
                    .unwrap_or_else(|| {
                        panic!(
                            "written account {pubkey} missing from the entry's \
                             inspect_account capture while committing slot {slot}"
                        )
                    })
                    .clone();
                // An absent capture marks a birth. The bounded trace ring
                // follows recent births, but can evict them before durability.
                if prev.is_none() && new.lamports() > 0 {
                    crate::overlay::trace_birth(*pubkey);
                }
                bh.slot_initial.insert(*pubkey, prev);
            }
        } else {
            // Batched per CALL (not per write): one lock acquisition inserts the
            // whole write-set into slot_final/touched and collects the
            // first-writer subset, the parent-value reads (`store.get`,
            // potentially a base/cache miss) run outside the lock, then one
            // second acquisition records all captures.
            let mut need_capture: Vec<Pubkey> = Vec::new();
            {
                let mut bh = lock_recover(&self.branch.bankhash);
                for (pubkey, new) in &writes {
                    bh.slot_final.insert(*pubkey, new.clone());
                    bh.touched.insert(*pubkey);
                    if !bh.slot_initial.contains_key(pubkey) {
                        need_capture.push(*pubkey);
                    }
                }
            }
            // First writer of each account this slot: capture its pre-slot value.
            // Nothing is staged for it yet (this call stages below, and no
            // concurrent handler shares a pubkey — same-account writers never run
            // concurrently), so the overlay read returns the parent value. The
            // `entry`/`or_insert` guard stays as belt-and-suspenders.
            if !need_capture.is_empty() {
                let mut prevs: Vec<(Pubkey, Option<AccountSharedData>)> =
                    Vec::with_capacity(need_capture.len());
                for pubkey in &need_capture {
                    prevs.push((
                        *pubkey,
                        self.active_view(pubkey, slot)?
                            .map(|overlay| overlay.account),
                    ));
                }
                let mut bh = lock_recover(&self.branch.bankhash);
                for (pubkey, prev) in prevs {
                    if prev.is_none()
                        && let Some(new) = writes.iter().find(|(key, _)| key == &pubkey)
                        && new.1.lamports() > 0
                    {
                        crate::overlay::trace_birth(pubkey);
                    }
                    bh.slot_initial.entry(pubkey).or_insert(prev);
                }
            }
        }
        self.stage_active(slot, writes, scratch)?;
        if let (Some(cache), Some(updates)) = (direct_stakes_cache, direct_stake_updates) {
            for (pubkey, account) in updates {
                cache.try_check_and_store(
                    &pubkey,
                    &account,
                    self.new_warmup_cooldown_rate_epoch(),
                    self.use_fixed_point_stake_math(),
                )?;
            }
        }
        Ok(ApplyWritesProfile {
            ns: elapsed_ns(start),
            calls: 1,
            staged_writes,
        })
    }

    /// Capture while the frozen candidate's cache is still active, before a
    /// speculative window restores its parent. No accounts-store scan.
    pub(crate) fn bank_vote_lockouts(&self, slot: Slot) -> crate::shadow::BankVoteLockouts {
        let accounts = self
            .ready_stakes_cache()
            .expect("frozen bank vote statistics require the live stake cache")
            .vote_accounts();
        crate::shadow::BankVoteLockouts::collect(slot, &accounts)
    }

    fn cached_vote_timestamps(&self) -> Option<HashMap<Pubkey, (Slot, UnixTimestamp)>> {
        let cache = self.ready_stakes_cache()?;
        let ec = self.epoch_ctx();
        Some(
            cache
                .vote_accounts()
                .into_iter()
                .filter_map(|(key, (_, vote))| {
                    if !ec.bank_stakes.stakes().contains_key(&key) {
                        return None;
                    }
                    let last = vote.vote_state_view().last_timestamp();
                    Some((key, (last.slot, last.timestamp)))
                })
                .collect(),
        )
    }

    fn ready_stakes_cache(&self) -> Option<&ReplayStakesCache> {
        let cache = self.stakes_cache.as_deref()?;
        assert!(
            self.stakes_cache_ready.load(Ordering::Acquire),
            "replay started before the stake cache durable delta was initialized"
        );
        Some(cache)
    }

    /// Fold this slot's net accounts-delta lattice hash into the cumulative
    /// accumulator ONCE, at freeze — bm's adaptation of pinned Agave's account
    /// hashing. Native `Bank::enqueue_on_chain_accounts_lt_hash_updates` and
    /// `Bank::enqueue_off_chain_accounts_lt_hash_updates` submit async work;
    /// `Bank::finish_accounts_lt_hash_updates` joins it at freeze
    /// (runtime/src/bank/accounts_lt_hash.rs at f03c7c3). bm walks the slot's net
    /// write-set (one entry per modified pubkey); for each: if the account was
    /// alive before the slot and is byte-equal now (`accounts_equal`), it didn't
    /// actually change, so skip it; otherwise mix the previous state out and the
    /// current state in. A zero-lamport `curr` hashes to the lattice identity, so
    /// a deletion correctly contributes only `mix_out(prev)`. The cumulative
    /// fold costs O(distinct accounts), not O(writes). Regrouping the same
    /// contributions is valid lattice algebra, but does not independently prove
    /// bm's first-seen capture/input coverage equivalent to native execution.
    ///
    /// bm runs the fold in parallel 128-pubkey chunks on the supplied pool,
    /// then mixes the reduced delta once. This foreground chunking is not the
    /// pinned async implementation. For the same inputs, chunking agrees with
    /// the serial fold: the lattice is element-wise
    /// wrapping-add (commutative + associative), so chunking/reduction order
    /// cannot change the result. Historically this was the dominant serial cost
    /// inside `finalize_slot`
    /// (~24 ms/slot on the feed thread, 2026-07-14 live sample).
    ///
    /// Returns the slot's net CHANGED write-set (created, deleted, or
    /// byte-modified accounts — the exact accounts the lattice just mixed),
    /// sorted by pubkey for deterministic downstream consumption: the bridge
    /// account-batch source for legacy callers. Unchanged (loaded-but-byte-equal)
    /// accounts are excluded by bm's net comparison, so a store that wrote nothing
    /// observable yields an empty vec. Returned accounts are moved from consumed
    /// state; collecting, filtering and sorting still do work.
    fn mix_slot_delta(
        bh: &mut BankHashState,
        pool: &rayon::ThreadPool,
    ) -> Vec<(Pubkey, AccountSharedData)> {
        let slot_final = std::mem::take(&mut bh.slot_final);
        let slot_initial = std::mem::take(&mut bh.slot_initial);
        // WS1: mirror committed vote-program writes into the resident
        // vote-timestamp map (the net value per slot; the map is keyed per
        // pubkey and `slot_final` holds one net entry per pubkey, so iteration
        // order across distinct pubkeys is irrelevant). Serial: it mutates
        // `bh` and only touches the staked-vote-account subset.
        for (pubkey, curr) in &slot_final {
            if bh.epoch_stakes.contains_key(pubkey) {
                update_vote_timestamp(&mut bh.vote_timestamps, pubkey, curr);
            }
        }
        // bm's foreground fold chunk size; pinned Agave uses async hash jobs.
        const CHUNK_SIZE: usize = 128;
        let mut items: Vec<(Pubkey, AccountSharedData)> = slot_final.into_iter().collect();
        let delta = pool.install(|| {
            items
                .par_iter()
                .fold_chunks(CHUNK_SIZE, LtHash::identity, |mut accum, (pubkey, curr)| {
                    let prev = slot_initial.get(pubkey).and_then(|prev| prev.as_ref());
                    if let Some(prev) = prev {
                        // Unmodified this slot (alive before AND byte-equal now)
                        // contributes nothing to bm's net delta.
                        if accounts_equal(prev, curr) {
                            return accum;
                        }
                        accum.mix_out(&bankhash::account_lt_hash(pubkey, prev));
                    }
                    // A zero-lamport `curr` hashes to the lattice identity, so a
                    // deletion correctly contributes only the `mix_out` above.
                    accum.mix_in(&bankhash::account_lt_hash(pubkey, curr));
                    accum
                })
                .reduce(LtHash::identity, |mut accum, elem| {
                    accum.mix_in(&elem);
                    accum
                })
        });
        bh.accumulator.mix_in_delta(&delta);
        // Same skip rule as the lattice fold: alive-before AND byte-equal now
        // did not observably change, so it is not an account update.
        items.retain(|(pubkey, curr)| {
            !slot_initial
                .get(pubkey)
                .and_then(|prev| prev.as_ref())
                .is_some_and(|prev| accounts_equal(prev, curr))
        });
        items.sort_unstable_by_key(|(pubkey, _)| *pubkey);
        items
    }

    /// Unit-test-only canonical freeze adapter. `None` means no canonical freeze
    /// stashed this slot since its last take (speculative freezes never stash).
    /// This API and its storage do not exist in production; root writes come from
    /// frozen bank views in `observer_root` through `commit_observer_bank`.
    #[cfg(test)]
    pub fn take_slot_write_delta(&self, slot: Slot) -> Option<Vec<(Pubkey, AccountSharedData)>> {
        self.branch.slot_write_delta.lock().unwrap().remove(&slot)
    }
}

/// Consume already-collected pinned SVM details without per-program labels or
/// extra timers. Emit before rejection: cold loading in discarded work matters.
fn record_svm_timings(
    output: &solana_svm::transaction_processor::LoadAndExecuteSanitizedTransactionsOutput,
    call_ns: u64,
    account_lookup_ns: u64,
    mode: &'static str,
) {
    let timings = &output.execute_timings;
    let details = &timings.details;
    use solana_svm_timings::ExecuteTimingType;
    // Pinned ExecuteUs includes ProgramCacheUs (load/compile/locks/cooperative
    // waits), filtering and execution. LoadUs is transaction-account loading;
    // callback lookups also occur in other stages. Do not add these scopes.
    let micros = [
        (
            "program_cache",
            timings.metrics[ExecuteTimingType::ProgramCacheUs].0,
        ),
        ("load", timings.metrics[ExecuteTimingType::LoadUs].0),
        ("execute", timings.metrics[ExecuteTimingType::ExecuteUs].0),
        (
            "program_register_syscalls",
            details.create_executor_register_syscalls_us.0,
        ),
        ("program_load_elf", details.create_executor_load_elf_us.0),
        (
            "program_verify_code",
            details.create_executor_verify_code_us.0,
        ),
        (
            "program_jit_compile",
            details.create_executor_jit_compile_us.0,
        ),
        (
            "get_or_create_executor",
            details.get_or_create_executor_us.0,
        ),
        ("vm_create", details.create_vm_us.0),
        ("vm_execute_inner", details.execute_us.0),
        ("serialize", details.serialize_us.0),
        ("deserialize", details.deserialize_us.0),
        (
            "process_message",
            timings.execute_accessories.process_message_us.0,
        ),
    ];
    let mut values = [0; 15];
    for (value, (_, micros)) in values.iter_mut().zip(micros) {
        *value = micros.saturating_mul(1000);
    }
    values[13] = call_ns;
    values[14] = account_lookup_ns;
    crate::svm_metrics::record(values, mode);
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

/// Lowercase hex for the fatal-evidence artifact (no external hex dependency).
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    out
}

/// Verbatim `solana-account 4.3.1` `shared_serialize_data` (lib.rs:361-369),
/// the implementation behind agave's `account.set_state` in partitioned reward
/// distribution (Bank::build_updated_stake_reward): refuse a state larger than the
/// existing buffer, else serialize into the buffer PREFIX — the account's data
/// length (and any trailing bytes) is preserved. The `bincode` feature of
/// `solana-account` is not enabled workspace-wide, so the exact semantics are
/// reproduced here instead of calling `StateMut::set_state`.
fn serialize_stake_state_in_place(
    account: &mut AccountSharedData,
    state: &StakeStateV2,
) -> Result<(), bincode::Error> {
    if bincode::serialized_size(state)? > account.data().len() as u64 {
        return Err(Box::new(bincode::ErrorKind::SizeLimit));
    }
    bincode::serialize_into(account.data_as_mut_slice(), state)
}

/// Recompute the snapshot bank's OWN hash from the manifest seed and confirm it
/// matches the manifest's recorded `bank_hash`. A MATCH proves the bank-hash
/// formula, the per-account lattice preimage, and the seed parsing are all
/// byte-exact against known-good cluster data — independent of replay fidelity.
///
/// A MISMATCH means every computed hash this run produces is untrustworthy, so it
/// is a hard fail (fidelity discipline: assert invariants, never press past a
/// known divergence). This runs once at construction, before any slot replays.
fn self_check(accumulator: &AccountsLtHash, seed: &BankHashSeed, hard_forks: &HardForks) {
    let recomputed = bankhash::bank_hash(
        &seed.parent_hash,
        seed.signature_count,
        &seed.last_blockhash,
        accumulator,
        hard_forks,
        seed.snapshot_slot,
        seed.parent_slot,
    );
    assert_eq!(
        recomputed, seed.bank_hash,
        "bank-hash self-check FAILED at slot {}: recomputed {recomputed} != manifest {} — the \
         bank-hash formula, lattice preimage, or seed parsing is wrong, so no computed hash this \
         run would match the cluster",
        seed.snapshot_slot, seed.bank_hash,
    );
    tracing::info!(
        slot = seed.snapshot_slot,
        bank_hash = %seed.bank_hash,
        "bank-hash self-check PASSED (formula + lattice seed verified against manifest)"
    );
}

fn restore_hard_forks(entries: &[(Slot, usize)]) -> HardForks {
    let mut hard_forks = HardForks::default();
    for (slot, count) in entries {
        assert!(*count > 0, "hard-fork registration count must be nonzero");
        for _ in 0..*count {
            hard_forks.register(*slot);
        }
    }
    let restored = hard_forks.iter().copied().collect::<Vec<_>>();
    assert_eq!(
        restored, entries,
        "manifest hard-fork entries must be strictly slot-sorted and unique"
    );
    hard_forks
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic mid-slot (caught by the feed's catch_unwind) can poison this lock;
    // the protected state is still structurally valid, so recover rather than
    // cascade a second panic that would kill the feed thread.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// WS1: filter the resident vote-timestamp map to the accounts whose last vote
/// is within the epoch window, for the stake-weighted Clock estimate. Pure
/// in-RAM (no store reads) — the resident map (`BankHashState::vote_timestamps`)
/// is refreshed from the installed live vote cache by `cached_vote_timestamps`.
/// Iterating the frozen staked set is byte-identical to agave: an unstaked vote
/// account contributes zero weight and cannot move the stake-weighted median.
fn gather_recent_timestamps(
    vote_timestamps: &HashMap<Pubkey, (Slot, UnixTimestamp)>,
    slot: Slot,
    slots_per_epoch: u64,
) -> HashMap<Pubkey, (Slot, UnixTimestamp)> {
    vote_timestamps
        .iter()
        .filter_map(|(vote_pubkey, (last_slot, timestamp))| {
            let slot_delta = slot.checked_sub(*last_slot)?;
            (slot_delta <= slots_per_epoch).then_some((*vote_pubkey, (*last_slot, *timestamp)))
        })
        .collect()
}

/// Seed the resident vote-timestamp map once at construction from the store's
/// current vote accounts. Runs the parallel scan a SINGLE time (vs the old
/// per-slot scan). A store read error while seeding is FATAL — a partial seed
/// would silently drop a staked vote's timestamp and diverge the Clock.
fn seed_vote_timestamps(
    store: &OverlayStore,
    epoch_stakes: &HashMap<Pubkey, (u64, ())>,
) -> HashMap<Pubkey, (Slot, UnixTimestamp)> {
    use rayon::prelude::*;
    epoch_stakes
        .par_iter()
        .filter_map(|(vote_pubkey, _)| {
            let overlay = store.get(vote_pubkey).unwrap_or_else(|e| {
                panic!("fatal store error seeding vote timestamp for {vote_pubkey}: {e}")
            })?;
            let vote_account = VoteAccount::try_from(overlay.account).ok()?;
            let last = vote_account.vote_state_view().last_timestamp();
            Some((*vote_pubkey, (last.slot, last.timestamp)))
        })
        .collect()
}

/// Keep the resident vote-timestamp entry for a committed vote-program write in
/// sync with the store: update it to the write's `(last_voted_slot, timestamp)`,
/// or drop it if the account no longer parses as a vote account (closed /
/// reassigned). Called in commit order from `mix_slot_delta`.
fn update_vote_timestamp(
    map: &mut HashMap<Pubkey, (Slot, UnixTimestamp)>,
    pubkey: &Pubkey,
    account: &AccountSharedData,
) {
    match VoteAccount::try_from(account.clone()) {
        Ok(vote_account) => {
            let last = vote_account.vote_state_view().last_timestamp();
            map.insert(*pubkey, (last.slot, last.timestamp));
        }
        Err(_) => {
            map.remove(pubkey);
        }
    }
}

/// Read a sysvar account from the store as a template. Clock is guaranteed to
/// exist (the binary asserts it before constructing the driver); a missing
/// account falls back to a default.
fn read_sysvar_account(store: &OverlayStore, id: &Pubkey) -> solana_account::AccountSharedData {
    // A StoreError reading a sysvar template is FATAL (a masked error would seed
    // a default sysvar and diverge the bank hash); genuine absence defaults.
    store
        .get(id)
        .unwrap_or_else(|e| panic!("fatal store error reading sysvar {id}: {e}"))
        .map(|overlay| overlay.account)
        .unwrap_or_default()
}

/// Read a REQUIRED sysvar value: a genuine absence or a parse failure is FATAL
/// (F3 — for protocol-critical sysvars like Rent there is no correct default; a
/// silent `unwrap_or_default` would seed a wrong value and diverge the bank
/// hash). Tolerates agave's zero-padding the same way `read_sysvar` does.
fn read_sysvar_required<T: serde::de::DeserializeOwned>(
    store: &OverlayStore,
    id: &Pubkey,
    what: &str,
) -> T {
    let account = store
        .get(id)
        .unwrap_or_else(|e| panic!("fatal store error reading required sysvar {what} ({id}): {e}"))
        .unwrap_or_else(|| panic!("required sysvar {what} ({id}) is absent from the store"));
    bincode::deserialize::<T>(account.account.data())
        .unwrap_or_else(|e| panic!("failed to deserialize required sysvar {what} ({id}): {e}"))
}

/// Deserialize a sysvar value from its snapshot account (default if absent).
/// agave's stored sysvars are zero-padded past the live bytes, so this mirrors
/// agave's own `from_account` (plain bincode, trailing bytes ignored).
fn read_sysvar<T: serde::de::DeserializeOwned + Default>(store: &OverlayStore, id: &Pubkey) -> T {
    // A StoreError is FATAL; genuine absence (or a short/padded value) defaults,
    // mirroring agave's `from_account`.
    store
        .get(id)
        .unwrap_or_else(|e| panic!("fatal store error reading sysvar {id}: {e}"))
        .and_then(|overlay| bincode::deserialize::<T>(overlay.account.data()).ok())
        .unwrap_or_default()
}

fn read_slot_hashes(store: &OverlayStore) -> SlotHashes {
    let id = sysvar::slot_hashes::id();
    store
        .get(&id)
        .unwrap_or_else(|error| panic!("fatal store error reading sysvar {id}: {error}"))
        .map(|account| {
            wincode::deserialize(account.account.data())
                .unwrap_or_else(|error| panic!("sysvar {id} is invalid: {error}"))
        })
        .unwrap_or_default()
}

fn read_slot_history(store: &OverlayStore) -> SlotHistory {
    let id = sysvar::slot_history::id();
    store
        .get(&id)
        .unwrap_or_else(|error| panic!("fatal store error reading sysvar {id}: {error}"))
        .map(|account| {
            wincode::deserialize(account.account.data())
                .unwrap_or_else(|error| panic!("sysvar {id} is invalid: {error}"))
        })
        .unwrap_or_default()
}

/// Derive the sanitize params (reserved keys + instruction-limit gates) from a
/// feature set — agave `bank.rs:5060-5099`. Shared by construction + the
/// epoch-boundary swap so both stay byte-identical.
fn derive_sanitize(feature_set: &FeatureSet) -> SanitizeParams {
    let reserved_account_keys = {
        let mut reserved = ReservedAccountKeys::default();
        reserved.update_active_set(feature_set);
        reserved.active
    };
    SanitizeParams {
        reserved_account_keys,
        enable_instruction_accounts_limit: feature_set.is_active(&limit_instruction_accounts::id()),
        enable_tx_v1: feature_set.is_active(&agave_feature_set::enable_tx_v1::id()),
    }
}

/// Build the SVM program-runtime environment + compute budget for a feature set.
/// Shared by construction + the epoch-boundary swap (a boundary feature can
/// change syscall registration / CPI limits).
fn build_runtime(svm_feature_set: &SVMFeatureSet) -> (ProgramRuntimeEnvironment, ComputeBudget) {
    // agave 4.1 collapsed the two feature bools into `simd_0268_active`
    // (= raise_cpi_nesting_limit_to_8), mirroring Bank::load_execute.
    let compute_budget =
        ComputeBudget::new_with_defaults(svm_feature_set.raise_cpi_nesting_limit_to_8);
    let svm_budget = compute_budget.to_budget();
    // agave 4.1 merged the separate v1/v2 loader environments into a single
    // `create_program_runtime_environment` (svm/syscalls). The processor holds
    // one `program_runtime_environment` for the current epoch; deployment uses
    // `program_runtime_environment_for_epoch` at execute time.
    let environment =
        create_program_runtime_environment(svm_feature_set, &svm_budget, false, false)
            .expect("syscall registration cannot fail with vetted feature set");
    (environment, compute_budget)
}

fn register_builtins(
    processor: &TransactionBatchProcessor<ForkAncestry>,
    feature_set: &FeatureSet,
) {
    // agave additionally skips a builtin whose program account was core-BPF
    // migrated (`Bank::add_active_builtin_programs` in runtime/src/bank.rs).
    // The Cargo-pin f03c7c3 production
    // BUILTINS list carries zero `core_bpf_migration_config` entries (the
    // stake/config/ALT migrations already shipped and were removed from the
    // list; builtins/src/lib.rs, without dev-context-only-utils), so the skip
    // is statically dead here — but on a future agave
    // rebase that reintroduces a migration config, registering the native
    // builtin over a migrated BPF program would diverge every slot; re-check
    // this against bank.rs `add_active_builtin_programs` on every rebase.
    for builtin in BUILTINS {
        if !is_builtin_enabled(builtin.enable_feature_id, feature_set) {
            continue;
        }
        // Native Bank::add_active_builtin_programs preserves feature activation
        // metadata when reconstructing the cache; only ungated builtins use 0.
        let activation_slot = builtin
            .enable_feature_id
            .and_then(|feature_id| feature_set.activated_slot(&feature_id))
            .unwrap_or(0);
        processor.add_builtin(
            builtin.program_id,
            ProgramCacheEntry::new_builtin(
                activation_slot,
                builtin.name.len(),
                builtin.register_fn,
            ),
        );
    }
}

fn is_builtin_enabled(enable_feature_id: Option<Pubkey>, feature_set: &FeatureSet) -> bool {
    enable_feature_id.is_none_or(|feature_id| feature_set.is_active(&feature_id))
}

// Indices returned by vote_funnel_verdict address these fixed entry-local buckets.
const VOTE_FUNNEL_VERDICTS: [&str; 4] =
    ["successful", "unprocessed", "fees_only", "executed_failed"];
const VOTE_FUNNEL_ERRORS: [&str; 5] = [
    "none",
    "AccountNotFound",
    "BlockhashNotFound",
    "SlotHashMismatch",
    "other",
];

fn vote_funnel_verdict(result: &TransactionProcessingResult) -> (usize, usize) {
    let (verdict, error) = match result {
        Err(error) => (1, error),
        Ok(ProcessedTransaction::FeesOnly(fees_only)) => (2, &fees_only.load_error),
        Ok(ProcessedTransaction::Executed(executed)) => match &executed.execution_details.status {
            Ok(()) => return (0, 0),
            Err(error) => (3, error),
        },
    };
    let error = match error {
        TransactionError::AccountNotFound => 1,
        TransactionError::BlockhashNotFound => 2,
        // The caller only supplies single-instruction vote-program candidates.
        // Use the pinned typed discriminant, never a formatted custom error.
        TransactionError::InstructionError(0, InstructionError::Custom(code))
            if *code == solana_vote_program::vote_error::VoteError::SlotHashMismatch as u32 =>
        {
            3
        }
        _ => 4,
    };
    (verdict, error)
}

#[cfg(test)]
mod vote_funnel_diagnostic_tests {
    use super::*;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_message::{Message, SimpleAddressLoader, VersionedMessage, v0};
    use solana_svm::{account_loader::FeesOnlyTransaction, rollback_accounts::RollbackAccounts};
    use solana_transaction::{sanitized::MessageHash, versioned::VersionedTransaction};
    use solana_vote_program::{
        vote_error::VoteError,
        vote_state::{Vote, VoteStateVersions, handler::VoteStateHandler, process_vote},
    };

    #[test]
    fn vote_funnel_diagnostic_unprocessed_and_fees_only_verdicts() {
        for (error, label) in [
            (TransactionError::AccountNotFound, "AccountNotFound"),
            (TransactionError::BlockhashNotFound, "BlockhashNotFound"),
            (TransactionError::InsufficientFundsForFee, "other"),
            (
                TransactionError::InstructionError(
                    0,
                    InstructionError::Custom(VoteError::SlotsMismatch as u32),
                ),
                "other",
            ),
            (
                TransactionError::InstructionError(
                    1,
                    InstructionError::Custom(VoteError::SlotHashMismatch as u32),
                ),
                "other",
            ),
        ] {
            let fees_only = Ok(ProcessedTransaction::FeesOnly(Box::new(
                FeesOnlyTransaction {
                    load_error: error.clone(),
                    rollback_accounts: RollbackAccounts::FeePayerOnly {
                        fee_payer: (Pubkey::new_unique(), AccountSharedData::default()),
                    },
                    fee_details: FeeDetails::default(),
                    loaded_accounts_data_size: 0,
                },
            )));
            for (result, expected) in [(Err(error), "unprocessed"), (fees_only, "fees_only")] {
                let (verdict, error) = vote_funnel_verdict(&result);
                assert_eq!(VOTE_FUNNEL_VERDICTS[verdict], expected);
                assert_eq!(VOTE_FUNNEL_ERRORS[error], label);
            }
        }
    }

    #[test]
    fn vote_funnel_diagnostic_simple_vote_is_shape_not_payload() {
        let payer = Pubkey::new_unique();
        let vote_account = Pubkey::new_unique();
        let make_tx = |message: VersionedMessage| {
            ReplayTransaction::try_create(
                VersionedTransaction {
                    signatures: vec![
                        solana_signature::Signature::default();
                        usize::from(message.header().num_required_signatures)
                    ],
                    message,
                },
                MessageHash::Compute,
                None,
                SimpleAddressLoader::Enabled(v0::LoadedAddresses::default()),
                &HashSet::new(),
                false,
            )
            .unwrap()
        };
        let vote_ix = solana_vote_program::vote_instruction::vote(
            &vote_account,
            &payer,
            Vote::new(vec![1], Hash::new_unique()),
        );
        let legacy = Message::new(std::slice::from_ref(&vote_ix), Some(&payer));
        let tx = make_tx(VersionedMessage::Legacy(legacy.clone()));
        assert!(tx.is_simple_vote_transaction());
        assert!(crate::oracle::vote_bank_hash(&tx).is_some());

        let versioned = make_tx(VersionedMessage::V0(v0::Message {
            header: legacy.header,
            account_keys: legacy.account_keys,
            recent_blockhash: legacy.recent_blockhash,
            instructions: legacy.instructions,
            address_table_lookups: Vec::new(),
        }));
        assert!(!versioned.is_simple_vote_transaction());

        for (instructions, simple_vote, hash_payload) in [
            (vec![], false, false),
            (vec![vote_ix.clone(), vote_ix], false, true),
            (
                vec![solana_vote_program::vote_instruction::update_commission(
                    &vote_account,
                    &payer,
                    1,
                )],
                true,
                false,
            ),
            (
                vec![Instruction {
                    program_id: solana_sdk_ids::system_program::id(),
                    accounts: Vec::new(),
                    data: Vec::new(),
                }],
                false,
                false,
            ),
        ] {
            let tx = make_tx(VersionedMessage::Legacy(Message::new(
                &instructions,
                Some(&payer),
            )));
            assert_eq!(tx.is_simple_vote_transaction(), simple_vote);
            assert_eq!(crate::oracle::vote_bank_hash(&tx).is_some(), hash_payload);
        }
        for signers in 1..=3 {
            let accounts = std::iter::once(AccountMeta::new_readonly(payer, true))
                .chain((1..signers).map(|_| AccountMeta::new_readonly(Pubkey::new_unique(), true)))
                .collect();
            let tx = make_tx(VersionedMessage::Legacy(Message::new(
                &[Instruction {
                    program_id: solana_sdk_ids::vote::id(),
                    accounts,
                    data: Vec::new(), // Invalid payload still has the cached simple-vote shape.
                }],
                Some(&payer),
            )));
            assert_eq!(tx.is_simple_vote_transaction(), signers < 3);
            assert!(crate::oracle::vote_bank_hash(&tx).is_none());
        }
    }

    #[test]
    fn vote_funnel_diagnostic_pinned_bank_hash_mismatch_error() {
        let mut state = VoteStateHandler::try_new_from_vote_state_versions(VoteStateVersions::V4(
            Box::default(),
        ))
        .unwrap();
        let bank_hash = Hash::new_unique();
        let slot_hashes = [(7, bank_hash)];
        let vote = Vote::new(vec![7], Hash::new_unique());
        let error = process_vote(&mut state, &vote, &slot_hashes, 0, 8).unwrap_err();
        assert_eq!(error, VoteError::SlotHashMismatch);
        let code = error as u32;
        assert_eq!(code, 2, "pinned solana-vote-interface 6.0.3 discriminant");
        // Synthetic outer result checks the error bucket only. An actual SVM
        // vote failure must also establish the executed_failed verdict.
        let (_, error) = vote_funnel_verdict(&Err(TransactionError::InstructionError(
            0,
            InstructionError::Custom(code),
        )));
        assert_eq!(VOTE_FUNNEL_ERRORS[error], "SlotHashMismatch");
        assert!(
            process_vote(
                &mut state,
                &Vote::new(vec![7], bank_hash),
                &slot_hashes,
                0,
                8,
            )
            .is_ok()
        );
    }
}

#[cfg(test)]
mod tests {
    include!("reward_integration_tests.rs");
    include!("migration_env.rs");
    include!("program_cache_retention_tests.rs");
    include!("compiled_residency_tests.rs");
    include!("fee_governor_tests.rs");
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::{SystemTime, UNIX_EPOCH};

    use bm_store::{AccountWrite, AccountsStore};
    use solana_rent::Rent;
    use solana_stake_interface::{
        stake_flags::StakeFlags,
        state::{Delegation, Meta, Stake},
    };

    #[test]
    fn builtin_registration_preserves_activation_metadata_on_reconstruction() {
        let mut features = FeatureSet::default();
        let gated = BUILTINS
            .iter()
            .find(|builtin| builtin.enable_feature_id.is_some())
            .expect("pinned builtins include a feature-gated program");
        let feature_id = gated.enable_feature_id.unwrap();
        features.deactivate(&feature_id);
        let inactive = TransactionBatchProcessor::<ForkAncestry>::new_uninitialized(41, 0);
        register_builtins(&inactive, &features);
        assert!(
            inactive
                .global_program_cache
                .read()
                .unwrap()
                .get_slot_versions_for_tests(&gated.program_id)
                .is_empty()
        );

        features.activate(&feature_id, 42);
        // Rebuilding at activation and at a later slot must retain deployment
        // metadata, rather than replacing it with zero or the processor slot.
        for slot in [42, 100] {
            let processor = TransactionBatchProcessor::<ForkAncestry>::new_uninitialized(slot, 0);
            register_builtins(&processor, &features);
            let cache = processor.global_program_cache.read().unwrap();
            let entries = cache.get_slot_versions_for_tests(&gated.program_id);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].deployment_slot, 42);
            assert_eq!(entries[0].effective_slot, 42);
            for builtin in BUILTINS.iter().filter(|b| b.enable_feature_id.is_none()) {
                let entries = cache.get_slot_versions_for_tests(&builtin.program_id);
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].deployment_slot, 0);
                assert_eq!(entries[0].effective_slot, 0);
            }
        }
    }

    #[test]
    fn svm_timing_metrics_preserve_units_modes_and_overlapping_scopes() {
        use solana_svm_timings::ExecuteTimingType;
        let mut output =
            solana_svm::transaction_processor::LoadAndExecuteSanitizedTransactionsOutput {
                error_metrics: Default::default(),
                execute_timings: Default::default(),
                processing_results: vec![Err(TransactionError::AccountNotFound)],
                balance_collector: None,
            };
        output
            .execute_timings
            .saturating_add_in_place(ExecuteTimingType::ProgramCacheUs, 17);
        output
            .execute_timings
            .saturating_add_in_place(ExecuteTimingType::LoadUs, 19);
        output
            .execute_timings
            .saturating_add_in_place(ExecuteTimingType::ExecuteUs, 37);
        output.execute_timings.details.create_executor_load_elf_us.0 = 3;
        output
            .execute_timings
            .details
            .create_executor_verify_code_us
            .0 = 5;
        output
            .execute_timings
            .details
            .create_executor_jit_compile_us
            .0 = 7;
        output.execute_timings.details.execute_us.0 = 11;
        output
            .execute_timings
            .execute_accessories
            .process_message_us
            .0 = 13;
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            record_svm_timings(&output, 99_999, 123, "speculative");
            record_svm_timings(&output, 99_999, 123, "speculative");
            record_svm_timings(&output, 4, 2, "canonical");
        });
        let text = collector.render();
        for (stage, expected) in [
            ("program_cache", 34_000),
            ("load", 38_000),
            ("execute", 74_000),
            ("program_load_elf", 6000),
            ("program_verify_code", 10_000),
            ("program_jit_compile", 14_000),
            ("vm_execute_inner", 22_000),
            ("process_message", 26_000),
            ("account_lookup", 246),
            ("call", 199_998),
            ("vm_create", 0),
        ] {
            assert!(text.contains(&format!("bm_replay_svm_timing_ns_total{{stage=\"{stage}\",mode=\"speculative\"}} {expected}\n")), "{text}");
        }
        assert!(text.contains("bm_replay_svm_timing_batches_total{mode=\"speculative\"} 2\n"));
        assert!(text.contains("bm_replay_svm_timing_batches_total{mode=\"canonical\"} 1\n"));
        assert!(
            text.contains("bm_replay_svm_timing_ns_total{stage=\"call\",mode=\"canonical\"} 4\n")
        );
    }

    #[test]
    fn cost_admission_accumulates_and_rejects_at_limit() {
        use solana_keypair::Keypair;
        use solana_message::Message;
        use solana_signer::Signer;
        use solana_system_interface::instruction as system_instruction;
        use solana_transaction::Transaction;

        let feature_set = agave_feature_set::FeatureSet::default();
        let payer = Keypair::new();
        let mk = || {
            let legacy = Transaction::new(
                &[&payer],
                Message::new(
                    &[system_instruction::transfer(
                        &payer.pubkey(),
                        &Pubkey::new_unique(),
                        1,
                    )],
                    Some(&payer.pubkey()),
                ),
                solana_hash::Hash::default(),
            );
            use solana_transaction::sanitized::MessageHash;
            use solana_transaction::versioned::VersionedTransaction;
            use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;
            let staged = solana_runtime_transaction::runtime_transaction::RuntimeTransaction::<
                SanitizedVersionedTransaction,
            >::try_from(
                SanitizedVersionedTransaction::try_from(VersionedTransaction::from(legacy))
                    .expect("sanitize versioned transfer"),
                MessageHash::Compute,
                None,
            )
            .expect("stage runtime transaction");
            ReplayTransaction::try_from(
                staged,
                solana_message::SimpleAddressLoader::Disabled,
                &HashSet::new(),
            )
            .expect("build runtime transaction")
        };
        // A fresh tracker admits ordinary transfers freely.
        let mut tracker = CostTracker::default();
        let batch = vec![vec![mk(), mk()], vec![mk()]];
        assert!(admit_transactions(&mut tracker, &batch, &feature_set).is_ok());
        assert!(tracker.block_cost() > 0);
        assert_eq!(tracker.transaction_count(), 3);

        // Accumulation to the block limit rejects the NEXT transaction with
        // the block-limit class, at the offender — replaying the same batch
        // against a tracker already near the limit aborts at the first
        // offender and never under-counts.
        let mut saturated = CostTracker::default();
        // Fill to (just under) the block limit with repeated batches; each
        // ordinary transfer is cheap, so many batches fit — the loop must
        // terminate at the limit, not run forever.
        let mut rejected = None;
        for _ in 0..100_000 {
            match admit_transactions(&mut saturated, &batch, &feature_set) {
                Ok(()) => continue,
                Err(rejection) => {
                    rejected = Some(rejection);
                    break;
                }
            }
        }
        let rejection = rejected.expect("accumulated cost must eventually exceed a limit");
        // Every batch reuses the same payer (writable), so the per-account
        // cost cap fires before the block cap — the upstream tracker's exact
        // ordering for this pattern.
        assert!(matches!(
            rejection.class,
            CostTrackerError::WouldExceedAccountMaxLimit
        ));
        assert!(rejection.block_cost > 0);
    }

    #[test]
    fn fork_ancestry_committed_chain_answers_by_ordering() {
        let ancestry = ForkAncestry::new(100);
        assert_eq!(ancestry.relation(90, 100), BlockRelation::Ancestor);
        assert_eq!(ancestry.relation(100, 90), BlockRelation::Descendant);
        assert_eq!(ancestry.relation(100, 100), BlockRelation::Equal);
    }

    #[test]
    fn fork_ancestry_fork_branches_are_unrelated() {
        // Root at 100; two buffered branches diverge: 101→100→{102, 103→101}
        // and 110→100→{111→110}.
        let mut ancestry = ForkAncestry::new(100);
        ancestry.insert_edge(102, 100);
        ancestry.insert_edge(101, 100);
        ancestry.insert_edge(103, 101);
        ancestry.insert_edge(110, 100);
        ancestry.insert_edge(111, 110);
        assert_eq!(ancestry.relation(101, 100), BlockRelation::Descendant);
        assert_eq!(ancestry.relation(103, 101), BlockRelation::Descendant);
        assert_eq!(ancestry.relation(103, 100), BlockRelation::Descendant);
        // Cross-branch: ordering would claim 102 < 110 makes 102 an
        // ancestor; the exact graph says unrelated.
        assert_eq!(ancestry.relation(102, 110), BlockRelation::Unrelated);
        assert_eq!(ancestry.relation(103, 111), BlockRelation::Unrelated);
        assert_eq!(ancestry.relation(111, 103), BlockRelation::Unrelated);
    }

    #[test]
    fn fork_ancestry_unobserved_slots_are_unknown_and_skips_are_exact() {
        let mut ancestry = ForkAncestry::new(100);
        // A confirmed child may skip cluster-skipped slots: 105→100.
        ancestry.insert_edge(105, 100);
        assert_eq!(ancestry.relation(105, 100), BlockRelation::Descendant);
        // The skipped interior never completed: no edge, no ordering claim.
        assert_eq!(ancestry.relation(102, 105), BlockRelation::Unknown);
        // Below the root the same gap answers by the committed chain.
        assert_eq!(ancestry.relation(99, 105), BlockRelation::Ancestor);
    }

    #[test]
    fn fork_ancestry_complete_paths_cross_512_hops_without_guessing() {
        for hops in [511, 512, 513, 619] {
            let mut ancestry = ForkAncestry::new(100);
            ancestry.strict = true;
            // Sparse slot numbers ensure the walk is bounded by edges, not slots.
            for hop in 1..=hops {
                ancestry.insert_edge(100 + 2 * hop, 100 + 2 * (hop - 1));
            }
            let tip = 100 + 2 * hops;
            assert_eq!(ancestry.relationship(100, tip), BlockRelation::Ancestor);
            assert_eq!(ancestry.relationship(tip, 100), BlockRelation::Descendant);
            assert_eq!(ancestry.relationship(102, tip), BlockRelation::Ancestor);
            assert_eq!(ancestry.relation(101, tip), BlockRelation::Unknown);
            ancestry.parents.remove(&102);
            assert_eq!(ancestry.relation(100, tip), BlockRelation::Unknown);
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ancestry.relationship(100, tip);
                }))
                .is_err()
            );
            ancestry.insert_edge(102, 102);
            assert_eq!(ancestry.relation(100, tip), BlockRelation::Unknown);
            ancestry.insert_edge(102, tip);
            assert_eq!(ancestry.relation(100, tip), BlockRelation::Unknown);
        }
    }

    #[test]
    fn fork_ancestry_conflicts_are_order_independent_sticky_and_private_fail_closed() {
        for parents in [[101, 102], [102, 101]] {
            let mut graph = ForkAncestry::new(100);
            graph.insert_edge(101, 100);
            graph.insert_edge(102, 100);
            graph.insert_edge(104, 103);
            for parent in parents {
                graph.insert_edge(103, parent);
            }
            // Re-observation cannot silently repair an ambiguous completion.
            graph.insert_edge(103, parents[0]);
            assert_eq!(graph.parents.len(), 4);
            for (a, b) in [(101, 103), (102, 103), (100, 104), (103, 103), (103, 104)] {
                assert_eq!(graph.relationship(a, b), BlockRelation::Unknown);
                assert_eq!(graph.relationship(b, a), BlockRelation::Unknown);
            }
            // The same predicate called by pinned ProgramCache::extract and
            // finish_cooperative_loading_task must fault in a private cache,
            // before an unknown deployment can cause a cooperative reload loop.
            graph.strict = true;
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    graph.relationship(101, 104)
                }))
                .is_err()
            );
            graph.set_root(103);
            assert_eq!(graph.relationship(103, 104), BlockRelation::Ancestor);
            assert_eq!(graph.parents.len(), 1);
        }
    }

    #[test]
    fn fork_ancestry_root_advance_prunes_and_linearizes() {
        let mut ancestry = ForkAncestry::new(100);
        ancestry.insert_edge(101, 100);
        ancestry.insert_edge(102, 101);
        ancestry.insert_edge(110, 100);
        ancestry.set_root(102);
        // The rooted chain went 100→101→102; 110 forked off 100, so both 101
        // and 102 sit on the committed chain ABOVE its join point — siblings
        // of it, not ancestors.
        assert_eq!(ancestry.relation(101, 110), BlockRelation::Unrelated);
        assert_eq!(ancestry.relation(110, 102), BlockRelation::Unrelated);
        // The committed interior answers by ordering.
        assert_eq!(ancestry.relation(101, 102), BlockRelation::Ancestor);
        assert_eq!(ancestry.relation(99, 101), BlockRelation::Ancestor);
        // The subsumed interior edges dropped; the still-unrooted 110 branch
        // keeps its edge (it remains a live fork off the rooted chain).
        assert_eq!(ancestry.parents, HashMap::from([(110, Some(100))]));
        // Edges at/below the root are inert.
        ancestry.insert_edge(101, 99);
        assert_eq!(ancestry.parents, HashMap::from([(110, Some(100))]));
    }

    #[test]
    fn program_cache_reroot_advances_fast_path_and_prunes_orphans() {
        use solana_program_runtime::loaded_programs::{ProgramCacheMatchCriteria, ProgramToLoad};
        use solana_program_runtime::program_cache_entry::{
            ProgramCacheEntryOwner, ProgramCacheEntryType,
        };
        use std::sync::Arc;

        // The structural defense for the 2026-09-03 ancestry wedge: reroot
        // the global cache at commit so committed deployments answer
        // `extract` via `deployment_slot <= latest_root_slot` instead of the
        // fork-graph fallback. Without reroot the cache's root stays at the
        // SNAPSHOT slot for the process lifetime — every later deployment
        // rides the fallback path (and spins assign_program when the graph
        // cannot see it).
        let (driver, _cache, _worker, _dir) = stake_cache_test_driver();
        let start = {
            let processor = driver.processor.read().unwrap();
            processor
                .global_program_cache
                .read()
                .unwrap()
                .latest_root_slot
        };
        assert_eq!(start, 1, "cache root starts at the snapshot slot");

        // resolution probe: extract resolves the key iff it leaves
        // search_for (an unresolved entry is the assign_program spin shape).
        let resolves = |key: &Pubkey, batch_slot: Slot| {
            let processor = driver.processor.read().unwrap();
            let cache = processor.global_program_cache.read().unwrap();
            let mut search = vec![ProgramToLoad {
                program_id: key,
                loader: ProgramCacheEntryOwner::LoaderV4,
                match_criteria: ProgramCacheMatchCriteria::NoCriteria,
                last_modification_slot: 0,
            }];
            let mut batch = ProgramCacheForTxBatch::new(batch_slot);
            cache.extract(
                &mut search,
                &mut batch,
                &processor.program_runtime_environment,
                false,
                false,
            );
            search.is_empty()
        };

        // A deployment inside a seed gap: slot above the snapshot root with
        // NO ancestry edge (unobserved by the graph — exactly the spool-seed
        // wedge shape). It must spin before reroot and resolve after.
        let committed_slot = start + 15;
        let committed = Pubkey::new_unique();
        // An orphan deployment on an unrooted branch above the final root:
        // pruned at reroot (relationship Unknown → not Equal/Descendant).
        let orphan_slot = start + 19;
        let orphan = Pubkey::new_unique();
        {
            let processor = driver.processor.read().unwrap();
            let mut cache = processor.global_program_cache.write().unwrap();
            for (key, slot) in [(committed, committed_slot), (orphan, orphan_slot)] {
                cache.assign_program(
                    &processor.program_runtime_environment,
                    key,
                    slot,
                    Arc::new(ProgramCacheEntry::new_tombstone(
                        slot,
                        ProgramCacheEntryOwner::LoaderV4,
                        ProgramCacheEntryType::Closed,
                    )),
                );
            }
        }

        // Pre-reroot (cache root still at the snapshot slot, no edges): both
        // deployments are invisible — the assign_program spin shape.
        assert!(!resolves(&committed, committed_slot + 10));
        assert!(!resolves(&orphan, committed_slot + 10));

        // The feed's commit order: ancestry reroot first, then the cache.
        driver.fork_graph.write().unwrap().set_root(committed_slot);
        driver.reroot_program_cache(committed_slot);

        {
            let processor = driver.processor.read().unwrap();
            let cache = processor.global_program_cache.read().unwrap();
            assert_eq!(cache.latest_root_slot, committed_slot);
        }
        // The committed deployment now resolves via the fast path —
        // deployment_slot <= latest_root_slot — without any graph edge.
        assert!(resolves(&committed, committed_slot + 10));
        // The pruned orphan is gone from the index entirely.
        assert!(!resolves(&orphan, committed_slot + 10));
    }

    #[test]
    fn scratch_execution_promotes_only_after_oracle_point() {
        // Phase 2 canonical scratch execution: a slot's writes stage into
        // the private scratch (invisible to the overlay), and reach the
        // overlay ONLY at promote — after oracle reconciliation, before the
        // seal — so the durable request stream is identical to the
        // pre-scratch path.
        let (driver, _cache, worker, dir) = stake_cache_test_driver();
        let key = Pubkey::new_unique();
        let value = AccountSharedData::new(42, 6, &Pubkey::new_unique());

        driver.prepare_slot(2, 1).unwrap();
        // Scratch is live: staged, invisible to the committed view.
        driver
            .apply_writes(2, vec![(key, value.clone())], None)
            .unwrap();
        assert!(
            driver.store.get(&key).unwrap().is_none(),
            "scratch writes must not reach the overlay before promote"
        );
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        // Promote + seal: the value is now the committed view (hot tier).
        driver.promote_scratch(2).unwrap();
        // Root application advances the applied root before sealing (the
        // store write ceiling invariant).
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();
        let promoted = driver
            .store
            .get(&key)
            .unwrap()
            .expect("promoted write visible after seal");
        assert_eq!(promoted.account, value);

        // Promote consumed the scratch; the next prepare_slot (whose full
        // path needs the slot-2 bank hash only finalize_slot mints) starts
        // from no live scratch.
        assert!(driver.active_scratch().is_none());
        // Pre-feed paths (no scratch) stage straight to the overlay.
        drop(worker);
        let _ = dir;
    }

    use crate::stakes::ReplayStakesSeed;

    #[test]
    fn scratch_promotion_requires_canonical_frozen_matching_slot_once() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        for case in 0..5 {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            if case == 3 {
                driver.begin_speculative().unwrap();
            }
            if case != 0 {
                driver.prepare_slot(2, 1).unwrap();
                if case != 1 {
                    driver
                        .finalize_slot(2, 1, Hash::new_unique(), &pool)
                        .unwrap();
                }
            }
            if case == 4 {
                driver.promote_scratch(2).unwrap();
            }
            let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver
                    .promote_scratch(if case == 2 { 3 } else { 2 })
                    .unwrap();
            }));
            assert!(rejected.is_err(), "accepted invalid promotion case {case}");
            if case != 4 {
                assert_eq!(driver.store.unsealed_slots(), 0);
            }
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn scratch_freeze_rejects_wrong_value_before_hash_is_chained() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        driver.prepare_slot(2, 1).unwrap();
        let key = Pubkey::new_unique();
        let value = AccountSharedData::new(42, 0, &Pubkey::new_unique());
        driver
            .apply_writes(2, vec![(key, value.clone())], None)
            .unwrap();
        // Corrupt only scratch, leaving the independent raw hash input intact.
        let mut wrong = value;
        wrong.set_lamports(43);
        driver.active_scratch().unwrap().stage_write(key, wrong);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver
                    .finalize_slot(2, 1, Hash::new_unique(), &pool)
                    .unwrap();
            }))
            .is_err()
        );
        assert!(driver.bank_hash_at(2).is_none());
        assert!(driver.store.get(&key).unwrap().is_none());
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scratch_prepare_rejects_even_empty_leftovers() {
        for frozen in [false, true] {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            let leftover = Arc::new(crate::observer::SpeculativeScratch::for_slot(
                driver.store.clone(),
                2,
            ));
            if frozen {
                leftover.freeze(&HashMap::new());
            }
            *driver.active_scratch.lock().unwrap() = Some(leftover);
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver.prepare_slot(3, 1).unwrap();
                }))
                .is_err()
            );
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn scratch_lifecycle_preserves_bootstrap_direct_writes() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let key = Pubkey::new_unique();
        let value = AccountSharedData::new(42, 8, &Pubkey::new_unique());
        assert!(driver.active_scratch().is_none());
        driver
            .apply_writes(1, vec![(key, value.clone())], None)
            .unwrap();
        assert_eq!(driver.store.get(&key).unwrap().unwrap().account, value);
        assert!(driver.active_scratch().is_none());
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scratch_missing_after_promotion_or_speculation_rejects_writes_before_mutation() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        for speculate in [false, true] {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            let key = Pubkey::new_unique();
            let absent = Pubkey::new_unique();
            let value = AccountSharedData::new(42, 8, &Pubkey::new_unique());
            driver.prepare_slot(2, 1).unwrap();
            driver
                .apply_writes(2, vec![(key, value.clone())], None)
                .unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            if speculate {
                let snapshot = driver.begin_speculative().unwrap();
                driver.prepare_slot(3, 2).unwrap();
                driver
                    .finalize_slot(3, 2, Hash::new_unique(), &pool)
                    .unwrap();
                driver.end_speculative(snapshot);
            }
            assert!(driver.active_scratch().is_none());
            assert!(driver.replay_started.load(Ordering::Acquire));
            let before = {
                let bh = lock_recover(&driver.branch.bankhash);
                (
                    bh.slot_initial.clone(),
                    bh.slot_final.clone(),
                    bh.touched.clone(),
                    bh.bank_hashes.clone(),
                    bh.accumulator.to_bytes(),
                )
            };
            let pending = driver.store.probe(&key);
            let pending_slots = driver.store.unsealed_slots();
            // Both direct writes and SVM-captured writes must fail before any
            // hash capture or pending overwrite, while slot 2 is still unsealed.
            for svm_capture in [false, true] {
                let initials = HashMap::from([(key, Some(value.clone())), (absent, None)]);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver
                        .apply_writes(
                            if speculate { 4 } else { 2 },
                            vec![(key, AccountSharedData::default()), (absent, value.clone())],
                            svm_capture.then_some(&initials),
                        )
                        .unwrap();
                }));
                let panic = result.expect_err("late write must be rejected");
                assert!(
                    panic
                        .downcast_ref::<String>()
                        .unwrap()
                        .contains("missing replay scratch")
                );
                let bh = lock_recover(&driver.branch.bankhash);
                assert_eq!(bh.slot_initial, before.0);
                assert_eq!(bh.slot_final, before.1);
                assert_eq!(bh.touched, before.2);
                assert_eq!(bh.bank_hashes, before.3);
                assert_eq!(bh.accumulator.to_bytes(), before.4);
                drop(bh);
                assert_eq!(driver.store.probe(&key), pending);
                assert_eq!(driver.store.unsealed_slots(), pending_slots);
                assert_eq!(driver.store.get(&key).unwrap().unwrap().account, value);
                assert!(driver.store.get(&absent).unwrap().is_none());
            }
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    const TEST_RESUME_SLOT: Slot = 42;

    struct TestEpochSource {
        catalog: EpochStakeCatalog,
        vote_pubkey: Pubkey,
        published: AtomicBool,
    }

    impl EpochSource for TestEpochSource {
        fn epoch_stakes(&self, _epoch: u64) -> Option<EpochStakes> {
            Some(EpochStakes {
                vote_stakes: HashMap::from([(self.vote_pubkey, (1, ()))]),
                total_stake: 1,
                leaders: HashMap::new(),
            })
        }

        fn epoch_vote_accounts(&self, _epoch: u64) -> Option<HashMap<Pubkey, AccountSharedData>> {
            Some(HashMap::new())
        }

        fn prepare_epoch(
            &self,
            epoch: Epoch,
            votes: &HashMap<Pubkey, (u64, AccountSharedData)>,
        ) -> Result<(EpochStakes, Arc<EpochStakeContext>), String> {
            if !votes.is_empty() {
                let context = EpochStakeContext::new(
                    epoch,
                    votes
                        .iter()
                        .filter(|(_, (stake, _))| *stake != 0)
                        .map(|(pubkey, (stake, _))| bm_shred::EpochStakeRecord {
                            vote_pubkey: *pubkey,
                            stake: *stake,
                            authorized_voter: *pubkey,
                        })
                        .collect(),
                )
                .map_err(|error| error.to_string())?;
                return Ok((
                    EpochStakes {
                        vote_stakes: votes
                            .iter()
                            .map(|(key, (stake, _))| (*key, (*stake, ())))
                            .collect(),
                        total_stake: context.total_stake().get(),
                        leaders: HashMap::new(),
                    },
                    Arc::new(context),
                ));
            }
            Ok((
                self.epoch_stakes(epoch).unwrap(),
                self.catalog.get(epoch).unwrap_or_else(|| {
                    Arc::new(
                        EpochStakeContext::new(
                            epoch,
                            vec![bm_shred::EpochStakeRecord {
                                vote_pubkey: self.vote_pubkey,
                                stake: 1,
                                authorized_voter: self.vote_pubkey,
                            }],
                        )
                        .unwrap(),
                    )
                }),
            ))
        }

        fn publish_epoch(
            &self,
            epoch: Epoch,
            vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
        ) -> Result<(), String> {
            let (_, context) = self.prepare_epoch(epoch, &vote_accounts)?;
            self.catalog
                .publish((*context).clone())
                .map_err(|error| error.to_string())?;
            self.published.store(true, Ordering::Relaxed);
            Ok(())
        }

        fn checkpoint_blob(&self) -> Vec<u8> {
            Vec::new()
        }

        fn extend_sigverify(&self, _epoch: u64) {}
    }

    fn test_hashes(count: usize) -> Vec<Hash> {
        (0..count)
            .map(|index| {
                let mut bytes = [0u8; 32];
                bytes[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
                Hash::new_from_array(bytes)
            })
            .collect()
    }

    fn test_recent_blockhashes_sysvar(hashes: &[Hash]) -> Vec<u8> {
        assert!(hashes.len() <= MAX_RECENT_BLOCKHASHES);
        let mut data = vec![0u8; 8 + MAX_RECENT_BLOCKHASHES * 40];
        data[..8].copy_from_slice(&(hashes.len() as u64).to_le_bytes());
        for (index, hash) in hashes.iter().enumerate() {
            let off = 8 + index * 40;
            data[off..off + 32].copy_from_slice(hash.as_ref());
            data[off + 32..off + 40].copy_from_slice(&LAMPORTS_PER_SIGNATURE.to_le_bytes());
        }
        data
    }

    fn validate_test_window(
        block_height: u64,
        checkpoint_hashes: &[Hash],
        sysvar_hashes: &[Hash],
    ) -> Result<(), String> {
        let lt_hash = vec![0; LtHash::NUM_ELEMENTS * 2];
        let bank_hashes =
            bincode::serialize(&HashMap::from([(TEST_RESUME_SLOT, Hash::new_unique())])).unwrap();
        let recent =
            bincode::serialize(&checkpoint_hashes.iter().copied().collect::<VecDeque<_>>())
                .unwrap();
        validate_resume_checkpoint_blobs(
            TEST_RESUME_SLOT,
            &lt_hash,
            &bank_hashes,
            &recent,
            block_height,
            &test_recent_blockhashes_sysvar(sysvar_hashes),
            &(0..block_height
                .saturating_add(1)
                .min(MAX_PROCESSING_AGE as u64 + 1))
                .collect::<Vec<_>>(),
        )
    }

    struct TestDriver(ReplayDriver);

    impl std::ops::Deref for TestDriver {
        type Target = ReplayDriver;
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    impl std::ops::DerefMut for TestDriver {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }

    impl TestDriver {
        // Fixtures declare a protocol bank ID before execution. Production never
        // generates one or bypasses begin_bank's exact-parent registration.
        fn prepare_slot(&self, slot: Slot, parent: Slot) -> Result<(), OverlayError> {
            if self.active_scratch().is_none() && self.current_bank_id().slot != slot {
                let parent_id = self.current_bank_id();
                assert_eq!(parent_id.slot, parent);
                self.begin_bank(CompletedSlotVersion {
                    slot,
                    parent_slot: parent,
                    block_id: Hash::new_unique(),
                    parent_block_id: parent_id.block_id,
                    version_tag: Hash::new_unique(),
                })
                .unwrap();
            }
            self.0.prepare_slot(slot, parent)
        }

        fn completed_metadata(&self) -> CompletedSlotVersion {
            self.branch
                .completion
                .lock()
                .unwrap()
                .expect("fixture declared bank metadata before execution")
        }
    }

    pub(super) fn bare_stake_cache_test_driver() -> (
        ReplayDriver,
        Arc<ReplayStakesCache>,
        crate::overlay::OverlayFlushWorker,
        std::path::PathBuf,
    ) {
        let (TestDriver(driver), stakes, worker, dir) = stake_cache_test_driver();
        (driver, stakes, worker, dir)
    }

    fn stake_cache_test_driver() -> (
        TestDriver,
        Arc<ReplayStakesCache>,
        crate::overlay::OverlayFlushWorker,
        std::path::PathBuf,
    ) {
        stake_cache_test_driver_with_inputs(EpochSchedule::default(), 0, &[])
    }

    fn stake_cache_test_driver_with_inputs(
        epoch_schedule: EpochSchedule,
        statuses_per_root: usize,
        active_features: &[Pubkey],
    ) -> (
        TestDriver,
        Arc<ReplayStakesCache>,
        crate::overlay::OverlayFlushWorker,
        std::path::PathBuf,
    ) {
        stake_cache_test_driver_with_rent(
            epoch_schedule,
            statuses_per_root,
            active_features,
            Rent::default(),
        )
    }

    fn stake_cache_test_driver_with_rent(
        epoch_schedule: EpochSchedule,
        statuses_per_root: usize,
        active_features: &[Pubkey],
        rent: Rent,
    ) -> (
        TestDriver,
        Arc<ReplayStakesCache>,
        crate::overlay::OverlayFlushWorker,
        std::path::PathBuf,
    ) {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| crate::sweep_stale_test_dirs("bm-replay-driver-stakes-test-"));

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "bm-replay-driver-stakes-test-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let rent_data = bincode::serialize(&rent).unwrap();
        let stake_history_data = bincode::serialize(&StakeHistory::default()).unwrap();
        let recent_blockhashes_data = vec![0u8; MAX_RECENT_BLOCKHASHES * 40 + 8];
        let mut history = SlotHistory::default();
        history.add(1);
        let history_data = bincode::serialize(&history).unwrap();
        base.commit_slot(
            1,
            &[
                AccountWrite {
                    pubkey: sysvar::slot_history::id(),
                    lamports: rent.minimum_balance(history_data.len()),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &history_data,
                },
                AccountWrite {
                    pubkey: sysvar::rent::id(),
                    lamports: rent.minimum_balance(rent_data.len()).max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &rent_data,
                },
                AccountWrite {
                    pubkey: sysvar::stake_history::id(),
                    lamports: rent.minimum_balance(STAKE_HISTORY_SIZE).max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &stake_history_data,
                },
                AccountWrite {
                    pubkey: sysvar::recent_blockhashes::id(),
                    lamports: rent.minimum_balance(recent_blockhashes_data.len()).max(1),
                    rent_epoch: 0,
                    owner: sysvar::id(),
                    executable: false,
                    data: &recent_blockhashes_data,
                },
            ],
            &[],
            None,
        )
        .unwrap();
        for feature in active_features {
            let data = bincode::serialize(&solana_feature_gate_interface::state::Feature {
                activated_at: Some(0),
            })
            .unwrap();
            base.commit_slot(
                1,
                &[AccountWrite {
                    pubkey: *feature,
                    lamports: 1,
                    rent_epoch: 0,
                    owner: solana_sdk_ids::feature::id(),
                    executable: false,
                    data: &data,
                }],
                &[],
                None,
            )
            .unwrap();
        }
        let (overlay, worker) = OverlayStore::spawn(base, 0);

        let clock = Clock {
            slot: 1,
            epoch: epoch_schedule.get_epoch(1),
            leader_schedule_epoch: epoch_schedule.get_leader_schedule_epoch(1),
            ..Clock::default()
        };
        let vote_pubkey = Pubkey::new_unique();
        let epoch_stake_catalog = EpochStakeCatalog::new(epoch_schedule.clone());
        let context = EpochStakeContext::new(
            clock.epoch,
            vec![bm_shred::EpochStakeRecord {
                vote_pubkey,
                stake: 1,
                authorized_voter: Pubkey::new_unique(),
            }],
        )
        .unwrap();
        epoch_stake_catalog.publish(context).unwrap();
        if clock.leader_schedule_epoch != clock.epoch {
            let context = EpochStakeContext::new(
                clock.leader_schedule_epoch,
                vec![bm_shred::EpochStakeRecord {
                    vote_pubkey: Pubkey::new_unique(),
                    stake: 1,
                    authorized_voter: Pubkey::new_unique(),
                }],
            )
            .unwrap();
            epoch_stake_catalog.publish(context).unwrap();
        }

        let cache = Arc::new(
            ReplayStakesCache::from_seed(
                ReplayStakesSeed {
                    vote_accounts: HashMap::new(),
                    stake_delegations: Vec::new(),
                    unused: 0,
                    epoch: clock.epoch,
                    stake_history: StakeHistory::default(),
                },
                false,
                |_| None,
            )
            .unwrap(),
        );
        let accounts_lt_hash = [0u16; 1024];
        let parent_hash = Hash::new_unique();
        let last_blockhash = Hash::new_unique();
        let bank_hash = bankhash::bank_hash(
            &parent_hash,
            0,
            &last_blockhash,
            &AccountsLtHash::from_seed(accounts_lt_hash),
            &HardForks::default(),
            1,
            0,
        );
        let driver = ReplayDriver::new(
            Arc::new(overlay),
            clock,
            epoch_schedule,
            epoch_stake_catalog,
            Some(cache.clone()),
            DriverSeed::Manifest(Box::new(BankHashSeed {
                fee_governor: Default::default(),
                snapshot_slot: 1,
                accounts_lt_hash,
                bank_hash,
                parent_hash,
                parent_slot: 0,
                signature_count: 0,
                last_blockhash,
                ns_per_slot: 400_000_000,
                ticks_per_slot: 1,
                hashes_per_tick: Some(1),
                epoch_stakes: HashMap::from([(vote_pubkey, (1, ()))]),
                leaders: Arc::new(HashMap::new()),
                capitalization: 0,
                block_height: 0,
                inflation: solana_inflation::Inflation::default(),
                slots_per_year: 1.0,
                recent_blockhashes: vec![last_blockhash],
                hard_forks: Vec::new(),
            })),
        );
        driver
            .initialize_stakes_cache_from_durable_delta(
                Vec::<(Pubkey, AccountSharedData)>::new(),
                Vec::<Pubkey>::new(),
                None,
            )
            .unwrap();
        let roots: Vec<_> = (0..=1u64)
            .map(|slot| {
                let mut entries = BTreeMap::<Hash, (usize, Vec<([u8; 20], Result<(), ()>)>)>::new();
                if statuses_per_root != 0 {
                    let keys = (0..statuses_per_root)
                        .map(|index| {
                            let mut key = [0; 20];
                            key[..8].copy_from_slice(&(index as u64).to_le_bytes());
                            (key, Ok(()))
                        })
                        .collect();
                    entries.insert(Hash::new_from_array([slot as u8 + 9; 32]), (9, keys));
                }
                (slot, true, entries)
            })
            .collect();
        let wire = bincode::serialize(&roots).unwrap();
        let status = BranchStatusCache::from_snapshot(
            StatusBankId {
                slot: 1,
                block_id: Hash::new_unique(),
            },
            driver.chain_head().1,
            &wire,
            &history,
        )
        .unwrap();
        driver
            .initialize_status_cache(status, Some(0), vec![0])
            .unwrap();
        (TestDriver(driver), cache, worker, dir)
    }

    #[test]
    fn speculative_window_restores_branch_state_exactly() {
        // The Phase 2 speculative-execution contract: a sibling bank's full
        // replay_slot (prepare → write → freeze) leaves ZERO trace on the
        // canonical branch state — everything it mutates is snapshotted by
        // begin_speculative and restored by end_speculative, its writes die
        // with the scratch, and the next canonical prepare starts clean.
        let (driver, _cache, _worker, _dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();

        // Canonical slot 2: prepare → write → freeze → promote → seal.
        let a = Pubkey::new_from_array([2; 32]);
        let owner = Pubkey::new_from_array([9; 32]);
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(2, vec![(a, AccountSharedData::new(42, 4, &owner))], None)
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        // Root application advances the applied root before sealing (the
        // store write ceiling invariant).
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();
        driver.set_slot(2);
        let _ = driver.take_slot_write_delta(2);

        // Snapshot the canonical state through the same surface the
        // snapshot/restore uses (plus the write-delta stash pointer).
        let snap_cap = driver.branch.capitalization.load(Ordering::Relaxed);
        let snap_height = driver.branch.block_height.load(Ordering::Relaxed);
        let snap_window = driver.branch.recent_blockhashes.lock().unwrap().clone();
        let snap_clock_slot = driver.branch.sysvars.lock().unwrap().clock_slot();
        let (snap_accumulator, snap_chain_len) = {
            let bh = lock_recover(&driver.branch.bankhash);
            (bh.accumulator.clone(), bh.bank_hashes.len())
        };

        // Speculative slot 3 over its own scratch.
        let snapshot = driver.begin_speculative().expect("window opens");
        driver.prepare_slot(3, 2).unwrap();
        driver
            .apply_writes(3, vec![(a, AccountSharedData::new(7, 4, &owner))], None)
            .unwrap();
        let speculative_hash = driver
            .finalize_slot(3, 2, Hash::new_unique(), &pool)
            .unwrap();
        assert_ne!(speculative_hash, Hash::default());
        let discarded = driver.active_scratch().unwrap();
        assert!(discarded.is_speculative());
        driver.end_speculative(snapshot);
        assert!(
            driver.take_slot_write_delta(3).is_none(),
            "speculative freeze must not publish canonical account updates"
        );
        assert_eq!(discarded.len(), 0);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                discarded.stage_write(a, AccountSharedData::new(99, 4, &owner));
            }))
            .is_err(),
            "retained speculative scratch must reject late writes"
        );

        // Restored: scalars, blockhash window, sysvars clock, accumulator,
        // chain — and the speculative write never reached the overlay.
        assert_eq!(
            driver.branch.capitalization.load(Ordering::Relaxed),
            snap_cap
        );
        assert_eq!(
            driver.branch.block_height.load(Ordering::Relaxed),
            snap_height
        );
        assert_eq!(
            *driver.branch.recent_blockhashes.lock().unwrap(),
            snap_window
        );
        assert_eq!(
            driver.branch.sysvars.lock().unwrap().clock_slot(),
            snap_clock_slot
        );
        {
            let bh = lock_recover(&driver.branch.bankhash);
            assert_eq!(bh.accumulator.to_bytes(), snap_accumulator.to_bytes());
            assert_eq!(bh.bank_hashes.len(), snap_chain_len);
            assert!(
                !bh.bank_hashes.contains_key(&3),
                "speculative hash must not enter the canonical chain"
            );
        }
        assert!(driver.active_scratch().is_none());
        assert!(!driver.is_speculative());
        assert_eq!(
            driver.store.get(&a).unwrap().map(|o| o.account.lamports()),
            Some(42),
            "speculative write must not promote"
        );

        // The next canonical prepare proceeds normally (fresh scratch; its
        // sysvar writes stage into it immediately).
        driver.prepare_slot(4, 2).unwrap();
        assert!(driver.active_scratch().is_some());
        driver
            .finalize_slot(4, 2, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(4).unwrap();
        assert!(
            driver.take_slot_write_delta(3).is_none(),
            "skipped speculative slot must have no root-publication stash"
        );
    }

    #[test]
    fn retained_compiled_cache_reuses_exact_parent_and_isolates_conflicting_upgrades() {
        use solana_entry::entry::Entry;
        use solana_keypair::Keypair;
        use solana_loader_v3_interface::{get_program_data_address, instruction};
        use solana_signer::Signer;
        use solana_transaction::Transaction;

        fn cold(parent: &FrozenBank) -> FrozenBank {
            let mut state = parent.state.clone();
            state.program_cache = None;
            FrozenBank {
                account_identity: parent.account_identity.clone(),
                driver_id: parent.driver_id.clone(),
                id: parent.id,
                parent_slot: parent.parent_slot,
                hash: parent.hash,
                anchor: parent.anchor,
                accounts: parent.accounts.clone(),
                state,
                stakes: parent.stakes.clone(),
                ancestry: parent.ancestry.clone(),
                _charge: parent._charge.clone(),
            }
        }
        fn compiled(bank: &FrozenBank, key: Pubkey) -> Arc<RetainedCompiledProgram> {
            let cache = bank
                .state
                .program_cache
                .as_ref()
                .expect("compiled snapshot");
            assert_eq!((cache.bank, cache.bank_hash), (bank.id, bank.hash));
            cache
                .entries
                .iter()
                .find(|(id, _)| *id == key)
                .unwrap()
                .1
                .upgrade()
                .unwrap()
        }

        let (mut driver, stakes, worker, dir) = stake_cache_test_driver();
        driver.hashes_per_tick_enabled = false;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let payer = Keypair::new();
        let program = Pubkey::new_unique();
        let programdata = get_program_data_address(&program);
        let buffers = [Pubkey::new_unique(), Pubkey::new_unique()];
        let sink = Pubkey::new_unique();
        let loader = solana_sdk_ids::bpf_loader_upgradeable::id();
        // Elf64::parse is zero-copy and requires an aligned address, not only
        // aligned offsets inside the ELF file. include_bytes! alone promises 1.
        #[repr(align(8))]
        struct AlignedElf(
            [u8; include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").len()],
        );
        static ELF: AlignedElf = AlignedElf(*include_bytes!(
            "../../../bin/bm/tests/fixtures/noop_aligned.so"
        ));
        let elf = &ELF.0;
        // Turn the real no-op's entrypoint return value into Custom(1), using the
        // pinned ELF parser to locate text rather than guessing file offsets.
        let environment = driver
            .processor
            .read()
            .unwrap()
            .program_runtime_environment
            .clone();
        let executable =
            solana_program_runtime::solana_sbpf::elf::Executable::<InvokeContext>::load(
                elf,
                (*environment).clone(),
            )
            .unwrap();
        let entrypoint = executable.get_entrypoint_instruction_offset() * 8;
        let parsed = solana_program_runtime::solana_sbpf::elf_parser::Elf64::parse(elf).unwrap();
        let text = parsed
            .section_header_table()
            .iter()
            .find(|section| parsed.section_name(section.sh_name).unwrap() == b".text")
            .unwrap();
        let offset = text.sh_offset as usize;
        let mut different_elf = elf.to_vec();
        different_elf[offset + entrypoint..offset + entrypoint + 16]
            .copy_from_slice(&[0xb7, 0, 0, 0, 1, 0, 0, 0, 0x95, 0, 0, 0, 0, 0, 0, 0]);
        drop(executable);
        let account = |state, length, code: &[u8], executable| {
            let mut data = bincode::serialize(&state).unwrap();
            data.resize(length, 0);
            data.extend_from_slice(code);
            AccountSharedData::from(solana_account::Account {
                lamports: Rent::default().minimum_balance(data.len()),
                data,
                owner: loader,
                executable,
                rent_epoch: 0,
            })
        };
        let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        native.set_executable(true);
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(
                2,
                vec![
                    (
                        payer.pubkey(),
                        AccountSharedData::new(
                            500_000_000,
                            0,
                            &solana_sdk_ids::system_program::id(),
                        ),
                    ),
                    (solana_sdk_ids::system_program::id(), native.clone()),
                    (loader, native),
                    (
                        program,
                        account(
                            UpgradeableLoaderState::Program {
                                programdata_address: programdata,
                            },
                            UpgradeableLoaderState::size_of_program(),
                            &[],
                            true,
                        ),
                    ),
                    (
                        programdata,
                        account(
                            UpgradeableLoaderState::ProgramData {
                                slot: 1,
                                upgrade_authority_address: Some(payer.pubkey()),
                            },
                            UpgradeableLoaderState::size_of_programdata_metadata(),
                            elf,
                            false,
                        ),
                    ),
                    (
                        buffers[0],
                        account(
                            UpgradeableLoaderState::Buffer {
                                authority_address: Some(payer.pubkey()),
                            },
                            UpgradeableLoaderState::size_of_buffer_metadata(),
                            elf,
                            false,
                        ),
                    ),
                    (
                        buffers[1],
                        account(
                            UpgradeableLoaderState::Buffer {
                                authority_address: Some(payer.pubkey()),
                            },
                            UpgradeableLoaderState::size_of_buffer_metadata(),
                            &different_elf,
                            false,
                        ),
                    ),
                ],
                None,
            )
            .unwrap();
        let hash = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        driver.note_canonical_block(driver.completed_metadata(), hash);
        let anchor = driver.pin_current_bank().unwrap();
        let checkpoint = driver.shutdown_checkpoint(2);
        let invoke = || {
            vec![
                solana_instruction::Instruction::new_with_bytes(program, &[], vec![]),
                solana_system_interface::instruction::transfer(&payer.pubkey(), &sink, 1_000_000),
            ]
        };
        let metadata = |parent: &FrozenBank, slot| CompletedSlotVersion {
            slot,
            parent_slot: parent.id.slot,
            parent_block_id: parent.id.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let execute =
            |parent: &FrozenBank,
             metadata: CompletedSlotVersion,
             instructions: Vec<Vec<solana_instruction::Instruction>>| {
                let blockhash = *parent.state.recent_blockhashes.front().unwrap();
                let mut entries = Vec::new();
                let mut previous = blockhash;
                for instructions in instructions {
                    let tx = Transaction::new_signed_with_payer(
                        &instructions,
                        Some(&payer.pubkey()),
                        &[&payer],
                        blockhash,
                    );
                    let entry = Entry::new(&previous, 1, vec![tx]);
                    previous = entry.hash;
                    entries.push(entry);
                }
                entries.push(Entry::new(&previous, 1, vec![]));
                driver
                    .with_retained_parent(parent, metadata, || {
                        let _outcome = crate::feed::replay_slot(
                            metadata.slot,
                            metadata.parent_slot,
                            entries,
                            &driver,
                            &pool,
                            &pool,
                            2,
                            0,
                        )?;
                        let misses = driver
                            .processor
                            .read()
                            .unwrap()
                            .global_program_cache
                            .read()
                            .unwrap()
                            .stats
                            .misses
                            .load(Ordering::Relaxed);
                        Ok::<_, crate::feed::ReplayFeedError>((
                            driver.bank_hash_at(metadata.slot).unwrap(),
                            misses,
                        ))
                    })
                    .unwrap()
                    .unwrap()
            };
        let warm = execute(&anchor, metadata(&anchor, 3), vec![invoke()]);
        assert!(warm.outcome.1 > 0);
        let warm = warm.bank.unwrap();
        let original = compiled(&warm, program);
        let solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(executable) =
            &original.entry.program
        else {
            unreachable!()
        };
        assert!(original._charge.bytes() >= executable.mem_size() as u64);
        let child_metadata = metadata(&warm, 4);
        let reused = execute(&warm, child_metadata, vec![invoke()]);
        assert_eq!(reused.outcome.1, 0, "parent code must not cold-load");
        let reused = reused.bank.unwrap();
        assert!(
            Arc::ptr_eq(&original, &compiled(&reused, program)),
            "same payload AND budget reservation"
        );
        driver
            .disable_compiled_discovery
            .store(true, Ordering::Relaxed);
        let control = execute(&cold(&warm), child_metadata, vec![invoke()]);
        driver
            .disable_compiled_discovery
            .store(false, Ordering::Relaxed);
        assert!(control.outcome.1 > 0);
        assert_eq!(reused.hash, control.outcome.0);
        assert!(!SvmArc::ptr_eq(
            &original.entry,
            &compiled(control.bank.as_ref().unwrap(), program).entry
        ));
        drop(control);
        let idle = execute(&reused, metadata(&reused, 5), vec![]);
        assert!(Arc::ptr_eq(
            &original,
            &compiled(idle.bank.as_ref().unwrap(), program)
        ));
        let mut idle_bank = idle.bank.as_ref().unwrap().frozen_bank();
        for slot in 6..=4 + ReplayDriver::PROGRAM_CACHE_IDLE_SLOTS {
            let next = execute(&idle_bank, metadata(&idle_bank, slot), vec![]);
            idle_bank = next.bank.unwrap().frozen_bank();
            assert!(Arc::ptr_eq(&original, &compiled(&idle_bank, program)));
            assert_eq!(original.entry.latest_access_slot.load(Ordering::Relaxed), 4);
        }
        let expired = execute(&idle_bank, metadata(&idle_bank, 13), vec![])
            .bank
            .unwrap();
        assert!(expired.state.program_cache.is_none());
        let late_metadata = metadata(&expired, 14);
        let late = execute(&expired, late_metadata, vec![invoke()]);
        driver
            .disable_compiled_discovery
            .store(true, Ordering::Relaxed);
        let late_cold = execute(&cold(&expired), late_metadata, vec![invoke()]);
        driver
            .disable_compiled_discovery
            .store(false, Ordering::Relaxed);
        assert!(late.outcome.1 > 0);
        assert_eq!(late.outcome.0, late_cold.outcome.0);
        assert!(Arc::ptr_eq(
            &original,
            &compiled(late.bank.as_ref().unwrap(), program)
        ));
        assert!(!SvmArc::ptr_eq(
            &original.entry,
            &compiled(late_cold.bank.as_ref().unwrap(), program).entry
        ));
        drop(late_cold);
        drop(late);
        drop(expired);
        drop(idle_bank);
        drop(idle);

        let mut siblings = Vec::new();
        for (action, buffer) in [Some(buffers[0]), Some(buffers[1]), None]
            .into_iter()
            .enumerate()
        {
            let instruction = if let Some(buffer) = buffer {
                instruction::upgrade(&program, &buffer, &payer.pubkey(), &payer.pubkey())
            } else {
                instruction::close_any(
                    &programdata,
                    &payer.pubkey(),
                    Some(&payer.pubkey()),
                    Some(&program),
                )
            };
            let changed_metadata = metadata(&warm, 4);
            let changed = execute(
                &warm,
                changed_metadata,
                vec![vec![instruction.clone()], invoke()],
            )
            .bank
            .unwrap();
            let changed_program = (action < 2).then(|| compiled(&changed, program));
            driver
                .disable_compiled_discovery
                .store(true, Ordering::Relaxed);
            let fresh = execute(
                &cold(&warm),
                changed_metadata,
                vec![vec![instruction], invoke()],
            );
            driver
                .disable_compiled_discovery
                .store(false, Ordering::Relaxed);
            assert_eq!(changed.hash, fresh.outcome.0);
            assert_eq!(
                changed
                    .accounts
                    .get(&sink)
                    .unwrap()
                    .unwrap()
                    .account
                    .lamports(),
                1_000_000,
                "same-slot upgrade/close cannot invoke old code"
            );
            if action < 2 {
                let new = changed_program.as_ref().unwrap();
                assert_eq!(new.entry.deployment_slot, 4);
                assert!(!SvmArc::ptr_eq(&new.entry, &original.entry));
            } else {
                assert!(
                    changed.state.program_cache.is_none(),
                    "new close must hide old loaded entry"
                );
            }
            siblings.push((action, changed, changed_program));
        }
        assert!(
            !SvmArc::ptr_eq(
                &siblings[0].2.as_ref().unwrap().entry,
                &siblings[1].2.as_ref().unwrap().entry
            ),
            "same-slot conflicting compiled code must stay distinct"
        );
        for (action, changed, _explicit_test_lease) in siblings.iter().rev() {
            let next_metadata = metadata(changed, 5);
            let instructions = if *action == 2 {
                // A failed re-upgrade after close cannot revive the cached code.
                vec![
                    vec![instruction::upgrade(
                        &program,
                        &buffers[0],
                        &payer.pubkey(),
                        &payer.pubkey(),
                    )],
                    invoke(),
                ]
            } else {
                vec![invoke()]
            };
            let next = execute(changed, next_metadata, instructions.clone());
            let next_program =
                (*action < 2).then(|| compiled(next.bank.as_ref().unwrap(), program));
            driver
                .disable_compiled_discovery
                .store(true, Ordering::Relaxed);
            let fresh_next = execute(&cold(changed), next_metadata, instructions);
            driver
                .disable_compiled_discovery
                .store(false, Ordering::Relaxed);
            assert_eq!(next.outcome.0, fresh_next.outcome.0);
            let next = next.bank.unwrap();
            assert_eq!(
                next.accounts
                    .get(&sink)
                    .unwrap()
                    .unwrap()
                    .account
                    .lamports(),
                if *action == 0 { 2_000_000 } else { 1_000_000 },
                "conflicting ELF and closed program retain exact behavior"
            );
            if *action < 2 {
                assert!(Arc::ptr_eq(
                    &compiled(changed, program),
                    next_program.as_ref().unwrap()
                ));
            }
        }
        // Exact environment identity, not equal-looking configuration, controls reuse.
        let mut other_environment = cold(&warm);
        other_environment.state.program_cache = warm.state.program_cache.clone();
        other_environment.state.runtime_environment =
            build_runtime(&warm.state.epoch.svm_feature_set).0;
        let other = execute(&other_environment, child_metadata, vec![invoke()]);
        assert!(other.outcome.1 > 0);
        assert_eq!(other.outcome.0, reused.hash);
        drop(other);
        drop(other_environment);
        let mut forged = cold(&reused);
        forged.state.program_cache = siblings[0].1.state.program_cache.clone();
        let forged_metadata = metadata(&forged, 5);
        assert!(driver.frozen_parent_eligible(&forged, &forged_metadata));
        let wrong_bank = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            execute(&forged, forged_metadata, vec![invoke()])
        }));
        assert!(
            wrong_bank.is_err(),
            "same-slot sibling cache must fail exact block/hash ownership"
        );
        drop(forged);
        let exhaustion = driver
            .store
            .reserve_retained_bytes(
                driver.store.retained_limit() - driver.store.retained_bytes() - (4 << 20),
            )
            .unwrap();
        let pressured = execute(&warm, metadata(&warm, 4), vec![invoke()]);
        assert_eq!(
            pressured.outcome.0, reused.hash,
            "optional cache pressure cannot reject an otherwise valid bank"
        );
        assert!(
            pressured.outcome.1 > 0,
            "private map pressure falls back to cold loading"
        );
        assert!(
            pressured
                .bank
                .as_ref()
                .unwrap()
                .state
                .program_cache
                .is_none()
        );
        drop(pressured);
        drop(exhaustion);
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            driver.with_retained_parent(
                &warm,
                metadata(&warm, 4),
                || -> Result<(), OverlayError> {
                    assert!(SvmArc::ptr_eq(
                        driver
                            .processor
                            .read()
                            .unwrap()
                            .global_program_cache
                            .read()
                            .unwrap()
                            .get_slot_versions_for_tests(&program)
                            .last()
                            .unwrap(),
                        &original.entry
                    ));
                    panic!("private cache rollback");
                },
            )
        }));
        assert!(failed.is_err());
        assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
        assert_eq!(driver.shutdown_checkpoint(2).lt_hash, checkpoint.lt_hash);
        assert!(driver.branch.program_cache.lock().unwrap().is_none());
        drop(siblings);
        let weak = Arc::downgrade(&original);
        let compiled_bytes = original._charge.bytes();
        driver
            .compiled_residency
            .as_ref()
            .unwrap()
            .retain(|_| false);
        let used = driver.store.retained_bytes();
        drop(original);
        drop(warm);
        assert!(
            weak.upgrade().is_none(),
            "weak descendants do not pin the executable after explicit test lease/pool release"
        );
        drop(reused);
        assert!(
            weak.upgrade().is_none(),
            "expired weak bank cannot revive the compiled reservation"
        );
        assert!(used - driver.store.retained_bytes() >= compiled_bytes);
        drop(anchor);
        drop(driver);
        drop(stakes);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_scope_restores_workspace_on_success_error_panic_cost_and_budget_failure() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        driver.prepare_slot(2, 1).unwrap();
        let hash = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        let metadata = driver.completed_metadata();
        driver.note_canonical_block(metadata, hash);
        let parent = driver.retained_canonical_parent().unwrap().unwrap();
        let candidate = CompletedSlotVersion {
            slot: 3,
            parent_slot: 2,
            parent_block_id: metadata.block_id,
            version_tag: Hash::new_unique(),
            block_id: Hash::new_unique(),
        };
        driver.record_fatal_tx(FatalTxCapture {
            slot: 2,
            entry_index: 0,
            signature: None,
            error: "canonical".into(),
            tx_bytes: vec![],
            referenced_tables: vec![],
        });
        let before = driver.shutdown_checkpoint(2);
        let before_cost = format!("{:?}", driver.branch.cost_tracker.lock().unwrap());
        let before_actual_cost = format!("{:?}", driver.branch.actual_cost_tracker.lock().unwrap());
        let before_processor_sysvars =
            format!("{:?}", driver.processor.read().unwrap().sysvar_cache());
        let program_cache = driver
            .processor
            .read()
            .unwrap()
            .global_program_cache
            .clone();
        let epoch_preparation = driver
            .processor
            .read()
            .unwrap()
            .epoch_boundary_preparation
            .clone();
        let before_workspace = {
            let bh = lock_recover(&driver.branch.bankhash);
            (
                bh.signature_count,
                bh.fee_collector.deposit_and_burn(),
                bh.touched.clone(),
                bh.slot_initial.clone(),
                bh.slot_final.clone(),
            )
        };
        let write_key = Pubkey::new_unique();
        let stake_account = test_stake_account(Pubkey::new_unique());
        let blockhash = Hash::new_unique();
        for exit in 0..6 {
            let mut exhaustion = if exit == 4 {
                Some(
                    driver
                        .store
                        .reserve_retained_bytes(
                            crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes(),
                        )
                        .unwrap(),
                )
            } else {
                None
            };
            let timings = bm_metrics::Collector::default();
            let result = metrics::with_local_recorder(&timings, || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver.with_retained_parent(
                        &parent,
                        candidate,
                        || -> Result<(), OverlayError> {
                            driver.prepare_slot(3, 2)?;
                            assert!(!Arc::ptr_eq(
                                &program_cache,
                                &driver.processor.read().unwrap().global_program_cache
                            ));
                            driver.apply_writes(
                                3,
                                vec![(write_key, stake_account.clone())],
                                None,
                            )?;
                            assert_eq!(cache.stake_account_count(), 1);
                            driver.record_fatal_tx(FatalTxCapture {
                                slot: 3,
                                entry_index: 0,
                                signature: None,
                                error: "candidate".into(),
                                tx_bytes: vec![],
                                referenced_tables: vec![],
                            });
                            if exit == 1 {
                                return Err(OverlayError::FlushFailed(
                                    "injected shared fault".into(),
                                ));
                            }
                            if exit == 2 {
                                panic!("injected candidate invariant");
                            }
                            driver.finalize_slot(3, 2, blockhash, &pool)?;
                            if exit == 3 {
                                driver
                                    .branch
                                    .actual_cost_exceeded
                                    .store(true, Ordering::Relaxed);
                            }
                            if exit == 5 {
                                exhaustion = Some(driver.store.reserve_retained_bytes(
                                    crate::overlay::MAX_RETAINED_BYTES
                                        - driver.store.retained_bytes(),
                                )?);
                            }
                            Ok(())
                        },
                    )
                }))
            });
            let timings = timings.render();
            crate::wall_metrics::assert_partition(&timings, "parent");
            let outcome = if exit == 0 || exit == 3 {
                "ok"
            } else {
                "failed"
            };
            assert!(
                timings.contains(&format!("scope=\"parent\",outcome=\"{outcome}\"}} 1\n")),
                "{timings}"
            );
            assert!(
                timings.contains("scope=\"parent\",stage=\"restore\"}"),
                "{timings}"
            );
            match (exit, result) {
                (0, Ok(Ok(Some(result)))) => {
                    assert!(result.bank.is_some());
                    assert!(!result.overcost);
                }
                (3, Ok(Ok(Some(result)))) => {
                    assert!(result.bank.is_none());
                    assert!(result.overcost);
                }
                (1, Ok(Err(OverlayError::FlushFailed(_)))) | (2, Err(_)) => {}
                (4 | 5, Ok(Err(OverlayError::RetentionExceeded { .. }))) => {}
                _ => panic!("unexpected retained exit {exit}"),
            }
            drop(exhaustion);
            let after = driver.shutdown_checkpoint(2);
            assert_eq!(after.lt_hash, before.lt_hash);
            assert_eq!(after.bank_hashes, before.bank_hashes);
            assert_eq!(after.recent_blockhashes, before.recent_blockhashes);
            assert_eq!(after.running_state, before.running_state);
            assert_eq!(after.sections, before.sections);
            assert_eq!(driver.current_slot(), 2);
            assert_eq!(cache.stake_account_count(), 0);
            assert!(!driver.actual_cost_exceeded());
            assert!(!driver.is_speculative());
            assert!(driver.active_scratch().is_none());
            assert!(driver.active_parent.lock().unwrap().is_none());
            assert!(driver.replay_started.load(Ordering::Acquire));
            assert_eq!(
                driver.fatal_capture.lock().unwrap().as_ref().unwrap().error,
                "canonical"
            );
            assert_eq!(
                before_cost,
                format!("{:?}", driver.branch.cost_tracker.lock().unwrap())
            );
            assert_eq!(
                before_actual_cost,
                format!("{:?}", driver.branch.actual_cost_tracker.lock().unwrap())
            );
            assert_eq!(
                before_processor_sysvars,
                format!("{:?}", driver.processor.read().unwrap().sysvar_cache())
            );
            assert!(Arc::ptr_eq(
                &program_cache,
                &driver.processor.read().unwrap().global_program_cache
            ));
            assert!(Arc::ptr_eq(
                &epoch_preparation,
                &driver.processor.read().unwrap().epoch_boundary_preparation
            ));
            let bh = lock_recover(&driver.branch.bankhash);
            assert_eq!(
                (
                    bh.signature_count,
                    bh.fee_collector.deposit_and_burn(),
                    bh.touched.clone(),
                    bh.slot_initial.clone(),
                    bh.slot_final.clone()
                ),
                before_workspace
            );
        }
        let mut wrong_parent = candidate;
        wrong_parent.parent_block_id = Hash::new_unique();
        assert!(!driver.retained_parent_eligible(&parent, &wrong_parent));
        let mut cross_epoch = candidate;
        cross_epoch.slot = driver.epoch_schedule.get_first_slot_in_epoch(1);
        assert!(!driver.retained_parent_eligible(&parent, &cross_epoch));
        cross_epoch.slot -= 1;
        assert!(
            driver.retained_parent_eligible(&parent, &cross_epoch),
            "next-epoch deployment environment is prepared from branch features"
        );
        *driver.branch.reward_status.lock().unwrap() =
            crate::rewards::RewardStatus::Active(crate::rewards::ActiveRewards {
                plan: Arc::new(crate::rewards::RewardPlan {
                    distribution_starting_block_height: 4,
                    parent_blockhash: Hash::new_unique(),
                    num_partitions: 1,
                    all_stake_rewards: vec![],
                    partitions: std::sync::OnceLock::new(),
                    total_points: 1,
                    total_rewards: 1,
                    retention: Mutex::default(),
                }),
                distributed_rewards: 0,
            });
        assert!(driver.retained_parent_eligible(&parent, &candidate));
        driver
            .with_retained_parent(&parent, candidate, || -> Result<(), OverlayError> {
                assert!(matches!(
                    *driver.branch.reward_status.lock().unwrap(),
                    rewards::RewardStatus::Inactive
                ));
                driver.prepare_slot(3, 2)?;
                driver.apply_writes(3, vec![(write_key, stake_account.clone())], None)?;
                driver.finalize_slot(3, 2, blockhash, &pool)?;
                Ok(())
            })
            .unwrap()
            .unwrap();
        assert!(matches!(
            *driver.branch.reward_status.lock().unwrap(),
            rewards::RewardStatus::Active(_)
        ));
        *driver.branch.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
        drop(parent);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn retained_test_vote(voter: Pubkey) -> AccountSharedData {
        use solana_vote_program::vote_state::{VoteInit, VoteStateV3, VoteStateVersions};
        let mut state = VoteStateV3::new(
            &VoteInit {
                node_pubkey: voter,
                authorized_voter: voter,
                authorized_withdrawer: voter,
                commission: 7,
            },
            &Clock::default(),
        );
        state.epoch_credits = vec![(0, 100, 0)];
        let mut account = AccountSharedData::new(
            100_000_000,
            VoteStateV3::size_of(),
            &solana_vote_program::id(),
        );
        VoteStateV3::serialize(
            &VoteStateVersions::new_v3(state),
            account.data_as_mut_slice(),
        )
        .unwrap();
        account
    }

    #[test]
    fn optional_rebase_unavailable_state_preserves_structural_failure_order() {
        fn poison<T>(mutex: &Mutex<T>) {
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _guard = mutex.lock().unwrap();
                    panic!("injected preparation-state poison");
                }))
                .is_err()
            );
        }
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        for failure in [
            "scratch poison",
            "execution poison",
            "hash poison",
            "missing execution",
            "empty chain",
            "unready stakes",
            "missing stakes",
        ] {
            let (mut driver, cache, worker, dir) = bare_stake_cache_test_driver();
            let root = driver.pin_current_bank().unwrap();
            let mut frozen = crate::frozen_banks::FrozenBanks::default();
            // Two candidate states enable optional batching, but the FIRST
            // required check must report their absent parent before touching
            // any of the driver's unavailable preparation state.
            for slot in [root.id.slot + 1, root.id.slot + 2] {
                let key = (slot, Hash::new_unique());
                frozen
                    .record(key, (root.id.slot, root.hash), false, &driver.store)
                    .unwrap();
                frozen.banks.get_mut(&key).unwrap().state = Some(root.clone());
            }
            match failure {
                "scratch poison" => poison(&driver.active_scratch),
                "execution poison" => poison(&driver.branch.execution),
                "hash poison" => poison(&driver.branch.bankhash),
                "missing execution" => *driver.branch.execution.lock().unwrap() = None,
                "empty chain" => driver.branch.bankhash.lock().unwrap().bank_hashes.clear(),
                "unready stakes" => driver.stakes_cache_ready.store(false, Ordering::Release),
                "missing stakes" => driver.stakes_cache = None,
                _ => unreachable!(),
            }
            let poison_before = (
                driver.active_scratch.is_poisoned(),
                driver.branch.execution.is_poisoned(),
                driver.branch.bankhash.is_poisoned(),
            );
            let used = driver.store.retained_bytes();
            for exec_pool in [None, Some(&pool)] {
                let result = frozen.rebase_descendants(
                    &driver,
                    &root,
                    &mut crate::observer::ObserverForks::new(),
                    exec_pool,
                );
                assert!(
                    matches!(result,
                    Err(crate::observer_root::RootWriteError::Invalid(ref message))
                    if message == "rebase parent missing"),
                    "{failure}: {result:?}"
                );
                assert!(
                    frozen
                        .banks
                        .values()
                        .all(|bank| Arc::ptr_eq(bank.state.as_ref().unwrap(), &root))
                );
                assert_eq!(driver.store.retained_bytes(), used);
                assert_eq!(
                    (
                        driver.active_scratch.is_poisoned(),
                        driver.branch.execution.is_poisoned(),
                        driver.branch.bankhash.is_poisoned()
                    ),
                    poison_before
                );
            }
            assert!(
                driver
                    .prepare_rebase_stakes(
                        [Some(root.as_ref()), Some(root.as_ref())].into_iter(),
                        &root,
                        &pool,
                    )
                    .is_none(),
                "{failure}"
            );
            drop((frozen, root, driver, cache));
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn bootstrap_frozen_parent_executes_first_child_without_canonical_latch_execution() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let parent = driver.pin_current_bank().unwrap();
        assert!(parent.completion().is_none());
        assert!(driver.retained_canonical_identity().is_none());
        let mut harness = crate::feed::ReplayHarness::new(&driver, 1).unwrap();
        let metadata = CompletedSlotVersion {
            slot: 2,
            parent_slot: parent.id.slot,
            parent_block_id: parent.id.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        assert!(driver.frozen_parent_eligible(&parent, &metadata));
        let entries = solana_entry::entry::create_ticks(1, 1, driver.last_blockhash().unwrap());
        let child = driver
            .with_frozen_parent(&parent, metadata, || -> Result<_, OverlayError> {
                Ok(harness
                    .replay(2, 1, entries, &driver)
                    .expect("bootstrap child executes through SVM replay")
                    .computed_hash)
            })
            .unwrap()
            .unwrap();
        let bank = child.bank.unwrap();
        assert_eq!(bank.hash, child.outcome);
        assert_eq!(bank.bank_snapshot().unwrap().slot(), 2);
        assert_eq!(driver.current_bank_id(), parent.id);
        assert_eq!(driver.chain_head(), (parent.id.slot, parent.hash));
        assert!(driver.retained_canonical_identity().is_none());
        assert_eq!(
            driver.store.unsealed_slots(),
            0,
            "first-child speculation must not promote writes"
        );
        drop(bank);
        drop(parent);
        drop(harness);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn refused_epoch_preflight_restores_exact_parent_and_allows_retry() {
        let (mut driver, cache, worker, dir) = stake_cache_test_driver();
        let parent = driver.current_bank_id();
        let metadata = CompletedSlotVersion {
            slot: 32,
            parent_slot: parent.slot,
            parent_block_id: parent.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let before = driver.shutdown_checkpoint(1);
        driver.begin_bank(metadata).unwrap();
        assert!(!driver.advance_epoch(32).unwrap());
        assert_eq!(driver.current_bank_id(), parent);
        assert!(driver.branch.completion.lock().unwrap().is_none());
        assert_eq!(driver.shutdown_checkpoint(1).sections, before.sections);
        let source = Arc::new(TestEpochSource {
            catalog: driver.epoch_stake_catalog(),
            vote_pubkey: Pubkey::new_unique(),
            published: AtomicBool::new(false),
        });
        driver.set_epoch_source(source);
        driver.begin_bank(metadata).unwrap();
        assert!(driver.advance_epoch(32).unwrap());
        assert_eq!(driver.current_bank_id().block_id, metadata.block_id);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bootstrap_status_allocations_retire_with_actual_roots_not_process_lifetime() {
        let (driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
            EpochSchedule::custom(1024, 1024, false),
            4000,
            &[],
        );
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let charged = |driver: &ReplayDriver| {
            let status = driver.status.lock().unwrap();
            let status = status.as_ref().unwrap();
            status
                .root_charges
                .values()
                .flatten()
                .chain(&status.shared_charges)
                .chain(status.banks.values().flat_map(|bank| &bank.charges))
                .map(RetainedCharge::bytes)
                .sum::<u64>()
        };
        let initial = charged(&driver);
        assert!(initial > 1 << 20);
        for slot in 2..=301 {
            driver.prepare_slot(slot, slot - 1).unwrap();
            driver
                .finalize_slot(slot, slot - 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
            let bank = driver.pin_current_bank().unwrap();
            driver.advance_status_root(&bank).unwrap();
            driver.set_applied_root(slot);
            driver.seal_slot(slot).unwrap();
        }
        {
            let status = driver.status.lock().unwrap();
            let status = status.as_ref().unwrap();
            assert!(status.bootstrap_roots.is_empty());
            assert!(
                status.shared_charges.is_empty(),
                "old lookup reserve must be repriced after bootstrap roots expire"
            );
            assert!(status.cache.roots().all(|slot| slot > 1));
            assert_eq!(status.root_charges.len(), 300);
        }
        assert!(charged(&driver) < initial / 2);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejected_alt_sanitation_preserves_exact_transaction_evidence() {
        use solana_entry::entry::Entry;
        use solana_message::{VersionedMessage, v0};
        use solana_transaction::versioned::VersionedTransaction;
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let parent = driver.pin_current_bank().unwrap();
        let table = Pubkey::new_unique();
        let tx = VersionedTransaction {
            signatures: vec![solana_signature::Signature::from([7; 64])],
            message: VersionedMessage::V0(v0::Message {
                header: solana_message::MessageHeader {
                    num_required_signatures: 1,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 0,
                },
                account_keys: vec![Pubkey::new_unique()],
                recent_blockhash: driver.last_blockhash().unwrap(),
                instructions: vec![],
                address_table_lookups: vec![v0::MessageAddressTableLookup {
                    account_key: table,
                    writable_indexes: vec![0],
                    readonly_indexes: vec![],
                }],
            }),
        };
        let metadata = CompletedSlotVersion {
            slot: 2,
            parent_slot: 1,
            parent_block_id: driver.current_bank_id().block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        #[derive(Default)]
        struct Fields(HashMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        struct EvidenceLog(Arc<Mutex<Vec<Fields>>>);
        impl tracing::Subscriber for EvidenceLog {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut fields = Fields::default();
                event.record(&mut fields);
                if fields
                    .0
                    .get("message")
                    .is_some_and(|m| m.contains("retained rejection transaction evidence"))
                {
                    self.0.lock().unwrap().push(fields);
                }
            }
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let before = driver.shutdown_checkpoint(1);
        let result = tracing::subscriber::with_default(EvidenceLog(events.clone()), || {
            driver.with_retained_parent(&parent, metadata, || {
                crate::feed::replay_slot(
                    2,
                    1,
                    vec![Entry {
                        num_hashes: 1,
                        hash: Hash::new_unique(),
                        transactions: vec![tx.clone()],
                    }],
                    &driver,
                    &pool,
                    &pool,
                    1,
                    0,
                )
            })
        });
        assert!(matches!(
            result,
            Err(crate::feed::ReplayFeedError::Transaction(
                TransactionError::AddressLookupTableNotFound
            ))
        ));
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 1);
        let fields = &events[0].0;
        assert_eq!(fields["slot"], "2");
        assert_eq!(fields["block_id"], metadata.block_id.to_string());
        assert_eq!(fields["version_tag"], metadata.version_tag.to_string());
        assert_eq!(fields["parent_block_id"], parent.id.block_id.to_string());
        let evidence = FatalTxCapture {
            slot: 2,
            entry_index: 0,
            signature: tx.signatures.first().copied(),
            tx_bytes: wincode::serialize(&tx).unwrap(),
            referenced_tables: vec![table],
            error: TransactionError::AddressLookupTableNotFound.to_string(),
        };
        assert_eq!(fields["capture"], format!("{evidence:?}"));
        assert!(driver.fatal_capture.lock().unwrap().is_none());
        assert_eq!(driver.shutdown_checkpoint(1).sections, before.sections);
        assert_eq!(driver.current_bank_id(), parent.id);
        assert!(driver.bank_hash_at(2).is_none());
        // A different sibling's terminal attempt must not inherit A's ALT tx.
        let sibling = CompletedSlotVersion {
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
            ..metadata
        };
        let result =
            driver.with_retained_parent(&parent, sibling, || -> Result<(), OverlayError> {
                assert!(driver.fatal_capture.lock().unwrap().is_none());
                Err(OverlayError::Authority("unrelated sibling failure"))
            });
        assert!(matches!(result, Err(OverlayError::Authority(_))));
        assert!(driver.fatal_capture.lock().unwrap().is_none());
        drop(parent);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn svm_status_checks_include_processed_failures_and_exclude_siblings_and_future_roots() {
        use crate::feed::ReplayFeedError;
        use solana_keypair::Keypair;
        use solana_signer::Signer;
        use solana_transaction::{
            Transaction,
            sanitized::MessageHash,
            versioned::{VersionedTransaction, sanitized::SanitizedVersionedTransaction},
        };
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let payer = Keypair::new();
        let missing_payer = Keypair::new();
        let recipient = Pubkey::new_unique();
        let mut system = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
        system.set_executable(true);
        driver
            .branch
            .capitalization
            .store(20_000_000_000, Ordering::Relaxed);
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(
                2,
                vec![
                    (solana_system_program::id(), system),
                    (
                        payer.pubkey(),
                        AccountSharedData::new(10_000_000_000, 0, &solana_system_program::id()),
                    ),
                    (
                        recipient,
                        AccountSharedData::new(1_000_000_000, 0, &solana_system_program::id()),
                    ),
                ],
                None,
            )
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        let parent = driver.pin_current_bank().unwrap();
        let blockhash = driver.last_blockhash().unwrap();
        let transfer = |payer: &Keypair, amount| {
            Transaction::new_signed_with_payer(
                &[solana_system_interface::instruction::transfer(
                    &payer.pubkey(),
                    &recipient,
                    amount,
                )],
                Some(&payer.pubkey()),
                &[payer],
                blockhash,
            )
        };
        let signed = [
            transfer(&payer, 1),
            transfer(&payer, u64::MAX),
            Transaction::new_signed_with_payer(
                &[solana_instruction::Instruction::new_with_bytes(
                    Pubkey::new_unique(),
                    &[],
                    vec![],
                )],
                Some(&payer.pubkey()),
                &[&payer],
                blockhash,
            ),
            transfer(&missing_payer, 1),
        ];
        let sanitize = |tx: Transaction| {
            let staged = solana_runtime_transaction::runtime_transaction::RuntimeTransaction::<
                SanitizedVersionedTransaction,
            >::try_from(
                SanitizedVersionedTransaction::try_from(VersionedTransaction::from(tx)).unwrap(),
                MessageHash::Compute,
                None,
            )
            .unwrap();
            ReplayTransaction::try_from(
                staged,
                solana_message::SimpleAddressLoader::Disabled,
                &driver.sanitize_params().reserved_account_keys,
            )
            .unwrap()
        };
        let transactions: Vec<_> = signed.iter().cloned().map(&sanitize).collect();
        let metadata = |parent: &FrozenBank, slot| CompletedSlotVersion {
            slot,
            parent_slot: parent.id.slot,
            parent_block_id: parent.id.block_id,
            version_tag: Hash::new_unique(),
            block_id: Hash::new_unique(),
        };
        let before = driver.shutdown_checkpoint(2);
        let used = driver.store.retained_bytes();
        let exhausted = driver
            .store
            .reserve_retained_bytes(crate::overlay::MAX_RETAINED_BYTES - used)
            .unwrap();
        let refused = driver.with_retained_parent(
            &parent,
            metadata(&parent, 3),
            || -> Result<(), OverlayError> {
                panic!("status admission capacity refusal must precede execution");
            },
        );
        assert!(matches!(
            refused,
            Err(OverlayError::RetentionExceeded { .. })
        ));
        drop(exhausted);
        assert_eq!(driver.store.retained_bytes(), used);
        assert_eq!(driver.current_bank_id(), parent.id);
        assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
        let a = driver
            .with_retained_parent(
                &parent,
                metadata(&parent, 3),
                || -> Result<(), ReplayFeedError> {
                    driver.prepare_slot(3, 2)?;
                    let env = driver.slot_exec_env();
                    // Same SVM batch: even the successful transfer must not
                    // contribute costs, fees, writes or statuses when another
                    // result is outer Err (pinned pre-commit callback semantics).
                    let costs = format!("{:?}", driver.branch.actual_cost_tracker.lock().unwrap());
                    let recipient_before =
                        driver.active_view(&recipient, 3).unwrap().unwrap().account;
                    let timings = bm_metrics::Collector::default();
                    assert!(matches!(
                        ::metrics::with_local_recorder(&timings, || driver.execute_entry(
                            &env,
                            3,
                            &[sanitize(signed[0].clone()), sanitize(signed[3].clone())]
                        )),
                        Err(TransactionError::AccountNotFound)
                    ));
                    let timings = timings.render();
                    assert!(
                        timings.contains(
                            "bm_replay_svm_timing_batches_total{mode=\"speculative\"} 1\n"
                        ),
                        "{timings}"
                    );
                    assert!(timings.contains(
                        "bm_replay_svm_timing_ns_total{stage=\"call\",mode=\"speculative\"}"
                    ));
                    assert_eq!(
                        format!("{:?}", driver.branch.actual_cost_tracker.lock().unwrap()),
                        costs
                    );
                    assert_eq!(
                        driver.active_view(&recipient, 3).unwrap().unwrap().account,
                        recipient_before
                    );
                    assert!(
                        driver
                            .status
                            .lock()
                            .unwrap()
                            .as_ref()
                            .unwrap()
                            .cache
                            .get_status(
                                driver.current_bank_id(),
                                transactions[0].message_hash().as_ref(),
                                &blockhash
                            )
                            .unwrap()
                            .is_none()
                    );
                    for (index, tx) in transactions.iter().enumerate() {
                        if index == 3 {
                            assert!(matches!(
                                driver.execute_entry(&env, 3, std::slice::from_ref(tx)),
                                Err(TransactionError::AccountNotFound)
                            ));
                            continue;
                        }
                        let entry = driver.execute_entry(&env, 3, std::slice::from_ref(tx))?;
                        assert_eq!(entry.status_updates.len(), usize::from(index != 3));
                        assert_eq!(entry.signature_count, 1);
                        assert_eq!(entry.fee.transaction_fee(), 5000);
                        if index == 0 {
                            assert_eq!(entry.status_updates[0].3, Ok(()));
                        }
                        if index == 1 {
                            assert!(matches!(
                                entry.status_updates[0].3,
                                Err(TransactionError::InstructionError(..))
                            ));
                        }
                        if index == 2 {
                            assert_eq!(
                                entry.status_updates[0].3,
                                Err(TransactionError::ProgramAccountNotFound)
                            );
                        }
                        driver.commit_group(3, vec![entry])?;
                    }
                    assert!(matches!(
                        driver.execute_entry(&env, 3, std::slice::from_ref(&transactions[0])),
                        Err(TransactionError::AlreadyProcessed)
                    ));
                    let status = driver.status.lock().unwrap();
                    let id = driver.current_bank_id();
                    let prior = status
                        .as_ref()
                        .unwrap()
                        .cache
                        .check_transaction(
                            id,
                            transactions[0].message_hash(),
                            &blockhash,
                            Err::<(), _>(TransactionError::BlockhashNotFound),
                        )
                        .unwrap();
                    assert_eq!(prior, Err(TransactionError::BlockhashNotFound));
                    drop(status);
                    driver.finalize_slot(3, 2, Hash::new_unique(), &pool)?;
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        let b = driver
            .with_retained_parent(
                &parent,
                metadata(&parent, 3),
                || -> Result<(), ReplayFeedError> {
                    driver.prepare_slot(3, 2)?;
                    let entry = driver.execute_entry(
                        &driver.slot_exec_env(),
                        3,
                        std::slice::from_ref(&transactions[0]),
                    )?;
                    assert_eq!(
                        entry.status_updates.len(),
                        1,
                        "same-slot sibling must not see A statuses"
                    );
                    driver.commit_group(3, vec![entry])?;
                    driver.finalize_slot(3, 2, Hash::new_unique(), &pool)?;
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        let future_tx = sanitize(transfer(&payer, 2));
        let child = driver
            .with_retained_parent(&a, metadata(&a, 4), || -> Result<(), ReplayFeedError> {
                driver.prepare_slot(4, 3)?;
                let env = driver.slot_exec_env();
                assert!(matches!(
                    driver.execute_entry(&env, 4, std::slice::from_ref(&transactions[1])),
                    Err(TransactionError::AlreadyProcessed)
                ));
                let entry = driver.execute_entry(&env, 4, std::slice::from_ref(&future_tx))?;
                assert_eq!(entry.status_updates.len(), 1);
                driver.commit_group(4, vec![entry])?;
                driver.finalize_slot(4, 3, Hash::new_unique(), &pool)?;
                Ok(())
            })
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        let prior_descendant = driver.status_checkpoint_sections(&child).unwrap();
        let original_last_blockhash = *a.state.recent_blockhashes.front().unwrap();
        for exit in 0..5 {
            let used = driver.store.retained_bytes();
            let mut exhausted = None;
            let replay = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.with_frozen_parent(&parent, a.metadata, || -> Result<(), ReplayFeedError> {
                    driver.prepare_slot(3, 2)?;
                    let env = driver.slot_exec_env();
                    for (index, tx) in transactions[..3].iter().enumerate() {
                        let entry = driver.execute_entry(&env, 3, std::slice::from_ref(tx))?;
                        driver.commit_group(3, vec![entry])?;
                        if index == 0 {
                            if exit == 1 {
                                return Err(OverlayError::FlushFailed(
                                    "injected partial reexecution".into(),
                                )
                                .into());
                            }
                            if exit == 2 {
                                panic!("injected status replay unwind");
                            }
                            if exit == 3 {
                                exhausted = Some(driver.store.reserve_retained_bytes(
                                    crate::overlay::MAX_RETAINED_BYTES
                                        - driver.store.retained_bytes(),
                                )?);
                            }
                        }
                    }
                    driver.finalize_slot(
                        3,
                        2,
                        if exit == 4 {
                            Hash::new_unique()
                        } else {
                            original_last_blockhash
                        },
                        &pool,
                    )?;
                    Ok(())
                })
            }));
            match (exit, replay) {
                (0, Ok(Ok(Some(outcome)))) => assert_eq!(outcome.bank.unwrap().hash, a.hash),
                (1, Ok(Err(ReplayFeedError::Overlay(OverlayError::FlushFailed(_)))))
                | (3, Ok(Err(ReplayFeedError::Overlay(OverlayError::RetentionExceeded { .. }))))
                | (2 | 4, Err(_)) => {}
                _ => panic!("unexpected replay exit {exit}"),
            }
            drop(exhausted);
            assert_eq!(
                driver.store.retained_bytes(),
                used,
                "reexecution temporary charges leak at exit {exit}"
            );
            assert_eq!(
                driver.status_checkpoint_sections(&child).unwrap(),
                prior_descendant
            );
            let status = driver.status.lock().unwrap();
            assert!(status.as_ref().unwrap().banks.contains_key(&b.id));
            assert!(status.as_ref().unwrap().attempt.is_none());
        }
        let sections = driver.status_checkpoint_sections(&a).unwrap();
        let blob = &sections
            .iter()
            .find(|(name, _)| name == STATUS_CACHE_CHECKPOINT_SECTION)
            .unwrap()
            .1;
        let restored =
            BranchStatusCache::from_checkpoint(blob, a.id, a.hash, &a.slot_history().unwrap())
                .unwrap();
        for (index, tx) in transactions.iter().enumerate() {
            for key in [tx.message_hash().as_ref(), tx.signature().as_ref()] {
                let found = restored.get_status(a.id, key, &blockhash).unwrap();
                assert_eq!(found.is_some(), index != 3);
                if index == 1 || index == 2 {
                    assert!(found.unwrap().1.is_err());
                }
            }
        }
        assert!(
            restored
                .get_status(a.id, future_tx.message_hash().as_ref(), &blockhash)
                .unwrap()
                .is_none()
        );
        driver.advance_status_root(&a).unwrap();
        let status = driver.status.lock().unwrap();
        assert!(!status.as_ref().unwrap().banks.contains_key(&b.id));
        assert!(
            status
                .as_ref()
                .unwrap()
                .cache
                .get_status(child.id, future_tx.message_hash().as_ref(), &blockhash)
                .unwrap()
                .is_some()
        );
        drop(status);
        drop(child);
        drop(a);
        drop(b);
        drop(parent);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn same_entry_ww_wr_admission_matches_native_with_feature_on_and_off() {
        use solana_accounts_db::account_locks::AccountLocks;
        use solana_keypair::Keypair;
        use solana_signer::Signer;
        use solana_transaction::{Transaction, sanitized::MessageHash};
        for relaxed in [false, true] {
            let (driver, stakes, worker, dir) = stake_cache_test_driver();
            if relaxed {
                let mut epoch = driver.epoch.write().unwrap();
                let epoch = Arc::get_mut(&mut epoch).unwrap();
                Arc::make_mut(&mut epoch.feature_set)
                    .activate(&agave_feature_set::relax_intrabatch_account_locks::id(), 0);
                epoch.svm_feature_set = epoch.feature_set.runtime_features();
            }
            assert_eq!(driver.relax_intrabatch_locks(), relaxed);
            let a = Keypair::new();
            let b = Keypair::new();
            for writable in [false, true] {
                let shared = Pubkey::new_unique();
                let txs: Vec<_> = [&a, &b]
                    .iter()
                    .enumerate()
                    .map(|(index, payer)| {
                        let instruction = solana_instruction::Instruction::new_with_bytes(
                            solana_system_program::id(),
                            &[],
                            vec![solana_instruction::AccountMeta {
                                pubkey: shared,
                                is_signer: false,
                                is_writable: index == 0 || writable,
                            }],
                        );
                        ReplayTransaction::try_create(
                            Transaction::new_signed_with_payer(
                                &[instruction],
                                Some(&payer.pubkey()),
                                &[*payer],
                                Hash::default(),
                            )
                            .into(),
                            MessageHash::Compute,
                            None,
                            solana_message::SimpleAddressLoader::Disabled,
                            &HashSet::new(),
                            false,
                        )
                        .unwrap()
                    })
                    .collect();
                let mut native = AccountLocks::default();
                let native_results = native.try_lock_transaction_batch(
                    txs.iter()
                        .map(|tx| {
                            Ok(tx
                                .account_keys()
                                .iter()
                                .enumerate()
                                .map(move |(index, key)| (key, tx.is_writable(index))))
                        })
                        .collect(),
                );
                assert_eq!(native_results, vec![Ok(()), Ok(())]);
                assert!(driver.check_entry_batch(&txs).is_ok());
                // These locks become PREEXISTING for a second batch, which native
                // correctly refuses. Admission above does not waive real hazards.
                assert!(
                    native
                        .try_lock_transaction_batch(
                            txs.iter()
                                .map(|tx| {
                                    Ok(tx
                                        .account_keys()
                                        .iter()
                                        .enumerate()
                                        .map(move |(index, key)| (key, tx.is_writable(index))))
                                })
                                .collect()
                        )
                        .iter()
                        .all(Result::is_err)
                );
            }
            drop(driver);
            drop(stakes);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn same_entry_duplicate_rejects_before_execution_with_one_or_many_handlers() {
        use solana_entry::entry::Entry;
        use solana_keypair::Keypair;
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        use solana_signer::Signer;
        use solana_transaction::Transaction;
        type ReplayResult = Result<Hash, Box<dyn std::error::Error + Send + Sync>>;

        for handlers in [1, 4] {
            for relaxed in [true, false] {
                for use_nonce in [false, true] {
                    let (mut driver, stakes, worker, dir) = stake_cache_test_driver();
                    // Valid low-power PoH permits different entry counts. The
                    // transaction lock feature is an explicit fixture input.
                    driver.hashes_per_tick_enabled = false;
                    if relaxed {
                        let mut epoch = driver.epoch.write().unwrap();
                        let epoch = Arc::get_mut(&mut epoch).unwrap();
                        Arc::make_mut(&mut epoch.feature_set)
                            .activate(&agave_feature_set::relax_intrabatch_account_locks::id(), 0);
                        epoch.svm_feature_set = epoch.feature_set.runtime_features();
                    }
                    assert_eq!(driver.relax_intrabatch_locks(), relaxed);
                    let payer = Keypair::new();
                    let other_payer = Keypair::new();
                    let nonce = Keypair::new();
                    let recipient = Pubkey::new_unique();
                    let other_recipient = Pubkey::new_unique();
                    let mut system =
                        AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
                    system.set_executable(true);
                    let balance = 50_000_000;
                    driver
                        .branch
                        .capitalization
                        .store(4 * balance, Ordering::Relaxed);
                    driver.prepare_slot(2, 1).unwrap();
                    driver
                        .apply_writes(
                            2,
                            vec![
                                (solana_system_program::id(), system),
                                (
                                    payer.pubkey(),
                                    AccountSharedData::new(
                                        balance,
                                        0,
                                        &solana_system_program::id(),
                                    ),
                                ),
                                (
                                    other_payer.pubkey(),
                                    AccountSharedData::new(
                                        balance,
                                        0,
                                        &solana_system_program::id(),
                                    ),
                                ),
                                (
                                    recipient,
                                    AccountSharedData::new(
                                        balance,
                                        0,
                                        &solana_system_program::id(),
                                    ),
                                ),
                                (
                                    other_recipient,
                                    AccountSharedData::new(
                                        balance,
                                        0,
                                        &solana_system_program::id(),
                                    ),
                                ),
                            ],
                            None,
                        )
                        .unwrap();
                    let pool = rayon::ThreadPoolBuilder::new()
                        .num_threads(1)
                        .build()
                        .unwrap();
                    driver
                        .finalize_slot(2, 1, Hash::new_unique(), &pool)
                        .unwrap();
                    driver.promote_scratch(2).unwrap();
                    driver.set_slot(2);
                    let anchor = driver.pin_current_bank().unwrap();
                    let metadata = |parent: &FrozenBank, entries: &[Entry]| {
                        let (data, _) = Shredder::new(parent.id.slot + 1, parent.id.slot, 0, 0)
                            .unwrap()
                            .entries_to_merkle_shreds_for_tests(
                                &payer,
                                entries,
                                true,
                                parent.id.block_id,
                                0,
                                0,
                                &ReedSolomonCache::default(),
                                &mut ProcessShredsStats::default(),
                            );
                        CompletedSlotVersion {
                            slot: parent.id.slot + 1,
                            parent_slot: parent.id.slot,
                            parent_block_id: parent.id.block_id,
                            version_tag: data[0].merkle_root().unwrap(),
                            block_id: data.last().unwrap().merkle_root().unwrap(),
                        }
                    };
                    let parent = if use_nonce {
                        let hash = *anchor.state.recent_blockhashes.front().unwrap();
                        let create = Transaction::new_signed_with_payer(
                            &solana_system_interface::instruction::create_nonce_account(
                                &payer.pubkey(),
                                &nonce.pubkey(),
                                &payer.pubkey(),
                                2_000_000,
                            ),
                            Some(&payer.pubkey()),
                            &[&payer, &nonce],
                            hash,
                        );
                        let entry = Entry::new(&hash, 1, vec![create]);
                        let tick = Entry::new(&entry.hash, 1, vec![]);
                        let entries = vec![entry, tick];
                        let meta = metadata(&anchor, &entries);
                        let mut harness =
                            crate::feed::ReplayHarness::new(&driver, handlers).unwrap();
                        driver
                            .with_frozen_parent(&anchor, meta, || -> ReplayResult {
                                Ok(harness
                                    .replay(meta.slot, meta.parent_slot, entries, &driver)?
                                    .computed_hash)
                            })
                            .unwrap()
                            .unwrap()
                            .bank
                            .unwrap()
                            .frozen_bank()
                    } else {
                        anchor.clone()
                    };
                    let parent_hash = *parent.state.recent_blockhashes.front().unwrap();
                    let transfer = solana_system_interface::instruction::transfer(
                        &payer.pubkey(),
                        &recipient,
                        1000,
                    );
                    let (instructions, transaction_hash) = if use_nonce {
                        let hash = *DurableNonce::from_blockhash(
                            anchor.state.recent_blockhashes.front().unwrap(),
                        )
                        .as_hash();
                        let account = parent
                            .accounts
                            .get(&nonce.pubkey())
                            .unwrap()
                            .unwrap()
                            .account;
                        assert!(
                            solana_nonce_account::verify_nonce_account(&account, &hash).is_some()
                        );
                        (
                            vec![
                                solana_system_interface::instruction::advance_nonce_account(
                                    &nonce.pubkey(),
                                    &payer.pubkey(),
                                ),
                                transfer,
                            ],
                            hash,
                        )
                    } else {
                        (vec![transfer], parent_hash)
                    };
                    let tx = Transaction::new_signed_with_payer(
                        &instructions,
                        Some(&payer.pubkey()),
                        &[&payer],
                        transaction_hash,
                    );
                    // This disjoint earlier entry must not race the invalid one
                    // into execution on a multi-handler dataflow schedule.
                    let leading = Transaction::new_signed_with_payer(
                        &[solana_system_interface::instruction::transfer(
                            &other_payer.pubkey(),
                            &other_recipient,
                            77,
                        )],
                        Some(&other_payer.pubkey()),
                        &[&other_payer],
                        parent_hash,
                    );
                    let leading = Entry::new(&parent_hash, 1, vec![leading]);
                    let duplicate = Entry::new(&leading.hash, 1, vec![tx.clone(), tx.clone()]);
                    let tick = Entry::new(&duplicate.hash, 1, vec![]);
                    let entries = vec![leading, duplicate, tick];
                    let meta = metadata(&parent, &entries);
                    let watched = [
                        payer.pubkey(),
                        other_payer.pubkey(),
                        recipient,
                        other_recipient,
                        nonce.pubkey(),
                    ];
                    let before: Vec<_> = watched
                        .iter()
                        .map(|key| parent.accounts.get(key).unwrap().map(|entry| entry.account))
                        .collect();
                    let checkpoint = driver.shutdown_checkpoint(2);
                    let mut harness = crate::feed::ReplayHarness::new(&driver, handlers).unwrap();
                    let rejected = driver.with_frozen_parent(&parent, meta, || -> ReplayResult {
                        let result = harness.replay(meta.slot, meta.parent_slot, entries, &driver);
                        assert_eq!(
                            result.as_ref().err().map(String::as_str),
                            Some(TransactionError::AlreadyProcessed.to_string().as_str()),
                            "handlers={handlers}, relaxed={relaxed}, nonce={use_nonce}"
                        );
                        for (key, before) in watched.iter().zip(&before) {
                            assert_eq!(
                                driver
                                    .active_view(key, meta.slot)
                                    .unwrap()
                                    .map(|entry| entry.account),
                                *before,
                                "no transaction write or nonce advance may occur before rejection"
                            );
                        }
                        let bankhash = lock_recover(&driver.branch.bankhash);
                        assert_eq!(bankhash.signature_count, 0);
                        assert_eq!(bankhash.fee_collector.deposit_and_burn(), (0, 0));
                        drop(bankhash);
                        Ok(result?.computed_hash)
                    });
                    assert_eq!(
                        rejected.err().unwrap().to_string(),
                        TransactionError::AlreadyProcessed.to_string()
                    );
                    assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
                    assert!(driver.active_scratch().is_none());
                    assert_eq!(driver.store.unsealed_slots(), 1); // Only canonical fixture slot 2.
                    assert!(
                        !driver
                            .status
                            .lock()
                            .unwrap()
                            .as_ref()
                            .unwrap()
                            .banks
                            .contains_key(&StatusBankId {
                                slot: meta.slot,
                                block_id: meta.block_id
                            })
                    );

                    // The set is entry-local: identical signed input is valid on
                    // two distinct sibling blocks with different PoH entries.
                    if relaxed {
                        let mut siblings = Vec::new();
                        for hashes in [1, 2] {
                            let entry = Entry::new(&parent_hash, hashes, vec![tx.clone()]);
                            let tick = Entry::new(&entry.hash, 1, vec![]);
                            let entries = vec![entry, tick];
                            let meta = metadata(&parent, &entries);
                            let mut harness =
                                crate::feed::ReplayHarness::new(&driver, handlers).unwrap();
                            let bank = driver
                                .with_frozen_parent(&parent, meta, || -> ReplayResult {
                                    Ok(harness
                                        .replay(meta.slot, meta.parent_slot, entries, &driver)?
                                        .computed_hash)
                                })
                                .unwrap()
                                .unwrap()
                                .bank
                                .unwrap();
                            assert_eq!(
                                bank.accounts
                                    .get(&payer.pubkey())
                                    .unwrap()
                                    .unwrap()
                                    .account
                                    .lamports(),
                                before[0].as_ref().unwrap().lamports()
                                    - 1000
                                    - LAMPORTS_PER_SIGNATURE
                            );
                            assert_eq!(
                                bank.accounts
                                    .get(&recipient)
                                    .unwrap()
                                    .unwrap()
                                    .account
                                    .lamports(),
                                before[2].as_ref().unwrap().lamports() + 1000
                            );
                            siblings.push(bank);
                        }
                        assert_ne!(siblings[0].id, siblings[1].id);
                        if !use_nonce {
                            let different = Transaction::new_signed_with_payer(
                                &[solana_system_interface::instruction::transfer(
                                    &payer.pubkey(),
                                    &recipient,
                                    2000,
                                )],
                                Some(&payer.pubkey()),
                                &[&payer],
                                parent_hash,
                            );
                            let entry = Entry::new(&parent_hash, 1, vec![tx.clone(), different]);
                            let tick = Entry::new(&entry.hash, 1, vec![]);
                            let entries = vec![entry, tick];
                            let meta = metadata(&parent, &entries);
                            let mut harness =
                                crate::feed::ReplayHarness::new(&driver, handlers).unwrap();
                            let bank = driver
                                .with_frozen_parent(&parent, meta, || -> ReplayResult {
                                    Ok(harness
                                        .replay(meta.slot, meta.parent_slot, entries, &driver)?
                                        .computed_hash)
                                })
                                .unwrap()
                                .unwrap()
                                .bank
                                .unwrap();
                            assert_eq!(
                                bank.accounts
                                    .get(&payer.pubkey())
                                    .unwrap()
                                    .unwrap()
                                    .account
                                    .lamports(),
                                before[0].as_ref().unwrap().lamports()
                                    - 3000
                                    - 2 * LAMPORTS_PER_SIGNATURE,
                                "SIMD-83 must still execute distinct messages sharing a payer"
                            );
                        }
                    }
                    drop(harness);
                    drop(parent);
                    drop(anchor);
                    drop(driver);
                    drop(stakes);
                    worker.join().unwrap();
                    std::fs::remove_dir_all(dir).unwrap();
                }
            }
        }
    }

    #[test]
    fn entry_batch_duplicate_key_is_full_message_hash_not_signature_or_status_slice() {
        use solana_keypair::Keypair;
        use solana_message::SimpleAddressLoader;
        use solana_message::v0::LoadedAddresses;
        use solana_signer::Signer;
        use solana_transaction::{
            Transaction, sanitized::MessageHash, versioned::VersionedTransaction,
        };
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let payer = Keypair::new();
        let transaction = Transaction::new_signed_with_payer(
            &[solana_system_interface::instruction::transfer(
                &payer.pubkey(),
                &Pubkey::new_unique(),
                1,
            )],
            Some(&payer.pubkey()),
            &[&payer],
            driver.last_blockhash().unwrap(),
        );
        let stage = |transaction, message_hash| {
            ReplayTransaction::try_create(
                VersionedTransaction::from(transaction),
                message_hash,
                None,
                SimpleAddressLoader::Enabled(LoadedAddresses::default()),
                &HashSet::new(),
                false,
            )
            .unwrap()
        };
        let mut other_signature = transaction.clone();
        other_signature.signatures[0] = solana_signature::Signature::from([7; 64]);
        let first = stage(transaction.clone(), MessageHash::Compute);
        let second = stage(other_signature, MessageHash::Compute);
        assert_eq!(first.message_hash(), second.message_hash());
        assert_eq!(
            driver.check_entry_batch(&[first, second]),
            Err(TransactionError::AlreadyProcessed)
        );

        // Supplied metadata hashes make the otherwise impractical truncated-key
        // collision explicit. Batch locking uses all 32 bytes, not cache slices.
        let first_hash = Hash::new_from_array([21; 32]);
        let mut second_hash = first_hash.to_bytes();
        second_hash[31] ^= 1;
        let first = stage(transaction.clone(), MessageHash::Precomputed(first_hash));
        let second = stage(
            transaction,
            MessageHash::Precomputed(Hash::new_from_array(second_hash)),
        );
        assert!(
            driver
                .check_entry_batch(std::slice::from_ref(&first))
                .is_ok()
        );
        assert!(
            driver
                .check_entry_batch(std::slice::from_ref(&first))
                .is_ok(),
            "no cross-entry reservation"
        );
        assert!(driver.check_entry_batch(&[first, second]).is_ok());
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    // Wide legacy fixture: `num_keys` static account keys (the payer signs,
    // the rest are read-only), no instructions. Sanitize-legal at any width —
    // the width itself is only judged at the lock stage, which is exactly
    // what check_entry_batch now owns.
    fn wide_legacy_transaction(
        payer: &solana_keypair::Keypair,
        num_keys: usize,
        recent_blockhash: Hash,
    ) -> solana_transaction::Transaction {
        use solana_message::{Message, MessageHeader};
        use solana_signer::Signer;
        let mut account_keys = Vec::with_capacity(num_keys);
        account_keys.push(payer.pubkey());
        account_keys.extend((1..num_keys).map(|_| Pubkey::new_unique()));
        let message = Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: num_keys as u8 - 1,
            },
            account_keys,
            recent_blockhash,
            instructions: vec![],
        };
        solana_transaction::Transaction::new(&[payer], message, recent_blockhash)
    }

    #[test]
    fn entry_batch_lock_limit_boundary_is_default_64() {
        use solana_keypair::Keypair;
        use solana_message::SimpleAddressLoader;
        use solana_message::v0::LoadedAddresses;
        use solana_transaction::{sanitized::MessageHash, versioned::VersionedTransaction};
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        assert_eq!(driver.tx_account_lock_limit(), 64);
        let payer = Keypair::new();
        let blockhash = driver.last_blockhash().unwrap();
        let stage = |num_keys| {
            ReplayTransaction::try_create(
                VersionedTransaction::from(wide_legacy_transaction(&payer, num_keys, blockhash)),
                MessageHash::Compute,
                None,
                SimpleAddressLoader::Enabled(LoadedAddresses::default()),
                &HashSet::new(),
                false,
            )
            .unwrap()
        };
        assert!(driver.check_entry_batch(&[stage(64)]).is_ok());
        assert_eq!(
            driver.check_entry_batch(&[stage(65)]),
            Err(TransactionError::TooManyAccountLocks)
        );
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn entry_batch_duplicate_static_key_is_account_loaded_twice() {
        use solana_keypair::Keypair;
        use solana_message::SimpleAddressLoader;
        use solana_message::v0::LoadedAddresses;
        use solana_message::{Message, MessageHeader};
        use solana_signer::Signer;
        use solana_transaction::{
            Transaction, sanitized::MessageHash, versioned::VersionedTransaction,
        };
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let payer = Keypair::new();
        // The payer is named twice (indices 0 and 2): sanitize-legal, but the
        // pinned validate_account_locks must reject AccountLoadedTwice well
        // under the 64-key limit.
        let account_keys = vec![payer.pubkey(), Pubkey::new_unique(), payer.pubkey()];
        let message = Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 2,
            },
            account_keys,
            recent_blockhash: driver.last_blockhash().unwrap(),
            instructions: vec![],
        };
        let transaction = Transaction::new(&[&payer], message, driver.last_blockhash().unwrap());
        let tx = ReplayTransaction::try_create(
            VersionedTransaction::from(transaction),
            MessageHash::Compute,
            None,
            SimpleAddressLoader::Enabled(LoadedAddresses::default()),
            &HashSet::new(),
            false,
        )
        .unwrap();
        assert_eq!(
            driver.check_entry_batch(&[tx]),
            Err(TransactionError::AccountLoadedTwice)
        );
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn entry_batch_lock_error_precedes_later_duplicate_message_hash() {
        use solana_keypair::Keypair;
        use solana_message::SimpleAddressLoader;
        use solana_message::v0::LoadedAddresses;
        use solana_transaction::{sanitized::MessageHash, versioned::VersionedTransaction};
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let payer = Keypair::new();
        let blockhash = driver.last_blockhash().unwrap();
        let stage = |transaction: solana_transaction::Transaction| {
            ReplayTransaction::try_create(
                VersionedTransaction::from(transaction),
                MessageHash::Compute,
                None,
                SimpleAddressLoader::Enabled(LoadedAddresses::default()),
                &HashSet::new(),
                false,
            )
            .unwrap()
        };
        // 65-key A and a re-signed copy of A (same message hash). The pinned
        // per-index pass hits index 0's TooManyAccountLocks before index 1's
        // duplicate hash; a hash-first pre-pass would return AlreadyProcessed.
        let original = wide_legacy_transaction(&payer, 65, blockhash);
        let mut resigned = original.clone();
        resigned.signatures[0] = solana_signature::Signature::from([9; 64]);
        let first = stage(original);
        let second = stage(resigned);
        assert_eq!(first.message_hash(), second.message_hash());
        assert_eq!(
            driver.check_entry_batch(&[first, second]),
            Err(TransactionError::TooManyAccountLocks)
        );
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn tx_account_lock_limit_follows_increase_tx_account_lock_limit_feature() {
        use solana_keypair::Keypair;
        use solana_message::SimpleAddressLoader;
        use solana_message::v0::LoadedAddresses;
        use solana_transaction::{sanitized::MessageHash, versioned::VersionedTransaction};
        // Store-seeded feature account (the real activation path consumed at
        // driver construction): the limit lifts to MAX_TX_ACCOUNT_LOCKS, so 65
        // keys pass and 129 fail at the raised boundary.
        let (driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
            EpochSchedule::default(),
            0,
            &[agave_feature_set::increase_tx_account_lock_limit::id()],
        );
        assert_eq!(driver.tx_account_lock_limit(), 128);
        let payer = Keypair::new();
        let blockhash = driver.last_blockhash().unwrap();
        let stage = |num_keys| {
            ReplayTransaction::try_create(
                VersionedTransaction::from(wide_legacy_transaction(&payer, num_keys, blockhash)),
                MessageHash::Compute,
                None,
                SimpleAddressLoader::Enabled(LoadedAddresses::default()),
                &HashSet::new(),
                false,
            )
            .unwrap()
        };
        assert!(driver.check_entry_batch(&[stage(65)]).is_ok());
        assert!(driver.check_entry_batch(&[stage(128)]).is_ok());
        assert_eq!(
            driver.check_entry_batch(&[stage(129)]),
            Err(TransactionError::TooManyAccountLocks)
        );
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();

        // Without the feature (also mirroring the epoch-context activation
        // path used elsewhere): 64, never 128.
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        assert_eq!(driver.tx_account_lock_limit(), 64);
        {
            let mut epoch = driver.epoch.write().unwrap();
            let epoch = Arc::get_mut(&mut epoch).unwrap();
            Arc::make_mut(&mut epoch.feature_set)
                .activate(&agave_feature_set::increase_tx_account_lock_limit::id(), 0);
        }
        assert_eq!(driver.tx_account_lock_limit(), 128);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn entry_batch_v0_static_dynamic_duplicate_key_is_account_loaded_twice() {
        use solana_keypair::Keypair;
        use solana_message::MessageHeader;
        use solana_message::v0::{self, LoadedAddresses};
        use solana_message::{SimpleAddressLoader, VersionedMessage};
        use solana_signer::Signer;
        use solana_transaction::sanitized::MessageHash;
        use solana_transaction::versioned::VersionedTransaction;
        // Post-ALT duplicate: the payer appears as a static key AND as a
        // loader-resolved dynamic key. Sanitize does not reject static/dynamic
        // overlap — the pinned validate_account_locks sees the combined
        // AccountKeys and rejects AccountLoadedTwice.
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let payer = Keypair::new();
        let message = v0::Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 1,
            },
            account_keys: vec![payer.pubkey(), Pubkey::new_unique()],
            recent_blockhash: driver.last_blockhash().unwrap(),
            instructions: vec![],
            address_table_lookups: vec![],
        };
        // Signatures are verified after admission; the lock check runs first,
        // so a real signature over the static message is enough here.
        let versioned =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        let tx = ReplayTransaction::try_create(
            versioned,
            MessageHash::Compute,
            None,
            SimpleAddressLoader::Enabled(LoadedAddresses {
                writable: vec![payer.pubkey()],
                readonly: vec![],
            }),
            &HashSet::new(),
            false,
        )
        .unwrap();
        assert_eq!(
            driver.check_entry_batch(&[tx]),
            Err(TransactionError::AccountLoadedTwice)
        );
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_historical_parent_survives_untouched_cache_mutations_and_multiple_flushes() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let voter = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let untouched = Pubkey::new_unique();
        let inherited = Pubkey::new_unique();
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(
                2,
                vec![
                    (voter, retained_test_vote(voter)),
                    (other, retained_test_vote(other)),
                    (untouched, test_stake_account(voter)),
                ],
                None,
            )
            .unwrap();
        let hash = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        let metadata = driver.completed_metadata();
        driver.note_canonical_block(metadata, hash);
        let anchor = driver.retained_canonical_parent().unwrap().unwrap();
        let budget_before = driver.store.retained_bytes();
        let budget = driver
            .store
            .reserve_retained_bytes(crate::overlay::MAX_RETAINED_BYTES - budget_before - 1500)
            .unwrap();
        let exhausted = driver.store.retained_bytes();
        assert!(matches!(
            cache.try_check_and_store(&untouched, &test_stake_account(other), None, false),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        assert_eq!(
            driver.store.retained_bytes(),
            exhausted,
            "partial historical reservations must roll back"
        );
        assert_eq!(
            cache.stake_account(&untouched),
            Some(test_stake_account(voter))
        );
        drop(budget);
        assert_eq!(driver.store.retained_bytes(), budget_before);
        let a_meta = CompletedSlotVersion {
            slot: 4,
            parent_slot: 2,
            parent_block_id: metadata.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let a = driver
            .with_retained_parent(&anchor, a_meta, || -> Result<(), OverlayError> {
                driver.prepare_slot(4, 2)?;
                driver.apply_writes(4, vec![(inherited, test_stake_account(other))], None)?;
                driver.finalize_slot(4, 2, Hash::new_unique(), &pool)?;
                Ok(())
            })
            .unwrap()
            .unwrap()
            .bank
            .unwrap();
        let child_meta = CompletedSlotVersion {
            slot: 6,
            parent_slot: 4,
            parent_block_id: a_meta.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let child_hash = Hash::new_unique();
        let execute_child = || {
            driver
                .with_retained_parent(&a, child_meta, || -> Result<_, OverlayError> {
                    assert_eq!(
                        cache.stake_account(&untouched),
                        Some(test_stake_account(voter))
                    );
                    assert_eq!(
                        cache.delegated_stakes(),
                        HashMap::from([(voter, 42), (other, 42)])
                    );
                    driver.prepare_slot(6, 4)?;
                    driver.apply_writes(6, vec![(untouched, test_stake_account(other))], None)?;
                    let hash = driver.finalize_slot(6, 4, child_hash, &pool)?;
                    Ok((
                        hash,
                        cache.vote_accounts(),
                        cache.stake_accounts(),
                        cache.delegated_stakes(),
                    ))
                })
                .unwrap()
                .unwrap()
        };
        let straight_line = execute_child();
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();
        driver.store.drain_for_fatal_evidence().unwrap();
        for (slot, parent) in [(3, 2), (5, 3)] {
            driver.prepare_slot(slot, parent).unwrap();
            if slot == 3 {
                driver
                    .apply_writes(slot, vec![(untouched, test_stake_account(other))], None)
                    .unwrap();
            } else {
                // Successful cache updates include a removal before the final
                // unrelated-owner image. Promotion cannot reconstruct this.
                let system = AccountSharedData::new(1, 0, &solana_system_program::id());
                driver
                    .commit_group(
                        slot,
                        vec![EntryExec {
                            oracle_votes: Vec::new(),
                            status_bank: None,
                            status_updates: Vec::new(),
                            writes: vec![(untouched, system.clone()), (voter, system.clone())],
                            initial_states: [untouched, voter]
                                .into_iter()
                                .map(|key| {
                                    (
                                        key,
                                        driver
                                            .active_view(&key, slot)
                                            .unwrap()
                                            .map(|entry| entry.account),
                                    )
                                })
                                .collect(),
                            signature_count: 0,
                            fee: FeeDetails::new(0, 0),
                            successful_tx_indices: vec![0, 1],
                            program_updates: Vec::new(),
                            stake_cache_updates: vec![
                                (
                                    untouched,
                                    AccountSharedData::new(0, 0, &solana_sdk_ids::stake::id()),
                                ),
                                (untouched, system.clone()),
                                (
                                    voter,
                                    AccountSharedData::new(0, 0, &solana_vote_program::id()),
                                ),
                                (voter, system),
                            ],
                            check_ns: 0,
                            svm_ns: 0,
                            load_ns: 0,
                            load_count: 0,
                            collect_ns: 0,
                        }],
                    )
                    .unwrap();
            }
            driver
                .finalize_slot(slot, parent, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
            driver.set_applied_root(slot);
            driver.seal_slot(slot).unwrap();
            driver.store.drain_for_fatal_evidence().unwrap();
        }
        assert!(!a.accounts.anchor.is_current());
        assert!(cache.stake_account(&untouched).is_none());
        assert!(!cache.vote_accounts().contains_key(&voter));
        let mut forks = crate::observer::ObserverForks::new();
        forks.set_canonical(anchor.clone());
        let current = driver.completed_metadata();
        driver.note_canonical_block(current, driver.chain_head().1);
        let current_bank = driver.retained_canonical_parent().unwrap().unwrap();
        assert!(forks.admit_validated(current, &driver.store).unwrap());
        assert!(forks.mark_frozen(current_bank.clone()));
        forks
            .advance_canonical(current_bank.clone(), &driver.store)
            .unwrap();
        let current_child = CompletedSlotVersion {
            slot: 7,
            parent_slot: 5,
            parent_block_id: current.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        assert!(Arc::ptr_eq(
            &forks.exact_parent(&current_child).unwrap().unwrap(),
            &current_bank
        ));
        drop(current_bank);
        assert!(Arc::ptr_eq(
            &forks.exact_parent(&a_meta).unwrap().unwrap(),
            &anchor
        ));
        let before = driver.shutdown_checkpoint(5);
        let usage = driver.store.retained_bytes();
        let historical = execute_child();
        assert_eq!(historical.outcome, straight_line.outcome);
        for key in [
            voter,
            other,
            untouched,
            inherited,
            sysvar::clock::id(),
            sysvar::epoch_rewards::id(),
        ] {
            let account = |bank: &RetainedExecution| {
                bank.accounts
                    .get(&key)
                    .unwrap()
                    .map(|entry| (entry.slot, entry.account))
            };
            assert_eq!(
                account(historical.bank.as_ref().unwrap()),
                account(straight_line.bank.as_ref().unwrap())
            );
        }
        drop(historical);
        assert_eq!(driver.store.retained_bytes(), usage);
        let after = driver.shutdown_checkpoint(5);
        assert_eq!(before.lt_hash, after.lt_hash);
        assert_eq!(before.sections, after.sections);
        assert_eq!(before.bank_hashes, after.bank_hashes);
        assert!(cache.stake_account(&untouched).is_none());
        drop(straight_line);
        drop(forks);
        drop(a);
        drop(anchor);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn canonical_advancement_preserves_pending_metadata_and_retained_descendants() {
        use solana_keypair::Keypair;
        use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
        for late_prior in [true, false] {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            let window = bm_shred::ShredWindow::open(
                dir.join("pending-metadata"),
                bm_shred::WindowConfig {
                    ram_slots: 64,
                    ram_bytes: 1 << 20,
                },
                1,
            )
            .unwrap();
            let mut forks = crate::observer::ObserverForks::new();
            let canonical = |slot, forks: &mut crate::observer::ObserverForks, pending| {
                let parent = driver.current_bank_id();
                let entries = solana_entry::entry::create_ticks(
                    slot - parent.slot,
                    1,
                    driver.last_blockhash().unwrap(),
                );
                let (data, _) = Shredder::new(slot, parent.slot, 0, 0)
                    .unwrap()
                    .entries_to_merkle_shreds_for_tests(
                        &Keypair::new_from_array([91; 32]),
                        &entries,
                        true,
                        parent.block_id,
                        0,
                        0,
                        &ReedSolomonCache::default(),
                        &mut ProcessShredsStats::default(),
                    );
                let tag = data[0].merkle_root().unwrap();
                if pending {
                    forks
                        .note_completion(slot, parent.slot, tag, &driver.store)
                        .unwrap();
                    assert!(window.peek_slot_version(slot, tag).unwrap().is_none());
                }
                for shred in data {
                    window.insert_payload(shred.payload()).unwrap();
                }
                let (metadata, expected) = window.peek_slot_version(slot, tag).unwrap().unwrap();
                let (taken_parent, entries) = window.take_slot(slot).unwrap().unwrap();
                assert_eq!(taken_parent, metadata.parent_slot);
                assert_eq!(entries, expected);
                driver.begin_bank(metadata).unwrap();
                let mut harness = crate::feed::ReplayHarness::new(&driver, 1).unwrap();
                let hash = harness
                    .replay(slot, taken_parent, entries, &driver)
                    .unwrap()
                    .computed_hash;
                driver.promote_scratch(slot).unwrap();
                driver.set_slot(slot);
                driver.note_canonical_block(metadata, hash);
                driver.retained_canonical_parent().unwrap().unwrap()
            };
            let a = canonical(2, &mut forks, false);
            forks.advance_canonical(a.clone(), &driver.store).unwrap();
            if late_prior {
                // Production Complete(stale-but-unrooted) admission after the
                // canonical take: the payload is gone, so no peek hydrates it.
                forks
                    .note_completion(2, 1, a.metadata.version_tag, &driver.store)
                    .unwrap();
                assert!(
                    window
                        .peek_slot_version(2, a.metadata.version_tag)
                        .unwrap()
                        .is_none()
                );
                assert_eq!(
                    forks.next_pending(&mut 1),
                    Some((2, a.metadata.version_tag, None))
                );
            }
            let sibling_tag = Hash::new_unique();
            forks
                .note_completion(3, 2, sibling_tag, &driver.store)
                .unwrap();
            let descendant = |parent: &RetainedExecution, slot| {
                let metadata = CompletedSlotVersion {
                    slot,
                    parent_slot: parent.metadata.slot,
                    parent_block_id: parent.metadata.block_id,
                    block_id: Hash::new_unique(),
                    version_tag: Hash::new_unique(),
                };
                let entries = solana_entry::entry::create_ticks(
                    slot - metadata.parent_slot,
                    1,
                    *parent.state.recent_blockhashes.front().unwrap(),
                );
                let mut harness = crate::feed::ReplayHarness::new(&driver, 1).unwrap();
                driver
                    .with_frozen_parent(parent, metadata, || -> Result<(), OverlayError> {
                        harness
                            .replay(slot, metadata.parent_slot, entries, &driver)
                            .unwrap();
                        Ok(())
                    })
                    .unwrap()
                    .unwrap()
                    .bank
                    .unwrap()
            };
            let c = descendant(&a, 4);
            forks.admit_validated(c.metadata, &driver.store).unwrap();
            forks.mark_frozen(c.clone());
            let d = descendant(&c, 6);
            forks.admit_validated(d.metadata, &driver.store).unwrap();
            forks.mark_frozen(d.clone());
            let b = canonical(3, &mut forks, !late_prior);
            forks.advance_canonical(b.clone(), &driver.store).unwrap();
            assert_eq!(
                forks.frozen_hashes_at(2),
                vec![(a.metadata.version_tag, a.hash)]
            );
            assert!(Arc::ptr_eq(
                &forks.exact_parent(&c.metadata).unwrap().unwrap(),
                &a
            ));
            assert!(Arc::ptr_eq(
                &forks.exact_parent(&d.metadata).unwrap().unwrap(),
                &c
            ));
            assert!(
                forks.known_candidate(3, sibling_tag),
                "different version must survive canonical cleanup"
            );
            assert!(
                !forks.known_candidate(3, b.metadata.version_tag),
                "canonical identity must not remain duplicated"
            );
            assert_eq!(forks.bank_count(), 5); // A, C, D, pending sibling, canonical B.
            // Repeat the missed late peek on the next canonical parent.
            forks
                .note_completion(3, 2, b.metadata.version_tag, &driver.store)
                .unwrap();
            let e = canonical(5, &mut forks, true);
            forks.advance_canonical(e.clone(), &driver.store).unwrap();
            let next = CompletedSlotVersion {
                slot: 7,
                parent_slot: 6,
                parent_block_id: d.metadata.block_id,
                block_id: Hash::new_unique(),
                version_tag: Hash::new_unique(),
            };
            assert!(Arc::ptr_eq(
                &forks.exact_parent(&next).unwrap().unwrap(),
                &d
            ));
            let continued = descendant(&forks.exact_parent(&next).unwrap().unwrap(), 7);
            assert_eq!(continued.metadata.parent_block_id, d.metadata.block_id);
            assert_eq!(
                driver.current_slot(),
                5,
                "retained continuation must restore the canonical workspace"
            );
            drop(continued);
            assert_eq!(
                forks.frozen_hashes_at(3),
                vec![(b.metadata.version_tag, b.hash)]
            );
            assert_eq!(forks.bank_count(), 6);
            assert_eq!(forks.pending_children_of(2), vec![(3, sibling_tag)]);
            let c_weak = Arc::downgrade(&c);
            let d_weak = Arc::downgrade(&d);
            let d_accounts = Arc::downgrade(&d.accounts);
            drop(c);
            drop(d);
            assert!(c_weak.upgrade().is_some() && d_weak.upgrade().is_some());
            if late_prior {
                forks.set_protected_tips(vec![6, 3, 5]);
                for offset in 0..crate::observer::MAX_OBSERVER_BANKS + 8 {
                    forks
                        .note_completion(100 + offset as Slot, 1, Hash::new_unique(), &driver.store)
                        .unwrap();
                }
                assert_eq!(forks.bank_count(), crate::observer::MAX_OBSERVER_BANKS);
                assert!(forks.dead_len() <= crate::observer::MAX_OBSERVER_BANKS);
                assert!(forks.evictions() > 0);
                assert!(Arc::ptr_eq(
                    &forks.exact_parent(&next).unwrap().unwrap(),
                    &d_weak.upgrade().unwrap()
                ));
                assert!(forks.known_candidate(3, sibling_tag));
            }
            drop(forks);
            assert!(c_weak.upgrade().is_none() && d_weak.upgrade().is_none());
            assert!(
                d_accounts.upgrade().is_none(),
                "registry teardown must release retained ancestry handles"
            );
            drop(a);
            drop(b);
            drop(e);
            drop(window);
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn canonical_advancement_still_rejects_real_metadata_parent_and_hash_conflicts() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let mut banks = Vec::new();
        let mut wrong_hashes = Vec::new();
        for slot in [2, 3] {
            driver.prepare_slot(slot, slot - 1).unwrap();
            let hash = driver
                .finalize_slot(slot, slot - 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
            let metadata = driver.completed_metadata();
            driver.note_canonical_block(metadata, hash);
            banks.push(driver.retained_canonical_parent().unwrap().unwrap());
            // Inject a contradictory frozen hash into the registry, without
            // mutating the driver's real executed bank or its account store.
            let mut bank = driver.pin_current_bank().unwrap();
            Arc::get_mut(&mut bank).unwrap().hash = Hash::new_unique();
            wrong_hashes.push(Arc::new(RetainedExecution { metadata, bank }));
        }
        for target in 0..2 {
            for conflict in 0..6 {
                let mut forks = crate::observer::ObserverForks::new();
                forks.set_canonical(banks[0].clone());
                let metadata = banks[target].metadata;
                let mut changed = metadata;
                match conflict {
                    0 => forks
                        .note_completion(
                            metadata.slot,
                            metadata.parent_slot - 1,
                            metadata.version_tag,
                            &driver.store,
                        )
                        .unwrap(),
                    1..=3 => {
                        match conflict {
                            1 => changed.block_id = Hash::new_unique(),
                            2 => changed.parent_block_id = Hash::new_unique(),
                            3 => changed.parent_slot -= 1,
                            _ => unreachable!(),
                        }
                        assert!(forks.admit_validated(changed, &driver.store).unwrap());
                    }
                    4 => {
                        assert!(forks.admit_validated(metadata, &driver.store).unwrap());
                        assert!(forks.mark_frozen(wrong_hashes[target].clone()));
                    }
                    5 => forks
                        .note_completion(
                            metadata.slot,
                            metadata.parent_slot,
                            metadata.version_tag,
                            &driver.store,
                        )
                        .unwrap(),
                    _ => unreachable!(),
                }
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if conflict == 5 {
                        forks
                            .note_completion(
                                metadata.slot,
                                metadata.parent_slot - 1,
                                metadata.version_tag,
                                &driver.store,
                            )
                            .unwrap();
                    } else {
                        forks
                            .advance_canonical(banks[1].clone(), &driver.store)
                            .unwrap();
                    }
                }));
                assert!(
                    result.is_err(),
                    "accepted conflict {conflict} for prior/new bank {target}"
                );
                assert!(Arc::ptr_eq(forks.canonical.as_ref().unwrap(), &banks[0]));
            }
        }
        drop(wrong_hashes);
        drop(banks);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn inflation_collectors_account_for_burns_hashes_and_active_reward_restore() {
        use solana_vote_program::vote_state::{
            BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteInitV2,
            VoteStateVersions,
        };
        struct Source {
            inner: TestEpochSource,
            vote: (Pubkey, AccountSharedData),
        }
        impl EpochSource for Source {
            fn epoch_stakes(&self, epoch: Epoch) -> Option<EpochStakes> {
                self.inner.epoch_stakes(epoch)
            }
            fn epoch_vote_accounts(
                &self,
                epoch: Epoch,
            ) -> Option<HashMap<Pubkey, AccountSharedData>> {
                Some(if epoch >= 2 {
                    HashMap::from([self.vote.clone()])
                } else {
                    HashMap::new()
                })
            }
            fn prepare_epoch(
                &self,
                epoch: Epoch,
                votes: &HashMap<Pubkey, (u64, AccountSharedData)>,
            ) -> Result<(EpochStakes, Arc<EpochStakeContext>), String> {
                self.inner.prepare_epoch(epoch, votes)
            }
            fn publish_epoch(
                &self,
                epoch: Epoch,
                votes: HashMap<Pubkey, (u64, AccountSharedData)>,
            ) -> Result<(), String> {
                self.inner.publish_epoch(epoch, votes)
            }
            fn checkpoint_blob(&self) -> Vec<u8> {
                Vec::new()
            }
            fn extend_sigverify(&self, _: Epoch) {}
        }
        // Pinned calculation::tests::test_invalid_inflation_rewards_collector_burns_sysvar_rewards:
        // 100% commission at an invalid collector
        // consumes all distributed sysvar rewards but mints no capitalization.
        // Also exercise own vote, new/system, reserved, and incinerator targets.
        for kind in 0..6 {
            let (mut driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
                EpochSchedule::default(),
                0,
                &[
                    agave_feature_set::custom_commission_collector::id(),
                    agave_feature_set::commission_rate_in_basis_points::id(),
                    agave_feature_set::relax_post_exec_min_balance_check::id(),
                ],
            );
            assert!(
                driver
                    .epoch_ctx()
                    .feature_set
                    .is_active(&agave_feature_set::custom_commission_collector::id()),
                "active snapshot initialization must be supported"
            );
            let voter = Pubkey::new_unique();
            let collector = match kind {
                0 => voter,
                4 => solana_sdk_ids::native_loader::id(),
                5 => incinerator::id(),
                _ => Pubkey::new_unique(),
            };
            let mut state = VoteStateV4::new(
                &VoteInitV2 {
                    node_pubkey: voter,
                    authorized_voter: voter,
                    authorized_withdrawer: voter,
                    authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                    authorized_voter_bls_proof_of_possession: [0;
                        BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
                    inflation_rewards_commission_bps: 10_000,
                    block_revenue_commission_bps: 10_000,
                },
                &voter,
                &voter,
                &Clock::default(),
            );
            state.epoch_credits = vec![(0, 100, 0)];
            state.inflation_rewards_collector = collector;
            let mut vote = AccountSharedData::new(
                100_000_000,
                VoteStateV4::size_of(),
                &solana_vote_program::id(),
            );
            VoteStateV4::serialize(&VoteStateVersions::new_v4(state), vote.data_as_mut_slice())
                .unwrap();
            let catalog = driver.epoch_stake_catalog();
            driver.set_epoch_source(Arc::new(Source {
                inner: TestEpochSource {
                    catalog,
                    vote_pubkey: voter,
                    published: AtomicBool::new(false),
                },
                vote: (voter, vote.clone()),
            }));
            driver
                .branch
                .capitalization
                .store(1_000_000_000_000_000, Ordering::Relaxed);
            let stake_key = Pubkey::new_unique();
            let mut stake = test_stake_account(voter);
            stake.set_lamports(10_000_000);
            let mut writes = vec![(voter, vote), (stake_key, stake)];
            if kind == 1 || kind == 3 {
                writes.push((
                    collector,
                    AccountSharedData::new(
                        1_000_000,
                        0,
                        &if kind == 3 {
                            solana_sdk_ids::vote::id()
                        } else {
                            solana_sdk_ids::system_program::id()
                        },
                    ),
                ));
            }
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .unwrap();
            driver.prepare_slot(2, 1).unwrap();
            driver.apply_writes(2, writes, None).unwrap();
            let hash = driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            driver.note_canonical_block(driver.completed_metadata(), hash);
            let anchor = driver.retained_canonical_parent().unwrap().unwrap();
            let before = driver.shutdown_checkpoint(2);
            let collector_before = anchor.accounts.get(&collector).unwrap().map(|a| a.account);
            let capital_before = driver.capitalization();
            let metadata = CompletedSlotVersion {
                slot: 32,
                parent_slot: 2,
                parent_block_id: anchor.id.block_id,
                block_id: Hash::new_unique(),
                version_tag: Hash::new_unique(),
            };
            let blockhash = Hash::new_unique();
            let boundary = driver
                .with_retained_parent(&anchor, metadata, || -> Result<_, OverlayError> {
                    driver.prepare_slot(32, 2)?;
                    let epoch: EpochRewards = bincode::deserialize(
                        driver
                            .active_view(&sysvar::epoch_rewards::id(), 32)?
                            .unwrap()
                            .account
                            .data(),
                    )
                    .unwrap();
                    assert!(epoch.total_rewards > driver.epoch_ctx().rent.minimum_balance(0));
                    assert_eq!(epoch.distributed_rewards, epoch.total_rewards);
                    let minted = if kind == 3 || kind == 4 {
                        0
                    } else {
                        epoch.total_rewards
                    };
                    let sysvar_rent = driver
                        .epoch_ctx()
                        .rent
                        .minimum_balance(solana_epoch_rewards::SIZE);
                    assert_eq!(
                        driver.capitalization(),
                        capital_before + minted + sysvar_rent
                    );
                    let balance = driver
                        .active_view(&collector, 32)?
                        .map(|a| a.account.lamports())
                        .unwrap_or(0);
                    assert_eq!(
                        balance,
                        collector_before.as_ref().map(|a| a.lamports()).unwrap_or(0) + minted
                    );
                    let hash = driver.finalize_slot(32, 2, blockhash, &pool)?;
                    assert_eq!(
                        driver.capitalization(),
                        capital_before + if kind == 5 { 0 } else { minted } + sysvar_rent
                    );
                    Ok((hash, epoch))
                })
                .unwrap()
                .unwrap();
            let boundary_bank = boundary.bank.unwrap();
            assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
            assert_eq!(driver.shutdown_checkpoint(2).lt_hash, before.lt_hash);
            assert_eq!(
                driver.store.get(&collector).unwrap().map(|a| a.account),
                collector_before
            );
            // Same production boundary on the canonical workspace must hash
            // identically. Restoring the active plan must not pay commissions twice.
            driver.begin_bank(metadata).unwrap();
            assert!(driver.advance_epoch(32).unwrap());
            driver.prepare_slot(32, 2).unwrap();
            assert_eq!(
                driver.finalize_slot(32, 2, blockhash, &pool).unwrap(),
                boundary.outcome.0
            );
            driver.promote_scratch(32).unwrap();
            driver.set_slot(32);
            driver.note_canonical_block(metadata, boundary.outcome.0);
            let before_restore = driver.shutdown_checkpoint(32);
            driver.restore_partitioned_rewards_if_active().unwrap();
            assert_eq!(
                driver.shutdown_checkpoint(32).sections,
                before_restore.sections
            );
            assert_eq!(
                driver.shutdown_checkpoint(32).lt_hash,
                before_restore.lt_hash
            );
            let rewards::RewardStatus::Active(restored) =
                driver.branch.reward_status.lock().unwrap().clone()
            else {
                panic!("active reward plan missing")
            };
            assert_eq!(
                restored.distributed_rewards,
                boundary.outcome.1.total_rewards
            );
            assert_eq!(restored.all_stake_rewards.len(), 1);
            assert!(restored.all_stake_rewards[0].commission_bps.is_none());
            assert_eq!(restored.all_stake_rewards[0].stake_reward, 0);
            driver.prepare_slot(33, 32).unwrap();
            let epoch: EpochRewards = bincode::deserialize(
                driver
                    .active_view(&sysvar::epoch_rewards::id(), 33)
                    .unwrap()
                    .unwrap()
                    .account
                    .data(),
            )
            .unwrap();
            assert!(!epoch.active);
            assert_eq!(epoch.distributed_rewards, boundary.outcome.1.total_rewards);
            drop(restored);
            drop(boundary_bank);
            drop(anchor);
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn retained_competing_epoch_contexts_rewards_and_environments_are_isolated() {
        let (mut driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let voter = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let stake = Pubkey::new_unique();
        let source = Arc::new(TestEpochSource {
            catalog: driver.epoch_stake_catalog(),
            vote_pubkey: voter,
            published: AtomicBool::new(false),
        });
        driver.set_epoch_source(source.clone());
        driver
            .branch
            .capitalization
            .store(1_000_000_000_000_000, Ordering::Relaxed);
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(
                2,
                vec![
                    (voter, retained_test_vote(voter)),
                    (other, retained_test_vote(other)),
                    (stake, test_stake_account(voter)),
                ],
                None,
            )
            .unwrap();
        let hash = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        let metadata = driver.completed_metadata();
        driver.note_canonical_block(metadata, hash);
        let anchor = driver.retained_canonical_parent().unwrap().unwrap();
        let child_meta = |parent: &RetainedExecution, slot| CompletedSlotVersion {
            slot,
            parent_slot: parent.metadata.slot,
            parent_block_id: parent.metadata.block_id,
            block_id: Hash::new_unique(),
            version_tag: Hash::new_unique(),
        };
        let gate = agave_feature_set::enable_get_epoch_stake_syscall::id();
        let rent_gate = agave_feature_set::set_lamports_per_byte_to_6333::id();
        let pending = AccountSharedData::new(
            1_000_000,
            solana_feature_gate_interface::state::Feature::size_of(),
            &solana_sdk_ids::feature::id(),
        );
        let freeze =
            |parent: &RetainedExecution, metadata: CompletedSlotVersion, writes: Vec<_>| {
                driver
                    .with_retained_parent(parent, metadata, || -> Result<(), OverlayError> {
                        driver.prepare_slot(metadata.slot, metadata.parent_slot)?;
                        driver.apply_writes(metadata.slot, writes, None)?;
                        driver.finalize_slot(
                            metadata.slot,
                            metadata.parent_slot,
                            Hash::new_unique(),
                            &pool,
                        )?;
                        Ok(())
                    })
                    .unwrap()
                    .unwrap()
                    .bank
                    .unwrap()
            };
        let a15 = freeze(
            &anchor,
            child_meta(&anchor, 15),
            vec![
                (gate, pending.clone()),
                (rent_gate, pending.clone()),
                (
                    agave_feature_set::custom_commission_collector::id(),
                    pending.clone(),
                ),
                (agave_feature_set::reduce_slot_time_to_350ms::id(), pending),
            ],
        );
        let b15 = freeze(
            &anchor,
            child_meta(&anchor, 15),
            vec![
                (stake, test_stake_account(other)),
                (Pubkey::new_unique(), test_stake_account(other)),
            ],
        );
        let a31 = freeze(&a15, child_meta(&a15, 31), vec![]);
        let b31 = freeze(&b15, child_meta(&b15, 31), vec![]);
        assert_ne!(
            **a31.state.upcoming_environment.1.as_ref().unwrap(),
            **b31.state.upcoming_environment.1.as_ref().unwrap(),
            "next-epoch deployment environments must use branch feature accounts"
        );
        let before = driver.shutdown_checkpoint(2);
        let a32 = freeze(&a31, child_meta(&a31, 32), vec![]);
        let b32 = freeze(&b31, child_meta(&b31, 32), vec![]);
        assert_eq!(a32.state.epoch.epoch, 1);
        assert_eq!(b32.state.epoch.epoch, 1);
        assert_eq!(
            a32.state.epoch.svm_stakes.stakes().as_ref(),
            &HashMap::from([(voter, 42)])
        );
        assert_eq!(
            b32.state.epoch.svm_stakes.stakes().as_ref(),
            &HashMap::from([(other, 84)])
        );
        assert!(a32.state.epoch.feature_set.is_active(&gate));
        assert!(!b32.state.epoch.feature_set.is_active(&gate));
        assert_ne!(a32.state.epoch.rent, b32.state.epoch.rent);
        let effective_slot = driver.epoch_schedule.get_first_slot_in_epoch(2);
        assert_eq!(
            a32.state
                .epoch
                .slot_params
                .params_at_slot(effective_slot)
                .ns_per_slot(),
            350_000_000
        );
        assert_eq!(
            b32.state
                .epoch
                .slot_params
                .params_at_slot(effective_slot)
                .ns_per_slot(),
            400_000_000
        );
        assert_eq!(driver.epoch_ctx().epoch, 0);
        assert_eq!(cache.epoch(), 0);
        assert!(!source.published.load(Ordering::Relaxed));
        assert!(source.catalog.get(2).is_none());
        assert!(driver.store.get(&gate).unwrap().is_none());
        assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
        let rewards::RewardStatus::Active(a_rewards) = &a32.state.rewards else {
            panic!("boundary plan missing")
        };
        let rewards::RewardStatus::Active(b_rewards) = &b32.state.rewards else {
            panic!("boundary plan missing")
        };
        assert!(!Arc::ptr_eq(&a_rewards.plan, &b_rewards.plan));
        assert!(
            a32.state
                .epoch
                .feature_set
                .is_active(&agave_feature_set::custom_commission_collector::id())
        );
        assert!(
            !b32.state
                .epoch
                .feature_set
                .is_active(&agave_feature_set::custom_commission_collector::id())
        );
        assert!(
            a_rewards
                .all_stake_rewards
                .iter()
                .all(|reward| reward.commission_bps.is_none())
        );
        assert!(
            b_rewards
                .all_stake_rewards
                .iter()
                .all(|reward| reward.commission_bps.is_some())
        );
        let original_progress = (a_rewards.distributed_rewards, b_rewards.distributed_rewards);
        assert!(!a_rewards.all_stake_rewards.is_empty());
        assert!(a_rewards.all_stake_rewards[0].stake_reward > 0);
        let distribute = |parent: &RetainedExecution, blockhash| {
            driver
                .with_retained_parent(
                    parent,
                    child_meta(parent, 33),
                    || -> Result<_, OverlayError> {
                        let rewards::RewardStatus::Active(current) =
                            driver.branch.reward_status.lock().unwrap().clone()
                        else {
                            panic!("inherited rewards missing")
                        };
                        let rewards::RewardStatus::Active(inherited) = &parent.state.rewards else {
                            unreachable!()
                        };
                        assert!(Arc::ptr_eq(&current.plan, &inherited.plan));
                        driver.prepare_slot(33, 32)?;
                        assert!(matches!(
                            *driver.branch.reward_status.lock().unwrap(),
                            rewards::RewardStatus::Inactive
                        ));
                        let hash = driver.finalize_slot(33, 32, blockhash, &pool)?;
                        Ok((
                            hash,
                            cache.stake_account(&stake).unwrap(),
                            driver.capitalization(),
                        ))
                    },
                )
                .unwrap()
                .unwrap()
        };
        let last = Hash::new_unique();
        let expected_a = distribute(&a32, last);
        let expected_b = distribute(&b32, last);
        assert_ne!(expected_a.outcome, expected_b.outcome);
        // Canonical RAM advances through the boundary on yet another path. Old
        // epoch and reward inputs must survive both canonical activation and I/O.
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();
        assert!(driver.advance_epoch(32).unwrap());
        driver.prepare_slot(32, 2).unwrap();
        let rooted_hash = driver
            .finalize_slot(32, 2, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(32).unwrap();
        driver.set_slot(32);
        driver.note_canonical_block(driver.completed_metadata(), rooted_hash);
        let root_bank = driver.retained_canonical_parent().unwrap().unwrap();
        assert!(
            driver
                .publish_retained_root_epoch_artifacts(&root_bank, (32, rooted_hash))
                .is_err()
        );
        assert!(
            driver
                .publish_rooted_epoch_artifacts(32, rooted_hash)
                .is_err()
        );
        assert!(!source.published.load(Ordering::Relaxed));
        driver.set_applied_root(32);
        driver
            .publish_rooted_epoch_artifacts(32, rooted_hash)
            .unwrap();
        assert!(source.published.load(Ordering::Relaxed));
        driver
            .publish_retained_root_epoch_artifacts(&root_bank, (32, rooted_hash))
            .unwrap();
        {
            let processor = driver.processor.read().unwrap();
            let mut preparation = processor.epoch_boundary_preparation.write().unwrap();
            preparation.upcoming_epoch = 1;
            preparation.upcoming_environment = Some(root_bank.state.runtime_environment.clone());
        }
        driver.fork_graph.write().unwrap().set_root(32);
        driver.reroot_program_cache_at(&root_bank);
        assert!(
            driver
                .processor
                .read()
                .unwrap()
                .epoch_boundary_preparation
                .read()
                .unwrap()
                .upcoming_environment
                .is_none()
        );
        assert!(
            a32.state.upcoming_environment.1.is_some(),
            "root pruning must not mutate retained branch preparation"
        );
        assert!(
            driver
                .publish_retained_root_epoch_artifacts(&b32, (32, rooted_hash))
                .is_err()
        );
        assert!(
            driver
                .publish_rooted_epoch_artifacts(32, Hash::new_unique())
                .is_err()
        );
        driver.seal_slot(32).unwrap();
        driver.store.drain_for_fatal_evidence().unwrap();
        let canonical = driver.shutdown_checkpoint(32);
        assert_eq!(distribute(&a32, last).outcome, expected_a.outcome);
        assert_eq!(distribute(&b32, last).outcome, expected_b.outcome);
        assert_eq!(driver.shutdown_checkpoint(32).sections, canonical.sections);
        for exit in 0..3 {
            let usage = driver.store.retained_bytes();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.with_retained_parent(
                    &a32,
                    child_meta(&a32, 33),
                    || -> Result<(), OverlayError> {
                        let exhaustion = (exit == 2).then(|| {
                            driver
                                .store
                                .reserve_retained_bytes(
                                    crate::overlay::MAX_RETAINED_BYTES
                                        - driver.store.retained_bytes(),
                                )
                                .unwrap()
                        });
                        driver.prepare_slot(33, 32)?;
                        drop(exhaustion);
                        if exit == 1 {
                            panic!("reward progress unwind");
                        }
                        Err(OverlayError::FlushFailed(
                            "injected post-reward error".into(),
                        ))
                    },
                )
            }));
            assert!(matches!(result, Err(_) | Ok(Err(_))));
            assert_eq!(driver.store.retained_bytes(), usage);
            assert_eq!(driver.shutdown_checkpoint(32).sections, canonical.sections);
            assert_eq!(driver.shutdown_checkpoint(32).lt_hash, canonical.lt_hash);
            assert_eq!(cache.epoch(), 1);
            assert_eq!(
                (a_rewards.distributed_rewards, b_rewards.distributed_rewards),
                original_progress
            );
        }
        drop(expected_a);
        drop(expected_b);
        drop(root_bank);
        drop(a32);
        drop(b32);
        drop(a31);
        drop(b31);
        drop(a15);
        drop(b15);
        drop(anchor);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fee_deposit_to_incinerator_is_visible_before_freeze_burn() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let vote = Pubkey::new_unique();
        {
            let mut epoch = driver.epoch.write().unwrap();
            let ec = Arc::get_mut(&mut *epoch).unwrap();
            Arc::make_mut(&mut ec.feature_set)
                .activate(&agave_feature_set::custom_commission_collector::id(), 0);
            assert!(
                ec.block_revenue_collectors
                    .set(Arc::new(HashMap::from([(vote, Some(incinerator::id()))])))
                    .is_ok()
            );
        }
        Arc::make_mut(&mut lock_recover(&driver.branch.bankhash).leaders).insert(
            2,
            SlotLeader {
                id: Pubkey::new_unique(),
                vote_address: vote,
            },
        );
        driver
            .branch
            .capitalization
            .store(100_000, Ordering::Relaxed);
        driver.prepare_slot(2, 1).unwrap();
        let before = driver.capitalization(); // prepare may create LastRestartSlot
        lock_recover(&driver.branch.bankhash)
            .fee_collector
            .accumulate(&FeeDetails::new(10_000, 2_000));
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        assert_eq!(driver.capitalization(), before - 12_000);
        assert!(driver.active_view(&incinerator::id(), 2).unwrap().is_none());
        driver.promote_scratch(2).unwrap();
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn finalize_stashes_net_changed_write_set_for_the_bridge() {
        let (driver, _cache, _worker, _dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();

        let a = Pubkey::new_from_array([2; 32]);
        let b = Pubkey::new_from_array([3; 32]);
        let owner = Pubkey::new_from_array([9; 32]);
        let created = AccountSharedData::new(42, 4, &owner);
        let closed = AccountSharedData::default();

        // Slot 2: create `a`, close `b` (zero-lamport write is a change).
        driver.prepare_slot(2, 1).unwrap();
        driver
            .apply_writes(2, vec![(a, created.clone()), (b, closed)], None)
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        let delta = driver.take_slot_write_delta(2).expect("freeze stashed");
        // Sorted by pubkey: [2;32] and [3;32] sort before the sysvar ids; the
        // finalize path additionally wrote SlotHashes/SlotHistory (sysvar
        // writes are real committed account updates — included by design).
        assert_eq!(delta[0].0, a);
        assert_eq!(delta[0].1.lamports(), 42);
        assert_eq!(delta[1].0, b);
        assert_eq!(delta[1].1.lamports(), 0, "closed account net state");
        assert!(delta.len() >= 3, "sysvar writes present: {:?}", delta);
        assert!(
            delta[2..]
                .iter()
                .all(|(_, account)| account.owner() == &sysvar::id())
        );

        // Seal between slots, exactly as the feed's commit sequence does.
        // Root application advances the applied root before sealing (the
        // store write ceiling invariant).
        driver.promote_scratch(2).unwrap();
        driver.set_applied_root(2);
        driver.seal_slot(2).unwrap();

        // Slot 3: rewrite `a` byte-identical (unchanged -> EXCLUDED, the same
        // skip rule the lattice fold applies) and change `b` (included).
        let changed_b = AccountSharedData::new(5, 4, &owner);
        driver.prepare_slot(3, 2).unwrap();
        driver
            .apply_writes(3, vec![(a, created), (b, changed_b.clone())], None)
            .unwrap();
        driver
            .finalize_slot(3, 2, Hash::new_unique(), &pool)
            .unwrap();
        let delta = driver.take_slot_write_delta(3).expect("freeze stashed");
        assert!(
            driver.active_scratch().unwrap().len() > delta.len(),
            "raw scratch includes unchanged rewrites excluded from publication"
        );
        let keys: Vec<Pubkey> = delta.iter().map(|(pubkey, _)| *pubkey).collect();
        assert!(
            !keys.contains(&a),
            "byte-identical rewrite is not an update"
        );
        let b_entry = delta
            .iter()
            .find(|(pubkey, _)| *pubkey == b)
            .expect("changed account included");
        assert_eq!(b_entry.1.lamports(), 5);

        // The stash is a take: a second read without a new freeze is None.
        assert!(driver.take_slot_write_delta(3).is_none());
        driver.promote_scratch(3).unwrap();
        assert_eq!(
            driver.store.get(&a).unwrap().unwrap().account.lamports(),
            42
        );
    }

    #[test]
    #[allow(deprecated)]
    fn recurring_sysvar_rent_increase_then_decrease_preserves_live_fields_and_capitalization() {
        let low = Rent {
            lamports_per_byte: 1,
            exemption_threshold: 1.0f64.to_le_bytes(),
            burn_percent: 50,
        };
        let (mut driver, cache, worker, dir) =
            stake_cache_test_driver_with_rent(EpochSchedule::default(), 0, &[], low);
        let catalog = driver.epoch_stake_catalog();
        driver.set_epoch_source(Arc::new(TestEpochSource {
            catalog,
            vote_pubkey: Pubkey::new_unique(),
            published: AtomicBool::new(false),
        }));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let ids = [
            sysvar::slot_hashes::id(),
            sysvar::clock::id(),
            sysvar::slot_history::id(),
            sysvar::recent_blockhashes::id(),
        ];
        let pending = || {
            AccountSharedData::new(
                1,
                solana_feature_gate_interface::state::Feature::size_of(),
                &solana_sdk_ids::feature::id(),
            )
        };
        driver.prepare_slot(2, 1).unwrap();
        for (index, id) in ids.iter().enumerate() {
            let mut account = driver.active_view(id, 2).unwrap().unwrap().account;
            account.set_lamports(account.lamports() + 17);
            account.set_rent_epoch(100 + index as u64);
            account.set_owner(Pubkey::new_unique());
            account.set_executable(true);
            driver.store_sysvar_account(2, *id, account).unwrap();
        }
        driver
            .apply_writes(
                2,
                vec![(
                    agave_feature_set::set_lamports_per_byte_to_6333::id(),
                    pending(),
                )],
                None,
            )
            .unwrap();
        driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        let mut parent = 2;
        let mut funded = Vec::new();
        for slot in [32, 33, 96, 97] {
            let cap_before = driver.capitalization();
            if slot == 32 || slot == 96 {
                assert!(driver.advance_epoch(slot).unwrap());
            }
            driver.prepare_slot(slot, parent).unwrap();
            let gate = agave_feature_set::set_lamports_per_byte_to_696::id();
            if slot == 33 {
                driver
                    .apply_writes(slot, vec![(gate, pending())], None)
                    .unwrap();
            }
            driver
                .finalize_slot(slot, parent, Hash::new_unique(), &pool)
                .unwrap();
            assert_eq!(
                driver.epoch_ctx().rent.lamports_per_byte,
                if slot < 96 { 6333 } else { 696 }
            );
            for (index, id) in ids.iter().enumerate() {
                let account = driver.active_view(id, slot).unwrap().unwrap().account;
                assert_eq!(account.rent_epoch(), 100 + index as u64);
                assert_eq!(account.owner(), &sysvar::id());
                assert!(!account.executable());
                if slot == 32 {
                    assert_eq!(
                        account.lamports(),
                        driver
                            .epoch_ctx()
                            .rent
                            .minimum_balance(account.data().len())
                    );
                    funded.push(account.lamports());
                } else {
                    assert_eq!(account.lamports(), funded[index]);
                }
            }
            let mut expected_cap = cap_before;
            for (id, account) in driver.take_slot_write_delta(slot).unwrap() {
                if slot == 33 && id == gate {
                    continue; // Fixture gate insertion is not sysvar issuance.
                }
                let old = driver
                    .store
                    .get(&id)
                    .unwrap()
                    .map_or(0, |a| a.account.lamports());
                expected_cap = expected_cap.wrapping_add(account.lamports().wrapping_sub(old));
            }
            assert_eq!(driver.capitalization(), expected_cap);
            driver.promote_scratch(slot).unwrap();
            driver.set_slot(slot);
            parent = slot;
        }
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sysvar_capitalization_wraps_and_hashes_only_the_net_account() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        driver.prepare_slot(2, 1).unwrap();
        driver.begin_slot();
        let id = sysvar::rent::id();
        let old = driver.active_view(&id, 2).unwrap().unwrap().account;
        let mut expected = lock_recover(&driver.branch.bankhash).accumulator.clone();
        driver
            .branch
            .capitalization
            .store(u64::MAX - 3, Ordering::Relaxed);
        let mut account = old.clone();
        account.set_lamports(old.lamports() + 10);
        driver.store_sysvar_account(2, id, account.clone()).unwrap();
        assert_eq!(driver.capitalization(), 6);
        account.set_lamports(old.lamports() - 10);
        driver.store_sysvar_account(2, id, account.clone()).unwrap();
        assert_eq!(driver.capitalization(), (u64::MAX - 3).wrapping_sub(10));
        {
            let mut bh = lock_recover(&driver.branch.bankhash);
            assert_eq!(bh.slot_initial[&id], Some(old.clone()));
            assert_eq!(bh.slot_final[&id], account);
            expected.apply(&id, Some(&old), Some(&account));
            assert_eq!(ReplayDriver::mix_slot_delta(&mut bh, &pool).len(), 1);
            assert_eq!(bh.accumulator.to_bytes(), expected.to_bytes());
        }
        // Ordinary account writes remain deliberately capitalization-neutral.
        let cap = driver.capitalization();
        driver
            .apply_writes(
                2,
                vec![(
                    Pubkey::new_unique(),
                    AccountSharedData::new(99, 0, &sysvar::id()),
                )],
                None,
            )
            .unwrap();
        assert_eq!(driver.capitalization(), cap);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    #[allow(deprecated)]
    fn sysvar_rent_boundary_stages_intermediate_funding_and_net_hash() {
        use agave_feature_set as fs;
        for (rent, gates, expected_rate, final_rate) in [
            (
                Rent {
                    lamports_per_byte: 1,
                    exemption_threshold: 1.0f64.to_le_bytes(),
                    burn_percent: 50,
                },
                vec![
                    fs::set_lamports_per_byte_to_696::id(),
                    fs::set_lamports_per_byte_to_6333::id(),
                ],
                6333,
                696,
            ),
            (
                Rent {
                    lamports_per_byte: 1_000_000,
                    exemption_threshold: 2.0f64.to_le_bytes(),
                    burn_percent: 17,
                },
                vec![
                    fs::set_lamports_per_byte_to_6960::id(),
                    fs::deprecate_rent_exemption_threshold::id(),
                ],
                2_000_000,
                6960,
            ),
        ] {
            let (mut driver, cache, worker, dir) =
                stake_cache_test_driver_with_rent(EpochSchedule::default(), 0, &[], rent.clone());
            let catalog = driver.epoch_stake_catalog();
            driver.set_epoch_source(Arc::new(TestEpochSource {
                catalog,
                vote_pubkey: Pubkey::new_unique(),
                published: AtomicBool::new(false),
            }));
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .unwrap();
            driver.prepare_slot(2, 1).unwrap();
            let id = sysvar::rent::id();
            let mut old = crate::sysvars::sysvar_account(None, &rent, &rent);
            old.set_lamports(1);
            old.set_rent_epoch(123);
            let mut writes = vec![(id, old.clone())];
            writes.extend(gates.iter().map(|id| {
                (
                    *id,
                    AccountSharedData::new(
                        1,
                        solana_feature_gate_interface::state::Feature::size_of(),
                        &solana_sdk_ids::feature::id(),
                    ),
                )
            }));
            driver.apply_writes(2, writes, None).unwrap();
            driver
                .finalize_slot(2, 1, Hash::new_unique(), &pool)
                .unwrap();
            driver.promote_scratch(2).unwrap();
            driver.set_slot(2);
            let cap_before = driver.capitalization();
            let mut expected_hash = lock_recover(&driver.branch.bankhash).accumulator.clone();
            assert!(driver.advance_epoch(32).unwrap());
            assert_eq!(driver.epoch_ctx().rent.lamports_per_byte, final_rate);
            assert_eq!(driver.epoch_ctx().rent_updates.len(), 2);
            driver.prepare_slot(32, 2).unwrap();
            let account = driver.active_view(&id, 32).unwrap().unwrap().account;
            let peak = Rent {
                lamports_per_byte: expected_rate,
                exemption_threshold: 1.0f64.to_le_bytes(),
                burn_percent: 50,
            };
            assert_eq!(account.lamports(), peak.minimum_balance(solana_rent::SIZE));
            assert_eq!(account.rent_epoch(), 123);
            assert_eq!(
                bincode::deserialize::<Rent>(account.data()).unwrap(),
                driver.epoch_ctx().rent
            );
            {
                let bh = lock_recover(&driver.branch.bankhash);
                assert_eq!(bh.slot_initial[&id], Some(old));
                assert_eq!(bh.slot_final[&id], account);
            }
            driver
                .finalize_slot(32, 2, Hash::new_unique(), &pool)
                .unwrap();
            let writes = driver.take_slot_write_delta(32).unwrap();
            assert_eq!(writes.iter().filter(|(key, _)| *key == id).count(), 1);
            let mut expected_cap = cap_before;
            for (key, account) in writes {
                let old = driver.store.get(&key).unwrap().map(|a| a.account);
                expected_cap = expected_cap.wrapping_add(
                    account
                        .lamports()
                        .wrapping_sub(old.as_ref().map_or(0, |a| a.lamports())),
                );
                expected_hash.apply(&key, old.as_ref(), Some(&account));
            }
            assert_eq!(driver.capitalization(), expected_cap);
            assert_eq!(
                lock_recover(&driver.branch.bankhash).accumulator.to_bytes(),
                expected_hash.to_bytes()
            );
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn epoch_advance_activates_cache_and_publishes_svm_context() {
        let (mut driver, cache, worker, dir) = stake_cache_test_driver();
        let old_epoch = cache.epoch();
        let new_epoch = old_epoch + 1;
        let boundary_slot = driver.epoch_schedule.get_first_slot_in_epoch(new_epoch);
        let target_epoch = driver
            .epoch_schedule
            .get_leader_schedule_epoch(boundary_slot);
        let catalog = driver.epoch_stake_catalog();
        let vote_pubkey = Pubkey::new_unique();
        if catalog.get(new_epoch).is_none() {
            catalog
                .publish(
                    EpochStakeContext::new(
                        new_epoch,
                        vec![bm_shred::EpochStakeRecord {
                            vote_pubkey,
                            stake: 1,
                            authorized_voter: Pubkey::new_unique(),
                        }],
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let source = Arc::new(TestEpochSource {
            catalog: catalog.clone(),
            vote_pubkey,
            published: AtomicBool::new(false),
        });
        driver.set_epoch_source(source.clone());

        assert!(driver.advance_epoch(boundary_slot).unwrap());
        assert_eq!(cache.epoch(), new_epoch);
        assert!(cache.history().get(old_epoch).is_some());
        assert!(driver.epoch_ctx().frozen_epochs.contains_key(&target_epoch));
        if target_epoch != new_epoch {
            assert!(!source.published.load(Ordering::Relaxed));
            assert!(catalog.get(target_epoch).is_none());
        }
        assert_eq!(driver.epoch_beyond_support(boundary_slot), None);
        driver
            .prepare_slot(boundary_slot, driver.current_slot())
            .unwrap();
        // Under scratch execution the boundary slot's StakeHistory write
        // lives in the active scratch until promote — read the same view
        // execution sees (scratch-first, committed fall-through).
        let stored_history: StakeHistory = bincode::deserialize(
            driver
                .active_scratch()
                .expect("prepare_slot installs the scratch")
                .get(&sysvar::stake_history::id(), boundary_slot)
                .unwrap()
                .expect("boundary StakeHistory write staged")
                .account
                .data(),
        )
        .unwrap();
        assert_eq!(stored_history, cache.history());
        driver.branch.block_height.store(1, Ordering::Relaxed);
        *driver.branch.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
        // The resume/restore path reads COMMITTED state (no scratch at
        // boot); promoting the boundary slot's writes first models the
        // real restart ordering the pre-scratch hot tier gave this test.
        // This construction-only fixture has no execution/finalize step;
        // validate and freeze its raw writes before the strict promotion.
        driver
            .active_scratch()
            .unwrap()
            .freeze(&lock_recover(&driver.branch.bankhash).slot_final);
        driver.promote_scratch(boundary_slot).unwrap();
        driver.restore_partitioned_rewards_if_active().unwrap();
        assert!(matches!(
            *driver.branch.reward_status.lock().unwrap(),
            crate::rewards::RewardStatus::Active(_)
        ));

        drop(driver);
        drop(cache);
        drop(worker);
        std::fs::remove_dir_all(dir).ok();
    }

    fn test_stake_account(voter: Pubkey) -> AccountSharedData {
        let state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 42, Epoch::MAX),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        );
        // Canonical on-chain allocation: 200 bytes (StakeStateV2::size_of()),
        // 3 bytes larger than the serialized Stake payload — the same shape as
        // every mainnet stake account, so length-changing writes are caught.
        let mut account = AccountSharedData::new(
            43,
            StakeStateV2::size_of(),
            &solana_stake_interface::program::id(),
        );
        bincode::serialize_into(account.data_as_mut_slice(), &state).unwrap();
        account
    }

    /// C1 regression: partitioned reward distribution must write the new stake
    /// state IN PLACE (pinned Bank::build_updated_stake_reward calls `account.set_state`).
    /// Replacing the data buffer shrinks the canonical 200-byte account to the
    /// 197-byte payload and diverges the accounts lattice hash.
    #[test]
    fn reward_stake_state_write_preserves_account_data_length() {
        let voter = Pubkey::new_unique();
        let mut account = test_stake_account(voter);
        assert_eq!(account.data().len(), StakeStateV2::size_of());
        // Poison the trailing bytes to prove they are preserved verbatim.
        let len = account.data().len();
        account.data_as_mut_slice()[len - 3..].copy_from_slice(&[0xAA, 0xBB, 0xCC]);

        let new_state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&voter, 43, Epoch::MAX),
                credits_observed: 7,
            },
            StakeFlags::empty(),
        );
        serialize_stake_state_in_place(&mut account, &new_state).unwrap();

        assert_eq!(account.data().len(), StakeStateV2::size_of());
        assert_eq!(&account.data()[len - 3..], &[0xAA, 0xBB, 0xCC]);
        let round_trip: StakeStateV2 = bincode::deserialize(account.data()).unwrap();
        assert_eq!(round_trip, new_state);

        // A buffer smaller than the payload is refused (agave SizeLimit → the
        // reward is burned, never a truncated write).
        let mut tiny = AccountSharedData::new(1, 8, &solana_stake_interface::program::id());
        assert!(serialize_stake_state_in_place(&mut tiny, &new_state).is_err());
    }

    /// D1 regression: with zero cluster-wide points agave never redeems —
    /// `Bank::calculate_reward_points_partitioned` returns `None`
    /// and `calculate_validator_rewards` `unwrap_or_default()`s to an EMPTY
    /// reward set (Bank::calculate_validator_rewards). Running the redeem loop with
    /// `PointValue{0,0}` instead emits a credits-only force-update per
    /// delegation — spurious stake writes agave never performs.
    #[test]
    fn zero_total_points_boundary_produces_empty_reward_set() {
        use solana_vote_program::vote_state::{VoteInit, VoteStateV3, VoteStateVersions};

        let (driver, cache, worker, dir) = stake_cache_test_driver();

        // One delegation to a vote account with ZERO epoch credits (fresh vote
        // state) → calculate_points sums to 0. credits_observed is nonzero so
        // an (incorrect) PointValue{0,0} redeem would force-rewind credits and
        // produce a reward item.
        let vote_pubkey = Pubkey::new_unique();
        let vote_state = VoteStateV3::new(
            &VoteInit {
                node_pubkey: Pubkey::new_unique(),
                authorized_voter: Pubkey::new_unique(),
                authorized_withdrawer: vote_pubkey,
                commission: 7,
            },
            &Clock::default(),
        );
        let versioned = VoteStateVersions::new_v3(vote_state);
        let mut vote_data = vec![0; VoteStateV3::size_of()];
        VoteStateV3::serialize(&versioned, &mut vote_data).unwrap();
        let mut vote_account =
            AccountSharedData::new(99, VoteStateV3::size_of(), &solana_vote_program::id());
        vote_account.set_data_from_slice(&vote_data);
        cache.check_and_store(&vote_pubkey, &vote_account, None, false);

        let stake_pubkey = Pubkey::new_unique();
        let stake_state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&vote_pubkey, 42, Epoch::MAX),
                credits_observed: 11,
            },
            StakeFlags::empty(),
        );
        let mut stake_data = vec![0; StakeStateV2::size_of()];
        bincode::serialize_into(&mut stake_data[..], &stake_state).unwrap();
        let mut stake_account = AccountSharedData::new(
            43,
            StakeStateV2::size_of(),
            &solana_stake_interface::program::id(),
        );
        stake_account.set_data_from_slice(&stake_data);
        cache.check_and_store(&stake_pubkey, &stake_account, None, false);

        let rewarded_epoch = cache.epoch();
        let boundary_slot = driver
            .epoch_schedule
            .get_first_slot_in_epoch(rewarded_epoch + 1);
        let distribution_vote_accounts = cache.vote_accounts();
        driver
            .begin_partitioned_rewards(rewarded_epoch, boundary_slot, &distribution_vote_accounts)
            .unwrap();

        let guard = driver.branch.reward_status.lock().unwrap();
        let crate::rewards::RewardStatus::Active(active) = &*guard else {
            panic!("boundary rewards must activate");
        };
        assert!(
            active.all_stake_rewards.is_empty(),
            "zero total points must produce an EMPTY reward set (agave calculation.rs:338,701)"
        );
        assert_eq!(active.num_partitions, 1);
        assert_eq!(active.total_points, 0);
        assert_eq!(active.total_rewards, 0);
        assert_eq!(active.distributed_rewards, 0);
        drop(guard);

        drop(driver);
        drop(cache);
        drop(worker);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn resume_checkpoint_validation_rejects_partial_or_corrupt_state() {
        let resume_slot = TEST_RESUME_SLOT;
        let lt_hash = vec![0; LtHash::NUM_ELEMENTS * 2];
        let bank_hashes =
            bincode::serialize(&HashMap::from([(resume_slot, Hash::new_unique())])).unwrap();
        let hashes = test_hashes(1);
        let recent = bincode::serialize(&VecDeque::from([hashes[0]])).unwrap();
        let sysvar = test_recent_blockhashes_sysvar(&hashes);

        assert!(
            validate_resume_checkpoint_blobs(
                resume_slot,
                &lt_hash,
                &bank_hashes,
                &recent,
                0,
                &sysvar,
                &[0],
            )
            .is_ok()
        );
        assert!(
            validate_resume_checkpoint_blobs(
                resume_slot,
                &lt_hash[..10],
                &bank_hashes,
                &recent,
                0,
                &sysvar,
                &[0],
            )
            .is_err()
        );
        assert!(
            validate_resume_checkpoint_blobs(
                resume_slot,
                &lt_hash,
                b"corrupt",
                &recent,
                0,
                &sysvar,
                &[0],
            )
            .is_err()
        );
        assert!(
            validate_resume_checkpoint_blobs(
                resume_slot + 1,
                &lt_hash,
                &bank_hashes,
                &recent,
                0,
                &sysvar,
                &[0],
            )
            .is_err()
        );
        let empty_recent = bincode::serialize(&VecDeque::<Hash>::new()).unwrap();
        assert!(
            validate_resume_checkpoint_blobs(
                resume_slot,
                &lt_hash,
                &bank_hashes,
                &empty_recent,
                0,
                &sysvar,
                &[0],
            )
            .is_err()
        );
    }

    #[test]
    fn resume_accepts_full_high_block_height_window() {
        let hashes = test_hashes(MAX_PROCESSING_AGE + 1);
        assert!(
            validate_test_window(1_000_000, &hashes, &hashes[..MAX_RECENT_BLOCKHASHES]).is_ok()
        );
        assert!(validate_test_window(u64::MAX, &hashes, &hashes[..MAX_RECENT_BLOCKHASHES]).is_ok());
    }

    #[test]
    fn resume_validates_explicit_sparse_queue_ages_without_inventing_registration_ages() {
        let hashes = test_hashes(4);
        let bank_hashes =
            bincode::serialize(&HashMap::from([(TEST_RESUME_SLOT, Hash::new_unique())])).unwrap();
        let recent = bincode::serialize(&VecDeque::from(hashes[..3].to_vec())).unwrap();
        let lt = vec![0; LtHash::NUM_ELEMENTS * 2];
        let sysvar = test_recent_blockhashes_sysvar(&hashes);
        assert!(
            validate_resume_checkpoint_blobs(
                TEST_RESUME_SLOT,
                &lt,
                &bank_hashes,
                &recent,
                200,
                &sysvar,
                &[0, 2, 150]
            )
            .is_ok()
        );
        for invalid in [
            vec![],
            vec![0, 2],
            vec![0, 2, 151],
            vec![0, 2, 2],
            vec![1, 2, 150],
        ] {
            assert!(
                validate_resume_checkpoint_blobs(
                    TEST_RESUME_SLOT,
                    &lt,
                    &bank_hashes,
                    &recent,
                    200,
                    &sysvar,
                    &invalid
                )
                .is_err()
            );
        }
    }

    #[test]
    fn recent_blockhash_window_exposes_the_restored_window_newest_first() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let window = driver.recent_blockhash_window();
        assert_eq!(
            window.as_slice(),
            &[driver.last_blockhash().expect("restored hash")],
            "front of the restored window is the newest hash"
        );
        drop(cache);
        drop(worker);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn resume_rejects_truncated_checkpoint_windows() {
        let hashes = test_hashes(MAX_PROCESSING_AGE + 1);
        assert!(validate_test_window(1_000_000, &hashes[..1], &hashes[..1]).is_err());
        assert!(
            validate_test_window(
                1_000_000,
                &hashes[..MAX_PROCESSING_AGE],
                &hashes[..MAX_PROCESSING_AGE],
            )
            .is_err()
        );
    }

    #[test]
    fn resume_rejects_mismatched_sysvar_head_or_order() {
        let hashes = test_hashes(MAX_PROCESSING_AGE + 1);
        let mut wrong_head = hashes[..MAX_RECENT_BLOCKHASHES].to_vec();
        wrong_head[0] = Hash::new_from_array([0xff; 32]);
        assert!(validate_test_window(1_000_000, &hashes, &wrong_head).is_err());

        let mut wrong_order = hashes[..MAX_RECENT_BLOCKHASHES].to_vec();
        wrong_order.swap(1, 2);
        assert!(validate_test_window(1_000_000, &hashes, &wrong_order).is_err());
    }

    #[test]
    fn resume_rejects_malformed_or_truncated_recent_blockhashes_sysvar() {
        let hashes = test_hashes(MAX_PROCESSING_AGE + 1);
        let lt_hash = vec![0; LtHash::NUM_ELEMENTS * 2];
        let bank_hashes =
            bincode::serialize(&HashMap::from([(TEST_RESUME_SLOT, Hash::new_unique())])).unwrap();
        let recent = bincode::serialize(&hashes.iter().copied().collect::<VecDeque<_>>()).unwrap();
        let mut truncated = test_recent_blockhashes_sysvar(&hashes[..MAX_RECENT_BLOCKHASHES]);
        truncated.pop();
        assert!(
            validate_resume_checkpoint_blobs(
                TEST_RESUME_SLOT,
                &lt_hash,
                &bank_hashes,
                &recent,
                1_000_000,
                &truncated,
                &(0..=MAX_PROCESSING_AGE as u64).collect::<Vec<_>>(),
            )
            .is_err()
        );

        let mut excessive_count = test_recent_blockhashes_sysvar(&hashes[..MAX_RECENT_BLOCKHASHES]);
        excessive_count[..8].copy_from_slice(&((MAX_RECENT_BLOCKHASHES + 1) as u64).to_le_bytes());
        assert!(
            validate_resume_checkpoint_blobs(
                TEST_RESUME_SLOT,
                &lt_hash,
                &bank_hashes,
                &recent,
                1_000_000,
                &excessive_count,
                &(0..=MAX_PROCESSING_AGE as u64).collect::<Vec<_>>(),
            )
            .is_err()
        );

        let early_hashes = &hashes[..2];
        let early_recent =
            bincode::serialize(&early_hashes.iter().copied().collect::<VecDeque<_>>()).unwrap();
        let mut nonzero_padding = test_recent_blockhashes_sysvar(early_hashes);
        *nonzero_padding.last_mut().unwrap() = 1;
        assert!(
            validate_resume_checkpoint_blobs(
                TEST_RESUME_SLOT,
                &lt_hash,
                &bank_hashes,
                &early_recent,
                1,
                &nonzero_padding,
                &[0, 1],
            )
            .is_err()
        );
    }

    #[test]
    fn resume_accepts_valid_early_block_height_windows() {
        for (block_height, expected_len) in [(0, 1), (1, 2), (149, 150), (150, 151)] {
            let hashes = test_hashes(expected_len);
            assert!(
                validate_test_window(
                    block_height,
                    &hashes,
                    &hashes[..expected_len.min(MAX_RECENT_BLOCKHASHES)],
                )
                .is_ok(),
                "block height {block_height}"
            );
        }
    }

    #[test]
    fn speculative_vote_cache_captures_then_restores_on_all_exits() {
        use solana_vote_program::vote_state::{Lockout, VoteInit, VoteStateV3, VoteStateVersions};

        for exit in 0..3 {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            let voter = Pubkey::new_unique();
            let stake_key = Pubkey::new_unique();
            let template = VoteStateV3::new(
                &VoteInit {
                    node_pubkey: Pubkey::new_unique(),
                    authorized_voter: Pubkey::new_unique(),
                    authorized_withdrawer: voter,
                    commission: 0,
                },
                &Clock::default(),
            );
            let vote_account = |slot| {
                let mut state = template.clone();
                state.votes.push_back(Lockout::new(slot).into());
                let mut account =
                    AccountSharedData::new(99, VoteStateV3::size_of(), &solana_vote_program::id());
                VoteStateV3::serialize(
                    &VoteStateVersions::new_v3(state),
                    account.data_as_mut_slice(),
                )
                .unwrap();
                account
            };
            let parent_vote = vote_account(0);
            let advanced_vote = vote_account(1);
            driver
                .apply_writes(
                    1,
                    vec![
                        (voter, parent_vote.clone()),
                        (stake_key, test_stake_account(voter)),
                    ],
                    None,
                )
                .unwrap();
            let before_votes = cache.vote_accounts();
            let before_stakes = cache.stake_accounts();
            let before_delegated = cache.delegated_stakes();
            let checkpoint = cache.checkpoint_blob(1);
            let snapshot = driver.begin_speculative().unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.prepare_slot(2, 1).unwrap();
                let system = AccountSharedData::new(1, 0, &solana_system_program::id());
                // Successful tx account order matters: delete then reuse under
                // another owner. The final system-owned write alone would leave
                // the old cached vote behind (pinned owner-directed behavior).
                driver
                    .commit_group(
                        2,
                        vec![EntryExec {
                            oracle_votes: Vec::new(),
                            status_bank: None,
                            status_updates: Vec::new(),
                            writes: vec![(voter, system.clone())],
                            initial_states: HashMap::from([(voter, Some(parent_vote.clone()))]),
                            signature_count: 0,
                            fee: FeeDetails::new(0, 0),
                            successful_tx_indices: vec![0, 1],
                            program_updates: Vec::new(),
                            stake_cache_updates: vec![
                                (
                                    voter,
                                    AccountSharedData::new(0, 0, &solana_vote_program::id()),
                                ),
                                (voter, system),
                            ],
                            check_ns: 0,
                            svm_ns: 0,
                            load_ns: 0,
                            load_count: 0,
                            collect_ns: 0,
                        }],
                    )
                    .unwrap();
                assert!(!cache.vote_accounts().contains_key(&voter));
                driver
                    .apply_writes(2, vec![(voter, advanced_vote.clone())], None)
                    .unwrap();
                assert_eq!(cache.vote_accounts()[&voter].1.account(), &advanced_vote);
                assert_eq!(cache.current_effective_vote_stakes()[&voter], 42);
                assert_eq!(
                    driver.active_view(&voter, 2).unwrap().unwrap().account,
                    advanced_vote
                );
                assert_eq!(
                    driver.store.get(&voter).unwrap().unwrap().account,
                    parent_vote
                );
                if exit == 1 {
                    return Err("simulated replay error");
                }
                if exit == 2 {
                    panic!("simulated replay panic");
                }
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .build()
                    .unwrap();
                driver
                    .finalize_slot(2, 1, Hash::new_unique(), &pool)
                    .unwrap();
                Ok(driver.bank_vote_lockouts(2))
            }));
            driver.end_speculative(snapshot);
            assert_eq!(cache.vote_accounts(), before_votes);
            assert_eq!(cache.stake_accounts(), before_stakes);
            assert_eq!(cache.delegated_stakes(), before_delegated);
            assert_eq!(cache.checkpoint_blob(1), checkpoint);
            assert_eq!(
                driver.store.get(&voter).unwrap().unwrap().account,
                parent_vote
            );
            assert!(driver.active_scratch().is_none());
            assert!(!driver.is_speculative());
            match (exit, outcome) {
                (0, Ok(Ok(captured))) => {
                    let expected = crate::shadow::BankVoteLockouts::collect(
                        2,
                        &HashMap::from([(
                            voter,
                            (42, VoteAccount::try_from(advanced_vote).unwrap()),
                        )]),
                    );
                    assert_eq!(captured, expected);
                    assert_ne!(
                        captured,
                        driver.bank_vote_lockouts(2),
                        "capture must precede rollback"
                    );
                }
                (1, Ok(Err(_))) | (2, Err(_)) => {}
                _ => panic!("unexpected speculative exit"),
            }
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn stake_cache_ignores_svm_rollback_writes_but_applies_direct_writes() {
        let (driver, cache, worker, dir) = stake_cache_test_driver();
        assert!(driver.stakes_cache_ready());
        assert_eq!(driver.stakes_cache_counts(), Some((0, 0)));

        let rollback_pubkey = Pubkey::new_unique();
        driver
            .commit_group(
                1,
                vec![EntryExec {
                    oracle_votes: Vec::new(),
                    status_bank: None,
                    status_updates: Vec::new(),
                    writes: vec![(rollback_pubkey, test_stake_account(Pubkey::new_unique()))],
                    initial_states: HashMap::from([(rollback_pubkey, None)]),
                    signature_count: 0,
                    fee: FeeDetails::new(0, 0),
                    successful_tx_indices: Vec::new(),
                    stake_cache_updates: Vec::new(),
                    program_updates: Vec::new(),
                    check_ns: 0,
                    svm_ns: 0,
                    load_ns: 0,
                    load_count: 0,
                    collect_ns: 0,
                }],
            )
            .unwrap();
        assert_eq!(
            cache.stake_account_count(),
            0,
            "failed/fees-only rollback net writes must not update the stake cache"
        );

        let direct_pubkey = Pubkey::new_unique();
        driver
            .apply_writes(
                1,
                vec![(direct_pubkey, test_stake_account(Pubkey::new_unique()))],
                None,
            )
            .unwrap();
        assert_eq!(cache.stake_account_count(), 1);
        assert!(cache.stake_accounts().contains_key(&direct_pubkey));

        drop(driver);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// WS1: the in-RAM filter keeps exactly the votes within the epoch window,
    /// byte-identical to the old `slot.checked_sub(last.slot) <= slots_per_epoch`
    /// store-scan cutoff (and drops future-slot entries via `checked_sub`).
    #[test]
    fn gather_recent_timestamps_applies_epoch_cutoff() {
        let slots_per_epoch = 432_000u64;
        let slot = 1_000_000u64;
        let recent = Pubkey::new_unique();
        let stale = Pubkey::new_unique();
        let edge = Pubkey::new_unique();
        let future = Pubkey::new_unique();
        let mut map = HashMap::new();
        map.insert(recent, (slot - 10, 111));
        map.insert(stale, (slot - slots_per_epoch - 1, 222));
        map.insert(edge, (slot - slots_per_epoch, 333)); // exactly at the window
        map.insert(future, (slot + 5, 444)); // ahead of slot → checked_sub None

        let out = gather_recent_timestamps(&map, slot, slots_per_epoch);
        assert_eq!(out.get(&recent), Some(&(slot - 10, 111)));
        assert_eq!(out.get(&edge), Some(&(slot - slots_per_epoch, 333)));
        assert!(!out.contains_key(&stale));
        assert!(!out.contains_key(&future));
    }

    #[test]
    fn manifest_hard_fork_counts_restore_exactly() {
        let hard_forks = restore_hard_forks(&[(10, 1), (20, 2)]);
        assert_eq!(
            hard_forks.iter().copied().collect::<Vec<_>>(),
            vec![(10, 1), (20, 2)]
        );
        assert_eq!(hard_forks.get_hash_data(20, 9), Some(3u64.to_le_bytes()));
    }

    #[test]
    fn scratch_freeze_poison_does_not_abort_fatal_evidence_with_prior_alt_capture() {
        use solana_address_lookup_table_interface::state::{AddressLookupTable, LookupTableMeta};
        use solana_message::{MessageHeader, VersionedMessage, v0};
        use solana_transaction::versioned::VersionedTransaction;
        use std::borrow::Cow;

        let (driver, cache, worker, dir) = stake_cache_test_driver();
        let table = Pubkey::new_unique();
        let payer = Pubkey::new_unique();
        let table_account = AccountSharedData::from(solana_account::Account {
            lamports: 42,
            data: AddressLookupTable {
                meta: LookupTableMeta::default(),
                addresses: Cow::Owned(vec![Pubkey::new_unique()]),
            }
            .serialize_for_tests()
            .unwrap(),
            owner: solana_sdk_ids::address_lookup_table::id(),
            executable: false,
            rent_epoch: 0,
        });
        driver
            .apply_writes(1, vec![(table, table_account.clone())], None)
            .unwrap();
        driver.store.seal_slot(1).unwrap();
        driver.prepare_slot(2, 1).unwrap();
        // Model a retained ALT-resolution failure preceding a freeze fence.
        let tx = VersionedTransaction {
            signatures: vec![solana_signature::Signature::from([7; 64])],
            message: VersionedMessage::V0(v0::Message {
                header: MessageHeader {
                    num_required_signatures: 1,
                    ..MessageHeader::default()
                },
                account_keys: vec![payer],
                recent_blockhash: Hash::new_unique(),
                instructions: Vec::new(),
                address_table_lookups: vec![v0::MessageAddressTableLookup {
                    account_key: table,
                    writable_indexes: vec![1],
                    readonly_indexes: Vec::new(),
                }],
            }),
        };
        let tx_bytes = wincode::serialize(&tx).unwrap();
        driver.record_fatal_tx(FatalTxCapture {
            slot: 2,
            entry_index: 3,
            signature: tx.signatures.first().copied(),
            error: "prior ALT invalid lookup index".into(),
            tx_bytes: tx_bytes.clone(),
            referenced_tables: vec![table],
        });
        driver
            .apply_writes(2, vec![(table, table_account.clone())], None)
            .unwrap();
        let scratch = driver.active_scratch().unwrap();
        let mut wrong = table_account;
        wrong.set_lamports(43);
        scratch.stage_write(table, wrong);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver
                    .finalize_slot(2, 1, Hash::new_unique(), &pool)
                    .unwrap();
            }))
            .is_err()
        );
        assert!(driver.bank_hash_at(2).is_none());
        driver.set_fatal_evidence_dir(dir.clone());
        driver.capture_fatal_evidence();

        let artifact = std::fs::read_to_string(dir.join("fatal-evidence-slot-1.txt")).unwrap();
        assert!(artifact.starts_with("bm-fatal-evidence v1\n"));
        assert!(artifact.contains("fatal_error=prior ALT invalid lookup index"));
        assert!(artifact.contains(&format!("fatal_tx_wincode_hex={}", hex(&tx_bytes))));
        assert!(artifact.contains(&format!(
            "fatal_referenced_table_scratch={table} unavailable=poisoned_or_panicked"
        )));
        assert!(artifact.contains(&format!("DELTA {table} slot=1 lamports=42")));
        assert!(artifact.contains("hot_index_end"));
        assert!(artifact.contains("delta_index_end"));
        // Diagnostics must not clear poison or make execution tolerate it.
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                scratch.get(&table, 2).unwrap();
            }))
            .is_err()
        );
        drop(scratch);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// P0-1 fatal-evidence quarantine: a captured failing transaction plus the
    /// hot and delta tier indexes land in one sidecar file, and the capture is
    /// first-wins. The store is marked dirty and never reopened.
    #[test]
    fn fatal_evidence_artifact_captures_tx_hot_and_delta() {
        let (driver, _cache, _worker, dir) = stake_cache_test_driver();

        let first = FatalTxCapture {
            slot: 77,
            entry_index: 3,
            signature: Some(solana_signature::Signature::from([7u8; 64])),
            error: "Transaction loads an address table account that doesn't exist".into(),
            tx_bytes: vec![0xde, 0xad, 0xbe, 0xef],
            referenced_tables: vec![Pubkey::new_unique()],
        };
        driver.record_fatal_tx(first);
        // A later capture must not overwrite the first.
        driver.record_fatal_tx(FatalTxCapture {
            slot: 99,
            entry_index: 0,
            signature: None,
            error: "second".into(),
            tx_bytes: Vec::new(),
            referenced_tables: Vec::new(),
        });

        // One already-durable write, one queued sealed write, and one unsealed
        // hot write exercise all evidence tiers plus the flush FIFO barrier.
        let delta_key = Pubkey::new_unique();
        driver
            .store
            .base()
            .commit_slot(
                2,
                &[AccountWrite {
                    pubkey: delta_key,
                    lamports: 42,
                    rent_epoch: 0,
                    owner: Pubkey::new_unique(),
                    executable: false,
                    data: b"delta",
                }],
                &[],
                None,
            )
            .unwrap();
        let sealed_key = Pubkey::new_unique();
        driver
            .store
            .stage_commit(
                77,
                vec![(
                    sealed_key,
                    AccountSharedData::new(77, 4, &Pubkey::new_unique()),
                )],
            )
            .unwrap();
        driver.store.seal_slot(77).unwrap();
        let hot_key = Pubkey::new_unique();
        driver
            .store
            .stage_commit(
                78,
                vec![(
                    hot_key,
                    AccountSharedData::new(1234, 8, &Pubkey::new_unique()),
                )],
            )
            .unwrap();

        let evidence_dir = std::env::temp_dir().join(format!(
            "bm-replay-fatal-evidence-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&evidence_dir).unwrap();
        driver.set_fatal_evidence_dir(evidence_dir.clone());
        driver.capture_fatal_evidence();

        let path = evidence_dir.join("fatal-evidence-slot-1.txt");
        let artifact = std::fs::read_to_string(&path).unwrap();
        assert!(artifact.starts_with("bm-fatal-evidence v1\n"));
        assert!(artifact.contains("fatal_slot=77"));
        assert!(artifact.contains("fatal_entry_index=3"));
        assert!(artifact.contains("fatal_error=Transaction loads an address table"));
        assert!(artifact.contains("fatal_tx_wincode_hex=deadbeef"));
        assert!(artifact.contains("fatal_referenced_table="));
        assert!(artifact.contains("fatal_signature="));
        // First-wins: the second capture's slot must not appear.
        assert!(!artifact.contains("fatal_slot=99"));
        // Hot tier (unsealed) and durable delta both indexed.
        assert!(artifact.contains(&format!("HOT {hot_key} slot=78")));
        assert!(artifact.contains(&format!("DELTA {delta_key} slot=2 lamports=42")));
        assert!(artifact.contains(&format!("DELTA {sealed_key} slot=77 lamports=77")));
        assert!(artifact.contains("delta_index_end"));

        std::fs::remove_dir_all(&evidence_dir).ok();
        std::fs::remove_dir_all(&dir).ok();
    }
}
