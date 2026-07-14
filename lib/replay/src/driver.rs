use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Instant;

use agave_feature_set::{
    FeatureSet, limit_instruction_accounts, raise_cpi_nesting_limit_to_8,
    relax_intrabatch_account_locks,
};
use agave_reserved_account_keys::ReservedAccountKeys;
use rayon::prelude::*;
use solana_account::{AccountSharedData, ReadableAccount, WritableAccount, accounts_equal};
use solana_builtins::BUILTINS;
use solana_clock::{Clock, MAX_PROCESSING_AGE, Slot, UnixTimestamp};
use solana_compute_budget::compute_budget::ComputeBudget;
use solana_compute_budget_instruction::compute_budget_instruction_details::ComputeBudgetInstructionDetails;
use solana_epoch_rewards::EpochRewards;
use solana_epoch_schedule::EpochSchedule;
use solana_fee::{FeeFeatures, calculate_fee_details};
use solana_fee_structure::FeeDetails;
use solana_hash::Hash;
use solana_lattice_hash::lt_hash::LtHash;
use solana_nonce::state::DurableNonce;
use solana_nonce_account::verify_nonce_account;
use solana_program_runtime::loaded_programs::{
    BlockRelation, ForkGraph, ProgramRuntimeEnvironment, ProgramRuntimeEnvironments,
};
use solana_program_runtime::program_cache_entry::{
    DELAY_VISIBILITY_SLOT_OFFSET, ProgramCacheEntry,
};
use solana_pubkey::Pubkey;
use solana_sdk_ids::{incinerator, sysvar};
use solana_slot_hashes::SlotHashes;
use solana_slot_history::SlotHistory;
use solana_stake_interface::stake_history::StakeHistory;
use solana_stake_interface::state::StakeStateV2;
use solana_svm::{
    account_loader::{CheckedTransactionDetails, TransactionCheckResult},
    transaction_processing_result::ProcessedTransaction,
    transaction_processor::{
        ExecutionRecordingConfig, TransactionBatchProcessor, TransactionProcessingConfig,
        TransactionProcessingEnvironment,
    },
};
use solana_svm_feature_set::SVMFeatureSet;
use solana_svm_transaction::svm_message::{SVMMessage, SVMStaticMessage};
use solana_svm_type_overrides::sync::{Arc as SvmArc, RwLock as SvmRwLock};
use solana_syscalls::create_program_runtime_environment;
use solana_transaction::sanitized::SanitizedTransaction;
use solana_transaction_error::TransactionError;
use solana_vote::vote_account::VoteAccount;

use crate::alt::StoreAddressLoader;
use crate::bankhash::{self, AccountsLtHash};
use crate::callback::StoreCallback;
use crate::features;
use crate::fees::{self, FeeCollector};
use crate::overlay::{OverlayError, OverlayStore};
use crate::sysvars::{MAX_RECENT_BLOCKHASHES, SlotSysvars, parse_recent_blockhashes};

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

/// Manifest-derived inputs that enable bit-identical bank-hash tracking.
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
    pub leaders: Arc<HashMap<Slot, Pubkey>>,
    /// Manifest bank `capitalization` (total lamport supply) at the snapshot
    /// slot — the running-supply seed (fee burn ↓ / reward mint ↑ from here).
    pub capitalization: u64,
    /// Manifest bank `block_height` at the snapshot slot — the running
    /// block-height seed (incremented per produced block).
    pub block_height: u64,
    /// Genesis inflation curve + `slots_per_year` from the manifest — the
    /// epoch-boundary inflation-reward total (`bank.rs:2526`) depends on both.
    pub inflation: solana_inflation::Inflation,
    pub slots_per_year: f64,
    /// The real blockhash-validity window from the manifest's `blockhash_queue`
    /// (newest-first, `age <= MAX_PROCESSING_AGE` => 151 hashes). Seeds the
    /// check-stage recency window. The deprecated recent_blockhashes sysvar only
    /// exposes the newest 150, so it is missing the oldest valid (age-150) hash —
    /// which wrongly rejects the handful of txs referencing it on the first
    /// replayed slot. Must come from the queue, not the sysvar.
    pub recent_blockhashes: Vec<Hash>,
}

/// Reconstructs a forward driver from a persisted resume checkpoint. The
/// lattice/chain/window come from the store's checkpoint blobs (written
/// atomically with the accounts at the resume slot); epoch stakes, leaders, and
/// `ns_per_slot` still come from the kept manifest (valid within the resume's
/// single epoch). No `self_check` runs — it validates the manifest snapshot
/// seed, which is irrelevant when seeding from a persisted checkpoint.
pub struct ResumeSeed {
    /// The durable checkpoint slot (== store `bank_slot`); replay resumes at its
    /// first child.
    pub resume_slot: Slot,
    /// Persisted lattice accumulator (2048 little-endian bytes).
    pub accounts_lt_hash_bytes: Vec<u8>,
    /// Persisted serialized parent-hash chain (`HashMap<Slot, Hash>`).
    pub bank_hashes_bytes: Vec<u8>,
    /// Persisted serialized blockhash-validity window (`VecDeque<Hash>`).
    pub recent_blockhashes_bytes: Vec<u8>,
    /// `ns_per_slot` from the manifest's bank timing.
    pub ns_per_slot: u128,
    /// `ticks_per_slot` / `hashes_per_tick` from the manifest's genesis PoH
    /// config (kept manifest is valid within the resume's single epoch).
    pub ticks_per_slot: u64,
    pub hashes_per_tick: Option<u64>,
    /// Frozen per-epoch vote stake weighting, keyed by vote pubkey.
    pub epoch_stakes: HashMap<Pubkey, (u64, ())>,
    /// Slot → leader identity pubkey (the fee-deposit recipient).
    pub leaders: Arc<HashMap<Slot, Pubkey>>,
    /// Running `capitalization` + `block_height` at the RESUME slot, restored
    /// from the checkpoint's mandatory `running_state` blob.
    pub running_state: (u64, u64),
    /// Genesis inflation curve + `slots_per_year` (kept manifest, epoch-constant).
    pub inflation: solana_inflation::Inflation,
    pub slots_per_year: f64,
}

/// Validate the opaque replay checkpoint blobs before driver construction. The
/// blockhash window is inspected but never normalized, truncated, or reordered;
/// a valid resume restores the exact persisted window.
pub fn validate_resume_checkpoint_blobs(
    resume_slot: Slot,
    accounts_lt_hash_bytes: &[u8],
    bank_hashes_bytes: &[u8],
    recent_blockhashes_bytes: &[u8],
    block_height: u64,
    recent_blockhashes_sysvar_data: &[u8],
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
    let max_window_len_u64 = u64::try_from(max_window_len)
        .map_err(|_| "maximum recent-blockhash window length does not fit u64".to_string())?;
    let expected_window_len =
        usize::try_from(block_height.saturating_add(1).min(max_window_len_u64)).map_err(|_| {
            "expected recent-blockhash window length does not fit usize".to_string()
        })?;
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
    if sysvar_entries.len() != expected_sysvar_len {
        return Err(format!(
            "RecentBlockhashes sysvar has {} entries; expected {expected_sysvar_len} at block \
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
}

/// Per-epoch + running state for bit-identical bank-hash tracking.
struct BankHashState {
    /// Cumulative accounts lattice hash, mixed incrementally each slot.
    accumulator: AccountsLtHash,
    /// slot → bank hash (the verified-or-computed chain). Seeded with the
    /// snapshot slot's manifest hash; each finalized slot inserts its own.
    bank_hashes: HashMap<Slot, Hash>,
    epoch_stakes: HashMap<Pubkey, (u64, ())>,
    leaders: Arc<HashMap<Slot, Pubkey>>,
    /// WS1: resident `vote_pubkey -> (last_voted_slot, timestamp)` map, seeded
    /// once from the store's vote accounts and updated in commit order from
    /// vote-program writes at each freeze. Makes `gather_recent_timestamps` a
    /// pure in-RAM filter — no per-slot ~2k-vote-account store scan (the
    /// `prepare_slot` regression, docs/design/bounded-slab-delta.md WS1).
    /// Byte-identical to a fresh store scan: it mirrors committed writes in
    /// replay order, never the ahead-of-frontier vote harvest.
    vote_timestamps: HashMap<Pubkey, (Slot, UnixTimestamp)>,
    // --- reset every slot in `prepare_slot` ---
    fee_collector: FeeCollector,
    signature_count: u64,
    /// Pubkeys written during the current slot — used to decide whether the
    /// incinerator was credited (and must be zeroed at freeze).
    touched: HashSet<Pubkey>,
    /// W1 deferred-lattice state for the current slot (agave
    /// `calculate_delta_lt_hash`). `slot_initial` is each modified account's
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
}

/// The frozen stakes + leader identities for one epoch, produced by an
/// [`EpochSource`] at a boundary. `vote_stakes` mirrors the `(vote_pubkey ->
/// (stake, ()))` shape the driver keeps for stake-weighted timestamp + the
/// oracle/fork-choice denominator; `leaders` is the slot → leader-identity map
/// for that epoch's slot range (the fee-deposit recipients).
pub struct EpochStakes {
    pub vote_stakes: HashMap<Pubkey, (u64, ())>,
    pub total_stake: u64,
    pub leaders: HashMap<Slot, Pubkey>,
}

/// Supplies the per-epoch stakes/leaders the driver needs to cross an epoch
/// boundary, and extends shred sigverify so the new epoch's shreds verify.
/// Implemented by the binary (`ManifestEpochSource`): it reads ONLY the frozen
/// `versioned_epoch_stakes` the manifest carries — recomputing later epochs from
/// the store is the unimplemented E4 line (`epoch_stakes` returns `None` beyond
/// the manifest, and the feed clean-halts). Kept as a trait so `lib/replay`
/// stays free of the manifest + shred-stage wiring.
pub trait EpochSource: Send + Sync {
    /// Frozen stakes + leaders for `epoch`, or `None` when unavailable (beyond
    /// what the manifest bootstraps and not yet recomputable) — the driver then
    /// declines to advance and the feed clean-halts.
    fn epoch_stakes(&self, epoch: u64) -> Option<EpochStakes>;
    /// The FROZEN vote accounts (keyed by vote pubkey) for `epoch` — agave's
    /// `EpochStakes(epoch).stakes().vote_accounts()`. Their `commission` field is
    /// the value as of that epoch-stake's computation (the START of epoch-1), which
    /// is exactly the lagged commission `delay_commission_updates` splits rewards
    /// with (`begin_partitioned_rewards`). `None` when the manifest doesn't carry
    /// `epoch`. Returns raw accounts (parsed to `VoteAccount` at the call site) so
    /// this trait stays free of `solana_vote`.
    fn epoch_vote_accounts(&self, epoch: u64) -> Option<HashMap<Pubkey, AccountSharedData>>;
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
    /// Total active stake for this epoch (the manifest's `versioned_epoch_stakes`
    /// total). Feeds `TransactionProcessingEnvironment` so the `sol_get_epoch_stake`
    /// syscall sees a real value, not 0.
    epoch_total_stake: u64,
    /// On-chain Rent for this epoch. On mainnet-beta this equals the genesis
    /// default byte-for-byte; it only moves if a rent-changing feature activates.
    rent: solana_rent::Rent,
}

pub struct ReplayDriver {
    pub store: Arc<OverlayStore>,
    /// Behind an `RwLock` so a group of entries can execute concurrently under a
    /// shared read lock (the global program cache is itself an internal
    /// `RwLock`, exactly as agave shares it across `par_iter`). The write lock is
    /// taken only by `prepare_slot`'s `new_from` swap — the processor's internal
    /// (slot, epoch) is private and only advanceable by replacing the whole
    /// processor (keeping the program cache via `Arc`). That swap runs before any
    /// of the slot's entries execute, so it never overlaps a group execute.
    pub processor: RwLock<TransactionBatchProcessor<SingleForkGraph>>,
    pub fork_graph: SvmArc<SvmRwLock<SingleForkGraph>>,
    /// Epoch-scoped state (`FeatureSet`, sanitize params, `epoch_total_stake`,
    /// `rent`, epoch number), swapped atomically at an epoch boundary. Readers go
    /// through `epoch_ctx()`; intra-epoch it never changes.
    epoch: RwLock<Arc<EpochContext>>,
    /// Source of the next epoch's frozen stakes + leaders, and the hook that
    /// extends shred sigverify at a boundary. Wired by the binary before the feed
    /// starts (`set_epoch_source`); `None` means "no epoch-advance support", so
    /// `advance_epoch` returns false and the feed clean-halts at the boundary
    /// (the pre-epoch-boundary behavior).
    epoch_source: Option<Arc<dyn EpochSource>>,
    epoch_schedule: EpochSchedule,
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
    /// Genesis inflation curve + `slots_per_year`, epoch-constant, for the
    /// epoch-boundary reward total (`rewards::inflation_validator_rewards`).
    inflation: solana_inflation::Inflation,
    slots_per_year: f64,
    /// Partitioned-epoch-reward machine state (agave `EpochRewardStatus`):
    /// `Inactive` between epochs, `Active` while a boundary's rewards are being
    /// distributed block-by-block. Only the feed thread touches it (Mutex for
    /// interior mutability under `&self`).
    reward_status: Mutex<crate::rewards::RewardStatus>,
    /// Genesis PoH constants for `verify_ticks` (agave `blockstore_processor.rs`
    /// `verify_ticks:1090`). Constant intra-epoch, from the manifest.
    ticks_per_slot: u64,
    hashes_per_tick: Option<u64>,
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
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ApplyWritesProfile {
    pub(crate) ns: u64,
    pub(crate) calls: u64,
    pub(crate) staged_writes: u64,
}

/// What one entry's execution produced, returned by `execute_entry` for the
/// caller to commit in order. It holds no borrow of the driver's shared mutable
/// state (no bank-hash accumulator, no overlay staging), so a group of mutually
/// non-conflicting entries can be produced concurrently and committed afterwards
/// — the structural basis for multicore replay.
pub(crate) struct EntryExec {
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
    pub fn new(
        store: Arc<OverlayStore>,
        clock: Clock,
        epoch_schedule: EpochSchedule,
        epoch_total_stake: u64,
        seed: DriverSeed,
    ) -> Self {
        let slot = clock.slot;
        let epoch = clock.epoch;

        // Real features active at the snapshot epoch — `all_enabled` would
        // activate not-yet-live features and diverge execution from the cluster.
        let feature_set = features::active_feature_set(&store, slot);
        let svm_feature_set = feature_set.runtime_features();

        // Sanitize params from the real feature set (agave bank.rs:5060-5099):
        // empty reserved keys / hardcoded `true` flags would diverge sanitize.
        let sanitize = derive_sanitize(&feature_set);
        // Shared with the epoch-boundary swap so both stay byte-identical.
        let (program_runtime_environment, compute_budget) = build_runtime(&svm_feature_set);

        let fork_graph = SvmArc::new(SvmRwLock::new(SingleForkGraph));
        let mut processor =
            TransactionBatchProcessor::<SingleForkGraph>::new_uninitialized(slot, epoch);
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

        let ns_per_slot = seed.ns_per_slot();
        let ticks_per_slot = seed.ticks_per_slot();
        let hashes_per_tick = seed.hashes_per_tick();
        // Running supply + block height (fee burn ↓ / reward mint ↑; per-block).
        let (capitalization, block_height) = seed.running_state();
        let (inflation, slots_per_year) = seed.inflation();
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
        let sysvars = SlotSysvars::new(
            clock,
            read_sysvar_account(&store, &sysvar::clock::id()),
            read_sysvar::<SlotHashes>(&store, &sysvar::slot_hashes::id()),
            read_sysvar_account(&store, &sysvar::slot_hashes::id()),
            read_sysvar::<SlotHistory>(&store, &sysvar::slot_history::id()),
            read_sysvar_account(&store, &sysvar::slot_history::id()),
            recent_blockhashes_account,
            epoch_schedule.clone(),
            ns_per_slot,
        );

        let bankhash = match seed {
            DriverSeed::Manifest(seed) => {
                let seed = *seed;
                let accumulator = AccountsLtHash::from_seed(seed.accounts_lt_hash);
                self_check(&accumulator, &seed);
                let mut bank_hashes = HashMap::new();
                bank_hashes.insert(seed.snapshot_slot, seed.bank_hash);
                let vote_timestamps = seed_vote_timestamps(&store, &seed.epoch_stakes);
                BankHashState {
                    accumulator,
                    bank_hashes,
                    epoch_stakes: seed.epoch_stakes,
                    leaders: seed.leaders,
                    vote_timestamps,
                    fee_collector: FeeCollector::default(),
                    signature_count: 0,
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
                let vote_timestamps = seed_vote_timestamps(&store, &resume.epoch_stakes);
                BankHashState {
                    accumulator,
                    bank_hashes,
                    epoch_stakes: resume.epoch_stakes,
                    leaders: resume.leaders,
                    vote_timestamps,
                    fee_collector: FeeCollector::default(),
                    signature_count: 0,
                    touched: HashSet::new(),
                    slot_initial: HashMap::new(),
                    slot_final: HashMap::new(),
                }
            }
        };

        let epoch_ctx = EpochContext {
            epoch,
            feature_set: Arc::new(feature_set),
            svm_feature_set,
            sanitize: Arc::new(sanitize),
            epoch_total_stake,
            rent,
        };

        Self {
            store,
            processor: RwLock::new(processor),
            fork_graph,
            epoch: RwLock::new(Arc::new(epoch_ctx)),
            epoch_source: None,
            epoch_schedule,
            capitalization: AtomicU64::new(capitalization),
            block_height: AtomicU64::new(block_height),
            inflation,
            slots_per_year,
            reward_status: Mutex::new(crate::rewards::RewardStatus::Inactive),
            ticks_per_slot,
            hashes_per_tick,
            slot: AtomicU64::new(slot),
            sysvars: Mutex::new(sysvars),
            bankhash: Mutex::new(bankhash),
            vote_timestamp_ns: AtomicU64::new(0),
            recent_blockhashes: Mutex::new(recent_blockhashes),
        }
    }

    /// Wire the epoch-advance source before the feed starts (single-threaded
    /// setup). NOTE (P0-6 containment): the feed no longer calls `advance_epoch`
    /// at all — it halts cleanly BEFORE any boundary attempt (no boundary bank
    /// hash has ever matched). The source stays wired for the future `wip-epoch`
    /// line, which re-enables the advance once the boundary write set is complete.
    pub fn set_epoch_source(&mut self, source: Arc<dyn EpochSource>) {
        self.epoch_source = Some(source);
    }

    /// Cross into `new_epoch`: recompute all epoch-scoped state (feature set,
    /// sanitize params, runtime environments + builtins, epoch stakes/total,
    /// leaders) and extend shred sigverify, then swap it in atomically. Returns
    /// `false` when the advance is not possible (no source wired, or the source
    /// can't produce the epoch's stakes) — the feed then clean-halts, exactly as
    /// before. Called by the feed BETWEEN slots (no execute in flight), the same
    /// invariant `prepare_slot`'s `new_from` swap relies on.
    ///
    /// NOTE (fidelity): partitioned rewards (E2 incl. the E2b commission
    /// snapshot) are applied, but the boundary write set is still incomplete —
    /// the `StakeHistory` sysvar write is missing (the 1000→1001 live mismatch,
    /// audit P0-6A) and feature-activation writes (E3) are unported, so the
    /// first new-epoch slot's bank hash diverges and the vote oracle halts
    /// fatally. Also P0-6B: this swap rotates DRIVER-internal state only — the
    /// oracle, fork choice, and gossip-tip estimator keep the startup epoch's
    /// stakes (no update API), and the SVM epoch-stake callbacks still return
    /// trait defaults. No epoch-boundary bank hash has ever matched; full
    /// support is the `wip-epoch` line.
    ///
    /// UNCALLED on the core line (P0-6 containment): the feed halts cleanly
    /// BEFORE any boundary attempt (`feed.rs::halt_at_epoch_boundary`) instead
    /// of invoking this. Kept (with its E0–E2 machinery) for `wip-epoch`.
    pub fn advance_epoch(&self, new_epoch: u64) -> bool {
        let Some(source) = self.epoch_source.clone() else {
            return false;
        };
        let Some(stakes) = source.epoch_stakes(new_epoch) else {
            return false;
        };

        let first_slot = self.epoch_schedule.get_first_slot_in_epoch(new_epoch);
        // Real feature set as of the new epoch's first slot. Feature ACTIVATION
        // writes at the boundary are Phase 3; here we recompute from the store's
        // current feature accounts (the pre-activation baseline), which is correct
        // for every feature already active at the snapshot.
        let feature_set = features::active_feature_set(&self.store, first_slot);
        let svm_feature_set = feature_set.runtime_features();
        let sanitize = derive_sanitize(&feature_set);

        // Rebuild the processor's runtime environment + builtins for the new
        // feature set (a feature activating at the boundary can change syscall
        // registration / builtin gating). The write lock is safe here: the feed
        // calls this between slots, with no group executing.
        let (environment, compute_budget) = build_runtime(&svm_feature_set);
        {
            let mut proc = self.processor.write().unwrap();
            proc.program_runtime_environment = environment;
            proc.set_execution_cost(compute_budget.to_cost());
            register_builtins(&proc, &feature_set);
        }

        // Update replay-side epoch stakes, reseed the WS1 vote-timestamp map for
        // the new epoch's vote set, and extend the fee-recipient leader map.
        {
            let vote_timestamps = seed_vote_timestamps(&self.store, &stakes.vote_stakes);
            let mut bh = lock_recover(&self.bankhash);
            bh.epoch_stakes = stakes.vote_stakes;
            bh.vote_timestamps = vote_timestamps;
            let mut leaders = (*bh.leaders).clone();
            leaders.extend(stakes.leaders);
            bh.leaders = Arc::new(leaders);
        }

        // `rent` is carried forward: it moves only if a rent-changing feature
        // activates (handled with the other feature-activation writes in Phase 3),
        // a no-op on current mainnet.
        let rent = self.epoch_ctx().rent.clone();
        let ctx = EpochContext {
            epoch: new_epoch,
            feature_set: Arc::new(feature_set),
            svm_feature_set,
            sanitize: Arc::new(sanitize),
            epoch_total_stake: stakes.total_stake,
            rent,
        };
        *self.epoch.write().unwrap() = Arc::new(ctx);

        // Now that replay understands the epoch, let its shreds verify.
        source.extend_sigverify(new_epoch);

        tracing::info!(
            new_epoch,
            first_slot,
            epoch_total_stake = self.epoch_ctx().epoch_total_stake,
            "advanced replay across the epoch boundary",
        );
        true
    }

    /// Clone the current epoch context (a cheap `Arc` bump). Readers use this so
    /// concurrent handler-thread executes never contend on the epoch lock; the
    /// boundary swap takes the write lock between slots.
    fn epoch_ctx(&self) -> Arc<EpochContext> {
        self.epoch.read().unwrap().clone()
    }

    /// Current running total lamport supply (capitalization).
    pub fn capitalization(&self) -> u64 {
        self.capitalization.load(Ordering::Relaxed)
    }

    /// Current running block height (produced blocks since genesis).
    pub fn block_height(&self) -> u64 {
        self.block_height.load(Ordering::Relaxed)
    }

    /// Cumulative WS1 vote-timestamp-filter nanoseconds since the last call,
    /// swapped to 0. Emitted at the feed's metrics cadence.
    pub fn take_vote_timestamp_ns(&self) -> u64 {
        self.vote_timestamp_ns.swap(0, Ordering::Relaxed)
    }

    /// Sanitize parameters derived from the real active feature set (reserved
    /// keys + instruction-limit flags), consumed by the feed's transaction
    /// sanitization so it matches agave's replay sanitize call site.
    pub fn sanitize_params(&self) -> Arc<SanitizeParams> {
        self.epoch_ctx().sanitize.clone()
    }

    /// Genesis PoH constants for agave's `verify_ticks` (`ticks_per_slot`,
    /// `hashes_per_tick`). Constant intra-epoch.
    pub fn tick_params(&self) -> (u64, Option<u64>) {
        (self.ticks_per_slot, self.hashes_per_tick)
    }

    /// If `slot` falls in an epoch AFTER the one bm was built for, return that
    /// epoch — bm cannot replay it (the leader schedule / `FeatureSet` /
    /// `epoch_stakes` / `rent` are frozen for the snapshot epoch, so its shreds
    /// won't even sigverify). `None` means the slot is within the supported epoch.
    /// The feed uses this to halt CLEANLY at an epoch boundary instead of wedging.
    pub fn epoch_beyond_support(&self, slot: Slot) -> Option<u64> {
        let epoch = self.epoch_schedule.get_epoch(slot);
        (epoch > self.epoch_ctx().epoch).then_some(epoch)
    }

    /// Build an ALT loader for `slot` (== agave's `ancestors.max_slot()`),
    /// snapshotting the current SlotHashes sysvar (synthesized by `prepare_slot`)
    /// so the table activation/cooldown checks see the right slot state. Built
    /// once per slot; the `Arc<SlotHashes>` makes per-tx clones cheap.
    pub fn address_loader(&self, slot: Slot) -> StoreAddressLoader {
        let slot_hashes = Arc::new(self.sysvars.lock().unwrap().slot_hashes_snapshot());
        StoreAddressLoader::new(self.store.clone(), slot, slot_hashes)
    }

    pub fn current_slot(&self) -> Slot {
        self.slot.load(Ordering::Relaxed)
    }

    pub fn set_slot(&self, slot: Slot) {
        self.slot.store(slot, Ordering::Relaxed);
    }

    /// The bank hash at the chain head (highest chained slot), so the feed seeds
    /// its oracle from the slot replay resumes at. On a pristine start the chain
    /// holds exactly the snapshot slot, so the head IS the snapshot slot + its
    /// manifest hash; on resume it is the checkpoint slot + its persisted hash.
    /// Cluster votes (which lag, near the tip) cross-check against this head.
    pub fn chain_head(&self) -> (Slot, Hash) {
        let bh = lock_recover(&self.bankhash);
        bh.bank_hashes
            .iter()
            .max_by_key(|(s, _)| **s)
            .map(|(s, h)| (*s, *h))
            .expect("bank-hash chain is seeded with at least the snapshot/checkpoint slot")
    }

    /// Frozen `(vote_pubkey → delegated_stake)` + total active stake for the
    /// snapshot epoch, feeding the oracle's + fork choice's stake-weighted
    /// DUPLICATE_THRESHOLD check. The total is the manifest's frozen
    /// `epoch_total_stake`, the same denominator agave uses for duplicate
    /// confirmation.
    pub fn epoch_stake_weights(&self) -> (HashMap<Pubkey, u64>, u64) {
        let bh = lock_recover(&self.bankhash);
        let weights = bh
            .epoch_stakes
            .iter()
            .map(|(vote_pubkey, (stake, _))| (*vote_pubkey, *stake))
            .collect();
        (weights, self.epoch_ctx().epoch_total_stake)
    }

    /// Synthesize the per-slot sysvars for `slot`, mix them into the lattice,
    /// advance the SVM processor to this slot, and refresh the sysvar cache —
    /// BEFORE the slot's transactions execute (mirrors agave's
    /// `prepare_for_block_execution` / sysvar updates in `new_from_parent`).
    pub fn prepare_slot(&self, slot: Slot, parent_slot: Slot) -> Result<(), OverlayError> {
        let writes = self.advance_sysvars(slot, parent_slot);
        // Non-SVM sysvar writes: no `inspect_account` capture, so the parent
        // value comes from `store.get` (a handful per slot).
        self.apply_writes(slot, writes, None)?;

        // Epoch-boundary partitioned rewards (agave `process_new_epoch`'s
        // `begin_partitioned_rewards` + `distribute_partitioned_epoch_rewards`, run
        // in `_new_from_parent` BEFORE the slot's txs). At the first slot of a new
        // epoch, compute + pay commissions + create the EpochRewards sysvar; then
        // every block pays one partition. Reward writes fold into THIS slot's
        // lattice delta (order-independent), read pre-tx account state. The epoch
        // context was already swapped to the new epoch by the feed's
        // `advance_epoch` (which also extended shred sigverify — a precondition for
        // the boundary block to have arrived at all).
        let epoch = self.epoch_schedule.get_epoch(slot);
        let parent_epoch = self.epoch_schedule.get_epoch(parent_slot);
        if epoch > parent_epoch {
            self.begin_partitioned_rewards(parent_epoch, slot)?;
        }
        self.distribute_partitioned_epoch_rewards(slot)?;

        // Advance the SVM processor's internal (slot, epoch) to this slot. The
        // processor's slot is private and set once at construction, so the only
        // way to move it forward (keeping the shared program cache via Arc) is to
        // rebuild via `new_from`. Without this the bpf-loader deploy/upgrade
        // path's `assert_eq!(clock.slot, program_cache_for_tx_batch.slot())`
        // panics, and the program cache's effective-slot gating stays frozen.
        {
            let mut guard = self.processor.write().unwrap();
            let advanced = guard.new_from(slot, epoch);
            *guard = advanced;
        }
        self.refresh_sysvar_cache();
        Ok(())
    }

    /// agave `get_inflation_num_slots` (`bank.rs:2492-2501`): slots from the
    /// normalized inflation-start to the first slot of the current epoch.
    fn inflation_num_slots(&self, feature_set: &FeatureSet, current_epoch: u64) -> u64 {
        let mut slots: Vec<u64> = feature_set
            .full_inflation_features_enabled()
            .iter()
            .filter_map(|id| feature_set.activated_slot(id))
            .collect();
        slots.sort_unstable();
        let inflation_activation_slot = slots.first().copied().unwrap_or_else(|| {
            feature_set
                .activated_slot(&agave_feature_set::pico_inflation::id())
                .unwrap_or(0)
        });
        let inflation_start_slot = self.epoch_schedule.get_first_slot_in_epoch(
            self.epoch_schedule
                .get_epoch(inflation_activation_slot)
                .saturating_sub(1),
        );
        self.epoch_schedule
            .get_first_slot_in_epoch(current_epoch)
            .saturating_sub(inflation_start_slot)
    }

    /// Build the `EpochRewards` sysvar account bytes — mirrors agave's
    /// `create_account` (bincode-serialize into a zero-filled buffer, sysvar
    /// owner, lamports = `max(rent_min(len), inherited)`).
    fn build_epoch_rewards_account(&self, epoch_rewards: &EpochRewards) -> AccountSharedData {
        let serialized = bincode::serialize(epoch_rewards).expect("serialize EpochRewards");
        let template = read_sysvar_account(&self.store, &sysvar::epoch_rewards::id());
        let inherited_lamports = template.lamports().max(1);
        let lamports = self
            .epoch_ctx()
            .rent
            .minimum_balance(serialized.len())
            .max(inherited_lamports);
        let mut account = AccountSharedData::new(lamports, serialized.len(), &sysvar::id());
        account.set_data_from_slice(&serialized);
        account
    }

    /// agave `begin_partitioned_rewards` (`calculation.rs:107`): at the first slot
    /// of a new epoch, compute inflation rewards for `rewarded_epoch`, pay
    /// vote/commission accounts immediately, create the `EpochRewards` sysvar, and
    /// record the per-stake rewards for block-by-block distribution.
    ///
    /// NOTE (pending live 999+ boundary validation): when `delay_commission_updates`
    /// is active, the commission comes from the E2b prior-epoch snapshot below
    /// (`snapshot → rewarded → live` fallback, agave `calculation.rs:487-501`);
    /// points always use the live vote state (`calculation.rs:507`).
    fn begin_partitioned_rewards(
        &self,
        rewarded_epoch: u64,
        boundary_slot: Slot,
    ) -> Result<(), OverlayError> {
        use crate::rewards::{
            self, ActiveRewards, DelegatedVoteState, PointValue, RewardStatus, StakeRewardItem,
        };
        use solana_vote::vote_account::VoteAccount;

        let ec = self.epoch_ctx();
        let feature_set = ec.feature_set.clone();
        let stake_id = solana_sdk_ids::stake::id();
        let vote_id = solana_sdk_ids::vote::id();

        // Fidelity guard (fail loud, never silently diverge): agave's
        // `filter_stake_delegations` (SIMD, `stake_minimum_delegation_for_rewards`)
        // drops sub-`max(min_delegation,1 SOL)` stakes from rewards
        // (calculation.rs:379) — NOT ported here. Verified INACTIVE on mainnet
        // through the epoch-998 boundary (num_partitions=304 == on-chain implies
        // the full unfiltered stake set), and features never deactivate. If it ever
        // activates the reward calc below would produce a wrong bank hash — halt
        // instead, exactly as agave aborts on divergence.
        assert!(
            !feature_set.is_active(&agave_feature_set::stake_minimum_delegation_for_rewards::id()),
            "stake_minimum_delegation_for_rewards active — filter_stake_delegations \
             not ported; reward calc would diverge (agave calculation.rs:379)"
        );

        // Enumerate every stake + vote account as of the end of the rewarded epoch.
        let accounts = self.store.accounts_by_owner(&[stake_id, vote_id])?;
        let mut vote_accounts: HashMap<Pubkey, VoteAccount> = HashMap::new();
        let mut stake_accounts: Vec<(Pubkey, StakeStateV2)> = Vec::new();
        for (pk, acct) in accounts {
            if acct.owner() == &vote_id {
                if let Ok(va) = VoteAccount::try_from(acct) {
                    vote_accounts.insert(pk, va);
                }
            } else if let Ok(state) = bincode::deserialize::<StakeStateV2>(acct.data()) {
                stake_accounts.push((pk, state));
            }
        }

        let stake_history = read_sysvar::<StakeHistory>(&self.store, &sysvar::stake_history::id());
        let new_rate = feature_set.new_warmup_cooldown_rate_epoch(&self.epoch_schedule);
        let commission_in_bps =
            feature_set.is_active(&agave_feature_set::commission_rate_in_basis_points::id());

        // E2b — `delay_commission_updates` (agave calculation.rs:487-492). When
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
            // Snapshot(rewarded_epoch) is REQUIRED: absent it, every vote would
            // fall through to the live commission (== the inactive behavior) and
            // the bank hash would diverge. Fail loud instead, exactly as agave
            // aborts on divergence.
            let source = self.epoch_source.as_ref().unwrap_or_else(|| {
                panic!(
                    "delay_commission_updates active but no EpochSource wired — cannot \
                     source the prior-epoch commission snapshot (agave calculation.rs:487)"
                )
            });
            let commissions_for = |epoch: u64| -> Option<HashMap<Pubkey, u16>> {
                let accounts = source.epoch_vote_accounts(epoch)?;
                Some(
                    accounts
                        .into_iter()
                        .filter_map(|(pk, acct)| {
                            let va = VoteAccount::try_from(acct).ok()?;
                            Some((
                                pk,
                                rewards::commission_bps(va.vote_state_view(), commission_in_bps),
                            ))
                        })
                        .collect(),
                )
            };
            let snapshot = commissions_for(rewarded_epoch).unwrap_or_else(|| {
                panic!(
                    "delay_commission_updates active but manifest lacks epoch-stakes for \
                     rewarded_epoch {rewarded_epoch} — cannot source the commission snapshot \
                     (agave calculation.rs:487)"
                )
            });
            // `rewarded_epoch+1` is the fallback tier; best-effort (agave falls to
            // the live vote state per-account when it's absent too).
            let rewarded = commissions_for(rewarded_epoch + 1).unwrap_or_default();
            (snapshot, rewarded)
        } else {
            (HashMap::new(), HashMap::new())
        };

        // Total points across all stake delegations (agave
        // calculate_reward_points_partitioned).
        let mut total_points: u128 = 0;
        for (_pk, state) in &stake_accounts {
            let StakeStateV2::Stake(_m, stake, _f) = state else {
                continue;
            };
            let Some(va) = vote_accounts.get(&stake.delegation.voter_pubkey) else {
                continue;
            };
            let dvs = DelegatedVoteState::from(va.vote_state_view());
            total_points += rewards::calculate_points(state, dvs, &stake_history, new_rate);
        }

        // Inflation pool (agave calculate_epoch_inflation_rewards, bank.rs:2511).
        let capitalization = self.capitalization();
        let current_epoch = self.epoch_schedule.get_epoch(boundary_slot);
        let inflation_num_slots = self.inflation_num_slots(&feature_set, current_epoch);
        let slot_in_year =
            rewards::slot_in_year_for_inflation(inflation_num_slots, self.slots_per_year);
        let epoch_dur = rewards::epoch_duration_in_years(
            self.epoch_schedule.get_slots_in_epoch(rewarded_epoch),
            self.slots_per_year,
        );
        let point_value = PointValue {
            rewards: rewards::inflation_validator_rewards(
                &self.inflation,
                capitalization,
                slot_in_year,
                epoch_dur,
            ),
            points: total_points,
        };

        // Redeem each stake: staker reward deferred, voter reward accrued to the
        // vote account's commission (paid now).
        let mut all_stake_rewards: Vec<StakeRewardItem> = Vec::new();
        let mut commissions: HashMap<Pubkey, u64> = HashMap::new();
        for (pk, state) in &stake_accounts {
            let StakeStateV2::Stake(_m, stake, _f) = state else {
                continue;
            };
            let vote_pubkey = stake.delegation.voter_pubkey;
            let Some(va) = vote_accounts.get(&vote_pubkey) else {
                continue;
            };
            let vsv = va.vote_state_view();
            // E2b: with `delay_commission_updates` active, split with the lagged
            // snapshot commission (snapshot → rewarded → live), else the live
            // commission (agave calculation.rs:487-501). The reward MATH below
            // still uses the live `vsv` (agave calculation.rs:507).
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
                rewarded_epoch,
                state,
                cbps,
                dvs,
                &point_value,
                &stake_history,
                new_rate,
            ) else {
                continue;
            };
            if redeemed.voter_rewards > 0 {
                *commissions.entry(vote_pubkey).or_insert(0) += redeemed.voter_rewards;
            }
            // Include EVERY redeemed stake (even a 0-lamport, credits-only update):
            // its Stake state changed, and agave counts it in num_rewards.
            all_stake_rewards.push(StakeRewardItem {
                stake_pubkey: *pk,
                new_stake: redeemed.stake,
                stake_reward: redeemed.staker_rewards,
                commission_bps: cbps,
            });
        }

        // Pay vote/commission accounts immediately + grow capitalization.
        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        let mut total_commissions: u64 = 0;
        for (vote_pubkey, commission) in &commissions {
            let va = vote_accounts
                .get(vote_pubkey)
                .expect("vote account present");
            let mut acct: AccountSharedData = va.clone().into();
            let new_lamports = acct
                .lamports()
                .checked_add(*commission)
                .expect("vote commission credit overflow");
            acct.set_lamports(new_lamports);
            writes.push((*vote_pubkey, acct));
            total_commissions = total_commissions.saturating_add(*commission);
        }
        self.capitalization
            .fetch_add(total_commissions, Ordering::Relaxed);

        // Partition count + distribution schedule (agave get_reward_distribution_num_blocks;
        // mainnet is past warmup so the warmup-forces-1 branch is omitted).
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(current_epoch);
        let num_partitions =
            rewards::reward_distribution_num_blocks(all_stake_rewards.len(), slots_per_epoch)
                as usize;
        // agave (partitioned_epoch_rewards/calculation.rs:118):
        //   distribution_starting_block_height = self.block_height() + REWARD_CALCULATION_NUM_BLOCKS
        // where `REWARD_CALCULATION_NUM_BLOCKS == 1` (mod.rs:28) and `self` is the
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
            .recent_blockhashes
            .lock()
            .unwrap()
            .front()
            .expect("recency window seeded");

        let epoch_rewards = EpochRewards {
            distribution_starting_block_height,
            num_partitions: num_partitions as u64,
            parent_blockhash,
            total_points,
            total_rewards: point_value.rewards,
            distributed_rewards: total_commissions,
            active: true,
        };
        writes.push((
            sysvar::epoch_rewards::id(),
            self.build_epoch_rewards_account(&epoch_rewards),
        ));
        self.apply_writes(boundary_slot, writes, None)?;

        tracing::info!(
            rewarded_epoch,
            boundary_slot,
            stake_rewards = all_stake_rewards.len(),
            num_partitions,
            total_rewards = point_value.rewards,
            total_commissions,
            "begin partitioned epoch rewards",
        );

        *self.reward_status.lock().unwrap() = RewardStatus::Active(ActiveRewards {
            distribution_starting_block_height,
            parent_blockhash,
            num_partitions,
            all_stake_rewards,
            partitions: None,
            total_points,
            total_rewards: point_value.rewards,
            distributed_rewards: total_commissions,
        });
        Ok(())
    }

    /// agave `distribute_partitioned_epoch_rewards` (`distribution.rs:45`): each
    /// block after the boundary, pay one partition of stake accounts (indexed by
    /// block height), advance the sysvar, and on the last block deactivate it.
    fn distribute_partitioned_epoch_rewards(&self, slot: Slot) -> Result<(), OverlayError> {
        use crate::rewards::{self, RewardStatus};

        let mut guard = self.reward_status.lock().unwrap();
        let RewardStatus::Active(active) = &mut *guard else {
            return Ok(());
        };
        // Canonical current-bank block height. bm increments block_height at
        // finalize (agave at construction), so the current bank's height during
        // this pre-execution hook is `block_height() + 1` — the same convention
        // used to set `distribution_starting_block_height` in `begin` above, so
        // the comparison + `partition_index` below match agave
        // (distribution.rs:55-56,110).
        let block_height = self.block_height() + 1;
        if block_height < active.distribution_starting_block_height {
            return Ok(());
        }
        // First distribution block: hash rewards into partitions using the sysvar
        // seed (the boundary bank's last blockhash).
        if active.partitions.is_none() {
            let iter = active
                .all_stake_rewards
                .iter()
                .enumerate()
                .map(|(i, item)| (i, item.stake_pubkey));
            active.partitions = Some(rewards::hash_rewards_into_partitions(
                iter,
                &active.parent_blockhash,
                active.num_partitions,
            ));
        }
        let num_partition_blocks = active.partitions.as_ref().unwrap().len() as u64;
        let distribution_end = active.distribution_starting_block_height + num_partition_blocks;
        let partition_index = (block_height - active.distribution_starting_block_height) as usize;

        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        let mut distributed: u64 = 0;
        if block_height < distribution_end {
            let indices = active.partitions.as_ref().unwrap()[partition_index].clone();
            for idx in indices {
                let item = &active.all_stake_rewards[idx];
                // agave reads the CURRENT stake account (from the StakesCache),
                // adds the reward lamports, and swaps in the pre-computed Stake.
                let Some(overlay) = self.store.get(&item.stake_pubkey)? else {
                    continue; // absent → agave burns it (should never happen)
                };
                let mut acct = overlay.account;
                let Ok(StakeStateV2::Stake(meta, old_stake, flags)) =
                    bincode::deserialize::<StakeStateV2>(acct.data())
                else {
                    continue;
                };
                debug_assert_eq!(
                    old_stake.delegation.stake.saturating_add(item.stake_reward),
                    item.new_stake.delegation.stake,
                    "stake reward assertion (agave distribution.rs:212)"
                );
                let new_lamports = acct
                    .lamports()
                    .checked_add(item.stake_reward)
                    .expect("stake reward credit overflow");
                acct.set_lamports(new_lamports);
                let new_state = StakeStateV2::Stake(meta, item.new_stake, flags);
                acct.set_data_from_slice(
                    &bincode::serialize(&new_state).expect("serialize stake state"),
                );
                writes.push((item.stake_pubkey, acct));
                distributed = distributed.saturating_add(item.stake_reward);
            }
        }
        self.capitalization
            .fetch_add(distributed, Ordering::Relaxed);
        active.distributed_rewards = active.distributed_rewards.saturating_add(distributed);

        let is_last = block_height + 1 >= distribution_end;
        let epoch_rewards = EpochRewards {
            distribution_starting_block_height: active.distribution_starting_block_height,
            num_partitions: active.num_partitions as u64,
            parent_blockhash: active.parent_blockhash,
            total_points: active.total_points,
            total_rewards: active.total_rewards,
            distributed_rewards: active.distributed_rewards,
            active: !is_last,
        };
        writes.push((
            sysvar::epoch_rewards::id(),
            self.build_epoch_rewards_account(&epoch_rewards),
        ));
        self.apply_writes(slot, writes, None)?;
        if is_last {
            *guard = RewardStatus::Inactive;
        }
        Ok(())
    }

    /// Build the bank-construction sysvar writes (SlotHashes + Clock), resetting
    /// the per-slot bank-hash counters in the process.
    fn advance_sysvars(
        &self,
        slot: Slot,
        parent_slot: Slot,
    ) -> Vec<(Pubkey, solana_account::AccountSharedData)> {
        let slots_per_epoch = self.epoch_schedule.slots_per_epoch;
        let mut bh = lock_recover(&self.bankhash);
        let mut sysvars = self.sysvars.lock().unwrap();
        bh.fee_collector.reset();
        bh.signature_count = 0;
        bh.touched.clear();
        // W1: reset the per-slot deferred-lattice capture (mix_slot_delta drains
        // these at the prior freeze; clearing here is the slot-start invariant).
        bh.slot_initial.clear();
        bh.slot_final.clear();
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
        self.vote_timestamp_ns
            .fetch_add(elapsed_ns(vote_ts_start), Ordering::Relaxed);
        sysvars.advance(
            slot,
            parent_slot,
            parent_hash,
            &recent,
            &bh.epoch_stakes,
            &self.epoch_ctx().rent,
        )
    }

    pub fn refresh_sysvar_cache(&self) {
        let cb = StoreCallback::new(self.store.clone(), self.epoch_ctx().feature_set.clone());
        let processor = self.processor.read().unwrap();
        processor.reset_sysvar_cache();
        processor.fill_missing_sysvar_cache_entries(&cb);
    }

    /// Whether SIMD-83 (`relax_intrabatch_account_locks`) is active at this
    /// replay slot. When active, two transactions in the SAME entry may
    /// read/write or write/write the same account (agave
    /// `accounts.rs::lock_accounts` skips the intra-batch `AccountInUse` check),
    /// and the SVM sequences them in order via its in-batch `AccountLoader`
    /// cache. The feed's intra-entry conflict guard must therefore not reject
    /// such entries when this is on.
    pub(crate) fn relax_intrabatch_locks(&self) -> bool {
        self.epoch_ctx()
            .feature_set
            .is_active(&relax_intrabatch_account_locks::id())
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
            let window = self.recent_blockhashes.lock().unwrap();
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
            recent_set,
            next_durable_nonce,
        }
    }

    /// Execute one entry's transactions and collect the result, WITHOUT touching
    /// the bank-hash accumulator or staging to the overlay. `&self`-only and
    /// free of driver-shared mutation, so a group of mutually non-conflicting
    /// entries can be executed concurrently (the SVM call takes a processor read
    /// lock; account reads come from the overlay's pre-group state, which is safe
    /// because the group's writable sets are disjoint).
    pub(crate) fn execute_entry(
        &self,
        env: &SlotExecEnv,
        slot: Slot,
        txs: &[SanitizedTransaction],
    ) -> Result<EntryExec, OverlayError> {
        let ec = self.epoch_ctx();
        let cb = StoreCallback::new(self.store.clone(), ec.feature_set.clone());

        // F3: every field set explicitly (no `..Default::default()` on a
        // protocol-execution config) so a new SVM field fails the build and forces
        // a review instead of silently taking a default. Values match agave's
        // startup block replay.
        let config = TransactionProcessingConfig {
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
        // `ec` is hoisted once per entry — check_result previously re-acquired
        // the epoch RwLock + Arc-bumped per transaction.
        let check_results: Vec<TransactionCheckResult> = txs
            .iter()
            .map(|tx| self.check_result(&ec, tx, &env.recent_set, &env.next_durable_nonce))
            .collect();
        let check_ns = elapsed_ns(check_start);

        let svm_start = Instant::now();
        let output = {
            let processor = self.processor.read().unwrap();
            let effective_epoch_of_deployments = self
                .epoch_schedule
                .get_epoch(slot.saturating_add(DELAY_VISIBILITY_SLOT_OFFSET));
            let environment = TransactionProcessingEnvironment {
                blockhash: env.exec_blockhash,
                blockhash_lamports_per_signature: LAMPORTS_PER_SIGNATURE,
                // bm replays pre-alpenglow mainnet history; agave derives this
                // from `get_alpenglow_genesis_certificate().is_some()`, false here.
                alpenglow_migration_succeeded: false,
                epoch_total_stake: ec.epoch_total_stake,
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

        // Collect signature count + fees + writes over PROCESSED transactions
        // (agave keys this on `Ok` results — executed plus fees-only, both
        // fee-paying). signature_count uses only transaction signatures
        // (precompile sigs excluded), matching `hash_internal_state`. Writes
        // dedup per pubkey in tx order (last writable wins). No shared-state
        // mutation here — folding into the bank hash + staging happens in
        // `commit_group`.
        let collect_start = Instant::now();
        let mut signature_count: u64 = 0;
        let mut transaction_fee: u64 = 0;
        let mut prioritization_fee: u64 = 0;
        let mut writes: HashMap<Pubkey, solana_account::AccountSharedData> = HashMap::new();
        let mut successful_tx_indices = Vec::new();
        for (tx_index, (tx, result)) in txs.iter().zip(output.processing_results.iter()).enumerate()
        {
            let Ok(processed) = result else {
                continue;
            };
            signature_count = signature_count.saturating_add(tx.num_transaction_signatures());
            let fee_details = processed.fee_details();
            transaction_fee = transaction_fee.saturating_add(fee_details.transaction_fee());
            prioritization_fee =
                prioritization_fee.saturating_add(fee_details.prioritization_fee());
            match processed {
                ProcessedTransaction::Executed(executed) => {
                    if executed.was_successful() {
                        successful_tx_indices.push(tx_index);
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
        let collect_ns = elapsed_ns(collect_start);

        Ok(EntryExec {
            writes: writes.into_iter().collect(),
            initial_states: cb.take_initial_states(),
            signature_count,
            fee: FeeDetails::new(transaction_fee, prioritization_fee),
            successful_tx_indices,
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
            let mut bh = lock_recover(&self.bankhash);
            for entry in &group {
                bh.signature_count = bh.signature_count.saturating_add(entry.signature_count);
                bh.fee_collector.accumulate(&entry.fee);
            }
        }

        let mut profile = ApplyWritesProfile::default();
        for entry in group {
            let applied = self.apply_writes(slot, entry.writes, Some(&entry.initial_states))?;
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
        tx: &SanitizedTransaction,
        recent_set: &HashSet<Hash>,
        next_durable_nonce: &DurableNonce,
    ) -> TransactionCheckResult {
        let limits = ComputeBudgetInstructionDetails::try_from(tx.program_instructions_iter())
            .and_then(|details| {
                details.sanitize_and_convert_to_compute_budget_limits(&ec.feature_set)
            })?;
        // agave 4.1 refactored the fee/limits derivation: `calculate_fee_details`
        // dropped its leading bool, and the fee inputs come straight off
        // `ComputeBudgetLimits` (no `FeeBudgetLimits` round-trip). We mirror the
        // `else` branch of check_transactions.rs — bm has no Bank-configured
        // compute budget, so the tx's own limits govern.
        let prioritization_fee = limits.get_prioritization_fee();
        let fee_details = calculate_fee_details(
            tx,
            LAMPORTS_PER_SIGNATURE,
            prioritization_fee,
            FeeFeatures::from(&*ec.feature_set),
        );
        let raise_cpi_limit = ec
            .feature_set
            .is_active(&raise_cpi_nesting_limit_to_8::id());
        let budget_and_limits = limits.get_compute_budget_and_limits(
            limits.loaded_accounts_bytes,
            fee_details,
            raise_cpi_limit,
        );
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
        tx: &SanitizedTransaction,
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
        message: &SanitizedTransaction,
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
            .store
            .get(nonce_address)
            .unwrap_or_else(|e| {
                panic!("fatal store error reading nonce account {nonce_address}: {e}")
            })?
            .account;
        verify_nonce_account(&nonce_account, message.recent_blockhash())?;
        Some(*nonce_address)
    }

    /// Distribute the slot's fees, run the incinerator, mark the slot in
    /// SlotHistory, then compute + chain the bank hash. Returns the computed hash
    /// (the feed compares it against the vote oracle). `pool` is the exec pool
    /// the T1 parallel lattice fold runs on (idle at freeze — the slot's
    /// handlers have joined), bm's analog of agave's `thread_pool_foreground`
    /// (accounts_lt_hash.rs:192-197).
    pub fn finalize_slot(
        &self,
        slot: Slot,
        parent_slot: Slot,
        last_blockhash: Hash,
        pool: &rayon::ThreadPool,
    ) -> Result<(Hash, bm_store::Checkpoint), OverlayError> {
        // Register this slot's blockhash into the recency window — agave does
        // this at the boundary tick, after all batches; the next slot then reads
        // it as its parent's `last_blockhash`.
        {
            let mut window = self.recent_blockhashes.lock().unwrap();
            window.push_front(last_blockhash);
            window.truncate(MAX_PROCESSING_AGE + 1);
        }

        let ec = self.epoch_ctx();

        // Snapshot the per-slot state we need (release the lock before overlay
        // reads / apply_writes, which re-acquires it).
        let (deposit, burn, leader, signature_count, incinerator_touched, parent_hash) = {
            let bh = lock_recover(&self.bankhash);
            let (deposit, burn) = bh.fee_collector.deposit_and_burn();
            (
                deposit,
                burn,
                bh.leaders.get(&slot).copied(),
                bh.signature_count,
                bh.touched.contains(&incinerator::id()),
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
        // Leader fee credit (burned if no leader, non-system owner, or the
        // credit would leave the account rent-paying).
        if deposit > 0 {
            let credited = if let Some(leader) = leader {
                let account = self
                    .store
                    .get(&leader)?
                    .map(|overlay| overlay.account)
                    .unwrap_or_default();
                match fees::deposit_to_leader(&account, deposit, &ec.rent) {
                    Some(updated) => {
                        writes.push((leader, updated));
                        true
                    }
                    None => false,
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
        if incinerator_touched {
            let incinerator_balance = self
                .store
                .get(&incinerator::id())?
                .map(|overlay| overlay.account.lamports())
                .unwrap_or(0);
            cap_burn = cap_burn.saturating_add(incinerator_balance);
            writes.push((incinerator::id(), fees::incinerated()));
        }
        if cap_burn > 0 {
            self.capitalization.fetch_sub(cap_burn, Ordering::Relaxed);
        }
        // One produced block per finalized slot (cluster-skipped slots never
        // reach the feed) — block height indexes partitioned epoch-reward
        // distribution, so it advances exactly here.
        self.block_height.fetch_add(1, Ordering::Relaxed);

        // SlotHistory marks the current slot present and RecentBlockhashes
        // registers this slot's blockhash (agave does both in freeze / at the
        // block boundary); the driver mixes both into the lattice below.
        writes.extend(
            self.sysvars
                .lock()
                .unwrap()
                .finalize(slot, last_blockhash, &ec.rent),
        );

        // Non-SVM leader-fee / incinerator / sysvar writes: parent from `store.get`.
        let _ = self.apply_writes(slot, writes, None)?;

        // Freeze: fold this slot's net account delta into the lattice ONCE (agave
        // update_accounts_lt_hash), then assemble the bank hash from it.
        let mut guard = lock_recover(&self.bankhash);
        let bh = &mut *guard;
        Self::mix_slot_delta(bh, pool);
        let bank_hash = bankhash::bank_hash(
            &parent_hash,
            signature_count,
            &last_blockhash,
            &bh.accumulator,
        );
        bh.bank_hashes.insert(slot, bank_hash);
        bh.bank_hashes
            .retain(|chained, _| *chained + CHAIN_RETAIN >= slot);

        // Capture the resume checkpoint from the now-frozen slot state: the
        // lattice accumulator, the parent-hash chain, and (below) the blockhash
        // window. Serialization of these bounded in-memory structures is
        // effectively infallible; a failure here is a bug, so fail loud.
        let lt_hash = bh.accumulator.to_bytes().to_vec();
        let bank_hashes = bincode::serialize(&bh.bank_hashes).expect("serialize bank-hash chain");
        drop(guard);

        // Read the window blob without holding the bank-hash lock (separate
        // mutex; never nest the two).
        let recent_blockhashes = {
            let window = self.recent_blockhashes.lock().unwrap();
            bincode::serialize(&*window).expect("serialize recent-blockhash window")
        };

        // Persist the running epoch-boundary state (capitalization + block height)
        // as of this frozen slot, so a resume restores them exactly rather than
        // reseeding stale snapshot-slot values.
        let running_state = bincode::serialize(&(
            self.capitalization.load(Ordering::Relaxed),
            self.block_height.load(Ordering::Relaxed),
        ))
        .expect("serialize running epoch-boundary state");

        // Return the slot's checkpoint WITHOUT sealing. The feed first records
        // this computed hash + this block's successful vote transactions, then
        // appends the oracle's pending state to the checkpoint before sealing.
        Ok((
            bank_hash,
            bm_store::Checkpoint {
                lt_hash,
                bank_hashes,
                recent_blockhashes,
                running_state,
                // Extension sections (schema v8). The feed appends the oracle's
                // pending-reconciliation blob before sealing (Backlog #6).
                sections: Vec::new(),
            },
        ))
    }

    /// Seal a finalized slot's writes + resume checkpoint into the asynchronous
    /// flush stream. Execution, exact oracle reconciliation, and durable COW
    /// generation are separate frontiers; pending oracle state travels with the
    /// checkpoint so retroactive reconciliation survives restart.
    pub fn seal_slot(
        &self,
        slot: Slot,
        checkpoint: bm_store::Checkpoint,
    ) -> Result<(), OverlayError> {
        self.store.seal_slot(slot, Some(checkpoint))
    }

    /// The single chokepoint for staged account writes. Under W1 the lattice mix
    /// is **deferred to freeze** (`mix_slot_delta`): here we only capture each
    /// account's pre-slot state ONCE (its parent value — mirroring agave
    /// `inspect_account_for_accounts_lt_hash`'s first-seen-wins,
    /// accounts_lt_hash.rs:284) and record its net post-slot value, then stage.
    /// This replaces the old O(writes) per-write blake3 with agave's O(distinct
    /// accounts) net delta computed once at freeze.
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
    /// pre-slot value of every writable loaded account, harvested at load via
    /// `inspect_account`, so no separate parent `store.get` is needed and the
    /// whole entry commits under ONE bankhash-lock acquisition (the map lookup is
    /// a cheap Arc-backed clone). `None` for the non-SVM sysvar/fee/incinerator/
    /// reward writes, which never pass through the SVM: those read the parent
    /// from the overlay, outside the lock (a handful per slot).
    fn apply_writes(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
        initials: Option<&HashMap<Pubkey, Option<AccountSharedData>>>,
    ) -> Result<ApplyWritesProfile, OverlayError> {
        if writes.is_empty() {
            return Ok(ApplyWritesProfile::default());
        }
        let start = Instant::now();
        let staged_writes = writes.len() as u64;
        if let Some(map) = initials {
            let mut bh = lock_recover(&self.bankhash);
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
                let mut bh = lock_recover(&self.bankhash);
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
                        self.store.get(pubkey)?.map(|overlay| overlay.account),
                    ));
                }
                let mut bh = lock_recover(&self.bankhash);
                for (pubkey, prev) in prevs {
                    bh.slot_initial.entry(pubkey).or_insert(prev);
                }
            }
        }
        self.store.stage_commit(slot, writes)?;
        Ok(ApplyWritesProfile {
            ns: elapsed_ns(start),
            calls: 1,
            staged_writes,
        })
    }

    /// Fold this slot's net accounts-delta lattice hash into the cumulative
    /// accumulator ONCE, at freeze — a verbatim port of agave
    /// `Bank::calculate_delta_lt_hash` + `update_accounts_lt_hash`
    /// (runtime/src/bank/accounts_lt_hash.rs:27-277). Walks the slot's net
    /// write-set (one entry per modified pubkey); for each: if the account was
    /// alive before the slot and is byte-equal now (`accounts_equal`), it didn't
    /// actually change, so skip it; otherwise mix the previous state out and the
    /// current state in. A zero-lamport `curr` hashes to the lattice identity, so
    /// a deletion correctly contributes only `mix_out(prev)`. The cumulative
    /// result is identical to the old per-write mixing (the lattice is
    /// homomorphic) but costs O(distinct accounts), not O(writes).
    ///
    /// T1 (docs/design/replay-seal-throughput.md): the fold runs in PARALLEL
    /// 128-pubkey chunks, exactly as agave computes it — `par_iter()` +
    /// `fold_chunks(128, LtHash::identity, ..)` + `reduce(mix_in)` on the
    /// foreground pool (accounts_lt_hash.rs:102-197), then the slot's delta
    /// mixes into the accumulator once (`update_accounts_lt_hash`, :27-31).
    /// Byte-identical to the serial fold: the lattice is element-wise
    /// wrapping-add (commutative + associative), so chunking/reduction order
    /// cannot change the result — the same property agave's own parallelism
    /// relies on. This was the dominant serial cost inside `finalize_slot`
    /// (~24 ms/slot on the feed thread, 2026-07-14 live sample).
    fn mix_slot_delta(bh: &mut BankHashState, pool: &rayon::ThreadPool) {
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
        // Agave works chunks of 128 pubkeys = 4 KiB (accounts_lt_hash.rs:107).
        const CHUNK_SIZE: usize = 128;
        let items: Vec<(Pubkey, AccountSharedData)> = slot_final.into_iter().collect();
        let delta = pool.install(|| {
            items
                .par_iter()
                .fold_chunks(CHUNK_SIZE, LtHash::identity, |mut accum, (pubkey, curr)| {
                    let prev = slot_initial.get(pubkey).and_then(|prev| prev.as_ref());
                    if let Some(prev) = prev {
                        // Unmodified this slot (alive before AND byte-equal now)
                        // contributes nothing — agave skips it
                        // (accounts_lt_hash.rs:159-163).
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
    }
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

/// Recompute the snapshot bank's OWN hash from the manifest seed and confirm it
/// matches the manifest's recorded `bank_hash`. A MATCH proves the bank-hash
/// formula, the per-account lattice preimage, and the seed parsing are all
/// byte-exact against known-good cluster data — independent of replay fidelity.
///
/// A MISMATCH means every computed hash this run produces is untrustworthy, so it
/// is a hard fail (fidelity discipline: assert invariants, never press past a
/// known divergence). This runs once at construction, before any slot replays.
fn self_check(accumulator: &AccountsLtHash, seed: &BankHashSeed) {
    let recomputed = bankhash::bank_hash(
        &seed.parent_hash,
        seed.signature_count,
        &seed.last_blockhash,
        accumulator,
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
/// is kept byte-identical to a fresh store scan by `update_vote_timestamp`.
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
    processor: &TransactionBatchProcessor<SingleForkGraph>,
    feature_set: &FeatureSet,
) {
    for builtin in BUILTINS {
        if !is_builtin_enabled(builtin.enable_feature_id, feature_set) {
            continue;
        }
        processor.add_builtin(
            builtin.program_id,
            ProgramCacheEntry::new_builtin(0, builtin.name.len(), builtin.register_fn),
        );
    }
}

fn is_builtin_enabled(enable_feature_id: Option<Pubkey>, feature_set: &FeatureSet) -> bool {
    enable_feature_id.is_none_or(|feature_id| feature_set.is_active(&feature_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_RESUME_SLOT: Slot = 42;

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
        )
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
}
