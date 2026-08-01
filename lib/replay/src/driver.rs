use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Instant;

use ::metrics::counter;
use agave_feature_set::{FeatureSet, limit_instruction_accounts};
use agave_reserved_account_keys::ReservedAccountKeys;
use bm_epoch::{EpochStakeCatalog, EpochStakeContext};
use rayon::prelude::*;
use solana_account::{AccountSharedData, ReadableAccount, WritableAccount, accounts_equal};
use solana_builtins::BUILTINS;
use solana_clock::{Clock, Epoch, MAX_PROCESSING_AGE, Slot, UnixTimestamp};
use solana_epoch_rewards::EpochRewards;
use solana_epoch_schedule::EpochSchedule;
use solana_fee_structure::FeeDetails;
use solana_hard_forks::HardForks;
use solana_hash::Hash;
use solana_last_restart_slot::LastRestartSlot;
use solana_lattice_hash::lt_hash::LtHash;
use solana_leader_schedule::SlotLeader;
use solana_loader_v3_interface::state::UpgradeableLoaderState;
use solana_pubkey::Pubkey;
use solana_sdk_ids::{incinerator, sysvar};
use solana_slot_hashes::SlotHashes;
use solana_slot_history::SlotHistory;
use solana_stake_interface::stake_history::StakeHistory;
use solana_stake_interface::state::StakeStateV2;
use solana_sysvar::SysvarSerialize;
use solana_transaction::versioned::VersionedTransaction;
use solana_vote::vote_account::VoteAccount;
use solana_vote_program::vote_state::VoteStateV4;

use crate::bankhash::{self, AccountsLtHash};
use crate::current_slot::CurrentSlotState;
use crate::features;
use crate::fees::{self, FeeCollector};
use crate::ports::{
    CheckpointSection, EntryEffects, EpochExecutionConfig, FeatureActivation, ProgramDeployment,
    ReplayCheckpoint, ReplayState, ReplayStateError, SlotExecutionConfig, TransactionExecutor,
};
use crate::rewards::{self, DelegatedVoteState, PointValue, StakeRewardItem};
use crate::stakes::{ReplayStakesCache, ReplayVoteAccounts};
use crate::sysvars::{MAX_RECENT_BLOCKHASHES, SlotSysvars, parse_recent_blockhashes};

type BoxedExecutorError = Box<dyn std::error::Error + Send + Sync>;

pub const LAMPORTS_PER_SIGNATURE: u64 = 5000;
pub const EPOCH_SOURCE_CHECKPOINT_SECTION: &str = "epoch_artifacts_v1";
const MAX_ALPENGLOW_VOTE_ACCOUNTS: usize = 2_000;
const VAT_TO_BURN_PER_EPOCH: u64 = 1_600_000_000;

/// `Bank::get_account_with_fixed_root` adapter for the core-BPF migration
/// checks: a store I/O error is a process fault (fail loud), never a "missing
/// account" that a warn-and-continue migration could paper over.
struct MigrationStoreReader<'a, S: ReplayState>(&'a CurrentSlotState<S>);

impl<S: ReplayState> crate::core_bpf_migration::AccountReader for MigrationStoreReader<'_, S> {
    fn read(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        self.0
            .get(pubkey)
            .unwrap_or_else(|error| {
                panic!("fatal store error reading {pubkey} during core-BPF migration: {error}")
            })
            .map(|overlay| overlay.account)
    }
}
/// Checkpoint section carrying the RUNNING inflation curve (the bank value,
/// post any boundary pico/full transition — bank.rs:5652-5661). A resume
/// restores it from here; a legacy checkpoint without the section is exact on
/// the manifest value, because every binary that wrote such checkpoints
/// refused inflation-transition boundaries outright.
pub const INFLATION_CHECKPOINT_SECTION: &str = "replay_inflation_v1";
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
    /// Serialized manifest registrations `(slot, count)`, reconstructed into
    /// `HardForks` without losing duplicate registration counts.
    pub hard_forks: Vec<(Slot, usize)>,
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

fn serialize_bank_hashes(bank_hashes: &HashMap<Slot, Hash>) -> Vec<u8> {
    let canonical: BTreeMap<_, _> = bank_hashes
        .iter()
        .map(|(slot, hash)| (*slot, *hash))
        .collect();
    bincode::serialize(&canonical).expect("serialize bank-hash chain")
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

/// Per-epoch + running state for bit-identical bank-hash tracking.
#[derive(Clone)]
struct BankHashState {
    /// Cumulative accounts lattice hash, mixed incrementally each slot.
    accumulator: AccountsLtHash,
    /// slot → bank hash (the verified-or-computed chain). Seeded with the
    /// snapshot slot's manifest hash; each finalized slot inserts its own.
    bank_hashes: HashMap<Slot, Hash>,
    /// Bank-epoch stakes used for timestamp and oracle semantics. This tuple map
    /// is derived from `EpochContext::bank_stakes` for the sysvar API.
    epoch_stakes: HashMap<Pubkey, (u64, ())>,
    leaders: Arc<HashMap<Slot, SlotLeader>>,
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
/// [`EpochSource`] at a boundary. The catalog is authoritative for stake
/// semantics; this legacy shape remains for boundary leader wiring until the
/// dormant epoch path is completed.
pub struct EpochStakes {
    pub vote_stakes: HashMap<Pubkey, (u64, ())>,
    pub total_stake: u64,
    pub leaders: HashMap<Slot, SlotLeader>,
}

/// Supplies the per-epoch boundary data the driver needs to cross an epoch and
/// extends shred sigverify so the new epoch's shreds verify.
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
    /// Freeze and publish an epoch-stakes artifact produced from the activated
    /// replay StakesCache. Implementations build the exact leader schedule,
    /// selected authorized voters, shared catalog context, and sigverify map.
    fn publish_epoch(
        &self,
        epoch: Epoch,
        vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    ) -> Result<(), String>;
    /// Small durable references to immutable generated epoch artifacts. The
    /// artifact payloads are fsynced before publication; each slot checkpoint
    /// carries only this compact reference set.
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
    /// (bank.rs:5652-5661, `features::inflation_after_activations`); persisted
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
}

struct PendingEpochTransition {
    context: Arc<EpochContext>,
    stakes_cache: Arc<ReplayStakesCache>,
    parent_bankhash: BankHashState,
    parent_sysvars: SlotSysvars,
    parent_reward_status: crate::rewards::RewardStatus,
    parent_capitalization: u64,
    parent_block_height: u64,
    parent_recent_blockhashes: VecDeque<Hash>,
    generated_epoch: Option<Epoch>,
}

struct ChildRollback {
    bankhash: BankHashState,
    sysvars: SlotSysvars,
    reward_status: crate::rewards::RewardStatus,
    capitalization: u64,
    block_height: u64,
    recent_blockhashes: VecDeque<Hash>,
    epoch: Arc<EpochContext>,
    stakes_cache: Option<ReplayStakesCache>,
    generated_uninstalled_epochs: HashSet<Epoch>,
}

struct ChildTransaction {
    rollback: ChildRollback,
    stakes_cache: Option<Arc<ReplayStakesCache>>,
    install_stakes_cache: Option<ReplayStakesCache>,
    install_epoch: Option<Arc<EpochContext>>,
    installed_generated_epoch: Option<Epoch>,
}

const LINEAGE_READY: u8 = 0;
const LINEAGE_EXECUTING: u8 = 1;
const LINEAGE_APPLIED: u8 = 2;
const LINEAGE_TERMINAL: u8 = 3;

#[derive(Debug)]
pub(crate) enum ReserveChildError {
    Executing,
    Applied,
    Terminal,
}

struct ReservationGuard<'a, S: ReplayState, E: ReplayExecutor> {
    driver: &'a ReplayDriver<S, E>,
    armed: bool,
}

impl<S: ReplayState, E: ReplayExecutor> Drop for ReservationGuard<'_, S, E> {
    fn drop(&mut self) {
        if self.armed {
            self.driver.abort_current_slot();
            self.driver.mark_terminal();
        }
    }
}

pub trait ReplayExecutor: TransactionExecutor<Transaction = VersionedTransaction> {}

impl<T> ReplayExecutor for T where T: TransactionExecutor<Transaction = VersionedTransaction> {}

pub struct ReplayDriver<S: ReplayState, E: ReplayExecutor> {
    pub state: Arc<S>,
    current_slot_state: CurrentSlotState<S>,
    executor: E,
    lineage_state: AtomicU8,
    /// Serializes publication and every externally visible lineage-frontier read.
    /// Child construction and execution remain outside this short barrier.
    publication: RwLock<()>,
    child: Mutex<Option<ChildTransaction>>,
    #[cfg(test)]
    fail_after_install: AtomicBool,
    #[cfg(test)]
    post_install_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Epoch-scoped state (features, bank/SVM stake contexts, rent, epoch number),
    /// swapped atomically at an epoch boundary. Readers go through `epoch_ctx()`;
    /// intra-epoch it never changes.
    epoch: RwLock<Arc<EpochContext>>,
    pending_epoch: Mutex<Option<PendingEpochTransition>>,
    generated_uninstalled_epochs: Mutex<HashSet<Epoch>>,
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
    /// Genesis `slots_per_year`, constant, for the epoch-boundary reward total
    /// (`rewards::inflation_validator_rewards`). The inflation curve itself is
    /// epoch-scoped (`EpochContext.inflation`).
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
impl<S: ReplayState, E: ReplayExecutor> ReplayDriver<S, E> {
    pub fn new(
        executor: E,
        state: Arc<S>,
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
        let feature_set = features::active_feature_set(&state, slot);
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
        let new_warmup_cooldown_rate_epoch =
            feature_set.new_warmup_cooldown_rate_epoch(&epoch_schedule);
        if let Some(cache) = &stakes_cache {
            // Agave refreshes the deserialized delegation accounting only after
            // the active FeatureSet is available (`Bank::finish_init`). This
            // must precede durable-delta mutation replay so removals subtract
            // stake calculated with the same rate.
            cache.refresh_delegated_stakes(new_warmup_cooldown_rate_epoch);
        }
        // Sanitize params from the real feature set (agave bank.rs:5060-5099):
        // empty reserved keys / hardcoded `true` flags would diverge sanitize.
        let sanitize = derive_sanitize(&feature_set);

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
        let rent =
            read_sysvar_required::<solana_rent::Rent, S>(&state, &sysvar::rent::id(), "rent");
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
            read_sysvar_account(&state, &sysvar::recent_blockhashes::id());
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
            read_sysvar_account(&state, &sysvar::clock::id()),
            read_sysvar::<SlotHashes, S>(&state, &sysvar::slot_hashes::id()),
            read_sysvar_account(&state, &sysvar::slot_hashes::id()),
            read_sysvar::<SlotHistory, S>(&state, &sysvar::slot_history::id()),
            read_sysvar_account(&state, &sysvar::slot_history::id()),
            recent_blockhashes_account,
            epoch_schedule.clone(),
            ns_per_slot,
        );

        let bankhash = match seed {
            DriverSeed::Manifest(seed) => {
                let seed = *seed;
                let accumulator = AccountsLtHash::from_seed(seed.accounts_lt_hash);
                self_check(&accumulator, &seed, &hard_forks);
                let mut bank_hashes = HashMap::new();
                bank_hashes.insert(seed.snapshot_slot, seed.bank_hash);
                let vote_timestamps = seed_vote_timestamps(&state, &bank_epoch_stakes);
                BankHashState {
                    accumulator,
                    bank_hashes,
                    epoch_stakes: bank_epoch_stakes,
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
                let vote_timestamps = seed_vote_timestamps(&state, &bank_epoch_stakes);
                BankHashState {
                    accumulator,
                    bank_hashes,
                    epoch_stakes: bank_epoch_stakes,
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
            sanitize: Arc::new(sanitize),
            bank_stakes,
            svm_stakes,
            rent,
            inflation,
            boundary_vote_accounts: None,
            vat_burn_vote_accounts: None,
            block_revenue_collectors: std::sync::OnceLock::new(),
            new_warmup_cooldown_rate_epoch,
        };

        executor
            .configure_epoch(&epoch_execution_config(&epoch_ctx))
            .unwrap_or_else(|error| {
                panic!("configure transaction executor epoch {epoch}: {error}")
            });

        Self {
            current_slot_state: CurrentSlotState::new(state.clone()),
            state,
            executor,
            lineage_state: AtomicU8::new(LINEAGE_READY),
            publication: RwLock::new(()),
            child: Mutex::new(None),
            #[cfg(test)]
            fail_after_install: AtomicBool::new(false),
            #[cfg(test)]
            post_install_hook: Mutex::new(None),
            epoch: RwLock::new(Arc::new(epoch_ctx)),
            pending_epoch: Mutex::new(None),
            generated_uninstalled_epochs: Mutex::new(HashSet::new()),
            epoch_stake_catalog,
            stakes_cache,
            stakes_cache_ready: AtomicBool::new(false),
            stakes_cache_seed_slot: slot,
            epoch_source: None,
            epoch_schedule,
            hard_forks,
            capitalization: AtomicU64::new(capitalization),
            block_height: AtomicU64::new(block_height),
            slots_per_year,
            reward_status: Mutex::new(crate::rewards::RewardStatus::Inactive),
            ticks_per_slot,
            hashes_per_tick,
            sysvars: Mutex::new(sysvars),
            bankhash: Mutex::new(bankhash),
            vote_timestamp_ns: AtomicU64::new(0),
            recent_blockhashes: Mutex::new(recent_blockhashes),
        }
    }

    /// Wire the epoch coordinator before the feed starts (single-threaded setup).
    pub fn set_epoch_source(&mut self, source: Arc<dyn EpochSource>) {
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
            cache.check_and_store(&pubkey, &account, self.new_warmup_cooldown_rate_epoch());
        }
        for pubkey in tombstones {
            cache.apply_tombstone(&pubkey, self.new_warmup_cooldown_rate_epoch());
        }
        let expected_epoch = self.epoch_ctx().epoch;
        if let Some(blob) = checkpoint_blob {
            let durable_stake_history =
                read_sysvar::<StakeHistory, S>(&self.state, &sysvar::stake_history::id());
            cache.restore_checkpoint(
                blob,
                self.current_slot(),
                expected_epoch,
                &durable_stake_history,
                self.new_warmup_cooldown_rate_epoch(),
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
            cache.refresh_delegated_stakes(self.new_warmup_cooldown_rate_epoch());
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

    /// Agave does not serialize its million-entry partitioned reward plan in a
    /// snapshot. It reconstructs the remaining stake rewards from the durable
    /// active EpochRewards sysvar, the restored StakesCache, and frozen epoch
    /// vote-account snapshots (`recalculate_partitioned_rewards_if_active`).
    pub fn restore_partitioned_rewards_if_active(&self) -> Result<(), String> {
        let epoch_rewards_id = sysvar::epoch_rewards::id();
        let epoch_rewards = self
            .state
            .load_account(&epoch_rewards_id)
            .map_err(|error| format!("read EpochRewards sysvar: {error}"))?
            .map(|account| {
                bincode::deserialize::<EpochRewards>(account.account.data())
                    .map_err(|error| format!("deserialize EpochRewards sysvar: {error}"))
            })
            .transpose()?;
        let Some(epoch_rewards) = epoch_rewards else {
            *self.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
            return Ok(());
        };
        if !epoch_rewards.active {
            *self.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
            return Ok(());
        }

        let cache = self.ready_stakes_cache().ok_or_else(|| {
            "active EpochRewards requires a restored replay stake cache".to_string()
        })?;
        let source = self.epoch_source.as_ref().ok_or_else(|| {
            "active EpochRewards requires frozen epoch vote-account snapshots".to_string()
        })?;
        let feature_set = self.epoch_ctx().feature_set.clone();
        let min_stake_delegation = minimum_reward_delegation(&feature_set);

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
        let mut all_stake_rewards = Vec::new();
        for (stake_pubkey, (_account, state)) in cache.stake_accounts() {
            let StakeStateV2::Stake(_meta, stake, _flags) = &state else {
                continue;
            };
            if min_stake_delegation.is_some_and(|minimum| stake.delegation.stake < minimum) {
                continue;
            }
            let vote_pubkey = stake.delegation.voter_pubkey;
            let Some(vote_account) = distribution_vote_accounts.get(&vote_pubkey) else {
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
                rewarded_epoch,
                &state,
                commission_bps,
                DelegatedVoteState::from(vote_state),
                &point_value,
                &history,
                new_rate,
            ) else {
                continue;
            };
            all_stake_rewards.push(StakeRewardItem {
                stake_pubkey,
                new_stake: redeemed.stake,
                stake_reward: redeemed.staker_rewards,
                commission_bps,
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
        *self.reward_status.lock().unwrap() =
            crate::rewards::RewardStatus::Active(crate::rewards::ActiveRewards {
                distribution_starting_block_height: epoch_rewards
                    .distribution_starting_block_height,
                parent_blockhash: epoch_rewards.parent_blockhash,
                num_partitions,
                all_stake_rewards,
                partitions: Some(partitions),
                total_points: epoch_rewards.total_points,
                total_rewards: epoch_rewards.total_rewards,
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

    /// Cross into `new_epoch`: recompute all epoch-scoped state (feature set,
    /// sanitize params, runtime environments + builtins, distinct bank/SVM stake
    /// contexts, leaders) and extend shred sigverify, then swap it in atomically.
    /// Returns `Ok(false)` when the replay stake cache is not ready or the
    /// source, bank epoch context, or leader-schedule epoch context is
    /// unavailable — the INTENTIONAL fail-closed preflight (the feed clean-halts
    /// with exit zero). Returns `Err` for a hard failure while publishing or
    /// installing generated epoch state — a storage/integrity fault on a
    /// supported transition, which the feed treats as FATAL (never a clean
    /// scope limit). Called BETWEEN slots (no execute in flight), the same
    /// invariant `prepare_slot`'s `new_from` swap relies on.
    ///
    /// Boundary preflight remains fail-closed for Alpenglow, missing durable
    /// stake state, or unavailable frozen contexts before account mutation.
    /// Generic-write-only pending features no longer refuse: `prepare_slot`
    /// applies their gate-account writes at the boundary block. No
    /// epoch-boundary bank hash has yet been live-validated on this candidate.
    pub fn advance_epoch(&self, boundary_slot: Slot) -> Result<bool, String> {
        let new_epoch = self.epoch_schedule.get_epoch(boundary_slot);
        if !self.stakes_cache_ready() {
            return Ok(false);
        }
        let Some(source) = self.epoch_source.clone() else {
            return Ok(false);
        };
        let Some(stakes) = source.epoch_stakes(new_epoch) else {
            return Ok(false);
        };

        // Generation is keyed by the leader-schedule epoch, exactly as agave
        // POPULATES epoch_stakes (bank.rs:1440-1441 `new_from_parent` →
        // `update_epoch_stakes(get_leader_schedule_epoch(slot))`). The SVM READ
        // below uses the unconditional `new_epoch + 1` (bank.rs:5277-5284); the
        // two agree on any schedule with `leader_schedule_slot_offset ==
        // slots_per_epoch` (mainnet), and a schedule where they diverge fails
        // loud at the read rather than silently substituting a context.
        let leader_schedule_epoch = self.epoch_schedule.get_leader_schedule_epoch(boundary_slot);
        let svm_stakes_epoch = new_epoch.saturating_add(1);
        let Some(bank_stakes) = self.epoch_stake_catalog.get(new_epoch) else {
            return Ok(false);
        };
        let (feature_set, pending_features) =
            features::active_feature_set_with_pending(&self.state, boundary_slot, true);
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
        // Feature activation precedes reward and epoch-stakes calculation
        // (agave process_new_epoch, bank.rs:1749-1774), so VAT's balance floor
        // sees this boundary's post-activation rent.
        let rent = features::rent_after_activations(&self.epoch_ctx().rent, &pending_features)
            .unwrap_or_else(|| self.epoch_ctx().rent.clone());
        let cache = self
            .stakes_cache
            .as_ref()
            .expect("stakes_cache_ready requires a cache");
        let (stake_history, vote_accounts, delegated_stakes) =
            cache.calculate_activated_stake(new_epoch, new_warmup_cooldown_rate_epoch);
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
        let catalog_missing = self
            .epoch_stake_catalog
            .get(leader_schedule_epoch)
            .is_none();
        let publish_epoch = catalog_missing
            || self
                .generated_uninstalled_epochs
                .lock()
                .unwrap()
                .contains(&leader_schedule_epoch);
        if catalog_missing {
            let frozen_vote_accounts = boundary_vote_accounts
                .iter()
                .map(|(&pubkey, (stake, vote_account))| {
                    (pubkey, (*stake, vote_account.account().clone()))
                })
                .collect();
            // A publication failure on a SUPPORTED transition is a hard
            // storage/integrity fault, not a scope limit — surface it as Err so
            // the feed goes fatal instead of reporting a clean boundary halt.
            source
                .publish_epoch(leader_schedule_epoch, frozen_vote_accounts)
                .map_err(|error| {
                    format!(
                        "publish generated epoch {leader_schedule_epoch} stakes at boundary \
                         {boundary_slot}: {error}"
                    )
                })?;
            self.generated_uninstalled_epochs
                .lock()
                .unwrap()
                .insert(leader_schedule_epoch);
        }
        // Agave `current_epoch_stakes()`: the unconditional `epoch + 1` read
        // (bank.rs:5277-5284). After a successful publication of the
        // leader-schedule epoch this must exist on a mainnet-shaped schedule;
        // its absence is an internal consistency failure (or a warmup/offset
        // schedule bm does not support), never a clean scope limit.
        let Some(svm_stakes) = self.epoch_stake_catalog.get(svm_stakes_epoch) else {
            return Err(format!(
                "epoch stake catalog lacks the SVM epoch {svm_stakes_epoch} (= new epoch \
                 {new_epoch} + 1) context after successful publication of leader-schedule \
                 epoch {leader_schedule_epoch}"
            ));
        };
        let child_stakes_cache = Arc::new(cache.fork());
        child_stakes_cache.activate_epoch(
            new_epoch,
            stake_history,
            vote_accounts,
            delegated_stakes,
        );
        let sanitize = derive_sanitize(&feature_set);

        self.executor
            .begin_epoch_transition(
                &EpochExecutionConfig::new(
                    new_epoch,
                    svm_stakes.clone(),
                    feature_activations(&feature_set),
                    rent.clone(),
                )
                .expect("validated replay epoch execution config"),
            )
            .map_err(|error| format!("configure executor epoch {new_epoch}: {error}"))?;

        let parent_bankhash = lock_recover(&self.bankhash).clone();
        let parent_sysvars = self.sysvars.lock().unwrap().clone();
        let parent_reward_status = self.reward_status.lock().unwrap().clone();
        let parent_capitalization = self.capitalization();
        let parent_block_height = self.block_height();
        let parent_recent_blockhashes = self.recent_blockhashes.lock().unwrap().clone();

        // Update the child BANK epoch inputs used while evaluating the boundary.
        // The complete parent snapshot above is restored if logical apply fails.
        // for that vote set, and extend the fee-recipient leader map. The SVM
        // context remains deliberately distinct below.
        {
            let epoch_stakes: HashMap<Pubkey, (u64, ())> = bank_stakes
                .stakes()
                .iter()
                .map(|(vote_pubkey, stake)| (*vote_pubkey, (*stake, ())))
                .collect();
            let vote_timestamps = seed_vote_timestamps(&self.state, &epoch_stakes);
            let mut bh = lock_recover(&self.bankhash);
            bh.epoch_stakes = epoch_stakes;
            bh.vote_timestamps = vote_timestamps;
            let mut leaders = (*bh.leaders).clone();
            leaders.extend(stakes.leaders);
            bh.leaders = Arc::new(leaders);
        }

        // Rent + inflation transitions for features newly activating at this
        // boundary (agave bank.rs:5612-5661); both carry forward unchanged
        // otherwise — a no-op on current mainnet. The new values are installed
        // in the epoch context BEFORE `prepare_slot` runs the boundary block,
        // so the reward calculation and the rent sysvar write (which land in
        // that block) observe the post-activation state, exactly agave's
        // activation-first ordering (process_new_epoch bank.rs:1749-1786).
        let inflation = features::inflation_after_activations(&pending_features, &feature_set)
            .unwrap_or(self.epoch_ctx().inflation);
        let boundary_vote_accounts = Arc::new(boundary_vote_accounts);
        let ctx = EpochContext {
            epoch: new_epoch,
            feature_set: Arc::new(feature_set),
            sanitize: Arc::new(sanitize),
            bank_stakes,
            svm_stakes,
            rent,
            inflation,
            boundary_vote_accounts: Some(boundary_vote_accounts.clone()),
            vat_burn_vote_accounts: publish_epoch.then_some(boundary_vote_accounts),
            block_revenue_collectors: std::sync::OnceLock::new(),
            new_warmup_cooldown_rate_epoch,
        };
        *self.pending_epoch.lock().unwrap() = Some(PendingEpochTransition {
            context: Arc::new(ctx),
            stakes_cache: child_stakes_cache,
            parent_bankhash,
            parent_sysvars,
            parent_reward_status,
            parent_capitalization,
            parent_block_height,
            parent_recent_blockhashes,
            generated_epoch: publish_epoch.then_some(leader_schedule_epoch),
        });

        // Now that replay understands the epoch, let its shreds verify.
        source.extend_sigverify(new_epoch);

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

    /// Clone the current epoch context (a cheap `Arc` bump). Readers use this so
    /// concurrent handler-thread executes never contend on the epoch lock; the
    /// boundary swap takes the write lock between slots.
    fn epoch_ctx(&self) -> Arc<EpochContext> {
        if let Some(pending) = self.pending_epoch.lock().unwrap().as_ref() {
            return pending.context.clone();
        }
        rw_read_recover(&self.epoch).clone()
    }

    fn installed_epoch_ctx(&self) -> Arc<EpochContext> {
        rw_read_recover(&self.epoch).clone()
    }

    fn new_warmup_cooldown_rate_epoch(&self) -> Option<Epoch> {
        self.epoch_ctx().new_warmup_cooldown_rate_epoch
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

    /// If `slot` is beyond the currently installed driver epoch, return its
    /// epoch. The feed then runs boundary preflight and either advances exactly
    /// once for the selected produced child or clean-halts before taking it.
    pub fn epoch_beyond_support(&self, slot: Slot) -> Option<u64> {
        let _publication = rw_read_recover(&self.publication);
        let epoch = self.epoch_schedule.get_epoch(slot);
        (epoch > self.installed_epoch_ctx().epoch).then_some(epoch)
    }

    pub fn current_slot(&self) -> Slot {
        let _publication = rw_read_recover(&self.publication);
        self.state.frontier()
    }

    pub(crate) fn mark_terminal(&self) {
        self.lineage_state
            .store(LINEAGE_TERMINAL, Ordering::Release);
    }

    pub(crate) fn acknowledge_applied(&self) {
        lock_recover(&self.child).take();
        self.executor.retire_rollback();
        if self
            .lineage_state
            .compare_exchange(
                LINEAGE_APPLIED,
                LINEAGE_READY,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            self.mark_terminal();
        }
    }

    pub(crate) fn reserve_child(&self) -> Result<(), ReserveChildError> {
        match self.lineage_state.compare_exchange(
            LINEAGE_READY,
            LINEAGE_EXECUTING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {}
            Err(LINEAGE_EXECUTING) => return Err(ReserveChildError::Executing),
            Err(LINEAGE_APPLIED) => return Err(ReserveChildError::Applied),
            Err(_) => return Err(ReserveChildError::Terminal),
        }

        let mut reservation = ReservationGuard {
            driver: self,
            armed: true,
        };
        self.executor.retire_rollback();

        let pending = lock_recover(&self.pending_epoch);
        let (bankhash, sysvars, reward_status, capitalization, block_height, recent_blockhashes) =
            if let Some(pending) = pending.as_ref() {
                (
                    pending.parent_bankhash.clone(),
                    pending.parent_sysvars.clone(),
                    pending.parent_reward_status.clone(),
                    pending.parent_capitalization,
                    pending.parent_block_height,
                    pending.parent_recent_blockhashes.clone(),
                )
            } else {
                (
                    lock_recover(&self.bankhash).clone(),
                    lock_recover(&self.sysvars).clone(),
                    lock_recover(&self.reward_status).clone(),
                    self.capitalization(),
                    self.block_height(),
                    lock_recover(&self.recent_blockhashes).clone(),
                )
            };
        let stakes_cache = self
            .stakes_cache
            .as_ref()
            .filter(|_| self.stakes_cache_ready.load(Ordering::Acquire))
            .map(|cache| cache.fork());
        let child_stakes = pending
            .as_ref()
            .map(|pending| pending.stakes_cache.clone())
            .or_else(|| stakes_cache.as_ref().map(|cache| Arc::new(cache.fork())));
        drop(pending);
        *lock_recover(&self.child) = Some(ChildTransaction {
            rollback: ChildRollback {
                bankhash,
                sysvars,
                reward_status,
                capitalization,
                block_height,
                recent_blockhashes,
                epoch: self.installed_epoch_ctx(),
                stakes_cache,
                generated_uninstalled_epochs: self
                    .generated_uninstalled_epochs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            },
            stakes_cache: child_stakes,
            install_stakes_cache: None,
            install_epoch: None,
            installed_generated_epoch: None,
        });
        reservation.armed = false;
        Ok(())
    }

    pub(crate) fn install_and_apply_current_slot(
        &self,
        slot: Slot,
        checkpoint: &mut ReplayCheckpoint,
    ) -> Result<(), ReplayStateError> {
        let _publication = rw_write_recover(&self.publication);
        let update = self.current_slot_state.update();
        let stake_updates = self.current_slot_state.take_stake_updates();
        let mut child_guard = lock_recover(&self.child);
        let child = child_guard
            .as_mut()
            .expect("executing lineage must own a child transaction");
        if let Some(cache) = &child.stakes_cache {
            for (pubkey, account) in stake_updates {
                cache.check_and_store(
                    &pubkey,
                    &account,
                    self.epoch_ctx().new_warmup_cooldown_rate_epoch,
                );
            }
            child.install_stakes_cache = Some(cache.fork());
            checkpoint
                .sections
                .insert(
                    CheckpointSection::new(
                        crate::stakes::CHECKPOINT_SECTION,
                        cache.checkpoint_blob(slot),
                    )
                    .expect("fixed replay-stakes checkpoint section is valid"),
                )
                .expect("replay checkpoint section names and bounds are valid");
        }
        if let Some(pending) = lock_recover(&self.pending_epoch).take() {
            child.install_epoch = Some(pending.context);
            child.installed_generated_epoch = pending.generated_epoch;
        }

        // Install rollback-capable companion lineage before the logical state.
        // ReplayState::apply_block is the final fallible operation, so a failure
        // can restore every companion while the parent state remains untouched.
        // The publication barrier prevents readers from observing the temporary
        // installed-child/state-parent combination.
        if let (Some(cache), Some(install)) =
            (&self.stakes_cache, child.install_stakes_cache.take())
        {
            cache.install(install);
        }
        if let Some(epoch) = child.install_epoch.take() {
            *rw_write_recover(&self.epoch) = epoch;
        }
        if let Some(epoch) = child.installed_generated_epoch.take() {
            lock_recover(&self.generated_uninstalled_epochs).remove(&epoch);
        }
        self.executor.install_child();

        #[cfg(test)]
        {
            if let Some(hook) = lock_recover(&self.post_install_hook).take() {
                hook();
            }
        }
        #[cfg(test)]
        let injected_failure = self.fail_after_install.swap(false, Ordering::AcqRel);
        #[cfg(not(test))]
        let injected_failure = false;
        let result = if injected_failure {
            Err(ReplayStateError::Invariant(
                "injected post-install publication failure".to_string(),
            ))
        } else {
            self.state.apply_block(&update)
        };
        if let Err(error) = result {
            drop(child_guard);
            self.rollback_current_slot();
            return Err(error);
        }

        // No fallible work or callback follows the all-or-nothing state apply.
        // Release publishes state and all companion lineage as one driver view.
        self.lineage_state.store(LINEAGE_APPLIED, Ordering::Release);
        Ok(())
    }

    fn rollback_current_slot(&self) {
        if let Some(child) = lock_recover(&self.child).take() {
            *lock_recover(&self.bankhash) = child.rollback.bankhash;
            *lock_recover(&self.sysvars) = child.rollback.sysvars;
            *lock_recover(&self.reward_status) = child.rollback.reward_status;
            self.capitalization
                .store(child.rollback.capitalization, Ordering::Relaxed);
            self.block_height
                .store(child.rollback.block_height, Ordering::Relaxed);
            *lock_recover(&self.recent_blockhashes) = child.rollback.recent_blockhashes;
            *rw_write_recover(&self.epoch) = child.rollback.epoch;
            if let (Some(cache), Some(parent)) = (&self.stakes_cache, child.rollback.stakes_cache) {
                cache.install(parent);
            }
            *lock_recover(&self.generated_uninstalled_epochs) =
                child.rollback.generated_uninstalled_epochs;
            self.executor.rollback_child();
        } else if let Some(pending) = lock_recover(&self.pending_epoch).take() {
            *lock_recover(&self.bankhash) = pending.parent_bankhash;
            *lock_recover(&self.sysvars) = pending.parent_sysvars;
            *lock_recover(&self.reward_status) = pending.parent_reward_status;
            self.capitalization
                .store(pending.parent_capitalization, Ordering::Relaxed);
            self.block_height
                .store(pending.parent_block_height, Ordering::Relaxed);
            *lock_recover(&self.recent_blockhashes) = pending.parent_recent_blockhashes;
            self.executor.rollback_child();
        }
        lock_recover(&self.pending_epoch).take();
        self.current_slot_state.abort();
    }

    pub(crate) fn abort_current_slot(&self) {
        let _publication = rw_write_recover(&self.publication);
        self.rollback_current_slot();
    }

    #[cfg(test)]
    pub(crate) fn inject_post_install_failure(&self) {
        self.fail_after_install.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn inject_post_install_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *lock_recover(&self.post_install_hook) = Some(Box::new(hook));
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

    /// Frozen `(vote_pubkey → delegated_stake)` + total active stake for the bank
    /// epoch E, feeding the oracle's + fork choice's stake-weighted
    /// DUPLICATE_THRESHOLD check. This deliberately does not use Agave's
    /// leader-schedule-epoch `current_epoch_stakes()` SVM context.
    pub fn epoch_stake_weights(&self) -> (HashMap<Pubkey, u64>, u64) {
        let ec = self.installed_epoch_ctx();
        (
            ec.bank_stakes.stakes().as_ref().clone(),
            ec.bank_stakes.total_stake().get(),
        )
    }

    pub fn epoch_stake_catalog(&self) -> EpochStakeCatalog {
        self.epoch_stake_catalog.clone()
    }

    /// Synthesize the per-slot sysvars for `slot`, mix them into the lattice,
    /// advance the SVM processor to this slot, and refresh the sysvar cache —
    /// BEFORE the slot's transactions execute (mirrors agave's
    /// `prepare_for_block_execution` / sysvar updates in `new_from_parent`).
    pub fn prepare_slot(
        &self,
        slot: Slot,
        parent_slot: Slot,
    ) -> Result<SlotExecutionConfig, ReplayStateError> {
        self.current_slot_state.begin(parent_slot, slot);
        self.begin_slot();
        let epoch = self.epoch_schedule.get_epoch(slot);
        let parent_epoch = self.epoch_schedule.get_epoch(parent_slot);

        // Agave constructs the child processor at (slot, epoch) before any
        // boundary transition or bank-construction account write.
        let slot_config = self.slot_execution_config(slot, parent_slot, epoch);
        self.executor
            .begin_slot_transition(&slot_config)
            .unwrap_or_else(|error| panic!("configure transaction executor slot {slot}: {error}"));

        // Epoch-boundary partitioned rewards (agave `process_new_epoch`'s
        // `begin_partitioned_rewards` + `distribute_partitioned_epoch_rewards`, run
        // in `_new_from_parent` BEFORE the slot's txs). At the first slot of a new
        // epoch, compute + pay commissions + create the EpochRewards sysvar; then
        // every block pays one partition. Reward writes fold into THIS slot's
        // lattice delta (order-independent), read pre-tx account state. The epoch
        // context was already swapped to the new epoch by the feed's
        // `advance_epoch` (which also extended shred sigverify — a precondition for
        // the boundary block to have arrived at all).
        //
        // Feature activation is the FIRST boundary action (agave
        // `process_new_epoch` bank.rs:1749-1751 runs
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
        }
        self.distribute_partitioned_epoch_rewards(slot)?;

        // Agave writes SlotHashes, boundary-only StakeHistory, then Clock after
        // epoch processing and this block's partition distribution.
        let mut writes = self.advance_sysvars(slot, parent_slot);
        assert_eq!(writes.len(), 2, "SlotSysvars::advance write shape changed");
        let clock = writes.pop().expect("clock write");
        let slot_hashes = writes.pop().expect("SlotHashes write");
        self.apply_writes(slot, vec![slot_hashes], None)?;
        if epoch > parent_epoch {
            self.write_stake_history(slot)?;
        }
        self.apply_writes(slot, vec![clock], None)?;
        self.update_last_restart_slot(slot)?;
        self.refresh_sysvar_cache();
        Ok(slot_config)
    }

    fn begin_slot(&self) {
        let mut bh = lock_recover(&self.bankhash);
        bh.fee_collector.reset();
        bh.signature_count = 0;
        bh.touched.clear();
        bh.slot_initial.clear();
        bh.slot_final.clear();
    }

    /// The generic feature-activation gate-account write, ported verbatim from
    /// agave `Bank::compute_and_apply_new_feature_activations`
    /// (bank.rs:5592-5603): every feature pending at this boundary gets
    /// `activated_at = Some(boundary_slot)` written into its gate account,
    /// staged into THIS slot's lattice fold (parent value via the non-SVM
    /// `apply_writes` capture — agave seeds the same lt-hash parent from
    /// ancestors, bank.rs:1467-1485).
    ///
    /// Lamports are unchanged, so there is no capitalization adjustment, and
    /// gate accounts are neither stake nor vote accounts, so the direct
    /// stakes-cache mirror ignores them.
    ///
    /// The reserved-account-keys refresh that follows in agave
    /// (bank.rs:5605-5610) is covered structurally: `advance_epoch` rebuilt
    /// sanitize state via `derive_sanitize(post-activation feature_set)`,
    /// whose `ReservedAccountKeys::update_active_set` is the same call.
    fn apply_new_feature_activations(&self, slot: Slot) -> Result<(), ReplayStateError> {
        // Recompute the pending set from the store (identical to the
        // `advance_epoch` preflight's — nothing writes between the preflight
        // and the boundary block's prepare).
        let (_, pending) = features::active_feature_set_with_pending(&self.state, slot, true);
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
            // agave bank.rs:5593-5602 verbatim: a missing or unparseable gate
            // account is skipped (tolerant), and the write lands only if the
            // serialized Feature fits the existing account data.
            if let Some(overlay) = self.current_slot_state.get(feature_id)? {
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

        // Rent gates (bank.rs:5612-5650): `advance_epoch` already installed the
        // transitioned Rent in the epoch context; the boundary block rewrites
        // the rent sysvar account exactly as agave `update_rent`
        // (bank.rs:2494-2501 → `update_sysvar_account` bank.rs:2216-2230:
        // create with inherited lamports/rent_epoch, then
        // `adjust_sysvar_balance_for_rent` against the NEW rent — both
        // reproduced by `sysvars::sysvar_account`) with
        // `store_account_and_update_capitalization`'s lamports delta.
        if features::activates_rent_gate(&pending) {
            let ec = self.epoch_ctx();
            let id = sysvar::rent::id();
            let template = self
                .current_slot_state
                .get(&id)?
                .unwrap_or_else(|| panic!("required Rent sysvar {id} is absent"))
                .account;
            let account =
                crate::sysvars::sysvar_account(&template, &ec.rent, solana_rent::SIZE, &ec.rent);
            match account.lamports().cmp(&template.lamports()) {
                std::cmp::Ordering::Greater => {
                    self.capitalization
                        .fetch_add(account.lamports() - template.lamports(), Ordering::Relaxed);
                }
                std::cmp::Ordering::Less => {
                    self.capitalization
                        .fetch_sub(template.lamports() - account.lamports(), Ordering::Relaxed);
                }
                std::cmp::Ordering::Equal => {}
            }
            self.apply_writes(slot, vec![(id, account)], None)?;
        }

        // Builtin program transitions (agave
        // `apply_new_builtin_program_feature_transitions`, bank.rs:5695-5755):
        // per builtin, first the enable, then a configured core-BPF migration;
        // then the stateless-builtin migrations; precompiles are assert-empty
        // in 4.1.2 (guard-tested in `features`).
        //
        // Enables (bank.rs:5699-5712): the PROCESSOR half is `advance_epoch`'s
        // `register_builtins` rebuild from the post-activation feature set;
        // here the hash-bearing ACCOUNT half — agave `add_builtin_account`
        // (bank.rs:5996-6036). A genuine native-loader-owned account is kept
        // as-is; a squatter is burned + purged (bank.rs:2844-2853) and the
        // bogus executable native account (data = name, inherited-lamports
        // fallback 1, INITIAL_RENT_EPOCH) is stored with
        // `store_account_and_update_capitalization`'s delta. The squatter's
        // intermediate zero-lamport store is collapsed into the final account
        // write (state- and lattice-identical: the fold mixes the pre-slot
        // initial out and the final account in).
        //
        // Migrations: agave WARNS AND CONTINUES on a migration/upgrade failure
        // (bank.rs:5726-5730, 5748-5752, 5677-5681; error-and-continue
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
                    .current_slot_state
                    .get(&builtin.program_id)?
                    .map(|o| o.account);
                let genuine = existing
                    .as_ref()
                    .is_some_and(|a| solana_sdk_ids::native_loader::check_id(a.owner()));
                if !genuine {
                    if let Some(account) = &existing {
                        // Malicious squatter at the program id: burn its
                        // lamports (bank.rs:2844-2853).
                        self.capitalization
                            .fetch_sub(account.lamports(), Ordering::Relaxed);
                    }
                    let account = AccountSharedData::from(solana_account::Account {
                        // `inherit_specially_retained_account_fields(&None)`:
                        // RENT_UNADJUSTED_INITIAL_BALANCE = 1,
                        // INITIAL_RENT_EPOCH = 0 (bank.rs:2232-2250).
                        lamports: 1,
                        data: builtin.name.as_bytes().to_vec(),
                        owner: solana_sdk_ids::native_loader::id(),
                        executable: true,
                        rent_epoch: 0,
                    });
                    self.capitalization
                        .fetch_add(account.lamports(), Ordering::Relaxed);
                    tracing::info!(
                        name = builtin.name,
                        program_id = %builtin.program_id,
                        slot,
                        "builtin program enabled at epoch boundary"
                    );
                    self.apply_writes(slot, vec![(builtin.program_id, account)], None)?;
                }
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
                // agave bank.rs:5726-5730 — warn and continue.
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
                // agave bank.rs:5748-5752 — warn and continue.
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
        // p-token loader-v2 replacement (bank.rs:5668-5682) — warn-continue.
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
        // stake-v5 core-BPF upgrade (bank.rs:5684-5692) — error-and-continue.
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
        Ok(())
    }

    /// Verbatim `Bank::migrate_builtin_to_core_bpf`
    /// (core_bpf_migration/mod.rs:228-316). agave's accounts-data-size delta
    /// tracking (mod.rs:258-270, 312-313) is off-chain accounting bm does not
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
        // agave datapoint_info!(config.datapoint_name, slot) — mod.rs:234.
        tracing::info!(
            name = config.datapoint_name,
            slot,
            "core-BPF builtin migration"
        );
        let reader = MigrationStoreReader(&self.current_slot_state);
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
        // Attempt serialization first before modifying anything (mod.rs:252-256).
        let new_target_program_account =
            mig::new_target_program_account(&ec.rent, &target.program_data_address)?;
        let new_target_program_data_account = mig::new_target_program_data_account(
            &ec.rent,
            slot,
            &source,
            config.upgrade_authority_address,
        )?;
        // ELF validation + program-cache deploy (mod.rs:272-278).
        self.directly_invoke_loader_v3_deploy(
            slot,
            &target.program_address,
            new_target_program_data_account.data(),
        )?;
        // Capitalization burn/fund (mod.rs:280-295).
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
        // (mod.rs:297-303). The clear-to-default is a zero-lamport write =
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
        // (mod.rs:305-310).
        self.executor
            .remove_builtin_program(&target.program_address)
            .map_err(|error| {
                crate::core_bpf_migration::CoreBpfMigrationError::Executor(error.to_string())
            })?;
        Ok(())
    }

    /// Verbatim `Bank::upgrade_core_bpf_program`
    /// (core_bpf_migration/mod.rs:332-390).
    fn upgrade_core_bpf_program(
        &self,
        slot: Slot,
        core_bpf_program_address: &Pubkey,
        source_buffer_address: &Pubkey,
        datapoint_name: &'static str,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration as mig;
        tracing::info!(name = datapoint_name, slot, "core-BPF program upgrade");
        let reader = MigrationStoreReader(&self.current_slot_state);
        let target = mig::TargetCoreBpf::new_checked(&reader, core_bpf_program_address)?;
        let source = mig::SourceBuffer::new_checked(&reader, source_buffer_address)?;
        let ec = self.epoch_ctx();
        // Attempt serialization first (mod.rs:343-345); the upgrade keeps the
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
        // Capitalization (mod.rs:365-377): the program account is not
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
    /// (core_bpf_migration/mod.rs:410-482).
    fn upgrade_loader_v2_program_with_loader_v3_program(
        &self,
        slot: Slot,
        loader_v2_bpf_program_address: &Pubkey,
        source_buffer_address: &Pubkey,
        allow_prefunded: bool,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration as mig;
        tracing::info!(slot, "loader-v2 → loader-v3 program replacement");
        let reader = MigrationStoreReader(&self.current_slot_state);
        let target =
            mig::TargetBpfV2::new_checked(&reader, loader_v2_bpf_program_address, allow_prefunded)?;
        let source = mig::SourceBuffer::new_checked(&reader, source_buffer_address)?;
        let ec = self.epoch_ctx();
        // Loader v2 programs have no upgrade authority — pass `None`
        // (mod.rs:426-429).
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

    /// Verbatim `Bank::update_captalization` [sic] (mod.rs:484-502).
    fn update_migration_capitalization(
        &self,
        lamports_to_burn: u64,
        lamports_to_fund: u64,
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        use crate::core_bpf_migration::CoreBpfMigrationError;
        match lamports_to_burn.cmp(&lamports_to_fund) {
            std::cmp::Ordering::Greater => {
                self.capitalization.fetch_sub(
                    lamports_to_burn
                        .checked_sub(lamports_to_fund)
                        .ok_or(CoreBpfMigrationError::ArithmeticOverflow)?,
                    Ordering::Relaxed,
                );
            }
            std::cmp::Ordering::Less => {
                self.capitalization.fetch_add(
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
    /// (core_bpf_migration/mod.rs:132-226): validate the ELF against the
    /// current runtime environment through the REAL loader-v3 deploy path and
    /// merge the produced entry into the global program cache — a migrated
    /// program missing from the cache would diverge every subsequent slot.
    fn directly_invoke_loader_v3_deploy(
        &self,
        slot: Slot,
        program_id: &Pubkey,
        programdata: &[u8],
    ) -> Result<(), crate::core_bpf_migration::CoreBpfMigrationError> {
        let data_len = programdata.len();
        let programdata_metadata_size = UpgradeableLoaderState::size_of_programdata_metadata();
        let elf = &programdata[programdata_metadata_size..];
        self.executor
            .deploy_program(
                ProgramDeployment {
                    slot,
                    program_id: *program_id,
                    loader: solana_sdk_ids::bpf_loader_upgradeable::id(),
                    account_size: UpgradeableLoaderState::size_of_program()
                        .saturating_add(data_len),
                    elf,
                },
                &self.current_slot_state,
            )
            .map_err(|error| {
                crate::core_bpf_migration::CoreBpfMigrationError::Executor(error.to_string())
            })
    }

    fn write_stake_history(&self, slot: Slot) -> Result<(), ReplayStateError> {
        let cache = self
            .ready_stakes_cache()
            .expect("epoch boundary requires a restored replay stake cache");
        let history = cache.history();
        let id = sysvar::stake_history::id();
        let template = self
            .current_slot_state
            .get(&id)?
            .unwrap_or_else(|| panic!("required StakeHistory sysvar {id} is absent"))
            .account;
        let account = crate::sysvars::sysvar_account(
            &template,
            &history,
            StakeHistory::size_of(),
            &self.epoch_ctx().rent,
        );
        match account.lamports().cmp(&template.lamports()) {
            std::cmp::Ordering::Greater => {
                self.capitalization
                    .fetch_add(account.lamports() - template.lamports(), Ordering::Relaxed);
            }
            std::cmp::Ordering::Less => {
                self.capitalization
                    .fetch_sub(template.lamports() - account.lamports(), Ordering::Relaxed);
            }
            std::cmp::Ordering::Equal => {}
        }
        self.apply_writes(slot, vec![(id, account)], None)?;
        Ok(())
    }

    /// Agave `Bank::update_last_restart_slot` (bank.rs:2314-2347): run for
    /// every bank and write only when the greatest registered fork at or below
    /// this slot differs from the stored sysvar value.
    fn update_last_restart_slot(&self, slot: Slot) -> Result<(), ReplayStateError> {
        let id = sysvar::last_restart_slot::id();
        let current_account = self.current_slot_state.get(&id)?.map(|entry| entry.account);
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

        let template = current_account.unwrap_or_default();
        let account = crate::sysvars::sysvar_account(
            &template,
            &LastRestartSlot { last_restart_slot },
            solana_last_restart_slot::SIZE,
            &self.epoch_ctx().rent,
        );
        match account.lamports().cmp(&template.lamports()) {
            std::cmp::Ordering::Greater => {
                self.capitalization
                    .fetch_add(account.lamports() - template.lamports(), Ordering::Relaxed);
            }
            std::cmp::Ordering::Less => {
                self.capitalization
                    .fetch_sub(template.lamports() - account.lamports(), Ordering::Relaxed);
            }
            std::cmp::Ordering::Equal => {}
        }
        self.apply_writes(slot, vec![(id, account)], None)?;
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

    /// Agave `maybe_burn_vat_from_staked_accounts` (bank.rs:2436-2487).
    /// This is called only for the selected snapshot that was newly published
    /// as `EpochStakes`; the dual feature gate remains intact even though bm's
    /// documented Alpenglow refusal currently makes the transfer unreachable.
    fn maybe_burn_vat_from_staked_accounts(
        &self,
        slot: Slot,
        vote_accounts: &ReplayVoteAccounts,
    ) -> Result<(), ReplayStateError> {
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
                .current_slot_state
                .get(vote_pubkey)?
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
            .current_slot_state
            .get(&incinerator_id)?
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
        let id = sysvar::epoch_rewards::id();
        let template = self
            .current_slot_state
            .get(&id)
            .unwrap_or_else(|error| panic!("read EpochRewards sysvar {id}: {error}"))
            .map(|account| account.account)
            .unwrap_or_default();
        crate::sysvars::sysvar_account(
            &template,
            epoch_rewards,
            solana_epoch_rewards::SIZE,
            &self.epoch_ctx().rent,
        )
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
        distribution_vote_accounts: &ReplayVoteAccounts,
    ) -> Result<(), ReplayStateError> {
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
        // agave `filter_stake_delegations` (calculation.rs:393-411), applied
        // ONCE (calculation.rs:192) before `calculate_rewards_for_partitioning`
        // so it gates BOTH the points denominator and the reward pass: with
        // `stake_minimum_delegation_for_rewards` active, delegations below
        // `get_minimum_delegation(v5).max(LAMPORTS_PER_SOL)` are excluded.
        // `get_minimum_delegation` (stake_utils.rs:20-27) is 1 SOL when
        // stake-v5 is active, else 1 lamport — the `.max` makes the effective
        // minimum exactly 1 SOL either way.
        let min_stake_delegation = minimum_reward_delegation(&feature_set);
        let stake_accounts: Vec<(Pubkey, StakeStateV2)> = cache
            .stake_accounts()
            .into_iter()
            .map(|(pubkey, (_account, state))| (pubkey, state))
            .filter(|(_pubkey, state)| match (min_stake_delegation, state) {
                (Some(min), StakeStateV2::Stake(_m, stake, _f)) => stake.delegation.stake >= min,
                _ => true,
            })
            .collect();
        let stake_history = cache.history();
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
                        .map(|(pk, acct)| {
                            // Every frozen epoch-stakes account passed
                            // `VoteAccount::try_from` at manifest parse /
                            // publish time; one failing HERE means a corrupt
                            // artifact, and silently dropping it would fall
                            // through to the wrong commission tier (the
                            // restore path already hard-errors on this).
                            let va = VoteAccount::try_from(acct).unwrap_or_else(|error| {
                                panic!("frozen epoch-{epoch} vote account {pk} is invalid: {error}")
                            });
                            (
                                pk,
                                rewards::commission_bps(va.vote_state_view(), commission_in_bps),
                            )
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
        // `None` (calculation.rs:701) and `calculate_validator_rewards`
        // `unwrap_or_default()`s to an EMPTY reward set (calculation.rs:338) —
        // so no credits-only stake writes happen and `num_partitions` is
        // computed from the empty set (= 1). Running the redeem loop here with
        // `PointValue{0,0}` would instead emit force-credit updates for every
        // delegation and a diverging hashed `num_partitions`.
        let mut all_stake_rewards: Vec<StakeRewardItem> = Vec::new();
        let mut commissions: HashMap<Pubkey, u64> = HashMap::new();
        let redeemable: &[(Pubkey, StakeStateV2)] = if total_points == 0 {
            &[]
        } else {
            &stake_accounts
        };
        for (pk, state) in redeemable {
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
            // Agave deliberately reloads the CURRENT commission destination
            // after epoch-stake generation (and possible VAT writes) instead of
            // storing the earlier reward-calculation snapshot.
            let Some(mut acct) = self
                .current_slot_state
                .get(vote_pubkey)?
                .map(|entry| entry.account)
            else {
                continue;
            };
            if acct.checked_add_lamports(*commission).is_err() {
                continue;
            }
            writes.push((*vote_pubkey, acct));
            total_commissions = total_commissions.saturating_add(*commission);
        }
        // "verify that we didn't pay any more than we expected to" — agave
        // distribute_reward_commissions (calculation.rs:249): the inflation
        // pool bounds commissions + deferred stake rewards.
        let total_stake_rewards: u64 = all_stake_rewards.iter().map(|item| item.stake_reward).sum();
        assert!(
            point_value.rewards >= total_commissions + total_stake_rewards,
            "epoch reward over-payment: pool {} < commissions {total_commissions} + stake \
             rewards {total_stake_rewards} (agave calculation.rs:249)",
            point_value.rewards,
        );
        self.capitalization
            .fetch_add(total_commissions, Ordering::Relaxed);

        // Partition count + distribution schedule (agave get_reward_distribution_num_blocks;
        // mainnet is past warmup so the warmup-forces-1 branch is omitted).
        let slots_per_epoch = self.epoch_schedule.get_slots_in_epoch(current_epoch);
        let num_partitions = if self.epoch_schedule.warmup
            && current_epoch < self.epoch_schedule.first_normal_epoch
        {
            1
        } else {
            rewards::reward_distribution_num_blocks(all_stake_rewards.len(), slots_per_epoch)
                as usize
        };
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

        // agave asserts this at sysvar creation (sysvar.rs:31) independently of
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
        let old_epoch_rewards_lamports = self
            .current_slot_state
            .get(&epoch_rewards_id)?
            .map(|account| account.account.lamports())
            .unwrap_or(0);
        let epoch_rewards_account = self.build_epoch_rewards_account(&epoch_rewards);
        let epoch_rewards_lamport_delta = epoch_rewards_account
            .lamports()
            .checked_sub(old_epoch_rewards_lamports)
            .expect("EpochRewards sysvar cannot shrink during boundary creation");
        writes.push((epoch_rewards_id, epoch_rewards_account));
        self.apply_writes(boundary_slot, writes, None)?;
        self.capitalization
            .fetch_add(epoch_rewards_lamport_delta, Ordering::Relaxed);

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
    fn distribute_partitioned_epoch_rewards(&self, slot: Slot) -> Result<(), ReplayStateError> {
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
        // agave asserts the distribution fits inside one epoch of blocks
        // (distribution.rs:102-108); the partition-count clamp guarantees it.
        assert!(
            self.epoch_schedule
                .get_slots_in_epoch(self.epoch_schedule.get_epoch(slot))
                > num_partition_blocks,
            "epoch reward distribution spans a whole epoch: {num_partition_blocks} partition \
             blocks (agave distribution.rs:102-108)",
        );
        let distribution_end = active.distribution_starting_block_height + num_partition_blocks;
        let partition_index = (block_height - active.distribution_starting_block_height) as usize;

        let mut writes: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        let mut distributed: u64 = 0;
        let mut burned: u64 = 0;
        if block_height < distribution_end {
            let indices = active.partitions.as_ref().unwrap()[partition_index].clone();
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
                assert_eq!(
                    old_stake.delegation.stake.saturating_add(item.stake_reward),
                    item.new_stake.delegation.stake,
                    "stake reward assertion (agave distribution.rs:212)"
                );
                if acct.checked_add_lamports(item.stake_reward).is_err() {
                    burned = burned
                        .checked_add(item.stake_reward)
                        .expect("burned stake rewards overflow");
                    continue;
                }
                // Agave stores the new stake state IN PLACE (`account.set_state`,
                // partitioned_epoch_rewards/distribution.rs:219-225): bincode into
                // the EXISTING data buffer, length unchanged. Canonical stake
                // accounts are 200 bytes while `StakeStateV2::Stake` serializes to
                // 197 — replacing the buffer (`set_data_from_slice`) would shrink
                // the account and diverge the accounts lattice hash on the first
                // nonempty reward partition. A failed in-place write burns the
                // reward, exactly as agave (distribution.rs:288-294).
                let new_state = StakeStateV2::Stake(meta, item.new_stake, flags);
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
        self.capitalization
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

    /// Build the bank-construction sysvar writes (SlotHashes + Clock).
    fn advance_sysvars(
        &self,
        slot: Slot,
        parent_slot: Slot,
    ) -> Vec<(Pubkey, solana_account::AccountSharedData)> {
        let slots_per_epoch = self.epoch_schedule.slots_per_epoch;
        let bh = lock_recover(&self.bankhash);
        let mut sysvars = self.sysvars.lock().unwrap();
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
        self.executor
            .refresh_sysvar_cache(&self.current_slot_state)
            .unwrap_or_else(|error| panic!("refresh transaction executor sysvars: {error}"));
    }

    fn slot_execution_config(
        &self,
        slot: Slot,
        parent_slot: Slot,
        epoch: Epoch,
    ) -> SlotExecutionConfig {
        // The execution blockhash is the PARENT slot's blockhash, held constant
        // for the whole slot — exactly agave's `bank.last_blockhash()` during
        // slot execution (the slot's own blockhash is registered only at the
        // boundary tick, after all batches). It seeds durable-nonce derivation
        // (`DurableNonce::from_blockhash`), so it must NOT be the per-entry hash.
        let (exec_blockhash, recent_blockhashes) = {
            let window = self.recent_blockhashes.lock().unwrap();
            // F3: fail loud on an empty window rather than seeding a zero
            // blockhash. The window is always seeded (manifest 151-entry queue,
            // then every finalize pushes the slot's hash), so empty is a bug — and
            // a zero head would silently mis-seed durable-nonce derivation AND the
            // S1 PoH entry-hash `start_hash`, spuriously failing verification.
            let head = *window.front().expect(
                "blockhash-validity window is empty — cannot derive the execution blockhash",
            );
            (head, window.iter().copied().collect::<Vec<_>>())
        };
        let effective_deployment_epoch = self.epoch_schedule.get_epoch(slot.saturating_add(1));
        SlotExecutionConfig::new(
            slot,
            parent_slot,
            epoch,
            effective_deployment_epoch,
            exec_blockhash,
            recent_blockhashes,
            LAMPORTS_PER_SIGNATURE,
        )
        .expect("replay slot execution config must satisfy driver invariants")
    }

    pub(crate) fn prepare_entry(
        &self,
        slot: &SlotExecutionConfig,
        transactions: &[VersionedTransaction],
    ) -> Result<E::PreparedEntry, BoxedExecutorError> {
        self.executor
            .prepare_entry(
                crate::ports::PrepareEntry { slot, transactions },
                &self.current_slot_state,
            )
            .map_err(|error| Box::new(error) as BoxedExecutorError)
    }

    pub(crate) fn execute_entry(
        &self,
        slot: &SlotExecutionConfig,
        prepared: &E::PreparedEntry,
    ) -> Result<EntryEffects, BoxedExecutorError> {
        self.executor
            .execute_entry(
                crate::ports::ExecuteEntry { slot, prepared },
                &self.current_slot_state,
            )
            .map_err(|error| Box::new(error) as BoxedExecutorError)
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
        group: Vec<EntryEffects>,
    ) -> Result<ApplyWritesProfile, ReplayStateError> {
        {
            let mut bh = lock_recover(&self.bankhash);
            for entry in &group {
                bh.signature_count = bh.signature_count.saturating_add(entry.signature_count);
                bh.fee_collector.accumulate(&FeeDetails::new(
                    entry.fees.transaction_fee,
                    entry.fees.prioritization_fee,
                ));
            }
        }

        let mut profile = ApplyWritesProfile::default();
        for entry in group {
            let writes = entry
                .writes
                .into_iter()
                .map(|update| (update.pubkey, update.account))
                .collect();
            let initial_states = entry
                .writable_prestates
                .into_iter()
                .map(|prestate| {
                    (
                        prestate.pubkey,
                        prestate.account.map(|account| account.account),
                    )
                })
                .collect();
            let applied = self.apply_writes(slot, writes, Some(&initial_states))?;
            self.current_slot_state.stage_stake_updates(
                entry
                    .successful_loaded_accounts
                    .into_iter()
                    .map(|loaded| (loaded.pubkey, loaded.account)),
            );
            profile.ns = profile.ns.saturating_add(applied.ns);
            profile.calls = profile.calls.saturating_add(applied.calls);
            profile.staged_writes = profile.staged_writes.saturating_add(applied.staged_writes);
        }
        Ok(profile)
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
            let source = self.epoch_source.as_ref().unwrap_or_else(|| {
                panic!(
                    "custom_commission_collector active but no EpochSource wired — cannot \
                     source the leader-schedule epoch-stakes vote accounts \
                     (fee_distribution.rs:127-137)"
                )
            });
            let accounts = source.epoch_vote_accounts(ec.epoch).unwrap_or_else(|| {
                panic!(
                    "custom_commission_collector active but epoch {} vote accounts are \
                     unavailable from the epoch source",
                    ec.epoch
                )
            });
            let map = accounts
                .into_iter()
                .map(|(vote_pubkey, account)| {
                    let va = VoteAccount::try_from(account).unwrap_or_else(|error| {
                        panic!(
                            "frozen epoch-{} vote account {vote_pubkey} is invalid: {error}",
                            ec.epoch
                        )
                    });
                    (
                        vote_pubkey,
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
    /// handlers have joined), bm's analog of agave's `thread_pool_foreground`
    /// (accounts_lt_hash.rs:192-197).
    pub fn finalize_slot(
        &self,
        slot: Slot,
        parent_slot: Slot,
        last_blockhash: Hash,
        pool: &rayon::ThreadPool,
    ) -> Result<(Hash, ReplayCheckpoint), ReplayStateError> {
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
                        .current_slot_state
                        .get(&collector_id)?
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
                        .current_slot_state
                        .get(&leader.id)?
                        .map(|overlay| overlay.account)
                        .unwrap_or_default();
                    match fees::deposit_to_leader(&account, deposit, &ec.rent) {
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
        if incinerator_touched {
            let incinerator_balance = self
                .current_slot_state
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
            &self.hard_forks,
            slot,
            parent_slot,
        );
        bh.bank_hashes.insert(slot, bank_hash);
        bh.bank_hashes
            .retain(|chained, _| *chained + CHAIN_RETAIN >= slot);

        // Capture the resume checkpoint from the now-frozen slot state: the
        // lattice accumulator, the parent-hash chain, and (below) the blockhash
        // window. Serialization of these bounded in-memory structures is
        // effectively infallible; a failure here is a bug, so fail loud.
        let lt_hash = bh.accumulator.to_bytes().to_vec();
        let bank_hashes = serialize_bank_hashes(&bh.bank_hashes);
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
        let mut sections = crate::ports::CheckpointSections::default();
        if let Some(source) = &self.epoch_source {
            sections
                .insert(
                    CheckpointSection::new(
                        EPOCH_SOURCE_CHECKPOINT_SECTION,
                        source.checkpoint_blob(),
                    )
                    .expect("fixed epoch-source checkpoint section is valid"),
                )
                .expect("epoch-source checkpoint section is unique and bounded");
        }
        // The running inflation curve travels with every checkpoint so a
        // resume after an inflation-transition boundary (bank.rs:5652-5661)
        // restores the exact bank value instead of the manifest's.
        sections
            .insert(
                CheckpointSection::new(
                    INFLATION_CHECKPOINT_SECTION,
                    bincode::serialize(&self.epoch_ctx().inflation)
                        .expect("serialize running inflation"),
                )
                .expect("fixed inflation checkpoint section is valid"),
            )
            .expect("inflation checkpoint section is unique and bounded");

        // Return the slot's checkpoint WITHOUT sealing. The feed first records
        // this computed hash + this block's successful vote transactions, then
        // appends the oracle's pending state to the checkpoint before sealing.
        Ok((
            bank_hash,
            ReplayCheckpoint {
                lt_hash,
                bank_hashes,
                recent_blockhashes,
                running_state,
                // Extension sections (schema v8). The feed appends the oracle's
                // pending-reconciliation blob before sealing (Backlog #6).
                sections,
            },
        ))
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
    ) -> Result<ApplyWritesProfile, ReplayStateError> {
        if writes.is_empty() {
            return Ok(ApplyWritesProfile::default());
        }
        let start = Instant::now();
        let staged_writes = writes.len() as u64;
        // SVM writes are reflected through EntryExec's successful-transaction
        // account list, never through their net write-set (which also contains
        // failed/fees-only rollback accounts). Direct Bank::store_accounts-style
        // writes use this list after stage_commit succeeds.
        let direct_stake_updates = initials.is_none().then(|| writes.clone());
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
                        self.current_slot_state
                            .get(pubkey)?
                            .map(|overlay| overlay.account),
                    ));
                }
                let mut bh = lock_recover(&self.bankhash);
                for (pubkey, prev) in prevs {
                    bh.slot_initial.entry(pubkey).or_insert(prev);
                }
            }
        }
        self.current_slot_state.stage(slot, writes);
        if let Some(updates) = direct_stake_updates {
            self.current_slot_state.stage_stake_updates(updates);
        }
        Ok(ApplyWritesProfile {
            ns: elapsed_ns(start),
            calls: 1,
            staged_writes,
        })
    }

    fn ready_stakes_cache(&self) -> Option<Arc<ReplayStakesCache>> {
        let cache = self.stakes_cache.as_ref()?;
        assert!(
            self.stakes_cache_ready.load(Ordering::Acquire),
            "replay started before the stake cache durable delta was initialized"
        );
        if let Some(child) = self.child.lock().unwrap().as_ref() {
            child.stakes_cache.clone()
        } else if let Some(pending) = self.pending_epoch.lock().unwrap().as_ref() {
            Some(pending.stakes_cache.clone())
        } else {
            Some(cache.clone())
        }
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

/// Agave `filter_stake_delegations` minimum (calculation.rs:393-411,
/// stake_utils.rs:20-27), shared by fresh boundary calculation and active-
/// reward reconstruction after restart.
fn minimum_reward_delegation(feature_set: &FeatureSet) -> Option<u64> {
    if !feature_set.is_active(&agave_feature_set::stake_minimum_delegation_for_rewards::id()) {
        return None;
    }
    const LAMPORTS_PER_SOL: u64 = 1_000_000_000;
    let v5_min = if feature_set.is_active(&agave_feature_set::upgrade_bpf_stake_program_to_v5::id())
    {
        LAMPORTS_PER_SOL
    } else {
        1
    };
    Some(v5_min.max(LAMPORTS_PER_SOL))
}

/// Verbatim `solana-account 4.3.1` `shared_serialize_data` (lib.rs:361-369),
/// the implementation behind agave's `account.set_state` in partitioned reward
/// distribution (distribution.rs:219-225): refuse a state larger than the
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

fn rw_read_recover<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn rw_write_recover<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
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
fn seed_vote_timestamps<S: ReplayState>(
    store: &S,
    epoch_stakes: &HashMap<Pubkey, (u64, ())>,
) -> HashMap<Pubkey, (Slot, UnixTimestamp)> {
    use rayon::prelude::*;
    epoch_stakes
        .par_iter()
        .filter_map(|(vote_pubkey, _)| {
            let overlay = store.load_account(vote_pubkey).unwrap_or_else(|e| {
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
fn read_sysvar_account<S: ReplayState>(
    store: &S,
    id: &Pubkey,
) -> solana_account::AccountSharedData {
    // A StoreError reading a sysvar template is FATAL (a masked error would seed
    // a default sysvar and diverge the bank hash); genuine absence defaults.
    store
        .load_account(id)
        .unwrap_or_else(|e| panic!("fatal store error reading sysvar {id}: {e}"))
        .map(|overlay| overlay.account)
        .unwrap_or_default()
}

/// Read a REQUIRED sysvar value: a genuine absence or a parse failure is FATAL
/// (F3 — for protocol-critical sysvars like Rent there is no correct default; a
/// silent `unwrap_or_default` would seed a wrong value and diverge the bank
/// hash). Tolerates agave's zero-padding the same way `read_sysvar` does.
fn read_sysvar_required<T: serde::de::DeserializeOwned, S: ReplayState>(
    store: &S,
    id: &Pubkey,
    what: &str,
) -> T {
    let account = store
        .load_account(id)
        .unwrap_or_else(|e| panic!("fatal store error reading required sysvar {what} ({id}): {e}"))
        .unwrap_or_else(|| panic!("required sysvar {what} ({id}) is absent from the store"));
    bincode::deserialize::<T>(account.account.data())
        .unwrap_or_else(|e| panic!("failed to deserialize required sysvar {what} ({id}): {e}"))
}

/// Deserialize a sysvar value from its snapshot account (default if absent).
/// agave's stored sysvars are zero-padded past the live bytes, so this mirrors
/// agave's own `from_account` (plain bincode, trailing bytes ignored).
fn read_sysvar<T: serde::de::DeserializeOwned + Default, S: ReplayState>(
    store: &S,
    id: &Pubkey,
) -> T {
    // A StoreError is FATAL; genuine absence (or a short/padded value) defaults,
    // mirroring agave's `from_account`.
    store
        .load_account(id)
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

fn feature_activations(feature_set: &FeatureSet) -> Vec<FeatureActivation> {
    feature_set
        .active()
        .iter()
        .map(|(feature_id, activated_at)| FeatureActivation {
            feature_id: *feature_id,
            activated_at: *activated_at,
        })
        .collect()
}

fn epoch_execution_config(context: &EpochContext) -> EpochExecutionConfig {
    EpochExecutionConfig::new(
        context.epoch,
        context.svm_stakes.clone(),
        feature_activations(&context.feature_set),
        context.rent.clone(),
    )
    .expect("validated replay epoch execution config")
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_rent::Rent;
    use solana_stake_interface::{
        stake_flags::StakeFlags,
        state::{Delegation, Meta, Stake},
    };
    use std::sync::atomic::AtomicBool;

    use crate::ports::AccountReader;
    use crate::stakes::ReplayStakesSeed;

    const TEST_RESUME_SLOT: Slot = 42;

    fn empty_checkpoint() -> ReplayCheckpoint {
        ReplayCheckpoint {
            lt_hash: Vec::new(),
            bank_hashes: Vec::new(),
            recent_blockhashes: Vec::new(),
            running_state: Vec::new(),
            sections: crate::ports::CheckpointSections::default(),
        }
    }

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

        fn publish_epoch(
            &self,
            epoch: Epoch,
            _vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
        ) -> Result<(), String> {
            self.catalog
                .publish(
                    EpochStakeContext::new(
                        epoch,
                        vec![bm_epoch::EpochStakeRecord {
                            vote_pubkey: self.vote_pubkey,
                            stake: 1,
                            authorized_voter: Pubkey::new_unique(),
                        }],
                    )
                    .unwrap(),
                )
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
        )
    }

    fn stake_cache_test_driver() -> (
        ReplayDriver<crate::MemoryReplayState, crate::test_executor::TestExecutor>,
        Arc<ReplayStakesCache>,
    ) {
        test_driver_with_accounts(&[])
    }

    fn test_driver_with_accounts(
        extra_accounts: &[(Pubkey, AccountSharedData)],
    ) -> (
        ReplayDriver<crate::MemoryReplayState, crate::test_executor::TestExecutor>,
        Arc<ReplayStakesCache>,
    ) {
        let rent = Rent::default();
        let rent_data = bincode::serialize(&rent).unwrap();
        let stake_history_data = bincode::serialize(&StakeHistory::default()).unwrap();
        let recent_blockhashes_data = vec![0u8; MAX_RECENT_BLOCKHASHES * 40 + 8];
        let sysvar_account = |lamports: u64, data: Vec<u8>| {
            let mut account = AccountSharedData::new(lamports, data.len(), &sysvar::id());
            account.set_data_from_slice(&data);
            account
        };
        let mut accounts = vec![
            (
                sysvar::rent::id(),
                sysvar_account(rent.minimum_balance(rent_data.len()).max(1), rent_data),
            ),
            (
                sysvar::stake_history::id(),
                sysvar_account(
                    rent.minimum_balance(StakeHistory::size_of()).max(1),
                    stake_history_data,
                ),
            ),
            (
                sysvar::recent_blockhashes::id(),
                sysvar_account(
                    rent.minimum_balance(recent_blockhashes_data.len()).max(1),
                    recent_blockhashes_data,
                ),
            ),
        ];
        accounts.extend(extra_accounts.iter().cloned());
        let state = Arc::new(crate::MemoryReplayState::new(
            1,
            accounts.into_iter().map(|(pubkey, account)| {
                (
                    pubkey,
                    crate::ports::VersionedAccount {
                        account,
                        modified_slot: 1,
                    },
                )
            }),
        ));

        let epoch_schedule = EpochSchedule::default();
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
            vec![bm_epoch::EpochStakeRecord {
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
                vec![bm_epoch::EpochStakeRecord {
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
            crate::test_executor::TestExecutor::default(),
            state,
            clock,
            epoch_schedule,
            epoch_stake_catalog,
            Some(cache.clone()),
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
        (driver, cache)
    }

    #[test]
    fn epoch_advance_activates_cache_and_publishes_svm_context() {
        let (mut driver, cache) = stake_cache_test_driver();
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
                        vec![bm_epoch::EpochStakeRecord {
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
        let parent_frontier = driver.current_slot();
        let parent_clock = driver
            .state
            .load_account(&sysvar::clock::id())
            .unwrap()
            .map(|account| account.account);
        let parent_executor = driver.executor.installed_lineage();

        assert!(driver.advance_epoch(boundary_slot).unwrap());
        assert_eq!(
            cache.epoch(),
            old_epoch,
            "boundary cache remains parent-private"
        );
        assert!(catalog.get(target_epoch).is_some());
        if target_epoch != new_epoch {
            assert!(source.published.load(Ordering::Relaxed));
        }
        assert_eq!(
            driver.epoch_beyond_support(boundary_slot),
            Some(new_epoch),
            "metadata publication must not advance replay epoch authority"
        );
        driver.reserve_child().unwrap();
        driver
            .prepare_slot(boundary_slot, driver.current_slot())
            .unwrap();
        assert_eq!(
            driver.executor.installed_lineage(),
            parent_executor,
            "boundary executor configuration remains child-private"
        );
        let (installed_tx, installed_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        driver.inject_post_install_hook(move || {
            installed_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        driver.inject_post_install_failure();
        std::thread::scope(|scope| {
            let install = scope.spawn(|| {
                driver.install_and_apply_current_slot(boundary_slot, &mut empty_checkpoint())
            });
            installed_rx.recv().unwrap();
            let (observed_tx, observed_rx) = std::sync::mpsc::sync_channel(1);
            let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
            let driver_ref = &driver;
            let observer = scope.spawn(move || {
                started_tx.send(()).unwrap();
                observed_tx.send(driver_ref.current_slot()).unwrap();
            });
            started_rx.recv().unwrap();
            assert!(
                observed_rx
                    .recv_timeout(std::time::Duration::from_millis(20))
                    .is_err(),
                "frontier read exposed temporary companion lineage"
            );
            release_tx.send(()).unwrap();
            assert!(install.join().unwrap().is_err());
            observer.join().unwrap();
            assert_eq!(observed_rx.recv().unwrap(), parent_frontier);
        });
        assert_eq!(
            driver.executor.install_count(),
            0,
            "post-install failure must roll executor lineage back before returning"
        );
        driver.abort_current_slot();
        assert_eq!(driver.current_slot(), parent_frontier);
        assert_eq!(cache.epoch(), old_epoch);
        assert_eq!(driver.executor.installed_lineage(), parent_executor);
        assert_eq!(driver.epoch_beyond_support(boundary_slot), Some(new_epoch));
        assert_eq!(
            driver
                .state
                .load_account(&sysvar::clock::id())
                .unwrap()
                .map(|account| account.account),
            parent_clock,
            "failed boundary must not publish its Clock account"
        );

        // Immutable artifact/catalog metadata survives the failed attempt, but
        // the same boundary can be rebuilt and installed without losing its
        // logical update-epoch-stakes branch.
        driver.lineage_state.store(LINEAGE_READY, Ordering::Release);
        assert!(driver.advance_epoch(boundary_slot).unwrap());
        driver.reserve_child().unwrap();
        driver
            .prepare_slot(boundary_slot, driver.current_slot())
            .unwrap();
        driver
            .install_and_apply_current_slot(boundary_slot, &mut empty_checkpoint())
            .unwrap();
        assert_eq!(cache.epoch(), new_epoch);
        assert!(cache.history().get(old_epoch).is_some());
        assert_eq!(driver.epoch_beyond_support(boundary_slot), None);
        assert_eq!(
            driver.executor.installed_lineage(),
            (new_epoch, boundary_slot)
        );
        let stored_history: StakeHistory = bincode::deserialize(
            driver
                .state
                .load_account(&sysvar::stake_history::id())
                .unwrap()
                .unwrap()
                .account
                .data(),
        )
        .unwrap();
        assert_eq!(stored_history, cache.history());
        driver.block_height.store(1, Ordering::Relaxed);
        *driver.reward_status.lock().unwrap() = crate::rewards::RewardStatus::Inactive;
        driver.restore_partitioned_rewards_if_active().unwrap();
        assert!(matches!(
            *driver.reward_status.lock().unwrap(),
            crate::rewards::RewardStatus::Active(_)
        ));

        drop(driver);
        drop(cache);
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
    /// state IN PLACE (agave `account.set_state`, distribution.rs:219-225).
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
    /// `calculate_reward_points_partitioned` returns `None` (calculation.rs:701)
    /// and `calculate_validator_rewards` `unwrap_or_default()`s to an EMPTY
    /// reward set (calculation.rs:338). Running the redeem loop with
    /// `PointValue{0,0}` instead emits a credits-only force-update per
    /// delegation — spurious stake writes agave never performs.
    #[test]
    fn zero_total_points_boundary_produces_empty_reward_set() {
        use solana_vote_program::vote_state::{VoteInit, VoteStateV3, VoteStateVersions};

        let (driver, cache) = stake_cache_test_driver();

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
        cache.check_and_store(&vote_pubkey, &vote_account, None);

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
        cache.check_and_store(&stake_pubkey, &stake_account, None);

        let rewarded_epoch = cache.epoch();
        let boundary_slot = driver
            .epoch_schedule
            .get_first_slot_in_epoch(rewarded_epoch + 1);
        let distribution_vote_accounts = cache.vote_accounts();
        driver
            .current_slot_state
            .begin(driver.current_slot(), boundary_slot);
        driver
            .begin_partitioned_rewards(rewarded_epoch, boundary_slot, &distribution_vote_accounts)
            .unwrap();

        let guard = driver.reward_status.lock().unwrap();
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

    #[test]
    fn bank_hash_checkpoint_encoding_is_insertion_order_independent() {
        let entries = [
            (9, Hash::new_from_array([9; 32])),
            (2, Hash::new_from_array([2; 32])),
            (7, Hash::new_from_array([7; 32])),
        ];
        let forward: HashMap<_, _> = entries.into_iter().collect();
        let reverse: HashMap<_, _> = entries.into_iter().rev().collect();
        assert_eq!(
            serialize_bank_hashes(&forward),
            serialize_bank_hashes(&reverse)
        );
        let decoded: HashMap<Slot, Hash> =
            bincode::deserialize(&serialize_bank_hashes(&forward)).unwrap();
        assert_eq!(decoded, forward);
    }

    #[test]
    fn stake_cache_ignores_svm_rollback_writes_but_applies_direct_writes() {
        let (driver, cache) = stake_cache_test_driver();
        assert!(driver.stakes_cache_ready());
        assert_eq!(driver.stakes_cache_counts(), Some((0, 0)));

        let rollback_pubkey = Pubkey::new_unique();
        driver.reserve_child().unwrap();
        driver.current_slot_state.begin(1, 2);
        let slot_config = driver.slot_execution_config(2, 1, 0);
        driver.executor.begin_slot_transition(&slot_config).unwrap();
        driver
            .commit_group(
                2,
                vec![EntryEffects {
                    writes: vec![crate::ports::AccountUpdate {
                        pubkey: rollback_pubkey,
                        account: test_stake_account(Pubkey::new_unique()),
                    }],
                    writable_prestates: vec![crate::ports::WritablePrestate {
                        pubkey: rollback_pubkey,
                        account: None,
                    }],
                    ..EntryEffects::default()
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
                2,
                vec![(direct_pubkey, test_stake_account(Pubkey::new_unique()))],
                None,
            )
            .unwrap();
        assert_eq!(
            cache.stake_account_count(),
            0,
            "direct stake updates remain child-private before logical apply"
        );
        driver
            .install_and_apply_current_slot(2, &mut empty_checkpoint())
            .unwrap();
        assert_eq!(cache.stake_account_count(), 1);
        assert!(cache.stake_accounts().contains_key(&direct_pubkey));

        drop(driver);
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
}
