//! Lightweight contracts between the replay kernel and state/SVM implementations.
//!
//! Block input and acknowledgement DTOs carry Tower block-version identity; a
//! slot-only DTO would make duplicate versions indistinguishable at checkpoint,
//! acknowledgement, and pruning boundaries.
//!
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt::{Display, Formatter},
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use bm_epoch::EpochStakeContext;
use solana_account::AccountSharedData;
use solana_clock::{Epoch, Slot};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_transaction::versioned::VersionedTransaction;

/// Tower block identity from the Merkle root of the last data shred.
///
/// Pinned Agave 4.1.2: `Blockstore::get_last_shred_merkle_root` and
/// `Blockstore::get_block_id` (Tower branch).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BlockId(Hash);

impl BlockId {
    pub const fn new(hash: Hash) -> Self {
        Self(hash)
    }

    pub const fn hash(self) -> Hash {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BlockRef {
    pub slot: Slot,
    pub id: BlockId,
}

/// Identity-qualified selected block on bm's committed lane.
pub struct ReplayBlock {
    pub block: BlockRef,
    pub parent: BlockRef,
    pub entries: Arc<[ReplayEntry]>,
    permit: ReplayBlockPermit,
}

/// Exact decoded ledger entry at the replay boundary.
///
/// This owns every protocol field from Agave `entry::Entry` without coupling the
/// focused ports surface to `solana-entry` and its runtime-heavy dependencies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayEntry {
    pub num_hashes: u64,
    pub hash: Hash,
    pub transactions: Vec<VersionedTransaction>,
}

impl ReplayEntry {
    pub fn is_tick(&self) -> bool {
        self.transactions.is_empty()
    }
}

pub struct ReplayApplied {
    pub block: BlockRef,
    permit: ReplayBlockPermit,
}

#[derive(Clone)]
pub struct ReplayByteBudget(Arc<ReplayByteBudgetInner>);

struct ReplayByteBudgetInner {
    limit: usize,
    used: AtomicUsize,
}

pub struct ReplayBlockPermit {
    budget: Arc<ReplayByteBudgetInner>,
    bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayBudgetError {
    InvalidLimit(usize),
    Oversized {
        requested: usize,
        limit: usize,
    },
    Pressure {
        requested: usize,
        limit: usize,
        used: usize,
    },
    Overflow,
}

impl ReplayByteBudget {
    pub fn new(limit: usize) -> Result<Self, ReplayBudgetError> {
        let limit = NonZeroUsize::new(limit)
            .filter(|limit| limit.get() != usize::MAX)
            .ok_or(ReplayBudgetError::InvalidLimit(limit))?;
        Ok(Self(Arc::new(ReplayByteBudgetInner {
            limit: limit.get(),
            used: AtomicUsize::new(0),
        })))
    }

    pub fn try_reserve(&self, bytes: usize) -> Option<ReplayBlockPermit> {
        self.reserve(bytes).ok()
    }

    pub fn reserve(&self, bytes: usize) -> Result<ReplayBlockPermit, ReplayBudgetError> {
        if bytes > self.0.limit {
            return Err(ReplayBudgetError::Oversized {
                requested: bytes,
                limit: self.0.limit,
            });
        }
        let mut used = self.0.used.load(Ordering::Acquire);
        loop {
            let next = used.checked_add(bytes).ok_or(ReplayBudgetError::Overflow)?;
            if next > self.0.limit {
                return Err(ReplayBudgetError::Pressure {
                    requested: bytes,
                    limit: self.0.limit,
                    used,
                });
            }
            match self
                .0
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Ok(ReplayBlockPermit {
                        budget: self.0.clone(),
                        bytes,
                    });
                }
                Err(observed) => used = observed,
            }
        }
    }

    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::Acquire)
    }

    pub fn limit(&self) -> usize {
        self.0.limit
    }
}

impl Drop for ReplayBlockPermit {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl std::fmt::Debug for ReplayBlockPermit {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReplayBlockPermit")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl ReplayBlock {
    pub fn new(
        block: BlockRef,
        parent: BlockRef,
        entries: Arc<[ReplayEntry]>,
        permit: ReplayBlockPermit,
    ) -> Self {
        Self {
            block,
            parent,
            entries,
            permit,
        }
    }

    pub fn retained_bytes(&self) -> usize {
        self.permit.bytes
    }

    pub fn into_parts(self) -> (BlockRef, BlockRef, Arc<[ReplayEntry]>, ReplayBlockPermit) {
        (self.block, self.parent, self.entries, self.permit)
    }
}

impl ReplayApplied {
    pub fn new(block: BlockRef, permit: ReplayBlockPermit) -> Self {
        Self { block, permit }
    }

    pub fn retained_bytes(&self) -> usize {
        self.permit.bytes
    }
}

/// An account value paired with the exact slot that last modified this account.
///
/// `modified_slot` is account-version metadata. A store-wide frontier or snapshot
/// slot is not an acceptable substitute.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VersionedAccount {
    pub account: AccountSharedData,
    pub modified_slot: Slot,
}

/// One account's net post-block state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountUpdate {
    pub pubkey: Pubkey,
    /// Complete post-state, including owner and data when lamports are zero.
    ///
    /// Replay must consume the complete value for protocol side effects before
    /// `ReplayState::apply_block` may treat a zero-lamport account as absent.
    pub account: AccountSharedData,
}

/// The complete logical account-state transition for one selected child.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayStateUpdate {
    /// Exact frontier against which this update was executed.
    parent_slot: Slot,
    slot: Slot,
    accounts: Vec<AccountUpdate>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StateUpdateError {
    SlotNotAfterParent { slot: Slot, parent_slot: Slot },
    DuplicateAccount(Pubkey),
}

impl Display for StateUpdateError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SlotNotAfterParent { slot, parent_slot } => {
                write!(
                    formatter,
                    "slot {slot} is not after parent slot {parent_slot}"
                )
            }
            Self::DuplicateAccount(pubkey) => {
                write!(formatter, "duplicate account update {pubkey}")
            }
        }
    }
}

impl Error for StateUpdateError {}

impl ReplayStateUpdate {
    pub fn new(
        parent_slot: Slot,
        slot: Slot,
        mut accounts: Vec<AccountUpdate>,
    ) -> Result<Self, StateUpdateError> {
        if slot <= parent_slot {
            return Err(StateUpdateError::SlotNotAfterParent { slot, parent_slot });
        }
        let mut pubkeys = BTreeSet::new();
        for update in &accounts {
            if !pubkeys.insert(update.pubkey) {
                return Err(StateUpdateError::DuplicateAccount(update.pubkey));
            }
        }
        accounts.sort_unstable_by_key(|update| update.pubkey);
        Ok(Self {
            parent_slot,
            slot,
            accounts,
        })
    }

    pub fn parent_slot(&self) -> Slot {
        self.parent_slot
    }

    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn accounts(&self) -> &[AccountUpdate] {
        &self.accounts
    }
}

/// The read capability available to transaction preparation and execution.
///
/// `Ok(None)` means the account is absent. Read failures must be returned as
/// `Err` and must never be translated into absence. The associated error keeps
/// the concrete reader's source error and error chain intact.
pub trait AccountReader: Send + Sync {
    fn load_account(&self, pubkey: &Pubkey) -> Result<Option<VersionedAccount>, ReplayStateError>;
}

#[derive(Debug)]
pub enum ReplayStateError {
    WrongParent { frontier: Slot, update_parent: Slot },
    ResourceExhausted { requested: usize, limit: usize },
    State(Box<dyn Error + Send + Sync>),
    Invariant(String),
}

impl ReplayStateError {
    pub fn state(error: impl Error + Send + Sync + 'static) -> Self {
        Self::State(Box::new(error))
    }
}

impl Display for ReplayStateError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongParent {
                frontier,
                update_parent,
            } => write!(
                formatter,
                "state update parent {update_parent} does not match frontier {frontier}"
            ),
            Self::ResourceExhausted { requested, limit } => write!(
                formatter,
                "logical dirty suffix requires {requested} bytes, limit is {limit}"
            ),
            Self::State(error) => write!(formatter, "replay state: {error}"),
            Self::Invariant(message) => formatter.write_str(message),
        }
    }
}

impl Error for ReplayStateError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::State(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

/// Single-lineage logical replay state.
pub trait ReplayState: AccountReader + Send + Sync + 'static {
    /// Last completely and logically applied slot.
    fn frontier(&self) -> Slot;

    /// Return one coherent newest-state-shadowed owner scan.
    fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> Result<Vec<(Pubkey, VersionedAccount)>, ReplayStateError>;

    /// Apply one child delta all-or-nothing.
    ///
    /// Implementations must reject an update whose `parent_slot` is not the
    /// current frontier. On error, neither accounts nor frontier may change. On
    /// success, all later reads observe the child before this call returns.
    /// Implementations may publish a zero-lamport post-state as absence because
    /// replay has already consumed its complete owner and data.
    /// This is logical publication only: it performs no generation encoding,
    /// mmap-wide flush, fsync, or durable publication.
    fn apply_block(&self, update: &ReplayStateUpdate) -> Result<(), ReplayStateError>;
}

impl<T: AccountReader + ?Sized> AccountReader for Arc<T> {
    fn load_account(&self, pubkey: &Pubkey) -> Result<Option<VersionedAccount>, ReplayStateError> {
        (**self).load_account(pubkey)
    }
}

impl<T: ReplayState> ReplayState for Arc<T> {
    fn frontier(&self) -> Slot {
        (**self).frontier()
    }

    fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> Result<Vec<(Pubkey, VersionedAccount)>, ReplayStateError> {
        (**self).accounts_by_owner(owners)
    }

    fn apply_block(&self, update: &ReplayStateUpdate) -> Result<(), ReplayStateError> {
        (**self).apply_block(update)
    }
}

/// Requested use of one account by a prepared entry.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum AccountAccessKind {
    Readonly,
    Writable,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AccountAccess {
    pub pubkey: Pubkey,
    pub kind: AccountAccessKind,
}

/// Canonically pubkey-ordered, deduplicated entry lock footprint.
///
/// If an account is both read and written, writable access dominates.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EntryLockFootprint {
    accesses: Box<[AccountAccess]>,
}

impl EntryLockFootprint {
    pub fn new(accesses: impl IntoIterator<Item = AccountAccess>) -> Self {
        let mut canonical: BTreeMap<Pubkey, AccountAccessKind> = BTreeMap::new();
        for access in accesses {
            canonical
                .entry(access.pubkey)
                .and_modify(|kind| *kind = (*kind).max(access.kind))
                .or_insert(access.kind);
        }
        Self {
            accesses: canonical
                .into_iter()
                .map(|(pubkey, kind)| AccountAccess { pubkey, kind })
                .collect(),
        }
    }

    pub fn accesses(&self) -> &[AccountAccess] {
        &self.accesses
    }
}

/// Executor-owned prepared data with only replay's scheduling facts exposed.
pub trait PreparedEntry: Send + Sync {
    type SignatureVerificationError: Error + Send + Sync + 'static;

    fn lock_footprint(&self) -> &EntryLockFootprint;
    fn transaction_count(&self) -> usize;

    /// Verify every transaction signature without exposing runtime transaction
    /// types, preserving the executor's concrete verification error as source.
    fn verify_signatures(&self) -> Result<(), Self::SignatureVerificationError>;
}

/// Exact account observed before this entry executes.
///
/// This is entry-local executor output. Replay owns slot-wide first-seen parent
/// capture and must not delegate that ownership to the executor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WritablePrestate {
    pub pubkey: Pubkey,
    pub account: Option<VersionedAccount>,
}

/// One post-execution loaded account from a successful transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LoadedTransactionAccount {
    pub transaction_index: usize,
    pub account_index: usize,
    pub pubkey: Pubkey,
    pub account: AccountSharedData,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FeeSummary {
    pub transaction_fee: u64,
    pub prioritization_fee: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExecutionTimings {
    pub check_ns: u64,
    pub svm_ns: u64,
    pub account_load_ns: u64,
    pub account_load_count: u64,
    pub vote_scan_ns: u64,
    pub collect_ns: u64,
}

/// Ordered effects from one prepared entry; the executor does not publish them.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EntryEffects {
    pub writes: Vec<AccountUpdate>,
    pub writable_prestates: Vec<WritablePrestate>,
    pub successful_votes: Vec<ExecutedVote>,
    pub successful_transaction_indices: Vec<usize>,
    pub successful_loaded_accounts: Vec<LoadedTransactionAccount>,
    pub signature_count: u64,
    pub fees: FeeSummary,
    pub timings: ExecutionTimings,
}

/// A vote extracted from a transaction that executed successfully.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutedVote {
    /// Index in the prepared entry. `EntryEffects::successful_votes` must be in
    /// strictly increasing transaction order so oracle latching never depends
    /// on executor or scheduler completion order.
    pub transaction_index: usize,
    pub vote_account: Pubkey,
    pub voted_slot: Slot,
    pub bank_hash: Hash,
}

/// One exact feature activation used to reconstruct executor behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeatureActivation {
    pub feature_id: Pubkey,
    pub activated_at: Slot,
}

/// Configuration validation failed before executor state was changed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigError {
    SvmStakesEpoch {
        execution_epoch: Epoch,
        stakes_epoch: Epoch,
    },
    DuplicateFeatureActivation(Pubkey),
    SlotNotAfterParent {
        slot: Slot,
        parent_slot: Slot,
    },
    EmptyBlockhashValidityWindow,
    BlockhashValidityWindowTooLong {
        actual: usize,
        maximum: usize,
    },
    NewestBlockhashMismatch {
        execution_blockhash: Hash,
        newest_blockhash: Hash,
    },
}

impl Display for ConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SvmStakesEpoch {
                execution_epoch,
                stakes_epoch,
            } => write!(
                formatter,
                "SVM stakes epoch {stakes_epoch} is not execution epoch {execution_epoch} + 1"
            ),
            Self::DuplicateFeatureActivation(feature_id) => {
                write!(formatter, "duplicate feature activation {feature_id}")
            }
            Self::SlotNotAfterParent { slot, parent_slot } => {
                write!(
                    formatter,
                    "slot {slot} is not after parent slot {parent_slot}"
                )
            }
            Self::EmptyBlockhashValidityWindow => {
                formatter.write_str("blockhash validity window is empty")
            }
            Self::BlockhashValidityWindowTooLong { actual, maximum } => write!(
                formatter,
                "blockhash validity window has {actual} entries, maximum is {maximum}"
            ),
            Self::NewestBlockhashMismatch {
                execution_blockhash,
                newest_blockhash,
            } => write!(
                formatter,
                "newest blockhash {newest_blockhash:?} does not equal execution blockhash {execution_blockhash:?}"
            ),
        }
    }
}

impl Error for ConfigError {}

/// Immutable executor inputs installed between epochs with no execution in flight.
#[derive(Clone, Debug)]
pub struct EpochExecutionConfig {
    epoch: Epoch,
    svm_stakes: Arc<EpochStakeContext>,
    /// Complete active feature set, canonically ordered by `feature_id`.
    feature_activations: Arc<[FeatureActivation]>,
    rent: Rent,
}

impl EpochExecutionConfig {
    pub fn new(
        epoch: Epoch,
        svm_stakes: Arc<EpochStakeContext>,
        feature_activations: impl IntoIterator<Item = FeatureActivation>,
        rent: Rent,
    ) -> Result<Self, ConfigError> {
        if epoch.checked_add(1) != Some(svm_stakes.epoch()) {
            return Err(ConfigError::SvmStakesEpoch {
                execution_epoch: epoch,
                stakes_epoch: svm_stakes.epoch(),
            });
        }

        let mut feature_activations: Vec<_> = feature_activations.into_iter().collect();
        feature_activations.sort_unstable_by_key(|activation| activation.feature_id);
        if let Some(feature_id) = feature_activations.windows(2).find_map(|pair| {
            (pair[0].feature_id == pair[1].feature_id).then_some(pair[0].feature_id)
        }) {
            return Err(ConfigError::DuplicateFeatureActivation(feature_id));
        }

        Ok(Self {
            epoch,
            svm_stakes,
            feature_activations: feature_activations.into(),
            rent,
        })
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn svm_stakes(&self) -> &Arc<EpochStakeContext> {
        &self.svm_stakes
    }

    pub fn feature_activations(&self) -> &[FeatureActivation] {
        &self.feature_activations
    }

    pub fn rent(&self) -> &Rent {
        &self.rent
    }
}

/// Executor inputs fixed for every entry in one slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotExecutionConfig {
    slot: Slot,
    parent_slot: Slot,
    epoch: Epoch,
    effective_deployment_epoch: Epoch,
    /// Parent bank's last blockhash, used as the execution environment hash.
    execution_blockhash: Hash,
    /// Exact blockhash-validity window, newest first.
    recent_blockhashes: Arc<[Hash]>,
    lamports_per_signature: u64,
}

/// Agave `MAX_PROCESSING_AGE + 1`: ages zero through 150 are valid in the
/// newest-first blockhash queue (`runtime/src/bank.rs`, pinned Agave 4.1.2).
pub const MAX_BLOCKHASH_VALIDITY_WINDOW_LEN: usize = 151;

impl SlotExecutionConfig {
    pub fn new(
        slot: Slot,
        parent_slot: Slot,
        epoch: Epoch,
        effective_deployment_epoch: Epoch,
        execution_blockhash: Hash,
        recent_blockhashes: impl Into<Arc<[Hash]>>,
        lamports_per_signature: u64,
    ) -> Result<Self, ConfigError> {
        if slot <= parent_slot {
            return Err(ConfigError::SlotNotAfterParent { slot, parent_slot });
        }
        let recent_blockhashes = recent_blockhashes.into();
        let Some(newest_blockhash) = recent_blockhashes.first().cloned() else {
            return Err(ConfigError::EmptyBlockhashValidityWindow);
        };
        if recent_blockhashes.len() > MAX_BLOCKHASH_VALIDITY_WINDOW_LEN {
            return Err(ConfigError::BlockhashValidityWindowTooLong {
                actual: recent_blockhashes.len(),
                maximum: MAX_BLOCKHASH_VALIDITY_WINDOW_LEN,
            });
        }
        if newest_blockhash != execution_blockhash {
            return Err(ConfigError::NewestBlockhashMismatch {
                execution_blockhash,
                newest_blockhash,
            });
        }

        Ok(Self {
            slot,
            parent_slot,
            epoch,
            effective_deployment_epoch,
            execution_blockhash,
            recent_blockhashes,
            lamports_per_signature,
        })
    }

    pub fn slot(&self) -> Slot {
        self.slot
    }

    pub fn parent_slot(&self) -> Slot {
        self.parent_slot
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn effective_deployment_epoch(&self) -> Epoch {
        self.effective_deployment_epoch
    }

    pub fn execution_blockhash(&self) -> &Hash {
        &self.execution_blockhash
    }

    pub fn recent_blockhashes(&self) -> &[Hash] {
        &self.recent_blockhashes
    }

    pub fn lamports_per_signature(&self) -> u64 {
        self.lamports_per_signature
    }
}

pub struct PrepareEntry<'a, T> {
    pub slot: &'a SlotExecutionConfig,
    pub transactions: &'a [T],
}

pub struct ExecuteEntry<'a, P> {
    pub slot: &'a SlotExecutionConfig,
    pub prepared: &'a P,
}

/// Accounts needed to load one deployed program into the executor's runtime.
pub struct ProgramDeployment<'a> {
    pub slot: Slot,
    pub program_id: Pubkey,
    pub loader: Pubkey,
    pub account_size: usize,
    pub elf: &'a [u8],
}

/// A synchronous executor call failed in the executor or its account reader.
///
/// Both variants retain the concrete source error rather than replacing it with
/// account absence, a string, or an erased error.
#[derive(Debug)]
pub enum ExecutorError<E> {
    Executor(E),
    AccountReader(ReplayStateError),
}

impl<E: Display> Display for ExecutorError<E> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Executor(error) => write!(formatter, "transaction executor: {error}"),
            Self::AccountReader(error) => write!(formatter, "account reader: {error}"),
        }
    }
}

impl<E: Error + 'static> Error for ExecutorError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Executor(error) => Some(error),
            Self::AccountReader(error) => Some(error),
        }
    }
}

/// Synchronous transaction execution capability.
///
/// Account reads are direct generic calls so replay's overlay-before-parent view
/// cannot be bypassed or converted into a request/response service.
pub trait TransactionExecutor: Send + Sync + 'static {
    type Transaction: Sync;
    type PreparedEntry: PreparedEntry + 'static;
    type Error: Error + Send + Sync + 'static;

    fn configure_epoch(&self, config: &EpochExecutionConfig) -> Result<(), Self::Error>;

    /// Build an epoch configuration in child-private executor state. Calls for
    /// the boundary slot use that child until it is installed or rolled back.
    fn begin_epoch_transition(&self, config: &EpochExecutionConfig) -> Result<(), Self::Error>;

    /// Build the slot processor in child-private state for every child.
    fn begin_slot_transition(&self, config: &SlotExecutionConfig) -> Result<(), Self::Error>;

    /// Retire rollback authority for the previously successful child. Called
    /// only after the next child has atomically reserved the lineage.
    fn retire_rollback(&self);

    /// Install the fully prepared child while retaining its parent for rollback.
    fn install_child(&self);

    /// Restore the retained parent, or discard an uninstalled child.
    fn rollback_child(&self);

    fn prepare_entry<A: AccountReader>(
        &self,
        request: PrepareEntry<'_, Self::Transaction>,
        accounts: &A,
    ) -> Result<Self::PreparedEntry, ExecutorError<Self::Error>>;

    fn execute_entry<A: AccountReader>(
        &self,
        request: ExecuteEntry<'_, Self::PreparedEntry>,
        accounts: &A,
    ) -> Result<EntryEffects, ExecutorError<Self::Error>>;

    fn refresh_sysvar_cache<A: AccountReader>(
        &self,
        accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>>;

    fn deploy_program<A: AccountReader>(
        &self,
        request: ProgramDeployment<'_>,
        accounts: &A,
    ) -> Result<(), ExecutorError<Self::Error>>;

    fn remove_builtin_program(&self, program_id: &Pubkey) -> Result<(), Self::Error>;
}

/// One opaque, uniquely named component extension in an unsealed checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointSection {
    name: String,
    data: Vec<u8>,
}

pub const MAX_CHECKPOINT_SECTIONS: usize = 32;
pub const MAX_CHECKPOINT_SECTION_NAME_BYTES: usize = 64;
pub const MAX_CHECKPOINT_SECTION_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_CHECKPOINT_SECTIONS_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CheckpointSectionError {
    InvalidName(String),
    DuplicateName(String),
    TooMany {
        count: usize,
        limit: usize,
    },
    SectionTooLarge {
        name: String,
        bytes: usize,
        limit: usize,
    },
    AggregateTooLarge {
        bytes: usize,
        limit: usize,
    },
}

impl Display for CheckpointSectionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidName(name) => {
                write!(formatter, "invalid checkpoint section name {name:?}")
            }
            Self::DuplicateName(name) => write!(formatter, "duplicate checkpoint section {name}"),
            Self::TooMany { count, limit } => {
                write!(
                    formatter,
                    "checkpoint has {count} sections, limit is {limit}"
                )
            }
            Self::SectionTooLarge { name, bytes, limit } => write!(
                formatter,
                "checkpoint section {name} has {bytes} bytes, limit is {limit}"
            ),
            Self::AggregateTooLarge { bytes, limit } => write!(
                formatter,
                "checkpoint sections retain {bytes} bytes, limit is {limit}"
            ),
        }
    }
}

impl Error for CheckpointSectionError {}

impl CheckpointSection {
    pub fn new(name: impl Into<String>, data: Vec<u8>) -> Result<Self, CheckpointSectionError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > MAX_CHECKPOINT_SECTION_NAME_BYTES
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return Err(CheckpointSectionError::InvalidName(name));
        }
        if data.len() > MAX_CHECKPOINT_SECTION_BYTES {
            return Err(CheckpointSectionError::SectionTooLarge {
                name,
                bytes: data.len(),
                limit: MAX_CHECKPOINT_SECTION_BYTES,
            });
        }
        Ok(Self { name, data })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn into_parts(self) -> (String, Vec<u8>) {
        (self.name, self.data)
    }
}

/// Canonically name-ordered checkpoint extensions. Construction validates all
/// count and byte bounds before this value can enter retention or persistence.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CheckpointSections {
    sections: Vec<CheckpointSection>,
    retained_bytes: usize,
}

impl CheckpointSections {
    pub fn new(sections: Vec<CheckpointSection>) -> Result<Self, CheckpointSectionError> {
        let mut out = Self::default();
        for section in sections {
            out.insert(section)?;
        }
        Ok(out)
    }

    pub fn insert(&mut self, section: CheckpointSection) -> Result<(), CheckpointSectionError> {
        if self.sections.len() == MAX_CHECKPOINT_SECTIONS {
            return Err(CheckpointSectionError::TooMany {
                count: self.sections.len() + 1,
                limit: MAX_CHECKPOINT_SECTIONS,
            });
        }
        let section_bytes = section.name.len().saturating_add(section.data.len());
        let retained_bytes = self.retained_bytes.checked_add(section_bytes).ok_or(
            CheckpointSectionError::AggregateTooLarge {
                bytes: usize::MAX,
                limit: MAX_CHECKPOINT_SECTIONS_BYTES,
            },
        )?;
        if retained_bytes > MAX_CHECKPOINT_SECTIONS_BYTES {
            return Err(CheckpointSectionError::AggregateTooLarge {
                bytes: retained_bytes,
                limit: MAX_CHECKPOINT_SECTIONS_BYTES,
            });
        }
        let index = match self
            .sections
            .binary_search_by(|existing| existing.name.cmp(&section.name))
        {
            Ok(_) => return Err(CheckpointSectionError::DuplicateName(section.name)),
            Err(index) => index,
        };
        self.sections.insert(index, section);
        self.retained_bytes = retained_bytes;
        Ok(())
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = &CheckpointSection> {
        self.sections.iter()
    }

    pub fn len(&self) -> usize {
        self.sections.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sections.is_empty()
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
}

impl IntoIterator for CheckpointSections {
    type Item = CheckpointSection;
    type IntoIter = std::vec::IntoIter<CheckpointSection>;

    fn into_iter(self) -> Self::IntoIter {
        self.sections.into_iter()
    }
}

/// Current replay-owned resume state before store sealing or publication.
///
/// This mirrors the current unsealed replay checkpoint. It carries no serde,
/// canonical-encoding, fsync, durability, or publication guarantee.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayCheckpoint {
    pub lt_hash: Vec<u8>,
    pub bank_hashes: Vec<u8>,
    pub recent_blockhashes: Vec<u8>,
    pub running_state: Vec<u8>,
    pub sections: CheckpointSections,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_byte_permit_survives_block_to_exact_ack_transfer() {
        let budget = ReplayByteBudget::new(100).unwrap();
        let permit = budget.try_reserve(100).unwrap();
        let block = BlockRef {
            slot: 2,
            id: BlockId::new(Hash::new_unique()),
        };
        let parent = BlockRef {
            slot: 1,
            id: BlockId::new(Hash::new_unique()),
        };
        let selected = ReplayBlock::new(block, parent, Arc::from([]), permit);
        assert_eq!(budget.used(), 100);
        let (_, _, _, permit) = selected.into_parts();
        let applied = ReplayApplied::new(block, permit);
        assert_eq!(budget.used(), 100);
        assert_eq!(applied.block, block);
        drop(applied);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn abandoned_replay_block_releases_its_byte_permit() {
        let budget = ReplayByteBudget::new(64).unwrap();
        let selected = ReplayBlock::new(
            BlockRef {
                slot: 2,
                id: BlockId::new(Hash::new_unique()),
            },
            BlockRef {
                slot: 1,
                id: BlockId::new(Hash::new_unique()),
            },
            Arc::from([]),
            budget.try_reserve(64).unwrap(),
        );
        assert_eq!(budget.used(), 64);
        drop(selected);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn replay_byte_budget_distinguishes_oversize_from_pressure() {
        let budget = ReplayByteBudget::new(64).unwrap();
        assert!(matches!(
            budget.reserve(65),
            Err(ReplayBudgetError::Oversized {
                requested: 65,
                limit: 64,
            })
        ));
        let permit = budget.reserve(48).unwrap();
        assert!(matches!(
            budget.reserve(32),
            Err(ReplayBudgetError::Pressure {
                requested: 32,
                limit: 64,
                used: 48,
            })
        ));
        drop(permit);
    }

    #[test]
    fn replay_byte_budget_rejects_unbounded_limits() {
        assert!(matches!(
            ReplayByteBudget::new(0),
            Err(ReplayBudgetError::InvalidLimit(0))
        ));
        assert!(matches!(
            ReplayByteBudget::new(usize::MAX),
            Err(ReplayBudgetError::InvalidLimit(usize::MAX))
        ));
    }
    use bm_epoch::EpochStakeRecord;

    fn key(byte: u8) -> Pubkey {
        Pubkey::from([byte; 32])
    }

    fn hash(byte: u8) -> Hash {
        Hash::new_from_array([byte; 32])
    }

    fn stakes(epoch: Epoch) -> Arc<EpochStakeContext> {
        Arc::new(
            EpochStakeContext::new(
                epoch,
                vec![EpochStakeRecord {
                    vote_pubkey: key(90),
                    stake: 1,
                    authorized_voter: key(91),
                }],
            )
            .unwrap(),
        )
    }

    #[test]
    fn checkpoint_sections_validate_names_duplicates_count_and_canonical_order() {
        assert!(CheckpointSection::new("Upper", Vec::new()).is_err());
        assert!(CheckpointSection::new("contains-dash", Vec::new()).is_err());
        let sections = CheckpointSections::new(vec![
            CheckpointSection::new("z_section", vec![2]).unwrap(),
            CheckpointSection::new("a_section", vec![1]).unwrap(),
        ])
        .unwrap();
        assert_eq!(
            sections
                .iter()
                .map(CheckpointSection::name)
                .collect::<Vec<_>>(),
            ["a_section", "z_section"]
        );
        assert!(matches!(
            CheckpointSections::new(vec![
                CheckpointSection::new("same", Vec::new()).unwrap(),
                CheckpointSection::new("same", Vec::new()).unwrap(),
            ]),
            Err(CheckpointSectionError::DuplicateName(_))
        ));
        let too_many = (0..=MAX_CHECKPOINT_SECTIONS)
            .map(|index| CheckpointSection::new(format!("s{index}"), Vec::new()).unwrap())
            .collect();
        assert!(matches!(
            CheckpointSections::new(too_many),
            Err(CheckpointSectionError::TooMany { .. })
        ));
    }

    #[test]
    fn account_update_preserves_complete_zero_lamport_poststate() {
        let owner = key(7);
        let mut account = AccountSharedData::new(0, 3, &owner);
        account.set_data_from_slice(b"svm");

        let update = AccountUpdate {
            pubkey: key(8),
            account: account.clone(),
        };

        assert_eq!(update.account, account);
    }

    #[test]
    fn state_update_rejects_wrong_lineage_and_duplicate_accounts() {
        let account = AccountSharedData::new(1, 0, &key(1));
        let update = AccountUpdate {
            pubkey: key(8),
            account: account.clone(),
        };
        assert_eq!(
            ReplayStateUpdate::new(9, 9, vec![update.clone()]).unwrap_err(),
            StateUpdateError::SlotNotAfterParent {
                slot: 9,
                parent_slot: 9,
            }
        );
        assert_eq!(
            ReplayStateUpdate::new(9, 10, vec![update.clone(), update]).unwrap_err(),
            StateUpdateError::DuplicateAccount(key(8))
        );

        let state = ReplayStateUpdate::new(
            9,
            10,
            vec![
                AccountUpdate {
                    pubkey: key(9),
                    account: account.clone(),
                },
                AccountUpdate {
                    pubkey: key(7),
                    account,
                },
            ],
        )
        .unwrap();
        assert_eq!(state.parent_slot(), 9);
        assert_eq!(state.slot(), 10);
        assert_eq!(
            state
                .accounts()
                .iter()
                .map(|update| update.pubkey)
                .collect::<Vec<_>>(),
            vec![key(7), key(9)]
        );
    }

    #[test]
    fn lock_footprint_is_canonical_and_writable_dominates() {
        let footprint = EntryLockFootprint::new([
            AccountAccess {
                pubkey: key(2),
                kind: AccountAccessKind::Readonly,
            },
            AccountAccess {
                pubkey: key(1),
                kind: AccountAccessKind::Readonly,
            },
            AccountAccess {
                pubkey: key(2),
                kind: AccountAccessKind::Writable,
            },
        ]);

        assert_eq!(
            footprint.accesses(),
            &[
                AccountAccess {
                    pubkey: key(1),
                    kind: AccountAccessKind::Readonly,
                },
                AccountAccess {
                    pubkey: key(2),
                    kind: AccountAccessKind::Writable,
                },
            ]
        );
    }

    #[test]
    fn epoch_config_validates_stakes_epoch_and_canonicalizes_features() {
        assert_eq!(
            EpochExecutionConfig::new(4, stakes(4), [], Rent::default()).unwrap_err(),
            ConfigError::SvmStakesEpoch {
                execution_epoch: 4,
                stakes_epoch: 4,
            }
        );

        assert_eq!(
            EpochExecutionConfig::new(
                4,
                stakes(5),
                [
                    FeatureActivation {
                        feature_id: key(1),
                        activated_at: 11,
                    },
                    FeatureActivation {
                        feature_id: key(1),
                        activated_at: 10,
                    },
                ],
                Rent::default(),
            )
            .unwrap_err(),
            ConfigError::DuplicateFeatureActivation(key(1))
        );

        let config = EpochExecutionConfig::new(
            4,
            stakes(5),
            [
                FeatureActivation {
                    feature_id: key(2),
                    activated_at: 20,
                },
                FeatureActivation {
                    feature_id: key(1),
                    activated_at: 11,
                },
            ],
            Rent::default(),
        )
        .unwrap();

        assert_eq!(
            config.feature_activations(),
            &[
                FeatureActivation {
                    feature_id: key(1),
                    activated_at: 11,
                },
                FeatureActivation {
                    feature_id: key(2),
                    activated_at: 20,
                },
            ]
        );
        assert_eq!(config.epoch(), 4);
        assert_eq!(config.svm_stakes().epoch(), 5);
        assert_eq!(config.rent(), &Rent::default());
    }

    #[test]
    fn slot_config_validates_lineage_and_blockhash_window() {
        assert_eq!(
            SlotExecutionConfig::new(9, 9, 3, 3, hash(1), vec![hash(1)], 5).unwrap_err(),
            ConfigError::SlotNotAfterParent {
                slot: 9,
                parent_slot: 9,
            }
        );
        assert_eq!(
            SlotExecutionConfig::new(10, 9, 3, 3, hash(1), Vec::<Hash>::new(), 5).unwrap_err(),
            ConfigError::EmptyBlockhashValidityWindow
        );
        assert_eq!(
            SlotExecutionConfig::new(
                10,
                9,
                3,
                3,
                hash(1),
                vec![hash(1); MAX_BLOCKHASH_VALIDITY_WINDOW_LEN + 1],
                5,
            )
            .unwrap_err(),
            ConfigError::BlockhashValidityWindowTooLong {
                actual: MAX_BLOCKHASH_VALIDITY_WINDOW_LEN + 1,
                maximum: MAX_BLOCKHASH_VALIDITY_WINDOW_LEN,
            }
        );
        assert_eq!(
            SlotExecutionConfig::new(10, 9, 3, 3, hash(1), vec![hash(2)], 5).unwrap_err(),
            ConfigError::NewestBlockhashMismatch {
                execution_blockhash: hash(1),
                newest_blockhash: hash(2),
            }
        );

        let config =
            SlotExecutionConfig::new(10, 9, 3, 4, hash(1), vec![hash(1), hash(2)], 5).unwrap();
        assert_eq!(config.slot(), 10);
        assert_eq!(config.parent_slot(), 9);
        assert_eq!(config.epoch(), 3);
        assert_eq!(config.execution_blockhash(), &hash(1));
        assert_eq!(config.recent_blockhashes(), &[hash(1), hash(2)]);
        assert_eq!(config.lamports_per_signature(), 5);
    }
}
