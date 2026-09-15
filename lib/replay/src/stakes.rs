//! Replay-maintained stake and vote account cache.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::{Arc, Mutex, RwLock, Weak},
};

use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::{Epoch, Slot};
use solana_pubkey::Pubkey;
use solana_stake_interface::{
    program as stake_program,
    stake_history::StakeHistory,
    state::{Delegation, StakeActivationStatus, StakeStateV2},
};
use solana_vote::vote_account::{VoteAccount, VoteAccounts};
use solana_vote_program::vote_state::VoteStateVersions;
use thiserror::Error;

use crate::overlay::{OverlayError, PinnedOverlayReader, RetainedCharge};

pub const CHECKPOINT_SECTION: &str = "replay_stakes_v1";
const CHECKPOINT_VERSION: u32 = 1;
const FINGERPRINT_DOMAIN: &[u8] = b"bm-replay-stakes-seed-v1";

/// Manifest representation of Agave's live `Stakes<Delegation>` cache.
#[derive(Clone, Debug)]
pub struct ReplayStakesSeed {
    pub vote_accounts: HashMap<Pubkey, (u64, AccountSharedData)>,
    pub stake_delegations: Vec<(Pubkey, Delegation)>,
    pub unused: u64,
    pub epoch: Epoch,
    pub stake_history: StakeHistory,
}

/// Failures that make a manifest stake cache inconsistent with loaded accounts.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ReplayStakesError {
    #[error("invalid delegation: {0}")]
    InvalidDelegation(Pubkey),
    #[error("invalid stake account: {0}")]
    InvalidStakeAccount(Pubkey),
    #[error("stake account not found: {0}")]
    StakeAccountNotFound(Pubkey),
    #[error("invalid vote account: {0}")]
    InvalidVoteAccount(Pubkey),
    #[error("vote account mismatch: {0}")]
    VoteAccountMismatch(Pubkey),
    #[error("vote account not cached: {0}")]
    VoteAccountNotCached(Pubkey),
    #[error("vote account not found: {0}")]
    VoteAccountNotFound(Pubkey),
}

pub type ReplayVoteAccounts = HashMap<Pubkey, (u64, VoteAccount)>;
pub type ReplayDelegatedStakes = HashMap<Pubkey, u64>;
pub type ReplayStakesActivation = (StakeHistory, ReplayVoteAccounts, ReplayDelegatedStakes);

/// Local Fx-style hasher for rebase-ephemeral `Pubkey` maps and sets. Pubkeys
/// are 32 already-uniform bytes, so keyed SipHash mixing is pure overhead in
/// the per-root rebase hot path. Only delta-local and ephemeral collections
/// may use it: the live `ReplayStakes` maps and `ReplayVoteAccounts` stay on
/// the vendored std hasher because `clone_and_filter_vote_accounts_for_vat`
/// hands `Arc<ReplayVoteAccounts>` across that type boundary, and checkpoint
/// output must remain a function of semantic state only (all durable
/// consumers sort before serializing).
const FX_SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;
type FxBuildHasher = std::hash::BuildHasherDefault<PubkeyFxHasher>;

#[derive(Default)]
struct PubkeyFxHasher {
    hash: u64,
}

impl PubkeyFxHasher {
    #[inline]
    fn add_to_hash(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(FX_SEED);
    }
}

impl std::hash::Hasher for PubkeyFxHasher {
    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            self.add_to_hash(u64::from_ne_bytes(bytes[..8].try_into().unwrap()));
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            self.add_to_hash(u32::from_ne_bytes(bytes[..4].try_into().unwrap()) as u64);
            bytes = &bytes[4..];
        }
        for &byte in bytes {
            self.add_to_hash(byte as u64);
        }
    }

    #[inline]
    fn write_u8(&mut self, byte: u8) {
        self.add_to_hash(byte as u64);
    }

    #[inline]
    fn write_usize(&mut self, word: usize) {
        self.add_to_hash(word as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

pub(crate) use solana_runtime::stake_delegation::{
    delegation_activation_status, delegation_effective_stake,
};

/// Native SIMD-0357 selection through the existing replay map boundary.
/// The returned snapshot feeds rewards and frozen `EpochStakes`; the live
/// replay stake cache remains unfiltered. Constructing `VoteAccounts` adds an
/// O(N) shallow map clone (VoteAccount payloads remain shared). The filtered map
/// is uniquely owned and unwrapped without another map clone.
pub fn clone_and_filter_vote_accounts_for_vat(
    vote_accounts: &ReplayVoteAccounts,
    max_vote_accounts: usize,
    minimum_vote_account_balance: u64,
) -> ReplayVoteAccounts {
    let filtered = VoteAccounts::from(Arc::new(vote_accounts.clone()))
        .clone_and_filter_for_vat(max_vote_accounts, minimum_vote_account_balance);
    let map = Arc::<ReplayVoteAccounts>::from(&filtered);
    drop(filtered);
    Arc::try_unwrap(map).expect("new VAT snapshot must uniquely own its map")
}

#[derive(Clone, Debug, PartialEq)]
struct CachedStakeAccount {
    account: AccountSharedData,
    state: StakeStateV2,
}

impl CachedStakeAccount {
    fn try_from_account(
        pubkey: Pubkey,
        account: AccountSharedData,
    ) -> Result<Self, ReplayStakesError> {
        if !stake_program::check_id(account.owner()) {
            return Err(ReplayStakesError::InvalidStakeAccount(pubkey));
        }
        let state = bincode::deserialize::<StakeStateV2>(account.data())
            .map_err(|_| ReplayStakesError::InvalidStakeAccount(pubkey))?;
        if state.delegation_ref().is_none() {
            return Err(ReplayStakesError::InvalidStakeAccount(pubkey));
        }
        Ok(Self { account, state })
    }

    fn delegation(&self) -> &Delegation {
        self.state
            .delegation_ref()
            .expect("cached stake account must contain a delegation")
    }
}

#[derive(Debug)]
struct ReplayStakes {
    vote_accounts: ReplayVoteAccounts,
    stake_accounts: HashMap<Pubkey, CachedStakeAccount>,
    delegated_stakes: ReplayDelegatedStakes,
    unused: u64,
    epoch: Epoch,
    stake_history: StakeHistory,
    /// Pubkeys whose exact cache membership cannot be reconstructed from only
    /// the manifest cache plus the final durable account image. Agave dispatches
    /// cache updates by the replacement account's owner, so owner transitions
    /// can intentionally leave stale vote and/or stake entries behind.
    exception_candidates: HashSet<Pubkey>,
    speculative_undo: Option<SpeculativeStakesUndo>,
    historical: Vec<Weak<HistoricalStakes>>,
}

/// The serial speculative window borrows the live cache. Only the
/// small voter maps are cloned; stake accounts and exception membership are
/// saved on first mutation, never by scanning the delegation catalog.
#[derive(Debug)]
struct SpeculativeStakesUndo {
    epoch: Epoch,
    stake_history: StakeHistory,
    vote_accounts: ReplayVoteAccounts,
    delegated_stakes: ReplayDelegatedStakes,
    entries: HashMap<Pubkey, (Option<CachedStakeAccount>, bool)>,
    historical: Option<Arc<HistoricalStakes>>,
}

/// First raw cache preimages, captured at canonical cache mutation, not account
/// promotion. In particular, owner-directed stale membership and indirect voter
/// totals cannot be recovered by replaying the final account delta.
struct HistoricalStakes {
    identity: Arc<()>,
    pin: PinnedOverlayReader,
    entries: Mutex<HashMap<Pubkey, HistoricalEntry>>,
    _charge: RetainedCharge,
}

struct HistoricalEntry {
    vote: Option<(u64, VoteAccount)>,
    stake: Option<CachedStakeAccount>,
    delegated: Option<u64>,
    exception: bool,
    _charge: RetainedCharge,
}

impl std::fmt::Debug for HistoricalStakes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoricalStakes").finish_non_exhaustive()
    }
}

impl PartialEq for HistoricalStakes {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

/// Cumulative cache images relative to an exact historical canonical cache.
/// Missing keys inherit that pinned baseline; `None` removes membership.
/// Cloning shares VoteAccount and AccountSharedData payloads through their Arcs,
/// and the stake history through this struct's own Arc.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BranchStakesDelta {
    epoch: Epoch,
    stake_history: Arc<StakeHistory>,
    historical: Option<Arc<HistoricalStakes>>,
    vote_accounts: HashMap<Pubkey, Option<(u64, VoteAccount)>, FxBuildHasher>,
    stake_accounts: HashMap<Pubkey, Option<CachedStakeAccount>, FxBuildHasher>,
    delegated_stakes: HashMap<Pubkey, Option<u64>, FxBuildHasher>,
    exception_candidates: HashMap<Pubkey, Option<()>, FxBuildHasher>,
}

/// Optional work owns its reservation through ordered publication (including
/// snapshot allocation). Drop outputs before releasing their scratch charge.
pub(crate) struct RebasedStakesBatch {
    pub(crate) deltas: std::vec::IntoIter<(BranchStakesDelta, u64)>,
    _charge: RetainedCharge,
}

/// Batch-constant rebase sizing inputs, computed once from the shared
/// baseline history instead of once per bank.
struct RebaseWorkspaceCtx {
    entries_len: usize,
    entries_vote_bytes: usize,
    entries_stake_bytes: usize,
}

impl BranchStakesDelta {
    /// Conservative budget charge, counting shared account allocations in full.
    pub(crate) fn retained_bytes(&self) -> usize {
        fn map_bytes<T, S>(map: &HashMap<Pubkey, T, S>) -> usize {
            // Allow for hash-table slack, control bytes and allocation headers.
            map.capacity()
                .saturating_mul(2)
                .saturating_mul(size_of::<(Pubkey, T)>().saturating_add(32))
                .saturating_add(64)
        }

        let headers = [
            map_bytes(&self.vote_accounts),
            map_bytes(&self.stake_accounts),
            map_bytes(&self.delegated_stakes),
            map_bytes(&self.exception_candidates),
        ];
        // 1024 covers the pinned VoteAccount inner/view and Arc/Vec headers;
        // the stake account/state is inline, leaving only its Arc/Vec headers.
        let votes = self
            .vote_accounts
            .values()
            .flatten()
            .map(|(_, vote)| 1024usize.saturating_add(vote.account().capacity()));
        let stakes = self
            .stake_accounts
            .values()
            .flatten()
            .map(|stake| 64usize.saturating_add(stake.account.capacity()));
        headers
            .into_iter()
            .chain(votes)
            .chain(stakes)
            .fold(size_of::<Self>(), usize::saturating_add)
    }

    /// Instrumentation counts for the rebase round trip: inherited undo-entry
    /// keys and cumulative override keys across the four delta maps.
    pub(crate) fn rebase_work_counts(&self) -> (u64, u64) {
        let entries = self
            .historical
            .as_ref()
            .map_or(0, |history| history.entries.lock().unwrap().len() as u64);
        let overrides = (self.vote_accounts.len()
            + self.stake_accounts.len()
            + self.delegated_stakes.len()
            + self.exception_candidates.len()) as u64;
        (entries, overrides)
    }
}

/// The live stake cache updated by replayed account writes.
#[derive(Debug)]
pub struct ReplayStakesCache {
    state: RwLock<ReplayStakes>,
    manifest_fingerprint: [u8; 32],
    identity: Arc<()>,
}

#[derive(Serialize, Deserialize)]
struct ReplayStakesCheckpoint {
    version: u32,
    slot: Slot,
    manifest_fingerprint: [u8; 32],
    epoch: Epoch,
    stake_history: StakeHistory,
    overrides: Vec<CacheOverride>,
}

#[derive(Serialize, Deserialize)]
struct CacheOverride {
    pubkey: Pubkey,
    vote_account: Option<AccountSharedData>,
    stake_account: Option<AccountSharedData>,
}

impl ReplayStakesCache {
    /// Restores Agave's runtime stake representation from the manifest's
    /// delegation-only serialization and the accounts visible at the snapshot.
    pub fn from_seed<F>(
        seed: ReplayStakesSeed,
        use_fixed_point_stake_math: bool,
        load_account: F,
    ) -> Result<Self, ReplayStakesError>
    where
        F: Fn(&Pubkey) -> Option<AccountSharedData> + Sync,
    {
        let manifest_fingerprint = seed_fingerprint(&seed);
        let ReplayStakesSeed {
            vote_accounts: seed_vote_accounts,
            stake_delegations,
            unused,
            epoch,
            stake_history,
        } = seed;

        // Agave's VoteAccounts snapshot deserializer parses every retained raw
        // account before load_from_deserialized_delegations runs.
        let vote_accounts: ReplayVoteAccounts = seed_vote_accounts
            .iter()
            .map(|(&pubkey, (stake, account))| {
                let vote_account = VoteAccount::try_from(account.clone())
                    .map_err(|_| ReplayStakesError::InvalidVoteAccount(pubkey))?;
                Ok((pubkey, (*stake, vote_account)))
            })
            .collect::<Result<_, _>>()?;

        // Pinned Stakes::load_from_deserialized_delegations (runtime/src/stakes.rs)
        // uses Rayon fold/reduce while loading
        // every full stake account and checking the serialized delegation.
        let loaded_stake_accounts = stake_delegations
            .into_par_iter()
            .map(|(pubkey, expected_delegation)| {
                let account =
                    load_account(&pubkey).ok_or(ReplayStakesError::StakeAccountNotFound(pubkey))?;

                let voter_pubkey = expected_delegation.voter_pubkey;
                if !vote_accounts.contains_key(&voter_pubkey)
                    && let Some(account) = load_account(&voter_pubkey)
                    && VoteStateVersions::is_correct_size_and_initialized(account.data())
                    && VoteAccount::try_from(account).is_ok()
                {
                    return Err(ReplayStakesError::VoteAccountNotCached(voter_pubkey));
                }

                let stake_account = CachedStakeAccount::try_from_account(pubkey, account)?;
                if stake_account.delegation() != &expected_delegation {
                    return Err(ReplayStakesError::InvalidDelegation(pubkey));
                }
                Ok((pubkey, stake_account))
            })
            .collect::<Result<Vec<_>, ReplayStakesError>>()?;
        let stake_accounts = loaded_stake_accounts.into_iter().collect::<HashMap<_, _>>();

        // The raw account, not merely its parsed vote state, must match the
        // manifest cache exactly (Stakes::load_from_deserialized_delegations).
        for (&pubkey, (_, vote_account)) in &vote_accounts {
            let account =
                load_account(&pubkey).ok_or(ReplayStakesError::VoteAccountNotFound(pubkey))?;
            if vote_account.account() != &account {
                return Err(ReplayStakesError::VoteAccountMismatch(pubkey));
            }
        }

        let delegated_stakes = calculate_delegated_stakes(
            stake_accounts.values(),
            epoch,
            &stake_history,
            None,
            use_fixed_point_stake_math,
        );
        Ok(Self {
            state: RwLock::new(ReplayStakes {
                vote_accounts,
                stake_accounts,
                delegated_stakes,
                unused,
                epoch,
                stake_history,
                exception_candidates: HashSet::new(),
                speculative_undo: None,
                historical: Vec::new(),
            }),
            manifest_fingerprint,
            identity: Arc::new(()),
        })
    }

    /// Register an exact, sparse historical cache baseline alongside the account
    /// pin. The serial caller must do this between banks, before any new commit.
    pub(crate) fn pin_history(
        &self,
        pin: PinnedOverlayReader,
    ) -> Result<BranchStakesDelta, OverlayError> {
        let mut state = self.write();
        assert!(state.speculative_undo.is_none(), "pin during speculation");
        let charge = pin.reserve_retained_as(crate::overlay::RetainedOwner::BankState, 32_768)?;
        let historical = Arc::new(HistoricalStakes {
            identity: self.identity.clone(),
            pin,
            entries: Mutex::new(HashMap::new()),
            _charge: charge,
        });
        state.historical.retain(|entry| entry.strong_count() != 0);
        state.historical.push(Arc::downgrade(&historical));
        Ok(BranchStakesDelta {
            epoch: state.epoch,
            stake_history: Arc::new(state.stake_history.clone()),
            historical: Some(historical),
            vote_accounts: HashMap::default(),
            stake_accounts: HashMap::default(),
            delegated_stakes: HashMap::default(),
            exception_candidates: HashMap::default(),
        })
    }

    pub(crate) fn owns_history(&self, delta: &BranchStakesDelta) -> bool {
        delta
            .historical
            .as_ref()
            .is_some_and(|history| Arc::ptr_eq(&history.identity, &self.identity))
    }

    /// Reprice an exact raw bank image against the just-pinned live root. Final
    /// account writes alone cannot reconstruct owner history or vote weights.
    ///
    /// Pure transformation: the rebased delta is the diff of the descendant's
    /// absolute view (its inherited undo-entry before-images overlaid with its
    /// own overrides) against the live cache, which the caller guarantees holds
    /// the just-adopted root. This computes exactly what the previous
    /// begin/capture/end round trip through the LIVE cache computed (install the
    /// bank's view, capture against the root's view, restore), without mutating
    /// live state: begin's only live writes are the entry restores and override
    /// installs that end reverted, and capture diffed those same keys against
    /// the begin-time (root) values.
    pub(crate) fn rebase_history(
        &self,
        bank: &BranchStakesDelta,
        root: &BranchStakesDelta,
    ) -> BranchStakesDelta {
        assert!(self.owns_history(bank) && self.owns_history(root));
        assert!(root.vote_accounts.is_empty() && root.stake_accounts.is_empty());
        assert!(root.delegated_stakes.is_empty() && root.exception_candidates.is_empty());
        assert!(
            root.historical
                .as_ref()
                .unwrap()
                .entries
                .lock()
                .unwrap()
                .is_empty()
        );
        let state = self.read();
        assert!(
            state.speculative_undo.is_none(),
            "rebase during speculation"
        );

        let entries = bank
            .historical
            .as_ref()
            .map(|history| history.entries.lock().unwrap());
        let entries = entries.as_deref();
        Self::rebase_history_view(bank, root, &state, entries)
    }

    /// Reserve before allocating input/output vectors, hash tables or worker
    /// visited sets. All histories in a batch must share one exact baseline;
    /// mixed/foreign/poisoned histories simply use the original serial path.
    /// Guards remain on the calling thread and workers borrow immutable views.
    pub(crate) fn try_rebase_histories<'a>(
        &self,
        banks: impl Iterator<Item = Option<&'a BranchStakesDelta>> + Clone,
        root: &BranchStakesDelta,
        pool: &rayon::ThreadPool,
        budget: &Arc<crate::overlay::RetainedBudget>,
    ) -> Option<RebasedStakesBatch> {
        self.try_rebase_histories_with(
            banks,
            root,
            pool,
            budget,
            |bank, root, state, entries, shared_keys| {
                Self::rebase_history_view_with_keys(bank, root, state, entries, shared_keys)
            },
        )
    }

    fn try_rebase_histories_with<'a>(
        &self,
        banks: impl Iterator<Item = Option<&'a BranchStakesDelta>> + Clone,
        root: &BranchStakesDelta,
        pool: &rayon::ThreadPool,
        budget: &Arc<crate::overlay::RetainedBudget>,
        transform: impl Fn(
            &BranchStakesDelta,
            &BranchStakesDelta,
            &ReplayStakes,
            Option<&HashMap<Pubkey, HistoricalEntry>>,
            &[Pubkey],
        ) -> BranchStakesDelta
        + Sync,
    ) -> Option<RebasedStakesBatch> {
        let count = banks.clone().count();
        if count < 2 || count > pool.current_num_threads() {
            return None;
        }
        let first = banks.clone().next()??;
        let history = first.historical.as_ref()?;
        let root_history = root.historical.as_ref()?;
        if !self.owns_history(first)
            || !self.owns_history(root)
            || Arc::ptr_eq(history, root_history)
            || !root.vote_accounts.is_empty()
            || !root.stake_accounts.is_empty()
            || !root.delegated_stakes.is_empty()
            || !root.exception_candidates.is_empty()
            || !banks.clone().all(|bank| {
                bank.and_then(|bank| bank.historical.as_ref())
                    .is_some_and(|other| Arc::ptr_eq(history, other))
            })
        {
            return None;
        }
        if !root_history.entries.lock().ok()?.is_empty() {
            return None;
        }
        let state = self.state.read().ok()?;
        if state.speculative_undo.is_some() {
            return None;
        }
        let entries = history.entries.lock().ok()?;
        // The entries map is batch-constant (single shared baseline, guarded
        // above), so its sizing inputs and key universe are computed once and
        // reused by every bank instead of being re-walked per bank.
        let workspace = Self::rebase_workspace_ctx(&entries)?;
        let shared_keys: Vec<Pubkey> = entries.keys().copied().collect();
        let bytes = banks.clone().try_fold(4096usize, |total, bank| {
            total.checked_add(Self::rebase_workspace_bytes(bank?, &workspace)?)
        })?;
        let limit = budget.limit();
        let charge = budget
            .reserve_below_as(
                crate::overlay::RetainedOwner::BankState,
                u64::try_from(bytes).ok()?,
                limit - (limit >> 4),
            )
            .ok()?;
        // A speculative worker panic must not poison a history before its bank
        // reaches serial validation/publication. Catch while BOTH guards still
        // live, join all workers, then discard and repeat on the serial path.
        // A real serial panic retains the original mutex poisoning behavior.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let inputs: Vec<_> = banks.map(Option::unwrap).collect();
            let state = &*state;
            let entries = &*entries;
            let shared_keys = &shared_keys;
            pool.install(|| {
                inputs
                    .par_iter()
                    .map(|bank| {
                        let start = std::time::Instant::now();
                        let delta = transform(bank, root, state, Some(entries), shared_keys);
                        let ns = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                        (delta, ns)
                    })
                    .collect::<Vec<_>>()
            })
        }))
        .ok()?;
        Some(RebasedStakesBatch {
            deltas: result.into_iter(),
            _charge: charge,
        })
    }

    /// Batch-constant sizing inputs shared by every bank in a rebase batch:
    /// the baseline entry count and the conservative payload allowances for
    /// the baseline's vote/stake preimages. The per-bank remainder lives in
    /// [`Self::rebase_workspace_bytes`]; together they add exactly the same
    /// addends the former per-bank walk did, so the charged total is
    /// unchanged.
    fn rebase_workspace_ctx(
        entries: &HashMap<Pubkey, HistoricalEntry>,
    ) -> Option<RebaseWorkspaceCtx> {
        let mut vote_bytes = 0usize;
        for vote in entries.values().filter_map(|entry| entry.vote.as_ref()) {
            vote_bytes =
                vote_bytes.checked_add(1024usize.checked_add(vote.1.account().capacity())?)?;
        }
        let mut stake_bytes = 0usize;
        for stake in entries.values().filter_map(|entry| entry.stake.as_ref()) {
            stake_bytes =
                stake_bytes.checked_add(64usize.checked_add(stake.account.capacity())?)?;
        }
        Some(RebaseWorkspaceCtx {
            entries_len: entries.len(),
            entries_vote_bytes: vote_bytes,
            entries_stake_bytes: stake_bytes,
        })
    }

    fn rebase_workspace_bytes(
        bank: &BranchStakesDelta,
        workspace: &RebaseWorkspaceCtx,
    ) -> Option<usize> {
        let keys = [
            workspace.entries_len,
            bank.vote_accounts.len(),
            bank.stake_accounts.len(),
            bank.delegated_stakes.len(),
            bank.exception_candidates.len(),
        ]
        .into_iter()
        .try_fold(0usize, usize::checked_add)?;
        // Each map can contain at most `keys` entries. Four times the next
        // power of two covers growth capacity, the retained_bytes doubling,
        // control bytes and old+new tables during reallocation. Include the
        // visited set and per-bank vector slots/headers in the same bound.
        let slots = keys.max(1).checked_next_power_of_two()?.checked_mul(4)?;
        let per_key = size_of::<(Pubkey, Option<(u64, VoteAccount)>)>()
            + size_of::<(Pubkey, Option<CachedStakeAccount>)>()
            + size_of::<(Pubkey, Option<u64>)>()
            + size_of::<(Pubkey, Option<()>)>()
            + size_of::<Pubkey>()
            + 5 * 32;
        let mut bytes = slots
            .checked_mul(per_key)?
            .checked_add(4096 + size_of::<BranchStakesDelta>())?;
        // StakeHistory materializes a fresh Vec at publication (it is not
        // Arc-backed in the live cache). Account for its full allocation
        // independently of the map/payload allowance.
        bytes = bytes.checked_add(
            bank.stake_history
                .len()
                .checked_mul(size_of::<(
                    Epoch,
                    solana_stake_interface::stake_history::StakeHistoryEntry,
                )>())?
                .checked_add(64)?,
        )?;
        bytes = bytes.checked_add(workspace.entries_vote_bytes)?;
        // Outputs only clone overrides or inherited preimages; live fallbacks
        // compare equal and are not emitted. Conservatively count shared raw
        // payloads in full, just as retained_bytes does at publication.
        for vote in bank.vote_accounts.values().filter_map(Option::as_ref) {
            bytes = bytes.checked_add(1024usize.checked_add(vote.1.account().capacity())?)?;
        }
        bytes = bytes.checked_add(workspace.entries_stake_bytes)?;
        for stake in bank.stake_accounts.values().filter_map(Option::as_ref) {
            bytes = bytes.checked_add(64usize.checked_add(stake.account.capacity())?)?;
        }
        Some(bytes)
    }

    // The caller owns the live read guard and historical mutex guard. Workers
    // borrow only immutable views, so shared lineages do not serialize on a lock.
    fn rebase_history_view(
        bank: &BranchStakesDelta,
        root: &BranchStakesDelta,
        state: &ReplayStakes,
        entries: Option<&HashMap<Pubkey, HistoricalEntry>>,
    ) -> BranchStakesDelta {
        let collected;
        let shared_keys: &[Pubkey] = match entries {
            Some(entries) => {
                collected = entries.keys().copied().collect::<Vec<_>>();
                &collected
            }
            None => &[],
        };
        Self::rebase_history_view_with_keys(bank, root, state, entries, shared_keys)
    }

    /// `shared_keys` is the baseline history's entry keys, pre-collected once
    /// per parallel batch; the serial path collects them itself. Same key
    /// universe, same per-key resolution as collecting per bank.
    fn rebase_history_view_with_keys(
        bank: &BranchStakesDelta,
        root: &BranchStakesDelta,
        state: &ReplayStakes,
        entries: Option<&HashMap<Pubkey, HistoricalEntry>>,
        shared_keys: &[Pubkey],
    ) -> BranchStakesDelta {
        // The bank's absolute value for a key its lineage touches: its own
        // override first, then its inherited undo-entry before-image, else the
        // live (root) value it never changed. Emission mirrors
        // `capture_speculative`: vote/delegated diffs over the entry and
        // override keys of those maps, stake/exception diffs over the entry,
        // stake-override and exception keys (the begin-time undo journal's
        // exactly-recorded key set).
        let visited_capacity = shared_keys.len()
            + bank.vote_accounts.len()
            + bank.delegated_stakes.len()
            + bank.stake_accounts.len()
            + bank.exception_candidates.len();
        let mut delta = BranchStakesDelta {
            epoch: bank.epoch,
            stake_history: bank.stake_history.clone(),
            historical: root.historical.clone(),
            vote_accounts: HashMap::with_capacity_and_hasher(
                shared_keys.len() + bank.vote_accounts.len(),
                FxBuildHasher::default(),
            ),
            stake_accounts: HashMap::with_capacity_and_hasher(
                shared_keys.len() + bank.stake_accounts.len(),
                FxBuildHasher::default(),
            ),
            delegated_stakes: HashMap::with_capacity_and_hasher(
                shared_keys.len() + bank.delegated_stakes.len(),
                FxBuildHasher::default(),
            ),
            exception_candidates: HashMap::with_capacity_and_hasher(
                shared_keys.len() + bank.exception_candidates.len(),
                FxBuildHasher::default(),
            ),
        };
        let mut visited =
            HashSet::with_capacity_and_hasher(visited_capacity, FxBuildHasher::default());
        let mut visit = |key: &Pubkey, delta: &mut BranchStakesDelta| {
            if !visited.insert(*key) {
                return;
            }
            let entry = entries.and_then(|entries| entries.get(key));
            // Vote map: bank override, else inherited before-image, else live.
            let live_vote = state.vote_accounts.get(key);
            let vote = if let Some(vote) = bank.vote_accounts.get(key) {
                vote.as_ref()
            } else if let Some(entry) = entry {
                entry.vote.as_ref()
            } else {
                live_vote
            };
            if vote != live_vote {
                delta.vote_accounts.insert(*key, vote.cloned());
            }
            // Delegated stakes: same overlay order.
            let live_delegated = state.delegated_stakes.get(key).copied();
            let delegated = if let Some(delegated) = bank.delegated_stakes.get(key) {
                *delegated
            } else if let Some(entry) = entry {
                entry.delegated
            } else {
                live_delegated
            };
            if delegated != live_delegated {
                delta.delegated_stakes.insert(*key, delegated);
            }
            // Stake accounts and exception membership: diffed only for the
            // begin-time undo journal's key set (entry keys plus the bank's
            // stake/exception override keys).
            if entry.is_some()
                || bank.stake_accounts.contains_key(key)
                || bank.exception_candidates.contains_key(key)
            {
                let live_stake = state.stake_accounts.get(key);
                let stake = if let Some(stake) = bank.stake_accounts.get(key) {
                    stake.clone()
                } else if let Some(entry) = entry {
                    entry.stake.clone()
                } else {
                    live_stake.cloned()
                };
                if stake.as_ref() != live_stake {
                    delta.stake_accounts.insert(*key, stake);
                }
                let live_exception = state.exception_candidates.contains(key);
                let exception = if let Some(exception) = bank.exception_candidates.get(key) {
                    *exception
                } else if let Some(entry) = entry {
                    entry.exception.then_some(())
                } else {
                    live_exception.then_some(())
                };
                if exception.is_some() != live_exception {
                    delta.exception_candidates.insert(*key, exception);
                }
            }
        };
        if entries.is_some() {
            for key in shared_keys {
                visit(key, &mut delta);
            }
        }
        for key in bank.vote_accounts.keys() {
            visit(key, &mut delta);
        }
        for key in bank.delegated_stakes.keys() {
            visit(key, &mut delta);
        }
        for key in bank.stake_accounts.keys() {
            visit(key, &mut delta);
        }
        for key in bank.exception_candidates.keys() {
            visit(key, &mut delta);
        }
        delta
    }

    /// Reconstruct just the small vote map for root evidence. No live cache
    /// installation and no account-store read or full stake-catalog copy.
    pub(crate) fn vote_accounts_at(&self, bank: &BranchStakesDelta) -> ReplayVoteAccounts {
        assert!(self.owns_history(bank), "foreign frozen stake cache");
        let state = self.read();
        assert!(
            state.speculative_undo.is_none(),
            "root evidence during execution"
        );
        let mut votes = state.vote_accounts.clone();
        for (pubkey, before) in bank
            .historical
            .as_ref()
            .unwrap()
            .entries
            .lock()
            .unwrap()
            .iter()
        {
            restore_entry(&mut votes, *pubkey, before.vote.clone());
        }
        for (pubkey, vote) in &bank.vote_accounts {
            restore_entry(&mut votes, *pubkey, vote.clone());
        }
        votes
    }

    /// Commit the selected root's exact raw images. Preserve every older cache
    /// pin before installation; final account writes cannot reproduce owner
    /// history or indirect vote-weight mutations.
    pub(crate) fn adopt_root(&self, bank: &BranchStakesDelta) -> Result<(), OverlayError> {
        assert!(self.owns_history(bank), "foreign frozen stake cache");
        {
            let mut state = self.write();
            assert!(
                state.speculative_undo.is_none(),
                "root adoption during execution"
            );
            let history_entries = bank.historical.as_ref().unwrap().entries.lock().unwrap();
            let mut keys: HashSet<Pubkey, FxBuildHasher> = HashSet::with_capacity_and_hasher(
                history_entries.len()
                    + bank.vote_accounts.len()
                    + bank.stake_accounts.len()
                    + bank.delegated_stakes.len()
                    + bank.exception_candidates.len(),
                FxBuildHasher::default(),
            );
            for key in history_entries.keys() {
                keys.insert(*key);
            }
            drop(history_entries);
            keys.extend(
                bank.vote_accounts
                    .keys()
                    .chain(bank.stake_accounts.keys())
                    .chain(bank.delegated_stakes.keys())
                    .chain(bank.exception_candidates.keys())
                    .copied(),
            );
            state.preserve_history(&keys.into_iter().collect::<Vec<_>>())?;
        }
        self.begin_speculative_from(bank);
        self.write()
            .speculative_undo
            .take()
            .expect("root adoption journal");
        Ok(())
    }

    pub(crate) fn begin_speculative(&self) {
        let mut state = self.write();
        assert!(
            state.speculative_undo.is_none(),
            "nested speculative stake cache"
        );
        state.speculative_undo = Some(SpeculativeStakesUndo {
            epoch: state.epoch,
            stake_history: state.stake_history.clone(),
            vote_accounts: state.vote_accounts.clone(),
            delegated_stakes: state.delegated_stakes.clone(),
            entries: HashMap::new(),
            historical: None,
        });
    }

    /// Opens a serial speculative window from a retained parent's raw cache
    /// images. Never replay account writes here: their order and owner history
    /// cannot be recovered from final account images.
    pub(crate) fn begin_speculative_from(&self, parent: &BranchStakesDelta) {
        assert!(
            parent.historical.is_none() || self.owns_history(parent),
            "foreign historical stake cache"
        );
        self.begin_speculative();
        let mut state = self.write();
        let undo = state
            .speculative_undo
            .as_ref()
            .expect("missing speculative stake undo");
        assert_eq!(
            state.epoch, undo.epoch,
            "speculative stake cache crossed epoch"
        );
        if parent.historical.is_none() {
            assert_eq!(
                parent.epoch, state.epoch,
                "branch stake delta epoch mismatch"
            );
        }
        state.speculative_undo.as_mut().unwrap().historical = parent.historical.clone();
        if let Some(history) = &parent.historical {
            let entries = history.entries.lock().unwrap();
            for (pubkey, before) in entries.iter() {
                state.record_speculative_undo(pubkey);
                restore_entry(&mut state.vote_accounts, *pubkey, before.vote.clone());
                restore_entry(&mut state.stake_accounts, *pubkey, before.stake.clone());
                restore_entry(&mut state.delegated_stakes, *pubkey, before.delegated);
                if before.exception {
                    state.exception_candidates.insert(*pubkey);
                } else {
                    state.exception_candidates.remove(pubkey);
                }
            }
        }
        state.epoch = parent.epoch;
        state.stake_history = (*parent.stake_history).clone();

        // Save canonical before-images before installing ANY inherited images.
        for pubkey in parent
            .stake_accounts
            .keys()
            .chain(parent.exception_candidates.keys())
        {
            state.record_speculative_undo(pubkey);
        }
        for (&pubkey, account) in &parent.vote_accounts {
            match account {
                Some(account) => {
                    state.vote_accounts.insert(pubkey, account.clone());
                }
                None => {
                    state.vote_accounts.remove(&pubkey);
                }
            }
        }
        for (&pubkey, account) in &parent.stake_accounts {
            match account {
                Some(account) => {
                    state.stake_accounts.insert(pubkey, account.clone());
                }
                None => {
                    state.stake_accounts.remove(&pubkey);
                }
            }
        }
        for (&pubkey, stake) in &parent.delegated_stakes {
            match stake {
                Some(stake) => {
                    state.delegated_stakes.insert(pubkey, *stake);
                }
                None => {
                    state.delegated_stakes.remove(&pubkey);
                }
            }
        }
        for (&pubkey, membership) in &parent.exception_candidates {
            if membership.is_some() {
                state.exception_candidates.insert(pubkey);
            } else {
                state.exception_candidates.remove(&pubkey);
            }
        }
    }

    /// Captures cumulative changes without closing the window. Only the small
    /// voter maps and journaled (including inherited) stake/exception keys are
    /// inspected, never the full stake catalog. Call before `end_speculative`.
    pub(crate) fn capture_speculative(&self) -> BranchStakesDelta {
        fn overrides<T: Clone + PartialEq>(
            current: &HashMap<Pubkey, T>,
            before: &HashMap<Pubkey, T>,
        ) -> HashMap<Pubkey, Option<T>, FxBuildHasher> {
            current
                .keys()
                .chain(before.keys().filter(|key| !current.contains_key(*key)))
                .filter_map(|key| {
                    let value = current.get(key);
                    (value != before.get(key)).then(|| (*key, value.cloned()))
                })
                .collect()
        }

        let state = self.read();
        let undo = state
            .speculative_undo
            .as_ref()
            .expect("missing speculative stake undo");
        let history = undo
            .historical
            .as_ref()
            .map(|history| history.entries.lock().unwrap());
        let mut before_votes = undo.vote_accounts.clone();
        let mut before_delegated = undo.delegated_stakes.clone();
        if let Some(history) = &history {
            for (pubkey, before) in history.iter() {
                restore_entry(&mut before_votes, *pubkey, before.vote.clone());
                restore_entry(&mut before_delegated, *pubkey, before.delegated);
            }
        }
        let mut delta = BranchStakesDelta {
            epoch: state.epoch,
            stake_history: Arc::new(state.stake_history.clone()),
            historical: undo.historical.clone(),
            vote_accounts: overrides(&state.vote_accounts, &before_votes),
            stake_accounts: HashMap::default(),
            delegated_stakes: overrides(&state.delegated_stakes, &before_delegated),
            exception_candidates: HashMap::default(),
        };
        for (&pubkey, (before, was_exception)) in &undo.entries {
            let (before, was_exception) = history
                .as_ref()
                .and_then(|history| history.get(&pubkey))
                .map_or((before, *was_exception), |entry| {
                    (&entry.stake, entry.exception)
                });
            let account = state.stake_accounts.get(&pubkey);
            if account != before.as_ref() {
                delta.stake_accounts.insert(pubkey, account.cloned());
            }
            let is_exception = state.exception_candidates.contains(&pubkey);
            if is_exception != was_exception {
                delta
                    .exception_candidates
                    .insert(pubkey, is_exception.then_some(()));
            }
        }
        delta
    }

    pub(crate) fn end_speculative(&self) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let undo = state
            .speculative_undo
            .take()
            .expect("missing speculative stake undo");
        state.epoch = undo.epoch;
        state.stake_history = undo.stake_history;
        state.vote_accounts = undo.vote_accounts;
        state.delegated_stakes = undo.delegated_stakes;
        for (pubkey, (account, was_exception)) in undo.entries {
            match account {
                Some(account) => {
                    state.stake_accounts.insert(pubkey, account);
                }
                None => {
                    state.stake_accounts.remove(&pubkey);
                }
            }
            if was_exception {
                state.exception_candidates.insert(pubkey);
            } else {
                state.exception_candidates.remove(&pubkey);
            }
        }
    }

    /// Applies one replayed account write using pinned Agave's owner-directed
    /// cache update behavior.
    pub fn check_and_store(
        &self,
        pubkey: &Pubkey,
        account: &AccountSharedData,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        self.try_check_and_store(
            pubkey,
            account,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        )
        .expect("historical stake cache retention exhausted");
    }

    pub(crate) fn try_check_and_store(
        &self,
        pubkey: &Pubkey,
        account: &AccountSharedData,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) -> Result<(), OverlayError> {
        // Fast path: an account owned by neither the stake nor the vote program
        // that is not currently a member cannot touch stake/vote state, history
        // preservation or speculative undo in ANY phase — the stable-phase
        // preliminary returns early on exactly this condition, and in the other
        // phases the owner-dispatch else branch is a no-op for a non-member.
        // One shared read guard replaces two exclusive acquisitions for the
        // overwhelming majority of successfully loaded accounts.
        {
            let state = self.read();
            if !stake_program::check_id(account.owner())
                && !solana_vote_program::check_id(account.owner())
                && !state.stake_accounts.contains_key(pubkey)
                && !state.vote_accounts.contains_key(pubkey)
            {
                return Ok(());
            }
        }
        {
            let mut state = self.write();
            if state.speculative_undo.is_none() && !state.historical.is_empty() {
                let mut keys = vec![*pubkey];
                if let Some(old) = state.stake_accounts.get(pubkey) {
                    keys.push(old.delegation().voter_pubkey);
                }
                if stake_program::check_id(account.owner()) {
                    if let Ok(new) = CachedStakeAccount::try_from_account(*pubkey, account.clone())
                    {
                        keys.push(new.delegation().voter_pubkey);
                    }
                } else if !solana_vote_program::check_id(account.owner())
                    && !state.stake_accounts.contains_key(pubkey)
                    && !state.vote_accounts.contains_key(pubkey)
                {
                    return Ok(());
                }
                state.preserve_history(&keys)?;
            }
        }
        self.check_and_store_unpinned(
            pubkey,
            account,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
        Ok(())
    }

    fn check_and_store_unpinned(
        &self,
        pubkey: &Pubkey,
        account: &AccountSharedData,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        let owner = account.owner();
        if account.lamports() == 0 {
            if solana_vote_program::check_id(owner) {
                let mut state = self.write();
                state.record_speculative_undo(pubkey);
                // Any removal of a current member is history the final durable
                // image cannot always reproduce: if this pubkey is later reused
                // under an unrelated owner, that final image hits the
                // owner-dispatch else branch, which (per the preserved agave
                // stale-entry quirk) does NOT evict the reseeded manifest entry
                // — so the removal must be carried as a checkpoint override.
                if state.stake_accounts.contains_key(pubkey)
                    || state.vote_accounts.contains_key(pubkey)
                {
                    state.exception_candidates.insert(*pubkey);
                }
                state.vote_accounts.remove(pubkey);
            } else if stake_program::check_id(owner) {
                let mut state = self.write();
                state.record_speculative_undo(pubkey);
                if state.vote_accounts.contains_key(pubkey)
                    || state.stake_accounts.contains_key(pubkey)
                {
                    state.exception_candidates.insert(*pubkey);
                }
                state.remove_stake_delegation(
                    pubkey,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                );
            }
            return;
        }

        if solana_vote_program::check_id(owner) {
            let vote_account = if VoteStateVersions::is_correct_size_and_initialized(account.data())
            {
                VoteAccount::try_from(account.clone()).ok()
            } else {
                None
            };
            let mut state = self.write();
            state.record_speculative_undo(pubkey);
            // Cross-map contamination, or a MALFORMED replacement removing a
            // current member (remove-then-owner-transition histories escape
            // final-image reconstruction, same as the zero-lamport removals).
            if state.stake_accounts.contains_key(pubkey)
                || (vote_account.is_none() && state.vote_accounts.contains_key(pubkey))
            {
                state.exception_candidates.insert(*pubkey);
            }
            if let Some(vote_account) = vote_account {
                state.upsert_vote_account(*pubkey, vote_account);
            } else {
                state.vote_accounts.remove(pubkey);
            }
        } else if stake_program::check_id(owner) {
            let stake_account = CachedStakeAccount::try_from_account(*pubkey, account.clone()).ok();
            let mut state = self.write();
            state.record_speculative_undo(pubkey);
            if state.vote_accounts.contains_key(pubkey)
                || (stake_account.is_none() && state.stake_accounts.contains_key(pubkey))
            {
                state.exception_candidates.insert(*pubkey);
            }
            if let Some(stake_account) = stake_account {
                state.upsert_stake_delegation(
                    *pubkey,
                    stake_account,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                );
            } else {
                state.remove_stake_delegation(
                    pubkey,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                );
            }
        } else {
            let mut state = self.write();
            if state.vote_accounts.contains_key(pubkey) || state.stake_accounts.contains_key(pubkey)
            {
                state.record_speculative_undo(pubkey);
                state.exception_candidates.insert(*pubkey);
            }
        }
    }

    /// Apply a durable delta tombstone when its original account owner is no
    /// longer available. Removing from both maps is equivalent to the original
    /// zero-lamport write; the one history it cannot reproduce (the account
    /// changed between vote/stake and an unrelated owner first) records an
    /// exception candidate at the live removal, so the checkpoint override
    /// repairs membership after this replay.
    pub fn apply_tombstone(
        &self,
        pubkey: &Pubkey,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        let mut state = self.write();
        let mut keys = vec![*pubkey];
        if let Some(old) = state.stake_accounts.get(pubkey) {
            keys.push(old.delegation().voter_pubkey);
        }
        state
            .preserve_history(&keys)
            .expect("historical tombstone retention exhausted");
        state.record_speculative_undo(pubkey);
        state.vote_accounts.remove(pubkey);
        state.remove_stake_delegation(
            pubkey,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
    }

    /// Finishes the current epoch and computes the vote stake distribution for
    /// `next_epoch`. Agave performs both reductions with Rayon.
    pub fn calculate_activated_stake(
        &self,
        next_epoch: Epoch,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) -> ReplayStakesActivation {
        let state = self.read();
        let stake_accounts = state.stake_accounts.values().collect::<Vec<_>>();
        let stake_history_entry = stake_accounts
            .par_iter()
            .map(|stake_account| {
                delegation_activation_status(
                    stake_account.delegation(),
                    state.epoch,
                    &state.stake_history,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                )
            })
            .reduce(StakeActivationStatus::default, std::ops::Add::add);

        let mut stake_history = state.stake_history.clone();
        stake_history.add(state.epoch, stake_history_entry);

        let delegated_stakes = stake_accounts
            .par_iter()
            .fold(HashMap::new, |mut delegated_stakes, stake_account| {
                let delegation = stake_account.delegation();
                let effective_stake = delegation_effective_stake(
                    delegation,
                    next_epoch,
                    &stake_history,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                );
                checked_add_to_map(
                    &mut delegated_stakes,
                    delegation.voter_pubkey,
                    effective_stake,
                );
                delegated_stakes
            })
            .reduce(HashMap::new, merge_delegated_stakes);

        let vote_accounts = state
            .vote_accounts
            .iter()
            .map(|(&pubkey, (_, vote_account))| {
                let stake = delegated_stakes.get(&pubkey).copied().unwrap_or(0);
                (pubkey, (stake, vote_account.clone()))
            })
            .collect();
        (stake_history, vote_accounts, delegated_stakes)
    }

    pub fn activate_epoch(
        &self,
        next_epoch: Epoch,
        stake_history: StakeHistory,
        vote_accounts: ReplayVoteAccounts,
        delegated_stakes: ReplayDelegatedStakes,
    ) {
        let mut state = self.write();
        let keys: Vec<_> = state
            .vote_accounts
            .keys()
            .chain(vote_accounts.keys())
            .chain(state.delegated_stakes.keys())
            .chain(delegated_stakes.keys())
            .copied()
            .collect();
        state
            .preserve_history(&keys)
            .expect("historical epoch retention exhausted");
        state.epoch = next_epoch;
        state.stake_history = stake_history;
        state.vote_accounts = vote_accounts;
        state.delegated_stakes = delegated_stakes;
    }

    /// Recomputes the mutation-accounting map after the active feature set is
    /// available, matching Agave's post-snapshot restore step.
    pub fn refresh_delegated_stakes(
        &self,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        let mut state = self.write();
        assert!(
            state.speculative_undo.is_none(),
            "stake refresh during speculation"
        );
        let delegated_stakes = calculate_delegated_stakes(
            state.stake_accounts.values(),
            state.epoch,
            &state.stake_history,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
        let keys: Vec<_> = state
            .delegated_stakes
            .keys()
            .chain(delegated_stakes.keys())
            .copied()
            .collect();
        state
            .preserve_history(&keys)
            .expect("historical stake refresh retention exhausted");
        state.delegated_stakes = delegated_stakes;
    }

    /// Serialize the small non-account state plus exact overrides for pubkeys
    /// whose cache history is not recoverable from the final account image.
    pub fn checkpoint_blob(&self, slot: Slot) -> Vec<u8> {
        let state = self.read();
        assert!(
            state.speculative_undo.is_none(),
            "checkpoint during speculation"
        );
        let mut pubkeys: Vec<_> = state.exception_candidates.iter().copied().collect();
        pubkeys.sort_unstable();
        let overrides = pubkeys
            .into_iter()
            .map(|pubkey| CacheOverride {
                pubkey,
                vote_account: state
                    .vote_accounts
                    .get(&pubkey)
                    .map(|(_, vote_account)| vote_account.account().clone()),
                stake_account: state
                    .stake_accounts
                    .get(&pubkey)
                    .map(|stake_account| stake_account.account.clone()),
            })
            .collect();
        bincode::serialize(&ReplayStakesCheckpoint {
            version: CHECKPOINT_VERSION,
            slot,
            manifest_fingerprint: self.manifest_fingerprint,
            epoch: state.epoch,
            stake_history: state.stake_history.clone(),
            overrides,
        })
        .expect("serialize replay stakes checkpoint")
    }

    /// Restore crossed-epoch state after the manifest base and durable final
    /// delta have reconstructed normal cache membership. Overrides repair only
    /// the history-sensitive owner-transition cases, then all effective stakes
    /// are derived once from the restored epoch and StakeHistory.
    pub fn restore_checkpoint(
        &self,
        blob: &[u8],
        expected_slot: Slot,
        expected_epoch: Epoch,
        durable_stake_history: &StakeHistory,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) -> Result<(), String> {
        let checkpoint: ReplayStakesCheckpoint = bincode::deserialize(blob)
            .map_err(|error| format!("decode replay stakes checkpoint: {error}"))?;
        if checkpoint.version != CHECKPOINT_VERSION {
            return Err(format!(
                "replay stakes checkpoint version {} != {CHECKPOINT_VERSION}",
                checkpoint.version
            ));
        }
        if checkpoint.slot != expected_slot {
            return Err(format!(
                "replay stakes checkpoint slot {} != durable slot {expected_slot}",
                checkpoint.slot
            ));
        }
        if checkpoint.manifest_fingerprint != self.manifest_fingerprint {
            return Err("replay stakes checkpoint manifest fingerprint mismatch".into());
        }
        if checkpoint.epoch != expected_epoch {
            return Err(format!(
                "replay stakes checkpoint epoch {} != durable Clock epoch {expected_epoch}",
                checkpoint.epoch
            ));
        }
        if &checkpoint.stake_history != durable_stake_history {
            return Err(
                "replay stakes checkpoint does not match durable StakeHistory sysvar".into(),
            );
        }

        let mut state = self.write();
        assert!(
            state.speculative_undo.is_none(),
            "checkpoint restore during speculation"
        );
        if state
            .historical
            .iter()
            .any(|history| history.strong_count() != 0)
        {
            return Err("checkpoint restore with retained stake history".into());
        }
        let mut prior = None;
        for entry in checkpoint.overrides {
            if prior.is_some_and(|prior| prior >= entry.pubkey) {
                return Err("replay stakes checkpoint overrides are not sorted and unique".into());
            }
            prior = Some(entry.pubkey);
            state.vote_accounts.remove(&entry.pubkey);
            state.stake_accounts.remove(&entry.pubkey);
            if let Some(account) = entry.vote_account {
                let vote_account = VoteAccount::try_from(account)
                    .map_err(|_| format!("invalid checkpoint vote account {}", entry.pubkey))?;
                state.vote_accounts.insert(entry.pubkey, (0, vote_account));
            }
            if let Some(account) = entry.stake_account {
                let stake_account = CachedStakeAccount::try_from_account(entry.pubkey, account)
                    .map_err(|_| format!("invalid checkpoint stake account {}", entry.pubkey))?;
                state.stake_accounts.insert(entry.pubkey, stake_account);
            }
            state.exception_candidates.insert(entry.pubkey);
        }
        state.epoch = checkpoint.epoch;
        state.stake_history = checkpoint.stake_history;
        state.rebuild_derived_stakes(new_rate_activation_epoch, use_fixed_point_stake_math);
        Ok(())
    }

    pub fn manifest_fingerprint(&self) -> [u8; 32] {
        self.manifest_fingerprint
    }

    pub fn epoch(&self) -> Epoch {
        self.read().epoch
    }

    pub fn history(&self) -> StakeHistory {
        self.read().stake_history.clone()
    }

    pub fn unused(&self) -> u64 {
        self.read().unused
    }

    /// Clones the full cached account and its parsed state for each delegation.
    pub fn stake_accounts(&self) -> HashMap<Pubkey, (AccountSharedData, StakeStateV2)> {
        self.read()
            .stake_accounts
            .iter()
            .map(|(&pubkey, stake_account)| {
                (pubkey, (stake_account.account.clone(), stake_account.state))
            })
            .collect()
    }

    pub fn stake_account(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        self.read()
            .stake_accounts
            .get(pubkey)
            .map(|stake_account| stake_account.account.clone())
    }

    /// Clones the parsed vote accounts and their current effective stakes.
    pub fn vote_accounts(&self) -> ReplayVoteAccounts {
        self.read().vote_accounts.clone()
    }

    pub fn frozen_vote_accounts(&self) -> HashMap<Pubkey, (u64, AccountSharedData)> {
        self.read()
            .vote_accounts
            .iter()
            .map(|(&pubkey, (stake, vote_account))| {
                (pubkey, (*stake, vote_account.account().clone()))
            })
            .collect()
    }

    pub fn current_effective_vote_stakes(&self) -> HashMap<Pubkey, u64> {
        self.read()
            .vote_accounts
            .iter()
            .map(|(&pubkey, (stake, _))| (pubkey, *stake))
            .collect()
    }

    /// Effective delegations include voters whose vote account is not cached.
    pub fn delegated_stakes(&self) -> ReplayDelegatedStakes {
        self.read().delegated_stakes.clone()
    }

    pub fn stake_account_count(&self) -> usize {
        self.read().stake_accounts.len()
    }

    pub fn vote_account_count(&self) -> usize {
        self.read().vote_accounts.len()
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, ReplayStakes> {
        self.state.read().expect("replay stakes lock poisoned")
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, ReplayStakes> {
        self.state.write().expect("replay stakes lock poisoned")
    }
}

impl ReplayStakes {
    fn preserve_history(&mut self, keys: &[Pubkey]) -> Result<(), OverlayError> {
        if self.speculative_undo.is_some() {
            return Ok(());
        }
        self.historical
            .retain(|history| history.strong_count() != 0);
        // Reserve all preimages before changing any registration or cache entry.
        let mut pending = Vec::new();
        for history in self.historical.iter().filter_map(Weak::upgrade) {
            let entries = history.entries.lock().unwrap();
            let mut unique = HashSet::new();
            for pubkey in keys {
                if entries.contains_key(pubkey) || !unique.insert(*pubkey) {
                    continue;
                }
                let vote = self.vote_accounts.get(pubkey).cloned();
                let stake = self.stake_accounts.get(pubkey).cloned();
                let bytes = 1024u64
                    .saturating_add(
                        vote.as_ref()
                            .map_or(0, |(_, vote)| vote.account().capacity() as u64 + 1024),
                    )
                    .saturating_add(
                        stake
                            .as_ref()
                            .map_or(0, |stake| stake.account.capacity() as u64),
                    );
                let charge = history
                    .pin
                    .reserve_retained_as(crate::overlay::RetainedOwner::BankState, bytes)?;
                pending.push((
                    history.clone(),
                    *pubkey,
                    HistoricalEntry {
                        vote,
                        stake,
                        delegated: self.delegated_stakes.get(pubkey).copied(),
                        exception: self.exception_candidates.contains(pubkey),
                        _charge: charge,
                    },
                ));
            }
        }
        for (history, pubkey, entry) in pending {
            history.entries.lock().unwrap().insert(pubkey, entry);
        }
        Ok(())
    }

    fn record_speculative_undo(&mut self, pubkey: &Pubkey) {
        if let Some(undo) = &mut self.speculative_undo {
            undo.entries.entry(*pubkey).or_insert_with(|| {
                (
                    self.stake_accounts.get(pubkey).cloned(),
                    self.exception_candidates.contains(pubkey),
                )
            });
        }
    }

    fn rebuild_derived_stakes(
        &mut self,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        self.delegated_stakes = calculate_delegated_stakes(
            self.stake_accounts.values(),
            self.epoch,
            &self.stake_history,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
        for (pubkey, (stake, _)) in &mut self.vote_accounts {
            *stake = self.delegated_stakes.get(pubkey).copied().unwrap_or(0);
        }
    }

    fn upsert_vote_account(&mut self, pubkey: Pubkey, vote_account: VoteAccount) {
        let delegated_stake = self.delegated_stakes.get(&pubkey).copied().unwrap_or(0);
        match self.vote_accounts.entry(pubkey) {
            Entry::Occupied(mut entry) => entry.get_mut().1 = vote_account,
            Entry::Vacant(entry) => {
                entry.insert((delegated_stake, vote_account));
            }
        }
    }

    fn upsert_stake_delegation(
        &mut self,
        pubkey: Pubkey,
        stake_account: CachedStakeAccount,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        let delegation = *stake_account.delegation();
        let effective_stake = delegation_effective_stake(
            &delegation,
            self.epoch,
            &self.stake_history,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
        match self.stake_accounts.insert(pubkey, stake_account) {
            None => {
                self.add_delegated_stake(delegation.voter_pubkey, effective_stake);
                self.add_vote_stake(&delegation.voter_pubkey, effective_stake);
            }
            Some(old_stake_account) => {
                let old_delegation = *old_stake_account.delegation();
                let old_effective_stake = delegation_effective_stake(
                    &old_delegation,
                    self.epoch,
                    &self.stake_history,
                    new_rate_activation_epoch,
                    use_fixed_point_stake_math,
                );
                if delegation.voter_pubkey != old_delegation.voter_pubkey
                    || effective_stake != old_effective_stake
                {
                    self.sub_delegated_stake(&old_delegation.voter_pubkey, old_effective_stake);
                    self.add_delegated_stake(delegation.voter_pubkey, effective_stake);
                    self.sub_vote_stake(&old_delegation.voter_pubkey, old_effective_stake);
                    self.add_vote_stake(&delegation.voter_pubkey, effective_stake);
                }
            }
        }
    }

    fn remove_stake_delegation(
        &mut self,
        pubkey: &Pubkey,
        new_rate_activation_epoch: Option<Epoch>,
        use_fixed_point_stake_math: bool,
    ) {
        if let Some(stake_account) = self.stake_accounts.remove(pubkey) {
            let delegation = stake_account.delegation();
            let effective_stake = delegation_effective_stake(
                delegation,
                self.epoch,
                &self.stake_history,
                new_rate_activation_epoch,
                use_fixed_point_stake_math,
            );
            self.sub_delegated_stake(&delegation.voter_pubkey, effective_stake);
            self.sub_vote_stake(&delegation.voter_pubkey, effective_stake);
        }
    }

    fn add_delegated_stake(&mut self, pubkey: Pubkey, stake: u64) {
        if stake != 0 {
            checked_add_to_map(&mut self.delegated_stakes, pubkey, stake);
        }
    }

    fn sub_delegated_stake(&mut self, pubkey: &Pubkey, stake: u64) {
        if stake == 0 {
            return;
        }
        let current_stake = self
            .delegated_stakes
            .get_mut(pubkey)
            .expect("subtraction from missing delegated stake");
        *current_stake = current_stake
            .checked_sub(stake)
            .expect("subtraction value exceeds delegated stake");
        if *current_stake == 0 {
            self.delegated_stakes.remove(pubkey);
        }
    }

    fn add_vote_stake(&mut self, pubkey: &Pubkey, stake: u64) {
        if let Some((current_stake, _)) = self.vote_accounts.get_mut(pubkey) {
            *current_stake = current_stake
                .checked_add(stake)
                .expect("delegated vote stake overflow");
        }
    }

    fn sub_vote_stake(&mut self, pubkey: &Pubkey, stake: u64) {
        if let Some((current_stake, _)) = self.vote_accounts.get_mut(pubkey) {
            *current_stake = current_stake
                .checked_sub(stake)
                .expect("subtraction value exceeds vote account stake");
        }
    }
}

fn restore_entry<T>(map: &mut HashMap<Pubkey, T>, key: Pubkey, value: Option<T>) {
    match value {
        Some(value) => {
            map.insert(key, value);
        }
        None => {
            map.remove(&key);
        }
    }
}

fn seed_fingerprint(seed: &ReplayStakesSeed) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(FINGERPRINT_DOMAIN);
    hasher.update(&seed.epoch.to_le_bytes());
    hasher.update(&seed.unused.to_le_bytes());
    let history = bincode::serialize(&seed.stake_history).expect("serialize seed StakeHistory");
    hasher.update(&(history.len() as u64).to_le_bytes());
    hasher.update(&history);

    let mut votes: Vec<_> = seed.vote_accounts.iter().collect();
    votes.sort_unstable_by_key(|(pubkey, _)| **pubkey);
    hasher.update(&(votes.len() as u64).to_le_bytes());
    for (pubkey, (stake, account)) in votes {
        hasher.update(pubkey.as_ref());
        hasher.update(&stake.to_le_bytes());
        hash_account(&mut hasher, account);
    }

    let mut delegations: Vec<_> = seed.stake_delegations.iter().collect();
    delegations.sort_unstable_by_key(|(pubkey, _)| *pubkey);
    hasher.update(&(delegations.len() as u64).to_le_bytes());
    for (pubkey, delegation) in delegations {
        hasher.update(pubkey.as_ref());
        let bytes = bincode::serialize(delegation).expect("serialize seed delegation");
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(&bytes);
    }
    *hasher.finalize().as_bytes()
}

fn hash_account(hasher: &mut blake3::Hasher, account: &AccountSharedData) {
    hasher.update(&account.lamports().to_le_bytes());
    hasher.update(account.owner().as_ref());
    hasher.update(&[u8::from(account.executable())]);
    hasher.update(&account.rent_epoch().to_le_bytes());
    hasher.update(&(account.data().len() as u64).to_le_bytes());
    hasher.update(account.data());
}

fn calculate_delegated_stakes<'a>(
    stake_accounts: impl Iterator<Item = &'a CachedStakeAccount>,
    epoch: Epoch,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
) -> ReplayDelegatedStakes {
    let mut delegated_stakes = HashMap::new();
    for stake_account in stake_accounts {
        let delegation = stake_account.delegation();
        let effective_stake = delegation_effective_stake(
            delegation,
            epoch,
            stake_history,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
        );
        if effective_stake != 0 {
            checked_add_to_map(
                &mut delegated_stakes,
                delegation.voter_pubkey,
                effective_stake,
            );
        }
    }
    delegated_stakes
}

fn checked_add_to_map(stakes: &mut ReplayDelegatedStakes, pubkey: Pubkey, stake: u64) {
    let current_stake = stakes.entry(pubkey).or_insert(0);
    *current_stake = current_stake
        .checked_add(stake)
        .expect("delegated stake overflow");
}

fn merge_delegated_stakes(
    mut stakes: ReplayDelegatedStakes,
    mut other: ReplayDelegatedStakes,
) -> ReplayDelegatedStakes {
    if stakes.len() < other.len() {
        std::mem::swap(&mut stakes, &mut other);
    }
    for (pubkey, stake) in other {
        checked_add_to_map(&mut stakes, pubkey, stake);
    }
    stakes
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::WritableAccount;
    use solana_clock::Clock;
    use solana_stake_interface::{
        stake_flags::StakeFlags,
        stake_history::StakeHistoryEntry,
        state::{Meta, Stake},
    };
    use solana_vote_program::vote_state::{
        BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteInit,
        VoteInitV2, VoteStateV3, VoteStateV4,
    };

    fn vote_account(vote_pubkey: Pubkey, lamports: u64) -> AccountSharedData {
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
        let mut data = vec![0; VoteStateV3::size_of()];
        VoteStateV3::serialize(&versioned, &mut data).unwrap();
        let mut account =
            AccountSharedData::new(lamports, VoteStateV3::size_of(), &solana_vote_program::id());
        account.set_data_from_slice(&data);
        account
    }

    fn vat_vote_account(lamports: u64, has_bls: bool) -> VoteAccount {
        let vote_pubkey = Pubkey::new_unique();
        let node_pubkey = Pubkey::new_unique();
        let mut state = VoteStateV4::new(
            &VoteInitV2 {
                node_pubkey,
                authorized_voter: Pubkey::new_unique(),
                authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                authorized_voter_bls_proof_of_possession: [0;
                    BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
                authorized_withdrawer: Pubkey::new_unique(),
                inflation_rewards_commission_bps: 700,
                block_revenue_commission_bps: 10_000,
            },
            &vote_pubkey,
            &node_pubkey,
            &Clock::default(),
        );
        if !has_bls {
            state.bls_pubkey_compressed = None;
        }
        let versioned = VoteStateVersions::new_v4(state);
        let mut data = vec![0; VoteStateV4::size_of()];
        VoteStateV4::serialize(&versioned, &mut data).unwrap();
        let mut account =
            AccountSharedData::new(lamports, VoteStateV4::size_of(), &solana_vote_program::id());
        account.set_data_from_slice(&data);
        VoteAccount::try_from(account).unwrap()
    }

    #[test]
    fn vat_filter_matches_agave_border_tie_and_admission_rules() {
        let minimum_balance = 100;
        let entries = [
            (6_000, 100, true),
            (2_500, 100, true),
            (1_500, 100, true),
            (1_500, 100, true),
            (1_000, 99, true),
            (900, 100, false),
            (0, 100, true),
        ];
        let vote_accounts = entries
            .into_iter()
            .map(|(stake, lamports, has_bls)| {
                (
                    Pubkey::new_unique(),
                    (stake, vat_vote_account(lamports, has_bls)),
                )
            })
            .collect::<ReplayVoteAccounts>();

        let filtered = clone_and_filter_vote_accounts_for_vat(&vote_accounts, 3, minimum_balance);
        let mut stakes = filtered
            .values()
            .map(|(stake, _)| *stake)
            .collect::<Vec<_>>();
        stakes.sort_unstable();
        assert_eq!(stakes, vec![2_500, 6_000]);
    }

    #[test]
    fn vat_filter_can_drop_an_all_tied_set() {
        let vote_accounts = (0..3)
            .map(|_| (Pubkey::new_unique(), (42, vat_vote_account(100, true))))
            .collect::<ReplayVoteAccounts>();
        assert!(clone_and_filter_vote_accounts_for_vat(&vote_accounts, 2, 100).is_empty());
    }

    fn stake_account(delegation: Delegation, lamports: u64) -> AccountSharedData {
        let state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation,
                credits_observed: 11,
            },
            StakeFlags::empty(),
        );
        let mut data = vec![0; StakeStateV2::size_of()];
        bincode::serialize_into(&mut data[..], &state).unwrap();
        let mut account =
            AccountSharedData::new(lamports, StakeStateV2::size_of(), &stake_program::id());
        account.set_data_from_slice(&data);
        account
    }

    fn bootstrap_delegation(voter_pubkey: Pubkey, stake: u64) -> Delegation {
        Delegation::new(&voter_pubkey, stake, Epoch::MAX)
    }

    #[test]
    fn stake_math_dispatch_selects_legacy_or_fixed_point_methods() {
        let delegated_stake = 342_898_401_157_885_026;
        let delegation = Delegation::new(&Pubkey::new_unique(), delegated_stake, 0);
        let mut stake_history = StakeHistory::default();
        stake_history.add(
            0,
            StakeHistoryEntry {
                effective: 708_104_488_956_562_499,
                activating: 2_426_138_261_763_124_479,
                deactivating: 0,
            },
        );

        let legacy = delegation_effective_stake(&delegation, 1, &stake_history, Some(0), false);
        let fixed = delegation_effective_stake(&delegation, 1, &stake_history, Some(0), true);
        assert_eq!(legacy, 9_007_199_253_579_466);
        assert_eq!(fixed, 9_007_199_253_579_461);

        let legacy_status =
            delegation_activation_status(&delegation, 1, &stake_history, Some(0), false);
        let fixed_status =
            delegation_activation_status(&delegation, 1, &stake_history, Some(0), true);
        assert_eq!(legacy_status.effective, legacy);
        assert_eq!(fixed_status.effective, fixed);
        assert_eq!(legacy_status.activating, delegated_stake - legacy);
        assert_eq!(fixed_status.activating, delegated_stake - fixed);
    }

    fn one_stake_fixture(
        stake: u64,
    ) -> (
        ReplayStakesSeed,
        HashMap<Pubkey, AccountSharedData>,
        Pubkey,
        Pubkey,
        Delegation,
    ) {
        let vote_pubkey = Pubkey::new_unique();
        let stake_pubkey = Pubkey::new_unique();
        let delegation = bootstrap_delegation(vote_pubkey, stake);
        let vote_account = vote_account(vote_pubkey, 99);
        let stake_account = stake_account(delegation, stake + 1);
        let seed = ReplayStakesSeed {
            vote_accounts: HashMap::from([(vote_pubkey, (stake, vote_account.clone()))]),
            stake_delegations: vec![(stake_pubkey, delegation)],
            unused: 17,
            epoch: 4,
            stake_history: StakeHistory::default(),
        };
        let accounts = HashMap::from([(vote_pubkey, vote_account), (stake_pubkey, stake_account)]);
        (seed, accounts, vote_pubkey, stake_pubkey, delegation)
    }

    fn load_cache(
        seed: ReplayStakesSeed,
        accounts: &HashMap<Pubkey, AccountSharedData>,
    ) -> Result<ReplayStakesCache, ReplayStakesError> {
        ReplayStakesCache::from_seed(seed, false, |pubkey| accounts.get(pubkey).cloned())
    }

    fn assert_cache_matches(cache: &ReplayStakesCache, expected: &ReplayStakesCache) {
        let actual = cache.read();
        let expected_state = expected.read();
        assert_eq!(actual.vote_accounts, expected_state.vote_accounts);
        assert_eq!(actual.stake_accounts, expected_state.stake_accounts);
        assert_eq!(actual.delegated_stakes, expected_state.delegated_stakes);
        assert_eq!(
            actual.exception_candidates,
            expected_state.exception_candidates
        );
        assert_eq!(actual.epoch, expected_state.epoch);
        assert_eq!(actual.stake_history, expected_state.stake_history);
        assert_eq!(actual.unused, expected_state.unused);
        assert_eq!(cache.manifest_fingerprint, expected.manifest_fingerprint);
    }

    #[test]
    fn unrelated_non_member_store_skips_stake_state_entirely() {
        let (seed, accounts, voter, _, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        // An unrelated-owner, non-member account must not touch state, undo
        // journal or captured deltas in any phase (speculative and stable),
        // while membership or program ownership must still take the full path.
        cache.begin_speculative();
        let token = Pubkey::new_unique();
        let token_account = AccountSharedData::new(1_000, 0, &Pubkey::new_unique());
        cache
            .try_check_and_store(&token, &token_account, None, false)
            .unwrap();
        let delta = cache.capture_speculative();
        cache.end_speculative();
        assert!(delta.vote_accounts.is_empty());
        assert!(delta.stake_accounts.is_empty());
        assert!(delta.delegated_stakes.is_empty());
        assert!(delta.exception_candidates.is_empty());
        assert!(!cache.read().exception_candidates.contains(&token));

        // A member pubkey (the seeded voter) under an unrelated owner still
        // records the owner-transition exception through the full path.
        cache.begin_speculative();
        let replaced = AccountSharedData::new(5_000, 0, &Pubkey::new_unique());
        cache
            .try_check_and_store(&voter, &replaced, None, false)
            .unwrap();
        let delta = cache.capture_speculative();
        cache.end_speculative();
        assert!(delta.exception_candidates.contains_key(&voter));

        // A stake-program-owned account still updates delegation membership.
        cache.begin_speculative();
        let stake = Pubkey::new_unique();
        let account = stake_account(bootstrap_delegation(voter, 84), 85);
        cache
            .try_check_and_store(&stake, &account, None, false)
            .unwrap();
        let delta = cache.capture_speculative();
        cache.end_speculative();
        assert!(delta.stake_accounts.contains_key(&stake));
        assert!(delta.delegated_stakes.contains_key(&voter));
    }

    #[test]
    #[ignore = "manual release-mode multi-bank rebase benchmark"]
    fn shared_read_rebase_benchmark() {
        for (vote_heavy, writes_per_bank) in [(false, 40), (true, 600), (false, 1200)] {
            let (mut seed, mut accounts, voter, _, _) = one_stake_fixture(42);
            seed.epoch = 512;
            for epoch in 0..512 {
                seed.stake_history.add(
                    epoch,
                    solana_stake_interface::stake_history::StakeHistoryEntry::with_effective(
                        1_000_000,
                    ),
                );
            }
            let voters: Vec<_> = (0..1300)
                .map(|_| {
                    let key = Pubkey::new_unique();
                    let account = vote_account(key, 1_000_000);
                    seed.vote_accounts.insert(key, (0, account.clone()));
                    accounts.insert(key, account);
                    key
                })
                .collect();
            let cache = load_cache(seed, &accounts).unwrap();
            let dir =
                std::env::temp_dir().join(format!("bm-rebase-bench-{}", Pubkey::new_unique()));
            let (overlay, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let scratch = overlay
                // Fixture ownership and the retained serial reference/results;
                // production batch scratch is separately reserved below.
                .reserve_retained_as(crate::overlay::RetainedOwner::BankState, 3 << 30)
                .unwrap();
            let mut banks = vec![cache.pin_history(overlay.pin_current().unwrap()).unwrap()];
            for bank_index in 0..32 {
                cache.begin_speculative_from(banks.last().unwrap());
                for index in 0..writes_per_bank {
                    let (key, account) = if vote_heavy {
                        let key = voters[(bank_index * 17 + index) % voters.len()];
                        let mut account = accounts[&key].clone();
                        let mut versioned: VoteStateVersions =
                            bincode::deserialize(account.data()).unwrap();
                        let VoteStateVersions::V3(state) = &mut versioned else {
                            unreachable!()
                        };
                        state.root_slot = Some(1000 + bank_index as u64);
                        state.last_timestamp.slot = 1032 + bank_index as u64;
                        state.last_timestamp.timestamp = 1_700_000_000 + bank_index as i64;
                        let mut data = vec![0; account.data().len()];
                        VoteStateV3::serialize(&versioned, &mut data).unwrap();
                        account.set_data_from_slice(&data);
                        (key, account)
                    } else {
                        (
                            Pubkey::new_unique(),
                            stake_account(bootstrap_delegation(voter, 84), 85),
                        )
                    };
                    cache.check_and_store(&key, &account, None, false);
                }
                banks.push(cache.capture_speculative());
                cache.end_speculative();
            }
            cache.adopt_root(&banks[1]).unwrap();
            let root = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
            let inputs = &banks[2..];
            let expected: Vec<_> = inputs
                .iter()
                .map(|bank| cache.rebase_history(bank, &root))
                .collect();
            let counts = inputs
                .iter()
                .map(BranchStakesDelta::rebase_work_counts)
                .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1));
            for width in [2, 4, 8] {
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(width)
                    .build()
                    .unwrap();
                let mut samples = [Vec::new(), Vec::new()];
                let mut peak_scratch = 0;
                for round in 0..14 {
                    for mode in if round % 2 == 0 { [0, 1] } else { [1, 0] } {
                        let start = std::time::Instant::now();
                        let result: Vec<_> = if mode == 1 {
                            let mut result = Vec::with_capacity(inputs.len());
                            for chunk in inputs.chunks(width) {
                                if chunk.len() == 1 {
                                    result.push(cache.rebase_history(&chunk[0], &root));
                                } else {
                                    let batch = cache
                                        .try_rebase_histories(
                                            chunk.iter().map(Some),
                                            &root,
                                            &pool,
                                            &overlay.retention_budget(),
                                        )
                                        .expect("benchmark batch must be admitted");
                                    peak_scratch = peak_scratch.max(batch._charge.bytes());
                                    result.extend(batch.deltas.map(|(delta, _)| delta));
                                }
                            }
                            result
                        } else {
                            inputs
                                .iter()
                                .map(|bank| cache.rebase_history(bank, &root))
                                .collect()
                        };
                        let elapsed = start.elapsed();
                        assert_eq!(result, expected);
                        if round >= 2 {
                            samples[mode].push(elapsed);
                        }
                    }
                }
                for sample in &mut samples {
                    sample.sort_unstable();
                }
                eprintln!(
                    "shared-read vote_heavy={vote_heavy}, writes={writes_per_bank}, banks=31, counts={counts:?}, width={width}, scratch={peak_scratch}: serial={:?}, parallel={:?}, speedup={:.3}",
                    samples[0],
                    samples[1],
                    samples[0][6].as_secs_f64() / samples[1][6].as_secs_f64()
                );
            }
            drop((expected, banks, root, scratch, cache, overlay));
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn shared_read_rebase_siblings_budget_and_panic() {
        let (seed, accounts, voter, stake, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        let dir = std::env::temp_dir().join(format!("bm-rebase-siblings-{}", Pubkey::new_unique()));
        let (overlay, worker) = crate::overlay::OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
            0,
        );
        let base = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
        cache.begin_speculative_from(&base);
        cache.check_and_store(
            &stake,
            &stake_account(bootstrap_delegation(voter, 84), 85),
            None,
            false,
        );
        // Owner-directed stale cache membership must survive the rebase.
        cache.check_and_store(
            &stake,
            &AccountSharedData::new(85, 0, &Pubkey::new_unique()),
            None,
            false,
        );
        let left = cache.capture_speculative();
        cache.end_speculative();
        cache.begin_speculative_from(&base);
        cache.check_and_store(&stake, &AccountSharedData::default(), None, false);
        cache.check_and_store(&voter, &AccountSharedData::default(), None, false);
        let right = cache.capture_speculative();
        cache.end_speculative();
        cache.adopt_root(&left).unwrap();
        let root = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
        let history = base.historical.as_ref().unwrap();
        assert!(!history.entries.lock().unwrap().is_empty());
        let inputs = [&base, &left, &right];
        let expected: Vec<_> = inputs
            .iter()
            .map(|bank| cache.rebase_history(bank, &root))
            .collect();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(3)
            .build()
            .unwrap();
        let budget = overlay.retention_budget();
        let used = budget.used();
        let limit = budget.limit();
        let mut batch = cache
            .try_rebase_histories(inputs.iter().copied().map(Some), &root, &pool, &budget)
            .unwrap();
        let charged = budget.used() - used;
        assert!(
            charged
                > expected
                    .iter()
                    .map(|delta| delta.retained_bytes() as u64)
                    .sum()
        );
        assert_eq!(
            batch
                .deltas
                .by_ref()
                .map(|(delta, _)| delta)
                .collect::<Vec<_>>(),
            expected
        );
        // Reservation survives consumption until ordered publication finishes.
        assert_eq!(budget.used(), used + charged);
        drop(batch);
        assert_eq!(budget.used(), used);
        overlay.set_retained_limit(used);
        assert!(
            cache
                .try_rebase_histories(inputs.iter().copied().map(Some), &root, &pool, &budget)
                .is_none()
        );
        assert_eq!(budget.used(), used);
        overlay.set_retained_limit(limit);
        let result = cache.try_rebase_histories_with(
            inputs.iter().copied().map(Some),
            &root,
            &pool,
            &budget,
            |bank, root, state, entries, shared_keys| {
                if std::ptr::eq(bank, &right) {
                    panic!("injected pure worker failure");
                }
                ReplayStakesCache::rebase_history_view_with_keys(
                    bank,
                    root,
                    state,
                    entries,
                    shared_keys,
                )
            },
        );
        assert!(result.is_none());
        assert_eq!(budget.used(), used);
        assert!(!history.entries.is_poisoned());
        assert!(!cache.state.is_poisoned());
        assert_eq!(
            inputs
                .iter()
                .map(|bank| cache.rebase_history(bank, &root))
                .collect::<Vec<_>>(),
            expected
        );
        // A preexisting poisoned history still fails on the original serial
        // path; optional preparation neither consumes nor clears the poison.
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = history.entries.lock().unwrap();
            panic!("serial history failure");
        }));
        assert!(poisoned.is_err());
        assert!(
            cache
                .try_rebase_histories(inputs.iter().copied().map(Some), &root, &pool, &budget)
                .is_none()
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || cache.rebase_history(&right, &root)
            ))
            .is_err()
        );
        assert!(history.entries.is_poisoned());
        assert_eq!(budget.used(), used);
        drop((expected, base, left, right, root, cache, overlay));
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rebase_and_adopt_checkpoint_bytes_match_across_serial_and_parallel() {
        // Durable checkpoint bytes must be a function of semantic stakes state
        // only. Two caches built from the same seed (independent map instances,
        // therefore independent internal iteration orders) drive an identical
        // bank/adoption sequence, rebase one side serially and the other via
        // the parallel batch, adopt the same rebased descendant, and must
        // produce identical checkpoint bytes. This pins the rebase-ephemeral
        // hasher/presizing/batch-hoisting optimizations against any leak of
        // iteration order or content divergence into durable output.
        let (seed, accounts, voter, stake, _) = one_stake_fixture(42);
        let serial = load_cache(seed.clone(), &accounts).unwrap();
        let parallel = load_cache(seed, &accounts).unwrap();
        assert_eq!(
            serial.checkpoint_blob(100),
            parallel.checkpoint_blob(100),
            "seeded caches must serialize identically"
        );

        let dir_serial =
            std::env::temp_dir().join(format!("bm-rebase-bytes-serial-{}", Pubkey::new_unique()));
        let dir_parallel =
            std::env::temp_dir().join(format!("bm-rebase-bytes-parallel-{}", Pubkey::new_unique()));
        let (overlay_serial, worker_serial) = crate::overlay::OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir_serial).unwrap()),
            0,
        );
        let (overlay_parallel, worker_parallel) = crate::overlay::OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir_parallel).unwrap()),
            0,
        );

        let build_siblings = |cache: &ReplayStakesCache, overlay: &crate::overlay::OverlayStore| {
            let base = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
            cache.begin_speculative_from(&base);
            cache.check_and_store(
                &stake,
                &stake_account(bootstrap_delegation(voter, 84), 85),
                None,
                false,
            );
            let left = cache.capture_speculative();
            cache.end_speculative();
            cache.begin_speculative_from(&base);
            cache.check_and_store(&stake, &AccountSharedData::default(), None, false);
            cache.check_and_store(&voter, &AccountSharedData::default(), None, false);
            let right = cache.capture_speculative();
            cache.end_speculative();
            cache.adopt_root(&left).unwrap();
            (base, left, right)
        };
        let (base_s, left_s, right_s) = build_siblings(&serial, &overlay_serial);
        let (base_p, left_p, right_p) = build_siblings(&parallel, &overlay_parallel);

        let root_serial = serial
            .pin_history(overlay_serial.pin_current().unwrap())
            .unwrap();
        let inputs_serial = [&base_s, &left_s, &right_s];
        let rebased_serial: Vec<_> = inputs_serial
            .iter()
            .map(|bank| serial.rebase_history(bank, &root_serial))
            .collect();
        serial.adopt_root(&rebased_serial[2]).unwrap();

        let root_parallel = parallel
            .pin_history(overlay_parallel.pin_current().unwrap())
            .unwrap();
        let inputs_parallel = [&base_p, &left_p, &right_p];
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(3)
            .build()
            .unwrap();
        let budget = overlay_parallel.retention_budget();
        let mut batch = parallel
            .try_rebase_histories(
                inputs_parallel.iter().copied().map(Some),
                &root_parallel,
                &pool,
                &budget,
            )
            .unwrap();
        let rebased_parallel: Vec<_> = batch.deltas.by_ref().map(|(delta, _)| delta).collect();
        drop(batch);
        parallel.adopt_root(&rebased_parallel[2]).unwrap();

        // `BranchStakesDelta`'s derived eq compares the historical baseline by
        // identity, and each cache pinned its own root history, so compare the
        // rebased deltas field-wise (each side's historical must alias its own
        // root's history, checked separately).
        for (side, root) in [
            (&rebased_serial, &root_serial),
            (&rebased_parallel, &root_parallel),
        ] {
            for delta in side {
                assert!(Arc::ptr_eq(
                    delta.historical.as_ref().unwrap(),
                    root.historical.as_ref().unwrap()
                ));
            }
        }
        for (serial_delta, parallel_delta) in rebased_serial.iter().zip(&rebased_parallel) {
            assert_eq!(serial_delta.epoch, parallel_delta.epoch);
            assert_eq!(serial_delta.stake_history, parallel_delta.stake_history);
            assert_eq!(serial_delta.vote_accounts, parallel_delta.vote_accounts);
            assert_eq!(serial_delta.stake_accounts, parallel_delta.stake_accounts);
            assert_eq!(
                serial_delta.delegated_stakes,
                parallel_delta.delegated_stakes
            );
            assert_eq!(
                serial_delta.exception_candidates,
                parallel_delta.exception_candidates
            );
        }
        assert_eq!(
            serial.checkpoint_blob(101),
            parallel.checkpoint_blob(101),
            "rebase+adopt must not leak map order or content into checkpoint bytes"
        );

        drop((
            rebased_serial,
            rebased_parallel,
            base_s,
            left_s,
            right_s,
            base_p,
            left_p,
            right_p,
            root_serial,
            root_parallel,
            serial,
            parallel,
            overlay_serial,
            overlay_parallel,
        ));
        worker_serial.join().unwrap();
        worker_parallel.join().unwrap();
        std::fs::remove_dir_all(dir_serial).unwrap();
        std::fs::remove_dir_all(dir_parallel).unwrap();
    }

    #[test]
    fn root_rebase_preserves_growing_cumulative_stake_deltas() {
        for bank_count in [32usize, 128] {
            let (seed, accounts, voter, _, _) = one_stake_fixture(42);
            let cache = load_cache(seed.clone(), &accounts).unwrap();
            let expected = load_cache(seed, &accounts).unwrap();
            let dir =
                std::env::temp_dir().join(format!("bm-stakes-rebase-{}", Pubkey::new_unique()));
            let (overlay, worker) = crate::overlay::OverlayStore::spawn(
                Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
                0,
            );
            let mut banks = vec![cache.pin_history(overlay.pin_current().unwrap()).unwrap()];
            let mut writes = Vec::new();
            for _ in 0..bank_count {
                let key = Pubkey::new_unique();
                let account = stake_account(bootstrap_delegation(voter, 84), 85);
                cache.begin_speculative_from(banks.last().unwrap());
                cache.check_and_store(&key, &account, None, false);
                banks.push(cache.capture_speculative());
                cache.end_speculative();
                writes.push((key, account));
            }
            cache.adopt_root(&banks[1]).unwrap();
            let root = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
            let mut samples = Vec::new();
            let mut rebased = Vec::new();
            for _ in 0..3 {
                let started = std::time::Instant::now();
                let next: Vec<_> = banks
                    .iter()
                    .skip(2)
                    .map(|bank| cache.rebase_history(bank, &root))
                    .collect();
                samples.push(started.elapsed());
                rebased = next;
            }
            let cumulative_keys: usize = rebased.iter().map(|bank| bank.stake_accounts.len()).sum();
            assert_eq!(cumulative_keys, bank_count * (bank_count - 1) / 2);
            samples.sort_unstable();
            eprintln!(
                "stake rebase {bank_count} banks, {cumulative_keys} cumulative keys: median {:?}, samples {samples:?}",
                samples[1]
            );
            expected.check_and_store(&writes[0].0, &writes[0].1, None, false);
            for ((key, account), bank) in writes.iter().skip(1).zip(&rebased) {
                expected.check_and_store(key, account, None, false);
                cache.begin_speculative_from(bank);
                assert_cache_matches(&cache, &expected);
                cache.end_speculative();
            }
            drop((banks, root, rebased, cache, overlay));
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn selected_root_adopts_raw_owner_history_and_preserves_old_cache_pins() {
        let (seed, accounts, voter, stake_key, _) = one_stake_fixture(42);
        let cache = load_cache(seed.clone(), &accounts).unwrap();
        let original = load_cache(seed.clone(), &accounts).unwrap();
        let expected = load_cache(seed.clone(), &accounts).unwrap();
        let dir = std::env::temp_dir().join(format!(
            "bm-stakes-root-{}-{}",
            std::process::id(),
            Pubkey::new_unique()
        ));
        let (overlay, worker) = crate::overlay::OverlayStore::spawn(
            Arc::new(bm_store::AccountsStore::open(&dir).unwrap()),
            0,
        );
        let old = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
        let other = Pubkey::new_unique();
        let added_stake = Pubkey::new_unique();
        let other_vote = vote_account(other, 100);
        let delegated = stake_account(bootstrap_delegation(other, 84), 85);
        let system = AccountSharedData::new(5, 0, &solana_system_program::id());
        let writes = [
            (other, other_vote.clone()),
            (added_stake, delegated.clone()),
            (added_stake, system.clone()),
            (stake_key, AccountSharedData::default()),
            (stake_key, system.clone()),
            (
                voter,
                AccountSharedData::new(1, 0, &solana_vote_program::id()),
            ),
            (voter, system.clone()),
        ];
        cache.begin_speculative_from(&old);
        for target in [&cache, &expected] {
            for (key, account) in &writes {
                target.check_and_store(key, account, None, false);
            }
            let (history, votes, delegated) = target.calculate_activated_stake(5, None, false);
            target.activate_epoch(5, history, votes, delegated);
        }
        let selected = cache.capture_speculative();
        cache.end_speculative();
        assert_cache_matches(&cache, &original);
        cache.adopt_root(&selected).unwrap();
        assert_cache_matches(&cache, &expected);
        assert_eq!(cache.vote_accounts_at(&old), original.vote_accounts());
        assert_eq!(cache.vote_accounts_at(&selected), expected.vote_accounts());
        assert_eq!(cache.stake_account(&added_stake), Some(delegated));
        let adopted = cache.pin_history(overlay.pin_current().unwrap()).unwrap();
        let rebased_old = cache.rebase_history(&old, &adopted);
        let rebased_selected = cache.rebase_history(&selected, &adopted);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let mut parallel = cache
            .try_rebase_histories(
                [Some(&old), Some(&selected)].into_iter(),
                &adopted,
                &pool,
                &overlay.retention_budget(),
            )
            .unwrap();
        assert_eq!(
            parallel
                .deltas
                .by_ref()
                .map(|(delta, _)| delta)
                .collect::<Vec<_>>(),
            vec![rebased_old.clone(), rebased_selected.clone()]
        );
        drop(parallel);
        assert_cache_matches(&cache, &expected);
        assert!(Arc::ptr_eq(
            rebased_old.historical.as_ref().unwrap(),
            adopted.historical.as_ref().unwrap(),
        ));
        assert!(rebased_selected.vote_accounts.is_empty());
        assert!(rebased_selected.stake_accounts.is_empty());
        assert!(rebased_selected.delegated_stakes.is_empty());
        assert!(rebased_selected.exception_candidates.is_empty());
        // Reversals to the old baseline were absent from its cumulative delta,
        // but must become explicit overrides against the newly adopted root.
        cache.begin_speculative_from(&rebased_old);
        assert_cache_matches(&cache, &original);
        cache.end_speculative();
        cache.begin_speculative_from(&rebased_selected);
        assert_cache_matches(&cache, &expected);
        cache.end_speculative();
        let checkpoint = cache.checkpoint_blob(99);
        cache.begin_speculative_from(&old);
        assert_cache_matches(&cache, &original);
        cache.end_speculative();
        assert_cache_matches(&cache, &expected);

        // Final unrelated-owner images cannot reconstruct retained membership.
        let restored = load_cache(seed, &accounts).unwrap();
        for (key, account) in [
            (other, other_vote),
            (added_stake, system.clone()),
            (stake_key, system.clone()),
            (voter, system),
        ] {
            restored.check_and_store(&key, &account, None, false);
        }
        assert_ne!(restored.stake_accounts(), expected.stake_accounts());
        restored
            .restore_checkpoint(&checkpoint, 99, 5, &cache.history(), None, false)
            .unwrap();
        assert_cache_matches(&restored, &expected);

        cache.check_and_store(&other, &AccountSharedData::default(), None, false);
        cache.check_and_store(&added_stake, &AccountSharedData::default(), None, false);
        cache.adopt_root(&selected).unwrap();
        assert_cache_matches(&cache, &expected);
        cache.begin_speculative_from(&rebased_old);
        assert_cache_matches(&cache, &original);
        cache.end_speculative();
        cache.begin_speculative_from(&rebased_selected);
        assert_cache_matches(&cache, &expected);
        cache.end_speculative();
        cache.begin_speculative_from(&adopted);
        assert_cache_matches(&cache, &expected);
        cache.end_speculative();
        cache.begin_speculative_from(&old);
        assert_cache_matches(&cache, &original);
        cache.end_speculative();
        assert_cache_matches(&cache, &expected);
        drop(old);
        drop(selected);
        drop(adopted);
        drop((rebased_old, rebased_selected));
        drop(cache);
        drop(overlay);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn branch_stakes_cumulative_descendants_and_siblings_redelegate_exactly() {
        for fixed_point in [false, true] {
            let (mut seed, mut accounts, v1, stake_key, _) = one_stake_fixture(42);
            let v2 = Pubkey::new_unique();
            let v3 = Pubkey::new_unique();
            for voter in [v2, v3] {
                let account = vote_account(voter, 99);
                seed.vote_accounts.insert(voter, (0, account.clone()));
                accounts.insert(voter, account);
            }
            let cache = load_cache(seed.clone(), &accounts).unwrap();
            let canonical = load_cache(seed.clone(), &accounts).unwrap();
            let model_a = load_cache(seed.clone(), &accounts).unwrap();
            let model_a2 = load_cache(seed.clone(), &accounts).unwrap();
            let model_b = load_cache(seed, &accounts).unwrap();
            let checkpoint = cache.checkpoint_blob(100);
            let inherited_key = Pubkey::new_unique();
            let a_stake = stake_account(bootstrap_delegation(v2, 84), 85);
            let inherited_stake = stake_account(bootstrap_delegation(v2, 7), 8);
            let a2_stake = stake_account(bootstrap_delegation(v3, 126), 127);
            let b_stake = stake_account(bootstrap_delegation(v1, 21), 22);

            cache.begin_speculative();
            for target in [&cache, &model_a, &model_a2] {
                target.check_and_store(&stake_key, &a_stake, None, fixed_point);
                target.check_and_store(&inherited_key, &inherited_stake, None, fixed_point);
            }
            let a = cache.capture_speculative();
            assert_cache_matches(&cache, &model_a);
            cache.end_speculative();
            assert_cache_matches(&cache, &canonical);
            assert_eq!(cache.checkpoint_blob(100), checkpoint);

            cache.begin_speculative_from(&a);
            assert_cache_matches(&cache, &model_a);
            for target in [&cache, &model_a2] {
                target.check_and_store(&stake_key, &a2_stake, None, fixed_point);
            }
            let a2 = cache.capture_speculative();
            assert_cache_matches(&cache, &model_a2);
            assert_eq!(
                cache.current_effective_vote_stakes(),
                HashMap::from([(v1, 0), (v2, 7), (v3, 126),])
            );
            assert_eq!(
                a2.stake_accounts.len(),
                2,
                "untouched parent entry retained"
            );
            assert_eq!(a2.delegated_stakes[&v1], None);
            cache.end_speculative();
            assert_cache_matches(&cache, &canonical);
            assert_eq!(cache.checkpoint_blob(100), checkpoint);

            cache.begin_speculative();
            for target in [&cache, &model_b] {
                target.check_and_store(&stake_key, &b_stake, None, fixed_point);
            }
            let b = cache.capture_speculative();
            assert_cache_matches(&cache, &model_b);
            assert_eq!(b.stake_accounts.len(), 1);
            cache.end_speculative();

            // A2 is self-contained; neither A nor B must be installed first.
            cache.begin_speculative_from(&a2);
            assert_cache_matches(&cache, &model_a2);
            assert_eq!(cache.capture_speculative(), a2);
            // Returning to canonical removes inherited overrides, not just the
            // child's writes. A tombstone also journals an inherited creation.
            cache.check_and_store(&stake_key, &accounts[&stake_key], None, fixed_point);
            cache.apply_tombstone(&inherited_key, None, fixed_point);
            let a3 = cache.capture_speculative();
            assert!(a3.vote_accounts.is_empty());
            assert!(a3.stake_accounts.is_empty());
            assert!(a3.delegated_stakes.is_empty());
            assert!(a3.exception_candidates.is_empty());
            cache.end_speculative();

            for (delta, model) in [(&a, &model_a), (&b, &model_b)] {
                cache.begin_speculative_from(delta);
                assert_cache_matches(&cache, model);
                cache.end_speculative();
                assert_cache_matches(&cache, &canonical);
                assert_eq!(cache.checkpoint_blob(100), checkpoint);
            }
        }
    }

    #[test]
    fn branch_stakes_removal_then_unrelated_owner_retains_history() {
        let (seed, accounts, voter, stake_key, _) = one_stake_fixture(42);
        let cache = load_cache(seed.clone(), &accounts).unwrap();
        let canonical = load_cache(seed, &accounts).unwrap();
        let checkpoint = cache.checkpoint_blob(100);
        let system = AccountSharedData::new(1, 0, &solana_system_program::id());
        cache.begin_speculative();
        cache.check_and_store(
            &stake_key,
            &AccountSharedData::new(0, 0, &stake_program::id()),
            None,
            false,
        );
        cache.check_and_store(
            &voter,
            &AccountSharedData::new(1, 0, &solana_vote_program::id()),
            None,
            false,
        );
        let removed = cache.capture_speculative();
        assert_eq!(removed.stake_accounts[&stake_key], None);
        assert_eq!(removed.vote_accounts[&voter], None);
        assert_eq!(removed.delegated_stakes[&voter], None);
        let expected_exceptions: HashMap<Pubkey, Option<()>, FxBuildHasher> =
            HashMap::from_iter([(voter, Some(())), (stake_key, Some(()))]);
        assert_eq!(removed.exception_candidates, expected_exceptions);
        cache.end_speculative();

        cache.begin_speculative_from(&removed);
        for key in [voter, stake_key] {
            cache.check_and_store(&key, &system, None, false);
        }
        assert_eq!(cache.vote_account_count(), 0);
        assert_eq!(cache.stake_account_count(), 0);
        assert_eq!(cache.capture_speculative(), removed);
        cache.end_speculative();
        assert_cache_matches(&cache, &canonical);
        assert_eq!(cache.checkpoint_blob(100), checkpoint);

        // A sibling with only the final unrelated-owner images keeps stale
        // canonical entries, unlike the remove-then-reuse descendant.
        cache.begin_speculative();
        for key in [voter, stake_key] {
            cache.check_and_store(&key, &system, None, false);
        }
        let stale = cache.capture_speculative();
        assert!(stale.vote_accounts.is_empty());
        assert!(stale.stake_accounts.is_empty());
        assert!(stale.delegated_stakes.is_empty());
        assert_eq!(stale.exception_candidates, removed.exception_candidates);
        cache.end_speculative();
        cache.begin_speculative_from(&stale);
        assert_eq!(cache.vote_accounts(), canonical.vote_accounts());
        assert_eq!(cache.stake_accounts(), canonical.stake_accounts());
        assert_eq!(cache.capture_speculative(), stale);
        cache.end_speculative();
        assert_cache_matches(&cache, &canonical);
        assert_eq!(cache.checkpoint_blob(100), checkpoint);
    }

    #[test]
    fn branch_stakes_captures_successful_readonly_stream_and_shares_payloads() {
        let (seed, accounts, voter, stake_key, _) = one_stake_fixture(42);
        let cache = load_cache(seed.clone(), &accounts).unwrap();
        let canonical = load_cache(seed.clone(), &accounts).unwrap();
        let expected = load_cache(seed, &accounts).unwrap();
        for target in [&cache, &canonical] {
            target.apply_tombstone(&stake_key, None, false);
            target.apply_tombstone(&voter, None, false);
        }
        let checkpoint = cache.checkpoint_blob(100);
        // Model Bank::update_stakes_cache: successful message accounts in
        // transaction/account order, including read-only accounts, not writes.
        let stream = [
            (
                true,
                vec![
                    (voter, false, accounts[&voter].clone()),
                    (stake_key, false, accounts[&stake_key].clone()),
                ],
            ),
            (
                false,
                vec![(
                    stake_key,
                    true,
                    stake_account(bootstrap_delegation(voter, 99), 100),
                )],
            ),
        ];
        let mut writes = Vec::new();
        cache.begin_speculative();
        for (successful, loaded) in stream {
            if successful {
                for (pubkey, writable, account) in loaded {
                    if writable {
                        writes.push((pubkey, account.clone()));
                    }
                    cache.check_and_store(&pubkey, &account, None, false);
                }
            }
        }
        assert!(writes.is_empty());
        assert_cache_matches(&cache, &expected);
        let delta = cache.capture_speculative();
        let cloned = delta.clone();
        assert_eq!(cloned, delta);
        let vote = &delta.vote_accounts[&voter].as_ref().unwrap().1;
        let cloned_vote = &cloned.vote_accounts[&voter].as_ref().unwrap().1;
        assert!(std::ptr::eq(vote.account(), cloned_vote.account()));
        let stake = &delta.stake_accounts[&stake_key].as_ref().unwrap().account;
        let cloned_stake = &cloned.stake_accounts[&stake_key].as_ref().unwrap().account;
        assert_eq!(stake.data().as_ptr(), cloned_stake.data().as_ptr());
        assert_eq!(stake.data().as_ptr(), accounts[&stake_key].data().as_ptr());
        assert!(delta.retained_bytes() > vote.account().capacity() + stake.capacity());
        assert_eq!(delta.retained_bytes(), cloned.retained_bytes());
        cache.end_speculative();
        assert_cache_matches(&cache, &canonical);
        assert_eq!(cache.checkpoint_blob(100), checkpoint);
        cache.begin_speculative_from(&cloned);
        assert_cache_matches(&cache, &expected);
        assert_eq!(cache.capture_speculative(), delta);
        cache.end_speculative();
        assert_cache_matches(&cache, &canonical);
        assert_eq!(cache.checkpoint_blob(100), checkpoint);
    }

    #[test]
    fn branch_stakes_raw_images_preserve_zero_absence_and_exception_removal() {
        let (seed, accounts, voter, stake_key, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        let absent = Pubkey::new_unique();
        let zero_before = Pubkey::new_unique();
        {
            let mut state = cache.write();
            state.delegated_stakes.insert(zero_before, 0);
            state.exception_candidates.insert(stake_key);
        }
        let before_votes = cache.vote_accounts();
        let before_stakes = cache.stake_accounts();
        let before_delegated = cache.delegated_stakes();
        let checkpoint = cache.checkpoint_blob(100);
        cache.begin_speculative();
        {
            let mut state = cache.write();
            state.record_speculative_undo(&stake_key);
            state.stake_accounts.remove(&stake_key);
            state.exception_candidates.remove(&stake_key);
            state.vote_accounts.get_mut(&voter).unwrap().0 = 0;
            state.delegated_stakes.remove(&voter);
            state.delegated_stakes.remove(&zero_before);
            state.delegated_stakes.insert(absent, 0);
        }
        let delta = cache.capture_speculative();
        assert_eq!(delta.vote_accounts[&voter].as_ref().unwrap().0, 0);
        assert_eq!(delta.stake_accounts[&stake_key], None);
        assert_eq!(delta.delegated_stakes[&voter], None);
        assert_eq!(delta.delegated_stakes[&zero_before], None);
        assert_eq!(delta.delegated_stakes[&absent], Some(0));
        assert_eq!(delta.exception_candidates[&stake_key], None);
        cache.end_speculative();

        cache.begin_speculative_from(&delta);
        assert_eq!(cache.capture_speculative(), delta);
        assert_eq!(cache.delegated_stakes().get(&absent), Some(&0));
        assert!(!cache.delegated_stakes().contains_key(&zero_before));
        assert!(!cache.read().exception_candidates.contains(&stake_key));
        assert_eq!(
            cache
                .read()
                .speculative_undo
                .as_ref()
                .unwrap()
                .entries
                .len(),
            1
        );
        cache.end_speculative();
        assert_eq!(cache.vote_accounts(), before_votes);
        assert_eq!(cache.stake_accounts(), before_stakes);
        assert_eq!(cache.delegated_stakes(), before_delegated);
        assert_eq!(
            cache.read().exception_candidates,
            HashSet::from([stake_key])
        );
        assert_eq!(cache.checkpoint_blob(100), checkpoint);
    }

    #[test]
    fn branch_stakes_journal_and_budget_scale_with_touched_keys() {
        let mut charges = Vec::new();
        for count in [1, 4096] {
            let (mut seed, mut accounts, voter, stake_key, delegation) = one_stake_fixture(42);
            for _ in 1..count {
                let key = Pubkey::new_unique();
                seed.stake_delegations.push((key, delegation));
                accounts.insert(key, accounts[&stake_key].clone());
            }
            seed.vote_accounts.get_mut(&voter).unwrap().0 = 42 * count;
            let cache = load_cache(seed, &accounts).unwrap();
            let checkpoint = cache.checkpoint_blob(100);
            let system = AccountSharedData::new(1, 0, &solana_system_program::id());
            cache.begin_speculative();
            assert!(cache.capture_speculative().stake_accounts.is_empty());
            assert!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .is_empty()
            );
            for _ in 0..100 {
                cache.check_and_store(
                    &stake_key,
                    &stake_account(bootstrap_delegation(voter, 84), 85),
                    None,
                    false,
                );
            }
            cache.check_and_store(&voter, &system, None, false);
            assert_eq!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .len(),
                2
            );
            let parent = cache.capture_speculative();
            cache.end_speculative();
            cache.begin_speculative_from(&parent);
            assert_eq!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .len(),
                2
            );
            cache.check_and_store(
                &stake_key,
                &stake_account(bootstrap_delegation(voter, 126), 127),
                None,
                false,
            );
            let child = cache.capture_speculative();
            assert_eq!(cache.stake_account_count(), count as usize);
            assert_eq!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .len(),
                2
            );
            assert_eq!(child.stake_accounts.len(), 1);
            assert_eq!(child.vote_accounts.len(), 1);
            assert_eq!(child.delegated_stakes.len(), 1);
            assert_eq!(child.exception_candidates.len(), 1);
            charges.push(child.retained_bytes());
            cache.end_speculative();
            assert_eq!(
                cache.stake_account(&stake_key),
                Some(accounts[&stake_key].clone())
            );
            assert_eq!(cache.current_effective_vote_stakes()[&voter], 42 * count);
            assert_eq!(cache.delegated_stakes()[&voter], 42 * count);
            assert_eq!(cache.checkpoint_blob(100), checkpoint);
        }
        assert_eq!(
            charges[0], charges[1],
            "budget must not charge the canonical catalog"
        );
    }

    #[test]
    #[should_panic(expected = "missing speculative stake undo")]
    fn branch_stakes_capture_requires_active_undo() {
        let (seed, accounts, _, _, _) = one_stake_fixture(42);
        load_cache(seed, &accounts).unwrap().capture_speculative();
    }

    #[test]
    fn branch_stakes_capture_restores_epoch_change() {
        let (seed, accounts, _, _, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        cache.begin_speculative();
        let old_epoch = cache.epoch();
        let (history, votes, delegated) =
            cache.calculate_activated_stake(old_epoch + 1, None, false);
        cache.activate_epoch(old_epoch + 1, history.clone(), votes, delegated);
        let delta = cache.capture_speculative();
        assert_eq!(delta.epoch, old_epoch + 1);
        assert_eq!(delta.stake_history.as_ref(), &history);
        cache.end_speculative();
        assert_eq!(cache.epoch(), old_epoch);
        assert_eq!(cache.history(), StakeHistory::default());
    }

    #[test]
    #[should_panic(expected = "branch stake delta epoch mismatch")]
    fn branch_stakes_install_rejects_wrong_epoch() {
        let (seed, accounts, _, _, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        cache.begin_speculative();
        let mut delta = cache.capture_speculative();
        cache.end_speculative();
        delta.epoch += 1;
        cache.begin_speculative_from(&delta);
    }

    #[test]
    #[should_panic(expected = "nested speculative stake cache")]
    fn branch_stakes_install_rejects_nested_window() {
        let (seed, accounts, _, _, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        cache.begin_speculative();
        let delta = cache.capture_speculative();
        cache.begin_speculative_from(&delta);
    }

    #[test]
    fn speculative_stakes_restore_sparse_updates_and_owner_history() {
        for fixed_point in [false, true] {
            let (seed, accounts, voter, stake_key, _) = one_stake_fixture(42);
            let cache = load_cache(seed, &accounts).unwrap();
            let other = Pubkey::new_unique();
            let created_stake = Pubkey::new_unique();
            let system = AccountSharedData::new(1, 0, &solana_system_program::id());
            // Preserve a pre-existing owner-transition exception as well as
            // rolling back the exceptions created by the losing branch.
            cache.check_and_store(&voter, &system, None, fixed_point);
            let before_votes = cache.vote_accounts();
            let before_stakes = cache.stake_accounts();
            let before_delegated = cache.delegated_stakes();
            let before_checkpoint = cache.checkpoint_blob(100);
            cache.begin_speculative();
            assert!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .is_empty()
            );

            cache.check_and_store(&other, &vote_account(other, 99), None, fixed_point);
            cache.check_and_store(
                &stake_key,
                &stake_account(bootstrap_delegation(other, 84), 85),
                None,
                fixed_point,
            );
            assert_eq!(cache.current_effective_vote_stakes()[&voter], 0);
            assert_eq!(cache.current_effective_vote_stakes()[&other], 84);
            cache.check_and_store(
                &stake_key,
                &AccountSharedData::new(0, 0, &stake_program::id()),
                None,
                fixed_point,
            );
            assert!(cache.stake_account(&stake_key).is_none());
            assert_eq!(cache.current_effective_vote_stakes()[&other], 0);
            cache.check_and_store(
                &created_stake,
                &stake_account(bootstrap_delegation(other, 7), 8),
                None,
                fixed_point,
            );
            cache.check_and_store(&created_stake, &system, None, fixed_point);
            assert_eq!(
                cache.current_effective_vote_stakes()[&other],
                7,
                "pinned owner transition retains the cached delegation"
            );
            cache.check_and_store(
                &other,
                &AccountSharedData::new(0, 0, &solana_vote_program::id()),
                None,
                fixed_point,
            );
            assert!(!cache.vote_accounts().contains_key(&other));
            assert_eq!(cache.delegated_stakes()[&other], 7);
            cache.check_and_store(&other, &vote_account(other, 123), None, fixed_point);
            assert_eq!(cache.current_effective_vote_stakes()[&other], 7);
            cache.check_and_store(
                &voter,
                &AccountSharedData::new(1, 0, &solana_vote_program::id()),
                None,
                fixed_point,
            );
            assert!(
                !cache.vote_accounts().contains_key(&voter),
                "malformed replacement evicts"
            );
            cache.check_and_store(&Pubkey::new_unique(), &system, None, fixed_point);
            assert_eq!(
                cache
                    .read()
                    .speculative_undo
                    .as_ref()
                    .unwrap()
                    .entries
                    .len(),
                4,
                "only touched cache keys are journaled"
            );
            cache.end_speculative();
            assert_eq!(cache.vote_accounts(), before_votes);
            assert_eq!(cache.stake_accounts(), before_stakes);
            assert_eq!(cache.delegated_stakes(), before_delegated);
            assert_eq!(cache.checkpoint_blob(100), before_checkpoint);
            assert_eq!(cache.epoch(), 4);
            assert_eq!(cache.history(), StakeHistory::default());
        }
    }

    #[test]
    fn stakes_seed_restores_full_accounts_and_effective_stakes() {
        let (seed, accounts, vote_pubkey, stake_pubkey, _) = one_stake_fixture(42);
        let expected_vote = accounts[&vote_pubkey].clone();
        let expected_stake = accounts[&stake_pubkey].clone();
        let expected_state = bincode::deserialize(expected_stake.data()).unwrap();
        let cache = load_cache(seed, &accounts).unwrap();

        assert_eq!(cache.epoch(), 4);
        assert_eq!(cache.unused(), 17);
        assert_eq!(cache.history(), StakeHistory::default());
        assert_eq!(cache.vote_account_count(), 1);
        assert_eq!(cache.stake_account_count(), 1);
        let (stake, parsed_vote) = &cache.vote_accounts()[&vote_pubkey];
        assert_eq!(*stake, 42);
        assert_eq!(parsed_vote.account(), &expected_vote);
        assert_eq!(
            cache.stake_accounts()[&stake_pubkey],
            (expected_stake, expected_state)
        );
        assert_eq!(cache.delegated_stakes()[&vote_pubkey], 42);
        assert_eq!(cache.current_effective_vote_stakes()[&vote_pubkey], 42);
    }

    #[test]
    fn stakes_seed_validation_rejects_missing_and_mismatched_accounts() {
        let (seed, accounts, vote_pubkey, stake_pubkey, delegation) = one_stake_fixture(42);

        let mut missing_stake = accounts.clone();
        missing_stake.remove(&stake_pubkey);
        assert_eq!(
            load_cache(seed.clone(), &missing_stake).unwrap_err(),
            ReplayStakesError::StakeAccountNotFound(stake_pubkey)
        );

        let mut wrong_delegation_accounts = accounts.clone();
        wrong_delegation_accounts.insert(
            stake_pubkey,
            stake_account(bootstrap_delegation(vote_pubkey, 43), 44),
        );
        assert_eq!(
            load_cache(seed.clone(), &wrong_delegation_accounts).unwrap_err(),
            ReplayStakesError::InvalidDelegation(stake_pubkey)
        );

        let mut wrong_owner_accounts = accounts.clone();
        let mut wrong_owner_stake = wrong_owner_accounts[&stake_pubkey].clone();
        wrong_owner_stake.set_owner(solana_system_program::id());
        wrong_owner_accounts.insert(stake_pubkey, wrong_owner_stake);
        assert_eq!(
            load_cache(seed.clone(), &wrong_owner_accounts).unwrap_err(),
            ReplayStakesError::InvalidStakeAccount(stake_pubkey)
        );

        let mut uncached_vote_seed = seed.clone();
        uncached_vote_seed.vote_accounts.clear();
        assert_eq!(
            load_cache(uncached_vote_seed, &accounts).unwrap_err(),
            ReplayStakesError::VoteAccountNotCached(vote_pubkey)
        );

        let mut missing_vote = accounts.clone();
        missing_vote.remove(&vote_pubkey);
        assert_eq!(
            load_cache(seed.clone(), &missing_vote).unwrap_err(),
            ReplayStakesError::VoteAccountNotFound(vote_pubkey)
        );

        let mut mismatched_vote = accounts.clone();
        let mut changed_vote = mismatched_vote[&vote_pubkey].clone();
        changed_vote.set_lamports(changed_vote.lamports() + 1);
        mismatched_vote.insert(vote_pubkey, changed_vote);
        assert_eq!(
            load_cache(seed.clone(), &mismatched_vote).unwrap_err(),
            ReplayStakesError::VoteAccountMismatch(vote_pubkey)
        );

        let mut malformed_seed = seed;
        malformed_seed.vote_accounts.insert(
            vote_pubkey,
            (
                delegation.stake,
                AccountSharedData::new(1, 0, &solana_vote_program::id()),
            ),
        );
        assert_eq!(
            load_cache(malformed_seed, &accounts).unwrap_err(),
            ReplayStakesError::InvalidVoteAccount(vote_pubkey)
        );
    }

    #[test]
    fn stakes_zero_lamport_and_malformed_replacements_remove_entries() {
        let (seed, accounts, vote_pubkey, stake_pubkey, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();

        let mut zero_vote = accounts[&vote_pubkey].clone();
        zero_vote.set_lamports(0);
        cache.check_and_store(&vote_pubkey, &zero_vote, None, false);
        assert_eq!(cache.vote_account_count(), 0);
        assert_eq!(cache.delegated_stakes()[&vote_pubkey], 42);

        cache.check_and_store(&vote_pubkey, &accounts[&vote_pubkey], None, false);
        assert_eq!(cache.current_effective_vote_stakes()[&vote_pubkey], 42);

        let mut zero_stake = accounts[&stake_pubkey].clone();
        zero_stake.set_lamports(0);
        cache.check_and_store(&stake_pubkey, &zero_stake, None, false);
        assert_eq!(cache.stake_account_count(), 0);
        assert_eq!(cache.current_effective_vote_stakes()[&vote_pubkey], 0);
        assert!(!cache.delegated_stakes().contains_key(&vote_pubkey));

        cache.check_and_store(&stake_pubkey, &accounts[&stake_pubkey], None, false);
        let malformed_vote = AccountSharedData::new(1, 0, &solana_vote_program::id());
        cache.check_and_store(&vote_pubkey, &malformed_vote, None, false);
        assert_eq!(cache.vote_account_count(), 0);

        let malformed_stake =
            AccountSharedData::new(1, StakeStateV2::size_of(), &stake_program::id());
        cache.check_and_store(&stake_pubkey, &malformed_stake, None, false);
        assert_eq!(cache.stake_account_count(), 0);
        assert!(!cache.delegated_stakes().contains_key(&vote_pubkey));
    }

    #[test]
    fn stakes_redelegation_moves_effective_stake() {
        let (mut seed, mut accounts, vote_a, stake_pubkey, _) = one_stake_fixture(25);
        let vote_b = Pubkey::new_unique();
        let vote_b_account = vote_account(vote_b, 100);
        seed.vote_accounts
            .insert(vote_b, (0, vote_b_account.clone()));
        accounts.insert(vote_b, vote_b_account);
        let cache = load_cache(seed, &accounts).unwrap();

        let delegation_b = bootstrap_delegation(vote_b, 25);
        let redelegated_account = stake_account(delegation_b, 26);
        cache.check_and_store(&stake_pubkey, &redelegated_account, None, false);

        let effective = cache.current_effective_vote_stakes();
        assert_eq!(effective[&vote_a], 0);
        assert_eq!(effective[&vote_b], 25);
        assert!(!cache.delegated_stakes().contains_key(&vote_a));
        assert_eq!(cache.delegated_stakes()[&vote_b], 25);
        let (_, state) = &cache.stake_accounts()[&stake_pubkey];
        assert_eq!(state.delegation_ref(), Some(&delegation_b));
    }

    #[test]
    fn stakes_owner_change_preserves_agave_stale_cache_entry_quirk() {
        let (seed, accounts, vote_pubkey, stake_pubkey, _) = one_stake_fixture(42);
        let cache = load_cache(seed, &accounts).unwrap();
        let before_votes = cache.vote_accounts();
        let before_stakes = cache.stake_accounts();

        let other_owner = solana_system_program::id();
        cache.check_and_store(
            &vote_pubkey,
            &AccountSharedData::new(1, 0, &other_owner),
            None,
            false,
        );
        cache.check_and_store(
            &stake_pubkey,
            &AccountSharedData::new(1, 0, &other_owner),
            None,
            false,
        );

        // Pinned Agave dispatches only on the replacement's owner and therefore
        // does not evict either old cache entry when the owner changes.
        assert_eq!(cache.vote_accounts(), before_votes);
        assert_eq!(cache.stake_accounts(), before_stakes);
    }

    #[test]
    fn stakes_activation_updates_history_warmup_cooldown_and_vote_stakes() {
        let base_vote = Pubkey::new_unique();
        let warm_vote = Pubkey::new_unique();
        let cool_vote = Pubkey::new_unique();
        let base_stake = Pubkey::new_unique();
        let warm_stake = Pubkey::new_unique();
        let cool_stake = Pubkey::new_unique();

        let base_delegation = bootstrap_delegation(base_vote, 100);
        let warm_delegation = Delegation::new(&warm_vote, 100, 0);
        let mut cool_delegation = bootstrap_delegation(cool_vote, 80);
        cool_delegation.deactivation_epoch = 0;

        let vote_accounts = [
            (base_vote, (100, vote_account(base_vote, 1))),
            (warm_vote, (0, vote_account(warm_vote, 1))),
            (cool_vote, (80, vote_account(cool_vote, 1))),
        ];
        let stake_accounts = [
            (base_stake, stake_account(base_delegation, 101)),
            (warm_stake, stake_account(warm_delegation, 101)),
            (cool_stake, stake_account(cool_delegation, 81)),
        ];
        let seed = ReplayStakesSeed {
            vote_accounts: HashMap::from(vote_accounts.clone()),
            stake_delegations: vec![
                (base_stake, base_delegation),
                (warm_stake, warm_delegation),
                (cool_stake, cool_delegation),
            ],
            unused: 0,
            epoch: 0,
            stake_history: StakeHistory::default(),
        };
        let accounts = vote_accounts
            .into_iter()
            .map(|(pubkey, (_, account))| (pubkey, account))
            .chain(stake_accounts)
            .collect::<HashMap<_, _>>();
        let cache = load_cache(seed, &accounts).unwrap();

        let (history, votes, delegated) = cache.calculate_activated_stake(1, None, false);
        assert_eq!(
            history.get(0),
            Some(&StakeHistoryEntry {
                effective: 180,
                activating: 100,
                deactivating: 80,
            })
        );
        assert_eq!(votes[&base_vote].0, 100);
        assert_eq!(votes[&warm_vote].0, 45);
        assert_eq!(votes[&cool_vote].0, 35);
        assert_eq!(delegated[&warm_vote], 45);
        assert_eq!(delegated[&cool_vote], 35);

        let (_, new_rate_votes, _) = cache.calculate_activated_stake(1, Some(1), false);
        assert_eq!(new_rate_votes[&warm_vote].0, 16);
        assert_eq!(new_rate_votes[&cool_vote].0, 64);

        cache.activate_epoch(1, history, votes, delegated);
        assert_eq!(cache.epoch(), 1);
        assert_eq!(cache.current_effective_vote_stakes()[&warm_vote], 45);
        assert_eq!(cache.current_effective_vote_stakes()[&cool_vote], 35);

        let (history, votes, delegated) = cache.calculate_activated_stake(2, None, false);
        assert_eq!(
            history.get(1),
            Some(&StakeHistoryEntry {
                effective: 180,
                activating: 55,
                deactivating: 35,
            })
        );
        assert_eq!(votes[&warm_vote].0, 90);
        assert_eq!(votes[&cool_vote].0, 0);
        cache.activate_epoch(2, history, votes, delegated);
        assert_eq!(cache.current_effective_vote_stakes()[&warm_vote], 90);
        assert_eq!(cache.current_effective_vote_stakes()[&cool_vote], 0);
    }

    #[test]
    fn checkpoint_restores_crossed_epoch_and_owner_transition_exception() {
        let (seed, accounts, _vote_pubkey, stake_pubkey, _) = one_stake_fixture(42);
        let uninterrupted = load_cache(seed.clone(), &accounts).unwrap();

        let mut changed_stake = accounts[&stake_pubkey].clone();
        changed_stake.set_lamports(changed_stake.lamports() + 77);
        uninterrupted.check_and_store(&stake_pubkey, &changed_stake, None, false);
        uninterrupted.check_and_store(
            &stake_pubkey,
            &AccountSharedData::new(1, 0, &solana_system_program::id()),
            None,
            false,
        );
        let (history, votes, delegated) = uninterrupted.calculate_activated_stake(5, None, false);
        uninterrupted.activate_epoch(5, history.clone(), votes, delegated);
        let blob = uninterrupted.checkpoint_blob(99);

        let restored = load_cache(seed, &accounts).unwrap();
        restored.check_and_store(
            &stake_pubkey,
            &AccountSharedData::new(1, 0, &solana_system_program::id()),
            None,
            false,
        );
        assert_ne!(restored.stake_accounts(), uninterrupted.stake_accounts());
        restored
            .restore_checkpoint(&blob, 99, 5, &history, None, false)
            .unwrap();

        assert_eq!(restored.epoch(), uninterrupted.epoch());
        assert_eq!(restored.history(), uninterrupted.history());
        assert_eq!(restored.vote_accounts(), uninterrupted.vote_accounts());
        assert_eq!(restored.stake_accounts(), uninterrupted.stake_accounts());
        assert_eq!(
            restored.delegated_stakes(),
            uninterrupted.delegated_stakes()
        );
    }

    /// Remove-then-owner-transition regression: a seed member REMOVED by a
    /// zero-lamport (or malformed) same-owner write and then reused under an
    /// unrelated owner leaves a final durable image that — per the preserved
    /// agave stale-entry quirk — does not evict the reseeded manifest entry.
    /// The removal itself must therefore record an exception candidate so the
    /// checkpoint override repairs restart membership.
    #[test]
    fn checkpoint_restores_remove_then_owner_transition_history() {
        let (seed, accounts, vote_pubkey, stake_pubkey, _) = one_stake_fixture(42);
        let uninterrupted = load_cache(seed.clone(), &accounts).unwrap();

        // Live history: zero-lamport stake removal, malformed vote removal,
        // then both pubkeys reused under an unrelated owner.
        let mut zero_stake = accounts[&stake_pubkey].clone();
        zero_stake.set_lamports(0);
        uninterrupted.check_and_store(&stake_pubkey, &zero_stake, None, false);
        let malformed_vote = AccountSharedData::new(1, 0, &solana_vote_program::id());
        uninterrupted.check_and_store(&vote_pubkey, &malformed_vote, None, false);
        let other_owner = solana_system_program::id();
        let final_stake_image = AccountSharedData::new(5, 0, &other_owner);
        let final_vote_image = AccountSharedData::new(7, 0, &other_owner);
        uninterrupted.check_and_store(&stake_pubkey, &final_stake_image, None, false);
        uninterrupted.check_and_store(&vote_pubkey, &final_vote_image, None, false);
        assert_eq!(uninterrupted.vote_account_count(), 0);
        assert_eq!(uninterrupted.stake_account_count(), 0);
        let history = uninterrupted.history();
        let blob = uninterrupted.checkpoint_blob(99);

        // Restart: seed re-inserts both members; the final unrelated-owner
        // images do not evict them (agave quirk) — only the override repairs.
        let restored = load_cache(seed, &accounts).unwrap();
        restored.check_and_store(&stake_pubkey, &final_stake_image, None, false);
        restored.check_and_store(&vote_pubkey, &final_vote_image, None, false);
        assert_eq!(restored.vote_account_count(), 1);
        assert_eq!(restored.stake_account_count(), 1);
        restored
            .restore_checkpoint(&blob, 99, 4, &history, None, false)
            .unwrap();

        assert_eq!(restored.vote_accounts(), uninterrupted.vote_accounts());
        assert_eq!(restored.stake_accounts(), uninterrupted.stake_accounts());
        assert_eq!(
            restored.delegated_stakes(),
            uninterrupted.delegated_stakes()
        );
    }

    #[test]
    fn checkpoint_rejects_wrong_slot_epoch_history_and_manifest() {
        let (seed, accounts, _, _, _) = one_stake_fixture(42);
        let cache = load_cache(seed.clone(), &accounts).unwrap();
        let history = cache.history();
        let blob = cache.checkpoint_blob(7);

        assert!(
            cache
                .restore_checkpoint(&blob, 8, 4, &history, None, false)
                .unwrap_err()
                .contains("slot")
        );
        assert!(
            cache
                .restore_checkpoint(&blob, 7, 5, &history, None, false)
                .unwrap_err()
                .contains("epoch")
        );
        let mut other_history = history.clone();
        other_history.add(3, StakeHistoryEntry::default());
        assert!(
            cache
                .restore_checkpoint(&blob, 7, 4, &other_history, None, false)
                .unwrap_err()
                .contains("StakeHistory")
        );

        let mut other_seed = seed;
        other_seed.unused += 1;
        let other = load_cache(other_seed, &accounts).unwrap();
        assert!(
            other
                .restore_checkpoint(&blob, 7, 4, &history, None, false)
                .unwrap_err()
                .contains("fingerprint")
        );
    }
}
