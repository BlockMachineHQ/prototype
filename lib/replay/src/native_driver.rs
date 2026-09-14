//! Serial native replay integration: exact window originals -> ledger -> Bank -> policy.
//!
//! Transfer exclusive ownership of the ledger and root here; retain no separately
//! opened ledger writer or mutable Bank/backend handles. No ledger/coordinator or
//! Bank mutation handle is exported. Root block ID must come from authenticated
//! bootstrap metadata (`Bank::block_id`), never a bank hash or guessed zero.
//!
//! Native Rayon or installed-scheduler execution shares bounded persistent
//! vote/status collectors fenced only after native execution and verification.
//! Authorized duplicate replacement and exact ledger pruning follow native Bank
//! retirement; checkpoint handoff consumes the driver.
//! Payload limits bound copies/retained originals, not RocksDB amplification or RSS.
//! After admission begins, any error/unwind is terminal, including policy/event
//! failures after native execution. A terminal driver cannot publish or root.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
};

use bm_shred::{
    EpochStakeCatalog,
    window::{CompletedSlotVersion, RepairSelection, ShredWindow, WindowError},
};
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;
use solana_ledger::blockstore::{Blockstore, BlockstoreError, blockstore_purge::PurgeType};
use solana_ledger::blockstore_processor::TransactionStatusMessage;
use solana_pubkey::Pubkey;
use solana_runtime::{
    bank::{Bank, FrozenExternalAccountPin},
    vote_sender_types::ReplayVoteMessage,
};
use solana_svm::transaction_commit_result::TransactionCommitResultExtensions;
use solana_vote::vote_parser::ParsedVote;
use thiserror::Error;

use crate::{
    commitment::CommitmentTracker,
    native::{FrozenBankIdentity, NativeReplay, NativeReplayError, ReplayNotifications},
    native_ingress::{NativeIngress, NativeIngressError},
    shadow::native_policy::{
        NativeInvalidationAuthorization, NativePolicy, NativePolicyError, NativeRootAuthorization,
        epoch_stake_context,
    },
};

#[path = "native_notifications.rs"]
mod notifications;
use notifications::NativeNotifications;

#[derive(Clone, Copy, Debug)]
pub enum NativeExecution {
    Rayon,
    /// Handler count for the production pool. Verification still uses the
    /// caller's Rayon pool. Native cache/pooling policy is unchanged.
    Unified {
        handlers: NonZeroUsize,
    },
}

pub struct NativeDriverLimits {
    /// Root plus retained candidate Banks and pending replacement positions
    /// (also the policy registry limit). Separately caps retained duplicate-repair
    /// targets and feed-side retired-version exclusions.
    pub banks: NonZeroUsize,
    pub slot_bytes: NonZeroUsize,
    /// Retained original payloads admitted by this driver (not preexisting
    /// ledger bytes). Refunded only after successful exact ledger pruning.
    pub ledger_payload_bytes: NonZeroUsize,
    /// Message count for each native vote/status channel, drained during joins.
    pub vote_channel: NonZeroUsize,
    /// Independent caps on consensus message hashes (including unmatched halves)
    /// and successful parser-accepted status votes retained per replay.
    /// Also the independent cap on parked verified-gossip (voter, slot, hash) keys.
    pub vote_transactions: NonZeroUsize,
    /// Distinct authenticated epoch contexts. Retired only below all retained
    /// native Bank epoch caches and the commitment applied-floor epoch.
    pub epoch_contexts: NonZeroUsize,
}

#[derive(Debug, Error)]
pub enum NativeDriverError {
    #[error("native driver is terminal after an interrupted or failed operation")]
    Terminal,
    #[error("native driver admission budget exhausted")]
    Capacity,
    #[error("exact native parent, original version or block ID differs")]
    Identity,
    #[error("bootstrap requires a frozen native TowerBFT root with an authenticated block ID")]
    Bootstrap,
    #[error("native vote stream overflowed, was invalid, or failed BankId/hash correlation")]
    Notifications,
    #[error("queued root proposal is stale")]
    StaleRoot,
    #[error("queued duplicate replacement authorization is stale")]
    StaleReplacement,
    #[error("native frozen Bank has no external read-only account pin")]
    NoExternalPin,
    #[error(transparent)]
    Ledger(#[from] BlockstoreError),
    #[error("root oracle authorization refused: {0}")]
    Oracle(String),
    #[error(transparent)]
    Window(#[from] WindowError),
    #[error(transparent)]
    Ingress(#[from] NativeIngressError),
    #[error(transparent)]
    Replay(#[from] NativeReplayError),
    #[error(transparent)]
    Policy(#[from] NativePolicyError),
}

/// Only produced after native execution AND verification and policy admission.
/// Votes are native-parser transaction attestations from an exclusive serial
/// status-channel attempt, bound to the successful result's exact BankId.
/// The consumer must retain this source identity/lineage when
/// feeding an oracle; gossip and landed vote-account hashes cannot substitute.
pub struct NativeExecutedSlot {
    pub originals: CompletedSlotVersion,
    pub bank: FrozenBankIdentity,
    pub votes: Vec<ParsedVote>,
}

/// Explicit replacement selection, bound to exact bank lifetimes and original
/// shreds. Revalidated before retirement; the resulting frozen hash is checked
/// against commitment evidence before policy admission or publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeReplacementAuthorization {
    pub invalidation: NativeInvalidationAuthorization,
    pub parent: FrozenBankIdentity,
    pub originals: CompletedSlotVersion,
}

struct PendingReplacement {
    hash: Hash,
    parent: FrozenBankIdentity,
    originals: CompletedSlotVersion,
}

/// Required external oracle boundary. Implement against executed-vote evidence
/// on the *entire exact source lineage*. Missing source captures or epoch inputs
/// must Defer. Threshold attestations may remain pending, with retention age-outs
/// explicitly accounted by the oracle; concrete mismatches must return Err.
/// No implementation/default bypass is supplied.
/// Called synchronously under exclusive driver ownership immediately before
/// policy reauthorization and native storage-root application. Oracle evidence
/// must stay stable for this call; this is not a checkpoint or clean-store grant.
pub trait NativeRootOracle {
    fn authorize(
        &mut self,
        proposal: &NativeRootAuthorization,
    ) -> Result<NativeOracleDecision, String>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum NativeOracleDecision {
    Defer,
    Authorize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum NativeRootApplication {
    Deferred,
    Applied,
}

/// Owned, read-only publication data from one exact frozen native lifetime.
/// The account pin survives Bank retirement under the backend's bounded-view
/// contract. It grants neither Bank mutation nor clean-checkpoint authority.
pub struct NativeBankProjection {
    pub bank: FrozenBankIdentity,
    pub parent_slot: u64,
    pub block_id: Hash,
    pub block_height: u64,
    pub capitalization: u64,
    pub last_blockhash: Hash,
    pub accounts: FrozenExternalAccountPin,
    pub recency: NativeBankRecency,
}

pub(crate) struct NativeBankSelections {
    pub processed: FrozenBankIdentity,
    pub confirmed_slot: Option<u64>,
    pub confirmed_bank: Option<FrozenBankIdentity>,
    pub attested: Option<Hash>,
    pub finalized: Option<FrozenBankIdentity>,
}

/// Read-only native recency authority. Retains the exact frozen Bank (and its
/// native resources) until the last serving snapshot drops; exports no Bank handle.
pub struct NativeBankRecency(Arc<Bank>);

impl NativeBankRecency {
    pub fn is_blockhash_valid(&self, hash: &Hash) -> bool {
        self.0.is_blockhash_valid(hash)
    }

    pub fn last_valid_block_height(&self, hash: &Hash) -> Option<u64> {
        self.0.get_blockhash_last_valid_block_height(hash)
    }
}

impl NativeBankProjection {
    pub(crate) fn from_frozen(bank: Arc<Bank>) -> Result<Self, NativeDriverError> {
        let identity = FrozenBankIdentity::of(&bank).ok_or(NativeDriverError::Identity)?;
        Ok(Self {
            bank: identity,
            parent_slot: bank.parent_slot(),
            block_id: bank.block_id().ok_or(NativeDriverError::Identity)?,
            block_height: bank.block_height(),
            capitalization: bank.capitalization(),
            last_blockhash: bank.last_blockhash(),
            accounts: bank
                .frozen_external_account_pin()
                .ok_or(NativeDriverError::NoExternalPin)?,
            recency: NativeBankRecency(bank),
        })
    }
}

pub struct NativeDriver {
    ledger: Blockstore,
    replay: NativeReplay,
    // Declaration order matters: native pool/senders drop before collectors.
    notifications: NativeNotifications,
    uses_scheduler: bool,
    ingress: NativeIngress,
    policy: NativePolicy,
    commitment: CommitmentTracker,
    catalog: EpochStakeCatalog,
    retained: HashMap<u64, FrozenBankIdentity>,
    limits: NativeDriverLimits,
    ledger_bytes: usize,
    ledger_payloads: HashMap<u64, usize>,
    // Verified gossip waiting for its exact frozen hash. The transaction cap
    // also bounds this set; overflow refuses before commitment/policy mutation.
    gossip: HashSet<(Pubkey, u64, Hash)>,
    // Each pending target reserves one Bank admission position. Retain only the
    // selected input, not an additional copy of every dumped descendant identity.
    replacements: BTreeMap<u64, PendingReplacement>,
    // Keep attested descendant targets after their executable branch retires.
    // No shred tag is guessed from these bank hashes. Bounded by banks as a
    // separate metadata allowance, retired with roots or a matching freeze.
    duplicate_repairs: BTreeMap<u64, Hash>,
    terminal: bool,
}

impl NativeDriver {
    /// `ledger` must be the caller's classified, compatible native ledger; this
    /// constructor neither reopens runtime stores nor authorizes their reuse.
    pub fn new(
        root: Bank,
        ledger: Blockstore,
        limits: NativeDriverLimits,
    ) -> Result<Self, NativeDriverError> {
        Self::new_with_execution(root, ledger, limits, NativeExecution::Rayon)
    }

    pub fn new_with_execution(
        root: Bank,
        ledger: Blockstore,
        limits: NativeDriverLimits,
        execution: NativeExecution,
    ) -> Result<Self, NativeDriverError> {
        if !root.is_frozen()
            || root.block_id().is_none()
            || root
                .feature_set
                .is_active(&agave_feature_set::alpenglow::id())
        {
            return Err(NativeDriverError::Bootstrap);
        }
        let catalog = EpochStakeCatalog::new(root.epoch_schedule().clone());
        if root.epoch_stakes_map().len() > limits.epoch_contexts.get() {
            return Err(NativeDriverError::Capacity);
        }
        for &epoch in root.epoch_stakes_map().keys() {
            catalog
                .publish(epoch_stake_context(&root, epoch)?)
                .map_err(NativePolicyError::from)?;
        }
        let identity = FrozenBankIdentity::of(&root).ok_or(NativeDriverError::Bootstrap)?;
        let notifications =
            NativeNotifications::new(limits.vote_channel.get(), limits.vote_transactions.get())?;
        let replay = match execution {
            NativeExecution::Rayon => NativeReplay::from_root(root, limits.banks)?,
            NativeExecution::Unified { handlers } => {
                let scheduler = solana_unified_scheduler_pool::DefaultSchedulerPool::new(
                    Some(handlers.get()),
                    Some(0),
                    Some(notifications.statuses().clone()),
                    Some(notifications.votes().clone()),
                    None,
                );
                NativeReplay::from_root_with_scheduler(root, limits.banks, scheduler)?
            }
        };
        let policy = NativePolicy::new(&replay, limits.banks)?;
        Ok(Self {
            ledger,
            replay,
            notifications,
            uses_scheduler: matches!(execution, NativeExecution::Unified { .. }),
            policy,
            ingress: NativeIngress::new(limits.slot_bytes.get()),
            commitment: CommitmentTracker::new(identity.slot, catalog.clone()),
            duplicate_repairs: BTreeMap::new(),
            catalog,
            retained: HashMap::from([(identity.slot, identity)]),
            limits,
            ledger_bytes: 0,
            ledger_payloads: HashMap::new(),
            gossip: HashSet::new(),
            replacements: BTreeMap::new(),
            terminal: false,
        })
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal
    }

    fn ready(&self) -> Result<(), NativeDriverError> {
        if self.terminal {
            Err(NativeDriverError::Terminal)
        } else {
            Ok(())
        }
    }

    pub fn root(&self) -> Result<FrozenBankIdentity, NativeDriverError> {
        self.ready()?;
        self.retained
            .get(&self.replay.root())
            .copied()
            .ok_or(NativeDriverError::Identity)
    }

    pub fn project_bank(
        &self,
        identity: FrozenBankIdentity,
    ) -> Result<NativeBankProjection, NativeDriverError> {
        self.ready()?;
        let bank = self.exact_bank(identity)?;
        NativeBankProjection::from_frozen(bank)
    }

    pub(crate) fn bank_selections(&self) -> Result<NativeBankSelections, NativeDriverError> {
        let root = self.root()?;
        let processed = self
            .retained
            .get(&self.policy.tower().processed_slot())
            .copied()
            .unwrap_or(root);
        let confirmed_slot = self.commitment.confirmed_slot();
        let confirmed_bank = confirmed_slot.and_then(|slot| self.retained.get(&slot).copied());
        let attested = confirmed_slot.and_then(|slot| self.commitment.confirmed_hash(slot));
        // Native local/Tower rooting is not cluster finalized commitment. Only
        // the exact supermajority slot on the applied rooted lineage qualifies;
        // an unavailable historical Bank never aliases today's account image.
        let finalized_slot = self.commitment.supermajority_root();
        let finalized = if finalized_slot <= root.slot && self.ledger.is_root(finalized_slot) {
            self.commitment.root_source_bank().and_then(|source| {
                let source_id = self
                    .retained
                    .get(&source.0)
                    .filter(|id| id.hash == source.1)?;
                let source_bank = self.exact_bank(*source_id).ok()?;
                if source_bank.slot() != root.slot
                    && !source_bank.ancestors.contains_key(&root.slot)
                {
                    return None;
                }
                self.retained.get(&finalized_slot).copied()
            })
        } else {
            None
        };
        Ok(NativeBankSelections {
            processed,
            confirmed_slot,
            confirmed_bank,
            attested,
            finalized,
        })
    }

    pub(crate) fn visible_confirmations(&self) -> impl Iterator<Item = (u64, Hash)> + '_ {
        self.commitment
            .confirmed_entries()
            .filter(|(slot, _)| self.retained.contains_key(slot))
    }

    pub fn propose_replacement(
        &self,
        stale: FrozenBankIdentity,
        replacement_hash: Hash,
        parent: FrozenBankIdentity,
        originals: CompletedSlotVersion,
    ) -> Result<NativeReplacementAuthorization, NativeDriverError> {
        self.ready()?;
        let invalidation = self.policy.authorize_invalidation(
            &self.replay,
            &self.commitment,
            stale,
            replacement_hash,
        )?;
        let parent_bank = self.exact_bank(parent)?;
        self.policy.validate_replacement_parent(
            &self.replay,
            &self.commitment,
            parent,
            stale.slot,
        )?;
        if originals.slot != stale.slot
            || originals.parent_slot != parent.slot
            || parent.slot >= stale.slot
            || parent.slot < self.replay.root()
            || parent_bank.block_id() != Some(originals.parent_block_id)
            || self.replacements.contains_key(&stale.slot)
        {
            return Err(NativeDriverError::Identity);
        }
        for id in &invalidation.retired {
            self.exact_bank(*id)?;
            if self.ledger.is_root(id.slot) {
                return Err(NativePolicyError::Confirmation(id.slot).into());
            }
        }
        let new_repairs = invalidation
            .retired
            .iter()
            .filter(|id| {
                !self.duplicate_repairs.contains_key(&id.slot)
                    && self.commitment.duplicate_hash(id.slot).is_some()
            })
            .count();
        if self.duplicate_repairs.len().saturating_add(new_repairs) > self.limits.banks.get() {
            return Err(NativeDriverError::Capacity);
        }
        Ok(NativeReplacementAuthorization {
            invalidation,
            parent,
            originals,
        })
    }

    /// Synchronous, exclusive, revalidated retirement. Standalone users must
    /// retire their exact external captures as well; NativeFeed coordinates the
    /// oracle/window handoff. Failure after the first side effect is terminal.
    pub fn retire_replacement(
        &mut self,
        proposal: &NativeReplacementAuthorization,
    ) -> Result<(), NativeDriverError> {
        self.ready()?;
        if self.propose_replacement(
            proposal.invalidation.stale,
            proposal.invalidation.replacement_hash,
            proposal.parent,
            proposal.originals,
        )? != *proposal
        {
            return Err(NativeDriverError::StaleReplacement);
        }
        self.terminal = true;
        for id in &proposal.invalidation.retired {
            if let Some(hash) = self.commitment.duplicate_hash(id.slot) {
                self.duplicate_repairs.insert(id.slot, hash);
            }
            self.replay.discard_leaf(&self.ledger, *id)?;
            self.retained.remove(&id.slot);
            self.purge_retired_slot(id.slot)?;
        }
        self.policy
            .note_invalidated(&self.replay, &proposal.invalidation)?;
        self.replacements
            .retain(|_, pending| !proposal.invalidation.retired.contains(&pending.parent));
        // These are parked gossip inputs, not the HSF's protocol vote history.
        self.gossip.retain(|(_, slot, hash)| {
            !proposal
                .invalidation
                .retired
                .iter()
                .any(|id| (id.slot, id.hash) == (*slot, *hash))
        });
        self.replacements.insert(
            proposal.originals.slot,
            PendingReplacement {
                hash: proposal.invalidation.replacement_hash,
                parent: proposal.parent,
                originals: proposal.originals,
            },
        );
        self.terminal = false;
        Ok(())
    }

    pub(crate) fn exact_bank(
        &self,
        identity: FrozenBankIdentity,
    ) -> Result<Arc<Bank>, NativeDriverError> {
        if self.retained.get(&identity.slot) != Some(&identity) {
            return Err(NativeDriverError::Identity);
        }
        self.replay
            .bank_exact(identity)
            .ok_or(NativeDriverError::Identity)
    }

    /// Build a fresh repair projection from exact native lifetimes and window
    /// generations. `originals` must cover every retained non-root Bank exactly
    /// once. Repair refresh does not select/vote or apply a consensus root.
    pub(crate) fn repair_selection(
        &mut self,
        window: &ShredWindow,
        originals: &[(FrozenBankIdentity, CompletedSlotVersion)],
    ) -> Result<RepairSelection, NativeDriverError> {
        self.ready()?;
        let root = self.root()?;
        if window.root() != root.slot
            || originals.len()
                != self
                    .retained
                    .keys()
                    .filter(|&&slot| slot > root.slot)
                    .count()
        {
            return Err(NativeDriverError::Identity);
        }
        let mut versions = BTreeMap::new();
        for &(identity, original) in originals {
            let bank = self.exact_bank(identity)?;
            if identity.slot <= root.slot
                || original.slot != identity.slot
                || bank.block_id() != Some(original.block_id)
                || bank.parent_slot() != original.parent_slot
                || bank.parent().and_then(|parent| parent.block_id())
                    != Some(original.parent_block_id)
                || versions.contains_key(&identity.slot)
            {
                return Err(NativeDriverError::Identity);
            }
            let version = window
                .repair_version(identity.slot, original.version_tag)
                .ok_or(NativeDriverError::Identity)?;
            versions.insert(identity.slot, (identity, version));
        }
        self.terminal = true;
        self.policy
            .refresh_validity(&self.replay, &self.commitment)?;
        let selector = self.policy.selector();
        let hsf = selector.hsf();
        let mut selection = RepairSelection {
            root: root.slot,
            confirmed_chain: vec![root.slot],
            duplicate_repairs: self.duplicate_repairs.clone(),
            ..Default::default()
        };
        for (&slot, &(identity, version)) in &versions {
            let key = (slot, identity.hash);
            let valid = hsf.is_candidate(&key).ok_or(NativeDriverError::Identity)?;
            if !valid {
                selection.invalid_versions.insert((slot, version));
            }
            let local = hsf.is_duplicate_confirmed(&key) == Some(true);
            if local && valid {
                selection.versions.insert(slot, version);
            }
            // Never map an attested bank hash to a guessed shred/Merkle tag.
            if let Some(hash) = self.commitment.duplicate_hash(slot) {
                if hash != identity.hash && !local {
                    selection.duplicate_repairs.insert(slot, hash);
                } else if hash == identity.hash {
                    selection.duplicate_repairs.remove(&slot);
                }
            }
        }
        let best = selector.best();
        let mut cursor = *self
            .retained
            .get(&best.0)
            .filter(|id| id.hash == best.1)
            .ok_or(NativeDriverError::Identity)?;
        let mut path = Vec::new();
        while cursor != root {
            if path.len() >= self.limits.banks.get() {
                return Err(NativeDriverError::Identity);
            }
            path.push(cursor);
            cursor = self
                .exact_bank(cursor)?
                .parent()
                .and_then(|parent| FrozenBankIdentity::of(&parent))
                .ok_or(NativeDriverError::Identity)?;
        }
        let mut confirmed_prefix = true;
        for identity in path.into_iter().rev() {
            let key = (identity.slot, identity.hash);
            if hsf.is_candidate(&key) != Some(true) {
                break;
            }
            let &(mapped, version) = versions
                .get(&identity.slot)
                .ok_or(NativeDriverError::Identity)?;
            if mapped != identity {
                return Err(NativeDriverError::Identity);
            }
            selection.versions.insert(identity.slot, version);
            confirmed_prefix &= hsf.is_duplicate_confirmed(&key) == Some(true);
            if confirmed_prefix {
                selection.confirmed_chain.push(identity.slot);
            }
        }
        self.terminal = false;
        Ok(selection)
    }

    /// Immutable consensus stakes from an exact native Bank, for oracle/bridge
    /// consumers. No mutable catalog or native Bank handle escapes.
    pub fn epoch_stakes(
        &self,
        identity: FrozenBankIdentity,
        epoch: u64,
    ) -> Result<bm_shred::EpochStakeContext, NativeDriverError> {
        self.ready()?;
        Ok(epoch_stake_context(
            self.exact_bank(identity)?.as_ref(),
            epoch,
        )?)
    }

    /// Input must already have passed transaction signature verification and the
    /// voted epoch's authorized-voter signer check. This is gossip switch-proof
    /// and commitment evidence, never executed oracle evidence or a landed root.
    /// Returns false for stale/unsupported/zero-stake input. Unknown hashes park
    /// within a fixed bound until their exact Bank freezes; conflicts still tally.
    pub fn observe_verified_gossip(
        &mut self,
        voter: Pubkey,
        slot: u64,
        hash: Hash,
    ) -> Result<bool, NativeDriverError> {
        self.ready()?;
        let root = self.root()?.slot;
        if slot < root {
            return Ok(false);
        }
        let Some(context) = self.catalog.for_slot(slot) else {
            return Ok(false);
        };
        if context.stakes().get(&voter).copied().unwrap_or(0) == 0 {
            return Ok(false);
        }
        let key = (voter, slot, hash);
        let frozen = self
            .retained
            .get(&slot)
            .copied()
            .filter(|bank| bank.hash == hash);
        if slot > root
            && frozen.is_none()
            && !self.gossip.contains(&key)
            && self.gossip.len() >= self.limits.vote_transactions.get()
        {
            return Err(NativeDriverError::Capacity);
        }
        self.terminal = true;
        let (_, outcome) = self.commitment.observe_vote_with_outcome(voter, slot, hash);
        if self.commitment.evidence_failed()
            || self.commitment.conflicting_duplicate_confirmed().is_some()
        {
            return Err(NativePolicyError::Evidence.into());
        }
        // Commitment owns the bounded future horizon. A rejected input must not
        // allocate parking state or become a switch proof. Match the pinned
        // listener's is_gossip_vote && is_new && stake > 0 forwarding gate.
        if !outcome.counted {
            self.terminal = false;
            return Ok(false);
        }
        // BM retains commitment evidence at the applied boundary to detect late
        // conflicts. Native gossip switch proofs, in contrast, require slot > root.
        if slot == root {
            self.terminal = false;
            return Ok(true);
        }
        if let Some(identity) = frozen {
            self.policy
                .observe_frozen_gossip(&self.replay, voter, identity)?;
        } else {
            self.gossip.insert(key);
        }
        self.terminal = false;
        Ok(true)
    }

    /// Consume admission/policy ownership, explicitly discard unrooted leaves
    /// deepest first, then let NativeReplay join scheduler ownership. The returned
    /// root is for the checkpoint serializer, not a clean-store receipt.
    pub fn into_checkpoint_root(
        mut self,
        identity: FrozenBankIdentity,
    ) -> Result<Arc<Bank>, NativeDriverError> {
        self.ready()?;
        if self.root()? != identity {
            return Err(NativeDriverError::Identity);
        }
        self.terminal = true;
        let mut descendants: Vec<_> = self
            .retained
            .values()
            .copied()
            .filter(|bank| bank.slot > identity.slot)
            .collect();
        // Native admission requires parent.slot < child.slot, including skipped
        // slots. Descending slots is therefore a reverse topological ordering.
        descendants.sort_unstable_by_key(|bank| std::cmp::Reverse(bank.slot));
        for bank in descendants {
            self.replay.discard_leaf(&self.ledger, bank)?;
            self.retained.remove(&bank.slot);
            // Native clear_unconfirmed_slot deliberately leaves orphan metadata
            // for repair. A checkpoint restart uses strict fresh admission, so
            // remove that metadata only AFTER native leaf/account cleanup.
            self.purge_retired_slot(bank.slot)?;
        }
        let bank = self.replay.into_checkpoint_root(identity)?;
        self.notifications.shutdown()?;
        Ok(bank)
    }

    /// Real leader identity AND vote address and network shred version are
    /// mandatory caller inputs from the authenticated schedule/network context.
    /// Missing exports defer. Wrong parent/version and capacity refuse before
    /// ledger mutation. Retries after admission are never automatic.
    pub fn replay_window(
        &mut self,
        window: &ShredWindow,
        expected: CompletedSlotVersion,
        parent: FrozenBankIdentity,
        leader: SlotLeader,
        shred_version: u16,
        pool: &rayon::ThreadPool,
    ) -> Result<Option<NativeExecutedSlot>, NativeDriverError> {
        self.ready()?;
        if let Some(selected) = self.replacements.get(&expected.slot) {
            if selected.originals != expected || selected.parent != parent {
                return Err(NativeDriverError::Identity);
            }
            if self.commitment.evidence_failed()
                || self.commitment.conflicting_duplicate_confirmed().is_some()
                || self.commitment.duplicate_hash(expected.slot) != Some(selected.hash)
            {
                return Err(NativePolicyError::Evidence.into());
            }
            self.policy.validate_replacement_parent(
                &self.replay,
                &self.commitment,
                parent,
                expected.slot,
            )?;
        }
        let parent_bank = self
            .replay
            .bank_exact(parent)
            .ok_or(NativeDriverError::Identity)?;
        if self.retained.get(&parent.slot) != Some(&parent)
            || parent.slot < self.replay.root()
            || expected.parent_slot != parent.slot
            || expected.slot <= parent.slot
            || parent_bank.block_id() != Some(expected.parent_block_id)
            || self.retained.contains_key(&expected.slot)
        {
            return Err(NativeDriverError::Identity);
        }
        drop(parent_bank);
        if self.retained.len() + self.replacements.len()
            - usize::from(self.replacements.contains_key(&expected.slot))
            >= self.limits.banks.get()
        {
            return Err(NativeDriverError::Capacity);
        }
        let remaining = self.limits.ledger_payload_bytes.get() - self.ledger_bytes;
        if remaining == 0 {
            return Err(NativeDriverError::Capacity);
        }
        let Some(export) = window.export_slot_version(
            expected.slot,
            expected.version_tag,
            self.limits.slot_bytes.get().min(remaining),
        )?
        else {
            return Ok(None);
        };
        if export.identity != expected {
            return Err(NativeDriverError::Identity);
        }
        // Everything after this point may have native/policy side effects.
        self.terminal = true;
        self.ingress.admit(
            &mut self.ledger,
            &export,
            expected,
            &leader.id,
            shred_version,
        )?;
        let payload_bytes = export
            .shreds
            .iter()
            .map(|s| s.payload().len())
            .sum::<usize>();
        self.ledger_bytes += payload_bytes;
        self.ledger_payloads.insert(expected.slot, payload_bytes);
        self.notifications.begin(expected.slot)?;
        let result = self.replay.replay_child(
            &self.ledger,
            expected.slot,
            parent,
            leader,
            shred_version,
            pool,
            Some(0),
            ReplayNotifications {
                votes: Some(self.notifications.votes()),
                transactions: Some(self.notifications.statuses()),
                ..Default::default()
            },
        );
        // Native execution and verification have both completed. A collector
        // fence drains every queued message even though pool senders stay live.
        // On unwind no fence/publication occurs; collectors keep draining until
        // native pool destruction, before their own teardown in field order.
        let capture = self.notifications.fence();
        let result = result?;
        let (votes, statuses) = capture?;
        let identity = FrozenBankIdentity::of(&result.bank).ok_or(NativeDriverError::Identity)?;
        if self
            .replacements
            .get(&expected.slot)
            .is_some_and(|selected| identity.hash != selected.hash)
        {
            return Err(NativePolicyError::ReplacementEvidence.into());
        }
        if result.used_scheduler != self.uses_scheduler
            || identity.slot != expected.slot
            || result.bank.block_id() != Some(expected.block_id)
            || result
                .bank
                .feature_set
                .is_active(&agave_feature_set::alpenglow::id())
        {
            return Err(NativeDriverError::Identity);
        }
        let votes = votes.finish(identity)?;
        let oracle_votes = statuses.finish(identity)?;
        // Candidate epoch caches are fork-local. In particular E+1/E+2 may
        // differ in stake or authorized voter across candidates. Only successful
        // root application may extend the shared commitment/gossip authority.
        self.policy.admit(&self.replay, identity)?;
        for &(voter, slot, hash) in &self.gossip {
            if (slot, hash) == (identity.slot, identity.hash) {
                self.policy
                    .observe_frozen_gossip(&self.replay, voter, identity)?;
            }
        }
        self.gossip
            .retain(|(_, slot, hash)| (*slot, *hash) != (identity.slot, identity.hash));
        self.commitment.note_frozen(identity.slot);
        for (voter, vote, _, _) in &votes {
            if let Some(slot) = vote.last_voted_slot() {
                self.commitment.observe_vote(*voter, slot, vote.hash());
            }
        }
        if self.commitment.evidence_failed()
            || self.commitment.conflicting_duplicate_confirmed().is_some()
        {
            return Err(NativePolicyError::Evidence.into());
        }
        self.retained.insert(identity.slot, identity);
        self.replacements.remove(&identity.slot);
        if self.duplicate_repairs.get(&identity.slot) == Some(&identity.hash) {
            self.duplicate_repairs.remove(&identity.slot);
        }
        self.terminal = false;
        Ok(Some(NativeExecutedSlot {
            originals: expected,
            bank: identity,
            votes: oracle_votes,
        }))
    }

    pub fn select(&mut self) -> Result<Option<FrozenBankIdentity>, NativeDriverError> {
        self.ready()?;
        self.terminal = true;
        let selected = self.policy.select(&self.replay, &mut self.commitment)?;
        self.terminal = false;
        Ok(selected)
    }

    /// A policy proposal alone conveys NO oracle or storage authorization.
    pub fn propose_root(&mut self) -> Result<Option<NativeRootAuthorization>, NativeDriverError> {
        self.ready()?;
        self.terminal = true;
        let proposal = self.policy.authorize_root(&self.replay, &self.commitment)?;
        self.terminal = false;
        Ok(proposal)
    }

    pub fn apply_root(
        &mut self,
        proposal: &NativeRootAuthorization,
        oracle: &mut impl NativeRootOracle,
    ) -> Result<NativeRootApplication, NativeDriverError> {
        self.ready()?;
        if proposal
            .source_lineage
            .iter()
            .any(|id| self.exact_bank(*id).is_err())
        {
            return Err(NativeDriverError::StaleRoot);
        }
        if self.propose_root()?.as_ref() != Some(proposal) {
            return Err(NativeDriverError::StaleRoot);
        }
        let root_bank = self.exact_bank(proposal.root)?;
        // Predict precisely the native retained set for the pruning floor
        // (BankForks::get_non_rooted, pinned 54461e5). Preflight is read-only and
        // precedes oracle, ledger and account-root side effects.
        let mut oldest_epoch = root_bank.epoch();
        for identity in self.retained.values() {
            let bank = self.exact_bank(*identity)?;
            let keep = identity.slot == proposal.root.slot
                || bank.ancestors.contains_key(&proposal.root.slot)
                || (identity.slot < proposal.root.slot
                    && identity.slot >= proposal.supermajority_root
                    && root_bank.ancestors.contains_key(&identity.slot));
            if keep && let Some(epoch) = bank.epoch_stakes_map().keys().min() {
                oldest_epoch = oldest_epoch.min(*epoch);
            }
        }
        let root_contexts = self.prepare_root_epochs(&root_bank, oldest_epoch)?;
        drop(root_bank);
        // Only missing evidence defers. Oracle failure/unwind is terminal.
        self.terminal = true;
        if oracle
            .authorize(proposal)
            .map_err(NativeDriverError::Oracle)?
            == NativeOracleDecision::Defer
        {
            self.terminal = false;
            return Ok(NativeRootApplication::Deferred);
        }
        if self
            .policy
            .authorize_root(&self.replay, &self.commitment)?
            .as_ref()
            != Some(proposal)
        {
            return Err(NativeDriverError::StaleRoot);
        }
        // Pin 54461e5 votor/root_utils::check_and_handle_new_root: capture
        // parents before squash; mark ledger roots before BankForks publication.
        // No numeric slot range (which could include competing forks) is rooted.
        let root_bank = self.exact_bank(proposal.root)?;
        let mut rooted_slots: Vec<_> = root_bank.parents().iter().map(|bank| bank.slot()).collect();
        rooted_slots.push(root_bank.slot());
        drop(root_bank);
        self.ledger.set_roots(rooted_slots.iter())?;
        self.replay
            .apply_selected_bank(proposal.root, Some(proposal.supermajority_root))?;
        // The private catalog has not changed since preflight. Keep the same
        // shared catalog object used by commitment, publishing only now that
        // native storage/BankForks root application has succeeded.
        self.catalog.prune_below(oldest_epoch);
        for context in root_contexts {
            self.catalog
                .publish(context)
                .map_err(NativePolicyError::from)?;
        }
        self.ledger.slots_stats.mark_rooted(proposal.root.slot);
        self.policy.note_applied_root(&self.replay, proposal.root)?;
        self.commitment.note_applied_root(proposal.root.slot);
        self.retained
            .retain(|_, identity| self.replay.bank_exact(*identity).is_some());
        self.replacements.retain(|slot, plan| {
            *slot > proposal.root.slot && self.retained.get(&plan.parent.slot) == Some(&plan.parent)
        });
        self.duplicate_repairs
            .retain(|slot, _| *slot > proposal.root.slot);
        self.gossip
            .retain(|(_, slot, _)| *slot >= proposal.root.slot);
        self.prune_ledger()?;
        self.terminal = false;
        Ok(NativeRootApplication::Applied)
    }

    /// Stage a root's native contexts without publishing a candidate into the
    /// shared catalog. Existing root-authoritative epochs are immutable, including
    /// authorized-voter identity. Account for retirement before checking capacity.
    fn prepare_root_epochs(
        &self,
        root: &Bank,
        oldest_epoch: u64,
    ) -> Result<Vec<bm_shred::EpochStakeContext>, NativeDriverError> {
        let current = self.catalog.snapshot();
        let mut count = current
            .keys()
            .filter(|epoch| **epoch >= oldest_epoch)
            .count();
        let mut contexts = Vec::new();
        for &epoch in root.epoch_stakes_map().keys() {
            let context = epoch_stake_context(root, epoch)?;
            if let Some(old) = current.get(&epoch) {
                if old.fingerprint() != context.fingerprint() {
                    return Err(NativePolicyError::ConflictingEpoch(epoch).into());
                }
            } else {
                count += usize::from(epoch >= oldest_epoch);
            }
            if epoch >= oldest_epoch {
                contexts.push(context);
            }
        }
        if count > self.limits.epoch_contexts.get() {
            return Err(NativeDriverError::Capacity);
        }
        Ok(contexts)
    }

    fn purge_retired_slot(&mut self, slot: u64) -> Result<(), NativeDriverError> {
        // Never erase data for a retained native Bank, even if a stale caller
        // has already removed its bookkeeping entry.
        if self.retained.contains_key(&slot) || self.replay.bank(slot).is_some() {
            return Err(NativeDriverError::Identity);
        }
        // Exact purge includes non-slot keyed transaction columns. It does
        // NOT repair SlotMeta chaining; use the native companion operation.
        // Never advance the compaction TTL across retained Banks/holes.
        self.ledger.purge_slots(slot, slot, PurgeType::Exact)?;
        self.ledger.purge_from_next_slots(slot, slot);
        // Logical deletion is the refund fence; SST reclamation is asynchronous.
        if let Some(bytes) = self.ledger_payloads.remove(&slot) {
            self.ledger_bytes -= bytes;
        }
        Ok(())
    }

    fn prune_ledger(&mut self) -> Result<(), NativeDriverError> {
        // BankForks::get_non_rooted (54461e5) can keep ancestors below the root
        // down to highest_supermajority_root. Use actual native retention, not
        // slot < root, so those Banks' ledger data survives too.
        let mut retired: Vec<_> = self
            .ledger_payloads
            .keys()
            .copied()
            .filter(|slot| !self.retained.contains_key(slot))
            .collect();
        retired.sort_unstable_by_key(|slot| std::cmp::Reverse(*slot));
        for slot in retired {
            self.purge_retired_slot(slot)?;
        }
        Ok(())
    }
}

/// Provisional evidence only. Never finish before replay_child returns success:
/// Freeze can precede asynchronous verification completion. On overflow keep
/// consuming so blocking native sends cannot strand execution/verification joins.
#[derive(Default)]
struct StatusDrain {
    frozen: Option<FrozenBankIdentity>,
    votes: BTreeMap<usize, ParsedVote>,
    failed: bool,
}

impl StatusDrain {
    #[cfg(test)]
    fn consume(
        receiver: crossbeam_channel::Receiver<TransactionStatusMessage>,
        slot: u64,
        cap: usize,
    ) -> Self {
        let mut drain = Self::default();
        for message in receiver {
            drain.push(message, slot, cap);
        }
        drain
    }

    fn push(&mut self, message: TransactionStatusMessage, slot: u64, cap: usize) {
        let drain = self;
        if drain.failed {
            return;
        }
        match message {
            TransactionStatusMessage::Freeze(bank) => {
                let identity = FrozenBankIdentity::of(&bank);
                if bank.slot() != slot || identity.is_none() || drain.frozen.is_some() {
                    drain.failed = true;
                }
                drain.frozen = identity;
            }
            TransactionStatusMessage::Batch((batch, work)) => {
                if batch.slot != slot
                    || work.is_some()
                    || batch.transactions.len() != batch.commit_results.len()
                    || batch.transactions.len() != batch.transaction_indexes.len()
                {
                    drain.failed = true;
                    return;
                }
                for ((tx, result), index) in batch
                    .transactions
                    .into_iter()
                    .zip(batch.commit_results)
                    .zip(batch.transaction_indexes)
                {
                    // Pinned Bank::commit_transactions maps FeesOnly to an
                    // Err status even though the outer commit result is Ok.
                    if !result.was_executed_successfully() {
                        continue;
                    }
                    let Some(vote) =
                        solana_vote::vote_parser::parse_sanitized_vote_transaction(&tx)
                    else {
                        continue;
                    };
                    if drain.votes.len() >= cap || drain.votes.insert(index, vote).is_some() {
                        drain.failed = true;
                        break;
                    }
                }
            }
        }
    }

    fn finish(self, bank: FrozenBankIdentity) -> Result<Vec<ParsedVote>, NativeDriverError> {
        if self.failed || self.frozen != Some(bank) {
            return Err(NativeDriverError::Notifications);
        }
        Ok(self.votes.into_values().collect())
    }
}

#[derive(Default)]
struct VoteHalves {
    verified: bool,
    executed: Option<ParsedVote>,
}

#[derive(Default)]
struct VoteDrain {
    bank: Option<(u64, u64)>,
    votes: HashMap<Hash, VoteHalves>,
    // Preserve native execution-notification order, not randomized map order.
    // Each hash appears once; bounded by the same transaction cap as `votes`.
    executed_order: Vec<Hash>,
    failed: bool,
}

impl VoteDrain {
    #[cfg(test)]
    fn consume(receiver: crossbeam_channel::Receiver<ReplayVoteMessage>, cap: usize) -> Self {
        let mut drain = Self::default();
        for message in receiver {
            drain.push(message, cap);
        }
        drain
    }

    fn push(&mut self, message: ReplayVoteMessage, cap: usize) {
        let drain = self;
        // Continue draining on overflow/error so native blocking sends and
        // verification joins cannot deadlock. Never publish partial evidence.
        if drain.failed {
            return;
        }
        let (id, slot) = match &message {
            ReplayVoteMessage::Executed {
                replay_bank_id,
                replay_slot,
                ..
            }
            | ReplayVoteMessage::Verified {
                replay_bank_id,
                replay_slot,
                ..
            }
            | ReplayVoteMessage::BankComplete {
                replay_bank_id,
                replay_slot,
            } => (*replay_bank_id, *replay_slot),
            ReplayVoteMessage::InvalidBank { .. } | ReplayVoteMessage::VerifiedExecuted(_) => {
                drain.failed = true;
                return;
            }
        };
        if drain
            .bank
            .replace((id, slot))
            .is_some_and(|old| old != (id, slot))
        {
            drain.failed = true;
            return;
        }
        match message {
            ReplayVoteMessage::Executed {
                message_hash,
                parsed_vote,
                ..
            } => {
                if !drain.votes.contains_key(&message_hash) && drain.votes.len() >= cap {
                    drain.failed = true;
                    return;
                }
                let halves = drain.votes.entry(message_hash).or_default();
                if halves.executed.is_none() {
                    drain.executed_order.push(message_hash);
                }
                if halves
                    .executed
                    .as_ref()
                    .is_some_and(|old| old != &parsed_vote)
                {
                    drain.failed = true;
                }
                halves.executed = Some(parsed_vote);
            }
            ReplayVoteMessage::Verified { message_hashes, .. } => {
                for hash in message_hashes {
                    if !drain.votes.contains_key(&hash) && drain.votes.len() >= cap {
                        drain.failed = true;
                        break;
                    }
                    drain.votes.entry(hash).or_default().verified = true;
                }
            }
            _ => {}
        }
    }

    fn finish(mut self, bank: FrozenBankIdentity) -> Result<Vec<ParsedVote>, NativeDriverError> {
        if self.failed || self.bank.is_some_and(|id| id != (bank.bank_id, bank.slot)) {
            return Err(NativeDriverError::Notifications);
        }
        self.executed_order
            .into_iter()
            .map(|hash| {
                let halves = self
                    .votes
                    .remove(&hash)
                    .ok_or(NativeDriverError::Notifications)?;
                if !halves.verified {
                    return Err(NativeDriverError::Notifications);
                }
                halves.executed.ok_or(NativeDriverError::Notifications)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::window::WindowConfig;
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};
    use solana_signer::Signer;

    // Same pinned-native genesis/PoH/TowerSync fixture as native_policy and the
    // paired native replay tests. AccountsDb construction is test-only.
    struct Fixture {
        driver: NativeDriver,
        window: ShredWindow,
        pool: rayon::ThreadPool,
        leader: Keypair,
        vote: Keypair,
        _dir: tempfile::TempDir,
    }

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    impl Fixture {
        fn new(banks: usize) -> Self {
            Self::with_execution(banks, NativeExecution::Rayon)
        }

        fn with_execution(banks: usize, execution: NativeExecution) -> Self {
            Self::with_capture_limit(banks, execution, 64)
        }

        fn with_capture_limit(banks: usize, execution: NativeExecution, cap: usize) -> Self {
            let leader = Keypair::new();
            let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
                1_000_000_000,
                &leader.pubkey(),
                1_000_000_000,
            );
            genesis
                .genesis_config
                .accounts
                .remove(&agave_feature_set::alpenglow::id());
            genesis.genesis_config.ticks_per_slot = 4;
            genesis.genesis_config.poh_config.hashes_per_tick = Some(64);
            let bank = Bank::new_from_genesis(
                &genesis.genesis_config,
                Default::default(),
                vec![],
                None,
                solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
                None,
                None,
                Default::default(),
                None,
                None,
            );
            bank.freeze();
            // Explicit synthetic genesis anchor: the fixture has no root shreds.
            // Production must supply authenticated bootstrap block identity.
            bank.set_block_id(Some(Hash::new_unique()));
            let dir = tempfile::tempdir().unwrap();
            let ledger = Blockstore::open(&dir.path().join("ledger")).unwrap();
            let window = ShredWindow::open(
                dir.path().join("window"),
                WindowConfig {
                    ram_slots: 0,
                    ram_bytes: 1,
                },
                0,
            )
            .unwrap();
            let driver = NativeDriver::new_with_execution(
                bank,
                ledger,
                NativeDriverLimits {
                    banks: nz(banks),
                    slot_bytes: nz(1_000_000),
                    ledger_payload_bytes: nz(100_000_000),
                    vote_channel: nz(1),
                    vote_transactions: nz(cap),
                    epoch_contexts: nz(16),
                },
                execution,
            )
            .unwrap();
            Self {
                driver,
                window,
                pool: rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .build()
                    .unwrap(),
                leader,
                vote: genesis.voting_keypair,
                _dir: dir,
            }
        }

        fn leader(&self) -> SlotLeader {
            SlotLeader {
                id: self.leader.pubkey(),
                vote_address: self.vote.pubkey(),
            }
        }

        fn export(
            &self,
            parent: FrozenBankIdentity,
            slot: u64,
            vote: bool,
            bad_poh: bool,
        ) -> (CompletedSlotVersion, Vec<Shred>) {
            let bank = self.driver.replay.bank_exact(parent).unwrap();
            let hash = bank.last_blockhash();
            let mut transactions = Vec::new();
            if vote {
                let first = parent.slot.saturating_sub(30).max(1);
                let tower = solana_vote_program::vote_state::TowerSync::new_from_slots(
                    (first..=parent.slot).collect(),
                    parent.hash,
                    (first > 1).then_some(first - 1),
                );
                let tx = solana_vote::vote_transaction::new_tower_sync_transaction(
                    tower,
                    hash,
                    &self.leader,
                    &self.vote,
                    &self.vote,
                    None,
                );
                transactions.push(tx.into());
            }
            self.export_transactions(parent, slot, transactions, bad_poh)
        }

        fn export_transactions(
            &self,
            parent: FrozenBankIdentity,
            slot: u64,
            transactions: Vec<solana_transaction::versioned::VersionedTransaction>,
            bad_poh: bool,
        ) -> (CompletedSlotVersion, Vec<Shred>) {
            let bank = self.driver.replay.bank_exact(parent).unwrap();
            let mut hash = bank.last_blockhash();
            let mut entries = Vec::new();
            if !transactions.is_empty() {
                let entry = Entry {
                    num_hashes: 1,
                    hash: solana_entry::entry::next_hash(&hash, 1, &transactions),
                    transactions,
                };
                hash = entry.hash;
                entries.push(entry);
            }
            let mut hashes = 64 - entries.len() as u64;
            for _ in bank.tick_height()..(slot + 1) * bank.ticks_per_slot() {
                let entry = Entry::new(&hash, hashes, vec![]);
                hash = entry.hash;
                entries.push(entry);
                hashes = 64;
            }
            if bad_poh {
                entries.last_mut().unwrap().hash = Hash::new_unique();
            }
            let (data, coding) = Shredder::new(slot, parent.slot, 0, 17)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &self.leader,
                    &entries,
                    true,
                    bank.block_id().unwrap(),
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            // Recover original data index zero, then read spilled window bytes.
            for shred in data.iter().skip(1).chain(&coding) {
                self.window.insert_payload(shred.payload()).unwrap();
            }
            let export = self
                .window
                .export_slot_version(slot, data[0].merkle_root().unwrap(), 1_000_000)
                .unwrap()
                .unwrap();
            (export.identity, data)
        }

        fn replay(
            &mut self,
            expected: CompletedSlotVersion,
            parent: FrozenBankIdentity,
        ) -> Result<Option<NativeExecutedSlot>, NativeDriverError> {
            self.driver.replay_window(
                &self.window,
                expected,
                parent,
                self.leader(),
                17,
                &self.pool,
            )
        }

        fn child(
            &mut self,
            parent: FrozenBankIdentity,
            slot: u64,
            vote: bool,
        ) -> NativeExecutedSlot {
            let (expected, originals) = self.export(parent, slot, vote, false);
            let result = self.replay(expected, parent).unwrap().unwrap();
            for shred in originals {
                assert_eq!(
                    self.driver
                        .ledger
                        .get_data_shred(slot, u64::from(shred.index()))
                        .unwrap()
                        .unwrap(),
                    shred.payload().as_ref()
                );
            }
            result
        }
    }

    #[test]
    fn status_oracle_captures_non_simple_legacy_and_v0_but_not_failed_transactions() {
        status_oracle_controls(NativeExecution::Rayon);
    }

    #[test]
    fn unified_scheduler_captures_status_votes_and_drains_verification_failures() {
        status_oracle_controls(NativeExecution::Unified { handlers: nz(2) });
    }

    fn status_oracle_controls(execution: NativeExecution) {
        use solana_message::{Message, VersionedMessage, v0};
        use solana_transaction::{Transaction, versioned::VersionedTransaction};
        for versioned in [false, true] {
            // Success, instruction failure, fees-only (missing program),
            // invalid PoH, and invalid transaction signature.
            for control in 0..5 {
                let mut f = Fixture::with_execution(8, execution);
                let root = f.driver.root().unwrap();
                let one = f.child(root, 1, false);
                let blockhash = f
                    .driver
                    .replay
                    .bank_exact(one.bank)
                    .unwrap()
                    .last_blockhash();
                let tower = solana_vote_program::vote_state::TowerSync::new_from_slots(
                    vec![1],
                    one.bank.hash,
                    None,
                );
                let vote_ix = solana_vote_program::vote_instruction::tower_sync(
                    &f.vote.pubkey(),
                    &f.vote.pubkey(),
                    tower,
                );
                let extra = if control == 2 {
                    solana_instruction::Instruction::new_with_bytes(
                        Pubkey::new_unique(),
                        &[],
                        vec![],
                    )
                } else {
                    solana_system_interface::instruction::transfer(
                        &f.leader.pubkey(),
                        &f.leader.pubkey(),
                        if control == 1 { u64::MAX } else { 0 },
                    )
                };
                let instructions = [vote_ix, extra];
                let mut tx = if versioned {
                    VersionedTransaction::try_new(
                        VersionedMessage::V0(
                            v0::Message::try_compile(
                                &f.leader.pubkey(),
                                &instructions,
                                &[],
                                blockhash,
                            )
                            .unwrap(),
                        ),
                        &[&f.leader, &f.vote],
                    )
                    .unwrap()
                } else {
                    Transaction::new(
                        &[&f.leader, &f.vote],
                        Message::new(&instructions, Some(&f.leader.pubkey())),
                        blockhash,
                    )
                    .into()
                };
                if control == 4 {
                    tx.signatures[0] = solana_signature::Signature::default();
                }
                let signature = tx.signatures[0];
                let (expected, _) = f.export_transactions(one.bank, 2, vec![tx], control == 3);
                if control >= 3 {
                    assert!(matches!(
                        f.replay(expected, one.bank),
                        Err(NativeDriverError::Replay(_))
                    ));
                    assert!(f.driver.is_terminal());
                    assert!(!f.driver.retained.contains_key(&2));
                    assert_eq!(f.driver.commitment.confirmed_hash(1), None);
                    continue;
                }
                let two = f.replay(expected, one.bank).unwrap().unwrap();
                let status = f
                    .driver
                    .replay
                    .bank_exact(two.bank)
                    .unwrap()
                    .get_signature_status(&signature)
                    .unwrap();
                assert_eq!(
                    status.is_ok(),
                    control == 0,
                    "v0={versioned} control={control}: {status:?}"
                );
                assert_eq!(two.votes.len(), usize::from(control == 0));
                if control == 2 {
                    assert_eq!(
                        status,
                        Err(solana_transaction_error::TransactionError::ProgramAccountNotFound)
                    );
                }
                // No simple vote was emitted to commitment, even on success.
                assert_eq!(f.driver.commitment.confirmed_hash(1), None);
                if control == 0 {
                    assert_eq!(
                        two.votes[0].1.last_voted_slot_hash(),
                        Some((1, one.bank.hash))
                    );
                    let mut oracle =
                        crate::oracle::Oracle::new_with_catalog(0, f.driver.catalog.clone());
                    oracle.observe_computed(1, one.bank.hash);
                    let (voter, vote, _, _) = &two.votes[0];
                    oracle.observe_cluster_vote(*voter, 1, vote.hash());
                    assert_eq!(oracle.stats().matched, 1);
                }
            }
        }
    }

    #[test]
    fn replacement_revalidates_root_proposals_and_protects_ledger_roots() {
        let mut f = Fixture::new(48);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        let mut source = None;
        for slot in 1..=34 {
            let child = f.child(parent, slot, slot > 1);
            f.driver.select().unwrap();
            parent = child.bank;
            source = Some(child);
        }
        let source = source.unwrap();
        let proposal = f.driver.propose_root().unwrap().unwrap();
        assert_eq!(proposal.source, source.bank);
        let parent = f.driver.retained[&33];
        let target = Hash::new_unique();
        assert!(
            f.driver
                .observe_verified_gossip(f.vote.pubkey(), 34, target)
                .unwrap()
        );
        let plan = f
            .driver
            .propose_replacement(source.bank, target, parent, source.originals)
            .unwrap();
        assert_eq!(plan.invalidation.retired, vec![source.bank]);
        // Even a ledger root inconsistent with the coordinator is a refusal,
        // never permission for Exact purge to remove rooted data.
        f.driver.ledger.set_roots([34].iter()).unwrap();
        assert!(matches!(
            f.driver.retire_replacement(&plan),
            Err(NativeDriverError::Policy(NativePolicyError::Confirmation(
                34
            )))
        ));
        assert!(f.driver.replay.bank_exact(source.bank).is_some());
        assert!(!f.driver.is_terminal());
    }

    #[test]
    fn retiring_exact_source_makes_queued_root_stale_without_erasing_confirmed_chain() {
        let mut f = Fixture::new(48);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        let mut source = None;
        for slot in 1..=34 {
            let child = f.child(parent, slot, slot > 1);
            f.driver.select().unwrap();
            parent = child.bank;
            source = Some(child);
        }
        let source = source.unwrap();
        let proposal = f.driver.propose_root().unwrap().unwrap();
        let parent = f.driver.retained[&33];
        let target = Hash::new_unique();
        f.driver
            .observe_verified_gossip(f.vote.pubkey(), 34, target)
            .unwrap();
        let plan = f
            .driver
            .propose_replacement(source.bank, target, parent, source.originals)
            .unwrap();
        let confirmed: Vec<_> = f.driver.commitment.confirmed_entries().collect();
        f.driver.retire_replacement(&plan).unwrap();
        assert_eq!(
            f.driver.commitment.confirmed_entries().collect::<Vec<_>>(),
            confirmed
        );
        assert_eq!(f.driver.root().unwrap(), root);
        struct UnreachableOracle;
        impl NativeRootOracle for UnreachableOracle {
            fn authorize(
                &mut self,
                _: &NativeRootAuthorization,
            ) -> Result<NativeOracleDecision, String> {
                panic!("stale root reached oracle")
            }
        }
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut UnreachableOracle),
            Err(NativeDriverError::StaleRoot)
        ));
        assert!(!f.driver.is_terminal());
        assert!(
            f.driver
                .policy
                .selector()
                .contains((source.bank.slot, source.bank.hash))
        );
        assert_eq!(
            f.driver
                .policy
                .selector()
                .hsf()
                .latest_invalid_ancestor(&(source.bank.slot, source.bank.hash)),
            Some(34)
        );
        assert!(f.driver.ledger.meta(34).unwrap().is_none());
        assert!(f.driver.ledger.get_index(34).unwrap().is_none());
        assert!(f.driver.ledger.get_bank_hash(34).is_none());
        assert!(f.driver.ledger.meta(33).unwrap().is_some());
    }

    #[test]
    fn replacement_originals_are_pinned_and_wrong_frozen_hash_cannot_publish() {
        let mut f = Fixture::new(2);
        let root = f.driver.root().unwrap();
        let old = f.child(root, 1, false);
        let target = Hash::new_unique();
        f.driver
            .observe_verified_gossip(f.vote.pubkey(), 1, target)
            .unwrap();
        let plan = f
            .driver
            .propose_replacement(old.bank, target, root, old.originals)
            .unwrap();
        f.driver.retire_replacement(&plan).unwrap();
        let mut unselected = old.originals;
        unselected.version_tag = Hash::new_unique();
        assert!(matches!(
            f.replay(unselected, root),
            Err(NativeDriverError::Identity)
        ));
        assert!(!f.driver.is_terminal());
        assert!(f.driver.ledger.meta(1).unwrap().is_none());
        let (other, _) = f.export(root, 2, false, false);
        assert!(matches!(
            f.replay(other, root),
            Err(NativeDriverError::Capacity)
        ));
        assert!(!f.driver.is_terminal());
        // Identical bytes create a new native lifetime, but miss the actual
        // duplicate-confirmed hash. No policy progress/notifications escape.
        assert!(matches!(
            f.replay(old.originals, root),
            Err(NativeDriverError::Policy(
                NativePolicyError::ReplacementEvidence
            ))
        ));
        assert!(f.driver.is_terminal());
        assert!(!f.driver.retained.contains_key(&1));
        assert!(
            f.driver
                .policy
                .selector()
                .bank_roots((1, old.bank.hash))
                .is_none()
        );
    }

    #[test]
    fn status_drain_bounds_orders_and_binds_exact_frozen_lifetime() {
        use solana_ledger::blockstore_processor::TransactionStatusBatch;
        use solana_svm::transaction_commit_result::CommittedTransaction;
        use solana_transaction::sanitized::SanitizedTransaction;
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let bank = f.driver.replay.bank_exact(one.bank).unwrap();
        let tx = |index: usize| {
            SanitizedTransaction::from_transaction_for_tests(
                solana_vote::vote_transaction::new_tower_sync_transaction(
                    solana_vote_program::vote_state::TowerSync::new_from_slots(
                        vec![index as u64 + 1],
                        one.bank.hash,
                        None,
                    ),
                    bank.last_blockhash(),
                    &f.leader,
                    &f.vote,
                    &f.vote,
                    None,
                ),
            )
        };
        let batch = |slot, indexes: Vec<usize>| {
            let count = indexes.len();
            let (balances, token_balances) =
                solana_ledger::transaction_balances::compile_collected_balances(Default::default());
            TransactionStatusMessage::Batch((
                TransactionStatusBatch {
                    slot,
                    transactions: indexes.iter().copied().map(tx).collect(),
                    commit_results: (0..count)
                        .map(|_| {
                            Ok(CommittedTransaction {
                                status: Ok(()),
                                log_messages: None,
                                inner_instructions: None,
                                return_data: None,
                                executed_units: 0,
                                fee_details: Default::default(),
                                loaded_account_stats: Default::default(),
                                fee_payer_post_balance: 0,
                            })
                        })
                        .collect(),
                    balances,
                    token_balances,
                    costs: vec![None; count],
                    transaction_indexes: indexes,
                },
                None,
            ))
        };
        let drain = |messages: Vec<_>, cap, identity| {
            std::thread::scope(|scope| {
                let (sender, receiver) = crossbeam_channel::bounded(1);
                let consumer = scope.spawn(move || StatusDrain::consume(receiver, 1, cap));
                for message in messages {
                    sender.send(message).unwrap();
                }
                drop(sender);
                consumer.join().unwrap().finish(identity)
            })
        };
        let freeze = || TransactionStatusMessage::Freeze(bank.clone());
        assert_eq!(
            drain(vec![batch(1, vec![8, 2]), freeze()], 2, one.bank).unwrap(),
            vec![
                solana_vote::vote_parser::parse_sanitized_vote_transaction(&tx(2)).unwrap(),
                solana_vote::vote_parser::parse_sanitized_vote_transaction(&tx(8)).unwrap(),
            ]
        );
        assert!(drain(vec![batch(1, vec![0])], 1, one.bank).is_err());
        assert!(drain(vec![batch(2, vec![0]), freeze()], 1, one.bank).is_err());
        assert!(drain(vec![batch(1, vec![0, 0]), freeze()], 2, one.bank).is_err());
        assert!(
            drain(
                vec![freeze()],
                1,
                FrozenBankIdentity {
                    bank_id: one.bank.bank_id + 1,
                    ..one.bank
                }
            )
            .is_err()
        );
        let mut messages: Vec<_> = (0..100).map(|i| batch(1, vec![i])).collect();
        messages.push(freeze());
        assert!(drain(messages, 1, one.bank).is_err());
        // A fresh attempt cannot inherit the earlier attempt's frozen marker.
        assert!(drain(vec![], 1, one.bank).is_err());
    }

    #[test]
    fn recovered_originals_execute_siblings_and_exact_parent_precedes_ledger_admission() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        assert!(one.votes.is_empty());
        let sibling = f.child(root, 2, false);
        assert_ne!(one.bank.hash, sibling.bank.hash);
        let (expected, _) = f.export(one.bank, 3, false, false);
        for wrong in [
            FrozenBankIdentity {
                bank_id: one.bank.bank_id + 100,
                ..one.bank
            },
            FrozenBankIdentity {
                hash: Hash::new_unique(),
                ..one.bank
            },
            sibling.bank,
        ] {
            assert!(matches!(
                f.replay(expected, wrong),
                Err(NativeDriverError::Identity)
            ));
            assert!(f.driver.ledger.meta(3).unwrap().is_none());
            assert!(!f.driver.is_terminal());
        }
        let mut wrong = expected;
        wrong.parent_block_id = Hash::new_unique();
        assert!(matches!(
            f.replay(wrong, one.bank),
            Err(NativeDriverError::Identity)
        ));
        assert!(f.driver.ledger.meta(3).unwrap().is_none());
        let three = f.replay(expected, one.bank).unwrap().unwrap();
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(NativeDriverError::Identity)
        ));
        assert_eq!(
            f.driver
                .replay
                .bank_exact(three.bank)
                .unwrap()
                .parent_slot(),
            1
        );
        assert_eq!(f.driver.root().unwrap(), root);
        assert!(f.driver.propose_root().unwrap().is_none());
    }

    #[test]
    fn native_rejection_and_authentication_failure_latch_without_publication() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let (expected, _) = f.export(one.bank, 2, true, true);
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(NativeDriverError::Replay(_))
        ));
        assert!(f.driver.is_terminal());
        assert!(f.driver.replay.bank(2).is_none());
        assert_eq!(f.driver.retained.len(), 2);
        assert!(matches!(
            f.driver.select(),
            Err(NativeDriverError::Terminal)
        ));
        assert!(matches!(
            f.driver.propose_root(),
            Err(NativeDriverError::Terminal)
        ));
        assert!(matches!(
            f.replay(expected, root),
            Err(NativeDriverError::Terminal)
        ));

        for wrong_version in [false, true] {
            let mut f = Fixture::new(8);
            let root = f.driver.root().unwrap();
            let (expected, _) = f.export(root, 1, false, false);
            let leader = if wrong_version {
                f.leader()
            } else {
                SlotLeader::new_unique()
            };
            let version = if wrong_version { 18 } else { 17 };
            assert!(matches!(
                f.driver
                    .replay_window(&f.window, expected, root, leader, version, &f.pool),
                Err(NativeDriverError::Ingress(NativeIngressError::Identity))
            ));
            assert!(f.driver.ledger.meta(1).unwrap().is_none());
            assert!(f.driver.is_terminal());
        }
    }

    #[test]
    fn unified_scheduler_capture_overflow_keeps_draining_and_refuses_checkpoint() {
        let mut f = Fixture::with_capture_limit(8, NativeExecution::Unified { handlers: nz(2) }, 1);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let blockhash = f
            .driver
            .replay
            .bank_exact(one.bank)
            .unwrap()
            .last_blockhash();
        let transactions = (0..16)
            .map(|timestamp| {
                let mut tower = solana_vote_program::vote_state::TowerSync::new_from_slots(
                    vec![1],
                    one.bank.hash,
                    None,
                );
                tower.timestamp = Some(timestamp);
                solana_vote::vote_transaction::new_tower_sync_transaction(
                    tower, blockhash, &f.leader, &f.vote, &f.vote, None,
                )
                .into()
            })
            .collect();
        let (expected, _) = f.export_transactions(one.bank, 2, transactions, false);
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(NativeDriverError::Notifications)
        ));
        assert!(f.driver.is_terminal());
        assert!(!f.driver.retained.contains_key(&2));
        assert!(f.driver.into_checkpoint_root(root).is_err());
    }

    #[test]
    fn admission_budgets_refuse_before_mutation() {
        let mut f = Fixture::new(2);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let (expected, _) = f.export(one.bank, 2, false, false);
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(NativeDriverError::Capacity)
        ));
        assert!(f.driver.ledger.meta(2).unwrap().is_none());
        assert!(!f.driver.is_terminal());
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let (expected, _) = f.export(root, 1, false, false);
        f.driver.limits.ledger_payload_bytes = nz(1);
        assert!(matches!(
            f.replay(expected, root),
            Err(NativeDriverError::Window(WindowError::ExportBudget { .. }))
        ));
        assert_eq!(f.driver.ledger_bytes, 0);
        assert!(f.driver.ledger.meta(1).unwrap().is_none());
        assert!(!f.driver.is_terminal());
    }

    struct EvidenceOracle {
        votes: Vec<(FrozenBankIdentity, ParsedVote)>,
        deny: bool,
        calls: usize,
    }

    impl NativeRootOracle for EvidenceOracle {
        fn authorize(
            &mut self,
            proposal: &NativeRootAuthorization,
        ) -> Result<NativeOracleDecision, String> {
            self.calls += 1;
            if self.deny {
                return Ok(NativeOracleDecision::Defer);
            }
            // One validator owns all fixture stake. Require exact-hash executed
            // attestations from the proposed lineage for every advanced root.
            for target in proposal
                .source_lineage
                .iter()
                .filter(|bank| bank.slot > proposal.prior.slot && bank.slot <= proposal.root.slot)
            {
                if !self.votes.iter().any(|(source, (_, vote, _, _))| {
                    proposal.source_lineage.contains(source)
                        && vote.last_voted_slot_hash() == Some((target.slot, target.hash))
                }) {
                    return Err("missing executed fixture attestation".into());
                }
            }
            Ok(NativeOracleDecision::Authorize)
        }
    }

    #[test]
    fn native_votes_select_but_root_requires_exact_oracle_authorization_and_revalidation() {
        let mut f = Fixture::new(64);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        let mut oracle = EvidenceOracle {
            votes: vec![],
            deny: true,
            calls: 0,
        };
        for slot in 1..=34 {
            let result = f.child(parent, slot, slot > 1);
            assert_eq!(result.votes.len(), usize::from(slot > 1));
            if slot > 1 {
                assert_eq!(
                    result.votes[0].1.last_voted_slot_hash(),
                    Some((parent.slot, parent.hash))
                );
            }
            oracle
                .votes
                .extend(result.votes.into_iter().map(|vote| (result.bank, vote)));
            parent = result.bank;
            assert_eq!(f.driver.select().unwrap(), Some(parent));
        }
        let proposal = f.driver.propose_root().unwrap().unwrap();
        assert_eq!(proposal.root.slot, 3);
        assert_eq!(proposal.source, parent);
        assert_eq!(proposal.source_lineage.len(), 35);
        assert_eq!(
            f.driver.root().unwrap(),
            root,
            "selection alone never roots"
        );
        let mut stale = proposal.clone();
        stale.root.bank_id += 1;
        assert!(matches!(
            f.driver.apply_root(&stale, &mut oracle),
            Err(NativeDriverError::StaleRoot)
        ));
        assert_eq!(oracle.calls, 0);
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut oracle),
            Ok(NativeRootApplication::Deferred)
        ));
        assert_eq!(f.driver.root().unwrap(), root);
        assert_eq!(f.driver.propose_root().unwrap().unwrap(), proposal);
        oracle.deny = false;
        f.driver.apply_root(&proposal, &mut oracle).unwrap();
        assert_eq!(oracle.calls, 2);
        assert_eq!(f.driver.root().unwrap(), proposal.root);
        // Native keeps slot 2 below root 3 at the supermajority-root horizon.
        assert_eq!(f.driver.retained.len(), 33);
        assert!(f.driver.retained.contains_key(&proposal.supermajority_root));
        assert!(
            f.driver
                .ledger
                .meta(proposal.supermajority_root)
                .unwrap()
                .is_some()
        );
        let old_parent = f.driver.retained[&proposal.supermajority_root];
        let (old_child, _) = f.export(old_parent, 36, false, false);
        assert!(matches!(
            f.replay(old_child, old_parent),
            Err(NativeDriverError::Identity)
        ));
        assert!(f.driver.ledger.meta(36).unwrap().is_none());
        assert!(!f.driver.is_terminal());
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut oracle),
            Err(NativeDriverError::StaleRoot)
        ));
        let next = f.child(parent, 35, true);
        assert_eq!(f.driver.select().unwrap(), Some(next.bank));

        struct PanickingOracle;
        impl NativeRootOracle for PanickingOracle {
            fn authorize(
                &mut self,
                _: &NativeRootAuthorization,
            ) -> Result<NativeOracleDecision, String> {
                panic!("oracle unwind")
            }
        }
        let proposal = f.driver.propose_root().unwrap().unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f
                .driver
                .apply_root(&proposal, &mut PanickingOracle)))
            .is_err()
        );
        assert!(f.driver.is_terminal());
        assert!(matches!(f.driver.root(), Err(NativeDriverError::Terminal)));
    }

    #[test]
    fn vote_drain_checks_bank_lifetime_hash_join_and_overflow_without_blocking() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let two = f.child(one.bank, 2, true);
        let vote = two.votes[0].clone();
        let hash = Hash::new_unique();
        let executed = ReplayVoteMessage::Executed {
            replay_bank_id: two.bank.bank_id,
            replay_slot: 2,
            message_hash: hash,
            parsed_vote: vote.clone(),
        };
        let verified = ReplayVoteMessage::Verified {
            replay_bank_id: two.bank.bank_id,
            replay_slot: 2,
            message_hashes: vec![hash],
        };
        let drain = |messages: Vec<_>, cap| {
            std::thread::scope(|scope| {
                let (sender, receiver) = crossbeam_channel::bounded(1);
                let consumer = scope.spawn(move || VoteDrain::consume(receiver, cap));
                for message in messages {
                    sender.send(message).unwrap();
                }
                drop(sender);
                consumer.join().unwrap().finish(two.bank)
            })
        };
        assert_eq!(
            drain(vec![executed.clone(), verified.clone()], 1).unwrap(),
            vec![vote.clone()]
        );
        assert_eq!(
            drain(vec![verified.clone(), executed.clone()], 1).unwrap(),
            vec![vote.clone()]
        );
        let other_hash = Hash::new_unique();
        let mut other_vote = vote.clone();
        other_vote.0 = solana_pubkey::Pubkey::new_unique();
        assert_eq!(
            drain(
                vec![
                    ReplayVoteMessage::Executed {
                        replay_bank_id: two.bank.bank_id,
                        replay_slot: 2,
                        message_hash: other_hash,
                        parsed_vote: other_vote.clone()
                    },
                    executed.clone(),
                    verified.clone(),
                    ReplayVoteMessage::Verified {
                        replay_bank_id: two.bank.bank_id,
                        replay_slot: 2,
                        message_hashes: vec![other_hash]
                    },
                ],
                2
            )
            .unwrap(),
            vec![other_vote, vote.clone()]
        );
        assert!(drain(vec![executed.clone()], 1).is_err());
        assert!(
            drain(
                vec![
                    verified.clone(),
                    executed.clone(),
                    ReplayVoteMessage::BankComplete {
                        replay_bank_id: two.bank.bank_id + 1,
                        replay_slot: 2
                    }
                ],
                1
            )
            .is_err()
        );
        assert!(
            drain(
                vec![
                    verified.clone(),
                    executed.clone(),
                    ReplayVoteMessage::InvalidBank {
                        replay_bank_id: two.bank.bank_id,
                        replay_slot: 2
                    }
                ],
                1
            )
            .is_err()
        );
        assert!(drain(vec![ReplayVoteMessage::VerifiedExecuted(vote)], 1).is_err());
        let mut messages = vec![verified, executed];
        for _ in 0..100 {
            messages.push(ReplayVoteMessage::Verified {
                replay_bank_id: two.bank.bank_id,
                replay_slot: 2,
                message_hashes: vec![Hash::new_unique()],
            });
        }
        assert!(drain(messages, 1).is_err());
    }

    #[test]
    fn fork_epoch_preflight_is_order_independent_and_never_publishes_candidates() {
        use solana_runtime::epoch_stakes::VersionedEpochStakes;
        use solana_vote::vote_account::VoteAccount;
        let f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let parent = f.driver.replay.bank_exact(root).unwrap();
        let bootstrap = f.driver.catalog.snapshot();
        let epoch = bootstrap.keys().max().unwrap() + 1;
        let voter = f.vote.pubkey();
        let make_fork = |slot, stake, authorized| {
            let mut bank = Bank::new_from_parent(parent.clone(), f.leader(), slot);
            let account = solana_vote_program::vote_state::create_v4_account_with_authorized(
                &f.leader.pubkey(),
                &authorized,
                [0; 48],
                &f.leader.pubkey(),
                0,
                &f.leader.pubkey(),
                0,
                &f.leader.pubkey(),
                100,
            );
            // Native test seam supplies fork-specific frozen future caches,
            // including signer identity (not merely a different denominator).
            bank.set_epoch_stakes_for_test(
                epoch,
                VersionedEpochStakes::new_for_tests(
                    HashMap::from([(voter, (stake, VoteAccount::try_from(account).unwrap()))]),
                    epoch,
                ),
            );
            bank.freeze();
            bank
        };
        let a_signer = Pubkey::new_unique();
        let b_signer = Pubkey::new_unique();
        let a = make_fork(1, 100, a_signer);
        let b = make_fork(2, 900, b_signer);
        for forks in [[&a, &b], [&b, &a]] {
            for bank in forks {
                let planned = f.driver.prepare_root_epochs(bank, 0).unwrap();
                let context = planned
                    .iter()
                    .find(|context| context.epoch() == epoch)
                    .unwrap();
                let (stake, signer) = if bank.slot() == 1 {
                    (100, a_signer)
                } else {
                    (900, b_signer)
                };
                assert_eq!(context.total_stake().get(), stake);
                assert_eq!(context.authorized_voters().get(&voter), Some(&signer));
                assert!(Arc::ptr_eq(&bootstrap, &f.driver.catalog.snapshot()));
                assert!(f.driver.catalog.get(epoch).is_none());
            }
        }
        let changed_signer = make_fork(3, 100, b_signer);
        let mut driver = f.driver;
        driver.limits.epoch_contexts = nz(bootstrap.len());
        assert!(matches!(
            driver.prepare_root_epochs(&a, 0),
            Err(NativeDriverError::Capacity)
        ));
        assert!(Arc::ptr_eq(&bootstrap, &driver.catalog.snapshot()));
        driver.limits.epoch_contexts = nz(16);
        // A context already authenticated by a root cannot be overwritten, even
        // when only the authorized voter differs and all stake amounts agree.
        driver
            .catalog
            .publish(epoch_stake_context(&a, epoch).unwrap())
            .unwrap();
        assert!(matches!(driver.prepare_root_epochs(&changed_signer, 0),
            Err(NativeDriverError::Policy(NativePolicyError::ConflictingEpoch(e))) if e == epoch));
        assert_eq!(
            driver
                .catalog
                .get(epoch)
                .unwrap()
                .authorized_voters()
                .get(&voter),
            Some(&a_signer)
        );
    }

    #[test]
    fn root_epoch_capacity_refuses_before_oracle_or_ledger_mutation() {
        let mut f = Fixture::new(64);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        for slot in 1..=33 {
            parent = f.child(parent, slot, slot > 1).bank;
            f.driver.select().unwrap();
        }
        let proposal = f.driver.propose_root().unwrap().unwrap();
        let prior_catalog = f.driver.catalog.snapshot();
        let prior_ledger_root = f.driver.ledger.max_root();
        let prior_bytes = f.driver.ledger_bytes;
        let mut oracle = EvidenceOracle {
            votes: vec![],
            deny: true,
            calls: 0,
        };
        f.driver.limits.epoch_contexts = nz(1);
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut oracle),
            Err(NativeDriverError::Capacity)
        ));
        assert_eq!(oracle.calls, 0);
        assert_eq!(f.driver.root().unwrap(), root);
        assert_eq!(f.driver.ledger.max_root(), prior_ledger_root);
        assert_eq!(f.driver.ledger_bytes, prior_bytes);
        assert!(Arc::ptr_eq(&prior_catalog, &f.driver.catalog.snapshot()));
        assert!(!f.driver.is_terminal());
    }

    #[test]
    fn roots_continue_past_payload_budget_and_preserve_native_retention() {
        let mut f = Fixture::new(40);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let bytes_per_slot = f.driver.ledger_bytes;
        let orphan = f.child(root, 63, false).bank;
        f.driver.limits.ledger_payload_bytes = nz(bytes_per_slot * 35);
        let mut parent = one.bank;
        let mut oracle = EvidenceOracle {
            votes: vec![],
            deny: false,
            calls: 0,
        };
        f.driver.select().unwrap();
        for slot in 2..=100 {
            let result = f.child(parent, slot, true);
            oracle
                .votes
                .extend(result.votes.into_iter().map(|vote| (result.bank, vote)));
            parent = result.bank;
            // New future caches on a candidate never extend shared authority.
            let before_root = f.driver.catalog.snapshot();
            if slot == 32 {
                assert!(f.driver.epoch_stakes(parent, 2).is_ok());
                assert!(before_root.get(&2).is_none());
                let future_slot = f.driver.catalog.epoch_schedule().get_first_slot_in_epoch(2);
                assert!(
                    !f.driver
                        .observe_verified_gossip(f.vote.pubkey(), future_slot, Hash::new_unique())
                        .unwrap()
                );
            }
            f.driver.select().unwrap();
            if let Some(proposal) = f.driver.propose_root().unwrap() {
                oracle.deny = true;
                assert_eq!(
                    f.driver.apply_root(&proposal, &mut oracle).unwrap(),
                    NativeRootApplication::Deferred
                );
                assert!(Arc::ptr_eq(&before_root, &f.driver.catalog.snapshot()));
                oracle.deny = false;
                f.driver.apply_root(&proposal, &mut oracle).unwrap();
                let applied = f.driver.replay.bank_exact(proposal.root).unwrap();
                for &epoch in applied.epoch_stakes_map().keys() {
                    assert_eq!(
                        f.driver.catalog.get(epoch).unwrap().fingerprint(),
                        epoch_stake_context(&applied, epoch).unwrap().fingerprint()
                    );
                }
                if proposal.root.slot == 32 {
                    assert!(f.driver.catalog.get(2).is_some());
                }
                assert!(f.driver.ledger.is_root(proposal.root.slot));
                assert_eq!(f.driver.ledger.max_root(), proposal.root.slot);
                assert_ne!(f.driver.retained.get(&orphan.slot), Some(&orphan));
                if slot < orphan.slot {
                    assert!(f.driver.ledger.meta(orphan.slot).unwrap().is_none());
                    assert!(
                        f.driver
                            .ledger
                            .get_data_shred(orphan.slot, 0)
                            .unwrap()
                            .is_none()
                    );
                    assert!(!f.driver.ledger.is_root(orphan.slot));
                    for (_, meta) in f.driver.ledger.slot_meta_iterator(0).unwrap() {
                        assert!(!meta.next_slots.contains(&orphan.slot));
                    }
                }
                for (&kept, identity) in &f.driver.retained {
                    assert!(f.driver.replay.bank_exact(*identity).is_some());
                    if kept != 0 {
                        assert!(f.driver.ledger.meta(kept).unwrap().unwrap().is_full());
                        assert!(f.driver.ledger.get_data_shred(kept, 0).unwrap().is_some());
                    }
                }
                for retired in 1..proposal.supermajority_root {
                    assert!(f.driver.ledger.meta(retired).unwrap().is_none());
                    assert!(
                        f.driver
                            .ledger
                            .get_data_shred(retired, 0)
                            .unwrap()
                            .is_none()
                    );
                    assert!(!f.driver.ledger.is_root(retired));
                }
                assert_eq!(
                    f.driver.ledger_bytes,
                    f.driver.ledger_payloads.values().sum::<usize>()
                );
                assert!(f.driver.ledger_bytes <= bytes_per_slot * 34);
            }
        }
        assert!(oracle.calls > 60);
        assert!(bytes_per_slot * 100 > f.driver.limits.ledger_payload_bytes.get());
        assert!(matches!(
            f.driver.project_bank(one.bank),
            Err(NativeDriverError::Identity)
        ));
        assert!(matches!(
            f.driver.epoch_stakes(one.bank, 0),
            Err(NativeDriverError::Identity)
        ));
        let root = f.driver.root().unwrap();
        let bank = f.driver.into_checkpoint_root(root).unwrap();
        assert_eq!(FrozenBankIdentity::of(&bank), Some(root));
        assert!(bank.parent().is_none());
    }

    #[test]
    fn checkpoint_retires_branching_descendants_and_refuses_terminal_or_stale_identity() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false).bank;
        let (readmit, _) = f.export(root, 1, false, false);
        f.child(one, 4, false);
        let two = f.child(root, 2, false).bank;
        f.child(two, 5, false);
        let (occupied, originals) = f.export(root, 7, false, false);
        f.driver
            .ledger
            .insert_shreds(originals, None, false)
            .unwrap();
        f.driver.ledger.clear_unconfirmed_slot(7);
        let bank = f.driver.into_checkpoint_root(root).unwrap();
        assert_eq!(FrozenBankIdentity::of(&bank), Some(root));
        // The handoff additionally removes native repair placeholders, allowing
        // strict NativeIngress admission on the reopened ledger.
        let ledger = Blockstore::open(&f._dir.path().join("ledger")).unwrap();
        for slot in [1, 2, 4, 5] {
            assert!(ledger.get_data_shred(slot, 0).unwrap().is_none());
            assert!(ledger.meta(slot).unwrap().is_none());
        }
        for (_, meta) in ledger.slot_meta_iterator(0).unwrap() {
            assert!(
                meta.next_slots
                    .iter()
                    .all(|slot| ![1, 2, 4, 5].contains(slot))
            );
        }
        f.driver = NativeDriver::new(
            Arc::try_unwrap(bank).unwrap_or_else(|_| panic!("checkpoint retained a Bank owner")),
            ledger,
            NativeDriverLimits {
                banks: nz(8),
                slot_bytes: nz(1_000_000),
                ledger_payload_bytes: nz(100_000_000),
                vote_channel: nz(1),
                vote_transactions: nz(64),
                epoch_contexts: nz(16),
            },
        )
        .unwrap();
        assert!(f.replay(readmit, root).unwrap().is_some());
        assert!(f.driver.ledger.meta(7).unwrap().is_some());
        assert!(matches!(
            f.replay(occupied, root),
            Err(NativeDriverError::Ingress(NativeIngressError::Occupied(7)))
        ));
        for wrong_hash in [false, true] {
            let f = Fixture::new(4);
            let mut root = f.driver.root().unwrap();
            if wrong_hash {
                root.hash = Hash::new_unique();
            } else {
                root.bank_id += 1;
            }
            assert!(matches!(
                f.driver.project_bank(root),
                Err(NativeDriverError::Identity)
            ));
            assert!(matches!(
                f.driver.epoch_stakes(root, 0),
                Err(NativeDriverError::Identity)
            ));
            assert!(matches!(
                f.driver.into_checkpoint_root(root),
                Err(NativeDriverError::Identity)
            ));
        }
        let mut f = Fixture::new(4);
        let root = f.driver.root().unwrap();
        assert!(matches!(
            f.driver.project_bank(root),
            Err(NativeDriverError::NoExternalPin)
        ));
        assert_eq!(f.driver.epoch_stakes(root, 0).unwrap().epoch(), 0);
        let (expected, _) = f.export(root, 1, false, true);
        assert!(f.replay(expected, root).is_err());
        assert!(matches!(
            f.driver.project_bank(root),
            Err(NativeDriverError::Terminal)
        ));
        assert!(matches!(
            f.driver.into_checkpoint_root(root),
            Err(NativeDriverError::Terminal)
        ));
    }

    #[test]
    fn verified_gossip_uses_exact_hashes_and_is_bounded_without_oracle_evidence() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let (expected, _) = f.export(root, 1, false, false);
        let one = f.replay(expected, root).unwrap().unwrap().bank;
        let voter = f.vote.pubkey();
        assert!(
            f.driver
                .observe_verified_gossip(voter, root.slot, root.hash)
                .unwrap()
        );
        assert!(
            f.driver.gossip.is_empty(),
            "root evidence is never a parked switch proof"
        );
        assert!(
            f.driver
                .observe_verified_gossip(voter, one.slot, one.hash)
                .unwrap()
        );
        assert_eq!(f.driver.commitment.confirmed_hash(1), Some(one.hash));
        assert!(f.driver.propose_root().unwrap().is_none());
        assert!(
            !f.driver
                .observe_verified_gossip(voter, one.slot, one.hash)
                .unwrap()
        );
        assert!(
            !f.driver
                .observe_verified_gossip(Pubkey::new_unique(), 2, Hash::new_unique())
                .unwrap()
        );
        assert!(
            !f.driver
                .observe_verified_gossip(voter, u64::MAX, Hash::new_unique())
                .unwrap()
        );
        f.driver.limits.vote_transactions = nz(1);
        let hash = Hash::new_unique();
        assert!(f.driver.observe_verified_gossip(voter, 2, hash).unwrap());
        assert_eq!(f.driver.gossip.len(), 1);
        assert!(matches!(
            f.driver
                .observe_verified_gossip(voter, 3, Hash::new_unique()),
            Err(NativeDriverError::Capacity)
        ));
        assert!(!f.driver.is_terminal());
        assert_eq!(f.driver.commitment.confirmed_hash(3), None);
        f.driver.limits.vote_transactions = nz(2);
        // A conflicting hash crossing is terminal even though the actual Bank
        // remains frozen and no executed-oracle message was produced.
        assert!(matches!(
            f.driver
                .observe_verified_gossip(voter, 1, Hash::new_unique()),
            Err(NativeDriverError::Policy(NativePolicyError::Evidence))
        ));
        assert!(f.driver.is_terminal());
    }

    #[test]
    fn failed_oracle_latches_even_though_native_root_has_not_changed() {
        let mut f = Fixture::new(64);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        for slot in 1..=33 {
            parent = f.child(parent, slot, slot > 1).bank;
            f.driver.select().unwrap();
        }
        let proposal = f.driver.propose_root().unwrap().unwrap();
        // In this fixture the oracle has lost required executed attestations.
        let mut oracle = EvidenceOracle {
            votes: vec![],
            deny: false,
            calls: 0,
        };
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut oracle),
            Err(NativeDriverError::Oracle(_))
        ));
        assert!(f.driver.is_terminal());
        assert_eq!(f.driver.replay.root(), root.slot);
        assert!(matches!(
            f.driver.apply_root(&proposal, &mut oracle),
            Err(NativeDriverError::Terminal)
        ));
        assert_eq!(oracle.calls, 1);
    }
}
