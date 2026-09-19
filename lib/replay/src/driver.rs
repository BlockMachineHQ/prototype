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
//! This is a bounded fail-closed integration, not ReplayStage's dead-bank recovery:
//! failed execution does not continue through dead/popular-pruned ancestor-hashes
//! repair. Only successfully frozen Banks enter the duplicate verifier here.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
};

use bm_shred::{
    EpochStakeCatalog,
    window::{CompletedSlotVersion, RepairSelection, ShredWindow, WindowError},
};
use rayon::ThreadPool;
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;
use solana_ledger::blockstore::{Blockstore, BlockstoreError, blockstore_purge::PurgeType};
use solana_ledger::blockstore_processor::{TransactionStatusMessage, TransactionStatusSender};
use solana_pubkey::Pubkey;
use solana_runtime::{
    bank::{Bank, FrozenExternalAccountPin},
    vote_sender_types::{ReplayVoteMessage, ReplayVoteSender},
};
use solana_vote::vote_parser::ParsedVote;
use thiserror::Error;

use crate::{
    commitment::CommitmentTracker,
    execution::{
        AdmittedSlot, FrozenBankIdentity, Replay, ReplayError, ReplayNotifications, ReplayedSlot,
    },
    ingress::{Ingress, IngressError},
    policy::{
        InvalidationAuthorization, Policy, PolicyError, RootAuthorization, epoch_stake_context,
    },
};

#[path = "notifications.rs"]
mod notifications;
use notifications::Notifications;

#[derive(Clone, Copy, Debug)]
pub enum Execution {
    Rayon,
    /// Handler count for the production pool. Verification still uses the
    /// caller's Rayon pool. Native cache/pooling policy is unchanged.
    Unified {
        handlers: NonZeroUsize,
    },
}

pub struct DriverLimits {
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
    /// Independent caps on native consensus message hashes, ready simple votes,
    /// listener (voter, slot, hash) history, lifetime listener validators, and
    /// parked verified-gossip keys. Status payloads are drained without retention.
    pub vote_transactions: NonZeroUsize,
    /// Distinct authenticated epoch contexts. Retired only below all retained
    /// native Bank epoch caches and the commitment applied-floor epoch.
    pub epoch_contexts: NonZeroUsize,
    /// Maximum concurrently executing admitted replay attempts (pipeline
    /// depth). One preserves the historical fully-serial slot path.
    pub pipeline: NonZeroUsize,
}

#[derive(Debug, Error)]
pub enum DriverError {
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
    #[error(transparent)]
    Window(#[from] WindowError),
    #[error(transparent)]
    Ingress(#[from] IngressError),
    #[error(transparent)]
    Replay(#[from] ReplayError),
    #[error(transparent)]
    Policy(#[from] PolicyError),
}

/// Only produced after native execution AND verification and policy admission.
pub struct ExecutedSlot {
    pub originals: CompletedSlotVersion,
    pub bank: FrozenBankIdentity,
}

/// Explicit replacement selection, bound to exact bank lifetimes and original
/// shreds. Revalidated before retirement; the resulting frozen hash is checked
/// against commitment evidence before policy admission or publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacementAuthorization {
    pub invalidation: InvalidationAuthorization,
    pub parent: FrozenBankIdentity,
    pub originals: CompletedSlotVersion,
}

struct PendingReplacement {
    hash: Hash,
    parent: FrozenBankIdentity,
    originals: CompletedSlotVersion,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RootApplication {
    Applied,
}

/// Owned, read-only publication data from one exact frozen native lifetime.
/// The account pin survives Bank retirement under the backend's bounded-view
/// contract. It grants neither Bank mutation nor clean-checkpoint authority.
pub struct BankProjection {
    pub bank: FrozenBankIdentity,
    pub parent_slot: u64,
    pub block_id: Hash,
    pub block_height: u64,
    pub capitalization: u64,
    pub last_blockhash: Hash,
    pub accounts: FrozenExternalAccountPin,
    pub recency: BankRecency,
}

pub(crate) struct BankSelections {
    pub processed: FrozenBankIdentity,
    pub confirmed_slot: Option<u64>,
    pub confirmed_bank: Option<FrozenBankIdentity>,
    pub attested: Option<Hash>,
    pub finalized: Option<FrozenBankIdentity>,
}

/// Read-only native recency authority. Retains the exact frozen Bank (and its
/// native resources) until the last serving snapshot drops; exports no Bank handle.
pub struct BankRecency(Arc<Bank>);

impl BankRecency {
    pub fn is_blockhash_valid(&self, hash: &Hash) -> bool {
        self.0.is_blockhash_valid(hash)
    }

    pub fn last_valid_block_height(&self, hash: &Hash) -> Option<u64> {
        self.0.get_blockhash_last_valid_block_height(hash)
    }
}

impl BankProjection {
    pub(crate) fn from_frozen(bank: Arc<Bank>) -> Result<Self, DriverError> {
        let identity = FrozenBankIdentity::of(&bank).ok_or(DriverError::Identity)?;
        Ok(Self {
            bank: identity,
            parent_slot: bank.parent_slot(),
            block_id: bank.block_id().ok_or(DriverError::Identity)?,
            block_height: bank.block_height(),
            capitalization: bank.capitalization(),
            last_blockhash: bank.last_blockhash(),
            accounts: bank
                .frozen_external_account_pin()
                .ok_or(DriverError::NoExternalPin)?,
            recency: BankRecency(bank),
        })
    }
}

/// One admitted, executing replay attempt. Correlated by exact slot: the
/// driver refuses a second attempt on any occupied slot, retained or in-flight.
struct InFlight {
    bank_id: u64,
    expected: CompletedSlotVersion,
}

/// Ledger-admitted slot data waiting for its exact frozen parent. All
/// parent-independent admission work (window export, shred verification,
/// ledger insertion) is complete; `attach_window` performs only the parent
/// validation, native child construction and capture open.
pub struct PreparedSlot {
    pub(crate) expected: CompletedSlotVersion,
    leader: SlotLeader,
    shred_version: u16,
}

/// An admitted attempt ready for native execution on any thread. `execute`
/// and settlement together form the split that was previously one synchronous
/// `replay_window` call; workers carry this handle and return the result to
/// the coordinating feed thread.
pub struct WindowAttempt {
    /// Exact admitted originals for completion correlation.
    pub expected: CompletedSlotVersion,
    admitted: AdmittedSlot,
}

impl WindowAttempt {
    pub fn slot(&self) -> u64 {
        self.admitted.slot()
    }

    pub fn bank_id(&self) -> u64 {
        self.admitted.bank_id()
    }
}

pub struct Driver {
    ledger: Arc<Blockstore>,
    replay: Replay,
    // Declaration order matters: native pool/senders drop before collectors.
    notifications: Notifications,
    uses_scheduler: bool,
    ingress: Ingress,
    policy: Policy,
    commitment: CommitmentTracker,
    gossip: crate::gossip::Gossip,
    catalog: EpochStakeCatalog,
    retained: HashMap<u64, FrozenBankIdentity>,
    // Admitted attempts awaiting settlement, keyed by slot.
    in_flight: BTreeMap<u64, InFlight>,
    // Prepared attempts: ledger data admitted ahead of the frozen parent so
    // the parent-independent admission work overlaps the parent's execution.
    prepared: BTreeMap<u64, PreparedSlot>,
    limits: DriverLimits,
    ledger_bytes: usize,
    ledger_payloads: HashMap<u64, usize>,
    // Verified gossip waiting for its exact frozen hash, bounded by the
    // vote-transaction cap with highest-slot eviction. The transaction cap
    // also bounds this set; overflow drops the unadmittable remainder.
    pending_gossip: BTreeSet<(u64, Pubkey, Hash)>,
    // Each pending target reserves one Bank admission position. Retain only the
    // selected input, not an additional copy of every dumped descendant identity.
    replacements: BTreeMap<u64, PendingReplacement>,
    // Keep attested descendant targets after their executable branch retires.
    // No shred tag is guessed from these bank hashes. Bounded by banks as a
    // separate metadata allowance, retired with roots or a matching freeze.
    duplicate_repairs: BTreeMap<u64, Hash>,
    terminal: bool,
}

impl Driver {
    /// `ledger` must be the caller's classified, compatible native ledger; this
    /// constructor neither reopens runtime stores nor authorizes their reuse.
    pub fn new(
        root: Bank,
        ledger: Blockstore,
        limits: DriverLimits,
        identity: Pubkey,
    ) -> Result<Self, DriverError> {
        Self::new_with_execution(root, ledger, limits, identity, Execution::Rayon)
    }

    pub fn new_with_execution(
        root: Bank,
        ledger: Blockstore,
        limits: DriverLimits,
        node_identity: Pubkey,
        execution: Execution,
    ) -> Result<Self, DriverError> {
        if !root.is_frozen()
            || root.block_id().is_none()
            || root
                .feature_set
                .is_active(&agave_feature_set::alpenglow::id())
        {
            return Err(DriverError::Bootstrap);
        }
        let catalog = EpochStakeCatalog::new(root.epoch_schedule().clone());
        if root.epoch_stakes_map().len() > limits.epoch_contexts.get() {
            return Err(DriverError::Capacity);
        }
        for &epoch in root.epoch_stakes_map().keys() {
            catalog
                .publish(epoch_stake_context(&root, epoch)?)
                .map_err(PolicyError::from)?;
        }
        let identity = FrozenBankIdentity::of(&root).ok_or(DriverError::Bootstrap)?;
        let notifications =
            Notifications::new(limits.vote_channel.get(), limits.vote_transactions.get())?;
        let replay = match execution {
            Execution::Rayon => Replay::from_root(root, limits.banks)?,
            Execution::Unified { handlers } => {
                let scheduler = solana_unified_scheduler_pool::DefaultSchedulerPool::new(
                    Some(handlers.get()),
                    Some(0),
                    Some(notifications.statuses().clone()),
                    Some(notifications.votes().clone()),
                    None,
                );
                Replay::from_root_with_scheduler(root, limits.banks, scheduler)?
            }
        };
        let policy = Policy::new(&replay, limits.banks, node_identity)?;
        Ok(Self {
            ledger: Arc::new(ledger),
            replay,
            notifications,
            uses_scheduler: matches!(execution, Execution::Unified { .. }),
            policy,
            ingress: Ingress::new(limits.slot_bytes.get()),
            commitment: CommitmentTracker::new(identity.slot),
            gossip: crate::gossip::Gossip::new(identity.slot, limits.vote_transactions.get()),
            duplicate_repairs: BTreeMap::new(),
            catalog,
            retained: HashMap::from([(identity.slot, identity)]),
            in_flight: BTreeMap::new(),
            prepared: BTreeMap::new(),
            limits,
            ledger_bytes: 0,
            ledger_payloads: HashMap::new(),
            pending_gossip: BTreeSet::new(),
            replacements: BTreeMap::new(),
            terminal: false,
        })
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal
    }

    /// Shared scratch ledger handle for replay workers. Blockstore is a
    /// session-local execution database; all access stays within this driver.
    pub(crate) fn ledger_handle(&self) -> Arc<Blockstore> {
        Arc::clone(&self.ledger)
    }

    /// Cloned native event senders for a worker's provisional notifications.
    pub(crate) fn notification_senders(&self) -> (ReplayVoteSender, TransactionStatusSender) {
        (
            self.notifications.votes().clone(),
            self.notifications.statuses().clone(),
        )
    }

    /// Configured maximum number of concurrently executing attempts.
    pub fn pipeline_depth(&self) -> usize {
        self.limits.pipeline.get()
    }

    /// Number of attempts currently admitted and awaiting settlement.
    pub fn in_flight_slots(&self) -> usize {
        self.in_flight.len()
    }

    /// Early publication of a worker-frozen Bank before its full settle, so
    /// the next linear child can be admitted while the coordinator runs the
    /// notification fence and policy admission. The full settle must follow
    /// in the same step; any settle failure still latches the driver
    /// terminal, so a pre-registered entry can never outlive its slot.
    pub(crate) fn pre_register_bank(&mut self, identity: FrozenBankIdentity) {
        self.retained.insert(identity.slot, identity);
    }

    fn settle_in_flight(&mut self, slot: u64) {
        self.in_flight.remove(&slot);
        metrics::gauge!(crate::metrics::PIPELINE_IN_FLIGHT).set(self.in_flight.len() as f64);
    }

    #[cfg(test)]
    pub(crate) fn set_vote_transaction_cap(&mut self, cap: NonZeroUsize) {
        self.limits.vote_transactions = cap;
    }

    #[cfg(test)]
    pub(crate) fn set_pipeline(&mut self, pipeline: NonZeroUsize) {
        self.limits.pipeline = pipeline;
    }

    fn ready(&self) -> Result<(), DriverError> {
        if self.terminal {
            Err(DriverError::Terminal)
        } else {
            Ok(())
        }
    }

    pub fn root(&self) -> Result<FrozenBankIdentity, DriverError> {
        self.ready()?;
        self.retained
            .get(&self.replay.root())
            .copied()
            .ok_or(DriverError::Identity)
    }

    pub fn project_bank(
        &self,
        identity: FrozenBankIdentity,
    ) -> Result<BankProjection, DriverError> {
        self.ready()?;
        let bank = self.exact_bank(identity)?;
        BankProjection::from_frozen(bank)
    }

    pub(crate) fn bank_selections(&self) -> Result<BankSelections, DriverError> {
        let root = self.root()?;
        let processed = self
            .retained
            .get(&self.policy.processed_slot())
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
        Ok(BankSelections {
            processed,
            confirmed_slot,
            confirmed_bank,
            attested,
            finalized,
        })
    }

    pub(crate) fn visible_confirmations(&self) -> impl Iterator<Item = u64> + '_ {
        // OptimisticallyConfirmed is slot-only in the pinned RPC tracker. Walk
        // each actual frozen Bank's parents, oldest first, rather than inventing
        // a numeric range or requiring direct hash evidence for its ancestors.
        self.commitment
            .confirmed_entries()
            .filter_map(|(slot, _)| self.replay.bank(slot))
            .flat_map(|bank| {
                bank.parents_inclusive()
                    .iter()
                    .rev()
                    .filter(|bank| bank.is_frozen())
                    .map(|bank| bank.slot())
                    .collect::<Vec<_>>()
            })
    }

    pub fn propose_replacement(
        &self,
        stale: FrozenBankIdentity,
        replacement_hash: Hash,
        parent: FrozenBankIdentity,
        originals: CompletedSlotVersion,
    ) -> Result<ReplacementAuthorization, DriverError> {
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
            return Err(DriverError::Identity);
        }
        for id in &invalidation.retired {
            self.exact_bank(*id)?;
            if self.ledger.is_root(id.slot) {
                return Err(PolicyError::Confirmation(id.slot).into());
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
            return Err(DriverError::Capacity);
        }
        Ok(ReplacementAuthorization {
            invalidation,
            parent,
            originals,
        })
    }

    /// Synchronous, exclusive, revalidated retirement. Standalone users must
    /// retire their exact external captures as well; Feed coordinates the
    /// window handoff. Failure after the first side effect is terminal.
    pub fn retire_replacement(
        &mut self,
        proposal: &ReplacementAuthorization,
    ) -> Result<(), DriverError> {
        self.ready()?;
        // Retirement mutates fork ancestry and purges ledger slots; an
        // in-flight attempt could be executing a descendant of a retired leaf.
        // Callers gate on quiescence; reaching this non-terminal is a bug.
        if !self.in_flight.is_empty() {
            return Err(DriverError::StaleReplacement);
        }
        if self.propose_replacement(
            proposal.invalidation.stale,
            proposal.invalidation.replacement_hash,
            proposal.parent,
            proposal.originals,
        )? != *proposal
        {
            return Err(DriverError::StaleReplacement);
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
        self.pending_gossip.retain(|(slot, _, hash)| {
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
    ) -> Result<Arc<Bank>, DriverError> {
        if self.retained.get(&identity.slot) != Some(&identity) {
            return Err(DriverError::Identity);
        }
        self.replay
            .bank_exact(identity)
            .ok_or(DriverError::Identity)
    }

    /// Build a fresh repair projection from exact native lifetimes and window
    /// generations. `originals` must cover every retained non-root Bank exactly
    /// once. Repair refresh does not select/vote or apply a consensus root.
    pub(crate) fn repair_selection(
        &mut self,
        window: &ShredWindow,
        originals: &[(FrozenBankIdentity, CompletedSlotVersion)],
    ) -> Result<RepairSelection, DriverError> {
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
            return Err(DriverError::Identity);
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
                return Err(DriverError::Identity);
            }
            let version = window
                .repair_version(identity.slot, original.version_tag)
                .ok_or(DriverError::Identity)?;
            versions.insert(identity.slot, (identity, version));
        }
        self.terminal = true;
        self.policy
            .check_duplicates(&self.replay, &self.ledger, &self.commitment)?;
        let hsf = self.policy.hsf();
        let mut selection = RepairSelection {
            root: root.slot,
            confirmed_chain: vec![root.slot],
            duplicate_repairs: self.duplicate_repairs.clone(),
            ..Default::default()
        };
        for (&slot, &(identity, version)) in &versions {
            let key = (slot, identity.hash);
            let valid = hsf.is_candidate(&key).ok_or(DriverError::Identity)?;
            if !valid {
                selection.invalid_versions.insert((slot, version));
            }
            let local = hsf.is_duplicate_confirmed(&key) == Some(true);
            if local && valid {
                selection.versions.insert(slot, version);
            }
        }
        selection
            .duplicate_repairs
            .extend(self.policy.duplicate_repairs());
        let best = hsf.best_overall_slot();
        let mut cursor = *self
            .retained
            .get(&best.0)
            .filter(|id| id.hash == best.1)
            .ok_or(DriverError::Identity)?;
        let mut path = Vec::new();
        while cursor != root {
            if path.len() >= self.limits.banks.get() {
                return Err(DriverError::Identity);
            }
            path.push(cursor);
            cursor = self
                .exact_bank(cursor)?
                .parent()
                .and_then(|parent| FrozenBankIdentity::of(&parent))
                .ok_or(DriverError::Identity)?;
        }
        let mut confirmed_prefix = true;
        for identity in path.into_iter().rev() {
            let key = (identity.slot, identity.hash);
            if hsf.is_candidate(&key) != Some(true) {
                break;
            }
            let &(mapped, version) = versions.get(&identity.slot).ok_or(DriverError::Identity)?;
            if mapped != identity {
                return Err(DriverError::Identity);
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

    /// Immutable consensus stakes from an exact native Bank, for bridge
    /// consumers. No mutable catalog or native Bank handle escapes.
    pub fn epoch_stakes(
        &self,
        identity: FrozenBankIdentity,
        epoch: u64,
    ) -> Result<bm_shred::EpochStakeContext, DriverError> {
        self.ready()?;
        Ok(epoch_stake_context(
            self.exact_bank(identity)?.as_ref(),
            epoch,
        )?)
    }

    /// Full transactions preserve native authorization, history and ordering.
    /// Gossip-intake capacity pressure drops the batch instead of poisoning
    /// the driver; every other failure remains terminal.
    pub fn observe_gossip_transactions(
        &mut self,
        transactions: &[solana_transaction::Transaction],
    ) -> Result<(), DriverError> {
        self.ready()?;
        self.terminal = true;
        let events =
            match self
                .gossip
                .process(&self.replay, &self.ledger, transactions.to_vec(), vec![])
            {
                Ok(events) => events,
                Err(DriverError::Capacity) => {
                    self.terminal = false;
                    return Err(DriverError::Capacity);
                }
                Err(error) => return Err(error),
            };
        self.commitment
            .observe_confirmations(events.optimistic, events.duplicate);
        let mut evicted = 0u64;
        for (voter, slot, hash) in events.gossip {
            if !self.policy.hsf().contains_block(&(slot, hash)) {
                let key = (slot, voter, hash);
                if !self.pending_gossip.contains(&key) {
                    while self.pending_gossip.len() >= self.limits.vote_transactions.get() {
                        match self.pending_gossip.last() {
                            Some(&last) if last.0 > slot => {
                                self.pending_gossip.pop_last();
                                evicted += 1;
                            }
                            _ => break,
                        }
                    }
                    if self.pending_gossip.len() < self.limits.vote_transactions.get() {
                        self.pending_gossip.insert(key);
                    } else {
                        evicted += 1;
                    }
                }
            }
            self.policy.observe_gossip(voter, slot, hash);
        }
        metrics::counter!(crate::metrics::PARKED_EVICTED, "set" => "pending").increment(evicted);
        metrics::gauge!(crate::metrics::PENDING_GOSSIP_KEYS).set(self.pending_gossip.len() as f64);
        self.policy
            .check_duplicates(&self.replay, &self.ledger, &self.commitment)?;
        self.terminal = false;
        Ok(())
    }

    /// Consume admission/policy ownership, explicitly discard unrooted leaves
    /// deepest first, then let Replay join scheduler ownership. The returned
    /// root is for the checkpoint serializer, not a clean-store receipt.
    pub fn into_checkpoint_root(
        mut self,
        identity: FrozenBankIdentity,
    ) -> Result<Arc<Bank>, DriverError> {
        self.ready()?;
        if self.root()? != identity {
            return Err(DriverError::Identity);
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
    ///
    /// Synchronous admit + execute + settle. The split surface used by the
    /// pipelined feed is `admit_window`, `execute_attempt`, `complete_window`.
    pub fn replay_window(
        &mut self,
        window: &ShredWindow,
        expected: CompletedSlotVersion,
        parent: FrozenBankIdentity,
        leader: SlotLeader,
        shred_version: u16,
        pool: &rayon::ThreadPool,
    ) -> Result<Option<ExecutedSlot>, DriverError> {
        let attempt =
            match self.admit_window(window, expected, parent, leader, shred_version, Some(pool))? {
                Some(attempt) => attempt,
                None => return Ok(None),
            };
        let (votes, statuses) = self.notification_senders();
        let result = Self::execute_attempt(&self.ledger, pool, &votes, &statuses, attempt);
        self.complete_window(expected, result)
    }

    /// Full synchronous admission (replacement flows and direct callers):
    /// validate the exact frozen parent and replacement evidence first, then
    /// run the parent-independent preparation and attach in one call.
    /// Returns the registered in-flight attempt, or `None` when the window
    /// cannot export the exact version yet. Errors after the first side
    /// effect are terminal.
    pub fn admit_window(
        &mut self,
        window: &ShredWindow,
        expected: CompletedSlotVersion,
        parent: FrozenBankIdentity,
        leader: SlotLeader,
        shred_version: u16,
        verify_pool: Option<&ThreadPool>,
    ) -> Result<Option<WindowAttempt>, DriverError> {
        self.ready()?;
        if let Some(selected) = self.replacements.get(&expected.slot) {
            if selected.originals != expected || selected.parent != parent {
                return Err(DriverError::Identity);
            }
            if self.commitment.evidence_failed()
                || self.commitment.conflicting_duplicate_confirmed().is_some()
                || self.commitment.duplicate_hash(expected.slot) != Some(selected.hash)
            {
                return Err(PolicyError::Evidence.into());
            }
            self.policy.validate_replacement_parent(
                &self.replay,
                &self.commitment,
                parent,
                expected.slot,
            )?;
        }
        // Preflight the parent BEFORE any ledger side effect, preserving the
        // historical contract that parent mismatches never mutate state.
        let parent_bank = self
            .replay
            .bank_exact(parent)
            .ok_or(DriverError::Identity)?;
        if self.retained.get(&parent.slot) != Some(&parent)
            || parent.slot < self.replay.root()
            || expected.parent_slot != parent.slot
            || expected.slot <= parent.slot
            || parent_bank.block_id() != Some(expected.parent_block_id)
            || self.retained.contains_key(&expected.slot)
            || self.in_flight.contains_key(&expected.slot)
        {
            return Err(DriverError::Identity);
        }
        drop(parent_bank);
        let prepared =
            self.prepare_validated(window, expected, leader, shred_version, verify_pool)?;
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        let _ = prepared;
        self.attach_window(expected.slot, parent).map(Some)
    }

    /// Parent-independent preparation: capacity, bounded window export,
    /// shred verification and native ledger insertion. The slot's data sits
    /// in the ledger ready for `attach_window` once its exact frozen parent
    /// is published; until then it is neither a Bank nor executable.
    /// Replacement slots are refused (replacement admission stays
    /// synchronous because its evidence binds the exact parent).
    pub fn prepare_window(
        &mut self,
        window: &ShredWindow,
        expected: CompletedSlotVersion,
        leader: SlotLeader,
        shred_version: u16,
        verify_pool: Option<&ThreadPool>,
    ) -> Result<Option<PreparedSlot>, DriverError> {
        self.ready()?;
        if self.replacements.contains_key(&expected.slot) {
            return Err(DriverError::Identity);
        }
        // Children may only be prepared once their parent's ledger data
        // exists: inserting a child first would create the parent's
        // placeholder meta and poison the parent's own admission. In the
        // linear catch-up flow slot N+1's parent (N) is already
        // ledger-admitted while N executes, so preparation still overlaps.
        // Defer (None) until then; the synchronous admission path preflights
        // an executed parent instead and is unaffected.
        if self.ledger.meta(expected.parent_slot)?.is_none() {
            return Ok(None);
        }
        self.prepare_validated(window, expected, leader, shred_version, verify_pool)
    }

    /// Shared preparation body. Callers must have validated replacement
    /// evidence when the slot is a replacement target.
    fn prepare_validated(
        &mut self,
        window: &ShredWindow,
        expected: CompletedSlotVersion,
        leader: SlotLeader,
        shred_version: u16,
        verify_pool: Option<&ThreadPool>,
    ) -> Result<Option<PreparedSlot>, DriverError> {
        if self.retained.contains_key(&expected.slot)
            || self.in_flight.contains_key(&expected.slot)
            || self.prepared.contains_key(&expected.slot)
        {
            return Err(DriverError::Identity);
        }
        // Occupied positions: retained banks, in-flight attempts, prepared
        // slots and pending replacement positions, with the expected slot's
        // own pending replacement (consumed by this very admission) counted
        // once.
        let occupied = self.retained.len()
            + self.in_flight.len()
            + self.prepared.len()
            + self
                .replacements
                .keys()
                .filter(|slot| {
                    !self.retained.contains_key(slot)
                        && !self.in_flight.contains_key(slot)
                        && !self.prepared.contains_key(slot)
                })
                .count()
            - usize::from(self.replacements.contains_key(&expected.slot));
        if occupied >= self.limits.banks.get() {
            return Err(DriverError::Capacity);
        }
        let remaining = self.limits.ledger_payload_bytes.get() - self.ledger_bytes;
        if remaining == 0 {
            return Err(DriverError::Capacity);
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
            return Err(DriverError::Identity);
        }
        // Everything after this point may have native/policy side effects.
        self.terminal = true;
        self.ingress.admit(
            &self.ledger,
            &export,
            expected,
            &leader.id,
            shred_version,
            verify_pool,
        )?;
        let payload_bytes = export
            .shreds
            .iter()
            .map(|s| s.payload().len())
            .sum::<usize>();
        self.ledger_bytes += payload_bytes;
        self.ledger_payloads.insert(expected.slot, payload_bytes);
        self.prepared.insert(
            expected.slot,
            PreparedSlot {
                expected,
                leader,
                shred_version,
            },
        );
        self.terminal = false;
        Ok(Some(PreparedSlot {
            expected,
            leader,
            shred_version,
        }))
    }

    /// Attach a prepared slot to its exact frozen parent: validation, native
    /// child construction, capture open and in-flight registration. On a
    /// parent mismatch or pipeline pressure the preparation stays registered
    /// for a later attach.
    pub fn attach_window(
        &mut self,
        slot: u64,
        parent: FrozenBankIdentity,
    ) -> Result<WindowAttempt, DriverError> {
        self.ready()?;
        let (expected, leader, shred_version) = match self.prepared.get(&slot) {
            Some(prepared) => (prepared.expected, prepared.leader, prepared.shred_version),
            None => return Err(DriverError::Identity),
        };
        // Replacement targets re-validate their exact evidence here: a
        // prepared slot can become a replacement target between preparation
        // and attach, and the synchronous path funnels through here too.
        if let Some(selected) = self.replacements.get(&expected.slot) {
            if selected.originals != expected || selected.parent != parent {
                return Err(DriverError::Identity);
            }
            if self.commitment.evidence_failed()
                || self.commitment.conflicting_duplicate_confirmed().is_some()
                || self.commitment.duplicate_hash(expected.slot) != Some(selected.hash)
            {
                return Err(PolicyError::Evidence.into());
            }
            self.policy.validate_replacement_parent(
                &self.replay,
                &self.commitment,
                parent,
                expected.slot,
            )?;
        }
        let parent_bank = match self.replay.bank_exact(parent) {
            Some(bank) => bank,
            None => return Err(DriverError::Identity),
        };
        if self.retained.get(&parent.slot) != Some(&parent)
            || parent.slot < self.replay.root()
            || expected.parent_slot != parent.slot
            || expected.slot <= parent.slot
            || parent_bank.block_id() != Some(expected.parent_block_id)
            || self.retained.contains_key(&expected.slot)
            || self.in_flight.contains_key(&expected.slot)
        {
            return Err(DriverError::Identity);
        }
        drop(parent_bank);
        if self.in_flight.len() >= self.limits.pipeline.get() {
            return Err(DriverError::Capacity);
        }
        self.prepared.remove(&expected.slot);
        self.terminal = true;
        self.notifications.begin(expected.slot)?;
        let admitted = match self.replay.admit_child(
            &self.ledger,
            expected.slot,
            Some(parent),
            leader,
            shred_version,
            Some(0),
        ) {
            Ok(admitted) => admitted,
            Err(error) => {
                // End the opened capture so a later close cannot strand it;
                // the driver is already terminal from the side effects above.
                let _ = self.notifications.fence(expected.slot);
                return Err(error.into());
            }
        };
        let bank_id = admitted.bank_id();
        self.in_flight
            .insert(expected.slot, InFlight { bank_id, expected });
        self.terminal = false;
        metrics::gauge!(crate::metrics::PIPELINE_IN_FLIGHT).set(self.in_flight.len() as f64);
        Ok(WindowAttempt { expected, admitted })
    }

    /// Native execution of one admitted attempt. Runs the pinned processor
    /// with both execution and verification joins and no shared driver state,
    /// so any thread (including a replay worker) may run it. The coordinated
    /// result must be settled through `complete_window` on the driver thread.
    pub fn execute_attempt(
        ledger: &Blockstore,
        pool: &ThreadPool,
        votes: &ReplayVoteSender,
        statuses: &TransactionStatusSender,
        attempt: WindowAttempt,
    ) -> Result<ReplayedSlot, ReplayError> {
        attempt.admitted.execute(
            ledger,
            pool,
            ReplayNotifications {
                votes: Some(votes),
                transactions: Some(statuses),
                ..Default::default()
            },
        )
    }

    /// Settle one admitted attempt on the coordinator thread: fence its
    /// notification capture, verify identities, then run policy/commitment
    /// admission exactly as the synchronous path did.
    ///
    /// Returns `Ok(None)` when a root application pruned the attempt's Bank
    /// off the rooted lineage while it executed; the attempt is dropped and
    /// its ledger data purged without publication. Any other failure is
    /// terminal for the driver, matching the historical fail-closed contract.
    pub fn complete_window(
        &mut self,
        expected: CompletedSlotVersion,
        result: Result<ReplayedSlot, ReplayError>,
    ) -> Result<Option<ExecutedSlot>, DriverError> {
        self.ready()?;
        let bank_id = match self.in_flight.get(&expected.slot) {
            Some(in_flight) if in_flight.expected == expected => in_flight.bank_id,
            _ => return Err(DriverError::Identity),
        };
        self.terminal = true;
        // A root application may have pruned this attempt's Bank from the
        // fork tree while it executed. Native pruning only drops the map
        // entry; the worker's Bank reference kept the account view alive.
        // Such an attempt is dropped: fence the capture to clear it, settle
        // the registration and purge the now-unreferenced ledger data.
        if self.replay.bank(expected.slot).is_none() {
            let capture = self.notifications.fence(expected.slot);
            capture?;
            self.replay.drop_admitted(expected.slot, bank_id)?;
            self.settle_in_flight(expected.slot);
            self.retained.remove(&expected.slot);
            self.purge_retired_slot(expected.slot)?;
            self.terminal = false;
            metrics::counter!(crate::metrics::PIPELINE_DROPPED).increment(1);
            return Ok(None);
        }
        // Native execution and verification have both completed. A collector
        // fence drains every queued message even though pool senders stay live.
        // On unwind no fence/publication occurs; collectors keep draining until
        // native pool destruction, before their own teardown in field order.
        let capture = self.notifications.fence(expected.slot);
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                if matches!(error, ReplayError::Interrupted) {
                    self.replay.poison();
                }
                self.replay.fail_admitted(expected.slot, bank_id)?;
                self.settle_in_flight(expected.slot);
                return Err(error.into());
            }
        };
        let (votes, statuses) = capture?;
        let identity = FrozenBankIdentity::of(&result.bank).ok_or(DriverError::Identity)?;
        // Settlement below keeps the frozen Bank in the fork tree exactly as
        // the synchronous path did: these post-execution refusals latch the
        // driver terminal without unwinding native state.
        let settle = |replay: &mut Replay| replay.finish_admitted(expected.slot, bank_id);
        if self
            .replacements
            .get(&expected.slot)
            .is_some_and(|selected| identity.hash != selected.hash)
        {
            let _ = settle(&mut self.replay);
            self.settle_in_flight(expected.slot);
            return Err(PolicyError::ReplacementEvidence.into());
        }
        if result.used_scheduler != self.uses_scheduler
            || identity.slot != expected.slot
            || result.bank.block_id() != Some(expected.block_id)
            || result
                .bank
                .feature_set
                .is_active(&agave_feature_set::alpenglow::id())
        {
            let _ = settle(&mut self.replay);
            self.settle_in_flight(expected.slot);
            return Err(DriverError::Identity);
        }
        let votes = votes.finish(identity)?;
        statuses.finish(identity)?;
        let _ = settle(&mut self.replay);
        self.settle_in_flight(expected.slot);
        // Execution is complete; subsequent consensus admission/selection is a
        // separate boundary and cannot turn vote/reset work into executed slots.
        metrics::counter!(crate::metrics::EXECUTED_SLOTS).increment(1);
        // Candidate epoch caches are fork-local. In particular E+1/E+2 may
        // differ in stake or authorized voter across candidates. Only successful
        // root application may extend the shared commitment/gossip authority.
        self.policy.admit(&self.replay, identity)?;
        self.pending_gossip
            .retain(|(slot, _, hash)| (*slot, *hash) != (identity.slot, identity.hash));
        self.commitment.note_frozen(identity.slot);
        let events = self
            .gossip
            .process(&self.replay, &self.ledger, vec![], votes)?;
        self.commitment
            .observe_confirmations(events.optimistic, events.duplicate);
        self.policy
            .check_duplicates(&self.replay, &self.ledger, &self.commitment)?;
        if self.commitment.evidence_failed()
            || self.commitment.conflicting_duplicate_confirmed().is_some()
        {
            return Err(PolicyError::Evidence.into());
        }
        self.retained.insert(identity.slot, identity);
        self.replacements.remove(&identity.slot);
        if self.duplicate_repairs.get(&identity.slot) == Some(&identity.hash) {
            self.duplicate_repairs.remove(&identity.slot);
        }
        self.terminal = false;
        Ok(Some(ExecutedSlot {
            originals: expected,
            bank: identity,
        }))
    }

    pub fn select(&mut self) -> Result<Option<FrozenBankIdentity>, DriverError> {
        self.ready()?;
        self.terminal = true;
        self.policy
            .check_duplicates(&self.replay, &self.ledger, &self.commitment)?;
        let selected = self.policy.select(&self.replay, &mut self.commitment)?;
        self.terminal = false;
        Ok(selected)
    }

    /// Propose the production local Tower root, bound to exact Bank lifetimes.
    pub fn propose_root(&mut self) -> Result<Option<RootAuthorization>, DriverError> {
        self.ready()?;
        self.terminal = true;
        let proposal = self.policy.authorize_root(&self.replay, &self.commitment)?;
        self.terminal = false;
        Ok(proposal)
    }

    pub fn apply_root(
        &mut self,
        proposal: &RootAuthorization,
    ) -> Result<RootApplication, DriverError> {
        self.ready()?;
        if proposal
            .source_lineage
            .iter()
            .any(|id| self.exact_bank(*id).is_err())
        {
            return Err(DriverError::StaleRoot);
        }
        if self.propose_root()?.as_ref() != Some(proposal) {
            return Err(DriverError::StaleRoot);
        }
        let root_bank = self.exact_bank(proposal.root)?;
        // Predict precisely the native retained set for the pruning floor
        // (BankForks::get_non_rooted). Preflight is read-only and
        // precedes ledger and account-root side effects.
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
        self.terminal = true;
        if self
            .policy
            .authorize_root(&self.replay, &self.commitment)?
            .as_ref()
            != Some(proposal)
        {
            return Err(DriverError::StaleRoot);
        }
        // Production votor/root_utils::check_and_handle_new_root: capture
        // parents before squash; mark ledger roots before BankForks publication.
        // No numeric slot range (which could include competing forks) is rooted.
        let root_bank = self.exact_bank(proposal.root)?;
        let mut rooted_slots: Vec<_> = root_bank.parents().iter().map(|bank| bank.slot()).collect();
        rooted_slots.push(root_bank.slot());
        drop(root_bank);
        self.ledger.set_roots(rooted_slots.iter())?;
        self.replay
            .apply_selected_bank(proposal.root, Some(proposal.supermajority_root))?;
        metrics::gauge!(crate::metrics::APPLIED_ROOT_SLOT).set(proposal.root.slot as f64);
        // The private catalog has not changed since preflight. Keep the same
        // shared catalog object used by commitment, publishing only now that
        // native storage/BankForks root application has succeeded.
        self.catalog.prune_below(oldest_epoch);
        for context in root_contexts {
            self.catalog.publish(context).map_err(PolicyError::from)?;
        }
        self.ledger.slots_stats.mark_rooted(proposal.root.slot);
        self.policy.note_applied_root(&self.replay, proposal.root)?;
        self.commitment.note_applied_root(proposal.root.slot);
        let root_bank = self.exact_bank(proposal.root)?;
        self.gossip.root(&root_bank, &self.ledger);
        self.retained
            .retain(|_, identity| self.replay.bank_exact(*identity).is_some());
        self.replacements.retain(|slot, plan| {
            *slot > proposal.root.slot && self.retained.get(&plan.parent.slot) == Some(&plan.parent)
        });
        self.duplicate_repairs
            .retain(|slot, _| *slot > proposal.root.slot);
        self.pending_gossip
            .retain(|(slot, _, _)| *slot >= proposal.root.slot);
        self.prune_ledger()?;
        self.terminal = false;
        Ok(RootApplication::Applied)
    }

    /// Stage a root's native contexts without publishing a candidate into the
    /// shared catalog. Existing root-authoritative epochs are immutable, including
    /// authorized-voter identity. Account for retirement before checking capacity.
    fn prepare_root_epochs(
        &self,
        root: &Bank,
        oldest_epoch: u64,
    ) -> Result<Vec<bm_shred::EpochStakeContext>, DriverError> {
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
                    return Err(PolicyError::ConflictingEpoch(epoch).into());
                }
            } else {
                count += usize::from(epoch >= oldest_epoch);
            }
            if epoch >= oldest_epoch {
                contexts.push(context);
            }
        }
        if count > self.limits.epoch_contexts.get() {
            return Err(DriverError::Capacity);
        }
        Ok(contexts)
    }

    fn purge_retired_slot(&mut self, slot: u64) -> Result<(), DriverError> {
        // Never erase data for a retained native Bank, even if a stale caller
        // has already removed its bookkeeping entry.
        if self.retained.contains_key(&slot) || self.replay.bank(slot).is_some() {
            return Err(DriverError::Identity);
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

    fn prune_ledger(&mut self) -> Result<(), DriverError> {
        // BankForks::get_non_rooted can keep ancestors below the root
        // down to highest_supermajority_root. Use actual native retention, not
        // slot < root, so those Banks' ledger data survives too. In-flight
        // attempts' data is excluded until their completion settles it.
        let mut retired: Vec<_> = self
            .ledger_payloads
            .keys()
            .copied()
            .filter(|slot| !self.retained.contains_key(slot) && !self.in_flight.contains_key(slot))
            .collect();
        retired.sort_unstable_by_key(|slot| std::cmp::Reverse(*slot));
        for slot in retired {
            self.purge_retired_slot(slot)?;
        }
        Ok(())
    }
}

/// Provisional evidence only. Never finish before replay_child returns success:
/// Freeze can precede asynchronous verification completion. On refusal keep
/// consuming so blocking native sends cannot strand execution/verification joins.
#[derive(Default)]
struct StatusDrain {
    slot: u64,
    frozen: Option<FrozenBankIdentity>,
    failed: bool,
}

impl StatusDrain {
    fn new(slot: u64) -> Self {
        Self {
            slot,
            ..Self::default()
        }
    }

    #[cfg(test)]
    fn consume(receiver: crossbeam_channel::Receiver<TransactionStatusMessage>, slot: u64) -> Self {
        let mut drain = Self::new(slot);
        for message in receiver {
            drain.push(message);
        }
        drain
    }

    fn push(&mut self, message: TransactionStatusMessage) {
        let drain = self;
        if drain.failed {
            return;
        }
        match message {
            TransactionStatusMessage::Freeze(bank) => {
                let identity = FrozenBankIdentity::of(&bank);
                if bank.slot() != drain.slot || identity.is_none() || drain.frozen.is_some() {
                    drain.failed = true;
                }
                drain.frozen = identity;
            }
            TransactionStatusMessage::Batch((batch, work)) => {
                if batch.slot != drain.slot
                    || work.is_some()
                    || batch.transactions.len() != batch.commit_results.len()
                    || batch.transactions.len() != batch.transaction_indexes.len()
                {
                    drain.failed = true;
                }
            }
        }
    }

    fn finish(self, bank: FrozenBankIdentity) -> Result<(), DriverError> {
        if self.failed || self.frozen != Some(bank) {
            return Err(DriverError::Notifications);
        }
        Ok(())
    }
}

#[derive(Default)]
struct VoteDrain {
    bank: Option<(u64, u64)>,
    buffer: solana_core::cluster_info_vote_listener::VoteBuffer,
    hashes: HashSet<Hash>,
    ready: Vec<ParsedVote>,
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
        match &message {
            ReplayVoteMessage::Executed { message_hash, .. } => {
                if !drain.hashes.contains(message_hash) && drain.hashes.len() >= cap {
                    drain.failed = true;
                    return;
                }
                drain.hashes.insert(*message_hash);
            }
            ReplayVoteMessage::Verified { message_hashes, .. } => {
                for hash in message_hashes {
                    if !drain.hashes.contains(hash) && drain.hashes.len() >= cap {
                        drain.failed = true;
                        break;
                    }
                    drain.hashes.insert(*hash);
                }
            }
            _ => {}
        }
        if !drain.failed {
            let ready = drain
                .buffer
                .receive_and_collect_ready_votes(std::iter::once(message));
            if drain.ready.len().saturating_add(ready.len()) > cap {
                drain.failed = true;
            } else {
                drain.ready.extend(ready);
            }
        }
    }

    fn finish(self, bank: FrozenBankIdentity) -> Result<Vec<ParsedVote>, DriverError> {
        if self.failed || self.bank.is_some_and(|id| id != (bank.bank_id, bank.slot)) {
            return Err(DriverError::Notifications);
        }
        Ok(self.ready)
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

    // Same pinned-native genesis/PoH/TowerSync fixture as policy and the
    // paired native replay tests. AccountsDb construction is test-only.
    struct Fixture {
        driver: Driver,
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
            Self::with_execution(banks, Execution::Rayon)
        }

        fn with_execution(banks: usize, execution: Execution) -> Self {
            Self::with_capture_limit(banks, execution, 8192)
        }

        fn with_capture_limit(banks: usize, execution: Execution, cap: usize) -> Self {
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
            let driver = Driver::new_with_execution(
                bank,
                ledger,
                DriverLimits {
                    banks: nz(banks),
                    slot_bytes: nz(1_000_000),
                    ledger_payload_bytes: nz(100_000_000),
                    vote_channel: nz(1),
                    vote_transactions: nz(cap),
                    epoch_contexts: nz(16),
                    pipeline: nz(1),
                },
                Pubkey::new_unique(),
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

        fn vote_transaction(&self, slot: u64, hash: Hash) -> solana_transaction::Transaction {
            let bank = self.driver.replay.bank(self.driver.replay.root()).unwrap();
            solana_vote::vote_transaction::new_tower_sync_transaction(
                solana_vote_program::vote_state::TowerSync::new_from_slots(vec![slot], hash, None),
                bank.last_blockhash(),
                &self.leader,
                &self.vote,
                &self.vote,
                None,
            )
        }

        fn gossip(&mut self, slot: u64, hash: Hash) -> Result<(), DriverError> {
            self.driver
                .observe_gossip_transactions(&[self.vote_transaction(slot, hash)])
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
        ) -> Result<Option<ExecutedSlot>, DriverError> {
            self.driver.replay_window(
                &self.window,
                expected,
                parent,
                self.leader(),
                17,
                &self.pool,
            )
        }

        fn child(&mut self, parent: FrozenBankIdentity, slot: u64, vote: bool) -> ExecutedSlot {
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
    fn non_simple_votes_do_not_enter_consensus_and_failures_are_fenced() {
        execution_controls(Execution::Rayon);
    }

    #[test]
    fn unified_scheduler_drains_statuses_and_verification_failures() {
        execution_controls(Execution::Unified { handlers: nz(2) });
    }

    fn execution_controls(execution: Execution) {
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
                        Err(DriverError::Replay(_))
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
                if control == 2 {
                    assert_eq!(
                        status,
                        Err(solana_transaction_error::TransactionError::ProgramAccountNotFound)
                    );
                }
                // No simple vote was emitted to commitment, even on success.
                assert_eq!(f.driver.commitment.confirmed_hash(1), None);
                // Landed lockouts are a separate native duplicate source. The
                // production Tower helper must see successful non-simple votes.
                assert_eq!(
                    f.driver
                        .policy
                        .hsf()
                        .is_duplicate_confirmed(&(1, one.bank.hash)),
                    Some(control == 0)
                );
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
        f.gossip(34, target).unwrap();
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
            Err(DriverError::Policy(PolicyError::Confirmation(34)))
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
        f.gossip(34, target).unwrap();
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
        assert!(matches!(
            f.driver.apply_root(&proposal),
            Err(DriverError::StaleRoot)
        ));
        assert!(!f.driver.is_terminal());
        assert!(
            f.driver
                .policy
                .hsf()
                .contains_block(&(source.bank.slot, source.bank.hash))
        );
        assert_eq!(
            f.driver
                .policy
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
        f.gossip(1, target).unwrap();
        let plan = f
            .driver
            .propose_replacement(old.bank, target, root, old.originals)
            .unwrap();
        f.driver.retire_replacement(&plan).unwrap();
        let mut unselected = old.originals;
        unselected.version_tag = Hash::new_unique();
        assert!(matches!(
            f.replay(unselected, root),
            Err(DriverError::Identity)
        ));
        assert!(!f.driver.is_terminal());
        assert!(f.driver.ledger.meta(1).unwrap().is_none());
        let (other, _) = f.export(root, 2, false, false);
        assert!(matches!(f.replay(other, root), Err(DriverError::Capacity)));
        assert!(!f.driver.is_terminal());
        // Identical bytes create a new native lifetime, but miss the actual
        // duplicate-confirmed hash. No policy progress/notifications escape.
        assert!(matches!(
            f.replay(old.originals, root),
            Err(DriverError::Policy(PolicyError::ReplacementEvidence))
        ));
        assert!(f.driver.is_terminal());
        assert!(!f.driver.retained.contains_key(&1));
        assert!(f.driver.policy.hsf().contains_block(&(1, old.bank.hash)));
    }

    #[test]
    fn split_attempts_overlap_on_sibling_forks_and_settle_in_reverse_order() {
        let mut f = Fixture::new(8);
        f.driver.limits.pipeline = nz(2);
        let root = f.driver.root().unwrap();
        let (one, _) = f.export(root, 1, false, false);
        let (two, _) = f.export(root, 2, false, false);
        let leader = f.leader();
        let first = f
            .driver
            .admit_window(&f.window, one, root, leader, 17, None)
            .unwrap()
            .unwrap();
        let second = f
            .driver
            .admit_window(&f.window, two, root, leader, 17, None)
            .unwrap()
            .unwrap();
        assert_eq!(f.driver.in_flight_slots(), 2);
        // A same-slot second attempt is refused while the first is in flight.
        assert!(matches!(
            f.driver
                .admit_window(&f.window, one, root, leader, 17, None),
            Err(DriverError::Identity)
        ));
        let ledger = f.driver.ledger_handle();
        let ledger2 = ledger.clone();
        let (votes, statuses) = f.driver.notification_senders();
        let (votes2, statuses2) = (votes.clone(), statuses.clone());
        let pool = &f.pool;
        let (done_first, done_second) = std::thread::scope(|scope| {
            let a = scope
                .spawn(move || Driver::execute_attempt(&ledger, pool, &votes, &statuses, first));
            let b = scope.spawn(move || {
                Driver::execute_attempt(&ledger2, pool, &votes2, &statuses2, second)
            });
            (a.join().unwrap(), b.join().unwrap())
        });
        // Settle in reverse order: completions must not depend on admission
        // order, and both publish as distinct retained siblings.
        let two_done = f.driver.complete_window(two, done_second).unwrap().unwrap();
        let one_done = f.driver.complete_window(one, done_first).unwrap().unwrap();
        assert_ne!(one_done.bank.bank_id, two_done.bank.bank_id);
        assert_eq!(f.driver.in_flight_slots(), 0);
        assert!(f.driver.exact_bank(one_done.bank).is_ok());
        assert!(f.driver.exact_bank(two_done.bank).is_ok());
        f.driver.select().unwrap();
    }

    #[test]
    fn status_drain_discards_payloads_and_binds_exact_frozen_lifetime() {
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
        let drain = |messages: Vec<_>, identity| {
            std::thread::scope(|scope| {
                let (sender, receiver) = crossbeam_channel::bounded(1);
                let consumer = scope.spawn(move || StatusDrain::consume(receiver, 1));
                for message in messages {
                    sender.send(message).unwrap();
                }
                drop(sender);
                consumer.join().unwrap().finish(identity)
            })
        };
        let freeze = || TransactionStatusMessage::Freeze(bank.clone());
        drain(vec![batch(1, vec![8, 2]), freeze()], one.bank).unwrap();
        assert!(drain(vec![batch(1, vec![0])], one.bank).is_err());
        assert!(drain(vec![batch(2, vec![0]), freeze()], one.bank).is_err());
        drain(vec![batch(1, vec![0, 0]), freeze()], one.bank).unwrap();
        assert!(
            drain(
                vec![freeze()],
                FrozenBankIdentity {
                    bank_id: one.bank.bank_id + 1,
                    ..one.bank
                }
            )
            .is_err()
        );
        let mut messages: Vec<_> = (0..100).map(|i| batch(1, vec![i])).collect();
        messages.push(freeze());
        drain(messages, one.bank).unwrap();
        // A fresh attempt cannot inherit the earlier attempt's frozen marker.
        assert!(drain(vec![], one.bank).is_err());
    }

    #[test]
    fn recovered_originals_execute_siblings_and_exact_parent_precedes_ledger_admission() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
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
                Err(DriverError::Identity)
            ));
            assert!(f.driver.ledger.meta(3).unwrap().is_none());
            assert!(!f.driver.is_terminal());
        }
        let mut wrong = expected;
        wrong.parent_block_id = Hash::new_unique();
        assert!(matches!(
            f.replay(wrong, one.bank),
            Err(DriverError::Identity)
        ));
        assert!(f.driver.ledger.meta(3).unwrap().is_none());
        let three = f.replay(expected, one.bank).unwrap().unwrap();
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(DriverError::Identity)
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
    fn execution_rejection_and_authentication_failure_latch_without_publication() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let (expected, _) = f.export(one.bank, 2, true, true);
        assert!(matches!(
            f.replay(expected, one.bank),
            Err(DriverError::Replay(_))
        ));
        assert!(f.driver.is_terminal());
        assert!(f.driver.replay.bank(2).is_none());
        assert_eq!(f.driver.retained.len(), 2);
        assert!(matches!(f.driver.select(), Err(DriverError::Terminal)));
        assert!(matches!(
            f.driver.propose_root(),
            Err(DriverError::Terminal)
        ));
        assert!(matches!(
            f.replay(expected, root),
            Err(DriverError::Terminal)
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
                Err(DriverError::Ingress(IngressError::Identity))
            ));
            assert!(f.driver.ledger.meta(1).unwrap().is_none());
            assert!(f.driver.is_terminal());
        }
    }

    #[test]
    fn unified_scheduler_capture_overflow_keeps_draining_and_refuses_checkpoint() {
        let mut f = Fixture::with_capture_limit(8, Execution::Unified { handlers: nz(2) }, 1);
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
            Err(DriverError::Notifications)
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
            Err(DriverError::Capacity)
        ));
        assert!(f.driver.ledger.meta(2).unwrap().is_none());
        assert!(!f.driver.is_terminal());
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let (expected, _) = f.export(root, 1, false, false);
        f.driver.limits.ledger_payload_bytes = nz(1);
        assert!(matches!(
            f.replay(expected, root),
            Err(DriverError::Window(WindowError::ExportBudget { .. }))
        ));
        assert_eq!(f.driver.ledger_bytes, 0);
        assert!(f.driver.ledger.meta(1).unwrap().is_none());
        assert!(!f.driver.is_terminal());
    }

    #[test]
    fn tower_root_requires_exact_lifetime_revalidation() {
        let mut f = Fixture::new(64);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        for slot in 1..=34 {
            let result = f.child(parent, slot, slot > 1);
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
            f.driver.apply_root(&stale),
            Err(DriverError::StaleRoot)
        ));
        assert_eq!(f.driver.root().unwrap(), root);
        assert_eq!(f.driver.propose_root().unwrap().unwrap(), proposal);
        assert_eq!(
            f.driver.apply_root(&proposal).unwrap(),
            RootApplication::Applied
        );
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
            Err(DriverError::Identity)
        ));
        assert!(f.driver.ledger.meta(36).unwrap().is_none());
        assert!(!f.driver.is_terminal());
        assert!(matches!(
            f.driver.apply_root(&proposal),
            Err(DriverError::StaleRoot)
        ));
        let next = f.child(parent, 35, true);
        assert_eq!(f.driver.select().unwrap(), Some(next.bank));

        let proposal = f.driver.propose_root().unwrap().unwrap();
        f.driver.apply_root(&proposal).unwrap();
    }

    #[test]
    fn vote_drain_checks_bank_lifetime_hash_join_and_overflow_without_blocking() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let two = f.child(one.bank, 2, true);
        let vote =
            solana_vote::vote_parser::parse_vote_transaction(&f.vote_transaction(1, one.bank.hash))
                .unwrap();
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
            vec![vote.clone(), other_vote]
        );
        assert!(drain(vec![executed.clone()], 1).unwrap().is_empty());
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
            Err(DriverError::Capacity)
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
            Err(DriverError::Policy(PolicyError::ConflictingEpoch(e))) if e == epoch));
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
    fn root_epoch_capacity_refuses_before_ledger_mutation() {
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
        f.driver.limits.epoch_contexts = nz(1);
        assert!(matches!(
            f.driver.apply_root(&proposal),
            Err(DriverError::Capacity)
        ));
        assert_eq!(f.driver.root().unwrap(), root);
        assert_eq!(f.driver.ledger.max_root(), prior_ledger_root);
        assert_eq!(f.driver.ledger_bytes, prior_bytes);
        assert!(Arc::ptr_eq(&prior_catalog, &f.driver.catalog.snapshot()));
        assert!(!f.driver.is_terminal());
    }

    #[test]
    fn roots_continue_past_payload_budget_and_preserve_agave_retention() {
        let mut f = Fixture::new(40);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let bytes_per_slot = f.driver.ledger_bytes;
        let orphan = f.child(root, 63, false).bank;
        f.driver.limits.ledger_payload_bytes = nz(bytes_per_slot * 35);
        let mut parent = one.bank;
        let mut roots_applied = 0;
        f.driver.select().unwrap();
        for slot in 2..=100 {
            let result = f.child(parent, slot, true);
            parent = result.bank;
            // New future caches on a candidate never extend shared authority.
            let before_root = f.driver.catalog.snapshot();
            if slot == 32 {
                assert!(f.driver.epoch_stakes(parent, 2).is_ok());
                assert!(before_root.get(&2).is_none());
                let future_slot = f.driver.catalog.epoch_schedule().get_first_slot_in_epoch(2);
                f.gossip(future_slot, Hash::new_unique()).unwrap();
                assert_eq!(f.driver.commitment.confirmed_hash(future_slot), None);
            }
            f.driver.select().unwrap();
            if let Some(proposal) = f.driver.propose_root().unwrap() {
                assert!(Arc::ptr_eq(&before_root, &f.driver.catalog.snapshot()));
                f.driver.apply_root(&proposal).unwrap();
                roots_applied += 1;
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
        assert!(roots_applied > 60);
        assert!(bytes_per_slot * 100 > f.driver.limits.ledger_payload_bytes.get());
        assert!(matches!(
            f.driver.project_bank(one.bank),
            Err(DriverError::Identity)
        ));
        assert!(matches!(
            f.driver.epoch_stakes(one.bank, 0),
            Err(DriverError::Identity)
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
        // strict Ingress admission on the reopened ledger.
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
        f.driver = Driver::new(
            Arc::try_unwrap(bank).unwrap_or_else(|_| panic!("checkpoint retained a Bank owner")),
            ledger,
            DriverLimits {
                banks: nz(8),
                slot_bytes: nz(1_000_000),
                ledger_payload_bytes: nz(100_000_000),
                vote_channel: nz(1),
                vote_transactions: nz(64),
                epoch_contexts: nz(16),
                pipeline: nz(1),
            },
            Pubkey::new_unique(),
        )
        .unwrap();
        assert!(f.replay(readmit, root).unwrap().is_some());
        assert!(f.driver.ledger.meta(7).unwrap().is_some());
        assert!(matches!(
            f.replay(occupied, root),
            Err(DriverError::Ingress(IngressError::Occupied(7)))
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
                Err(DriverError::Identity)
            ));
            assert!(matches!(
                f.driver.epoch_stakes(root, 0),
                Err(DriverError::Identity)
            ));
            assert!(matches!(
                f.driver.into_checkpoint_root(root),
                Err(DriverError::Identity)
            ));
        }
        let mut f = Fixture::new(4);
        let root = f.driver.root().unwrap();
        assert!(matches!(
            f.driver.project_bank(root),
            Err(DriverError::NoExternalPin)
        ));
        assert_eq!(f.driver.epoch_stakes(root, 0).unwrap().epoch(), 0);
        let (expected, _) = f.export(root, 1, false, true);
        assert!(f.replay(expected, root).is_err());
        assert!(matches!(
            f.driver.project_bank(root),
            Err(DriverError::Terminal)
        ));
        assert!(matches!(
            f.driver.into_checkpoint_root(root),
            Err(DriverError::Terminal)
        ));
    }

    #[test]
    fn gossip_preserves_root_authorization_latest_order_and_exact_hash() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let (expected, _) = f.export(root, 1, false, false);
        let one = f.replay(expected, root).unwrap().unwrap().bank;
        f.gossip(root.slot, root.hash).unwrap();
        assert!(
            f.driver.pending_gossip.is_empty(),
            "root evidence is never a parked switch proof"
        );
        f.gossip(one.slot, one.hash).unwrap();
        assert_eq!(f.driver.commitment.confirmed_hash(1), Some(one.hash));
        assert!(f.driver.propose_root().unwrap().is_none());
        f.gossip(one.slot, one.hash).unwrap();
        let mut invalid = f.vote_transaction(2, Hash::new_unique());
        invalid.signatures[0] = Default::default();
        f.driver.observe_gossip_transactions(&[invalid]).unwrap();
        assert_eq!(f.driver.commitment.confirmed_hash(2), None);
        f.gossip(u64::MAX, Hash::new_unique()).unwrap();
        assert_eq!(f.driver.commitment.confirmed_hash(u64::MAX), None);
        f.driver.limits.vote_transactions = nz(1);
        let hash = Hash::new_unique();
        f.gossip(2, hash).unwrap();
        assert_eq!(f.driver.pending_gossip.len(), 1);
        f.gossip(3, Hash::new_unique()).unwrap();
        assert_eq!(
            f.driver.pending_gossip.len(),
            1,
            "a higher-slot key is dropped, not admitted over nearer evidence"
        );
        assert!(!f.driver.is_terminal());
        assert_eq!(f.driver.root().unwrap(), root);
    }

    #[test]
    fn parked_gossip_evicts_highest_slot_at_the_cap() {
        let mut f = Fixture::with_capture_limit(8, Execution::Rayon, 2);
        f.gossip(40, Hash::new_unique()).unwrap();
        f.gossip(50, Hash::new_unique()).unwrap();
        assert_eq!(f.driver.pending_gossip.len(), 2);
        assert_eq!(f.driver.gossip.retained_len(), 2);
        f.gossip(60, Hash::new_unique()).unwrap();
        assert_eq!(
            f.driver
                .pending_gossip
                .iter()
                .map(|(slot, _, _)| *slot)
                .collect::<Vec<_>>(),
            vec![40, 50],
            "far-ahead evidence is dropped first"
        );
        f.gossip(30, Hash::new_unique()).unwrap();
        assert_eq!(
            f.driver
                .pending_gossip
                .iter()
                .map(|(slot, _, _)| *slot)
                .collect::<Vec<_>>(),
            vec![30, 40],
            "nearer evidence displaces the highest parked slot"
        );
        assert_eq!(f.driver.gossip.retained_len(), 2);
        assert!(!f.driver.is_terminal());
    }

    #[test]
    fn gossip_intake_capacity_pressure_never_latches_terminal() {
        let mut f = Fixture::with_capture_limit(8, Execution::Rayon, 1);
        let root = f.driver.root().unwrap();
        let first = f.vote_transaction(1, Hash::new_unique());
        let second = f.vote_transaction(2, Hash::new_unique());
        assert!(matches!(
            f.driver
                .observe_gossip_transactions(&[first.clone(), second.clone()]),
            Err(DriverError::Capacity)
        ));
        assert!(!f.driver.is_terminal());
        f.driver
            .observe_gossip_transactions(std::slice::from_ref(&first))
            .unwrap();
        assert_eq!(f.driver.pending_gossip.len(), 1);
        f.driver.observe_gossip_transactions(&[second]).unwrap();
        assert_eq!(
            f.driver.pending_gossip.len(),
            1,
            "the saturated parked set drops the new key without failing"
        );
        assert!(!f.driver.is_terminal());
        f.driver
            .observe_gossip_transactions(std::slice::from_ref(&first))
            .unwrap();
        assert_eq!(f.driver.root().unwrap(), root);
    }

    #[test]
    fn agave_duplicate_verifier_marks_matching_hash_and_exports_repair_evidence() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        assert_eq!(
            f.driver
                .policy
                .hsf()
                .is_duplicate_confirmed(&(1, one.bank.hash)),
            Some(false)
        );
        f.gossip(1, one.bank.hash).unwrap();
        assert_eq!(
            f.driver
                .policy
                .hsf()
                .is_duplicate_confirmed(&(1, one.bank.hash)),
            Some(true)
        );
        let two = f.child(one.bank, 2, false);
        let winner = Hash::new_unique();
        f.gossip(2, winner).unwrap();
        assert_eq!(
            f.driver.policy.hsf().is_candidate(&(2, two.bank.hash)),
            Some(false)
        );
        let selection = f
            .driver
            .repair_selection(
                &f.window,
                &[(one.bank, one.originals), (two.bank, two.originals)],
            )
            .unwrap();
        assert_eq!(selection.duplicate_repairs.get(&2), Some(&winner));
        let plan = f
            .driver
            .propose_replacement(two.bank, winner, one.bank, two.originals)
            .unwrap();
        assert_eq!(plan.invalidation.retired, vec![two.bank]);
        assert_eq!(f.driver.root().unwrap(), root);
    }

    #[test]
    fn production_gossip_rejects_unauthorized_signer_and_checks_every_history_slot() {
        let mut f = Fixture::new(8);
        let root = f.driver.root().unwrap();
        let one = f.child(root, 1, false);
        let unauthorized = Keypair::new();
        let make = |slots| {
            solana_vote::vote_transaction::new_tower_sync_transaction(
                solana_vote_program::vote_state::TowerSync::new_from_slots(
                    slots,
                    one.bank.hash,
                    None,
                ),
                f.driver.replay.bank_exact(root).unwrap().last_blockhash(),
                &f.leader,
                &f.vote,
                &unauthorized,
                None,
            )
        };
        let transaction = make(vec![1]);
        assert!(transaction.verify().is_ok());
        f.driver
            .observe_gossip_transactions(&[transaction])
            .unwrap();
        assert_eq!(f.driver.commitment.confirmed_hash(1), None);
        // Legacy Vote's slot vector is representable even in this malformed
        // order; compact TowerSync serialization correctly rejects it earlier.
        let transaction = solana_vote::vote_transaction::new_vote_transaction(
            vec![50_001, 1],
            one.bank.hash,
            f.driver.replay.bank_exact(root).unwrap().last_blockhash(),
            &f.leader,
            &f.vote,
            &f.vote,
            None,
        );
        f.driver
            .observe_gossip_transactions(&[transaction])
            .unwrap();
        assert_eq!(f.driver.commitment.confirmed_hash(1), None);
    }

    #[test]
    fn supermajority_root_cannot_substitute_for_local_tower_root() {
        let mut f = Fixture::new(64);
        let root = f.driver.root().unwrap();
        let mut parent = root;
        for slot in 1..=33 {
            parent = f.child(parent, slot, slot > 1).bank;
        }
        f.driver.select().unwrap();
        assert!(f.driver.commitment.supermajority_root() > root.slot);
        assert_eq!(f.driver.policy.tower().root(), root.slot);
        assert!(f.driver.propose_root().unwrap().is_none());
    }
}
