//! Exact-native-Bank inputs for the existing observer HSF/Tower policies.
//!
//! Agave 54461e5: `Bank::vote_accounts` supplies live lockouts/landed roots;
//! `Bank::epoch_stakes(epoch)` supplies vote-slot-epoch weights. In particular,
//! `current_epoch_stakes()` selects E+1 and is not this consensus input.
//!
//! Integration: construct after `NativeReplay::from_root`, admit each successful
//! frozen replay, then select while holding the commitment coordinator lock.
//! `authorize_root` checks policy and exact lineage; it is NOT a storage/oracle
//! transaction. The caller must validate executed-vote oracle evidence on the
//! returned source lineage, reauthorize under exclusive coordinator ownership,
//! call `apply_selected_bank`, and only on success call `note_applied_root`.
//! Native vote/status notifications require BankId/completion correlation before
//! feeding existing commitment/oracle tallies. Live landed votes are HSF input,
//! never transaction-attested oracle hashes. No legacy stake cache is created.

use std::{collections::HashMap, num::NonZeroUsize};

use bm_shred::{EpochStakeContext, EpochStakeError, EpochStakeRecord};
use solana_clock::{Epoch, Slot};
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;
use thiserror::Error;

use super::{BankVoteLockouts, ShadowSelector, ShadowTower};
use crate::{
    commitment::CommitmentTracker,
    native::{FrozenBankIdentity, NativeReplay},
};

#[derive(Debug, Error)]
pub enum NativePolicyError {
    #[error("native policy Bank admission capacity reached")]
    Capacity,
    #[error("native policy requires the exact retained frozen Bank at slot {0}")]
    Identity(Slot),
    #[error("native policy root/parent lineage differs at slot {0}")]
    Lineage(Slot),
    #[error("native Bank has no consensus stakes for epoch {0}")]
    MissingEpoch(Epoch),
    #[error("gossip voter {0} has no positive stake in the voted Bank epoch")]
    UnstakedVoter(Pubkey),
    #[error("native epoch {0} conflicts with previously captured stakes")]
    ConflictingEpoch(Epoch),
    #[error("native epoch {epoch} has no authorized voter for positive-stake account {voter}")]
    MissingAuthorizedVoter { epoch: Epoch, voter: Pubkey },
    #[error("native epoch {0} total differs from projected stake")]
    StakeTotal(Epoch),
    #[error("required confirmation evidence failed or split duplicate confirmation exists")]
    Evidence,
    #[error("confirmation contradicts the proposed native lineage at slot {0}")]
    Confirmation(Slot),
    #[error("root evidence does not bind the selected native Bank")]
    RootEvidence,
    #[error("native duplicate retirement requires a different commitment-confirmed hash")]
    ReplacementEvidence,
    #[error(transparent)]
    Epoch(#[from] EpochStakeError),
}

/// Projection for the existing shared commitment/oracle/gossip catalog. Publish
/// only from the coordinator's authenticated epoch source. Missing authorization
/// is an unrepresentable catalog input, not permission to omit its stake from
/// the denominator or fabricate a signer. HSF itself needs no authorized voter.
pub fn epoch_stake_context(
    bank: &Bank,
    epoch: Epoch,
) -> Result<EpochStakeContext, NativePolicyError> {
    if !bank.is_frozen() {
        return Err(NativePolicyError::Identity(bank.slot()));
    }
    let native = bank
        .epoch_stakes(epoch)
        .ok_or(NativePolicyError::MissingEpoch(epoch))?;
    let records = native
        .stakes()
        .vote_accounts()
        .as_ref()
        .iter()
        .filter(|(_, (stake, _))| *stake != 0)
        .map(|(&voter, (stake, _))| {
            let authorized_voter = native
                .epoch_authorized_voters()
                .get(&voter)
                .copied()
                .ok_or(NativePolicyError::MissingAuthorizedVoter { epoch, voter })?;
            Ok(EpochStakeRecord {
                vote_pubkey: voter,
                stake: *stake,
                authorized_voter,
            })
        })
        .collect::<Result<Vec<_>, NativePolicyError>>()?;
    let context = EpochStakeContext::new(epoch, records)?;
    if context.total_stake().get() != native.total_stake() {
        return Err(NativePolicyError::StakeTotal(epoch));
    }
    Ok(context)
}

#[derive(Clone, Copy)]
struct RetainedBank {
    identity: FrozenBankIdentity,
    parent: Option<FrozenBankIdentity>,
}

/// Policy authorization only. Identities do not pin account storage and may go
/// stale. Re-run authorization before applying a queued proposal. Finality is
/// independent of a Tower eviction; `supermajority_root` is native pruning input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRootAuthorization {
    pub prior: FrozenBankIdentity,
    pub root: FrozenBankIdentity,
    pub source: FrozenBankIdentity,
    pub supermajority_root: Slot,
    /// Prior applied root first, selected evidence source last, including skipped-slot edges.
    /// Bounded by this adapter's Bank admission limit.
    pub source_lineage: Vec<FrozenBankIdentity>,
}

/// Exact, revalidatable dump plan. This grants no storage or shred admission
/// authority by itself. HSF history and the Tower's old vote survive the dump.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeInvalidationAuthorization {
    pub prior: FrozenBankIdentity,
    pub stale: FrozenBankIdentity,
    pub replacement_hash: solana_hash::Hash,
    /// Reverse topological order, including the stale branch root last.
    pub retired: Vec<FrozenBankIdentity>,
}

/// Bounded identity registry around the existing policies. No Arc<Bank> survives
/// a call. Explicit duplicate retirement removes progress, retaining production
/// HSF invalid ancestry and vote history for the Tower's duplicate rollback.
pub struct NativePolicy {
    selector: ShadowSelector,
    tower: ShadowTower,
    root: FrozenBankIdentity,
    banks: HashMap<Slot, RetainedBank>,
    selected: std::collections::HashSet<Slot>,
    max_banks: NonZeroUsize,
}

impl NativePolicy {
    pub fn new(replay: &NativeReplay, max_banks: NonZeroUsize) -> Result<Self, NativePolicyError> {
        let bank = replay
            .bank(replay.root())
            .ok_or(NativePolicyError::Identity(replay.root()))?;
        let root = FrozenBankIdentity::of(&bank).ok_or(NativePolicyError::Identity(bank.slot()))?;
        Ok(Self {
            selector: ShadowSelector::new(root.slot, root.hash, bank.epoch_schedule().clone()),
            tower: ShadowTower::new(root.slot),
            root,
            banks: HashMap::from([(
                root.slot,
                RetainedBank {
                    identity: root,
                    parent: None,
                },
            )]),
            selected: Default::default(),
            max_banks,
        })
    }

    pub fn selector(&self) -> &ShadowSelector {
        &self.selector
    }
    pub fn tower(&self) -> &ShadowTower {
        &self.tower
    }

    fn check_root(&self, replay: &NativeReplay) -> Result<(), NativePolicyError> {
        if replay.root() != self.root.slot || replay.bank_exact(self.root).is_none() {
            return Err(NativePolicyError::Lineage(self.root.slot));
        }
        Ok(())
    }

    /// Idempotent for the exact lifetime. Capacity and ancestry checks precede
    /// capture or HSF mutation. The bound counts root plus every admitted Bank.
    pub fn admit(
        &mut self,
        replay: &NativeReplay,
        identity: FrozenBankIdentity,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        let bank = replay
            .bank_exact(identity)
            .ok_or(NativePolicyError::Identity(identity.slot))?;
        if let Some(old) = self.banks.get(&identity.slot) {
            return if old.identity == identity {
                Ok(())
            } else {
                Err(NativePolicyError::Identity(identity.slot))
            };
        }
        if self.banks.len() >= self.max_banks.get() {
            return Err(NativePolicyError::Capacity);
        }
        let parent = bank
            .parent()
            .and_then(|bank| FrozenBankIdentity::of(&bank))
            .ok_or(NativePolicyError::Lineage(identity.slot))?;
        if self.banks.get(&parent.slot).map(|b| b.identity) != Some(parent)
            || replay.bank_exact(parent).is_none()
            || identity.slot <= parent.slot
        {
            return Err(NativePolicyError::Lineage(identity.slot));
        }
        self.lineage(replay, parent)?;
        let capture = BankVoteLockouts::collect_native(&bank);
        let mut epochs = std::collections::HashSet::from([bank.epoch()]);
        epochs.extend(
            capture
                .replay_vote_slots()
                .filter(|slot| *slot >= self.root.slot)
                .map(|slot| bank.epoch_schedule().get_epoch(slot)),
        );
        let mut projected = Vec::new();
        for epoch in epochs {
            let native = bank
                .epoch_stakes(epoch)
                .ok_or(NativePolicyError::MissingEpoch(epoch))?;
            let stakes: HashMap<_, _> = native
                .stakes()
                .vote_accounts()
                .as_ref()
                .iter()
                .map(|(&voter, (stake, _))| (voter, *stake))
                .collect();
            if stakes
                .values()
                .try_fold(0u64, |sum, stake| sum.checked_add(*stake))
                != Some(native.total_stake())
            {
                return Err(NativePolicyError::StakeTotal(epoch));
            }
            if let Some(old) = self.selector.epoch_stakes.get(&epoch)
                && (old.total_stake() != native.total_stake()
                    || stakes
                        .iter()
                        .any(|(voter, stake)| old.vote_account_stake(voter) != *stake))
            {
                return Err(NativePolicyError::ConflictingEpoch(epoch));
            }
            projected.push((epoch, stakes, native.total_stake()));
        }
        for (epoch, stakes, total) in projected {
            self.selector.ensure_epoch(epoch, |_| Some((stakes, total)));
        }
        self.selector.on_native_frozen_bank(
            identity.slot,
            identity.hash,
            (parent.slot, parent.hash),
        );
        self.selector
            .record_bank_vote_lockouts((identity.slot, identity.hash), &capture);
        self.selector.add_replayed_votes(&[]);
        self.banks.insert(
            identity.slot,
            RetainedBank {
                identity,
                parent: Some(parent),
            },
        );
        Ok(())
    }

    /// Only already-admitted exact frozen gossip votes enter here: unknown-bank
    /// parking belongs to the bounded, signature/stake-admitting feed. Gossip
    /// remains switch-proof input and never updates HSF subtree weights.
    pub fn observe_frozen_gossip(
        &mut self,
        replay: &NativeReplay,
        voter: Pubkey,
        identity: FrozenBankIdentity,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        if self.banks.get(&identity.slot).map(|b| b.identity) != Some(identity)
            || replay.bank_exact(identity).is_none()
        {
            return Err(NativePolicyError::Identity(identity.slot));
        }
        let views = self.selector.vote_views(identity.slot).ok_or_else(|| {
            NativePolicyError::MissingEpoch(self.selector.epoch_schedule.get_epoch(identity.slot))
        })?;
        if views.epoch_stakes.vote_account_stake(&voter) == 0 {
            return Err(NativePolicyError::UnstakedVoter(voter));
        }
        self.selector
            .add_gossip_votes(&[(voter, identity.slot, identity.hash)]);
        Ok(())
    }

    fn check_evidence(evidence: &CommitmentTracker) -> Result<(), NativePolicyError> {
        if evidence.evidence_failed() || evidence.conflicting_duplicate_confirmed().is_some() {
            return Err(NativePolicyError::Evidence);
        }
        Ok(())
    }

    /// Explicit policy/operator request, never called merely because conflicting
    /// shreds arrived. A direct duplicate-confirmed crossing is mandatory. Local
    /// confirmation (including inherited HSF confirmation) cannot be overturned.
    pub fn authorize_invalidation(
        &self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
        stale: FrozenBankIdentity,
        replacement_hash: solana_hash::Hash,
    ) -> Result<NativeInvalidationAuthorization, NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        self.lineage(replay, stale)?;
        if stale.slot <= self.root.slot {
            return Err(NativePolicyError::Confirmation(stale.slot));
        }
        if replacement_hash == stale.hash
            || evidence.duplicate_hash(stale.slot) != Some(replacement_hash)
        {
            return Err(NativePolicyError::ReplacementEvidence);
        }
        let mut retired = Vec::new();
        for bank in self.banks.values() {
            let path = self.lineage(replay, bank.identity)?;
            if path.contains(&stale) {
                let key = (bank.identity.slot, bank.identity.hash);
                if self.selector.hsf().is_duplicate_confirmed(&key) == Some(true)
                    || evidence.duplicate_hash(key.0) == Some(key.1)
                    || evidence.confirmed_hash(key.0) == Some(key.1)
                {
                    return Err(NativePolicyError::Confirmation(key.0));
                }
                retired.push(bank.identity);
            }
        }
        retired.sort_unstable_by_key(|bank| std::cmp::Reverse(bank.slot));
        Ok(NativeInvalidationAuthorization {
            prior: self.root,
            stale,
            replacement_hash,
            retired,
        })
    }

    /// Coordinator-only completion AFTER every exact Bank/ledger retirement.
    /// The coordinator revalidates the whole plan immediately before mutation.
    pub(crate) fn note_invalidated(
        &mut self,
        replay: &NativeReplay,
        plan: &NativeInvalidationAuthorization,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        if plan.prior != self.root
            || plan.retired.iter().any(|id| {
                self.banks.get(&id.slot).map(|bank| bank.identity) != Some(*id)
                    || replay.bank(id.slot).is_some()
            })
        {
            return Err(NativePolicyError::Identity(plan.stale.slot));
        }
        let key = (plan.stale.slot, plan.stale.hash);
        self.selector.mark_fork_invalid_candidate(key);
        self.selector.purge_duplicate_branch_from_progress(key);
        for id in &plan.retired {
            self.banks.remove(&id.slot);
            self.selected.remove(&id.slot);
        }
        Ok(())
    }

    pub(crate) fn validate_replacement_parent(
        &self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
        parent: FrozenBankIdentity,
        slot: Slot,
    ) -> Result<(), NativePolicyError> {
        let path = self.lineage(replay, parent)?;
        for id in &path {
            if evidence
                .duplicate_hash(id.slot)
                .is_some_and(|hash| hash != id.hash)
                || self
                    .selector
                    .hsf()
                    .latest_invalid_ancestor(&(id.slot, id.hash))
                    .is_some()
            {
                return Err(NativePolicyError::Confirmation(id.slot));
            }
        }
        // A selected replacement cannot skip or diverge from already confirmed
        // history below its slot, even when the stale branch was unconfirmed.
        for (confirmed, hash) in evidence.confirmed_entries() {
            if confirmed >= self.root.slot
                && confirmed < slot
                && !path
                    .iter()
                    .any(|id| id.slot == confirmed && id.hash == hash)
            {
                return Err(NativePolicyError::Confirmation(confirmed));
            }
        }
        Ok(())
    }

    pub fn select(
        &mut self,
        replay: &NativeReplay,
        evidence: &mut CommitmentTracker,
    ) -> Result<Option<FrozenBankIdentity>, NativePolicyError> {
        self.refresh_validity(replay, evidence)?;
        self.selector.record_selection();
        let Some(key) = self.tower.select(&self.selector) else {
            return Ok(None);
        };
        let identity = self.banks[&key.0].identity;
        let (roots, total) = self
            .selector
            .bank_roots(key)
            .ok_or(NativePolicyError::RootEvidence)?;
        if roots.iter().any(|root| root.slot >= key.0) {
            return Err(NativePolicyError::RootEvidence);
        }
        evidence.observe_bank_roots(
            key,
            roots.iter().map(|root| (root.slot, root.stake)).collect(),
            total,
        );
        self.selected.insert(identity.slot);
        Ok(Some(identity))
    }

    /// Repair must see fresh duplicate evidence without taking another Tower
    /// vote or aggregating roots from an unselected bank.
    pub(crate) fn refresh_validity(
        &mut self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        // Refuse stale progress before advancing the non-cloneable Tower.
        for bank in self.banks.values() {
            if replay.bank_exact(bank.identity).is_none() {
                return Err(NativePolicyError::Identity(bank.identity.slot));
            }
        }
        // Validity propagates to ancestors. Apply positive evidence first so a
        // confirmed descendant plus a rejected ancestor always fails closed,
        // independent of registry HashMap iteration order.
        for bank in self.banks.values() {
            let key = (bank.identity.slot, bank.identity.hash);
            if evidence.duplicate_hash(key.0) == Some(key.1) {
                self.selector.mark_fork_valid_candidate(key);
            }
        }
        for bank in self.banks.values() {
            let key = (bank.identity.slot, bank.identity.hash);
            if evidence
                .duplicate_hash(key.0)
                .is_some_and(|hash| hash != key.1)
            {
                if self.selector.hsf().is_duplicate_confirmed(&key) == Some(true) {
                    return Err(NativePolicyError::Confirmation(key.0));
                }
                self.selector.mark_fork_invalid_candidate(key);
            }
        }
        Ok(())
    }

    fn lineage(
        &self,
        replay: &NativeReplay,
        tip: FrozenBankIdentity,
    ) -> Result<Vec<FrozenBankIdentity>, NativePolicyError> {
        let mut path = Vec::new();
        let mut cursor = tip;
        loop {
            if path.len() >= self.max_banks.get() {
                return Err(NativePolicyError::Capacity);
            }
            let retained = self
                .banks
                .get(&cursor.slot)
                .filter(|b| b.identity == cursor)
                .ok_or(NativePolicyError::Identity(cursor.slot))?;
            let bank = replay
                .bank_exact(cursor)
                .ok_or(NativePolicyError::Identity(cursor.slot))?;
            path.push(cursor);
            if cursor == self.root {
                break;
            }
            let parent = bank.parent().and_then(|bank| FrozenBankIdentity::of(&bank));
            if parent != retained.parent || parent.is_none_or(|parent| parent.slot >= cursor.slot) {
                return Err(NativePolicyError::Lineage(cursor.slot));
            }
            cursor = parent.unwrap();
        }
        path.reverse();
        Ok(path)
    }

    /// Existing feed cadence: higher of landed-bank supermajority and the
    /// existing Tower's eviction root. Missing target/source defers, without
    /// clamping to an available ancestor. Exact confirmation and duplicate
    /// checks mirror ObserverRootWriter; oracle/storage checks remain caller-owned.
    pub fn authorize_root(
        &self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
    ) -> Result<Option<NativeRootAuthorization>, NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        let supermajority = evidence.supermajority_root();
        let (target, source, local) = match self.tower.tower_root() {
            Some(tower) if tower.root > supermajority.max(self.root.slot) => {
                (tower.root, Some(tower.voted), true)
            }
            _ => (supermajority, evidence.root_source_bank(), false),
        };
        if target <= self.root.slot {
            return Ok(None);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let Some(source) = self
            .banks
            .get(&source.0)
            .filter(|bank| bank.identity.hash == source.1)
        else {
            return Ok(None);
        };
        if !self.selected.contains(&source.identity.slot) {
            return Err(NativePolicyError::RootEvidence);
        }
        let source_lineage = self.lineage(replay, source.identity)?;
        let Some(&root) = source_lineage.iter().find(|bank| bank.slot == target) else {
            return Ok(None);
        };
        if !local {
            // Reuse the existing aggregation instead of a second threshold rule.
            let bank = replay
                .bank_exact(source.identity)
                .ok_or(NativePolicyError::Identity(source.identity.slot))?;
            let capture = BankVoteLockouts::collect_native(&bank);
            let mut actual = CommitmentTracker::new(
                self.root.slot,
                bm_shred::EpochStakeCatalog::new(bank.epoch_schedule().clone()),
            );
            actual.observe_bank_roots(
                (bank.slot(), bank.hash()),
                capture
                    .roots
                    .iter()
                    .map(|root| (root.slot, root.stake))
                    .collect(),
                capture.total_stake,
            );
            if actual.supermajority_root() != target {
                return Err(NativePolicyError::RootEvidence);
            }
        }
        for (slot, hash) in evidence.confirmed_entries() {
            if slot >= self.root.slot && slot <= target {
                if !source_lineage
                    .iter()
                    .any(|bank| bank.slot == slot && bank.hash == hash)
                {
                    return Err(NativePolicyError::Confirmation(slot));
                }
            } else if slot > target
                && let Some(bank) = self
                    .banks
                    .get(&slot)
                    .filter(|bank| bank.identity.hash == hash)
                && !self.lineage(replay, bank.identity)?.contains(&root)
            {
                return Err(NativePolicyError::Confirmation(slot));
            }
        }
        for bank in &source_lineage {
            if evidence
                .duplicate_hash(bank.slot)
                .is_some_and(|hash| hash != bank.hash)
            {
                return Err(NativePolicyError::Confirmation(bank.slot));
            }
        }
        Ok(Some(NativeRootAuthorization {
            prior: self.root,
            root,
            source: source.identity,
            supermajority_root: supermajority,
            source_lineage,
        }))
    }

    /// Call only AFTER successful native root application; failure preserves all
    /// policy evidence. Catalog/oracle/commitment retirement is caller-owned.
    pub fn note_applied_root(
        &mut self,
        replay: &NativeReplay,
        root: FrozenBankIdentity,
    ) -> Result<(), NativePolicyError> {
        if replay.root() != root.slot
            || replay.bank_exact(root).is_none()
            || self.banks.get(&root.slot).map(|bank| bank.identity) != Some(root)
            || root.slot < self.root.slot
        {
            return Err(NativePolicyError::Lineage(root.slot));
        }
        self.selector.on_root(root.slot, root.hash);
        self.tower.set_root(root.slot);
        self.banks.retain(|_, bank| {
            self.selector
                .contains((bank.identity.slot, bank.identity.hash))
        });
        self.selected.retain(|slot| self.banks.contains_key(slot));
        self.banks.get_mut(&root.slot).unwrap().parent = None;
        self.root = root;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::{
        blockstore::Blockstore,
        shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder},
    };
    use solana_signer::Signer;

    struct Fixture {
        replay: NativeReplay,
        ledger: Blockstore,
        pool: rayon::ThreadPool,
        leader: Keypair,
        vote: Keypair,
        _dir: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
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
            let dir = tempfile::tempdir().unwrap();
            Self {
                replay: NativeReplay::from_root(bank, NonZeroUsize::new(64).unwrap()).unwrap(),
                ledger: Blockstore::open(&dir.path().join("ledger")).unwrap(),
                pool: rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .build()
                    .unwrap(),
                leader,
                vote: genesis.voting_keypair,
                _dir: dir,
            }
        }

        fn child(&mut self, parent: Slot, slot: Slot, vote: bool) -> FrozenBankIdentity {
            use solana_entry::entry::Entry;
            let parent = self.replay.bank(parent).unwrap();
            let mut entries = Vec::new();
            let mut hash = parent.last_blockhash();
            let signature = if vote {
                assert!(parent.slot() > 0);
                let first = parent.slot().saturating_sub(30).max(1);
                let tower = solana_vote_program::vote_state::TowerSync::new_from_slots(
                    (first..=parent.slot()).collect(),
                    parent.hash(),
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
                let signature = tx.signatures[0];
                let entry = Entry::new(&hash, 1, vec![tx]);
                hash = entry.hash;
                entries.push(entry);
                Some(signature)
            } else {
                None
            };
            let mut hashes = 64 - entries.len() as u64;
            for _ in parent.tick_height()..(slot + 1) * parent.ticks_per_slot() {
                let entry = Entry::new(&hash, hashes, vec![]);
                hash = entry.hash;
                entries.push(entry);
                hashes = 64;
            }
            let chained = self
                .ledger
                .get_last_shred_merkle_root(parent.slot())
                .unwrap()
                .unwrap_or_default(); // genesis fixture has no ledger shreds
            let shreds: Vec<_> = Shredder::new(slot, parent.slot(), 0, 17)
                .unwrap()
                .make_merkle_shreds_from_entries(
                    &self.leader,
                    &entries,
                    true,
                    chained,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                )
                .filter(Shred::is_data)
                .collect();
            self.ledger.insert_shreds(shreds, None, true).unwrap();
            let result = self
                .replay
                .replay_slot(&self.ledger, slot, *parent.leader(), 17, &self.pool, None)
                .unwrap();
            if let Some(signature) = signature {
                assert_eq!(result.bank.get_signature_status(&signature), Some(Ok(())));
            }
            FrozenBankIdentity::of(&result.bank).unwrap()
        }

        fn tracker(&self) -> CommitmentTracker {
            let bank = self.replay.bank(self.replay.root()).unwrap();
            let catalog = bm_shred::EpochStakeCatalog::new(bank.epoch_schedule().clone());
            for &epoch in bank.epoch_stakes_map().keys() {
                catalog
                    .publish(epoch_stake_context(&bank, epoch).unwrap())
                    .unwrap();
            }
            CommitmentTracker::new(bank.slot(), catalog)
        }
    }

    #[test]
    fn native_capture_matches_legacy_input_and_preserves_landed_roots() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(64).unwrap()).unwrap();
        let mut late_selector =
            NativePolicy::new(&f.replay, NonZeroUsize::new(64).unwrap()).unwrap();
        let mut tracker = f.tracker();
        for slot in 1..=34 {
            let identity = f.child(slot - 1, slot, slot > 1);
            let bank = f.replay.bank_exact(identity).unwrap();
            let native = BankVoteLockouts::collect_native(&bank);
            let legacy: crate::stakes::ReplayVoteAccounts = (*bank.vote_accounts()).clone();
            assert_eq!(native, BankVoteLockouts::collect(slot, &legacy));
            assert_eq!(native.total_stake, 1_000_000_000);
            if slot == 33 {
                assert_eq!(
                    native.roots[0].slot, 1,
                    "landed root before simulating vote 33"
                );
                assert!(
                    native.vote_slots.contains(&2),
                    "simulation advanced its root"
                );
                assert_eq!(native.replay_votes, vec![(f.vote.pubkey(), 32)]);
            }
            policy.admit(&f.replay, identity).unwrap();
            late_selector.admit(&f.replay, identity).unwrap();
            assert_eq!(
                policy.select(&f.replay, &mut tracker).unwrap(),
                Some(identity)
            );
        }
        let proposal = policy.authorize_root(&f.replay, &tracker).unwrap().unwrap();
        assert!(matches!(
            late_selector.authorize_root(&f.replay, &tracker),
            Err(NativePolicyError::RootEvidence)
        ));
        let mut late_tracker = f.tracker();
        late_selector
            .select(&f.replay, &mut late_tracker)
            .unwrap()
            .unwrap();
        let cluster_proposal = late_selector
            .authorize_root(&f.replay, &late_tracker)
            .unwrap()
            .unwrap();
        assert_eq!(
            cluster_proposal.root.slot, 2,
            "landed-bank supermajority authorizes without a Tower eviction"
        );
        assert!(late_selector.tower.tower_root().is_none());
        assert_eq!(tracker.supermajority_root(), 2);
        assert_eq!(
            proposal.root.slot, 3,
            "existing Tower eviction leads landed finality"
        );
        assert_eq!(proposal.source.slot, 34);
        assert_eq!(proposal.source_lineage.len(), 35);
        let mut contradicted = f.tracker();
        contradicted.observe_vote(f.vote.pubkey(), 1, Hash::new_unique());
        assert!(matches!(
            policy.authorize_root(&f.replay, &contradicted),
            Err(NativePolicyError::Confirmation(1))
        ));
        let sibling = f.child(0, 40, false);
        policy.admit(&f.replay, sibling).unwrap();
        let mut future = f.tracker();
        future.observe_vote(f.vote.pubkey(), sibling.slot, sibling.hash);
        assert!(matches!(
            policy.authorize_root(&f.replay, &future),
            Err(NativePolicyError::Confirmation(40))
        ));
        assert!(matches!(
            policy.note_applied_root(&f.replay, proposal.root),
            Err(NativePolicyError::Lineage(3))
        ));
        f.replay
            .apply_selected_bank(proposal.root, Some(proposal.supermajority_root))
            .unwrap();
        policy.note_applied_root(&f.replay, proposal.root).unwrap();
        tracker.note_applied_root(proposal.root.slot);
        assert_eq!(policy.banks.len(), 32);
        assert!(
            policy
                .authorize_root(&f.replay, &tracker)
                .unwrap()
                .is_none()
        );
        let next = f.child(34, 35, true);
        policy.admit(&f.replay, next).unwrap();
        assert_eq!(policy.select(&f.replay, &mut tracker).unwrap(), Some(next));
    }

    #[test]
    fn admission_bounds_and_stale_equal_hash_lifetimes_do_not_advance_tower() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(2).unwrap()).unwrap();
        let mut tracker = f.tracker();
        let one = f.child(0, 1, false);
        policy.admit(&f.replay, one).unwrap();
        policy.admit(&f.replay, one).unwrap();
        let two = f.child(0, 2, false);
        assert!(matches!(
            policy.admit(&f.replay, two),
            Err(NativePolicyError::Capacity)
        ));
        assert_eq!(policy.banks.len(), 2);
        assert!(!policy.selector.contains((two.slot, two.hash)));
        f.replay.discard_leaf(&f.ledger, one).unwrap();
        let replacement = f.child(0, 1, false);
        assert_eq!(replacement.hash, one.hash);
        assert_ne!(replacement.bank_id, one.bank_id);
        assert!(matches!(
            policy.admit(&f.replay, replacement),
            Err(NativePolicyError::Identity(1))
        ));
        assert!(matches!(
            policy.select(&f.replay, &mut tracker),
            Err(NativePolicyError::Identity(1))
        ));
        assert_eq!(policy.tower.selected_total, 0);
    }

    #[test]
    fn epoch_projection_uses_frozen_context_and_gossip_cannot_add_hsf_weight() {
        let mut f = Fixture::new();
        let one = f.child(0, 1, false);
        let bank = f.replay.bank_exact(one).unwrap();
        let context = epoch_stake_context(&bank, 0).unwrap();
        let native = bank.epoch_stakes(0).unwrap();
        assert_eq!(context.total_stake().get(), native.total_stake());
        assert_eq!(
            context.authorized_voters().get(&f.vote.pubkey()),
            native.epoch_authorized_voters().get(&f.vote.pubkey())
        );
        assert!(matches!(
            epoch_stake_context(&bank, 100),
            Err(NativePolicyError::MissingEpoch(100))
        ));
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(8).unwrap()).unwrap();
        policy.admit(&f.replay, one).unwrap();
        assert!(matches!(
            policy.observe_frozen_gossip(&f.replay, Pubkey::new_unique(), one),
            Err(NativePolicyError::UnstakedVoter(_))
        ));
        policy
            .observe_frozen_gossip(&f.replay, f.vote.pubkey(), one)
            .unwrap();
        assert_eq!(
            policy.selector.hsf().stake_voted_at(&(one.slot, one.hash)),
            Some(0)
        );
        let two = f.child(1, 2, true);
        policy.admit(&f.replay, two).unwrap();
        assert_eq!(
            policy.selector.hsf().stake_voted_at(&(one.slot, one.hash)),
            Some(native.total_stake())
        );
    }

    #[test]
    fn confirmed_descendant_cannot_override_a_rejected_native_ancestor() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(8).unwrap()).unwrap();
        let mut tracker = f.tracker();
        let one = f.child(0, 1, false);
        let two = f.child(1, 2, false);
        policy.admit(&f.replay, one).unwrap();
        policy.admit(&f.replay, two).unwrap();
        tracker.observe_vote(f.vote.pubkey(), one.slot, Hash::new_unique());
        tracker.observe_vote(f.vote.pubkey(), two.slot, two.hash);
        assert!(matches!(
            policy.select(&f.replay, &mut tracker),
            Err(NativePolicyError::Confirmation(1))
        ));
        assert_eq!(policy.tower.selected_total, 0);
        assert!(matches!(
            policy.select(&f.replay, &mut tracker),
            Err(NativePolicyError::Confirmation(1))
        ));
    }

    #[test]
    fn invalidation_preserves_confirmed_ancestors_and_refuses_confirmed_descendants() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(8).unwrap()).unwrap();
        let root = policy.root;
        let one = f.child(0, 1, false);
        let two = f.child(1, 2, false);
        let three = f.child(2, 3, false);
        for id in [one, two, three] {
            policy.admit(&f.replay, id).unwrap();
        }
        let mut evidence = f.tracker();
        let winner = solana_hash::Hash::new_unique();
        assert!(matches!(
            policy.authorize_invalidation(&f.replay, &evidence, two, winner),
            Err(NativePolicyError::ReplacementEvidence)
        ));
        evidence.observe_vote(f.vote.pubkey(), one.slot, one.hash);
        evidence.observe_vote(f.vote.pubkey(), two.slot, winner);
        policy
            .validate_replacement_parent(&f.replay, &evidence, one, two.slot)
            .unwrap();
        assert!(matches!(
            policy.validate_replacement_parent(&f.replay, &evidence, root, two.slot),
            Err(NativePolicyError::Confirmation(1))
        ));
        policy.select(&f.replay, &mut evidence).unwrap();
        let plan = policy
            .authorize_invalidation(&f.replay, &evidence, two, winner)
            .unwrap();
        assert_eq!(plan.retired, vec![three, two]);
        assert!(matches!(
            policy.authorize_invalidation(&f.replay, &evidence, root, winner),
            Err(NativePolicyError::Confirmation(0))
        ));
        assert!(
            policy
                .authorize_invalidation(&f.replay, &evidence, two, two.hash)
                .is_err()
        );
        evidence.observe_vote(f.vote.pubkey(), three.slot, three.hash);
        assert!(matches!(
            policy.authorize_invalidation(&f.replay, &evidence, two, winner),
            Err(NativePolicyError::Confirmation(3))
        ));
        assert!(f.replay.bank_exact(two).is_some());
        assert_eq!(evidence.confirmed_hash(one.slot), Some(one.hash));
    }

    #[test]
    fn same_hash_new_lifetime_recaptures_progress_without_erasing_invalid_history() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(8).unwrap()).unwrap();
        let one = f.child(0, 1, false);
        let two = f.child(1, 2, false);
        for id in [one, two] {
            policy.admit(&f.replay, id).unwrap();
        }
        let mut evidence = f.tracker();
        let winner = solana_hash::Hash::new_unique();
        evidence.observe_vote(f.vote.pubkey(), one.slot, winner);
        let plan = policy
            .authorize_invalidation(&f.replay, &evidence, one, winner)
            .unwrap();
        for id in &plan.retired {
            f.replay.discard_leaf(&f.ledger, *id).unwrap();
        }
        policy.note_invalidated(&f.replay, &plan).unwrap();
        assert!(policy.selector.bank_roots((one.slot, one.hash)).is_none());
        assert!(policy.selector.contains((two.slot, two.hash)));
        assert_eq!(
            policy
                .selector
                .hsf()
                .latest_invalid_ancestor(&(two.slot, two.hash)),
            Some(1)
        );
        // Exercise the adapter boundary directly: the driver additionally refuses
        // publication of a replacement whose hash misses the selected target.
        let new_one = f.child(0, 1, false);
        assert_eq!(new_one.hash, one.hash);
        assert_ne!(new_one.bank_id, one.bank_id);
        policy.admit(&f.replay, new_one).unwrap();
        assert!(policy.selector.bank_roots((one.slot, one.hash)).is_some());
        assert_eq!(policy.banks[&1].identity, new_one);
        assert!(!policy.selected.contains(&1));
        assert_eq!(
            policy
                .selector
                .hsf()
                .latest_invalid_ancestor(&(one.slot, one.hash)),
            Some(1)
        );
        assert!(
            policy
                .authorize_invalidation(&f.replay, &evidence, one, winner)
                .is_err()
        );
    }

    #[test]
    fn fabricated_root_evidence_is_refused_and_missing_exact_target_defers() {
        let mut f = Fixture::new();
        let mut policy = NativePolicy::new(&f.replay, NonZeroUsize::new(8).unwrap()).unwrap();
        let mut tracker = f.tracker();
        let one = f.child(0, 1, false);
        let three = f.child(1, 3, false);
        policy.admit(&f.replay, one).unwrap();
        policy.admit(&f.replay, three).unwrap();
        assert_eq!(policy.select(&f.replay, &mut tracker).unwrap(), Some(three));
        tracker.observe_bank_roots(
            (three.slot, three.hash),
            vec![(1, 1_000_000_000)],
            1_000_000_000,
        );
        assert!(matches!(
            policy.authorize_root(&f.replay, &tracker),
            Err(NativePolicyError::RootEvidence)
        ));
        // Evidence naming an absent exact target defers; no closest ancestor.
        tracker.observe_bank_roots(
            (three.slot, three.hash),
            vec![(2, 1_000_000_000)],
            1_000_000_000,
        );
        assert!(
            policy
                .authorize_root(&f.replay, &tracker)
                .unwrap()
                .is_none()
        );
    }
}
