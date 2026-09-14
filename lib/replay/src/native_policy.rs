//! Exact Bank lifetimes around the pinned production Tower/HSF/progress machinery.
//! BM owns identity and storage admission. Agave owns vote/reset selection.
use crate::{
    commitment::CommitmentTracker,
    native::{FrozenBankIdentity, NativeReplay},
};
use bm_shred::{EpochStakeContext, EpochStakeError, EpochStakeRecord};
use solana_clock::{Epoch, Slot};
use solana_core::{
    consensus::{
        Tower,
        fork_choice::{
            ForkChoice, cache_tower_stats, collect_bank_vote_stats, select_vote_and_reset_forks,
        },
        heaviest_subtree_fork_choice::HeaviestSubtreeForkChoice,
        progress_map::{ForkProgress, ProgressMap},
    },
    repair::cluster_slot_state_verifier::{
        self as verifier, BankFrozenState, DuplicateConfirmedState, DuplicateSlotsToRepair,
        DuplicateSlotsTracker, EpochSlotsFrozenSlots, PurgeRepairSlotCounter, SlotStateUpdate,
    },
};
use solana_hash::Hash;
use solana_ledger::blockstore::Blockstore;
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;
use solana_runtime::consensus::latest_validator_votes_for_frozen_banks::LatestValidatorVotesForFrozenBanks;
use solana_runtime::consensus::unfrozen_gossip_verified_vote_hashes::UnfrozenGossipVerifiedVoteHashes;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroUsize,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum NativePolicyError {
    #[error("native policy admission capacity reached")]
    Capacity,
    #[error("exact frozen native Bank differs at slot {0}")]
    Identity(Slot),
    #[error("native parent/root lineage differs at slot {0}")]
    Lineage(Slot),
    #[error("missing native epoch {0}")]
    MissingEpoch(Epoch),
    #[error("unstaked gossip voter {0}")]
    UnstakedVoter(Pubkey),
    #[error("conflicting native epoch {0}")]
    ConflictingEpoch(Epoch),
    #[error("epoch {epoch} lacks authorized voter for {voter}")]
    MissingAuthorizedVoter { epoch: Epoch, voter: Pubkey },
    #[error("native epoch stake total differs for {0}")]
    StakeTotal(Epoch),
    #[error("native confirmation evidence failed")]
    Evidence,
    #[error("native observer identity {0} has validator stake or is a vote account")]
    ObserverIdentity(Pubkey),
    #[error("confirmation contradicts native lineage at {0}")]
    Confirmation(Slot),
    #[error("local Tower root lacks exact selected source")]
    RootEvidence,
    #[error("native duplicate verifier has not authorized this replacement")]
    ReplacementEvidence,
    #[error(transparent)]
    Epoch(#[from] EpochStakeError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_signer::Signer;

    fn replay() -> NativeReplay {
        let leader = solana_keypair::Keypair::new();
        let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
            1_000_000_000,
            &leader.pubkey(),
            1_000_000_000,
        );
        genesis
            .genesis_config
            .accounts
            .remove(&agave_feature_set::alpenglow::id());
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
        NativeReplay::from_root(bank, NonZeroUsize::new(4).unwrap()).unwrap()
    }

    #[test]
    fn production_tower_uses_real_identity_and_never_adopts_cluster_root_as_local_root() {
        let replay = replay();
        let identity = Pubkey::new_unique();
        let policy = NativePolicy::new(&replay, NonZeroUsize::new(4).unwrap(), identity).unwrap();
        assert_eq!(policy.tower.node_pubkey, identity);
        let bank = replay.bank(replay.root()).unwrap();
        let stakes = bank.epoch_stakes(bank.epoch()).unwrap();
        let staked_identity = *stakes.node_id_to_vote_accounts().keys().next().unwrap();
        assert!(matches!(
            NativePolicy::new(&replay, NonZeroUsize::new(4).unwrap(), staked_identity),
            Err(NativePolicyError::ObserverIdentity(id)) if id == staked_identity
        ));
        let mut commitment = CommitmentTracker::new(bank.slot());
        commitment.observe_bank_roots((100, Hash::new_unique()), vec![(90, 100)], 100);
        assert_eq!(policy.tower.root(), bank.slot());
        assert!(
            policy
                .authorize_root(&replay, &commitment)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn equal_slot_and_hash_cannot_replace_a_different_native_lifetime() {
        let replay = replay();
        let mut policy =
            NativePolicy::new(&replay, NonZeroUsize::new(4).unwrap(), Pubkey::new_unique())
                .unwrap();
        let root = policy.root;
        policy.admit(&replay, root).unwrap();
        let forged = FrozenBankIdentity {
            bank_id: root.bank_id + 1,
            ..root
        };
        assert!(matches!(
            policy.admit(&replay, forged),
            Err(NativePolicyError::Identity(_))
        ));
        assert_eq!(policy.tower.last_voted_slot(), None);
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeRootAuthorization {
    pub prior: FrozenBankIdentity,
    pub root: FrozenBankIdentity,
    pub source: FrozenBankIdentity,
    pub supermajority_root: Slot,
    pub source_lineage: Vec<FrozenBankIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeInvalidationAuthorization {
    pub prior: FrozenBankIdentity,
    pub stale: FrozenBankIdentity,
    pub replacement_hash: Hash,
    pub retired: Vec<FrozenBankIdentity>,
}

pub struct NativePolicy {
    hsf: HeaviestSubtreeForkChoice,
    tower: Tower,
    progress: ProgressMap,
    latest_votes: LatestValidatorVotesForFrozenBanks,
    unfrozen_votes: UnfrozenGossipVerifiedVoteHashes,
    identity: Pubkey,
    root: FrozenBankIdentity,
    root_source: Option<FrozenBankIdentity>,
    processed: Slot,
    banks: HashMap<Slot, RetainedBank>,
    max_banks: NonZeroUsize,
    duplicates: DuplicateSlotsTracker,
    epoch_frozen: EpochSlotsFrozenSlots,
    repairs: DuplicateSlotsToRepair,
    repair_count: PurgeRepairSlotCounter,
    checked: HashMap<Slot, (FrozenBankIdentity, Option<Hash>)>,
    native_confirmed: BTreeMap<Slot, Hash>,
    newly_computed: Vec<Slot>,
}

impl NativePolicy {
    fn check_observer_identity(bank: &Bank, identity: Pubkey) -> Result<(), NativePolicyError> {
        let stakes = bank
            .epoch_stakes(bank.epoch())
            .ok_or(NativePolicyError::MissingEpoch(bank.epoch()))?;
        if bank.vote_accounts().contains_key(&identity)
            || stakes
                .node_id_to_stake(&identity)
                .is_some_and(|stake| stake > 0)
        {
            return Err(NativePolicyError::ObserverIdentity(identity));
        }
        Ok(())
    }

    pub fn new(
        replay: &NativeReplay,
        max_banks: NonZeroUsize,
        identity: Pubkey,
    ) -> Result<Self, NativePolicyError> {
        let bank = replay
            .bank(replay.root())
            .ok_or(NativePolicyError::Identity(replay.root()))?;
        let root = FrozenBankIdentity::of(&bank).ok_or(NativePolicyError::Identity(bank.slot()))?;
        // BM has a real node identity but no voting account. Reject a collision
        // rather than silently adopting an unrelated on-chain Tower.
        Self::check_observer_identity(&bank, identity)?;
        let tower = Tower::new(&identity, &identity, root.slot, &bank);
        let mut progress = ProgressMap::default();
        progress.insert(
            root.slot,
            ForkProgress::new_from_bank(&bank, &identity, &identity, None, 0, 0, None),
        );
        Ok(Self {
            hsf: HeaviestSubtreeForkChoice::new((root.slot, root.hash)),
            tower,
            progress,
            latest_votes: Default::default(),
            unfrozen_votes: Default::default(),
            identity,
            root,
            root_source: None,
            processed: root.slot,
            banks: HashMap::from([(
                root.slot,
                RetainedBank {
                    identity: root,
                    parent: None,
                },
            )]),
            max_banks,
            duplicates: Default::default(),
            epoch_frozen: Default::default(),
            repairs: Default::default(),
            repair_count: Default::default(),
            checked: Default::default(),
            native_confirmed: Default::default(),
            newly_computed: Vec::new(),
        })
    }
    pub fn hsf(&self) -> &HeaviestSubtreeForkChoice {
        &self.hsf
    }
    pub fn tower(&self) -> &Tower {
        &self.tower
    }
    pub fn processed_slot(&self) -> Slot {
        self.processed
    }
    pub fn duplicate_repairs(&self) -> impl Iterator<Item = (Slot, Hash)> + '_ {
        self.repairs.iter().map(|(&s, &h)| (s, h))
    }
    fn check_root(&self, replay: &NativeReplay) -> Result<(), NativePolicyError> {
        if replay.root() != self.root.slot || replay.bank_exact(self.root).is_none() {
            return Err(NativePolicyError::Lineage(self.root.slot));
        }
        Ok(())
    }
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
            .and_then(|b| FrozenBankIdentity::of(&b))
            .ok_or(NativePolicyError::Lineage(identity.slot))?;
        self.lineage(replay, parent)?;
        if identity.slot <= parent.slot {
            return Err(NativePolicyError::Lineage(identity.slot));
        }
        Self::check_observer_identity(&bank, self.identity)?;
        let previous_leader = self.progress.get_latest_leader_slot_must_exist(parent.slot);
        let parent_progress = &self.progress[&parent.slot];
        self.progress.insert(
            identity.slot,
            ForkProgress::new_from_bank(
                &bank,
                &self.identity,
                &self.identity,
                previous_leader,
                parent_progress.num_blocks_on_fork + 1,
                parent_progress.num_dropped_blocks_on_fork + identity.slot - parent.slot - 1,
                None,
            ),
        );
        self.hsf.add_new_leaf_slot(
            (identity.slot, identity.hash),
            Some((parent.slot, parent.hash)),
        );
        if let Some(voters) = self
            .unfrozen_votes
            .remove_slot_hash(identity.slot, &identity.hash)
        {
            for voter in voters {
                self.latest_votes
                    .check_add_vote(voter, identity.slot, Some(identity.hash), false);
            }
        }
        let ancestors = replay.bank_forks().read().unwrap().ancestors();
        let state = collect_bank_vote_stats(
            &self.identity,
            &bank,
            self.root.slot,
            &ancestors,
            &self.progress,
            &self.tower,
            &mut self.hsf,
            &mut self.latest_votes,
            &mut HashSet::<_, ahash::RandomState>::default(),
        );
        let stats = self.progress.get_fork_stats_mut(identity.slot).unwrap();
        stats.fork_stake = state.fork_stake;
        stats.total_stake = state.total_stake;
        stats.voted_stakes = state.voted_stakes;
        stats.lockout_intervals = state.lockout_intervals;
        stats.my_latest_landed_vote = state.my_latest_landed_vote;
        stats.block_height = bank.block_height();
        stats.computed = true;
        self.newly_computed.push(identity.slot);
        self.banks.insert(
            identity.slot,
            RetainedBank {
                identity,
                parent: Some(parent),
            },
        );
        Ok(())
    }
    pub(crate) fn observe_gossip(&mut self, voter: Pubkey, slot: Slot, hash: Hash) {
        self.unfrozen_votes.add_vote(
            voter,
            slot,
            hash,
            self.hsf.contains_block(&(slot, hash)),
            &mut self.latest_votes,
        );
    }
    fn check_evidence(evidence: &CommitmentTracker) -> Result<(), NativePolicyError> {
        if evidence.evidence_failed() || evidence.conflicting_duplicate_confirmed().is_some() {
            return Err(NativePolicyError::Evidence);
        }
        Ok(())
    }
    /// Run production frozen/duplicate updates against the real ledger. Its
    /// repair map is the sole source of automatic replacement authorization.
    pub fn check_duplicates(
        &mut self,
        replay: &NativeReplay,
        ledger: &Blockstore,
        evidence: &CommitmentTracker,
    ) -> Result<(), NativePolicyError> {
        self.refresh_validity(replay, evidence)?;
        for (slot, hash) in evidence.duplicate_entries() {
            if self
                .native_confirmed
                .get(&slot)
                .is_some_and(|old| *old != hash)
            {
                return Err(NativePolicyError::Confirmation(slot));
            }
            self.native_confirmed.insert(slot, hash);
        }
        let confirmed = &self.native_confirmed;
        let mut ids: Vec<_> = self.banks.values().map(|b| b.identity).collect();
        ids.sort_unstable_by_key(|id| id.slot);
        for id in ids {
            if id.slot <= self.root.slot {
                continue;
            }
            let hash = confirmed.get(&id.slot).copied();
            if self.checked.get(&id.slot) == Some(&(id, hash)) {
                continue;
            }
            let newly_frozen = self.checked.get(&id.slot).is_none_or(|(old, _)| *old != id);
            let update = if !newly_frozen && let Some(hash) = hash {
                SlotStateUpdate::DuplicateConfirmed(DuplicateConfirmedState::new_from_state(
                    hash,
                    || false,
                    || Some(id.hash),
                ))
            } else {
                SlotStateUpdate::BankFrozen(BankFrozenState::new_from_state(
                    id.slot,
                    id.hash,
                    &self.duplicates,
                    confirmed,
                    &self.hsf,
                    &self.epoch_frozen,
                ))
            };
            // One update produces a finite notification batch. Drain concurrently
            // so the native blocking sender cannot strand this coordinator.
            std::thread::scope(|scope| {
                let (sender, receiver) = crossbeam_channel::bounded(1);
                scope.spawn(move || for _ in receiver {});
                verifier::check_slot_agrees_with_cluster(
                    id.slot,
                    self.root.slot,
                    ledger,
                    &mut self.duplicates,
                    &mut self.epoch_frozen,
                    &mut self.hsf,
                    &mut self.repairs,
                    &sender,
                    &mut self.repair_count,
                    update,
                );
                drop(sender);
            });
            self.checked.insert(id.slot, (id, hash));
        }
        for slot in std::mem::take(&mut self.newly_computed) {
            let stats = self
                .progress
                .get_fork_stats(slot)
                .ok_or(NativePolicyError::Identity(slot))?;
            let forks = solana_core::replay_stage::ReplayStage::tower_duplicate_confirmed_forks(
                &self.tower,
                &stats.voted_stakes,
                stats.total_stake,
                &self.progress,
                replay.bank_forks(),
            );
            std::thread::scope(|scope| {
                let (sender, receiver) = crossbeam_channel::bounded(1);
                scope.spawn(move || for _ in receiver {});
                solana_core::replay_stage::ReplayStage::mark_slots_duplicate_confirmed(
                    &forks,
                    ledger,
                    replay.bank_forks(),
                    &mut self.progress,
                    &mut self.duplicates,
                    &mut self.hsf,
                    &mut self.epoch_frozen,
                    &mut self.repairs,
                    &sender,
                    &mut self.repair_count,
                    &mut self.native_confirmed,
                );
            });
        }
        if self.repairs.len() > self.max_banks.get() {
            return Err(NativePolicyError::Capacity);
        }
        Ok(())
    }
    pub(crate) fn refresh_validity(
        &mut self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        for bank in self.banks.values() {
            if replay.bank_exact(bank.identity).is_none() {
                return Err(NativePolicyError::Identity(bank.identity.slot));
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
        let (ancestors, descendants, frozen) = {
            let forks = replay.bank_forks().read().unwrap();
            (
                forks.ancestors(),
                forks.descendants(),
                forks.frozen_banks().map(|(_, b)| b).collect::<Vec<_>>(),
            )
        };
        // The frozen root is also a native fork-choice candidate on idle input.
        // Cache its recency/has-voted state so selection cannot vote the root again.
        for slot in self.banks.keys().copied() {
            cache_tower_stats(&mut self.progress, &self.tower, slot, &ancestors);
        }
        let (best, same) = self.hsf.select_forks(
            &frozen,
            &self.tower,
            &self.progress,
            &ancestors,
            replay.bank_forks(),
        );
        let selected = select_vote_and_reset_forks(
            &best,
            same.as_ref(),
            &ancestors,
            &descendants,
            &self.progress,
            &mut self.tower,
            &self.latest_votes,
            &self.hsf,
        );
        if let Some(reset) = selected.reset_bank {
            self.processed = reset.slot();
        }
        let Some((bank, _decision)) = selected.vote_bank else {
            return Ok(None);
        };
        let identity =
            FrozenBankIdentity::of(&bank).ok_or(NativePolicyError::Identity(bank.slot()))?;
        self.lineage(replay, identity)?;
        if self.tower.record_bank_vote(&bank).is_some() {
            self.root_source = Some(identity);
        }
        // Same ancestry and local-Tower override input as the production
        // commitment service. The actual observer identity has no vote-account
        // stake, so its local votes cannot manufacture cluster rooted stake.
        let ancestors = bank.status_cache_ancestors();
        if !ancestors.is_empty() {
            let (_, roots) = solana_runtime::consensus::commitment::aggregate_commitment(
                &ancestors,
                &bank,
                &(self.identity, self.tower.vote_state().clone()),
            );
            let total = self
                .progress
                .get_fork_stats(identity.slot)
                .ok_or(NativePolicyError::Identity(identity.slot))?
                .total_stake;
            evidence.observe_bank_roots((identity.slot, identity.hash), roots, total);
        }
        Ok(Some(identity))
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
            let parent = bank.parent().and_then(|b| FrozenBankIdentity::of(&b));
            if parent != retained.parent || parent.is_none_or(|p| p.slot >= cursor.slot) {
                return Err(NativePolicyError::Lineage(cursor.slot));
            }
            cursor = parent.unwrap();
        }
        path.reverse();
        Ok(path)
    }
    pub fn authorize_root(
        &self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
    ) -> Result<Option<NativeRootAuthorization>, NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        let target = self.tower.root();
        if target <= self.root.slot {
            return Ok(None);
        }
        let source = self.root_source.ok_or(NativePolicyError::RootEvidence)?;
        let source_lineage = self.lineage(replay, source)?;
        let root = *source_lineage
            .iter()
            .find(|id| id.slot == target)
            .ok_or(NativePolicyError::RootEvidence)?;
        for id in &source_lineage {
            if evidence
                .duplicate_hash(id.slot)
                .is_some_and(|hash| hash != id.hash)
            {
                return Err(NativePolicyError::Confirmation(id.slot));
            }
        }
        Ok(Some(NativeRootAuthorization {
            prior: self.root,
            root,
            source,
            supermajority_root: evidence.supermajority_root(),
            source_lineage,
        }))
    }
    pub fn note_applied_root(
        &mut self,
        replay: &NativeReplay,
        root: FrozenBankIdentity,
    ) -> Result<(), NativePolicyError> {
        if replay.root() != root.slot
            || replay.bank_exact(root).is_none()
            || root.slot != self.tower.root()
        {
            return Err(NativePolicyError::Lineage(root.slot));
        }
        self.hsf.set_tree_root((root.slot, root.hash));
        self.unfrozen_votes.set_root(root.slot);
        self.banks
            .retain(|_, b| self.hsf.contains_block(&(b.identity.slot, b.identity.hash)));
        self.progress
            .retain(|slot, _| self.banks.contains_key(slot));
        self.banks
            .get_mut(&root.slot)
            .ok_or(NativePolicyError::Identity(root.slot))?
            .parent = None;
        self.duplicates.retain(|s| *s > root.slot);
        self.epoch_frozen.retain(|s, _| *s > root.slot);
        self.repairs.retain(|s, _| *s > root.slot);
        self.repair_count.retain(|s, _| *s > root.slot);
        self.checked.retain(|s, _| self.banks.contains_key(s));
        self.native_confirmed.retain(|s, _| *s > root.slot);
        self.root = root;
        Ok(())
    }
    pub fn authorize_invalidation(
        &self,
        replay: &NativeReplay,
        evidence: &CommitmentTracker,
        stale: FrozenBankIdentity,
        replacement_hash: Hash,
    ) -> Result<NativeInvalidationAuthorization, NativePolicyError> {
        self.check_root(replay)?;
        Self::check_evidence(evidence)?;
        self.lineage(replay, stale)?;
        if stale.slot <= self.root.slot {
            return Err(NativePolicyError::Confirmation(stale.slot));
        }
        if replacement_hash == stale.hash
            || evidence.duplicate_hash(stale.slot) != Some(replacement_hash)
            || self.repairs.get(&stale.slot) != Some(&replacement_hash)
        {
            return Err(NativePolicyError::ReplacementEvidence);
        }
        let mut retired = Vec::new();
        for bank in self.banks.values() {
            if self.lineage(replay, bank.identity)?.contains(&stale) {
                let id = bank.identity;
                if self.hsf.is_duplicate_confirmed(&(id.slot, id.hash)) == Some(true)
                    || evidence.confirmed_hash(id.slot) == Some(id.hash)
                {
                    return Err(NativePolicyError::Confirmation(id.slot));
                }
                retired.push(id);
            }
        }
        retired.sort_unstable_by_key(|b| std::cmp::Reverse(b.slot));
        Ok(NativeInvalidationAuthorization {
            prior: self.root,
            stale,
            replacement_hash,
            retired,
        })
    }
    pub(crate) fn note_invalidated(
        &mut self,
        replay: &NativeReplay,
        plan: &NativeInvalidationAuthorization,
    ) -> Result<(), NativePolicyError> {
        self.check_root(replay)?;
        if plan.prior != self.root
            || plan.retired.iter().any(|id| {
                self.banks.get(&id.slot).map(|b| b.identity) != Some(*id)
                    || replay.bank(id.slot).is_some()
            })
        {
            return Err(NativePolicyError::Identity(plan.stale.slot));
        }
        self.hsf
            .mark_fork_invalid_candidate(&(plan.stale.slot, plan.stale.hash));
        for id in &plan.retired {
            self.banks.remove(&id.slot);
            self.progress.remove(&id.slot);
            self.checked.remove(&id.slot);
            self.newly_computed.retain(|slot| *slot != id.slot);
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
                .is_some_and(|h| h != id.hash)
                || self
                    .hsf
                    .latest_invalid_ancestor(&(id.slot, id.hash))
                    .is_some()
            {
                return Err(NativePolicyError::Confirmation(id.slot));
            }
        }
        for (s, h) in evidence.confirmed_entries() {
            if s >= self.root.slot
                && s < slot
                && !path.iter().any(|id| id.slot == s && id.hash == h)
            {
                return Err(NativePolicyError::Confirmation(s));
            }
        }
        Ok(())
    }
}
