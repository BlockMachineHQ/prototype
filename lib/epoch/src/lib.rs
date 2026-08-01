//! Validated epoch stake state shared by replay-facing components.
//!
//! This crate is a protocol-domain leaf: it owns immutable stake contexts and
//! the one pinned duplicate-threshold calculation, but no service, channel, or
//! dependency on another BlockMachine crate.

pub mod artifacts;
pub mod leaders;
pub mod rewards;
pub mod stakes;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroU64,
    sync::{Arc, RwLock},
};

use serde::{Deserialize, Serialize};
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_sha256_hasher::Hasher;
use thiserror::Error;

const FINGERPRINT_DOMAIN: &[u8] = b"bm-epoch-stake-context-v1";

/// agave `consensus::SWITCH_FORK_THRESHOLD`.
const SWITCH_FORK_THRESHOLD: f64 = 0.38;
/// agave `replay_stage::DUPLICATE_LIVENESS_THRESHOLD`.
const DUPLICATE_LIVENESS_THRESHOLD: f64 = 0.1;
/// agave `replay_stage::DUPLICATE_THRESHOLD` (= 0.52), defined from the two
/// constants above exactly as agave does (`core/src/replay_stage.rs:115`). A
/// `const_assert!(DUPLICATE_THRESHOLD > 0.5)` in agave guarantees at most one
/// version of a slot can ever cross it.
pub const DUPLICATE_THRESHOLD: f64 = 1.0 - SWITCH_FORK_THRESHOLD - DUPLICATE_LIVENESS_THRESHOLD;

/// `(total_active_stake * DUPLICATE_THRESHOLD) as u64`, the precomputed cutoff.
/// A tally crosses the cutoff only when its distinct-voter stake is strictly
/// greater than this value.
pub fn threshold_stake(total_stake: u64) -> u64 {
    (total_stake as f64 * DUPLICATE_THRESHOLD) as u64
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct HashTally {
    voted: BTreeSet<Pubkey>,
    stake: u64,
}

/// Agave `VoteStakeTracker` reduced to one slot and shared by consumers without
/// creating a replay/shred dependency edge.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct SlotConfirm {
    tallies: BTreeMap<Hash, HashTally>,
    confirmed: Option<Hash>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VoteOutcome {
    pub counted: bool,
    pub newly_confirmed: bool,
    pub new_candidate_hash: bool,
}

impl SlotConfirm {
    pub fn confirmed(&self) -> Option<Hash> {
        self.confirmed
    }

    pub fn add(&mut self, voter: Pubkey, hash: Hash, stake: u64, threshold: u64) -> VoteOutcome {
        let already_confirmed = self.confirmed.is_some();
        let new_candidate_hash = !self.tallies.is_empty() && !self.tallies.contains_key(&hash);
        let tally = self.tallies.entry(hash).or_default();
        let counted = tally.voted.insert(voter);
        if counted {
            tally.stake = tally.stake.saturating_add(stake);
        }
        let newly_confirmed = !already_confirmed && counted && tally.stake > threshold;
        if newly_confirmed {
            self.confirmed = Some(hash);
        }
        VoteOutcome {
            counted,
            newly_confirmed,
            new_candidate_hash,
        }
    }
}

/// Frozen stake and authorized-voter identity for one vote account in an epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EpochStakeRecord {
    pub vote_pubkey: Pubkey,
    pub stake: u64,
    pub authorized_voter: Pubkey,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum EpochStakeError {
    #[error("vote pubkey {0} has zero stake; omit zero-stake records")]
    ZeroStake(Pubkey),
    #[error("duplicate vote pubkey {0}")]
    DuplicateVotePubkey(Pubkey),
    #[error("total stake overflows u64 for epoch {0}")]
    TotalStakeOverflow(Epoch),
    #[error("epoch {0} has zero total stake")]
    ZeroTotalStake(Epoch),
    #[error("epoch {0} is already published with a different fingerprint")]
    ConflictingEpoch(Epoch),
}

/// Validated, immutable stake inputs for one epoch.
#[derive(Clone, Debug)]
pub struct EpochStakeContext {
    epoch: Epoch,
    total_stake: NonZeroU64,
    stakes: Arc<HashMap<Pubkey, u64>>,
    authorized_voters: Arc<HashMap<Pubkey, Pubkey>>,
    records: Arc<[EpochStakeRecord]>,
    fingerprint: Hash,
}

impl EpochStakeContext {
    pub fn new(epoch: Epoch, mut records: Vec<EpochStakeRecord>) -> Result<Self, EpochStakeError> {
        records.sort_unstable_by_key(|record| record.vote_pubkey);

        let mut stakes = HashMap::with_capacity(records.len());
        let mut authorized_voters = HashMap::with_capacity(records.len());
        let mut total_stake = 0u64;
        for record in &records {
            if record.stake == 0 {
                return Err(EpochStakeError::ZeroStake(record.vote_pubkey));
            }
            if stakes.insert(record.vote_pubkey, record.stake).is_some() {
                return Err(EpochStakeError::DuplicateVotePubkey(record.vote_pubkey));
            }
            authorized_voters.insert(record.vote_pubkey, record.authorized_voter);
            total_stake = total_stake
                .checked_add(record.stake)
                .ok_or(EpochStakeError::TotalStakeOverflow(epoch))?;
        }

        let total_stake =
            NonZeroU64::new(total_stake).ok_or(EpochStakeError::ZeroTotalStake(epoch))?;
        let fingerprint = fingerprint(epoch, total_stake, &records);

        Ok(Self {
            epoch,
            total_stake,
            stakes: Arc::new(stakes),
            authorized_voters: Arc::new(authorized_voters),
            records: records.into(),
            fingerprint,
        })
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn total_stake(&self) -> NonZeroU64 {
        self.total_stake
    }

    pub fn stakes(&self) -> &Arc<HashMap<Pubkey, u64>> {
        &self.stakes
    }

    pub fn authorized_voters(&self) -> &Arc<HashMap<Pubkey, Pubkey>> {
        &self.authorized_voters
    }

    pub fn records(&self) -> &[EpochStakeRecord] {
        &self.records
    }

    pub fn fingerprint(&self) -> &Hash {
        &self.fingerprint
    }
}

fn fingerprint(epoch: Epoch, total_stake: NonZeroU64, records: &[EpochStakeRecord]) -> Hash {
    let mut hasher = Hasher::default();
    hasher.hash(FINGERPRINT_DOMAIN);
    hasher.hash(&epoch.to_le_bytes());
    hasher.hash(&total_stake.get().to_le_bytes());
    for record in records {
        hasher.hash(record.vote_pubkey.as_ref());
        hasher.hash(&record.stake.to_le_bytes());
        hasher.hash(record.authorized_voter.as_ref());
    }
    hasher.result()
}

type EpochContexts = BTreeMap<Epoch, Arc<EpochStakeContext>>;

/// Copy-on-write catalog of frozen epoch stake contexts.
#[derive(Clone, Debug)]
pub struct EpochStakeCatalog {
    epoch_schedule: EpochSchedule,
    contexts: Arc<RwLock<Arc<EpochContexts>>>,
}

impl EpochStakeCatalog {
    pub fn new(epoch_schedule: EpochSchedule) -> Self {
        Self {
            epoch_schedule,
            contexts: Arc::new(RwLock::new(Arc::new(BTreeMap::new()))),
        }
    }

    pub fn epoch_schedule(&self) -> &EpochSchedule {
        &self.epoch_schedule
    }

    pub fn get(&self, epoch: Epoch) -> Option<Arc<EpochStakeContext>> {
        self.snapshot().get(&epoch).cloned()
    }

    pub fn for_slot(&self, slot: Slot) -> Option<Arc<EpochStakeContext>> {
        self.get(self.epoch_schedule.get_epoch(slot))
    }

    pub fn snapshot(&self) -> Arc<BTreeMap<Epoch, Arc<EpochStakeContext>>> {
        self.contexts
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Drop every context whose epoch is below `bound`, returning how many were
    /// removed. Mirrors agave's epoch-stakes retention: `update_epoch_stakes`
    /// retains `epoch >= leader_schedule_epoch - (MAX_LEADER_SCHEDULE_STAKES -
    /// 1)` when a new leader-schedule epoch is inserted (bank.rs:2399-2407).
    pub fn prune_below(&self, bound: Epoch) -> usize {
        let mut contexts = self
            .contexts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if contexts.keys().next().is_none_or(|&oldest| oldest >= bound) {
            return 0;
        }
        let mut next = (**contexts).clone();
        next.retain(|&epoch, _| epoch >= bound);
        let pruned = contexts.len() - next.len();
        *contexts = Arc::new(next);
        pruned
    }

    pub fn publish(&self, context: EpochStakeContext) -> Result<(), EpochStakeError> {
        let mut contexts = self
            .contexts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = contexts.get(&context.epoch) {
            return if existing.fingerprint == context.fingerprint {
                Ok(())
            } else {
                Err(EpochStakeError::ConflictingEpoch(context.epoch))
            };
        }

        let mut next = (**contexts).clone();
        next.insert(context.epoch, Arc::new(context));
        *contexts = Arc::new(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pubkey(byte: u8) -> Pubkey {
        Pubkey::from([byte; 32])
    }

    fn record(vote: u8, stake: u64, authorized: u8) -> EpochStakeRecord {
        EpochStakeRecord {
            vote_pubkey: pubkey(vote),
            stake,
            authorized_voter: pubkey(authorized),
        }
    }

    fn context(epoch: Epoch, stake: u64) -> EpochStakeContext {
        EpochStakeContext::new(epoch, vec![record(1, stake, 11)]).unwrap()
    }

    #[test]
    fn duplicate_threshold_matches_agave_cutoff() {
        assert_eq!(threshold_stake(100), 52);
        assert_eq!(threshold_stake(101), 52);
    }

    #[test]
    fn records_are_serializable_and_context_is_deterministic() {
        let high = record(9, 20, 19);
        let low = record(2, 10, 12);
        let encoded = bincode::serialize(&high).unwrap();
        assert_eq!(
            bincode::deserialize::<EpochStakeRecord>(&encoded).unwrap(),
            high
        );

        let left = EpochStakeContext::new(7, vec![high.clone(), low.clone()]).unwrap();
        let right = EpochStakeContext::new(7, vec![low.clone(), high.clone()]).unwrap();

        assert_eq!(left.records(), &[low, high]);
        assert_eq!(left.records(), right.records());
        assert_eq!(left.fingerprint(), right.fingerprint());
        assert_eq!(
            left.fingerprint().to_bytes(),
            [
                0x76, 0x98, 0xae, 0x51, 0xd2, 0xb3, 0x31, 0xd3, 0x48, 0x43, 0x2d, 0xb3, 0x04, 0xe6,
                0x3b, 0x07, 0xab, 0x3d, 0xb7, 0xc8, 0x78, 0x7a, 0x74, 0x3b, 0xb2, 0xe9, 0x7c, 0x9c,
                0x14, 0x7b, 0x31, 0x18,
            ]
        );
        assert_eq!(left.total_stake().get(), 30);
        assert_eq!(left.stakes().get(&pubkey(2)), Some(&10));
        assert_eq!(left.authorized_voters().get(&pubkey(9)), Some(&pubkey(19)));

        let different_epoch = EpochStakeContext::new(8, left.records().to_vec()).unwrap();
        let different_voter =
            EpochStakeContext::new(7, vec![record(2, 10, 12), record(9, 20, 20)]).unwrap();
        assert_ne!(left.fingerprint(), different_epoch.fingerprint());
        assert_ne!(left.fingerprint(), different_voter.fingerprint());
    }

    #[test]
    fn duplicate_vote_pubkeys_are_rejected() {
        let error =
            EpochStakeContext::new(3, vec![record(1, 5, 11), record(1, 6, 12)]).unwrap_err();
        assert_eq!(error, EpochStakeError::DuplicateVotePubkey(pubkey(1)));
    }

    #[test]
    fn zero_stake_records_are_rejected() {
        let error = EpochStakeContext::new(3, vec![record(1, 0, 11)]).unwrap_err();
        assert_eq!(error, EpochStakeError::ZeroStake(pubkey(1)));
    }

    #[test]
    fn total_stake_overflow_is_rejected() {
        let error =
            EpochStakeContext::new(3, vec![record(1, u64::MAX, 11), record(2, 1, 12)]).unwrap_err();
        assert_eq!(error, EpochStakeError::TotalStakeOverflow(3));
    }

    #[test]
    fn zero_total_is_rejected() {
        let error = EpochStakeContext::new(3, Vec::new()).unwrap_err();
        assert_eq!(error, EpochStakeError::ZeroTotalStake(3));
    }

    #[test]
    fn slot_lookup_uses_epoch_schedule() {
        let schedule = EpochSchedule::custom(64, 64, false);
        let catalog = EpochStakeCatalog::new(schedule.clone());
        catalog.publish(context(1, 10)).unwrap();
        catalog.publish(context(2, 20)).unwrap();

        assert_eq!(catalog.epoch_schedule(), &schedule);
        assert!(catalog.for_slot(63).is_none());
        assert_eq!(catalog.for_slot(64).unwrap().epoch(), 1);
        assert_eq!(catalog.for_slot(127).unwrap().epoch(), 1);
        assert_eq!(catalog.for_slot(128).unwrap().epoch(), 2);
    }

    #[test]
    fn identical_publication_is_idempotent() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::without_warmup());
        let first = EpochStakeContext::new(4, vec![record(2, 5, 12), record(1, 6, 11)]).unwrap();
        let identical =
            EpochStakeContext::new(4, vec![record(1, 6, 11), record(2, 5, 12)]).unwrap();
        catalog.publish(first).unwrap();
        let before = catalog.snapshot();

        catalog.publish(identical).unwrap();
        let after = catalog.snapshot();

        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.len(), 1);
    }

    #[test]
    fn conflicting_publication_is_rejected_without_changing_snapshot() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::without_warmup());
        catalog.publish(context(4, 10)).unwrap();
        let before = catalog.snapshot();

        let error = catalog.publish(context(4, 11)).unwrap_err();
        let after = catalog.snapshot();

        assert_eq!(error, EpochStakeError::ConflictingEpoch(4));
        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.get(&4).unwrap().total_stake().get(), 10);
    }

    #[test]
    fn prune_below_drops_only_older_epochs() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::without_warmup());
        for epoch in 1..=5 {
            catalog.publish(context(epoch, 10 * epoch)).unwrap();
        }
        let before = catalog.snapshot();

        // No-op prune leaves the snapshot untouched (same Arc).
        assert_eq!(catalog.prune_below(1), 0);
        assert!(Arc::ptr_eq(&before, &catalog.snapshot()));

        assert_eq!(catalog.prune_below(4), 3);
        let after = catalog.snapshot();
        assert_eq!(after.keys().copied().collect::<Vec<_>>(), vec![4, 5]);
        assert!(catalog.get(3).is_none());
        assert!(catalog.get(4).is_some());
    }

    #[test]
    fn snapshots_are_complete_and_shared_by_catalog_clones() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::without_warmup());
        catalog.publish(context(4, 10)).unwrap();
        let old = catalog.snapshot();
        let clone = catalog.clone();

        clone.publish(context(5, 20)).unwrap();
        let new = catalog.snapshot();

        assert_eq!(old.keys().copied().collect::<Vec<_>>(), vec![4]);
        assert_eq!(new.keys().copied().collect::<Vec<_>>(), vec![4, 5]);
        assert_eq!(clone.get(5).unwrap().total_stake().get(), 20);
    }
}
