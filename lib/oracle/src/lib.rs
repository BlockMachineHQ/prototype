//! Stake-weighted exact bank-hash reconciliation.
//!
//! The tally crossing matches Agave 4.1.2's `VoteStakeTracker::add_vote_pubkey`:
//! distinct vote pubkeys accumulate stake and cross only when
//! `(total_epoch_stake as f64 * DUPLICATE_THRESHOLD) as u64 < new_stake`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bm_epoch::{EpochStakeCatalog, threshold_stake};
use serde::{Deserialize, Serialize};
use solana_clock::{Epoch, Slot};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use thiserror::Error;

const CHECKPOINT_VERSION: u32 = 2;
const LEGACY_CHECKPOINT_VERSION: u32 = 1;
pub const RETENTION_SLOTS: Slot = 8192;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VoteAttestation {
    pub voter: Pubkey,
    pub slot: Slot,
    pub bank_hash: Hash,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Observation {
    Ignored,
    Pending,
    Matched { slot: Slot },
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("bank hash mismatch for slot {slot}: actual={computed}, expected={cluster}")]
pub struct MismatchError {
    pub slot: Slot,
    pub computed: Hash,
    pub cluster: Hash,
}

#[derive(Debug, Error)]
pub enum CheckpointError {
    #[error("{0}")]
    Invalid(String),
    #[error("encode oracle checkpoint: {0}")]
    Encode(#[source] bincode::Error),
    #[error("decode oracle checkpoint version: {0}")]
    DecodeVersion(#[source] bincode::Error),
    #[error("decode v{version} oracle checkpoint: {source}")]
    Decode {
        version: u32,
        #[source]
        source: bincode::Error,
    },
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct OracleStats {
    pub computed: u64,
    pub matched: u64,
    pub mismatched: u64,
    pub computed_unreconciled: u64,
    pub cluster_only: u64,
    pub cluster_disagreements: u64,
}

// This exact ordered representation was previously bm-epoch::SlotConfirm and is
// part of the persisted v1/v2 oracle format. Do not change its field order.
#[derive(Clone, Default, Serialize, Deserialize)]
struct HashTally {
    voted: BTreeSet<Pubkey>,
    stake: u64,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct SlotConfirm {
    tallies: BTreeMap<Hash, HashTally>,
    confirmed: Option<Hash>,
}

struct VoteOutcome {
    newly_confirmed: bool,
    new_candidate_hash: bool,
}

impl SlotConfirm {
    fn confirmed(&self) -> Option<Hash> {
        self.confirmed
    }

    fn add(&mut self, voter: Pubkey, hash: Hash, stake: u64, threshold: u64) -> VoteOutcome {
        let already_confirmed = self.confirmed.is_some();
        let new_candidate_hash = !self.tallies.is_empty() && !self.tallies.contains_key(&hash);
        let tally = self.tallies.entry(hash).or_default();
        let counted = tally.voted.insert(voter);
        if counted {
            // Agave's VoteStakeTracker uses ordinary u64 addition here.
            tally.stake += stake;
        }
        let newly_confirmed = !already_confirmed && counted && tally.stake > threshold;
        if newly_confirmed {
            self.confirmed = Some(hash);
        }
        VoteOutcome {
            newly_confirmed,
            new_candidate_hash,
        }
    }
}

pub struct Oracle {
    cluster: BTreeMap<Slot, SlotConfirm>,
    computed: BTreeMap<Slot, Hash>,
    reconciled: BTreeSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    stake_catalog: EpochStakeCatalog,
}

#[derive(Serialize, Deserialize)]
struct OracleCheckpoint {
    version: u32,
    cluster: BTreeMap<Slot, SlotConfirm>,
    computed: BTreeMap<Slot, Hash>,
    reconciled: BTreeSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    epoch_fingerprints: BTreeMap<Epoch, [u8; 32]>,
}

#[derive(Serialize, Deserialize)]
struct OracleCheckpointV1 {
    version: u32,
    cluster: BTreeMap<Slot, SlotConfirm>,
    computed: BTreeMap<Slot, Hash>,
    reconciled: BTreeSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    stake_fingerprint: [u8; 32],
}

fn invalid(message: impl Into<String>) -> CheckpointError {
    CheckpointError::Invalid(message.into())
}

fn legacy_stake_fingerprint(stakes: &HashMap<Pubkey, u64>, total_stake: u64) -> [u8; 32] {
    let mut entries: Vec<_> = stakes.iter().collect();
    entries.sort_unstable_by_key(|(pubkey, _)| **pubkey);
    let mut hasher = blake3::Hasher::new();
    hasher.update(&total_stake.to_le_bytes());
    hasher.update(&(entries.len() as u64).to_le_bytes());
    for (pubkey, stake) in entries {
        hasher.update(pubkey.as_ref());
        hasher.update(&stake.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn epoch_fingerprints(
    stake_catalog: &EpochStakeCatalog,
    computed: &BTreeMap<Slot, Hash>,
    cluster: &BTreeMap<Slot, SlotConfirm>,
) -> Result<BTreeMap<Epoch, [u8; 32]>, CheckpointError> {
    let mut fingerprints = BTreeMap::new();
    for slot in computed.keys().chain(cluster.keys()) {
        let context = stake_catalog.for_slot(*slot).ok_or_else(|| {
            invalid(format!(
                "oracle checkpoint references slot {slot} with unknown epoch stake context"
            ))
        })?;
        fingerprints.insert(context.epoch(), context.fingerprint().to_bytes());
    }
    Ok(fingerprints)
}

fn validate_bounds(
    floor: Slot,
    computed: &BTreeMap<Slot, Hash>,
    cluster: &BTreeMap<Slot, SlotConfirm>,
    reconciled_frontier: Slot,
    current_slot: Slot,
) -> Result<(), CheckpointError> {
    if floor > current_slot
        || computed.keys().any(|slot| *slot > current_slot)
        || cluster.keys().any(|slot| *slot > current_slot)
        || reconciled_frontier > current_slot
    {
        return Err(invalid(format!(
            "oracle checkpoint contains state beyond store slot {current_slot}"
        )));
    }
    Ok(())
}

impl Oracle {
    pub fn new(floor: Slot, stake_catalog: EpochStakeCatalog) -> Self {
        Self {
            cluster: BTreeMap::new(),
            computed: BTreeMap::new(),
            reconciled: BTreeSet::new(),
            stats: OracleStats::default(),
            floor,
            reconciled_frontier: floor,
            stake_catalog,
        }
    }

    pub fn restore(
        blob: &[u8],
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
        legacy_stake_weights: Option<&(HashMap<Pubkey, u64>, u64)>,
    ) -> Result<Self, CheckpointError> {
        let version: u32 = bincode::deserialize_from(&mut std::io::Cursor::new(blob))
            .map_err(CheckpointError::DecodeVersion)?;
        match version {
            CHECKPOINT_VERSION => {
                let saved: OracleCheckpoint = bincode::deserialize(blob)
                    .map_err(|source| CheckpointError::Decode { version, source })?;
                Self::restore_v2(saved, current_slot, stake_catalog)
            }
            LEGACY_CHECKPOINT_VERSION => {
                let saved: OracleCheckpointV1 = bincode::deserialize(blob)
                    .map_err(|source| CheckpointError::Decode { version, source })?;
                Self::restore_v1(saved, current_slot, stake_catalog, legacy_stake_weights)
            }
            version => Err(invalid(format!(
                "oracle checkpoint version {version} is neither {LEGACY_CHECKPOINT_VERSION} nor {CHECKPOINT_VERSION}"
            ))),
        }
    }

    fn restore_v2(
        saved: OracleCheckpoint,
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
    ) -> Result<Self, CheckpointError> {
        validate_bounds(
            saved.floor,
            &saved.computed,
            &saved.cluster,
            saved.reconciled_frontier,
            current_slot,
        )?;
        let expected = epoch_fingerprints(&stake_catalog, &saved.computed, &saved.cluster)?;
        if saved.epoch_fingerprints != expected {
            return Err(invalid(
                "oracle checkpoint epoch stake contexts do not match catalog",
            ));
        }
        Ok(Self {
            cluster: saved.cluster,
            computed: saved.computed,
            reconciled: saved.reconciled,
            stats: saved.stats,
            floor: saved.floor,
            reconciled_frontier: saved.reconciled_frontier,
            stake_catalog,
        })
    }

    fn restore_v1(
        saved: OracleCheckpointV1,
        current_slot: Slot,
        stake_catalog: EpochStakeCatalog,
        legacy_stake_weights: Option<&(HashMap<Pubkey, u64>, u64)>,
    ) -> Result<Self, CheckpointError> {
        validate_bounds(
            saved.floor,
            &saved.computed,
            &saved.cluster,
            saved.reconciled_frontier,
            current_slot,
        )?;
        let mut referenced_epoch = None;
        for slot in saved.computed.keys().chain(saved.cluster.keys()) {
            let context = stake_catalog.for_slot(*slot).ok_or_else(|| {
                invalid(format!(
                    "v1 oracle checkpoint references slot {slot} with unknown epoch stake context"
                ))
            })?;
            if referenced_epoch.is_some_and(|epoch| epoch != context.epoch()) {
                return Err(invalid(
                    "v1 oracle checkpoint spans multiple epoch stake contexts",
                ));
            }
            referenced_epoch = Some(context.epoch());
        }
        let context = if let Some(epoch) = referenced_epoch {
            stake_catalog
                .get(epoch)
                .ok_or_else(|| invalid(format!("missing resolved epoch context {epoch}")))?
        } else {
            stake_catalog.for_slot(saved.floor).ok_or_else(|| {
                invalid(format!(
                    "v1 oracle checkpoint floor {} has unknown epoch stake context",
                    saved.floor
                ))
            })?
        };
        let fingerprint = match legacy_stake_weights {
            Some((stakes, total_stake)) => legacy_stake_fingerprint(stakes, *total_stake),
            None => {
                legacy_stake_fingerprint(context.stakes().as_ref(), context.total_stake().get())
            }
        };
        if saved.stake_fingerprint != fingerprint {
            return Err(invalid(
                "v1 oracle checkpoint stake context does not match catalog",
            ));
        }
        Ok(Self {
            cluster: saved.cluster,
            computed: saved.computed,
            reconciled: saved.reconciled,
            stats: saved.stats,
            floor: saved.floor,
            reconciled_frontier: saved.reconciled_frontier,
            stake_catalog,
        })
    }

    pub fn checkpoint_blob(&self) -> Result<Vec<u8>, CheckpointError> {
        let epoch_fingerprints =
            epoch_fingerprints(&self.stake_catalog, &self.computed, &self.cluster)?;
        bincode::serialize(&OracleCheckpoint {
            version: CHECKPOINT_VERSION,
            cluster: self.cluster.clone(),
            computed: self.computed.clone(),
            reconciled: self.reconciled.clone(),
            stats: self.stats.clone(),
            floor: self.floor,
            reconciled_frontier: self.reconciled_frontier,
            epoch_fingerprints,
        })
        .map_err(CheckpointError::Encode)
    }

    pub fn observe_computed(
        &mut self,
        slot: Slot,
        hash: Hash,
    ) -> Result<Observation, MismatchError> {
        if slot < self.floor {
            return Ok(Observation::Ignored);
        }
        if self.computed.insert(slot, hash).is_none() {
            self.stats.computed += 1;
        }
        let observation = self.try_reconcile(slot);
        self.advance_retention(slot);
        observation
    }

    pub fn observe_attestation(
        &mut self,
        attestation: VoteAttestation,
    ) -> Result<Observation, MismatchError> {
        let VoteAttestation {
            voter,
            slot,
            bank_hash,
        } = attestation;
        if slot < self.floor || self.reconciled.contains(&slot) {
            return Ok(Observation::Ignored);
        }
        let Some(context) = self.stake_catalog.for_slot(slot) else {
            return Ok(Observation::Ignored);
        };
        let stake = context.stakes().get(&voter).copied().unwrap_or(0);
        let threshold = threshold_stake(context.total_stake().get());
        let outcome = self
            .cluster
            .entry(slot)
            .or_default()
            .add(voter, bank_hash, stake, threshold);
        if outcome.new_candidate_hash {
            self.stats.cluster_disagreements += 1;
        }
        if outcome.newly_confirmed {
            self.try_reconcile(slot)
        } else {
            Ok(Observation::Pending)
        }
    }

    fn try_reconcile(&mut self, slot: Slot) -> Result<Observation, MismatchError> {
        if self.reconciled.contains(&slot) {
            return Ok(Observation::Ignored);
        }
        let Some(computed) = self.computed.get(&slot).copied() else {
            return Ok(Observation::Pending);
        };
        let Some(cluster) = self.cluster.get(&slot).and_then(SlotConfirm::confirmed) else {
            return Ok(Observation::Pending);
        };
        self.reconciled.insert(slot);
        self.computed.remove(&slot);
        self.cluster.remove(&slot);
        if computed == cluster {
            self.stats.matched += 1;
            self.reconciled_frontier = self.reconciled_frontier.max(slot);
            Ok(Observation::Matched { slot })
        } else {
            self.stats.mismatched += 1;
            Err(MismatchError {
                slot,
                computed,
                cluster,
            })
        }
    }

    fn advance_retention(&mut self, executed: Slot) {
        let new_floor = executed
            .saturating_sub(RETENTION_SLOTS.saturating_sub(1))
            .max(self.floor);
        if new_floor <= self.floor {
            return;
        }
        self.stats.computed_unreconciled += self
            .computed
            .keys()
            .filter(|slot| **slot < new_floor)
            .count() as u64;
        for (slot, votes) in &self.cluster {
            if *slot < new_floor && votes.confirmed().is_some() && !self.reconciled.contains(slot) {
                self.stats.cluster_only += 1;
            }
        }
        self.cluster.retain(|slot, _| *slot >= new_floor);
        self.computed.retain(|slot, _| *slot >= new_floor);
        self.reconciled.retain(|slot| *slot >= new_floor);
        self.floor = new_floor;
    }

    pub fn stats(&self) -> &OracleStats {
        &self.stats
    }

    pub fn pending(&self) -> usize {
        let computed = self
            .computed
            .keys()
            .filter(|slot| !self.reconciled.contains(slot))
            .count();
        let cluster = self
            .cluster
            .iter()
            .filter(|(slot, votes)| votes.confirmed().is_some() && !self.reconciled.contains(slot))
            .count();
        computed + cluster
    }

    pub fn oldest_unreconciled(&self) -> Option<Slot> {
        self.computed.keys().copied().min()
    }

    pub fn reconciled_frontier(&self) -> Slot {
        self.reconciled_frontier
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_epoch::{EpochStakeContext, EpochStakeRecord};
    use solana_epoch_schedule::EpochSchedule;

    const SLOTS_PER_EPOCH: Slot = 32;

    fn hash(byte: u8) -> Hash {
        Hash::new_from_array([byte; 32])
    }

    fn pubkey(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    fn publish(catalog: &EpochStakeCatalog, epoch: Epoch, stakes: &[(u8, u64)]) {
        catalog
            .publish(
                EpochStakeContext::new(
                    epoch,
                    stakes
                        .iter()
                        .map(|(voter, stake)| EpochStakeRecord {
                            vote_pubkey: pubkey(*voter),
                            stake: *stake,
                            authorized_voter: pubkey(*voter),
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
    }

    fn catalog() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(
            SLOTS_PER_EPOCH,
            SLOTS_PER_EPOCH,
            false,
        ));
        publish(
            &catalog,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        publish(&catalog, 1, &[(20, 20), (21, 20), (22, 20)]);
        catalog
    }

    fn single_catalog() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        publish(
            &catalog,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        catalog
    }

    fn attest(voter: u8, slot: Slot, byte: u8) -> VoteAttestation {
        VoteAttestation {
            voter: pubkey(voter),
            slot,
            bank_hash: hash(byte),
        }
    }

    fn restore_error(result: Result<Oracle, CheckpointError>) -> String {
        match result {
            Ok(_) => panic!("restore unexpectedly succeeded"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn exact_strict_threshold_and_duplicate_voter_behavior() {
        let mut oracle = Oracle::new(0, single_catalog());
        assert_eq!(
            oracle.observe_computed(5, hash(7)),
            Ok(Observation::Pending)
        );
        for voter in 0..5 {
            assert_eq!(
                oracle.observe_attestation(attest(voter, 5, 7)),
                Ok(Observation::Pending)
            );
        }
        assert_eq!(
            oracle.observe_attestation(attest(0, 5, 7)),
            Ok(Observation::Pending)
        );
        assert_eq!(
            oracle.observe_attestation(attest(5, 5, 7)),
            Ok(Observation::Matched { slot: 5 })
        );
        assert_eq!(oracle.stats().matched, 1);
    }

    #[test]
    fn mismatch_is_typed_and_counted_before_return() {
        let mut oracle = Oracle::new(0, single_catalog());
        oracle.observe_computed(5, hash(2)).unwrap();
        for voter in 0..5 {
            oracle.observe_attestation(attest(voter, 5, 1)).unwrap();
        }
        assert_eq!(
            oracle.observe_attestation(attest(5, 5, 1)),
            Err(MismatchError {
                slot: 5,
                computed: hash(2),
                cluster: hash(1),
            })
        );
        assert_eq!(oracle.stats().mismatched, 1);
    }

    #[test]
    fn pending_adjacent_epochs_restore_with_distinct_thresholds() {
        let catalog = catalog();
        let mut oracle = Oracle::new(0, catalog.clone());
        oracle.observe_computed(31, hash(7)).unwrap();
        oracle.observe_computed(32, hash(8)).unwrap();
        for voter in 0..5 {
            oracle.observe_attestation(attest(voter, 31, 7)).unwrap();
        }
        oracle.observe_attestation(attest(20, 32, 8)).unwrap();
        let blob = oracle.checkpoint_blob().unwrap();
        let mut restored = Oracle::restore(&blob, 32, catalog, None).unwrap();
        assert_eq!(
            restored.observe_attestation(attest(5, 31, 7)),
            Ok(Observation::Matched { slot: 31 })
        );
        assert_eq!(
            restored.observe_attestation(attest(21, 32, 8)),
            Ok(Observation::Matched { slot: 32 })
        );
    }

    #[test]
    fn retention_ageout_is_explicit() {
        let mut oracle = Oracle::new(0, single_catalog());
        oracle.observe_computed(1, hash(1)).unwrap();
        oracle
            .observe_computed(RETENTION_SLOTS + 1, hash(2))
            .unwrap();
        assert_eq!(oracle.stats().computed_unreconciled, 1);
        assert_eq!(oracle.oldest_unreconciled(), Some(RETENTION_SLOTS + 1));
    }

    #[test]
    fn retroactive_mismatch_still_advances_retention_and_counts_predecessor_ageout() {
        let mut oracle = Oracle::new(0, single_catalog());
        oracle.observe_computed(1, hash(1)).unwrap();
        for voter in 0..6 {
            oracle.observe_attestation(attest(voter, 2, 2)).unwrap();
            oracle
                .observe_attestation(attest(voter, RETENTION_SLOTS + 3, 3))
                .unwrap();
        }

        assert_eq!(
            oracle.observe_computed(RETENTION_SLOTS + 3, hash(4)),
            Err(MismatchError {
                slot: RETENTION_SLOTS + 3,
                computed: hash(4),
                cluster: hash(3),
            })
        );
        assert_eq!(oracle.stats().computed_unreconciled, 1);
        assert_eq!(oracle.stats().cluster_only, 1);
        assert_eq!(oracle.stats().mismatched, 1);
        assert_eq!(oracle.pending(), 0);
    }

    #[test]
    fn checkpoint_is_canonical_and_predecessor_compatible() {
        let mut forward = Oracle::new(0, catalog());
        let mut reverse = Oracle::new(0, catalog());
        for slot in [5, 6] {
            forward.observe_computed(slot, hash(slot as u8)).unwrap();
        }
        for slot in [6, 5] {
            reverse.observe_computed(slot, hash(slot as u8)).unwrap();
        }
        for voter in [0, 1] {
            forward.observe_attestation(attest(voter, 5, 5)).unwrap();
        }
        for voter in [1, 0] {
            reverse.observe_attestation(attest(voter, 5, 5)).unwrap();
        }
        let bytes = forward.checkpoint_blob().unwrap();
        const PREDECESSOR_V2_HEX: &str = "02000000010000000000000005000000000000000100000000000000050505050505050505050505050505050505050505050505050505050505050502000000000000000000000000000000000000000000000000000000000000000000000000000000010101010101010101010101010101010101010101010101010101010101010114000000000000000002000000000000000500000000000000050505050505050505050505050505050505050505050505050505050505050506000000000000000606060606060606060606060606060606060606060606060606060606060606000000000000000002000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000006754408a8d7167b4e4d8c6d669c5b5eb492bcb7e50f700aa854a31a3383cae0b";
        let encoded_hex = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(encoded_hex, PREDECESSOR_V2_HEX);
        assert_eq!(bytes, reverse.checkpoint_blob().unwrap());

        // The predecessor's v2 schema had these exact fields and tally layout.
        // Re-encoding through that shape must not change a byte.
        let predecessor: OracleCheckpoint = bincode::deserialize(&bytes).unwrap();
        assert_eq!(bincode::serialize(&predecessor).unwrap(), bytes);
        assert_eq!(
            Oracle::restore(&bytes, 6, catalog(), None)
                .unwrap()
                .pending(),
            2
        );
    }

    #[test]
    fn checkpoint_encoding_reports_missing_epoch_instead_of_panicking() {
        let empty = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        let mut oracle = Oracle::new(0, empty);
        oracle.observe_computed(1, hash(1)).unwrap();
        assert!(matches!(
            oracle.checkpoint_blob(),
            Err(CheckpointError::Invalid(message)) if message.contains("unknown epoch")
        ));
    }

    #[test]
    fn restores_legacy_v1_with_zero_stake_fingerprint_input() {
        let catalog = catalog();
        let context = catalog.get(0).unwrap();
        let mut legacy = context.stakes().as_ref().clone();
        legacy.insert(pubkey(200), 0);
        let total = context.total_stake().get();
        let blob = bincode::serialize(&OracleCheckpointV1 {
            version: LEGACY_CHECKPOINT_VERSION,
            cluster: BTreeMap::new(),
            computed: BTreeMap::from([(5, hash(7))]),
            reconciled: BTreeSet::new(),
            stats: OracleStats {
                computed: 1,
                ..OracleStats::default()
            },
            floor: 0,
            reconciled_frontier: 0,
            stake_fingerprint: legacy_stake_fingerprint(&legacy, total),
        })
        .unwrap();
        assert!(Oracle::restore(&blob, 5, catalog.clone(), None).is_err());
        assert!(Oracle::restore(&blob, 5, catalog, Some(&(legacy, total))).is_ok());
    }

    #[test]
    fn split_minority_votes_never_confirm() {
        let mut oracle = Oracle::new(0, single_catalog());
        oracle.observe_computed(5, hash(2)).unwrap();
        for voter in 0..4 {
            oracle.observe_attestation(attest(voter, 5, 1)).unwrap();
        }
        for voter in 4..9 {
            oracle.observe_attestation(attest(voter, 5, 9)).unwrap();
        }
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
        assert!(oracle.stats().cluster_disagreements >= 1);
    }

    #[test]
    fn confirmed_without_computed_counts_cluster_only_at_ageout() {
        let mut oracle = Oracle::new(0, single_catalog());
        for voter in 0..6 {
            oracle.observe_attestation(attest(voter, 3, 1)).unwrap();
        }
        oracle
            .observe_computed(RETENTION_SLOTS + 3, hash(3))
            .unwrap();
        assert_eq!(oracle.stats().cluster_only, 1);
    }

    #[test]
    fn pending_state_survives_checkpoint_round_trip() {
        let catalog = single_catalog();
        let mut oracle = Oracle::new(0, catalog.clone());
        oracle.observe_computed(5, hash(7)).unwrap();
        for voter in 0..5 {
            oracle.observe_attestation(attest(voter, 5, 7)).unwrap();
        }
        let blob = oracle.checkpoint_blob().unwrap();
        let mut restored = Oracle::restore(&blob, 5, catalog, None).unwrap();
        assert_eq!(restored.stats().computed, 1);
        assert_eq!(restored.oldest_unreconciled(), Some(5));
        assert_eq!(
            restored.observe_attestation(attest(5, 5, 7)),
            Ok(Observation::Matched { slot: 5 })
        );
    }

    #[test]
    fn checkpoint_refuses_changed_referenced_epoch_fingerprint() {
        let mut oracle = Oracle::new(0, catalog());
        oracle.observe_computed(31, hash(7)).unwrap();
        oracle.observe_computed(32, hash(8)).unwrap();
        let blob = oracle.checkpoint_blob().unwrap();

        let changed = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        publish(
            &changed,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        publish(&changed, 1, &[(20, 21), (21, 19), (22, 20)]);
        assert!(
            restore_error(Oracle::restore(&blob, 32, changed, None))
                .contains("epoch stake contexts")
        );
    }

    #[test]
    fn unknown_epoch_votes_are_ignored_and_restore_is_rejected() {
        let mut complete = Oracle::new(0, catalog());
        complete.observe_computed(32, hash(8)).unwrap();
        let blob = complete.checkpoint_blob().unwrap();

        let incomplete = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        publish(
            &incomplete,
            0,
            &(0..10).map(|voter| (voter, 10)).collect::<Vec<_>>(),
        );
        let mut unknown = Oracle::new(0, incomplete.clone());
        assert_eq!(
            unknown.observe_attestation(attest(20, 32, 8)),
            Ok(Observation::Ignored)
        );
        assert!(
            restore_error(Oracle::restore(&blob, 32, incomplete, None))
                .contains("unknown epoch stake context")
        );
    }

    #[test]
    fn v1_checkpoint_cannot_span_epoch_contexts() {
        let catalog = catalog();
        let context = catalog.get(0).unwrap();
        let blob = bincode::serialize(&OracleCheckpointV1 {
            version: LEGACY_CHECKPOINT_VERSION,
            cluster: BTreeMap::new(),
            computed: BTreeMap::from([(31, hash(7)), (32, hash(8))]),
            reconciled: BTreeSet::new(),
            stats: OracleStats::default(),
            floor: 0,
            reconciled_frontier: 0,
            stake_fingerprint: legacy_stake_fingerprint(
                context.stakes().as_ref(),
                context.total_stake().get(),
            ),
        })
        .unwrap();
        assert!(
            restore_error(Oracle::restore(&blob, 32, catalog, None))
                .contains("multiple epoch stake contexts")
        );
    }

    #[test]
    fn below_floor_is_ignored() {
        let mut oracle = Oracle::new(100, single_catalog());
        assert_eq!(
            oracle.observe_computed(50, hash(1)),
            Ok(Observation::Ignored)
        );
        assert_eq!(
            oracle.observe_attestation(attest(0, 50, 1)),
            Ok(Observation::Ignored)
        );
        assert_eq!(oracle.pending(), 0);
    }
}
