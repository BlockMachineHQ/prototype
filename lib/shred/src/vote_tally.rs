//! Per-slot distinct-voter stake tally — agave's `VoteStakeTracker`
//! (`runtime/src/consensus/vote_stake_tracker.rs`) reduced to one slot, plus
//! the `SlotVoteTracker::add_optimistic_vote` admission kernel
//! (`core/src/cluster_info_vote_listener.rs`). Shared by the replay-fidelity
//! oracle (`bm_replay::oracle`), the cluster commitment tracker
//! (`bm_replay::commitment`), and duplicate-version adjudication, so the
//! exact-hash 52% duplicate-confirmation cutoff is defined in exactly one
//! place. (The former subtree-weight 52% replay latch was removed with the
//! S7 cutover; this tally was never that latch.)

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// agave `consensus::SWITCH_FORK_THRESHOLD`.
const SWITCH_FORK_THRESHOLD: f64 = 0.38;
/// agave `replay_stage::DUPLICATE_LIVENESS_THRESHOLD`.
const DUPLICATE_LIVENESS_THRESHOLD: f64 = 0.1;
/// agave `replay_stage::DUPLICATE_THRESHOLD` (= 0.52), defined from the two
/// constants above exactly as agave does (`core/src/replay_stage.rs`). Agave
/// asserts this exceeds 0.5; conflicting crossings still require fail-closed
/// handling when voters attest multiple hashes.
pub const DUPLICATE_THRESHOLD: f64 = 1.0 - SWITCH_FORK_THRESHOLD - DUPLICATE_LIVENESS_THRESHOLD;
/// agave `runtime::commitment::VOTE_THRESHOLD_SIZE` (`2f64 / 3f64`), used by
/// `core/src/cluster_info_vote_listener.rs::THRESHOLDS_TO_CHECK`.
pub const SUPERMAJORITY_THRESHOLD: f64 = 2.0 / 3.0;
/// agave `MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT`
/// (`core/src/cluster_info_vote_listener.rs`): a voter may attest at most
/// this many distinct hashes per slot. Any further hash from that voter is
/// dropped ENTIRELY before the per-hash tracker is consulted — no tally
/// insert, no crossing, no latch change, no budget consumption
/// (`SlotVoteTracker::add_optimistic_vote`).
pub const MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT: u8 = 2;

/// `(total_active_stake * DUPLICATE_THRESHOLD) as u64`, the precomputed
/// duplicate-confirmation cutoff. A `(slot, hash)` duplicate-confirms when its
/// tallied distinct-voter stake is strictly greater than this.
pub fn threshold_stake(total_stake: u64) -> u64 {
    (total_stake as f64 * DUPLICATE_THRESHOLD) as u64
}

/// `(total_active_stake * SUPERMAJORITY_THRESHOLD) as u64` — agave
/// computes this cutoff inline in `VoteStakeTracker::add_vote_pubkey`. The truncated
/// crossing test is `old_stake <= floor(total * 2/3) < new_stake`
/// (`vote_stake_tracker.rs`): a `(slot, hash)` optimistically confirms only
/// when its tallied stake is strictly greater than this cutoff.
pub fn supermajority_stake(total_stake: u64) -> u64 {
    (total_stake as f64 * SUPERMAJORITY_THRESHOLD) as u64
}

/// Distinct-voter stake tally for one candidate hash: a voter counts once, and
/// its delegated stake adds to the running total only on first sight.
#[derive(Clone, Default, Serialize, Deserialize)]
struct HashTally {
    voted: HashSet<Pubkey>,
    stake: u64,
}

/// All candidate hashes attested for one slot, plus the latched crossings: the
/// hash that first crossed `threshold_stake` (52% duplicate confirmation) and
/// the hash that first crossed `supermajority_stake` (>2/3, optimistic
/// confirmation — agave checks both from the same per-`VoteStakeTracker`
/// tally). Monotone: stake only accumulates, and both crossings latch. Strict
/// majorities (52% and 2/3+) mean at most one hash per slot can cross either.
#[derive(Clone, Default, Serialize)]
pub struct SlotConfirm {
    tallies: HashMap<Hash, HashTally>,
    /// Distinct admitted hashes per voter this slot — agave
    /// `SlotVoteTracker::num_optimistic_vote_hashes`. Derived from the persisted
    /// per-hash voter sets on deserialize, preserving both admission history
    /// and the existing bincode checkpoint layout.
    #[serde(skip)]
    hashes_per_voter: HashMap<Pubkey, u8>,
    confirmed: Option<Hash>,
    optimistically_confirmed: Option<Hash>,
}

impl<'de> Deserialize<'de> for SlotConfirm {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Keep the serialized field order/layout used by oracle checkpoints.
        #[derive(Deserialize)]
        struct Saved {
            tallies: HashMap<Hash, HashTally>,
            confirmed: Option<Hash>,
            optimistically_confirmed: Option<Hash>,
        }
        let saved = Saved::deserialize(deserializer)?;
        let mut hashes_per_voter = HashMap::<Pubkey, u8>::new();
        for tally in saved.tallies.values() {
            for &voter in &tally.voted {
                let count = hashes_per_voter.entry(voter).or_default();
                if *count >= MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT {
                    // Old faulty restores could admit more than two hashes.
                    // HashMap order cannot recover which evidence came first.
                    return Err(serde::de::Error::custom(
                        "slot vote tally exceeds two distinct hashes per voter",
                    ));
                }
                *count += 1;
            }
        }
        Ok(Self {
            tallies: saved.tallies,
            hashes_per_voter,
            confirmed: saved.confirmed,
            optimistically_confirmed: saved.optimistically_confirmed,
        })
    }
}

/// What a single [`SlotConfirm::add`] changed, so callers can keep their own
/// stats (the oracle counts hash disagreements; the commitment tracker reacts
/// to the >2/3 crossing).
#[derive(Debug, Clone, Copy, Default)]
pub struct VoteOutcome {
    /// The vote was new — this voter had not previously attested this hash.
    pub counted: bool,
    /// The vote was dropped by the voter's two-distinct-hash budget
    /// ([`MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT`]) before any tally access
    /// (agave `cluster_info_vote_listener.rs:105-108`): `counted` is false
    /// and nothing — tally, latch, budget — changed.
    pub hash_capped: bool,
    /// This vote newly pushed the `(slot, hash)` across the 52% threshold
    /// (the slot-level latch: the first hash to cross).
    pub newly_confirmed: bool,
    /// This vote newly pushed the `(slot, hash)` across the >2/3 threshold
    /// (optimistic confirmation, slot-level latch). Because 2/3 > 1/2, this
    /// can only fire for the hash that already duplicate-confirmed (or in the
    /// same vote).
    pub newly_supermajority_confirmed: bool,
    /// The slot now holds votes for more than one distinct hash. False for a
    /// capped drop: the hash was never admitted into the tallies.
    pub new_candidate_hash: bool,
    /// THIS hash's tally newly crossed the 52% cutoff — the pinned per-hash
    /// `VoteStakeTracker` one-shot crossing `old_stake <= threshold &&
    /// threshold < new_stake`
    /// (`runtime/src/consensus/vote_stake_tracker.rs:30-31`), independent of
    /// the slot-level `confirmed` latch: a SECOND distinct hash crossing 52%
    /// after the latch still reports `Some(hash)` here (the
    /// conflicting-crossing signal downstream consumers fatal on).
    pub newly_duplicate_crossed: Option<Hash>,
    /// Same per-hash one-shot crossing for the >2/3 cutoff, independent of
    /// the slot-level `optimistically_confirmed` latch.
    pub newly_optimistic_crossed: Option<Hash>,
}

/// Read-only diagnostic projection; not part of the checkpoint wire layout.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct VoteTallySummary {
    pub highest_hash: Option<Hash>,
    pub highest_stake: u64,
    /// Distinct vote accounts for the highest-stake candidate (including zero stake).
    pub highest_distinct_voters: usize,
    /// Distinct admitted vote accounts across all candidates, not a sum per hash.
    pub distinct_voters: usize,
    pub hash_count: usize,
}

impl SlotConfirm {
    /// Inspect existing fields without rebuilding voter sets or changing admission.
    /// Equal-stake candidates choose the smallest hash for reproducible diagnostics.
    pub fn diagnostic_summary(&self) -> VoteTallySummary {
        let highest = self.tallies.iter().max_by(|(a_hash, a), (b_hash, b)| {
            a.stake.cmp(&b.stake).then_with(|| b_hash.cmp(a_hash))
        });
        VoteTallySummary {
            highest_hash: highest.map(|(hash, _)| *hash),
            highest_stake: highest.map_or(0, |(_, tally)| tally.stake),
            highest_distinct_voters: highest.map_or(0, |(_, tally)| tally.voted.len()),
            distinct_voters: self.hashes_per_voter.len(),
            hash_count: self.tallies.len(),
        }
    }

    /// The duplicate-confirmed (52%) hash for this slot, once one crosses.
    pub fn confirmed(&self) -> Option<Hash> {
        self.confirmed
    }

    /// The optimistically-confirmed (>2/3) hash for this slot, once one
    /// crosses. Agave's `confirmed` commitment.
    pub fn optimistically_confirmed(&self) -> Option<Hash> {
        self.optimistically_confirmed
    }

    /// Fold one `(voter, hash)` vote weighted by `stake` into the tally.
    /// `duplicate_threshold`/`supermajority_threshold` are the precomputed
    /// [`threshold_stake`]/[`supermajority_stake`] cutoffs. agave
    /// `SlotVoteTracker::add_optimistic_vote` over per-hash
    /// `VoteStakeTracker::add_vote_pubkey`: a voter's third-or-later distinct
    /// hash is dropped entirely; an admitted first `(voter, hash)` sighting
    /// consumes one unit of the voter's two-hash budget (re-votes are free,
    /// zero-stake voters pay too); each hash's tally counts a voter once and
    /// crosses `old <= cutoff < new` at most once per cutoff, while the
    /// slot-level 52%/>2/3 latches keep their first-crossing hash.
    pub fn add(
        &mut self,
        voter: Pubkey,
        hash: Hash,
        stake: u64,
        duplicate_threshold: u64,
        supermajority_threshold: u64,
    ) -> VoteOutcome {
        // agave `add_optimistic_vote` :105-108 — the voter's hash budget is
        // checked before the per-hash tracker is touched: over budget, the
        // vote is dropped entirely (no is_new, no crossings, no budget use).
        let num_vote_hashes = self.hashes_per_voter.entry(voter).or_default();
        if *num_vote_hashes >= MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT {
            return VoteOutcome {
                hash_capped: true,
                ..VoteOutcome::default()
            };
        }

        let new_candidate_hash = !self.tallies.is_empty() && !self.tallies.contains_key(&hash);
        let tally = self.tallies.entry(hash).or_default();
        let counted = tally.voted.insert(voter);
        let old_stake = tally.stake;
        let new_stake = if counted {
            tally.stake = old_stake.saturating_add(stake);
            tally.stake
        } else {
            old_stake
        };
        // agave :110-118 — only an admitted first `(voter, hash)` sighting
        // consumes budget. Stake is never consulted: zero-stake voters pay.
        if counted {
            *num_vote_hashes += 1;
        }
        // Pinned per-hash one-shot crossings (`vote_stake_tracker.rs:30-31`):
        // `old_stake <= threshold_stake && threshold_stake < new_stake`.
        let newly_duplicate_crossed =
            (counted && old_stake <= duplicate_threshold && duplicate_threshold < new_stake)
                .then_some(hash);
        let newly_optimistic_crossed = (counted
            && old_stake <= supermajority_threshold
            && supermajority_threshold < new_stake)
            .then_some(hash);
        // Slot-level latches keep the FIRST hash to cross each cutoff; the
        // per-hash events above are what make a second distinct crossing
        // observable.
        let newly_confirmed = self.confirmed.is_none() && newly_duplicate_crossed.is_some();
        if newly_confirmed {
            self.confirmed = Some(hash);
        }
        let newly_supermajority_confirmed =
            self.optimistically_confirmed.is_none() && newly_optimistic_crossed.is_some();
        if newly_supermajority_confirmed {
            self.optimistically_confirmed = Some(hash);
        }
        VoteOutcome {
            counted,
            hash_capped: false,
            newly_confirmed,
            newly_supermajority_confirmed,
            new_candidate_hash,
            newly_duplicate_crossed,
            newly_optimistic_crossed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_summary_counts_admitted_voters_without_mutation() {
        let mut votes = SlotConfirm::default();
        assert_eq!(votes.diagnostic_summary(), VoteTallySummary::default());
        let a = Hash::new_from_array([1; 32]);
        let b = Hash::new_from_array([2; 32]);
        let c = Hash::new_from_array([3; 32]);
        votes.add(pk(1), b, 20, 52, 66);
        votes.add(pk(1), b, 20, 52, 66); // repeat does not add stake/voter
        votes.add(pk(1), a, 20, 52, 66); // same voter, second admitted hash
        assert!(votes.add(pk(1), c, 20, 52, 66).hash_capped);
        votes.add(pk(2), a, 0, 52, 66); // counted voter, no stake
        let before = bincode::serialize(&votes).unwrap();
        assert_eq!(
            votes.diagnostic_summary(),
            VoteTallySummary {
                highest_hash: Some(a),
                highest_stake: 20,
                highest_distinct_voters: 2,
                distinct_voters: 2,
                hash_count: 2,
            }
        );
        assert_eq!(bincode::serialize(&votes).unwrap(), before);
    }

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }

    /// total 100 ⇒ 52% cutoff 52, >2/3 cutoff 66.
    const DUP: u64 = 52;
    const SUP: u64 = 66;

    #[test]
    fn third_distinct_hash_is_dropped_entirely() {
        let mut tally = SlotConfirm::default();
        let voter = pk(1);
        assert!(tally.add(voter, h(0xA1), 10, DUP, SUP).counted);
        assert!(tally.add(voter, h(0xB1), 10, DUP, SUP).counted);
        // A third distinct hash is dropped before the per-hash tally: even
        // cluster-majority stake cannot cross or mutate any state (pin
        // :105-108 drop-entirely semantics).
        let capped = tally.add(voter, h(0xC1), 100, DUP, SUP);
        assert!(capped.hash_capped);
        assert!(!capped.counted);
        assert!(!capped.newly_confirmed);
        assert!(!capped.newly_supermajority_confirmed);
        assert!(!capped.new_candidate_hash);
        assert_eq!(capped.newly_duplicate_crossed, None);
        assert_eq!(capped.newly_optimistic_crossed, None);
        assert_eq!(tally.confirmed(), None);
        assert_eq!(tally.optimistically_confirmed(), None);
        // The budget is per voter: another voter's first hash-C vote is
        // admitted normally.
        let other = tally.add(pk(2), h(0xC1), 30, DUP, SUP);
        assert!(other.counted && !other.hash_capped);
    }

    #[test]
    fn revoting_an_admitted_hash_is_free() {
        let mut tally = SlotConfirm::default();
        let voter = pk(1);
        assert!(tally.add(voter, h(0xA1), 5, DUP, SUP).counted);
        // Re-vote below the cap: no budget, no double count.
        let revote = tally.add(voter, h(0xA1), 5, DUP, SUP);
        assert!(!revote.counted && !revote.hash_capped && !revote.new_candidate_hash);
        // The second distinct hash still fits in the budget...
        assert!(tally.add(voter, h(0xB1), 5, DUP, SUP).counted);
        // ...and only a THIRD distinct hash is capped. A re-vote of an
        // already-admitted hash at cap is also dropped (cap check runs first,
        // pin :105-108), which is observationally identical to the pin's
        // all-false is_new=false result.
        let revote_at_cap = tally.add(voter, h(0xA1), 5, DUP, SUP);
        assert!(!revote_at_cap.counted && revote_at_cap.hash_capped);
    }

    #[test]
    fn zero_stake_voters_consume_hash_budget() {
        let mut tally = SlotConfirm::default();
        let voter = pk(1);
        assert!(tally.add(voter, h(0xA1), 0, DUP, SUP).counted);
        assert!(tally.add(voter, h(0xB1), 0, DUP, SUP).counted);
        assert!(tally.add(voter, h(0xC1), 0, DUP, SUP).hash_capped);
    }

    #[test]
    fn per_hash_crossings_are_one_shot_and_latch_independent() {
        let mut tally = SlotConfirm::default();
        // Hash A crosses 52% once: the slot latch and the per-hash event fire
        // together.
        let a1 = tally.add(pk(1), h(0xA1), 53, DUP, SUP);
        assert_eq!(a1.newly_duplicate_crossed, Some(h(0xA1)));
        assert!(a1.newly_confirmed && !a1.newly_supermajority_confirmed);
        assert_eq!(a1.newly_optimistic_crossed, None);
        // More stake on A never re-fires A's one-shot crossing.
        let a2 = tally.add(pk(2), h(0xA1), 10, DUP, SUP);
        assert_eq!(a2.newly_duplicate_crossed, None);
        assert_eq!(a2.newly_optimistic_crossed, None);
        // A second DISTINCT hash crossing 52% is reported per-hash while the
        // slot-level latch stays with A — the conflicting-crossing signal.
        let b1 = tally.add(pk(3), h(0xB1), 53, DUP, SUP);
        assert_eq!(b1.newly_duplicate_crossed, Some(h(0xB1)));
        assert!(!b1.newly_confirmed);
        assert_eq!(tally.confirmed(), Some(h(0xA1)));
        // The >2/3 per-hash crossing is likewise latch-independent: B reaches
        // 67 > 66 and latches optimistic confirmation...
        let b2 = tally.add(pk(4), h(0xB1), 14, DUP, SUP);
        assert_eq!(b2.newly_optimistic_crossed, Some(h(0xB1)));
        assert!(b2.newly_supermajority_confirmed);
        assert_eq!(tally.optimistically_confirmed(), Some(h(0xB1)));
        // ...and A crossing 2/3 afterwards still reports its per-hash event
        // without moving the latch off B.
        let a3 = tally.add(pk(5), h(0xA1), 14, DUP, SUP);
        assert_eq!(a3.newly_optimistic_crossed, Some(h(0xA1)));
        assert!(!a3.newly_supermajority_confirmed);
        assert_eq!(tally.optimistically_confirmed(), Some(h(0xB1)));
    }

    #[test]
    fn crossing_uses_the_pinned_floor_semantics() {
        // Reaching a cutoff exactly never crosses (`threshold < new_stake`);
        // crossing from `old_stake == threshold` does (`old <= threshold`).
        let mut tally = SlotConfirm::default();
        let at_floor = tally.add(pk(1), h(0xA1), 52, DUP, SUP);
        assert_eq!(at_floor.newly_duplicate_crossed, None);
        assert!(!at_floor.newly_confirmed);
        let one_past = tally.add(pk(2), h(0xA1), 1, DUP, SUP);
        assert_eq!(one_past.newly_duplicate_crossed, Some(h(0xA1)));
        assert!(one_past.newly_confirmed);
        // Same floor for >2/3: 66 exact is silent, 67 crosses.
        let sup_at_floor = tally.add(pk(3), h(0xA1), 13, DUP, SUP);
        assert_eq!(sup_at_floor.newly_optimistic_crossed, None);
        let sup_one_past = tally.add(pk(4), h(0xA1), 1, DUP, SUP);
        assert_eq!(sup_one_past.newly_optimistic_crossed, Some(h(0xA1)));
        assert!(sup_one_past.newly_supermajority_confirmed);
    }

    #[test]
    fn serde_preserves_consumed_hash_allowances() {
        let mut tally = SlotConfirm::default();
        let voter = pk(1);
        tally.add(voter, h(0xA1), 53, DUP, SUP);
        tally.add(voter, h(0xB1), 10, DUP, SUP);
        let bytes = bincode::serialize(&tally).unwrap();
        let mut restored: SlotConfirm = bincode::deserialize(&bytes).unwrap();
        assert_eq!(restored.confirmed(), Some(h(0xA1)));
        assert_eq!(restored.optimistically_confirmed(), None);
        assert!(restored.add(voter, h(0xC1), 1, DUP, SUP).hash_capped);
        assert!(restored.add(voter, h(0xD1), 1, DUP, SUP).hash_capped);
        assert!(restored.add(voter, h(0xE1), 1, DUP, SUP).hash_capped);
    }

    #[test]
    fn serde_restores_partial_stakes_and_zero_stake_allowances() {
        for consumed in 0..=2 {
            for stake in [0, 10] {
                let mut uninterrupted = SlotConfirm::default();
                for hash in 0..consumed {
                    uninterrupted.add(pk(1), h(hash), stake, DUP, SUP);
                }
                let mut restored: SlotConfirm =
                    bincode::deserialize(&bincode::serialize(&uninterrupted).unwrap()).unwrap();
                for hash in [0, 1, 2, 0] {
                    let a = uninterrupted.add(pk(1), h(hash), stake, DUP, SUP);
                    let b = restored.add(pk(1), h(hash), stake, DUP, SUP);
                    assert_eq!((a.counted, a.hash_capped), (b.counted, b.hash_capped));
                    assert_eq!(a.newly_duplicate_crossed, b.newly_duplicate_crossed);
                    assert_eq!(a.newly_optimistic_crossed, b.newly_optimistic_crossed);
                }
            }
        }
        let mut tally = SlotConfirm::default();
        tally.add(pk(1), h(1), 50, DUP, SUP);
        let mut restored: SlotConfirm =
            bincode::deserialize(&bincode::serialize(&tally).unwrap()).unwrap();
        assert_eq!(
            restored
                .add(pk(2), h(1), 10, DUP, SUP)
                .newly_duplicate_crossed,
            Some(h(1))
        );
        let mut restored: SlotConfirm =
            bincode::deserialize(&bincode::serialize(&restored).unwrap()).unwrap();
        assert_eq!(
            restored
                .add(pk(3), h(1), 10, DUP, SUP)
                .newly_optimistic_crossed,
            Some(h(1))
        );
        let restored: SlotConfirm =
            bincode::deserialize(&bincode::serialize(&restored).unwrap()).unwrap();
        assert_eq!(restored.confirmed(), Some(h(1)));
        assert_eq!(restored.optimistically_confirmed(), Some(h(1)));
    }

    #[test]
    fn serde_accepts_existing_wire_layout_and_rejects_over_cap_evidence() {
        // Explicit pre-fix layout, independent of SlotConfirm's serde impl.
        #[derive(Serialize)]
        struct Legacy {
            tallies: HashMap<Hash, HashTally>,
            confirmed: Option<Hash>,
            optimistically_confirmed: Option<Hash>,
        }
        let mut legacy = Legacy {
            tallies: HashMap::from([(
                h(1),
                HashTally {
                    voted: HashSet::from([pk(1)]),
                    stake: 70,
                },
            )]),
            confirmed: Some(h(1)),
            optimistically_confirmed: Some(h(1)),
        };
        let bytes = bincode::serialize(&legacy).unwrap();
        let mut restored: SlotConfirm = bincode::deserialize(&bytes).unwrap();
        assert_eq!(bincode::serialize(&restored).unwrap(), bytes);
        assert_eq!(restored.confirmed(), legacy.confirmed);
        assert_eq!(
            restored.optimistically_confirmed(),
            legacy.optimistically_confirmed
        );
        assert!(restored.add(pk(1), h(2), 70, DUP, SUP).counted);
        assert!(restored.add(pk(1), h(3), 70, DUP, SUP).hash_capped);
        for hash in [h(2), h(3)] {
            legacy.tallies.insert(
                hash,
                HashTally {
                    voted: HashSet::from([pk(1)]),
                    stake: 70,
                },
            );
        }
        let error = bincode::deserialize::<SlotConfirm>(&bincode::serialize(&legacy).unwrap())
            .err()
            .expect("over-cap evidence must fail closed");
        assert!(error.to_string().contains("two distinct hashes per voter"));
    }

    #[test]
    fn budget_allows_exactly_max_vote_hashes_per_pubkey() {
        let mut tally = SlotConfirm::default();
        let voter = pk(1);
        for i in 0..MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT {
            let outcome = tally.add(voter, h(i), 1, DUP, SUP);
            assert!(outcome.counted && !outcome.hash_capped, "hash {i} admitted");
        }
        assert!(
            tally
                .add(voter, h(MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT), 1, DUP, SUP)
                .hash_capped
        );
    }
}
