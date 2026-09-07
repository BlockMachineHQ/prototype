//! Per-slot distinct-voter stake tally — agave's `VoteStakeTracker`
//! (`core/src/consensus/vote_stake_tracker.rs`) reduced to one slot. Shared by
//! the replay-fidelity oracle (`bm_replay::oracle`), the cluster commitment
//! tracker (`bm_replay::commitment`), and duplicate-version adjudication, so
//! the exact-hash 52% duplicate-confirmation cutoff is defined in exactly one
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
/// constants above exactly as agave does (`core/src/replay_stage.rs:115`). A
/// `const_assert!(DUPLICATE_THRESHOLD > 0.5)` in agave guarantees at most one
/// version of a slot — and thus one child of a parent — can ever cross it.
pub const DUPLICATE_THRESHOLD: f64 = 1.0 - SWITCH_FORK_THRESHOLD - DUPLICATE_LIVENESS_THRESHOLD;
/// agave `consensus::SUPERMAJORITY_THRESHOLD` (`2f64 / 3f64`), the
/// optimistic-confirmation denominator (`core/src/cluster_info_vote_listener.rs`).
pub const SUPERMAJORITY_THRESHOLD: f64 = 2.0 / 3.0;

/// `(total_active_stake * DUPLICATE_THRESHOLD) as u64`, the precomputed
/// duplicate-confirmation cutoff. A `(slot, hash)` duplicate-confirms when its
/// tallied distinct-voter stake is strictly greater than this.
pub fn threshold_stake(total_stake: u64) -> u64 {
    (total_stake as f64 * DUPLICATE_THRESHOLD) as u64
}

/// `(total_active_stake * SUPERMAJORITY_THRESHOLD) as u64` — agave
/// `threshold_stake(total_stake, SUPERMAJORITY_THRESHOLD)`. The truncated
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
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct SlotConfirm {
    tallies: HashMap<Hash, HashTally>,
    confirmed: Option<Hash>,
    optimistically_confirmed: Option<Hash>,
}

/// What a single [`SlotConfirm::add`] changed, so callers can keep their own
/// stats (the oracle counts hash disagreements; the commitment tracker reacts
/// to the >2/3 crossing).
#[derive(Debug, Clone, Copy, Default)]
pub struct VoteOutcome {
    /// The vote was new — this voter had not previously attested this hash.
    pub counted: bool,
    /// This vote newly pushed the `(slot, hash)` across the 52% threshold.
    pub newly_confirmed: bool,
    /// This vote newly pushed the `(slot, hash)` across the >2/3 threshold
    /// (optimistic confirmation). Because 2/3 > 1/2, this can only fire for
    /// the hash that already duplicate-confirmed (or in the same vote).
    pub newly_supermajority_confirmed: bool,
    /// The slot now holds votes for more than one distinct hash.
    pub new_candidate_hash: bool,
}

impl SlotConfirm {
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
    /// `VoteStakeTracker::add_vote_pubkey` + `check_votable_thresholds`:
    /// count once, cross strictly-greater, latch once per threshold.
    pub fn add(
        &mut self,
        voter: Pubkey,
        hash: Hash,
        stake: u64,
        duplicate_threshold: u64,
        supermajority_threshold: u64,
    ) -> VoteOutcome {
        let new_candidate_hash = !self.tallies.is_empty() && !self.tallies.contains_key(&hash);
        let tally = self.tallies.entry(hash).or_default();
        let counted = tally.voted.insert(voter);
        if counted {
            tally.stake = tally.stake.saturating_add(stake);
        }
        let newly_confirmed =
            self.confirmed.is_none() && counted && tally.stake > duplicate_threshold;
        if newly_confirmed {
            self.confirmed = Some(hash);
        }
        let newly_supermajority_confirmed = self.optimistically_confirmed.is_none()
            && counted
            && tally.stake > supermajority_threshold;
        if newly_supermajority_confirmed {
            self.optimistically_confirmed = Some(hash);
        }
        VoteOutcome {
            counted,
            newly_confirmed,
            newly_supermajority_confirmed,
            new_candidate_hash,
        }
    }
}
