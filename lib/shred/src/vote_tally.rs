//! Per-slot distinct-voter stake tally — agave's `VoteStakeTracker`
//! (`core/src/consensus/vote_stake_tracker.rs`) reduced to one slot. Shared by
//! the replay-fidelity oracle (`bm_replay::oracle`) and vote-driven fork choice
//! (`bm_shred::fork_choice`) so the 52% duplicate-confirmation logic is defined
//! in exactly one place, byte-identical for both.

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

/// `(total_active_stake * DUPLICATE_THRESHOLD) as u64`, the precomputed
/// confirmation cutoff. A `(slot, hash)` confirms when its tallied distinct-voter
/// stake is strictly greater than this.
pub fn threshold_stake(total_stake: u64) -> u64 {
    (total_stake as f64 * DUPLICATE_THRESHOLD) as u64
}

/// Distinct-voter stake tally for one candidate hash: a voter counts once, and
/// its delegated stake adds to the running total only on first sight.
#[derive(Clone, Default, Serialize, Deserialize)]
struct HashTally {
    voted: HashSet<Pubkey>,
    stake: u64,
}

/// All candidate hashes attested for one slot, plus the hash that first crossed
/// `threshold_stake` (set once — the cluster's confirmed hash for the slot).
/// Monotone: stake only accumulates, and `confirmed` latches. Because the
/// threshold is a strict majority, at most one hash per slot can ever confirm.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct SlotConfirm {
    tallies: HashMap<Hash, HashTally>,
    confirmed: Option<Hash>,
}

/// What a single [`SlotConfirm::add`] changed, so callers can keep their own
/// stats (the oracle counts hash disagreements; both react to confirmation).
#[derive(Debug, Clone, Copy, Default)]
pub struct VoteOutcome {
    /// The vote was new — this voter had not previously attested this hash.
    pub counted: bool,
    /// This vote newly pushed the `(slot, hash)` across the threshold.
    pub newly_confirmed: bool,
    /// The slot now holds votes for more than one distinct hash.
    pub new_candidate_hash: bool,
}

impl SlotConfirm {
    /// The duplicate-confirmed hash for this slot, once one crosses the threshold.
    pub fn confirmed(&self) -> Option<Hash> {
        self.confirmed
    }

    /// Fold one `(voter, hash)` vote weighted by `stake` into the tally;
    /// `threshold` is the precomputed [`threshold_stake`]. agave
    /// `VoteStakeTracker::add_vote_pubkey`: count once, cross strictly-greater.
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
