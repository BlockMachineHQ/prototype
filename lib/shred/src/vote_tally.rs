//! Per-slot distinct-voter stake tally — agave's `VoteStakeTracker`
//! (`core/src/consensus/vote_stake_tracker.rs`) reduced to one slot. Shared by
//! the replay-fidelity oracle (`bm_replay::oracle`) and vote-driven fork choice
//! (`bm_shred::fork_choice`). The shared cutoff calculation lives in `bm_epoch`.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// Distinct-voter stake tally for one candidate hash: a voter counts once, and
/// its delegated stake adds to the running total only on first sight.
#[derive(Clone, Default, Serialize, Deserialize)]
struct HashTally {
    voted: HashSet<Pubkey>,
    stake: u64,
}

/// All candidate hashes attested for one slot, plus the hash that first crossed
/// `bm_epoch::threshold_stake` (set once — the cluster's confirmed hash for the
/// slot).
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
    /// `threshold` is the precomputed [`bm_epoch::threshold_stake`]. agave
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
