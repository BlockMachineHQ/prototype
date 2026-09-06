//! Tower processing-selection checks (Phase 3 `processed` selection).
//!
//! Vendored from pinned BlockMachineHQ/agave `3e516432e5d4029c16ee88c59a9bda02e997cb5a`
//! (= upstream `v4.2.1 @ c4b48df`), `core/src/consensus.rs`. Bodies are
//! verbatim unless marked `[bm-parity]`.
//!
//! `[bm-parity]` deviations (all mechanical, none semantic):
//! - Upstream these are methods on `Tower`; here they are free functions
//!   over the vendored `TowerVoteState` (the vote stack) plus explicit
//!   parameters for the two `Tower` config fields the checks read
//!   (`threshold_depth`, `threshold_size`) and the stray-last-vote flag
//!   (`Tower::is_stray_last_vote`). Bank/storage-coupled Tower state does
//!   not exist in bm (the observer profile keeps a session-local shadow
//!   Tower by design).
//! - `VOTE_THRESHOLD_SIZE` is re-declared from
//!   `solana-runtime/src/commitment.rs:9` (the value upstream constructs
//!   every `Tower` with); solana-runtime is deliberately not a dependency.
//! - Upstream `trace!` logging (solana-log-logger) is dropped to the plain
//!   `log` crate macro already used by this workspace.
//!
//! Cut sites documented in `lib/parity/DEPENDENCIES.md`: `Tower` itself
//! (persistence, `new_from_bankforks`, `record_bank_vote(&Bank)`,
//! `refresh_last_vote_timestamp`, TowerStorage save/restore,
//! `reconcile_blockstore_roots_with_external_source`), and the
//! propagation precondition (Phase 0 proved it vacuous for the zero-stake
//! observer profile). The switch-proof ASSEMBLY is RE-HOMED here
//! (2026-09-04) as [`make_switch_threshold_decision`] +
//! [`SwitchForkDecision`]: upstream
//! `Tower::make_check_switch_threshold_decision`
//! (`core/src/consensus.rs:959-1276`) over the vendored HSF and the
//! vendored `LatestValidatorVotesForFrozenBanks`, with the bank-coupled
//! progress-map lockout-interval loop approximated by the replayed
//! latest-frozen-vote map (every deviation recorded in the function
//! header). Upstream's `check_switch_threshold` wrapper (trace logging +
//! `last_switch_threshold_check` bookkeeping) is not re-homed: it only
//! gates log volume.

use std::collections::{HashMap, HashSet};

use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

use crate::stake_table::VersionedEpochStakes;
use crate::vendored::heaviest_subtree_fork_choice::{HeaviestSubtreeForkChoice, SlotHashKey};
use crate::vendored::tower_vote_state::TowerVoteState;
use solana_vote_program::vote_state::Lockout;

/// `core/src/consensus.rs:156`
const VOTE_THRESHOLD_DEPTH_SHALLOW: usize = 4;
/// `core/src/consensus.rs:157`
pub const VOTE_THRESHOLD_DEPTH: usize = 8;
/// `core/src/consensus.rs:158`
pub const SWITCH_FORK_THRESHOLD: f64 = 0.38;
/// `solana-runtime/src/commitment.rs:9` (`2f64 / 3f64` there) — the value
/// upstream `Tower::new` seeds `threshold_size` with.
pub const VOTE_THRESHOLD_SIZE: f64 = 2f64 / 3f64;

pub type Stake = u64;
pub type VotedStakes = HashMap<Slot, Stake, ahash::RandomState>;

/// `core/src/consensus.rs:52-63`
#[derive(PartialEq, Eq, Clone, Copy, Debug, Default)]
pub enum ThresholdDecision {
    #[default]
    PassedThreshold,
    FailedThreshold(/* vote depth */ u64, /* Observed stake */ u64),
}

impl ThresholdDecision {
    pub fn passed(&self) -> bool {
        matches!(self, Self::PassedThreshold)
    }
}

/// A slot is recent if it's newer than the last vote. If we haven't voted
/// yet but have a root (hard forks situation) then compare it to the root.
///
/// `core/src/consensus.rs:804-814` (`Tower::is_recent`).
pub fn is_recent(vote_state: &TowerVoteState, slot: Slot) -> bool {
    if let Some(last_voted_slot) = vote_state.last_voted_slot() {
        if slot <= last_voted_slot {
            return false;
        }
    } else if let Some(root) = vote_state.root_slot {
        if slot <= root {
            return false;
        }
    }
    true
}

/// `core/src/consensus.rs:816-823` (`Tower::has_voted`).
pub fn has_voted(vote_state: &TowerVoteState, slot: Slot) -> bool {
    for vote in &vote_state.votes {
        if slot == vote.slot() {
            return true;
        }
    }
    false
}

/// `core/src/consensus.rs:825-855` (`Tower::is_locked_out`).
pub fn is_locked_out(vote_state: &TowerVoteState, slot: Slot, ancestors: &HashSet<Slot>) -> bool {
    if !is_recent(vote_state, slot) {
        return true;
    }

    // Check if a slot is locked out by simulating adding a vote for that
    // slot to the current lockouts to pop any expired votes. If any of the
    // remaining voted slots are on a different fork from the checked slot,
    // it's still locked out.
    let mut vote_state = vote_state.clone();
    vote_state.process_next_vote_slot(slot);
    for vote in &vote_state.votes {
        if slot != vote.slot() && !ancestors.contains(&vote.slot()) {
            return true;
        }
    }

    if let Some(root_slot) = vote_state.root_slot {
        if slot != root_slot {
            // This case should never happen because bank forks purges all
            // non-descendants of the root every time root is set
            assert!(
                ancestors.contains(&root_slot),
                "ancestors: {ancestors:?}, slot: {slot} root: {root_slot}"
            );
        }
    }

    false
}

/// `core/src/consensus.rs:1316-1328`
/// (`Tower::optimistically_bypass_vote_stake_threshold_check`).
fn optimistically_bypass_vote_stake_threshold_check<'a>(
    tower_before_applying_vote: impl Iterator<Item = &'a Lockout>,
    threshold_vote: &Lockout,
) -> bool {
    for old_vote in tower_before_applying_vote {
        if old_vote.slot() == threshold_vote.slot()
            && old_vote.confirmation_count() == threshold_vote.confirmation_count()
        {
            return true;
        }
    }
    false
}

/// Checks a single vote threshold for `slot`.
///
/// `core/src/consensus.rs:1330-1367` (`Tower::check_vote_stake_threshold`).
fn check_vote_stake_threshold<'a>(
    threshold_vote: Option<&Lockout>,
    tower_before_applying_vote: impl Iterator<Item = &'a Lockout>,
    threshold_depth: usize,
    threshold_size: f64,
    slot: Slot,
    voted_stakes: &VotedStakes,
    total_stake: u64,
) -> ThresholdDecision {
    let _ = slot;
    let Some(threshold_vote) = threshold_vote else {
        // Tower isn't that deep.
        return ThresholdDecision::PassedThreshold;
    };
    let Some(fork_stake) = voted_stakes.get(&threshold_vote.slot()) else {
        // We haven't seen any votes on this fork yet, so no stake
        return ThresholdDecision::FailedThreshold(threshold_depth as u64, 0);
    };

    let lockout = *fork_stake as f64 / total_stake as f64;
    if optimistically_bypass_vote_stake_threshold_check(
        tower_before_applying_vote,
        threshold_vote,
    ) || lockout > threshold_size
    {
        return ThresholdDecision::PassedThreshold;
    }
    ThresholdDecision::FailedThreshold(threshold_depth as u64, *fork_stake)
}

/// Performs vote threshold checks for `slot`.
///
/// `core/src/consensus.rs:1369-1409` (`Tower::check_vote_stake_thresholds`).
/// `[bm-parity]`: `threshold_depth`/`threshold_size` are explicit params
/// (upstream reads `Tower`'s fields; callers pass
/// [`VOTE_THRESHOLD_DEPTH`]/[`VOTE_THRESHOLD_SIZE`] for the default Tower).
pub fn check_vote_stake_thresholds(
    vote_state: &TowerVoteState,
    slot: Slot,
    voted_stakes: &VotedStakes,
    total_stake: Stake,
    threshold_depth: usize,
    threshold_size: f64,
) -> Vec<ThresholdDecision> {
    let mut threshold_decisions = vec![];
    // Generate the vote state assuming this vote is included.
    let mut simulated_vote_state = vote_state.clone();
    simulated_vote_state.process_next_vote_slot(slot);

    // Assemble all the vote thresholds and depths to check.
    let vote_thresholds_and_depths = vec![
        // The following two checks are log only and are currently being used for experimentation
        // purposes. We wish to impose a shallow threshold check to prevent the frequent 8 deep
        // lockouts seen multiple times a day. We check both the 4th and 5th deep here to collect
        // metrics to determine the right depth and threshold percentage to set in the future.
        (VOTE_THRESHOLD_DEPTH_SHALLOW, SWITCH_FORK_THRESHOLD),
        (VOTE_THRESHOLD_DEPTH_SHALLOW + 1, SWITCH_FORK_THRESHOLD),
        (threshold_depth, threshold_size),
    ];

    // Check one by one and add any failures to be returned
    for (threshold_depth, threshold_size) in vote_thresholds_and_depths {
        if let ThresholdDecision::FailedThreshold(vote_depth, stake) =
            check_vote_stake_threshold(
                simulated_vote_state.nth_recent_lockout(threshold_depth),
                vote_state.votes.iter(),
                threshold_depth,
                threshold_size,
                slot,
                voted_stakes,
                total_stake,
            )
        {
            threshold_decisions.push(ThresholdDecision::FailedThreshold(vote_depth, stake));
        }
    }
    threshold_decisions
}

/// The switch-threshold kernel: whether the accumulated locked-out stake
/// fraction exceeds the switch threshold. `core/src/consensus.rs:1212`
/// (embedded in the switch-proof accumulation loop).
pub fn switch_threshold_exceeded(locked_out_stake: Stake, total_stake: Stake) -> bool {
    (locked_out_stake as f64 / total_stake as f64) > SWITCH_FORK_THRESHOLD
}

/// `core/src/consensus.rs:66-74` (`SwitchForkDecision`).
#[derive(PartialEq, Eq, Clone, Debug)]
pub enum SwitchForkDecision {
    SwitchProof(Hash),
    SameFork,
    FailedSwitchThreshold(
        /* Switch proof stake */ u64,
        /* Total stake */ u64,
    ),
    FailedSwitchDuplicateRollback(Slot),
}

/// `core/src/consensus.rs:146-153` (`SwitchForkDecision::can_vote`).
impl SwitchForkDecision {
    pub fn can_vote(&self) -> bool {
        match self {
            SwitchForkDecision::FailedSwitchThreshold(_, _) => false,
            SwitchForkDecision::FailedSwitchDuplicateRollback(_) => false,
            SwitchForkDecision::SameFork => true,
            SwitchForkDecision::SwitchProof(_) => true,
        }
    }
}

/// Inputs to [`make_switch_threshold_decision`] that upstream reads off
/// `Tower`, the bank's epoch, and `LatestValidatorVotesForFrozenBanks`.
pub struct SwitchThresholdInputs<'a> {
    /// `Tower::last_voted_slot_hash()` — hash-exact so a duplicate-slot
    /// sibling never masquerades as the voted branch.
    pub last_voted: Option<SlotHashKey>,
    /// The switch candidate's epoch total stake.
    pub total_stake: u64,
    /// The switch candidate's epoch vote accounts
    /// (`epoch_vote_accounts` upstream: voter → stake).
    pub epoch_stakes: &'a VersionedEpochStakes,
    /// `LatestValidatorVotesForFrozenBanks::max_gossip_frozen_votes()`.
    pub gossip_frozen_votes: &'a HashMap<Pubkey, (Slot, Vec<Hash>)>,
    /// `LatestValidatorVotesForFrozenBanks::max_replay_frozen_votes()`
    /// ([bm-parity] the replayed-vote approximation of upstream's
    /// per-bank lockout-interval evidence — see the function header).
    pub replay_frozen_votes: &'a HashMap<Pubkey, (Slot, Vec<Hash>)>,
}

/// Slot-keyed ancestry entry for one attested `(slot, hash)` version the
/// tree holds: the slot set of the key's ancestor walk. Voters whose
/// attested version is not in the tree answer `None` and the validity
/// predicate skips them conservatively (upstream's gossip-loop
/// `.unwrap_or(false)` for slots missing from BankForks).
fn slot_ancestor_slots(
    hsf: &HeaviestSubtreeForkChoice,
    slot: Slot,
    hashes: &[Hash],
) -> Option<HashSet<Slot>> {
    for hash in hashes {
        if hsf.contains_block(&(slot, *hash)) {
            return Some(hsf.ancestors((slot, *hash)).iter().map(|key| key.0).collect());
        }
    }
    None
}

/// The switch-threshold decision for switching from the last voted bank to
/// `switch_key` (the HSF best-overall). Re-homed from
/// `Tower::make_check_switch_threshold_decision`
/// (`core/src/consensus.rs:959-1276`) with these recorded deviations:
///
/// - `[bm-parity]` Upstream reads the switch bank's hash from the progress
///   map; here `switch_key` IS the frozen HSF key (same value by
///   construction — only frozen banks join the tree).
/// - `[bm-parity]` Upstream's FIRST accumulation loop counts per-bank
///   `LockoutInterval` evidence from the progress map (built during bank
///   replay); bm does not track lockout intervals. The replayed
///   latest-frozen-vote map approximates that evidence with the exact
///   validity predicate upstream applies to gossip votes in its second
///   loop (`is_valid_switching_proof_vote`). A validator whose latest
///   replayed vote is a valid switching vote is locked out on the other
///   fork in the same evidence space; the approximation is conservative in
///   the observer's liveness direction and loudly counted by the caller.
/// - `[bm-parity]` Ancestry is hash-keyed in the HSF, so slot-keyed
///   lookups resolve only for attested versions the tree actually holds
///   (a vote for a version bm never froze is skipped, where upstream's
///   slot-keyed BankForks would credit the version it holds).
/// - `[bm-parity]` The session-local shadow tower is never restored, so
///   the stray-last-vote paths (`is_stray_last_vote`) are unreachable;
///   missing last-voted ancestry keeps upstream's non-stray panic.
/// - Upstream's duplicate-rollback "purged last vote" check reads the
///   progress map's slot-keyed hash; the hash-exact HSF containment check
///   stands in (the freebie SwitchProof only fires when the exact voted
///   key is gone).
pub fn make_switch_threshold_decision(
    hsf: &HeaviestSubtreeForkChoice,
    switch_key: SlotHashKey,
    inputs: &SwitchThresholdInputs<'_>,
) -> SwitchForkDecision {
    let Some((last_voted_slot, last_voted_hash)) = inputs.last_voted else {
        return SwitchForkDecision::SameFork;
    };
    let last_voted: SlotHashKey = (last_voted_slot, last_voted_hash);

    // HSF entries are not cleaned by duplicate block purging/rollback logic,
    // so this is safe to check here. We return here if the last voted slot
    // was rolled back/purged due to being a duplicate because the ancestry
    // structures may be missing this slot due to duplicate purging.
    if let Some(latest_duplicate_ancestor) = hsf.latest_invalid_ancestor(&last_voted) {
        // We're rolling back because one of the ancestors of the last vote
        // was a duplicate. In this case, it's acceptable if the switch
        // candidate is one of ancestors of the previous vote, just fail the
        // switch check because there's no point in voting on an ancestor.
        if hsf.is_strict_ancestor(&switch_key, &last_voted) {
            return SwitchForkDecision::FailedSwitchDuplicateRollback(latest_duplicate_ancestor);
        } else if !hsf.contains_block(&last_voted) {
            // Our last vote slot was purged because it was on a duplicate
            // fork, don't continue below where checks may panic. We allow a
            // freebie vote here without checking the switch threshold as it
            // is trivially satisfied (dump & repair only triggers on
            // duplicate confirmation above the switch threshold).
            return SwitchForkDecision::SwitchProof(Hash::default());
        }
    }

    // By this point, we know the `switch_slot` is on a different fork
    // (is neither an ancestor nor descendant of `last_vote`), so a
    // switching proof is necessary
    let last_vote_ancestor_slots: HashSet<Slot> =
        hsf.ancestors(last_voted).iter().map(|key| key.0).collect();
    let switch_ancestor_slots: HashSet<Slot> =
        hsf.ancestors(switch_key).iter().map(|key| key.0).collect();
    // [bm-parity] Upstream fetches these from the slot-keyed BankForks
    // ancestry maps and panics for a non-stray miss; the hash-keyed tree
    // must resolve the exact voted key (the tower reroots in lockstep and
    // clears the last vote at root time when its slot falls at/below the
    // root — upstream `adjust_lockouts_after_replay`'s behavior).
    assert!(
        !last_vote_ancestor_slots.is_empty(),
        "no ancestors found with slot: {last_voted_slot}"
    );

    if switch_key.0 == last_voted_slot || switch_ancestor_slots.contains(&last_voted_slot) {
        // If the `switch_slot` is a descendant of the last vote,
        // no switching proof is necessary
        return SwitchForkDecision::SameFork;
    }

    if last_vote_ancestor_slots.contains(&switch_key.0) {
        panic!(
            "Should never consider switching to ancestor ({}) of last vote: \
             {}, ancestors({:?})",
            switch_key.0, last_voted_slot, last_vote_ancestor_slots,
        );
    }

    // [bm-parity] Slot-keyed ancestry for the vendored validity predicate:
    // entries for the switch and last-voted slots from their walks, plus
    // per-candidate entries for attested versions the tree holds.
    let mut ancestors: HashMap<Slot, HashSet<Slot>> = HashMap::new();
    ancestors.insert(switch_key.0, switch_ancestor_slots.clone());
    ancestors.insert(last_voted_slot, last_vote_ancestor_slots.clone());

    let switch_proof = Hash::default();
    let mut locked_out_stake: Stake = 0;
    let mut locked_out_vote_accounts = HashSet::new();

    // [bm-parity deviation] Replayed-vote approximation of upstream's
    // lockout-interval loop (see the function header). Same accumulation
    // body as the gossip loop below.
    for (vote_account_pubkey, (candidate_latest_frozen_vote, candidate_hashes)) in
        inputs.replay_frozen_votes.iter()
    {
        if locked_out_vote_accounts.contains(vote_account_pubkey) {
            continue;
        }

        let candidate_entry =
            slot_ancestor_slots(hsf, *candidate_latest_frozen_vote, candidate_hashes);
        if let Some(entry) = candidate_entry {
            ancestors.insert(*candidate_latest_frozen_vote, entry);
        }

        if *candidate_latest_frozen_vote > last_voted_slot
            && is_valid_switching_proof_vote(
                *candidate_latest_frozen_vote,
                last_voted_slot,
                switch_key.0,
                &ancestors,
                &last_vote_ancestor_slots,
                // The session-local tower is never restored, so the last
                // vote is never stray.
                false,
            )
            .unwrap_or(false)
        {
            let stake = inputs.epoch_stakes.vote_account_stake(vote_account_pubkey);
            locked_out_stake += stake;
            if (locked_out_stake as f64 / inputs.total_stake as f64) > SWITCH_FORK_THRESHOLD {
                return SwitchForkDecision::SwitchProof(switch_proof);
            }
            locked_out_vote_accounts.insert(*vote_account_pubkey);
        }
    }

    // Check the latest votes for potentially gossip votes that haven't landed yet
    for (vote_account_pubkey, (candidate_latest_frozen_vote, candidate_hashes)) in
        inputs.gossip_frozen_votes.iter()
    {
        if locked_out_vote_accounts.contains(vote_account_pubkey) {
            continue;
        }

        let candidate_entry =
            slot_ancestor_slots(hsf, *candidate_latest_frozen_vote, candidate_hashes);
        if let Some(entry) = candidate_entry {
            ancestors.insert(*candidate_latest_frozen_vote, entry);
        }

        if *candidate_latest_frozen_vote > last_voted_slot
            && is_valid_switching_proof_vote(
                *candidate_latest_frozen_vote,
                last_voted_slot,
                switch_key.0,
                &ancestors,
                &last_vote_ancestor_slots,
                false,
            )
            .unwrap_or(false)
        {
            let stake = inputs.epoch_stakes.vote_account_stake(vote_account_pubkey);
            locked_out_stake += stake;
            if (locked_out_stake as f64 / inputs.total_stake as f64) > SWITCH_FORK_THRESHOLD {
                return SwitchForkDecision::SwitchProof(switch_proof);
            }
            locked_out_vote_accounts.insert(*vote_account_pubkey);
        }
    }

    // We have not detected sufficient lockout past the last voted slot to generate
    // a switching proof
    SwitchForkDecision::FailedSwitchThreshold(locked_out_stake, inputs.total_stake)
}

/// Checks if `maybe_descendant` is a descendant of `slot`.
///
/// Returns None if `maybe_descendant` is not present in `ancestors`.
/// `core/src/consensus.rs:928-938` (`Tower::is_descendant_slot`).
pub fn is_descendant_slot(
    maybe_descendant: Slot,
    slot: Slot,
    ancestors: &HashMap<Slot, HashSet<u64>>,
) -> Option<bool> {
    ancestors
        .get(&maybe_descendant)
        .map(|candidate_slot_ancestors| candidate_slot_ancestors.contains(&slot))
}

/// Returns `Some(gca)` where `gca` is the greatest (by slot number)
/// common ancestor of both `slot_a` and `slot_b`.
///
/// Returns `None` if:
/// * `slot_a` is not in `ancestors`
/// * `slot_b` is not in `ancestors`
/// * There is no common ancestor of slot_a and slot_b in `ancestors`
///
/// `core/src/consensus.rs:940-952` (`Tower::greatest_common_ancestor`).
pub fn greatest_common_ancestor(
    ancestors: &HashMap<Slot, HashSet<Slot>>,
    slot_a: Slot,
    slot_b: Slot,
) -> Option<Slot> {
    (ancestors.get(&slot_a)?)
        .intersection(ancestors.get(&slot_b)?)
        .max()
        .copied()
}

/// Checks if a vote for `candidate_slot` is usable in a switching proof
/// from `last_voted_slot` to `switch_slot`.
/// We assume `candidate_slot` is not an ancestor of `last_voted_slot`.
///
/// Returns None if `candidate_slot` or `switch_slot` is not present in `ancestors`.
///
/// `core/src/consensus.rs:857-919` (`Tower::is_valid_switching_proof_vote`).
/// `[bm-parity]`: `is_stray_last_vote` is an explicit param (upstream reads
/// the Tower storage field `stray_restored_slot`).
pub fn is_valid_switching_proof_vote(
    candidate_slot: Slot,
    last_voted_slot: Slot,
    switch_slot: Slot,
    ancestors: &HashMap<Slot, HashSet<Slot>>,
    last_vote_ancestors: &HashSet<Slot>,
    is_stray_last_vote: bool,
) -> Option<bool> {
    // Ignore if the `candidate_slot` is a descendant of the `last_voted_slot`, since we do not
    // want to count votes on the same fork.
    if is_descendant_slot(candidate_slot, last_voted_slot, ancestors)? {
        return Some(false);
    }

    if last_vote_ancestors.is_empty() {
        // If `last_vote_ancestors` is empty, this means we must have a last vote that is stray. If the `last_voted_slot`
        // is stray, it must be descended from some earlier root than the latest root (the anchor at startup).
        // The above check also guarantees that the candidate slot is not a descendant of this stray last vote.
        //
        // This gives us a fork graph:
        //     / ------------- stray `last_voted_slot`
        // old root
        //     \- latest root (anchor) - ... - candidate slot
        //                                \- switch slot
        //
        // Thus the common ancestor of `last_voted_slot` and `candidate_slot` is `old_root`, which the `switch_slot`
        // descends from. Thus it is safe to use `candidate_slot` in the switching proof.
        //
        // Note: the calling function should have already panicked if we do not have ancestors and the last vote is not stray.
        assert!(is_stray_last_vote);
        return Some(true);
    }

    // Only consider forks that split at the common_ancestor of `switch_slot` and `last_voted_slot` or earlier.
    // This is to prevent situations like this from being included in the switching proof:
    //
    //         /-- `last_voted_slot`
    //     /--Y
    //    X    \-- `candidate_slot`
    //     \-- `switch_slot`
    //
    // The common ancestor of `last_voted_slot` and `switch_slot` is `X`. Votes for the `candidate_slot`
    // should not count towards the switch proof since `candidate_slot` is "on the same fork" as `last_voted_slot`
    // in relation to `switch_slot`.
    // However these candidate slots should be allowed:
    //
    //             /-- Y -- `last_voted_slot`
    //    V - W - X
    //        \    \-- `candidate_slot` -- `switch_slot`
    //         \    \-- `candidate_slot`
    //          \-- `candidate_slot`
    //
    // As the `candidate_slot`s forked off from `X` or earlier.
    //
    // To differentiate, we check the common ancestor of `last_voted_slot` and `candidate_slot`.
    // If the `switch_slot` descends from this ancestor, then the vote for `candidate_slot` can be included.
    greatest_common_ancestor(ancestors, candidate_slot, last_voted_slot)
        .and_then(|ancestor| is_descendant_slot(switch_slot, ancestor, ancestors))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tower(votes: &[Slot], root: Option<Slot>) -> TowerVoteState {
        let mut state = TowerVoteState {
            votes: votes.iter().map(|&slot| Lockout::new(slot)).collect(),
            root_slot: root,
            ..TowerVoteState::default()
        };
        // Mimic a Tower that actually voted these slots: refresh
        // confirmation counts by replaying the votes in order.
        let replay: Vec<Slot> = votes.to_vec();
        state.votes.clear();
        for slot in replay {
            state.process_next_vote_slot(slot);
        }
        state
    }

    #[test]
    fn recent_voted_and_lockout_basics() {
        let state = tower(&[10, 11, 12], Some(9));
        assert!(!is_recent(&state, 12));
        assert!(is_recent(&state, 13));
        assert!(has_voted(&state, 11));
        assert!(!has_voted(&state, 15));

        // Locked out from a sibling of the last vote when the retained
        // votes are not ancestors of the candidate.
        let ancestors: HashSet<Slot> = [9, 10, 11, 12].into_iter().collect();
        assert!(!is_locked_out(&state, 13, &ancestors));
        // A conflicting slot with no ancestor coverage stays locked out.
        let empty = HashSet::new();
        assert!(is_locked_out(&state, 13, &empty));
    }

    #[test]
    fn stake_threshold_checks_skip_absent_depths() {
        // After voting on slot 4, this tower is still too short for any
        // of the depth-4/5/8 checks, even without observed stake.
        let state = tower(&[1, 2, 3], None);
        let decisions = check_vote_stake_thresholds(
            &state,
            4,
            &VotedStakes::default(),
            100,
            VOTE_THRESHOLD_DEPTH,
            VOTE_THRESHOLD_SIZE,
        );
        assert!(decisions.is_empty());
    }

    #[test]
    fn stake_threshold_deep_insufficient_stake_cannot_bypass_increased_lockout() {
        // Pinned consensus.rs::test_check_vote_threshold_deep_below_threshold,
        // with BOTH shallow slots funded so only the depth-8 check can fail.
        let state = tower(&(0..8).collect::<Vec<_>>(), None);
        let original = state.clone();
        let mut simulated = state.clone();
        simulated.process_next_vote_slot(8);
        let threshold_vote = simulated.nth_recent_lockout(VOTE_THRESHOLD_DEPTH).unwrap();
        assert_eq!(threshold_vote.slot(), 0);
        assert_eq!(state.votes[0].confirmation_count(), 8);
        assert_eq!(threshold_vote.confirmation_count(), 9);

        for (stake, total, expected) in [
            (Some(6), 10, vec![ThresholdDecision::FailedThreshold(8, 6)]),
            (Some(0), 10, vec![ThresholdDecision::FailedThreshold(8, 0)]),
            (None, 10, vec![ThresholdDecision::FailedThreshold(8, 0)]),
            (Some(2), 3, vec![ThresholdDecision::FailedThreshold(8, 2)]),
            (Some(7), 10, vec![]),
        ] {
            let mut voted: VotedStakes = [(3, 4), (4, 4)].into_iter().collect();
            if total == 3 {
                voted = [(3, 2), (4, 2)].into_iter().collect();
            }
            if let Some(stake) = stake {
                voted.insert(0, stake);
            }
            assert_eq!(
                check_vote_stake_thresholds(
                    &state,
                    8,
                    &voted,
                    total,
                    VOTE_THRESHOLD_DEPTH,
                    VOTE_THRESHOLD_SIZE,
                ),
                expected,
                "deep stake {stake:?}/{total}"
            );
            assert_eq!(state, original, "the candidate vote must only be simulated");
        }
    }

    #[test]
    fn stake_threshold_bypasses_unchanged_lockout_after_expiration() {
        // Generalize pinned consensus.rs::test_check_vote_threshold_lockouts_not_updated
        // to depth 8: expire two recent votes without increasing retained lockouts.
        let state = tower(&(0..10).collect::<Vec<_>>(), None);
        let original = state.clone();
        let mut simulated = state.clone();
        simulated.process_next_vote_slot(13);
        assert_eq!(simulated.tower(), vec![0, 1, 2, 3, 4, 5, 6, 7, 13]);
        assert_eq!(state.votes[0].confirmation_count(), 10);
        for (depth, slot) in [(4, 4), (5, 3), (8, 0)] {
            assert_eq!(
                simulated.nth_recent_lockout(depth).unwrap(),
                &state.votes[slot],
            );
        }

        // Every checked slot has observed stake, but all are below threshold.
        let mut voted: VotedStakes = [(0, 6), (3, 1), (4, 1)].into_iter().collect();
        assert!(
            check_vote_stake_thresholds(
                &state,
                13,
                &voted,
                10,
                VOTE_THRESHOLD_DEPTH,
                VOTE_THRESHOLD_SIZE,
            )
            .is_empty()
        );

        // Upstream rejects absent stake before considering the bypass.
        voted.remove(&0);
        assert_eq!(
            check_vote_stake_thresholds(
                &state,
                13,
                &voted,
                10,
                VOTE_THRESHOLD_DEPTH,
                VOTE_THRESHOLD_SIZE,
            ),
            vec![ThresholdDecision::FailedThreshold(8, 0)],
        );
        assert_eq!(state, original, "the candidate vote must only be simulated");
    }

    #[test]
    fn stake_threshold_shallow_boundaries_preserve_failure_depths_and_order() {
        // Pinned consensus.rs::test_check_vote_threshold_shallow_below_threshold:
        // fund depth 8 above 2/3 and check the shallow strict > 38% boundary.
        let state = tower(&(0..8).collect::<Vec<_>>(), None);
        for (stake, expected) in [
            (
                38,
                vec![
                    ThresholdDecision::FailedThreshold(4, 38),
                    ThresholdDecision::FailedThreshold(5, 38),
                ],
            ),
            (39, vec![]),
        ] {
            let voted = [(0, 67), (3, stake), (4, stake)].into_iter().collect();
            assert_eq!(
                check_vote_stake_thresholds(
                    &state,
                    8,
                    &voted,
                    100,
                    VOTE_THRESHOLD_DEPTH,
                    VOTE_THRESHOLD_SIZE,
                ),
                expected,
            );
        }
    }

    #[test]
    fn switch_threshold_kernel() {
        assert!(!switch_threshold_exceeded(38, 100));
        assert!(switch_threshold_exceeded(39, 100));
        assert!(switch_threshold_exceeded(0, 0) == false);
    }

    #[test]
    fn switching_proof_vote_topology() {
        // root 1, fork: 1 -> {2 -> 4 (last vote), 3 -> 5 (switch)}
        let mut ancestors: HashMap<Slot, HashSet<Slot>> = HashMap::new();
        ancestors.insert(2, [1].into_iter().collect());
        ancestors.insert(3, [1].into_iter().collect());
        ancestors.insert(4, [1, 2].into_iter().collect());
        ancestors.insert(5, [1, 3].into_iter().collect());
        let last_vote_ancestors: HashSet<Slot> = [1, 2].into_iter().collect();

        // A vote on the switch fork (3) is valid: not a descendant of the
        // last vote (4) and the switch slot (5) descends from the GCA (1).
        assert_eq!(
            is_valid_switching_proof_vote(3, 4, 5, &ancestors, &last_vote_ancestors, false),
            Some(true)
        );
        // A vote on the same fork (a descendant of the last vote) is not.
        assert_eq!(
            is_valid_switching_proof_vote(4, 4, 5, &ancestors, &last_vote_ancestors, false),
            Some(false)
        );
        // Unknown candidate topology answers None.
        assert_eq!(
            is_valid_switching_proof_vote(9, 4, 5, &ancestors, &last_vote_ancestors, false),
            None
        );
    }

    #[test]
    fn gca_and_descendant_helpers() {
        let mut ancestors: HashMap<Slot, HashSet<Slot>> = HashMap::new();
        ancestors.insert(4, [1, 2].into_iter().collect());
        ancestors.insert(5, [1, 3].into_iter().collect());
        assert_eq!(greatest_common_ancestor(&ancestors, 4, 5), Some(1));
        assert_eq!(
            greatest_common_ancestor(&ancestors, 4, 4),
            Some(2),
            "self GCA is the deepest ancestor below itself"
        );
        let mut anc_u64: HashMap<Slot, HashSet<u64>> = HashMap::new();
        anc_u64.insert(4, [1, 2].into_iter().collect());
        assert_eq!(is_descendant_slot(4, 2, &anc_u64), Some(true));
        assert_eq!(is_descendant_slot(4, 3, &anc_u64), Some(false));
        assert_eq!(is_descendant_slot(9, 1, &anc_u64), None);
    }
}
