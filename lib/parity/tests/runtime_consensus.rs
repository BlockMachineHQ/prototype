//! bm-facing public contracts for the shared runtime consensus boundary.
//! Native algorithm/unit tests stay upstream; no private test exports are used.
use bm_parity::{stake_table::VersionedEpochStakes, vendored};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::{any::TypeId, cell::RefCell, collections::HashMap};
use vendored::{
    heaviest_subtree_fork_choice::{HeaviestSubtreeForkChoice, SlotHashKey},
    latest_validator_votes_for_frozen_banks::LatestValidatorVotesForFrozenBanks,
    tower_vote_state::TowerVoteState,
    tree_diff::TreeDiff,
    unfrozen_gossip_verified_vote_hashes::UnfrozenGossipVerifiedVoteHashes,
    vote_stake_tracker::VoteStakeTracker,
};

fn key(slot: u64, version: u8) -> SlotHashKey {
    (slot, Hash::new_from_array([version; 32]))
}

#[test]
fn historical_paths_are_runtime_types() {
    use solana_runtime::consensus as runtime;
    assert_eq!(
        TypeId::of::<HeaviestSubtreeForkChoice>(),
        TypeId::of::<runtime::heaviest_subtree_fork_choice::HeaviestSubtreeForkChoice>()
    );
    assert_eq!(
        TypeId::of::<SlotHashKey>(),
        TypeId::of::<runtime::SlotHashKey>()
    );
    assert_eq!(
        TypeId::of::<vendored::SlotHashKey>(),
        TypeId::of::<runtime::SlotHashKey>()
    );
    assert_eq!(
        TypeId::of::<TowerVoteState>(),
        TypeId::of::<runtime::tower_vote_state::TowerVoteState>()
    );
    assert_eq!(
        TypeId::of::<VoteStakeTracker>(),
        TypeId::of::<runtime::vote_stake_tracker::VoteStakeTracker>()
    );
    assert_eq!(
        TypeId::of::<LatestValidatorVotesForFrozenBanks>(),
        TypeId::of::<
            runtime::latest_validator_votes_for_frozen_banks::LatestValidatorVotesForFrozenBanks,
        >()
    );
    assert_eq!(
        TypeId::of::<UnfrozenGossipVerifiedVoteHashes>(),
        TypeId::of::<runtime::unfrozen_gossip_verified_vote_hashes::UnfrozenGossipVerifiedVoteHashes>(
        )
    );
    let tree = HeaviestSubtreeForkChoice::new(key(0, 0));
    let _: &dyn runtime::tree_diff::TreeDiff<
        TreeKey = SlotHashKey,
        ChildIter = std::collections::btree_set::Iter<'_, SlotHashKey>,
    > = &&tree;
    assert_eq!(
        (&tree).subtree_diff(key(0, 0), key(1, 0)),
        [key(0, 0)].into()
    );
}

#[test]
fn tower_growth_expiration_and_duplicate_contracts() {
    let mut tower = TowerVoteState::default();
    assert_eq!(tower.last_voted_slot(), None);
    assert_eq!(tower.nth_recent_lockout(usize::MAX), None);
    for slot in [0, 1, 2] {
        tower.process_next_vote_slot(slot);
    }
    assert_eq!(tower.tower(), [0, 1, 2]);
    assert_eq!(
        tower
            .votes
            .iter()
            .map(|v| v.confirmation_count())
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
    let before = tower.clone();
    for slot in [0, 1, 2] {
        tower.process_next_vote_slot(slot);
        assert_eq!(tower, before);
    }
    // Slot 2 expires, but the stack has not grown enough to double old votes.
    tower.process_next_vote_slot(5);
    assert_eq!(tower.tower(), [0, 1, 5]);
    assert_eq!(
        tower
            .votes
            .iter()
            .map(|v| v.confirmation_count())
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
    tower.process_next_vote_slot(6);
    assert_eq!(
        tower
            .votes
            .iter()
            .map(|v| v.confirmation_count())
            .collect::<Vec<_>>(),
        [4, 3, 2, 1]
    );

    let mut tower = before;
    tower.process_next_vote_slot(6);
    assert_eq!(tower.tower(), [0, 6]);
    tower.process_next_vote_slot(7);
    assert_eq!(
        tower
            .votes
            .iter()
            .map(|v| v.confirmation_count())
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
    assert_eq!(tower.nth_recent_lockout(0), tower.last_lockout());
    assert_eq!(tower.nth_recent_lockout(3), None);
}

#[test]
fn tower_root_rollover_and_inclusive_lockout_boundary() {
    use solana_vote_program::vote_state::MAX_LOCKOUT_HISTORY;
    let mut tower = TowerVoteState {
        root_slot: Some(5),
        ..TowerVoteState::default()
    };
    tower.process_next_vote_slot(6);
    tower.process_next_vote_slot(7);
    assert_eq!(tower.root_slot, Some(5));
    for slot in 8..=6 + MAX_LOCKOUT_HISTORY as u64 {
        tower.process_next_vote_slot(slot);
    }
    assert_eq!(tower.root_slot, Some(6));
    assert_eq!(tower.votes.len(), MAX_LOCKOUT_HISTORY);
    for slot in [
        7 + MAX_LOCKOUT_HISTORY as u64,
        8 + MAX_LOCKOUT_HISTORY as u64,
    ] {
        tower.process_next_vote_slot(slot);
    }
    assert_eq!(tower.root_slot, Some(8));
    assert_eq!(
        tower.votes.front().unwrap().confirmation_count(),
        MAX_LOCKOUT_HISTORY as u32
    );
    let next_root = tower.votes.front().unwrap().slot();
    tower.process_next_vote_slot(tower.last_lockout().unwrap().last_locked_out_slot());
    assert_eq!(tower.root_slot, Some(next_root));
    tower.process_next_vote_slot(tower.votes.front().unwrap().last_locked_out_slot());
    assert_eq!(tower.votes.len(), 2);
}

#[test]
fn latest_votes_frozen_filter_duplicates_dirty_drain_and_channel_isolation() {
    let voter = Pubkey::new_unique();
    for replay in [false, true] {
        let mut latest = LatestValidatorVotesForFrozenBanks::default();
        assert_eq!(
            latest.check_add_vote(voter, 10, None, replay),
            (false, None)
        );
        assert_eq!(
            latest.check_add_vote(voter, 10, Some(key(10, 2).1), replay),
            (true, Some(10))
        );
        assert_eq!(
            latest.check_add_vote(voter, 10, Some(key(10, 2).1), replay),
            (false, Some(10))
        );
        assert_eq!(
            latest.check_add_vote(voter, 9, Some(key(9, 0).1), replay),
            (false, Some(10))
        );
        assert_eq!(
            latest.check_add_vote(voter, 11, None, replay),
            (false, Some(10))
        );
        assert_eq!(
            latest.check_add_vote(voter, 10, Some(key(10, 1).1), replay),
            (true, Some(10))
        );
        let mut dirty: Vec<_> = latest.take_votes_dirty_set(10).collect();
        dirty.sort_unstable();
        assert_eq!(
            dirty,
            if replay {
                vec![(voter, key(10, 1)), (voter, key(10, 2))]
            } else {
                vec![]
            }
        );
        assert_eq!(latest.take_votes_dirty_set(0).count(), 0);
        if !replay {
            assert_eq!(
                latest.max_gossip_frozen_votes()[&voter],
                (10, vec![key(10, 2).1, key(10, 1).1])
            );
        }
        assert_eq!(
            latest.check_add_vote(voter, 12, Some(key(12, 0).1), replay),
            (true, Some(12))
        );
        // Filtering consumes old dirty entries rather than retaining them.
        assert_eq!(latest.take_votes_dirty_set(13).count(), 0);
        assert_eq!(latest.take_votes_dirty_set(0).count(), 0);
        assert_eq!(
            latest.check_add_vote(voter, 11, Some(key(11, 0).1), !replay),
            (true, Some(11))
        );
        assert_eq!(
            latest.max_gossip_frozen_votes()[&voter].0,
            if replay { 11 } else { 12 }
        );
        let dirty: Vec<_> = latest.take_votes_dirty_set(0).collect();
        assert_eq!(
            dirty,
            if replay {
                vec![]
            } else {
                vec![(voter, key(11, 0))]
            }
        );
    }
}

#[test]
fn stake_threshold_crossings_are_strict_and_pubkey_deduplicated() {
    let mut tracker = VoteStakeTracker::default();
    let voter = Pubkey::new_unique();
    assert_eq!(
        tracker.add_vote_pubkey(voter, 50, 100, &[0.5, 2.0 / 3.0]),
        (vec![false, false], true)
    );
    assert_eq!(
        tracker.add_vote_pubkey(voter, 100, 100, &[0.5, 2.0 / 3.0]),
        (vec![false, false], false)
    );
    assert_eq!(
        tracker.add_vote_pubkey(Pubkey::new_unique(), 16, 100, &[0.5, 2.0 / 3.0]),
        (vec![true, false], true)
    );
    assert_eq!(
        tracker.add_vote_pubkey(Pubkey::new_unique(), 1, 100, &[0.5, 2.0 / 3.0]),
        (vec![false, true], true)
    );
    assert_eq!(tracker.stake(), 67);
    assert_eq!(tracker.voted().len(), 3);
    assert!(tracker.voted().contains(&voter));
}

#[test]
fn gossip_parking_removal_and_root_contract_preserve_native_quirks() {
    let mut parked = UnfrozenGossipVerifiedVoteHashes::default();
    let mut latest = LatestValidatorVotesForFrozenBanks::default();
    let voter = Pubkey::new_unique();
    let hash = key(10, 1).1;
    parked.add_vote(voter, 10, hash, false, &mut latest);
    parked.add_vote(voter, 10, hash, false, &mut latest);
    assert_eq!(parked.remove_slot_hash(10, &key(10, 2).1), None);
    assert_eq!(parked.remove_slot_hash(10, &hash), Some(vec![voter, voter]));
    assert!(parked.votes_per_slot[&10].is_empty());
    parked.add_vote(voter, 10, hash, true, &mut latest);
    assert_eq!(latest.max_gossip_frozen_votes()[&voter], (10, vec![hash]));
    // A repeated frozen vote is parked by the native implementation as well.
    parked.add_vote(voter, 10, hash, true, &mut latest);
    assert_eq!(parked.votes_per_slot[&10][&hash], [voter]);
    parked.add_vote(voter, 9, hash, false, &mut latest);
    assert!(!parked.votes_per_slot.contains_key(&9));
    parked.add_vote(voter, 11, hash, false, &mut latest);
    parked.set_root(11);
    assert_eq!(
        parked.votes_per_slot.keys().copied().collect::<Vec<_>>(),
        [11]
    );
    assert_eq!(latest.take_votes_dirty_set(0).count(), 0);
}

#[test]
fn hsf_lookup_uses_old_and_new_vote_epochs_and_zero_for_missing_stake() {
    let schedule = EpochSchedule::custom(32, 32, false);
    let voter = Pubkey::new_unique();
    let tables = HashMap::from([
        (
            0,
            VersionedEpochStakes::new(HashMap::from([(voter, 7)]), 100),
        ),
        (
            1,
            VersionedEpochStakes::new(HashMap::from([(voter, 11)]), 200),
        ),
    ]);
    let calls = RefCell::new(Vec::new());
    let lookup = |epoch, pubkey: &Pubkey| {
        calls.borrow_mut().push((epoch, *pubkey));
        tables
            .get(&epoch)
            .map(|s| s.vote_account_stake(pubkey))
            .unwrap_or(0)
    };
    let mut tree = HeaviestSubtreeForkChoice::new(key(0, 0));
    for slot in [31, 32, 64] {
        tree.add_new_leaf_slot(key(slot, 0), Some(key(0, 0)));
    }
    tree.add_votes_with_stake_lookup([(voter, key(31, 0))].iter(), &schedule, lookup);
    calls.borrow_mut().clear();
    tree.add_votes_with_stake_lookup([(voter, key(32, 0))].iter(), &schedule, lookup);
    assert_eq!(*calls.borrow(), [(0, voter), (1, voter)]);
    assert_eq!(tree.stake_voted_at(&key(31, 0)), Some(0));
    assert_eq!(tree.stake_voted_at(&key(32, 0)), Some(11));
    assert_eq!(tree.stake_voted_subtree(&key(0, 0)), Some(11));
    tree.add_votes_with_stake_lookup(
        [(Pubkey::new_unique(), key(32, 0))].iter(),
        &schedule,
        lookup,
    );
    assert_eq!(tree.stake_voted_at(&key(32, 0)), Some(11));
    tree.add_votes_with_stake_lookup([(voter, key(64, 0))].iter(), &schedule, lookup);
    assert_eq!(tree.stake_voted_subtree(&key(0, 0)), Some(0));
    assert_eq!(tables[&0].total_stake(), 100);
    assert_eq!(tables[&1].total_stake(), 200);
}

#[test]
fn hsf_ties_filtering_invalidation_and_tree_diff_use_public_kernel() {
    let root = key(10, 0);
    let low = key(11, 1);
    let high = key(11, 2);
    let child = key(12, 0);
    let mut tree = HeaviestSubtreeForkChoice::new(root);
    tree.add_new_leaf_slot(high, Some(root));
    tree.add_new_leaf_slot(low, Some(root));
    assert_eq!(tree.best_overall_slot(), low);
    let voter = Pubkey::new_unique();
    let schedule = EpochSchedule::default();
    tree.add_votes_with_stake_lookup([(voter, high)].iter(), &schedule, |_, _| 9);
    tree.add_votes_with_stake_lookup([(voter, low)].iter(), &schedule, |_, _| 9);
    assert_eq!(tree.stake_voted_at(&high), Some(0));
    assert_eq!(tree.stake_voted_at(&low), Some(9));
    for ignored in [low, high, root, key(9, 0)] {
        tree.add_votes_with_stake_lookup([(voter, ignored)].iter(), &schedule, |_, _| {
            panic!("filtered vote must not look up stake")
        });
    }
    tree.add_new_leaf_slot(child, Some(low));
    assert_eq!(tree.ancestors(child), [low, root]);
    assert_eq!((&tree).subtree_diff(root, low), [root, high].into());
    assert!((&tree).subtree_diff(key(99, 0), low).is_empty());
    tree.mark_fork_invalid_candidate(&low);
    assert_eq!(tree.is_candidate(&child), Some(false));
    assert_eq!(tree.latest_invalid_ancestor(&child), Some(11));
    assert_eq!(tree.best_overall_slot(), high);
    assert_eq!(tree.stake_voted_subtree(&low), Some(9));
    tree.mark_fork_valid_candidate(&child);
    assert_eq!(tree.is_candidate(&child), Some(true));
    assert_eq!(tree.is_duplicate_confirmed(&low), Some(true));
    assert_eq!(tree.best_overall_slot(), child);
}

#[test]
#[should_panic(expected = "Should not get multiple votes for same pubkey in the same batch")]
fn hsf_still_rejects_uncollapsed_pubkeys() {
    let mut tree = HeaviestSubtreeForkChoice::new(key(0, 0));
    tree.add_new_leaf_slot(key(1, 0), Some(key(0, 0)));
    let voter = Pubkey::new_unique();
    tree.add_votes_with_stake_lookup(
        [(voter, key(0, 0)), (voter, key(1, 0))].iter(),
        &EpochSchedule::default(),
        |_, _| 1,
    );
}
