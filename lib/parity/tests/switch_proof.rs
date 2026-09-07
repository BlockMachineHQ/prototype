use bm_parity::{
    stake_table::VersionedEpochStakes,
    vendored::{
        heaviest_subtree_fork_choice::HeaviestSubtreeForkChoice,
        tower_selection::{
            LockoutInterval, SwitchBankStats, SwitchForkDecision, SwitchProgress,
            SwitchThresholdInputs, make_switch_threshold_decision,
        },
    },
};
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::collections::{HashMap, HashSet};

struct Forks {
    hsf: HeaviestSubtreeForkChoice,
    ancestors: HashMap<u64, HashSet<u64>>,
    descendants: HashMap<u64, HashSet<u64>>,
    banks: HashMap<u64, (Option<Hash>, bool, Vec<LockoutInterval>)>,
}

impl Forks {
    fn new(edges: &[(u64, u64)]) -> Self {
        let mut result = Self {
            hsf: HeaviestSubtreeForkChoice::new((0, Hash::default())),
            ancestors: HashMap::from([(0, HashSet::new())]),
            descendants: HashMap::from([(0, HashSet::new())]),
            banks: HashMap::from([(0, (Some(Hash::default()), true, vec![]))]),
        };
        for &(slot, parent) in edges {
            result
                .hsf
                .add_new_leaf_slot((slot, Hash::default()), Some((parent, Hash::default())));
            let mut ancestors = result.ancestors[&parent].clone();
            ancestors.insert(parent);
            for ancestor in &ancestors {
                result.descendants.get_mut(ancestor).unwrap().insert(slot);
            }
            result.ancestors.insert(slot, ancestors);
            result.descendants.insert(slot, HashSet::new());
            result
                .banks
                .insert(slot, (Some(Hash::default()), true, vec![]));
        }
        result
    }

    fn decide(
        &self,
        last: u64,
        switch: u64,
        root: u64,
        stakes: &VersionedEpochStakes,
        gossip: &HashMap<Pubkey, (u64, Vec<Hash>)>,
    ) -> SwitchForkDecision {
        let progress = SwitchProgress {
            ancestors: self.ancestors.clone(),
            descendants: self.descendants.clone(),
            banks: self
                .banks
                .iter()
                .map(|(&slot, (hash, computed, intervals))| {
                    (
                        slot,
                        SwitchBankStats {
                            hash: *hash,
                            computed: *computed,
                            lockout_intervals: intervals,
                        },
                    )
                })
                .collect(),
        };
        make_switch_threshold_decision(
            &self.hsf,
            (switch, self.banks[&switch].0.unwrap()),
            &SwitchThresholdInputs {
                last_voted: Some((last, Hash::default())),
                root,
                is_stray_last_vote: false,
                epoch_stakes: stakes,
                gossip_frozen_votes: gossip,
                progress: &progress,
            },
        )
    }
}

fn interval(voter: Pubkey, start: u64, end: u64) -> LockoutInterval {
    LockoutInterval { voter, start, end }
}

fn proof() -> SwitchForkDecision {
    SwitchForkDecision::SwitchProof(Hash::default())
}

#[test]
fn unsimulated_intervals_include_end_equality_and_older_votes() {
    // root 0 - 1 - 2 - 10(last)
    //            \- 3 - 6 - 11(switch)
    // A landed vote at 3 with lockout 8 ends at 11. It is usable at last=10
    // even though a latest-frozen vote of 3 would fail the gossip >10 test.
    let voter = Pubkey::new_unique();
    let stakes = VersionedEpochStakes::new(HashMap::from([(voter, 39)]), 100);
    let mut forks = Forks::new(&[(1, 0), (2, 1), (10, 2), (3, 1), (6, 3), (11, 6)]);
    for (start, end) in [(6, 10), (3, 11)] {
        forks.banks.get_mut(&11).unwrap().2 = vec![interval(voter, start, end)];
        assert_eq!(forks.decide(10, 11, 1, &stakes, &HashMap::new()), proof());
    }
    for (start, end) in [(3, 5), (0, 128), (1, 129), (2, 130)] {
        forks.banks.get_mut(&11).unwrap().2 = vec![interval(voter, start, end)];
        assert_eq!(
            forks.decide(10, 11, 1, &stakes, &HashMap::new()),
            SwitchForkDecision::FailedSwitchThreshold(0, 100)
        );
    }
}

#[test]
fn only_latest_computed_bank_on_each_fork_supplies_intervals() {
    let voter = Pubkey::new_unique();
    let stakes = VersionedEpochStakes::new(HashMap::from([(voter, 39)]), 100);
    let mut forks = Forks::new(&[(1, 0), (10, 1), (3, 1), (11, 3), (12, 11)]);
    forks.banks.get_mut(&3).unwrap().2 = vec![interval(voter, 3, 11)];
    forks.banks.get_mut(&11).unwrap().1 = false;
    forks.banks.get_mut(&12).unwrap().1 = false;
    assert_eq!(forks.decide(10, 11, 0, &stakes, &HashMap::new()), proof());
    // A non-direct computed descendant suppresses the old bank even when its
    // own intervals are empty: expired votes may not be resurrected from 3.
    forks.banks.get_mut(&12).unwrap().1 = true;
    assert_eq!(
        forks.decide(10, 11, 0, &stakes, &HashMap::new()),
        SwitchForkDecision::FailedSwitchThreshold(0, 100)
    );
    forks.banks.get_mut(&12).unwrap().2 = vec![interval(voter, 3, 11)];
    assert_eq!(forks.decide(10, 11, 0, &stakes, &HashMap::new()), proof());
    forks.banks.get_mut(&12).unwrap().2.clear();
    // Last vote and its descendants cannot supply a proof against themselves.
    forks.banks.get_mut(&10).unwrap().2 = vec![interval(voter, 3, 100)];
    assert_eq!(
        forks.decide(10, 11, 0, &stakes, &HashMap::new()),
        SwitchForkDecision::FailedSwitchThreshold(0, 100)
    );
}

#[test]
fn dedup_across_intervals_forks_and_gossip_strict_38_percent_candidate_epoch() {
    let voter = Pubkey::new_unique();
    let extra = Pubkey::new_unique();
    let mut forks = Forks::new(&[(1, 0), (10, 1), (5, 1), (6, 5), (11, 6), (12, 6)]);
    forks.banks.get_mut(&11).unwrap().2 = vec![interval(voter, 5, 13), interval(voter, 6, 10)];
    forks.banks.get_mut(&12).unwrap().2 = vec![interval(voter, 5, 13)];
    let mut gossip = HashMap::from([(voter, (11, vec![Hash::default(), Hash::new_unique()]))]);
    let stakes = VersionedEpochStakes::new(HashMap::from([(voter, 38), (extra, 1)]), 100);
    assert_eq!(
        forks.decide(10, 11, 0, &stakes, &gossip),
        SwitchForkDecision::FailedSwitchThreshold(38, 100)
    );
    gossip.insert(extra, (12, vec![Hash::default()]));
    assert_eq!(forks.decide(10, 11, 0, &stakes, &gossip), proof());
    let next_epoch = VersionedEpochStakes::new(HashMap::from([(voter, 38), (extra, 1)]), 200);
    assert_eq!(
        forks.decide(10, 11, 0, &next_epoch, &gossip),
        SwitchForkDecision::FailedSwitchThreshold(39, 200)
    );
    // A validator absent from the candidate epoch contributes zero, regardless
    // of its stake in the bank where its interval was captured.
    let next_epoch = VersionedEpochStakes::new(HashMap::from([(extra, 1)]), 100);
    assert_eq!(
        forks.decide(10, 11, 0, &next_epoch, &gossip),
        SwitchForkDecision::FailedSwitchThreshold(1, 100)
    );
}

#[test]
fn pinned_common_ancestor_case_and_pruned_gossip() {
    // consensus.rs::test_switch_threshold_common_ancestor, actual pinned graph.
    let voter = Pubkey::new_unique();
    let stakes = VersionedEpochStakes::new(HashMap::from([(voter, 10_000)]), 20_000);
    let mut forks = Forks::new(&[
        (1, 0),
        (2, 1),
        (51, 2),
        (43, 2),
        (44, 43),
        (45, 44),
        (46, 45),
        (47, 46),
        (48, 47),
        (49, 48),
        (50, 48),
        (110, 44),
        (111, 110),
        (112, 110),
        (113, 44),
    ]);
    for slot in [50, 51, 111, 112, 113] {
        forks.banks.get_mut(&slot).unwrap().2 = vec![interval(voter, 10, 49)];
        let expected = if slot == 50 {
            SwitchForkDecision::FailedSwitchThreshold(0, 20_000)
        } else {
            proof()
        };
        assert_eq!(forks.decide(49, 111, 0, &stakes, &HashMap::new()), expected);
        forks.banks.get_mut(&slot).unwrap().2.clear();
    }
    for slot in [50, 51, 110, 111, 112, 113, 200] {
        let expected = if [50, 200].contains(&slot) {
            SwitchForkDecision::FailedSwitchThreshold(0, 20_000)
        } else {
            proof()
        };
        // Pinned gossip loop ignores hash vector ordering and uses progress's
        // slot topology. Unknown/pruned slots remain excluded, not guessed.
        for hashes in [
            vec![Hash::default(), Hash::new_from_array([9; 32])],
            vec![Hash::new_from_array([9; 32]), Hash::default()],
        ] {
            assert_eq!(
                forks.decide(
                    49,
                    111,
                    0,
                    &stakes,
                    &HashMap::from([(voter, (slot, hashes))])
                ),
                expected
            );
        }
    }
    // The vote was frozen and usable, then its bank was pruned from progress.
    // Retaining either HSF history or the latest gossip record is not topology.
    forks.ancestors.remove(&51);
    forks.descendants.remove(&51);
    forks.banks.remove(&51);
    assert!(forks.hsf.contains_block(&(51, Hash::default())));
    assert_eq!(
        forks.decide(
            49,
            111,
            43,
            &stakes,
            &HashMap::from([(voter, (51, vec![Hash::default()]))])
        ),
        SwitchForkDecision::FailedSwitchThreshold(0, 20_000)
    );
}

#[test]
fn duplicate_rollback_uses_progress_not_hsf_containment() {
    let stakes = VersionedEpochStakes::new(HashMap::new(), 100);
    let mut forks = Forks::new(&[(1, 0), (2, 1), (10, 2), (11, 1)]);
    forks.hsf.mark_fork_invalid_candidate(&(2, Hash::default()));
    assert_eq!(
        forks.decide(10, 1, 0, &stakes, &HashMap::new()),
        SwitchForkDecision::FailedSwitchDuplicateRollback(2)
    );
    assert_eq!(
        forks.decide(10, 11, 0, &stakes, &HashMap::new()),
        SwitchForkDecision::FailedSwitchThreshold(0, 100)
    );
    for replacement in [None, Some(Hash::new_unique())] {
        forks.banks.get_mut(&10).unwrap().0 = replacement;
        assert!(forks.hsf.contains_block(&(10, Hash::default())));
        assert_eq!(forks.decide(10, 11, 0, &stakes, &HashMap::new()), proof());
    }
    forks.banks.remove(&10);
    forks.ancestors.remove(&10);
    assert_eq!(forks.decide(10, 11, 0, &stakes, &HashMap::new()), proof());
}
