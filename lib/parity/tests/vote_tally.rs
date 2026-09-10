//! Algorithm-tier differential for the two-threshold distinct-voter tally:
//! bm's `SlotConfirm` (52% duplicate + >2/3 supermajority latches plus the
//! `SlotVoteTracker::add_optimistic_vote` admission kernel, the
//! confirmation-tracker source) against the vendored pinned-Agave
//! `VoteStakeTracker::add_vote_pubkey` with `[SUPERMAJORITY_THRESHOLD,
//! DUPLICATE_THRESHOLD]`. Pinned Agave's `THRESHOLDS_TO_CHECK` uses the reverse
//! order; this test maps each returned index to its corresponding threshold.
//! Both must report the same
//! first-crossing vote index for each threshold under heterogeneous stakes,
//! and a stake stream that never crosses must stay silent on both sides.
//! The two-hash cases mirror the pin's per-hash `optimistic_votes_tracker`
//! map with one vendored tracker per hash and the `num_optimistic_vote_hashes`
//! budget replayed alongside it.

use bm_parity::vendored::vote_stake_tracker::VoteStakeTracker;
use bm_shred::vote_tally::{
    DUPLICATE_THRESHOLD, MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT, SUPERMAJORITY_THRESHOLD, SlotConfirm,
};
use solana_hash::Hash;
use solana_pubkey::Pubkey;

fn pk(b: u8) -> Pubkey {
    Pubkey::new_from_array([b; 32])
}

fn h(b: u8) -> Hash {
    Hash::new_from_array([b; 32])
}

#[test]
fn two_threshold_crossings_match_vendored_tracker() {
    // Heterogeneous stakes force the two thresholds to cross on different
    // votes (total 141: duplicate cutoff 73, supermajority cutoff 94).
    let stakes: [u64; 10] = [13, 7, 29, 11, 5, 17, 3, 23, 2, 31];
    let total: u64 = stakes.iter().sum();
    assert_eq!(total, 141);
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;

    let mut vendored = VoteStakeTracker::default();
    let mut bm = SlotConfirm::default();
    let hash = Hash::new_from_array([7; 32]);
    let (mut vendored_sup, mut vendored_dup) = (None, None);
    let (mut bm_sup, mut bm_dup) = (None, None);

    for (i, &stake) in stakes.iter().enumerate() {
        let (crossed, is_new) = vendored.add_vote_pubkey(
            pk(i as u8),
            stake,
            total,
            &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
        );
        assert!(is_new, "distinct voters are always new");
        if crossed[0] && vendored_sup.is_none() {
            vendored_sup = Some(i);
        }
        if crossed[1] && vendored_dup.is_none() {
            vendored_dup = Some(i);
        }
        let outcome = bm.add(
            pk(i as u8),
            hash,
            stake,
            duplicate_threshold,
            supermajority_threshold,
        );
        if outcome.newly_confirmed && bm_dup.is_none() {
            bm_dup = Some(i);
        }
        if outcome.newly_supermajority_confirmed && bm_sup.is_none() {
            bm_sup = Some(i);
        }
    }

    assert_eq!(vendored_dup, bm_dup, "52% duplicate crossing index");
    assert_eq!(vendored_sup, bm_sup, ">2/3 supermajority crossing index");
    assert!(bm_dup.unwrap() < bm_sup.unwrap(), "2/3 crosses after 52%");
}

#[test]
fn below_threshold_stream_stays_silent_on_both_sides() {
    // Total 100; votes accumulate to 50 — below both cutoffs (52, 66).
    let stakes: [u64; 5] = [10; 5];
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;

    let mut vendored = VoteStakeTracker::default();
    let mut bm = SlotConfirm::default();
    let hash = Hash::new_from_array([9; 32]);
    for (i, &stake) in stakes.iter().enumerate() {
        let (crossed, _) = vendored.add_vote_pubkey(
            pk(i as u8),
            stake,
            total,
            &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
        );
        assert!(!crossed[0] && !crossed[1]);
        let outcome = bm.add(
            pk(i as u8),
            hash,
            stake,
            duplicate_threshold,
            supermajority_threshold,
        );
        assert!(!outcome.newly_confirmed && !outcome.newly_supermajority_confirmed);
    }
    assert!(bm.confirmed().is_none() && bm.optimistically_confirmed().is_none());
}

/// One vendored `VoteStakeTracker` per hash, mirroring agave's
/// `optimistic_votes_tracker: HashMap<Hash, VoteStakeTracker>`.
struct PerHashVendored {
    a: VoteStakeTracker,
    b: VoteStakeTracker,
}

impl PerHashVendored {
    fn add(&mut self, hash: u8, voter: Pubkey, stake: u64, total: u64) -> (bool, bool, bool) {
        let (crossed, is_new) = if hash == 0xA1 {
            self.a.add_vote_pubkey(
                voter,
                stake,
                total,
                &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
            )
        } else {
            self.b.add_vote_pubkey(
                voter,
                stake,
                total,
                &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
            )
        };
        // (sup_crossed, dup_crossed, is_new)
        (crossed[0], crossed[1], is_new)
    }
}

#[test]
fn second_distinct_hash_tracked_and_crosses_independently() {
    // Two interleaved hash streams over disjoint voters (total 100; cutoffs
    // 52/66): each crosses 52% at its own second vote and 2/3 at its third,
    // matching one vendored tracker per hash (the pin's per-hash
    // `optimistic_votes_tracker` entries). The slot-level latches keep the
    // FIRST hash while the per-hash events fire for both.
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;
    let stakes = [30, 25, 12];

    let mut vendored = PerHashVendored {
        a: VoteStakeTracker::default(),
        b: VoteStakeTracker::default(),
    };
    let mut bm = SlotConfirm::default();
    let (hash_a, hash_b) = (h(0xA1), h(0xB1));

    for (i, &stake) in stakes.iter().enumerate() {
        let (a_sup, a_dup, a_new) = vendored.add(0xA1, pk(1 + i as u8), stake, total);
        let outcome = bm.add(
            pk(1 + i as u8),
            hash_a,
            stake,
            duplicate_threshold,
            supermajority_threshold,
        );
        assert!(a_new && outcome.counted && !outcome.hash_capped);
        assert_eq!(outcome.newly_duplicate_crossed, a_dup.then_some(hash_a));
        assert_eq!(outcome.newly_optimistic_crossed, a_sup.then_some(hash_a));

        let (b_sup, b_dup, b_new) = vendored.add(0xB1, pk(11 + i as u8), stake, total);
        let outcome = bm.add(
            pk(11 + i as u8),
            hash_b,
            stakes[i],
            duplicate_threshold,
            supermajority_threshold,
        );
        assert!(b_new && outcome.counted && !outcome.hash_capped);
        assert_eq!(outcome.newly_duplicate_crossed, b_dup.then_some(hash_b));
        assert_eq!(outcome.newly_optimistic_crossed, b_sup.then_some(hash_b));
    }

    // A crossed 52% and 2/3 one vote before B in the interleaving, so both
    // slot-level latches hold A, yet B's per-hash events all fired.
    assert_eq!(bm.confirmed(), Some(hash_a));
    assert_eq!(bm.optimistically_confirmed(), Some(hash_a));
}

#[test]
fn third_hash_is_capped_with_no_tally_change() {
    // A voter spends both budget slots on distinct hashes; the third distinct
    // hash is dropped entirely — even with stake that would cross BOTH
    // cutoffs — matching the pin's :105-108 early return, and another voter's
    // same-hash vote still lands in the tally (per-voter budget).
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;

    let mut vendored_a = VoteStakeTracker::default();
    let mut vendored_c = VoteStakeTracker::default();
    let mut bm = SlotConfirm::default();
    let voter = pk(1);

    assert!(
        vendored_a
            .add_vote_pubkey(
                voter,
                10,
                total,
                &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD]
            )
            .1,
        "first (voter, A) sighting is new"
    );
    let outcome = bm.add(
        voter,
        h(0xA1),
        10,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.counted && !outcome.hash_capped);

    // (voter, A) re-vote: is_new false, no budget charge.
    let (_, a_revote_new) = vendored_a.add_vote_pubkey(
        voter,
        10,
        total,
        &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
    );
    let outcome = bm.add(
        voter,
        h(0xA1),
        10,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(!a_revote_new && !outcome.counted && !outcome.hash_capped);

    // Second distinct hash consumes the second budget slot.
    let outcome = bm.add(
        voter,
        h(0xB1),
        10,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.counted && !outcome.hash_capped);
    assert_eq!(
        MAX_VOTE_HASHES_PER_PUBKEY_PER_SLOT, 2,
        "the voter's budget is fully spent on A and B"
    );

    // Third distinct hash: dropped entirely on both sides — the vendored side
    // never sees it, and bm reports the cap with zero state change.
    let outcome = bm.add(
        voter,
        h(0xC1),
        100,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.hash_capped && !outcome.counted);
    assert_eq!(outcome.newly_duplicate_crossed, None);
    assert_eq!(outcome.newly_optimistic_crossed, None);
    assert_eq!(bm.confirmed(), None);

    // Another voter's hash-C vote lands in the tally normally (10/100), and
    // the vendored C tracker agrees it is new without any crossing.
    let (c_crossed, c_new) = vendored_c.add_vote_pubkey(
        pk(2),
        10,
        total,
        &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
    );
    assert!(c_new && !c_crossed[0] && !c_crossed[1]);
    let outcome = bm.add(
        pk(2),
        h(0xC1),
        10,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.counted && !outcome.hash_capped && !outcome.newly_confirmed);
}

#[test]
fn revote_same_hash_is_free_before_and_after_second_hash() {
    // Re-voting an admitted hash never charges budget: a voter may re-vote
    // hash A any number of times and still admit hash B; only a THIRD
    // distinct hash is capped (pin :110-118 charges on is_new only).
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;

    let mut vendored_a = VoteStakeTracker::default();
    let mut bm = SlotConfirm::default();
    let voter = pk(1);
    let hash_a = h(0xA1);

    for _ in 0..3 {
        let (_, is_new) = vendored_a.add_vote_pubkey(
            voter,
            5,
            total,
            &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
        );
        let outcome = bm.add(
            voter,
            hash_a,
            5,
            duplicate_threshold,
            supermajority_threshold,
        );
        assert_eq!(is_new, outcome.counted, "vendored is_new matches counted");
        assert!(!outcome.hash_capped);
    }
    // Only the first sighting was new; the tally charged stake exactly once.
    assert_eq!(vendored_a.stake(), 5);

    // Second distinct hash still fits: budget was charged once, not per vote.
    let outcome = bm.add(
        voter,
        h(0xB1),
        5,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.counted && !outcome.hash_capped);
    // Third distinct hash is capped.
    assert!(
        bm.add(
            voter,
            h(0xC1),
            5,
            duplicate_threshold,
            supermajority_threshold
        )
        .hash_capped
    );
}

#[test]
fn per_hash_crossing_is_one_shot_against_the_slot_latch() {
    // After hash A crosses 52%, later A votes never re-fire (vendored per-hash
    // tracker agrees), while a second DISTINCT hash crossing reports a
    // per-hash event even though the slot-level latch stays with A.
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;

    let mut vendored_a = VoteStakeTracker::default();
    let mut vendored_b = VoteStakeTracker::default();
    let mut bm = SlotConfirm::default();
    let (hash_a, hash_b) = (h(0xA1), h(0xB1));

    let (crossed, _) = vendored_a.add_vote_pubkey(
        pk(1),
        53,
        total,
        &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
    );
    assert!(crossed[1] && !crossed[0]);
    let outcome = bm.add(
        pk(1),
        hash_a,
        53,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert!(outcome.newly_confirmed);
    assert_eq!(outcome.newly_duplicate_crossed, Some(hash_a));

    let (crossed, _) = vendored_a.add_vote_pubkey(
        pk(2),
        10,
        total,
        &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
    );
    assert!(!crossed[0] && !crossed[1], "one-shot per hash");
    let outcome = bm.add(
        pk(2),
        hash_a,
        10,
        duplicate_threshold,
        supermajority_threshold,
    );
    assert_eq!(outcome.newly_duplicate_crossed, None);

    let (crossed, _) = vendored_b.add_vote_pubkey(
        pk(3),
        53,
        total,
        &[SUPERMAJORITY_THRESHOLD, DUPLICATE_THRESHOLD],
    );
    assert!(crossed[1], "B's own tracker crosses 52%");
    let outcome = bm.add(
        pk(3),
        hash_b,
        53,
        duplicate_threshold,
        supermajority_threshold,
    );
    // Per-hash event fires; the slot latch does NOT move off A.
    assert_eq!(outcome.newly_duplicate_crossed, Some(hash_b));
    assert!(!outcome.newly_confirmed);
    assert_eq!(bm.confirmed(), Some(hash_a));
}

#[test]
fn floor_boundary_parity_for_a_two_hash_stream() {
    // Stakes land each hash's cumulative stake EXACTLY on both cutoffs before
    // crossing them (26+26=52, +1=53, +13=66, +1=67 with total 100): the
    // pinned floor `old <= cutoff < new` must agree with the vendored tracker
    // vote-for-vote on both hashes — cutoff-equal stakes never cross and the
    // first strictly-greater stake does, from old == cutoff.
    let total: u64 = 100;
    let duplicate_threshold = (total as f64 * DUPLICATE_THRESHOLD) as u64;
    let supermajority_threshold = (total as f64 * SUPERMAJORITY_THRESHOLD) as u64;
    assert_eq!((duplicate_threshold, supermajority_threshold), (52, 66));
    let stakes = [26, 26, 1, 13, 1];

    let mut vendored = PerHashVendored {
        a: VoteStakeTracker::default(),
        b: VoteStakeTracker::default(),
    };
    let mut bm = SlotConfirm::default();
    let (hash_a, hash_b) = (h(0xA1), h(0xB1));

    for (i, &stake) in stakes.iter().enumerate() {
        for (hash, hash_value, voter_base) in [(0xA1, hash_a, 1u8), (0xB1, hash_b, 21u8)] {
            let (sup, dup, is_new) = vendored.add(hash, pk(voter_base + i as u8), stake, total);
            let outcome = bm.add(
                pk(voter_base + i as u8),
                hash_value,
                stake,
                duplicate_threshold,
                supermajority_threshold,
            );
            assert!(is_new && outcome.counted && !outcome.hash_capped);
            assert_eq!(
                outcome.newly_duplicate_crossed,
                dup.then_some(hash_value),
                "hash {hash:#04x} vote {i} duplicate crossing"
            );
            assert_eq!(
                outcome.newly_optimistic_crossed,
                sup.then_some(hash_value),
                "hash {hash:#04x} vote {i} supermajority crossing"
            );
        }
    }

    // Both hashes crossed both cutoffs exactly once, one vote after standing
    // exactly on each floor; the latches hold the first hash.
    assert_eq!(bm.confirmed(), Some(hash_a));
    assert_eq!(bm.optimistically_confirmed(), Some(hash_a));
}
