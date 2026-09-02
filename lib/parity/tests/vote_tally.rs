//! Algorithm-tier differential for the two-threshold distinct-voter tally:
//! bm's `SlotConfirm` (52% duplicate + >2/3 supermajority latches, the
//! confirmation-tracker source) against the vendored pinned-Agave
//! `VoteStakeTracker::add_vote_pubkey` with `[SUPERMAJORITY_THRESHOLD,
//! DUPLICATE_THRESHOLD]` — the exact call shape agave's
//! `track_optimistic_confirmation_vote` uses. Both must report the same
//! first-crossing vote index for each threshold under heterogeneous stakes,
//! and a stake stream that never crosses must stay silent on both sides.

use bm_parity::vendored::vote_stake_tracker::VoteStakeTracker;
use bm_shred::vote_tally::{DUPLICATE_THRESHOLD, SUPERMAJORITY_THRESHOLD, SlotConfirm};
use solana_hash::Hash;
use solana_pubkey::Pubkey;

fn pk(b: u8) -> Pubkey {
    Pubkey::new_from_array([b; 32])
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
