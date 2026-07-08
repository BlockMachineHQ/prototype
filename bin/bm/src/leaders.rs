//! Build the cluster's leader schedule from the snapshot manifest's *frozen*
//! epoch stakes (the exact `(vote, stake, vote_account)` distribution the cluster
//! used), and translate it into the `SlotPubkeys` map `verify_shreds` consumes.

use std::collections::HashMap;

use solana_account::AccountSharedData;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
// agave 4.1 moved NUM_CONSECUTIVE_LEADER_SLOTS out of solana-clock into
// solana-leader-schedule and retyped it as NonZeroUsize.
use solana_leader_schedule::{LeaderSchedule, NUM_CONSECUTIVE_LEADER_SLOTS};
use solana_ledger::sigverify_shreds::SlotPubkeys;
use solana_nohash_hasher::BuildNoHashHasher;
use solana_pubkey::Pubkey;
use solana_vote::vote_account::{VoteAccount, VoteAccountsHashMap};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BuildError {
    #[error(
        "no vote account had non-zero effective stake at epoch {0}; \
         leader schedule cannot be built"
    )]
    EmptyStakeMap(Epoch),
}

#[derive(Debug)]
pub struct LeaderScheduleStats {
    pub stake_accounts_walked: usize,
    pub stake_accounts_decoded: usize,
    pub vote_accounts_in_store: usize,
    pub vote_accounts_with_stake: usize,
    pub vote_accounts_rejected: usize,
    pub total_effective_stake: u128,
    pub slots_per_epoch: u64,
}

/// Build a `(LeaderSchedule, stats)` from the cluster's *frozen* epoch stakes
/// (parsed out of the snapshot manifest), keyed by vote pubkey and valued by
/// `(stake, vote_account)`. This uses the exact distribution the cluster used to
/// compute the schedule — no live-stake recomputation, no warmup/cooldown
/// approximation — so the resulting schedule matches the network and shreds
/// verify. `vote_stakes` is `(vote_pubkey, stake, vote_account)`.
pub fn build_from_epoch_stakes(
    epoch: Epoch,
    slots_per_epoch: u64,
    vote_stakes: &[(Pubkey, u64, AccountSharedData)],
) -> Result<(LeaderSchedule, LeaderScheduleStats), BuildError> {
    let mut map: VoteAccountsHashMap = HashMap::with_capacity(vote_stakes.len());
    let mut total: u128 = 0;
    let mut rejected = 0usize;
    for (vote_pubkey, stake, account) in vote_stakes {
        if *stake == 0 {
            continue;
        }
        match VoteAccount::try_from(account.clone()) {
            Ok(va) => {
                total = total.saturating_add(*stake as u128);
                map.insert(*vote_pubkey, (*stake, va));
            }
            Err(_) => rejected += 1,
        }
    }

    if map.is_empty() {
        return Err(BuildError::EmptyStakeMap(epoch));
    }

    let stats = LeaderScheduleStats {
        stake_accounts_walked: 0,
        stake_accounts_decoded: 0,
        vote_accounts_in_store: vote_stakes.len(),
        vote_accounts_with_stake: map.len(),
        vote_accounts_rejected: rejected,
        total_effective_stake: total,
        slots_per_epoch,
    };
    let schedule = LeaderSchedule::new(
        &map,
        epoch,
        slots_per_epoch as usize,
        NUM_CONSECUTIVE_LEADER_SLOTS,
    );
    Ok((schedule, stats))
}

/// Translate a [`LeaderSchedule`] into the [`SlotPubkeys`] map shape that
/// `verify_shreds` consumes — keyed by absolute slot, valued by the
/// leader's identity pubkey. Range is half-open `[start_slot, end_slot)`
/// and gets clamped to the schedule's epoch.
pub fn slot_pubkeys_for_range(
    schedule: &LeaderSchedule,
    epoch_schedule: &EpochSchedule,
    epoch: Epoch,
    start_slot: Slot,
    end_slot: Slot,
) -> SlotPubkeys {
    let epoch_start = epoch_schedule.get_first_slot_in_epoch(epoch);
    let epoch_end = epoch_start.saturating_add(epoch_schedule.get_slots_in_epoch(epoch));

    let lo = start_slot.max(epoch_start);
    let hi = end_slot.min(epoch_end);

    // agave 4.1 replaced the `&[SlotLeader]` slice with an iterator + indexed
    // accessors; `get_slot_leader_at_index` already expands the `repeat` factor,
    // matching the old per-slot slice semantics. Guard on `num_slots` since the
    // accessor wraps modulo the schedule length.
    let num_slots = schedule.num_slots();
    let mut map: SlotPubkeys = SlotPubkeys::with_capacity_and_hasher(
        hi.saturating_sub(lo) as usize,
        BuildNoHashHasher::default(),
    );
    for slot in lo..hi {
        let idx = (slot - epoch_start) as usize;
        if idx < num_slots {
            map.insert(slot, schedule.get_slot_leader_at_index(idx).id);
        }
    }
    map
}
