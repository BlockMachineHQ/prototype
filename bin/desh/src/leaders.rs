//! Build a `SlotPubkeys` map from raw stake + vote accounts fetched over
//! the snapshot wire protocol. Mirrors the logic in `bm-replay`'s
//! leader_schedule module (Spike #12) but reads from a pair of
//! `Vec<(Pubkey, AccountSharedData)>` instead of a live `AccountStore`,
//! which lets `bin/desh` skip the SVM stack entirely.
//!
//! v0 approximation matches bm-replay: warmup/cooldown ignored,
//! `Delegation::stake` used directly when the target epoch falls inside
//! the account's `[activation_epoch, deactivation_epoch)` window. Cost
//! of the approximation is a small number of mis-attributed leader slots
//! on warmup/cooldown edges, manifesting as recoverable sigverify
//! failures.

use std::collections::HashMap;

use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::{Clock, Epoch, NUM_CONSECUTIVE_LEADER_SLOTS, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_leader_schedule::LeaderSchedule;
use solana_ledger::sigverify_shreds::SlotPubkeys;
use solana_nohash_hasher::BuildNoHashHasher;
use solana_pubkey::Pubkey;
use solana_stake_interface::state::{Delegation, StakeStateV2};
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

/// Build a `(LeaderSchedule, stats)` pair for `clock.epoch`. Stake/vote
/// accounts come pre-fetched from the snapshot server.
pub fn build(
    clock: &Clock,
    epoch_schedule: &EpochSchedule,
    stake_accounts: &[(Pubkey, AccountSharedData)],
    vote_accounts: &[(Pubkey, AccountSharedData)],
) -> Result<(LeaderSchedule, LeaderScheduleStats), BuildError> {
    let epoch = clock.epoch;
    let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);

    let mut stake_per_voter: HashMap<Pubkey, u64> = HashMap::new();
    let mut decoded = 0usize;
    for (_pk, account) in stake_accounts {
        if let Ok(state) = bincode::deserialize::<StakeStateV2>(account.data()) {
            decoded += 1;
            if let Some(delegation) = state.delegation() {
                let effective = effective_stake_approx(&delegation, epoch);
                if effective > 0 {
                    *stake_per_voter.entry(delegation.voter_pubkey).or_insert(0) += effective;
                }
            }
        }
    }

    let mut vote_lookup: HashMap<Pubkey, AccountSharedData> = HashMap::with_capacity(vote_accounts.len());
    for (pk, account) in vote_accounts {
        vote_lookup.insert(*pk, account.clone());
    }

    let mut map: VoteAccountsHashMap = HashMap::with_capacity(stake_per_voter.len());
    let mut total: u128 = 0;
    let mut rejected = 0usize;
    for (vote_pubkey, stake) in stake_per_voter {
        let Some(account) = vote_lookup.remove(&vote_pubkey) else {
            // Stake delegated to a vote pubkey not in the snapshot.
            rejected += 1;
            continue;
        };
        match VoteAccount::try_from(account) {
            Ok(va) => {
                total = total.saturating_add(stake as u128);
                map.insert(vote_pubkey, (stake, va));
            }
            Err(_) => rejected += 1,
        }
    }

    if map.is_empty() {
        return Err(BuildError::EmptyStakeMap(epoch));
    }

    let stats = LeaderScheduleStats {
        stake_accounts_walked: stake_accounts.len(),
        stake_accounts_decoded: decoded,
        vote_accounts_in_store: vote_accounts.len(),
        vote_accounts_with_stake: map.len(),
        vote_accounts_rejected: rejected,
        total_effective_stake: total,
        slots_per_epoch,
    };
    let schedule = LeaderSchedule::new(&map, epoch, slots_per_epoch, NUM_CONSECUTIVE_LEADER_SLOTS);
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

    let leaders = schedule.get_slot_leaders();
    let mut map: SlotPubkeys = SlotPubkeys::with_capacity_and_hasher(
        hi.saturating_sub(lo) as usize,
        BuildNoHashHasher::default(),
    );
    for slot in lo..hi {
        let idx = (slot - epoch_start) as usize;
        if let Some(leader) = leaders.get(idx) {
            map.insert(slot, leader.id);
        }
    }
    map
}

fn effective_stake_approx(d: &Delegation, epoch: Epoch) -> u64 {
    if d.is_bootstrap() {
        return d.stake;
    }
    if epoch >= d.activation_epoch && epoch < d.deactivation_epoch {
        d.stake
    } else {
        0
    }
}
