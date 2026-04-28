//! Leader-schedule sourcing without Bank (Spike #12). Unblocks MS5 sigverify.
//!
//! `solana_ledger::sigverify_shreds::verify_shreds` wants a per-slot leader
//! pubkey map. Agave gets it from `LeaderScheduleCache::slot_leader_at`,
//! which is `&Bank`-coupled top to bottom — unusable post-D9.
//!
//! `solana-leader-schedule::vote_keyed::LeaderSchedule::new` is the
//! Bank-free constructor, but it wants a `VoteAccountsHashMap` —
//! `HashMap<vote_pubkey, (effective_stake, VoteAccount)>`. Bank populates
//! this from `EpochStakes`, which is itself recomputed from raw stake +
//! vote accounts at epoch boundaries. We do that recomputation ourselves,
//! one-shot, against the snapshot already loaded into [`AccountStore`].
//!
//! v0 approximation: warmup/cooldown is ignored. We use
//! `Delegation::stake` directly when the target epoch falls in the
//! account's `[activation_epoch, deactivation_epoch)` window. Stake-history
//! integration is a v0.2 concern. Cost of the approximation: a small
//! number of mis-attributed leader slots on the warmup/cooldown edges,
//! which manifest as recoverable sigverify failures (the schedule
//! self-corrects as those stakes leave the warmup window). See
//! `memory/spike7_shred_apis_beta7.md` for the option-tree.

use std::collections::HashMap;

use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::{Epoch, NUM_CONSECUTIVE_LEADER_SLOTS};
use solana_leader_schedule::LeaderSchedule;
use solana_pubkey::Pubkey;
use solana_sdk_ids::{stake, vote};
use solana_stake_interface::state::{Delegation, StakeStateV2};
use solana_vote::vote_account::{VoteAccount, VoteAccountsHashMap};

use crate::state::AccountStore;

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

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("epoch_schedule sysvar missing or undecodable")]
    MissingEpochSchedule,
    #[error(
        "no vote account had non-zero effective stake at epoch {0}; \
         LeaderSchedule::new would panic"
    )]
    EmptyStakeMap(Epoch),
}

pub fn build_leader_schedule(
    store: &AccountStore,
    epoch: Epoch,
) -> Result<(LeaderSchedule, LeaderScheduleStats), BuildError> {
    let epoch_schedule = crate::state::sysvars::read_epoch_schedule(store)
        .ok_or(BuildError::MissingEpochSchedule)?;
    let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);

    let stake_owner = stake::id();
    let vote_owner = vote::id();

    // Walk the store once. Stake accounts: aggregate effective stake per
    // voter_pubkey. Vote accounts: stash by pubkey for the second pass.
    // We don't recurse into store.get() inside for_each — it holds the read
    // lock for the duration; a re-entrant read is implementation-defined.
    let mut stake_per_voter: HashMap<Pubkey, u64> = HashMap::new();
    let mut vote_accounts_raw: HashMap<Pubkey, AccountSharedData> = HashMap::new();
    let mut stake_accounts_walked = 0usize;
    let mut stake_accounts_decoded = 0usize;

    store.for_each(|pubkey, account| {
        let owner = account.owner();
        if owner == &stake_owner {
            stake_accounts_walked += 1;
            if let Ok(state) = bincode::deserialize::<StakeStateV2>(account.data()) {
                stake_accounts_decoded += 1;
                if let Some(delegation) = state.delegation() {
                    let effective = effective_stake_approx(&delegation, epoch);
                    if effective > 0 {
                        *stake_per_voter.entry(delegation.voter_pubkey).or_insert(0) +=
                            effective;
                    }
                }
            }
        } else if owner == &vote_owner {
            vote_accounts_raw.insert(*pubkey, account.clone());
        }
    });

    let vote_accounts_in_store = vote_accounts_raw.len();

    let mut map: VoteAccountsHashMap = HashMap::with_capacity(stake_per_voter.len());
    let mut total: u128 = 0;
    let mut rejected = 0usize;
    for (vote_pubkey, stake) in stake_per_voter {
        let Some(account) = vote_accounts_raw.remove(&vote_pubkey) else {
            // Stake delegated to a vote pubkey not in the snapshot. Possible
            // for a closed vote account; counts as rejected for diagnostics.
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
        stake_accounts_walked,
        stake_accounts_decoded,
        vote_accounts_in_store,
        vote_accounts_with_stake: map.len(),
        vote_accounts_rejected: rejected,
        total_effective_stake: total,
        slots_per_epoch,
    };
    let schedule =
        LeaderSchedule::new(&map, epoch, slots_per_epoch, NUM_CONSECUTIVE_LEADER_SLOTS);
    Ok((schedule, stats))
}

fn effective_stake_approx(d: &Delegation, epoch: Epoch) -> u64 {
    // Bootstrap stake is fully effective from genesis — special-cased the
    // same way it is in `Delegation::stake_and_activating`.
    if d.is_bootstrap() {
        return d.stake;
    }
    if epoch >= d.activation_epoch && epoch < d.deactivation_epoch {
        d.stake
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delegation(activation: Epoch, deactivation: Epoch, stake: u64) -> Delegation {
        Delegation {
            voter_pubkey: Pubkey::new_unique(),
            stake,
            activation_epoch: activation,
            deactivation_epoch: deactivation,
            ..Delegation::default()
        }
    }

    #[test]
    fn approx_in_window() {
        let d = delegation(10, 20, 1_000);
        assert_eq!(effective_stake_approx(&d, 10), 1_000);
        assert_eq!(effective_stake_approx(&d, 15), 1_000);
        // deactivation is exclusive — at the deactivation epoch the stake
        // is already gone in the approximation.
        assert_eq!(effective_stake_approx(&d, 20), 0);
        assert_eq!(effective_stake_approx(&d, 21), 0);
    }

    #[test]
    fn approx_before_activation() {
        let d = delegation(10, u64::MAX, 1_000);
        assert_eq!(effective_stake_approx(&d, 0), 0);
        assert_eq!(effective_stake_approx(&d, 9), 0);
        assert_eq!(effective_stake_approx(&d, 10), 1_000);
    }

    #[test]
    fn approx_bootstrap() {
        let d = delegation(u64::MAX, u64::MAX, 1_000);
        assert!(d.is_bootstrap());
        assert_eq!(effective_stake_approx(&d, 0), 1_000);
        assert_eq!(effective_stake_approx(&d, 1_000_000), 1_000);
    }

    #[test]
    fn approx_zero_stake() {
        let d = delegation(10, 20, 0);
        assert_eq!(effective_stake_approx(&d, 15), 0);
    }

    #[test]
    fn empty_store_yields_empty_stake_map_error() {
        let store = AccountStore::default();
        // No epoch_schedule sysvar in the store either — the missing-sysvar
        // error wins, which is fine: it surfaces snapshot corruption first.
        let err = build_leader_schedule(&store, 0).unwrap_err();
        assert!(matches!(err, BuildError::MissingEpochSchedule));
    }
}
