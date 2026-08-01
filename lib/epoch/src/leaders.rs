//! Build the cluster's leader schedule from the snapshot manifest's *frozen*
//! epoch stakes (the exact `(vote, stake, vote_account)` distribution the cluster
//! used), and translate it into the `SlotPubkeys` map `verify_shreds` consumes.

use std::{collections::HashMap, sync::Arc};

use solana_account::AccountSharedData;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
// agave 4.1 moved NUM_CONSECUTIVE_LEADER_SLOTS out of solana-clock into
// solana-leader-schedule and retyped it as NonZeroUsize.
use solana_leader_schedule::{LeaderSchedule, NUM_CONSECUTIVE_LEADER_SLOTS};
use solana_nohash_hasher::BuildNoHashHasher;
use solana_pubkey::Pubkey;
use solana_vote::vote_account::{VoteAccount, VoteAccountsHashMap};
use thiserror::Error;

use crate::{
    EpochExecutionData, EpochStakeContext, EpochStakeRecord,
    artifacts::{EpochArtifact, artifact_identity},
};

/// Absolute slot to leader identity map consumed by shred signature verification.
pub type SlotPubkeys = HashMap<Slot, Pubkey, BuildNoHashHasher<Slot>>;

#[derive(Debug, Error)]
pub enum BuildError {
    #[error(
        "no vote account had non-zero effective stake at epoch {0}; \
         leader schedule cannot be built"
    )]
    EmptyStakeMap(Epoch),
    #[error("nonzero-stake vote account {vote_pubkey} is malformed at epoch {epoch}: {reason}")]
    MalformedVoteAccount {
        epoch: Epoch,
        vote_pubkey: Pubkey,
        reason: String,
    },
    #[error(
        "total effective stake overflows u64 at epoch {epoch} while adding {stake} for vote \
         account {vote_pubkey} to {accumulated}"
    )]
    TotalStakeOverflow {
        epoch: Epoch,
        vote_pubkey: Pubkey,
        accumulated: u64,
        stake: u64,
    },
}

#[derive(Debug)]
pub struct LeaderScheduleStats {
    pub vote_accounts_in_store: usize,
    pub vote_accounts_with_stake: usize,
    pub total_effective_stake: u64,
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
    let mut total = 0u64;
    for (vote_pubkey, stake, account) in vote_stakes {
        if *stake == 0 {
            continue;
        }
        let vote_account = VoteAccount::try_from(account.clone()).map_err(|error| {
            BuildError::MalformedVoteAccount {
                epoch,
                vote_pubkey: *vote_pubkey,
                reason: format!("{error:?}"),
            }
        })?;
        total = total
            .checked_add(*stake)
            .ok_or(BuildError::TotalStakeOverflow {
                epoch,
                vote_pubkey: *vote_pubkey,
                accumulated: total,
                stake: *stake,
            })?;
        map.insert(*vote_pubkey, (*stake, vote_account));
    }

    if map.is_empty() {
        return Err(BuildError::EmptyStakeMap(epoch));
    }

    let stats = LeaderScheduleStats {
        vote_accounts_in_store: vote_stakes.len(),
        vote_accounts_with_stake: map.len(),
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

pub fn stake_records_for_epoch(
    epoch: Epoch,
    vote_stakes: &[(Pubkey, u64, AccountSharedData)],
) -> Result<Vec<EpochStakeRecord>, String> {
    vote_stakes
        .iter()
        .filter(|(_, stake, _)| *stake != 0)
        .map(|(vote_pubkey, stake, account)| {
            let vote_account = VoteAccount::try_from(account.clone()).map_err(|error| {
                format!("epoch {epoch} vote account {vote_pubkey} is invalid: {error:?}")
            })?;
            let authorized_voter = vote_account
                .vote_state_view()
                .get_authorized_voter(epoch)
                .copied()
                .ok_or_else(|| {
                    format!(
                        "epoch {epoch} positive-stake vote account {vote_pubkey} has no \
                         authorized voter"
                    )
                })?;
            Ok(EpochStakeRecord {
                vote_pubkey: *vote_pubkey,
                stake: *stake,
                authorized_voter,
            })
        })
        .collect()
}

pub fn authorized_voters_for_epoch(
    epoch: Epoch,
    vote_stakes: &[(Pubkey, u64, AccountSharedData)],
) -> Result<HashMap<Pubkey, Pubkey>, String> {
    Ok(stake_records_for_epoch(epoch, vote_stakes)?
        .into_iter()
        .map(|record| (record.vote_pubkey, record.authorized_voter))
        .collect())
}

/// Build the complete immutable execution DTO once so replay, the oracle, and
/// shred sigverify all consume values derived from the same frozen rows.
pub fn execution_data(
    epoch: Epoch,
    epoch_schedule: &EpochSchedule,
    vote_stakes: &[(Pubkey, u64, AccountSharedData)],
) -> Result<EpochExecutionData, String> {
    let artifact = EpochArtifact::new(epoch, vote_stakes.to_vec());
    let artifact_identity = artifact_identity(&artifact)?;
    let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);
    let (schedule, stats) = build_from_epoch_stakes(epoch, slots_per_epoch, vote_stakes)
        .map_err(|error| format!("build epoch {epoch} leader schedule: {error}"))?;
    let records = stake_records_for_epoch(epoch, vote_stakes)?;
    let stakes = Arc::new(
        EpochStakeContext::new(epoch, records)
            .map_err(|error| format!("build epoch {epoch} stake context: {error}"))?,
    );
    if stakes.total_stake().get() != stats.total_effective_stake {
        return Err(format!(
            "epoch {epoch} context total {} != leader total {}",
            stakes.total_stake(),
            stats.total_effective_stake,
        ));
    }
    let start = epoch_schedule.get_first_slot_in_epoch(epoch);
    let end = start.saturating_add(slots_per_epoch);
    Ok(EpochExecutionData {
        epoch,
        artifact_identity,
        stakes,
        vote_accounts: Arc::new(
            vote_stakes
                .iter()
                .map(|(pubkey, _, account)| (*pubkey, account.clone()))
                .collect(),
        ),
        leaders: Arc::new(slot_leaders_for_range(
            &schedule,
            epoch_schedule,
            epoch,
            start,
            end,
        )),
        shred_leaders: Arc::new(slot_pubkeys_for_range(
            &schedule,
            epoch_schedule,
            epoch,
            start,
            end,
        )),
    })
}

/// Re-derive every published execution view from the canonical artifact and
/// reject a caller-provided DTO that agrees only on stake totals/fingerprint.
pub fn validate_execution_data(
    artifact: &EpochArtifact,
    epoch_schedule: &EpochSchedule,
    supplied: &EpochExecutionData,
) -> Result<EpochExecutionData, String> {
    let canonical = execution_data(artifact.epoch, epoch_schedule, &artifact.vote_stakes)?;
    if supplied.epoch != canonical.epoch
        || supplied.artifact_identity != canonical.artifact_identity
        || supplied.stakes.fingerprint() != canonical.stakes.fingerprint()
        || supplied.vote_accounts.as_ref() != canonical.vote_accounts.as_ref()
        || supplied.leaders.as_ref() != canonical.leaders.as_ref()
        || supplied.shred_leaders.as_ref() != canonical.shred_leaders.as_ref()
    {
        return Err(format!(
            "epoch {} execution data does not match canonical artifact identity and derived maps",
            artifact.epoch
        ));
    }
    Ok(canonical)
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

/// As [`slot_pubkeys_for_range`], but keeps the full [`SlotLeader`] (identity
/// AND vote address) per slot — the replay fee path needs the leader's vote
/// address for SIMD-0232's block-revenue-collector lookup (agave
/// `Bank::deposit_or_burn_fee` reads `self.leader.vote_address`,
/// fee_distribution.rs:127-147).
pub fn slot_leaders_for_range(
    schedule: &LeaderSchedule,
    epoch_schedule: &EpochSchedule,
    epoch: Epoch,
    start_slot: Slot,
    end_slot: Slot,
) -> std::collections::HashMap<Slot, solana_leader_schedule::SlotLeader> {
    let epoch_start = epoch_schedule.get_first_slot_in_epoch(epoch);
    let epoch_end = epoch_start.saturating_add(epoch_schedule.get_slots_in_epoch(epoch));
    let lo = start_slot.max(epoch_start);
    let hi = end_slot.min(epoch_end);
    let num_slots = schedule.num_slots();
    let mut map = std::collections::HashMap::with_capacity(hi.saturating_sub(lo) as usize);
    for slot in lo..hi {
        let idx = (slot - epoch_start) as usize;
        if idx < num_slots {
            map.insert(slot, schedule.get_slot_leader_at_index(idx));
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_clock::Clock;
    use solana_vote_interface::state::{VoteInit, VoteStateV3, VoteStateVersions};

    fn vote_account(node_pubkey: Pubkey) -> AccountSharedData {
        let vote_state = VoteStateV3::new(
            &VoteInit {
                node_pubkey,
                authorized_voter: Pubkey::new_unique(),
                authorized_withdrawer: Pubkey::new_unique(),
                commission: 7,
            },
            &Clock::default(),
        );
        let versioned = VoteStateVersions::new_v3(vote_state);
        let mut data = vec![0; VoteStateV3::size_of()];
        VoteStateV3::serialize(&versioned, &mut data).unwrap();
        let mut account = AccountSharedData::new(
            1,
            VoteStateV3::size_of(),
            &solana_vote_interface::program::id(),
        );
        account.set_data_from_slice(&data);
        account
    }

    #[test]
    fn malformed_nonzero_stake_vote_account_is_an_error() {
        let vote_pubkey = Pubkey::new_unique();
        let result =
            build_from_epoch_stakes(7, 32, &[(vote_pubkey, 1, AccountSharedData::default())]);

        assert!(matches!(
            result,
            Err(BuildError::MalformedVoteAccount {
                epoch: 7,
                vote_pubkey: rejected,
                ..
            }) if rejected == vote_pubkey
        ));
    }

    #[test]
    fn malformed_zero_stake_vote_account_is_skipped() {
        let result = build_from_epoch_stakes(
            7,
            32,
            &[(Pubkey::new_unique(), 0, AccountSharedData::default())],
        );

        assert!(matches!(result, Err(BuildError::EmptyStakeMap(7))));
    }

    #[test]
    fn derivation_returns_epoch_owned_identity_and_full_leader_maps() {
        let node = Pubkey::new_unique();
        let vote = Pubkey::new_unique();
        let epoch_schedule = EpochSchedule::custom(32, 32, false);
        let (schedule, stats) =
            build_from_epoch_stakes(2, 32, &[(vote, 42, vote_account(node))]).unwrap();
        let identities: SlotPubkeys = slot_pubkeys_for_range(&schedule, &epoch_schedule, 2, 64, 96);
        let leaders = slot_leaders_for_range(&schedule, &epoch_schedule, 2, 64, 96);

        assert_eq!(stats.total_effective_stake, 42);
        assert_eq!(identities.len(), 32);
        assert!(identities.values().all(|identity| *identity == node));
        assert!(
            leaders
                .values()
                .all(|leader| { leader.id == node && leader.vote_address == vote })
        );
    }

    #[test]
    fn canonical_artifact_validation_rejects_same_stake_map_conflicts() {
        let epoch = 2;
        let schedule = EpochSchedule::custom(32, 32, false);
        let vote = Pubkey::new_unique();
        let artifact =
            EpochArtifact::new(epoch, vec![(vote, 42, vote_account(Pubkey::new_unique()))]);
        let canonical = execution_data(epoch, &schedule, &artifact.vote_stakes).unwrap();

        let mut wrong_vote_accounts = canonical.clone();
        Arc::make_mut(&mut wrong_vote_accounts.vote_accounts)
            .insert(vote, vote_account(Pubkey::new_unique()));
        assert!(validate_execution_data(&artifact, &schedule, &wrong_vote_accounts).is_err());

        let mut wrong_full_leaders = canonical.clone();
        let slot = *wrong_full_leaders.leaders.keys().next().unwrap();
        Arc::make_mut(&mut wrong_full_leaders.leaders)
            .get_mut(&slot)
            .unwrap()
            .id = Pubkey::new_unique();
        assert!(validate_execution_data(&artifact, &schedule, &wrong_full_leaders).is_err());

        let mut wrong_shred_leaders = canonical.clone();
        Arc::make_mut(&mut wrong_shred_leaders.shred_leaders).insert(slot, Pubkey::new_unique());
        assert!(validate_execution_data(&artifact, &schedule, &wrong_shred_leaders).is_err());
        assert!(validate_execution_data(&artifact, &schedule, &canonical).is_ok());
    }
}
