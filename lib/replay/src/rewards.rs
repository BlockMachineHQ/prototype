//! Partitioned epoch rewards with native Agave Tower points, redemption and rent
//! adjustment. Driver initialization and epoch-transition Alpenglow guards keep
//! Tower as the supported mode, including active-plan restoration. The native
//! credit loop stops at the migration marker, unlike the former bm copy.
//! Borrowed calculation inputs are not persisted; reward-plan ownership and
//! checkpoint representation remain local. The observational tracer is disabled.
//!
//! The pure, offline-unit-tested math lives here; the orchestration that
//! consumes it (boundary begin + per-block distribution + the E2b commission
//! snapshot) is in `driver.rs` (`begin_partitioned_rewards` /
//! `distribute_partitioned_epoch_rewards`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use solana_clock::Epoch;
use solana_epoch_rewards_hasher::EpochRewardsHasher;
use solana_hash::Hash;
use solana_inflation::Inflation;
use solana_pubkey::Pubkey;
use solana_stake_interface::stake_history::StakeHistory;
use solana_stake_interface::state::{Stake, StakeStateV2};
use solana_vote::vote_state_view::VoteStateView;

pub use solana_runtime::inflation_rewards::{
    adjust_delegation_for_rent, delegation_may_need_adjustment,
    points::{CalculationEnvironment, DelegatedVoteState, PointValue},
};
use solana_runtime::inflation_rewards::{
    points::{InflationPointCalculationEvent, calculate_points_for_tower},
    redeem_rewards_for_tower,
};

/// Adaptation of pinned Agave `f03c7c3` partitioned_epoch_rewards::RewardCommission
/// and calculation::accumulate_lamports. This plan is boundary-local, not checkpoint
/// data. Native `commission_bps` is omitted: it feeds reward-history metadata,
/// which bm does not serve (analogous to the retained field on `StakeRewardItem`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RewardCommission {
    pub commission_lamports: u64,
    pub burned_lamports: u64,
    pub is_vote_account: bool,
}

impl RewardCommission {
    pub fn accumulate(&mut self, src: &Self) {
        match (src.is_vote_account, self.is_vote_account) {
            (false, true) => {
                self.burned_lamports = self
                    .burned_lamports
                    .saturating_add(src.commission_lamports)
                    .saturating_add(src.burned_lamports);
            }
            (true, false) => {
                self.is_vote_account = true;
                self.burned_lamports = self
                    .burned_lamports
                    .saturating_add(self.commission_lamports)
                    .saturating_add(src.burned_lamports);
                self.commission_lamports = src.commission_lamports;
            }
            _ => {
                self.commission_lamports = self
                    .commission_lamports
                    .saturating_add(src.commission_lamports);
                self.burned_lamports = self.burned_lamports.saturating_add(src.burned_lamports);
            }
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RewardCommissionAccounts {
    pub accounts: Vec<(Pubkey, solana_account::AccountSharedData)>,
    pub distributed_lamports: u64,
    pub distributed_to_incinerator_lamports: u64,
    pub burned_lamports: u64,
}

/// Pinned `Bank::load_and_reward_commission_accounts` in
/// runtime/src/bank/partitioned_epoch_rewards/calculation.rs. Load CURRENT accounts
/// after VAT mutations, then credit and validate using the fee-path collector adapter.
pub(crate) fn load_and_reward_commission_accounts<E>(
    commissions: &HashMap<Pubkey, RewardCommission>,
    custom_commission_collector: bool,
    reserved: &std::collections::HashSet<Pubkey>,
    rent: &solana_rent::Rent,
    relax_post_exec_min_balance_check: bool,
    mut load: impl FnMut(&Pubkey) -> Result<Option<solana_account::AccountSharedData>, E>,
) -> Result<RewardCommissionAccounts, E> {
    let mut result = RewardCommissionAccounts::default();
    for (pubkey, commission) in commissions {
        let account = load(pubkey)?;
        let account = if custom_commission_collector {
            account.unwrap_or_default()
        } else if let Some(account) = account {
            account
        } else {
            continue;
        };
        result.burned_lamports = result
            .burned_lamports
            .wrapping_add(commission.burned_lamports);
        match crate::fees::deposit_to_collector(
            pubkey,
            &account,
            commission.commission_lamports,
            commission.is_vote_account,
            reserved,
            rent,
            relax_post_exec_min_balance_check,
        ) {
            Ok(account) => {
                if !commission.is_vote_account && *pubkey == solana_sdk_ids::incinerator::id() {
                    result.distributed_to_incinerator_lamports = result
                        .distributed_to_incinerator_lamports
                        .wrapping_add(commission.commission_lamports);
                }
                result.distributed_lamports += commission.commission_lamports;
                result.accounts.push((*pubkey, account));
            }
            Err(_) => {
                result.burned_lamports = result
                    .burned_lamports
                    .wrapping_add(commission.commission_lamports)
            }
        }
    }
    result.distributed_lamports = result
        .distributed_lamports
        .checked_sub(result.distributed_to_incinerator_lamports)
        .expect("incinerator lamports must be a subset of all distributed lamports");
    Ok(result)
}

/// The outcome of redeeming one stake account's rewards.
pub struct RedeemedRewards {
    /// Staker portion (added to `delegation.stake`, paid at distribution).
    pub staker_rewards: u64,
    /// Voter portion (the vote account's commission, paid immediately).
    pub voter_rewards: u64,
    /// The post-reward `Stake` to store: `delegation.stake` advanced by the
    /// staker reward and `credits_observed` advanced to the vote's credits.
    pub stake: Stake,
}

/// Preserve bm's non-stake/no-credits omission; all other native errors are fatal.
/// Fresh and restored plans supply the actual feature flags in the environment.
pub fn redeem_rewards(
    stake_state: &StakeStateV2,
    voter_commission_bps: u16,
    vote_state: DelegatedVoteState,
    calculation_environment: CalculationEnvironment<'_>,
    current_lamports: u64,
    minimum_lamports: u64,
) -> Option<RedeemedRewards> {
    let StakeStateV2::Stake(_meta, stake, _flags) = stake_state else {
        return None;
    };
    match redeem_rewards_for_tower(
        *stake,
        voter_commission_bps,
        vote_state,
        calculation_environment,
        None::<fn(&InflationPointCalculationEvent)>,
        current_lamports,
        minimum_lamports,
    ) {
        Ok((staker_rewards, voter_rewards, stake)) => Some(RedeemedRewards {
            staker_rewards,
            voter_rewards,
            stake,
        }),
        Err(error)
            if error == solana_stake_interface::error::StakeError::NoCreditsToRedeem.into() =>
        {
            None
        }
        Err(error) => panic!("unexpected native Tower reward error: {error:?}"),
    }
}

/// Native Tower points, retaining bm's explicit zero for non-stake states.
pub fn calculate_points(
    stake_state: &StakeStateV2,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
) -> u128 {
    let StakeStateV2::Stake(..) = stake_state else {
        return 0;
    };
    calculate_points_for_tower(
        stake_state,
        vote_state,
        stake_history,
        new_rate_activation_epoch,
        use_fixed_point_stake_math,
    )
    .expect("native Tower points rejected a stake state")
}

/// The commission in basis points for the reward split, from a vote account —
/// pinned `Bank::redeem_delegation_rewards` in partitioned_epoch_rewards/calculation.rs.
/// When `commission_rate_in_basis_points` is
/// active use the bps directly; else the legacy percent (0-100) scaled ×100.
pub fn commission_bps(vote_state: &VoteStateView, commission_rate_in_basis_points: bool) -> u16 {
    if commission_rate_in_basis_points {
        vote_state.inflation_rewards_commission()
    } else {
        (vote_state.commission() as u16) * 100
    }
}

/// Commission precedence when `delay_commission_updates` is active — agave
/// `Bank::redeem_delegation_rewards` in partitioned_epoch_rewards/calculation.rs.
/// The reward split uses the commission from the
/// lagged epoch-stakes snapshot rather than the live vote account: prefer the
/// `snapshot`-epoch value (`snapshot_epoch_vote_accounts`), then the
/// `rewarded`-epoch value (`rewarded_epoch_vote_accounts`), then `live_bps` (a
/// vote account absent from both snapshots — e.g. created mid-epoch — legitimately
/// uses its live commission). All values are already-resolved `commission_bps`.
pub fn delayed_commission_bps(
    snapshot: &HashMap<Pubkey, u16>,
    rewarded: &HashMap<Pubkey, u16>,
    vote_pubkey: &Pubkey,
    live_bps: u16,
) -> u16 {
    snapshot
        .get(vote_pubkey)
        .or_else(|| rewarded.get(vote_pubkey))
        .copied()
        .unwrap_or(live_bps)
}

/// The epoch's total validator inflation reward pool, pinned
/// `Bank::calculate_epoch_inflation_rewards` (runtime/src/bank.rs):
/// `(validator_rate * capitalization as f64 * epoch_duration_in_years) as u64`
/// — the f64→u64 truncation is load-bearing. `slot_in_year` and
/// `epoch_duration_in_years` come from `Bank::slot_in_year_for_inflation` and
/// `Bank::epoch_duration_in_years` in that same source.
pub fn inflation_validator_rewards(
    inflation: &Inflation,
    capitalization: u64,
    slot_in_year: f64,
    epoch_duration_in_years: f64,
) -> u64 {
    let validator_rate = inflation.validator(slot_in_year);
    (validator_rate * capitalization as f64 * epoch_duration_in_years) as u64
}

/// `Bank::epoch_duration_in_years` (runtime/src/bank.rs): `slots_in_epoch /
/// slots_per_year_for_epoch`, where the caller passes the REWARDED EPOCH's
/// first-slot `slots_per_year` (`Bank::slots_per_year_for_epoch` in that source)
/// — that value changes across a slot-time transition.
pub fn epoch_duration_in_years(slots_in_epoch: u64, slots_per_year: f64) -> f64 {
    slots_in_epoch as f64 / slots_per_year
}

/// Adapter of pinned partitioned_epoch_rewards/epoch_rewards_hasher.rs
/// `hash_rewards_into_partitions`:
/// assign each stake reward (by pubkey) to one of `num_partitions` buckets via
/// the SDK `EpochRewardsHasher` (SipHasher13 seeded on `parent_blockhash`).
/// `indices[p]` holds the positions (into the caller's reward vec) landing in
/// partition `p`. The hasher is cloned per address so the seeded state is reused.
pub fn hash_rewards_into_partitions(
    stake_pubkeys: impl Iterator<Item = (usize, Pubkey)>,
    parent_blockhash: &Hash,
    num_partitions: usize,
) -> Vec<Vec<usize>> {
    let hasher = EpochRewardsHasher::new(num_partitions, parent_blockhash);
    let mut indices = vec![vec![]; num_partitions];
    for (i, stake_pubkey) in stake_pubkeys {
        let partition_index = hasher.clone().hash_address_to_partition(&stake_pubkey);
        indices[partition_index].push(i);
    }
    indices
}

/// Legacy (pre-slot-time-reduction) partitioned-rewards stores-per-block
/// budget — the mainnet-restored slot-0 value of the same name in agave
/// `SlotParams`. The EFFECTIVE per-boundary value is looked up from the
/// slot-parameter archive (`SlotParamsArchive::params_at_slot`), then
/// `SlotParams::partitioned_epoch_rewards_stake_account_stores_per_block`.
/// Pinned runtime/src/slot_params.rs owns all five timing regimes.
pub const STAKE_ACCOUNT_STORES_PER_BLOCK: u64 = 4096;

pub fn reward_distribution_num_blocks(
    num_rewards: usize,
    slots_per_epoch: u64,
    stores_per_block: u64,
) -> u64 {
    let num_chunks = (num_rewards as u64).div_ceil(stores_per_block);
    num_chunks.clamp(1, (slots_per_epoch / 10).max(1))
}

/// One stake account's computed reward, staged at the boundary and paid at its
/// partition's distribution block (pinned partitioned_epoch_rewards::PartitionedStakeReward).
pub struct StakeRewardItem {
    pub stake_pubkey: Pubkey,
    /// Post-reward `Stake` to store (delegation.stake + credits_observed advanced).
    pub new_stake: Stake,
    /// Lamports added to the account at distribution.
    pub stake_reward: u64,
    /// Vote commission bps. Mirrors pinned `PartitionedStakeReward::inflation`'s
    /// `InflationReward::commission_bps` field; in
    /// agave it only feeds `RewardInfo` (RPC block-rewards history), which bm
    /// doesn't serve — kept for struct-shape parity with the port source.
    #[allow(dead_code)]
    pub commission_bps: Option<u16>,
}

/// The reward-distribution state carried across the blocks of a new epoch —
/// agave `EpochRewardStatus` (`Inactive` between epochs; `Active` while a
/// boundary's partitioned rewards are being paid out block-by-block).
#[derive(Clone)]
pub enum RewardStatus {
    Inactive,
    Active(ActiveRewards),
}

#[derive(Clone)]
pub struct ActiveRewards {
    pub plan: Arc<RewardPlan>,
    pub distributed_rewards: u64,
}

impl std::ops::Deref for ActiveRewards {
    type Target = RewardPlan;

    fn deref(&self) -> &Self::Target {
        &self.plan
    }
}

/// Calculation payload is immutable and shared by descendants. Only distribution
/// progress belongs to a bank; lazily computed partition indices are identical
/// for every descendant of this plan.
pub struct RewardPlan {
    /// Block height at which distribution begins (calc block height + 1).
    pub distribution_starting_block_height: u64,
    /// SipHasher13 seed for partitioning (the boundary bank's last blockhash).
    pub parent_blockhash: Hash,
    pub num_partitions: usize,
    /// One entry per rewarded stake account (Some only — no `None` padding here).
    pub all_stake_rewards: Vec<StakeRewardItem>,
    /// Partition → indices into `all_stake_rewards`; computed lazily on the first
    /// distribution block (agave hashes then, from the sysvar's blockhash).
    pub partitions: OnceLock<Vec<Vec<usize>>>,
    pub total_points: u128,
    pub total_rewards: u64,
    pub(crate) retention: Mutex<Weak<crate::overlay::RetainedCharge>>,
}

impl RewardStatus {
    pub(crate) fn retain(
        &self,
        pin: &crate::overlay::PinnedOverlayReader,
    ) -> Result<Option<Arc<crate::overlay::RetainedCharge>>, crate::overlay::OverlayError> {
        if let Self::Active(active) = self {
            let mut charge = active.retention.lock().unwrap();
            if let Some(charge) = charge.upgrade() {
                return Ok(Some(charge));
            } else {
                // Include not-yet-materialized partition indices and Vec slack.
                let bytes = 1024u64
                    .saturating_add((active.all_stake_rewards.capacity() as u64).saturating_mul(
                        (size_of::<StakeRewardItem>() + 2 * size_of::<usize>()) as u64,
                    ))
                    .saturating_add((active.num_partitions as u64).saturating_mul(128));
                let lease = Arc::new(
                    pin.reserve_retained_as(crate::overlay::RetainedOwner::BankState, bytes)?,
                );
                *charge = Arc::downgrade(&lease);
                return Ok(Some(lease));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commission_accounts_match_pinned_collector_vectors() {
        use solana_account::{AccountSharedData, ReadableAccount};
        use solana_sdk_ids::{incinerator, native_loader, system_program, vote};
        let rent = solana_rent::Rent::default();
        let minimum = rent.minimum_balance(0);
        let reserved = std::collections::HashSet::from([native_loader::id(), system_program::id()]);
        let ordinary = Pubkey::new_unique();
        // Pinned calculation.rs tests: normal (zero/one), overflow, incinerator,
        // collector creation, invalid owner/reserved/rent, and relaxed rent.
        for (key, before, reward, own_vote, relax, credited) in [
            (
                ordinary,
                Some(AccountSharedData::new(1, 0, &vote::id())),
                0,
                true,
                false,
                true,
            ),
            (
                ordinary,
                Some(AccountSharedData::new(1, 0, &vote::id())),
                1,
                true,
                false,
                true,
            ),
            (
                ordinary,
                Some(AccountSharedData::new(u64::MAX, 0, &vote::id())),
                1,
                true,
                true,
                false,
            ),
            (
                incinerator::id(),
                Some(AccountSharedData::new(1, 0, &system_program::id())),
                100,
                false,
                false,
                true,
            ),
            (
                incinerator::id(),
                Some(AccountSharedData::new(1, 0, &vote::id())),
                100,
                false,
                true,
                false,
            ),
            (ordinary, None, minimum, false, false, true),
            (ordinary, None, minimum - 1, false, true, false),
            (ordinary, None, 0, false, true, false),
            (
                ordinary,
                Some(AccountSharedData::new(1, 0, &system_program::id())),
                1,
                false,
                false,
                false,
            ),
            (
                ordinary,
                Some(AccountSharedData::new(1, 0, &system_program::id())),
                1,
                false,
                true,
                true,
            ),
            (
                ordinary,
                Some(AccountSharedData::new(minimum, 0, &system_program::id())),
                0,
                false,
                false,
                true,
            ),
            (
                ordinary,
                Some(AccountSharedData::new(minimum, 0, &vote::id())),
                100,
                false,
                true,
                false,
            ),
            (native_loader::id(), None, minimum, false, true, false),
            (Pubkey::default(), None, minimum, false, true, false),
        ] {
            let commissions = HashMap::from([(
                key,
                RewardCommission {
                    commission_lamports: reward,
                    burned_lamports: 0,
                    is_vote_account: own_vote,
                },
            )]);
            let output = load_and_reward_commission_accounts(
                &commissions,
                true,
                &reserved,
                &rent,
                relax,
                |_| Ok::<_, ()>(before.clone()),
            )
            .unwrap();
            assert_eq!(
                output.accounts.len(),
                usize::from(credited),
                "key {key}, reward {reward}, own {own_vote}, relax {relax}"
            );
            assert_eq!(output.burned_lamports, if credited { 0 } else { reward });
            assert_eq!(
                output.distributed_lamports + output.distributed_to_incinerator_lamports,
                if credited { reward } else { 0 }
            );
            if credited {
                let expected = before.unwrap_or_default();
                assert_eq!(
                    output.accounts[0].1.lamports(),
                    expected.lamports() + reward
                );
                assert_eq!(output.accounts[0].1.data(), expected.data());
                assert_eq!(output.accounts[0].1.owner(), expected.owner());
                assert_eq!(output.accounts[0].1.rent_epoch(), expected.rent_epoch());
            }
            if key == incinerator::id() && credited {
                assert_eq!(output.distributed_to_incinerator_lamports, 100);
                assert_eq!(output.distributed_lamports, 0);
            }
        }
        let commissions = HashMap::from([(
            ordinary,
            RewardCommission {
                commission_lamports: minimum,
                burned_lamports: 9,
                is_vote_account: true,
            },
        )]);
        let legacy = load_and_reward_commission_accounts(
            &commissions,
            false,
            &reserved,
            &rent,
            false,
            |_| Ok::<_, ()>(None),
        )
        .unwrap();
        assert_eq!(
            legacy,
            RewardCommissionAccounts::default(),
            "legacy absence skips before counting burns"
        );
        assert_eq!(
            load_and_reward_commission_accounts(
                &commissions,
                true,
                &reserved,
                &rent,
                false,
                |_| Err::<Option<AccountSharedData>, _>("read failed")
            ),
            Err("read failed")
        );
    }

    #[test]
    fn commission_reload_matches_pinned_post_vat_balance() {
        use solana_account::{AccountSharedData, ReadableAccount};
        // Arithmetic from pinned calculation::tests::test_load_and_reward_commission_accounts_reflects_vat_burn.
        let burn = crate::slot_params::LEGACY_SLOT_PARAMS.vat_to_burn_per_epoch();
        let pre_burn = 10 * burn;
        let commission_lamports = 12_345;
        let key = Pubkey::new_unique();
        let plan = HashMap::from([(
            key,
            RewardCommission {
                commission_lamports,
                burned_lamports: 0,
                is_vote_account: true,
            },
        )]);
        let mut reads = 0;
        let paid = load_and_reward_commission_accounts(
            &plan,
            true,
            &Default::default(),
            &solana_rent::Rent::default(),
            true,
            |pubkey| {
                assert_eq!(*pubkey, key);
                reads += 1;
                Ok::<_, ()>(Some(AccountSharedData::new(
                    pre_burn - burn,
                    0,
                    &solana_sdk_ids::vote::id(),
                )))
            },
        )
        .unwrap();
        assert_eq!(reads, 1);
        assert_eq!(
            paid.accounts[0].1.lamports(),
            pre_burn - burn + commission_lamports
        );
        assert_eq!(paid.distributed_lamports, commission_lamports);
    }

    #[test]
    fn repeated_commissions_merge_before_rent_and_burn_foreign_vote_rewards_in_any_order() {
        let external = RewardCommission {
            commission_lamports: 50,
            burned_lamports: 0,
            is_vote_account: false,
        };
        let own = RewardCommission {
            commission_lamports: 100,
            burned_lamports: 0,
            is_vote_account: true,
        };
        for reverse in [false, true] {
            let (mut merged, other) = if reverse {
                (own.clone(), &external)
            } else {
                (external.clone(), &own)
            };
            merged.accumulate(other);
            assert_eq!(
                merged,
                RewardCommission {
                    commission_lamports: 100,
                    burned_lamports: 50,
                    is_vote_account: true
                }
            );
        }
        // A zero own-vote reward must still burn the external reward, not skip
        // the merge and subsequently credit a vote account as a system collector.
        let mut zero = external.clone();
        zero.accumulate(&RewardCommission {
            commission_lamports: 0,
            ..own
        });
        assert_eq!(zero.commission_lamports, 0);
        assert_eq!(zero.burned_lamports, 50);
        let rent = solana_rent::Rent::default();
        let minimum = rent.minimum_balance(0);
        let mut merged = RewardCommission {
            commission_lamports: minimum / 2,
            ..external.clone()
        };
        merged.accumulate(&RewardCommission {
            commission_lamports: minimum - minimum / 2,
            ..external
        });
        let key = Pubkey::new_unique();
        let output = load_and_reward_commission_accounts(
            &HashMap::from([(key, merged)]),
            true,
            &Default::default(),
            &rent,
            false,
            |_| Ok::<_, ()>(None),
        )
        .unwrap();
        assert_eq!(output.distributed_lamports, minimum);
        assert_eq!(output.accounts.len(), 1);
        assert_eq!(output.burned_lamports, 0);
    }
    use solana_stake_interface::{
        stake_flags::StakeFlags,
        stake_history::StakeHistoryEntry,
        state::{Delegation, Meta, StakeActivationStatus},
    };

    #[test]
    fn reward_stake_math_dispatch_selects_legacy_or_fixed_point_method() {
        let delegated_stake = 342_898_401_157_885_026;
        let stake_state = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: Delegation::new(&Pubkey::new_unique(), delegated_stake, 0),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        );
        let mut stake_history = StakeHistory::default();
        stake_history.add(
            0,
            StakeHistoryEntry {
                effective: 708_104_488_956_562_499,
                activating: 2_426_138_261_763_124_479,
                deactivating: 0,
            },
        );
        let vote_state = || DelegatedVoteState {
            credits: 1,
            epoch_credits_iter: Box::new(std::iter::once((1, 1, 0))),
        };

        let legacy_points =
            calculate_points(&stake_state, vote_state(), &stake_history, Some(0), false);
        let fixed_points =
            calculate_points(&stake_state, vote_state(), &stake_history, Some(0), true);
        assert_eq!(legacy_points, 9_007_199_253_579_466);
        assert_eq!(fixed_points, 9_007_199_253_579_461);

        let point_value = PointValue {
            rewards: 1,
            points: 1,
        };
        let legacy_redeemed = redeem_rewards(
            &stake_state,
            0,
            vote_state(),
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &point_value,
                stake_history: &stake_history,
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: false,
                use_fixed_point_stake_math: false,
            },
            u64::MAX,
            0,
        )
        .unwrap();
        let fixed_redeemed = redeem_rewards(
            &stake_state,
            0,
            vote_state(),
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &point_value,
                stake_history: &stake_history,
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: false,
                use_fixed_point_stake_math: true,
            },
            u64::MAX,
            0,
        )
        .unwrap();
        assert_eq!(u128::from(legacy_redeemed.staker_rewards), legacy_points);
        assert_eq!(u128::from(fixed_redeemed.staker_rewards), fixed_points);
    }

    // agave `commission_split` semantics: 0% → all to staker, 100% → all to
    // voter, else independent u128 splits with residual discarded.
    #[test]
    fn commission_split_endpoints() {
        for (bps, voter, staker) in [(0, 0, 1000), (10_000, 1000, 0), (20_000, 1000, 0)] {
            let redeemed = redeem_commission(bps, 1000).unwrap();
            assert_eq!(
                (redeemed.voter_rewards, redeemed.staker_rewards),
                (voter, staker)
            );
            assert_eq!(redeemed.stake.credits_observed, 1);
            assert_eq!(redeemed.stake.delegation.stake, 100 + staker);
        }
    }

    #[test]
    fn commission_split_discards_residual() {
        // 10% of 1005 = 100 (voter), 90% of 1005 = 904 (staker); the two
        // independent integer divisions drop the fractional remainder (sum 1004,
        // not 1005) — exactly agave's intentional behavior.
        let redeemed = redeem_commission(1000, 1005).unwrap();
        assert_eq!(
            (redeemed.voter_rewards, redeemed.staker_rewards),
            (100, 904)
        );
        assert_eq!(redeemed.stake.credits_observed, 1);
        assert_eq!(redeemed.stake.delegation.stake, 1004);
        assert!(
            redeem_commission(1000, 1).is_none(),
            "unfair split must not redeem"
        );
    }

    fn redeem_commission(bps: u16, rewards: u64) -> Option<RedeemedRewards> {
        redeem_rewards(
            &adjust_stake_state(100, 1_000).0,
            bps,
            DelegatedVoteState {
                credits: 1,
                epoch_credits_iter: Box::new(std::iter::once((1, 1, 0))),
            },
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &PointValue {
                    rewards,
                    points: 100,
                },
                stake_history: &StakeHistory::default(),
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: true,
                adjust_delegations_for_rent: false,
                use_fixed_point_stake_math: false,
            },
            1_000,
            0,
        )
    }

    #[test]
    fn tower_points_and_redemption_stop_at_migration_marker() {
        // Pinned votor-messages/src/migration.rs AG_MIGRATION_EPOCH_CREDIT.
        // Keep the wire fixture explicit without adding an Alpenglow dependency.
        let marker = (Epoch::MAX, u64::MAX, u64::MAX);
        let state = adjust_stake_state(100, 1_000).0;
        let history = StakeHistory::default();
        for fixed in [false, true] {
            for entries in [vec![(1, 5, 0), marker, (2, 9, 5)], vec![(1, 5, 0)]] {
                let vote = || DelegatedVoteState {
                    credits: 9,
                    epoch_credits_iter: Box::new(entries.iter().copied()),
                };
                assert_eq!(
                    calculate_points(&state, vote(), &history, Some(0), fixed),
                    500
                );
                let redeemed = redeem_rewards(
                    &state,
                    1000,
                    vote(),
                    CalculationEnvironment {
                        rewarded_epoch: 2,
                        point_value: &PointValue {
                            rewards: 1005,
                            points: 500,
                        },
                        stake_history: &history,
                        new_rate_activation_epoch: Some(0),
                        commission_rate_in_basis_points: true,
                        adjust_delegations_for_rent: false,
                        use_fixed_point_stake_math: fixed,
                    },
                    1_000,
                    0,
                )
                .unwrap();
                assert_eq!(
                    (redeemed.staker_rewards, redeemed.voter_rewards),
                    (904, 100)
                );
                assert_eq!(redeemed.stake.credits_observed, 5);
                assert_eq!(redeemed.stake.delegation.stake, 1004);
            }
        }
        // The former bm loop did not stop: it counted 900 points and advanced
        // observed credits to MAX for this marker-bearing input. This is native expected
        // behavior, not a claim of all-input equivalence with the removed copy.
    }

    #[test]
    fn non_stake_inputs_are_explicitly_omitted() {
        let history = StakeHistory::default();
        for state in [
            StakeStateV2::Uninitialized,
            StakeStateV2::Initialized(Meta::default()),
            StakeStateV2::RewardsPool,
        ] {
            let vote = || DelegatedVoteState {
                credits: 1,
                epoch_credits_iter: Box::new(std::iter::once((1, 1, 0))),
            };
            assert_eq!(
                calculate_points(&state, vote(), &history, Some(0), false),
                0
            );
            assert!(
                redeem_rewards(
                    &state,
                    0,
                    vote(),
                    CalculationEnvironment {
                        rewarded_epoch: 1,
                        point_value: &PointValue {
                            rewards: 1,
                            points: 1
                        },
                        stake_history: &history,
                        new_rate_activation_epoch: Some(0),
                        commission_rate_in_basis_points: false,
                        adjust_delegations_for_rent: true,
                        use_fixed_point_stake_math: false,
                    },
                    1,
                    0,
                )
                .is_none()
            );
        }
    }

    #[test]
    fn native_rent_redemption_saturates_delegation() {
        let state = adjust_stake_state(u64::MAX, u64::MAX).0;
        let redeemed = redeem_rewards(
            &state,
            0,
            DelegatedVoteState {
                credits: 1,
                epoch_credits_iter: Box::new(std::iter::once((1, 1, 0))),
            },
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &PointValue {
                    rewards: 10,
                    points: u128::from(u64::MAX),
                },
                stake_history: &StakeHistory::default(),
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: true,
                use_fixed_point_stake_math: false,
            },
            u64::MAX,
            0,
        )
        .unwrap();
        assert_eq!(redeemed.staker_rewards, 10);
        assert_eq!(redeemed.stake.delegation.stake, u64::MAX);
        assert_eq!(redeemed.stake.credits_observed, 1);
    }

    #[test]
    fn distribution_num_blocks_div_ceil_and_clamp() {
        const LEGACY: u64 = STAKE_ACCOUNT_STORES_PER_BLOCK;
        const REDUCED: u64 = 3_584;
        // fewer than one block's worth → 1
        assert_eq!(reward_distribution_num_blocks(0, 432_000, LEGACY), 1);
        assert_eq!(reward_distribution_num_blocks(1, 432_000, LEGACY), 1);
        assert_eq!(reward_distribution_num_blocks(4096, 432_000, LEGACY), 1);
        // div_ceil
        assert_eq!(reward_distribution_num_blocks(4097, 432_000, LEGACY), 2);
        assert_eq!(reward_distribution_num_blocks(4096 * 3, 432_000, LEGACY), 3);
        // clamp to slots_per_epoch/10
        assert_eq!(reward_distribution_num_blocks(4096 * 100, 200, LEGACY), 20);
        // the 350 ms regime's smaller budget crosses a block boundary sooner
        assert_eq!(reward_distribution_num_blocks(3_584, 432_000, REDUCED), 1);
        assert_eq!(reward_distribution_num_blocks(3_585, 432_000, REDUCED), 2);
    }

    #[test]
    fn hash_partitions_are_deterministic_and_total_preserving() {
        let blockhash = Hash::new_unique();
        let pubkeys: Vec<(usize, Pubkey)> = (0..1000).map(|i| (i, Pubkey::new_unique())).collect();
        let a = hash_rewards_into_partitions(pubkeys.iter().copied(), &blockhash, 8);
        let b = hash_rewards_into_partitions(pubkeys.iter().copied(), &blockhash, 8);
        assert_eq!(a, b, "partitioning is deterministic for a fixed seed");
        assert_eq!(a.len(), 8);
        let total: usize = a.iter().map(|p| p.len()).sum();
        assert_eq!(total, 1000, "every reward lands in exactly one partition");
    }

    // Pinned Bank::redeem_delegation_rewards — commission precedence under
    // `delay_commission_updates`: snapshot > rewarded > live, per vote pubkey.
    #[test]
    fn delayed_commission_prefers_snapshot_then_rewarded_then_live() {
        let in_both = Pubkey::new_unique();
        let rewarded_only = Pubkey::new_unique();
        let live_only = Pubkey::new_unique();
        let mut snapshot = HashMap::new();
        snapshot.insert(in_both, 111u16);
        let mut rewarded = HashMap::new();
        rewarded.insert(in_both, 222u16);
        rewarded.insert(rewarded_only, 333u16);

        // Present in the snapshot → snapshot wins over rewarded.
        assert_eq!(
            delayed_commission_bps(&snapshot, &rewarded, &in_both, 999),
            111
        );
        // Absent from snapshot, present in rewarded → rewarded.
        assert_eq!(
            delayed_commission_bps(&snapshot, &rewarded, &rewarded_only, 999),
            333
        );
        // Absent from both → live fallback.
        assert_eq!(
            delayed_commission_bps(&snapshot, &rewarded, &live_only, 999),
            999
        );
    }

    // ---- SIMD-0392 (`relax_post_exec_min_balance_check`) ports ----
    // Vectors mirror agave `inflation_rewards/mod.rs` tests
    // (`test_delegation_may_need_adjustment*`) and
    // `partitioned_epoch_rewards/distribution.rs`
    // (`rent_adjusted_stake_delegation_calculations`).

    fn active_status() -> StakeActivationStatus {
        StakeActivationStatus {
            effective: 1,
            activating: 0,
            deactivating: 0,
        }
    }

    fn inactive_status() -> StakeActivationStatus {
        StakeActivationStatus {
            effective: 0,
            activating: 0,
            deactivating: 0,
        }
    }

    #[test]
    fn delegation_may_need_adjustment_predicate() {
        // reward growth changes the delegation (min(110, 950) = 110 != 100)
        assert!(delegation_may_need_adjustment(
            100,
            110,
            1_000,
            50,
            active_status()
        ));
        // reward exactly absorbed by the cap: min(110, 150-50) = 100 == current
        // → delegation unchanged at distribution
        assert!(!delegation_may_need_adjustment(
            100,
            110,
            150,
            50,
            active_status()
        ));
        // minimum exceeds lamports: saturating_sub floors at 0, delegation
        // non-zero → capped to 0 → adjustment
        assert!(delegation_may_need_adjustment(
            100,
            110,
            40,
            50,
            active_status()
        ));
        // fully-inactive stake never adjusts, even when over-delegated
        assert!(!delegation_may_need_adjustment(
            100,
            110,
            40,
            50,
            inactive_status()
        ));
        // activating (not yet effective) stake still adjusts
        assert!(delegation_may_need_adjustment(
            100,
            110,
            40,
            50,
            StakeActivationStatus {
                effective: 0,
                activating: 1,
                deactivating: 0,
            }
        ));
        // zero reward, unchanged delegation, still over the cap
        assert!(delegation_may_need_adjustment(
            100,
            100,
            120,
            50,
            active_status()
        ));
    }

    /// Distribution-time cap (native inflation_rewards::adjust_delegation_for_rent,
    /// called by Bank::build_updated_stake_reward): cap to post-reward lamports minus current
    /// minimum, immediate deactivation at zero.
    #[test]
    fn distribution_cap_and_immediate_deactivation() {
        // cap applies
        let mut delegation = Delegation::new(&Pubkey::new_unique(), 100, 0);
        adjust_delegation_for_rent(&mut delegation, 7, 110, 150, 50);
        assert_eq!(delegation.stake, 100); // min(110, 150-50) = 100 — no change
        // over-delegated: min(110, 120-50) = 70
        let mut delegation = Delegation::new(&Pubkey::new_unique(), 100, 0);
        adjust_delegation_for_rent(&mut delegation, 7, 110, 120, 50);
        assert_eq!(delegation.stake, 70);
        assert_eq!(delegation.deactivation_epoch, Epoch::MAX); // not zeroed
        // cap to zero deactivates immediately at the rewarded epoch
        let mut delegation = Delegation::new(&Pubkey::new_unique(), 100, 0);
        adjust_delegation_for_rent(&mut delegation, 7, 110, 60, 50);
        assert_eq!(delegation.stake, 10);
        let mut delegation = Delegation::new(&Pubkey::new_unique(), 100, 0);
        adjust_delegation_for_rent(&mut delegation, 7, 110, 50, 50);
        assert_eq!(delegation.stake, 0);
        assert_eq!(delegation.deactivation_epoch, 7);
        // minimum above lamports: saturating floor 0
        let mut delegation = Delegation::new(&Pubkey::new_unique(), 100, 0);
        adjust_delegation_for_rent(&mut delegation, 7, 110, 40, 50);
        assert_eq!(delegation.stake, 0);
        assert_eq!(delegation.deactivation_epoch, 7);
    }

    fn adjust_stake_state(delegation_stake: u64, lamports_hint: u64) -> (StakeStateV2, u64) {
        (
            StakeStateV2::Stake(
                Meta::default(),
                Stake {
                    // Bootstrap delegation (activation_epoch == Epoch::MAX):
                    // fully effective immediately, no stake-history dependency —
                    // the same fixture shape the driver's zero-points test uses.
                    delegation: Delegation::new(
                        &Pubkey::new_unique(),
                        delegation_stake,
                        Epoch::MAX,
                    ),
                    credits_observed: 0,
                },
                StakeFlags::empty(),
            ),
            lamports_hint,
        )
    }

    /// Native inflation_rewards::redeem_rewards_for_tower — under `adjust_delegations_for_rent`:
    /// - a payout emits an item even with no adjustment needed (delegation
    ///   advanced by a SATURATING add, UNCAPPED at calculation);
    /// - no payout + no adjustment → None;
    /// - no payout + adjustment needed → Some with 0 rewards and UNCHANGED
    ///   credits and delegation (the cap lands at distribution).
    #[test]
    fn redeem_with_rent_adjustment_branches() {
        // Bootstrap delegation: fully effective without history.
        let stake_history = StakeHistory::default();
        let vote_state = || DelegatedVoteState {
            credits: 5,
            epoch_credits_iter: Box::new(std::iter::once((1, 5, 0))),
        };
        let point_value = PointValue {
            rewards: 10,
            points: 500, // 100 stake * 5 credits = 500 points → reward = 10
        };

        // (1) payout, delegation well under the rent-backed maximum: item with
        // delegation UNCAPPED (100 + 10 = 110, lamports 1_000, minimum 50).
        let (state, lamports) = adjust_stake_state(100, 1_000);
        let redeemed = redeem_rewards(
            &state,
            0,
            vote_state(),
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &point_value,
                stake_history: &stake_history,
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: true,
                use_fixed_point_stake_math: false,
            },
            lamports,
            50,
        )
        .expect("payout item under adjustment");
        assert_eq!(redeemed.staker_rewards, 10);
        assert_eq!(redeemed.stake.delegation.stake, 110);
        assert_eq!(redeemed.stake.credits_observed, 5);

        // (2) payout with the reward exactly absorbed by the rent cap
        // (min(110, 150-50) = 100 == current): the calculation-time
        // delegation is STILL 110 — the cap lands only at distribution —
        // credits advanced, item emitted on the payout alone.
        let (state, lamports) = adjust_stake_state(100, 150);
        let redeemed = redeem_rewards(
            &state,
            0,
            vote_state(),
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &point_value,
                stake_history: &stake_history,
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: true,
                use_fixed_point_stake_math: false,
            },
            lamports,
            50,
        )
        .expect("payout item despite needed adjustment");
        assert_eq!(redeemed.stake.delegation.stake, 110);
        assert_eq!(redeemed.stake.credits_observed, 5);

        // (3) no payout (no new credits), no adjustment → None.
        let (state, lamports) = adjust_stake_state(100, 1_000);
        let delinquent = DelegatedVoteState {
            credits: 0,
            epoch_credits_iter: Box::new(std::iter::empty()),
        };
        assert!(
            redeem_rewards(
                &state,
                0,
                delinquent,
                CalculationEnvironment {
                    rewarded_epoch: 1,
                    point_value: &point_value,
                    stake_history: &stake_history,
                    new_rate_activation_epoch: Some(0),
                    commission_rate_in_basis_points: false,
                    adjust_delegations_for_rent: true,
                    use_fixed_point_stake_math: false,
                },
                lamports,
                50,
            )
            .is_none()
        );

        // (4) no payout, over-delegated → adjustment-only item: zero rewards,
        // credits UNADVANCED, delegation UNCHANGED.
        let (state, lamports) = adjust_stake_state(100, 120);
        let delinquent = DelegatedVoteState {
            credits: 0,
            epoch_credits_iter: Box::new(std::iter::empty()),
        };
        let redeemed = redeem_rewards(
            &state,
            0,
            delinquent,
            CalculationEnvironment {
                rewarded_epoch: 1,
                point_value: &point_value,
                stake_history: &stake_history,
                new_rate_activation_epoch: Some(0),
                commission_rate_in_basis_points: false,
                adjust_delegations_for_rent: true,
                use_fixed_point_stake_math: false,
            },
            lamports,
            50,
        )
        .expect("adjustment-only item");
        assert_eq!(redeemed.staker_rewards, 0);
        assert_eq!(redeemed.voter_rewards, 0);
        assert_eq!(redeemed.stake.delegation.stake, 100);
        assert_eq!(redeemed.stake.credits_observed, 0);
    }

    /// The pre-feature branch is unchanged: no payout → None even when
    /// over-delegated (no adjustment-only items exist without SIMD-0392).
    #[test]
    fn redeem_legacy_branch_stays_payout_only() {
        let stake_history = StakeHistory::default();
        let (state, lamports) = adjust_stake_state(100, 120);
        let delinquent = DelegatedVoteState {
            credits: 0,
            epoch_credits_iter: Box::new(std::iter::empty()),
        };
        assert!(
            redeem_rewards(
                &state,
                0,
                delinquent,
                CalculationEnvironment {
                    rewarded_epoch: 1,
                    point_value: &PointValue {
                        rewards: 10,
                        points: 500
                    },
                    stake_history: &stake_history,
                    new_rate_activation_epoch: Some(0),
                    commission_rate_in_basis_points: false,
                    adjust_delegations_for_rent: false,
                    use_fixed_point_stake_math: false,
                },
                lamports,
                50,
            )
            .is_none()
        );
    }

    /// A stake account whose delegation is already at the rent-backed maximum
    /// (e.g. an account funded between a prior cap and this epoch) produces no
    /// adjustment-only item — mirrors the restore path dropping
    /// already-distributed accounts.
    #[test]
    fn delegation_at_maximum_needs_no_adjustment() {
        let stake_history = StakeHistory::default();
        let (state, lamports) = adjust_stake_state(50, 100); // delegation == lamports - minimum
        let delinquent = DelegatedVoteState {
            credits: 0,
            epoch_credits_iter: Box::new(std::iter::empty()),
        };
        assert!(
            redeem_rewards(
                &state,
                0,
                delinquent,
                CalculationEnvironment {
                    rewarded_epoch: 1,
                    point_value: &PointValue {
                        rewards: 10,
                        points: 500
                    },
                    stake_history: &stake_history,
                    new_rate_activation_epoch: Some(0),
                    commission_rate_in_basis_points: false,
                    adjust_delegations_for_rent: true,
                    use_fixed_point_stake_math: false,
                },
                lamports,
                50,
            )
            .is_none()
        );
    }
}
