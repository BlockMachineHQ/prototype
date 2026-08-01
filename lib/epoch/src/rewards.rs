//! Partitioned epoch-reward math — a verbatim port of pinned Agave 4.1.2's
//! `pub(crate)` inflation-reward functions (not callable from outside
//! `solana-runtime`, so re-ported here), plus the SDK-backed partition hasher +
//! inflation total. Cross-referenced to agave `file:line` throughout; the
//! arithmetic (u128 mul/div, integer truncation, the commission split's
//! independent rounding) is byte-identical, since a single wrong lamport fails
//! the accounts-lattice bank-hash check.
//!
//! Sources:
//!   - `runtime/src/inflation_rewards/points.rs` (points + credits)
//!   - `runtime/src/inflation_rewards/mod.rs` (rewards + commission split)
//!   - `runtime/src/bank.rs:2465-2534` (inflation total)
//!   - `runtime/src/bank/partitioned_epoch_rewards/epoch_rewards_hasher.rs`
//!
//! The observational `inflation_point_calc_tracer` (RPC/geyser only — it never
//! affects a computed value) is intentionally dropped; every value-producing
//! line is preserved exactly.
//!
//! The pure, offline-unit-tested math lives here; replay orchestration owns
//! account loading and mutation, boundary begin, and per-block distribution.

use std::collections::HashMap;

use solana_clock::Epoch;
use solana_epoch_rewards_hasher::EpochRewardsHasher;
use solana_hash::Hash;
use solana_inflation::Inflation;
use solana_pubkey::Pubkey;
use solana_stake_interface::stake_history::StakeHistory;
use solana_stake_interface::state::{Stake, StakeStateV2};
use solana_vote::vote_state_view::VoteStateView;

/// agave `inflation_rewards/points.rs:19-23` — a rewards round as lamports to be
/// awarded (`rewards`) over the total `points` they're split across.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointValue {
    pub rewards: u64,
    pub points: u128,
}

/// agave `points.rs:73-85` `DelegatedVoteState` — the vote-side inputs to the
/// points calc, read from a `VoteStateView`. The `epoch_credits_iter` yields
/// `(epoch, final_epoch_credits, initial_epoch_credits)` exactly as agave's
/// `From<&EpochCreditsItem> for (Epoch, u64, u64)` (vote `field_frames.rs:332`).
pub struct DelegatedVoteState<'a> {
    credits: u64,
    epoch_credits_iter: Box<dyn Iterator<Item = (Epoch, u64, u64)> + 'a>,
}

impl<'a> From<&'a VoteStateView> for DelegatedVoteState<'a> {
    fn from(vote_state: &'a VoteStateView) -> Self {
        DelegatedVoteState {
            credits: vote_state.credits(),
            epoch_credits_iter: Box::new(vote_state.epoch_credits_iter().map(Into::into)),
        }
    }
}

/// agave `points.rs:25-30`.
#[derive(Debug, PartialEq, Eq)]
struct CalculatedStakePoints {
    points: u128,
    new_credits_observed: u64,
    force_credits_update_with_skipped_reward: bool,
}

/// Verbatim port of agave `points.rs:126-227`
/// `calculate_stake_points_and_credits`: points earned (`credits * stake`) and
/// the new `credits_observed`.
fn calculate_stake_points_and_credits(
    stake: &Stake,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
) -> CalculatedStakePoints {
    use std::cmp::Ordering;

    let credits_in_stake = stake.credits_observed;
    let credits_in_vote = vote_state.credits;
    // if there is no newer credits since observed, return no point
    match credits_in_vote.cmp(&credits_in_stake) {
        Ordering::Less => {
            // rewound vote credits: advance observed to the vote's, no points,
            // and hint the caller (force update) — agave points.rs:137-164.
            return CalculatedStakePoints {
                points: 0,
                new_credits_observed: credits_in_vote,
                force_credits_update_with_skipped_reward: true,
            };
        }
        Ordering::Equal => {
            // delinquent: unchanged credits, no points, no hint (points.rs:165-175).
            return CalculatedStakePoints {
                points: 0,
                new_credits_observed: credits_in_stake,
                force_credits_update_with_skipped_reward: false,
            };
        }
        Ordering::Greater => {}
    }

    let mut points = 0;
    let mut new_credits_observed = credits_in_stake;

    for (epoch, final_epoch_credits, initial_epoch_credits) in vote_state.epoch_credits_iter {
        let stake_amount = u128::from(stake.delegation.stake(
            epoch,
            stake_history,
            new_rate_activation_epoch,
        ));

        // how much of this epoch's credits this stake actually observed
        let earned_credits = if credits_in_stake < initial_epoch_credits {
            // the staker observed the entire epoch
            final_epoch_credits - initial_epoch_credits
        } else if credits_in_stake < final_epoch_credits {
            // registered mid-epoch, partial credit
            final_epoch_credits - new_credits_observed
        } else {
            // already observed/redeemed this epoch, or activated after it
            0
        };
        let earned_credits = u128::from(earned_credits);

        // don't assume iterator order
        new_credits_observed = new_credits_observed.max(final_epoch_credits);

        points += stake_amount * earned_credits;
    }

    CalculatedStakePoints {
        points,
        new_credits_observed,
        force_credits_update_with_skipped_reward: false,
    }
}

/// agave `mod.rs:19-24`.
#[derive(Debug, PartialEq, Eq)]
struct CalculatedStakeRewards {
    staker_rewards: u64,
    voter_rewards: u64,
    new_credits_observed: u64,
}

/// Verbatim port of agave `mod.rs:135-235` `calculate_stake_rewards`. Returns
/// `None` when there is no payout, or any deserved payout is < 1 lamport.
fn calculate_stake_rewards(
    rewarded_epoch: Epoch,
    stake: &Stake,
    point_value: &PointValue,
    voter_commission_bps: u16,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
) -> Option<CalculatedStakeRewards> {
    let CalculatedStakePoints {
        points,
        new_credits_observed,
        mut force_credits_update_with_skipped_reward,
    } = calculate_stake_points_and_credits(
        stake,
        vote_state,
        stake_history,
        new_rate_activation_epoch,
    );

    // Drive credits_observed forward unconditionally when rewards are disabled or
    // this is the stake's activation epoch (agave mod.rs:158-171).
    if point_value.rewards == 0 || stake.delegation.activation_epoch == rewarded_epoch {
        force_credits_update_with_skipped_reward = true;
    }

    if force_credits_update_with_skipped_reward {
        return Some(CalculatedStakeRewards {
            staker_rewards: 0,
            voter_rewards: 0,
            new_credits_observed,
        });
    }

    if points == 0 {
        return None;
    }
    if point_value.points == 0 {
        return None;
    }

    // integer reward = floor(points * total_rewards / total_points); the final
    // unwrap is safe since point_value.points != 0 above (agave mod.rs:194-201).
    let rewards = points
        .checked_mul(u128::from(point_value.rewards))
        .expect("Rewards intermediate calculation should fit within u128")
        .checked_div(point_value.points)
        .unwrap();
    let rewards = u64::try_from(rewards).expect("Rewards should fit within u64");

    // don't split if fractional lamports got truncated to zero
    if rewards == 0 {
        return None;
    }
    let (voter_rewards, staker_rewards, is_split) = commission_split(voter_commission_bps, rewards);

    if (voter_rewards == 0 || staker_rewards == 0) && is_split {
        // is_split means both sides should be paid; if one loses a whole lamport,
        // don't move credits_observed (agave mod.rs:220-228).
        return None;
    }

    Some(CalculatedStakeRewards {
        staker_rewards,
        voter_rewards,
        new_credits_observed,
    })
}

/// Verbatim port of agave `mod.rs:243-272` `commission_split`. Returns
/// `(voter_portion, staker_portion, was_split)`. The two portions are computed
/// independently in u128 then integer-divided by 10_000 — residual fractional
/// lamports are intentionally discarded (both may drop a sub-lamport remainder).
fn commission_split(commission_bps: u16, on: u64) -> (u64, u64, bool) {
    const MAX_BPS: u16 = 10_000;
    const MAX_BPS_U128: u128 = MAX_BPS as u128;
    match commission_bps.min(MAX_BPS) {
        0 => (0, on, false),
        MAX_BPS => (on, 0, false),
        split => {
            let on = u128::from(on);
            let mine = on
                .checked_mul(u128::from(split))
                .expect("multiplication of a u64 and u16 should not overflow")
                / MAX_BPS_U128;
            let theirs = on
                .checked_mul(u128::from(
                    MAX_BPS
                        .checked_sub(split)
                        .expect("commission cannot be greater than MAX_BPS"),
                ))
                .expect("multiplication of a u64 and u16 should not overflow")
                / MAX_BPS_U128;

            (mine as u64, theirs as u64, true)
        }
    }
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

/// One pure reward-calculation input. Replay owns account loading and supplies
/// these in the exact order in which effects must be returned.
pub struct RewardCalculation<'a> {
    pub stake_pubkey: Pubkey,
    pub stake_state: &'a StakeStateV2,
    pub vote_pubkey: Pubkey,
    pub vote_state: &'a VoteStateView,
    pub commission_bps: u16,
}

/// One ordered, unapplied reward effect. No account is loaded or mutated by
/// this module; replay decides whether and how to apply the returned effect.
#[derive(Clone)]
pub struct RewardEffect {
    pub stake_reward: StakeRewardItem,
    pub vote_pubkey: Pubkey,
    pub voter_reward: u64,
}

pub fn calculate_reward_effects(
    rewarded_epoch: Epoch,
    calculations: &[RewardCalculation<'_>],
    point_value: &PointValue,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
) -> Vec<RewardEffect> {
    calculations
        .iter()
        .filter_map(|calculation| {
            let redeemed = redeem_rewards(
                rewarded_epoch,
                calculation.stake_state,
                calculation.commission_bps,
                DelegatedVoteState::from(calculation.vote_state),
                point_value,
                stake_history,
                new_rate_activation_epoch,
            )?;
            Some(RewardEffect {
                stake_reward: StakeRewardItem {
                    stake_pubkey: calculation.stake_pubkey,
                    new_stake: redeemed.stake,
                    stake_reward: redeemed.staker_rewards,
                    commission_bps: calculation.commission_bps,
                },
                vote_pubkey: calculation.vote_pubkey,
                voter_reward: redeemed.voter_rewards,
            })
        })
        .collect()
}

/// Verbatim port of agave `mod.rs:31-126` `redeem_rewards` + `redeem_stake_rewards`.
/// Returns `None` when there are no credits to redeem (agave returns
/// `Err(StakeError::NoCreditsToRedeem)`), else the split + the mutated `Stake`.
pub fn redeem_rewards(
    rewarded_epoch: Epoch,
    stake_state: &StakeStateV2,
    voter_commission_bps: u16,
    vote_state: DelegatedVoteState,
    point_value: &PointValue,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
) -> Option<RedeemedRewards> {
    let StakeStateV2::Stake(_meta, stake, _flags) = stake_state else {
        return None;
    };
    let mut stake = *stake;
    let calculated = calculate_stake_rewards(
        rewarded_epoch,
        &stake,
        point_value,
        voter_commission_bps,
        vote_state,
        stake_history,
        new_rate_activation_epoch,
    )?;
    // agave mod.rs:119-124: apply the credits + staker reward to the Stake.
    stake.credits_observed = calculated.new_credits_observed;
    stake.delegation.stake += calculated.staker_rewards;
    Some(RedeemedRewards {
        staker_rewards: calculated.staker_rewards,
        voter_rewards: calculated.voter_rewards,
        stake,
    })
}

/// The point total for one stake against its vote account — agave
/// `points.rs:87-104` `calculate_points` (returns 0 for a non-`Stake` state).
pub fn calculate_points(
    stake_state: &StakeStateV2,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
) -> u128 {
    let StakeStateV2::Stake(_meta, stake, _flags) = stake_state else {
        return 0;
    };
    calculate_stake_points_and_credits(stake, vote_state, stake_history, new_rate_activation_epoch)
        .points
}

/// The commission in basis points for the reward split, from a vote account —
/// agave `calculation.rs:483-489`. When `commission_rate_in_basis_points` is
/// active use the bps directly; else the legacy percent (0-100) scaled ×100.
pub fn commission_bps(vote_state: &VoteStateView, commission_rate_in_basis_points: bool) -> u16 {
    if commission_rate_in_basis_points {
        vote_state.inflation_rewards_commission()
    } else {
        (vote_state.commission() as u16) * 100
    }
}

/// Commission precedence when `delay_commission_updates` is active — agave
/// `calculation.rs:487-492`. The reward split uses the commission from the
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

/// The epoch's total validator inflation reward pool, agave `bank.rs:2526-2527`:
/// `(validator_rate * capitalization as f64 * epoch_duration_in_years) as u64`
/// — the f64→u64 truncation is load-bearing. `slot_in_year` and
/// `epoch_duration_in_years` are agave `bank.rs:2503-2508` / `2465-2470`.
pub fn inflation_validator_rewards(
    inflation: &Inflation,
    capitalization: u64,
    slot_in_year: f64,
    epoch_duration_in_years: f64,
) -> u64 {
    let validator_rate = inflation.validator(slot_in_year);
    (validator_rate * capitalization as f64 * epoch_duration_in_years) as u64
}

/// `epoch_duration_in_years` — agave `bank.rs:2465-2470`:
/// `slots_in_epoch / slots_per_year`.
pub fn epoch_duration_in_years(slots_in_epoch: u64, slots_per_year: f64) -> f64 {
    slots_in_epoch as f64 / slots_per_year
}

/// `slot_in_year_for_inflation` — agave `bank.rs:2503-2508`:
/// `inflation_num_slots / slots_per_year`. `inflation_num_slots` is
/// `bank.rs:2492-2501`: first slot of the current epoch minus the normalized
/// inflation-start slot (first slot of the epoch before the inflation-activation
/// epoch). On mainnet full inflation is long active, so this is a large stable
/// value; callers pass the resolved `inflation_num_slots`.
pub fn slot_in_year_for_inflation(inflation_num_slots: u64, slots_per_year: f64) -> f64 {
    inflation_num_slots as f64 / slots_per_year
}

/// Verbatim port of agave `epoch_rewards_hasher.rs:6-24` `hash_rewards_into_partitions`:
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

/// Number of partition blocks — agave `mod.rs:394-413`
/// `get_reward_distribution_num_blocks`: `div_ceil(num_rewards, 4096)` clamped to
/// `[1, max(slots_per_epoch/10, 1)]`. (Warmup epochs force 1, but mainnet is past
/// warmup — the caller handles the warmup case.)
pub const STAKE_ACCOUNT_STORES_PER_BLOCK: u64 = 4096;

pub fn reward_distribution_num_blocks(num_rewards: usize, slots_per_epoch: u64) -> u64 {
    let num_chunks = (num_rewards as u64).div_ceil(STAKE_ACCOUNT_STORES_PER_BLOCK);
    num_chunks.clamp(1, (slots_per_epoch / 10).max(1))
}

/// One stake account's computed reward, staged at the boundary and paid at its
/// partition's distribution block (agave `PartitionedStakeReward`, mod.rs:30-41).
#[derive(Clone)]
pub struct StakeRewardItem {
    pub stake_pubkey: Pubkey,
    /// Post-reward `Stake` to store (delegation.stake + credits_observed advanced).
    pub new_stake: Stake,
    /// Lamports added to the account at distribution.
    pub stake_reward: u64,
    /// Vote commission bps. Mirrors agave `PartitionedStakeReward`'s field; in
    /// agave it only feeds `RewardInfo` (RPC block-rewards history), which bm
    /// doesn't serve — kept for struct-shape parity with the port source.
    #[allow(dead_code)]
    pub commission_bps: u16,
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
    /// Block height at which distribution begins (calc block height + 1).
    pub distribution_starting_block_height: u64,
    /// SipHasher13 seed for partitioning (the boundary bank's last blockhash).
    pub parent_blockhash: Hash,
    pub num_partitions: usize,
    /// One entry per rewarded stake account (Some only — no `None` padding here).
    pub all_stake_rewards: Vec<StakeRewardItem>,
    /// Partition → indices into `all_stake_rewards`; computed lazily on the first
    /// distribution block (agave hashes then, from the sysvar's blockhash).
    pub partitions: Option<Vec<Vec<usize>>>,
    pub total_points: u128,
    pub total_rewards: u64,
    pub distributed_rewards: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::AccountSharedData;
    use solana_clock::Clock;
    use solana_stake_interface::{stake_flags::StakeFlags, state::Meta};
    use solana_vote::vote_account::VoteAccount;
    use solana_vote_interface::{
        program as vote_program,
        state::{VoteInit, VoteStateV3, VoteStateVersions},
    };

    fn vote_account(commission: u8, epoch: Epoch, credits: u64) -> VoteAccount {
        let mut vote_state = VoteStateV3::new(
            &VoteInit {
                node_pubkey: Pubkey::new_unique(),
                authorized_voter: Pubkey::new_unique(),
                authorized_withdrawer: Pubkey::new_unique(),
                commission,
            },
            &Clock::default(),
        );
        vote_state.epoch_credits.push((epoch, credits, 0));
        let versioned = VoteStateVersions::new_v3(vote_state);
        let mut data = vec![0; VoteStateV3::size_of()];
        VoteStateV3::serialize(&versioned, &mut data).unwrap();
        let mut account = AccountSharedData::new(1, VoteStateV3::size_of(), &vote_program::id());
        account.set_data_from_slice(&data);
        VoteAccount::try_from(account).unwrap()
    }

    // agave `commission_split` semantics: 0% → all to staker, 100% → all to
    // voter, else independent u128 splits with residual discarded.
    #[test]
    fn commission_split_endpoints() {
        assert_eq!(commission_split(0, 1000), (0, 1000, false));
        assert_eq!(commission_split(10_000, 1000), (1000, 0, false));
        // clamps above MAX_BPS
        assert_eq!(commission_split(20_000, 1000), (1000, 0, false));
    }

    #[test]
    fn commission_split_discards_residual() {
        // 10% of 1005 = 100 (voter), 90% of 1005 = 904 (staker); the two
        // independent integer divisions drop the fractional remainder (sum 1004,
        // not 1005) — exactly agave's intentional behavior.
        let (voter, staker, is_split) = commission_split(1000, 1005);
        assert_eq!((voter, staker, is_split), (100, 904, true));
    }

    #[test]
    fn distribution_num_blocks_div_ceil_and_clamp() {
        // fewer than one block's worth → 1
        assert_eq!(reward_distribution_num_blocks(0, 432_000), 1);
        assert_eq!(reward_distribution_num_blocks(1, 432_000), 1);
        assert_eq!(reward_distribution_num_blocks(4096, 432_000), 1);
        // div_ceil
        assert_eq!(reward_distribution_num_blocks(4097, 432_000), 2);
        assert_eq!(reward_distribution_num_blocks(4096 * 3, 432_000), 3);
        // clamp to slots_per_epoch/10
        assert_eq!(reward_distribution_num_blocks(4096 * 100, 200), 20);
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

    // agave calculation.rs:487-492 — commission precedence under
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

    #[test]
    fn pure_reward_effects_preserve_caller_order_without_account_mutation() {
        let vote_a = vote_account(7, 3, 0);
        let vote_b = vote_account(8, 3, 0);
        let vote_a_pubkey = Pubkey::new_unique();
        let vote_b_pubkey = Pubkey::new_unique();
        let stake_a_pubkey = Pubkey::from([9; 32]);
        let stake_b_pubkey = Pubkey::from([2; 32]);
        let stake_a = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: solana_stake_interface::state::Delegation::new(
                    &vote_a_pubkey,
                    10,
                    Epoch::MAX,
                ),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        );
        let stake_b = StakeStateV2::Stake(
            Meta::default(),
            Stake {
                delegation: solana_stake_interface::state::Delegation::new(
                    &vote_b_pubkey,
                    20,
                    Epoch::MAX,
                ),
                credits_observed: 0,
            },
            StakeFlags::empty(),
        );
        let calculations = [
            RewardCalculation {
                stake_pubkey: stake_a_pubkey,
                stake_state: &stake_a,
                vote_pubkey: vote_a_pubkey,
                vote_state: vote_a.vote_state_view(),
                commission_bps: 700,
            },
            RewardCalculation {
                stake_pubkey: stake_b_pubkey,
                stake_state: &stake_b,
                vote_pubkey: vote_b_pubkey,
                vote_state: vote_b.vote_state_view(),
                commission_bps: 800,
            },
        ];
        let effects = calculate_reward_effects(
            4,
            &calculations,
            &PointValue {
                rewards: 0,
                points: 0,
            },
            &StakeHistory::default(),
            None,
        );

        assert_eq!(
            effects
                .iter()
                .map(|effect| effect.stake_reward.stake_pubkey)
                .collect::<Vec<_>>(),
            vec![stake_a_pubkey, stake_b_pubkey]
        );
        assert_eq!(stake_a.delegation_ref().unwrap().stake, 10);
        assert_eq!(stake_b.delegation_ref().unwrap().stake, 20);
    }

    #[test]
    fn nonzero_reward_effects_match_predecessor_golden_with_none_interleaving() {
        let vote_a_pubkey = Pubkey::from([21; 32]);
        let vote_none_pubkey = Pubkey::from([22; 32]);
        let vote_b_pubkey = Pubkey::from([23; 32]);
        let vote_a = vote_account(25, 3, 10);
        let vote_none = vote_account(50, 3, 10);
        let vote_b = vote_account(10, 3, 5);
        let stake_a_pubkey = Pubkey::from([9; 32]);
        let stake_none_pubkey = Pubkey::from([8; 32]);
        let stake_b_pubkey = Pubkey::from([7; 32]);
        let stake_state = |vote_pubkey, stake, credits_observed| {
            StakeStateV2::Stake(
                Meta::default(),
                Stake {
                    delegation: solana_stake_interface::state::Delegation::new(
                        &vote_pubkey,
                        stake,
                        Epoch::MAX,
                    ),
                    credits_observed,
                },
                StakeFlags::empty(),
            )
        };
        let stake_a = stake_state(vote_a_pubkey, 100, 0);
        let stake_none = stake_state(vote_none_pubkey, 300, 10);
        let stake_b = stake_state(vote_b_pubkey, 200, 0);
        let calculations = [
            RewardCalculation {
                stake_pubkey: stake_a_pubkey,
                stake_state: &stake_a,
                vote_pubkey: vote_a_pubkey,
                vote_state: vote_a.vote_state_view(),
                commission_bps: 2_500,
            },
            RewardCalculation {
                stake_pubkey: stake_none_pubkey,
                stake_state: &stake_none,
                vote_pubkey: vote_none_pubkey,
                vote_state: vote_none.vote_state_view(),
                commission_bps: 5_000,
            },
            RewardCalculation {
                stake_pubkey: stake_b_pubkey,
                stake_state: &stake_b,
                vote_pubkey: vote_b_pubkey,
                vote_state: vote_b.vote_state_view(),
                commission_bps: 1_000,
            },
        ];

        let effects = calculate_reward_effects(
            4,
            &calculations,
            &PointValue {
                rewards: 20_000,
                points: 2_000,
            },
            &StakeHistory::default(),
            None,
        );
        let actual = effects
            .iter()
            .map(|effect| {
                (
                    effect.stake_reward.stake_pubkey,
                    effect.vote_pubkey,
                    effect.voter_reward,
                    effect.stake_reward.stake_reward,
                    effect.stake_reward.new_stake.delegation.stake,
                    effect.stake_reward.new_stake.credits_observed,
                    effect.stake_reward.commission_bps,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![
                (
                    stake_a_pubkey,
                    vote_a_pubkey,
                    2_500,
                    7_500,
                    7_600,
                    10,
                    2_500
                ),
                (stake_b_pubkey, vote_b_pubkey, 1_000, 9_000, 9_200, 5, 1_000),
            ]
        );
        assert_eq!(stake_a.delegation_ref().unwrap().stake, 100);
        assert_eq!(stake_none.delegation_ref().unwrap().stake, 300);
        assert_eq!(stake_b.delegation_ref().unwrap().stake, 200);

        let partition_input = effects
            .iter()
            .flat_map(|effect| effect.stake_reward.stake_pubkey.to_bytes())
            .collect::<Vec<_>>();
        assert_eq!(partition_input, [[9; 32], [7; 32]].concat());
        let parent_blockhash = Hash::from([3; 32]);
        assert_eq!(
            hash_rewards_into_partitions(
                effects
                    .iter()
                    .enumerate()
                    .map(|(index, effect)| (index, effect.stake_reward.stake_pubkey)),
                &parent_blockhash,
                4,
            ),
            vec![vec![], vec![], vec![0, 1], vec![]]
        );
    }
}
