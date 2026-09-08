//! Partitioned epoch-reward math — a verbatim port of agave's (ported at
//! 4.0.0-beta.7, running baseline 4.1.1)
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
use solana_stake_interface::state::{Delegation, Stake, StakeActivationStatus, StakeStateV2};
use solana_vote::vote_state_view::VoteStateView;

use crate::stakes::delegation_activation_status;

/// Pinned Agave 3e51643 partitioned_epoch_rewards::{RewardCommission,
/// accumulate_lamports}. This plan is boundary-local, not checkpoint data.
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

/// Pinned calculation.rs:986-1101. Load CURRENT accounts after VAT mutations,
/// then credit and validate. Reuse the fee path's identical collector checks.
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

#[inline]
fn delegation_effective_stake(
    delegation: &Delegation,
    epoch: Epoch,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
) -> u64 {
    if use_fixed_point_stake_math {
        delegation.stake_v2(epoch, stake_history, new_rate_activation_epoch)
    } else {
        #[allow(deprecated)]
        delegation.stake(epoch, stake_history, new_rate_activation_epoch)
    }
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
    use_fixed_point_stake_math: bool,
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
        let stake_amount = u128::from(delegation_effective_stake(
            &stake.delegation,
            epoch,
            stake_history,
            new_rate_activation_epoch,
            use_fixed_point_stake_math,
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
#[allow(clippy::too_many_arguments)]
fn calculate_stake_rewards(
    rewarded_epoch: Epoch,
    stake: &Stake,
    point_value: &PointValue,
    voter_commission_bps: u16,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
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
        use_fixed_point_stake_math,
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

/// Verbatim port of agave `mod.rs:31-126` `redeem_rewards` + `redeem_stake_rewards`
/// (as of the 4.2.1 pin, which adds SIMD-0392 `adjust_delegations_for_rent`).
/// Returns `None` when agave returns `Err(StakeError::NoCreditsToRedeem)`, else
/// the split + the mutated `Stake`.
///
/// SIMD-0392 branch (agave mod.rs:114-168): when `adjust_delegations_for_rent`
/// is active, the delegation is advanced by a SATURATING add and left UNCAPPED —
/// the rent cap is applied at DISTRIBUTION time against the account's then-
/// current lamports (distribution.rs:55-76). An item is emitted when the
/// delegation may need adjustment even with no payout (credits then stay
/// unadvanced); a payout emits an item even when no adjustment is needed.
/// The pre-feature branch keeps the legacy `+=` and payout-only emission.
#[allow(clippy::too_many_arguments)]
pub fn redeem_rewards(
    rewarded_epoch: Epoch,
    stake_state: &StakeStateV2,
    voter_commission_bps: u16,
    vote_state: DelegatedVoteState,
    point_value: &PointValue,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
    current_lamports: u64,
    minimum_lamports: u64,
    adjust_delegations_for_rent: bool,
) -> Option<RedeemedRewards> {
    let StakeStateV2::Stake(_meta, stake, _flags) = stake_state else {
        return None;
    };
    let mut stake = *stake;
    // agave mod.rs:116-122: the activation status of the REWARDED epoch feeds
    // the adjustment predicate (fully-inactive stake is never adjusted).
    let status = delegation_activation_status(
        &stake.delegation,
        rewarded_epoch,
        stake_history,
        new_rate_activation_epoch,
        use_fixed_point_stake_math,
    );
    let maybe_rewards = calculate_stake_rewards(
        rewarded_epoch,
        &stake,
        point_value,
        voter_commission_bps,
        vote_state,
        stake_history,
        new_rate_activation_epoch,
        use_fixed_point_stake_math,
    );
    // agave mod.rs:132-144: credits advance exactly when a payout item exists.
    if let Some(calculated) = &maybe_rewards {
        stake.credits_observed = calculated.new_credits_observed;
    }

    let staker_rewards = maybe_rewards
        .as_ref()
        .map(|c| c.staker_rewards)
        .unwrap_or(0);
    if adjust_delegations_for_rent {
        // agave mod.rs:146-164.
        let new_delegation_with_rewards = stake.delegation.stake.saturating_add(staker_rewards);
        let needs_adjustment = delegation_may_need_adjustment(
            stake.delegation.stake,
            new_delegation_with_rewards,
            current_lamports.saturating_add(staker_rewards),
            minimum_lamports,
            status,
        );
        if needs_adjustment || maybe_rewards.is_some() {
            stake.delegation.stake = new_delegation_with_rewards;
            let voter_rewards = maybe_rewards.map(|c| c.voter_rewards).unwrap_or(0);
            Some(RedeemedRewards {
                staker_rewards,
                voter_rewards,
                stake,
            })
        } else {
            None
        }
    } else {
        // agave mod.rs:165-168: legacy behavior — only a payout produces an item.
        let calculated = maybe_rewards?;
        stake.delegation.stake += calculated.staker_rewards;
        Some(RedeemedRewards {
            staker_rewards: calculated.staker_rewards,
            voter_rewards: calculated.voter_rewards,
            stake,
        })
    }
}

/// Verbatim port of agave `mod.rs:171-194` `delegation_may_need_adjustment`:
/// SIMD-0392's calculation-time predicate. Fully-inactive stake never adjusts;
/// otherwise the delegation needs adjusting when capping
/// `new_delegation_with_rewards` at `lamports_with_rewards - minimum_lamports`
/// would change it. The actual cap is applied at distribution.
pub fn delegation_may_need_adjustment(
    current_delegation: u64,
    new_delegation_with_rewards: u64,
    lamports_with_rewards: u64,
    minimum_lamports: u64,
    status: StakeActivationStatus,
) -> bool {
    if status.effective == 0 && status.activating == 0 {
        return false;
    }

    let new_delegation = std::cmp::min(
        new_delegation_with_rewards,
        lamports_with_rewards.saturating_sub(minimum_lamports),
    );

    new_delegation != current_delegation
}

/// Verbatim port of agave `distribution.rs:55-76` `adjust_delegation_for_rent`:
/// the distribution-time SIMD-0392 cap. Caps the pre-computed
/// `new_delegation_with_rewards` at the account's CURRENT post-reward lamports
/// minus the CURRENT rent minimum (the account may have been funded between
/// calculation and distribution), and records an immediate deactivation when
/// the delegation drops to zero.
pub fn adjust_delegation_for_rent(
    delegation: &mut Delegation,
    rewarded_epoch: Epoch,
    new_delegation_with_rewards: u64,
    lamports_with_rewards: u64,
    minimum_lamports: u64,
) {
    let new_delegation = std::cmp::min(
        new_delegation_with_rewards,
        lamports_with_rewards.saturating_sub(minimum_lamports),
    );

    if new_delegation != delegation.stake {
        delegation.stake = new_delegation;
        // Deactivate stake if needed. This deactivation is immediate,
        // unlike a requested deactivation which happens at the next epoch
        // boundary
        if new_delegation == 0 {
            delegation.deactivation_epoch = rewarded_epoch;
        }
    }
}

/// The point total for one stake against its vote account — agave
/// `points.rs:87-104` `calculate_points` (returns 0 for a non-`Stake` state).
pub fn calculate_points(
    stake_state: &StakeStateV2,
    vote_state: DelegatedVoteState,
    stake_history: &StakeHistory,
    new_rate_activation_epoch: Option<Epoch>,
    use_fixed_point_stake_math: bool,
) -> u128 {
    let StakeStateV2::Stake(_meta, stake, _flags) = stake_state else {
        return 0;
    };
    calculate_stake_points_and_credits(
        stake,
        vote_state,
        stake_history,
        new_rate_activation_epoch,
        use_fixed_point_stake_math,
    )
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

/// `epoch_duration_in_years` — agave `bank.rs:2882-2888`: `slots_in_epoch /
/// slots_per_year_for_epoch`, where the caller passes the REWARDED EPOCH's
/// first-slot `slots_per_year` (agave `slots_per_year_for_epoch`,
/// bank.rs:2844-2847) — that value changes across a slot-time transition.
pub fn epoch_duration_in_years(slots_in_epoch: u64, slots_per_year: f64) -> f64 {
    slots_in_epoch as f64 / slots_per_year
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

/// Legacy (pre-slot-time-reduction) partitioned-rewards stores-per-block
/// budget — the mainnet-restored slot-0 value of the same name in agave
/// `SlotParams`. The EFFECTIVE per-boundary value is looked up from the
/// slot-parameter archive (`SlotParamsArchive::params_at_slot`): 4096 legacy,
/// 3584 from the first effective slot of the 350 ms regime.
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
/// partition's distribution block (agave `PartitionedStakeReward`, mod.rs:30-41).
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
        // Exact arithmetic from pinned calculation.rs:3418-3467.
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
        stake_flags::StakeFlags, stake_history::StakeHistoryEntry, state::Meta,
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
            1,
            &stake_state,
            0,
            vote_state(),
            &point_value,
            &stake_history,
            Some(0),
            false,
            u64::MAX,
            0,
            false,
        )
        .unwrap();
        let fixed_redeemed = redeem_rewards(
            1,
            &stake_state,
            0,
            vote_state(),
            &point_value,
            &stake_history,
            Some(0),
            true,
            u64::MAX,
            0,
            false,
        )
        .unwrap();
        assert_eq!(u128::from(legacy_redeemed.staker_rewards), legacy_points);
        assert_eq!(u128::from(fixed_redeemed.staker_rewards), fixed_points);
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

    /// Distribution-time cap (agave `adjust_delegation_for_rent`,
    /// distribution.rs:55-76): cap to post-reward lamports minus current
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

    /// agave mod.rs:146-168 — under `adjust_delegations_for_rent`:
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
            1,
            &state,
            0,
            vote_state(),
            &point_value,
            &stake_history,
            Some(0),
            false,
            lamports,
            50,
            true,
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
            1,
            &state,
            0,
            vote_state(),
            &point_value,
            &stake_history,
            Some(0),
            false,
            lamports,
            50,
            true,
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
                1,
                &state,
                0,
                delinquent,
                &point_value,
                &stake_history,
                Some(0),
                false,
                lamports,
                50,
                true,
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
            1,
            &state,
            0,
            delinquent,
            &point_value,
            &stake_history,
            Some(0),
            false,
            lamports,
            50,
            true,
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
                1,
                &state,
                0,
                delinquent,
                &PointValue {
                    rewards: 10,
                    points: 500
                },
                &stake_history,
                Some(0),
                false,
                lamports,
                50,
                false,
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
                1,
                &state,
                0,
                delinquent,
                &PointValue {
                    rewards: 10,
                    points: 500
                },
                &stake_history,
                Some(0),
                false,
                lamports,
                50,
                true,
            )
            .is_none()
        );
    }
}
