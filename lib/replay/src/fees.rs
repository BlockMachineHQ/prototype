//! Per-slot transaction-fee distribution + incinerator, byte-exact to agave
//! `v4.1.1` (`runtime/src/bank/fee_distribution.rs`,
//! `runtime/src/bank.rs::run_incinerator`; ported at v4.0.0-beta.7, verified
//! unchanged at 4.1.1 incl. burn math + deposit guard order — 2026-07-09 audit).
//!
//! The SVM debits each payer's fee during execution (so the debit lands in the
//! transaction's writable-account post-state, captured by `commit_results`),
//! but it never credits the leader or burns anything — those are bank-level
//! freeze-time steps. This module reproduces them so the leader's identity
//! account and the incinerator account end the slot with the exact lamports a
//! validator would write.
//!
//! Split (agave `calculate_reward_and_burn_fee_details`): only the base
//! `transaction_fee` is split — `burn = transaction_fee * 50 / 100`
//! (`DEFAULT_BURN_PERCENT`, hardcoded in agave, not read from FeeRateGovernor);
//! the entire priority fee is deposited. `deposit = priority_fee +
//! (transaction_fee - burn)`, credited to the slot leader iff its account is
//! system-owned and the credit keeps it out of a rent-paying state — otherwise
//! the whole deposit is burned (leader account unchanged).

use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
use solana_fee_structure::FeeDetails;
use solana_rent::Rent;

/// `solana_fee_calculator::DEFAULT_BURN_PERCENT`, inlined: agave's
/// `Bank::burn_percent` (beta.7 through 4.1.1) returns this constant directly
/// rather than consulting the FeeRateGovernor.
const DEFAULT_BURN_PERCENT: u64 = 50;

/// Slot-lifetime accumulator, mirroring `Bank::collector_fee_details`. Summed
/// over every PROCESSED transaction (agave keys this on `Ok` processing
/// results — executed transactions plus fees-only ones, both of which pay a
/// fee).
#[derive(Clone, Copy, Default)]
pub struct FeeCollector {
    transaction_fee: u64,
    priority_fee: u64,
}

impl FeeCollector {
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    pub fn accumulate(&mut self, fee_details: &FeeDetails) {
        self.transaction_fee = self
            .transaction_fee
            .saturating_add(fee_details.transaction_fee());
        self.priority_fee = self
            .priority_fee
            .saturating_add(fee_details.prioritization_fee());
    }

    /// `(deposit, burn)` for this slot's fees. `deposit` is what the leader is
    /// credited (before the rent/owner guards); `burn` is the always-burned
    /// half of the base fee.
    pub fn deposit_and_burn(&self) -> (u64, u64) {
        if self.transaction_fee == 0 {
            return (0, 0);
        }
        let burn = self.transaction_fee * DEFAULT_BURN_PERCENT / 100;
        let deposit = self
            .priority_fee
            .saturating_add(self.transaction_fee.saturating_sub(burn));
        (deposit, burn)
    }
}

/// Credit `deposit` to the slot leader's identity account, returning the
/// updated account, or `None` if the credit must be burned instead.
///
/// `leader` is the account as it stands at freeze time (use
/// `AccountSharedData::default()` for a non-existent leader — its all-zero
/// owner is the System Program id, so the owner guard passes and it behaves as
/// a 0-lamport account, exactly like agave's `unwrap_or_default`). Mirrors
/// `Bank::deposit_fees`: burns on non-system owner, lamport overflow, or a
/// disallowed rent-state transition.
pub fn deposit_to_leader(
    leader: &AccountSharedData,
    deposit: u64,
    rent: &Rent,
) -> Option<AccountSharedData> {
    if deposit == 0 {
        return None;
    }
    if !solana_sdk_ids::system_program::check_id(leader.owner()) {
        return None;
    }
    let pre = account_rent_state(rent, leader.lamports(), leader.data().len());
    let new_lamports = leader.lamports().checked_add(deposit)?;
    let post = account_rent_state(rent, new_lamports, leader.data().len());
    if !transition_allowed(&pre, &post) {
        return None;
    }
    let mut updated = leader.clone();
    updated.set_lamports(new_lamports);
    Some(updated)
}

/// The incinerator's frozen state: agave zeroes it (`AccountSharedData::
/// default()`) iff it was credited this slot, dropping the burned lamports
/// from existence. The caller decides "credited this slot" from its per-slot
/// touched set and only stages this when so.
pub fn incinerated() -> AccountSharedData {
    AccountSharedData::default()
}

/// Port of agave `svm/src/rent_calculator.rs::{RentState, get_account_rent_state,
/// transition_allowed}`. Kept private to this module — only the fee-deposit
/// guard needs it, and re-expressing it here avoids pulling a bank-private path.
#[derive(Debug, PartialEq, Eq)]
enum RentState {
    Uninitialized,
    RentPaying { lamports: u64, data_size: usize },
    RentExempt,
}

fn account_rent_state(rent: &Rent, lamports: u64, data_size: usize) -> RentState {
    if lamports == 0 {
        RentState::Uninitialized
    } else if rent.is_exempt(lamports, data_size) {
        RentState::RentExempt
    } else {
        RentState::RentPaying {
            data_size,
            lamports,
        }
    }
}

fn transition_allowed(pre: &RentState, post: &RentState) -> bool {
    match post {
        RentState::Uninitialized | RentState::RentExempt => true,
        RentState::RentPaying {
            data_size: post_data_size,
            lamports: post_lamports,
        } => match pre {
            RentState::Uninitialized | RentState::RentExempt => false,
            RentState::RentPaying {
                data_size: pre_data_size,
                lamports: pre_lamports,
            } => post_data_size == pre_data_size && post_lamports <= pre_lamports,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_pubkey::Pubkey;

    #[test]
    fn split_burns_half_the_base_fee_and_deposits_all_priority() {
        let mut c = FeeCollector::default();
        // two txs: base 5000 + 5000, priority 200 + 0
        c.accumulate(&FeeDetails::new(5000, 200));
        c.accumulate(&FeeDetails::new(5000, 0));
        // transaction_fee = 10000, priority = 200
        let (deposit, burn) = c.deposit_and_burn();
        assert_eq!(burn, 10000 * 50 / 100); // 5000
        assert_eq!(deposit, 200 + (10000 - 5000)); // 5200
    }

    #[test]
    fn zero_base_fee_distributes_nothing() {
        let mut c = FeeCollector::default();
        c.accumulate(&FeeDetails::new(0, 0));
        assert_eq!(c.deposit_and_burn(), (0, 0));
    }

    #[test]
    fn deposit_credits_rent_exempt_system_leader() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        // start rent-exempt for 0-data account
        let start = rent.minimum_balance(0).max(1) + 1_000;
        let leader = AccountSharedData::new(start, 0, &owner);
        let updated = deposit_to_leader(&leader, 5_200, &rent).expect("credited");
        assert_eq!(updated.lamports(), start + 5_200);
        assert_eq!(updated.owner(), &owner);
    }

    #[test]
    fn deposit_burns_for_non_system_owner() {
        let rent = Rent::default();
        let not_system = Pubkey::new_unique();
        let leader = AccountSharedData::new(1_000_000_000, 0, &not_system);
        assert!(deposit_to_leader(&leader, 5_200, &rent).is_none());
    }

    #[test]
    fn deposit_burns_when_credit_leaves_account_rent_paying() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        // Non-zero but below rent-exempt minimum, and the small credit can't
        // lift it to exempt → stays rent-paying → burned.
        let leader = AccountSharedData::new(1, 0, &owner);
        assert!(deposit_to_leader(&leader, 10, &rent).is_none());
    }

    #[test]
    fn zero_deposit_is_noop() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        let leader = AccountSharedData::new(1_000_000, 0, &owner);
        assert!(deposit_to_leader(&leader, 0, &rent).is_none());
    }
}
