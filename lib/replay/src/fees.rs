//! Per-slot transaction-fee distribution + incinerator, byte-exact to agave
//! `v4.2.1` (`runtime/src/bank/fee_distribution.rs`,
//! `runtime/src/bank.rs::run_incinerator`).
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
use solana_svm::rent_calculator::check_static_account_rent_state_transition;

/// `solana_fee_calculator::DEFAULT_BURN_PERCENT`, inlined: agave's
/// `Bank::burn_percent` at the Cargo pin returns this constant directly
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
    relax_post_exec_min_balance_check: bool,
) -> Option<AccountSharedData> {
    if deposit == 0 {
        return None;
    }
    if !solana_sdk_ids::system_program::check_id(leader.owner()) {
        return None;
    }
    let new_lamports = leader.lamports().checked_add(deposit)?;
    check_static_account_rent_state_transition(
        leader.lamports(),
        new_lamports,
        leader.data().len(),
        rent,
        0, // As in Bank::deposit_fees, the index is only used in the error message.
        relax_post_exec_min_balance_check,
    )
    .ok()?;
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

/// agave `DepositFeeError` (runtime/src/bank/fee_distribution.rs) — why a fee deposit was
/// burned instead of credited.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum DepositFeeError {
    #[error("fee account became rent paying")]
    InvalidRentPayingAccount,
    #[error("lamport overflow")]
    LamportOverflow,
    #[error("invalid fee account owner")]
    InvalidAccountOwner,
    #[error("collector is a reserved account")]
    ReservedCollector,
}

/// The SIMD-0232 (`custom_commission_collector`) branch of agave
/// `Bank::deposit_fees` (runtime/src/bank/fee_distribution.rs): credit, then
/// validate via bm's adapter of `Bank::collector_type_checked` UNLESS depositing
/// to the leader's own vote account (`collector_id == leader.vote_address`).
/// Returns the updated collector account, or the burn reason.
pub fn deposit_to_collector(
    collector_id: &solana_pubkey::Pubkey,
    collector: &AccountSharedData,
    deposit: u64,
    is_leader_vote_account: bool,
    reserved_account_keys: &std::collections::HashSet<solana_pubkey::Pubkey>,
    rent: &Rent,
    relax_post_execution_balance_checks: bool,
) -> Result<AccountSharedData, DepositFeeError> {
    let pre_lamports = collector.lamports();
    let new_lamports = pre_lamports
        .checked_add(deposit)
        .ok_or(DepositFeeError::LamportOverflow)?;
    let mut updated = collector.clone();
    updated.set_lamports(new_lamports);
    if !is_leader_vote_account {
        check_collector_account(
            collector_id,
            pre_lamports,
            &updated,
            reserved_account_keys,
            rent,
            relax_post_execution_balance_checks,
        )?;
    }
    Ok(updated)
}

/// Semantic adapter of pinned `Bank::collector_type_checked`
/// (runtime/src/bank/fee_distribution.rs), not a verbatim port: bm uses a
/// `HashSet` of reserved keys and returns `()` rather than `ExternalCollectorType`.
/// The checks require:
/// system-owned, not reserved, and rent-exempt after the deposit — except the
/// incinerator (always allowed; it is cleaned right after), and, with
/// `relax_post_exec_min_balance_check`, any account that was already funded
/// before the deposit.
fn check_collector_account(
    collector_id: &solana_pubkey::Pubkey,
    pre_lamports: u64,
    account: &AccountSharedData,
    reserved_account_keys: &std::collections::HashSet<solana_pubkey::Pubkey>,
    rent: &Rent,
    relax_post_execution_balance_checks: bool,
) -> Result<(), DepositFeeError> {
    if !solana_sdk_ids::system_program::check_id(account.owner()) {
        return Err(DepositFeeError::InvalidAccountOwner);
    }
    if reserved_account_keys.contains(collector_id) {
        return Err(DepositFeeError::ReservedCollector);
    }
    if *collector_id != solana_sdk_ids::incinerator::id()
        && !rent.is_exempt(account.lamports(), account.data().len())
        && (!relax_post_execution_balance_checks || pre_lamports == 0)
    {
        return Err(DepositFeeError::InvalidRentPayingAccount);
    }
    Ok(())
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
    fn priority_only_fee_is_fully_distributed() {
        let mut c = FeeCollector::default();
        c.accumulate(&FeeDetails::new(0, 200));
        assert_eq!(c.deposit_and_burn(), (200, 0));
    }

    #[test]
    fn deposit_credits_rent_exempt_system_leader() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        // start rent-exempt for 0-data account
        let start = rent.minimum_balance(0).max(1) + 1_000;
        let leader = AccountSharedData::new(start, 0, &owner);
        let updated = deposit_to_leader(&leader, 5_200, &rent, false).expect("credited");
        assert_eq!(updated.lamports(), start + 5_200);
        assert_eq!(updated.owner(), &owner);
    }

    #[test]
    fn deposit_burns_for_non_system_owner() {
        let rent = Rent::default();
        let not_system = Pubkey::new_unique();
        let leader = AccountSharedData::new(1_000_000_000, 0, &not_system);
        assert!(deposit_to_leader(&leader, 5_200, &rent, false).is_none());
    }

    #[test]
    fn deposit_burns_when_credit_leaves_account_rent_paying() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        // Non-zero but below rent-exempt minimum, and the small credit can't
        // lift it to exempt → stays rent-paying → burned.
        let leader = AccountSharedData::new(1, 0, &owner);
        assert!(deposit_to_leader(&leader, 10, &rent, false).is_none());
        assert!(deposit_to_leader(&leader, 10, &rent, true).is_some());

        let empty = AccountSharedData::new(0, 0, &owner);
        assert!(deposit_to_leader(&empty, 10, &rent, true).is_none());
    }

    #[test]
    fn zero_deposit_is_noop() {
        let rent = Rent::default();
        let owner = solana_sdk_ids::system_program::id();
        let leader = AccountSharedData::new(1_000_000, 0, &owner);
        assert!(deposit_to_leader(&leader, 0, &rent, false).is_none());
    }

    #[test]
    fn leader_deposit_rent_boundaries_preserve_account_and_burn_behavior() {
        let rent = Rent::default();
        for data_size in [0, 200] {
            let minimum = rent.minimum_balance(data_size);
            for relax in [false, true] {
                for (balance, deposit, credited) in [
                    (0, minimum - 1, false),
                    (0, minimum, true),
                    (1, 1, relax),
                    (1, minimum - 2, relax),
                    (1, minimum - 1, true),
                    (minimum, 1, true),
                    (u64::MAX, 1, false),
                    (minimum, 0, false),
                ] {
                    let mut leader = AccountSharedData::new(
                        balance,
                        data_size,
                        &solana_sdk_ids::system_program::id(),
                    );
                    leader.set_data_from_slice(&vec![0x5a; data_size]);
                    leader.set_executable(true);
                    leader.set_rent_epoch(123);
                    let before = leader.clone();
                    let actual = deposit_to_leader(&leader, deposit, &rent, relax);
                    let expected = credited.then(|| {
                        let mut updated = before.clone();
                        updated.set_lamports(balance + deposit);
                        updated
                    });
                    assert_eq!(
                        actual, expected,
                        "balance={balance}, deposit={deposit}, data_size={data_size}, relax={relax}"
                    );
                    assert_eq!(leader, before);
                }
            }
        }
    }

    /// SIMD-0232 `deposit_fees` branch + `check_collector_account`
    /// (fee_distribution.rs:184-199, 231-257).
    #[test]
    fn collector_deposit_checks() {
        use std::collections::HashSet;
        let rent = Rent::default();
        let system = solana_sdk_ids::system_program::id();
        let reserved = HashSet::new();
        let collector_id = Pubkey::new_unique();
        let exempt = rent.minimum_balance(0).max(1);

        // Happy path: system-owned, unreserved, rent-exempt post-deposit.
        let account = AccountSharedData::new(exempt, 0, &system);
        let updated =
            deposit_to_collector(&collector_id, &account, 100, false, &reserved, &rent, false)
                .expect("credited");
        assert_eq!(updated.lamports(), exempt + 100);

        // Non-system owner refuses…
        let vote_owned = AccountSharedData::new(exempt, 0, &Pubkey::new_unique());
        assert_eq!(
            deposit_to_collector(
                &collector_id,
                &vote_owned,
                100,
                false,
                &reserved,
                &rent,
                false
            ),
            Err(DepositFeeError::InvalidAccountOwner)
        );
        // …unless depositing to the leader's own vote account, which skips
        // every check (fee_distribution.rs:190).
        assert!(
            deposit_to_collector(
                &collector_id,
                &vote_owned,
                100,
                true,
                &reserved,
                &rent,
                false
            )
            .is_ok()
        );

        // Reserved collector refuses.
        let reserved_set: HashSet<Pubkey> = HashSet::from([collector_id]);
        assert_eq!(
            deposit_to_collector(
                &collector_id,
                &account,
                100,
                false,
                &reserved_set,
                &rent,
                false
            ),
            Err(DepositFeeError::ReservedCollector)
        );

        // Rent-paying post-deposit refuses — except with
        // `relax_post_exec_min_balance_check` and a pre-funded account, or for
        // the incinerator (always allowed).
        let poor = AccountSharedData::new(1, 0, &system);
        assert_eq!(
            deposit_to_collector(&collector_id, &poor, 1, false, &reserved, &rent, false),
            Err(DepositFeeError::InvalidRentPayingAccount)
        );
        assert!(
            deposit_to_collector(&collector_id, &poor, 1, false, &reserved, &rent, true).is_ok()
        );
        let empty = AccountSharedData::new(0, 0, &system);
        assert_eq!(
            deposit_to_collector(&collector_id, &empty, 1, false, &reserved, &rent, true),
            Err(DepositFeeError::InvalidRentPayingAccount)
        );
        assert!(
            deposit_to_collector(
                &solana_sdk_ids::incinerator::id(),
                &empty,
                1,
                false,
                &reserved,
                &rent,
                false
            )
            .is_ok()
        );
    }
}
