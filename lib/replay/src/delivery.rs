//! Account-lock adapter for Agave's production batch delivery loop.
//!
//! This lock table covers pending entry admission only. Execution dependencies
//! remain owned by the native scheduler after each batch is unlocked/submitted.

use std::{cell::RefCell, collections::HashSet, ops::Range};

use solana_accounts_db::account_locks::{AccountLocks, validate_account_locks};
use solana_hash::Hash;
#[cfg(test)]
use solana_ledger::blockstore_processor::queue_batches_with_lock_retry;
use solana_ledger::blockstore_processor::{
    LockedTransactionsWithIndexes, ReplayBatchProcessor, ReplayEntry, ReplayEntryProcessor,
    process_entries_with_processor, schedule_batches_with_callbacks,
};
use solana_pubkey::Pubkey;
use solana_runtime_transaction::transaction_meta::TransactionMeta;
use solana_svm_transaction::svm_message::SVMMessage;
use solana_transaction::sanitized::SanitizedTransaction;
use solana_transaction_error::{TransactionError, TransactionResult};

use crate::{ReplayTransaction, feed::ReplayFeedError};

#[cfg(test)]
pub(crate) fn deliver_batches(
    entries: Vec<Vec<ReplayTransaction>>,
    account_lock_limit: usize,
    submit: impl FnMut(Vec<ReplayTransaction>, Range<usize>) -> Result<(), ReplayFeedError>,
) -> Result<(), ReplayFeedError> {
    let mut processor = BatchDelivery {
        locks: RefCell::new(AccountLocks::default()),
        account_lock_limit,
        submit,
    };
    let mut batches = Vec::new();
    let mut starting_index = 0;
    for transactions in entries {
        let next_index = starting_index + transactions.len();
        queue_batches_with_lock_retry(&mut processor, starting_index, transactions, &mut batches)?;
        starting_index = next_index;
    }
    processor.process_batches(batches.into_iter())
}

/// One completed entry range, through the same transaction/tick ordering as Bank.
/// The attachment and cumulative height belong to the caller, not to this range.
pub(crate) fn deliver_entries(
    entries: Vec<ReplayEntry>,
    account_lock_limit: usize,
    tick_height: &mut u64,
    max_tick_height: u64,
    submit: impl FnMut(Vec<ReplayTransaction>, Range<usize>) -> Result<(), ReplayFeedError>,
    boundary: impl FnMut(&Hash) -> Result<(), ReplayFeedError>,
) -> Result<(), ReplayFeedError> {
    let mut processor = EntryDelivery {
        batches: BatchDelivery {
            locks: RefCell::new(AccountLocks::default()),
            account_lock_limit,
            submit,
        },
        tick_height,
        max_tick_height,
        boundary,
        boundary_error: None,
    };
    process_entries_with_processor(&mut processor, entries)?;
    processor.boundary_error.map_or(Ok(()), Err)
}

struct EntryDelivery<'a, F, B> {
    batches: BatchDelivery<F>,
    tick_height: &'a mut u64,
    max_tick_height: u64,
    boundary: B,
    boundary_error: Option<ReplayFeedError>,
}

impl<F, B> ReplayBatchProcessor for EntryDelivery<'_, F, B>
where
    F: FnMut(Vec<ReplayTransaction>, Range<usize>) -> Result<(), ReplayFeedError>,
{
    type Error = ReplayFeedError;

    fn try_lock_accounts(&self, txs: &[ReplayTransaction]) -> Vec<TransactionResult<()>> {
        self.batches.try_lock_accounts(txs)
    }

    fn unlock_accounts(&self, txs: &[ReplayTransaction], results: &[TransactionResult<()>]) {
        self.batches.unlock_accounts(txs, results);
    }

    fn process_batches(
        &mut self,
        batches: impl ExactSizeIterator<Item = LockedTransactionsWithIndexes<SanitizedTransaction>>,
    ) -> Result<(), ReplayFeedError> {
        self.batches.process_batches(batches)
    }
}

impl<F, B> ReplayEntryProcessor for EntryDelivery<'_, F, B>
where
    F: FnMut(Vec<ReplayTransaction>, Range<usize>) -> Result<(), ReplayFeedError>,
    B: FnMut(&Hash) -> Result<(), ReplayFeedError>,
{
    fn tick_height(&self) -> u64 {
        *self.tick_height
    }

    fn is_block_boundary(&self, height: u64) -> bool {
        height == self.max_tick_height
    }

    fn register_tick(&mut self, hash: &Hash) {
        if self.is_block_boundary(*self.tick_height + 1) {
            // Native's callback is infallible. BM's storage failure is retained
            // until the native range loop returns; no entries follow this tick.
            self.boundary_error = (self.boundary)(hash).err();
        }
        *self.tick_height += 1;
    }
}

struct BatchDelivery<F> {
    locks: RefCell<AccountLocks>,
    account_lock_limit: usize,
    submit: F,
}

// Source-aligned with accounts-db::accounts::TransactionAccountLocksIterator.
fn account_keys(tx: &ReplayTransaction) -> impl Iterator<Item = (&Pubkey, bool)> + Clone {
    tx.account_keys()
        .iter()
        .enumerate()
        .map(|(index, key)| (key, tx.is_writable(index)))
}

fn unlock(
    locks: &RefCell<AccountLocks>,
    transactions: &[ReplayTransaction],
    results: &[TransactionResult<()>],
) {
    let mut locks = locks.borrow_mut();
    for (tx, result) in transactions.iter().zip(results) {
        if result.is_ok() {
            locks.unlock_accounts(account_keys(tx));
        }
    }
}

impl<F> ReplayBatchProcessor for BatchDelivery<F>
where
    F: FnMut(Vec<ReplayTransaction>, Range<usize>) -> Result<(), ReplayFeedError>,
{
    type Error = ReplayFeedError;

    fn try_lock_accounts(&self, transactions: &[ReplayTransaction]) -> Vec<TransactionResult<()>> {
        // Bank::try_lock_accounts_with_results selects duplicate-message errors
        // before Accounts::lock_accounts validates keys. Evaluate the entire
        // batch before taking locks; native AccountLocks owns conflict behavior.
        let mut hashes = HashSet::with_capacity(transactions.len());
        let validated = transactions
            .iter()
            .map(|tx| {
                if !hashes.insert(tx.message_hash()) {
                    return Err(TransactionError::AlreadyProcessed);
                }
                validate_account_locks(tx.account_keys(), self.account_lock_limit)?;
                Ok(account_keys(tx))
            })
            .collect();
        self.locks
            .borrow_mut()
            .try_lock_transaction_batch(validated)
    }

    fn unlock_accounts(
        &self,
        transactions: &[ReplayTransaction],
        results: &[TransactionResult<()>],
    ) {
        unlock(&self.locks, transactions, results);
    }

    fn process_batches(
        &mut self,
        batches: impl ExactSizeIterator<Item = LockedTransactionsWithIndexes<SanitizedTransaction>>,
    ) -> Result<(), ReplayFeedError> {
        let locks = &self.locks;
        schedule_batches_with_callbacks(
            batches,
            |txs, results| unlock(locks, txs, results),
            &mut self.submit,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agave_reserved_account_keys::ReservedAccountKeys;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_message::SimpleAddressLoader;
    use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
    use solana_runtime_transaction::transaction_with_meta::TransactionWithMeta;
    use solana_transaction::sanitized::MessageHash;

    fn transfer(payer: &Keypair, amount: u64) -> ReplayTransaction {
        RuntimeTransaction::try_create(
            solana_system_transaction::transfer(
                payer,
                &Pubkey::new_unique(),
                amount,
                Hash::new_unique(),
            )
            .into(),
            MessageHash::Compute,
            None,
            SimpleAddressLoader::Disabled,
            &ReservedAccountKeys::empty_key_set(),
            true,
        )
        .unwrap()
    }

    fn copy_transaction(tx: &ReplayTransaction) -> ReplayTransaction {
        RuntimeTransaction::try_create(
            tx.to_versioned_transaction(),
            MessageHash::Compute,
            None,
            SimpleAddressLoader::Disabled,
            &ReservedAccountKeys::empty_key_set(),
            true,
        )
        .unwrap()
    }

    #[test]
    fn native_delivery_conflicting_entries_retry_but_conflicting_transactions_share_a_batch() {
        let payer = Keypair::new();
        let first = transfer(&payer, 1);
        let second = transfer(&payer, 2);
        let third = transfer(&payer, 3);
        let mut indexes = Vec::new();
        deliver_batches(vec![vec![first], vec![second, third]], 64, |_, range| {
            indexes.push(range);
            Ok(())
        })
        .unwrap();
        assert_eq!(indexes, [0..1, 1..3]);
    }

    #[test]
    fn native_delivery_duplicate_message_submits_only_prior_entries() {
        let payer = Keypair::new();
        let first = transfer(&payer, 1);
        let duplicate = transfer(&payer, 2);
        let mut indexes = Vec::new();
        let result = deliver_batches(
            vec![vec![first], vec![copy_transaction(&duplicate), duplicate]],
            64,
            |_, range| {
                indexes.push(range);
                Ok(())
            },
        );
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                TransactionError::AlreadyProcessed
            ))
        ));
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0], 0..1);
    }

    #[test]
    fn native_delivery_submission_error_unlocks_all_queued_batches() {
        let first = transfer(&Keypair::new(), 1);
        let second = transfer(&Keypair::new(), 2);
        let mut submitted = 0;
        let mut processor = BatchDelivery {
            locks: RefCell::new(AccountLocks::default()),
            account_lock_limit: 64,
            submit: |_: Vec<ReplayTransaction>, _: Range<usize>| {
                submitted += 1;
                Err(ReplayFeedError::Transaction(
                    TransactionError::BlockhashNotFound,
                ))
            },
        };
        let mut batches = Vec::new();
        queue_batches_with_lock_retry(
            &mut processor,
            0,
            vec![copy_transaction(&first)],
            &mut batches,
        )
        .unwrap();
        queue_batches_with_lock_retry(
            &mut processor,
            1,
            vec![copy_transaction(&second)],
            &mut batches,
        )
        .unwrap();
        assert!(matches!(
            processor.process_batches(batches.into_iter()),
            Err(ReplayFeedError::Transaction(
                TransactionError::BlockhashNotFound
            ))
        ));
        // Re-locking the same keys proves even the skipped batch was unlocked.
        let txs = vec![first, second];
        let results = processor.try_lock_accounts(&txs);
        assert_eq!(results, [Ok(()), Ok(())]);
        processor.unlock_accounts(&txs, &results);
        drop(processor);
        assert_eq!(submitted, 1);
    }

    #[test]
    fn native_delivery_lock_limit_precedes_later_duplicate_and_submits_nothing() {
        let tx = transfer(&Keypair::new(), 1);
        let result = deliver_batches(vec![vec![copy_transaction(&tx), tx]], 1, |_, _| {
            panic!("invalid first entry must not be submitted")
        });
        assert!(matches!(
            result,
            Err(ReplayFeedError::Transaction(
                TransactionError::TooManyAccountLocks
            ))
        ));
    }
}
