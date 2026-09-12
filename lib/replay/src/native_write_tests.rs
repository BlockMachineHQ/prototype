use super::*;
use solana_message::{Message, SimpleAddressLoader, VersionedMessage};
use solana_svm::{account_loader::FeesOnlyTransaction, rollback_accounts::RollbackAccounts};
use solana_transaction::{sanitized::MessageHash, versioned::VersionedTransaction};

fn transaction(payer: Pubkey) -> ReplayTransaction {
    ReplayTransaction::try_create(
        VersionedTransaction {
            signatures: vec![solana_signature::Signature::default()],
            message: VersionedMessage::Legacy(Message::new(&[], Some(&payer))),
        },
        MessageHash::Compute,
        None,
        SimpleAddressLoader::Disabled,
        &HashSet::new(),
        false,
    )
    .unwrap()
}

fn account(lamports: u64, data: &[u8]) -> AccountSharedData {
    AccountSharedData::from(solana_account::Account {
        lamports,
        data: data.to_vec(),
        owner: solana_sdk_ids::system_program::id(),
        executable: false,
        rent_epoch: 42,
    })
}

fn fees_only(rollback_accounts: RollbackAccounts) -> TransactionProcessingResult {
    let fees_only = FeesOnlyTransaction {
        load_error: TransactionError::AccountNotFound,
        rollback_accounts,
        fee_details: FeeDetails::default(),
        loaded_accounts_data_size: 0,
    };
    Ok(ProcessedTransaction::FeesOnly(Box::new(fees_only)))
}

#[test]
fn native_writes_last_transaction_wins_across_all_rollback_shapes() {
    let [payer, nonce] = std::array::from_fn(|_| Pubkey::new_unique());
    let txs: Vec<_> = (0..3).map(|_| transaction(payer)).collect();
    let results = vec![
        fees_only(RollbackAccounts::SeparateNonceAndFeePayer {
            fee_payer: (payer, account(90, &[])),
            nonce: (nonce, account(80, &[1, 2, 3])),
        }),
        fees_only(RollbackAccounts::SameNonceAndFeePayer {
            nonce: (payer, account(70, &[4, 5, 6])),
        }),
        fees_only(RollbackAccounts::FeePayerOnly {
            fee_payer: (payer, account(60, &[7, 8, 9])),
        }),
    ];
    let writes = collect_native_writes(&txs, &results);
    assert_eq!(
        writes,
        HashMap::from([
            (payer, account(60, &[7, 8, 9])),
            (nonce, account(80, &[1, 2, 3])),
        ])
    );
    // Reversing the same outcomes must change the winning payer write.
    let reversed: Vec<_> = results.into_iter().rev().collect();
    let writes = collect_native_writes(&txs, &reversed);
    assert_eq!(writes[&payer], account(90, &[]));
}

#[test]
fn native_writes_keep_zero_lamport_tombstone_as_last_write() {
    let payer = Pubkey::new_unique();
    let txs = [transaction(payer), transaction(payer)];
    let results = [
        fees_only(RollbackAccounts::FeePayerOnly {
            fee_payer: (payer, account(10, &[1])),
        }),
        fees_only(RollbackAccounts::FeePayerOnly {
            fee_payer: (payer, account(0, &[])),
        }),
    ];
    assert_eq!(
        collect_native_writes(&txs, &results),
        HashMap::from([(payer, account(0, &[]))])
    );
}
