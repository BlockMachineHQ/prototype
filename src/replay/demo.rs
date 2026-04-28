//! Hand-crafted system transfer that exercises the full SVM driver path
//! without depending on a downloaded snapshot.
//!
//! Why synthetic instead of running against the loaded snapshot: the snapshot
//! gate (MS2) requires a Linux box with disk space we don't have during code
//! development. The demo here pre-populates the store with the minimum set
//! of accounts needed (fee-payer, recipient, system_program, sysvars) so we
//! can prove the driver works end-to-end on any machine. The "real" gate —
//! same transfer riding on top of a snapshot's account universe — runs on
//! the same Linux box that runs MS2/M3.
//!
//! Per docs/stages.md MS4 gate: from/to balances move + bus emits two
//! `Update::Account` events. This module returns a `DemoOutcome` so the
//! caller (main.rs) can assert against the gate.

use std::sync::Arc;

use solana_account::{Account, AccountSharedData, ReadableAccount, WritableAccount};
use solana_clock::Clock;
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_message::Message;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_signer::Signer;
use solana_svm::transaction_processing_result::ProcessedTransaction;
use solana_system_interface::instruction as system_instruction;
use solana_transaction::{Transaction, sanitized::SanitizedTransaction};

use crate::geyser::{Update, UpdateBus};
use crate::replay::driver::{LAMPORTS_PER_SIGNATURE, ReplayDriver};
use crate::state::AccountStore;

pub const DEMO_SLOT: u64 = 100;
pub const DEMO_EPOCH: u64 = 0;
pub const FEE_PAYER_STARTING_LAMPORTS: u64 = 10 * 1_000_000_000; // 10 SOL
pub const TRANSFER_LAMPORTS: u64 = 1_000_000; // 0.001 SOL

#[derive(Debug)]
pub struct DemoOutcome {
    pub fee_payer: Pubkey,
    pub recipient: Pubkey,
    pub fee_payer_lamports_before: u64,
    pub fee_payer_lamports_after: u64,
    pub recipient_lamports_before: u64,
    pub recipient_lamports_after: u64,
    pub bus_account_updates: usize,
}

/// Runs the synthetic transfer demo. Returns Ok with assertions baked in if
/// the transaction executed and the expected balance deltas occurred. The
/// caller is responsible for reporting the outcome.
pub fn run_system_transfer_demo() -> Result<DemoOutcome, String> {
    let store = AccountStore::new();
    let bus = UpdateBus::default();

    // Subscribe BEFORE executing so we don't miss the broadcasts.
    let mut rx = bus.subscribe();

    let fee_payer = Keypair::new();
    let recipient = Pubkey::new_unique();

    seed_minimal_accounts(&store, &fee_payer.pubkey(), &recipient);

    let driver = ReplayDriver::new(store.clone(), bus.clone(), DEMO_SLOT, DEMO_EPOCH, 0);
    driver.refresh_sysvar_cache();

    let blockhash = Hash::new_unique();
    let tx = system_transfer_tx(&fee_payer, &recipient, TRANSFER_LAMPORTS, blockhash);
    let sanitized = SanitizedTransaction::from_transaction_for_tests(tx);

    let fee_payer_before = store
        .get(&fee_payer.pubkey())
        .map(|a| a.lamports())
        .unwrap_or(0);
    let recipient_before = store.get(&recipient).map(|a| a.lamports()).unwrap_or(0);

    let output = driver.execute(&[sanitized], blockhash);

    let result = output
        .processing_results
        .into_iter()
        .next()
        .ok_or_else(|| "no processing result returned".to_string())?;

    let processed = result.map_err(|e| format!("transaction not processed: {e:?}"))?;
    let executed = match processed {
        ProcessedTransaction::Executed(e) => e,
        ProcessedTransaction::FeesOnly(f) => {
            return Err(format!("transaction was fees-only: {:?}", f.load_error));
        }
    };
    if !executed.was_successful() {
        return Err(format!(
            "transaction execution failed: {:?}\nlogs: {:?}",
            executed.execution_details.status, executed.execution_details.log_messages
        ));
    }

    let fee_payer_after = store
        .get(&fee_payer.pubkey())
        .map(|a| a.lamports())
        .unwrap_or(0);
    let recipient_after = store.get(&recipient).map(|a| a.lamports()).unwrap_or(0);

    // MS4 gate: bus must emit one Account event per writable account. For
    // a system transfer that's fee-payer + recipient = 2.
    let mut bus_account_updates = 0;
    while let Ok(update) = rx.try_recv() {
        if matches!(update, Update::Account(_)) {
            bus_account_updates += 1;
        }
    }

    let expected_fee_payer_after = fee_payer_before
        .checked_sub(TRANSFER_LAMPORTS + LAMPORTS_PER_SIGNATURE)
        .ok_or_else(|| "fee payer underflow during expected calc".to_string())?;
    if fee_payer_after != expected_fee_payer_after {
        return Err(format!(
            "fee_payer balance mismatch: expected {expected_fee_payer_after}, got {fee_payer_after}"
        ));
    }
    let expected_recipient_after = recipient_before + TRANSFER_LAMPORTS;
    if recipient_after != expected_recipient_after {
        return Err(format!(
            "recipient balance mismatch: expected {expected_recipient_after}, got {recipient_after}"
        ));
    }
    if bus_account_updates < 2 {
        return Err(format!(
            "expected ≥2 Update::Account events on bus, got {bus_account_updates}"
        ));
    }

    Ok(DemoOutcome {
        fee_payer: fee_payer.pubkey(),
        recipient,
        fee_payer_lamports_before: fee_payer_before,
        fee_payer_lamports_after: fee_payer_after,
        recipient_lamports_before: recipient_before,
        recipient_lamports_after: recipient_after,
        bus_account_updates,
    })
}

fn system_transfer_tx(
    from: &Keypair,
    to: &Pubkey,
    lamports: u64,
    blockhash: Hash,
) -> Transaction {
    let ix = system_instruction::transfer(&from.pubkey(), to, lamports);
    let message = Message::new(&[ix], Some(&from.pubkey()));
    Transaction::new(&[from], message, blockhash)
}

fn seed_minimal_accounts(store: &Arc<AccountStore>, fee_payer: &Pubkey, recipient: &Pubkey) {
    use solana_sdk_ids::{native_loader, system_program, sysvar};

    // Fee payer — owned by system_program, ~10 SOL.
    let fee_payer_acct = AccountSharedData::from(Account {
        lamports: FEE_PAYER_STARTING_LAMPORTS,
        data: vec![],
        owner: system_program::id(),
        executable: false,
        rent_epoch: 0,
    });
    store.upsert(*fee_payer, fee_payer_acct, 0, 0);

    // Recipient — empty system-owned account.
    let recipient_acct = AccountSharedData::from(Account {
        lamports: 0,
        data: vec![],
        owner: system_program::id(),
        executable: false,
        rent_epoch: 0,
    });
    store.upsert(*recipient, recipient_acct, 0, 1);

    // System program builtin account — name in data, owned by native_loader,
    // executable. Required so the SVM's account loader resolves the program
    // id during transaction loading.
    let system_acct = AccountSharedData::from(Account {
        lamports: 1,
        data: b"system_program".to_vec(),
        owner: native_loader::id(),
        executable: true,
        rent_epoch: 0,
    });
    store.upsert(system_program::id(), system_acct, 0, 2);

    // Sysvars: Clock and Rent are always read by the loader for fee
    // computation and rent-exemption checks. EpochSchedule is needed by
    // various builtins. Use bincode v1 wire format (matches Solana on-chain).
    let clock = Clock {
        slot: DEMO_SLOT,
        epoch_start_timestamp: 0,
        epoch: DEMO_EPOCH,
        leader_schedule_epoch: DEMO_EPOCH,
        unix_timestamp: 0,
    };
    let mut clock_acct = AccountSharedData::default();
    clock_acct.set_data(bincode::serialize(&clock).expect("Clock encodes"));
    clock_acct.set_owner(sysvar::id());
    clock_acct.set_lamports(1);
    store.upsert(
        crate::state::sysvars::CLOCK_ID,
        clock_acct,
        0,
        3,
    );

    let rent = Rent::default();
    let mut rent_acct = AccountSharedData::default();
    rent_acct.set_data(bincode::serialize(&rent).expect("Rent encodes"));
    rent_acct.set_owner(sysvar::id());
    rent_acct.set_lamports(1);
    store.upsert(SYSVAR_RENT_ID, rent_acct, 0, 4);

    let epoch_schedule = EpochSchedule::without_warmup();
    let mut es_acct = AccountSharedData::default();
    es_acct.set_data(bincode::serialize(&epoch_schedule).expect("EpochSchedule encodes"));
    es_acct.set_owner(sysvar::id());
    es_acct.set_lamports(1);
    store.upsert(SYSVAR_EPOCH_SCHEDULE_ID, es_acct, 0, 5);
}

const SYSVAR_RENT_ID: Pubkey = solana_pubkey::pubkey!("SysvarRent111111111111111111111111111111111");
const SYSVAR_EPOCH_SCHEDULE_ID: Pubkey =
    solana_pubkey::pubkey!("SysvarEpochSchedu1e111111111111111111111111");
