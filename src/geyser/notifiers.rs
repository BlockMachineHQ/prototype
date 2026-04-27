use std::sync::Arc;

use solana_account::{AccountSharedData, ReadableAccount};
use solana_accounts_db::accounts_update_notifier_interface::{
    AccountForGeyser, AccountsUpdateNotifierInterface,
};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use solana_transaction::sanitized::SanitizedTransaction;

use crate::geyser::bus::{AccountUpdate, Update, UpdateBus};

/// In-process geyser plugin: forwards each account-update callback into the
/// broadcast bus. Trait methods run synchronously on the calling thread (per
/// agave's geyser contract) — we MUST stay cheap. The broadcast channel drops
/// slow subscribers on its own; the producer never blocks.
#[derive(Debug)]
pub struct AccountsUpdateNotifierShim {
    bus: UpdateBus,
}

impl AccountsUpdateNotifierShim {
    pub fn new(bus: UpdateBus) -> Arc<Self> {
        Arc::new(Self { bus })
    }
}

impl AccountsUpdateNotifierInterface for AccountsUpdateNotifierShim {
    fn snapshot_notifications_enabled(&self) -> bool {
        true
    }

    fn notify_account_update(
        &self,
        slot: Slot,
        account: &AccountSharedData,
        txn: &Option<&SanitizedTransaction>,
        pubkey: &Pubkey,
        write_version: u64,
    ) {
        let txn_signature = txn
            .as_ref()
            .map(|t| t.signature().as_ref().try_into().expect("sig is 64 bytes"));
        self.bus.send(Update::Account(AccountUpdate {
            slot,
            pubkey: pubkey.to_bytes(),
            lamports: account.lamports(),
            owner: account.owner().to_bytes(),
            executable: account.executable(),
            rent_epoch: account.rent_epoch(),
            data: Arc::from(account.data()),
            write_version,
            is_startup: false,
            txn_signature,
        }));
    }

    fn notify_account_restore_from_snapshot(
        &self,
        slot: Slot,
        write_version: u64,
        account: &AccountForGeyser<'_>,
    ) {
        self.bus.send(Update::Account(AccountUpdate {
            slot,
            pubkey: account.pubkey.to_bytes(),
            lamports: account.lamports,
            owner: account.owner.to_bytes(),
            executable: account.executable,
            rent_epoch: account.rent_epoch,
            data: Arc::from(account.data),
            write_version,
            is_startup: true,
            txn_signature: None,
        }));
    }

    fn notify_end_of_restore_from_snapshot(&self) {
        self.bus.send(Update::EndOfSnapshotRestore);
    }
}
