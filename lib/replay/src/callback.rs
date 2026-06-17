use std::sync::Arc;

use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use solana_svm_callback::{AccountState, InvokeContextCallback, TransactionProcessingCallback};

use crate::overlay::OverlayStore;

pub struct StoreCallback {
    pub store: Arc<OverlayStore>,
}

impl InvokeContextCallback for StoreCallback {}

impl TransactionProcessingCallback for StoreCallback {
    fn get_account_shared_data(&self, pubkey: &Pubkey) -> Option<(AccountSharedData, Slot)> {
        let entry = self.store.get(pubkey).ok()??;
        Some((entry.account, entry.slot))
    }

    fn inspect_account(&self, _address: &Pubkey, _account_state: AccountState, _is_writable: bool) {
    }
}
