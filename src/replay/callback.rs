//! [`TransactionProcessingCallback`] over [`AccountStore`].
//!
//! solana-svm's `TransactionBatchProcessor::load_and_execute_sanitized_transactions`
//! reads every account it touches through this trait. We back it with our
//! in-memory store (D9 / MS2). The slot tag returned alongside each account is
//! the slot the store last wrote at — the SVM uses it for program-cache
//! invalidation, so we cannot fabricate it.
//!
//! `inspect_account` is intentionally a no-op. Bank uses it for bank-hash
//! account-delta tracking; we don't compute bank hashes (deferred to v0.2 per
//! `docs/stages.md`).

use std::sync::Arc;

use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use solana_svm_callback::{AccountState, InvokeContextCallback, TransactionProcessingCallback};

use crate::state::AccountStore;

pub struct StoreCallback {
    pub store: Arc<AccountStore>,
}

impl InvokeContextCallback for StoreCallback {
    // get_epoch_stake* default to 0 — we don't track per-vote-account stake in
    // v0. is_precompile / process_precompile defaults are correct for the
    // demo path (no ed25519/secp256k1 precompiles in a system transfer).
}

impl TransactionProcessingCallback for StoreCallback {
    fn get_account_shared_data(&self, pubkey: &Pubkey) -> Option<(AccountSharedData, Slot)> {
        let entry = self.store.get_entry(pubkey)?;
        Some((entry.account, entry.slot))
    }

    fn inspect_account(
        &self,
        _address: &Pubkey,
        _account_state: AccountState,
        _is_writable: bool,
    ) {
    }
}
