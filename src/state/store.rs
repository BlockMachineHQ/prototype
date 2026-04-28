use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;

use solana_account::AccountSharedData;
use solana_clock::Slot;
use solana_pubkey::Pubkey;

/// In-memory account store. Replaces AccountsDb for the SVM-direct path (D9).
///
/// v0 model: single fork, last-write-wins. The slot+write_version on each
/// entry is recorded for the gRPC AccountUpdate.write_version field and for
/// diagnostics; the store itself does not version per-slot. Fork handling
/// is out of scope — see `docs/stages.md` "v0 explicit stubs."
#[derive(Debug, Default)]
pub struct AccountStore {
    inner: RwLock<HashMap<Pubkey, AccountEntry>>,
}

#[derive(Debug, Clone)]
pub struct AccountEntry {
    pub account: AccountSharedData,
    pub slot: Slot,
    pub write_version: u64,
}

impl AccountStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn upsert(
        &self,
        pubkey: Pubkey,
        account: AccountSharedData,
        slot: Slot,
        write_version: u64,
    ) {
        self.inner.write().unwrap().insert(
            pubkey,
            AccountEntry {
                account,
                slot,
                write_version,
            },
        );
    }

    pub fn get(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        self.inner
            .read()
            .unwrap()
            .get(pubkey)
            .map(|e| e.account.clone())
    }

    pub fn get_entry(&self, pubkey: &Pubkey) -> Option<AccountEntry> {
        self.inner.read().unwrap().get(pubkey).cloned()
    }

    pub fn len(&self) -> usize {
        self.inner.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().unwrap().is_empty()
    }

    pub fn for_each<F: FnMut(&Pubkey, &AccountSharedData)>(&self, mut f: F) {
        let guard = self.inner.read().unwrap();
        for (pk, entry) in guard.iter() {
            f(pk, &entry.account);
        }
    }
}
