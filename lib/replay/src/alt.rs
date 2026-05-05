//! Address-lookup-table resolution against [`AccountStore`].
//!
//! `SanitizedTransaction::try_new` wants something that implements
//! `AddressLoader`. agave's production loader walks `Bank::address_lookup_table`
//! plus the SlotHashes sysvar; we don't have a Bank, so we implement the trait
//! directly against the in-memory store.
//!
//! v0 simplifications (D9 / MS5):
//!   - we DO NOT honor deactivation. `AddressLookupTable::is_active` requires
//!     SlotHashes; we'd have to load that sysvar per tx and the deactivation
//!     window is rare in the live mainnet replay window. If a deactivated
//!     table is referenced, we resolve as if active. This is the same shortcut
//!     rpc-only nodes take and matches the v0 stub list,
//!   - we DO NOT validate the table account's owner. agave checks
//!     `account.owner() == address_lookup_table::id()`; we trust the store
//!     and let bincode deserialize fail loudly if the data isn't an ALT,
//!   - missing tables / out-of-range indexes map to the closest
//!     `AddressLoaderError` variant. The SVM driver treats those as
//!     non-fatal — the offending tx is dropped, the rest of the batch runs.

use std::sync::Arc;

use solana_account::ReadableAccount;
use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_message::{
    AddressLoader,
    v0::{LoadedAddresses, MessageAddressTableLookup},
};
use solana_transaction_error::AddressLoaderError;

use crate::state::AccountStore;

#[derive(Clone)]
pub struct StoreAddressLoader {
    store: Arc<AccountStore>,
}

impl StoreAddressLoader {
    pub fn new(store: Arc<AccountStore>) -> Self {
        Self { store }
    }
}

impl AddressLoader for StoreAddressLoader {
    fn load_addresses(
        self,
        lookups: &[MessageAddressTableLookup],
    ) -> Result<LoadedAddresses, AddressLoaderError> {
        let mut writable = Vec::new();
        let mut readonly = Vec::new();

        for lookup in lookups {
            let account = self
                .store
                .get(&lookup.account_key)
                .ok_or(AddressLoaderError::LookupTableAccountNotFound)?;
            let table = AddressLookupTable::deserialize(account.data())
                .map_err(|_| AddressLoaderError::InvalidAccountData)?;

            for &idx in &lookup.writable_indexes {
                let addr = table
                    .addresses
                    .get(idx as usize)
                    .copied()
                    .ok_or(AddressLoaderError::InvalidLookupIndex)?;
                writable.push(addr);
            }
            for &idx in &lookup.readonly_indexes {
                let addr = table
                    .addresses
                    .get(idx as usize)
                    .copied()
                    .ok_or(AddressLoaderError::InvalidLookupIndex)?;
                readonly.push(addr);
            }
        }

        Ok(LoadedAddresses { writable, readonly })
    }
}
