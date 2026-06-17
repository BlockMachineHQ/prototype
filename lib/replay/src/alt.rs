use std::sync::Arc;

use solana_account::ReadableAccount;
use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_message::{
    AddressLoader,
    v0::{LoadedAddresses, MessageAddressTableLookup},
};
use solana_transaction_error::AddressLoaderError;

use crate::overlay::OverlayStore;

#[derive(Clone)]
pub struct StoreAddressLoader {
    store: Arc<OverlayStore>,
}

impl StoreAddressLoader {
    pub fn new(store: Arc<OverlayStore>) -> Self {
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
            let entry = self
                .store
                .get(&lookup.account_key)
                .map_err(|_| AddressLoaderError::LookupTableAccountNotFound)?
                .ok_or(AddressLoaderError::LookupTableAccountNotFound)?;
            let table = AddressLookupTable::deserialize(entry.account.data())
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
