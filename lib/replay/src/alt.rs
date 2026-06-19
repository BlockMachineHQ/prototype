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
            let entry = match self.store.get(&lookup.account_key) {
                Ok(Some(entry)) => entry,
                Ok(None) => {
                    // DIAG (temporary): distinguish "genuinely absent" (in_base=false
                    // → post-snapshot ALT whose create never landed) from "hidden by a
                    // hot tombstone" (in_base=true → overlay deleted an ALT that exists
                    // in the snapshot). The owner/len of the base account confirms it is
                    // really an ALT vs some unrelated account at that key.
                    let base = self.store.base().get(&lookup.account_key).ok().flatten();
                    tracing::warn!(
                        target: "alt_diag",
                        alt = %lookup.account_key,
                        in_base = base.is_some(),
                        base_owner = base.as_ref().map(|v| v.owner.to_string()).unwrap_or_default(),
                        base_len = base.as_ref().map(|v| v.data.len()).unwrap_or(0),
                        "ALT_MISSING"
                    );
                    return Err(AddressLoaderError::LookupTableAccountNotFound);
                }
                Err(_) => return Err(AddressLoaderError::LookupTableAccountNotFound),
            };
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
