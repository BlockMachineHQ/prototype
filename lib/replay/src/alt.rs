use std::sync::Arc;

use solana_account::ReadableAccount;
use solana_address_lookup_table_interface::{error::AddressLookupError, state::AddressLookupTable};
use solana_clock::Slot;
use solana_message::{
    AddressLoader,
    v0::{LoadedAddresses, MessageAddressTableLookup},
};
use solana_sdk_ids::address_lookup_table;
use solana_slot_hashes::SlotHashes;
use solana_transaction_error::AddressLoaderError;

use crate::overlay::OverlayStore;

/// Resolves v0 address-lookup-table accounts from the overlay, byte-faithful to
/// agave's `Accounts::load_lookup_table_addresses_into`
/// (accounts-db/src/accounts.rs) + the ALT interface's gated `lookup`: it checks
/// the table-account owner, then resolves indexes through `AddressLookupTable::
/// lookup(current_slot, .., slot_hashes)`, which enforces `meta.is_active`
/// (deactivation + slot-hashes cooldown) and `get_active_addresses_len`
/// (addresses extended in the current slot are not yet active). `current_slot`
/// is the slot being replayed (agave's `ancestors.max_slot()`); `slot_hashes`
/// is that slot's SlotHashes sysvar (already synthesized by `prepare_slot`).
#[derive(Clone)]
pub struct StoreAddressLoader {
    store: Arc<OverlayStore>,
    current_slot: Slot,
    slot_hashes: Arc<SlotHashes>,
}

impl StoreAddressLoader {
    pub fn new(store: Arc<OverlayStore>, current_slot: Slot, slot_hashes: Arc<SlotHashes>) -> Self {
        Self {
            store,
            current_slot,
            slot_hashes,
        }
    }

    fn load_lookup_into(
        &self,
        lookup: &MessageAddressTableLookup,
        loaded: &mut LoadedAddresses,
    ) -> Result<(), AddressLoaderError> {
        // A StoreError is FATAL — masking it as `LookupTableAccountNotFound`
        // would drop real ALT addresses and diverge; a genuinely absent table
        // is the legitimate not-found case.
        let account = self
            .store
            .get(&lookup.account_key)
            .unwrap_or_else(|e| {
                panic!("fatal store error loading ALT {}: {e}", lookup.account_key)
            })
            .ok_or(AddressLoaderError::LookupTableAccountNotFound)?
            .account;

        // agave checks the owner before deserializing (accounts.rs:117).
        if account.owner() != &address_lookup_table::id() {
            return Err(AddressLoaderError::InvalidAccountOwner);
        }

        let lookup_table = AddressLookupTable::deserialize(account.data())
            .map_err(|_| AddressLoaderError::InvalidAccountData)?;

        // agave 4.1 `load_lookup_table_addresses_into` shape
        // (accounts-db/src/accounts.rs:124-157): `lookup_iter` runs the same
        // is_active + active-addresses-len gating as `lookup`, then reserve +
        // push straight into the output — no intermediate Vec per index list,
        // and identical InvalidLookupIndex semantics on any out-of-range index.
        let writable_addresses = lookup_table
            .lookup_iter(
                self.current_slot,
                &lookup.writable_indexes,
                &self.slot_hashes,
            )
            .map_err(into_address_loader_error)?;
        let readonly_addresses = lookup_table
            .lookup_iter(
                self.current_slot,
                &lookup.readonly_indexes,
                &self.slot_hashes,
            )
            .map_err(into_address_loader_error)?;

        loaded.writable.reserve(lookup.writable_indexes.len());
        loaded.readonly.reserve(lookup.readonly_indexes.len());
        for address in writable_addresses {
            loaded.writable.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(into_address_loader_error)?,
            );
        }
        for address in readonly_addresses {
            loaded.readonly.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(into_address_loader_error)?,
            );
        }
        Ok(())
    }
}

/// Mirrors agave's `into_address_loader_error`
/// (runtime/src/bank/address_lookup_table.rs).
fn into_address_loader_error(err: AddressLookupError) -> AddressLoaderError {
    match err {
        AddressLookupError::LookupTableAccountNotFound => {
            AddressLoaderError::LookupTableAccountNotFound
        }
        AddressLookupError::InvalidAccountOwner => AddressLoaderError::InvalidAccountOwner,
        AddressLookupError::InvalidAccountData => AddressLoaderError::InvalidAccountData,
        AddressLookupError::InvalidLookupIndex => AddressLoaderError::InvalidLookupIndex,
    }
}

impl AddressLoader for StoreAddressLoader {
    fn load_addresses(
        self,
        lookups: &[MessageAddressTableLookup],
    ) -> Result<LoadedAddresses, AddressLoaderError> {
        let mut loaded = LoadedAddresses::default();
        for lookup in lookups {
            self.load_lookup_into(lookup, &mut loaded)?;
        }
        Ok(loaded)
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::time::{SystemTime, UNIX_EPOCH};

    use bm_store::{AccountWrite, AccountsStore};
    use solana_address_lookup_table_interface::state::LookupTableMeta;
    use solana_clock::Slot;
    use solana_pubkey::Pubkey;
    use solana_slot_hashes::SlotHashes;

    use super::*;
    use crate::overlay::OverlayStore;

    const CURRENT_SLOT: Slot = 1_000;

    fn temp_dir() -> std::path::PathBuf {
        // Unique per call: parallel tests can observe the same nanosecond clock,
        // so a monotonic counter avoids two stores sharing a directory.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bm-replay-alt-test-{}-{nanos}-{seq}",
            std::process::id()
        ))
    }

    fn table_bytes(meta: LookupTableMeta, addresses: Vec<Pubkey>) -> Vec<u8> {
        AddressLookupTable {
            meta,
            addresses: Cow::Owned(addresses),
        }
        .serialize_for_tests()
        .unwrap()
    }

    /// Commit one account at `key` into a fresh store, spawn the overlay over it,
    /// and build a loader for `CURRENT_SLOT` with empty SlotHashes. The returned
    /// `Arc<OverlayStore>` must be kept alive for the loader's reads; the flush
    /// worker handle is detached (the test never flushes, only reads).
    fn loader_with(
        key: Pubkey,
        owner: Pubkey,
        data: Vec<u8>,
    ) -> (StoreAddressLoader, std::path::PathBuf, Arc<OverlayStore>) {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        base.commit_slot(
            1,
            &[AccountWrite {
                pubkey: key,
                lamports: 1,
                rent_epoch: 0,
                owner,
                executable: false,
                data: &data,
            }],
            &[],
            None,
        )
        .unwrap();
        let (overlay, _worker) = OverlayStore::spawn(base, 1024, 0);
        let overlay = Arc::new(overlay);
        let loader = StoreAddressLoader::new(
            overlay.clone(),
            CURRENT_SLOT,
            Arc::new(SlotHashes::new(&[])),
        );
        (loader, dir, overlay)
    }

    fn lookup_for(key: Pubkey, writable: Vec<u8>, readonly: Vec<u8>) -> MessageAddressTableLookup {
        MessageAddressTableLookup {
            account_key: key,
            writable_indexes: writable,
            readonly_indexes: readonly,
        }
    }

    #[test]
    fn resolves_active_table() {
        let key = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();
        let meta = LookupTableMeta {
            last_extended_slot: CURRENT_SLOT - 1, // extended before this slot → active
            ..LookupTableMeta::default()
        };
        let (loader, dir, _overlay) = loader_with(
            key,
            address_lookup_table::id(),
            table_bytes(meta, vec![a, b]),
        );

        let loaded = loader
            .load_addresses(&[lookup_for(key, vec![0], vec![1])])
            .unwrap();
        assert_eq!(loaded.writable, vec![a]);
        assert_eq!(loaded.readonly, vec![b]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_non_alt_owner() {
        let key = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        let meta = LookupTableMeta {
            last_extended_slot: CURRENT_SLOT - 1,
            ..LookupTableMeta::default()
        };
        // Real ALT bytes, but owned by some other program → InvalidAccountOwner.
        let (loader, dir, _overlay) =
            loader_with(key, Pubkey::new_unique(), table_bytes(meta, vec![a]));

        let err = loader
            .load_addresses(&[lookup_for(key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::InvalidAccountOwner);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_deactivated_table() {
        let key = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        // Deactivated long ago and absent from the (empty) SlotHashes → no longer
        // active → agave returns LookupTableAccountNotFound.
        let meta = LookupTableMeta {
            deactivation_slot: CURRENT_SLOT - 500,
            last_extended_slot: CURRENT_SLOT - 1,
            ..LookupTableMeta::default()
        };
        let (loader, dir, _overlay) =
            loader_with(key, address_lookup_table::id(), table_bytes(meta, vec![a]));

        let err = loader
            .load_addresses(&[lookup_for(key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::LookupTableAccountNotFound);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_index_extended_this_slot() {
        let key = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        // Extended in the current slot → its addresses are not yet active, so
        // index 0 is out of the active range → InvalidLookupIndex.
        let meta = LookupTableMeta {
            last_extended_slot: CURRENT_SLOT,
            last_extended_slot_start_index: 0,
            ..LookupTableMeta::default()
        };
        let (loader, dir, _overlay) =
            loader_with(key, address_lookup_table::id(), table_bytes(meta, vec![a]));

        let err = loader
            .load_addresses(&[lookup_for(key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::InvalidLookupIndex);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn missing_table_is_not_found() {
        let key = Pubkey::new_unique();
        // Commit an unrelated account; look up a different key.
        let (loader, dir, _overlay) = loader_with(
            Pubkey::new_unique(),
            address_lookup_table::id(),
            vec![0u8; 56],
        );

        let err = loader
            .load_addresses(&[lookup_for(key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::LookupTableAccountNotFound);
        let _ = std::fs::remove_dir_all(dir);
    }
}
