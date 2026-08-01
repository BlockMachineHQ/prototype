use std::sync::{Arc, Mutex};

use bm_replay::ports::{AccountReader, ReplayStateError};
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

pub(crate) struct ReaderAddressLoader<'a, A: AccountReader> {
    reader: &'a A,
    current_slot: Slot,
    slot_hashes: Arc<SlotHashes>,
    reader_error: Arc<Mutex<Option<ReplayStateError>>>,
}

impl<A: AccountReader> Clone for ReaderAddressLoader<'_, A> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader,
            current_slot: self.current_slot,
            slot_hashes: self.slot_hashes.clone(),
            reader_error: self.reader_error.clone(),
        }
    }
}

impl<'a, A: AccountReader> ReaderAddressLoader<'a, A> {
    pub(crate) fn new(
        reader: &'a A,
        current_slot: Slot,
        slot_hashes: Arc<SlotHashes>,
        reader_error: Arc<Mutex<Option<ReplayStateError>>>,
    ) -> Self {
        Self {
            reader,
            current_slot,
            slot_hashes,
            reader_error,
        }
    }

    fn load_lookup_into(
        &self,
        lookup: &MessageAddressTableLookup,
        loaded: &mut LoadedAddresses,
    ) -> Result<(), AddressLoaderError> {
        let account = match self.reader.load_account(&lookup.account_key) {
            Ok(Some(account)) => account.account,
            Ok(None) => return Err(AddressLoaderError::LookupTableAccountNotFound),
            Err(error) => {
                let mut first = self.reader_error.lock().unwrap();
                if first.is_none() {
                    *first = Some(error);
                }
                return Err(AddressLoaderError::LookupTableAccountNotFound);
            }
        };
        if account.owner() != &address_lookup_table::id() {
            return Err(AddressLoaderError::InvalidAccountOwner);
        }
        let table = AddressLookupTable::deserialize(account.data())
            .map_err(|_| AddressLoaderError::InvalidAccountData)?;
        let writable = table
            .lookup_iter(
                self.current_slot,
                &lookup.writable_indexes,
                &self.slot_hashes,
            )
            .map_err(into_loader_error)?;
        let readonly = table
            .lookup_iter(
                self.current_slot,
                &lookup.readonly_indexes,
                &self.slot_hashes,
            )
            .map_err(into_loader_error)?;

        loaded.writable.reserve(lookup.writable_indexes.len());
        loaded.readonly.reserve(lookup.readonly_indexes.len());
        for address in writable {
            loaded.writable.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(into_loader_error)?,
            );
        }
        for address in readonly {
            loaded.readonly.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(into_loader_error)?,
            );
        }
        Ok(())
    }
}

fn into_loader_error(error: AddressLookupError) -> AddressLoaderError {
    match error {
        AddressLookupError::LookupTableAccountNotFound => {
            AddressLoaderError::LookupTableAccountNotFound
        }
        AddressLookupError::InvalidAccountOwner => AddressLoaderError::InvalidAccountOwner,
        AddressLookupError::InvalidAccountData => AddressLoaderError::InvalidAccountData,
        AddressLookupError::InvalidLookupIndex => AddressLoaderError::InvalidLookupIndex,
    }
}

impl<A: AccountReader> AddressLoader for ReaderAddressLoader<'_, A> {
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
    use std::{borrow::Cow, collections::BTreeMap, fmt::Display};

    use bm_replay::ports::VersionedAccount;
    use solana_account::AccountSharedData;
    use solana_address_lookup_table_interface::state::LookupTableMeta;
    use solana_pubkey::Pubkey;

    use super::*;

    #[derive(Debug, Eq, PartialEq)]
    struct ReadError;

    impl Display for ReadError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("injected ALT read error")
        }
    }

    impl std::error::Error for ReadError {}

    struct Reader {
        accounts: BTreeMap<Pubkey, VersionedAccount>,
        fail: bool,
    }

    impl AccountReader for Reader {
        fn load_account(
            &self,
            pubkey: &Pubkey,
        ) -> Result<Option<VersionedAccount>, ReplayStateError> {
            if self.fail {
                Err(ReplayStateError::state(ReadError))
            } else {
                Ok(self.accounts.get(pubkey).cloned())
            }
        }
    }

    fn lookup(key: Pubkey) -> MessageAddressTableLookup {
        MessageAddressTableLookup {
            account_key: key,
            writable_indexes: vec![0],
            readonly_indexes: vec![1],
        }
    }

    #[test]
    fn resolves_active_table_and_latches_reader_failure() {
        const CURRENT_SLOT: Slot = 100;
        let key = Pubkey::new_unique();
        let writable = Pubkey::new_unique();
        let readonly = Pubkey::new_unique();
        let table = AddressLookupTable {
            meta: LookupTableMeta {
                last_extended_slot: CURRENT_SLOT - 1,
                ..LookupTableMeta::default()
            },
            addresses: Cow::Owned(vec![writable, readonly]),
        }
        .serialize_for_tests()
        .unwrap();
        let mut table_account = AccountSharedData::new(1, table.len(), &address_lookup_table::id());
        table_account.set_data_from_slice(&table);
        let reader = Reader {
            accounts: BTreeMap::from([(
                key,
                VersionedAccount {
                    account: table_account,
                    modified_slot: 9,
                },
            )]),
            fail: false,
        };
        let error = Arc::new(Mutex::new(None));
        let loaded = ReaderAddressLoader::new(
            &reader,
            CURRENT_SLOT,
            Arc::new(SlotHashes::default()),
            error.clone(),
        )
        .load_addresses(&[lookup(key)])
        .unwrap();
        assert_eq!(loaded.writable, vec![writable]);
        assert_eq!(loaded.readonly, vec![readonly]);
        assert!(error.lock().unwrap().is_none());

        let failing = Reader {
            accounts: BTreeMap::new(),
            fail: true,
        };
        let error = Arc::new(Mutex::new(None));
        let loader = ReaderAddressLoader::new(
            &failing,
            CURRENT_SLOT,
            Arc::new(SlotHashes::default()),
            error.clone(),
        );
        assert_eq!(
            loader.load_addresses(&[lookup(key)]).unwrap_err(),
            AddressLoaderError::LookupTableAccountNotFound
        );
        assert_eq!(
            error.lock().unwrap().as_ref().unwrap().to_string(),
            "replay state: injected ALT read error"
        );
    }
}
