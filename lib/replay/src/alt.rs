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

use crate::overlay::{OverlayAccount, OverlayAccountLocation, OverlayStore};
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
    /// The active slot's private write view: a table created or extended
    /// earlier in the SAME slot must be visible to later transactions'
    /// address loads (the overlay hot tier served this before scratch
    /// routing). `None` on pre-feed paths.
    scratch: Option<Arc<crate::observer::SpeculativeScratch>>,
    current_slot: Slot,
    slot_hashes: Arc<SlotHashes>,
    entry_index: Option<usize>,
}

impl StoreAddressLoader {
    pub fn new(store: Arc<OverlayStore>, current_slot: Slot, slot_hashes: Arc<SlotHashes>) -> Self {
        Self {
            store,
            scratch: None,
            current_slot,
            slot_hashes,
            entry_index: None,
        }
    }

    pub fn with_scratch(mut self, scratch: Arc<crate::observer::SpeculativeScratch>) -> Self {
        self.scratch = Some(scratch);
        self
    }

    pub fn with_entry_index(mut self, entry_index: usize) -> Self {
        self.entry_index = Some(entry_index);
        self
    }

    pub fn current_slot(&self) -> Slot {
        self.current_slot
    }

    pub fn entry_index(&self) -> Option<usize> {
        self.entry_index
    }

    fn load_lookup_into(
        &self,
        lookup: &MessageAddressTableLookup,
        loaded: &mut LoadedAddresses,
    ) -> Result<(), AddressLoaderError> {
        // Scratch-first: a table written earlier this slot (created, extended,
        // deactivated) shadows the committed view for later transactions'
        // address loads. Scratch owns fallback: a private delete must not
        // trigger a second lookup that resurrects the shared account.
        let (account, location): (Option<OverlayAccount>, OverlayAccountLocation) =
            if let Some(scratch) = &self.scratch {
                scratch
                    .get_with_location(&lookup.account_key, self.current_slot)
                    .unwrap_or_else(|e| {
                        panic!(
                            "fatal store error loading ALT {} from scratch: {e}",
                            lookup.account_key
                        )
                    })
            } else {
                // A StoreError is FATAL — masking it as `LookupTableAccountNotFound`
                // would drop real ALT addresses and diverge; a genuinely absent table
                // is the legitimate not-found case.
                self.store
                    .get_with_location(&lookup.account_key)
                    .unwrap_or_else(|e| {
                        panic!("fatal store error loading ALT {}: {e}", lookup.account_key)
                    })
            };
        crate::store_access::read(
            &lookup.account_key,
            account.as_ref().map(|e| &e.account),
            true,
        );
        let Some(account) = account else {
            tracing::warn!(
                slot = self.current_slot,
                entry_index = ?self.entry_index,
                lookup_table = %lookup.account_key,
                ?location,
                writable_indexes = ?lookup.writable_indexes,
                readonly_indexes = ?lookup.readonly_indexes,
                "ALT lookup account is not visible"
            );
            return Err(AddressLoaderError::LookupTableAccountNotFound);
        };
        let account_slot = account.slot;
        let account = account.account;

        // agave checks the owner before deserializing (accounts.rs:117).
        if account.owner() != &address_lookup_table::id() {
            tracing::warn!(
                slot = self.current_slot,
                entry_index = ?self.entry_index,
                lookup_table = %lookup.account_key,
                ?location,
                account_slot,
                owner = %account.owner(),
                data_len = account.data().len(),
                "ALT lookup account has invalid owner"
            );
            return Err(AddressLoaderError::InvalidAccountOwner);
        }

        let lookup_table = AddressLookupTable::deserialize(account.data()).map_err(|error| {
            tracing::warn!(
                slot = self.current_slot,
                entry_index = ?self.entry_index,
                lookup_table = %lookup.account_key,
                ?location,
                account_slot,
                data_len = account.data().len(),
                ?error,
                "ALT lookup account has invalid data"
            );
            AddressLoaderError::InvalidAccountData
        })?;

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
            .map_err(|error| {
                self.log_lookup_error(lookup, location, account_slot, &lookup_table, &error);
                into_address_loader_error(error)
            })?;
        let readonly_addresses = lookup_table
            .lookup_iter(
                self.current_slot,
                &lookup.readonly_indexes,
                &self.slot_hashes,
            )
            .map_err(|error| {
                self.log_lookup_error(lookup, location, account_slot, &lookup_table, &error);
                into_address_loader_error(error)
            })?;

        loaded.writable.reserve(lookup.writable_indexes.len());
        loaded.readonly.reserve(lookup.readonly_indexes.len());
        for address in writable_addresses {
            loaded.writable.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(|error| {
                        self.log_lookup_error(
                            lookup,
                            location,
                            account_slot,
                            &lookup_table,
                            &error,
                        );
                        into_address_loader_error(error)
                    })?,
            );
        }
        for address in readonly_addresses {
            loaded.readonly.push(
                address
                    .ok_or(AddressLookupError::InvalidLookupIndex)
                    .map_err(|error| {
                        self.log_lookup_error(
                            lookup,
                            location,
                            account_slot,
                            &lookup_table,
                            &error,
                        );
                        into_address_loader_error(error)
                    })?,
            );
        }
        Ok(())
    }

    fn log_lookup_error(
        &self,
        lookup: &MessageAddressTableLookup,
        location: crate::overlay::OverlayAccountLocation,
        account_slot: Slot,
        table: &AddressLookupTable<'_>,
        error: &AddressLookupError,
    ) {
        tracing::warn!(
            slot = self.current_slot,
            entry_index = ?self.entry_index,
            lookup_table = %lookup.account_key,
            ?location,
            account_slot,
            writable_indexes = ?lookup.writable_indexes,
            readonly_indexes = ?lookup.readonly_indexes,
            address_count = table.addresses.len(),
            deactivation_slot = table.meta.deactivation_slot,
            last_extended_slot = table.meta.last_extended_slot,
            last_extended_slot_start_index = table.meta.last_extended_slot_start_index,
            ?error,
            "ALT address resolution failed"
        );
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

/// One ALT-owned account write produced by a transaction, summarized for the
/// P0-1 diagnostic log: the table's post-execution activation metadata and
/// address count. Undecodable bytes (an owner match with malformed data)
/// surface as `None` rather than blocking the record.
pub(crate) fn table_write_summary(
    pubkey: &solana_pubkey::Pubkey,
    account: &solana_account::AccountSharedData,
) -> (solana_pubkey::Pubkey, Option<TableSummary>) {
    (
        *pubkey,
        AddressLookupTable::deserialize(account.data())
            .ok()
            .map(|table| TableSummary {
                address_count: table.addresses.len(),
                deactivation_slot: table.meta.deactivation_slot,
                last_extended_slot: table.meta.last_extended_slot,
                last_extended_slot_start_index: table.meta.last_extended_slot_start_index,
            }),
    )
}

/// Decoded activation metadata of one written table account, logged via
/// `Debug` by the P0-1 outcome recorder.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub(crate) struct TableSummary {
    pub address_count: usize,
    pub deactivation_slot: Slot,
    pub last_extended_slot: Slot,
    pub last_extended_slot_start_index: u8,
}

/// P0-1 required diagnostic: record the outcome of every transaction that
/// invokes the address-lookup-table builtin (create / extend / deactivate /
/// freeze / close) together with its resulting table writes, so a later
/// missing/inactive-ALT fatal can be traced back to whether the table's
/// creating or mutating transaction actually landed and what state it left.
/// Structured `tracing` only — no high-cardinality metrics labels.
///
/// `table_writes` carries the successful post-state table writes (empty for
/// failed / fees-only / not-processed transactions); `writable_static_keys` is
/// the full writable static-key set, logged for failures because an ALT tx's
/// table account is always among them.
pub(crate) fn record_alt_program_outcome(
    slot: Slot,
    tx_index: usize,
    position: Option<crate::driver::TransactionPosition>,
    signature: &solana_signature::Signature,
    outcome: AltTxAuditOutcome,
    table_writes: &[(solana_pubkey::Pubkey, Option<TableSummary>)],
    writable_static_keys: &[solana_pubkey::Pubkey],
) {
    match outcome {
        AltTxAuditOutcome::ExecutedOk => tracing::info!(
            slot,
            task_id = position.map(|p| p.task_id),
            entry_index = position.map(|p| p.entry_index),
            transaction_index = tx_index,
            tx_index,
            %signature,
            ?table_writes,
            ?writable_static_keys,
            "ALT-program transaction executed successfully"
        ),
        AltTxAuditOutcome::ExecutedFailed(error) => tracing::warn!(
            slot,
            task_id = position.map(|p| p.task_id),
            entry_index = position.map(|p| p.entry_index),
            transaction_index = tx_index,
            tx_index,
            %signature,
            error,
            ?writable_static_keys,
            "ALT-program transaction executed with failure — table NOT updated"
        ),
        AltTxAuditOutcome::FeesOnly(error) => tracing::warn!(
            slot,
            task_id = position.map(|p| p.task_id),
            entry_index = position.map(|p| p.entry_index),
            transaction_index = tx_index,
            tx_index,
            %signature,
            error,
            ?writable_static_keys,
            "ALT-program transaction fees-only (load error) — table NOT updated"
        ),
        AltTxAuditOutcome::NotProcessed(error) => tracing::warn!(
            slot,
            task_id = position.map(|p| p.task_id),
            entry_index = position.map(|p| p.entry_index),
            transaction_index = tx_index,
            tx_index,
            %signature,
            error,
            ?writable_static_keys,
            "ALT-program transaction not processed (check error) — table NOT updated"
        ),
    }
}

/// Classified per-transaction outcome for [`record_alt_program_outcome`].
#[derive(Clone, Debug)]
pub(crate) enum AltTxAuditOutcome {
    ExecutedOk,
    ExecutedFailed(String),
    FeesOnly(String),
    NotProcessed(String),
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
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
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
    fn scratch_deletes_do_not_resurrect_shared_tables() {
        use solana_account::WritableAccount;
        let key = Pubkey::new_unique();
        let address = Pubkey::new_unique();
        let (loader, dir, overlay) = loader_with(
            key,
            address_lookup_table::id(),
            table_bytes(LookupTableMeta::default(), vec![address]),
        );
        let original = overlay.get(&key).unwrap().unwrap().account;
        for explicit_delete in [false, true] {
            let scratch = Arc::new(crate::observer::SpeculativeScratch::for_slot(
                overlay.clone(),
                CURRENT_SLOT,
            ));
            // A miss is read-through with its real provenance, not Scratch.
            assert_eq!(
                scratch.get_with_location(&key, CURRENT_SLOT).unwrap().1,
                OverlayAccountLocation::Delta
            );
            let private_loader = loader.clone().with_scratch(scratch.clone());
            if explicit_delete {
                scratch.stage_delete(key);
            } else {
                let mut closed = original.clone();
                closed.set_lamports(0); // leave decodable stale ALT bytes
                scratch.stage_write(key, closed);
            }
            assert_eq!(
                private_loader
                    .clone()
                    .load_addresses(&[lookup_for(key, vec![0], vec![])]),
                Err(AddressLoaderError::LookupTableAccountNotFound)
            );
            assert!(overlay.get(&key).unwrap().is_some());
            scratch.stage_write(key, original.clone());
            assert_eq!(
                private_loader
                    .load_addresses(&[lookup_for(key, vec![0], vec![])])
                    .unwrap()
                    .writable,
                vec![address]
            );
        }
        drop(loader);
        drop(overlay);
        std::fs::remove_dir_all(dir).unwrap();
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

    // ----- P0-1 lifecycle regression suite -----
    //
    // The 2026-08-16 D1 fatal (`docs/reports/2026-08-16-v01-d1-missing-alt-fatal.md`)
    // left no way to distinguish a physically absent table from an
    // inactive-classified one, and the report's required next diagnostic
    // includes regression coverage for the full post-snapshot lifecycle:
    // create → (next-slot) activation → extension activation → deactivation
    // cooldown → close tombstone → hot-to-delta tier visibility.

    /// Wait until the flush worker has drained the sealed slot (hot map
    /// emptied and the write is durable in the delta tier). Bounded so a
    /// worker failure fails the test rather than hanging it.
    fn wait_flushed(overlay: &OverlayStore) {
        for _ in 0..500 {
            if overlay.hot_len() == 0 {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        panic!("flush worker did not drain the hot map in 2.5s");
    }

    fn table_account(
        meta: LookupTableMeta,
        addresses: Vec<Pubkey>,
    ) -> solana_account::AccountSharedData {
        let bytes = table_bytes(meta, addresses);
        let mut account =
            solana_account::AccountSharedData::new(1, bytes.len(), &address_lookup_table::id());
        account.set_data_from_slice(&bytes);
        account
    }

    /// A loader at `slot` over `overlay` with the given SlotHashes entries.
    fn loader_at(
        overlay: &Arc<OverlayStore>,
        slot: Slot,
        slot_hashes: &[(Slot, solana_hash::Hash)],
    ) -> StoreAddressLoader {
        StoreAddressLoader::new(
            overlay.clone(),
            slot,
            Arc::new(SlotHashes::new(slot_hashes)),
        )
    }

    /// Post-snapshot CREATE: the table never existed in the base; a replayed
    /// create transaction's write lands in the hot tier, resolves immediately
    /// for its earlier addresses, and stays visible after the flush moves it
    /// to the delta tier (hot-to-delta visibility).
    #[test]
    fn post_snapshot_create_is_visible_in_hot_and_after_flush_in_delta() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let overlay = Arc::new(overlay);

        let table_key = Pubkey::new_unique();
        let address = Pubkey::new_unique();
        let create_slot: Slot = 500;
        // The ALT program's create write: authority table, no addresses yet,
        // last_extended_slot = the creating slot.
        let create_meta = LookupTableMeta {
            last_extended_slot: create_slot,
            ..LookupTableMeta::default()
        };
        overlay
            .stage_commit(
                create_slot,
                vec![(table_key, table_account(create_meta, vec![]))],
            )
            .unwrap();

        // The write is visible from the hot tier BEFORE any flush.
        let (account, location) = overlay.get_with_location(&table_key).unwrap();
        assert!(account.is_some(), "created table visible in hot tier");
        assert_eq!(location, crate::overlay::OverlayAccountLocation::Hot);

        // Seal + flush, then resolve from a later slot (index 0 = the one
        // address a subsequent extend added before slot 1_000).
        overlay.seal_slot(create_slot).unwrap();
        wait_flushed(&overlay);
        let (account, location) = overlay.get_with_location(&table_key).unwrap();
        assert!(account.is_some(), "created table visible after flush");
        assert_eq!(location, crate::overlay::OverlayAccountLocation::Delta);

        // Extend at slot 600 (one address), then a loader at slot 1_000 must
        // resolve index 0 through the delta tier.
        let extend_meta = LookupTableMeta {
            last_extended_slot: 600,
            last_extended_slot_start_index: 0,
            ..LookupTableMeta::default()
        };
        overlay
            .stage_commit(
                600,
                vec![(table_key, table_account(extend_meta, vec![address]))],
            )
            .unwrap();
        overlay.seal_slot(600).unwrap();
        wait_flushed(&overlay);

        let loader = loader_at(&overlay, 1_000, &[]);
        let loaded = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![address]);
        drop(overlay);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// EXTENSION activation: addresses added in slot S are NOT active in slot
    /// S (InvalidLookupIndex) but resolve in slot S+1 — through both the hot
    /// tier (pre-flush) and the delta tier (post-flush).
    #[test]
    fn extension_written_this_slot_activates_next_slot() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let overlay = Arc::new(overlay);

        let table_key = Pubkey::new_unique();
        let a0 = Pubkey::new_unique();
        let a1 = Pubkey::new_unique();
        let extend_slot: Slot = 1_000;
        let extend_meta = LookupTableMeta {
            last_extended_slot: extend_slot,
            last_extended_slot_start_index: 1,
            ..LookupTableMeta::default()
        };
        overlay
            .stage_commit(
                extend_slot,
                vec![(table_key, table_account(extend_meta, vec![a0, a1]))],
            )
            .unwrap();

        // Same slot: index 1 (added this slot) is inactive → InvalidLookupIndex;
        // index 0 (pre-existing) still resolves — both from the hot tier.
        // (`load_addresses` consumes the loader, so one per call.)
        let err = loader_at(&overlay, extend_slot, &[])
            .load_addresses(&[lookup_for(table_key, vec![1], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::InvalidLookupIndex);
        let loaded = loader_at(&overlay, extend_slot, &[])
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![a0]);

        // Next slot: the extension is active (still hot).
        let loader = loader_at(&overlay, extend_slot + 1, &[]);
        let loaded = loader
            .load_addresses(&[lookup_for(table_key, vec![1], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![a1]);

        // And after the flush moves the write to the delta tier.
        overlay.seal_slot(extend_slot).unwrap();
        wait_flushed(&overlay);
        let loader = loader_at(&overlay, extend_slot + 1, &[]);
        let loaded = loader
            .load_addresses(&[lookup_for(table_key, vec![1], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![a1]);
        drop(overlay);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// DEACTIVATION cooldown: a table deactivated at slot D stays active
    /// (resolvable) while D is still within SlotHashes, including at the exact
    /// deactivation slot, and becomes inactive — mapped to
    /// `LookupTableAccountNotFound` — once D has fallen out of the window.
    #[test]
    fn deactivation_cooldown_follows_slot_hashes() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let overlay = Arc::new(overlay);

        let table_key = Pubkey::new_unique();
        let address = Pubkey::new_unique();
        let deactivation_slot: Slot = 990;
        let meta = LookupTableMeta {
            deactivation_slot,
            last_extended_slot: 500,
            ..LookupTableMeta::default()
        };
        overlay
            .stage_commit(990, vec![(table_key, table_account(meta, vec![address]))])
            .unwrap();
        overlay.seal_slot(990).unwrap();
        wait_flushed(&overlay);

        let slot_hashes = (500..=999)
            .rev()
            .map(|slot| (slot, solana_hash::Hash::new_unique()))
            .collect::<Vec<_>>();

        // At the exact deactivation slot: Deactivating counts as active.
        let loader = loader_at(&overlay, deactivation_slot, &slot_hashes);
        let loaded = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![address]);

        // Later slot, deactivation slot still inside SlotHashes → active.
        let loader = loader_at(&overlay, 1_000, &slot_hashes);
        let loaded = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap();
        assert_eq!(loaded.writable, vec![address]);

        // The deactivation slot fell out of the (shortened) window → inactive,
        // reported as LookupTableAccountNotFound with the tier context logged.
        let short_hashes = vec![(999, solana_hash::Hash::new_unique())];
        let loader = loader_at(&overlay, 1_000, &short_hashes);
        let err = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::LookupTableAccountNotFound);
        drop(overlay);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// CLOSE/DELETE: a zero-lamport write is a hot tombstone that hides the
    /// table immediately (in-slot close → next tx in the SAME slot must see
    /// not-found), and the deletion is durable after the flush.
    #[test]
    fn close_tombstone_hides_table_immediately_and_durably() {
        let dir = temp_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, _worker) = OverlayStore::spawn(base, 0);
        let overlay = Arc::new(overlay);

        let table_key = Pubkey::new_unique();
        let address = Pubkey::new_unique();
        let meta = LookupTableMeta {
            last_extended_slot: 500,
            ..LookupTableMeta::default()
        };
        overlay
            .stage_commit(600, vec![(table_key, table_account(meta, vec![address]))])
            .unwrap();
        overlay.seal_slot(600).unwrap();
        wait_flushed(&overlay);

        // Close in slot 1_000: zero-lamport tombstone.
        overlay
            .stage_commit(
                1_000,
                vec![(
                    table_key,
                    solana_account::AccountSharedData::new(0, 0, &address_lookup_table::id()),
                )],
            )
            .unwrap();
        let loader = loader_at(&overlay, 1_000, &[]);
        let err = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::LookupTableAccountNotFound);

        overlay.seal_slot(1_000).unwrap();
        wait_flushed(&overlay);
        let loader = loader_at(&overlay, 1_001, &[]);
        let err = loader
            .load_addresses(&[lookup_for(table_key, vec![0], vec![])])
            .unwrap_err();
        assert_eq!(err, AddressLoaderError::LookupTableAccountNotFound);
        drop(overlay);
        let _ = std::fs::remove_dir_all(dir);
    }
}
