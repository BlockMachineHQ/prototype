use agave_fs::io_setup::IoSetupState;
#[path = "support/allocation.rs"]
mod allocation;
use agave_snapshots::{SnapshotArchiveKind, SnapshotKind};
use bm_native_store::{SnapshotTransferProof, TransferFileIdentity, View};
use bm_store::{
    AccountsStore, IndexEntry, accounts_dir, write_base_registry, write_base_shard_index,
    write_bootstrap_meta,
};
use solana_account::{Account, AccountSharedData, ReadableAccount, WritableAccount};
use solana_accounts_db::{
    append_vec::AppendVec,
    external_backend::{ExternalAccountBackend, VerifiedSnapshotImage},
    partitioned_rewards::PartitionedEpochRewardsConfig,
};
use solana_clock::Slot;
use solana_genesis_config::GenesisConfig;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_runtime::{
    bank::Bank,
    bank_forks::BankForks,
    genesis_utils::{ValidatorVoteKeypairs, create_genesis_config_with_vote_accounts},
    runtime_config::RuntimeConfig,
    serde_snapshot::{SnapshotManifest, SnapshotStreams},
    snapshot_package::SnapshotPackage,
};
use solana_signer::Signer;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufReader, Cursor},
    path::Path,
    sync::Arc,
};

const BUDGET: usize = 128 * 1024 * 1024;
type Batch = (Slot, Vec<(Pubkey, AccountSharedData)>);
struct Fixture {
    genesis: GenesisConfig,
    mint: Keypair,
    // Live fixture parent control: native reconstruction helpers are pub(crate).
    control: Arc<Bank>,
    control_forks: Arc<std::sync::RwLock<BankForks>>,
    full: Vec<u8>,
    incremental: Option<Vec<u8>>,
    status: Vec<u8>,
    manifest: SnapshotManifest,
    image: VerifiedSnapshotImage,
    batches: Vec<Batch>,
    winners: BTreeMap<Pubkey, (AccountSharedData, Slot)>,
    old: Pubkey,
    rewritten: Pubkey,
    deleted: Pubkey,
    source: SnapshotTransferProof,
}

fn serialize(bank: &Bank, base: Option<Slot>) -> (Vec<u8>, Vec<u8>, VerifiedSnapshotImage) {
    serialize_with(bank, base, |_| {})
}

fn serialize_with(
    bank: &Bank,
    base: Option<Slot>,
    mutate: impl FnOnce(&mut SnapshotPackage),
) -> (Vec<u8>, Vec<u8>, VerifiedSnapshotImage) {
    let kind = base.map_or(SnapshotArchiveKind::Full, SnapshotArchiveKind::Incremental);
    let mut package = SnapshotPackage::new(
        SnapshotKind::Archive(kind),
        bank,
        bank.get_snapshot_storages(base),
        bank.status_cache.read().unwrap().root_slot_deltas(),
    );
    mutate(&mut package);
    let fields = &package.bank_snapshot_package.bank_fields;
    let image = VerifiedSnapshotImage {
        slot: fields.slot,
        bank_hash: fields.hash,
        accounts_lt_hash: fields.accounts_lt_hash.clone(),
        capitalization: fields.capitalization,
        accounts_data_len: fields.accounts_data_len,
    };
    let dir = tempfile::tempdir().unwrap();
    // Public production writer calls serialize_bank_snapshot_into and the
    // private canonical status-cache serializer; no wire fields are fabricated.
    solana_runtime::snapshot_utils::serialize_snapshot(
        dir.path(),
        agave_snapshots::SnapshotVersion::default(),
        package.bank_snapshot_package,
        &package.snapshot_storages,
        false,
        &IoSetupState::default(),
    )
    .unwrap();
    let snapshot = dir.path().join(bank.slot().to_string());
    (
        fs::read(snapshot.join(bank.slot().to_string())).unwrap(),
        fs::read(snapshot.join("status_cache")).unwrap(),
        image,
    )
}

impl Fixture {
    fn new(incremental: bool) -> Self {
        Self::with_extra_accounts(incremental, 0)
    }

    fn with_extra_accounts(incremental: bool, count: u32) -> Self {
        let info = create_genesis_config_with_vote_accounts(
            10_000_000_000,
            &[ValidatorVoteKeypairs::new_rand()],
            vec![1_000_000_000],
        );
        let mut genesis = info.genesis_config;
        for n in 0..count {
            let mut key = [0; 32];
            key[0] = 7;
            key[1..5].copy_from_slice(&n.to_be_bytes());
            genesis.accounts.insert(
                Pubkey::new_from_array(key),
                Account::new(10_000, 0, &solana_system_interface::program::id()),
            );
        }
        let old = Pubkey::new_unique();
        genesis.accounts.insert(
            old,
            Account::new(10_000_000, 37, &solana_system_interface::program::id()),
        );
        let rewritten = Pubkey::new_unique();
        let deleted = Keypair::new();
        genesis.accounts.insert(
            rewritten,
            Account::new(10_000_000, 19, &solana_system_interface::program::id()),
        );
        genesis.accounts.insert(
            deleted.pubkey(),
            Account::new(10_000_000, 0, &solana_system_interface::program::id()),
        );
        // Production constructor: new_for_tests overrides FeeStructure from
        // genesis, whereas native snapshot restore uses the runtime default.
        let forks = BankForks::new_rw_arc(Bank::new_from_genesis(
            &genesis,
            Arc::default(),
            vec![],
            None,
            solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
            None,
            None,
            Arc::default(),
            None,
            None,
        ));
        let zero = forks.read().unwrap().root_bank();
        zero.freeze();
        let mut batches = vec![(0, zero.get_all_accounts_modified_since_parent())];
        let full_bank = Arc::new(Bank::new_from_parent(zero.clone(), leader(&zero, 3), 3));
        full_bank
            .transfer(123, &info.mint_keypair, &Pubkey::new_unique())
            .unwrap();
        full_bank.freeze();
        batches.push((3, full_bank.get_all_accounts_modified_since_parent()));
        full_bank.squash();
        Bank::calculate_and_set_block_id_for_dcou(&full_bank);
        full_bank.force_flush_accounts_cache();
        let (full, mut status, mut image) = serialize(&full_bank, None);
        let mut manifest = SnapshotManifest {
            full: (3, full_bank.get_snapshot_hash()),
            incremental: None,
        };
        let (control, incremental) = if incremental {
            let bank = Arc::new(Bank::new_from_parent(
                full_bank.clone(),
                leader(&full_bank, 7),
                7,
            ));
            bank.transfer(234, &info.mint_keypair, &Pubkey::new_unique())
                .unwrap();
            bank.store_account(&rewritten, &full_bank.get_account(&rewritten).unwrap());
            // Real one-signature native transfer drains the source. Fee value
            // comes from this native Bank, not a fixture protocol default.
            bank.transfer(
                bank.get_balance(&deleted.pubkey()) - bank.fee_structure().lamports_per_signature,
                &deleted,
                &info.mint_keypair.pubkey(),
            )
            .unwrap();
            bank.freeze();
            batches.push((7, bank.get_all_accounts_modified_since_parent()));
            bank.squash();
            Bank::calculate_and_set_block_id_for_dcou(&bank);
            bank.force_flush_accounts_cache();
            let (bytes, s, i) = serialize(&bank, Some(3));
            status = s;
            image = i;
            manifest.incremental = Some((7, bank.get_snapshot_hash()));
            (bank, Some(bytes))
        } else {
            (full_bank, None)
        };
        let mut winners = BTreeMap::new();
        for (slot, batch) in &batches {
            for (k, a) in batch {
                winners.insert(*k, (a.clone(), *slot));
            }
        }
        assert_eq!(winners[&old].1, 0);
        let control_forks = BankForks::new_rw_arc(Arc::try_unwrap(control).unwrap());
        let control = control_forks.read().unwrap().root_bank();
        let source = SnapshotTransferProof::capture_native(
            &control,
            batches
                .iter()
                .enumerate()
                .map(|(id, (slot, _))| TransferFileIdentity {
                    slot: *slot,
                    id: id as u64,
                })
                .collect(),
            BUDGET,
        )
        .unwrap();
        Self {
            genesis,
            mint: info.mint_keypair,
            control,
            control_forks,
            full,
            incremental,
            status,
            manifest,
            image,
            batches,
            winners,
            old,
            rewritten,
            deleted: deleted.pubkey(),
            source,
        }
    }

    fn disk(&self, path: &Path) -> Vec<(Slot, IndexEntry)> {
        let accounts = accounts_dir(path).unwrap();
        let mut registry = Vec::new();
        let mut winners = BTreeMap::new();
        let mut locations = Vec::new();
        // Each file is written by native AppendVec; retain older overwritten
        // records on disk, selecting the full+incremental winner only in the index.
        for (id, (slot, batch)) in self.batches.iter().enumerate() {
            let filename = format!("{slot}.{id}");
            let av = AppendVec::new(accounts.join(&filename), true, 16 * 1024 * 1024);
            let refs: Vec<_> = batch.iter().map(|(k, a)| (k, a)).collect();
            let written = av.append_accounts(&(*slot, refs.as_slice()), 0).unwrap();
            assert_eq!(written.offsets.len(), batch.len());
            for ((key, account), offset) in batch.iter().zip(written.offsets) {
                locations.push((
                    *slot,
                    IndexEntry {
                        pubkey: key.to_bytes(),
                        av_index: id as u32,
                        _pad: 0,
                        offset: offset as u64,
                    },
                ));
                winners.insert(
                    *key,
                    (
                        account.lamports(),
                        IndexEntry {
                            pubkey: key.to_bytes(),
                            av_index: id as u32,
                            _pad: 0,
                            offset: offset as u64,
                        },
                    ),
                );
            }
            av.flush().unwrap();
            av.disable_remove_on_drop();
            registry.push(filename);
        }
        for shard in 0..=255u8 {
            let entries: Vec<_> = winners
                .values()
                .filter(|(lamports, e)| *lamports != 0 && e.pubkey[0] == shard)
                .map(|(_, e)| *e)
                .collect();
            write_base_shard_index(path, shard, &entries).unwrap();
        }
        write_base_registry(path, &registry).unwrap();
        write_bootstrap_meta(path, self.image.slot).unwrap();
        locations
    }

    fn restore(
        &self,
        view: &Arc<View>,
    ) -> solana_accounts_db::external_backend::BackendResult<Bank> {
        self.restore_inputs(
            view,
            &self.full,
            &self.status,
            self.manifest,
            self.incremental.as_ref().map(|_| 3),
        )
    }
    fn restore_inputs(
        &self,
        view: &Arc<View>,
        bytes: &[u8],
        status: &[u8],
        manifest: SnapshotManifest,
        archive_base: Option<Slot>,
    ) -> solana_accounts_db::external_backend::BackendResult<Bank> {
        let mut full = BufReader::new(Cursor::new(bytes));
        let mut incremental = self
            .incremental
            .as_deref()
            .map(|b| BufReader::new(Cursor::new(b)));
        view.restore_snapshot(
            &mut SnapshotStreams {
                full_snapshot_stream: &mut full,
                incremental_snapshot_stream: incremental.as_mut(),
            },
            status,
            manifest,
            archive_base,
            &self.genesis,
            &RuntimeConfig::default(),
            PartitionedEpochRewardsConfig::default(),
        )
    }
}

fn leader(bank: &Bank, slot: Slot) -> solana_leader_schedule::SlotLeader {
    let (epoch, index) = bank.epoch_schedule().get_epoch_and_slot_index(slot);
    solana_runtime::leader_schedule_utils::leader_schedule(epoch, bank)
        .unwrap()
        .get_slot_leader_at_index(index as usize)
}
fn compare(external: &Bank, control: &Bank, keys: impl IntoIterator<Item = Pubkey>) {
    for key in keys {
        assert_eq!(
            external.get_account_modified_slot(&key),
            control.get_account_modified_slot(&key),
            "slot {} account {key}",
            external.slot()
        );
    }
    assert_eq!(external.hash(), control.hash(), "slot {}", external.slot());
    assert_eq!(external.capitalization(), control.capitalization());
    assert_eq!(
        external.load_accounts_data_size(),
        control.load_accounts_data_size()
    );
    assert_eq!(
        external.get_bank_hash_stats(),
        control.get_bank_hash_stats()
    );
    assert_eq!(external.epoch_stakes_map(), control.epoch_stakes_map());
}

fn continuation(incremental: bool, last: Slot) {
    let f = Fixture::new(incremental);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    f.disk(&path);
    let view = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap();
    assert_eq!(view.budget_used(), 512); // no RAM base anchors
    assert!(view.mark_root().is_err());
    assert!(AccountsStore::open(&path).is_err()); // continuous lifecycle lock
    let external = f.restore(&view).unwrap();
    assert_eq!(external.bank_id(), 0);
    assert!(external.parent().is_none());
    let status = |bank: &Bank| {
        bank.status_cache
            .read()
            .unwrap()
            .root_slot_deltas()
            .into_iter()
            .map(|(slot, rooted, entries)| (slot, (rooted, entries.lock().unwrap().clone())))
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(status(&external), status(&f.control));
    compare(&external, &f.control, f.winners.keys().copied());
    for (key, (a, slot)) in &f.winners {
        if a.lamports() != 0 {
            assert_eq!(view.load(key).unwrap(), Some((a.clone(), *slot)));
        }
    }
    assert!(view.mark_root().is_err()); // successful restore alone isn't a receipt
    let ef = BankForks::new_rw_arc(external);
    let mut control = f.control.clone();
    view.mark_root().unwrap();
    assert_eq!(view.durable_slot(), f.image.slot);
    assert_eq!(view.preflight_disk_reads(), 0); // no duplicate base writes
    let snapshot_reader = ef
        .read()
        .unwrap()
        .root_bank()
        .frozen_external_account_backend()
        .unwrap();
    let old_mint = snapshot_reader.load(&f.mint.pubkey()).unwrap();
    let mut external = ef.read().unwrap().root_bank();
    for slot in f.image.slot + 1..=last {
        let l = leader(&control, slot);
        let e = Bank::new_from_parent(external.clone(), l, slot);
        let c = Bank::new_from_parent(control.clone(), l, slot);
        for bank in [&e, &c] {
            bank.transfer(567 + slot, &f.mint, &f.old).unwrap();
            bank.freeze();
        }
        compare(&e, &c, f.winners.keys().copied());
        let reader = e.frozen_external_account_backend().unwrap();
        assert_eq!(reader.load(&f.old).unwrap().unwrap().1, slot);
        assert_eq!(reader.load(&f.mint.pubkey()).unwrap().unwrap().1, slot);
        ef.write().unwrap().insert(e);
        drop(ef.write().unwrap().set_root(slot, None, None));
        external = ef.read().unwrap().root_bank();
        f.control_forks.write().unwrap().insert(c);
        drop(f.control_forks.write().unwrap().set_root(slot, None, None));
        control = f.control_forks.read().unwrap().root_bank();
        assert_eq!(
            view.durable_load(&f.old).unwrap(),
            reader.load(&f.old).unwrap()
        );
        assert_eq!(snapshot_reader.load(&f.mint.pubkey()).unwrap(), old_mint);
        assert_eq!(
            snapshot_reader.load(&f.old).unwrap(),
            Some(f.winners[&f.old].clone())
        );
    }
    if last == 145 {
        assert!(external.epoch() > 0);
    }
    assert!(!path.join("state.bin").exists());
    assert!(path.join("delta/dirty").exists());
}

#[test]
fn attached_native_checkpoint_reopen_and_epoch_continuation() {
    for incremental in [false, true] {
        let f = Fixture::new(incremental);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        f.disk(&path);
        let mut view = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap();
        let mut native_directories = Vec::new();
        let mut forks = BankForks::new_rw_arc(f.restore(&view).unwrap());
        let mut control_forks = f.control_forks.clone();
        let mut control = f.control.clone();
        for slot in f.image.slot..=145 {
            if slot > f.image.slot {
                let parent = forks.read().unwrap().root_bank();
                let e = Bank::new_from_parent(parent, leader(&control, slot), slot);
                let c = Bank::new_from_parent(control.clone(), leader(&control, slot), slot);
                for bank in [&e, &c] {
                    bank.transfer(567 + slot, &f.mint, &f.old).unwrap();
                    bank.freeze();
                    Bank::calculate_and_set_block_id_for_dcou(bank);
                }
                forks.write().unwrap().insert(e);
                drop(forks.write().unwrap().set_root(slot, None, None));
                control_forks.write().unwrap().insert(c);
                drop(control_forks.write().unwrap().set_root(slot, None, None));
                control = control_forks.read().unwrap().root_bank();
            }
            let bank = forks.read().unwrap().root_bank();
            compare(&bank, &control, f.winners.keys().copied());
            if [f.image.slot, 32, 96, 145].contains(&slot) {
                let pin = bank.frozen_external_account_pin().unwrap();
                let account = pin.load(&f.old).unwrap();
                drop(forks);
                view.checkpoint_native(&bank, &f.genesis, dir.path(), 16 * 1024 * 1024, vec![])
                    .unwrap();
                // Closing mutation does not invalidate existing frozen readers.
                assert_eq!(pin.load(&f.old).unwrap(), account);
                drop(pin);
                drop(bank);
                drop(view);
                let (resumed, bank) = View::resume_native(
                    &path,
                    BUDGET,
                    &f.genesis,
                    &RuntimeConfig::default(),
                    PartitionedEpochRewardsConfig::default(),
                )
                .unwrap();
                // Compare restart with an independently restored AccountsDb Bank.
                // Active reward recalculation can rewrite an equal-content stake
                // on the next child; the uninterrupted Bank is not that control.
                let (native, native_dir) = restore_native_control(&control, &f.genesis);
                native_directories.push(native_dir);
                control_forks = BankForks::new_rw_arc(native);
                control = control_forks.read().unwrap().root_bank();
                compare(&bank, &control, f.winners.keys().copied());
                view = resumed;
                forks = BankForks::new_rw_arc(bank);
            }
        }
        assert!(control.epoch() > 0);
    }
}

fn restore_native_control(bank: &Bank, genesis: &GenesisConfig) -> (Bank, tempfile::TempDir) {
    bank.force_flush_accounts_cache();
    let directory = tempfile::tempdir().unwrap();
    let accounts = directory.path().join("accounts");
    fs::create_dir(&accounts).unwrap();
    let storages = bank.get_snapshot_storages(None);
    for storage in &storages {
        fs::copy(
            storage.accounts.path(),
            accounts.join(format!("{}.{}", storage.slot(), storage.id())),
        )
        .unwrap();
    }
    let package = SnapshotPackage::new(
        SnapshotKind::Archive(SnapshotArchiveKind::Full),
        bank,
        storages.clone(),
        bank.status_cache.read().unwrap().root_slot_deltas(),
    );
    let info = solana_runtime::snapshot_utils::serialize_snapshot(
        directory.path().join("snapshots"),
        agave_snapshots::SnapshotVersion::V1_2_0,
        package.bank_snapshot_package,
        &storages,
        true,
        &IoSetupState::default(),
    )
    .unwrap();
    let bank = solana_runtime::snapshot_bank_utils::bank_from_snapshot_dir(
        &[accounts],
        &info,
        genesis,
        &RuntimeConfig::default(),
        None,
        None,
        None,
        true,
        solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
        None,
        Arc::default(),
    )
    .unwrap();
    (bank, directory)
}

/// Land the actual native storage inventory, rather than the separate converted
/// batch image used by the older transfer-proof fixtures.
fn archive_disk(f: &Fixture, path: &Path) -> Vec<(Slot, IndexEntry)> {
    let accounts = accounts_dir(path).unwrap();
    let mut storages = f.control.get_snapshot_storages(None);
    storages.sort_by_key(|storage| (storage.slot(), storage.id()));
    let mut registry = vec![];
    let mut winners = BTreeMap::new();
    let mut locations = vec![];
    for (index, storage) in storages.iter().enumerate() {
        let name = format!("{}.{}", storage.slot(), storage.id());
        fs::copy(storage.accounts.path(), accounts.join(&name)).unwrap();
        let (av, _) =
            AppendVec::new_from_file(accounts.join(&name), storage.accounts.len()).unwrap();
        av.disable_remove_on_drop();
        av.scan_accounts_stored_meta_for_store_tool(|account| {
            let entry = IndexEntry {
                pubkey: account.pubkey().to_bytes(),
                av_index: index as u32,
                _pad: 0,
                offset: account.offset() as u64,
            };
            locations.push((storage.slot(), entry));
            winners.insert(entry.pubkey, (account.lamports(), entry));
        })
        .unwrap();
        registry.push(name);
    }
    for shard in 0..=255u8 {
        let entries: Vec<_> = winners
            .values()
            .filter(|(lamports, entry)| *lamports != 0 && entry.pubkey[0] == shard)
            .map(|(_, entry)| *entry)
            .collect();
        write_base_shard_index(path, shard, &entries).unwrap();
    }
    write_base_registry(path, &registry).unwrap();
    write_bootstrap_meta(path, f.image.slot).unwrap();
    locations
}

fn attach_archive(
    f: &Fixture,
    path: &Path,
    budget: usize,
) -> Result<Arc<View>, Box<dyn std::error::Error + Send + Sync>> {
    use solana_runtime::serde_snapshot::decode_snapshot_file;
    let full = decode_snapshot_file(&mut BufReader::new(Cursor::new(&f.full)))?;
    let incremental = f
        .incremental
        .as_ref()
        .map(|bytes| decode_snapshot_file(&mut BufReader::new(Cursor::new(bytes))))
        .transpose()?;
    View::pristine_archive(
        path,
        budget,
        &full,
        incremental.as_ref(),
        f.manifest,
        f.incremental.as_ref().map(|_| 3),
    )
}

#[test]
fn native_archive_inventory_attach_checkpoint_and_continue() {
    for incremental in [false, true] {
        let f = Fixture::new(incremental);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        archive_disk(&f, &path);
        let view = attach_archive(&f, &path, BUDGET).unwrap();
        let bank = f.restore(&view).unwrap();
        let (control, _source) = restore_native_control(&f.control, &f.genesis);
        compare(&bank, &control, f.winners.keys().copied());
        let forks = BankForks::new_rw_arc(bank);
        let root = forks.read().unwrap().root_bank();
        drop(forks);
        view.checkpoint_native(&root, &f.genesis, dir.path(), BUDGET, vec![])
            .unwrap();
        drop(root);
        drop(view);
        let (view, bank) = View::resume_native(
            &path,
            BUDGET,
            &f.genesis,
            &RuntimeConfig::default(),
            PartitionedEpochRewardsConfig::default(),
        )
        .unwrap();
        compare(&bank, &control, f.winners.keys().copied());
        let slot = bank.slot() + 1;
        let forks = BankForks::new_rw_arc(bank);
        let control_forks = BankForks::new_rw_arc(control);
        let parent = forks.read().unwrap().root_bank();
        let control = control_forks.read().unwrap().root_bank();
        let child = Bank::new_from_parent(parent, leader(&control, slot), slot);
        let expected = Bank::new_from_parent(control, leader(&child, slot), slot);
        let to = Pubkey::new_unique();
        child.transfer(42, &f.mint, &to).unwrap();
        expected.transfer(42, &f.mint, &to).unwrap();
        child.freeze();
        expected.freeze();
        compare(&child, &expected, [to]);
        drop(child);
        drop(view);
    }
}

#[test]
fn native_archive_inventory_rejects_stale_equal_content_and_missing_files() {
    let f = Fixture::new(true);
    for corruption in ["stale", "missing", "length"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let locations = archive_disk(&f, &path);
        match corruption {
            "stale" => {
                let old = locations
                    .iter()
                    .rfind(|(slot, entry)| *slot < 7 && entry.pubkey == f.rewritten.to_bytes())
                    .unwrap()
                    .1;
                let shard = f.rewritten.to_bytes()[0];
                let mut entries = read_index(&path, shard);
                *entries
                    .iter_mut()
                    .find(|entry| entry.pubkey == old.pubkey)
                    .unwrap() = old;
                write_base_shard_index(&path, shard, &entries).unwrap();
            }
            "missing" => {
                let registry: Vec<String> = archive_registry(&path);
                write_base_registry(&path, &registry[..registry.len() - 1]).unwrap();
            }
            "length" => {
                let registry = archive_registry(&path);
                let file = fs::OpenOptions::new()
                    .write(true)
                    .open(path.join("accounts").join(&registry[0]))
                    .unwrap();
                file.set_len(1).unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            attach_archive(&f, &path, BUDGET).is_err(),
            "accepted {corruption}"
        );
        assert!(AccountsStore::open_pristine_snapshot(&path).is_err());
    }
}

fn archive_registry(path: &Path) -> Vec<String> {
    // Registry is supplied by native storage names in archive_disk; read names
    // from the directory here so this fixture needs no new codec dependency.
    let mut names: Vec<_> = fs::read_dir(path.join("accounts"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort_by_key(|name| {
        let (slot, id) = name.split_once('.').unwrap();
        (slot.parse::<u64>().unwrap(), id.parse::<u64>().unwrap())
    });
    names
}

#[test]
fn native_archive_inventory_budget_refuses_before_store_open() {
    let f = Fixture::new(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    archive_disk(&f, &path);
    assert!(attach_archive(&f, &path, bm_native_store::VERIFICATION_SCRATCH_BYTES).is_err());
    assert!(!path.join("delta").exists());
    assert!(attach_archive(&f, &path, BUDGET).is_ok());
}

#[test]
fn full_disk_snapshot_and_selected_root() {
    continuation(false, 4);
}
#[test]
fn incremental_merged_disk_snapshot_and_selected_root() {
    continuation(true, 8);
}
#[test]
fn full_disk_snapshot_epoch_continuation_145() {
    continuation(false, 145);
}
#[test]
fn incremental_disk_snapshot_epoch_continuation_145() {
    continuation(true, 145);
}

#[test]
fn wrong_actual_disk_image_is_refused_before_native_restore() {
    let mut f = Fixture::new(true);
    for case in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        let mut image = f.image.clone();
        match case {
            0 => image.capitalization += 1,
            1 => image.accounts_data_len += 1,
            2 => image.accounts_lt_hash.0 = solana_lattice_hash::lt_hash::LtHash::identity(),
            4 => image.bank_hash = Default::default(),
            3 => {
                // A known surviving old-slot winner changes data, keeping cap
                // and data length intact. Only the actual native hash detects it.
                let (_, account) = f.batches[0]
                    .1
                    .iter_mut()
                    .find(|(k, _)| *k == f.old)
                    .unwrap();
                account.data_as_mut_slice()[0] ^= 1;
            }
            _ => unreachable!(),
        }
        f.disk(&path);
        assert!(
            View::pristine_snapshot(&path, BUDGET, &image, &f.source).is_err(),
            "case {case}"
        );
        assert!(!path.join("state.bin").exists());
        assert!(AccountsStore::open(&path).is_err());
    }
}

#[test]
fn native_input_errors_consume_adapter_without_publication() {
    let f = Fixture::new(true);
    let (_, invalid_root_status, _) = serialize_with(&f.control, Some(3), |package| {
        // Authentic native serialization, but a status root beyond the Bank.
        // This passes wire decoding and fails native status verification AFTER
        // initialize_verified_snapshot and native Bank reconstruction.
        package.bank_snapshot_package.status_cache_slot_deltas[0].0 = package.slot + 1;
    });
    for case in 0..8 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        f.disk(&path);
        let view = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap();
        let mut manifest = f.manifest;
        if case == 1 {
            manifest.full.0 += 1;
        }
        if case == 2 {
            manifest.incremental = None;
        }
        if case == 6 {
            manifest.full.1 = manifest.incremental.unwrap().1;
        }
        let mut status = f.status.clone();
        if case == 3 {
            status.push(0);
        }
        if case == 7 {
            status = invalid_root_status.clone();
        }
        let mut trailing = f.full.clone();
        trailing.push(0);
        let bytes = if case == 4 {
            &f.full[..12]
        } else if case == 0 {
            &trailing
        } else {
            &f.full
        };
        let base = manifest
            .incremental
            .map(|_| if case == 5 { 2 } else { manifest.full.0 });
        let error = f
            .restore_inputs(&view, bytes, &status, manifest, base)
            .unwrap_err();
        if case == 7 {
            assert!(matches!(
                error.downcast_ref::<solana_runtime::serde_snapshot::ExternalSnapshotError>(),
                Some(
                    solana_runtime::serde_snapshot::ExternalSnapshotError::Snapshot(
                        agave_snapshots::error::SnapshotError::VerifySlotDeltas(
                            agave_snapshots::error::VerifySlotDeltasError::SlotGreaterThanMaxRoot(
                                8, 7
                            )
                        )
                    )
                )
            ));
        }
        assert!(f.restore(&view).is_err());
        assert!(view.load(&f.old).is_err());
        assert!(view.seal().is_err());
        assert!(view.apply_root(&[view.identity()]).is_err());
        assert!(view.mark_root().is_err());
        assert!(view.initialize_empty_genesis().is_err());
        assert_eq!(view.durable_slot(), f.image.slot);
        assert_eq!(view.preflight_disk_reads(), 0);
        assert!(!path.join("state.bin").exists());
        drop(view);
        assert!(AccountsStore::open(&path).is_err());
    }
}

#[test]
fn prior_runtime_and_checkpoint_and_delta_are_never_imported() {
    let f = Fixture::new(false);
    for artifact in [
        "delta",
        "state.bin",
        "meta/resume_checkpoint",
        "meta/lock",
        "meta/dirty",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        f.disk(&path);
        if artifact == "delta" {
            fs::create_dir(path.join(artifact)).unwrap();
        } else {
            fs::write(path.join(artifact), b"prior runtime").unwrap();
        }
        assert!(View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).is_err());
        assert_eq!(fs::read_dir(path.join("accounts")).unwrap().count(), 2);
    }
    for lifetime in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        f.disk(&path);
        let store = AccountsStore::open(&path).unwrap();
        match lifetime {
            0 => (), // even an opened-but-never-mutated store is a prior runtime
            1 => store.record_fatal_exit().unwrap(),
            2 => {
                // Store-owned opaque envelope only, deliberately no native/BM
                // replay protocol state. Attachment must refuse before decoding it.
                let checkpoint = bm_store::Checkpoint {
                    lt_hash: vec![],
                    bank_hashes: vec![],
                    recent_blockhashes: vec![],
                    running_state: b"opaque refusal fixture".to_vec(),
                    sections: vec![],
                };
                store
                    .commit_slot(f.image.slot, &[], &[], Some(&checkpoint))
                    .unwrap();
                store.persist_on_shutdown().unwrap();
                assert!(path.join("state.bin").exists());
                assert!(!path.join("delta/dirty").exists());
            }
            _ => unreachable!(),
        }
        drop(store);
        assert!(View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).is_err());
    }
}

#[test]
fn native_written_oversized_base_account_is_refused() {
    let mut f = Fixture::new(false);
    // The AppendVec writer can physically write this; BM must reject its native
    // maximum before hashing/converting a borrowed winner into an owned account.
    let (_, account) = f.batches[0]
        .1
        .iter_mut()
        .find(|(key, _)| *key == f.old)
        .unwrap();
    *account = AccountSharedData::new(
        10_000_000,
        bm_native_store::MAX_ACCOUNT_DATA + 1,
        &solana_system_interface::program::id(),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    f.disk(&path);
    assert!(View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).is_err());
    assert!(!path.join("state.bin").exists());
    assert!(AccountsStore::open(&path).is_err());
}

fn read_index(path: &Path, shard: u8) -> Vec<IndexEntry> {
    let bytes = fs::read(path.join(format!("base/shard_{shard:03}.idx"))).unwrap();
    assert_eq!(bytes.len() % std::mem::size_of::<IndexEntry>(), 0);
    bytes
        .as_chunks::<{ std::mem::size_of::<IndexEntry>() }>()
        .0
        .iter()
        .map(|record| IndexEntry {
            pubkey: record[..32].try_into().unwrap(),
            av_index: u32::from_ne_bytes(record[32..36].try_into().unwrap()),
            _pad: u32::from_ne_bytes(record[36..40].try_into().unwrap()),
            offset: u64::from_ne_bytes(record[40..48].try_into().unwrap()),
        })
        .collect()
}

#[test]
fn registry_slot_and_file_id_renames_are_not_provenance() {
    let f = Fixture::new(true); // independent proof captured before all mutations
    for replacement in ["999.0", "1.0", "0.99"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        f.disk(&path);
        fs::rename(
            path.join("accounts/0.0"),
            path.join("accounts").join(replacement),
        )
        .unwrap();
        write_base_registry(&path, &[replacement.into(), "3.1".into(), "7.2".into()]).unwrap();
        let error = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("independently planned source transfer inventory")
        );
        assert!(!path.join("state.bin").exists());
        assert!(AccountsStore::open(&path).is_err());
    }
}

#[test]
fn native_equal_content_rewrite_requires_latest_slot_and_incremental_tombstone_stays_absent() {
    let f = Fixture::new(true);
    let genesis_value = f.batches[0]
        .1
        .iter()
        .find(|(key, _)| *key == f.rewritten)
        .unwrap()
        .1
        .clone();
    assert_eq!(
        f.control.get_account_modified_slot(&f.rewritten),
        Some((genesis_value.clone(), 7))
    );
    assert!(f.control.get_account(&f.deleted).is_none());
    // Check the authentic positive case, then corrupt only winner selection.
    for case in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        let locations = f.disk(&path);
        if case == 0 {
            let view = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap();
            let bank = f.restore(&view).unwrap();
            assert_eq!(
                bank.get_account_modified_slot(&f.rewritten),
                Some((genesis_value.clone(), 7))
            );
            assert!(bank.get_account(&f.deleted).is_none());
            continue;
        }
        let key = if case == 1 { f.rewritten } else { f.deleted };
        let old = locations
            .iter()
            .find(|(slot, entry)| *slot == 0 && entry.pubkey == key.to_bytes())
            .unwrap()
            .1;
        let shard = key.to_bytes()[0];
        let mut entries = read_index(&path, shard);
        entries.retain(|entry| entry.pubkey != key.to_bytes());
        entries.push(old);
        entries.sort_by_key(|entry| entry.pubkey);
        write_base_shard_index(&path, shard, &entries).unwrap();
        let error = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("independent native source account/modification slot")
        );
    }
}

#[test]
fn index_key_rename_cannot_pass_actual_image_verification() {
    let f = Fixture::new(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    f.disk(&path);
    let shard = f.old.to_bytes()[0];
    let mut entries = read_index(&path, shard);
    let entry = entries
        .iter_mut()
        .find(|entry| entry.pubkey == f.old.to_bytes())
        .unwrap();
    entry.pubkey[31] ^= 1;
    entries.sort_by_key(|entry| entry.pubkey);
    write_base_shard_index(&path, shard, &entries).unwrap();
    let error = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap_err();
    assert!(error.to_string().contains("wrong record"));
}

#[test]
fn verification_is_preadmitted_and_scanner_has_constant_allocation_bounds() {
    use bm_native_store::VERIFICATION_SCRATCH_BYTES;
    let f = Fixture::with_extra_accounts(false, 20_000);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    f.disk(&path);
    let (result, largest, total) = allocation::measure(|| {
        View::pristine_snapshot(&path, VERIFICATION_SCRATCH_BYTES, &f.image, &f.source)
    });
    assert!(result.unwrap_err().to_string().contains("scratch budget"));
    assert!(
        largest < 1024 && total < 1024,
        "refusal allocated {largest}/{total}"
    );
    assert!(!path.join("meta/lock").exists());
    assert!(!path.join("delta").exists());
    // Successful full admission must also avoid the old 8-byte/winner vector.
    let (view, largest, _) =
        allocation::measure(|| View::pristine_snapshot(&path, BUDGET, &f.image, &f.source));
    let view = view.unwrap();
    assert!(
        largest < VERIFICATION_SCRATCH_BYTES,
        "attachment allocation {largest}"
    );
    assert_eq!(view.budget_used(), 512);
    assert_eq!(view.budget_peak(), 512 + VERIFICATION_SCRATCH_BYTES);
    drop(view);

    let path = dir.path().join("scanner");
    f.disk(&path);
    let disk = AccountsStore::open_pristine_snapshot(&path).unwrap();
    let mut visited = 0;
    let (result, largest, total) = allocation::measure(|| {
        disk.visit_verified_base_winners(|_, _| {
            visited += 1;
            Ok(())
        })
    });
    result.unwrap();
    assert!(visited > 20_000);
    assert_eq!((largest, total), (0, 0), "index-order scan allocated");
}

#[test]
fn snapshot_root_backend_refuses_initialization_stores_and_poison_is_terminal() {
    let f = Fixture::new(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    f.disk(&path);
    let view = View::pristine_snapshot(&path, BUDGET, &f.image, &f.source).unwrap();
    // A direct provider callback cannot invent a native write phase, including
    // an empty batch. This snapshot identity is permanently read-only.
    assert!(
        view.store(&[])
            .unwrap_err()
            .to_string()
            .contains("initialization writes are unsupported")
    );
    assert!(f.restore(&view).is_err());
    assert!(view.mark_root().is_err());
    assert!(!path.join("state.bin").exists());
}
