//! Executable acquisition/compatibility seams with actual native Banks and store
//! commits. Replay's own real-shred fixtures cover execution and epoch transitions.
use super::*;
use bm_native_store::View;
use bm_replay::native_live::NativeLiveWorkers;
use solana_hash::Hash;
use solana_runtime::{bank::Bank, bank_forks::BankForks, runtime_config::RuntimeConfig};
use std::path::Path;

const BUDGET: usize = 128 * 1024 * 1024;

fn archive(bank: &Bank, base: Option<u64>, directory: &Path) {
    use agave_snapshots::{SnapshotArchiveKind, SnapshotKind, SnapshotVersion};
    use std::{fs::File, io::Read};
    bank.force_flush_accounts_cache();
    let package = solana_runtime::snapshot_package::SnapshotPackage::new(
        SnapshotKind::Archive(
            base.map_or(SnapshotArchiveKind::Full, SnapshotArchiveKind::Incremental),
        ),
        bank,
        bank.get_snapshot_storages(base),
        bank.status_cache.read().unwrap().root_slot_deltas(),
    );
    let scratch = tempfile::tempdir().unwrap();
    solana_runtime::snapshot_utils::serialize_snapshot(
        scratch.path(),
        SnapshotVersion::V1_2_0,
        package.bank_snapshot_package,
        &package.snapshot_storages,
        false,
        &Default::default(),
    )
    .unwrap();
    let name = match base {
        None => format!(
            "snapshot-{}-{}.tar.zst",
            bank.slot(),
            bank.get_snapshot_hash().0
        ),
        Some(base) => format!(
            "incremental-snapshot-{base}-{}-{}.tar.zst",
            bank.slot(),
            bank.get_snapshot_hash().0
        ),
    };
    let encoder =
        zstd::stream::write::Encoder::new(File::create(directory.join(name)).unwrap(), 1).unwrap();
    let mut tar = tar::Builder::new(encoder);
    let mut header = tar::Header::new_gnu();
    header.set_mode(0o600);
    header.set_size(5);
    header.set_cksum();
    tar.append_data(&mut header, "version", &b"1.2.0"[..])
        .unwrap();
    let snapshot = scratch.path().join(bank.slot().to_string());
    tar.append_path_with_name(
        snapshot.join(bank.slot().to_string()),
        format!("snapshots/{0}/{0}", bank.slot()),
    )
    .unwrap();
    tar.append_path_with_name(snapshot.join("status_cache"), "snapshots/status_cache")
        .unwrap();
    for storage in package.snapshot_storages {
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o600);
        header.set_size(storage.accounts.len() as u64);
        header.set_cksum();
        tar.append_data(
            &mut header,
            format!("accounts/{}.{}", storage.slot(), storage.id()),
            File::open(storage.accounts.path())
                .unwrap()
                .take(storage.accounts.len() as u64),
        )
        .unwrap();
    }
    tar.into_inner().unwrap().finish().unwrap();
}

#[test]
fn cli_local_archive_restores_actual_native_bank_then_clean_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let validator = solana_runtime::genesis_utils::ValidatorVoteKeypairs::new_rand();
    let genesis = solana_runtime::genesis_utils::create_genesis_config_with_vote_accounts(
        10_000_000_000,
        &[validator],
        vec![1_000_000_000],
    )
    .genesis_config;
    let zero = Bank::new_from_genesis(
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
    );
    let forks = BankForks::new_rw_arc(zero);
    let archives = dir.path().join("archives");
    std::fs::create_dir(&archives).unwrap();
    for (slot, base) in [(3u64, None), (7u64, Some(3))] {
        let parent = forks.read().unwrap().root_bank();
        parent.freeze();
        let schedule = solana_runtime::leader_schedule_utils::leader_schedule(0, &parent).unwrap();
        let bank = Bank::new_from_parent(
            parent,
            schedule.get_slot_leader_at_index(slot as usize),
            slot,
        );
        bank.freeze();
        Bank::calculate_and_set_block_id_for_dcou(&bank);
        forks.write().unwrap().insert(bank);
        drop(forks.write().unwrap().set_root(slot, None, None));
        archive(&forks.read().unwrap().root_bank(), base, &archives);
    }
    let control = forks.read().unwrap().root_bank();
    let args = args(dir.path(), &genesis);
    let extract = dir.path().join("extracted");
    let _lock = bm_snapshot::lock_store_lifecycle(&extract).unwrap();
    let (fresh, spool) = native_bootstrap::acquire(
        &args,
        &genesis,
        &RuntimeConfig::default(),
        Arc::new(AtomicBool::new(false)),
        &mut Default::default(),
    )
    .unwrap();
    assert!(spool.is_none());
    assert_eq!(fresh.bank.hash(), control.hash());
    assert_eq!(fresh.bank.block_id(), control.block_id());
    assert_eq!(fresh.bank.capitalization(), control.capitalization());
    assert!(fresh.bank.frozen_external_account_pin().is_some());
    assert!(!extract.join("db/stake-capture.bin").exists());
    // Use the production native serializer after native BankForks has rooted
    // the restored Bank; its contents, not a reconstructed seed, survive resume.
    let native = BankForks::new_rw_arc(fresh.bank);
    let bank = native.read().unwrap().root_bank();
    drop(native);
    fresh
        .backend
        .checkpoint_native(
            &bank,
            &genesis,
            dir.path(),
            CHECKPOINT_BYTES,
            vec![("bm_native_checks_v1".into(), b"1".to_vec())],
        )
        .unwrap();
    drop(bank);
    drop(fresh.backend);
    let (resumed, _) = native_bootstrap::acquire(
        &args,
        &genesis,
        &RuntimeConfig::default(),
        Arc::new(AtomicBool::new(false)),
        &mut Default::default(),
    )
    .unwrap();
    assert_eq!(resumed.bank.hash(), control.hash());
    assert_eq!(resumed.bank.block_id(), control.block_id());
    assert_eq!(
        std::fs::read_dir(archives).unwrap().count(),
        2,
        "acquisition preserves original archives"
    );
}

fn fixture(path: &Path) -> (Arc<View>, Bank, solana_genesis_config::GenesisConfig) {
    let identity = solana_keypair::Keypair::new();
    let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
        1_000_000_000,
        &identity.pubkey(),
        1_000_000_000,
    )
    .genesis_config;
    genesis.accounts.remove(&agave_feature_set::alpenglow::id());
    let backend = View::fresh(path, BUDGET).unwrap();
    let zero = Bank::new_from_genesis_with_external_backend(
        &genesis,
        Arc::default(),
        backend.clone(),
        Default::default(),
    );
    let forks = BankForks::new_rw_arc(zero);
    let zero = forks.read().unwrap().root_bank();
    zero.freeze();
    let schedule = solana_runtime::leader_schedule_utils::leader_schedule(0, &zero).unwrap();
    let bank = Bank::new_from_parent(zero.clone(), schedule.get_slot_leader_at_index(3), 3);
    bank.freeze();
    Bank::calculate_and_set_block_id_for_dcou(&bank);
    forks.write().unwrap().insert(bank);
    drop(forks.write().unwrap().set_root(3, None, None));
    let bank = forks.read().unwrap().root_bank();
    drop(zero);
    drop(forks);
    (backend, Arc::try_unwrap(bank).unwrap(), genesis)
}

fn args(directory: &Path, genesis: &solana_genesis_config::GenesisConfig) -> cli::CliArgs {
    genesis.write(directory).unwrap();
    let identity = directory.join("identity.json");
    solana_keypair::write_keypair_file(&solana_keypair::Keypair::new(), &identity).unwrap();
    cli::CliArgs::try_parse_from([
        "bm",
        "--entrypoints",
        "127.0.0.1:8001",
        "--identity",
        identity.to_str().unwrap(),
        "--ledger-dir",
        directory.to_str().unwrap(),
        "--genesis-dir",
        directory.to_str().unwrap(),
        "--expected-genesis-hash",
        &genesis.hash().to_string(),
        "--native-view-bytes",
        &BUDGET.to_string(),
        "--snapshot-archives-dir",
        directory.join("archives").to_str().unwrap(),
    ])
    .unwrap()
}

struct Workers {
    joined: usize,
    fail_join: bool,
}
impl NativeLiveWorkers for Workers {
    fn check(&self) -> std::result::Result<(), String> {
        Ok(())
    }
    fn stop_and_join(&mut self) -> std::result::Result<(), String> {
        self.joined += 1;
        if self.fail_join {
            Err("injected required producer failure".into())
        } else {
            Ok(())
        }
    }
}

fn shutdown_native(
    directory: &Path,
    backend: Arc<View>,
    bank: Bank,
    fail_join: bool,
) -> std::result::Result<
    bm_replay::native_live::NativeLiveCheckpoint,
    bm_replay::native_feed::NativeFeedError,
> {
    let slot = bank.slot();
    let catalog = bm_shred::EpochStakeCatalog::new(bank.epoch_schedule().clone());
    let window = Arc::new(
        bm_shred::ShredWindow::open(
            directory.join("shreds"),
            bm_shred::WindowConfig {
                ram_slots: 8,
                ram_bytes: 1_000_000,
            },
            slot,
        )
        .unwrap(),
    );
    let mut feed = NativeFeed::new_with_execution(
        bank,
        solana_ledger::blockstore::Blockstore::open(&directory.join("ledger")).unwrap(),
        window,
        NativeDriverLimits {
            banks: nz(8),
            slot_bytes: nz(SLOT_BYTES),
            ledger_payload_bytes: nz(SLOT_BYTES),
            vote_channel: nz(8),
            vote_transactions: nz(4096),
            epoch_contexts: nz(8),
        },
        solana_pubkey::Pubkey::new_unique(),
        NativeExecution::Unified { handlers: nz(1) },
    )
    .unwrap();
    feed.attach_bridge(bm_bridge::Bridge::new(), backend)
        .unwrap();
    let filter = bm_shred::ShredFilterState::new(1);
    let ingress = NativeRootIngress::new(
        catalog,
        Arc::new(AtomicU64::new(slot)),
        filter.clone(),
        Default::default(),
    );
    let (_complete_tx, complete_rx) = crossbeam_channel::bounded(1);
    let (_gossip_tx, gossip_rx) = crossbeam_channel::bounded(1);
    let live = NativeLive::new(
        feed,
        ingress,
        NativeLiveInputs {
            completed: complete_rx,
            gossip: gossip_rx,
            replacements: crossbeam_channel::never(),
            stop: Arc::new(AtomicBool::new(true)),
            fatal: Arc::new(AtomicBool::new(false)),
            tip: Arc::new(AtomicU64::new(slot)),
            filter,
            shred_version: 1,
        },
        NativeLiveLimits {
            pending_versions: nz(16),
            events_per_tick: nz(16),
            export_bytes: nz(SLOT_BYTES),
            idle: Duration::from_millis(1),
            drain_timeout: Duration::from_secs(1),
        },
        [],
    )
    .unwrap();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    let mut workers = Workers {
        joined: 0,
        fail_join,
    };
    let result = live.run_joined(&pool, &mut workers);
    assert_eq!(workers.joined, 1, "runner owns the only producer join");
    result
}

#[test]
fn native_joined_shutdown_resumes_through_executable_acquisition() {
    let dir = tempfile::tempdir().unwrap();
    let extract = dir.path().join("extracted");
    let _lock = bm_snapshot::lock_store_lifecycle(&extract).unwrap();
    let (backend, bank, genesis) = fixture(&extract.join("db"));
    let identity = (bank.slot(), bank.hash(), bank.block_id());
    let checkpoint = shutdown_native(dir.path(), backend.clone(), bank, false).unwrap();
    checkpoint
        .persist(&backend, &genesis, dir.path(), CHECKPOINT_BYTES)
        .unwrap();
    drop(backend);
    let args = args(dir.path(), &genesis);
    let verified =
        native_bootstrap::load_genesis(&args.genesis_directory(), args.expected_genesis_hash)
            .unwrap();
    let (bootstrap, spool) = native_bootstrap::acquire(
        &args,
        &verified,
        &RuntimeConfig::default(),
        Arc::new(AtomicBool::new(false)),
        &mut Default::default(),
    )
    .unwrap();
    assert!(spool.is_none());
    assert_eq!(
        (
            bootstrap.bank.slot(),
            bootstrap.bank.hash(),
            bootstrap.bank.block_id()
        ),
        identity
    );
    assert!(bootstrap.bank.frozen_external_account_pin().is_some());
    // The resumed native Bank is an active dirty session, not another clean
    // checkpoint merely because construction succeeded.
    assert!(extract.join("db/delta/dirty").exists());
}

#[test]
fn worker_join_failure_cannot_clean_checkpoint_or_resume() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("extracted/db");
    let (backend, bank, genesis) = fixture(&path);
    assert!(shutdown_native(dir.path(), backend.clone(), bank, true).is_err());
    drop(backend);
    assert!(path.join("delta/dirty").exists());
    assert!(
        View::resume_native_checked(
            &path,
            BUDGET,
            &genesis,
            &RuntimeConfig::default(),
            Default::default(),
            native_bootstrap::validate_checkpoint
        )
        .is_err()
    );
}

#[test]
fn old_application_contract_refusal_preserves_clean_checkpoint_bytes() {
    for legacy in [
        None,
        Some("bankhash_oracle_v1"),
        Some("native_oracle_identity_v1"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let (backend, bank, genesis) = fixture(&path);
        let sections = legacy
            .map(|name| {
                vec![
                    ("bm_native_checks_v1".into(), b"1".to_vec()),
                    (name.into(), vec![1]),
                ]
            })
            .unwrap_or_default();
        backend
            .checkpoint_native(&bank, &genesis, dir.path(), CHECKPOINT_BYTES, sections)
            .unwrap();
        drop(bank);
        drop(backend);
        let before = std::fs::read(path.join("state.bin")).unwrap();
        assert!(
            View::resume_native_checked(
                &path,
                BUDGET,
                &genesis,
                &RuntimeConfig::default(),
                Default::default(),
                native_bootstrap::validate_checkpoint
            )
            .is_err()
        );
        assert_eq!(std::fs::read(path.join("state.bin")).unwrap(), before);
        assert!(!path.join("delta/dirty").exists());
        assert!(path.join("meta/resume_checkpoint").exists());
    }
}

#[test]
fn genesis_mismatch_precedes_any_store_access() {
    let dir = tempfile::tempdir().unwrap();
    let genesis = solana_genesis_config::GenesisConfig::default();
    let mut args = args(dir.path(), &genesis);
    args.expected_genesis_hash = Hash::new_unique();
    assert!(
        run(
            args,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false))
        )
        .is_err()
    );
    assert!(!dir.path().join("extracted").exists());
}

#[test]
fn legacy_svm_checkpoint_is_refused_without_dirtying_or_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store");
    let store = bm_store::AccountsStore::open(&path).unwrap();
    store
        .commit_slot(
            3,
            &[],
            &[],
            Some(&bm_store::Checkpoint {
                lt_hash: vec![],
                bank_hashes: vec![],
                recent_blockhashes: vec![],
                running_state: bincode::serialize(&(1u64, 3u64)).unwrap(),
                sections: vec![],
            }),
        )
        .unwrap();
    store.persist_on_shutdown().unwrap();
    drop(store);
    let state = std::fs::read(path.join("state.bin")).unwrap();
    assert!(
        View::resume_native_checked(
            &path,
            BUDGET,
            &solana_genesis_config::GenesisConfig::default(),
            &RuntimeConfig::default(),
            Default::default(),
            native_bootstrap::validate_checkpoint,
        )
        .is_err()
    );
    assert_eq!(std::fs::read(path.join("state.bin")).unwrap(), state);
    assert!(!path.join("delta/dirty").exists());
}

#[test]
fn acquisition_never_replaces_existing_or_interrupted_output() {
    use native_bootstrap::{Acquisition, select};
    let dir = tempfile::tempdir().unwrap();
    let extract = dir.path().join("extracted");
    let archives = dir.path().join("archives");
    std::fs::create_dir(&archives).unwrap();
    let archive = archives.join(format!("snapshot-3-{}.tar.zst", Hash::new_unique()));
    std::fs::write(&archive, b"selection fixture; not an archive restore").unwrap();
    let incremental = archives.join(format!(
        "incremental-snapshot-3-7-{}.tar.zst",
        Hash::new_unique()
    ));
    std::fs::write(&incremental, b"selection fixture").unwrap();
    assert_eq!(
        select(&extract, &archives, false).unwrap(),
        Acquisition::Local(vec![archive, incremental])
    );
    assert_eq!(
        select(&extract, &archives, true).unwrap(),
        Acquisition::Network
    );
    std::fs::create_dir_all(extract.join("rows")).unwrap();
    assert!(select(&extract, &archives, false).is_err());
    assert!(select(&extract, &archives, true).is_err());
    std::fs::create_dir(extract.join("db")).unwrap();
    assert_eq!(
        select(&extract, &archives, false).unwrap(),
        Acquisition::Resume
    );
    assert!(select(&extract, &archives, true).is_err());
    assert!(extract.join("rows").exists());
}
