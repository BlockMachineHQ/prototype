use agave_feature_set::FeatureSet;
use bm_acc_seam::{MAX_ACCOUNT_DATA, READ_SCRATCH_BYTES, View};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_accounts_db::{
    accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
    external_backend::{BankIdentity, ExternalAccountBackend},
    partitioned_rewards::PartitionedEpochRewardsConfig,
};
use solana_cluster_type::ClusterType;
use solana_fee_calculator::FeeRateGovernor;
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_runtime::{
    bank::Bank,
    bank_forks::BankForks,
    genesis_utils::{bootstrap_validator_stake_lamports, create_genesis_config_with_leader_ex},
};
use solana_signer::Signer;
use std::{path::Path, sync::Arc};

fn genesis() -> (
    solana_genesis_config::GenesisConfig,
    solana_keypair::Keypair,
) {
    let mint = solana_keypair::keypair_from_seed(&[1; 32]).unwrap();
    let vote = solana_keypair::keypair_from_seed(&[2; 32]).unwrap();
    let bls = solana_bls_signatures::keypair::Keypair::derive_from_signer(
        &vote,
        agave_votor_messages::consensus_message::BLS_KEYPAIR_DERIVE_SEED,
    )
    .unwrap();
    let mut genesis = create_genesis_config_with_leader_ex(
        10_000_000_000,
        &mint.pubkey(),
        &Pubkey::from([3; 32]),
        &vote.pubkey(),
        &Pubkey::from([4; 32]),
        Some(bls.public.to_bytes_compressed()),
        bootstrap_validator_stake_lamports(),
        890_880,
        FeeRateGovernor::new(0, 0),
        Rent::free(),
        ClusterType::Development,
        &FeatureSet::all_enabled(),
        vec![],
    );
    genesis.creation_time = 1_700_000_000;
    (genesis, mint)
}
fn accounts_db_bank(genesis: &solana_genesis_config::GenesisConfig) -> Bank {
    Bank::new_from_genesis(
        genesis,
        Arc::default(),
        vec![],
        None,
        ACCOUNTS_DB_CONFIG_FOR_TESTING,
        None,
        None,
        Arc::default(),
        None,
        None,
    )
}
fn pair(path: &Path) -> (Bank, Bank, Arc<View>, solana_keypair::Keypair) {
    let (genesis, mint) = genesis();
    let view = View::fresh(path, 64 * 1024 * 1024).unwrap();
    let external = Bank::new_from_genesis_with_external_backend(
        &genesis,
        Arc::default(),
        view.clone(),
        PartitionedEpochRewardsConfig::default(),
    );
    let control = accounts_db_bank(&genesis);
    (external, control, view, mint)
}
fn account(n: u64) -> AccountSharedData {
    AccountSharedData::new(n, 0, &solana_system_interface::program::id())
}
fn equal(a: &Bank, b: &Bank, keys: &[Pubkey]) {
    for k in keys {
        assert_eq!(a.get_account(k), b.get_account(k));
    }
    a.freeze();
    b.freeze();
    assert_eq!(a.hash(), b.hash());
    assert_eq!(a.capitalization(), b.capitalization());
    assert_eq!(a.load_accounts_data_size(), b.load_accounts_data_size());
}

#[test]
fn account_forks_single_version_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (e, c, v, mint) = pair(&dir.path().join("store"));
    let key = Pubkey::from([5; 32]);
    let deleted = Pubkey::from([6; 32]);
    for b in [&e, &c] {
        b.store_account(&key, &account(2_000_000));
        b.store_account(&deleted, &account(1_000_000));
    }
    equal(&e, &c, &[key, deleted, mint.pubkey()]);
    assert!(v.durable_load(&key).unwrap().is_none());
    assert!(v.mark_root().is_err());
    let ef = BankForks::new_rw_arc(e);
    let cf = BankForks::new_rw_arc(c);
    let e = ef.read().unwrap().get(0).unwrap().clone();
    let c = cf.read().unwrap().get(0).unwrap().clone();
    let leader = *e.leader();
    let one = Bank::new_from_parent(e.clone(), leader, 1);
    let control = Bank::new_from_parent(c.clone(), leader, 1);
    let loser = Bank::new_from_parent(e.clone(), leader, 3);
    let loser_control = Bank::new_from_parent(c.clone(), leader, 3);
    for b in [&one, &control] {
        b.process_transaction(&solana_system_transaction::transfer(
            &mint,
            &key,
            1_000_000,
            b.last_blockhash(),
        ))
        .unwrap();
        b.store_account(&key, &account(4_000_000));
        b.store_account(&deleted, &AccountSharedData::default());
    }
    for b in [&loser, &loser_control] {
        b.store_account(&key, &account(9_000_000));
    }
    equal(&one, &control, &[key, deleted, mint.pubkey()]);
    equal(&loser, &loser_control, &[key]);
    let old = e.frozen_external_account_backend().unwrap();
    let loser_reader = loser.frozen_external_account_backend().unwrap();
    let one_id = one.frozen_external_account_backend().unwrap().identity();
    ef.write().unwrap().insert(one);
    cf.write().unwrap().insert(control);
    ef.write().unwrap().insert(loser);
    cf.write().unwrap().insert(loser_control);
    drop(ef.write().unwrap().set_root(1, None, None));
    drop(cf.write().unwrap().set_root(1, None, None));
    assert_eq!(ef.read().unwrap().root(), 1);
    assert_eq!(
        v.durable_load(&key).unwrap().unwrap().0.lamports(),
        4_000_000
    );
    assert!(v.durable_load(&deleted).unwrap().is_none());
    assert_eq!(old.load(&key).unwrap().unwrap().0.lamports(), 2_000_000);
    assert_eq!(
        loser_reader.load(&key).unwrap().unwrap().0.lamports(),
        9_000_000
    );
    let one = ef.read().unwrap().get(1).unwrap().clone();
    let control = cf.read().unwrap().get(1).unwrap().clone();
    let reader = one.frozen_external_account_backend().unwrap();
    reader.apply_root(&[v.identity(), one_id]).unwrap();
    reader.apply_root(&[one_id]).unwrap();
    reader.remove_unrooted(&[loser_reader.identity()]).unwrap();
    assert!(reader.remove_unrooted(&[one_id]).is_err());
    let before = v.budget_used();
    drop(loser_reader);
    assert!(v.budget_used() < before);
    let two = Bank::new_from_parent(one.clone(), leader, 2);
    let two_control = Bank::new_from_parent(control.clone(), leader, 2);
    for b in [&two, &two_control] {
        b.store_account(&key, &account(7_000_000));
    }
    equal(&two, &two_control, &[key, deleted, mint.pubkey()]);
    ef.write().unwrap().insert(two);
    cf.write().unwrap().insert(two_control);
    drop(ef.write().unwrap().set_root(2, None, None));
    drop(cf.write().unwrap().set_root(2, None, None));
    assert_eq!(reader.load(&key).unwrap().unwrap().0.lamports(), 4_000_000);
    assert_eq!(old.load(&key).unwrap().unwrap().0.lamports(), 2_000_000);
    assert_eq!(
        v.durable_load(&key).unwrap().unwrap().0.lamports(),
        7_000_000
    );
    assert_eq!(v.durable_slot(), 2);
    drop(e);
    drop(c);
    drop(one);
    drop(control);
    drop(reader);
    drop(old);
    drop(ef);
    drop(cf);
    assert!(v.budget_used() > 0); // explicit genesis owner still pins anchors
}

#[test]
fn account_views_keep_same_slot_identities_separate() {
    let dir = tempfile::tempdir().unwrap();
    let (e, c, v, _mint) = pair(&dir.path().join("store"));
    equal(&e, &c, &[]);
    let ef = BankForks::new_rw_arc(e);
    let cf = BankForks::new_rw_arc(c);
    let e = ef.read().unwrap().get(0).unwrap().clone();
    let c = cf.read().unwrap().get(0).unwrap().clone();
    let key = Pubkey::from([8; 32]);
    let first = Bank::new_from_parent(e.clone(), *e.leader(), 1);
    let control = Bank::new_from_parent(c.clone(), *c.leader(), 1);
    for b in [&first, &control] {
        b.store_account(&key, &account(11));
    }
    equal(&first, &control, &[key]);
    // Independent AccountsDb image: native same-slot storage aliases BankIds.
    let independent = accounts_db_bank(&genesis().0);
    independent.freeze();
    let independent_forks = BankForks::new_rw_arc(independent);
    let independent = independent_forks.read().unwrap().get(0).unwrap().clone();
    let replacement = Bank::new_from_parent(e.clone(), *e.leader(), 1);
    let replacement_control = Bank::new_from_parent(independent.clone(), *independent.leader(), 1);
    for b in [&replacement, &replacement_control] {
        b.store_account(&key, &account(22));
    }
    equal(&replacement, &replacement_control, &[key]);
    let first_reader = first.frozen_external_account_backend().unwrap();
    let selected = replacement.frozen_external_account_backend().unwrap();
    assert_ne!(first_reader.identity(), selected.identity());
    assert_eq!(first_reader.load(&key).unwrap().unwrap().0.lamports(), 11);
    ef.write().unwrap().insert(replacement);
    drop(ef.write().unwrap().set_root(1, None, None));
    selected
        .remove_unrooted(&[first_reader.identity()])
        .unwrap();
    assert!(selected.remove_unrooted(&[selected.identity()]).is_err());
    drop(first);
    assert_eq!(first_reader.load(&key).unwrap().unwrap().0.lamports(), 11);
    assert_eq!(v.durable_load(&key).unwrap().unwrap().0.lamports(), 22);
}

#[test]
fn partial_root_failure_aborts_dirty() {
    const ENV: &str = "BM_NATIVE_ROOT_FAULT_DIR";
    if let Ok(path) = std::env::var(ENV) {
        let (e, _c, v, _mint) = pair(Path::new(&path));
        let forks = BankForks::new_rw_arc(e);
        let e = forks.read().unwrap().get(0).unwrap().clone();
        e.freeze();
        let one = Bank::new_from_parent(e.clone(), *e.leader(), 1);
        one.freeze();
        forks.write().unwrap().insert(one);
        let one = forks.read().unwrap().get(1).unwrap().clone();
        let two = Bank::new_from_parent(one.clone(), *e.leader(), 2);
        two.freeze();
        forks.write().unwrap().insert(two);
        let shared = forks.read().unwrap().sharable_banks();
        let evidence = Path::new(&path).join("failure-observed");
        v.observe_root_failure(move |durable_slot| {
            assert_eq!(durable_slot, 1);
            assert_eq!(shared.root().slot(), 0);
            std::fs::write(&evidence, "durable_slot=1 published_root=0").unwrap();
        });
        v.inject_root_failure(2);
        forks.write().unwrap().set_root(2, None, None);
        panic!("root failure returned");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "partial_root_failure_aborts_dirty",
            "--nocapture",
        ])
        .env(ENV, &path)
        .output()
        .unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(6),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("injected second-slot root failure"));
    assert_eq!(
        std::fs::read_to_string(path.join("failure-observed")).unwrap(),
        "durable_slot=1 published_root=0"
    );
    assert!(path.join("delta/dirty").exists());
    assert!(!path.join("state.bin").exists());
    assert!(bm_store::AccountsStore::open(&path).is_err());
}

#[test]
fn ordered_tombstones_budget_and_lifetime() {
    let dir = tempfile::tempdir().unwrap();
    let v = View::fresh(&dir.path().join("store"), READ_SCRATCH_BYTES + 8192).unwrap();
    v.initialize_empty_genesis().unwrap();
    let k = Pubkey::from([7; 32]);
    v.store(&[
        (k, account(1)),
        (k, AccountSharedData::default()),
        (k, account(2)),
    ])
    .unwrap();
    assert_eq!(v.load(&k).unwrap().unwrap().0.lamports(), 2);
    let used = v.budget_used();
    assert!(
        v.store(&[(
            k,
            AccountSharedData::new(1, MAX_ACCOUNT_DATA + 1, &Pubkey::default())
        )])
        .is_err()
    );
    assert_eq!(v.budget_used(), used);
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    v.mark_root().unwrap();
    let baseline = v.budget_used();
    for slot in 1..100 {
        let child = v
            .fork_child(BankIdentity {
                slot,
                bank_id: slot,
            })
            .unwrap();
        child.store(&[(k, account(slot))]).unwrap();
        child.seal().unwrap();
        child.release_bank().unwrap();
        assert_eq!(child.load(&k).unwrap().unwrap().0.lamports(), slot);
        drop(child);
        assert_eq!(v.budget_used(), baseline);
    }
}

#[test]
fn root_preflight_refuses_before_any_slot_write() {
    let dir = tempfile::tempdir().unwrap();
    let v = View::fresh(&dir.path().join("store"), READ_SCRATCH_BYTES + 6000).unwrap();
    let key = Pubkey::from([9; 32]);
    v.initialize_empty_genesis().unwrap();
    v.store(&[(key, account(1))]).unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    let one = v
        .fork_child(BankIdentity {
            slot: 1,
            bank_id: 1,
        })
        .unwrap();
    one.store(&[(key, account(2))]).unwrap();
    one.seal().unwrap();
    let two = one
        .fork_child(BankIdentity {
            slot: 2,
            bank_id: 2,
        })
        .unwrap();
    two.store(&[(key, account(3))]).unwrap();
    two.seal().unwrap();
    let before = v.budget_used();
    assert!(
        two.apply_root(&[v.identity(), one.identity(), two.identity()])
            .unwrap_err()
            .to_string()
            .contains("budget")
    );
    // Preflight disk loads may fill the decoded-read cache; durable state and
    // the refusal must be unchanged. budget_used may grow by exactly the
    // cached value's bytes.
    assert!(v.budget_used() >= before);
    assert_eq!(v.budget_used() - before, v.disk_cache_stats().bytes);
    assert_eq!(v.durable_slot(), 0);
    assert!(v.durable_load(&key).is_err());
    assert!(
        two.apply_root(&[v.identity(), one.identity(), two.identity()])
            .unwrap_err()
            .to_string()
            .contains("poisoned")
    );
    assert!(one.mark_root().is_err());
    assert!(two.mark_root().is_err());
}

#[test]
fn repeated_roots_rebase_without_version_chain() {
    let dir = tempfile::tempdir().unwrap();
    let v = View::fresh(&dir.path().join("store"), READ_SCRATCH_BYTES + 16384).unwrap();
    let key = Pubkey::from([10; 32]);
    v.initialize_empty_genesis().unwrap();
    v.store(&[(key, account(1))]).unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    let mut parent: Arc<dyn ExternalAccountBackend> = v.clone();
    let mut plateau = None;
    for slot in 1..100 {
        let child = parent
            .fork_child(BankIdentity {
                slot,
                bank_id: slot,
            })
            .unwrap();
        child.store(&[(key, account(slot + 1))]).unwrap();
        child.seal().unwrap();
        child
            .apply_root(&[parent.identity(), child.identity()])
            .unwrap();
        child.mark_root().unwrap();
        if slot > 1 {
            parent.release_bank().unwrap();
        }
        parent = child;
        assert_eq!(v.load(&key).unwrap().unwrap().0.lamports(), 1);
        assert_eq!(
            v.durable_load(&key).unwrap().unwrap().0.lamports(),
            slot + 1
        );
        if let Some(bytes) = plateau {
            assert_eq!(v.budget_used(), bytes);
        }
        plateau = Some(v.budget_used());
    }
    let late_child = v
        .fork_child(BankIdentity {
            slot: 101,
            bank_id: 101,
        })
        .unwrap();
    assert_eq!(late_child.load(&key).unwrap().unwrap().0.lamports(), 1);
    late_child.seal().unwrap();
    assert!(
        late_child
            .apply_root(&[v.identity(), late_child.identity()])
            .is_err()
    );
}

#[test]
fn returned_partial_error_poison_is_shared_and_irreversible() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let v = View::fresh(&path, READ_SCRATCH_BYTES + 16384).unwrap();
    let key = Pubkey::from([11; 32]);
    v.initialize_empty_genesis().unwrap();
    v.store(&[(key, account(1))]).unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    let one = v
        .fork_child(BankIdentity {
            slot: 1,
            bank_id: 1,
        })
        .unwrap();
    one.store(&[(key, account(2))]).unwrap();
    one.seal().unwrap();
    let two = one
        .fork_child(BankIdentity {
            slot: 2,
            bank_id: 2,
        })
        .unwrap();
    two.store(&[(key, account(3))]).unwrap();
    two.seal().unwrap();
    v.inject_root_failure(2);
    let path_ids = [v.identity(), one.identity(), two.identity()];
    assert!(
        two.apply_root(&path_ids)
            .unwrap_err()
            .to_string()
            .contains("injected")
    );
    assert_eq!(v.durable_slot(), 1);
    // Remove the injection: the poison, not the fault hook, must prevent retry.
    v.inject_root_failure(999);
    for reader in [&*v as &dyn ExternalAccountBackend, &*one, &*two] {
        assert!(
            reader
                .load(&key)
                .unwrap_err()
                .to_string()
                .contains("poisoned")
        );
        assert!(reader.store(&[]).is_err());
        assert!(reader.seal().is_err());
        assert!(reader.mark_root().is_err());
        assert!(reader.initialize_empty_genesis().is_err());
        assert!(reader.remove_unrooted(&[]).is_err());
        assert!(
            reader
                .fork_child(BankIdentity {
                    slot: 3,
                    bank_id: 3
                })
                .is_err()
        );
        assert!(
            reader
                .apply_root(&[reader.identity()])
                .unwrap_err()
                .to_string()
                .contains("poisoned")
        );
        reader.release_bank().unwrap(); // cleanup only
    }
    assert!(two.apply_root(&path_ids).is_err());
    assert_eq!(v.durable_slot(), 1);
    drop(two);
    drop(one);
    drop(v);
    assert!(bm_store::AccountsStore::open(&path).is_err());
}

#[test]
fn preflight_scratch_is_admitted_before_first_allocating_read() {
    let dir = tempfile::tempdir().unwrap();
    let v = View::fresh(&dir.path().join("store"), READ_SCRATCH_BYTES - 1).unwrap();
    v.initialize_empty_genesis().unwrap();
    v.store(&[(Pubkey::from([12; 32]), account(1))]).unwrap();
    v.seal().unwrap();
    assert_eq!(v.preflight_disk_reads(), 0);
    assert!(
        v.apply_root(&[v.identity()])
            .unwrap_err()
            .to_string()
            .contains("budget")
    );
    assert_eq!(
        v.preflight_disk_reads(),
        0,
        "no AccountsStore::get before scratch admission"
    );
    assert_eq!(v.durable_slot(), 0);
    assert!(
        v.apply_root(&[v.identity()])
            .unwrap_err()
            .to_string()
            .contains("poisoned")
    );
}

#[test]
fn preflight_peak_includes_payload_scratch_and_retained_old_values() {
    let dir = tempfile::tempdir().unwrap();
    let payload = 128 * 1024;
    let limit = READ_SCRATCH_BYTES + 6 * payload + 4096;
    let v = View::fresh(&dir.path().join("store"), limit).unwrap();
    let key = Pubkey::from([13; 32]);
    v.initialize_empty_genesis().unwrap();
    v.store(&[(key, AccountSharedData::new(1, payload, &Pubkey::default()))])
        .unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    let child = v
        .fork_child(BankIdentity {
            slot: 1,
            bank_id: 1,
        })
        .unwrap();
    child.store(&[(key, account(2))]).unwrap();
    child.seal().unwrap();
    child.apply_root(&[v.identity(), child.identity()]).unwrap();
    assert!(v.preflight_disk_reads() >= 2);
    assert!(v.budget_peak() >= READ_SCRATCH_BYTES + 5 * payload);
    assert!(v.budget_peak() <= limit);
    assert_eq!(v.load(&key).unwrap().unwrap().0.data().len(), payload);
    assert_eq!(child.load(&key).unwrap().unwrap().0.lamports(), 2);
}

#[test]
fn before_first_root_failure_aborts_with_durable_invalidation() {
    const ENV: &str = "BM_NATIVE_EARLY_FAULT_DIR";
    if let Ok(path) = std::env::var(ENV) {
        let view = View::fresh(Path::new(&path), 512).unwrap();
        // Native genesis cannot admit even its first stored account.
        let _bank = Bank::new_from_genesis_with_external_backend(
            &genesis().0,
            Arc::default(),
            view,
            PartitionedEpochRewardsConfig::default(),
        );
        panic!("genesis budget failure returned");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "before_first_root_failure_aborts_with_durable_invalidation",
            "--nocapture",
        ])
        .env(ENV, &path)
        .output()
        .unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(6),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("shared RAM budget exhausted"));
    assert!(path.join("delta/dirty").exists());
    assert!(!path.join("state.bin").exists());
    assert!(bm_store::AccountsStore::open(&path).is_err());
    let no_budget = dir.path().join("no-budget");
    assert!(View::fresh(&no_budget, 0).is_err());
    assert!(no_budget.join("delta/dirty").exists());
    assert!(bm_store::AccountsStore::open(&no_budget).is_err());
}

#[test]
fn dropped_unrooted_bank_cannot_reseal_or_root_held_backend() {
    let dir = tempfile::tempdir().unwrap();
    let (e, _c, _v, _mint) = pair(&dir.path().join("store"));
    let forks = BankForks::new_rw_arc(e);
    let root = forks.read().unwrap().get(0).unwrap().clone();
    let bank = Bank::new_from_parent(root.clone(), *root.leader(), 1);
    bank.freeze();
    let reader = bank.frozen_external_account_backend().unwrap();
    drop(bank);
    assert!(reader.load(&Pubkey::default()).is_ok());
    assert!(
        reader
            .seal()
            .unwrap_err()
            .to_string()
            .contains("invalid view")
    );
    assert!(
        reader
            .apply_root(&[reader.identity()])
            .unwrap_err()
            .to_string()
            .contains("released")
    );
    assert!(reader.load(&Pubkey::default()).is_err());
}

#[test]
fn released_receipted_prefix_and_live_descendant_can_root() {
    let dir = tempfile::tempdir().unwrap();
    let v = View::fresh(&dir.path().join("store"), READ_SCRATCH_BYTES + 16384).unwrap();
    v.initialize_empty_genesis().unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    let child = v
        .fork_child(BankIdentity {
            slot: 1,
            bank_id: 1,
        })
        .unwrap();
    child
        .store(&[(Pubkey::from([14; 32]), account(1))])
        .unwrap();
    child.seal().unwrap();
    v.release_bank().unwrap();
    v.seal().unwrap();
    v.apply_root(&[v.identity()]).unwrap();
    v.mark_root().unwrap();
    child.apply_root(&[v.identity(), child.identity()]).unwrap();
    child.mark_root().unwrap();
    assert_eq!(v.durable_slot(), 1);
}
