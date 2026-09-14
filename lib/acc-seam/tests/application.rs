//! Application compatibility is checked under the retained clean-store lock,
//! before native restoration starts a new dirty session.
use bm_acc_seam::View;
use solana_runtime::{bank::Bank, bank_forks::BankForks, runtime_config::RuntimeConfig};
use std::sync::Arc;

const BUDGET: usize = 128 * 1024 * 1024;

#[test]
fn application_refusal_preserves_clean_state_and_acceptance_starts_dirty_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
        1_000_000_000,
        &solana_pubkey::Pubkey::new_unique(),
        1_000_000_000,
    )
    .genesis_config;
    let backend = View::fresh(&path, BUDGET).unwrap();
    let zero = Bank::new_from_genesis_with_external_backend(
        &genesis,
        Arc::default(),
        backend.clone(),
        Default::default(),
    );
    let forks = BankForks::new_rw_arc(zero);
    let zero = forks.read().unwrap().root_bank();
    zero.freeze();
    let leaders = solana_runtime::leader_schedule_utils::leader_schedule(0, &zero).unwrap();
    let bank = Bank::new_from_parent(zero.clone(), leaders.get_slot_leader_at_index(3), 3);
    bank.freeze();
    Bank::calculate_and_set_block_id_for_dcou(&bank);
    forks.write().unwrap().insert(bank);
    drop(forks.write().unwrap().set_root(3, None, None));
    let root = forks.read().unwrap().root_bank();
    drop(zero);
    drop(forks);
    let expected = (root.slot(), root.hash(), root.block_id());
    backend
        .checkpoint_root(
            &root,
            &genesis,
            dir.path(),
            BUDGET,
            vec![("application_v1".into(), b"new".to_vec())],
        )
        .unwrap();
    drop(root);
    drop(backend);
    let clean = std::fs::read(path.join("state.bin")).unwrap();
    let rejected = View::resume_checkpoint_checked(
        &path,
        BUDGET,
        &genesis,
        &RuntimeConfig::default(),
        Default::default(),
        |info| {
            assert_eq!((info.slot, info.bank_hash, info.block_id), expected);
            assert_eq!(info.section("application_v1").as_deref(), Some(&b"new"[..]));
            assert!(!path.join("delta/dirty").exists());
            assert!(
                bm_store::AccountsStore::open_clean_checkpoint(&path).is_err(),
                "classification lock must still be held"
            );
            Err("operator application contract refuses this generation".into())
        },
    );
    assert!(rejected.is_err());
    assert_eq!(std::fs::read(path.join("state.bin")).unwrap(), clean);
    assert!(!path.join("delta/dirty").exists());
    let (backend, bank) = View::resume_checkpoint_checked(
        &path,
        BUDGET,
        &genesis,
        &RuntimeConfig::default(),
        Default::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!((bank.slot(), bank.hash(), bank.block_id()), expected);
    assert!(path.join("delta/dirty").exists());
    drop(bank);
    drop(backend);
    // Interrupted native sessions are refused before application inspection.
    assert!(
        View::resume_checkpoint_checked(
            &path,
            BUDGET,
            &genesis,
            &RuntimeConfig::default(),
            Default::default(),
            |_| panic!("dirty store reached compatibility callback"),
        )
        .is_err()
    );
}
