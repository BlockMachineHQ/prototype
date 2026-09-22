use crate::{AccountWrite, AccountsStore, Checkpoint, StoreError};
use solana_account::{Account, AccountSharedData, ReadableAccount, WritableAccount};
use solana_pubkey::Pubkey;
use std::sync::{Arc, Barrier};
use std::time::Instant;

fn account(byte: u8, bytes: usize) -> AccountSharedData {
    AccountSharedData::from(Account {
        lamports: 100 + u64::from(byte),
        data: vec![byte; bytes],
        owner: Pubkey::new_from_array([9; 32]),
        executable: false,
        rent_epoch: 3,
    })
}
fn checkpoint() -> Checkpoint {
    Checkpoint {
        lt_hash: vec![1],
        bank_hashes: vec![2],
        recent_blockhashes: vec![3],
        running_state: vec![4],
        sections: vec![],
    }
}

#[test]
fn dirty_updates_coalesce_and_checkpoint_preserves_slots_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let key = Pubkey::new_unique();
    let deleted = Pubkey::new_unique();
    {
        let store = AccountsStore::open(dir.path()).unwrap();
        store.enable_ram_first(1 << 20).unwrap();
        store
            .publish_shared(1, &[(deleted, account(1, 100))], &[], None)
            .unwrap();
        for slot in 2..=100 {
            store
                .publish_shared(slot, &[(key, account(slot as u8, 100))], &[], None)
                .unwrap();
        }
        store.publish_shared(101, &[], &[deleted], None).unwrap();
        assert_eq!(store.len(), 1);
        assert_eq!(store.backing_write_stats(), (0, 0));
        assert_eq!(store.ram_stats().unwrap().superseded_dirty, 99);
        assert!(dir.path().join("delta/dirty").exists());
        store.publish_shared(102, &[], &[], None).unwrap();
        store
            .publish_shared(102, &[], &[], Some(&checkpoint()))
            .unwrap();
        assert_eq!(store.backing_write_stats(), (1, 164));
        store.persist_on_shutdown().unwrap();
        assert!(store.publish_shared(103, &[], &[], None).is_err());
    }
    let store = AccountsStore::open(dir.path()).unwrap();
    assert_eq!(store.bank_slot(), 102);
    assert_eq!(store.get(&key).unwrap().unwrap().modification_slot, 100);
    assert!(store.get(&deleted).unwrap().is_none());
    assert_eq!(store.len(), 1);
}

#[test]
fn escaped_native_data_handle_prevents_rematerialization() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(4096).unwrap();
    let key = Pubkey::new_unique();
    let native = account(1, 1024);
    let escaped = native.data_clone();
    store
        .publish_shared(1, &[(key, native)], &[], None)
        .unwrap();
    store.drain_ram_for_evidence().unwrap();
    for slot in 2..20 {
        store
            .publish_shared(slot, &[(Pubkey::new_unique(), account(2, 1024))], &[], None)
            .unwrap();
        let loaded = store.get_shared(&key).unwrap().0.unwrap();
        assert!(Arc::ptr_eq(&escaped, &loaded.account.data_clone()));
    }
    drop(escaped);
    store
        .publish_shared(20, &[(Pubkey::new_unique(), account(3, 2048))], &[], None)
        .unwrap();
    assert!(store.ram_stats().unwrap().evictions > 0);
}

#[test]
fn metadata_only_successor_does_not_self_pin_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(4096).unwrap();
    let key = Pubkey::new_unique();
    let first = account(1, 1024);
    let mut second = first.clone();
    second.set_lamports(999);
    store.publish_shared(1, &[(key, first)], &[], None).unwrap();
    store
        .publish_shared(2, &[(key, second)], &[], None)
        .unwrap();
    for slot in 3..100 {
        let mut next = store.get_shared(&key).unwrap().0.unwrap().account;
        next.set_lamports(999);
        store
            .publish_shared(slot, &[(key, next)], &[], None)
            .unwrap();
    }
    store
        .publish_shared(100, &[(Pubkey::new_unique(), account(3, 2048))], &[], None)
        .unwrap();
    assert_eq!(store.ram_stats().unwrap().retired_bytes, 0);
    assert_eq!(
        store
            .get_shared(&key)
            .unwrap()
            .0
            .unwrap()
            .account
            .lamports(),
        999
    );
}

#[test]
fn retained_old_native_version_remains_charged_and_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(8192).unwrap();
    let key = Pubkey::new_unique();
    store
        .publish_shared(1, &[(key, account(1, 1024))], &[], None)
        .unwrap();
    let old = store.get_shared(&key).unwrap().0.unwrap();
    store
        .publish_shared(2, &[(key, account(2, 1024))], &[], None)
        .unwrap();
    assert!(store.ram_stats().unwrap().retired_bytes >= 1024);
    let current = store.get_shared(&key).unwrap().0.unwrap();
    assert!(!Arc::ptr_eq(
        &old.account.data_clone(),
        &current.account.data_clone()
    ));
    assert_eq!(old.account.data()[0], 1);
    assert_eq!(current.account.data()[0], 2);
    drop(old);
    store.publish_shared(3, &[], &[], None).unwrap();
    assert_eq!(store.ram_stats().unwrap().retired_bytes, 0);
}

#[test]
fn concurrent_misses_share_one_native_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    let key = Pubkey::new_unique();
    let data = [7; 1024];
    store
        .commit_slot(
            1,
            &[AccountWrite {
                pubkey: key,
                lamports: 1,
                rent_epoch: 0,
                owner: key,
                executable: false,
                data: &data,
            }],
            &[],
            Some(&checkpoint()),
        )
        .unwrap();
    store.persist_on_shutdown().unwrap();
    drop(store);
    let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
    store.enable_ram_first(8192).unwrap();
    let barrier = Arc::new(Barrier::new(8));
    let results = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    store.get_shared(&key).unwrap().0.unwrap()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    for result in &results {
        assert!(Arc::ptr_eq(
            &results[0].account.data_clone(),
            &result.account.data_clone()
        ));
    }
    assert_eq!(store.ram_stats().unwrap().misses, 1);
}

#[test]
fn pinned_capacity_refusal_is_terminal_and_does_not_publish_batch() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(2048).unwrap();
    let key = Pubkey::new_unique();
    store
        .publish_shared(1, &[(key, account(1, 1024))], &[], None)
        .unwrap();
    let _pin = store.get_shared(&key).unwrap().0.unwrap();
    let new = Pubkey::new_unique();
    assert!(matches!(
        store.publish_shared(2, &[(new, account(2, 1024))], &[], None),
        Err(StoreError::CapacityExceeded { .. })
    ));
    assert_eq!(store.bank_slot(), 1);
    assert_eq!(store.len(), 1);
    assert!(
        store
            .publish_shared(1, &[], &[], Some(&checkpoint()))
            .is_err()
    );
    drop(store);
    assert!(AccountsStore::open(dir.path()).is_err());
}

#[test]
fn oversized_backing_miss_refuses_before_payload_copy() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    let key = Pubkey::new_unique();
    let data = vec![1; 8192];
    store
        .commit_slot(
            1,
            &[AccountWrite {
                pubkey: key,
                lamports: 1,
                rent_epoch: 0,
                owner: key,
                executable: false,
                data: &data,
            }],
            &[],
            Some(&checkpoint()),
        )
        .unwrap();
    store.persist_on_shutdown().unwrap();
    drop(store);
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(2048).unwrap();
    assert!(matches!(
        store.get_shared(&key),
        Err(StoreError::CapacityExceeded { .. })
    ));
    assert_eq!(store.ram_stats().unwrap().resident_bytes, 0);
}

#[test]
fn delete_recreate_and_eviction_never_restore_an_old_value() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(4096).unwrap();
    let key = Pubkey::new_unique();
    store
        .publish_shared(1, &[(key, account(1, 1024))], &[], None)
        .unwrap();
    store.drain_ram_for_evidence().unwrap();
    store.publish_shared(2, &[], &[key], None).unwrap();
    assert!(store.get_shared(&key).unwrap().0.is_none());
    store
        .publish_shared(3, &[(key, account(3, 1024))], &[], None)
        .unwrap();
    for slot in 4..20 {
        store
            .publish_shared(slot, &[(Pubkey::new_unique(), account(4, 1024))], &[], None)
            .unwrap();
    }
    let loaded = store.get_shared(&key).unwrap().0.unwrap();
    assert_eq!(loaded.account.data()[0], 3);
    assert_eq!(loaded.modification_slot, 3);
}

#[test]
fn failed_directory_sync_after_unlink_redirties_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    store.enable_ram_first(8192).unwrap();
    store.publish_shared(1, &[], &[], None).unwrap();
    store
        .publish_shared(1, &[], &[], Some(&checkpoint()))
        .unwrap();
    crate::store::FAIL_CLEAR_DIR_SYNC.with(|fail| fail.set(true));
    assert!(store.persist_on_shutdown().is_err());
    assert!(dir.path().join("delta/dirty").exists());
    drop(store);
    assert!(AccountsStore::open(dir.path()).is_err());
}

/// Same-input benchmark including final drain, fsync and reopen equality.
#[test]
fn fast_hit_during_writeback_keeps_the_original_allocation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
    store.enable_ram_first(2048).unwrap();
    let key = Pubkey::new_unique();
    store
        .publish_shared(1, &[(key, account(1, 1024))], &[], None)
        .unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    *store.before_writeback.lock().unwrap() = Some(Box::new(move || {
        started_tx.send(()).unwrap();
        resume_rx.recv().unwrap();
    }));
    let writer_store = store.clone();
    let writer = std::thread::spawn(move || {
        writer_store.publish_shared(2, &[(Pubkey::new_unique(), account(2, 1024))], &[], None)
    });
    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let pin = store.get_shared(&key).unwrap().0.unwrap();
    resume_tx.send(()).unwrap();
    assert!(matches!(
        writer.join().unwrap(),
        Err(StoreError::CapacityExceeded { .. })
    ));
    let after = store.get_shared(&key).unwrap().0.unwrap();
    assert!(Arc::ptr_eq(
        &pin.account.data_clone(),
        &after.account.data_clone()
    ));
}

#[test]
fn close_excludes_a_publication_waiting_behind_drain() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
    store.enable_ram_first(8192).unwrap();
    store
        .publish_shared(1, &[(Pubkey::new_unique(), account(1, 1024))], &[], None)
        .unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    *store.before_writeback.lock().unwrap() = Some(Box::new(move || {
        started_tx.send(()).unwrap();
        resume_rx.recv().unwrap();
    }));
    let closing = store.clone();
    let closer =
        std::thread::spawn(move || closing.publish_shared(1, &[], &[], Some(&checkpoint())));
    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let publishing = store.clone();
    let publisher = std::thread::spawn(move || {
        publishing.publish_shared(2, &[(Pubkey::new_unique(), account(2, 1024))], &[], None)
    });
    resume_tx.send(()).unwrap();
    closer.join().unwrap().unwrap();
    assert!(matches!(
        publisher.join().unwrap(),
        Err(StoreError::StoreClosed { .. })
    ));
    assert_eq!(store.bank_slot(), 1);
    store.persist_on_shutdown().unwrap();
}

#[test]
fn container_high_water_is_reported_across_small_to_large_transition() {
    let dir = tempfile::tempdir().unwrap();
    let store = AccountsStore::open(dir.path()).unwrap();
    let limit = 1 << 20;
    store.enable_ram_first(limit).unwrap();
    for _ in 0..4096 {
        assert!(store.get_shared(&Pubkey::new_unique()).unwrap().0.is_none());
    }
    let before = store.ram_stats().unwrap();
    for slot in 1..=64 {
        store
            .publish_shared(
                slot,
                &[(Pubkey::new_unique(), account(1, 32768))],
                &[],
                None,
            )
            .unwrap();
    }
    let after = store.ram_stats().unwrap();
    // Record charges alone are not the cache's total allocation envelope.
    assert!(after.container_bytes > 0);
    assert!(before.container_bytes > 0);
    assert!(after.resident_bytes + after.retired_bytes <= limit);
    assert!(after.container_bytes <= 2 * limit);
    assert_eq!(after.workspace_bytes, limit);
    store
        .publish_shared(64, &[], &[], Some(&checkpoint()))
        .unwrap();
    store.persist_on_shutdown().unwrap();
}

/// Same-input benchmark including final drain, fsync and reopen equality.
#[test]
#[ignore = "manual drain-inclusive writeback benchmark"]
fn ram_first_writeback_benchmark() {
    for workload in ["hot", "pressure"] {
        for ram in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = AccountsStore::open(dir.path()).unwrap();
            if ram {
                store.enable_ram_first(16 << 20).unwrap();
            }
            let start = Instant::now();
            let mut last = Vec::new();
            for slot in 1..=128u64 {
                let writes: Vec<_> = (0..1024u64)
                    .map(|i| {
                        let index = if workload == "hot" {
                            i
                        } else {
                            i + slot * 1024
                        };
                        let mut bytes = [0; 32];
                        bytes[..8].copy_from_slice(&index.to_le_bytes());
                        (
                            Pubkey::new_from_array(bytes),
                            account(slot as u8, 1024 + (i as usize % 4) * 512),
                        )
                    })
                    .collect();
                if ram {
                    store.publish_shared(slot, &writes, &[], None).unwrap();
                } else {
                    let borrowed: Vec<_> = writes
                        .iter()
                        .map(|(key, a)| AccountWrite {
                            pubkey: *key,
                            lamports: a.lamports(),
                            rent_epoch: a.rent_epoch(),
                            owner: *a.owner(),
                            executable: a.executable(),
                            data: a.data(),
                        })
                        .collect();
                    store.commit_slot(slot, &borrowed, &[], None).unwrap();
                }
                last = writes;
            }
            let publication_ms = start.elapsed().as_secs_f64() * 1000.0;
            let before_drain = store.backing_write_stats();
            let drain = Instant::now();
            if ram {
                store
                    .publish_shared(128, &[], &[], Some(&checkpoint()))
                    .unwrap();
            } else {
                store
                    .commit_slot(128, &[], &[], Some(&checkpoint()))
                    .unwrap();
            }
            store.persist_on_shutdown().unwrap();
            let drain_ms = drain.elapsed().as_secs_f64() * 1000.0;
            let total_ms = start.elapsed().as_secs_f64() * 1000.0;
            let (records, encoded) = store.backing_write_stats();
            let delta = store.delta_stats();
            let cache = store.ram_stats().unwrap_or_default();
            println!(
                "STORE_BENCH workload={workload} ram={ram} publications=131072 before_drain_records={} before_drain_bytes={} records={records} encoded_bytes={encoded} publication_ms={publication_ms:.3} drain_ms={drain_ms:.3} total_ms={total_ms:.3} segments={} capacity={} alive={} allocations={} reused={} resident={} retired={} superseded={}",
                before_drain.0,
                before_drain.1,
                delta.segments,
                delta.capacity_bytes,
                delta.alive_bytes,
                delta.allocations,
                delta.reused,
                cache.resident_bytes,
                cache.retired_bytes,
                cache.superseded_dirty
            );
            drop(store);
            let reopened = AccountsStore::open(dir.path()).unwrap();
            assert_eq!(reopened.bank_slot(), 128);
            for (key, expected) in last {
                let actual = reopened.get(&key).unwrap().unwrap();
                assert_eq!(actual.data, expected.data());
                assert_eq!(actual.lamports, expected.lamports());
                assert_eq!(actual.modification_slot, 128);
            }
            assert_eq!(
                reopened.len(),
                if workload == "hot" { 1024 } else { 131072 }
            );
        }
    }
}
