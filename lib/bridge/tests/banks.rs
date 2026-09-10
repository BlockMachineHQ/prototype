use std::io;
use std::sync::Arc;
use std::time::Duration;

use bm_bridge::{
    AccountReadError, BankAccountReader, BankBlockhash, BankIdentity, BankSnapshot, Bridge,
    BridgeAccount, BridgeEvent, Commitment, RecvTimeoutError, SlotPhase,
};

struct Accounts(u8);
impl BankAccountReader for Accounts {
    fn get(&self, key: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        Ok((key[0] != 0).then(|| BridgeAccount {
            lamports: self.0 as u64,
            rent_epoch: 2,
            owner: [3; 32],
            executable: false,
            data: vec![self.0],
        }))
    }
}

fn bank(slot: u64, version: u8) -> Arc<BankSnapshot> {
    Arc::new(
        BankSnapshot::new(
            BankIdentity {
                slot,
                bank_hash: [version; 32],
            },
            Some(slot - 2),
            100 + u64::from(version),
            1_000 + u64::from(version),
            vec![
                BankBlockhash {
                    hash: [version; 32],
                    last_valid_block_height: 250 + u64::from(version),
                },
                BankBlockhash {
                    hash: [254; 32],
                    last_valid_block_height: 100 + u64::from(version),
                },
                BankBlockhash {
                    hash: [255; 32],
                    last_valid_block_height: 99 + u64::from(version),
                },
            ],
            Arc::new(Accounts(version)),
        )
        .unwrap(),
    )
}

fn seeded() -> Arc<Bridge> {
    let bridge = Bridge::new();
    for (level, slot, version) in [
        (Commitment::Processed, 10, 1),
        (Commitment::Confirmed, 8, 2),
        (Commitment::Finalized, 6, 3),
    ] {
        bridge
            .publish_bank(level, bank(slot, version), None)
            .unwrap();
    }
    bridge
}

#[test]
fn immutable_pins_keep_all_bank_fields_across_replacement_and_bridge_drop() {
    let bridge = seeded();
    let old = bridge.pin_bank(Commitment::Processed).unwrap().bank;
    let confirmed = bridge.pin_bank(Commitment::Confirmed).unwrap().bank;
    let rooted = bridge.pin_bank(Commitment::Finalized).unwrap().bank;
    let subscription = bridge.hub.subscribe_default();
    let updates = bridge.accounts_hub.subscribe(1);
    for (slot, version) in [(10, 4), (8, 5), (10, 1)] {
        assert!(
            bridge
                .publish_bank(Commitment::Processed, bank(slot, version), None)
                .unwrap()
        );
        let BridgeEvent::Slot(event) = subscription.recv_timeout(Duration::ZERO).unwrap();
        assert_eq!(
            (event.slot, event.parent, event.phase),
            (slot, Some(slot - 2), SlotPhase::Processed)
        );
    }
    assert!(
        !bridge
            .publish_bank(Commitment::Processed, bank(10, 1), None)
            .unwrap()
    );
    assert_eq!(
        subscription.recv_timeout(Duration::ZERO),
        Err(RecvTimeoutError::Timeout)
    );
    assert!(matches!(
        updates.recv_timeout(Duration::ZERO),
        Err(RecvTimeoutError::Timeout)
    ));
    drop(bridge);
    for (pin, slot, version) in [(old, 10, 1), (confirmed, 8, 2), (rooted, 6, 3)] {
        assert_eq!(
            pin.identity(),
            BankIdentity {
                slot,
                bank_hash: [version; 32]
            }
        );
        assert_eq!(pin.block_height(), 100 + u64::from(version));
        assert_eq!(pin.capitalization(), 1_000 + u64::from(version));
        assert_eq!(pin.latest_blockhash().hash, [version; 32]);
        assert!(
            pin.is_blockhash_valid(&[254; 32]),
            "inclusive oldest-valid boundary"
        );
        assert!(!pin.is_blockhash_valid(&[255; 32]));
        assert!(!pin.is_blockhash_valid(&[253; 32]));
        assert_eq!(pin.account(&[1; 32]).unwrap().unwrap().data, vec![version]);
        assert!(pin.account(&[0; 32]).unwrap().is_none());
    }
}

#[test]
fn confirmed_served_and_attested_hashes_are_separate() {
    let bridge = seeded();
    let served = bank(12, 4);
    let attested = BankIdentity {
        slot: 12,
        bank_hash: [99; 32],
    };
    bridge
        .publish_bank(Commitment::Confirmed, served.clone(), Some(attested))
        .unwrap();
    let pin = bridge.pin_bank(Commitment::Confirmed).unwrap();
    assert_eq!(pin.attested, Some(attested));
    assert_eq!(pin.bank.identity(), served.identity());
    assert_eq!(pin.bank.account(&[1; 32]).unwrap().unwrap().lamports, 4);
    assert!(
        bridge
            .publish_bank(Commitment::Confirmed, bank(14, 5), Some(attested))
            .is_err()
    );
    assert!(
        bridge
            .publish_bank(Commitment::Processed, served, Some(attested))
            .is_err()
    );
    assert_eq!(
        bridge
            .pin_bank(Commitment::Confirmed)
            .unwrap()
            .bank
            .identity(),
        pin.bank.identity()
    );
}

#[test]
fn legacy_watermarks_never_create_query_banks() {
    let bridge = Bridge::new();
    bridge.view.set_root_slot(100);
    bridge.view.advance_processed_slot(200);
    bridge.view.advance_cluster_confirmed_slot(150);
    bridge.view.advance_cluster_finalized_slot(50);
    for level in [
        Commitment::Processed,
        Commitment::Confirmed,
        Commitment::Finalized,
    ] {
        assert!(bridge.pin_bank(level).is_err());
    }
    assert!(bridge.start_bank_capture(4).is_err());
}

#[test]
fn pinned_store_read_failures_propagate_as_errors_not_absence() {
    struct Failing;
    impl BankAccountReader for Failing {
        fn get(&self, _: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
            Err(AccountReadError::Store("corrupt slab".to_owned()))
        }
    }
    let bridge = Bridge::new();
    let snapshot = Arc::new(
        BankSnapshot::new(
            BankIdentity {
                slot: 10,
                bank_hash: [1; 32],
            },
            Some(8),
            100,
            1_000,
            vec![BankBlockhash {
                hash: [1; 32],
                last_valid_block_height: 250,
            }],
            Arc::new(Failing),
        )
        .unwrap(),
    );
    for level in [
        Commitment::Processed,
        Commitment::Confirmed,
        Commitment::Finalized,
    ] {
        bridge.publish_bank(level, snapshot.clone(), None).unwrap();
        let pin = bridge.pin_bank(level).unwrap();
        let error = pin.bank.account(&[1; 32]).unwrap_err();
        assert_eq!(error.reason(), "corrupt slab");
    }
}

#[test]
fn capture_preserves_actual_identity_changes_and_successful_drain_sequence() {
    let bridge = seeded();
    let mut capture = bridge.start_bank_capture(8).unwrap();
    assert_eq!(
        capture.initial(),
        [bank(10, 1).identity(), bank(8, 2).identity()]
    );
    assert!(bridge.start_bank_capture(8).is_err());
    for (level, slot, version) in [
        (Commitment::Processed, 10, 4),
        (Commitment::Confirmed, 12, 5),
        (Commitment::Processed, 8, 2),
        (Commitment::Processed, 10, 1),
    ] {
        bridge
            .publish_bank(level, bank(slot, version), None)
            .unwrap();
    }
    bridge
        .publish_bank(Commitment::Processed, bank(10, 1), None)
        .unwrap();
    bridge
        .publish_bank(
            Commitment::Confirmed,
            bank(12, 5),
            Some(BankIdentity {
                slot: 12,
                bank_hash: [99; 32],
            }),
        )
        .unwrap();
    bridge
        .publish_bank(Commitment::Finalized, bank(8, 2), None)
        .unwrap();
    let mut rows = Vec::new();
    capture
        .drain_available(|row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();
    bridge
        .publish_bank(Commitment::Confirmed, bank(14, 6), None)
        .unwrap();
    let end_seq = capture
        .finish(|row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();
    assert_eq!(end_seq, 6);
    assert_eq!(
        rows.iter()
            .map(|r| (r.seq, r.commitment, r.bank))
            .collect::<Vec<_>>(),
        vec![
            (1, Commitment::Processed, bank(10, 4).identity()),
            (2, Commitment::Confirmed, bank(12, 5).identity()),
            (3, Commitment::Processed, bank(8, 2).identity()),
            (4, Commitment::Processed, bank(10, 1).identity()),
            (5, Commitment::Confirmed, bank(14, 6).identity()),
        ]
    );
    assert!(bridge.start_bank_capture(1).is_ok());
}

#[test]
fn overflow_and_writer_failure_permanently_forbid_complete_end() {
    let bridge = seeded();
    let mut capture = bridge.start_bank_capture(1).unwrap();
    bridge
        .publish_bank(Commitment::Processed, bank(12, 4), None)
        .unwrap();
    bridge
        .publish_bank(Commitment::Processed, bank(14, 5), None)
        .unwrap();
    assert!(capture.is_incomplete());
    assert!(capture.drain_available(|_| Ok(())).is_err());
    assert!(capture.finish(|_| Ok(())).is_err());
    assert_eq!(
        bridge.pin_bank(Commitment::Processed).unwrap().bank.slot(),
        14
    );

    let mut capture = bridge.start_bank_capture(1).unwrap();
    bridge
        .publish_bank(Commitment::Processed, bank(16, 6), None)
        .unwrap();
    assert!(
        capture
            .drain_available(|_| Err(io::Error::other("disk full")))
            .is_err()
    );
    assert!(capture.is_incomplete());
    assert!(capture.finish(|_| Ok(())).is_err());
}

#[test]
fn capture_registration_and_concurrent_publication_have_no_initial_gap() {
    let bridge = seeded();
    let publisher = std::thread::spawn({
        let bridge = bridge.clone();
        move || {
            for slot in 11..=1000 {
                bridge
                    .publish_bank(Commitment::Processed, bank(slot, 4), None)
                    .unwrap();
            }
        }
    });
    let capture = bridge.start_bank_capture(1000).unwrap();
    let initial = capture.initial()[0].slot;
    publisher.join().unwrap();
    let mut slots = Vec::new();
    let next = capture
        .finish(|row| {
            slots.push(row.bank.slot);
            Ok(())
        })
        .unwrap();
    assert_eq!(slots, ((initial + 1)..=1000).collect::<Vec<_>>());
    assert_eq!(next, slots.len() as u64 + 1);
}

#[test]
fn dropping_capture_detaches_and_source_loss_cannot_complete() {
    let bridge = seeded();
    drop(bridge.start_bank_capture(1).unwrap());
    let capture = bridge.start_bank_capture(1).unwrap();
    drop(bridge);
    assert!(capture.finish(|_| Ok(())).is_err());
}

#[test]
fn zero_lamport_post_state_is_absence_like_pinned_accounts_db_load() {
    assert!(bank(10, 0).account(&[1; 32]).unwrap().is_none());
}

#[test]
fn live_drain_is_bounded_even_when_each_write_publishes_another_bank() {
    let bridge = seeded();
    let mut capture = bridge.start_bank_capture(2).unwrap();
    bridge
        .publish_bank(Commitment::Processed, bank(12, 4), None)
        .unwrap();
    let mut rows = Vec::new();
    capture
        .drain_available(|row| {
            rows.push(row.seq);
            bridge
                .publish_bank(Commitment::Processed, bank(row.bank.slot + 1, 4), None)
                .unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, [1]);
    assert_eq!(
        capture
            .finish(|row| {
                rows.push(row.seq);
                Ok(())
            })
            .unwrap(),
        3
    );
    assert_eq!(rows, [1, 2]);
}

#[test]
fn finish_write_error_cannot_authorize_end_and_empty_bank_is_refused() {
    let bridge = seeded();
    let capture = bridge.start_bank_capture(1).unwrap();
    bridge
        .publish_bank(Commitment::Processed, bank(12, 4), None)
        .unwrap();
    assert!(
        capture
            .finish(|_| Err(io::Error::other("final drain failed")))
            .is_err()
    );
    assert!(
        BankSnapshot::new(
            BankIdentity {
                slot: 10,
                bank_hash: [1; 32]
            },
            Some(8),
            100,
            1_000,
            vec![],
            Arc::new(Accounts(1)),
        )
        .is_err()
    );
    assert!(
        BankSnapshot::new(
            BankIdentity {
                slot: 10,
                bank_hash: [1; 32]
            },
            Some(8),
            100,
            1_000,
            vec![BankBlockhash {
                hash: [1; 32],
                last_valid_block_height: 99
            }],
            Arc::new(Accounts(1)),
        )
        .is_err()
    );
}
