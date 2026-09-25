// Included in feed::tests to exercise the production range orchestration with
// real SVM transactions and inspect prefix effects before workspace restoration.

#[test]
fn completed_ranges_preserve_cross_range_dependencies_and_hash() {
    use solana_account::WritableAccount;
    let payer = Keypair::new();
    let recipient = Pubkey::new_unique();
    let system = solana_sdk_ids::system_program::id();
    let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    program.set_executable(true);
    let accounts = [
        (
            payer.pubkey(),
            AccountSharedData::new(50_000_000, 0, &system),
        ),
        (recipient, AccountSharedData::new(1_000_000, 0, &system)),
        (system, program),
    ];
    let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
    let pool = ThreadPoolBuilder::new().num_threads(4).build().unwrap();
    let anchor = retained_anchor(&driver, &pool);
    let before = driver.shutdown_checkpoint(2);
    let hash = driver.last_blockhash().unwrap();
    let first = Entry::new(
        &hash,
        1,
        vec![solana_system_transaction::transfer(
            &payer, &recipient, 10, hash,
        )],
    );
    let second = Entry::new(
        &first.hash,
        1,
        vec![solana_system_transaction::transfer(
            &payer, &recipient, 20, hash,
        )],
    );
    let tick = Entry::new(&second.hash, 1, vec![]);
    let payload = vec![first, second, tick];
    let mut expected = None;
    for width in [1, 4] {
        for ranges in [
            vec![(0..3, true)],
            vec![(0..1, false), (1..2, false), (2..3, true)],
        ] {
            let executed = driver
                .with_retained_parent(
                    &anchor,
                    retained_metadata(3, 2, anchor.metadata.block_id),
                    || {
                        let result = super::replay_slot(
                            3,
                            2,
                            ReplayEntryInput::Ranges(payload.clone(), ranges),
                            &driver,
                            &pool,
                            &pool,
                            width,
                            0,
                        )?;
                        assert_eq!(driver.last_blockhash(), Some(payload[2].hash));
                        assert_eq!(
                            driver
                                .active_scratch()
                                .unwrap()
                                .get(&recipient, 3)
                                .unwrap()
                                .unwrap()
                                .account
                                .lamports(),
                            1_000_030
                        );
                        Ok::<_, ReplayFeedError>(result)
                    },
                )
                .unwrap()
                .unwrap();
            let actual = executed.outcome.computed_hash;
            assert_eq!(*expected.get_or_insert(actual), actual);
            assert_retained_checkpoint_unchanged(&driver, &before);
        }
    }
    drop(anchor);
    drop(driver);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn later_range_failure_preserves_executed_prefix_and_drains_before_restoration() {
    use solana_account::WritableAccount;
    for width in [1, 4] {
        for failure in ["sanitize", "ticks", "poh", "signature"] {
            let payer = Keypair::new();
            let recipient = Pubkey::new_unique();
            let system = solana_sdk_ids::system_program::id();
            let mut program = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
            program.set_executable(true);
            let accounts = [
                (
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &system),
                ),
                (recipient, AccountSharedData::new(1_000_000, 0, &system)),
                (system, program),
            ];
            let (driver, worker, dir, _) = replay_test_driver_with_accounts(&accounts, 3);
            let pool = ThreadPoolBuilder::new().num_threads(width).build().unwrap();
            let anchor = retained_anchor(&driver, &pool);
            let before = driver.shutdown_checkpoint(2);
            let hash = driver.last_blockhash().unwrap();
            let first = Entry::new(
                &hash,
                1,
                vec![solana_system_transaction::transfer(
                    &payer, &recipient, 10, hash,
                )],
            );
            let mut tx: VersionedTransaction =
                solana_system_transaction::transfer(&payer, &recipient, 20, hash).into();
            if failure == "sanitize" {
                tx.message = VersionedMessage::V0(v0::Message {
                    header: solana_message::MessageHeader {
                        num_required_signatures: 1,
                        num_readonly_signed_accounts: 0,
                        num_readonly_unsigned_accounts: 0,
                    },
                    account_keys: vec![payer.pubkey()],
                    recent_blockhash: hash,
                    instructions: vec![],
                    address_table_lookups: vec![v0::MessageAddressTableLookup {
                        account_key: Pubkey::new_unique(),
                        writable_indexes: vec![0],
                        readonly_indexes: vec![],
                    }],
                });
            }
            if failure == "signature" {
                tx.signatures[0] = solana_signature::Signature::default();
            }
            let mut second = entry::next_versioned_entry(&first.hash, 1, vec![tx]);
            if failure == "poh" {
                second.hash = Hash::new_unique();
            }
            let tick = Entry::new(&second.hash, 1, vec![]);
            let (payload, ranges) = if failure == "ticks" {
                (vec![first, second], vec![(0..1, false), (1..2, true)])
            } else {
                (vec![first, second, tick], vec![(0..1, false), (1..3, true)])
            };
            drop(driver.verification_queue.lock().unwrap().take());
            let retained_before = driver.store.retained_bytes();
            let result = driver.with_retained_parent(
                &anchor,
                retained_metadata(3, 2, anchor.metadata.block_id),
                || {
                    let result = super::replay_slot(
                        3,
                        2,
                        ReplayEntryInput::Ranges(payload, ranges),
                        &driver,
                        &pool,
                        &pool,
                        width,
                        0,
                    );
                    let received = driver
                        .active_scratch()
                        .unwrap()
                        .get(&recipient, 3)
                        .unwrap()
                        .unwrap()
                        .account
                        .lamports();
                    assert!(received >= 1_000_010, "prefix did not execute: {failure}");
                    if matches!(failure, "sanitize" | "ticks") {
                        assert_eq!(received, 1_000_010);
                        assert_eq!(driver.last_blockhash(), Some(hash));
                    }
                    assert!(driver.bank_hash_at(3).is_none(), "invalid bank froze");
                    result
                },
            );
            match (failure, result) {
                (
                    "sanitize",
                    Err(ReplayFeedError::Transaction(
                        solana_transaction_error::TransactionError::AddressLookupTableNotFound,
                    )),
                ) => {}
                (
                    "ticks",
                    Err(ReplayFeedError::BlockVerify {
                        reason: "too few ticks",
                        ..
                    }),
                ) => {}
                (
                    "poh",
                    Err(ReplayFeedError::BlockVerify {
                        reason: "PoH entry-hash chain",
                        ..
                    }),
                ) => {}
                (
                    "signature",
                    Err(ReplayFeedError::BlockVerify {
                        reason: "transaction signature",
                        ..
                    }),
                ) => {}
                (failure, result) => panic!(
                    "unexpected {failure} result: {}",
                    result
                        .err()
                        .map_or("success".to_owned(), |error| error.to_string())
                ),
            }
            // Successful handlers may be cached after a verification rejection;
            // dropping idle workers must release the last execution charge.
            drop(driver.native_session.lock().unwrap().take());
            drop(driver.verification_queue.lock().unwrap().take());
            assert_eq!(driver.store.retained_bytes(), retained_before);
            assert_retained_checkpoint_unchanged(&driver, &before);
            drop(anchor);
            drop(driver);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

#[test]
fn range_verification_observed_errors_panics_and_cleanup_are_isolated() {
    use solana_ledger::{
        block_error::BlockError,
        blockstore_processor::{AsyncVerificationResult, BlockstoreProcessorError},
    };
    use solana_transaction_error::TransactionError;
    fn result(error: Option<BlockstoreProcessorError>) -> AsyncVerificationResult {
        AsyncVerificationResult {
            poh_verify_elapsed: 0,
            transaction_verify_elapsed: 0,
            error,
        }
    }
    let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
    let pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    let before = driver.store.retained_bytes();
    let mut verification = driver.verification(3).unwrap();
    let (release, wait) = bounded(1);
    verification
        .test_job(&pool, move || {
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            result(Some(BlockstoreProcessorError::InvalidBlock(
                BlockError::InvalidEntryHash,
            )))
        })
        .unwrap();
    verification
        .test_job(&pool, || {
            result(Some(BlockstoreProcessorError::InvalidTransaction(
                TransactionError::SignatureFailure,
            )))
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Err(error) = verification.collect() {
            assert!(matches!(
                error,
                ReplayFeedError::BlockVerify {
                    reason: "transaction signature",
                    ..
                }
            ));
            break;
        }
        assert!(Instant::now() < deadline, "signature job waited for PoH");
        std::thread::sleep(Duration::from_millis(1));
    }
    release.send(()).unwrap();
    assert!(matches!(
        verification.finish(),
        Err(ReplayFeedError::BlockVerify {
            reason: "PoH entry-hash chain",
            ..
        })
    ));
    assert!(verification.into_idle().is_none());
    assert_eq!(driver.store.retained_bytes(), before);

    // A panic must return its accounting token, remain fatal after collection,
    // drain another outstanding job, and never enter the idle collector cache.
    let mut verification = driver.verification(4).unwrap();
    let completed = Arc::new(AtomicBool::new(false));
    let done = completed.clone();
    let (release, wait) = bounded(1);
    verification
        .test_job(&pool, move || {
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            done.store(true, Ordering::Release);
            result(None)
        })
        .unwrap();
    verification
        .test_job(&pool, || panic!("injected verification worker panic"))
        .unwrap();
    std::thread::scope(|scope| {
        let drain = scope.spawn(|| verification.finish());
        release.send(()).unwrap();
        assert!(matches!(
            drain.join().unwrap(),
            Err(ReplayFeedError::SlotReplayPanicked { slot: 4 })
        ));
    });
    assert!(completed.load(Ordering::Acquire));
    assert!(verification.into_idle().is_none());
    assert_eq!(driver.store.retained_bytes(), before);
    let clean = driver.verification(5).unwrap().into_idle().unwrap();
    *driver.verification_queue.lock().unwrap() = Some(clean);
    let retained = driver.store.retained_bytes();
    let mut next = driver.verification(6).unwrap();
    assert_eq!(
        driver.store.retained_bytes(),
        retained,
        "clean queue was reallocated"
    );
    next.finish().unwrap();
    drop(next);
    assert_eq!(driver.store.retained_bytes(), before);
    drop(driver);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn replay_reservation_reclaims_idle_verification_before_capacity_refusal() {
    let (driver, worker, dir, _) = replay_test_driver_with_accounts(&[], 2);
    let baseline = driver.store.retained_bytes();
    *driver.verification_queue.lock().unwrap() = driver.verification(3).unwrap().into_idle();
    let idle = driver.store.retained_bytes() - baseline;
    assert_eq!(idle, crate::verification::QUEUE_RETAINED_BYTES);
    let exhaust = driver
        .store
        .reserve_retained_bytes(crate::overlay::MAX_RETAINED_BYTES - driver.store.retained_bytes())
        .unwrap();
    let reservation = driver.reserve_replay_bytes(idle).unwrap();
    assert!(driver.verification_queue.lock().unwrap().is_none());
    drop(reservation);
    drop(exhaust);
    assert_eq!(driver.store.retained_bytes(), baseline);
    drop(driver);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
