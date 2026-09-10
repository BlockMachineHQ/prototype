#[test]
fn dynamic_fee_governor_tracks_exact_parent_nonce_and_sysvar_fees() {
    use solana_fee_calculator::FeeRateGovernor;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_transaction::{
        Transaction,
        sanitized::MessageHash,
        versioned::{VersionedTransaction, sanitized::SanitizedVersionedTransaction},
    };

    let (driver, cache, worker, dir) = stake_cache_test_driver();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    let payer = Keypair::new();
    let nonce = Keypair::new();
    let initial_hash = driver.last_blockhash().unwrap();
    {
        let mut bh = lock_recover(&driver.branch.bankhash);
        // The reported mainnet configuration, with a busy snapshot parent.
        bh.fee_governor.governor =
            FeeRateGovernor::new(10_000, 20_000).clone_with_lamports_per_signature(5000);
        bh.signature_count = 30_000;
    }
    driver
        .branch
        .capitalization
        .store(100_000_000, Ordering::Relaxed);
    driver.prepare_slot(2, 1).unwrap();
    assert_eq!(
        lock_recover(&driver.branch.bankhash)
            .fee_governor
            .governor
            .lamports_per_signature,
        5500
    );
    assert_eq!(driver.slot_exec_env().blockhash_fee, 5000);
    let mut system = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    system.set_executable(true);
    // The lightweight driver fixture has an empty deprecated sysvar. Nonce
    // initialization requires the snapshot's registered hash to be present.
    let mut recent_data = bincode::serialize(&vec![(initial_hash, 5000u64)]).unwrap();
    recent_data.resize(8 + MAX_RECENT_BLOCKHASHES * 40, 0);
    let mut recent_account = AccountSharedData::new(10_000_000, recent_data.len(), &sysvar::id());
    recent_account.set_data_from_slice(&recent_data);
    driver
        .apply_writes(
            2,
            vec![
                (solana_system_program::id(), system),
                (sysvar::recent_blockhashes::id(), recent_account),
                (
                    payer.pubkey(),
                    AccountSharedData::new(50_000_000, 0, &solana_system_program::id()),
                ),
            ],
            None,
        )
        .unwrap();
    driver.refresh_sysvar_cache(2);

    let execute = |slot, tx: Transaction, expected_signatures| {
        let staged = solana_runtime_transaction::runtime_transaction::RuntimeTransaction::<
            SanitizedVersionedTransaction,
        >::try_from(
            SanitizedVersionedTransaction::try_from(VersionedTransaction::from(tx)).unwrap(),
            MessageHash::Compute,
            None,
        )
        .unwrap();
        let tx = ReplayTransaction::try_from(
            staged,
            solana_message::SimpleAddressLoader::Disabled,
            &driver.sanitize_params().reserved_account_keys,
        )
        .unwrap();
        let env = driver.slot_exec_env();
        let entry = driver.execute_entry(&env, slot, &[tx]).unwrap();
        assert_eq!(entry.status_updates[0].3, Ok(()));
        assert_eq!(entry.signature_count, expected_signatures);
        // Governor adjustment does not change ordinary FeeStructure pricing.
        assert_eq!(entry.fee.transaction_fee(), 5000 * expected_signatures);
        driver.commit_group(slot, vec![entry]).unwrap();
        let account = driver
            .active_view(&nonce.pubkey(), slot)
            .unwrap()
            .unwrap()
            .account;
        let data = verify_nonce_account(&account, env.next_durable_nonce.as_hash()).unwrap();
        assert_eq!(data.get_lamports_per_signature(), env.blockhash_fee);
    };
    execute(
        2,
        Transaction::new_signed_with_payer(
            &solana_system_interface::instruction::create_nonce_account(
                &payer.pubkey(),
                &nonce.pubkey(),
                &payer.pubkey(),
                2_000_000,
            ),
            Some(&payer.pubkey()),
            &[&payer, &nonce],
            initial_hash,
        ),
        2,
    );
    // Inject aggregate parent load rather than creating 30k transactions. The
    // real nonce transactions above/below separately verify signature accounting.
    lock_recover(&driver.branch.bankhash).signature_count = 30_000;
    driver
        .finalize_slot(2, 1, Hash::new_unique(), &pool)
        .unwrap();
    driver.promote_scratch(2).unwrap();
    driver.set_slot(2);
    let parent = driver.pin_current_bank().unwrap();
    let before = driver.shutdown_checkpoint(2);
    let metadata = |parent: &FrozenBank, slot| CompletedSlotVersion {
        slot,
        parent_slot: parent.id.slot,
        parent_block_id: parent.id.block_id,
        version_tag: Hash::new_unique(),
        block_id: Hash::new_unique(),
    };
    let child = |parent: &FrozenBank, slot, nonce_hash, signatures, expected_fee| {
        let native = FeeRateGovernor::new_derived(
            &parent.state.fee_governor.governor,
            parent.state.fee_governor.signature_count,
        );
        assert_eq!(native.lamports_per_signature, expected_fee);
        driver
            .with_frozen_parent(
                parent,
                metadata(parent, slot),
                || -> Result<(), OverlayError> {
                    driver.prepare_slot(slot, parent.id.slot)?;
                    assert_eq!(
                        lock_recover(&driver.branch.bankhash).fee_governor.governor,
                        native
                    );
                    assert_eq!(
                        driver.slot_exec_env().blockhash_fee,
                        parent.state.fee_governor.last_blockhash_fee
                    );
                    execute(
                        slot,
                        Transaction::new_signed_with_payer(
                            &[solana_system_interface::instruction::advance_nonce_account(
                                &nonce.pubkey(),
                                &payer.pubkey(),
                            )],
                            Some(&payer.pubkey()),
                            &[&payer],
                            nonce_hash,
                        ),
                        1,
                    );
                    lock_recover(&driver.branch.bankhash).signature_count = signatures;
                    let blockhash = Hash::new_unique();
                    driver.finalize_slot(slot, parent.id.slot, blockhash, &pool)?;
                    let recent = driver
                        .active_view(&sysvar::recent_blockhashes::id(), slot)?
                        .unwrap()
                        .account;
                    let entries = parse_recent_blockhashes(recent.data()).unwrap();
                    assert_eq!(entries.front(), Some(&(blockhash, expected_fee)));
                    assert_eq!(entries[1].1, parent.state.fee_governor.last_blockhash_fee);
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
            .bank
            .unwrap()
            .frozen_bank()
    };
    let nonce_hash = *DurableNonce::from_blockhash(&initial_hash).as_hash();
    let hot = child(&parent, 3, nonce_hash, 30_000, 6000);
    let cold = child(&parent, 4, nonce_hash, 0, 6000);
    let advanced_nonce =
        *DurableNonce::from_blockhash(parent.state.recent_blockhashes.front().unwrap()).as_hash();
    let hot_child = child(&hot, 5, advanced_nonce, 1, 6500);
    let cold_child = child(&cold, 6, advanced_nonce, 1, 5500);
    assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
    // The exact parent, not the most recently executed sibling, survives abort.
    let failed =
        driver.with_frozen_parent(&hot, metadata(&hot, 7), || -> Result<(), OverlayError> {
            driver.prepare_slot(7, 3)?;
            assert_eq!(
                lock_recover(&driver.branch.bankhash)
                    .fee_governor
                    .governor
                    .lamports_per_signature,
                6500
            );
            Err(OverlayError::FlushFailed("injected".into()))
        });
    assert!(failed.is_err());
    assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
    // Native serde skips the current fee; our checkpoint codec must not.
    let blob = &before
        .sections
        .iter()
        .find(|(name, _)| name == crate::fee_governor::CHECKPOINT_SECTION)
        .unwrap()
        .1;
    let restored: crate::fee_governor::FeeGovernorState = bincode::deserialize(blob).unwrap();
    assert_eq!(restored, parent.state.fee_governor);
    assert_eq!(restored.governor.lamports_per_signature, 5500);
    drop(hot_child);
    drop(cold_child);
    drop(hot);
    drop(cold);
    drop(parent);
    drop(driver);
    drop(cache);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
