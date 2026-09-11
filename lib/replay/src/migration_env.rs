// Production boundary integration, included in driver::tests to inspect private
// environment identity without exporting a production test API. Native reference:
// runtime/src/bank/builtins/core_bpf_migration/mod.rs::tests::migration_env_bank_boundary.
// Current reference is that symbol at the Cargo.toml pin. Historical vector provenance:
// 2299355959d9804610ba5c41dd0368660acee4bf + that test:
// noop_aligned.so SHA256 1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802,
// 2024 bytes, child epoch 1 / slot 32, Rent::default(), successful migration
// capitalization delta -13_780_800; rejected migration delta 0 and no writes.
mod migration_env {
    use super::*;
    use solana_loader_v3_interface::get_program_data_address;
    use solana_signer::Signer;
    use solana_transaction::Transaction;

    const ELF: &[u8] = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so");

    #[test]
    fn migration_env_boundary_selection_and_old_early_install_differ() {
        assert_eq!(ELF.len(), 2024);
        // None, stale, future, matching-rejecting, matching-accepting. Epoch is
        // explicit even when the optional environment is absent.
        for parent_disabled in [false, true] {
            for (prediction_epoch, prediction_disabled) in [
                (1, None),
                (0, Some(false)),
                (2, Some(false)),
                (1, Some(true)),
                (1, Some(false)),
            ] {
                let v3 = agave_feature_set::enable_sbpf_v3_deployment_and_execution::id();
                let disable = agave_feature_set::disable_sbpf_v0_execution::id();
                let reenable = agave_feature_set::reenable_sbpf_v0_execution::id();
                let active = if parent_disabled {
                    vec![v3, disable]
                } else {
                    vec![v3]
                };
                let (mut driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
                    EpochSchedule::custom(32, 32, false),
                    0,
                    &active,
                );
                driver.hashes_per_tick_enabled = false;
                let catalog = driver.epoch_stake_catalog();
                driver.set_epoch_source(Arc::new(TestEpochSource {
                    catalog,
                    vote_pubkey: Pubkey::new_unique(),
                    published: AtomicBool::new(false),
                }));
                driver
                    .branch
                    .capitalization
                    .store(1_000_000_000_000, Ordering::Relaxed);
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(1)
                    .build()
                    .unwrap();
                let payer = solana_keypair::Keypair::new_from_array([17; 32]);
                let sink = Pubkey::new_from_array([18; 32]);
                let program =
                    agave_feature_set::replace_spl_token_with_p_token::SPL_TOKEN_PROGRAM_ID;
                let buffer =
                    agave_feature_set::replace_spl_token_with_p_token::PTOKEN_PROGRAM_BUFFER;
                let programdata = get_program_data_address(&program);
                let rent = Rent::default();
                let mut old_program = AccountSharedData::new(
                    rent.minimum_balance(ELF.len()).max(1),
                    ELF.len(),
                    &solana_sdk_ids::bpf_loader::id(),
                );
                old_program.set_executable(true);
                old_program.data_as_mut_slice().copy_from_slice(ELF);
                let mut source = AccountSharedData::new(
                    rent.minimum_balance(
                        UpgradeableLoaderState::size_of_buffer_metadata() + ELF.len(),
                    )
                    .max(1),
                    UpgradeableLoaderState::size_of_buffer_metadata() + ELF.len(),
                    &solana_sdk_ids::bpf_loader_upgradeable::id(),
                );
                bincode::serialize_into(
                    source.data_as_mut_slice(),
                    &UpgradeableLoaderState::Buffer {
                        authority_address: None,
                    },
                )
                .unwrap();
                source.data_as_mut_slice()[UpgradeableLoaderState::size_of_buffer_metadata()..]
                    .copy_from_slice(ELF);
                let pending = AccountSharedData::new(
                    1_000_000,
                    solana_feature_gate_interface::state::Feature::size_of(),
                    &solana_sdk_ids::feature::id(),
                );
                driver.prepare_slot(2, 1).unwrap();
                driver
                    .apply_writes(
                        2,
                        vec![
                            (
                                payer.pubkey(),
                                AccountSharedData::new(
                                    500_000_000,
                                    0,
                                    &solana_sdk_ids::system_program::id(),
                                ),
                            ),
                            (program, old_program.clone()),
                            (buffer, source.clone()),
                            (
                                agave_feature_set::replace_spl_token_with_p_token::id(),
                                pending.clone(),
                            ),
                            (if parent_disabled { reenable } else { disable }, pending),
                        ],
                        None,
                    )
                    .unwrap();
                let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
                native.set_executable(true);
                driver
                    .apply_writes(
                        2,
                        vec![
                            (solana_sdk_ids::system_program::id(), native.clone()),
                            (solana_sdk_ids::bpf_loader_upgradeable::id(), native),
                        ],
                        None,
                    )
                    .unwrap();
                let hash = driver
                    .finalize_slot(2, 1, Hash::new_unique(), &pool)
                    .unwrap();
                driver.promote_scratch(2).unwrap();
                driver.set_slot(2);
                driver.note_canonical_block(driver.completed_metadata(), hash);
                let inherited = driver
                    .processor
                    .read()
                    .unwrap()
                    .program_runtime_environment
                    .clone();
                let predicted = prediction_disabled.map(|disabled| {
                    let mut features = FeatureSet::default();
                    features.activate(&v3, 0);
                    if disabled {
                        features.activate(&disable, 0);
                    }
                    // A real extra predicted syscall makes prediction identity
                    // distinct from both current and the actual activation set.
                    features.activate(&agave_feature_set::enable_get_epoch_stake_syscall::id(), 0);
                    build_runtime(&features.runtime_features()).0
                });
                {
                    let proc = driver.processor.read().unwrap();
                    let mut preparation = proc.epoch_boundary_preparation.write().unwrap();
                    preparation.upcoming_epoch = prediction_epoch;
                    preparation.upcoming_environment = predicted.clone();
                }
                let anchor = driver.retained_canonical_parent().unwrap().unwrap();
                let selected = if prediction_epoch == 1 {
                    predicted.as_ref().unwrap_or(&inherited)
                } else {
                    &inherited
                };
                let succeeds = if prediction_epoch == 1 {
                    !prediction_disabled.unwrap_or(parent_disabled)
                } else {
                    !parent_disabled
                };
                // Each execution starts from the exact same frozen parent. The
                // second sibling reproduces the former early-install bug only.
                for early_install in [false, true] {
                    let metadata = CompletedSlotVersion {
                        slot: 32,
                        parent_slot: 2,
                        parent_block_id: anchor.metadata.block_id,
                        block_id: Hash::new_unique(),
                        version_tag: Hash::new_unique(),
                    };
                    let execution = driver
                        .with_retained_parent(&anchor, metadata, || -> Result<(), OverlayError> {
                            let initial_cap = driver.capitalization();
                            let actual = build_runtime(&driver.epoch_ctx().svm_feature_set).0;
                            {
                                let mut proc = driver.processor.write().unwrap();
                                assert_eq!(proc.program_runtime_environment, inherited);
                                assert_eq!(
                                    proc.program_runtime_environment_for_epoch(1),
                                    *selected
                                );
                                if early_install {
                                    proc.set_program_runtime_environment(actual.clone());
                                    // Old code also ignored the prediction entirely.
                                    let mut preparation =
                                        proc.epoch_boundary_preparation.write().unwrap();
                                    preparation.upcoming_environment = None;
                                }
                            }
                            driver.prepare_slot(32, 2)?;
                            let expected_success = if early_install {
                                parent_disabled
                            } else {
                                succeeds
                            };
                            let read =
                                |key| driver.active_view(&key, 32).unwrap().map(|a| a.account);
                            {
                                let bh = lock_recover(&driver.branch.bankhash);
                                let delta = |key: &Pubkey, account: &AccountSharedData| {
                                    i128::from(account.lamports())
                                        - i128::from(
                                            bh.slot_initial[key]
                                                .as_ref()
                                                .map_or(0, ReadableAccount::lamports),
                                        )
                                };
                                let total: i128 = bh
                                    .slot_final
                                    .iter()
                                    .map(|(key, account)| delta(key, account))
                                    .sum();
                                assert_eq!(
                                    i128::from(driver.capitalization()) - i128::from(initial_cap),
                                    total
                                );
                                let migration_delta: i128 = bh
                                    .slot_final
                                    .iter()
                                    .filter(|(key, _)| [program, programdata, buffer].contains(key))
                                    .map(|(key, account)| delta(key, account))
                                    .sum();
                                let expected_delta = if expected_success {
                                    i128::from(
                                        rent.minimum_balance(
                                            UpgradeableLoaderState::size_of_program(),
                                        )
                                        .max(1),
                                    ) + i128::from(
                                        rent.minimum_balance(
                                            UpgradeableLoaderState::size_of_programdata_metadata()
                                                + ELF.len(),
                                        )
                                        .max(1),
                                    ) - i128::from(old_program.lamports())
                                        - i128::from(source.lamports())
                                } else {
                                    0
                                };
                                assert_eq!(migration_delta, expected_delta);
                                assert_eq!(
                                    migration_delta,
                                    if expected_success { -13_780_800 } else { 0 }
                                );
                            }
                            if expected_success {
                                let p = read(program).unwrap();
                                let pd = read(programdata).unwrap();
                                assert_eq!(
                                    p.owner(),
                                    &solana_sdk_ids::bpf_loader_upgradeable::id()
                                );
                                assert!(p.executable());
                                assert_eq!(
                                    p.data(),
                                    bincode::serialize(&UpgradeableLoaderState::Program {
                                        programdata_address: programdata
                                    })
                                    .unwrap()
                                );
                                assert_eq!(
                                    p.lamports(),
                                    rent.minimum_balance(p.data().len()).max(1)
                                );
                                assert_eq!(
                                    &pd.data()
                                        [UpgradeableLoaderState::size_of_programdata_metadata()..],
                                    ELF
                                );
                                assert_eq!(
                                    bincode::deserialize::<UpgradeableLoaderState>(pd.data())
                                        .unwrap(),
                                    UpgradeableLoaderState::ProgramData {
                                        slot: 32,
                                        upgrade_authority_address: None
                                    }
                                );
                                assert_eq!(
                                    pd.lamports(),
                                    rent.minimum_balance(pd.data().len()).max(1)
                                );
                                assert_eq!(
                                    pd.owner(),
                                    &solana_sdk_ids::bpf_loader_upgradeable::id()
                                );
                                assert!(read(buffer).is_none_or(|a| a.lamports() == 0));
                                let proc = driver.processor.read().unwrap();
                                let entries = proc
                                    .global_program_cache
                                    .read()
                                    .unwrap()
                                    .get_flattened_entries();
                                let entry =
                                    &entries.iter().find(|(id, _, _)| *id == program).unwrap().2;
                                assert_eq!(
                                    entry.program.get_environment(),
                                    Some(if early_install { &actual } else { selected })
                                );
                                assert_eq!((entry.deployment_slot, entry.effective_slot), (32, 33));
                                assert_eq!(entry.account_size, p.data().len() + pd.data().len());
                            } else {
                                assert_eq!(read(program), Some(old_program.clone()));
                                assert_eq!(read(buffer), Some(source.clone()));
                                assert_eq!(read(programdata), None);
                                assert!(
                                    !driver
                                        .processor
                                        .read()
                                        .unwrap()
                                        .global_program_cache
                                        .read()
                                        .unwrap()
                                        .get_flattened_entries()
                                        .iter()
                                        .any(|(id, _, _)| *id == program)
                                );
                            }
                            assert_eq!(
                                *driver.processor.read().unwrap().program_runtime_environment,
                                *actual
                            );
                            driver.finalize_slot(32, 2, Hash::new_unique(), &pool)?;
                            Ok(())
                        })
                        .unwrap()
                        .unwrap();
                    if !early_install && parent_disabled && succeeds {
                        let boundary = execution.bank.unwrap();
                        let blockhash = *boundary.state.recent_blockhashes.front().unwrap();
                        let tx = Transaction::new_signed_with_payer(
                            &[
                                solana_instruction::Instruction::new_with_bytes(
                                    program,
                                    &[],
                                    vec![],
                                ),
                                solana_system_interface::instruction::transfer(
                                    &payer.pubkey(),
                                    &sink,
                                    1_000_000,
                                ),
                            ],
                            Some(&payer.pubkey()),
                            &[&payer],
                            blockhash,
                        );
                        let entry = solana_entry::entry::Entry::new(&blockhash, 1, vec![tx]);
                        let tick = solana_entry::entry::Entry::new(&entry.hash, 1, vec![]);
                        let metadata = CompletedSlotVersion {
                            slot: 33,
                            parent_slot: 32,
                            parent_block_id: boundary.metadata.block_id,
                            block_id: Hash::new_unique(),
                            version_tag: Hash::new_unique(),
                        };
                        driver
                            .with_retained_parent(&boundary, metadata, || {
                                crate::feed::replay_slot(
                                    33,
                                    32,
                                    vec![entry, tick],
                                    &driver,
                                    &pool,
                                    &pool,
                                    1,
                                    0,
                                )?;
                                assert_eq!(
                                    driver
                                        .active_view(&sink, 33)
                                        .unwrap()
                                        .unwrap()
                                        .account
                                        .lamports(),
                                    1_000_000
                                );
                                Ok::<_, crate::feed::ReplayFeedError>(())
                            })
                            .unwrap()
                            .unwrap();
                    }
                    assert_eq!(
                        driver.processor.read().unwrap().program_runtime_environment,
                        inherited
                    );
                    assert_eq!(
                        anchor.state.upcoming_environment,
                        (prediction_epoch, predicted.clone())
                    );
                    {
                        let proc = driver.processor.read().unwrap();
                        let preparation = proc.epoch_boundary_preparation.read().unwrap();
                        assert_eq!(preparation.upcoming_epoch, prediction_epoch);
                        assert_eq!(preparation.upcoming_environment, predicted);
                    }
                    assert_eq!(
                        driver.store.get(&program).unwrap().unwrap().account,
                        old_program
                    );
                    assert_eq!(driver.store.get(&buffer).unwrap().unwrap().account, source);
                }
                if !parent_disabled && prediction_disabled.is_none() {
                    // Invalid migration is warn-and-continue above. A valid ELF
                    // followed by a store staging refusal must instead unwind,
                    // with the retained scope restoring all branch mutations.
                    let limit = driver.store.retained_limit();
                    let initial_cap = driver.capitalization();
                    let metadata = CompletedSlotVersion {
                        slot: 3,
                        parent_slot: 2,
                        parent_block_id: anchor.metadata.block_id,
                        block_id: Hash::new_unique(),
                        version_tag: Hash::new_unique(),
                    };
                    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        driver.with_retained_parent(
                            &anchor,
                            metadata,
                            || -> Result<(), OverlayError> {
                                driver.prepare_slot(3, 2)?;
                                driver.store.set_retained_limit(0);
                                let _ = driver.upgrade_loader_v2_program_with_loader_v3_program(
                                    3, &program, &buffer, false,
                                );
                                panic!(
                                    "migration unexpectedly returned instead of fatal staging error"
                                );
                            },
                        )
                    }))
                    .err()
                    .expect("store staging refusal must unwind");
                    driver.store.set_retained_limit(limit);
                    let message = failure
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| failure.downcast_ref::<&str>().copied())
                        .unwrap();
                    assert!(
                        message.contains("fatal store error staging loader-v2"),
                        "{message}"
                    );
                    assert_eq!(driver.capitalization(), initial_cap);
                    assert!(driver.active_scratch().is_none());
                    assert_eq!(
                        driver.processor.read().unwrap().program_runtime_environment,
                        inherited
                    );
                    assert_eq!(
                        driver.store.get(&program).unwrap().unwrap().account,
                        old_program
                    );
                    assert_eq!(driver.store.get(&buffer).unwrap().unwrap().account, source);
                }
                drop(anchor);
                drop(driver);
                drop(cache);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }
}
