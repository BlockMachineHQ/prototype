#[test]
fn rediscovered_payload_outlives_source_bank_until_private_teardown() {
    use crate::overlay::RetainedOwner::{ProgramCache, ProgramCacheMetadata};
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_message::{SimpleAddressLoader, v0};
    use solana_signer::Signer;
    use solana_transaction::Transaction;
    use solana_transaction::sanitized::MessageHash;

    let (mut driver, stakes, worker, dir) = stake_cache_test_driver();
    // This fixture isolates discovery lease accounting; ranking-history lifetime
    // is covered by the production pressure and compiled_reuse history tests.
    driver.disable_cache_ranking_history.store(true, Ordering::Relaxed);
    driver.hashes_per_tick_enabled = false;
    let payer = Keypair::new();
    let key = Pubkey::new_unique();
    let loader = solana_sdk_ids::bpf_loader::id();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(2)
        .build()
        .unwrap();
    let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    native.set_executable(true);
    driver.prepare_slot(2, 1).unwrap();
    driver
        .apply_writes(
            2,
            vec![
                (
                    payer.pubkey(),
                    AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id()),
                ),
                (loader, native),
                (
                    key,
                    AccountSharedData::from(solana_account::Account {
                        lamports: 10_000_000,
                        data: include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so")
                            .to_vec(),
                        owner: loader,
                        executable: true,
                        rent_epoch: 0,
                    }),
                ),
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
    let anchor = driver.pin_current_bank().unwrap();
    // Conflicting completion-parent hints must not contaminate a retained
    // processor, including native program loading and rediscovery below.
    {
        let mut graph = driver.fork_graph.write().unwrap();
        graph.insert_edge(3, 2);
        graph.insert_edge(3, 1);
        assert_eq!(graph.relationship(2, 3), BlockRelation::Unknown);
    }
    let checkpoint = driver.shutdown_checkpoint(2);
    let budget = driver.store.retention_budget();
    let payload_before = budget.owner_bytes(ProgramCache);
    let metadata_before = budget.owner_bytes(ProgramCacheMetadata);
    let inputs = |parent: &FrozenBank, slot| {
        let hash = *parent.state.recent_blockhashes.front().unwrap();
        let tx = Transaction::new_signed_with_payer(
            &[solana_instruction::Instruction::new_with_bytes(
                key,
                &[],
                vec![],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            hash,
        );
        let entry = Entry::new(&hash, 1, vec![tx]);
        let tick = Entry::new(&entry.hash, 1, vec![]);
        (
            CompletedSlotVersion {
                slot,
                parent_slot: parent.id.slot,
                parent_block_id: parent.id.block_id,
                block_id: Hash::new_unique(),
                version_tag: Hash::new_unique(),
            },
            vec![entry, tick],
        )
    };
    for import in ["discovery", "parent", "parent_disabled", "parent_no_discovery", "parent_missing_receipt"] {
    for case in [
        "freeze",
        "freeze_refused",
        "abort",
        "overcost",
        "panic",
        "zero_lamports",
    ] {
        driver.compiled_discovery.as_ref().unwrap().prune();
        driver.disable_compiled_discovery.store(import == "parent_missing_receipt", Ordering::Relaxed);
        let (metadata, entries) = inputs(&anchor, 3);
        let mut source = driver
            .with_retained_parent(&anchor, metadata, || {
                let result = crate::feed::replay_slot(3, 2, entries, &driver, &pool, &pool, 2, 0);
                assert_eq!(
                    driver
                        .active_fork_graph
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .read()
                        .unwrap()
                        .relationship(2, 3),
                    BlockRelation::Ancestor
                );
                result
            })
            .unwrap()
            .unwrap()
            .bank;
        let bank = source.as_ref().unwrap();
        let wrapper = bank
            .state
            .program_cache
            .as_ref()
            .unwrap()
            .entries
            .iter()
            .find(|(id, _)| *id == key)
            .unwrap()
            .1
            .upgrade().unwrap();
        let weak = Arc::downgrade(&wrapper);
        let native_weak = SvmArc::downgrade(&wrapper.entry);
        let bytes = wrapper._charge.bytes();
        let mut state = bank.state.clone();
        if import == "discovery" || case == "zero_lamports" { state.program_cache = None; }
        if import == "parent_missing_receipt" { assert!(wrapper.receipt.is_none()); }
        let parent = FrozenBank {
            account_identity: bank.account_identity.clone(),
            driver_id: bank.driver_id.clone(),
            id: bank.id,
            parent_slot: bank.parent_slot,
            hash: bank.hash,
            anchor: bank.anchor,
            accounts: bank.accounts.clone(),
            state,
            stakes: bank.stakes.clone(),
            ancestry: bank.ancestry.clone(),
            _charge: bank._charge.clone(),
        };
        drop(wrapper);
        driver.disable_compiled_discovery.store(import == "parent_disabled", Ordering::Relaxed);
        let saved_discovery = if import == "parent_no_discovery" { driver.compiled_discovery.take() } else { None };
        let (metadata, entries) = inputs(&parent, 4);
        let mut pressure = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            driver.with_retained_parent(
                &parent,
                metadata,
                || -> Result<(), crate::feed::ReplayFeedError> {
                    if case == "zero_lamports" {
                        driver.prepare_slot(4, 3).unwrap();
                        let mut dead = parent.accounts.get(&key).unwrap().unwrap().account;
                        dead.set_lamports(0);
                        driver.apply_writes(4, vec![(key, dead)], None).unwrap();
                        // Execute through AccountLoader, not a raw program-loader callback.
                        let tx = &entries[0].transactions[0];
                        let tx = ReplayTransaction::try_create(
                            tx.clone(),
                            MessageHash::Compute,
                            None,
                            SimpleAddressLoader::Enabled(v0::LoadedAddresses::default()),
                            &driver.sanitize_params().reserved_account_keys,
                            false,
                        )
                        .unwrap();
                        let env = driver.slot_exec_env();
                        match driver.execute_entry(&env, 4, &[tx]) {
                            Err(error) => {
                                assert_eq!(error, TransactionError::ProgramAccountNotFound)
                            }
                            Ok(executed) => {
                                assert!(executed.successful_tx_indices.is_empty());
                                assert_eq!(executed.status_updates.len(), 1);
                                assert_eq!(
                                    executed.status_updates[0].3,
                                    Err(TransactionError::ProgramAccountNotFound)
                                );
                            }
                        }
                        assert!(
                            driver
                                .active_compiled_reuse
                                .read()
                                .unwrap()
                                .as_ref()
                                .unwrap()
                                .acquired(&native_weak.upgrade().unwrap())
                                .is_none()
                        );
                        return Err(crate::feed::ReplayFeedError::from(
                            OverlayError::RetentionExceeded {
                                requested: 1,
                                used: 1,
                                limit: 1,
                            },
                        ));
                    }
                    crate::feed::replay_slot(4, 3, entries, &driver, &pool, &pool, 2, 0)?;
                    let current = native_weak.upgrade().unwrap();
                    let acquired = driver
                        .active_compiled_reuse
                        .read()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .acquired(&current)
                        .unwrap();
                    assert!(Arc::ptr_eq(&acquired, &weak.upgrade().unwrap()));
                    drop(acquired);
                    drop(current);
                    drop(source.take());
                    driver.compiled_residency.as_ref().unwrap().retain(|_| false);
                    assert!(
                        weak.upgrade().is_some(),
                        "last old bank is gone, but private processor owns a lease"
                    );
                    assert_eq!(budget.owner_bytes(ProgramCache), payload_before + bytes);
                    match case {
                        "freeze_refused" => {
                            pressure = Some(
                                driver
                                    .reserve_program_cache_bytes(
                                        ProgramCacheMetadata,
                                        ProgramCacheMetadata.cache_quota(budget.limit()).unwrap()
                                            - budget.owner_bytes(ProgramCacheMetadata),
                                    )
                                    .unwrap(),
                            )
                        }
                        "abort" => {
                            return Err(crate::feed::ReplayFeedError::from(
                                OverlayError::RetentionExceeded {
                                    requested: 1,
                                    used: 1,
                                    limit: 1,
                                },
                            ));
                        }
                        "overcost" => driver
                            .branch
                            .actual_cost_exceeded
                            .store(true, Ordering::Relaxed),
                        "panic" => panic!("recovered payload unwind"),
                        _ => {}
                    }
                    assert_eq!(budget.owner_bytes(ProgramCache), payload_before + bytes);
                    Ok(())
                },
            )
        }));
        drop(source.take());
        drop(pressure);
        if case == "freeze" {
            let outcome = result.unwrap().unwrap().unwrap();
            assert!(weak.upgrade().is_some());
            let bank = outcome.bank.unwrap();
            assert!(Arc::ptr_eq(
                &bank
                    .state
                    .program_cache
                    .as_ref()
                    .unwrap()
                    .entries
                    .iter()
                    .find(|(id, _)| *id == key)
                    .unwrap()
                    .1.upgrade().unwrap(),
                &weak.upgrade().unwrap()
            ));
            assert_eq!(budget.owner_bytes(ProgramCache), payload_before + bytes);
            drop(bank);
        } else if case == "panic" {
            assert!(result.is_err());
        } else if case == "abort" || case == "zero_lamports" {
            assert!(result.unwrap().is_err());
        } else {
            let outcome = result.unwrap().unwrap().unwrap();
            if case == "overcost" {
                assert!(outcome.overcost && outcome.bank.is_none());
            } else {
                assert!(outcome.bank.as_ref().unwrap().state.program_cache.is_none());
            }
        }
        assert!(driver.active_compiled_reuse.read().unwrap().is_none());
        driver.compiled_residency.as_ref().unwrap().retain(|_| false);
        assert!(weak.upgrade().is_none());
        assert!(native_weak.upgrade().is_none());
        drop(parent);
        if let Some(discovery) = saved_discovery { driver.compiled_discovery = Some(discovery); }
        driver.compiled_discovery.as_ref().unwrap().prune();
        assert_eq!(budget.owner_bytes(ProgramCache), payload_before);
        assert_eq!(budget.owner_bytes(ProgramCacheMetadata), metadata_before);
        assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
        assert_eq!(driver.shutdown_checkpoint(2).lt_hash, checkpoint.lt_hash);
    }
    }
    drop(anchor);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ranked_cache_replacement_reclaims_only_after_last_bank_pin() {
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_transaction::Transaction;
    use crate::overlay::RetainedOwner::ProgramCache;

    let (mut driver, stakes, worker, dir) = stake_cache_test_driver_with_inputs(EpochSchedule::custom(1024, 1024, false), 0, &[]);
    // Historical rank-selection differential: explicitly preserve old ownership.
    driver.legacy_strong_compiled_owners.store(true, Ordering::Relaxed);
    driver.hashes_per_tick_enabled = false;
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    let payer = Keypair::new_from_array([61; 32]);
    let sink = Pubkey::new_from_array([62; 32]);
    let keys = [63, 64].map(|n| Pubkey::new_from_array([n; 32]));
    let loader = solana_sdk_ids::bpf_loader::id();
    let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    native.set_executable(true);
    let mut elf = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").to_vec();
    elf.resize(9 << 20, 0);
    let program = AccountSharedData::from(solana_account::Account {
        lamports: Rent::default().minimum_balance(elf.len()), data: elf,
        owner: loader, executable: true, rent_epoch: 0,
    });
    driver.prepare_slot(2, 1).unwrap();
    driver.apply_writes(2, vec![
        (payer.pubkey(), AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id())),
        (sink, AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id())),
        (loader, native.clone()), (solana_sdk_ids::system_program::id(), native),
        (keys[0], program.clone()), (keys[1], program),
    ], None).unwrap();
    let hash = driver.finalize_slot(2, 1, Hash::new_from_array([65; 32]), &pool).unwrap();
    driver.promote_scratch(2).unwrap();
    driver.set_slot(2);
    driver.note_canonical_block(driver.completed_metadata(), hash);
    let anchor = driver.pin_current_bank().unwrap();
    let budget = driver.store.retention_budget();
    let limit = 160 << 20;
    driver.store.set_retained_limit(limit);
    let quota = ProgramCache.cache_quota(limit).unwrap();
    let checkpoint = driver.shutdown_checkpoint(2);
    let mut results = Vec::new();
    // Sequential arms have independent payload lifetimes, identical anchor and
    // signed inputs. Only the old/new optional selection policy differs.
    for ranked in [false, true] {
        driver.disable_ranked_cache_selection.store(!ranked, Ordering::Relaxed);
        let mut ring = VecDeque::from([anchor.clone()]);
        let mut hashes = Vec::new();
        let mut accounts = Vec::new();
        let mut loads = 0;
        let mut jit = 0;
        let mut old = None;
        let mut old_bytes = 0;
        let mut hot_admitted = None;
        let start = std::time::Instant::now();
        for index in 0..96u64 {
            let parent = ring.back().unwrap();
            let slot = index + 3;
            let blockhash = *parent.state.recent_blockhashes.front().unwrap();
            let mut entries = Vec::new();
            let mut previous = blockhash;
            let mut calls = Vec::new();
            if index % 7 == 0 { calls.push((keys[0], 65)); }
            if index != 0 {
                calls.extend((1..=64).map(|amount| (keys[1], amount)));
            }
            for (key, amount) in calls {
                let tx = Transaction::new_signed_with_payer(&[
                    solana_instruction::Instruction::new_with_bytes(key, &[], vec![]),
                    solana_system_interface::instruction::transfer(&payer.pubkey(), &sink, amount),
                ], Some(&payer.pubkey()), &[&payer], blockhash);
                let entry = Entry::new(&previous, 1, vec![tx]);
                previous = entry.hash;
                entries.push(entry);
            }
            entries.push(Entry::new(&previous, 1, vec![]));
            let metadata = CompletedSlotVersion {
                slot, parent_slot: parent.id.slot, parent_block_id: parent.id.block_id,
                block_id: Hash::new_from_array([slot as u8; 32]),
                version_tag: Hash::new_from_array([slot as u8; 32]),
            };
            let result = driver.with_retained_parent(parent, metadata, || {
                let before = keys.map(|key| driver.processor.read().unwrap().global_program_cache.read().unwrap()
                    .get_slot_versions_for_tests(&key).last().cloned());
                crate::feed::replay_slot(slot, metadata.parent_slot, entries, &driver, &pool, &pool, 2, 0)?;
                let processor = driver.processor.read().unwrap();
                let cache = processor.global_program_cache.read().unwrap();
                let active = driver.active_compiled_reuse.read().unwrap();
                for (i, key) in keys.iter().enumerate() {
                    if let Some(entry) = cache.get_slot_versions_for_tests(key).last() {
                        if before[i].as_ref().is_none_or(|p| !SvmArc::ptr_eq(p, entry))
                            && active.as_ref().is_none_or(|a| a.acquired(entry).is_none()) {
                            loads += 1;
                            jit += entry.stats.compilations.load(Ordering::Relaxed);
                        }
                        // Fix only the noisy recovery-cost input, not access or
                        // real native usage counts. Both arms use native scores;
                        // genuine load/JIT counters above remain untouched.
                        entry.stats.compilation_time_ema.store(1, Ordering::Relaxed);
                    }
                }
                Ok::<_, crate::feed::ReplayFeedError>(())
            }).unwrap().unwrap_or_else(|| panic!("ranked={ranked} index={index} retained={} limit={limit}", budget.used()));
            let bank = result.bank.unwrap();
            let compiled = |key| bank.state.program_cache.as_ref().and_then(|c|
                c.entries.iter().find(|(k, _)| *k == key).and_then(|(_, p)| p.upgrade()));
            if index == 0 {
                let p = compiled(keys[0]).unwrap();
                old = Some(Arc::downgrade(&p));
                old_bytes = p._charge.bytes();
                assert!(old_bytes <= quota && 2 * old_bytes > quota);
            }
            if ranked && index > 0 && index < 32 {
                assert!(compiled(keys[0]).is_none(), "lower rank must stop propagating");
                assert!(old.as_ref().unwrap().upgrade().is_some(), "ancestor still owns payload");
                assert_eq!(budget.owner_bytes(ProgramCache), old_bytes, "no refund on deselection");
            }
            if compiled(keys[1]).is_some() { hot_admitted.get_or_insert(index); }
            hashes.push(bank.hash);
            accounts.push([payer.pubkey(), sink].map(|key| bank.accounts.get(&key).unwrap().unwrap().account));
            ring.push_back(bank.frozen_bank());
            if ring.len() > 32 { ring.pop_front(); }
            assert!(budget.owner_bytes(ProgramCache) <= quota);
        }
        if ranked {
            assert!(hot_admitted.is_some_and(|i| (32..=35).contains(&i)), "{hot_admitted:?}");
            assert!(old.unwrap().upgrade().is_none(), "actual original owner released");
        } else {
            assert!(hot_admitted.is_none(), "old policy remains first-fill locked");
        }
        println!("RANK_REPLACEMENT ranked={ranked} arch={} banks=96 ring=32 quota={quota} loads={loads} jit={jit} elapsed_ns={} hot_admitted={hot_admitted:?}", std::env::consts::ARCH, start.elapsed().as_nanos());
        results.push((hashes, accounts, loads, jit));
        drop(ring);
        assert_eq!(budget.owner_bytes(ProgramCache), 0, "all arm payload owners released");
        driver.compiled_discovery.as_ref().unwrap().prune();
    }
    assert_eq!(results[0].0, results[1].0);
    assert_eq!(results[0].1, results[1].1);
    assert!(results[1].2 * 4 < results[0].2 * 3, "actual cold loads must fall: {} -> {}", results[0].2, results[1].2);
    #[cfg(target_arch = "x86_64")]
    assert!(results[1].3 > 0 && results[1].3 < results[0].3, "actual native JIT compilations must fall");
    assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
    drop(anchor);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// Same-input differential of the production optional history switch. Only the
// noisy native recovery-cost EMA is fixed; no test code merges usage statistics.
#[test]
#[ignore = "128-bank real-SVM pressure experiment; run explicitly with --ignored --nocapture"]
fn program_cache_score_history_starves_recurring_newcomer() {
    program_cache_ranking_experiment(None);
}

#[test]
#[ignore = "real-SVM byte-ranking comparison; run explicitly with --ignored --nocapture"]
fn program_cache_byte_ranking_experiment() {
    program_cache_ranking_experiment(Some(false));
    program_cache_ranking_experiment(Some(true));
}

// Some(expensive) compares current history-enabled policy with byte ranking.
// Padding changes real payload size, not executed code complexity; recovery
// costs below are controlled inputs, never claimed as measured compile times.
fn program_cache_ranking_experiment(byte_experiment: Option<bool>) {
    use crate::overlay::RetainedOwner::{ProgramCache, ProgramCacheMetadata};
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_transaction::Transaction;

    const BANKS: u64 = 128;
    const WARMUP: u64 = 8;
    const RING: usize = 32;
    let schedule = EpochSchedule::custom(1024, 1024, false);
    let (fixture, stakes, worker, dir) = stake_cache_test_driver_with_inputs(schedule.clone(), 0, &[]);
    // Reuse only durable sysvars/store/stakes, replacing the helper's random
    // manifest, catalogue and status identities (same approach as repeat_workload).
    let store = fixture.store.clone();
    drop(fixture);
    let fixed_hash = |byte| Hash::new_from_array([byte; 32]);
    let vote = Pubkey::new_from_array([76; 32]);
    let catalog = EpochStakeCatalog::new(schedule.clone());
    for epoch in 0..=1 {
        catalog.publish(EpochStakeContext::new(epoch, vec![bm_shred::EpochStakeRecord {
            vote_pubkey: vote, stake: 1, authorized_voter: vote,
        }]).unwrap()).unwrap();
    }
    let root_hash = bankhash::bank_hash(&fixed_hash(77), 0, &fixed_hash(78),
        &AccountsLtHash::from_seed([0; 1024]), &HardForks::default(), 1, 0);
    let mut driver = TestDriver(ReplayDriver::new(
        store,
        Clock { slot: 1, leader_schedule_epoch: 1, ..Clock::default() },
        schedule, catalog, Some(stakes.clone()),
        DriverSeed::Manifest(Box::new(BankHashSeed {
            fee_governor: Default::default(), snapshot_slot: 1,
            accounts_lt_hash: [0; 1024], bank_hash: root_hash,
            parent_hash: fixed_hash(77), parent_slot: 0, signature_count: 0,
            last_blockhash: fixed_hash(78), ns_per_slot: 400_000_000,
            ticks_per_slot: 1, hashes_per_tick: Some(1),
            epoch_stakes: HashMap::from([(vote, (1, ()))]),
            leaders: Arc::new(HashMap::new()), capitalization: 0, block_height: 0,
            inflation: solana_inflation::Inflation::default(), slots_per_year: 1.0,
            recent_blockhashes: vec![fixed_hash(78)], hard_forks: vec![],
        })),
    ));
    // Historical ranking-only control. Residency differential is separate.
    driver.legacy_strong_compiled_owners.store(true, Ordering::Relaxed);
    driver.initialize_stakes_cache_from_durable_delta(
        Vec::<(Pubkey, AccountSharedData)>::new(), Vec::<Pubkey>::new(), None,
    ).unwrap();
    let mut history = SlotHistory::default();
    history.add(1);
    let roots: Vec<_> = (0..=1u64).map(|slot| (slot, true,
        BTreeMap::<Hash, (usize, Vec<([u8; 20], Result<(), ()>)>)>::new(),
    )).collect();
    let status = BranchStatusCache::from_snapshot(
        StatusBankId { slot: 1, block_id: fixed_hash(79) }, root_hash,
        &bincode::serialize(&roots).unwrap(), &history,
    ).unwrap();
    driver.initialize_status_cache(status, Some(0), vec![0]).unwrap();
    driver.hashes_per_tick_enabled = false;
    assert!(!driver.disable_ranked_cache_selection.load(Ordering::Relaxed));
    assert!(!driver.disable_compiled_discovery.load(Ordering::Relaxed));
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    let payer = Keypair::new_from_array([71; 32]);
    let sink = Pubkey::new_from_array([72; 32]);
    let keys = [73, 74].map(|n| Pubkey::new_from_array([n; 32]));
    let loader = solana_sdk_ids::bpf_loader::id();
    let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    native.set_executable(true);
    let mut writes = vec![
        (payer.pubkey(), AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id())),
        (sink, AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id())),
        (loader, native.clone()), (solana_sdk_ids::system_program::id(), native),
    ];
    // Valid no-op ELF with unequal trailing padding: real Executable::mem_size
    // and account-image pressure, NOT heterogeneous executed code/JIT complexity.
    let payload_sizes = if byte_experiment.is_some() { [9 << 20, 2 << 20] } else { [10 << 20, 8 << 20] };
    for (key, size) in keys.into_iter().zip(payload_sizes) {
        let mut elf = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").to_vec();
        elf.resize(size, 0);
        writes.push((key, AccountSharedData::from(solana_account::Account {
            lamports: Rent::default().minimum_balance(size), data: elf,
            owner: loader, executable: true, rent_epoch: 0,
        })));
    }
    driver.begin_bank(CompletedSlotVersion {
        slot: 2, parent_slot: 1, parent_block_id: fixed_hash(79),
        block_id: fixed_hash(80), version_tag: fixed_hash(81),
    }).unwrap();
    driver.prepare_slot(2, 1).unwrap();
    driver.apply_writes(2, writes, None).unwrap();
    let hash = driver.finalize_slot(2, 1, Hash::new_from_array([75; 32]), &pool).unwrap();
    driver.promote_scratch(2).unwrap();
    driver.set_slot(2);
    driver.note_canonical_block(driver.completed_metadata(), hash);
    let anchor = driver.pin_current_bank().unwrap();
    let checkpoint = driver.shutdown_checkpoint(2);
    let budget = driver.store.retention_budget();
    // Scale pressure to valid <=10 MiB program accounts. Both policy arms use
    // the identical quota formula and limit; production remains 896 MiB.
    driver.store.set_retained_limit(if byte_experiment.is_some() { 96 << 20 } else { 160 << 20 });
    let quota = ProgramCache.cache_quota(budget.limit()).unwrap();
    let metadata_before = budget.owner_bytes(ProgramCacheMetadata);
    let mut results = Vec::new();
    for treatment in [false, true] {
        let carry_history = byte_experiment.is_some() || treatment;
        driver.experimental_byte_cache_ranking.store(byte_experiment.is_some() && treatment, Ordering::Relaxed);
        driver.disable_cache_ranking_history.store(!carry_history, Ordering::Relaxed);
        let mut ring = VecDeque::from([anchor.clone()]);
        let mut loads = [0u64; 2];
        let mut jit = [0u64; 2];
        let mut total_uses = [0u64; 2];
        let mut sizes = [0u64; 2];
        let mut previous_native = [None, None];
        let mut incumbent = None;
        let mut first_deselected = None;
        let mut original_released = None;
        let mut first_admitted = None;
        let mut trace = Vec::new();
        let mut hashes = Vec::new();
        let mut accounts = Vec::new();
        let mut transferred = 0u64;
        for index in 0..BANKS {
            let parent = ring.back().unwrap();
            let slot = index + 3;
            // Warm incumbent through actual execution: 64 uses before B exists.
            // Thereafter A gets 1 tx/4 banks, B gets 4 tx EVERY bank (16x rate).
            let work = if index < WARMUP { [8, 0] } else { [u64::from(index % 4 == 0), 4] };
            let blockhash = *parent.state.recent_blockhashes.front().unwrap();
            let mut previous = blockhash;
            let mut entries = Vec::new();
            for (i, count) in work.into_iter().enumerate() {
                for call in 0..count {
                    let amount = 1 + call + 16 * i as u64;
                    transferred += amount;
                    let tx = Transaction::new_signed_with_payer(&[
                        solana_instruction::Instruction::new_with_bytes(keys[i], &[], vec![]),
                        solana_system_interface::instruction::transfer(&payer.pubkey(), &sink, amount),
                    ], Some(&payer.pubkey()), &[&payer], blockhash);
                    let entry = Entry::new(&previous, 1, vec![tx]);
                    previous = entry.hash;
                    entries.push(entry);
                }
            }
            entries.push(Entry::new(&previous, 1, vec![]));
            let metadata = CompletedSlotVersion {
                slot, parent_slot: parent.id.slot, parent_block_id: parent.id.block_id,
                block_id: Hash::new_from_array([slot as u8; 32]),
                version_tag: Hash::new_from_array([slot as u8; 32]),
            };
            let collector = bm_metrics::Collector::default();
            let result = ::metrics::with_local_recorder(&collector, || driver.with_retained_parent(parent, metadata, || {
                let before = keys.map(|key| driver.processor.read().unwrap().global_program_cache.read().unwrap()
                    .get_slot_versions_for_tests(&key).last().map(|entry|
                        (entry.clone(), entry.stats.uses.load(Ordering::Relaxed))));
                crate::feed::replay_slot(slot, metadata.parent_slot, entries, &driver, &pool, &pool, 2, 0)?;
                let processor = driver.processor.read().unwrap();
                let cache = processor.global_program_cache.read().unwrap();
                let active = driver.active_compiled_reuse.read().unwrap();
                let mut scores = [None; 2];
                for (i, key) in keys.iter().enumerate() {
                    let Some(entry) = cache.get_slot_versions_for_tests(key).last() else { continue };
                    let same = before[i].as_ref().is_some_and(|(old, _)| SvmArc::ptr_eq(old, entry));
                    let rediscovered = active.as_ref().is_some_and(|a| a.acquired(entry).is_some());
                    let cold = !same && !rediscovered;
                    let observed = entry.stats.uses.load(Ordering::Relaxed);
                    if cold {
                        loads[i] += 1;
                        jit[i] += entry.stats.compilations.load(Ordering::Relaxed);
                        assert_eq!(observed, work[i], "cold load starts fresh native usage");
                        if let Some(weak) = &previous_native[i] {
                            assert!(solana_svm_type_overrides::sync::Weak::upgrade(weak).is_none(),
                                "previous cold executable really died, not an index miss");
                        }
                    } else if same {
                        assert_eq!(observed - before[i].as_ref().unwrap().1, work[i]);
                    } else {
                        assert_eq!(observed, total_uses[i] + work[i], "rediscovery preserves history without a load");
                    }
                    total_uses[i] += work[i];
                    if !carry_history && i == 0 {
                        assert_eq!(observed, total_uses[i], "retained incumbent accumulates native history");
                    }
                    // Only normalize noisy cost (as in the existing fixture).
                    // Native uses/access/JIT counters in production arm untouched.
                    let cost = if byte_experiment == Some(true) && i == 0 { 1024 } else { 1 };
                    entry.stats.compilation_time_ema.store(cost, Ordering::Relaxed);
                    scores[i] = Some(entry.retention_score());
                    let solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(executable) = &entry.program else { panic!("real loaded ELF") };
                    sizes[i] = (executable.mem_size() + std::mem::size_of_val(entry.as_ref())
                        + std::mem::size_of_val(entry.stats.as_ref())
                        + std::mem::size_of::<RetainedCompiledProgram>() + 6 * std::mem::size_of::<usize>()) as u64;
                    previous_native[i] = Some(SvmArc::downgrade(entry));
                }
                Ok::<_, crate::feed::ReplayFeedError>(scores)
            })).unwrap().unwrap();
            let bank = result.bank.unwrap();
            let selected = keys.map(|key| bank.state.program_cache.as_ref().is_some_and(|cache|
                cache.entries.iter().any(|(id, _)| *id == key)));
            if let Some(cache) = &bank.state.program_cache {
                for (key, wrapper) in &cache.entries {
                    let i = keys.iter().position(|id| id == key).unwrap();
                    assert_eq!(wrapper.upgrade().unwrap()._charge.bytes(), sizes[i]);
                }
            }
            if index == 0 {
                let cache = bank.state.program_cache.as_ref().unwrap();
                let wrapper = cache.entries.iter().find(|(id, _)| *id == keys[0]).unwrap().1.upgrade().unwrap();
                assert_eq!(wrapper._charge.bytes(), sizes[0]);
                incumbent = Some(Arc::downgrade(&wrapper));
            }
            if index >= WARMUP {
                assert!(sizes[0] > sizes[1] && sizes[0] <= quota && sizes[1] <= quota);
                assert!(sizes.iter().sum::<u64>() > quota, "each fits, pair cannot: sizes={sizes:?} quota={quota}");
                if !carry_history {
                    assert!(result.outcome[0] > result.outcome[1], "historical frequency defeats 16x recurring rate");
                    assert_eq!(selected, [true, false]);
                    assert!(collector.render().contains("bm_replay_program_cache_admission_total{outcome=\"ranked_out\"} 1\n"));
                    assert_eq!(budget.owner_bytes(ProgramCache), sizes[0]);
                }
            }
            if !selected[0] { first_deselected.get_or_insert(index); }
            if selected[1] { first_admitted.get_or_insert(index); }
            hashes.push(bank.hash);
            accounts.push([payer.pubkey(), sink].map(|key|
                bank.accounts.get(&key).unwrap().unwrap().account));
            for key in keys {
                assert_eq!(bank.accounts.get(&key).unwrap().unwrap().account,
                    anchor.accounts.get(&key).unwrap().unwrap().account,
                    "entire padded program account remains unchanged");
            }
            assert_eq!(bank.accounts.get(&sink).unwrap().unwrap().account.lamports(), 1_000_000 + transferred);
            ring.push_back(bank.frozen_bank());
            if ring.len() > RING { ring.pop_front(); }
            if incumbent.as_ref().unwrap().upgrade().is_none() { original_released.get_or_insert(index); }
            if first_deselected.is_some() && original_released.is_none() {
                assert_eq!(budget.owner_bytes(ProgramCache), sizes[0], "deselection cannot refund old pins");
                assert!(!selected[1]);
            }
            assert!(budget.owner_bytes(ProgramCache) <= quota);
            assert!(budget.owner_bytes(ProgramCacheMetadata) <= ProgramCacheMetadata.cache_quota(budget.limit()).unwrap());
            trace.push((index, result.outcome, selected, budget.owner_bytes(ProgramCache)));
        }
        if byte_experiment.is_some() {
            if byte_experiment == Some(true) {
                assert_eq!(loads, [1, BANKS - WARMUP], "expensive large program remains worth keeping");
                assert_eq!(first_deselected, None);
                assert_eq!(first_admitted, None);
            } else {
                assert_eq!(loads, if treatment { [21, 38] } else { [15, 62] });
                assert_eq!(first_deselected, Some(if treatment { 10 } else { 11 }));
                assert_eq!(original_released, Some(if treatment { 44 } else { 68 }));
                assert_eq!(first_admitted, Some(if treatment { 45 } else { 69 }));
                let admitted = first_admitted.unwrap();
                assert!(admitted > original_released.unwrap());
                assert!(original_released.unwrap() >= first_deselected.unwrap() + RING as u64 - 1);
            }
        } else if carry_history {
            assert_eq!(loads, [15, 62], "observed history changes actual cold-load count");
            assert_eq!(first_deselected, Some(11));
            assert_eq!(original_released, Some(68));
            assert_eq!(first_admitted, Some(69));
            assert!(first_admitted.unwrap() > original_released.unwrap());
            assert!(original_released.unwrap() >= first_deselected.unwrap() + RING as u64 - 1);
        } else {
            assert_eq!(loads, [1, BANKS - WARMUP]);
            assert_eq!(first_deselected, None);
            assert_eq!(first_admitted, None);
            assert_eq!(original_released, None);
        }
        println!("SCORE_HISTORY byte_experiment={byte_experiment:?} treatment={treatment} carry={carry_history} arch={} banks={BANKS} warmup={WARMUP} ring={RING} quota={quota} sizes={sizes:?} uses={total_uses:?} loads={loads:?} jit={jit:?} deselected={first_deselected:?} released={original_released:?} admitted={first_admitted:?}", std::env::consts::ARCH);
        if byte_experiment.is_some() {
            let cold_payload_bytes: u64 = loads.iter().zip(sizes).map(|(loads, bytes)| loads * bytes).sum();
            let normalized_recovery_units = loads[0] * if byte_experiment == Some(true) { 1024 } else { 1 } + loads[1];
            println!("BYTE_RANKING treatment={treatment} expensive={} cold_payload_bytes={cold_payload_bytes} normalized_recovery_units={normalized_recovery_units} (controlled_cost_not_measured_time)", byte_experiment == Some(true));
        }
        println!("SCORE_HISTORY_HASH carry={carry_history} anchor={} final={}", anchor.hash, hashes.last().unwrap());
        for row in trace.iter().filter(|(i, _, _, _)| [WARMUP, 31, 39, 40, 63, 71, 72, BANKS - 1].contains(i)) {
            println!("SCORE_HISTORY_TRACE (index,native_scores,selected,bytes) carry={carry_history} {row:?}");
        }
        results.push((hashes, accounts, loads, jit));
        drop(ring);
        assert_eq!(budget.owner_bytes(ProgramCache), 0);
        assert!(previous_native.iter().flatten().all(|weak| weak.upgrade().is_none()));
        driver.compiled_discovery.as_ref().unwrap().prune();
        // Metadata-only history deliberately outlives every code owner. Releasing
        // it here isolates the two arms' lifetimes, without touching production.
        driver.compiled_discovery.as_ref().unwrap().discard_history();
        assert_eq!(budget.owner_bytes(ProgramCacheMetadata), metadata_before);
    }
    assert_eq!(results[0].0, results[1].0, "every bank hash unchanged");
    assert_eq!(results[0].1, results[1].1, "every touched/program account unchanged");
    if byte_experiment == Some(true) {
        assert_eq!(results[1].2, results[0].2);
    } else {
        assert!(results[1].2.iter().sum::<u64>() < results[0].2.iter().sum::<u64>());
    }
    #[cfg(all(not(target_os = "windows"), target_arch = "x86_64"))]
    if byte_experiment != Some(true) {
        assert!(results[1].3.iter().sum::<u64>() > 0 && results[1].3.iter().sum::<u64>() < results[0].3.iter().sum::<u64>());
    }
    assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
    assert_eq!(driver.shutdown_checkpoint(2).lt_hash, checkpoint.lt_hash);
    drop(anchor);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// Same-input retention workload; structural assertions follow the unchanged timers.
// Included in driver::tests; no production visibility or dependency changes.
#[test]
fn program_cache_retention_repeat_workload_baseline() {
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_transaction::Transaction;
    use std::time::{Duration, Instant};

    #[repr(align(8))]
    struct AlignedElf([u8; 2024]);
    static ELF: AlignedElf = AlignedElf(*include_bytes!(
        "../../../bin/bm/tests/fixtures/noop_aligned.so"
    ));
    let elf_sha = solana_sha256_hasher::hash(&ELF.0)
        .to_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        elf_sha,
        "1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802"
    );
    let payer = Keypair::new_from_array([17; 32]);
    let sink = Pubkey::new_from_array([18; 32]);
    let programs = [19, 20, 21].map(|byte| Pubkey::new_from_array([byte; 32]));
    let fixed_hash = |byte| Hash::new_from_array([byte; 32]);
    println!(
        "CACHE_RETENTION_FIXTURE version=1 elf=noop_aligned.so elf_bytes=2024 elf_sha256={elf_sha} arch={} payer={} sink={sink} programs={},{},{} seed_parent={} seed_blockhash={} banks=48 ring=32 warmup=1 samples=5 threads=2",
        std::env::consts::ARCH,
        payer.pubkey(),
        programs[0],
        programs[1],
        programs[2],
        fixed_hash(30),
        fixed_hash(31)
    );

    // Reuse the existing sysvar/store/stakes fixture, but NOT its random manifest,
    // catalogue or status identities. No random value enters the workload driver.
    let schedule = EpochSchedule::custom(1024, 1024, false);
    let (fixture, stakes, worker, dir) =
        stake_cache_test_driver_with_inputs(schedule.clone(), 0, &[]);
    let store = fixture.store.clone();
    drop(fixture);
    let catalog = EpochStakeCatalog::new(schedule.clone());
    let vote = Pubkey::new_from_array([22; 32]);
    for epoch in 0..=1 {
        catalog
            .publish(
                EpochStakeContext::new(
                    epoch,
                    vec![bm_shred::EpochStakeRecord {
                        vote_pubkey: vote,
                        stake: 1,
                        authorized_voter: vote,
                    }],
                )
                .unwrap(),
            )
            .unwrap();
    }
    let root_hash = bankhash::bank_hash(
        &fixed_hash(30),
        0,
        &fixed_hash(31),
        &AccountsLtHash::from_seed([0; 1024]),
        &HardForks::default(),
        1,
        0,
    );
    let mut driver = TestDriver(ReplayDriver::new(
        store,
        Clock {
            slot: 1,
            leader_schedule_epoch: 1,
            ..Clock::default()
        },
        schedule,
        catalog,
        Some(stakes.clone()),
        DriverSeed::Manifest(Box::new(BankHashSeed {
            fee_governor: Default::default(),
            snapshot_slot: 1,
            accounts_lt_hash: [0; 1024],
            bank_hash: root_hash,
            parent_hash: fixed_hash(30),
            parent_slot: 0,
            signature_count: 0,
            last_blockhash: fixed_hash(31),
            ns_per_slot: 400_000_000,
            ticks_per_slot: 1,
            hashes_per_tick: Some(1),
            epoch_stakes: HashMap::from([(vote, (1, ()))]),
            leaders: Arc::new(HashMap::new()),
            capitalization: 0,
            block_height: 0,
            inflation: solana_inflation::Inflation::default(),
            slots_per_year: 1.0,
            recent_blockhashes: vec![fixed_hash(31)],
            hard_forks: vec![],
        })),
    ));
    driver.hashes_per_tick_enabled = false;
    driver
        .initialize_stakes_cache_from_durable_delta(
            Vec::<(Pubkey, AccountSharedData)>::new(),
            Vec::<Pubkey>::new(),
            None,
        )
        .unwrap();
    let mut history = SlotHistory::default();
    history.add(1);
    let roots: Vec<_> = (0..=1u64)
        .map(|slot| {
            (
                slot,
                true,
                BTreeMap::<Hash, (usize, Vec<([u8; 20], Result<(), ()>)>)>::new(),
            )
        })
        .collect();
    let status = BranchStatusCache::from_snapshot(
        StatusBankId {
            slot: 1,
            block_id: fixed_hash(32),
        },
        root_hash,
        &bincode::serialize(&roots).unwrap(),
        &history,
    )
    .unwrap();
    driver
        .initialize_status_cache(status, Some(0), vec![0])
        .unwrap();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(2)
        .build()
        .unwrap();
    let loader = solana_sdk_ids::bpf_loader::id();
    let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    native.set_executable(true);
    let mut writes = vec![
        (
            payer.pubkey(),
            AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id()),
        ),
        (
            sink,
            AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
        ),
        (loader, native.clone()),
        (solana_sdk_ids::system_program::id(), native),
    ];
    for program in programs {
        writes.push((
            program,
            AccountSharedData::from(solana_account::Account {
                lamports: Rent::default().minimum_balance(ELF.0.len()),
                data: ELF.0.to_vec(),
                owner: loader,
                executable: true,
                rent_epoch: 0,
            }),
        ));
    }
    driver
        .begin_bank(CompletedSlotVersion {
            slot: 2,
            parent_slot: 1,
            parent_block_id: fixed_hash(32),
            block_id: fixed_hash(33),
            version_tag: fixed_hash(34),
        })
        .unwrap();
    driver.prepare_slot(2, 1).unwrap();
    driver.apply_writes(2, writes, None).unwrap();
    let hash = driver.finalize_slot(2, 1, fixed_hash(35), &pool).unwrap();
    driver.promote_scratch(2).unwrap();
    driver.set_slot(2);
    driver.note_canonical_block(driver.completed_metadata(), hash);
    let anchor = driver.pin_current_bank().unwrap();
    let checkpoint = driver.shutdown_checkpoint(2);
    println!(
        "CACHE_RETENTION_ANCHOR block_id={} bank_hash={} blockhash={}",
        anchor.id.block_id,
        anchor.hash,
        anchor.state.recent_blockhashes.front().unwrap()
    );

    let compiled = |bank: &FrozenBank, key: Pubkey| {
        bank.state.program_cache.as_ref().and_then(|cache| {
            assert_eq!((cache.bank, cache.bank_hash), (bank.id, bank.hash));
            cache
                .entries
                .iter()
                .find(|(id, _)| *id == key)
                .and_then(|(_, entry)| entry.upgrade())
        })
    };
    // This archived baseline interleaves two arms in one driver's discovery;
    // keep its explicit old-owner model rather than pretending they are isolated
    // production residency pools. The new residency experiment uses serial arms.
    driver.legacy_strong_compiled_owners.store(true, Ordering::Relaxed);
    for pattern in ["alternating", "rotating", "sparse_gap10", "payload_refused"] {
        let mut expected_hashes = None;
        for sample in 0..=5 {
            let mut ring = VecDeque::from([anchor.clone()]);
            let mut control_ring = VecDeque::from([anchor.clone()]);
            driver.compiled_discovery.as_ref().unwrap().prune();
            // Same real-SVM input and unchanged owner quota in both arms. Fill
            // optional payload headroom without consuming metadata runway; this
            // isolates never-admitted cold loads from native extraction misses.
            let budget = driver.store.retention_budget();
            let pressure = (pattern == "payload_refused").then(|| {
                use crate::overlay::RetainedOwner::ProgramCache;
                driver.reserve_program_cache_bytes(
                    ProgramCache,
                    ProgramCache.cache_quota(budget.limit()).unwrap()
                        - budget.owner_bytes(ProgramCache),
                ).unwrap()
            });
            let collectors = [bm_metrics::Collector::default(), bm_metrics::Collector::default()];
            let mut elapsed = [Duration::ZERO; 2];
            let mut misses = [0u64; 2];
            let mut loaded = [0u64; 2];
            let mut shared_payload = 0;
            let mut shared_charge = 0;
            let mut invoked = 0;
            let mut hashes = Vec::new();
            for index in 0..48u8 {
                let parent = ring.back().unwrap();
                let slot = u64::from(index) + 3;
                let key = if pattern == "alternating" {
                    (index % 2 == 0).then_some(programs[0])
                } else if pattern == "sparse_gap10" {
                    (index % 10 == 0).then_some(programs[0])
                } else {
                    Some(programs[usize::from(index) % 3])
                };
                // Signing, entry hashing/cloning and cold-parent construction are
                // outside both timers. Each pair receives identical signed bytes.
                let blockhash = *parent.state.recent_blockhashes.front().unwrap();
                let mut entries = Vec::new();
                let mut previous = blockhash;
                if let Some(key) = key {
                    let tx = Transaction::new_signed_with_payer(
                        &[
                            solana_instruction::Instruction::new_with_bytes(key, &[], vec![]),
                            solana_system_interface::instruction::transfer(
                                &payer.pubkey(),
                                &sink,
                                1,
                            ),
                        ],
                        Some(&payer.pubkey()),
                        &[&payer],
                        blockhash,
                    );
                    entries.push(Entry::new(&previous, 1, vec![tx]));
                    previous = entries[0].hash;
                    invoked += 1;
                }
                entries.push(Entry::new(&previous, 1, vec![]));
                let metadata = CompletedSlotVersion {
                    slot,
                    parent_slot: parent.id.slot,
                    parent_block_id: parent.id.block_id,
                    block_id: solana_sha256_hasher::hashv(&[pattern.as_bytes(), &[index, 0]]),
                    version_tag: solana_sha256_hasher::hashv(&[pattern.as_bytes(), &[index, 1]]),
                };
                let mut state = parent.state.clone();
                state.program_cache = None;
                let cold = FrozenBank {
                    account_identity: parent.account_identity.clone(),
                    driver_id: parent.driver_id.clone(),
                    id: parent.id,
                    parent_slot: parent.parent_slot,
                    hash: parent.hash,
                    anchor: parent.anchor,
                    accounts: parent.accounts.clone(),
                    state,
                    stakes: parent.stakes.clone(),
                    ancestry: parent.ancestry.clone(),
                    _charge: parent._charge.clone(),
                };
                assert_eq!(
                    cold.state.runtime_environment,
                    parent.state.runtime_environment
                );
                let mut paired_entries = [Some(entries.clone()), Some(entries)];
                let mut banks = [None, None];
                // Alternate order to avoid always giving one arm a first-run bias.
                for arm in if (usize::from(index) + sample) % 2 == 0 {
                    [0, 1]
                } else {
                    [1, 0]
                } {
                    let input = paired_entries[arm].take().unwrap();
                    let source = if arm == 0 {
                        &**parent
                    } else if pattern == "sparse_gap10" {
                        control_ring.back().unwrap()
                    } else {
                        &cold
                    };
                    driver
                        .disable_compiled_discovery
                        .store(arm == 1, Ordering::Relaxed);
                    let start = Instant::now();
                    let result = ::metrics::with_local_recorder(&collectors[arm], || driver.with_retained_parent(source, metadata, || {
                        let before = key.and_then(|key| driver.processor.read().unwrap()
                            .global_program_cache.read().unwrap().get_slot_versions_for_tests(&key)
                            .last().cloned());
                        crate::feed::replay_slot(slot, metadata.parent_slot, input, &driver, &pool, &pool, 2, 0)?;
                        let processor = driver.processor.read().unwrap();
                        let cache = processor.global_program_cache.read().unwrap();
                        let new_load = key.is_some_and(|key| {
                            let versions = cache.get_slot_versions_for_tests(&key);
                            let entry = versions.last().expect("invoked ELF in private cache");
                            assert!(matches!(entry.program, solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(_)));
                            before.as_ref().is_none_or(|old| !SvmArc::ptr_eq(old, entry))
                                && driver.active_compiled_reuse.read().unwrap().as_ref()
                                    .is_none_or(|reuse| reuse.acquired(entry).is_none())
                        });
                        Ok::<_, crate::feed::ReplayFeedError>((cache.stats.misses.load(Ordering::Relaxed), u64::from(new_load)))
                    })).unwrap().unwrap();
                    elapsed[arm] += start.elapsed();
                    misses[arm] += result.outcome.0;
                    loaded[arm] += result.outcome.1;
                    banks[arm] = Some(result.bank.unwrap());
                }
                driver
                    .disable_compiled_discovery
                    .store(false, Ordering::Relaxed);
                let warm = banks[0].take().unwrap();
                let cold = banks[1].take().unwrap();
                assert_eq!(warm.hash, cold.hash);
                assert_eq!(warm.state.capitalization, cold.state.capitalization);
                for key in [payer.pubkey(), sink, programs[0], programs[1], programs[2]] {
                    assert_eq!(
                        warm.accounts.get(&key).unwrap().map(|a| a.account),
                        cold.accounts.get(&key).unwrap().map(|a| a.account)
                    );
                }
                assert_eq!(
                    warm.accounts
                        .get(&sink)
                        .unwrap()
                        .unwrap()
                        .account
                        .lamports(),
                    1_000_000 + invoked
                );
                if pattern == "payload_refused" {
                    assert!(warm.state.program_cache.is_none());
                    assert!(cold.state.program_cache.is_none());
                } else if let Some(key) = key {
                    let current = compiled(&warm, key).expect("modest ELF fits retention quota");
                    let control = compiled(&cold, key).unwrap();
                    assert!(!SvmArc::ptr_eq(&current.entry, &control.entry));
                    // Find the last use even across idle banks, not just the parent.
                    if let Some(old) = ring.iter().rev().find_map(|bank| compiled(bank, key))
                        && SvmArc::ptr_eq(&old.entry, &current.entry)
                    {
                        shared_payload += 1;
                        assert!(Arc::ptr_eq(&old, &current));
                        assert!(std::ptr::eq(&old._charge, &current._charge));
                        shared_charge += 1;
                    }
                }
                hashes.push(warm.hash);
                control_ring.push_back(cold.frozen_bank());
                if control_ring.len() > 32 {
                    control_ring.pop_front();
                }
                drop(cold);
                ring.push_back(warm.frozen_bank());
                if ring.len() > 32 {
                    ring.pop_front();
                }
            }
            assert_eq!(loaded[1], invoked);
            let expected_loads = match pattern {
                "rotating" => 3,
                "payload_refused" => invoked,
                _ => 1,
            };
            assert_eq!(loaded[0], expected_loads);
            assert_eq!(
                misses,
                [
                    if pattern == "sparse_gap10" {
                        invoked
                    } else {
                        expected_loads
                    },
                    invoked
                ]
            );
            assert_eq!(shared_payload, invoked - expected_loads);
            assert_eq!(shared_charge, invoked - expected_loads);
            if pattern == "payload_refused" {
                for collector in &collectors {
                    let rendered = collector.render();
                    assert!(rendered.contains("bm_replay_program_cache_admission_total{outcome=\"payload_refused\"} 48\n"), "{rendered}");
                    assert!(rendered.contains("bm_replay_program_cache_admission_total{outcome=\"candidate\"} 48\n"));
                    assert!(!rendered.contains("outcome=\"admitted\""));
                    assert!(!rendered.contains("outcome=\"missing_receipt\""));
                }
            }
            if let Some(expected) = &expected_hashes {
                assert_eq!(&hashes, expected);
            } else {
                expected_hashes = Some(hashes.clone());
            }
            println!(
                "CACHE_RETENTION_SAMPLE pattern={pattern} sample={sample} measured={} banks=48 invocations={invoked} optimized_misses={} cold_misses={} optimized_loaded={} cold_loaded={} shared_payload={shared_payload} shared_charge={shared_charge} optimized_ns={} cold_ns={} final_hash={}",
                sample != 0,
                misses[0],
                misses[1],
                loaded[0],
                loaded[1],
                elapsed[0].as_nanos(),
                elapsed[1].as_nanos(),
                hashes.last().unwrap()
            );
            // Ring eviction, outcome comparisons and final destruction are untimed.
            drop(ring);
            drop(pressure);
        }
    }
    // Separate, untimed metadata-refusal probe after all unchanged samples.
    // Identical signed input executes warm first, then cold under metadata quota.
    {
        use crate::overlay::RetainedOwner::ProgramCacheMetadata;
        let replay = |parent: &FrozenBank, slot| {
            let metadata = CompletedSlotVersion {
                slot,
                parent_slot: parent.id.slot,
                parent_block_id: parent.id.block_id,
                block_id: fixed_hash(slot as u8 + 60),
                version_tag: fixed_hash(slot as u8 + 70),
            };
            let hash = *parent.state.recent_blockhashes.front().unwrap();
            let tx = Transaction::new_signed_with_payer(
                &[solana_instruction::Instruction::new_with_bytes(
                    programs[0],
                    &[],
                    vec![],
                )],
                Some(&payer.pubkey()),
                &[&payer],
                hash,
            );
            let entry = Entry::new(&hash, 1, vec![tx]);
            let tick = Entry::new(&entry.hash, 1, vec![]);
            driver
                .with_retained_parent(parent, metadata, || {
                    crate::feed::replay_slot(
                        slot,
                        parent.id.slot,
                        vec![entry, tick],
                        &driver,
                        &pool,
                        &pool,
                        2,
                        0,
                    )?;
                    Ok::<_, crate::feed::ReplayFeedError>(
                        driver
                            .processor
                            .read()
                            .unwrap()
                            .global_program_cache
                            .read()
                            .unwrap()
                            .stats
                            .misses
                            .load(Ordering::Relaxed),
                    )
                })
                .unwrap()
                .unwrap()
        };
        let seed = replay(&anchor, 3).bank.unwrap();
        let warm = replay(&seed, 4);
        assert_eq!(warm.outcome, 0);
        let budget = driver.store.retention_budget();
        let before = budget.owner_bytes(ProgramCacheMetadata);
        let pressure = driver
            .reserve_program_cache_bytes(
                ProgramCacheMetadata,
                ProgramCacheMetadata.cache_quota(budget.limit()).unwrap() - before,
            )
            .unwrap();
        let cold = replay(&seed, 4);
        assert!(cold.outcome > 0);
        assert_eq!(
            cold.bank.as_ref().unwrap().hash,
            warm.bank.as_ref().unwrap().hash
        );
        assert!(cold.bank.as_ref().unwrap().state.program_cache.is_none());
        drop(cold);
        drop(pressure);
        assert_eq!(budget.owner_bytes(ProgramCacheMetadata), before);
    }
    assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
    assert_eq!(driver.shutdown_checkpoint(2).lt_hash, checkpoint.lt_hash);
    drop(anchor);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn program_cache_retention_score_admission_and_lifetime_accounting() {
    use crate::overlay::RetainedOwner::{ProgramCache, ProgramCacheMetadata};
    use solana_program_runtime::program_cache_entry::ProgramCacheEntry;

    let (driver, stakes, worker, dir) = stake_cache_test_driver();
    driver.legacy_strong_compiled_owners.store(true, Ordering::Relaxed);
    let parent = driver.pin_current_bank().unwrap();
    let budget = driver.store.retention_budget();
    let payload_before = budget.owner_bytes(ProgramCache);
    let metadata_before = budget.owner_bytes(ProgramCacheMetadata);
    let environment = driver
        .processor
        .read()
        .unwrap()
        .program_runtime_environment
        .clone();
    #[repr(align(8))]
    struct AlignedElf([u8; 2024]);
    static ELF: AlignedElf = AlignedElf(*include_bytes!(
        "../../../bin/bm/tests/fixtures/noop_aligned.so"
    ));
    let keys = [1, 2, 3].map(|byte| Pubkey::new_from_array([byte; 32]));
    let programs = keys.map(|_| {
        let entry = ProgramCacheEntry::new(
            &solana_sdk_ids::bpf_loader::id(),
            environment.clone(),
            0,
            0,
            &ELF.0,
            ELF.0.len(),
            &mut Default::default(),
        )
        .unwrap();
        entry.latest_access_slot.store(10, Ordering::Relaxed);
        // Fixed native statistics also exercise cost ranking on ARM without JIT.
        entry.stats.compilation_time_ema.store(1, Ordering::Relaxed);
        entry.stats.uses.store(1, Ordering::Relaxed);
        SvmArc::new(entry)
    });
    programs[2]
        .stats
        .compilation_time_ema
        .store(1 << 20, Ordering::Relaxed);
    assert!(programs[2].retention_score() > programs[0].retention_score());
    assert_eq!(programs[0].retention_score(), programs[1].retention_score());
    {
        let processor = driver.processor.read().unwrap();
        let mut cache = processor.global_program_cache.write().unwrap();
        // Deliberately oppose both score order and the tie-break order.
        for index in [1, 2, 0] {
            cache.assign_program(&environment, keys[index], 10, programs[index].clone());
        }
    }
    let bank = |slot| StatusBankId {
        slot,
        block_id: Hash::new_from_array([40; 32]),
    };
    let last_metrics = std::cell::RefCell::new(String::new());
    let retain = |parent: &FrozenBank, slot| {
        let collector = bm_metrics::Collector::default();
        let result = ::metrics::with_local_recorder(&collector, || {
            driver.retain_program_cache(parent, bank(slot), Hash::new_from_array([41; 32])).unwrap()
        });
        *last_metrics.borrow_mut() = collector.render();
        result
    };
    let all = retain(&parent, 10).unwrap();
    assert_eq!(
        all.entries.iter().map(|(key, _)| *key).collect::<Vec<_>>(),
        keys
    );
    let bytes = all.entries[0].1.upgrade().unwrap()._charge.bytes();
    assert!(last_metrics.borrow().contains("bm_replay_program_cache_admission_total{outcome=\"admitted\"} 3\n"));
    assert!(last_metrics.borrow().contains(&format!("bm_replay_program_cache_admission_bytes_total{{outcome=\"admitted\"}} {}\n", 3 * bytes)));
    assert!(
        all.entries
            .iter()
            .all(|(_, entry)| entry.upgrade().unwrap()._charge.bytes() == bytes)
    );
    assert_eq!(budget.owner_bytes(ProgramCache), payload_before + 3 * bytes);
    assert_eq!(
        budget.owner_bytes(ProgramCacheMetadata),
        metadata_before + all._charge.bytes(),
        "temporary selection charge must already be released"
    );
    drop(all);
    assert_eq!(budget.owner_bytes(ProgramCache), payload_before);
    assert_eq!(budget.owner_bytes(ProgramCacheMetadata), metadata_before);

    let quota = ProgramCache.cache_quota(budget.limit()).unwrap();
    for capacity in [1, 2] {
        let pressure = driver
            .reserve_program_cache_bytes(ProgramCache, quota - payload_before - capacity * bytes)
            .unwrap();
        let selected = retain(&parent, 10).unwrap();
        assert!(last_metrics.borrow().contains(&format!("bm_replay_program_cache_admission_total{{outcome=\"payload_refused\"}} {}\n", 3 - capacity)));
        assert!(last_metrics.borrow().contains(&format!("bm_replay_program_cache_admission_bytes_total{{outcome=\"payload_refused\"}} {}\n", (3 - capacity) * bytes)));
        let expected = if capacity == 1 {
            vec![keys[2]]
        } else {
            vec![keys[0], keys[2]]
        };
        assert_eq!(
            selected
                .entries
                .iter()
                .map(|(key, _)| *key)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(budget.owner_bytes(ProgramCache), quota);
        assert_eq!(
            budget.owner_bytes(ProgramCacheMetadata),
            metadata_before + selected._charge.bytes()
        );
        drop(selected);
        drop(pressure);
        assert_eq!(budget.owner_bytes(ProgramCache), payload_before);
        assert_eq!(budget.owner_bytes(ProgramCacheMetadata), metadata_before);
    }

    let pressure = driver
        .reserve_program_cache_bytes(ProgramCache, quota - payload_before - bytes)
        .unwrap();
    let old = retain(&parent, 10).unwrap();
    let wrapper = old.entries[0].1.upgrade().unwrap();
    let weak = Arc::downgrade(&wrapper);
    // A newly hot competitor cannot refund an older bank's payload reservation.
    programs[0].stats.uses.store(1 << 40, Ordering::Relaxed);
    assert!(programs[0].retention_score() > programs[2].retention_score());
    assert!(retain(&parent, 10).is_none());
    assert_eq!(budget.owner_bytes(ProgramCache), quota);
    let mut inherited = FrozenBank {
        account_identity: parent.account_identity.clone(),
        driver_id: parent.driver_id.clone(),
        id: parent.id,
        parent_slot: parent.parent_slot,
        hash: parent.hash,
        anchor: parent.anchor,
        accounts: parent.accounts.clone(),
        state: parent.state.clone(),
        stakes: parent.stakes.clone(),
        ancestry: parent.ancestry.clone(),
        _charge: parent._charge.clone(),
    };
    inherited.state.program_cache = Some(old.clone());
    let child = retain(&inherited, 18).unwrap();
    assert!(last_metrics.borrow().contains("bm_replay_program_cache_admission_total{outcome=\"inherited\"} 1\n"));
    assert_eq!(child.entries.len(), 1);
    assert!(Arc::ptr_eq(&child.entries[0].1.upgrade().unwrap(), &wrapper));
    assert_eq!(programs[2].latest_access_slot.load(Ordering::Relaxed), 10);
    assert_eq!(budget.owner_bytes(ProgramCache), quota);
    assert!(
        retain(&inherited, 19).is_none(),
        "idle expiry, even for high score"
    );
    assert!(last_metrics.borrow().contains("bm_replay_program_cache_admission_total{outcome=\"idle\"} 3\n"));
    drop(old);
    inherited.state.program_cache = None;
    drop(child);
    assert_eq!(
        budget.owner_bytes(ProgramCache),
        quota,
        "last wrapper still pins charge"
    );
    assert!(weak.upgrade().is_some());
    drop(wrapper);
    assert!(weak.upgrade().is_none());
    assert_eq!(budget.owner_bytes(ProgramCache), quota - bytes);
    programs[0].latest_access_slot.store(19, Ordering::Relaxed);
    let hot = retain(&parent, 19).unwrap();
    assert_eq!(hot.entries[0].0, keys[0]);
    assert_eq!(budget.owner_bytes(ProgramCache), quota);
    drop(hot);
    drop(pressure);

    // Refusal at either temporary selection or frozen-output metadata admission
    // is optional, leaves no partial payload/metadata charge, and returns no error.
    let selection_bytes = {
        let processor = driver.processor.read().unwrap();
        let cache = processor
            .global_program_cache
            .read()
            .unwrap();
        compiled_reuse::selection_bytes(cache.stats.insertions.load(Ordering::Relaxed)).unwrap()
    };
    let metadata_quota = ProgramCacheMetadata.cache_quota(budget.limit()).unwrap();
    for remaining in [0, selection_bytes] {
        let pressure = driver
            .reserve_program_cache_bytes(
                ProgramCacheMetadata,
                metadata_quota - metadata_before - remaining,
            )
            .unwrap();
        let used = budget.owner_bytes(ProgramCacheMetadata);
        assert!(retain(&parent, 19).is_none());
        let outcome = if remaining == 0 { "selection_metadata" } else { "output_metadata" };
        let count = 1;
        assert!(last_metrics.borrow().contains(&format!("bm_replay_program_cache_admission_total{{outcome=\"{outcome}\"}} {count}\n")));
        assert_eq!(budget.owner_bytes(ProgramCacheMetadata), used);
        assert_eq!(budget.owner_bytes(ProgramCache), payload_before);
        drop(pressure);
    }
    assert_eq!(budget.owner_bytes(ProgramCacheMetadata), metadata_before);
    assert_eq!(budget.owner_bytes(ProgramCache), payload_before);
    drop(inherited);
    drop(parent);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn program_cache_retention_latest_version_barrier_overrides_future_stats() {
    use solana_program_runtime::program_cache_entry::{ProgramCacheEntry, ProgramCacheEntryType};

    let (driver, stakes, worker, dir) = stake_cache_test_driver();
    let parent = driver.pin_current_bank().unwrap();
    let snapshot = driver.begin_speculative_from(Some(&parent)).unwrap();
    let environment = driver
        .processor
        .read()
        .unwrap()
        .program_runtime_environment
        .clone();
    let wrong_environment = build_runtime(&parent.state.epoch.svm_feature_set).0;
    assert_ne!(environment, wrong_environment);
    #[repr(align(8))]
    struct AlignedElf([u8; 2024]);
    static ELF: AlignedElf = AlignedElf(*include_bytes!(
        "../../../bin/bm/tests/fixtures/noop_aligned.so"
    ));
    let loaded = |environment, slot| {
        let entry = ProgramCacheEntry::new(
            &solana_sdk_ids::bpf_loader::id(),
            environment,
            slot,
            slot,
            &ELF.0,
            ELF.0.len(),
            &mut Default::default(),
        )
        .unwrap();
        entry.latest_access_slot.store(u64::MAX, Ordering::Relaxed);
        entry
    };
    let keys = [50, 51, 52, 53, 54, 55, 56, 57].map(|byte| Pubkey::new_from_array([byte; 32]));
    {
        let processor = driver.processor.read().unwrap();
        let mut cache = processor.global_program_cache.write().unwrap();
        let graph = cache.fork_graph.as_ref().unwrap().upgrade().unwrap();
        graph.write().unwrap().insert_edge(9, 1);
        graph.write().unwrap().insert_edge(10, 1);
        for (case, key) in keys.iter().enumerate() {
            let old = SvmArc::new(loaded(environment.clone(), 0));
            cache.assign_program(&environment, *key, 10, old.clone());
            if case == 6 {
                // Future shared statistics alone remain an allowed policy hint.
                continue;
            }
            let mut latest = if case == 7 {
                let failed = ProgramCacheEntry::new_tombstone(
                    10,
                    old.account_owner,
                    ProgramCacheEntryType::FailedVerification(environment.clone()),
                );
                failed.latest_access_slot.store(u64::MAX, Ordering::Relaxed);
                assert!(matches!(
                    failed.program,
                    ProgramCacheEntryType::FailedVerification(_)
                ));
                assert_eq!(failed.program.get_environment(), Some(&environment));
                failed
            } else {
                loaded(
                    if case == 2 {
                        wrong_environment.clone()
                    } else {
                        environment.clone()
                    },
                    match case {
                        3 => 11,
                        4 => 9,
                        _ => 10,
                    },
                )
            };
            if case == 0 {
                latest.program = ProgramCacheEntryType::Closed;
            } else if case == 1 {
                latest = latest.to_unloaded().unwrap();
            } else if case == 5 {
                // Fresh deployment is eligible even without a recorded access.
                latest.latest_access_slot.store(0, Ordering::Relaxed);
            }
            let latest = SvmArc::new(latest);
            cache.assign_program(&environment, *key, 10, latest.clone());
            let versions = cache.get_slot_versions_for_tests(key);
            assert!(versions.iter().any(|entry| SvmArc::ptr_eq(entry, &old)));
            assert!(SvmArc::ptr_eq(versions.last().unwrap(), &latest));
        }
    }
    let retained = driver
        .retain_program_cache(
            &parent,
            StatusBankId {
                slot: 10,
                block_id: Hash::new_unique(),
            },
            Hash::new_unique(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        retained
            .entries
            .iter()
            .map(|(key, _)| *key)
            .collect::<Vec<_>>(),
        keys[5..7]
    );
    assert_eq!(
        retained.entries[0]
            .1
            .upgrade().unwrap()
            .entry
            .latest_access_slot
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        retained.entries[1]
            .1
            .upgrade().unwrap()
            .entry
            .latest_access_slot
            .load(Ordering::Relaxed),
        u64::MAX
    );
    drop(retained);
    driver.end_speculative(snapshot);
    drop(parent);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
