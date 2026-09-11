// Real SVM, identical signed ledger inputs, fixed budget and native ranking in
// every arm. The actual immutable budget is constructed with multiplier 3.
#[test]
fn compiled_residency_same_input_strong_control_treatment_and_cold() {
    use crate::overlay::RetainedOwner::{ProgramCache, ProgramCacheMetadata};
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    use solana_transaction::Transaction;

    let (mut driver, stakes, worker, dir) = crate::overlay::with_test_program_cache_multiplier(3, ||
        stake_cache_test_driver_with_inputs(EpochSchedule::custom(1024, 1024, false), 0, &[]));
    driver.hashes_per_tick_enabled = false;
    driver.disable_cache_ranking_history.store(true, Ordering::Relaxed);
    let budget = driver.store.retention_budget();
    let limit = 256 << 20;
    driver.store.set_retained_limit(limit);
    let quota = budget.cache_quota(ProgramCache).unwrap();
    let multiplier = quota / ProgramCache.cache_quota(limit).unwrap();
    assert_eq!(multiplier, 3);
    let incumbent_count = (quota / ((9 << 20) + 4096)) as usize;
    let keys: Vec<_> = (0..=incumbent_count)
        .map(|i| Pubkey::new_from_array([100 + i as u8; 32])).collect();
    let newcomer = *keys.last().unwrap();
    // The normalized initial ranking evicts the largest-pubkey incumbent first.
    // Keep this input fixed across arms, and prove its exact old seed expires.
    let expired_incumbent = keys[incumbent_count - 1];
    const EXPIRED_PROBE_INDEX: u64 = 96;
    let payer = Keypair::new_from_array([81; 32]);
    let sink = Pubkey::new_from_array([82; 32]);
    let pool = rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
    let loader = solana_sdk_ids::bpf_loader::id();
    let mut native = AccountSharedData::new(1, 0, &solana_sdk_ids::native_loader::id());
    native.set_executable(true);
    let mut elf = include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").to_vec();
    elf.resize(9 << 20, 0);
    let program = AccountSharedData::from(solana_account::Account {
        lamports: Rent::default().minimum_balance(elf.len()), data: elf,
        owner: loader, executable: true, rent_epoch: 0,
    });
    let mut writes = vec![
        (payer.pubkey(), AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id())),
        (sink, AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id())),
        (loader, native.clone()), (solana_sdk_ids::system_program::id(), native),
    ];
    writes.extend(keys.iter().map(|key| (*key, program.clone())));
    driver.prepare_slot(2, 1).unwrap();
    driver.apply_writes(2, writes, None).unwrap();
    let hash = driver.finalize_slot(2, 1, Hash::new_from_array([83; 32]), &pool).unwrap();
    driver.promote_scratch(2).unwrap();
    driver.set_slot(2);
    driver.note_canonical_block(driver.completed_metadata(), hash);
    let anchor = driver.pin_current_bank().unwrap();
    let checkpoint = driver.shutdown_checkpoint(2);
    let metadata = |parent: &FrozenBank, index: u64, sibling: bool| CompletedSlotVersion {
        slot: index + 3, parent_slot: parent.id.slot, parent_block_id: parent.id.block_id,
        block_id: Hash::new_from_array([if sibling { 250 } else { index as u8 + 1 }; 32]),
        version_tag: Hash::new_from_array([index as u8 + 1; 32]),
    };
    let input = |parent: &FrozenBank, index: u64| {
        let blockhash = *parent.state.recent_blockhashes.front().unwrap();
        let mut calls = Vec::new();
        if index == EXPIRED_PROBE_INDEX {
            calls.push((expired_incumbent, 777));
        } else {
            if index.is_multiple_of(7) { calls.extend(keys[..incumbent_count].iter().map(|key| (*key, 65))); }
            if index != 0 { calls.extend((1..=64).map(|amount| (newcomer, amount))); }
        }
        let mut previous = blockhash;
        let mut entries = Vec::new();
        for (key, amount) in calls {
            let tx = Transaction::new_signed_with_payer(&[
                solana_instruction::Instruction::new_with_bytes(key, &[], vec![]),
                solana_system_interface::instruction::transfer(&payer.pubkey(), &sink, amount),
            ], Some(&payer.pubkey()), &[&payer], blockhash);
            let entry = Entry::new(&previous, 1, vec![tx]);
            previous = entry.hash;
            entries.push(entry);
        }
        let ticks = if index == EXPIRED_PROBE_INDEX { index + 3 - parent.id.slot } else { 1 };
        for _ in 0..ticks {
            let tick = Entry::new(&previous, 1, vec![]);
            previous = tick.hash;
            entries.push(tick);
        }
        entries
    };
    let mut results = Vec::new();
    for arm in ["strong_control", "treatment", "cold"] {
        driver.legacy_strong_compiled_owners.store(arm == "strong_control", Ordering::Relaxed);
        let loads = std::cell::Cell::new(0u64);
        let jit = std::cell::Cell::new(0u64);
        let old_incumbent_identity = std::cell::Cell::new(None);
        let native_inputs = std::cell::RefCell::new(Vec::new());
        // Starts BEFORE the first invocation, input signing, loading or retention.
        let start = std::time::Instant::now();
        let execute = |parent: &FrozenBank, index, sibling| {
            if arm == "cold" { driver.compiled_residency.as_ref().unwrap().retain(|_| false); }
            let metadata = metadata(parent, index, sibling);
            let entries = input(parent, index);
            let transactions: Vec<_> = entries.iter().flat_map(|entry| entry.transactions.iter().cloned()).collect();
            let blockhash = *parent.state.recent_blockhashes.front().unwrap();
            let bank = driver.with_retained_parent(parent, metadata, || {
                let before: Vec<_> = keys.iter().map(|key| driver.processor.read().unwrap()
                    .global_program_cache.read().unwrap().get_slot_versions_for_tests(key).last().cloned()).collect();
                if index == EXPIRED_PROBE_INDEX && arm == "treatment" {
                    assert!(before[incumbent_count - 1].is_none(), "expired exact-parent seed must not populate the private index");
                }
                crate::feed::replay_slot(metadata.slot, metadata.parent_slot, entries, &driver, &pool, &pool, 2, 0)?;
                let processor = driver.processor.read().unwrap();
                let cache = processor.global_program_cache.read().unwrap();
                let active = driver.active_compiled_reuse.read().unwrap();
                for (i, key) in keys.iter().enumerate() {
                    if let Some(entry) = cache.get_slot_versions_for_tests(key).last() {
                        let cold_load = before[i].as_ref().is_none_or(|old| !SvmArc::ptr_eq(old, entry))
                            && active.as_ref().is_none_or(|reuse| reuse.acquired(entry).is_none());
                        if index == EXPIRED_PROBE_INDEX && *key == expired_incumbent && arm == "treatment" {
                            assert!(cold_load, "the expired incumbent must be genuinely loaded, not rediscovered from another charged wrapper");
                            assert!(matches!(entry.program, solana_program_runtime::program_cache_entry::ProgramCacheEntryType::Loaded(_)));
                            assert_eq!(entry.stats.uses.load(Ordering::Relaxed), 1);
                            let receipt = active.as_ref().unwrap().receipt(entry).expect("native loader issued provenance for the historical-account load");
                            assert_eq!(Some(*receipt.identity().as_bytes()), old_incumbent_identity.get(),
                                "fresh native load resolves the exact historical program inputs certified before expiration");
                        }
                        if cold_load {
                            loads.set(loads.get() + 1);
                            jit.set(jit.get() + entry.stats.compilations.load(Ordering::Relaxed));
                        }
                        // Identical deterministic recovery cost; actual uses,
                        // access, loading, verification and JIT counts untouched.
                        entry.stats.compilation_time_ema.store(1, Ordering::Relaxed);
                    }
                }
                Ok::<_, crate::feed::ReplayFeedError>(())
            }).unwrap().unwrap().bank.unwrap().frozen_bank();
            native_inputs.borrow_mut().push((metadata, blockhash, transactions,
                [payer.pubkey(), sink].map(|key| bank.accounts.get(&key).unwrap().unwrap().account)));
            bank
        };
        let mut ring = VecDeque::from([anchor.clone()]);
        let mut ancient = None;
        let mut sibling = None;
        let mut old_seeds = Vec::new();
        let mut old_incumbent_native = None;
        let mut first_admitted = None;
        let mut hashes = Vec::new();
        let mut accounts = Vec::new();
        let mut bytes = 0;
        for index in 0..96 {
            let bank = execute(ring.back().unwrap(), index, false);
            if index == 0 {
                let cache = bank.state.program_cache.as_ref().unwrap();
                assert_eq!(cache.entries.len(), incumbent_count);
                for (key, seed) in &cache.entries {
                    let program = seed.upgrade().unwrap();
                    bytes = program._charge.bytes();
                    old_seeds.push(Arc::downgrade(&program));
                    if *key == expired_incumbent {
                        old_incumbent_native = Some(SvmArc::downgrade(&program.entry));
                        old_incumbent_identity.set(Some(*program.receipt.as_ref().unwrap().identity().as_bytes()));
                    }
                }
                assert!(bytes * incumbent_count as u64 <= quota);
                assert!(bytes * (incumbent_count as u64 + 1) > quota);
                ancient = Some(bank.clone());
                sibling = Some(execute(&anchor, 0, true));
            }
            if bank.state.program_cache.as_ref().is_some_and(|cache| cache.entries.iter()
                .any(|(key, seed)| *key == newcomer && seed.upgrade().is_some())) {
                first_admitted.get_or_insert(index);
            }
            if arm == "treatment" && index == 1 {
                assert!(first_admitted.is_none(), "active parent leases prevent premature refunds at freeze");
                assert!(old_seeds.iter().any(|seed| seed.upgrade().is_none()),
                    "after teardown, deselection expires a weak seed with ancient AND sibling alive");
                let cache = ancient.as_ref().unwrap().state.program_cache.as_ref().unwrap();
                assert!(cache.entries.iter().find(|(key, _)| *key == expired_incumbent).unwrap().1.upgrade().is_none(),
                    "the specific incumbent used by the later historical probe expired");
                assert!(budget.owner_bytes(ProgramCache) < bytes * incumbent_count as u64);
            }
            hashes.push(bank.hash);
            accounts.push([payer.pubkey(), sink].map(|key| bank.accounts.get(&key).unwrap().unwrap().account));
            ring.push_back(bank);
            if ring.len() > 32 { ring.pop_front(); }
            assert!(budget.owner_bytes(ProgramCache) <= quota);
            assert!(budget.owner_bytes(ProgramCacheMetadata) <= budget.cache_quota(ProgramCacheMetadata).unwrap());
            assert!(budget.used() <= limit);
        }
        if arm == "treatment" { assert_eq!(first_admitted, Some(2)); }
        if arm == "strong_control" {
            assert!(first_admitted.is_none());
            assert!(old_seeds.iter().all(|seed| seed.upgrade().is_some()));
        }
        let ancient = ancient.unwrap();
        let sibling = sibling.unwrap();
        assert_eq!(ancient.accounts.get(&newcomer).unwrap().unwrap().account, program);
        // Separate duplicate-slot reexecution proof: this child invokes the
        // newcomer, so it is NOT the expired-incumbent historical-load proof.
        let restored = execute(&ancient, 1, false);
        assert_eq!(restored.hash, hashes[1]);
        assert_eq!([payer.pubkey(), sink].map(|key| restored.accounts.get(&key).unwrap().unwrap().account), accounts[1]);
        assert_eq!(ancient.hash, hashes[0]);
        assert_eq!([payer.pubkey(), sink].map(|key| ancient.accounts.get(&key).unwrap().unwrap().account), accounts[0]);
        for key in &keys {
            assert_eq!(ancient.accounts.get(key).unwrap().unwrap().account, program);
        }
        assert_eq!(sibling.accounts.get(&newcomer).unwrap().unwrap().account, program);
        let historical_accounts: Vec<_> = [payer.pubkey(), sink, loader].into_iter().chain(keys.iter().copied())
            .map(|key| (key, ancient.accounts.get(&key).unwrap().unwrap().account)).collect();
        assert_ne!(ancient.accounts.get(&sink).unwrap().unwrap().account,
            ring.back().unwrap().accounts.get(&sink).unwrap().unwrap().account,
            "the held historical account view differs from the latest chain view");
        if arm == "treatment" {
            for held in [&ancient, &sibling] {
                let seed = &held.state.program_cache.as_ref().unwrap().entries.iter()
                    .find(|(key, _)| *key == expired_incumbent).unwrap().1;
                assert!(seed.upgrade().is_none(), "held bank has an expired seed, not an absent seed inventory");
            }
            assert!(old_incumbent_native.as_ref().unwrap().upgrade().is_none(), "original native allocation also died");
        }
        let loads_before_probe = loads.get();
        let sibling_hash = sibling.hash;
        let probe = execute(&ancient, EXPIRED_PROBE_INDEX, false);
        let probe_cold_loads = loads.get() - loads_before_probe;
        if arm != "strong_control" { assert_eq!(probe_cold_loads, 1, "one actual cold load for the expired incumbent"); }
        let probe_input = input(&ancient, EXPIRED_PROBE_INDEX);
        assert_eq!(probe_input[0].transactions.len(), 1);
        let signature = &probe_input[0].transactions[0].signatures[0];
        assert_eq!(driver.status.lock().unwrap().as_ref().unwrap().cache.get_status(
            probe.id, signature.as_ref(), ancient.state.recent_blockhashes.front().unwrap()).unwrap(), Some((probe.id.slot, Ok(()))));
        let probe_accounts = [payer.pubkey(), sink].map(|key| probe.accounts.get(&key).unwrap().unwrap().account);
        assert_eq!(probe_accounts[1].lamports(), historical_accounts[1].1.lamports() + 777);
        let probe_fee = historical_accounts[0].1.lamports().checked_sub(probe_accounts[0].lamports()).unwrap().checked_sub(777).unwrap();
        for (key, account) in &historical_accounts {
            assert_eq!(ancient.accounts.get(key).unwrap().unwrap().account, *account, "historical parent unchanged");
            assert_eq!(sibling.accounts.get(key).unwrap().unwrap().account, *account, "held sibling unchanged");
            if *key != payer.pubkey() && *key != sink {
                assert_eq!(probe.accounts.get(key).unwrap().unwrap().account, *account, "full loader/program accounts preserved");
            }
        }
        assert_eq!(ancient.hash, hashes[0]);
        assert_eq!(sibling.hash, sibling_hash);
        hashes.push(probe.hash);
        accounts.push(probe_accounts);
        assert_eq!(driver.shutdown_checkpoint(2).sections, checkpoint.sections);
        assert_eq!(driver.shutdown_checkpoint(2).lt_hash, checkpoint.lt_hash);
        assert!(budget.owner_bytes(ProgramCache) <= quota && budget.used() <= limit);
        println!("RESIDENCY_EXPIRED_PROBE arm={arm} parent_slot={} slot={} incumbent={expired_incumbent} cold_loads={probe_cold_loads} fee={probe_fee} status=ok hash={}", ancient.id.slot, probe.id.slot, probe.hash);
        println!("RESIDENCY arm={arm} multiplier={multiplier} arch={} banks=96 ring=32 old_bank_and_sibling_alive=true quota={quota} incumbent_count={incumbent_count} actual_payload_bytes={bytes} cold_loads={} jit={} first_admitted={first_admitted:?} end_to_end_ns={}",
            std::env::consts::ARCH, loads.get(), jit.get(), start.elapsed().as_nanos());
        results.push((hashes, accounts, loads.get(), jit.get(), native_inputs.into_inner(), probe_fee));
        drop(probe);
        drop(restored);
        drop(ancient);
        drop(sibling);
        drop(ring);
        driver.compiled_residency.as_ref().unwrap().retain(|_| false);
        driver.compiled_discovery.as_ref().unwrap().prune();
        assert_eq!(budget.owner_bytes(ProgramCache), 0);
    }
    assert_eq!(results[0].0, results[1].0);
    assert_eq!(results[1].0, results[2].0);
    assert_eq!(results[0].1, results[1].1);
    assert_eq!(results[1].1, results[2].1);
    assert_eq!(results[0].4, results[1].4, "identical signed inputs, including sibling and historical reexecution");
    assert_eq!(results[1].4, results[2].4);
    assert_eq!(results[0].5, results[1].5);
    assert_eq!(results[1].5, results[2].5);
    assert!(results[1].2 < results[0].2 && results[1].2 < results[2].2);
    #[cfg(target_arch = "x86_64")]
    assert!(results[1].3 > 0 && results[1].3 < results[0].3 && results[1].3 < results[2].3);

    // Independent pinned Bank oracle, using only existing ungated public APIs.
    // It has its own genesis/sysvars, so this compares transaction status and
    // fee-debited account outputs, NOT bank hashes across different genesis states.
    // Register the exact fixture blockhash using native ticks before each batch.
    {
        use solana_runtime::{bank::Bank, bank_forks::BankForks,
            installed_scheduler_pool::BankWithScheduler};
        let info = solana_runtime::genesis_utils::create_genesis_config_with_leader(
            1_000_000, &Pubkey::new_from_array([84; 32]), 1_000_000_000);
        let leader = solana_leader_schedule::SlotLeader { id: info.validator_pubkey,
            vote_address: info.voting_keypair.pubkey() };
        let mut genesis = info.genesis_config;
        genesis.epoch_schedule = EpochSchedule::custom(1024, 1024, false);
        genesis.fee_rate_governor = Default::default();
        genesis.ticks_per_slot = 1;
        genesis.poh_config.target_tick_duration = std::time::Duration::from_millis(400);
        genesis.accounts.insert(payer.pubkey(), AccountSharedData::new(500_000_000, 0, &solana_sdk_ids::system_program::id()).into());
        genesis.accounts.insert(sink, AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()).into());
        for key in &keys { genesis.accounts.insert(*key, program.clone().into()); }
        let native = Bank::new_from_genesis(&genesis, Arc::default(), vec![], None,
            solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
            None, None, Arc::new(AtomicBool::new(false)), None, None);
        let forks = BankForks::new_rw_arc(native);
        let native = forks.read().unwrap().root_bank();
        let native_anchor = Bank::new_from_parent(native, leader, 2);
        let native_anchor = forks.write().unwrap().insert(native_anchor).clone_without_scheduler();
        let mut banks = HashMap::from([(anchor.id.block_id, native_anchor)]);
        let mut transactions = 0;
        let mut native_banks = 0;
        for (metadata, blockhash, input, expected_accounts) in &results[0].4 {
            // Native Bank's shared status cache is slot-keyed, so the duplicate
            // slot sibling and historical reexecution require separate genesis
            // instances. The oracle covers 96 chain banks plus the unique-slot
            // expired-incumbent branch; the two duplicate-slot paths remain bm comparisons.
            if metadata.block_id != metadata.version_tag || banks.contains_key(&metadata.block_id) { continue; }
            let parent = banks[&metadata.parent_block_id].clone();
            let bank = Bank::new_from_parent(parent, leader, metadata.slot);
            while bank.tick_height() < bank.max_tick_height() {
                bank.register_tick(blockhash, &BankWithScheduler::no_scheduler_available());
            }
            for tx in input {
                let committed = bank.process_transaction_with_metadata(tx.clone()).unwrap();
                assert_eq!(committed.status, Ok(()), "native status at slot {}", metadata.slot);
                if metadata.slot == EXPIRED_PROBE_INDEX + 3 { assert_eq!(committed.fee_details.total_fee(), results[0].5); }
                transactions += 1;
            }
            for (key, expected) in [payer.pubkey(), sink].into_iter().zip(expected_accounts) {
                assert_eq!(bank.get_account(&key).unwrap(), *expected,
                    "native account/fees at slot {} key {key}", metadata.slot);
            }
            if metadata.slot == EXPIRED_PROBE_INDEX + 3 {
                assert_eq!(bank.get_account(&expired_incumbent).unwrap(), program, "native full historical program account");
            }
            let new_slot = forks.read().unwrap().get(metadata.slot).is_none();
            let bank = if new_slot {
                forks.write().unwrap().insert(bank).clone_without_scheduler()
            } else { Arc::new(bank) };
            banks.insert(metadata.block_id, bank);
            native_banks += 1;
        }
        assert_eq!(native_banks, 97);
        println!("RESIDENCY_NATIVE_BANK banks={native_banks} transactions={transactions} statuses_and_fee_debited_accounts=match");
    }
    drop(anchor);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
