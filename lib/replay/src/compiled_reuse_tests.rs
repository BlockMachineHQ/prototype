use super::*;
use solana_account::{AccountSharedData, ReadableAccount, WritableAccount};
use solana_loader_v3_interface::state::UpgradeableLoaderState;
use solana_program_runtime::program_cache_entry::ProgramCacheEntryType;
use solana_pubkey::Pubkey;
use solana_svm::program_loader::load_program_with_pubkey_and_cache;
use solana_svm_callback::TransactionProcessingCallback;

#[derive(Default)]
struct Source(BTreeMap<Pubkey, (AccountSharedData, u64)>);
impl TransactionProcessingCallback for Source {
    fn get_account_shared_data(&self, key: &Pubkey) -> Option<(AccountSharedData, u64)> {
        self.0.get(key).cloned()
    }
}

fn load(
    source: &Source,
    key: &Pubkey,
    env: &ProgramRuntimeEnvironment,
    active: &ActiveReuse,
) -> SvmArc<ProgramCacheEntry> {
    load_program_with_pubkey_and_cache(source, env, key, 20, &mut Default::default(), Some(active))
        .unwrap()
        .0
}

fn retain(entry: SvmArc<ProgramCacheEntry>, active: &ActiveReuse) -> Arc<RetainedCompiledProgram> {
    let ProgramCacheEntryType::Loaded(executable) = &entry.program else {
        panic!("real verified ELF required")
    };
    let bytes = executable.mem_size()
        + std::mem::size_of_val(entry.as_ref())
        + std::mem::size_of_val(entry.stats.as_ref())
        + std::mem::size_of::<RetainedCompiledProgram>()
        + 6 * std::mem::size_of::<usize>();
    let program = Arc::new(RetainedCompiledProgram {
        receipt: active.receipt(&entry),
        entry,
        _charge: active
            .global
            .reserve_as(RetainedOwner::ProgramCache, bytes as u64)
            .unwrap(),
    });
    active.discovery.register(&program, &active.global);
    program
}

fn account() -> AccountSharedData {
    AccountSharedData::from(solana_account::Account {
        lamports: 10_000_000,
        data: include_bytes!("../../../bin/bm/tests/fixtures/noop_aligned.so").to_vec(),
        owner: solana_sdk_ids::bpf_loader::id(),
        executable: true,
        rent_epoch: 0,
    })
}

#[test]
fn weak_upgrade_pins_payload_while_active_admission_is_blocked() {
    use std::time::{Duration, Instant};

    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let local = discovery.budget.clone();
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let old = retain(load(&source, &key, &env, &producer), &producer);
    let weak = Arc::downgrade(&old);
    let native = SvmArc::downgrade(&old.entry);
    let identity = *old.receipt.as_ref().unwrap().identity();
    let bytes = old._charge.bytes();
    drop(producer);
    assert_eq!(weak.strong_count(), 1);
    let active = Arc::new(ActiveReuse::new(discovery.clone(), global.clone()).unwrap());
    let records = active.records.lock().unwrap();
    assert!(records.is_empty());
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let lookup = {
        let active = active.clone();
        std::thread::spawn(move || tx.send(active.lookup(&identity, &env)).unwrap())
    };
    // This deadline bounds synchronization failure, not execution performance.
    // No test owner upgrades the Weak while observing the lookup's local lease.
    let deadline = Instant::now() + Duration::from_secs(5);
    while weak.strong_count() == 1 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    let upgraded = weak.strong_count() == 2;
    if upgraded {
        drop(old);
        assert_eq!(
            weak.strong_count(),
            1,
            "only lookup's local wrapper survives"
        );
        assert!(records.is_empty(), "admission has not happened yet");
        assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), bytes);
        assert!(native.upgrade().is_some());
    }
    // Release the lock even on a failed synchronization assertion, so the test
    // cannot strand its worker waiting on a guard held by the joining thread.
    drop(records);
    let receipt = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("lookup completion");
    lookup.join().unwrap();
    assert!(
        upgraded,
        "lookup did not upgrade the wrapper before the deadline"
    );
    let receipt = receipt.expect("admitted receipt");
    let entry = receipt
        .entry()
        .expect("receipt remains backed by the active lease");
    assert!(SvmArc::ptr_eq(&entry, &native.upgrade().unwrap()));
    assert!(Arc::ptr_eq(
        &active.acquired(&entry).unwrap(),
        &weak.upgrade().unwrap()
    ));
    drop(entry);
    assert_eq!(weak.strong_count(), 1);
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), bytes);
    drop(active);
    assert!(weak.upgrade().is_none());
    assert!(receipt.entry().is_none());
    assert!(native.upgrade().is_none());
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    discovery.prune();
    assert_eq!(
        local.used(),
        RECORD_BYTES,
        "only explicit registry header owner remains"
    );
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        RECORD_BYTES
    );
    drop(discovery);
    assert_eq!(local.used(), 0);
    assert_eq!(global.used(), 0);
}

#[test]
fn abandoned_driver_drop_releases_discovery_with_poisoned_outer_locks() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    for (poison_processor, poison_active) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let (driver, stakes, worker, dir) = super::super::tests::bare_stake_cache_test_driver();
        let global = driver.store.retention_budget();
        let local = driver.compiled_discovery.as_ref().unwrap().budget.clone();
        // Catch the entire fixture body as well as the destructor, so a failed
        // assertion still drops all sender owners before joining the store worker.
        let result = catch_unwind(AssertUnwindSafe(|| {
            let parent = driver.pin_current_bank().unwrap();
            let env = parent.state.runtime_environment.clone();
            let key = Pubkey::new_unique();
            let source = Source(BTreeMap::from([(key, (account(), 7))]));
            let producer = ActiveReuse::new(
                driver.compiled_discovery.as_ref().unwrap().clone(),
                global.clone(),
            )
            .unwrap();
            let old = retain(load(&source, &key, &env, &producer), &producer);
            let weak = Arc::downgrade(&old);
            let native = SvmArc::downgrade(&old.entry);
            let bytes = old._charge.bytes();
            drop(producer);
            // Exact normal private-scope initialization, but deliberately no
            // replay/freeze, canonical restoration, or end_speculative call.
            let snapshot = driver.begin_speculative_from(Some(&parent)).unwrap();
            let private_cache = {
                let active = driver.active_compiled_reuse.read().unwrap();
                let entry = load(&source, &key, &env, active.as_ref().unwrap());
                assert!(SvmArc::ptr_eq(&entry, &old.entry));
                assert!(Arc::ptr_eq(
                    &active.as_ref().unwrap().acquired(&entry).unwrap(),
                    &old
                ));
                let processor = driver.processor.read().unwrap();
                assert!(
                    !processor
                        .global_program_cache
                        .write()
                        .unwrap()
                        .assign_program(&env, key, 7, entry)
                );
                SvmArc::downgrade(&processor.global_program_cache)
            };
            drop(old);
            assert_eq!(
                weak.strong_count(),
                1,
                "active context is the last wrapper owner"
            );
            assert_eq!(
                native.strong_count(),
                2,
                "wrapper and private cache own native entry"
            );
            assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), bytes);
            if poison_processor {
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        let _guard = driver.processor.write().unwrap();
                        panic!("poison abandoned outer processor");
                    }))
                    .is_err()
                );
            }
            if poison_active {
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        let _guard = driver.active_compiled_reuse.write().unwrap();
                        panic!("poison abandoned outer active context");
                    }))
                    .is_err()
                );
            }
            assert_eq!(driver.processor.is_poisoned(), poison_processor);
            assert_eq!(driver.active_compiled_reuse.is_poisoned(), poison_active);
            let dropped = catch_unwind(AssertUnwindSafe(|| drop(driver)));
            assert!(
                dropped.is_ok(),
                "destructor must recover poisoned outer locks"
            );
            // These assert terminal ownership/refunds. Without a native payload
            // or reservation drop hook they do not observe the instant of refund;
            // processor-before-active ordering remains explicit in driver Drop.
            assert!(private_cache.upgrade().is_none());
            assert!(weak.upgrade().is_none());
            assert!(native.upgrade().is_none());
            assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
            assert_eq!(global.owner_bytes(RetainedOwner::ProgramCacheMetadata), 0);
            assert_eq!(local.used(), 0);
            // The saved canonical processor and parent are explicit independent
            // fixture owners; neither may own the discovered private payload.
            drop(snapshot);
            drop(parent);
        }));
        drop(stakes);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(global.used(), 0);
        assert_eq!(local.used(), 0);
        result.unwrap();
    }
}

#[test]
fn native_loader_discovery_metrics_report_exact_local_notifications() {
    let collector = bm_metrics::Collector::default();
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let refused = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let mut source = Source(BTreeMap::from([(key, (account(), 7))]));
    ::metrics::with_local_recorder(&collector, || {
        let original = retain(load(&source, &key, &env, &active), &active);
        assert!(
            collector
                .render()
                .contains("bm_replay_program_cache_discovery_total{result=\"on_load\"} 1\n")
        );
        assert!(SvmArc::ptr_eq(
            &load(&source, &key, &env, &active),
            &original.entry
        ));
        assert!(
            collector
                .render()
                .contains("bm_replay_program_cache_discovery_total{result=\"on_load\"} 1\n"),
            "reuse must not notify a new verified construction"
        );
        source.0.get_mut(&key).unwrap().1 = 8;
        let changed = load(&source, &key, &env, &active);
        assert!(!SvmArc::ptr_eq(&changed, &original.entry));
        source.0.get_mut(&key).unwrap().0.data_as_mut_slice()[0] = 0;
        assert!(matches!(
            load(&source, &key, &env, &active).program,
            ProgramCacheEntryType::FailedVerification(_)
        ));
        assert!(
            collector
                .render()
                .contains("bm_replay_program_cache_discovery_total{result=\"on_load\"} 2\n"),
            "failed verification must not notify a verified construction"
        );
        source.0.insert(key, (account(), 7));
        let pressure = global
            .reserve_as(
                RetainedOwner::ProgramCacheMetadata,
                RetainedOwner::ProgramCacheMetadata
                    .cache_quota(global.limit())
                    .unwrap()
                    - global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
            )
            .unwrap();
        let cold = load(&source, &key, &env, &refused);
        assert!(matches!(cold.program, ProgramCacheEntryType::Loaded(_)));
        assert!(!SvmArc::ptr_eq(&cold, &original.entry));
        assert!(refused.acquired(&cold).is_none() && refused.receipt(&cold).is_none());
        drop(pressure);
        // An entirely disabled hook emits nothing, despite another native load.
        let before = collector.render();
        let _ = load_program_with_pubkey_and_cache(
            &source,
            &env,
            &key,
            20,
            &mut Default::default(),
            None,
        )
        .unwrap();
        assert_eq!(collector.render(), before);
    });
    let text = collector.render();
    let observed: std::collections::BTreeSet<_> = text
        .lines()
        .filter(|line| line.starts_with(crate::metrics::PROGRAM_CACHE_DISCOVERY))
        .map(str::to_owned)
        .collect();
    let expected = [("on_load", 3), ("hit", 1), ("miss", 4), ("refused", 2)]
        .map(|(label, total)| {
            format!("bm_replay_program_cache_discovery_total{{result=\"{label}\"}} {total}")
        })
        .into_iter()
        .collect();
    assert_eq!(observed, expected, "{text}");
    drop(active);
    drop(refused);
    discovery.prune();
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn native_receipts_require_live_charged_wrappers_and_exact_inputs() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Arc::new(Discovery::default());
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let data_key = Pubkey::new_unique();
    let owner = solana_sdk_ids::bpf_loader_upgradeable::id();
    let mut program = account();
    program.set_owner(owner);
    program.set_data_from_slice(
        &bincode::serialize(&UpgradeableLoaderState::Program {
            programdata_address: data_key,
        })
        .unwrap(),
    );
    let mut data = account();
    data.set_owner(owner);
    data.set_executable(false);
    let mut bytes = bincode::serialize(&UpgradeableLoaderState::ProgramData {
        slot: 1,
        upgrade_authority_address: Some(key),
    })
    .unwrap();
    bytes.resize(UpgradeableLoaderState::size_of_programdata_metadata(), 0);
    bytes.extend_from_slice(account().data());
    data.set_data_from_slice(&bytes);
    let mut source = Source(BTreeMap::from([
        (key, (program.clone(), 7)),
        (data_key, (data.clone(), 8)),
    ]));
    let original = load(&source, &key, &env, &active);
    assert!(active.receipt(&original).is_some());
    assert!(discovery.records.lock().unwrap().is_empty());
    let never_retained = load(&source, &key, &env, &active);
    assert!(
        !SvmArc::ptr_eq(&original, &never_retained),
        "on_load alone never admits raw code"
    );
    drop(never_retained);
    let retained = retain(original.clone(), &active);
    let identity = *retained.receipt.as_ref().unwrap().identity();
    drop(active);
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let recovered = load(&source, &key, &env, &active);
    assert!(SvmArc::ptr_eq(&recovered, &original));
    original
        .stats
        .uses
        .store(17, std::sync::atomic::Ordering::Relaxed);
    let unloaded = original.to_unloaded().unwrap();
    original.stats.merge_from(&unloaded.stats);
    assert_eq!(
        original
            .stats
            .uses
            .load(std::sync::atomic::Ordering::Relaxed),
        17
    );
    drop(unloaded);
    assert!(Arc::ptr_eq(
        &active.acquired(&recovered).unwrap(),
        &retained
    ));
    drop(recovered);
    // Balances/rent_epoch intentionally do not affect the native code identity.
    for account in source.0.values_mut() {
        account.0.set_lamports(20_000_000);
        account.0.set_rent_epoch(99);
    }
    assert!(SvmArc::ptr_eq(
        &load(&source, &key, &env, &active),
        &original
    ));
    for change in 0..7 {
        source.0.insert(key, (program.clone(), 7));
        source.0.insert(data_key, (data.clone(), 8));
        match change {
            0 => source.0.get_mut(&key).unwrap().1 += 1,
            1 => source.0.get_mut(&data_key).unwrap().1 += 1,
            2 => source.0.get_mut(&data_key).unwrap().0.data_as_mut_slice()[13] ^= 1, // authority
            3 => {
                let mut bytes = data.data().to_vec();
                bytes.push(0);
                source
                    .0
                    .get_mut(&data_key)
                    .unwrap()
                    .0
                    .set_data_from_slice(&bytes);
            }
            4 => {
                source.0.get_mut(&data_key).unwrap().0.data_as_mut_slice()
                    [UpgradeableLoaderState::size_of_programdata_metadata()] = 0
            }
            5 => source
                .0
                .get_mut(&data_key)
                .unwrap()
                .0
                .set_data_from_slice(&[0; 4]), // closed loader state
            _ => source.0.get_mut(&key).unwrap().0.set_executable(false),
        }
        let different = load(&source, &key, &env, &active);
        assert!(!SvmArc::ptr_eq(&different, &original), "change {change}");
        if change == 4 {
            assert!(matches!(
                different.program,
                ProgramCacheEntryType::FailedVerification(_)
            ));
        }
        if change == 5 {
            assert!(matches!(different.program, ProgramCacheEntryType::Closed));
        }
    }
    let other_env = super::super::build_runtime(&Default::default()).0;
    assert!(active.lookup(&identity, &other_env).is_none());
    // Pinned solana-loader-v4-interface 3.1.0 state.rs::test_layout: slot at
    // 0x00, authority at 0x08, repr(u64) status at 0x28, ELF at 0x30.
    let v4_active = ActiveReuse::new(Arc::new(Discovery::default()), global.clone()).unwrap();
    let v4_key = Pubkey::new_unique();
    let mut v4 = account();
    v4.set_owner(solana_sdk_ids::loader_v4::id());
    let mut bytes = 1u64.to_le_bytes().to_vec();
    bytes.extend_from_slice(key.as_ref());
    bytes.extend_from_slice(&1u64.to_le_bytes()); // Deployed
    bytes.extend_from_slice(account().data());
    v4.set_data_from_slice(&bytes);
    source.0.insert(v4_key, (v4.clone(), 7));
    let v4_program = retain(load(&source, &v4_key, &env, &v4_active), &v4_active);
    assert!(SvmArc::ptr_eq(
        &load(&source, &v4_key, &env, &v4_active),
        &v4_program.entry
    ));
    v4.data_as_mut_slice()[0x28..0x30].copy_from_slice(&0u64.to_le_bytes()); // Retracted
    source.0.insert(v4_key, (v4, 7));
    assert!(matches!(
        load(&source, &v4_key, &env, &v4_active).program,
        ProgramCacheEntryType::Closed
    ));
    drop(v4_program);
    drop(v4_active);
    let weak = Arc::downgrade(&retained);
    let bytes = retained._charge.bytes();
    drop(retained);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCache),
        bytes,
        "acquisition holds the sole payload lease"
    );
    drop(active);
    assert!(weak.upgrade().is_none());
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    // An independently alive native Arc is NOT permission to resurrect its dead
    // wrapper; pruning refunds only discovery metadata, never native residency.
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    assert!(active.lookup(&identity, &env).is_none());
    assert!(discovery.records.lock().unwrap().is_empty());
    assert!(SvmArc::strong_count(&original) > 0);
    drop(original);
    drop(active);
    assert_eq!(global.used(), 0);
}

#[test]
fn discovery_record_and_provenance_saturation_are_bounded_and_prunable() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Arc::new(Discovery::default());
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let mut source = Source::default();
    let mut programs = Vec::new();
    for index in 0..=MAX_RECORDS {
        let key = Pubkey::new_unique();
        source.0.insert(key, (account(), 7));
        let entry = load(&source, &key, &env, &producer);
        let retained = retain(entry, &producer);
        assert_eq!(retained.receipt.is_some(), index < MAX_RECORDS);
        programs.push(retained);
    }
    assert_eq!(producer.records.lock().unwrap().len(), MAX_RECORDS);
    assert_eq!(discovery.records.lock().unwrap().len(), MAX_RECORDS);
    drop(producer);
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    for program in &programs[..MAX_RECORDS] {
        assert!(
            active
                .lookup(program.receipt.as_ref().unwrap().identity(), &env)
                .is_some()
        );
    }
    assert_eq!(active.records.lock().unwrap().len(), MAX_RECORDS);
    let used = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    assert_eq!(used, (2 * MAX_RECORDS as u64 + 1) * RECORD_BYTES);
    // Another verified environment of the SAME identity counts as a record too.
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let other_env = super::super::build_runtime(&Default::default()).0;
    let key = *source.0.keys().next().unwrap();
    let refused = load(&source, &key, &other_env, &active);
    assert!(
        active.receipt(&refused).is_none(),
        "active count saturation refuses provenance"
    );
    assert_eq!(active.records.lock().unwrap().len(), MAX_RECORDS);
    drop(refused);
    let extra = retain(load(&source, &key, &other_env, &producer), &producer);
    assert!(extra.receipt.is_some());
    assert_eq!(discovery.records.lock().unwrap().len(), MAX_RECORDS);
    assert!(
        active
            .lookup(extra.receipt.as_ref().unwrap().identity(), &other_env)
            .is_none()
    );
    // Expired pending provenance keeps its node/index allowance until processor
    // teardown; no refund based on native HashMap eviction or capacity guesses.
    let pending_used = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    drop(extra);
    assert_eq!(producer.records.lock().unwrap().len(), 1);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        pending_used
    );
    drop(producer);
    drop(active);
    programs.remove(0);
    discovery.prune();
    assert_eq!(discovery.records.lock().unwrap().len(), MAX_RECORDS - 1);
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let extra = retain(load(&source, &key, &other_env, &producer), &producer);
    assert_eq!(discovery.records.lock().unwrap().len(), MAX_RECORDS);
    drop(extra);
    drop(producer);
    drop(programs);
    discovery.prune();
    assert_eq!(global.used(), 0);
    assert_eq!(discovery.budget.used(), 0);
}

#[test]
fn discovery_combined_subbudget_global_runway_and_atomic_refunds() {
    use std::{alloc::Layout, mem::size_of, sync::atomic::AtomicUsize};

    let global = Arc::new(RetainedBudget::default());
    let charged = Discovery::new(&global).unwrap();
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        RECORD_BYTES
    );
    assert_eq!(charged.budget.used(), RECORD_BYTES);
    println!(
        "COMPILED_REUSE_BUDGET record_bytes={RECORD_BYTES} registry_cap={MAX_RECORDS} active_pending_combined_cap={MAX_RECORDS} registry_header_bytes={} active_header_bytes={} wrapper_bytes={} receipt_bytes={} registry_record_bytes={} active_record_bytes={} subquota_at_8gib={}",
        std::mem::size_of::<Discovery>(),
        std::mem::size_of::<ActiveReuse>(),
        std::mem::size_of::<RetainedCompiledProgram>(),
        std::mem::size_of::<VerifiedProgramReceipt>(),
        std::mem::size_of::<DiscoveryRecord>(),
        std::mem::size_of::<ActiveRecord>(),
        4 << 20
    );
    // The pinned non-shuttle SvmArc is std::sync::Arc. Model its two atomic
    // reference counts plus alignment padding around each actual payload layout.
    // Weak keeps the entire allocation, including the inline Loaded Executable,
    // after destruction of the last strong native entry. This intentionally sums
    // both weak-held allocations even where their lifetimes do not overlap.
    let arc_header = Layout::new::<[AtomicUsize; 2]>();
    let arc_bytes = |payload: Layout| arc_header.extend(payload).unwrap().0.pad_to_align().size();
    let native_entry_bytes = size_of::<ProgramCacheEntry>();
    let native_arc_bytes = arc_bytes(Layout::new::<ProgramCacheEntry>());
    let wrapper_arc_bytes = arc_bytes(Layout::new::<RetainedCompiledProgram>());
    let reservation = charged
        ._charge
        .as_ref()
        .unwrap()
        ._global
        .reservation_layout_for_test();
    let reservation_arc_bytes = arc_bytes(reservation);
    // Record sizes already include DiscoveryCharge's two Arc handles. Add both
    // backing reservations and, conservatively, the wrapper's payload reservation.
    let composite_allocations = 2 * reservation_arc_bytes;
    let common =
        native_arc_bytes + wrapper_arc_bytes + composite_allocations + reservation_arc_bytes;
    let registry_key_bytes = size_of::<([u8; 32], usize)>();
    let active_key_bytes = size_of::<usize>();
    let registry_static = common + size_of::<DiscoveryRecord>() + registry_key_bytes;
    let active_static = common + size_of::<ActiveRecord>() + active_key_bytes;
    println!(
        "COMPILED_REUSE_STATIC record_bytes={RECORD_BYTES} native_entry_bytes={native_entry_bytes} arc_control_header_bytes={} native_arc_allocation_bytes={native_arc_bytes} wrapper_arc_allocation_bytes={wrapper_arc_bytes} reservation_bytes={} reservation_arc_allocation_bytes={reservation_arc_bytes} composite_charge_handles_bytes={} composite_charge_allocations_bytes={composite_allocations} payload_charge_allocation_bytes={reservation_arc_bytes} registry_key_bytes={registry_key_bytes} active_key_bytes={active_key_bytes} registry_static_subtotal={registry_static} active_static_subtotal={active_static}",
        arc_header.size(),
        reservation.size(),
        size_of::<DiscoveryCharge>(),
    );
    // Necessary static lower bounds only: these do not mechanically prove BTree
    // node/capacity slack, allocator overhead or native index allowance fits too.
    assert!(
        registry_static as u64 <= RECORD_BYTES,
        "registry known static subtotal {registry_static} exceeds {RECORD_BYTES}"
    );
    assert!(
        active_static as u64 <= RECORD_BYTES,
        "active known static subtotal {active_static} exceeds {RECORD_BYTES}"
    );
    drop(charged);
    let discovery = Arc::new(Discovery::default());
    assert_eq!(
        RetainedOwner::ProgramCacheMetadata
            .cache_quota(8 << 30)
            .unwrap()
            / 32,
        4 << 20
    );
    // Eight record allowances total, shared by all contexts and registry nodes.
    global.set_limit(8 * RECORD_BYTES * 2048);
    let charges = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                if let Some(charge) = discovery.reserve(&global) {
                    charges.lock().unwrap().push(charge);
                }
            });
        }
    });
    assert_eq!(charges.lock().unwrap().len(), 8);
    assert_eq!(discovery.budget.used(), 8 * RECORD_BYTES);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        8 * RECORD_BYTES
    );
    charges.lock().unwrap().clear();
    let metadata = global
        .reserve_as(
            RetainedOwner::ProgramCacheMetadata,
            RetainedOwner::ProgramCacheMetadata
                .cache_quota(global.limit())
                .unwrap(),
        )
        .unwrap();
    assert!(ActiveReuse::new(discovery.clone(), global.clone()).is_none());
    assert_eq!(discovery.budget.used(), 0);
    drop(metadata);
    let runway = global
        .reserve(global.limit() - (global.limit() >> 4))
        .unwrap();
    assert!(ActiveReuse::new(discovery.clone(), global.clone()).is_none());
    assert_eq!(discovery.budget.used(), 0);
    drop(runway);
    global.set_limit(RECORD_BYTES * 2048 - 1);
    assert!(ActiveReuse::new(discovery.clone(), global.clone()).is_none());
    assert_eq!(global.used(), 0);
    assert!(discovery.records.lock().unwrap().is_empty());
}
