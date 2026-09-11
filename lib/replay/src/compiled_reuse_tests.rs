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
    active
        .discovery
        .as_ref()
        .unwrap()
        .register(&program, &active.global);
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
fn exporter_insertion_bound_covers_more_than_512_real_native_versions() {
    use solana_program_runtime::loaded_programs::ProgramCache;
    let global = Arc::new(RetainedBudget::default());
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let data_key = Pubkey::new_unique();
    let loader = solana_sdk_ids::bpf_loader_upgradeable::id();
    let mut program = account();
    program.set_owner(loader);
    program.set_data_from_slice(
        &bincode::serialize(&UpgradeableLoaderState::Program {
            programdata_address: data_key,
        })
        .unwrap(),
    );
    let mut cache = ProgramCache::<super::super::ForkAncestry>::new(0);
    for slot in 1..=513 {
        let mut data = account();
        data.set_owner(loader);
        data.set_executable(false);
        let mut bytes = bincode::serialize(&UpgradeableLoaderState::ProgramData {
            slot,
            upgrade_authority_address: Some(key),
        })
        .unwrap();
        bytes.resize(UpgradeableLoaderState::size_of_programdata_metadata(), 0);
        bytes.extend_from_slice(account().data());
        data.set_data_from_slice(&bytes);
        let source = Source(BTreeMap::from([
            (key, (program.clone(), slot)),
            (data_key, (data, slot)),
        ]));
        let entry = load_program_with_pubkey_and_cache(
            &source,
            &env,
            &key,
            1024,
            &mut Default::default(),
            None,
        )
        .unwrap()
        .0;
        assert!(matches!(entry.program, ProgramCacheEntryType::Loaded(_)));
        assert_eq!(entry.deployment_slot, slot);
        assert!(!cache.assign_program(&env, key, slot, entry));
        let bound = cache.stats.insertions.load(Ordering::Relaxed);
        assert_eq!(bound, slot);
        let bytes = selection_bytes(bound).unwrap();
        let charge = global
            .reserve_as(RetainedOwner::ProgramCacheMetadata, bytes)
            .unwrap();
        let exported = cache.get_flattened_entries();
        assert_eq!(exported.len(), slot as usize);
        assert!((exported.capacity() * std::mem::size_of_val(&exported[0]) * 2) as u64 <= bytes);
        drop(exported);
        drop(charge);
        assert_eq!(global.used(), 0);
    }
    assert_eq!(cache.get_slot_versions_for_tests(&key).len(), 513);
    cache.prune_by_deployment_slot(1);
    assert_eq!(cache.get_slot_versions_for_tests(&key).len(), 512);
    assert_eq!(cache.stats.insertions.load(Ordering::Relaxed), 513);
    let last = cache
        .get_slot_versions_for_tests(&key)
        .last()
        .unwrap()
        .clone();
    cache.remove_programs(std::iter::once(key));
    assert!(cache.get_flattened_entries().is_empty());
    assert_eq!(cache.stats.insertions.load(Ordering::Relaxed), 513);
    assert!(!cache.assign_program(&env, key, 513, SvmArc::new(last.to_unloaded().unwrap())));
    assert_eq!(cache.stats.insertions.load(Ordering::Relaxed), 514);
    assert!(!cache.assign_program(&env, key, 513, last));
    assert_eq!(cache.stats.reloads.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats.insertions.load(Ordering::Relaxed), 514);
    assert_eq!(cache.get_flattened_entries().len(), 1);
    assert!(selection_bytes(u64::MAX).is_none());
    assert!(selection_bytes(1 << 63).is_none());
    assert!(selection_bytes(0).unwrap() >= 1024);
}

#[test]
fn parent_leases_without_discovery_are_count_bounded_and_refusal_never_exposes_code() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let provenance = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let leases = ActiveReuse::new_private(None, global.clone()).unwrap();
    let residency = Residency::new(&global).unwrap();
    let mut batch = solana_program_runtime::loaded_programs::ProgramCacheForTxBatch::new(20);
    let mut native =
        solana_program_runtime::loaded_programs::ProgramCache::<super::super::ForkAncestry>::new(0);
    let mut weak = Vec::new();
    let mut total = 0;
    for index in 0..=MAX_RECORDS {
        let key = Pubkey::new_unique();
        let source = Source(BTreeMap::from([(key, (account(), 7))]));
        let entry = load(&source, &key, &env, &provenance);
        let retained = retain(entry, &provenance);
        if index == MAX_RECORDS {
            assert!(
                retained.receipt.is_none(),
                "native provenance record cap independently refuses"
            );
            assert!(!leases.acquire(&retained));
            assert!(leases.acquired(&retained.entry).is_none());
            continue;
        }
        total += retained._charge.bytes();
        weak.push(Arc::downgrade(&retained));
        assert!(leases.acquire(&retained));
        batch.replenish(key, retained.entry.clone());
        assert!(!native.assign_program(&env, key, 7, retained.entry.clone()));
        residency.insert(retained);
    }
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), total);
    residency.retain(|_| false);
    assert!(weak.iter().all(|seed| seed.upgrade().is_some()));
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), total);
    // The actual native cache dies before the last lease, not vice versa.
    drop(native);
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), total);
    assert!(weak.iter().all(|seed| seed.upgrade().is_some()));
    drop(batch);
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), total);
    drop(leases);
    assert!(weak.iter().all(|seed| seed.upgrade().is_none()));
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    drop(residency);
    drop(provenance);
    discovery.prune();
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn fixed_pool_and_private_lease_metadata_refusal_are_cold_without_partial_owners() {
    let global = Arc::new(RetainedBudget::default());
    let original_limit = global.limit();
    global.set_limit(1024);
    assert!(Residency::new(&global).is_none());
    assert!(Discovery::new(&global).is_none());
    assert!(ActiveReuse::new_private(None, global.clone()).is_none());
    assert_eq!(global.used(), 0);
    global.set_limit(original_limit);
    let discovery = Discovery::new(&global).unwrap();
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    // No hook: a genuine successful native load lacking a receipt, just like
    // discovery-disabled parent retention (not a fabricated certificate).
    let entry =
        load_program_with_pubkey_and_cache(&source, &env, &key, 20, &mut Default::default(), None)
            .unwrap()
            .0;
    let retained = retain(entry, &producer);
    assert!(retained.receipt.is_none());
    let weak = Arc::downgrade(&retained);
    let active = ActiveReuse::new_private(None, global.clone()).unwrap();
    let metadata = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    let pressure = global
        .reserve_as(
            RetainedOwner::ProgramCacheMetadata,
            global
                .cache_quota(RetainedOwner::ProgramCacheMetadata)
                .unwrap()
                - metadata,
        )
        .unwrap();
    assert!(!active.acquire(&retained));
    assert!(active.records.lock().unwrap().is_empty());
    drop(pressure);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        metadata
    );
    assert!(active.acquire(&retained));
    assert!(active.receipt(&retained.entry).is_none());
    let bytes = retained._charge.bytes();
    drop(retained);
    assert!(weak.upgrade().is_some());
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), bytes);
    drop(active);
    assert!(weak.upgrade().is_none());
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    drop(producer);
    drop(discovery);
    assert_eq!(global.used(), 0);
}

fn observe_history(active: &ActiveReuse, entry: &SvmArc<ProgramCacheEntry>) -> Option<u64> {
    active.discovery.as_ref()?.ranking_score(
        &active.receipt(entry)?,
        entry,
        entry.program.get_environment()?,
        false,
        &active.global,
    )
}

fn set_usage(entry: &ProgramCacheEntry, uses: u64, slot: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    entry.stats.uses.store(uses, Relaxed);
    entry.stats.compilation_time_ema.store(1, Relaxed);
    entry.latest_access_slot.store(slot, Relaxed);
}

#[test]
fn history_metrics_distinguish_use_fallbacks_and_once_only_suppression() {
    let collector = bm_metrics::Collector::default();
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let entries: Vec<_> = (0..=MAX_HISTORY_STATS)
        .map(|_| load(&source, &key, &env, &active))
        .collect();
    ::metrics::with_local_recorder(&collector, || {
        for entry in &entries {
            set_usage(entry, 1, 20);
        }
        for entry in &entries[..MAX_HISTORY_STATS] {
            assert!(observe_history(&active, entry).is_some());
        }
        assert_eq!(observe_history(&active, &entries[MAX_HISTORY_STATS]), None);
        assert_eq!(observe_history(&active, &entries[0]), Some(21));
        set_usage(&entries[0], 0, 20);
        assert_eq!(observe_history(&active, &entries[0]), None);
        let pressure = global
            .reserve(global.limit() - (global.limit() >> 4) - global.used())
            .unwrap();
        assert_eq!(observe_history(&active, &entries[0]), None);
        drop(pressure);
        assert_eq!(
            discovery.ranking_score(
                &active.receipt(&entries[0]).unwrap(),
                &entries[1],
                &env,
                false,
                &global,
            ),
            None
        );
        assert_eq!(
            discovery.ranking_score(
                &active.receipt(&entries[0]).unwrap(),
                &entries[0],
                &env,
                true,
                &global,
            ),
            None
        );
        discovery.suppress_history();
        discovery.prune();
        assert_eq!(observe_history(&active, &entries[0]), None);
    });
    // Independent callers, including boundaries with no ranking candidates,
    // still produce only one suppression event for this Discovery.
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                ::metrics::with_local_recorder(&collector, || discovery.suppress_history());
            });
        }
    });
    let text = collector.render();
    let observed: std::collections::BTreeSet<_> = text
        .lines()
        .filter(|line| line.starts_with("bm_replay_program_cache_history"))
        .map(str::to_owned)
        .collect();
    let mut expected: std::collections::BTreeSet<_> = [
        ("used", 9),
        ("suppressed", 2),
        ("invalid_entry", 1),
        ("budget_refused", 1),
        ("cursor_limit", 1),
        ("counter_regression", 1),
    ]
    .map(|(label, total)| {
        format!("bm_replay_program_cache_history_total{{result=\"{label}\"}} {total}")
    })
    .into_iter()
    .collect();
    expected.insert("bm_replay_program_cache_history_suppressed_total 1".to_owned());
    assert_eq!(observed, expected, "{text}");
    assert!(discovery.history.lock().unwrap().is_empty());
}

#[test]
fn history_score_matches_pinned_native_integer_edges() {
    for access in [0, 1, 100, u64::MAX - 1, u64::MAX] {
        for cost in [0, 1, 2, 999, 1000, 1 << 32, u64::MAX] {
            for uses in [0, 1, 2, 3, 63, 64, 65, 1 << 32, u64::MAX] {
                let entry = ProgramCacheEntry::default();
                set_usage(&entry, uses, access);
                entry
                    .stats
                    .compilation_time_ema
                    .store(cost, std::sync::atomic::Ordering::Relaxed);
                assert_eq!(history_score(access, cost, uses), entry.retention_score());
            }
        }
    }
}

#[test]
fn history_counts_each_stats_delta_once_across_inheritance_siblings_and_cold_loads() {
    use std::sync::atomic::Ordering::Relaxed;
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let producer = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let original = retain(load(&source, &key, &env, &producer), &producer);
    set_usage(&original.entry, 8, 20);
    let receipt = original.receipt.clone().unwrap();
    let rank = || discovery.ranking_score(&receipt, &original.entry, &env, false, &global);
    assert_eq!(rank(), Some(24));
    let metadata = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    for _ in 0..10 {
        assert_eq!(rank(), Some(24));
    }
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        metadata
    );
    drop(producer);
    let sibling = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let recovered = load(&source, &key, &env, &sibling);
    assert!(SvmArc::ptr_eq(&recovered, &original.entry));
    set_usage(&recovered, 16, 30);
    assert_eq!(observe_history(&sibling, &recovered), Some(35));
    // Later/future sibling access stays a native policy hint, never rewritten
    // to this bank's slot. Repeated observation through another wrapper is free.
    assert_eq!(rank(), Some(35));
    assert_eq!(recovered.latest_access_slot.load(Relaxed), 30);
    assert_eq!(recovered.stats.uses.load(Relaxed), 16);
    let weak = SvmArc::downgrade(&recovered);
    let wrapper = Arc::downgrade(&original);
    drop(recovered);
    drop(original);
    assert!(wrapper.upgrade().is_some(), "active lease still owns code");
    drop(sibling);
    assert!(wrapper.upgrade().is_none() && weak.upgrade().is_none());
    discovery.prune();
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        RECORD_BYTES + HISTORY_BYTES
    );
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let cold = load(&source, &key, &env, &active);
    set_usage(&cold, 16, 31);
    assert_eq!(
        observe_history(&active, &cold),
        Some(37),
        "16 + 16, not a reset to 16"
    );
    assert_eq!(observe_history(&active, &cold), Some(37));
    assert_eq!(
        cold.stats.uses.load(Relaxed),
        16,
        "native stats never merged"
    );
    // A second independently cold same-slot sibling adds disjoint native uses.
    let other = load(&source, &key, &env, &active);
    set_usage(&other, 32, 31);
    assert_eq!(observe_history(&active, &other), Some(38), "total 64");
    assert_eq!(observe_history(&active, &cold), Some(38));
    assert!(
        discovery
            .ranking_score(&receipt, &cold, &env, false, &global)
            .is_none(),
        "expired receipt cannot certify fresh entry"
    );
    drop(cold);
    drop(other);
    drop(active);
    let environment = SvmArc::downgrade(&env);
    drop(env);
    assert!(
        environment.upgrade().is_none(),
        "history does not retain environment"
    );
    discovery.prune();
    assert!(discovery.history.lock().unwrap().is_empty());
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn history_receipts_fence_exact_versions_environments_and_invalid_native_loads() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let data_key = Pubkey::new_unique();
    let other_data_key = Pubkey::new_unique();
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
    let base = BTreeMap::from([(key, (program, 7)), (data_key, (data, 8))]);
    let original = load(&Source(base.clone()), &key, &env, &active);
    set_usage(&original, 64, 20);
    assert_eq!(observe_history(&active, &original), Some(27));
    let receipt = active.receipt(&original).unwrap();
    for change in 0..10 {
        let mut source = Source(base.clone());
        match change {
            0 => source.0.get_mut(&key).unwrap().1 += 1,
            1 => source.0.get_mut(&data_key).unwrap().1 += 1,
            2 => source.0.get_mut(&data_key).unwrap().0.data_as_mut_slice()[13] ^= 1,
            3 => source
                .0
                .get_mut(&data_key)
                .unwrap()
                .0
                .set_data_from_slice(&[bytes.as_slice(), &[0]].concat()),
            4 => source.0.get_mut(&data_key).unwrap().0.data_as_mut_slice()[4..12]
                .copy_from_slice(&2u64.to_le_bytes()),
            5 => {
                let data = source.0.get(&data_key).unwrap().clone();
                source.0.insert(other_data_key, data);
                source.0.get_mut(&key).unwrap().0.set_data_from_slice(
                    &bincode::serialize(&UpgradeableLoaderState::Program {
                        programdata_address: other_data_key,
                    })
                    .unwrap(),
                );
            }
            6 => source.0.get_mut(&key).unwrap().0.set_executable(false),
            7 => {
                source.0.get_mut(&data_key).unwrap().0.data_as_mut_slice()
                    [UpgradeableLoaderState::size_of_programdata_metadata()] = 0
            }
            8 => source
                .0
                .get_mut(&data_key)
                .unwrap()
                .0
                .set_data_from_slice(&[0; 4]),
            _ => source
                .0
                .get_mut(&data_key)
                .unwrap()
                .0
                .set_owner(solana_sdk_ids::system_program::id()),
        }
        let entry = load(&source, &key, &env, &active);
        set_usage(&entry, 1, 20);
        assert!(
            discovery
                .ranking_score(&receipt, &entry, &env, false, &global)
                .is_none()
        );
        if change < 7 {
            assert_ne!(
                active.receipt(&entry).unwrap().identity(),
                receipt.identity()
            );
            assert_eq!(
                observe_history(&active, &entry),
                Some(21),
                "change {change} cannot borrow original frequency"
            );
        } else {
            assert!(active.receipt(&entry).is_none());
            assert!(observe_history(&active, &entry).is_none());
        }
    }
    let other_env = super::super::build_runtime(&Default::default()).0;
    assert!(
        discovery
            .ranking_score(&receipt, &original, &other_env, false, &global)
            .is_none()
    );
    let other = load(&Source(base.clone()), &key, &other_env, &active);
    set_usage(&other, 1, 20);
    assert_eq!(
        active.receipt(&other).unwrap().identity(),
        receipt.identity()
    );
    assert_eq!(observe_history(&active, &other), Some(21));
    let unloaded = SvmArc::new(original.to_unloaded().unwrap());
    assert!(
        discovery
            .ranking_score(&receipt, &unloaded, &env, false, &global)
            .is_none()
    );
    // Execution slot, balance and rent_epoch are intentionally outside native
    // code identity. Native account loading still supplies its liveness checks.
    let mut source = Source(base);
    for (account, _) in source.0.values_mut() {
        account.set_lamports(20_000_000);
        account.set_rent_epoch(99);
    }
    let later = load_program_with_pubkey_and_cache(
        &source,
        &env,
        &key,
        21,
        &mut Default::default(),
        Some(&active),
    )
    .unwrap()
    .0;
    set_usage(&later, 64, 21);
    assert_eq!(
        active.receipt(&later).unwrap().identity(),
        receipt.identity()
    );
    assert_eq!(
        observe_history(&active, &later),
        Some(29),
        "same code's total 128 at later slot"
    );
    assert_eq!(
        original
            .stats
            .uses
            .load(std::sync::atomic::Ordering::Relaxed),
        64
    );
    drop(later);
    drop(unloaded);
    drop(other);
    drop(original);
    drop(active);
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn history_capacity_refusal_wrap_and_metadata_runway_are_optional() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let entries: Vec<_> = (0..=MAX_HISTORY_STATS)
        .map(|_| load(&source, &key, &env, &active))
        .collect();
    for entry in &entries[..MAX_HISTORY_STATS] {
        set_usage(entry, 1, 20);
        assert!(observe_history(&active, entry).is_some());
    }
    assert_eq!(
        discovery
            .history
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .uses,
        8
    );
    set_usage(entries.last().unwrap(), 1, 20);
    assert!(observe_history(&active, entries.last().unwrap()).is_none());
    assert!(discovery.history.lock().unwrap().is_empty());
    assert_eq!(observe_history(&active, entries.last().unwrap()), Some(21));
    set_usage(entries.last().unwrap(), 0, 20);
    assert!(
        observe_history(&active, entries.last().unwrap()).is_none(),
        "regressing counter discards uncertain history"
    );
    assert!(discovery.history.lock().unwrap().is_empty());
    let baseline = global.used();
    let local = discovery.budget.used();
    for kind in ["metadata", "runway", "subquota"] {
        let pressure = match kind {
            "metadata" => global
                .reserve_as(
                    RetainedOwner::ProgramCacheMetadata,
                    RetainedOwner::ProgramCacheMetadata
                        .cache_quota(global.limit())
                        .unwrap()
                        - global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
                )
                .unwrap(),
            "runway" => global
                .reserve(global.limit() - (global.limit() >> 4) - global.used())
                .unwrap(),
            _ => discovery
                .budget
                .reserve(
                    RetainedOwner::ProgramCacheMetadata
                        .cache_quota(global.limit())
                        .unwrap()
                        / 32
                        - discovery.budget.used(),
                )
                .unwrap(),
        };
        assert!(observe_history(&active, &entries[0]).is_none(), "{kind}");
        assert!(
            matches!(entries[0].program, ProgramCacheEntryType::Loaded(_)),
            "optional refusal leaves code executable"
        );
        assert!(discovery.history.lock().unwrap().is_empty());
        drop(pressure);
        assert_eq!(global.used(), baseline);
        assert_eq!(discovery.budget.used(), local);
    }
    assert_eq!(observe_history(&active, &entries[0]), Some(21));
    drop(entries);
    drop(active);
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn history_lru_is_count_bounded_and_weak_allocations_are_charged() {
    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let mut first = None;
    for index in 0..=MAX_RECORDS {
        let key = Pubkey::new_unique();
        let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
        let entry = load(
            &Source(BTreeMap::from([(key, (account(), 7))])),
            &key,
            &env,
            &active,
        );
        set_usage(&entry, 1, index as u64);
        first.get_or_insert(*active.receipt(&entry).unwrap().identity().as_bytes());
        assert_eq!(observe_history(&active, &entry), Some(index as u64 + 1));
        assert!(discovery.history.lock().unwrap().len() <= MAX_RECORDS);
    }
    assert_eq!(discovery.history.lock().unwrap().len(), MAX_RECORDS);
    assert!(
        !discovery
            .history
            .lock()
            .unwrap()
            .keys()
            .any(|(identity, _)| Some(*identity) == first)
    );
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        RECORD_BYTES + MAX_RECORDS as u64 * HISTORY_BYTES
    );
    assert_eq!(global.owner_bytes(RetainedOwner::ProgramCache), 0);
    // Conservative static allocation allowance: weak keeps the inline Arc
    // allocation (not its destroyed heap payload); reserve BTree slack as well.
    use std::mem::size_of;
    let arc_header = 2 * size_of::<usize>();
    let reservation = discovery
        ._charge
        .as_ref()
        .unwrap()
        ._global
        .reservation_layout_for_test()
        .size();
    let known = 2 * (size_of::<HistoryRecord>() + size_of::<([u8; 32], usize)>())
        + MAX_HISTORY_STATS
            * (size_of::<HistoryCursor>() + size_of::<ProgramStatistics>() + arc_header)
        + size_of::<BuiltinProgram<InvokeContext<'static, 'static>>>()
        + arc_header
        + 2 * (reservation + arc_header);
    assert!(
        known as u64 <= HISTORY_BYTES,
        "static allocation subtotal {known}"
    );
    println!(
        "HISTORY_BUDGET static_subtotal={known} record_allowance={HISTORY_BYTES} count_cap={MAX_RECORDS} stats_per_identity={MAX_HISTORY_STATS}"
    );
    discovery.discard_history();
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        RECORD_BYTES
    );
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn history_native_reload_permanently_suppresses_source_and_destination() {
    for boundary in ["teardown", "freeze", "idle_freeze"] {
        history_native_reload_suppression_case(boundary);
    }
}

fn history_native_reload_suppression_case(boundary: &str) {
    let (driver, stakes, worker, dir) = super::super::tests::bare_stake_cache_test_driver();
    let global = driver.store.retention_budget();
    let discovery = driver.compiled_discovery.as_ref().unwrap();
    let env = driver
        .processor
        .read()
        .unwrap()
        .program_runtime_environment
        .clone();
    let parent = driver.pin_current_bank().unwrap();
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let entry = load(&source, &key, &env, &active);
    let prior = load(&source, &key, &env, &active);
    set_usage(&entry, 1, 20);
    set_usage(&prior, 8, 20);
    // Keep the source's charged wrapper alive just as an ancestor bank would.
    // The destination has an independent stats allocation before native merge.
    let ancestor = retain(prior.clone(), &active);
    let metadata_before = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    let payload_before = global.owner_bytes(RetainedOwner::ProgramCache);
    assert_eq!(observe_history(&active, &prior), Some(24));
    assert_eq!(observe_history(&active, &entry), Some(24));
    let snapshot = driver.begin_speculative_from(Some(&parent)).unwrap();
    {
        let processor = driver.processor.read().unwrap();
        let mut cache = processor.global_program_cache.write().unwrap();
        assert!(!cache.assign_program(&env, key, 7, SvmArc::new(prior.to_unloaded().unwrap())));
        assert!(!cache.assign_program(&env, key, 7, entry.clone()));
        assert_eq!(
            cache
                .stats
                .reloads
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }
    assert_eq!(
        entry.stats.uses.load(std::sync::atomic::Ordering::Relaxed),
        9,
        "real native merge: destination B1 receives source A8"
    );
    assert_eq!(prior.stats.uses.load(Ordering::Relaxed), 8);
    if boundary != "teardown" {
        let frozen = driver
            .retain_program_cache(
                &parent,
                super::super::StatusBankId {
                    slot: if boundary == "idle_freeze" { 29 } else { 20 },
                    block_id: solana_hash::Hash::new_unique(),
                },
                solana_hash::Hash::new_unique(),
            )
            .unwrap();
        if boundary == "idle_freeze" {
            assert!(frozen.is_none(), "all candidates excluded before ranking");
        }
        drop(frozen);
        assert!(discovery.history_suppressed.load(Ordering::Acquire));
        assert!(discovery.history.lock().unwrap().is_empty());
    }
    // The teardown-only case simulates rejection/abort without any freeze.
    driver.end_speculative(snapshot);
    driver
        .compiled_residency
        .as_ref()
        .unwrap()
        .retain(|_| false);
    assert!(discovery.history_suppressed.load(Ordering::Acquire));
    assert!(discovery.history.lock().unwrap().is_empty());
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        metadata_before
    );
    // Future private banks start with reloads=0, but their still-live A8 and B9
    // overlap. Clearing and reaccumulating would invent frequency 17. Test both
    // orders and repeated observations, with the source wrapper still pinned.
    for candidates in [[&entry, &prior], [&prior, &entry]] {
        let fresh = driver.begin_speculative_from(Some(&parent)).unwrap();
        assert_eq!(
            driver
                .processor
                .read()
                .unwrap()
                .global_program_cache
                .read()
                .unwrap()
                .stats
                .reloads
                .load(Ordering::Relaxed),
            0
        );
        for _ in 0..3 {
            for candidate in candidates {
                assert_eq!(observe_history(&active, candidate), None, "{boundary}");
                assert!(discovery.history.lock().unwrap().is_empty());
            }
            discovery.prune();
            discovery.discard_history(); // Test-only clearing must not reenable.
        }
        driver.end_speculative(fresh);
        assert_eq!(
            global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
            metadata_before
        );
        assert_eq!(
            global.owner_bytes(RetainedOwner::ProgramCache),
            payload_before
        );
    }
    assert_eq!(prior.stats.uses.load(Ordering::Relaxed), 8);
    assert_eq!(entry.stats.uses.load(Ordering::Relaxed), 9);
    assert_eq!(prior.retention_score(), 24);
    assert_eq!(entry.retention_score(), 24);
    drop(ancestor);
    drop(entry);
    drop(prior);
    drop(active);
    drop(parent);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(global.used(), 0);
}

#[test]
fn history_suppression_serializes_with_inflight_observation_and_never_reopens() {
    use std::sync::Barrier;

    let global = Arc::new(RetainedBudget::default());
    let discovery = Discovery::new(&global).unwrap();
    let env = super::super::build_runtime(&Default::default()).0;
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let key = Pubkey::new_unique();
    let source = Source(BTreeMap::from([(key, (account(), 7))]));
    let entry = load(&source, &key, &env, &active);
    set_usage(&entry, 8, 20);
    let metadata_before = global.owner_bytes(RetainedOwner::ProgramCacheMetadata);
    assert_eq!(observe_history(&active, &entry), Some(24));
    let start = Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let start = &start;
            let active = &active;
            let entry = &entry;
            scope.spawn(move || {
                start.wait();
                for _ in 0..64 {
                    // An observation preceding suppression may return its native
                    // score. Those following it must fall back, never repopulate.
                    let score = observe_history(active, entry);
                    assert!(score.is_none() || score == Some(24));
                }
            });
        }
        start.wait();
        discovery.suppress_history();
        assert!(discovery.history.lock().unwrap().is_empty());
        for _ in 0..64 {
            assert_eq!(observe_history(&active, &entry), None);
        }
    });
    discovery.prune();
    discovery.discard_history();
    assert_eq!(observe_history(&active, &entry), None);
    assert_eq!(
        global.owner_bytes(RetainedOwner::ProgramCacheMetadata),
        metadata_before
    );
    assert!(discovery.history.lock().unwrap().is_empty());
    drop(entry);
    drop(active);
    // A fresh loader scope and a genuinely fresh entry still cannot resurrect
    // history. Only a newly constructed Discovery (driver restart) can do so.
    let active = ActiveReuse::new(discovery.clone(), global.clone()).unwrap();
    let entry = load(&source, &key, &env, &active);
    set_usage(&entry, 1, 21);
    assert_eq!(observe_history(&active, &entry), None);
    let restarted = Discovery::new(&global).unwrap();
    let fresh = ActiveReuse::new(restarted.clone(), global.clone()).unwrap();
    let fresh_entry = load(&source, &key, &env, &fresh);
    set_usage(&fresh_entry, 1, 21);
    assert_eq!(observe_history(&fresh, &fresh_entry), Some(22));
    drop(fresh_entry);
    drop(fresh);
    drop(restarted);
    drop(entry);
    drop(active);
    drop(discovery);
    assert_eq!(global.used(), 0);
}

#[test]
fn history_refusal_preserves_production_native_selection_and_loading_fences() {
    let (driver, stakes, worker, dir) = super::super::tests::bare_stake_cache_test_driver();
    let global = driver.store.retention_budget();
    let discovery = driver.compiled_discovery.as_ref().unwrap();
    let parent = driver.pin_current_bank().unwrap();
    let snapshot = driver.begin_speculative_from(Some(&parent)).unwrap();
    let env = parent.state.runtime_environment.clone();
    let keys = [Pubkey::new_unique(), Pubkey::new_unique()];
    let source = Source(keys.map(|key| (key, (account(), 7))).into());
    let entries = {
        let active = driver.active_compiled_reuse.read().unwrap();
        let active = active.as_ref().unwrap();
        keys.map(|key| load(&source, &key, &env, active))
    };
    set_usage(&entries[0], 1, 20);
    set_usage(&entries[1], 8, 20);
    {
        let processor = driver.processor.read().unwrap();
        let mut cache = processor.global_program_cache.write().unwrap();
        for (key, entry) in keys.iter().zip(&entries) {
            assert!(!cache.assign_program(&env, *key, 7, entry.clone()));
        }
    }
    let pressure = discovery
        .budget
        .reserve(
            RetainedOwner::ProgramCacheMetadata
                .cache_quota(global.limit())
                .unwrap()
                / 32
                - discovery.budget.used(),
        )
        .unwrap();
    let freeze = |slot| {
        driver
            .retain_program_cache(
                &parent,
                super::super::StatusBankId {
                    slot,
                    block_id: solana_hash::Hash::new_unique(),
                },
                solana_hash::Hash::new_unique(),
            )
            .unwrap()
    };
    let all = freeze(20).unwrap();
    let bytes = all.entries[0].1.upgrade().unwrap()._charge.bytes();
    assert_eq!(all.entries.len(), 2);
    assert!(discovery.history.lock().unwrap().is_empty());
    drop(all);
    // Both real entries remain leased by this processor. Exhaust NEW payload
    // admission; history refusal must still preserve their native eligibility.
    let payload = global
        .reserve_as(
            RetainedOwner::ProgramCache,
            global.cache_quota(RetainedOwner::ProgramCache).unwrap() - 2 * bytes,
        )
        .unwrap();
    let selected = freeze(20).unwrap();
    assert_eq!(selected.entries.len(), 2);
    assert!(entries[1].retention_score() > entries[0].retention_score());
    drop(selected);
    drop(payload);
    drop(pressure);
    // Once optional history can be stored, it still cannot bypass the driver's
    // eight-slot idle fence. No history record is even admitted on that path.
    assert!(freeze(29).is_none());
    assert!(discovery.history.lock().unwrap().is_empty());
    assert!(freeze(28).is_some());
    assert_eq!(discovery.history.lock().unwrap().len(), 2);
    driver.end_speculative(snapshot);
    drop(entries);
    drop(parent);
    drop(driver);
    drop(stakes);
    worker.join().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(global.used(), 0);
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

    for exact_parent_acquisition in [false, true] {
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
                driver
                    .disable_compiled_discovery
                    .store(exact_parent_acquisition, Ordering::Relaxed);
                // Exact normal private-scope initialization, but deliberately no
                // replay/freeze, canonical restoration, or end_speculative call.
                let snapshot = driver.begin_speculative_from(Some(&parent)).unwrap();
                let private_cache = {
                    let active = driver.active_compiled_reuse.read().unwrap();
                    let entry = if exact_parent_acquisition {
                        assert!(!active.as_ref().unwrap().discovery_enabled());
                        assert!(active.as_ref().unwrap().acquire(&old));
                        old.entry.clone()
                    } else {
                        load(&source, &key, &env, active.as_ref().unwrap())
                    };
                    assert!(SvmArc::ptr_eq(&entry, &old.entry));
                    assert!(Arc::ptr_eq(
                        &active.as_ref().unwrap().acquired(&entry).unwrap(),
                        &old
                    ));
                    let processor = driver.processor.read().unwrap();
                    processor
                        .epoch_boundary_preparation
                        .write()
                        .unwrap()
                        .programs_to_recompile
                        .push((key, entry.clone()));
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
                    3,
                    "wrapper, private cache and native preparation queue own entry"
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
