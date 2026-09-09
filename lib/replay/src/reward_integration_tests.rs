mod reward_integration {
    use super::*;

    fn install_plan(driver: &TestDriver, total: u64, partitions: usize, start: u64) {
        *driver.branch.reward_status.lock().unwrap() =
            rewards::RewardStatus::Active(rewards::ActiveRewards {
                plan: Arc::new(rewards::RewardPlan {
                    distribution_starting_block_height: start,
                    parent_blockhash: Hash::default(),
                    num_partitions: partitions,
                    all_stake_rewards: vec![],
                    partitions: std::sync::OnceLock::new(),
                    total_points: 0,
                    total_rewards: total,
                    retention: Mutex::default(),
                }),
                distributed_rewards: 0,
            });
    }

    fn reward_account(total: u64, partitions: u64, start: u64, balance: u64) -> AccountSharedData {
        solana_account::create_account_shared_data_with_fields(
            &EpochRewards {
                distribution_starting_block_height: start,
                num_partitions: partitions,
                total_rewards: total,
                active: true,
                ..EpochRewards::default()
            },
            (balance, 73),
        )
    }

    #[test]
    fn reward_creation_uses_current_fields_and_accounts_for_rent_once() {
        for existing in [false, true] {
            for balance in [1, 100_000_000] {
                let (driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
                    EpochSchedule::default(),
                    0,
                    &[agave_feature_set::block_revenue_sharing::id()],
                );
                driver.prepare_slot(2, 1).unwrap();
                let id = sysvar::epoch_rewards::id();
                if existing {
                    driver
                        .store_sysvar_account(2, id, reward_account(42, 1, 1, balance))
                        .unwrap();
                }
                let before = driver.capitalization();
                driver
                    .begin_partitioned_rewards(0, 2, &cache.vote_accounts())
                    .unwrap();
                let account = driver.active_view(&id, 2).unwrap().unwrap().account;
                let expected = driver
                    .epoch_ctx()
                    .rent
                    .minimum_balance(solana_epoch_rewards::SIZE)
                    .max(1)
                    .max(if existing { balance } else { 0 });
                assert_eq!(account.lamports(), expected);
                assert_eq!(
                    account.rent_epoch(),
                    if existing {
                        73
                    } else {
                        solana_clock::INITIAL_RENT_EPOCH
                    }
                );
                assert_eq!(
                    driver.capitalization(),
                    before + expected - if existing { balance } else { 0 }
                );
                let value: EpochRewards = bincode::deserialize(account.data()).unwrap();
                assert!(value.active);
                assert_eq!(value.total_rewards, 0);
                assert_eq!(value.distributed_rewards, 0);
                drop(driver);
                drop(cache);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[test]
    fn reward_late_closeout_defaults_missing_and_corrupt_current_data() {
        for feature in [false, true] {
            for missing in [false, true] {
                let features = if feature {
                    vec![agave_feature_set::block_revenue_sharing::id()]
                } else {
                    vec![]
                };
                let (driver, cache, worker, dir) =
                    stake_cache_test_driver_with_inputs(EpochSchedule::default(), 0, &features);
                driver.prepare_slot(2, 1).unwrap();
                let id = sysvar::epoch_rewards::id();
                let floor = driver
                    .epoch_ctx()
                    .rent
                    .minimum_balance(solana_epoch_rewards::SIZE)
                    .max(1);
                if !missing {
                    let mut account = reward_account(42, 1, 1, floor + 917);
                    account.set_data_from_slice(&[255]);
                    driver.store_sysvar_account(2, id, account).unwrap();
                }
                install_plan(&driver, 42, 1, 1);
                driver.branch.block_height.store(2, Ordering::Relaxed);
                let before = driver.capitalization();
                driver.distribute_partitioned_epoch_rewards(2).unwrap();
                let account = driver.active_view(&id, 2).unwrap().unwrap().account;
                let value: EpochRewards = bincode::deserialize(account.data()).unwrap();
                assert_eq!(value, EpochRewards::default());
                let expected = if missing || feature {
                    floor
                } else {
                    floor + 917
                };
                assert_eq!(account.lamports(), expected);
                assert_eq!(
                    account.rent_epoch(),
                    if missing {
                        solana_clock::INITIAL_RENT_EPOCH
                    } else {
                        73
                    }
                );
                assert_eq!(
                    driver.capitalization(),
                    before.wrapping_add(expected.wrapping_sub(if missing {
                        0
                    } else {
                        floor + 917
                    }))
                );
                drop(driver);
                drop(cache);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[test]
    fn reward_closeout_current_balance_and_capitalization_matrix() {
        // Pool remainder is deliberately unrelated to account excess. Include
        // zero-payout plans, below-rent topups, and zero-rent's one-lamport floor.
        for feature in [false, true] {
            for rent in [Rent::default(), Rent::free()] {
                let floor = rent.minimum_balance(solana_epoch_rewards::SIZE).max(1);
                for balance in [1, floor, floor + 917] {
                    for total in [0, 12345] {
                        let features = if feature {
                            vec![agave_feature_set::block_revenue_sharing::id()]
                        } else {
                            vec![]
                        };
                        let (driver, cache, worker, dir) = stake_cache_test_driver_with_rent(
                            EpochSchedule::default(),
                            0,
                            &features,
                            Rent::default(),
                        );
                        Arc::get_mut(&mut driver.epoch.write().unwrap())
                            .unwrap()
                            .rent = rent.clone();
                        driver.prepare_slot(2, 1).unwrap();
                        let id = sysvar::epoch_rewards::id();
                        driver
                            .store_sysvar_account(2, id, reward_account(total, 1, 1, balance))
                            .unwrap();
                        install_plan(&driver, total, 1, 1);
                        let before = driver.capitalization();
                        driver.distribute_partitioned_epoch_rewards(2).unwrap();
                        let account = driver.active_view(&id, 2).unwrap().unwrap().account;
                        let expected = if feature { floor } else { floor.max(balance) };
                        assert_eq!(account.lamports(), expected);
                        assert_eq!(account.rent_epoch(), 73);
                        assert_eq!(account.owner(), &sysvar::id());
                        assert!(!account.executable());
                        assert_eq!(
                            driver.capitalization(),
                            before.wrapping_add(expected.wrapping_sub(balance))
                        );
                        let value: EpochRewards = bincode::deserialize(account.data()).unwrap();
                        assert!(!value.active);
                        assert_eq!(value.total_rewards, total);
                        assert_eq!(value.distributed_rewards, 0);
                        assert!(matches!(
                            *driver.branch.reward_status.lock().unwrap(),
                            rewards::RewardStatus::Inactive
                        ));
                        // Inactive serialization itself is not a closeout operation.
                        let mut funded = account.clone();
                        funded.set_lamports(expected + 71);
                        driver.store_sysvar_account(2, id, funded).unwrap();
                        assert_eq!(
                            driver.build_epoch_rewards_account(&value).lamports(),
                            expected + 71
                        );
                        drop(driver);
                        drop(cache);
                        worker.join().unwrap();
                        std::fs::remove_dir_all(dir).unwrap();
                    }
                }
            }
        }
    }

    #[test]
    fn reward_intermediate_issuance_burn_and_intervening_funding_are_separate() {
        let (driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
            EpochSchedule::default(),
            0,
            &[agave_feature_set::block_revenue_sharing::id()],
        );
        driver.prepare_slot(2, 1).unwrap();
        let id = sysvar::epoch_rewards::id();
        let floor = driver
            .epoch_ctx()
            .rent
            .minimum_balance(solana_epoch_rewards::SIZE)
            .max(1);
        driver
            .store_sysvar_account(2, id, reward_account(1000, 2, 1, floor + 917))
            .unwrap();
        install_plan(&driver, 1000, 2, 1);
        let stake_key = Pubkey::new_unique();
        let stake_account = test_stake_account(Pubkey::new_unique());
        let StakeStateV2::Stake(_, mut stake, _) =
            bincode::deserialize(stake_account.data()).unwrap()
        else {
            unreachable!()
        };
        stake.delegation.stake += 11;
        driver
            .apply_writes(2, vec![(stake_key, stake_account.clone())], None)
            .unwrap();
        {
            let mut guard = driver.branch.reward_status.lock().unwrap();
            let rewards::RewardStatus::Active(active) = &mut *guard else {
                unreachable!()
            };
            let plan = Arc::get_mut(&mut active.plan).unwrap();
            plan.all_stake_rewards = vec![
                rewards::StakeRewardItem {
                    stake_pubkey: stake_key,
                    new_stake: stake,
                    stake_reward: 11,
                    commission_bps: Some(0),
                },
                rewards::StakeRewardItem {
                    stake_pubkey: Pubkey::new_unique(),
                    new_stake: stake,
                    stake_reward: 17,
                    commission_bps: Some(0),
                },
            ];
            plan.partitions.set(vec![vec![0, 1], vec![]]).unwrap();
        }
        let before = driver.capitalization();
        driver.distribute_partitioned_epoch_rewards(2).unwrap();
        let mut account = driver.active_view(&id, 2).unwrap().unwrap().account;
        assert_eq!(account.lamports(), floor + 917);
        let value: EpochRewards = bincode::deserialize(account.data()).unwrap();
        assert!(value.active);
        assert_eq!(value.distributed_rewards, 28);
        assert_eq!(driver.capitalization(), before + 11);
        assert_eq!(
            driver
                .active_view(&stake_key, 2)
                .unwrap()
                .unwrap()
                .account
                .lamports(),
            stake_account.lamports() + 11
        );
        // Model account funding between partitions; closeout must reload it.
        account.set_lamports(account.lamports() + 83);
        account.set_rent_epoch(91);
        driver.store_sysvar_account(2, id, account).unwrap();
        let funded_cap = driver.capitalization();
        driver.branch.block_height.store(1, Ordering::Relaxed);
        driver.distribute_partitioned_epoch_rewards(2).unwrap();
        let account = driver.active_view(&id, 2).unwrap().unwrap().account;
        let value: EpochRewards = bincode::deserialize(account.data()).unwrap();
        assert!(!value.active);
        assert_eq!(value.total_rewards - value.distributed_rewards, 972);
        assert_eq!(account.lamports(), floor);
        assert_eq!(account.rent_epoch(), 91);
        assert_eq!(driver.capitalization(), funded_cap - 1000);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reward_distribution_rejects_missing_corrupt_inactive_and_overdistributed_sysvars() {
        for kind in 0..5 {
            let (driver, cache, worker, dir) = stake_cache_test_driver();
            driver.prepare_slot(2, 1).unwrap();
            let id = sysvar::epoch_rewards::id();
            if kind != 0 {
                let mut account = reward_account(10, 1, 1, 1_000_000);
                if kind == 1 {
                    account.set_data_from_slice(&[255]);
                } else if kind == 2 || kind == 3 {
                    let mut value: EpochRewards = bincode::deserialize(account.data()).unwrap();
                    if kind == 2 {
                        value.active = false;
                    } else {
                        value.distributed_rewards = 11;
                    }
                    account = solana_account::create_account_shared_data_with_fields(
                        &value,
                        (1_000_000, 73),
                    );
                }
                driver.store_sysvar_account(2, id, account).unwrap();
            }
            install_plan(&driver, 10, 1, 1);
            if kind == 4 {
                let mut guard = driver.branch.reward_status.lock().unwrap();
                let rewards::RewardStatus::Active(active) = &mut *guard else {
                    unreachable!()
                };
                active.distributed_rewards = 11;
            }
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver.distribute_partitioned_epoch_rewards(2).unwrap();
                }))
                .is_err(),
                "invalid sysvar/plan kind {kind} survived"
            );
            drop(driver);
            drop(cache);
            worker.join().unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn reward_closeout_retained_siblings_preserve_parent_and_hash_net_writes() {
        let (driver, cache, worker, dir) = stake_cache_test_driver_with_inputs(
            EpochSchedule::default(),
            0,
            &[agave_feature_set::block_revenue_sharing::id()],
        );
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        driver.prepare_slot(2, 1).unwrap();
        let id = sysvar::epoch_rewards::id();
        let floor = driver
            .epoch_ctx()
            .rent
            .minimum_balance(solana_epoch_rewards::SIZE)
            .max(1);
        let initial = reward_account(12345, 1, 2, floor + 917);
        driver.store_sysvar_account(2, id, initial.clone()).unwrap();
        install_plan(&driver, 12345, 1, 2);
        let hash = driver
            .finalize_slot(2, 1, Hash::new_unique(), &pool)
            .unwrap();
        driver.promote_scratch(2).unwrap();
        driver.set_slot(2);
        driver.note_canonical_block(driver.completed_metadata(), hash);
        let parent = driver.retained_canonical_parent().unwrap().unwrap();
        let before = driver.shutdown_checkpoint(2);
        let blockhash = Hash::new_unique();
        let execute = || {
            driver
                .with_retained_parent(
                    &parent,
                    CompletedSlotVersion {
                        slot: 3,
                        parent_slot: 2,
                        parent_block_id: parent.id.block_id,
                        block_id: Hash::new_unique(),
                        version_tag: Hash::new_unique(),
                    },
                    || -> Result<_, OverlayError> {
                        driver.prepare_slot(3, 2)?;
                        let account = driver.active_view(&id, 3)?.unwrap().account;
                        assert_eq!(account.lamports(), floor);
                        assert_eq!(account.rent_epoch(), 73);
                        {
                            let bh = lock_recover(&driver.branch.bankhash);
                            assert_eq!(bh.slot_initial[&id], Some(initial.clone()));
                            assert_eq!(bh.slot_final[&id], account);
                        }
                        let hash = driver.finalize_slot(3, 2, blockhash, &pool)?;
                        let keys = lock_recover(&driver.branch.bankhash).touched.clone();
                        let mut expected = parent.state.accumulator.clone();
                        let mut expected_cap = parent.state.capitalization;
                        for key in keys {
                            let account = driver.active_view(&key, 3)?.unwrap().account;
                            let old = parent.accounts.get(&key)?.map(|entry| entry.account);
                            expected.apply(&key, old.as_ref(), Some(&account));
                            expected_cap = expected_cap.wrapping_add(
                                account
                                    .lamports()
                                    .wrapping_sub(old.as_ref().map_or(0, |a| a.lamports())),
                            );
                        }
                        assert_eq!(driver.capitalization(), expected_cap);
                        assert_eq!(expected_cap, parent.state.capitalization - 917);
                        assert_eq!(
                            lock_recover(&driver.branch.bankhash).accumulator.to_bytes(),
                            expected.to_bytes()
                        );
                        Ok(hash)
                    },
                )
                .unwrap()
                .unwrap()
        };
        let first = execute();
        let first_bank = first.bank.unwrap();
        let second = execute();
        let second_bank = second.bank.unwrap();
        assert_eq!(first.outcome, second.outcome);
        assert_eq!(
            first_bank.state.accumulator.to_bytes(),
            second_bank.state.accumulator.to_bytes()
        );
        assert_eq!(
            first_bank.state.capitalization,
            second_bank.state.capitalization
        );
        assert!(matches!(
            first_bank.state.rewards,
            rewards::RewardStatus::Inactive
        ));
        assert!(matches!(
            second_bank.state.rewards,
            rewards::RewardStatus::Inactive
        ));
        assert!(matches!(
            parent.state.rewards,
            rewards::RewardStatus::Active(_)
        ));
        assert_eq!(parent.accounts.get(&id).unwrap().unwrap().account, initial);
        assert_eq!(driver.store.get(&id).unwrap().unwrap().account, initial);
        assert_eq!(driver.shutdown_checkpoint(2).sections, before.sections);
        assert_eq!(driver.shutdown_checkpoint(2).lt_hash, before.lt_hash);
        drop(first_bank);
        drop(second_bank);
        drop(parent);
        drop(driver);
        drop(cache);
        worker.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reward_fresh_optional_commission_maps_and_current_collectors() {
        use solana_vote_program::vote_state::{
            BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteInit,
            VoteInitV2, VoteStateV3, VoteStateVersions,
        };
        // Oldest absent -> second, both absent -> live, present missing entry ->
        // second, oldest wins, delay off -> live, and malformed-present fatal.
        for bps in [false, true] {
            for case in 0..7 {
                let voter = Pubkey::new_unique();
                let current_collector = Pubkey::new_unique();
                let historical_collector = Pubkey::new_unique();
                let encode = |rate: u16, collector| {
                    if bps {
                        let mut state = VoteStateV4::new(
                            &VoteInitV2 {
                                node_pubkey: voter,
                                authorized_voter: voter,
                                authorized_withdrawer: voter,
                                authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
                                authorized_voter_bls_proof_of_possession: [0;
                                    BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
                                inflation_rewards_commission_bps: rate,
                                block_revenue_commission_bps: 10_000,
                            },
                            &voter,
                            &voter,
                            &Clock::default(),
                        );
                        state.epoch_credits = vec![(0, 100, 0)];
                        state.inflation_rewards_collector = collector;
                        let mut account = AccountSharedData::new(
                            100_000_000,
                            VoteStateV4::size_of(),
                            &solana_vote_program::id(),
                        );
                        VoteStateV4::serialize(
                            &VoteStateVersions::new_v4(state),
                            account.data_as_mut_slice(),
                        )
                        .unwrap();
                        account
                    } else {
                        let mut state = VoteStateV3::new(
                            &VoteInit {
                                node_pubkey: voter,
                                authorized_voter: voter,
                                authorized_withdrawer: voter,
                                commission: (rate / 100) as u8,
                            },
                            &Clock::default(),
                        );
                        state.epoch_credits = vec![(0, 100, 0)];
                        let mut account = AccountSharedData::new(
                            100_000_000,
                            VoteStateV3::size_of(),
                            &solana_vote_program::id(),
                        );
                        VoteStateV3::serialize(
                            &VoteStateVersions::new_v3(state),
                            account.data_as_mut_slice(),
                        )
                        .unwrap();
                        account
                    }
                };
                let mut features = vec![];
                if case != 4 && case != 6 {
                    features.push(agave_feature_set::delay_commission_updates::id());
                }
                if bps {
                    features.extend([
                        agave_feature_set::commission_rate_in_basis_points::id(),
                        agave_feature_set::custom_commission_collector::id(),
                    ]);
                }
                let (driver, cache, worker, dir) =
                    stake_cache_test_driver_with_inputs(EpochSchedule::default(), 0, &features);
                let live_rate = if bps { 7137 } else { 7000 };
                let second_rate = if bps { 4321 } else { 4000 };
                let oldest_rate = if bps { 2123 } else { 2000 };
                let live = encode(live_rate, current_collector);
                driver
                    .apply_writes(
                        1,
                        vec![
                            (voter, live.clone()),
                            (Pubkey::new_unique(), test_stake_account(voter)),
                            (
                                current_collector,
                                AccountSharedData::new(
                                    1_000_000,
                                    0,
                                    &solana_sdk_ids::system_program::id(),
                                ),
                            ),
                        ],
                        None,
                    )
                    .unwrap();
                {
                    let mut epoch = driver.epoch.write().unwrap();
                    let epoch = Arc::get_mut(&mut epoch).unwrap();
                    let context = epoch.bank_stakes.clone();
                    let map = Arc::make_mut(&mut epoch.frozen_epochs);
                    let mut insert = |epoch, rows| {
                        map.insert(
                            epoch,
                            Arc::new(BranchEpoch {
                                context: context.clone(),
                                vote_accounts: rows,
                                generated_at: None,
                                published: AtomicBool::new(true),
                            }),
                        );
                    };
                    if case != 1 {
                        insert(
                            3,
                            HashMap::from([(
                                voter,
                                (42, encode(second_rate, historical_collector)),
                            )]),
                        );
                    }
                    // A skipped-whole-epoch decoy: current epoch is 3, NOT 0+1.
                    insert(
                        1,
                        HashMap::from([(voter, (42, encode(9000, historical_collector)))]),
                    );
                    if case >= 2 {
                        let account = if case >= 5 {
                            AccountSharedData::new(1, 1, &solana_vote_program::id())
                        } else {
                            encode(oldest_rate, historical_collector)
                        };
                        insert(
                            0,
                            HashMap::from([(
                                if case == 2 {
                                    Pubkey::new_unique()
                                } else {
                                    voter
                                },
                                (42, account),
                            )]),
                        );
                    }
                }
                driver
                    .branch
                    .capitalization
                    .store(1_000_000_000_000_000, Ordering::Relaxed);
                let votes = cache.vote_accounts();
                let boundary = driver.epoch_schedule.get_first_slot_in_epoch(3);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    driver
                        .begin_partitioned_rewards(0, boundary, &votes)
                        .unwrap()
                }));
                if case == 5 {
                    assert!(
                        result.is_err(),
                        "malformed-present frozen vote must be fatal"
                    );
                } else {
                    result.unwrap();
                    let value: EpochRewards = bincode::deserialize(
                        driver
                            .active_view(&sysvar::epoch_rewards::id(), boundary)
                            .unwrap()
                            .unwrap()
                            .account
                            .data(),
                    )
                    .unwrap();
                    let rate = u128::from(match case {
                        0 | 2 => second_rate,
                        3 => oldest_rate,
                        _ => live_rate,
                    });
                    let expected_commission =
                        (u128::from(value.total_rewards) * rate / 10_000) as u64;
                    assert!(expected_commission > 0);
                    assert_eq!(
                        value.distributed_rewards, expected_commission,
                        "bps={bps} case={case}"
                    );
                    let guard = driver.branch.reward_status.lock().unwrap();
                    let rewards::RewardStatus::Active(active) = &*guard else {
                        unreachable!()
                    };
                    assert_eq!(active.all_stake_rewards.len(), 1);
                    assert_eq!(
                        active.all_stake_rewards[0].commission_bps,
                        (!bps).then_some(rate as u16)
                    );
                    assert_eq!(
                        active.all_stake_rewards[0].stake_reward,
                        (u128::from(value.total_rewards) * (10_000 - rate) / 10_000) as u64
                    );
                    let collector = if bps { current_collector } else { voter };
                    let balance = if bps { 1_000_000 } else { live.lamports() };
                    assert_eq!(
                        driver
                            .active_view(&collector, boundary)
                            .unwrap()
                            .unwrap()
                            .account
                            .lamports(),
                        balance + expected_commission
                    );
                    assert!(
                        driver
                            .active_view(&historical_collector, boundary)
                            .unwrap()
                            .is_none()
                    );
                    assert_eq!(
                        driver.capitalization(),
                        1_000_000_000_000_000
                            + expected_commission
                            + driver
                                .epoch_ctx()
                                .rent
                                .minimum_balance(solana_epoch_rewards::SIZE)
                                .max(1)
                    );
                }
                drop(driver);
                drop(cache);
                worker.join().unwrap();
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }
}
