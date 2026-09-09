#[test]
fn reward_closeout_clean_reopen_burns_excess_without_repaying_ccc() {
    use solana_vote_program::vote_state::{
        BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE, BLS_PUBLIC_KEY_COMPRESSED_SIZE, VoteInitV2,
        VoteStateV4,
    };
    let mut fixture = Fixture::new(32);
    let collector = Pubkey::new_unique();
    fixture.accounts.insert(
        collector,
        AccountSharedData::new(1_000_000, 0, &solana_sdk_ids::system_program::id()),
    );
    for feature in [
        agave_feature_set::custom_commission_collector::id(),
        agave_feature_set::commission_rate_in_basis_points::id(),
        agave_feature_set::block_revenue_sharing::id(),
    ] {
        fixture.accounts.insert(
            feature,
            AccountSharedData::from(Account {
                lamports: 1,
                data: bincode::serialize(&solana_feature_gate_interface::state::Feature {
                    activated_at: Some(0),
                })
                .unwrap(),
                owner: solana_sdk_ids::feature::id(),
                executable: false,
                rent_epoch: 0,
            }),
        );
    }
    let mut vote = VoteStateV4::new(
        &VoteInitV2 {
            node_pubkey: fixture.node.pubkey(),
            authorized_voter: fixture.voter.pubkey(),
            authorized_withdrawer: fixture.voter.pubkey(),
            authorized_voter_bls_pubkey: [7; BLS_PUBLIC_KEY_COMPRESSED_SIZE],
            authorized_voter_bls_proof_of_possession: [0; BLS_PROOF_OF_POSSESSION_COMPRESSED_SIZE],
            inflation_rewards_commission_bps: 2500,
            block_revenue_commission_bps: 10_000,
        },
        &fixture.vote.pubkey(),
        &fixture.node.pubkey(),
        &Clock::default(),
    );
    vote.epoch_credits = vec![(0, 10, 0)];
    vote.inflation_rewards_collector = collector;
    let mut vote_account = AccountSharedData::new(
        50_000_000,
        VoteStateV4::size_of(),
        &solana_sdk_ids::vote::id(),
    );
    VoteStateV4::serialize(
        &VoteStateVersions::new_v4(vote),
        vote_account.data_as_mut_slice(),
    )
    .unwrap();
    fixture
        .accounts
        .insert(fixture.vote.pubkey(), vote_account.clone());
    fixture
        .stakes
        .vote_accounts
        .get_mut(&fixture.vote.pubkey())
        .unwrap()
        .1 = vote_account;
    let rewards_key = sysvar::epoch_rewards::id();
    let floor = solana_rent::Rent::default()
        .minimum_balance(solana_epoch_rewards::SIZE)
        .max(1);
    let excess = 917;
    fixture.accounts.insert(
        rewards_key,
        solana_account::create_account_shared_data_with_fields(
            &solana_epoch_rewards::EpochRewards::default(),
            (floor + excess, 73),
        ),
    );
    let mut lt = crate::bankhash::AccountsLtHash::from_seed([0; 1024]);
    for (key, account) in &fixture.accounts {
        lt.apply(key, None, Some(account));
    }
    for (word, bytes) in fixture
        .lt_hash
        .iter_mut()
        .zip(lt.to_bytes().as_chunks::<2>().0)
    {
        *word = u16::from_le_bytes(*bytes);
    }
    fixture.root_hash = crate::bankhash::bank_hash(
        &fixture.parent_hash,
        0,
        &fixture.last_hash,
        &lt,
        &solana_hard_forks::HardForks::default(),
        1,
        0,
    );
    fixture.write_base();
    let (mut driver, worker, _) = fixture.open();
    let mut writer = ObserverRootWriter::enable(&mut driver).unwrap();
    let base = writer.root().clone();
    let parent = fixture.execute(writer.driver(), &base, 31, vec![]);
    let root = fixture.execute(writer.driver(), &parent, 32, vec![]);
    let completed = fixture.execute(writer.driver(), &root, 33, vec![]);
    let source = fixture.execute(
        writer.driver(),
        &completed,
        34,
        vec![fixture.vote_root(&completed, 32)],
    );
    let evidence = fixture.evidence(writer.driver(), &source, 32);
    let active_account = root.accounts.get(&rewards_key).unwrap().unwrap().account;
    let active: solana_epoch_rewards::EpochRewards =
        bincode::deserialize(active_account.data()).unwrap();
    assert!(active.active);
    assert_eq!(active_account.lamports(), floor + excess);
    assert_eq!(active_account.rent_epoch(), 73);
    let commission = (u128::from(active.total_rewards) * 2500 / 10_000) as u64;
    let stake_payout = (u128::from(active.total_rewards) * 7500 / 10_000) as u64;
    assert!(commission > 0 && stake_payout > 0);
    assert_eq!(active.distributed_rewards, commission);
    let expected_collector = root.accounts.get(&collector).unwrap().unwrap().account;
    assert_eq!(expected_collector.lamports(), 1_000_000 + commission);
    let expected_rewards = completed
        .accounts
        .get(&rewards_key)
        .unwrap()
        .unwrap()
        .account;
    let inactive: solana_epoch_rewards::EpochRewards =
        bincode::deserialize(expected_rewards.data()).unwrap();
    assert!(!inactive.active);
    assert_eq!(inactive.distributed_rewards, commission + stake_payout);
    assert_ne!(
        inactive.total_rewards - inactive.distributed_rewards,
        excess
    );
    assert_eq!(expected_rewards.lamports(), floor);
    assert_eq!(expected_rewards.rent_epoch(), 73);
    let expected_cap = completed.bank_snapshot().unwrap().capitalization();
    assert_eq!(
        expected_cap,
        root.bank_snapshot().unwrap().capitalization() + stake_payout - excess
    );
    let stake_key = fixture.stakes.stake_delegations[0].0;
    let expected_stake = completed.accounts.get(&stake_key).unwrap().unwrap().account;
    assert_eq!(
        expected_stake.lamports(),
        fixture.accounts[&stake_key].lamports() + stake_payout
    );
    let expected_hash = completed.hash;
    let root_hash = root.hash;
    assert!(
        writer
            .apply_root(
                &root,
                &source,
                &[parent.clone(), completed.clone()],
                &evidence
            )
            .unwrap()
    );
    fixture.assert_root_accounts_hash(writer.driver());
    let root_cap = writer.driver().capitalization();
    writer.finish().unwrap();
    drop((base, parent, root, completed, source));
    Fixture::persist_clean_shutdown(driver, worker);
    assert!(!fixture.dir.join("db/delta/dirty").exists());

    let (mut resumed, resumed_worker, _) = fixture.open();
    assert_eq!(resumed.store.base().checkpoint_slot(), Some(32));
    assert_eq!(resumed.chain_head(), (32, root_hash));
    assert_eq!(resumed.capitalization(), root_cap);
    assert_eq!(
        resumed.store.get(&rewards_key).unwrap().unwrap().account,
        active_account
    );
    assert_eq!(
        resumed.store.get(&collector).unwrap().unwrap().account,
        expected_collector
    );
    fixture.assert_root_accounts_hash(&resumed);
    let continued = fixture.execute(&resumed, &resumed.pin_current_bank().unwrap(), 33, vec![]);
    assert_eq!(continued.hash, expected_hash);
    assert_eq!(
        continued.bank_snapshot().unwrap().capitalization(),
        expected_cap
    );
    assert_eq!(
        continued
            .accounts
            .get(&rewards_key)
            .unwrap()
            .unwrap()
            .account,
        expected_rewards
    );
    assert_eq!(
        continued.accounts.get(&stake_key).unwrap().unwrap().account,
        expected_stake
    );
    assert_eq!(
        continued.accounts.get(&collector).unwrap().unwrap().account,
        expected_collector
    );
    ObserverRootWriter::enable(&mut resumed)
        .unwrap()
        .finish()
        .unwrap();
    drop(continued);
    drop(resumed);
    resumed_worker.join().unwrap();
}
