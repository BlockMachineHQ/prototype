//! Compile the production replay module against the paired external-backend
//! revision. The ordinary bm-replay build also compiles it at the production pin.
#[path = "../../../lib/replay/src/native.rs"]
mod native_replay;

use agave_feature_set::FeatureSet;
use bm_native_store::View;
use native_replay::{FrozenBankIdentity, NativeReplay, NativeReplayError, ReplayNotifications};
use rayon::{ThreadPool, ThreadPoolBuilder};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_accounts_db::{
    accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING, external_backend::ExternalAccountBackend,
    partitioned_rewards::PartitionedEpochRewardsConfig,
};
use solana_cluster_type::ClusterType;
use solana_entry::entry::Entry;
use solana_fee_calculator::FeeRateGovernor;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_ledger::{
    blockstore::Blockstore,
    blockstore_processor::{
        ConfirmationProgress, ProcessOptions, TransactionStatusMessage, TransactionStatusSender,
        process_single_slot,
    },
    entry_notifier_service::EntryNotifierSender,
    shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder},
};
use solana_pubkey::Pubkey;
use solana_rent::Rent;
use solana_runtime::{
    bank::Bank,
    bank_forks::BankForks,
    genesis_utils::{bootstrap_validator_stake_lamports, create_genesis_config_with_leader_ex},
    installed_scheduler_pool::InstalledSchedulerPoolArc,
    vote_sender_types::{ReplayVoteMessage, ReplayVoteSender},
};
use solana_signer::Signer;
use solana_svm_timings::ExecuteTimings;
use solana_transaction::Transaction;
use solana_unified_scheduler_pool::DefaultSchedulerPool;
use std::{num::NonZeroUsize, sync::Arc};

const SHRED_VERSION: u16 = 17;

#[derive(Clone, Default)]
struct Notifications {
    transactions: Option<TransactionStatusSender>,
    entries: Option<EntryNotifierSender>,
    votes: Option<ReplayVoteSender>,
}

struct Fixture {
    genesis: solana_genesis_config::GenesisConfig,
    replay: NativeReplay,
    control: Arc<std::sync::RwLock<BankForks>>,
    ledger: Blockstore,
    view: Arc<View>,
    pool: ThreadPool,
    mint: Keypair,
    leader: Keypair,
    vote: Keypair,
    recipient: Pubkey,
    notifications: Notifications,
    scheduled: bool,
    // Drop Banks, mapped account storage and RocksDB before removing files.
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(max_banks: usize) -> Self {
        Self::with_dir(max_banks, tempfile::tempdir().unwrap())
    }

    fn with_dir(max_banks: usize, dir: tempfile::TempDir) -> Self {
        Self::configured(max_banks, dir, None, Notifications::default())
    }

    fn configured(
        max_banks: usize,
        dir: tempfile::TempDir,
        scheduler: Option<InstalledSchedulerPoolArc>,
        notifications: Notifications,
    ) -> Self {
        let mint = solana_keypair::keypair_from_seed(&[1; 32]).unwrap();
        let vote = solana_keypair::keypair_from_seed(&[2; 32]).unwrap();
        let leader = solana_keypair::keypair_from_seed(&[3; 32]).unwrap();
        let bls = solana_bls_signatures::keypair::Keypair::derive_from_signer(
            &vote,
            agave_votor_messages::consensus_message::BLS_KEYPAIR_DERIVE_SEED,
        )
        .unwrap();
        let mut features = FeatureSet::all_enabled();
        features.deactivate(&agave_feature_set::alpenglow::id());
        let mut genesis = create_genesis_config_with_leader_ex(
            10_000_000_000,
            &mint.pubkey(),
            &leader.pubkey(),
            &vote.pubkey(),
            &Pubkey::from([4; 32]),
            Some(bls.public.to_bytes_compressed()),
            bootstrap_validator_stake_lamports(),
            890_880,
            FeeRateGovernor::new(5_000, 10_000),
            Rent::free(),
            ClusterType::Development,
            &features,
            vec![],
        );
        genesis.creation_time = 1_700_000_000;
        genesis.ticks_per_slot = 4;
        genesis.poh_config.hashes_per_tick = Some(64);
        let view = View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap();
        let external = Bank::new_from_genesis_with_external_backend(
            &genesis,
            Arc::default(),
            view.clone(),
            PartitionedEpochRewardsConfig::default(),
        );
        let control = Bank::new_from_genesis(
            &genesis,
            Arc::default(),
            vec![],
            None,
            ACCOUNTS_DB_CONFIG_FOR_TESTING,
            None,
            None,
            Arc::default(),
            None,
            None,
        );
        let recipient = Pubkey::from([5; 32]);
        for bank in [&external, &control] {
            bank.store_account(
                &recipient,
                &AccountSharedData::new(1_000_000, 0, &solana_system_interface::program::id()),
            );
            bank.freeze();
        }
        assert_eq!(external.hash(), control.hash());
        let scheduled = scheduler.is_some();
        let limit = NonZeroUsize::new(max_banks).unwrap();
        let replay = match scheduler {
            Some(pool) => NativeReplay::from_root_with_scheduler(external, limit, pool),
            None => NativeReplay::from_root(external, limit),
        }
        .unwrap();
        // Consensus observes this same native BankForks, not a second registry
        // with independently reconstructed root state.
        assert_eq!(
            replay.bank_forks().read().unwrap().root_bank().hash(),
            control.hash()
        );
        Self {
            genesis,
            replay,
            control: BankForks::new_rw_arc(control),
            ledger: Blockstore::open(&dir.path().join("ledger")).unwrap(),
            view,
            pool: ThreadPoolBuilder::new().num_threads(2).build().unwrap(),
            mint,
            leader,
            vote,
            recipient,
            notifications,
            scheduled,
            _dir: dir,
        }
    }

    fn child(&self, parent: u64, slot: u64) -> Bank {
        let parent = self.control.read().unwrap().get(parent).unwrap();
        Bank::new_from_parent(parent.clone(), *parent.leader(), slot)
    }

    fn transfer(&self, parent: u64, lamports: u64) -> Transaction {
        solana_system_transaction::transfer(
            &self.mint,
            &self.recipient,
            lamports,
            self.replay.bank(parent).unwrap().last_blockhash(),
        )
    }

    fn install(&self, child: &Bank, entries: &[Entry], full: bool, wrong_chain: bool) {
        let parent_id = if wrong_chain {
            Hash::new_unique()
        } else {
            self.ledger
                .get_last_shred_merkle_root(child.parent_slot())
                .unwrap()
                .unwrap_or_default() // fixture genesis has no shreds
        };
        let shreds: Vec<_> = Shredder::new(child.slot(), child.parent_slot(), 0, SHRED_VERSION)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &self.leader,
                entries,
                full,
                parent_id,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .filter(Shred::is_data)
            .collect();
        // Locally generated fixture shreds. This convenience insertion is not
        // production ingress admission or evidence of signature verification.
        self.ledger.insert_shreds(shreds, None, true).unwrap();
    }

    fn replay(&mut self, slot: u64) -> Result<native_replay::ReplayedSlot, NativeReplayError> {
        let leader = *self.replay.bank(self.replay.root()).unwrap().leader();
        if self.notifications.transactions.is_none()
            && self.notifications.entries.is_none()
            && self.notifications.votes.is_none()
        {
            return self.replay.replay_slot(
                &self.ledger,
                slot,
                leader,
                SHRED_VERSION,
                &self.pool,
                Some(16 * 1024),
            );
        }
        self.replay.replay_slot_with_notifications(
            &self.ledger,
            slot,
            leader,
            SHRED_VERSION,
            &self.pool,
            Some(16 * 1024),
            ReplayNotifications {
                transactions: self.notifications.transactions.as_ref(),
                entries: self.notifications.entries.as_ref(),
                votes: self.notifications.votes.as_ref(),
            },
        )
    }

    fn compare(&mut self, child: Bank, transactions: Vec<Transaction>) -> Arc<Bank> {
        let entries = entries(&child, transactions.clone());
        self.install(&child, &entries, true, false);
        let slot = child.slot();
        let mut progress = ConfirmationProgress::new(child.last_blockhash());
        let native = self.control.write().unwrap().insert_from_ledger(child);
        // Independent control invokes the native production caller directly.
        process_single_slot(
            &self.ledger,
            &native,
            SHRED_VERSION,
            &self.pool,
            &ProcessOptions {
                run_verification: true,
                ..ProcessOptions::default()
            },
            &mut progress,
            None,
            None,
            None,
            &mut ExecuteTimings::default(),
            &self.control.read().unwrap().migration_status(),
        )
        .unwrap();
        let replayed = self.replay(slot).unwrap();
        assert_eq!(replayed.used_scheduler, self.scheduled);
        assert_eq!(replayed.progress.num_entries, progress.num_entries);
        assert_eq!(replayed.progress.num_txs, transactions.len());
        assert_eq!(replayed.progress.num_shreds, progress.num_shreds);
        assert_eq!(replayed.progress.last_entry, progress.last_entry);
        assert_eq!(replayed.progress.tick_hash_count, progress.tick_hash_count);
        let _timings = replayed.timings;
        let external = replayed.bank;
        assert!(external.is_complete() && external.is_frozen());
        assert_eq!(external.hash(), native.hash());
        assert_eq!(external.block_id(), native.block_id());
        assert_eq!(external.last_blockhash(), native.last_blockhash());
        assert_eq!(external.tick_height(), native.tick_height());
        assert_eq!(external.capitalization(), native.capitalization());
        assert_eq!(
            external.load_accounts_data_size(),
            native.load_accounts_data_size()
        );
        assert_eq!(external.transaction_count(), native.transaction_count());
        for key in [self.mint.pubkey(), self.recipient, self.leader.pubkey()] {
            assert_eq!(external.get_account(&key), native.get_account(&key));
            assert_eq!(
                external.get_account_modified_slot(&key),
                native.get_account_modified_slot(&key)
            );
        }
        for tx in transactions {
            assert_eq!(
                external.get_signature_status(&tx.signatures[0]),
                native.get_signature_status(&tx.signatures[0])
            );
        }
        external
    }
}

fn entries(child: &Bank, transactions: Vec<Transaction>) -> Vec<Entry> {
    let mut result = Vec::new();
    let mut hash = child.last_blockhash();
    for tx in transactions {
        let entry = Entry::new(&hash, 1, vec![tx]);
        hash = entry.hash;
        result.push(entry);
    }
    let hashes_per_tick = child.hashes_per_tick().unwrap();
    let mut hashes = hashes_per_tick - result.len() as u64;
    for _ in child.tick_height()..child.max_tick_height() {
        let tick = Entry::new(&hash, hashes, vec![]);
        hash = tick.hash;
        result.push(tick);
        hashes = hashes_per_tick;
    }
    result
}

#[test]
fn checkpoint_handoff_drains_scheduler_and_refuses_unrooted_children() {
    for scheduled in [false, true] {
        let scheduler: Option<InstalledSchedulerPoolArc> = scheduled.then(|| {
            DefaultSchedulerPool::new(Some(2), None, None, None, None) as InstalledSchedulerPoolArc
        });
        let weak = scheduler.as_ref().map(Arc::downgrade);
        let mut f = Fixture::configured(
            8,
            tempfile::tempdir().unwrap(),
            scheduler,
            Notifications::default(),
        );
        f.scheduled = scheduled;
        let bank = f.compare(f.child(0, 1), vec![f.transfer(0, 123)]);
        f.replay
            .apply_selected_bank(FrozenBankIdentity::of(&bank).unwrap(), None)
            .unwrap();
        let identity = FrozenBankIdentity::of(&bank).unwrap();
        drop(bank);
        let bank = f.replay.into_checkpoint_root(identity).unwrap();
        assert!(weak.is_none_or(|weak| weak.upgrade().is_none()));
        f.view
            .checkpoint_native(&bank, &f.genesis, f._dir.path(), 16 * 1024 * 1024, vec![])
            .unwrap();
    }
    let mut f = Fixture::new(8);
    let root = FrozenBankIdentity::of(&f.replay.bank(0).unwrap()).unwrap();
    f.compare(f.child(0, 1), vec![]);
    assert!(matches!(
        f.replay.into_checkpoint_root(root),
        Err(NativeReplayError::InvalidRoot(0))
    ));
}

#[test]
fn native_checkpoint_reopens_exact_root_status_and_continues() {
    let mut f = Fixture::new(8);
    let transaction = f.transfer(0, 321);
    let signature = transaction.signatures[0];
    let bank = f.compare(f.child(0, 1), vec![transaction]);
    f.replay
        .apply_selected_bank(FrozenBankIdentity::of(&bank).unwrap(), None)
        .unwrap();
    let hash = bank.hash();
    let status = bank.get_signature_status(&signature);
    let account = bank.get_account_modified_slot(&f.recipient);
    let identity = FrozenBankIdentity::of(&bank).unwrap();
    drop(bank);
    let Fixture {
        replay,
        view,
        genesis,
        control,
        ledger,
        pool,
        mint,
        leader,
        vote,
        recipient,
        notifications,
        scheduled,
        _dir: dir,
    } = f;
    let bank = replay.into_checkpoint_root(identity).unwrap();
    view.checkpoint_native(&bank, &genesis, dir.path(), 16 * 1024 * 1024, vec![])
        .unwrap();
    assert!(
        view.fork_child(solana_accounts_db::external_backend::BankIdentity {
            slot: 9,
            bank_id: 99
        })
        .is_err()
    );
    drop(bank);
    drop(view);
    let (view, bank) = View::resume_native(
        &dir.path().join("store"),
        64 * 1024 * 1024,
        &genesis,
        &Default::default(),
        PartitionedEpochRewardsConfig::default(),
    )
    .unwrap();
    assert_eq!(bank.hash(), hash);
    assert_eq!(bank.get_signature_status(&signature), status);
    assert_eq!(bank.get_account_modified_slot(&recipient), account);
    assert_eq!(bank.bank_id(), 0);
    let replay = NativeReplay::from_root(bank, NonZeroUsize::new(8).unwrap()).unwrap();
    let mut f = Fixture {
        replay,
        view,
        genesis,
        control,
        ledger,
        pool,
        mint,
        leader,
        vote,
        recipient,
        notifications,
        scheduled,
        _dir: dir,
    };
    let next = f.compare(f.child(1, 2), vec![f.transfer(1, 123)]);
    f.replay
        .apply_selected_bank(FrozenBankIdentity::of(&next).unwrap(), None)
        .unwrap();
    let next = f
        .replay
        .into_checkpoint_root(FrozenBankIdentity::of(&next).unwrap())
        .unwrap();
    f.view
        .checkpoint_native(&next, &f.genesis, f._dir.path(), 16 * 1024 * 1024, vec![])
        .unwrap();
}

#[test]
fn native_checkpoint_failure_poison_and_dirty_refusal() {
    let mut f = Fixture::new(8);
    let bank = f.compare(f.child(0, 1), vec![f.transfer(0, 321)]);
    f.replay
        .apply_selected_bank(FrozenBankIdentity::of(&bank).unwrap(), None)
        .unwrap();
    assert!(
        f.view
            .checkpoint_native(&bank, &f.genesis, f._dir.path(), 1, vec![])
            .is_err()
    );
    assert!(
        f.view
            .checkpoint_native(&bank, &f.genesis, f._dir.path(), 16 * 1024 * 1024, vec![])
            .is_err()
    );
    let Fixture {
        replay,
        view,
        genesis,
        _dir: dir,
        ..
    } = f;
    drop(bank);
    drop(replay);
    drop(view);
    assert!(
        View::resume_native(
            &dir.path().join("store"),
            64 * 1024 * 1024,
            &genesis,
            &Default::default(),
            PartitionedEpochRewardsConfig::default()
        )
        .is_err()
    );
}

#[test]
fn exact_native_identity_gates_parent_and_root_before_mutation() {
    let mut f = Fixture::new(8);
    let parent = FrozenBankIdentity::of(&f.replay.bank(0).unwrap()).unwrap();
    let child = f.child(0, 1);
    assert!(FrozenBankIdentity::of(&child).is_none());
    let leader = *child.leader();
    f.install(
        &child,
        &entries(&child, vec![f.transfer(0, 123)]),
        true,
        false,
    );
    let charged = f.view.budget_used();
    for stale in [
        FrozenBankIdentity {
            bank_id: parent.bank_id + 1,
            ..parent
        },
        FrozenBankIdentity {
            hash: Hash::new_unique(),
            ..parent
        },
    ] {
        assert!(f.replay.bank_exact(stale).is_none());
        assert!(matches!(
            f.replay.replay_child(
                &f.ledger,
                1,
                stale,
                leader,
                SHRED_VERSION,
                &f.pool,
                None,
                ReplayNotifications::default(),
            ),
            Err(NativeReplayError::Identity(0))
        ));
        assert!(matches!(
            f.replay.apply_selected_bank(stale, None),
            Err(NativeReplayError::Identity(0))
        ));
        assert_eq!(f.view.budget_used(), charged);
        assert_eq!(f.view.durable_slot(), 0);
        assert!(!f.ledger.is_dead(1));
    }
    let replayed = f
        .replay
        .replay_child(
            &f.ledger,
            1,
            parent,
            leader,
            SHRED_VERSION,
            &f.pool,
            None,
            ReplayNotifications::default(),
        )
        .unwrap();
    let identity = FrozenBankIdentity::of(&replayed.bank).unwrap();
    let sibling = f.child(0, 2);
    f.install(&sibling, &entries(&sibling, vec![]), true, false);
    let charged = f.view.budget_used();
    assert!(matches!(
        f.replay.replay_child(
            &f.ledger,
            2,
            identity,
            leader,
            SHRED_VERSION,
            &f.pool,
            None,
            ReplayNotifications::default(),
        ),
        Err(NativeReplayError::Parent {
            slot: 2,
            parent: Some(0)
        })
    ));
    assert_eq!(f.view.budget_used(), charged);
    assert!(f.replay.bank(2).is_none());
    f.replay.apply_selected_bank(identity, None).unwrap();
    assert_eq!(f.view.durable_slot(), 1);
    assert!(f.replay.bank_exact(parent).is_none());
    assert_eq!(
        f.replay
            .bank_exact(identity)
            .unwrap()
            .get_balance(&f.recipient),
        1_000_123
    );
}

#[test]
fn same_slot_leaf_replacement_rejects_stale_lifetimes_and_preserves_pins() {
    for scheduled in [false, true] {
        let scheduler =
            scheduled.then(|| DefaultSchedulerPool::new(Some(2), None, None, None, None));
        let mut f = Fixture::configured(
            8,
            tempfile::tempdir().unwrap(),
            scheduler.map(|s| s as InstalledSchedulerPoolArc),
            Notifications::default(),
        );
        let root = FrozenBankIdentity::of(&f.replay.bank(0).unwrap()).unwrap();
        assert!(matches!(
            f.replay.discard_leaf(&f.ledger, root),
            Err(NativeReplayError::NotDiscardable(0))
        ));
        let first = f.compare(f.child(0, 1), vec![f.transfer(0, 123)]);
        let old = FrozenBankIdentity::of(&first).unwrap();
        let pin = first.frozen_external_account_pin().unwrap();
        let child = f.compare(f.child(1, 2), vec![f.transfer(1, 456)]);
        let child_id = FrozenBankIdentity::of(&child).unwrap();
        assert!(matches!(
            f.replay.discard_leaf(&f.ledger, old),
            Err(NativeReplayError::NotDiscardable(1))
        ));
        assert!(f.replay.bank_exact(old).is_some());
        assert!(f.ledger.meta(1).unwrap().unwrap().is_full());
        f.replay.discard_leaf(&f.ledger, child_id).unwrap();
        f.control.write().unwrap().clear_bank(2, false);
        f.replay.discard_leaf(&f.ledger, old).unwrap();
        f.control.write().unwrap().clear_bank(1, false);
        assert!(f.replay.bank_exact(old).is_none());
        assert!(matches!(
            f.replay.discard_leaf(&f.ledger, old),
            Err(NativeReplayError::Identity(1))
        ));
        let second = f.compare(f.child(0, 1), vec![f.transfer(0, 123)]);
        let replacement = FrozenBankIdentity::of(&second).unwrap();
        assert_eq!(old.hash, replacement.hash);
        assert_ne!(old.bank_id, replacement.bank_id);
        for result in [
            f.replay.apply_selected_bank(old, None),
            f.replay.discard_leaf(&f.ledger, old),
        ] {
            assert!(matches!(result, Err(NativeReplayError::Identity(1))));
        }
        f.replay.discard_leaf(&f.ledger, replacement).unwrap();
        f.control.write().unwrap().clear_bank(1, false);
        let winner = f.compare(f.child(0, 1), vec![f.transfer(0, 999)]);
        f.replay
            .apply_selected_bank(FrozenBankIdentity::of(&winner).unwrap(), None)
            .unwrap();
        assert_eq!(f.view.durable_slot(), 1);
        assert_eq!(
            f.view
                .durable_load(&f.recipient)
                .unwrap()
                .unwrap()
                .0
                .lamports(),
            1_000_999
        );
        assert_eq!(
            pin.load(&f.recipient).unwrap().unwrap().0.lamports(),
            1_000_123
        );
        assert_eq!(child.get_balance(&f.recipient), 1_000_579);
    }
}

#[test]
fn real_entries_forks_roots_and_next_child_match_native() {
    let mut f = Fixture::new(8);
    let genesis = f.replay.bank(0).unwrap();
    let old = genesis.frozen_external_account_pin().unwrap();
    let one = f.compare(f.child(0, 1), vec![f.transfer(0, 100_000)]);
    let loser = f.compare(f.child(0, 3), vec![f.transfer(0, 300_000)]);
    let loser_pin = loser.frozen_external_account_pin().unwrap();
    assert_eq!(f.view.durable_slot(), 0);
    f.replay.apply_selected_root(1, None).unwrap();
    drop(f.control.write().unwrap().set_root(1, None, None));
    assert_eq!(f.replay.root(), 1);
    assert!(f.replay.bank(3).is_none());
    assert_eq!(
        f.view
            .durable_load(&f.recipient)
            .unwrap()
            .unwrap()
            .0
            .lamports(),
        1_100_000
    );
    assert_eq!(
        old.load(&f.recipient).unwrap().unwrap().0.lamports(),
        1_000_000
    );
    assert_eq!(
        loser_pin.load(&f.recipient).unwrap().unwrap().0.lamports(),
        1_300_000
    );
    let one_pin = one.frozen_external_account_pin().unwrap();
    let two = f.compare(f.child(1, 2), vec![f.transfer(1, 200_000)]);
    f.replay.apply_selected_root(2, None).unwrap();
    drop(f.control.write().unwrap().set_root(2, None, None));
    assert_eq!(f.view.durable_slot(), 2);
    assert_eq!(
        f.view.durable_load(&f.recipient).unwrap(),
        two.get_account_modified_slot(&f.recipient)
    );
    assert_eq!(
        one_pin.load(&f.recipient).unwrap().unwrap().0.lamports(),
        1_100_000
    );
    assert_eq!(
        old.load(&f.recipient).unwrap().unwrap().0.lamports(),
        1_000_000
    );
    assert!(f.replay.apply_selected_root(1, None).is_err());
}

#[test]
fn instruction_failure_commits_native_fee_and_status_then_continues() {
    let mut f = Fixture::new(8);
    let failed = f.transfer(0, u64::MAX);
    let signature = failed.signatures[0];
    let succeeded = f.transfer(0, 12_345);
    let bank = f.compare(f.child(0, 1), vec![failed, succeeded]);
    assert!(bank.get_signature_status(&signature).unwrap().is_err());
    assert_eq!(bank.get_balance(&f.recipient), 1_012_345);
    assert!(bank.get_balance(&f.mint.pubkey()) < 10_000_000_000 - 12_345);
    f.replay.apply_selected_root(1, None).unwrap();
    drop(f.control.write().unwrap().set_root(1, None, None));
    f.compare(f.child(1, 2), vec![f.transfer(1, 1)]);
}

#[test]
fn invalid_poh_signature_and_ticks_never_publish_a_bank() {
    for fault in ["poh", "signature", "ticks", "duplicate"] {
        let mut f = Fixture::new(8);
        let child = f.child(0, 1);
        let mut tx = f.transfer(0, 123);
        if fault == "signature" {
            tx.signatures[0] = Default::default();
        }
        let txs = if fault == "duplicate" {
            vec![tx.clone(), tx]
        } else {
            vec![tx]
        };
        let mut entries = entries(&child, txs);
        if fault == "poh" {
            entries[0].hash = Hash::new_unique();
        } else if fault == "ticks" {
            entries.pop();
        }
        f.install(&child, &entries, true, false);
        let charged = f.view.budget_used();
        assert!(
            matches!(f.replay(1), Err(NativeReplayError::Replay(_))),
            "{fault}"
        );
        assert!(f.replay.bank(1).is_none());
        assert_eq!(f.replay.root(), 0);
        assert_eq!(f.view.durable_slot(), 0);
        assert_eq!(f.view.budget_used(), charged, "failed Bank leaked: {fault}");
        assert!(f.ledger.is_dead(1));
        assert!(f.replay.apply_selected_root(1, None).is_err());
        // Same poisoned ledger slot is not silently retried.
        assert!(matches!(
            f.replay(1),
            Err(NativeReplayError::Unavailable(1))
        ));
        // A valid sibling still executes from the unmodified exact parent.
        f.compare(f.child(0, 2), vec![f.transfer(0, 456)]);
    }
}

#[test]
fn chained_block_mismatch_is_native_rejection() {
    let mut f = Fixture::new(8);
    f.compare(f.child(0, 1), vec![f.transfer(0, 10)]);
    let child = f.child(1, 2);
    f.install(
        &child,
        &entries(&child, vec![f.transfer(1, 20)]),
        true,
        true,
    );
    assert!(matches!(
        f.replay(2),
        Err(NativeReplayError::Replay(
            solana_ledger::blockstore_processor::BlockstoreProcessorError::ChainedBlockIdFailure(
                2, 1
            )
        ))
    ));
    assert!(f.replay.bank(2).is_none());
    assert!(f.ledger.is_dead(2));
    assert_eq!(f.view.durable_slot(), 0);
}

#[test]
fn admission_refuses_before_constructing_or_mutating_a_bank() {
    let mut f = Fixture::new(2);
    let before = f.view.budget_used();
    assert!(matches!(
        f.replay(1),
        Err(NativeReplayError::Unavailable(1))
    ));
    let child = f.child(0, 2);
    f.install(&child, &entries(&child, vec![]), false, false);
    assert!(matches!(
        f.replay(2),
        Err(NativeReplayError::Unavailable(2))
    ));
    assert_eq!(f.view.budget_used(), before);
    f.compare(f.child(0, 1), vec![f.transfer(0, 10)]);
    assert!(matches!(
        f.replay(1),
        Err(NativeReplayError::AlreadyRetained(1))
    ));
    let child = f.child(1, 3);
    f.install(&child, &entries(&child, vec![]), true, false);
    let before = f.view.budget_used();
    assert!(matches!(f.replay(3), Err(NativeReplayError::Capacity)));
    assert_eq!(f.view.budget_used(), before);
    assert!(!f.ledger.is_dead(3));
    f.replay.apply_selected_root(1, None).unwrap();
    f.replay(3).unwrap();
}

#[test]
fn missing_parent_and_non_snapshot_initial_root_are_refused() {
    let mut f = Fixture::new(8);
    let parent = Arc::new(f.child(0, 1));
    parent.freeze();
    let child = Bank::new_from_parent(parent.clone(), *parent.leader(), 2);
    f.install(&child, &entries(&child, vec![]), true, false);
    let before = f.view.budget_used();
    assert!(matches!(
        f.replay(2),
        Err(NativeReplayError::Parent {
            slot: 2,
            parent: Some(1)
        })
    ));
    assert_eq!(f.view.budget_used(), before);
    assert!(matches!(
        NativeReplay::from_root(child, NonZeroUsize::new(8).unwrap()),
        Err(NativeReplayError::InvalidInitialRoot)
    ));
    let frozen_child = f.child(0, 3);
    frozen_child.freeze();
    assert!(matches!(
        NativeReplay::from_root(frozen_child, NonZeroUsize::new(8).unwrap()),
        Err(NativeReplayError::InvalidInitialRoot)
    ));
}

#[test]
fn replayed_partial_root_failure_aborts_and_refuses_reopen() {
    const ENV: &str = "BM_NATIVE_REPLAY_ROOT_ABORT";
    if let Some(path) = std::env::var_os(ENV) {
        let path = std::path::PathBuf::from(path);
        let mut f = Fixture::with_dir(8, tempfile::tempdir_in(&path).unwrap());
        std::fs::write(
            path.join("fixture-path"),
            f._dir.path().as_os_str().as_encoded_bytes(),
        )
        .unwrap();
        f.compare(f.child(0, 1), vec![f.transfer(0, 100)]);
        f.compare(f.child(1, 2), vec![f.transfer(1, 200)]);
        assert_eq!(f.replay.root(), 0);
        f.view.observe_root_failure(move |durable_slot| {
            std::fs::write(path.join("durable-slot"), durable_slot.to_string()).unwrap();
        });
        f.view.inject_root_failure(2);
        // Slot 1 genuinely applies before the failure on the same selected path.
        let _ = f.replay.apply_selected_root(2, None);
        panic!("native backend failure must abort, never return");
    }
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "replayed_partial_root_failure_aborts_and_refuses_reopen",
            "--nocapture",
        ])
        .env(ENV, dir.path())
        .output()
        .unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(6),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("injected second-slot root failure"));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("durable-slot")).unwrap(),
        "1"
    );
    let fixture = std::fs::read_to_string(dir.path().join("fixture-path")).unwrap();
    let store = std::path::Path::new(&fixture).join("store");
    assert!(store.join("delta/dirty").exists());
    assert!(!store.join("state.bin").exists());
    assert!(bm_store::AccountsStore::open(&store).is_err());
}

#[test]
fn native_scheduler_reuses_workers_and_drains_rejected_banks() {
    for fault in ["duplicate", "poh", "signature", "ticks"] {
        let scheduler = DefaultSchedulerPool::new(Some(2), None, None, None, None);
        let scheduler_observer = Arc::downgrade(&scheduler);
        let mut f = Fixture::configured(
            8,
            tempfile::tempdir().unwrap(),
            Some(scheduler),
            Notifications::default(),
        );
        f.compare(f.child(0, 1), vec![f.transfer(0, 11), f.transfer(0, 12)]);
        assert_eq!(
            scheduler_observer
                .upgrade()
                .unwrap()
                .pooled_scheduler_count(),
            1
        );
        f.replay.apply_selected_root(1, None).unwrap();
        drop(f.control.write().unwrap().set_root(1, None, None));
        let child = f.child(1, 2);
        let mut tx = f.transfer(1, 100);
        if fault == "signature" {
            tx.signatures[0] = Default::default();
        }
        let txs = if fault == "duplicate" {
            vec![tx.clone(), tx]
        } else {
            vec![tx]
        };
        let mut input = entries(&child, txs);
        if fault == "poh" {
            input[0].hash = Hash::new_unique();
        } else if fault == "ticks" {
            input.pop();
        }
        f.install(&child, &input, true, false);
        assert!(
            matches!(f.replay(2), Err(NativeReplayError::Replay(_))),
            "{fault}"
        );
        assert!(f.replay.bank(2).is_none());
        assert_eq!(f.replay.root(), 1);
        assert_eq!(f.view.durable_slot(), 1);
        // Native idle handlers may retain their last SchedulingContext after
        // execution drains. Those Bank views stay charged until final release.
        assert!(f.view.view_count() <= 3);
        f.compare(f.child(1, 3), vec![f.transfer(1, 999)]);
        assert_eq!(
            scheduler_observer
                .upgrade()
                .unwrap()
                .pooled_scheduler_count(),
            1
        );
        f.replay.apply_selected_root(3, None).unwrap();
        assert_eq!(f.view.durable_slot(), 3);
        let Fixture {
            replay,
            control,
            ledger,
            view,
            pool,
            _dir,
            ..
        } = f;
        drop(replay);
        assert!(scheduler_observer.upgrade().is_none());
        assert_eq!(
            view.view_count(),
            1,
            "native scheduler retained a Bank after teardown"
        );
        drop((control, ledger, pool, view));
        drop(_dir);
    }
}

fn collect_until_done<T: Send>(
    receiver: crossbeam_channel::Receiver<T>,
    done: &std::sync::atomic::AtomicBool,
) -> Vec<T> {
    let mut messages = Vec::new();
    loop {
        match receiver.recv_timeout(std::time::Duration::from_millis(10)) {
            Ok(message) => messages.push(message),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => return messages,
            Err(crossbeam_channel::RecvTimeoutError::Timeout)
                if done.load(std::sync::atomic::Ordering::Acquire) =>
            {
                return messages;
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => (),
        }
    }
}

#[test]
fn native_vote_status_and_entry_streams_keep_identity_and_completion() {
    for scheduled in [false, true] {
        let (vote_tx, vote_rx) = crossbeam_channel::bounded(1);
        let (status_tx, status_rx) = crossbeam_channel::bounded(1);
        let (entry_tx, entry_rx) = crossbeam_channel::bounded(1);
        let statuses = TransactionStatusSender {
            sender: status_tx,
            dependency_tracker: None,
        };
        let scheduler = scheduled.then(|| {
            DefaultSchedulerPool::new(
                Some(2),
                None,
                Some(statuses.clone()),
                Some(vote_tx.clone()),
                None,
            )
        });
        let mut f = Fixture::configured(
            8,
            tempfile::tempdir().unwrap(),
            scheduler.map(|s| s as InstalledSchedulerPoolArc),
            Notifications {
                transactions: Some(statuses),
                entries: Some(entry_tx),
                votes: Some(vote_tx),
            },
        );
        let done = std::sync::atomic::AtomicBool::new(false);
        let (bank, votes, statuses, entry_messages) = std::thread::scope(|scope| {
            let votes = scope.spawn(|| collect_until_done(vote_rx, &done));
            let statuses = scope.spawn(|| collect_until_done(status_rx, &done));
            let entry_messages = scope.spawn(|| collect_until_done(entry_rx, &done));
            // Ensure receivers finish even if a fixture assertion unwinds.
            struct Finish<'a>(&'a std::sync::atomic::AtomicBool);
            impl Drop for Finish<'_> {
                fn drop(&mut self) {
                    self.0.store(true, std::sync::atomic::Ordering::Release);
                }
            }
            let finish = Finish(&done);
            let parent = f.compare(f.child(0, 1), vec![f.transfer(0, 100)]);
            let vote = solana_vote::vote_transaction::new_tower_sync_transaction(
                solana_vote_program::vote_state::TowerSync::new_from_slot(1, parent.hash()),
                parent.last_blockhash(),
                &f.leader,
                &f.vote,
                &f.vote,
                None,
            );
            let signature = vote.signatures[0];
            let bank = f.compare(f.child(1, 2), vec![vote, f.transfer(1, 200)]);
            assert_eq!(bank.get_signature_status(&signature), Some(Ok(())));
            drop(finish);
            (
                bank,
                votes.join().unwrap(),
                statuses.join().unwrap(),
                entry_messages.join().unwrap(),
            )
        });
        let mut verified = Vec::new();
        let mut executed = Vec::new();
        let mut completed = 0;
        for message in votes {
            match message {
                ReplayVoteMessage::Verified {
                    replay_bank_id,
                    replay_slot,
                    message_hashes,
                } => {
                    assert_eq!((replay_bank_id, replay_slot), (bank.bank_id(), 2));
                    verified.extend(message_hashes);
                }
                ReplayVoteMessage::Executed {
                    replay_bank_id,
                    replay_slot,
                    message_hash,
                    parsed_vote,
                } => {
                    assert_eq!((replay_bank_id, replay_slot), (bank.bank_id(), 2));
                    assert_eq!(parsed_vote.0, f.vote.pubkey());
                    assert_eq!(
                        parsed_vote.1.last_voted_slot_hash(),
                        Some((1, bank.parent().unwrap().hash()))
                    );
                    executed.push(message_hash);
                }
                ReplayVoteMessage::BankComplete {
                    replay_bank_id,
                    replay_slot,
                } => {
                    assert_eq!(
                        replay_bank_id,
                        f.replay.bank(replay_slot).unwrap().bank_id()
                    );
                    completed += 1;
                }
                other => panic!("unexpected native vote message: {other:?}"),
            }
        }
        assert_eq!(completed, 2);
        assert_eq!(verified.len(), 1);
        assert_eq!(executed, verified);
        let mut indexes = Vec::new();
        let mut frozen = false;
        for message in statuses {
            match message {
                TransactionStatusMessage::Batch((batch, _)) if batch.slot == 2 => {
                    assert!(!frozen, "execution output arrived after native freeze");
                    indexes.extend(batch.transaction_indexes);
                    assert!(batch.commit_results.iter().all(Result::is_ok));
                }
                TransactionStatusMessage::Freeze(frozen_bank) if frozen_bank.slot() == 2 => {
                    assert_eq!(frozen_bank.hash(), bank.hash());
                    assert!(frozen_bank.is_frozen());
                    frozen = true;
                }
                _ => (),
            }
        }
        indexes.sort_unstable();
        assert_eq!(indexes, vec![0, 1]);
        assert!(frozen);
        let entries: Vec<_> = entry_messages
            .into_iter()
            .filter(|entry| entry.slot == 2)
            .collect();
        assert_eq!(entries.len() as u64, 2 + bank.ticks_per_slot());
        for (index, entry) in entries.iter().enumerate() {
            assert_eq!(entry.index, index);
            assert_eq!(entry.starting_transaction_index, index.min(2));
        }
    }
}

#[test]
fn interrupted_native_admission_cannot_publish_or_resume() {
    use solana_runtime::installed_scheduler_pool::{
        InstalledSchedulerBox, InstalledSchedulerPool, ResultWithTimings, SchedulingContext,
        TimeoutListener,
    };
    #[derive(Debug)]
    struct PanickingPool;
    impl InstalledSchedulerPool for PanickingPool {
        fn take_resumed_scheduler(
            &self,
            _context: SchedulingContext,
            _result: ResultWithTimings,
        ) -> Option<InstalledSchedulerBox> {
            panic!("injected native scheduler admission panic");
        }
        fn register_timeout_listener(&self, _: TimeoutListener) {}
        fn uninstalled_from_bank_forks(self: Arc<Self>) {}
    }
    let mut f = Fixture::configured(
        8,
        tempfile::tempdir().unwrap(),
        Some(Arc::new(PanickingPool)),
        Notifications::default(),
    );
    let child = f.child(0, 1);
    let leader = *child.leader();
    f.install(
        &child,
        &entries(&child, vec![f.transfer(0, 10)]),
        true,
        false,
    );
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f.replay(1))).is_err());
    assert!(f.replay.bank(0).is_none());
    assert!(f.replay.bank(1).is_none());
    assert!(matches!(
        f.replay
            .replay_slot(&f.ledger, 1, leader, SHRED_VERSION, &f.pool, None),
        Err(NativeReplayError::Interrupted)
    ));
    assert!(matches!(
        f.replay.apply_selected_root(0, None),
        Err(NativeReplayError::Interrupted)
    ));
    assert_eq!(f.view.durable_slot(), 0);
}
