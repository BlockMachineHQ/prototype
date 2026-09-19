use super::*;
use crate::driver::DriverLimits;
use bm_shred::{ShredWindow, window::WindowConfig};
use solana_entry::entry::Entry;
use solana_keypair::Keypair;
use solana_ledger::{
    blockstore::Blockstore,
    shred::{ProcessShredsStats, ReedSolomonCache, Shredder},
};
use solana_runtime::bank::Bank;
use solana_signer::Signer;

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

struct Fixture {
    live: Live<RootIngress>,
    pool: Arc<rayon::ThreadPool>,
    completed: crossbeam_channel::Sender<SlotComplete>,
    gossip: crossbeam_channel::Sender<GossipVoteBatch>,
    bridge: Arc<bm_bridge::Bridge>,
    backend: Arc<bm_acc_seam::View>,
    leader: Keypair,
    vote: Keypair,
    mint: Keypair,
    window: Arc<ShredWindow>,
    hash: Hash,
    ticks: u64,
    genesis: solana_genesis_config::GenesisConfig,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(banks: usize) -> Self {
        Self::with_execution(banks, crate::driver::Execution::Rayon)
    }

    fn with_execution(banks: usize, execution: crate::driver::Execution) -> Self {
        Self::with_publication(banks, execution, true)
    }

    fn with_publication(banks: usize, execution: crate::driver::Execution, publish: bool) -> Self {
        Self::with_pipeline(banks, execution, publish, 1)
    }

    fn with_pipeline(
        banks: usize,
        execution: crate::driver::Execution,
        publish: bool,
        pipeline: usize,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let leader = Keypair::new();
        let mut genesis = solana_runtime::genesis_utils::create_genesis_config_with_leader(
            1_000_000_000,
            &leader.pubkey(),
            1_000_000_000,
        );
        genesis
            .genesis_config
            .accounts
            .remove(&agave_feature_set::alpenglow::id());
        genesis.genesis_config.ticks_per_slot = 4;
        genesis.genesis_config.poh_config.hashes_per_tick = Some(64);
        let backend =
            bm_acc_seam::View::fresh(&dir.path().join("store"), 128 * 1024 * 1024).unwrap();
        let bank = Bank::new_from_genesis_with_external_backend(
            &genesis.genesis_config,
            Arc::default(),
            backend.clone(),
            Default::default(),
        );
        bank.freeze();
        bank.set_block_id(Some(Hash::new_unique()));
        let hash = bank.last_blockhash();
        let ticks = bank.tick_height();
        let catalog = bm_shred::EpochStakeCatalog::new(bank.epoch_schedule().clone());
        let window = Arc::new(
            ShredWindow::open(
                dir.path().join("window"),
                WindowConfig {
                    ram_slots: 0,
                    ram_bytes: 1,
                },
                0,
            )
            .unwrap(),
        );
        let mut feed = Feed::new_with_execution(
            bank,
            Blockstore::open(&dir.path().join("ledger")).unwrap(),
            window.clone(),
            DriverLimits {
                banks: nz(banks),
                slot_bytes: nz(1_000_000),
                ledger_payload_bytes: nz(100_000_000),
                vote_channel: nz(1),
                vote_transactions: nz(8192),
                epoch_contexts: nz(16),
                pipeline: nz(pipeline),
            },
            solana_pubkey::Pubkey::new_unique(),
            execution,
        )
        .unwrap();
        let bridge = bm_bridge::Bridge::new();
        if publish {
            feed.attach_bridge(bridge.clone(), backend.clone()).unwrap();
        }
        let filter = ShredFilterState::new(17);
        let ingress = RootIngress::new(
            catalog,
            Arc::new(AtomicU64::new(0)),
            filter.clone(),
            Default::default(),
        );
        let (completed, rx) = crossbeam_channel::bounded(256);
        let (gossip, votes) = crossbeam_channel::bounded(256);
        let live = Live::new(
            feed,
            ingress,
            LiveInputs {
                completed: rx,
                gossip: votes,
                replacements: crossbeam_channel::never(),
                stop: Arc::new(AtomicBool::new(false)),
                fatal: Arc::new(AtomicBool::new(false)),
                tip: Arc::new(AtomicU64::new(0)),
                filter,
                shred_version: 17,
            },
            LiveLimits {
                pending_versions: nz(128),
                events_per_tick: nz(64),
                export_bytes: nz(1_000_000),
                pipeline: nz(pipeline),
                scan_hints_per_tick: nz(512),
                idle: Duration::from_millis(1),
                drain_timeout: Duration::from_secs(5),
            },
            [],
        )
        .unwrap();
        Self {
            live,
            pool: Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .build()
                    .unwrap(),
            ),
            completed,
            gossip,
            bridge,
            backend,
            leader,
            vote: genesis.voting_keypair,
            mint: genesis.mint_keypair,
            window,
            hash,
            ticks,
            genesis: genesis.genesis_config,
            _dir: dir,
        }
    }

    fn shreds(
        &mut self,
        slot: u64,
        parent: u64,
        parent_block: Hash,
        parent_hash: Option<Hash>,
    ) -> (SlotComplete, Hash) {
        self.shreds_with_transfer(slot, parent, parent_block, parent_hash, None)
    }

    fn shreds_with_transfer(
        &mut self,
        slot: u64,
        parent: u64,
        parent_block: Hash,
        parent_hash: Option<Hash>,
        transfer: Option<(solana_pubkey::Pubkey, u64)>,
    ) -> (SlotComplete, Hash) {
        let mut entries = vec![];
        if let Some((recipient, amount)) = transfer {
            let transaction =
                solana_system_transaction::transfer(&self.mint, &recipient, amount, self.hash);
            let entry = Entry::new(&self.hash, 1, vec![transaction]);
            self.hash = entry.hash;
            entries.push(entry);
        }
        if let Some(parent_hash) = parent_hash {
            let first = parent.saturating_sub(30).max(1);
            let tx = solana_vote::vote_transaction::new_tower_sync_transaction(
                solana_vote_program::vote_state::TowerSync::new_from_slots(
                    (first..=parent).collect(),
                    parent_hash,
                    (first > 1).then_some(first - 1),
                ),
                self.hash,
                &self.leader,
                &self.vote,
                &self.vote,
                None,
            );
            let entry = Entry::new(&self.hash, 1, vec![tx]);
            self.hash = entry.hash;
            entries.push(entry);
        }
        for tick in 0..((slot + 1) * 4 - self.ticks) {
            let entry = Entry::new(
                &self.hash,
                if tick == 0 {
                    64 - entries.len() as u64
                } else {
                    64
                },
                vec![],
            );
            self.hash = entry.hash;
            entries.push(entry);
        }
        self.ticks = (slot + 1) * 4;
        let (data, coding) = Shredder::new(slot, parent, 0, 17)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &self.leader,
                &entries,
                true,
                parent_block,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        for shred in data.iter().skip(1).chain(&coding) {
            self.window.insert_payload(shred.payload()).unwrap();
        }
        let tag = data[0].merkle_root().unwrap();
        let identity = self
            .window
            .export_slot_version(slot, tag, 1_000_000)
            .unwrap()
            .unwrap()
            .identity;
        (
            SlotComplete {
                slot,
                parent_slot: parent,
                merkle_root: tag,
            },
            identity.block_id,
        )
    }
}

#[test]
fn live_out_of_order_completion_recovers_parent_without_losing_child() {
    let mut f = Fixture::new(8);
    let root = f.live.feed.root().unwrap();
    let block = f.live.feed.bank(root).unwrap().block_id;
    let (one, block) = f.shreds(1, 0, block, None);
    let (two, _) = f.shreds(2, 1, block, None);
    f.completed.send(two).unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    assert_eq!(f.live.pending.len(), 1);
    f.completed.send(one).unwrap();
    for _ in 0..3 {
        assert!(!f.live.tick(&f.pool).unwrap());
    }
    assert!(f.live.pending.is_empty());
    assert_eq!(
        f.bridge
            .pin_bank(bm_bridge::Commitment::Processed)
            .unwrap()
            .bank
            .slot(),
        2
    );
}

/// Reproduces the a1 fatal exit: a gossip capacity refusal must be droppable
/// pressure, never a latched Terminal on the next feed call.
#[test]
fn live_gossip_capacity_pressure_is_dropped_not_terminal() {
    let mut f = Fixture::new(8);
    let root = f.live.feed.root().unwrap();
    let block = f.live.feed.bank(root).unwrap().block_id;
    f.live.feed.set_vote_transaction_cap(nz(1));
    let vote_tx = |slot, hash| {
        solana_vote::vote_transaction::new_tower_sync_transaction(
            solana_vote_program::vote_state::TowerSync::new_from_slots(vec![slot], hash, None),
            f.hash,
            &f.leader,
            &f.vote,
            &f.vote,
            None,
        )
    };
    let parked = vote_tx(1_000, Hash::new_unique());
    f.gossip.send(vec![parked.clone()]).unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    f.gossip
        .send(vec![vote_tx(1_001, Hash::new_unique())])
        .unwrap();
    assert!(
        !f.live.tick(&f.pool).unwrap(),
        "capacity pressure must be swallowed, not returned as Terminal"
    );
    assert!(!f.live.feed.is_terminal());
    f.gossip
        .send(vec![vote_tx(1_002, Hash::new_unique())])
        .unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    f.gossip.send(vec![parked]).unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    assert!(!f.live.feed.is_terminal());
    let (one, _) = f.shreds(1, 0, block, None);
    f.completed.send(one).unwrap();
    f.live.tick(&f.pool).unwrap();
    assert!(f.live.pending.is_empty());
    assert_eq!(f.live.feed.selected().unwrap().unwrap().slot, 1);
    assert_eq!(f.live.feed.root().unwrap(), root);
}

#[test]
fn duplicate_evidence_drives_replacement_without_operator_requests() {
    let mut f = Fixture::with_publication(8, crate::driver::Execution::Rayon, false);
    let root = f.live.feed.root().unwrap();
    let root_block = f.live.feed.bank(root).unwrap().block_id;
    let poh = (f.hash, f.ticks);
    let (stale_hint, _) = f.shreds(1, 0, root_block, None);
    f.completed.send(stale_hint).unwrap();
    f.live.tick(&f.pool).unwrap();
    let stale = f.live.feed.selected().unwrap().unwrap();
    let old_pin = f.live.feed.project_bank(stale).unwrap();

    (f.hash, f.ticks) = poh;
    let recipient = solana_pubkey::Pubkey::new_unique();
    let (replacement, replacement_block) =
        f.shreds_with_transfer(1, 0, root_block, None, Some((recipient, 2_000_000)));
    let export = f
        .window
        .export_slot_version(1, replacement.merkle_root, 1_000_000)
        .unwrap()
        .unwrap();
    let control = Bank::new_from_genesis(
        &f.genesis,
        Default::default(),
        vec![],
        None,
        solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
        None,
        None,
        Default::default(),
        None,
        None,
    );
    control.freeze();
    control.set_block_id(Some(root_block));
    assert_eq!(control.hash(), root.hash);
    let mut control = crate::execution::Replay::from_root(control, nz(8)).unwrap();
    let ledger = Blockstore::open(&f._dir.path().join("replacement-control")).unwrap();
    crate::ingress::Ingress::new(1_000_000)
        .admit(
            &ledger,
            &export,
            export.identity,
            &f.leader.pubkey(),
            17,
            None,
        )
        .unwrap();
    let expected = control
        .replay_slot(
            &ledger,
            1,
            SlotLeader {
                id: f.leader.pubkey(),
                vote_address: f.vote.pubkey(),
            },
            17,
            &f.pool,
            None,
        )
        .unwrap()
        .bank
        .hash();
    assert_ne!(expected, stale.hash);

    // Arrival by itself cannot retire a Bank. No operator-request sender exists.
    f.completed.send(replacement).unwrap();
    f.live.tick(&f.pool).unwrap();
    assert!(f.live.feed.bank(stale).is_ok());
    let vote = solana_vote::vote_transaction::new_tower_sync_transaction(
        solana_vote_program::vote_state::TowerSync::new_from_slots(vec![1], expected, None),
        f.hash,
        &f.leader,
        &f.vote,
        &f.vote,
        None,
    );
    f.gossip.send(vec![vote]).unwrap();
    for _ in 0..3 {
        f.live.tick(&f.pool).unwrap();
    }
    assert!(f.live.pending.is_empty());
    assert!(f.live.feed.bank(stale).is_err());
    // Native Tower does not vote twice at the same slot. A child demonstrates
    // that reset/repair actually installed the replacement executable lifetime.
    let (child, _) = f.shreds(2, 1, replacement_block, Some(expected));
    f.completed.send(child).unwrap();
    f.live.tick(&f.pool).unwrap();
    let selected = f.live.feed.selected().unwrap().unwrap();
    assert_eq!(selected.slot, 2);
    let current = f.live.feed.ancestry(selected).unwrap()[1].bank;
    assert_eq!(current.slot, stale.slot);
    assert_ne!(current.bank_id, stale.bank_id);
    assert_eq!(current.hash, expected);
    assert!(old_pin.accounts.load(&recipient).unwrap().is_none());
    use solana_account::ReadableAccount;
    assert_eq!(
        f.live
            .feed
            .project_bank(current)
            .unwrap()
            .accounts
            .load(&recipient)
            .unwrap()
            .unwrap()
            .0
            .lamports(),
        2_000_000,
    );
}

#[test]
fn live_repeated_roots_publish_and_shutdown_stops_chasing_confirmations() {
    repeated_roots(crate::driver::Execution::Rayon);
}

#[test]
fn live_unified_scheduler_roots_and_joined_checkpoint() {
    repeated_roots(crate::driver::Execution::Unified { handlers: nz(2) });
}

fn repeated_roots(execution: crate::driver::Execution) {
    let mut f = Fixture::with_execution(40, execution);
    let batches = f.bridge.accounts_hub.subscribe(256);
    let mut last_batch = 0;
    let mut drained = false;
    for slot in 1..=100 {
        let parent = f
            .live
            .feed
            .selected()
            .unwrap()
            .unwrap_or(f.live.feed.root().unwrap());
        assert_eq!(parent.slot, slot - 1);
        let block = f.live.feed.bank(parent).unwrap().block_id;
        let (hint, _) = f.shreds(
            slot,
            parent.slot,
            block,
            (parent.slot > 0).then_some(parent.hash),
        );
        f.completed.send(hint).unwrap();
        if slot == 60 {
            f.live.inputs.stop.store(true, Ordering::Release);
        }
        if f.live.tick(&f.pool).unwrap() {
            drained = true;
            break;
        }
        assert_eq!(
            f.live.ingress.applied_root.load(Ordering::Acquire),
            f.live.feed.root().unwrap().slot
        );
        while let Ok(batch) = batches.recv_timeout(Duration::ZERO) {
            assert!(batch.slot > last_batch);
            last_batch = batch.slot;
        }
    }
    assert!(drained);
    assert!(last_batch > 0);
    assert!(f.bridge.serving_stopped());
    let root = f.live.feed.root().unwrap();
    let mut workers = Workers {
        joined: false,
        fail_check: false,
        fail_join: false,
    };
    let checkpoint = f.live.run_joined(&f.pool, &mut workers).unwrap();
    assert_eq!(checkpoint.root(), root);
    assert!(workers.joined);
    checkpoint
        .persist(&f.backend, &f.genesis, f._dir.path(), 16 * 1024 * 1024)
        .unwrap();
    drop(f.backend);
    drop(f.bridge);
    let disk =
        bm_store::AccountsStore::open_clean_checkpoint(&f._dir.path().join("store")).unwrap();
    assert_eq!(disk.checkpoint_slot(), Some(root.slot));
    assert_eq!(
        disk.checkpoint_section(CHECKS_CHECKPOINT_SECTION),
        Some(b"1".to_vec())
    );
    assert!(disk.checkpoint_section("native_bank_v1").is_some());
    assert!(disk.checkpoint_section("native_status_v1").is_some());
}

struct Workers {
    joined: bool,
    fail_check: bool,
    fail_join: bool,
}
impl LiveWorkers for Workers {
    fn check(&self) -> Result<(), String> {
        if self.fail_check {
            Err("worker stopped".into())
        } else {
            Ok(())
        }
    }
    fn stop_and_join(&mut self) -> Result<(), String> {
        self.joined = true;
        if self.fail_join {
            Err("worker panicked".into())
        } else {
            Ok(())
        }
    }
}

#[test]
fn live_worker_failure_and_join_failure_refuse_handoff() {
    for fail_check in [false, true] {
        let f = Fixture::new(8);
        f.live.inputs.stop.store(true, Ordering::Release);
        let fatal = f.live.inputs.fatal.clone();
        let mut workers = Workers {
            joined: false,
            fail_check,
            fail_join: !fail_check,
        };
        assert!(f.live.run_joined(&f.pool, &mut workers).is_err());
        assert!(workers.joined);
        assert!(fatal.load(Ordering::Acquire));
    }
}

#[test]
fn live_required_channel_disconnect_refuses_shutdown() {
    let f = Fixture::new(8);
    f.live.inputs.stop.store(true, Ordering::Release);
    drop(f.gossip);
    let mut workers = Workers {
        joined: false,
        fail_check: false,
        fail_join: false,
    };
    assert!(f.live.run_joined(&f.pool, &mut workers).is_err());
    assert!(workers.joined);
}

#[test]
fn live_hint_overflow_and_forged_parent_fail_closed() {
    for forged in [false, true] {
        let mut f = Fixture::new(8);
        f.live.limits.pending_versions = nz(1);
        let root = f.live.feed.root().unwrap();
        let block = f.live.feed.bank(root).unwrap().block_id;
        let (mut hint, _) = f.shreds(1, 0, block, None);
        if forged {
            hint.parent_slot = 99;
        }
        f.completed.send(hint).unwrap();
        if !forged {
            f.completed.send(SlotComplete { slot: 2, ..hint }).unwrap();
        }
        let fatal = f.live.inputs.fatal.clone();
        assert!(f.live.run(&f.pool, || Ok(())).is_err());
        assert!(fatal.load(Ordering::Acquire));
    }
}

#[test]
fn live_success_handoff_waits_for_join_and_supervisor_unwind_still_joins() {
    let f = Fixture::new(8);
    f.live.inputs.stop.store(true, Ordering::Release);
    let mut workers = Workers {
        joined: false,
        fail_check: false,
        fail_join: false,
    };
    let checkpoint = f.live.run_joined(&f.pool, &mut workers).unwrap();
    assert!(workers.joined);
    assert_eq!(checkpoint.root().slot, 0);

    struct Panics(bool);
    impl LiveWorkers for Panics {
        fn check(&self) -> Result<(), String> {
            panic!("injected supervisor unwind")
        }
        fn stop_and_join(&mut self) -> Result<(), String> {
            self.0 = true;
            Ok(())
        }
    }
    let f = Fixture::new(8);
    let fatal = f.live.inputs.fatal.clone();
    let mut workers = Panics(false);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        f.live.run_joined(&f.pool, &mut workers)
    }));
    assert!(result.is_err());
    assert!(workers.0);
    assert!(fatal.load(Ordering::Acquire));
}

#[test]
fn gossip_verifies_and_chunks_without_publishing_banks() {
    let f = Fixture::new(8);
    let tx = solana_vote::vote_transaction::new_tower_sync_transaction(
        solana_vote_program::vote_state::TowerSync::new_from_slots(
            vec![1],
            Hash::new_unique(),
            None,
        ),
        f.hash,
        &f.leader,
        &f.vote,
        &f.vote,
        None,
    );
    let mut bad = tx.clone();
    bad.signatures[0] = Default::default();
    let mut input = vec![tx.clone(), bad, tx.clone()];
    let (output, received) = crossbeam_channel::bounded(8);
    let (lifetime, stop) = crossbeam_channel::bounded(0);
    let worker = crate::gossip::spawn(
        move || std::mem::take(&mut input),
        f.live.ingress.catalog.clone(),
        f.live.ingress.applied_root.clone(),
        output,
        stop,
        nz(1),
    )
    .unwrap();
    let first = received.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(lifetime);
    worker.join().unwrap();
    let second = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0], tx);
    assert!(received.try_recv().is_err());
    assert_eq!(
        f.bridge
            .pin_bank(bm_bridge::Commitment::Confirmed)
            .unwrap()
            .bank
            .slot(),
        0
    );
}

#[test]
fn live_replacement_request_cannot_authorize_itself() {
    let mut f = Fixture::new(8);
    let root = f.live.feed.root().unwrap();
    let block = f.live.feed.bank(root).unwrap().block_id;
    let (hint, _) = f.shreds(1, 0, block, None);
    let originals = f
        .live
        .feed
        .completed_hint(hint, 1_000_000)
        .unwrap()
        .unwrap();
    let (requests, receiver) = crossbeam_channel::bounded(1);
    f.live.inputs.replacements = receiver;
    requests
        .send(ReplacementRequest {
            stale: root,
            replacement_hash: Hash::new_unique(),
            originals,
        })
        .unwrap();
    let fatal = f.live.inputs.fatal.clone();
    assert!(f.live.run(&f.pool, || Ok(())).is_err());
    assert!(fatal.load(Ordering::Acquire));
}

#[test]
fn live_capacity_keeps_exact_hint_without_poisoning_feed() {
    let mut f = Fixture::new(2);
    let root = f.live.feed.root().unwrap();
    let block = f.live.feed.bank(root).unwrap().block_id;
    let (one, block) = f.shreds(1, 0, block, None);
    f.completed.send(one).unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    let (two, _) = f.shreds(2, 1, block, None);
    f.completed.send(two).unwrap();
    assert!(!f.live.tick(&f.pool).unwrap());
    assert_eq!(
        f.live.pending.values().copied().collect::<Vec<_>>(),
        vec![two]
    );
    assert!(!f.live.feed.is_terminal());
    assert_eq!(
        f.bridge
            .pin_bank(bm_bridge::Commitment::Processed)
            .unwrap()
            .bank
            .slot(),
        1
    );
}

#[test]
fn live_drain_timeout_refuses_unrooted_served_confirmation() {
    let mut f = Fixture::new(40);
    for slot in 1..=10 {
        let parent = f
            .live
            .feed
            .selected()
            .unwrap()
            .unwrap_or(f.live.feed.root().unwrap());
        let block = f.live.feed.bank(parent).unwrap().block_id;
        let (hint, _) = f.shreds(
            slot,
            parent.slot,
            block,
            (parent.slot > 0).then_some(parent.hash),
        );
        f.completed.send(hint).unwrap();
        assert!(!f.live.tick(&f.pool).unwrap());
    }
    assert!(!f.live.feed.checkpoint_ready().unwrap());
    f.live.limits.drain_timeout = Duration::from_nanos(1);
    f.live.inputs.stop.store(true, Ordering::Release);
    let fatal = f.live.inputs.fatal.clone();
    let mut workers = Workers {
        joined: false,
        fail_check: false,
        fail_join: false,
    };
    assert!(f.live.run_joined(&f.pool, &mut workers).is_err());
    assert!(workers.joined);
    assert!(fatal.load(Ordering::Acquire));
}

#[test]
fn live_input_receivers_survive_until_authorized_worker_join() {
    struct ChannelWorkers(crossbeam_channel::Sender<SlotComplete>);
    impl LiveWorkers for ChannelWorkers {
        fn check(&self) -> Result<(), String> {
            Ok(())
        }
        fn stop_and_join(&mut self) -> Result<(), String> {
            // Models decode's last send at the pre-stop check/join boundary.
            self.0
                .try_send(SlotComplete {
                    slot: 0,
                    parent_slot: 0,
                    merkle_root: Hash::default(),
                })
                .map_err(|e| format!("decode lost downstream before authorized stop: {e}"))
        }
    }
    let f = Fixture::new(8);
    f.live.inputs.stop.store(true, Ordering::Release);
    let mut workers = ChannelWorkers(f.completed.clone());
    f.live.run_joined(&f.pool, &mut workers).unwrap();
    assert!(
        f.completed
            .try_send(SlotComplete {
                slot: 0,
                parent_slot: 0,
                merkle_root: Hash::default()
            })
            .unwrap_err()
            .is_disconnected()
    );
}

#[test]
fn live_pipeline_two_admits_siblings_drains_and_checkpoints_cleanly() {
    let mut f = Fixture::with_pipeline(40, crate::driver::Execution::Rayon, true, 2);
    let root = f.live.feed.root().unwrap();
    let block = f.live.feed.bank(root).unwrap().block_id;
    // Two sibling completions of the root; the fixture's running PoH state is
    // rewound between them so both derive from the root bank.
    let saved = (f.hash, f.ticks);
    let (one, _) = f.shreds(1, 0, block, None);
    f.hash = saved.0;
    f.ticks = saved.1;
    let (two, _) = f.shreds(2, 0, block, None);
    f.completed.send(one).unwrap();
    f.completed.send(two).unwrap();
    // Drive ticks until both sibling hints were admitted onto the pipeline
    // and their worker attempts settled.
    let settled = 'settled: {
        for _ in 0..2000 {
            f.live.tick(&f.pool).unwrap();
            if f.live.pending.is_empty() && f.live.feed.pipeline_quiescent() {
                break 'settled true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        false
    };
    assert!(settled, "both sibling attempts must admit and settle");
    assert!(!f.live.pending.contains_key(&(1, one.merkle_root)));
    f.live.inputs.stop.store(true, Ordering::Release);
    // The drain completes only after the pipeline emptied (checkpoint_ready
    // includes the in-flight gate).
    let mut drained = false;
    for _ in 0..2000 {
        if f.live.tick(&f.pool).unwrap() {
            drained = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        drained,
        "pipeline drain must complete within the drain timeout"
    );
    let root = f.live.feed.root().unwrap();
    let mut workers = Workers {
        joined: false,
        fail_check: false,
        fail_join: false,
    };
    let checkpoint = f.live.run_joined(&f.pool, &mut workers).unwrap();
    assert_eq!(checkpoint.root(), root);
    assert!(workers.joined);
    // Persistence of a never-advanced root is covered by the repeated-roots
    // fixtures; here the drain/handoff through the pipelined runner is the
    // behavior under test.
    drop(checkpoint);
}
