//! Synchronous, exclusively owned native feed coordination.
//!
//! Call `step` with the exact completed window identities ready for admission
//! (or none to drive policy while waiting). Authenticate the SlotLeader,
//! including vote address, and network shred version outside this module. The
//! driver verifies originals. No polling, guessed leaders or corruption retry
//! is used.
//!
//! With a pipeline depth above one, `step` admits multiple ready candidates,
//! executes one inline on the feed thread and dispatches the rest to bounded
//! replay workers; their completions are drained and settled on this thread at
//! the start of every later step. Selection, publication, rooting and
//! replacement stay serialized here. The live runner also gates explicit
//! replacement work on `pipeline_quiescent`.
//!
//! Window/ingress owners must not prune or replace the window independently.
//! After each applied root, `refresh_root` must acknowledge root-bank admission
//! rules and prefilter root. The feed installs
//! its exact native HSF/window-generation repair projection after that callback,
//! and refreshes it after ordinary steps. This handoff is also required at startup.
//! Callback errors/unwinds poison
//! the whole feed, as do native execution and root errors.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Arc,
};

use bm_shred::{
    EpochStakeContext,
    window::{CompletedSlotVersion, ShredWindow, WindowError},
};
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;
use solana_ledger::blockstore::Blockstore;
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;
use thiserror::Error;

use crate::{
    driver::{
        BankProjection, Driver, DriverError, DriverLimits, ReplacementAuthorization,
        RootApplication,
    },
    execution::{FrozenBankIdentity, ReplayError, ReplayedSlot},
    policy::RootAuthorization,
};

#[derive(Debug, Error)]
pub enum FeedError {
    #[error("native feed is terminal")]
    Terminal,
    #[error("native feed exact identity or window root differs")]
    Identity,
    #[error("native feed root refresh is awaiting acknowledgement")]
    RootRefreshPending,
    #[error("native feed handoff: {0}")]
    Handoff(String),
    #[error(transparent)]
    Driver(#[from] DriverError),
    #[error(transparent)]
    Window(#[from] WindowError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::window::WindowConfig;
    use solana_entry::entry::Entry;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_signer::Signer;
    use solana_vote_program::vote_state::TowerSync;
    use std::num::NonZeroUsize;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }
    struct Fixture {
        feed: Feed,
        pool: Arc<rayon::ThreadPool>,
        leader: Keypair,
        vote: Keypair,
        mint: Keypair,
        last_hash: Hash,
        tick_height: u64,
        control: Option<crate::execution::Replay>,
        backend: Option<Arc<bm_acc_seam::View>>,
        _dir: tempfile::TempDir,
    }
    impl Fixture {
        fn new(banks: usize) -> Self {
            Self::with_backend(banks, false)
        }
        fn with_backend(banks: usize, external: bool) -> Self {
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
            let dir = tempfile::tempdir().unwrap();
            let accounts_db_bank = || {
                Bank::new_from_genesis(
                    &genesis.genesis_config,
                    Default::default(),
                    vec![],
                    None,
                    solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
                    None,
                    None,
                    Default::default(),
                    None,
                    None,
                )
            };
            let backend = external.then(|| {
                bm_acc_seam::View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap()
            });
            let bank = if external {
                Bank::new_from_genesis_with_external_backend(
                    &genesis.genesis_config,
                    Arc::default(),
                    backend.as_ref().unwrap().clone(),
                    Default::default(),
                )
            } else {
                accounts_db_bank()
            };
            bank.freeze();
            // Explicit synthetic fixture anchor; production requires bootstrap metadata.
            bank.set_block_id(Some(Hash::new_unique()));
            let last_hash = bank.last_blockhash();
            let tick_height = bank.tick_height();
            let control = external.then(|| {
                let control = accounts_db_bank();
                control.freeze();
                control.set_block_id(bank.block_id());
                assert_eq!(control.hash(), bank.hash());
                crate::execution::Replay::from_root(control, nz(banks)).unwrap()
            });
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
            let feed = Feed::new(
                bank,
                Blockstore::open(&dir.path().join("ledger")).unwrap(),
                window,
                DriverLimits {
                    banks: nz(banks),
                    slot_bytes: nz(1_000_000),
                    ledger_payload_bytes: nz(100_000_000),
                    vote_channel: nz(1),
                    vote_transactions: nz(8192),
                    epoch_contexts: nz(16),
                    pipeline: nz(1),
                },
                Pubkey::new_unique(),
            )
            .unwrap();
            Self {
                feed,
                pool: Arc::new(
                    rayon::ThreadPoolBuilder::new()
                        .num_threads(2)
                        .build()
                        .unwrap(),
                ),
                leader,
                vote: genesis.voting_keypair,
                mint: genesis.mint_keypair,
                last_hash,
                tick_height,
                control,
                backend,
                _dir: dir,
            }
        }
        fn refresh(&mut self) {
            let root = self.feed.root().unwrap();
            self.feed
                .refresh_root(root, |_, _, _| {
                    // Fixture has fixed genesis admission rules and no network filter.
                    // Feed installs its own exact repair projection.
                    Ok(())
                })
                .unwrap();
        }
        fn gossip(&mut self, slot: u64, hash: Hash) {
            let transaction = solana_vote::vote_transaction::new_tower_sync_transaction(
                TowerSync::new_from_slots(vec![slot], hash, None),
                self.last_hash,
                &self.leader,
                &self.vote,
                &self.vote,
                None,
            );
            self.feed
                .observe_gossip_transactions(&[transaction])
                .unwrap();
        }
        fn candidate(
            &mut self,
            parent: FrozenBankIdentity,
            slot: u64,
            bad_poh: bool,
        ) -> FeedCandidate {
            self.candidate_mode(parent, slot, bad_poh, true, None)
        }
        fn candidate_mode(
            &mut self,
            parent: FrozenBankIdentity,
            slot: u64,
            bad_poh: bool,
            vote: bool,
            transfer: Option<(Pubkey, u64)>,
        ) -> FeedCandidate {
            let block_id = self.feed.bank(parent).unwrap().block_id;
            let mut hash = self.last_hash;
            let mut entries = vec![];
            if parent.slot > 0 && vote {
                let first = parent.slot.saturating_sub(30).max(1);
                let tx = solana_vote::vote_transaction::new_tower_sync_transaction(
                    TowerSync::new_from_slots(
                        (first..=parent.slot).collect(),
                        parent.hash,
                        (first > 1).then_some(first - 1),
                    ),
                    hash,
                    &self.leader,
                    &self.vote,
                    &self.vote,
                    None,
                );
                let entry = Entry::new(&hash, 1, vec![tx]);
                hash = entry.hash;
                entries.push(entry);
            }
            if let Some((to, amount)) = transfer {
                let tx = solana_system_transaction::transfer(&self.mint, &to, amount, hash);
                let entry = Entry::new(&hash, 1, vec![tx]);
                hash = entry.hash;
                entries.push(entry);
            }
            for tick in 0..((slot + 1) * 4 - self.tick_height) {
                let entry = Entry::new(
                    &hash,
                    if tick == 0 {
                        64 - entries.len() as u64
                    } else {
                        64
                    },
                    vec![],
                );
                hash = entry.hash;
                entries.push(entry);
            }
            self.tick_height = (slot + 1) * 4;
            self.last_hash = hash;
            if bad_poh {
                entries.last_mut().unwrap().hash = Hash::new_unique();
            }
            let (data, coding) = Shredder::new(slot, parent.slot, 0, 17)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &self.leader,
                    &entries,
                    true,
                    block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            // Force FEC recovery of data index zero and disk-spilled original export.
            for shred in data.iter().skip(1).chain(&coding) {
                self.feed.window.insert_payload(shred.payload()).unwrap();
            }
            let originals = self
                .feed
                .window
                .export_slot_version(slot, data[0].merkle_root().unwrap(), 1_000_000)
                .unwrap()
                .unwrap()
                .identity;
            FeedCandidate {
                originals,
                leader: SlotLeader {
                    id: self.leader.pubkey(),
                    vote_address: self.vote.pubkey(),
                },
                shred_version: 17,
            }
        }

        fn predict_root_child(&mut self, candidate: &FeedCandidate) -> Hash {
            let originals = candidate.originals;
            let export = self
                .feed
                .window
                .export_slot_version(originals.slot, originals.version_tag, 1_000_000)
                .unwrap()
                .unwrap();
            let ledger = Blockstore::open(&self._dir.path().join("control-ledger")).unwrap();
            crate::ingress::Ingress::new(1_000_000)
                .admit(&ledger, &export, originals, &self.leader.pubkey(), 17, None)
                .unwrap();
            let control = self.control.as_mut().unwrap();
            control
                .replay_slot(
                    &ledger,
                    originals.slot,
                    candidate.leader,
                    17,
                    &self.pool,
                    None,
                )
                .unwrap()
                .bank
                .hash()
        }
    }

    #[test]
    fn real_recovered_shreds_select_root_refresh_and_checkpoint_together() {
        let mut f = Fixture::new(40);
        let mut parent = f.feed.root().unwrap();
        assert_eq!(
            f.feed.step(Vec::new(), &f.pool).unwrap().progress,
            FeedProgress::AwaitingRootRefresh(parent)
        );
        f.refresh();
        let mut roots = 0;
        for slot in 1..=100 {
            let candidate = f.candidate(parent, slot, false);
            let originals = candidate.originals;
            let step = f.feed.step(vec![candidate], &f.pool).unwrap();
            let FeedProgress::Executed(bank) = step.progress else {
                panic!("{:?}", step.progress)
            };
            assert_eq!(bank.originals, Some(originals));
            assert_eq!(bank.parent, Some(parent));
            assert_eq!(step.selected, Some(bank.bank));
            parent = bank.bank;
            let ancestry = f.feed.ancestry(parent).unwrap();
            assert_eq!(ancestry.first().unwrap().bank, f.feed.root().unwrap());
            assert_eq!(ancestry.last().unwrap().originals, Some(originals));
            if let Some(proposal) = step.applied_root {
                roots += 1;
                assert_eq!(f.feed.window.root(), proposal.root.slot);
                assert_eq!(f.feed.root().unwrap(), proposal.root);
                assert_eq!(
                    f.feed.step(Vec::new(), &f.pool).unwrap().progress,
                    FeedProgress::AwaitingRootRefresh(proposal.root)
                );
                f.refresh();
            }
        }
        assert!(roots > 5);
        let root = f.feed.root().unwrap();
        let original = f.feed.bank(root).unwrap().originals.unwrap();
        let checkpoint = f.feed.into_checkpoint_root(root).unwrap();
        assert_eq!(FrozenBankIdentity::of(&checkpoint.bank), Some(root));
        assert!(checkpoint.bank.parent().is_none());
        assert!(checkpoint.bank.epoch() > 0);
        assert_eq!(checkpoint.bank.block_id(), Some(original.block_id));
    }

    #[test]
    fn exact_block_parent_missing_data_and_capacity_are_explicit() {
        let mut f = Fixture::new(2);
        f.refresh();
        let root = f.feed.root().unwrap();
        let mut candidate = f.candidate(root, 1, false);
        let actual = candidate.originals;
        candidate.originals.parent_block_id = Hash::new_unique();
        assert!(matches!(
            f.feed.step(vec![candidate], &f.pool).unwrap().progress,
            FeedProgress::MissingParent { .. }
        ));
        let input = |originals| FeedCandidate {
            originals,
            leader: SlotLeader {
                id: f.leader.pubkey(),
                vote_address: f.vote.pubkey(),
            },
            shred_version: 17,
        };
        let mut missing = actual;
        missing.version_tag = Hash::new_unique();
        assert_eq!(
            f.feed.step(vec![input(missing)], &f.pool).unwrap().progress,
            FeedProgress::AwaitingData
        );
        let step = f.feed.step(vec![input(actual)], &f.pool).unwrap();
        let FeedProgress::Executed(one) = step.progress else {
            panic!()
        };
        assert_eq!(
            f.feed.step(vec![input(actual)], &f.pool).unwrap().progress,
            FeedProgress::AlreadyExecuted(one.bank)
        );
        let candidate = f.candidate(one.bank, 2, false);
        assert_eq!(
            f.feed.step(vec![candidate], &f.pool).unwrap().progress,
            FeedProgress::Capacity
        );
        assert!(!f.feed.is_terminal());
    }

    #[test]
    fn gossip_capacity_pressure_leaves_feed_usable() {
        let mut f = Fixture::new(2);
        f.refresh();
        let root = f.feed.root().unwrap();
        f.feed.set_vote_transaction_cap(nz(1));
        let tower_tx = |slots: Vec<u64>, hash| {
            solana_vote::vote_transaction::new_tower_sync_transaction(
                TowerSync::new_from_slots(slots, hash, None),
                f.last_hash,
                &f.leader,
                &f.vote,
                &f.vote,
                None,
            )
        };
        let first = tower_tx(vec![1_000], Hash::new_unique());
        let second = tower_tx(vec![1_001], Hash::new_unique());
        f.feed
            .observe_gossip_transactions(std::slice::from_ref(&first))
            .unwrap();
        f.feed.observe_gossip_transactions(&[second]).unwrap();
        assert!(!f.feed.is_terminal());
        f.feed.observe_gossip_transactions(&[first]).unwrap();
        assert_eq!(f.feed.root().unwrap(), root);
    }

    #[test]
    fn authorized_replacement_retires_descendants_preserves_old_pin_and_rejects_stale_plan() {
        use solana_account::ReadableAccount;
        let mut f = Fixture::with_backend(16, true);
        f.refresh();
        let root = f.feed.root().unwrap();
        let root_poh = (f.last_hash, f.tick_height);
        let recipient = Pubkey::new_unique();
        let stale = f.candidate_mode(root, 1, false, false, Some((recipient, 2_000_000)));
        let stale_originals = stale.originals;
        let FeedProgress::Executed(stale) = f.feed.step(vec![stale], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let stale_poh = (f.last_hash, f.tick_height);
        let stale_payload = f
            .feed
            .window
            .export_slot_version(1, stale_originals.version_tag, 1_000_000)
            .unwrap()
            .unwrap()
            .shreds[0]
            .payload()
            .clone();
        let pin = f.feed.project_bank(stale.bank).unwrap();
        assert_eq!(
            pin.accounts.load(&recipient).unwrap().unwrap().0.lamports(),
            2_000_000
        );
        (f.last_hash, f.tick_height) = root_poh;
        let replacement = f.candidate_mode(root, 1, false, false, Some((recipient, 3_000_000)));
        let replacement_poh = (f.last_hash, f.tick_height);
        let target = f.predict_root_child(&replacement);
        assert_ne!(target, stale.bank.hash);
        assert!(
            f.feed
                .propose_replacement(stale.bank, target, replacement.originals)
                .is_err()
        );
        // Real authenticated-fixture stake crosses the actual commitment tally.
        // The bank hash comes from independent native execution, not a block ID.
        f.gossip(1, target);
        let queued = f
            .feed
            .propose_replacement(stale.bank, target, replacement.originals)
            .unwrap();
        assert_eq!(queued.invalidation.retired, vec![stale.bank]);
        f.feed.step(Vec::new(), &f.pool).unwrap();
        assert_eq!(
            f.feed
                .propose_duplicate_replacement(stale.bank, replacement.originals)
                .unwrap(),
            Some(queued.clone()),
            "native duplicate evidence binds the automatic replacement path"
        );
        assert_eq!(
            f.feed
                .window
                .duplicate_repair(1)
                .unwrap()
                .expected_bank_hash,
            target
        );
        (f.last_hash, f.tick_height) = stale_poh;
        let child = f.candidate_mode(stale.bank, 2, false, false, None);
        let FeedProgress::Executed(child) = f.feed.step(vec![child], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let child_originals = child.originals.unwrap();
        let grandchild = f.candidate_mode(child.bank, 4, false, false, None);
        let FeedProgress::Executed(grandchild) =
            f.feed.step(vec![grandchild], &f.pool).unwrap().progress
        else {
            panic!()
        };
        (f.last_hash, f.tick_height) = stale_poh;
        let sibling = f.candidate_mode(stale.bank, 3, false, false, None);
        let FeedProgress::Executed(sibling) = f.feed.step(vec![sibling], &f.pool).unwrap().progress
        else {
            panic!()
        };
        assert!(matches!(
            f.feed.retire_replacement(&queued),
            Err(FeedError::Driver(DriverError::StaleReplacement))
        ));
        assert!(!f.feed.is_terminal());
        assert!(f.feed.bank(stale.bank).is_ok());
        assert!(f.feed.bank(child.bank).is_ok());
        let plan = f
            .feed
            .propose_replacement(stale.bank, target, replacement.originals)
            .unwrap();
        assert_eq!(
            plan.invalidation.retired,
            vec![grandchild.bank, sibling.bank, child.bank, stale.bank]
        );
        f.feed.retire_replacement(&plan).unwrap();
        assert!(f.feed.bank(stale.bank).is_err());
        assert!(f.feed.bank(child.bank).is_err());
        assert_eq!(f.feed.root().unwrap(), root);
        for originals in [
            stale_originals,
            child_originals,
            sibling.originals.unwrap(),
            grandchild.originals.unwrap(),
        ] {
            assert!(
                f.feed
                    .window
                    .export_slot_version(originals.slot, originals.version_tag, 1_000_000)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            pin.accounts.load(&recipient).unwrap().unwrap().0.lamports(),
            2_000_000
        );
        assert!(pin.recency.is_blockhash_valid(&pin.last_blockhash));
        f.refresh();
        let ticket = f.feed.window.duplicate_repair(1).unwrap();
        assert_eq!(ticket.expected_bank_hash, target);
        assert!(matches!(
            f.feed
                .window
                .insert_duplicate_repair_payload(&stale_payload, ticket)
                .unwrap(),
            bm_shred::window::InsertResult::Ignored
        ));
        let FeedProgress::Executed(new) = f.feed.step(vec![replacement], &f.pool).unwrap().progress
        else {
            panic!()
        };
        assert_eq!(new.bank.hash, target);
        assert!(f.feed.window.duplicate_repair(1).is_none());
        assert_ne!(new.bank.bank_id, stale.bank.bank_id);
        // Preserve native Tower's already-voted-slot refusal. Replacement is
        // executable; its next child can receive the duplicate rollback switch.
        assert_eq!(f.feed.selected().unwrap(), None);
        assert_eq!(
            f.feed
                .project_bank(new.bank)
                .unwrap()
                .accounts
                .load(&recipient)
                .unwrap()
                .unwrap()
                .0
                .lamports(),
            3_000_000
        );
        assert_eq!(
            pin.accounts.load(&recipient).unwrap().unwrap().0.lamports(),
            2_000_000
        );
        assert!(f.feed.retire_replacement(&plan).is_err());
        (f.last_hash, f.tick_height) = replacement_poh;
        let next = f.candidate_mode(new.bank, 2, false, false, None);
        let FeedProgress::Executed(next) = f.feed.step(vec![next], &f.pool).unwrap().progress
        else {
            panic!()
        };
        assert_eq!(next.parent, Some(new.bank));
        assert_ne!(next.bank.bank_id, child.bank.bank_id);
        assert_eq!(f.feed.selected().unwrap(), Some(next.bank));
        assert!(!f.feed.is_terminal());
    }

    #[test]
    fn repair_projects_best_path_confirmed_prefix_and_exact_lifetimes() {
        let mut f = Fixture::new(16);
        f.refresh();
        let root = f.feed.root().unwrap();
        let original_poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let FeedProgress::Executed(one) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let input = f.candidate_mode(one.bank, 2, false, false, None);
        let FeedProgress::Executed(two) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let originals = vec![
            (one.bank, one.originals.unwrap()),
            (two.bank, two.originals.unwrap()),
        ];
        let selection = f
            .feed
            .driver
            .repair_selection(&f.feed.window, &originals)
            .unwrap();
        assert_eq!(selection.confirmed_chain, vec![root.slot]);
        assert_eq!(selection.versions.len(), 2);
        assert_eq!(
            selection.versions[&2],
            f.feed
                .window
                .repair_version(2, two.originals.unwrap().version_tag)
                .unwrap()
        );
        f.gossip(1, one.bank.hash);
        let selected_before = f.feed.selected().unwrap();
        let selection = f
            .feed
            .driver
            .repair_selection(&f.feed.window, &originals)
            .unwrap();
        assert_eq!(selection.confirmed_chain, vec![root.slot, 1]);
        assert_eq!(
            f.feed.selected().unwrap(),
            selected_before,
            "repair never takes another Tower vote"
        );
        let mut stale = originals.clone();
        stale[0].0.bank_id += 1;
        assert!(
            f.feed
                .driver
                .repair_selection(&f.feed.window, &stale)
                .is_err()
        );
        assert!(!f.feed.driver.is_terminal());
        (f.last_hash, f.tick_height) = original_poh;
        let input = f.candidate_mode(root, 3, false, false, None);
        let FeedProgress::Executed(sibling) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let mut originals = originals;
        originals.push((sibling.bank, sibling.originals.unwrap()));
        let selection = f
            .feed
            .driver
            .repair_selection(&f.feed.window, &originals)
            .unwrap();
        assert!(
            selection.versions.contains_key(&1),
            "local duplicate confirmation remains mapped off best path"
        );
        assert!(selection.invalid_versions.is_empty());
    }

    #[test]
    fn repair_keeps_attested_descendants_after_dump_and_preadmits_retention() {
        let mut f = Fixture::new(8);
        f.refresh();
        let root = f.feed.root().unwrap();
        let poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let FeedProgress::Executed(one) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let input = f.candidate_mode(one.bank, 2, false, false, None);
        let FeedProgress::Executed(two) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        (f.last_hash, f.tick_height) = poh;
        let replacement = f.candidate_mode(
            root,
            1,
            false,
            false,
            Some((Pubkey::new_unique(), 1_000_000)),
        );
        // Fixture-authenticated votes supply repair targets; no replacement is
        // executed in this test, and hashes are never inferred from shred tags.
        let targets = [Hash::new_unique(), Hash::new_unique()];
        for (slot, hash) in [(1, targets[0]), (2, targets[1])] {
            f.gossip(slot, hash);
        }
        let plan = f
            .feed
            .propose_replacement(one.bank, targets[0], replacement.originals)
            .unwrap();
        f.feed.repair_limit = 1;
        assert!(matches!(
            f.feed.retire_replacement(&plan),
            Err(FeedError::Driver(DriverError::Capacity))
        ));
        assert!(!f.feed.is_terminal());
        assert!(f.feed.bank(two.bank).is_ok());
        f.feed.repair_limit = 8;
        f.feed.retire_replacement(&plan).unwrap();
        f.refresh();
        assert_eq!(
            f.feed
                .window
                .duplicate_repair(1)
                .unwrap()
                .expected_bank_hash,
            targets[0]
        );
        assert_eq!(
            f.feed
                .window
                .duplicate_repair(2)
                .unwrap()
                .expected_bank_hash,
            targets[1]
        );
        assert!(f.feed.bank(two.bank).is_err());
    }

    #[test]
    fn bank_publication_follows_real_selection_roots_and_preserves_old_readers() {
        use bm_bridge::Commitment::{Confirmed, Finalized, Processed};
        let mut f = Fixture::with_backend(40, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed
            .attach_bridge(bridge.clone(), f.backend.as_ref().unwrap().clone())
            .unwrap();
        let batches = bridge.accounts_hub.subscribe(128);
        let mut last_batch = 0;
        let mut last_write = None;
        let bootstrap = bridge.pin_bank(Processed).unwrap().bank;
        let mint = f.mint.pubkey().to_bytes();
        let original = bootstrap.account(&mint).unwrap().unwrap();
        f.refresh();
        let mut parent = f.feed.root().unwrap();
        for slot in 1..=100 {
            let candidate = f.candidate(parent, slot, false);
            let step = f.feed.step(vec![candidate], &f.pool).unwrap();
            let FeedProgress::Executed(bank) = step.progress else {
                panic!()
            };
            parent = bank.bank;
            if step.applied_root.is_some() {
                assert!(
                    batches.recv_timeout(std::time::Duration::ZERO).is_err(),
                    "root updates wait for ingress refresh acknowledgement"
                );
                f.refresh();
            }
            while let Ok(batch) = batches.recv_timeout(std::time::Duration::ZERO) {
                assert!(batch.slot > last_batch);
                assert!(batch.slot <= f.feed.root().unwrap().slot);
                last_batch = batch.slot;
                for update in batch.updates.iter() {
                    assert!(last_write.is_none_or(|last| update.write_version > last));
                    last_write = Some(update.write_version);
                }
                if batch.slot == f.feed.root().unwrap().slot {
                    let root = crate::bridge::bank_snapshot(
                        f.feed.project_bank(f.feed.root().unwrap()).unwrap(),
                    )
                    .unwrap();
                    for update in batch.updates.iter() {
                        let actual = root.account(&update.pubkey).unwrap();
                        if update.lamports == 0 {
                            assert!(actual.is_none());
                        } else {
                            let actual = actual.unwrap();
                            assert_eq!(actual.lamports, update.lamports);
                            assert_eq!(actual.data.as_slice(), update.data.as_ref());
                            assert_eq!(actual.owner, update.owner);
                        }
                    }
                }
            }
            if !bridge.serving_stopped() {
                assert_eq!(
                    bridge
                        .pin_bank(Processed)
                        .unwrap()
                        .bank
                        .identity()
                        .bank_hash,
                    bank.bank.hash.to_bytes()
                );
                assert!(
                    bridge.pin_bank(Confirmed).unwrap().bank.slot()
                        >= bridge.pin_bank(Finalized).unwrap().bank.slot()
                );
            } else {
                assert!(bridge.pin_bank(Processed).is_err());
                assert!(bridge.pin_bank(Confirmed).is_err());
            }
            assert!(bridge.pin_bank(Finalized).unwrap().bank.slot() <= f.feed.root().unwrap().slot);
            assert_eq!(bootstrap.account(&mint).unwrap().unwrap(), original);
            if slot == 60 {
                assert!(!f.feed.checkpoint_ready().unwrap());
                f.feed.begin_shutdown().unwrap();
            }
        }
        assert!(bridge.pin_bank(Finalized).unwrap().bank.slot() > 0);
        assert_eq!(last_batch, f.feed.root().unwrap().slot);
        assert!(f.feed.checkpoint_ready().unwrap());
        assert!(f.feed.attach_bank_bridge(bm_bridge::Bridge::new()).is_err());
        let root = f.feed.root().unwrap();
        let checkpoint = f.feed.into_checkpoint_root(root).unwrap();
        assert_eq!(checkpoint.bank.slot(), root.slot);
        assert_eq!(bootstrap.account(&mint).unwrap().unwrap(), original);
    }

    #[test]
    fn confirmation_notifies_frozen_ancestry_and_suppresses_late_lower_slots() {
        let mut f = Fixture::with_backend(8, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed.attach_bank_bridge(bridge.clone()).unwrap();
        f.refresh();
        let events = bridge.hub.subscribe(128);
        let root = f.feed.root().unwrap();
        let input = f.candidate_mode(root, 1, false, false, None);
        let FeedProgress::Executed(one) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        let input = f.candidate_mode(one.bank, 3, false, false, None);
        let FeedProgress::Executed(three) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        f.gossip(3, three.bank.hash);
        f.feed.step(Vec::new(), &f.pool).unwrap();
        let confirmed = || {
            let mut slots = Vec::new();
            while let Ok(bm_bridge::BridgeEvent::Slot(event)) =
                events.recv_timeout(std::time::Duration::ZERO)
            {
                if event.phase == bm_bridge::SlotPhase::Confirmed {
                    slots.push(event.slot);
                }
            }
            slots
        };
        assert_eq!(confirmed(), vec![1, 3]);
        f.gossip(1, one.bank.hash);
        f.feed.step(Vec::new(), &f.pool).unwrap();
        assert!(confirmed().is_empty());
    }

    #[test]
    fn served_confirmed_bank_is_sticky_and_protects_duplicate_retirement() {
        use bm_bridge::Commitment::Confirmed;
        let mut f = Fixture::with_backend(8, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed.attach_bank_bridge(bridge.clone()).unwrap();
        f.refresh();
        let root = f.feed.root().unwrap();
        let poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let FeedProgress::Executed(one) = f.feed.step(vec![input], &f.pool).unwrap().progress
        else {
            panic!()
        };
        (f.last_hash, f.tick_height) = poh;
        let replacement = f.candidate_mode(
            root,
            1,
            false,
            false,
            Some((Pubkey::new_unique(), 1_000_000)),
        );
        let target = f.predict_root_child(&replacement);
        f.gossip(1, target);
        f.feed.step(Vec::new(), &f.pool).unwrap();
        let served = bridge.pin_bank(Confirmed).unwrap();
        assert_eq!(served.bank.identity().bank_hash, one.bank.hash.to_bytes());
        assert_eq!(served.attested.unwrap().bank_hash, target.to_bytes());
        f.feed.step(Vec::new(), &f.pool).unwrap();
        assert!(Arc::ptr_eq(
            &served.bank,
            &bridge.pin_bank(Confirmed).unwrap().bank
        ));
        assert!(matches!(
            f.feed
                .propose_replacement(one.bank, target, replacement.originals),
            Err(FeedError::Handoff(_))
        ));
        assert!(
            !f.feed.is_terminal(),
            "read-only refusal precedes retirement"
        );
        assert!(f.feed.bank(one.bank).is_ok());
    }

    #[test]
    fn failed_root_refresh_never_publishes_staged_account_updates_or_checkpoint() {
        let mut f = Fixture::with_backend(40, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed
            .attach_bridge(bridge.clone(), f.backend.as_ref().unwrap().clone())
            .unwrap();
        let batches = bridge.accounts_hub.subscribe(128);
        f.refresh();
        let mut parent = f.feed.root().unwrap();
        for slot in 1..=40 {
            let candidate = f.candidate(parent, slot, false);
            let step = f.feed.step(vec![candidate], &f.pool).unwrap();
            let FeedProgress::Executed(bank) = step.progress else {
                panic!()
            };
            parent = bank.bank;
            if let Some(proposal) = step.applied_root {
                assert!(
                    f.feed
                        .refresh_root(proposal.root, |_, _, _| Err(
                            "fixture ingress refresh failure".into()
                        ))
                        .is_err()
                );
                assert!(batches.recv_timeout(std::time::Duration::ZERO).is_err());
                assert!(f.feed.is_terminal());
                assert!(f.feed.into_checkpoint_root(proposal.root).is_err());
                return;
            }
        }
        panic!("fixture did not reach its first native root");
    }

    #[test]
    fn corruption_and_refresh_failures_poison_feed() {
        {
            let mut f = Fixture::new(8);
            f.refresh();
            let root = f.feed.root().unwrap();
            let candidate = f.candidate(root, 1, true);
            assert!(f.feed.step(vec![candidate], &f.pool).is_err());
            assert!(f.feed.is_terminal());
            assert!(matches!(
                f.feed.step(Vec::new(), &f.pool),
                Err(FeedError::Terminal)
            ));
            assert!(f.feed.into_checkpoint_root(root).is_err());
        }
        for unwind in [false, true] {
            let mut f = Fixture::new(8);
            let root = f.feed.root().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.feed.refresh_root(root, |_, _, _| {
                    if unwind {
                        panic!("refresh interrupted")
                    }
                    Err("refresh failed".into())
                })
            }));
            if unwind {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert!(f.feed.is_terminal());
            assert!(f.feed.root().is_err());
            assert!(f.feed.into_checkpoint_root(root).is_err());
        }
    }

    #[test]
    fn publication_failure_or_unwind_latches_read_and_checkpoint_apis() {
        for unwind in [false, true] {
            let mut f = Fixture::new(8);
            f.refresh();
            let root = f.feed.root().unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.feed.observe(|feed| {
                    assert_eq!(feed.ancestry(root).unwrap().len(), 1);
                    if unwind {
                        panic!("publication interrupted");
                    }
                    Err::<(), _>("publication failed".into())
                })
            }));
            if unwind {
                assert!(outcome.is_err());
            } else {
                assert!(outcome.unwrap().is_err());
            }
            assert!(f.feed.is_terminal());
            assert!(f.feed.bank(root).is_err());
            assert!(f.feed.into_checkpoint_root(root).is_err());
        }
    }

    /// Drive one step (or an empty step) and settle refresh acknowledgements.
    fn drain_pipeline_step(f: &mut Fixture, executed: &mut Vec<u64>) {
        let step = f.feed.step(Vec::new(), &f.pool).unwrap();
        executed.extend(step.executed);
        if step.applied_root.is_some()
            || matches!(step.progress, FeedProgress::AwaitingRootRefresh(_))
        {
            f.refresh();
        }
    }

    #[test]
    fn pipeline_two_admits_sibling_forks_concurrently_and_roots_under_flight() {
        let mut f = Fixture::new(40);
        f.feed.driver.set_pipeline(nz(2));
        f.feed.pipeline = nz(2);
        let parent = f.feed.root().unwrap();
        assert_eq!(
            f.feed.step(Vec::new(), &f.pool).unwrap().progress,
            FeedProgress::AwaitingRootRefresh(parent)
        );
        f.refresh();
        // Two sibling children of the root admit together onto workers. The
        // fixture's running PoH state is rewound so both chains derive from
        // the root bank, exactly like real sibling forks. The second sibling
        // takes slot 5 so the chain under sibling one keeps contiguous,
        // lineage-correct vote ranges.
        let saved = (f.last_hash, f.tick_height);
        let one = f.candidate(parent, 1, false);
        // Continuation state for sibling one's descendants.
        let one_chain = (f.last_hash, f.tick_height);
        f.last_hash = saved.0;
        f.tick_height = saved.1;
        let fork = f.candidate(parent, 60, false);
        let step = f.feed.step(vec![one, fork], &f.pool).unwrap();
        assert_eq!(step.admitted, vec![1, 60]);
        assert_eq!(step.progress, FeedProgress::Admitted { slot: 1 });
        assert!(!f.feed.pipeline_quiescent());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut executed = Vec::new();
        while executed.len() < 2 && std::time::Instant::now() < deadline {
            drain_pipeline_step(&mut f, &mut executed);
            if executed.len() < 2 {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        // Workers settle in completion order; both siblings must publish.
        executed.sort_unstable();
        assert_eq!(executed, vec![1, 60]);
        assert!(f.feed.pipeline_quiescent());
        // Chain under sibling one with in-slot votes so roots advance while a
        // descendant attempt can still be executing on a worker.
        f.last_hash = one_chain.0;
        f.tick_height = one_chain.1;
        let mut root_advanced = false;
        for slot in 2..=40 {
            let tip = f.feed.banks[&(slot - 1)].bank;
            let candidate = f.candidate(tip, slot, false);
            let step = f.feed.step(vec![candidate], &f.pool).unwrap();
            assert_eq!(step.admitted, vec![slot]);
            let mut settled = Vec::new();
            while !settled.contains(&slot) && std::time::Instant::now() < deadline {
                drain_pipeline_step(&mut f, &mut settled);
                if !settled.contains(&slot) {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            }
            assert!(settled.contains(&slot));
            root_advanced |= f.feed.root().unwrap().slot >= 1;
        }
        let mut parked = Vec::new();
        while !root_advanced && std::time::Instant::now() < deadline {
            drain_pipeline_step(&mut f, &mut parked);
            root_advanced = f.feed.root().unwrap().slot >= 1;
            if !root_advanced {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        assert!(
            root_advanced,
            "votes in chained slots must advance the root"
        );
        // The drained pipeline leaves the checkpoint boundary available.
        for _ in 0..10 {
            let step = f.feed.step(Vec::new(), &f.pool).unwrap();
            if matches!(step.progress, FeedProgress::AwaitingRootRefresh(_)) {
                f.refresh();
            }
        }
        assert!(f.feed.checkpoint_ready().unwrap());
    }

    #[test]
    fn pipeline_rearrival_during_flight_defers_instead_of_failing() {
        let mut f = Fixture::new(40);
        f.feed.driver.set_pipeline(nz(2));
        f.feed.pipeline = nz(2);
        f.refresh();
        let root = f.feed.root().unwrap();
        let one = f.candidate(root, 1, false);
        // Duplicate-version candidate for the same slot while it executes.
        let mut other_version = one.clone();
        other_version.originals.version_tag = Hash::new_unique();
        let step = f.feed.step(vec![one.clone()], &f.pool).unwrap();
        assert_eq!(step.admitted, vec![1]);
        // Re-arrival of both the exact and a conflicting version during the
        // in-flight window must defer, never error the session.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut settled = Vec::new();
        while !settled.contains(&1) && std::time::Instant::now() < deadline {
            let step = f
                .feed
                .step(vec![one.clone(), other_version.clone()], &f.pool)
                .unwrap();
            assert_eq!(step.admitted, Vec::<u64>::new());
            settled.extend(step.executed);
            if !settled.contains(&1) {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        assert!(settled.contains(&1));
        // After settlement the exact re-arrival is already executed; the
        // conflicting version demands explicit replacement.
        let step = f.feed.step(vec![one], &f.pool).unwrap();
        assert_eq!(
            step.progress,
            FeedProgress::AlreadyExecuted(f.feed.banks[&1].bank)
        );
        let step = f.feed.step(vec![other_version], &f.pool).unwrap();
        assert!(matches!(
            step.progress,
            FeedProgress::ReplacementRequired { .. }
        ));
    }

    #[test]
    fn pipeline_worker_failure_latches_the_feed_terminally() {
        let mut f = Fixture::new(40);
        f.feed.driver.set_pipeline(nz(2));
        f.feed.pipeline = nz(2);
        f.refresh();
        let root = f.feed.root().unwrap();
        let bad = f.candidate(root, 1, true);
        let step = f.feed.step(vec![bad], &f.pool).unwrap();
        assert_eq!(step.admitted, vec![1]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut failed = false;
        while std::time::Instant::now() < deadline {
            match f.feed.step(Vec::new(), &f.pool) {
                Err(FeedError::Driver(DriverError::Replay(_))) => {
                    failed = true;
                    break;
                }
                Ok(_) => std::thread::sleep(std::time::Duration::from_millis(2)),
                other => panic!("unexpected pipeline outcome: {other:?}"),
            }
        }
        assert!(failed);
        assert!(f.feed.is_terminal());
        assert!(f.feed.pipeline_quiescent());
    }
}

/// Metadata only: no native mutation authority and no inferred slot-only parent.
/// Bootstrap has no originals; every executed Bank preserves the original export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedBank {
    pub bank: FrozenBankIdentity,
    pub parent: Option<FrozenBankIdentity>,
    pub block_id: Hash,
    pub originals: Option<CompletedSlotVersion>,
}

#[derive(Clone)]
pub struct FeedCandidate {
    pub originals: CompletedSlotVersion,
    /// Already authenticated schedule identity, never derived from a shred signer.
    pub leader: SlotLeader,
    pub shred_version: u16,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum FeedProgress {
    #[default]
    AwaitingData,
    MissingParent {
        slot: u64,
        block_id: Hash,
    },
    Capacity,
    AlreadyExecuted(FrozenBankIdentity),
    /// Arrival alone grants no authority. The runner consults native duplicate
    /// repair evidence before retiring this exact retained lifetime.
    ReplacementRequired {
        retained: FrozenBankIdentity,
        requested: CompletedSlotVersion,
    },
    /// The exact slot was admitted onto a replay worker (pipeline depth > 1);
    /// its executed/failed result settles on a later step.
    Admitted {
        slot: u64,
    },
    Executed(FeedBank),
    AwaitingRootRefresh(FrozenBankIdentity),
}

#[derive(Debug, Default)]
pub struct FeedStep {
    pub progress: FeedProgress,
    /// Slots whose attempts completed and were admitted by policy during this
    /// step (inline execution and drained worker completions alike).
    pub executed: Vec<u64>,
    /// Slots admitted onto replay workers during this step.
    pub admitted: Vec<u64>,
    pub selected: Option<FrozenBankIdentity>,
    pub applied_root: Option<RootAuthorization>,
}

/// Scheduler-drained native root handoff. Persist using the native-checks
/// application marker; prior executed-oracle checkpoints are incompatible.
pub struct FeedCheckpoint {
    pub bank: Arc<Bank>,
}

/// Worker result for one dispatched attempt. Panics are converted to
/// `ReplayError::Interrupted` by the worker; settlement stays on the feed.
struct AttemptDone {
    slot: u64,
    result: Result<ReplayedSlot, ReplayError>,
}

struct InFlightAttempt {
    expected: CompletedSlotVersion,
    parent: FrozenBankIdentity,
    admitted_at: std::time::Instant,
    join: std::thread::JoinHandle<()>,
}

/// Root applications are batched until the executed frontier is at least
/// this far above the applied root (or the feed goes idle): native squash
/// work, ledger rooting and ingress refresh cost ~125 ms per application,
/// which at one-root-per-slot dominates the catch-up critical path.
const ROOT_BATCH_LAG: u64 = 8;

/// One finished worker attempt awaiting the full coordinator settle.
struct StashedSettle {
    expected: CompletedSlotVersion,
    wall_ms: u64,
    result: Result<ReplayedSlot, ReplayError>,
}

pub struct Feed {
    driver: Driver,
    banks: BTreeMap<u64, FeedBank>,
    window: Arc<ShredWindow>,
    root: FrozenBankIdentity,
    selected: Option<FrozenBankIdentity>,
    refresh_pending: bool,
    terminal: bool,
    retired_versions: BTreeSet<(u64, Hash)>,
    repair_limit: usize,
    publisher: Option<crate::bridge::BankPublisher>,
    // Newest root proposal held while batching (lag below ROOT_BATCH_LAG).
    pending_root: Option<RootAuthorization>,
    // New duplicate/confirmation evidence or settlements arrived since the
    // last repair-selection install; the window's duplicate-repair targets
    // must refresh even on otherwise-idle steps.
    repair_dirty: bool,
    // Pipeline state: configured depth, admitted in-flight attempts by slot,
    // the bounded worker completion queue, and slots prepared ahead of their
    // parent (ledger-admitted, awaiting attach).
    pipeline: NonZeroUsize,
    in_flight: BTreeMap<u64, InFlightAttempt>,
    prepared: BTreeMap<u64, CompletedSlotVersion>,
    completions: crossbeam_channel::Receiver<AttemptDone>,
    done_sender: crossbeam_channel::Sender<AttemptDone>,
}

impl Feed {
    /// Transfer exclusive native Bank/ledger ownership using the actual nonvoting
    /// node identity. The caller classifies the native-checks checkpoint contract.
    pub fn new(
        root: Bank,
        ledger: Blockstore,
        window: Arc<ShredWindow>,
        driver_limits: DriverLimits,
        identity: Pubkey,
    ) -> Result<Self, FeedError> {
        Self::new_with_execution(
            root,
            ledger,
            window,
            driver_limits,
            identity,
            crate::driver::Execution::Rayon,
        )
    }

    /// Select native execution ownership before any child admission. Both paths
    /// use the same exact per-attempt vote/status capture and publication rules.
    pub fn new_with_execution(
        root: Bank,
        ledger: Blockstore,
        window: Arc<ShredWindow>,
        driver_limits: DriverLimits,
        node_identity: Pubkey,
        execution: crate::driver::Execution,
    ) -> Result<Self, FeedError> {
        let identity = FrozenBankIdentity::of(&root).ok_or(FeedError::Identity)?;
        let block_id = root.block_id().ok_or(FeedError::Identity)?;
        if window.root() != identity.slot {
            return Err(FeedError::Identity);
        }
        let repair_limit = driver_limits.banks.get();
        let pipeline = driver_limits.pipeline;
        let (done_sender, completions) = crossbeam_channel::bounded(pipeline.get());
        let driver =
            Driver::new_with_execution(root, ledger, driver_limits, node_identity, execution)?;
        Ok(Self {
            driver,
            window,
            root: identity,
            selected: None,
            banks: BTreeMap::from([(
                identity.slot,
                FeedBank {
                    bank: identity,
                    parent: None,
                    block_id,
                    originals: None,
                },
            )]),
            refresh_pending: true,
            terminal: false,
            retired_versions: BTreeSet::new(),
            repair_limit,
            publisher: None,
            pending_root: None,
            repair_dirty: true,
            pipeline,
            in_flight: BTreeMap::new(),
            prepared: BTreeMap::new(),
            completions,
            done_sender,
        })
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal || self.driver.is_terminal()
    }

    #[cfg(test)]
    pub(crate) fn set_vote_transaction_cap(&mut self, cap: std::num::NonZeroUsize) {
        self.driver.set_vote_transaction_cap(cap);
    }

    fn ready(&self) -> Result<(), FeedError> {
        if self.is_terminal() {
            Err(FeedError::Terminal)
        } else {
            Ok(())
        }
    }

    pub fn root(&self) -> Result<FrozenBankIdentity, FeedError> {
        self.ready()?;
        Ok(self.root)
    }
    pub fn selected(&self) -> Result<Option<FrozenBankIdentity>, FeedError> {
        self.ready()?;
        Ok(self.selected)
    }
    pub fn bank(&self, identity: FrozenBankIdentity) -> Result<&FeedBank, FeedError> {
        self.ready()?;
        self.banks
            .get(&identity.slot)
            .filter(|b| b.bank == identity)
            .ok_or(FeedError::Identity)
    }
    /// Applied root first, exact tip last. Retired orphan/ancestor IDs fail.
    pub fn ancestry(&self, tip: FrozenBankIdentity) -> Result<Vec<FeedBank>, FeedError> {
        let mut path = vec![];
        let mut cursor = *self.bank(tip)?;
        loop {
            path.push(cursor);
            if cursor.bank == self.root {
                break;
            }
            cursor = *self.bank(cursor.parent.ok_or(FeedError::Identity)?)?;
        }
        path.reverse();
        Ok(path)
    }
    pub fn project_bank(&self, identity: FrozenBankIdentity) -> Result<BankProjection, FeedError> {
        self.bank(identity)?;
        Ok(self.driver.project_bank(identity)?)
    }
    /// Owned candidate-specific context, projected from the exact native Bank.
    pub fn epoch_stakes(
        &self,
        identity: FrozenBankIdentity,
        epoch: u64,
    ) -> Result<EpochStakeContext, FeedError> {
        self.bank(identity)?;
        Ok(self.driver.epoch_stakes(identity, epoch)?)
    }

    /// Resolve an asynchronous completion hint against the current window.
    /// No entries are decoded or consumed; payload export is explicitly bounded.
    pub fn completed_hint(
        &self,
        hint: bm_shred::SlotComplete,
        max_bytes: usize,
    ) -> Result<Option<CompletedSlotVersion>, FeedError> {
        self.ready()?;
        if hint.slot <= self.root.slot {
            return Ok(None);
        }
        let Some(export) =
            self.window
                .export_slot_version(hint.slot, hint.merkle_root, max_bytes)?
        else {
            return Ok(None);
        };
        if export.identity.parent_slot != hint.parent_slot {
            return Err(FeedError::Identity);
        }
        Ok(Some(export.identity))
    }

    /// Install the sole served-Bank publisher at bootstrap. Subsequent step/root
    /// refresh publications are inside this feed's terminal-failure boundary.
    /// Use attach_bridge with the actual backend to include account-update fanout.
    pub fn attach_bank_bridge(&mut self, bridge: Arc<bm_bridge::Bridge>) -> Result<(), FeedError> {
        self.attach_bridge_inner(bridge, None)
    }

    /// Attach Bank publication and bounded rooted-account fanout. The backend
    /// must be the same owner transferred with the bootstrap Bank to this feed.
    pub fn attach_bridge(
        &mut self,
        bridge: Arc<bm_bridge::Bridge>,
        backend: Arc<bm_acc_seam::View>,
    ) -> Result<(), FeedError> {
        self.attach_bridge_inner(bridge, Some(backend))
    }

    fn attach_bridge_inner(
        &mut self,
        bridge: Arc<bm_bridge::Bridge>,
        backend: Option<Arc<bm_acc_seam::View>>,
    ) -> Result<(), FeedError> {
        self.ready()?;
        if self.publisher.is_some() || self.banks.len() != 1 || self.selected.is_some() {
            return Err(FeedError::Handoff(
                "bank bridge must attach at bootstrap".into(),
            ));
        }
        self.terminal = true;
        self.publisher = Some(
            crate::bridge::BankPublisher::new(&self.driver, bridge, backend)
                .map_err(FeedError::Handoff)?,
        );
        self.terminal = false;
        Ok(())
    }

    fn publish_banks(&mut self) -> Result<(), FeedError> {
        if let Some(publisher) = &mut self.publisher {
            publisher
                .publish(&self.driver)
                .map_err(FeedError::Handoff)?;
        }
        Ok(())
    }

    /// Stop moving-commitment serving and retain the last actually served
    /// confirmed obligation while the caller keeps ingress/replay alive to root
    /// it. New drain-only publications cannot move that obligation forward.
    pub fn begin_shutdown(&mut self) -> Result<(), FeedError> {
        self.ready()?;
        if let Some(publisher) = &self.publisher {
            publisher.begin_shutdown();
        }
        Ok(())
    }

    pub fn checkpoint_ready(&self) -> Result<bool, FeedError> {
        self.ready()?;
        Ok(!self.refresh_pending
            && self.in_flight.is_empty()
            && self
                .publisher
                .as_ref()
                .is_none_or(|publisher| publisher.obligation.is_none()))
    }

    fn check_published_root(&self, proposal: &RootAuthorization) -> Result<(), FeedError> {
        let Some(obligation) = self
            .publisher
            .as_ref()
            .and_then(|publisher| publisher.obligation)
        else {
            return Ok(());
        };
        let compatible = if obligation.slot <= proposal.root.slot {
            proposal.source_lineage.contains(&obligation)
        } else {
            let mut cursor = obligation;
            while cursor.slot > proposal.root.slot {
                cursor = self
                    .banks
                    .get(&cursor.slot)
                    .filter(|bank| bank.bank == cursor)
                    .and_then(|bank| bank.parent)
                    .filter(|parent| parent.slot < cursor.slot)
                    .ok_or(FeedError::Identity)?;
            }
            cursor == proposal.root
        };
        if !compatible {
            return Err(FeedError::Handoff(
                "root excludes the served confirmed Bank lifetime".into(),
            ));
        }
        Ok(())
    }

    /// Select exact replacement originals explicitly, using actual commitment
    /// duplicate confirmation. No hash is inferred from block IDs or shreds.
    pub fn propose_replacement(
        &self,
        stale: FrozenBankIdentity,
        replacement_hash: Hash,
        originals: CompletedSlotVersion,
    ) -> Result<ReplacementAuthorization, FeedError> {
        self.ready()?;
        if self.refresh_pending {
            return Err(FeedError::RootRefreshPending);
        }
        if self.window.root() != self.root.slot {
            return Err(FeedError::Identity);
        }
        self.bank(stale)?;
        let parent = self
            .banks
            .get(&originals.parent_slot)
            .filter(|bank| bank.block_id == originals.parent_block_id)
            .ok_or(FeedError::Identity)?
            .bank;
        let plan = self
            .driver
            .propose_replacement(stale, replacement_hash, parent, originals)?;
        if self
            .publisher
            .as_ref()
            .and_then(|publisher| publisher.obligation)
            .is_some_and(|id| plan.invalidation.retired.contains(&id))
        {
            return Err(FeedError::Handoff(
                "replacement would retire the served confirmed Bank".into(),
            ));
        }
        for id in &plan.invalidation.retired {
            let old = self.bank(*id)?.originals.ok_or(FeedError::Identity)?;
            if old == originals {
                return Err(FeedError::Identity);
            }
        }
        Ok(plan)
    }

    /// Bind a completed replacement to the current native duplicate-repair
    /// target. The target is a Bank hash, never inferred from the shred version
    /// or block ID. All exact-lifetime and served-confirmed checks are repeated
    /// by `propose_replacement` and again immediately before retirement.
    pub fn propose_duplicate_replacement(
        &self,
        stale: FrozenBankIdentity,
        originals: CompletedSlotVersion,
    ) -> Result<Option<ReplacementAuthorization>, FeedError> {
        self.ready()?;
        if self.refresh_pending {
            return Ok(None);
        }
        // Retirement needs a quiescent pipeline; re-evaluate after the
        // in-flight attempts settle.
        if !self.in_flight.is_empty() {
            return Ok(None);
        }
        let Some(target) = self.window.duplicate_repair(stale.slot) else {
            return Ok(None);
        };
        if target.expected_bank_hash == stale.hash {
            return Ok(None);
        }
        self.propose_replacement(stale, target.expected_bank_hash, originals)
            .map(Some)
    }

    /// Dump exact descendants deepest first, then admit ONLY the explicitly
    /// selected replacement on a subsequent step. Read-only preflight refusals
    /// preserve the feed; any interrupted ownership handoff poisons it.
    pub fn retire_replacement(
        &mut self,
        proposal: &ReplacementAuthorization,
    ) -> Result<(), FeedError> {
        self.ready()?;
        // The driver refuses retirement with executing attempts; the runner
        // gates on quiescence and re-queues the request.
        if !self.in_flight.is_empty() {
            return Err(FeedError::Handoff(
                "replacement retirement requires a quiescent replay pipeline".into(),
            ));
        }
        if self.propose_replacement(
            proposal.invalidation.stale,
            proposal.invalidation.replacement_hash,
            proposal.originals,
        )? != *proposal
        {
            return Err(DriverError::StaleReplacement.into());
        }
        let retiring = proposal
            .invalidation
            .retired
            .iter()
            .map(|id| {
                self.bank(*id)?
                    .originals
                    .ok_or(FeedError::Identity)
                    .map(|original| (id.slot, original.version_tag))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let extra = retiring
            .iter()
            .filter(|key| !self.retired_versions.contains(key))
            .count();
        if self.retired_versions.len().saturating_add(extra) > self.repair_limit {
            return Err(DriverError::Capacity.into());
        }
        self.terminal = true;
        self.retired_versions.extend(retiring);
        self.driver.retire_replacement(proposal)?;
        for id in &proposal.invalidation.retired {
            let old = self.banks.remove(&id.slot).ok_or(FeedError::Identity)?;
            let originals = old.originals.ok_or(FeedError::Identity)?;
            self.window
                .take_slot_version(id.slot, originals.version_tag)?;
        }
        self.selected = self
            .selected
            .filter(|id| !proposal.invalidation.retired.contains(id));
        // Retirement invalidates repair projection just as root pruning does.
        self.refresh_pending = true;
        self.terminal = false;
        Ok(())
    }

    /// Run a synchronous publication/event observer against read-only projections.
    /// Adapter errors and unwinds latch the same feed that owns root authority.
    /// Publication adapters should use this boundary rather than independently
    /// handling an error after a successful step. No mutable Bank escapes.
    pub fn observe<T>(
        &mut self,
        observer: impl FnOnce(&Self) -> Result<T, String>,
    ) -> Result<T, FeedError> {
        self.ready()?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer(self))) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => {
                self.abort();
                Err(FeedError::Handoff(error))
            }
            Err(payload) => {
                self.abort();
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// Terminal external ingress/publication failure; this never authorizes reuse.
    pub fn abort(&mut self) {
        self.terminal = true;
        // Join executing workers so native pool/bank teardown cannot race a
        // dropped feed; their results are discarded with the terminal session.
        // The completion channel bounds the pipeline, so draining it first
        // guarantees every worker's final send cannot block.
        while let Ok(done) = self.completions.try_recv() {
            if let Some(flight) = self.in_flight.remove(&done.slot) {
                let _ = flight.join.join();
            }
        }
        for (_, flight) in std::mem::take(&mut self.in_flight) {
            let _ = flight.join.join();
        }
    }

    /// Preserve signed transactions through native authorization and root-bank
    /// filtering. Transport preverification does not replace native intake.
    pub fn observe_gossip_transactions(
        &mut self,
        transactions: &[solana_transaction::Transaction],
    ) -> Result<(), FeedError> {
        self.ready()?;
        self.terminal = true;
        let result = self.driver.observe_gossip_transactions(transactions);
        if !self.driver.is_terminal() && matches!(result, Err(DriverError::Capacity)) {
            self.terminal = false;
            return Err(DriverError::Capacity.into());
        }
        result?;
        self.repair_dirty = true;
        self.terminal = false;
        Ok(())
    }

    /// Acknowledge the exact pending root under the feed's failure latch. Install
    /// authenticated ROOT-bank admission rules and refresh repair after pruning.
    /// The callback receives only the immutable native driver projection surface.
    /// Success attests completion, not merely scheduling work for another thread.
    pub fn refresh_root(
        &mut self,
        expected: FrozenBankIdentity,
        refresh: impl FnOnce(&Driver, &ShredWindow, FrozenBankIdentity) -> Result<(), String>,
    ) -> Result<(), FeedError> {
        self.ready()?;
        if !self.refresh_pending || expected != self.root {
            return Err(FeedError::Identity);
        }
        self.terminal = true;
        refresh(&self.driver, &self.window, expected).map_err(FeedError::Handoff)?;
        if self.window.root() != expected.slot {
            return Err(FeedError::Identity);
        }
        self.install_repair_selection()?;
        self.publish_banks()?;
        self.refresh_pending = false;
        self.terminal = false;
        Ok(())
    }

    fn install_repair_selection(&mut self) -> Result<(), FeedError> {
        let originals = self
            .banks
            .values()
            .filter(|bank| bank.bank.slot > self.root.slot)
            .map(|bank| {
                bank.originals
                    .map(|originals| (bank.bank, originals))
                    .ok_or(FeedError::Identity)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut selection = self.driver.repair_selection(&self.window, &originals)?;
        for &(slot, tag) in &self.retired_versions {
            if let Some(version) = self.window.repair_version(slot, tag) {
                selection.invalid_versions.insert((slot, version));
            }
        }
        self.window.set_repair_selection(selection);
        Ok(())
    }

    /// Cheap scheduling gate for the live runner's scan: a published parent
    /// Bank at this slot exists, so a completion hint above it is worth a
    /// window export and leader lookup. Exact block-id compatibility is
    /// still checked by admission.
    pub fn parent_executed(&self, parent_slot: u64) -> bool {
        self.banks.contains_key(&parent_slot)
    }

    /// True when a step has real work waiting: a finished worker completion
    /// or a held root proposal to apply. The live runner skips otherwise-idle
    /// steps whose full policy/repair pass would only burn coordinator CPU.
    pub fn needs_step(&self) -> bool {
        !self.completions.is_empty() || self.pending_root.is_some()
    }

    /// Originals of an already-prepared slot (ledger-admitted, awaiting its
    /// frozen parent), so the live scan can schedule the attach without
    /// re-exporting the window version.
    pub fn prepared_originals(&self, slot: u64) -> Option<CompletedSlotVersion> {
        self.prepared.get(&slot).copied()
    }

    /// Prepared-runway length for the live runner's prepare pacing.
    pub fn prepared_len(&self) -> usize {
        self.prepared.len()
    }

    /// Parent-independent preparation of one completion hint: window export,
    /// shred verification and ledger insertion, registering the slot for a
    /// later attach once its exact frozen parent publishes. Returns None
    /// when the window cannot export the version yet.
    pub fn prepare_candidate(
        &mut self,
        hint: bm_shred::SlotComplete,
        leader: SlotLeader,
        shred_version: u16,
        max_bytes: usize,
        pool: &Arc<rayon::ThreadPool>,
    ) -> Result<Option<CompletedSlotVersion>, FeedError> {
        self.ready()?;
        let Some(originals) = self.completed_hint(hint, max_bytes)? else {
            return Ok(None);
        };
        if self.banks.contains_key(&originals.slot)
            || self.in_flight.contains_key(&originals.slot)
            || self.prepared.contains_key(&originals.slot)
        {
            return Ok(Some(originals));
        }
        let prepared = self.driver.prepare_window(
            &self.window,
            originals,
            leader,
            shred_version,
            Some(pool),
        )?;
        if let Some(prepared) = prepared
            && self
                .prepared
                .insert(prepared.expected.slot, prepared.expected)
                .is_none()
        {
            self.repair_dirty = true;
        }
        Ok(self.prepared.get(&originals.slot).copied())
    }

    /// True when no admitted attempt is executing. The live runner gates
    /// explicit replacement retirement on this; root application needs no
    /// such gate (pruning drops in-flight off-lineage attempts harmlessly).
    pub fn pipeline_quiescent(&self) -> bool {
        self.in_flight.is_empty()
    }

    /// Drain every finished worker completion. Successfully frozen Banks are
    /// pre-published (driver retained + feed map) so the next linear child
    /// can be admitted BEFORE the full settle (notification fence, policy,
    /// gossip) runs; the settle overlaps the next worker's execution.
    fn receive_completions(&mut self, stash: &mut Vec<StashedSettle>) -> Result<(), FeedError> {
        while let Ok(done) = self.completions.try_recv() {
            let Some(flight) = self.in_flight.remove(&done.slot) else {
                return Err(FeedError::Identity);
            };
            if flight.join.join().is_err() && done.result.is_ok() {
                // The worker delivered success but panicked afterwards; its
                // native producers are joined by execution, so only a broken
                // worker wrapper can get here. Fail closed.
                return Err(FeedError::Handoff(
                    "replay worker panicked after delivering its result".into(),
                ));
            }
            let expected = flight.expected;
            let parent = flight.parent;
            let wall_ms = flight.admitted_at.elapsed().as_millis() as u64;
            if let Ok(replayed) = &done.result
                && let Some(identity) = FrozenBankIdentity::of(&replayed.bank)
            {
                self.driver.pre_register_bank(identity);
                self.banks.insert(
                    identity.slot,
                    FeedBank {
                        bank: identity,
                        parent: Some(parent),
                        block_id: expected.block_id,
                        originals: Some(expected),
                    },
                );
                self.retired_versions
                    .remove(&(identity.slot, expected.version_tag));
            }
            stash.push(StashedSettle {
                expected,
                wall_ms,
                result: done.result,
            });
        }
        Ok(())
    }

    /// Full coordinator settle for pre-published completions: notification
    /// fence, policy/commitment admission and publication bookkeeping.
    fn settle_completions(
        &mut self,
        stash: Vec<StashedSettle>,
        result: &mut FeedStep,
    ) -> Result<(), FeedError> {
        for settled in stash {
            if settled.wall_ms > 300 {
                tracing::info!(
                    slot = settled.expected.slot,
                    wall_ms = settled.wall_ms,
                    "slot pipeline wall time"
                );
            }
            if let Some(executed) = self
                .driver
                .complete_window(settled.expected, settled.result)?
            {
                let bank = self.banks.get(&executed.bank.slot).cloned();
                result.executed.push(executed.bank.slot);
                if let Some(bank) = bank {
                    result.progress = FeedProgress::Executed(bank);
                }
            }
        }
        Ok(())
    }

    fn record_executed(
        &mut self,
        executed: crate::driver::ExecutedSlot,
        parent: FrozenBankIdentity,
        result: &mut FeedStep,
    ) -> FeedBank {
        let bank = FeedBank {
            bank: executed.bank,
            parent: Some(parent),
            block_id: executed.originals.block_id,
            originals: Some(executed.originals),
        };
        self.retired_versions
            .remove(&(bank.bank.slot, executed.originals.version_tag));
        result.executed.push(bank.bank.slot);
        self.banks.insert(bank.bank.slot, bank);
        bank
    }

    /// Dispatch one admitted attempt: inline on this thread while the pipeline
    /// is serial (depth one, preserving the historical synchronous behavior),
    /// otherwise onto a bounded replay worker.
    fn dispatch_attempt(
        &mut self,
        attempt: crate::driver::WindowAttempt,
        parent: FrozenBankIdentity,
        pool: &Arc<rayon::ThreadPool>,
        result: &mut FeedStep,
    ) -> Result<FeedProgress, FeedError> {
        let slot = attempt.slot();
        let expected = attempt.expected;
        if self.pipeline.get() == 1 {
            let ledger = self.driver.ledger_handle();
            let (votes, statuses) = self.driver.notification_senders();
            let executed =
                crate::driver::Driver::execute_attempt(&ledger, pool, &votes, &statuses, attempt);
            return match self.driver.complete_window(expected, executed)? {
                Some(executed) => {
                    let bank = self.record_executed(executed, parent, result);
                    Ok(FeedProgress::Executed(bank))
                }
                // Root application pruned this attempt's Bank while it was
                // admitted; nothing to publish or wait for.
                None => Ok(FeedProgress::AwaitingData),
            };
        }
        let ledger = self.driver.ledger_handle();
        let (votes, statuses) = self.driver.notification_senders();
        let done = self.done_sender.clone();
        let pool = Arc::clone(pool);
        let join = std::thread::Builder::new()
            .name(format!("bmSlotReplay{slot}"))
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    crate::driver::Driver::execute_attempt(
                        &ledger, &pool, &votes, &statuses, attempt,
                    )
                }))
                .unwrap_or_else(|_| Err(ReplayError::Interrupted));
                let _ = done.send(AttemptDone { slot, result });
            })
            .map_err(|_| FeedError::Handoff("replay worker spawn failed".into()))?;
        self.in_flight.insert(
            slot,
            InFlightAttempt {
                expected,
                parent,
                admitted_at: std::time::Instant::now(),
                join,
            },
        );
        result.admitted.push(slot);
        Ok(FeedProgress::Admitted { slot })
    }

    pub fn step(
        &mut self,
        candidates: Vec<FeedCandidate>,
        pool: &Arc<rayon::ThreadPool>,
    ) -> Result<FeedStep, FeedError> {
        self.ready()?;
        let mut result = FeedStep {
            progress: FeedProgress::AwaitingData,
            selected: self.selected,
            applied_root: None,
            ..Default::default()
        };
        if self.refresh_pending {
            result.progress = FeedProgress::AwaitingRootRefresh(self.root);
            return Ok(result);
        }
        self.terminal = true;
        self.step_inner(candidates, pool, &mut result)?;
        let progressed = !result.executed.is_empty()
            || !result.admitted.is_empty()
            || result.applied_root.is_some()
            || self.refresh_pending;
        if progressed || self.repair_dirty {
            self.install_repair_selection()?;
            self.repair_dirty = false;
        }
        self.terminal = false;
        Ok(result)
    }

    fn step_inner(
        &mut self,
        candidates: Vec<FeedCandidate>,
        pool: &Arc<rayon::ThreadPool>,
        result: &mut FeedStep,
    ) -> Result<(), FeedError> {
        if self.window.root() != self.root.slot {
            return Err(FeedError::Identity);
        }
        // Receive finished attempts and pre-publish their frozen Banks, then
        // admit the next candidates BEFORE the full settle so a linear chain
        // overlaps coordinator work with the next worker's execution.
        let mut stash = Vec::new();
        self.receive_completions(&mut stash)?;
        let had_candidates = !candidates.is_empty();
        for (index, candidate) in candidates.into_iter().enumerate() {
            let originals = candidate.originals;
            let outcome = if let Some(old) = self.banks.get(&originals.slot) {
                if old.originals == Some(originals) {
                    FeedProgress::AlreadyExecuted(old.bank)
                } else {
                    FeedProgress::ReplacementRequired {
                        retained: old.bank,
                        requested: originals,
                    }
                }
            } else if self.in_flight.contains_key(&originals.slot) {
                // A duplicate-version or re-emitted completion hint for a slot
                // whose attempt is executing right now. It is neither an
                // identity failure nor executable work: keep it queued and
                // resolve it (already-executed or replacement) once the
                // attempt settles.
                FeedProgress::AwaitingData
            } else if self.in_flight.contains_key(&originals.slot) {
                // A duplicate-version or re-emitted completion hint for a slot
                // whose attempt is executing right now: defer until settle.
                FeedProgress::AwaitingData
            } else if self.prepared.contains_key(&originals.slot)
                && let Some(parent) = self
                    .banks
                    .get(&originals.parent_slot)
                    .filter(|b| b.block_id == originals.parent_block_id)
            {
                // Prepared ahead of the parent: attach is validation, child
                // construction and capture open only.
                let parent = parent.bank;
                match self.driver.attach_window(originals.slot, parent) {
                    Ok(attempt) => self.dispatch_attempt(attempt, parent, pool, result)?,
                    Err(
                        DriverError::Capacity
                        | DriverError::Window(WindowError::ExportBudget { .. }),
                    ) if !self.driver.is_terminal() => FeedProgress::Capacity,
                    Err(e) => return Err(e.into()),
                }
            } else if let Some(parent) = self
                .banks
                .get(&originals.parent_slot)
                .filter(|b| b.block_id == originals.parent_block_id)
            {
                let parent = parent.bank;
                match self.driver.admit_window(
                    &self.window,
                    originals,
                    parent,
                    candidate.leader,
                    candidate.shred_version,
                    Some(pool),
                ) {
                    Ok(Some(attempt)) => self.dispatch_attempt(attempt, parent, pool, result)?,
                    Ok(None) => FeedProgress::AwaitingData,
                    Err(
                        DriverError::Capacity
                        | DriverError::Window(WindowError::ExportBudget { .. }),
                    ) if !self.driver.is_terminal() => FeedProgress::Capacity,
                    Err(e) => return Err(e.into()),
                }
            } else {
                FeedProgress::MissingParent {
                    slot: originals.parent_slot,
                    block_id: originals.parent_block_id,
                }
            };
            // The first candidate's outcome drives the reported progress,
            // exactly as the historical single-candidate step did.
            if index == 0 {
                result.progress = outcome;
            }
        }
        // Full settle now that the next attempts are already executing.
        self.settle_completions(stash, result)?;
        let tail_started = std::time::Instant::now();
        if let Some(selected) = self.driver.select()? {
            self.selected = Some(selected);
        }
        result.selected = self.selected;
        // Publish freeze/confirmation transitions before root pruning can retire
        // their slots. Root-account batches remain fenced by successful rooting
        // and the required ingress refresh below.
        let publish_started = std::time::Instant::now();
        self.publish_banks()?;
        let publish_ms = publish_started.elapsed().as_millis() as u64;
        let select_ms = tail_started.elapsed().as_millis() as u64;
        let root_started = std::time::Instant::now();
        // Batch root applications: holding the newest proposal until the
        // executed frontier is ROOT_BATCH_LAG above the applied root (or the
        // feed has nothing else to do) amortizes native squash, ledger
        // rooting and ingress refresh across slots. The proposal binds exact
        // frozen lifetimes and nothing between proposals can invalidate it.
        if let Some(proposal) = self.driver.propose_root()? {
            self.pending_root = Some(proposal);
        }
        let frontier_lag = self
            .banks
            .keys()
            .next_back()
            .map(|slot| slot.saturating_sub(self.root.slot))
            .unwrap_or(0);
        let idle = !had_candidates
            && result.executed.is_empty()
            && result.admitted.is_empty()
            && self.in_flight.is_empty();
        if self.pending_root.is_some() && (frontier_lag >= ROOT_BATCH_LAG || idle) {
            let proposal = self.pending_root.take().expect("checked");
            self.check_published_root(&proposal)?;
            let publication = self
                .publisher
                .as_ref()
                .map(|publisher| publisher.capture_root(&proposal))
                .transpose()
                .map_err(FeedError::Handoff)?;
            match self.driver.apply_root(&proposal)? {
                RootApplication::Applied => {
                    if let Some(publication) = publication {
                        self.publisher
                            .as_mut()
                            .ok_or(FeedError::Identity)?
                            .stage_root(publication)
                            .map_err(FeedError::Handoff)?;
                    }
                    let applied = self.driver.root()?;
                    self.root = applied;
                    let mut retained = BTreeMap::new();
                    for (&slot, &bank) in &self.banks {
                        if bank.bank == applied {
                            retained.insert(
                                slot,
                                FeedBank {
                                    parent: None,
                                    ..bank
                                },
                            );
                        } else if bank.parent.is_some_and(|p| {
                            retained
                                .get(&p.slot)
                                .is_some_and(|b: &FeedBank| b.bank == p)
                        }) {
                            retained.insert(slot, bank);
                        }
                    }
                    self.banks = retained;
                    self.selected = self.selected.filter(|selected| {
                        self.banks
                            .get(&selected.slot)
                            .is_some_and(|b| b.bank == *selected)
                    });
                    result.selected = self.selected;
                    self.window.prune_below(applied.slot)?;
                    self.retired_versions
                        .retain(|(slot, _)| *slot > applied.slot);
                    self.refresh_pending = true;
                    result.applied_root = Some(proposal);
                }
            }
        }
        let root_ms = root_started.elapsed().as_millis() as u64;
        if publish_ms + root_ms > 100 {
            tracing::info!(
                publish_ms,
                root_ms,
                select_ms,
                "slow feed publish/root phase"
            );
        }
        Ok(())
    }

    pub fn into_checkpoint_root(
        self,
        expected: FrozenBankIdentity,
    ) -> Result<FeedCheckpoint, FeedError> {
        self.ready()?;
        if self
            .publisher
            .as_ref()
            .is_some_and(|publisher| publisher.obligation.is_some())
        {
            return Err(FeedError::Handoff(
                "served confirmed Bank has not reached the applied root".into(),
            ));
        }
        if let Some(publisher) = &self.publisher {
            publisher.begin_shutdown();
        }
        if self.refresh_pending {
            return Err(FeedError::RootRefreshPending);
        }
        if !self.in_flight.is_empty() {
            return Err(FeedError::Handoff(
                "replay pipeline attempts have not drained".into(),
            ));
        }
        if expected != self.root {
            return Err(FeedError::Identity);
        }
        let bank = self.driver.into_checkpoint_root(expected)?;
        Ok(FeedCheckpoint { bank })
    }
}
