//! Synchronous, exclusively owned native feed coordination.
//!
//! Call `step` with an exact completed window identity (or None to drive policy
//! while waiting). Authenticate the SlotLeader, including vote address, and
//! network shred version outside this module. The driver verifies originals.
//! No polling, guessed leaders, corruption retry, or alternate oracle is used.
//!
//! Window/ingress owners must not prune or replace the window independently.
//! After each applied root, `refresh_root` must acknowledge root-bank admission
//! rules and prefilter root. The legacy
//! publisher requires legacy registries and cannot be reused here. The feed installs
//! its exact native HSF/window-generation repair projection after that callback,
//! and refreshes it after ordinary steps. This handoff is also required at startup.
//! Callback errors/unwinds poison
//! the whole feed, as do native execution and oracle observation/root errors.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use bm_shred::{
    EpochStakeCatalog, EpochStakeContext,
    window::{CompletedSlotVersion, ShredWindow, WindowError},
};
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;
use solana_ledger::blockstore::Blockstore;
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;
use thiserror::Error;

use crate::{
    native::FrozenBankIdentity,
    native_driver::{
        NativeBankProjection, NativeDriver, NativeDriverError, NativeDriverLimits,
        NativeReplacementAuthorization, NativeRootApplication,
    },
    native_oracle::{
        NativeExecutedVoteOracle, NativeOracleCheckpoint, NativeOracleLimits, OracleStats,
    },
    shadow::native_policy::{NativePolicyError, NativeRootAuthorization, epoch_stake_context},
};

#[derive(Debug, Error)]
pub enum NativeFeedError {
    #[error("native feed is terminal")]
    Terminal,
    #[error("native feed exact identity or window root differs")]
    Identity,
    #[error("native feed root refresh is awaiting acknowledgement")]
    RootRefreshPending,
    #[error("native feed handoff: {0}")]
    Handoff(String),
    #[error("native executed oracle: {0}")]
    Oracle(String),
    #[error(transparent)]
    Driver(#[from] NativeDriverError),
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
        feed: NativeFeed,
        pool: rayon::ThreadPool,
        leader: Keypair,
        vote: Keypair,
        mint: Keypair,
        last_hash: Hash,
        tick_height: u64,
        control: Option<crate::native::NativeReplay>,
        backend: Option<Arc<bm_native_store::View>>,
        _dir: tempfile::TempDir,
    }
    impl Fixture {
        fn new(banks: usize, oracle_banks: usize) -> Self {
            Self::with_backend(banks, oracle_banks, false)
        }
        fn with_backend(banks: usize, oracle_banks: usize, external: bool) -> Self {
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
            let native_bank = || {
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
                bm_native_store::View::fresh(&dir.path().join("store"), 64 * 1024 * 1024).unwrap()
            });
            let bank = if external {
                Bank::new_from_genesis_with_external_backend(
                    &genesis.genesis_config,
                    Arc::default(),
                    backend.as_ref().unwrap().clone(),
                    Default::default(),
                )
            } else {
                native_bank()
            };
            bank.freeze();
            // Explicit synthetic fixture anchor; production requires bootstrap metadata.
            bank.set_block_id(Some(Hash::new_unique()));
            let last_hash = bank.last_blockhash();
            let tick_height = bank.tick_height();
            let control = external.then(|| {
                let control = native_bank();
                control.freeze();
                control.set_block_id(bank.block_id());
                assert_eq!(control.hash(), bank.hash());
                crate::native::NativeReplay::from_root(control, nz(banks)).unwrap()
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
            let feed = NativeFeed::new(
                bank,
                Blockstore::open(&dir.path().join("ledger")).unwrap(),
                window,
                NativeDriverLimits {
                    banks: nz(banks),
                    slot_bytes: nz(1_000_000),
                    ledger_payload_bytes: nz(100_000_000),
                    vote_channel: nz(1),
                    vote_transactions: nz(64),
                    epoch_contexts: nz(16),
                },
                NativeOracleLimits {
                    banks: nz(oracle_banks),
                    votes: nz(256),
                    checkpoint_bytes: nz(100_000),
                },
                None,
            )
            .unwrap();
            Self {
                feed,
                pool: rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .build()
                    .unwrap(),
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
                    // NativeFeed installs its own exact repair projection.
                    Ok(())
                })
                .unwrap();
        }
        fn candidate(
            &mut self,
            parent: FrozenBankIdentity,
            slot: u64,
            bad_poh: bool,
        ) -> NativeFeedCandidate {
            self.candidate_mode(parent, slot, bad_poh, true, None)
        }
        fn candidate_mode(
            &mut self,
            parent: FrozenBankIdentity,
            slot: u64,
            bad_poh: bool,
            vote: bool,
            transfer: Option<(Pubkey, u64)>,
        ) -> NativeFeedCandidate {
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
            NativeFeedCandidate {
                originals,
                leader: SlotLeader {
                    id: self.leader.pubkey(),
                    vote_address: self.vote.pubkey(),
                },
                shred_version: 17,
            }
        }

        fn predict_root_child(&mut self, candidate: &NativeFeedCandidate) -> Hash {
            let originals = candidate.originals;
            let export = self
                .feed
                .window
                .export_slot_version(originals.slot, originals.version_tag, 1_000_000)
                .unwrap()
                .unwrap();
            let mut ledger = Blockstore::open(&self._dir.path().join("control-ledger")).unwrap();
            crate::native_ingress::NativeIngress::new(1_000_000)
                .admit(&mut ledger, &export, originals, &self.leader.pubkey(), 17)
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
        let mut f = Fixture::new(40, 40);
        let mut parent = f.feed.root().unwrap();
        assert_eq!(
            f.feed.step(None, &f.pool).unwrap().progress,
            NativeFeedProgress::AwaitingRootRefresh(parent)
        );
        f.refresh();
        let mut roots = 0;
        let bootstrap_epochs = f.feed.catalog.snapshot();
        for slot in 1..=100 {
            let candidate = f.candidate(parent, slot, false);
            let originals = candidate.originals;
            let step = f.feed.step(Some(candidate), &f.pool).unwrap();
            let NativeFeedProgress::Executed(bank) = step.progress else {
                panic!("{:?}", step.progress)
            };
            assert_eq!(bank.originals, Some(originals));
            assert_eq!(bank.parent, Some(parent));
            assert_eq!(step.selected, Some(bank.bank));
            parent = bank.bank;
            let ancestry = f.feed.ancestry(parent).unwrap();
            let root_epoch = f
                .feed
                .catalog
                .epoch_schedule()
                .get_epoch(f.feed.root().unwrap().slot);
            assert!(
                f.feed
                    .catalog
                    .snapshot()
                    .keys()
                    .all(|epoch| bootstrap_epochs.contains_key(epoch) || *epoch <= root_epoch)
            );
            assert_eq!(ancestry.first().unwrap().bank, f.feed.root().unwrap());
            assert_eq!(ancestry.last().unwrap().originals, Some(originals));
            if let Some(proposal) = step.applied_root {
                roots += 1;
                assert_eq!(f.feed.window.root(), proposal.root.slot);
                assert_eq!(f.feed.oracle.checkpoint().unwrap().slot, proposal.root.slot);
                assert_eq!(
                    f.feed.step(None, &f.pool).unwrap().progress,
                    NativeFeedProgress::AwaitingRootRefresh(proposal.root)
                );
                f.refresh();
            }
        }
        assert!(roots > 5);
        assert_eq!(f.feed.oracle_stats().mismatched, 0);
        assert!(f.feed.oracle_stats().matched > 5);
        let root = f.feed.root().unwrap();
        assert!(f.feed.catalog.epoch_schedule().get_epoch(root.slot) > 0);
        let original = f.feed.bank(root).unwrap().originals.unwrap();
        let checkpoint = f.feed.into_checkpoint_root(root).unwrap();
        assert_eq!(FrozenBankIdentity::of(&checkpoint.bank), Some(root));
        assert!(checkpoint.bank.parent().is_none());
        assert_eq!(checkpoint.oracle.slot, root.slot);
        assert_eq!(checkpoint.oracle.bank_hash, checkpoint.bank.hash());
        assert_eq!(checkpoint.oracle.block_id, original.block_id);
        assert_eq!(checkpoint.bank.block_id(), Some(original.block_id));
    }

    #[test]
    fn exact_block_parent_missing_data_and_capacity_are_explicit() {
        let mut f = Fixture::new(2, 8);
        f.refresh();
        let root = f.feed.root().unwrap();
        let mut candidate = f.candidate(root, 1, false);
        let actual = candidate.originals;
        candidate.originals.parent_block_id = Hash::new_unique();
        assert!(matches!(
            f.feed.step(Some(candidate), &f.pool).unwrap().progress,
            NativeFeedProgress::MissingParent { .. }
        ));
        let input = |originals| NativeFeedCandidate {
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
            f.feed.step(Some(input(missing)), &f.pool).unwrap().progress,
            NativeFeedProgress::AwaitingData
        );
        let step = f.feed.step(Some(input(actual)), &f.pool).unwrap();
        let NativeFeedProgress::Executed(one) = step.progress else {
            panic!()
        };
        assert_eq!(
            f.feed.step(Some(input(actual)), &f.pool).unwrap().progress,
            NativeFeedProgress::AlreadyExecuted(one.bank)
        );
        let candidate = f.candidate(one.bank, 2, false);
        assert_eq!(
            f.feed.step(Some(candidate), &f.pool).unwrap().progress,
            NativeFeedProgress::Capacity
        );
        assert!(!f.feed.is_terminal());
    }

    #[test]
    fn authorized_replacement_retires_descendants_preserves_old_pin_and_rejects_stale_plan() {
        use solana_account::ReadableAccount;
        let mut f = Fixture::with_backend(16, 16, true);
        f.refresh();
        let root = f.feed.root().unwrap();
        let root_poh = (f.last_hash, f.tick_height);
        let recipient = Pubkey::new_unique();
        let stale = f.candidate_mode(root, 1, false, false, Some((recipient, 2_000_000)));
        let stale_originals = stale.originals;
        let NativeFeedProgress::Executed(stale) =
            f.feed.step(Some(stale), &f.pool).unwrap().progress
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
        assert!(
            f.feed
                .observe_verified_gossip(f.vote.pubkey(), 1, target)
                .unwrap()
        );
        let queued = f
            .feed
            .propose_replacement(stale.bank, target, replacement.originals)
            .unwrap();
        assert_eq!(queued.invalidation.retired, vec![stale.bank]);
        f.feed.step(None, &f.pool).unwrap();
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
        let NativeFeedProgress::Executed(child) =
            f.feed.step(Some(child), &f.pool).unwrap().progress
        else {
            panic!()
        };
        let child_originals = child.originals.unwrap();
        let grandchild = f.candidate_mode(child.bank, 4, false, false, None);
        let NativeFeedProgress::Executed(grandchild) =
            f.feed.step(Some(grandchild), &f.pool).unwrap().progress
        else {
            panic!()
        };
        (f.last_hash, f.tick_height) = stale_poh;
        let sibling = f.candidate_mode(stale.bank, 3, false, false, None);
        let NativeFeedProgress::Executed(sibling) =
            f.feed.step(Some(sibling), &f.pool).unwrap().progress
        else {
            panic!()
        };
        assert!(matches!(
            f.feed.retire_replacement(&queued),
            Err(NativeFeedError::Driver(NativeDriverError::StaleReplacement))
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
        let checkpoint = f.feed.oracle.checkpoint().unwrap();
        f.feed.retire_replacement(&plan).unwrap();
        assert!(f.feed.bank(stale.bank).is_err());
        assert!(f.feed.bank(child.bank).is_err());
        assert_eq!(f.feed.root().unwrap(), root);
        assert_eq!(
            f.feed.oracle.checkpoint().unwrap().oracle_blob,
            checkpoint.oracle_blob
        );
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
        let NativeFeedProgress::Executed(new) =
            f.feed.step(Some(replacement), &f.pool).unwrap().progress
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
        let NativeFeedProgress::Executed(next) = f.feed.step(Some(next), &f.pool).unwrap().progress
        else {
            panic!()
        };
        assert_eq!(next.parent, Some(new.bank));
        assert_ne!(next.bank.bank_id, child.bank.bank_id);
        assert_eq!(f.feed.selected().unwrap(), Some(next.bank));
        assert!(!f.feed.is_terminal());
    }

    #[test]
    fn native_repair_projects_best_path_confirmed_prefix_and_exact_lifetimes() {
        let mut f = Fixture::new(16, 16);
        f.refresh();
        let root = f.feed.root().unwrap();
        let original_poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let NativeFeedProgress::Executed(one) = f.feed.step(Some(input), &f.pool).unwrap().progress
        else {
            panic!()
        };
        let input = f.candidate_mode(one.bank, 2, false, false, None);
        let NativeFeedProgress::Executed(two) = f.feed.step(Some(input), &f.pool).unwrap().progress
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
        f.feed
            .observe_verified_gossip(f.vote.pubkey(), 1, one.bank.hash)
            .unwrap();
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
        let NativeFeedProgress::Executed(sibling) =
            f.feed.step(Some(input), &f.pool).unwrap().progress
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
    fn native_repair_keeps_attested_descendants_after_dump_and_preadmits_retention() {
        let mut f = Fixture::new(8, 8);
        f.refresh();
        let root = f.feed.root().unwrap();
        let poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let NativeFeedProgress::Executed(one) = f.feed.step(Some(input), &f.pool).unwrap().progress
        else {
            panic!()
        };
        let input = f.candidate_mode(one.bank, 2, false, false, None);
        let NativeFeedProgress::Executed(two) = f.feed.step(Some(input), &f.pool).unwrap().progress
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
            assert!(
                f.feed
                    .observe_verified_gossip(f.vote.pubkey(), slot, hash)
                    .unwrap()
            );
        }
        let plan = f
            .feed
            .propose_replacement(one.bank, targets[0], replacement.originals)
            .unwrap();
        f.feed.repair_limit = 1;
        assert!(matches!(
            f.feed.retire_replacement(&plan),
            Err(NativeFeedError::Driver(NativeDriverError::Capacity))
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
    fn native_bank_publication_follows_real_selection_roots_and_preserves_old_readers() {
        use bm_bridge::Commitment::{Confirmed, Finalized, Processed};
        let mut f = Fixture::with_backend(40, 40, true);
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
            let step = f.feed.step(Some(candidate), &f.pool).unwrap();
            let NativeFeedProgress::Executed(bank) = step.progress else {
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
                    let root = crate::native_bridge::bank_snapshot(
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
    fn served_confirmed_bank_is_sticky_and_protects_native_duplicate_retirement() {
        use bm_bridge::Commitment::Confirmed;
        let mut f = Fixture::with_backend(8, 8, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed.attach_bank_bridge(bridge.clone()).unwrap();
        f.refresh();
        let root = f.feed.root().unwrap();
        let poh = (f.last_hash, f.tick_height);
        let input = f.candidate_mode(root, 1, false, false, None);
        let NativeFeedProgress::Executed(one) = f.feed.step(Some(input), &f.pool).unwrap().progress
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
        f.feed
            .observe_verified_gossip(f.vote.pubkey(), 1, target)
            .unwrap();
        f.feed.step(None, &f.pool).unwrap();
        let served = bridge.pin_bank(Confirmed).unwrap();
        assert_eq!(served.bank.identity().bank_hash, one.bank.hash.to_bytes());
        assert_eq!(served.attested.unwrap().bank_hash, target.to_bytes());
        f.feed.step(None, &f.pool).unwrap();
        assert!(Arc::ptr_eq(
            &served.bank,
            &bridge.pin_bank(Confirmed).unwrap().bank
        ));
        assert!(matches!(
            f.feed
                .propose_replacement(one.bank, target, replacement.originals),
            Err(NativeFeedError::Handoff(_))
        ));
        assert!(
            !f.feed.is_terminal(),
            "read-only refusal precedes retirement"
        );
        assert!(f.feed.bank(one.bank).is_ok());
    }

    #[test]
    fn failed_root_refresh_never_publishes_staged_account_updates_or_checkpoint() {
        let mut f = Fixture::with_backend(40, 40, true);
        let bridge = bm_bridge::Bridge::new();
        f.feed
            .attach_bridge(bridge.clone(), f.backend.as_ref().unwrap().clone())
            .unwrap();
        let batches = bridge.accounts_hub.subscribe(128);
        f.refresh();
        let mut parent = f.feed.root().unwrap();
        for slot in 1..=40 {
            let candidate = f.candidate(parent, slot, false);
            let step = f.feed.step(Some(candidate), &f.pool).unwrap();
            let NativeFeedProgress::Executed(bank) = step.progress else {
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
    fn oracle_observation_native_corruption_and_refresh_failures_poison_feed() {
        for oracle_overflow in [false, true] {
            let mut f = Fixture::new(8, if oracle_overflow { 1 } else { 8 });
            f.refresh();
            let root = f.feed.root().unwrap();
            let candidate = f.candidate(root, 1, !oracle_overflow);
            assert!(f.feed.step(Some(candidate), &f.pool).is_err());
            assert!(f.feed.is_terminal());
            assert!(matches!(
                f.feed.step(None, &f.pool),
                Err(NativeFeedError::Terminal)
            ));
            assert!(f.feed.into_checkpoint_root(root).is_err());
        }
        for unwind in [false, true] {
            let mut f = Fixture::new(8, 8);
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
            let mut f = Fixture::new(8, 8);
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
}

/// Metadata only: no native mutation authority and no inferred slot-only parent.
/// Bootstrap has no originals; every executed Bank preserves the original export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeFeedBank {
    pub bank: FrozenBankIdentity,
    pub parent: Option<FrozenBankIdentity>,
    pub block_id: Hash,
    pub originals: Option<CompletedSlotVersion>,
}

pub struct NativeFeedCandidate {
    pub originals: CompletedSlotVersion,
    /// Already authenticated schedule identity, never derived from a shred signer.
    pub leader: SlotLeader,
    pub shred_version: u16,
}

#[derive(Debug, PartialEq, Eq)]
pub enum NativeFeedProgress {
    AwaitingData,
    MissingParent {
        slot: u64,
        block_id: Hash,
    },
    Capacity,
    AlreadyExecuted(FrozenBankIdentity),
    /// Conflicting arrivals never authorize retirement; use the explicit proposal API.
    ReplacementRequired {
        retained: FrozenBankIdentity,
        requested: CompletedSlotVersion,
    },
    Executed(NativeFeedBank),
    AwaitingRootRefresh(FrozenBankIdentity),
}

#[derive(Debug)]
pub struct NativeFeedStep {
    pub progress: NativeFeedProgress,
    pub selected: Option<FrozenBankIdentity>,
    pub applied_root: Option<NativeRootAuthorization>,
    pub oracle_deferred: bool,
}

/// Both artifacts must be serialized in the SAME checkpoint generation. This is
/// a scheduler-drained root handoff, not a clean-store receipt or provenance check.
pub struct NativeFeedCheckpoint {
    pub bank: Arc<Bank>,
    pub oracle: NativeOracleCheckpoint,
}

pub struct NativeFeed {
    driver: NativeDriver,
    oracle: NativeExecutedVoteOracle,
    // Deliberately private: EpochStakeCatalog clones share mutable publication.
    catalog: EpochStakeCatalog,
    banks: BTreeMap<u64, NativeFeedBank>,
    window: Arc<ShredWindow>,
    root: FrozenBankIdentity,
    selected: Option<FrozenBankIdentity>,
    refresh_pending: bool,
    terminal: bool,
    epoch_limit: usize,
    retired_versions: BTreeSet<(u64, Hash)>,
    repair_limit: usize,
    publisher: Option<crate::native_bridge::BankPublisher>,
}

impl NativeFeed {
    /// Transfer exclusive native Bank/ledger ownership. `saved`, when present,
    /// must belong to the same classified clean generation as the restored Bank.
    pub fn new(
        root: Bank,
        ledger: Blockstore,
        window: Arc<ShredWindow>,
        driver_limits: NativeDriverLimits,
        oracle_limits: NativeOracleLimits,
        saved: Option<&NativeOracleCheckpoint>,
    ) -> Result<Self, NativeFeedError> {
        Self::new_with_execution(
            root,
            ledger,
            window,
            driver_limits,
            oracle_limits,
            saved,
            crate::native_driver::NativeExecution::Rayon,
        )
    }

    /// Select native execution ownership before any child admission. Both paths
    /// use the same exact per-attempt vote/status capture and publication rules.
    pub fn new_with_execution(
        root: Bank,
        ledger: Blockstore,
        window: Arc<ShredWindow>,
        driver_limits: NativeDriverLimits,
        oracle_limits: NativeOracleLimits,
        saved: Option<&NativeOracleCheckpoint>,
        execution: crate::native_driver::NativeExecution,
    ) -> Result<Self, NativeFeedError> {
        let identity = FrozenBankIdentity::of(&root).ok_or(NativeFeedError::Identity)?;
        let block_id = root.block_id().ok_or(NativeFeedError::Identity)?;
        if window.root() != identity.slot {
            return Err(NativeFeedError::Identity);
        }
        let catalog = EpochStakeCatalog::new(root.epoch_schedule().clone());
        let epoch_limit = driver_limits.epoch_contexts.get();
        let repair_limit = driver_limits.banks.get();
        if root.epoch_stakes_map().len() > epoch_limit {
            return Err(NativeDriverError::Capacity.into());
        }
        for &epoch in root.epoch_stakes_map().keys() {
            catalog
                .publish(epoch_stake_context(&root, epoch).map_err(NativeDriverError::from)?)
                .map_err(|e| NativeFeedError::Oracle(e.to_string()))?;
        }
        let oracle = match saved {
            Some(saved) => NativeExecutedVoteOracle::restore(
                identity,
                block_id,
                saved,
                catalog.clone(),
                oracle_limits,
            ),
            None => NativeExecutedVoteOracle::bootstrap(
                identity,
                block_id,
                catalog.clone(),
                oracle_limits,
            ),
        }
        .map_err(NativeFeedError::Oracle)?;
        let driver = NativeDriver::new_with_execution(root, ledger, driver_limits, execution)?;
        Ok(Self {
            driver,
            oracle,
            catalog,
            window,
            root: identity,
            selected: None,
            banks: BTreeMap::from([(
                identity.slot,
                NativeFeedBank {
                    bank: identity,
                    parent: None,
                    block_id,
                    originals: None,
                },
            )]),
            refresh_pending: true,
            terminal: false,
            epoch_limit,
            retired_versions: BTreeSet::new(),
            repair_limit,
            publisher: None,
        })
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal || self.driver.is_terminal() || self.oracle.is_terminal()
    }

    fn ready(&self) -> Result<(), NativeFeedError> {
        if self.is_terminal() {
            Err(NativeFeedError::Terminal)
        } else {
            Ok(())
        }
    }

    pub fn root(&self) -> Result<FrozenBankIdentity, NativeFeedError> {
        self.ready()?;
        Ok(self.root)
    }
    pub fn selected(&self) -> Result<Option<FrozenBankIdentity>, NativeFeedError> {
        self.ready()?;
        Ok(self.selected)
    }
    pub fn bank(&self, identity: FrozenBankIdentity) -> Result<&NativeFeedBank, NativeFeedError> {
        self.ready()?;
        self.banks
            .get(&identity.slot)
            .filter(|b| b.bank == identity)
            .ok_or(NativeFeedError::Identity)
    }
    /// Applied root first, exact tip last. Retired orphan/ancestor IDs fail.
    pub fn ancestry(
        &self,
        tip: FrozenBankIdentity,
    ) -> Result<Vec<NativeFeedBank>, NativeFeedError> {
        let mut path = vec![];
        let mut cursor = *self.bank(tip)?;
        loop {
            path.push(cursor);
            if cursor.bank == self.root {
                break;
            }
            cursor = *self.bank(cursor.parent.ok_or(NativeFeedError::Identity)?)?;
        }
        path.reverse();
        Ok(path)
    }
    pub fn project_bank(
        &self,
        identity: FrozenBankIdentity,
    ) -> Result<NativeBankProjection, NativeFeedError> {
        self.bank(identity)?;
        Ok(self.driver.project_bank(identity)?)
    }
    /// Owned candidate-specific context. This never publishes into the oracle catalog.
    pub fn epoch_stakes(
        &self,
        identity: FrozenBankIdentity,
        epoch: u64,
    ) -> Result<EpochStakeContext, NativeFeedError> {
        self.bank(identity)?;
        Ok(self.driver.epoch_stakes(identity, epoch)?)
    }
    pub fn oracle_stats(&self) -> &OracleStats {
        self.oracle.stats()
    }

    /// Resolve an asynchronous completion hint against the current window.
    /// No entries are decoded or consumed; payload export is explicitly bounded.
    pub fn completed_hint(
        &self,
        hint: bm_shred::SlotComplete,
        max_bytes: usize,
    ) -> Result<Option<CompletedSlotVersion>, NativeFeedError> {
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
            return Err(NativeFeedError::Identity);
        }
        Ok(Some(export.identity))
    }

    /// Install the sole served-Bank publisher at bootstrap. Subsequent step/root
    /// refresh publications are inside this feed's terminal-failure boundary.
    /// Use attach_bridge with the actual backend to include account-update fanout.
    pub fn attach_bank_bridge(
        &mut self,
        bridge: Arc<bm_bridge::Bridge>,
    ) -> Result<(), NativeFeedError> {
        self.attach_bridge_inner(bridge, None)
    }

    /// Attach Bank publication and bounded rooted-account fanout. The backend
    /// must be the same owner transferred with the bootstrap Bank to this feed.
    pub fn attach_bridge(
        &mut self,
        bridge: Arc<bm_bridge::Bridge>,
        backend: Arc<bm_native_store::View>,
    ) -> Result<(), NativeFeedError> {
        self.attach_bridge_inner(bridge, Some(backend))
    }

    fn attach_bridge_inner(
        &mut self,
        bridge: Arc<bm_bridge::Bridge>,
        backend: Option<Arc<bm_native_store::View>>,
    ) -> Result<(), NativeFeedError> {
        self.ready()?;
        if self.publisher.is_some() || self.banks.len() != 1 || self.selected.is_some() {
            return Err(NativeFeedError::Handoff(
                "bank bridge must attach at bootstrap".into(),
            ));
        }
        self.terminal = true;
        self.publisher = Some(
            crate::native_bridge::BankPublisher::new(&self.driver, bridge, backend)
                .map_err(NativeFeedError::Handoff)?,
        );
        self.terminal = false;
        Ok(())
    }

    fn publish_banks(&mut self) -> Result<(), NativeFeedError> {
        if let Some(publisher) = &mut self.publisher {
            publisher
                .publish(&self.driver)
                .map_err(NativeFeedError::Handoff)?;
        }
        Ok(())
    }

    /// Stop moving-commitment serving and retain the last actually served
    /// confirmed obligation while the caller keeps ingress/replay alive to root
    /// it. New drain-only publications cannot move that obligation forward.
    pub fn begin_shutdown(&mut self) -> Result<(), NativeFeedError> {
        self.ready()?;
        if let Some(publisher) = &self.publisher {
            publisher.begin_shutdown();
        }
        Ok(())
    }

    pub fn checkpoint_ready(&self) -> Result<bool, NativeFeedError> {
        self.ready()?;
        Ok(!self.refresh_pending
            && self
                .publisher
                .as_ref()
                .is_none_or(|publisher| publisher.obligation.is_none()))
    }

    fn check_published_root(
        &self,
        proposal: &NativeRootAuthorization,
    ) -> Result<(), NativeFeedError> {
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
                    .ok_or(NativeFeedError::Identity)?;
            }
            cursor == proposal.root
        };
        if !compatible {
            return Err(NativeFeedError::Handoff(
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
    ) -> Result<NativeReplacementAuthorization, NativeFeedError> {
        self.ready()?;
        if self.refresh_pending {
            return Err(NativeFeedError::RootRefreshPending);
        }
        if self.window.root() != self.root.slot {
            return Err(NativeFeedError::Identity);
        }
        self.bank(stale)?;
        let parent = self
            .banks
            .get(&originals.parent_slot)
            .filter(|bank| bank.block_id == originals.parent_block_id)
            .ok_or(NativeFeedError::Identity)?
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
            return Err(NativeFeedError::Handoff(
                "replacement would retire the served confirmed Bank".into(),
            ));
        }
        for id in &plan.invalidation.retired {
            let old = self.bank(*id)?.originals.ok_or(NativeFeedError::Identity)?;
            if old == originals {
                return Err(NativeFeedError::Identity);
            }
        }
        self.oracle
            .validate_retirement(&plan.invalidation.retired)
            .map_err(NativeFeedError::Oracle)?;
        Ok(plan)
    }

    /// Dump exact descendants deepest first, then admit ONLY the explicitly
    /// selected replacement on a subsequent step. Read-only preflight refusals
    /// preserve the feed; any interrupted ownership handoff poisons it.
    pub fn retire_replacement(
        &mut self,
        proposal: &NativeReplacementAuthorization,
    ) -> Result<(), NativeFeedError> {
        self.ready()?;
        if self.propose_replacement(
            proposal.invalidation.stale,
            proposal.invalidation.replacement_hash,
            proposal.originals,
        )? != *proposal
        {
            return Err(NativeDriverError::StaleReplacement.into());
        }
        let retiring = proposal
            .invalidation
            .retired
            .iter()
            .map(|id| {
                self.bank(*id)?
                    .originals
                    .ok_or(NativeFeedError::Identity)
                    .map(|original| (id.slot, original.version_tag))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let extra = retiring
            .iter()
            .filter(|key| !self.retired_versions.contains(key))
            .count();
        if self.retired_versions.len().saturating_add(extra) > self.repair_limit {
            return Err(NativeDriverError::Capacity.into());
        }
        self.terminal = true;
        self.retired_versions.extend(retiring);
        self.driver.retire_replacement(proposal)?;
        self.oracle
            .retire_captures(&proposal.invalidation.retired)
            .map_err(NativeFeedError::Oracle)?;
        for id in &proposal.invalidation.retired {
            let old = self
                .banks
                .remove(&id.slot)
                .ok_or(NativeFeedError::Identity)?;
            let originals = old.originals.ok_or(NativeFeedError::Identity)?;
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
    ) -> Result<T, NativeFeedError> {
        self.ready()?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer(self))) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => {
                self.abort();
                Err(NativeFeedError::Handoff(error))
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
        self.oracle.abort();
    }

    /// Signature and voted-epoch authorized-voter checks are caller prerequisites.
    /// No gossip message is ever sent to the executed-vote oracle.
    pub fn observe_verified_gossip(
        &mut self,
        voter: Pubkey,
        slot: u64,
        hash: Hash,
    ) -> Result<bool, NativeFeedError> {
        self.ready()?;
        self.terminal = true;
        let result = self.driver.observe_verified_gossip(voter, slot, hash);
        if !self.driver.is_terminal() && matches!(result, Err(NativeDriverError::Capacity)) {
            self.terminal = false;
            return Err(NativeDriverError::Capacity.into());
        }
        let counted = result?;
        self.terminal = false;
        Ok(counted)
    }

    /// Acknowledge the exact pending root under the feed's failure latch. Install
    /// authenticated ROOT-bank admission rules and refresh repair after pruning.
    /// The callback receives only the immutable native driver projection surface.
    /// Success attests completion, not merely scheduling work for another thread.
    pub fn refresh_root(
        &mut self,
        expected: FrozenBankIdentity,
        refresh: impl FnOnce(&NativeDriver, &ShredWindow, FrozenBankIdentity) -> Result<(), String>,
    ) -> Result<(), NativeFeedError> {
        self.ready()?;
        if !self.refresh_pending || expected != self.root {
            return Err(NativeFeedError::Identity);
        }
        self.terminal = true;
        refresh(&self.driver, &self.window, expected).map_err(NativeFeedError::Handoff)?;
        if self.window.root() != expected.slot {
            return Err(NativeFeedError::Identity);
        }
        self.install_repair_selection()?;
        self.publish_banks()?;
        self.refresh_pending = false;
        self.terminal = false;
        Ok(())
    }

    fn install_repair_selection(&mut self) -> Result<(), NativeFeedError> {
        let originals = self
            .banks
            .values()
            .filter(|bank| bank.bank.slot > self.root.slot)
            .map(|bank| {
                bank.originals
                    .map(|originals| (bank.bank, originals))
                    .ok_or(NativeFeedError::Identity)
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

    pub fn step(
        &mut self,
        candidate: Option<NativeFeedCandidate>,
        pool: &rayon::ThreadPool,
    ) -> Result<NativeFeedStep, NativeFeedError> {
        self.ready()?;
        let mut result = NativeFeedStep {
            progress: NativeFeedProgress::AwaitingData,
            selected: self.selected,
            applied_root: None,
            oracle_deferred: false,
        };
        if self.refresh_pending {
            result.progress = NativeFeedProgress::AwaitingRootRefresh(self.root);
            return Ok(result);
        }
        self.terminal = true;
        self.step_inner(candidate, pool, &mut result)?;
        if !self.refresh_pending {
            self.install_repair_selection()?;
        }
        self.terminal = false;
        Ok(result)
    }

    fn step_inner(
        &mut self,
        candidate: Option<NativeFeedCandidate>,
        pool: &rayon::ThreadPool,
        result: &mut NativeFeedStep,
    ) -> Result<(), NativeFeedError> {
        if self.window.root() != self.root.slot {
            return Err(NativeFeedError::Identity);
        }
        if let Some(candidate) = candidate {
            let originals = candidate.originals;
            result.progress = if let Some(old) = self.banks.get(&originals.slot) {
                if old.originals == Some(originals) {
                    NativeFeedProgress::AlreadyExecuted(old.bank)
                } else {
                    NativeFeedProgress::ReplacementRequired {
                        retained: old.bank,
                        requested: originals,
                    }
                }
            } else if let Some(parent) = self
                .banks
                .get(&originals.parent_slot)
                .filter(|b| b.block_id == originals.parent_block_id)
            {
                let parent = parent.bank;
                match self.driver.replay_window(
                    &self.window,
                    originals,
                    parent,
                    candidate.leader,
                    candidate.shred_version,
                    pool,
                ) {
                    Ok(Some(executed)) => {
                        self.oracle
                            .observe_executed(parent, &executed)
                            .map_err(NativeFeedError::Oracle)?;
                        let bank = NativeFeedBank {
                            bank: executed.bank,
                            parent: Some(parent),
                            block_id: originals.block_id,
                            originals: Some(originals),
                        };
                        self.banks.insert(bank.bank.slot, bank);
                        self.retired_versions
                            .remove(&(bank.bank.slot, originals.version_tag));
                        NativeFeedProgress::Executed(bank)
                    }
                    Ok(None) => NativeFeedProgress::AwaitingData,
                    Err(
                        NativeDriverError::Capacity
                        | NativeDriverError::Window(WindowError::ExportBudget { .. }),
                    ) if !self.driver.is_terminal() => NativeFeedProgress::Capacity,
                    Err(e) => return Err(e.into()),
                }
            } else {
                NativeFeedProgress::MissingParent {
                    slot: originals.parent_slot,
                    block_id: originals.parent_block_id,
                }
            };
        }
        if let Some(selected) = self.driver.select()? {
            self.selected = Some(selected);
        }
        result.selected = self.selected;
        // Publish freeze/confirmation transitions before root pruning can retire
        // their slots. Root-account batches remain fenced by successful rooting
        // and the required ingress refresh below.
        self.publish_banks()?;
        if let Some(proposal) = self.driver.propose_root()? {
            // Only the exact proposed ROOT supplies new epochs, never the selected
            // future evidence source or an arbitrary replayed sibling. The private
            // catalog retains historical contexts down to the persistent oracle floor.
            let last = self.catalog.epoch_schedule().get_epoch(proposal.root.slot);
            let first = self.catalog.epoch_schedule().get_epoch(self.oracle.floor());
            for epoch in first..=last {
                if self.catalog.get(epoch).is_some() {
                    continue;
                }
                let context = match self.driver.epoch_stakes(proposal.root, epoch) {
                    Ok(context) => context,
                    Err(NativeDriverError::Policy(NativePolicyError::MissingEpoch(_))) => {
                        result.oracle_deferred = true;
                        return Ok(());
                    }
                    Err(e) => return Err(e.into()),
                };
                if self.catalog.snapshot().len() >= self.epoch_limit {
                    return Err(NativeDriverError::Capacity.into());
                }
                self.catalog
                    .publish(context)
                    .map_err(|e| NativeFeedError::Oracle(e.to_string()))?;
            }
            self.check_published_root(&proposal)?;
            let publication = self
                .publisher
                .as_ref()
                .map(|publisher| publisher.capture_root(&proposal))
                .transpose()
                .map_err(NativeFeedError::Handoff)?;
            match self.driver.apply_root(&proposal, &mut self.oracle)? {
                NativeRootApplication::Deferred => result.oracle_deferred = true,
                NativeRootApplication::Applied => {
                    if let Some(publication) = publication {
                        self.publisher
                            .as_mut()
                            .ok_or(NativeFeedError::Identity)?
                            .stage_root(publication)
                            .map_err(NativeFeedError::Handoff)?;
                    }
                    let applied = self.driver.root()?;
                    self.oracle
                        .note_applied_root(&proposal, applied)
                        .map_err(NativeFeedError::Oracle)?;
                    self.root = applied;
                    let mut retained = BTreeMap::new();
                    for (&slot, &bank) in &self.banks {
                        if bank.bank == applied {
                            retained.insert(
                                slot,
                                NativeFeedBank {
                                    parent: None,
                                    ..bank
                                },
                            );
                        } else if bank.parent.is_some_and(|p| {
                            retained
                                .get(&p.slot)
                                .is_some_and(|b: &NativeFeedBank| b.bank == p)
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
                    self.catalog
                        .prune_below(self.catalog.epoch_schedule().get_epoch(self.oracle.floor()));
                    self.window.prune_below(applied.slot)?;
                    self.retired_versions
                        .retain(|(slot, _)| *slot > applied.slot);
                    self.refresh_pending = true;
                    result.applied_root = Some(proposal);
                }
            }
        }
        Ok(())
    }

    pub fn into_checkpoint_root(
        self,
        expected: FrozenBankIdentity,
    ) -> Result<NativeFeedCheckpoint, NativeFeedError> {
        self.ready()?;
        if self
            .publisher
            .as_ref()
            .is_some_and(|publisher| publisher.obligation.is_some())
        {
            return Err(NativeFeedError::Handoff(
                "served confirmed Bank has not reached the applied root".into(),
            ));
        }
        if let Some(publisher) = &self.publisher {
            publisher.begin_shutdown();
        }
        if self.refresh_pending {
            return Err(NativeFeedError::RootRefreshPending);
        }
        if expected != self.root {
            return Err(NativeFeedError::Identity);
        }
        let oracle = self.oracle.checkpoint().map_err(NativeFeedError::Oracle)?;
        let bank = self.driver.into_checkpoint_root(expected)?;
        Ok(NativeFeedCheckpoint { bank, oracle })
    }
}
