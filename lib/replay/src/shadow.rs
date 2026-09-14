//! Shadow HSF selector — the production fork selection engine since the S7
//! cutover removed the 52% latch.
//!
//! This module runs the vendored
//! [`HeaviestSubtreeForkChoice`](bm_parity::vendored) from the
//! observer-bank design (`docs/design/agave-observer-bank-parity.md`),
//! fed replay-observed latest landed votes through the frozen-bank dirty set
//! (gossip votes never enter subtree weights).
//!
//! The shadow ALSO carries the vendored
//! `LatestValidatorVotesForFrozenBanks` + `UnfrozenGossipVerifiedVoteHashes`
//! pair: replayed votes and verified gossip votes both enter it
//! (hash-exact frozen lookups; unfrozen gossip votes park until their exact
//! `(slot, hash)` freezes). The gossip map feeds switch proofs; the replay
//! dirty set feeds HSF. Replay switch evidence is the unsimulated
//! lockout intervals captured from each bank's live vote-account cache.
//!
//! The voted bank supplies processed serving and its captured bank-state root
//! evidence; the feed's root coordinator adjudicates root ancestry through the
//! observer root writer before any durable write.

use std::collections::{HashMap, HashSet};

use bm_parity::stake_table::VersionedEpochStakes;
use bm_parity::vendored::heaviest_subtree_fork_choice::{HeaviestSubtreeForkChoice, SlotHashKey};
use bm_parity::vendored::latest_validator_votes_for_frozen_banks::LatestValidatorVotesForFrozenBanks;
use bm_parity::vendored::tower_selection as parity_tower_selection;
use bm_parity::vendored::tower_vote_state::TowerVoteState;
use bm_parity::vendored::unfrozen_gossip_verified_vote_hashes::UnfrozenGossipVerifiedVoteHashes;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

// Kept here during the focused native cutover; the crate-root export can move
// to lib.rs when the coordinator adopts the adapter.
#[path = "native_policy.rs"]
pub mod native_policy;

/// One gossip-listener tick's verified votes (voter, voted slot, attested
/// bank hash). Production forwarding is admission-gated by the listener and
/// feed (new positive-stake votes, slot/root bounds and retention capacity);
/// the vendored parking structure then waits for an exact frozen bank.
pub type GossipVoteBatch = Vec<(Pubkey, Slot, Hash)>;

/// Unsimulated landed vote-account root, captured from one live bank cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BankVoteRoot {
    pub voter: Pubkey,
    pub slot: Slot,
    pub stake: u64,
}

/// Vote-threshold projection of pinned Tower::collect_vote_lockouts. Capture
/// from the live bank cache before speculative rollback; ancestor expansion
/// waits until this exact frozen bank joins the HSF. No vote accounts survive
/// this projection. Intervals and latest landed slots are captured BEFORE
/// simulating the bank vote, as in consensus.rs::collect_vote_lockouts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BankVoteLockouts {
    bank_slot: Slot,
    total_stake: u64,
    voted_stakes: parity_tower_selection::VotedStakes,
    vote_slots: HashSet<Slot>,
    lockout_intervals: parity_tower_selection::LockoutIntervals,
    replay_votes: Vec<(Pubkey, Slot)>,
    roots: Vec<BankVoteRoot>,
}

impl BankVoteLockouts {
    pub(crate) fn collect(
        bank_slot: Slot,
        accounts: &solana_vote::vote_account::VoteAccountsHashMap,
    ) -> Self {
        let mut result = Self {
            bank_slot,
            total_stake: 0,
            voted_stakes: Default::default(),
            vote_slots: HashSet::new(),
            lockout_intervals: Vec::new(),
            replay_votes: Vec::new(),
            roots: Vec::new(),
        };
        for (&voter, (stake, account)) in accounts {
            if *stake == 0 {
                continue;
            }
            let mut vote_state = TowerVoteState::from(account.vote_state_view());
            result
                .lockout_intervals
                .extend(vote_state.votes.iter().map(|vote| {
                    parity_tower_selection::LockoutInterval {
                        voter,
                        start: vote.slot(),
                        end: vote.last_locked_out_slot(),
                    }
                }));
            if let Some(slot) = vote_state.last_voted_slot() {
                result.replay_votes.push((voter, slot));
            }
            let start_root = vote_state.root_slot;
            // commitment_service.rs:260-303 reads the LANDED root. The next
            // vote simulation below is only Tower threshold input, never root
            // evidence. Unrooted accounts still contribute to total_stake.
            if let Some(slot) = start_root {
                result.roots.push(BankVoteRoot {
                    voter,
                    slot,
                    stake: *stake,
                });
            }
            vote_state.process_next_vote_slot(bank_slot);
            result
                .vote_slots
                .extend(vote_state.votes.iter().map(|v| v.slot()));
            if start_root != vote_state.root_slot {
                result.vote_slots.extend(start_root);
            }
            result.vote_slots.extend(vote_state.root_slot);
            assert_eq!(vote_state.last_voted_slot(), Some(bank_slot));
            // The newest vote is simulated, not landed. Only the next vote
            // that survived expiration contributes stake (consensus.rs:519-541).
            if let Some(vote) = vote_state.nth_recent_lockout(1) {
                *result.voted_stakes.entry(vote.slot()).or_default() += stake;
            }
            result.total_stake += stake;
        }
        // Capture equality must not depend on the cache HashMap's iteration order.
        result
            .lockout_intervals
            .sort_unstable_by_key(|v| (v.voter, v.start, v.end));
        result.replay_votes.sort_unstable();
        result.roots.sort_unstable_by_key(|root| root.voter);
        result
    }

    /// Production Bank cache, with the same projection as the temporary legacy
    /// caller. The Arc is borrowed only during collection; no cache is rebuilt.
    pub(crate) fn collect_native(bank: &solana_runtime::bank::Bank) -> Self {
        assert!(bank.is_frozen(), "native vote capture before freeze");
        Self::collect(bank.slot(), &bank.vote_accounts())
    }

    /// Epochs for these slots must be available before draining HSF dirty votes.
    pub(crate) fn replay_vote_slots(&self) -> impl Iterator<Item = Slot> + '_ {
        self.replay_votes.iter().map(|(_, slot)| *slot)
    }
}

struct BankVoteStats {
    total_stake: u64,
    voted_stakes: parity_tower_selection::VotedStakes,
    capture: BankVoteLockouts,
    computed: bool,
    unresolved_landed_hash: bool,
}

/// The shadow selector: vendored HSF over retained frozen banks, with a lazily
/// extended epoch-stake table and bank-local switch/threshold statistics.
pub struct ShadowSelector {
    hsf: HeaviestSubtreeForkChoice,
    epoch_stakes: HashMap<Epoch, VersionedEpochStakes>,
    epoch_schedule: EpochSchedule,
    last_best: SlotHashKey,
    /// Agave's latest frozen-bank votes per validator: gossip for switch
    /// proofs, replay dirty votes for subtree weights.
    latest_votes: LatestValidatorVotesForFrozenBanks,
    /// Do not consume a replay update at zero weight while its epoch is missing.
    pending_hsf_votes: HashMap<Pubkey, SlotHashKey>,
    /// Gossip votes for banks not yet frozen, parked by exact
    /// `(slot, hash)` until a matching freeze drains them.
    unfrozen_gossip: UnfrozenGossipVerifiedVoteHashes,
    bank_vote_stats: HashMap<SlotHashKey, BankVoteStats>,
    /// Explicit duplicate dump/repair removals. HSF keeps these historical keys.
    purged_progress: HashSet<SlotHashKey>,
    /// Cumulative best-overall transitions (mirrored to metrics by the feed).
    pub transitions: u64,
}

impl ShadowSelector {
    /// Seed from the committed chain head. The HSF tree root is the
    /// canonical frontier at feed start.
    pub fn new(root: Slot, root_hash: Hash, epoch_schedule: EpochSchedule) -> Self {
        let hsf = HeaviestSubtreeForkChoice::new((root, root_hash));
        Self {
            hsf,
            epoch_stakes: HashMap::new(),
            epoch_schedule,
            last_best: (root, root_hash),
            latest_votes: LatestValidatorVotesForFrozenBanks::default(),
            pending_hsf_votes: HashMap::new(),
            unfrozen_gossip: UnfrozenGossipVerifiedVoteHashes::default(),
            bank_vote_stats: HashMap::new(),
            purged_progress: HashSet::new(),
            transitions: 0,
        }
    }

    /// Ensure the stakes table covers `epoch` (lazily extended from the
    /// driver's stake catalog as votes for new epochs arrive).
    pub fn ensure_epoch<F>(&mut self, epoch: Epoch, fetch: F)
    where
        F: FnOnce(Epoch) -> Option<(HashMap<Pubkey, u64>, u64)>,
    {
        if !self.epoch_stakes.contains_key(&epoch)
            && let Some((stakes, total)) = fetch(epoch)
        {
            self.epoch_stakes
                .insert(epoch, VersionedEpochStakes::new(stakes, total));
        }
    }

    /// A bank froze: insert `(slot, hash)` under its parent key, then drain
    /// any gossip votes parked for exactly this `(slot, hash)` into the
    /// latest-votes map (agave's `remove_slot_hash` replay-stage path).
    pub fn on_frozen_bank(&mut self, slot: Slot, hash: Hash, parent: SlotHashKey) {
        assert!(
            !self.purged_progress.contains(&(slot, hash)),
            "refreezing a purged bank"
        );
        self.hsf.add_new_leaf_slot((slot, hash), Some(parent));
        if let Some(new_frozen_voters) = self.unfrozen_gossip.remove_slot_hash(slot, &hash) {
            for voter in new_frozen_voters {
                self.latest_votes
                    .check_add_vote(voter, slot, Some(hash), false);
            }
        }
    }

    /// Native BankForks has already retired the old lifetime. Replaying identical
    /// protocol bytes may recreate a historical key, but must collect fresh bank
    /// statistics. Keep HSF invalid ancestry/weights/latest votes: production's
    /// duplicate rollback relies on them, even after executable progress is gone.
    /// The legacy multi-version admission contract above remains strict.
    pub(crate) fn on_native_frozen_bank(&mut self, slot: Slot, hash: Hash, parent: SlotHashKey) {
        if self.purged_progress.contains(&(slot, hash)) {
            assert_eq!(self.hsf.ancestors((slot, hash)).first(), Some(&parent));
            assert!(!self.bank_vote_stats.contains_key(&(slot, hash)));
            self.purged_progress.remove(&(slot, hash));
        }
        self.on_frozen_bank(slot, hash, parent);
    }

    pub(crate) fn record_bank_vote_lockouts(
        &mut self,
        bank: SlotHashKey,
        lockouts: &BankVoteLockouts,
    ) {
        assert_eq!(bank.0, lockouts.bank_slot, "foreign bank vote statistics");
        assert!(
            self.hsf.contains_block(&bank),
            "vote statistics for an unfrozen bank"
        );
        assert!(
            !self.purged_progress.contains(&bank),
            "vote statistics for a purged bank"
        );
        let root = self.hsf.tree_root().0;
        let vote_slots: HashSet<_> = lockouts
            .vote_slots
            .iter()
            .copied()
            .filter(|slot| *slot > root)
            .collect();
        let needed: HashSet<_> = vote_slots
            .iter()
            .chain(lockouts.voted_stakes.keys())
            .copied()
            .collect();
        let mut ancestors: HashMap<Slot, HashSet<Slot>> = HashMap::new();
        let mut ambiguous_slots = HashSet::new();
        // Upstream's BankForks is slot-keyed; HSF can retain duplicate versions.
        // Equal slot ancestry is unambiguous here, but differing parents must
        // fail closed rather than choosing a version and claiming duplicate parity.
        // Only keys are used below, never HSF's subtree stake.
        for (key, _) in self.hsf.all_slots_stake_voted_subtree() {
            if needed.contains(&key.0) && !self.purged_progress.contains(key) {
                let slots: HashSet<_> = self
                    .hsf
                    .ancestors(*key)
                    .into_iter()
                    .map(|key| key.0)
                    .collect();
                if let Some(old) = ancestors.get(&key.0) {
                    if old != &slots {
                        ambiguous_slots.insert(key.0);
                    }
                } else {
                    ancestors.insert(key.0, slots);
                }
            }
        }
        if !ambiguous_slots.is_empty() {
            let duplicates: Vec<_> = self
                .hsf
                .all_slots_stake_voted_subtree()
                .filter_map(|(key, _)| ambiguous_slots.contains(&key.0).then_some(*key))
                .collect();
            for key in duplicates {
                if self.hsf.is_duplicate_confirmed(&key) != Some(true)
                    && self.hsf.latest_invalid_ancestor(&key) != Some(key.0)
                {
                    self.hsf.mark_fork_invalid_candidate(&key);
                }
            }
            tracing::warn!(
                ?bank,
                ?ambiguous_slots,
                "duplicate-parent vote statistics unresolved; selection refused"
            );
        }
        let mut voted_stakes = parity_tower_selection::VotedStakes::default();
        // Pinned update_ancestor_voted_stakes, followed by
        // populate_ancestor_voted_stakes (including observed zero entries).
        for (&slot, &stake) in &lockouts.voted_stakes {
            if let Some(parents) = ancestors.get(&slot) {
                *voted_stakes.entry(slot).or_default() += stake;
                for parent in parents {
                    *voted_stakes.entry(*parent).or_default() += stake;
                }
            }
        }
        for slot in vote_slots {
            if let Some(parents) = ancestors.get(&slot) {
                voted_stakes.entry(slot).or_default();
                for parent in parents {
                    voted_stakes.entry(*parent).or_default();
                }
            }
        }
        self.bank_vote_stats.insert(
            bank,
            BankVoteStats {
                total_stake: lockouts.total_stake,
                voted_stakes,
                capture: lockouts.clone(),
                computed: ambiguous_slots.is_empty(),
                unresolved_landed_hash: false,
            },
        );
        // Pinned collect_vote_lockouts resolves landed SLOTS through BankForks,
        // not transaction-attested hashes. An unresolved multi-version slot has
        // no such lookup; it must not manufacture a replay vote.
        let mut frozen = HashMap::new();
        for (key, _) in self.hsf.all_slots_stake_voted_subtree() {
            if !self.purged_progress.contains(key) {
                frozen
                    .entry(key.0)
                    .and_modify(|hash| *hash = None)
                    .or_insert(Some(key.1));
            }
        }
        for &(voter, slot) in &lockouts.replay_votes {
            if frozen.get(&slot) == Some(&None) {
                self.bank_vote_stats
                    .get_mut(&bank)
                    .unwrap()
                    .unresolved_landed_hash = true;
            }
            self.latest_votes.check_add_vote(
                voter,
                slot,
                frozen.get(&slot).copied().flatten(),
                true,
            );
        }
        // replay_stage::tower_duplicate_confirmed_forks, consensus.rs:597-606.
        // This is inherited live bank support, not the direct hash tally or HSF weight.
        let stats = &self.bank_vote_stats[&bank];
        if stats.computed {
            let mut confirmed: Vec<_> = stats
                .voted_stakes
                .iter()
                .filter_map(|(&slot, &stake)| {
                    let hash = frozen.get(&slot).copied().flatten()?;
                    ((stake as f64 / stats.total_stake as f64)
                        > bm_shred::vote_tally::DUPLICATE_THRESHOLD
                        && self.hsf.is_duplicate_confirmed(&(slot, hash)) != Some(true))
                    .then_some((slot, hash))
                })
                .collect();
            confirmed.sort_unstable();
            for key in confirmed {
                self.mark_fork_valid_candidate(key);
            }
        }
    }

    /// Exact captured input for commitment_service, not roots accumulated from
    /// gossip or the simulated Tower. ShadowTower has no vote-account identity
    /// and cannot submit on-chain votes: its own-account override is vacuous by
    /// construction. Adding a voting identity would require a different contract.
    pub(crate) fn bank_roots(&self, bank: SlotHashKey) -> Option<(&[BankVoteRoot], u64)> {
        let stats = self.bank_vote_stats.get(&bank)?;
        (stats.computed && !self.purged_progress.contains(&bank))
            .then_some((stats.capture.roots.as_slice(), stats.total_stake))
    }

    /// Feed the block's successfully replayed votes
    /// (`(vote_account, voted_slot, attested_bank_hash)`) into the HSF and
    /// the latest-votes map, returning the new best-overall key.
    ///
    /// [bm-parity deviation] Upstream's frozen lookup is slot-keyed over
    /// BankForks (any bank at the slot); the shadow HSF holds duplicate
    /// versions, so the vote counts only when the tree holds the voter's
    /// EXACT `(slot, hash)` — a vote for a version bm never froze is not
    /// evidence for the version it did.
    pub fn add_replayed_votes(&mut self, votes: &[(Pubkey, Slot, Hash)]) -> SlotHashKey {
        for &(voter, voted_slot, hash) in votes {
            let frozen_hash = if self.hsf.contains_block(&(voted_slot, hash))
                && !self.purged_progress.contains(&(voted_slot, hash))
            {
                Some(hash)
            } else {
                None
            };
            self.latest_votes
                .check_add_vote(voter, voted_slot, frozen_hash, true);
        }
        // Upstream feeds `add_votes` at most ONE vote per pubkey per batch
        // (its `generate_update_operations` asserts the invariant; a slot
        // may legally carry several vote txs from one validator — observed
        // live on the 2026-09-04 resume at slot 444345916). Dedup keeping
        // each voter's latest FROZEN vote and the smallest equal-slot hash,
        // as HSF::generate_update_operations does across successive calls.
        // Drain even on an empty tx batch: captured bank votes dirtied this set.
        for (voter, key) in self
            .latest_votes
            .take_votes_dirty_set(self.hsf.tree_root().0)
        {
            match self.pending_hsf_votes.get(&voter) {
                Some(&old) if old.0 > key.0 || (old.0 == key.0 && old.1 <= key.1) => {}
                _ => {
                    self.pending_hsf_votes.insert(voter, key);
                }
            }
        }
        let mut votes = Vec::new();
        self.pending_hsf_votes.retain(|voter, key| {
            if key.0 < self.hsf.tree_root().0 {
                false
            } else if self
                .epoch_stakes
                .contains_key(&self.epoch_schedule.get_epoch(key.0))
            {
                votes.push((*voter, *key));
                false
            } else {
                true
            }
        });
        self.hsf
            .add_votes_with_stake_lookup(votes.iter(), &self.epoch_schedule, |epoch, pubkey| {
                self.epoch_stakes
                    .get(&epoch)
                    .map(|stakes| stakes.vote_account_stake(pubkey))
                    .unwrap_or(0)
            })
    }

    /// Feed one gossip-listener tick of verified votes into the vendored
    /// parking structure after listener/feed admission. Unknown exact banks
    /// park until freeze, subject to the caller's slot/stake/capacity gates.
    /// Hash-exact frozen lookups, as `add_replayed_votes` documents.
    pub fn add_gossip_votes(&mut self, batch: &[(Pubkey, Slot, Hash)]) {
        for &(voter, slot, hash) in batch {
            let is_frozen = self.hsf.contains_block(&(slot, hash))
                && !self.purged_progress.contains(&(slot, hash));
            self.unfrozen_gossip
                .add_vote(voter, slot, hash, is_frozen, &mut self.latest_votes);
        }
    }

    /// The adjudicated root advanced: retire losing subtrees and their captured
    /// statistics, and prune parked gossip and obsolete epoch tables.
    pub fn on_root(&mut self, slot: Slot, hash: Hash) {
        // A catch-up root notification can predate this selector's seed.
        if slot < self.hsf.tree_root().0 {
            return;
        }
        if slot == self.hsf.tree_root().0 {
            assert_eq!(
                hash,
                self.hsf.tree_root().1,
                "conflicting hash at shadow root"
            );
            return;
        }
        if self.hsf.contains_block(&(slot, hash)) {
            assert!(
                !self.purged_progress.contains(&(slot, hash)),
                "rooting a purged bank"
            );
            self.hsf.set_tree_root((slot, hash));
            self.unfrozen_gossip.set_root(slot);
            self.bank_vote_stats
                .retain(|key, _| self.hsf.contains_block(key));
            self.purged_progress
                .retain(|key| self.hsf.contains_block(key));
            self.pending_hsf_votes.retain(|_, key| key.0 >= slot);
            let root_epoch = self.epoch_schedule.get_epoch(slot);
            self.epoch_stakes.retain(|epoch, _| *epoch >= root_epoch);
        }
    }

    /// Apply verified duplicate evidence to this exact local frozen version.
    /// Validity changes do not purge progress or subtract its subtree weight.
    pub fn mark_fork_invalid_candidate(&mut self, bank: SlotHashKey) {
        assert!(self.hsf.contains_block(&bank), "unknown duplicate bank");
        self.hsf.mark_fork_invalid_candidate(&bank);
    }

    /// Caller supplies an exact locally frozen, duplicate-confirmed bank, not
    /// a slot-only popularity guess. Returns newly confirmed ancestors for the
    /// repair/confirmation owner (pinned ForkChoice::mark_fork_valid_candidate).
    pub fn mark_fork_valid_candidate(&mut self, bank: SlotHashKey) -> Vec<SlotHashKey> {
        self.hsf.mark_fork_valid_candidate(&bank)
    }

    /// Mirror an ACTUAL duplicate dump of this bank and its descendants from
    /// replay progress. Keep HSF history for the switch rollback check. The
    /// caller must first establish duplicate confirmation of the replacement
    /// and perform its own retained-bank removal; invalidity alone is not purge.
    pub fn purge_duplicate_branch_from_progress(&mut self, bank: SlotHashKey) {
        assert!(
            self.hsf.latest_invalid_ancestor(&bank).is_some(),
            "purging a valid fork"
        );
        assert_ne!(bank, self.hsf.tree_root(), "purging the shadow root");
        let removed: Vec<_> = self
            .hsf
            .all_slots_stake_voted_subtree()
            .filter_map(|(key, _)| {
                (*key == bank || self.hsf.is_strict_ancestor(&bank, key)).then_some(*key)
            })
            .collect();
        for key in removed {
            self.purged_progress.insert(key);
            self.bank_vote_stats.remove(&key);
        }
        let recompute: Vec<_> = self
            .bank_vote_stats
            .iter()
            .filter(|(_, stats)| !stats.computed || stats.unresolved_landed_hash)
            .map(|(&key, stats)| (key, stats.capture.clone()))
            .collect();
        for (key, capture) in recompute {
            self.record_bank_vote_lockouts(key, &capture);
        }
        self.add_replayed_votes(&[]);
    }

    /// Slot-keyed progress cannot choose between concurrently retained versions.
    /// Refuse until the repair owner explicitly removes the dumped branch. No
    /// hash ordering, candidate weight or duplicate validity guesses a BankForks.
    pub fn switch_progress(&self) -> Option<parity_tower_selection::SwitchProgress<'_>> {
        let mut keys = HashMap::new();
        for (key, _) in self.hsf.all_slots_stake_voted_subtree() {
            if !self.purged_progress.contains(key) && keys.insert(key.0, *key).is_some() {
                return None;
            }
        }
        let mut progress = parity_tower_selection::SwitchProgress::default();
        for (&slot, &key) in &keys {
            let ancestry = self.hsf.ancestors(key);
            if ancestry
                .iter()
                .any(|parent| keys.get(&parent.0) != Some(parent))
            {
                return None;
            }
            progress.descendants.entry(slot).or_default();
            for parent in &ancestry {
                progress
                    .descendants
                    .entry(parent.0)
                    .or_default()
                    .insert(slot);
            }
            progress
                .ancestors
                .insert(slot, ancestry.iter().map(|key| key.0).collect());
            let stats = self.bank_vote_stats.get(&key);
            progress.banks.insert(
                slot,
                parity_tower_selection::SwitchBankStats {
                    hash: Some(key.1),
                    computed: stats.is_some_and(|stats| stats.computed),
                    lockout_intervals: stats
                        .map(|stats| stats.capture.lockout_intervals.as_slice())
                        .unwrap_or(&[]),
                },
            );
        }
        Some(progress)
    }

    /// Record a best-overall sample at each live Tower selection attempt and
    /// count changes from the previous sampled identity (initially the seed).
    pub fn record_selection(&mut self) -> SlotHashKey {
        let best = self.hsf.best_overall_slot();
        if best != self.last_best {
            self.transitions += 1;
            self.last_best = best;
        }
        best
    }

    pub fn best(&self) -> SlotHashKey {
        self.hsf.best_overall_slot()
    }

    /// Whether a `(slot, hash)` key is in the tree (diagnostics/tests).
    pub fn contains(&self, key: SlotHashKey) -> bool {
        self.hsf.contains_block(&key)
    }

    /// The vendored HSF (ShadowTower reads it).
    pub fn hsf(&self) -> &HeaviestSubtreeForkChoice {
        &self.hsf
    }

    /// The switch-proof input views for `slot`'s epoch: the latest-vote
    /// maps plus the epoch stakes. `None` while the stakes table does not
    /// cover the epoch yet (no stake context — the tower then keeps its
    /// conservative divergence refusal).
    pub fn vote_views(&self, for_slot: Slot) -> Option<ShadowVoteViews<'_>> {
        let stakes = self
            .epoch_stakes
            .get(&self.epoch_schedule.get_epoch(for_slot))?;
        Some(ShadowVoteViews {
            gossip_frozen_votes: self.latest_votes.max_gossip_frozen_votes(),
            epoch_stakes: stakes,
        })
    }
}

/// Borrowed switch-proof inputs (see [`ShadowSelector::vote_views`]).
pub struct ShadowVoteViews<'a> {
    pub gossip_frozen_votes: &'a HashMap<Pubkey, (Slot, Vec<Hash>)>,
    pub epoch_stakes: &'a VersionedEpochStakes,
}

/// Agave local-root parity: one rooting of the simulated Tower — the slot
/// evicted from the 31-lockout stack while voting the HSF-heaviest chain
/// (pinned `replay_stage.rs::handle_votable_bank` ->
/// `Tower::record_bank_vote` -> `TowerVoteState::process_next_vote_slot` ->
/// `check_and_handle_new_root`). `voted` is the bank whose vote evicted the
/// root; its exact frozen ancestry carries the rooted bank. Durability and
/// retirement may follow this cadence while the served finalized pointer
/// stays cluster-supermajority-gated (agave's `highest_super_majority_root`
/// is a read-side floor for keeping ancestors, never a rooting input).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TowerRoot {
    pub root: Slot,
    pub voted: SlotHashKey,
}

/// Session-local shadow Tower (Phase 3): selects the shadow `processed`
/// candidate from the HSF best-overall, agave's
/// `select_vote_and_reset_forks` shape — the switch-threshold decision
/// over the best bank first (vendored
/// [`make_switch_threshold_decision`](parity_tower_selection) fed the
/// gossip frozen votes + bank-local lockout intervals), then the votability checks
/// (`is_recent` / `has_voted` / `is_locked_out` /
/// `check_vote_stake_thresholds` with `VOTE_THRESHOLD_DEPTH/SIZE`).
///
/// Parity notes against upstream
/// (`core/src/consensus/fork_choice.rs:313-490` + `replay_stage`):
/// - the propagation precondition is vacuous for the zero-stake observer
///   profile (Phase 0 finding), so it is not modeled;
/// - on `FailedSwitchThreshold` the observer never super-refreshes:
///   upstream's `last_vote_able_to_land` reads the node's OWN landed votes
///   (`progress.my_latest_landed_vote`), and a zero-stake observer never
///   lands votes, so upstream too would keep the failed-switch decision
///   and simply not vote this round;
/// - only threshold failures at depth >= `VOTE_THRESHOLD_DEPTH` (8) veto;
///   the depth-4/5 `SWITCH_FORK_THRESHOLD` checks upstream marks
///   "log only" are counted as evidence, never vetoes;
/// - with no stake context for the epoch (total 0) a diverging best is
///   refused conservatively — no proof can be assembled.
///
/// The vote stack advances through the vendored
/// `TowerVoteState::process_next_vote_slot` (lockout pop/push), so the
/// shadow carries real lockouts across selections. Its voted bank supplies
/// serving and commitment input; durable state moves only through the
/// observer root writer.
pub struct ShadowTower {
    vote_state: TowerVoteState,
    /// The last-voted `(slot, hash)` key — hash-exact so a duplicate-slot
    /// sibling's same-SLOT ancestry node never masquerades as the voted
    /// branch.
    last_voted: Option<SlotHashKey>,
    /// Commitment-cache slot, resolved independently of hash-qualified Tower history.
    processed_slot: Slot,
    /// The latest 31-lockout eviction rooting, if the stack has filled once.
    tower_root: Option<TowerRoot>,
    /// Cumulative counters (mirrored to metrics by the feed).
    pub selected_total: u64,
    pub vetoed_recent: u64,
    pub vetoed_voted: u64,
    pub vetoed_lockout: u64,
    /// Depth >= 8 threshold failures or missing/uncomputed/zero-stake bank stats.
    pub vetoed_threshold: u64,
    /// Diverging switches refused for missing/zero epoch stake, unresolved
    /// progress, hash-exact divergence with slot-keyed SameFork, or a failed
    /// switch predicate (including duplicate rollback).
    pub switch_refused: u64,
    /// Diverging switches taken WITH an assembled switch proof.
    pub switch_proofs: u64,
}

/// Whether the threshold decisions veto this round: upstream's
/// `can_vote_on_candidate_bank` ignores the shallow (depth-4/5,
/// `SWITCH_FORK_THRESHOLD`) experiment checks for voting purposes — only
/// `vote_depth >= threshold_depth` (8) failures block the vote.
fn threshold_vetoes(decisions: &[parity_tower_selection::ThresholdDecision]) -> bool {
    decisions.iter().any(|d| {
        matches!(
            d,
            parity_tower_selection::ThresholdDecision::FailedThreshold(depth, _)
                if *depth as usize >= parity_tower_selection::VOTE_THRESHOLD_DEPTH
        )
    })
}

impl ShadowTower {
    /// Fresh tower seeded at the chain head (the observer profile's
    /// session-local tower: never persisted, restarted from the root).
    pub fn new(root: Slot) -> Self {
        Self {
            vote_state: TowerVoteState {
                votes: Default::default(),
                root_slot: Some(root),
            },
            last_voted: None,
            processed_slot: root,
            tower_root: None,
            selected_total: 0,
            vetoed_recent: 0,
            vetoed_voted: 0,
            vetoed_lockout: 0,
            vetoed_threshold: 0,
            switch_refused: 0,
            switch_proofs: 0,
        }
    }

    /// The adjudicated root advanced (the HSF rerooted at actual root cadence):
    /// adopt it as the tower root, dropping at/below-root lockouts —
    /// upstream re-roots the Tower alongside BankForks, and the vendored
    /// `is_locked_out` asserts exactly this lockstep (the candidate's
    /// ancestry must contain the tower root). When the vote stack empties
    /// below the root, the last vote clears too (upstream
    /// `adjust_lockouts_after_replay`'s behavior — a last vote at/below
    /// root must not feed later switch checks).
    pub fn set_root(&mut self, root: Slot) {
        // The local simulated Tower can have rooted before bank-state cluster
        // commitment catches up. Adopting durability must not rewind that Tower.
        let adopted = root;
        let root = root.max(self.vote_state.root_slot.unwrap_or(root));
        self.vote_state.root_slot = Some(root);
        self.vote_state.votes.retain(|vote| vote.slot() > root);
        if self.last_voted.is_some_and(|key| key.0 <= root) {
            self.last_voted = None;
        }
        // Eviction evidence at or below the ADOPTED root has been consumed
        // (or superseded by a higher application); a rooting still above
        // durability stays pending application.
        if self.tower_root.is_some_and(|tower| tower.root <= adopted) {
            self.tower_root = None;
        }
    }

    /// Run one selection over the shadow HSF, agave's
    /// `select_vote_and_reset_forks` order. Returns the voted candidate
    /// (the shadow `processed` bank) when one passes. Vote thresholds use
    /// the exact frozen bank's live-cache statistics; switch proofs use
    /// the candidate epoch's frozen stakes, never the live-cache total.
    pub fn select(&mut self, shadow: &ShadowSelector) -> Option<SlotHashKey> {
        let hsf = &shadow.hsf;
        let candidate = hsf.best_overall_slot();
        let Some(stats) = shadow.bank_vote_stats.get(&candidate) else {
            tracing::warn!(
                ?candidate,
                "shadow selection refused: missing bank vote statistics"
            );
            self.vetoed_threshold += 1;
            return None;
        };
        if !stats.computed || stats.total_stake == 0 {
            tracing::warn!(?candidate, "shadow selection refused: zero live bank stake");
            self.vetoed_threshold += 1;
            return None;
        }
        let ancestry = hsf.ancestors(candidate);
        let ancestor_slots: std::collections::HashSet<Slot> =
            ancestry.iter().map(|key| key.0).collect();

        // Switch-threshold decision first (upstream computes it on the
        // heaviest bank before the votability checks). Without stake
        // context there is no proof to assemble: a diverging best is
        // refused conservatively.
        let last_voted = self.last_voted;
        let diverging =
            last_voted.is_some_and(|last| last != candidate && !ancestry.contains(&last));
        let decision = if diverging {
            let Some(views) = shadow.vote_views(candidate.0) else {
                self.switch_refused += 1;
                return None;
            };
            let total_stake = views.epoch_stakes.total_stake();
            if total_stake == 0 {
                self.switch_refused += 1;
                return None;
            }
            let Some(progress) = shadow.switch_progress() else {
                tracing::warn!(
                    ?candidate,
                    "shadow switch refused: unresolved duplicate progress"
                );
                self.switch_refused += 1;
                return None;
            };
            parity_tower_selection::make_switch_threshold_decision(
                hsf,
                candidate,
                &parity_tower_selection::SwitchThresholdInputs {
                    last_voted,
                    root: self.vote_state.root_slot.expect("observer Tower root"),
                    is_stray_last_vote: false,
                    epoch_stakes: views.epoch_stakes,
                    gossip_frozen_votes: views.gossip_frozen_votes,
                    progress: &progress,
                },
            )
        } else {
            parity_tower_selection::SwitchForkDecision::SameFork
        };
        if diverging {
            if matches!(
                decision,
                parity_tower_selection::SwitchForkDecision::SameFork
            ) {
                // The vendored predicate is slot-keyed (upstream BankForks
                // holds one version per slot after duplicate resolution);
                // a SameFork verdict under a HASH-EXACT divergence means a
                // duplicate-slot sibling occupies the voted slot inside
                // the candidate's slot-keyed ancestry. Refuse
                // conservatively — liveness-only, and the recorded edge
                // for genuine duplicate divergences (rare on mainnet; the
                // A1 corpus saw 36 slots).
                self.switch_refused += 1;
                return None;
            }
            if !decision.can_vote() {
                self.switch_refused += 1;
                return None;
            }
        }

        // Votability checks, upstream order. A veto is terminal for this
        // round — upstream does not descend the ancestry looking for a
        // votable ancestor (the earlier descend-and-count walk was the
        // recorded approximation; this is the parity fix).
        if !parity_tower_selection::is_recent(&self.vote_state, candidate.0) {
            self.vetoed_recent += 1;
            return None;
        }
        if parity_tower_selection::has_voted(&self.vote_state, candidate.0) {
            self.vetoed_voted += 1;
            return None;
        }
        // The pre-latch HSF retains through the actual cluster root, which may
        // trail the simulated Tower root. Upstream BankForks would have removed
        // an off-Tower-root bank; refuse it before the vendored input assertion.
        if self
            .vote_state
            .root_slot
            .is_some_and(|root| !ancestor_slots.contains(&root))
            || parity_tower_selection::is_locked_out(&self.vote_state, candidate.0, &ancestor_slots)
        {
            self.vetoed_lockout += 1;
            return None;
        }
        let decisions = parity_tower_selection::check_vote_stake_thresholds(
            &self.vote_state,
            candidate.0,
            &stats.voted_stakes,
            stats.total_stake,
            parity_tower_selection::VOTE_THRESHOLD_DEPTH,
            parity_tower_selection::VOTE_THRESHOLD_SIZE,
        );
        // Only depth >= 8 failures veto: upstream ignores the shallow
        // (4/5-depth, SWITCH_FORK_THRESHOLD) experiment checks for voting
        // purposes (`can_vote_on_candidate_bank`'s `vote_depth >=
        // tower.threshold_depth` guard) — they are log-only evidence.
        if threshold_vetoes(&decisions) {
            self.vetoed_threshold += 1;
            return None;
        }

        // Votable: advance the tower and publish the candidate. A
        // divergence carried through the checks on an assembled proof is a
        // taken switch.
        let prior_root = self.vote_state.root_slot;
        self.vote_state.process_next_vote_slot(candidate.0);
        if self.vote_state.root_slot > prior_root {
            self.tower_root = Some(TowerRoot {
                root: self.vote_state.root_slot.expect("root just advanced"),
                voted: candidate,
            });
        }
        self.last_voted = Some(candidate);
        self.processed_slot = candidate.0;
        self.selected_total += 1;
        if diverging {
            self.switch_proofs += 1;
        }
        Some(candidate)
    }

    /// The shadow's last-voted slot (diagnostics).
    pub fn last_voted(&self) -> Option<Slot> {
        self.last_voted.map(|key| key.0)
    }

    /// The latest 31-lockout eviction rooting, if the stack has filled and
    /// the evidence is still pending adoption below an applied root
    /// (agave's local-root advancement; see [`TowerRoot`]).
    pub fn tower_root(&self) -> Option<TowerRoot> {
        self.tower_root
    }

    /// The simulated tower's current root slot (seeded at the session root;
    /// only ever advances).
    pub fn root_slot(&self) -> Slot {
        self.vote_state.root_slot.expect("observer Tower root")
    }

    pub(crate) fn processed_slot(&self) -> Slot {
        self.processed_slot
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vote_account(
        votes: impl IntoIterator<Item = Slot>,
    ) -> solana_vote::vote_account::VoteAccount {
        use solana_account::{AccountSharedData, WritableAccount};
        use solana_vote_program::vote_state::{
            VoteStateV4, VoteStateVersions, handler::VoteStateHandler, process_slot_vote_unchecked,
        };
        let mut state = VoteStateHandler::try_new_from_vote_state_versions(VoteStateVersions::V4(
            Box::default(),
        ))
        .unwrap();
        for slot in votes {
            process_slot_vote_unchecked(&mut state, slot);
        }
        let mut account =
            AccountSharedData::new(1, VoteStateV4::size_of(), &solana_vote_program::id());
        state.serialize_into(account.data_as_mut_slice()).unwrap();
        solana_vote::vote_account::VoteAccount::try_from(account).unwrap()
    }

    // The older lockout/switch fixtures exercise shallow towers. Give their
    // candidate a real, funded but unvoted bank account, independent of HSF votes.
    fn select_unvoted_bank(
        tower: &mut ShadowTower,
        shadow: &mut ShadowSelector,
        total: u64,
    ) -> Option<SlotHashKey> {
        let bank = shadow.best();
        let accounts = HashMap::from([(Pubkey::new_unique(), (total, vote_account([])))]);
        shadow.record_bank_vote_lockouts(bank, &BankVoteLockouts::collect(bank.0, &accounts));
        tower.select(shadow)
    }

    fn select_bank_with_landed_votes(
        tower: &mut ShadowTower,
        shadow: &mut ShadowSelector,
        total: u64,
        voters: &[Pubkey],
        landed_slot: Slot,
    ) -> Option<SlotHashKey> {
        let bank = shadow.best();
        assert!(landed_slot < bank.0);
        let mut accounts: HashMap<_, _> = voters
            .iter()
            .map(|&voter| (voter, (1, vote_account([landed_slot]))))
            .collect();
        accounts.insert(
            Pubkey::new_unique(),
            (total - voters.len() as u64, vote_account([])),
        );
        shadow.record_bank_vote_lockouts(bank, &BankVoteLockouts::collect(bank.0, &accounts));
        shadow.add_replayed_votes(&[]);
        tower.select(shadow)
    }

    fn stakes(epoch_voters: usize) -> (HashMap<Pubkey, u64>, u64) {
        let mut map = HashMap::new();
        for _ in 0..epoch_voters {
            map.insert(Pubkey::new_unique(), 100);
        }
        let total = 100 * epoch_voters as u64;
        (map, total)
    }

    #[test]
    fn duplicate_purge_restores_hash_ambiguous_landed_votes_without_a_new_capture() {
        let voter = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| {
            Some((HashMap::from([(voter, 60), (other, 40)]), 100))
        });
        let root = shadow.hsf().tree_root();
        let a2 = (2, Hash::new_unique());
        let b2 = (2, Hash::new_unique());
        let child = (3, Hash::new_unique());
        let unrelated = (4, Hash::new_unique());
        for key in [a2, b2, unrelated] {
            shadow.on_frozen_bank(key.0, key.1, root);
        }
        shadow.on_frozen_bank(child.0, child.1, b2);
        let accounts = HashMap::from([
            (voter, (60, vote_account([2]))),
            (other, (40, vote_account([]))),
        ]);
        shadow.record_bank_vote_lockouts(child, &BankVoteLockouts::collect(3, &accounts));
        assert!(
            shadow.bank_vote_stats[&child].computed,
            "equal slot ancestry is unambiguous"
        );
        assert!(shadow.bank_vote_stats[&child].unresolved_landed_hash);
        shadow.add_replayed_votes(&[(other, unrelated.0, unrelated.1)]);
        assert_eq!(shadow.hsf().stake_voted_at(&b2), Some(0));
        assert_eq!(shadow.best(), unrelated);
        shadow.mark_fork_invalid_candidate(a2);
        shadow.mark_fork_valid_candidate(b2);
        assert_eq!(
            shadow.best(),
            unrelated,
            "validity alone cannot restore withheld votes"
        );
        let captured = shadow.bank_vote_stats[&child].capture.clone();
        shadow.purge_duplicate_branch_from_progress(a2);
        assert_eq!(shadow.bank_vote_stats[&child].capture, captured);
        assert!(!shadow.bank_vote_stats[&child].unresolved_landed_hash);
        assert_eq!(shadow.hsf().stake_voted_at(&b2), Some(60));
        assert_eq!(shadow.hsf().stake_voted_subtree(&b2), Some(60));
        assert_eq!(shadow.hsf().stake_voted_subtree(&unrelated), Some(40));
        assert_eq!(shadow.best(), child);
        assert!(shadow.contains(a2), "preserve rollback history");
    }

    #[test]
    fn shadow_follows_stake_and_reroots() {
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule.clone());
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));

        // Chain 1 → 2 → 3.
        let h1 = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, h1);
        shadow.on_frozen_bank(3, h3, (2, h2));

        // Upstream tie-break: with zero subtree weight the HIGHER slot is
        // best — best-overall is a tip tracker, not a confirmed chain
        // (exactly why the Tower "votable" filter gates published
        // processed in the design).
        assert_eq!(shadow.best(), (3, h3));
        assert_eq!(shadow.record_selection(), (3, h3));

        // Stake locks the choice in: voting 3 keeps (3, h3) the best.
        let best = shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(best, (3, h3));
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(3, h3)),
            Some(100),
            "the voter's stake weights slot 3's subtree"
        );

        // Root advances to 2: below-root state drops; best stays the tip.
        shadow.on_root(2, h2);
        let best = shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(best, (3, h3));
        assert_eq!(
            shadow.transitions, 1,
            "one transition total: the seed root to the tip"
        );
    }

    #[test]
    fn votes_without_stakes_credit_zero() {
        let schedule = EpochSchedule::default();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        // No ensure_epoch call: votes for an unknown epoch defer.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        let voter = Pubkey::new_unique();
        let best = shadow.add_replayed_votes(&[(voter, 2, h2)]);
        // The zero-weight tie-break still picks the higher slot, but the
        // subtree weight stays zero — the vote credited nothing.
        assert_eq!(best, (2, h2));
        assert_eq!(shadow.hsf.stake_voted_subtree(&(2, h2)), Some(0));
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 7)]), 100)));
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf.stake_voted_subtree(&(2, h2)), Some(7));
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf.stake_voted_subtree(&(2, h2)), Some(7));
    }

    #[test]
    fn duplicate_slot_sibling_competes_by_stake() {
        // Two versions of the SAME slot under one parent (the Phase 2
        // duplicate-slot shape): both join the tree as distinct
        // (slot, hash) keys and stake decides the best.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let sibling_voters: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));

        let root = shadow.hsf.tree_root();
        let primary_hash = Hash::new_unique();
        let sibling_hash = Hash::new_unique();
        // Same slot 2, two versions, same parent.
        shadow.on_frozen_bank(2, primary_hash, root);
        shadow.on_frozen_bank(2, sibling_hash, root);
        assert!(shadow.contains((2, primary_hash)));
        assert!(shadow.contains((2, sibling_hash)));

        // Primary (canonical) version gets one vote: its subtree outweighs
        // the zero-weight sibling by stake, so it holds best.
        shadow.add_replayed_votes(&[(primary_voter, 2, primary_hash)]);
        assert_eq!(shadow.best(), (2, primary_hash));
        let best = shadow.add_replayed_votes(
            sibling_voters
                .iter()
                .map(|&v| (v, 2, sibling_hash))
                .collect::<Vec<_>>()
                .as_slice(),
        );
        assert_eq!(
            best,
            (2, sibling_hash),
            "3-of-4 stake on the sibling version flips the best"
        );
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(2, sibling_hash)),
            Some(300)
        );
        // The primary version keeps its own separate tally.
        assert_eq!(
            shadow.hsf.stake_voted_subtree(&(2, primary_hash)),
            Some(100)
        );
    }

    #[test]
    fn shadow_tower_votes_the_best_and_accrues_lockouts() {
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // Chain 1 → 2 → 3; votes carry the best forward; the tower votes
        // each best in turn and its last-voted tracks it.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        // One vote per pubkey per batch (upstream add_votes rule): the
        // voter's 2-vote first, then its 3-vote.
        shadow.add_replayed_votes(&[(voter, 2, h2)]);
        shadow.add_replayed_votes(&[(voter, 3, h3)]);
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected, Some((3, h3)));
        assert_eq!(tower.last_voted(), Some(3));
        assert_eq!(tower.selected_total, 1);
        // Re-selecting without a new best: slot 3 is no longer NEWER than
        // the last vote — the recent check vetoes and this round simply
        // does not vote (upstream does not descend the ancestry for a
        // votable ancestor).
        assert_eq!(select_unvoted_bank(&mut tower, &mut shadow, total), None);
        assert!(tower.vetoed_recent >= 1);
    }

    #[test]
    fn shadow_tower_bank_local_healthy_chain() {
        bank_local_threshold_selection(true);
    }

    #[test]
    fn shadow_tower_bank_local_insufficient_stake() {
        bank_local_threshold_selection(false);
    }

    fn bank_local_threshold_selection(all_voters_advance: bool) {
        // Pinned consensus.rs::test_collect_vote_lockouts_sums/root: two
        // one-stake accounts vote the parent, so every ancestor has stake 2.
        // The negative control leaves one account unvoted, giving stake 1/2.
        let voters = [Pubkey::new_unique(), Pubkey::new_unique()];
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        // Deliberately different from the live bank's two units of stake.
        shadow.ensure_epoch(0, |_| Some((voters.map(|key| (key, 100)).into(), 200)));
        let mut tower = ShadowTower::new(0);
        let mut parent = shadow.hsf().tree_root();
        for slot in 1..=if all_voters_advance { 12 } else { 9 } {
            let candidate = (slot, Hash::new_unique());
            shadow.on_frozen_bank(slot, candidate.1, parent);
            let mut bank_accounts = crate::stakes::ReplayVoteAccounts::new();
            let mut latest_votes = Vec::new();
            for (index, voter) in voters.iter().enumerate() {
                let account = vote_account(
                    0..if all_voters_advance || index == 0 {
                        slot
                    } else {
                        0
                    },
                );
                let mut lockouts = TowerVoteState::from(account.vote_state_view());
                let expected_last = (all_voters_advance || index == 0).then_some(parent.0);
                assert_eq!(lockouts.last_voted_slot(), expected_last);
                if let Some(last) = expected_last {
                    latest_votes.push((*voter, last, parent.1));
                }
                lockouts.process_next_vote_slot(slot);
                assert_eq!(
                    lockouts.nth_recent_lockout(1).map(|v| v.slot()),
                    expected_last
                );
                bank_accounts.insert(*voter, (1, account));
            }
            shadow.add_replayed_votes(&latest_votes);
            shadow.record_bank_vote_lockouts(
                candidate,
                &BankVoteLockouts::collect(slot, &bank_accounts),
            );
            assert_eq!(shadow.best(), candidate);

            // Independent pinned expected values, not HSF subtree weights:
            // credit the last retained LANDED vote and all its ancestors;
            // populate the simulated candidate with zero, never voted stake.
            let support = if all_voters_advance { 2 } else { 1 };
            let bank_voted_stakes = (0..slot)
                .map(|ancestor| (ancestor, support))
                .chain(std::iter::once((slot, 0)))
                .collect();
            let total = bank_accounts.values().map(|(stake, _)| stake).sum();
            assert_eq!(
                shadow.bank_vote_stats[&candidate].voted_stakes,
                bank_voted_stakes
            );
            assert_eq!(shadow.bank_vote_stats[&candidate].total_stake, total);
            let should_veto = !all_voters_advance && slot == 9;
            let decisions = parity_tower_selection::check_vote_stake_thresholds(
                &tower.vote_state,
                slot,
                &bank_voted_stakes,
                total,
                parity_tower_selection::VOTE_THRESHOLD_DEPTH,
                parity_tower_selection::VOTE_THRESHOLD_SIZE,
            );
            assert_eq!(threshold_vetoes(&decisions), should_veto);
            if slot == 9 {
                let first = shadow
                    .hsf()
                    .ancestors(candidate)
                    .into_iter()
                    .find(|key| key.0 == 1)
                    .unwrap();
                assert_eq!(shadow.hsf().stake_voted_at(&first), Some(0));
                assert_eq!(bank_voted_stakes[&1], support);
            }
            assert_eq!(
                tower.select(&shadow),
                (!should_veto).then_some(candidate),
                "candidate {slot}: bank-local support {support}/{total}"
            );
            parent = candidate;
        }
    }

    #[test]
    fn tower_roots_by_lockout_eviction_and_adoption_consumes_evidence() {
        use solana_vote_program::vote_state::MAX_LOCKOUT_HISTORY as MAX_LOCKOUT;
        let schedule = EpochSchedule::default();
        let (stake_map, _total) = stakes(3);
        let voters: Vec<Pubkey> = stake_map.keys().copied().collect();
        let voter = voters[0];
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((stake_map.clone(), _total)));
        let mut tower = ShadowTower::new(1);

        // One vote per distinct best bank fills the 31-lockout stack; from
        // the 32nd vote onward each vote evicts the oldest and the tower
        // roots it — pinned handle_votable_bank cadence (agave's local
        // root, identical for non-voting observers). Every bank carries
        // landed chain votes so the depth-8 stake threshold never vetoes.
        let mut parent = shadow.hsf.tree_root();
        for slot in 2..=(MAX_LOCKOUT as Slot + 3) {
            let key = (slot, Hash::new_unique());
            shadow.on_frozen_bank(slot, key.1, parent);
            shadow.add_replayed_votes(&[(voter, slot, key.1)]);
            parent = key;
            let accounts: HashMap<_, _> = voters
                .iter()
                .map(|&voter| (voter, (1, vote_account(2..slot))))
                .collect();
            shadow.record_bank_vote_lockouts(key, &BankVoteLockouts::collect(slot, &accounts));
            assert_eq!(tower.select(&shadow), Some(key));
            let expected = (slot > MAX_LOCKOUT as Slot + 1).then(|| slot - MAX_LOCKOUT as Slot);
            assert_eq!(
                tower.tower_root().map(|root| (root.root, root.voted)),
                expected.map(|root| (root, key)),
                "root pops once per vote after the stack fills (MAX_LOCKOUT_HISTORY = 31)"
            );
        }
        assert_eq!(
            tower.root_slot(),
            MAX_LOCKOUT as Slot + 3 - MAX_LOCKOUT as Slot
        );

        // Adopting an applied root below the evidence root keeps the
        // pending rooting (it is still ahead of durability); the tower
        // root itself never rewinds (max semantics).
        let pending = tower.tower_root().unwrap();
        tower.set_root(pending.root - 1);
        assert_eq!(tower.tower_root().map(|root| root.root), Some(pending.root));
        assert_eq!(tower.root_slot(), pending.root);
        // Adopting the evidence root consumes it.
        tower.set_root(pending.root);
        assert_eq!(tower.tower_root(), None);
        assert_eq!(tower.root_slot(), pending.root);
    }

    #[test]
    fn shadow_tower_reroots_in_lockstep_with_the_hsf() {
        // Regression for the live panic (2026-09-04, P1 slot 444171990):
        // the HSF rerooted at each commit while the tower root stayed at
        // the feed-start seed — the candidate directly above the fresh
        // root had an empty ancestry and the vendored `is_locked_out`
        // asserted the missing tower root. set_root keeps the lockstep.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // Chain 1 → 2 → 3; vote and select at 3.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The canonical commit reroots the HSF at 3; the tower must follow
        // before the next selection, or the empty-ancestry assert fires.
        // The vote stack empties below the root, so the last vote clears
        // too (upstream adjust_lockouts_after_replay's behavior).
        shadow.on_root(3, h3);
        tower.set_root(3);
        assert_eq!(tower.last_voted(), None);
        // A new chain above the fresh root: candidate directly above it,
        // ancestry = [the root] — selection proceeds without panicking.
        let h4 = Hash::new_unique();
        shadow.on_frozen_bank(4, h4, (3, h3));
        shadow.add_replayed_votes(&[(voter, 4, h4)]);
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected.map(|key| key.0), Some(4));
        assert_eq!(tower.last_voted(), Some(4));
    }

    #[test]
    fn bank_vote_stats_match_pinned_expiration_and_root_rollover() {
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let mut banks = vec![shadow.hsf().tree_root()];
        for slot in 1..=31 {
            let bank = (slot, Hash::new_unique());
            shadow.on_frozen_bank(slot, bank.1, banks[slot as usize - 1]);
            banks.push(bank);
        }
        // consensus.rs::test_check_vote_threshold_forks: at bank 9 the
        // three-stake validator's single vote at 6 expires, but its stake
        // remains in the live denominator. Subtree stake cannot express this.
        let accounts = HashMap::from([
            (Pubkey::new_unique(), (3, vote_account([6]))),
            (Pubkey::new_unique(), (1, vote_account(0..8))),
            (Pubkey::new_unique(), (0, vote_account([100]))),
        ]);
        for (slot, support) in [(8, 4), (9, 1)] {
            shadow.record_bank_vote_lockouts(
                banks[slot],
                &BankVoteLockouts::collect(slot as Slot, &accounts),
            );
            let stats = &shadow.bank_vote_stats[&banks[slot]];
            assert_eq!(stats.total_stake, 4);
            for ancestor in 0..=6 {
                assert_eq!(stats.voted_stakes[&ancestor], support);
            }
            assert_eq!(stats.voted_stakes[&7], 1);
            assert_eq!(stats.voted_stakes[&(slot as Slot)], 0);
            assert!(!stats.voted_stakes.contains_key(&100));
        }
        // consensus.rs::test_collect_vote_lockouts_root: a full stack
        // roots slot 0 during simulation; both accounts still support 0..30.
        let accounts = HashMap::from([
            (Pubkey::new_unique(), (1, vote_account(0..31))),
            (Pubkey::new_unique(), (1, vote_account(0..31))),
        ]);
        shadow.record_bank_vote_lockouts(banks[31], &BankVoteLockouts::collect(31, &accounts));
        let stats = &shadow.bank_vote_stats[&banks[31]];
        assert_eq!(stats.total_stake, 2);
        for slot in 0..31 {
            assert_eq!(stats.voted_stakes[&slot], 2);
        }
        assert_eq!(stats.voted_stakes[&31], 0);
    }

    #[test]
    fn bank_vote_stats_follow_exact_best_key_and_missing_stats_refuse() {
        let voter = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 10)]), 10)));
        let parent = (1, Hash::new_unique());
        shadow.on_frozen_bank(1, parent.1, shadow.hsf().tree_root());
        let primary = (2, Hash::new_unique());
        let sibling = (2, Hash::new_unique());
        shadow.on_frozen_bank(2, primary.1, parent);
        shadow.on_frozen_bank(2, sibling.1, parent);
        shadow.add_replayed_votes(&[(voter, 2, primary.1)]);
        let mut tower = ShadowTower::new(0);
        assert_eq!(
            tower.select(&shadow),
            None,
            "no invented missing-bank statistics"
        );
        let accounts = HashMap::from([(voter, (2, vote_account([1])))]);
        shadow.record_bank_vote_lockouts(primary, &BankVoteLockouts::collect(2, &accounts));
        shadow.record_bank_vote_lockouts(sibling, &BankVoteLockouts::collect(2, &HashMap::new()));
        assert_eq!(
            tower.select(&shadow),
            Some(primary),
            "not the last bank whose statistics arrived"
        );
        let child = (3, Hash::new_unique());
        shadow.on_frozen_bank(3, child.1, primary);
        assert_eq!(tower.select(&shadow), None);
        shadow.record_bank_vote_lockouts(child, &BankVoteLockouts::collect(3, &HashMap::new()));
        assert_eq!(
            tower.select(&shadow),
            None,
            "zero live stake does not bypass the checks"
        );
        shadow.on_root(2, primary.1);
        assert!(shadow.bank_vote_stats.contains_key(&primary));
        assert!(!shadow.bank_vote_stats.contains_key(&sibling));
        assert_eq!(tower.last_voted(), Some(2));
    }

    #[test]
    fn bank_vote_stats_refuse_ambiguous_duplicate_ancestry() {
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let root = shadow.hsf().tree_root();
        let parent = (1, Hash::new_unique());
        let voted = (2, Hash::new_unique());
        let candidate = (3, Hash::new_unique());
        shadow.on_frozen_bank(1, parent.1, root);
        shadow.on_frozen_bank(2, voted.1, parent);
        shadow.on_frozen_bank(2, Hash::new_unique(), root);
        shadow.on_frozen_bank(3, candidate.1, voted);
        let accounts = HashMap::from([(Pubkey::new_unique(), (1, vote_account([2])))]);
        shadow.record_bank_vote_lockouts(candidate, &BankVoteLockouts::collect(3, &accounts));
        assert!(!shadow.bank_vote_stats[&candidate].computed);
        assert_eq!(shadow.hsf().latest_invalid_ancestor(&voted), Some(2));
        assert_eq!(shadow.hsf().is_candidate(&candidate), Some(false));
        assert!(shadow.bank_roots(candidate).is_none());
        assert_eq!(ShadowTower::new(0).select(&shadow), None);
    }

    #[test]
    fn root_capture_is_unsimulated_and_unrooted_stake_stays_in_denominator() {
        let voter = Pubkey::default(); // A real cache key, not a fabricated observer identity.
        let accounts = HashMap::from([
            (voter, (70, vote_account(1..=32))),
            (Pubkey::new_unique(), (30, vote_account([]))),
            (Pubkey::new_unique(), (0, vote_account(1..=33))),
        ]);
        let capture = BankVoteLockouts::collect(33, &accounts);
        assert_eq!(capture.total_stake, 100);
        assert_eq!(
            capture.roots,
            vec![BankVoteRoot {
                voter,
                slot: 1,
                stake: 70
            }]
        );
        let mut simulated = TowerVoteState::from(accounts[&voter].1.vote_state_view());
        simulated.process_next_vote_slot(33);
        assert_eq!(
            simulated.root_slot,
            Some(2),
            "simulated root must not enter commitment"
        );
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let bank = (33, Hash::new_unique());
        shadow.on_frozen_bank(bank.0, bank.1, shadow.hsf().tree_root());
        shadow.record_bank_vote_lockouts(bank, &capture);
        let (roots, total) = shadow.bank_roots(bank).unwrap();
        assert_eq!(roots, capture.roots);
        assert_eq!(total, 100);
        assert!(shadow.bank_roots((33, Hash::new_unique())).is_none());
        let later = (34, Hash::new_unique());
        shadow.on_frozen_bank(later.0, later.1, shadow.hsf().tree_root());
        shadow.record_bank_vote_lockouts(
            later,
            &BankVoteLockouts::collect(34, &HashMap::from([(voter, (100, vote_account(1..=33)))])),
        );
        assert_eq!(shadow.bank_roots(later).unwrap().0[0].slot, 2);
        let selected = ShadowTower::new(0).select(&shadow).unwrap();
        assert_eq!(selected, bank);
        assert_eq!(
            shadow.bank_roots(selected).unwrap().0[0].slot,
            1,
            "read the selected key, not the last capture"
        );
    }

    #[test]
    fn lagging_cluster_root_does_not_rewind_tower_or_panic_on_its_sibling() {
        let voter = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 100)]), 100)));
        let root = shadow.hsf().tree_root();
        shadow.on_frozen_bank(2, Hash::new_unique(), root);
        let sibling = (3, Hash::new_unique());
        shadow.on_frozen_bank(sibling.0, sibling.1, root);
        shadow.add_replayed_votes(&[(voter, sibling.0, sibling.1)]);
        shadow.record_bank_vote_lockouts(
            sibling,
            &BankVoteLockouts::collect(3, &HashMap::from([(voter, (100, vote_account([])))])),
        );
        let mut tower = ShadowTower::new(1);
        tower.set_root(2);
        tower.set_root(1);
        assert_eq!(tower.vote_state.root_slot, Some(2));
        assert_eq!(tower.select(&shadow), None);
        assert_eq!(tower.vetoed_lockout, 1);
    }

    #[test]
    fn shadow_tower_switches_with_assembled_proof() {
        // A clean fork split (distinct slots): the tower voted the primary
        // tip, and > 38% of stake observed voting the other fork assembles
        // the switch proof. The immediate switch is LOCKED OUT first (the
        // fresh 3-vote's lockout spans slots 4-5 — upstream's
        // is_locked_out semantics), then the votes move to slot 6, the
        // lockout expires, and the switch is taken.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        // root 1 → 2 → 3(primary); the tower votes 3.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The sibling chain forks OFF SLOT 2. Its head (4s) freezes, then
        // bank 5 lands the switchers' votes on 4: its subtree outweighs
        // the primary tip, so the best flips to the sibling — but the
        // fresh 3-vote's lockout (a count-1 lockout spans slots 4-5)
        // vetoes the switch this round, proof or not — exactly upstream.
        let s4 = Hash::new_unique();
        let s5 = Hash::new_unique();
        let s6 = Hash::new_unique();
        shadow.on_frozen_bank(4, s4, (2, h2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 4, s4)]);
        }
        assert_eq!(shadow.best(), (4, s4));
        shadow.on_frozen_bank(5, s5, (4, s4));
        assert_eq!(
            select_bank_with_landed_votes(&mut tower, &mut shadow, total, &switchers, 4),
            None,
            "fresh lockouts veto the immediate switch"
        );
        assert!(tower.vetoed_lockout >= 1);
        assert_eq!(tower.switch_proofs, 0, "no switch was taken yet");

        // The chain extends (2 → 4s → 5s → 6s) and the switchers' votes
        // move to the new tip: the 3-vote's lockout has expired by 6, the
        // proof re-assembles (3 × 100 / 400 = 75% > 38%), and the switch
        // is taken.
        shadow.on_frozen_bank(6, s6, (5, s5));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        // The switch proof uses 300/400 epoch stake, NOT this bank's
        // deliberately much larger live-cache total (300/10_000 would fail).
        let selected =
            select_bank_with_landed_votes(&mut tower, &mut shadow, 10_000, &switchers, 4);
        assert_eq!(selected, Some((6, s6)));
        assert_eq!(tower.switch_proofs, 1);
        assert_eq!(tower.switch_refused, 0);
    }

    #[test]
    fn switch_refused_without_sufficient_proof() {
        // Same clean split, but the switch fork carries only 30% of stake
        // (heavier than the primary's 10%, so it IS the best): the proof
        // cannot cross 38%, the diverging best is refused, and nothing is
        // voted this round.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(10);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.take(3).copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        let s6 = Hash::new_unique();
        shadow.on_frozen_bank(6, s6, (2, h2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        assert_eq!(select_unvoted_bank(&mut tower, &mut shadow, total), None);
        assert_eq!(tower.switch_refused, 1);
        assert_eq!(tower.switch_proofs, 0);
    }

    #[test]
    fn duplicate_slot_collision_is_conservatively_refused() {
        // A duplicate-slot SIBLING at the voted slot itself: the vendored
        // switching-proof predicate is slot-keyed (upstream BankForks
        // holds one version per slot after duplicate resolution), so the
        // sibling chain's ancestry carries the voted SLOT and the proof
        // votes do not count. The switch is refused conservatively —
        // liveness-only, and the recorded edge for genuine duplicate
        // divergences (rare on mainnet; the A1 corpus saw 36 slots).
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(4);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let switchers: Vec<Pubkey> = iter.copied().collect();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let primary = Hash::new_unique();
        shadow.on_frozen_bank(2, primary, root);
        shadow.add_replayed_votes(&[(primary_voter, 2, primary)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((2, primary))
        );

        // A divergent SIBLING CHAIN off the root: 1 → 2s → 3s, attracting
        // the switchers' stake so its tip (slot 3) becomes HSF best.
        let sibling2 = Hash::new_unique();
        let sibling3 = Hash::new_unique();
        shadow.on_frozen_bank(2, sibling2, root);
        shadow.on_frozen_bank(3, sibling3, (2, sibling2));
        for voter in &switchers {
            shadow.add_replayed_votes(&[(*voter, 3, sibling3)]);
        }
        assert_eq!(shadow.best(), (3, sibling3));
        let selected = select_unvoted_bank(&mut tower, &mut shadow, total);
        assert_eq!(selected, None, "the collision shape refuses the switch");
        assert!(tower.switch_refused >= 1, "the divergence was counted");
    }

    #[test]
    fn gossip_votes_park_until_their_version_freezes() {
        // The vendored UnfrozenGossipVerifiedVoteHashes wiring: a verified
        // gossip vote for a not-yet-frozen bank parks; freezing the exact
        // (slot, hash) drains it into the latest-votes map where the
        // switch assembly reads it. The shape is decisive: 3 switchers'
        // replayed votes alone (30%) cannot cross the 38% switch
        // threshold — only the parked fourth gossip vote (40%) makes the
        // proof assemble.
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(10);
        let mut iter = voters.keys();
        let primary_voter = *iter.next().unwrap();
        let rest: Vec<Pubkey> = iter.copied().collect();
        let replayed_switchers: Vec<Pubkey> = rest[..3].to_vec();
        let gossip_switcher = rest[3];
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let mut tower = ShadowTower::new(1);

        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        shadow.on_frozen_bank(3, h3, (2, h2));
        shadow.add_replayed_votes(&[(primary_voter, 3, h3)]);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, total),
            Some((3, h3))
        );

        // The fourth switcher's vote arrives through GOSSIP before the
        // sibling tip is frozen: it parks (bank not frozen), and the
        // subtree carries no gossip weight.
        let s6 = Hash::new_unique();
        shadow.add_gossip_votes(&[(gossip_switcher, 6, s6)]);
        assert_eq!(shadow.best(), (3, h3), "gossip never weights subtrees");

        // The sibling tip freezes (draining the parked vote into the
        // latest-votes map) and the three replayed switchers vote it —
        // subtree 300 > 100 flips the best. The proof: 300 replayed +
        // 100 parked gossip = 40% > 38%, and the (long-expired) lockouts
        // let the switch through.
        shadow.on_frozen_bank(6, s6, (2, h2));
        for voter in &replayed_switchers {
            shadow.add_replayed_votes(&[(*voter, 6, s6)]);
        }
        assert_eq!(shadow.best(), (6, s6));
        let s7 = Hash::new_unique();
        shadow.on_frozen_bank(7, s7, (6, s6));
        let selected =
            select_bank_with_landed_votes(&mut tower, &mut shadow, total, &replayed_switchers, 6);
        assert_eq!(
            selected,
            Some((7, s7)),
            "the drained gossip vote carried the proof across 38%"
        );
        assert_eq!(tower.switch_proofs, 1);
    }

    #[test]
    fn shallow_threshold_failures_do_not_veto() {
        // Upstream `can_vote_on_candidate_bank` ignores the depth-4/5
        // SWITCH_FORK_THRESHOLD experiment checks for voting purposes
        // (only `vote_depth >= threshold_depth` vetoes); the shadow's
        // extracted predicate must match.
        use bm_parity::vendored::tower_selection::{ThresholdDecision, VOTE_THRESHOLD_DEPTH};

        let decisions = [
            ThresholdDecision::FailedThreshold(4, 0),
            ThresholdDecision::FailedThreshold(5, 10),
        ];
        assert!(!threshold_vetoes(&decisions), "shallow checks are log-only");
        assert!(threshold_vetoes(&[
            ThresholdDecision::FailedThreshold(4, 0),
            ThresholdDecision::FailedThreshold(VOTE_THRESHOLD_DEPTH as u64, 0),
        ]));
        assert!(!threshold_vetoes(&[ThresholdDecision::PassedThreshold]));
    }

    #[test]
    fn duplicate_votes_from_one_voter_in_a_batch_keep_the_latest() {
        // Live regression (2026-09-04 resume, slot 444345916): a slot
        // carried two vote txs from one validator and the vendored HSF
        // asserted its one-vote-per-pubkey-per-batch invariant. The dedup
        // keeps the voter's LATEST vote (upstream semantic).
        let schedule = EpochSchedule::default();
        let (voters, total) = stakes(3);
        let voter = *voters.keys().next().unwrap();
        let mut shadow = ShadowSelector::new(1, Hash::new_unique(), schedule);
        shadow.ensure_epoch(0, |_| Some((voters.clone(), total)));
        let root = shadow.hsf().tree_root();
        let h2 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        let _ = shadow.add_replayed_votes(&[]);
        // Two votes in ONE batch: an older 2-vote then a 3-vote on a chain
        // that does not exist — the latest (3) wins without asserting.
        shadow.on_frozen_bank(3, Hash::new_unique(), (2, h2));
        let best = shadow.add_replayed_votes(&[(voter, 2, h2), (voter, 3, Hash::new_unique())]);
        assert_eq!(best.0, 3);
        assert_eq!(
            shadow.hsf().stake_voted_at(&(2, h2)),
            Some(100),
            "an unknown newer hash must not erase the latest frozen vote"
        );
    }

    #[test]
    fn captured_intervals_precede_simulation_and_frozen_dirty_set_is_drained() {
        use parity_tower_selection::LockoutInterval;
        let voter = Pubkey::new_unique();
        let zero = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(0, Hash::new_unique(), EpochSchedule::default());
        let h2 = Hash::new_unique();
        let h5 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, shadow.hsf().tree_root());
        shadow.on_frozen_bank(5, h5, (2, h2));
        let accounts = HashMap::from([
            (voter, (1, vote_account([2]))),
            (zero, (0, vote_account([4]))),
        ]);
        let capture = BankVoteLockouts::collect(5, &accounts);
        assert_eq!(
            capture.lockout_intervals,
            vec![LockoutInterval {
                voter,
                start: 2,
                end: 4
            }]
        );
        assert_eq!(capture.replay_vote_slots().collect::<Vec<_>>(), vec![2]);
        assert!(
            capture.voted_stakes.is_empty(),
            "the vote expired in simulation only"
        );
        shadow.record_bank_vote_lockouts((5, h5), &capture);
        assert_eq!(
            shadow.bank_vote_stats[&(5, h5)].capture.lockout_intervals,
            capture.lockout_intervals
        );
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf().stake_voted_at(&(2, h2)), Some(0));
        // Missing epoch stakes defer, not irreversibly credit a zero-weight vote.
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 100)]), 100)));
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf().stake_voted_at(&(2, h2)), Some(100));
        assert_eq!(shadow.latest_votes.take_votes_dirty_set(0).count(), 0);
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf().stake_voted_at(&(2, h2)), Some(100));
    }

    #[test]
    fn equal_slot_hash_permutations_match_hsf_smallest_hash_rule() {
        let voter = Pubkey::new_unique();
        let low = Hash::new_from_array([1; 32]);
        let high = Hash::new_from_array([2; 32]);
        for order in [[low, high], [high, low]] {
            for split_batch in [false, true] {
                let mut shadow = ShadowSelector::new(0, Hash::default(), EpochSchedule::default());
                shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 100)]), 100)));
                for hash in order {
                    shadow.on_frozen_bank(2, hash, (0, Hash::default()));
                }
                if split_batch {
                    for hash in order {
                        shadow.add_replayed_votes(&[(voter, 2, hash)]);
                    }
                } else {
                    shadow.add_replayed_votes(&order.map(|hash| (voter, 2, hash)));
                }
                assert_eq!(shadow.hsf().stake_voted_at(&(2, low)), Some(100));
                assert_eq!(shadow.hsf().stake_voted_at(&(2, high)), Some(0));
                assert_eq!(shadow.best(), (2, low));
                assert_eq!(shadow.latest_votes.take_votes_dirty_set(0).count(), 0);
            }
        }
    }

    #[test]
    fn unknown_replay_vote_requires_reobservation_after_freeze() {
        let voter = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(0, Hash::default(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 100)]), 100)));
        let h2 = Hash::new_unique();
        shadow.add_replayed_votes(&[(voter, 2, h2)]);
        shadow.on_frozen_bank(2, h2, (0, Hash::default()));
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf().stake_voted_at(&(2, h2)), Some(0));
        let h3 = Hash::new_unique();
        shadow.on_frozen_bank(3, h3, (2, h2));
        let accounts = HashMap::from([(voter, (1, vote_account([2])))]);
        shadow.record_bank_vote_lockouts((3, h3), &BankVoteLockouts::collect(3, &accounts));
        shadow.add_replayed_votes(&[]);
        assert_eq!(shadow.hsf().stake_voted_at(&(2, h2)), Some(100));
    }

    #[test]
    fn duplicate_validity_preserves_weight_and_purge_retains_rollback_history() {
        let voter = Pubkey::new_unique();
        let mut shadow = ShadowSelector::new(0, Hash::default(), EpochSchedule::default());
        shadow.ensure_epoch(0, |_| Some((HashMap::from([(voter, 100)]), 100)));
        let parent = (1, Hash::new_unique());
        let invalid = (2, Hash::new_unique());
        let last = (3, Hash::new_unique());
        shadow.on_frozen_bank(parent.0, parent.1, shadow.hsf().tree_root());
        shadow.on_frozen_bank(invalid.0, invalid.1, parent);
        shadow.on_frozen_bank(last.0, last.1, invalid);
        shadow.add_replayed_votes(&[(voter, last.0, last.1)]);
        let mut tower = ShadowTower::new(0);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, 100),
            Some(last)
        );
        shadow.mark_fork_invalid_candidate(invalid);
        assert_eq!(shadow.best(), parent);
        assert_eq!(shadow.hsf().stake_voted_subtree(&invalid), Some(100));
        assert_eq!(shadow.hsf().latest_invalid_ancestor(&last), Some(2));
        assert!(
            shadow.switch_progress().unwrap().banks.contains_key(&3),
            "invalid is not purged"
        );

        let repaired = (2, Hash::new_unique());
        shadow.on_frozen_bank(repaired.0, repaired.1, parent);
        assert!(
            shadow.switch_progress().is_none(),
            "do not pick a duplicate progress hash"
        );
        let newly_valid = shadow.mark_fork_valid_candidate(repaired);
        assert!(newly_valid.contains(&repaired));
        assert!(newly_valid.contains(&parent));
        assert!(shadow.mark_fork_valid_candidate(repaired).is_empty());
        // The caller has now established a duplicate-confirmed replacement and
        // actually dumped the old branch. HSF must still remember the old vote.
        shadow.purge_duplicate_branch_from_progress(invalid);
        assert!(shadow.contains(last));
        let progress = shadow.switch_progress().unwrap();
        assert!(!progress.banks.contains_key(&3));
        assert_eq!(progress.banks[&2].hash, Some(repaired.1));
        let next = (6, Hash::new_unique());
        shadow.on_frozen_bank(next.0, next.1, repaired);
        assert_eq!(
            select_unvoted_bank(&mut tower, &mut shadow, 100),
            Some(next)
        );
        assert_eq!(
            tower.switch_proofs, 1,
            "duplicate rollback freebie uses progress removal"
        );
    }

    #[test]
    fn valid_duplicate_descendant_clears_invalid_ancestor() {
        let mut shadow = ShadowSelector::new(0, Hash::default(), EpochSchedule::default());
        let parent = (2, Hash::new_unique());
        let child = (3, Hash::new_unique());
        shadow.on_frozen_bank(parent.0, parent.1, shadow.hsf().tree_root());
        shadow.on_frozen_bank(child.0, child.1, parent);
        shadow.mark_fork_invalid_candidate(parent);
        assert_eq!(shadow.hsf().is_candidate(&child), Some(false));
        let valid = shadow.mark_fork_valid_candidate(child);
        assert!(valid.contains(&parent));
        assert_eq!(shadow.hsf().is_candidate(&child), Some(true));
        assert_eq!(shadow.hsf().is_duplicate_confirmed(&parent), Some(true));
        assert_eq!(shadow.best(), child);
    }

    #[test]
    #[should_panic(expected = "conflicting hash at shadow root")]
    fn root_notification_cannot_replace_equal_slot_hash() {
        let mut shadow = ShadowSelector::new(10, Hash::default(), EpochSchedule::default());
        shadow.on_root(10, Hash::new_unique());
    }

    #[test]
    #[should_panic(expected = "assertion failed: !fork_info.is_duplicate_confirmed")]
    fn duplicate_confirmed_ancestor_cannot_be_invalidated() {
        let mut shadow = ShadowSelector::new(0, Hash::default(), EpochSchedule::default());
        let bank = (1, Hash::new_unique());
        shadow.on_frozen_bank(bank.0, bank.1, shadow.hsf().tree_root());
        shadow.mark_fork_valid_candidate(bank);
        shadow.mark_fork_invalid_candidate(bank);
    }
}
