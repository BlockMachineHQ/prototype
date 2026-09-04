//! Shadow HSF selector (Phase 3 groundwork, evidence mode).
//!
//! The observer-bank design (`docs/design/agave-observer-bank-parity.md`)
//! replaces the 52% latch with Agave's heaviest-subtree + Tower selection
//! at Phase 3. This module runs the vendored
//! [`HeaviestSubtreeForkChoice`](bm_parity::vendored) alongside the latch,
//! fed EXACTLY the design's HSF input — votes from successfully replayed
//! blocks only (`SlotOutcome::votes`; gossip votes never enter subtree
//! weights) — and records the differential between its best-overall
//! selection and the latch-committed frontier.
//!
//! Shadow discipline tonight: NOTHING consumes the shadow's output. It
//! never gates replay, persistence, or publication; the 52% latch remains
//! the only selector. The value is live divergence evidence on real
//! traffic: how often Agave's HSF best would have selected a different
//! slot than bm's latch frontier committed, and the transition cadence of
//! the vendored state machine under mainnet vote load. The Tower
//! switch/lockout/threshold layer (the "votable" filter between
//! `best_overall_slot` and published `processed`) is the next Phase 3
//! slice and is not yet wired.

use std::collections::HashMap;

use bm_parity::stake_table::VersionedEpochStakes;
use bm_parity::vendored::heaviest_subtree_fork_choice::{HeaviestSubtreeForkChoice, SlotHashKey};
use bm_parity::vendored::tower_selection as parity_tower_selection;
use bm_parity::vendored::tower_vote_state::TowerVoteState;
use solana_clock::{Epoch, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// The shadow selector: the vendored HSF over the canonical frozen chain,
/// with a lazily extended epoch-stake table.
pub struct ShadowSelector {
    hsf: HeaviestSubtreeForkChoice,
    epoch_stakes: HashMap<Epoch, VersionedEpochStakes>,
    epoch_schedule: EpochSchedule,
    last_best: SlotHashKey,
    /// Cumulative differential counters (mirrored to metrics by the feed).
    pub transitions: u64,
    pub agrees: u64,
    pub diverges: u64,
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
            transitions: 0,
            agrees: 0,
            diverges: 0,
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

    /// A canonical bank froze: insert `(slot, hash)` under its parent key.
    /// The parent must already be in the tree (the chain head at start, or
    /// an earlier `on_frozen_bank`).
    pub fn on_frozen_bank(&mut self, slot: Slot, hash: Hash, parent: SlotHashKey) {
        self.hsf.add_new_leaf_slot((slot, hash), Some(parent));
    }

    /// Feed the block's successfully replayed votes
    /// (`(vote_account, voted_slot, attested_bank_hash)`) into the HSF and
    /// return the new best-overall key.
    pub fn add_replayed_votes(&mut self, votes: &[(Pubkey, Slot, Hash)]) -> SlotHashKey {
        if votes.is_empty() {
            return self.hsf.best_overall_slot();
        }
        for &(_, voted_slot, _) in votes {
            let epoch = self.epoch_schedule.get_epoch(voted_slot);
            if !self.epoch_stakes.contains_key(&epoch) {
                // Missing stakes for a voted epoch credit zero stake
                // (agave drops such votes entirely); the feed extends the
                // table before calling for epochs it can serve.
                continue;
            }
        }
        let votes: Vec<(Pubkey, SlotHashKey)> = votes
            .iter()
            .filter(|&&(_, voted_slot, _)| {
                self.epoch_stakes
                    .contains_key(&self.epoch_schedule.get_epoch(voted_slot))
            })
            .map(|&(voter, voted_slot, hash)| (voter, (voted_slot, hash)))
            .collect();
        self.hsf
            .add_votes(votes.iter(), &self.epoch_stakes, &self.epoch_schedule)
    }

    /// The canonical root advanced (the latch committed `slot`): reroot the
    /// tree, dropping losing subtrees exactly as the real Phase 3 runtime
    /// would.
    pub fn on_root(&mut self, slot: Slot, hash: Hash) {
        if slot == self.hsf.tree_root().0 {
            return;
        }
        if self.hsf.contains_block(&(slot, hash)) {
            self.hsf.set_tree_root((slot, hash));
        }
    }

    /// Record the differential sample: the shadow's best-overall vs the
    /// latch-committed frontier, plus the transition count.
    pub fn record_differential(&mut self, latch_frontier: Slot) -> SlotHashKey {
        let best = self.hsf.best_overall_slot();
        if best != self.last_best {
            self.transitions += 1;
            self.last_best = best;
        }
        if best.0 == latch_frontier {
            self.agrees += 1;
        } else {
            self.diverges += 1;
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

    /// The epoch total stake applying to `slot`'s epoch (0 when the
    /// stakes table does not cover it yet).
    pub fn total_stake_for(&self, slot: Slot) -> u64 {
        self.epoch_stakes
            .get(&self.epoch_schedule.get_epoch(slot))
            .map(|stakes| stakes.total_stake())
            .unwrap_or(0)
    }
}

/// Session-local shadow Tower (Phase 3): selects the shadow `processed`
/// candidate from the HSF best-overall using agave's Tower selection
/// leaves — `is_recent` / `has_voted` / `is_locked_out` /
/// `check_vote_stake_thresholds` (VOTE_THRESHOLD_DEPTH/SIZE) — vetoing
/// and descending the candidate's ancestry, the replay-stage
/// `get_vote_and_reset_fork` shape. The vote stack advances through the
/// vendored `TowerVoteState::process_next_vote_slot` (lockout pop/push),
/// so the shadow carries real lockouts across selections.
///
/// Deliberate deviation, loudly counted: the switch-threshold proof
/// (gossip frozen-vote assembly over a diverging branch) is a documented
/// parity cut — without proof stakes the shadow CONSERVATIVELY refuses to
/// leave the last-voted branch (upstream fails the switch check without
/// sufficient proof), counting `switch_refused`. The threshold-veto
/// upstream RESET path (vote-stack reset on FailedThreshold) is also
/// approximated by descend-and-count until the full reset parity lands.
/// Nothing consumes the selection — the 52% latch remains the only
/// selector.
pub struct ShadowTower {
    vote_state: TowerVoteState,
    /// The last-voted `(slot, hash)` key — hash-exact so a duplicate-slot
    /// sibling's same-SLOT ancestry node never masquerades as the voted
    /// branch.
    last_voted: Option<SlotHashKey>,
    /// Cumulative counters (mirrored to metrics by the feed).
    pub selected_total: u64,
    pub vetoed_recent: u64,
    pub vetoed_voted: u64,
    pub vetoed_lockout: u64,
    pub vetoed_threshold: u64,
    pub switch_refused: u64,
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
            selected_total: 0,
            vetoed_recent: 0,
            vetoed_voted: 0,
            vetoed_lockout: 0,
            vetoed_threshold: 0,
            switch_refused: 0,
        }
    }

    /// The shadow root advanced (the HSF rerooted at a canonical commit):
    /// adopt it as the tower root, dropping at/below-root lockouts —
    /// upstream re-roots the Tower alongside BankForks, and the vendored
    /// `is_locked_out` asserts exactly this lockstep (the candidate's
    /// ancestry must contain the tower root).
    pub fn set_root(&mut self, root: Slot) {
        self.vote_state.root_slot = Some(root);
        self.vote_state.votes.retain(|vote| vote.slot() > root);
    }

    /// Run one selection over the shadow HSF. Returns the voted candidate
    /// (the shadow `processed` bank) when one passes. `total_stake` is the
    /// current epoch's total (zero skips the threshold check — no stake
    /// context yet, matching upstream's refusal to weight unknown epochs).
    pub fn select(
        &mut self,
        hsf: &HeaviestSubtreeForkChoice,
        total_stake: u64,
    ) -> Option<SlotHashKey> {
        let mut candidate = hsf.best_overall_slot();
        loop {
            let ancestry = hsf.ancestors(candidate);
            let ancestor_slots: std::collections::HashSet<Slot> =
                ancestry.iter().map(|key| key.0).collect();
            // Veto path, upstream order.
            if !parity_tower_selection::is_recent(&self.vote_state, candidate.0) {
                self.vetoed_recent += 1;
            } else if parity_tower_selection::has_voted(&self.vote_state, candidate.0) {
                self.vetoed_voted += 1;
            } else if parity_tower_selection::is_locked_out(
                &self.vote_state,
                candidate.0,
                &ancestor_slots,
            ) {
                self.vetoed_lockout += 1;
            } else if let Some(last_voted) = self.last_voted
                && last_voted != candidate
                && !ancestry.contains(&last_voted)
            {
                // Diverging from the last-voted branch without switch
                // proof: conservative refusal (documented deviation).
                self.switch_refused += 1;
            } else {
                // Threshold check over the candidate's ancestry: per-slot
                // voted-at stake from the HSF, exactly the upstream input
                // shape (progress-map ancestor voted stakes).
                let voted_stakes: parity_tower_selection::VotedStakes = ancestry
                    .iter()
                    .filter_map(|key| hsf.stake_voted_at(key).map(|stake| (key.0, stake)))
                    .collect();
                let decisions = if total_stake == 0 {
                    Vec::new()
                } else {
                    parity_tower_selection::check_vote_stake_thresholds(
                        &self.vote_state,
                        candidate.0,
                        &voted_stakes,
                        total_stake,
                        parity_tower_selection::VOTE_THRESHOLD_DEPTH,
                        parity_tower_selection::VOTE_THRESHOLD_SIZE,
                    )
                };
                if decisions.iter().any(|d| !d.passed()) {
                    self.vetoed_threshold += 1;
                } else {
                    // Votable: advance the tower and publish the candidate.
                    self.vote_state.process_next_vote_slot(candidate.0);
                    self.last_voted = Some(candidate);
                    self.selected_total += 1;
                    return Some(candidate);
                }
            }
            // Descend to the nearest ancestor; the walk ends at the tree
            // root (ancestors exhaust).
            candidate = *ancestry.last()?;
        }
    }

    /// The shadow's last-voted slot (diagnostics).
    pub fn last_voted(&self) -> Option<Slot> {
        self.last_voted.map(|key| key.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stakes(epoch_voters: usize) -> (HashMap<Pubkey, u64>, u64) {
        let mut map = HashMap::new();
        for _ in 0..epoch_voters {
            map.insert(Pubkey::new_unique(), 100);
        }
        let total = 100 * epoch_voters as u64;
        (map, total)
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
        shadow.record_differential(1);
        assert_eq!(
            shadow.diverges, 1,
            "unvoted best sits ahead of the frontier"
        );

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
        // No ensure_epoch call: votes for an unknown epoch credit nothing.
        let root = shadow.hsf.tree_root();
        let h2 = Hash::new_unique();
        shadow.on_frozen_bank(2, h2, root);
        let best = shadow.add_replayed_votes(&[(Pubkey::new_unique(), 2, h2)]);
        // The zero-weight tie-break still picks the higher slot, but the
        // subtree weight stays zero — the vote credited nothing.
        assert_eq!(best, (2, h2));
        assert_eq!(shadow.hsf.stake_voted_subtree(&(2, h2)), Some(0));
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
        let selected = tower.select(shadow.hsf(), total);
        assert_eq!(selected, Some((3, h3)));
        assert_eq!(tower.last_voted(), Some(3));
        assert_eq!(tower.selected_total, 1);
        // Re-selecting without a new best: slot 3 is no longer NEWER than
        // the last vote — the recent check short-circuits first and the
        // walk descends into older, equally not-recent ancestors → None.
        assert_eq!(tower.select(shadow.hsf(), total), None);
        assert!(tower.vetoed_recent >= 1);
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
        assert_eq!(tower.select(shadow.hsf(), total), Some((3, h3)));

        // The canonical commit reroots the HSF at 3; the tower must follow
        // before the next selection, or the empty-ancestry assert fires.
        shadow.on_root(3, h3);
        tower.set_root(3);
        // A new chain above the fresh root: candidate directly above it,
        // ancestry = [the root] — selection proceeds without panicking.
        let h4 = Hash::new_unique();
        shadow.on_frozen_bank(4, h4, (3, h3));
        shadow.add_replayed_votes(&[(voter, 4, h4)]);
        let selected = tower.select(shadow.hsf(), total);
        assert_eq!(selected.map(|key| key.0), Some(4));
        assert_eq!(tower.last_voted(), Some(4));
    }

    #[test]
    fn shadow_tower_refuses_switch_without_proof() {
        // A duplicate-slot sibling attracts the stake and becomes HSF best;
        // the tower, having voted the primary branch, refuses to switch
        // without proof and finds nothing votable (the common ancestor is
        // already voted).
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
        assert_eq!(tower.select(shadow.hsf(), total), Some((2, primary)));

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
        // Best (3, sibling) diverges from the voted branch (last voted 2,
        // absent from its ancestry): conservative switch refusal → descend
        // → 2-sibling is not recent (== last vote slot) → root 1 is not
        // recent (< last vote) → nothing votable.
        let selected = tower.select(shadow.hsf(), total);
        assert_eq!(selected, None, "refuses the divergent tip without proof");
        assert!(tower.switch_refused >= 1, "the divergence was counted");
        assert!(tower.vetoed_recent >= 1);
    }
}
