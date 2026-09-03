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
}
