//! Publication of production listener confirmation events and native Bank roots.
//! No independent vote tally: only Agave's listener may produce crossings.
use solana_clock::Slot;
use solana_hash::Hash;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Clone, Copy)]
pub struct CommitmentStats {
    pub confirmed_total: u64,
    pub pending_publications: u64,
}

#[derive(Default)]
struct RootAggregation {
    supermajority_root: Slot,
    source_bank: Option<(Slot, Hash)>,
}

pub struct CommitmentTracker {
    confirmed: BTreeMap<Slot, Hash>,
    duplicate_confirmed: BTreeMap<Slot, Hash>,
    conflicting_duplicate_confirmed: Option<(Slot, Hash, Hash)>,
    frozen: BTreeSet<Slot>,
    pending: BTreeSet<Slot>,
    visible_tip: Option<Slot>,
    committed_frontier: Slot,
    applied_floor: Slot,
    roots: RootAggregation,
    stats: CommitmentStats,
}

impl CommitmentTracker {
    pub fn new(root: Slot) -> Self {
        Self {
            confirmed: Default::default(),
            duplicate_confirmed: Default::default(),
            conflicting_duplicate_confirmed: None,
            frozen: BTreeSet::from([root]),
            pending: Default::default(),
            visible_tip: None,
            committed_frontier: root,
            applied_floor: root,
            roots: RootAggregation {
                supermajority_root: root,
                source_bank: None,
            },
            stats: Default::default(),
        }
    }
    pub(crate) fn observe_native_confirmations(
        &mut self,
        optimistic: Vec<(Slot, Hash)>,
        duplicate: Vec<(Slot, Hash)>,
    ) {
        for (slot, hash) in duplicate {
            if slot <= self.applied_floor {
                continue;
            }
            if let Some(old) = self.duplicate_confirmed.insert(slot, hash)
                && old != hash
            {
                self.conflicting_duplicate_confirmed
                    .get_or_insert((slot, old, hash));
            }
        }
        for (slot, hash) in optimistic {
            if slot <= self.applied_floor {
                continue;
            }
            if self.confirmed.insert(slot, hash).is_none() {
                self.stats.confirmed_total += 1;
            }
            if self.frozen.contains(&slot) {
                self.visible_tip = self.visible_tip.max(Some(slot));
            } else if self.pending.insert(slot) {
                self.stats.pending_publications += 1;
            }
        }
    }
    pub(crate) fn evidence_failed(&self) -> bool {
        self.conflicting_duplicate_confirmed.is_some()
    }
    pub(crate) fn conflicting_duplicate_confirmed(&self) -> Option<(Slot, Hash, Hash)> {
        self.conflicting_duplicate_confirmed
    }
    pub(crate) fn duplicate_hash(&self, slot: Slot) -> Option<Hash> {
        self.duplicate_confirmed.get(&slot).copied()
    }
    pub(crate) fn duplicate_entries(&self) -> impl Iterator<Item = (Slot, Hash)> + '_ {
        self.duplicate_confirmed.iter().map(|(&s, &h)| (s, h))
    }
    pub fn note_frozen(&mut self, slot: Slot) -> Vec<Slot> {
        if slot < self.applied_floor {
            return vec![];
        }
        self.frozen.insert(slot);
        if self.pending.remove(&slot) {
            self.visible_tip = self.visible_tip.max(Some(slot));
            vec![slot]
        } else {
            vec![]
        }
    }
    pub fn note_committed(&mut self, slot: Slot) -> Vec<Slot> {
        self.committed_frontier = self.committed_frontier.max(slot);
        self.note_frozen(slot)
    }
    // Preserve the parent's native aggregation seam and exact monotone source.
    pub fn observe_bank_roots(
        &mut self,
        bank: (Slot, Hash),
        rooted_stake: Vec<(Slot, u64)>,
        total: u64,
    ) -> Option<Slot> {
        let highest = solana_runtime::consensus::commitment::get_highest_super_majority_root(
            rooted_stake,
            total,
        );
        if highest > self.roots.supermajority_root {
            self.roots.supermajority_root = highest;
            self.roots.source_bank = Some(bank);
            Some(highest)
        } else {
            None
        }
    }
    pub fn finalized_slot(&self) -> Slot {
        self.roots.supermajority_root.min(self.committed_frontier)
    }
    pub fn supermajority_root(&self) -> Slot {
        self.roots.supermajority_root
    }
    pub fn root_source_bank(&self) -> Option<(Slot, Hash)> {
        self.roots.source_bank
    }
    pub fn applied_floor(&self) -> Slot {
        self.applied_floor
    }
    pub fn note_applied_root(&mut self, root: Slot) {
        self.applied_floor = self.applied_floor.max(root);
        self.committed_frontier = self.committed_frontier.max(root);
        self.confirmed.retain(|s, _| *s >= self.applied_floor);
        self.duplicate_confirmed
            .retain(|s, _| *s >= self.applied_floor);
        self.pending.retain(|s| *s >= self.applied_floor);
        self.frozen.retain(|s| *s >= self.applied_floor);
        self.visible_tip = self.visible_tip.max(Some(root));
    }
    pub fn confirmed_slot(&self) -> Option<Slot> {
        self.visible_tip
    }
    pub fn confirmed_entries(&self) -> impl Iterator<Item = (Slot, Hash)> + '_ {
        self.confirmed.iter().map(|(&s, &h)| (s, h))
    }
    pub fn confirmed_hash(&self, slot: Slot) -> Option<Hash> {
        self.confirmed.get(&slot).copied()
    }
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
    pub fn stats(&self) -> &CommitmentStats {
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn tracker() -> CommitmentTracker {
        CommitmentTracker::new(0)
    }
    #[test]
    fn native_root_aggregation_is_monotone_and_does_not_confirm() {
        let mut t = tracker();
        let hash = Hash::new_unique();
        assert_eq!(
            t.observe_bank_roots((90, hash), vec![(20, 60), (10, 10)], 100),
            Some(10)
        );
        assert_eq!(t.observe_bank_roots((91, hash), vec![(2, 100)], 100), None);
        assert_eq!(t.root_source_bank(), Some((90, hash)));
        assert_eq!(t.confirmed_slot(), None);
    }
    #[test]
    fn native_notifications_wait_for_freeze_and_detect_split_duplicate_confirmation() {
        let mut t = tracker();
        let a = Hash::new_unique();
        let b = Hash::new_unique();
        t.observe_native_confirmations(vec![(5, a)], vec![(5, a)]);
        assert_eq!(t.confirmed_slot(), None);
        assert_eq!(t.note_frozen(5), vec![5]);
        t.observe_native_confirmations(vec![], vec![(5, b)]);
        assert_eq!(t.conflicting_duplicate_confirmed(), Some((5, a, b)));
    }
}
