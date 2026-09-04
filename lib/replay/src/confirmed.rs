//! RAM confirmed chain + pending-root evidence (observer-bank design
//! Phase 4, `docs/design/agave-observer-bank-parity.md`).
//!
//! The [`CommitmentTracker`](crate::commitment::CommitmentTracker) latches
//! every >2/3 exact-hash crossing; this structure turns those crossings
//! into the ancestry-linked chain of banks bm actually holds — the chain
//! Phase 5's root application will retire against the durable delta. No
//! durable effect: the chain is session-local RAM bookkeeping over frozen
//! observer banks.
//!
//! Per the operator-accepted slot-keyed visibility: a crossing on
//! `(slot, H)` records bm's SERVED bank at that slot (`H'` when bm froze a
//! different version) alongside the tally's attested hash — the evidence
//! pairing that distinguishes "the cluster confirmed a version bm never
//! froze" from a genuine confirmed-to-confirmed fork flip.
//!
//! Violation adjudication (design acceptance test 9, root-time): the
//! chain RECORDS every crossing it can serve, and lineage breaks are
//! EVIDENCE, not immediate fatals — under slot-keyed visibility bm may
//! legitimately hold a different version at a confirmed slot than the
//! tally crossed (a duplicate-slot shape the latch and the tally can
//! disagree on), which only the arriving ROOT can adjudicate. The fatal
//! check is [`crate::feed`]'s root application: a confirmed slot rooting
//! with a different hash than bm's canonical bank, or a root off the
//! chain, halts fatally with the extraction poisoned before any store
//! mutation. The chain's own ambiguity counter surfaces the noisy shapes
//! (`bm_replay_confirmed_ambiguous_total`).

use std::collections::BTreeMap;

use bm_parity::vendored::heaviest_subtree_fork_choice::SlotHashKey;
use solana_clock::{Epoch, Slot};
use solana_hash::Hash;

/// Recorded chain entries retained (matches the tracker's
/// `CONFIRMED_RETENTION`; exceeding it is liveness evidence, never
/// safety — the applied root retires entries in Phase 5).
const CHAIN_RETENTION: usize = 8192;

/// One confirmed slot's pending-root evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfirmedEntry {
    pub slot: Slot,
    /// bm's frozen bank served as confirmed at this slot (may differ from
    /// `attested` under slot-keyed visibility).
    pub served: SlotHashKey,
    /// The tally's exact-hash crossing hash.
    pub attested: Hash,
    /// bm's canonical computed hash for the slot, if the canonical chain
    /// reached it (`None` while only a speculative sibling froze there).
    pub canonical_computed: Option<Hash>,
    /// Lineage against the previous entry could not be proven (root
    /// application adjudicates; see the module header).
    pub ambiguous: bool,
}

/// Synchronous counters surfaced as metrics by the feed.
#[derive(Default, Clone, Copy)]
pub struct ConfirmedChainStats {
    /// Entries evicted by the retention bound (liveness evidence).
    pub evicted: u64,
    /// Entries recorded in an epoch ahead of the session base — the
    /// unrooted confirmed chain crossing an epoch boundary (operator
    /// decision 2026-09-04: speculation refuses boundary slots, so this
    /// surfaces as a bounded processed/confirmed stall, attributed loudly).
    pub cross_epoch: u64,
    /// Entries whose lineage could not be proven against their neighbors
    /// (a sibling-served entry, or a late lower entry against a higher
    /// tip). Evidence only — root application adjudicates fatally when
    /// the root arrives (2026-09-04 relaxation: the sync-time fatal was a
    /// false-positive generator on slot-keyed duplicate shapes).
    pub ambiguous: u64,
}

#[derive(Default)]
pub struct ConfirmedChain {
    entries: BTreeMap<Slot, ConfirmedEntry>,
    stats: ConfirmedChainStats,
}

impl ConfirmedChain {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pull-sync from the tracker's latched crossings (ascending): record
    /// every newly resolvable slot, skipping (not failing) crossings whose
    /// slot has no frozen bank yet — they record at a later sync when the
    /// freeze lands (a late lower slot then checks as an ANCESTOR of the
    /// current tip, not a descendant). `ancestry_contains(candidate,
    /// ancestor)` answers exact lineage; `canonical_of(slot)` supplies the
    /// canonical-hash evidence field.
    #[allow(clippy::too_many_arguments)]
    pub fn sync<R, A, C, E>(
        &mut self,
        crossings: impl Iterator<Item = (Slot, Hash)>,
        resolve_served: R,
        ancestry_contains: A,
        canonical_of: C,
        epoch_of: E,
        base_epoch: Epoch,
    ) where
        R: Fn(Slot, Hash) -> Option<SlotHashKey>,
        A: Fn(SlotHashKey, SlotHashKey) -> bool,
        C: Fn(Slot) -> Option<Hash>,
        E: Fn(Slot) -> Epoch,
    {
        for (slot, attested) in crossings {
            if self.entries.contains_key(&slot) {
                continue;
            }
            let Some(served) = resolve_served(slot, attested) else {
                // No frozen bank at this slot yet — the crossing stays
                // pending; a later sync retries.
                continue;
            };
            let mut ambiguous = false;
            if let Some((previous_slot, previous_served)) = self.tip_evidence() {
                let canonical = |served: SlotHashKey, computed: Option<Hash>| {
                    computed.is_some_and(|hash| hash == served.1)
                };
                let consistent = if slot > previous_slot
                    && canonical(served, canonical_of(slot))
                    && self.tip_is_canonical()
                {
                    // Both entries serve bm's CANONICAL banks: the canonical
                    // chain is linear (parent = frontier), so any higher
                    // canonical slot descends from any lower one — by
                    // construction, no ancestry walk needed. This is also
                    // what survives a reroot-pruned HSF (confirmed slots
                    // are sparse — typically every 4-8 slots, only
                    // direct-attestation slots cross — so entries are
                    // rarely contiguous).
                    true
                } else if slot > previous_slot {
                    // A sibling-served entry extends the chain: it must
                    // descend from the previous tip exactly.
                    ancestry_contains(served, previous_served)
                } else {
                    // A late lower slot: its bank froze after the tip
                    // recorded, so the tip must descend from IT.
                    slot < previous_slot && ancestry_contains(previous_served, served)
                };
                if !consistent {
                    // Ambiguous, not proven-fatal: under slot-keyed
                    // visibility bm may hold the "other" version at a
                    // confirmed slot. Root application adjudicates when
                    // the root arrives; record with evidence.
                    ambiguous = true;
                    self.stats.ambiguous += 1;
                }
            }
            let entry = ConfirmedEntry {
                slot,
                served,
                attested,
                canonical_computed: canonical_of(slot),
                ambiguous,
            };
            if epoch_of(slot) != base_epoch {
                self.stats.cross_epoch += 1;
            }
            self.entries.insert(slot, entry);
            self.enforce_retention();
        }
    }

    fn tip_evidence(&self) -> Option<(Slot, SlotHashKey)> {
        self.entries
            .iter()
            .next_back()
            .map(|(&slot, entry)| (slot, entry.served))
    }

    /// Whether the current tip's served bank is bm's canonical bank at its
    /// slot (the canonical-contiguous fast path's other half).
    fn tip_is_canonical(&self) -> bool {
        self.entries
            .values()
            .next_back()
            .is_some_and(|entry| entry.canonical_computed == Some(entry.served.1))
    }

    fn enforce_retention(&mut self) {
        while self.entries.len() > CHAIN_RETENTION {
            let oldest = *self.entries.keys().next().expect("chain exceeds retention");
            self.entries.remove(&oldest);
            self.stats.evicted += 1;
        }
    }

    /// The highest recorded slot (the chain tip; crossings above it may
    /// still be pending their freeze).
    pub fn tip(&self) -> Option<Slot> {
        self.entries.keys().next_back().copied()
    }

    /// Entries recorded above `base` (bm's committed frontier until Phase 5
    /// re-keys it to the applied root) — the pending-root evidence count.
    pub fn len_above(&self, base: Slot) -> usize {
        self.entries.range((base + 1)..).count()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, slot: Slot) -> Option<&ConfirmedEntry> {
        self.entries.get(&slot)
    }

    /// Entries in `(from, to]` — root application's verification range.
    pub fn entries_between(
        &self,
        from: Slot,
        to: Slot,
    ) -> impl Iterator<Item = (&Slot, &ConfirmedEntry)> {
        self.entries.range((from + 1)..=to)
    }

    /// Retire entries at/below `root` (the applied root retired their
    /// pending-root evidence; Phase 5's application path).
    pub fn retire_below(&mut self, root: Slot) {
        let split = self.entries.split_off(&(root + 1));
        self.entries = split;
    }

    pub fn stats(&self) -> &ConfirmedChainStats {
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// A fake fork: keys are `(slot, version)` with version 0 the
    /// canonical line; a version's banks share its hash so lineage is
    /// "same version, higher slot descends".
    #[derive(Default)]
    struct Fork {
        frozen: HashMap<Slot, Vec<Hash>>,
    }

    impl Fork {
        fn freeze(&mut self, slot: Slot, version: u8) {
            self.frozen
                .entry(slot)
                .or_default()
                .push(Fork::key(slot, version).1);
        }

        fn key(slot: Slot, version: u8) -> SlotHashKey {
            (slot, Hash::new_from_array([version; 32]))
        }

        /// The feed's resolution order: attested-exact, then the canonical
        /// (version-0) freeze, then the first frozen version.
        fn resolve(&self, slot: Slot, attested: Hash) -> Option<SlotHashKey> {
            if self.frozen.get(&slot)?.contains(&attested) {
                return Some((slot, attested));
            }
            if self.frozen.get(&slot)?.contains(&Fork::key(slot, 0).1) {
                return Some(Fork::key(slot, 0));
            }
            self.frozen.get(&slot).map(|hashes| (slot, hashes[0]))
        }

        /// Exact lineage: `(s, v)` descends from `(s', v')` iff same
        /// version and s >= s'.
        fn ancestry(candidate: SlotHashKey, ancestor: SlotHashKey) -> bool {
            candidate.0 >= ancestor.0 && candidate.1 == ancestor.1
        }
    }

    fn epoch_of(_slot: Slot) -> Epoch {
        0
    }

    #[test]
    fn records_ascending_and_reports_tip() {
        let mut fork = Fork::default();
        fork.freeze(3, 0);
        fork.freeze(5, 0);
        let mut chain = ConfirmedChain::new();
        chain
            .sync(
                [(3, Hash::new_unique()), (5, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |slot| (slot == 3 || slot == 5).then_some(Fork::key(slot, 0).1),
                epoch_of,
                0,
            )
            ;
        assert_eq!(chain.tip(), Some(5));
        assert_eq!(chain.len(), 2);
        assert_eq!(chain.get(3).map(|e| e.served), Some(Fork::key(3, 0)));
        assert_eq!(
            chain.get(5).map(|e| e.canonical_computed),
            Some(Some(Fork::key(5, 0).1))
        );
    }

    #[test]
    fn attested_differs_from_served_under_slot_keyed_visibility() {
        // Design acceptance test 6: `(slot, H)` crossed while bm holds
        // `(slot, H')` — the entry records both; slot-keyed, no rejection.
        let mut fork = Fork::default();
        fork.freeze(4, 0);
        let attested = Hash::new_unique();
        let mut chain = ConfirmedChain::new();
        chain
            .sync(
                [(4, attested)].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |_| None,
                epoch_of,
                0,
            )
            ;
        let entry = chain.get(4).unwrap();
        assert_eq!(entry.served, Fork::key(4, 0));
        assert_eq!(entry.attested, attested);
        assert_eq!(entry.canonical_computed, None);
    }

    #[test]
    fn sibling_entry_outside_the_chain_lineage_records_ambiguous() {
        // Slot 6's served bank (a divergent version line) does not descend
        // from the previous tip's version: recorded as AMBIGUOUS evidence
        // (root application adjudicates fatally when the root arrives —
        // the design's containment contract), never a sync-time fatal.
        let mut fork = Fork::default();
        fork.freeze(3, 0);
        fork.freeze(6, 1);
        let mut chain = ConfirmedChain::new();
        chain.sync(
            [(3, Hash::new_unique())].into_iter(),
            |slot, attested| fork.resolve(slot, attested),
            Fork::ancestry,
            |_| None,
            epoch_of,
            0,
        );
        chain.sync(
            [(6, Hash::new_unique())].into_iter(),
            |slot, attested| fork.resolve(slot, attested),
            Fork::ancestry,
            |_| None,
            epoch_of,
            0,
        );
        assert_eq!(chain.stats().ambiguous, 1);
        assert!(chain.get(6).unwrap().ambiguous);
        assert_eq!(chain.len(), 2, "the ambiguous entry records as evidence");
    }

    #[test]
    fn unresolved_crossings_wait_for_their_freeze() {
        let mut fork = Fork::default();
        fork.freeze(4, 0); // slot 3 has not frozen yet
        let mut chain = ConfirmedChain::new();
        chain
            .sync(
                [(3, Hash::new_unique()), (4, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |_| None,
                epoch_of,
                0,
            )
            ;
        assert_eq!(chain.tip(), Some(4));
        assert_eq!(chain.len(), 1, "slot 3's crossing stays pending");
        // Slot 3's bank freezes late (a sibling version on the same
        // version-0 line is impossible this way, so freeze it as version
        // 0): the late lower entry must be an ANCESTOR of the tip.
        fork.freeze(3, 0);
        chain
            .sync(
                [(3, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |_| None,
                epoch_of,
                0,
            )
            ;
        assert_eq!(chain.len(), 2);
        assert_eq!(chain.tip(), Some(4), "the tip is unchanged by the late lower entry");
    }

    #[test]
    fn late_lower_entry_on_a_divergent_version_is_fatal() {
        // The late freeze at slot 3 is a DIFFERENT version than the tip's
        // line: the tip does not descend from it — the same test-9
        // contract in the out-of-order direction.
        let mut fork = Fork::default();
        fork.freeze(4, 0);
        let mut chain = ConfirmedChain::new();
        chain
            .sync([(4, Hash::new_unique())].into_iter(), |slot, attested| {
                fork.resolve(slot, attested)
            }, Fork::ancestry, |_| None, epoch_of, 0)
            ;
        fork.freeze(3, 1);
        chain.sync([(3, Hash::new_unique())].into_iter(), |slot, attested| {
            fork.resolve(slot, attested)
        }, Fork::ancestry, |_| None, epoch_of, 0);
        assert_eq!(chain.stats().ambiguous, 1);
        assert!(chain.get(3).unwrap().ambiguous, "late divergent lower entry flags evidence");
    }

    #[test]
    fn retention_bound_evicts_oldest_with_evidence() {
        let mut fork = Fork::default();
        for slot in 0..CHAIN_RETENTION as Slot + 8 {
            fork.freeze(slot, 0);
        }
        let mut chain = ConfirmedChain::new();
        let crossings: Vec<(Slot, Hash)> = (0..CHAIN_RETENTION as Slot + 8)
            .map(|s| (s, Hash::new_unique()))
            .collect();
        chain
            .sync(
                crossings.into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |_| None,
                epoch_of,
                0,
            )
            ;
        assert_eq!(chain.len(), CHAIN_RETENTION);
        assert_eq!(chain.stats().evicted, 8);
        assert_eq!(chain.tip(), Some(CHAIN_RETENTION as Slot + 7));
    }

    #[test]
    fn contiguous_canonical_entries_survive_a_purged_ancestry() {
        // Regression (2026-09-04, A1 slot 444302802): the crossing latched
        // between the slot's freeze and its commit, so the entry recorded
        // at the commit-site sync AFTER the housekeeping reroot purged the
        // HSF ancestry. Consecutive CANONICAL-chain entries descend by
        // construction and must not depend on the ancestry walk; a
        // divergent entry still violates.
        let mut fork = Fork::default();
        fork.freeze(101, 0);
        fork.freeze(102, 0);
        fn canonical_of(slot: Slot) -> Option<Hash> {
            // Slots 101 and 102 froze canonically in this fixture.
            (slot == 101 || slot == 102).then_some(Fork::key(slot, 0).1)
        }
        // The "purged" ancestry: nothing resolves.
        let purged = |_: SlotHashKey, _: SlotHashKey| false;
        let mut chain = ConfirmedChain::new();
        chain
            .sync(
                [(101, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                purged,
                canonical_of,
                epoch_of,
                0,
            )
            ;
        chain
            .sync(
                [(102, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                purged,
                canonical_of,
                epoch_of,
                0,
            )
            ;
        assert_eq!(chain.tip(), Some(102));

        // A divergent sibling at 103 (no canonical freeze): the fast path
        // does not apply and the purged ancestry cannot justify it —
        // recorded as ambiguous evidence, root adjudicates.
        fork.freeze(103, 1);
        chain.sync(
            [(103, Hash::new_unique())].into_iter(),
            |slot, attested| fork.resolve(slot, attested),
            purged,
            canonical_of,
            epoch_of,
            0,
        );
        assert_eq!(chain.stats().ambiguous, 1);
        assert!(chain.get(103).unwrap().ambiguous);
    }

    #[test]
    fn cross_epoch_entries_count_loudly() {
        let mut fork = Fork::default();
        fork.freeze(90, 0);
        fork.freeze(105, 0);
        let mut chain = ConfirmedChain::new();
        let epochs = |slot: Slot| if slot >= 100 { 1u64 } else { 0u64 };
        chain
            .sync(
                [(90, Hash::new_unique()), (105, Hash::new_unique())].into_iter(),
                |slot, attested| fork.resolve(slot, attested),
                Fork::ancestry,
                |_| None,
                epochs,
                0,
            )
            ;
        assert_eq!(chain.stats().cross_epoch, 1);
        assert_eq!(chain.len_above(100), 1, "the unrooted entry above the base");
    }
}
