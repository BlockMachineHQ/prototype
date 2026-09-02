//! Vote-driven fork choice — a minimal, slot-keyed port of agave's
//! `HeaviestSubtreeForkChoice` (`core/src/consensus/heaviest_subtree_fork_choice.rs`)
//! reduced to what a replay-only OBSERVER needs. bm does not vote, so it carries
//! **no Tower** (lockouts / switch proofs / vote-threshold depth) — that layer is
//! self-restraint for a voting node, governing whether *this* validator may
//! switch, not which fork is objectively heaviest. An observer reads
//! `stake_voted_subtree` directly.
//!
//! ## Why subtree weight, not an exact-slot 52% tally
//!
//! A prior attempt gated commitment on a per-`(slot, hash)` distinct-voter 52%
//! tally (agave's optimistic/duplicate confirmation, which credits ONLY the
//! exact last-voted slot — `cluster_info_vote_listener::track_optimistic_confirmation_vote`).
//! That WEDGED on mainnet ("confirmed N slots then stalled, block buffered but
//! never crossing 52%"): a validator's newest vote is spread across adjacent
//! slots (vote latency, skipped votes), so for many *canonical* slots fewer than
//! 52% of stake ever has its newest vote on that exact slot number. Agave never
//! uses that tally to *select* a fork — it selects by `stake_voted_subtree`,
//! the stake that voted for a slot OR ANY DESCENDANT (`aggregate_slot`,
//! `stake_voted_subtree = stake_voted_at + Σ children.stake_voted_subtree`,
//! `heaviest_subtree_fork_choice.rs:863,896`). The subtree sum crosses a
//! supermajority quickly because essentially the whole voting cluster's newest
//! vote lands somewhere in the child's subtree.
//!
//! So the GATE here is: a child of the frontier may be committed once its
//! `stake_voted_subtree` exceeds `DUPLICATE_THRESHOLD` (52%) of total active
//! stake. Because >50% is a strict majority, at most one child can qualify — the
//! sibling fork can hold <48% and can never overtake — so an irreversible commit
//! (bm has no rollback) is safe. Confirmation is **latched** monotone: once a
//! subtree crosses the threshold the slot stays confirmed even if a later
//! subtract-on-change dips its weight (a voter abandoning the fork bm already
//! committed cannot un-commit it).
//!
//! Two accountings live here:
//!
//! 1. **Subtree weight** (agave `aggregate_slot`): latest-vote-only per voter
//!    with **subtract-on-change** — a voter moving its vote subtracts its stake
//!    from the old slot and adds it to the new, then both re-aggregate up their
//!    ancestors. `heaviest_child` (heaviest subtree, lower-slot tiebreak) drives
//!    repair PRIORITIZATION before confirmation.
//! 2. **Confirmation latch** (`subtree > 52%`): the commit GATE.
//!
//! The structure is pure (slot/stake math); the feed parses votes and feeds
//! `(voter, slot)` pairs in, while repair reads the heaviest/confirmed chain out.
//! It lives in `bm-shred` (not `bm-replay`) so both the replay feed (which already
//! depends on `bm-shred`) and the repair thread can share one
//! `Arc<Mutex<ForkChoice>>` without a dependency cycle.

use std::collections::{BTreeSet, HashMap, HashSet};

use solana_clock::Slot;
use solana_epoch_schedule::EpochSchedule;
use solana_pubkey::Pubkey;

use crate::{
    epoch::{EpochStakeCatalog, EpochStakeContext, EpochStakeRecord},
    vote_tally::threshold_stake,
};

/// How many slots above the replay frontier (the fork-choice root) votes are
/// harvested/accepted each pass. A vote for slot S lands in its descendants
/// S+1…S+~30, so to confirm the frontier's next child the harvest must reach a
/// few tens of slots past it; 128 covers that with margin (incl. multi-slot skip
/// runs) while bounding the per-pass peek scan. Shared by the feed's block-vote
/// harvest AND the gossip vote listener's window gate: a gossip vote above
/// `root + HARVEST_WINDOW` must be DROPPED, not fed — `add_vote` is
/// latest-vote-only, so a far-ahead vote (live tip during catch-up) would pin
/// each voter's `latest_vote` above the frontier and starve the gate of the
/// nearby block-harvested votes that actually confirm it (`prev >= slot` makes
/// them no-ops), wedging catch-up until a commit that can then never happen.
pub const HARVEST_WINDOW: Slot = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LatestVote {
    slot: Slot,
    stake: u64,
}

pub struct ForkChoice {
    /// Replay frontier: the last committed (confirmed) slot. Votes/edges at or
    /// below it are irrelevant — bm has already moved past them.
    root: Slot,
    /// slot → parent, for every slot inserted (a completed block). The root has
    /// no entry. A `slot`'s parent is always `< slot`, so the tree is acyclic and
    /// every walk strictly monotone.
    parents: HashMap<Slot, Slot>,
    /// parent → children, for O(1) sibling iteration. Every tracked slot has an
    /// entry (possibly empty) so leaf queries don't allocate.
    children: HashMap<Slot, BTreeSet<Slot>>,
    /// Each voter's latest voted slot and the exact stake credited there, for
    /// subtract-on-change across epoch stake transitions.
    latest_vote: HashMap<Pubkey, LatestVote>,
    /// Stake whose latest vote is exactly this slot (agave `stake_voted_at`).
    stake_at: HashMap<Slot, u64>,
    /// `stake_at[s] + Σ children.subtree` (agave `stake_voted_subtree`), kept
    /// current by `aggregate_up`.
    subtree: HashMap<Slot, u64>,
    /// Slots whose subtree has crossed `threshold_stake` at least once — the
    /// monotone confirmation latch. The commit gate reads this.
    confirmed: HashSet<Slot>,
    /// Frozen stake inputs selected by the voted/candidate slot's epoch.
    catalog: EpochStakeCatalog,
    /// Votes whose slot's epoch had no catalog context, credited zero stake
    /// (agave `heaviest_subtree_fork_choice.rs:1073-1077`). Raw harvested votes
    /// are execution-unverified network data (P0-2), so this is reachable input,
    /// not an invariant violation.
    unknown_epoch_votes: u64,
}

impl ForkChoice {
    /// `stakes` maps each vote account to its frozen delegated stake;
    /// `total_stake` is the epoch's total active stake (the confirmation
    /// denominator). With tracking off (both empty/zero) nothing ever confirms,
    /// so the gate would never release — callers must only construct this when
    /// stake data is present (else use the legacy no-fork-choice path).
    pub fn new(root: Slot, stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        let checked_total = stakes
            .values()
            .try_fold(0u64, |total, stake| total.checked_add(*stake))
            .expect("fork-choice stake total overflow");
        assert_eq!(
            total_stake, checked_total,
            "fork-choice total stake does not match stakes map"
        );

        let last_slot = root
            .checked_add(HARVEST_WINDOW)
            .expect("fork-choice static epoch range overflow");
        let slots_per_epoch = Slot::MAX;
        let schedule = EpochSchedule::custom(slots_per_epoch, slots_per_epoch, false);
        let records = stakes
            .into_iter()
            .filter(|(_, stake)| *stake != 0)
            .map(|(vote_pubkey, stake)| EpochStakeRecord {
                vote_pubkey,
                stake,
                // ForkChoice consumes stake only; static callers have no voter
                // authorization context to preserve.
                authorized_voter: vote_pubkey,
            })
            .collect::<Vec<_>>();
        let catalog = EpochStakeCatalog::new(schedule);
        let first_epoch = catalog.epoch_schedule().get_epoch(root);
        let last_epoch = catalog.epoch_schedule().get_epoch(last_slot);
        for epoch in first_epoch..=last_epoch {
            let context = EpochStakeContext::new(epoch, records.clone())
                .expect("invalid static fork-choice epoch stake context");
            catalog
                .publish(context)
                .expect("failed to publish static fork-choice epoch stake context");
        }

        Self::new_with_catalog(root, catalog)
    }

    /// Construct fork choice from slot-addressable frozen epoch stake contexts.
    /// The catalog must cover the root and every slot admitted into the tree.
    pub fn new_with_catalog(root: Slot, catalog: EpochStakeCatalog) -> Self {
        assert!(
            catalog.for_slot(root).is_some(),
            "missing fork-choice epoch stake context for root slot {root}"
        );
        let mut children = HashMap::new();
        children.insert(root, BTreeSet::new());
        Self {
            root,
            parents: HashMap::new(),
            children,
            latest_vote: HashMap::new(),
            stake_at: HashMap::new(),
            subtree: HashMap::new(),
            confirmed: HashSet::new(),
            catalog,
            unknown_epoch_votes: 0,
        }
    }

    pub fn root(&self) -> Slot {
        self.root
    }

    /// Number of slots currently tracked in the tree (for observability).
    pub fn tracked_slots(&self) -> usize {
        self.children.len()
    }

    /// Whether `slot` survived the latest root prune. The replay harvester uses
    /// this to invalidate dedup state for disconnected slots whose vote weights
    /// were dropped by [`Self::set_root`].
    pub fn contains_slot(&self, slot: Slot) -> bool {
        self.children.contains_key(&slot)
    }

    /// Add a completed block's `(slot → parent)` edge. Idempotent; a conflicting
    /// re-insert is ignored (the feed already halts on a slot reporting two
    /// parents, so the first edge is authoritative here). Votes for `slot` may
    /// have arrived before its block did — they accumulated in `stake_at` keyed
    /// by slot, and this links `slot` into the tree and propagates its
    /// accumulated weight up the now-known parent chain (latching confirmation
    /// along the way).
    /// Returns the slots whose confirmation latched during this insert (the
    /// bridge `ConfirmedGate` event source). Callers publish AFTER releasing
    /// the fork-choice lock — publishing under it would nest the bridge's
    /// subscriber mutex inside this one.
    pub fn insert(&mut self, slot: Slot, parent: Slot) -> Vec<Slot> {
        if slot <= self.root || self.parents.contains_key(&slot) {
            return Vec::new();
        }
        self.parents.insert(slot, parent);
        self.children.entry(parent).or_default().insert(slot);
        self.children.entry(slot).or_default();
        let mut newly_confirmed = Vec::new();
        self.aggregate_up(slot, &mut newly_confirmed);
        newly_confirmed
    }

    /// Fold one `(voter, voted_slot)` harvested from a replayed or peeked block
    /// into the subtree weight: latest-vote-only with subtract-on-change. Votes
    /// at or below root are ignored. An unstaked vote is retained with zero
    /// credited stake so a later stale vote cannot restore old-epoch weight. The
    /// attested bank hash is intentionally NOT tracked here — fork choice is
    /// hash-agnostic (duplicate `(slot, hash)` handling is out of scope; the
    /// replay oracle verifies the hash post-replay).
    /// Returns the slots whose confirmation latched while folding this vote
    /// (the bridge `ConfirmedGate` event source). Callers publish AFTER
    /// releasing the fork-choice lock.
    pub fn add_vote(&mut self, voter: Pubkey, slot: Slot) -> Vec<Slot> {
        if slot <= self.root {
            return Vec::new();
        }
        if let Some(prev) = self.latest_vote.get(&voter)
            && prev.slot >= slot
        {
            // Older-or-equal vote: leave the latest-vote weight where it is.
            return Vec::new();
        }

        // agave credits ZERO stake to a vote whose slot's epoch has no stakes —
        // `epoch_stakes.get(&epoch) … .unwrap_or(0)`
        // (heaviest_subtree_fork_choice.rs:1052, 1073-1077) — never a panic.
        // Harvested votes are raw network data (any tx can carry a vote
        // instruction naming an arbitrary slot), so an out-of-catalog epoch is
        // reachable input for this observer, not an internal invariant.
        let mut newly_confirmed = Vec::new();
        let stake = match self.catalog.for_slot(slot) {
            Some(context) => context.stakes().get(&voter).copied().unwrap_or(0),
            None => {
                self.unknown_epoch_votes += 1;
                0
            }
        };
        if let Some(prev) = self.latest_vote.get(&voter).copied() {
            let entry = self.stake_at.entry(prev.slot).or_default();
            *entry = entry
                .checked_sub(prev.stake)
                .expect("latest fork-choice vote stake exceeds slot stake");
            self.aggregate_up(prev.slot, &mut newly_confirmed);
        }

        self.latest_vote.insert(voter, LatestVote { slot, stake });
        let entry = self.stake_at.entry(slot).or_default();
        *entry = entry
            .checked_add(stake)
            .expect("fork-choice slot stake overflow");
        self.aggregate_up(slot, &mut newly_confirmed);
        newly_confirmed
    }

    /// The confirmed child of `parent` (the unique child whose subtree the
    /// cluster has driven past 52% stake), or `None` if no child has confirmed
    /// yet. This is the replay gate: only a confirmed child may be committed. At
    /// most one child can cross 52% subtree, but if (impossibly) several did we
    /// return the heaviest.
    pub fn confirmed_child(&self, parent: Slot) -> Option<Slot> {
        let kids = self.children.get(&parent)?;
        kids.iter()
            .copied()
            .filter(|child| self.is_confirmed(*child))
            .max_by(|&a, &b| self.weight_cmp(a, b))
    }

    /// Heaviest child of `parent` by `stake_voted_subtree`, lower-slot tiebreak —
    /// agave's `best_slot` choice. Used to PRIORITIZE repair before confirmation;
    /// returns the lowest child when no votes have landed yet (all weights 0).
    pub fn heaviest_child(&self, parent: Slot) -> Option<Slot> {
        let kids = self.children.get(&parent)?;
        kids.iter().copied().max_by(|&a, &b| self.weight_cmp(a, b))
    }

    /// Whether `slot`'s subtree has crossed the confirmation threshold (latched).
    /// The root is the trusted starting point and is always confirmed.
    pub fn is_confirmed(&self, slot: Slot) -> bool {
        slot == self.root || self.confirmed.contains(&slot)
    }

    /// `stake_voted_subtree(slot)` — for observability/tests.
    pub fn subtree_stake(&self, slot: Slot) -> u64 {
        self.subtree.get(&slot).copied().unwrap_or(0)
    }

    /// The root epoch's confirmation cutoff, for existing diagnostics.
    pub fn threshold(&self) -> u64 {
        self.threshold_for_slot(self.root)
    }

    /// The confirmation cutoff for `slot`'s epoch. A slot whose epoch has no
    /// catalog context can never confirm — bm has no stake denominator for it —
    /// so the cutoff saturates to `u64::MAX` (the latch comparison is strictly
    /// greater-than, so it never fires). This mirrors agave's zero-stake
    /// treatment of unknown-epoch votes (`heaviest_subtree_fork_choice.rs:1073-1077`)
    /// on the threshold side instead of panicking on raw network input.
    pub fn threshold_for_slot(&self, slot: Slot) -> u64 {
        self.catalog
            .for_slot(slot)
            .map(|context| threshold_stake(context.total_stake().get()))
            .unwrap_or(u64::MAX)
    }

    /// Cumulative votes credited zero stake because their slot's epoch had no
    /// catalog context (observability; drained by the feed's metric flush).
    pub fn unknown_epoch_votes(&self) -> u64 {
        self.unknown_epoch_votes
    }

    /// `(child, stake_voted_subtree, is_confirmed)` for each child of `parent` —
    /// the gate's view of why it is or isn't releasing, for the stall diagnostic.
    pub fn child_weights(&self, parent: Slot) -> Vec<(Slot, u64, bool)> {
        self.children
            .get(&parent)
            .map(|kids| {
                kids.iter()
                    .map(|&c| (c, self.subtree_stake(c), self.is_confirmed(c)))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The chain of confirmed slots from root upward, following `confirmed_child`.
    /// Returned as `[root, c1, c2, …]` where consecutive entries are parent/child
    /// (so a jump in slot number is a cluster-skipped gap). Its last element is
    /// the highest confirmed slot. Repair uses this to treat the interior gaps as
    /// PROVABLY skipped — only confirmed edges justify excluding a slot from
    /// repair.
    pub fn confirmed_chain_from_root(&self) -> Vec<Slot> {
        let mut chain = vec![self.root];
        let mut cur = self.root;
        while let Some(next) = self.confirmed_child(cur) {
            chain.push(next);
            cur = next;
        }
        chain
    }

    /// The duplicate-confirmed popularity chain from root upward — the chain
    /// whose every edge's child carries live `stake_voted_subtree >=
    /// DUPLICATE_THRESHOLD` of its epoch's stake (upstream compare is `>=`
    /// against the truncated `(total_stake * DUPLICATE_THRESHOLD) as u64`;
    /// `repair/repair_weight.rs:754-830` uses exactly this popularity test,
    /// which may name a slot one threshold-step ahead of the strict `>` commit
    /// latch). Unlike [`Self::confirmed_chain_from_root`] this is LIVE
    /// evidence, not the monotone commit latch: it follows the cluster's
    /// current weights, so it keeps tracking the cluster during harvest
    /// outages while the latch waits for re-linked edges — and it is the
    /// Agave-evidence basis that repair exclusion keeps when the 52% latch is
    /// removed (Phase 3). Interior gaps of consecutive entries carry the same
    /// provably-skipped meaning as the latch chain's.
    pub fn duplicate_confirmed_chain_from_root(&self) -> Vec<Slot> {
        let mut chain = vec![self.root];
        let mut cur = self.root;
        while let Some(next) = self.duplicate_confirmed_child(cur) {
            chain.push(next);
            cur = next;
        }
        chain
    }

    /// The child of `parent` whose live subtree weight has reached the
    /// duplicate-confirmation (popularity) threshold, if any. At most one
    /// child can hold `>= 52%+` at an instant (upstream
    /// `const_assert!(DUPLICATE_THRESHOLD > 0.5)`); if weights ever tie above
    /// the threshold anyway we return the heaviest, matching upstream's
    /// unique-child assumption defensively.
    pub fn duplicate_confirmed_child(&self, parent: Slot) -> Option<Slot> {
        let kids = self.children.get(&parent)?;
        let mut best: Option<(Slot, u64)> = None;
        for &child in kids {
            let weight = self.subtree_stake(child);
            if weight >= self.duplicate_confirmed_threshold_for_slot(child) {
                let heavier = best
                    .map(|(slot, stake)| weight > stake || (weight == stake && child < slot))
                    .unwrap_or(true);
                if heavier {
                    best = Some((child, weight));
                }
            }
        }
        best.map(|(slot, _)| slot)
    }

    /// The truncated duplicate-confirmation cutoff for `slot`'s epoch:
    /// `(total_stake * DUPLICATE_THRESHOLD) as u64` (upstream
    /// `repair/repair_weight.rs` `duplicate_confirmed_threshold`). An
    /// out-of-catalog epoch has no stake denominator, so it saturates to
    /// `u64::MAX` (never popular — a slot bm has no stake evidence for must
    /// stay repairable, not be skipped).
    pub fn duplicate_confirmed_threshold_for_slot(&self, slot: Slot) -> u64 {
        self.catalog
            .for_slot(slot)
            .map(|context| threshold_stake(context.total_stake().get()))
            .unwrap_or(u64::MAX)
    }

    /// The highest confirmed slot reachable from root (the confirmed frontier).
    pub fn confirmed_tip(&self) -> Slot {
        let mut cur = self.root;
        while let Some(next) = self.confirmed_child(cur) {
            cur = next;
        }
        cur
    }

    /// The highest slot on the heaviest chain from root (the heaviest frontier).
    pub fn heaviest_tip(&self) -> Slot {
        let mut cur = self.root;
        while let Some(next) = self.heaviest_child(cur) {
            cur = next;
        }
        cur
    }

    /// Advance the root to a newly committed slot, dropping everything not in its
    /// descendant subtree (the old root, abandoned siblings, their votes). Mirrors
    /// agave `set_tree_root` removing `subtree_diff(old_root, new_root)`.
    pub fn set_root(&mut self, new_root: Slot) {
        if new_root <= self.root {
            return;
        }
        // Keep new_root + everything reachable from it through `children`.
        let mut keep: HashSet<Slot> = HashSet::new();
        keep.insert(new_root);
        let mut stack = vec![new_root];
        while let Some(s) = stack.pop() {
            if let Some(kids) = self.children.get(&s) {
                for &c in kids {
                    if keep.insert(c) {
                        stack.push(c);
                    }
                }
            }
        }
        // new_root has no parent edge; every other kept slot keeps its parent.
        self.parents
            .retain(|slot, _| *slot != new_root && keep.contains(slot));
        self.children.retain(|slot, _| keep.contains(slot));
        for kids in self.children.values_mut() {
            kids.retain(|child| keep.contains(child));
        }
        self.stake_at.retain(|slot, _| keep.contains(slot));
        self.subtree.retain(|slot, _| keep.contains(slot));
        self.confirmed.retain(|slot| keep.contains(slot));
        self.latest_vote.retain(|_, vote| keep.contains(&vote.slot));
        self.children.entry(new_root).or_default();
        self.root = new_root;
    }

    /// Recompute `subtree` for `from` and walk up its ancestors, recomputing each
    /// (a child's change shifts every ancestor's subtree) and latching
    /// confirmation for any slot whose subtree now exceeds the threshold. Stops at
    /// root or the first slot not yet linked to a parent — a vote can land before
    /// its block, in which case the weight waits in `stake_at`/`subtree[from]`
    /// until `insert` links it and re-aggregates. O(ancestor depth); bounded
    /// because the feed only feeds votes within a small window above the frontier.
    fn aggregate_up(&mut self, from: Slot, newly_confirmed: &mut Vec<Slot>) {
        let mut cur = Some(from);
        while let Some(s) = cur {
            let own = self.stake_at.get(&s).copied().unwrap_or(0);
            let kids: u64 = self
                .children
                .get(&s)
                .map(|cs| {
                    cs.iter()
                        .map(|c| self.subtree.get(c).copied().unwrap_or(0))
                        .sum()
                })
                .unwrap_or(0);
            let weight = own.saturating_add(kids);
            self.subtree.insert(s, weight);
            // Latch confirmation monotone: a strict-majority subtree can never be
            // overtaken by a sibling, so it is safe to commit irreversibly even
            // if a later subtract-on-change dips this weight. Two guards keep the
            // latch sound:
            //   * Only the FIRST sibling to cross wins — if a sibling is already
            //     confirmed we never latch this one. A strict majority is unique
            //     at any instant, but votes accumulate over time, so without this
            //     a mass defection to a sibling fork could latch both. (In the
            //     real cluster lockouts forbid that switch; bm models no lockout,
            //     so it defends explicitly.)
            //   * Only latch a slot already linked to a parent. A vote can land
            //     before its block (`s` not yet in `parents`); confirming it then
            //     would skip the sibling check. `insert` re-aggregates and latches
            //     it once linked.
            if s != self.root
                && weight > self.threshold_for_slot(s)
                && !self.confirmed.contains(&s)
                && let Some(&parent) = self.parents.get(&s)
            {
                let sibling_confirmed = self
                    .children
                    .get(&parent)
                    .is_some_and(|kids| kids.iter().any(|c| *c != s && self.confirmed.contains(c)));
                if !sibling_confirmed {
                    self.confirmed.insert(s);
                    newly_confirmed.push(s);
                }
            }
            if s == self.root {
                break;
            }
            cur = self.parents.get(&s).copied();
        }
    }

    /// Ordering for `max_by`: heavier subtree wins; on a tie the LOWER slot wins
    /// (agave `max_by_weight`, `slot1.cmp(slot2).reverse()`). Encoded so the lower
    /// slot compares strictly greater, leaving no genuine ties.
    fn weight_cmp(&self, a: Slot, b: Slot) -> std::cmp::Ordering {
        let wa = self.subtree.get(&a).copied().unwrap_or(0);
        let wb = self.subtree.get(&b).copied().unwrap_or(0);
        wa.cmp(&wb).then(b.cmp(&a))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }
    /// 10 voters, 10 stake each → total 100, threshold = 52. A subtree confirms
    /// with > 52 stake, i.e. ≥ 6 distinct voters (60); 5 (50) is below.
    fn stakes_10() -> (HashMap<Pubkey, u64>, u64) {
        let mut m = HashMap::new();
        for i in 0..10u8 {
            m.insert(pk(i), 10);
        }
        (m, 100)
    }

    #[test]
    fn votes_below_root_are_ignored() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.add_vote(pk(0), 50);
        assert!(fc.stake_at.is_empty());
        assert!(fc.latest_vote.is_empty());
    }

    #[test]
    #[should_panic(expected = "fork-choice total stake does not match stakes map")]
    fn static_constructor_validates_total_stake() {
        let (stakes, _) = stakes_10();
        let _ = ForkChoice::new(100, stakes, 99);
    }

    #[test]
    fn lone_child_unconfirmed_is_not_selected() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        // No votes → not confirmed → the gate refuses to select it.
        assert_eq!(fc.confirmed_child(100), None);
        assert!(!fc.is_confirmed(101));
    }

    #[test]
    fn child_confirms_only_past_threshold() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        for i in 0..5u8 {
            assert!(fc.add_vote(pk(i), 101).is_empty()); // 50 stake < 52
        }
        assert_eq!(fc.confirmed_child(100), None);
        // The 6th voter crosses the threshold: the latch reports 101 exactly
        // once, on the vote that crossed it.
        assert_eq!(fc.add_vote(pk(5), 101), vec![101]); // 60 stake > 52
        assert_eq!(fc.confirmed_child(100), Some(101));
        assert!(fc.is_confirmed(101));
        // Later votes for the same subtree do not re-report the latch.
        assert!(fc.add_vote(pk(6), 101).is_empty());
    }

    #[test]
    fn insert_reports_vote_before_block_confirmations() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        // 6 voters vote for 103 before its block exists; the weight parks in
        // stake_at until insert links the chain and re-aggregates.
        for i in 0..6u8 {
            assert!(fc.add_vote(pk(i), 103).is_empty());
        }
        assert!(fc.insert(101, 100).is_empty());
        assert!(fc.insert(102, 101).is_empty());
        // Linking 103 re-aggregates: subtree(103) = 60 via its parked votes,
        // and the walk up reports every latching ancestor in chain order.
        assert_eq!(fc.insert(103, 102), vec![103, 102, 101]);
        assert!(fc.is_confirmed(101));
    }

    /// THE regression test: votes that name ONLY DESCENDANTS of the frontier's
    /// child must still confirm that child via subtree weight. The exact-slot
    /// tally the prior attempt used would leave 101 forever unconfirmed here (no
    /// vote ever names 101), which is exactly the mainnet wedge.
    #[test]
    fn descendant_votes_confirm_the_ancestor_child() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 101);
        fc.insert(103, 102);
        // Nobody votes for 101 itself; 6 voters' newest votes are spread across
        // its descendants 102/103. Subtree(101) = 60 > 52 → 101 confirms.
        for i in 0..3u8 {
            fc.add_vote(pk(i), 102);
        }
        for i in 3..6u8 {
            fc.add_vote(pk(i), 103);
        }
        assert_eq!(fc.subtree_stake(101), 60);
        assert_eq!(fc.confirmed_child(100), Some(101));
        assert!(fc.is_confirmed(101));
    }

    #[test]
    fn gap_blocks_propagation_until_relinked() {
        // Descendant votes only reach an ancestor's subtree through a CONTIGUOUS
        // chain of inserted edges. With a hole at 102 (not yet inserted), votes on
        // 103 are stranded and 101 cannot confirm; inserting 102 relinks the chain
        // and the accumulated weight propagates up so 101 confirms. This is exactly
        // why the feed re-inserts the harvest window each pass after set_root
        // pruning — a permanent hole would wedge the gate (subtree stuck at 0).
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(103, 102); // 103's parent 102 is NOT inserted yet (a gap)
        for i in 0..6u8 {
            fc.add_vote(pk(i), 103);
        }
        // 103's weight is stranded — it does not reach 101 across the hole.
        assert_eq!(fc.subtree_stake(101), 0);
        assert_eq!(fc.confirmed_child(100), None);
        // Repair fills 102; re-linking propagates 103's 60 stake up to 101.
        fc.insert(102, 101);
        assert_eq!(fc.subtree_stake(101), 60);
        assert_eq!(fc.confirmed_child(100), Some(101));
    }

    #[test]
    fn confirmation_latches_despite_later_subtract() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100); // sibling fork
        for i in 0..6u8 {
            fc.add_vote(pk(i), 101); // 60 > 52 → 101 confirmed
        }
        assert!(fc.is_confirmed(101));
        // Voters defect to the sibling 102: subtree(101) drops below threshold,
        // but the latch holds (bm may already have committed 101).
        for i in 0..6u8 {
            fc.add_vote(pk(i), 102);
        }
        assert!(fc.subtree_stake(101) <= fc.threshold_for_slot(101));
        assert!(fc.is_confirmed(101));
        assert_eq!(fc.confirmed_child(100), Some(101));
    }

    #[test]
    fn subtract_on_change_moves_stake() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 101);
        fc.add_vote(pk(0), 101);
        assert_eq!(fc.stake_at.get(&101).copied(), Some(10));
        // Same voter moves its latest vote forward to 102: 101 loses the stake.
        fc.add_vote(pk(0), 102);
        assert_eq!(fc.stake_at.get(&101).copied(), Some(0));
        assert_eq!(fc.stake_at.get(&102).copied(), Some(10));
        // Subtree of 101 still includes its child 102's weight.
        assert_eq!(fc.subtree.get(&101).copied(), Some(10));
        assert_eq!(fc.subtree.get(&100).copied(), Some(10));
    }

    #[test]
    fn older_vote_does_not_move_latest() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 101);
        fc.add_vote(pk(0), 102);
        fc.add_vote(pk(0), 101); // stale: must not move stake back
        assert_eq!(fc.stake_at.get(&102).copied(), Some(10));
        assert_eq!(fc.stake_at.get(&101).copied().unwrap_or(0), 0);
    }

    #[test]
    fn gossip_then_harvest_duplicate_counts_once() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);

        // The verified gossip listener sees this vote first; later the same tx
        // appears in a completed block and harvest_votes submits it again.
        fc.add_vote(pk(0), 101);
        fc.add_vote(pk(0), 101);

        assert_eq!(fc.stake_at.get(&101).copied(), Some(10));
        assert_eq!(fc.subtree_stake(101), 10);
        assert_eq!(
            fc.latest_vote.get(&pk(0)),
            Some(&LatestVote {
                slot: 101,
                stake: 10
            })
        );
    }

    #[test]
    fn heaviest_child_wins_with_lower_slot_tiebreak() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100);
        // Equal weight → lower slot (101) wins.
        fc.add_vote(pk(0), 101);
        fc.add_vote(pk(1), 102);
        assert_eq!(fc.heaviest_child(100), Some(101));
        // Tip 102 heavier → it wins.
        fc.add_vote(pk(2), 102);
        assert_eq!(fc.heaviest_child(100), Some(102));
    }

    #[test]
    fn dead_stub_loses_to_growing_canonical_branch() {
        // root 952; bm received a dead minority child 953 and the canonical 957
        // (which skipped 954-956). Votes (on 957 and its descendants) confirm the
        // canonical branch; 953 gets none.
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(952, stakes, total);
        fc.insert(953, 952); // dead branch
        fc.insert(957, 952); // canonical child, skips 954-956
        fc.insert(958, 957);
        // 4 voters' newest is 957, 2 more moved on to 958. subtree(957)=60 > 52
        // (confirmed); subtree(958)=20 < 52 (not yet confirmed — confirmation lags
        // the heaviest tip, the intended near-tip "confirmed commitment" lag).
        for i in 0..4u8 {
            fc.add_vote(pk(i), 957);
        }
        for i in 4..6u8 {
            fc.add_vote(pk(i), 958);
        }
        assert_eq!(fc.confirmed_child(952), Some(957));
        assert_eq!(fc.heaviest_child(952), Some(957));
        // The confirmed chain steps 952 → 957, never touching the dead 953; 958 is
        // the heaviest tip but not yet confirmed.
        assert_eq!(fc.confirmed_chain_from_root(), vec![952, 957]);
        assert_eq!(fc.confirmed_tip(), 957);
        assert_eq!(fc.heaviest_tip(), 958);
    }

    #[test]
    fn at_most_one_child_confirms() {
        // 6 voters on 101, 4 on 102: only 101 can cross 52%.
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100);
        for i in 0..6u8 {
            fc.add_vote(pk(i), 101);
        }
        for i in 6..10u8 {
            fc.add_vote(pk(i), 102);
        }
        assert_eq!(fc.confirmed_child(100), Some(101));
        assert!(!fc.is_confirmed(102));
    }

    #[test]
    fn vote_before_block_is_credited_on_insert() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        // Confirming votes for 101 arrive before its block is inserted.
        for i in 0..6u8 {
            fc.add_vote(pk(i), 101);
        }
        assert_eq!(fc.confirmed_child(100), None); // not in the tree yet
        fc.insert(101, 100);
        assert_eq!(fc.confirmed_child(100), Some(101));
        // Subtree weight propagated up on insert.
        assert_eq!(fc.subtree.get(&100).copied(), Some(60));
    }

    #[test]
    fn set_root_prunes_other_forks_and_below() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100); // abandoned sibling of 102
        fc.insert(102, 100);
        fc.insert(103, 102);
        fc.add_vote(pk(0), 101);
        fc.set_root(102);
        assert_eq!(fc.root(), 102);
        assert!(!fc.children.contains_key(&100)); // old root gone
        assert!(!fc.children.contains_key(&101)); // abandoned fork gone
        assert!(fc.children.contains_key(&103)); // kept descendant
        assert!(!fc.parents.contains_key(&102)); // new root has no parent
        assert!(!fc.stake_at.contains_key(&101)); // its votes dropped
    }

    fn epoch_context(epoch: u64, stakes: &[(u8, u64)]) -> EpochStakeContext {
        EpochStakeContext::new(
            epoch,
            stakes
                .iter()
                .map(|(voter, stake)| EpochStakeRecord {
                    vote_pubkey: pk(*voter),
                    stake: *stake,
                    authorized_voter: pk(*voter),
                })
                .collect(),
        )
        .unwrap()
    }

    #[test]
    fn vote_movement_uses_exact_stake_from_each_epoch() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        catalog
            .publish(epoch_context(0, &[(0, 70), (1, 30)]))
            .unwrap();
        catalog
            .publish(epoch_context(1, &[(0, 20), (1, 180)]))
            .unwrap();
        let mut fc = ForkChoice::new_with_catalog(30, catalog);
        fc.insert(31, 30);
        fc.insert(32, 31);

        fc.add_vote(pk(0), 31);
        assert_eq!(fc.stake_at.get(&31), Some(&70));
        assert_eq!(fc.latest_vote.get(&pk(0)).unwrap().stake, 70);

        fc.add_vote(pk(0), 32);
        assert_eq!(fc.stake_at.get(&31), Some(&0));
        assert_eq!(fc.stake_at.get(&32), Some(&20));
        assert_eq!(fc.latest_vote.get(&pk(0)).unwrap().stake, 20);
        assert_eq!(fc.subtree_stake(31), 20);
    }

    #[test]
    fn confirmation_threshold_uses_candidate_slot_epoch() {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        catalog
            .publish(epoch_context(0, &[(0, 40), (1, 20), (2, 40)]))
            .unwrap();
        catalog
            .publish(epoch_context(1, &[(0, 10), (1, 50), (2, 140)]))
            .unwrap();
        let mut fc = ForkChoice::new_with_catalog(30, catalog);
        fc.insert(31, 30);
        fc.insert(32, 31);

        assert_eq!(fc.threshold_for_slot(31), 52);
        assert_eq!(fc.threshold_for_slot(32), 104);
        fc.add_vote(pk(0), 31);
        fc.add_vote(pk(1), 31);
        assert!(fc.is_confirmed(31));

        fc.add_vote(pk(0), 32);
        fc.add_vote(pk(1), 32);
        assert_eq!(fc.subtree_stake(32), 60);
        assert!(!fc.is_confirmed(32));

        fc.add_vote(pk(2), 32);
        assert_eq!(fc.subtree_stake(32), 200);
        assert!(fc.is_confirmed(32));
    }

    #[test]
    fn unknown_epoch_vote_credits_zero_stake_and_counts() {
        // agave credits zero stake to a vote whose slot's epoch has no stakes
        // (heaviest_subtree_fork_choice.rs:1052, 1073-1077). Harvested votes are
        // raw network data and can name ANY slot — this must drop+count, never
        // panic (a panic here killed the feed thread outside its catch_unwind).
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        catalog
            .publish(epoch_context(0, &[(0, 70), (1, 30)]))
            .unwrap();
        catalog
            .publish(epoch_context(1, &[(0, 70), (1, 30)]))
            .unwrap();
        let mut fc = ForkChoice::new_with_catalog(30, catalog);
        fc.insert(31, 30);

        // A crafted vote tx naming a far-future slot (epoch far beyond catalog).
        fc.add_vote(pk(0), u64::MAX - 1);
        assert_eq!(fc.unknown_epoch_votes(), 1);
        assert_eq!(fc.latest_vote.get(&pk(0)).unwrap().stake, 0);
        assert_eq!(fc.subtree_stake(31), 0);

        // In-catalog votes still weight normally after an unknown-epoch drop.
        fc.insert(32, 31);
        fc.add_vote(pk(1), 32);
        assert_eq!(fc.latest_vote.get(&pk(1)).unwrap().stake, 30);
        assert_eq!(fc.subtree_stake(31), 30);

        // Moving a staked voter INTO the epoch beyond the published window
        // (N+2 before its boundary publication: slot 64 is epoch 2) subtracts
        // its old weight and credits zero at the new slot.
        fc.add_vote(pk(1), 64);
        assert_eq!(fc.unknown_epoch_votes(), 2);
        assert_eq!(fc.latest_vote.get(&pk(1)).unwrap().stake, 0);
        assert_eq!(fc.subtree_stake(31), 0);
        // An unknown-epoch slot can never confirm: its cutoff saturates.
        assert_eq!(fc.threshold_for_slot(64), u64::MAX);
    }

    /// The duplicate-confirmed popularity chain is LIVE evidence, not the
    /// commit latch: a slot whose subtree once crossed 52% stays latch-confirmed
    /// after its voters defect, but the popularity walk follows the current
    /// weights — so repair exclusion keeps tracking the cluster instead of the
    /// possibly-stalled latch (the Phase 3 latch-removal basis).
    #[test]
    fn popularity_chain_is_live_not_latched() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100);
        for i in 0..6u8 {
            fc.add_vote(pk(i), 101); // 60 > 52: 101 latch-confirms
        }
        assert!(fc.is_confirmed(101));
        assert_eq!(fc.duplicate_confirmed_chain_from_root(), vec![100, 101]);

        // 5 of 6 defect to sibling 102 (50 stake): 101's live subtree is 10,
        // 102's is 50 — no child holds >= 52 anymore, so the popularity walk
        // stops at the root while the 101 latch (bm may already have committed
        // it) still reads [100, 101].
        for i in 0..5u8 {
            fc.add_vote(pk(i), 102);
        }
        assert_eq!(fc.subtree_stake(101), 10);
        assert_eq!(fc.duplicate_confirmed_child(100), None);
        assert_eq!(fc.confirmed_chain_from_root(), vec![100, 101]);

        // The 6th defects too: 102 reaches 60 >= 52 — popularity follows the
        // LIVE cluster view onto the sibling the latch can never take.
        fc.add_vote(pk(5), 102);
        assert_eq!(fc.duplicate_confirmed_chain_from_root(), vec![100, 102]);
        assert_eq!(fc.confirmed_chain_from_root(), vec![100, 101]);
    }

    /// Upstream popularity is `>=` the truncated threshold while the commit
    /// latch is strict `>` (repair/repair_weight.rs `>=` vs the latch's
    /// `>`): a subtree at exactly 52/100 is popular but not committed.
    #[test]
    fn popularity_reaches_one_step_before_the_latch() {
        let mut stakes = HashMap::new();
        stakes.insert(pk(0), 52);
        stakes.insert(pk(1), 48);
        let mut fc = ForkChoice::new(100, stakes, 100);
        assert_eq!(fc.duplicate_confirmed_threshold_for_slot(101), 52);
        fc.insert(101, 100);
        fc.add_vote(pk(0), 101); // subtree(101) = 52, exactly the cutoff
        assert_eq!(fc.subtree_stake(101), 52);
        assert_eq!(fc.duplicate_confirmed_child(100), Some(101));
        assert_eq!(fc.confirmed_child(100), None); // 52 is not > 52
        fc.add_vote(pk(1), 101); // 100 > 52
        assert_eq!(fc.confirmed_child(100), Some(101));
        assert_eq!(fc.duplicate_confirmed_chain_from_root(), vec![100, 101]);
    }

    /// A dead minority child with zero subtree weight is never popular, and
    /// the popularity chain steps over skipped slot numbers exactly like the
    /// latch chain (100 → 105 skips 101-104 for exclusion).
    #[test]
    fn popularity_chain_skips_dead_children_and_gaps() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(103, 100); // dead minority stub, never voted
        fc.insert(105, 100); // canonical child, skips 101-104
        fc.insert(106, 105);
        for i in 0..4u8 {
            fc.add_vote(pk(i), 105);
        }
        for i in 4..6u8 {
            fc.add_vote(pk(i), 106);
        }
        // subtree(105) = 60 ≥ 52; the dead 103 (weight 0) is not walked.
        assert_eq!(fc.duplicate_confirmed_chain_from_root(), vec![100, 105]);
        // 106 alone at 20 < 52 ends the chain; the latch agrees here.
        assert_eq!(fc.confirmed_chain_from_root(), vec![100, 105]);
    }
}
