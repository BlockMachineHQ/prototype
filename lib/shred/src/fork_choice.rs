//! Vote-driven fork choice — a minimal, slot-keyed port of agave's
//! `HeaviestSubtreeForkChoice` (`core/src/consensus/heaviest_subtree_fork_choice.rs`)
//! reduced to what a replay-only OBSERVER needs. bm does not vote, so it carries
//! **no Tower** (lockouts / switch proofs / vote-threshold depth) — that layer is
//! self-restraint for a voting node, governing whether *this* validator may
//! switch, not which fork is objectively heaviest. An observer reads
//! `stake_voted_subtree` and the 52% duplicate-confirmation directly.
//!
//! Two accountings live side by side and must NOT be conflated:
//!
//! 1. **Subtree weight** (agave `aggregate_slot`): latest-vote-only per voter
//!    with **subtract-on-change** — a voter moving its vote subtracts its stake
//!    from the old slot and adds it to the new, then both re-aggregate up their
//!    ancestors (`subtree = stake_at + Σ children.subtree`). Heaviest child wins,
//!    **lower-slot tiebreak**. Used to PRIORITIZE which fork repair chases before
//!    confirmation.
//!
//! 2. **Duplicate confirmation** (agave `DUPLICATE_THRESHOLD = 0.52`): a monotone,
//!    distinct-voter stake tally per `(slot, hash)`, byte-for-byte the same shape
//!    as the validated `bm_replay::oracle` (`VoteStakeTracker`). A `(slot, hash)`
//!    confirms once its tallied distinct-voter stake exceeds 52% of total active
//!    stake. Because 52% is a strict majority, at most one hash per slot — and at
//!    most one child per parent — can ever confirm. This is the GATE: replay
//!    commits a child only once it confirms.
//!
//! The structure is pure (slot/stake/hash math); the feed parses votes and feeds
//! `(voter, slot, hash)` triples in, while repair reads the canonical chain out.
//! It lives in `bm-shred` (not `bm-replay`) so both the replay feed (which already
//! depends on `bm-shred`) and the repair thread can share one
//! `Arc<Mutex<ForkChoice>>` without a dependency cycle.

use std::collections::{BTreeSet, HashMap, HashSet};

use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// agave `consensus::SWITCH_FORK_THRESHOLD`.
const SWITCH_FORK_THRESHOLD: f64 = 0.38;
/// agave `replay_stage::DUPLICATE_LIVENESS_THRESHOLD`.
const DUPLICATE_LIVENESS_THRESHOLD: f64 = 0.1;
/// agave `replay_stage::DUPLICATE_THRESHOLD` (= 0.52), defined from the two
/// constants above exactly as agave does (`core/src/replay_stage.rs:115`). A
/// `const_assert!(DUPLICATE_THRESHOLD > 0.5)` in agave guarantees at most one
/// version of a slot — and thus one child of a parent — can ever cross it.
const DUPLICATE_THRESHOLD: f64 = 1.0 - SWITCH_FORK_THRESHOLD - DUPLICATE_LIVENESS_THRESHOLD;

/// Per-`(slot, hash)` distinct-voter stake tally — agave's `VoteStakeTracker`
/// (`core/src/consensus/vote_stake_tracker.rs`): a voter counts once, its
/// delegated stake adds to the running total only on first sight.
#[derive(Default)]
struct HashTally {
    voted: HashSet<Pubkey>,
    stake: u64,
}

/// All candidate hashes attested for one slot, plus the hash that first crossed
/// `DUPLICATE_THRESHOLD` (set once — the cluster's confirmed hash for the slot).
#[derive(Default)]
struct SlotConfirm {
    tallies: HashMap<Hash, HashTally>,
    confirmed: Option<Hash>,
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
    /// Each voter's latest voted slot, for subtract-on-change. Only updated by
    /// staked voters (an unstaked voter cannot move the heaviest subtree).
    latest_vote: HashMap<Pubkey, Slot>,
    /// Stake whose latest vote is exactly this slot (agave `stake_voted_at`).
    stake_at: HashMap<Slot, u64>,
    /// `stake_at[s] + Σ children.subtree` (agave `stake_voted_subtree`), kept
    /// current by `aggregate_up`.
    subtree: HashMap<Slot, u64>,
    /// Duplicate-confirmation tallies, independent of the subtree accounting.
    confirm: HashMap<Slot, SlotConfirm>,
    /// Frozen `vote_pubkey → delegated_stake` for the snapshot epoch — the SAME
    /// map the oracle uses. An absent voter is unstaked (contributes 0).
    stakes: HashMap<Pubkey, u64>,
    /// `(total_active_stake * DUPLICATE_THRESHOLD) as u64`, precomputed once. A
    /// `(slot, hash)` confirms when its tallied stake is strictly greater.
    threshold_stake: u64,
}

impl ForkChoice {
    /// `stakes` maps each vote account to its frozen delegated stake;
    /// `total_stake` is the epoch's total active stake (the confirmation
    /// denominator). With tracking off (both empty/zero) nothing ever confirms,
    /// so the gate would never release — callers must only construct this when
    /// bank-hash/stake data is present.
    pub fn new(root: Slot, stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        let mut children = HashMap::new();
        children.insert(root, BTreeSet::new());
        Self {
            root,
            parents: HashMap::new(),
            children,
            latest_vote: HashMap::new(),
            stake_at: HashMap::new(),
            subtree: HashMap::new(),
            confirm: HashMap::new(),
            stakes,
            threshold_stake: (total_stake as f64 * DUPLICATE_THRESHOLD) as u64,
        }
    }

    pub fn root(&self) -> Slot {
        self.root
    }

    /// Number of slots currently tracked in the tree (for observability).
    pub fn tracked_slots(&self) -> usize {
        self.children.len()
    }

    /// Add a completed block's `(slot → parent)` edge. Idempotent; a conflicting
    /// re-insert is ignored (the feed already halts on a slot reporting two
    /// parents, so the first edge is authoritative here). Votes for `slot` may
    /// have arrived before its block did — they accumulated in `stake_at`/
    /// `confirm` keyed by slot, and this links `slot` into the tree and
    /// propagates its accumulated weight up the now-known parent chain.
    pub fn insert(&mut self, slot: Slot, parent: Slot) {
        if slot <= self.root || self.parents.contains_key(&slot) {
            return;
        }
        self.parents.insert(slot, parent);
        self.children.entry(parent).or_default().insert(slot);
        self.children.entry(slot).or_default();
        self.aggregate_up(slot);
    }

    /// Fold one `(voter, voted_slot, attested_hash)` harvested from a replayed or
    /// peeked block. Updates BOTH the monotone confirmation tally (distinct-voter,
    /// never subtracts) AND the subtree weight (latest-vote-only, subtract on
    /// change). Votes at or below root are ignored.
    pub fn add_vote(&mut self, voter: Pubkey, slot: Slot, hash: Hash) {
        if slot <= self.root {
            return;
        }
        let stake = self.stakes.get(&voter).copied().unwrap_or(0);
        let threshold = self.threshold_stake;

        // 1. Confirmation: distinct-voter stake per (slot, hash), monotone. agave
        // `VoteStakeTracker::add_vote_pubkey`: count once, cross strictly-greater.
        {
            let sc = self.confirm.entry(slot).or_default();
            let already = sc.confirmed.is_some();
            let tally = sc.tallies.entry(hash).or_default();
            if tally.voted.insert(voter) {
                tally.stake = tally.stake.saturating_add(stake);
                if !already && tally.stake > threshold {
                    sc.confirmed = Some(hash);
                }
            }
        }

        // 2. Subtree weight: latest-vote-only with subtract-on-change. Unstaked
        // voters can't move the subtree, so skip them entirely.
        if stake == 0 {
            return;
        }
        if let Some(&prev) = self.latest_vote.get(&voter) {
            if prev >= slot {
                // Older-or-equal vote: leave the latest-vote weight where it is.
                return;
            }
            let entry = self.stake_at.entry(prev).or_default();
            *entry = entry.saturating_sub(stake);
            self.aggregate_up(prev);
        }
        self.latest_vote.insert(voter, slot);
        *self.stake_at.entry(slot).or_default() += stake;
        self.aggregate_up(slot);
    }

    /// The confirmed child of `parent` (the unique child whose block the cluster
    /// has duplicate-confirmed), or `None` if no child has confirmed yet. This is
    /// the replay gate: only a confirmed child may be committed. At most one child
    /// can cross 52%, but if (impossibly) several did we return the heaviest.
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
        kids.iter()
            .copied()
            .max_by(|&a, &b| self.weight_cmp(a, b))
    }

    /// Whether `slot` is duplicate-confirmed. The root is the trusted starting
    /// point and is always confirmed.
    pub fn is_confirmed(&self, slot: Slot) -> bool {
        slot == self.root
            || self
                .confirm
                .get(&slot)
                .is_some_and(|c| c.confirmed.is_some())
    }

    /// The chain of confirmed slots from root upward, following `confirmed_child`.
    /// Returned as `[root, c1, c2, …]` where consecutive entries are parent/child
    /// (so a jump in slot number is a cluster-skipped gap). Its last element is
    /// the highest confirmed slot. Repair uses this to (a) bound forward probing
    /// above the confirmed tip and (b) treat the interior gaps as PROVABLY skipped
    /// — only confirmed edges justify excluding a slot from repair.
    pub fn confirmed_chain_from_root(&self) -> Vec<Slot> {
        let mut chain = vec![self.root];
        let mut cur = self.root;
        while let Some(next) = self.confirmed_child(cur) {
            chain.push(next);
            cur = next;
        }
        chain
    }

    /// The heaviest chain from root, following `heaviest_child`. Used by repair to
    /// prioritize the most-voted fork before it confirms. Strictly monotone in
    /// slot number (parent < child), so it always terminates.
    pub fn heaviest_chain_from_root(&self) -> Vec<Slot> {
        let mut chain = vec![self.root];
        let mut cur = self.root;
        while let Some(next) = self.heaviest_child(cur) {
            chain.push(next);
            cur = next;
        }
        chain
    }

    /// The highest confirmed slot reachable from root (the confirmed frontier).
    pub fn confirmed_tip(&self) -> Slot {
        let mut cur = self.root;
        while let Some(next) = self.confirmed_child(cur) {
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
        self.confirm.retain(|slot, _| keep.contains(slot));
        self.latest_vote.retain(|_, slot| keep.contains(slot));
        self.children.entry(new_root).or_default();
        self.root = new_root;
    }

    /// Recompute `subtree` for `from` and walk up its ancestors, recomputing each
    /// (a child's change shifts every ancestor's subtree). Stops at root or the
    /// first slot not yet linked to a parent — a vote can land before its block,
    /// in which case the weight waits in `stake_at`/`subtree[from]` until `insert`
    /// links it and re-aggregates. O(ancestor depth); bounded because the feed
    /// only ever feeds votes within a small window above the frontier.
    fn aggregate_up(&mut self, from: Slot) {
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
            self.subtree.insert(s, own.saturating_add(kids));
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

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }
    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }
    /// 10 voters, 10 stake each → total 100, threshold = 52. Confirmation needs
    /// > 52 stake, i.e. ≥ 6 distinct voters (60); 5 (50) is below.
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
        fc.add_vote(pk(0), 50, h(1));
        assert!(fc.confirm.is_empty());
        assert!(fc.stake_at.is_empty());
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
            fc.add_vote(pk(i), 101, h(7)); // 50 stake < 52
        }
        assert_eq!(fc.confirmed_child(100), None);
        fc.add_vote(pk(5), 101, h(7)); // 60 stake > 52 → confirmed
        assert_eq!(fc.confirmed_child(100), Some(101));
        assert!(fc.is_confirmed(101));
    }

    #[test]
    fn subtract_on_change_moves_stake() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 101);
        fc.add_vote(pk(0), 101, h(1));
        assert_eq!(fc.stake_at.get(&101).copied(), Some(10));
        // Same voter moves its latest vote forward to 102: 101 loses the stake.
        fc.add_vote(pk(0), 102, h(1));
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
        fc.add_vote(pk(0), 102, h(1));
        fc.add_vote(pk(0), 101, h(1)); // stale: must not move stake back
        assert_eq!(fc.stake_at.get(&102).copied(), Some(10));
        assert_eq!(fc.stake_at.get(&101).copied().unwrap_or(0), 0);
    }

    #[test]
    fn heaviest_child_wins_with_lower_slot_tiebreak() {
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100);
        // Equal weight → lower slot (101) wins.
        fc.add_vote(pk(0), 101, h(1));
        fc.add_vote(pk(1), 102, h(1));
        assert_eq!(fc.heaviest_child(100), Some(101));
        // Tip 102 heavier → it wins.
        fc.add_vote(pk(2), 102, h(1));
        assert_eq!(fc.heaviest_child(100), Some(102));
    }

    #[test]
    fn dead_stub_loses_to_growing_canonical_branch() {
        // root 952; bm received a dead minority child 953 and the canonical 957
        // (which skipped 954-956). Votes confirm 957; 953 gets none.
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(952, stakes, total);
        fc.insert(953, 952); // dead branch
        fc.insert(957, 952); // canonical child, skips 954-956
        for i in 0..6u8 {
            fc.add_vote(pk(i), 957, h(9));
        }
        assert_eq!(fc.confirmed_child(952), Some(957));
        assert_eq!(fc.heaviest_child(952), Some(957));
        // The confirmed chain steps 952 → 957, never touching the dead 953-956.
        assert_eq!(fc.confirmed_chain_from_root(), vec![952, 957]);
        assert_eq!(fc.confirmed_tip(), 957);
    }

    #[test]
    fn at_most_one_child_confirms() {
        // 6 voters on 101, 4 on 102: only 101 can cross 52%.
        let (stakes, total) = stakes_10();
        let mut fc = ForkChoice::new(100, stakes, total);
        fc.insert(101, 100);
        fc.insert(102, 100);
        for i in 0..6u8 {
            fc.add_vote(pk(i), 101, h(1));
        }
        for i in 6..10u8 {
            fc.add_vote(pk(i), 102, h(1));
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
            fc.add_vote(pk(i), 101, h(1));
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
        fc.add_vote(pk(0), 101, h(1));
        fc.set_root(102);
        assert_eq!(fc.root(), 102);
        assert!(!fc.children.contains_key(&100)); // old root gone
        assert!(!fc.children.contains_key(&101)); // abandoned fork gone
        assert!(fc.children.contains_key(&103)); // kept descendant
        assert!(fc.parents.get(&102).is_none()); // new root has no parent
        assert!(!fc.stake_at.contains_key(&101)); // its votes dropped
    }
}
