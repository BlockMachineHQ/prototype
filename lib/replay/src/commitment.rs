//! Cluster optimistic-confirmation tracker — bm's port of agave's exact-hash
//! `confirmed` commitment source (`core/src/cluster_info_vote_listener.rs::
//! track_optimistic_confirmation_vote` + the slot-keyed publication of
//! `core/src/rpc/src/optimistically_confirmed_bank_tracker.rs`).
//!
//! `confirmed` is the highest slot whose exact `(slot, bank hash)` received
//! direct last-vote attestations from strictly more than two-thirds of the
//! epoch stake. The tally is the shared per-`(slot, hash)` distinct-voter
//! `SlotConfirm` with the truncated `VoteStakeTracker` crossing test
//! (`old_stake <= floor(total * 2/3) < new_stake`). Votes for descendants do
//! NOT count toward an ancestor — that is the subtree-weight domain, not this
//! tally.
//!
//! Vote sources match the observer-bank design's input table exactly:
//!
//! - successfully REPLAYED votes (`SlotOutcome::votes`, scanned from executed
//!   transactions), and
//! - VERIFIED gossip votes (`bin/bm::vote_listener`: full sigverify plus
//!   authorized-voter-is-signer).
//!
//! Raw votes peeked from unreplayed descendant blocks are deliberately NOT fed
//! here — under the design they carry no commitment role.
//!
//! ## Publication is slot-keyed, after the bank exists
//!
//! agave's notification carries only the slot, and `notify_or_defer` publishes
//! on bank freeze without re-checking the hash (Phase 4 re-key, 2026-09-04):
//! a crossing becomes externally visible when bm has FROZEN a bank at that
//! slot — the canonical executed bank or a speculative sibling version
//! ([`Self::note_frozen`]). If `(slot, H)` crossed the tally while bm holds a
//! frozen `(slot, H')`, bm publishes the slot anyway and serves H' — exactly
//! as the slot-keyed reference would; the exact-hash discipline lives in the
//! tally, not the freeze gate. Crossings on slots bm never freezes stay
//! pending (fail-closed). Committing a slot remains a catch-up publication
//! path ([`Self::note_committed`]) for crossings that latch after the freeze.
//!
//! The tracker is session-local RAM state (the design's RAM confirmed chain
//! input): it is not checkpointed. A restart re-seeds visibility at the
//! checkpoint slot and re-crosses from live votes.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bm_shred::EpochStakeCatalog;
use bm_shred::vote_tally::SlotConfirm;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// Latched confirmations retained for observability (the confirmed commitment
/// itself is the monotone max; older entries are history).
const CONFIRMED_RETENTION: usize = 8192;

/// How far behind bm's committed frontier a vote's slot may lie and still
/// count. During catch-up the votes attesting slot S execute inside blocks bm
/// replays only AFTER committing S — those votes must still tally and confirm
/// S (Agave's pending notifications publish the same way). Far-stale votes
/// (the long tail behind a fast frontier) are dropped-counted, mirroring the
/// oracle's `RETENTION_SLOTS` discipline.
const VOTE_RETENTION_SLOTS: Slot = 8192;

#[derive(Default, Clone, Copy)]
pub struct CommitmentStats {
    /// `(slot, hash)` crossings latched (each slot at most once).
    pub confirmed_total: u64,
    /// Votes dropped because their slot is at/below the committed frontier
    /// (stale by the time they arrived).
    pub stale_votes: u64,
    /// Votes whose slot's epoch had no stake context (mirrors agave dropping
    /// votes whose epoch stakes are unavailable).
    pub unknown_epoch_votes: u64,
    /// Crossings that latched while the slot was not yet committed — the
    /// pending publication path doing its job (routine at tip; the vote
    /// crossing typically precedes bm's commit of the voted slot).
    pub pending_publications: u64,
}

/// Stake-weighted vote-account root aggregation — the port of agave's
/// `AggregateCommitmentService`/`get_highest_super_majority_root`
/// (`core/src/commitment_service.rs:54-66, 246-319`): every vote account
/// contributes its CURRENT root slot once, weighted by delegated stake;
/// sorting roots descending and accumulating stake, the first root where
/// cumulative stake exceeds `VOTE_THRESHOLD_SIZE` (2/3) is the finalized
/// slot. bm's observer deviation (documented): stakes are snapshotted from
/// each voter's last observed vote epoch rather than the replayed bank's
/// vote-account table, and only gossip-carried roots feed the aggregation
/// (full coverage at tip — every voting validator gossips every vote);
/// the published value is clamped to bm's committed frontier, matching
/// agave's in-BankForks finalized resolution.
#[derive(Default)]
struct RootAggregation {
    /// Latest observed root per vote account (roots are monotone per
    /// account; an older root never overwrites a newer one).
    roots: HashMap<Pubkey, Slot>,
    /// Delegated stake per account, snapshotted at its last observed vote.
    stakes: HashMap<Pubkey, u64>,
    /// Total epoch stake at the last observed vote (the crossing
    /// denominator).
    total_stake: u64,
    /// Highest supermajority root observed so far (unclamped; the public
    /// getter clamps to the committed frontier).
    supermajority_root: Slot,
}

pub struct CommitmentTracker {
    /// Per-slot distinct-voter tallies, held until the >2/3 crossing latches
    /// (then dropped — both latches are monotone, the tally is dead weight).
    tallies: HashMap<Slot, SlotConfirm>,
    /// Latched `(slot → crossing hash)`, ascending. The `confirmed`
    /// commitment is the last key.
    confirmed: BTreeMap<Slot, Hash>,
    /// Crossed but not yet frozen-at-slot; published (removed) when bm
    /// freezes a bank at the slot ([`Self::note_frozen`]) or commits it
    /// ([`Self::note_committed`], the catch-up flush). Kept separately from
    /// `confirmed` so `confirmed_slot()` reports only VISIBLE confirmations,
    /// matching agave's freeze-gated visibility.
    pending: BTreeSet<Slot>,
    /// The highest VISIBLE confirmed slot — the monotone max of every
    /// publication path (freeze-keyed, commit catch-up, and the
    /// already-committed crossing return). This, not the frontier-clamped
    /// map range, is the `confirmed` commitment tip.
    visible_tip: Option<Slot>,
    /// bm's committed frontier — the catch-up publication watermark.
    committed_frontier: Slot,
    /// Vote-account root aggregation backing the finalized commitment.
    roots: RootAggregation,
    stake_catalog: EpochStakeCatalog,
    stats: CommitmentStats,
}

impl CommitmentTracker {
    pub fn new(committed_frontier: Slot, stake_catalog: EpochStakeCatalog) -> Self {
        Self {
            tallies: HashMap::new(),
            confirmed: BTreeMap::new(),
            pending: BTreeSet::new(),
            visible_tip: None,
            committed_frontier,
            roots: RootAggregation {
                // The bootstrap/checkpoint slot is a cluster supermajority
                // root by definition (a finalized snapshot root): seeding
                // the aggregation baseline keeps root application from
                // starving during a fresh leg's gossip warmup (the
                // 2026-09-04 A1 OOM: nothing sealed while catch-up
                // replayed ~100 slots/s and the unsealed RAM layer grew to
                // the whole box before any gossip roots arrived).
                supermajority_root: committed_frontier,
                ..RootAggregation::default()
            },
            stake_catalog,
            stats: CommitmentStats::default(),
        }
    }

    /// Fold one attested `(voter, voted_slot, bank_hash)` vote into the exact
    /// tally. Returns the slot whose >2/3 crossing just latched AND is
    /// VISIBLE NOW (bm already committed it — the catch-up case); a crossing
    /// on an uncommitted slot pends internally until
    /// [`Self::note_committed`] flushes it. Votes for slots far behind the
    /// frontier are dropped-counted; an unknown-epoch slot credits zero stake
    /// (never crosses).
    pub fn observe_vote(&mut self, voter: Pubkey, slot: Slot, hash: Hash) -> Option<Slot> {
        if slot <= self.committed_frontier.saturating_sub(VOTE_RETENTION_SLOTS) {
            self.stats.stale_votes += 1;
            return None;
        }
        let context = match self.stake_catalog.for_slot(slot) {
            Some(context) => context,
            None => {
                self.stats.unknown_epoch_votes += 1;
                return None;
            }
        };
        let stake = context.stakes().get(&voter).copied().unwrap_or(0);
        let total = context.total_stake().get();
        let duplicate_threshold = bm_shred::vote_tally::threshold_stake(total);
        let supermajority_threshold = bm_shred::vote_tally::supermajority_stake(total);
        let tally = self.tallies.entry(slot).or_default();
        let outcome = tally.add(
            voter,
            hash,
            stake,
            duplicate_threshold,
            supermajority_threshold,
        );
        if !outcome.newly_supermajority_confirmed {
            return None;
        }
        let crossing_hash = tally
            .optimistically_confirmed()
            .expect("crossing just latched");
        self.confirmed.insert(slot, crossing_hash);
        self.stats.confirmed_total += 1;
        // The tally is dead once both thresholds latched; 2/3 > 1/2, so the
        // duplicate crossing fired first or in this same vote.
        self.tallies.remove(&slot);
        if slot <= self.committed_frontier {
            // bm already committed the slot (catch-up: the attesting blocks
            // replayed after it) — the crossing is visible immediately.
            self.visible_tip = self.visible_tip.max(Some(slot));
            return Some(slot);
        }
        self.pending.insert(slot);
        self.stats.pending_publications += 1;
        None
    }

    /// Record that bm FROZE a bank at `slot` — the canonical executed bank
    /// or a speculative sibling version — and publish the slot's pending
    /// crossing if one latched (agave `notify_or_defer`'s freeze-gated
    /// publication, Phase 4 re-key: slot-keyed, no hash re-check — bm serves
    /// whatever bank it froze at the slot). Exact-slot: crossings on other
    /// still-unfrozen slots stay pending even below this one.
    pub fn note_frozen(&mut self, slot: Slot) -> Vec<Slot> {
        if self.pending.remove(&slot) {
            self.visible_tip = self.visible_tip.max(Some(slot));
            vec![slot]
        } else {
            Vec::new()
        }
    }

    /// Record that bm committed `slot` and return every newly VISIBLE
    /// confirmation in ascending order: the catch-up flush of pending
    /// crossings at/below the new frontier (a canonical slot normally
    /// published at its freeze in [`Self::note_frozen`]; this path covers
    /// crossings that latched after it), plus the slot itself if it had
    /// crossed.
    pub fn note_committed(&mut self, slot: Slot) -> Vec<Slot> {
        if slot <= self.committed_frontier {
            return Vec::new();
        }
        self.committed_frontier = slot;
        let mut visible = Vec::new();
        while let Some(&first) = self.pending.first() {
            if first > slot {
                break;
            }
            self.pending.remove(&first);
            visible.push(first);
        }
        for &published in &visible {
            self.visible_tip = self.visible_tip.max(Some(published));
        }
        self.prune_confirmed();
        visible
    }

    /// Fold one vote account's observed Tower root (agave
    /// `TowerSync.root` / `VoteStateUpdate.root`) into the root aggregation.
    /// `voted_slot` names the vote that carried the root and resolves the
    /// stake context. Returns the newly advanced (already frontier-clamped)
    /// finalized slot, if it advanced. A `None` root (a pre-Tower vote)
    /// refreshes the account's stake snapshot but contributes no root.
    pub fn observe_root(
        &mut self,
        voter: Pubkey,
        root: Option<Slot>,
        voted_slot: Slot,
    ) -> Option<Slot> {
        let context = self.stake_catalog.for_slot(voted_slot)?;
        self.roots.total_stake = context.total_stake().get();
        self.roots
            .stakes
            .insert(voter, context.stakes().get(&voter).copied().unwrap_or(0));
        let root = root?;
        let prev = self.roots.roots.get(&voter).copied();
        if prev.is_some_and(|p| p >= root) {
            return None;
        }
        self.roots.roots.insert(voter, root);
        let advanced = self.recompute_supermajority_root();
        advanced.filter(|&slot| slot <= self.committed_frontier)
    }

    /// `get_highest_super_majority_root`: roots sorted descending, the first
    /// root whose cumulative stake strictly exceeds 2/3 of total. Returns the
    /// newly advanced unclamped root when it moved.
    fn recompute_supermajority_root(&mut self) -> Option<Slot> {
        let mut rooted_stake: Vec<(Slot, u64)> = self
            .roots
            .roots
            .iter()
            .filter_map(|(voter, root)| self.roots.stakes.get(voter).map(|stake| (*root, *stake)))
            .collect();
        let total = self.roots.total_stake;
        rooted_stake.sort_by(|a, b| a.0.cmp(&b.0).reverse());
        let mut stake_sum = 0u64;
        let mut highest = 0u64;
        for (root, stake) in rooted_stake {
            stake_sum = stake_sum.saturating_add(stake);
            if (stake_sum as f64 / total.max(1) as f64)
                > bm_shred::vote_tally::SUPERMAJORITY_THRESHOLD
            {
                highest = root;
                break;
            }
        }
        if highest > self.roots.supermajority_root {
            self.roots.supermajority_root = highest;
            Some(highest)
        } else {
            None
        }
    }

    /// The visible finalized slot: the supermajority root, clamped to bm's
    /// committed frontier (agave resolves finalized within its bank forks;
    /// bm never serves a slot it has not committed).
    pub fn finalized_slot(&self) -> Slot {
        self.roots.supermajority_root.min(self.committed_frontier)
    }

    /// The highest observed supermajority root, UNCLAMPED — the feed's
    /// root-application input (clamped to bm's committed frontier there,
    /// verified against the confirmed chain, then applied to the durable
    /// delta).
    pub fn supermajority_root(&self) -> Slot {
        self.roots.supermajority_root
    }

    /// The highest VISIBLE confirmed slot — the monotone publication tip
    /// (freeze-keyed, so it may lead bm's committed frontier when a
    /// confirmed slot's bank froze ahead of the latch or only exists as a
    /// speculative sibling), if any.
    pub fn confirmed_slot(&self) -> Option<Slot> {
        self.visible_tip
    }

    /// Iterate the latched crossings ascending — the confirmed-chain sync's
    /// pull source (every crossing ever latched, visible or still pending;
    /// the chain records an entry only once its slot's bank froze).
    pub fn confirmed_entries(&self) -> impl Iterator<Item = (Slot, Hash)> + '_ {
        self.confirmed.iter().map(|(&slot, &hash)| (slot, hash))
    }

    /// The crossing hash latched for `slot`, if it crossed.
    pub fn confirmed_hash(&self, slot: Slot) -> Option<Hash> {
        self.confirmed.get(&slot).copied()
    }

    /// Crossings awaiting their commit (observability).
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn stats(&self) -> &CommitmentStats {
        &self.stats
    }

    fn prune_confirmed(&mut self) {
        while self.confirmed.len() > CONFIRMED_RETENTION {
            let oldest = *self
                .confirmed
                .keys()
                .next()
                .expect("confirmed exceeds retention");
            self.confirmed.remove(&oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_shred::{EpochStakeContext, EpochStakeRecord};
    use solana_epoch_schedule::EpochSchedule;

    fn pk(b: u8) -> Pubkey {
        Pubkey::new_from_array([b; 32])
    }

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }

    /// 10 voters × 10 stake: duplicate cutoff floor(100·0.52) = 52 (crosses at
    /// 6 voters = 60), supermajority cutoff floor(100·⅔) = 66 (crosses at
    /// 7 voters = 70).
    fn catalog_10() -> EpochStakeCatalog {
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        let records = (0..10u8)
            .map(|voter| EpochStakeRecord {
                vote_pubkey: pk(voter),
                stake: 10,
                authorized_voter: pk(voter),
            })
            .collect();
        catalog
            .publish(EpochStakeContext::new(0, records).unwrap())
            .unwrap();
        catalog
    }

    #[test]
    fn crossing_requires_two_thirds_not_half() {
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        // 6 voters = 60 > 52 (duplicate-confirmed) but NOT > 66.
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        assert_eq!(tracker.pending_len(), 0);
        // 7th voter = 70 > 66: the >2/3 crossing latches — but slot 101 is
        // not committed, so it pends rather than publishing.
        assert_eq!(tracker.observe_vote(pk(6), 101, h(7)), None);
        assert_eq!(tracker.pending_len(), 1);
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.confirmed_hash(101), Some(h(7)));
        assert_eq!(tracker.note_committed(101), vec![101]);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn fresh_tracker_seeds_the_bootstrap_root() {
        // The 2026-09-04 A1 OOM: a fresh leg's root aggregation warmed for
        // minutes while catch-up sealed nothing. The bootstrap slot is a
        // cluster root by definition — seeded as the baseline.
        let tracker = CommitmentTracker::new(444000000, catalog_10());
        assert_eq!(tracker.supermajority_root(), 444000000);
        assert_eq!(tracker.finalized_slot(), 444000000);
    }

    #[test]
    fn crossing_before_freeze_pends_until_freeze() {
        // Design acceptance test 5: the >2/3 crossing arrives while no bank
        // is frozen at the slot; the notification stays pending and becomes
        // externally visible only when a frozen bank exists there — even a
        // speculative SIBLING version publishes it (slot-keyed).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.pending_len(), 1);
        // A DIFFERENT version froze at the slot (slot-keyed visibility, no
        // hash re-check).
        assert_eq!(tracker.note_frozen(103), vec![103]);
        assert_eq!(tracker.confirmed_slot(), Some(103));
        assert_eq!(tracker.pending_len(), 0);
        // Idempotent: a second freeze notification publishes nothing.
        assert!(tracker.note_frozen(103).is_empty());
    }

    #[test]
    fn freeze_publication_leads_the_committed_frontier() {
        // Phase 4: the visible confirmed tip may run ahead of bm's
        // committed frontier when a confirmed slot's bank froze first (or
        // only exists as a sibling).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 104, h(4));
        }
        assert_eq!(tracker.note_frozen(104), vec![104]);
        assert_eq!(tracker.confirmed_slot(), Some(104));
        // The commit catch-up path coexists: committing an earlier pending
        // slot does not move the tip backwards.
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
        }
        assert_eq!(tracker.note_committed(102), vec![102]);
        assert_eq!(tracker.confirmed_slot(), Some(104));
    }

    #[test]
    fn unfrozen_lower_slot_stays_pending_across_a_higher_freeze() {
        // Exact-slot publication: freezing slot 104 does not publish a
        // still-unfrozen crossing at 103 (fail-closed; the reference
        // defers each slot's notification to that slot's freeze).
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 103, h(3));
            tracker.observe_vote(pk(i), 104, h(4));
        }
        assert_eq!(tracker.pending_len(), 2);
        assert_eq!(tracker.note_frozen(104), vec![104]);
        assert_eq!(tracker.pending_len(), 1, "slot 103 stays pending");
        assert_eq!(tracker.confirmed_slot(), Some(104));
        // Its own freeze publishes it.
        assert_eq!(tracker.note_frozen(103), vec![103]);
    }

    #[test]
    fn catchup_crossing_after_commit_is_immediately_visible() {
        // During catch-up bm commits slot 101 before the blocks carrying its
        // attesting votes replay; those late votes must still tally, cross,
        // and publish immediately.
        let mut tracker = CommitmentTracker::new(105, catalog_10());
        for i in 0..6u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        // 101 is already committed (frontier 105): the crossing is visible NOW.
        assert_eq!(tracker.observe_vote(pk(6), 101, h(7)), Some(101));
        assert_eq!(tracker.pending_len(), 0);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn truncated_crossing_boundaries() {
        // Total 3: duplicate cutoff floor(1.56) = 1, supermajority
        // floor(2.0) = 2 — crosses strictly-greater, i.e. stake 3.
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(Slot::MAX, Slot::MAX, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    vec![
                        EpochStakeRecord {
                            vote_pubkey: pk(0),
                            stake: 1,
                            authorized_voter: pk(0),
                        },
                        EpochStakeRecord {
                            vote_pubkey: pk(1),
                            stake: 1,
                            authorized_voter: pk(1),
                        },
                        EpochStakeRecord {
                            vote_pubkey: pk(2),
                            stake: 1,
                            authorized_voter: pk(2),
                        },
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        let mut tracker = CommitmentTracker::new(51, catalog);
        // 2 of 3 voters = 2 stake: 2 > 1 (duplicate) but 2 > 2 is FALSE —
        // the truncated test requires strictly more than floor(3·⅔) = 2.
        assert_eq!(tracker.observe_vote(pk(0), 51, h(1)), None);
        assert_eq!(tracker.observe_vote(pk(1), 51, h(1)), None);
        assert_eq!(tracker.confirmed_slot(), None);
        // The 3rd voter: 3 > 2 crosses; 51 is committed → visible.
        assert_eq!(tracker.observe_vote(pk(2), 51, h(1)), Some(51));
    }

    #[test]
    fn crossing_before_commit_pends_until_commit() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // Slot 101 crosses while bm's frontier is still 100 — the crossing
        // pends (observe returns None; publication waits for the commit).
        for i in 0..7u8 {
            assert_eq!(tracker.observe_vote(pk(i), 101, h(7)), None);
        }
        assert_eq!(tracker.pending_len(), 1);
        // Not visible: bm has not committed 101.
        assert_eq!(tracker.confirmed_slot(), None);
        // bm commits 101 — the pending crossing flushes.
        assert_eq!(tracker.note_committed(101), vec![101]);
        assert_eq!(tracker.confirmed_slot(), Some(101));
        assert_eq!(tracker.pending_len(), 0);
    }

    #[test]
    fn committed_slots_publish_immediately_and_in_order() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        // 102 and 103 cross while 101 has not.
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.pending_len(), 2);
        // Committing 103 flushes both pending crossings ascending.
        assert_eq!(tracker.note_committed(103), vec![102, 103]);
        assert_eq!(tracker.confirmed_slot(), Some(103));
    }

    #[test]
    fn split_hashes_never_cross() {
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        // 6 voters attest h(1), 4 attest h(2): max tally 60 < 66.
        for i in 0..6u8 {
            tracker.observe_vote(pk(i), 101, h(1));
        }
        for i in 6..10u8 {
            tracker.observe_vote(pk(i), 101, h(2));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert_eq!(tracker.stats().confirmed_total, 0);
    }

    #[test]
    fn gossip_and_replayed_votes_dedup_by_voter() {
        // The same voter's vote arriving over gossip AND inside a replayed
        // block counts once — `SlotConfirm` keys distinct voters.
        let mut tracker = CommitmentTracker::new(101, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 101, h(7));
            tracker.observe_vote(pk(i), 101, h(7));
        }
        assert_eq!(tracker.stats().confirmed_total, 1);
        assert_eq!(tracker.confirmed_slot(), Some(101));
    }

    #[test]
    fn stale_and_unknown_epoch_votes_do_not_count() {
        let mut tracker = CommitmentTracker::new(10_000, catalog_10());
        // Far behind the frontier (beyond VOTE_RETENTION_SLOTS): stale.
        for i in 0..10u8 {
            tracker.observe_vote(pk(i), 100, h(1));
        }
        assert_eq!(tracker.stats().stale_votes, 10);
        assert_eq!(tracker.confirmed_slot(), None);
        // An epoch with no published stake context: dropped, never crosses.
        let catalog = EpochStakeCatalog::new(EpochSchedule::custom(64, 64, false));
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    (0..10u8)
                        .map(|v| EpochStakeRecord {
                            vote_pubkey: pk(v),
                            stake: 10,
                            authorized_voter: pk(v),
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        let mut bounded = CommitmentTracker::new(0, catalog);
        for i in 0..10u8 {
            bounded.observe_vote(pk(i), 1000, h(1)); // epoch 15: unpublished
        }
        assert_eq!(bounded.stats().unknown_epoch_votes, 10);
        assert_eq!(bounded.confirmed_slot(), None);
        assert!(bounded.tallies.is_empty());
    }

    #[test]
    fn descendant_votes_do_not_confirm_ancestor() {
        // Exact-hash semantics: votes naming 102/103 do NOT raise 101's tally.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        for i in 0..7u8 {
            tracker.observe_vote(pk(i), 102, h(2));
            tracker.observe_vote(pk(i), 103, h(3));
        }
        assert_eq!(tracker.confirmed_slot(), None);
        assert!(!tracker.confirmed.contains_key(&101));
    }

    #[test]
    fn supermajority_root_crosses_at_two_thirds() {
        // 10 voters × 10 stake (total 100): the descending-root accumulation
        // crosses 2/3 at the 7th account (70 > 66.67). The tracker seeds its
        // baseline at the bootstrap root, so the frontier first advances to
        // 200 (commit) before the observed roots (120-150) can move it.
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_committed(200);
        assert_eq!(tracker.supermajority_root(), 100);
        // 6 accounts rooted at 150: 60 stake, below 2/3 — the baseline
        // (the seeded bootstrap root) holds.
        for i in 0..6u8 {
            let advanced = tracker.observe_root(pk(i), Some(150), 190);
            assert_eq!(advanced, None);
        }
        assert_eq!(tracker.finalized_slot(), 100);
        // The 7th account roots at 120: sorted descending, 150×6 + 120×1 = 70
        // stake — the crossing root is 120 (the one that tipped the sum).
        assert_eq!(tracker.observe_root(pk(6), Some(120), 190), Some(120));
        assert_eq!(tracker.finalized_slot(), 120);
        // An 8th account rooting at 130 does not LOWER the finalized tip; the
        // aggregation keeps the highest crossed root (150×6 + 130 + 120 = 85
        // crosses at 130 now — it advances, monotone).
        assert_eq!(tracker.observe_root(pk(7), Some(130), 190), Some(130));
        assert_eq!(tracker.finalized_slot(), 130);
    }

    #[test]
    fn root_moving_backwards_is_ignored() {
        let mut tracker = CommitmentTracker::new(100, catalog_10());
        tracker.note_committed(200);
        for i in 0..7u8 {
            tracker.observe_root(pk(i), Some(150), 190);
        }
        assert_eq!(tracker.finalized_slot(), 150);
        // A stale replayed vote carries an older root: ignored.
        assert_eq!(tracker.observe_root(pk(0), Some(90), 190), None);
        assert_eq!(tracker.finalized_slot(), 150);
    }

    #[test]
    fn finalized_is_clamped_to_the_committed_frontier() {
        // Gossip roots for slots bm has not committed yet (catch-up or a
        // replay stall) may not surface as finalized beyond bm's frontier.
        // (Seeded baseline 0 would clamp to the frontier anyway; keep the
        // seed at 0-equivalent by constructing at 0.)
        let mut tracker = CommitmentTracker::new(0, catalog_10());
        tracker.note_committed(100);
        for i in 0..7u8 {
            // The unclamped root crossing is not published while it sits
            // above bm's frontier, regardless of which vote tipped it.
            assert_eq!(tracker.observe_root(pk(i), Some(150), 190), None);
        }
        assert_eq!(tracker.finalized_slot(), 100);
        // bm commits through 150: the aggregation's root becomes visible.
        tracker.note_committed(150);
        assert_eq!(tracker.finalized_slot(), 150);
    }

    #[test]
    fn none_root_refreshes_stake_but_contributes_no_root() {
        let mut tracker = CommitmentTracker::new(200, catalog_10());
        // A pre-Tower Vote instruction: no root, but the account's stake
        // snapshot still updates (it will root later).
        assert_eq!(tracker.observe_root(pk(0), None, 190), None);
        assert!(tracker.roots.roots.is_empty());
        assert_eq!(tracker.observe_root(pk(0), Some(150), 190), None);
        assert_eq!(tracker.roots.roots.get(&pk(0)), Some(&150));
    }
}
