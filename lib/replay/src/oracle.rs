//! Vote oracle — a FREE, self-contained, STAKE-WEIGHTED verification source for
//! bm's computed bank hashes.
//!
//! Every vote transaction carries the bank hash of the slot it votes on
//! (`vote/src/vote_transaction.rs::hash()` in agave — the "signature of the
//! bank's state at the last slot"). bm already ingests and replays the blocks
//! that contain these votes, so the cluster's own truth for "slot N hashed to
//! H" is sitting in the transaction stream — no external RPC required.
//!
//! A SINGLE vote is not proof: a validator can vote on a minority or duplicate
//! fork, so the first vote bm replays for a slot may carry an off-canonical
//! hash. agave only treats `(slot, hash)` as cluster truth once vote accounts
//! holding more than `DUPLICATE_THRESHOLD` (52%) of epoch stake have attested
//! it — `cluster_info_vote_listener::track_optimistic_confirmation_vote`
//! accumulates per-`(slot, hash)` distinct-voter stake in a `VoteStakeTracker`
//! and checks `THRESHOLDS_TO_CHECK` (which includes `DUPLICATE_THRESHOLD`;
//! `core/src/cluster_info_vote_listener.rs`). The oracle mirrors that exactly:
//! it tallies distinct-voter stake per `(slot, hash)` and only reconciles a slot
//! once one of its candidate hashes crosses the 52% threshold. Because 52% is a
//! strict majority, at most one hash per slot can ever cross — the first to do
//! so IS the duplicate-confirmed cluster hash. Below-threshold votes (minority
//! forks, off-canonical duplicates) never trigger a reconcile.
//!
//! The oracle accumulates two sides — `cluster` (slot → per-hash stake tallies,
//! plus the confirmed hash once one crosses) and `computed` (slot → hash bm
//! computed in `ReplayDriver::finalize_slot`) — and reconciles them as both fill
//! in. Votes for a slot arrive in LATER blocks (validators vote with latency),
//! so a slot is reconciled when its duplicate-confirming vote is finally
//! replayed, typically after bm computed the hash.

use std::collections::{HashMap, HashSet};

use solana_clock::Slot;
use solana_hash::Hash;
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_transaction::SVMTransaction;
use solana_transaction::{Transaction, versioned::VersionedTransaction};
use solana_vote::vote_parser;

/// agave `replay_stage::SWITCH_FORK_THRESHOLD` (`core/src/consensus.rs`).
const SWITCH_FORK_THRESHOLD: f64 = 0.38;
/// agave `replay_stage::DUPLICATE_LIVENESS_THRESHOLD` (`core/src/replay_stage.rs`).
const DUPLICATE_LIVENESS_THRESHOLD: f64 = 0.1;
/// agave `replay_stage::DUPLICATE_THRESHOLD` — the stake fraction at which a
/// `(slot, hash)` is duplicate-confirmed (= 0.52). Defined byte-for-byte as
/// agave does, from the two constants above (`core/src/replay_stage.rs:115`).
const DUPLICATE_THRESHOLD: f64 = 1.0 - SWITCH_FORK_THRESHOLD - DUPLICATE_LIVENESS_THRESHOLD;

/// The `(vote_account, last_voted_slot, attested_bank_hash)` a vote transaction
/// carries, or `None` for a non-vote transaction (or a vote-program accounting
/// instruction like Authorize/Withdraw, which carries no bank hash). The
/// `vote_account` is the dedup + stake-weight key — agave keys duplicate
/// confirmation on the vote account and weights it by that account's delegated
/// stake (`cluster_info_vote_listener::sum_stake` →
/// `vote_accounts().get_delegated_stake(vote_pubkey)`). The switch-proof hash on
/// `*Switch` variants is NOT the bank hash and is correctly ignored by
/// `last_voted_slot_hash`.
pub fn vote_bank_hash(tx: &impl SVMTransaction) -> Option<(Pubkey, Slot, Hash)> {
    let (vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_sanitized_vote_transaction(tx)?;
    let (slot, hash) = vote.last_voted_slot_hash()?;
    Some((vote_account, slot, hash))
}

/// Same `(vote_account, last_voted_slot, attested_bank_hash)` triple as
/// [`vote_bank_hash`], but extracted from a RAW `VersionedTransaction` read out of
/// a block buffered AHEAD of the replay frontier — WITHOUT sanitizing or
/// resolving address-lookup tables. This is what lets fork choice harvest the
/// confirming votes for a slot before bm has replayed (and thus prepared the
/// per-slot ALT state for) that region.
///
/// It is safe to skip ALT resolution because a vote transaction always carries
/// the vote program and the vote account in its STATIC account keys — votes never
/// route the vote account through a lookup table. We pre-filter on the static
/// program id, then hand the legacy form to agave's own `parse_vote_transaction`.
/// v0 vote transactions do not occur in practice (validators send legacy votes),
/// so we skip them rather than fabricate an ALT context; a missed v0 vote can
/// only *delay* a confirmation, never corrupt one.
pub fn vote_bank_hash_versioned(tx: &VersionedTransaction) -> Option<(Pubkey, Slot, Hash)> {
    let message = &tx.message;
    // Cheap static-key pre-filter: is the first instruction to the vote program?
    let instruction = message.instructions().first()?;
    let program_id = message
        .static_account_keys()
        .get(usize::from(instruction.program_id_index))?;
    if !solana_sdk_ids::vote::check_id(program_id) {
        return None;
    }
    let VersionedMessage::Legacy(legacy_message) = message else {
        return None;
    };
    let legacy = Transaction {
        signatures: tx.signatures.clone(),
        message: legacy_message.clone(),
    };
    let (vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_vote_transaction(&legacy)?;
    let (slot, hash) = vote.last_voted_slot_hash()?;
    Some((vote_account, slot, hash))
}

#[derive(Default)]
pub struct OracleStats {
    pub matched: u64,
    pub mismatched: u64,
    /// Cluster duplicate-confirmed a hash but bm never reconciled that slot
    /// (never computed it, or pruned it before the confirming vote arrived).
    pub cluster_only: u64,
    /// A slot accrued votes for more than one distinct hash (minority-fork or
    /// duplicate votes observed). Expected, not an error — diagnostic only.
    pub cluster_disagreements: u64,
}

/// Per-`(slot, hash)` distinct-voter stake tally — agave's `VoteStakeTracker`
/// (`core/src/consensus/vote_stake_tracker.rs`): a voter counts once, and its
/// delegated stake adds to the running total only on first sight.
#[derive(Default)]
struct HashTally {
    voted: HashSet<Pubkey>,
    stake: u64,
}

/// All candidate hashes attested for one slot, plus the hash that first crossed
/// `DUPLICATE_THRESHOLD` (set once — the cluster's confirmed hash for the slot).
#[derive(Default)]
struct SlotVotes {
    tallies: HashMap<Hash, HashTally>,
    confirmed: Option<Hash>,
}

pub struct Oracle {
    cluster: HashMap<Slot, SlotVotes>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    /// Lowest slot we are still willing to reconcile. Pruning below the replay
    /// root drops the long tail of votes for slots bm has already moved past.
    floor: Slot,
    /// Frozen per-vote-account delegated stake (vote pubkey → stake) for the
    /// snapshot epoch. A voter absent here is unstaked and contributes zero,
    /// exactly as agave's `get_delegated_stake` returns 0 for it.
    stakes: HashMap<Pubkey, u64>,
    /// `(total_active_stake as f64 * DUPLICATE_THRESHOLD) as u64`, precomputed
    /// once. A hash is confirmed when its tallied stake exceeds this — agave's
    /// `VoteStakeTracker::add_vote_pubkey` uses the identical `threshold_stake`
    /// and strict-greater test.
    threshold_stake: u64,
}

/// Outcome of reconciling a single slot, returned so the caller can log the
/// interesting transitions (first match, first divergence) without the oracle
/// owning a logger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconcile {
    Match(Slot),
    Mismatch {
        slot: Slot,
        computed: Hash,
        cluster: Hash,
    },
}

impl Oracle {
    /// `stakes` maps each vote account to its frozen delegated stake;
    /// `total_stake` is the epoch's total active stake (the duplicate-
    /// confirmation denominator). When bank-hash tracking is off both are
    /// empty/zero → the threshold can never be crossed and the oracle stays
    /// inert (there are no computed hashes to reconcile anyway).
    pub fn new(floor: Slot, stakes: HashMap<Pubkey, u64>, total_stake: u64) -> Self {
        Self {
            cluster: HashMap::new(),
            computed: HashMap::new(),
            reconciled: HashSet::new(),
            stats: OracleStats::default(),
            floor,
            stakes,
            threshold_stake: (total_stake as f64 * DUPLICATE_THRESHOLD) as u64,
        }
    }

    /// Record bm's computed bank hash for `slot`; reconcile if the cluster has
    /// already duplicate-confirmed a hash for it.
    pub fn observe_computed(&mut self, slot: Slot, hash: Hash) -> Option<Reconcile> {
        if slot < self.floor {
            return None;
        }
        self.computed.insert(slot, hash);
        self.try_reconcile(slot)
    }

    /// Record one `(vote_account, voted_slot, bank_hash)` harvested from a
    /// replayed vote tx, accumulating the voter's stake into the `(slot, hash)`
    /// tally. Reconciles only when this vote pushes a hash past the 52% stake
    /// threshold AND bm has already computed that slot. A single block votes for
    /// a range of recent slots, so the feed calls this once per vote it harvests.
    pub fn observe_cluster_vote(
        &mut self,
        voter: Pubkey,
        slot: Slot,
        hash: Hash,
    ) -> Option<Reconcile> {
        if slot < self.floor || self.reconciled.contains(&slot) {
            return None;
        }
        let stake = self.stakes.get(&voter).copied().unwrap_or(0);
        let threshold = self.threshold_stake;

        let votes = self.cluster.entry(slot).or_default();
        let already_confirmed = votes.confirmed.is_some();
        let new_candidate_hash = !votes.tallies.is_empty() && !votes.tallies.contains_key(&hash);
        let tally = votes.tallies.entry(hash).or_default();
        let counted = tally.voted.insert(voter);
        if counted {
            tally.stake = tally.stake.saturating_add(stake);
        }
        // agave: `old_stake <= threshold_stake && threshold_stake < new_stake`
        // — newly crossing, strictly greater. > 52% is a strict majority, so the
        // first hash to cross is uniquely the cluster's confirmed hash.
        let crossed = !already_confirmed && counted && tally.stake > threshold;
        if crossed {
            votes.confirmed = Some(hash);
        }

        if new_candidate_hash {
            self.stats.cluster_disagreements += 1;
        }
        if crossed {
            self.try_reconcile(slot)
        } else {
            None
        }
    }

    fn try_reconcile(&mut self, slot: Slot) -> Option<Reconcile> {
        if self.reconciled.contains(&slot) {
            return None;
        }
        let computed = *self.computed.get(&slot)?;
        let cluster = self.cluster.get(&slot).and_then(|v| v.confirmed)?;
        self.reconciled.insert(slot);
        if computed == cluster {
            self.stats.matched += 1;
            Some(Reconcile::Match(slot))
        } else {
            self.stats.mismatched += 1;
            Some(Reconcile::Mismatch {
                slot,
                computed,
                cluster,
            })
        }
    }

    /// Drop bookkeeping for slots below `root` (already replayed and pruned).
    /// Any slot the cluster duplicate-confirmed but bm never reconciled is
    /// counted as `cluster_only` — bm never produced (or already discarded) it.
    pub fn prune_below(&mut self, root: Slot) {
        if root <= self.floor {
            return;
        }
        for (slot, votes) in self.cluster.iter() {
            if *slot < root && votes.confirmed.is_some() && !self.reconciled.contains(slot) {
                self.stats.cluster_only += 1;
            }
        }
        self.cluster.retain(|slot, _| *slot >= root);
        self.computed.retain(|slot, _| *slot >= root);
        self.reconciled.retain(|slot| *slot >= root);
        self.floor = root;
    }

    pub fn stats(&self) -> &OracleStats {
        &self.stats
    }

    /// Slots awaiting their counterpart: computed-but-not-yet-confirmed plus
    /// confirmed-but-not-yet-computed (a slot with both present is reconciled
    /// immediately, so the two sets are disjoint), for the periodic summary.
    pub fn pending(&self) -> usize {
        let computed_pending = self
            .computed
            .keys()
            .filter(|slot| !self.reconciled.contains(slot))
            .count();
        let cluster_pending = self
            .cluster
            .iter()
            .filter(|(slot, votes)| votes.confirmed.is_some() && !self.reconciled.contains(slot))
            .count();
        computed_pending + cluster_pending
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

    /// 10 voters, 10 stake each → total 100, threshold_stake = 52. Confirmation
    /// needs tallied stake > 52, i.e. ≥ 6 distinct voters (60); 5 voters (50) is
    /// below.
    fn stakes_10() -> (HashMap<Pubkey, u64>, u64) {
        let mut m = HashMap::new();
        for i in 0..10u8 {
            m.insert(pk(i), 10);
        }
        (m, 100)
    }

    #[test]
    fn reconciles_match_only_once_threshold_crossed() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(100, stakes, total);
        // bm computes slot 101 first; votes arrive later.
        assert_eq!(oracle.observe_computed(101, h(7)), None);
        // 5 voters = 50 stake (< 52): not yet confirmed, no reconcile.
        for i in 0..5u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 101, h(7)), None);
        }
        // 6th voter = 60 stake (> 52): crosses → reconciles MATCH.
        assert_eq!(
            oracle.observe_cluster_vote(pk(5), 101, h(7)),
            Some(Reconcile::Match(101))
        );
        assert_eq!(oracle.stats().matched, 1);
        // Reconciled once only; later votes are inert.
        assert_eq!(oracle.observe_cluster_vote(pk(6), 101, h(7)), None);
    }

    #[test]
    fn duplicate_voter_is_not_double_counted() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(1));
        // The same 5 voters hammered repeatedly stays at 50 stake (< 52).
        for _ in 0..3 {
            for i in 0..5u8 {
                assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(1)), None);
            }
        }
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
    }

    #[test]
    fn reconciles_mismatch_when_majority_attests_other_hash() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(2)); // bm computed h(2)
        let mut last = None;
        for i in 0..6u8 {
            last = oracle.observe_cluster_vote(pk(i), 5, h(1)); // cluster attests h(1)
        }
        assert_eq!(
            last,
            Some(Reconcile::Mismatch {
                slot: 5,
                computed: h(2),
                cluster: h(1),
            })
        );
        assert_eq!(oracle.stats().mismatched, 1);
    }

    #[test]
    fn split_minority_votes_never_confirm() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(5, h(2));
        // 4 voters attest h(1) (40), 5 voters attest h(9) (50): neither > 52.
        for i in 0..4u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(1)), None);
        }
        for i in 4..9u8 {
            assert_eq!(oracle.observe_cluster_vote(pk(i), 5, h(9)), None);
        }
        assert_eq!(oracle.stats().matched, 0);
        assert_eq!(oracle.stats().mismatched, 0);
        assert!(oracle.stats().cluster_disagreements >= 1);
    }

    #[test]
    fn prune_counts_confirmed_but_unreconciled_as_cluster_only() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        // Slot 3 duplicate-confirms (6 voters) but bm never computes it.
        for i in 0..6u8 {
            oracle.observe_cluster_vote(pk(i), 3, h(1));
        }
        // Slot 9 reconciles as a match.
        for i in 0..6u8 {
            oracle.observe_cluster_vote(pk(i), 9, h(2));
        }
        oracle.observe_computed(9, h(2));
        oracle.prune_below(5);
        assert_eq!(oracle.stats().cluster_only, 1); // slot 3 dropped unmatched
        assert_eq!(oracle.stats().matched, 1);
        assert!(oracle.cluster.contains_key(&9));
        assert!(!oracle.cluster.contains_key(&3));
    }

    #[test]
    fn below_floor_is_ignored() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(100, stakes, total);
        assert_eq!(oracle.observe_computed(50, h(1)), None);
        assert!(oracle.computed.is_empty());
        assert_eq!(oracle.observe_cluster_vote(pk(0), 50, h(1)), None);
        assert!(oracle.cluster.is_empty());
    }
}
