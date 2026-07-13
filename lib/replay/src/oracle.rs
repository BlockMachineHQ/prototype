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

use bm_shred::vote_tally::{SlotConfirm, threshold_stake};
use serde::{Deserialize, Serialize};
use solana_clock::Slot;
use solana_hash::Hash;
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_transaction::SVMTransaction;
use solana_transaction::{Transaction, versioned::VersionedTransaction};
use solana_vote::vote_parser;

/// Named schema-v8 store checkpoint section carrying pending oracle state.
pub const CHECKPOINT_SECTION: &str = "bankhash_oracle_v1";
const CHECKPOINT_VERSION: u32 = 1;
/// Late votes remain eligible for exact reconciliation across this many
/// executed slots. On overflow the computed hash is dropped EXPLICITLY and
/// counted — never silently as the old replay-root prune did (audit P0-1).
const RETENTION_SLOTS: Slot = 8192;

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

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct OracleStats {
    /// Distinct computed hashes accepted (one per executed slot while bank-hash
    /// tracking is active).
    pub computed: u64,
    pub matched: u64,
    pub mismatched: u64,
    /// Computed hashes that reached the explicit retention bound without an
    /// exact cluster reconciliation. This is the P0-1 coverage denominator gap.
    pub computed_unreconciled: u64,
    /// Cluster duplicate-confirmed a hash but bm never reconciled that slot
    /// (never computed it, or pruned it before the confirming vote arrived).
    pub cluster_only: u64,
    /// A slot accrued votes for more than one distinct hash (minority-fork or
    /// duplicate votes observed). Expected, not an error — diagnostic only.
    pub cluster_disagreements: u64,
}

pub struct Oracle {
    /// Per-slot distinct-voter stake tally (the shared `VoteStakeTracker`).
    cluster: HashMap<Slot, SlotConfirm>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    /// Lowest slot we are still willing to reconcile. Pruning below the replay
    /// root drops the long tail of votes for slots bm has already moved past.
    floor: Slot,
    /// Highest slot whose exact computed hash matched the cluster-attested hash.
    /// This may advance over slots lacking exact votes; those remain visible in
    /// `computed_unreconciled` if they age out.
    reconciled_frontier: Slot,
    /// Frozen per-vote-account delegated stake (vote pubkey → stake) for the
    /// snapshot epoch. A voter absent here is unstaked and contributes zero,
    /// exactly as agave's `get_delegated_stake` returns 0 for it.
    stakes: HashMap<Pubkey, u64>,
    /// Binds restored pending tallies to the manifest stake context that created
    /// them. The state envelope binds to the store; this additionally refuses an
    /// inconsistent/replaced manifest on resume.
    stake_fingerprint: [u8; 32],
    /// `(total_active_stake as f64 * DUPLICATE_THRESHOLD) as u64`, precomputed
    /// once. A hash is confirmed when its tallied stake exceeds this — agave's
    /// `VoteStakeTracker::add_vote_pubkey` uses the identical `threshold_stake`
    /// and strict-greater test.
    threshold_stake: u64,
}

#[derive(Serialize, Deserialize)]
struct OracleCheckpoint {
    version: u32,
    cluster: HashMap<Slot, SlotConfirm>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    floor: Slot,
    reconciled_frontier: Slot,
    stake_fingerprint: [u8; 32],
}

fn stake_fingerprint(stakes: &HashMap<Pubkey, u64>, total_stake: u64) -> [u8; 32] {
    let mut entries: Vec<_> = stakes.iter().collect();
    entries.sort_unstable_by_key(|(pubkey, _)| **pubkey);
    let mut hasher = blake3::Hasher::new();
    hasher.update(&total_stake.to_le_bytes());
    hasher.update(&(entries.len() as u64).to_le_bytes());
    for (pubkey, stake) in entries {
        hasher.update(pubkey.as_ref());
        hasher.update(&stake.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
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
        let stake_fingerprint = stake_fingerprint(&stakes, total_stake);
        Self {
            cluster: HashMap::new(),
            computed: HashMap::new(),
            reconciled: HashSet::new(),
            stats: OracleStats::default(),
            floor,
            // The snapshot/resume seed is the trusted starting point for this
            // run; exact oracle reconciliation applies to slots after it.
            reconciled_frontier: floor,
            stakes,
            stake_fingerprint,
            threshold_stake: threshold_stake(total_stake),
        }
    }

    /// Restore pending exact-reconciliation state from the same account-store
    /// generation as `current_slot`. Stake weights are reconstructed from the
    /// manifest (not serialized) and must match this checkpoint's epoch.
    pub fn restore(
        blob: &[u8],
        current_slot: Slot,
        stakes: HashMap<Pubkey, u64>,
        total_stake: u64,
    ) -> Result<Self, String> {
        let saved: OracleCheckpoint =
            bincode::deserialize(blob).map_err(|e| format!("decode oracle checkpoint: {e}"))?;
        if saved.version != CHECKPOINT_VERSION {
            return Err(format!(
                "oracle checkpoint version {} != {}",
                saved.version, CHECKPOINT_VERSION
            ));
        }
        let stake_fingerprint = stake_fingerprint(&stakes, total_stake);
        if saved.stake_fingerprint != stake_fingerprint {
            return Err("oracle checkpoint stake context does not match manifest".into());
        }
        if saved.floor > current_slot
            || saved.computed.keys().any(|slot| *slot > current_slot)
            || saved.cluster.keys().any(|slot| *slot > current_slot)
            || saved.reconciled_frontier > current_slot
        {
            return Err(format!(
                "oracle checkpoint contains state beyond store slot {current_slot}"
            ));
        }
        Ok(Self {
            cluster: saved.cluster,
            computed: saved.computed,
            reconciled: saved.reconciled,
            stats: saved.stats,
            floor: saved.floor,
            reconciled_frontier: saved.reconciled_frontier,
            stakes,
            stake_fingerprint,
            threshold_stake: threshold_stake(total_stake),
        })
    }

    pub fn checkpoint_blob(&self) -> Vec<u8> {
        bincode::serialize(&OracleCheckpoint {
            version: CHECKPOINT_VERSION,
            cluster: self.cluster.clone(),
            computed: self.computed.clone(),
            reconciled: self.reconciled.clone(),
            stats: self.stats.clone(),
            floor: self.floor,
            reconciled_frontier: self.reconciled_frontier,
            stake_fingerprint: self.stake_fingerprint,
        })
        .expect("serialize oracle checkpoint")
    }

    /// Record bm's computed bank hash for `slot`; reconcile if the cluster has
    /// already duplicate-confirmed a hash for it.
    pub fn observe_computed(&mut self, slot: Slot, hash: Hash) -> Option<Reconcile> {
        if slot < self.floor {
            return None;
        }
        if self.computed.insert(slot, hash).is_none() {
            self.stats.computed += 1;
        }
        let reconciled = self.try_reconcile(slot);
        self.advance_retention(slot);
        reconciled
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

        // Fold the vote into the shared per-slot tally. `newly_confirmed` is
        // agave's strict-greater crossing (> 52% is a strict majority, so the
        // first hash to cross is uniquely the cluster's confirmed hash);
        // `new_candidate_hash` flags a slot accruing votes for >1 distinct hash.
        let outcome = self
            .cluster
            .entry(slot)
            .or_default()
            .add(voter, hash, stake, threshold);

        if outcome.new_candidate_hash {
            self.stats.cluster_disagreements += 1;
        }
        if outcome.newly_confirmed {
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
        let cluster = self.cluster.get(&slot).and_then(|v| v.confirmed())?;
        self.reconciled.insert(slot);
        self.computed.remove(&slot);
        self.cluster.remove(&slot);
        if computed == cluster {
            self.stats.matched += 1;
            self.reconciled_frontier = self.reconciled_frontier.max(slot);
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

    fn advance_retention(&mut self, executed: Slot) {
        let new_floor = executed
            .saturating_sub(RETENTION_SLOTS.saturating_sub(1))
            .max(self.floor);
        if new_floor <= self.floor {
            return;
        }
        self.stats.computed_unreconciled += self
            .computed
            .keys()
            .filter(|slot| **slot < new_floor)
            .count() as u64;
        for (slot, votes) in self.cluster.iter() {
            if *slot < new_floor && votes.confirmed().is_some() && !self.reconciled.contains(slot) {
                self.stats.cluster_only += 1;
            }
        }
        self.cluster.retain(|slot, _| *slot >= new_floor);
        self.computed.retain(|slot, _| *slot >= new_floor);
        self.reconciled.retain(|slot| *slot >= new_floor);
        self.floor = new_floor;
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
            .filter(|(slot, votes)| votes.confirmed().is_some() && !self.reconciled.contains(slot))
            .count();
        computed_pending + cluster_pending
    }

    pub fn oldest_unreconciled(&self) -> Option<Slot> {
        self.computed.keys().copied().min()
    }

    pub fn reconciled_frontier(&self) -> Slot {
        self.reconciled_frontier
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
    fn retention_counts_confirmed_but_unreconciled_as_cluster_only() {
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
        // Executing far enough ahead moves the explicit retention floor to 4,
        // dropping slot 3 but retaining slot 9.
        oracle.observe_computed(RETENTION_SLOTS + 3, h(3));
        assert_eq!(oracle.stats().cluster_only, 1); // slot 3 dropped unmatched
        assert_eq!(oracle.stats().matched, 1);
        assert!(oracle.reconciled.contains(&9));
        assert!(!oracle.cluster.contains_key(&3));
    }

    #[test]
    fn computed_hash_ages_out_explicitly_never_silently() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes, total);
        oracle.observe_computed(1, h(1));
        oracle.observe_computed(RETENTION_SLOTS + 1, h(2));
        assert_eq!(oracle.stats().computed_unreconciled, 1);
        assert!(!oracle.computed.contains_key(&1));
        assert_eq!(oracle.oldest_unreconciled(), Some(RETENTION_SLOTS + 1));
    }

    #[test]
    fn pending_state_survives_checkpoint_round_trip() {
        let (stakes, total) = stakes_10();
        let mut oracle = Oracle::new(0, stakes.clone(), total);
        oracle.observe_computed(5, h(7));
        for i in 0..5u8 {
            oracle.observe_cluster_vote(pk(i), 5, h(7));
        }
        let blob = oracle.checkpoint_blob();
        let mut restored = Oracle::restore(&blob, 5, stakes, total).unwrap();
        assert_eq!(restored.stats().computed, 1);
        assert_eq!(restored.oldest_unreconciled(), Some(5));
        assert_eq!(
            restored.observe_cluster_vote(pk(5), 5, h(7)),
            Some(Reconcile::Match(5))
        );
    }

    #[test]
    fn checkpoint_refuses_a_different_manifest_stake_context() {
        let (stakes, total) = stakes_10();
        let oracle = Oracle::new(0, stakes.clone(), total);
        let blob = oracle.checkpoint_blob();
        let mut changed = stakes;
        changed.insert(pk(0), 11);
        let error = match Oracle::restore(&blob, 0, changed, total) {
            Err(error) => error,
            Ok(_) => panic!("different stake context must fail restore"),
        };
        assert!(error.contains("stake context"));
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
