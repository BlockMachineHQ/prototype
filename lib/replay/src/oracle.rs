//! Vote oracle — a FREE, self-contained verification source for bm's computed
//! bank hashes.
//!
//! Every vote transaction carries the bank hash of the slot it votes on
//! (`vote/src/vote_transaction.rs::hash()` in agave — the "signature of the
//! bank's state at the last slot"). bm already ingests and replays the blocks
//! that contain these votes, so the cluster's own truth for "slot N hashed to
//! H" is sitting in the transaction stream — no external RPC required.
//!
//! The oracle accumulates two maps — `cluster` (slot → hash the validators
//! attest) and `computed` (slot → hash bm computed in `ReplayDriver::
//! finalize_slot`) — and reconciles them as both sides fill in. Votes for a
//! slot arrive in LATER blocks (validators vote with latency), so a slot is
//! reconciled when its vote is finally replayed, typically well after bm
//! computed the hash. Early slots are expected to MISMATCH until the
//! modified-account set is closed; the first MATCH and the first divergence
//! after a run of matches are the signals that pin down fidelity.

use std::collections::{HashMap, HashSet};

use solana_clock::Slot;
use solana_hash::Hash;
use solana_svm_transaction::svm_transaction::SVMTransaction;
use solana_vote::vote_parser;

/// The `(last_voted_slot, attested_bank_hash)` a vote transaction carries, or
/// `None` for a non-vote transaction (or a vote-program accounting instruction
/// like Authorize/Withdraw, which carries no bank hash). The switch-proof hash
/// on `*Switch` variants is NOT the bank hash and is correctly ignored by
/// `last_voted_slot_hash`.
pub fn vote_bank_hash(tx: &impl SVMTransaction) -> Option<(Slot, Hash)> {
    let (_vote_account, vote, _switch_proof, _signature) =
        vote_parser::parse_sanitized_vote_transaction(tx)?;
    vote.last_voted_slot_hash()
}

#[derive(Default)]
pub struct OracleStats {
    pub matched: u64,
    pub mismatched: u64,
    /// Cluster attested a hash but bm never computed that slot (skipped/pruned).
    pub cluster_only: u64,
    /// Two validators attested different hashes for the same slot (off-canonical
    /// vote, or bm reconciled against a minority-fork vote). Diagnostic only.
    pub cluster_disagreements: u64,
}

pub struct Oracle {
    cluster: HashMap<Slot, Hash>,
    computed: HashMap<Slot, Hash>,
    reconciled: HashSet<Slot>,
    stats: OracleStats,
    /// Lowest slot we are still willing to reconcile. Pruning below the replay
    /// root drops the long tail of votes for slots bm has already moved past.
    floor: Slot,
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
    pub fn new(floor: Slot) -> Self {
        Self {
            cluster: HashMap::new(),
            computed: HashMap::new(),
            reconciled: HashSet::new(),
            stats: OracleStats::default(),
            floor,
        }
    }

    /// Record bm's computed bank hash for `slot`; reconcile if the cluster has
    /// already attested it.
    pub fn observe_computed(&mut self, slot: Slot, hash: Hash) -> Option<Reconcile> {
        if slot < self.floor {
            return None;
        }
        self.computed.insert(slot, hash);
        self.try_reconcile(slot)
    }

    /// Record one cluster-attested `(voted_slot, bank_hash)` (extracted from a
    /// replayed vote tx); reconcile if bm has already computed that slot. A
    /// single block votes for a range of recent slots, so the feed calls this
    /// once per vote it harvests.
    pub fn observe_cluster_vote(&mut self, slot: Slot, hash: Hash) -> Option<Reconcile> {
        if slot < self.floor {
            return None;
        }
        match self.cluster.get(&slot) {
            Some(existing) if *existing != hash => {
                self.stats.cluster_disagreements += 1;
                return None;
            }
            Some(_) => return None,
            None => {
                self.cluster.insert(slot, hash);
            }
        }
        self.try_reconcile(slot)
    }

    fn try_reconcile(&mut self, slot: Slot) -> Option<Reconcile> {
        if self.reconciled.contains(&slot) {
            return None;
        }
        let computed = *self.computed.get(&slot)?;
        let cluster = *self.cluster.get(&slot)?;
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
    /// Any unreconciled cluster vote below the new floor is counted as
    /// `cluster_only` — bm never produced (or already discarded) that slot.
    pub fn prune_below(&mut self, root: Slot) {
        if root <= self.floor {
            return;
        }
        for slot in self.cluster.keys() {
            if *slot < root && !self.reconciled.contains(slot) {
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

    /// Slots awaiting their counterpart (computed-but-no-vote-yet plus
    /// vote-but-not-computed), for the periodic summary line.
    pub fn pending(&self) -> usize {
        self.computed.len() + self.cluster.len() - 2 * self.reconciled.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(b: u8) -> Hash {
        Hash::new_from_array([b; 32])
    }

    #[test]
    fn reconciles_match_when_both_sides_agree() {
        let mut oracle = Oracle::new(100);
        // bm computes slot 101 first; vote arrives later.
        assert_eq!(oracle.observe_computed(101, h(7)), None);
        // A later block votes for slot 101 with the same hash.
        // (Direct map insert via the public vote path is awkward in a unit test;
        // exercise the reconcile through observe_computed/observe ordering.)
        oracle.cluster.insert(101, h(7));
        assert_eq!(oracle.try_reconcile(101), Some(Reconcile::Match(101)));
        assert_eq!(oracle.stats().matched, 1);
        // Reconciled once only.
        assert_eq!(oracle.try_reconcile(101), None);
    }

    #[test]
    fn reconciles_mismatch_and_reports_both_hashes() {
        let mut oracle = Oracle::new(0);
        oracle.cluster.insert(5, h(1));
        let r = oracle.observe_computed(5, h(2));
        assert_eq!(
            r,
            Some(Reconcile::Mismatch {
                slot: 5,
                computed: h(2),
                cluster: h(1),
            })
        );
        assert_eq!(oracle.stats().mismatched, 1);
    }

    #[test]
    fn prune_counts_unreconciled_cluster_votes_as_cluster_only() {
        let mut oracle = Oracle::new(0);
        oracle.cluster.insert(3, h(1)); // never computed by bm
        oracle.cluster.insert(9, h(2));
        oracle.observe_computed(9, h(2)); // reconciled match
        oracle.prune_below(5);
        assert_eq!(oracle.stats().cluster_only, 1); // slot 3 dropped unmatched
        assert_eq!(oracle.stats().matched, 1);
        assert!(oracle.cluster.contains_key(&9));
        assert!(!oracle.cluster.contains_key(&3));
    }

    #[test]
    fn below_floor_is_ignored() {
        let mut oracle = Oracle::new(100);
        assert_eq!(oracle.observe_computed(50, h(1)), None);
        assert!(oracle.computed.is_empty());
    }
}
