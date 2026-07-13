//! Account-lock conflict detection for group-parallel replay, porting agave's
//! `try_lock_accounts` semantics (`accounts-db/src/accounts.rs`,
//! `runtime/src/bank.rs::try_lock_accounts`) to the entry granularity
//! `process_entries` accumulates at (`ledger/src/blockstore_processor.rs`).
//!
//! Two transactions conflict when one **writes** an account the other touches
//! (write or read); two reads of the same account never conflict. The replay
//! feed accumulates mutually non-conflicting entries into a group, executes the
//! group in parallel, and commits it in entry order — safe because a group's
//! entries touch disjoint writable sets, so no entry can observe another's
//! writes (the parallelism-fidelity argument in `docs/design/multicore-replay.md`).
//!
//! The writable/readonly classification comes straight from the sanitized
//! transaction (`is_writable`), which already applies the active
//! reserved-account-keys demotion (the sanitize call passes
//! `SanitizeParams::reserved_account_keys`), so no demotion is recomputed here.

use std::collections::{HashMap, HashSet};

use solana_pubkey::Pubkey;
use solana_transaction::sanitized::SanitizedTransaction;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LockError {
    /// Two transactions within the SAME entry conflict on an account (one writes
    /// it, another touches it) while SIMD-83 (`relax_intrabatch_account_locks`)
    /// is INACTIVE. Pre-SIMD-83, a valid PoH entry's transactions are mutually
    /// non-conflicting by construction, so this is a dead block — agave's
    /// `queue_batches_with_lock_retry` returns the lock error and the block is
    /// marked dead. With SIMD-83 active this is legal and never raised.
    #[error("intra-entry account lock conflict on {pubkey} (dead block)")]
    SelfConflict { pubkey: Pubkey },
}

/// One entry's combined account-lock set, built with intra-entry conflict
/// detection.
#[derive(Debug)]
pub struct EntryLocks {
    writes: HashSet<Pubkey>,
    reads: HashSet<Pubkey>,
}

impl EntryLocks {
    /// Derive an entry's combined lock set from its sanitized transactions.
    ///
    /// `relax_intrabatch_locks` mirrors agave's SIMD-83 feature gate
    /// (`relax_intrabatch_account_locks`). When it is **inactive**, two
    /// transactions in the same entry touching the same account (write/write or
    /// write/read) is a self-conflict — a dead block in agave — so we error.
    /// When it is **active**, such intra-entry conflicts are legal (the SVM
    /// sequences the transactions in order), so we never error and simply union
    /// the touched accounts. The unioned set is still exactly what the
    /// cross-entry group guard needs to keep parallel groups write-disjoint.
    ///
    /// Transaction account keys are unique within a single message, so a
    /// conflict can only arise *across* the entry's transactions.
    pub fn from_entry(
        txs: &[SanitizedTransaction],
        relax_intrabatch_locks: bool,
    ) -> Result<Self, LockError> {
        let mut writes: HashSet<Pubkey> = HashSet::new();
        let mut reads: HashSet<Pubkey> = HashSet::new();
        for tx in txs {
            let message = tx.message();
            // Pre-SIMD-83 only: reject an intra-entry conflict. Checked before
            // inserting this tx's keys so two reads of the same account across
            // transactions don't false-fire.
            if !relax_intrabatch_locks {
                for (index, key) in message.account_keys().iter().enumerate() {
                    if message.is_writable(index) {
                        if writes.contains(key) || reads.contains(key) {
                            return Err(LockError::SelfConflict { pubkey: *key });
                        }
                    } else if writes.contains(key) {
                        return Err(LockError::SelfConflict { pubkey: *key });
                    }
                }
            }
            for (index, key) in message.account_keys().iter().enumerate() {
                if message.is_writable(index) {
                    writes.insert(*key);
                } else {
                    reads.insert(*key);
                }
            }
        }
        Ok(Self { writes, reads })
    }

    /// The entry's per-address lock contexts for the dataflow scheduler: every
    /// writable account (`true`) plus every read-only account it does **not** also
    /// write (`false`). A key in both sets is reported once, as a write — exactly
    /// the hazard rule [`schedule_levels`] applies (a writer supersedes a reader
    /// of the same account). The scheduler maps `true`/`false` to
    /// Writable/Readonly usage.
    pub fn contexts(&self) -> Vec<(Pubkey, bool)> {
        let mut out = Vec::with_capacity(self.writes.len() + self.reads.len());
        for w in &self.writes {
            out.push((*w, true));
        }
        for r in &self.reads {
            if !self.writes.contains(r) {
                out.push((*r, false));
            }
        }
        out
    }
}

/// Assign each entry a dependency *level* for parallel replay scheduling.
///
/// `levels[i]` is the earliest parallel step at which entry `i` may execute:
/// `1 + max(level)` over every earlier entry it conflicts with (an account one
/// writes and the other touches — read/write, write/write, write/read), or `0`
/// if it conflicts with no earlier entry. Entries that share an account are
/// therefore always placed on *different* levels in slot order, so executing a
/// level's entries concurrently — and committing them in any order — reproduces
/// the exact slot-ordered state agave computes (the bank hash is over final
/// account values, independent of the parallel schedule). Two entries on the
/// SAME level provably touch disjoint writable sets (any writer-sharing pair
/// would differ by ≥1 level), which is exactly the invariant
/// `execute_and_commit_group` relies on.
///
/// This is the data-flow analogue of agave's three hazards (RAW/WAW/WAR):
///   - RAW: a reader depends on the last writer of each account it reads.
///   - WAW: a writer depends on the last writer of each account it writes.
///   - WAR: a writer depends on the latest reader of each account it writes.
///
/// vs the previous consecutive-run grouping (which broke a group at the first
/// conflict regardless of slot-wide independence), levels expose the full
/// available parallelism: throughput is bounded by the critical path, not by how
/// often any two adjacent entries happen to collide.
pub fn schedule_levels(entries: &[EntryLocks]) -> Vec<usize> {
    // Per account: level of the last entry that wrote it, and the highest level
    // among readers since that write. `+1`-encoded (0 = none) so a writer/reader
    // at level 0 still forces a dependent to level ≥ 1.
    let mut last_write: HashMap<Pubkey, usize> = HashMap::new();
    let mut last_read: HashMap<Pubkey, usize> = HashMap::new();
    let mut levels = Vec::with_capacity(entries.len());

    for locks in entries {
        let mut level = 0usize;
        // Writer hazards: WAW (last writer) + WAR (latest reader since that write).
        for w in &locks.writes {
            if let Some(&l) = last_write.get(w) {
                level = level.max(l + 1);
            }
            if let Some(&l) = last_read.get(w) {
                level = level.max(l + 1);
            }
        }
        // Reader hazards: RAW (last writer). A key in both sets is a write here.
        for r in &locks.reads {
            if locks.writes.contains(r) {
                continue;
            }
            if let Some(&l) = last_write.get(r) {
                level = level.max(l + 1);
            }
        }

        // Publish this entry's accesses at its level. A write supersedes earlier
        // readers (their WAR hazard is now resolved), so reset the read tracker.
        for w in &locks.writes {
            last_write.insert(*w, level);
            last_read.remove(w);
        }
        for r in &locks.reads {
            if locks.writes.contains(r) {
                continue;
            }
            let slot = last_read.entry(*r).or_insert(level);
            *slot = (*slot).max(level);
        }
        levels.push(level);
    }
    levels
}

/// One transaction's account-lock set (writable / read-only keys), for the T0
/// tx-granularity DAG-ceiling measurement
/// (`docs/design/replay-seal-throughput.md`). Account keys are unique within a
/// single sanitized message, so plain `Vec`s suffice (no intra-tx dedup), and a
/// key is classified exactly once (writable XOR read-only) — a key can never
/// appear in both sets.
#[derive(Debug)]
pub struct TxLocks {
    writes: Vec<Pubkey>,
    reads: Vec<Pubkey>,
}

impl TxLocks {
    /// Derive one transaction's lock set. Same source of truth as
    /// [`EntryLocks::from_entry`]: the sanitized message's `is_writable`, which
    /// already applies the active reserved-account-keys demotion.
    pub fn from_tx(tx: &SanitizedTransaction) -> Self {
        let message = tx.message();
        let keys = message.account_keys();
        let mut writes = Vec::new();
        let mut reads = Vec::new();
        for (index, key) in keys.iter().enumerate() {
            if message.is_writable(index) {
                writes.push(*key);
            } else {
                reads.push(*key);
            }
        }
        Self { writes, reads }
    }
}

/// The tx-granularity true-DAG critical path: [`critical_path_dag_ns`] computed
/// with per-TRANSACTION tasks instead of per-entry lock-set unions — the
/// granularity agave's unified scheduler actually schedules at ("takes new
/// tasks (= transactions)", `unified-scheduler-logic/src/lib.rs:3-7`).
/// Measurement-only (T0 in `docs/design/replay-seal-throughput.md`): the ratio
/// `execute_svm_ns / critical_path_txdag_ns` is the ceiling a per-tx scheduler
/// could chase, and its gap over the entry-granularity `dag_ceiling` is exactly
/// what the per-entry union of lock sets gives away (false inter-entry
/// conflicts). Sizes the T2 structural port BEFORE it is built.
///
/// bm measures execution time per ENTRY (one SVM batch), not per transaction,
/// so each entry's weight is split uniformly across its transactions, with the
/// remainder spread one ns at a time so the per-entry weights still sum exactly
/// to `entry_weights[i]`. `sum(weights)` is therefore identical to the
/// entry-DAG computation and the two ceilings are directly comparable. Uniform
/// splitting is an approximation (a heavy tx inside a mixed entry is smeared
/// across its siblings); the metric HELP says so.
pub fn critical_path_tx_dag_ns(entry_tx_locks: &[Vec<TxLocks>], entry_weights: &[u64]) -> u64 {
    debug_assert_eq!(entry_tx_locks.len(), entry_weights.len());
    // Same RAW/WAW/WAR finish-time bookkeeping as `critical_path_dag_ns`, at tx
    // granularity. Intra-entry conflicts (legal under SIMD-83) become ordinary
    // cross-tx hazards here — exactly how agave's per-address FIFO usage queues
    // serialize them.
    let mut last_write: HashMap<Pubkey, u64> = HashMap::new();
    let mut last_read: HashMap<Pubkey, u64> = HashMap::new();
    let mut max_finish = 0u64;

    for (txs, &entry_weight) in entry_tx_locks.iter().zip(entry_weights) {
        if txs.is_empty() {
            continue;
        }
        let n = txs.len() as u64;
        let base = entry_weight / n;
        let rem = entry_weight % n;
        for (i, tx) in txs.iter().enumerate() {
            let weight = base + u64::from((i as u64) < rem);
            let mut start = 0u64;
            // Writer hazards: WAW (last writer) + WAR (latest reader since it).
            for w in &tx.writes {
                if let Some(&f) = last_write.get(w) {
                    start = start.max(f);
                }
                if let Some(&f) = last_read.get(w) {
                    start = start.max(f);
                }
            }
            // Reader hazards: RAW (last writer).
            for r in &tx.reads {
                if let Some(&f) = last_write.get(r) {
                    start = start.max(f);
                }
            }
            let finish = start.saturating_add(weight);
            // Publish accesses at this tx's finish time; a write supersedes
            // earlier readers (their WAR hazard is resolved).
            for w in &tx.writes {
                last_write.insert(*w, finish);
                last_read.remove(w);
            }
            for r in &tx.reads {
                let slot = last_read.entry(*r).or_insert(finish);
                *slot = (*slot).max(finish);
            }
            max_finish = max_finish.max(finish);
        }
    }
    max_finish
}

/// The true-DAG critical path: the longest **weighted** write-conflict chain
/// through the slot, where `weights[i]` is entry `i`'s measured execution time
/// (`svm_ns`). This is the execute-time floor a continuous-dataflow scheduler
/// (agave's unified scheduler — runnable the instant `blocked_usage_count`
/// hits 0) approaches, and it is `>=` the bulk-synchronous sum-of-per-level-max
/// the level-barrier scheme is bounded by. The ratio `sum(weights) /
/// critical_path_dag_ns` is the parallelism ceiling W4 could realize.
///
/// Mirrors [`schedule_levels`]' RAW/WAW/WAR hazard tracking exactly, but
/// accumulates **finish times** instead of `+1` levels: an entry starts when the
/// last conflicting access on each of its accounts has finished, and finishes
/// `weights[i]` later. Measurement-only — it does not affect execution or the
/// bank hash.
pub fn critical_path_dag_ns(entries: &[EntryLocks], weights: &[u64]) -> u64 {
    debug_assert_eq!(entries.len(), weights.len());
    // Per account: finish time of the last writer, and the max finish among
    // readers since that write (mirrors `last_write`/`last_read` in
    // `schedule_levels`, but holding finish times rather than levels).
    let mut last_write: HashMap<Pubkey, u64> = HashMap::new();
    let mut last_read: HashMap<Pubkey, u64> = HashMap::new();
    let mut max_finish = 0u64;

    for (locks, &weight) in entries.iter().zip(weights) {
        let mut start = 0u64;
        // Writer hazards: WAW (last writer) + WAR (latest reader since that write).
        for w in &locks.writes {
            if let Some(&f) = last_write.get(w) {
                start = start.max(f);
            }
            if let Some(&f) = last_read.get(w) {
                start = start.max(f);
            }
        }
        // Reader hazards: RAW (last writer). A key in both sets is a write here.
        for r in &locks.reads {
            if locks.writes.contains(r) {
                continue;
            }
            if let Some(&f) = last_write.get(r) {
                start = start.max(f);
            }
        }

        let finish = start.saturating_add(weight);
        // Publish this entry's accesses at its finish time. A write supersedes
        // earlier readers (their WAR hazard is now resolved), so reset the read
        // tracker — identical bookkeeping to `schedule_levels`.
        for w in &locks.writes {
            last_write.insert(*w, finish);
            last_read.remove(w);
        }
        for r in &locks.reads {
            if locks.writes.contains(r) {
                continue;
            }
            let slot = last_read.entry(*r).or_insert(finish);
            *slot = (*slot).max(finish);
        }
        max_finish = max_finish.max(finish);
    }
    max_finish
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_keypair::Keypair;
    use solana_message::Message;
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;
    use solana_system_interface::instruction as system_instruction;
    use solana_transaction::Transaction;
    use solana_transaction::sanitized::SanitizedTransaction;

    // A simple system-transfer transaction: payer (writable signer) → `to`
    // (writable). The system program id is read-only.
    fn transfer(payer: &Keypair, to: &Pubkey) -> SanitizedTransaction {
        let ix = system_instruction::transfer(&payer.pubkey(), to, 1);
        let message = Message::new(&[ix], Some(&payer.pubkey()));
        let tx = Transaction::new(&[payer], message, solana_hash::Hash::default());
        SanitizedTransaction::try_from_legacy_transaction(tx, &HashSet::new())
            .expect("sanitize legacy transfer")
    }

    #[test]
    fn write_write_conflict_serializes_levels() {
        // Two entries spending the SAME payer (write/write on the payer) must land
        // on consecutive levels: the second depends on the first.
        let payer = Keypair::new();
        let a = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], false).unwrap();
        let b = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], false).unwrap();
        assert_eq!(schedule_levels(&[a, b]), vec![0, 1]);
    }

    #[test]
    fn disjoint_entries_share_a_level() {
        // Distinct payers/recipients: only the read-only system program overlaps
        // (read/read, no hazard), so both run on level 0.
        let a = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let b = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        assert_eq!(schedule_levels(&[a, b]), vec![0, 0]);
    }

    #[test]
    fn independent_entries_between_a_conflict_stay_parallel() {
        // Entry 0 and entry 2 share a payer (must serialize: levels 0 and 1).
        // Entry 1 is independent of both → it can run at level 0 alongside entry 0,
        // which a consecutive-run grouping (flush-on-first-conflict) could not do.
        let shared = Keypair::new();
        let e0 = EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        let e1 = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let e2 = EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        assert_eq!(schedule_levels(&[e0, e1, e2]), vec![0, 0, 1]);
    }

    #[test]
    fn intra_entry_conflict_errors_without_simd83() {
        // Two transfers from the SAME payer in one entry both write the payer.
        // Pre-SIMD-83 this is a self-conflicting (dead) entry → hard error.
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let err = EntryLocks::from_entry(&txs, false).unwrap_err();
        assert!(matches!(err, LockError::SelfConflict { .. }));
    }

    #[test]
    fn intra_entry_conflict_allowed_with_simd83_then_serializes() {
        // Self-conflicting entry is legal under SIMD-83; the shared payer still
        // lands in its lock set, so a later entry touching it serializes (level 1).
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let a = EntryLocks::from_entry(&txs, true).expect("simd83 allows intra-entry conflict");
        let b = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], true)
            .expect("simd83 allows");
        assert_eq!(schedule_levels(&[a, b]), vec![0, 1]);
    }

    #[test]
    fn dag_chain_sums_weights() {
        // Three entries all spending the same payer serialize into one chain, so
        // the true-DAG critical path is the sum of their weights.
        let payer = Keypair::new();
        let entries: Vec<EntryLocks> = (0..3)
            .map(|_| EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], false).unwrap())
            .collect();
        assert_eq!(critical_path_dag_ns(&entries, &[10, 20, 30]), 60);
    }

    #[test]
    fn dag_disjoint_is_max_weight() {
        // Disjoint entries run fully in parallel, so the critical path is the
        // single heaviest entry, not the sum.
        let entries: Vec<EntryLocks> = (0..3)
            .map(|_| {
                EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
                    .unwrap()
            })
            .collect();
        assert_eq!(critical_path_dag_ns(&entries, &[10, 50, 30]), 50);
    }

    #[test]
    fn tx_dag_splits_disjoint_txs_within_one_entry() {
        // One entry, two DISJOINT transfers, entry weight 100. The entry-DAG
        // treats the entry as one 100ns task; the tx-DAG splits it into two 50ns
        // tasks that run in parallel → critical path 50. This is exactly the
        // ceiling the per-entry lock union gives away.
        let txs = [
            transfer(&Keypair::new(), &Pubkey::new_unique()),
            transfer(&Keypair::new(), &Pubkey::new_unique()),
        ];
        let entry = EntryLocks::from_entry(&txs, true).unwrap();
        let tx_locks: Vec<TxLocks> = txs.iter().map(TxLocks::from_tx).collect();
        assert_eq!(critical_path_dag_ns(&[entry], &[100]), 100);
        assert_eq!(critical_path_tx_dag_ns(&[tx_locks], &[100]), 50);
    }

    #[test]
    fn tx_dag_serializes_conflicting_txs_within_one_entry() {
        // One SIMD-83 entry whose two txs share a payer (write/write): the tx-DAG
        // must chain them (25 + 25 = 50), same as the entry-DAG's single 50.
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let tx_locks: Vec<TxLocks> = txs.iter().map(TxLocks::from_tx).collect();
        assert_eq!(critical_path_tx_dag_ns(&[tx_locks], &[50]), 50);
    }

    #[test]
    fn tx_dag_weight_remainder_sums_exactly() {
        // Entry weight 101 over two conflicting txs: 51 + 50 = 101 — the split
        // must preserve the entry's total weight exactly.
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let tx_locks: Vec<TxLocks> = txs.iter().map(TxLocks::from_tx).collect();
        assert_eq!(critical_path_tx_dag_ns(&[tx_locks], &[101]), 101);
    }

    #[test]
    fn tx_dag_removes_false_inter_entry_conflict() {
        // Entry A = {tx on payer1, tx on payer2}; entry B = {tx on payer1}.
        // Entry-DAG: B conflicts with A's UNION → serial 100 + 40 = 140.
        // Tx-DAG: B's tx chains only behind A's payer1 tx (50) → 50 + 40 = 90.
        let payer1 = Keypair::new();
        let payer2 = Keypair::new();
        let a_txs = [
            transfer(&payer1, &Pubkey::new_unique()),
            transfer(&payer2, &Pubkey::new_unique()),
        ];
        let b_txs = [transfer(&payer1, &Pubkey::new_unique())];
        let a_entry = EntryLocks::from_entry(&a_txs, true).unwrap();
        let b_entry = EntryLocks::from_entry(&b_txs, true).unwrap();
        let a_locks: Vec<TxLocks> = a_txs.iter().map(TxLocks::from_tx).collect();
        let b_locks: Vec<TxLocks> = b_txs.iter().map(TxLocks::from_tx).collect();
        assert_eq!(critical_path_dag_ns(&[a_entry, b_entry], &[100, 40]), 140);
        assert_eq!(
            critical_path_tx_dag_ns(&[a_locks, b_locks], &[100, 40]),
            90
        );
    }

    #[test]
    fn dag_independent_heavy_entry_dominates_a_light_chain() {
        // e0 and e2 share a payer (serial: 10 + 30 = 40). e1 is independent and
        // heavy (100). The true-DAG critical path is the heavier of the two
        // disjoint paths — 100 — which the BSP sum-of-level-max would overcount
        // (level0=max(10,100)=100, level1=30 -> 130).
        let shared = Keypair::new();
        let e0 = EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        let e1 = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let e2 = EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        let entries = [e0, e1, e2];
        assert_eq!(critical_path_dag_ns(&entries, &[10, 100, 30]), 100);
        // And it never exceeds the total work nor undercuts the heaviest entry.
        assert!(critical_path_dag_ns(&entries, &[10, 100, 30]) <= 140);
    }
}
