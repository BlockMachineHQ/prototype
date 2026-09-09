//! Account-lock conflict detection for dataflow replay, porting agave's
//! `try_lock_accounts` semantics (`accounts-db/src/accounts.rs`,
//! `runtime/src/bank.rs::try_lock_accounts`) to the entry granularity
//! `process_entries` accumulates at (`ledger/src/blockstore_processor.rs`).
//!
//! Two transactions conflict when one **writes** an account the other touches
//! (write or read); two reads of the same account never conflict. The replay
//! scheduler runs mutually non-conflicting entries concurrently and releases a
//! dependent only after its predecessor commits, preserving slot-order account
//! observations.
//!
//! The writable/readonly classification comes straight from the sanitized
//! transaction (`is_writable`), which already applies the active
//! reserved-account-keys demotion (the sanitize call passes
//! `SanitizeParams::reserved_account_keys`), so no demotion is recomputed here.

use std::collections::{HashMap, HashSet};

use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_message::SVMMessage;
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
    /// Transaction account-key uniqueness is enforced upstream, before this
    /// runs: `check_entry_batch` applies the pinned
    /// `account_locks::validate_account_locks` (`AccountLoadedTwice`), so a
    /// conflict can only arise *across* the entry's transactions.
    pub fn from_entry<T: SVMMessage>(
        txs: &[T],
        relax_intrabatch_locks: bool,
    ) -> Result<Self, LockError> {
        let mut writes: HashSet<Pubkey> = HashSet::new();
        let mut reads: HashSet<Pubkey> = HashSet::new();
        for tx in txs {
            // Pre-SIMD-83 only: reject an intra-entry conflict. Checked before
            // inserting this tx's keys so two reads of the same account across
            // transactions don't false-fire.
            if !relax_intrabatch_locks {
                for (index, key) in tx.account_keys().iter().enumerate() {
                    if tx.is_writable(index) {
                        if writes.contains(key) || reads.contains(key) {
                            return Err(LockError::SelfConflict { pubkey: *key });
                        }
                    } else if writes.contains(key) {
                        return Err(LockError::SelfConflict { pubkey: *key });
                    }
                }
            }
            for (index, key) in tx.account_keys().iter().enumerate() {
                if tx.is_writable(index) {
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
    /// write (`false`). A key in both sets is reported once, as a write because a
    /// writer supersedes a reader of the same account. The scheduler maps
    /// `true`/`false` to Writable/Readonly usage.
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

/// The true-DAG critical path: the longest **weighted** write-conflict chain
/// through the slot, where `weights[i]` is entry `i`'s measured execution time
/// (`svm_ns`). This is the execute-time floor the dataflow scheduler approaches:
/// each entry starts when its last conflicting predecessor has finished. The
/// ratio `sum(weights) / critical_path_dag_ns` is the available parallelism.
///
/// Tracks RAW/WAW/WAR hazards using finish times. Measurement-only: it does not
/// affect execution or the bank hash.
pub fn critical_path_dag_ns(entries: &[EntryLocks], weights: &[u64]) -> u64 {
    debug_assert_eq!(entries.len(), weights.len());
    // Per account: finish time of the last writer, and the max finish among
    // readers since that write.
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
        // tracker.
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
    fn intra_entry_conflict_allowed_with_simd83() {
        // Self-conflicting entries are legal under SIMD-83.
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        EntryLocks::from_entry(&txs, true).expect("simd83 allows intra-entry conflict");
    }

    #[test]
    fn dag_chain_sums_weights() {
        // Three entries all spending the same payer serialize into one chain, so
        // the true-DAG critical path is the sum of their weights.
        let payer = Keypair::new();
        let entries: Vec<EntryLocks> = (0..3)
            .map(|_| {
                EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], false).unwrap()
            })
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
    fn dag_independent_heavy_entry_dominates_a_light_chain() {
        // e0 and e2 share a payer (serial: 10 + 30 = 40). e1 is independent and
        // heavy (100). The true-DAG critical path is the heavier of the two
        // disjoint paths: 100.
        let shared = Keypair::new();
        let e0 =
            EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        let e1 = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let e2 =
            EntryLocks::from_entry(&[transfer(&shared, &Pubkey::new_unique())], false).unwrap();
        let entries = [e0, e1, e2];
        assert_eq!(critical_path_dag_ns(&entries, &[10, 100, 30]), 100);
        // And it never exceeds the total work nor undercuts the heaviest entry.
        assert!(critical_path_dag_ns(&entries, &[10, 100, 30]) <= 140);
    }
}
