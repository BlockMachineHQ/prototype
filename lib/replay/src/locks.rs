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

use std::collections::HashSet;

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
}

/// The accumulated lock set of the entries already admitted into the current
/// group.
#[derive(Default)]
pub struct GroupLocks {
    writes: HashSet<Pubkey>,
    reads: HashSet<Pubkey>,
}

impl GroupLocks {
    pub fn new() -> Self {
        Self::default()
    }

    /// True if `entry` cannot join the current group: any of its writable keys
    /// is already locked (read or write) by the group, or any of its readonly
    /// keys is already write-locked by the group.
    pub fn conflicts(&self, entry: &EntryLocks) -> bool {
        entry
            .writes
            .iter()
            .any(|key| self.writes.contains(key) || self.reads.contains(key))
            || entry.reads.iter().any(|key| self.writes.contains(key))
    }

    /// Admit `entry` into the group, merging its lock set in.
    pub fn merge(&mut self, entry: EntryLocks) {
        self.writes.extend(entry.writes);
        self.reads.extend(entry.reads);
    }

    /// Reset for the next group after a flush.
    pub fn clear(&mut self) {
        self.writes.clear();
        self.reads.clear();
    }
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
    fn write_write_conflict_detected() {
        let payer = Keypair::new();
        let to = Pubkey::new_unique();
        let a = EntryLocks::from_entry(&[transfer(&payer, &to)], false).unwrap();
        let b = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], false).unwrap();
        let mut group = GroupLocks::new();
        group.merge(a);
        // `b` writes the same payer account → conflict.
        assert!(group.conflicts(&b));
    }

    #[test]
    fn disjoint_entries_do_not_conflict() {
        let to = Pubkey::new_unique();
        let a = EntryLocks::from_entry(&[transfer(&Keypair::new(), &to)], false).unwrap();
        let b = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let mut group = GroupLocks::new();
        group.merge(a);
        // Different payers + recipients; only the shared read-only system program
        // id overlaps, which is read-read (no conflict).
        assert!(!group.conflicts(&b));
        group.merge(b);
    }

    #[test]
    fn readonly_shared_is_not_a_conflict() {
        // Two transfers with distinct payers/recipients share only the read-only
        // system program; merging both must not report a conflict.
        let a = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let b = EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())], false)
            .unwrap();
        let mut group = GroupLocks::new();
        group.merge(a);
        assert!(!group.conflicts(&b));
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
        // Same self-conflicting entry, but with SIMD-83 active: legal, no error,
        // and the unioned lock set contains the shared payer (so a later entry
        // touching it is still kept out of the parallel group).
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let locks = EntryLocks::from_entry(&txs, true).expect("simd83 allows intra-entry conflict");
        let other = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())], true)
            .expect("simd83 allows");
        let mut group = GroupLocks::new();
        group.merge(locks);
        assert!(group.conflicts(&other));
    }
}
