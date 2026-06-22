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
    /// it, another touches it). A valid PoH entry's transactions are mutually
    /// non-conflicting by construction, so this is a dead block — agave rejects
    /// it, and bm hard-errors rather than guessing an execution order.
    #[error("intra-entry account lock conflict on {pubkey} (dead block)")]
    SelfConflict { pubkey: Pubkey },
}

/// One entry's combined account-lock set, built with intra-entry conflict
/// detection.
pub struct EntryLocks {
    writes: HashSet<Pubkey>,
    reads: HashSet<Pubkey>,
}

impl EntryLocks {
    /// Derive an entry's lock set from its sanitized transactions, erroring on an
    /// intra-entry conflict. Transaction account keys are unique within a single
    /// message, so a conflict can only arise *across* the entry's transactions.
    pub fn from_entry(txs: &[SanitizedTransaction]) -> Result<Self, LockError> {
        let mut writes: HashSet<Pubkey> = HashSet::new();
        let mut reads: HashSet<Pubkey> = HashSet::new();
        for tx in txs {
            let message = tx.message();
            // Check this transaction's keys against the accumulated set first, so
            // two reads of the same account across transactions don't false-fire.
            for (index, key) in message.account_keys().iter().enumerate() {
                if message.is_writable(index) {
                    if writes.contains(key) || reads.contains(key) {
                        return Err(LockError::SelfConflict { pubkey: *key });
                    }
                } else if writes.contains(key) {
                    return Err(LockError::SelfConflict { pubkey: *key });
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
        let a = EntryLocks::from_entry(&[transfer(&payer, &to)]).unwrap();
        let b = EntryLocks::from_entry(&[transfer(&payer, &Pubkey::new_unique())]).unwrap();
        let mut group = GroupLocks::new();
        group.merge(a);
        // `b` writes the same payer account → conflict.
        assert!(group.conflicts(&b));
    }

    #[test]
    fn disjoint_entries_do_not_conflict() {
        let to = Pubkey::new_unique();
        let a = EntryLocks::from_entry(&[transfer(&Keypair::new(), &to)]).unwrap();
        let b =
            EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]).unwrap();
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
        let a =
            EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]).unwrap();
        let b =
            EntryLocks::from_entry(&[transfer(&Keypair::new(), &Pubkey::new_unique())]).unwrap();
        let mut group = GroupLocks::new();
        group.merge(a);
        assert!(!group.conflicts(&b));
    }
}
