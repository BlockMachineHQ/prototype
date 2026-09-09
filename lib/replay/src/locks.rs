//! Measurement-only transaction locksets and SVM-weighted conflict DAG.
//! Scheduling itself is exclusively owned by the native FIFO wrapper.
//!
//! The writable/readonly classification comes straight from the sanitized
//! transaction (`is_writable`), which already applies the active
//! reserved-account-keys demotion (the sanitize call passes
//! `SanitizeParams::reserved_account_keys`), so no demotion is recomputed here.

use std::collections::{HashMap, HashSet};

use solana_pubkey::Pubkey;
use solana_svm_transaction::svm_message::SVMMessage;
/// One admitted transaction's resolved account-lock set.
#[derive(Debug)]
pub struct TransactionLocks {
    writes: HashSet<Pubkey>,
    reads: HashSet<Pubkey>,
}

impl TransactionLocks {
    pub fn from_transaction(tx: &impl SVMMessage) -> Self {
        let mut writes: HashSet<Pubkey> = HashSet::new();
        let mut reads: HashSet<Pubkey> = HashSet::new();
        for (index, key) in tx.account_keys().iter().enumerate() {
            if tx.is_writable(index) {
                writes.insert(*key);
            } else {
                reads.insert(*key);
            }
        }
        Self { writes, reads }
    }
}

/// The true-DAG critical path: the longest **weighted** write-conflict chain
/// through the slot, where `weights[i]` is transaction `i`'s SVM time.
/// This excludes commit, scheduling, sanitation and verification wall time. The
/// ratio `sum(weights) / critical_path_dag_ns` is the available parallelism.
///
/// Tracks RAW/WAW/WAR hazards using finish times. Measurement-only: it does not
/// affect execution or the bank hash.
pub fn critical_path_dag_ns(entries: &[TransactionLocks], weights: &[u64]) -> u64 {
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
        // Publish this transaction's accesses at its finish time. A write supersedes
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
    fn native_same_batch_writers_have_separate_transaction_profiles() {
        let payer = Keypair::new();
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            transfer(&payer, &Pubkey::new_unique()),
        ];
        let mut native = solana_accounts_db::account_locks::AccountLocks::default();
        let results = native.try_lock_transaction_batch(
            txs.iter()
                .map(|tx| {
                    Ok(tx
                        .account_keys()
                        .iter()
                        .enumerate()
                        .map(move |(i, k)| (k, tx.is_writable(i))))
                })
                .collect(),
        );
        assert_eq!(results, vec![Ok(()), Ok(())]);
        assert!(txs.iter().all(|tx| {
            TransactionLocks::from_transaction(tx)
                .writes
                .contains(&payer.pubkey())
        }));
    }

    #[test]
    fn native_same_batch_read_write_has_separate_transaction_profiles() {
        let payer = Keypair::new();
        let reader = Keypair::new();
        let instruction = solana_instruction::Instruction {
            program_id: solana_sdk_ids::system_program::id(),
            accounts: vec![solana_instruction::AccountMeta::new_readonly(
                payer.pubkey(),
                false,
            )],
            data: vec![],
        };
        let read_tx = Transaction::new(
            &[&reader],
            Message::new(&[instruction], Some(&reader.pubkey())),
            solana_hash::Hash::default(),
        );
        let txs = [
            transfer(&payer, &Pubkey::new_unique()),
            SanitizedTransaction::try_from_legacy_transaction(read_tx, &HashSet::new()).unwrap(),
        ];
        let mut native = solana_accounts_db::account_locks::AccountLocks::default();
        let results = native.try_lock_transaction_batch(
            txs.iter()
                .map(|tx| {
                    Ok(tx
                        .account_keys()
                        .iter()
                        .enumerate()
                        .map(move |(i, k)| (k, tx.is_writable(i))))
                })
                .collect(),
        );
        assert_eq!(results, vec![Ok(()), Ok(())]);
        assert!(
            TransactionLocks::from_transaction(&txs[0])
                .writes
                .contains(&payer.pubkey())
        );
        assert!(
            TransactionLocks::from_transaction(&txs[1])
                .reads
                .contains(&payer.pubkey())
        );
    }

    #[test]
    fn dag_chain_sums_weights() {
        // Three transactions spending the same payer serialize into one chain, so
        // the true-DAG critical path is the sum of their weights.
        let payer = Keypair::new();
        let entries: Vec<TransactionLocks> = (0..3)
            .map(|_| TransactionLocks::from_transaction(&transfer(&payer, &Pubkey::new_unique())))
            .collect();
        assert_eq!(critical_path_dag_ns(&entries, &[10, 20, 30]), 60);
    }

    #[test]
    fn dag_disjoint_is_max_weight() {
        // Disjoint transactions have the single heaviest weight as their floor.
        let entries: Vec<TransactionLocks> = (0..3)
            .map(|_| {
                TransactionLocks::from_transaction(&transfer(
                    &Keypair::new(),
                    &Pubkey::new_unique(),
                ))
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
        let e0 = TransactionLocks::from_transaction(&transfer(&shared, &Pubkey::new_unique()));
        let e1 =
            TransactionLocks::from_transaction(&transfer(&Keypair::new(), &Pubkey::new_unique()));
        let e2 = TransactionLocks::from_transaction(&transfer(&shared, &Pubkey::new_unique()));
        let entries = [e0, e1, e2];
        assert_eq!(critical_path_dag_ns(&entries, &[10, 100, 30]), 100);
        // And it never exceeds the total work nor undercuts the heaviest entry.
        assert!(critical_path_dag_ns(&entries, &[10, 100, 30]) <= 140);
    }
}
