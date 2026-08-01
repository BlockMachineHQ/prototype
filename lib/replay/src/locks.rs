use std::collections::HashMap;

use solana_pubkey::Pubkey;

use crate::ports::{AccountAccessKind, EntryLockFootprint};

pub(crate) fn contexts(footprint: &EntryLockFootprint) -> Vec<(Pubkey, bool)> {
    footprint
        .accesses()
        .iter()
        .map(|access| {
            (
                access.pubkey,
                matches!(access.kind, AccountAccessKind::Writable),
            )
        })
        .collect()
}

pub(crate) fn critical_path_dag_ns(entries: &[EntryLockFootprint], weights: &[u64]) -> u64 {
    debug_assert_eq!(entries.len(), weights.len());
    let mut last_write: HashMap<Pubkey, u64> = HashMap::new();
    let mut last_read: HashMap<Pubkey, u64> = HashMap::new();
    let mut max_finish = 0u64;

    for (entry, &weight) in entries.iter().zip(weights) {
        let mut start = 0u64;
        for access in entry.accesses() {
            match access.kind {
                AccountAccessKind::Writable => {
                    start = start.max(last_write.get(&access.pubkey).copied().unwrap_or(0));
                    start = start.max(last_read.get(&access.pubkey).copied().unwrap_or(0));
                }
                AccountAccessKind::Readonly => {
                    start = start.max(last_write.get(&access.pubkey).copied().unwrap_or(0));
                }
            }
        }
        let finish = start.saturating_add(weight);
        for access in entry.accesses() {
            match access.kind {
                AccountAccessKind::Writable => {
                    last_write.insert(access.pubkey, finish);
                    last_read.remove(&access.pubkey);
                }
                AccountAccessKind::Readonly => {
                    let prior = last_read.entry(access.pubkey).or_insert(finish);
                    *prior = (*prior).max(finish);
                }
            }
        }
        max_finish = max_finish.max(finish);
    }
    max_finish
}
