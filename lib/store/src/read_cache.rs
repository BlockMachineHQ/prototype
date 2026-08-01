use std::collections::HashMap;

use bm_replay::ports::VersionedAccount;
use solana_account::ReadableAccount;
use solana_pubkey::Pubkey;

const HASH_TABLE_ENTRY_OVERHEAD: usize = 32;

struct Entry {
    account: VersionedAccount,
    previous: Option<Pubkey>,
    next: Option<Pubkey>,
}

/// Caller-owned byte-bounded LRU. Recency is intrusive, so a hit only rewires
/// the resident entry and cannot retain another queue node.
pub(crate) struct ReadCache {
    limit: usize,
    data_bytes: usize,
    accounts: HashMap<Pubkey, Entry>,
    oldest: Option<Pubkey>,
    newest: Option<Pubkey>,
}

impl ReadCache {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            data_bytes: 0,
            accounts: HashMap::new(),
            oldest: None,
            newest: None,
        }
    }

    pub(crate) fn get(&mut self, pubkey: &Pubkey) -> Option<VersionedAccount> {
        let account = self.accounts.get(pubkey)?.account.clone();
        self.touch(pubkey);
        Some(account)
    }

    pub(crate) fn insert(&mut self, pubkey: Pubkey, account: VersionedAccount) -> u64 {
        self.remove(&pubkey);
        let account_bytes = account.account.data().len();
        if account_bytes.saturating_add(entry_bytes()) > self.limit {
            return 0;
        }
        self.data_bytes = self.data_bytes.saturating_add(account_bytes);
        let previous = self.newest;
        self.accounts.insert(
            pubkey,
            Entry {
                account,
                previous,
                next: None,
            },
        );
        if let Some(previous) = previous {
            self.accounts
                .get_mut(&previous)
                .expect("LRU newest entry exists")
                .next = Some(pubkey);
        } else {
            self.oldest = Some(pubkey);
        }
        self.newest = Some(pubkey);

        let mut evicted = 0u64;
        while self.resident_bytes() > self.limit {
            let Some(oldest) = self.oldest else {
                break;
            };
            self.remove(&oldest);
            evicted = evicted.saturating_add(1);
        }
        // HashMap retains peak buckets after removals. Include those buckets in
        // the envelope and release them when eviction made the table too large.
        if self.resident_bytes() > self.limit || self.accounts.is_empty() {
            self.accounts.shrink_to_fit();
        }
        while self.resident_bytes() > self.limit {
            let Some(oldest) = self.oldest else {
                break;
            };
            self.remove(&oldest);
            evicted = evicted.saturating_add(1);
            self.accounts.shrink_to_fit();
        }
        evicted
    }

    pub(crate) fn remove(&mut self, pubkey: &Pubkey) {
        let Some(entry) = self.accounts.remove(pubkey) else {
            return;
        };
        self.data_bytes = self
            .data_bytes
            .saturating_sub(entry.account.account.data().len());
        self.unlink(*pubkey, entry.previous, entry.next);
    }

    fn touch(&mut self, pubkey: &Pubkey) {
        if self.newest.as_ref() == Some(pubkey) {
            return;
        }
        let (previous, next) = {
            let entry = self.accounts.get(pubkey).expect("touched entry exists");
            (entry.previous, entry.next)
        };
        self.unlink(*pubkey, previous, next);
        let previous = self.newest;
        let entry = self.accounts.get_mut(pubkey).expect("touched entry exists");
        entry.previous = previous;
        entry.next = None;
        if let Some(previous) = previous {
            self.accounts
                .get_mut(&previous)
                .expect("LRU newest entry exists")
                .next = Some(*pubkey);
        } else {
            self.oldest = Some(*pubkey);
        }
        self.newest = Some(*pubkey);
    }

    fn unlink(&mut self, pubkey: Pubkey, previous: Option<Pubkey>, next: Option<Pubkey>) {
        if let Some(previous) = previous {
            self.accounts
                .get_mut(&previous)
                .expect("LRU previous entry exists")
                .next = next;
        } else {
            self.oldest = next;
        }
        if let Some(next) = next {
            self.accounts
                .get_mut(&next)
                .expect("LRU next entry exists")
                .previous = previous;
        } else {
            self.newest = previous;
        }
        if self.oldest == Some(pubkey) {
            self.oldest = next;
        }
        if self.newest == Some(pubkey) {
            self.newest = previous;
        }
    }

    fn resident_bytes(&self) -> usize {
        self.data_bytes
            .saturating_add(self.accounts.capacity().saturating_mul(entry_bytes()))
    }
}

fn entry_bytes() -> usize {
    std::mem::size_of::<(Pubkey, Entry)>() + HASH_TABLE_ENTRY_OVERHEAD
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_account::AccountSharedData;

    fn account(byte: u8, data_len: usize) -> VersionedAccount {
        let mut account = AccountSharedData::new(1, 0, &Pubkey::new_unique());
        account.set_data_from_slice(&vec![byte; data_len]);
        VersionedAccount {
            account,
            modified_slot: byte as u64,
        }
    }

    #[test]
    fn sustained_hot_hits_do_not_grow_recency_metadata() {
        let mut cache = ReadCache::new(64 * 1024);
        let hot = Pubkey::new_unique();
        cache.insert(hot, account(7, 256));
        let capacity = cache.accounts.capacity();
        let resident = cache.resident_bytes();

        for _ in 0..1_000_000 {
            assert_eq!(cache.get(&hot).unwrap().modified_slot, 7);
        }

        assert_eq!(cache.accounts.len(), 1);
        assert_eq!(cache.accounts.capacity(), capacity);
        assert_eq!(cache.resident_bytes(), resident);
        assert!(cache.resident_bytes() <= cache.limit);
        assert_eq!(cache.oldest, Some(hot));
        assert_eq!(cache.newest, Some(hot));
    }

    #[test]
    fn eviction_keeps_accounts_and_metadata_inside_byte_limit() {
        let mut cache = ReadCache::new(4096);
        for byte in 0..100u8 {
            cache.insert(Pubkey::new_unique(), account(byte, 128));
            assert!(cache.resident_bytes() <= cache.limit);
        }
    }
}
