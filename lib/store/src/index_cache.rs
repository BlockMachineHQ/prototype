//! Bounded immutable-base location cache. Cached absence is authoritative only
//! for the snapshot index, never for the current account/overlay view.
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

use crate::base::{IndexEntry, SHARD_COUNT};

struct Shard {
    entries: HashMap<[u8; 32], Option<IndexEntry>>,
    fifo: VecDeque<[u8; 32]>,
}

pub(crate) struct IndexCache {
    shards: Vec<Mutex<Shard>>,
    per_shard: usize,
}

impl IndexCache {
    pub(crate) fn new(bytes: usize) -> std::io::Result<Self> {
        // Conservative allowance for hash-table load factor/power-of-two slack,
        // control bytes, FIFO capacity and fixed shard allocations. Evict BEFORE
        // inserting so neither collection grows beyond its initial capacity.
        let entry_charge = 4 * (size_of::<([u8; 32], Option<IndexEntry>)>() + 32 + 1);
        let fixed = 2 * SHARD_COUNT * size_of::<Mutex<Shard>>();
        let per_shard = bytes.saturating_sub(fixed) / entry_charge / SHARD_COUNT;
        if per_shard == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "index cache budget is too small",
            ));
        }
        Ok(Self {
            shards: (0..SHARD_COUNT)
                .map(|_| {
                    Mutex::new(Shard {
                        entries: HashMap::with_capacity(per_shard),
                        fifo: VecDeque::with_capacity(per_shard),
                    })
                })
                .collect(),
            per_shard,
        })
    }

    pub(crate) fn get(&self, key: &[u8; 32]) -> Option<Option<IndexEntry>> {
        self.shards[key[0] as usize]
            .lock()
            .unwrap()
            .entries
            .get(key)
            .copied()
    }

    pub(crate) fn insert(&self, key: [u8; 32], value: Option<IndexEntry>) {
        let mut shard = self.shards[key[0] as usize].lock().unwrap();
        if shard.entries.contains_key(&key) {
            return;
        }
        if shard.entries.len() == self.per_shard {
            let old = shard.fifo.pop_front().expect("full cache has FIFO entries");
            shard.entries.remove(&old);
        }
        shard.entries.insert(key, value);
        shard.fifo.push_back(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_absence_and_locations_evict_without_capacity_growth() {
        let cache = IndexCache::new(256 * 1024).unwrap();
        let mut key = [0; 32];
        cache.insert(key, None);
        assert!(matches!(cache.get(&key), Some(None)));
        let capacity = cache.shards[0].lock().unwrap().entries.capacity();
        for n in 1..=cache.per_shard * 5 {
            key[24..].copy_from_slice(&(n as u64).to_le_bytes());
            cache.insert(
                key,
                Some(IndexEntry {
                    pubkey: key,
                    av_index: 7,
                    _pad: 0,
                    offset: n as u64,
                }),
            );
        }
        assert!(cache.get(&[0; 32]).is_none());
        assert_eq!(
            cache.get(&key).unwrap().unwrap().offset,
            (cache.per_shard * 5) as u64
        );
        let shard = cache.shards[0].lock().unwrap();
        assert_eq!(shard.entries.capacity(), capacity);
        assert_eq!(shard.entries.len(), cache.per_shard);
        assert_eq!(shard.fifo.len(), cache.per_shard);
    }
}
