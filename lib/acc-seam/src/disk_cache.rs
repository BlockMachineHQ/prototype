//! Bounded cache of decoded disk account reads, keyed by pubkey. Account
//! loads are scheduler-handler hot; without this cache every read-only load
//! re-decodes its record from the mmap'd base/delta and re-materializes the
//! payload bytes. Values are `AccountSharedData`, whose clone shares the
//! payload allocation, so cache hits are cheap.
//!
//! Writers must evict their keys: a cached value always equals the durable
//! single-version store for keys not written since. Byte accounting follows
//! the seam's conservative `value_bytes` model and counts toward the shared
//! `used()` budget.

use std::sync::Mutex;

use solana_account::ReadableAccount;
use solana_pubkey::Pubkey;

type Value = Option<(solana_account::AccountSharedData, solana_clock::Slot)>;

fn value_bytes(value: &Value) -> usize {
    256 + value
        .as_ref()
        .map_or(0, |(account, _)| account.data().len())
}

struct Inner {
    // Unbounded base map (no eager capacity allocation); both the byte budget
    // and an entry cap are enforced on insert below.
    entries: lru::LruCache<Pubkey, Value>,
    entry_cap: usize,
    limit: usize,
    bytes: usize,
    hits: u64,
    misses: u64,
}

/// At least this many entries so tiny accounts cannot make the cache useless
/// before the byte budget binds.
const MIN_ENTRIES: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub struct DiskCacheStats {
    pub bytes: usize,
    pub hits: u64,
    pub misses: u64,
}

pub(super) struct DiskCache {
    inner: Mutex<Inner>,
}

impl DiskCache {
    pub(super) fn new(byte_limit: usize) -> Self {
        let entry_cap = (byte_limit / 512).max(MIN_ENTRIES);
        Self {
            inner: Mutex::new(Inner {
                entries: lru::LruCache::unbounded(),
                entry_cap,
                limit: byte_limit,
                bytes: 0,
                hits: 0,
                misses: 0,
            }),
        }
    }

    pub(super) fn get(&self, key: &Pubkey) -> Option<Value> {
        let mut inner = self.inner.lock().unwrap();
        let hit = inner.entries.get(key).cloned();
        match &hit {
            Some(_) => inner.hits += 1,
            None => inner.misses += 1,
        }
        hit
    }

    pub(super) fn put(&self, key: &Pubkey, value: &Value) {
        let bytes = value_bytes(value);
        if bytes > self.inner.lock().unwrap().limit {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(old) = inner.entries.pop(key) {
            inner.bytes -= value_bytes(&old);
        }
        while inner.bytes + bytes > inner.limit || inner.entries.len() >= inner.entry_cap {
            match inner.entries.pop_lru() {
                Some((_, old)) => inner.bytes -= value_bytes(&old),
                None => break,
            }
        }
        inner.bytes += bytes;
        inner.entries.put(*key, value.clone());
    }

    pub(super) fn evict(&self, key: &Pubkey) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(old) = inner.entries.pop(key) {
            inner.bytes -= value_bytes(&old);
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.inner.lock().unwrap().bytes
    }

    pub(super) fn stats(&self) -> DiskCacheStats {
        let inner = self.inner.lock().unwrap();
        DiskCacheStats {
            bytes: inner.bytes,
            hits: inner.hits,
            misses: inner.misses,
        }
    }
}
