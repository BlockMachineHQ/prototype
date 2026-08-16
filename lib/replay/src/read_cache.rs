//! Base-store read cache — bm's analog of agave's `ReadOnlyAccountsCache`
//! (`accounts-db/src/read_only_accounts_cache.rs`).
//!
//! agave caches account reads so a hot account (read by many transactions across
//! many entries) is deserialized at most once; every later read is an
//! `Arc<Vec<u8>>` clone (`AccountSharedData` data is `Arc`-backed). Without it,
//! bm re-reads the mmap base + re-allocates the account on every base miss
//! (`overlay::account_from_view`), pure repeated CPU even at `%iowait = 0`.
//!
//! This is a faithful port of agave's mechanism — a sharded concurrent map, a
//! byte-budget with lo/hi watermarks, and a background **sampled-LRU** evictor
//! (agave `read_only_accounts_cache.rs:38,151-213,287-420`) — with two
//! architectural adaptations to bm's overlay, each non-protocol:
//!
//! 1. **Keyed by pubkey only, invalidated on write, re-seeded on eviction.**
//!    agave keys entries by `(pubkey, slot)` because its AccountsDb holds many
//!    versions per account; `load(pubkey, slot)` hits only on an exact slot
//!    match. bm's base store is single-version (the latest durable value), and
//!    the overlay hot map already shadows it for the in-flight slot, so the cache
//!    only ever holds the durable base value. It is invalidated the instant an
//!    account is written (`OverlayStore::stage_commit`); until its hot entry is
//!    evicted, reads are served from the hot map and never consult the cache — so
//!    a written account can never be served stale. When the hot entry is finally
//!    evicted (post-flush, once durable), `mark_durable_and_evict` re-seeds the
//!    cache directly with that durable value (the warm hand-off): a durable hot
//!    entry is byte-identical to `base.get`, so this spares the next reader the
//!    guaranteed miss + mmap fault + re-materialize a hot account would otherwise
//!    churn through on its way back into the cache.
//! 2. **Fewer shards.** agave uses 65 536 shards sized to mainnet account counts
//!    across hundreds of threads; bm's replay pool is ~10–30 threads, so a
//!    smaller power-of-two suffices for the same low contention. Shard count is
//!    a contention knob, not protocol.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use rand::rngs::SmallRng;
use rand::seq::IteratorRandom;
use rand::{Rng, SeedableRng};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

/// Number of cache shards (power of two). Far below agave's 65 536 because bm's
/// replay pool is ~10–30 threads, not the hundreds agave serves; see module doc.
const NUM_SHARDS: usize = 1024;
const SHARD_MASK: usize = NUM_SHARDS - 1;

/// Per-account bookkeeping overhead charged against the byte budget, on top of
/// the account's data length — mirrors agave's `CACHE_ENTRY_SIZE` (entry struct
/// + key). An order-of-magnitude estimate; the budget is a soft watermark.
const ENTRY_OVERHEAD: usize = std::mem::size_of::<CacheEntry>() + std::mem::size_of::<Pubkey>();

/// Random sample size for the sampled-LRU evictor (agave default
/// `DEFAULT_READ_ONLY_CACHE_EVICT_SAMPLE_SIZE = 8`).
const EVICT_SAMPLE_SIZE: usize = 8;

struct CacheEntry {
    account: AccountSharedData,
    modification_slot: Slot,
    /// ns since cache start; the LRU key for sampled eviction.
    last_update_time: AtomicU64,
}

struct Inner {
    shards: Vec<Mutex<HashMap<Pubkey, CacheEntry>>>,
    data_size: AtomicUsize,
    /// Evict down to `lo` once `data_size` exceeds `hi` (hysteresis, as agave).
    max_data_size_lo: usize,
    max_data_size_hi: usize,
    timer: Instant,
    hits: AtomicU64,
    misses: AtomicU64,
    evicts: AtomicU64,
}

pub struct ReadCache {
    inner: Arc<Inner>,
    exit: Arc<AtomicBool>,
    evictor: Option<JoinHandle<()>>,
}

/// Read-cache counters accumulated since the last [`ReadCache::take_stats`].
#[derive(Default)]
pub struct ReadCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evicts: u64,
}

impl Inner {
    fn shard(&self, pubkey: &Pubkey) -> &Mutex<HashMap<Pubkey, CacheEntry>> {
        // Top bytes of a pubkey are well-distributed (it's a hash/ed25519 key).
        let idx = usize::from(pubkey.as_ref()[0]) << 8 | usize::from(pubkey.as_ref()[1]);
        &self.shards[idx & SHARD_MASK]
    }

    fn timestamp(&self) -> u64 {
        self.timer.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    }
}

fn account_size(account: &AccountSharedData) -> usize {
    ENTRY_OVERHEAD + account.data().len()
}

impl ReadCache {
    /// Build a cache with a `max_bytes` byte budget (the hi watermark), spawning
    /// the background evictor. `max_bytes == 0` disables caching entirely (the
    /// A/B baseline) — callers use `Option<ReadCache>` for that.
    pub fn new(max_bytes: usize) -> Self {
        let max_data_size_hi = max_bytes;
        // ~3% hysteresis, matching agave's 3.0 GB lo / 3.1 GB hi gap.
        let max_data_size_lo = max_bytes - max_bytes / 32;
        let mut shards = Vec::with_capacity(NUM_SHARDS);
        for _ in 0..NUM_SHARDS {
            shards.push(Mutex::new(HashMap::new()));
        }
        let inner = Arc::new(Inner {
            shards,
            data_size: AtomicUsize::new(0),
            max_data_size_lo,
            max_data_size_hi,
            timer: Instant::now(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evicts: AtomicU64::new(0),
        });
        let exit = Arc::new(AtomicBool::new(false));
        let evictor = spawn_evictor(inner.clone(), exit.clone());
        Self {
            inner,
            exit,
            evictor: Some(evictor),
        }
    }

    /// Look up `pubkey`. On a hit, refresh its LRU timestamp and return an
    /// Arc-clone of the account (no re-deserialize); on a miss, return `None`.
    pub fn load(&self, pubkey: &Pubkey) -> Option<(AccountSharedData, Slot)> {
        let shard = self.inner.shard(pubkey).lock().unwrap();
        match shard.get(pubkey) {
            Some(entry) => {
                entry
                    .last_update_time
                    .store(self.inner.timestamp(), Ordering::Relaxed);
                let account = entry.account.clone();
                let modification_slot = entry.modification_slot;
                drop(shard);
                self.inner.hits.fetch_add(1, Ordering::Relaxed);
                Some((account, modification_slot))
            }
            None => {
                drop(shard);
                self.inner.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Populate (or refresh) `pubkey`'s cached value, updating the byte budget.
    pub fn store(&self, pubkey: Pubkey, account: AccountSharedData, modification_slot: Slot) {
        let new_size = account_size(&account);
        let ts = self.inner.timestamp();
        let mut shard = self.inner.shard(&pubkey).lock().unwrap();
        // Single hash lookup (agave uses the entry API the same way,
        // read_only_accounts_cache.rs:206-219): the returned old entry gives the
        // size delta, and its Arc drop happens after the guard is released.
        let old = shard.insert(
            pubkey,
            CacheEntry {
                account,
                modification_slot,
                last_update_time: AtomicU64::new(ts),
            },
        );
        drop(shard);
        let old_size = old.map(|e| account_size(&e.account));
        match old_size {
            Some(old) => {
                // Net delta; avoids underflow on the AtomicUsize.
                if new_size >= old {
                    self.inner
                        .data_size
                        .fetch_add(new_size - old, Ordering::Relaxed);
                } else {
                    self.inner
                        .data_size
                        .fetch_sub(old - new_size, Ordering::Relaxed);
                }
            }
            None => {
                self.inner.data_size.fetch_add(new_size, Ordering::Relaxed);
            }
        }
    }

    /// Invalidate `pubkey` (called when an account is written). Idempotent.
    pub fn remove(&self, pubkey: &Pubkey) {
        let mut shard = self.inner.shard(pubkey).lock().unwrap();
        if let Some(entry) = shard.remove(pubkey) {
            drop(shard);
            self.inner
                .data_size
                .fetch_sub(account_size(&entry.account), Ordering::Relaxed);
        }
    }

    /// Swap the counters to 0 and return the delta since the last call.
    pub fn take_stats(&self) -> ReadCacheStats {
        ReadCacheStats {
            hits: self.inner.hits.swap(0, Ordering::Relaxed),
            misses: self.inner.misses.swap(0, Ordering::Relaxed),
            evicts: self.inner.evicts.swap(0, Ordering::Relaxed),
        }
    }
}

impl Drop for ReadCache {
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Relaxed);
        if let Some(handle) = self.evictor.take() {
            let _ = handle.join();
        }
    }
}

/// Background evictor: every 100 ms, if over the hi watermark, sampled-LRU-evict
/// down to the lo watermark — agave `read_only_accounts_cache.rs:287-420`.
fn spawn_evictor(inner: Arc<Inner>, exit: Arc<AtomicBool>) -> JoinHandle<()> {
    Builder::new()
        .name("bmReadCacheEvict".into())
        .spawn(move || {
            let mut rng = SmallRng::from_os_rng();
            loop {
                if exit.load(Ordering::Relaxed) {
                    break;
                }
                // 100 ms ≈ 4× per slot — plenty, and keeps eviction off the
                // hot load/store path (agave's reasoning verbatim).
                std::thread::sleep(Duration::from_millis(100));
                if inner.data_size.load(Ordering::Relaxed) <= inner.max_data_size_hi {
                    continue;
                }
                evict(&inner, &mut rng);
            }
        })
        .expect("spawn read-cache evictor")
}

/// Evict by sampled-LRU until `data_size <= max_data_size_lo`: repeatedly sample
/// `EVICT_SAMPLE_SIZE` entries from random shards and drop the
/// least-recently-used. Mirrors agave's `evict`, with an emptiness guard so a
/// misconfigured (too-small) cache can't spin forever.
fn evict(inner: &Inner, rng: &mut SmallRng) {
    while inner.data_size.load(Ordering::Relaxed) > inner.max_data_size_lo {
        let mut victim: Option<(usize, Pubkey)> = None;
        let mut min_update = u64::MAX;
        let mut sampled = 0usize;
        // Sample across a few random shards to approximate global LRU.
        for _ in 0..EVICT_SAMPLE_SIZE {
            let shard_idx = rng.random_range(0..NUM_SHARDS);
            let shard = inner.shards[shard_idx].lock().unwrap();
            if let Some((key, entry)) = shard.iter().choose(rng) {
                sampled += 1;
                let t = entry.last_update_time.load(Ordering::Relaxed);
                if t < min_update {
                    min_update = t;
                    victim = Some((shard_idx, *key));
                }
            }
        }
        if sampled == 0 {
            // Cache emptied out from under us; nothing to evict.
            break;
        }
        if let Some((shard_idx, key)) = victim {
            let mut shard = inner.shards[shard_idx].lock().unwrap();
            if let Some(entry) = shard.remove(&key) {
                drop(shard);
                inner
                    .data_size
                    .fetch_sub(account_size(&entry.account), Ordering::Relaxed);
                inner.evicts.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(lamports: u64, data: &[u8]) -> AccountSharedData {
        let mut a = AccountSharedData::new(lamports, data.len(), &Pubkey::new_unique());
        a.set_data_from_slice(data);
        a
    }

    #[test]
    fn load_after_store_hits_then_remove_invalidates() {
        let cache = ReadCache::new(1 << 20);
        let pk = Pubkey::new_unique();
        assert!(cache.load(&pk).is_none());
        cache.store(pk, account(10, b"hello"), 42);
        let (got, slot) = cache.load(&pk).expect("hit after store");
        assert_eq!(slot, 42);
        assert_eq!(got.lamports(), 10);
        assert_eq!(got.data(), b"hello");
        cache.remove(&pk);
        assert!(cache.load(&pk).is_none(), "removed entry must miss");
        let stats = cache.take_stats();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 2);
    }

    #[test]
    fn store_overwrite_tracks_size_delta() {
        let cache = ReadCache::new(1 << 20);
        let pk = Pubkey::new_unique();
        cache.store(pk, account(1, b"short"), 1);
        let size_short = cache.inner.data_size.load(Ordering::Relaxed);
        cache.store(pk, account(1, b"a much longer payload"), 2);
        let size_long = cache.inner.data_size.load(Ordering::Relaxed);
        assert!(size_long > size_short, "overwrite must grow the budget");
        cache.remove(&pk);
        assert_eq!(cache.inner.data_size.load(Ordering::Relaxed), 0);
    }
}
