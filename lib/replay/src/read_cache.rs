//! Base-store read cache — bm's analog of agave's `ReadOnlyAccountsCache`
//! (`accounts-db/src/read_only_accounts_cache.rs`, Agave pin
//! selected by Cargo.toml).
//!
//! agave caches account reads so a hot account (read by many transactions across
//! many entries) avoids repeated deserialization while cached; a hit is an
//! `Arc<Vec<u8>>` clone (`AccountSharedData` data is `Arc`-backed). Without it,
//! bm re-reads the mmap base + re-allocates the account on every base miss
//! (`overlay::account_from_view`), pure repeated CPU even at `%iowait = 0`.
//!
//! This adapts agave's mechanism — a sharded concurrent map, a
//! byte-budget with lo/hi watermarks, and a background **sampled-LRU** evictor
//! (pinned source: `load`, `store_with_timestamp`, `spawn_evictor`, `evict`).
//! The implementation is not verbatim; local adaptations include:
//!
//! 1. **Keyed by pubkey only, invalidated on staging, re-seeded after flush.**
//!    Agave also keys its map by pubkey, but stores a slot in each entry and
//!    `load(pubkey, slot)` requires an exact slot match. bm returns the stored
//!    modification slot without a requested-slot check. Its durable store is
//!    single-version (base plus delta), and rooted unflushed writes in the
//!    overlay hot map shadow it, so the cache holds durable values. It is
//!    invalidated the instant an account is staged (`stage_commit_inner`,
//!    including `commit_observer_bank`); until its hot entry is removed,
//!    overlay reads resolve there before the cache. Pinned historical readers
//!    resolve saved preimages first. After a successful durable flush,
//!    `complete_flush` removes the corresponding hot entry and re-seeds the
//!    cache directly with that durable value (the warm hand-off): a durable hot
//!    entry is byte-identical to the durable store value. While it stays cached,
//!    the next reader avoids rematerialization and any associated mmap faults.
//! 2. **Map/sharding.** Agave uses an AHash DashMap with configurable shards
//!    (65,536 by default in `accounts_db.rs`); bm uses 1,024 mutex HashMaps,
//!    choosing a shard from the first two pubkey bytes. Equal contention is
//!    not established by source similarity.
//! 3. **Eviction cadence/sampling.** bm sleeps 100 ms; pinned Agave waits up to
//!    10 ms with a shutdown-wake condvar. bm tries eight random shards, at most
//!    one entry each, and stops a pass on an empty sample. Agave keeps sampling
//!    until it collects its configured sample size. Zero evictions does not
//!    prove occupancy was below the high watermark; inspect accounted bytes.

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

/// Local shard count (power of two); see module doc for the Agave adaptation.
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
    /// Cleared by the first real load; contains() is only a preparation hint.
    prefetched_unused: bool,
}

fn prefetch_event(event: &'static str) {
    if crate::wait_metrics::enabled() {
        metrics::counter!("bm_replay_account_prefetch_cache_total", "event" => event).increment(1);
    }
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

/// Counter deltas since [`ReadCache::take_stats`], plus current accounted bytes.
#[derive(Default)]
pub struct ReadCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evicts: u64,
    /// Data lengths plus entry/key overhead, loaded without resetting. This is
    /// existing soft-watermark accounting, not exact allocated memory. Concurrent
    /// map mutations and accounting updates are not one atomic snapshot.
    pub data_size: u64,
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
        // Local ~3% hysteresis; Agave accepts independently configured lo/hi.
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
        let mut shard = self.inner.shard(pubkey).lock().unwrap();
        match shard.get_mut(pubkey) {
            Some(entry) => {
                entry
                    .last_update_time
                    .store(self.inner.timestamp(), Ordering::Relaxed);
                let account = entry.account.clone();
                let modification_slot = entry.modification_slot;
                let first_use = std::mem::take(&mut entry.prefetched_unused);
                drop(shard);
                if first_use {
                    prefetch_event("used");
                }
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

    /// A preparation hint only: does not refresh LRU state or report a demand hit.
    pub(crate) fn contains(&self, pubkey: &Pubkey) -> bool {
        self.inner
            .shard(pubkey)
            .lock()
            .unwrap()
            .contains_key(pubkey)
    }

    /// Populate (or refresh) `pubkey`'s cached value, updating the byte budget.
    pub fn store(&self, pubkey: Pubkey, account: AccountSharedData, modification_slot: Slot) {
        self.store_inner(pubkey, account, modification_slot, false);
    }

    pub(crate) fn store_prefetched(
        &self,
        pubkey: Pubkey,
        account: AccountSharedData,
        modification_slot: Slot,
    ) {
        self.store_inner(
            pubkey,
            account,
            modification_slot,
            crate::wait_metrics::enabled(),
        );
    }

    fn store_inner(
        &self,
        pubkey: Pubkey,
        account: AccountSharedData,
        modification_slot: Slot,
        prefetched: bool,
    ) {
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
                prefetched_unused: prefetched,
            },
        );
        let old_size = old.as_ref().map(|e| account_size(&e.account));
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
        // Publish under the shard lock: removal/replacement must not subtract
        // an insertion charge before it exists. Destroy displaced data outside.
        drop(shard);
        if old.as_ref().is_some_and(|entry| entry.prefetched_unused) {
            prefetch_event("replaced_unused");
        }
        if prefetched {
            prefetch_event("installed");
        }
        drop(old);
    }

    /// Invalidate `pubkey` (called when an account is written). Idempotent.
    pub fn remove(&self, pubkey: &Pubkey) {
        let mut shard = self.inner.shard(pubkey).lock().unwrap();
        if let Some(entry) = shard.remove(pubkey) {
            self.inner
                .data_size
                .fetch_sub(account_size(&entry.account), Ordering::Relaxed);
            drop(shard);
            if entry.prefetched_unused {
                prefetch_event("invalidated_unused");
            }
        }
    }

    /// Swap counters to 0; load current occupancy without resetting it.
    pub fn take_stats(&self) -> ReadCacheStats {
        ReadCacheStats {
            hits: self.inner.hits.swap(0, Ordering::Relaxed),
            misses: self.inner.misses.swap(0, Ordering::Relaxed),
            evicts: self.inner.evicts.swap(0, Ordering::Relaxed),
            data_size: self.inner.data_size.load(Ordering::Relaxed) as u64,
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
/// down to the lo watermark. Pinned Agave uses a 10 ms condvar wait.
fn spawn_evictor(inner: Arc<Inner>, exit: Arc<AtomicBool>) -> JoinHandle<()> {
    Builder::new()
        .name("bmReadCacheEvict".into())
        .spawn(move || {
            let mut rng = SmallRng::from_os_rng();
            loop {
                if exit.load(Ordering::Relaxed) {
                    break;
                }
                // Local polling cadence; eviction remains off the load/store path.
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
/// least-recently-used sampled entry. Unlike Agave, an empty sample ends this
/// pass even if unsampled shards still contain entries.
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
            // No candidate in these shards; the cache need not be empty.
            break;
        }
        if let Some((shard_idx, key)) = victim {
            let mut shard = inner.shards[shard_idx].lock().unwrap();
            if let Some(entry) = shard.remove(&key) {
                inner
                    .data_size
                    .fetch_sub(account_size(&entry.account), Ordering::Relaxed);
                inner.evicts.fetch_add(1, Ordering::Relaxed);
                drop(shard);
                if entry.prefetched_unused {
                    prefetch_event("evicted_unused");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefetch_provenance_counts_first_use_and_distinct_unused_outcomes() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let mut cache = ReadCache::new(1);
            cache.exit.store(true, Ordering::Relaxed);
            cache.evictor.take().unwrap().join().unwrap();
            let key = Pubkey::new_unique();
            cache.store_prefetched(key, account(7, b"x"), 1);
            assert!(cache.contains(&key));
            cache.load(&key).unwrap();
            cache.load(&key).unwrap();
            cache.remove(&key);
            cache.store_prefetched(key, account(7, b"x"), 1);
            cache.store(key, account(8, b"y"), 2);
            cache.store_prefetched(key, account(7, b"x"), 1);
            cache.remove(&key);
            // Put the eviction victim in the first deterministically sampled shard.
            let mut rng = SmallRng::seed_from_u64(17);
            let shard: usize = rng.clone().random_range(0..NUM_SHARDS);
            let mut bytes = [0; 32];
            bytes[..2].copy_from_slice(&(shard as u16).to_be_bytes());
            cache.store_prefetched(Pubkey::new_from_array(bytes), account(7, b"x"), 1);
            evict(&cache.inner, &mut rng);
            assert_eq!(cache.take_stats().data_size, 0);
        });
        let text = collector.render();
        if !crate::wait_metrics::enabled() {
            assert!(
                !text.contains("bm_replay_account_prefetch_cache_total"),
                "{text}"
            );
            return;
        }
        for (event, count) in [
            ("installed", 4),
            ("used", 1),
            ("replaced_unused", 1),
            ("invalidated_unused", 1),
            ("evicted_unused", 1),
        ] {
            assert!(
                text.contains(&format!(
                    "bm_replay_account_prefetch_cache_total{{event=\"{event}\"}} {count}\n"
                )),
                "{text}"
            );
        }
    }

    #[test]
    fn concurrent_replacement_and_removal_publish_accounting_under_shard_lock() {
        let mut cache = ReadCache::new(1 << 20);
        cache.exit.store(true, Ordering::Relaxed);
        cache.evictor.take().unwrap().join().unwrap();
        let key = Pubkey::new_unique();
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let cache = &cache;
                scope.spawn(move || {
                    for i in 0..2000 {
                        match (i + worker) % 3 {
                            0 => cache.store(key, account(7, b"short"), 77),
                            1 => cache.store(key, account(7, b"longer payload"), 77),
                            _ => cache.remove(&key),
                        }
                        // All mutations in this fixture use this one shard.
                        // Check intermediate publication, not just the final sum:
                        // unsigned add/sub can wrap and still end at zero.
                        let shard = cache.inner.shard(&key).lock().unwrap();
                        let expected = shard.get(&key).map_or(0, |e| account_size(&e.account));
                        assert_eq!(cache.inner.data_size.load(Ordering::Relaxed), expected);
                    }
                });
            }
        });
        cache.remove(&key);
        assert_eq!(cache.take_stats().data_size, 0);
    }

    #[test]
    fn positive_entries_evict_with_exact_accounting() {
        let mut cache = ReadCache::new(ENTRY_OVERHEAD * 32);
        cache.exit.store(true, Ordering::Relaxed);
        cache.evictor.take().unwrap().join().unwrap();
        // Populate every shard so the sampled evictor finds candidates.
        for i in 0..NUM_SHARDS {
            let mut bytes = [0; 32];
            bytes[..2].copy_from_slice(&(i as u16).to_be_bytes());
            cache.store(Pubkey::new_from_array(bytes), account(7, b"payload"), 77);
        }
        let mut rng = SmallRng::seed_from_u64(123);
        for _ in 0..1000 {
            evict(&cache.inner, &mut rng);
        }
        let stats = cache.take_stats();
        assert!(stats.evicts > 0);
        assert!(stats.data_size <= cache.inner.max_data_size_lo as u64);
        let expected: usize = cache
            .inner
            .shards
            .iter()
            .map(|s| {
                s.lock()
                    .unwrap()
                    .values()
                    .map(|e| account_size(&e.account))
                    .sum::<usize>()
            })
            .sum();
        assert_eq!(stats.data_size, expected as u64);
    }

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
        let size_short = cache.take_stats().data_size;
        assert_eq!(size_short, (ENTRY_OVERHEAD + b"short".len()) as u64);
        cache.store(pk, account(1, b"a much longer payload"), 2);
        let size_long = cache.take_stats().data_size;
        assert_eq!(
            size_long,
            (ENTRY_OVERHEAD + b"a much longer payload".len()) as u64
        );
        assert!(size_long > size_short);
        assert!(cache.load(&pk).is_some());
        assert!(cache.load(&Pubkey::new_unique()).is_none());
        let stats = cache.take_stats();
        assert_eq!((stats.hits, stats.misses, stats.evicts), (1, 1, 0));
        let reset = cache.take_stats();
        assert_eq!((reset.hits, reset.misses, reset.evicts), (0, 0, 0));
        assert_eq!(reset.data_size, size_long, "occupancy must not reset");
        cache.store(pk, account(1, b"short"), 3);
        assert_eq!(cache.take_stats().data_size, size_short);
        let second = Pubkey::new_unique();
        cache.store(second, account(1, b""), 3);
        assert_eq!(
            cache.take_stats().data_size,
            size_short + ENTRY_OVERHEAD as u64
        );
        cache.remove(&pk);
        assert_eq!(cache.take_stats().data_size, ENTRY_OVERHEAD as u64);
        cache.remove(&pk); // idempotent removal does not subtract twice
        assert_eq!(cache.take_stats().data_size, ENTRY_OVERHEAD as u64);
        cache.remove(&second);
        assert_eq!(cache.take_stats().data_size, 0);
    }
}
