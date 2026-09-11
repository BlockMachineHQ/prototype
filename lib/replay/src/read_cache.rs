//! Base-store read cache — bm's analog of agave's `ReadOnlyAccountsCache`
//! (`accounts-db/src/read_only_accounts_cache.rs`, Agave pin
//! `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`).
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
    /// None is authoritative current durable absence, with no invented slot.
    value: Option<(AccountSharedData, Slot)>,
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
    negative_hits: AtomicU64,
    negative_refills: AtomicU64,
    durable_not_found: AtomicU64,
}

pub struct ReadCache {
    inner: Arc<Inner>,
    exit: Arc<AtomicBool>,
    evictor: Option<JoinHandle<()>>,
    /// Exactly BM_CACHE_ABSENCE=1, sampled once at construction.
    cache_absence: bool,
}

/// Keeps both in-flight capacity and the shard until publication. Required
/// readers arriving after admission reuse the fill rather than copy it again.
pub(crate) struct FillReservation<'a> {
    cache: &'a ReadCache,
    shard: std::sync::MutexGuard<'a, HashMap<Pubkey, CacheEntry>>,
    key: Pubkey,
    bytes: usize,
}

impl FillReservation<'_> {
    pub(crate) fn publish(mut self, value: Option<(AccountSharedData, Slot)>) {
        if value.is_none() && !self.cache.cache_absence {
            return;
        }
        let actual = account_size(&value);
        assert!(actual <= self.bytes);
        let negative = value.is_none();
        self.shard.insert(
            self.key,
            CacheEntry {
                value,
                last_update_time: AtomicU64::new(self.cache.inner.timestamp()),
            },
        );
        self.cache
            .inner
            .data_size
            .fetch_sub(self.bytes - actual, Ordering::AcqRel);
        self.bytes = 0;
        if negative {
            self.cache
                .inner
                .negative_refills
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Drop for FillReservation<'_> {
    fn drop(&mut self) {
        self.cache
            .inner
            .data_size
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Counter deltas since [`ReadCache::take_stats`], plus current accounted bytes.
#[derive(Default)]
pub struct ReadCacheStats {
    /// Entry hits, including cached absence (which returns no account).
    pub hits: u64,
    /// No cache entry; a durable absent result is still a miss on first read.
    pub misses: u64,
    pub evicts: u64,
    /// Subset of hits returning cached None. All three diagnostics are zero
    /// when disabled; independently drained atomics are not a coherent snapshot.
    pub negative_hits: u64,
    /// Stores of None, including concurrent same-key replacements; not uniques.
    pub negative_refills: u64,
    /// Successful durable None results, including non-refilling stage preflight.
    /// Excludes errors, hot tombstones, historical preimages and scratch/frozen.
    pub durable_not_found: u64,
    pub absence_enabled: bool,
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

fn account_size(value: &Option<(AccountSharedData, Slot)>) -> usize {
    ENTRY_OVERHEAD
        + value
            .as_ref()
            .map_or(0, |(account, _)| account.data().len())
}

impl ReadCache {
    /// Nonblocking selection hint only: no account clone, allocation, LRU touch,
    /// or backing read. Cached absence counts as present. Busy/poisoned shards
    /// decline optional work without recovering poison.
    pub(crate) fn prefetch_miss_hint(&self, key: &Pubkey) -> bool {
        self.inner
            .shard(key)
            .try_lock()
            .is_ok_and(|shard| !shard.contains_key(key))
    }

    /// Optional admission never recovers poisoned state. Ok(None) is a hit;
    /// Err is refusal. Neither allocates or reads durable data.
    pub(crate) fn reserve_fill(
        &self,
        key: Pubkey,
        payload_cap: usize,
    ) -> Result<Option<FillReservation<'_>>, ()> {
        let shard = self.inner.shard(&key).lock().map_err(|_| ())?;
        if shard.contains_key(&key) {
            return Ok(None);
        }
        let bytes = ENTRY_OVERHEAD.checked_add(payload_cap).ok_or(())?;
        self.inner
            .data_size
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|&next| next <= self.inner.max_data_size_hi)
            })
            .map_err(|_| ())?;
        Ok(Some(FillReservation {
            cache: self,
            shard,
            key,
            bytes,
        }))
    }

    /// Build a cache with a `max_bytes` byte budget (the hi watermark), spawning
    /// the background evictor. `max_bytes == 0` disables caching entirely (the
    /// A/B baseline) — callers use `Option<ReadCache>` for that.
    pub fn new(max_bytes: usize) -> Self {
        let cache_absence = absence_enabled(std::env::var("BM_CACHE_ABSENCE").ok().as_deref());
        tracing::info!(
            cache_absence,
            max_bytes,
            negative_entry_bytes = ENTRY_OVERHEAD,
            "base read cache configured (soft byte budget)"
        );
        Self::with_mode(max_bytes, cache_absence)
    }

    fn with_mode(max_bytes: usize, cache_absence: bool) -> Self {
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
            negative_hits: AtomicU64::new(0),
            negative_refills: AtomicU64::new(0),
            durable_not_found: AtomicU64::new(0),
        });
        let exit = Arc::new(AtomicBool::new(false));
        let evictor = spawn_evictor(inner.clone(), exit.clone());
        Self {
            inner,
            exit,
            evictor: Some(evictor),
            cache_absence,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_negative_entries(max_bytes: usize) -> Self {
        Self::with_mode(max_bytes, true)
    }

    #[cfg(test)]
    pub(crate) fn positive_only(max_bytes: usize) -> Self {
        Self::with_mode(max_bytes, false)
    }

    /// Observation only; does not cache and never guesses an absence slot.
    pub fn record_durable_not_found(&self) {
        if self.cache_absence {
            self.inner.durable_not_found.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Look up `pubkey`. On a hit, refresh its LRU timestamp and return an
    /// Arc-clone of the account (no re-deserialize). Outer None is a cache miss;
    /// Some(None) is a negative hit. Both kinds of entry use the same eviction.
    pub fn load(&self, pubkey: &Pubkey) -> Option<Option<(AccountSharedData, Slot)>> {
        let shard = self.inner.shard(pubkey).lock().unwrap();
        match shard.get(pubkey) {
            Some(entry) => {
                entry
                    .last_update_time
                    .store(self.inner.timestamp(), Ordering::Relaxed);
                let value = entry.value.clone();
                drop(shard);
                self.inner.hits.fetch_add(1, Ordering::Relaxed);
                if value.is_none() {
                    self.inner.negative_hits.fetch_add(1, Ordering::Relaxed);
                }
                Some(value)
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
        self.store_value(pubkey, Some((account, modification_slot)));
    }

    /// Caller holds the overlay hot guard through durable read and refill.
    /// Historical preimages and local frozen tombstones must never enter here.
    pub fn store_value(&self, pubkey: Pubkey, value: Option<(AccountSharedData, Slot)>) {
        if value.is_none() && !self.cache_absence {
            return;
        }
        let new_size = account_size(&value);
        let negative = value.is_none();
        let ts = self.inner.timestamp();
        let mut shard = self.inner.shard(&pubkey).lock().unwrap();
        // Single hash lookup (agave uses the entry API the same way,
        // read_only_accounts_cache.rs:206-219): the returned old entry gives the
        // size delta, and its Arc drop happens after the guard is released.
        let old = shard.insert(
            pubkey,
            CacheEntry {
                value,
                last_update_time: AtomicU64::new(ts),
            },
        );
        let old_size = old.as_ref().map(|e| account_size(&e.value));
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
        // Account under the shard lock: a concurrent remove/replacement must
        // not subtract a charge that has not yet been published.
        drop(shard);
        drop(old);
        if negative {
            self.inner.negative_refills.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Invalidate `pubkey` (called when an account is written). Idempotent.
    pub fn remove(&self, pubkey: &Pubkey) {
        let mut shard = self.inner.shard(pubkey).lock().unwrap();
        if let Some(entry) = shard.remove(pubkey) {
            self.inner
                .data_size
                .fetch_sub(account_size(&entry.value), Ordering::Relaxed);
            drop(shard);
        }
    }

    /// Swap counters to 0; load current occupancy without resetting it.
    pub fn take_stats(&self) -> ReadCacheStats {
        ReadCacheStats {
            hits: self.inner.hits.swap(0, Ordering::Relaxed),
            misses: self.inner.misses.swap(0, Ordering::Relaxed),
            evicts: self.inner.evicts.swap(0, Ordering::Relaxed),
            negative_hits: self.inner.negative_hits.swap(0, Ordering::Relaxed),
            negative_refills: self.inner.negative_refills.swap(0, Ordering::Relaxed),
            durable_not_found: self.inner.durable_not_found.swap(0, Ordering::Relaxed),
            absence_enabled: self.cache_absence,
            data_size: self.inner.data_size.load(Ordering::Relaxed) as u64,
        }
    }
}

fn absence_enabled(value: Option<&str>) -> bool {
    value == Some("1")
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
                    .fetch_sub(account_size(&entry.value), Ordering::Relaxed);
                inner.evicts.fetch_add(1, Ordering::Relaxed);
                drop(shard);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_fill_charges_inflight_transfers_and_refunds() {
        let cache = ReadCache::positive_only(ENTRY_OVERHEAD + 4096);
        let key = Pubkey::new_unique();
        let fill = cache.reserve_fill(key, 4096).unwrap().unwrap();
        assert_eq!(cache.take_stats().data_size as usize, ENTRY_OVERHEAD + 4096);
        let mut other = key.to_bytes();
        other[1] ^= 1; // another shard, so this checks capacity rather than locking
        assert!(
            cache
                .reserve_fill(Pubkey::new_from_array(other), 1)
                .is_err()
        );
        drop(fill);
        assert_eq!(cache.take_stats().data_size, 0);
        let value = AccountSharedData::new(3, 123, &Pubkey::new_unique());
        cache
            .reserve_fill(key, 4096)
            .unwrap()
            .unwrap()
            .publish(Some((value.clone(), 9)));
        assert_eq!(cache.take_stats().data_size as usize, ENTRY_OVERHEAD + 123);
        assert!(cache.reserve_fill(key, 4096).unwrap().is_none());
        assert_eq!(cache.load(&key), Some(Some((value, 9))));
        cache.remove(&key);
        assert_eq!(cache.take_stats().data_size, 0);
        cache
            .reserve_fill(key, 4096)
            .unwrap()
            .unwrap()
            .publish(None);
        assert_eq!(cache.take_stats().data_size, 0);
        assert!(cache.reserve_fill(key, usize::MAX).is_err());
    }

    #[test]
    fn optional_fill_does_not_clear_poison() {
        let cache = ReadCache::positive_only(4096);
        let key = Pubkey::new_unique();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = cache.inner.shard(&key).lock().unwrap();
            panic!("poison fixture");
        }));
        assert!(cache.reserve_fill(key, 0).is_err());
        assert!(!cache.prefetch_miss_hint(&key));
        assert!(cache.inner.shard(&key).is_poisoned());
        assert_eq!(cache.take_stats().data_size, 0);
    }

    #[test]
    fn prefetch_probe_is_membership_only_and_nonblocking() {
        let cache = ReadCache::with_negative_entries(1 << 20);
        let key = Pubkey::new_unique();
        assert!(cache.prefetch_miss_hint(&key));
        {
            let _guard = cache.inner.shard(&key).lock().unwrap();
            assert!(!cache.prefetch_miss_hint(&key));
        }
        cache.store_value(key, None);
        assert!(!cache.prefetch_miss_hint(&key));
        cache.store(key, AccountSharedData::new(1, 4096, &key), 100);
        let shard = cache.inner.shard(&key).lock().unwrap();
        let timestamp = shard
            .get(&key)
            .unwrap()
            .last_update_time
            .load(Ordering::Relaxed);
        drop(shard);
        assert!(!cache.prefetch_miss_hint(&key));
        assert_eq!(
            cache
                .inner
                .shard(&key)
                .lock()
                .unwrap()
                .get(&key)
                .unwrap()
                .last_update_time
                .load(Ordering::Relaxed),
            timestamp
        );
        let stats = cache.take_stats();
        assert_eq!((stats.hits, stats.misses, stats.negative_hits), (0, 0, 0));
    }
    #[test]
    fn absence_opt_in_is_exact_and_defaults_off() {
        for value in [
            None,
            Some(""),
            Some("0"),
            Some("true"),
            Some("01"),
            Some(" 1"),
            Some("1\n"),
        ] {
            assert!(!absence_enabled(value));
        }
        assert!(absence_enabled(Some("1")));
        let cache = ReadCache::positive_only(1 << 20);
        let key = Pubkey::new_unique();
        cache.record_durable_not_found();
        cache.store_value(key, None);
        assert!(cache.load(&key).is_none());
        let stats = cache.take_stats();
        assert!(!stats.absence_enabled);
        assert_eq!(
            (
                stats.negative_hits,
                stats.negative_refills,
                stats.durable_not_found,
                stats.data_size
            ),
            (0, 0, 0, 0)
        );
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
        let (got, slot) = cache.load(&pk).expect("hit after store").unwrap();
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

    #[test]
    fn negative_entries_charge_metadata_replace_and_evict() {
        let mut cache = ReadCache::with_negative_entries(ENTRY_OVERHEAD * 32);
        // Drive eviction synchronously below for deterministic occupancy checks.
        cache.exit.store(true, Ordering::Relaxed);
        cache.evictor.take().unwrap().join().unwrap();
        let key = Pubkey::new_unique();
        cache.store_value(key, None);
        assert_eq!(cache.load(&key), Some(None));
        assert_eq!(cache.take_stats().data_size, ENTRY_OVERHEAD as u64);
        cache.store(key, account(1, b"positive"), 9);
        assert_eq!(cache.take_stats().data_size, (ENTRY_OVERHEAD + 8) as u64);
        cache.store_value(key, None);
        assert_eq!(cache.take_stats().data_size, ENTRY_OVERHEAD as u64);
        cache.remove(&key);
        assert_eq!(cache.take_stats().data_size, 0);
        // Occupy every shard so the unchanged sampled evictor finds candidates.
        for i in 0..NUM_SHARDS {
            let mut bytes = [0; 32];
            bytes[..2].copy_from_slice(&(i as u16).to_be_bytes());
            cache.store_value(Pubkey::new_from_array(bytes), None);
        }
        let mut rng = SmallRng::seed_from_u64(123);
        for _ in 0..1000 {
            evict(&cache.inner, &mut rng);
        }
        let stats = cache.take_stats();
        assert!(stats.evicts > 0);
        assert!(stats.data_size <= cache.inner.max_data_size_lo as u64);
        let entries: usize = cache
            .inner
            .shards
            .iter()
            .map(|s| s.lock().unwrap().len())
            .sum();
        assert_eq!(stats.data_size, (entries * ENTRY_OVERHEAD) as u64);
    }

    #[test]
    fn concurrent_negative_positive_replacement_and_removal_account_exactly() {
        let cache = ReadCache::with_negative_entries(1 << 20);
        let key = Pubkey::new_unique();
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let cache = &cache;
                scope.spawn(move || {
                    for i in 0..2000 {
                        match (i + worker) % 3 {
                            0 => cache.store_value(key, None),
                            1 => cache.store(key, account(7, b"payload"), 77),
                            _ => cache.remove(&key),
                        }
                        if let Some(Some((value, slot))) = cache.load(&key) {
                            assert_eq!((value.lamports(), slot), (7, 77));
                            assert_eq!(value.data(), b"payload");
                        }
                    }
                });
            }
        });
        cache.remove(&key);
        assert_eq!(cache.take_stats().data_size, 0);
    }
}
