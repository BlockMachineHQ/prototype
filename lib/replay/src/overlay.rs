use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{Builder, JoinHandle};

use ::metrics::counter;
use bm_store::{AccountView, AccountWrite, AccountsStore, Checkpoint, Result as StoreResult};
use crossbeam_channel::{Receiver, Sender};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::metrics::{OVERLAY_ACCOUNTS_WRITTEN, OVERLAY_SLOTS_COMMITTED};
use crate::read_cache::ReadCache;

/// Bound sealed-slot memory while a periodic generation msyncs + serializes the
/// full delta index. Backpressure after 64 slots is preferable to an unbounded
/// account/checkpoint queue that can OOM during a slow checkpoint.
const FLUSH_QUEUE_CAPACITY: usize = 64;

#[derive(Debug, Error)]
pub enum OverlayError {
    #[error(transparent)]
    Store(#[from] bm_store::StoreError),
    #[error("flush worker stopped")]
    FlushStopped,
    #[error("flush worker failed: {0}")]
    FlushFailed(String),
}

type Result<T> = std::result::Result<T, OverlayError>;

#[derive(Clone)]
pub struct OverlayAccount {
    pub account: AccountSharedData,
    pub slot: Slot,
    /// Written to the mutable account-store delta, not necessarily captured by
    /// the latest crash-safe COW generation.
    durable: bool,
}

pub struct OverlayStore {
    inner: Arc<OverlayInner>,
    flush_tx: Sender<FlushRequest>,
}

pub struct OverlayFlushWorker {
    thread: JoinHandle<()>,
    inner: Arc<OverlayInner>,
}

struct OverlayInner {
    base: Arc<AccountsStore>,
    max_hot_accounts: usize,
    writes: RwLock<HotState>,
    /// The current (un-sealed) slot's net write-set, accumulated across every
    /// `stage_commit` (prepare-sysvars + per-entry commits + finalize fees) and
    /// drained into a single `FlushRequest` by `seal_slot`. Slot-granular
    /// flushing is what keeps `bank_slot` on a full-slot boundary and collapses
    /// the ~hundreds of per-entry
    /// commits to one `commit_slot` per slot. Only the single feed thread
    /// touches it.
    pending: Mutex<PendingSlot>,
    /// Fast-path flag for `check_flush_error` (checked per entry commit): the
    /// worker stores the message under `flush_error` FIRST, then sets this.
    flush_failed: AtomicBool,
    flush_error: Mutex<Option<String>>,
    /// W2 base read cache (agave `ReadOnlyAccountsCache`). `None` disables it —
    /// the A/B baseline. Caches durable base-store values, invalidated on write.
    read_cache: Option<ReadCache>,
    /// Phase 0 read-path counters (cumulative; the feed swaps them to 0 at its
    /// log cadence and increments the facade counters by the delta — no
    /// hot-path facade emit). `get_hot`/`get_base` split reads by where they
    /// were served; the base-cache hit/miss/evict split comes from the cache.
    read_stats: ReadStats,
    /// Cumulative `commit_slot` nanoseconds (flush worker), swapped out at the
    /// feed's metrics cadence — no per-flush facade emit on the write path.
    flush_commit_ns: AtomicU64,
    /// Slot-ID threshold for periodic generations. Generation work runs on this
    /// module's flush worker; the bounded queue can add a later sealed suffix.
    checkpoint_interval_slots: Slot,
}

#[derive(Default)]
struct ReadStats {
    get_hot: AtomicU64,
    get_base: AtomicU64,
    /// Durable accounts seeded into the read cache on hot-map eviction (the warm
    /// hand-off). Counted here because the seed originates in eviction code, not
    /// in the cache's own load/miss path.
    base_cache_seed: AtomicU64,
}

/// A snapshot of the overlay read-path counters accumulated since the last
/// [`OverlayStore::take_read_stats`] call.
#[derive(Default)]
pub struct ReadStatsSnapshot {
    pub get_hot: u64,
    pub get_base: u64,
    pub base_cache_hit: u64,
    pub base_cache_miss: u64,
    pub base_cache_evicts: u64,
    pub base_cache_seed: u64,
}

/// Net write-set buffered for the current slot until `seal_slot`. Keyed by
/// pubkey so repeated writes to the same account within a slot telescope to the
/// final value (last-write-wins), matching the single per-slot `commit_slot`.
#[derive(Default)]
struct PendingSlot {
    slot: Option<Slot>,
    actions: HashMap<Pubkey, PendingAction>,
}

enum PendingAction {
    Write(AccountSharedData),
    Delete,
}

struct FlushRequest {
    slot: Slot,
    writes: Vec<(Pubkey, AccountSharedData)>,
    deletes: Vec<Pubkey>,
    /// Resume checkpoint published by the same transactional `commit_slot` as
    /// the slot's accounts. `None` only when bank-hash tracking is off (no
    /// manifest seed) — such a store is not resumable, by design.
    checkpoint: Option<Checkpoint>,
}

#[derive(Clone)]
enum HotEntry {
    Account(OverlayAccount),
    /// A staged delete shadowing the base until its slot flushes (removed by
    /// `mark_durable_and_evict` at that flush, so it never needs a durable
    /// flag — the old one was write-only).
    Deleted {
        slot: Slot,
    },
}

/// The hot map plus its incremental eviction index, mutated together under the
/// one `writes` lock so they can never diverge.
///
/// `durable_order` holds exactly the durable `Account` entries, keyed
/// `(slot, pubkey)` — the same (oldest-slot-first, then pubkey) order the old
/// full sort produced. It is maintained incrementally (insert on durable-mark,
/// remove on overwrite/evict) so eviction pops the oldest in
/// O(evicted · log n). The old form re-SCANNED and re-SORTED the whole ~1M-entry
/// map under the WRITE lock on every over-cap flush — an O(N)-under-hot-lock
/// stall of every handler's account load, the 2026-07-04 anti-pattern class.
/// (Durable `Deleted` tombstones are never indexed: they are removed at their
/// own slot's flush and seed nothing.)
#[derive(Default)]
struct HotState {
    entries: HashMap<Pubkey, HotEntry>,
    durable_order: std::collections::BTreeSet<(Slot, Pubkey)>,
}

impl OverlayStore {
    /// `read_cache_bytes` is the W2 base read-cache byte budget; `0` disables it.
    pub fn spawn(
        base: Arc<AccountsStore>,
        max_hot_accounts: usize,
        read_cache_bytes: usize,
        checkpoint_interval_slots: Slot,
    ) -> (Self, OverlayFlushWorker) {
        assert!(checkpoint_interval_slots > 0);
        let (flush_tx, flush_rx) = crossbeam_channel::bounded(FLUSH_QUEUE_CAPACITY);
        let read_cache = (read_cache_bytes > 0).then(|| ReadCache::new(read_cache_bytes));
        let inner = Arc::new(OverlayInner {
            base,
            max_hot_accounts,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(PendingSlot::default()),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            checkpoint_interval_slots,
        });
        let worker_inner = inner.clone();
        let thread = Builder::new()
            .name("bmReplayFlush".into())
            .spawn(move || run_flush_worker(worker_inner, flush_rx))
            .expect("spawn replay flush worker");

        (
            Self {
                inner: inner.clone(),
                flush_tx,
            },
            OverlayFlushWorker { thread, inner },
        )
    }

    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        if let Some(entry) = self
            .inner
            .writes
            .read()
            .unwrap()
            .entries
            .get(pubkey)
            .cloned()
        {
            self.inner
                .read_stats
                .get_hot
                .fetch_add(1, Ordering::Relaxed);
            return Ok(match entry {
                HotEntry::Account(account) => Some(account),
                HotEntry::Deleted { .. } => None,
            });
        }
        self.inner
            .read_stats
            .get_base
            .fetch_add(1, Ordering::Relaxed);
        // W2: serve a hot account read by many txs from the cache (Arc-clone, no
        // mmap base read + re-parse). The slot is recomputed from the current
        // durable frontier so a cache hit is byte-identical to a fresh base read;
        // only the expensive `account_from_view` deserialize is cached.
        if let Some(cache) = &self.inner.read_cache {
            if let Some(account) = cache.load(pubkey) {
                return Ok(Some(OverlayAccount {
                    account,
                    slot: self.inner.base.bank_slot(),
                    durable: true,
                }));
            }
            return self.inner.base.get(pubkey).map(|view| {
                view.map(|view| {
                    let overlay = account_from_view(view, self.inner.base.bank_slot());
                    cache.store(*pubkey, overlay.account.clone());
                    overlay
                })
            });
        }
        self.inner
            .base
            .get(pubkey)
            .map(|view| view.map(|view| account_from_view(view, self.inner.base.bank_slot())))
    }

    /// Every account currently resolvable through the overlay whose owner is one
    /// of `owners`: the hot write buffer shadows the base store (max-slot wins,
    /// hot deletes excluded). A full walk — used once per epoch by the
    /// epoch-boundary reward + stakes recompute to enumerate stake / vote
    /// accounts, never on the hot path. Runs on the feed thread between slots, so
    /// no stage_commit races it.
    pub fn accounts_by_owner(
        &self,
        owners: &[Pubkey],
    ) -> StoreResult<Vec<(Pubkey, AccountSharedData)>> {
        let owners_set: HashSet<Pubkey> = owners.iter().copied().collect();
        let mut seen: HashSet<Pubkey> = HashSet::new();
        let mut out: Vec<(Pubkey, AccountSharedData)> = Vec::new();
        {
            let hot = self.inner.writes.read().unwrap();
            for (pk, entry) in hot.entries.iter() {
                seen.insert(*pk);
                if let HotEntry::Account(acct) = entry {
                    if owners_set.contains(acct.account.owner()) {
                        out.push((*pk, acct.account.clone()));
                    }
                }
                // HotEntry::Deleted → seen (shadows base), excluded.
            }
        }
        let slot = self.inner.base.bank_slot();
        for (pk, view) in self.inner.base.accounts_by_owner(owners)? {
            if seen.contains(&pk) {
                continue;
            }
            out.push((pk, account_from_view(view, slot).account));
        }
        Ok(out)
    }

    /// Swap the read-path counters to 0 and return the delta since the last
    /// call. Emitted at the feed's log cadence (not per read) so the hot path
    /// stays an atomic add. See [`ReadStats`].
    pub fn take_read_stats(&self) -> ReadStatsSnapshot {
        let s = &self.inner.read_stats;
        let cache = self
            .inner
            .read_cache
            .as_ref()
            .map(|c| c.take_stats())
            .unwrap_or_default();
        ReadStatsSnapshot {
            get_hot: s.get_hot.swap(0, Ordering::Relaxed),
            get_base: s.get_base.swap(0, Ordering::Relaxed),
            base_cache_hit: cache.hits,
            base_cache_miss: cache.misses,
            base_cache_evicts: cache.evicts,
            base_cache_seed: s.base_cache_seed.swap(0, Ordering::Relaxed),
        }
    }

    /// Stage a batch of account writes for `slot` into the hot map
    /// **synchronously** (so intra-slot read-after-write across entries is
    /// immediate) and record them in the per-slot pending buffer. Durability is
    /// deferred to `seal_slot`: nothing is sent to the flush worker here, so a
    /// slot lands as exactly one atomic `commit_slot`. A zero-lamport write is a
    /// delete (the only way an account is removed during replay).
    pub fn stage_commit(&self, slot: Slot, writes: Vec<(Pubkey, AccountSharedData)>) -> Result<()> {
        self.check_flush_error()?;

        let mut pending = self.inner.pending.lock().unwrap();
        match pending.slot {
            None => pending.slot = Some(slot),
            // The feed replays one slot at a time and seals it before preparing
            // the next, so every stage between two seals is for the same slot.
            // Slot-granular durability is the resume-safety boundary — a
            // violation here is a bm bug that must halt, not proceed silently.
            Some(current) => assert_eq!(
                current, slot,
                "stage_commit for slot {slot} while slot {current} is unsealed"
            ),
        }

        let mut hot = self.inner.writes.write().unwrap();
        for (pubkey, account) in writes {
            // W2: invalidate the base read cache the instant an account is
            // written. While its hot entry lives, reads are served from `hot`
            // (which shadows the cache); when the hot entry is later evicted
            // (post-flush, once durable), `mark_durable_and_evict` re-seeds the
            // cache directly with that durable value — the warm hand-off — so the
            // account never faults the mmap base on the way back and can never be
            // served stale.
            if let Some(cache) = &self.inner.read_cache {
                cache.remove(&pubkey);
            }
            let new_entry = if account.lamports() == 0 {
                pending.actions.insert(pubkey, PendingAction::Delete);
                HotEntry::Deleted { slot }
            } else {
                let entry = HotEntry::Account(OverlayAccount {
                    account: account.clone(),
                    slot,
                    durable: false,
                });
                pending
                    .actions
                    .insert(pubkey, PendingAction::Write(account));
                entry
            };
            // A replaced durable Account leaves the eviction index (the new
            // entry is durable=false until its own slot flushes).
            if let Some(HotEntry::Account(old)) = hot.entries.insert(pubkey, new_entry)
                && old.durable
            {
                hot.durable_order.remove(&(old.slot, pubkey));
            }
        }
        Ok(())
    }

    /// Drain the slot's accumulated writes into a single `FlushRequest` —
    /// carrying the resume `checkpoint` in the same atomic `commit_slot` — and
    /// hand it to the flush worker. Always sends (even with no account changes)
    /// so the durable `bank_slot`/`checkpoint_slot` advance to a full-slot
    /// boundary. The flush is fire-and-forget; the worker marks the slot's hot
    /// entries durable + evicts once the batch is committed.
    pub fn seal_slot(&self, slot: Slot, checkpoint: Option<Checkpoint>) -> Result<()> {
        self.check_flush_error()?;

        let mut pending = self.inner.pending.lock().unwrap();
        assert!(
            pending.slot.is_none() || pending.slot == Some(slot),
            "seal_slot({slot}) but pending slot is {:?}",
            pending.slot
        );
        let mut writes = Vec::with_capacity(pending.actions.len());
        let mut deletes = Vec::new();
        for (pubkey, action) in pending.actions.drain() {
            match action {
                PendingAction::Write(account) => writes.push((pubkey, account)),
                PendingAction::Delete => deletes.push(pubkey),
            }
        }
        pending.slot = None;
        drop(pending);

        self.flush_tx
            .send(FlushRequest {
                slot,
                writes,
                deletes,
                checkpoint,
            })
            .map_err(|_| OverlayError::FlushStopped)
    }

    pub fn check_flush_error(&self) -> Result<()> {
        // Called per entry commit — the steady state is "no error", which must
        // stay a single atomic load, not a mutex round-trip.
        if !self.inner.flush_failed.load(Ordering::Acquire) {
            return Ok(());
        }
        match self.inner.flush_error.lock().unwrap().clone() {
            Some(error) => Err(OverlayError::FlushFailed(error)),
            None => Ok(()),
        }
    }

    pub fn hot_len(&self) -> usize {
        self.inner.writes.read().unwrap().entries.len()
    }

    /// Pending slot commits queued for the flush worker. Grows when replay
    /// stages writes faster than the delta `commit_slot` drains them.
    pub fn flush_backlog(&self) -> usize {
        self.flush_tx.len()
    }

    /// Bounded-delta storage stats for the metrics cadence.
    pub fn delta_stats(&self) -> bm_store::DeltaTierStats {
        self.inner.base.delta_stats()
    }

    pub fn durable_slot(&self) -> Slot {
        self.inner.base.durable_slot()
    }

    pub fn checkpoint_section(&self, name: &str) -> Option<Vec<u8>> {
        self.inner.base.checkpoint_section(name)
    }

    pub fn checkpoint_slot(&self) -> Option<Slot> {
        self.inner.base.checkpoint_slot()
    }

    pub fn record_bank_hash_mismatch(
        &self,
        slot: Slot,
        computed: [u8; 32],
        cluster: [u8; 32],
    ) -> StoreResult<()> {
        self.inner
            .base
            .record_bank_hash_mismatch(slot, computed, cluster)
    }

    /// Cumulative nanoseconds spent inside `commit_slot` (the mutable-delta
    /// write), swapped to 0 each read. Detects storage sliding before the flush
    /// backlog explodes.
    pub fn take_flush_commit_ns(&self) -> u64 {
        self.inner.flush_commit_ns.swap(0, Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.hot_len() == 0
    }
}

impl OverlayFlushWorker {
    /// Pollable by main's shutdown loop so a worker that fails while the feed is
    /// idle triggers prompt process-fatal shutdown instead of waiting 24 hours.
    pub fn check_error(&self) -> Result<()> {
        match self.inner.flush_error.lock().unwrap().clone() {
            Some(error) => Err(OverlayError::FlushFailed(error)),
            None => Ok(()),
        }
    }

    /// Join after every sender is dropped. Unlike the old `JoinHandle<()>`
    /// surface this reports BOTH a worker panic and a stored flush error, so a
    /// late failure while draining at shutdown cannot be mistaken for success.
    pub fn join(self) -> Result<()> {
        let OverlayFlushWorker { thread, inner } = self;
        thread
            .join()
            .map_err(|_| OverlayError::FlushFailed("flush worker panicked".into()))?;
        match inner.flush_error.lock().unwrap().clone() {
            Some(error) => Err(OverlayError::FlushFailed(error)),
            None => Ok(()),
        }
    }
}

fn run_flush_worker(inner: Arc<OverlayInner>, rx: Receiver<FlushRequest>) {
    // The bounded slab/free-list delta reuses freed slots in place, so there is
    // no periodic shrink/repack pass — capacity plateaus toward the live set.
    while let Ok(request) = rx.recv() {
        if let Err(error) = flush_request(&inner, request) {
            // Message first, flag second (Release pairs with the Acquire load
            // in check_flush_error's fast path).
            *inner.flush_error.lock().unwrap() = Some(error.to_string());
            inner.flush_failed.store(true, Ordering::Release);
            break;
        }
    }
}

fn flush_request(inner: &OverlayInner, request: FlushRequest) -> Result<()> {
    let writes: Vec<AccountWrite<'_>> = request
        .writes
        .iter()
        .map(|(pubkey, account)| AccountWrite {
            pubkey: *pubkey,
            lamports: account.lamports(),
            rent_epoch: account.rent_epoch(),
            owner: *account.owner(),
            executable: account.executable(),
            data: account.data(),
        })
        .collect();
    let commit_start = std::time::Instant::now();
    inner.base.commit_slot(
        request.slot,
        &writes,
        &request.deletes,
        request.checkpoint.as_ref(),
    )?;
    inner.flush_commit_ns.fetch_add(
        commit_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        Ordering::Relaxed,
    );
    if request.slot.saturating_sub(inner.base.durable_slot()) >= inner.checkpoint_interval_slots {
        let checkpoint_start = std::time::Instant::now();
        inner.base.persist_generation()?;
        tracing::info!(
            slot = request.slot,
            elapsed_ms = checkpoint_start.elapsed().as_millis() as u64,
            "durable COW generation checkpointed"
        );
    }
    counter!(OVERLAY_SLOTS_COMMITTED).increment(1);
    counter!(OVERLAY_ACCOUNTS_WRITTEN).increment(request.writes.len() as u64);
    mark_durable_and_evict(inner, request.slot, &request.writes, &request.deletes);
    Ok(())
}

fn mark_durable_and_evict(
    inner: &OverlayInner,
    slot: Slot,
    writes: &[(Pubkey, AccountSharedData)],
    deletes: &[Pubkey],
) {
    let mut hot = inner.writes.write().unwrap();
    for (pubkey, _) in writes {
        let marked = match hot.entries.get_mut(pubkey) {
            Some(HotEntry::Account(account)) if account.slot == slot && !account.durable => {
                account.durable = true;
                true
            }
            _ => false,
        };
        if marked {
            hot.durable_order.insert((slot, *pubkey));
        }
    }
    for pubkey in deletes {
        if matches!(hot.entries.get(pubkey), Some(HotEntry::Deleted { slot: entry_slot, .. }) if *entry_slot == slot)
        {
            hot.entries.remove(pubkey);
        }
    }

    if inner.max_hot_accounts == 0 || hot.entries.len() <= inner.max_hot_accounts {
        return;
    }

    // Evict the oldest durable entries until back under the cap — O(evicted ·
    // log n) pops off the incremental index; the map is never scanned. Runs
    // out of index (a map full of not-yet-durable entries) → stop, exactly as
    // the old candidate filter did.
    let mut seeded = 0u64;
    while hot.entries.len() > inner.max_hot_accounts {
        let Some((entry_slot, pubkey)) = hot.durable_order.pop_first() else {
            break;
        };
        // Warm hand-off: an evicted durable Account holds exactly the value it
        // was committed to base with (the hot map is pubkey-keyed, so a later
        // write would have replaced this entry, reset durable=false, and removed
        // it from the index). Seeding it into the read cache is byte-identical
        // to a fresh base read, and spares the next reader a guaranteed miss +
        // mmap fault + re-materialize.
        let Some(HotEntry::Account(evicted)) = hot.entries.remove(&pubkey) else {
            // The index and map are mutated together under this lock — a
            // dangling index entry is a bm bug, not a recoverable state.
            panic!("eviction index entry {pubkey} (slot {entry_slot}) has no hot Account");
        };
        assert!(
            evicted.durable && evicted.slot == entry_slot,
            "eviction index out of sync for {pubkey}: indexed slot {entry_slot}, \
             entry slot {} durable {}",
            evicted.slot,
            evicted.durable
        );
        if let Some(cache) = &inner.read_cache {
            cache.store(pubkey, evicted.account);
            seeded += 1;
        }
    }
    if seeded > 0 {
        inner
            .read_stats
            .base_cache_seed
            .fetch_add(seeded, Ordering::Relaxed);
    }
}

fn account_from_view(view: AccountView, slot: Slot) -> OverlayAccount {
    // Move the store's owned data Vec straight into the account — one memcpy
    // total on the read path. The previous new_rent_epoch + set_data_from_slice
    // form paid three passes (store copy, zero-fill alloc, re-copy) per read.
    // Field-for-field identical result: From<Account> wraps the Vec and sets
    // exactly lamports/data/owner/executable/rent_epoch.
    let account = AccountSharedData::from(solana_account::Account {
        lamports: view.lamports,
        data: view.data,
        owner: view.owner,
        executable: view.executable,
        rent_epoch: view.rent_epoch,
    });
    OverlayAccount {
        account,
        slot,
        durable: true,
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    #[test]
    fn delete_tombstone_hides_base_until_flush_is_durable() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pubkey = Pubkey::new_unique();
        base.commit_slot(
            1,
            &[AccountWrite {
                pubkey,
                lamports: 10,
                rent_epoch: 0,
                owner,
                executable: false,
                data: b"old",
            }],
            &[],
            None,
        )
        .unwrap();

        let (overlay, rx) = overlay_without_worker(base.clone());
        // A zero-lamport write is the delete path.
        overlay
            .stage_commit(2, vec![(pubkey, AccountSharedData::new(0, 0, &owner))])
            .unwrap();

        // Staged synchronously into the hot map: the base is hidden immediately,
        // but nothing is flushed until the slot is sealed.
        assert!(overlay.get(&pubkey).unwrap().is_none());
        assert!(base.get(&pubkey).unwrap().is_some());
        assert!(rx.try_recv().is_err(), "no flush before seal");

        overlay.seal_slot(2, None).unwrap();
        let request = rx.try_recv().unwrap();
        flush_request(overlay.inner.as_ref(), request).unwrap();

        assert!(overlay.is_empty());
        assert!(base.get(&pubkey).unwrap().is_none());

        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn seal_emits_one_flush_per_slot_with_telescoped_writes() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pk = Pubkey::new_unique();

        let (overlay, rx) = overlay_without_worker(base.clone());
        // Several stage_commits within one slot (mirroring prepare + per-entry
        // + finalize). The same account is written twice — only the final value
        // should reach the single flush.
        let mut early = AccountSharedData::new(10, 0, &owner);
        early.set_data_from_slice(b"early");
        let mut late = AccountSharedData::new(20, 0, &owner);
        late.set_data_from_slice(b"late");
        overlay.stage_commit(5, vec![(pk, early)]).unwrap();
        overlay.stage_commit(5, vec![(pk, late.clone())]).unwrap();

        assert!(rx.try_recv().is_err(), "no flush before seal");
        overlay.seal_slot(5, None).unwrap();

        let request = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err(), "exactly one flush per slot");
        assert_eq!(request.slot, 5);
        assert_eq!(request.writes.len(), 1, "telescoped to one net write");
        assert_eq!(request.writes[0].0, pk);
        assert_eq!(request.writes[0].1.lamports(), 20);
        assert!(request.deletes.is_empty());

        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn eviction_seeds_read_cache_no_miss_on_the_way_back() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pk_a = Pubkey::new_unique();
        let pk_b = Pubkey::new_unique();

        // A real read cache + max_hot_accounts = 1 so the second slot's flush
        // evicts the older durable entry (A) and re-seeds the cache with it.
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base: base.clone(),
            max_hot_accounts: 1,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(PendingSlot::default()),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: Some(ReadCache::new(1 << 20)),
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            checkpoint_interval_slots: 512,
        });
        let overlay = OverlayStore { inner, flush_tx };

        // Slot 5: write A, flush. hot.len()==1 <= max, no eviction yet.
        let mut a = AccountSharedData::new(10, 0, &owner);
        a.set_data_from_slice(b"acct-a");
        overlay.stage_commit(5, vec![(pk_a, a)]).unwrap();
        overlay.seal_slot(5, None).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();
        assert_eq!(
            overlay.take_read_stats().base_cache_seed,
            0,
            "no eviction yet"
        );

        // Slot 6: write B, flush. hot = {A(slot5), B(slot6)} > 1 → evict A (lower
        // slot) and seed the read cache with A's durable value.
        let mut b = AccountSharedData::new(20, 0, &owner);
        b.set_data_from_slice(b"acct-b");
        overlay.stage_commit(6, vec![(pk_b, b)]).unwrap();
        overlay.seal_slot(6, None).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();

        assert!(
            !overlay
                .inner
                .writes
                .read()
                .unwrap()
                .entries
                .contains_key(&pk_a),
            "A evicted from hot"
        );
        let stats = overlay.take_read_stats();
        assert_eq!(
            stats.base_cache_seed, 1,
            "evicted durable A seeds the cache"
        );

        // The next read of A is a read-cache HIT (no base miss), byte-identical
        // to the value it was committed with — the churn is gone.
        let got = overlay.get(&pk_a).unwrap().expect("A resolvable");
        assert_eq!(got.account.lamports(), 10);
        assert_eq!(got.account.data(), b"acct-a");
        let stats = overlay.take_read_stats();
        assert_eq!(
            stats.base_cache_hit, 1,
            "served from cache, not a base miss"
        );
        assert_eq!(stats.base_cache_miss, 0);

        drop(overlay);
        drop(flush_rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn overwriting_a_durable_entry_removes_it_from_the_eviction_index() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pk_a = Pubkey::new_unique();
        let pk_b = Pubkey::new_unique();
        let pk_c = Pubkey::new_unique();

        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base: base.clone(),
            max_hot_accounts: 2,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(PendingSlot::default()),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: Some(ReadCache::new(1 << 20)),
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            checkpoint_interval_slots: 512,
        });
        let overlay = OverlayStore { inner, flush_tx };

        // Slot 5: A + B become durable. Index = {(5,A), (5,B)}.
        let acct = |lamports: u64, data: &[u8]| {
            let mut a = AccountSharedData::new(lamports, 0, &owner);
            a.set_data_from_slice(data);
            a
        };
        overlay
            .stage_commit(5, vec![(pk_a, acct(10, b"a1")), (pk_b, acct(11, b"b1"))])
            .unwrap();
        overlay.seal_slot(5, None).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();

        // Slot 6: A is REWRITTEN (its stale (5, A) index entry must go — the new
        // value is not durable yet) and C is added. hot = {A(6), B(5), C(6)} > 2:
        // eviction must pop B (the only remaining durable), never the fresh A.
        overlay
            .stage_commit(6, vec![(pk_a, acct(20, b"a2")), (pk_c, acct(12, b"c1"))])
            .unwrap();
        overlay.seal_slot(6, None).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();

        let hot = overlay.inner.writes.read().unwrap();
        assert!(
            hot.entries.contains_key(&pk_a),
            "rewritten A must survive eviction (its old durable index entry was removed)"
        );
        assert!(
            !hot.entries.contains_key(&pk_b),
            "B (oldest remaining durable) is the eviction victim"
        );
        drop(hot);
        // A serves its slot-6 value from the hot map, not the stale slot-5 one.
        let got = overlay.get(&pk_a).unwrap().expect("A resolvable");
        assert_eq!(got.account.lamports(), 20);
        assert_eq!(got.account.data(), b"a2");

        drop(overlay);
        drop(flush_rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn overlay_without_worker(base: Arc<AccountsStore>) -> (OverlayStore, Receiver<FlushRequest>) {
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base,
            max_hot_accounts: 1024,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(PendingSlot::default()),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: None,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            checkpoint_interval_slots: 512,
        });
        (OverlayStore { inner, flush_tx }, flush_rx)
    }

    fn temp_store_dir() -> std::path::PathBuf {
        // Unique per call: parallel tests can observe the same nanosecond clock,
        // so a monotonic counter avoids two stores sharing a directory (which
        // races open/create against remove_dir_all → spurious ENOTEMPTY).
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bm-replay-overlay-test-{}-{nanos}-{seq}",
            std::process::id()
        ))
    }
}
