use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::{Builder, JoinHandle};

use ::metrics::counter;
use bm_store::{
    AccountLocation, AccountView, AccountWrite, AccountsStore, Checkpoint, Result as StoreResult,
};
use crossbeam_channel::{Receiver, Sender};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::metrics::{OVERLAY_ACCOUNTS_WRITTEN, OVERLAY_SLOTS_COMMITTED};
use crate::read_cache::ReadCache;

/// Bound sealed-slot memory while the single store writer drains canonical
/// account changes.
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
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverlayAccountLocation {
    Hot,
    HotTombstone,
    /// Resolved from the active slot's speculative scratch (canonical
    /// replay's private write view), never from the overlay itself.
    Scratch,
    ReadCache,
    Delta,
    DeltaTombstone,
    Base,
    Absent,
}

/// One hot-tier entry summary for the fatal-evidence artifact.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HotTierSummary {
    Tombstone {
        slot: Slot,
    },
    Account {
        slot: Slot,
        lamports: u64,
        owner: Pubkey,
        data_len: usize,
    },
}

pub struct OverlayStore {
    inner: Arc<OverlayInner>,
    flush_tx: Sender<FlushRequest>,
    /// Disconnected on worker exit, independently of queued request lifetimes.
    flush_stopped: Receiver<()>,
}

pub struct OverlayFlushWorker {
    thread: JoinHandle<()>,
    inner: Arc<OverlayInner>,
}

struct OverlayInner {
    base: Arc<AccountsStore>,
    writes: RwLock<HotState>,
    /// Per-slot net write-sets, accumulated across every `stage_commit`
    /// (prepare-sysvars + per-entry commits + finalize fees) and drained
    /// one-per-slot by `seal_slot` at root application. Slot-granular
    /// flushing is what keeps `bank_slot` on a full-slot boundary and
    /// collapses the ~hundreds of per-entry commits to one `commit_slot`
    /// per slot. The unsealed entries above the sealed floor are the
    /// unrooted RAM layer. Only the single feed thread touches it.
    pending: Mutex<BTreeMap<Slot, PendingSlot>>,
    /// The highest sealed slot (monotone). Staging at/below it is a
    /// halt-on-bug (a re-staged sealed slot would double-commit).
    sealed_floor: AtomicU64,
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
}

#[derive(Default)]
struct ReadStats {
    get_hot: AtomicU64,
    get_base: AtomicU64,
    /// Flushed accounts seeded into the read cache during the warm hand-off.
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

/// Net write-set buffered per slot until `seal_slot`. Keyed by pubkey so
/// repeated writes to the same account within a slot telescope to the
/// final value (last-write-wins), matching the single per-slot
/// `commit_slot`. Phase 5: MULTIPLE slots may buffer between promote
/// (RAM, read-visible through the hot tier) and root application (seal →
/// flush → the durable delta) — the unsealed map is the unrooted RAM
/// layer, and nothing above the highest applied root ever reaches the
/// store.
#[derive(Default)]
struct PendingSlot {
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
    /// Present only in the final queue item of a controlled shutdown.
    checkpoint: Option<Checkpoint>,
    /// Fatal-evidence FIFO barrier. A barrier carries no store mutation and is
    /// acknowledged only after every prior sealed-slot request has completed.
    barrier: Option<Sender<()>>,
}

#[derive(Clone)]
enum HotEntry {
    Account(OverlayAccount),
    /// A staged delete shadowing the base until its slot flushes.
    Deleted {
        slot: Slot,
    },
}

/// Account changes that have not yet reached the canonical delta. Flushed values
/// are handed directly to the read cache and removed, so this map is bounded by
/// the current slot plus the store writer's queue rather than a second durable
/// account cache.
#[derive(Default)]
struct HotState {
    entries: HashMap<Pubkey, HotEntry>,
}

/// Sender-free overlay reader (see [`OverlayStore::read_handle`]).
pub struct OverlayReader {
    inner: Arc<OverlayInner>,
}

impl OverlayInner {
    fn get_with_location_impl(
        &self,
        pubkey: &Pubkey,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        // Hold the hot read guard through cache lookup/refill. Otherwise an old
        // base read can refill the cache after promotion and flush have installed
        // a newer value (or deleted the account), resurrecting stale state.
        let hot = self.writes.read().unwrap();
        if let Some(entry) = hot.entries.get(pubkey).cloned() {
            self.read_stats.get_hot.fetch_add(1, Ordering::Relaxed);
            return Ok(match entry {
                HotEntry::Account(account) => (Some(account), OverlayAccountLocation::Hot),
                HotEntry::Deleted { .. } => (None, OverlayAccountLocation::HotTombstone),
            });
        }
        self.read_stats.get_base.fetch_add(1, Ordering::Relaxed);
        if let Some(cache) = &self.read_cache {
            if let Some((account, slot)) = cache.load(pubkey) {
                return Ok((
                    Some(OverlayAccount { account, slot }),
                    OverlayAccountLocation::ReadCache,
                ));
            }
            return self.base.get_with_location(pubkey).map(|(view, location)| {
                let overlay = view.map(|view| {
                    let overlay = account_from_view(view);
                    #[cfg(test)]
                    tests::BEFORE_CACHE_FILL.with(|hook| {
                        if let Some(hook) = hook.borrow_mut().take() {
                            hook();
                        }
                    });
                    cache.store(*pubkey, overlay.account.clone(), overlay.slot);
                    overlay
                });
                (overlay, overlay_location(location))
            });
        }
        drop(hot);
        self.base.get_with_location(pubkey).map(|(view, location)| {
            let overlay = view.map(account_from_view);
            (overlay, overlay_location(location))
        })
    }
}

impl OverlayReader {
    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        self.inner
            .get_with_location_impl(pubkey)
            .map(|(account, _)| account)
    }
}

/// Global account-trace set (`BM_TRACE_ACCOUNTS=<base58,...>`): every
/// load/stage/flush touch of the named accounts logs at WARN (blocker-3
/// instrumentation, 2026-09-04). Empty unless the env names accounts.
fn account_trace_set() -> &'static HashSet<Pubkey> {
    static SET: OnceLock<HashSet<Pubkey>> = OnceLock::new();
    SET.get_or_init(|| {
        std::env::var("BM_TRACE_ACCOUNTS")
            .map(|value| {
                value
                    .split(',')
                    .filter_map(|entry| Pubkey::from_str(entry).ok())
                    .collect()
            })
            .unwrap_or_default()
    })
}

/// Runtime trace additions: a bounded recent-birth ring, not proof of retention
/// until durability. Missing later trace lines can reflect ring eviction.
fn runtime_trace_set() -> &'static RwLock<HashSet<Pubkey>> {
    static SET: OnceLock<RwLock<HashSet<Pubkey>>> = OnceLock::new();
    SET.get_or_init(|| RwLock::new(HashSet::new()))
}

/// Trace `pubkey` until the ring rolls it out (recent births).
pub fn trace_birth(pubkey: Pubkey) {
    const BIRTH_RING: usize = 256;
    static RING: Mutex<VecDeque<Pubkey>> = Mutex::new(VecDeque::new());
    let mut ring = RING.lock().unwrap();
    if ring.len() == BIRTH_RING
        && let Some(evicted) = ring.pop_front()
    {
        runtime_trace_set().write().unwrap().remove(&evicted);
        tracing::debug!(%evicted, "birth trace evicted from bounded ring");
    }
    ring.push_back(pubkey);
    runtime_trace_set().write().unwrap().insert(pubkey);
}

/// Whether `pubkey` is traced (env set or recent-birth ring).
pub fn account_traced(pubkey: &Pubkey) -> bool {
    account_trace_set().contains(pubkey) || runtime_trace_set().read().unwrap().contains(pubkey)
}

impl OverlayStore {
    /// `read_cache_bytes` is the W2 base read-cache byte budget; `0` disables it.
    pub fn spawn(base: Arc<AccountsStore>, read_cache_bytes: usize) -> (Self, OverlayFlushWorker) {
        let (flush_tx, flush_rx) = crossbeam_channel::bounded(FLUSH_QUEUE_CAPACITY);
        let (stopped_tx, flush_stopped) = crossbeam_channel::bounded(0);
        let read_cache = (read_cache_bytes > 0).then(|| ReadCache::new(read_cache_bytes));
        let inner = Arc::new(OverlayInner {
            base,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
        });
        let worker_inner = inner.clone();
        let thread = Builder::new()
            .name("bmReplayFlush".into())
            .spawn(move || {
                run_flush_worker(worker_inner, flush_rx);
                drop(stopped_tx);
            })
            .expect("spawn replay flush worker");

        (
            Self {
                inner: inner.clone(),
                flush_tx,
                flush_stopped,
            },
            OverlayFlushWorker { thread, inner },
        )
    }

    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        self.get_with_location(pubkey).map(|(account, _)| account)
    }

    /// A sender-free read handle over the same shared state (hot tier →
    /// read cache → durable base) for long-lived consumers whose lifetime
    /// outlives the flush worker's join — the worker exits when every
    /// `flush_tx` clone drops, so such consumers must NOT hold the store
    /// itself (the 2026-09-04 A1 shutdown hang: the bridge's account
    /// reader held `Arc<OverlayStore>`, keeping the sender alive and
    /// deadlocking the join).
    pub fn read_handle(&self) -> OverlayReader {
        OverlayReader {
            inner: Arc::clone(&self.inner),
        }
    }

    /// One account's full view state through every tier (blocker-3
    /// evidence): the hot entry (a tombstone names the slot that staged
    /// the delete), any unsealed pending action, the W2 cache, and the
    /// base resolution (delta live at its modification slot / delta
    /// tombstone / slab / absent).
    pub fn probe(&self, pubkey: &Pubkey) -> String {
        let hot = match self.inner.writes.read().unwrap().entries.get(pubkey) {
            Some(HotEntry::Account(account)) => format!("hot=account(slot={})", account.slot),
            Some(HotEntry::Deleted { slot }) => format!("hot=TOMBSTONE(slot={slot})"),
            None => "hot=none".to_string(),
        };
        let pending = {
            let pending = self.inner.pending.lock().unwrap();
            let mut hits = Vec::new();
            for (slot, slot_pending) in pending.iter() {
                match slot_pending.actions.get(pubkey) {
                    Some(PendingAction::Write(account)) => hits.push(format!(
                        "pending=write(slot={slot},lamports={})",
                        account.lamports()
                    )),
                    Some(PendingAction::Delete) => {
                        hits.push(format!("pending=delete(slot={slot})"))
                    }
                    None => {}
                }
            }
            if hits.is_empty() {
                "pending=none".to_string()
            } else {
                hits.join(",")
            }
        };
        let cache = self
            .inner
            .read_cache
            .as_ref()
            .and_then(|cache| cache.load(pubkey))
            .map(|(_, slot)| format!("cache=hit(slot={slot})"))
            .unwrap_or_else(|| "cache=miss".to_string());
        let base = match self.inner.base.get_with_location(pubkey) {
            Ok((Some(view), location)) => format!(
                "base={location:?}(mod_slot={},lamports={})",
                view.modification_slot, view.lamports
            ),
            Ok((None, location)) => format!("base={location:?}(absent)"),
            Err(error) => format!("base=read_error({error})"),
        };
        format!("{hot} {pending} {cache} {base}")
    }

    /// Source-aware read used by fatal-path diagnostics. Normal callers should
    /// use `get` and avoid coupling replay behavior to storage layout.
    pub fn get_with_location(
        &self,
        pubkey: &Pubkey,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        self.inner.get_with_location_impl(pubkey)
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
                if let HotEntry::Account(acct) = entry
                    && owners_set.contains(acct.account.owner())
                {
                    out.push((*pk, acct.account.clone()));
                }
                // HotEntry::Deleted → seen (shadows base), excluded.
            }
        }
        for (pk, view) in self.inner.base.accounts_by_owner(owners)? {
            if seen.contains(&pk) {
                continue;
            }
            out.push((pk, account_from_view(view).account));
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

        // Slot-granular durability is the resume-safety boundary — staging a
        // slot at/below an already-sealed slot is a bm bug that must halt,
        // not proceed silently (a re-staged sealed slot would double-commit).
        {
            let sealed_floor = self.inner.sealed_floor.load(Ordering::Acquire);
            assert!(
                slot > sealed_floor,
                "stage_commit for slot {slot} at/below the sealed floor {sealed_floor}"
            );
        }
        let mut pending = self.inner.pending.lock().unwrap();
        let pending_slot = pending.entry(slot).or_default();

        let mut hot = self.inner.writes.write().unwrap();
        for (pubkey, account) in writes {
            // W2: invalidate the base read cache the instant an account is
            // written. While its hot entry lives, reads are served from `hot`
            // (which shadows the cache); when the hot entry leaves after flush,
            // `complete_flush` re-seeds the
            // cache directly with that durable value — the warm hand-off — so the
            // account never faults the mmap base on the way back and can never be
            // served stale.
            if let Some(cache) = &self.inner.read_cache {
                cache.remove(&pubkey);
            }
            let traced_delete = account_traced(&pubkey) && account.lamports() == 0;
            let new_entry = if account.lamports() == 0 {
                pending_slot.actions.insert(pubkey, PendingAction::Delete);
                HotEntry::Deleted { slot }
            } else {
                let traced_write = account_traced(&pubkey);
                let lamports = account.lamports();
                let entry = HotEntry::Account(OverlayAccount {
                    account: account.clone(),
                    slot,
                });
                pending_slot
                    .actions
                    .insert(pubkey, PendingAction::Write(account));
                if traced_write {
                    tracing::warn!(slot, %pubkey, action = "WRITE", lamports, "TRACE stage_commit");
                }
                entry
            };
            hot.entries.insert(pubkey, new_entry);
            if traced_delete {
                tracing::warn!(slot, %pubkey, action = "DELETE", "TRACE stage_commit");
            }
        }
        Ok(())
    }

    /// Drain the slot's accumulated writes into one `FlushRequest` and hand it
    /// to the canonical writer. Always sends, even with no account changes, so
    /// `bank_slot` advances at a full-slot boundary. The worker removes matching
    /// hot entries after the batch commits. Root application seals slots in
    /// ascending order (the pending map above the sealed floor is the unrooted
    /// RAM layer); the caller guarantees the slot's root evidence.
    pub fn seal_slot(&self, slot: Slot) -> Result<()> {
        self.check_flush_error()?;

        let mut pending = self.inner.pending.lock().unwrap();
        let actions = pending.remove(&slot).map(|mut slot_pending| {
            let mut writes = Vec::with_capacity(slot_pending.actions.len());
            let mut deletes = Vec::new();
            for (pubkey, action) in slot_pending.actions.drain() {
                match action {
                    PendingAction::Write(account) => writes.push((pubkey, account)),
                    PendingAction::Delete => deletes.push(pubkey),
                }
            }
            (writes, deletes)
        });
        drop(pending);
        self.inner.sealed_floor.fetch_max(slot, Ordering::AcqRel);
        let (writes, deletes) = actions.unwrap_or_default();

        self.flush_tx
            .send(FlushRequest {
                slot,
                writes,
                deletes,
                checkpoint: None,
                barrier: None,
            })
            .map_err(|_| OverlayError::FlushStopped)
    }

    /// Queue the one reusable checkpoint after every sealed slot write. FIFO
    /// ordering makes the checkpoint and account image describe the same slot.
    pub fn checkpoint_on_shutdown(&self, slot: Slot, checkpoint: Checkpoint) -> Result<()> {
        self.check_flush_error()?;
        self.flush_tx
            .send(FlushRequest {
                slot,
                writes: Vec::new(),
                deletes: Vec::new(),
                checkpoint: Some(checkpoint),
                barrier: None,
            })
            .map_err(|_| OverlayError::FlushStopped)
    }

    /// Drain all sealed-slot writes before reading the durable delta for a
    /// fatal-evidence artifact. Current unsealed writes remain in the hot tier.
    pub fn drain_for_fatal_evidence(&self) -> Result<()> {
        self.check_flush_error()?;
        let (done_tx, done_rx) = crossbeam_channel::bounded(1);
        self.flush_tx
            .send(FlushRequest {
                slot: 0,
                writes: Vec::new(),
                deletes: Vec::new(),
                checkpoint: None,
                barrier: Some(done_tx),
            })
            .map_err(|_| {
                self.check_flush_error()
                    .err()
                    .unwrap_or(OverlayError::FlushStopped)
            })?;
        #[cfg(test)]
        tests::AFTER_BARRIER_QUEUED.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        // Dropping the queue receiver does not drop buffered requests while
        // flush_tx lives. A queued done_tx therefore cannot signal worker exit.
        let result = crossbeam_channel::select! {
            recv(done_rx) -> done => done.map_err(|_| OverlayError::FlushStopped),
            recv(self.flush_stopped) -> _ => Err(OverlayError::FlushStopped),
        };
        self.check_flush_error()?;
        result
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

    /// Shutdown status probe: also detect worker exits without a stored error.
    /// Keep channel probing out of the per-entry `check_flush_error` fast path.
    pub(crate) fn check_flush_worker(&self) -> Result<()> {
        self.check_flush_error()?;
        match self.flush_stopped.try_recv() {
            Err(crossbeam_channel::TryRecvError::Empty) => Ok(()),
            _ => {
                self.check_flush_error()?;
                Err(OverlayError::FlushStopped)
            }
        }
    }

    pub fn hot_len(&self) -> usize {
        self.inner.writes.read().unwrap().entries.len()
    }

    /// Read-only access to the immutable base store — used by the fatal
    /// evidence capture to scan the durable delta.
    pub fn base(&self) -> &Arc<AccountsStore> {
        &self.inner.base
    }

    /// Bounded summaries of the hot (unsealed) tier for the fatal-evidence
    /// artifact, plus the complete staged-key count.
    pub fn hot_summaries(&self, limit: usize) -> (usize, Vec<(Pubkey, HotTierSummary)>) {
        let hot = self.inner.writes.read().unwrap();
        let total = hot.entries.len();
        let summaries = hot
            .entries
            .iter()
            .take(limit)
            .map(|(pubkey, entry)| {
                let summary = match entry {
                    HotEntry::Deleted { slot } => HotTierSummary::Tombstone { slot: *slot },
                    HotEntry::Account(overlay) => HotTierSummary::Account {
                        slot: overlay.slot,
                        lamports: overlay.account.lamports(),
                        owner: *overlay.account.owner(),
                        data_len: overlay.account.data().len(),
                    },
                };
                (*pubkey, summary)
            })
            .collect();
        (total, summaries)
    }

    /// Pending slot commits queued for the flush worker. Grows when replay
    /// stages writes faster than the delta `commit_slot` drains them.
    pub fn flush_backlog(&self) -> usize {
        self.flush_tx.len()
    }

    /// Slots buffered in the unsealed RAM layer (committed above the
    /// applied root; Phase 5's root-lag window — the design's
    /// liveness-affecting retention surface under a sustained root stall).
    pub fn unsealed_slots(&self) -> usize {
        self.inner.pending.lock().unwrap().len()
    }

    /// Bounded-delta storage stats for the metrics cadence.
    pub fn delta_stats(&self) -> bm_store::DeltaTierStats {
        self.inner.base.delta_stats()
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

    #[cfg(test)]
    pub(crate) fn with_flush_handoff_blocked_for_test(&self, f: impl FnOnce()) {
        let _hot = self.inner.writes.write().unwrap();
        f();
    }
}

fn overlay_location(location: AccountLocation) -> OverlayAccountLocation {
    match location {
        AccountLocation::Delta => OverlayAccountLocation::Delta,
        AccountLocation::DeltaTombstone => OverlayAccountLocation::DeltaTombstone,
        AccountLocation::Base => OverlayAccountLocation::Base,
        AccountLocation::Absent => OverlayAccountLocation::Absent,
    }
}

impl OverlayFlushWorker {
    /// Pollable by main's shutdown loop so a worker that fails while the feed is
    /// idle triggers prompt process-fatal shutdown.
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
        if let Some(done) = &request.barrier {
            let _ = done.send(());
            continue;
        }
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
    if request.checkpoint.is_none() {
        counter!(OVERLAY_SLOTS_COMMITTED).increment(1);
        counter!(OVERLAY_ACCOUNTS_WRITTEN).increment(request.writes.len() as u64);
        complete_flush(inner, request.slot, &request.writes, &request.deletes);
    }
    Ok(())
}

fn complete_flush(
    inner: &OverlayInner,
    slot: Slot,
    writes: &[(Pubkey, AccountSharedData)],
    deletes: &[Pubkey],
) {
    let mut hot = inner.writes.write().unwrap();
    let mut seeded = 0u64;
    for (pubkey, _) in writes {
        let flushed = if matches!(hot.entries.get(pubkey), Some(HotEntry::Account(account)) if account.slot == slot)
        {
            hot.entries.remove(pubkey)
        } else {
            None
        };
        if let Some(HotEntry::Account(flushed)) = flushed
            && let Some(cache) = &inner.read_cache
        {
            cache.store(*pubkey, flushed.account, flushed.slot);
            seeded += 1;
        }
        if account_traced(pubkey) {
            tracing::warn!(slot, pubkey = %pubkey, "TRACE flush write durable");
        }
    }
    for pubkey in deletes {
        if matches!(hot.entries.get(pubkey), Some(HotEntry::Deleted { slot: entry_slot, .. }) if *entry_slot == slot)
        {
            hot.entries.remove(pubkey);
        }
        if account_traced(pubkey) {
            tracing::warn!(slot, pubkey = %pubkey, "TRACE flush delete durable");
        }
    }

    if seeded > 0 {
        inner
            .read_stats
            .base_cache_seed
            .fetch_add(seeded, Ordering::Relaxed);
    }
}

fn account_from_view(view: AccountView) -> OverlayAccount {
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
        slot: view.modification_slot,
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::*;

    thread_local! {
        pub(super) static BEFORE_CACHE_FILL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static AFTER_BARRIER_QUEUED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    #[test]
    fn fatal_barrier_returns_error_when_previous_flush_fails() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 0);
        let overlay = Arc::new(overlay);
        // Hold error publication until the barrier is queued behind a real
        // store rejection. The worker is the ONLY flush-queue receiver.
        let error_guard = overlay.inner.flush_error.lock().unwrap();
        overlay
            .checkpoint_on_shutdown(
                1,
                Checkpoint {
                    lt_hash: Vec::new(),
                    bank_hashes: Vec::new(),
                    recent_blockhashes: Vec::new(),
                    running_state: Vec::new(),
                    sections: Vec::new(),
                },
            )
            .unwrap();
        let (queued_tx, queued_rx) = crossbeam_channel::bounded(1);
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let drain_overlay = overlay.clone();
        // Never join a blocked waiter on timeout: the pre-fix failure must not
        // hang the test suite through a scoped-thread join.
        let drain = std::thread::spawn(move || {
            AFTER_BARRIER_QUEUED.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || queued_tx.send(()).unwrap()));
            });
            result_tx
                .send(drain_overlay.drain_for_fatal_evidence())
                .unwrap();
        });
        queued_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        drop(error_guard);
        let result = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("queued fatal barrier must wake when the previous flush fails");
        drain.join().unwrap();
        let late_result = overlay.drain_for_fatal_evidence();
        let status = overlay.check_flush_worker();
        drop(overlay);
        let join_result = worker.join();
        for result in [result, late_result, status, join_result] {
            assert!(
                matches!(result, Err(OverlayError::FlushFailed(ref error)) if error.contains("running_state is empty")),
                "preserve the store failure, got {result:?}"
            );
        }
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fatal_barrier_waits_for_previous_flush_completion() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 0);
        let overlay = Arc::new(overlay);
        let pubkey = Pubkey::new_unique();
        overlay
            .stage_commit(1, vec![(pubkey, AccountSharedData::new(10, 0, &pubkey))])
            .unwrap();
        // The store commit alone is not completion: block its hot-tier handoff.
        let hot_guard = overlay.inner.writes.write().unwrap();
        overlay.seal_slot(1).unwrap();
        let (queued_tx, queued_rx) = crossbeam_channel::bounded(1);
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let drain_overlay = overlay.clone();
        let drain = std::thread::spawn(move || {
            AFTER_BARRIER_QUEUED.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || queued_tx.send(()).unwrap()));
            });
            result_tx
                .send(drain_overlay.drain_for_fatal_evidence())
                .unwrap();
        });
        queued_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let blocked = result_rx.recv_timeout(Duration::from_millis(100));
        overlay.check_flush_worker().unwrap();
        drop(hot_guard);
        assert!(matches!(
            blocked,
            Err(crossbeam_channel::RecvTimeoutError::Timeout)
        ));
        result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("barrier must wake after the actual flush completes")
            .unwrap();
        drain.join().unwrap();
        assert_eq!(base.bank_slot(), 1);
        assert_eq!(base.get(&pubkey).unwrap().unwrap().lamports, 10);
        assert!(overlay.is_empty(), "hot-tier handoff must precede the ack");
        drop(overlay);
        worker.join().unwrap();
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fatal_barrier_wakes_when_previous_flush_panics() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 0);
        let overlay = Arc::new(overlay);
        let hot_guard = overlay.inner.writes.write().unwrap();
        overlay.seal_slot(1).unwrap();
        let (queued_tx, queued_rx) = crossbeam_channel::bounded(1);
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let drain_overlay = overlay.clone();
        let drain = std::thread::spawn(move || {
            AFTER_BARRIER_QUEUED.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || queued_tx.send(()).unwrap()));
            });
            result_tx
                .send(drain_overlay.drain_for_fatal_evidence())
                .unwrap();
        });
        queued_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        // Poison the blocked handoff only after the barrier is queued. The
        // worker must unwind without publishing a normal flush_error.
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = hot_guard;
            panic!("inject hot-tier lock poisoning");
        }));
        assert!(poisoned.is_err());
        let result = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("queued fatal barrier must wake on worker unwind");
        drain.join().unwrap();
        assert!(matches!(result, Err(OverlayError::FlushStopped)));
        assert!(matches!(
            overlay.check_flush_worker(),
            Err(OverlayError::FlushStopped)
        ));
        assert!(matches!(
            overlay.drain_for_fatal_evidence(),
            Err(OverlayError::FlushStopped)
        ));
        drop(overlay);
        assert!(matches!(
            worker.join(),
            Err(OverlayError::FlushFailed(error)) if error == "flush worker panicked"
        ));
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cache_fill_cannot_race_promotion_and_flush() {
        for delete in [false, true] {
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
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache = Some(ReadCache::new(1 << 20));

            let update = || {
                let mut value = AccountSharedData::new(if delete { 0 } else { 20 }, 0, &owner);
                value.set_data_from_slice(b"new");
                overlay.stage_commit(2, vec![(pubkey, value)]).unwrap();
                overlay.seal_slot(2).unwrap();
                flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
            };
            let writer_blocked = std::thread::scope(|scope| {
                let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
                let (release_tx, release_rx) = crossbeam_channel::bounded(1);
                let reader = &overlay;
                let handle = scope.spawn(move || {
                    BEFORE_CACHE_FILL.with(|hook| {
                        *hook.borrow_mut() = Some(Box::new(move || {
                            ready_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                        }));
                    });
                    reader.get(&pubkey).unwrap().unwrap()
                });
                ready_rx.recv().unwrap();
                // The reader has copied the old durable value but not cached it.
                let blocked = overlay.inner.writes.try_write().is_err();
                if !blocked {
                    update();
                }
                release_tx.send(()).unwrap();
                assert_eq!(handle.join().unwrap().account.lamports(), 10);
                if blocked {
                    update();
                }
                blocked
            });
            let current = overlay.get(&pubkey).unwrap();
            if delete {
                assert!(
                    current.is_none(),
                    "late cache fill resurrected a deleted account"
                );
            } else {
                let current = current.unwrap();
                assert_eq!(
                    current.slot, 2,
                    "late cache fill replaced newer durable state"
                );
                assert_eq!(current.account.data(), b"new");
            }
            assert!(
                writer_blocked,
                "promotion must wait for an in-flight cache fill"
            );
            drop(overlay);
            drop(rx);
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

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
        assert_eq!(
            overlay.get_with_location(&pubkey).unwrap().1,
            OverlayAccountLocation::Delta
        );
        // A zero-lamport write is the delete path.
        overlay
            .stage_commit(2, vec![(pubkey, AccountSharedData::new(0, 0, &owner))])
            .unwrap();

        // Staged synchronously into the hot map: the base is hidden immediately,
        // but nothing is flushed until the slot is sealed.
        let (account, location) = overlay.get_with_location(&pubkey).unwrap();
        assert!(account.is_none());
        assert_eq!(location, OverlayAccountLocation::HotTombstone);
        assert!(base.get(&pubkey).unwrap().is_some());
        assert!(rx.try_recv().is_err(), "no flush before seal");

        overlay.seal_slot(2).unwrap();
        let request = rx.try_recv().unwrap();
        flush_request(overlay.inner.as_ref(), request).unwrap();

        assert!(overlay.is_empty());
        let (account, location) = overlay.get_with_location(&pubkey).unwrap();
        assert!(account.is_none());
        // This fixture has no immutable snapshot base, so deleting its
        // delta-only account removes the delta key instead of retaining a tomb.
        assert_eq!(location, OverlayAccountLocation::Absent);
        let (account, location) = overlay.get_with_location(&Pubkey::new_unique()).unwrap();
        assert!(account.is_none());
        assert_eq!(location, OverlayAccountLocation::Absent);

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
        overlay.seal_slot(5).unwrap();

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
    fn flushed_account_seeds_read_cache_and_leaves_hot_map() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pk_a = Pubkey::new_unique();
        let pk_b = Pubkey::new_unique();

        // A successful flush hands the value directly to the read cache.
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base: base.clone(),
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: Some(ReadCache::new(1 << 20)),
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
        });
        let overlay = OverlayStore {
            inner,
            flush_tx,
            flush_stopped: crossbeam_channel::never(),
        };

        // Slot 5: write A and flush it into the cache as it leaves hot state.
        let mut a = AccountSharedData::new(10, 0, &owner);
        a.set_data_from_slice(b"acct-a");
        overlay.stage_commit(5, vec![(pk_a, a)]).unwrap();
        overlay.seal_slot(5).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();
        assert_eq!(overlay.take_read_stats().base_cache_seed, 1);
        assert!(overlay.is_empty());

        // A remains available from the read cache after later writes.
        let mut b = AccountSharedData::new(20, 0, &owner);
        b.set_data_from_slice(b"acct-b");
        overlay.stage_commit(6, vec![(pk_b, b)]).unwrap();
        overlay.seal_slot(6).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();

        assert!(
            !overlay
                .inner
                .writes
                .read()
                .unwrap()
                .entries
                .contains_key(&pk_a),
            "flushed A removed from hot"
        );
        let stats = overlay.take_read_stats();
        assert_eq!(stats.base_cache_seed, 1, "flushed B seeds the cache");

        // The next read of A is a read-cache HIT (no base miss), byte-identical
        // to the value it was committed with — the churn is gone.
        let (got, location) = overlay.get_with_location(&pk_a).unwrap();
        assert_eq!(location, OverlayAccountLocation::ReadCache);
        let got = got.expect("A resolvable");
        assert_eq!(got.slot, 5);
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
    fn flushed_account_leaves_hot_map_without_read_cache() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let owner = Pubkey::new_unique();
        let pubkey = Pubkey::new_unique();
        let (overlay, flush_rx) = overlay_without_worker(base.clone());
        overlay
            .stage_commit(5, vec![(pubkey, AccountSharedData::new(10, 0, &owner))])
            .unwrap();
        overlay.seal_slot(5).unwrap();
        flush_request(overlay.inner.as_ref(), flush_rx.try_recv().unwrap()).unwrap();
        assert!(overlay.is_empty());
        assert_eq!(
            overlay.get(&pubkey).unwrap().unwrap().account.lamports(),
            10
        );

        drop(overlay);
        drop(flush_rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn overlay_without_worker(base: Arc<AccountsStore>) -> (OverlayStore, Receiver<FlushRequest>) {
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            base,
            writes: RwLock::new(HotState::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: None,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
        });
        (
            OverlayStore {
                inner,
                flush_tx,
                flush_stopped: crossbeam_channel::never(),
            },
            flush_rx,
        )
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

    #[test]
    fn multiple_slots_buffer_unsealed_then_seal_in_root_order() {
        // Phase 5: commits above the applied root buffer in the overlay's
        // unsealed RAM layer (read-visible through the hot tier); root
        // application seals them in ascending order, each as its own
        // atomic commit_slot.
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 0);
        let owner = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();

        // Two slots staged WITHOUT sealing between them.
        overlay
            .stage_commit(2, vec![(a, AccountSharedData::new(11, 0, &owner))])
            .unwrap();
        overlay
            .stage_commit(3, vec![(b, AccountSharedData::new(22, 0, &owner))])
            .unwrap();

        // Both read through the hot tier while unsealed.
        assert_eq!(overlay.get(&a).unwrap().unwrap().account.lamports(), 11);
        assert_eq!(overlay.get(&b).unwrap().unwrap().account.lamports(), 22);

        // Root application seals ascending; both flush durably (the worker
        // may already be draining, so the durability check runs after it
        // joins).
        overlay.seal_slot(2).unwrap();
        overlay.seal_slot(3).unwrap();
        drop(overlay);
        assert!(worker.join().is_ok());
        assert_eq!(base.bank_slot(), 3);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
