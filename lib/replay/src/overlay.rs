use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::thread::{Builder, JoinHandle};
use std::time::{Duration, Instant};

use ::metrics::counter;
use bm_store::{
    AccountLocation, AccountView, AccountWrite, AccountsStore, Checkpoint, Result as StoreResult,
};
use crossbeam_channel::{Receiver, Sender};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_clock::Slot;
use solana_pubkey::Pubkey;
use thiserror::Error;

use crate::metrics::{
    OVERLAY_ACCOUNTS_WRITTEN, OVERLAY_FLUSH_STAGE_COUNT, OVERLAY_FLUSH_STAGE_NS,
    OVERLAY_SLOTS_COMMITTED,
};
use crate::read_cache::ReadCache;

/// Bound sealed-slot memory while the single store writer drains canonical
/// account changes.
const FLUSH_QUEUE_CAPACITY: usize = 64;

/// Shared, conservative retained-account budget, not a full-process RSS bound.
pub const MAX_RETAINED_BYTES: u64 = 8 << 30;

/// Regression floor for an explicit override: smaller diagnosis budgets are
/// refused in favor of the default so a malformed value cannot wedge startup.
const MIN_RETAINED_BYTES: u64 = 32 << 20;

/// Effective retained-budget limit (diagnosis/ops surface): defaults to
/// [`MAX_RETAINED_BYTES`]; `BM_MAX_RETAINED_BYTES` (parsed once, u64 bytes,
/// floored at [`MIN_RETAINED_BYTES`]) overrides it. Callers must compare
/// against the live budget limit, not the const, wherever the cap drives
/// behavior.
pub fn max_retained_bytes() -> u64 {
    static LIMIT: OnceLock<u64> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BM_MAX_RETAINED_BYTES")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .filter(|bytes| *bytes >= MIN_RETAINED_BYTES)
            .unwrap_or(MAX_RETAINED_BYTES)
    })
}

#[derive(Debug, Error)]
pub enum OverlayError {
    #[error("write authority violation: {0}")]
    Authority(&'static str),
    #[error(transparent)]
    Store(#[from] bm_store::StoreError),
    #[error("flush worker stopped")]
    FlushStopped,
    #[error("flush worker failed: {0}")]
    FlushFailed(String),
    #[error("retained account budget exceeded: requested {requested}, used {used}, limit {limit}")]
    RetentionExceeded {
        requested: u64,
        used: u64,
        limit: u64,
    },
}

type Result<T> = std::result::Result<T, OverlayError>;

/// Owner for one retained-budget reservation. Optional program cache owners
/// have lifetime subquotas; other owners share the global limit. Untagged sites
/// report as [`RetainedOwner::Other`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum RetainedOwner {
    AnchorMeta,
    AnchorPreimage,
    PendingWrite,
    ScratchWrite,
    FrozenView,
    BankState,
    ProgramCache,
    ProgramCacheMetadata,
    Selection,
    StatusBank,
    Registry,
    Commitment,
    Evidence,
    Gossip,
    Other,
}

impl RetainedOwner {
    pub const COUNT: usize = 15;
    pub const ALL: [RetainedOwner; Self::COUNT] = [
        RetainedOwner::AnchorMeta,
        RetainedOwner::AnchorPreimage,
        RetainedOwner::PendingWrite,
        RetainedOwner::ScratchWrite,
        RetainedOwner::FrozenView,
        RetainedOwner::BankState,
        RetainedOwner::ProgramCache,
        RetainedOwner::ProgramCacheMetadata,
        RetainedOwner::Selection,
        RetainedOwner::StatusBank,
        RetainedOwner::Registry,
        RetainedOwner::Commitment,
        RetainedOwner::Evidence,
        RetainedOwner::Gossip,
        RetainedOwner::Other,
    ];
    pub fn key(self) -> &'static str {
        match self {
            RetainedOwner::AnchorMeta => "anchor_meta",
            RetainedOwner::AnchorPreimage => "anchor_preimage",
            RetainedOwner::PendingWrite => "pending_write",
            RetainedOwner::ScratchWrite => "scratch_write",
            RetainedOwner::FrozenView => "frozen_view",
            RetainedOwner::BankState => "bank_state",
            RetainedOwner::ProgramCache => "program_cache",
            RetainedOwner::ProgramCacheMetadata => "program_cache_metadata",
            RetainedOwner::Selection => "selection",
            RetainedOwner::StatusBank => "status_bank",
            RetainedOwner::Registry => "registry",
            RetainedOwner::Commitment => "commitment",
            RetainedOwner::Evidence => "evidence",
            RetainedOwner::Gossip => "gossip",
            RetainedOwner::Other => "other",
        }
    }

    /// Default cache quotas. Runtime consumers use `RetainedBudget::cache_quota`
    /// to include that budget's opt-in payload multiplier.
    pub(crate) fn cache_quota(self, global_limit: u64) -> Option<u64> {
        match self {
            Self::ProgramCache => Some((global_limit / 64) * 7),
            Self::ProgramCacheMetadata => Some(global_limit / 64),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub(crate) struct RetainedBudget {
    used: AtomicU64,
    limit: AtomicU64,
    owners: [AtomicU64; RetainedOwner::COUNT],
    program_cache_multiplier: u64,
}

impl Default for RetainedBudget {
    fn default() -> Self {
        // Tests configure individual budgets, never process-global environment.
        #[cfg(test)]
        let multiplier = TEST_PROGRAM_CACHE_MULTIPLIER.get();
        #[cfg(not(test))]
        let multiplier = match std::env::var("BM_PROGRAM_CACHE_MULTIPLIER") {
            Ok(value) => parse_program_cache_multiplier(Some(&value)),
            Err(std::env::VarError::NotPresent) => parse_program_cache_multiplier(None),
            Err(error) => panic!("BM_PROGRAM_CACHE_MULTIPLIER: {error}"),
        };
        Self::with_program_cache_multiplier(max_retained_bytes(), multiplier)
    }
}

#[cfg(test)]
thread_local! {
    static TEST_PROGRAM_CACHE_MULTIPLIER: std::cell::Cell<u64> = const { std::cell::Cell::new(1) };
}

/// Construct a real store/driver fixture with a chosen immutable cache tier,
/// without process environment races or mutating quotas after allocation.
#[cfg(test)]
pub(crate) fn with_test_program_cache_multiplier<T>(
    multiplier: u64,
    create: impl FnOnce() -> T,
) -> T {
    assert!((1..=3).contains(&multiplier));
    struct Restore(u64);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_PROGRAM_CACHE_MULTIPLIER.set(self.0);
        }
    }
    let _restore = Restore(TEST_PROGRAM_CACHE_MULTIPLIER.replace(multiplier));
    create()
}

fn parse_program_cache_multiplier(value: Option<&str>) -> u64 {
    match value {
        None | Some("1") => 1,
        Some("2") => 2,
        Some("3") => 3,
        Some(value) => panic!("BM_PROGRAM_CACHE_MULTIPLIER must be 1, 2, or 3; got {value:?}"),
    }
}

impl RetainedBudget {
    fn with_program_cache_multiplier(limit: u64, multiplier: u64) -> Self {
        assert!((1..=3).contains(&multiplier));
        Self {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(limit),
            owners: std::array::from_fn(|_| AtomicU64::new(0)),
            program_cache_multiplier: multiplier,
        }
    }

    /// Lifetime quota across all ancestors/private leases, inside the same
    /// global ceiling. Metadata and publication headroom do not scale.
    pub(crate) fn cache_quota(&self, owner: RetainedOwner) -> Option<u64> {
        owner.cache_quota(self.limit()).map(|quota| {
            if owner == RetainedOwner::ProgramCache {
                quota * self.program_cache_multiplier
            } else {
                quota
            }
        })
    }

    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn limit(&self) -> u64 {
        self.limit.load(Ordering::Acquire)
    }

    /// Current per-owner reservations (diagnostic snapshot; per-owner
    /// values are individually ordered, only their sum is atomic-consistent).
    pub fn owner_bytes(&self, owner: RetainedOwner) -> u64 {
        self.owners[owner as usize].load(Ordering::Acquire)
    }

    /// Rebind the ceiling without touching outstanding charges. Test seam;
    /// production derives the limit once at startup (`BM_MAX_RETAINED_BYTES`).
    #[cfg(test)]
    pub(crate) fn set_limit(&self, limit: u64) {
        self.limit.store(limit, Ordering::Release);
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: u64) -> Result<RetainedCharge> {
        self.reserve_as(RetainedOwner::Other, bytes)
    }

    pub(crate) fn reserve_as(
        self: &Arc<Self>,
        owner: RetainedOwner,
        bytes: u64,
    ) -> Result<RetainedCharge> {
        self.reserve_below_as(owner, bytes, self.limit())
    }

    /// Reserve atomically against a soft ceiling without letting concurrent
    /// optional callers consume the headroom intended for required state.
    /// (Untagged variant retained for the budget unit tests.)
    #[cfg(test)]
    pub(crate) fn reserve_below(
        self: &Arc<Self>,
        bytes: u64,
        ceiling: u64,
    ) -> Result<RetainedCharge> {
        self.reserve_below_as(RetainedOwner::Other, bytes, ceiling)
    }

    pub(crate) fn reserve_below_as(
        self: &Arc<Self>,
        owner: RetainedOwner,
        bytes: u64,
        ceiling: u64,
    ) -> Result<RetainedCharge> {
        let limit = ceiling.min(self.limit());
        let quota = self.cache_quota(owner);
        if let Some(quota) = quota {
            self.owners[owner as usize]
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_add(bytes).filter(|&next| next <= quota)
                })
                .map_err(|used| OverlayError::RetentionExceeded {
                    requested: bytes,
                    used,
                    limit: quota,
                })?;
        }
        let reservation = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|&next| next <= limit)
            })
            .map_err(|used| OverlayError::RetentionExceeded {
                requested: bytes,
                used,
                limit,
            });
        if let Err(error) = reservation {
            if quota.is_some() {
                self.owners[owner as usize].fetch_sub(bytes, Ordering::AcqRel);
            }
            return Err(error);
        }
        if quota.is_none() {
            self.owners[owner as usize].fetch_add(bytes, Ordering::AcqRel);
        }
        Ok(RetainedCharge(Arc::new(RetainedReservation {
            budget: self.clone(),
            bytes,
            owner,
        })))
    }
}

/// Sender-free RAII reservation. Clones share one charge until the last drops.
/// Keep this with the retained allocation, not with each bank referencing it.
#[derive(Clone, Debug)]
pub struct RetainedCharge(Arc<RetainedReservation>);

#[derive(Debug)]
struct RetainedReservation {
    budget: Arc<RetainedBudget>,
    bytes: u64,
    owner: RetainedOwner,
}

impl RetainedCharge {
    pub fn bytes(&self) -> u64 {
        self.0.bytes
    }

    #[cfg(test)]
    pub(crate) fn reservation_layout_for_test(&self) -> std::alloc::Layout {
        std::alloc::Layout::for_value(self.0.as_ref())
    }
}

impl Drop for RetainedReservation {
    fn drop(&mut self) {
        // Never acquire overlay locks here: the last owner can drop under hot.
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
        self.budget.owners[self.owner as usize].fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Conservative per-key retention estimate, including deletes/absence, account
/// headers, allocation headers and small-map capacity slack. Distinct retained
/// objects may overcount shared data; this deliberately is not an RSS census.
pub(crate) fn retained_account_bytes(account: Option<&AccountSharedData>) -> u64 {
    let metadata = 4 * (size_of::<(Pubkey, Option<OverlayAccount>, RetainedCharge)>() + 1)
        + size_of::<RetainedReservation>()
        + size_of::<Vec<u8>>()
        + 4 * size_of::<usize>();
    (metadata as u64).saturating_add(account.map_or(0, |account| account.capacity() as u64))
}

#[derive(Clone)]
pub struct OverlayAccount {
    pub account: AccountSharedData,
    pub slot: Slot,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverlayAccountLocation {
    /// Rooted, not yet flushed writes in live observer replay (not active-slot scratch).
    Hot,
    HotTombstone,
    /// Active private scratch or a retained frozen ancestor delta, including
    /// tombstones. Pinned canonical preimages are a separate location.
    Scratch,
    /// Historical canonical value (or saved absence) retained by a RAM pin.
    PinnedPreimage,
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
    #[cfg(test)]
    fail_next_flush: AtomicBool,
    authority: Mutex<WriteAuthority>,
    checkpointed: AtomicBool,
    base: Arc<AccountsStore>,
    writes: RwLock<HotState>,
    retained: Arc<RetainedBudget>,
    /// Per-slot net write-sets drained one-per-slot by sealing. The live
    /// `commit_observer_bank` stages an authenticated rooted bank then seals
    /// immediately. Compatibility canonical staging may accumulate writes
    /// before sealing. Active retained-slot writes live in private scratch and
    /// frozen views, not here. Only the single feed thread touches this buffer.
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
    /// hot-path facade emit). `get_scratch` counts active/frozen delta hits;
    /// `get_hot` counts rooted unflushed hits in live replay; `get_base` counts
    /// durable fallback attempts (including cache). Preimages are separate.
    read_stats: ReadStats,
    /// Cumulative `commit_slot` nanoseconds (flush worker), swapped out at the
    /// feed's metrics cadence — no per-flush facade emit on the write path.
    flush_commit_ns: AtomicU64,
    flush_stats: Mutex<FlushStats>,
    /// Exactly BM_FLUSH_SEED_TIMING=1, sampled at spawn. Only this diagnostic
    /// adds per-account clocks; cache.store itself is unchanged.
    flush_seed_timing: bool,
}

/// Fixed-cardinality wall-clock diagnostics, in nanoseconds. Published once per
/// returned request (no panic samples), then drained by the feed. `error` means
/// the enclosing operation returned an error, not that every stage failed.
/// Worker stages include slot AND shutdown checkpoint requests, never barriers.
/// prepare builds borrowed AccountWrites; commit times commit_slot (no fsync
/// attribution); cleanup includes hot-lock wait, seeding, tracing and unlock;
/// cache_seed is nested in cleanup, counts only timed cache.store calls (including
/// replacement/drop/accounting/shard wait), not deletes or newer hot entries.
/// teardown drops borrowed writes then the request and its retained charges on
/// both success/error. worker_total encloses all those stages and bookkeeping.
/// submit includes sealing's pending drain through send return; send is nested
/// and includes backpressure. Both exclude preflight check_flush_error failures.
/// ack stages cover barrier replies: receipt_to_send starts when
/// the worker receives the barrier (NOT the preceding slot); send_to_resume is
/// pre-send Instant to caller select return, including channel/scheduler delay.
/// receipt_to_send counts send attempts by channel result; send_to_resume counts
/// received replies only, before the caller's existing flush-error check.
/// Counts are stage invocations, not accounts except cache_seed. Empty requests
/// still count prepare/commit/cleanup/teardown. Seed timing is opt-in; all other
/// clocks are per-request and enabled by default. Snapshots are coherent.
#[derive(Default)]
pub(crate) struct FlushStats {
    samples: [[FlushSample; 11]; 2],
}

const FLUSH_STAGES: [&str; 11] = [
    "prepare",
    "commit",
    "hot_lock_wait",
    "cleanup",
    "cache_seed",
    "teardown",
    "worker_total",
    "submit",
    "send",
    "receipt_to_send",
    "send_to_resume",
];

#[derive(Clone, Copy, Default)]
struct FlushSample {
    ns: u64,
    count: u64,
}

impl FlushStats {
    /// Feed cadence only; never called by the flush worker or account loop.
    pub(crate) fn emit(self) {
        for (outcome, samples) in ["ok", "error"].into_iter().zip(self.samples) {
            for (stage, sample) in FLUSH_STAGES.into_iter().zip(samples) {
                counter!(OVERLAY_FLUSH_STAGE_NS, "stage" => stage, "outcome" => outcome)
                    .increment(sample.ns);
                counter!(OVERLAY_FLUSH_STAGE_COUNT, "stage" => stage, "outcome" => outcome)
                    .increment(sample.count);
            }
        }
    }
}

fn flush_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn flush_sample(samples: &mut [FlushSample; 11], stage: usize, duration: Duration) {
    samples[stage].ns = samples[stage].ns.saturating_add(flush_ns(duration));
    samples[stage].count += 1;
}

impl OverlayInner {
    fn record_flush(&self, samples: [FlushSample; 11], error: bool) {
        let mut stats = self.flush_stats.lock().unwrap();
        for (sum, sample) in stats.samples[usize::from(error)].iter_mut().zip(samples) {
            sum.ns = sum.ns.saturating_add(sample.ns);
            sum.count = sum.count.saturating_add(sample.count);
        }
    }
}

enum WriteAuthority {
    Canonical,
    Observer(Arc<()>),
}

/// Private capability for the existing writer, never another store writer.
pub(crate) struct ObserverStoreAuthority(Arc<()>);

#[derive(Default)]
struct ReadStats {
    get_scratch: AtomicU64,
    get_hot: AtomicU64,
    get_base: AtomicU64,
    /// Flushed accounts seeded into the read cache during the warm hand-off.
    base_cache_seed: AtomicU64,
}

/// A snapshot of the overlay read-path counters accumulated since the last
/// [`OverlayStore::take_read_stats`] call, plus current cache occupancy.
#[derive(Default)]
pub struct ReadStatsSnapshot {
    /// Active scratch/frozen-delta hits, including tombstones; swap-delta.
    pub get_scratch: u64,
    pub get_hot: u64,
    pub get_base: u64,
    /// Entry hits, including negative hits returning None when opted in.
    pub base_cache_hit: u64,
    pub base_cache_miss: u64,
    pub base_cache_evicts: u64,
    pub base_cache_seed: u64,
    /// Current accounted cache bytes, not a delta or allocator/RSS measurement.
    pub base_cache_bytes: u64,
    /// Fixed-cardinality opt-in diagnostics; see ReadCacheStats for event scope.
    pub base_cache_negative_hit: u64,
    pub base_cache_negative_refill: u64,
    pub base_cache_durable_not_found: u64,
    pub base_cache_absence_enabled: bool,
}

/// Net write-set buffered per slot until `seal_slot`. Keyed by pubkey so
/// repeated writes to the same account within a slot telescope to the
/// final value (last-write-wins), matching the single per-slot
/// `commit_slot`. Live observer root application stages and seals each rooted
/// bank; compatibility canonical staging can buffer multiple unsealed slots.
/// Unrooted retained execution remains in scratch/frozen views.
#[derive(Default)]
struct PendingSlot {
    actions: HashMap<Pubkey, PendingAction>,
    charges: HashMap<Pubkey, RetainedCharge>,
}

enum PendingAction {
    Write(AccountSharedData),
    Delete,
}

struct FlushRequest {
    slot: Slot,
    writes: Vec<(Pubkey, AccountSharedData)>,
    deletes: Vec<Pubkey>,
    _charges: Vec<RetainedCharge>,
    /// Present only in the final queue item of a controlled shutdown.
    checkpoint: Option<Checkpoint>,
    /// Fatal-evidence FIFO barrier. A barrier carries no store mutation and is
    /// acknowledged only after every prior sealed-slot request has completed.
    barrier: Option<Sender<Instant>>,
}

#[derive(Clone)]
enum HotEntry {
    Account(OverlayAccount),
    /// A staged delete shadowing the base until its slot flushes.
    Deleted {
        slot: Slot,
    },
}

/// Account changes not yet handed off to the durable delta: rooted unflushed
/// values in live observer replay. Compatibility staging may also leave unsealed
/// entries here. Pins retain their own history.
#[derive(Default)]
struct HotState {
    entries: HashMap<Pubkey, HotEntry>,
    generation: u64,
    // Keep registration/header bytes charged until lazy weak-reference reaping.
    anchors: Vec<(Weak<SnapshotAnchor>, RetainedCharge)>,
}

struct SnapshotAnchor {
    generation: u64,
    preimages: Mutex<HashMap<Pubkey, PinnedEntry>>,
}

struct PinnedEntry {
    saved: Arc<SavedPreimage>,
    _charge: RetainedCharge,
}

struct SavedPreimage {
    value: Option<OverlayAccount>,
    _charge: RetainedCharge,
}

/// An immutable view of the canonical accounts at registration, without a full
/// snapshot or a flush sender. Descendants may share this handle. Callers must
/// rotate/drop old anchors as roots advance; retained history is budgeted, not
/// automatically evicted. Direct AccountsStore account mutations bypass pins
/// and are unsupported after registration.
#[derive(Clone)]
pub struct PinnedOverlayReader {
    inner: Arc<OverlayInner>,
    anchor: Arc<SnapshotAnchor>,
}

impl bm_bridge::BankAccountReader for PinnedOverlayReader {
    fn get(
        &self,
        pubkey: &[u8; 32],
    ) -> std::result::Result<Option<bm_bridge::BridgeAccount>, bm_bridge::AccountReadError> {
        self.get(&Pubkey::new_from_array(*pubkey))
            .map(|account| {
                account.map(|entry| bm_bridge::BridgeAccount {
                    lamports: entry.account.lamports(),
                    owner: entry.account.owner().to_bytes(),
                    executable: entry.account.executable(),
                    rent_epoch: entry.account.rent_epoch(),
                    data: entry.account.data().to_vec(),
                })
            })
            .map_err(|error| bm_bridge::AccountReadError::Store(error.to_string()))
    }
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
        self.resolve_with_hot(&hot, pubkey, true)
    }

    /// Caller keeps hot read/write locked through resolution, even without W2.
    /// Never re-lock hot here (in particular when called by stage preflight).
    fn resolve_with_hot(
        &self,
        hot: &HotState,
        pubkey: &Pubkey,
        refill: bool,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        if let Some(entry) = hot.entries.get(pubkey).cloned() {
            self.read_stats.get_hot.fetch_add(1, Ordering::Relaxed);
            return Ok(match entry {
                HotEntry::Account(account) => (Some(account), OverlayAccountLocation::Hot),
                HotEntry::Deleted { .. } => (None, OverlayAccountLocation::HotTombstone),
            });
        }
        self.read_stats.get_base.fetch_add(1, Ordering::Relaxed);
        if let Some(cache) = &self.read_cache
            && let Some(value) = cache.load(pubkey)
        {
            return Ok((
                value.map(|(account, slot)| OverlayAccount { account, slot }),
                OverlayAccountLocation::ReadCache,
            ));
        }
        self.base.get_with_location(pubkey).map(|(view, location)| {
            let overlay = view.map(account_from_view);
            if overlay.is_none()
                && let Some(cache) = &self.read_cache
            {
                cache.record_durable_not_found();
            }
            #[cfg(test)]
            tests::AFTER_BASE_READ.with(|hook| {
                if let Some(hook) = hook.borrow_mut().take() {
                    hook();
                }
            });
            if refill && let Some(cache) = &self.read_cache {
                #[cfg(test)]
                tests::BEFORE_CACHE_FILL.with(|hook| {
                    if let Some(hook) = hook.borrow_mut().take() {
                        hook();
                    }
                });
                cache.store_value(
                    *pubkey,
                    overlay
                        .as_ref()
                        .map(|overlay| (overlay.account.clone(), overlay.slot)),
                );
            }
            (overlay, overlay_location(location))
        })
    }
}

impl PinnedOverlayReader {
    /// Count only the resolving frozen delta, never a pinned preimage/fallback.
    pub(crate) fn record_scratch_hit(&self) {
        self.inner
            .read_stats
            .get_scratch
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Preserve the complete account and its original modification slot. A
    /// saved absence terminates lookup; it never falls through to newer state.
    pub fn get(&self, pubkey: &Pubkey) -> StoreResult<Option<OverlayAccount>> {
        self.get_with_location(pubkey).map(|(account, _)| account)
    }

    pub fn get_with_location(
        &self,
        pubkey: &Pubkey,
    ) -> StoreResult<(Option<OverlayAccount>, OverlayAccountLocation)> {
        // Lock order is hot -> anchor. Release anchor before the cache/base
        // lookup, but retain hot so a miss cannot cross canonical staging.
        let hot = self.inner.writes.read().unwrap();
        if let Some(entry) = self.anchor.preimages.lock().unwrap().get(pubkey) {
            return Ok((
                entry.saved.value.clone(),
                OverlayAccountLocation::PinnedPreimage,
            ));
        }
        #[cfg(test)]
        tests::BEFORE_PIN_FALLBACK.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        self.inner.resolve_with_hot(&hot, pubkey, true)
    }

    /// Point-in-time check of staging generation, not bank identity or an
    /// authorization to race a later stage. Every successful stage, including
    /// an empty batch, advances generation; failed stages and flushes do not.
    pub fn is_current(&self) -> bool {
        self.inner.writes.read().unwrap().generation == self.anchor.generation
    }

    /// Same shared pool and lifetime contract as
    /// [`OverlayStore::reserve_retained_bytes`], without retaining a sender.
    pub fn reserve_retained_bytes(&self, bytes: u64) -> Result<RetainedCharge> {
        self.inner.retained.reserve(bytes)
    }

    /// Owner-tagged [`Self::reserve_retained_bytes`] (diagnostic breakdown).
    pub fn reserve_retained_as(&self, owner: RetainedOwner, bytes: u64) -> Result<RetainedCharge> {
        self.inner.retained.reserve_as(owner, bytes)
    }

    /// Shared pool usage; see [`OverlayStore::retained_bytes`] for exclusions.
    pub fn retained_bytes(&self) -> u64 {
        self.inner.retained.used.load(Ordering::Acquire)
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
/// Opt in with exactly `BM_TRACE_BIRTHS=1`; sampled once on first use.
fn runtime_trace_set() -> Option<&'static RwLock<HashSet<Pubkey>>> {
    static SET: OnceLock<Option<RwLock<HashSet<Pubkey>>>> = OnceLock::new();
    SET.get_or_init(|| new_birth_trace_set(std::env::var("BM_TRACE_BIRTHS").ok().as_deref()))
        .as_ref()
}

fn new_birth_trace_set(value: Option<&str>) -> Option<RwLock<HashSet<Pubkey>>> {
    (value == Some("1")).then(|| RwLock::new(HashSet::new()))
}

/// With `BM_TRACE_BIRTHS=1`, trace `pubkey` until the ring rolls it out.
pub fn trace_birth(pubkey: Pubkey) {
    let Some(runtime) = runtime_trace_set() else {
        return;
    };
    const BIRTH_RING: usize = 256;
    static RING: Mutex<VecDeque<Pubkey>> = Mutex::new(VecDeque::new());
    let mut ring = RING.lock().unwrap();
    if ring.len() == BIRTH_RING
        && let Some(evicted) = ring.pop_front()
    {
        runtime.write().unwrap().remove(&evicted);
        tracing::debug!(%evicted, "birth trace evicted from bounded ring");
    }
    ring.push_back(pubkey);
    runtime.write().unwrap().insert(pubkey);
}

/// Whether `pubkey` is traced (named env set or opt-in recent-birth ring).
pub fn account_traced(pubkey: &Pubkey) -> bool {
    account_traced_in(pubkey, account_trace_set(), runtime_trace_set())
}

fn account_traced_in(
    pubkey: &Pubkey,
    named: &HashSet<Pubkey>,
    runtime: Option<&RwLock<HashSet<Pubkey>>>,
) -> bool {
    // Disabled births never acquire a runtime lock; named traces still work.
    named.contains(pubkey)
        || runtime.is_some_and(|runtime| runtime.read().unwrap().contains(pubkey))
}

#[cfg(test)]
pub(crate) fn on_next_prefetch_read(hook: Box<dyn FnOnce()>) {
    tests::BEFORE_PREFETCH_READ.with(|next| *next.borrow_mut() = Some(hook));
}

impl OverlayStore {
    #[cfg(test)]
    pub(crate) fn evict_read_ahead_test_key(&self, key: &Pubkey) {
        if let Some(cache) = &self.inner.read_cache {
            cache.remove(key);
        }
    }
    /// Current durable W2 hint only. Never consults or changes a bank's pinned
    /// preimages, scratch, nonce, fee payer, status, or initial-state tracking.
    /// Returns (counter index, copied payload bytes): read, in-memory hit,
    /// oversized record, admission refusal, or optional read error respectively.
    pub(crate) fn prefetch_durable(&self, key: &Pubkey, cap: usize) -> (usize, usize) {
        let Some(cache) = &self.inner.read_cache else {
            return (3, 0);
        };
        let Ok(hot) = self.inner.writes.read() else {
            return (3, 0);
        };
        if self.inner.flush_failed.load(Ordering::Acquire) {
            return (3, 0);
        }
        if hot.entries.contains_key(key) {
            return (1, 0);
        }
        let fill = match cache.reserve_fill(*key, cap) {
            Ok(Some(fill)) => fill,
            Ok(None) => return (1, 0),
            Err(()) => return (3, 0),
        };
        // Store locks deliberately retain their existing poison semantics. An
        // optional read must not surface that panic before required execution;
        // catch inside the hot/shard guards so neither is newly poisoned.
        let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            #[cfg(test)]
            tests::BEFORE_PREFETCH_READ.with(|hook| {
                if let Some(hook) = hook.borrow_mut().take() {
                    hook();
                }
            });
            self.inner.base.get_bounded(key, cap)
        }));
        match read {
            Ok(Ok(bm_store::BoundedAccountRead::Value(value))) => {
                if value.is_none() {
                    cache.record_durable_not_found();
                }
                let bytes = value.as_ref().map_or(0, |view| view.data.len());
                let value = value.map(account_from_view).map(|a| (a.account, a.slot));
                fill.publish(value);
                (0, bytes)
            }
            Ok(Ok(bm_store::BoundedAccountRead::TooLarge(_))) => (2, 0),
            _ => (4, 0),
        }
    }

    /// Memory-only, nonblocking lookahead hint. Inspect current hot/W2 keys,
    /// including tombstones/absence, never bank scratch or historical values.
    /// A true result conveys no account state and must be rechecked by the
    /// worker under its normal hot guard and W2 admission reservation.
    pub(crate) fn prefetch_candidate_hint(&self, key: &Pubkey) -> bool {
        let Some(cache) = &self.inner.read_cache else {
            return false;
        };
        let Ok(hot) = self.inner.writes.try_read() else {
            return false;
        };
        !self.inner.flush_failed.load(Ordering::Acquire)
            && !hot.entries.contains_key(key)
            && cache.prefetch_miss_hint(key)
    }

    /// `read_cache_bytes` is the W2 base read-cache byte budget; `0` disables it.
    pub fn spawn(base: Arc<AccountsStore>, read_cache_bytes: usize) -> (Self, OverlayFlushWorker) {
        let (flush_tx, flush_rx) = crossbeam_channel::bounded(FLUSH_QUEUE_CAPACITY);
        let (stopped_tx, flush_stopped) = crossbeam_channel::bounded(0);
        let read_cache = (read_cache_bytes > 0).then(|| ReadCache::new(read_cache_bytes));
        let inner = Arc::new(OverlayInner {
            #[cfg(test)]
            fail_next_flush: AtomicBool::new(false),
            authority: Mutex::new(WriteAuthority::Canonical),
            checkpointed: AtomicBool::new(false),
            base,
            writes: RwLock::new(HotState::default()),
            retained: Arc::new(RetainedBudget::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            flush_stats: Mutex::new(FlushStats::default()),
            flush_seed_timing: std::env::var("BM_FLUSH_SEED_TIMING").as_deref() == Ok("1"),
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

    /// Pin the current account view, not an arbitrary historical slot. The
    /// coordinator must call at the desired canonical bank boundary. Pins in
    /// the same staging generation share one empty-on-registration anchor.
    pub fn pin_current(&self) -> Result<PinnedOverlayReader> {
        self.check_flush_error()?;
        let mut hot = self.inner.writes.write().unwrap();
        hot.anchors.retain(|(anchor, _)| anchor.strong_count() != 0);
        let capacity = hot.anchors.len().saturating_mul(2);
        hot.anchors.shrink_to(capacity);
        let current = hot
            .anchors
            .last()
            .and_then(|(anchor, _)| anchor.upgrade())
            .filter(|anchor| anchor.generation == hot.generation);
        let anchor = match current {
            Some(anchor) => anchor,
            None => {
                let bytes = size_of::<SnapshotAnchor>()
                    + 4 * size_of::<(Weak<SnapshotAnchor>, RetainedCharge)>()
                    + size_of::<RetainedReservation>()
                    + 4 * size_of::<usize>();
                let charge = self.reserve_retained_as(RetainedOwner::AnchorMeta, bytes as u64)?;
                let anchor = Arc::new(SnapshotAnchor {
                    generation: hot.generation,
                    preimages: Mutex::new(HashMap::new()),
                });
                hot.anchors.push((Arc::downgrade(&anchor), charge));
                anchor
            }
        };
        Ok(PinnedOverlayReader {
            inner: self.inner.clone(),
            anchor,
        })
    }

    /// Reserve from the same conservative 8-GiB pool as pin history. Callers
    /// retaining frozen deltas must include their metadata and own the charge
    /// for the allocation's lifetime. No eviction/recovery is performed here.
    pub fn reserve_retained_bytes(&self, bytes: u64) -> Result<RetainedCharge> {
        self.inner.retained.reserve(bytes)
    }

    /// Owner-tagged [`Self::reserve_retained_bytes`] (diagnostic breakdown).
    pub fn reserve_retained_as(&self, owner: RetainedOwner, bytes: u64) -> Result<RetainedCharge> {
        self.inner.retained.reserve_as(owner, bytes)
    }

    /// Per-owner reservation snapshot for the breakdown gauges.
    pub fn retained_owner_bytes(&self, owner: RetainedOwner) -> u64 {
        self.inner.retained.owner_bytes(owner)
    }

    pub(crate) fn retention_budget(&self) -> Arc<RetainedBudget> {
        self.inner.retained.clone()
    }

    pub(crate) fn require_canonical_authority(&self) -> Result<()> {
        if matches!(
            *self.inner.authority.lock().unwrap(),
            WriteAuthority::Canonical
        ) {
            Ok(())
        } else {
            Err(OverlayError::Authority(
                "canonical execution is disabled for observer-root authority",
            ))
        }
    }

    /// Charged retained bytes, including dead weak registrations until reaped.
    /// Includes protected hot/pending writes and their flush-queue ownership.
    /// Excludes W2 and transient SVM/read buffers.
    pub fn retained_bytes(&self) -> u64 {
        self.inner.retained.used.load(Ordering::Acquire)
    }

    /// Live shared-budget ceiling ([`max_retained_bytes`] unless rebinding).
    pub fn retained_limit(&self) -> u64 {
        self.inner.retained.limit()
    }

    /// Rebind the shared retained-budget ceiling without touching charges.
    /// Test seam for high-water deferral and release regressions.
    #[cfg(test)]
    pub(crate) fn set_retained_limit(&self, limit: u64) {
        self.inner.retained.set_limit(limit);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_flush(&self) {
        self.inner.fail_next_flush.store(true, Ordering::Release);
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
            .map(|value| match value {
                Some((_, slot)) => format!("cache=hit(slot={slot})"),
                None => "cache=hit(absent)".to_string(),
            })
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

    /// Count only the resolving active scratch entry, including a tombstone.
    pub(crate) fn record_scratch_hit(&self) {
        self.inner
            .read_stats
            .get_scratch
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Swap the read-path counters to 0 and return the delta since the last
    /// call. Emitted at the feed's log cadence (not per read) so the hot path
    /// stays an atomic add. Cache bytes are loaded, not reset. Zero hot hits in
    /// a sample does not imply hot lookup is impossible: pins can fall through
    /// to rooted writes while a flush is pending. See [`ReadStats`].
    pub fn take_read_stats(&self) -> ReadStatsSnapshot {
        let s = &self.inner.read_stats;
        let cache = self
            .inner
            .read_cache
            .as_ref()
            .map(|c| c.take_stats())
            .unwrap_or_default();
        ReadStatsSnapshot {
            get_scratch: s.get_scratch.swap(0, Ordering::Relaxed),
            get_hot: s.get_hot.swap(0, Ordering::Relaxed),
            get_base: s.get_base.swap(0, Ordering::Relaxed),
            base_cache_hit: cache.hits,
            base_cache_miss: cache.misses,
            base_cache_evicts: cache.evicts,
            base_cache_seed: s.base_cache_seed.swap(0, Ordering::Relaxed),
            base_cache_bytes: cache.data_size,
            base_cache_negative_hit: cache.negative_hits,
            base_cache_negative_refill: cache.negative_refills,
            base_cache_durable_not_found: cache.durable_not_found,
            base_cache_absence_enabled: cache.absence_enabled,
        }
    }

    /// Stage a batch of account writes for `slot` into the hot map
    /// **synchronously** (so intra-slot read-after-write across entries is
    /// immediate) and record them in the per-slot pending buffer. Durability is
    /// deferred to `seal_slot`: nothing is sent to the flush worker here, so a
    /// slot lands as exactly one atomic `commit_slot`. A zero-lamport write is a
    /// delete (the only way an account is removed during replay).
    /// Pin preimage reads and budget reservations finish before canonical
    /// mutation. A returned error leaves hot/pending values, W2 contents and
    /// staging generation unchanged; the caller remains responsible for fatal
    /// handling rather than retrying a consumed canonical scratch.
    pub fn stage_commit(&self, slot: Slot, writes: Vec<(Pubkey, AccountSharedData)>) -> Result<()> {
        let authority = self.inner.authority.lock().unwrap();
        if !matches!(*authority, WriteAuthority::Canonical) {
            return Err(OverlayError::Authority(
                "canonical staging is disabled for observer-root authority",
            ));
        }
        self.stage_commit_inner(slot, writes)
    }

    fn stage_commit_inner(
        &self,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
    ) -> Result<()> {
        if self.inner.checkpointed.load(Ordering::Acquire) {
            return Err(OverlayError::Authority(
                "account writes after checkpoint submission",
            ));
        }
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
        let mut hot = self.inner.writes.write().unwrap();
        // Reserve the complete unsealed batch before changing pins, hot state,
        // or pending writes. Charges follow the single writer through flush.
        let mut charges = HashMap::new();
        for (pubkey, account) in &writes {
            charges.insert(
                *pubkey,
                self.reserve_retained_as(
                    RetainedOwner::PendingWrite,
                    retained_account_bytes((account.lamports() != 0).then_some(account)),
                )?,
            );
        }
        let next_generation = hot
            .generation
            .checked_add(1)
            .expect("staging generation overflow");
        if !hot.anchors.is_empty() {
            let mut anchors = Vec::new();
            hot.anchors.retain(|(anchor, _)| {
                if let Some(anchor) = anchor.upgrade() {
                    anchors.push(anchor);
                    true
                } else {
                    false
                }
            });
            let capacity = hot.anchors.len().saturating_mul(2);
            hot.anchors.shrink_to(capacity);
            if !anchors.is_empty() {
                // Preflight ALL reads/reservations before changing canonical
                // hot/pending/cache state or any anchor. Failed plans refund on
                // drop. Lock order: pending -> hot -> one anchor (or cache/base).
                let mut seen = HashSet::new();
                let mut captures = Vec::new();
                for (pubkey, _) in &writes {
                    if !seen.insert(*pubkey) {
                        continue;
                    }
                    let mut saved: Option<Arc<SavedPreimage>> = None;
                    for (index, anchor) in anchors.iter().enumerate() {
                        if anchor.preimages.lock().unwrap().contains_key(pubkey) {
                            continue;
                        }
                        let saved = match &saved {
                            Some(saved) => saved.clone(),
                            None => {
                                let value = self.inner.resolve_with_hot(&hot, pubkey, false)?.0;
                                let charge = self.reserve_retained_as(
                                    RetainedOwner::AnchorPreimage,
                                    retained_account_bytes(
                                        value.as_ref().map(|value| &value.account),
                                    ),
                                )?;
                                let captured = Arc::new(SavedPreimage {
                                    value,
                                    _charge: charge,
                                });
                                saved = Some(captured.clone());
                                captured
                            }
                        };
                        let charge = self.reserve_retained_as(
                            RetainedOwner::AnchorPreimage,
                            retained_account_bytes(None),
                        )?;
                        captures.push((
                            index,
                            *pubkey,
                            PinnedEntry {
                                saved,
                                _charge: charge,
                            },
                        ));
                    }
                }
                for (index, pubkey, entry) in captures {
                    anchors[index]
                        .preimages
                        .lock()
                        .unwrap()
                        .insert(pubkey, entry);
                }
            }
        }
        let pending_slot = pending.entry(slot).or_default();
        pending_slot.charges.extend(charges);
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
            #[cfg(test)]
            tests::AFTER_STAGE_WRITE.with(|hook| {
                if let Some(hook) = hook.borrow_mut().take() {
                    hook();
                }
            });
            if traced_delete {
                tracing::warn!(slot, %pubkey, action = "DELETE", "TRACE stage_commit");
            }
        }
        hot.generation = next_generation;
        Ok(())
    }

    /// Drain the slot's accumulated writes into one `FlushRequest` and hand it
    /// to the canonical writer. Always sends, even with no account changes, so
    /// `bank_slot` advances at a full-slot boundary. The worker removes matching
    /// hot entries after the batch commits. Root application seals slots in
    /// ascending order (the pending map above the sealed floor is the unrooted
    /// RAM layer); the caller guarantees the slot's root evidence.
    pub fn seal_slot(&self, slot: Slot) -> Result<()> {
        let authority = self.inner.authority.lock().unwrap();
        if !matches!(*authority, WriteAuthority::Canonical) {
            return Err(OverlayError::Authority(
                "canonical sealing is disabled for observer-root authority",
            ));
        }
        self.seal_slot_inner(slot)
    }

    fn seal_slot_inner(&self, slot: Slot) -> Result<()> {
        self.check_flush_error()?;
        let submit_start = Instant::now();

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
            (
                writes,
                deletes,
                slot_pending.charges.into_values().collect(),
            )
        });
        drop(pending);
        self.inner.sealed_floor.fetch_max(slot, Ordering::AcqRel);
        let (writes, deletes, charges) = actions.unwrap_or_default();

        let send_start = Instant::now();
        let result = self
            .flush_tx
            .send(FlushRequest {
                slot,
                writes,
                deletes,
                _charges: charges,
                checkpoint: None,
                barrier: None,
            })
            .map_err(|_| OverlayError::FlushStopped);
        let mut samples = [FlushSample::default(); 11];
        flush_sample(&mut samples, 8, send_start.elapsed());
        flush_sample(&mut samples, 7, submit_start.elapsed());
        self.inner.record_flush(samples, result.is_err());
        result
    }

    /// Queue the one reusable checkpoint after every sealed slot write. FIFO
    /// ordering makes the checkpoint and account image describe the same slot.
    /// Compatibility canonical authority only; live observer shutdown uses
    /// `checkpoint_observer` with the writer capability.
    pub fn checkpoint_on_shutdown(&self, slot: Slot, checkpoint: Checkpoint) -> Result<()> {
        let authority = self.inner.authority.lock().unwrap();
        if !matches!(*authority, WriteAuthority::Canonical) {
            return Err(OverlayError::Authority(
                "canonical checkpoint disabled after observer authority transfer",
            ));
        }
        self.checkpoint_inner(slot, checkpoint)
    }

    fn checkpoint_inner(&self, slot: Slot, checkpoint: Checkpoint) -> Result<()> {
        self.check_flush_error()?;
        if self.inner.checkpointed.swap(true, Ordering::AcqRel) {
            return Err(OverlayError::Authority("checkpoint already submitted"));
        }
        self.flush_tx
            .send(FlushRequest {
                slot,
                writes: Vec::new(),
                deletes: Vec::new(),
                _charges: Vec::new(),
                checkpoint: Some(checkpoint),
                barrier: None,
            })
            .map_err(|_| OverlayError::FlushStopped)
    }

    pub(crate) fn enable_observer_authority(&self, root: Slot) -> Result<ObserverStoreAuthority> {
        self.check_flush_worker()?;
        let mut authority = self.inner.authority.lock().unwrap();
        if !matches!(*authority, WriteAuthority::Canonical) {
            return Err(OverlayError::Authority(
                "observer authority already enabled",
            ));
        }
        if self.inner.checkpointed.load(Ordering::Acquire) {
            return Err(OverlayError::Authority(
                "cannot enable authority on a closed checkpoint",
            ));
        }
        if !self.inner.pending.lock().unwrap().is_empty() {
            return Err(OverlayError::Authority(
                "unrooted canonical pending writes remain",
            ));
        }
        self.drain_for_fatal_evidence()?;
        if self.inner.base.bank_slot() != root
            || !self.inner.writes.read().unwrap().entries.is_empty()
        {
            return Err(OverlayError::Authority(
                "observer authority requires the drained exact store root",
            ));
        }
        let id = Arc::new(());
        *authority = WriteAuthority::Observer(id.clone());
        self.inner.sealed_floor.store(root, Ordering::Release);
        Ok(ObserverStoreAuthority(id))
    }

    pub(crate) fn commit_observer_bank(
        &self,
        token: &ObserverStoreAuthority,
        slot: Slot,
        writes: Vec<(Pubkey, AccountSharedData)>,
    ) -> Result<()> {
        let authority = self.inner.authority.lock().unwrap();
        if !matches!(&*authority, WriteAuthority::Observer(id) if Arc::ptr_eq(id, &token.0)) {
            return Err(OverlayError::Authority("foreign observer-root writer"));
        }
        if !self.inner.pending.lock().unwrap().is_empty() {
            return Err(OverlayError::Authority(
                "observer root mixed with pending writes",
            ));
        }
        self.stage_commit_inner(slot, writes)?;
        self.seal_slot_inner(slot)
    }

    pub(crate) fn checkpoint_observer(
        &self,
        token: &ObserverStoreAuthority,
        slot: Slot,
        checkpoint: Checkpoint,
    ) -> Result<()> {
        let authority = self.inner.authority.lock().unwrap();
        if !matches!(&*authority, WriteAuthority::Observer(id) if Arc::ptr_eq(id, &token.0)) {
            return Err(OverlayError::Authority("foreign observer-root checkpoint"));
        }
        if !self.inner.pending.lock().unwrap().is_empty() || self.inner.base.bank_slot() != slot {
            return Err(OverlayError::Authority(
                "observer checkpoint is not at the drained root",
            ));
        }
        self.checkpoint_inner(slot, checkpoint)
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
                _charges: Vec::new(),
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
        if let Ok(sent) = &result {
            let mut samples = [FlushSample::default(); 11];
            flush_sample(&mut samples, 10, sent.elapsed());
            self.inner.record_flush(samples, false);
        }
        self.check_flush_error()?;
        result.map(|_| ())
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

    /// Underlying single-version store for durability/fatal diagnostics. Direct
    /// account mutation bypasses cache/pin invariants; replay must stage/seal
    /// through this overlay rather than calling `AccountsStore::commit_slot`.
    pub fn base(&self) -> &Arc<AccountsStore> {
        &self.inner.base
    }

    /// Bounded summaries of the hot (not yet flushed) tier for the fatal-evidence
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

    /// Cumulative nanoseconds inside successful `commit_slot` calls (including
    /// shutdown checkpoints), swapped to 0 each read. Excludes failed calls and
    /// cleanup; source-level wall time, not an fsync measurement.
    pub fn take_flush_commit_ns(&self) -> u64 {
        self.inner.flush_commit_ns.swap(0, Ordering::Relaxed)
    }

    pub(crate) fn take_flush_stats(&self) -> FlushStats {
        std::mem::take(&mut *self.inner.flush_stats.lock().unwrap())
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.hot_len() == 0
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
        let received = Instant::now();
        if let Some(done) = &request.barrier {
            let sent = Instant::now();
            let result = done.send(sent);
            let mut samples = [FlushSample::default(); 11];
            flush_sample(&mut samples, 9, sent.duration_since(received));
            inner.record_flush(samples, result.is_err());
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
    let start = Instant::now();
    let mut samples = [FlushSample::default(); 11];
    let mut writes = Vec::new();
    let result = (|| {
        #[cfg(test)]
        if inner.fail_next_flush.swap(false, Ordering::AcqRel) {
            return Err(OverlayError::FlushFailed(
                "injected sole-writer storage failure".into(),
            ));
        }
        let prepare_start = Instant::now();
        writes = request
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
        flush_sample(&mut samples, 0, prepare_start.elapsed());
        let commit_start = Instant::now();
        let result = inner.base.commit_slot(
            request.slot,
            &writes,
            &request.deletes,
            request.checkpoint.as_ref(),
        );
        let commit_elapsed = commit_start.elapsed();
        flush_sample(&mut samples, 1, commit_elapsed);
        result?;
        inner
            .flush_commit_ns
            .fetch_add(flush_ns(commit_elapsed), Ordering::Relaxed);
        if request.checkpoint.is_none() {
            counter!(OVERLAY_SLOTS_COMMITTED).increment(1);
            counter!(OVERLAY_ACCOUNTS_WRITTEN).increment(request.writes.len() as u64);
            let cleanup_start = Instant::now();
            complete_flush(
                inner,
                request.slot,
                &request.writes,
                &request.deletes,
                &mut samples,
            );
            flush_sample(&mut samples, 3, cleanup_start.elapsed());
        }
        Ok(())
    })();
    let teardown_start = Instant::now();
    drop(writes);
    drop(request);
    flush_sample(&mut samples, 5, teardown_start.elapsed());
    flush_sample(&mut samples, 6, start.elapsed());
    inner.record_flush(samples, result.is_err());
    result
}

fn complete_flush(
    inner: &OverlayInner,
    slot: Slot,
    writes: &[(Pubkey, AccountSharedData)],
    deletes: &[Pubkey],
    samples: &mut [FlushSample; 11],
) {
    let lock_start = Instant::now();
    let mut hot = inner.writes.write().unwrap();
    flush_sample(samples, 2, lock_start.elapsed());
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
            let seed_start = inner.flush_seed_timing.then(Instant::now);
            cache.store(*pubkey, flushed.account, flushed.slot);
            if let Some(start) = seed_start {
                flush_sample(samples, 4, start.elapsed());
            }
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

    #[test]
    fn birth_trace_requires_exact_opt_in() {
        for value in [
            None,
            Some(""),
            Some("0"),
            Some("true"),
            Some(" 1"),
            Some("1 "),
        ] {
            assert!(new_birth_trace_set(value).is_none(), "{value:?}");
        }
        let runtime = new_birth_trace_set(Some("1")).unwrap();
        assert!(runtime.read().unwrap().is_empty());
    }

    #[test]
    fn account_trace_named_and_opt_in_birth_selection() {
        let named_key = Pubkey::new_unique();
        let birth = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let named = HashSet::from([named_key]);
        assert!(account_traced_in(&named_key, &named, None));
        assert!(!account_traced_in(&birth, &named, None));
        assert!(!account_traced_in(&other, &HashSet::new(), None));

        let runtime = new_birth_trace_set(Some("1")).unwrap();
        runtime.write().unwrap().insert(birth);
        assert!(account_traced_in(&birth, &named, Some(&runtime)));
        assert!(!account_traced_in(&other, &named, Some(&runtime)));
        runtime.write().unwrap().remove(&birth);
        assert!(!account_traced_in(&birth, &named, Some(&runtime)));

        // Named membership short-circuits even when the birth lock is held.
        let _writer = runtime.write().unwrap();
        assert!(account_traced_in(&named_key, &named, Some(&runtime)));
    }

    #[test]
    fn program_cache_multiplier_is_strict_and_bounded() {
        assert_eq!(parse_program_cache_multiplier(None), 1);
        for (value, multiplier) in [("1", 1), ("2", 2), ("3", 3)] {
            assert_eq!(parse_program_cache_multiplier(Some(value)), multiplier);
            let budget = RetainedBudget::with_program_cache_multiplier(8 << 30, multiplier);
            assert_eq!(budget.limit(), 8 << 30);
            assert_eq!(
                budget.cache_quota(RetainedOwner::ProgramCache),
                Some((896 << 20) * multiplier)
            );
            assert_eq!(
                budget.cache_quota(RetainedOwner::ProgramCacheMetadata),
                Some(128 << 20)
            );
            // Division-first arithmetic stays bounded even at u64::MAX and
            // rounds tiny budgets down rather than inventing minimum capacity.
            for limit in [0, 63, 64, 65, u64::MAX] {
                let budget = RetainedBudget::with_program_cache_multiplier(limit, multiplier);
                let payload = budget.cache_quota(RetainedOwner::ProgramCache).unwrap();
                let metadata = budget
                    .cache_quota(RetainedOwner::ProgramCacheMetadata)
                    .unwrap();
                assert_eq!(payload, (limit / 64) * 7 * multiplier);
                assert_eq!(metadata, limit / 64);
                assert!(payload + metadata <= limit - (limit >> 4));
            }
        }
        for invalid in [
            "",
            "0",
            "4",
            "-1",
            "+2",
            "02",
            "2.0",
            " 2",
            "3\n",
            "18446744073709551616",
        ] {
            assert!(
                std::panic::catch_unwind(|| parse_program_cache_multiplier(Some(invalid))).is_err()
            );
        }
    }

    #[test]
    fn program_cache_multiplier_three_preserves_ancestor_charges_and_publication_runway() {
        use RetainedOwner::{ProgramCache, ProgramCacheMetadata};
        let budget = Arc::new(RetainedBudget::with_program_cache_multiplier(64 * 1024, 3));
        let ceiling = budget.limit() - (budget.limit() >> 4);
        let quota = budget.cache_quota(ProgramCache).unwrap();
        assert_eq!(quota, 21 * 1024);
        let ancestor = budget
            .reserve_below_as(ProgramCache, quota, ceiling)
            .unwrap();
        let private_lease = ancestor.clone();
        drop(ancestor); // Deselection cannot revoke the private/ancestor lease.
        assert_eq!(budget.owner_bytes(ProgramCache), quota);
        assert!(budget.reserve_below_as(ProgramCache, 1, ceiling).is_err());
        let metadata = budget
            .reserve_below_as(ProgramCacheMetadata, 1024, ceiling)
            .unwrap();
        assert!(
            budget
                .reserve_below_as(ProgramCacheMetadata, 1, ceiling)
                .is_err()
        );
        drop(private_lease);
        assert_eq!(budget.owner_bytes(ProgramCache), 0);

        // Global pressure binds below the larger payload quota. Concurrent
        // admissions must leave the exact existing 1/16 publication runway.
        let required = budget.reserve(49 * 1024).unwrap();
        let start = Arc::new(std::sync::Barrier::new(33));
        let workers: Vec<_> = (0..32)
            .map(|_| {
                let budget = budget.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    budget.reserve_below_as(ProgramCache, 1024, ceiling)
                })
            })
            .collect();
        start.wait();
        let charges: Vec<_> = workers
            .into_iter()
            .filter_map(|worker| worker.join().unwrap().ok())
            .collect();
        assert_eq!(charges.len(), 10);
        assert_eq!(budget.used(), ceiling);
        assert_eq!(budget.owner_bytes(ProgramCache), 10 * 1024);
        // Failed global admissions refunded their provisional owner claims.
        let publication = budget.reserve(budget.limit() - ceiling).unwrap();
        assert_eq!(budget.used(), budget.limit());
        assert!(budget.reserve(1).is_err());
        assert!(
            budget
                .reserve_below_as(ProgramCache, u64::MAX, ceiling)
                .is_err()
        );
        let pinned = charges[0].clone();
        drop(charges);
        assert_eq!(budget.owner_bytes(ProgramCache), 1024);
        drop((pinned, publication, required, metadata));
        assert_eq!(budget.used(), 0);
        assert!(
            RetainedOwner::ALL
                .iter()
                .all(|&owner| budget.owner_bytes(owner) == 0)
        );
        let reused = budget
            .reserve_below_as(ProgramCache, quota, ceiling)
            .unwrap();
        drop(reused);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn cache_lifetime_subquotas_are_atomic_separate_and_refunded() {
        assert_eq!(
            RetainedOwner::ProgramCache.cache_quota(8 << 30),
            Some(896 << 20)
        );
        assert_eq!(
            RetainedOwner::ProgramCacheMetadata.cache_quota(8 << 30),
            Some(128 << 20)
        );
        let budget = Arc::new(RetainedBudget::default());
        budget.set_limit(64 * 1024);
        let start = Arc::new(std::sync::Barrier::new(17));
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let budget = budget.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    budget.reserve_as(RetainedOwner::ProgramCache, 1024)
                })
            })
            .collect();
        start.wait();
        let charges: Vec<_> = handles
            .into_iter()
            .filter_map(|h| h.join().unwrap().ok())
            .collect();
        assert_eq!(charges.len(), 7);
        assert_eq!(budget.owner_bytes(RetainedOwner::ProgramCache), 7 * 1024);
        let metadata = budget
            .reserve_as(RetainedOwner::ProgramCacheMetadata, 1024)
            .unwrap();
        assert!(
            budget
                .reserve_as(RetainedOwner::ProgramCacheMetadata, 1)
                .is_err()
        );
        let mandatory = budget.reserve(56 * 1024).unwrap();
        assert_eq!(budget.used(), budget.limit());
        let clone = charges[0].clone();
        drop(charges);
        assert_eq!(budget.owner_bytes(RetainedOwner::ProgramCache), 1024);
        // Owner room exists, but global room does not: refund the owner claim.
        let rest = budget.reserve(6 * 1024).unwrap();
        assert!(
            budget
                .reserve_as(RetainedOwner::ProgramCache, 1024)
                .is_err()
        );
        assert_eq!(budget.owner_bytes(RetainedOwner::ProgramCache), 1024);
        drop((clone, metadata, mandatory, rest));
        assert_eq!(budget.used(), 0);
        assert!(
            RetainedOwner::ALL
                .iter()
                .all(|&owner| budget.owner_bytes(owner) == 0)
        );
    }

    #[test]
    fn concurrent_optional_reservations_preserve_required_byte_headroom() {
        let budget = Arc::new(RetainedBudget {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(100),
            owners: std::array::from_fn(|_| AtomicU64::new(0)),
            program_cache_multiplier: 1,
        });
        let start = Arc::new(std::sync::Barrier::new(9));
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let budget = budget.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    budget.reserve_below(10, 60)
                })
            })
            .collect();
        start.wait();
        let optional: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect();
        assert_eq!(optional.iter().filter(|charge| charge.is_ok()).count(), 6);
        assert_eq!(budget.used(), 60);
        let required = budget.reserve(40).unwrap();
        assert_eq!(budget.used(), budget.limit());
        assert!(matches!(
            budget.reserve_below(1, u64::MAX),
            Err(OverlayError::RetentionExceeded { limit: 100, .. })
        ));
        assert!(budget.reserve_below(u64::MAX, u64::MAX).is_err());
        assert_eq!(budget.used(), 100);
        drop(required);
        drop(optional);
        assert_eq!(budget.used(), 0);
        assert!(matches!(
            budget.reserve_below(61, 60),
            Err(OverlayError::RetentionExceeded {
                used: 0,
                limit: 60,
                ..
            })
        ));
    }

    thread_local! {
        pub(super) static BEFORE_PREFETCH_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static BEFORE_CACHE_FILL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static AFTER_BASE_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static BEFORE_PIN_FALLBACK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static AFTER_STAGE_WRITE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
        pub(super) static AFTER_BARRIER_QUEUED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    fn test_account(lamports: u64, data: &[u8]) -> AccountSharedData {
        AccountSharedData::from(solana_account::Account {
            lamports,
            data: data.to_vec(),
            owner: Pubkey::new_unique(),
            executable: true,
            rent_epoch: 17,
        })
    }

    #[test]
    fn prefetch_refunds_oversize_error_and_refusal() {
        let large = Pubkey::new_unique();
        let bad = Pubkey::new_unique();
        let (base, dir) = landed_base(
            &[
                (large, test_account(1, &[7; 8192])),
                (bad, test_account(2, b"bad")),
            ],
            Some(bad),
        );
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
            Some(ReadCache::positive_only(32 * 1024));
        assert_eq!(overlay.prefetch_durable(&large, 4096), (2, 0));
        assert_eq!(overlay.prefetch_durable(&bad, 4096), (4, 0));
        BEFORE_PREFETCH_READ
            .with(|hook| *hook.borrow_mut() = Some(Box::new(|| panic!("optional store panic"))));
        assert_eq!(overlay.prefetch_durable(&large, 8192), (4, 0));
        assert_eq!(overlay.prefetch_durable(&large, 64 * 1024), (3, 0));
        assert_eq!(
            overlay
                .inner
                .read_cache
                .as_ref()
                .unwrap()
                .take_stats()
                .data_size,
            0
        );
        assert!(
            overlay.get(&bad).is_err(),
            "optional failure cannot hide required failure"
        );
        assert_eq!(overlay.prefetch_durable(&large, 8192), (0, 8192));
        assert_eq!(overlay.prefetch_durable(&large, 8192), (1, 0));
        drop((overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn prefetch_selection_skips_long_cached_prefix_and_bounds_borrowed_scan() {
        use crate::feed::{run_durable_read_ahead, select_durable_read_ahead};
        let key = |i: u32| {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&i.to_be_bytes());
            Pubkey::new_from_array(bytes)
        };
        let prefix: Vec<_> = (0..2048).map(key).collect();
        let cold: Vec<_> = (2048..2648).map(key).collect();
        let value = test_account(10, b"cached");
        let initial: Vec<_> = prefix
            .iter()
            .step_by(2)
            .map(|key| (*key, value.clone()))
            .collect();
        let (base, dir) = landed_base(&initial, None);
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
            Some(ReadCache::with_negative_entries(1 << 20));
        // Fill positive and negative entries from their actual durable states.
        for key in &prefix {
            overlay.get(key).unwrap();
        }
        let hot = key(3000);
        let tombstone = key(3001);
        overlay
            .stage_commit(101, vec![(hot, value), (tombstone, test_account(0, b""))])
            .unwrap();
        let baseline = overlay.retained_bytes();
        {
            let _guard = overlay.inner.writes.write().unwrap();
            assert!(
                !overlay.prefetch_candidate_hint(&cold[0]),
                "busy hot state must decline without waiting"
            );
        }
        overlay.take_read_stats();
        let examined = std::cell::Cell::new(0);
        let candidates = prefix
            .iter()
            .cycle()
            .take(8192)
            .chain([&hot, &tombstone])
            .chain(cold.iter().flat_map(|key| [key, key]))
            .inspect(|_| examined.set(examined.get() + 1));
        let (charge, selected) = select_durable_read_ahead(&overlay, candidates);
        assert_eq!(selected, cold[..512]);
        assert_eq!(examined.get(), 8192 + 2 + 1023);
        assert_eq!(overlay.retained_bytes(), baseline + 128 * 1024);
        let stats = overlay.take_read_stats();
        assert_eq!(
            (
                stats.get_hot,
                stats.get_base,
                stats.base_cache_hit,
                stats.base_cache_miss
            ),
            (0, 0, 0, 0),
            "selection never invokes the resolver"
        );
        drop((selected, charge));
        assert_eq!(overlay.retained_bytes(), baseline);

        let examined = std::cell::Cell::new(0);
        let (charge, selected) = select_durable_read_ahead(
            &overlay,
            prefix
                .iter()
                .cycle()
                .take(32768)
                .chain(cold.iter())
                .inspect(|_| examined.set(examined.get() + 1)),
        );
        assert!(selected.is_empty());
        assert_eq!(examined.get(), 32768);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let (result, stats) = run_durable_read_ahead(&overlay, &pool, &selected, || 17);
        assert_eq!(result, 17);
        assert_eq!(
            stats, [0; 6],
            "fully cached lookahead launches no durable I/O"
        );
        drop((selected, charge));
        assert_eq!(overlay.retained_bytes(), baseline);

        // Required pressure refuses before even advancing the borrowed iterator.
        let budget = overlay.retention_budget();
        let pressure = budget.reserve(budget.limit() - baseline).unwrap();
        let (charge, selected) = select_durable_read_ahead(
            &overlay,
            cold.iter()
                .inspect(|_| panic!("selection before metadata admission")),
        );
        assert!(charge.is_none());
        assert!(selected.is_empty());
        drop(pressure);
        drop((overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Own-file Linux experiment only. Refuses a warm starting file rather than
    /// claiming that advisory eviction guarantees cold reads. No drop_caches.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "manual Linux own-file cold read-ahead benchmark"]
    fn benchmark_durable_readahead_own_file_cold() {
        use std::os::fd::AsRawFd;
        let accounts: Vec<_> = (0..512u16)
            .map(|i| {
                let mut key = [0u8; 32];
                key[..2].copy_from_slice(&i.to_be_bytes());
                (
                    Pubkey::new_from_array(key),
                    test_account(1, &[7; 16 * 1024]),
                )
            })
            .collect();
        let (base, dir) = landed_base(&accounts, None);
        drop(base);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join("accounts/100.0"))
            .unwrap();
        file.sync_all().unwrap();
        let len = file.metadata().unwrap().len() as usize;
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        for treatment in [false, true, true, false] {
            // Previous iteration's store and mappings are dropped before advice.
            assert_eq!(
                unsafe {
                    libc::posix_fadvise(
                        file.as_raw_fd(),
                        0,
                        len as libc::off_t,
                        libc::POSIX_FADV_DONTNEED,
                    )
                },
                0
            );
            let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            assert!(page_size > 0);
            let map = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                )
            };
            assert_ne!(map, libc::MAP_FAILED);
            let mut residency = vec![0u8; len.div_ceil(page_size as usize)];
            let result = unsafe { libc::mincore(map, len, residency.as_mut_ptr()) };
            assert_eq!(unsafe { libc::munmap(map, len) }, 0);
            assert_eq!(result, 0);
            let resident = residency.iter().filter(|&&byte| byte & 1 != 0).count();
            assert_eq!(resident, 0, "own-file advice did not produce a cold sample");
            let base = Arc::new(AccountsStore::open(&dir).unwrap());
            let (mut overlay, rx) = overlay_without_worker(base);
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
                Some(ReadCache::positive_only(16 << 20));
            let start = Instant::now();
            let (charge, keys) = if treatment {
                crate::feed::select_durable_read_ahead(
                    &overlay,
                    accounts.iter().map(|(key, _)| key),
                )
            } else {
                (None, Vec::new())
            };
            let (_, stats) = crate::feed::run_durable_read_ahead(&overlay, &pool, &keys, || {
                for (key, expected) in &accounts {
                    // Simulated serialized handler work; this is an I/O overlap
                    // experiment, not a mainnet/SVM throughput claim.
                    std::thread::sleep(Duration::from_micros(100));
                    assert_eq!(overlay.get(key).unwrap().unwrap().account, *expected);
                }
            });
            drop((keys, charge));
            eprintln!(
                "own_file_cold treatment={treatment} elapsed_us={} reads={} hits={} oversize={} refusals={} errors={} bytes={}",
                start.elapsed().as_micros(),
                stats[0] + stats[2] + stats[4],
                stats[1],
                stats[2],
                stats[3],
                stats[4],
                stats[5]
            );
            drop((overlay, rx));
        }
        drop(file);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn prefetch_blocks_mutation_preserves_positive_and_absent_pins() {
        for (present, delete) in [(false, false), (true, false), (true, true)] {
            let key = Pubkey::new_unique();
            let old = test_account(10, b"old");
            let initial = if present {
                vec![(key, old.clone())]
            } else {
                vec![]
            };
            let (base, dir) = landed_base(&initial, None);
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
                Some(ReadCache::with_negative_entries(1 << 20));
            let pin = overlay.pin_current().unwrap();
            let new = test_account(if delete { 0 } else { 20 }, b"new");
            std::thread::scope(|scope| {
                let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
                let (release_tx, release_rx) = crossbeam_channel::bounded(1);
                let reader = &overlay;
                let read = scope.spawn(move || {
                    BEFORE_PREFETCH_READ.with(|hook| {
                        *hook.borrow_mut() = Some(Box::new(move || {
                            ready_tx.send(()).unwrap();
                            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        }))
                    });
                    reader.prefetch_durable(&key, 4096)
                });
                ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(overlay.inner.writes.try_write().is_err());
                assert!(
                    overlay
                        .inner
                        .read_cache
                        .as_ref()
                        .unwrap()
                        .take_stats()
                        .data_size
                        >= 4096
                );
                let writer = &overlay;
                let new = new.clone();
                let write = scope.spawn(move || writer.stage_commit(101, vec![(key, new)]));
                release_tx.send(()).unwrap();
                assert_eq!(read.join().unwrap().0, 0);
                write.join().unwrap().unwrap();
            });
            assert_account(pin.get(&key).unwrap(), present.then_some((&old, 100)));
            assert_account(overlay.get(&key).unwrap(), (!delete).then_some((&new, 101)));
            assert_eq!(overlay.prefetch_durable(&key, 4096), (1, 0));
            let positive_pin = overlay.pin_current().unwrap();
            overlay
                .stage_commit(102, vec![(key, test_account(0, b""))])
                .unwrap();
            assert_eq!(overlay.prefetch_durable(&key, 4096), (1, 0));
            assert!(overlay.get(&key).unwrap().is_none());
            let absent_pin = overlay.pin_current().unwrap();
            let recreated = test_account(30, b"recreated");
            overlay
                .stage_commit(103, vec![(key, recreated.clone())])
                .unwrap();
            assert_account(
                positive_pin.get(&key).unwrap(),
                (!delete).then_some((&new, 101)),
            );
            assert!(absent_pin.get(&key).unwrap().is_none());
            assert_account(pin.get(&key).unwrap(), present.then_some((&old, 100)));
            assert_account(overlay.get(&key).unwrap(), Some((&recreated, 103)));
            drop((pin, positive_pin, absent_pin, overlay, rx, base));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    // The store's base_round_trip_through_landed_appendvec fixture, reduced to
    // supplied keys. An invalid index offset injects a read error before staging.
    fn landed_base(
        accounts: &[(Pubkey, AccountSharedData)],
        corrupt: Option<Pubkey>,
    ) -> (Arc<AccountsStore>, std::path::PathBuf) {
        let dir = temp_store_dir();
        let accounts_dir = bm_store::accounts_dir(&dir).unwrap();
        let mut av = Vec::new();
        let mut shards: BTreeMap<u8, Vec<bm_store::IndexEntry>> = BTreeMap::new();
        for (key, account) in accounts {
            let offset = av.len() as u64;
            av.extend_from_slice(&0u64.to_le_bytes());
            av.extend_from_slice(&(account.data().len() as u64).to_le_bytes());
            av.extend_from_slice(key.as_ref());
            av.extend_from_slice(&account.lamports().to_le_bytes());
            av.extend_from_slice(&account.rent_epoch().to_le_bytes());
            av.extend_from_slice(account.owner().as_ref());
            av.push(u8::from(account.executable()));
            av.extend_from_slice(&[0; 7 + 32]);
            av.extend_from_slice(account.data());
            av.resize(av.len().next_multiple_of(8), 0);
            shards
                .entry(key.as_ref()[0])
                .or_default()
                .push(bm_store::IndexEntry {
                    pubkey: key.to_bytes(),
                    av_index: 0,
                    _pad: 0,
                    offset: if corrupt == Some(*key) {
                        u64::MAX
                    } else {
                        offset
                    },
                });
        }
        std::fs::write(accounts_dir.join("100.0"), av).unwrap();
        for (shard, mut entries) in shards {
            entries.sort_by_key(|entry| entry.pubkey);
            bm_store::write_base_shard_index(&dir, shard, &entries).unwrap();
        }
        bm_store::write_base_registry(&dir, &["100.0".to_owned()]).unwrap();
        bm_store::write_bootstrap_meta(&dir, 100).unwrap();
        (Arc::new(AccountsStore::open(&dir).unwrap()), dir)
    }

    fn assert_account(
        actual: Option<OverlayAccount>,
        expected: Option<(&AccountSharedData, Slot)>,
    ) {
        assert_eq!(
            actual.map(|value| (value.account, value.slot)),
            expected.map(|(account, slot)| (account.clone(), slot)),
        );
    }

    #[test]
    fn negative_cache_live_counters_distinguish_events_and_reset() {
        for enabled in [false, true] {
            let present = Pubkey::new_unique();
            let missing = Pubkey::new_unique();
            let preflight = Pubkey::new_unique();
            let value = test_account(10, b"present");
            let (base, dir) = landed_base(&[(present, value)], None);
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache = Some(if enabled {
                ReadCache::with_negative_entries(1 << 20)
            } else {
                ReadCache::positive_only(1 << 20)
            });
            for _ in 0..2 {
                assert!(overlay.get(&missing).unwrap().is_none());
                assert!(overlay.get(&present).unwrap().is_some());
            }
            // Non-refilling preflight observes durable None but cannot seed W2.
            {
                let hot = overlay.inner.writes.read().unwrap();
                assert!(
                    overlay
                        .inner
                        .resolve_with_hot(&hot, &preflight, false)
                        .unwrap()
                        .0
                        .is_none()
                );
            }
            let stats = overlay.take_read_stats();
            assert_eq!(stats.base_cache_absence_enabled, enabled);
            assert_eq!(stats.get_base, 5);
            assert_eq!(
                (
                    stats.base_cache_negative_hit,
                    stats.base_cache_negative_refill,
                    stats.base_cache_durable_not_found
                ),
                if enabled { (1, 1, 2) } else { (0, 0, 0) }
            );
            assert_eq!(
                (stats.base_cache_hit, stats.base_cache_miss),
                if enabled { (2, 3) } else { (1, 4) }
            );
            assert_eq!(stats.base_cache_seed, 0);
            let reset = overlay.take_read_stats();
            assert_eq!(
                (
                    reset.base_cache_negative_hit,
                    reset.base_cache_negative_refill,
                    reset.base_cache_durable_not_found
                ),
                (0, 0, 0)
            );
            assert_eq!(reset.base_cache_absence_enabled, enabled);
            assert_eq!(reset.base_cache_bytes, stats.base_cache_bytes);
            drop((overlay, rx, base));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn negative_cache_absent_refill_blocks_creation_and_preserves_pins() {
        let key = Pubkey::new_unique();
        let (base, dir) = landed_base(&[], None);
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
            Some(ReadCache::with_negative_entries(1 << 20));
        let absent_pin = overlay.pin_current().unwrap();
        let new = test_account(9, b"created");
        std::thread::scope(|scope| {
            let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
            let (release_tx, release_rx) = crossbeam_channel::bounded(1);
            let reader = &overlay;
            let read = scope.spawn(move || {
                BEFORE_CACHE_FILL.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        ready_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                reader.get(&key).unwrap()
            });
            ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let blocked = overlay.inner.writes.try_write().is_err();
            let writer = &overlay;
            let new = new.clone();
            let write = scope.spawn(move || writer.stage_commit(101, vec![(key, new)]));
            release_tx.send(()).unwrap();
            assert!(read.join().unwrap().is_none());
            write.join().unwrap().unwrap();
            assert!(blocked, "creation cannot pass an old absent refill");
        });
        let cache = overlay.inner.read_cache.as_ref().unwrap();
        assert!(
            cache.load(&key).is_none(),
            "staging invalidates negative entry"
        );
        assert_account(overlay.get(&key).unwrap(), Some((&new, 101)));
        overlay.seal_slot(101).unwrap();
        flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
        assert!(absent_pin.get(&key).unwrap().is_none());
        assert_account(overlay.get(&key).unwrap(), Some((&new, 101)));
        let positive_pin = overlay.pin_current().unwrap();
        overlay
            .stage_commit(102, vec![(key, AccountSharedData::default())])
            .unwrap();
        assert!(cache.load(&key).is_none());
        assert!(overlay.get(&key).unwrap().is_none());
        assert!(
            cache.load(&key).is_none(),
            "hot tombstone does not seed cache"
        );
        overlay.seal_slot(102).unwrap();
        flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
        assert!(overlay.get(&key).unwrap().is_none());
        assert_eq!(cache.load(&key), Some(None));
        assert_account(positive_pin.get(&key).unwrap(), Some((&new, 101)));
        assert_eq!(
            cache.load(&key),
            Some(None),
            "old positive pin cannot seed W2"
        );
        let deleted_pin = overlay.pin_current().unwrap();
        overlay.stage_commit(103, vec![(key, new.clone())]).unwrap();
        assert!(cache.load(&key).is_none());
        overlay.seal_slot(103).unwrap();
        flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
        for pin in [&absent_pin, &deleted_pin] {
            assert!(pin.get(&key).unwrap().is_none());
            assert_account(overlay.get(&key).unwrap(), Some((&new, 103)));
        }
        assert_account(positive_pin.get(&key).unwrap(), Some((&new, 101)));
        drop((absent_pin, deleted_pin, positive_pin, overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn negative_cache_scratch_and_frozen_state_remain_authoritative() {
        use crate::observer::{FrozenAccountView, SpeculativeScratch};
        let present = Pubkey::new_unique();
        let absent = Pubkey::new_unique();
        let value = test_account(10, b"base");
        let (base, dir) = landed_base(&[(present, value.clone())], None);
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
            Some(ReadCache::with_negative_entries(1 << 20));
        let overlay = Arc::new(overlay);
        assert!(overlay.get(&absent).unwrap().is_none());
        assert!(overlay.get(&absent).unwrap().is_none());
        let stats = overlay.take_read_stats();
        assert_eq!(
            (stats.get_base, stats.base_cache_hit, stats.base_cache_miss),
            (2, 1, 1)
        );
        let parent = FrozenAccountView::anchor(100, overlay.pin_current().unwrap()).unwrap();
        let scratch = SpeculativeScratch::for_bank(overlay.clone(), 101, true).with_parent(parent);
        scratch.stage_write(absent, value.clone());
        scratch.stage_delete(present);
        assert!(
            overlay.prefetch_candidate_hint(&present),
            "scratch tombstone is not a durable-cache entry"
        );
        assert!(
            !overlay.prefetch_candidate_hint(&absent),
            "cached durable absence is present despite private creation"
        );
        assert_eq!(
            overlay.prefetch_durable(&present, 4096),
            (0, value.data().len())
        );
        assert_eq!(overlay.prefetch_durable(&absent, 4096), (1, 0));
        assert_account(scratch.get(&absent, 101).unwrap(), Some((&value, 101)));
        assert!(scratch.get(&present, 101).unwrap().is_none());
        scratch.freeze(&HashMap::from([
            (absent, value.clone()),
            (present, AccountSharedData::default()),
        ]));
        let frozen = scratch.take_frozen_view().unwrap();
        for _ in 0..2 {
            assert_account(frozen.get(&absent).unwrap(), Some((&value, 101)));
            assert!(frozen.get(&present).unwrap().is_none());
        }
        let cache = overlay.inner.read_cache.as_ref().unwrap();
        assert_eq!(
            cache.load(&absent),
            Some(None),
            "private write cannot seed current cache"
        );
        assert_eq!(
            cache.load(&present),
            Some(Some((value.clone(), 100))),
            "private delete cannot replace prefetched current durable value"
        );
        assert_account(overlay.get(&present).unwrap(), Some((&value, 100)));
        assert!(overlay.get(&absent).unwrap().is_none());
        drop((scratch, frozen, overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn negative_cache_errors_and_failed_stage_do_not_publish_absence() {
        let bad = Pubkey::new_unique();
        let absent = Pubkey::new_unique();
        let value = test_account(10, b"bad offset");
        let (base, dir) = landed_base(&[(bad, value.clone())], Some(bad));
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
            Some(ReadCache::with_negative_entries(1 << 20));
        let pin = overlay.pin_current().unwrap();
        let cache = overlay.inner.read_cache.as_ref().unwrap();
        for _ in 0..2 {
            assert!(overlay.get(&bad).is_err());
            assert!(cache.load(&bad).is_none());
        }
        assert!(
            overlay
                .stage_commit(101, vec![(absent, value.clone()), (bad, value)])
                .is_err()
        );
        assert!(
            cache.load(&absent).is_none(),
            "preflight absence cannot refill"
        );
        assert!(pin.is_current());
        assert!(pin.anchor.preimages.lock().unwrap().is_empty());
        assert!(overlay.is_empty());
        assert!(rx.try_recv().is_err());
        drop((pin, overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Real mmap base/index + delta lookup, same positive-cache control and hot
    /// guard in both arms. Timed loop includes every cold refill, result drop,
    /// and counter; fixture/key construction, cache teardown and assertions are
    /// outside. No prewarming of either cache. Alternating order limits drift.
    #[test]
    #[ignore = "manual release benchmark; synthetic repetition is not live evidence"]
    fn negative_cache_overlay_benchmark() {
        use std::hint::black_box;
        fn key(i: u64) -> Pubkey {
            let mut bytes = [0; 32];
            for j in 0..4 {
                bytes[j * 8..(j + 1) * 8].copy_from_slice(
                    &i.wrapping_mul(0x9e3779b97f4a7c15)
                        .rotate_left(j as u32 * 13)
                        .to_le_bytes(),
                );
            }
            Pubkey::new_from_array(bytes)
        }
        const READS: usize = 500_000;
        for population in [16_384, 262_144] {
            let value = test_account(10, &[7; 128]);
            let accounts: Vec<_> = (0..population).map(|i| (key(i), value.clone())).collect();
            let (base, dir) = landed_base(&accounts, None);
            for (case, missing_percent, unique) in [
                ("repeat_absent", 100, false),
                ("mixed_50", 50, false),
                ("mixed_10", 10, false),
                ("present_only", 0, false),
                ("cold_unique_absent", 100, true),
            ] {
                let keys: Vec<_> = (0..READS)
                    .map(|i| {
                        if i % 100 < missing_percent {
                            key(population + if unique { i as u64 } else { (i % 4096) as u64 })
                        } else {
                            key((i as u64) % population)
                        }
                    })
                    .collect();
                for round in 0..4 {
                    for negative in if round % 2 == 0 {
                        [false, true]
                    } else {
                        [true, false]
                    } {
                        let (mut overlay, rx) = overlay_without_worker(base.clone());
                        Arc::get_mut(&mut overlay.inner).unwrap().read_cache = Some(if negative {
                            ReadCache::with_negative_entries(128 << 20)
                        } else {
                            ReadCache::positive_only(128 << 20)
                        });
                        let start = Instant::now();
                        let mut found = 0;
                        for key in &keys {
                            found += usize::from(
                                black_box(overlay.get(black_box(key)).unwrap()).is_some(),
                            );
                        }
                        let elapsed = start.elapsed();
                        let stats = overlay.take_read_stats();
                        assert_eq!(found, READS / 100 * (100 - missing_percent));
                        assert_eq!(stats.base_cache_hit + stats.base_cache_miss, READS as u64);
                        assert_eq!(stats.base_cache_evicts, 0);
                        eprintln!(
                            "negative-cache population={population} case={case} round={round} negative={negative} ns/read={:.2} hits={} durable_reads={} bytes={}",
                            elapsed.as_nanos() as f64 / READS as f64,
                            stats.base_cache_hit,
                            stats.base_cache_miss,
                            stats.base_cache_bytes
                        );
                        drop((overlay, rx));
                    }
                }
            }
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn pinned_unread_base_values_and_absence_survive_flush_and_recreation() {
        for cache_bytes in [0, 1 << 20] {
            let written = Pubkey::new_unique();
            let deleted = Pubkey::new_unique();
            let created = Pubkey::new_unique();
            let unchanged = Pubkey::new_unique();
            let old = test_account(10, b"snapshot value");
            let new = test_account(20, b"canonical value");
            let (base, dir) = landed_base(
                &[
                    (written, old.clone()),
                    (deleted, old.clone()),
                    (unchanged, old.clone()),
                ],
                None,
            );
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
                (cache_bytes != 0).then(|| ReadCache::new(cache_bytes));
            let pin = overlay.pin_current().unwrap();
            assert!(pin.anchor.preimages.lock().unwrap().is_empty());
            overlay
                .stage_commit(
                    101,
                    vec![
                        (written, new.clone()),
                        (deleted, AccountSharedData::default()),
                        (created, new.clone()),
                    ],
                )
                .unwrap();
            assert!(!pin.is_current());
            overlay.seal_slot(101).unwrap();
            flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();

            // None of these keys was read through the pin before advancement.
            for key in [written, deleted] {
                let (value, location) = pin.get_with_location(&key).unwrap();
                assert_account(value, Some((&old, 100)));
                assert_eq!(location, OverlayAccountLocation::PinnedPreimage);
            }
            assert!(pin.get(&created).unwrap().is_none());
            assert_account(pin.get(&unchanged).unwrap(), Some((&old, 100)));
            assert_account(overlay.get(&written).unwrap(), Some((&new, 101)));
            assert!(overlay.get(&deleted).unwrap().is_none());
            assert_account(overlay.get(&created).unwrap(), Some((&new, 101)));
            assert_eq!(
                base.get_with_location(&deleted).unwrap().1,
                AccountLocation::DeltaTombstone
            );

            let after_delete = overlay.pin_current().unwrap();
            overlay
                .stage_commit(
                    102,
                    vec![
                        (deleted, new.clone()),
                        (created, AccountSharedData::default()),
                    ],
                )
                .unwrap();
            overlay.seal_slot(102).unwrap();
            flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
            assert!(after_delete.get(&deleted).unwrap().is_none());
            assert_account(after_delete.get(&created).unwrap(), Some((&new, 101)));
            assert_account(pin.get(&deleted).unwrap(), Some((&old, 100)));
            assert!(pin.get(&created).unwrap().is_none());
            assert_eq!(
                base.get_with_location(&created).unwrap().1,
                AccountLocation::Absent
            );
            // Historical reads never seed W2 with a preimage.
            assert_account(overlay.get(&deleted).unwrap(), Some((&new, 102)));
            assert!(overlay.get(&created).unwrap().is_none());
            drop(after_delete);
            drop(pin);
            drop(overlay);
            drop(rx);
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn pins_share_captures_and_keep_first_value_across_generations_and_old_flushes() {
        for cache_bytes in [0, 1 << 20] {
            let dir = temp_store_dir();
            let base = Arc::new(AccountsStore::open(&dir).unwrap());
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
                (cache_bytes != 0).then(|| ReadCache::new(cache_bytes));
            let key = Pubkey::new_unique();
            let old = test_account(1, b"hot original");
            let intermediate = test_account(2, b"intermediate");
            let new = test_account(3, b"final");
            overlay.stage_commit(1, vec![(key, old.clone())]).unwrap();
            let a = overlay.pin_current().unwrap();
            overlay.stage_commit(2, Vec::new()).unwrap();
            let b = overlay.pin_current().unwrap();
            assert!(!a.is_current());
            assert!(b.is_current());
            overlay
                .stage_commit(3, vec![(key, intermediate), (key, new.clone())])
                .unwrap();
            {
                let a_entries = a.anchor.preimages.lock().unwrap();
                let b_entries = b.anchor.preimages.lock().unwrap();
                assert_eq!(a_entries.len(), 1);
                assert_eq!(b_entries.len(), 1);
                assert!(Arc::ptr_eq(&a_entries[&key].saved, &b_entries[&key].saved));
                assert!(
                    Arc::ptr_eq(
                        &a_entries[&key]
                            .saved
                            .value
                            .as_ref()
                            .unwrap()
                            .account
                            .data_clone(),
                        &old.data_clone(),
                    ),
                    "capture must not copy hot account data"
                );
            }
            for slot in 1..=3 {
                overlay.seal_slot(slot).unwrap();
                flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
                assert_account(overlay.get(&key).unwrap(), Some((&new, 3)));
                assert_account(a.get(&key).unwrap(), Some((&old, 1)));
            }
            assert!(overlay.is_empty());
            let c = overlay.pin_current().unwrap();
            overlay
                .stage_commit(4, vec![(key, AccountSharedData::default())])
                .unwrap();
            let deleted = overlay.pin_current().unwrap();
            overlay.stage_commit(5, vec![(key, old.clone())]).unwrap();
            for slot in 4..=5 {
                overlay.seal_slot(slot).unwrap();
                flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
                assert_account(overlay.get(&key).unwrap(), Some((&old, 5)));
            }
            assert_account(c.get(&key).unwrap(), Some((&new, 3)));
            assert!(deleted.get(&key).unwrap().is_none());
            assert_account(b.get(&key).unwrap(), Some((&old, 1)));
            drop((a, b, c, deleted));
            drop(overlay);
            drop(rx);
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn pinned_fallback_and_refill_hold_hot_guard_with_and_without_w2() {
        for cache_bytes in [0, 1 << 20] {
            for before_base in [false, true] {
                let key = Pubkey::new_unique();
                let old = test_account(10, b"old");
                let (base, dir) = landed_base(&[(key, old.clone())], None);
                let (mut overlay, rx) = overlay_without_worker(base.clone());
                Arc::get_mut(&mut overlay.inner).unwrap().read_cache =
                    (cache_bytes != 0).then(|| ReadCache::new(cache_bytes));
                let pin = overlay.pin_current().unwrap();
                let reader = pin.clone();
                let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
                let (release_tx, release_rx) = crossbeam_channel::bounded(1);
                let (result_tx, result_rx) = crossbeam_channel::bounded(1);
                let thread = std::thread::spawn(move || {
                    let hook: Box<dyn FnOnce()> = Box::new(move || {
                        ready_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    });
                    if before_base {
                        BEFORE_PIN_FALLBACK.with(|cell| *cell.borrow_mut() = Some(hook));
                    } else {
                        AFTER_BASE_READ.with(|cell| *cell.borrow_mut() = Some(hook));
                    }
                    result_tx.send(reader.get(&key)).unwrap();
                });
                ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                let writer_blocked = overlay.inner.writes.try_write().is_err();
                let anchor_unlocked = pin.anchor.preimages.try_lock().is_ok();
                release_tx.send(()).unwrap();
                let result = result_rx
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap();
                thread.join().unwrap();
                assert!(writer_blocked, "fallback/refill must not release hot");
                assert!(anchor_unlocked, "do not hold anchor during storage lookup");
                assert_account(result, Some((&old, 100)));
                overlay
                    .stage_commit(101, vec![(key, AccountSharedData::default())])
                    .unwrap();
                overlay.seal_slot(101).unwrap();
                flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
                assert_account(pin.get(&key).unwrap(), Some((&old, 100)));
                assert!(overlay.get(&key).unwrap().is_none());
                drop(pin);
                drop(overlay);
                drop(rx);
                drop(base);
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[test]
    fn pin_registration_cannot_observe_a_partial_stage_batch() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, rx) = overlay_without_worker(base.clone());
        let overlay = Arc::new(overlay);
        let before = overlay.pin_current().unwrap();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();
        let value = test_account(10, b"new");
        let writer = overlay.clone();
        let writes = vec![(a, value.clone()), (b, value.clone())];
        let (ready_tx, ready_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        let (done_tx, done_rx) = crossbeam_channel::bounded(1);
        let write_thread = std::thread::spawn(move || {
            AFTER_STAGE_WRITE.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(move || {
                    ready_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                }))
            });
            done_tx.send(writer.stage_commit(1, writes)).unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let blocked = overlay.inner.writes.try_write().is_err();
        let reader = overlay.clone();
        let (pin_tx, pin_rx) = crossbeam_channel::bounded(1);
        let pin_thread = std::thread::spawn(move || pin_tx.send(reader.pin_current()).unwrap());
        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        let after = pin_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        write_thread.join().unwrap();
        pin_thread.join().unwrap();
        assert!(blocked);
        for key in [a, b] {
            assert!(before.get(&key).unwrap().is_none());
            assert_account(after.get(&key).unwrap(), Some((&value, 1)));
        }
        assert!(!before.is_current());
        assert!(after.is_current());
        drop((before, after));
        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pin_clones_share_budget_and_dead_registrations_reap_lazily() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, rx) = overlay_without_worker(base.clone());
        let a = overlay.pin_current().unwrap();
        let registration_bytes = overlay.retained_bytes();
        assert!(registration_bytes > 0);
        let b = overlay.pin_current().unwrap();
        let child = b.clone();
        assert!(Arc::ptr_eq(&a.anchor, &b.anchor));
        assert_eq!(overlay.retained_bytes(), registration_bytes);
        let charge = child.reserve_retained_bytes(123).unwrap();
        let charge_clone = charge.clone();
        assert_eq!(charge.bytes(), 123);
        assert_eq!(child.retained_bytes(), registration_bytes + 123);
        drop(charge);
        assert_eq!(overlay.retained_bytes(), registration_bytes + 123);
        drop(charge_clone);
        let key = Pubkey::new_unique();
        overlay
            .stage_commit(1, vec![(key, test_account(1, b""))])
            .unwrap();
        let retained = overlay.retained_bytes();
        assert!(
            retained > registration_bytes,
            "saved absence costs metadata bytes"
        );
        let weak = Arc::downgrade(&a.anchor);
        drop((a, b));
        assert!(weak.upgrade().is_some());
        assert_eq!(overlay.retained_bytes(), retained);
        assert!(child.get(&key).unwrap().is_none());
        drop(child);
        assert!(weak.upgrade().is_none());
        let pending_bytes = retained_account_bytes(Some(&test_account(1, b"")));
        assert_eq!(overlay.retained_bytes(), registration_bytes + pending_bytes);
        assert_eq!(overlay.inner.writes.read().unwrap().anchors.len(), 1);
        let next = overlay.pin_current().unwrap();
        assert_eq!(overlay.retained_bytes(), registration_bytes + pending_bytes);
        assert_eq!(overlay.inner.writes.read().unwrap().anchors.len(), 1);
        drop(next);
        overlay.stage_commit(2, Vec::new()).unwrap();
        assert_eq!(overlay.retained_bytes(), pending_bytes);
        assert!(overlay.inner.writes.read().unwrap().anchors.is_empty());
        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pin_budget_refusal_is_atomic_and_reservations_refund() {
        for cache_bytes in [0, 1 << 20] {
            let a = Pubkey::new_unique();
            let b = Pubkey::new_unique();
            let old = test_account(10, b"old");
            let new = test_account(20, b"new");
            let (base, dir) = landed_base(&[(a, old.clone()), (b, old.clone())], None);
            let (mut overlay, rx) = overlay_without_worker(base.clone());
            let inner = Arc::get_mut(&mut overlay.inner).unwrap();
            inner.retained = Arc::new(RetainedBudget {
                used: AtomicU64::new(0),
                limit: AtomicU64::new(4096),
                owners: std::array::from_fn(|_| AtomicU64::new(0)),
                program_cache_multiplier: 1,
            });
            inner.read_cache = (cache_bytes != 0).then(|| ReadCache::new(cache_bytes));
            let pin = overlay.pin_current().unwrap();
            for key in [a, b] {
                assert_account(overlay.get(&key).unwrap(), Some((&old, 100)));
            }
            let one_capture = retained_account_bytes(Some(&old)) + retained_account_bytes(None);
            let blocker = overlay
                .reserve_retained_bytes(4096 - overlay.retained_bytes() - one_capture)
                .unwrap();
            let before = overlay.retained_bytes();
            let result = overlay.stage_commit(101, vec![(a, new.clone()), (b, new.clone())]);
            assert!(matches!(
                result,
                Err(OverlayError::RetentionExceeded { limit: 4096, .. })
            ));
            assert_eq!(
                overlay.retained_bytes(),
                before,
                "partial preflight refunded"
            );
            assert!(pin.is_current());
            assert!(pin.anchor.preimages.lock().unwrap().is_empty());
            assert!(overlay.is_empty());
            assert_eq!(overlay.unsealed_slots(), 0);
            assert_eq!(overlay.inner.sealed_floor.load(Ordering::Acquire), 0);
            assert_eq!(base.bank_slot(), 100);
            assert!(rx.try_recv().is_err());
            for key in [a, b] {
                if let Some(cache) = &overlay.inner.read_cache {
                    assert!(cache.load(&key).is_some(), "no invalidation on refusal");
                }
                assert_account(overlay.get(&key).unwrap(), Some((&old, 100)));
            }
            assert!(matches!(
                overlay.reserve_retained_bytes(u64::MAX),
                Err(OverlayError::RetentionExceeded {
                    requested: u64::MAX,
                    ..
                })
            ));
            assert_eq!(overlay.retained_bytes(), before);
            drop(blocker);
            overlay
                .stage_commit(101, vec![(a, new.clone()), (b, new.clone())])
                .unwrap();
            assert_account(pin.get(&a).unwrap(), Some((&old, 100)));
            assert_account(overlay.get(&a).unwrap(), Some((&new, 101)));
            drop(pin);
            drop(overlay);
            drop(rx);
            drop(base);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn preimage_store_error_leaves_all_views_and_budget_unchanged() {
        let a = Pubkey::new_unique();
        let bad = Pubkey::new_unique();
        let old = test_account(10, b"old");
        let (base, dir) = landed_base(&[(a, old.clone()), (bad, old.clone())], Some(bad));
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        Arc::get_mut(&mut overlay.inner).unwrap().read_cache = Some(ReadCache::new(1 << 20));
        let pin = overlay.pin_current().unwrap();
        let before = overlay.retained_bytes();
        let result = overlay.stage_commit(101, vec![(a, old.clone()), (bad, old.clone())]);
        assert!(matches!(result, Err(OverlayError::Store(_))));
        assert_eq!(overlay.retained_bytes(), before);
        assert!(pin.is_current());
        assert!(pin.anchor.preimages.lock().unwrap().is_empty());
        assert!(overlay.is_empty());
        assert_eq!(overlay.unsealed_slots(), 0);
        assert!(rx.try_recv().is_err());
        assert!(
            overlay
                .inner
                .read_cache
                .as_ref()
                .unwrap()
                .load(&a)
                .is_none(),
            "preflight must not refill W2"
        );
        assert_account(pin.get(&a).unwrap(), Some((&old, 100)));
        assert!(pin.get(&bad).is_err(), "store errors are not saved absence");
        drop(pin);
        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn unsealed_writes_need_budget_even_without_live_pins() {
        let key = Pubkey::new_unique();
        let account = test_account(1, b"new");
        let (base, dir) = landed_base(&[(key, account.clone())], Some(key));
        let (overlay, rx) = overlay_without_worker(base.clone());
        let pin = overlay.pin_current().unwrap();
        drop(pin);
        overlay.stage_commit(101, Vec::new()).unwrap();
        assert_eq!(overlay.retained_bytes(), 0);
        let charge = overlay.reserve_retained_bytes(MAX_RETAINED_BYTES).unwrap();
        assert!(matches!(
            overlay.pin_current(),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        assert!(overlay.inner.writes.read().unwrap().anchors.is_empty());
        assert!(matches!(
            overlay.stage_commit(102, vec![(key, account.clone())]),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        drop(charge);
        assert_eq!(overlay.retained_bytes(), 0);
        overlay
            .stage_commit(102, vec![(key, account.clone())])
            .unwrap();
        assert_account(overlay.get(&key).unwrap(), Some((&account, 102)));
        assert!(overlay.retained_bytes() > 0);
        drop(overlay);
        drop(rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pins_and_charges_do_not_keep_flush_sender_or_store_alive() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 1 << 20);
        let key = Pubkey::new_unique();
        let pin = overlay.pin_current().unwrap();
        let charge = pin.reserve_retained_bytes(123).unwrap();
        let charge_clone = charge.clone();
        let weak_inner = Arc::downgrade(&overlay.inner);
        overlay
            .stage_commit(1, vec![(key, test_account(1, b"new"))])
            .unwrap();
        let current = overlay.pin_current().unwrap();
        overlay.seal_slot(1).unwrap();
        drop(overlay);
        let (done_tx, done_rx) = crossbeam_channel::bounded(1);
        let thread = std::thread::spawn(move || done_tx.send(worker.join()).unwrap());
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("retained readers must not strand worker join")
            .unwrap();
        thread.join().unwrap();
        assert!(pin.get(&key).unwrap().is_none());
        assert!(
            current.is_current(),
            "flush alone does not advance generation"
        );
        assert_eq!(current.get(&key).unwrap().unwrap().slot, 1);
        assert_eq!(base.bank_slot(), 1);
        drop((pin, current));
        assert!(weak_inner.upgrade().is_none(), "leases own only the budget");
        assert_eq!(charge.0.budget.used.load(Ordering::Acquire), 123);
        drop(charge);
        assert_eq!(charge_clone.0.budget.used.load(Ordering::Acquire), 123);
        drop(charge_clone);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn protected_root_stall_is_bounded_and_recovers_past_512() {
        let dir = temp_store_dir();
        let base = Arc::new(AccountsStore::open(&dir).unwrap());
        let (mut overlay, rx) = overlay_without_worker(base.clone());
        let account = test_account(10, b"root-stall");
        let per_slot = retained_account_bytes(Some(&account));
        Arc::get_mut(&mut overlay.inner).unwrap().retained = Arc::new(RetainedBudget {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(per_slot * 512),
            owners: std::array::from_fn(|_| AtomicU64::new(0)),
            program_cache_multiplier: 1,
        });
        let key = Pubkey::new_unique();
        for slot in 1..=512 {
            overlay
                .stage_commit(slot, vec![(key, account.clone())])
                .unwrap();
        }
        assert_eq!(overlay.unsealed_slots(), 512);
        assert_eq!(overlay.retained_bytes(), per_slot * 512);
        assert!(matches!(
            overlay.stage_commit(513, vec![(key, account.clone())]),
            Err(OverlayError::RetentionExceeded { .. })
        ));
        assert_eq!(overlay.unsealed_slots(), 512);
        assert!(
            rx.try_recv().is_err(),
            "no optimistic durability under pressure"
        );
        for slot in 1..=4 {
            overlay.seal_slot(slot).unwrap();
            let request = rx.recv().unwrap();
            assert!(
                overlay.retained_bytes() >= per_slot * 509,
                "queue retains charges"
            );
            flush_request(&overlay.inner, request).unwrap();
        }
        for slot in 513..=516 {
            overlay
                .stage_commit(slot, vec![(key, account.clone())])
                .unwrap();
        }
        assert_eq!(overlay.retained_bytes(), per_slot * 512);
        assert_eq!(base.bank_slot(), 4);
        assert_eq!(overlay.get(&key).unwrap().unwrap().slot, 516);
        drop((overlay, rx, base));
        std::fs::remove_dir_all(dir).unwrap();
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
        let (overlay, worker) = OverlayStore::spawn(base.clone(), 1 << 20);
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
        assert_eq!(overlay.retained_bytes(), 0, "request teardown precedes ack");
        assert_eq!(overlay.take_read_stats().base_cache_seed, 1);
        assert_eq!(
            overlay.get_with_location(&pubkey).unwrap().1,
            OverlayAccountLocation::ReadCache
        );
        let samples = overlay.take_flush_stats().samples[0];
        assert_eq!(samples[3].count, 1);
        assert_eq!(samples[5].count, 1);
        assert_eq!(samples[10].count, 1);
        assert!(samples[3].ns >= samples[2].ns);
        assert!(samples[6].ns >= samples[3].ns + samples[1].ns + samples[0].ns + samples[5].ns);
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
            fail_next_flush: AtomicBool::new(false),
            authority: Mutex::new(WriteAuthority::Canonical),
            checkpointed: AtomicBool::new(false),
            base: base.clone(),
            writes: RwLock::new(HotState::default()),
            retained: Arc::new(RetainedBudget::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: Some(ReadCache::new(1 << 20)),
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            flush_stats: Mutex::new(FlushStats::default()),
            flush_seed_timing: false,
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
        let seeded = overlay.take_read_stats();
        assert_eq!(seeded.base_cache_seed, 1);
        let one_account_bytes = seeded.base_cache_bytes;
        assert!(one_account_bytes > b"acct-a".len() as u64);
        assert_eq!(
            overlay.take_read_stats().base_cache_bytes,
            one_account_bytes
        );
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
        assert_eq!(stats.base_cache_bytes, 2 * one_account_bytes);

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
        assert_eq!(stats.get_scratch, 0);
        assert_eq!(stats.base_cache_bytes, 2 * one_account_bytes);
        let reset = overlay.take_read_stats();
        assert_eq!(
            (reset.get_base, reset.base_cache_hit, reset.base_cache_seed),
            (0, 0, 0)
        );
        assert_eq!(reset.base_cache_bytes, stats.base_cache_bytes);
        // Staging invalidates A; deleting B removes the remaining cache entry.
        overlay
            .stage_commit(7, vec![(pk_a, AccountSharedData::default())])
            .unwrap();
        assert_eq!(
            overlay.take_read_stats().base_cache_bytes,
            one_account_bytes
        );
        overlay
            .stage_commit(7, vec![(pk_b, AccountSharedData::default())])
            .unwrap();
        assert_eq!(overlay.take_read_stats().base_cache_bytes, 0);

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
        assert_eq!(overlay.take_read_stats().base_cache_bytes, 0);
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
        let stats = overlay.take_read_stats();
        assert_eq!(stats.base_cache_bytes, 0);
        assert_eq!(stats.get_base, 1);
        assert_eq!((stats.base_cache_hit, stats.base_cache_miss), (0, 0));

        drop(overlay);
        drop(flush_rx);
        drop(base);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn flush_diagnostics_units_nesting_and_returned_failure() {
        assert_eq!(flush_ns(Duration::ZERO), 0);
        assert_eq!(flush_ns(Duration::from_micros(1234)), 1_234_000);
        assert_eq!(flush_ns(Duration::from_secs(u64::MAX)), u64::MAX);
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            let mut stats = FlushStats::default();
            flush_sample(&mut stats.samples[1], 1, Duration::from_micros(1234));
            stats.emit();
        });
        let rendered = collector.render();
        assert!(
            rendered.contains(
                "bm_overlay_flush_stage_ns_total{stage=\"commit\",outcome=\"error\"} 1234000\n"
            ),
            "{rendered}"
        );
        assert!(rendered.contains(
            "bm_overlay_flush_stage_count_total{stage=\"commit\",outcome=\"error\"} 1\n"
        ));
        assert!(rendered.contains(
            "bm_overlay_flush_stage_count_total{stage=\"cleanup\",outcome=\"error\"} 0\n"
        ));
        assert_eq!(
            rendered
                .lines()
                .filter(|line| line.starts_with("bm_overlay_flush_stage_"))
                .count(),
            44
        );
        for timing in [false, true] {
            for reverse in [false, true] {
                for empty in [false, true] {
                    let dir = temp_store_dir();
                    let base = Arc::new(AccountsStore::open(&dir).unwrap());
                    let (mut overlay, rx) = overlay_without_worker(base.clone());
                    let inner = Arc::get_mut(&mut overlay.inner).unwrap();
                    inner.read_cache = Some(ReadCache::new(1 << 20));
                    inner.flush_seed_timing = timing;
                    let keys = [
                        Pubkey::new_unique(),
                        Pubkey::new_unique(),
                        Pubkey::new_unique(),
                    ];
                    let mut data = if empty {
                        Vec::new()
                    } else {
                        vec![
                            (keys[0], AccountSharedData::new(10, 0, &keys[0])),
                            (keys[1], AccountSharedData::new(20, 137, &keys[0])),
                            (keys[2], AccountSharedData::default()),
                        ]
                    };
                    if reverse {
                        data.reverse();
                    }
                    overlay.stage_commit(1, data).unwrap();
                    overlay.seal_slot(1).unwrap();
                    // A later hot value must neither be removed nor seeded by
                    // the older request, irrespective of hash iteration order.
                    if !empty {
                        overlay
                            .stage_commit(
                                2,
                                vec![(keys[1], AccountSharedData::new(30, 0, &keys[0]))],
                            )
                            .unwrap();
                    }
                    flush_request(&overlay.inner, rx.recv().unwrap()).unwrap();
                    let stats = overlay.take_flush_stats();
                    let s = stats.samples[0];
                    for stage in [0, 1, 2, 3, 5, 6, 7, 8] {
                        assert_eq!(s[stage].count, 1);
                    }
                    assert_eq!(s[4].count, u64::from(timing && !empty));
                    assert!(s[3].ns >= s[2].ns + s[4].ns);
                    assert!(s[6].ns >= s[0].ns + s[1].ns + s[3].ns + s[5].ns);
                    assert!(s[7].ns >= s[8].ns);
                    assert_eq!(overlay.take_flush_commit_ns(), s[1].ns);
                    assert!(stats.samples[1].iter().all(|s| s.count == 0 && s.ns == 0));
                    // Real store rejection after preparation, with zero or
                    // permuted writes/deletes; cleanup must not run on error.
                    if !empty {
                        let mut updates = vec![
                            (keys[0], AccountSharedData::new(40, 99, &keys[0])),
                            (keys[2], AccountSharedData::default()),
                        ];
                        if reverse {
                            updates.reverse();
                        }
                        overlay.stage_commit(2, updates).unwrap();
                    }
                    overlay.seal_slot(2).unwrap();
                    let mut request = rx.recv().unwrap();
                    request.writes.sort_by_key(|(key, _)| *key);
                    if reverse {
                        request.writes.reverse();
                    }
                    request.checkpoint = Some(Checkpoint {
                        lt_hash: Vec::new(),
                        bank_hashes: Vec::new(),
                        recent_blockhashes: Vec::new(),
                        running_state: Vec::new(),
                        sections: Vec::new(),
                    });
                    assert!(flush_request(&overlay.inner, request).is_err());
                    let failed = overlay.take_flush_stats().samples[1];
                    for stage in [0, 1, 5, 6] {
                        assert_eq!(failed[stage].count, 1);
                    }
                    for stage in [2, 3, 4] {
                        assert_eq!((failed[stage].ns, failed[stage].count), (0, 0));
                    }
                    assert!(failed[6].ns >= failed[0].ns + failed[1].ns + failed[5].ns);
                    assert_eq!(
                        overlay.take_flush_commit_ns(),
                        0,
                        "failed commits do not enter the old success-only counter"
                    );
                    assert_eq!(overlay.retained_bytes(), 0);
                    assert_eq!(base.bank_slot(), 1);
                    assert!(
                        overlay
                            .take_flush_stats()
                            .samples
                            .iter()
                            .flatten()
                            .all(|s| s.ns == 0 && s.count == 0)
                    );
                    drop((overlay, rx, base));
                    std::fs::remove_dir_all(dir).unwrap();
                }
            }
        }
    }

    fn overlay_without_worker(base: Arc<AccountsStore>) -> (OverlayStore, Receiver<FlushRequest>) {
        let (flush_tx, flush_rx) = crossbeam_channel::unbounded();
        let inner = Arc::new(OverlayInner {
            fail_next_flush: AtomicBool::new(false),
            authority: Mutex::new(WriteAuthority::Canonical),
            checkpointed: AtomicBool::new(false),
            base,
            writes: RwLock::new(HotState::default()),
            retained: Arc::new(RetainedBudget::default()),
            pending: Mutex::new(BTreeMap::new()),
            sealed_floor: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            flush_error: Mutex::new(None),
            read_cache: None,
            read_stats: ReadStats::default(),
            flush_commit_ns: AtomicU64::new(0),
            flush_stats: Mutex::new(FlushStats::default()),
            flush_seed_timing: false,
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
