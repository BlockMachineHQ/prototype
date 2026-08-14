use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    ops::RangeBounds,
    sync::{Arc, Mutex},
};

use solana_clock::Slot;
use solana_entry::entry::{Entry, MAX_DATA_SHREDS_SIZE, MaxDataShredsLen};
use solana_hash::Hash;
use solana_ledger::shred::{
    DATA_SHREDS_PER_FEC_BLOCK, FecSetMeta, MAX_CODE_SHREDS_PER_SLOT, MAX_DATA_SHREDS_PER_SLOT,
    ReedSolomonCache, Shred, ShredComparison, ShredFlags, ShredId, ShredValidationError, Shredder,
    check_same_slot_fec_chain, layout, recover_validated,
};
use thiserror::Error;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

// Includes prepaid room for the slot's possible conflict tombstone so a
// fail-closed ambiguity transition cannot itself exceed the byte limit.
const SLOT_METADATA_BYTES: usize = 768;
const FEC_METADATA_BYTES: usize = 384;
const SHRED_METADATA_BYTES: usize = 128;
const RECOVERY_RESERVED_BYTES: usize = 512 * 1024;
// Deshred owns a contiguous slot buffer while wincode builds Vec<Entry>. Charge
// three protocol-max slot images per concurrent decode to cover both plus
// allocator/container overhead. Replay selection and the harvest worker can each
// decode one candidate concurrently.
const DECODE_WORKSPACE_BYTES: usize = MAX_DATA_SHREDS_SIZE * 3;
const DECODE_WORKSPACES: usize = 2;
const WAKE_RESERVED_BYTES: usize = 64;
const MAX_SHRED_PAYLOAD_BYTES: usize = 1232;
const MIN_EVICTION_JOURNAL: usize = 64;
const EVICTION_JOURNAL_ENTRY_BYTES: usize = 128;
/// Bound the unknown-slot retry set while still widening past the historical
/// 128-slot blind spot. The cursor wraps across this frontier-anchored span.
const MIN_DISCOVERY_RETRY_SLOTS: usize = 256;

/// Experimental hard capacities for the RAM-only frontier cache. Every value is
/// required to be nonzero; byte capacity includes fixed recovery, wake, and
/// repair-channel reservations in addition to retained cache ownership.
#[derive(Debug, Clone, Copy)]
pub struct WindowConfig {
    pub memory_bytes: usize,
    pub max_slots: usize,
    pub max_fec_sets: usize,
    pub max_shreds: usize,
    pub max_conflicts: usize,
    pub repair_channel_shreds: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionPolicy {
    /// Replay is not running yet, so preserve the newest bounded live-turbine
    /// tail instead of pinning the first tranche received above a stale root.
    BootstrapLiveTail,
    /// Preserve state nearest the replay frontier by evicting farthest ahead.
    SteadyReplay,
}

impl WindowConfig {
    fn validate(self) -> Result<Self> {
        if self.memory_bytes == 0
            || self.max_slots == 0
            || self.max_fec_sets == 0
            || self.max_shreds == 0
            || self.max_conflicts == 0
            || self.repair_channel_shreds == 0
        {
            return Err(WindowError::InvalidConfig("all capacities must be nonzero"));
        }
        if self.max_conflicts < self.max_slots {
            return Err(WindowError::InvalidConfig(
                "max_conflicts must be at least max_slots",
            ));
        }
        let reserved = fixed_reserved_bytes(self)?;
        if reserved >= self.memory_bytes {
            return Err(WindowError::InvalidConfig(
                "fixed recovery/channel reservations exhaust memory_bytes",
            ));
        }
        Ok(self)
    }
}

#[derive(Clone)]
pub struct ShredWindow {
    inner: Arc<Mutex<WindowInner>>,
    /// Reed-Solomon cache for FEC recovery. Lives OUTSIDE the window mutex so
    /// the ms-class RS decode never runs inside the critical section the feed's
    /// `take_slot`/`prune_below` contend (it did pre-2026-07-09-audit; agave's
    /// blockstore also recovers under its insert lock, but agave's *readers*
    /// don't share that lock — bm's do). The cache is internally synchronized.
    rs_cache: Arc<ReedSolomonCache>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandidateToken {
    pub slot: Slot,
    pub terminal_fec_root: Hash,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadyCandidate {
    pub token: CandidateToken,
    pub parent_slot: Slot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateReadiness {
    Missing,
    Incomplete,
    Ambiguous,
    Ready(CandidateToken),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateLeaseKind {
    Selected,
    Harvest,
}

pub type LeaseKind = CandidateLeaseKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowWake {
    pub revision: u64,
}

#[derive(Debug, Clone)]
pub struct RepairTarget {
    pub slot: Slot,
    pub generation: u64,
    pub highest_request_index: Option<u64>,
    pub missing: Vec<u32>,
}

#[derive(Debug, Clone)]
pub struct RepairTargets {
    pub urgent: Vec<RepairTarget>,
    pub discovery: Vec<RepairTarget>,
    pub next_discovery_cursor: Slot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertResult {
    Ignored,
    Duplicate,
    Inserted,
    Ready(ReadyCandidate),
    Evicted {
        eviction: Eviction,
        ready: Option<ReadyCandidate>,
    },
    CapacityDropped,
}

pub type InsertOutcome = InsertResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionCause {
    Memory,
    SlotLimit,
    FecSetLimit,
    ShredLimit,
    ConflictLimit,
}

impl EvictionCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::SlotLimit => "slots",
            Self::FecSetLimit => "fec_sets",
            Self::ShredLimit => "shreds",
            Self::ConflictLimit => "conflicts",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Memory => 0,
            Self::SlotLimit => 1,
            Self::FecSetLimit => 2,
            Self::ShredLimit => 3,
            Self::ConflictLimit => 4,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Eviction {
    pub slot: Slot,
    pub fec_set_index: Option<u32>,
    pub generation: u64,
    pub cause: EvictionCause,
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictionsSince {
    pub revision: u64,
    pub evictions: Vec<Eviction>,
}

/// Whether recording an incoming shred actually changed window state — drives
/// whether `insert_payload` bothers to attempt FEC recovery + a completion check.
enum RecordStatus {
    New,
    Duplicate,
    Ignored,
    Ambiguous,
}

#[derive(Debug, Error)]
pub enum WindowError {
    #[error("invalid window config: {0}")]
    InvalidConfig(&'static str),
    #[error("shred error: {0}")]
    Shred(String),
    #[error("invalid shred: {0}")]
    InvalidShred(&'static str),
    #[error("slot {slot} has conflicting parent slots: {first} and {second}")]
    ConflictingParentSlots {
        slot: Slot,
        first: Slot,
        second: Slot,
    },
    #[error("slot {slot} received data index {index} at or after last index {last_index}")]
    DataIndexAtOrAfterLast {
        slot: Slot,
        index: u32,
        last_index: u32,
    },
    #[error("slot {slot} received last index {index} below received height {received_height}")]
    LastIndexBelowReceived {
        slot: Slot,
        index: u32,
        received_height: u64,
    },
    #[error("slot {slot} {kind} shred index {index} is not below {max_exclusive}")]
    ShredIndexOutOfBounds {
        slot: Slot,
        kind: &'static str,
        index: u32,
        max_exclusive: u32,
    },
    #[error("slot {slot} is incomplete")]
    IncompleteSlot { slot: Slot },
    #[error("slot {slot} has conflicting coherent shred/FEC candidates")]
    AmbiguousSlot { slot: Slot },
    #[error("candidate token for slot {slot} is stale")]
    StaleCandidate { slot: Slot },
    #[error(
        "repair response for slot {slot} expected generation {expected}, current is {actual:?}"
    )]
    StaleRepairGeneration {
        slot: Slot,
        expected: u64,
        actual: Option<u64>,
    },
    #[error("a harvest lease cannot consume slot {slot}")]
    InvalidLeaseKind { slot: Slot },
    #[error("candidate slot {slot} has another active lease")]
    CandidateLeased { slot: Slot },
    #[error("entry decode failed: {0}")]
    EntryDecode(String),
    #[error("eviction cursor {requested} was overrun; oldest available revision is {oldest}")]
    EvictionCursorOverrun { requested: u64, oldest: u64 },
    #[error("window accounting overflow")]
    AccountingOverflow,
    #[error("window accounting invariant failed")]
    AccountingInvariant,
}

type Result<T> = std::result::Result<T, WindowError>;

struct WindowInner {
    root: Slot,
    retention_policy: RetentionPolicy,
    config: WindowConfig,
    slots: BTreeMap<Slot, SlotMeta>,
    payload_bytes: usize,
    fec_bytes: usize,
    metadata_bytes: usize,
    fec_sets: usize,
    shreds: usize,
    conflicts: usize,
    reserved_bytes: usize,
    /// Incomplete slots strictly above `root` — the repair backlog. Maintained
    /// incrementally so `repair_targets` draws frontier-first in O(K) and the
    /// incomplete gauge is O(1), replacing the old O(N) whole-map scans.
    incomplete_above_root: BTreeSet<Slot>,
    /// Count of COMPLETE slots strictly above `root` — the replay-ready backlog,
    /// as an O(1) counter (was an O(N) filter+count).
    complete_above_root: u64,
    /// Cumulative data shreds reconstructed by FEC recovery (observability).
    recovered_shreds: u64,
    next_generation: u64,
    /// Generation representing every currently absent slot. Capacity eviction
    /// rotates it, invalidating delayed discovery responses before admission.
    absence_generation: u64,
    ready: BTreeMap<Slot, ReadyCandidate>,
    readiness_revision: u64,
    stale_tokens: u64,
    capacity_dropped: u64,
    evicted: u64,
    evicted_by_cause: [u64; 5],
    eviction_revision: u64,
    eviction_journal_limit: usize,
    eviction_journal: VecDeque<Eviction>,
}

#[derive(Debug)]
struct SlotMeta {
    generation: u64,
    /// `None` until the first data shred (received or FEC-recovered) is recorded —
    /// coding shreds carry no parent pointer, so a slot seeded only by coding
    /// shreds has no parent until recovery reconstructs a data shred.
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    /// Highest received data-shred index plus one — agave `SlotMeta.received`.
    received_height: u64,
    received: BTreeSet<u32>,
    /// Length of the contiguous received prefix (`0..consumed` all present) —
    /// agave `SlotMeta.consumed`. Advanced incrementally in `record_data` so
    /// `is_complete` is two integer compares, never an O(received) walk.
    consumed: u32,
    completed_data_indexes: BTreeSet<u32>,
    data: BTreeMap<u32, Arc<[u8]>>,
    /// Erasure (FEC) sets keyed by `fec_set_index`, used to enforce one coherent
    /// candidate and drive Reed-Solomon recovery of missing data shreds.
    batches: BTreeMap<u32, FecBatch>,
    ambiguous: bool,
    completion_sent: bool,
    selected_leases: u32,
    harvest_leases: u32,
}

pub struct CandidateLease {
    window: ShredWindow,
    candidate: ReadyCandidate,
    kind: CandidateLeaseKind,
    active: bool,
}

impl CandidateLease {
    pub fn candidate(&self) -> ReadyCandidate {
        self.candidate
    }

    pub fn kind(&self) -> CandidateLeaseKind {
        self.kind
    }

    pub fn decode_entries(&self) -> Result<Vec<Entry>> {
        self.window.peek_candidate(self.candidate.token)
    }

    pub fn revalidate(&self) -> Result<()> {
        self.window
            .inner
            .lock()
            .unwrap()
            .revalidate_token(self.candidate.token)
            .map(|_| ())
    }

    pub fn peek_entries(&self) -> Result<Vec<Entry>> {
        self.decode_entries()
    }

    pub fn consume(self) -> Result<(Slot, Vec<Entry>)> {
        if self.kind != CandidateLeaseKind::Selected {
            return Err(WindowError::InvalidLeaseKind {
                slot: self.candidate.token.slot,
            });
        }
        let entries = self.decode_entries()?;
        let parent_slot = self.finalize_selected()?;
        Ok((parent_slot, entries))
    }

    /// Atomically validate and remove a selected candidate after replay has
    /// finished but before its staged writes are sealed.
    pub fn finalize_selected(mut self) -> Result<Slot> {
        if self.kind != CandidateLeaseKind::Selected {
            return Err(WindowError::InvalidLeaseKind {
                slot: self.candidate.token.slot,
            });
        }
        let result = self.window.finalize_candidate(self.candidate.token);
        self.release();
        result
    }

    fn release(&mut self) {
        if !self.active {
            return;
        }
        let mut inner = self.window.inner.lock().unwrap();
        if let Some(meta) = inner.slots.get_mut(&self.candidate.token.slot)
            && meta.generation == self.candidate.token.generation
        {
            match self.kind {
                CandidateLeaseKind::Selected => {
                    meta.selected_leases = meta.selected_leases.saturating_sub(1)
                }
                CandidateLeaseKind::Harvest => {
                    meta.harvest_leases = meta.harvest_leases.saturating_sub(1)
                }
            }
        }
        self.active = false;
    }
}

impl Drop for CandidateLease {
    fn drop(&mut self) {
        self.release();
    }
}

/// One coherent erasure (FEC) set. Typed inputs are retained to distinguish an
/// exact late duplicate from a conflicting payload after resolution. Recovered
/// data shreds enter the existing slot store; coding shreds never persist there.
#[derive(Debug)]
struct FecBatch {
    meta: FecSetMeta,
    /// Typed, sanitized inputs preserve one coherent FEC candidate and allow
    /// normalized duplicate comparison before recovery.
    shreds: HashMap<ShredId, RetainedShred>,
    recovering: bool,
    resolved: bool,
}

impl FecBatch {
    fn new(shred: &Shred) -> std::result::Result<Self, ShredValidationError> {
        let meta = FecSetMeta::new(shred)?;
        Ok(Self {
            meta,
            shreds: HashMap::new(),
            recovering: false,
            resolved: false,
        })
    }
}

#[derive(Debug, Clone)]
enum RetainedShred {
    Data(Arc<[u8]>),
    Code(Shred),
}

impl RetainedShred {
    fn to_shred(&self) -> std::result::Result<Shred, solana_ledger::shred::Error> {
        match self {
            Self::Data(payload) => Shred::new_from_serialized_shred_sanitized(payload.to_vec()),
            Self::Code(shred) => Ok(shred.clone()),
        }
    }

    fn compare(&self, shred: &Shred) -> ShredComparison {
        match self.to_shred() {
            Ok(existing) => existing.compare(shred),
            Err(_) => ShredComparison::ConflictingPayload,
        }
    }

    fn is_data(&self) -> bool {
        matches!(self, Self::Data(_))
    }
}

struct RecoveryWork {
    slot: Slot,
    fec_set_index: u32,
    generation: u64,
    shreds: Vec<Shred>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Accounting {
    payload_bytes: usize,
    fec_bytes: usize,
    metadata_bytes: usize,
    slots: usize,
    fec_sets: usize,
    shreds: usize,
    conflicts: usize,
}

impl Accounting {
    fn checked_add(self, other: Self) -> Result<Self> {
        Ok(Self {
            payload_bytes: self
                .payload_bytes
                .checked_add(other.payload_bytes)
                .ok_or(WindowError::AccountingOverflow)?,
            fec_bytes: self
                .fec_bytes
                .checked_add(other.fec_bytes)
                .ok_or(WindowError::AccountingOverflow)?,
            metadata_bytes: self
                .metadata_bytes
                .checked_add(other.metadata_bytes)
                .ok_or(WindowError::AccountingOverflow)?,
            slots: self
                .slots
                .checked_add(other.slots)
                .ok_or(WindowError::AccountingOverflow)?,
            fec_sets: self
                .fec_sets
                .checked_add(other.fec_sets)
                .ok_or(WindowError::AccountingOverflow)?,
            shreds: self
                .shreds
                .checked_add(other.shreds)
                .ok_or(WindowError::AccountingOverflow)?,
            conflicts: self
                .conflicts
                .checked_add(other.conflicts)
                .ok_or(WindowError::AccountingOverflow)?,
        })
    }
}

enum Admission {
    Admitted(Option<Eviction>),
    Dropped,
}

enum RecoveryInstall {
    Installed,
    CapacityDropped,
}

fn fixed_reserved_bytes(config: WindowConfig) -> Result<usize> {
    let channel_element = MAX_SHRED_PAYLOAD_BYTES
        .checked_add(std::mem::size_of::<crate::RepairInsert>())
        .ok_or(WindowError::AccountingOverflow)?;
    let journal_bytes = config
        .max_slots
        .max(MIN_EVICTION_JOURNAL)
        .checked_mul(EVICTION_JOURNAL_ENTRY_BYTES)
        .ok_or(WindowError::AccountingOverflow)?;
    config
        .repair_channel_shreds
        .checked_mul(channel_element)
        .and_then(|bytes| bytes.checked_add(RECOVERY_RESERVED_BYTES))
        .and_then(|bytes| bytes.checked_add(DECODE_WORKSPACE_BYTES.checked_mul(DECODE_WORKSPACES)?))
        .and_then(|bytes| bytes.checked_add(WAKE_RESERVED_BYTES))
        .and_then(|bytes| bytes.checked_add(journal_bytes))
        .ok_or(WindowError::AccountingOverflow)
}

fn slot_accounting(meta: &SlotMeta) -> Accounting {
    let payload_bytes = meta.data.values().map(|payload| payload.len()).sum();
    let fec_bytes = meta
        .batches
        .values()
        .flat_map(|batch| batch.shreds.values())
        .filter_map(|shred| match shred {
            RetainedShred::Code(_) => Some(MAX_SHRED_PAYLOAD_BYTES),
            RetainedShred::Data(_) => None,
        })
        .sum();
    let fec_sets = meta.batches.len();
    let shreds = meta.batches.values().map(|batch| batch.shreds.len()).sum();
    let metadata_bytes =
        SLOT_METADATA_BYTES + fec_sets * FEC_METADATA_BYTES + shreds * SHRED_METADATA_BYTES;
    Accounting {
        payload_bytes,
        fec_bytes,
        metadata_bytes,
        slots: 1,
        fec_sets,
        shreds,
        conflicts: usize::from(meta.ambiguous),
    }
}

impl ShredWindow {
    pub fn new(config: WindowConfig, root: Slot) -> Result<Self> {
        let config = config.validate()?;
        let reserved_bytes = fixed_reserved_bytes(config)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(WindowInner {
                root,
                retention_policy: RetentionPolicy::SteadyReplay,
                config,
                slots: BTreeMap::new(),
                payload_bytes: 0,
                fec_bytes: 0,
                metadata_bytes: 0,
                fec_sets: 0,
                shreds: 0,
                conflicts: 0,
                reserved_bytes,
                incomplete_above_root: BTreeSet::new(),
                complete_above_root: 0,
                recovered_shreds: 0,
                next_generation: 1,
                absence_generation: 0,
                ready: BTreeMap::new(),
                readiness_revision: 0,
                stale_tokens: 0,
                capacity_dropped: 0,
                evicted: 0,
                evicted_by_cause: [0; 5],
                eviction_revision: 0,
                eviction_journal_limit: config.max_slots.max(MIN_EVICTION_JOURNAL),
                eviction_journal: VecDeque::new(),
            })),
            rs_cache: Arc::new(ReedSolomonCache::default()),
        })
    }

    pub fn root(&self) -> Slot {
        self.inner.lock().unwrap().root
    }

    pub fn set_retention_policy(&self, policy: RetentionPolicy) {
        self.inner.lock().unwrap().retention_policy = policy;
    }

    pub fn memory_bytes(&self) -> usize {
        self.inner.lock().unwrap().memory_bytes()
    }

    pub fn memory_limit_bytes(&self) -> usize {
        self.inner.lock().unwrap().config.memory_bytes
    }

    pub fn payload_bytes(&self) -> usize {
        self.inner.lock().unwrap().payload_bytes
    }

    pub fn fec_bytes(&self) -> usize {
        self.inner.lock().unwrap().fec_bytes
    }

    pub fn metadata_bytes_estimate(&self) -> usize {
        self.inner.lock().unwrap().metadata_bytes
    }

    pub fn recovery_reserved_bytes(&self) -> usize {
        RECOVERY_RESERVED_BYTES
    }

    pub fn decode_workspace_reserved_bytes(&self) -> usize {
        DECODE_WORKSPACE_BYTES * DECODE_WORKSPACES
    }

    pub fn slot_count(&self) -> usize {
        self.inner.lock().unwrap().slots.len()
    }

    pub fn fec_set_count(&self) -> usize {
        self.inner.lock().unwrap().fec_sets
    }

    pub fn shred_count(&self) -> usize {
        self.inner.lock().unwrap().shreds
    }

    pub fn conflict_count(&self) -> usize {
        self.inner.lock().unwrap().conflicts
    }

    pub fn capacity_dropped_total(&self) -> u64 {
        self.inner.lock().unwrap().capacity_dropped
    }

    pub fn evicted_total(&self) -> u64 {
        self.inner.lock().unwrap().evicted
    }

    pub fn evicted_total_for(&self, cause: EvictionCause) -> u64 {
        self.inner.lock().unwrap().evicted_by_cause[cause.index()]
    }

    pub fn repair_channel_shreds(&self) -> usize {
        self.inner.lock().unwrap().config.repair_channel_shreds
    }

    pub fn eviction_revision(&self) -> u64 {
        self.inner.lock().unwrap().eviction_revision
    }

    pub fn evictions_since(&self, revision: u64) -> Result<EvictionsSince> {
        let inner = self.inner.lock().unwrap();
        let oldest = inner
            .eviction_journal
            .front()
            .map_or(inner.eviction_revision, |eviction| eviction.revision);
        if revision.checked_add(1).is_some_and(|next| next < oldest) {
            return Err(WindowError::EvictionCursorOverrun {
                requested: revision,
                oldest,
            });
        }
        Ok(EvictionsSince {
            revision: inner.eviction_revision,
            evictions: inner
                .eviction_journal
                .iter()
                .filter(|eviction| eviction.revision > revision)
                .copied()
                .collect(),
        })
    }

    #[cfg(test)]
    pub(crate) fn force_eviction_journal_overrun(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.eviction_revision = 100;
        inner.eviction_journal.clear();
        for revision in 37..=100 {
            inner.eviction_journal.push_back(Eviction {
                slot: revision,
                fec_set_index: None,
                generation: revision,
                cause: EvictionCause::Memory,
                revision,
            });
        }
    }

    /// Cumulative data shreds reconstructed by FEC recovery.
    pub fn recovered_total(&self) -> u64 {
        self.inner.lock().unwrap().recovered_shreds
    }

    /// Incomplete slots above the replay root — the repair backlog. O(1).
    pub fn incomplete_slots(&self) -> u64 {
        self.inner.lock().unwrap().incomplete_above_root.len() as u64
    }

    /// Complete slots above the replay root — the replay-ready backlog. During
    /// the bootstrap spool (root pinned at the snapshot slot, replay not yet
    /// running) this is how much of the `[S, tip]` gap repair has already made
    /// replayable; it should climb toward the live span as backfill closes the
    /// gap, which is the bootstrap go/no-go signal. O(1).
    pub fn complete_slots_above_root(&self) -> u64 {
        self.inner.lock().unwrap().complete_above_root
    }

    pub fn readiness_revision(&self) -> u64 {
        self.inner.lock().unwrap().readiness_revision
    }

    pub fn revision(&self) -> u64 {
        self.readiness_revision()
    }

    pub fn stale_tokens_total(&self) -> u64 {
        self.inner.lock().unwrap().stale_tokens
    }

    pub fn candidate_readiness(&self, slot: Slot) -> CandidateReadiness {
        let inner = self.inner.lock().unwrap();
        let Some(meta) = inner.slots.get(&slot) else {
            return CandidateReadiness::Missing;
        };
        if meta.ambiguous {
            CandidateReadiness::Ambiguous
        } else if let Some(candidate) = inner.ready.get(&slot) {
            CandidateReadiness::Ready(candidate.token)
        } else {
            CandidateReadiness::Incomplete
        }
    }

    /// Authoritative parent-bearing ready snapshot for a slot range. Wakeups are
    /// only hints; callers reconcile this level-triggered cache after every wake.
    pub fn ready_candidates<R>(&self, range: R) -> Vec<ReadyCandidate>
    where
        R: RangeBounds<Slot>,
    {
        self.inner
            .lock()
            .unwrap()
            .ready
            .range(range)
            .map(|(_, candidate)| *candidate)
            .collect()
    }

    pub fn ready_candidates_all(&self) -> Vec<ReadyCandidate> {
        self.ready_candidates(..)
    }

    pub fn lease_candidate(
        &self,
        token: CandidateToken,
        kind: CandidateLeaseKind,
    ) -> Result<CandidateLease> {
        let mut inner = self.inner.lock().unwrap();
        inner.revalidate_token(token)?;
        let meta = inner
            .slots
            .get_mut(&token.slot)
            .expect("valid ready token has slot metadata");
        if meta.is_leased() {
            return Err(WindowError::CandidateLeased { slot: token.slot });
        }
        match kind {
            CandidateLeaseKind::Selected => {
                meta.selected_leases = meta.selected_leases.saturating_add(1)
            }
            CandidateLeaseKind::Harvest => {
                meta.harvest_leases = meta.harvest_leases.saturating_add(1)
            }
        }
        Ok(CandidateLease {
            window: self.clone(),
            candidate: inner.ready[&token.slot],
            kind,
            active: true,
        })
    }

    pub fn lease(&self, token: CandidateToken, kind: LeaseKind) -> Result<CandidateLease> {
        self.lease_candidate(token, kind)
    }

    /// Highest tracked slot minus root — how far the window stretches. O(log N).
    pub fn span_slots(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .slots
            .keys()
            .next_back()
            .copied()
            .unwrap_or(inner.root)
            .saturating_sub(inner.root)
    }

    pub fn insert_payload(&self, payload: &[u8]) -> Result<InsertResult> {
        self.insert_payload_for_generation(payload, None)
    }

    pub fn insert_repair_payload(
        &self,
        payload: &[u8],
        expected_generation: u64,
    ) -> Result<InsertResult> {
        self.insert_payload_for_generation(payload, Some(expected_generation))
    }

    fn insert_payload_for_generation(
        &self,
        payload: &[u8],
        expected_generation: Option<u64>,
    ) -> Result<InsertResult> {
        // Record under the lock. If the coherent FEC set becomes recoverable,
        // mark that generation in flight, run eager validation + RS decode
        // unlocked, then generation-check the atomic result before installation.
        let work = {
            let mut inner = self.inner.lock().unwrap();
            let shred = Shred::new_from_serialized_shred_sanitized(payload.to_vec())
                .map_err(|error| WindowError::Shred(error.to_string()))?;
            validate_fixed_fec_shred(&shred)?;
            let slot = shred.slot();
            if slot <= inner.root {
                return Ok(InsertResult::Ignored);
            }
            if let Some(expected) = expected_generation {
                let actual = inner.repair_generation(slot);
                if actual != expected {
                    return Err(WindowError::StaleRepairGeneration {
                        slot,
                        expected,
                        actual: inner.slots.get(&slot).map(|meta| meta.generation),
                    });
                }
            }
            let fec_set_index = shred.fec_set_index();
            if inner.slots.get(&slot).is_some_and(|meta| meta.ambiguous) {
                return Err(WindowError::AmbiguousSlot { slot });
            }
            if shred.is_data() {
                inner.validate_or_mark_data_conflict(&shred)?;
            }
            if inner.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
                return match inner.completed_shred_status(slot, &shred) {
                    RecordStatus::Duplicate => Ok(InsertResult::Duplicate),
                    RecordStatus::Ignored => Ok(InsertResult::Ignored),
                    RecordStatus::Ambiguous => {
                        inner.mark_ambiguous(slot);
                        Err(WindowError::AmbiguousSlot { slot })
                    }
                    RecordStatus::New => unreachable!("complete-slot preflight cannot insert"),
                };
            }
            let delta = inner.admission_delta(&shred)?;
            let eviction = match inner.ensure_capacity(delta, slot)? {
                Admission::Admitted(eviction) => eviction,
                Admission::Dropped => {
                    inner.capacity_dropped = inner
                        .capacity_dropped
                        .checked_add(1)
                        .ok_or(WindowError::AccountingOverflow)?;
                    return Ok(InsertResult::CapacityDropped);
                }
            };
            let status = inner.record_shred(shred)?;
            match status {
                RecordStatus::Duplicate => return Ok(InsertResult::Duplicate),
                RecordStatus::Ignored => return Ok(InsertResult::Ignored),
                RecordStatus::Ambiguous => return Err(WindowError::AmbiguousSlot { slot }),
                RecordStatus::New => {}
            }
            inner.assert_accounting()?;
            match inner.take_recoverable(slot, fec_set_index) {
                Some(work) => (work, eviction),
                None => return inner.finish_insert(slot, eviction),
            }
        };

        let recovered = recover_data_shreds(
            &work.0.shreds,
            &self.rs_cache,
            work.0.slot,
            work.0.fec_set_index,
        );
        let mut inner = self.inner.lock().unwrap();
        if matches!(
            inner.record_recovered(&work.0, recovered)?,
            RecoveryInstall::CapacityDropped
        ) {
            inner.capacity_dropped = inner
                .capacity_dropped
                .checked_add(1)
                .ok_or(WindowError::AccountingOverflow)?;
            inner.assert_accounting()?;
            return Ok(InsertResult::CapacityDropped);
        }
        inner.finish_insert(work.0.slot, work.1)
    }

    pub fn take_slot(&self, slot: Slot) -> Result<Option<(Slot, Vec<Entry>)>> {
        let candidate = match self.candidate_readiness(slot) {
            CandidateReadiness::Missing => return Ok(None),
            CandidateReadiness::Incomplete => return Err(WindowError::IncompleteSlot { slot }),
            CandidateReadiness::Ambiguous => return Err(WindowError::AmbiguousSlot { slot }),
            CandidateReadiness::Ready(token) => self
                .inner
                .lock()
                .unwrap()
                .ready
                .get(&slot)
                .copied()
                .filter(|candidate| candidate.token == token)
                .ok_or(WindowError::StaleCandidate { slot })?,
        };
        self.lease_candidate(candidate.token, CandidateLeaseKind::Selected)
            .and_then(CandidateLease::consume)
            .map(Some)
    }

    fn finalize_candidate(&self, token: CandidateToken) -> Result<Slot> {
        let mut inner = self.inner.lock().unwrap();
        inner.revalidate_token(token)?;
        let current = inner.slots.get(&token.slot).expect("token revalidated");
        if current.selected_leases != 1 || current.harvest_leases != 0 {
            return Err(WindowError::CandidateLeased { slot: token.slot });
        }
        let meta = inner.slots.remove(&token.slot).expect("token revalidated");
        let parent_slot = meta
            .parent_slot
            .expect("complete slot has data shred 0, which carries the parent");
        inner.note_removed(token.slot, &meta);
        // Close ingress for this slot in the same transition that consumes its
        // evidence. A conflicting payload cannot recreate it between final cache
        // validation and the caller's durable seal.
        inner.root = token.slot;
        let stale: Vec<_> = inner
            .slots
            .range(..=token.slot)
            .map(|(&slot, _)| slot)
            .collect();
        for slot in stale {
            if inner.slots.get(&slot).is_some_and(SlotMeta::is_leased) {
                continue;
            }
            if let Some(meta) = inner.slots.remove(&slot) {
                inner.note_removed(slot, &meta);
            }
        }
        inner.assert_accounting()?;
        Ok(parent_slot)
    }

    /// Decode a COMPLETE slot's entries WITHOUT consuming it — the slot stays in
    /// the window for the real `take_slot` at replay. Used to harvest vote
    /// transactions from blocks buffered AHEAD of the replay frontier (fork-choice
    /// confirmation), at the cost of a second deshred of those slots. The harvest
    /// window sits within Zone H, so this is normally a RAM read. Returns `None`
    /// when the slot is absent or not yet complete.
    pub fn peek_entries(&self, slot: Slot) -> Result<Option<Vec<Entry>>> {
        let candidate = match self.candidate_readiness(slot) {
            CandidateReadiness::Missing | CandidateReadiness::Incomplete => return Ok(None),
            CandidateReadiness::Ambiguous => return Err(WindowError::AmbiguousSlot { slot }),
            CandidateReadiness::Ready(token) => self
                .inner
                .lock()
                .unwrap()
                .ready
                .get(&slot)
                .copied()
                .filter(|candidate| candidate.token == token)
                .ok_or(WindowError::StaleCandidate { slot })?,
        };
        self.lease_candidate(candidate.token, CandidateLeaseKind::Harvest)
            .and_then(|lease| lease.peek_entries())
            .map(Some)
    }

    fn peek_candidate(&self, token: CandidateToken) -> Result<Vec<Entry>> {
        let (completed_data_indexes, payloads) = {
            let mut inner = self.inner.lock().unwrap();
            inner.revalidate_token(token)?;
            let meta = inner.slots.get(&token.slot).expect("token revalidated");
            let completed_data_indexes = meta.completed_data_indexes.clone();
            (
                completed_data_indexes,
                meta.data.values().cloned().collect(),
            )
        };
        let entries = decode_slot_entries(token.slot, payloads, &completed_data_indexes)?;
        self.inner.lock().unwrap().revalidate_token(token)?;
        Ok(entries)
    }

    pub fn prune_below(&self, root: Slot) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        inner.root = root;
        let to_remove: Vec<_> = inner.slots.range(..=root).map(|(&slot, _)| slot).collect();
        for slot in to_remove {
            if inner.slots.get(&slot).is_some_and(SlotMeta::is_leased) {
                continue;
            }
            if let Some(meta) = inner.slots.remove(&slot) {
                inner.note_removed(slot, &meta);
            }
        }
        inner.assert_accounting()?;
        Ok(())
    }

    /// `confirmed_chain` is the fork-choice confirmed chain from root upward
    /// (`[root, c1, c2, …]`, consecutive entries parent/child). It is the ONLY
    /// thing that justifies treating a slot as skipped: the interior of every
    /// confirmed edge is provably absent on the canonical fork, so those slots are
    /// excluded from repair, and forward probing starts above the confirmed tip
    /// instead of root+1 — this is what stops repair endlessly chasing
    /// cluster-skipped slots.
    ///
    /// Targets are drawn frontier-first (ascending from root) from the maintained
    /// `incomplete_above_root` index, so the resident working set `(root, root+K]`
    /// is served before any far-ahead Zone C slot, and leftover budget then
    /// pre-completes the nearest Zone C — all in O(max_slots·log N), never the old
    /// O(N) whole-map scan under the lock. Ascending-from-frontier already
    /// prioritizes the canonical near-frontier chain (the old heaviest-chain
    /// reorder was retired with the ring). Pass an empty `confirmed_chain`
    /// (bootstrap, no fork choice) for the legacy root-anchored blind probe.
    pub fn repair_targets(
        &self,
        max_slots: usize,
        max_missing_per_slot: usize,
        frontier_probe: usize,
        discovery_cursor: Slot,
        confirmed_chain: &[Slot],
    ) -> RepairTargets {
        let inner = self.inner.lock().unwrap();

        // Provably-skipped interior of the confirmed chain + the confirmed tip
        // (the floor for forward probing). Below the tip the canonical chain is
        // settled, so nothing there needs probing and the gaps must not be chased.
        let confirmed_tip = confirmed_chain
            .last()
            .copied()
            .unwrap_or(inner.root)
            .max(inner.root);
        let mut skipped: BTreeSet<Slot> = BTreeSet::new();
        for pair in confirmed_chain.windows(2) {
            for gap in (pair[0].saturating_add(1))..pair[1] {
                skipped.insert(gap);
            }
        }

        // Confirmed chain members are canonical blocks, not skipped gaps. If one
        // was evicted (especially the first child above root), repair it urgently
        // instead of starting discovery only above the confirmed tip.
        let mut wanted: BTreeSet<Slot> = BTreeSet::new();
        for &slot in confirmed_chain.iter().skip(1) {
            if inner
                .slots
                .get(&slot)
                .is_none_or(|meta| !meta.is_complete())
            {
                wanted.insert(slot);
            }
        }

        // Known-incomplete slots, frontier-first. Bounded to `max_slots` lowest so
        // this stays O(max_slots), not O(backlog).
        for &slot in inner
            .incomplete_above_root
            .range(inner.root.saturating_add(1)..)
        {
            if skipped.contains(&slot) {
                continue;
            }
            wanted.insert(slot);
            if wanted.len() >= max_slots {
                break;
            }
        }

        let urgent = wanted
            .into_iter()
            .take(max_slots)
            .map(|slot| {
                if let Some(meta) = inner.slots.get(&slot) {
                    let highest_request_index =
                        meta.last_index.is_none().then_some(meta.received_height);
                    let missing = meta
                        .last_index
                        .map(|last_index| {
                            (0..=last_index)
                                .filter(|index| !meta.received.contains(index))
                                .take(max_missing_per_slot)
                                .collect()
                        })
                        .unwrap_or_default();
                    RepairTarget {
                        slot,
                        generation: meta.generation,
                        highest_request_index,
                        missing,
                    }
                } else {
                    RepairTarget {
                        slot,
                        generation: inner.absence_generation,
                        highest_request_index: Some(0),
                        missing: Vec::new(),
                    }
                }
            })
            .collect();

        // Widen persistently through a bounded frontier-anchored retry set. Once
        // the cursor crosses the span it wraps, so a lost discovery response is
        // retried instead of that slot becoming a permanent one-shot blind spot.
        let discovery_start = confirmed_tip.saturating_add(1);
        let discovery_span = inner.config.max_slots.max(MIN_DISCOVERY_RETRY_SLOTS) as u64;
        let discovery_end = discovery_start.saturating_add(discovery_span);
        let mut slot = if discovery_cursor < discovery_start || discovery_cursor >= discovery_end {
            discovery_start
        } else {
            discovery_cursor
        };
        let mut probed = 0usize;
        let mut scanned = 0usize;
        let max_scan =
            usize::try_from(discovery_end.saturating_sub(discovery_start)).unwrap_or(usize::MAX);
        let mut discovery = Vec::with_capacity(frontier_probe);
        while probed < frontier_probe && scanned < max_scan {
            if !inner.slots.contains_key(&slot) {
                discovery.push(RepairTarget {
                    slot,
                    generation: inner.absence_generation,
                    highest_request_index: Some(0),
                    missing: Vec::new(),
                });
                probed += 1;
            }
            scanned += 1;
            let next = slot.saturating_add(1);
            slot = if next >= discovery_end || next == slot {
                discovery_start
            } else {
                next
            };
        }
        RepairTargets {
            urgent,
            discovery,
            next_discovery_cursor: slot,
        }
    }
}

impl WindowInner {
    fn repair_generation(&self, slot: Slot) -> u64 {
        self.slots
            .get(&slot)
            .map_or(self.absence_generation, |meta| meta.generation)
    }

    fn allocate_generation(&mut self) -> u64 {
        let generation = self.next_generation;
        self.next_generation = self
            .next_generation
            .checked_add(1)
            .expect("shred-window generation exhausted");
        generation
    }

    fn memory_bytes(&self) -> usize {
        self.payload_bytes
            .checked_add(self.fec_bytes)
            .and_then(|bytes| bytes.checked_add(self.metadata_bytes))
            .and_then(|bytes| bytes.checked_add(self.reserved_bytes))
            .expect("accounting was checked at every mutation")
    }

    fn admission_delta(&self, shred: &Shred) -> Result<Accounting> {
        let slot = shred.slot();
        let fec_set_index = shred.fec_set_index();
        if let Some(batch) = self
            .slots
            .get(&slot)
            .and_then(|meta| meta.batches.get(&fec_set_index))
            && batch.shreds.contains_key(&shred.id())
        {
            return Ok(Accounting::default());
        }
        let new_slot = !self.slots.contains_key(&slot);
        let new_fec = self
            .slots
            .get(&slot)
            .is_none_or(|meta| !meta.batches.contains_key(&fec_set_index));
        let payload_len = shred.payload().len();
        Ok(Accounting {
            payload_bytes: if shred.is_data() { payload_len } else { 0 },
            fec_bytes: if shred.is_code() {
                MAX_SHRED_PAYLOAD_BYTES
            } else {
                0
            },
            metadata_bytes: usize::from(new_slot)
                .checked_mul(SLOT_METADATA_BYTES)
                .and_then(|bytes| bytes.checked_add(usize::from(new_fec) * FEC_METADATA_BYTES))
                .and_then(|bytes| bytes.checked_add(SHRED_METADATA_BYTES))
                .ok_or(WindowError::AccountingOverflow)?,
            slots: usize::from(new_slot),
            fec_sets: usize::from(new_fec),
            shreds: 1,
            conflicts: 0,
        })
    }

    fn ensure_capacity(&mut self, delta: Accounting, incoming: Slot) -> Result<Admission> {
        let mut last_eviction = None;
        loop {
            let cause = self.capacity_cause(delta)?;
            let Some(cause) = cause else {
                return Ok(Admission::Admitted(last_eviction));
            };
            let victim = match self.retention_policy {
                RetentionPolicy::BootstrapLiveTail => {
                    self.slots.iter().find_map(|(&slot, meta)| {
                        (slot < incoming && !meta.is_leased()).then_some(slot)
                    })
                }
                RetentionPolicy::SteadyReplay => self
                    .slots
                    .iter()
                    .rev()
                    .find_map(|(&slot, meta)| {
                        (slot > incoming && !meta.is_complete() && !meta.is_leased())
                            .then_some(slot)
                    })
                    .or_else(|| {
                        self.slots.iter().rev().find_map(|(&slot, meta)| {
                            (slot > incoming && meta.is_complete() && !meta.is_leased())
                                .then_some(slot)
                        })
                    }),
            };
            let Some(victim) = victim else {
                return Ok(Admission::Dropped);
            };
            let meta = self
                .slots
                .remove(&victim)
                .expect("victim selected from slots");
            let generation = meta.generation;
            self.note_removed(victim, &meta);
            self.absence_generation = self.allocate_generation();
            self.eviction_revision = self
                .eviction_revision
                .checked_add(1)
                .ok_or(WindowError::AccountingOverflow)?;
            self.evicted = self
                .evicted
                .checked_add(1)
                .ok_or(WindowError::AccountingOverflow)?;
            self.evicted_by_cause[cause.index()] = self.evicted_by_cause[cause.index()]
                .checked_add(1)
                .ok_or(WindowError::AccountingOverflow)?;
            let eviction = Eviction {
                slot: victim,
                fec_set_index: None,
                generation,
                cause,
                revision: self.eviction_revision,
            };
            if self.eviction_journal.len() == self.eviction_journal_limit {
                self.eviction_journal.pop_front();
            }
            self.eviction_journal.push_back(eviction);
            last_eviction = Some(eviction);
        }
    }

    fn capacity_cause(&self, delta: Accounting) -> Result<Option<EvictionCause>> {
        let add = |value: usize, delta: usize| {
            value
                .checked_add(delta)
                .ok_or(WindowError::AccountingOverflow)
        };
        if add(self.slots.len(), delta.slots)? > self.config.max_slots {
            return Ok(Some(EvictionCause::SlotLimit));
        }
        if add(self.fec_sets, delta.fec_sets)? > self.config.max_fec_sets {
            return Ok(Some(EvictionCause::FecSetLimit));
        }
        if add(self.shreds, delta.shreds)? > self.config.max_shreds {
            return Ok(Some(EvictionCause::ShredLimit));
        }
        if add(self.conflicts, delta.conflicts)? > self.config.max_conflicts {
            return Ok(Some(EvictionCause::ConflictLimit));
        }
        let delta_bytes = delta
            .payload_bytes
            .checked_add(delta.fec_bytes)
            .and_then(|bytes| bytes.checked_add(delta.metadata_bytes))
            .ok_or(WindowError::AccountingOverflow)?;
        if add(self.memory_bytes(), delta_bytes)? > self.config.memory_bytes {
            return Ok(Some(EvictionCause::Memory));
        }
        Ok(None)
    }

    fn note_shred_added(&mut self, shred: &Shred, new_fec: bool) -> Result<()> {
        if shred.is_data() {
            self.payload_bytes = self
                .payload_bytes
                .checked_add(shred.payload().len())
                .ok_or(WindowError::AccountingOverflow)?;
        } else {
            self.fec_bytes = self
                .fec_bytes
                .checked_add(MAX_SHRED_PAYLOAD_BYTES)
                .ok_or(WindowError::AccountingOverflow)?;
        }
        self.shreds = self
            .shreds
            .checked_add(1)
            .ok_or(WindowError::AccountingOverflow)?;
        self.metadata_bytes = self
            .metadata_bytes
            .checked_add(SHRED_METADATA_BYTES)
            .and_then(|bytes| bytes.checked_add(if new_fec { FEC_METADATA_BYTES } else { 0 }))
            .ok_or(WindowError::AccountingOverflow)?;
        if new_fec {
            self.fec_sets = self
                .fec_sets
                .checked_add(1)
                .ok_or(WindowError::AccountingOverflow)?;
        }
        Ok(())
    }

    fn assert_accounting(&self) -> Result<()> {
        let actual = self
            .slots
            .values()
            .fold(Accounting::default(), |mut sum, meta| {
                let value = slot_accounting(meta);
                sum.payload_bytes += value.payload_bytes;
                sum.fec_bytes += value.fec_bytes;
                sum.metadata_bytes += value.metadata_bytes;
                sum.slots += value.slots;
                sum.fec_sets += value.fec_sets;
                sum.shreds += value.shreds;
                sum.conflicts += value.conflicts;
                sum
            });
        if actual.payload_bytes != self.payload_bytes
            || actual.fec_bytes != self.fec_bytes
            || actual.metadata_bytes != self.metadata_bytes
            || actual.fec_sets != self.fec_sets
            || actual.shreds != self.shreds
            || actual.conflicts != self.conflicts
            || actual.slots != self.slots.len()
            || self.memory_bytes() > self.config.memory_bytes
            || self.slots.len() > self.config.max_slots
            || self.fec_sets > self.config.max_fec_sets
            || self.shreds > self.config.max_shreds
            || self.conflicts > self.config.max_conflicts
        {
            return Err(WindowError::AccountingInvariant);
        }
        Ok(())
    }

    /// Parse + record one incoming shred (data or coding). Returns the slot,
    /// the erasure-set index, and whether window state actually changed.
    fn record_shred(&mut self, shred: Shred) -> Result<RecordStatus> {
        let slot = shred.slot();
        let fec_set_index = shred.fec_set_index();
        if self.slots.get(&slot).is_some_and(|meta| meta.ambiguous) {
            return Ok(RecordStatus::Ambiguous);
        }
        if shred.is_data() {
            self.validate_data_admission(&shred)?;
        }
        if self.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
            let status = self.completed_shred_status(slot, &shred);
            if matches!(status, RecordStatus::Ambiguous) {
                self.mark_ambiguous(slot);
            }
            return Ok(status);
        }
        if shred.is_code() && shred.index() >= MAX_CODE_SHREDS_PER_SLOT as u32 {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "coding",
                index: shred.index(),
                max_exclusive: MAX_CODE_SHREDS_PER_SLOT as u32,
            });
        }

        let id = shred.id();
        if shred.is_data()
            && let Some(existing) = self.slots.get(&slot).and_then(|meta| {
                meta.batches
                    .values()
                    .find_map(|batch| batch.shreds.get(&id))
            })
        {
            return Ok(match existing.compare(&shred) {
                ShredComparison::SamePayload => RecordStatus::Duplicate,
                ShredComparison::ConflictingPayload => {
                    self.mark_ambiguous(slot);
                    RecordStatus::Ambiguous
                }
                ShredComparison::DifferentId => unreachable!("looked up by shred id"),
            });
        }
        let mut new_batch = false;
        let admission = {
            let meta = self.ensure_slot(slot);
            match meta.batches.entry(fec_set_index) {
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let batch = entry.get_mut();
                    if let Some(existing) = batch.shreds.get(&id) {
                        match existing.compare(&shred) {
                            ShredComparison::SamePayload => return Ok(RecordStatus::Duplicate),
                            ShredComparison::ConflictingPayload => Err(()),
                            ShredComparison::DifferentId => unreachable!("looked up by shred id"),
                        }
                    } else if batch.meta.check_shred(&shred).is_err() {
                        Err(())
                    } else {
                        Ok(())
                    }
                }
                std::collections::btree_map::Entry::Vacant(entry) => match FecBatch::new(&shred) {
                    Ok(batch) => {
                        entry.insert(batch);
                        new_batch = true;
                        Ok(())
                    }
                    Err(_) => Err(()),
                },
            }
        };
        if admission.is_err()
            || !self.retained_data_matches_exact_geometry(slot, fec_set_index)
            || !self.fec_ranges_are_coherent(slot)
        {
            if new_batch {
                self.slots
                    .get_mut(&slot)
                    .expect("slot created above")
                    .batches
                    .remove(&fec_set_index);
            }
            self.mark_ambiguous(slot);
            return Ok(RecordStatus::Ambiguous);
        }

        let status = if shred.is_data() {
            self.record_data(&shred)?
        } else {
            self.record_coding(&shred)?
        };
        if matches!(status, RecordStatus::New) {
            let retained = if shred.is_data() {
                let payload = self.slots[&slot].data[&shred.index()].clone();
                RetainedShred::Data(payload)
            } else {
                RetainedShred::Code(shred.clone())
            };
            self.slots
                .get_mut(&slot)
                .expect("slot created above")
                .batches
                .get_mut(&fec_set_index)
                .expect("FEC batch created above")
                .shreds
                .insert(id, retained);
            self.note_shred_added(&shred, new_batch)?;
        }
        if !self.terminal_fec_geometry_is_coherent(slot) {
            self.mark_ambiguous(slot);
            return Ok(RecordStatus::Ambiguous);
        }
        if !matches!(status, RecordStatus::New) && new_batch {
            self.slots
                .get_mut(&slot)
                .expect("slot created above")
                .batches
                .remove(&fec_set_index);
        }
        Ok(status)
    }

    /// A complete slot is immutable. Exact duplicates retain their distinct
    /// result, coherent late observations are ignored without growing FEC state,
    /// and a valid conflicting identity or adjacent chain fails the slot closed.
    fn completed_shred_status(&self, slot: Slot, shred: &Shred) -> RecordStatus {
        let meta = self.slots.get(&slot).expect("complete slot exists");
        let fec_set_index = shred.fec_set_index();
        let last_index = meta.last_index.expect("complete slot has last index");
        if let Some(batch) = meta.batches.get(&fec_set_index) {
            if let Some(existing) = batch.shreds.get(&shred.id()) {
                return match existing.compare(shred) {
                    ShredComparison::SamePayload => RecordStatus::Duplicate,
                    ShredComparison::ConflictingPayload => RecordStatus::Ambiguous,
                    ShredComparison::DifferentId => unreachable!("looked up by shred id"),
                };
            }
            let mut candidate = batch.meta.clone();
            return if candidate.check_shred(shred).is_ok() {
                RecordStatus::Ignored
            } else {
                RecordStatus::Ambiguous
            };
        }

        let Ok(candidate) = FecSetMeta::new(shred) else {
            return RecordStatus::Ambiguous;
        };
        if candidate.num_data().is_none() || fec_set_index > last_index {
            return RecordStatus::Ambiguous;
        }
        let mut batches: Vec<_> = meta
            .batches
            .iter()
            .map(|(&index, batch)| (index, &batch.meta))
            .collect();
        batches.push((fec_set_index, &candidate));
        batches.sort_unstable_by_key(|(index, _)| *index);
        if batches.windows(2).any(|pair| {
            let (left_index, left) = pair[0];
            let (right_index, right) = pair[1];
            let Some(left_end) = left
                .num_data()
                .and_then(|count| left_index.checked_add(u32::from(count)))
            else {
                return false;
            };
            left_end > right_index
                || (left_end == right_index
                    && !matches!(check_same_slot_fec_chain(left, right), Ok(true)))
        }) {
            RecordStatus::Ambiguous
        } else {
            RecordStatus::Ignored
        }
    }

    fn fec_ranges_are_coherent(&self, slot: Slot) -> bool {
        let Some(meta) = self.slots.get(&slot) else {
            return true;
        };
        let batches: Vec<_> = meta.batches.iter().collect();
        batches.windows(2).all(|pair| {
            let (&left_index, left) = pair[0];
            let (&right_index, right) = pair[1];
            let Some(left_end) = left
                .meta
                .num_data()
                .and_then(|count| left_index.checked_add(u32::from(count)))
            else {
                return true;
            };
            left_end < right_index
                || (left_end == right_index
                    && matches!(check_same_slot_fec_chain(&left.meta, &right.meta), Ok(true)))
        })
    }

    fn terminal_fec_geometry_is_coherent(&self, slot: Slot) -> bool {
        let Some(meta) = self.slots.get(&slot) else {
            return true;
        };
        let Some(last_index) = meta.last_index else {
            return true;
        };
        // Agave permits the final FEC set to extend beyond LAST: its erasure
        // geometry is padded even when the slot ends partway through the set.
        // What cannot belong to that terminal candidate is another set whose
        // data range starts after LAST.
        meta.batches
            .iter()
            .all(|(&fec_set_index, _)| fec_set_index <= last_index)
    }

    fn retained_data_matches_exact_geometry(&self, slot: Slot, fec_set_index: u32) -> bool {
        let Some(batch) = self
            .slots
            .get(&slot)
            .and_then(|meta| meta.batches.get(&fec_set_index))
        else {
            return true;
        };
        if batch.meta.num_data().is_none() {
            return true;
        }
        batch
            .shreds
            .values()
            .filter(|shred| shred.is_data())
            .all(|shred| {
                let Ok(shred) = shred.to_shred() else {
                    return false;
                };
                let mut exact = batch.meta.clone();
                exact.check_shred(&shred).is_ok()
            })
    }

    fn mark_ambiguous(&mut self, slot: Slot) {
        if self.slots.get(&slot).is_some_and(|meta| meta.ambiguous) {
            return;
        }
        let before = self.slots.get(&slot).map(slot_accounting);
        if let Some(meta) = self.slots.get_mut(&slot) {
            meta.ambiguous = true;
            meta.completion_sent = false;
            meta.data.clear();
            for batch in meta.batches.values_mut() {
                batch.recovering = false;
                batch.shreds.clear();
            }
        }
        if let (Some(before), Some(meta)) = (before, self.slots.get(&slot)) {
            let after = slot_accounting(meta);
            self.payload_bytes -= before.payload_bytes - after.payload_bytes;
            self.fec_bytes -= before.fec_bytes - after.fec_bytes;
            self.metadata_bytes -= before.metadata_bytes - after.metadata_bytes;
            self.shreds -= before.shreds - after.shreds;
        }
        self.conflicts = self
            .conflicts
            .checked_add(1)
            .expect("conflict count bounded");
        if self.incomplete_above_root.insert(slot) {
            self.complete_above_root = self.complete_above_root.saturating_sub(1);
        }
        self.remove_ready(slot);
    }

    /// Completion transition + RAM-budget enforcement — the tail of an insert.
    /// Tolerates the slot having been taken/pruned by a racing thread while a
    /// recovery ran unlocked (the racing path already signaled completion).
    fn finish_insert(&mut self, slot: Slot, eviction: Option<Eviction>) -> Result<InsertResult> {
        let Some(meta) = self.slots.get_mut(&slot) else {
            return Ok(
                eviction.map_or(InsertResult::Inserted, |eviction| InsertResult::Evicted {
                    eviction,
                    ready: None,
                }),
            );
        };
        if meta.ambiguous {
            return Err(WindowError::AmbiguousSlot { slot });
        }
        let completed_now = meta.is_complete() && !meta.completion_sent;
        let parent_slot = meta.parent_slot;
        if completed_now {
            meta.completion_sent = true;
            // incomplete → complete transition (maintains the O(1) gauges).
            if self.incomplete_above_root.remove(&slot) {
                self.complete_above_root = self.complete_above_root.saturating_add(1);
            }
        }

        let ready_now = if completed_now {
            let meta = self.slots.get(&slot).expect("completed slot exists");
            let terminal_fec_root = meta
                .batches
                .range(..=meta.last_index.expect("complete slot has last index"))
                .next_back()
                .expect("complete slot has at least one FEC set")
                .1
                .meta
                .id()
                .merkle_root();
            Some(ReadyCandidate {
                token: CandidateToken {
                    slot,
                    terminal_fec_root,
                    generation: meta.generation,
                },
                parent_slot: meta
                    .parent_slot
                    .expect("complete slot has data shred 0, which carries the parent"),
            })
        } else {
            None
        };
        if let Some(candidate) = ready_now {
            self.ready.insert(slot, candidate);
            self.bump_readiness_revision();
        }

        let ready = completed_now.then(|| ReadyCandidate {
            token: self.ready[&slot].token,
            parent_slot: parent_slot
                .expect("complete slot has data shred 0, which carries the parent"),
        });
        self.assert_accounting()?;
        if let Some(eviction) = eviction {
            Ok(InsertResult::Evicted { eviction, ready })
        } else if let Some(ready) = ready {
            Ok(InsertResult::Ready(ready))
        } else {
            Ok(InsertResult::Inserted)
        }
    }

    /// Ensure a slot exists (created RAM-resident + registered in the maintained
    /// indexes) and return a mutable handle to it.
    fn ensure_slot(&mut self, slot: Slot) -> &mut SlotMeta {
        // Register a brand-new slot in the maintained indexes (incomplete +
        // resident) before creating it. New slots are always born RAM-resident.
        if !self.slots.contains_key(&slot) {
            self.incomplete_above_root.insert(slot);
            self.metadata_bytes = self
                .metadata_bytes
                .checked_add(SLOT_METADATA_BYTES)
                .expect("slot admission prechecked metadata capacity");
        }
        if !self.slots.contains_key(&slot) {
            let generation = self.allocate_generation();
            self.slots.insert(
                slot,
                SlotMeta {
                    generation,
                    parent_slot: None,
                    last_index: None,
                    received_height: 0,
                    received: BTreeSet::new(),
                    consumed: 0,
                    completed_data_indexes: BTreeSet::new(),
                    data: BTreeMap::new(),
                    batches: BTreeMap::new(),
                    ambiguous: false,
                    completion_sent: false,
                    selected_leases: 0,
                    harvest_leases: 0,
                },
            );
        }
        self.slots.get_mut(&slot).expect("slot inserted above")
    }

    fn revalidate_token(&mut self, token: CandidateToken) -> Result<ReadyCandidate> {
        if self.ready.get(&token.slot).is_some_and(|candidate| {
            candidate.token == token
                && self
                    .slots
                    .get(&token.slot)
                    .is_some_and(|meta| meta.is_complete() && meta.generation == token.generation)
        }) {
            return Ok(self.ready[&token.slot]);
        }
        self.stale_tokens = self.stale_tokens.saturating_add(1);
        Err(WindowError::StaleCandidate { slot: token.slot })
    }

    fn bump_readiness_revision(&mut self) {
        self.readiness_revision = self
            .readiness_revision
            .checked_add(1)
            .expect("shred-window readiness revision exhausted");
    }

    fn remove_ready(&mut self, slot: Slot) {
        if self.ready.remove(&slot).is_some() {
            self.bump_readiness_revision();
        }
    }

    /// Record one data payload in the slot's primary ownership map. FEC state
    /// stores an Arc reference to this allocation rather than a second payload.
    fn record_data(&mut self, shred: &Shred) -> Result<RecordStatus> {
        let slot = shred.slot();
        let index = shred.index();
        let flags = shred_flags(shred);
        let payload = shred.payload();
        let max_exclusive = MAX_DATA_SHREDS_PER_SLOT as u32;
        if index >= max_exclusive {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "data",
                index,
                max_exclusive,
            });
        }
        let parent_slot = shred
            .parent()
            .map_err(|error| WindowError::Shred(error.to_string()))?;
        if let Some(meta) = self.slots.get(&slot) {
            if meta.received.contains(&index) {
                return Ok(RecordStatus::Duplicate);
            }
            // Agave blockstore::should_insert_data_shred: once LAST establishes
            // the slot boundary, no new data shred may land at or beyond it.
            if let Some(last_index) = meta.last_index
                && index >= last_index
            {
                return Err(WindowError::DataIndexAtOrAfterLast {
                    slot,
                    index,
                    last_index,
                });
            }
            // Agave SlotMeta.received is index+1. A first LAST below that height
            // conflicts with data already accepted for a longer slot version.
            if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)
                && u64::from(index) < meta.received_height
            {
                return Err(WindowError::LastIndexBelowReceived {
                    slot,
                    index,
                    received_height: meta.received_height,
                });
            }
            if let Some(existing) = meta.parent_slot
                && existing != parent_slot
            {
                return Err(WindowError::ConflictingParentSlots {
                    slot,
                    first: existing,
                    second: parent_slot,
                });
            }
        }

        self.ensure_slot(slot)
            .data
            .insert(index, Arc::from(payload.as_ref()));

        let meta = self.slots.get_mut(&slot).expect("slot recorded above");
        if meta.parent_slot.is_none() {
            meta.parent_slot = Some(parent_slot);
        }
        meta.received_height = meta.received_height.max(u64::from(index) + 1);
        meta.received.insert(index);
        // Advance the contiguous received prefix (agave SlotMeta.consumed):
        // amortized O(1) per shred — each index advances the cursor at most once.
        if index == meta.consumed {
            meta.consumed = meta
                .consumed
                .checked_add(1)
                .expect("data index is structurally bounded");
            while meta.received.contains(&meta.consumed) {
                meta.consumed = meta
                    .consumed
                    .checked_add(1)
                    .expect("data index is structurally bounded");
            }
        }
        if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
            meta.completed_data_indexes.insert(index);
        }
        if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && meta.last_index.is_none() {
            meta.last_index = Some(index);
        }

        // Buffer for recovery only while the set is unresolved. A resolved set
        // (e.g. one whose missing shreds we just rebuilt) skips this — it neither
        // needs nor re-grows a buffer.
        Ok(RecordStatus::New)
    }

    /// Coding shreds live only in the coherent FEC candidate, never the slot store.
    fn record_coding(&mut self, shred: &Shred) -> Result<RecordStatus> {
        let slot = shred.slot();
        let index = shred.index();
        let max_exclusive = MAX_CODE_SHREDS_PER_SLOT as u32;
        if index >= max_exclusive {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "coding",
                index,
                max_exclusive,
            });
        }
        Ok(RecordStatus::New)
    }

    /// Snapshot a recoverable coherent candidate and mark its slot generation in
    /// flight. Further coherent inputs remain tracked; prune/take makes this work
    /// stale, and installation rechecks the generation.
    fn take_recoverable(&mut self, slot: Slot, fec_set_index: u32) -> Option<RecoveryWork> {
        let resolved = {
            let meta = self.slots.get_mut(&slot)?;
            let batch = meta.batches.get_mut(&fec_set_index)?;
            if meta.ambiguous || batch.resolved || batch.recovering {
                return None;
            }
            let num_data = u32::from(batch.meta.num_data()?);
            let have_data = batch
                .shreds
                .values()
                .filter(|shred| shred.is_data())
                .count() as u32;
            if have_data >= num_data {
                batch.resolved = true;
                true
            } else {
                if batch.shreds.len() < num_data as usize {
                    return None;
                }
                batch.recovering = true;
                return Some(RecoveryWork {
                    slot,
                    fec_set_index,
                    generation: meta.generation,
                    shreds: batch
                        .shreds
                        .values()
                        .map(RetainedShred::to_shred)
                        .collect::<std::result::Result<_, _>>()
                        .ok()?,
                });
            }
        };
        if resolved {
            self.release_coding(slot, fec_set_index);
        }
        None
    }

    /// Store data shreds reconstructed by an unlocked FEC recovery via the
    /// normal [`Self::record_data`] path. If the slot was taken (completed by a
    /// racing insert) or pruned while the decode ran, the reconstruction is
    /// dropped — a taken slot was complete, so recovery adds nothing, and
    /// re-creating it would resurrect a committed slot.
    fn record_recovered(
        &mut self,
        work: &RecoveryWork,
        recovered: std::result::Result<Vec<Shred>, ShredValidationError>,
    ) -> Result<RecoveryInstall> {
        let slot = work.slot;
        let fec_set_index = work.fec_set_index;
        let Some(meta) = self.slots.get_mut(&slot) else {
            return Ok(RecoveryInstall::Installed);
        };
        if slot <= self.root || meta.generation != work.generation || meta.ambiguous {
            return Ok(RecoveryInstall::Installed);
        }
        let Some(batch) = meta.batches.get_mut(&fec_set_index) else {
            return Ok(RecoveryInstall::Installed);
        };
        batch.recovering = false;
        if batch.resolved {
            return Ok(RecoveryInstall::Installed);
        }
        let candidate_unchanged = work.shreds.iter().all(|shred| {
            batch
                .shreds
                .get(&shred.id())
                .is_some_and(|current| current.compare(shred) == ShredComparison::SamePayload)
        }) && batch.shreds.len() == work.shreds.len();
        if !candidate_unchanged {
            return Ok(RecoveryInstall::Installed);
        }
        let recovered = match recovered {
            Ok(recovered) => recovered,
            Err(error) => {
                tracing::debug!(slot, fec_set_index, %error, "FEC recover failed");
                return Ok(RecoveryInstall::Installed);
            }
        };
        let existing_ids: HashSet<_> = batch.shreds.keys().copied().collect();
        let mut recovered_data = Vec::new();
        let mut recovered_ids = HashSet::new();
        for shred in recovered.into_iter().filter(|shred| shred.is_data()) {
            if existing_ids.contains(&shred.id()) || !recovered_ids.insert(shred.id()) {
                continue;
            }
            self.validate_or_mark_data_conflict(&shred)?;
            recovered_data.push(shred);
        }
        recovered_data.sort_unstable_by_key(Shred::index);

        let delta = recovered_data
            .iter()
            .try_fold(Accounting::default(), |delta, shred| {
                delta.checked_add(self.admission_delta(shred)?)
            })?;
        if !matches!(self.ensure_capacity(delta, slot)?, Admission::Admitted(_)) {
            return Ok(RecoveryInstall::CapacityDropped);
        }
        let Some(meta) = self.slots.get(&slot) else {
            return Ok(RecoveryInstall::Installed);
        };
        if meta.generation != work.generation || meta.ambiguous {
            return Ok(RecoveryInstall::Installed);
        }
        let Some(batch) = meta.batches.get(&fec_set_index) else {
            return Ok(RecoveryInstall::Installed);
        };
        let candidate_unchanged = work.shreds.iter().all(|shred| {
            batch
                .shreds
                .get(&shred.id())
                .is_some_and(|current| current.compare(shred) == ShredComparison::SamePayload)
        }) && batch.shreds.len() == work.shreds.len();
        if !candidate_unchanged {
            return Ok(RecoveryInstall::Installed);
        }

        let mut count = 0u64;
        for shred in &recovered_data {
            match self.record_data(shred) {
                Ok(RecordStatus::New) => {
                    let retained =
                        RetainedShred::Data(self.slots[&slot].data[&shred.index()].clone());
                    self.slots
                        .get_mut(&slot)
                        .expect("generation checked above")
                        .batches
                        .get_mut(&fec_set_index)
                        .expect("FEC batch checked above")
                        .shreds
                        .insert(shred.id(), retained);
                    self.note_shred_added(shred, false)?;
                    count = count
                        .checked_add(1)
                        .ok_or(WindowError::AccountingOverflow)?;
                }
                Ok(RecordStatus::Duplicate | RecordStatus::Ignored | RecordStatus::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }
        self.slots
            .get_mut(&slot)
            .expect("generation checked above")
            .batches
            .get_mut(&fec_set_index)
            .expect("FEC batch checked above")
            .resolved = true;
        self.release_coding(slot, fec_set_index);
        if count > 0 {
            self.recovered_shreds = self
                .recovered_shreds
                .checked_add(count)
                .ok_or(WindowError::AccountingOverflow)?;
            tracing::debug!(
                slot,
                fec_set_index,
                recovered = count,
                "FEC recovered data shreds"
            );
        }
        Ok(RecoveryInstall::Installed)
    }

    fn release_coding(&mut self, slot: Slot, fec_set_index: u32) {
        let Some(batch) = self
            .slots
            .get_mut(&slot)
            .and_then(|meta| meta.batches.get_mut(&fec_set_index))
        else {
            return;
        };
        let before = batch.shreds.len();
        batch.shreds.retain(|_, shred| shred.is_data());
        let removed = before - batch.shreds.len();
        self.fec_bytes -= removed * MAX_SHRED_PAYLOAD_BYTES;
        self.metadata_bytes -= removed * SHRED_METADATA_BYTES;
        self.shreds -= removed;
    }

    fn validate_data_admission(&self, shred: &Shred) -> Result<()> {
        let slot = shred.slot();
        let index = shred.index();
        let max_exclusive = MAX_DATA_SHREDS_PER_SLOT as u32;
        if index >= max_exclusive {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "data",
                index,
                max_exclusive,
            });
        }
        let parent_slot = shred
            .parent()
            .map_err(|error| WindowError::Shred(error.to_string()))?;
        let Some(meta) = self.slots.get(&slot) else {
            return Ok(());
        };
        if meta.received.contains(&index) {
            let existing = meta.data.get(&index).expect("received index has payload");
            return match RetainedShred::Data(existing.clone()).compare(shred) {
                ShredComparison::SamePayload => Ok(()),
                ShredComparison::ConflictingPayload => Err(WindowError::AmbiguousSlot { slot }),
                ShredComparison::DifferentId => unreachable!("compared the same data index"),
            };
        }
        if let Some(last_index) = meta.last_index
            && index >= last_index
        {
            return Err(WindowError::DataIndexAtOrAfterLast {
                slot,
                index,
                last_index,
            });
        }
        if shred.last_in_slot() && u64::from(index) < meta.received_height {
            return Err(WindowError::LastIndexBelowReceived {
                slot,
                index,
                received_height: meta.received_height,
            });
        }
        if let Some(existing) = meta.parent_slot
            && existing != parent_slot
        {
            return Err(WindowError::ConflictingParentSlots {
                slot,
                first: existing,
                second: parent_slot,
            });
        }
        Ok(())
    }

    fn validate_or_mark_data_conflict(&mut self, shred: &Shred) -> Result<()> {
        match self.validate_data_admission(shred) {
            Ok(()) => Ok(()),
            Err(
                WindowError::ConflictingParentSlots { .. }
                | WindowError::DataIndexAtOrAfterLast { .. }
                | WindowError::LastIndexBelowReceived { .. }
                | WindowError::AmbiguousSlot { .. },
            ) => {
                let slot = shred.slot();
                self.mark_ambiguous(slot);
                Err(WindowError::AmbiguousSlot { slot })
            }
            Err(error) => Err(error),
        }
    }

    /// Adjust maintained indexes and all logical ownership charges for removal.
    fn note_removed(&mut self, slot: Slot, meta: &SlotMeta) {
        self.remove_ready(slot);
        if meta.is_complete() {
            self.complete_above_root = self.complete_above_root.saturating_sub(1);
        } else {
            self.incomplete_above_root.remove(&slot);
        }
        let accounting = slot_accounting(meta);
        self.payload_bytes -= accounting.payload_bytes;
        self.fec_bytes -= accounting.fec_bytes;
        self.metadata_bytes -= accounting.metadata_bytes;
        self.fec_sets -= accounting.fec_sets;
        self.shreds -= accounting.shreds;
        if meta.ambiguous {
            self.conflicts -= 1;
        }
    }
}

impl SlotMeta {
    fn is_leased(&self) -> bool {
        self.selected_leases != 0 || self.harvest_leases != 0
    }

    /// Agave `SlotMeta::is_full` requires the contiguous received prefix to equal
    /// exactly one past `last_index`. Every retained data shred already carries a
    /// sanitized FEC identity, so data-only repair can become ready once those
    /// identities form one valid MR/CMR chain. Exact coding geometry remains a
    /// prerequisite for recovery, not for replaying a complete data prefix.
    fn is_complete(&self) -> bool {
        if self.ambiguous {
            return false;
        }
        let Some(last_index) = self.last_index else {
            return false;
        };
        if u64::from(self.consumed) != u64::from(last_index) + 1 {
            return false;
        }
        let mut batches = self
            .batches
            .range(..=last_index)
            .map(|(&index, batch)| (index, &batch.meta));
        let Some((0, first)) = batches.next() else {
            return false;
        };
        batches
            .try_fold(first, |previous, (_, current)| {
                let chained = if previous.num_data().is_some() {
                    matches!(check_same_slot_fec_chain(previous, current), Ok(true))
                } else {
                    previous
                        .id()
                        .fec_set_index()
                        .checked_add(DATA_SHREDS_PER_FEC_BLOCK as u32)
                        == Some(current.id().fec_set_index())
                        && previous.id().merkle_root() == current.chained_merkle_root()
                };
                chained.then_some(current)
            })
            .is_some()
    }
}

/// Validate and Reed-Solomon decode one coherent erasure set. Pure and eager:
/// no output is exposed unless Agave validates the complete candidate.
fn recover_data_shreds(
    shreds: &[Shred],
    rs_cache: &ReedSolomonCache,
    slot: Slot,
    fec_set_index: u32,
) -> std::result::Result<Vec<Shred>, ShredValidationError> {
    recover_validated(shreds.iter().cloned(), rs_cache).inspect_err(|error| {
        tracing::debug!(slot, fec_set_index, %error, "FEC recover failed");
    })
}

fn shred_flags(shred: &Shred) -> ShredFlags {
    let mut flags = ShredFlags::empty();
    if shred.data_complete() {
        flags |= ShredFlags::DATA_COMPLETE_SHRED;
    }
    if shred.last_in_slot() {
        flags |= ShredFlags::LAST_SHRED_IN_SLOT;
    }
    flags
}

fn is_fixed_fec_set(index: u32, fec_set_index: u32) -> bool {
    fec_set_index
        .checked_add(DATA_SHREDS_PER_FEC_BLOCK as u32)
        .is_some_and(|end| {
            index >= fec_set_index
                && index < end
                && fec_set_index.is_multiple_of(DATA_SHREDS_PER_FEC_BLOCK as u32)
        })
}

fn validate_fixed_fec_shred(shred: &Shred) -> Result<()> {
    if !is_fixed_fec_set(shred.index(), shred.fec_set_index()) {
        return Err(WindowError::InvalidShred("misaligned fixed FEC set"));
    }
    if shred.is_code() {
        let geometry = shred
            .coding_geometry()
            .map_err(|error| WindowError::Shred(error.to_string()))?
            .ok_or(WindowError::InvalidShred("missing coding geometry"))?;
        if usize::from(geometry.num_data()) != DATA_SHREDS_PER_FEC_BLOCK
            || usize::from(geometry.num_coding()) != DATA_SHREDS_PER_FEC_BLOCK
        {
            return Err(WindowError::InvalidShred("non-fixed coding geometry"));
        }
    }
    if shred.is_data()
        && shred.last_in_slot()
        && !(shred.index() + 1).is_multiple_of(DATA_SHREDS_PER_FEC_BLOCK as u32)
    {
        return Err(WindowError::InvalidShred("misaligned last data index"));
    }
    Ok(())
}

fn decode_slot_entries(
    slot: Slot,
    payloads: Vec<Arc<[u8]>>,
    completed_data_indexes: &BTreeSet<u32>,
) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    let mut range = Vec::<Arc<[u8]>>::new();

    for payload in payloads {
        let index =
            layout::get_index(&payload).ok_or(WindowError::InvalidShred("missing index"))?;
        range.push(payload);
        if completed_data_indexes.contains(&index) {
            let bytes = Shredder::deshred(range.iter().map(|payload| payload.as_ref()))
                .map_err(|e| WindowError::Shred(e.to_string()))?;
            let decoded = <WincodeVec<Entry, MaxDataShredsLen>>::deserialize(&bytes)
                .map_err(|e| WindowError::EntryDecode(e.to_string()))?;
            entries.extend(decoded);
            range.clear();
        }
    }

    if !range.is_empty() {
        return Err(WindowError::IncompleteSlot { slot });
    }

    Ok(entries)
}

#[cfg(test)]
mod capacity_tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};

    use super::*;

    fn config(max_slots: usize) -> WindowConfig {
        WindowConfig {
            memory_bytes: 512 * 1024 * 1024,
            max_slots,
            max_fec_sets: 256,
            max_shreds: 4096,
            max_conflicts: 64,
            repair_channel_shreds: 16,
        }
    }

    fn shreds(slot: Slot, parent: Slot, complete: bool) -> (Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        shreds_from(slot, parent, complete, 0, 2)
    }

    fn shreds_from(
        slot: Slot,
        parent: Slot,
        complete: bool,
        next_shred_index: u32,
        entry_count: usize,
    ) -> (Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        let keypair = Keypair::new();
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let entries = (0..entry_count)
            .map(|index| Entry::new(&Hash::default(), index as u64 + 1, Vec::new()))
            .collect::<Vec<_>>();
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            complete,
            Hash::default(),
            next_shred_index,
            next_shred_index,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        (data, coding, entries)
    }

    fn insert_all(window: &ShredWindow, shreds: &[Shred]) {
        for shred in shreds {
            window.insert_payload(shred.payload()).unwrap();
        }
    }

    #[test]
    fn zero_capacity_is_invalid() {
        let mut value = config(8);
        value.memory_bytes = 0;
        assert!(matches!(
            ShredWindow::new(value, 0),
            Err(WindowError::InvalidConfig(_))
        ));
        let mut value = config(8);
        value.max_shreds = 0;
        assert!(matches!(
            ShredWindow::new(value, 0),
            Err(WindowError::InvalidConfig(_))
        ));
    }

    #[test]
    fn fixed_fec_set_validation_matches_agave_filter() {
        assert!(is_fixed_fec_set(0, 0));
        assert!(is_fixed_fec_set(31, 0));
        assert!(is_fixed_fec_set(32, 32));
        assert!(!is_fixed_fec_set(32, 0));
        assert!(!is_fixed_fec_set(31, 32));
        assert!(!is_fixed_fec_set(32, 1));
        assert!(!is_fixed_fec_set(u32::MAX, u32::MAX));
    }

    #[test]
    fn malformed_fixed_fec_shreds_are_rejected_before_window_mutation() {
        const COMMON_HEADER_BYTES: usize = 64 + 1 + 8 + 4 + 2 + 4;
        const DATA_FLAGS_OFFSET: usize = COMMON_HEADER_BYTES + 2;

        let window = ShredWindow::new(config(8), 9).unwrap();
        let (valid, _, _) = shreds(10, 9, true);
        insert_all(&window, &valid);
        let slots = window.slot_count();
        let bytes = window.memory_bytes();

        let (misaligned, _, _) = shreds_from(11, 10, false, 1, 2);
        assert!(matches!(
            window.insert_payload(misaligned[0].payload()),
            Err(WindowError::InvalidShred("misaligned fixed FEC set"))
        ));

        let (data, coding, _) = shreds_from(11, 10, false, 0, 2);
        let mut malformed_last = data[0].payload().to_vec();
        malformed_last[DATA_FLAGS_OFFSET] |= ShredFlags::LAST_SHRED_IN_SLOT.bits();
        assert!(matches!(
            window.insert_payload(&malformed_last),
            Err(WindowError::InvalidShred("misaligned last data index"))
        ));

        let mut malformed_coding = coding[0].payload().to_vec();
        malformed_coding[COMMON_HEADER_BYTES..COMMON_HEADER_BYTES + 2]
            .copy_from_slice(&31u16.to_le_bytes());
        assert!(matches!(
            window.insert_payload(&malformed_coding),
            Err(WindowError::InvalidShred("non-fixed coding geometry"))
        ));
        assert_eq!(window.slot_count(), slots);
        assert_eq!(window.memory_bytes(), bytes);
    }

    #[test]
    fn construction_has_no_filesystem_surface() {
        let path = std::env::temp_dir().join(format!(
            "bm-shred-no-disk-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert!(!path.exists());
        drop(ShredWindow::new(config(8), 0).unwrap());
        assert!(!path.exists());
    }

    #[test]
    fn complete_slot_decodes_and_accounting_returns_to_reservation() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let reserved = window.memory_bytes();
        let (data, coding, entries) = shreds(10, 9, true);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        assert_eq!(window.take_slot(10).unwrap().unwrap().1, entries);
        assert_eq!(window.memory_bytes(), reserved);
        assert_eq!(window.slot_count(), 0);
    }

    #[test]
    fn complete_data_prefix_is_ready_without_coding_geometry() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (data, _, entries) = shreds_from(10, 9, true, 0, 2_000);
        assert!(
            data.windows(2)
                .any(|pair| pair[0].fec_set_index() != pair[1].fec_set_index())
        );
        insert_all(&window, &data);
        {
            let inner = window.inner.lock().unwrap();
            let meta = &inner.slots[&10];
            assert!(meta.batches.len() > 1);
            assert!(
                meta.batches
                    .values()
                    .all(|batch| batch.meta.num_data().is_none())
            );
            assert_eq!(Some(meta.consumed - 1), meta.last_index);
        }
        assert!(matches!(
            window.candidate_readiness(10),
            CandidateReadiness::Ready(_)
        ));
        assert_eq!(window.take_slot(10).unwrap().unwrap().1, entries);
    }

    #[test]
    fn narrower_coding_geometry_retroactively_rejects_retained_data() {
        let slot = 10;
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (wide_data, _, _) = shreds_from(slot, 9, false, 0, 1_000);
        assert!(wide_data.len() > 1);
        window
            .insert_payload(wide_data.last().unwrap().payload())
            .unwrap();

        let (_, narrow_coding, _) = shreds_from(slot, 9, false, 0, 1);
        let narrow_count = u32::from(
            FecSetMeta::new(&narrow_coding[0])
                .unwrap()
                .num_data()
                .unwrap(),
        );
        assert!(wide_data.last().unwrap().index() >= narrow_count);
        assert!(matches!(
            window.insert_payload(narrow_coding[0].payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
        assert_eq!(
            window.candidate_readiness(slot),
            CandidateReadiness::Ambiguous
        );
    }

    #[test]
    fn adjacent_chain_is_delayed_until_both_geometries_are_exact() {
        let slot = 10;
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (first_data, first_coding, _) = shreds_from(slot, 9, false, 0, 100);
        let first_end = u32::from(
            FecSetMeta::new(&first_coding[0])
                .unwrap()
                .num_data()
                .unwrap(),
        );
        window.insert_payload(first_data[0].payload()).unwrap();

        let (second_data, _, _) = shreds_from(slot, 9, false, first_end, 100);
        window.insert_payload(second_data[0].payload()).unwrap();
        assert_eq!(
            window.candidate_readiness(slot),
            CandidateReadiness::Incomplete
        );
        assert!(matches!(
            window.insert_payload(first_coding[0].payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
    }

    #[test]
    fn misaligned_fec_ranges_are_rejected_but_aligned_gaps_are_allowed() {
        let slot = 10;
        let (_, first_coding, _) = shreds_from(slot, 9, false, 0, 100);
        assert!(
            FecSetMeta::new(&first_coding[0])
                .unwrap()
                .num_data()
                .unwrap()
                > 1
        );

        let window = ShredWindow::new(config(8), 9).unwrap();
        window.insert_payload(first_coding[0].payload()).unwrap();
        let (_, overlapping_coding, _) = shreds_from(slot, 9, false, 1, 100);
        assert!(matches!(
            window.insert_payload(overlapping_coding[0].payload()),
            Err(WindowError::InvalidShred("misaligned fixed FEC set"))
        ));
        assert_ne!(
            window.candidate_readiness(slot),
            CandidateReadiness::Ambiguous
        );

        let window = ShredWindow::new(config(8), 9).unwrap();
        window.insert_payload(first_coding[0].payload()).unwrap();
        let first_end = u32::from(
            FecSetMeta::new(&first_coding[0])
                .unwrap()
                .num_data()
                .unwrap(),
        );
        let (_, gap_coding, _) = shreds_from(
            slot,
            9,
            false,
            first_end + DATA_SHREDS_PER_FEC_BLOCK as u32,
            100,
        );
        assert!(window.insert_payload(gap_coding[0].payload()).is_ok());
        assert_ne!(
            window.candidate_readiness(slot),
            CandidateReadiness::Ambiguous
        );
    }

    #[test]
    fn duplicate_data_index_from_a_misaligned_fec_is_rejected() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (first_data, first_coding, _) = shreds_from(10, 9, false, 0, 100);
        assert!(first_data.len() > 1);
        window.insert_payload(first_coding[0].payload()).unwrap();
        window.insert_payload(first_data[1].payload()).unwrap();

        let (overlap_data, _, _) = shreds_from(10, 9, false, 1, 100);
        assert_eq!(overlap_data[0].index(), first_data[1].index());
        assert!(matches!(
            window.insert_payload(overlap_data[0].payload()),
            Err(WindowError::InvalidShred("misaligned fixed FEC set"))
        ));
        assert_ne!(
            window.candidate_readiness(10),
            CandidateReadiness::Ambiguous
        );
    }

    #[test]
    fn selected_and_harvest_leases_are_exclusive() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (data, coding, _) = shreds(10, 9, true);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        let token = window.ready_candidates_all()[0].token;

        let selected = window.lease(token, LeaseKind::Selected).unwrap();
        assert!(matches!(
            window.lease(token, LeaseKind::Harvest),
            Err(WindowError::CandidateLeased { slot: 10 })
        ));
        drop(selected);

        let harvest = window.lease(token, LeaseKind::Harvest).unwrap();
        assert!(matches!(
            window.lease(token, LeaseKind::Selected),
            Err(WindowError::CandidateLeased { slot: 10 })
        ));
        drop(harvest);
        assert!(window.lease(token, LeaseKind::Selected).is_ok());
    }

    #[test]
    fn conflict_after_selection_revokes_lease_before_replay() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (data, coding, _) = shreds(10, 9, true);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        let token = window.ready_candidates_all()[0].token;
        let lease = window.lease(token, LeaseKind::Selected).unwrap();

        let (conflicting, _, _) = shreds_from(10, 8, true, 0, 2);
        assert!(matches!(
            window.insert_payload(conflicting[0].payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
        assert!(matches!(
            lease.revalidate(),
            Err(WindowError::StaleCandidate { slot: 10 })
        ));
    }

    #[test]
    fn valid_last_and_received_height_conflicts_are_ambiguous() {
        let window = ShredWindow::new(config(8), 9).unwrap();
        let (prefix, _, _) = shreds_from(10, 9, false, DATA_SHREDS_PER_FEC_BLOCK as u32, 2);
        window
            .insert_payload(prefix.last().unwrap().payload())
            .unwrap();
        let (short_last, _, _) = shreds_from(10, 9, true, 0, 2);
        assert!(short_last.last().unwrap().index() < prefix.last().unwrap().index());
        assert!(matches!(
            window.insert_payload(short_last.last().unwrap().payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));

        let window = ShredWindow::new(config(8), 9).unwrap();
        let (complete, _, _) = shreds(10, 9, true);
        insert_all(&window, &complete);
        let next = complete.last().unwrap().index() + 1;
        let (tail, _, _) = shreds_from(10, 9, false, next, 2);
        assert!(matches!(
            window.insert_payload(tail[0].payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
    }

    #[test]
    fn fec_beyond_terminal_is_ambiguous_before_or_after_last() {
        let slot = 10;
        let (short_data, short_coding, _) = shreds_from(slot, 9, true, 0, 1);
        let last_index = short_data.last().unwrap().index();
        let far_start = last_index + 1 + DATA_SHREDS_PER_FEC_BLOCK as u32;
        let (_, far_coding, _) = shreds_from(slot, 9, false, far_start, 100);

        let window = ShredWindow::new(config(8), 9).unwrap();
        window.insert_payload(far_coding[0].payload()).unwrap();
        for shred in short_data.iter().take(short_data.len() - 1) {
            window.insert_payload(shred.payload()).unwrap();
        }
        assert!(matches!(
            window.insert_payload(short_data.last().unwrap().payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
        assert_eq!(
            window.candidate_readiness(slot),
            CandidateReadiness::Ambiguous
        );

        let window = ShredWindow::new(config(8), 9).unwrap();
        insert_all(&window, &short_data);
        insert_all(&window, &short_coding);
        assert!(matches!(
            window.candidate_readiness(slot),
            CandidateReadiness::Ready(_)
        ));
        assert!(matches!(
            window.insert_payload(far_coding[0].payload()),
            Err(WindowError::AmbiguousSlot { slot: 10 })
        ));
    }

    #[test]
    fn data_and_coding_are_charged_once_and_recovery_stays_bounded() {
        let window = ShredWindow::new(config(8), 10).unwrap();
        let (data, coding, entries) = shreds(11, 10, true);
        let missing = data.len() / 2;
        for (index, shred) in data.iter().enumerate() {
            if index != missing {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        insert_all(&window, &coding);
        assert!(window.memory_bytes() <= window.memory_limit_bytes());
        assert!(window.payload_bytes() > 0);
        assert_eq!(
            window.fec_bytes(),
            0,
            "resolved FEC releases coding payloads"
        );
        assert_eq!(window.take_slot(11).unwrap().unwrap().1, entries);
    }

    #[test]
    fn recovered_batch_capacity_drop_installs_no_prefix() {
        let (data, coding, _) = shreds_from(11, 10, true, 0, 100);
        assert!(data.len() > 2);
        let num_data = usize::from(FecSetMeta::new(&coding[0]).unwrap().num_data().unwrap());
        assert_eq!(num_data, data.len());

        let mut limits = config(8);
        limits.max_shreds = num_data + 1;
        let window = ShredWindow::new(limits, 10).unwrap();
        window.insert_payload(data[0].payload()).unwrap();
        for shred in coding.iter().take(num_data - 1) {
            window.insert_payload(shred.payload()).unwrap();
        }

        assert_eq!(window.recovered_total(), 0);
        assert_eq!(window.shred_count(), num_data);
        assert_eq!(
            window.candidate_readiness(11),
            CandidateReadiness::Incomplete
        );
        let inner = window.inner.lock().unwrap();
        let meta = &inner.slots[&11];
        assert_eq!(meta.data.len(), 1, "no recovered prefix may be installed");
        let batch = &meta.batches[&0];
        assert!(!batch.resolved);
        assert!(!batch.recovering);
        assert_eq!(
            batch
                .shreds
                .values()
                .filter(|shred| shred.is_data())
                .count(),
            1
        );
        inner.assert_accounting().unwrap();
    }

    #[test]
    fn farthest_incomplete_is_evicted_for_nearer_ingress() {
        let window = ShredWindow::new(config(2), 100).unwrap();
        for slot in [200, 300] {
            let (data, _, _) = shreds(slot, slot - 1, false);
            window.insert_payload(data[0].payload()).unwrap();
        }
        let (near, _, _) = shreds(101, 100, false);
        let outcome = window.insert_payload(near[0].payload()).unwrap();
        assert!(matches!(
            outcome,
            InsertResult::Evicted {
                eviction: Eviction {
                    slot: 300,
                    fec_set_index: None,
                    ..
                },
                ..
            }
        ));
        assert_eq!(window.candidate_readiness(300), CandidateReadiness::Missing);
        assert_eq!(window.slot_count(), 2);
    }

    #[test]
    fn incomplete_is_evicted_before_farther_ready_candidate() {
        let window = ShredWindow::new(config(2), 100).unwrap();
        let (ready, coding, _) = shreds(300, 299, true);
        insert_all(&window, &ready);
        insert_all(&window, &coding);
        let (incomplete, _, _) = shreds(200, 199, false);
        window.insert_payload(incomplete[0].payload()).unwrap();
        let (near, _, _) = shreds(101, 100, false);
        let outcome = window.insert_payload(near[0].payload()).unwrap();
        assert!(matches!(
            outcome,
            InsertResult::Evicted {
                eviction: Eviction { slot: 200, .. },
                ..
            }
        ));
        assert!(matches!(
            window.candidate_readiness(300),
            CandidateReadiness::Ready(_)
        ));
    }

    #[test]
    fn metadata_and_shred_count_pressure_never_exceeds_limits() {
        let mut limits = config(32);
        limits.max_fec_sets = 8;
        limits.max_shreds = 8;
        let window = ShredWindow::new(limits, 0).unwrap();
        for slot in (1..=128).rev() {
            let (data, _, _) = shreds(slot, slot - 1, false);
            let _ = window.insert_payload(data[0].payload()).unwrap();
            assert!(window.slot_count() <= limits.max_slots);
            assert!(window.fec_set_count() <= limits.max_fec_sets);
            assert!(window.shred_count() <= limits.max_shreds);
            assert!(window.memory_bytes() <= limits.memory_bytes);
        }
        assert!(window.evicted_total() > 0);
    }

    #[test]
    fn leased_full_cache_drops_incoming_without_overcommit() {
        let window = ShredWindow::new(config(1), 100).unwrap();
        let (data, coding, _) = shreds(101, 100, true);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        let candidate = window.ready_candidates_all()[0];
        let lease = window.lease(candidate.token, LeaseKind::Harvest).unwrap();
        let (incoming, _, _) = shreds(102, 101, false);
        assert_eq!(
            window.insert_payload(incoming[0].payload()).unwrap(),
            InsertResult::CapacityDropped
        );
        assert_eq!(window.capacity_dropped_total(), 1);
        assert!(window.memory_bytes() <= window.memory_limit_bytes());
        assert!(lease.decode_entries().is_ok());
    }

    #[test]
    fn frozen_root_ingress_reaches_a_count_and_byte_plateau() {
        let window = ShredWindow::new(config(4), 100).unwrap();
        for slot in 101..2000 {
            let (data, coding, _) = shreds(slot, slot - 1, false);
            for shred in data.iter().chain(coding.iter()) {
                let _ = window.insert_payload(shred.payload()).unwrap();
            }
            assert!(window.memory_bytes() <= window.memory_limit_bytes());
            assert!(window.slot_count() <= 4);
            assert!(window.fec_set_count() <= 256);
            assert!(window.shred_count() <= 4096);
        }
        assert_eq!(window.slot_count(), 4);
        assert!(window.capacity_dropped_total() > 0);
    }

    #[test]
    fn bootstrap_monotonic_ingress_plateau_retains_newest_slots() {
        let window = ShredWindow::new(config(4), 100).unwrap();
        window.set_retention_policy(RetentionPolicy::BootstrapLiveTail);
        for slot in 101..=200 {
            let (data, _, _) = shreds(slot, slot - 1, false);
            window.insert_payload(data[0].payload()).unwrap();
            assert!(window.slot_count() <= 4);
            assert!(window.memory_bytes() <= window.memory_limit_bytes());
        }

        assert_eq!(
            window
                .inner
                .lock()
                .unwrap()
                .slots
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![197, 198, 199, 200]
        );
        assert_eq!(window.capacity_dropped_total(), 0);
    }

    #[test]
    fn handoff_switches_from_live_tail_to_frontier_retention() {
        let window = ShredWindow::new(config(3), 100).unwrap();
        window.set_retention_policy(RetentionPolicy::BootstrapLiveTail);
        for slot in [150, 200, 300] {
            let (data, _, _) = shreds(slot, slot - 1, false);
            window.insert_payload(data[0].payload()).unwrap();
        }

        window.prune_below(175).unwrap();
        window.set_retention_policy(RetentionPolicy::SteadyReplay);
        for slot in [176, 177] {
            let (frontier, _, _) = shreds(slot, slot - 1, false);
            let outcome = window.insert_payload(frontier[0].payload()).unwrap();
            if slot == 177 {
                assert!(matches!(
                    outcome,
                    InsertResult::Evicted {
                        eviction: Eviction { slot: 300, .. },
                        ..
                    }
                ));
            }
        }
        assert_eq!(
            window
                .inner
                .lock()
                .unwrap()
                .slots
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![176, 177, 200]
        );
    }

    #[test]
    fn eviction_journal_is_revisioned_and_detects_overrun() {
        let window = ShredWindow::new(config(1), 0).unwrap();
        for slot in (1..=80).rev() {
            let (data, _, _) = shreds(slot, slot - 1, false);
            window.insert_payload(data[0].payload()).unwrap();
        }
        let revision = window.eviction_revision();
        assert!(revision >= 64);
        assert!(matches!(
            window.evictions_since(0),
            Err(WindowError::EvictionCursorOverrun { .. })
        ));
        let recent = window.evictions_since(revision - 1).unwrap();
        assert_eq!(recent.revision, revision);
        assert_eq!(recent.evictions.len(), 1);
        assert_eq!(recent.evictions[0].revision, revision);
    }

    #[test]
    fn stale_repair_generation_is_rejected_before_admission() {
        let window = ShredWindow::new(config(1), 0).unwrap();
        let (old, _, _) = shreds(2, 1, false);
        window.insert_payload(old[0].payload()).unwrap();
        let old_generation = window.repair_targets(1, 1, 0, 1, &[]).urgent[0].generation;
        let (near, _, _) = shreds(1, 0, false);
        window.insert_payload(near[0].payload()).unwrap();
        window.prune_below(1).unwrap();
        window.insert_payload(old[0].payload()).unwrap();
        assert!(matches!(
            window.insert_repair_payload(old[0].payload(), old_generation),
            Err(WindowError::StaleRepairGeneration {
                slot: 2,
                expected,
                actual: Some(_),
            }) if expected == old_generation
        ));
    }

    #[test]
    fn widening_discovery_cursor_crosses_128_unknown_slots() {
        let window = ShredWindow::new(config(8), 100).unwrap();
        let mut cursor = 101;
        let mut last = 0;
        for _ in 0..5 {
            let targets = window.repair_targets(8, 8, 32, cursor, &[]);
            assert_eq!(targets.discovery.len(), 32);
            last = targets.discovery.last().unwrap().slot;
            cursor = targets.next_discovery_cursor;
        }
        assert!(last > 228, "cursor must widen beyond a 128-slot gap");
    }

    #[test]
    fn lost_discovery_probe_is_retried_after_bounded_wrap() {
        let window = ShredWindow::new(config(8), 100).unwrap();
        let mut cursor = 101;
        let first = window.repair_targets(8, 8, 32, cursor, &[]);
        let lost = first.discovery[0].clone();
        cursor = first.next_discovery_cursor;

        let mut retried = false;
        for _ in 0..8 {
            let targets = window.repair_targets(8, 8, 32, cursor, &[]);
            retried |= targets
                .discovery
                .iter()
                .any(|target| target.slot == lost.slot && target.generation == lost.generation);
            cursor = targets.next_discovery_cursor;
        }
        assert!(
            retried,
            "lost discovery probe must be retried after cursor wrap"
        );
    }

    #[test]
    fn stale_pre_eviction_discovery_response_is_rejected() {
        let window = ShredWindow::new(config(1), 0).unwrap();
        let target = window.repair_targets(1, 1, 1, 1, &[]).discovery[0].clone();
        assert_eq!(target.slot, 1);

        let (far, _, _) = shreds(3, 2, false);
        window.insert_payload(far[0].payload()).unwrap();
        let (near, _, _) = shreds(2, 1, false);
        assert!(matches!(
            window.insert_payload(near[0].payload()).unwrap(),
            InsertResult::Evicted { .. }
        ));

        let (delayed, _, _) = shreds(1, 0, false);
        let expected = target.generation;
        assert!(matches!(
            window.insert_repair_payload(delayed[0].payload(), expected),
            Err(WindowError::StaleRepairGeneration {
                slot: 1,
                expected: rejected,
                actual: None,
            }) if rejected == expected
        ));
        assert_eq!(window.candidate_readiness(1), CandidateReadiness::Missing);
    }

    #[test]
    fn evicted_confirmed_child_is_an_urgent_repair_target() {
        let window = ShredWindow::new(config(1), 100).unwrap();
        window.set_retention_policy(RetentionPolicy::BootstrapLiveTail);
        let (confirmed_data, confirmed_coding, _) = shreds(101, 100, true);
        insert_all(&window, &confirmed_data);
        insert_all(&window, &confirmed_coding);
        let old_generation = window.ready_candidates_all()[0].token.generation;

        let (newer, _, _) = shreds(102, 101, false);
        assert!(matches!(
            window.insert_payload(newer[0].payload()).unwrap(),
            InsertResult::Evicted { eviction, .. } if eviction.slot == 101
        ));
        let targets = window.repair_targets(8, 8, 8, 102, &[100, 101]);
        let target = targets
            .urgent
            .iter()
            .find(|target| target.slot == 101)
            .expect("absent confirmed child must be urgent");
        assert_ne!(target.generation, old_generation);
        assert_eq!(target.highest_request_index, Some(0));
    }

    #[test]
    fn prune_releases_metadata_payload_and_fec_counts() {
        let window = ShredWindow::new(config(8), 100).unwrap();
        let (data, coding, _) = shreds(101, 100, false);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        assert!(window.shred_count() > 0);
        window.prune_below(101).unwrap();
        assert_eq!(window.slot_count(), 0);
        assert_eq!(window.fec_set_count(), 0);
        assert_eq!(window.shred_count(), 0);
        assert_eq!(window.payload_bytes(), 0);
        assert_eq!(window.fec_bytes(), 0);
    }

    #[test]
    fn no_segment_artifacts_exist_in_temp_directory() {
        let before = fs::read_dir(std::env::temp_dir()).unwrap().count();
        let window = ShredWindow::new(config(2), 0).unwrap();
        let (data, coding, _) = shreds(1, 0, false);
        insert_all(&window, &data);
        insert_all(&window, &coding);
        drop(window);
        let after = fs::read_dir(std::env::temp_dir()).unwrap().count();
        assert_eq!(after, before);
    }
}
