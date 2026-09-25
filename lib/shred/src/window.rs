use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_hash::Hash;
use solana_ledger::shred::{
    DATA_SHREDS_PER_FEC_BLOCK, Error as ShredError, MAX_CODE_SHREDS_PER_SLOT,
    MAX_DATA_SHREDS_PER_SLOT, ReedSolomonCache, Shred, ShredFlags, Shredder, layout, recover,
};
use thiserror::Error;
use wincode::{Deserialize as _, containers::Vec as WincodeVec};

const SEGMENT_TARGET_BYTES: u64 = 256 * 1024 * 1024;
/// Dedicated deletable child of the operator-supplied shreds dir. `open` only
/// ever recursively deletes THIS directory, never the supplied path itself
/// (P0-8: `--shreds-dir` is operator-controlled — a typo must not destroy an
/// arbitrary tree).
const WINDOW_SUBDIR: &str = "window";
/// Ownership marker written when bm creates the window subdirectory; `open`
/// wipes an existing non-empty window dir only when the marker proves bm made it.
const OWNERSHIP_MARKER: &str = ".bm-shred-window";
const RECORD_HEADER_LEN: u64 = 8 + 4 + 1 + 4;
const DATA_SHRED_PARENT_OFFSET_START: usize = 83;
const DATA_SHRED_PARENT_OFFSET_END: usize = 85;

fn next_generation() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("shred generation exhausted")
}

#[derive(Debug, Clone, Copy)]
struct RecoveryTicket {
    slot: Slot,
    fec_set_index: u32,
    set_root: Hash,
    sibling: Option<Hash>,
    generation: u64,
    version_generation: u64,
}

/// Storage sizing for the frontier-anchored resident shred ring. See
/// `docs/design/frontier-anchored-shred-ring.md`.
#[derive(Debug, Clone, Copy)]
pub struct WindowConfig {
    /// Zone H width `K`: the slot span `(root, root + ram_slots]` whose shred
    /// payloads are held RAM-resident so `take_slot` at the replay frontier never
    /// faults to disk. Never spilled.
    pub ram_slots: Slot,
    /// Total resident RAM budget in bytes. When resident payloads exceed it, the
    /// farthest-from-frontier slots ABOVE Zone H spill to disk (Zone C prefetch
    /// overflow), which is the natural back-pressure that sheds far-ahead turbine.
    /// `0` = unlimited (never spill; the whole window stays in RAM).
    pub ram_bytes: u64,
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
pub struct SlotComplete {
    pub slot: Slot,
    pub parent_slot: Slot,
    /// Window version tag: primary set-0 root or sibling divergence-set root.
    /// This is NOT a bank hash or necessarily the terminal protocol block ID.
    /// Consumers revalidate queued hints with `peek_slot_version` after pruning.
    pub merkle_root: Hash,
}

/// Identity of the exact payload returned by [`ShredWindow::peek_slot_version`].
/// Block IDs follow pinned Agave's TowerBFT last-shred chaining, not bank hashes.
/// See `ledger/src/blockstore.rs::Blockstore::get_block_id`: the double-Merkle
/// branch is selected by Alpenglow migration status, which bm does not support.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletedSlotVersion {
    pub slot: Slot,
    /// Window lookup tag: primary set-0 root or sibling divergence-set root.
    pub version_tag: Hash,
    pub parent_slot: Slot,
    /// Chained Merkle root of data shred 0; the claimed parent's block ID.
    pub parent_block_id: Hash,
    /// Merkle root of the terminal LAST data shred.
    pub block_id: Hash,
}

/// One actual DATA_COMPLETE range, with half-open coordinates in its owned slot
/// snapshot. Tick entries count toward `entries`, but not `transactions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedEntryRange {
    pub shreds: Range<u32>,
    pub entries: Range<usize>,
    pub transactions: Range<usize>,
    pub last_in_slot: bool,
}

/// Validated, owned complete-slot input. Ranges and identity are derived together
/// from the same bytes, including a head-sharing sibling's own completion flags.
/// Private fields prevent callers from pairing ranges with another payload.
/// This is not partial-slot input and `generation` is not a protocol block ID.
#[derive(Debug)]
pub struct CompletedSlotEntries {
    identity: CompletedSlotVersion,
    generation: u64,
    entries: Vec<Entry>,
    ranges: Vec<CompletedEntryRange>,
}

impl CompletedSlotEntries {
    pub fn identity(&self) -> CompletedSlotVersion {
        self.identity
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn ranges(&self) -> &[CompletedEntryRange] {
        &self.ranges
    }

    /// Compatibility for consumers which do not process entry batches.
    pub fn into_entries(self) -> Vec<Entry> {
        self.entries
    }

    /// Consume the validated snapshot without cloning its payload or losing the
    /// identity/range provenance needed by owned replay preparation.
    pub fn into_parts(
        self,
    ) -> (
        CompletedSlotVersion,
        u64,
        Vec<Entry>,
        Vec<CompletedEntryRange>,
    ) {
        (self.identity, self.generation, self.entries, self.ranges)
    }
}

#[derive(Debug, Clone)]
pub struct RepairTarget {
    pub slot: Slot,
    pub version: Option<RepairVersion>,
    pub duplicate: Option<DuplicateRepair>,
    pub highest_request_index: Option<u64>,
    pub missing: Vec<u32>,
    /// Same-lock snapshot for ordinary repair eligibility. Unknown-slot probes
    /// and explicit duplicate discovery bypass ordinary FEC timing.
    pub(crate) observation: Option<RepairObservation>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RepairObservation {
    pub generation: u64,
    /// Highest received data index plus one, not the number of received shreds.
    pub received: u64,
    pub last_index: Option<u32>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct RepairVersion {
    pub version_tag: Hash,
    pub generation: u64,
}

/// Local request identity for an UNKNOWN replacement. The expected bank hash
/// comes from verified duplicate confirmation, never a shred/Merkle/block ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct DuplicateRepair {
    pub slot: Slot,
    pub expected_bank_hash: Hash,
    pub root: Slot,
    pub generation: u64,
}

/// Active dispatch budget; excess feed intents remain pending for later ticks.
const MAX_DUPLICATE_REPAIR_SLOTS: usize = 128;

enum RepairAdmission {
    Linked,
    Disconnected(RepairVersion),
}

#[derive(Debug)]
struct RepairFragment {
    version: RepairVersion,
    payload: Vec<u8>,
}

/// Observer-selected repair identities. The publisher maps
/// HSF/duplicate-valid bank identities to WINDOW tags, and supplies only an
/// ancestry-verified duplicate-confirmed chain rooted at `root`. Bank hashes
/// are not shred roots. Invalid candidates must never appear in `versions`.
/// Resolve tags through `repair_version` before publication: generations prevent
/// a stale HSF selection from silently rebinding after a primary promotion.
#[derive(Debug, Clone, Default)]
pub struct RepairSelection {
    pub root: Slot,
    pub confirmed_chain: Vec<Slot>,
    pub versions: BTreeMap<Slot, RepairVersion>,
    pub invalid_versions: BTreeSet<(Slot, RepairVersion)>,
    pub duplicate_repairs: BTreeMap<Slot, Hash>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertResult {
    Ignored,
    Duplicate,
    Inserted,
    Completed(SlotComplete),
}

/// Sibling-version retention observability (cumulative except `bytes`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SiblingStats {
    /// Slots that ever retained a conflicting version.
    pub slots: u64,
    /// Conflicting-version shreds retained.
    pub shreds: u64,
    /// Shreds dropped at the retention caps.
    pub drops: u64,
    /// Sibling versions that assembled completely.
    pub completions: u64,
    /// Siblings promoted into the primary accumulation (P0-7 rescues).
    pub promotions: u64,
    /// Bytes held for retained siblings and quarantined repair data.
    pub bytes: u64,
}

/// Whether recording an incoming shred actually changed window state — drives
/// whether `insert_payload` bothers to attempt FEC recovery + a completion check.
/// `NewSibling` carries the conflicting version's set root so the insert path
/// can attempt the sibling's own per-set recovery.
enum RecordStatus {
    New,
    NewSibling(Hash),
    Duplicate,
    Ignored,
}

#[derive(Debug, Error)]
pub enum WindowError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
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
    #[error("slot {slot} has multiple candidates for version tag {version_tag}")]
    AmbiguousSlotVersion { slot: Slot, version_tag: Hash },
    #[error("slot {slot} version {version_tag} is invalid: {reason}")]
    InvalidSlotVersion {
        slot: Slot,
        version_tag: Hash,
        reason: &'static str,
    },
    #[error("entry decode failed: {0}")]
    EntryDecode(String),
    #[error(
        "refusing shreds dir {}: {reason} (bm recursively deletes the `window/` \
         subdirectory it creates inside this path at startup; point \
         --shreds-dir/SHREDS_DIR at a dedicated, disposable directory)",
        dir.display()
    )]
    ShredsDirRefused { dir: PathBuf, reason: &'static str },
}

type Result<T> = std::result::Result<T, WindowError>;

struct WindowInner {
    root: Slot,
    filter: Option<crate::prefilter::ShredFilterState>,
    repair_selection: Option<RepairSelection>,
    duplicate_repairs: BTreeMap<Slot, DuplicateRepair>,
    segments_dir: PathBuf,
    /// Zone H width `K` (see [`WindowConfig::ram_slots`]).
    ram_slots: Slot,
    /// Resident RAM budget in bytes (see [`WindowConfig::ram_bytes`]); 0 = unlimited.
    ram_bytes: u64,
    active_segment: u64,
    active_size: u64,
    writer: BufWriter<File>,
    segments: BTreeMap<u64, SegmentMeta>,
    slots: BTreeMap<Slot, SlotMeta>,
    /// On-disk (spilled Zone C) byte total.
    total_segment_bytes: u64,
    /// In-RAM resident payload byte total (drives the spill decision + gauge).
    resident_bytes: u64,
    /// Slot numbers whose payloads are currently RAM-resident. Sorted, so the
    /// farthest-from-frontier resident slot (spill victim) is `next_back()` in
    /// O(log N), never an O(N) scan.
    resident_slots: BTreeSet<Slot>,
    /// Incomplete slots strictly above `root` — the repair backlog. Maintained
    /// incrementally so `repair_targets` draws frontier-first in O(K) and the
    /// incomplete gauge is O(1), replacing the old O(N) whole-map scans.
    incomplete_above_root: BTreeSet<Slot>,
    /// Count of COMPLETE slots strictly above `root` — the replay-ready backlog,
    /// as an O(1) counter (was an O(N) filter+count).
    complete_above_root: u64,
    /// Cumulative data shreds reconstructed by FEC recovery (observability).
    recovered_shreds: u64,
    /// Cumulative Zone C → Zone H promotions (disk→RAM prefetch as root advances).
    promotions: u64,
    /// Cumulative primary takes whose storage is still spilled. This includes
    /// slots outside Zone H and does not by itself diagnose a promotion race
    /// or insufficient `ram_slots`.
    prefetch_faults: u64,
    /// Slots that crossed into Zone H (root advanced) but are still spilled —
    /// queued by `prune_below` (feed thread, index-only) and drained by
    /// `promote_pending` (decode thread), so the promotion DISK READS never run
    /// on the feed's critical path. Lossless: hints persist until promoted or
    /// the slot leaves the window; `take_slot`'s disk fallback covers any race.
    pending_promotions: BTreeSet<Slot>,
    /// Sibling-version observability (cumulative): slots that ever retained a
    /// conflicting version, sibling data shreds retained, shreds dropped at
    /// the retention caps, sibling completions, and promotions into the
    /// primary accumulation. Byte gauge: `sibling_bytes` below.
    sibling_slots: u64,
    sibling_shreds: u64,
    sibling_drops: u64,
    sibling_completions: u64,
    sibling_promotions: u64,
    sibling_bytes: u64,
    /// Generation-qualified outbox for coincident sibling completions. One is
    /// returned by insertion; decode drains the rest without dropping signals.
    pending_sibling_completion: VecDeque<(SlotComplete, u64)>,
}

#[derive(Debug, Default)]
struct SegmentMeta {
    bytes: u64,
    live_shreds: usize,
}

/// Where a slot's data-shred payloads currently live. Zone H slots are
/// `Resident` (RAM); far-ahead Zone C slots that overflowed the RAM budget are
/// `Spilled` (disk pointers). A slot flips representation on spill/promote.
#[derive(Debug)]
enum SlotStore {
    Resident(BTreeMap<u32, Vec<u8>>),
    Spilled(BTreeMap<u32, ShredLocation>),
}

impl SlotStore {
    fn is_resident(&self) -> bool {
        matches!(self, SlotStore::Resident(_))
    }

    fn is_spilled(&self) -> bool {
        matches!(self, SlotStore::Spilled(_))
    }

    /// Bytes held in RAM (0 for a spilled slot).
    fn resident_bytes(&self) -> u64 {
        match self {
            SlotStore::Resident(map) => map.values().map(|p| p.len() as u64).sum(),
            SlotStore::Spilled(_) => 0,
        }
    }

    /// Disk locations, index-ordered (empty for a resident slot).
    fn locations(&self) -> Vec<(u32, ShredLocation)> {
        match self {
            SlotStore::Spilled(map) => map.iter().map(|(&i, &l)| (i, l)).collect(),
            SlotStore::Resident(_) => Vec::new(),
        }
    }
}

#[derive(Debug)]
struct SlotMeta {
    generation: u64,
    taken: bool,
    /// Authenticated repair data without a chain to its requested version yet.
    /// Its index is a discovery bound, never the selected version's LAST index.
    repair_fragments: Vec<RepairFragment>,
    /// Exact bytes admitted through Agave's pre-SIMD-0337 recovery bypass.
    /// Root-qualified so shared heads/promotion preserve provenance without
    /// accidentally exempting a different version at the same data index.
    unfiltered_recovered: BTreeSet<(Hash, u32)>,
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
    store: SlotStore,
    /// Erasure (FEC) sets keyed by `fec_set_index`, used only to drive
    /// Reed-Solomon recovery of missing data shreds; resolved sets free their
    /// buffers but the (small) bookkeeping is retained to drop late duplicates.
    batches: BTreeMap<u32, FecBatch>,
    completion_sent: bool,
    /// Merkle root per FEC set, from the first shred seen for each set (data
    /// and coding shreds of one set share the set tree's root). The PRIMARY
    /// version's identity map: a shred whose root differs from its set's
    /// entry belongs to a different block version and routes to `siblings`
    /// instead of polluting the primary accumulation or its recovery sets.
    set_roots: BTreeMap<u32, Hash>,
    chained_roots: BTreeMap<u32, Hash>,
    /// Conflicting block versions retained as sibling candidates (Phase 1 /
    /// P0-10): bounded, RAM-only, never mixed into the primary version's
    /// store, batches, or completion state.
    siblings: Vec<SiblingVersion>,
}

/// One conflicting block version of a slot (Phase 1 / P0-10): shreds whose
/// per-set merkle root diverged from the primary version's. Retained so a
/// duplicate slot is evidence instead of a silent first-wins drop; a
/// sibling that completes while the primary stalls is PROMOTED into the
/// primary accumulation (the P0-7 trimming-strand fix — a short/poisoned
/// primary boundary can no longer strand the slot forever). Coding shreds
/// drive the same per-set Reed-Solomon recovery as the primary path, so a
/// partially-received sibling can complete on its own; recovered data
/// shreds enter the sibling's payload set identically to received ones.
///
/// Phase 2 head-sharing: a version whose FIRST divergent set is a later set
/// (`first_index > 0`) shares its head bytes with the primary (identical
/// shreds route to the primary's store, so the sibling never holds them).
/// It completes over the primary's contiguous head when the chained merkle
/// root of its first own set equals the primary's previous-set root — the
/// same chaining relation agave's blockstore checks between consecutive
/// FEC sets (`check_forward_chained_merkle_root_consistency`).
#[derive(Debug)]
struct SiblingVersion {
    generation: u64,
    taken: bool,
    /// Root of the FEC set where divergence was first observed — the
    /// version tag.
    root: Hash,
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    received: BTreeSet<u32>,
    consumed: u32,
    /// Index of the first shred of the sibling's first OWN set (the set
    /// base where divergence began; `0` for a version divergent at set 0).
    /// All indexes below it are shared with the primary and live in the
    /// primary's store. Lowers if a later-arriving shred reveals an earlier
    /// divergent set.
    first_index: u32,
    /// Contiguous received prefix counted from `first_index` (the tail
    /// analogue of `SlotMeta::consumed`). Completion of the tail is
    /// `tail_consumed == last_index + 1`.
    tail_consumed: u32,
    /// Cached head-identity state against the primary (see [`HeadShare`]).
    head: HeadShare,
    /// The version's OWN per-set merkle roots (every set it holds shreds
    /// for). Later sets of one version chain onto earlier ones (each set's
    /// shreds carry the previous set's root), so an incoming divergent
    /// shred whose chained root matches a set recorded here belongs to THIS
    /// sibling — the per-version routing that keeps a multi-set conflicting
    /// version one sibling instead of per-set fragments.
    set_roots: BTreeMap<u32, Hash>,
    chained_roots: BTreeMap<u32, Hash>,
    completed_data_indexes: BTreeSet<u32>,
    /// Data payloads, arrival order. RAM-only and byte-bounded.
    payloads: Vec<Vec<u8>>,
    bytes: u64,
    /// Per-erasure-set recovery state (data + coding buffered per set until
    /// resolved). Coding payload bytes are counted in `coding_bytes` while
    /// buffered; on resolve the buffer leaves the structure and the gauge
    /// is released with it.
    batches: BTreeMap<u32, FecBatch>,
    coding_bytes: u64,
    completed: bool,
}

/// Head-sharing identity of a sibling against the primary's store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadShare {
    /// `first_index == 0`: the version owns its whole head — no dependency
    /// on the primary's store (the Phase-1 full-sibling case).
    Full,
    /// Divergent at a later set; identity not yet verified. Verifiable once
    /// the sibling holds a payload of its first own set.
    Pending,
    /// Verified: the chained merkle root of the sibling's first own set
    /// equals the primary's previous-set root, so head + tail assemble into
    /// a faithful version once the primary's contiguous prefix covers
    /// `first_index`.
    Verified,
    /// The chained root disagrees with the primary's previous set: this
    /// version's head is NOT the primary's head. It can never assemble over
    /// it and stays retained as evidence only.
    Mismatch,
}

impl SiblingVersion {
    fn new(root: Hash, parent_slot: Option<Slot>, first_index: u32) -> Self {
        Self {
            generation: next_generation(),
            taken: false,
            root,
            parent_slot,
            last_index: None,
            received: BTreeSet::new(),
            consumed: 0,
            first_index,
            tail_consumed: first_index,
            head: if first_index == 0 {
                HeadShare::Full
            } else {
                HeadShare::Pending
            },
            set_roots: BTreeMap::from([(first_index, root)]),
            chained_roots: BTreeMap::new(),
            completed_data_indexes: BTreeSet::new(),
            payloads: Vec::new(),
            bytes: 0,
            batches: BTreeMap::new(),
            coding_bytes: 0,
            completed: false,
        }
    }

    /// The chained merkle root an incoming shred of `prev_fec_set`'s NEXT
    /// set must carry to belong to this version.
    fn chains_onto(&self, prev_fec_set: u32, chained: Hash) -> bool {
        self.set_roots.get(&prev_fec_set) == Some(&chained)
    }

    /// The sibling's own tail is contiguous through `last_index`. This is
    /// version-local completeness; a head-sharing sibling additionally needs
    /// the primary's head (see [`Self::assembles_over`]).
    fn tail_complete(&self) -> bool {
        match self.last_index {
            Some(last_index) => u64::from(self.tail_consumed) == u64::from(last_index) + 1,
            None => false,
        }
    }

    /// Record one received/recovered index into the tail bookkeeping
    /// (dedup is the caller's job).
    fn note_tail_index(&mut self, index: u32) {
        if index == self.tail_consumed {
            self.tail_consumed = self.tail_consumed.saturating_add(1);
            while self.received.contains(&self.tail_consumed) {
                self.tail_consumed = self.tail_consumed.saturating_add(1);
            }
        }
        if index == self.consumed {
            self.consumed = self.consumed.saturating_add(1);
            while self.received.contains(&self.consumed) {
                self.consumed = self.consumed.saturating_add(1);
            }
        }
    }

    /// The divergence floor lowered (an earlier divergent set arrived):
    /// re-derive the tail prefix from the new floor.
    fn lower_first_index(&mut self, first_index: u32) {
        debug_assert!(first_index < self.first_index);
        self.first_index = first_index;
        self.tail_consumed = first_index;
        while self.received.contains(&self.tail_consumed) {
            self.tail_consumed = self.tail_consumed.saturating_add(1);
        }
        // Identity must be re-verified against the new boundary set.
        self.head = if first_index == 0 {
            HeadShare::Full
        } else {
            HeadShare::Pending
        };
    }

    /// Whether this sibling, tail-complete, assembles over the primary's
    /// current state: a full sibling always; a head-sharing one only when
    /// its identity is verified and the primary's contiguous prefix covers
    /// the shared head. `verify_head` runs (and caches) the one-time
    /// chained-root check against the primary's set roots.
    fn assembles_over(
        &mut self,
        primary_consumed: u32,
        primary_set_roots: &BTreeMap<u32, Hash>,
    ) -> bool {
        match self.head {
            HeadShare::Full => true,
            HeadShare::Mismatch => false,
            HeadShare::Pending | HeadShare::Verified => {
                if self.head == HeadShare::Pending {
                    match self.verify_head(primary_set_roots) {
                        HeadVerification::Mismatch => return false,
                        // Cannot determine yet (no first-set payload held,
                        // or the primary has not seen the previous set) —
                        // stay pending; never treat indeterminate as
                        // verified.
                        HeadVerification::Indeterminate => return false,
                        HeadVerification::Verified => {}
                    }
                }
                u64::from(primary_consumed) >= u64::from(self.first_index)
            }
        }
    }

    /// One-shot identity check: the chained merkle root carried by the
    /// sibling's first own set must equal the primary's previous-set merkle
    /// root. Agave chains consecutive FEC sets this way (each set's shreds
    /// carry the previous set's root), so equality proves the shared head
    /// through the boundary; a mismatch proves the versions' heads differ
    /// and the sibling can never assemble over this primary.
    fn verify_head(&mut self, primary_set_roots: &BTreeMap<u32, Hash>) -> HeadVerification {
        debug_assert!(self.head == HeadShare::Pending);
        let Some(prev_base) = self
            .first_index
            .checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)
        else {
            // first_index is a set base (multiple of the set size), so a
            // positive first_index always has a previous set base.
            self.head = HeadShare::Mismatch;
            return HeadVerification::Mismatch;
        };
        let chained = self
            .payloads
            .iter()
            .filter(|p| layout::get_fec_set_index(p).is_some_and(|fec| fec == self.first_index))
            .find_map(|p| {
                Shred::new_from_serialized_shred(p.clone())
                    .ok()
                    .and_then(|shred| shred.chained_merkle_root().ok())
            });
        match (chained, primary_set_roots.get(&prev_base)) {
            (Some(chained), Some(&primary_prev)) if chained == primary_prev => {
                self.head = HeadShare::Verified;
                HeadVerification::Verified
            }
            // No first-set payload held yet (or the primary has not seen the
            // previous set): stay pending and retry on a later check.
            (None, _) | (_, None) => HeadVerification::Indeterminate,
            _ => {
                self.head = HeadShare::Mismatch;
                tracing::warn!(
                    root = %self.root,
                    first_index = self.first_index,
                    "sibling version head does not chain onto the primary's previous FEC set"
                );
                HeadVerification::Mismatch
            }
        }
    }
}

/// Outcome of [`SiblingVersion::verify_head`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadVerification {
    /// Chained root matches the primary's previous set — head shareable.
    Verified,
    /// Chained root disagrees — never shareable over this primary.
    Mismatch,
    /// Not decidable yet; remain pending.
    Indeterminate,
}

/// Sibling retention bounds. Versioned retention is evidence, not a second
/// window: past these caps the oldest sibling (or the incoming shred) is
/// dropped with a counter, never silently.
const MAX_SIBLINGS_PER_SLOT: usize = 4;
const MAX_SIBLING_BYTES_PER_SLOT: u64 = 8 * 1024 * 1024;

/// One erasure (FEC) set — the data + coding shreds sharing a `fec_set_index`.
/// Received payloads are buffered only until the set resolves (every data shred
/// received, or the missing ones reconstructed from the coding shreds), then the
/// buffer is freed. Recovered *data* shreds are written to the slot's store via
/// the normal data path so the rest of the window (completion, `take_slot`)
/// treats them identically to received ones; coding shreds never persist.
/// Recovery needs `DATA_SHREDS_PER_FEC_BLOCK` distinct inputs: admission enforces
/// pinned `ledger/src/shred/filter.rs::ShredFilterContext::should_discard_shred`'s
/// fixed-FEC layout and 32/32 coding configuration before primary/sibling routing.
/// Native recovery reconstructs data within that admitted set, including the
/// historical recovered-data filter bypass. Neither coding arrival nor
/// DATA_COMPLETE learns a new batch width.
#[derive(Debug)]
struct FecBatch {
    generation: u64,
    /// Count of distinct data shreds buffered for this set (received indexes are
    /// deduped by `SlotMeta::received` before they reach here, so a plain counter
    /// matches the old `BTreeSet` length).
    data_count: u32,
    coding_indexes: BTreeSet<u32>,
    /// Received payloads (data + coding) held for `recover`; cleared on resolve.
    buffered: Vec<Vec<u8>>,
    resolved: bool,
}

impl Default for FecBatch {
    fn default() -> Self {
        Self {
            generation: next_generation(),
            data_count: 0,
            coding_indexes: BTreeSet::new(),
            buffered: Vec::new(),
            resolved: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShredLocation {
    segment: u64,
    offset: u64,
    len: u32,
}

/// Refuse obviously mis-set shreds dirs (P0-8 defense in depth): a filesystem
/// root or the user's home directory can only be a typo'd `--shreds-dir`.
/// Canonicalized so symlinks/`..` cannot dress up a protected target; a path
/// that does not exist yet cannot be `/` or `$HOME`.
fn refuse_protected_shreds_dir(base: &Path) -> Result<()> {
    if !base.exists() {
        return Ok(());
    }
    let canon = base.canonicalize()?;
    if canon.parent().is_none() {
        return Err(WindowError::ShredsDirRefused {
            dir: base.to_path_buf(),
            reason: "path is a filesystem root",
        });
    }
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
        && canon == Path::new(&home)
    {
        return Err(WindowError::ShredsDirRefused {
            dir: base.to_path_buf(),
            reason: "path is the home directory",
        });
    }
    Ok(())
}

impl ShredWindow {
    /// Open (create) the transient shred window under `path`.
    ///
    /// P0-8 containment (the supplied path is operator-controlled, so a typo
    /// must never destroy an arbitrary tree): the path itself is refused when
    /// it resolves to a filesystem root or `$HOME`; only the dedicated
    /// `window/` child is ever recursively deleted; and an existing non-empty
    /// `window/` is wiped only when it carries the ownership marker bm wrote
    /// when it created it.
    pub fn open(path: impl AsRef<Path>, config: WindowConfig, root: Slot) -> Result<Self> {
        let base = path.as_ref();
        refuse_protected_shreds_dir(base)?;
        let dir = base.join(WINDOW_SUBDIR);
        if dir.exists() {
            let owned = dir.join(OWNERSHIP_MARKER).exists();
            if !owned && fs::read_dir(&dir)?.next().is_some() {
                return Err(WindowError::ShredsDirRefused {
                    dir: dir.clone(),
                    reason: "existing non-empty directory lacks bm's ownership marker",
                });
            }
            fs::remove_dir_all(&dir)?;
        }
        let segments_dir = dir.join("segments");
        fs::create_dir_all(&segments_dir)?;
        fs::write(dir.join(OWNERSHIP_MARKER), b"")?;

        let active_segment = 0;
        let writer = open_segment_writer(&segments_dir, active_segment)?;
        let mut segments = BTreeMap::new();
        segments.insert(active_segment, SegmentMeta::default());

        Ok(Self {
            inner: Arc::new(Mutex::new(WindowInner {
                root,
                filter: None,
                repair_selection: None,
                duplicate_repairs: BTreeMap::new(),
                segments_dir,
                ram_slots: config.ram_slots,
                ram_bytes: config.ram_bytes,
                active_segment,
                active_size: 0,
                writer,
                segments,
                slots: BTreeMap::new(),
                total_segment_bytes: 0,
                resident_bytes: 0,
                resident_slots: BTreeSet::new(),
                incomplete_above_root: BTreeSet::new(),
                complete_above_root: 0,
                recovered_shreds: 0,
                promotions: 0,
                prefetch_faults: 0,
                pending_promotions: BTreeSet::new(),
                sibling_slots: 0,
                sibling_shreds: 0,
                sibling_drops: 0,
                sibling_completions: 0,
                sibling_promotions: 0,
                sibling_bytes: 0,
                pending_sibling_completion: VecDeque::new(),
            })),
            rs_cache: Arc::new(ReedSolomonCache::default()),
        })
    }

    pub fn root(&self) -> Slot {
        self.inner.lock().unwrap().root
    }

    /// Bind the SAME root-bank admission state used by prefilter. The stage
    /// owner must install this before ingress and publish historical rules.
    pub fn set_filter_state(&self, filter: crate::prefilter::ShredFilterState) {
        self.inner.lock().unwrap().filter = Some(filter);
    }

    pub(crate) fn validate_payload(&self, payload: &[u8]) -> Result<Shred> {
        self.inner.lock().unwrap().validate_payload(payload)
    }

    /// Publish the observer's generation-qualified repair selection.
    pub fn set_repair_selection(&self, selection: RepairSelection) {
        let mut inner = self.inner.lock().unwrap();
        let root = inner.root;
        inner.duplicate_repairs = selection
            .duplicate_repairs
            .iter()
            .filter(|(slot, _)| **slot > root && selection.root == root)
            .take(MAX_DUPLICATE_REPAIR_SLOTS)
            .map(|(&slot, &expected_bank_hash)| {
                let ticket = inner
                    .duplicate_repairs
                    .get(&slot)
                    .copied()
                    .filter(|ticket| {
                        ticket.root == root && ticket.expected_bank_hash == expected_bank_hash
                    })
                    .unwrap_or_else(|| DuplicateRepair {
                        slot,
                        expected_bank_hash,
                        root,
                        generation: next_generation(),
                    });
                (slot, ticket)
            })
            .collect();
        inner.repair_selection = Some(selection);
    }

    pub fn duplicate_repair(&self, slot: Slot) -> Option<DuplicateRepair> {
        let inner = self.inner.lock().unwrap();
        inner
            .duplicate_repairs
            .get(&slot)
            .copied()
            .filter(|ticket| ticket.root == inner.root)
    }

    /// The caller must authenticate the shred first, just as for insert_payload.
    /// Discovery assembles candidates; ONLY replay can check expected_bank_hash.
    pub fn insert_duplicate_repair_payload(
        &self,
        payload: &[u8],
        ticket: DuplicateRepair,
    ) -> Result<InsertResult> {
        self.insert_payload_inner(payload, Some(None), Some(ticket))
    }

    pub fn repair_version(&self, slot: Slot, version_tag: Hash) -> Option<RepairVersion> {
        self.inner.lock().unwrap().repair_version(slot, version_tag)
    }

    pub(crate) fn repair_response_matches(
        &self,
        payload: &[u8],
        version: Option<RepairVersion>,
    ) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.repair_response_matches(payload, version)
    }

    pub(crate) fn duplicate_response_matches(
        &self,
        payload: &[u8],
        ticket: DuplicateRepair,
    ) -> bool {
        self.inner
            .lock()
            .unwrap()
            .duplicate_admission(payload, ticket)
    }

    /// Supported public test-harness adapter for a bare, already authenticated
    /// data shred. Kept public for cross-crate replay tests: a dependency is not
    /// compiled with `cfg(test)` when its consumer's tests run.
    ///
    /// Rechecks wire admission, root and current selection, qualifying a known
    /// primary when no selection is installed. It carries no original request
    /// generation and performs no nonce, peer or signature authentication.
    /// Production repair uses decode's local `RepairPayload` envelope and
    /// `insert_repair_response` to preserve the verified request's generation.
    pub fn insert_repair_payload(&self, payload: &[u8]) -> Result<InsertResult> {
        self.insert_repair_response(payload, None)
    }

    pub(crate) fn insert_repair_response(
        &self,
        payload: &[u8],
        version: Option<RepairVersion>,
    ) -> Result<InsertResult> {
        self.insert_payload_inner(payload, Some(version), None)
    }

    /// On-disk size of the spilled (Zone C prefetch-overflow) shred window.
    pub fn disk_bytes(&self) -> u64 {
        self.inner.lock().unwrap().total_segment_bytes
    }

    /// In-RAM resident payload byte total (Zone H + un-spilled Zone C headroom).
    pub fn resident_bytes(&self) -> u64 {
        self.inner.lock().unwrap().resident_bytes
    }

    /// Number of RAM-resident slots (Zone H working set + un-spilled headroom).
    pub fn resident_slots(&self) -> u64 {
        self.inner.lock().unwrap().resident_slots.len() as u64
    }

    /// Cumulative data shreds reconstructed by FEC recovery.
    pub fn recovered_total(&self) -> u64 {
        self.inner.lock().unwrap().recovered_shreds
    }

    /// Cumulative Zone C → Zone H promotions (disk→RAM prefetch).
    pub fn promotions_total(&self) -> u64 {
        self.inner.lock().unwrap().promotions
    }

    /// Cumulative primary takes served from spilled storage, inside or outside
    /// Zone H. A nonzero value alone does not establish a missed promotion.
    pub fn prefetch_faults_total(&self) -> u64 {
        self.inner.lock().unwrap().prefetch_faults
    }

    /// Incomplete slots above the replay root — the repair backlog. O(1).
    pub fn incomplete_slots(&self) -> u64 {
        self.inner.lock().unwrap().incomplete_above_root.len() as u64
    }

    /// The parent slot of a COMPLETE, untaken slot still held by the window —
    /// the recovery source for a feed-side completion-map hole (blocker 4:
    /// a slot evicted from the feed's map loses its fork-choice edge even
    /// though the window still holds it complete). `None` when the slot is
    /// absent, incomplete, or carries no parent yet.
    pub fn completed_slot_parent(&self, slot: Slot) -> Option<Slot> {
        let inner = self.inner.lock().unwrap();
        let meta = inner.slots.get(&slot)?;
        if !meta.is_complete() || meta.taken {
            return None;
        }
        meta.parent_slot
    }

    /// Sibling-version observability (Phase 1 / P0-10): cumulative counters
    /// and the live byte gauge for conflicting block versions retained by
    /// the window.
    pub fn sibling_stats(&self) -> SiblingStats {
        let inner = self.inner.lock().unwrap();
        SiblingStats {
            slots: inner.sibling_slots,
            shreds: inner.sibling_shreds,
            drops: inner.sibling_drops,
            completions: inner.sibling_completions,
            promotions: inner.sibling_promotions,
            bytes: inner.sibling_bytes,
        }
    }

    /// Complete slots above the replay root — the replay-ready backlog. During
    /// the bootstrap spool (root pinned at the snapshot slot, replay not yet
    /// running) this is how much of the `[S, tip]` gap repair has already made
    /// replayable; it should climb toward the live span as backfill closes the
    /// gap, which is the bootstrap go/no-go signal. O(1).
    pub fn complete_slots_above_root(&self) -> u64 {
        self.inner.lock().unwrap().complete_above_root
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
        self.insert_payload_inner(payload, None, None)
    }

    fn insert_payload_inner(
        &self,
        payload: &[u8],
        repair: Option<Option<RepairVersion>>,
        duplicate: Option<DuplicateRepair>,
    ) -> Result<InsertResult> {
        // Record under the lock; if the shred makes its erasure set recoverable,
        // take the buffered set out (the set is marked resolved first, so a
        // racing inserter can't take it twice), run the Reed-Solomon decode
        // OUTSIDE the mutex, then re-lock to store the reconstructed shreds and
        // decide completion. The common no-recovery path is one lock section,
        // exactly as before. Sibling (conflicting-version) sets follow the same
        // discipline against their OWN version's batch — never the primary's.
        let (ticket, buffered) = {
            let mut inner = self.inner.lock().unwrap();
            if let Some(ticket) = duplicate {
                if !inner.duplicate_admission(payload, ticket) {
                    return Ok(InsertResult::Ignored);
                }
            } else if let Some(version) = repair {
                match inner.repair_admission(payload, version) {
                    None => return Ok(InsertResult::Ignored),
                    Some(RepairAdmission::Linked) => {}
                    Some(RepairAdmission::Disconnected(version)) => {
                        let slot = layout::get_slot(payload).unwrap();
                        let meta = inner
                            .slots
                            .get_mut(&slot)
                            .expect("qualified repair has a slot");
                        if meta
                            .repair_fragments
                            .iter()
                            .any(|f| f.version == version && f.payload == payload)
                        {
                            return Ok(InsertResult::Duplicate);
                        }
                        let freed = if meta.repair_fragments.len()
                            >= MAX_SIBLINGS_PER_SLOT * DATA_SHREDS_PER_FEC_BLOCK
                        {
                            meta.repair_fragments.remove(0).payload.len() as u64
                        } else {
                            0
                        };
                        meta.repair_fragments.push(RepairFragment {
                            version,
                            payload: payload.to_vec(),
                        });
                        inner.sibling_bytes =
                            inner.sibling_bytes.saturating_sub(freed) + payload.len() as u64;
                        inner.sibling_drops += u64::from(freed > 0);
                        return Ok(InsertResult::Inserted);
                    }
                }
            }
            let (slot, fec_set_index, status) = inner.record_payload(payload)?;
            inner.attach_repair_fragments(slot)?;
            let sibling = match status {
                RecordStatus::Duplicate => return Ok(InsertResult::Duplicate),
                RecordStatus::Ignored => return Ok(InsertResult::Ignored),
                RecordStatus::NewSibling(root) => Some(root),
                RecordStatus::New => None,
            };
            let ticket = inner.recovery_ticket(slot, sibling, fec_set_index);
            let buffered = match sibling {
                Some(root) => inner.take_sibling_recoverable(slot, root, fec_set_index),
                None => inner.take_recoverable(slot, fec_set_index),
            };
            let Some((ticket, mut buffered)) = ticket.zip(buffered) else {
                return inner.finish_insert(slot);
            };
            // Pinned recovery filters its inputs even before SIMD-0337.
            buffered.retain(|payload| inner.validate_payload(payload).is_ok());
            (ticket, buffered)
        };
        let recovered =
            recover_data_payloads(buffered, &self.rs_cache, ticket.slot, ticket.fec_set_index);
        let mut inner = self.inner.lock().unwrap();
        if duplicate.is_some_and(|ticket| !inner.duplicate_is_current(ticket)) {
            return Ok(InsertResult::Ignored);
        }
        if !inner.recovery_is_current(ticket) {
            return Ok(InsertResult::Ignored);
        }
        inner.record_recovered(ticket, recovered)?;
        inner.attach_repair_fragments(ticket.slot)?;
        inner.finish_insert(ticket.slot)
    }

    /// Extra completions from one insertion (e.g. several shared-head versions).
    /// Decode drains this losslessly; obsolete generations are never published.
    pub fn drain_completions(&self) -> Vec<SlotComplete> {
        let mut inner = self.inner.lock().unwrap();
        std::iter::from_fn(|| inner.pop_completion()).collect()
    }

    pub fn take_slot(&self, slot: Slot) -> Result<Option<(Slot, Vec<Entry>)>> {
        let tag = {
            let inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if meta.taken {
                return Ok(None);
            }
            if !meta.is_complete() {
                return Err(WindowError::IncompleteSlot { slot });
            }
            *meta
                .set_roots
                .get(&0)
                .ok_or(WindowError::InvalidShred("missing primary identity"))?
        };
        self.take_slot_version(slot, tag)
    }

    /// Decode a COMPLETE slot's entries WITHOUT consuming it — the slot stays in
    /// the window for the real `take_slot` at replay. Used to harvest vote
    /// transactions from blocks buffered AHEAD of the replay frontier (fork-choice
    /// confirmation), at the cost of a second deshred of those slots. The harvest
    /// window sits within Zone H, so this is normally a RAM read. Returns `None`
    /// when the slot is absent or not yet complete.
    pub fn peek_entries(&self, slot: Slot) -> Result<Option<Vec<Entry>>> {
        let tag = {
            let inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if !meta.is_complete() || meta.taken {
                return Ok(None);
            }
            *meta
                .set_roots
                .get(&0)
                .ok_or(WindowError::InvalidShred("missing primary identity"))?
        };
        Ok(self
            .peek_slot_version(slot, tag)?
            .map(|(_, entries)| entries))
    }

    /// Every COMPLETE version of a slot currently held by the window: the
    /// primary's set-0 root (when complete) plus each completed sibling's
    /// version tag. Empty when the slot is absent. Observer-bank replay
    /// (Phase 2) uses this to enumerate replayable versions of a duplicate
    /// slot before taking each by identity.
    pub fn completed_versions(&self, slot: Slot) -> Vec<Hash> {
        let inner = self.inner.lock().unwrap();
        let Some(meta) = inner.slots.get(&slot) else {
            return Vec::new();
        };
        let mut versions = Vec::new();
        if meta.is_complete()
            && !meta.taken
            && let Some(&root) = meta.set_roots.get(&0)
        {
            versions.push(root);
        }
        versions.extend(
            meta.siblings
                .iter()
                .filter(|s| s.completed && !s.taken)
                .map(|s| s.root),
        );
        versions
    }

    /// Snapshot and validate a completed primary or sibling WITHOUT consuming it.
    /// Returns `None` for an absent slot/tag, `IncompleteSlot` for an unfinished
    /// candidate, and refuses ambiguous tags or inconsistent assembled payloads.
    /// Unlike `completed_versions`, this checks the entire actual FEC chain.
    /// The parent block ID is a claim from the shreds; the caller must match it
    /// to an exact executable parent. Payloads survive take until real-root prune.
    pub fn peek_slot_version(
        &self,
        slot: Slot,
        version_tag: Hash,
    ) -> Result<Option<(CompletedSlotVersion, Vec<Entry>)>> {
        Ok(self
            .peek_slot_entry_batches(slot, version_tag)?
            .map(|decoded| (decoded.identity(), decoded.into_entries())))
    }

    /// Preserve the completed entry ranges of an exact, complete slot version.
    /// The generation is captured under the same lock as the payload snapshot;
    /// an owned snapshot never rebinds to later window contents. Queued consumers
    /// can compare it with `repair_version` before using a window selection hint.
    pub fn peek_slot_entry_batches(
        &self,
        slot: Slot,
        version_tag: Hash,
    ) -> Result<Option<CompletedSlotEntries>> {
        let invalid = |reason| WindowError::InvalidSlotVersion {
            slot,
            version_tag,
            reason,
        };
        let (
            payloads,
            expected_parent,
            expected_last,
            first_index,
            primary,
            unfiltered_recovered,
            generation,
        ) = {
            let mut inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            let primary = meta.set_roots.get(&0) == Some(&version_tag);
            let mut matches = meta.siblings.iter().filter(|s| s.root == version_tag);
            let sibling = matches.next();
            let unfiltered_recovered = meta.unfiltered_recovered.clone();
            if (primary && sibling.is_some()) || matches.next().is_some() {
                return Err(WindowError::AmbiguousSlotVersion { slot, version_tag });
            }
            let generation = if primary {
                meta.generation
            } else if let Some(sibling) = sibling {
                sibling.generation
            } else {
                return Ok(None);
            };
            let (expected_parent, expected_last, first_index, mut payloads) = if primary {
                if meta.taken {
                    return Ok(None);
                }
                if !meta.is_complete() {
                    return Err(WindowError::IncompleteSlot { slot });
                }
                (meta.parent_slot, meta.last_index, 0, Vec::new())
            } else if let Some(sibling) = sibling {
                if sibling.taken {
                    return Ok(None);
                }
                if !sibling.completed {
                    return Err(WindowError::IncompleteSlot { slot });
                }
                (
                    sibling.parent_slot,
                    sibling.last_index,
                    sibling.first_index,
                    sibling.payloads.clone(),
                )
            } else {
                return Ok(None);
            };
            // Keep disk locations protected until the snapshot owns every byte;
            // a concurrent take/prune may reclaim entire segment files.
            match &meta.store {
                SlotStore::Resident(map) => payloads.extend(
                    map.iter()
                        .filter(|(index, _)| primary || **index < first_index)
                        .map(|(_, payload)| payload.clone()),
                ),
                SlotStore::Spilled(map) => {
                    let locations: Vec<_> = map
                        .iter()
                        .filter(|(index, _)| primary || **index < first_index)
                        .map(|(&index, &location)| (index, location))
                        .collect();
                    if !locations.is_empty() {
                        inner.writer.flush()?;
                        payloads.extend(read_payloads(&inner.segments_dir, &locations)?);
                    }
                }
            }
            (
                payloads,
                expected_parent,
                expected_last,
                first_index,
                primary,
                unfiltered_recovered,
                generation,
            )
        };

        // Agave's typed constructor sanitizes headers, parent, data and proof
        // layout. Validation and deshred operate only on the owned snapshot.
        let mut shreds = payloads
            .into_iter()
            .map(|payload| {
                if layout::get_merkle_root(&payload)
                    .zip(layout::get_index(&payload))
                    .is_some_and(|identity| unfiltered_recovered.contains(&identity))
                {
                    Shred::new_from_serialized_shred(payload)
                        .map_err(|e| WindowError::Shred(e.to_string()))
                } else {
                    self.validate_payload(&payload)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        shreds.sort_unstable_by_key(Shred::index);
        let first = shreds.first().ok_or_else(|| invalid("empty payload"))?;
        let parent_slot = first
            .parent()
            .map_err(|error| WindowError::Shred(error.to_string()))?;
        if expected_parent != Some(parent_slot) {
            return Err(invalid("parent metadata does not match payload"));
        }
        let parent_block_id = first
            .chained_merkle_root()
            .map_err(|error| WindowError::Shred(error.to_string()))?;
        let last = shreds.last().ok_or_else(|| invalid("empty payload"))?;
        if expected_last != Some(last.index()) {
            return Err(invalid("last-index metadata does not match payload"));
        }
        let mut previous_set = None;
        let mut tag_seen = false;
        let expected_version = shreds
            .iter()
            .find(|s| !unfiltered_recovered.contains(&(s.merkle_root().unwrap(), s.index())))
            .map(Shred::version);
        for (position, shred) in shreds.iter().enumerate() {
            let unfiltered = unfiltered_recovered.contains(&(
                shred
                    .merkle_root()
                    .map_err(|e| WindowError::Shred(e.to_string()))?,
                shred.index(),
            ));
            if !shred.is_data() || shred.slot() != slot || shred.index() as usize != position {
                return Err(invalid(
                    "data shreds must cover this slot contiguously from index 0",
                ));
            }
            if !unfiltered && expected_version.is_some_and(|version| shred.version() != version) {
                return Err(invalid("inconsistent shred version"));
            }
            let parent = shred
                .parent()
                .map_err(|error| WindowError::Shred(error.to_string()))?;
            if parent != parent_slot {
                return Err(WindowError::ConflictingParentSlots {
                    slot,
                    first: parent_slot,
                    second: parent,
                });
            }
            if shred.last_in_slot() != (position + 1 == shreds.len()) {
                return Err(invalid(
                    "expected a single LAST flag on the terminal data shred",
                ));
            }
            // Agave 3e51643 shred/filter.rs:378-390,454-471 applies these
            // unconditionally; typed Shred::sanitize does not enforce them.
            let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
            if !unfiltered && shred.last_in_slot() && !(shred.index() + 1).is_multiple_of(width) {
                return Err(invalid("LAST data index is not fixed-FEC aligned"));
            }
            let fec = shred.fec_set_index();
            if !unfiltered
                && !fec.checked_add(width).is_some_and(|end| {
                    shred.index() >= fec && shred.index() < end && fec.is_multiple_of(width)
                })
            {
                return Err(invalid("data shred violates pinned fixed-FEC layout"));
            }
            let root = shred
                .merkle_root()
                .map_err(|error| WindowError::Shred(error.to_string()))?;
            let chained = shred
                .chained_merkle_root()
                .map_err(|error| WindowError::Shred(error.to_string()))?;
            match previous_set {
                Some((base, previous_root, previous_chained)) if base == fec => {
                    if root != previous_root || chained != previous_chained {
                        return Err(invalid("inconsistent Merkle identity within a FEC set"));
                    }
                }
                previous => {
                    // Check actual boundaries and chaining as well as fixed-FEC
                    // bounds, without trusting cached primary/sibling root maps.
                    if fec != shred.index() {
                        return Err(invalid("FEC set does not start at its first data index"));
                    }
                    if let Some((base, previous_root, _)) = previous
                        && (fec <= base || chained != previous_root)
                    {
                        return Err(invalid("consecutive FEC sets do not chain"));
                    }
                }
            }
            if shred.index() == first_index && fec != first_index {
                return Err(invalid("shared head ends inside a FEC set"));
            }
            if root == version_tag && ((primary && fec == 0) || (!primary && fec >= first_index)) {
                tag_seen = true;
            }
            previous_set = Some((fec, root, chained));
        }
        if !tag_seen {
            return Err(invalid("version tag does not match selected payload"));
        }
        let block_id = last
            .merkle_root()
            .map_err(|error| WindowError::Shred(error.to_string()))?;
        let mut entries = Vec::new();
        let mut ranges = Vec::new();
        let mut transaction_offset = 0;
        // Data-completion boundaries belong to these bytes. In particular,
        // primary-tail boundaries must not split a head-sharing sibling's tail.
        for range in shreds.split_inclusive(Shred::data_complete) {
            let bytes = Shredder::deshred(range.iter().map(Shred::payload))
                .map_err(|error| WindowError::Shred(error.to_string()))?;
            let batch = <WincodeVec<Entry, MaxDataShredsLen>>::deserialize(&bytes)
                .map_err(|error| WindowError::EntryDecode(error.to_string()))?;
            let entry_start = entries.len();
            let transaction_start = transaction_offset;
            transaction_offset += batch
                .iter()
                .map(|entry| entry.transactions.len())
                .sum::<usize>();
            entries.extend(batch);
            let last = range.last().expect("nonempty completed shred range");
            ranges.push(CompletedEntryRange {
                shreds: range[0].index()..last.index() + 1,
                entries: entry_start..entries.len(),
                transactions: transaction_start..transaction_offset,
                last_in_slot: last.last_in_slot(),
            });
        }
        Ok(Some(CompletedSlotEntries {
            identity: CompletedSlotVersion {
                slot,
                version_tag,
                parent_slot,
                parent_block_id,
                block_id,
            },
            generation,
            entries,
            ranges,
        }))
    }

    /// Take ONE version of a slot by its version identity (`SlotComplete`
    /// merkle root / sibling tag) and decode its entries — the per-version
    /// analogue of [`Self::take_slot`] for multi-version (Phase 2) replay.
    ///
    /// Taking the PRIMARY marks it consumed but retains its shared payloads
    /// until the real root prunes the slot. Sibling take order is unrestricted.
    ///
    /// Taking a SIBLING version marks only that sibling consumed: a full sibling
    /// decodes from its own payloads; a head-sharing sibling assembles the
    /// primary's shared head bytes plus its own tail, and the primary stays
    /// intact for its own (later) take. Returns `Ok(None)` when the slot or
    /// version is absent; `IncompleteSlot` when the version exists but has
    /// not completed.
    pub fn take_slot_version(&self, slot: Slot, root: Hash) -> Result<Option<(Slot, Vec<Entry>)>> {
        let generation = {
            let inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if meta.set_roots.get(&0) == Some(&root) {
                if meta.taken {
                    return Ok(None);
                }
                meta.generation
            } else {
                let Some(sibling) = meta.siblings.iter().find(|s| s.root == root) else {
                    return Ok(None);
                };
                if sibling.taken {
                    return Ok(None);
                }
                sibling.generation
            }
        };
        let Some((identity, entries)) = self.peek_slot_version(slot, root)? else {
            return Ok(None);
        };
        let mut inner = self.inner.lock().unwrap();
        let Some(meta) = inner.slots.get_mut(&slot) else {
            return Ok(None);
        };
        if meta.generation == generation && meta.set_roots.get(&0) == Some(&root) {
            if meta.taken {
                return Ok(None);
            }
            meta.taken = true;
            let spilled = meta.store.is_spilled();
            inner.complete_above_root = inner.complete_above_root.saturating_sub(1);
            if spilled {
                inner.prefetch_faults = inner.prefetch_faults.saturating_add(1);
            }
            inner.pending_promotions.remove(&slot);
        } else if let Some(position) = meta
            .siblings
            .iter()
            .position(|s| s.generation == generation && s.root == root)
        {
            let sibling = &mut meta.siblings[position];
            if sibling.taken {
                return Ok(None);
            }
            sibling.taken = true;
        } else {
            return Ok(None); // prune, promotion or replacement during validation
        };
        Ok(Some((identity.parent_slot, entries)))
    }

    pub fn prune_below(&self, root: Slot) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let old_root = inner.root;
        let root = root.max(old_root);
        inner.root = root;
        let to_remove: Vec<_> = inner.slots.range(..=root).map(|(&slot, _)| slot).collect();
        for slot in to_remove {
            if let Some(meta) = inner.slots.remove(&slot) {
                inner.note_removed(slot, &meta);
                let locations = meta.store.locations();
                if !locations.is_empty() {
                    inner.remove_slot_locations(&locations)?;
                }
            }
        }
        // Root advanced: any slot that just crossed `root + K` from Zone C into
        // Zone H must be promoted disk→RAM. QUEUE the candidates only — the
        // disk reads run on the decode thread via `promote_pending`, never here
        // on the feed's critical path (pre-audit they ran synchronously inside
        // this lock, serializing the feed during exactly the spill/burst-recovery
        // regime). See docs/design/frontier-anchored-shred-ring.md.
        inner.queue_new_zone_h(old_root);
        Ok(())
    }

    /// Promote up to `max_slots` queued Zone-H crossings disk→RAM. Runs on the
    /// decode thread (NOT the feed): candidates + locations are snapshotted
    /// under a short lock, the payload read happens UNLOCKED, and the install
    /// re-checks the location set (a shred appended during the read requeues
    /// the slot rather than losing the new payload's pointer). A slot the feed
    /// reaches before its promotion lands is served by `take_slot`'s disk
    /// fallback (`prefetch_faults` counts those — the design's restoring force).
    pub fn promote_pending(&self, max_slots: usize) -> Result<()> {
        for _ in 0..max_slots {
            let (slot, locations, segments_dir) = {
                let mut inner = self.inner.lock().unwrap();
                let Some(slot) = inner.pending_promotions.pop_first() else {
                    return Ok(());
                };
                match inner.slots.get(&slot) {
                    Some(meta) if meta.store.is_spilled() => {
                        let locations = meta.store.locations();
                        if locations.is_empty() {
                            // Spilled bookkeeping with no persisted payloads
                            // (e.g. a coding-only slot) — flip inline, no disk.
                            if let Some(meta) = inner.slots.get_mut(&slot) {
                                meta.store = SlotStore::Resident(BTreeMap::new());
                            }
                            inner.resident_slots.insert(slot);
                            continue;
                        }
                        // Payloads must be durable before the unlocked read.
                        inner.writer.flush()?;
                        (slot, locations, inner.segments_dir.clone())
                    }
                    // Taken, pruned, or already resident — hint expired.
                    _ => continue,
                }
            };

            let payloads = read_payloads(&segments_dir, &locations);

            let mut inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                continue; // taken/pruned during the read
            };
            if !meta.store.is_spilled() {
                continue;
            }
            if meta.store.locations() != locations {
                // A shred landed on disk during the unlocked read; installing
                // the stale set would drop its pointer. Requeue and retry —
                // a slot's shred set is finite, so this converges.
                inner.pending_promotions.insert(slot);
                continue;
            }
            let mut map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
            let mut bytes = 0u64;
            for payload in payloads? {
                let Some(index) = layout::get_index(&payload) else {
                    continue;
                };
                bytes += payload.len() as u64;
                map.insert(index, payload);
            }
            inner.remove_slot_locations(&locations)?;
            if let Some(meta) = inner.slots.get_mut(&slot) {
                meta.store = SlotStore::Resident(map);
            }
            inner.resident_bytes = inner.resident_bytes.saturating_add(bytes);
            inner.resident_slots.insert(slot);
            inner.promotions = inner.promotions.saturating_add(1);
        }
        Ok(())
    }

    /// Zone-H crossings still awaiting promotion (spill-regime gauge).
    pub fn pending_promotions(&self) -> usize {
        self.inner.lock().unwrap().pending_promotions.len()
    }

    /// `confirmed_chain` is the fork-choice duplicate-confirmed popularity
    /// chain from root upward (`[root, c1, c2, …]`, consecutive entries
    /// parent/child; live `stake_voted_subtree >= DUPLICATE_THRESHOLD`
    /// evidence, not the 52% commit latch). It is the ONLY thing that
    /// justifies treating a slot as skipped: the interior of every confirmed
    /// edge is provably absent on the canonical fork, so those slots are
    /// excluded from repair, and forward probing starts above the confirmed
    /// tip instead of root+1 — this is what stops repair endlessly chasing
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
        confirmed_chain: &[Slot],
    ) -> Vec<RepairTarget> {
        let inner = self.inner.lock().unwrap();
        if max_slots == 0 {
            return Vec::new();
        }
        let selection = inner.repair_selection.as_ref();
        if selection.is_some_and(|s| s.root != inner.root) {
            metrics::counter!(crate::metrics::REPAIR_SELECTION_STALE_TICKS).increment(1);
            return Vec::new();
        }
        let confirmed_chain = selection.map_or(confirmed_chain, |s| s.confirmed_chain.as_slice());
        // Bad caller hints cannot authorize numeric gap exclusion.
        let confirmed_chain = if confirmed_chain.first() == Some(&inner.root)
            && confirmed_chain.windows(2).all(|p| p[0] < p[1])
        {
            confirmed_chain
        } else {
            &[]
        };

        // Provably-skipped interior of the confirmed chain + the confirmed tip
        // (the floor for forward probing). Below the tip the canonical chain is
        // settled, so nothing there needs probing and the gaps must not be chased.
        let confirmed_tip = confirmed_chain
            .last()
            .copied()
            .unwrap_or(inner.root)
            .max(inner.root);
        let skipped = |slot: Slot| {
            let next = confirmed_chain.partition_point(|s| *s <= slot);
            next > 0 && next < confirmed_chain.len() && confirmed_chain[next - 1] < slot
        };

        // Known-incomplete slots, frontier-first. Bounded to `max_slots` lowest so
        // this stays O(max_slots), not O(backlog).
        let mut wanted: BTreeSet<Slot> = BTreeSet::new();
        wanted.extend(inner.duplicate_repairs.keys().copied());
        if let Some(selection) = selection {
            wanted.extend(
                selection
                    .versions
                    .keys()
                    .copied()
                    .filter(|slot| *slot > inner.root),
            );
        }
        for &slot in inner
            .incomplete_above_root
            .range(inner.root.saturating_add(1)..)
        {
            if skipped(slot) {
                continue;
            }
            wanted.insert(slot);
            if wanted.len() >= max_slots {
                break;
            }
        }

        // Frontier probe: proactively target the next `frontier_probe` *unknown*
        // slots just above the confirmed tip so an empty/near-frontier window keeps
        // discovering forward. These are the lowest-numbered targets, so merging
        // them into `wanted` and taking `max_slots` ascending keeps them ahead of
        // any far-ahead known-incomplete slot — frontier-first by construction.
        let mut slot = confirmed_tip.saturating_add(1);
        let mut probed = 0usize;
        let mut scanned = 0usize;
        let max_scan = frontier_probe.saturating_mul(4);
        while probed < frontier_probe && scanned < max_scan {
            if !inner.slots.contains_key(&slot) {
                wanted.insert(slot);
                probed += 1;
            }
            slot = slot.saturating_add(1);
            scanned += 1;
        }

        inner
            .duplicate_repairs
            .keys()
            .copied()
            .chain(
                wanted
                    .into_iter()
                    .filter(|slot| !inner.duplicate_repairs.contains_key(slot)),
            )
            .filter_map(|slot| {
                if let Some(&duplicate) = inner.duplicate_repairs.get(&slot) {
                    if !inner.duplicate_is_current(duplicate) {
                        return None;
                    }
                    let mut missing = Vec::new();
                    if let Some(meta) = inner.slots.get(&slot) {
                        if !meta.is_complete() {
                            let end = meta.last_index.or_else(|| {
                                meta.set_roots
                                    .last_key_value()
                                    .map(|(fec, _)| fec + DATA_SHREDS_PER_FEC_BLOCK as u32 - 1)
                            });
                            if let Some(end) = end {
                                missing.extend(
                                    (0..=end)
                                        .filter(|i| !meta.received.contains(i))
                                        .take(max_missing_per_slot),
                                );
                            }
                        }
                        for sibling in &meta.siblings {
                            let version = RepairVersion {
                                version_tag: sibling.root,
                                generation: sibling.generation,
                            };
                            if sibling.completed
                                || selection
                                    .is_some_and(|s| s.invalid_versions.contains(&(slot, version)))
                            {
                                continue;
                            }
                            let end = sibling.last_index.or_else(|| {
                                sibling
                                    .set_roots
                                    .last_key_value()
                                    .map(|(fec, _)| fec + DATA_SHREDS_PER_FEC_BLOCK as u32 - 1)
                            });
                            if let Some(end) = end {
                                // Fill owned sets first; then walk backwards one
                                // exact FEC edge to find a verified shared head.
                                missing.extend(
                                    (sibling.first_index..=end)
                                        .filter(|i| !sibling.received.contains(i))
                                        .take(max_missing_per_slot),
                                );
                                let shared_head = meta.consumed >= sibling.first_index
                                    && sibling
                                        .first_index
                                        .checked_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)
                                        .and_then(|prev| meta.set_roots.get(&prev))
                                        .is_some_and(|root| {
                                            sibling.chained_roots.get(&sibling.first_index)
                                                == Some(root)
                                        });
                                if !shared_head && sibling.first_index > 0 {
                                    missing.extend(
                                        sibling
                                            .first_index
                                            .saturating_sub(DATA_SHREDS_PER_FEC_BLOCK as u32)
                                            ..sibling.first_index,
                                    );
                                }
                            }
                        }
                    }
                    let mut seen = BTreeSet::new();
                    missing.retain(|index| seen.insert(*index));
                    missing.truncate(max_missing_per_slot);
                    return Some(RepairTarget {
                        slot,
                        version: None,
                        duplicate: Some(duplicate),
                        highest_request_index: Some(0),
                        missing,
                        observation: None,
                    });
                }
                if let Some(meta) = inner.slots.get(&slot) {
                    let selected = selection.and_then(|s| s.versions.get(&slot)).copied();
                    if selected
                        .is_some_and(|v| inner.repair_version(slot, v.version_tag) != Some(v))
                    {
                        return None;
                    }
                    let tag = selected
                        .map(|v| v.version_tag)
                        .or_else(|| meta.set_roots.get(&0).copied());
                    if tag.is_some_and(|tag| {
                        inner.repair_version(slot, tag).is_some_and(|v| {
                            selection.is_some_and(|s| s.invalid_versions.contains(&(slot, v)))
                        })
                    }) {
                        return None;
                    }
                    if let Some(tag) = tag
                        && meta.set_roots.get(&0) != Some(&tag)
                    {
                        let sibling = meta.siblings.iter().find(|s| s.root == tag)?;
                        if sibling.completed {
                            return None;
                        }
                        let version = RepairVersion {
                            version_tag: tag,
                            generation: sibling.generation,
                        };
                        let discovered = meta
                            .repair_fragments
                            .iter()
                            .filter(|f| f.version == version)
                            .filter_map(|f| layout::get_index(&f.payload))
                            .max();
                        let missing = (0..=sibling.last_index.unwrap_or_else(|| {
                            sibling
                                .received
                                .last()
                                .copied()
                                .into_iter()
                                .chain(discovered)
                                .max()
                                .unwrap_or(0)
                        }))
                            .filter(|i| {
                                !sibling.received.contains(i)
                                    && !(sibling.head == HeadShare::Verified
                                        && *i < sibling.first_index
                                        && meta.received.contains(i))
                            })
                            .take(max_missing_per_slot)
                            .collect();
                        return Some(RepairTarget {
                            slot,
                            duplicate: None,
                            observation: Some(RepairObservation {
                                generation: sibling.generation,
                                received: sibling
                                    .received
                                    .last()
                                    .copied()
                                    .into_iter()
                                    .chain(discovered)
                                    .max()
                                    .map_or(0, |index| u64::from(index) + 1),
                                last_index: sibling.last_index,
                            }),
                            version: Some(RepairVersion {
                                version_tag: tag,
                                generation: sibling.generation,
                            }),
                            highest_request_index: sibling
                                .last_index
                                .is_none()
                                .then(|| sibling.received.last().map_or(0, |i| *i as u64 + 1)),
                            missing,
                        });
                    }
                    if meta.is_complete() {
                        return None;
                    }
                    let highest_request_index =
                        meta.last_index.is_none().then_some(meta.received_height);
                    let version = tag.map(|version_tag| RepairVersion {
                        version_tag,
                        generation: meta.generation,
                    });
                    let discovered = meta
                        .repair_fragments
                        .iter()
                        .filter(|f| Some(f.version) == version)
                        .filter_map(|f| layout::get_index(&f.payload))
                        .max();
                    let missing = meta
                        .last_index
                        .or_else(|| {
                            meta.received
                                .last()
                                .copied()
                                .into_iter()
                                .chain(discovered)
                                .max()
                        })
                        .map(|last_index| {
                            (0..=last_index)
                                .filter(|index| !meta.received.contains(index))
                                .take(max_missing_per_slot)
                                .collect()
                        })
                        .unwrap_or_default();
                    Some(RepairTarget {
                        slot,
                        duplicate: None,
                        observation: Some(RepairObservation {
                            generation: meta.generation,
                            received: meta
                                .received_height
                                .max(discovered.map_or(0, |index| u64::from(index) + 1)),
                            last_index: meta.last_index,
                        }),
                        version: tag.map(|version_tag| RepairVersion {
                            version_tag,
                            generation: meta.generation,
                        }),
                        highest_request_index,
                        missing,
                    })
                } else {
                    // Probe target (unknown slot): a HighestWindowIndex(slot, 0)
                    // request discovers whether it exists + its last index.
                    Some(RepairTarget {
                        slot,
                        duplicate: None,
                        version: None,
                        highest_request_index: Some(0),
                        missing: Vec::new(),
                        observation: None,
                    })
                }
            })
            .take(max_slots)
            .collect()
    }
}

impl WindowInner {
    fn duplicate_is_current(&self, ticket: DuplicateRepair) -> bool {
        ticket.root == self.root
            && ticket.slot > self.root
            && self.duplicate_repairs.get(&ticket.slot) == Some(&ticket)
    }

    fn duplicate_admission(&self, payload: &[u8], ticket: DuplicateRepair) -> bool {
        if !self.duplicate_is_current(ticket) {
            return false;
        }
        let Ok(shred) = self.validate_payload(payload) else {
            return false;
        };
        if shred.slot() != ticket.slot {
            return false;
        }
        let root = shred.merkle_root().unwrap();
        let fec = shred.fec_set_index();
        let Some(selection) = &self.repair_selection else {
            return false;
        };
        if selection
            .invalid_versions
            .iter()
            .any(|(slot, version)| *slot == ticket.slot && version.version_tag == root)
        {
            return false;
        }
        if let Some(meta) = self.slots.get(&ticket.slot) {
            if meta.set_roots.get(&fec) == Some(&root)
                && meta.set_roots.get(&0).is_some_and(|&tag| {
                    selection.invalid_versions.contains(&(
                        ticket.slot,
                        RepairVersion {
                            version_tag: tag,
                            generation: meta.generation,
                        },
                    ))
                })
            {
                return false;
            }
            if meta.siblings.iter().any(|s| {
                s.set_roots.get(&fec) == Some(&root)
                    && selection.invalid_versions.contains(&(
                        ticket.slot,
                        RepairVersion {
                            version_tag: s.root,
                            generation: s.generation,
                        },
                    ))
            }) {
                return false;
            }
        }
        // Unknown roots are retained by the normal per-FEC sibling router. This
        // does NOT attest any candidate's bank hash or make it HSF-valid.
        true
    }

    fn repair_version(&self, slot: Slot, version_tag: Hash) -> Option<RepairVersion> {
        let meta = self.slots.get(&slot)?;
        let mut generations = meta
            .siblings
            .iter()
            .filter(|s| s.root == version_tag)
            .map(|s| s.generation)
            .chain((meta.set_roots.get(&0) == Some(&version_tag)).then_some(meta.generation));
        let generation = generations.next()?;
        if generations.next().is_some() {
            return None;
        }
        Some(RepairVersion {
            version_tag,
            generation,
        })
    }

    fn repair_response_matches(&self, payload: &[u8], version: Option<RepairVersion>) -> bool {
        self.repair_admission(payload, version).is_some()
    }

    fn repair_admission(
        &self,
        payload: &[u8],
        mut version: Option<RepairVersion>,
    ) -> Option<RepairAdmission> {
        let shred = self.validate_payload(payload).ok()?;
        if !shred.is_data() || shred.slot() <= self.root {
            return None;
        }
        let slot = shred.slot();
        if self.duplicate_repairs.contains_key(&slot) {
            return None;
        }
        let root = shred.merkle_root().unwrap();
        let fec = shred.fec_set_index();
        let chained = shred.chained_merkle_root().unwrap();
        if let Some(selection) = &self.repair_selection {
            if selection.root != self.root {
                return None;
            }
            if let Some(&selected) = selection.versions.get(&slot) {
                if selection.invalid_versions.contains(&(slot, selected)) {
                    return None;
                }
                if self.repair_version(slot, selected.version_tag) != Some(selected) {
                    return None;
                }
                if version.is_some_and(|v| v != selected) {
                    return None;
                }
                version = Some(selected);
            }
        }
        // The raw-insert convenience path still qualifies known primary slots.
        // Production repair supplies the original request's handle in its envelope.
        version = version.or_else(|| {
            self.slots
                .get(&slot)
                .and_then(|meta| meta.set_roots.get(&0))
                .and_then(|tag| self.repair_version(slot, *tag))
        });
        let Some(version) = version else {
            return Some(RepairAdmission::Linked);
        };
        if self
            .repair_selection
            .as_ref()
            .is_some_and(|s| s.invalid_versions.contains(&(slot, version)))
        {
            return None;
        }
        let meta = self.slots.get(&slot)?;
        let (roots, chains) = if meta.generation == version.generation
            && meta.set_roots.get(&0) == Some(&version.version_tag)
        {
            (&meta.set_roots, &meta.chained_roots)
        } else {
            let sibling = meta
                .siblings
                .iter()
                .find(|s| s.generation == version.generation && s.root == version.version_tag)?;
            if fec < sibling.first_index && sibling.head == HeadShare::Verified {
                (&meta.set_roots, &meta.chained_roots)
            } else {
                (&sibling.set_roots, &sibling.chained_roots)
            }
        };
        if let Some(expected) = roots.get(&fec) {
            return (*expected == root).then_some(RepairAdmission::Linked);
        }
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let prev = fec.checked_sub(width).and_then(|prev| roots.get(&prev));
        let next = fec.checked_add(width).and_then(|next| chains.get(&next));
        if prev.is_some_and(|prev| *prev != chained) || next.is_some_and(|next| *next != root) {
            return None;
        }
        if prev.is_some() || next.is_some() {
            Some(RepairAdmission::Linked)
        } else {
            Some(RepairAdmission::Disconnected(version))
        }
    }

    fn attach_repair_fragments(&mut self, slot: Slot) -> Result<()> {
        loop {
            let ready = self.slots.get(&slot).and_then(|meta| {
                meta.repair_fragments
                    .iter()
                    .enumerate()
                    .find_map(|(position, fragment)| {
                        match self.repair_admission(&fragment.payload, Some(fragment.version)) {
                            Some(RepairAdmission::Disconnected(_)) => None,
                            admission => {
                                Some((position, matches!(admission, Some(RepairAdmission::Linked))))
                            }
                        }
                    })
            });
            let Some((position, linked)) = ready else {
                return Ok(());
            };
            let fragment = self
                .slots
                .get_mut(&slot)
                .unwrap()
                .repair_fragments
                .remove(position);
            self.sibling_bytes = self
                .sibling_bytes
                .saturating_sub(fragment.payload.len() as u64);
            if linked {
                match self.record_payload(&fragment.payload) {
                    Ok(_) => {}
                    Err(WindowError::Io(error)) => return Err(WindowError::Io(error)),
                    Err(error) => {
                        tracing::debug!(slot, %error, "repair fragment rejected after chain attachment")
                    }
                }
            } else {
                self.sibling_drops += 1;
            }
        }
    }

    fn validate_payload(&self, payload: &[u8]) -> Result<Shred> {
        if let Some(filter) = &self.filter {
            filter.validate_at_root(payload, self.root)
        } else {
            crate::prefilter::validate_shred(
                payload,
                self.root,
                Slot::MAX,
                None,
                Default::default(),
            )
        }
    }

    fn validate_recovered_payload(&self, payload: &[u8]) -> Result<(Shred, bool)> {
        let slot = layout::get_slot(payload).ok_or(WindowError::InvalidShred("missing slot"))?;
        // An unbound bootstrap window retains its conservative structural gate;
        // only actual published feature state can authorize the historical bypass.
        let (shred, unfiltered) = match &self.filter {
            None => (self.validate_payload(payload)?, false),
            Some(filter) if filter.filter_recovered(slot)? => {
                (self.validate_payload(payload)?, false)
            }
            Some(_) => (
                Shred::new_from_serialized_shred(payload.to_vec())
                    .map_err(|e| WindowError::Shred(e.to_string()))?,
                true,
            ),
        };
        // Blockstore::should_insert_data_shred checks parent/root independently
        // of fetch filtering, including in the pre-activation recovery path.
        if !shred.is_data()
            || shred
                .parent()
                .map_err(|e| WindowError::Shred(e.to_string()))?
                < self.root
        {
            return Err(WindowError::InvalidShred(
                "parent outside rooted ancestry window",
            ));
        }
        Ok((shred, unfiltered))
    }

    fn prune_recovered_provenance(&mut self, slot: Slot) {
        if let Some(meta) = self.slots.get_mut(&slot) {
            meta.unfiltered_recovered.retain(|(root, index)| {
                let fec =
                    index / DATA_SHREDS_PER_FEC_BLOCK as u32 * DATA_SHREDS_PER_FEC_BLOCK as u32;
                meta.set_roots.get(&fec) == Some(root)
                    || meta
                        .siblings
                        .iter()
                        .any(|s| s.set_roots.get(&fec) == Some(root))
            });
        }
    }
    fn recovery_ticket(
        &self,
        slot: Slot,
        sibling: Option<Hash>,
        fec_set_index: u32,
    ) -> Option<RecoveryTicket> {
        let meta = self.slots.get(&slot)?;
        let (roots, batches, version_generation) = if let Some(root) = sibling {
            let version = meta.siblings.iter().find(|s| s.root == root)?;
            (&version.set_roots, &version.batches, version.generation)
        } else {
            (&meta.set_roots, &meta.batches, meta.generation)
        };
        Some(RecoveryTicket {
            slot,
            fec_set_index,
            sibling,
            set_root: *roots.get(&fec_set_index)?,
            generation: batches.get(&fec_set_index)?.generation,
            version_generation,
        })
    }

    fn recovery_is_current(&self, ticket: RecoveryTicket) -> bool {
        ticket.slot > self.root
            && self
                .recovery_ticket(ticket.slot, ticket.sibling, ticket.fec_set_index)
                .is_some_and(|current| {
                    current.generation == ticket.generation
                        && current.set_root == ticket.set_root
                        && current.version_generation == ticket.version_generation
                })
    }

    fn pop_completion(&mut self) -> Option<SlotComplete> {
        while let Some((completion, generation)) = self.pending_sibling_completion.pop_front() {
            if completion.slot > self.root
                && self.slots.get(&completion.slot).is_some_and(|meta| {
                    meta.siblings.iter().any(|s| {
                        s.generation == generation
                            && s.completed
                            && !s.taken
                            && s.root == completion.merkle_root
                    })
                })
            {
                return Some(completion);
            }
        }
        None
    }

    /// Parse + record one incoming shred (data or coding). Returns the slot,
    /// the erasure-set index, and whether window state actually changed.
    fn record_payload(&mut self, payload: &[u8]) -> Result<(Slot, u32, RecordStatus)> {
        let slot = layout::get_slot(payload).ok_or(WindowError::InvalidShred("missing slot"))?;
        if slot <= self.root {
            return Ok((slot, 0, RecordStatus::Ignored));
        }
        self.validate_payload(payload)?;
        let index = layout::get_index(payload).ok_or(WindowError::InvalidShred("missing index"))?;
        let fec_set_index = layout::get_fec_set_index(payload)
            .ok_or(WindowError::InvalidShred("missing fec set index"))?;

        // `get_flags` yields the data shred's flags, or `InvalidShredType` for a
        // coding shred (which has no flags byte). That's our data-vs-coding split.
        let mut status = match layout::get_flags(payload) {
            Ok(flags) => self.record_data(slot, index, fec_set_index, flags, payload)?,
            Err(ShredError::InvalidShredType) => {
                self.record_coding(slot, index, fec_set_index, payload)?
            }
            Err(error) => return Err(WindowError::Shred(error.to_string())),
        };
        if self.share_sibling_data(payload)?
            && matches!(status, RecordStatus::Duplicate | RecordStatus::Ignored)
        {
            status = RecordStatus::New;
        }
        if let RecordStatus::NewSibling(root) = status {
            self.merge_sibling_fragments(slot, root)?;
        }
        Ok((slot, fec_set_index, status))
    }

    /// Completion transition + RAM-budget enforcement — the tail of an insert.
    /// Tolerates the slot having been taken/pruned by a racing thread while a
    /// recovery ran unlocked (the racing path already signaled completion).
    fn finish_insert(&mut self, slot: Slot) -> Result<InsertResult> {
        let Some(meta) = self.slots.get_mut(&slot) else {
            return Ok(InsertResult::Inserted);
        };
        let completed_now = meta.is_complete() && !meta.completion_sent;
        let parent_slot = meta.parent_slot;
        let merkle_root = meta.set_roots.get(&0).copied();
        if completed_now {
            meta.completion_sent = true;
            // incomplete → complete transition (maintains the O(1) gauges).
            if self.incomplete_above_root.remove(&slot) {
                self.complete_above_root = self.complete_above_root.saturating_add(1);
            }
        }

        self.enforce_ram_budget()?;

        if completed_now {
            let parent_slot =
                parent_slot.expect("complete slot has data shred 0, which carries the parent");
            Ok(InsertResult::Completed(SlotComplete {
                slot,
                parent_slot,
                merkle_root: merkle_root.expect("complete slot has admitted set-0 identity"),
            }))
        } else {
            Ok(self
                .pop_completion()
                .map_or(InsertResult::Inserted, InsertResult::Completed))
        }
    }

    /// Ensure a slot exists (created RAM-resident + registered in the maintained
    /// indexes) and return a mutable handle to it.
    fn ensure_slot(&mut self, slot: Slot) -> &mut SlotMeta {
        // Register a brand-new slot in the maintained indexes (incomplete +
        // resident) before creating it. New slots are always born RAM-resident.
        if !self.slots.contains_key(&slot) {
            self.incomplete_above_root.insert(slot);
            self.resident_slots.insert(slot);
        }
        self.slots.entry(slot).or_insert_with(|| SlotMeta {
            generation: next_generation(),
            taken: false,
            repair_fragments: Vec::new(),
            unfiltered_recovered: BTreeSet::new(),
            parent_slot: None,
            last_index: None,
            received_height: 0,
            received: BTreeSet::new(),
            consumed: 0,
            completed_data_indexes: BTreeSet::new(),
            store: SlotStore::Resident(BTreeMap::new()),
            batches: BTreeMap::new(),
            completion_sent: false,
            set_roots: BTreeMap::new(),
            chained_roots: BTreeMap::new(),
            siblings: Vec::new(),
        })
    }

    /// Record a data shred (received via turbine/repair, or FEC-recovered): store
    /// its payload (RAM for a resident slot, disk for a spilled one) and update the
    /// slot's index/parent/completion state. Recovered shreds reach here too, so
    /// this is the single place a data shred becomes part of the window.
    fn record_data(
        &mut self,
        slot: Slot,
        index: u32,
        fec_set_index: u32,
        flags: ShredFlags,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let max_exclusive = MAX_DATA_SHREDS_PER_SLOT as u32;
        if index >= max_exclusive {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "data",
                index,
                max_exclusive,
            });
        }
        // Version routing (Phase 1 / P0-10): a shred whose FEC-set merkle
        // root differs from the primary version's root for that set — or
        // that lands beyond the primary's established boundary in a set the
        // primary has never seen (a longer version under a short/poisoned
        // boundary) — belongs to a conflicting block version and is retained
        // as a sibling instead of being dropped or mixed into the primary.
        let root = layout::get_merkle_root(payload);
        if let Some(root) = root
            && let Some(meta) = self.slots.get(&slot)
        {
            let divergent = self.is_sibling_shred(slot, root, fec_set_index, payload)
                || (!meta.set_roots.contains_key(&fec_set_index)
                    && meta.last_index.is_some_and(|last| index >= last));
            if divergent {
                return self.record_sibling_data(
                    slot,
                    root,
                    index,
                    fec_set_index,
                    flags,
                    payload,
                    None,
                );
            }
        }
        let parent_slot = parse_parent_slot(payload, slot)?;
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

        // Store the payload where the slot currently lives: append to disk if it
        // has already spilled to Zone C, else keep it RAM-resident (the default;
        // new slots are created resident and inserts never block).
        let is_spilled = self.slots.get(&slot).is_some_and(|m| m.store.is_spilled());
        if is_spilled {
            let location = self.append_payload(slot, index, flags, payload)?;
            if let SlotStore::Spilled(map) = &mut self.slots.get_mut(&slot).unwrap().store {
                map.insert(index, location);
            }
        } else {
            let added = payload.len() as u64;
            let meta = self.ensure_slot(slot);
            if let SlotStore::Resident(map) = &mut meta.store {
                map.insert(index, payload.to_vec());
            }
            self.resident_bytes = self.resident_bytes.saturating_add(added);
        }

        let meta = self.slots.get_mut(&slot).expect("slot recorded above");
        if meta.parent_slot.is_none() {
            meta.parent_slot = Some(parent_slot);
        }
        if let Some(root) = root {
            meta.set_roots.entry(fec_set_index).or_insert(root);
        }
        meta.chained_roots.entry(fec_set_index).or_insert(
            Shred::new_from_serialized_shred(payload.to_vec())
                .unwrap()
                .chained_merkle_root()
                .unwrap(),
        );
        meta.received_height = meta.received_height.max(u64::from(index) + 1);
        meta.received.insert(index);
        // Advance the contiguous received prefix (agave SlotMeta.consumed):
        // amortized O(1) per shred — each index advances the cursor at most once.
        let consumed_before = meta.consumed;
        if index == meta.consumed {
            meta.consumed = meta.consumed.saturating_add(1);
            while meta.received.contains(&meta.consumed) {
                meta.consumed = meta.consumed.saturating_add(1);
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
        let batch = meta.batches.entry(fec_set_index).or_default();
        if !batch.resolved {
            batch.data_count = batch.data_count.saturating_add(1);
            batch.buffered.push(payload.to_vec());
        }
        // The primary's contiguous head grew: a head-sharing sibling whose
        // tail already completed can assemble now (its earlier check ran
        // before the head crossed its divergence floor).
        if consumed_before < self.consumed_slot(slot) {
            self.check_pending_head_shares(slot)?;
        }
        Ok(RecordStatus::New)
    }

    /// Current contiguous prefix of a slot's primary store (`0` when absent).
    fn consumed_slot(&self, slot: Slot) -> u32 {
        self.slots.get(&slot).map_or(0, |meta| meta.consumed)
    }

    /// Re-evaluate tail-complete head-sharing siblings of `slot` against the
    /// primary's (possibly advanced) head. Completed here mark `completed`
    /// and run the normal sibling-completion tail (`complete_sibling`):
    /// promotion when the primary is stalled, a completion signal otherwise.
    fn check_pending_head_shares(&mut self, slot: Slot) -> Result<()> {
        let completed: Vec<Hash> = {
            let Some(meta) = self.slots.get_mut(&slot) else {
                return Ok(());
            };
            let primary_consumed = meta.consumed;
            let primary_set_roots = &meta.set_roots;
            let mut completed = Vec::new();
            for sibling in &mut meta.siblings {
                if sibling.completed || !sibling.tail_complete() {
                    continue;
                }
                if sibling.assembles_over(primary_consumed, primary_set_roots) {
                    sibling.completed = true;
                    self.sibling_bytes = self
                        .sibling_bytes
                        .saturating_sub(resolve_all_sibling_batches(sibling));
                    completed.push(sibling.root);
                }
            }
            completed
        };
        for root in completed {
            self.complete_sibling(slot, root)?;
        }
        Ok(())
    }

    /// Record an admitted coding shred — buffered for FEC recovery only, never
    /// persisted. Admission has already checked its 32/32 erasure config. A coding
    /// shred of a conflicting version (set root differing from the primary's)
    /// is retained as sibling evidence and never enters the primary's erasure
    /// set — mixing versions into one Reed-Solomon decode corrupts recovery.
    fn record_coding(
        &mut self,
        slot: Slot,
        index: u32,
        fec_set_index: u32,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let max_exclusive = MAX_CODE_SHREDS_PER_SLOT as u32;
        if index >= max_exclusive {
            return Err(WindowError::ShredIndexOutOfBounds {
                slot,
                kind: "coding",
                index,
                max_exclusive,
            });
        }
        let root = layout::get_merkle_root(payload);
        if let Some(root) = root
            && self.is_sibling_shred(slot, root, fec_set_index, payload)
        {
            return self.record_sibling_coding(slot, root, index, fec_set_index, payload);
        }
        if self.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
            return Ok(RecordStatus::Ignored);
        }
        let meta = self.ensure_slot(slot);
        if let Some(root) = root {
            meta.set_roots.entry(fec_set_index).or_insert(root);
        }
        meta.chained_roots.entry(fec_set_index).or_insert(
            Shred::new_from_serialized_shred(payload.to_vec())
                .unwrap()
                .chained_merkle_root()
                .unwrap(),
        );
        let batch = meta.batches.entry(fec_set_index).or_default();
        if batch.resolved {
            return Ok(RecordStatus::Ignored);
        }
        if !batch.coding_indexes.insert(index) {
            return Ok(RecordStatus::Duplicate);
        }
        batch.buffered.push(payload.to_vec());
        Ok(RecordStatus::New)
    }

    /// Retain a conflicting-version DATA shred in its sibling bucket. No
    /// first-wins drop, no primary pollution; bounded with counted evictions.
    /// Data payloads feed the sibling's own per-set recovery batches exactly
    /// like the primary path. A sibling that completes while the primary never
    /// does is PROMOTED into the primary accumulation (P0-7); a sibling
    /// completing under a complete primary publishes its own completion
    /// signal (evidence for the feed's per-version classification).
    ///
    /// Version routing: `incoming_root` is the shred's own set root. A shred
    /// of a LATER set of an already-retained version chains onto that
    /// version (its chained root equals the version's previous set root) and
    /// routes to the existing sibling; only a genuinely new divergent set
    /// creates one. Reverse edges and subsequently connected disjoint fragments
    /// are resolved by `resolve_sibling_route` and `merge_sibling_fragments`.
    #[allow(clippy::too_many_arguments)]
    fn record_sibling_data(
        &mut self,
        slot: Slot,
        incoming_root: Hash,
        index: u32,
        fec_set_index: u32,
        flags: ShredFlags,
        payload: &[u8],
        version_tag: Option<Hash>,
    ) -> Result<RecordStatus> {
        if version_tag.is_some_and(|tag| !self.has_sibling(slot, tag)) {
            return Ok(RecordStatus::Ignored);
        }
        let root = version_tag
            .or_else(|| self.resolve_sibling_route(slot, incoming_root, fec_set_index, payload))
            .unwrap_or(incoming_root);
        let parent_slot = parse_parent_slot(payload, slot)?;
        let added = payload.len() as u64;
        let first_for_slot = {
            let meta = self.ensure_slot(slot);
            let first = meta.siblings.is_empty();
            if first {
                meta.siblings
                    .push(SiblingVersion::new(root, Some(parent_slot), fec_set_index));
            }
            first
        };
        if first_for_slot {
            self.sibling_slots = self.sibling_slots.saturating_add(1);
        }
        if !first_for_slot && !self.has_sibling(slot, root) {
            let evicted_bytes = {
                let meta = self.slots.get_mut(&slot).expect("slot ensured above");
                if meta.siblings.len() >= MAX_SIBLINGS_PER_SLOT {
                    // Evict the oldest sibling (retention is evidence, and an
                    // attacker flooding versions must not pin memory).
                    let dropped = meta.siblings.remove(0);
                    Some(dropped.bytes + dropped.coding_bytes)
                } else {
                    None
                }
            };
            if let Some(bytes) = evicted_bytes {
                self.prune_recovered_provenance(slot);
                self.sibling_bytes = self.sibling_bytes.saturating_sub(bytes);
                self.sibling_drops = self.sibling_drops.saturating_add(1);
            }
            let meta = self.slots.get_mut(&slot).expect("slot ensured above");
            meta.siblings
                .push(SiblingVersion::new(root, Some(parent_slot), fec_set_index));
        }
        let seeded = self.seed_sibling_head(slot, root, fec_set_index, payload);
        if seeded {
            self.check_pending_head_shares(slot)?;
            if !self.has_sibling(slot, root) {
                return Ok(RecordStatus::New);
            }
        }
        enum Step {
            Duplicate,
            Dropped,
            Recorded,
            Completed,
        }
        let step = {
            let meta = self.slots.get_mut(&slot).expect("slot ensured above");
            let cap = MAX_SIBLING_BYTES_PER_SLOT;
            let sibling = meta
                .siblings
                .iter_mut()
                .find(|s| s.root == root)
                .expect("sibling present above");
            if sibling.completed || sibling.received.contains(&index) {
                Step::Duplicate
            } else if sibling.bytes + sibling.coding_bytes + added > cap {
                Step::Dropped
            } else {
                if let Some(first) = sibling.parent_slot
                    && first != parent_slot
                {
                    return Err(WindowError::ConflictingParentSlots {
                        slot,
                        first,
                        second: parent_slot,
                    });
                }
                if let Some(last_index) = sibling.last_index
                    && index >= last_index
                {
                    return Err(WindowError::DataIndexAtOrAfterLast {
                        slot,
                        index,
                        last_index,
                    });
                }
                if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)
                    && let Some(&highest) = sibling.received.last()
                    && highest > index
                {
                    return Err(WindowError::LastIndexBelowReceived {
                        slot,
                        index,
                        received_height: highest as u64 + 1,
                    });
                }
                sibling.parent_slot = Some(parent_slot);
                if fec_set_index < sibling.first_index {
                    // An earlier divergent set than the one that created
                    // this sibling: lower the divergence floor.
                    sibling.lower_first_index(fec_set_index);
                }
                // Record the set's own root for chained routing of this
                // version's later sets.
                sibling
                    .set_roots
                    .entry(fec_set_index)
                    .or_insert(incoming_root);
                sibling.chained_roots.entry(fec_set_index).or_insert(
                    Shred::new_from_serialized_shred(payload.to_vec())
                        .unwrap()
                        .chained_merkle_root()
                        .unwrap(),
                );
                sibling.received.insert(index);
                sibling.payloads.push(payload.to_vec());
                sibling.bytes += added;
                if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                    sibling.completed_data_indexes.insert(index);
                }
                if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && sibling.last_index.is_none() {
                    sibling.last_index = Some(index);
                }
                sibling.note_tail_index(index);
                // Feed the sibling's own per-set recovery batch (same
                // discipline as the primary: buffer while unresolved for the
                // fixed-width recovery threshold).
                let batch = sibling.batches.entry(fec_set_index).or_default();
                if !batch.resolved {
                    batch.data_count = batch.data_count.saturating_add(1);
                    batch.buffered.push(payload.to_vec());
                }
                if sibling.tail_complete() && sibling.assembles_over(meta.consumed, &meta.set_roots)
                {
                    sibling.completed = true;
                    self.sibling_bytes = self
                        .sibling_bytes
                        .saturating_sub(resolve_all_sibling_batches(sibling));
                    Step::Completed
                } else {
                    Step::Recorded
                }
            }
        };
        match step {
            Step::Duplicate => {
                return Ok(if seeded {
                    RecordStatus::NewSibling(root)
                } else {
                    RecordStatus::Duplicate
                });
            }
            Step::Dropped => {
                self.sibling_drops = self.sibling_drops.saturating_add(1);
                return Ok(RecordStatus::Ignored);
            }
            Step::Recorded => {
                self.sibling_bytes = self.sibling_bytes.saturating_add(added);
                self.sibling_shreds = self.sibling_shreds.saturating_add(1);
                return Ok(RecordStatus::NewSibling(root));
            }
            Step::Completed => {}
        }
        self.sibling_bytes = self.sibling_bytes.saturating_add(added);
        self.sibling_shreds = self.sibling_shreds.saturating_add(1);
        self.complete_sibling(slot, root)?;
        Ok(RecordStatus::NewSibling(root))
    }

    /// The tail of a sibling completion: counters, then either promotion or
    /// a completion signal. Promotion happens if (and only if) the primary
    /// never completed — the promoted version then publishes through the
    /// caller's normal `finish_insert` exactly once. A complete primary
    /// keeps the replay contract (first-completed version wins on the
    /// single-fork runtime) and the sibling's own completion is queued in
    /// the outbox so the feed's per-version classification sees it.
    fn complete_sibling(&mut self, slot: Slot, root: Hash) -> Result<()> {
        self.sibling_completions = self.sibling_completions.saturating_add(1);
        let primary = self.slots.get(&slot);
        let primary_stalled = !primary.is_some_and(|meta| meta.is_complete());
        if primary_stalled {
            self.promote_sibling(slot, root)?;
        } else if let Some(meta) = primary {
            let parent_slot = meta
                .siblings
                .iter()
                .find(|s| s.root == root)
                .and_then(|s| s.parent_slot)
                .or(meta.parent_slot)
                .expect("complete sibling has a data shred carrying the parent");
            let generation = meta
                .siblings
                .iter()
                .find(|s| s.root == root)
                .unwrap()
                .generation;
            self.pending_sibling_completion.push_back((
                SlotComplete {
                    slot,
                    parent_slot,
                    merkle_root: root,
                },
                generation,
            ));
        }
        Ok(())
    }

    /// Retain a conflicting-version coding shred: buffered into that
    /// version's OWN per-set recovery batch (mixing versions into one
    /// Reed-Solomon decode corrupts recovery), never the primary's. Routing
    /// mirrors the data path — a coding shred of a later set of a retained
    /// version chains onto that version's previous set.
    fn record_sibling_coding(
        &mut self,
        slot: Slot,
        incoming_root: Hash,
        index: u32,
        fec_set_index: u32,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let root = self
            .resolve_sibling_route(slot, incoming_root, fec_set_index, payload)
            .unwrap_or(incoming_root);
        let added = payload.len() as u64;
        if !self.has_sibling(slot, root) {
            let (first, evicted_bytes) = {
                let meta = self.ensure_slot(slot);
                let first = meta.siblings.is_empty();
                let evicted = if !first && meta.siblings.len() >= MAX_SIBLINGS_PER_SLOT {
                    let dropped = meta.siblings.remove(0);
                    Some(dropped.bytes + dropped.coding_bytes)
                } else {
                    None
                };
                meta.siblings
                    .push(SiblingVersion::new(root, None, fec_set_index));
                (first, evicted)
            };
            if first {
                self.sibling_slots = self.sibling_slots.saturating_add(1);
            }
            if let Some(bytes) = evicted_bytes {
                self.prune_recovered_provenance(slot);
                self.sibling_bytes = self.sibling_bytes.saturating_sub(bytes);
                self.sibling_drops = self.sibling_drops.saturating_add(1);
            }
        }
        let seeded = self.seed_sibling_head(slot, root, fec_set_index, payload);
        if seeded {
            self.check_pending_head_shares(slot)?;
            if !self.has_sibling(slot, root) {
                return Ok(RecordStatus::New);
            }
        }
        let cap = MAX_SIBLING_BYTES_PER_SLOT;
        let accepted = {
            let Some(meta) = self.slots.get_mut(&slot) else {
                return Ok(RecordStatus::Ignored);
            };
            let sibling = meta
                .siblings
                .iter_mut()
                .find(|s| s.root == root)
                .expect("sibling present above");
            if sibling.completed {
                return Ok(if seeded {
                    RecordStatus::NewSibling(root)
                } else {
                    RecordStatus::Ignored
                });
            } else if sibling.bytes + sibling.coding_bytes + added > cap {
                false
            } else {
                if fec_set_index < sibling.first_index {
                    sibling.lower_first_index(fec_set_index);
                }
                sibling.set_roots.insert(fec_set_index, incoming_root);
                sibling.chained_roots.entry(fec_set_index).or_insert(
                    Shred::new_from_serialized_shred(payload.to_vec())
                        .unwrap()
                        .chained_merkle_root()
                        .unwrap(),
                );
                let batch = sibling.batches.entry(fec_set_index).or_default();
                if batch.resolved {
                    return Ok(RecordStatus::Ignored);
                }
                if !batch.coding_indexes.insert(index) {
                    return Ok(RecordStatus::Duplicate);
                }
                batch.buffered.push(payload.to_vec());
                sibling.coding_bytes += added;
                true
            }
        };
        if accepted {
            self.sibling_bytes = self.sibling_bytes.saturating_add(added);
            self.sibling_shreds = self.sibling_shreds.saturating_add(1);
            Ok(RecordStatus::NewSibling(root))
        } else {
            self.sibling_drops = self.sibling_drops.saturating_add(1);
            Ok(RecordStatus::Ignored)
        }
    }

    fn has_sibling(&self, slot: Slot, root: Hash) -> bool {
        self.slots
            .get(&slot)
            .is_some_and(|meta| meta.siblings.iter().any(|s| s.root == root))
    }

    /// Versions sharing a set must also share late data, including recovered
    /// head holes. Routing to just the first matching bucket strands the others.
    fn share_sibling_data(&mut self, payload: &[u8]) -> Result<bool> {
        let Ok(flags) = layout::get_flags(payload) else {
            return Ok(false);
        };
        let slot = layout::get_slot(payload).unwrap();
        let index = layout::get_index(payload).unwrap();
        let fec = layout::get_fec_set_index(payload).unwrap();
        let root = layout::get_merkle_root(payload).unwrap();
        let versions: Vec<_> = self
            .slots
            .get(&slot)
            .map(|meta| {
                meta.siblings
                    .iter()
                    .filter(|s| {
                        !s.completed
                            && !s.received.contains(&index)
                            && s.set_roots.get(&fec) == Some(&root)
                    })
                    .map(|s| s.root)
                    .collect()
            })
            .unwrap_or_default();
        let mut changed = false;
        for tag in versions {
            changed |= matches!(
                self.record_sibling_data(slot, root, index, fec, flags, payload, Some(tag))?,
                RecordStatus::NewSibling(_)
            );
        }
        Ok(changed)
    }

    /// Attach a retained prefix to a new OR already-partial candidate. Bank
    /// validity is irrelevant to byte reuse; the exact signed FEC chain is not.
    /// The destination's lookup tag and all of its own tail bytes stay unchanged.
    fn seed_sibling_head(&mut self, slot: Slot, root: Hash, fec: u32, payload: &[u8]) -> bool {
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let Some(prev) = fec.checked_sub(width) else {
            return false;
        };
        let Some(meta) = self.slots.get(&slot) else {
            return false;
        };
        let mut destinations = meta.siblings.iter().filter(|s| s.root == root);
        let Some(dst) = destinations.next() else {
            return false;
        };
        if destinations.next().is_some()
            || meta.set_roots.get(&0) == Some(&root)
            || dst.completed
            || fec > dst.first_index
        {
            return false;
        }
        let Ok(incoming) = Shred::new_from_serialized_shred(payload.to_vec()) else {
            return false;
        };
        let Ok(chained) = incoming.chained_merkle_root() else {
            return false;
        };
        let mut parent = dst.parent_slot.or_else(|| incoming.parent().ok());
        if incoming
            .parent()
            .ok()
            .zip(parent)
            .is_some_and(|(a, b)| a != b)
        {
            return false;
        }
        let Some(source) = meta
            .siblings
            .iter()
            .filter(|s| {
                s.root != root && s.first_index < fec && s.set_roots.get(&prev) == Some(&chained)
            })
            .max_by_key(|s| s.received.range(..fec).count())
        else {
            return false;
        };
        let first = source.first_index;
        let mut roots = Vec::new();
        let mut chains = Vec::new();
        let mut previous = None;
        for base in (first..fec).step_by(width as usize) {
            let (Some(&set_root), Some(&chain)) =
                (source.set_roots.get(&base), source.chained_roots.get(&base))
            else {
                return false;
            };
            if previous.is_some_and(|hash| hash != chain)
                || dst
                    .set_roots
                    .get(&base)
                    .is_some_and(|hash| *hash != set_root)
                || dst
                    .chained_roots
                    .get(&base)
                    .is_some_and(|hash| *hash != chain)
            {
                return false;
            }
            roots.push((base, set_root));
            chains.push((base, chain));
            previous = Some(set_root);
        }
        let mut copies = Vec::new();
        let mut bytes = 0u64;
        let mut represented_sets = BTreeSet::new();
        for p in source
            .payloads
            .iter()
            .filter(|p| layout::get_index(p).is_some_and(|i| i >= first && i < fec))
        {
            let unfiltered = layout::get_merkle_root(p)
                .zip(layout::get_index(p))
                .is_some_and(|id| meta.unfiltered_recovered.contains(&id));
            let parsed = if unfiltered {
                Shred::new_from_serialized_shred(p.clone())
                    .map_err(|e| WindowError::Shred(e.to_string()))
            } else {
                self.validate_payload(p)
            };
            let Ok(shred) = parsed else {
                return false;
            };
            let Ok(shred_parent) = shred.parent() else {
                return false;
            };
            let base = shred.fec_set_index();
            if shred.slot() != slot
                || shred.last_in_slot()
                || shred_parent < self.root
                || base < first
                || base >= fec
                || !base.is_multiple_of(width)
                || shred.index() < base
                || shred.index() >= base + width
                || parent.is_some_and(|p| p != shred_parent)
                || (!unfiltered && shred.version() != incoming.version())
                || shred.merkle_root().ok().as_ref() != source.set_roots.get(&base)
                || shred.chained_merkle_root().ok().as_ref() != source.chained_roots.get(&base)
            {
                return false;
            }
            parent = Some(shred_parent);
            represented_sets.insert(base);
            if !dst.received.contains(&shred.index()) {
                bytes += p.len() as u64;
                copies.push(p);
            }
        }
        if roots
            .iter()
            .any(|(base, _)| !represented_sets.contains(base))
            || dst.bytes + dst.coding_bytes + bytes + payload.len() as u64
                > MAX_SIBLING_BYTES_PER_SLOT
        {
            return false;
        }
        let copies: Vec<_> = copies.into_iter().cloned().collect();
        let meta = self.slots.get_mut(&slot).unwrap();
        let dst = meta.siblings.iter_mut().find(|s| s.root == root).unwrap();
        dst.parent_slot = dst.parent_slot.or(parent);
        for (base, hash) in roots {
            dst.set_roots.entry(base).or_insert(hash);
        }
        for (base, hash) in chains {
            dst.chained_roots.entry(base).or_insert(hash);
        }
        for p in copies {
            let index = layout::get_index(&p).unwrap();
            let fec = layout::get_fec_set_index(&p).unwrap();
            dst.received.insert(index);
            dst.note_tail_index(index);
            if layout::get_flags(&p)
                .unwrap()
                .contains(ShredFlags::DATA_COMPLETE_SHRED)
            {
                dst.completed_data_indexes.insert(index);
            }
            let batch = dst.batches.entry(fec).or_default();
            if !batch.resolved {
                batch.data_count += 1;
                batch.buffered.push(p.clone());
                if batch.data_count == width {
                    let freed = coding_bytes_in(&batch.buffered);
                    batch.resolved = true;
                    batch.buffered.clear();
                    dst.coding_bytes = dst.coding_bytes.saturating_sub(freed);
                    self.sibling_bytes = self.sibling_bytes.saturating_sub(freed);
                }
            }
            dst.payloads.push(p);
        }
        dst.bytes += bytes;
        if first < dst.first_index {
            dst.lower_first_index(first);
        }
        self.sibling_bytes += bytes;
        true
    }

    /// Per-version routing for a divergent shred whose own set root is not
    /// itself a retained version tag: if the shred's chained merkle root
    /// equals a retained sibling's root for the previous set, the shred
    /// belongs to that version (a later FEC set of the same block version)
    /// and its tag is returned. `None` when no sibling matches — the caller
    /// creates a new version tagged by the incoming root.
    fn resolve_sibling_route(
        &self,
        slot: Slot,
        incoming_root: Hash,
        fec_set_index: u32,
        payload: &[u8],
    ) -> Option<Hash> {
        let siblings = &self.slots.get(&slot)?.siblings;
        if let Some(sibling) = siblings
            .iter()
            .find(|s| s.set_roots.get(&fec_set_index) == Some(&incoming_root))
        {
            return Some(sibling.root);
        }
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let chained = Shred::new_from_serialized_shred(payload.to_vec())
            .ok()
            .and_then(|shred| shred.chained_merkle_root().ok())?;
        siblings.iter().find_map(|sibling| {
            // Never extend an already divergent set just because its predecessor
            // is shared. The successor check handles reverse-order delivery.
            if sibling.set_roots.contains_key(&fec_set_index) {
                return None;
            }
            if fec_set_index
                .checked_sub(width)
                .and_then(|prev| sibling.set_roots.get(&prev))
                .is_some_and(|prev| *prev != chained)
                || fec_set_index
                    .checked_add(width)
                    .and_then(|next| sibling.chained_roots.get(&next))
                    .is_some_and(|next| *next != incoming_root)
            {
                return None;
            }
            (fec_set_index
                .checked_sub(width)
                .is_some_and(|prev| sibling.chains_onto(prev, chained))
                || fec_set_index
                    .checked_add(width)
                    .is_some_and(|next| sibling.chained_roots.get(&next) == Some(&incoming_root)))
            .then_some(sibling.root)
        })
    }

    fn is_sibling_shred(&self, slot: Slot, root: Hash, fec: u32, payload: &[u8]) -> bool {
        let Some(meta) = self.slots.get(&slot) else {
            return false;
        };
        if let Some(existing) = meta.set_roots.get(&fec) {
            return *existing != root;
        }
        if self
            .resolve_sibling_route(slot, root, fec, payload)
            .is_some()
        {
            return true;
        }
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let chained = Shred::new_from_serialized_shred(payload.to_vec())
            .ok()
            .and_then(|s| s.chained_merkle_root().ok());
        fec.checked_sub(width)
            .and_then(|prev| meta.set_roots.get(&prev))
            .is_some_and(|prev| Some(*prev) != chained)
            || fec
                .checked_add(width)
                .and_then(|next| meta.chained_roots.get(&next))
                .is_some_and(|next| *next != root)
            || meta.last_index.is_some_and(|last| fec > last)
    }

    /// Join disjoint fragments once the missing connecting set arrives. Only
    /// exact adjacent Merkle edges authorize a merge; slot/order is not identity.
    fn merge_sibling_fragments(&mut self, slot: Slot, root: Hash) -> Result<()> {
        let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
        loop {
            let Some(meta) = self.slots.get_mut(&slot) else {
                return Ok(());
            };
            let Some(dst) = meta.siblings.iter().position(|s| s.root == root) else {
                return Ok(());
            };
            let a = &meta.siblings[dst];
            let source = meta.siblings.iter().position(|b| {
                !a.completed
                    && !b.completed
                    && a.root != b.root
                    && a.bytes + a.coding_bytes + b.bytes + b.coding_bytes
                        <= MAX_SIBLING_BYTES_PER_SLOT
                    && !a.set_roots.keys().any(|fec| b.set_roots.contains_key(fec))
                    && (a.parent_slot.is_none()
                        || b.parent_slot.is_none()
                        || a.parent_slot == b.parent_slot)
                    && a.set_roots.iter().all(|(fec, hash)| {
                        fec.checked_add(width)
                            .and_then(|next| b.chained_roots.get(&next))
                            .is_none_or(|next| next == hash)
                    })
                    && b.set_roots.iter().all(|(fec, hash)| {
                        fec.checked_add(width)
                            .and_then(|next| a.chained_roots.get(&next))
                            .is_none_or(|next| next == hash)
                    })
                    && (a.set_roots.iter().any(|(fec, hash)| {
                        fec.checked_add(width)
                            .is_some_and(|next| b.chained_roots.get(&next) == Some(hash))
                    }) || b.set_roots.iter().any(|(fec, hash)| {
                        fec.checked_add(width)
                            .is_some_and(|next| a.chained_roots.get(&next) == Some(hash))
                    }))
            });
            let Some(source) = source else {
                break;
            };
            let b = meta.siblings.remove(source);
            let a = meta.siblings.iter_mut().find(|s| s.root == root).unwrap();
            a.generation = next_generation();
            a.parent_slot = a.parent_slot.or(b.parent_slot);
            a.last_index = a.last_index.or(b.last_index);
            a.received.extend(b.received);
            a.payloads.extend(b.payloads);
            a.bytes += b.bytes;
            a.coding_bytes += b.coding_bytes;
            a.set_roots.extend(b.set_roots);
            a.chained_roots.extend(b.chained_roots);
            a.batches.extend(b.batches);
            a.completed_data_indexes.extend(b.completed_data_indexes);
            let first = a.first_index.min(b.first_index);
            a.first_index = first.saturating_add(1);
            a.lower_first_index(first);
        }
        self.check_pending_head_shares(slot)
    }

    /// Swap a completed sibling into the primary accumulation: the primary's
    /// stalled store, batches, and index state are replaced by the sibling's
    /// payloads so `take_slot` can serve the completed version. `completion_
    /// sent` stays `false`, so the caller's normal `finish_insert` publishes
    /// the completion exactly once.
    fn promote_sibling(&mut self, slot: Slot, root: Hash) -> Result<()> {
        // Other siblings may borrow a prefix that this promotion will replace.
        // Materialize that exact old prefix before changing the primary store.
        let old_payloads = {
            let Some(meta) = self.slots.get(&slot) else {
                return Ok(());
            };
            match &meta.store {
                SlotStore::Resident(map) => map.values().cloned().collect::<Vec<_>>(),
                SlotStore::Spilled(map) => {
                    self.writer.flush()?;
                    read_payloads(
                        &self.segments_dir,
                        &map.iter().map(|(&i, &l)| (i, l)).collect::<Vec<_>>(),
                    )?
                }
            }
        };
        if let Some(meta) = self.slots.get_mut(&slot) {
            let mut evicted = Vec::new();
            for sibling in &mut meta.siblings {
                if sibling.root == root || sibling.first_index == 0 {
                    continue;
                }
                // A mismatching/pending head cannot borrow these bytes.
                if sibling.head == HeadShare::Pending {
                    sibling.verify_head(&meta.set_roots);
                }
                if sibling.head != HeadShare::Verified {
                    continue;
                }
                let floor = sibling.first_index;
                let added: u64 = old_payloads
                    .iter()
                    .filter(|p| layout::get_index(p).is_some_and(|i| i < floor))
                    .map(|p| p.len() as u64)
                    .sum();
                if sibling.bytes + sibling.coding_bytes + added > MAX_SIBLING_BYTES_PER_SLOT {
                    evicted.push(sibling.generation);
                    continue;
                }
                for payload in old_payloads
                    .iter()
                    .filter(|p| layout::get_index(p).is_some_and(|i| i < floor))
                {
                    let index = layout::get_index(payload).unwrap();
                    sibling.received.insert(index);
                    sibling.payloads.push(payload.clone());
                    sibling.bytes += payload.len() as u64;
                    self.sibling_bytes += payload.len() as u64;
                }
                sibling
                    .set_roots
                    .extend(meta.set_roots.range(..floor).map(|(&i, &h)| (i, h)));
                sibling
                    .chained_roots
                    .extend(meta.chained_roots.range(..floor).map(|(&i, &h)| (i, h)));
                sibling
                    .completed_data_indexes
                    .extend(meta.completed_data_indexes.range(..floor));
                sibling.lower_first_index(0);
            }
            meta.siblings.retain(|s| {
                if evicted.contains(&s.generation) {
                    self.sibling_bytes =
                        self.sibling_bytes.saturating_sub(s.bytes + s.coding_bytes);
                    self.sibling_drops += 1;
                    false
                } else {
                    true
                }
            });
        }
        let Some(position) = self
            .slots
            .get(&slot)
            .and_then(|meta| meta.siblings.iter().position(|s| s.root == root))
        else {
            return Ok(());
        };
        let sibling = self
            .slots
            .get_mut(&slot)
            .expect("slot present above")
            .siblings
            .remove(position);
        // Rebuild the primary store from the assembled version: the
        // sibling's own payloads, plus — for a head-sharing sibling — the
        // primary's shared head payloads below `first_index`. A spilled
        // primary's disk records are reclaimed first; the promoted store is
        // resident (bounded: a completed version is at most one slot's
        // shreds). Head bytes of a spilled primary are read under the lock —
        // promotion is the rare P0-7 rescue path, not the insert hot path.
        let (head_payloads, meta_head_roots, old_locations) = {
            let meta = self.slots.get(&slot).expect("slot present above");
            let freed = meta.store.resident_bytes();
            self.resident_bytes = self.resident_bytes.saturating_sub(freed);
            let head: Vec<Vec<u8>> = match &meta.store {
                SlotStore::Resident(map) => map
                    .range(..sibling.first_index)
                    .map(|(_, payload)| payload.clone())
                    .collect(),
                SlotStore::Spilled(map) => {
                    self.writer.flush()?;
                    let locations: Vec<_> = map
                        .range(..sibling.first_index)
                        .map(|(&index, &location)| (index, location))
                        .collect();
                    read_payloads(&self.segments_dir, &locations)?
                }
            };
            let head_roots: Vec<(u32, Hash)> = meta
                .set_roots
                .range(..sibling.first_index)
                .map(|(&fec, &root)| (fec, root))
                .collect();
            (head, head_roots, meta.store.locations())
        };
        if !old_locations.is_empty() {
            self.remove_slot_locations(&old_locations)?;
        }
        let mut map = BTreeMap::new();
        let mut set_roots = BTreeMap::new();
        let mut received_height = 0u64;
        for payload in head_payloads.iter().chain(&sibling.payloads) {
            let Some(index) = layout::get_index(payload) else {
                continue;
            };
            if let Some(fec) = layout::get_fec_set_index(payload)
                && let Some(root) = layout::get_merkle_root(payload)
            {
                set_roots.entry(fec).or_insert(root);
            }
            received_height = received_height.max(u64::from(index) + 1);
            map.insert(index, payload.clone());
        }
        // The sibling's per-set root map is authoritative for its own sets
        // (a set whose shreds all arrived via recovery still recorded its
        // root); keep it over any stale primary roots at/above the floor.
        for (&fec, &root) in &sibling.set_roots {
            set_roots.insert(fec, root);
        }
        for (fec, root) in meta_head_roots {
            set_roots.entry(fec).or_insert(root);
        }
        let added: u64 = map.values().map(|p| p.len() as u64).sum();
        self.sibling_bytes = self
            .sibling_bytes
            .saturating_sub(sibling.bytes + sibling.coding_bytes);
        let meta = self.slots.get_mut(&slot).expect("slot present above");
        // Keep the displaced, still-incomplete version recoverable as a sibling.
        // A shared set-0 root is not a unique tag, so use an actually divergent set.
        if let Some((&fec, &tag)) = meta
            .set_roots
            .iter()
            .find(|(fec, hash)| set_roots.get(fec) != Some(hash))
        {
            let mut old = SiblingVersion::new(tag, meta.parent_slot, 0);
            old.last_index = meta.last_index;
            old.received = meta.received.clone();
            old.consumed = meta.consumed;
            old.tail_consumed = meta.consumed;
            old.set_roots = meta.set_roots.clone();
            old.chained_roots = meta.chained_roots.clone();
            old.completed_data_indexes = meta.completed_data_indexes.clone();
            old.bytes = old_payloads.iter().map(|p| p.len() as u64).sum();
            old.payloads = old_payloads;
            old.coding_bytes = meta
                .batches
                .values()
                .map(|b| coding_bytes_in(&b.buffered))
                .sum();
            if old.bytes + old.coding_bytes <= MAX_SIBLING_BYTES_PER_SLOT {
                old.batches = std::mem::take(&mut meta.batches);
                self.sibling_bytes += old.bytes + old.coding_bytes;
                meta.siblings.push(old);
            } else {
                self.sibling_drops += 1;
                tracing::debug!(slot, fec, "displaced primary exceeds sibling retention cap");
            }
        }
        meta.generation = next_generation();
        meta.parent_slot = sibling.parent_slot.or(meta.parent_slot);
        meta.last_index = sibling.last_index;
        meta.received_height = received_height;
        // `received` mirrors the assembled store exactly (the primary's own
        // divergent-tail indexes, if any, are gone with its store).
        meta.received = map.keys().copied().collect();
        // The promoted version is contiguous through the sibling's tail by
        // construction (`assembles_over` required it), and `tail_consumed`
        // equals `last_index + 1`.
        meta.consumed = sibling.tail_consumed;
        meta.completed_data_indexes
            .retain(|index| *index < sibling.first_index);
        meta.completed_data_indexes
            .extend(sibling.completed_data_indexes);
        meta.store = SlotStore::Resident(map);
        meta.batches = BTreeMap::new();
        meta.set_roots = set_roots;
        meta.chained_roots
            .retain(|fec, _| *fec < sibling.first_index);
        meta.chained_roots.extend(sibling.chained_roots);
        for sibling in &mut meta.siblings {
            if sibling.head != HeadShare::Full {
                sibling.head = HeadShare::Pending;
            }
        }
        meta.completion_sent = false;
        self.resident_bytes = self.resident_bytes.saturating_add(added);
        self.resident_slots.insert(slot);
        self.sibling_promotions = self.sibling_promotions.saturating_add(1);
        self.prune_recovered_provenance(slot);
        self.check_pending_head_shares(slot)
    }

    /// If the erasure set became recoverable-and-missing-data, mark it resolved
    /// and hand its buffered payloads out for an UNLOCKED Reed-Solomon decode
    /// (the caller re-locks and feeds the result to [`Self::record_recovered`]).
    /// Marking `resolved` before releasing the lock is what makes the unlocked
    /// window race-free: a concurrent inserter sees the set resolved and skips.
    /// Returns `None` when there is nothing to recover (also freeing the buffer
    /// once every data shred arrived, as before).
    fn take_recoverable(&mut self, slot: Slot, fec_set_index: u32) -> Option<Vec<Vec<u8>>> {
        let meta = self.slots.get_mut(&slot)?;
        let batch = meta.batches.get_mut(&fec_set_index)?;
        if batch.resolved {
            return None;
        }
        let num_data = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let have_data = batch.data_count;
        if have_data >= num_data {
            // Every data shred already in hand — nothing to recover; free RAM.
            batch.resolved = true;
            batch.buffered = Vec::new();
            return None;
        }
        if have_data + (batch.coding_indexes.len() as u32) < num_data {
            return None; // not yet recoverable
        }
        batch.resolved = true;
        Some(std::mem::take(&mut batch.buffered))
    }

    /// Store data shreds reconstructed by an unlocked FEC recovery via the
    /// normal [`Self::record_data`] path. If the slot was taken (completed by a
    /// racing insert) or pruned while the decode ran, the reconstruction is
    /// dropped — a taken slot was complete, so recovery adds nothing, and
    /// re-creating it would resurrect a committed slot.
    fn record_recovered(&mut self, ticket: RecoveryTicket, recovered: Vec<Vec<u8>>) -> Result<()> {
        let RecoveryTicket {
            slot,
            fec_set_index,
            ..
        } = ticket;
        if !self.recovery_is_current(ticket) {
            return Ok(());
        }
        if let Some(root) = ticket.sibling {
            return self.record_sibling_recovered(ticket, root, recovered);
        }
        // Recovery runs without the window lock. Another insertion can complete
        // the slot while it is in flight; the completed data set is immutable.
        if self.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
            return Ok(());
        }
        let mut count = 0u64;
        for payload in &recovered {
            if !self.recovery_is_current(ticket) {
                break;
            }
            let Ok((_, unfiltered)) = self.validate_recovered_payload(payload) else {
                continue;
            };
            if layout::get_merkle_root(payload) != Some(ticket.set_root)
                || layout::get_slot(payload) != Some(slot)
            {
                continue;
            }
            let Some(index) = layout::get_index(payload) else {
                continue;
            };
            let Some(fec) = layout::get_fec_set_index(payload) else {
                continue;
            };
            if fec != fec_set_index {
                continue;
            }
            let Ok(flags) = layout::get_flags(payload) else {
                continue; // recovered shred should be data; skip anything else
            };
            match self.record_data(slot, index, fec, flags, payload) {
                Ok(RecordStatus::New) => {
                    if unfiltered {
                        self.slots
                            .get_mut(&slot)
                            .unwrap()
                            .unfiltered_recovered
                            .insert((ticket.set_root, index));
                    }
                    count += 1;
                    self.share_sibling_data(payload)?;
                }
                Ok(RecordStatus::Duplicate | RecordStatus::Ignored) => {}
                // A shred reconstructed from the primary's own set cannot be
                // a conflicting version; treat any such routing as inert.
                Ok(RecordStatus::NewSibling(_)) => {}
                Err(WindowError::Io(error)) => return Err(WindowError::Io(error)),
                Err(error) => {
                    // Agave reinserts recovered data through the same admission
                    // checks. bm has no dead-slot/duplicate-proof state yet, so
                    // reject the conflicting reconstruction without suppressing
                    // finish_insert for valid shreds already accepted in this set.
                    tracing::debug!(slot, fec_set_index, %error, "recovered shred rejected");
                }
            }
        }
        if count > 0 {
            self.recovered_shreds = self.recovered_shreds.saturating_add(count);
            tracing::debug!(
                slot,
                fec_set_index,
                recovered = count,
                "FEC recovered data shreds"
            );
        }
        Ok(())
    }

    /// Sibling analogue of [`Self::take_recoverable`]: if the conflicting
    /// version's erasure set became recoverable-and-missing-data, mark it
    /// resolved (a racing inserter sees resolved and skips), release the
    /// coding payload bytes that leave the structure with the buffer, and
    /// hand the buffered payloads out for an UNLOCKED Reed-Solomon decode.
    /// The caller re-locks and feeds the result to
    /// [`Self::record_sibling_recovered`].
    fn take_sibling_recoverable(
        &mut self,
        slot: Slot,
        root: Hash,
        fec_set_index: u32,
    ) -> Option<Vec<Vec<u8>>> {
        enum Decision {
            Skip,
            NothingToRecover,
            NotYetRecoverable,
            Take,
        }
        // Decide on immutable reads first so the coding-byte release can
        // mutate the sibling after the batch borrow ends.
        let decision = {
            let meta = self.slots.get(&slot)?;
            let sibling = meta.siblings.iter().find(|s| s.root == root)?;
            if sibling.completed {
                return None;
            }
            let batch = sibling.batches.get(&fec_set_index)?;
            if batch.resolved {
                Decision::Skip
            } else if batch.data_count >= DATA_SHREDS_PER_FEC_BLOCK as u32 {
                Decision::NothingToRecover
            } else if batch.data_count + batch.coding_indexes.len() as u32
                >= DATA_SHREDS_PER_FEC_BLOCK as u32
            {
                Decision::Take
            } else {
                Decision::NotYetRecoverable
            }
        };
        match decision {
            Decision::Skip | Decision::NotYetRecoverable => None,
            Decision::NothingToRecover => {
                let sibling = self
                    .slots
                    .get_mut(&slot)?
                    .siblings
                    .iter_mut()
                    .find(|s| s.root == root)?;
                let batch = sibling.batches.get_mut(&fec_set_index)?;
                let freed = coding_bytes_in(&batch.buffered);
                batch.resolved = true;
                batch.buffered = Vec::new();
                sibling.coding_bytes = sibling.coding_bytes.saturating_sub(freed);
                self.sibling_bytes = self.sibling_bytes.saturating_sub(freed);
                None
            }
            Decision::Take => {
                let sibling = self
                    .slots
                    .get_mut(&slot)?
                    .siblings
                    .iter_mut()
                    .find(|s| s.root == root)?;
                let batch = sibling.batches.get_mut(&fec_set_index)?;
                let freed = coding_bytes_in(&batch.buffered);
                batch.resolved = true;
                sibling.coding_bytes = sibling.coding_bytes.saturating_sub(freed);
                self.sibling_bytes = self.sibling_bytes.saturating_sub(freed);
                Some(std::mem::take(&mut batch.buffered))
            }
        }
    }

    /// Store data shreds reconstructed by an unlocked sibling-set FEC
    /// recovery into that version's payload set, identically to received
    /// data. Race tolerance mirrors [`Self::record_recovered`]: a
    /// concurrently evicted or promoted sibling, or a version that completed
    /// by received data while the decode ran, drops the reconstruction. A
    /// reconstruction that does not reproduce the sibling's own set root is
    /// corrupt evidence and is skipped loudly — Reed-Solomon over one
    /// version's inputs must yield that version only.
    fn record_sibling_recovered(
        &mut self,
        ticket: RecoveryTicket,
        root: Hash,
        recovered: Vec<Vec<u8>>,
    ) -> Result<()> {
        let RecoveryTicket {
            slot,
            fec_set_index,
            ..
        } = ticket;
        if !self.recovery_is_current(ticket) {
            return Ok(());
        }
        let recovered: Vec<_> = recovered
            .into_iter()
            .filter_map(|p| {
                self.validate_recovered_payload(&p)
                    .ok()
                    .map(|(_, unfiltered)| (p, unfiltered))
            })
            .collect();
        let mut added = 0u64;
        let mut shreds = 0u64;
        let mut completed_now = false;
        {
            let Some(meta) = self.slots.get_mut(&slot) else {
                return Ok(());
            };
            let Some(sibling) = meta.siblings.iter_mut().find(|s| s.root == root) else {
                return Ok(()); // evicted or promoted while the decode ran
            };
            if sibling.completed {
                return Ok(());
            }
            for (payload, unfiltered) in &recovered {
                if layout::get_slot(payload) != Some(slot) {
                    continue;
                }
                let Some(index) = layout::get_index(payload) else {
                    continue;
                };
                let Some(fec) = layout::get_fec_set_index(payload) else {
                    continue;
                };
                if fec != fec_set_index {
                    continue;
                }
                let Ok(flags) = layout::get_flags(payload) else {
                    continue; // recovered shred should be data; skip anything else
                };
                if layout::get_merkle_root(payload) != Some(ticket.set_root) {
                    tracing::debug!(
                        slot,
                        fec_set_index,
                        "sibling FEC recovery produced a foreign-root shred"
                    );
                    continue;
                }
                if sibling.received.contains(&index) {
                    continue;
                }
                let parent = parse_parent_slot(payload, slot)?;
                if sibling.parent_slot.is_some_and(|p| p != parent)
                    || sibling.last_index.is_some_and(|last| index >= last)
                    || (flags.contains(ShredFlags::LAST_SHRED_IN_SLOT)
                        && sibling
                            .received
                            .last()
                            .is_some_and(|&height| height > index))
                    || sibling.bytes + sibling.coding_bytes + payload.len() as u64
                        > MAX_SIBLING_BYTES_PER_SLOT
                {
                    continue;
                }
                sibling.parent_slot = sibling
                    .parent_slot
                    .or(parse_parent_slot(payload, slot).ok());
                if fec < sibling.first_index {
                    // An earlier divergent set than the one that created
                    // this sibling: lower the divergence floor.
                    sibling.lower_first_index(fec);
                }
                sibling.received.insert(index);
                if *unfiltered {
                    meta.unfiltered_recovered.insert((ticket.set_root, index));
                }
                sibling.payloads.push(payload.clone());
                sibling.bytes += payload.len() as u64;
                added += payload.len() as u64;
                shreds += 1;
                if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                    sibling.completed_data_indexes.insert(index);
                }
                if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && sibling.last_index.is_none() {
                    sibling.last_index = Some(index);
                }
                sibling.note_tail_index(index);
            }
            if sibling.tail_complete() && !sibling.completed {
                let primary_consumed = meta.consumed;
                let primary_set_roots = &meta.set_roots;
                if sibling.assembles_over(primary_consumed, primary_set_roots) {
                    sibling.completed = true;
                    completed_now = true;
                    self.sibling_bytes = self
                        .sibling_bytes
                        .saturating_sub(resolve_all_sibling_batches(sibling));
                }
            }
        }
        if added > 0 {
            self.sibling_bytes = self.sibling_bytes.saturating_add(added);
            self.sibling_shreds = self.sibling_shreds.saturating_add(shreds);
            self.recovered_shreds = self.recovered_shreds.saturating_add(shreds);
            tracing::debug!(
                slot,
                fec_set_index,
                recovered = shreds,
                "sibling FEC recovered"
            );
        }
        if completed_now {
            self.complete_sibling(slot, root)?;
        }
        for (payload, _) in &recovered {
            if layout::get_slot(payload) == Some(slot)
                && layout::get_fec_set_index(payload) == Some(fec_set_index)
                && layout::get_merkle_root(payload) == Some(ticket.set_root)
            {
                self.share_sibling_data(payload)?;
            }
        }
        Ok(())
    }

    fn append_payload(
        &mut self,
        slot: Slot,
        index: u32,
        flags: ShredFlags,
        payload: &[u8],
    ) -> Result<ShredLocation> {
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| WindowError::InvalidShred("payload too large"))?;
        let record_len = RECORD_HEADER_LEN + u64::from(payload_len);
        if self.active_size > 0 && self.active_size + record_len > SEGMENT_TARGET_BYTES {
            self.rotate_segment()?;
        }

        let payload_offset = self.active_size + RECORD_HEADER_LEN;
        self.writer.write_all(&slot.to_le_bytes())?;
        self.writer.write_all(&index.to_le_bytes())?;
        self.writer.write_all(&[flags.bits()])?;
        self.writer.write_all(&payload_len.to_le_bytes())?;
        self.writer.write_all(payload)?;

        self.active_size += record_len;
        self.total_segment_bytes += record_len;
        let segment = self
            .segments
            .get_mut(&self.active_segment)
            .expect("active segment exists");
        segment.bytes += record_len;
        segment.live_shreds += 1;

        Ok(ShredLocation {
            segment: self.active_segment,
            offset: payload_offset,
            len: payload_len,
        })
    }

    fn rotate_segment(&mut self) -> Result<()> {
        self.writer.flush()?;
        self.active_segment = self.active_segment.saturating_add(1);
        self.active_size = 0;
        self.writer = open_segment_writer(&self.segments_dir, self.active_segment)?;
        self.segments
            .insert(self.active_segment, SegmentMeta::default());
        Ok(())
    }

    /// Shed RAM pressure by spilling the farthest-from-frontier resident slots
    /// ABOVE Zone H to disk until the resident budget is met. Zone H
    /// `(root, root+K]` is sacrosanct and never spilled — the working set's
    /// residency (and thus `take_slot`'s no-fault guarantee) does not depend on how
    /// far behind replay is. The victim is `resident_slots.next_back()` (O(log N)),
    /// never an O(N) scan.
    fn enforce_ram_budget(&mut self) -> Result<()> {
        if self.ram_bytes == 0 {
            return Ok(());
        }
        let zone_h_top = self.root.saturating_add(self.ram_slots);
        while self.resident_bytes > self.ram_bytes {
            let Some(&victim) = self
                .resident_slots
                .range(zone_h_top.saturating_add(1)..)
                .next_back()
            else {
                // Nothing resident above Zone H to shed — the resident set is all
                // Zone H (sacrosanct). Tolerate the overage rather than evict the
                // working set.
                break;
            };
            self.spill_slot(victim)?;
        }
        Ok(())
    }

    /// Move one resident slot's payloads RAM→disk (Zone C prefetch-overflow).
    fn spill_slot(&mut self, slot: Slot) -> Result<()> {
        let payloads: Vec<(u32, Vec<u8>)> = {
            let Some(meta) = self.slots.get_mut(&slot) else {
                self.resident_slots.remove(&slot);
                return Ok(());
            };
            let SlotStore::Resident(map) = &mut meta.store else {
                self.resident_slots.remove(&slot);
                return Ok(());
            };
            let taken = std::mem::take(map);
            meta.store = SlotStore::Spilled(BTreeMap::new());
            taken.into_iter().collect()
        };
        let freed: u64 = payloads.iter().map(|(_, p)| p.len() as u64).sum();
        self.resident_bytes = self.resident_bytes.saturating_sub(freed);
        self.resident_slots.remove(&slot);
        for (index, payload) in payloads {
            let flags = layout::get_flags(&payload).unwrap_or_else(|_| ShredFlags::empty());
            let location = self.append_payload(slot, index, flags, &payload)?;
            if let Some(SlotStore::Spilled(map)) = self.slots.get_mut(&slot).map(|m| &mut m.store) {
                map.insert(index, location);
            }
        }
        Ok(())
    }

    /// Queue every spilled slot that just crossed `root + K` into Zone H after
    /// the root advanced from `old_root`. Index-only (no I/O) — the disk reads
    /// happen in [`ShredWindow::promote_pending`] on the decode thread.
    fn queue_new_zone_h(&mut self, old_root: Slot) {
        let old_top = old_root.saturating_add(self.ram_slots);
        let new_top = self.root.saturating_add(self.ram_slots);
        if new_top <= old_top {
            return;
        }
        let candidates: Vec<Slot> = self
            .slots
            .range(old_top.saturating_add(1)..=new_top)
            .filter(|(_, meta)| meta.store.is_spilled())
            .map(|(&slot, _)| slot)
            .collect();
        self.pending_promotions.extend(candidates);
    }

    /// Adjust the maintained indexes for a slot being removed from the window
    /// (consumed by `take_slot`, pruned below root). Disk cleanup (for a spilled
    /// slot) is the caller's responsibility via `remove_slot_locations`.
    fn note_removed(&mut self, slot: Slot, meta: &SlotMeta) {
        self.sibling_bytes = self.sibling_bytes.saturating_sub(
            meta.repair_fragments
                .iter()
                .map(|f| f.payload.len() as u64)
                .sum(),
        );
        self.pending_promotions.remove(&slot);
        if meta.is_complete() && !meta.taken {
            self.complete_above_root = self.complete_above_root.saturating_sub(1);
        } else {
            self.incomplete_above_root.remove(&slot);
        }
        if meta.store.is_resident() {
            self.resident_slots.remove(&slot);
            self.resident_bytes = self
                .resident_bytes
                .saturating_sub(meta.store.resident_bytes());
        }
        // Sibling retention dies with the slot; its bytes leave the gauge.
        for sibling in &meta.siblings {
            self.sibling_bytes = self
                .sibling_bytes
                .saturating_sub(sibling.bytes + sibling.coding_bytes);
        }
    }

    fn remove_slot_locations(&mut self, locations: &[(u32, ShredLocation)]) -> Result<()> {
        for (_, location) in locations {
            if let Some(segment) = self.segments.get_mut(&location.segment) {
                segment.live_shreds = segment.live_shreds.saturating_sub(1);
            }
        }
        self.reclaim_segments()
    }

    fn reclaim_segments(&mut self) -> Result<()> {
        let reclaim: Vec<_> = self
            .segments
            .iter()
            .filter_map(|(&segment_id, meta)| {
                (segment_id != self.active_segment && meta.live_shreds == 0).then_some(segment_id)
            })
            .collect();
        for segment_id in reclaim {
            if let Some(meta) = self.segments.remove(&segment_id) {
                self.total_segment_bytes = self.total_segment_bytes.saturating_sub(meta.bytes);
                let path = segment_path(&self.segments_dir, segment_id);
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }
}

impl SlotMeta {
    /// O(1): agave `SlotMeta::is_full` requires the contiguous received prefix
    /// to equal exactly one past `last_index`. The old form re-walked `received`
    /// from 0 on every call — O(n²) per slot when repair's discovery probe lands
    /// `last_index` first.
    fn is_complete(&self) -> bool {
        match self.last_index {
            Some(last_index) => u64::from(self.consumed) == u64::from(last_index) + 1,
            None => false,
        }
    }
}

/// Reed-Solomon decode an erasure set's buffered payloads into the missing
/// DATA shred payloads. Pure — runs with NO window lock held (the ms-class
/// decode was the largest remaining critical-section cost after the ring).
fn recover_data_payloads(
    buffered: Vec<Vec<u8>>,
    rs_cache: &ReedSolomonCache,
    slot: Slot,
    fec_set_index: u32,
) -> Vec<Vec<u8>> {
    let shreds: Vec<Shred> = buffered
        .into_iter()
        .filter_map(|p| Shred::new_from_serialized_shred(p).ok())
        .collect();
    match recover(shreds, rs_cache) {
        Ok(iter) => iter
            .flatten()
            .filter(Shred::is_data)
            .map(|shred| shred.payload().to_vec())
            .collect(),
        Err(error) => {
            tracing::debug!(slot, fec_set_index, %error, "FEC recover failed");
            Vec::new()
        }
    }
}

/// Sum of the CODING payload bytes inside a sibling batch buffer — the bytes
/// that leave the retention structure when the buffer is taken for decode or
/// freed on resolve. (Data payload bytes in the buffer are copies of shreds
/// already counted in `SiblingVersion::bytes` via `payloads`, so only coding
/// bytes release from the `coding_bytes` gauge.) Coding shreds are exactly
/// the payloads whose flags byte does not decode (`get_flags` errors with
/// `InvalidShredType` for them).
fn coding_bytes_in(buffered: &[Vec<u8>]) -> u64 {
    buffered
        .iter()
        .filter(|p| matches!(layout::get_flags(p), Err(ShredError::InvalidShredType)))
        .map(|p| p.len() as u64)
        .sum()
}

/// Resolve (free) every recovery batch of a completed sibling: the version
/// assembled, so the buffers are dead weight. Coding payload bytes leave
/// with their buffers and release from the gauge.
fn resolve_all_sibling_batches(sibling: &mut SiblingVersion) -> u64 {
    let mut freed = 0u64;
    for batch in sibling.batches.values_mut() {
        if !batch.resolved {
            batch.resolved = true;
            freed += coding_bytes_in(&batch.buffered);
            batch.buffered = Vec::new();
        }
    }
    sibling.coding_bytes = sibling.coding_bytes.saturating_sub(freed);
    freed
}

fn parse_parent_slot(payload: &[u8], slot: Slot) -> Result<Slot> {
    let bytes = payload
        .get(DATA_SHRED_PARENT_OFFSET_START..DATA_SHRED_PARENT_OFFSET_END)
        .ok_or(WindowError::InvalidShred("missing parent offset"))?;
    let parent_offset = u16::from_le_bytes(bytes.try_into().unwrap());
    if parent_offset == 0 && slot != 0 {
        return Err(WindowError::InvalidShred("invalid zero parent offset"));
    }
    slot.checked_sub(Slot::from(parent_offset))
        .ok_or(WindowError::InvalidShred("parent offset underflow"))
}

fn read_payloads(segments_dir: &Path, locations: &[(u32, ShredLocation)]) -> Result<Vec<Vec<u8>>> {
    let mut files = HashMap::<u64, File>::new();
    let mut payloads = Vec::with_capacity(locations.len());
    for (_, location) in locations {
        if let std::collections::hash_map::Entry::Vacant(entry) = files.entry(location.segment) {
            entry.insert(File::open(segment_path(segments_dir, location.segment))?);
        }
        let file = files
            .get_mut(&location.segment)
            .expect("segment file opened above");
        file.seek(SeekFrom::Start(location.offset))?;
        let mut payload = vec![0; location.len as usize];
        file.read_exact(&mut payload)?;
        payloads.push(payload);
    }
    Ok(payloads)
}

fn open_segment_writer(segments_dir: &Path, segment_id: u64) -> Result<BufWriter<File>> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(segment_path(segments_dir, segment_id))?;
    Ok(BufWriter::new(file))
}

fn segment_path(segments_dir: &Path, segment_id: u64) -> PathBuf {
    segments_dir.join(format!("{segment_id:012}.log"))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};
    use solana_signer::Signer;

    use super::*;

    /// Unlimited-RAM window: everything stays resident, nothing spills to disk.
    fn ram_only(ram_slots: Slot) -> WindowConfig {
        WindowConfig {
            ram_slots,
            ram_bytes: 0,
        }
    }

    #[test]
    fn open_refuses_unowned_nonempty_window_dir() {
        let dir = temp_dir();
        let window_dir = dir.join(WINDOW_SUBDIR);
        fs::create_dir_all(&window_dir).unwrap();
        let precious = window_dir.join("precious.txt");
        fs::write(&precious, b"not bm's data").unwrap();

        let result = ShredWindow::open(&dir, ram_only(1024), 0);
        assert!(matches!(result, Err(WindowError::ShredsDirRefused { .. })));
        // Nothing was deleted.
        assert_eq!(fs::read(&precious).unwrap(), b"not bm's data");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn open_wipes_owned_window_dir_and_never_touches_siblings() {
        let dir = temp_dir();
        fs::create_dir_all(&dir).unwrap();
        // Sibling content in the SUPPLIED dir must survive every open.
        let sibling = dir.join("sibling.txt");
        fs::write(&sibling, b"survives").unwrap();

        // First open creates + marks the window dir.
        drop(ShredWindow::open(&dir, ram_only(1024), 0).unwrap());
        let window_dir = dir.join(WINDOW_SUBDIR);
        assert!(window_dir.join(OWNERSHIP_MARKER).exists());

        // Plant stale state inside the OWNED window dir: a re-open wipes it.
        let stale = window_dir.join("segments").join("stale.log");
        fs::write(&stale, b"old run").unwrap();
        drop(ShredWindow::open(&dir, ram_only(1024), 0).unwrap());
        assert!(!stale.exists());
        assert!(window_dir.join(OWNERSHIP_MARKER).exists());
        assert_eq!(fs::read(&sibling).unwrap(), b"survives");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn open_adopts_empty_window_dir() {
        let dir = temp_dir();
        fs::create_dir_all(dir.join(WINDOW_SUBDIR)).unwrap();
        drop(ShredWindow::open(&dir, ram_only(1024), 0).unwrap());
        assert!(dir.join(WINDOW_SUBDIR).join(OWNERSHIP_MARKER).exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn open_refuses_filesystem_root() {
        let result = ShredWindow::open("/", ram_only(1024), 0);
        assert!(matches!(
            result,
            Err(WindowError::ShredsDirRefused {
                reason: "path is a filesystem root",
                ..
            })
        ));
    }

    #[test]
    fn completes_out_of_order_and_decodes_once() {
        let dir = temp_dir();
        let (window, data, entries) = test_window_with_shreds(&dir, 10, 9, true, 0);

        for shred in data.iter().rev() {
            let result = window.insert_payload(shred.payload()).unwrap();
            if shred.index() != data[0].index() {
                assert_ne!(
                    result,
                    InsertResult::Completed(SlotComplete {
                        slot: 10,
                        parent_slot: 9,
                        merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
                    })
                );
            }
        }

        let (_, decoded) = window.take_slot(10).unwrap().unwrap();
        assert_eq!(decoded, entries);
        assert!(window.take_slot(10).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_shreds_are_not_appended_twice() {
        let dir = temp_dir();
        let (window, data, entries) = test_window_with_shreds(&dir, 11, 10, true, 0);

        assert_eq!(
            window.insert_payload(data[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        assert_eq!(
            window.insert_payload(data[0].payload()).unwrap(),
            InsertResult::Duplicate
        );
        for shred in data.iter().skip(1) {
            let _ = window.insert_payload(shred.payload()).unwrap();
        }

        let (_, decoded) = window.take_slot(11).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn completed_slot_rejects_late_data_and_ignores_post_completion_fec() {
        let dir = temp_dir();
        let (window, data, entries) = test_window_with_shreds(&dir, 11, 10, true, 0);
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }

        let last = data.last().unwrap();
        let last_index = last.index();
        let resident_bytes = window.resident_bytes();
        assert_eq!(window.peek_entries(11).unwrap(), Some(entries.clone()));
        // Agave checks index presence before the last-index guards.
        assert_eq!(
            window.insert_payload(last.payload()).unwrap(),
            InsertResult::Duplicate
        );

        let (_, tail_data, tail_coding, _) =
            build_shreds_with_coding(11, 10, false, last_index + 1);
        // Phase 1: a longer conflicting version beyond the completed
        // primary's boundary is RETAINED as a sibling candidate, not
        // dropped — the primary stays complete and untouchable.
        assert_eq!(
            window.insert_payload(tail_data[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        let stats = window.sibling_stats();
        assert_eq!(stats.slots, 1);
        assert_eq!(stats.shreds, 1);

        let tail_fec = layout::get_fec_set_index(tail_data[0].payload()).unwrap();
        // Coding-first and data-first use the same sibling set identity.
        assert_eq!(
            window.insert_payload(tail_coding[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        assert_eq!(window.sibling_stats().shreds, 2);
        // Model recovery that started while incomplete and returned after a
        // concurrent insertion completed the slot.
        window
            .inner
            .lock()
            .unwrap()
            .record_recovered(
                RecoveryTicket {
                    slot: 11,
                    fec_set_index: tail_fec,
                    set_root: tail_data[0].merkle_root().unwrap(),
                    sibling: None,
                    generation: next_generation(),
                    version_generation: next_generation(),
                },
                vec![tail_data[0].payload().to_vec()],
            )
            .unwrap();

        assert_eq!(window.resident_bytes(), resident_bytes);
        assert_eq!(window.complete_slots_above_root(), 1);
        assert_eq!(window.peek_entries(11).unwrap(), Some(entries.clone()));
        let (_, decoded) = window.take_slot(11).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_first_last_below_received_height() {
        let dir = temp_dir();
        let (window, ending_data, _) = test_window_with_shreds(&dir, 21, 20, true, 0);
        let last = ending_data.last().unwrap();
        let last_index = last.index();

        for shred in ending_data.iter().take(ending_data.len() - 1) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let (continuation, _) = Shredder::new(21, 20, 0, 0)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &[Entry::new(&Hash::default(), 1, Vec::new())],
                false,
                last.merkle_root().unwrap(),
                last_index + 1,
                last_index + 1,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        window.insert_payload(continuation[0].payload()).unwrap();
        let received_height = u64::from(last_index) + 2;

        assert!(matches!(
            window.insert_payload(last.payload()),
            Err(WindowError::LastIndexBelowReceived {
                slot: 21,
                index,
                received_height: received,
            }) if index == last_index && received == received_height
        ));
        {
            let inner = window.inner.lock().unwrap();
            let meta = inner.slots.get(&21).unwrap();
            assert_eq!(meta.last_index, None);
            assert_eq!(meta.received_height, received_height);
            assert!(!meta.is_complete());
        }
        let target = window
            .repair_targets(128, 16, 0, &[])
            .into_iter()
            .find(|target| target.slot == 21)
            .unwrap();
        assert_eq!(target.highest_request_index, Some(received_height));
        assert!(matches!(
            window.take_slot(21),
            Err(WindowError::IncompleteSlot { slot: 21 })
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn completion_requires_exact_consumed_height() {
        let dir = temp_dir();
        let (window, data, _) = test_window_with_shreds(&dir, 22, 21, true, 0);
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }

        let mut inner = window.inner.lock().unwrap();
        let meta = inner.slots.get_mut(&22).unwrap();
        let last_index = meta.last_index.unwrap();
        assert_eq!(meta.consumed, last_index + 1);
        assert!(meta.is_complete());
        meta.consumed = last_index;
        assert!(!meta.is_complete());
        meta.consumed = last_index + 2;
        assert!(!meta.is_complete());
        meta.last_index = None;
        assert!(!meta.is_complete());
        // Keep the equality non-wrapping even if an upstream index filter
        // regresses; Agave stores both sides as u64.
        meta.last_index = Some(u32::MAX);
        meta.consumed = 0;
        assert!(!meta.is_complete());
        drop(inner);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_out_of_bounds_data_and_coding_indexes() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(1024), 22).unwrap();
        let (_, data, coding, _) = build_shreds_with_coding(23, 22, true, 0);

        let mut data_payload = data[0].payload().to_vec();
        set_shred_index(&mut data_payload, MAX_DATA_SHREDS_PER_SLOT as u32);
        assert!(matches!(
            window.insert_payload(&data_payload),
            Err(WindowError::ShredIndexOutOfBounds {
                slot: 23,
                kind: "data",
                index,
                max_exclusive,
            }) if index == MAX_DATA_SHREDS_PER_SLOT as u32
                && max_exclusive == MAX_DATA_SHREDS_PER_SLOT as u32
        ));

        let mut coding_payload = coding[0].payload().to_vec();
        set_shred_index(&mut coding_payload, MAX_CODE_SHREDS_PER_SLOT as u32);
        assert!(matches!(
            window.insert_payload(&coding_payload),
            Err(WindowError::ShredIndexOutOfBounds {
                slot: 23,
                kind: "coding",
                index,
                max_exclusive,
            }) if index == MAX_CODE_SHREDS_PER_SLOT as u32
                && max_exclusive == MAX_CODE_SHREDS_PER_SLOT as u32
        ));
        assert!(!window.inner.lock().unwrap().slots.contains_key(&23));
        fs::remove_dir_all(dir).unwrap();
    }

    /// Build one block version of `slot`: distinct `seed` (entry content) and
    /// `chained` root produce a distinct set-0 merkle root from other versions.
    fn build_version(
        slot: Slot,
        parent: Slot,
        seed: u64,
        chained: Hash,
    ) -> (Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        let keypair = Keypair::new();
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), seed, Vec::new()),
            Entry::new(&Hash::default(), seed + 1, Vec::new()),
        ];
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            true,
            chained,
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        (data, coding, entries)
    }

    /// Build a block version of `slot` from an explicit entry list, shredding
    /// with `is_last_in_slot` on the final shred. One shared keypair +
    /// `chained` per test keeps byte-identical entry prefixes producing
    /// byte-identical shreds.
    fn build_from_entries(
        keypair: &Keypair,
        slot: Slot,
        parent: Slot,
        entries: &[Entry],
        chained: Hash,
    ) -> Vec<Shred> {
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let (data, _) = shredder.entries_to_merkle_shreds_for_tests(
            keypair,
            entries,
            true,
            chained,
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        data
    }

    fn build_chained_batches(
        keypair: &Keypair,
        slot: Slot,
        parent: Slot,
        batches: &[Vec<Entry>],
        mut chained: Hash,
    ) -> Vec<Shred> {
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let rs_cache = ReedSolomonCache::default();
        let mut data = Vec::new();
        let mut next_code = 0;
        for (index, entries) in batches.iter().enumerate() {
            let (batch, coding) = shredder.entries_to_merkle_shreds_for_tests(
                keypair,
                entries,
                index + 1 == batches.len(),
                chained,
                data.len() as u32,
                next_code,
                &rs_cache,
                &mut ProcessShredsStats::default(),
            );
            chained = batch.last().unwrap().merkle_root().unwrap();
            next_code = coding.last().unwrap().index() + 1;
            data.extend(batch);
        }
        data
    }

    /// Compare against native blockstore's production completed-range/component
    /// reader, rather than deriving expected ranges with BM's split loop.
    fn assert_native_entry_batches(dir: &Path, data: &[Shred], decoded: &CompletedSlotEntries) {
        use solana_entry::block_component::BlockComponent;
        use solana_ledger::blockstore::Blockstore;

        let native = Blockstore::open(dir).unwrap();
        native.insert_shreds(data.to_vec(), None, false).unwrap();
        let (components, ranges, full) = native
            .get_slot_components_with_shred_info(decoded.identity().slot, 0, false)
            .unwrap();
        assert!(full);
        assert_eq!(components.len(), decoded.ranges().len());
        assert_eq!(ranges.len(), decoded.ranges().len());
        let mut entry_offset = 0;
        let mut transaction_offset = 0;
        for (index, ((component, shreds), range)) in components
            .into_iter()
            .zip(ranges)
            .zip(decoded.ranges())
            .enumerate()
        {
            let BlockComponent::EntryBatch(entries) = component else {
                panic!("Tower fixture must contain only entry batches");
            };
            let next_entry = entry_offset + entries.len();
            let next_transaction = transaction_offset
                + entries
                    .iter()
                    .map(|entry| entry.transactions.len())
                    .sum::<usize>();
            assert_eq!(range.shreds, shreds);
            assert_eq!(range.entries, entry_offset..next_entry);
            assert_eq!(range.transactions, transaction_offset..next_transaction);
            assert_eq!(range.last_in_slot, index + 1 == decoded.ranges().len());
            assert_eq!(&decoded.entries()[range.entries.clone()], entries);
            entry_offset = next_entry;
            transaction_offset = next_transaction;
        }
        assert_eq!(entry_offset, decoded.entries().len());
    }

    #[test]
    fn completed_entry_batches_keep_native_offsets_and_owned_generation() {
        use solana_entry::entry::create_ticks;

        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let anchor = Hash::new_unique();
        let head = create_ticks(3, 1, Hash::new_unique());
        // Decoder fixtures need serializable transactions, not executable ones.
        let tx_entry = Entry {
            num_hashes: 1,
            hash: Hash::new_unique(),
            transactions: vec![Default::default(); 2],
        };
        let batches = vec![
            head,
            vec![
                tx_entry.clone(),
                create_ticks(1, 1, tx_entry.hash).remove(0),
            ],
            vec![tx_entry],
        ];
        let data = build_chained_batches(&keypair, 20, 19, &batches, anchor);
        let tag = data[0].merkle_root().unwrap();
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }
        let decoded = window.peek_slot_entry_batches(20, tag).unwrap().unwrap();
        assert_eq!(decoded.ranges().len(), 3);
        assert_eq!(decoded.ranges()[0].transactions, 0..0);
        assert_eq!(decoded.ranges()[1].transactions, 0..2);
        assert_eq!(decoded.ranges()[2].transactions, 2..4);
        let version = window.repair_version(20, tag).unwrap();
        assert_eq!(decoded.generation(), version.generation);
        assert_native_entry_batches(&dir.join("native"), &data, &decoded);

        // Simulate eviction/reinsertion of identical authenticated bytes. The
        // old owned input stays readable, but must not acquire the new generation.
        window.inner.lock().unwrap().slots.remove(&20).unwrap();
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }
        let replacement = window.peek_slot_entry_batches(20, tag).unwrap().unwrap();
        assert_eq!(replacement.identity(), decoded.identity());
        assert_ne!(replacement.generation(), decoded.generation());
        assert_ne!(window.repair_version(20, tag), Some(version));
        assert_eq!(replacement.ranges(), decoded.ranges());
        assert_eq!(decoded.entries(), batches.concat());
        assert_eq!(replacement.entries(), decoded.entries());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn peek_slot_version_follows_genuine_parent_child_grandchild_block_ids() {
        use solana_entry::entry::create_ticks;

        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let mut parent_block_id = Hash::new_unique(); // Explicit outer fixture anchor.
        let mut poh = Hash::new_unique();
        let mut expected = Vec::new();
        for (slot, parent) in [(20, 19), (22, 20), (25, 22)] {
            let entries = create_ticks(2_000, 1, poh);
            poh = entries.last().unwrap().hash;
            let (data, coding) = Shredder::new(slot, parent, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &keypair,
                    &entries,
                    true,
                    parent_block_id,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                );
            let tag = data[0].merkle_root().unwrap();
            assert!(data.last().unwrap().last_in_slot());
            let block_id = data.last().unwrap().merkle_root().unwrap();
            assert_ne!(
                tag, block_id,
                "multi-FEC fixtures distinguish tag from block ID"
            );
            assert_eq!(data[0].chained_merkle_root().unwrap(), parent_block_id);
            assert!(window.peek_slot_version(slot, tag).unwrap().is_none());
            window.insert_payload(data[0].payload()).unwrap();
            assert!(matches!(
                window.peek_slot_version(slot, tag),
                Err(WindowError::IncompleteSlot { .. })
            ));
            for shred in data[1..].iter().rev() {
                // Lose the final member of each FEC set, including LAST.
                if (shred.index() + 1).is_multiple_of(DATA_SHREDS_PER_FEC_BLOCK as u32) {
                    continue;
                }
                window.insert_payload(shred.payload()).unwrap();
            }
            assert!(window.completed_versions(slot).is_empty());
            let recovered = window.recovered_total();
            for shred in &coding {
                window.insert_payload(shred.payload()).unwrap();
            }
            assert_eq!(
                window.recovered_total() - recovered,
                (data.len() / DATA_SHREDS_PER_FEC_BLOCK) as u64,
            );
            let metadata = CompletedSlotVersion {
                slot,
                version_tag: tag,
                parent_slot: parent,
                parent_block_id,
                block_id,
            };
            for _ in 0..2 {
                assert_eq!(
                    window.peek_slot_version(slot, tag).unwrap(),
                    Some((metadata, entries.clone()))
                );
                assert_eq!(window.completed_versions(slot), vec![tag]);
            }
            parent_block_id = block_id;
            expected.push((metadata, entries));
        }
        for (metadata, entries) in expected {
            assert_eq!(
                window.take_slot(metadata.slot).unwrap(),
                Some((metadata.parent_slot, entries))
            );
            assert!(
                window
                    .peek_slot_version(metadata.slot, metadata.version_tag)
                    .unwrap()
                    .is_none()
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn peek_slot_version_distinguishes_parent_blocks_at_the_same_slot_without_consuming() {
        use solana_entry::entry::create_ticks;

        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let anchor = Hash::new_unique();
        let mut versions = Vec::new();
        for _ in 0..2 {
            let parent_entries = create_ticks(8, 1, Hash::new_unique());
            let parent = build_from_entries(&keypair, 20, 19, &parent_entries, anchor);
            let parent_block_id = parent.last().unwrap().merkle_root().unwrap();
            let entries = create_ticks(8, 1, parent_entries.last().unwrap().hash);
            let data = build_from_entries(&keypair, 21, 20, &entries, parent_block_id);
            for shred in &data {
                window.insert_payload(shred.payload()).unwrap();
            }
            versions.push((
                CompletedSlotVersion {
                    slot: 21,
                    version_tag: data[0].merkle_root().unwrap(),
                    parent_slot: 20,
                    parent_block_id,
                    block_id: data.last().unwrap().merkle_root().unwrap(),
                },
                entries,
            ));
        }
        assert_ne!(versions[0].0.parent_block_id, versions[1].0.parent_block_id);
        let tags: Vec<_> = versions.iter().map(|(meta, _)| meta.version_tag).collect();
        let stats = window.sibling_stats();
        let bytes = window.resident_bytes();
        for _ in 0..2 {
            for (metadata, entries) in &versions {
                assert_eq!(
                    window.peek_slot_version(21, metadata.version_tag).unwrap(),
                    Some((*metadata, entries.clone()))
                );
            }
            assert_eq!(window.completed_versions(21), tags);
            assert_eq!(window.sibling_stats(), stats);
            assert_eq!(window.resident_bytes(), bytes);
        }
        assert!(
            window
                .peek_slot_version(21, Hash::new_unique())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            window.take_slot(21).unwrap(),
            Some((20, versions[0].1.clone()))
        );
        assert_eq!(
            window.take_slot_version(21, tags[1]).unwrap(),
            Some((20, versions[1].1.clone()))
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn peek_slot_version_head_sharing_uses_actual_flags_in_ram_and_on_disk() {
        use solana_entry::entry::create_ticks;

        let keypair = Keypair::new();
        let anchor = Hash::new_unique();
        let head = create_ticks(8, 1, Hash::new_unique());
        let middle = create_ticks(8, 1, head.last().unwrap().hash);
        let end = create_ticks(8, 1, middle.last().unwrap().hash);
        let a_batches = [head.clone(), middle, end];
        let b_batches = [
            head.clone(),
            create_ticks(2_000, 1, head.last().unwrap().hash),
        ];
        let a = build_chained_batches(&keypair, 20, 19, &a_batches, anchor);
        let b = build_chained_batches(&keypair, 20, 19, &b_batches, anchor);
        let floor = DATA_SHREDS_PER_FEC_BLOCK;
        assert_eq!(&a[..floor], &b[..floor]);
        assert!(a[2 * floor - 1].data_complete());
        assert!(
            !b[2 * floor - 1].data_complete(),
            "primary boundary lies inside sibling data"
        );
        let a_tag = a[0].merkle_root().unwrap();
        let b_tag = b[floor].merkle_root().unwrap();
        assert_ne!(b_tag, b.last().unwrap().merkle_root().unwrap());

        for config in [
            ram_only(8192),
            WindowConfig {
                ram_slots: 0,
                ram_bytes: 1,
            },
        ] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, config, 19).unwrap();
            for shred in a.iter().chain(&b) {
                window.insert_payload(shred.payload()).unwrap();
            }
            assert_eq!(window.completed_versions(20), vec![a_tag, b_tag]);
            assert_eq!(window.disk_bytes() > 0, config.ram_bytes != 0);
            let disk_bytes = window.disk_bytes();
            let resident_bytes = window.resident_bytes();
            let stats = window.sibling_stats();
            for (name, data, tag) in [("native-a", &a, a_tag), ("native-b", &b, b_tag)] {
                let decoded = window.peek_slot_entry_batches(20, tag).unwrap().unwrap();
                assert_native_entry_batches(&dir.join(name), data, &decoded);
                assert_eq!(
                    decoded.generation(),
                    window.repair_version(20, tag).unwrap().generation,
                );
            }
            for _ in 0..2 {
                for (data, batches, tag) in [
                    (&a, a_batches.as_slice(), a_tag),
                    (&b, b_batches.as_slice(), b_tag),
                ] {
                    assert_eq!(
                        window.peek_slot_version(20, tag).unwrap(),
                        Some((
                            CompletedSlotVersion {
                                slot: 20,
                                version_tag: tag,
                                parent_slot: 19,
                                parent_block_id: anchor,
                                block_id: data.last().unwrap().merkle_root().unwrap(),
                            },
                            batches.iter().flatten().cloned().collect(),
                        ))
                    );
                }
                assert_eq!(window.disk_bytes(), disk_bytes);
                assert_eq!(window.resident_bytes(), resident_bytes);
                assert_eq!(window.sibling_stats(), stats);
            }
            assert_eq!(window.prefetch_faults_total(), 0);
            assert_eq!(
                window.take_slot(20).unwrap(),
                Some((19, a_batches.iter().flatten().cloned().collect()))
            );
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn peek_slot_version_refuses_genuine_but_mischained_fec_sets() {
        use solana_entry::entry::create_ticks;

        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let anchor = Hash::new_unique();
        let a = build_from_entries(
            &keypair,
            20,
            19,
            &create_ticks(2_000, 1, Hash::new_unique()),
            anchor,
        );
        let b = build_from_entries(
            &keypair,
            20,
            19,
            &create_ticks(2_000, 1, Hash::new_unique()),
            anchor,
        );
        let floor = DATA_SHREDS_PER_FEC_BLOCK;
        let tag = a[0].merkle_root().unwrap();
        for shred in a[..floor].iter().chain(&b[floor..]) {
            assert!(shred.verify(&keypair.pubkey()));
            window.insert_payload(shred.payload()).unwrap();
        }
        assert!(window.completed_versions(20).is_empty());
        assert!(matches!(
            window.take_slot(20),
            Err(WindowError::IncompleteSlot { .. })
        ));
        // Corrupt cached state must not bypass the take-time chain check either.
        {
            let mut inner = window.inner.lock().unwrap();
            let meta = inner.slots.get_mut(&20).unwrap();
            meta.store = SlotStore::Resident(
                a[..floor]
                    .iter()
                    .chain(&b[floor..])
                    .map(|s| (s.index(), s.payload().to_vec()))
                    .collect(),
            );
            meta.last_index = Some(b.last().unwrap().index());
            meta.consumed = b.len() as u32;
        }
        for _ in 0..2 {
            assert!(matches!(
                window.peek_slot_version(20, tag),
                Err(WindowError::InvalidSlotVersion {
                    reason: "consecutive FEC sets do not chain",
                    ..
                })
            ));
            assert!(matches!(
                window.take_slot(20),
                Err(WindowError::InvalidSlotVersion { .. })
            ));
        }
        assert_eq!(window.completed_versions(20), vec![tag]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn non_fixed_coding_is_refused_before_primary_or_sibling_recovery() {
        for filter_recovered in [None, Some(false), Some(true)] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
            if let Some(discard_unexpected_data_complete) = filter_recovered {
                let filter = crate::prefilter::ShredFilterState::new(0);
                filter.set_root(19);
                filter.set_admission_rules(
                    0,
                    crate::prefilter::ShredAdmissionRules {
                        discard_unexpected_data_complete,
                        ..Default::default()
                    },
                );
                window.set_filter_state(filter);
            }
            let versions = [
                build_version(20, 19, 100, Hash::new_unique()),
                build_version(20, 19, 200, Hash::new_unique()),
            ];
            for (data, _, _) in &versions {
                window.insert_payload(data[0].payload()).unwrap();
            }
            let resident_bytes = window.resident_bytes();
            let sibling_bytes = window.sibling_stats().bytes;
            for (_, coding, _) in &versions {
                // CodingShredHeader's two u16 counts follow the 83-byte common
                // header. Like the pin's filter tests, mutate wire counts to
                // prove refusal at admission, before signature/recovery work.
                for offset in [83, 85] {
                    for count in [0u16, 16, 31, 33, u16::MAX] {
                        let mut payload = coding[0].payload().to_vec();
                        payload[offset..offset + 2].copy_from_slice(&count.to_le_bytes());
                        assert!(matches!(
                            window.insert_payload(&payload),
                            Err(WindowError::InvalidShred("non-fixed erasure config"))
                        ));
                    }
                }
            }
            assert_eq!(window.resident_bytes(), resident_bytes);
            assert_eq!(window.sibling_stats().bytes, sibling_bytes);
            assert_eq!(window.recovered_total(), 0);
            assert!(window.completed_versions(20).is_empty());

            // The rejected headers must not poison either version's batch.
            // One data + 30 coding inputs is insufficient; a duplicate cannot
            // supply the 32nd shard. The next distinct coding input recovers
            // exactly the other 31 data shreds, never the other version's bytes.
            for (n, (data, coding, entries)) in versions.iter().enumerate() {
                for shred in &coding[..30] {
                    window.insert_payload(shred.payload()).unwrap();
                }
                assert_eq!(window.recovered_total(), n as u64 * 31);
                assert_eq!(
                    window.insert_payload(coding[0].payload()).unwrap(),
                    InsertResult::Duplicate
                );
                assert_eq!(window.recovered_total(), n as u64 * 31);
                window.insert_payload(coding[30].payload()).unwrap();
                assert_eq!(window.recovered_total(), (n as u64 + 1) * 31);
                let tag = data[0].merkle_root().unwrap();
                assert_eq!(
                    window.peek_slot_version(20, tag).unwrap().unwrap().1,
                    *entries
                );
            }
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn raw_repair_harness_adapter_validates_and_completes_data_only() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (data, coding, entries) = build_version(20, 19, 100, Hash::new_unique());
        for payload in [coding[0].payload().as_ref(), &data[0].payload()[..82]] {
            assert_eq!(
                window.insert_repair_payload(payload).unwrap(),
                InsertResult::Ignored
            );
        }
        assert!(!window.inner.lock().unwrap().slots.contains_key(&20));
        assert_eq!(
            window.insert_repair_payload(data[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        assert_eq!(
            window.insert_repair_payload(data[0].payload()).unwrap(),
            InsertResult::Duplicate
        );
        let mut completed = None;
        for shred in &data[1..] {
            if let InsertResult::Completed(value) =
                window.insert_repair_payload(shred.payload()).unwrap()
            {
                assert!(completed.replace(value).is_none());
            }
        }
        assert_eq!(
            completed,
            Some(SlotComplete {
                slot: 20,
                parent_slot: 19,
                merkle_root: data[0].merkle_root().unwrap(),
            })
        );
        assert_eq!(window.recovered_total(), 0);
        assert_eq!(window.take_slot(20).unwrap().unwrap().1, entries);
        window.prune_below(20).unwrap();
        assert_eq!(
            window.insert_repair_payload(data[0].payload()).unwrap(),
            InsertResult::Ignored
        );
        assert!(!window.inner.lock().unwrap().slots.contains_key(&20));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn admission_and_take_refuse_signed_non_fixed_fec_layouts() {
        use solana_entry::entry::create_ticks;
        use solana_ledger::shred::{
            SIZE_OF_DATA_SHRED_HEADERS, ShredData,
            merkle_tree::{MerkleTree, SIZE_OF_MERKLE_PROOF_ENTRY, get_proof_size},
        };
        use solana_sha256_hasher::hashv;
        use solana_signature::SIGNATURE_BYTES;

        let keypair = Keypair::new();
        let parent_entries = create_ticks(8, 1, Hash::new_unique());
        let parent = build_from_entries(&keypair, 19, 18, &parent_entries, Hash::new_unique());
        let parent_id = parent.last().unwrap().merkle_root().unwrap();
        let (_, template, _) = build_shreds(20, 19, false, 0);
        let width = DATA_SHREDS_PER_FEC_BLOCK;
        let mut accepted = Vec::new();
        for (name, lengths) in [
            ("short terminal set", vec![width, width - 1]),
            ("misaligned base", vec![1, width, width - 1]),
            ("missing member before next set", vec![width - 1, width + 1]),
            ("extra member before next set", vec![width + 1, width - 1]),
        ] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 18).unwrap();
            let mut chained = parent_id;
            let mut poh = parent_entries.last().unwrap().hash;
            let mut base = 0u32;
            let mut data = Vec::new();
            let mut entries = Vec::new();
            for (set, &count) in lengths.iter().enumerate() {
                let batch_entries = create_ticks(1, 1, poh);
                poh = batch_entries.last().unwrap().hash;
                let serialized = wincode::serialize(&batch_entries).unwrap();
                entries.extend(batch_entries);
                let proof_size = get_proof_size(count);
                let chain_offset =
                    SIZE_OF_DATA_SHRED_HEADERS + ShredData::capacity(proof_size, false).unwrap();
                let proof_offset = chain_offset + std::mem::size_of::<Hash>();
                // Signed, Merkle-valid data-only sets of deliberately invalid
                // lengths. Rebuild proofs, not just headers on signed shreds.
                // Layout/hash domain: Agave 3e51643 shred.rs:249-279 and
                // shred/merkle.rs:337-356,662-666. No coding/recovery claim.
                let mut payloads = Vec::new();
                for position in 0..count {
                    let mut payload = template[0].payload().to_vec();
                    payload[SIGNATURE_BYTES] = (payload[SIGNATURE_BYTES] & 0xf0) | proof_size;
                    set_shred_index(&mut payload, base + position as u32);
                    payload[79..83].copy_from_slice(&base.to_le_bytes());
                    let flags = if position + 1 != count {
                        ShredFlags::empty()
                    } else if set + 1 == lengths.len() {
                        ShredFlags::LAST_SHRED_IN_SLOT
                    } else {
                        ShredFlags::DATA_COMPLETE_SHRED
                    };
                    payload[85] = flags.bits();
                    let bytes = if position == 0 {
                        serialized.as_slice()
                    } else {
                        &[]
                    };
                    let size = SIZE_OF_DATA_SHRED_HEADERS + bytes.len();
                    payload[86..88].copy_from_slice(&(size as u16).to_le_bytes());
                    payload[SIZE_OF_DATA_SHRED_HEADERS..].fill(0);
                    payload[SIZE_OF_DATA_SHRED_HEADERS..size].copy_from_slice(bytes);
                    payload[chain_offset..proof_offset].copy_from_slice(chained.as_ref());
                    payloads.push(payload);
                }
                let tree = MerkleTree::try_new_with_len(
                    payloads.iter().map(|payload| {
                        Ok(hashv(&[
                            b"\x00SOLANA_MERKLE_SHREDS_LEAF",
                            &payload[SIGNATURE_BYTES..proof_offset],
                        ]))
                    }),
                    count,
                )
                .unwrap();
                let signature = keypair.sign_message(tree.root().as_ref());
                for (position, mut payload) in payloads.into_iter().enumerate() {
                    payload[..SIGNATURE_BYTES].copy_from_slice(signature.as_ref());
                    for (level, proof) in tree.make_merkle_proof(position, count).enumerate() {
                        let offset = proof_offset + level * SIZE_OF_MERKLE_PROOF_ENTRY;
                        payload[offset..offset + SIZE_OF_MERKLE_PROOF_ENTRY]
                            .copy_from_slice(proof.unwrap());
                    }
                    let shred = Shred::new_from_serialized_shred(payload).unwrap();
                    shred.sanitize().unwrap();
                    assert!(shred.verify(&keypair.pubkey()), "{name}");
                    assert_eq!(shred.merkle_root().unwrap(), *tree.root());
                    assert_eq!(shred.chained_merkle_root().unwrap(), chained);
                    data.push(shred);
                }
                chained = *tree.root();
                base += count as u32;
            }
            assert!(
                data.iter()
                    .any(|s| window.insert_payload(s.payload()).is_err()),
                "{name}"
            );
            assert!(window.completed_versions(20).is_empty());
            let tag = data[0].merkle_root().unwrap();
            // Force the old unsafe completion shape to exercise independent take validation.
            {
                let mut inner = window.inner.lock().unwrap();
                let meta = inner.ensure_slot(20);
                meta.store = SlotStore::Resident(
                    data.iter()
                        .map(|s| (s.index(), s.payload().to_vec()))
                        .collect(),
                );
                meta.set_roots.insert(0, tag);
                meta.parent_slot = Some(19);
                meta.last_index = Some(data.last().unwrap().index());
                meta.consumed = data.len() as u32;
            }
            assert_eq!(window.completed_versions(20), vec![tag]);
            let bytes = window.resident_bytes();
            let result = window.peek_slot_version(20, tag);
            let expected_reason = if name == "short terminal set" {
                "LAST data index is not fixed-FEC aligned"
            } else {
                "shred violates pinned fixed-FEC layout"
            };
            if !matches!(result, Err(WindowError::InvalidShred(reason)) if reason == expected_reason)
            {
                accepted.push((
                    name,
                    result.map(|value| value.map(|(metadata, _)| metadata)),
                ));
            }
            assert_eq!(window.completed_versions(20), vec![tag]);
            assert_eq!(window.resident_bytes(), bytes);
            assert!(matches!(
                window.take_slot(20),
                Err(WindowError::InvalidShred(_))
            ));
            assert_eq!(window.completed_versions(20), vec![tag]);
            fs::remove_dir_all(dir).unwrap();
        }
        assert!(
            accepted.is_empty(),
            "strict peek accepted signed non-fixed layouts: {accepted:?}"
        );
    }

    #[test]
    fn peek_slot_version_refuses_ambiguous_tags() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a, _, _) = build_version(20, 19, 100, Hash::new_unique());
        let (b, _, _) = build_version(20, 19, 200, Hash::new_unique());
        for shred in a.iter().chain(&b) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let a_tag = a[0].merkle_root().unwrap();
        let b_tag = b[0].merkle_root().unwrap();
        {
            let mut inner = window.inner.lock().unwrap();
            inner.slots.get_mut(&20).unwrap().siblings[0].root = a_tag;
        }
        assert!(matches!(
            window.peek_slot_version(20, a_tag),
            Err(WindowError::AmbiguousSlotVersion { .. })
        ));
        {
            let mut inner = window.inner.lock().unwrap();
            let siblings = &mut inner.slots.get_mut(&20).unwrap().siblings;
            siblings[0].root = b_tag;
            siblings.push(SiblingVersion::new(b_tag, Some(19), 0));
        }
        assert!(matches!(
            window.peek_slot_version(20, b_tag),
            Err(WindowError::AmbiguousSlotVersion { .. })
        ));
        assert!(window.peek_slot_version(20, a_tag).unwrap().is_some());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn peek_slot_version_revalidates_payload_despite_cached_completion() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a, _, entries) = build_version(20, 19, 100, Hash::new_unique());
        let (b, _, _) = build_version(20, 19, 200, Hash::new_unique());
        let (foreign_parent, _, _) = build_version(20, 18, 100, Hash::new_unique());
        let (_, unfinished, _) = build_shreds(20, 19, false, 0);
        for shred in &a {
            window.insert_payload(shred.payload()).unwrap();
        }
        let tag = a[0].merkle_root().unwrap();
        let last = a.last().unwrap().index();
        let original: Vec<_> = a.iter().map(|shred| shred.payload().to_vec()).collect();
        let mut cases = Vec::new();
        let mut payloads = original.clone();
        payloads.remove(1);
        cases.push(("gap", payloads, last));
        let mut payloads = original.clone();
        payloads[1] = payloads[0].clone();
        cases.push(("duplicate index", payloads, last));
        let mut payloads = original.clone();
        payloads[1] = b[1].payload().to_vec();
        cases.push(("mixed FEC roots", payloads, last));
        let mut payloads = original.clone();
        payloads[1] = foreign_parent[1].payload().to_vec();
        cases.push(("parent disagreement", payloads, last));
        let mut payloads = original.clone();
        payloads[1].truncate(8);
        cases.push(("malformed typed shred", payloads, last));
        cases.push((
            "no LAST",
            unfinished
                .iter()
                .map(|shred| shred.payload().to_vec())
                .collect(),
            last,
        ));
        let (tail, _) = Shredder::new(20, 19, 0, 0)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &entries,
                true,
                a.last().unwrap().merkle_root().unwrap(),
                last + 1,
                last + 1,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let mut payloads = original.clone();
        payloads.extend(tail.iter().map(|shred| shred.payload().to_vec()));
        cases.push(("two LAST flags", payloads, tail.last().unwrap().index()));

        for (name, payloads, last_index) in cases {
            {
                let mut inner = window.inner.lock().unwrap();
                let meta = inner.slots.get_mut(&20).unwrap();
                meta.store = SlotStore::Resident(
                    payloads
                        .into_iter()
                        .enumerate()
                        .map(|(i, p)| (i as u32, p))
                        .collect(),
                );
                meta.last_index = Some(last_index);
                meta.consumed = last_index + 1;
            }
            let error = window.peek_slot_version(20, tag).unwrap_err();
            assert!(
                matches!(
                    error,
                    WindowError::InvalidSlotVersion { .. }
                        | WindowError::ConflictingParentSlots { .. }
                        | WindowError::Shred(_)
                        | WindowError::InvalidShred(_)
                ),
                "{name}: {error}"
            );
            assert_eq!(
                window.peek_slot_version(20, tag).unwrap_err().to_string(),
                error.to_string(),
                "{name}"
            );
            assert_eq!(window.completed_versions(20), vec![tag], "{name}");
        }
        {
            let mut inner = window.inner.lock().unwrap();
            let meta = inner.slots.get_mut(&20).unwrap();
            meta.store = SlotStore::Resident(
                original
                    .into_iter()
                    .enumerate()
                    .map(|(i, p)| (i as u32, p))
                    .collect(),
            );
            meta.last_index = Some(last);
            meta.consumed = last + 1;
            meta.set_roots.insert(0, Hash::new_unique());
        }
        let stale_tag = window.completed_versions(20)[0];
        assert!(matches!(
            window.peek_slot_version(20, stale_tag),
            Err(WindowError::InvalidSlotVersion {
                reason: "version tag does not match selected payload",
                ..
            })
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    /// Build N entry lists sharing one head: `head` entries byte-identical in
    /// every version, then per-version tails of EQUAL length. Equal total
    /// counts keep the wincode length prefix (part of the serialized byte
    /// stream) identical, so every shred below the first divergent tail byte
    /// is byte-identical across versions — the head-sharing shape.
    fn entries_with_shared_head(head: &[Entry], tail_seed: u64, tail_len: usize) -> Vec<Entry> {
        let mut entries = head.to_vec();
        for i in 0..tail_len {
            entries.push(Entry::new(
                &Hash::default(),
                tail_seed + i as u64,
                Vec::new(),
            ));
        }
        entries
    }

    /// The shred index of the first payload byte that differs between two
    /// versions, rounded down to its FEC-set base — the divergence floor a
    /// head-sharing sibling records as `first_index`.
    fn first_divergent_set(a: &[Shred], b: &[Shred]) -> u32 {
        assert_eq!(
            a.len(),
            b.len(),
            "head-sharing pair builds equal-length versions"
        );
        let index = a
            .iter()
            .zip(b)
            .position(|(x, y)| x.payload() != y.payload())
            .expect("versions must diverge");
        layout::get_fec_set_index(a[index].payload())
            .expect("divergent shred carries a fec set index")
    }

    #[test]
    fn head_sharing_sibling_completes_signals_and_takes_per_version() {
        // Phase 2 head-sharing: a version divergent at a later FEC set (its
        // head bytes identical to the primary's) completes over the primary's
        // contiguous head once the chained merkle root verifies, publishes
        // its own completion signal alongside the complete primary, and
        // `take_slot_version` assembles head + tail into the full version
        // while the primary stays intact for its own take.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let chained = Hash::default();

        // A large shared head (several FEC sets) plus equal-length divergent
        // tails: every shred below the divergence set is byte-identical.
        let head: Vec<Entry> = (0..1_400)
            .map(|i| Entry::new(&Hash::default(), 1 + i as u64, Vec::new()))
            .collect();
        let a_entries = entries_with_shared_head(&head, 2_000, 600);
        let b_entries = entries_with_shared_head(&head, 3_000, 600);
        let a_data = build_from_entries(&keypair, 20, 19, &a_entries, chained);
        let b_data = build_from_entries(&keypair, 20, 19, &b_entries, chained);
        let first_index = first_divergent_set(&a_data, &b_data);
        assert!(
            first_index > 0,
            "the shared head must span at least one full FEC set"
        );

        let a_root = layout::get_merkle_root(a_data[0].payload()).unwrap();
        let mut primary_completion = None;
        for shred in &a_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                primary_completion = Some(c);
            }
        }
        let primary_completion = primary_completion.expect("primary version completes");
        assert_eq!(primary_completion.merkle_root, a_root);

        // The conflicting version arrives in full: every shred below the
        // divergence set dedupes into the primary (byte-identical), the
        // divergent tail routes to one sibling (later sets chain onto the
        // version's earlier sets), and it completes over the shared head.
        assert_eq!(
            window
                .insert_payload(b_data[first_index as usize - 1].payload())
                .unwrap(),
            InsertResult::Duplicate,
            "below the divergence floor the shared head dedupes"
        );
        let b_tag = layout::get_merkle_root(b_data[first_index as usize].payload()).unwrap();
        let mut sibling_completion = None;
        for shred in &b_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                sibling_completion = Some(c);
            }
        }
        let sibling_completion =
            sibling_completion.expect("head-sharing sibling completes over the primary's head");
        assert_eq!(sibling_completion.slot, 20);
        assert_eq!(sibling_completion.parent_slot, 19);
        assert_eq!(sibling_completion.merkle_root, b_tag);
        let stats = window.sibling_stats();
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 0, "complete primary is never displaced");

        // Both versions are enumerated and independently take-able; the
        // assembled long version decodes to exactly B's entries.
        let mut versions = window.completed_versions(20);
        versions.sort();
        let mut expected = vec![a_root, b_tag];
        expected.sort();
        assert_eq!(versions, expected);
        let (parent, decoded) = window.take_slot_version(20, b_tag).unwrap().unwrap();
        assert_eq!(parent, 19);
        assert_eq!(decoded, b_entries);
        // Taking the sibling left the primary untouched.
        assert_eq!(window.completed_versions(20), vec![a_root]);
        let (_, primary_decoded) = window.take_slot_version(20, a_root).unwrap().unwrap();
        assert_eq!(primary_decoded, a_entries);
        // Both consumed: the slot is gone and unknown roots report absent.
        assert!(window.take_slot_version(20, a_root).unwrap().is_none());
        assert!(
            window
                .take_slot_version(20, Hash::new_unique())
                .unwrap()
                .is_none()
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn head_sharing_sibling_with_foreign_head_never_completes() {
        // Identity floor: a divergent tail whose chained merkle root does NOT
        // match the primary's previous set belongs to a different block's
        // head — it can never assemble over the primary's head and stays
        // retained as evidence, uncompletable.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let chained = Hash::default();

        let head: Vec<Entry> = (0..1_400)
            .map(|i| Entry::new(&Hash::default(), 1 + i as u64, Vec::new()))
            .collect();
        let a_entries = entries_with_shared_head(&head, 2_000, 600);
        // A completely foreign version: different bytes from entry 0, same
        // total entry count.
        let c_entries: Vec<Entry> = (0..2_000)
            .map(|i| Entry::new(&Hash::default(), 4_000 + i as u64, Vec::new()))
            .collect();
        let a_data = build_from_entries(&keypair, 20, 19, &a_entries, chained);
        let c_data = build_from_entries(&keypair, 20, 19, &c_entries, chained);
        let first_index = first_divergent_set(&a_data, &c_data);
        assert_eq!(first_index, 0, "a foreign head diverges at set 0");
        for shred in &a_data {
            window.insert_payload(shred.payload()).unwrap();
        }
        let a_root = layout::get_merkle_root(a_data[0].payload()).unwrap();

        // Feed only the foreign version's sets at/above the depth where a
        // head-sharing sibling WOULD sit (the set-1 boundary): the chained
        // root of that set chains onto the foreign head, not the primary's.
        let depth = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let mut completion = None;
        for shred in &c_data {
            let fec = layout::get_fec_set_index(shred.payload()).unwrap();
            if fec >= depth
                && let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap()
            {
                completion = Some(c);
            }
        }
        assert!(
            completion.is_none(),
            "a foreign-head tail must never complete over the primary's head"
        );
        assert_eq!(window.completed_versions(20), vec![a_root]);
        let stats = window.sibling_stats();
        assert!(stats.shreds > 0, "the foreign tail is retained as evidence");
        assert_eq!(stats.completions, 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn head_sharing_sibling_promotes_over_stalled_primary() {
        // P0-7 head-sharing rescue: the primary stalls in its own divergent
        // tail while the shared head is complete; the conflicting later-set
        // version completes over that head and is PROMOTED, so the
        // single-fork `take_slot` serves the assembled full version.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let chained = Hash::default();

        let head: Vec<Entry> = (0..1_400)
            .map(|i| Entry::new(&Hash::default(), 1 + i as u64, Vec::new()))
            .collect();
        let a_entries = entries_with_shared_head(&head, 2_000, 600);
        let b_entries = entries_with_shared_head(&head, 3_000, 600);
        let a_data = build_from_entries(&keypair, 20, 19, &a_entries, chained);
        let b_data = build_from_entries(&keypair, 20, 19, &b_entries, chained);
        let first_index = first_divergent_set(&a_data, &b_data) as usize;
        assert!(first_index > 0);

        // Poisoned primary: two interior holes inside its own divergent
        // tail (LAST still establishes the boundary, so it can never
        // complete on its own; the shared head stays contiguous).
        assert!(
            a_data.len() >= first_index + 16,
            "the divergent tail must be deep enough for the holes"
        );
        let drop1 = first_index + 5;
        let drop2 = first_index + 9;
        for (i, shred) in a_data.iter().enumerate() {
            if i != drop1 && i != drop2 {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        assert!(
            !window
                .inner
                .lock()
                .unwrap()
                .slots
                .get(&20)
                .unwrap()
                .is_complete()
        );
        let head_root = a_data[0].merkle_root().unwrap();
        let old_repair_version = window.repair_version(20, head_root).unwrap();

        // The conflicting version arrives in full: shared-head shreds dedupe
        // into the primary (both holes sit in the divergent tail, so they
        // stay holes), the tail routes to the sibling, completes over the
        // shared head, and — the primary being stalled — is promoted.
        let mut completion = None;
        for shred in &b_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        let completion = completion.expect("head-sharing sibling completes and is promoted");
        // The promoted completion identifies the assembled version by its
        // first FEC set — the SHARED head root (identical in both versions;
        // the divergence tag was consumed by the promotion).
        let head_root = layout::get_merkle_root(a_data[0].payload()).unwrap();
        assert_eq!(completion.merkle_root, head_root);
        assert_eq!(window.completed_versions(20), vec![head_root]);
        let stats = window.sibling_stats();
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 1);
        assert_ne!(
            window.repair_version(20, head_root),
            Some(old_repair_version)
        );
        // A late HSF publication must not rebind the old set-0 tag to B, even
        // though B has the same head root. The generation is part of selection.
        window.set_repair_selection(RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            versions: BTreeMap::from([(20, old_repair_version)]),
            invalid_versions: BTreeSet::new(),
            duplicate_repairs: BTreeMap::new(),
        });
        assert_eq!(
            window.insert_repair_payload(b_data[0].payload()).unwrap(),
            InsertResult::Ignored
        );

        let (parent, decoded) = window.take_slot(20).unwrap().unwrap();
        assert_eq!(parent, 19);
        assert_eq!(
            decoded, b_entries,
            "promotion serves the assembled full version"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn conflicting_version_completes_promotes_over_stalled_primary_and_takes() {
        // P0-7/P0-10 core: a short/poisoned primary version (LAST establishes
        // a boundary its own data never fills) no longer strands the slot —
        // the conflicting full version is retained as a sibling, completes,
        // and is promoted so `take_slot` serves it.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a_data, _, _) = build_version(20, 19, 100, Hash::new_unique());
        let (b_data, _, b_entries) = build_version(20, 19, 200, Hash::new_unique());
        let b_root = layout::get_merkle_root(b_data[0].payload()).unwrap();

        // Poisoned primary: every A shred EXCEPT one middle index, including
        // the LAST-carrying final shred, so `last_index` is established but
        // the primary can never complete.
        let drop_at = a_data.len() / 2;
        for (i, shred) in a_data.iter().enumerate() {
            if i != drop_at {
                assert!(matches!(
                    window.insert_payload(shred.payload()).unwrap(),
                    InsertResult::Inserted | InsertResult::Duplicate
                ));
            }
        }
        assert!(
            !window
                .inner
                .lock()
                .unwrap()
                .slots
                .get(&20)
                .unwrap()
                .is_complete()
        );

        // The conflicting version arrives in full: every shred diverges at
        // set 0, routes to the sibling bucket, completes, and — the primary
        // being stalled — is promoted into the primary accumulation.
        let mut completion = None;
        for shred in &b_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        let completion = completion.expect("sibling version completes and is promoted");
        assert_eq!(
            completion,
            SlotComplete {
                slot: 20,
                parent_slot: 19,
                merkle_root: b_root,
            }
        );
        let stats = window.sibling_stats();
        assert_eq!(stats.slots, 1);
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 1);

        // The promoted version is take-able and decodes to B's entries.
        let (parent, decoded) = window.take_slot(20).unwrap().unwrap();
        assert_eq!(parent, 19);
        assert_eq!(decoded, b_entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn conflicting_version_retained_after_primary_complete() {
        // No first-wins drop: with the primary already complete, the
        // conflicting version's shreds are retained as bounded evidence, its
        // completion publishes its own signal (per-version evidence for the
        // feed), and the primary is never displaced.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 29).unwrap();
        let (a_data, _, a_entries) = build_version(30, 29, 100, Hash::new_unique());
        let (b_data, b_coding, _) = build_version(30, 29, 200, Hash::new_unique());

        for shred in &a_data {
            window.insert_payload(shred.payload()).unwrap();
        }
        assert_eq!(window.complete_slots_above_root(), 1);
        assert_eq!(window.sibling_stats().slots, 0);

        // B's data shreds: retained (sibling), never mixed into the primary.
        let a_root = layout::get_merkle_root(a_data[0].payload()).unwrap();
        let b_root = layout::get_merkle_root(b_data[0].payload()).unwrap();
        let mut completion = None;
        for shred in &b_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        // The primary is complete, so the sibling is NOT promoted — but the
        // sibling's own completion now signals (Phase 2 per-version
        // evidence).
        let completion = completion.expect("sibling completion under a complete primary signals");
        assert_eq!(completion.merkle_root, b_root);
        assert_eq!(completion.parent_slot, 29);
        // Resolved coding is deduplicated without charging fictitious bytes.
        for shred in &b_coding {
            window.insert_payload(shred.payload()).unwrap();
        }
        let stats = window.sibling_stats();
        assert_eq!(stats.slots, 1);
        assert_eq!(stats.shreds, b_data.len() as u64);
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 0);
        assert!(stats.bytes > 0);
        assert_eq!(stats.drops, 0);

        // The complete primary is never displaced: same version root, same
        // decoded entries — and each version is independently take-able.
        assert_eq!(window.complete_slots_above_root(), 1);
        let mut versions = window.completed_versions(30);
        versions.sort();
        let mut expected = vec![a_root, b_root];
        expected.sort();
        assert_eq!(versions, expected);
        let (_, sibling_decoded) = window.take_slot_version(30, b_root).unwrap().unwrap();
        assert_eq!(sibling_decoded.len(), 2, "the taken sibling decodes");
        let completion_root = {
            let inner = window.inner.lock().unwrap();
            let meta = inner.slots.get(&30).unwrap();
            assert!(meta.is_complete());
            *meta.set_roots.get(&0).unwrap()
        };
        assert_eq!(completion_root, a_root);
        let (_, decoded) = window.take_slot(30).unwrap().unwrap();
        assert_eq!(decoded, a_entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn recovery_filter_requires_published_feature_state_and_gates_all_fetch_checks() {
        use crate::prefilter::{ShredAdmissionRules, ShredFilterState};
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(128), 19).unwrap();
        let filter = ShredFilterState::new(0);
        filter.set_root(19);
        window.set_filter_state(filter.clone());
        let (data, _, _) = build_version(20, 19, 1, Hash::new_unique());
        assert!(matches!(
            window
                .inner
                .lock()
                .unwrap()
                .validate_recovered_payload(data[0].payload()),
            Err(WindowError::InvalidShred(
                "missing root-bank recovery admission rules"
            ))
        ));
        let rules = |active| ShredAdmissionRules {
            max_data_shreds: MAX_DATA_SHREDS_PER_SLOT as u32,
            max_code_shreds: MAX_CODE_SHREDS_PER_SLOT as u32,
            discard_unexpected_data_complete: active,
        };
        // Explicitly published inactive history, then the epoch-delayed effective
        // boundary. No rule absence is interpreted as a false feature flag.
        filter.set_admission_rules(0, rules(false));
        let schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
        let feature_slot = 20;
        let effective = schedule.get_first_slot_in_epoch(schedule.get_epoch(feature_slot) + 1);
        filter.set_admission_rules(effective, rules(true));
        assert!(!filter.filter_recovered(20).unwrap());
        for slot in [feature_slot, effective - 1, effective, effective + 1] {
            assert_eq!(
                filter.filter_recovered(slot).unwrap(),
                solana_ledger::shred::filter::check_feature_activation(
                    Some(feature_slot),
                    slot,
                    &schedule
                )
            );
        }
        let mut early_last = data[0].payload().to_vec();
        early_last[85] = ShredFlags::LAST_SHRED_IN_SLOT.bits();
        let mut other_version = data[0].payload().to_vec();
        other_version[77..79].copy_from_slice(&1u16.to_le_bytes());
        // These typed payload mutations exercise post-filter policy only, not
        // signature/recovery authenticity (exact-ticket tests cover that gate).
        for payload in [&early_last, &other_version] {
            assert!(filter.validate(payload).is_err());
            assert!(
                window
                    .inner
                    .lock()
                    .unwrap()
                    .validate_recovered_payload(payload)
                    .unwrap()
                    .1
            );
        }
        filter.set_admission_rules(20, rules(true));
        for payload in [&early_last, &other_version] {
            assert!(
                window
                    .inner
                    .lock()
                    .unwrap()
                    .validate_recovered_payload(payload)
                    .is_err()
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pre_activation_recovery_provenance_survives_spill_and_is_root_qualified() {
        use crate::prefilter::{ShredAdmissionRules, ShredFilterState};
        for spilled in [false, true] {
            let dir = temp_dir();
            let window = ShredWindow::open(
                &dir,
                WindowConfig {
                    ram_slots: 0,
                    ram_bytes: u64::from(spilled),
                },
                19,
            )
            .unwrap();
            let filter = ShredFilterState::new(0);
            filter.set_root(19);
            filter.set_admission_rules(
                0,
                ShredAdmissionRules {
                    max_data_shreds: MAX_DATA_SHREDS_PER_SLOT as u32,
                    max_code_shreds: MAX_CODE_SHREDS_PER_SLOT as u32,
                    discard_unexpected_data_complete: false,
                },
            );
            window.set_filter_state(filter.clone());
            let (a, coding, entries) = build_version(20, 19, 1, Hash::new_unique());
            let (b, _, _) = build_version(20, 19, 2, Hash::new_unique());
            for s in coding {
                window.insert_payload(s.payload()).unwrap();
            }
            assert_eq!(window.recovered_total(), 32);
            for s in &b {
                window.insert_payload(s.payload()).unwrap();
            }
            {
                let inner = window.inner.lock().unwrap();
                let markers = &inner.slots[&20].unfiltered_recovered;
                assert_eq!(markers.len(), 32);
                assert!(markers.contains(&(a[0].merkle_root().unwrap(), 0)));
                assert!(!markers.contains(&(b[0].merkle_root().unwrap(), 0)));
            }
            // Do not retroactively fetch-filter already admitted historical
            // recovery data at take. The other version gets no such exemption.
            filter.set_max_slot(19);
            assert_eq!(window.take_slot(20).unwrap().unwrap().1, entries);
            assert!(
                window
                    .peek_slot_version(20, b[0].merkle_root().unwrap())
                    .is_err()
            );
            window.prune_below(20).unwrap();
            assert_eq!(window.sibling_stats().bytes, 0);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn common_admission_rejects_root_stale_data_through_recovery_repair_and_take() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let filter = crate::prefilter::ShredFilterState::new(0);
        filter.set_root(19);
        filter.set_admission_rules(
            0,
            crate::prefilter::ShredAdmissionRules {
                max_data_shreds: MAX_DATA_SHREDS_PER_SLOT as u32,
                max_code_shreds: MAX_CODE_SHREDS_PER_SLOT as u32,
                discard_unexpected_data_complete: false,
            },
        );
        window.set_filter_state(filter.clone());
        let (data, coding, _) = build_version(20, 18, 100, Hash::new_unique());
        assert!(matches!(
            window
                .inner
                .lock()
                .unwrap()
                .validate_recovered_payload(data[0].payload()),
            Err(WindowError::InvalidShred(
                "parent outside rooted ancestry window"
            ))
        ));
        assert!(filter.validate(data[0].payload()).is_err());
        assert!(window.insert_payload(data[0].payload()).is_err());
        assert_eq!(
            window.insert_repair_payload(data[0].payload()).unwrap(),
            InsertResult::Ignored
        );
        // Coding has no parent field. It is admitted, but none of its recovered
        // data may cross the same rooted-parent gate.
        for s in &coding {
            window.insert_payload(s.payload()).unwrap();
        }
        assert_eq!(window.recovered_total(), 0);
        assert!(window.completed_versions(20).is_empty());
        let tag = data[0].merkle_root().unwrap();
        {
            let mut inner = window.inner.lock().unwrap();
            let meta = inner.slots.get_mut(&20).unwrap();
            meta.store = SlotStore::Resident(
                data.iter()
                    .map(|s| (s.index(), s.payload().to_vec()))
                    .collect(),
            );
            meta.parent_slot = Some(18);
            meta.last_index = Some(data.last().unwrap().index());
            meta.consumed = data.len() as u32;
        }
        assert!(matches!(
            window.peek_slot_version(20, tag),
            Err(WindowError::InvalidShred(
                "parent outside rooted ancestry window"
            ))
        ));
        assert!(matches!(
            window.take_slot(20),
            Err(WindowError::InvalidShred(
                "parent outside rooted ancestry window"
            ))
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn recovery_tickets_refuse_promotion_prune_and_same_root_replacement() {
        for scenario in ["promotion", "prune", "replacement"] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
            let (a, _, _) = build_version(20, 19, 100, Hash::new_unique());
            let (b, coding, entries) = build_version(20, 19, 200, Hash::new_unique());
            let tag = b[0].merkle_root().unwrap();
            let hole = 5;
            if scenario == "replacement" {
                for s in &a {
                    window.insert_payload(s.payload()).unwrap();
                }
            }
            for s in b.iter().filter(|s| s.index() != hole) {
                window.insert_payload(s.payload()).unwrap();
            }
            let (ticket, buffered) = {
                let mut inner = window.inner.lock().unwrap();
                inner.record_payload(coding[0].payload()).unwrap();
                let sibling = (scenario == "replacement").then_some(tag);
                let ticket = inner.recovery_ticket(20, sibling, 0).unwrap();
                let buffered = if sibling.is_some() {
                    inner.take_sibling_recoverable(20, tag, 0)
                } else {
                    inner.take_recoverable(20, 0)
                }
                .unwrap();
                (ticket, buffered)
            };
            let recovered = recover_data_payloads(buffered, &window.rs_cache, 20, 0);
            assert_eq!(recovered.len(), 1);
            match scenario {
                "promotion" => {
                    for s in &a {
                        window.insert_payload(s.payload()).unwrap();
                    }
                }
                "prune" => window.prune_below(20).unwrap(),
                "replacement" => {
                    for seed in 0..MAX_SIBLINGS_PER_SLOT {
                        let (other, _, _) =
                            build_version(20, 19, 500 + seed as u64, Hash::new_unique());
                        window.insert_payload(other[0].payload()).unwrap();
                    }
                    window.insert_payload(b[0].payload()).unwrap();
                }
                _ => unreachable!(),
            }
            let before = window.recovered_total();
            {
                let mut inner = window.inner.lock().unwrap();
                assert!(!inner.recovery_is_current(ticket), "{scenario}");
                inner.record_recovered(ticket, recovered).unwrap();
            }
            assert_eq!(window.recovered_total(), before);
            if scenario == "prune" {
                assert!(window.completed_versions(20).is_empty());
                assert_eq!(window.sibling_stats().bytes, 0);
            } else {
                assert!(
                    !window.inner.lock().unwrap().slots[&20]
                        .siblings
                        .iter()
                        .find(|s| s.root == tag)
                        .unwrap()
                        .received
                        .contains(&hole)
                );
                // A fresh, exact response still closes the retained version.
                for s in &b {
                    window.insert_payload(s.payload()).unwrap();
                }
                assert_eq!(
                    window.peek_slot_version(20, tag).unwrap().unwrap().1,
                    entries
                );
            }
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn sibling_reverse_and_disjoint_set_arrival_reassembles_exact_version() {
        let keypair = Keypair::new();
        let entries = solana_entry::entry::create_ticks(2_000, 1, Hash::new_unique());
        let a = build_from_entries(&keypair, 20, 19, &entries, Hash::new_unique());
        let b = build_from_entries(&keypair, 20, 19, &entries, Hash::new_unique());
        let sets: Vec<_> = b
            .iter()
            .map(Shred::fec_set_index)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        assert!(sets.len() >= 3);
        let reverse: Vec<_> = sets.iter().rev().copied().collect();
        let disjoint: Vec<_> = sets
            .iter()
            .step_by(2)
            .chain(sets.iter().skip(1).step_by(2))
            .copied()
            .collect();
        for order in [reverse, disjoint] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
            for s in &a {
                window.insert_payload(s.payload()).unwrap();
            }
            for fec in &order {
                for s in b.iter().rev().filter(|s| s.fec_set_index() == *fec) {
                    window.insert_payload(s.payload()).unwrap();
                }
            }
            let versions = window.completed_versions(20);
            assert_eq!(versions.len(), 2, "{order:?}");
            assert_eq!(
                window
                    .peek_slot_version(20, versions[1])
                    .unwrap()
                    .unwrap()
                    .1,
                entries
            );
            assert_eq!(window.inner.lock().unwrap().slots[&20].siblings.len(), 1);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn recovered_shared_head_hole_completes_all_siblings_without_losing_signals() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let keypair = Keypair::new();
        let head = solana_entry::entry::create_ticks(1_400, 1, Hash::new_unique());
        let b_entries = entries_with_shared_head(&head, 2_000, 600);
        let c_entries = entries_with_shared_head(&head, 3_000, 600);
        let anchor = Hash::new_unique();
        let a = build_from_entries(&keypair, 20, 19, &b_entries, Hash::new_unique());
        let (b, coding) = Shredder::new(20, 19, 0, 0)
            .unwrap()
            .entries_to_merkle_shreds_for_tests(
                &keypair,
                &b_entries,
                true,
                anchor,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let c = build_from_entries(&keypair, 20, 19, &c_entries, anchor);
        assert!(first_divergent_set(&b, &c) > 0);
        for s in &a {
            window.insert_payload(s.payload()).unwrap();
        }
        for s in b.iter().chain(&c).filter(|s| s.index() != 5) {
            window.insert_payload(s.payload()).unwrap();
        }
        assert_eq!(window.completed_versions(20).len(), 1);
        assert!(matches!(
            window.insert_payload(coding[0].payload()).unwrap(),
            InsertResult::Completed(_)
        ));
        assert_eq!(window.drain_completions().len(), 1);
        let versions = window.completed_versions(20);
        assert_eq!(versions.len(), 3);
        assert_eq!(window.recovered_total(), 1);
        assert_eq!(
            window
                .peek_slot_version(20, versions[1])
                .unwrap()
                .unwrap()
                .1,
            b_entries
        );
        assert_eq!(
            window
                .peek_slot_version(20, versions[2])
                .unwrap()
                .unwrap()
                .1,
            c_entries
        );
        let bytes = window.sibling_stats().bytes;
        window.insert_payload(coding[0].payload()).unwrap();
        assert_eq!(window.sibling_stats().bytes, bytes);
        window.prune_below(20).unwrap();
        assert_eq!(window.sibling_stats().bytes, 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn taken_primary_and_sibling_heads_survive_until_real_root() {
        let keypair = Keypair::new();
        let head = solana_entry::entry::create_ticks(1_400, 1, Hash::new_unique());
        let b_entries = entries_with_shared_head(&head, 2_000, 600);
        let c_entries = entries_with_shared_head(&head, 3_000, 600);
        let anchor = Hash::new_unique();
        let a = build_from_entries(&keypair, 20, 19, &b_entries, Hash::new_unique());
        let b = build_from_entries(&keypair, 20, 19, &b_entries, anchor);
        let c = build_from_entries(&keypair, 20, 19, &c_entries, anchor);
        assert!(first_divergent_set(&b, &c) > 0);
        for spilled in [false, true] {
            let dir = temp_dir();
            let window = ShredWindow::open(
                &dir,
                WindowConfig {
                    ram_slots: 0,
                    ram_bytes: if spilled { 1 } else { 0 },
                },
                19,
            )
            .unwrap();
            for s in &a {
                window.insert_payload(s.payload()).unwrap();
            }
            assert_eq!(window.take_slot(20).unwrap().unwrap().1, b_entries);
            for s in &b {
                window.insert_payload(s.payload()).unwrap();
            }
            let tag = window.completed_versions(20)[0];
            assert_eq!(
                window.take_slot_version(20, tag).unwrap().unwrap().1,
                b_entries
            );
            // C borrows B's head even after B was consumed, not the foreign A head.
            for s in &c {
                window.insert_payload(s.payload()).unwrap();
            }
            let tag = window.completed_versions(20)[0];
            assert_eq!(
                window.take_slot_version(20, tag).unwrap().unwrap().1,
                c_entries
            );
            assert!(window.completed_versions(20).is_empty());
            assert!(window.sibling_stats().bytes > 0);
            window.prune_below(20).unwrap();
            assert_eq!(window.sibling_stats().bytes, 0);
            assert_eq!(window.resident_bytes(), 0);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn duplicate_repair_candidate_flood_is_bounded_without_erasing_taken_loser() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let leader = Keypair::new();
        let anchor = Hash::new_unique();
        let make = |seed| {
            Shredder::new(20, 19, 0, 0)
                .unwrap()
                .entries_to_merkle_shreds_for_tests(
                    &leader,
                    &[Entry::new(&Hash::default(), seed, Vec::new())],
                    true,
                    anchor,
                    0,
                    0,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                )
        };
        let (a, _) = make(1);
        for s in &a {
            window.insert_payload(s.payload()).unwrap();
        }
        let old = window
            .repair_version(20, a[0].merkle_root().unwrap())
            .unwrap();
        window.take_slot(20).unwrap().unwrap();
        let retained = window.resident_bytes();
        window.set_repair_selection(RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            invalid_versions: BTreeSet::from([(20, old)]),
            duplicate_repairs: BTreeMap::from([(20, Hash::new_unique())]),
            ..Default::default()
        });
        let ticket = window.duplicate_repair(20).unwrap();
        for seed in 100..100 + MAX_SIBLINGS_PER_SLOT as u64 + 2 {
            let (_, coding) = make(seed);
            for s in coding {
                assert!(s.verify(&leader.pubkey()));
                window
                    .insert_duplicate_repair_payload(s.payload(), ticket)
                    .unwrap();
            }
            assert!(
                window.inner.lock().unwrap().slots[&20].siblings.len() <= MAX_SIBLINGS_PER_SLOT
            );
        }
        assert!(window.sibling_stats().drops >= 2);
        assert!(
            window.sibling_stats().bytes
                <= MAX_SIBLING_BYTES_PER_SLOT * MAX_SIBLINGS_PER_SLOT as u64
        );
        assert_eq!(window.repair_version(20, old.version_tag), Some(old));
        assert_eq!(window.resident_bytes(), retained);
        assert_eq!(
            window
                .insert_duplicate_repair_payload(a[0].payload(), ticket)
                .unwrap(),
            InsertResult::Ignored
        );
        assert_eq!(window.duplicate_repair(20), Some(ticket));
        assert!(window.take_slot(20).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_repair_without_metadata_discovers_primary_without_guessing_hash_identity() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let entries: Vec<_> = (1..=3)
            .map(|n| vec![Entry::new(&Hash::default(), n, Vec::new())])
            .collect();
        let data = build_chained_batches(&Keypair::new(), 20, 19, &entries, Hash::new_unique());
        let expected = Hash::new_unique();
        window.set_repair_selection(RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            duplicate_repairs: BTreeMap::from([(20, expected)]),
            ..Default::default()
        });
        let target = window.repair_targets(1, 128, 0, &[]).remove(0);
        assert!(target.version.is_none());
        let ticket = target.duplicate.unwrap();
        window
            .insert_duplicate_repair_payload(data.last().unwrap().payload(), ticket)
            .unwrap();
        let target = window.repair_targets(1, 128, 0, &[]).remove(0);
        assert!(target.missing.contains(&0));
        for index in target.missing {
            window
                .insert_duplicate_repair_payload(data[index as usize].payload(), ticket)
                .unwrap();
        }
        let (metadata, observed) = window
            .peek_slot_version(20, data[0].merkle_root().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(observed, entries.into_iter().flatten().collect::<Vec<_>>());
        assert_ne!(metadata.version_tag, expected);
        assert_ne!(metadata.block_id, expected);
        assert_eq!(window.duplicate_repair(20), Some(ticket));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn retained_prefix_refuses_parent_last_layout_overlap_and_capacity_without_mutation() {
        for fault in ["parent", "last", "layout", "overlap", "capacity"] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 17).unwrap();
            let leader = Keypair::new();
            let anchor = Hash::new_unique();
            let entries = |n| vec![Entry::new(&Hash::default(), n, Vec::new())];
            let a = build_chained_batches(
                &leader,
                20,
                19,
                &[entries(1), entries(2), entries(3)],
                anchor,
            );
            let b_batches = if fault == "last" {
                vec![entries(11)]
            } else {
                vec![entries(11), entries(12), entries(13)]
            };
            let b = build_chained_batches(
                &leader,
                20,
                if fault == "parent" { 18 } else { 19 },
                &b_batches,
                anchor,
            );
            for shred in a.iter().chain(&b) {
                window.insert_payload(shred.payload()).unwrap();
            }
            let b_tag = b[0].merkle_root().unwrap();
            window.take_slot(20).unwrap().unwrap();
            window.take_slot_version(20, b_tag).unwrap().unwrap();
            let shredder = Shredder::new(20, 19, 0, 0).unwrap();
            let (c1, _) = shredder.entries_to_merkle_shreds_for_tests(
                &leader,
                &entries(22),
                false,
                b_tag,
                32,
                32,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            let (c2, _) = shredder.entries_to_merkle_shreds_for_tests(
                &leader,
                &entries(23),
                true,
                c1[0].merkle_root().unwrap(),
                64,
                64,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            window.insert_payload(c2.last().unwrap().payload()).unwrap();
            let c_tag = c2[0].merkle_root().unwrap();
            let mut inner = window.inner.lock().unwrap();
            let siblings = &mut inner.slots.get_mut(&20).unwrap().siblings;
            if fault == "layout" {
                // Corrupt cached bytes only: no claim that this mutation is signed.
                siblings
                    .iter_mut()
                    .find(|s| s.root == b_tag)
                    .unwrap()
                    .payloads[0][79..83]
                    .copy_from_slice(&1u32.to_le_bytes());
            }
            let c = siblings.iter_mut().find(|s| s.root == c_tag).unwrap();
            if fault == "overlap" {
                c.set_roots.insert(0, Hash::new_unique());
            }
            if fault == "capacity" {
                c.bytes = MAX_SIBLING_BYTES_PER_SLOT - c1[0].payload().len() as u64;
            }
            let before = (
                c.parent_slot,
                c.last_index,
                c.first_index,
                c.generation,
                c.bytes,
                c.received.clone(),
                c.set_roots.clone(),
                c.chained_roots.clone(),
                c.payloads.clone(),
            );
            let bytes = inner.sibling_bytes;
            assert!(
                !inner.seed_sibling_head(20, c_tag, 32, c1[0].payload()),
                "{fault}"
            );
            let c = inner.slots[&20]
                .siblings
                .iter()
                .find(|s| s.root == c_tag)
                .unwrap();
            assert_eq!(
                (
                    c.parent_slot,
                    c.last_index,
                    c.first_index,
                    c.generation,
                    c.bytes,
                    c.received.clone(),
                    c.set_roots.clone(),
                    c.chained_roots.clone(),
                    c.payloads.clone()
                ),
                before,
                "{fault}"
            );
            assert_eq!(inner.sibling_bytes, bytes, "{fault}");
            drop(inner);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn backward_duplicate_repair_reuses_rejected_sibling_prefix_without_reviving_it() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let leader = Keypair::new();
        let anchor = Hash::new_unique();
        let make = |seeds: [u64; 3]| {
            let entries: Vec<_> = seeds
                .into_iter()
                .map(|n| vec![Entry::new(&Hash::default(), n, Vec::new())])
                .collect();
            (
                build_chained_batches(&leader, 20, 19, &entries, anchor),
                entries.into_iter().flatten().collect::<Vec<_>>(),
            )
        };
        let (a, _) = make([1, 2, 3]);
        let (b, _) = make([11, 12, 13]);
        let (c, entries) = make([11, 22, 23]);
        assert_eq!(c.len(), 96);
        assert_ne!(a[0].merkle_root().unwrap(), b[0].merkle_root().unwrap());
        assert_eq!(&b[..32], &c[..32]);
        assert_ne!(b[32].merkle_root().unwrap(), c[32].merkle_root().unwrap());
        for shred in a.iter().chain(&b) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let old_a = window
            .repair_version(20, a[0].merkle_root().unwrap())
            .unwrap();
        let old_b = window
            .repair_version(20, b[0].merkle_root().unwrap())
            .unwrap();
        window.take_slot(20).unwrap().unwrap();
        window
            .take_slot_version(20, old_b.version_tag)
            .unwrap()
            .unwrap();
        window.set_repair_selection(RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            invalid_versions: BTreeSet::from([(20, old_a), (20, old_b)]),
            duplicate_repairs: BTreeMap::from([(20, Hash::new_unique())]),
            ..Default::default()
        });
        let ticket = window.duplicate_repair(20).unwrap();
        assert_eq!(
            window
                .insert_duplicate_repair_payload(b[0].payload(), ticket)
                .unwrap(),
            InsertResult::Ignored
        );
        // Normal Highest response gives C2 first. Only WindowIndex responses
        // follow; the peer has C, including its byte-identical rejected B0 head.
        assert_eq!(
            window.repair_targets(1, 128, 0, &[])[0].highest_request_index,
            Some(0)
        );
        window
            .insert_duplicate_repair_payload(c[95].payload(), ticket)
            .unwrap();
        let tag = c[95].merkle_root().unwrap();
        let generation = window.repair_version(20, tag).unwrap();
        let mut requested = Vec::new();
        for _ in 0..6 {
            if window.completed_versions(20).contains(&tag) {
                break;
            }
            let target = window.repair_targets(1, 128, 0, &[]).remove(0);
            for index in target.missing {
                requested.push(index);
                assert!(c[index as usize].verify(&leader.pubkey()));
                window
                    .insert_duplicate_repair_payload(c[index as usize].payload(), ticket)
                    .unwrap();
            }
        }
        assert_eq!(
            window.completed_versions(20),
            vec![tag],
            "C is stranded despite the retained B0 prefix"
        );
        assert!(
            requested.iter().all(|index| *index >= 32),
            "do not request the rejected prefix after exact local reuse"
        );
        assert_eq!(window.repair_version(20, tag), Some(generation));
        assert_ne!(tag, old_b.version_tag, "shared B0 is not C's lookup tag");
        let (metadata, decoded) = window.peek_slot_version(20, tag).unwrap().unwrap();
        assert_eq!(metadata.block_id, c[95].merkle_root().unwrap());
        assert_eq!(metadata.parent_block_id, anchor);
        assert_eq!(decoded, entries);
        assert_eq!(
            window.duplicate_repair(20),
            Some(ticket),
            "only SVM bank-hash adjudication clears the intent"
        );
        assert_eq!(window.repair_version(20, old_a.version_tag), Some(old_a));
        assert_eq!(window.repair_version(20, old_b.version_tag), Some(old_b));
        assert!(
            window
                .peek_slot_version(20, old_b.version_tag)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            window
                .insert_duplicate_repair_payload(b[0].payload(), ticket)
                .unwrap(),
            InsertResult::Ignored
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_repair_walks_back_to_shared_head_without_requesting_invalid_prefix() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let leader = Keypair::new();
        let anchor = Hash::new_unique();
        let a_entries: Vec<_> = (0..7)
            .map(|n| vec![Entry::new(&Hash::default(), n + 1, Vec::new())])
            .collect();
        let mut b_entries = a_entries.clone();
        b_entries[5] = vec![Entry::new(&Hash::default(), 50, Vec::new())];
        b_entries[6] = vec![Entry::new(&Hash::default(), 60, Vec::new())];
        let a = build_chained_batches(&leader, 20, 19, &a_entries, anchor);
        let b = build_chained_batches(&leader, 20, 19, &b_entries, anchor);
        assert_eq!(&a[..160], &b[..160]);
        for shred in &a {
            window.insert_payload(shred.payload()).unwrap();
        }
        let old = window
            .repair_version(20, a[0].merkle_root().unwrap())
            .unwrap();
        window.take_slot(20).unwrap().unwrap();
        let mut selection = RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            invalid_versions: BTreeSet::from([(20, old)]),
            duplicate_repairs: BTreeMap::from([(20, Hash::new_unique())]),
            ..Default::default()
        };
        window.set_repair_selection(selection.clone());
        let ticket = window.duplicate_repair(20).unwrap();
        window.set_repair_selection(selection.clone());
        assert_eq!(window.duplicate_repair(20), Some(ticket));
        assert_eq!(
            window
                .insert_duplicate_repair_payload(a.last().unwrap().payload(), ticket)
                .unwrap(),
            InsertResult::Ignored
        );
        window
            .insert_duplicate_repair_payload(b.last().unwrap().payload(), ticket)
            .unwrap();
        for _ in 0..16 {
            if !window.completed_versions(20).is_empty() {
                break;
            }
            let target = window.repair_targets(1, 16, 0, &[]).remove(0);
            assert_eq!(target.duplicate, Some(ticket));
            assert!(target.missing.len() <= 16);
            assert!(target.missing.iter().all(|index| *index >= 160));
            for index in target.missing {
                window
                    .insert_duplicate_repair_payload(b[index as usize].payload(), ticket)
                    .unwrap();
            }
        }
        let tags = window.completed_versions(20);
        assert_eq!(tags.len(), 1);
        let (metadata, entries) = window.peek_slot_version(20, tags[0]).unwrap().unwrap();
        assert_eq!(entries, b_entries.into_iter().flatten().collect::<Vec<_>>());
        assert_eq!(metadata.parent_block_id, anchor);
        assert_eq!(
            window.duplicate_repair(20),
            Some(ticket),
            "a Merkle completion cannot clear an expected bank hash"
        );
        assert!(
            window.take_slot(20).unwrap().is_none(),
            "old primary stays taken"
        );
        selection.duplicate_repairs.insert(20, Hash::new_unique());
        window.set_repair_selection(selection.clone());
        assert_eq!(
            window
                .insert_duplicate_repair_payload(b[160].payload(), ticket)
                .unwrap(),
            InsertResult::Ignored
        );
        let changed = window.duplicate_repair(20).unwrap();
        window.prune_below(20).unwrap();
        assert_eq!(
            window
                .insert_duplicate_repair_payload(b[160].payload(), changed)
                .unwrap(),
            InsertResult::Ignored
        );
        assert_eq!(window.sibling_stats().bytes, 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn duplicate_repair_dispatch_budget_preserves_pending_intents_and_root_generations() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 1).unwrap();
        let expected = Hash::new_unique();
        let mut selection = RepairSelection {
            root: 1,
            confirmed_chain: vec![1],
            duplicate_repairs: (20..20 + MAX_DUPLICATE_REPAIR_SLOTS as u64 + 2)
                .map(|slot| (slot, expected))
                .collect(),
            ..Default::default()
        };
        window.set_repair_selection(selection.clone());
        let first = window.repair_targets(1, 16, 32, &[]).remove(0);
        assert_eq!(
            first.slot, 20,
            "explicit replacement dispatch must beat blind probes"
        );
        assert_eq!(
            window.inner.lock().unwrap().duplicate_repairs.len(),
            MAX_DUPLICATE_REPAIR_SLOTS
        );
        let old = window.duplicate_repair(20).unwrap();
        let deferred = 20 + MAX_DUPLICATE_REPAIR_SLOTS as u64;
        assert!(window.duplicate_repair(deferred).is_none());
        selection.duplicate_repairs.remove(&20);
        window.set_repair_selection(selection.clone());
        assert!(window.duplicate_repair(deferred).is_some());
        selection.duplicate_repairs.insert(20, expected);
        window.set_repair_selection(selection.clone());
        assert_ne!(
            window.duplicate_repair(20),
            Some(old),
            "cancel/reissue cannot reuse request generation"
        );
        let before_root = window.duplicate_repair(20).unwrap();
        window.prune_below(2).unwrap();
        selection.root = 2;
        selection.confirmed_chain = vec![2];
        window.set_repair_selection(selection);
        assert_ne!(window.duplicate_repair(20), Some(before_root));
        assert_eq!(window.duplicate_repair(20).unwrap().root, 2);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_discovery_fragments_are_bounded_and_retire_at_root() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let batches: Vec<_> = (1..=8)
            .map(|n| vec![Entry::new(&Hash::default(), n, Vec::new())])
            .collect();
        let data = build_chained_batches(&Keypair::new(), 20, 19, &batches, Hash::new_unique());
        for s in &data[..32] {
            window.insert_payload(s.payload()).unwrap();
        }
        let version = window
            .repair_version(20, data[0].merkle_root().unwrap())
            .unwrap();
        let cap = MAX_SIBLINGS_PER_SLOT * DATA_SHREDS_PER_FEC_BLOCK;
        for s in &data[64..] {
            window
                .insert_repair_response(s.payload(), Some(version))
                .unwrap();
        }
        assert_eq!(
            window.inner.lock().unwrap().slots[&20]
                .repair_fragments
                .len(),
            cap
        );
        assert_eq!(window.sibling_stats().drops, (data.len() - 64 - cap) as u64);
        assert!(window.completed_versions(20).is_empty());
        window.prune_below(20).unwrap();
        assert_eq!(window.sibling_stats().bytes, 0);
        assert_eq!(
            window
                .insert_repair_response(data[95].payload(), Some(version))
                .unwrap(),
            InsertResult::Ignored
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_highest_discovers_disconnected_tail_and_fills_three_sets() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let batches: Vec<_> = (1..=3)
            .map(|n| vec![Entry::new(&Hash::default(), n, Vec::new())])
            .collect();
        let data = build_chained_batches(&Keypair::new(), 20, 19, &batches, Hash::new_unique());
        assert_eq!(data.len(), 96);
        for s in &data[..32] {
            window.insert_payload(s.payload()).unwrap();
        }
        let target = window.repair_targets(1, 128, 0, &[]).pop().unwrap();
        assert_eq!(target.highest_request_index, Some(32));
        assert!(
            window.repair_response_matches(data[95].payload(), target.version),
            "normal HighestShred reply must permit disconnected discovery"
        );
        window.insert_repair_payload(data[95].payload()).unwrap();
        assert_eq!(window.inner.lock().unwrap().slots[&20].last_index, None);
        for _ in 0..4 {
            for target in window.repair_targets(1, 128, 0, &[]) {
                for index in target.missing {
                    let payload = data[index as usize].payload();
                    if window.repair_response_matches(payload, target.version) {
                        window.insert_repair_payload(payload).unwrap();
                    }
                }
            }
        }
        assert_eq!(
            window.take_slot(20).unwrap().unwrap().1,
            batches.into_iter().flatten().collect::<Vec<_>>()
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn selected_sibling_repair_excludes_foreign_and_invalid_versions() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a, _, _) = build_version(20, 19, 100, Hash::new_unique());
        let (b, _, _) = build_version(20, 19, 200, Hash::new_unique());
        for s in &a {
            window.insert_payload(s.payload()).unwrap();
        }
        for s in b.iter().filter(|s| s.index() != 5) {
            window.insert_payload(s.payload()).unwrap();
        }
        let tag = b[0].merkle_root().unwrap();
        let mut selection = RepairSelection {
            root: 19,
            confirmed_chain: vec![19],
            versions: BTreeMap::from([(20, window.repair_version(20, tag).unwrap())]),
            invalid_versions: BTreeSet::new(),
            duplicate_repairs: BTreeMap::new(),
        };
        window.set_repair_selection(selection.clone());
        let targets = window.repair_targets(8, 8, 0, &[19, 25]);
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].missing, vec![5]);
        let version = targets[0].version.unwrap();
        assert!(window.repair_response_matches(b[5].payload(), Some(version)));
        assert!(!window.repair_response_matches(a[5].payload(), Some(version)));
        assert!(!window.repair_response_matches(
            b[5].payload(),
            Some(RepairVersion {
                generation: version.generation + 1,
                ..version
            })
        ));
        assert_eq!(
            window.insert_repair_payload(a[5].payload()).unwrap(),
            InsertResult::Ignored
        );
        selection.invalid_versions.insert((20, version));
        window.set_repair_selection(selection);
        assert!(window.repair_targets(8, 8, 0, &[]).is_empty());
        assert_eq!(
            window.insert_repair_payload(b[5].payload()).unwrap(),
            InsertResult::Ignored
        );
        assert!(
            !window.inner.lock().unwrap().slots[&20].siblings[0]
                .received
                .contains(&5)
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn queued_sibling_completions_are_generation_fenced_and_lossless() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a, _, _) = build_version(20, 19, 100, Hash::new_unique());
        for s in &a {
            window.insert_payload(s.payload()).unwrap();
        }
        for seed in 200..203 {
            let (b, _, _) = build_version(20, 19, seed, Hash::new_unique());
            let mut inner = window.inner.lock().unwrap();
            for s in b {
                inner.record_payload(s.payload()).unwrap();
            }
        }
        // Replacing a version with the same tag must retire its queued signal.
        window
            .inner
            .lock()
            .unwrap()
            .slots
            .get_mut(&20)
            .unwrap()
            .siblings[0]
            .generation = next_generation();
        assert_eq!(window.drain_completions().len(), 2);
        assert!(window.drain_completions().is_empty());
        let (b, _, _) = build_version(20, 19, 500, Hash::new_unique());
        {
            let mut inner = window.inner.lock().unwrap();
            for s in b {
                inner.record_payload(s.payload()).unwrap();
            }
        }
        window.prune_below(20).unwrap();
        assert!(window.drain_completions().is_empty());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sibling_later_fec_hole_recovers_with_data_or_coding_first() {
        for coding_first in [false, true] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
            let keypair = Keypair::new();
            let entries: Vec<_> = (0..2_000)
                .map(|i| Entry::new(&Hash::default(), i + 1, Vec::new()))
                .collect();
            let primary = build_from_entries(&keypair, 20, 19, &entries, Hash::new_unique());
            let shredder = Shredder::new(20, 19, 0, 0).unwrap();
            let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
                &keypair,
                &entries,
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            let width = DATA_SHREDS_PER_FEC_BLOCK as u32;
            let hole = width + 5;
            assert!(data.last().unwrap().fec_set_index() >= width);
            let tag = data[0].merkle_root().unwrap();
            assert_ne!(tag, data[hole as usize].merkle_root().unwrap());
            for shred in &primary {
                window.insert_payload(shred.payload()).unwrap();
            }
            // Establish the sibling at set 0, then lose an interior shred in set 1.
            for shred in data.iter().filter(|s| s.fec_set_index() == 0) {
                window.insert_payload(shred.payload()).unwrap();
            }
            let code = coding.iter().find(|s| s.fec_set_index() == width).unwrap();
            if coding_first {
                window.insert_payload(code.payload()).unwrap();
            }
            for shred in data
                .iter()
                .filter(|s| s.fec_set_index() > 0 && s.index() != hole)
            {
                window.insert_payload(shred.payload()).unwrap();
            }
            if !coding_first {
                window.insert_payload(code.payload()).unwrap();
            }
            assert!(
                window.completed_versions(20).contains(&tag),
                "coding_first={coding_first}"
            );
            assert_eq!(window.recovered_total(), 1);
            assert_eq!(
                window.peek_slot_version(20, tag).unwrap().unwrap().1,
                entries
            );
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn sibling_fec_recovery_completes_promotes_and_serves_the_version() {
        // P0-10 remainder: a conflicting version missing one of its data
        // shreds reconstructs it from its OWN coding shreds (per-version
        // Reed-Solomon), completes, and — the primary being stalled — is
        // promoted so `take_slot` serves that version's entries.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 19).unwrap();
        let (a_data, _, _) = build_version(20, 19, 100, Hash::new_unique());
        let (b_data, b_coding, b_entries) = build_version(20, 19, 200, Hash::new_unique());
        assert!(
            !b_coding.is_empty(),
            "test needs the sibling version's coding shreds"
        );
        let b_root = layout::get_merkle_root(b_data[0].payload()).unwrap();

        // Poisoned primary: every A shred except one middle hole (LAST
        // established, boundary unfillable) — the P0-7 stall shape.
        let drop_a = a_data.len() / 2;
        for (i, shred) in a_data.iter().enumerate() {
            if i != drop_a {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        assert!(
            !window
                .inner
                .lock()
                .unwrap()
                .slots
                .get(&20)
                .unwrap()
                .is_complete()
        );

        // The conflicting version arrives missing one middle data shred:
        // data alone can never complete it.
        let drop_b = b_data.len() / 2;
        let mut completion = None;
        for (i, shred) in b_data.iter().enumerate() {
            if i == drop_b {
                continue;
            }
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        assert!(completion.is_none(), "holed sibling must not complete");

        // Its coding shreds arrive: the set becomes recoverable, the missing
        // data shred is reconstructed into the sibling's own payload set, the
        // version completes, and the stalled primary is rescued by promotion.
        for shred in &b_coding {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        let completion = completion.expect("sibling completes via its own FEC recovery");
        assert_eq!(
            completion,
            SlotComplete {
                slot: 20,
                parent_slot: 19,
                merkle_root: b_root,
            }
        );
        assert!(window.recovered_total() >= 1);
        let stats = window.sibling_stats();
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 1);

        let (parent, decoded) = window.take_slot(20).unwrap().unwrap();
        assert_eq!(parent, 19);
        assert_eq!(decoded, b_entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sibling_coding_never_recovers_the_primary_and_vice_versa() {
        // Version isolation in recovery: a below-recoverable dose of the
        // conflicting version's coding shreds is inert evidence (that decode
        // would corrupt the primary), and the primary's own coding still
        // recovers the primary afterwards. (A full sibling recovery CAN
        // complete the conflicting version and rescue a stalled primary —
        // the sibling_fec_recovery test above proves that path serves
        // exactly the sibling's bytes; this test pins the no-mixing floor.)
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 39).unwrap();
        let (a_data, a_coding, a_entries) = build_version(40, 39, 100, Hash::new_unique());
        let (_, b_coding, _) = build_version(40, 39, 200, Hash::new_unique());
        assert!(!a_coding.is_empty() && !b_coding.is_empty());

        // Primary: every A data shred except one middle hole.
        let drop_a = a_data.len() / 2;
        for (i, shred) in a_data.iter().enumerate() {
            if i != drop_a {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        // ONE of B's coding shreds: with no B data retained, data_count 0 +
        // 1 coding is below any erasure threshold, so nothing recovers, the
        // sibling stays inert evidence, and the primary is untouched.
        assert!(matches!(
            window.insert_payload(b_coding[0].payload()).unwrap(),
            InsertResult::Inserted
        ));
        assert!(
            !window
                .inner
                .lock()
                .unwrap()
                .slots
                .get(&40)
                .unwrap()
                .is_complete()
        );

        // A's own coding then recovers A's hole and completes the primary.
        let mut completion = None;
        for shred in &a_coding {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        let completion = completion.expect("primary recovers from its own coding");
        assert_eq!(
            completion.merkle_root,
            layout::get_merkle_root(a_data[0].payload()).unwrap()
        );
        let (_, decoded) = window.take_slot(40).unwrap().unwrap();
        assert_eq!(decoded, a_entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sibling_retention_is_bounded_and_counted() {
        // A flood of distinct versions is capped per slot with counted
        // evictions; retention never grows without bound.
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 39).unwrap();
        let (a_data, _, _) = build_version(40, 39, 100, Hash::new_unique());
        for shred in &a_data {
            window.insert_payload(shred.payload()).unwrap();
        }
        // More distinct versions than the per-slot cap.
        for seed in 0..(MAX_SIBLINGS_PER_SLOT as u64 + 2) {
            let (b_data, _, _) = build_version(40, 39, 300 + seed, Hash::new_unique());
            window.insert_payload(b_data[0].payload()).unwrap();
        }
        let stats = window.sibling_stats();
        assert_eq!(stats.slots, 1);
        assert!(stats.drops >= 1, "evictions beyond the cap are counted");
        let held = {
            let inner = window.inner.lock().unwrap();
            inner.slots.get(&40).unwrap().siblings.len()
        };
        assert!(held <= MAX_SIBLINGS_PER_SLOT);
        // The primary accumulation is unaffected by the flood.
        assert_eq!(window.complete_slots_above_root(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_last_shred_blocks_completion() {
        let dir = temp_dir();
        let (window, data, _) = test_window_with_shreds(&dir, 12, 11, true, 0);
        let last = data.last().unwrap();

        for shred in data.iter().take(data.len() - 1) {
            assert_ne!(
                window.insert_payload(shred.payload()).unwrap(),
                InsertResult::Completed(SlotComplete {
                    slot: 12,
                    parent_slot: 11,
                    merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
                })
            );
        }
        assert!(matches!(
            window.take_slot(12),
            Err(WindowError::IncompleteSlot { slot: 12 })
        ));
        assert_eq!(
            window.insert_payload(last.payload()).unwrap(),
            InsertResult::Completed(SlotComplete {
                slot: 12,
                parent_slot: 11,
                merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
            })
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fec_recovery_reconstructs_missing_data_shred() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(1024), 12).unwrap();
        let keypair = Keypair::new();
        let shredder = Shredder::new(13, 12, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), 1, Vec::new()),
            Entry::new(&Hash::default(), 2, Vec::new()),
        ];
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            true,
            Hash::default(),
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        assert!(
            !coding.is_empty(),
            "test needs coding shreds to recover from"
        );

        // Feed every data shred but one — the slot must stay incomplete, since
        // raw data alone is non-contiguous.
        let dropped = data.len() / 2;
        let mut completed = None;
        for (i, shred) in data.iter().enumerate() {
            if i == dropped {
                continue;
            }
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completed = Some(c);
            }
        }
        assert!(
            completed.is_none(),
            "slot must not complete while a data shred is missing"
        );

        // The coding shreds let Reed-Solomon rebuild the dropped data shred,
        // which completes the slot and is itself decodable.
        for shred in &coding {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completed = Some(c);
            }
        }
        assert_eq!(
            completed,
            Some(SlotComplete {
                slot: 13,
                parent_slot: 12,
                merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
            }),
            "FEC recovery should complete the slot"
        );

        let (_, decoded) = window.take_slot(13).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fec_recovery_reconstructs_last_shred_and_completes() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(1024), 30).unwrap();
        let (_, data, coding, entries) = build_shreds_with_coding(31, 30, true, 0);
        assert!(
            !coding.is_empty(),
            "test needs coding shreds to recover from"
        );

        let mut completed = None;
        for shred in data.iter().take(data.len() - 1) {
            if let InsertResult::Completed(value) = window.insert_payload(shred.payload()).unwrap()
            {
                completed = Some(value);
            }
        }
        assert!(completed.is_none());
        assert_eq!(window.inner.lock().unwrap().slots[&31].last_index, None);

        for shred in &coding {
            if let InsertResult::Completed(value) = window.insert_payload(shred.payload()).unwrap()
            {
                completed = Some(value);
            }
        }
        assert_eq!(
            completed,
            Some(SlotComplete {
                slot: 31,
                parent_slot: 30,
                merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
            })
        );
        let (_, decoded) = window.take_slot(31).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejected_recovered_shred_does_not_suppress_valid_recovery() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(1024), 31).unwrap();
        let (_, data, _, entries) = build_shreds_with_coding(32, 31, true, 0);
        assert!(data.len() >= 2);

        for shred in data.iter().take(data.len() - 2) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let valid_recovered = data[data.len() - 2].payload().to_vec();
        let fec_set_index = layout::get_fec_set_index(&valid_recovered).unwrap();
        let mut invalid_recovered = data.last().unwrap().payload().to_vec();
        assert_eq!(
            layout::get_fec_set_index(&invalid_recovered),
            Some(fec_set_index)
        );
        set_shred_index(&mut invalid_recovered, MAX_DATA_SHREDS_PER_SLOT as u32);

        {
            let mut inner = window.inner.lock().unwrap();
            let ticket = inner.recovery_ticket(32, None, fec_set_index).unwrap();
            inner
                .record_recovered(ticket, vec![valid_recovered, invalid_recovered])
                .unwrap();
            assert_eq!(inner.recovered_shreds, 1);
            assert!(!inner.slots[&32].is_complete());
        }
        assert_eq!(
            window
                .insert_payload(data.last().unwrap().payload())
                .unwrap(),
            InsertResult::Completed(SlotComplete {
                slot: 32,
                parent_slot: 31,
                merkle_root: layout::get_merkle_root(data[0].payload()).unwrap()
            })
        );
        let (_, decoded) = window.take_slot(32).unwrap().unwrap();
        assert_eq!(decoded, entries);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn frontier_probe_seeds_empty_window() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(1024), 100).unwrap();

        // Without a probe an empty window has nothing to repair → no bootstrap.
        assert!(window.repair_targets(128, 16, 0, &[]).is_empty());

        // With a probe, the next N unknown slots above root become targets, each
        // a HighestWindowIndex(slot, 0) request to discover whether it exists.
        let targets = window.repair_targets(128, 16, 4, &[]);
        let slots: Vec<_> = targets.iter().map(|target| target.slot).collect();
        assert_eq!(slots, vec![101, 102, 103, 104]);
        assert!(
            targets
                .iter()
                .all(|target| target.highest_request_index == Some(0) && target.missing.is_empty())
        );

        // max_slots still caps the total fan-out.
        let capped: Vec<_> = window
            .repair_targets(2, 16, 4, &[])
            .iter()
            .map(|target| target.slot)
            .collect();
        assert_eq!(capped, vec![101, 102]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn snapshot_handoff_reanchors_spool_filter_and_repairs_bridging_block() {
        use crate::prefilter::{ShredAdmissionRules, ShredFilterState};
        const SEED: Slot = 444_979_922;
        const GAP: Slot = 444_979_936;
        const LAST: Slot = GAP + 8;
        // Saved 05:01:42 gossip tip, with the canary's actual 512-slot spool band.
        const SPOOL_FLOOR: Slot = 444_980_713 - 512;
        for partial in [false, true] {
            let dir = temp_dir();
            let window = ShredWindow::open(&dir, ram_only(2048), 444_977_522).unwrap();
            let filter = ShredFilterState::new(50_093);
            filter.set_root(SEED - 512);
            let leader = Keypair::new();
            let mut chain = BTreeMap::new();
            let mut parent_id = Hash::new_unique(); // Fixture snapshot block ID.
            let mut poh = Hash::new_unique();
            for slot in SEED + 1..=LAST {
                let shredder = Shredder::new(slot, slot - 1, 0, 50_093).unwrap();
                let sets = if slot == GAP { 3 } else { 1 };
                let mut data = Vec::new();
                let mut entries = Vec::new();
                let mut chained = parent_id;
                for set in 0..sets {
                    let entry = Entry::new(&poh, 1, Vec::new());
                    poh = entry.hash;
                    let (batch, _) = shredder.entries_to_merkle_shreds_for_tests(
                        &leader,
                        std::slice::from_ref(&entry),
                        set + 1 == sets,
                        chained,
                        data.len() as u32,
                        data.len() as u32,
                        &ReedSolomonCache::default(),
                        &mut ProcessShredsStats::default(),
                    );
                    chained = batch.last().unwrap().merkle_root().unwrap();
                    data.extend(batch);
                    entries.push(entry);
                }
                for s in data
                    .iter()
                    .filter(|s| slot != GAP || partial && s.index() < 32)
                {
                    assert!(s.verify(&leader.pubkey()));
                    filter.validate(s.payload()).unwrap();
                    window.insert_payload(s.payload()).unwrap();
                }
                chain.insert(slot, (data, entries, parent_id));
                parent_id = chained;
            }
            assert_eq!(window.completed_slot_parent(GAP), None);
            for slot in SEED + 1..=LAST {
                if slot != GAP {
                    assert_eq!(window.completed_slot_parent(slot), Some(slot - 1));
                }
            }

            // main.rs retires/joins the slider before resetting this SAME filter;
            // feed then binds it to the authoritative snapshot-rooted window.
            filter.set_root(SPOOL_FLOOR);
            filter.set_root(SEED);
            filter.set_admission_rules(
                0,
                ShredAdmissionRules {
                    max_data_shreds: 28_672,
                    max_code_shreds: 28_672,
                    discard_unexpected_data_complete: true,
                },
            );
            window.prune_below(SEED).unwrap();
            window.set_filter_state(filter.clone());
            window.set_repair_selection(RepairSelection {
                root: SEED,
                confirmed_chain: vec![SEED],
                ..Default::default()
            });
            let target = window.repair_targets(1, 128, 32, &[]).pop().unwrap();
            assert_eq!(
                target.slot, GAP,
                "empty HSF selection must retain gap/probe targeting"
            );
            assert_eq!(target.version.is_some(), partial);
            let gap = &chain[&GAP].0;
            assert!(
                window.repair_response_matches(gap[95].payload(), target.version),
                "snapshot-valid Highest reply rejected after spool handoff: partial={partial}"
            );
            assert_eq!(
                window.peek_entries(SEED + 1).unwrap().unwrap(),
                chain[&(SEED + 1)].1
            );
            window
                .insert_repair_response(gap[95].payload(), target.version)
                .unwrap();
            for _ in 0..4 {
                if window.completed_slot_parent(GAP).is_some() {
                    break;
                }
                let target = window.repair_targets(1, 128, 32, &[]).remove(0);
                assert_eq!(target.slot, GAP);
                for index in target.missing {
                    window
                        .insert_repair_response(gap[index as usize].payload(), target.version)
                        .unwrap();
                }
            }
            let (identity, entries) = window
                .peek_slot_version(GAP, gap[0].merkle_root().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(identity.parent_block_id, chain[&GAP].2);
            assert_eq!(entries, chain[&GAP].1);
            assert_eq!(identity.slot, GAP);
            assert_eq!(identity.parent_slot, GAP - 1);
            assert_eq!(window.completed_slot_parent(GAP), Some(GAP - 1));

            // Filter-context replacement must NOT roll back the real window root.
            window.prune_below(GAP).unwrap();
            filter.set_root(SEED);
            assert!(!window.repair_response_matches(gap[95].payload(), target.version));
            assert!(
                filter
                    .validate_at_root(chain[&GAP].0[0].payload(), GAP)
                    .is_err()
            );
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn repair_targets_skip_confirmed_gaps_and_probe_above_tip() {
        let dir = temp_dir();
        // Root 100; the confirmed chain has stepped 100 → 105 (101-104 skipped).
        let window = ShredWindow::open(&dir, ram_only(1024), 100).unwrap();
        let confirmed = [100u64, 105];

        // Probe targets the next unknown slots ABOVE the confirmed tip (105),
        // never re-probing the skipped 101-104.
        let targets = window.repair_targets(128, 16, 4, &confirmed);
        let slots: Vec<_> = targets.iter().map(|target| target.slot).collect();
        assert_eq!(slots, vec![106, 107, 108, 109]);

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_targets_are_frontier_first_over_known_incomplete() {
        let dir = temp_dir();
        // Root 100. Seed two incomplete slots (only shred 0, no LAST) far apart so
        // both stay known-incomplete; repair must return them ascending (nearest
        // to the frontier first), ahead of the forward probe's higher slots.
        let window = ShredWindow::open(&dir, ram_only(8192), 100).unwrap();
        for slot in [140u64, 105] {
            let (_, data, _) = build_shreds(slot, slot - 1, false, 0);
            window.insert_payload(data[0].payload()).unwrap();
        }
        let targets = window.repair_targets(3, 16, 1, &[]);
        let slots: Vec<_> = targets.iter().map(|t| t.slot).collect();
        // 101 (probe, just above root) then 105 then 140 — strictly ascending.
        assert_eq!(slots, vec![101, 105, 140]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn completed_slot_parent_reports_only_complete_untaken_slots() {
        let dir = temp_dir();
        let (window, complete_data, _) = test_window_with_shreds(&dir, 20, 19, true, 0);
        let (_, partial_data, _) = build_shreds(21, 20, false, 0);
        for shred in &complete_data {
            window.insert_payload(shred.payload()).unwrap();
        }
        window.insert_payload(partial_data[0].payload()).unwrap();
        assert_eq!(window.completed_slot_parent(20), Some(19));
        // Partially received: no parent available via the recovery path.
        assert_eq!(window.completed_slot_parent(21), None);
        // Absent slot.
        assert_eq!(window.completed_slot_parent(22), None);
        // Taken slots leave the window.
        window.take_slot(20).unwrap().unwrap();
        assert_eq!(window.completed_slot_parent(20), None);
        fs::remove_dir_all(dir).unwrap();
    }

    /// The 2026-09-01 blocker-4 wedge shape: the child directly above the
    /// frontier is complete, the NEXT slot never received a single shred
    /// (no window meta), and the only known-incomplete slots sit far away
    /// at the live tip. The probe must discover the meta-less gap slot.
    #[test]
    fn repair_targets_probe_discovers_metaless_gap_above_frontier_child() {
        let dir = temp_dir();
        // Root 565; child 566 complete; 567 has NO shreds at all; 568
        // complete; the only incomplete slot is far away at 443_000_000.
        let window = ShredWindow::open(&dir, ram_only(8192), 565).unwrap();
        for slot in [566u64, 568] {
            let (_, data, _) = build_shreds(slot, slot - 1, true, 0);
            for shred in &data {
                window.insert_payload(shred.payload()).unwrap();
            }
        }
        let (_, far, _) = build_shreds(443_000_000, 442_999_999, false, 0);
        window.insert_payload(far[0].payload()).unwrap();

        let targets = window.repair_targets(2, 16, 4, &[565u64]);
        let slots: Vec<_> = targets.iter().map(|t| t.slot).collect();
        assert_eq!(
            slots.first(),
            Some(&567),
            "the meta-less gap directly above the frontier child must be probed first: {slots:?}"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn spills_farthest_and_keeps_zone_h_resident() {
        let dir = temp_dir();
        // K = 4, tiny RAM budget so any lead beyond Zone H spills. Root 100.
        let config = WindowConfig {
            ram_slots: 4,
            ram_bytes: 4096,
        };
        let window = ShredWindow::open(&dir, config, 100).unwrap();

        // Complete a near-frontier slot (Zone H: 101 <= 100+4) and a far one
        // (Zone C: 200 > 104). The far slot must spill; the Zone H slot must not.
        let (_, near_data, near_entries) = build_shreds(101, 100, true, 0);
        let (_, far_data, _) = build_shreds(200, 199, true, 0);
        for shred in near_data.iter().chain(far_data.iter()) {
            window.insert_payload(shred.payload()).unwrap();
        }

        // Far slot spilled to disk; near slot stayed RAM-resident.
        assert!(
            window.disk_bytes() > 0,
            "far Zone C slot should have spilled"
        );
        assert!(
            window.resident_slots() >= 1,
            "the Zone H slot must stay resident"
        );

        // The Zone H slot decodes with no promotion; the spilled slot still
        // decodes off disk (a promotion race take path).
        let (_, decoded) = window.take_slot(101).unwrap().unwrap();
        assert_eq!(decoded, near_entries);
        assert!(window.take_slot(200).unwrap().is_some());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn promotes_spilled_slot_into_zone_h_as_root_advances() {
        let dir = temp_dir();
        // K = 2, tiny budget. Root 100; slot 105 starts in Zone C (>102) and
        // spills. Advancing root to 104 pulls 105 into Zone H (<=106) → promote.
        let config = WindowConfig {
            ram_slots: 2,
            ram_bytes: 1,
        };
        let window = ShredWindow::open(&dir, config, 100).unwrap();
        let (_, data, entries) = build_shreds(105, 104, true, 0);
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }
        assert!(window.disk_bytes() > 0, "slot 105 should spill in Zone C");
        assert_eq!(window.promotions_total(), 0);

        // Advance the frontier so 105 enters Zone H. prune_below only QUEUES the
        // promotion (index-only, feed-thread-cheap); the disk read runs in
        // promote_pending — in bm that's the decode thread's loop.
        window.prune_below(104).unwrap();
        assert_eq!(window.pending_promotions(), 1, "105 queued for promotion");
        assert_eq!(window.promotions_total(), 0, "no I/O on the prune path");
        window.promote_pending(usize::MAX).unwrap();
        assert_eq!(window.promotions_total(), 1, "105 should promote to Zone H");
        assert_eq!(window.pending_promotions(), 0);

        let (_, decoded) = window.take_slot(105).unwrap().unwrap();
        assert_eq!(decoded, entries);
        // A resident take never counts a prefetch fault.
        assert_eq!(window.prefetch_faults_total(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejected_tail_does_not_mutate_spilled_slot() {
        let dir = temp_dir();
        let config = WindowConfig {
            ram_slots: 2,
            ram_bytes: 1,
        };
        let window = ShredWindow::open(&dir, config, 100).unwrap();
        let (_, data, entries) = build_shreds(105, 104, true, 0);
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }
        let last_index = data.last().unwrap().index();
        let disk_bytes = window.disk_bytes();
        assert!(disk_bytes > 0);
        assert_eq!(window.peek_entries(105).unwrap(), Some(entries.clone()));

        let (_, tail, _) = build_shreds(105, 104, false, last_index + 1);
        // Phase 1: the longer conflicting version is retained as a sibling
        // candidate; the spilled primary's disk state is untouched.
        assert_eq!(
            window.insert_payload(tail[0].payload()).unwrap(),
            InsertResult::Inserted
        );
        assert_eq!(window.sibling_stats().slots, 1);
        assert_eq!(window.disk_bytes(), disk_bytes);
        assert_eq!(window.peek_entries(105).unwrap(), Some(entries.clone()));

        window.prune_below(104).unwrap();
        window.promote_pending(usize::MAX).unwrap();
        assert_eq!(window.peek_entries(105).unwrap(), Some(entries.clone()));
        let (_, decoded) = window.take_slot(105).unwrap().unwrap();
        assert_eq!(decoded, entries);
        assert_eq!(window.prefetch_faults_total(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn unpromoted_zone_h_slot_is_served_by_the_take_slot_disk_fallback() {
        let dir = temp_dir();
        let config = WindowConfig {
            ram_slots: 2,
            ram_bytes: 1,
        };
        let window = ShredWindow::open(&dir, config, 100).unwrap();
        let (_, data, entries) = build_shreds(105, 104, true, 0);
        for shred in &data {
            window.insert_payload(shred.payload()).unwrap();
        }
        window.prune_below(104).unwrap();
        // Promotion queued but NOT drained (decode never ran): replay reaching
        // the slot first must still get it, via the disk fallback + a counted
        // prefetch fault (the design's restoring force).
        let (_, decoded) = window.take_slot(105).unwrap().unwrap();
        assert_eq!(decoded, entries);
        assert_eq!(window.prefetch_faults_total(), 1);
        // The stale hint expires harmlessly.
        window.promote_pending(usize::MAX).unwrap();
        assert_eq!(window.promotions_total(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn maintained_indexes_track_incomplete_and_complete_counts() {
        let dir = temp_dir();
        let window = ShredWindow::open(&dir, ram_only(8192), 100).unwrap();

        // An incomplete slot (shred 0, no LAST) bumps the incomplete gauge only.
        let (_, incomplete, _) = build_shreds(150, 149, false, 0);
        window.insert_payload(incomplete[0].payload()).unwrap();
        assert_eq!(window.incomplete_slots(), 1);
        assert_eq!(window.complete_slots_above_root(), 0);

        // A fully-received slot flips to the complete gauge.
        let (_, complete, _) = build_shreds(110, 109, true, 0);
        for shred in &complete {
            window.insert_payload(shred.payload()).unwrap();
        }
        assert_eq!(window.complete_slots_above_root(), 1);
        assert_eq!(window.incomplete_slots(), 1);

        // Consuming the complete slot decrements the complete gauge.
        window.take_slot(110).unwrap().unwrap();
        assert_eq!(window.complete_slots_above_root(), 0);

        // Pruning past the incomplete slot drops it from the incomplete gauge.
        window.prune_below(150).unwrap();
        assert_eq!(window.incomplete_slots(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parent_offset_parser_matches_typed_shred() {
        let dir = temp_dir();
        let (_, data, _) = test_window_with_shreds(&dir, 14, 9, true, 0);
        let payload = data[0].payload();
        assert_eq!(
            parse_parent_slot(payload, 14).unwrap(),
            data[0].parent().unwrap()
        );
        fs::remove_dir_all(dir).unwrap();
    }

    fn build_shreds(
        slot: Slot,
        parent: Slot,
        is_last_in_slot: bool,
        next_shred_index: u32,
    ) -> (Keypair, Vec<Shred>, Vec<Entry>) {
        let (keypair, data, _, entries) =
            build_shreds_with_coding(slot, parent, is_last_in_slot, next_shred_index);
        (keypair, data, entries)
    }

    fn build_shreds_with_coding(
        slot: Slot,
        parent: Slot,
        is_last_in_slot: bool,
        next_shred_index: u32,
    ) -> (Keypair, Vec<Shred>, Vec<Shred>, Vec<Entry>) {
        let keypair = Keypair::new();
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let entries = vec![
            Entry::new(&Hash::default(), 1, Vec::new()),
            Entry::new(&Hash::default(), 2, Vec::new()),
        ];
        let (data, coding) = shredder.entries_to_merkle_shreds_for_tests(
            &keypair,
            &entries,
            is_last_in_slot,
            Hash::default(),
            next_shred_index,
            next_shred_index,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        );
        (keypair, data, coding, entries)
    }

    fn set_shred_index(payload: &mut [u8], index: u32) {
        payload[73..77].copy_from_slice(&index.to_le_bytes());
        assert_eq!(layout::get_index(payload), Some(index));
    }

    fn test_window_with_shreds(
        dir: &Path,
        slot: Slot,
        parent: Slot,
        is_last_in_slot: bool,
        next_shred_index: u32,
    ) -> (ShredWindow, Vec<Shred>, Vec<Entry>) {
        let window = ShredWindow::open(dir, ram_only(8192), parent).unwrap();
        let (_, data, entries) = build_shreds(slot, parent, is_last_in_slot, next_shred_index);
        (window, data, entries)
    }

    fn temp_dir() -> PathBuf {
        // A process-wide counter, not just a timestamp: parallel test threads can
        // read the same coarse clock tick and otherwise collide on one directory,
        // where one test's `ShredWindow::open` deletes another's still-in-use dir.
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bm-shred-window-test-{}-{nanos}-{seq}",
            std::process::id()
        ))
    }
}
