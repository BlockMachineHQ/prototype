use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use solana_clock::Slot;
use solana_entry::entry::{Entry, MaxDataShredsLen};
use solana_hash::Hash;
use solana_ledger::shred::{
    Error as ShredError, MAX_CODE_SHREDS_PER_SLOT, MAX_DATA_SHREDS_PER_SLOT, ReedSolomonCache,
    Shred, ShredFlags, Shredder, layout, recover,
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
/// `CodingShredHeader.num_data_shreds` (u16, LE) — sits right after the 83-byte
/// common header. Reading the batch's data count from a coding shred is how a
/// FEC set learns how many data shreds it needs even when the `data_complete`
/// data shred (which carries the same fact for received-only completion) was the
/// one lost in transit.
const CODING_NUM_DATA_OFFSET_START: usize = 83;
const CODING_NUM_DATA_OFFSET_END: usize = 85;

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
    /// Merkle root of the slot's first FEC set — the version identity of
    /// the completed payload set. Two completions of one slot with equal
    /// slots/parents but different roots are sibling block versions
    /// (P0-10); equal everything is corruption.
    pub merkle_root: Hash,
}

#[derive(Debug, Clone)]
pub struct RepairTarget {
    pub slot: Slot,
    pub highest_request_index: Option<u64>,
    pub missing: Vec<u32>,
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
    /// Bytes currently held for retained siblings.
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
    /// Cumulative `take_slot` reads that hit a still-spilled Zone-H slot (a
    /// promotion race). A nonzero rate means `ram_slots` is too small for the
    /// current lag/throughput — the K-ahead prefetch is not landing before replay.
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
#[derive(Debug)]
struct SiblingVersion {
    /// Root of the FEC set where divergence was first observed — the
    /// version tag.
    root: Hash,
    parent_slot: Option<Slot>,
    last_index: Option<u32>,
    received: BTreeSet<u32>,
    consumed: u32,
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

impl SiblingVersion {
    fn is_complete(&self) -> bool {
        match self.last_index {
            // A sibling must own its full head (index 0) — a version that
            // only diverges in later sets shares its head bytes with the
            // primary and stays retained-but-incomplete until Phase 2
            // head-sharing.
            Some(last_index) => {
                self.received.contains(&0) && u64::from(self.consumed) == u64::from(last_index) + 1
            }
            None => false,
        }
    }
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
#[derive(Debug, Default)]
struct FecBatch {
    /// Number of data shreds in the set — learned from a coding shred's header
    /// or from the `data_complete` data shred, whichever arrives first.
    num_data: Option<u32>,
    /// Count of distinct data shreds buffered for this set (received indexes are
    /// deduped by `SlotMeta::received` before they reach here, so a plain counter
    /// matches the old `BTreeSet` length).
    data_count: u32,
    coding_indexes: BTreeSet<u32>,
    /// Received payloads (data + coding) held for `recover`; cleared on resolve.
    buffered: Vec<Vec<u8>>,
    resolved: bool,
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
            })),
            rs_cache: Arc::new(ReedSolomonCache::default()),
        })
    }

    pub fn root(&self) -> Slot {
        self.inner.lock().unwrap().root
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

    /// Cumulative `take_slot` reads that faulted to disk for a not-yet-promoted
    /// Zone-H slot (a promotion race). Should stay ~0; nonzero ⇒ `ram_slots` too small.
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
        if !meta.is_complete() {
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
        // Record under the lock; if the shred makes its erasure set recoverable,
        // take the buffered set out (the set is marked resolved first, so a
        // racing inserter can't take it twice), run the Reed-Solomon decode
        // OUTSIDE the mutex, then re-lock to store the reconstructed shreds and
        // decide completion. The common no-recovery path is one lock section,
        // exactly as before. Sibling (conflicting-version) sets follow the same
        // discipline against their OWN version's batch — never the primary's.
        enum RecoveryWork {
            None,
            Primary { buffered: Vec<Vec<u8>> },
            Sibling { root: Hash, buffered: Vec<Vec<u8>> },
        }
        let (slot, fec_set_index, work) = {
            let mut inner = self.inner.lock().unwrap();
            let (slot, fec_set_index, status) = inner.record_payload(payload)?;
            match status {
                RecordStatus::Duplicate => return Ok(InsertResult::Duplicate),
                RecordStatus::Ignored => return Ok(InsertResult::Ignored),
                RecordStatus::NewSibling(root) => {
                    let work = match inner.take_sibling_recoverable(slot, root, fec_set_index) {
                        Some(buffered) => RecoveryWork::Sibling { root, buffered },
                        None => RecoveryWork::None,
                    };
                    (slot, fec_set_index, work)
                }
                RecordStatus::New => {
                    let work = match inner.take_recoverable(slot, fec_set_index) {
                        Some(buffered) => RecoveryWork::Primary { buffered },
                        None => RecoveryWork::None,
                    };
                    (slot, fec_set_index, work)
                }
            }
        };

        // Reed-Solomon decode with NO window lock; then re-lock and fold the
        // reconstructed data shreds back into whichever version's set produced
        // the recovery.
        match work {
            RecoveryWork::None => {
                let mut inner = self.inner.lock().unwrap();
                inner.finish_insert(slot)
            }
            RecoveryWork::Primary { buffered } => {
                let recovered =
                    recover_data_payloads(buffered, &self.rs_cache, slot, fec_set_index);
                let mut inner = self.inner.lock().unwrap();
                inner.record_recovered(slot, fec_set_index, recovered)?;
                inner.finish_insert(slot)
            }
            RecoveryWork::Sibling { root, buffered } => {
                let recovered =
                    recover_data_payloads(buffered, &self.rs_cache, slot, fec_set_index);
                let mut inner = self.inner.lock().unwrap();
                inner.record_sibling_recovered(slot, root, fec_set_index, recovered)?;
                inner.finish_insert(slot)
            }
        }
    }

    pub fn take_slot(&self, slot: Slot) -> Result<Option<(Slot, Vec<Entry>)>> {
        // Extract the completed slot under the lock. Zone H is RAM-resident so the
        // common path moves the payloads straight out with no disk touch; only a
        // not-yet-promoted spilled slot (a rare promotion race) reads disk, and
        // that read happens AFTER the lock is released.
        enum Source {
            Ram(Vec<Vec<u8>>),
            Disk(Vec<(u32, ShredLocation)>, PathBuf),
        }
        let (parent_slot, completed_data_indexes, source) = {
            let mut inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if !meta.is_complete() {
                return Err(WindowError::IncompleteSlot { slot });
            }
            let meta = inner.slots.remove(&slot).expect("slot present above");
            inner.note_removed(slot, &meta);
            let parent_slot = meta
                .parent_slot
                .expect("complete slot has data shred 0, which carries the parent");
            let completed_data_indexes = meta.completed_data_indexes;
            let source = match meta.store {
                SlotStore::Resident(map) => Source::Ram(map.into_values().collect()),
                SlotStore::Spilled(map) => {
                    inner.prefetch_faults = inner.prefetch_faults.saturating_add(1);
                    inner.writer.flush()?;
                    let locations = map.iter().map(|(&i, &l)| (i, l)).collect();
                    Source::Disk(locations, inner.segments_dir.clone())
                }
            };
            (parent_slot, completed_data_indexes, source)
        };

        let payloads = match source {
            Source::Ram(payloads) => payloads,
            Source::Disk(locations, segments_dir) => {
                let payloads = read_payloads(&segments_dir, &locations)?;
                self.inner
                    .lock()
                    .unwrap()
                    .remove_slot_locations(&locations)?;
                payloads
            }
        };
        let entries = decode_slot_entries(slot, payloads, &completed_data_indexes)?;
        Ok(Some((parent_slot, entries)))
    }

    /// Decode a COMPLETE slot's entries WITHOUT consuming it — the slot stays in
    /// the window for the real `take_slot` at replay. Used to harvest vote
    /// transactions from blocks buffered AHEAD of the replay frontier (fork-choice
    /// confirmation), at the cost of a second deshred of those slots. The harvest
    /// window sits within Zone H, so this is normally a RAM read. Returns `None`
    /// when the slot is absent or not yet complete.
    pub fn peek_entries(&self, slot: Slot) -> Result<Option<Vec<Entry>>> {
        enum Source {
            Ram(Vec<Vec<u8>>),
            Disk(Vec<(u32, ShredLocation)>, PathBuf),
        }
        let (completed_data_indexes, source) = {
            let mut inner = self.inner.lock().unwrap();
            let Some(meta) = inner.slots.get(&slot) else {
                return Ok(None);
            };
            if !meta.is_complete() {
                return Ok(None);
            }
            let completed_data_indexes = meta.completed_data_indexes.clone();
            let source = match &meta.store {
                SlotStore::Resident(map) => Source::Ram(map.values().cloned().collect()),
                SlotStore::Spilled(map) => {
                    let locations = map.iter().map(|(&i, &l)| (i, l)).collect();
                    let dir = inner.segments_dir.clone();
                    inner.writer.flush()?;
                    Source::Disk(locations, dir)
                }
            };
            (completed_data_indexes, source)
        };
        let payloads = match source {
            Source::Ram(payloads) => payloads,
            Source::Disk(locations, segments_dir) => read_payloads(&segments_dir, &locations)?,
        };
        let entries = decode_slot_entries(slot, payloads, &completed_data_indexes)?;
        Ok(Some(entries))
    }

    pub fn prune_below(&self, root: Slot) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let old_root = inner.root;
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

            let payloads = read_payloads(&segments_dir, &locations)?;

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
            for payload in payloads {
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

        // Known-incomplete slots, frontier-first. Bounded to `max_slots` lowest so
        // this stays O(max_slots), not O(backlog).
        let mut wanted: BTreeSet<Slot> = BTreeSet::new();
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

        wanted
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
                        highest_request_index,
                        missing,
                    }
                } else {
                    // Probe target (unknown slot): a HighestWindowIndex(slot, 0)
                    // request discovers whether it exists + its last index.
                    RepairTarget {
                        slot,
                        highest_request_index: Some(0),
                        missing: Vec::new(),
                    }
                }
            })
            .collect()
    }
}

impl WindowInner {
    /// Parse + record one incoming shred (data or coding). Returns the slot,
    /// the erasure-set index, and whether window state actually changed.
    fn record_payload(&mut self, payload: &[u8]) -> Result<(Slot, u32, RecordStatus)> {
        let slot = layout::get_slot(payload).ok_or(WindowError::InvalidShred("missing slot"))?;
        if slot <= self.root {
            return Ok((slot, 0, RecordStatus::Ignored));
        }
        let index = layout::get_index(payload).ok_or(WindowError::InvalidShred("missing index"))?;
        let fec_set_index = layout::get_fec_set_index(payload)
            .ok_or(WindowError::InvalidShred("missing fec set index"))?;

        // `get_flags` yields the data shred's flags, or `InvalidShredType` for a
        // coding shred (which has no flags byte). That's our data-vs-coding split.
        let status = match layout::get_flags(payload) {
            Ok(flags) => self.record_data(slot, index, fec_set_index, flags, payload)?,
            Err(ShredError::InvalidShredType) => {
                self.record_coding(slot, index, fec_set_index, payload)?
            }
            Err(error) => return Err(WindowError::Shred(error.to_string())),
        };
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
        // Set-0 root identifies the completed version (a complete slot
        // received data shred 0, whose set root was recorded on accept).
        // Zero only for malformed rootless input, which upstream
        // sigverify rejects; feed-side root comparison fails visible.
        let merkle_root = meta.set_roots.get(&0).copied().unwrap_or_default();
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
                merkle_root,
            }))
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
            self.resident_slots.insert(slot);
        }
        self.slots.entry(slot).or_insert_with(|| SlotMeta {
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
            let divergent = match meta.set_roots.get(&fec_set_index) {
                Some(&existing) => existing != root,
                None => meta.last_index.is_some_and(|last| index >= last),
            };
            if divergent {
                return self.record_sibling_data(slot, root, index, fec_set_index, flags, payload);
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
        meta.received_height = meta.received_height.max(u64::from(index) + 1);
        meta.received.insert(index);
        // Advance the contiguous received prefix (agave SlotMeta.consumed):
        // amortized O(1) per shred — each index advances the cursor at most once.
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
            if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                batch.num_data = Some(index.saturating_sub(fec_set_index).saturating_add(1));
            }
        }
        Ok(RecordStatus::New)
    }

    /// Record a coding shred — buffered in memory for FEC recovery only, never
    /// persisted. Learns the set's data count from the coding header. A coding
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
            && let Some(meta) = self.slots.get(&slot)
            && meta
                .set_roots
                .get(&fec_set_index)
                .is_some_and(|&existing| existing != root)
        {
            return self.record_sibling_coding(slot, root, index, fec_set_index, payload);
        }
        let num_data = coding_num_data(payload);
        if self.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
            return Ok(RecordStatus::Ignored);
        }
        let meta = self.ensure_slot(slot);
        if let Some(root) = root {
            meta.set_roots.entry(fec_set_index).or_insert(root);
        }
        let batch = meta.batches.entry(fec_set_index).or_default();
        if batch.resolved {
            return Ok(RecordStatus::Ignored);
        }
        if !batch.coding_indexes.insert(index) {
            return Ok(RecordStatus::Duplicate);
        }
        if batch.num_data.is_none() {
            batch.num_data = num_data;
        }
        batch.buffered.push(payload.to_vec());
        Ok(RecordStatus::New)
    }

    /// Retain a conflicting-version DATA shred in its sibling bucket. No
    /// first-wins drop, no primary pollution; bounded with counted evictions.
    /// Data payloads feed the sibling's own per-set recovery batches exactly
    /// like the primary path. A sibling that completes while the primary never
    /// does is PROMOTED into the primary accumulation (P0-7); a sibling
    /// completing under a complete primary surfaces via the completion
    /// counters as fork evidence.
    fn record_sibling_data(
        &mut self,
        slot: Slot,
        root: Hash,
        index: u32,
        fec_set_index: u32,
        flags: ShredFlags,
        payload: &[u8],
    ) -> Result<RecordStatus> {
        let parent_slot = parse_parent_slot(payload, slot).ok();
        let added = payload.len() as u64;
        let first_for_slot = {
            let meta = self.ensure_slot(slot);
            let first = meta.siblings.is_empty();
            if first {
                meta.siblings.push(SiblingVersion {
                    root,
                    parent_slot,
                    last_index: None,
                    received: BTreeSet::new(),
                    consumed: 0,
                    completed_data_indexes: BTreeSet::new(),
                    payloads: Vec::new(),
                    bytes: 0,
                    batches: BTreeMap::new(),
                    coding_bytes: 0,
                    completed: false,
                });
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
                self.sibling_bytes = self.sibling_bytes.saturating_sub(bytes);
                self.sibling_drops = self.sibling_drops.saturating_add(1);
            }
            let meta = self.slots.get_mut(&slot).expect("slot ensured above");
            meta.siblings.push(SiblingVersion {
                root,
                parent_slot,
                last_index: None,
                received: BTreeSet::new(),
                consumed: 0,
                completed_data_indexes: BTreeSet::new(),
                payloads: Vec::new(),
                bytes: 0,
                batches: BTreeMap::new(),
                coding_bytes: 0,
                completed: false,
            });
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
                sibling.parent_slot = sibling.parent_slot.or(parent_slot);
                sibling.received.insert(index);
                sibling.payloads.push(payload.to_vec());
                sibling.bytes += added;
                if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                    sibling.completed_data_indexes.insert(index);
                }
                if flags.contains(ShredFlags::LAST_SHRED_IN_SLOT) && sibling.last_index.is_none() {
                    sibling.last_index = Some(index);
                }
                if index == sibling.consumed {
                    sibling.consumed += 1;
                    while sibling.received.contains(&sibling.consumed) {
                        sibling.consumed += 1;
                    }
                }
                // Feed the sibling's own per-set recovery batch (same
                // discipline as the primary: buffer while unresolved, learn
                // the set's data count from the DATA_COMPLETE shred).
                let batch = sibling.batches.entry(fec_set_index).or_default();
                if !batch.resolved {
                    batch.data_count = batch.data_count.saturating_add(1);
                    batch.buffered.push(payload.to_vec());
                    if flags.contains(ShredFlags::DATA_COMPLETE_SHRED) {
                        batch.num_data =
                            Some(index.saturating_sub(fec_set_index).saturating_add(1));
                    }
                }
                if sibling.is_complete() {
                    sibling.completed = true;
                    resolve_all_sibling_batches(sibling);
                    Step::Completed
                } else {
                    Step::Recorded
                }
            }
        };
        match step {
            Step::Duplicate => return Ok(RecordStatus::Duplicate),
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

    /// The tail of a sibling completion: counters, then promotion if (and
    /// only if) the primary never completed — a complete primary keeps the
    /// replay contract (first-completed version wins on the single-fork
    /// runtime) and the sibling stays as completion evidence.
    fn complete_sibling(&mut self, slot: Slot, root: Hash) -> Result<()> {
        self.sibling_completions = self.sibling_completions.saturating_add(1);
        let primary_stalled = !self.slots.get(&slot).is_some_and(SlotMeta::is_complete);
        if primary_stalled {
            self.promote_sibling(slot, root)?;
        }
        Ok(())
    }

    /// Retain a conflicting-version coding shred: buffered into that
    /// version's OWN per-set recovery batch (mixing versions into one
    /// Reed-Solomon decode corrupts recovery), never the primary's.
    fn record_sibling_coding(
        &mut self,
        slot: Slot,
        root: Hash,
        _index: u32,
        fec_set_index: u32,
        payload: &[u8],
    ) -> Result<RecordStatus> {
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
                meta.siblings.push(SiblingVersion {
                    root,
                    parent_slot: None,
                    last_index: None,
                    received: BTreeSet::new(),
                    consumed: 0,
                    completed_data_indexes: BTreeSet::new(),
                    payloads: Vec::new(),
                    bytes: 0,
                    batches: BTreeMap::new(),
                    coding_bytes: 0,
                    completed: false,
                });
                (first, evicted)
            };
            if first {
                self.sibling_slots = self.sibling_slots.saturating_add(1);
            }
            if let Some(bytes) = evicted_bytes {
                self.sibling_bytes = self.sibling_bytes.saturating_sub(bytes);
                self.sibling_drops = self.sibling_drops.saturating_add(1);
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
                // Evidence-only retention after completion (counted, never
                // buffered — the version already assembled).
                if sibling.bytes + sibling.coding_bytes + added > cap {
                    false
                } else {
                    sibling.coding_bytes += added;
                    true
                }
            } else if sibling.bytes + sibling.coding_bytes + added > cap {
                false
            } else {
                let num_data = coding_num_data(payload);
                let batch = sibling.batches.entry(fec_set_index).or_default();
                if !batch.resolved {
                    batch.coding_indexes.insert(_index);
                    if batch.num_data.is_none() {
                        batch.num_data = num_data;
                    }
                    batch.buffered.push(payload.to_vec());
                    sibling.coding_bytes += added;
                }
                // A resolved batch keeps the coding shred counted as evidence
                // without re-growing a buffer.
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

    /// Swap a completed sibling into the primary accumulation: the primary's
    /// stalled store, batches, and index state are replaced by the sibling's
    /// payloads so `take_slot` can serve the completed version. `completion_
    /// sent` stays `false`, so the caller's normal `finish_insert` publishes
    /// the completion exactly once.
    fn promote_sibling(&mut self, slot: Slot, root: Hash) -> Result<()> {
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
        // Rebuild the primary store from the sibling's payloads. A spilled
        // primary's disk records are reclaimed first; the promoted store is
        // resident (bounded: a completed sibling is at most one slot's shreds).
        let old_locations = {
            let meta = self.slots.get(&slot).expect("slot present above");
            let freed = meta.store.resident_bytes();
            self.resident_bytes = self.resident_bytes.saturating_sub(freed);
            meta.store.locations()
        };
        if !old_locations.is_empty() {
            self.remove_slot_locations(&old_locations)?;
        }
        let mut map = BTreeMap::new();
        let mut set_roots = BTreeMap::new();
        let mut received_height = 0u64;
        for payload in &sibling.payloads {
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
        let added: u64 = map.values().map(|p| p.len() as u64).sum();
        self.sibling_bytes = self
            .sibling_bytes
            .saturating_sub(sibling.bytes + sibling.coding_bytes);
        let meta = self.slots.get_mut(&slot).expect("slot present above");
        meta.parent_slot = sibling.parent_slot;
        meta.last_index = sibling.last_index;
        meta.received_height = received_height;
        meta.received = sibling.received;
        meta.consumed = sibling.consumed;
        meta.completed_data_indexes = sibling.completed_data_indexes;
        meta.store = SlotStore::Resident(map);
        meta.batches = BTreeMap::new();
        meta.set_roots = set_roots;
        meta.completion_sent = false;
        self.resident_bytes = self.resident_bytes.saturating_add(added);
        self.resident_slots.insert(slot);
        self.sibling_promotions = self.sibling_promotions.saturating_add(1);
        Ok(())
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
        let num_data = batch.num_data?;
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
    fn record_recovered(
        &mut self,
        slot: Slot,
        fec_set_index: u32,
        recovered: Vec<Vec<u8>>,
    ) -> Result<()> {
        if slot <= self.root || !self.slots.contains_key(&slot) {
            return Ok(());
        }
        // Recovery runs without the window lock. Another insertion can complete
        // the slot while it is in flight; the completed data set is immutable.
        if self.slots.get(&slot).is_some_and(SlotMeta::is_complete) {
            return Ok(());
        }
        let mut count = 0u64;
        for payload in &recovered {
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
            match self.record_data(slot, index, fec, flags, payload) {
                Ok(RecordStatus::New) => count += 1,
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
            } else {
                match batch.num_data {
                    None => Decision::Skip,
                    Some(num_data) if batch.data_count >= num_data => Decision::NothingToRecover,
                    Some(num_data)
                        if batch.data_count + batch.coding_indexes.len() as u32 >= num_data =>
                    {
                        Decision::Take
                    }
                    Some(_) => Decision::NotYetRecoverable,
                }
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
        slot: Slot,
        root: Hash,
        fec_set_index: u32,
        recovered: Vec<Vec<u8>>,
    ) -> Result<()> {
        if slot <= self.root {
            return Ok(());
        }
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
            for payload in &recovered {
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
                if layout::get_merkle_root(payload) != Some(root) {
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
                sibling.parent_slot = sibling
                    .parent_slot
                    .or(parse_parent_slot(payload, slot).ok());
                sibling.received.insert(index);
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
                if index == sibling.consumed {
                    sibling.consumed += 1;
                    while sibling.received.contains(&sibling.consumed) {
                        sibling.consumed += 1;
                    }
                }
            }
            if sibling.is_complete() && !sibling.completed {
                sibling.completed = true;
                completed_now = true;
                resolve_all_sibling_batches(sibling);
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
        if meta.is_complete() {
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
fn resolve_all_sibling_batches(sibling: &mut SiblingVersion) {
    let mut freed = 0u64;
    for batch in sibling.batches.values_mut() {
        if !batch.resolved {
            batch.resolved = true;
            freed += coding_bytes_in(&batch.buffered);
            batch.buffered = Vec::new();
        }
    }
    sibling.coding_bytes = sibling.coding_bytes.saturating_sub(freed);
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

fn coding_num_data(payload: &[u8]) -> Option<u32> {
    let bytes = payload.get(CODING_NUM_DATA_OFFSET_START..CODING_NUM_DATA_OFFSET_END)?;
    Some(u32::from(u16::from_le_bytes(bytes.try_into().ok()?)))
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

fn decode_slot_entries(
    slot: Slot,
    payloads: Vec<Vec<u8>>,
    completed_data_indexes: &BTreeSet<u32>,
) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    let mut range = Vec::<Vec<u8>>::new();

    for payload in payloads {
        let index =
            layout::get_index(&payload).ok_or(WindowError::InvalidShred("missing index"))?;
        range.push(payload);
        if completed_data_indexes.contains(&index) {
            let bytes = Shredder::deshred(range.iter().map(|payload| payload.as_slice()))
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
        // Coding for a set the completed primary never saw stays ignored
        // (recovery is over; sibling retention here covers data shreds).
        assert_eq!(
            window.insert_payload(tail_coding[0].payload()).unwrap(),
            InsertResult::Ignored
        );
        assert_eq!(window.sibling_stats().shreds, 1);
        // Model recovery that started while incomplete and returned after a
        // concurrent insertion completed the slot.
        window
            .inner
            .lock()
            .unwrap()
            .record_recovered(11, tail_fec, vec![tail_data[0].payload().to_vec()])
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
        let (_, continuation, _) = build_shreds(21, 20, false, last_index + 1);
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
        // conflicting version's shreds are retained as bounded evidence and
        // the primary stays exactly as it was.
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
        let mut completion = None;
        for shred in &b_data {
            if let InsertResult::Completed(c) = window.insert_payload(shred.payload()).unwrap() {
                completion = Some(c);
            }
        }
        // The primary is complete, so the sibling is NOT promoted and no
        // second completion fires for the feed.
        assert!(completion.is_none());
        // B's coding is retained as evidence too (same divergent set root).
        for shred in &b_coding {
            window.insert_payload(shred.payload()).unwrap();
        }
        let stats = window.sibling_stats();
        assert_eq!(stats.slots, 1);
        assert_eq!(stats.shreds, (b_data.len() + b_coding.len()) as u64);
        // The sibling assembled completely (counted), but the complete
        // primary is never displaced: no promotion, no replay effect.
        assert_eq!(stats.completions, 1);
        assert_eq!(stats.promotions, 0);
        assert!(stats.bytes > 0);
        assert_eq!(stats.drops, 0);

        // The primary is untouched: same version root, same decoded entries.
        assert_eq!(window.complete_slots_above_root(), 1);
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
            inner
                .record_recovered(32, fec_set_index, vec![valid_recovered, invalid_recovered])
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
