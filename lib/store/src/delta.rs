//! Mutable delta tier: replay writes land here. A **bounded slab/free-list**
//! over memory-mapped, class-homogeneous segment files. Unlike the old
//! append-only delta (which orphaned the superseded copy of every overwrite and
//! grew unbounded — see `docs/design/bounded-slab-delta.md`), an overwrite of a
//! hot account **recycles** its slot, so total capacity plateaus toward the live
//! working set instead of growing linearly with slots.
//!
//! Concurrency: exactly one writer thread (the flush worker drives
//! `put`/`tombstone`); many reader threads (the execute pool drives `get`). The
//! hot read path takes only the index shard + segment-map read locks. Slot
//! *reuse* would let the writer overwrite bytes a reader is mid-copy, so a freed
//! slot rejoins its class free-list only after every reader pinned before the
//! free has drained — epoch-based reclamation (`crossbeam_epoch`). Segment
//! *unlink* stays `Arc`-guarded: a mid-read reader keeps the inode + mmap alive
//! until it drops its `Arc<Segment>`.
//!
//! Durability is generation-based, not per-write. A snapshot is valid only while
//! every `Loc` it names remains pinned; the store holds superseded locations out
//! of reuse/unlink until a newer checksummed generation is atomically published
//! (audit P0-4). Free-lists are NOT serialized; `restore` rebuilds them by
//! scanning each class-homogeneous segment's slot grid against occupied slots.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crossbeam_epoch as epoch;
use memmap2::{MmapMut, MmapOptions};
use serde::{
    Deserialize, Serialize,
    de::Error as _,
    de::{SeqAccess, Visitor},
    ser::{SerializeSeq, SerializeStruct},
};
use solana_pubkey::Pubkey;

use crate::base::SHARD_COUNT;
use crate::encode;
use crate::error::{Result, StoreError};
use crate::store::AccountView;

/// Target capacity for a fresh slab segment; the real capacity is this rounded
/// down to a whole number of the class's slots (at least one slot). A dedicated
/// (oversized-record) segment is sized to its single record.
const DEFAULT_SEGMENT_CAPACITY: usize = 128 * 1024 * 1024;

/// Number of fine 64 B-granularity classes (64 B, 128 B, … 1 KiB).
const FINE_CLASSES: u16 = 16;
/// Smallest power-of-two class above the fine range (2^11 = 2 KiB).
const FIRST_POW2_EXP: u32 = 11;
/// Largest normal (slab) class: 2^20 = 1 MiB. A record larger than this takes
/// the dedicated one-record-segment path.
const LAST_POW2_EXP: u32 = 20;
/// Total slab classes: 16 fine + (2^11 … 2^20) powers of two.
const SLAB_CLASSES: u16 = FINE_CLASSES + (LAST_POW2_EXP - FIRST_POW2_EXP + 1) as u16;
/// Sentinel `class` for a dedicated one-record segment.
const DEDICATED: u16 = u16::MAX;

/// Restore limits are format guards, not tuning knobs. The largest observed
/// mainnet generation is far below these values; they prevent a checksummed but
/// forged state file from turning counts into unbounded allocation or work.
pub(crate) const MAX_DELTA_SEGMENTS: usize = 1_000_000;
pub(crate) const MAX_DELTA_INDEX_ENTRIES: usize = 100_000_000;
const MAX_DELTA_SEGMENT_BYTES: u64 = DEFAULT_SEGMENT_CAPACITY as u64;
const MAX_DELTA_CAPACITY_BYTES: u64 = 16 * 1024 * 1024 * 1024 * 1024;
/// Restore rejects implausibly sparse geometry before opening files or building
/// allocator metadata. Free space is range-compressed, but this also bounds all
/// later per-slot accounting over a checksummed yet untrusted generation.
const MAX_DELTA_RESTORE_SLOTS: u64 = 100_000_000;

/// The byte width of a slab class's slot. Fixed per class so restore and
/// free-list rebuild are deterministic without reading record headers.
fn class_slot_size(class: u16) -> u32 {
    assert!(class < SLAB_CLASSES, "class {class} out of range");
    if class < FINE_CLASSES {
        (class as u32 + 1) * 64
    } else {
        1u32 << (FIRST_POW2_EXP + (class - FINE_CLASSES) as u32)
    }
}

/// Where a record of `len` bytes goes: a slab class (fixed slot width) or a
/// dedicated one-record segment for anything above the largest slab class.
enum Placement {
    Slab { class: u16, slot_size: u32 },
    Dedicated,
}

fn placement_of(len: usize) -> Placement {
    if len <= (FINE_CLASSES as usize) * 64 {
        let class = (len.max(1).div_ceil(64) - 1) as u16;
        Placement::Slab {
            class,
            slot_size: class_slot_size(class),
        }
    } else if len <= (1usize << LAST_POW2_EXP) {
        let pow2 = len.next_power_of_two().max(1 << FIRST_POW2_EXP);
        let class = FINE_CLASSES + (pow2.trailing_zeros() - FIRST_POW2_EXP) as u16;
        Placement::Slab {
            class,
            slot_size: class_slot_size(class),
        }
    } else {
        Placement::Dedicated
    }
}

/// A delta location, or a tombstone hiding a base account. `size` is the true
/// record length (≤ the slot width); `class`/`slot_size` identify the slot grid;
/// `generation` bumps on every (re)allocation of the same `(seg, slot)`, guarding ABA
/// on the optimistic read re-check.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Loc {
    Live {
        seg: u32,
        slot: u32,
        size: u32,
        class: u16,
        slot_size: u32,
        generation: u32,
    },
    Tomb,
}

impl Loc {
    fn offset(&self) -> Option<usize> {
        match self {
            Loc::Live {
                slot, slot_size, ..
            } => Some(*slot as usize * *slot_size as usize),
            Loc::Tomb => None,
        }
    }
}

/// Result of resolving a pubkey against the delta.
pub(crate) enum Lookup {
    /// Not written in the delta — the store should fall through to the base.
    NotInDelta,
    /// Tombstoned — the account is deleted; do not consult the base.
    Deleted,
    Found(AccountView),
}

/// One memory-mapped, class-homogeneous segment file. Bytes are accessed through
/// `ptr` (captured from `as_mut_ptr`); a single writer writes freshly-(re)allocated
/// slots while readers copy committed records — reuse safety is enforced by the
/// epoch-reclamation deferral in [`Delta`], not here.
struct Segment {
    // Keeps the mapping alive for the lifetime of `ptr`; not read directly.
    #[allow(dead_code)]
    mmap: MmapMut,
    ptr: *mut u8,
    capacity: usize,
}

// SAFETY: the raw `ptr` aliases `mmap`'s region; concurrent access to a given
// slot's bytes is serialized by epoch reclamation (a slot is not reused while a
// reader that could observe it is pinned).
unsafe impl Send for Segment {}
unsafe impl Sync for Segment {}

impl Segment {
    fn filename(id: u32) -> String {
        format!("seg_{:06}.dat", id)
    }

    /// Create a segment file of `capacity` bytes, proving disk runway first and
    /// (on Linux) reserving the blocks so a later mmap store can't SIGBUS.
    fn create(dir: &Path, id: u32, capacity: usize) -> Result<Self> {
        ensure_disk_runway(dir, capacity as u64)?;
        let path = dir.join(Self::filename(id));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        file.set_len(capacity as u64)?;
        reserve_blocks(&file, capacity as u64)?;
        // A durable generation may reference this segment immediately. Sync the
        // inode + directory entry at creation; later checkpoints msync record
        // bytes before publishing state.bin.
        file.sync_all()?;
        std::fs::File::open(dir)?.sync_all()?;
        // SAFETY: we own this freshly-created file exclusively.
        let mut mmap = unsafe { MmapOptions::new().map_mut(&file)? };
        let ptr = mmap.as_mut_ptr();
        Ok(Self {
            mmap,
            ptr,
            capacity,
        })
    }

    fn open(dir: &Path, id: u32, capacity: usize) -> Result<Self> {
        let path = dir.join(Self::filename(id));
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        // Segments are fully sized + fallocated at create, so a shorter file on
        // restore is a torn/corrupt store — fail loud here (the store is a
        // derived artifact; rebuild) instead of zero-extending and surfacing as
        // a Malformed record mid-replay, far from the cause.
        let on_disk = file.metadata()?.len();
        if on_disk != capacity as u64 {
            return Err(StoreError::Corrupt(format!(
                "segment {} length differs from recorded capacity ({on_disk} != {capacity})",
                path.display()
            )));
        }
        // SAFETY: the store owns the exactly sized segment file exclusively.
        let mut mmap = unsafe { MmapOptions::new().len(capacity).map_mut(&file)? };
        let ptr = mmap.as_mut_ptr();
        Ok(Self {
            mmap,
            ptr,
            capacity,
        })
    }

    fn read(&self, off: usize, len: usize) -> &[u8] {
        assert!(
            off.checked_add(len).is_some_and(|end| end <= self.capacity),
            "delta read out of segment bounds"
        );
        // SAFETY: `off..off+len` is a committed record; the slot is not reused
        // while this reader is epoch-pinned.
        unsafe { std::slice::from_raw_parts(self.ptr.add(off), len) }
    }

    fn write_at(&self, off: usize, bytes: &[u8]) {
        assert!(
            off.checked_add(bytes.len())
                .is_some_and(|end| end <= self.capacity),
            "delta write out of segment bounds"
        );
        // SAFETY: single writer; `off..` is a freshly-(re)allocated slot, which
        // epoch reclamation guarantees no reader can currently observe.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(off), bytes.len());
        }
    }

    fn flush(&self) -> std::io::Result<()> {
        self.mmap.flush()
    }
}

/// A freed-and-quiesced slot ready to be handed back out. `generation` is the
/// generation to stamp on its next allocation.
#[derive(Clone, Copy)]
struct FreeSlot {
    seg: u32,
    slot: u32,
    generation: u32,
}

/// A half-open run of generation-zero slots reconstructed at restore. Runtime
/// frees retain their ABA generation in `FreeSlot`; pristine disk gaps do not
/// need one `FreeSlot` allocation per physical slot.
struct FreeRange {
    seg: u32,
    next: u32,
    end: u32,
}

/// Per-class allocation cursor + free-list.
#[derive(Default)]
struct ClassState {
    active_seg: Option<u32>,
    bump_next: u32,
    free: Vec<FreeSlot>,
    restored_free: Vec<FreeRange>,
}

/// Per-segment bookkeeping the writer consults to unlink a drained segment.
struct SegInfo {
    class: u16,
    slot_size: u32,
    slot_capacity: u32,
    occupied: u32,
    capacity: u64,
}

/// Writer-side allocation state. Mutated by the single writer under `put`/
/// `tombstone`, and by epoch-deferred reclaim closures returning quiesced slots
/// to their class free-list. Shared via `Arc<Mutex<_>>` so those `'static`
/// closures can reach it. NOTE: reader threads CAN execute the deferred reclaim
/// closures (crossbeam-epoch runs collection on whichever thread pins next), so
/// a reader may briefly take this Mutex mid-`get` — keep holds short and never
/// hold it across segment-creation syscalls longer than necessary.
struct AllocState {
    dir: PathBuf,
    seg_capacity: usize,
    next_id: u32,
    classes: Vec<ClassState>,
    segs: HashMap<u32, SegInfo>,
    // Aggregate counters (see `DeltaStats`).
    alive_bytes: u64,
    occupied_slot_bytes: u64,
    pending_free_bytes: u64,
    capacity_bytes: u64,
    allocations: u64,
    reused: u64,
}

/// A slot the writer has logically freed (index repointed away) but which is not
/// yet reusable — an epoch-deferred closure returns it once readers drain.
struct PendingFree {
    class: u16,
    slot: FreeSlot,
    slot_size: u32,
}

/// A slot allocated + written but not yet published to the index. Readers
/// cannot observe it; `Delta::publish` makes it live, `Delta::release` rolls it
/// back. Lets `commit_slot` stage a whole slot's records before repointing any
/// index entry — the transactional preflight (audit P0-4B).
pub(crate) struct Reservation {
    loc: Loc,
}

impl AllocState {
    fn new(dir: PathBuf, seg_capacity: usize) -> Self {
        AllocState {
            dir,
            seg_capacity,
            next_id: 0,
            classes: (0..SLAB_CLASSES).map(|_| ClassState::default()).collect(),
            segs: HashMap::new(),
            alive_bytes: 0,
            occupied_slot_bytes: 0,
            pending_free_bytes: 0,
            capacity_bytes: 0,
            allocations: 0,
            reused: 0,
        }
    }

    /// Allocate a slot for a `record_len`-byte record. Returns the target
    /// segment id, byte offset, and the `Loc` fields to record. Creates a new
    /// segment (proving disk runway) when a slab class has neither a free slot
    /// nor room in its active segment.
    fn alloc(
        &mut self,
        segments: &RwLock<HashMap<u32, Arc<Segment>>>,
        record_len: usize,
    ) -> Result<(u32, usize, Loc)> {
        self.allocations += 1;
        match placement_of(record_len) {
            Placement::Dedicated => {
                let id =
                    self.create_segment(segments, DEDICATED, record_len as u32, 1, record_len)?;
                let info = self.segs.get_mut(&id).expect("just created");
                info.occupied = 1;
                self.occupied_slot_bytes += record_len as u64;
                self.alive_bytes += record_len as u64;
                Ok((
                    id,
                    0,
                    Loc::Live {
                        seg: id,
                        slot: 0,
                        size: record_len as u32,
                        class: DEDICATED,
                        slot_size: record_len as u32,
                        generation: 0,
                    },
                ))
            }
            Placement::Slab { class, slot_size } => {
                let (seg, slot, generation) = self.alloc_slab_slot(segments, class, slot_size)?;
                self.segs
                    .get_mut(&seg)
                    .expect("slab segment present")
                    .occupied += 1;
                self.occupied_slot_bytes += slot_size as u64;
                self.alive_bytes += record_len as u64;
                let off = slot as usize * slot_size as usize;
                Ok((
                    seg,
                    off,
                    Loc::Live {
                        seg,
                        slot,
                        size: record_len as u32,
                        class,
                        slot_size,
                        generation,
                    },
                ))
            }
        }
    }

    fn alloc_slab_slot(
        &mut self,
        segments: &RwLock<HashMap<u32, Arc<Segment>>>,
        class: u16,
        slot_size: u32,
    ) -> Result<(u32, u32, u32)> {
        if let Some(fs) = self.classes[class as usize].free.pop() {
            self.reused += 1;
            return Ok((fs.seg, fs.slot, fs.generation));
        }
        if let Some(range) = self.classes[class as usize].restored_free.last_mut() {
            let slot = range.next;
            range.next += 1;
            let seg = range.seg;
            if range.next == range.end {
                self.classes[class as usize].restored_free.pop();
            }
            self.reused += 1;
            return Ok((seg, slot, 0));
        }
        // Bump-allocate from the class's active segment, creating one if needed.
        let need_new = match self.classes[class as usize].active_seg {
            Some(id) => {
                let info = self.segs.get(&id).expect("active segment present");
                self.classes[class as usize].bump_next >= info.slot_capacity
            }
            None => true,
        };
        if need_new {
            let slot_cap = (self.seg_capacity / slot_size as usize).max(1);
            let capacity = slot_cap * slot_size as usize;
            let id = self.create_segment(segments, class, slot_size, slot_cap as u32, capacity)?;
            self.classes[class as usize].active_seg = Some(id);
            self.classes[class as usize].bump_next = 0;
        }
        let id = self.classes[class as usize]
            .active_seg
            .expect("active segment just ensured");
        let slot = self.classes[class as usize].bump_next;
        self.classes[class as usize].bump_next += 1;
        Ok((id, slot, 0))
    }

    fn create_segment(
        &mut self,
        segments: &RwLock<HashMap<u32, Arc<Segment>>>,
        class: u16,
        slot_size: u32,
        slot_capacity: u32,
        capacity: usize,
    ) -> Result<u32> {
        let id = self.next_id;
        self.next_id += 1;
        let seg = Arc::new(Segment::create(&self.dir, id, capacity)?);
        segments.write().unwrap().insert(id, seg);
        self.segs.insert(
            id,
            SegInfo {
                class,
                slot_size,
                slot_capacity,
                occupied: 0,
                capacity: capacity as u64,
            },
        );
        self.capacity_bytes += capacity as u64;
        Ok(id)
    }

    /// Account for freeing `loc`'s slot (its index entry is already repointed).
    /// Returns a `PendingFree` when the slot should rejoin the free-list after
    /// reader quiescence; `None` when the slot was reclaimed synchronously
    /// (dedicated segment, or the slot drained its slab segment → unlinked).
    fn free(
        &mut self,
        segments: &RwLock<HashMap<u32, Arc<Segment>>>,
        loc: Loc,
    ) -> Option<PendingFree> {
        let Loc::Live {
            seg,
            slot,
            size,
            class,
            slot_size,
            generation,
        } = loc
        else {
            return None;
        };
        self.occupied_slot_bytes = self.occupied_slot_bytes.saturating_sub(slot_size as u64);
        self.alive_bytes = self.alive_bytes.saturating_sub(size as u64);

        let (occupied_now, is_active) = {
            // Segment already unlinked (its slots were all dead) — nothing to
            // account beyond the byte counters above.
            let info = self.segs.get_mut(&seg)?;
            info.occupied = info.occupied.saturating_sub(1);
            let is_active =
                self.classes.get(class as usize).and_then(|c| c.active_seg) == Some(seg);
            (info.occupied, is_active)
        };

        // Dedicated segments are never reused; a drained non-active slab segment
        // is unlinked (Arc keeps a mid-read reader's mmap alive).
        if class == DEDICATED || (occupied_now == 0 && !is_active) {
            self.unlink_segment(segments, seg);
            return None;
        }

        self.pending_free_bytes += slot_size as u64;
        Some(PendingFree {
            class,
            slot: FreeSlot {
                seg,
                slot,
                generation: generation.wrapping_add(1),
            },
            slot_size,
        })
    }

    /// Return a quiesced slot to its class free-list (or drop it if its segment
    /// was unlinked in the interim). Called from the epoch-deferred closure.
    fn reclaim(&mut self, pending: PendingFree) {
        self.pending_free_bytes = self
            .pending_free_bytes
            .saturating_sub(pending.slot_size as u64);
        if self.segs.contains_key(&pending.slot.seg) {
            self.classes[pending.class as usize].free.push(pending.slot);
        }
    }

    fn unlink_segment(&mut self, segments: &RwLock<HashMap<u32, Arc<Segment>>>, seg: u32) {
        if let Some(info) = self.segs.remove(&seg) {
            self.capacity_bytes = self.capacity_bytes.saturating_sub(info.capacity);
            if (info.class as usize) < self.classes.len() {
                let cs = &mut self.classes[info.class as usize];
                if cs.active_seg == Some(seg) {
                    cs.active_seg = None;
                    cs.bump_next = 0;
                }
                cs.free.retain(|fs| fs.seg != seg);
                cs.restored_free.retain(|range| range.seg != seg);
            }
        }
        // Drop the mmap Arc from the shared table; a mid-read reader keeps its
        // own clone (and the inode) alive until it finishes.
        segments.write().unwrap().remove(&seg);
        let _ = fs::remove_file(self.dir.join(Segment::filename(seg)));
    }
}

/// Serializable delta state persisted in each periodic generation with the slot
/// checkpoint. Free-lists + bump cursors are not persisted; `restore` rebuilds them.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub(crate) struct DeltaSnapshot {
    segments: RestoredSegments,
    index: RestoredIndex,
    next_id: u32,
    extra_len: i64,
}

#[derive(Serialize)]
struct RestoredSegments(Vec<SegMeta>);

impl<'de> Deserialize<'de> for RestoredSegments {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct SegmentsVisitor;

        impl<'de> Visitor<'de> for SegmentsVisitor {
            type Value = RestoredSegments;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a bounded, segment-id-ordered sequence")
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let declared = sequence
                    .size_hint()
                    .ok_or_else(|| A::Error::custom("delta segment count is absent"))?;
                if declared > MAX_DELTA_SEGMENTS {
                    return Err(A::Error::custom(format!(
                        "delta has {declared} segments, limit is {MAX_DELTA_SEGMENTS}"
                    )));
                }
                // Do not reserve from an untrusted count. Each element must be
                // present in the remaining decoder input before the Vec grows.
                let mut segments = Vec::new();
                let mut previous = None;
                while let Some(segment) = sequence.next_element::<SegMeta>()? {
                    if segments.len() == declared {
                        return Err(A::Error::custom("delta segment count exceeds declaration"));
                    }
                    if previous.is_some_and(|id| id >= segment.id) {
                        return Err(A::Error::custom(
                            "delta segments are duplicate or not in stable id order",
                        ));
                    }
                    previous = Some(segment.id);
                    segments.push(segment);
                }
                if segments.len() != declared {
                    return Err(A::Error::custom("delta segment count is truncated"));
                }
                Ok(RestoredSegments(segments))
            }
        }

        deserializer.deserialize_seq(SegmentsVisitor)
    }
}

struct RestoredIndex(Vec<HashMap<[u8; 32], Loc>>);

impl Serialize for RestoredIndex {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let len = self.0.iter().try_fold(0usize, |count, shard| {
            count
                .checked_add(shard.len())
                .ok_or_else(|| serde::ser::Error::custom("delta index count overflow"))
        })?;
        let mut sequence = serializer.serialize_seq(Some(len))?;
        for shard in &self.0 {
            let mut entries = shard
                .iter()
                .map(|(key, loc)| (*key, *loc))
                .collect::<Vec<_>>();
            entries.sort_unstable_by_key(|(key, _)| *key);
            for entry in entries {
                sequence.serialize_element(&entry)?;
            }
        }
        sequence.end()
    }
}

impl<'de> Deserialize<'de> for RestoredIndex {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct IndexVisitor;

        impl<'de> Visitor<'de> for IndexVisitor {
            type Value = RestoredIndex;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a sequence of delta index entries")
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let declared = sequence
                    .size_hint()
                    .ok_or_else(|| A::Error::custom("delta index count is absent"))?;
                if declared > MAX_DELTA_INDEX_ENTRIES {
                    return Err(A::Error::custom(format!(
                        "delta index has {declared} entries, limit is {MAX_DELTA_INDEX_ENTRIES}"
                    )));
                }
                let mut shards = (0..SHARD_COUNT).map(|_| HashMap::new()).collect::<Vec<_>>();
                let mut previous = None;
                let mut count = 0usize;
                while let Some((pubkey, loc)) = sequence.next_element::<([u8; 32], Loc)>()? {
                    if count == declared {
                        return Err(A::Error::custom("delta index count exceeds declaration"));
                    }
                    if previous.is_some_and(|key| key >= pubkey) {
                        return Err(A::Error::custom(
                            "delta index entries are duplicate or not in canonical pubkey order",
                        ));
                    }
                    shards[pubkey[0] as usize].insert(pubkey, loc);
                    previous = Some(pubkey);
                    count += 1;
                }
                if count != declared {
                    return Err(A::Error::custom("delta index count is truncated"));
                }
                Ok(RestoredIndex(shards))
            }
        }

        deserializer.deserialize_seq(IndexVisitor)
    }
}

pub(crate) struct DeltaSnapshotRef<'a> {
    delta: &'a Delta,
}

struct IndexRef<'a>(&'a Delta);

impl Serialize for IndexRef<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let len: usize = self
            .0
            .index
            .iter()
            .try_fold(0usize, |count, shard| {
                count.checked_add(shard.read().unwrap().len())
            })
            .ok_or_else(|| serde::ser::Error::custom("delta index count overflow"))?;
        if len > MAX_DELTA_INDEX_ENTRIES {
            return Err(serde::ser::Error::custom(format!(
                "delta index has {len} entries, limit is {MAX_DELTA_INDEX_ENTRIES}"
            )));
        }
        let mut sequence = serializer.serialize_seq(Some(len))?;
        for shard in &self.0.index {
            let shard = shard.read().unwrap();
            let mut entries = shard
                .iter()
                .map(|(key, loc)| (*key, *loc))
                .collect::<Vec<_>>();
            entries.sort_unstable_by_key(|(key, _)| *key);
            for entry in entries {
                sequence.serialize_element(&entry)?;
            }
        }
        sequence.end()
    }
}

impl Serialize for DeltaSnapshotRef<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut referenced_segments = HashSet::new();
        for shard in &self.delta.index {
            for loc in shard.read().unwrap().values() {
                if let Loc::Live { seg, .. } = loc {
                    referenced_segments.insert(*seg);
                }
            }
        }
        let (segments, next_id) = {
            let state = self.delta.alloc.lock().unwrap();
            let mut segments = referenced_segments
                .iter()
                .map(|id| {
                    let info = state.segs.get(id).expect("index segment present");
                    SegMeta {
                        id: *id,
                        capacity: info.capacity,
                        class: info.class,
                        slot_size: info.slot_size,
                    }
                })
                .collect::<Vec<_>>();
            if segments.len() > MAX_DELTA_SEGMENTS {
                return Err(serde::ser::Error::custom(format!(
                    "delta has {} segments, limit is {MAX_DELTA_SEGMENTS}",
                    segments.len()
                )));
            }
            segments.sort_unstable_by_key(|segment| segment.id);
            (segments, state.next_id)
        };
        let mut snapshot = serializer.serialize_struct("DeltaSnapshot", 4)?;
        snapshot.serialize_field("segments", &segments)?;
        snapshot.serialize_field("index", &IndexRef(self.delta))?;
        snapshot.serialize_field("next_id", &next_id)?;
        snapshot.serialize_field("extra_len", &self.delta.extra_len.load(Ordering::Relaxed))?;
        snapshot.end()
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct SegMeta {
    id: u32,
    capacity: u64,
    class: u16,
    slot_size: u32,
}

pub(crate) struct DeltaStats {
    pub segments: usize,
    pub alive_bytes: u64,
    pub capacity_bytes: u64,
    pub occupied_slot_bytes: u64,
    pub pending_free_bytes: u64,
    pub allocations: u64,
    pub reused: u64,
    pub read_retries: u64,
}

pub(crate) struct Delta {
    dir: PathBuf,
    segments: RwLock<HashMap<u32, Arc<Segment>>>,
    alloc: Arc<Mutex<AllocState>>,
    index: Vec<RwLock<HashMap<[u8; 32], Loc>>>,
    /// Net change to the resolvable-account count vs the base (informational).
    extra_len: AtomicI64,
    /// Optimistic-read retries (reuse/read contention health). Read-path atomic.
    read_retries: AtomicU64,
    /// Superseded locations that may still be referenced by the last durable
    /// `state.bin` generation. They cannot enter reader-epoch reclamation (and
    /// therefore cannot be reused/unlinked) until a newer generation is
    /// atomically published. Single writer, but a Mutex keeps the ownership
    /// boundary explicit for checkpoint code.
    generation_pins: Mutex<Vec<Loc>>,
    generation_pending_bytes: AtomicU64,
    /// Test-only fault injection: successful `reserve` calls remaining before
    /// one injected failure (-1 = disabled).
    #[cfg(test)]
    fail_reserve_after: AtomicI64,
}

fn new_index() -> Vec<RwLock<HashMap<[u8; 32], Loc>>> {
    (0..SHARD_COUNT)
        .map(|_| RwLock::new(HashMap::new()))
        .collect()
}

/// Remove orphan segment files from a prior un-checkpointed run.
fn clean_segments(dir: &Path) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)?.flatten() {
        let path = entry.path();
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("seg_") && n.ends_with(".dat"))
        {
            let _ = fs::remove_file(&path);
        }
    }
    Ok(())
}

/// Remove segment files not named by the durable generation being restored.
/// They are either post-generation COW writes from an unclean run or old pinned
/// segments released after the state rename. `next_id` in the snapshot prevents
/// name reuse either way, but deleting them here reclaims disk immediately.
fn clean_unlisted_segments(dir: &Path, listed: &HashSet<u32>) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)?.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(id) = name
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dat"))
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        if !listed.contains(&id) {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

/// Prove the filesystem has at least `bytes` of runway before creating a
/// segment, so segment growth fails loud rather than SIGBUS-ing on a full disk.
fn ensure_disk_runway(dir: &Path, bytes: u64) -> Result<()> {
    let available = disk_available(dir)?;
    if available < bytes {
        return Err(StoreError::DiskExhausted {
            needed: bytes,
            available,
        });
    }
    Ok(())
}

/// Bytes available to an unprivileged writer on the filesystem backing `dir`.
pub(crate) fn disk_available(dir: &Path) -> Result<u64> {
    let st = rustix::fs::statvfs(dir).map_err(std::io::Error::from)?;
    Ok(st.f_bavail.saturating_mul(st.f_frsize))
}

/// Reserve the backing blocks for a freshly-sized segment. On Linux `fallocate`
/// actually allocates the extents (so a subsequent mmap store cannot SIGBUS);
/// elsewhere `set_len` + the runway check above is the guard.
#[cfg(target_os = "linux")]
fn reserve_blocks(file: &std::fs::File, len: u64) -> Result<()> {
    use rustix::fs::FallocateFlags;
    rustix::fs::fallocate(file, FallocateFlags::empty(), 0, len).map_err(std::io::Error::from)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn reserve_blocks(_file: &std::fs::File, _len: u64) -> Result<()> {
    Ok(())
}

impl Delta {
    pub(crate) fn snapshot_ref(&self) -> DeltaSnapshotRef<'_> {
        DeltaSnapshotRef { delta: self }
    }

    /// Conservative peak heap used while serializing one generation: a full
    /// referenced-segment set, stable metadata vector, and one shard's sorted
    /// `(pubkey, Loc)` scratch. Serialization visits shards one at a time.
    pub(crate) fn snapshot_scratch_bytes(&self) -> Option<usize> {
        const HASH_SET_ENTRY_OVERHEAD: usize = 32;
        let mut entries = 0usize;
        let mut max_shard = 0usize;
        for shard in &self.index {
            let len = shard.read().ok()?.len();
            entries = entries.checked_add(len)?;
            max_shard = max_shard.max(len);
        }
        let segments = self.alloc.lock().ok()?.segs.len();
        entries
            .checked_mul(std::mem::size_of::<u32>() + HASH_SET_ENTRY_OVERHEAD)
            .and_then(|bytes| {
                bytes.checked_add(segments.checked_mul(std::mem::size_of::<SegMeta>())?)
            })
            .and_then(|bytes| {
                bytes.checked_add(max_shard.checked_mul(std::mem::size_of::<([u8; 32], Loc)>())?)
            })
    }
    /// A fresh, empty delta. Clears any orphan segment files first.
    pub(crate) fn create(dir: &Path) -> Result<Self> {
        Self::create_with_capacity(dir, DEFAULT_SEGMENT_CAPACITY)
    }

    pub(crate) fn create_with_capacity(dir: &Path, capacity: usize) -> Result<Self> {
        fs::create_dir_all(dir)?;
        clean_segments(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            segments: RwLock::new(HashMap::new()),
            alloc: Arc::new(Mutex::new(AllocState::new(dir.to_path_buf(), capacity))),
            index: new_index(),
            extra_len: AtomicI64::new(0),
            read_retries: AtomicU64::new(0),
            generation_pins: Mutex::new(Vec::new()),
            generation_pending_bytes: AtomicU64::new(0),
            #[cfg(test)]
            fail_reserve_after: AtomicI64::new(-1),
        })
    }

    /// Reload a delta from a persisted snapshot, rebuilding free-lists by
    /// subtracting the sorted occupied slots from each segment's grid and
    /// unlinking any fully-dead segment. Gaps remain compact ranges rather than
    /// one retained `FreeSlot` per physical slot.
    pub(crate) fn restore(dir: &Path, snap: DeltaSnapshot) -> Result<Self> {
        let mut total_capacity = 0u64;
        let mut total_slots = 0u64;
        for sm in &snap.segments.0 {
            if sm.capacity == 0 || sm.capacity > MAX_DELTA_SEGMENT_BYTES {
                return Err(StoreError::Corrupt(format!(
                    "delta segment {} capacity {} is outside 1..={MAX_DELTA_SEGMENT_BYTES}",
                    sm.id, sm.capacity
                )));
            }
            if sm.class != DEDICATED {
                if sm.class >= SLAB_CLASSES || sm.slot_size != class_slot_size(sm.class) {
                    return Err(StoreError::Corrupt(format!(
                        "delta segment {} has invalid class/slot size {}/{}",
                        sm.id, sm.class, sm.slot_size
                    )));
                }
                if sm.capacity % sm.slot_size as u64 != 0 {
                    return Err(StoreError::Corrupt(format!(
                        "delta segment {} capacity is not slot-aligned",
                        sm.id
                    )));
                }
            } else if sm.slot_size as u64 != sm.capacity {
                return Err(StoreError::Corrupt(format!(
                    "dedicated delta segment {} slot size disagrees with capacity",
                    sm.id
                )));
            }
            let slots = if sm.class == DEDICATED {
                1
            } else {
                sm.capacity / sm.slot_size as u64
            };
            total_slots = total_slots
                .checked_add(slots)
                .ok_or_else(|| StoreError::Corrupt("delta slot capacity sum overflow".into()))?;
            if total_slots > MAX_DELTA_RESTORE_SLOTS {
                return Err(StoreError::Corrupt(format!(
                    "delta has {total_slots} physical slots, restore limit is {MAX_DELTA_RESTORE_SLOTS}"
                )));
            }
            total_capacity = total_capacity
                .checked_add(sm.capacity)
                .ok_or_else(|| StoreError::Corrupt("delta segment capacity sum overflow".into()))?;
            if total_capacity > MAX_DELTA_CAPACITY_BYTES {
                return Err(StoreError::Corrupt(format!(
                    "delta capacity {total_capacity} exceeds {MAX_DELTA_CAPACITY_BYTES}"
                )));
            }
        }
        if snap
            .segments
            .0
            .last()
            .is_some_and(|segment| snap.next_id <= segment.id)
        {
            return Err(StoreError::Corrupt(
                "delta next_id does not follow the stable segment range".into(),
            ));
        }

        // Validate every logical location against immutable segment geometry
        // before opening mmaps, cleaning files, or allocating free-space state.
        // The occupied vectors are bounded by the already-decoded index count
        // and are reused directly to reconstruct compact free ranges.
        let mut occupied_slots: HashMap<u32, Vec<u32>> = HashMap::new();
        for shard in &snap.index.0 {
            for loc in shard.values() {
                let Loc::Live {
                    seg,
                    slot,
                    size,
                    class,
                    slot_size,
                    ..
                } = loc
                else {
                    continue;
                };
                let segment_index = snap
                    .segments
                    .0
                    .binary_search_by_key(seg, |segment| segment.id)
                    .map_err(|_| {
                        StoreError::Corrupt(format!("delta index references missing segment {seg}"))
                    })?;
                let sm = &snap.segments.0[segment_index];
                if *class != sm.class || *slot_size != sm.slot_size {
                    return Err(StoreError::Corrupt(format!(
                        "delta location in segment {seg} has class/slot size {class}/{slot_size}, expected {}/{}",
                        sm.class, sm.slot_size
                    )));
                }
                if *size < encode::HEADER_LEN as u32 || *size > *slot_size {
                    return Err(StoreError::Corrupt(format!(
                        "delta location in segment {seg} has invalid record size {size} for slot size {slot_size}"
                    )));
                }
                let slot_capacity = if sm.class == DEDICATED {
                    1
                } else {
                    (sm.capacity / sm.slot_size as u64) as u32
                };
                if *slot >= slot_capacity {
                    return Err(StoreError::Corrupt(format!(
                        "delta location in segment {seg} has slot {slot}, capacity is {slot_capacity}"
                    )));
                }
                match placement_of(*size as usize) {
                    Placement::Dedicated
                        if *class == DEDICATED && *slot == 0 && *size == *slot_size => {}
                    Placement::Slab {
                        class: expected_class,
                        slot_size: expected_size,
                    } if *class == expected_class && *slot_size == expected_size => {}
                    _ => {
                        return Err(StoreError::Corrupt(format!(
                            "delta location in segment {seg} does not match record placement"
                        )));
                    }
                }
                occupied_slots.entry(*seg).or_default().push(*slot);
            }
        }
        for (seg, slots) in &mut occupied_slots {
            slots.sort_unstable();
            if slots.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(StoreError::Corrupt(format!(
                    "delta index aliases physical slot in segment {seg}"
                )));
            }
        }

        let listed: HashSet<u32> = snap.segments.0.iter().map(|sm| sm.id).collect();
        clean_unlisted_segments(dir, &listed)?;
        let segments: RwLock<HashMap<u32, Arc<Segment>>> = RwLock::new(HashMap::new());
        let mut state = AllocState::new(dir.to_path_buf(), DEFAULT_SEGMENT_CAPACITY);
        state.next_id = snap.next_id;

        for sm in &snap.segments.0 {
            let seg = Segment::open(dir, sm.id, sm.capacity as usize)?;
            segments.write().unwrap().insert(sm.id, Arc::new(seg));
            let slot_capacity = if sm.class == DEDICATED {
                1
            } else {
                (sm.capacity / sm.slot_size as u64) as u32
            };
            state.segs.insert(
                sm.id,
                SegInfo {
                    class: sm.class,
                    slot_size: sm.slot_size,
                    slot_capacity,
                    occupied: 0,
                    capacity: sm.capacity,
                },
            );
            state.capacity_bytes += sm.capacity;
        }

        // Geometry is now trusted for this restore attempt. Tally bytes without
        // allocating another occupied-slot representation.
        for shard in &snap.index.0 {
            for loc in shard.values() {
                if let Loc::Live {
                    seg,
                    size,
                    slot_size,
                    ..
                } = loc
                {
                    state.segs.get_mut(seg).expect("validated segment").occupied += 1;
                    state.occupied_slot_bytes += *slot_size as u64;
                    state.alive_bytes += *size as u64;
                }
            }
        }
        let index = snap
            .index
            .0
            .into_iter()
            .map(RwLock::new)
            .collect::<Vec<_>>();

        // Every non-indexed run of a surviving segment is free; a segment with
        // no live slots is unlinked outright (reclaims disk on restore). Work is
        // O(segments + live locations), independent of sparse slot capacity.
        let seg_ids: Vec<u32> = state.segs.keys().copied().collect();
        for seg in seg_ids {
            let (class, slot_capacity) = {
                let info = &state.segs[&seg];
                (info.class, info.slot_capacity)
            };
            if state.segs[&seg].occupied == 0 {
                state.unlink_segment(&segments, seg);
                continue;
            }
            if class == DEDICATED {
                continue; // single occupied slot, no free grid
            }
            let taken = occupied_slots.remove(&seg).unwrap_or_default();
            let ranges = &mut state.classes[class as usize].restored_free;
            let mut next = 0u32;
            for slot in taken {
                if next < slot {
                    ranges.push(FreeRange {
                        seg,
                        next,
                        end: slot,
                    });
                }
                next = slot + 1;
            }
            if next < slot_capacity {
                ranges.push(FreeRange {
                    seg,
                    next,
                    end: slot_capacity,
                });
            }
        }

        Ok(Self {
            dir: dir.to_path_buf(),
            segments,
            alloc: Arc::new(Mutex::new(state)),
            index,
            extra_len: AtomicI64::new(snap.extra_len),
            read_retries: AtomicU64::new(0),
            generation_pins: Mutex::new(Vec::new()),
            generation_pending_bytes: AtomicU64::new(0),
            #[cfg(test)]
            fail_reserve_after: AtomicI64::new(-1),
        })
    }

    pub(crate) fn extra_len(&self) -> i64 {
        self.extra_len.load(Ordering::Relaxed)
    }

    pub(crate) fn add_extra_len(&self, delta: i64) {
        self.extra_len.fetch_add(delta, Ordering::Relaxed);
    }

    /// Snapshot every delta index key with whether it is live (`true`) or a
    /// tombstone (`false`). Used by the store's owner-filtered full scan to know
    /// which base pubkeys are shadowed by the delta. Each shard is locked briefly;
    /// the returned keys are read back through `get` (race-safe) by the caller.
    pub(crate) fn index_snapshot(&self) -> Vec<([u8; 32], bool)> {
        let mut out = Vec::new();
        for shard in &self.index {
            let map = shard.read().unwrap();
            out.reserve(map.len());
            for (key, loc) in map.iter() {
                out.push((*key, matches!(loc, Loc::Live { .. })));
            }
        }
        out
    }

    /// `Some(true)` live, `Some(false)` tombstoned, `None` absent from the delta.
    pub(crate) fn peek_present(&self, pubkey: &[u8; 32]) -> Option<bool> {
        match self.index[pubkey[0] as usize].read().unwrap().get(pubkey) {
            Some(Loc::Live { .. }) => Some(true),
            Some(Loc::Tomb) => Some(false),
            None => None,
        }
    }

    /// Free `old`'s slot after its index entry has been repointed/tombstoned.
    /// Slab slots are returned to the free-list only after reader quiescence
    /// (epoch-deferred); dedicated/drained segments are unlinked synchronously.
    fn free_old(&self, old: Loc) {
        let mut state = self.alloc.lock().unwrap();
        if let Some(pending) = state.free(&self.segments, old) {
            drop(state);
            let alloc = self.alloc.clone();
            let guard = epoch::pin();
            // SAFETY: the closure captures only `Send` owned data + an `Arc`;
            // crossbeam-epoch runs it after every reader pinned before this
            // point has unpinned, so the slot cannot be reused while a reader
            // that observed its old `Loc` is still copying bytes.
            unsafe {
                guard.defer_unchecked(move || {
                    alloc.lock().unwrap().reclaim(pending);
                });
            }
        }
    }

    /// Pin a superseded location until the next durable generation. The last
    /// published state file may still point at it, so ordinary epoch-reader
    /// quiescence alone is NOT enough to permit reuse (audit P0-4A).
    fn pin_old_generation(&self, old: Loc) {
        let Loc::Live { slot_size, .. } = old else {
            return;
        };
        self.generation_pending_bytes
            .fetch_add(slot_size as u64, Ordering::Relaxed);
        self.generation_pins.lock().unwrap().push(old);
    }

    /// A newer checksummed generation is durable. Locations absent from that
    /// generation can now enter the normal epoch-reader reclamation path.
    pub(crate) fn release_generation_pins(&self) {
        let pins = std::mem::take(&mut *self.generation_pins.lock().unwrap());
        for old in pins {
            if let Loc::Live { slot_size, .. } = old {
                self.generation_pending_bytes
                    .fetch_sub(slot_size as u64, Ordering::Relaxed);
            }
            self.free_old(old);
        }
    }

    /// Allocate a slot for `record` and write its bytes WITHOUT touching the
    /// index. No reader can observe the slot until `publish` repoints an index
    /// entry at it, so a reservation is free to roll back (`release`) — the
    /// staging half of the transactional `commit_slot` (audit P0-4B).
    pub(crate) fn reserve(&self, record: &[u8]) -> Result<Reservation> {
        #[cfg(test)]
        {
            let remaining = self.fail_reserve_after.load(Ordering::Relaxed);
            if remaining == 0 {
                self.fail_reserve_after.store(-1, Ordering::Relaxed);
                return Err(StoreError::Corrupt("injected reserve failure".into()));
            }
            if remaining > 0 {
                self.fail_reserve_after
                    .store(remaining - 1, Ordering::Relaxed);
            }
        }
        let (seg_arc, off, loc) = {
            let mut state = self.alloc.lock().unwrap();
            let (seg, off, loc) = state.alloc(&self.segments, record.len())?;
            let arc = self
                .segments
                .read()
                .unwrap()
                .get(&seg)
                .cloned()
                .expect("allocated segment present");
            (arc, off, loc)
        };
        seg_arc.write_at(off, record);
        Ok(Reservation { loc })
    }

    /// Make a reservation live: point `pubkey` at it, freeing the previous slot
    /// (if any) after the repoint. Pure in-memory index work — infallible.
    /// Returns the pre-publish index state (`Some(true)` live, `Some(false)`
    /// tombstoned, `None` absent from the delta) so the caller's len bookkeeping
    /// needs no second index probe.
    pub(crate) fn publish(&self, pubkey: &[u8; 32], res: Reservation) -> Option<bool> {
        let prev = self.index[pubkey[0] as usize]
            .write()
            .unwrap()
            .insert(*pubkey, res.loc);
        let was_live = prev.as_ref().map(|loc| matches!(loc, Loc::Live { .. }));
        if let Some(prev) = prev {
            self.pin_old_generation(prev);
        }
        was_live
    }

    /// Roll back an unpublished reservation. The index was never repointed, so
    /// no reader can have observed the slot — it rejoins its free-list
    /// synchronously, no epoch deferral needed (a dedicated segment is unlinked).
    pub(crate) fn release(&self, res: Reservation) {
        let mut state = self.alloc.lock().unwrap();
        if let Some(pending) = state.free(&self.segments, res.loc) {
            state.reclaim(pending);
        }
    }

    /// Write an account record and point `pubkey` at it in one step
    /// (reserve + publish). Single-record convenience over the two-phase API.
    #[cfg(test)]
    pub(crate) fn put(&self, pubkey: &[u8; 32], record: &[u8]) -> Result<Option<bool>> {
        let res = self.reserve(record)?;
        Ok(self.publish(pubkey, res))
    }

    /// Arm the test-only fault injection: the (n+1)-th subsequent `reserve`
    /// fails once, then the injection disarms.
    #[cfg(test)]
    pub(crate) fn inject_reserve_failure_after(&self, n: i64) {
        self.fail_reserve_after.store(n, Ordering::Relaxed);
    }

    /// Tombstone `pubkey` (delete). The caller only calls this for a currently
    /// resolvable account.
    pub(crate) fn tombstone(&self, pubkey: &[u8; 32]) {
        let prev = self.index[pubkey[0] as usize]
            .write()
            .unwrap()
            .insert(*pubkey, Loc::Tomb);
        if let Some(prev) = prev {
            self.pin_old_generation(prev);
        }
    }

    pub(crate) fn get(&self, pubkey: &Pubkey) -> Result<Lookup> {
        let arr = pubkey.as_array();
        let shard = arr[0] as usize;
        loop {
            // Pin an epoch for the whole read: a slab slot freed concurrently is
            // not reused (overwritten) until this guard drops, so the memcpy
            // below cannot observe torn bytes.
            let _guard = epoch::pin();
            let loc = self.index[shard].read().unwrap().get(arr).copied();
            let (seg, off, size) = match loc {
                None => return Ok(Lookup::NotInDelta),
                Some(Loc::Tomb) => return Ok(Lookup::Deleted),
                Some(live @ Loc::Live { seg, size, .. }) => {
                    (seg, live.offset().expect("live loc has offset"), size)
                }
            };
            let arc = self.segments.read().unwrap().get(&seg).cloned();
            let Some(seg_arc) = arc else {
                // Segment unlinked after we read the entry; the index has been
                // repointed by now — retry.
                self.read_retries.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            let bytes = seg_arc.read(off, size as usize);
            let rec = encode::read_record(bytes).map_err(|reason| StoreError::Malformed {
                context: "delta record",
                reason: reason.into(),
            })?;
            let view = AccountView {
                pubkey: *pubkey,
                lamports: rec.lamports,
                rent_epoch: rec.rent_epoch,
                owner: Pubkey::new_from_array(rec.owner),
                executable: rec.executable,
                data: rec.data.to_vec(),
                modified_slot: rec.modified_slot,
            };
            // Optimistic re-check: accept only if the entry (incl. generation) is
            // byte-for-byte the one we read; otherwise a concurrent overwrite may
            // have raced us — retry.
            let recheck = self.index[shard].read().unwrap().get(arr).copied();
            if recheck != loc {
                self.read_retries.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            return Ok(Lookup::Found(view));
        }
    }

    pub(crate) fn stats(&self) -> DeltaStats {
        let state = self.alloc.lock().unwrap();
        DeltaStats {
            segments: state.segs.len(),
            alive_bytes: state.alive_bytes,
            capacity_bytes: state.capacity_bytes,
            occupied_slot_bytes: state.occupied_slot_bytes,
            pending_free_bytes: state.pending_free_bytes
                + self.generation_pending_bytes.load(Ordering::Relaxed),
            allocations: state.allocations,
            reused: state.reused,
            read_retries: self.read_retries.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn disk_available_bytes(&self) -> u64 {
        disk_available(&self.dir).unwrap_or(0)
    }

    pub(crate) fn flush_segments(&self) -> Result<()> {
        let segs = self.segments.read().unwrap();
        for seg in segs.values() {
            seg.flush()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> DeltaSnapshot {
        let mut index = (0..SHARD_COUNT).map(|_| HashMap::new()).collect::<Vec<_>>();
        let mut referenced_segments = HashSet::new();
        for shard in &self.index {
            for (pk, loc) in shard.read().unwrap().iter() {
                if let Loc::Live { seg, .. } = loc {
                    referenced_segments.insert(*seg);
                }
                index[pk[0] as usize].insert(*pk, *loc);
            }
        }
        // Persist ONLY segments reachable from the new index. The old durable
        // generation's pinned-but-now-dead segments are deliberately excluded;
        // after the atomic state rename they can be unlinked without making the
        // new generation reference a missing file.
        let (segments, next_id) = {
            let state = self.alloc.lock().unwrap();
            let mut segments = referenced_segments
                .iter()
                .map(|id| {
                    let info = state.segs.get(id).expect("index segment present");
                    SegMeta {
                        id: *id,
                        capacity: info.capacity,
                        class: info.class,
                        slot_size: info.slot_size,
                    }
                })
                .collect::<Vec<_>>();
            segments.sort_unstable_by_key(|segment| segment.id);
            (RestoredSegments(segments), state.next_id)
        };
        DeltaSnapshot {
            segments,
            index: RestoredIndex(index),
            next_id,
            extra_len: self.extra_len.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
impl DeltaSnapshot {
    pub(crate) fn corrupt_first_live_class(&mut self) {
        for shard in &mut self.index.0 {
            for loc in shard.values_mut() {
                if let Loc::Live { class, .. } = loc {
                    *class = class.wrapping_add(1);
                    return;
                }
            }
        }
        panic!("test snapshot has no live delta location");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    // Crossbeam's collector is process-global. Tests that require an exact
    // reclamation point must not overlap the sustained pinned readers below.
    static EPOCH_RECLAMATION_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn record(byte: u8, len: usize) -> Vec<u8> {
        let mut out = Vec::new();
        encode::write_record(&mut out, 9, 1, 0, &[byte; 32], false, &vec![byte; len]);
        out
    }

    fn found_data(d: &Delta, pk: &[u8; 32]) -> Option<Vec<u8>> {
        match d.get(&Pubkey::new_from_array(*pk)).unwrap() {
            Lookup::Found(v) => Some(v.data),
            _ => None,
        }
    }

    #[test]
    fn segment_open_rejects_trailing_file_bytes() {
        let dir = tempdir().unwrap();
        let segment = Segment::create(dir.path(), 7, 4096).unwrap();
        drop(segment);
        let path = dir.path().join(Segment::filename(7));
        OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(8192)
            .unwrap();
        assert!(matches!(
            Segment::open(dir.path(), 7, 4096),
            Err(StoreError::Corrupt(message)) if message.contains("length differs")
        ));
    }

    #[test]
    fn size_class_boundaries() {
        // Fine 64B granularity through 1 KiB, then powers of two.
        assert!(matches!(
            placement_of(1),
            Placement::Slab { slot_size: 64, .. }
        ));
        assert!(matches!(
            placement_of(64),
            Placement::Slab { slot_size: 64, .. }
        ));
        assert!(matches!(
            placement_of(65),
            Placement::Slab { slot_size: 128, .. }
        ));
        assert!(
            matches!(placement_of(1024), Placement::Slab { class, slot_size: 1024 } if class == 15)
        );
        assert!(matches!(
            placement_of(1025),
            Placement::Slab {
                slot_size: 2048,
                ..
            }
        ));
        assert!(matches!(
            placement_of(2048),
            Placement::Slab {
                slot_size: 2048,
                ..
            }
        ));
        assert!(
            matches!(placement_of(1 << 20), Placement::Slab { slot_size, .. } if slot_size == (1 << 20))
        );
        assert!(matches!(placement_of((1 << 20) + 1), Placement::Dedicated));
    }

    #[test]
    fn put_get_tombstone() {
        let dir = tempdir().unwrap();
        let d = Delta::create_with_capacity(dir.path(), 64 * 1024).unwrap();
        let pk = [3u8; 32];
        d.put(&pk, &record(7, 10)).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap(), vec![7u8; 10]);
        d.tombstone(&pk);
        assert!(matches!(
            d.get(&Pubkey::new_from_array(pk)).unwrap(),
            Lookup::Deleted
        ));
    }

    #[test]
    fn overwrite_reuses_slot_and_bounds_capacity() {
        let _epoch_test_guard = EPOCH_RECLAMATION_TEST_LOCK.lock().unwrap();
        let dir = tempdir().unwrap();
        // Small segments so churn would rotate under the old append model.
        let d = Delta::create_with_capacity(dir.path(), 64 * 1024).unwrap();

        let churn = [2u8; 32];
        d.put(&churn, &record(0, 100)).unwrap();
        let cap_after_first = d.stats().capacity_bytes;

        // Rewrite the same hot key thousands of times. With in-place reuse the
        // capacity must plateau (not grow linearly with writes).
        for i in 0..5000u32 {
            d.put(&churn, &record((i % 251) as u8, 100)).unwrap();
            // Model periodic durable generations: old Locs stay pinned within
            // an interval, then enter reader-epoch reclamation together.
            if i % 32 == 31 {
                d.release_generation_pins();
                epoch::pin().flush();
            }
        }
        d.release_generation_pins();
        epoch::pin().flush();
        assert_eq!(found_data(&d, &churn).unwrap().len(), 100);
        let cap_final = d.stats().capacity_bytes;
        assert_eq!(
            cap_final, cap_after_first,
            "hot-key churn must not grow capacity ({cap_after_first} -> {cap_final})"
        );
        let stats = d.stats();
        assert!(stats.reused > 0, "expected free-list reuse");
    }

    #[test]
    fn drained_segment_is_unlinked() {
        let _epoch_test_guard = EPOCH_RECLAMATION_TEST_LOCK.lock().unwrap();
        let dir = tempdir().unwrap();
        // One 4 KiB segment holds a handful of 600B (1 KiB-class) slots.
        let d = Delta::create_with_capacity(dir.path(), 4 * 1024).unwrap();
        let keys: Vec<[u8; 32]> = (0..16u8).map(|i| [i; 32]).collect();
        for pk in &keys {
            d.put(pk, &record(pk[0], 600)).unwrap();
        }
        let segs_before = d.stats().segments;
        assert!(segs_before > 1, "expected multiple segments");
        // Delete everything; each segment drains to zero occupancy and unlinks.
        for pk in &keys {
            d.tombstone(pk);
        }
        // Segment unlink is generation-gated: the old durable snapshot may
        // still reference these Locs until the next generation publishes.
        d.release_generation_pins();
        epoch::pin().flush();
        assert!(
            d.stats().segments < segs_before,
            "drained segments should be unlinked"
        );
    }

    #[test]
    fn concurrent_readers_during_churn() {
        let _epoch_test_guard = EPOCH_RECLAMATION_TEST_LOCK.lock().unwrap();
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempdir().unwrap();
        let d = Arc::new(Delta::create_with_capacity(dir.path(), 128 * 1024).unwrap());
        let key = [9u8; 32];
        d.put(&key, &record(0, 200)).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let d = d.clone();
                let stop = stop.clone();
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        // Never observes torn bytes: the record is 200 bytes of a
                        // single value, so any accepted read is internally
                        // consistent.
                        if let Some(data) = found_data(&d, &key) {
                            assert_eq!(data.len(), 200);
                            assert!(data.iter().all(|b| *b == data[0]));
                        }
                    }
                })
            })
            .collect();

        for i in 0..20_000u32 {
            let v = (i % 251) as u8;
            d.put(&key, &record(v, 200)).unwrap();
            if i % 512 == 511 {
                d.release_generation_pins();
                epoch::pin().flush();
            }
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
    }

    #[test]
    fn snapshot_restore_preserves_entries_and_rebuilds_freelist() {
        let dir = tempdir().unwrap();
        let snap = {
            let d = Delta::create_with_capacity(dir.path(), 8 * 1024).unwrap();
            for i in 0..200u8 {
                let mut pk = [0u8; 32];
                pk[0] = i;
                pk[1] = i.wrapping_mul(3);
                d.put(&pk, &record(i, (i % 40) as usize + 8)).unwrap();
            }
            // Overwrite some to leave freed slots (which restore must rebuild).
            for i in 0..50u8 {
                let mut pk = [0u8; 32];
                pk[0] = i;
                pk[1] = i.wrapping_mul(3);
                d.put(&pk, &record(i, (i % 40) as usize + 8)).unwrap();
                epoch::pin().flush();
            }
            d.add_extra_len(200);
            d.flush_segments().unwrap();
            d.snapshot()
        };

        let d = Delta::restore(dir.path(), snap).unwrap();
        assert_eq!(d.extra_len(), 200);
        for i in 0..200u8 {
            let mut pk = [0u8; 32];
            pk[0] = i;
            pk[1] = i.wrapping_mul(3);
            assert_eq!(found_data(&d, &pk).unwrap().len(), (i % 40) as usize + 8);
        }
        // A post-restore write must succeed (free-list / bump both usable).
        let mut pk = [0u8; 32];
        pk[0] = 201;
        d.put(&pk, &record(5, 32)).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap().len(), 32);
    }

    #[test]
    fn dedicated_segment_for_oversized_record() {
        let dir = tempdir().unwrap();
        let d = Delta::create_with_capacity(dir.path(), 4 * 1024).unwrap();
        let pk = [1u8; 32];
        let big = 2 * 1024 * 1024; // > 1 MiB max slab class
        d.put(&pk, &record(7, big)).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap().len(), big);
        // Overwriting frees the dedicated segment and makes a new one.
        d.put(&pk, &record(8, big)).unwrap();
        epoch::pin().flush();
        assert_eq!(found_data(&d, &pk).unwrap()[0], 8);
    }

    #[test]
    fn canonical_index_codec_rejects_duplicate_nonmonotone_and_forged_counts() {
        let loc = Loc::Tomb;
        let low = [1u8; 32];
        let high = [2u8; 32];
        for entries in [vec![(low, loc), (low, loc)], vec![(high, loc), (low, loc)]] {
            let encoded = bincode::serialize(&entries).unwrap();
            assert!(bincode::deserialize::<RestoredIndex>(&encoded).is_err());
        }

        let forged_count = (MAX_DELTA_INDEX_ENTRIES as u64 + 1).to_le_bytes();
        assert!(bincode::deserialize::<RestoredIndex>(&forged_count).is_err());
        let forged_segments = (MAX_DELTA_SEGMENTS as u64 + 1).to_le_bytes();
        assert!(bincode::deserialize::<RestoredSegments>(&forged_segments).is_err());
    }

    #[test]
    fn index_codec_orders_each_shard_by_pubkey() {
        let dir = tempdir().unwrap();
        let delta = Delta::create_with_capacity(dir.path(), 8 * 1024).unwrap();
        for byte in [9u8, 3, 7, 1] {
            let mut key = [0u8; 32];
            key[0] = 4;
            key[1] = byte;
            delta.put(&key, &record(byte, 8)).unwrap();
        }
        let encoded = bincode::serialize(&IndexRef(&delta)).unwrap();
        let entries: Vec<([u8; 32], Loc)> = bincode::deserialize(&encoded).unwrap();
        assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }

    fn snapshot_with_locs(segment: SegMeta, entries: Vec<([u8; 32], Loc)>) -> DeltaSnapshot {
        let mut index = (0..SHARD_COUNT).map(|_| HashMap::new()).collect::<Vec<_>>();
        for (pubkey, loc) in entries {
            index[pubkey[0] as usize].insert(pubkey, loc);
        }
        DeltaSnapshot {
            next_id: segment.id + 1,
            segments: RestoredSegments(vec![segment]),
            index: RestoredIndex(index),
            extra_len: 0,
        }
    }

    fn live_loc(slot: u32, size: u32, class: u16, slot_size: u32) -> Loc {
        Loc::Live {
            seg: 0,
            slot,
            size,
            class,
            slot_size,
            generation: 0,
        }
    }

    #[test]
    fn restore_rejects_malformed_locations_and_physical_aliases() {
        let slab = SegMeta {
            id: 0,
            capacity: 1024,
            class: 1,
            slot_size: 128,
        };
        for loc in [
            live_loc(0, encode::HEADER_LEN as u32, 0, 64),
            live_loc(8, encode::HEADER_LEN as u32, 1, 128),
            live_loc(0, 129, 1, 128),
            live_loc(0, (encode::HEADER_LEN - 1) as u32, 1, 128),
            live_loc(0, encode::HEADER_LEN as u32, 1, 64),
        ] {
            let dir = tempdir().unwrap();
            let snapshot = snapshot_with_locs(slab, vec![([1; 32], loc)]);
            assert!(matches!(
                Delta::restore(dir.path(), snapshot),
                Err(StoreError::Corrupt(_))
            ));
        }

        let dir = tempdir().unwrap();
        let loc = live_loc(0, encode::HEADER_LEN as u32 + 1, 1, 128);
        let snapshot = snapshot_with_locs(slab, vec![([1; 32], loc), ([2; 32], loc)]);
        assert!(matches!(
            Delta::restore(dir.path(), snapshot),
            Err(StoreError::Corrupt(message)) if message.contains("aliases")
        ));

        let dir = tempdir().unwrap();
        let dedicated = SegMeta {
            id: 0,
            capacity: (1 << 20) + 1,
            class: DEDICATED,
            slot_size: (1 << 20) + 1,
        };
        let snapshot = snapshot_with_locs(
            dedicated,
            vec![([1; 32], live_loc(0, 1 << 20, DEDICATED, (1 << 20) + 1))],
        );
        assert!(matches!(
            Delta::restore(dir.path(), snapshot),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn restore_rejects_sparse_geometry_before_free_list_work() {
        let slots_per_segment = MAX_DELTA_SEGMENT_BYTES / 64;
        let segment_count = MAX_DELTA_RESTORE_SLOTS.div_ceil(slots_per_segment) + 1;
        let segments = (0..segment_count as u32)
            .map(|id| SegMeta {
                id,
                capacity: MAX_DELTA_SEGMENT_BYTES,
                class: 0,
                slot_size: 64,
            })
            .collect::<Vec<_>>();
        let snapshot = DeltaSnapshot {
            next_id: segment_count as u32,
            segments: RestoredSegments(segments),
            index: RestoredIndex((0..SHARD_COUNT).map(|_| HashMap::new()).collect()),
            extra_len: 0,
        };
        let dir = tempdir().unwrap();
        assert!(matches!(
            Delta::restore(dir.path(), snapshot),
            Err(StoreError::Corrupt(message)) if message.contains("physical slots")
        ));
        assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
    }
}
