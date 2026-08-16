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
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize, Serializer};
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
        if on_disk < capacity as u64 {
            return Err(StoreError::Corrupt(format!(
                "segment {} shorter than recorded capacity ({on_disk} < {capacity})",
                path.display()
            )));
        }
        // SAFETY: the store owns the segment files exclusively while open.
        let mut mmap = unsafe { MmapOptions::new().map_mut(&file)? };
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

/// Per-class allocation cursor + free-list.
#[derive(Default)]
struct ClassState {
    active_seg: Option<u32>,
    bump_next: u32,
    free: Vec<FreeSlot>,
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
#[derive(Serialize, Deserialize)]
pub(crate) struct DeltaSnapshot {
    segments: Vec<SegMeta>,
    index: Vec<([u8; 32], Loc)>,
    next_id: u32,
    extra_len: i64,
}

/// Borrowed write-side snapshot. Index entries are serialized directly from
/// held shard guards, avoiding a second full copy of the in-memory index.
#[derive(Serialize)]
pub(crate) struct DeltaSnapshotRef<'a> {
    segments: Vec<SegMeta>,
    index: DeltaIndexRef<'a>,
    next_id: u32,
    extra_len: i64,
}

struct DeltaIndexRef<'a> {
    guards: Vec<std::sync::RwLockReadGuard<'a, HashMap<[u8; 32], Loc>>>,
    len: usize,
}

impl Serialize for DeltaIndexRef<'_> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut sequence = serializer.serialize_seq(Some(self.len))?;
        for guard in &self.guards {
            for entry in guard.iter() {
                sequence.serialize_element(&entry)?;
            }
        }
        sequence.end()
    }
}

#[derive(Serialize, Deserialize)]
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
    /// scanning each class-homogeneous segment's slot grid against the index's
    /// occupied slots and unlinking any fully-dead segment.
    pub(crate) fn restore(dir: &Path, snap: DeltaSnapshot) -> Result<Self> {
        let listed: HashSet<u32> = snap.segments.iter().map(|sm| sm.id).collect();
        clean_unlisted_segments(dir, &listed)?;
        let segments: RwLock<HashMap<u32, Arc<Segment>>> = RwLock::new(HashMap::new());
        let mut state = AllocState::new(dir.to_path_buf(), DEFAULT_SEGMENT_CAPACITY);
        state.next_id = snap.next_id;

        for sm in &snap.segments {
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

        // Rebuild the index and tally occupied slots per segment.
        let index = new_index();
        let mut occupied_slots: HashMap<u32, HashSet<u32>> = HashMap::new();
        for (pk, loc) in snap.index {
            if let Loc::Live {
                seg,
                slot,
                size,
                slot_size,
                ..
            } = loc
            {
                let info = state.segs.get_mut(&seg).ok_or_else(|| {
                    StoreError::Corrupt(format!("delta index references missing segment {seg}"))
                })?;
                info.occupied += 1;
                state.occupied_slot_bytes += slot_size as u64;
                state.alive_bytes += size as u64;
                occupied_slots.entry(seg).or_default().insert(slot);
            }
            index[pk[0] as usize].write().unwrap().insert(pk, loc);
        }

        // Every non-indexed slot of a surviving segment is free; a segment with
        // no live slots is unlinked outright (reclaims disk on restore).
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
            let free = &mut state.classes[class as usize].free;
            for slot in 0..slot_capacity {
                if !taken.contains(&slot) {
                    free.push(FreeSlot {
                        seg,
                        slot,
                        generation: 0,
                    });
                }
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
    #[cfg(test)]
    pub(crate) fn tombstone(&self, pubkey: &[u8; 32]) {
        let prev = self.index[pubkey[0] as usize]
            .write()
            .unwrap()
            .insert(*pubkey, Loc::Tomb);
        if let Some(prev) = prev {
            self.pin_old_generation(prev);
        }
    }

    /// Delete a key from the current index. A tombstone is retained only when
    /// the immutable base contains the key and must remain shadowed. Returns the
    /// prior delta state (`Some(true)` live, `Some(false)` tombstone, `None`
    /// absent) for the caller's exact length bookkeeping.
    pub(crate) fn delete(&self, pubkey: &[u8; 32], retain_tombstone: bool) -> Option<bool> {
        let prev = {
            let mut shard = self.index[pubkey[0] as usize].write().unwrap();
            if retain_tombstone {
                shard.insert(*pubkey, Loc::Tomb)
            } else {
                shard.remove(pubkey)
            }
        };
        let was_live = prev.as_ref().map(|loc| matches!(loc, Loc::Live { .. }));
        if let Some(prev) = prev {
            self.pin_old_generation(prev);
        }
        was_live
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
                modification_slot: rec.modification_slot,
                lamports: rec.lamports,
                rent_epoch: rec.rent_epoch,
                owner: Pubkey::new_from_array(rec.owner),
                executable: rec.executable,
                data: rec.data.to_vec(),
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
        let mut index = Vec::new();
        let mut referenced_segments = HashSet::new();
        for shard in &self.index {
            for (pk, loc) in shard.read().unwrap().iter() {
                if let Loc::Live { seg, .. } = loc {
                    referenced_segments.insert(*seg);
                }
                index.push((*pk, *loc));
            }
        }
        // Persist ONLY segments reachable from the new index. The old durable
        // generation's pinned-but-now-dead segments are deliberately excluded;
        // after the atomic state rename they can be unlinked without making the
        // new generation reference a missing file.
        let (segments, next_id) = {
            let state = self.alloc.lock().unwrap();
            let segments = referenced_segments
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
                .collect();
            (segments, state.next_id)
        };
        DeltaSnapshot {
            segments,
            index,
            next_id,
            extra_len: self.extra_len.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn snapshot_ref(&self) -> DeltaSnapshotRef<'_> {
        let guards: Vec<_> = self
            .index
            .iter()
            .map(|shard| shard.read().unwrap())
            .collect();
        let len = guards.iter().map(|guard| guard.len()).sum();
        let referenced_segments: HashSet<u32> = guards
            .iter()
            .flat_map(|guard| guard.values())
            .filter_map(|loc| match loc {
                Loc::Live { seg, .. } => Some(*seg),
                Loc::Tomb => None,
            })
            .collect();
        let (segments, next_id) = {
            let state = self.alloc.lock().unwrap();
            let segments = referenced_segments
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
                .collect();
            (segments, state.next_id)
        };
        DeltaSnapshotRef {
            segments,
            index: DeltaIndexRef { guards, len },
            next_id,
            extra_len: self.extra_len.load(Ordering::Relaxed),
        }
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
        encode::write_record(
            &mut out,
            byte as u64,
            1,
            0,
            &[byte; 32],
            false,
            &vec![byte; len],
        );
        out
    }

    fn found_data(d: &Delta, pk: &[u8; 32]) -> Option<Vec<u8>> {
        match d.get(&Pubkey::new_from_array(*pk)).unwrap() {
            Lookup::Found(v) => Some(v.data),
            _ => None,
        }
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
}
