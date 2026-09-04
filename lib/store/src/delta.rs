//! Mutable delta tier: replay writes land here. A **bounded slab/free-list**
//! over memory-mapped, class-homogeneous segment files. Unlike the old
//! append-only delta (which orphaned the superseded copy of every overwrite and
//! grew unbounded — see `docs/design/bounded-slab-delta.md`), an overwrite of a
//! hot account **recycles** its slot, so total capacity plateaus toward the live
//! working set instead of growing linearly with slots.
//!
//! Concurrency: exactly one writer thread (the flush worker drives writes); many
//! reader threads (the execute pool drives `get`). A reader retains its pubkey
//! index-shard read lock until it has copied the complete record. Repointing that
//! pubkey therefore waits for every reader that could have observed the old
//! location, after which the writer can recycle it immediately. Segment unlink
//! stays `Arc`-guarded.
//!
//! Free-lists are not serialized; `restore` rebuilds them by scanning each
//! class-homogeneous segment's slot grid against occupied slots.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use memmap2::{MmapMut, MmapOptions};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize, Serializer};
use solana_pubkey::Pubkey;

use crate::base::{IndexEntry, SHARD_COUNT};
use crate::encode;
use crate::error::{Result, StoreError};
use crate::store::{
    AccountView, GpaAccount, GpaAccountFields, GpaAccountSource, GpaBudget, GpaQuery,
    project_gpa_account,
};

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
/// record length (≤ the slot width); `class`/`slot_size` identify the slot grid.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Loc {
    Live {
        seg: u32,
        slot: u32,
        size: u32,
        class: u16,
        owner_id: u16,
        slot_size: u32,
    },
    Tomb,
}
const _: () = assert!(std::mem::size_of::<Loc>() == 24);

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
/// slots while readers copy committed records. Reuse safety is enforced by the
/// pubkey index-shard lock in [`Delta::get`].
struct Segment {
    // Keeps the mapping alive for the lifetime of `ptr`; not read directly.
    #[allow(dead_code)]
    mmap: MmapMut,
    ptr: *mut u8,
    capacity: usize,
}

// SAFETY: the raw `ptr` aliases `mmap`'s region; concurrent access to a given
// slot's bytes is serialized by the index-shard lock (a slot is not reused while
// a reader that could have observed it is copying).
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
        // A clean shutdown checkpoint may reference this segment. Sync the inode
        // and directory entry at creation; shutdown msyncs record bytes before
        // publishing state.bin.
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
        // SAFETY: `off..off+len` is a committed record; the caller retains the
        // pubkey shard's read lock, preventing reuse while this slice is copied.
        unsafe { std::slice::from_raw_parts(self.ptr.add(off), len) }
    }

    fn write_at(&self, off: usize, bytes: &[u8]) {
        assert!(
            off.checked_add(bytes.len())
                .is_some_and(|end| end <= self.capacity),
            "delta write out of segment bounds"
        );
        // SAFETY: single writer; `off..` is a freshly allocated or quiesced slot.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(off), bytes.len());
        }
    }

    fn flush(&self) -> std::io::Result<()> {
        self.mmap.flush()
    }
}

/// A freed-and-quiesced slot ready to be handed back out.
#[derive(Clone, Copy)]
struct FreeSlot {
    seg: u32,
    slot: u32,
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

/// Writer-side allocation state. Mutated only by the single flush writer.
struct AllocState {
    dir: PathBuf,
    seg_capacity: usize,
    next_id: u32,
    classes: Vec<ClassState>,
    segs: HashMap<u32, SegInfo>,
    // Aggregate counters (see `DeltaStats`).
    alive_bytes: u64,
    occupied_slot_bytes: u64,
    capacity_bytes: u64,
    allocations: u64,
    reused: u64,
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
        owner_id: u16,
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
                        owner_id,
                        slot_size: record_len as u32,
                    },
                ))
            }
            Placement::Slab { class, slot_size } => {
                let (seg, slot) = self.alloc_slab_slot(segments, class, slot_size)?;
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
                        owner_id,
                        slot_size,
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
    ) -> Result<(u32, u32)> {
        if let Some(fs) = self.classes[class as usize].free.pop() {
            self.reused += 1;
            return Ok((fs.seg, fs.slot));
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
        Ok((id, slot))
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
    fn free(&mut self, segments: &RwLock<HashMap<u32, Arc<Segment>>>, loc: Loc) {
        let Loc::Live {
            seg,
            slot,
            size,
            class,
            owner_id: _,
            slot_size,
        } = loc
        else {
            return;
        };
        self.occupied_slot_bytes = self.occupied_slot_bytes.saturating_sub(slot_size as u64);
        self.alive_bytes = self.alive_bytes.saturating_sub(size as u64);

        let (occupied_now, is_active) = {
            // Segment already unlinked (its slots were all dead) — nothing to
            // account beyond the byte counters above.
            let Some(info) = self.segs.get_mut(&seg) else {
                return;
            };
            info.occupied = info.occupied.saturating_sub(1);
            let is_active =
                self.classes.get(class as usize).and_then(|c| c.active_seg) == Some(seg);
            (info.occupied, is_active)
        };

        // Dedicated segments are never reused; a drained non-active slab segment
        // is unlinked (Arc keeps a mid-read reader's mmap alive).
        if class == DEDICATED || (occupied_now == 0 && !is_active) {
            self.unlink_segment(segments, seg);
            return;
        }

        if self.segs.contains_key(&seg) {
            self.classes[class as usize]
                .free
                .push(FreeSlot { seg, slot });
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
        let path = self.dir.join(Segment::filename(seg));
        if let Err(error) = fs::remove_file(&path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, path = %path.display(), "failed to unlink drained delta segment");
        }
    }
}

/// Serializable delta state persisted at clean shutdown. Free-lists and bump
/// cursors are rebuilt on restore.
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
    pub allocations: u64,
    pub reused: u64,
}

pub(crate) struct OwnerShardCollect {
    pub delta: Vec<AccountView>,
    pub surviving_base: Vec<IndexEntry>,
}

pub(crate) struct GpaShardCollect {
    pub delta: Vec<GpaAccount>,
    pub surviving_base: Vec<IndexEntry>,
    pub completed: bool,
}

pub(crate) struct OwnerRemapReport {
    pub scanned: usize,
    pub changed: usize,
}

pub(crate) struct Delta {
    dir: PathBuf,
    segments: RwLock<HashMap<u32, Arc<Segment>>>,
    alloc: Mutex<AllocState>,
    index: Vec<RwLock<HashMap<[u8; 32], Loc>>>,
    /// Net change to the resolvable-account count vs the base (informational).
    extra_len: AtomicI64,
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

/// Remove segment files not named by the clean checkpoint being restored.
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
            alloc: Mutex::new(AllocState::new(dir.to_path_buf(), capacity)),
            index: new_index(),
            extra_len: AtomicI64::new(0),
        })
    }

    /// Reload a delta from a persisted snapshot, rebuilding free-lists by
    /// scanning each class-homogeneous segment's slot grid against the index's
    /// occupied slots. Every listed segment must remain referenced by the index;
    /// accepting and unlinking an extra would mutate a clean checkpoint on open.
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

        // Every non-indexed slot of a surviving segment is free. Snapshot
        // serialization lists only index-reachable segments, so an empty listed
        // segment is corruption rather than cleanup work.
        let seg_ids: Vec<u32> = state.segs.keys().copied().collect();
        for seg in seg_ids {
            let (class, slot_capacity) = {
                let info = &state.segs[&seg];
                (info.class, info.slot_capacity)
            };
            if state.segs[&seg].occupied == 0 {
                return Err(StoreError::Corrupt(format!(
                    "delta snapshot lists unreferenced segment {seg}"
                )));
            }
            if class == DEDICATED {
                continue; // single occupied slot, no free grid
            }
            let taken = occupied_slots.remove(&seg).unwrap_or_default();
            let free = &mut state.classes[class as usize].free;
            for slot in 0..slot_capacity {
                if !taken.contains(&slot) {
                    free.push(FreeSlot { seg, slot });
                }
            }
        }

        Ok(Self {
            dir: dir.to_path_buf(),
            segments,
            alloc: Mutex::new(state),
            index,
            extra_len: AtomicI64::new(snap.extra_len),
        })
    }

    pub(crate) fn extra_len(&self) -> i64 {
        self.extra_len.load(Ordering::Relaxed)
    }

    pub(crate) fn add_extra_len(&self, delta: i64) {
        self.extra_len.fetch_add(delta, Ordering::Relaxed);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.index
            .iter()
            .all(|shard| shard.read().unwrap().is_empty())
    }

    /// Snapshot every delta index key with whether it is live (`true`) or a
    /// tombstone (`false`). Test-only inspector for asserting index state
    /// directly; production reads go through the owner-scoped paths.
    #[cfg(test)]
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

    /// Count the complete index while retaining at most `limit` entries.
    /// Fatal-path diagnostics use this instead of cloning an unbounded index.
    pub(crate) fn bounded_index_snapshot(
        &self,
        limit: usize,
    ) -> (Vec<([u8; 32], bool)>, usize, usize) {
        let mut out = Vec::with_capacity(limit.min(self.index.len()));
        let mut live = 0usize;
        let mut tombstones = 0usize;
        for shard in &self.index {
            let map = shard.read().unwrap();
            for (key, loc) in map.iter() {
                let is_live = matches!(loc, Loc::Live { .. });
                if is_live {
                    live += 1;
                } else {
                    tombstones += 1;
                }
                if out.len() < limit {
                    out.push((*key, is_live));
                }
            }
        }
        (out, live, tombstones)
    }

    /// Free `old` after its index entry has been repointed. Acquiring the shard
    /// write lock already waited for every reader that could have observed it.
    fn free_old(&self, old: Loc) {
        self.alloc.lock().unwrap().free(&self.segments, old);
    }

    /// Allocate, write, and publish one current account value.
    pub(crate) fn put(
        &self,
        pubkey: &[u8; 32],
        record: &[u8],
        owner_id: u16,
    ) -> Result<Option<bool>> {
        let (seg_arc, off, loc) = {
            let mut state = self.alloc.lock().unwrap();
            let (seg, off, loc) = state.alloc(&self.segments, record.len(), owner_id)?;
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
        let prev = self.index[pubkey[0] as usize]
            .write()
            .unwrap()
            .insert(*pubkey, loc);
        let was_live = prev.as_ref().map(|loc| matches!(loc, Loc::Live { .. }));
        if let Some(prev) = prev {
            self.free_old(prev);
        }
        Ok(was_live)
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
            self.free_old(prev);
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
            self.free_old(prev);
        }
        was_live
    }

    pub(crate) fn get(&self, pubkey: &Pubkey) -> Result<Lookup> {
        let arr = pubkey.as_array();
        let shard = arr[0] as usize;
        let index = self.index[shard].read().unwrap();
        let (seg, off, size) = match index.get(arr).copied() {
            None => return Ok(Lookup::NotInDelta),
            Some(Loc::Tomb) => return Ok(Lookup::Deleted),
            Some(live @ Loc::Live { seg, size, .. }) => {
                (seg, live.offset().expect("live loc has offset"), size)
            }
        };
        let seg_arc = self
            .segments
            .read()
            .unwrap()
            .get(&seg)
            .cloned()
            .expect("index references a live segment");
        let rec = encode::read_record(seg_arc.read(off, size as usize)).map_err(|reason| {
            StoreError::Malformed {
                context: "delta record",
                reason: reason.into(),
            }
        })?;
        Ok(Lookup::Found(AccountView {
            pubkey: *pubkey,
            modification_slot: rec.modification_slot,
            lamports: rec.lamports,
            rent_epoch: rec.rent_epoch,
            owner: Pubkey::new_from_array(rec.owner),
            executable: rec.executable,
            data: rec.data.to_vec(),
        }))
    }

    /// Collect one owner's delta values and surviving immutable-base nominations
    /// against one shard view. Record bytes are copied while the shard lock is
    /// held because an old slot may be recycled as soon as that lock is released.
    pub(crate) fn collect_owner_shard(
        &self,
        shard: usize,
        owner_id: u16,
        base: &[IndexEntry],
    ) -> Result<OwnerShardCollect> {
        assert!(owner_id != 0, "owner id zero is not queryable");
        assert!(shard < SHARD_COUNT, "invalid delta shard");
        let index = self.index[shard].read().unwrap();
        let segments = self.segments.read().unwrap();
        let mut delta = Vec::new();
        let mut surviving_base = Vec::new();

        for (pubkey, loc) in index.iter() {
            let Loc::Live {
                seg,
                size,
                owner_id: entry_owner_id,
                ..
            } = *loc
            else {
                continue;
            };
            if entry_owner_id != owner_id {
                continue;
            }
            let off = loc.offset().expect("live loc has offset");
            let segment = segments.get(&seg).ok_or_else(|| {
                StoreError::Corrupt(format!("delta index references missing segment {seg}"))
            })?;
            let rec = encode::read_record(segment.read(off, size as usize)).map_err(|reason| {
                StoreError::Malformed {
                    context: "delta record",
                    reason: reason.into(),
                }
            })?;
            delta.push(AccountView {
                pubkey: Pubkey::new_from_array(*pubkey),
                modification_slot: rec.modification_slot,
                lamports: rec.lamports,
                rent_epoch: rec.rent_epoch,
                owner: Pubkey::new_from_array(rec.owner),
                executable: rec.executable,
                data: rec.data.to_vec(),
            });
        }

        for entry in base {
            assert_eq!(
                entry.pubkey[0] as usize, shard,
                "base nomination in wrong shard"
            );
            if !index.contains_key(&entry.pubkey) {
                surviving_base.push(*entry);
            }
        }
        Ok(OwnerShardCollect {
            delta,
            surviving_base,
        })
    }

    pub(crate) fn collect_gpa_shard(
        &self,
        shard: usize,
        owner_id: u16,
        base: &[IndexEntry],
        query: GpaQuery<'_>,
        should_continue: &mut dyn FnMut() -> bool,
        budget: &mut GpaBudget,
    ) -> Result<GpaShardCollect> {
        assert!(owner_id != 0, "owner id zero is not queryable");
        assert!(shard < SHARD_COUNT, "invalid delta shard");
        let index = self.index[shard].read().unwrap();
        let mut delta = Vec::new();
        let mut surviving_base = Vec::new();
        let mut completed = true;

        for (pubkey, loc) in index.iter() {
            if !should_continue() {
                completed = false;
                break;
            }
            let Loc::Live {
                seg,
                size,
                owner_id: entry_owner_id,
                ..
            } = *loc
            else {
                continue;
            };
            if entry_owner_id != owner_id {
                continue;
            }
            let off = loc.offset().expect("live loc has offset");
            let segment = self
                .segments
                .read()
                .unwrap()
                .get(&seg)
                .cloned()
                .ok_or_else(|| {
                    StoreError::Corrupt(format!("delta index references missing segment {seg}"))
                })?;
            let rec = encode::read_record(segment.read(off, size as usize)).map_err(|reason| {
                StoreError::Malformed {
                    context: "delta record",
                    reason: reason.into(),
                }
            })?;
            let record_owner = Pubkey::new_from_array(rec.owner);
            if record_owner != query.owner {
                return Err(StoreError::Corrupt(format!(
                    "delta owner id for {} references account owned by {record_owner}",
                    query.owner
                )));
            }
            if let Some(account) = project_gpa_account(
                GpaAccountFields {
                    pubkey: Pubkey::new_from_array(*pubkey),
                    modification_slot: rec.modification_slot,
                    lamports: rec.lamports,
                    rent_epoch: rec.rent_epoch,
                    owner: record_owner,
                    executable: rec.executable,
                    data: rec.data,
                    source: GpaAccountSource::Delta,
                },
                query.filters,
                query.data_slice,
                budget,
            )? {
                delta.push(account);
            }
        }
        for entry in base {
            if !completed || !should_continue() {
                completed = false;
                break;
            }
            assert_eq!(
                entry.pubkey[0] as usize, shard,
                "base nomination in wrong shard"
            );
            if !index.contains_key(&entry.pubkey) {
                surviving_base.push(*entry);
            }
        }
        Ok(GpaShardCollect {
            delta,
            surviving_base,
            completed,
        })
    }

    /// Return every retained tombstone. Tombstones carry no owner identity and
    /// remain a separate load-bearing input to durable stakes-cache seeding.
    pub(crate) fn tombstones(&self) -> Vec<Pubkey> {
        self.index
            .iter()
            .flat_map(|shard| {
                let shard = shard.read().unwrap();
                shard
                    .iter()
                    .filter(|(_, loc)| matches!(loc, Loc::Tomb))
                    .map(|(pubkey, _)| Pubkey::new_from_array(*pubkey))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Rewrite dense owner ids before replay when the configured owner set
    /// differs from the clean checkpoint's set.
    pub(crate) fn remap_owner_ids(
        &self,
        owners: &HashMap<Pubkey, u16>,
    ) -> Result<OwnerRemapReport> {
        let mut scanned = 0usize;
        let mut changed = 0usize;
        for shard in &self.index {
            let mut index = shard.write().unwrap();
            let mut live: Vec<_> = index
                .iter()
                .filter_map(|(pubkey, loc)| match *loc {
                    Loc::Live { seg, slot, .. } => Some((*pubkey, seg, slot)),
                    Loc::Tomb => None,
                })
                .collect();
            live.sort_unstable_by_key(|(_, seg, slot)| (*seg, *slot));

            for (pubkey, seg, _) in live {
                let loc = index.get_mut(&pubkey).expect("collected live entry exists");
                let Loc::Live {
                    size,
                    owner_id,
                    slot,
                    slot_size,
                    ..
                } = loc
                else {
                    unreachable!("collected entry remains live while write lock held")
                };
                if *size < encode::HEADER_LEN as u32 {
                    return Err(StoreError::Corrupt(format!(
                        "delta record shorter than header for {}",
                        Pubkey::new_from_array(pubkey)
                    )));
                }
                let segment = self
                    .segments
                    .read()
                    .unwrap()
                    .get(&seg)
                    .cloned()
                    .ok_or_else(|| {
                        StoreError::Corrupt(format!("delta index references missing segment {seg}"))
                    })?;
                let off = *slot as usize * *slot_size as usize;
                let owner = Pubkey::new_from_array(
                    segment
                        .read(off + 24, 32)
                        .try_into()
                        .expect("fixed owner length"),
                );
                let new_id = owners.get(&owner).copied().unwrap_or(0);
                scanned += 1;
                if *owner_id != new_id {
                    *owner_id = new_id;
                    changed += 1;
                }
            }
        }
        Ok(OwnerRemapReport { scanned, changed })
    }

    pub(crate) fn stats(&self) -> DeltaStats {
        let state = self.alloc.lock().unwrap();
        DeltaStats {
            segments: state.segs.len(),
            alive_bytes: state.alive_bytes,
            capacity_bytes: state.capacity_bytes,
            occupied_slot_bytes: state.occupied_slot_bytes,
            allocations: state.allocations,
            reused: state.reused,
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
        // Persist only segments reachable from the current index.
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

    fn base_entry(pubkey: [u8; 32]) -> IndexEntry {
        IndexEntry {
            pubkey,
            av_index: 0,
            _pad: 0,
            offset: 0,
        }
    }

    #[test]
    fn loc_layout_is_priced_at_twenty_four_bytes() {
        assert_eq!(std::mem::size_of::<Loc>(), 24);
    }

    #[test]
    fn owner_collect_shadows_base_and_remaps_ids() {
        let dir = tempdir().unwrap();
        let d = Delta::create_with_capacity(dir.path(), 64 * 1024).unwrap();
        let live_owner = [3u8; 32];
        let other_owner = [
            3u8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 1,
        ];
        let deleted = [
            3u8, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 2,
        ];
        let base_only = [
            3u8, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 3,
        ];

        d.put(&live_owner, &record(7, 8), 1).unwrap();
        d.put(&other_owner, &record(8, 8), 2).unwrap();
        d.tombstone(&deleted);
        let base = [
            base_entry(live_owner),
            base_entry(other_owner),
            base_entry(deleted),
            base_entry(base_only),
        ];

        let collected = d.collect_owner_shard(3, 1, &base).unwrap();
        assert_eq!(collected.delta.len(), 1);
        assert_eq!(collected.delta[0].pubkey.as_array(), &live_owner);
        assert_eq!(collected.surviving_base.len(), 1);
        assert_eq!(collected.surviving_base[0].pubkey, base_only);
        assert_eq!(d.tombstones(), vec![Pubkey::new_from_array(deleted)]);

        let owners = HashMap::from([
            (Pubkey::new_from_array([7u8; 32]), 2),
            (Pubkey::new_from_array([8u8; 32]), 1),
        ]);
        let report = d.remap_owner_ids(&owners).unwrap();
        assert_eq!(report.scanned, 2);
        assert_eq!(report.changed, 2);
        let remapped = d.collect_owner_shard(3, 2, &[]).unwrap();
        assert_eq!(remapped.delta.len(), 1);
        assert_eq!(remapped.delta[0].pubkey.as_array(), &live_owner);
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
        d.put(&pk, &record(7, 10), 1).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap(), vec![7u8; 10]);
        d.tombstone(&pk);
        assert!(matches!(
            d.get(&Pubkey::new_from_array(pk)).unwrap(),
            Lookup::Deleted
        ));
    }

    #[test]
    fn overwrite_reuses_slot_and_bounds_capacity() {
        let dir = tempdir().unwrap();
        // Small segments so churn would rotate under the old append model.
        let d = Delta::create_with_capacity(dir.path(), 64 * 1024).unwrap();

        let churn = [2u8; 32];
        d.put(&churn, &record(0, 100), 1).unwrap();
        let cap_after_first = d.stats().capacity_bytes;

        // Rewrite the same hot key thousands of times. With in-place reuse the
        // capacity must plateau (not grow linearly with writes).
        for i in 0..5000u32 {
            d.put(&churn, &record((i % 251) as u8, 100), 1).unwrap();
        }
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
        let dir = tempdir().unwrap();
        // One 4 KiB segment holds a handful of 600B (1 KiB-class) slots.
        let d = Delta::create_with_capacity(dir.path(), 4 * 1024).unwrap();
        let keys: Vec<[u8; 32]> = (0..16u8).map(|i| [i; 32]).collect();
        for pk in &keys {
            d.put(pk, &record(pk[0], 600), 1).unwrap();
        }
        let segs_before = d.stats().segments;
        assert!(segs_before > 1, "expected multiple segments");
        // Delete everything; each segment drains to zero occupancy and unlinks.
        for pk in &keys {
            d.tombstone(pk);
        }
        assert!(
            d.stats().segments < segs_before,
            "drained segments should be unlinked"
        );
    }

    #[test]
    fn concurrent_readers_during_churn() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempdir().unwrap();
        let d = Arc::new(Delta::create_with_capacity(dir.path(), 128 * 1024).unwrap());
        let key = [9u8; 32];
        d.put(&key, &record(0, 200), 1).unwrap();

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
            d.put(&key, &record(v, 200), 1).unwrap();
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
                d.put(&pk, &record(i, (i % 40) as usize + 8), 1).unwrap();
            }
            // Overwrite some to leave freed slots (which restore must rebuild).
            for i in 0..50u8 {
                let mut pk = [0u8; 32];
                pk[0] = i;
                pk[1] = i.wrapping_mul(3);
                d.put(&pk, &record(i, (i % 40) as usize + 8), 1).unwrap();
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
        d.put(&pk, &record(5, 32), 1).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap().len(), 32);
    }

    #[test]
    fn dedicated_segment_for_oversized_record() {
        let dir = tempdir().unwrap();
        let d = Delta::create_with_capacity(dir.path(), 4 * 1024).unwrap();
        let pk = [1u8; 32];
        let big = 2 * 1024 * 1024; // > 1 MiB max slab class
        d.put(&pk, &record(7, big), 1).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap().len(), big);
        // Overwriting frees the dedicated segment and makes a new one.
        d.put(&pk, &record(8, big), 1).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap()[0], 8);
    }
}
