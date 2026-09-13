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
//! location, after which the writer can recycle it immediately. Same-class
//! overwrites hold the write lock through the byte copy and size publication.
//! Segment unlink stays `Arc`-guarded.
//!
//! Free-lists are not serialized; `restore` rebuilds them by scanning each
//! class-homogeneous segment's slot grid against occupied slots.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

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
/// record length (≤ the slot width); `class`/`slot_size` identify the slot grid.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Loc {
    Live {
        seg: u32,
        slot: u32,
        size: u32,
        class: u16,
        slot_size: u32,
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
        // The store is durably dirty before any canonical mutation. Persist
        // surviving segment inodes and directory entries at clean shutdown,
        // before publishing state.bin, rather than forcing journal commits for
        // transient segments on the replay/root critical path.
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

        // Freed dedicated segments are never reused; a drained non-active slab segment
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

    /// Write and publish one current account value, retaining its allocation
    /// only when placement is unchanged. Exactly one writer, as for allocation.
    pub(crate) fn put(&self, pubkey: &[u8; 32], record: &[u8]) -> Result<Option<bool>> {
        let old_size = {
            let mut shard = self.index[pubkey[0] as usize].write().unwrap();
            match shard.get_mut(pubkey) {
                Some(Loc::Live {
                    seg,
                    slot,
                    size,
                    class,
                    slot_size,
                }) if match placement_of(record.len()) {
                    Placement::Slab {
                        class: new_class,
                        slot_size: new_slot_size,
                    } => *class == new_class && *slot_size == new_slot_size,
                    Placement::Dedicated => {
                        *class == DEDICATED && *slot_size as usize == record.len()
                    }
                } =>
                {
                    // Same order as get: index -> segments, never allocator.
                    // Readers retain the index guard until their owned copy is
                    // complete; no borrowed record survives this exclusive guard.
                    let segments = self.segments.read().unwrap();
                    let segment = segments.get(seg).expect("index references a live segment");
                    segment.write_at(*slot as usize * *slot_size as usize, record);
                    let old = *size;
                    *size = record.len() as u32;
                    Some(old)
                }
                _ => None,
            }
        };
        if let Some(old_size) = old_size {
            // Release index/segments before allocator: snapshot_ref takes index
            // then allocator, while allocation takes allocator then segments.
            // Occupancy/capacity and extra_len do not change. Allocation/free-list
            // counters continue to count actual allocations/free-list pops only.
            let mut state = self.alloc.lock().unwrap();
            state.alive_bytes = state.alive_bytes - u64::from(old_size) + record.len() as u64;
            return Ok(Some(true));
        }
        self.put_allocated(pubkey, record)
    }

    /// Original allocate/write/repoint/free path; also the benchmark control.
    fn put_allocated(&self, pubkey: &[u8; 32], record: &[u8]) -> Result<Option<bool>> {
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

    pub(crate) fn contains_index_entry(&self, pubkey: &Pubkey) -> bool {
        self.index[pubkey.as_array()[0] as usize]
            .read()
            .unwrap()
            .contains_key(pubkey.as_array())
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
        for (id, seg) in segs.iter() {
            seg.flush()?;
            // msync covers mapped bytes; explicitly persist inode metadata too.
            // Open only for this sync so normal replay retains no extra fds.
            File::open(self.dir.join(Segment::filename(*id)))?.sync_all()?;
        }
        // Persist segment creation/removal before the caller publishes a clean
        // checkpoint that references this exact segment set.
        File::open(&self.dir)?.sync_all()?;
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

    fn location(d: &Delta, pk: &[u8; 32]) -> Loc {
        d.index[pk[0] as usize].read().unwrap()[pk]
    }

    #[test]
    fn overwrite_placement_accounting_and_restore() {
        let dir = tempdir().unwrap();
        let key = [42; 32];
        let other = [43; 32];
        let d = Delta::create_with_capacity(dir.path(), 4096).unwrap();
        // Seed with the old path and restore its unchanged serialized format.
        d.put_allocated(&key, &record(1, 100)).unwrap();
        d.put_allocated(&other, &record(2, 100)).unwrap();
        d.add_extra_len(2);
        d.flush_segments().unwrap();
        let snapshot = bincode::serialize(&d.snapshot_ref()).unwrap();
        drop(d);
        let d = Delta::restore(dir.path(), bincode::deserialize(&snapshot).unwrap()).unwrap();
        let initial = location(&d, &key);
        let initial_stats = d.stats();
        for len in [110, 90, 100] {
            assert_eq!(d.put(&key, &record(3, len)).unwrap(), Some(true));
            let Loc::Live {
                seg,
                slot,
                class,
                slot_size,
                ..
            } = initial
            else {
                panic!()
            };
            assert!(matches!(location(&d, &key), Loc::Live {
                seg: s, slot: t, class: c, slot_size: w, ..
            } if (s, t, c, w) == (seg, slot, class, slot_size)));
            assert_eq!(
                d.stats().alive_bytes,
                (record(3, len).len() + record(2, 100).len()) as u64
            );
            assert_eq!(d.stats().allocations, 0);
            assert_eq!(d.stats().capacity_bytes, initial_stats.capacity_bytes);
            assert_eq!(
                d.stats().occupied_slot_bytes,
                initial_stats.occupied_slot_bytes
            );
            assert_eq!(d.extra_len(), 2);
            assert_eq!(found_data(&d, &key).unwrap(), vec![3; len]);
        }
        // Cross-class growth/shrink and dedicated size changes must allocate.
        for len in [
            3000,
            100,
            2 * 1024 * 1024,
            2 * 1024 * 1024 + 8,
            2 * 1024 * 1024,
            100,
        ] {
            let before = d.stats().allocations;
            let old = location(&d, &key);
            d.put(&key, &record(4, len)).unwrap();
            assert!(location(&d, &key) != old);
            assert_eq!(d.stats().allocations, before + 1);
            assert_eq!(found_data(&d, &key).unwrap(), vec![4; len]);
        }
        for retain in [true, false] {
            assert_eq!(d.delete(&key, retain), Some(true));
            d.add_extra_len(-1);
            assert_eq!(d.stats().alive_bytes, record(2, 100).len() as u64);
            assert_eq!(
                d.put(&key, &record(5, 100)).unwrap(),
                retain.then_some(false)
            );
            d.add_extra_len(1);
        }
        d.put(&key, &record(6, 2 * 1024 * 1024)).unwrap();
        let old = location(&d, &key);
        let before = d.stats();
        d.put(&key, &record(7, 2 * 1024 * 1024)).unwrap();
        assert!(location(&d, &key) == old);
        let after = d.stats();
        assert_eq!(
            after.alive_bytes,
            (record(7, 2 * 1024 * 1024).len() + record(2, 100).len()) as u64
        );
        assert_eq!(
            after.occupied_slot_bytes,
            record(7, 2 * 1024 * 1024).len() as u64 + 192
        );
        assert_eq!(after.allocations, before.allocations);
        assert_eq!(after.capacity_bytes, before.capacity_bytes);
        assert_eq!(after.occupied_slot_bytes, before.occupied_slot_bytes);
        assert_eq!(after.alive_bytes, before.alive_bytes);
        d.flush_segments().unwrap();
        let snapshot = bincode::serialize(&d.snapshot_ref()).unwrap();
        drop(d);
        let d = Delta::restore(dir.path(), bincode::deserialize(&snapshot).unwrap()).unwrap();
        assert_eq!(d.extra_len(), 2);
        assert_eq!(d.stats().alive_bytes, after.alive_bytes);
        assert_eq!(d.stats().occupied_slot_bytes, after.occupied_slot_bytes);
        assert_eq!(found_data(&d, &key).unwrap(), vec![7; 2 * 1024 * 1024]);
        d.put(&key, &record(8, 2 * 1024 * 1024)).unwrap();
        assert_eq!(d.stats().allocations, 0);
        assert_eq!(found_data(&d, &other).unwrap(), vec![2; 100]);
    }

    #[test]
    fn overwrite_readers_copy_complete_versions_including_dedicated() {
        use std::sync::Barrier;
        for len in [100, 2 * 1024 * 1024] {
            let dir = tempdir().unwrap();
            let d = Delta::create_with_capacity(dir.path(), 4096).unwrap();
            let key = [7; 32];
            d.put(&key, &record(1, len)).unwrap();
            let retained = match d.get(&Pubkey::new_from_array(key)).unwrap() {
                Lookup::Found(v) => v,
                _ => panic!(),
            };
            let barrier = Barrier::new(5);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    let d = &d;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        let mut complete_versions = true;
                        for round in 0..64 {
                            barrier.wait();
                            complete_versions &= match d.get(&Pubkey::new_from_array(key)) {
                                Ok(Lookup::Found(v)) => {
                                    v.data.len() == len
                                        && (v.modification_slot == round + 1
                                            || v.modification_slot == round + 2)
                                        && v.owner.to_bytes() == [v.modification_slot as u8; 32]
                                        && v.data
                                            .iter()
                                            .all(|b| u64::from(*b) == v.modification_slot)
                                }
                                _ => false,
                            };
                            barrier.wait();
                        }
                        // Finish all barriers before reporting a bad read.
                        assert!(complete_versions);
                    });
                }
                for i in 0..64 {
                    let bytes = record(i + 2, len);
                    barrier.wait();
                    d.put(&key, &bytes).unwrap();
                    barrier.wait();
                }
            });
            assert_eq!(retained.data, vec![1; len]);
            assert_eq!(retained.modification_slot, 1);
            assert_eq!(d.stats().allocations, 1);
        }
    }

    /// Real segment files, paired alternating order, seeded before timing.
    /// Both arms use current deferred inode sync; final persistence is separate.
    #[test]
    #[ignore = "manual disk-backed wall benchmark"]
    fn benchmark_same_allocation_overwrite() {
        use std::time::Instant;
        for (name, sizes, keys, rounds) in [
            ("slab", vec![0, 165, 512, 4096, 32 * 1024], 1024, 1280),
            ("dedicated", vec![2 * 1024 * 1024], 8, 32),
            (
                "mixed",
                vec![165, 512, 4096, 32 * 1024, 2 * 1024 * 1024],
                40,
                32,
            ),
        ] {
            for pair in 0..5 {
                for reuse in if pair % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                } {
                    let dir = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                    let d = Delta::create(dir.path()).unwrap();
                    let keys: Vec<_> = (0..keys as u32)
                        .map(|i| {
                            let mut key = [0; 32];
                            key[..4].copy_from_slice(&i.to_le_bytes());
                            key
                        })
                        .collect();
                    let records: Vec<_> = [1, 2]
                        .into_iter()
                        .map(|v| sizes.iter().map(|len| record(v, *len)).collect::<Vec<_>>())
                        .collect();
                    for (i, key) in keys.iter().enumerate() {
                        d.put_allocated(key, &records[0][i % sizes.len()]).unwrap();
                    }
                    d.flush_segments().unwrap();
                    let start = Instant::now();
                    for round in 0..rounds {
                        for (i, key) in keys.iter().enumerate() {
                            let bytes = &records[round % 2][i % sizes.len()];
                            if reuse {
                                d.put(key, bytes)
                            } else {
                                d.put_allocated(key, bytes)
                            }
                            .unwrap();
                        }
                    }
                    let write_wall = start.elapsed();
                    let sync = Instant::now();
                    d.flush_segments().unwrap();
                    let sync_wall = sync.elapsed();
                    for (i, key) in keys.iter().enumerate() {
                        assert_eq!(
                            found_data(&d, key).unwrap(),
                            vec![2; sizes[i % sizes.len()]]
                        );
                    }
                    eprintln!(
                        "{name} pair={pair} reuse={reuse} writes={} write_ms={:.3} sync_ms={:.3} allocations={} capacity={}",
                        keys.len() * rounds,
                        write_wall.as_secs_f64() * 1000.,
                        sync_wall.as_secs_f64() * 1000.,
                        d.stats().allocations,
                        d.stats().capacity_bytes
                    );
                }
            }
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
        }
        assert_eq!(found_data(&d, &churn).unwrap().len(), 100);
        let cap_final = d.stats().capacity_bytes;
        assert_eq!(
            cap_final, cap_after_first,
            "hot-key churn must not grow capacity ({cap_after_first} -> {cap_final})"
        );
        let stats = d.stats();
        assert_eq!(stats.allocations, 1);
        assert_eq!(stats.reused, 0, "overwrite does not pop the free-list");
    }

    #[test]
    fn drained_segment_is_unlinked() {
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
        // Same allocated size retains the dedicated segment.
        d.put(&pk, &record(8, big)).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap()[0], 8);
    }
}
