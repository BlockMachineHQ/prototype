//! Mutable append-delta tier: replay writes land here. Fixed-capacity,
//! memory-mapped segment files written sequentially by a single writer (the
//! replay flush worker), plus an in-RAM sharded `pubkey -> location` index.
//! A tombstone shadows a base account that was deleted.
//!
//! Concurrency: exactly one writer thread (the flush worker drives
//! `put`/`tombstone`/`maybe_shrink`); many reader threads (the execute pool
//! drives `get`). The index shards and the segment table are `RwLock`s — reads
//! take read locks (concurrent), the writer takes write locks. Segment bytes
//! are read through a raw pointer into the mmap: the writer only ever touches
//! freshly-reserved space, readers only ever touch already-committed records,
//! so the regions are disjoint and the access is race-free.
//!
//! Persistence is Ctrl+C-only (`snapshot`/`restore`); there is no per-write
//! durability and no crash recovery — see the store docs.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};

use memmap2::{MmapMut, MmapOptions};
use serde::{Deserialize, Serialize};
use solana_pubkey::Pubkey;

use crate::base::SHARD_COUNT;
use crate::encode;
use crate::error::{Result, StoreError};
use crate::store::AccountView;

/// Default segment capacity. A segment holds ~hundreds of slots of writes; a
/// record larger than this gets a segment sized exactly to it.
const DEFAULT_SEGMENT_CAPACITY: usize = 128 * 1024 * 1024;

/// A delta location, or a tombstone hiding a base account.
#[derive(Clone, Copy, Serialize, Deserialize)]
enum Loc {
    Live { seg: u32, off: u64, size: u32 },
    Tomb,
}

/// Result of resolving a pubkey against the delta.
pub(crate) enum Lookup {
    /// Not written in the delta — the store should fall through to the base.
    NotInDelta,
    /// Tombstoned — the account is deleted; do not consult the base.
    Deleted,
    Found(AccountView),
}

/// One memory-mapped segment file. Bytes are accessed through `ptr` (captured
/// from `as_mut_ptr` at construction) so a single writer can append while
/// readers read committed records — see the module docs for the disjointness
/// argument that makes the raw access sound.
struct Segment {
    id: u32,
    mmap: MmapMut,
    ptr: *mut u8,
    capacity: usize,
}

// SAFETY: the raw `ptr` aliases `mmap`'s region; all concurrent access is to
// disjoint byte ranges (writer: fresh space; readers: committed records).
unsafe impl Send for Segment {}
unsafe impl Sync for Segment {}

impl Segment {
    fn filename(id: u32) -> String {
        format!("seg_{:06}.dat", id)
    }

    fn create(dir: &Path, id: u32, capacity: usize) -> Result<Self> {
        let path = dir.join(Self::filename(id));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        file.set_len(capacity as u64)?;
        // SAFETY: we own this freshly-created file exclusively.
        let mut mmap = unsafe { MmapOptions::new().map_mut(&file)? };
        let ptr = mmap.as_mut_ptr();
        Ok(Self {
            id,
            mmap,
            ptr,
            capacity,
        })
    }

    fn open(dir: &Path, id: u32, capacity: usize) -> Result<Self> {
        let path = dir.join(Self::filename(id));
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        if file.metadata()?.len() < capacity as u64 {
            file.set_len(capacity as u64)?;
        }
        // SAFETY: the store owns the segment files exclusively while open.
        let mut mmap = unsafe { MmapOptions::new().map_mut(&file)? };
        let ptr = mmap.as_mut_ptr();
        Ok(Self {
            id,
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
        // SAFETY: `off..off+len` is a committed record, written before its index
        // entry became visible and never mutated again.
        unsafe { std::slice::from_raw_parts(self.ptr.add(off), len) }
    }

    fn write_at(&self, off: usize, bytes: &[u8]) {
        assert!(
            off.checked_add(bytes.len())
                .is_some_and(|end| end <= self.capacity),
            "delta write out of segment bounds"
        );
        // SAFETY: single writer; `off..off+len` is freshly reserved space,
        // disjoint from every region any reader can resolve.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(off), bytes.len());
        }
    }

    fn flush(&self) -> std::io::Result<()> {
        self.mmap.flush()
    }
}

struct Segments {
    map: HashMap<u32, Arc<Segment>>,
    alive: HashMap<u32, u64>,
    active_id: u32,
    cursor: usize,
    next_id: u32,
}

/// Serializable delta state, persisted (with bank_slot + checkpoint) at SIGINT.
#[derive(Serialize, Deserialize)]
pub(crate) struct DeltaSnapshot {
    segments: Vec<SegMeta>,
    alive: Vec<(u32, u64)>,
    index: Vec<([u8; 32], Loc)>,
    active_id: u32,
    cursor: u64,
    next_id: u32,
    extra_len: i64,
}

#[derive(Serialize, Deserialize)]
struct SegMeta {
    id: u32,
    capacity: u64,
}

pub(crate) struct DeltaStats {
    pub segments: usize,
    pub alive_bytes: u64,
    pub capacity_bytes: u64,
}

pub(crate) struct Delta {
    dir: PathBuf,
    capacity: usize,
    segments: RwLock<Segments>,
    index: Vec<RwLock<HashMap<[u8; 32], Loc>>>,
    /// Net change to the resolvable-account count vs the base (informational).
    extra_len: AtomicI64,
}

fn new_index() -> Vec<RwLock<HashMap<[u8; 32], Loc>>> {
    (0..SHARD_COUNT).map(|_| RwLock::new(HashMap::new())).collect()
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

impl Delta {
    /// A fresh, empty delta. Clears any orphan segment files first.
    pub(crate) fn create(dir: &Path) -> Result<Self> {
        Self::create_with_capacity(dir, DEFAULT_SEGMENT_CAPACITY)
    }

    pub(crate) fn create_with_capacity(dir: &Path, capacity: usize) -> Result<Self> {
        fs::create_dir_all(dir)?;
        clean_segments(dir)?;
        let seg = Arc::new(Segment::create(dir, 0, capacity)?);
        let mut map = HashMap::new();
        map.insert(0u32, seg);
        let mut alive = HashMap::new();
        alive.insert(0u32, 0u64);
        Ok(Self {
            dir: dir.to_path_buf(),
            capacity,
            segments: RwLock::new(Segments {
                map,
                alive,
                active_id: 0,
                cursor: 0,
                next_id: 1,
            }),
            index: new_index(),
            extra_len: AtomicI64::new(0),
        })
    }

    /// Reload a delta from a persisted snapshot.
    pub(crate) fn restore(dir: &Path, snap: DeltaSnapshot) -> Result<Self> {
        let mut map = HashMap::new();
        for sm in &snap.segments {
            let seg = Segment::open(dir, sm.id, sm.capacity as usize)?;
            map.insert(sm.id, Arc::new(seg));
        }
        if !map.contains_key(&snap.active_id) {
            return Err(StoreError::Corrupt(format!(
                "delta state references missing active segment {}",
                snap.active_id
            )));
        }
        let alive: HashMap<u32, u64> = snap.alive.into_iter().collect();
        let index = new_index();
        for (pk, loc) in snap.index {
            index[pk[0] as usize].write().unwrap().insert(pk, loc);
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            capacity: DEFAULT_SEGMENT_CAPACITY,
            segments: RwLock::new(Segments {
                map,
                alive,
                active_id: snap.active_id,
                cursor: snap.cursor as usize,
                next_id: snap.next_id,
            }),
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

    /// `Some(true)` live, `Some(false)` tombstoned, `None` absent from the delta.
    pub(crate) fn peek_present(&self, pubkey: &[u8; 32]) -> Option<bool> {
        match self.index[pubkey[0] as usize].read().unwrap().get(pubkey) {
            Some(Loc::Live { .. }) => Some(true),
            Some(Loc::Tomb) => Some(false),
            None => None,
        }
    }

    /// Reserve `len` bytes of contiguous space in the active segment, rotating
    /// to a new segment if it won't fit. Returns the target segment + offset.
    fn reserve(&self, len: usize) -> Result<(Arc<Segment>, usize)> {
        let mut segs = self.segments.write().unwrap();
        let fits = {
            let active = segs
                .map
                .get(&segs.active_id)
                .expect("active segment present");
            segs.cursor + len <= active.capacity
        };
        if !fits {
            let new_cap = self.capacity.max(len);
            let id = segs.next_id;
            segs.next_id += 1;
            let seg = Arc::new(Segment::create(&self.dir, id, new_cap)?);
            segs.map.insert(id, seg);
            segs.alive.entry(id).or_insert(0);
            segs.active_id = id;
            segs.cursor = 0;
        }
        let active = segs
            .map
            .get(&segs.active_id)
            .expect("active segment present")
            .clone();
        let off = segs.cursor;
        segs.cursor += len;
        Ok((active, off))
    }

    fn dec_alive(&self, seg: u32, size: u64) {
        let mut segs = self.segments.write().unwrap();
        if let Some(a) = segs.alive.get_mut(&seg) {
            *a = a.saturating_sub(size);
        }
    }

    fn inc_alive(&self, seg: u32, size: u64) {
        let mut segs = self.segments.write().unwrap();
        *segs.alive.entry(seg).or_insert(0) += size;
    }

    /// Append an account record and point `pubkey` at it.
    pub(crate) fn put(&self, pubkey: &[u8; 32], record: &[u8]) -> Result<()> {
        let (seg_arc, off) = self.reserve(record.len())?;
        seg_arc.write_at(off, record);
        self.inc_alive(seg_arc.id, record.len() as u64);
        let prev = self.index[pubkey[0] as usize].write().unwrap().insert(
            *pubkey,
            Loc::Live {
                seg: seg_arc.id,
                off: off as u64,
                size: record.len() as u32,
            },
        );
        if let Some(Loc::Live { seg, size, .. }) = prev {
            self.dec_alive(seg, size as u64);
        }
        Ok(())
    }

    /// Tombstone `pubkey` (delete). The caller only calls this for a currently
    /// resolvable account.
    pub(crate) fn tombstone(&self, pubkey: &[u8; 32]) {
        let prev = self.index[pubkey[0] as usize]
            .write()
            .unwrap()
            .insert(*pubkey, Loc::Tomb);
        if let Some(Loc::Live { seg, size, .. }) = prev {
            self.dec_alive(seg, size as u64);
        }
    }

    pub(crate) fn get(&self, pubkey: &Pubkey) -> Result<Lookup> {
        let arr = pubkey.as_array();
        let shard = arr[0] as usize;
        loop {
            let loc = self.index[shard].read().unwrap().get(arr).copied();
            match loc {
                None => return Ok(Lookup::NotInDelta),
                Some(Loc::Tomb) => return Ok(Lookup::Deleted),
                Some(Loc::Live { seg, off, size }) => {
                    let arc = self.segments.read().unwrap().map.get(&seg).cloned();
                    let Some(seg_arc) = arc else {
                        // Segment shrunk away after we read the entry; the index
                        // has been re-pointed by now — retry.
                        continue;
                    };
                    let bytes = seg_arc.read(off as usize, size as usize);
                    let rec = encode::read_record(bytes).map_err(|reason| StoreError::Malformed {
                        context: "delta record",
                        reason: reason.into(),
                    })?;
                    return Ok(Lookup::Found(AccountView {
                        pubkey: *pubkey,
                        lamports: rec.lamports,
                        rent_epoch: rec.rent_epoch,
                        owner: Pubkey::new_from_array(rec.owner),
                        executable: rec.executable,
                        data: rec.data.to_vec(),
                    }));
                }
            }
        }
    }

    /// Repack the most-dead sealed segment, then drop it. Returns whether work
    /// was done. Single-writer only (the flush worker).
    pub(crate) fn maybe_shrink(&self) -> Result<bool> {
        let dead = {
            let segs = self.segments.read().unwrap();
            let mut best: Option<(u32, u64)> = None;
            for (id, seg) in segs.map.iter() {
                if *id == segs.active_id {
                    continue;
                }
                let cap = seg.capacity as u64;
                let alive = segs.alive.get(id).copied().unwrap_or(0);
                // Dead-heavy: less than half the segment is live.
                if alive * 2 < cap && best.is_none_or(|(_, a)| alive < a) {
                    best = Some((*id, alive));
                }
            }
            best.map(|(id, _)| id)
        };
        let Some(dead) = dead else {
            return Ok(false);
        };
        let dead_arc = self.segments.read().unwrap().map.get(&dead).cloned();
        let Some(dead_arc) = dead_arc else {
            return Ok(false);
        };

        for shard in 0..SHARD_COUNT {
            let movers: Vec<([u8; 32], u64, u32)> = {
                let idx = self.index[shard].read().unwrap();
                idx.iter()
                    .filter_map(|(pk, loc)| match loc {
                        Loc::Live { seg, off, size } if *seg == dead => Some((*pk, *off, *size)),
                        _ => None,
                    })
                    .collect()
            };
            for (pk, off, size) in movers {
                let bytes = dead_arc.read(off as usize, size as usize).to_vec();
                let (seg_arc, newoff) = self.reserve(bytes.len())?;
                seg_arc.write_at(newoff, &bytes);
                self.index[shard].write().unwrap().insert(
                    pk,
                    Loc::Live {
                        seg: seg_arc.id,
                        off: newoff as u64,
                        size,
                    },
                );
                self.inc_alive(seg_arc.id, size as u64);
                self.dec_alive(dead, size as u64);
            }
        }

        {
            let mut segs = self.segments.write().unwrap();
            let alive = segs.alive.get(&dead).copied().unwrap_or(0);
            if dead != segs.active_id && alive == 0 {
                segs.map.remove(&dead);
                segs.alive.remove(&dead);
            } else {
                // Active or still-referenced — leave it.
                return Ok(true);
            }
        }
        // Unlink after dropping it from the table. Any reader still holding an
        // Arc keeps the inode (and its mmap) alive until done.
        let _ = fs::remove_file(self.dir.join(Segment::filename(dead)));
        Ok(true)
    }

    pub(crate) fn stats(&self) -> DeltaStats {
        let segs = self.segments.read().unwrap();
        DeltaStats {
            segments: segs.map.len(),
            alive_bytes: segs.alive.values().sum(),
            capacity_bytes: segs.map.values().map(|s| s.capacity as u64).sum(),
        }
    }

    pub(crate) fn flush_segments(&self) -> Result<()> {
        let segs = self.segments.read().unwrap();
        for seg in segs.map.values() {
            seg.flush()?;
        }
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> DeltaSnapshot {
        let segs = self.segments.read().unwrap();
        let segments = segs
            .map
            .values()
            .map(|s| SegMeta {
                id: s.id,
                capacity: s.capacity as u64,
            })
            .collect();
        let alive = segs.alive.iter().map(|(k, v)| (*k, *v)).collect();
        drop(segs);
        let mut index = Vec::new();
        for shard in &self.index {
            for (pk, loc) in shard.read().unwrap().iter() {
                index.push((*pk, *loc));
            }
        }
        let segs = self.segments.read().unwrap();
        DeltaSnapshot {
            segments,
            alive,
            index,
            active_id: segs.active_id,
            cursor: segs.cursor as u64,
            next_id: segs.next_id,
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
        encode::write_record(&mut out, 1, 0, &[byte; 32], false, &vec![byte; len]);
        out
    }

    fn found_data(d: &Delta, pk: &[u8; 32]) -> Option<Vec<u8>> {
        match d.get(&Pubkey::new_from_array(*pk)).unwrap() {
            Lookup::Found(v) => Some(v.data),
            _ => None,
        }
    }

    #[test]
    fn put_get_tombstone() {
        let dir = tempdir().unwrap();
        let d = Delta::create_with_capacity(dir.path(), 64 * 1024).unwrap();
        let pk = [3u8; 32];
        d.put(&pk, &record(7, 10)).unwrap();
        assert_eq!(found_data(&d, &pk).unwrap(), vec![7u8; 10]);
        d.tombstone(&pk);
        assert!(matches!(d.get(&Pubkey::new_from_array(pk)).unwrap(), Lookup::Deleted));
    }

    #[test]
    fn rotation_and_shrink_reclaims_dead_segment() {
        let dir = tempdir().unwrap();
        // Tiny segments so a handful of records rotate.
        let d = Delta::create_with_capacity(dir.path(), 4 * 1024).unwrap();

        // A long-lived key, then churn one key across many segments so early
        // segments go fully dead.
        let keep = [1u8; 32];
        d.put(&keep, &record(1, 100)).unwrap();

        let churn = [2u8; 32];
        for i in 0..400u32 {
            // ~600B record forces rotation through the 4 KiB segments.
            d.put(&churn, &record((i % 251) as u8, 600)).unwrap();
        }
        let before = d.stats().segments;
        assert!(before > 1, "expected multiple segments, got {before}");

        let mut shrunk = false;
        for _ in 0..before {
            if d.maybe_shrink().unwrap() {
                shrunk = true;
            }
        }
        assert!(shrunk, "shrink should have reclaimed a dead segment");
        assert!(d.stats().segments <= before);

        // Reads still resolve after shrink.
        assert_eq!(found_data(&d, &keep).unwrap(), vec![1u8; 100]);
        assert_eq!(found_data(&d, &churn).unwrap().len(), 600);
    }

    #[test]
    fn snapshot_restore_preserves_entries() {
        let dir = tempdir().unwrap();
        let snap = {
            let d = Delta::create_with_capacity(dir.path(), 8 * 1024).unwrap();
            for i in 0..200u8 {
                let mut pk = [0u8; 32];
                pk[0] = i;
                pk[1] = i.wrapping_mul(3);
                d.put(&pk, &record(i, (i % 40) as usize)).unwrap();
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
            assert_eq!(found_data(&d, &pk).unwrap().len(), (i % 40) as usize);
        }
    }
}
