//! Immutable base tier: the snapshot's landed append-vec files plus a
//! per-shard sorted `(pubkey -> av_index, offset)` index. Built once by the
//! bootstrap pipeline, then memory-mapped read-only — lock-free reads, no
//! rebalancing.
//!
//! On-disk under `<db>/base/`:
//!   - `av_registry`: bincode `Vec<String>` of landed AV filenames; the
//!     `av_index` field of an index entry indexes it.
//!   - `shard_<NNN>.idx`: packed, pubkey-ascending array of [`IndexEntry`].
//!   - `shard_<NNN>.jump`: checksummed sparse-prefix accelerator. Persisting
//!     this tiny sidecar avoids stride-faulting the huge `.idx` mmaps to rebuild
//!     the jump table on every cold restart.
//!
//! The landed append-vec files live under `<db>/accounts/<filename>`.
//!
//! A read shards by `pubkey[0]`, narrows the shard's mmap'd sorted array with a
//! small in-RAM jump table (sampled prefixes), binary-searches the window, then
//! decodes the account directly off the mmap'd append-vec (`appendvec::parse_at`).

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use bytemuck::{Pod, Zeroable};
use memmap2::{Mmap, MmapOptions};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use solana_pubkey::Pubkey;

use crate::appendvec;
use crate::error::{Result, StoreError};
use crate::store::{
    AccountView, GpaAccount, GpaAccountFields, GpaAccountSource, GpaDataSlice, GpaFilter,
    project_gpa_account,
};

pub(crate) const SHARD_COUNT: usize = 256;

/// One jump-table sample per this many index entries. ~1 KiB of samples per
/// 1 M-entry shard (8 B each), so the binary search starts inside a window of
/// `JUMP_STRIDE` entries — a couple of cache lines on a warm mmap.
const JUMP_STRIDE: usize = 1024;
const JUMP_VERSION: u32 = 1;

const REGISTRY_FILE: &str = "av_registry";

/// Fixed-size base index record. `_pad` keeps the struct 8-byte aligned and a
/// multiple of 8 so the on-disk array casts cleanly via `bytemuck`.
#[repr(C)]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct IndexEntry {
    pub pubkey: [u8; 32],
    pub av_index: u32,
    pub _pad: u32,
    /// Byte offset of the record's `StoredMeta` within its landed append-vec.
    pub offset: u64,
}
const _: () = assert!(std::mem::size_of::<IndexEntry>() == 48);

pub(crate) fn base_dir(db: &Path) -> PathBuf {
    db.join("base")
}

pub(crate) fn accounts_dir(db: &Path) -> PathBuf {
    db.join("accounts")
}

fn shard_index_path(base: &Path, shard: u8) -> PathBuf {
    base.join(format!("shard_{:03}.idx", shard))
}

fn shard_jump_path(base: &Path, shard: u8) -> PathBuf {
    base.join(format!("shard_{:03}.jump", shard))
}

// ---- Build side (called by the bootstrap pipeline via `bm_store`) ----------

/// Write one shard's sorted index. `entries` MUST be ascending by pubkey.
/// Returns the entry count.
pub fn write_shard_index(base: &Path, shard: u8, entries: &[IndexEntry]) -> Result<u64> {
    fs::create_dir_all(base)?;
    let path = shard_index_path(base, shard);
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&path)?;
    f.write_all(bytemuck::cast_slice(entries))?;
    f.flush()?;
    write_jump_sidecar(base, shard, entries)?;
    Ok(entries.len() as u64)
}

/// Write the `av_index -> filename` registry. `filenames[i]` is the landed
/// append-vec filename (under `<db>/accounts/`) for `av_index == i`.
pub fn write_registry(base: &Path, filenames: &[String]) -> Result<()> {
    fs::create_dir_all(base)?;
    let bytes = bincode::serialize(filenames)?;
    fs::write(base.join(REGISTRY_FILE), bytes)?;
    Ok(())
}

// ---- Read side -------------------------------------------------------------

/// Sparse in-RAM accelerator over a shard's sorted index: every `JUMP_STRIDE`th
/// entry's leading 8 pubkey bytes, big-endian-comparable as the raw array.
struct Jump {
    stride: usize,
    keys: Vec<[u8; 8]>,
}

#[derive(Serialize, Deserialize)]
struct JumpPayload {
    version: u32,
    stride: u32,
    entry_count: u64,
    keys: Vec<[u8; 8]>,
}

#[derive(Serialize, Deserialize)]
struct JumpEnvelope {
    checksum: [u8; 32],
    payload: Vec<u8>,
}

impl Jump {
    fn build(entries: &[IndexEntry]) -> Self {
        let stride = JUMP_STRIDE;
        let mut keys = Vec::with_capacity(entries.len() / stride + 1);
        let mut i = 0;
        while i < entries.len() {
            keys.push(entries[i].pubkey[..8].try_into().expect("32 >= 8"));
            i += stride;
        }
        Self { stride, keys }
    }

    fn load(base: &Path, shard: u8, entries: &[IndexEntry]) -> Result<Option<Self>> {
        let bytes = match fs::read(shard_jump_path(base, shard)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let envelope: JumpEnvelope = bincode::deserialize(&bytes)?;
        if *blake3::hash(&envelope.payload).as_bytes() != envelope.checksum {
            return Err(StoreError::Corrupt(format!(
                "base shard {shard} jump checksum mismatch"
            )));
        }
        let payload: JumpPayload = bincode::deserialize(&envelope.payload)?;
        let expected_keys = entries.len().div_ceil(JUMP_STRIDE);
        if payload.version != JUMP_VERSION
            || payload.stride as usize != JUMP_STRIDE
            || payload.entry_count != entries.len() as u64
            || payload.keys.len() != expected_keys
        {
            return Err(StoreError::Corrupt(format!(
                "base shard {shard} jump metadata mismatch"
            )));
        }
        // Two page touches catch a sidecar copied from a same-sized foreign
        // shard without stride-scanning the index (which would defeat the fast
        // reopen). Full base-body trust is addressed by snapshot verification.
        if let Some(first) = payload.keys.first()
            && *first != entries[0].pubkey[..8]
        {
            return Err(StoreError::Corrupt(format!(
                "base shard {shard} jump first key mismatch"
            )));
        }
        if let Some(last) = payload.keys.last() {
            let index = (payload.keys.len() - 1) * JUMP_STRIDE;
            if *last != entries[index].pubkey[..8] {
                return Err(StoreError::Corrupt(format!(
                    "base shard {shard} jump last key mismatch"
                )));
            }
        }
        Ok(Some(Self {
            stride: JUMP_STRIDE,
            keys: payload.keys,
        }))
    }

    /// Narrow to `[lo, hi)` entry indices that can contain `pubkey`.
    ///
    /// The samples are only the leading 8 pubkey bytes, so a prefix shared by
    /// more than `stride` consecutive accounts spans MULTIPLE jump-blocks, and
    /// several samples equal the target prefix. `hi` must therefore extend past
    /// the LAST equal sample, and `lo` must start one block before the FIRST
    /// equal-or-greater sample — NOT one block before the last equal sample
    /// (which would skip the earlier blocks of the run and make those accounts
    /// unfindable, `get` returning `None` for a present, correctly-sorted entry).
    fn narrow(&self, pubkey: &[u8; 32], n: usize) -> (usize, usize) {
        if self.keys.is_empty() {
            return (0, 0);
        }
        let target: [u8; 8] = pubkey[..8].try_into().expect("32 >= 8");
        // First sample strictly greater than the target prefix: the run of
        // entries with prefix == target ends within block `k_hi - 1`.
        let k_hi = self.keys.partition_point(|key| *key <= target);
        if k_hi == 0 {
            // target prefix < smallest sample -> target precedes entry 0.
            return (0, 0);
        }
        // First sample >= target. The prefix run can begin in the block just
        // before it, so start one block earlier.
        let k_lo = self.keys.partition_point(|key| *key < target);
        let lo = k_lo.saturating_sub(1) * self.stride;
        let hi = if k_hi >= self.keys.len() {
            n
        } else {
            (k_hi * self.stride).min(n)
        };
        (lo, hi.max(lo))
    }
}

fn write_jump_sidecar(base: &Path, shard: u8, entries: &[IndexEntry]) -> Result<()> {
    let jump = Jump::build(entries);
    let payload = bincode::serialize(&JumpPayload {
        version: JUMP_VERSION,
        stride: JUMP_STRIDE as u32,
        entry_count: entries.len() as u64,
        keys: jump.keys,
    })?;
    let bytes = bincode::serialize(&JumpEnvelope {
        checksum: *blake3::hash(&payload).as_bytes(),
        payload,
    })?;
    let path = shard_jump_path(base, shard);
    let tmp = path.with_extension("jump.tmp");
    fs::write(&tmp, bytes)?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(tmp, path)?;
    Ok(())
}

struct ShardIndex {
    /// `None` for an empty shard (a zero-length / absent index file).
    mmap: Option<Mmap>,
    jump: Jump,
}

impl ShardIndex {
    fn entries(&self) -> &[IndexEntry] {
        match &self.mmap {
            Some(m) => bytemuck::cast_slice(&m[..]),
            None => &[],
        }
    }

    fn get(&self, pubkey: &[u8; 32]) -> Option<IndexEntry> {
        let entries = self.entries();
        let (mut lo, mut hi) = self.jump.narrow(pubkey, entries.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match entries[mid].pubkey.cmp(pubkey) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(entries[mid]),
            }
        }
        None
    }
}

/// Borrowed view of one base-index winner record, decoded zero-copy off the
/// mmap'd landed append-vec (the parse-side twin of `scan_owned`'s
/// `AccountView`, without copying `data`).
pub struct BaseRecord<'a> {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

pub(crate) struct Base {
    append_vecs: Vec<BaseAppendVec>,
    shards: Vec<ShardIndex>,
    count: u64,
}

struct BaseAppendVec {
    mmap: Mmap,
    modification_slot: u64,
}

fn append_vec_slot(filename: &str) -> Result<u64> {
    let Some((slot, id)) = filename.split_once('.') else {
        return Err(StoreError::Corrupt(format!(
            "invalid append-vec registry filename {filename:?}"
        )));
    };
    if slot.is_empty() || id.is_empty() || id.contains('.') {
        return Err(StoreError::Corrupt(format!(
            "invalid append-vec registry filename {filename:?}"
        )));
    }
    let slot = slot.parse().map_err(|_| {
        StoreError::Corrupt(format!(
            "invalid append-vec slot in registry filename {filename:?}"
        ))
    })?;
    let _: u64 = id.parse().map_err(|_| {
        StoreError::Corrupt(format!(
            "invalid append-vec id in registry filename {filename:?}"
        ))
    })?;
    Ok(slot)
}

impl Base {
    /// Load the base if one was built (`base/av_registry` present). Returns
    /// `None` for a not-yet-bootstrapped store (callers treat that as empty).
    pub(crate) fn load(db: &Path) -> Result<Option<Base>> {
        let base = base_dir(db);
        let registry_path = base.join(REGISTRY_FILE);
        if !registry_path.exists() {
            return Ok(None);
        }

        let filenames: Vec<String> = bincode::deserialize(&fs::read(&registry_path)?)?;
        let accounts = accounts_dir(db);
        // Map every landed append-vec up front. This is open()+mmap()+close()
        // per file over the whole snapshot (~500k files on mainnet), which is
        // syscall-bound, so fan it across the rayon pool — serial open cost the
        // 2026-06-30 cold start ~6.5 min. `map` preserves registry order, so
        // `av_mmaps[av_index]` stays correct.
        let open_start = std::time::Instant::now();
        let append_vecs: Vec<BaseAppendVec> = filenames
            .par_iter()
            .map(|name| {
                let modification_slot = append_vec_slot(name)?;
                let path = accounts.join(name);
                let file = File::open(&path).map_err(|e| {
                    StoreError::Corrupt(format!("open landed append-vec {}: {e}", path.display()))
                })?;
                // SAFETY: base append-vecs are immutable for the store's lifetime.
                Ok(BaseAppendVec {
                    mmap: unsafe { MmapOptions::new().map(&file)? },
                    modification_slot,
                })
            })
            .collect::<Result<Vec<BaseAppendVec>>>()?;
        tracing::info!(
            append_vecs = append_vecs.len(),
            elapsed_ms = open_start.elapsed().as_millis() as u64,
            "base append-vecs mmap'd"
        );

        let mut shards = Vec::with_capacity(SHARD_COUNT);
        let mut count = 0u64;
        for s in 0..SHARD_COUNT {
            let path = shard_index_path(&base, s as u8);
            let mmap = match File::open(&path) {
                Ok(file) => {
                    let len = file.metadata()?.len();
                    if len == 0 {
                        None
                    } else if len % std::mem::size_of::<IndexEntry>() as u64 != 0 {
                        return Err(StoreError::Corrupt(format!(
                            "shard {s} index size {len} not a multiple of {}",
                            std::mem::size_of::<IndexEntry>()
                        )));
                    } else {
                        // SAFETY: index files are immutable after bootstrap.
                        Some(unsafe { MmapOptions::new().map(&file)? })
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(e.into()),
            };
            let jump = {
                let entries: &[IndexEntry] = match &mmap {
                    Some(m) => bytemuck::cast_slice(&m[..]),
                    None => &[],
                };
                count += entries.len() as u64;
                match Jump::load(&base, s as u8, entries) {
                    Ok(Some(jump)) => jump,
                    Ok(None) => {
                        // One-time self-upgrade for a base built before jump
                        // sidecars existed. This open pays the old stride scan;
                        // every subsequent reopen loads only the tiny sidecar.
                        let jump = Jump::build(entries);
                        if let Err(error) = write_jump_sidecar(&base, s as u8, entries) {
                            tracing::warn!(shard = s, %error, "failed to persist base jump sidecar");
                        }
                        jump
                    }
                    Err(error) => {
                        // Sidecars are derived accelerators, never source of
                        // truth. Rebuild exactly from the immutable sorted index.
                        tracing::warn!(shard = s, %error, "rebuilding invalid base jump sidecar");
                        let jump = Jump::build(entries);
                        if let Err(error) = write_jump_sidecar(&base, s as u8, entries) {
                            tracing::warn!(shard = s, %error, "failed to replace base jump sidecar");
                        }
                        jump
                    }
                }
            };
            shards.push(ShardIndex { mmap, jump });
        }

        Ok(Some(Base {
            append_vecs,
            shards,
            count,
        }))
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn build_owner_entries(&self, owners: &[Pubkey]) -> Result<Vec<Vec<IndexEntry>>> {
        let positions: std::collections::HashMap<[u8; 32], usize> = owners
            .iter()
            .enumerate()
            .map(|(index, owner)| (owner.to_bytes(), index))
            .collect();
        let per_shard: Vec<Vec<Vec<IndexEntry>>> = self
            .shards
            .par_iter()
            .map(|shard| {
                let mut matches = vec![Vec::new(); owners.len()];
                let entries: &[IndexEntry] = match &shard.mmap {
                    Some(mmap) => bytemuck::cast_slice(&mmap[..]),
                    None => return Ok(matches),
                };
                for entry in entries {
                    let append_vec =
                        self.append_vecs
                            .get(entry.av_index as usize)
                            .ok_or_else(|| {
                                StoreError::Corrupt(format!(
                                    "base entry av_index {} out of range",
                                    entry.av_index
                                ))
                            })?;
                    let offset = usize::try_from(entry.offset).map_err(|_| {
                        StoreError::Corrupt("base entry offset exceeds usize".into())
                    })?;
                    if appendvec::lamports_at(&append_vec.mmap, offset).map_err(|reason| {
                        StoreError::Malformed {
                            context: "base appendvec lamports",
                            reason: reason.into(),
                        }
                    })? == 0
                    {
                        continue;
                    }
                    let owner =
                        appendvec::owner_at(&append_vec.mmap, offset).map_err(|reason| {
                            StoreError::Malformed {
                                context: "base appendvec owner",
                                reason: reason.into(),
                            }
                        })?;
                    if let Some(index) = positions.get(&owner) {
                        matches[*index].push(*entry);
                    }
                }
                Ok(matches)
            })
            .collect::<Result<Vec<_>>>()?;

        let mut out = vec![Vec::new(); owners.len()];
        for shard in per_shard {
            for (owner, mut entries) in shard.into_iter().enumerate() {
                out[owner].append(&mut entries);
            }
        }
        for entries in &mut out {
            entries.sort_unstable_by_key(|entry| entry.pubkey);
        }
        Ok(out)
    }

    pub(crate) fn get_at(&self, entry: &IndexEntry) -> Result<AccountView> {
        let append_vec = self
            .append_vecs
            .get(entry.av_index as usize)
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "base entry av_index {} out of range",
                    entry.av_index
                ))
            })?;
        let offset = usize::try_from(entry.offset)
            .map_err(|_| StoreError::Corrupt("base entry offset exceeds usize".into()))?;
        let rec = appendvec::parse_at(&append_vec.mmap, offset).map_err(|reason| {
            StoreError::Malformed {
                context: "base appendvec",
                reason: reason.into(),
            }
        })?;
        if rec.pubkey != entry.pubkey {
            return Err(StoreError::Corrupt(
                "base index pubkey disagrees with appendvec record".into(),
            ));
        }
        let pubkey = Pubkey::new_from_array(rec.pubkey);
        Ok(AccountView {
            pubkey,
            modification_slot: append_vec.modification_slot,
            lamports: rec.lamports,
            rent_epoch: rec.rent_epoch,
            owner: Pubkey::new_from_array(rec.owner),
            executable: rec.executable,
            data: rec.data.to_vec(),
        })
    }

    pub(crate) fn get_at_for_gpa(
        &self,
        entry: &IndexEntry,
        owner: Pubkey,
        filters: &[GpaFilter],
        data_slice: Option<GpaDataSlice>,
        budget: &mut crate::store::GpaBudget,
    ) -> Result<Option<GpaAccount>> {
        let append_vec = self
            .append_vecs
            .get(entry.av_index as usize)
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "base entry av_index {} out of range",
                    entry.av_index
                ))
            })?;
        let offset = usize::try_from(entry.offset)
            .map_err(|_| StoreError::Corrupt("base entry offset exceeds usize".into()))?;
        let rec = appendvec::parse_at(&append_vec.mmap, offset).map_err(|reason| {
            StoreError::Malformed {
                context: "base appendvec",
                reason: reason.into(),
            }
        })?;
        if rec.pubkey != entry.pubkey {
            return Err(StoreError::Corrupt(
                "base index pubkey disagrees with appendvec record".into(),
            ));
        }
        let record_owner = Pubkey::new_from_array(rec.owner);
        if record_owner != owner {
            return Err(StoreError::Corrupt(format!(
                "base owner index nomination for {owner} references account owned by {record_owner}"
            )));
        }
        project_gpa_account(
            GpaAccountFields {
                pubkey: Pubkey::new_from_array(rec.pubkey),
                modification_slot: append_vec.modification_slot,
                lamports: rec.lamports,
                rent_epoch: rec.rent_epoch,
                owner: record_owner,
                executable: rec.executable,
                data: rec.data,
                source: GpaAccountSource::Base,
            },
            filters,
            data_slice,
            budget,
        )
    }

    pub(crate) fn contains(&self, pubkey: &Pubkey) -> bool {
        let arr = pubkey.as_array();
        self.shards[arr[0] as usize].get(arr).is_some()
    }

    /// Return the immutable base index location without touching appendvec data.
    pub(crate) fn locate(&self, pubkey: &Pubkey) -> Option<(u32, u64)> {
        let arr = pubkey.as_array();
        self.shards[arr[0] as usize]
            .get(arr)
            .map(|entry| (entry.av_index, entry.offset))
    }

    /// Append every base account whose owner is in `owners` and whose pubkey is
    /// NOT shadowed by the delta (`skip`) to `out`. A full immutable-base walk —
    /// used once per epoch by the reward/stakes recompute, not on the hot path.
    pub(crate) fn scan_owned(
        &self,
        skip: &std::collections::HashSet<[u8; 32]>,
        owners: &std::collections::HashSet<Pubkey>,
        out: &mut Vec<(Pubkey, AccountView)>,
    ) -> Result<()> {
        for shard in &self.shards {
            let entries: &[IndexEntry] = match &shard.mmap {
                Some(m) => bytemuck::cast_slice(&m[..]),
                None => continue,
            };
            for entry in entries {
                if skip.contains(&entry.pubkey) {
                    continue;
                }
                let append_vec =
                    self.append_vecs
                        .get(entry.av_index as usize)
                        .ok_or_else(|| {
                            StoreError::Corrupt(format!(
                                "base entry av_index {} out of range",
                                entry.av_index
                            ))
                        })?;
                let rec = appendvec::parse_at(&append_vec.mmap, entry.offset as usize).map_err(
                    |reason| StoreError::Malformed {
                        context: "base appendvec",
                        reason: reason.into(),
                    },
                )?;
                let owner = Pubkey::new_from_array(rec.owner);
                if !owners.contains(&owner) {
                    continue;
                }
                let pubkey = Pubkey::new_from_array(rec.pubkey);
                out.push((
                    pubkey,
                    AccountView {
                        pubkey,
                        modification_slot: append_vec.modification_slot,
                        lamports: rec.lamports,
                        rent_epoch: rec.rent_epoch,
                        owner,
                        executable: rec.executable,
                        data: rec.data.to_vec(),
                    },
                ));
            }
        }
        Ok(())
    }

    /// Fold an accumulator over EVERY base-index winner (one record per
    /// pubkey — the bootstrap merge already dedup'd max-slot across
    /// append-vecs and dropped zero-lamport winners).
    ///
    /// Iteration is append-vec-major, not shard-major: a shard-major walk
    /// dereferences pubkey-sorted entries across every landed append-vec, so
    /// the ~10 accounts sharing each page are visited by different shards far
    /// apart in time and the page is re-faulted (with readaround) many times
    /// over — observed live as ~10x read amplification and a multi-hour
    /// bootstrap verification window (2026-09-10 P1/A1 wedge). Instead, the
    /// winner `(av_index, offset)` locations are first collected from the
    /// index (sequential shard reads, exact-capacity per-av vectors), then
    /// each append-vec's winners fold in ascending offset order, in parallel
    /// across files. The folded record set is identical, and the accumulator
    /// is order-independent, so the result is unchanged.
    pub(crate) fn fold_winners<T>(
        &self,
        init: T,
        step: impl Fn(&mut T, BaseRecord<'_>) + Sync,
        combine: impl Fn(&mut T, T) + Sync,
    ) -> Result<T>
    where
        T: Send + Sync + Clone,
    {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Pass 1: exact per-av winner counts (also validates every av_index).
        let collect_start = std::time::Instant::now();
        let mut counts = vec![0u64; self.append_vecs.len()];
        for shard in &self.shards {
            let entries: &[IndexEntry] = match &shard.mmap {
                Some(m) => bytemuck::cast_slice(&m[..]),
                None => continue,
            };
            for entry in entries {
                let av = usize::try_from(entry.av_index).map_err(|_| {
                    StoreError::Corrupt(format!(
                        "base entry av_index {} out of range",
                        entry.av_index
                    ))
                })?;
                if av >= self.append_vecs.len() {
                    return Err(StoreError::Corrupt(format!(
                        "base entry av_index {} out of range",
                        entry.av_index
                    )));
                }
                counts[av] += 1;
            }
        }
        let winners: u64 = counts.iter().sum();

        // Pass 2: fill exact-capacity per-av offset lists.
        let mut winner_offsets: Vec<Vec<u64>> = counts
            .into_iter()
            .map(|c| Vec::with_capacity(c as usize))
            .collect();
        for shard in &self.shards {
            let entries: &[IndexEntry] = match &shard.mmap {
                Some(m) => bytemuck::cast_slice(&m[..]),
                None => continue,
            };
            for entry in entries {
                winner_offsets[entry.av_index as usize].push(entry.offset);
            }
        }
        tracing::info!(
            winners,
            append_vecs = self.append_vecs.len(),
            elapsed_ms = collect_start.elapsed().as_millis() as u64,
            "base fold: winner locations collected"
        );
        let sort_start = std::time::Instant::now();
        winner_offsets.par_iter_mut().for_each(|offsets| {
            offsets.sort_unstable();
        });

        // Fold each append-vec's winners in ascending offset order — pages
        // are touched once, hot, while the file's winners parse.
        let fold_start = std::time::Instant::now();
        let progress = AtomicUsize::new(0);
        let progress_stride = (self.append_vecs.len() / 10).max(1);
        let partials: Vec<Option<T>> = winner_offsets
            .par_iter()
            .enumerate()
            .map(|(av, offsets)| {
                if offsets.is_empty() {
                    return Ok(None);
                }
                let append_vec = &self.append_vecs[av];
                let mut acc = init.clone();
                for &offset in offsets {
                    let rec = appendvec::parse_at(&append_vec.mmap, offset as usize).map_err(
                        |reason| StoreError::Malformed {
                            context: "base appendvec",
                            reason: reason.into(),
                        },
                    )?;
                    step(
                        &mut acc,
                        BaseRecord {
                            pubkey: Pubkey::new_from_array(rec.pubkey),
                            lamports: rec.lamports,
                            rent_epoch: rec.rent_epoch,
                            owner: Pubkey::new_from_array(rec.owner),
                            executable: rec.executable,
                            data: rec.data,
                        },
                    );
                }
                let done = progress.fetch_add(1, Ordering::Relaxed) + 1;
                if done.is_multiple_of(progress_stride) || done == self.append_vecs.len() {
                    tracing::info!(
                        done,
                        total = self.append_vecs.len(),
                        elapsed_s = fold_start.elapsed().as_secs(),
                        "base fold: append-vecs verified"
                    );
                }
                Ok(Some(acc))
            })
            .collect::<Result<Vec<Option<T>>>>()?;
        tracing::info!(
            winners,
            elapsed_s = fold_start.elapsed().as_secs(),
            sort_ms = sort_start.elapsed().as_millis() as u64,
            "base fold: winners folded"
        );
        let mut acc = init;
        for partial in partials.into_iter().flatten() {
            combine(&mut acc, partial);
        }
        Ok(acc)
    }

    pub(crate) fn get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        let arr = pubkey.as_array();
        let Some(entry) = self.shards[arr[0] as usize].get(arr) else {
            return Ok(None);
        };
        let append_vec = self
            .append_vecs
            .get(entry.av_index as usize)
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "base entry av_index {} out of range",
                    entry.av_index
                ))
            })?;
        let rec =
            appendvec::parse_at(&append_vec.mmap, entry.offset as usize).map_err(|reason| {
                StoreError::Malformed {
                    context: "base appendvec",
                    reason: reason.into(),
                }
            })?;
        debug_assert_eq!(&rec.pubkey, arr, "base index points at the wrong record");
        Ok(Some(AccountView {
            pubkey: *pubkey,
            modification_slot: append_vec.modification_slot,
            lamports: rec.lamports,
            rent_epoch: rec.rent_epoch,
            owner: Pubkey::new_from_array(rec.owner),
            executable: rec.executable,
            data: rec.data.to_vec(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(pubkey: [u8; 32]) -> IndexEntry {
        IndexEntry {
            pubkey,
            av_index: 0,
            _pad: 0,
            offset: 0,
        }
    }

    #[test]
    fn append_vec_registry_filename_yields_modification_slot() {
        assert_eq!(append_vec_slot("123.456").unwrap(), 123);
        for invalid in ["123", "123.", ".456", "123.456.extra", "slot.456"] {
            assert!(append_vec_slot(invalid).is_err(), "accepted {invalid}");
        }
    }

    // Regression: a pubkey prefix (leading 8 bytes) shared by more than
    // JUMP_STRIDE consecutive accounts spans several jump-blocks. Every such
    // account must remain findable — the old narrow() started `lo` one block
    // past the target for entries before the boundary sample, so `get` returned
    // None for present, correctly-sorted entries (silent account loss -> replay
    // divergence when a tx first read one).
    #[test]
    fn narrow_covers_prefix_run_spanning_jump_blocks() {
        let mut entries: Vec<IndexEntry> = Vec::new();
        for i in 0..(JUMP_STRIDE + 500) {
            let mut pk = [0u8; 32];
            pk[..8].copy_from_slice(&(i as u64).to_be_bytes());
            entries.push(entry(pk));
        }
        // A big run sharing ONE 8-byte prefix (spans ~3 jump-blocks).
        let shared: [u8; 8] = [0xAA; 8];
        let run_len = JUMP_STRIDE * 3 + 7;
        for j in 0..run_len {
            let mut pk = [0u8; 32];
            pk[..8].copy_from_slice(&shared);
            pk[8..16].copy_from_slice(&(j as u64).to_be_bytes());
            entries.push(entry(pk));
        }
        for i in 0..(JUMP_STRIDE + 500) {
            let mut pk = [0u8; 32];
            pk[..8].copy_from_slice(&[0xFFu8; 8]);
            pk[8..16].copy_from_slice(&(i as u64).to_be_bytes());
            entries.push(entry(pk));
        }
        assert!(
            entries.windows(2).all(|w| w[0].pubkey <= w[1].pubkey),
            "test entries must be sorted"
        );

        let jump = Jump::build(&entries);
        let n = entries.len();
        for (idx, e) in entries.iter().enumerate() {
            let (lo, hi) = jump.narrow(&e.pubkey, n);
            assert!(
                lo <= idx && idx < hi,
                "entry {idx} excluded by narrow window [{lo},{hi})"
            );
            assert!(
                entries[lo..hi]
                    .binary_search_by(|c| c.pubkey.cmp(&e.pubkey))
                    .is_ok(),
                "entry {idx} not found by bisect in window [{lo},{hi})"
            );
        }
    }

    #[test]
    fn jump_sidecar_round_trips_and_detects_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let mut entries = Vec::new();
        for i in 0..(JUMP_STRIDE * 3 + 19) {
            let mut pk = [0u8; 32];
            pk[..8].copy_from_slice(&(i as u64).to_be_bytes());
            entries.push(entry(pk));
        }
        write_shard_index(dir.path(), 7, &entries).unwrap();

        let loaded = Jump::load(dir.path(), 7, &entries)
            .unwrap()
            .expect("sidecar written with index");
        assert_eq!(loaded.keys, Jump::build(&entries).keys);

        let path = shard_jump_path(dir.path(), 7);
        let mut envelope: JumpEnvelope = bincode::deserialize(&fs::read(&path).unwrap()).unwrap();
        envelope.payload[0] ^= 0x80;
        fs::write(path, bincode::serialize(&envelope).unwrap()).unwrap();
        assert!(matches!(
            Jump::load(dir.path(), 7, &entries),
            Err(StoreError::Corrupt(message)) if message.contains("checksum")
        ));
    }
}
