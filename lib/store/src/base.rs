//! Immutable base tier: the snapshot's landed append-vec files plus a
//! per-shard sorted `(pubkey -> av_index, offset)` index. Built once by the
//! bootstrap pipeline, then memory-mapped read-only — lock-free reads, no
//! rebalancing.
//!
//! On-disk under `<db>/base/`:
//!   - `av_registry`: bincode `Vec<String>` of landed AV filenames; the
//!     `av_index` field of an index entry indexes it.
//!   - `shard_<NNN>.idx`: packed, pubkey-ascending array of [`IndexEntry`].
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
use solana_pubkey::Pubkey;

use crate::appendvec;
use crate::error::{Result, StoreError};
use crate::store::AccountView;

pub(crate) const SHARD_COUNT: usize = 256;

/// One jump-table sample per this many index entries. ~1 KiB of samples per
/// 1 M-entry shard (8 B each), so the binary search starts inside a window of
/// `JUMP_STRIDE` entries — a couple of cache lines on a warm mmap.
const JUMP_STRIDE: usize = 1024;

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

    /// Narrow to `[lo, hi)` entry indices that can contain `pubkey`.
    fn narrow(&self, pubkey: &[u8; 32], n: usize) -> (usize, usize) {
        if self.keys.is_empty() {
            return (0, 0);
        }
        let target: [u8; 8] = pubkey[..8].try_into().expect("32 >= 8");
        // First sample strictly greater than the target prefix.
        let k = self.keys.partition_point(|key| *key <= target);
        if k == 0 {
            // target prefix < smallest sample -> target precedes entry 0.
            return (0, 0);
        }
        let lo = (k - 1) * self.stride;
        let hi = if k >= self.keys.len() {
            n
        } else {
            (k * self.stride).min(n)
        };
        (lo, hi.max(lo))
    }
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

pub(crate) struct Base {
    av_mmaps: Vec<Mmap>,
    shards: Vec<ShardIndex>,
    count: u64,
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
        let av_mmaps: Vec<Mmap> = filenames
            .par_iter()
            .map(|name| {
                let path = accounts.join(name);
                let file = File::open(&path).map_err(|e| {
                    StoreError::Corrupt(format!("open landed append-vec {}: {e}", path.display()))
                })?;
                // SAFETY: base append-vecs are immutable for the store's lifetime.
                Ok(unsafe { MmapOptions::new().map(&file)? })
            })
            .collect::<Result<Vec<Mmap>>>()?;
        tracing::info!(
            append_vecs = av_mmaps.len(),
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
                Jump::build(entries)
            };
            shards.push(ShardIndex { mmap, jump });
        }

        Ok(Some(Base {
            av_mmaps,
            shards,
            count,
        }))
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn contains(&self, pubkey: &Pubkey) -> bool {
        let arr = pubkey.as_array();
        self.shards[arr[0] as usize].get(arr).is_some()
    }

    pub(crate) fn get(&self, pubkey: &Pubkey) -> Result<Option<AccountView>> {
        let arr = pubkey.as_array();
        let Some(entry) = self.shards[arr[0] as usize].get(arr) else {
            return Ok(None);
        };
        let mmap = self.av_mmaps.get(entry.av_index as usize).ok_or_else(|| {
            StoreError::Corrupt(format!("base entry av_index {} out of range", entry.av_index))
        })?;
        let rec = appendvec::parse_at(mmap, entry.offset as usize).map_err(|reason| {
            StoreError::Malformed {
                context: "base appendvec",
                reason: reason.into(),
            }
        })?;
        debug_assert_eq!(&rec.pubkey, arr, "base index points at the wrong record");
        Ok(Some(AccountView {
            pubkey: *pubkey,
            lamports: rec.lamports,
            rent_epoch: rec.rent_epoch,
            owner: Pubkey::new_from_array(rec.owner),
            executable: rec.executable,
            data: rec.data.to_vec(),
        }))
    }
}
