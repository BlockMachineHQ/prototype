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
use crate::store::AccountView;

#[cfg(target_os = "linux")]
#[path = "base_prefetch.rs"]
mod prefetched;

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

/// Native snapshot inventory identity and logical (not allocated) file length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BaseFile {
    pub slot: u64,
    pub id: u64,
    pub len: usize,
}

pub(crate) struct Base {
    append_vecs: Vec<BaseAppendVec>,
    shards: Vec<ShardIndex>,
    count: u64,
    #[cfg(target_os = "linux")]
    index_io: Option<crate::index_io::IndexIo>,
    #[cfg(target_os = "linux")]
    account_prefetch: Option<prefetched::AccountPrefetch>,
}

struct BaseAppendVec {
    mmap: Mmap,
    modification_slot: u64,
    file_id: u64,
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
    pub(crate) fn load(db: &Path, keep_registry: bool) -> Result<Option<Base>> {
        Self::load_inner(db, keep_registry, false)
    }

    pub(crate) fn load_pristine(db: &Path, keep_registry: bool) -> Result<Option<Base>> {
        Self::load_inner(db, keep_registry, true)
    }

    fn load_inner(db: &Path, keep_registry: bool, pristine: bool) -> Result<Option<Base>> {
        #[cfg(not(target_os = "linux"))]
        let _ = keep_registry;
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
                    // append_vec_slot has validated both numeric components.
                    file_id: name.split_once('.').unwrap().1.parse().unwrap(),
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
                if pristine {
                    // Attachment never repairs acquisition output. Every sample
                    // is checked against the index by visit_verified_winners.
                    Jump::load(&base, s as u8, entries)?.ok_or_else(|| {
                        StoreError::Corrupt(format!("missing pristine shard {s} jump sidecar"))
                    })?
                } else {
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
                }
            };
            shards.push(ShardIndex { mmap, jump });
        }

        Ok(Some(Base {
            append_vecs,
            shards,
            count,
            #[cfg(target_os = "linux")]
            index_io: None,
            #[cfg(target_os = "linux")]
            account_prefetch: keep_registry
                .then(|| prefetched::AccountPrefetch::new(filenames, accounts_dir(db))),
        }))
    }

    pub(crate) fn configure_account_io(&mut self, budget: usize) -> Result<()> {
        if budget == 0 {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            if self.index_io.is_none() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "BM_BASE_PREFETCH_BYTES requires BM_INDEX_PREFETCH_BYTES",
                )
                .into());
            }
            self.account_prefetch
                .as_mut()
                .ok_or_else(|| StoreError::Corrupt("base registry was not retained".into()))?
                .enable(budget)?;
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "base prefetch requires Linux",
            )
            .into())
        }
    }

    pub(crate) fn account_prefetch_enabled(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.account_prefetch
                .as_ref()
                .is_some_and(|state| state.enabled)
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn index_read_count(&self) -> u64 {
        self.index_io.as_ref().unwrap().read_count()
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn prefetch_accounts<'a>(
        &self,
        _keys: impl IntoIterator<Item = &'a Pubkey>,
        _consume: impl FnMut(AccountView),
    ) -> Result<()> {
        Ok(())
    }

    pub(crate) fn configure_index_io(&mut self, db: &Path, budget: usize) -> Result<()> {
        if budget == 0 {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            self.index_io = Some(crate::index_io::IndexIo::new(&base_dir(db), budget)?);
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = db;
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "BM_INDEX_PREFETCH_BYTES requires Linux io_uring/O_DIRECT",
            )
            .into())
        }
    }

    pub(crate) fn index_prefetch_enabled(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.index_io.is_some()
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    fn lookup(&self, key: &[u8; 32]) -> Option<IndexEntry> {
        #[cfg(target_os = "linux")]
        if let Some(io) = &self.index_io
            && let Some(value) = io.cache.get(key)
        {
            return value;
        }
        let value = self.shards[key[0] as usize].get(key);
        #[cfg(target_os = "linux")]
        if let Some(io) = &self.index_io {
            io.cache.insert(*key, value);
        }
        value
    }

    /// Prefetch immutable index results only. No account values or modification
    /// slots are selected here. Oversized prefix runs retain the ordinary lookup
    /// path rather than allocating an unbounded index window.
    pub(crate) fn prefetch_indices<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
    ) -> Result<()> {
        self.prefetch_indices_budget(keys, &mut (64 * 1024 * 1024))
    }

    /// Every root membership check is required. Stream the complete set through
    /// bounded buffers rather than exhausting the optional lookahead allowance.
    pub(crate) fn prefetch_required_indices<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
    ) -> Result<()> {
        let mut remaining = usize::MAX;
        self.prefetch_indices_budget(keys, &mut remaining)
    }

    fn prefetch_indices_budget<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a Pubkey>,
        remaining: &mut usize,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        if let Some(io) = &self.index_io {
            use crate::index_io::{Plan, WIDTH};
            io.check_health()?;
            let mut plans: Vec<Plan> = Vec::with_capacity(WIDTH);
            // Preparation is optional work. Bound bytes per call as well as
            // in-flight memory; later keys retain the ordinary demand path.
            for key in keys {
                let key = key.as_array();
                if io.cache.get(key).is_some() || plans.iter().any(|plan| plan.key == *key) {
                    continue;
                }
                let shard = &self.shards[key[0] as usize];
                let (lo, hi) = shard.jump.narrow(key, shard.entries().len());
                if lo == hi {
                    io.cache.insert(*key, None);
                    continue;
                }
                if let Some(plan) = Plan::new(*key, lo, hi) {
                    if plan.read_len() > *remaining {
                        break;
                    }
                    *remaining -= plan.read_len();
                    plans.push(plan);
                    if plans.len() == WIDTH {
                        io.read_batch(&plans)?;
                        plans.clear();
                    }
                }
            }
            io.read_batch(&plans)?;
            return Ok(());
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (keys, remaining);
        Ok(())
    }

    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn contains(&self, pubkey: &Pubkey) -> bool {
        let arr = pubkey.as_array();
        self.lookup(arr).is_some()
    }

    /// Return the immutable base index location without touching appendvec data.
    pub(crate) fn locate(&self, pubkey: &Pubkey) -> Option<(u32, u64)> {
        let arr = pubkey.as_array();
        self.lookup(arr).map(|entry| (entry.av_index, entry.offset))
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
        let Some(entry) = self.lookup(arr) else {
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
        if &rec.pubkey != arr {
            return Err(StoreError::Corrupt(
                "base index points at the wrong record".into(),
            ));
        }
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

    pub(crate) fn visit_file_identities(
        &self,
        mut visit: impl FnMut(usize, u64, u64) -> Result<()>,
    ) -> Result<()> {
        for (index, av) in self.append_vecs.iter().enumerate() {
            visit(index, av.modification_slot, av.file_id)?;
        }
        Ok(())
    }

    /// Validate acquisition provenance without a per-account scratch index.
    /// Inventory is sorted by slot, with one storage per slot (the acquisition
    /// pipeline's supported-input restriction). The caller separately verifies
    /// the live winner hash/capitalization against the native snapshot.
    /// O(files) admission checks shared with [`Self::verify_inventory`]: the
    /// landed registry is exactly the native inventory (count, order, slot
    /// uniqueness, file identity and length bound). No per-record access.
    pub(crate) fn verify_inventory_files(&self, inventory: &[BaseFile]) -> Result<()> {
        let corrupt = |message: &str| StoreError::Corrupt(message.into());
        if inventory.len() != self.append_vecs.len()
            || inventory
                .windows(2)
                .any(|pair| pair[0].slot >= pair[1].slot)
        {
            return Err(corrupt(
                "snapshot inventory count/order/slot uniqueness mismatch",
            ));
        }
        // Registry order need not be slot order. Reject repeated registry slots
        // by checking each inventory identity has exactly one mapped source.
        // The registry itself is small relative to accounts; no winner-sized map.
        let mut seen = std::collections::BTreeSet::new();
        for av in &self.append_vecs {
            let index = inventory
                .binary_search_by_key(&av.modification_slot, |file| file.slot)
                .map_err(|_| corrupt("snapshot registry slot absent from native inventory"))?;
            let file = inventory[index];
            if !seen.insert(index) || file.id != av.file_id || file.len > av.mmap.len() {
                return Err(corrupt(
                    "snapshot registry identity or file length mismatch",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn verify_inventory(&self, inventory: &[BaseFile], max_data: usize) -> Result<()> {
        let corrupt = |message: &str| StoreError::Corrupt(message.into());
        self.verify_inventory_files(inventory)?;
        let mut matched = 0u64;
        for (av_index, av) in self.append_vecs.iter().enumerate() {
            let index = inventory
                .binary_search_by_key(&av.modification_slot, |file| file.slot)
                .map_err(|_| corrupt("snapshot registry slot absent from native inventory"))?;
            let file = inventory[index];
            let bytes = &av.mmap[..file.len];
            let mut offset = 0usize;
            while offset < bytes.len() {
                let record = appendvec::parse_at(bytes, offset).map_err(&corrupt)?;
                if record.data.len() > max_data || bytes[offset + 96] > 1 {
                    return Err(corrupt("invalid snapshot account length/executable"));
                }
                if record.lamports == 0
                    && (!record.data.is_empty()
                        || record.executable
                        || record.rent_epoch != 0
                        || record.owner != [0; 32])
                {
                    return Err(corrupt("noncanonical snapshot tombstone"));
                }
                if record.lamports == 0 && record.pubkey == [0; 32] {
                    return Err(corrupt("snapshot inventory includes unused file tail"));
                }
                if let Some(winner) = self.lookup(&record.pubkey) {
                    let source = (file.slot, file.id, offset as u64);
                    let winner_file = self
                        .append_vecs
                        .get(winner.av_index as usize)
                        .ok_or_else(|| corrupt("snapshot winner file out of range"))?;
                    let selected = (
                        winner_file.modification_slot,
                        winner_file.file_id,
                        winner.offset,
                    );
                    if selected < source {
                        return Err(corrupt("snapshot index selected a stale account version"));
                    }
                    if winner.av_index as usize == av_index && winner.offset == offset as u64 {
                        if record.lamports == 0 {
                            return Err(corrupt("snapshot index selected a tombstone"));
                        }
                        matched += 1;
                    }
                }
                offset = offset
                    .checked_add(appendvec::STORE_META_OVERHEAD)
                    .and_then(|end| end.checked_add(record.data.len()))
                    .and_then(|end| end.checked_add(7))
                    .map(|end| end & !7)
                    .ok_or_else(|| corrupt("snapshot record offset overflow"))?;
            }
            let aligned_len = file
                .len
                .checked_add(7)
                .map(|len| len & !7)
                .ok_or_else(|| corrupt("snapshot file length overflow"))?;
            if offset != aligned_len {
                return Err(corrupt(
                    "snapshot record boundary differs from inventory length",
                ));
            }
        }
        if matched != self.count {
            return Err(corrupt(
                "snapshot index contains a non-record or out-of-inventory locator",
            ));
        }
        Ok(())
    }

    /// O(1) traversal scratch, independent of winner/file counts. Checks the
    /// complete lookup structure before exposing each borrowed winner. This is
    /// deliberately index-order, not the allocating locality-optimized fold.
    pub(crate) fn visit_verified_winners(
        &self,
        mut visit: impl FnMut(BaseRecord<'_>, u64) -> Result<()>,
    ) -> Result<()> {
        for (shard_id, shard) in self.shards.iter().enumerate() {
            let entries = shard.entries();
            if shard.jump.stride != JUMP_STRIDE
                || shard.jump.keys.len() != entries.len().div_ceil(JUMP_STRIDE)
            {
                return Err(StoreError::Corrupt("base jump shape mismatch".into()));
            }
            let mut previous = None;
            for (position, entry) in entries.iter().enumerate() {
                if entry.pubkey[0] as usize != shard_id
                    || previous.is_some_and(|key| key >= entry.pubkey)
                {
                    return Err(StoreError::Corrupt(
                        "base index shard/order/uniqueness mismatch".into(),
                    ));
                }
                previous = Some(entry.pubkey);
                if position.is_multiple_of(JUMP_STRIDE)
                    && shard.jump.keys[position / JUMP_STRIDE] != entry.pubkey[..8]
                {
                    return Err(StoreError::Corrupt("base jump sample mismatch".into()));
                }
                let av = self
                    .append_vecs
                    .get(entry.av_index as usize)
                    .ok_or_else(|| StoreError::Corrupt("base index file out of range".into()))?;
                let offset = usize::try_from(entry.offset)
                    .map_err(|_| StoreError::Corrupt("base index offset overflow".into()))?;
                let record = appendvec::parse_at(&av.mmap, offset).map_err(|reason| {
                    StoreError::Malformed {
                        context: "base appendvec",
                        reason: reason.into(),
                    }
                })?;
                if record.pubkey != entry.pubkey {
                    return Err(StoreError::Corrupt(
                        "base index points at the wrong record".into(),
                    ));
                }
                visit(
                    BaseRecord {
                        pubkey: Pubkey::new_from_array(record.pubkey),
                        lamports: record.lamports,
                        rent_epoch: record.rent_epoch,
                        owner: Pubkey::new_from_array(record.owner),
                        executable: record.executable,
                        data: record.data,
                    },
                    av.modification_slot,
                )?;
            }
        }
        Ok(())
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
    #[cfg(target_os = "linux")]
    #[test]
    fn required_index_preparation_is_not_limited_by_lookahead_budget() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(base_dir(dir.path())).unwrap();
        write_registry(&base_dir(dir.path()), &[]).unwrap();
        let key = [1; 32];
        write_shard_index(
            &base_dir(dir.path()),
            1,
            &[IndexEntry {
                pubkey: key,
                av_index: 0,
                _pad: 0,
                offset: 123,
            }],
        )
        .unwrap();
        let mut base = Base::load(dir.path(), false).unwrap().unwrap();
        base.configure_index_io(dir.path(), 8 << 20).unwrap();
        let key = Pubkey::new_from_array(key);
        base.prefetch_indices_budget([&key], &mut 0).unwrap();
        assert!(
            base.index_io
                .as_ref()
                .unwrap()
                .cache
                .get(key.as_array())
                .is_none()
        );
        base.prefetch_required_indices([&key]).unwrap();
        assert_eq!(
            base.index_io
                .as_ref()
                .unwrap()
                .cache
                .get(key.as_array())
                .unwrap()
                .unwrap()
                .offset,
            123
        );
    }
}
