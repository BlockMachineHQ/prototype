//! mmap-based reader over the 4-file columnar shard layout produced by
//! [`crate::av::Store`] + [`crate::merge::finalize`]. All four file
//! types are mmapped read-only at [`SnapshotReader::open`]; `get` is a
//! binary search into the sorted `shard_X.keys` plus a constant-time
//! `meta` + `data` lookup. `scan_by_owner` is one binary search into
//! `shard_Y.owner_index` (Y = `owner[0]`) plus per-result `get` calls
//! across the account shards.
//!
//! No LRU, no HashMap, no agave `AppendVec` — the kernel pagecache is
//! the cache. 1024 FDs open transiently during `open` (closed after each
//! mmap is created — memmap2 holds the mapping independently of the
//! file handle), then zero FDs at steady state. Document an
//! `ulimit -n` bump if open() ever fails partway.

use std::fs::File;
use std::path::Path;

use anyhow::Context;
use memmap2::{Mmap, MmapOptions};
use solana_clock::Slot;
use solana_pubkey::Pubkey;

use crate::av::{self, DiskMetadata, OwnerIndexEntry, SHARD_COUNT};

pub struct SnapshotReader {
    /// `shard_X.keys` mmaps. `None` for empty shards (zero-length files
    /// can't be mmapped on Linux). Indexed by account shard = `pubkey[0]`.
    keys: Vec<Option<Mmap>>,
    /// `shard_X.meta` mmaps. Lockstep with `keys` — same length / index.
    metas: Vec<Option<Mmap>>,
    /// `shard_X.data` mmaps. Indexed the same; `DiskMetadata::blob_offset`
    /// + `blob_len` slice into here.
    data: Vec<Option<Mmap>>,
    /// `shard_Y.owner_index` mmaps. Indexed by **owner shard** = `owner[0]`
    /// — a different namespace from the account shard above (same 0..255
    /// range, different key). Sorted by `owner` so a binary search +
    /// linear walk yields all accounts for a given owner.
    owner_index: Vec<Option<Mmap>>,
    bank_slot: Slot,
    total_accounts: u64,
}

/// Zero-copy view. `data` borrows the underlying mmap; the view is valid
/// for the lifetime of `&self`.
pub struct AccountView<'a> {
    pub pubkey: Pubkey,
    pub lamports: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

impl SnapshotReader {
    pub fn open(base: &Path) -> anyhow::Result<Self> {
        let sidecar = av::bank_slot_path(base);
        let bank_bytes = std::fs::read(&sidecar)
            .with_context(|| format!("read {}", sidecar.display()))?;
        anyhow::ensure!(
            bank_bytes.len() == 8,
            "bank_slot sidecar size {} != 8",
            bank_bytes.len(),
        );
        let bank_slot = u64::from_le_bytes(bank_bytes.try_into().unwrap());

        let mut keys = Vec::with_capacity(SHARD_COUNT);
        let mut metas = Vec::with_capacity(SHARD_COUNT);
        let mut data = Vec::with_capacity(SHARD_COUNT);
        let mut owner_index = Vec::with_capacity(SHARD_COUNT);
        let mut total_accounts: u64 = 0;

        for i in 0..SHARD_COUNT {
            let k = mmap_optional(&av::keys_path(base, i))?;
            if let Some(km) = &k {
                total_accounts += (km.len() / 32) as u64;
            }
            keys.push(k);
            metas.push(mmap_optional(&av::meta_path(base, i))?);
            data.push(mmap_optional(&av::data_path(base, i))?);
            owner_index.push(mmap_optional(&av::owner_index_path(base, i))?);
        }

        Ok(Self {
            keys,
            metas,
            data,
            owner_index,
            bank_slot,
            total_accounts,
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot
    }

    pub fn len(&self) -> u64 {
        self.total_accounts
    }

    pub fn is_empty(&self) -> bool {
        self.total_accounts == 0
    }

    pub fn contains(&self, pubkey: &Pubkey) -> bool {
        self.get_meta(pubkey).is_some()
    }

    pub fn get(&self, pubkey: &Pubkey) -> Option<AccountView<'_>> {
        let (shard, meta) = self.get_meta(pubkey)?;
        let data = slice(&self.data[shard]);
        let start = meta.blob_offset as usize;
        let end = start + meta.blob_len as usize;
        Some(AccountView {
            pubkey: *pubkey,
            lamports: meta.lamports,
            owner: Pubkey::new_from_array(meta.owner),
            executable: meta.executable != 0,
            data: &data[start..end],
        })
    }

    /// Walk every account owned by `owner`, invoking `f`. Returns the
    /// count actually emitted. Callback returns `false` to stop early.
    pub fn scan_by_owner<F>(&self, owner: &Pubkey, mut f: F) -> u64
    where
        F: FnMut(AccountView<'_>) -> bool,
    {
        let target = owner.as_array();
        let shard = target[0] as usize;
        let idx_bytes = slice(&self.owner_index[shard]);
        if idx_bytes.is_empty() {
            return 0;
        }
        let entries: &[OwnerIndexEntry] = bytemuck::cast_slice(idx_bytes);
        let lo = entries.partition_point(|e| e.owner < *target);

        let mut emitted = 0u64;
        for entry in &entries[lo..] {
            if entry.owner != *target {
                break;
            }
            let acct = Pubkey::new_from_array(entry.account);
            if let Some(view) = self.get(&acct) {
                emitted += 1;
                if !f(view) {
                    break;
                }
            }
        }
        emitted
    }

    fn get_meta(&self, pubkey: &Pubkey) -> Option<(usize, DiskMetadata)> {
        let target = pubkey.as_array();
        let shard = target[0] as usize;
        let keys_bytes = slice(&self.keys[shard]);
        if keys_bytes.is_empty() {
            return None;
        }
        let keys: &[[u8; 32]] = bytemuck::cast_slice(keys_bytes);
        let idx = keys.binary_search(target).ok()?;

        let metas_bytes = slice(&self.metas[shard]);
        let metas: &[DiskMetadata] = bytemuck::cast_slice(metas_bytes);
        Some((shard, metas[idx]))
    }
}

fn mmap_optional(path: &Path) -> anyhow::Result<Option<Mmap>> {
    let f = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let len = f.metadata()?.len();
    if len == 0 {
        return Ok(None);
    }
    let mm = unsafe { MmapOptions::new().map(&f) }
        .with_context(|| format!("mmap {}", path.display()))?;
    Ok(Some(mm))
}

#[inline]
fn slice(opt: &Option<Mmap>) -> &[u8] {
    opt.as_deref().unwrap_or(&[])
}
