//! SST-builder ingest path. Wraps `rocksdb::SstFileWriter` so callers
//! (Phase B/C/D of `bm-snapshot::merge`) can emit per-shard sorted SSTs
//! that `AccountsStore::bulk_load` ingests atomically at the LSM bottom.
//!
//! Throughput: ingest is the only RocksDB write path fast enough to
//! match Phase A's 670 MB/s scatter on the Hetzner box. Naive `Put` is
//! 5–10× slower. Each shard owns 1/256 of the keyspace (sharded by
//! `pubkey[0]`), so the resulting per-shard SSTs are non-overlapping by
//! construction and ingest at the bottom level in O(file-rename) wall.
//!
//! Caller contract: keys MUST be in strictly-ascending order per shard.
//! `SstFileWriter::put` errors out otherwise. The merge passes already
//! sort before emitting; this module enforces nothing extra.

use std::path::{Path, PathBuf};

use rocksdb::SstFileWriter;

use crate::encode;
use crate::error::Result;

/// One handful per CF, returned by the build phase and consumed by
/// `AccountsStore::bulk_load`. `total_accounts` is summed from the
/// account-shard counts so meta `len` can be written authoritatively.
pub struct SstHandles {
    pub accounts: Vec<PathBuf>,
    pub owner: Vec<PathBuf>,
    pub total_accounts: u64,
}

/// Per-record input to `build_account_shard_sst`. Borrows `data` from
/// the caller's buffer — no allocation, no copy until the SST writer
/// commits to disk.
pub struct AccountEmit<'a> {
    pub pubkey: [u8; 32],
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: [u8; 32],
    pub executable: bool,
    pub data: &'a [u8],
}

/// Per-record input to `build_owner_shard_sst`. The 64-byte key is
/// `owner ‖ pubkey`; we accept the parts separately to avoid an extra
/// concat at the call site.
pub struct OwnerEmit {
    pub owner: [u8; 32],
    pub pubkey: [u8; 32],
}

/// Emit one accounts SST for `shard` at `scratch_dir/accounts_<shard>.sst`.
/// Returns (path, record_count). `sorted` must be ascending by pubkey.
pub fn build_account_shard_sst<I>(
    scratch_dir: &Path,
    shard: u8,
    sorted: I,
) -> Result<(PathBuf, u64)>
where
    I: IntoIterator,
    I::Item: AccountSource,
{
    let path = scratch_dir.join(format!("accounts_{:03}.sst", shard));
    let opts = crate::store::cf_opts_accounts();
    let mut writer = SstFileWriter::create(&opts);
    writer.open(&path)?;

    let mut buf: Vec<u8> = Vec::with_capacity(256);
    let mut count: u64 = 0;
    for src in sorted {
        let emit = src.as_emit();
        encode::write_record(
            &mut buf,
            emit.lamports,
            emit.rent_epoch,
            &emit.owner,
            emit.executable,
            emit.data,
        );
        writer.put(emit.pubkey, &buf)?;
        count += 1;
    }
    writer.finish()?;
    Ok((path, count))
}

/// Emit one owner-index SST for `shard` at `scratch_dir/owner_<shard>.sst`.
/// `sorted` must be ascending by the concatenated `(owner, pubkey)` key.
pub fn build_owner_shard_sst<I>(scratch_dir: &Path, shard: u8, sorted: I) -> Result<PathBuf>
where
    I: IntoIterator<Item = OwnerEmit>,
{
    let path = scratch_dir.join(format!("owner_{:03}.sst", shard));
    let opts = crate::store::cf_opts_owner();
    let mut writer = SstFileWriter::create(&opts);
    writer.open(&path)?;

    let mut key = [0u8; 64];
    for emit in sorted {
        key[..32].copy_from_slice(&emit.owner);
        key[32..].copy_from_slice(&emit.pubkey);
        writer.put(key, [])?;
    }
    writer.finish()?;
    Ok(path)
}

/// Adapter so callers can either pass `AccountEmit<'a>` (lifetime'd) or
/// a borrow of one without the lifetimes leaking into the trait bound.
pub trait AccountSource {
    fn as_emit(&self) -> AccountEmit<'_>;
}

impl<'a> AccountSource for AccountEmit<'a> {
    fn as_emit(&self) -> AccountEmit<'_> {
        AccountEmit {
            pubkey: self.pubkey,
            lamports: self.lamports,
            rent_epoch: self.rent_epoch,
            owner: self.owner,
            executable: self.executable,
            data: self.data,
        }
    }
}

impl<'a> AccountSource for &AccountEmit<'a> {
    fn as_emit(&self) -> AccountEmit<'_> {
        AccountEmit {
            pubkey: self.pubkey,
            lamports: self.lamports,
            rent_epoch: self.rent_epoch,
            owner: self.owner,
            executable: self.executable,
            data: self.data,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn build_account_shard_emits_sst() {
        let dir = tempdir().unwrap();
        let mut emits: Vec<AccountEmit<'static>> = Vec::new();
        // 100 in-order pubkeys for a stub shard.
        for i in 0..100u32 {
            let mut pk = [0u8; 32];
            pk[..4].copy_from_slice(&i.to_be_bytes()); // BE so sort is by i
            emits.push(AccountEmit {
                pubkey: pk,
                lamports: i as u64,
                rent_epoch: i as u64 + 100,
                owner: [9; 32],
                executable: false,
                data: &[],
            });
        }
        let (path, count) = build_account_shard_sst(dir.path(), 0, emits).unwrap();
        assert!(path.exists());
        assert_eq!(count, 100);
    }

    #[test]
    fn build_owner_shard_emits_sst() {
        let dir = tempdir().unwrap();
        let mut emits: Vec<OwnerEmit> = Vec::new();
        for i in 0..50u32 {
            let mut owner = [0u8; 32];
            owner[..4].copy_from_slice(&i.to_be_bytes());
            emits.push(OwnerEmit {
                owner,
                pubkey: [0; 32],
            });
        }
        let path = build_owner_shard_sst(dir.path(), 0, emits).unwrap();
        assert!(path.exists());
    }
}
