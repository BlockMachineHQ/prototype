//! Phase A: parse agave AppendVec bytes, scatter-write a 4-file columnar
//! shard layout keyed by `pubkey[0]`.
//!
//! Each append-vec arrives over a channel as `(slot, av_id, bytes)`. We
//! walk it account-by-account using the agave on-disk layout (48B StoredMeta
//! + 56B AccountMeta with u64 trailing padding + 32B legacy AccountHash =
//! 136B fixed overhead, then `data_len` payload bytes, then u64-aligned to
//! the next entry). For each account:
//!
//! * append the raw data bytes to `shard_X.data` (the final data file —
//!   parse-order is fine; the meta file stores explicit `blob_offset` so
//!   data never needs to be sorted).
//! * write a 120B `Row` (pubkey + DiskMetadata + sort_key) to
//!   `shard_X.row.tmp` for the sort+dedup pass in [`crate::merge`].
//!
//! The `keys` + `meta` finals and the `owner_index` shards are produced by
//! `merge::finalize` after this phase drains. `rent_epoch` is discarded
//! per the columnar spec (DiskMetadata is fixed at 64B); the server
//! responds with 0 on the wire.
//!
//! Single consumer is intentional: zstd decompression (~200–500 MB/s) is
//! the producer bottleneck, parse+write is cheap. No Mutex needed —
//! `&mut self` over the per-shard `BufWriter`s suffices.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::Instant;

use anyhow::Context;
use bytemuck::{Pod, Zeroable};
use crossbeam_channel::Receiver;
use solana_clock::Slot;

use crate::bytes;

/// Agave AppendVec on-disk overhead per account: 48 (StoredMeta) + 56
/// (AccountMeta padded to u64) + 32 (legacy AccountHash). Data follows.
const STORE_META_OVERHEAD: usize = 136;
/// `AccountMeta` starts immediately after `StoredMeta` (no padding — both
/// have u64 alignment, StoredMeta is exactly 48B which is u64-aligned).
const ACCOUNT_META_OFFSET: usize = 48;

pub const SHARD_COUNT: usize = 256;

#[repr(C, align(8))]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct DiskMetadata {
    pub lamports: u64,
    pub owner: [u8; 32],
    pub executable: u8,
    pub _pad1: [u8; 7],
    pub blob_offset: u64,
    pub blob_len: u32,
    pub _pad2: [u8; 4],
}
const _: () = assert!(std::mem::size_of::<DiskMetadata>() == 64);

#[repr(C, align(8))]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct OwnerIndexEntry {
    pub owner: [u8; 32],
    pub account: [u8; 32],
}
const _: () = assert!(std::mem::size_of::<OwnerIndexEntry>() == 64);

/// Transient row written to `shard_X.row.tmp`. The sort key tuple
/// `(slot, av_id, av_offset)` lets the merge pass dedup last-write-wins
/// across multiple append-vecs that stored the same pubkey.
#[repr(C, align(8))]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct Row {
    pub pubkey: [u8; 32],
    pub meta: DiskMetadata,
    pub sort_slot: u64,
    pub sort_av_id: u64,
    pub sort_av_offset: u64,
}
const _: () = assert!(std::mem::size_of::<Row>() == 120);

pub fn data_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.data", shard))
}
pub fn row_tmp_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.row.tmp", shard))
}
pub fn keys_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.keys", shard))
}
pub fn meta_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.meta", shard))
}
pub fn owner_tmp_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.owner.tmp", shard))
}
pub fn owner_index_path(base: &Path, shard: usize) -> std::path::PathBuf {
    base.join(format!("shard_{:03}.owner_index", shard))
}
pub fn bank_slot_path(base: &Path) -> std::path::PathBuf {
    base.join("bank_slot")
}

/// Phase A writer. Owns `2 * SHARD_COUNT` BufWriter file handles and a
/// per-shard data-offset cursor.
pub(super) struct Store {
    data: Vec<BufWriter<File>>,
    rows: Vec<BufWriter<File>>,
    data_offset: Vec<u64>,
}

impl Store {
    pub(super) fn init(base: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(base)?;

        let open = |path: std::path::PathBuf| -> anyhow::Result<BufWriter<File>> {
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            // 8 MiB buffer per file: 8 MiB * 512 handles = ~4 GiB of
            // staging RAM, which keeps disk writes long+sequential
            // instead of scattering 256 KiB-grain bursts across all 256
            // shards. On NVMe this is the difference between ~800 MB/s
            // random-write throughput and 3+ GB/s sequential.
            Ok(BufWriter::with_capacity(8 * 1024 * 1024, f))
        };

        let data = (0..SHARD_COUNT)
            .map(|i| open(data_path(base, i)))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let rows = (0..SHARD_COUNT)
            .map(|i| open(row_tmp_path(base, i)))
            .collect::<anyhow::Result<Vec<_>>>()?;

        Ok(Self {
            data,
            rows,
            data_offset: vec![0; SHARD_COUNT],
        })
    }

    /// Drain `rx`, parse each append-vec, scatter rows + data across
    /// shards. Returns the total account count actually written
    /// (pre-dedup; the merge pass collapses duplicates).
    pub(super) fn run(mut self, rx: Receiver<(Slot, u64, Vec<u8>)>) -> anyhow::Result<u64> {
        let start = Instant::now();
        let mut total: u64 = 0;
        let mut av_count: u64 = 0;
        while let Ok((slot, av_id, bytes)) = rx.recv() {
            total += self.consume_av(slot, av_id, &bytes)?;
            av_count += 1;
            if av_count.is_multiple_of(500) {
                let secs = start.elapsed().as_secs().max(1);
                tracing::info!(
                    av_count,
                    total,
                    accts_per_s = total / secs,
                    accts_per_av = total / av_count,
                    "phase A: scattering accounts",
                );
            }
        }

        for (i, w) in self.data.iter_mut().enumerate() {
            w.flush().with_context(|| format!("flush shard_{:03}.data", i))?;
        }
        for (i, w) in self.rows.iter_mut().enumerate() {
            w.flush()
                .with_context(|| format!("flush shard_{:03}.row.tmp", i))?;
        }

        let secs = start.elapsed().as_secs().max(1);
        tracing::info!(
            av_count,
            total,
            accts_per_s = total / secs,
            elapsed_s = secs,
            "phase A done",
        );
        Ok(total)
    }

    fn consume_av(&mut self, slot: Slot, av_id: u64, buf: &[u8]) -> anyhow::Result<u64> {
        let mut off = 0usize;
        let mut count = 0u64;

        loop {
            // Need at least the fixed-overhead header.
            if off + STORE_META_OVERHEAD > buf.len() {
                break;
            }

            // StoredMeta: skip write_version (u64), read data_len (u64),
            // read pubkey ([u8; 32]). Layout: 0..8 write_version,
            // 8..16 data_len, 16..48 pubkey.
            let data_len = bytes::read_u64_le(buf, off + 8)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short data_len"))?;
            let pubkey = bytes::read_pubkey(buf, off + 16)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short pubkey"))?;

            // AccountMeta: lamports (u64), rent_epoch (u64, skipped),
            // owner ([u8; 32]), executable (u8). Layout relative to
            // ACCOUNT_META_OFFSET: 0..8 lamports, 8..16 rent_epoch,
            // 16..48 owner, 48..49 executable. Trailing 7B padding to
            // u64 alignment lives at 49..56.
            let am = off + ACCOUNT_META_OFFSET;
            let lamports = bytes::read_u64_le(buf, am)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short lamports"))?;
            let owner = bytes::read_pubkey(buf, am + 16)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short owner"))?;
            let executable = *buf
                .get(am + 48)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short exec"))?;

            // End-of-data marker: AppendVec is preallocated; the unused
            // tail reads back as zero-lamport / default-pubkey records.
            // Stop without consuming.
            if lamports == 0 && pubkey == [0u8; 32] {
                break;
            }

            // Bounds check the payload + alignment to the next entry.
            let data_len_usize = data_len as usize;
            let unaligned = STORE_META_OVERHEAD
                .checked_add(data_len_usize)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: data_len overflow"))?;
            if off + unaligned > buf.len() {
                break;
            }
            let stored_size = bytes::u64_align(unaligned);

            let data_start = off + STORE_META_OVERHEAD;
            let data_end = data_start + data_len_usize;
            let data = &buf[data_start..data_end];

            // Scatter by pubkey[0].
            let shard = pubkey[0] as usize;

            let blob_offset = self.data_offset[shard];
            self.data[shard]
                .write_all(data)
                .with_context(|| format!("write data shard {shard}"))?;
            self.data_offset[shard] = blob_offset + data_len;

            let row = Row {
                pubkey,
                meta: DiskMetadata {
                    lamports,
                    owner,
                    executable,
                    _pad1: [0; 7],
                    blob_offset,
                    blob_len: data_len as u32,
                    _pad2: [0; 4],
                },
                sort_slot: slot,
                sort_av_id: av_id,
                sort_av_offset: off as u64,
            };
            self.rows[shard]
                .write_all(bytemuck::bytes_of(&row))
                .with_context(|| format!("write row shard {shard}"))?;

            count += 1;
            off += stored_size;
        }

        Ok(count)
    }
}
