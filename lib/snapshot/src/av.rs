//! Phase A: land each snapshot append-vec verbatim into `<db>/accounts/`, then
//! scatter one compact locator row per account across 256 shards keyed by
//! `pubkey[0]`. No account data is copied — the landed file IS the base
//! storage; a row only carries `(av_index, offset)` to find the record plus the
//! `(slot, av_id, offset)` sort key the merge pass dedups on.
//!
//! Each append-vec arrives over a channel as `(slot, av_id, bytes)`. We write
//! `bytes` to `accounts/<slot>.<av_id>` (assigning it a monotonic `av_index`
//! and recording the filename in the registry), then walk it account-by-account
//! using the agave on-disk layout (48B StoredMeta + 56B AccountMeta padded +
//! 32B legacy AccountHash = 136B overhead, then `data_len` payload, u64-aligned
//! to the next record). For each account we scatter a 72B [`Row`].
//!
//! Single consumer is intentional: zstd decompression (~200–500 MB/s) is the
//! producer bottleneck; landing (a sequential write) + row scatter is cheap.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::Context;
use bytemuck::{Pod, Zeroable};
use crossbeam_channel::Receiver;
use solana_clock::Slot;

use crate::bytes;

/// Agave AppendVec on-disk overhead per account: 48 (StoredMeta) + 56
/// (AccountMeta, u64-padded) + 32 (legacy AccountHash). Data follows.
const STORE_META_OVERHEAD: usize = 136;
/// `AccountMeta` starts immediately after the 48B `StoredMeta`.
const ACCOUNT_META_OFFSET: usize = 48;

pub const SHARD_COUNT: usize = 256;

/// Transient locator row written to `shard_X.row.tmp`. The sort key tuple
/// `(slot, av_id, offset)` lets the merge pass dedup last-write-wins across
/// append-vecs that stored the same pubkey; `lamports` lets it drop
/// zero-lamport accounts; `(av_index, offset)` locates the record in its
/// landed file for the base index.
#[repr(C, align(8))]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct Row {
    pub pubkey: [u8; 32],
    pub av_index: u32,
    pub _pad: u32,
    pub offset: u64,
    pub sort_slot: u64,
    pub sort_av_id: u64,
    pub lamports: u64,
}
const _: () = assert!(std::mem::size_of::<Row>() == 72);

pub fn row_tmp_path(rows_dir: &Path, shard: usize) -> PathBuf {
    rows_dir.join(format!("shard_{:03}.row.tmp", shard))
}

/// Phase A writer. Owns `SHARD_COUNT` row BufWriters, lands append-vecs into
/// `accounts_dir`, and accumulates the `av_index -> filename` registry.
pub(super) struct Store {
    rows: Vec<BufWriter<File>>,
    accounts_dir: PathBuf,
    registry: Vec<String>,
}

impl Store {
    pub(super) fn init(rows_dir: &Path, accounts_dir: &Path) -> anyhow::Result<Self> {
        fs::create_dir_all(rows_dir)?;
        fs::create_dir_all(accounts_dir)?;

        let open = |path: PathBuf| -> anyhow::Result<BufWriter<File>> {
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            // 8 MiB buffer per shard keeps row writes long+sequential.
            Ok(BufWriter::with_capacity(8 * 1024 * 1024, f))
        };

        let rows = (0..SHARD_COUNT)
            .map(|i| open(row_tmp_path(rows_dir, i)))
            .collect::<anyhow::Result<Vec<_>>>()?;

        Ok(Self {
            rows,
            accounts_dir: accounts_dir.to_path_buf(),
            registry: Vec::new(),
        })
    }

    /// Drain `rx`, land + parse each append-vec, scatter rows. Returns the total
    /// account count (pre-dedup) and the `av_index -> filename` registry.
    pub(super) fn run(
        mut self,
        rx: Receiver<(Slot, u64, Vec<u8>)>,
    ) -> anyhow::Result<(u64, Vec<String>)> {
        let start = Instant::now();
        let mut total: u64 = 0;
        let mut total_at_last_log: u64 = 0;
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
                    "phase A: landing + scattering accounts",
                );
                ::metrics::counter!(crate::metrics::EXTRACT_ACCOUNTS)
                    .increment(total - total_at_last_log);
                total_at_last_log = total;
            }
        }
        ::metrics::counter!(crate::metrics::EXTRACT_ACCOUNTS).increment(total - total_at_last_log);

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
        Ok((total, self.registry))
    }

    fn consume_av(&mut self, slot: Slot, av_id: u64, buf: &[u8]) -> anyhow::Result<u64> {
        // Land the append-vec verbatim; its `av_index` indexes the registry.
        let filename = format!("{slot}.{av_id}");
        fs::write(self.accounts_dir.join(&filename), buf)
            .with_context(|| format!("land append-vec {filename}"))?;
        let av_index: u32 = self
            .registry
            .len()
            .try_into()
            .context("too many append-vecs for a u32 av_index")?;
        self.registry.push(filename);

        let mut off = 0usize;
        let mut count = 0u64;

        loop {
            if off + STORE_META_OVERHEAD > buf.len() {
                break;
            }

            // StoredMeta: 0..8 write_version, 8..16 data_len, 16..48 pubkey.
            let data_len = bytes::read_u64_le(buf, off + 8)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short data_len"))?;
            let pubkey = bytes::read_pubkey(buf, off + 16)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short pubkey"))?;

            // AccountMeta: lamports at ACCOUNT_META_OFFSET. rent_epoch/owner/
            // executable are decoded by the base read straight off the landed
            // file, so we don't carry them in the row.
            let lamports = bytes::read_u64_le(buf, off + ACCOUNT_META_OFFSET)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short lamports"))?;

            // End-of-data marker: the preallocated tail reads back as
            // zero-lamport / default-pubkey records. Stop without consuming.
            if lamports == 0 && pubkey == [0u8; 32] {
                break;
            }

            let data_len_usize = data_len as usize;
            let unaligned = STORE_META_OVERHEAD
                .checked_add(data_len_usize)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: data_len overflow"))?;
            // A record whose header passed the zero-sentinel check but whose
            // data runs past EOF is a truncated/corrupt append-vec, NOT a
            // legitimate end (the preallocated tail is zero-filled and already
            // caught by the sentinel above). Silently stopping here would lose
            // this account and every one after it, surfacing much later as a
            // bank-hash divergence far from the cause (the 2026-07-03 RCA
            // class) — fail loud so the fetch retries the next peer instead.
            if off + unaligned > buf.len() {
                anyhow::bail!(
                    "av {slot}.{av_id}: record at offset {off} claims {data_len} data bytes \
                     past end of file ({} bytes)",
                    buf.len()
                );
            }
            let stored_size = bytes::u64_align(unaligned);

            let shard = pubkey[0] as usize;
            let row = Row {
                pubkey,
                av_index,
                _pad: 0,
                offset: off as u64,
                sort_slot: slot,
                sort_av_id: av_id,
                lamports,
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
