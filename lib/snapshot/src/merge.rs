//! Phase B: per-shard sort + dedup of the scattered locator rows into the
//! per-shard sorted base index (`bm_store::write_base_shard_index`). Phase A
//! (land + scatter) lives in [`crate::av`].
//!
//! Per shard: mmap-read `row.tmp`, sort by `(pubkey ASC, (slot, av_id, offset)
//! DESC)`, walk dedup (first row per pubkey wins — last-write-wins across
//! append-vecs, matching agave's snapshot loader), drop zero-lamport accounts,
//! and emit `(pubkey, av_index, offset)` index entries. No SST, no rocksdb, no
//! account-data read — the landed append-vec already holds the bytes.
//!
//! All shard work fans out across an 8-thread rayon pool (`SORT_PARALLELISM`).

use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use anyhow::Context;
use bm_store::IndexEntry;
use memmap2::MmapOptions;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelIterator, ParallelIterator};

use crate::av::{self, Row, SHARD_COUNT};

/// Bound concurrent mmap-rw sorts. Each shard's sorted Vec is ~hundreds of MiB
/// on mainnet; 8-way parallel fits the host RAM budget while pushing NVMe.
const SORT_PARALLELISM: usize = 8;

/// Run Phase B: write the per-shard base index files under `<db>/base/` and
/// return the total surviving account count. Consumes + unlinks the `row.tmp`
/// scratch files.
pub(super) fn finalize(
    rows_dir: &Path,
    db_dir: &Path,
    cancelled: Option<&AtomicBool>,
) -> anyhow::Result<u64> {
    ensure_not_cancelled(cancelled)?;
    let pool = ThreadPoolBuilder::new()
        .num_threads(SORT_PARALLELISM)
        .thread_name(|i| format!("bm-snap-merge-{i:02}"))
        .build()
        .context("build merge thread pool")?;

    let overall = Instant::now();
    tracing::info!("phase B: per-shard sort + dedup + base index");

    let per_shard: Vec<u64> = pool.install(|| {
        (0..SHARD_COUNT)
            .into_par_iter()
            .map(|shard| build_shard_index(rows_dir, db_dir, shard, cancelled))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let total_accounts: u64 = per_shard.iter().sum();
    tracing::info!(
        total_accounts,
        elapsed_s = overall.elapsed().as_secs(),
        "merge done",
    );
    Ok(total_accounts)
}

fn build_shard_index(
    rows_dir: &Path,
    db_dir: &Path,
    shard: usize,
    cancelled: Option<&AtomicBool>,
) -> anyhow::Result<u64> {
    ensure_not_cancelled(cancelled)?;
    let row_path = av::row_tmp_path(rows_dir, shard);
    let row_file = File::open(&row_path).with_context(|| format!("open {}", row_path.display()))?;
    let row_len = row_file.metadata()?.len();

    if row_len == 0 {
        drop(row_file);
        let _ = fs::remove_file(&row_path);
        bm_store::write_base_shard_index(db_dir, shard as u8, &[])?;
        return Ok(0);
    }

    let row_size = std::mem::size_of::<Row>() as u64;
    anyhow::ensure!(
        row_len % row_size == 0,
        "shard {shard}: row.tmp size {row_len} not a multiple of {row_size}",
    );

    // mmap read-only + copy into RAM before sorting (avoids dirtying every page
    // of a file we unlink seconds later).
    let mut rows: Vec<Row> = {
        let mmap = unsafe { MmapOptions::new().map(&row_file) }
            .with_context(|| format!("mmap {}", row_path.display()))?;
        bytemuck::cast_slice::<u8, Row>(&mmap[..]).to_vec()
    };
    drop(row_file);
    ensure_not_cancelled(cancelled)?;

    rows.sort_unstable_by(|a, b| {
        a.pubkey.cmp(&b.pubkey).then_with(|| {
            (b.sort_slot, b.sort_av_id, b.offset).cmp(&(a.sort_slot, a.sort_av_id, a.offset))
        })
    });
    ensure_not_cancelled(cancelled)?;

    let mut last_pk: Option<[u8; 32]> = None;
    let mut entries: Vec<IndexEntry> = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        if index.is_multiple_of(16 * 1024) {
            ensure_not_cancelled(cancelled)?;
        }
        if last_pk == Some(row.pubkey) {
            continue;
        }
        last_pk = Some(row.pubkey);
        if row.lamports == 0 {
            continue;
        }
        entries.push(IndexEntry {
            pubkey: row.pubkey,
            av_index: row.av_index,
            _pad: 0,
            offset: row.offset,
            modified_slot: row.sort_slot,
        });
    }

    ensure_not_cancelled(cancelled)?;
    let count = bm_store::write_base_shard_index(db_dir, shard as u8, &entries)
        .with_context(|| format!("write base index for shard {shard}"))?;

    fs::remove_file(&row_path).with_context(|| format!("unlink {}", row_path.display()))?;
    Ok(count)
}

fn ensure_not_cancelled(cancelled: Option<&AtomicBool>) -> anyhow::Result<()> {
    if cancelled.is_some_and(|cancelled| cancelled.load(Ordering::Acquire)) {
        anyhow::bail!("snapshot bootstrap cancelled");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_stops_before_merge_work_starts() {
        let cancelled = AtomicBool::new(true);
        let error = finalize(
            Path::new("unused-rows"),
            Path::new("unused-db"),
            Some(&cancelled),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "snapshot bootstrap cancelled");
    }
}
