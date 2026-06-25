//! Phase B of the snapshot build pipeline. Phase A (parse + scatter) lives in
//! [`crate::av`]; this module turns the transient `shard_X.row.tmp` +
//! `shard_X.data` files into the rocksdb-ready account SSTs that
//! `bm_store::AccountsStore::bulk_load` ingests.
//!
//! Per (account-)shard: mmap-read `row.tmp`, sort by `(pubkey ASC, sort_key
//! DESC)`, walk dedup (first row per pubkey wins — last-write-wins across
//! append-vecs, matching agave's snapshot loader). For each surviving row, read
//! the blob bytes from `shard_X.data` and emit an `AccountEmit` into the
//! per-shard accounts SST builder.
//!
//! All shard work fans out across an 8-thread rayon pool (`SORT_PARALLELISM`) —
//! the same bound the previous columnar build used, validated empirically to fit
//! the 31 GiB RAM budget while pushing NVMe.

use std::fs::File;
use std::path::Path;
use std::time::Instant;

use anyhow::Context;
use bm_store::{AccountEmit, SstHandles};
use memmap2::MmapOptions;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelIterator, ParallelIterator};

use crate::av::{self, Row, SHARD_COUNT};

/// Bound concurrent mmap-rw sorts. Each Phase B shard's sorted Vec is
/// ~535 MiB on mainnet; 8-way parallel = ~4 GiB peak heap, fits 31 GiB.
const SORT_PARALLELISM: usize = 8;

/// Run Phase B and return the account SST paths ready for
/// `AccountsStore::bulk_load`. Phase A's outputs (`row.tmp`, `data`) are
/// consumed and unlinked. On success the only files left in `base` are the SSTs
/// under `sst_dir` (typically `base/sst/`).
pub(super) fn finalize(base: &Path, sst_dir: &Path) -> anyhow::Result<SstHandles> {
    std::fs::create_dir_all(sst_dir)
        .with_context(|| format!("create sst dir {}", sst_dir.display()))?;

    let pool = ThreadPoolBuilder::new()
        .num_threads(SORT_PARALLELISM)
        .thread_name(|i| format!("bm-snap-merge-{i:02}"))
        .build()
        .context("build merge thread pool")?;

    let overall = Instant::now();

    tracing::info!("phase B: per-shard sort + dedup + SST");
    let per_shard: Vec<(std::path::PathBuf, u64)> = pool.install(|| {
        (0..SHARD_COUNT)
            .into_par_iter()
            .map(|shard| build_account_shard(base, sst_dir, shard))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let total_accounts: u64 = per_shard.iter().map(|(_, k)| *k).sum();
    let accounts_ssts: Vec<std::path::PathBuf> = per_shard.into_iter().map(|(p, _)| p).collect();

    tracing::info!(
        total_accounts,
        accounts_ssts = accounts_ssts.len(),
        elapsed_s = overall.elapsed().as_secs(),
        "merge done",
    );

    Ok(SstHandles {
        accounts: accounts_ssts,
        total_accounts,
    })
}

fn build_account_shard(
    base: &Path,
    sst_dir: &Path,
    shard: usize,
) -> anyhow::Result<(std::path::PathBuf, u64)> {
    let row_path = av::row_tmp_path(base, shard);
    let data_path = av::data_path(base, shard);

    let row_file = File::open(&row_path).with_context(|| format!("open {}", row_path.display()))?;
    let row_len = row_file.metadata()?.len();
    if row_len == 0 {
        // Empty shard — emit an empty SST so bulk_load doesn't have to
        // special-case missing files. RocksDB tolerates zero-record SSTs.
        drop(row_file);
        let _ = std::fs::remove_file(&row_path);
        let _ = std::fs::remove_file(&data_path);
        let empty = empty_account_sst(sst_dir, shard)?;
        return Ok((empty, 0));
    }

    let row_size = std::mem::size_of::<Row>() as u64;
    anyhow::ensure!(
        row_len % row_size == 0,
        "shard {shard}: row.tmp size {row_len} not multiple of {row_size}",
    );

    // mmap read-only + copy into a Vec before sorting. mmap_mut here
    // would dirty every page; the kernel writeback daemon flushes those
    // pages back to disk while the sort is still running, then we
    // unlink the file seconds later — wasted writes. Copy-to-RAM costs
    // ~535 MiB per shard (8-way parallel → ~4 GiB peak) but skips the
    // writeback entirely.
    let mut rows: Vec<Row> = {
        let mmap = unsafe { MmapOptions::new().map(&row_file) }
            .with_context(|| format!("mmap {}", row_path.display()))?;
        bytemuck::cast_slice::<u8, Row>(&mmap[..]).to_vec()
    };
    drop(row_file);

    rows.sort_unstable_by(|a, b| {
        a.pubkey.cmp(&b.pubkey).then_with(|| {
            (b.sort_slot, b.sort_av_id, b.sort_av_offset).cmp(&(
                a.sort_slot,
                a.sort_av_id,
                a.sort_av_offset,
            ))
        })
    });

    // mmap data file read-only for blob payload sourcing.
    let data_file =
        File::open(&data_path).with_context(|| format!("open {}", data_path.display()))?;
    let data_mmap = unsafe { MmapOptions::new().map(&data_file) }
        .with_context(|| format!("mmap {}", data_path.display()))?;

    let mut last_pk: Option<[u8; 32]> = None;
    let mut kept: u64 = 0;
    let emits = rows.iter().filter_map(|row| {
        if last_pk == Some(row.pubkey) {
            return None;
        }
        last_pk = Some(row.pubkey);

        if row.meta.lamports == 0 {
            return None;
        }

        let blob_off = row.meta.blob_offset as usize;
        let blob_end = blob_off + row.meta.blob_len as usize;
        kept += 1;
        Some(AccountEmit {
            pubkey: row.pubkey,
            lamports: row.meta.lamports,
            rent_epoch: row.meta.rent_epoch,
            owner: row.meta.owner,
            executable: row.meta.executable != 0,
            data: &data_mmap[blob_off..blob_end],
        })
    });

    let (sst_path, written) = bm_store::build_account_shard_sst(sst_dir, shard as u8, emits)
        .with_context(|| format!("build accounts SST for shard {shard}"))?;
    debug_assert_eq!(written, kept);

    drop(data_mmap);
    drop(data_file);

    std::fs::remove_file(&row_path).with_context(|| format!("unlink {}", row_path.display()))?;
    std::fs::remove_file(&data_path).with_context(|| format!("unlink {}", data_path.display()))?;

    Ok((sst_path, kept))
}

fn empty_account_sst(sst_dir: &Path, shard: usize) -> anyhow::Result<std::path::PathBuf> {
    let empty: [AccountEmit<'static>; 0] = [];
    let (path, _) = bm_store::build_account_shard_sst(sst_dir, shard as u8, empty)
        .with_context(|| format!("emit empty accounts SST for shard {shard}"))?;
    Ok(path)
}
