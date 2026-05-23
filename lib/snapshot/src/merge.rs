//! Phases B/C/D of the snapshot build pipeline. Phase A (parse + scatter)
//! lives in [`crate::av`]; this module turns the transient
//! `shard_X.row.tmp` + `shard_X.data` files into the rocksdb-ready SSTs
//! that `bm_store::AccountsStore::bulk_load` ingests.
//!
//! * **Phase B (account-shard SST + owner scatter).** Per (account-)shard:
//!   mmap-read `row.tmp`, sort by `(pubkey ASC, sort_key DESC)`, walk
//!   dedup (first row per pubkey wins — last-write-wins across
//!   append-vecs, matching agave's snapshot loader). For each surviving
//!   row, read the blob bytes from `shard_X.data` and emit an
//!   `AccountEmit` into the per-shard accounts SST builder. Meanwhile
//!   bucket each `(owner, pubkey)` into the per-(owner-)shard
//!   `shard_Y.owner.tmp` writer — same scatter the previous columnar
//!   design did in Phase C, just folded into Phase B since the rows are
//!   already in hand here.
//!
//! * **Phase D (owner-shard SST).** Per (owner-)shard: mmap-rw the
//!   `owner.tmp`, sort the 64-byte `OwnerIndexEntry`s by their full
//!   byte order (which IS `(owner, account)` by struct layout), then
//!   emit one owner SST whose keys are `owner ‖ account` and values are
//!   empty. mmap-rw (not copy-to-Vec) is deliberate here: the largest
//!   owner-shard on mainnet (SPL Token) is 30–50 GiB, won't fit in RAM
//!   on the 31 GiB host. The dirty pages the kernel flushes during sort
//!   are then re-read sequentially by the SST writer — we pay the
//!   writeback once and the re-read is sequential within page cache.
//!
//! All shard work fans out across an 8-thread rayon pool
//! (`SORT_PARALLELISM`) — the same bound the previous columnar build
//! used, validated empirically to fit the 31 GiB RAM budget while
//! pushing NVMe.

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::Instant;

use anyhow::Context;
use bm_store::{AccountEmit, OwnerEmit, SstHandles};
use memmap2::MmapOptions;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use rayon::slice::ParallelSliceMut;
use solana_pubkey::Pubkey;

use crate::av::{self, OwnerIndexEntry, Row, SHARD_COUNT};

/// Bound concurrent mmap-rw sorts. Each Phase B shard's sorted Vec is
/// ~535 MiB on mainnet; 8-way parallel = ~4 GiB peak heap, fits 31 GiB.
const SORT_PARALLELISM: usize = 8;

/// Run phases B and D and return the SST paths ready for
/// `AccountsStore::bulk_load`. Phase A's outputs (`row.tmp`, `data`) are
/// consumed and unlinked; Phase D's owner.tmp files are also unlinked.
/// On success the only files left in `base` are the SSTs under
/// `sst_dir` (typically `base/sst/`).
///
/// `owner_filter` scopes what gets scattered to the owner.tmp shards in
/// Phase B: only accounts whose owner is in the set produce an
/// `OwnerIndexEntry`. Empty filter = scatter every owner (full index).
/// Targeted filter shrinks the owner_index CF from ~50 GiB to ~MB on
/// mainnet when the consumer only needs a few owners.
pub(super) fn finalize(
    base: &Path,
    sst_dir: &Path,
    owner_filter: &[Pubkey],
) -> anyhow::Result<SstHandles> {
    std::fs::create_dir_all(sst_dir)
        .with_context(|| format!("create sst dir {}", sst_dir.display()))?;

    // Empty set means "no filter" (index everything). Building the set
    // once here keeps the per-row check cheap inside the hot dedup loop.
    let owner_set: HashSet<[u8; 32]> = owner_filter.iter().map(|pk| *pk.as_array()).collect();

    let pool = ThreadPoolBuilder::new()
        .num_threads(SORT_PARALLELISM)
        .thread_name(|i| format!("bm-snap-merge-{i:02}"))
        .build()
        .context("build merge thread pool")?;

    let overall = Instant::now();

    // ---- Phase B: per (account-)shard accounts SST + scatter owners.
    // Phase C of the old pipeline (owner_index scatter) is folded in
    // here since we have the sorted rows in RAM and don't want to walk
    // them twice.
    tracing::info!("phase B: per-shard sort + dedup + SST + owner scatter");
    let phase_b = Instant::now();

    // Per-(owner-)shard owner.tmp BufWriters, shared across all
    // account-shard workers via Mutex. Same shape as the old Phase C.
    let owner_writers: Vec<Mutex<BufWriter<File>>> = (0..SHARD_COUNT)
        .map(|i| -> anyhow::Result<_> {
            let path = av::owner_tmp_path(base, i);
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            Ok(Mutex::new(BufWriter::with_capacity(4 * 1024 * 1024, f)))
        })
        .collect::<anyhow::Result<_>>()?;

    let per_shard: Vec<(std::path::PathBuf, u64)> = pool.install(|| {
        (0..SHARD_COUNT)
            .into_par_iter()
            .map(|shard| build_account_shard(base, sst_dir, shard, &owner_writers, &owner_set))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    // Flush + drop owner_writers so Phase D can mmap-rw the same paths.
    for (i, m) in owner_writers.iter().enumerate() {
        m.lock()
            .unwrap()
            .flush()
            .with_context(|| format!("flush shard_{:03}.owner.tmp", i))?;
    }
    drop(owner_writers);

    let total_accounts: u64 = per_shard.iter().map(|(_, k)| *k).sum();
    let accounts_ssts: Vec<std::path::PathBuf> = per_shard.into_iter().map(|(p, _)| p).collect();

    tracing::info!(
        total_accounts,
        elapsed_s = phase_b.elapsed().as_secs(),
        "phase B done",
    );

    // ---- Phase D: per (owner-)shard sort + owner SST.
    tracing::info!("phase D: per-owner-shard sort + SST");
    let phase_d = Instant::now();
    let owner_ssts: Vec<std::path::PathBuf> = pool
        .install(|| {
            (0..SHARD_COUNT)
                .into_par_iter()
                .map(|shard| build_owner_shard(base, sst_dir, shard))
                .collect::<anyhow::Result<Vec<Option<std::path::PathBuf>>>>()
        })?
        .into_iter()
        .flatten()
        .collect();
    tracing::info!(elapsed_s = phase_d.elapsed().as_secs(), "phase D done");

    tracing::info!(
        total_accounts,
        accounts_ssts = accounts_ssts.len(),
        owner_ssts = owner_ssts.len(),
        elapsed_s = overall.elapsed().as_secs(),
        "merge done",
    );

    Ok(SstHandles {
        accounts: accounts_ssts,
        owner: owner_ssts,
        total_accounts,
    })
}

fn build_account_shard(
    base: &Path,
    sst_dir: &Path,
    shard: usize,
    owner_writers: &[Mutex<BufWriter<File>>],
    owner_set: &HashSet<[u8; 32]>,
) -> anyhow::Result<(std::path::PathBuf, u64)> {
    let row_path = av::row_tmp_path(base, shard);
    let data_path = av::data_path(base, shard);

    let row_file = File::open(&row_path)
        .with_context(|| format!("open {}", row_path.display()))?;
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
    let data_file = File::open(&data_path)
        .with_context(|| format!("open {}", data_path.display()))?;
    let data_mmap = unsafe { MmapOptions::new().map(&data_file) }
        .with_context(|| format!("mmap {}", data_path.display()))?;

    // Per-thread per-owner-shard local batches to amortize the
    // owner_writers Mutex acquisition cost. Same pattern + same cap as
    // the previous Phase C scatter.
    const BATCH_CAP: usize = 4096;
    let mut owner_batches: Vec<Vec<OwnerIndexEntry>> =
        (0..SHARD_COUNT).map(|_| Vec::with_capacity(BATCH_CAP)).collect();
    let mut scatter_err: Option<anyhow::Error> = None;

    let mut last_pk: Option<[u8; 32]> = None;
    let mut kept: u64 = 0;
    let emits = rows.iter().filter_map(|row| {
        if scatter_err.is_some() {
            return None;
        }
        if last_pk == Some(row.pubkey) {
            return None;
        }
        last_pk = Some(row.pubkey);

        // Empty owner_set means "index everything"; non-empty means
        // skip accounts whose owner isn't in the consumer's interest
        // set. On mainnet bin/bm passes [stake, vote] which drops
        // ~99.9% of the index.
        if owner_set.is_empty() || owner_set.contains(&row.meta.owner) {
            let owner_shard = row.meta.owner[0] as usize;
            owner_batches[owner_shard].push(OwnerIndexEntry {
                owner: row.meta.owner,
                account: row.pubkey,
            });
            if owner_batches[owner_shard].len() >= BATCH_CAP {
                if let Err(e) = flush_owner_batch(
                    owner_shard,
                    &mut owner_batches[owner_shard],
                    owner_writers,
                ) {
                    scatter_err = Some(e);
                    return None;
                }
            }
        }

        let blob_off = row.meta.blob_offset as usize;
        let blob_end = blob_off + row.meta.blob_len as usize;
        kept += 1;
        Some(AccountEmit {
            pubkey: row.pubkey,
            lamports: row.meta.lamports,
            owner: row.meta.owner,
            executable: row.meta.executable != 0,
            data: &data_mmap[blob_off..blob_end],
        })
    });

    let (sst_path, written) = bm_store::build_account_shard_sst(sst_dir, shard as u8, emits)
        .with_context(|| format!("build accounts SST for shard {shard}"))?;
    debug_assert_eq!(written, kept);

    if let Some(e) = scatter_err {
        return Err(e);
    }

    // Drain trailing owner batches.
    for (owner_shard, batch) in owner_batches.iter_mut().enumerate() {
        if !batch.is_empty() {
            flush_owner_batch(owner_shard, batch, owner_writers)?;
        }
    }

    drop(data_mmap);
    drop(data_file);

    std::fs::remove_file(&row_path)
        .with_context(|| format!("unlink {}", row_path.display()))?;
    std::fs::remove_file(&data_path)
        .with_context(|| format!("unlink {}", data_path.display()))?;

    Ok((sst_path, kept))
}

fn flush_owner_batch(
    owner_shard: usize,
    batch: &mut Vec<OwnerIndexEntry>,
    owner_writers: &[Mutex<BufWriter<File>>],
) -> anyhow::Result<()> {
    let mut w = owner_writers[owner_shard].lock().unwrap();
    w.write_all(bytemuck::cast_slice(batch))
        .with_context(|| format!("write owner shard {owner_shard} batch"))?;
    batch.clear();
    Ok(())
}

fn empty_account_sst(sst_dir: &Path, shard: usize) -> anyhow::Result<std::path::PathBuf> {
    let empty: [AccountEmit<'static>; 0] = [];
    let (path, _) = bm_store::build_account_shard_sst(sst_dir, shard as u8, empty)
        .with_context(|| format!("emit empty accounts SST for shard {shard}"))?;
    Ok(path)
}

fn build_owner_shard(
    base: &Path,
    sst_dir: &Path,
    shard: usize,
) -> anyhow::Result<Option<std::path::PathBuf>> {
    let tmp_path = av::owner_tmp_path(base, shard);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&tmp_path)
        .with_context(|| format!("open {}", tmp_path.display()))?;
    let len = file.metadata()?.len();

    if len == 0 {
        drop(file);
        let _ = std::fs::remove_file(&tmp_path);
        return Ok(None);
    }

    let entry_size = std::mem::size_of::<OwnerIndexEntry>() as u64;
    anyhow::ensure!(
        len % entry_size == 0,
        "owner shard {shard}: tmp size {len} not multiple of {entry_size}",
    );

    // Skewed shards (SPL Token dominates owner_shard ~70) can be 30–50
    // GiB on mainnet — too large for copy-to-Vec. mmap-rw in place
    // (kernel pages on demand); the dirty pages the kernel flushes
    // during the sort ARE the bytes we're about to re-read for SST
    // emission, so the writeback isn't wasted.
    let mut mmap = unsafe { MmapOptions::new().map_mut(&file) }
        .with_context(|| format!("mmap_mut {}", tmp_path.display()))?;
    let entries: &mut [OwnerIndexEntry] = bytemuck::cast_slice_mut(&mut mmap[..]);
    // Sort by full 64-byte key (= owner ASC, then account ASC by struct
    // layout). Equivalent to lex compare of the OwnerEmit's
    // owner‖pubkey rocksdb key. par_sort_unstable parallelises across
    // the rayon pool — strict speedup vs. sequential sort, harmless
    // when the shard is already small (post owner_filter).
    entries.par_sort_unstable_by(|a, b| {
        a.owner
            .cmp(&b.owner)
            .then_with(|| a.account.cmp(&b.account))
    });
    // No mmap.flush() — owner.tmp is unlinked below, so writing the
    // dirty pages back to disk is wasted I/O. The in-memory `entries`
    // are what the SST builder reads via the iter; the file's
    // on-disk state doesn't matter.

    let owner_emits = entries.iter().map(|e| OwnerEmit {
        owner: e.owner,
        pubkey: e.account,
    });

    let sst_path = bm_store::build_owner_shard_sst(sst_dir, shard as u8, owner_emits)
        .with_context(|| format!("build owner SST for shard {shard}"))?;

    drop(mmap);
    drop(file);
    std::fs::remove_file(&tmp_path)
        .with_context(|| format!("unlink {}", tmp_path.display()))?;

    Ok(Some(sst_path))
}
