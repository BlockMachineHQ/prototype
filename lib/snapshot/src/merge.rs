//! Phases B, C, D of the columnar build pipeline. Phase A (parse +
//! scatter) lives in [`crate::av`]; this module turns the transient
//! `shard_X.row.tmp` files into the final `shard_X.{keys,meta}` finals
//! and produces `shard_X.owner_index` shards keyed by `owner[0]`.
//!
//! * **Phase B — per-(account-)shard sort + dedup.** mmap-rw each
//!   `row.tmp`, sort by `(pubkey ASC, sort_key DESC)`, then walk + emit
//!   one row per pubkey (highest `(slot, av_id, av_offset)` wins —
//!   last-write-wins across append-vecs, matching agave's snapshot
//!   loader). Orphaned data bytes from dropped duplicates stay in
//!   `shard_X.data`; dedup rate within one snapshot is low and a
//!   compaction pass is a v0.2 concern.
//!
//! * **Phase C — owner_index scatter.** Walk each (now-sorted) shard's
//!   keys + meta, build `OwnerIndexEntry { owner, account }`, append to
//!   `shard_Y.owner.tmp` where `Y = owner[0]`. The X in `shard_X.{keys,
//!   meta, data}` is account-keyed; the Y in `shard_Y.owner_index` is
//!   owner-keyed. Same 0..255 range, different namespace — the spec's
//!   "single localized read" claim for scan_by_owner only holds if
//!   owner clusters are contiguous within one shard.
//!
//! * **Phase D — per-(owner-)shard sort.** mmap-rw each `owner.tmp`,
//!   sort by `owner ASC`, rename to `owner_index`.
//!
//! All three phases parallelize across shards via a dedicated rayon
//! pool. Concurrency is capped at `SORT_PARALLELISM` so we don't
//! page-fault hundreds of GB into RAM at once.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::Instant;

use anyhow::Context;
use memmap2::MmapOptions;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use solana_clock::Slot;

use crate::av::{self, DiskMetadata, OwnerIndexEntry, Row, SHARD_COUNT};

/// Bound concurrent mmap-rw sorts. Each phase B shard is ~320 MiB on
/// mainnet, each phase D shard is ~175 MiB; 8-way parallel keeps the
/// resident-set ceiling reasonable on 32 GiB boxes while still pushing
/// NVMe.
const SORT_PARALLELISM: usize = 8;

/// Drive phases B, C, D and write the `bank_slot` sidecar. Returns the
/// total deduped account count.
pub(super) fn finalize(base: &Path, bank_slot: Slot) -> anyhow::Result<u64> {
    let pool = ThreadPoolBuilder::new()
        .num_threads(SORT_PARALLELISM)
        .thread_name(|i| format!("bm-snap-merge-{i:02}"))
        .build()
        .context("build merge thread pool")?;

    let overall = Instant::now();

    tracing::info!("phase B: per-shard sort + dedup");
    let phase_b = Instant::now();
    let kept_per_shard: Vec<u64> = pool.install(|| {
        (0..SHARD_COUNT)
            .into_par_iter()
            .map(|shard| sort_and_dedup_shard(base, shard))
            .collect::<anyhow::Result<Vec<u64>>>()
    })?;
    let total_kept: u64 = kept_per_shard.iter().sum();
    tracing::info!(
        total_kept,
        elapsed_s = phase_b.elapsed().as_secs(),
        "phase B done",
    );

    tracing::info!("phase C: scatter owner_index");
    let phase_c = Instant::now();
    let owner_writers: Vec<Mutex<BufWriter<File>>> = (0..SHARD_COUNT)
        .map(|i| -> anyhow::Result<_> {
            let path = av::owner_tmp_path(base, i);
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("open {}", path.display()))?;
            // 4 MiB * 256 shards = ~1 GiB of staging RAM for the
            // scatter step. Same rationale as the Phase A buffers:
            // larger contiguous flushes beat scattered 256 KiB writes
            // on NVMe.
            Ok(Mutex::new(BufWriter::with_capacity(4 * 1024 * 1024, f)))
        })
        .collect::<anyhow::Result<_>>()?;

    pool.install(|| -> anyhow::Result<()> {
        (0..SHARD_COUNT)
            .into_par_iter()
            .try_for_each(|shard| scatter_owner_index(base, shard, &owner_writers))
    })?;

    for (i, m) in owner_writers.iter().enumerate() {
        m.lock()
            .unwrap()
            .flush()
            .with_context(|| format!("flush shard_{:03}.owner.tmp", i))?;
    }
    // Drop the writers (close FDs) before phase D mmap-rws the same paths.
    drop(owner_writers);
    tracing::info!(elapsed_s = phase_c.elapsed().as_secs(), "phase C done");

    tracing::info!("phase D: per-owner-shard sort");
    let phase_d = Instant::now();
    pool.install(|| -> anyhow::Result<()> {
        (0..SHARD_COUNT)
            .into_par_iter()
            .try_for_each(|shard| sort_owner_shard(base, shard))
    })?;
    tracing::info!(elapsed_s = phase_d.elapsed().as_secs(), "phase D done");

    let sidecar = av::bank_slot_path(base);
    std::fs::write(&sidecar, bank_slot.to_le_bytes())
        .with_context(|| format!("write {}", sidecar.display()))?;

    tracing::info!(
        total_kept,
        elapsed_s = overall.elapsed().as_secs(),
        "merge done",
    );
    Ok(total_kept)
}

fn sort_and_dedup_shard(base: &Path, shard: usize) -> anyhow::Result<u64> {
    let row_path = av::row_tmp_path(base, shard);
    let keys_path = av::keys_path(base, shard);
    let meta_path = av::meta_path(base, shard);

    let file = File::open(&row_path)
        .with_context(|| format!("open {}", row_path.display()))?;
    let len = file.metadata()?.len();

    if len == 0 {
        // Empty shard — produce empty finals so the reader doesn't need
        // to handle missing files.
        File::create(&keys_path).with_context(|| format!("create {}", keys_path.display()))?;
        File::create(&meta_path).with_context(|| format!("create {}", meta_path.display()))?;
        drop(file);
        let _ = std::fs::remove_file(&row_path);
        return Ok(0);
    }

    let row_size = std::mem::size_of::<Row>() as u64;
    anyhow::ensure!(
        len % row_size == 0,
        "shard {shard}: row.tmp size {len} not multiple of {row_size}",
    );

    // mmap read-only + copy into a Vec before sorting. The alternative
    // (mmap_mut + sort-in-place) dirties every page of row.tmp; the
    // kernel writeback daemon flushes those pages back to disk while
    // the sort is still running, then we unlink the file seconds later
    // and the writes are wasted. Across 256 shards that's ~137 GiB of
    // pointless write traffic. Copy-to-RAM costs ~535 MiB per shard
    // (8-way parallel → ~4 GiB peak) but skips the writeback entirely.
    let mut rows: Vec<Row> = {
        let mmap = unsafe { MmapOptions::new().map(&file) }
            .with_context(|| format!("mmap {}", row_path.display()))?;
        bytemuck::cast_slice::<u8, Row>(&mmap[..]).to_vec()
    };
    drop(file);

    rows.sort_unstable_by(|a, b| {
        a.pubkey.cmp(&b.pubkey).then_with(|| {
            (b.sort_slot, b.sort_av_id, b.sort_av_offset).cmp(&(
                a.sort_slot,
                a.sort_av_id,
                a.sort_av_offset,
            ))
        })
    });

    let mut keys_w = BufWriter::with_capacity(
        1 << 20,
        File::create(&keys_path).with_context(|| format!("create {}", keys_path.display()))?,
    );
    let mut meta_w = BufWriter::with_capacity(
        1 << 20,
        File::create(&meta_path).with_context(|| format!("create {}", meta_path.display()))?,
    );

    let mut kept: u64 = 0;
    let mut last_pk: Option<[u8; 32]> = None;
    for row in rows.iter() {
        if last_pk == Some(row.pubkey) {
            continue;
        }
        last_pk = Some(row.pubkey);
        keys_w.write_all(&row.pubkey)?;
        meta_w.write_all(bytemuck::bytes_of(&row.meta))?;
        kept += 1;
    }
    keys_w.flush()?;
    meta_w.flush()?;

    std::fs::remove_file(&row_path)
        .with_context(|| format!("unlink {}", row_path.display()))?;

    Ok(kept)
}

fn scatter_owner_index(
    base: &Path,
    shard: usize,
    owner_writers: &[Mutex<BufWriter<File>>],
) -> anyhow::Result<()> {
    let keys_path = av::keys_path(base, shard);
    let meta_path = av::meta_path(base, shard);
    let keys_file = File::open(&keys_path)
        .with_context(|| format!("open {}", keys_path.display()))?;
    let meta_file = File::open(&meta_path)
        .with_context(|| format!("open {}", meta_path.display()))?;
    let keys_len = keys_file.metadata()?.len();

    if keys_len == 0 {
        return Ok(());
    }

    let keys_mmap = unsafe { MmapOptions::new().map(&keys_file) }
        .with_context(|| format!("mmap {}", keys_path.display()))?;
    let meta_mmap = unsafe { MmapOptions::new().map(&meta_file) }
        .with_context(|| format!("mmap {}", meta_path.display()))?;

    let keys: &[[u8; 32]] = bytemuck::cast_slice(&keys_mmap[..]);
    let metas: &[DiskMetadata] = bytemuck::cast_slice(&meta_mmap[..]);
    anyhow::ensure!(
        keys.len() == metas.len(),
        "shard {shard}: keys/meta length mismatch ({} vs {})",
        keys.len(),
        metas.len(),
    );

    // Per-owner-shard local batches amortize the Mutex acquisition cost.
    // Flush each at 4096 entries (~256 KiB).
    const BATCH_CAP: usize = 4096;
    let mut batches: Vec<Vec<OwnerIndexEntry>> =
        (0..SHARD_COUNT).map(|_| Vec::new()).collect();

    for (account, meta) in keys.iter().zip(metas.iter()) {
        let owner_shard = meta.owner[0] as usize;
        batches[owner_shard].push(OwnerIndexEntry {
            owner: meta.owner,
            account: *account,
        });
        if batches[owner_shard].len() >= BATCH_CAP {
            let mut w = owner_writers[owner_shard].lock().unwrap();
            w.write_all(bytemuck::cast_slice(&batches[owner_shard]))?;
            batches[owner_shard].clear();
        }
    }

    for (owner_shard, b) in batches.into_iter().enumerate() {
        if !b.is_empty() {
            let mut w = owner_writers[owner_shard].lock().unwrap();
            w.write_all(bytemuck::cast_slice(&b))?;
        }
    }

    Ok(())
}

fn sort_owner_shard(base: &Path, shard: usize) -> anyhow::Result<()> {
    let tmp_path = av::owner_tmp_path(base, shard);
    let final_path = av::owner_index_path(base, shard);

    // Owner shards are NOT uniformly sized — sharding key is `owner[0]`,
    // and a few programs (SPL Token in particular) own hundreds of
    // millions of accounts that all collapse into a single shard.
    // The hot shard can be 30-50 GiB on mainnet, far past any reasonable
    // RAM budget. So we mmap-rw + sort in place here (unlike
    // sort_and_dedup_shard, which copies to a Vec because its shards
    // are uniformly ~535 MiB).
    //
    // The writeback concern that motivated the in-RAM approach for
    // Phase B doesn't apply here: this file is *renamed* into the
    // final on success, so the dirty pages the kernel flushes during
    // the sort ARE the final on-disk content — not wasted.
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&tmp_path)
        .with_context(|| format!("open {}", tmp_path.display()))?;
    let len = file.metadata()?.len();

    if len == 0 {
        drop(file);
        File::create(&final_path)
            .with_context(|| format!("create {}", final_path.display()))?;
        let _ = std::fs::remove_file(&tmp_path);
        return Ok(());
    }

    let entry_size = std::mem::size_of::<OwnerIndexEntry>() as u64;
    anyhow::ensure!(
        len % entry_size == 0,
        "owner shard {shard}: tmp size {len} not multiple of {entry_size}",
    );

    let mut mmap = unsafe { MmapOptions::new().map_mut(&file) }
        .with_context(|| format!("mmap_mut {}", tmp_path.display()))?;
    let entries: &mut [OwnerIndexEntry] = bytemuck::cast_slice_mut(&mut mmap[..]);
    entries.sort_unstable_by_key(|e| e.owner);
    mmap.flush().context("mmap flush after sort")?;

    drop(mmap);
    drop(file);

    std::fs::rename(&tmp_path, &final_path).with_context(|| {
        format!(
            "rename {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;
    Ok(())
}
