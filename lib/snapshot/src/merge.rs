//! Phase B: per-shard sort + dedup of the scattered locator rows into the
//! per-shard sorted base index (`bm_store::write_base_shard_index`). Phase A
//! (land + scatter) lives in [`crate::av`].
//!
//! Per shard: mmap-read `row.tmp`, sort by `(pubkey ASC, (slot, av_id, offset)
//! DESC)`, walk dedup (first row per pubkey wins — last-write-wins across
//! append-vecs, matching agave's snapshot loader), drop zero-lamport accounts,
//! and emit `(pubkey, av_index, offset)` base entries plus configured-owner
//! fragments from that same winner. The bounded fragments are then streamed
//! into canonical owner indexes. No SST, no rocksdb, no account-data read — the
//! landed append-vec already holds the bytes.
//!
//! All shard work fans out across an 8-thread rayon pool (`SORT_PARALLELISM`).

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::Instant;

use anyhow::Context;
use bm_store::{IndexEntry, SnapshotOwnerIndexWriter};
use bytemuck::{Pod, Zeroable};
use memmap2::MmapOptions;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelIterator, ParallelIterator};

use crate::av::{self, Row, SHARD_COUNT};

/// Bound concurrent mmap-rw sorts. Each shard's sorted Vec is ~hundreds of MiB
/// on mainnet; 8-way parallel fits the host RAM budget while pushing NVMe.
const SORT_PARALLELISM: usize = 8;
const OWNER_SPOOL_READ_ENTRIES: usize = 8192;
/// A bounded Phase B side stream. Entries retain Phase B's pubkey order while
/// owner grouping lets publication route each entry in one fragment scan.
#[repr(C)]
#[derive(Copy, Clone, Pod, Zeroable)]
struct OwnerFragmentEntry {
    owner_id: u32,
    _pad: u32,
    entry: IndexEntry,
}

fn owner_fragment_path(rows_dir: &Path, shard: usize) -> std::path::PathBuf {
    rows_dir.join(format!("shard_{shard:03}.owner.tmp"))
}

fn owner_spool_path(rows_dir: &Path, owner_id: usize) -> std::path::PathBuf {
    rows_dir.join(format!("owner_{owner_id:05}.raw.tmp"))
}

/// Run Phase B: write the per-shard base indexes and configured owner indexes,
/// then return the total surviving account count. Consumes + unlinks scratch
/// files.
pub(super) fn finalize(
    rows_dir: &Path,
    db_dir: &Path,
    owners: &[solana_pubkey::Pubkey],
    bootstrap_slot: solana_clock::Slot,
) -> anyhow::Result<u64> {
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
            .map(|shard| build_shard_index(rows_dir, db_dir, shard))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let total_accounts: u64 = per_shard.iter().sum();
    publish_owner_indexes(rows_dir, db_dir, owners, bootstrap_slot, total_accounts)?;
    tracing::info!(
        total_accounts,
        elapsed_s = overall.elapsed().as_secs(),
        "merge done",
    );
    Ok(total_accounts)
}

fn build_shard_index(rows_dir: &Path, db_dir: &Path, shard: usize) -> anyhow::Result<u64> {
    let row_path = av::row_tmp_path(rows_dir, shard);
    let row_file = File::open(&row_path).with_context(|| format!("open {}", row_path.display()))?;
    let row_len = row_file.metadata()?.len();

    if row_len == 0 {
        drop(row_file);
        let _ = fs::remove_file(&row_path);
        File::create(owner_fragment_path(rows_dir, shard))?;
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

    rows.sort_unstable_by(|a, b| {
        a.pubkey.cmp(&b.pubkey).then_with(|| {
            (b.sort_slot, b.sort_av_id, b.offset).cmp(&(a.sort_slot, a.sort_av_id, a.offset))
        })
    });

    let mut last_pk: Option<[u8; 32]> = None;
    let mut entries: Vec<IndexEntry> = Vec::with_capacity(rows.len());
    let mut owner_entries = Vec::new();
    for row in &rows {
        if last_pk == Some(row.pubkey) {
            continue;
        }
        last_pk = Some(row.pubkey);
        if row.lamports == 0 {
            continue;
        }
        let entry = IndexEntry {
            pubkey: row.pubkey,
            av_index: row.av_index,
            _pad: 0,
            offset: row.offset,
        };
        entries.push(entry);
        if row.owner_id != 0 {
            owner_entries.push(OwnerFragmentEntry {
                owner_id: row.owner_id,
                _pad: 0,
                entry,
            });
        }
    }
    owner_entries.sort_unstable_by(|a, b| {
        a.owner_id
            .cmp(&b.owner_id)
            .then_with(|| a.entry.pubkey.cmp(&b.entry.pubkey))
    });
    let owner_path = owner_fragment_path(rows_dir, shard);
    let mut owner_fragment = BufWriter::new(
        File::create(&owner_path).with_context(|| format!("create {}", owner_path.display()))?,
    );
    owner_fragment.write_all(bytemuck::cast_slice(&owner_entries))?;
    owner_fragment.flush()?;

    let count = bm_store::write_base_shard_index(db_dir, shard as u8, &entries)
        .with_context(|| format!("write base index for shard {shard}"))?;

    fs::remove_file(&row_path).with_context(|| format!("unlink {}", row_path.display()))?;
    Ok(count)
}

fn publish_owner_indexes(
    rows_dir: &Path,
    db_dir: &Path,
    owners: &[solana_pubkey::Pubkey],
    bootstrap_slot: solana_clock::Slot,
    base_count: u64,
) -> anyhow::Result<u64> {
    let mut spooled = vec![false; owners.len()];
    let mut fragment_entries_scanned = 0u64;
    for shard in 0..SHARD_COUNT {
        let path = owner_fragment_path(rows_dir, shard);
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let len = usize::try_from(file.metadata()?.len())
            .context("owner fragment length exceeds usize")?;
        anyhow::ensure!(
            len % std::mem::size_of::<OwnerFragmentEntry>() == 0,
            "owner fragment {} has invalid length {}",
            path.display(),
            len,
        );
        if len != 0 {
            let mmap = unsafe { MmapOptions::new().map(&file) }
                .with_context(|| format!("mmap {}", path.display()))?;
            let fragments = bytemuck::cast_slice::<u8, OwnerFragmentEntry>(&mmap);
            fragment_entries_scanned += fragments.len() as u64;
            let mut start = 0;
            let mut previous_owner_id = 0;
            while start < fragments.len() {
                let owner_id = fragments[start].owner_id;
                anyhow::ensure!(
                    owner_id != 0 && owner_id as usize <= owners.len(),
                    "owner fragment {} has out-of-range owner id {}",
                    path.display(),
                    owner_id,
                );
                anyhow::ensure!(
                    owner_id > previous_owner_id,
                    "owner fragment {} is not grouped by ascending owner id",
                    path.display(),
                );
                let end = fragments[start..]
                    .partition_point(|fragment| fragment.owner_id == owner_id)
                    + start;
                let owner_index = owner_id as usize - 1;
                let spool_path = owner_spool_path(rows_dir, owner_id as usize);
                let spool = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&spool_path)
                    .with_context(|| format!("open {}", spool_path.display()))?;
                let mut spool = BufWriter::new(spool);
                for fragment in &fragments[start..end] {
                    spool.write_all(bytemuck::bytes_of(&fragment.entry))?;
                }
                spool.flush()?;
                spooled[owner_index] = true;
                previous_owner_id = owner_id;
                start = end;
            }
        }
        fs::remove_file(&path).with_context(|| format!("unlink {}", path.display()))?;
    }

    for (owner_index, owner) in owners.iter().enumerate() {
        let mut writer: SnapshotOwnerIndexWriter =
            bm_store::snapshot_owner_index_writer(db_dir, *owner, bootstrap_slot, base_count)?;
        if spooled[owner_index] {
            let path = owner_spool_path(rows_dir, owner_index + 1);
            let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
            let len = usize::try_from(file.metadata()?.len())
                .context("owner spool length exceeds usize")?;
            anyhow::ensure!(
                len % std::mem::size_of::<IndexEntry>() == 0,
                "owner spool {} has invalid length {}",
                path.display(),
                len,
            );
            let mut spool = BufReader::new(file);
            let mut remaining = len / std::mem::size_of::<IndexEntry>();
            let mut entries = vec![IndexEntry::zeroed(); OWNER_SPOOL_READ_ENTRIES];
            while remaining != 0 {
                let count = remaining.min(entries.len());
                spool.read_exact(bytemuck::cast_slice_mut(&mut entries[..count]))?;
                writer.append(&entries[..count])?;
                remaining -= count;
            }
            writer.finish()?;
            drop(spool);
            fs::remove_file(&path).with_context(|| format!("unlink {}", path.display()))?;
        } else {
            writer.finish()?;
        }
    }
    Ok(fragment_entries_scanned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_pubkey::Pubkey;

    fn index_entry(shard: u8, suffix: u8) -> IndexEntry {
        let mut pubkey = [0u8; 32];
        pubkey[0] = shard;
        pubkey[31] = suffix;
        IndexEntry {
            pubkey,
            av_index: suffix as u32,
            _pad: 0,
            offset: suffix as u64 * 8,
        }
    }

    #[test]
    fn owner_fragments_are_scanned_once_beyond_the_old_batch_size() {
        let dir = tempfile::tempdir().unwrap();
        let rows_dir = dir.path().join("rows");
        let db_dir = dir.path().join("db");
        fs::create_dir_all(&rows_dir).unwrap();
        let owners: Vec<Pubkey> = (0..130)
            .map(|index| {
                let mut owner = [0u8; 32];
                owner[30..].copy_from_slice(&(index as u16).to_be_bytes());
                Pubkey::new_from_array(owner)
            })
            .collect();

        for shard in 0..SHARD_COUNT {
            let entries = match shard {
                0 => vec![
                    OwnerFragmentEntry {
                        owner_id: 1,
                        _pad: 0,
                        entry: index_entry(0, 1),
                    },
                    OwnerFragmentEntry {
                        owner_id: 65,
                        _pad: 0,
                        entry: index_entry(0, 2),
                    },
                    OwnerFragmentEntry {
                        owner_id: 130,
                        _pad: 0,
                        entry: index_entry(0, 3),
                    },
                ],
                1 => vec![OwnerFragmentEntry {
                    owner_id: 1,
                    _pad: 0,
                    entry: index_entry(1, 4),
                }],
                _ => Vec::new(),
            };
            fs::write(
                owner_fragment_path(&rows_dir, shard),
                bytemuck::cast_slice(&entries),
            )
            .unwrap();
        }

        let scanned = publish_owner_indexes(&rows_dir, &db_dir, &owners, 42, 4).unwrap();
        assert_eq!(scanned, 4, "work must equal entries, not owner batches");
        assert_eq!(fs::read_dir(&rows_dir).unwrap().count(), 0);
        assert_eq!(
            fs::read_dir(db_dir.join("owner_index")).unwrap().count(),
            owners.len(),
            "zero-match owners must also receive canonical indexes"
        );
    }
}
