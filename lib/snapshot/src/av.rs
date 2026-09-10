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
//! Stake-program-owned records are also copied to the sequential capture
//! sidecar so later stake-cache initialization does not random-read the landed
//! appendvecs.
//!
//! Single consumer is intentional: zstd decompression (~200–500 MB/s) is the
//! producer bottleneck; landing (a sequential write) + row scatter is cheap.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::Context;
use bytemuck::{Pod, Zeroable};
use crossbeam_channel::Receiver;
use solana_clock::Slot;

use crate::bytes;
use crate::stake_capture::CaptureWriter;

/// Agave AppendVec on-disk overhead per account: 48 (StoredMeta) + 56
/// (AccountMeta, u64-padded) + 32 (legacy AccountHash). Data follows.
const STORE_META_OVERHEAD: usize = 136;
/// `AccountMeta` starts immediately after the 48B `StoredMeta`.
const ACCOUNT_META_OFFSET: usize = 48;
const RENT_EPOCH_OFFSET: usize = ACCOUNT_META_OFFSET + 8;
const OWNER_OFFSET: usize = ACCOUNT_META_OFFSET + 16;
const EXECUTABLE_OFFSET: usize = ACCOUNT_META_OFFSET + 48;

pub const SHARD_COUNT: usize = 256;

/// Transient locator row written to `shard_X.row.tmp`. The sort key tuple
/// `(slot, av_id, offset)` lets the merge pass dedup last-write-wins across
/// append-vecs that stored the same pubkey; `lamports` lets it drop
/// zero-lamport accounts; `(av_index, offset)` locates the record in its
/// landed file for the base index. The existing four-byte padding carries a
/// dense configured-owner ID for Phase B without changing the row size.
#[repr(C, align(8))]
#[derive(Copy, Clone, Debug, Pod, Zeroable)]
pub struct Row {
    pub pubkey: [u8; 32],
    pub av_index: u32,
    pub owner_id: u32,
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
    storage_slots: HashSet<Slot>,
    capture: CaptureWriter,
    stake_owner: [u8; 32],
    owner_ids: HashMap<[u8; 32], u32>,
}

impl Store {
    pub(super) fn init(
        rows_dir: &Path,
        accounts_dir: &Path,
        db_dir: &Path,
        owners: &[solana_pubkey::Pubkey],
    ) -> anyhow::Result<Self> {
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
            storage_slots: HashSet::new(),
            capture: CaptureWriter::create(db_dir)?,
            stake_owner: solana_sdk_ids::stake::id().to_bytes(),
            owner_ids: owners
                .iter()
                .enumerate()
                .map(|(index, owner)| (owner.to_bytes(), index as u32 + 1))
                .collect(),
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
        self.capture.finalize()?;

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
        // Conservative supported-input fence across full + incremental archives:
        // bm has no native whole-slot replacement/remapping. Generated incremental
        // storages use slots above the base. Never merge overlapping storage slots.
        anyhow::ensure!(
            self.storage_slots.insert(slot),
            "duplicate storage slot {slot} across snapshot inputs"
        );
        // Land the append-vec verbatim; its `av_index` indexes the registry.
        let filename = format!("{slot}.{av_id}");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.accounts_dir.join(&filename))
            .and_then(|mut file| file.write_all(buf))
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

            let data_len_usize: usize = data_len
                .try_into()
                .map_err(|_| anyhow::anyhow!("av {slot}.{av_id}: data_len exceeds usize"))?;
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
            let owner = bytes::read_pubkey(buf, off + OWNER_OFFSET)
                .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short owner"))?;
            let row = Row {
                pubkey,
                av_index,
                owner_id: self.owner_ids.get(&owner).copied().unwrap_or(0),
                offset: off as u64,
                sort_slot: slot,
                sort_av_id: av_id,
                lamports,
            };
            self.rows[shard]
                .write_all(bytemuck::bytes_of(&row))
                .with_context(|| format!("write row shard {shard}"))?;

            // Include stale and zero-lamport versions. Dedup belongs to the
            // loader because the full and incremental archives share this
            // sequential scatter.
            if owner == self.stake_owner {
                let rent_epoch = bytes::read_u64_le(buf, off + RENT_EPOCH_OFFSET)
                    .ok_or_else(|| anyhow::anyhow!("av {slot}.{av_id}: short rent_epoch"))?;
                let executable = buf[off + EXECUTABLE_OFFSET] != 0;
                let data_start = off + STORE_META_OVERHEAD;
                self.capture
                    .append(
                        pubkey,
                        slot,
                        av_id,
                        off as u64,
                        av_index,
                        lamports,
                        rent_epoch,
                        executable,
                        &buf[data_start..data_start + data_len_usize],
                    )
                    .with_context(|| format!("stake capture av {slot}.{av_id}"))?;
            }

            count += 1;
            off += stored_size;
        }

        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bm_store::IndexEntry;
    use solana_pubkey::Pubkey;

    fn push_av_record(
        buf: &mut Vec<u8>,
        pubkey: &[u8; 32],
        lamports: u64,
        owner: &[u8; 32],
        data: &[u8],
    ) -> u64 {
        let start = buf.len();
        buf.extend_from_slice(&0u64.to_le_bytes());
        buf.extend_from_slice(&(data.len() as u64).to_le_bytes());
        buf.extend_from_slice(pubkey);
        buf.extend_from_slice(&lamports.to_le_bytes());
        buf.extend_from_slice(&7u64.to_le_bytes());
        buf.extend_from_slice(owner);
        buf.push(0);
        buf.extend_from_slice(&[0u8; 7]);
        buf.extend_from_slice(&[0u8; 32]);
        buf.extend_from_slice(data);
        let aligned = bytes::u64_align(buf.len() - start);
        buf.resize(start + aligned, 0);
        start as u64
    }

    fn read_index_entry(db_dir: &Path, pubkey: &[u8; 32]) -> Option<IndexEntry> {
        let path = db_dir
            .join("base")
            .join(format!("shard_{:03}.idx", pubkey[0]));
        let bytes = fs::read(path).ok()?;
        bytes
            .as_chunks::<{ std::mem::size_of::<IndexEntry>() }>()
            .0
            .iter()
            .map(|chunk| bytemuck::pod_read_unaligned::<IndexEntry>(chunk))
            .find(|entry| &entry.pubkey == pubkey)
    }

    #[test]
    fn landing_never_overwrites_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let accounts = dir.path().join("accounts");
        let mut store = Store::init(&dir.path().join("rows"), &accounts, dir.path(), &[]).unwrap();
        fs::write(accounts.join("5.0"), b"original").unwrap();
        assert!(store.consume_av(5, 0, b"replacement").is_err());
        assert_eq!(fs::read(accounts.join("5.0")).unwrap(), b"original");
        assert!(store.registry.is_empty());
    }

    #[test]
    fn captured_winner_locations_match_merged_base_index() {
        let dir = tempfile::tempdir().unwrap();
        let rows_dir = dir.path().join("rows");
        let db_dir = dir.path().join("db");
        let accounts_dir = db_dir.join("accounts");

        let stake_owner = solana_sdk_ids::stake::id().to_bytes();
        let non_stake_owner = [8u8; 32];
        let pubkey = |tag: u8| {
            let mut pubkey = [0u8; 32];
            pubkey[0] = tag;
            pubkey[31] = tag;
            pubkey
        };
        let (a, b, duplicate, closed, non_stake, transition) = (
            pubkey(1),
            pubkey(2),
            pubkey(3),
            pubkey(4),
            pubkey(5),
            pubkey(6),
        );

        let mut av0 = Vec::new();
        push_av_record(&mut av0, &a, 100, &stake_owner, b"a-old");
        let b_offset = push_av_record(&mut av0, &b, 200, &stake_owner, b"b");
        push_av_record(&mut av0, &non_stake, 300, &non_stake_owner, b"other");
        push_av_record(&mut av0, &closed, 400, &stake_owner, b"live");
        push_av_record(&mut av0, &transition, 600, &stake_owner, b"old-owner");
        av0.resize(av0.len() + 512, 0);

        let mut av1 = Vec::new();
        let a_offset = push_av_record(&mut av1, &a, 150, &stake_owner, b"a-new");
        push_av_record(&mut av1, &duplicate, 500, &stake_owner, b"first");
        let duplicate_offset = push_av_record(&mut av1, &duplicate, 501, &stake_owner, b"second");
        push_av_record(&mut av1, &closed, 0, &stake_owner, b"");
        push_av_record(&mut av1, &transition, 601, &non_stake_owner, b"new-owner");

        let (tx, rx) = crossbeam_channel::bounded::<(Slot, u64, Vec<u8>)>(4);
        let owners = [
            Pubkey::new_from_array(stake_owner),
            Pubkey::new_from_array(non_stake_owner),
            Pubkey::new_from_array([9u8; 32]),
        ];
        let mut owners = owners.to_vec();
        owners.sort_unstable();
        let scatter = Store::init(&rows_dir, &accounts_dir, &db_dir, &owners).unwrap();
        tx.send((10, 0, av0)).unwrap();
        tx.send((11, 1, av1)).unwrap();
        drop(tx);
        let (total, registry) = scatter.run(rx).unwrap();
        assert_eq!(total, 10);
        crate::merge::finalize(&rows_dir, &db_dir, &owners, 11).unwrap();
        bm_store::write_base_registry(&db_dir, &registry).unwrap();
        bm_store::write_bootstrap_meta(&db_dir, 11).unwrap();

        let winners = crate::stake_capture::load(&db_dir)
            .unwrap()
            .expect("scatter finalized capture");
        let mut captured: Vec<[u8; 32]> = winners.keys().map(Pubkey::to_bytes).collect();
        captured.sort();
        assert_eq!(captured, vec![a, b, duplicate, closed, transition]);
        assert!(!winners.contains_key(&Pubkey::new_from_array(non_stake)));

        for (key, expected_location, expected_data) in [
            (a, (1, a_offset), b"a-new".as_slice()),
            (b, (0, b_offset), b"b".as_slice()),
            (duplicate, (1, duplicate_offset), b"second".as_slice()),
        ] {
            let winner = &winners[&Pubkey::new_from_array(key)];
            let index = read_index_entry(&db_dir, &key).expect("live winner indexed");
            assert_eq!((winner.av_index, winner.offset), expected_location);
            assert_eq!(
                (winner.av_index, winner.offset),
                (index.av_index, index.offset)
            );
            assert_eq!(winner.data, expected_data);
        }

        let closed_winner = &winners[&Pubkey::new_from_array(closed)];
        assert_eq!(closed_winner.lamports, 0);
        assert!(read_index_entry(&db_dir, &closed).is_none());

        let store = bm_store::AccountsStore::open(&db_dir, &owners).unwrap();
        let kept = store.converge_owner_indexes(&owners).unwrap();
        assert!(
            kept.owners
                .iter()
                .all(|report| { report.disposition == bm_store::OwnerIndexDisposition::Kept })
        );
        let custom_owner = Pubkey::new_from_array(non_stake_owner);
        let extracted: Vec<Pubkey> = store
            .indexed_accounts_by_owner(&custom_owner)
            .unwrap()
            .into_iter()
            .map(|(pubkey, _)| pubkey)
            .collect();
        let mut expected = vec![
            Pubkey::new_from_array(non_stake),
            Pubkey::new_from_array(transition),
        ];
        expected.sort_unstable();
        assert_eq!(extracted, expected, "winner owner and ordering must match");
        let stake_accounts: Vec<Pubkey> = store
            .indexed_accounts_by_owner(&Pubkey::new_from_array(stake_owner))
            .unwrap()
            .into_iter()
            .map(|(pubkey, _)| pubkey)
            .collect();
        assert!(!stake_accounts.contains(&Pubkey::new_from_array(transition)));
        assert!(!stake_accounts.contains(&Pubkey::new_from_array(closed)));
        assert!(
            store
                .indexed_accounts_by_owner(&Pubkey::new_from_array([9u8; 32]))
                .unwrap()
                .is_empty(),
            "zero-match owners still get a valid empty index"
        );

        for entry in fs::read_dir(db_dir.join("owner_index")).unwrap() {
            fs::remove_file(entry.unwrap().path()).unwrap();
        }
        let rebuilt = store.converge_owner_indexes(&owners).unwrap();
        assert!(
            rebuilt
                .owners
                .iter()
                .all(|report| { report.disposition == bm_store::OwnerIndexDisposition::Built })
        );
        let fallback: Vec<Pubkey> = store
            .indexed_accounts_by_owner(&custom_owner)
            .unwrap()
            .into_iter()
            .map(|(pubkey, _)| pubkey)
            .collect();
        assert_eq!(fallback, extracted, "extraction and fallback must agree");
    }
}
