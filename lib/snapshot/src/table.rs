//! Cold-tier snapshot view: a bounded-FD `Pubkey → AccountSharedData`
//! lookup over the extracted snapshot's append-vec files.
//!
//! Build phase walks `accounts/<slot>.<id>`, opens each file via rayon, and
//! runs `scan_accounts_without_data` to harvest (pubkey, owner, offset);
//! the `AppendVec` is dropped at the closure's end so peak FD usage during
//! build is bounded by the rayon pool, not the file count. Per-file scans
//! are then reduced into a `winners` map keyed by pubkey — for every
//! pubkey we keep only the entry with the highest `(slot, id, offset)`
//! triple (matches agave's snapshot loader's last-write-wins on
//! duplicates; offset is the within-file tiebreaker for the
//! flush-dedup-regression case) and drop the rest. No sort needed:
//! par_iter has no inherent execution order, and the explicit max-keyed
//! reduce makes the intent clearer than sort + blind-insert.
//!
//! From `winners` we materialize `entries: Vec<(file_id, offset)>` plus
//! two indexes — `pk_index` (pubkey → entry id) and `owner_index` (owner
//! → list of entry ids). The u32 indirection saves ~12B per entry vs.
//! storing the locator inline in both maps (the 32B `Pubkey` keys still
//! dominate, but on a 500M-account snapshot every byte counts). Because
//! `owner_index` is built from winners only, it has zero stale entries —
//! `scan_by_owner` is a pure walk, no cross-check.
//!
//! Serve phase keeps `AppendVec`s behind an LRU so total open FDs stay
//! bounded regardless of how many distinct files the workload touches.
//! The cache starts empty after `build` returns and populates on
//! `get` / `scan_by_owner` requests.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::ffi::OsStr;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::Context;
use lru::LruCache;
use rayon::ThreadPoolBuilder;
use rayon::iter::{IntoParallelRefIterator, ParallelIterator};
use solana_account::AccountSharedData;
use solana_accounts_db::accounts_file::StorageAccess;
use solana_accounts_db::append_vec::AppendVec;
use solana_clock::Slot;
use solana_pubkey::Pubkey;

pub struct SnapshotTable {
    /// `(path, file_size)` per append-vec. Index in this Vec is the
    /// canonical `file_id: u32` used by every other field.
    paths: Vec<(PathBuf, usize)>,
    /// Flat locator table. Both indexes hold u32 keys into this Vec.
    /// One entry per winning pubkey — older duplicates are dropped during
    /// build and never reach this Vec.
    entries: Vec<(u32, usize)>,
    /// pubkey → entries[i]. One entry per pubkey, pointing at the
    /// highest-`(slot, id)` append-vec that wrote it.
    pk_index: HashMap<Pubkey, u32>,
    /// owner → entries[i]. Built from winners only, so every entry here
    /// is the current view for its pubkey. No stale-filter needed at
    /// scan time.
    owner_index: HashMap<Pubkey, Vec<u32>>,
    /// Open-AppendVec LRU keyed by file_id. Constructed empty; populates
    /// on demand. Cap is the `max_open_appendvecs` argument to `build`.
    cache: Mutex<LruCache<u32, Arc<AppendVec>>>,
    bank_slot: Slot,
}

/// View handed to [`SnapshotTable::scan_by_owner`] callbacks. Borrows the
/// AppendVec read buffer for the duration of the call — no clone, no
/// allocation when the caller doesn't materialize `data`.
pub struct ScanAccount<'a> {
    pub pubkey: &'a Pubkey,
    pub lamports: u64,
    pub owner: &'a Pubkey,
    pub executable: bool,
    pub rent_epoch: u64,
    pub data: Option<&'a [u8]>,
}

impl SnapshotTable {
    /// Build the table from an extracted `accounts/` directory.
    ///
    /// `bank_slot` is provided by the caller (it lives under
    /// `snapshots/<slot>/` and is discovered by `unpack::find_bank_slot`).
    /// `max_open_appendvecs` bounds the LRU of simultaneously-open
    /// AppendVecs at serve time — pick it below `ulimit -n` with safety
    /// margin.
    pub(super) fn build(
        accounts_dir: &Path,
        bank_slot: Slot,
        max_open_appendvecs: NonZeroUsize,
    ) -> anyhow::Result<SnapshotTable> {
        // Walk accounts/<slot>.<id>. file_id is the position in `paths`
        // (and the parallel `file_slot_ids`), assigned in directory-read
        // order — no sort. Last-write-wins is enforced explicitly during
        // the reduce below by max-keying on (slot, id).
        let listing: Vec<(Slot, u64, PathBuf, usize)> = fs::read_dir(accounts_dir)
            .with_context(|| format!("read_dir {}", accounts_dir.display()))?
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                if !path.is_file() {
                    return None;
                }
                let name = path.file_name().and_then(OsStr::to_str)?;
                let mut parts = name.split('.');
                let slot = parts.next()?.parse::<Slot>().ok()?;
                let id = parts.next()?.parse::<u64>().ok()?;
                let size = path.metadata().ok()?.len() as usize;
                Some((slot, id, path, size))
            })
            .collect();

        anyhow::ensure!(
            !listing.is_empty(),
            "no append-vec files under {}",
            accounts_dir.display(),
        );

        // Split listing: paths is what we keep on the table for serve-time
        // reopens; file_slot_ids is build-local, used only to compare
        // duplicate pubkeys during the reduce.
        let mut paths: Vec<(PathBuf, usize)> = Vec::with_capacity(listing.len());
        let mut file_slot_ids: Vec<(Slot, u64)> = Vec::with_capacity(listing.len());
        for (slot, id, path, size) in listing {
            paths.push((path, size));
            file_slot_ids.push((slot, id));
        }

        tracing::info!(append_vecs = paths.len(), bank_slot, "scanning append vecs",);

        // Open + scan + drop per closure. Peak FD usage during build is
        // bounded by the pool's thread count, not by `paths.len()`. Dedicated
        // pool so the workers carry a recognizable thread name instead of
        // rayon's default `rayon-N` (the global pool would also mix with any
        // other rayon user in the process).
        let scan_pool = ThreadPoolBuilder::new()
            .thread_name(|i| format!("bm-snap-scan-{i:02}"))
            .build()
            .context("build snap scan thread pool")?;
        let scanned: Vec<Vec<(Pubkey, Pubkey, usize)>> = scan_pool.install(|| {
            paths
                .par_iter()
                .map(
                    |(path, size)| -> anyhow::Result<Vec<(Pubkey, Pubkey, usize)>> {
                        let (av, num_accounts) =
                            AppendVec::new_from_file(path, *size, StorageAccess::File)
                                .with_context(|| format!("open append_vec {}", path.display()))?;
                        let mut acc = Vec::with_capacity(num_accounts);
                        av.scan_accounts_without_data(|offset, info| {
                            acc.push((*info.pubkey, *info.owner, offset));
                        })
                        .with_context(|| format!("scan append_vec {}", path.display()))?;
                        Ok(acc)
                    },
                )
                .collect::<anyhow::Result<Vec<_>>>()
        })?;

        // Reduce per-file scans into one entry per pubkey: keep only the
        // record from the highest `(slot, id, offset)` triple. Drops every
        // older duplicate before it reaches `entries` / `owner_index`.
        // `(slot, id)` disambiguates across files (matches agave's snapshot
        // loader's last-write-wins on duplicates); `offset` is the within-
        // file tiebreaker. Agave's flush-time dedup is *supposed* to prevent
        // two writes to the same pubkey landing in one append-vec, but the
        // explicit offset compare costs nothing and keeps us correct if that
        // invariant ever regresses.
        //
        // We don't filter zero-lamport (tombstone) entries here:
        // `AppendVec::new_from_file` validates the file on open and
        // `scan_accounts_without_data` only yields well-formed stored
        // accounts, so anything reaching us is a real record per the
        // snapshot's own state. Callers that `get` a closed account will
        // see 0 lamports — that's the truthful answer.
        //
        // Value layout: (slot, id, owner, file_id, offset).
        type Winner = (Slot, u64, Pubkey, u32, usize);
        let total_scanned: usize = scanned.iter().map(Vec::len).sum();
        let mut winners: HashMap<Pubkey, Winner> = HashMap::with_capacity(total_scanned);
        for (file_id_usize, per_file) in scanned.into_iter().enumerate() {
            let file_id = file_id_usize as u32;
            let (slot, id) = file_slot_ids[file_id_usize];
            for (pubkey, owner, offset) in per_file {
                match winners.entry(pubkey) {
                    Entry::Occupied(mut e) => {
                        let cur = e.get();
                        if (cur.0, cur.1, cur.4) < (slot, id, offset) {
                            e.insert((slot, id, owner, file_id, offset));
                        }
                    }
                    Entry::Vacant(e) => {
                        e.insert((slot, id, owner, file_id, offset));
                    }
                }
            }
        }

        // Materialize the final structures. Drop slot/id from the winners
        // payload — they're only needed for the reduce above.
        let mut entries: Vec<(u32, usize)> = Vec::with_capacity(winners.len());
        let mut pk_index: HashMap<Pubkey, u32> = HashMap::with_capacity(winners.len());
        let mut owner_index: HashMap<Pubkey, Vec<u32>> = HashMap::new();
        for (pubkey, (_slot, _id, owner, file_id, offset)) in winners {
            let entry_id = entries.len() as u32;
            entries.push((file_id, offset));
            pk_index.insert(pubkey, entry_id);
            owner_index.entry(owner).or_default().push(entry_id);
        }

        tracing::info!(
            files = paths.len(),
            entries = entries.len(),
            unique_pubkeys = pk_index.len(),
            owners = owner_index.len(),
            "snapshot index built",
        );

        Ok(SnapshotTable {
            paths,
            entries,
            pk_index,
            owner_index,
            cache: Mutex::new(LruCache::new(max_open_appendvecs)),
            bank_slot,
        })
    }

    pub fn bank_slot(&self) -> Slot {
        self.bank_slot
    }

    pub fn len(&self) -> usize {
        self.pk_index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pk_index.is_empty()
    }

    pub fn contains(&self, pubkey: &Pubkey) -> bool {
        self.pk_index.contains_key(pubkey)
    }

    pub fn get(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        let entry_id = *self.pk_index.get(pubkey)?;
        let (file_id, offset) = self.entries[entry_id as usize];
        let av = self.open(file_id).ok()?;
        av.get_stored_account_callback(offset, |stored| {
            AccountSharedData::create_from_existing_shared_data(
                stored.lamports,
                Arc::new(stored.data.to_vec()),
                *stored.owner,
                stored.executable,
                stored.rent_epoch,
            )
        })
    }

    /// Walk every account currently owned by `owner` and invoke `f` on
    /// each. Callback returns `false` to stop early. Returns the count
    /// actually emitted. `owner_index` is built from winners only, so no
    /// stale filtering is needed here.
    pub fn scan_by_owner<F>(&self, owner: &Pubkey, mut f: F) -> u64
    where
        F: FnMut(ScanAccount<'_>) -> bool,
    {
        let Some(entry_ids) = self.owner_index.get(owner) else {
            return 0;
        };

        let mut emitted: u64 = 0;
        let mut keep_going = true;
        for &entry_id in entry_ids {
            if !keep_going {
                break;
            }
            let (file_id, offset) = self.entries[entry_id as usize];
            let Ok(av) = self.open(file_id) else {
                continue;
            };
            av.get_stored_account_callback(offset, |stored| {
                let view = ScanAccount {
                    pubkey: stored.pubkey,
                    lamports: stored.lamports,
                    owner: stored.owner,
                    executable: stored.executable,
                    rent_epoch: stored.rent_epoch,
                    data: Some(stored.data),
                };
                emitted += 1;
                if !f(view) {
                    keep_going = false;
                }
            });
        }
        emitted
    }

    /// LRU-cached AppendVec open. Lock is released across the
    /// `new_from_file` call (multi-ms `sanitize_layout_and_length`
    /// would otherwise serialize unrelated readers). A race where two
    /// threads open the same file is benign — one Arc gets cached,
    /// the other is dropped.
    fn open(&self, file_id: u32) -> anyhow::Result<Arc<AppendVec>> {
        if let Some(av) = self.cache.lock().unwrap().get(&file_id).cloned() {
            return Ok(av);
        }

        let (path, size) = &self.paths[file_id as usize];
        let (av, _) = AppendVec::new_from_file(path, *size, StorageAccess::File)
            .with_context(|| format!("reopen append_vec {}", path.display()))?;
        let av = Arc::new(av);

        let mut cache = self.cache.lock().unwrap();
        if let Some(existing) = cache.get(&file_id).cloned() {
            Ok(existing)
        } else {
            cache.put(file_id, av.clone());
            Ok(av)
        }
    }
}
