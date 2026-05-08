//! Cold-tier snapshot view: an mmap-backed `Pubkey → AccountSharedData`
//! lookup over the extracted snapshot's append-vec files.
//!
//! Built once during `unpack`; queried by replay when an account is missing
//! from the in-memory hot store. The table owns the `AppendVec` mmaps for
//! the lifetime of the process — drop it and the underlying files unmap.
//!
//! Index entry is 12 bytes (file_id + offset) plus the 32-byte pubkey key.
//! Mainnet (~500M accounts) is ~22 GB of index plus HashMap overhead. Account
//! data stays on disk; the OS page cache handles the working set, so RAM
//! resident scales with what replay actually touches, not snapshot size.
//!
//! Slot-ascending file ordering plus blind `HashMap::insert` gives
//! highest-(slot, write_version) wins per pubkey for free. That matches what
//! agave's snapshot loader does on duplicate pubkeys across append-vecs.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use solana_account::AccountSharedData;
use solana_accounts_db::accounts_file::StorageAccess;
use solana_accounts_db::append_vec::AppendVec;
use solana_clock::Slot;
use solana_pubkey::Pubkey;

pub struct SnapshotTable {
    files: Vec<AppendVec>,
    index: HashMap<Pubkey, (u32, usize)>,
    bank_slot: Slot,
}

/// View handed to [`SnapshotTable::scan_by_owner`] callbacks. Borrows the
/// AppendVec mmap for the duration of the call — no clone, no allocation
/// when `include_data == false`.
pub struct ScanAccount<'a> {
    pub pubkey: &'a Pubkey,
    pub lamports: u64,
    pub owner: &'a Pubkey,
    pub executable: bool,
    pub rent_epoch: u64,
    /// `None` when the caller asked for no body (data wasn't read).
    pub data: Option<&'a [u8]>,
}

impl SnapshotTable {
    pub fn bank_slot(&self) -> Slot {
        self.bank_slot
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn contains(&self, pubkey: &Pubkey) -> bool {
        self.index.contains_key(pubkey)
    }

    pub fn get(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        let (file_id, offset) = *self.index.get(pubkey)?;
        let av = &self.files[file_id as usize];
        let mut out = None;
        av.get_stored_account_callback(offset, |stored| {
            out = Some(AccountSharedData::create_from_existing_shared_data(
                stored.lamports,
                Arc::new(stored.data.to_vec()),
                *stored.owner,
                stored.executable,
                stored.rent_epoch,
            ));
        });
        out
    }

    /// Walk every account in the index (last-write-wins per pubkey) and
    /// invoke `f` on each whose owner matches `owner`. The callback can
    /// return `false` to stop early (used by the scan server to honour an
    /// optional client-side limit). Returns the number of records emitted.
    ///
    /// v0 cost: one HashMap iteration plus one mmap read per pubkey.
    /// Mainnet has ~500M accounts so this is multi-second; production
    /// should add an opt-in owner index in `build()` later. For desh
    /// bootstrap (stake + vote owners, both small total counts) the
    /// linear walk is acceptable.
    pub fn scan_by_owner<F>(&self, owner: &Pubkey, mut f: F) -> u64
    where
        F: FnMut(ScanAccount<'_>) -> bool,
    {
        let mut emitted: u64 = 0;
        let mut keep_going = true;
        for (pubkey, (file_id, offset)) in &self.index {
            if !keep_going {
                break;
            }
            let av = &self.files[*file_id as usize];
            av.get_stored_account_callback(*offset, |stored| {
                if stored.owner != owner {
                    return;
                }
                let view = ScanAccount {
                    pubkey,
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
}

pub(super) fn build(accounts_dir: &Path, bank_slot: Slot) -> anyhow::Result<SnapshotTable> {
    let mut files: Vec<(Slot, PathBuf)> = Vec::new();

    for entry in fs::read_dir(accounts_dir)? {
        let path = entry?.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(slot) = name.split('.').next().and_then(|s| s.parse::<Slot>().ok()) else {
            continue;
        };
        files.push((slot, path));
    }

    files.sort_by_key(|(slot, _)| *slot);

    let mut append_vecs: Vec<AppendVec> = Vec::with_capacity(files.len());
    let mut index: HashMap<Pubkey, (u32, usize)> = HashMap::new();

    for (_slot, path) in files {
        let file_size = path.metadata()?.len() as usize;
        let (av, _num_accounts) =
            AppendVec::new_from_file(path, file_size, StorageAccess::File)?;
        let file_id = append_vecs.len() as u32;

        av.scan_accounts_without_data(|offset, _meta_no_data| {
            av.get_stored_account_callback(offset, |stored| {
                index.insert(*stored.pubkey, (file_id, offset));
            });
        })?;

        append_vecs.push(av);
    }

    Ok(SnapshotTable {
        files: append_vecs,
        index,
        bank_slot,
    })
}
