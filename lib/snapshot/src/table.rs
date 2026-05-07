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
