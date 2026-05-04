//! SVM-direct snapshot loader (MS2). Replaces the M1b path through
//! `bank_forks_utils::try_load_bank_forks_from_snapshot`.
//!
//! Flow:
//! 1. Extract `.tar.zst` archive into a working dir (raw `tar` + `zstd` —
//!    we bypass `agave-snapshots::hardened_unpack` for v0 simplicity).
//! 2. Find the bank slot from the `snapshots/<slot>/` directory.
//! 3. Walk `accounts/<slot>.<id>` files in slot-ascending order, parse each
//!    via `solana-accounts-db::accounts_file::AccountsFile` (gated behind
//!    `dev-context-only-utils` — required for `new_from_file`), upsert each
//!    stored account into `state::store::AccountStore`. Slot-ascending order
//!    means later writes overwrite earlier ones in the HashMap.

use std::fs;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use solana_account::AccountSharedData;
use solana_accounts_db::accounts_file::{AccountsFile, StorageAccess};
use solana_clock::Slot;

use crate::state::store::AccountStore;

type AnyError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug)]
pub struct SnapshotMeta {
    pub slot: Slot,
    pub accounts_loaded: usize,
}

pub fn load_full_snapshot(
    archive_path: &Path,
    extract_dir: &Path,
    store: &AccountStore,
) -> Result<SnapshotMeta, AnyError> {
    load_archive(archive_path, extract_dir, store)
}

/// Apply an incremental archive on top of an already-loaded full. Same wire
/// format (snapshots/<slot>/ + accounts/<slot>.<id>) as a full, but the
/// account files only cover slots above the full's base — `AccountStore::upsert`
/// is keyed by pubkey with last-write-wins, and the incremental's slots are
/// strictly higher than the full's, so simply replaying the upserts produces
/// the correct merged state. Use a separate `extract_dir` from the full's so
/// `find_bank_slot` resolves to the incremental's tip slot, not the full's.
pub fn load_incremental_snapshot(
    archive_path: &Path,
    extract_dir: &Path,
    store: &AccountStore,
) -> Result<SnapshotMeta, AnyError> {
    load_archive(archive_path, extract_dir, store)
}

fn load_archive(
    archive_path: &Path,
    extract_dir: &Path,
    store: &AccountStore,
) -> Result<SnapshotMeta, AnyError> {
    tracing::info!(
        archive = %archive_path.display(),
        dest = %extract_dir.display(),
        "extracting snapshot",
    );
    extract_archive(archive_path, extract_dir)?;

    let slot = find_bank_slot(extract_dir)?;
    tracing::info!(bank_slot = slot, "snapshot bank slot identified");

    let accounts_dir = extract_dir.join("accounts");
    let accounts_loaded = load_accounts_dir(&accounts_dir, store)?;

    Ok(SnapshotMeta {
        slot,
        accounts_loaded,
    })
}

fn extract_archive(archive_path: &Path, extract_dir: &Path) -> Result<(), AnyError> {
    fs::create_dir_all(extract_dir)?;
    let f = fs::File::open(archive_path)?;
    let buf = BufReader::new(f);
    let zstd = zstd::stream::read::Decoder::new(buf)?;
    let mut archive = tar::Archive::new(zstd);
    archive.unpack(extract_dir)?;
    Ok(())
}

fn find_bank_slot(extract_dir: &Path) -> Result<Slot, AnyError> {
    let snapshots_dir = extract_dir.join("snapshots");
    let mut max_slot: Option<Slot> = None;
    for entry in fs::read_dir(&snapshots_dir)? {
        let path = entry?.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Ok(slot) = name.parse::<Slot>() {
            max_slot = Some(max_slot.map_or(slot, |m| m.max(slot)));
        }
    }
    max_slot.ok_or_else(|| {
        format!("no slot dir found in {}", snapshots_dir.display()).into()
    })
}

fn load_accounts_dir(accounts_dir: &Path, store: &AccountStore) -> Result<usize, AnyError> {
    // Collect (slot, path) so we can process in slot-ascending order: later
    // writes overwrite earlier ones in the HashMap.
    let mut files: Vec<(Slot, PathBuf)> = Vec::new();
    for entry in fs::read_dir(accounts_dir)? {
        let path = entry?.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(slot) = parse_slot_from_filename(name) else {
            continue;
        };
        files.push((slot, path));
    }
    files.sort_by_key(|(slot, _)| *slot);

    let write_version_counter = AtomicU64::new(0);
    let mut total = 0;
    for (slot, path) in files {
        let file_size = path.metadata()?.len() as usize;
        let (file, _num_accounts) = AccountsFile::new_from_file(&path, file_size, StorageAccess::File)?;

        file.scan_accounts_without_data(|offset, _meta_no_data| {
            let _ = file.get_stored_account_callback(offset, |stored| {
                let pubkey = *stored.pubkey;
                let account = AccountSharedData::create_from_existing_shared_data(
                    stored.lamports,
                    Arc::new(stored.data.to_vec()),
                    *stored.owner,
                    stored.executable,
                    stored.rent_epoch,
                );
                let wv = write_version_counter.fetch_add(1, Ordering::Relaxed);
                store.upsert(pubkey, account, slot, wv);
            });
            total += 1;
        })?;
    }
    Ok(total)
}

fn parse_slot_from_filename(name: &str) -> Option<Slot> {
    name.split('.').next().and_then(|s| s.parse::<Slot>().ok())
}
