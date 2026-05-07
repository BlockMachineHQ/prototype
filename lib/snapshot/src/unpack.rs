//! Snapshot extraction + bank-slot discovery. Account indexing lives in
//! `table.rs`; this module is just the tar/zstd surface.
//!
//! 1. Extract `.tar.zst` into a working dir (raw `tar` + `zstd` — we bypass
//!    `agave-snapshots::hardened_unpack` for v0 simplicity).
//! 2. Find the bank slot from the `snapshots/<slot>/` directory.

use std::fs;
use std::io::BufReader;
use std::path::Path;

use solana_clock::Slot;

pub(super) fn extract_archive(archive_path: &Path, extract_dir: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(extract_dir)?;
    let f = fs::File::open(archive_path)?;
    let buf = BufReader::new(f);
    let zstd = zstd::stream::read::Decoder::new(buf)?;
    let mut archive = tar::Archive::new(zstd);
    archive.unpack(extract_dir)?;
    Ok(())
}

pub(super) fn find_bank_slot(extract_dir: &Path) -> anyhow::Result<Slot> {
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

    max_slot.ok_or_else(|| anyhow::anyhow!("no slot dir found in {}", snapshots_dir.display()))
}
