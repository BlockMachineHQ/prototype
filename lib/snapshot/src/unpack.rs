//! Snapshot extraction. Walks the zstd/tar stream once, slurps every
//! `accounts/<slot>.<id>` entry into a `Vec<u8>` and ships it to the
//! caller for ingest. Every other entry is ignored — the new columnar
//! store is the only artifact we keep, so non-AV files / dirs / symlinks
//! / hardlinks never touch disk.
//!
//! The bank slot is derived from the tar paths themselves: we track the
//! max `<slot>` seen in `snapshots/<slot>/...` entries and return it.
//! No on-disk `snapshots/<slot>/` is required downstream.

use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;
use std::time::Instant;

use crossbeam_channel::Sender;
use solana_clock::Slot;
use tar::EntryType;

const LOG_EVERY_BYTES: u64 = 512 * 1024 * 1024;
const LOG_EVERY_FILES: u64 = 500;

/// Walk the archive once, slurp each AV entry, ship `(slot, av_id, bytes)`
/// over `sink`. Returns the bank slot — the max `<slot>` seen in
/// `snapshots/<slot>/...` tar paths.
pub(super) fn unpack_archive(
    archive_path: &Path,
    sink: Sender<(Slot, u64, Vec<u8>)>,
) -> anyhow::Result<Slot> {
    let mut archive = {
        let f = File::open(archive_path)?;
        let buf = BufReader::with_capacity(8 * 1024 * 1024, f);
        let zstd = zstd::stream::read::Decoder::new(buf)?;
        tar::Archive::new(zstd)
    };

    let start = Instant::now();
    let mut bank_slot: Option<Slot> = None;
    let mut bytes_extracted: u64 = 0;
    let mut files_extracted: u64 = 0;
    let mut bytes_since_log: u64 = 0;
    let mut files_since_log: u64 = 0;

    for entry_res in archive.entries()? {
        let mut entry = entry_res?;

        let (etype, size) = {
            let header = entry.header();
            (header.entry_type(), header.size().unwrap_or(0))
        };

        let path = entry.path()?.into_owned();

        if let Some(slot) = parse_snapshot_slot(&path) {
            bank_slot = Some(bank_slot.map_or(slot, |m| m.max(slot)));
        }

        if !matches!(etype, EntryType::Regular | EntryType::Continuous) {
            continue;
        }
        let Some((slot, id)) = parse_av_path(&path) else {
            continue;
        };

        let mut bytes = Vec::with_capacity(size as usize);
        entry.read_to_end(&mut bytes)?;

        sink.send((slot, id, bytes))
            .map_err(|_| anyhow::anyhow!("extract sink closed"))?;

        bytes_extracted += size;
        bytes_since_log += size;
        files_extracted += 1;
        files_since_log += 1;

        if bytes_since_log >= LOG_EVERY_BYTES || files_since_log >= LOG_EVERY_FILES {
            let secs = start.elapsed().as_secs().max(1);
            tracing::info!(
                files = files_extracted,
                mb = bytes_extracted / (1024 * 1024),
                mb_per_s = bytes_extracted / (1024 * 1024) / secs,
                "extracting",
            );
            bytes_since_log = 0;
            files_since_log = 0;
        }
    }

    let secs = start.elapsed().as_secs().max(1);
    tracing::info!(
        files = files_extracted,
        mb = bytes_extracted / (1024 * 1024),
        mb_per_s = bytes_extracted / (1024 * 1024) / secs,
        elapsed_s = secs,
        "extract done",
    );

    bank_slot.ok_or_else(|| anyhow::anyhow!("no snapshots/<slot>/ entry found in archive"))
}

/// `Some((slot, id))` iff `path` is `accounts/<slot>.<id>` with no deeper
/// components. `accounts_hardlinks/...`, nested paths, and other detritus
/// return `None`.
fn parse_av_path(path: &Path) -> Option<(Slot, u64)> {
    let mut comps = path.components();
    let first = comps.next()?;
    if first.as_os_str() != "accounts" {
        return None;
    }
    let second = comps.next()?;
    if comps.next().is_some() {
        return None;
    }
    let name = second.as_os_str().to_str()?;
    let mut parts = name.split('.');
    let slot = parts.next()?.parse::<Slot>().ok()?;
    let id = parts.next()?.parse::<u64>().ok()?;
    Some((slot, id))
}

/// `Some(slot)` iff `path` begins with `snapshots/<slot>/...`.
fn parse_snapshot_slot(path: &Path) -> Option<Slot> {
    let mut comps = path.components();
    if comps.next()?.as_os_str() != "snapshots" {
        return None;
    }
    comps.next()?.as_os_str().to_str()?.parse().ok()
}
