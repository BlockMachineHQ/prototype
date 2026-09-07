//! Snapshot extraction. Walks the zstd/tar stream once, slurps every
//! `accounts/<slot>.<id>` entry into a `Vec<u8>` and ships it to the
//! caller for ingest. The bank manifest and `snapshots/status_cache` are
//! captured inline; other files / dirs / symlinks / hardlinks never touch disk.
//!
//! The bank slot is derived from the tar paths themselves: we track the
//! max `<slot>` seen in `snapshots/<slot>/...` entries and return it.
//! No on-disk `snapshots/<slot>/` is required downstream.
//!
//! The walk reads from any `Read` source: a `File` for the local-archive
//! path, or a live HTTP body for the streaming download path (decode
//! overlaps the download, and the compressed archive never lands). The
//! `snapshots/<slot>/<slot>` bank manifest is captured INLINE during this
//! single pass — agave writes it before the `accounts/` section
//! (`snapshots/src/archive.rs:105`), so a separate re-decode just to read
//! the manifest would decode-discard the entire (huge) accounts section a
//! second time over the non-seekable zstd stream.

use std::io::{BufReader, Read};
use std::sync::Arc;
use std::time::Instant;

use crossbeam_channel::Sender;
use solana_clock::Slot;
use tar::EntryType;

use crate::manifest::parse_manifest_path;

const LOG_EVERY_BYTES: u64 = 512 * 1024 * 1024;
const LOG_EVERY_FILES: u64 = 500;
/// Cap on the `Vec::with_capacity` pre-reservation for a single tar entry.
/// The claimed `size` comes from the REMOTE peer's tar header — a hostile or
/// corrupt value must not abort the process on allocation (the retry machinery
/// exists to fail over to the next peer). Honest entries (append-vecs ≤ tens
/// of MB, bank manifests ≤ a few hundred MB) stay under it, so the no-realloc
/// behavior is unchanged; `read_to_end` grows as needed past the hint.
const MAX_ENTRY_PREALLOC: u64 = 512 * 1024 * 1024;

/// What a single archive walk yields beyond the scattered append-vec rows:
/// the bank slot (max `snapshots/<slot>/`) and the raw bytes of the
/// single bank manifest and status-cache input captured inline.
pub(super) struct UnpackOutput {
    pub bank_slot: Slot,
    /// The single `snapshots/<slot>/<slot>` entry seen. `None` only if
    /// the archive carried no manifest.
    pub manifest: Option<crate::CapturedManifest>,
    /// Exactly snapshots/status_cache, paired with this archive's manifest.
    pub status_cache: Option<Vec<u8>>,
}

/// Walk the archive once over `reader`, slurp each AV entry, ship
/// `(slot, av_id, bytes)` over `sink`, and capture the bank manifest inline.
/// `reader` supplies the raw `.tar.zst` bytes (file or live download); we wrap
/// it in the zstd decoder here.
///
/// `manifest_tx`: mid-stream manifest hook. The manifest sits BEFORE the huge
/// `accounts/` section in the tar (agave `snapshots/src/archive.rs:105`), so a
/// capture here fires minutes into a network stream, hours before the walk
/// finishes — the spool bootstrap builds its leader schedule from it while the
/// download continues. `try_send` on purpose: a capacity-1 channel makes the
/// first capture win and later re-fires (peer retries, the incremental's
/// manifest) no-ops; a dropped receiver is not an error.
pub(super) fn unpack_archive<R: Read>(
    reader: R,
    sink: &Sender<(Slot, u64, Vec<u8>)>,
    manifest_tx: Option<&Sender<crate::CapturedManifest>>,
) -> anyhow::Result<UnpackOutput> {
    let mut archive = {
        let buf = BufReader::with_capacity(8 * 1024 * 1024, reader);
        let zstd = zstd::stream::read::Decoder::new(buf)?;
        tar::Archive::new(zstd)
    };

    let start = Instant::now();
    let mut bank_slot: Option<Slot> = None;
    let mut manifest: Option<crate::CapturedManifest> = None;
    let mut status_cache = None;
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
            anyhow::ensure!(
                path != std::path::Path::new("snapshots/status_cache"),
                "snapshot status_cache is not a regular file"
            );
            continue;
        }

        if path == std::path::Path::new("snapshots/status_cache") {
            anyhow::ensure!(
                status_cache.is_none(),
                "duplicate snapshots/status_cache entry"
            );
            let mut bytes = Vec::with_capacity(size.min(MAX_ENTRY_PREALLOC) as usize);
            entry.read_to_end(&mut bytes)?;
            status_cache = Some(bytes);
            continue;
        }

        // Inline manifest capture: exactly one per archive. The caller replaces
        // the full input bundle with the incremental bundle, without fallback.
        if let Some(manifest_slot) = parse_manifest_path(&path) {
            anyhow::ensure!(
                manifest.is_none(),
                "multiple bank manifests in one snapshot archive"
            );
            let mut bytes = Vec::with_capacity(size.min(MAX_ENTRY_PREALLOC) as usize);
            entry.read_to_end(&mut bytes)?;
            let bytes = Arc::new(bytes);
            if let Some(tx) = manifest_tx {
                let _ = tx.try_send((manifest_slot, Arc::clone(&bytes)));
            }
            manifest = Some((manifest_slot, bytes));
            continue;
        }

        let Some((slot, id)) = parse_av_path(&path) else {
            continue;
        };

        let mut bytes = Vec::with_capacity(size.min(MAX_ENTRY_PREALLOC) as usize);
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
            // Emit the interval delta so `rate(bm_extract_bytes_total)` tracks
            // live decode throughput (overlap with download).
            ::metrics::counter!(crate::metrics::EXTRACT_BYTES).increment(bytes_since_log);
            ::metrics::counter!(crate::metrics::EXTRACT_FILES).increment(files_since_log);
            bytes_since_log = 0;
            files_since_log = 0;
        }
    }

    // Flush the residual interval delta not yet counted.
    ::metrics::counter!(crate::metrics::EXTRACT_BYTES).increment(bytes_since_log);
    ::metrics::counter!(crate::metrics::EXTRACT_FILES).increment(files_since_log);

    let secs = start.elapsed().as_secs().max(1);
    tracing::info!(
        files = files_extracted,
        mb = bytes_extracted / (1024 * 1024),
        mb_per_s = bytes_extracted / (1024 * 1024) / secs,
        elapsed_s = secs,
        "extract done",
    );

    let bank_slot =
        bank_slot.ok_or_else(|| anyhow::anyhow!("no snapshots/<slot>/ entry found in archive"))?;
    Ok(UnpackOutput {
        bank_slot,
        manifest,
        status_cache,
    })
}

/// `Some((slot, id))` iff `path` is `accounts/<slot>.<id>` with no deeper
/// components. `accounts_hardlinks/...`, nested paths, and other detritus
/// return `None`.
fn parse_av_path(path: &std::path::Path) -> Option<(Slot, u64)> {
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
fn parse_snapshot_slot(path: &std::path::Path) -> Option<Slot> {
    let mut comps = path.components();
    if comps.next()?.as_os_str() != "snapshots" {
        return None;
    }
    comps.next()?.as_os_str().to_str()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build an in-memory `.tar.zst` from `(path, bytes)` entries.
    fn build_archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        {
            let mut builder = tar::Builder::new(&mut encoder);
            for (path, bytes) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(bytes.len() as u64);
                header.set_entry_type(EntryType::Regular);
                header.set_mode(0o644);
                header.set_cksum();
                builder.append_data(&mut header, path, *bytes).unwrap();
            }
            builder.finish().unwrap();
        }
        encoder.finish().unwrap()
    }

    #[test]
    fn captures_manifest_and_forwards_account_entries() {
        // Mirror agave's tar order: version + snapshots/ before accounts/.
        let archive = build_archive(&[
            ("version", b"1.2.0"),
            ("snapshots/100/100", b"manifest-bytes-100"),
            ("snapshots/100/status_cache", b"wrong-path-status"),
            ("snapshots/status_cache", b"status"),
            ("accounts/100.7", b"av-data-7"),
            ("accounts/90.3", b"av-data-3"),
        ]);

        let (tx, rx) = crossbeam_channel::unbounded();
        let (mtx, mrx) = crossbeam_channel::bounded(1);
        let out = unpack_archive(archive.as_slice(), &tx, Some(&mtx)).unwrap();
        drop(tx);

        assert_eq!(out.bank_slot, 100);
        assert_eq!(out.status_cache.as_deref(), Some(b"status".as_slice()));
        let (mslot, mblob) = out.manifest.expect("manifest captured");
        assert_eq!(mslot, 100);
        assert_eq!(*mblob, b"manifest-bytes-100");

        // The mid-stream hook fired with the same blob.
        let (hook_slot, hook_blob) = mrx.try_recv().expect("hook fired");
        assert_eq!(hook_slot, 100);
        assert!(Arc::ptr_eq(&hook_blob, &mblob));

        let mut forwarded: Vec<(Slot, u64, Vec<u8>)> = rx.into_iter().collect();
        forwarded.sort_by_key(|(slot, id, _)| (*slot, *id));
        assert_eq!(
            forwarded,
            vec![
                (90, 3, b"av-data-3".to_vec()),
                (100, 7, b"av-data-7".to_vec()),
            ]
        );
    }

    #[test]
    fn snapshot_dir_without_exact_manifest_yields_none() {
        // A `snapshots/<slot>/` dir sets bank_slot, but no `snapshots/50/50`
        // entry means no manifest is captured.
        let archive = build_archive(&[
            ("version", b"1.2.0"),
            ("snapshots/50/status_cache", b"status"),
            ("accounts/50.0", b"x"),
        ]);
        let (tx, rx) = crossbeam_channel::unbounded();
        let out = unpack_archive(archive.as_slice(), &tx, None).unwrap();
        drop(tx);
        assert_eq!(out.bank_slot, 50);
        assert!(out.manifest.is_none());
        assert!(out.status_cache.is_none());
        assert_eq!(rx.into_iter().count(), 1);
    }

    #[test]
    fn no_snapshot_dir_is_error() {
        let archive = build_archive(&[("version", b"1.2.0"), ("accounts/50.0", b"x")]);
        let (tx, _rx) = crossbeam_channel::unbounded();
        assert!(unpack_archive(archive.as_slice(), &tx, None).is_err());
    }

    #[test]
    fn duplicate_status_or_manifest_entries_are_errors() {
        let (tx, _rx) = crossbeam_channel::unbounded();
        for entries in [
            vec![
                ("snapshots/5/5", b"manifest".as_slice()),
                ("snapshots/status_cache", b"one"),
                ("snapshots/status_cache", b"two"),
            ],
            vec![
                ("snapshots/5/5", b"one".as_slice()),
                ("snapshots/5/5", b"two"),
            ],
        ] {
            assert!(unpack_archive(build_archive(&entries).as_slice(), &tx, None).is_err());
        }
    }
}
