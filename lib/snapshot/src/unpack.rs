//! Snapshot extraction. Walks the zstd/tar stream once, slurps every
//! `accounts/<slot>.<id>` entry into a `Vec<u8>` and ships it to the
//! caller for ingest. The bank manifest and `snapshots/status_cache` are
//! captured inline. Agave's shared visitor owns archive admission; unexpected
//! files and links fail closed, and directories never touch disk.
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
//! (`snapshots/src/archive.rs::archive_snapshot`), so a separate re-decode to
//! read the manifest would decode-discard the entire (huge) accounts section a
//! second time over the non-seekable zstd stream.

use std::collections::HashSet;
use std::io::{BufReader, Read};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use agave_snapshots::{
    SnapshotVersion,
    hardened_unpack::{UnpackError, visit_snapshot_archive},
};
use crossbeam_channel::Sender;
use solana_clock::Slot;
use tar::EntryType;

const LOG_EVERY_BYTES: u64 = 512 * 1024 * 1024;
const LOG_EVERY_FILES: u64 = 500;
/// bm operational restriction, not full native admission parity: Vec ingestion
/// rejects native-valid larger AV/manifest/status files pending file streaming.
/// Native 64 TiB/4 TiB header quotas are not RAM bounds; PAX reader lengths can
/// bypass that accounting. This bounds each logical payload, not global RAM
/// (the pipeline also has an eight-item queue and other retained state).
const MAX_ENTRY_BYTES: u64 = 512 * 1024 * 1024;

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
/// `accounts/` section in the tar (agave `snapshots/src/archive.rs::archive_snapshot`),
/// so a capture here fires minutes into a network stream, hours before the walk
/// finishes — the spool bootstrap builds its leader schedule from it while the
/// download continues. `try_send` on purpose: a capacity-1 channel makes the
/// first capture win and later captures no-ops; a dropped receiver is not an
/// error. Acquisition supplies this hook only for the full archive.
pub(super) fn unpack_archive<R: Read>(
    reader: R,
    sink: &Sender<(Slot, u64, Vec<u8>)>,
    manifest_tx: Option<&Sender<crate::CapturedManifest>>,
) -> anyhow::Result<UnpackOutput> {
    let buf = BufReader::with_capacity(8 * 1024 * 1024, reader);
    let zstd = zstd::stream::read::Decoder::new(buf)?;
    unpack_tar(zstd, sink, manifest_tx, MAX_ENTRY_BYTES)
}

fn unpack_tar<R: Read>(
    reader: R,
    sink: &Sender<(Slot, u64, Vec<u8>)>,
    manifest_tx: Option<&Sender<crate::CapturedManifest>>,
    entry_limit: u64,
) -> anyhow::Result<UnpackOutput> {
    let start = Instant::now();
    let mut bank_slot: Option<Slot> = None;
    let mut manifest: Option<crate::CapturedManifest> = None;
    let mut status_cache = None;
    let mut version_seen = false;
    let mut storage_slots = HashSet::new();
    let mut bytes_extracted: u64 = 0;
    let mut files_extracted: u64 = 0;
    let mut bytes_since_log: u64 = 0;
    let mut files_since_log: u64 = 0;

    visit_snapshot_archive(reader, |entry, reader| {
        // Admission stays entirely in Agave; this closure validates bm content.
        (|| -> anyhow::Result<()> {
            let path = entry.path;
            let size = entry.reader_size;

            if let Some(slot) = parse_snapshot_slot(path) {
                bank_slot = Some(bank_slot.map_or(slot, |m| m.max(slot)));
            }

            if entry.kind == EntryType::Directory {
                return Ok(());
            }
            if path == std::path::Path::new("version") {
                anyhow::ensure!(!version_seen, "duplicate snapshot version entry");
                let bytes = read_entry(reader, size, 8)?;
                SnapshotVersion::from_str(std::str::from_utf8(&bytes)?.trim())
                    .map_err(anyhow::Error::msg)?;
                version_seen = true;
                return Ok(());
            }

            if path == std::path::Path::new("snapshots/status_cache") {
                anyhow::ensure!(
                    status_cache.is_none(),
                    "duplicate snapshots/status_cache entry"
                );
                let bytes = read_entry(reader, size, entry_limit)?;
                status_cache = Some(bytes);
                return Ok(());
            }

            // Inline manifest capture: exactly one per archive. The caller replaces
            // the full input bundle with the incremental bundle, without fallback.
            if let Some(manifest_slot) = parse_manifest_path(path) {
                anyhow::ensure!(
                    manifest.is_none(),
                    "multiple bank manifests in one snapshot archive"
                );
                let bytes = read_entry(reader, size, entry_limit)?;
                let bytes = Arc::new(bytes);
                if let Some(tx) = manifest_tx {
                    let _ = tx.try_send((manifest_slot, Arc::clone(&bytes)));
                }
                manifest = Some((manifest_slot, bytes));
                return Ok(());
            }

            let (slot, id) = parse_av_path(path).ok_or_else(|| {
                anyhow::anyhow!(
                    "invalid numeric storage or mismatched manifest path: {}",
                    path.display()
                )
            })?;
            anyhow::ensure!(
                storage_slots.insert(slot),
                "duplicate storage slot {slot} in archive"
            );
            let bytes = read_entry(reader, size, entry_limit)?;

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
            Ok(())
        })()
        .map_err(|error| UnpackError::Archive(format!("{error:#}")))
    })?;

    anyhow::ensure!(version_seen, "missing snapshot version");
    let manifest_slot = manifest
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("no snapshots/<slot>/<slot> manifest in archive"))?
        .0;
    anyhow::ensure!(
        status_cache.is_some(),
        "snapshot archive missing snapshots/status_cache"
    );
    anyhow::ensure!(
        bank_slot == Some(manifest_slot),
        "archive bank slot differs from selected manifest"
    );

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

fn read_entry(reader: &mut dyn Read, size: u64, limit: u64) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(
        size <= limit,
        "snapshot logical entry size {size} exceeds bm per-entry limit {limit}"
    );
    let len = usize::try_from(size)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len)?;
    bytes.resize(len, 0);
    reader.read_exact(&mut bytes)?;
    // Probe on the stack, never let read_to_end grow beyond the admitted length.
    anyhow::ensure!(
        reader.read(&mut [0u8; 1])? == 0,
        "snapshot entry yielded more than advertised logical length {size}"
    );
    Ok(bytes)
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
    if parts.next().is_some() {
        return None;
    }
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

/// Exactly `snapshots/<slot>/<slot>`, comparing numeric slots like Agave.
fn parse_manifest_path(path: &std::path::Path) -> Option<Slot> {
    let mut comps = path.components();
    if comps.next()?.as_os_str() != "snapshots" {
        return None;
    }
    let slot = comps.next()?.as_os_str().to_str()?.parse::<Slot>().ok()?;
    if comps.next()?.as_os_str().to_str()?.parse::<Slot>().ok()? != slot {
        return None;
    }
    if comps.next().is_some() {
        return None;
    }
    Some(slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_path_requires_matching_leaf() {
        use std::path::Path;
        assert_eq!(
            parse_manifest_path(Path::new("snapshots/123/123")),
            Some(123)
        );
        assert_eq!(
            parse_manifest_path(Path::new("snapshots/00123/123")),
            Some(123)
        );
        for path in [
            "snapshots/123/124",
            "snapshots/123/123/extra",
            "snapshots/123",
            "snapshots/status_cache",
            "accounts/123.0",
        ] {
            assert_eq!(parse_manifest_path(Path::new(path)), None, "{path}");
        }
    }

    // Exercise the production scatter/join/refusal path even for intentionally
    // malformed archives that cannot reach Bank decoding.
    fn extract_failure(
        path: &std::path::Path,
        feed: impl FnOnce(
            &Sender<(Slot, u64, Vec<u8>)>,
        ) -> anyhow::Result<Vec<crate::acquisition::Archive>>,
    ) -> anyhow::Result<crate::acquisition::Bootstrap> {
        crate::acquisition::extract(
            path,
            &solana_genesis_config::GenesisConfig::default(),
            &solana_runtime::runtime_config::RuntimeConfig::default(),
            128 * 1024 * 1024,
            feed,
        )
    }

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
    fn wrong_status_path_without_manifest_is_rejected() {
        let archive = build_archive(&[
            ("version", b"1.2.0"),
            ("snapshots/50/status_cache", b"status"),
            ("accounts/50.0", b"x"),
        ]);
        let (tx, rx) = crossbeam_channel::unbounded();
        assert!(unpack_archive(archive.as_slice(), &tx, None).is_err());
        assert!(rx.try_recv().is_err());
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
                ("version", b"1.2.0".as_slice()),
                ("snapshots/5/5", b"manifest".as_slice()),
                ("snapshots/status_cache", b"one"),
                ("snapshots/status_cache", b"two"),
            ],
            vec![
                ("version", b"1.2.0".as_slice()),
                ("snapshots/5/5", b"one".as_slice()),
                ("snapshots/5/5", b"two"),
            ],
        ] {
            assert!(unpack_archive(build_archive(&entries).as_slice(), &tx, None).is_err());
        }
    }

    fn append_entry(
        tar: &mut tar::Builder<Vec<u8>>,
        path: &str,
        kind: EntryType,
        size: u64,
        data: &[u8],
    ) {
        let mut header = tar::Header::new_gnu();
        // Raw names deliberately allow forbidden paths for negative fixtures.
        header.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
        header.set_entry_type(kind);
        header.set_size(size);
        header.set_mode(0o644);
        if kind == EntryType::GNUSparse {
            header.set_size(data.len() as u64);
            let gnu = header.as_gnu_mut().unwrap();
            gnu.set_real_size(size);
            gnu.sparse[0].set_offset(size - data.len() as u64);
            gnu.sparse[0].set_length(data.len() as u64);
        }
        header.set_cksum();
        tar.append(&header, data).unwrap();
    }

    fn valid_tar() -> tar::Builder<Vec<u8>> {
        let mut tar = tar::Builder::new(Vec::new());
        for (path, data) in [
            ("version", b"1.2.0".as_slice()),
            ("snapshots/5/5", b"manifest"),
            ("snapshots/status_cache", b"status"),
        ] {
            append_entry(&mut tar, path, EntryType::Regular, data.len() as u64, data);
        }
        tar
    }

    #[test]
    fn version_matrix_and_required_inputs() {
        let (tx, _rx) = crossbeam_channel::unbounded();
        for version in [b"1.2.0".as_slice(), b"v1.2.0", b"V1.2.0", b" V1.2.0\n"] {
            let archive = build_archive(&[
                ("version", version),
                ("snapshots/5/5", b"manifest"),
                ("snapshots/status_cache", b"status"),
            ]);
            unpack_archive(archive.as_slice(), &tx, None).unwrap();
        }
        for version in [b"".as_slice(), b"1.3.0", b"\xff", b" 1.2.0   "] {
            let archive = build_archive(&[
                ("version", version),
                ("snapshots/5/5", b"manifest"),
                ("snapshots/status_cache", b"status"),
            ]);
            assert!(unpack_archive(archive.as_slice(), &tx, None).is_err());
        }
        let entries = [
            ("version", b"1.2.0".as_slice()),
            ("snapshots/5/5", b"manifest"),
            ("snapshots/status_cache", b"status"),
        ];
        for missing in 0..3 {
            let mut incomplete = entries.to_vec();
            incomplete.remove(missing);
            assert!(unpack_archive(build_archive(&incomplete).as_slice(), &tx, None).is_err());
        }
        let mut duplicate = entries.to_vec();
        duplicate.push(entries[0]);
        let error = unpack_archive(build_archive(&duplicate).as_slice(), &tx, None)
            .err()
            .unwrap();
        assert!(error.to_string().contains("duplicate snapshot version"));
    }

    #[test]
    fn shared_grammar_kinds_and_normalized_numeric_paths() {
        let (tx, rx) = crossbeam_channel::unbounded();
        let mut tar = tar::Builder::new(Vec::new());
        for path in ["accounts", "snapshots", "snapshots/005"] {
            append_entry(&mut tar, path, EntryType::Directory, 0, b"");
        }
        for (path, data) in [
            ("version", b"1.2.0".as_slice()),
            ("snapshots/005/0005", b"manifest"),
            ("snapshots/status_cache", b"status"),
            ("accounts//005.02", b"first"),
            ("accounts/./4.3", b"second"),
        ] {
            append_entry(&mut tar, path, EntryType::Regular, data.len() as u64, data);
        }
        let out = unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32).unwrap();
        assert_eq!(out.bank_slot, 5);
        assert_eq!(rx.try_recv().unwrap(), (5, 2, b"first".to_vec()));
        assert_eq!(rx.try_recv().unwrap(), (4, 3, b"second".to_vec()));
        for path in [
            "unknown",
            "accounts/1.2.3",
            "accounts/+1.2",
            "accounts/1.+2",
            "accounts/1.",
            "accounts/.2",
            "accounts/1.2/nested",
            "accounts_hardlinks/1.2",
            "snapshots/5/status_cache",
            "snapshots/5/6",
            "snapshots/+5/5",
            "snapshots/18446744073709551616/18446744073709551616",
            "accounts/18446744073709551616.0",
            "./version",
            "/version",
            "accounts/../version",
            "version/",
        ] {
            let mut tar = valid_tar();
            append_entry(&mut tar, path, EntryType::Regular, 0, b"");
            assert!(
                unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32).is_err(),
                "{path}"
            );
        }
        for kind in [
            EntryType::Continuous,
            EntryType::Link,
            EntryType::Symlink,
            EntryType::Fifo,
            EntryType::Char,
            EntryType::Block,
            EntryType::Directory,
        ] {
            let mut tar = valid_tar();
            append_entry(&mut tar, "accounts/1.2", kind, 0, b"");
            assert!(
                unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32).is_err(),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn duplicate_storage_slots_and_manifest_aliases_fail_before_second_send() {
        for second in [
            "accounts/5.2",
            "accounts/005.02",
            "accounts/5.3",
            "accounts/./5.2",
        ] {
            let mut tar = valid_tar();
            append_entry(&mut tar, "accounts/5.2", EntryType::Regular, 5, b"first");
            append_entry(&mut tar, second, EntryType::Regular, 6, b"second");
            let (tx, rx) = crossbeam_channel::unbounded();
            let error = unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32)
                .err()
                .unwrap();
            assert!(error.to_string().contains("duplicate storage slot 5"));
            assert_eq!(rx.try_recv().unwrap().2, b"first");
            assert!(rx.try_recv().is_err());
        }
        let (tx, _rx) = crossbeam_channel::unbounded();
        let mut tar = valid_tar();
        append_entry(&mut tar, "snapshots/005/0005", EntryType::Regular, 1, b"x");
        let error = unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32)
            .err()
            .unwrap();
        assert!(error.to_string().contains("multiple bank manifests"));
    }

    #[test]
    fn logical_cap_sparse_and_pax_effective_lengths() {
        assert_eq!(MAX_ENTRY_BYTES, 512 * 1024 * 1024);
        for path in ["accounts/5.0", "snapshots/5/5", "snapshots/status_cache"] {
            for kind in [EntryType::Regular, EntryType::GNUSparse] {
                for size in [32, 33] {
                    let mut tar = tar::Builder::new(Vec::new());
                    for (other, data) in [
                        ("version", b"1.2.0".as_slice()),
                        ("snapshots/5/5", b"m"),
                        ("snapshots/status_cache", b"s"),
                    ] {
                        if other != path {
                            append_entry(
                                &mut tar,
                                other,
                                EntryType::Regular,
                                data.len() as u64,
                                data,
                            );
                        }
                    }
                    let data = if kind == EntryType::GNUSparse {
                        vec![7; 4]
                    } else {
                        vec![7; size as usize]
                    };
                    append_entry(&mut tar, path, kind, size, &data);
                    let (tx, rx) = crossbeam_channel::unbounded();
                    let result = unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32);
                    if size == 33 {
                        assert!(
                            result
                                .err()
                                .unwrap()
                                .to_string()
                                .contains("per-entry limit 32")
                        );
                        assert!(rx.try_recv().is_err());
                    } else {
                        let out = result.unwrap();
                        let bytes = match path {
                            "accounts/5.0" => rx.try_recv().unwrap().2,
                            "snapshots/5/5" => out.manifest.unwrap().1.as_ref().clone(),
                            _ => out.status_cache.unwrap(),
                        };
                        assert_eq!(bytes.len(), 32);
                        if kind == EntryType::GNUSparse {
                            assert_eq!(&bytes[..28], &[0; 28]);
                            assert_eq!(&bytes[28..], &[7; 4]);
                        }
                    }
                }
            }
        }
        for size in [32, 33] {
            let mut tar = valid_tar();
            tar.append_pax_extensions([("size", size.to_string().as_bytes())])
                .unwrap();
            append_entry(
                &mut tar,
                "accounts/5.0",
                EntryType::Regular,
                1,
                &vec![7; size],
            );
            let (tx, rx) = crossbeam_channel::unbounded();
            let result = unpack_tar(tar.into_inner().unwrap().as_slice(), &tx, None, 32);
            assert_eq!(result.is_ok(), size == 32);
            if size == 32 {
                assert_eq!(rx.try_recv().unwrap().2, vec![7; 32]);
            } else {
                assert!(
                    result
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("per-entry limit 32")
                );
            }
        }
    }

    #[test]
    fn bounded_read_rejects_before_touching_reader_and_checks_exact_length() {
        struct NoRead;
        impl Read for NoRead {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                panic!("cap must precede allocation/read")
            }
        }
        assert!(read_entry(&mut NoRead, 33, 32).is_err());
        assert!(read_entry(&mut NoRead, MAX_ENTRY_BYTES + 1, MAX_ENTRY_BYTES).is_err());
        assert!(read_entry(&mut b"short".as_slice(), 6, 32).is_err());
        assert!(read_entry(&mut b"long".as_slice(), 3, 32).is_err());
        assert_eq!(
            read_entry(&mut b"exact".as_slice(), 5, 32).unwrap(),
            b"exact"
        );
        let mut reader = b"prefix".as_slice().chain(std::io::repeat(0));
        assert!(read_entry(&mut reader, 6, 32).is_err());
    }

    #[test]
    fn sparse_truncation_corruption_reader_and_sink_errors() {
        let (tx, rx) = crossbeam_channel::unbounded();
        for kind in [EntryType::Regular, EntryType::GNUSparse] {
            let mut tar = valid_tar();
            append_entry(&mut tar, "accounts/5.0", kind, 32, b"data");
            let mut raw = tar.into_inner().unwrap();
            // Three complete input entries, then one header and a short payload.
            raw.truncate(3 * 1024 + 512 + 2);
            assert!(unpack_tar(raw.as_slice(), &tx, None, 32).is_err());
            assert!(rx.try_recv().is_err());
        }
        let mut tar = valid_tar();
        append_entry(&mut tar, "accounts/5.0", EntryType::GNUSparse, 32, b"data");
        let mut raw = tar.into_inner().unwrap();
        let mut header = tar::Header::from_byte_slice(&raw[3072..3584]).clone();
        header.as_gnu_mut().unwrap().set_real_size(33);
        header.set_cksum();
        raw[3072..3584].copy_from_slice(header.as_bytes());
        assert!(unpack_tar(raw.as_slice(), &tx, None, 64).is_err());

        struct Fails;
        impl Read for Fails {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("injected read failure"))
            }
        }
        assert!(
            read_entry(&mut Fails, 1, 32)
                .err()
                .unwrap()
                .to_string()
                .contains("injected read failure")
        );
        let mut tar = valid_tar();
        append_entry(&mut tar, "accounts/5.0", EntryType::Regular, 4, b"data");
        let raw = tar.into_inner().unwrap();
        let reader = raw[..3586].chain(Fails);
        assert!(
            unpack_tar(reader, &tx, None, 32)
                .err()
                .unwrap()
                .to_string()
                .contains("injected read failure")
        );
        drop(rx);
        assert!(
            unpack_tar(raw.as_slice(), &tx, None, 32)
                .err()
                .unwrap()
                .to_string()
                .contains("extract sink closed")
        );
    }

    #[test]
    fn early_manifest_late_invalid_entry_never_publishes_ready() {
        let dir = tempfile::tempdir().unwrap();
        let mut tar = valid_tar();
        append_entry(&mut tar, "accounts/5.0", EntryType::Regular, 5, b"first");
        append_entry(&mut tar, "unknown", EntryType::Regular, 0, b"");
        let raw = tar.into_inner().unwrap();
        let (mtx, mrx) = crossbeam_channel::bounded(1);
        let result = extract_failure(dir.path(), |tx| {
            unpack_tar(raw.as_slice(), tx, Some(&mtx), 32)?;
            unreachable!("invalid entry must fail")
        });
        assert!(result.err().unwrap().to_string().contains("extra entry"));
        let (slot, bytes) = mrx.try_recv().unwrap();
        assert_eq!(slot, 5);
        assert_eq!(bytes.as_slice(), b"manifest");
        assert_eq!(
            std::fs::read(dir.path().join("db/accounts/5.0")).unwrap(),
            b"first"
        );
        assert!(!dir.path().join("db/meta/bank_slot").exists());
    }

    #[test]
    fn feeder_unwind_joins_scatter_and_preserves_failed_output() {
        let dir = tempfile::tempdir().unwrap();
        let failed = std::panic::catch_unwind(|| {
            let _ = extract_failure(dir.path(), |tx| {
                tx.send((5, 0, b"first".to_vec())).unwrap();
                panic!("injected feeder unwind")
            });
        });
        assert!(failed.is_err());
        // The queued write has completed before the unwind reaches the caller.
        assert_eq!(
            std::fs::read(dir.path().join("db/accounts/5.0")).unwrap(),
            b"first"
        );
        assert!(!dir.path().join("db/state.bin").exists());
        let retry = extract_failure(dir.path(), |_| panic!("must refuse before feeding"));
        assert!(retry.err().unwrap().to_string().contains("requires absent"));
    }

    #[test]
    fn cross_archive_slot_fence_preserves_first_bytes_and_join_precedence() {
        for second in ["accounts/5.0", "accounts/005.00", "accounts/5.1"] {
            let dir = tempfile::tempdir().unwrap();
            let mut full = valid_tar();
            append_entry(&mut full, "accounts/5.0", EntryType::Regular, 5, b"first");
            let full = full.into_inner().unwrap();
            let incremental = build_archive(&[
                ("version", b"1.2.0"),
                ("snapshots/6/6", b"manifest"),
                ("snapshots/status_cache", b"status"),
                (second, b"second"),
            ]);
            let result = extract_failure(dir.path(), |tx| {
                unpack_tar(full.as_slice(), tx, None, 32)?;
                unpack_archive(incremental.as_slice(), tx, None)?;
                anyhow::bail!("secondary feeder failure")
            });
            let error = format!("{:#}", result.err().unwrap());
            assert!(error.contains("scatter thread failed (root cause)"));
            assert!(error.contains("duplicate storage slot 5"));
            assert!(!error.contains("secondary feeder failure"));
            assert_eq!(
                std::fs::read(dir.path().join("db/accounts/5.0")).unwrap(),
                b"first"
            );
            assert!(!dir.path().join("db/accounts/5.1").exists());
            assert!(!dir.path().join("db/meta/bank_slot").exists());
        }
    }
}
