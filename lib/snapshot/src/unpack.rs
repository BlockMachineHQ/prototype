//! Snapshot extraction + bank-slot discovery. Account indexing lives in
//! `table.rs`; this module is just the tar/zstd surface.
//!
//! Extraction runs as a 2-thread pipeline: the producer drives
//! zstd-decompression + tar-parse, the writer applies entries to disk. They
//! exchange `Op` messages over a `bounded(8)` crossbeam channel, with
//! regular files split into 4 MiB chunks. That bounds buffered memory at
//! ~32 MiB regardless of individual file size — mainnet append-vecs reach
//! GB-scale, so streaming chunks is the only way to overlap CPU and I/O
//! without unbounded RSS.

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::thread;

use crossbeam_channel::{Sender, bounded};
use solana_clock::Slot;
use tar::EntryType;

const CHUNK_SIZE: usize = 4 * 1024 * 1024;
const CHANNEL_DEPTH: usize = 8;
const LOG_EVERY_BYTES: u64 = 512 * 1024 * 1024;
const LOG_EVERY_FILES: u64 = 500;

enum Op {
    Dir(PathBuf),
    FileStart { path: PathBuf, mode: u32 },
    Chunk(Vec<u8>),
    FileEnd,
    Symlink { link: PathBuf, target: PathBuf },
    HardLink { link: PathBuf, target: PathBuf },
}

pub(super) fn extract_archive(archive_path: &Path, extract_dir: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(extract_dir)?;

    let (tx, rx) = bounded::<Op>(CHANNEL_DEPTH);
    let writer_dir = extract_dir.to_path_buf();

    thread::scope(|s| -> anyhow::Result<()> {
        let writer = thread::Builder::new()
            .name("bm-snap-unpack-w".into())
            .spawn_scoped(s, move || -> anyhow::Result<()> {
                let mut bytes_written: u64 = 0;
                let mut files_completed: u64 = 0;
                let mut bytes_since_log: u64 = 0;
                let mut files_since_log: u64 = 0;
                let mut current: Option<File> = None;

                for op in rx {
                    match op {
                        Op::Dir(path) => {
                            fs::create_dir_all(writer_dir.join(&path))?;
                        }
                        Op::FileStart { path, mode } => {
                            let abs = writer_dir.join(&path);
                            if let Some(parent) = abs.parent() {
                                fs::create_dir_all(parent)?;
                            }
                            current = Some(
                                OpenOptions::new()
                                    .create(true)
                                    .write(true)
                                    .truncate(true)
                                    .mode(mode)
                                    .open(&abs)?,
                            );
                        }
                        Op::Chunk(chunk) => {
                            if let Some(f) = current.as_mut() {
                                f.write_all(&chunk)?;
                                bytes_written += chunk.len() as u64;
                                bytes_since_log += chunk.len() as u64;
                            }
                        }
                        Op::FileEnd => {
                            if let Some(mut f) = current.take() {
                                f.flush()?;
                            }
                            files_completed += 1;
                            files_since_log += 1;

                            if bytes_since_log >= LOG_EVERY_BYTES
                                || files_since_log >= LOG_EVERY_FILES
                            {
                                tracing::info!(
                                    files = files_completed,
                                    mb = bytes_written / (1024 * 1024),
                                    "extracting",
                                );
                                bytes_since_log = 0;
                                files_since_log = 0;
                            }
                        }
                        Op::Symlink { link, target } => {
                            let abs = writer_dir.join(&link);
                            if let Some(parent) = abs.parent() {
                                fs::create_dir_all(parent)?;
                            }
                            let _ = fs::remove_file(&abs);
                            std::os::unix::fs::symlink(&target, &abs)?;
                        }
                        Op::HardLink { link, target } => {
                            let abs = writer_dir.join(&link);
                            let target_abs = writer_dir.join(&target);
                            if let Some(parent) = abs.parent() {
                                fs::create_dir_all(parent)?;
                            }
                            let _ = fs::remove_file(&abs);
                            fs::hard_link(&target_abs, &abs)?;
                        }
                    }
                }

                tracing::info!(
                    files = files_completed,
                    mb = bytes_written / (1024 * 1024),
                    "extract done",
                );
                Ok(())
            })
            .expect("spawn snap unpack writer");

        let producer_result = produce(archive_path, tx);
        let writer_result = writer
            .join()
            .map_err(|_| anyhow::anyhow!("writer thread panicked"))?;

        producer_result?;
        writer_result?;
        Ok(())
    })
}

fn produce(archive_path: &Path, tx: Sender<Op>) -> anyhow::Result<()> {
    let f = File::open(archive_path)?;
    let buf = BufReader::with_capacity(8 * 1024 * 1024, f);
    let zstd = zstd::stream::read::Decoder::new(buf)?;
    let mut archive = tar::Archive::new(zstd);

    for entry_res in archive.entries()? {
        let mut entry = entry_res?;

        // Pull header fields up-front so the immutable borrow on `entry`
        // ends before we call `entry.read(...)` below.
        let (etype, mode, link_target) = {
            let header = entry.header();
            let etype = header.entry_type();
            let mode = header.mode().unwrap_or(0o644);
            let link_target = match etype {
                EntryType::Symlink | EntryType::Link => header.link_name()?.map(|c| c.into_owned()),
                _ => None,
            };
            (etype, mode, link_target)
        };

        let path = entry.path()?.into_owned();

        match etype {
            EntryType::Directory => {
                send(&tx, Op::Dir(path))?;
            }
            EntryType::Regular | EntryType::Continuous => {
                send(&tx, Op::FileStart { path, mode })?;
                loop {
                    let mut chunk = vec![0u8; CHUNK_SIZE];
                    let n = entry.read(&mut chunk)?;
                    if n == 0 {
                        break;
                    }
                    chunk.truncate(n);
                    send(&tx, Op::Chunk(chunk))?;
                }
                send(&tx, Op::FileEnd)?;
            }
            EntryType::Symlink => {
                let target = link_target
                    .ok_or_else(|| anyhow::anyhow!("symlink {:?} missing target", path))?;
                send(&tx, Op::Symlink { link: path, target })?;
            }
            EntryType::Link => {
                let target = link_target
                    .ok_or_else(|| anyhow::anyhow!("hardlink {:?} missing target", path))?;
                send(&tx, Op::HardLink { link: path, target })?;
            }
            _ => {
                tracing::warn!(?etype, ?path, "skipping unsupported tar entry type");
            }
        }
    }

    Ok(())
}

fn send(tx: &Sender<Op>, op: Op) -> anyhow::Result<()> {
    tx.send(op)
        .map_err(|_| anyhow::anyhow!("writer thread closed channel"))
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
