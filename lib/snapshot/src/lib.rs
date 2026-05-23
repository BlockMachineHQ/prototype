mod av;
mod bytes;
mod discover;
mod fetch;
mod merge;
mod unpack;

pub use bm_store::{AccountView, AccountsStore};

use bm_gossip::GossipTable;
use crossbeam_channel::bounded;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

/// Probe gossip-discovered RPC peers for the consensus snapshot. Holds
/// only `&GossipTable`; once this returns, the caller is free to
/// `gossip_table.shutdown()` while the download proceeds. CRDS keeps
/// growing as long as gossip is alive (~140 MB/min on mainnet), so
/// shutting it down before the long download phase is the right move
/// for binaries that don't need shred ingest.
pub fn discover(
    gossip_table: &GossipTable,
    probe_timeout: Duration,
) -> anyhow::Result<(Slot, Hash, Vec<(Pubkey, SocketAddr)>)> {
    // Overall per-request deadline (covers DNS, connect, write, all
    // redirect hops). timeout_read alone is per-recv via SO_RCVTIMEO,
    // so a probe that stalls in DNS resolution on a hostname redirect
    // or in the write phase will park a worker indefinitely — observed
    // as 54/55 stuck for tens of seconds with one straggler.
    let agent = ureq::AgentBuilder::new()
        .timeout(probe_timeout)
        .timeout_connect(Duration::from_secs(3))
        .timeout_read(probe_timeout)
        .timeout_write(Duration::from_secs(5))
        .build();

    let (slot, hash, peers) = discover::run(gossip_table, &agent)?;

    tracing::info!(slot, %hash, peers = peers.len(), "consensus snapshot");

    Ok((slot, hash, peers))
}

/// Most-recently-modified `snapshot-*.tar.zst` in `archives_dir`, or
/// `None` if the dir doesn't exist or holds no matching file. mtime
/// (not the slot embedded in the filename) is the tiebreaker so a
/// freshly-downloaded archive always wins.
pub fn find_archive(archives_dir: &Path) -> Option<PathBuf> {
    let mut newest: Option<(std::time::SystemTime, PathBuf)> = None;
    for entry in std::fs::read_dir(archives_dir).ok()?.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("snapshot-") || !name.ends_with(".tar.zst") {
            continue;
        }
        let Ok(meta) = entry.metadata() else { continue };
        let Ok(mtime) = meta.modified() else { continue };
        if newest.as_ref().is_none_or(|(cur, _)| mtime > *cur) {
            newest = Some((mtime, path));
        }
    }
    newest.map(|(_, p)| p)
}

/// Throughput-probe + single-source download of the snapshot identified
/// by `discovered`. No gossip dependency — safe to call after shutdown.
/// Returns the path of the downloaded archive on disk.
pub fn fetch(
    (slot, hash, peers): (Slot, Hash, Vec<(Pubkey, SocketAddr)>),
    archives_dir: &Path,
    connect_timeout: Duration,
    min_kbps: u64,
) -> anyhow::Result<PathBuf> {
    std::fs::create_dir_all(archives_dir)?;

    let filename = format!("snapshot-{}-{}.tar.zst", slot, hash);
    let dest = archives_dir.join(&filename);

    // Per-read/write SO_*TIMEO is what actually prevents probe_one and
    // download_full from parking on a peer that completes the handshake then
    // stalls mid-body. The internal min_kbps watchdog only fires between
    // reads, so without these a blocked recv() never surfaces. timeout_read
    // is set well above SPEED_CHECK_INTERVAL (5s) so a slow-but-live link
    // keeps draining; the watchdog handles "live but below floor" separately.
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(connect_timeout)
        .timeout_read(Duration::from_secs(30))
        .timeout_write(Duration::from_secs(5))
        .build();

    fetch::run(&agent, &peers, &filename, &dest, min_kbps)?;
    Ok(dest)
}

/// Run the full extract → scatter → merge → rocksdb-ingest pipeline.
/// Producer thread (zstd/tar walk) ships append-vec byte blobs to a
/// single consumer (`av::Store::run`) that scatter-writes them across
/// 256 account shards. `merge::finalize` then sorts + dedups each
/// shard and emits per-shard SSTs (`extract_dir/sst/`). Finally,
/// `AccountsStore::bulk_load` ingests the SSTs into the rocksdb at
/// `extract_dir/db/` and stamps `meta.bank_slot`.
///
/// `owner_filter` scopes the owner_index CF: only accounts whose
/// `owner` is in the set get an owner_index entry. Empty filter = index
/// every owner (full general scan support, ~30-50 GiB on mainnet).
/// Targeted filter = ~MB-scale index for known consumers (bin/bm passes
/// `[stake::id(), vote::id()]` for its leader-schedule bootstrap).
/// Calling `scan_by_owner` with an owner not in the filter returns 0.
pub fn unpack(
    archive_path: &Path,
    extract_dir: &Path,
    owner_filter: &[Pubkey],
) -> anyhow::Result<AccountsStore> {
    tracing::info!(
        archive = %archive_path.display(),
        dest = %extract_dir.display(),
        "extracting snapshot",
    );

    std::fs::create_dir_all(extract_dir)?;

    // bounded(8): caps buffered append-vec RAM at ~8 * avg_av_size
    // (a few hundred MiB worst case) so the producer backpressures if
    // the consumer falls behind.
    let (tx, rx) = bounded::<(Slot, u64, Vec<u8>)>(8);

    let scatter = av::Store::init(extract_dir)?;
    let writer = thread::Builder::new()
        .name("bm-snap-scatter".into())
        .spawn(move || scatter.run(rx))?;

    let bank_slot = unpack::unpack_archive(archive_path, tx)?;
    tracing::info!(bank_slot, "snapshot bank slot identified");

    let written = writer
        .join()
        .map_err(|_| anyhow::anyhow!("scatter writer panicked"))??;
    tracing::info!(written, "phase A drained");

    let sst_dir = extract_dir.join("sst");
    let handles = merge::finalize(extract_dir, &sst_dir, owner_filter)?;
    tracing::info!(
        accounts = handles.total_accounts,
        bank_slot,
        "ssts ready, opening store",
    );

    let db_dir = extract_dir.join("db");
    let store = AccountsStore::open(&db_dir)?;
    store.bulk_load(handles, bank_slot)?;

    // SST files were moved into the LSM during ingest; clean up the
    // (now-empty) scratch dir best-effort. Failure here is harmless.
    let _ = std::fs::remove_dir(&sst_dir);

    tracing::info!(
        bank_slot = store.bank_slot(),
        accounts = store.len(),
        "snapshot store ready",
    );

    Ok(store)
}

/// Reopen a previously-built store at `extract_dir/db/`. Returns an
/// empty store (bank_slot == 0) if the directory doesn't exist yet —
/// callers should treat `bank_slot() == 0` as "needs build".
pub fn open_store(extract_dir: &Path) -> anyhow::Result<AccountsStore> {
    let db_dir = extract_dir.join("db");
    Ok(AccountsStore::open(&db_dir)?)
}
