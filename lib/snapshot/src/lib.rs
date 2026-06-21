mod av;
mod bytes;
mod discover;
mod fetch;
pub mod manifest;
mod merge;
pub mod metrics;
mod unpack;

pub use bm_store::{AccountView, AccountsStore};
pub use manifest::{ManifestSeed, parse_manifest_seed};

use bm_gossip::GossipTable;
use crossbeam_channel::bounded;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct SnapshotPair {
    pub full_slot: Slot,
    pub full_hash: Hash,
    pub incremental_slot: Slot,
    pub incremental_hash: Hash,
    pub peers: Vec<(Pubkey, SocketAddr)>,
}

impl SnapshotPair {
    pub fn full_filename(&self) -> String {
        format!("snapshot-{}-{}.tar.zst", self.full_slot, self.full_hash)
    }

    pub fn incremental_filename(&self) -> String {
        format!(
            "incremental-snapshot-{}-{}-{}.tar.zst",
            self.full_slot, self.incremental_slot, self.incremental_hash
        )
    }
}

/// Probe gossip-discovered RPC peers for the consensus snapshot. Holds
/// only `&GossipTable`; once this returns, the caller is free to
/// `gossip_table.shutdown()` while the download proceeds. CRDS keeps
/// growing as long as gossip is alive (~140 MB/min on mainnet), so
/// shutting it down before the long download phase is the right move
/// for binaries that don't need shred ingest.
pub fn discover(
    gossip_table: &GossipTable,
    probe_timeout: Duration,
) -> anyhow::Result<SnapshotPair> {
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

    let pair = discover::run(gossip_table, &agent)?;

    tracing::info!(
        full_slot = pair.full_slot,
        full_hash = %pair.full_hash,
        incremental_slot = pair.incremental_slot,
        incremental_hash = %pair.incremental_hash,
        peers = pair.peers.len(),
        "consensus snapshot pair",
    );

    Ok(pair)
}

/// Highest-slot compatible local full + incremental archive pair in
/// `archives_dir`, ordered full first. A full archive by itself is not
/// enough for bootstrap reuse because incrementals are required.
pub fn find_archive(archives_dir: &Path) -> Option<Vec<PathBuf>> {
    let mut fulls: Vec<LocalFull> = Vec::new();
    let mut incrementals: Vec<LocalIncremental> = Vec::new();

    for entry in std::fs::read_dir(archives_dir).ok()?.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else { continue };
        let Ok(mtime) = meta.modified() else { continue };

        if let Some(parsed) = discover::parse_full_snapshot_name(name) {
            fulls.push(LocalFull {
                slot: parsed.slot,
                mtime,
                path,
            });
        } else if let Some(parsed) = discover::parse_incremental_snapshot_name(name) {
            incrementals.push(LocalIncremental {
                base_slot: parsed.base_slot,
                slot: parsed.slot,
                mtime,
                path,
            });
        }
    }

    incrementals
        .into_iter()
        .filter_map(|inc| {
            let full = fulls
                .iter()
                .filter(|full| full.slot == inc.base_slot)
                .max_by_key(|full| full.mtime)?;
            Some(LocalPair {
                full_mtime: full.mtime,
                incremental_mtime: inc.mtime,
                incremental_slot: inc.slot,
                full_path: full.path.clone(),
                incremental_path: inc.path,
            })
        })
        .max_by(|a, b| {
            a.incremental_slot
                .cmp(&b.incremental_slot)
                .then_with(|| a.incremental_mtime.cmp(&b.incremental_mtime))
                .then_with(|| a.full_mtime.cmp(&b.full_mtime))
        })
        .map(|pair| vec![pair.full_path, pair.incremental_path])
}

struct LocalFull {
    slot: Slot,
    mtime: std::time::SystemTime,
    path: PathBuf,
}

struct LocalIncremental {
    base_slot: Slot,
    slot: Slot,
    mtime: std::time::SystemTime,
    path: PathBuf,
}

struct LocalPair {
    full_mtime: std::time::SystemTime,
    incremental_mtime: std::time::SystemTime,
    incremental_slot: Slot,
    full_path: PathBuf,
    incremental_path: PathBuf,
}

/// Throughput-probe + single-source download of the full and incremental
/// archives identified by `discovered`. No gossip dependency — safe to
/// call after shutdown. Returns ordered archive paths: full first,
/// incremental second.
pub fn fetch(
    discovered: SnapshotPair,
    archives_dir: &Path,
    connect_timeout: Duration,
    min_kbps: u64,
) -> anyhow::Result<Vec<PathBuf>> {
    std::fs::create_dir_all(archives_dir)?;

    let full_filename = discovered.full_filename();
    let incremental_filename = discovered.incremental_filename();
    let full_dest = archives_dir.join(&full_filename);
    let incremental_dest = archives_dir.join(&incremental_filename);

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

    fetch::run_pair(
        &agent,
        &discovered.peers,
        &full_filename,
        &full_dest,
        &incremental_filename,
        &incremental_dest,
        min_kbps,
    )?;
    Ok(vec![full_dest, incremental_dest])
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
    archive_paths: &[PathBuf],
    extract_dir: &Path,
    owner_filter: &[Pubkey],
) -> anyhow::Result<AccountsStore> {
    anyhow::ensure!(
        !archive_paths.is_empty(),
        "at least one snapshot archive is required"
    );
    tracing::info!(
        archives = archive_paths.len(),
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

    let mut bank_slot: Option<Slot> = None;
    for archive_path in archive_paths {
        tracing::info!(archive = %archive_path.display(), "extracting snapshot archive");
        let archive_bank_slot = unpack::unpack_archive(archive_path, tx.clone())?;
        bank_slot = Some(bank_slot.map_or(archive_bank_slot, |slot| slot.max(archive_bank_slot)));
        tracing::info!(
            bank_slot = archive_bank_slot,
            "snapshot archive bank slot identified"
        );
    }
    drop(tx);
    let bank_slot = bank_slot.expect("archive_paths non-empty");

    writer
        .join()
        .map_err(|_| anyhow::anyhow!("scatter writer panicked"))??;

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

    Ok(store)
}

/// Reopen a previously-built store at `extract_dir/db/`. Returns an
/// empty store (bank_slot == 0) if the directory doesn't exist yet —
/// callers should treat `bank_slot() == 0` as "needs build".
pub fn open_store(extract_dir: &Path) -> anyhow::Result<AccountsStore> {
    let db_dir = extract_dir.join("db");
    Ok(AccountsStore::open(&db_dir)?)
}
