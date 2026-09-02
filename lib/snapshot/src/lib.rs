mod av;
mod bytes;
mod discover;
mod fetch;
pub mod manifest;
mod merge;
pub mod metrics;
mod stake_capture;
mod unpack;

pub use bm_store::{AccountView, AccountsStore};
pub use manifest::ManifestSeed;
pub use stake_capture::{CaptureWriter, CapturedStakeAccount};

/// The persisted manifest blob, kept alongside the extracted store so the
/// runtime can rebuild the `ManifestSeed` after the `.tar.zst` is deleted.
const MANIFEST_FILE: &str = "manifest.bin";
const STORE_LOCK_FILE: &str = ".store.lock";

/// A bank manifest captured inline during a tar walk: `(manifest_slot, blob)`.
/// `Arc`'d so the mid-stream hook shares the (hundreds-of-MB) blob without a
/// copy.
pub type CapturedManifest = (Slot, std::sync::Arc<Vec<u8>>);

use anyhow::Context;
use bm_gossip::GossipTable;
use crossbeam_channel::bounded;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

/// Process-lifetime lock covering the whole extracted-store lifecycle, including
/// the fresh-bootstrap window where `db/` is removed and rebuilt. The store's
/// inner lock protects an opened `db/`; this outer lock closes the gap between
/// dropping the empty probe and publishing the replacement store.
pub struct StoreLifecycleLock {
    _file: File,
}

pub fn lock_store_lifecycle(extract_dir: &Path) -> anyhow::Result<StoreLifecycleLock> {
    std::fs::create_dir_all(extract_dir)?;
    let path = extract_dir.join(STORE_LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(StoreLifecycleLock { _file: file }),
        Err(rustix::io::Errno::WOULDBLOCK) => anyhow::bail!(
            "snapshot store at {} is locked by another process",
            extract_dir.display()
        ),
        Err(error) => Err(std::io::Error::from(error).into()),
    }
}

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
    let pair = discover::run(gossip_table, &probe_agent(probe_timeout))?;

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

/// Probe only the operator-pinned peers (`--snapshot-peer`) for the snapshot
/// pair. Errors iff no pinned peer serves a compatible full + incremental
/// pair; the caller decides between falling back to [`discover`] and failing
/// (`--snapshot-peer-only`).
pub fn discover_pinned(
    peers: &[(Pubkey, SocketAddr)],
    probe_timeout: Duration,
) -> anyhow::Result<SnapshotPair> {
    let agent = probe_agent(probe_timeout);
    let pair = discover::run_pinned(peers, &agent).with_context(|| {
        format!(
            "pinned snapshot peer(s) {} served no compatible full + incremental pair",
            peers
                .iter()
                .map(|(pubkey, addr)| format!("{pubkey}@{addr}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    })?;

    tracing::info!(
        full_slot = pair.full_slot,
        full_hash = %pair.full_hash,
        incremental_slot = pair.incremental_slot,
        incremental_hash = %pair.incremental_hash,
        peers = pair.peers.len(),
        "pinned consensus snapshot pair",
    );

    Ok(pair)
}

/// Overall per-request deadline (covers DNS, connect, write, all redirect
/// hops). timeout_read alone is per-recv via SO_RCVTIMEO, so a probe that
/// stalls in DNS resolution on a hostname redirect or in the write phase will
/// park a worker indefinitely — observed as 54/55 stuck for tens of seconds
/// with one straggler.
fn probe_agent(probe_timeout: Duration) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(probe_timeout)
        .timeout_connect(Duration::from_secs(3))
        .timeout_read(probe_timeout)
        .timeout_write(Duration::from_secs(5))
        .build()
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

/// Extract local `.tar.zst` archive files into the store. Each archive is read
/// from disk and fed through the shared extract pipeline (`extract_attempt`).
/// The compressed archives are deleted afterward. Used only for the
/// already-downloaded local-archive bootstrap path; the network path uses
/// [`fetch_and_unpack`], which never lands the archive.
pub fn unpack(
    archive_paths: &[PathBuf],
    extract_dir: &Path,
    owners: &[Pubkey],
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

    let owners = normalize_owner_set(owners)?;
    let store = extract_attempt(extract_dir, &owners, |tx| {
        let mut bank_slot: Option<Slot> = None;
        let mut manifest: Option<CapturedManifest> = None;
        for archive_path in archive_paths {
            tracing::info!(archive = %archive_path.display(), "extracting snapshot archive");
            let f = std::fs::File::open(archive_path)
                .with_context(|| format!("open {}", archive_path.display()))?;
            let out = unpack::unpack_archive(f, tx, None)?;
            bank_slot = Some(bank_slot.map_or(out.bank_slot, |s| s.max(out.bank_slot)));
            manifest = higher_manifest(manifest, out.manifest);
        }
        Ok((bank_slot.expect("archive_paths non-empty"), manifest))
    })?;

    for archive_path in archive_paths {
        if let Err(e) = std::fs::remove_file(archive_path) {
            tracing::warn!(archive = %archive_path.display(), %e, "could not delete archive");
        }
    }
    Ok(store)
}

/// Streaming network bootstrap: probe + rank peers, then pipe the fastest
/// peer's `.tar.zst` body STRAIGHT into the extract pipeline — the compressed
/// archive never lands on disk, and decode/land/scatter overlap the download.
/// On a stall or transport/decode failure, the partial extract is wiped and
/// the next-ranked peer is tried from scratch (bm can't resume a download
/// across peers — different peers serve different files at the same path).
///
/// `manifest_tx`: mid-stream manifest hook, fired the moment the full
/// archive's bank manifest is captured (early in the tar, before `accounts/`)
/// so the caller can bootstrap the spool leader schedule + tip proxy while the
/// download continues. Capacity-1 + `try_send` semantics: the first capture
/// wins; peer-retry re-fires and the incremental's manifest are dropped
/// (frozen epoch stakes are identical across same-epoch snapshots, and the
/// hook consumer installs both epochs the manifest carries).
pub fn fetch_and_unpack(
    discovered: SnapshotPair,
    extract_dir: &Path,
    connect_timeout: Duration,
    min_kbps: u64,
    manifest_tx: Option<crossbeam_channel::Sender<CapturedManifest>>,
    owners: &[Pubkey],
) -> anyhow::Result<AccountsStore> {
    let owners = normalize_owner_set(owners)?;
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(connect_timeout)
        .timeout_read(Duration::from_secs(30))
        .timeout_write(Duration::from_secs(5))
        .build();

    let full_filename = discovered.full_filename();

    let ranked = fetch::rank_peers(&agent, &discovered.peers, &full_filename, min_kbps, "full");
    if ranked.is_empty() {
        anyhow::bail!(
            "no peers passed {min_kbps} KB/s probe floor for full snapshot (out of {})",
            discovered.peers.len()
        );
    }
    tracing::info!(
        kept = ranked.len(),
        total = discovered.peers.len(),
        "peers ranked; streaming extract",
    );

    let mut last_err: Option<anyhow::Error> = None;
    for (i, (pubkey, addr, kbps)) in ranked.iter().enumerate() {
        tracing::info!(
            peer = %pubkey,
            %addr,
            probed_KBps = kbps,
            attempt = i + 1,
            of = ranked.len(),
            "streaming snapshot from peer",
        );
        let attempt = extract_attempt(extract_dir, &owners, |tx| {
            // Full from this ranked peer; both archives feed one scatter
            // consumer, merge dedups max-slot across them.
            let full = fetch::open_stream(&agent, *addr, &full_filename, min_kbps, "full")?;
            let out_full = unpack::unpack_archive(full, tx, manifest_tx.as_ref())?;
            fetch::mark_download_complete("full");
            // Now that the full is in hand, re-resolve the FRESHEST incremental
            // (base_slot == full.slot) and stream that — not the file named at
            // discovery, which has typically rolled away ~17 min later. This
            // both dodges the 404 AND starts replay ~2500 slots closer to tip.
            let out_incr = stream_latest_incremental(
                &agent,
                &discovered.peers,
                discovered.full_slot,
                min_kbps,
                tx,
            )?;

            let bank_slot = out_full.bank_slot.max(out_incr.bank_slot);
            let manifest = higher_manifest(out_full.manifest, out_incr.manifest);
            Ok((bank_slot, manifest))
        });
        match attempt {
            Ok(store) => return Ok(store),
            // A rolled base means NO peer can extend this full — retrying the
            // next full peer would just re-download ~470 GB to the same dead
            // end. Bail immediately; a re-run re-discovers a fresh pair.
            Err(e) if e.downcast_ref::<BaseRolled>().is_some() => return Err(e),
            Err(e) => {
                tracing::warn!(peer = %pubkey, error = %e, "streaming attempt failed; trying next peer");
                last_err = Some(e);
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("all ranked peers exhausted")))
}

/// Signals that no peer serves an incremental with `base_slot == full_slot` —
/// the full's base rolled before we fetched its incremental. Distinguished from
/// transient errors so [`fetch_and_unpack`] bails instead of re-downloading the
/// full against every remaining peer.
#[derive(Debug)]
struct BaseRolled {
    full_slot: Slot,
}

impl std::fmt::Display for BaseRolled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no peer serves an incremental with base_slot == {} (the full snapshot's base \
             rolled before its incremental was fetched); re-run to discover a fresh pair",
            self.full_slot
        )
    }
}

impl std::error::Error for BaseRolled {}

/// Re-resolve the freshest incremental extending `full_slot`, then stream it
/// into `tx`. Tries buckets freshest-first and every peer within a bucket; a
/// peer that 404s the exact file fails over to the next peer/bucket. Once a
/// body opens we commit to it — a mid-stream decode failure aborts the whole
/// attempt (rows are already scattered), but that is rare; the common miss is
/// the 404 at open. Returns [`BaseRolled`] iff no compatible incremental exists.
fn stream_latest_incremental(
    agent: &ureq::Agent,
    peers: &[(Pubkey, SocketAddr)],
    full_slot: Slot,
    min_kbps: u64,
    tx: &crossbeam_channel::Sender<(Slot, u64, Vec<u8>)>,
) -> anyhow::Result<unpack::UnpackOutput> {
    let buckets = discover::resolve_latest_incremental(agent, peers, full_slot);
    if buckets.is_empty() {
        return Err(BaseRolled { full_slot }.into());
    }
    tracing::info!(
        buckets = buckets.len(),
        freshest_incremental_slot = buckets[0].0.slot,
        "re-resolved freshest incremental after full extract",
    );

    let mut last_err: Option<anyhow::Error> = None;
    for (name, bucket_peers) in &buckets {
        let filename = format!(
            "incremental-snapshot-{}-{}-{}.tar.zst",
            full_slot, name.slot, name.hash
        );
        for (pubkey, addr) in bucket_peers {
            match fetch::open_stream(agent, *addr, &filename, min_kbps, "incremental") {
                Ok(reader) => {
                    tracing::info!(
                        peer = %pubkey,
                        %addr,
                        incremental_slot = name.slot,
                        "streaming freshest incremental",
                    );
                    let out = unpack::unpack_archive(reader, tx, None)?;
                    fetch::mark_download_complete("incremental");
                    return Ok(out);
                }
                Err(e) => {
                    tracing::warn!(peer = %pubkey, %addr, error = %e, "incremental not served here; trying next peer/bucket");
                    last_err = Some(e);
                }
            }
        }
    }
    Err(last_err
        .unwrap_or_else(|| anyhow::anyhow!("no peer served the freshest incremental snapshot")))
}

/// One full extract attempt: wipe any prior partial build, run `feed` to push
/// every append-vec through a single `av::Store` scatter consumer, then
/// finalize — sort/dedup-merge the 256 shards into the base index, persist the
/// inline-captured manifest, drop the row scratch, and open the store.
///
/// Starts by wiping `<db>` + `rows/` so a retry (or a crash-restart leftover)
/// always builds on a clean slate; the bank slot is only written at the very
/// end, so a half-built store is never mistaken for a complete one.
fn extract_attempt<F>(
    extract_dir: &Path,
    owners: &[Pubkey],
    feed: F,
) -> anyhow::Result<AccountsStore>
where
    F: FnOnce(
        &crossbeam_channel::Sender<(Slot, u64, Vec<u8>)>,
    ) -> anyhow::Result<(Slot, Option<CapturedManifest>)>,
{
    std::fs::create_dir_all(extract_dir)?;
    let db_dir = extract_dir.join("db");
    let rows_dir = extract_dir.join("rows");
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&rows_dir);
    let accounts_dir = bm_store::accounts_dir(&db_dir)?;

    // bounded(8): caps buffered append-vec RAM so the producer backpressures
    // if the consumer falls behind.
    let (tx, rx) = bounded::<(Slot, u64, Vec<u8>)>(8);

    let scatter = av::Store::init(&rows_dir, &accounts_dir, &db_dir, owners)?;
    let writer = thread::Builder::new()
        .name("bm-snap-scatter".into())
        .spawn(move || scatter.run(rx))?;

    // Run the feeder; on error, close the channel and join the scatter thread
    // before returning so the partial build (wiped by the next attempt) leaves
    // no live writer behind.
    bm_metrics::set_stage(bm_metrics::stage::EXTRACT, true);
    let feed_res = feed(&tx);
    drop(tx);
    let join_res = writer.join();
    bm_metrics::set_stage(bm_metrics::stage::EXTRACT, false);

    // Surface the scatter thread's error FIRST: when the consumer dies (e.g.
    // disk full landing an append-vec), the feeder's `send` fails with the
    // uninformative "extract sink closed" — evaluating feed_res first shadowed
    // the root cause and sent the operator retrying peers against a full disk.
    let (total, registry) = match join_res {
        Err(_) => anyhow::bail!("scatter writer panicked"),
        Ok(Err(scatter_err)) => {
            return Err(scatter_err).context("scatter thread failed (root cause)");
        }
        Ok(Ok(ok)) => ok,
    };
    let (bank_slot, manifest) = feed_res?;

    bm_metrics::set_phase(bm_metrics::Phase::BaseIndex);
    bm_metrics::set_stage(bm_metrics::stage::BASE_INDEX, true);
    let kept = merge::finalize(&rows_dir, &db_dir, owners, bank_slot)?;
    bm_store::write_base_registry(&db_dir, &registry)?;
    bm_metrics::set_stage(bm_metrics::stage::BASE_INDEX, false);
    ::metrics::gauge!(metrics::BASE_ACCOUNTS_KEPT).set(kept as f64);
    ::metrics::gauge!(metrics::BASE_APPENDVECS).set(registry.len() as f64);
    tracing::info!(
        scattered = total,
        kept,
        append_vecs = registry.len(),
        bank_slot,
        "base index built, persisting manifest",
    );

    let (manifest_slot, blob) = manifest
        .ok_or_else(|| anyhow::anyhow!("no snapshots/<slot>/<slot> manifest in archive"))?;
    // Validate before persisting (mirrors the old extract_manifest_blob check).
    manifest::parse_manifest_bytes(manifest_slot, &blob)
        .with_context(|| format!("validate captured manifest slot {manifest_slot}"))?;
    persist_manifest_bytes(&db_dir, manifest_slot, &blob)?;

    // bank_slot is the LAST thing written: it gates reuse, so a crash before
    // here leaves bank_slot==0 → the next run rebuilds rather than half-reads.
    bm_store::write_bootstrap_meta(&db_dir, bank_slot)?;

    let _ = std::fs::remove_dir_all(&rows_dir);

    bm_metrics::set_phase(bm_metrics::Phase::StoreOpen);
    bm_metrics::set_stage(bm_metrics::stage::STORE_OPEN, true);
    let open_start = std::time::Instant::now();
    let store = AccountsStore::open(&db_dir, owners)?;
    bm_metrics::set_stage(bm_metrics::stage::STORE_OPEN, false);
    ::metrics::gauge!(metrics::BASE_MMAP_MS).set(open_start.elapsed().as_millis() as f64);
    Ok(store)
}

/// Pick the higher-slot of two optional captured manifests.
fn higher_manifest(
    a: Option<CapturedManifest>,
    b: Option<CapturedManifest>,
) -> Option<CapturedManifest> {
    match (a, b) {
        (Some((sa, ba)), Some((sb, bb))) => {
            if sa >= sb {
                Some((sa, ba))
            } else {
                Some((sb, bb))
            }
        }
        (a, None) => a,
        (None, b) => b,
    }
}

/// Write the manifest blob to `<db>/manifest.bin` as `slot (u64 LE) || blob`.
fn persist_manifest_bytes(db_dir: &Path, slot: Slot, blob: &[u8]) -> anyhow::Result<()> {
    let mut out = Vec::with_capacity(8 + blob.len());
    out.extend_from_slice(&slot.to_le_bytes());
    out.extend_from_slice(blob);
    std::fs::write(db_dir.join(MANIFEST_FILE), out)
        .with_context(|| format!("persist manifest to {}", db_dir.display()))?;
    Ok(())
}

/// Load and fold the extraction-time stake capture. Only stores built before
/// the sidecar return `None`; a present malformed file is an error.
pub fn load_stake_capture(
    extract_dir: &Path,
) -> anyhow::Result<Option<std::collections::HashMap<solana_pubkey::Pubkey, CapturedStakeAccount>>>
{
    stake_capture::load(&extract_dir.join("db"))
}

/// Rebuild the `ManifestSeed` from the store's persisted `manifest.bin`. This
/// replaces re-parsing the (now-deleted) archive at runtime.
pub fn load_manifest_seed(extract_dir: &Path) -> anyhow::Result<ManifestSeed> {
    let path = extract_dir.join("db").join(MANIFEST_FILE);
    let bytes = std::fs::read(&path)
        .with_context(|| format!("read persisted manifest {}", path.display()))?;
    anyhow::ensure!(
        bytes.len() > 8,
        "persisted manifest {} is too short",
        path.display()
    );
    let slot = Slot::from_le_bytes(bytes[..8].try_into().expect("checked len"));
    manifest::parse_manifest_bytes(slot, &bytes[8..])
        .with_context(|| format!("parse persisted manifest {}", path.display()))
}

/// Reopen a previously-built store. `None` means reuse is forbidden and the
/// caller must perform a fresh network snapshot bootstrap.
pub fn open_store(extract_dir: &Path, owners: &[Pubkey]) -> anyhow::Result<Option<AccountsStore>> {
    let db_dir = extract_dir.join("db");
    match AccountsStore::open(&db_dir, owners) {
        Ok(store) => Ok(Some(store)),
        Err(bm_store::StoreError::FreshSnapshotRequired { reason, .. }) => {
            tracing::warn!(%reason, "existing store is not reusable; forcing a fresh network snapshot");
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

fn normalize_owner_set(owners: &[Pubkey]) -> anyhow::Result<Vec<Pubkey>> {
    let mut owners = owners.to_vec();
    owners.sort_unstable();
    owners.dedup();
    anyhow::ensure!(
        owners.len() <= u16::MAX as usize,
        "configured owner count {} exceeds {}",
        owners.len(),
        u16::MAX,
    );
    Ok(owners)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_lock_covers_bootstrap_before_db_exists() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let first = lock_store_lifecycle(&extract).unwrap();
        assert!(lock_store_lifecycle(&extract).is_err());
        drop(first);
        lock_store_lifecycle(&extract).unwrap();
    }

    #[test]
    fn persisted_manifest_is_required_and_must_parse() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let db = extract.join("db");
        std::fs::create_dir_all(&db).unwrap();

        assert!(load_manifest_seed(&extract).is_err());
        std::fs::write(db.join(MANIFEST_FILE), 42u64.to_le_bytes()).unwrap();
        assert!(load_manifest_seed(&extract).is_err());
        let mut corrupt = 42u64.to_le_bytes().to_vec();
        corrupt.extend_from_slice(b"not a manifest");
        std::fs::write(db.join(MANIFEST_FILE), corrupt).unwrap();
        assert!(load_manifest_seed(&extract).is_err());
    }

    #[test]
    fn read_only_open_does_not_make_store_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let store = open_store(&extract, &[]).unwrap().expect("new empty store");
        drop(store);
        assert!(open_store(&extract, &[]).unwrap().is_some());
    }

    #[test]
    fn mutated_store_without_checkpoint_requests_fresh_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let store = open_store(&extract, &[]).unwrap().expect("new empty store");
        store.commit_slot(1, &[], &[], None).unwrap();
        drop(store);
        assert!(open_store(&extract, &[]).unwrap().is_none());
    }
}
