mod av;
mod bytes;
mod discover;
mod fetch;
pub mod manifest;
mod merge;
pub mod metrics;
mod stake_capture;
pub mod status_cache;
pub mod status_codec;
mod unpack;
mod verify;

pub use bm_store::{AccountView, AccountsStore};
pub use manifest::ManifestSeed;
pub use stake_capture::{CaptureWriter, CapturedStakeAccount};
pub use status_cache::{BootstrapStatusCache, load_bootstrap_status_cache};

/// The persisted manifest blob, kept alongside the extracted store so the
/// runtime can rebuild the `ManifestSeed` after the `.tar.zst` is deleted.
const MANIFEST_FILE: &str = "manifest.bin";
const STORE_LOCK_FILE: &str = ".store.lock";
/// Written after bootstrap account-image verification succeeds and before
/// `bank_slot` publishes the store: `"<slot>\\n<lt-checksum base58>\\n"`.
/// Purely evidentiary today — reuse is NOT gated on it (see `open_store`).
const IMAGE_VERIFIED_FILE: &str = "image_verified";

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
        let mut selected = None;
        for archive_path in archive_paths {
            // Local archives are identified by their filename: bind each
            // archive's bank manifest to the (slot, hash) its name carries
            // (the same check the streaming path runs against discovery).
            let (name_slot, name_hash) = parse_archive_identity(archive_path)?;
            // Drop full bank inputs before retaining any incremental bytes.
            let previous_slot = selected
                .take()
                .map(|out: unpack::UnpackOutput| out.bank_slot);
            tracing::info!(archive = %archive_path.display(), "extracting snapshot archive");
            let f = std::fs::File::open(archive_path)
                .with_context(|| format!("open {}", archive_path.display()))?;
            let out = unpack::unpack_archive(f, tx, None)?;
            require_archive_identity(&out, name_slot, name_hash, "local")?;
            if let Some(previous_slot) = previous_slot {
                require_newer_archive(previous_slot, out.bank_slot)?;
            }
            selected = Some(out);
        }
        Ok(selected.expect("archive_paths non-empty"))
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
            let full_slot = out_full.bank_slot;
            // Bind the streamed bytes to the discovered name before extending
            // them: a peer serving different content under the probed name
            // would otherwise rebuild the whole base from an archive nobody
            // selected.
            require_archive_identity(
                &out_full,
                discovered.full_slot,
                discovered.full_hash,
                "full",
            )?;
            drop(out_full);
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

            require_newer_archive(full_slot, out_incr.bank_slot)?;
            Ok(out_incr)
        });
        match attempt {
            Ok(store) => return Ok(store),
            // A rolled base means NO peer can extend this full — retrying the
            // next full peer would just re-download ~470 GB to the same dead
            // end. Bail immediately; a re-run re-discovers a fresh pair.
            Err(e) if e.downcast_ref::<BaseRolled>().is_some() => return Err(e),
            // Wrong bytes under the right name: a mismatch this early usually
            // means consensus-level wrong content (every ranked peer would
            // serve the same dead end), so retrying burns the list re-downloading
            // ~470 GB copies. A single lying peer serving wrong bytes under the
            // right name would wedge this attempt too — an availability
            // trade-off accepted for fail-closed bandwidth safety; a re-run
            // re-discovers. Bail immediately.
            Err(e) if e.downcast_ref::<IdentityMismatch>().is_some() => return Err(e),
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

/// Signals that the bytes extracted from a named snapshot archive do not
/// match the archive's filename identity: the bank manifest inside describes
/// a different slot or a different snapshot hash than the name claims
/// (agave's startup `bank.get_snapshot_hash() == archive hash` check).
/// Mirrors [`BaseRolled`]: the failure is content-wide — every ranked peer
/// serves the same (slot, hash) file — so [`fetch_and_unpack`] bails instead
/// of burning the ranked list re-downloading identical wrong bytes.
#[derive(Debug)]
struct IdentityMismatch {
    kind: &'static str,
    name_slot: Slot,
    name_hash: Hash,
    manifest_slot: Slot,
    manifest_snapshot_hash: Hash,
}

impl std::fmt::Display for IdentityMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} snapshot archive identity mismatch: archive named slot {} hash {} carries a \
             bank manifest for slot {} hash {}; the bytes do not match their name, so no peer \
             can serve the expected content under it",
            self.kind,
            self.name_slot,
            self.name_hash,
            self.manifest_slot,
            self.manifest_snapshot_hash
        )
    }
}

impl std::error::Error for IdentityMismatch {}

/// `(slot, snapshot_hash)` identity encoded in a local archive's filename.
/// Local bootstrap inputs are always discovery-named archives.
fn parse_archive_identity(archive_path: &Path) -> anyhow::Result<(Slot, Hash)> {
    let name = archive_path
        .file_name()
        .and_then(|n| n.to_str())
        .with_context(|| format!("snapshot archive path {}", archive_path.display()))?;
    if let Some(parsed) = discover::parse_full_snapshot_name(name) {
        return Ok((parsed.slot, parsed.hash));
    }
    if let Some(parsed) = discover::parse_incremental_snapshot_name(name) {
        return Ok((parsed.slot, parsed.hash));
    }
    anyhow::bail!("snapshot archive {name:?} is not a named full/incremental snapshot");
}

/// Bind one extracted archive to its filename identity: its bank manifest
/// must describe exactly `(name_slot, name_hash)`. Consumes the manifest via
/// the shared parser (full validation, not just a field peek) so a malformed
/// manifest fails here rather than at store-publish time.
fn require_archive_identity(
    out: &unpack::UnpackOutput,
    name_slot: Slot,
    name_hash: Hash,
    kind: &'static str,
) -> anyhow::Result<()> {
    let (manifest_slot, blob) = out
        .manifest
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("{kind} snapshot archive carried no bank manifest"))?;
    let seed = manifest::parse_manifest_bytes(*manifest_slot, blob)
        .with_context(|| format!("parse {kind} snapshot manifest slot {manifest_slot}"))?;
    if seed.bank_slot != name_slot || seed.snapshot_hash() != name_hash {
        return Err(IdentityMismatch {
            kind,
            name_slot,
            name_hash,
            manifest_slot: seed.bank_slot,
            manifest_snapshot_hash: seed.snapshot_hash(),
        }
        .into());
    }
    Ok(())
}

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
                    // Same name-binding as the full: the re-resolved bucket
                    // name is the identity every peer agreed on, so content
                    // disagreeing with it is fatal for the whole attempt,
                    // not a reason to try the next peer in the bucket.
                    require_archive_identity(&out, name.slot, name.hash, "incremental")?;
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
    ) -> anyhow::Result<unpack::UnpackOutput>,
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
    let unpack::UnpackOutput {
        bank_slot,
        manifest,
        status_cache,
    } = feed_res?;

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
    let seed = manifest::parse_manifest_bytes(manifest_slot, &blob)
        .with_context(|| format!("validate captured manifest slot {manifest_slot}"))?;
    anyhow::ensure!(
        bank_slot == seed.bank_slot,
        "archive bank slot differs from selected manifest"
    );
    let bootstrap_status = BootstrapStatusCache {
        root_slot: seed.bank_slot,
        bank_hash: seed.bank_hash,
        block_id: seed.block_id,
        wire: status_cache.ok_or_else(|| anyhow::anyhow!(
            "selected snapshot archive missing snapshots/status_cache; no full-snapshot fallback"))?,
    };
    // The base index is readable before publishing bank_slot. Validate against
    // the selected full+incremental account image, not the full's SlotHistory.
    tracing::info!(
        slot = seed.bank_slot,
        "validating snapshot account image (status cache, lt-hash, capitalization)"
    );
    {
        let base = AccountsStore::open(&db_dir, owners)?;
        let history_account = base
            .get(&solana_sdk_ids::sysvar::slot_history::id())?
            .ok_or_else(|| anyhow::anyhow!("snapshot missing SlotHistory sysvar"))?;
        let history: solana_slot_history::SlotHistory =
            wincode::deserialize(&history_account.data)?;
        status_codec::validate_wire(&bootstrap_status.wire, seed.bank_slot, &history)
            .map_err(anyhow::Error::msg)?;
        // Account-image verification gate: the base index now holds the FINAL
        // merged full+incremental winner set; it must reproduce the selected
        // manifest's accounts lt-hash and capitalization before anything
        // durable publishes the store. A failure here leaves no manifest,
        // status cache, or bank_slot — the store is never reusable and the
        // next run rebuilds from scratch (fail-closed).
        let image = verify::verify(&base, &seed)?;
        write_image_verified(&db_dir, seed.bank_slot, &image.lt)?;
    }
    persist_manifest_bytes(&db_dir, manifest_slot, &blob)?;
    bootstrap_status.persist(&db_dir)?;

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

/// Account rows merge, but all bank inputs are replaced as a unit. Never
/// combine an incremental manifest with a full snapshot's status cache.
fn require_newer_archive(previous_slot: Slot, next_slot: Slot) -> anyhow::Result<()> {
    anyhow::ensure!(
        next_slot > previous_slot,
        "snapshot archives must be full then newer incremental"
    );
    Ok(())
}

/// Write the manifest blob to `<db>/manifest.bin` as `slot (u64 LE) || blob`.
fn persist_manifest_bytes(db_dir: &Path, slot: Slot, blob: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    let mut file = File::create(db_dir.join(MANIFEST_FILE))
        .with_context(|| format!("persist manifest to {}", db_dir.display()))?;
    file.write_all(&slot.to_le_bytes())?;
    file.write_all(blob)?;
    file.sync_all()?;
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
    let seed = manifest::parse_manifest_bytes(slot, &bytes[8..])
        .with_context(|| format!("parse persisted manifest {}", path.display()))?;
    // Existing startup callers already require this API. Refuse legacy missing
    // status input here, before they can construct a replay driver.
    status_cache::verify_bootstrap_status_cache(
        extract_dir,
        seed.bank_slot,
        seed.bank_hash,
        seed.block_id,
    )?;
    Ok(seed)
}

/// Write the post-verification stamp `<db>/meta/image_verified` as
/// `"<slot>\\n<lt-checksum base58>\\n"`. Written BEFORE `bank_slot`, so every
/// reusable (published) store carries one; purely evidentiary — reuse is not
/// gated on it because stores hand-built through `bm_store` bootstrap helpers
/// (test fixtures, boundary harnesses) legitimately have no extracted image
/// to verify. See `open_store`.
fn write_image_verified(
    db_dir: &Path,
    slot: Slot,
    lt: &solana_lattice_hash::lt_hash::LtHash,
) -> anyhow::Result<()> {
    let path = db_dir.join("meta").join(IMAGE_VERIFIED_FILE);
    std::fs::write(&path, format!("{slot}\n{}\n", lt.checksum()))
        .with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

/// Reopen a previously-built store. `None` means reuse is forbidden and the
/// caller must perform a fresh network snapshot bootstrap.
pub fn open_store(extract_dir: &Path, owners: &[Pubkey]) -> anyhow::Result<Option<AccountsStore>> {
    let db_dir = extract_dir.join("db");
    match AccountsStore::open(&db_dir, owners) {
        Ok(store) => {
            if store.bank_slot() != 0 {
                let stamp_path = db_dir.join("meta").join(IMAGE_VERIFIED_FILE);
                match std::fs::read_to_string(&stamp_path) {
                    Ok(stamp) => {
                        tracing::debug!(
                            bank_slot = store.bank_slot(),
                            image_verified = stamp.trim(),
                            "reopening snapshot store with verified account image",
                        );
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        tracing::debug!(
                            bank_slot = store.bank_slot(),
                            "reopening snapshot store without an image-verification stamp \
                             (hand-built or pre-verification store); stamp is evidentiary, \
                             reuse is not gated on it",
                        );
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not read snapshot image-verification stamp");
                    }
                }
            }
            Ok(Some(store))
        }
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

    /// One hand-built append-vec account. `rent_epoch` is not hashed (pinned
    /// `lt_hash_account` covers lamports/data/executable/owner/pubkey only).
    #[derive(Clone)]
    struct TestAccount {
        pubkey: Pubkey,
        lamports: u64,
        owner: Pubkey,
        executable: bool,
        data: Vec<u8>,
    }

    fn test_account(pubkey: Pubkey, lamports: u64, data: &[u8]) -> TestAccount {
        TestAccount {
            pubkey,
            lamports,
            owner: Pubkey::new_from_array([3; 32]),
            executable: false,
            data: data.to_vec(),
        }
    }

    fn history_account(history: &solana_slot_history::SlotHistory) -> TestAccount {
        TestAccount {
            pubkey: solana_sdk_ids::sysvar::slot_history::id(),
            lamports: 1,
            owner: solana_sdk_ids::sysvar::id(),
            executable: false,
            data: wincode::serialize(history).unwrap(),
        }
    }

    /// The accounts an archive's append-vec carries: the SlotHistory sysvar
    /// (required by store validation) plus the fixture extras.
    fn archive_accounts(
        history: &solana_slot_history::SlotHistory,
        extras: &[TestAccount],
    ) -> Vec<TestAccount> {
        let mut accounts = vec![history_account(history)];
        accounts.extend(extras.iter().cloned());
        accounts
    }

    /// Predict the merge's base winners: incremental records (newer storage
    /// slot) shadow full records by pubkey; a zero-lamport winner is dropped
    /// entirely — the full's older version does NOT resurface (merge.rs
    /// dedups before its zero-lamport drop).
    fn winners_of(full: &[TestAccount], incr: &[TestAccount]) -> Vec<TestAccount> {
        let mut merged = full.to_vec();
        for account in incr {
            match merged.iter_mut().find(|e| e.pubkey == account.pubkey) {
                Some(existing) => *existing = account.clone(),
                None => merged.push(account.clone()),
            }
        }
        merged.into_iter().filter(|a| a.lamports != 0).collect()
    }

    /// Fold the same ImageFold the production verification uses — fixture
    /// manifests are seeded from actual winners, never test constants.
    fn image_of(accounts: &[TestAccount]) -> verify::ImageFold {
        let mut fold = verify::ImageFold::new();
        for account in accounts {
            fold.mix_account(
                &account.pubkey,
                account.lamports,
                u64::MAX,
                &account.owner,
                account.executable,
                &account.data,
            );
        }
        fold
    }

    /// One agave-layout append-vec record: 48B StoredMeta + 56B (u64-padded)
    /// AccountMeta + 32B legacy AccountHash + data, u64-aligned.
    fn push_av_record(buf: &mut Vec<u8>, account: &TestAccount) {
        let start = buf.len();
        buf.extend_from_slice(&0u64.to_le_bytes()); // write_version
        buf.extend_from_slice(&(account.data.len() as u64).to_le_bytes());
        buf.extend_from_slice(account.pubkey.as_ref());
        buf.extend_from_slice(&account.lamports.to_le_bytes());
        buf.extend_from_slice(&u64::MAX.to_le_bytes()); // rent_epoch
        buf.extend_from_slice(account.owner.as_ref());
        buf.push(account.executable as u8);
        buf.extend_from_slice(&[0u8; 7]);
        buf.extend_from_slice(&[0u8; 32]); // legacy AccountHash
        buf.extend_from_slice(&account.data);
        let unaligned = buf.len() - start;
        let pad = ((unaligned + 7) & !7) - unaligned;
        buf.extend(std::iter::repeat_n(0u8, pad));
    }

    /// Build one `.tar.zst` snapshot archive carrying `accounts` (the
    /// SlotHistory sysvar is already among them) and a manifest seeded with
    /// `(lt, cap)` — fixtures pass the honest fold of their winners, tamper
    /// fixtures pass a lie.
    fn status_archive(
        slot: Slot,
        status: Option<&[u8]>,
        accounts: &[TestAccount],
        lt: &verify::LtArray,
        cap: u64,
    ) -> Vec<u8> {
        let manifest = manifest::manifest_bytes_with_image(
            slot,
            Some(Hash::new_from_array([slot as u8; 32])),
            lt,
            cap,
        );
        let mut av = Vec::new();
        for account in accounts {
            push_av_record(&mut av, account);
        }
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        {
            let mut tar = tar::Builder::new(&mut encoder);
            let mut entries = vec![
                ("version".into(), b"1.2.0".as_slice()),
                (format!("snapshots/{slot}/{slot}"), manifest.as_slice()),
                (format!("accounts/{slot}.0"), av.as_slice()),
            ];
            if let Some(status) = status {
                entries.push(("snapshots/status_cache".into(), status));
            }
            for (path, bytes) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(bytes.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                tar.append_data(&mut header, path, bytes).unwrap();
            }
            tar.finish().unwrap();
        }
        encoder.finish().unwrap()
    }

    /// The standard full(2)+incremental(5) fixture pair with honest
    /// winner-derived manifests. Returns `(full, incremental, full_hash,
    /// incr_hash)` — the hashes are each manifest's own `snapshot_hash()`,
    /// i.e. the identity a correctly named archive carries in its filename.
    fn fixture_pair(
        full_extras: &[TestAccount],
        incr_extras: &[TestAccount],
    ) -> (Vec<u8>, Vec<u8>, Hash, Hash) {
        let mut history = solana_slot_history::SlotHistory::default();
        history.add(2);
        let full_wire = status_codec::encode(&[(0, true, vec![]), (2, true, vec![])]).unwrap();
        let full_accounts = archive_accounts(&history, full_extras);
        let full_image = image_of(&full_accounts);
        let full = status_archive(
            2,
            Some(&full_wire),
            &full_accounts,
            &full_image.lt_elements(),
            full_image.capitalization(),
        );
        history.add(5);
        let incr_wire =
            status_codec::encode(&[(0, true, vec![]), (2, true, vec![]), (5, true, vec![])])
                .unwrap();
        let incr_accounts = archive_accounts(&history, incr_extras);
        let winners = winners_of(&full_accounts, &incr_accounts);
        let incr_image = image_of(&winners);
        let incr = status_archive(
            5,
            Some(&incr_wire),
            &incr_accounts,
            &incr_image.lt_elements(),
            incr_image.capitalization(),
        );
        (
            full,
            incr,
            full_image.snapshot_hash_for_name(),
            incr_image.snapshot_hash_for_name(),
        )
    }

    /// Write a fixture pair under identity-correct archive names.
    fn write_named_pair(
        dir: &std::path::Path,
        full: &[u8],
        incr: &[u8],
        full_hash: Hash,
        incr_hash: Hash,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let full_path = dir.join(format!("snapshot-2-{full_hash}.tar.zst"));
        let incr_path = dir.join(format!("incremental-snapshot-2-5-{incr_hash}.tar.zst"));
        std::fs::write(&full_path, full).unwrap();
        std::fs::write(&incr_path, incr).unwrap();
        (full_path, incr_path)
    }

    #[test]
    fn full_incremental_replaces_all_bank_inputs_before_ready_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let (full, incr, full_hash, incr_hash) = fixture_pair(&[], &[]);
        let (full_path, incr_path) =
            write_named_pair(dir.path(), &full, &incr, full_hash, incr_hash);
        let extract = dir.path().join("extracted");
        let store = unpack(&[full_path.clone(), incr_path.clone()], &extract, &[]).unwrap();
        assert_eq!(store.bank_slot(), 5);
        let seed = load_manifest_seed(&extract).unwrap();
        assert_eq!(seed.bank_slot, 5);
        assert_eq!(seed.block_id, Hash::new_from_array([5; 32]));
        let status =
            load_bootstrap_status_cache(&extract, 5, seed.bank_hash, seed.block_id).unwrap();
        assert_eq!(
            status.wire,
            status_codec::encode(&[(0, true, vec![]), (2, true, vec![]), (5, true, vec![])])
                .unwrap()
        );
        drop(store);

        // Missing incremental input cannot borrow the full cache. No ready stamp
        // is published, and failure leaves the compressed source files intact.
        let mut history = solana_slot_history::SlotHistory::default();
        history.add(2);
        history.add(5);
        let missing_accounts = archive_accounts(&history, &[]);
        let missing = status_archive(
            5,
            None,
            &missing_accounts,
            &verify::ImageFold::new().lt_elements(),
            0,
        );
        std::fs::write(&full_path, &full).unwrap();
        std::fs::write(&incr_path, missing).unwrap();
        let bad_extract = dir.path().join("missing-status");
        assert!(unpack(&[full_path.clone(), incr_path.clone()], &bad_extract, &[]).is_err());
        assert!(!bad_extract.join("db/meta/bank_slot").exists());
        assert!(full_path.exists() && incr_path.exists());

        // Present-but-wrong incremental roots cannot fall back either.
        let wrong = status_archive(
            5,
            Some(&status_codec::encode(&[(0, true, vec![]), (2, true, vec![])]).unwrap()),
            &missing_accounts,
            &verify::ImageFold::new().lt_elements(),
            0,
        );
        std::fs::write(&incr_path, wrong).unwrap();
        let wrong_extract = dir.path().join("wrong-status");
        assert!(unpack(&[full_path, incr_path], &wrong_extract, &[]).is_err());
        assert!(!wrong_extract.join("db/meta/bank_slot").exists());
        assert!(
            !wrong_extract
                .join("db")
                .join(status_cache::BOOTSTRAP_STATUS_FILE)
                .exists()
        );
    }

    /// Happy path: honest fixture (manifest seeds recomputed from actual
    /// winners via the same fold the production gate uses) bootstraps, gets
    /// the image-verification stamp, and serves winners from the base.
    #[test]
    fn bootstrap_verifies_merged_image_and_stamps_meta() {
        let dir = tempfile::tempdir().unwrap();
        let a = test_account(Pubkey::new_unique(), 10, b"full-a");
        let b = test_account(Pubkey::new_unique(), 7, b"incr-b");
        let (full, incr, full_hash, incr_hash) =
            fixture_pair(std::slice::from_ref(&a), std::slice::from_ref(&b));
        let (full_path, incr_path) =
            write_named_pair(dir.path(), &full, &incr, full_hash, incr_hash);
        let extract = dir.path().join("extracted");

        let store = unpack(&[full_path, incr_path], &extract, &[]).unwrap();
        assert_eq!(store.bank_slot(), 5);
        assert_eq!(store.get(&a.pubkey).unwrap().unwrap().lamports, 10);
        assert_eq!(store.get(&b.pubkey).unwrap().unwrap().data, b"incr-b");

        let stamp = std::fs::read_to_string(extract.join("db/meta").join(IMAGE_VERIFIED_FILE))
            .expect("verification stamp");
        let mut lines = stamp.lines();
        assert_eq!(lines.next(), Some("5"));
        let checksum = lines.next().expect("lt checksum line");
        assert_eq!(bs58::decode(checksum).into_vec().unwrap().len(), 32);
        assert_eq!(lines.next(), None);
        // The stamp precedes bank_slot: a published store always carries both.
        assert!(extract.join("db/meta/bank_slot").exists());
    }

    /// One tampered winner byte (AV data disagrees with the manifest's honest
    /// seed) fails the lattice gate before anything durable publishes. The
    /// tampered record is the INCREMENTAL's winner for that pubkey; the
    /// manifest and archive names are derived from the untampered image, so
    /// the identity binding passes and the image verification catches it.
    #[test]
    fn tampered_winner_byte_fails_lattice_and_publishes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let a = test_account(Pubkey::new_unique(), 10, b"honest-data");
        let mut tampered = a.clone();
        tampered.data[0] ^= 0x80;
        let (full, _, full_hash, incr_hash) = fixture_pair(&[], std::slice::from_ref(&a));
        // Honest manifest over the untampered winner set...
        let mut h2 = solana_slot_history::SlotHistory::default();
        h2.add(2);
        let full_side = archive_accounts(&h2, &[]);
        let mut h5 = solana_slot_history::SlotHistory::default();
        h5.add(2);
        h5.add(5);
        let winners = winners_of(&full_side, &archive_accounts(&h5, std::slice::from_ref(&a)));
        let honest_image = image_of(&winners);
        // ...but the incremental's append-vec carries the tampered record.
        let tampered_accounts = archive_accounts(&h5, &[tampered]);
        let incr = status_archive(
            5,
            Some(
                &status_codec::encode(&[(0, true, vec![]), (2, true, vec![]), (5, true, vec![])])
                    .unwrap(),
            ),
            &tampered_accounts,
            &honest_image.lt_elements(),
            honest_image.capitalization(),
        );
        let (full_path, incr_path) =
            write_named_pair(dir.path(), &full, &incr, full_hash, incr_hash);
        let extract = dir.path().join("extracted");

        let error = unpack(&[full_path, incr_path], &extract, &[])
            .err()
            .expect("tampered winner must fail the lattice gate");
        let error = format!("{error:#}");
        assert!(error.contains("lattice"), "{error}");
        assert!(!extract.join("db/meta/bank_slot").exists());
        assert!(!extract.join("db/meta").join(IMAGE_VERIFIED_FILE).exists());
    }

    /// Capitalization off-by-one in the manifest fails closed with the
    /// MismatchedCapitalization shape and publishes nothing.
    #[test]
    fn capitalization_off_by_one_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let a = test_account(Pubkey::new_unique(), 10, b"data");
        let (full, _, full_hash, incr_hash) = fixture_pair(std::slice::from_ref(&a), &[]);
        // Same incremental winners as the honest pair, cap inflated by one.
        let mut history = solana_slot_history::SlotHistory::default();
        history.add(2);
        history.add(5);
        let incr_accounts = archive_accounts(&history, &[]);
        let mut full_history = solana_slot_history::SlotHistory::default();
        full_history.add(2);
        let full_accounts = archive_accounts(&full_history, std::slice::from_ref(&a));
        let winners = winners_of(&full_accounts, &incr_accounts);
        let image = image_of(&winners);
        let incr = status_archive(
            5,
            Some(
                &status_codec::encode(&[(0, true, vec![]), (2, true, vec![]), (5, true, vec![])])
                    .unwrap(),
            ),
            &incr_accounts,
            &image.lt_elements(),
            image.capitalization() + 1,
        );
        let (full_path, incr_path) =
            write_named_pair(dir.path(), &full, &incr, full_hash, incr_hash);
        let extract = dir.path().join("extracted");

        let error = unpack(&[full_path, incr_path], &extract, &[])
            .err()
            .expect("inflated capitalization must fail closed");
        let error = format!("{error:#}");
        assert!(error.contains("capitalization"), "{error}");
        assert!(!extract.join("db/meta/bank_slot").exists());
        assert!(!extract.join("db/meta").join(IMAGE_VERIFIED_FILE).exists());
    }

    /// Winner semantics: an incremental record shadows the full's older
    /// record; a zero-lamport incremental winner is excluded outright (the
    /// full's old value does NOT resurface). The honest seed computed from
    /// exactly that winner set passes the verification gate.
    #[test]
    fn winner_semantics_incremental_shadows_and_zero_lamport_excluded() {
        let dir = tempfile::tempdir().unwrap();
        let a_full = test_account(Pubkey::new_unique(), 10, b"full-data");
        let z = test_account(Pubkey::new_unique(), 50, b"z-full");
        let a_incr = {
            let mut newer = test_account(a_full.pubkey, 20, b"incr-data");
            newer.executable = true;
            newer
        };
        let z_zero = test_account(z.pubkey, 0, b"");
        let (full, incr, full_hash, incr_hash) =
            fixture_pair(&[a_full.clone(), z.clone()], &[a_incr.clone(), z_zero]);
        let (full_path, incr_path) =
            write_named_pair(dir.path(), &full, &incr, full_hash, incr_hash);
        let extract = dir.path().join("extracted");

        let store = unpack(&[full_path, incr_path], &extract, &[]).unwrap();
        let view = store.get(&a_full.pubkey).unwrap().expect("shadowed winner");
        assert_eq!(view.lamports, 20);
        assert_eq!(view.data, b"incr-data");
        assert!(view.executable);
        assert!(
            store.get(&z.pubkey).unwrap().is_none(),
            "zero-lamport incremental winner excludes the account entirely"
        );
    }

    /// Local archives are bound to their filenames: a pair renamed to hashes
    /// their manifests do not carry is refused with the same identity error
    /// the streaming path uses — the honest names round-trip through
    /// `snapshot_hash()` and are accepted by the same fixtures.
    #[test]
    fn local_archive_identity_mismatch_on_wrong_hash_fails() {
        let dir = tempfile::tempdir().unwrap();
        let (full, incr, _, _) = fixture_pair(&[], &[]);
        let wrong_hash = Hash::new_from_array([0x99; 32]);
        let full_name = format!("snapshot-2-{wrong_hash}.tar.zst");
        let incr_name = format!("incremental-snapshot-2-5-{wrong_hash}.tar.zst");
        let archives = dir.path().join("archives");
        std::fs::create_dir_all(&archives).unwrap();
        std::fs::write(archives.join(&full_name), &full).unwrap();
        std::fs::write(archives.join(&incr_name), incr).unwrap();
        let extract = dir.path().join("extracted");

        let error = unpack(
            &find_archive(&archives).expect("pair present"),
            &extract,
            &[],
        )
        .err()
        .expect("renamed archives must fail identity");
        assert!(error.to_string().contains("identity mismatch"), "{error:#}");
        assert!(!extract.join("db/meta/bank_slot").exists());
    }

    /// Streaming happy path end-to-end over a throttled loopback server:
    /// ranked download of the named full, re-resolved incremental, identity
    /// binding by `snapshot_hash()`, scatter/merge, image verification, and
    /// stamp — the archive names are derived from the manifests' own
    /// `snapshot_hash()` round-trip.
    #[test]
    fn streamed_bootstrap_verifies_image_and_identity() {
        let a = test_account(Pubkey::new_unique(), 10, b"full-a");
        let b = test_account(Pubkey::new_unique(), 7, b"incr-b");
        let (full, incr, full_hash, incr_hash) =
            fixture_pair(std::slice::from_ref(&a), std::slice::from_ref(&b));

        let full_name = format!("snapshot-2-{full_hash}.tar.zst");
        let incr_name = format!("incremental-snapshot-2-5-{incr_hash}.tar.zst");
        let (addr, _hits, stop) = discover::serving_server(
            vec![(full_name.clone(), full), (incr_name.clone(), incr)],
            Duration::from_millis(80),
        );

        let pair = SnapshotPair {
            full_slot: 2,
            full_hash,
            incremental_slot: 5,
            incremental_hash: incr_hash,
            peers: vec![(Pubkey::new_unique(), addr)],
        };
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let store = fetch_and_unpack(pair, &extract, Duration::from_secs(5), 0, None, &[]).unwrap();
        assert_eq!(store.bank_slot(), 5);
        assert!(extract.join("db/meta").join(IMAGE_VERIFIED_FILE).exists());
        assert_eq!(store.get(&a.pubkey).unwrap().unwrap().data, b"full-a");
        assert_eq!(store.get(&b.pubkey).unwrap().unwrap().data, b"incr-b");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// A full whose bytes disagree with the probed name (manifest describes a
    /// different slot) bails immediately: the slower second peer — serving
    /// the correct content under the same name — is never streamed again
    /// after its rank probe.
    #[test]
    fn full_identity_mismatch_bails_without_trying_remaining_peers() {
        // Peer A: honest slot-3 content served under the slot-2 name both
        // peers share.
        let mut history3 = solana_slot_history::SlotHistory::default();
        history3.add(3);
        let bad_accounts = archive_accounts(&history3, &[]);
        let bad_image = image_of(&bad_accounts);
        let bad_full = status_archive(
            3,
            Some(&status_codec::encode(&[(0, true, vec![]), (3, true, vec![])]).unwrap()),
            &bad_accounts,
            &bad_image.lt_elements(),
            bad_image.capitalization(),
        );

        // Peer B: the correct slot-2 full that would bootstrap if retried.
        let (good_full, _, _, _) = fixture_pair(&[], &[]);
        let mut history2 = solana_slot_history::SlotHistory::default();
        history2.add(2);
        let good_accounts = archive_accounts(&history2, &[]);
        let good_hash = image_of(&good_accounts).snapshot_hash_for_name();
        let full_name = format!("snapshot-2-{good_hash}.tar.zst");

        let (addr_a, hits_a, stop_a) = discover::serving_server(
            vec![(full_name.clone(), bad_full)],
            Duration::from_millis(80),
        );
        let (addr_b, hits_b, stop_b) = discover::serving_server(
            vec![(full_name.clone(), good_full)],
            Duration::from_millis(300),
        );

        let pair = SnapshotPair {
            full_slot: 2,
            full_hash: good_hash,
            incremental_slot: 5,
            incremental_hash: Hash::new_unique(),
            peers: vec![
                (Pubkey::new_unique(), addr_a),
                (Pubkey::new_unique(), addr_b),
            ],
        };
        let dir = tempfile::tempdir().unwrap();
        let error = fetch_and_unpack(
            pair,
            &dir.path().join("extracted"),
            Duration::from_secs(5),
            0,
            None,
            &[],
        )
        .err()
        .expect("identity mismatch must fail the whole fetch");
        assert!(error.to_string().contains("identity mismatch"), "{error:#}");
        assert!(error.to_string().contains("full"), "{error:#}");
        // Peer A: rank probe + one full stream. Peer B: rank probe only —
        // no second full download, no incremental.
        assert_eq!(
            hits_a[&full_name].load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        assert_eq!(
            hits_b[&full_name].load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        stop_a.store(true, std::sync::atomic::Ordering::Relaxed);
        stop_b.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// An incremental whose bytes disagree with the re-resolved bucket name
    /// bails immediately without trying the bucket's remaining peer.
    #[test]
    fn incremental_identity_mismatch_bails_without_peer_retry() {
        // Honest full for slot 2, shared name derived from its own image.
        let (full, _, full_hash, _) = fixture_pair(&[], &[]);
        let full_name = format!("snapshot-2-{full_hash}.tar.zst");

        // Named incremental slot 5 whose content manifest describes slot 6.
        let mut history6 = solana_slot_history::SlotHistory::default();
        history6.add(2);
        history6.add(6);
        let bad_accounts = archive_accounts(&history6, &[]);
        let bad_image = image_of(&bad_accounts);
        let bad_incr = status_archive(
            6,
            Some(
                &status_codec::encode(&[(0, true, vec![]), (2, true, vec![]), (6, true, vec![])])
                    .unwrap(),
            ),
            &bad_accounts,
            &bad_image.lt_elements(),
            bad_image.capitalization(),
        );
        let incr_hash = Hash::new_from_array([0xCD; 32]);
        let incr_name = format!("incremental-snapshot-2-5-{incr_hash}.tar.zst");

        let (addr_a, hits_a, stop_a) = discover::serving_server(
            vec![(full_name.clone(), full), (incr_name.clone(), bad_incr)],
            Duration::from_millis(80),
        );
        // Peer B redirects to the same bucket name; if the attempt wrongly
        // retried, it would stream B's body next.
        let (good_full, good_incr, _, _) = fixture_pair(&[], &[]);
        let (addr_b, hits_b, stop_b) = discover::serving_server(
            vec![(full_name, good_full), (incr_name.clone(), good_incr)],
            Duration::from_millis(300),
        );

        let pair = SnapshotPair {
            full_slot: 2,
            full_hash,
            incremental_slot: 5,
            incremental_hash: incr_hash,
            peers: vec![
                (Pubkey::new_unique(), addr_a),
                (Pubkey::new_unique(), addr_b),
            ],
        };
        let dir = tempfile::tempdir().unwrap();
        let error = fetch_and_unpack(
            pair,
            &dir.path().join("extracted"),
            Duration::from_secs(5),
            0,
            None,
            &[],
        )
        .err()
        .expect("identity mismatch must fail the whole fetch");
        assert!(error.to_string().contains("identity mismatch"), "{error:#}");
        assert!(error.to_string().contains("incremental"), "{error:#}");
        // Exactly ONE incremental body was streamed (bucket peer order is
        // arbitrary, so it may be either peer); the mismatch on those bytes
        // killed the attempt without trying the bucket's second peer.
        let streamed = hits_a[&incr_name].load(std::sync::atomic::Ordering::Relaxed)
            + hits_b[&incr_name].load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(streamed, 1);
        stop_a.store(true, std::sync::atomic::Ordering::Relaxed);
        stop_b.store(true, std::sync::atomic::Ordering::Relaxed);
    }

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
        // A completely parseable manifest still cannot authorize legacy replay
        // if its pristine status-cache input is missing.
        let blob = manifest::test_manifest_bytes(42, Some(Hash::new_from_array([3; 32])));
        persist_manifest_bytes(&db, 42, &blob).unwrap();
        let error = load_manifest_seed(&extract).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("mandatory pristine status input")
        );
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
