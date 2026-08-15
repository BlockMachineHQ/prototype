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
pub use discover::{
    FullSnapshotName, IncrementalSnapshotName, InventoryMatch, InventorySnapshot,
    QualifiedIncremental, SnapshotInventory, parse_full_snapshot_name,
    parse_incremental_snapshot_name, qualify_exact_incremental, qualify_freshest_incremental,
};
pub use fetch::{
    ShortProbe, WatchdogReader, qualified_stream, short_probe_sources, sustain_qualify,
};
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
use crossbeam_channel::bounded;
use solana_clock::Slot;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use std::fmt;
use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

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

/// A native snapshot HTTP source. Gossip sources retain their validator identity;
/// configured sources are base URLs serving Agave's `snapshot.tar.bz2` and
/// `incremental-snapshot.tar.bz2` aliases plus the resolved archive names.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum SnapshotPeer {
    Gossip { pubkey: Pubkey, addr: SocketAddr },
    BaseUrl(String),
}

impl SnapshotPeer {
    pub const FULL_ALIAS: &'static str = "snapshot.tar.bz2";
    pub const INCREMENTAL_ALIAS: &'static str = "incremental-snapshot.tar.bz2";

    pub fn base_url(value: impl Into<String>) -> anyhow::Result<Self> {
        let value = value.into();
        let value = value.trim_end_matches('/');
        anyhow::ensure!(
            value.starts_with("http://") || value.starts_with("https://"),
            "snapshot peer must be an http(s) base URL"
        );
        anyhow::ensure!(
            value.len() > "https://".len() && !value.contains(['?', '#']),
            "snapshot peer must be a base URL without query or fragment"
        );
        Ok(Self::BaseUrl(value.to_owned()))
    }

    pub fn url(&self, path: &str) -> String {
        match self {
            Self::Gossip { addr, .. } => format!("http://{addr}/{path}"),
            Self::BaseUrl(base) => format!("{base}/{path}"),
        }
    }
}

impl fmt::Display for SnapshotPeer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gossip { pubkey, addr } => write!(f, "{pubkey}@{addr}"),
            Self::BaseUrl(url) => f.write_str(url),
        }
    }
}

/// Caller-owned policy for source discovery, HTTP deadlines, qualification,
/// and sustained-transfer enforcement.
#[derive(Clone, Debug)]
pub struct SnapshotPolicy {
    pub seek_timeout: Duration,
    pub seek_poll_interval: Duration,
    pub alias_refresh_interval: Duration,
    pub peer_retention: Duration,
    pub qualification_retry_interval: Duration,
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    pub max_download_duration: Duration,
    pub short_probe_duration: Duration,
    pub sustained_probe_duration: Duration,
    pub sustained_probe_warmup: Duration,
    pub freshness_band_slots: Slot,
    pub finalist_count: usize,
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        Self {
            seek_timeout: Duration::from_secs(30 * 60),
            seek_poll_interval: Duration::from_secs(5),
            alias_refresh_interval: Duration::from_secs(60),
            peer_retention: Duration::from_secs(10 * 60),
            qualification_retry_interval: Duration::from_secs(60),
            request_timeout: Duration::from_secs(8),
            connect_timeout: Duration::from_secs(10),
            max_download_duration: Duration::from_secs(30 * 60),
            short_probe_duration: Duration::from_secs(3),
            sustained_probe_duration: Duration::from_secs(25),
            sustained_probe_warmup: Duration::from_secs(5),
            freshness_band_slots: 2_000,
            finalist_count: 2,
        }
    }
}

impl SnapshotPolicy {
    fn agent(&self) -> ureq::Agent {
        ureq::AgentBuilder::new()
            .timeout(self.request_timeout)
            .timeout_connect(self.connect_timeout)
            .timeout_read(self.request_timeout)
            .timeout_write(Duration::from_secs(5))
            .build()
    }

    fn transfer_agent(&self) -> ureq::Agent {
        ureq::AgentBuilder::new()
            .timeout_connect(self.connect_timeout)
            .timeout_read(Duration::from_secs(30))
            .timeout_write(Duration::from_secs(5))
            .build()
    }

    fn probe_agent(&self) -> ureq::Agent {
        ureq::AgentBuilder::new()
            .timeout_connect(self.connect_timeout)
            .timeout_read(self.request_timeout)
            .timeout_write(Duration::from_secs(5))
            .build()
    }
}

/// An exact archive source proven to satisfy the supplied duration policy.
#[derive(Clone, Debug)]
pub struct QualifiedSource {
    pub peer: SnapshotPeer,
    pub filename: String,
    pub content_length: u64,
    pub kbps: u64,
    pub projected_duration: Duration,
}

#[derive(Clone, Debug)]
pub struct SnapshotPair {
    pub full_slot: Slot,
    pub full_hash: Hash,
    pub incremental_slot: Slot,
    pub incremental_hash: Hash,
    pub peers: Vec<SnapshotPeer>,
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

/// A snapshot pair whose exact full archive has passed speed qualification.
#[derive(Clone, Debug)]
pub struct QualifiedSnapshot {
    pub pair: SnapshotPair,
    pub full_sources: Vec<QualifiedSource>,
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
pub fn unpack(archive_paths: &[PathBuf], extract_dir: &Path) -> anyhow::Result<AccountsStore> {
    anyhow::ensure!(
        !archive_paths.is_empty(),
        "at least one snapshot archive is required"
    );
    tracing::info!(
        archives = archive_paths.len(),
        dest = %extract_dir.display(),
        "extracting snapshot",
    );

    let store = extract_attempt(extract_dir, |tx| {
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
    discovered: QualifiedSnapshot,
    extract_dir: &Path,
    policy: &SnapshotPolicy,
    manifest_tx: Option<crossbeam_channel::Sender<CapturedManifest>>,
) -> anyhow::Result<AccountsStore> {
    let agent = policy.transfer_agent();
    let pair = &discovered.pair;
    tracing::info!(
        qualified = discovered.full_sources.len(),
        total = pair.peers.len(),
        "qualified sources ranked; streaming extract",
    );

    let mut last_err: Option<anyhow::Error> = None;
    let mut full_index = 0;
    let mut incremental_retry: Option<(QualifiedIncremental, usize)> = None;
    while full_index < discovered.full_sources.len() {
        let source = &discovered.full_sources[full_index];
        tracing::info!(
            source = %source.peer,
            probed_KBps = source.kbps,
            projected_secs = source.projected_duration.as_secs(),
            attempt = full_index + 1,
            of = discovered.full_sources.len(),
            "streaming snapshot from qualified source",
        );
        let retry = incremental_retry.take();
        let attempt = extract_attempt(extract_dir, |tx| {
            // Full from this ranked peer; both archives feed one scatter
            // consumer, merge dedups max-slot across them.
            let full = fetch::open_with_agent(&agent, source, policy, "full")?;
            let out_full = unpack::unpack_archive(full, tx, manifest_tx.as_ref())?;
            fetch::mark_download_complete("full");
            // Now that the full is in hand, re-resolve the FRESHEST incremental
            // (base_slot == full.slot) and stream that — not the file named at
            // discovery, which has typically rolled away ~17 min later. This
            // both dodges the 404 AND starts replay ~2500 slots closer to tip.
            let out_incr = stream_latest_incremental(pair, policy, tx, retry)?;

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
            Err(e) if e.downcast_ref::<IncrementalBodyFailed>().is_some() => {
                let failure = e
                    .downcast::<IncrementalBodyFailed>()
                    .expect("downcast checked above");
                tracing::warn!(
                    incremental = %failure.qualified.name.filename(),
                    next_source = failure.next_source + 1,
                    error = %failure.error,
                    "incremental body failed after extraction began; restarting the full extract before failover",
                );
                incremental_retry = Some((failure.qualified, failure.next_source));
                last_err = Some(failure.error);
            }
            Err(e) => {
                tracing::warn!(source = %source.peer, error = %e, "streaming attempt failed; trying next qualified source");
                last_err = Some(e);
                full_index += 1;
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

#[derive(Debug)]
struct IncrementalBodyFailed {
    qualified: QualifiedIncremental,
    next_source: usize,
    error: anyhow::Error,
}

impl std::fmt::Display for IncrementalBodyFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "incremental {} failed after its body opened: {:#}",
            self.qualified.name.filename(),
            self.error
        )
    }
}

impl std::error::Error for IncrementalBodyFailed {}

/// Re-resolve the freshest incremental extending `full_slot`, then stream it
/// into `tx`. Opening failures try every sustained-qualified source for the
/// selected exact identity without touching extraction state. A transport or
/// decode failure after a body opens returns [`IncrementalBodyFailed`], causing
/// the caller to wipe and restart the full extraction before trying the next
/// source. Bytes or scattered rows are never mixed across sources.
fn stream_latest_incremental(
    pair: &SnapshotPair,
    policy: &SnapshotPolicy,
    tx: &crossbeam_channel::Sender<(Slot, u64, Vec<u8>)>,
    retry: Option<(QualifiedIncremental, usize)>,
) -> anyhow::Result<unpack::UnpackOutput> {
    let (qualified, start) = match retry {
        Some(value) => value,
        None => (
            resolve_incremental_with_fallback(pair, policy).map_err(|_| {
                anyhow::Error::new(BaseRolled {
                    full_slot: pair.full_slot,
                })
            })?,
            0,
        ),
    };
    let agent = policy.transfer_agent();
    let mut last_open_error = None;
    for (index, source) in incremental_source_attempts(&qualified.sources, start) {
        tracing::info!(
            source = %source.peer,
            incremental_slot = qualified.name.slot,
            source_attempt = index + 1,
            sources = qualified.sources.len(),
            "streaming selected qualified incremental",
        );
        let reader = match fetch::open_with_agent(&agent, source, policy, "incremental") {
            Ok(reader) => reader,
            Err(error) => {
                tracing::warn!(source = %source.peer, %error, "incremental open failed; trying next qualified source");
                last_open_error = Some(error);
                continue;
            }
        };
        match unpack::unpack_archive(reader, tx, None) {
            Ok(out) => {
                fetch::mark_download_complete("incremental");
                return Ok(out);
            }
            Err(error) if index + 1 < qualified.sources.len() => {
                return Err(anyhow::Error::new(IncrementalBodyFailed {
                    qualified: qualified.clone(),
                    next_source: index + 1,
                    error,
                }));
            }
            Err(error) => return Err(error.context("last qualified incremental source failed")),
        }
    }
    Err(last_open_error.unwrap_or_else(|| {
        anyhow::anyhow!(
            "all qualified sources exhausted for incremental {}",
            qualified.name.filename()
        )
    }))
}

fn incremental_source_attempts<T>(
    sources: &[T],
    start: usize,
) -> impl Iterator<Item = (usize, &T)> {
    sources.iter().enumerate().skip(start)
}

fn resolve_incremental_with_fallback(
    pair: &SnapshotPair,
    policy: &SnapshotPolicy,
) -> anyhow::Result<QualifiedIncremental> {
    let deadline = Instant::now() + policy.seek_timeout;
    loop {
        let result = prefer_fresh_incremental(
            pair,
            qualify_freshest_incremental(&pair.peers, pair.full_slot, policy),
            |fallback| qualify_exact_incremental(&pair.peers, fallback, policy),
        );
        match result {
            Ok(qualified) => return Ok(qualified),
            Err(error) if Instant::now() < deadline => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                tracing::info!(
                    full_slot = pair.full_slot,
                    %error,
                    remaining_secs = remaining.as_secs(),
                    "waiting for a qualified compatible incremental"
                );
                thread::sleep(policy.seek_poll_interval.min(remaining));
            }
            Err(error) => {
                return Err(error.context(format!(
                    "compatible incremental seek expired after {:?} for downloaded full {}",
                    policy.seek_timeout, pair.full_slot
                )));
            }
        }
    }
}

fn prefer_fresh_incremental<F>(
    pair: &SnapshotPair,
    fresh: anyhow::Result<QualifiedIncremental>,
    fallback_qualify: F,
) -> anyhow::Result<QualifiedIncremental>
where
    F: FnOnce(IncrementalSnapshotName) -> anyhow::Result<QualifiedIncremental>,
{
    match fresh {
        Ok(qualified) => {
            anyhow::ensure!(
                qualified.name.base_slot == pair.full_slot,
                "fresh incremental does not extend downloaded full"
            );
            Ok(qualified)
        }
        Err(fresh_error) => {
            let fallback = IncrementalSnapshotName {
                base_slot: pair.full_slot,
                slot: pair.incremental_slot,
                hash: pair.incremental_hash,
            };
            tracing::info!(
                full_slot = pair.full_slot,
                incremental_slot = pair.incremental_slot,
                error = %fresh_error,
                "fresh compatible incremental unavailable; qualifying discovered exact fallback",
            );
            fallback_qualify(fallback)
        }
    }
}

/// One full extract attempt: wipe any prior partial build, run `feed` to push
/// every append-vec through a single `av::Store` scatter consumer, then
/// finalize — sort/dedup-merge the 256 shards into the base index, persist the
/// inline-captured manifest, drop the row scratch, and open the store.
///
/// Starts by wiping `<db>` + `rows/` so a retry (or a crash-restart leftover)
/// always builds on a clean slate; the bank slot is only written at the very
/// end, so a half-built store is never mistaken for a complete one.
fn extract_attempt<F>(extract_dir: &Path, feed: F) -> anyhow::Result<AccountsStore>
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

    let scatter = av::Store::init(&rows_dir, &accounts_dir, &db_dir)?;
    let writer = thread::Builder::new()
        .name("bm-snapshot-scatter".into())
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
    let kept = merge::finalize(&rows_dir, &db_dir)?;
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
    let store = AccountsStore::open(&db_dir)?;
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
pub fn open_store(extract_dir: &Path) -> anyhow::Result<Option<AccountsStore>> {
    let db_dir = extract_dir.join("db");
    match AccountsStore::open(&db_dir) {
        Ok(store) => Ok(Some(store)),
        Err(bm_store::StoreError::FreshSnapshotRequired { reason, .. }) => {
            tracing::warn!(%reason, "existing store is not reusable; forcing a fresh network snapshot");
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qualified_incremental(name: IncrementalSnapshotName) -> QualifiedIncremental {
        QualifiedIncremental {
            name,
            sources: Vec::new(),
        }
    }

    fn pair() -> SnapshotPair {
        SnapshotPair {
            full_slot: 10,
            full_hash: Hash::new_unique(),
            incremental_slot: 20,
            incremental_hash: Hash::new_unique(),
            peers: Vec::new(),
        }
    }

    #[test]
    fn configured_peer_normalizes_base_and_exposes_agave_aliases() {
        let peer = SnapshotPeer::base_url("https://snap.example/cache/").unwrap();
        assert_eq!(
            peer.url(SnapshotPeer::FULL_ALIAS),
            "https://snap.example/cache/snapshot.tar.bz2"
        );
        assert_eq!(
            peer.url(SnapshotPeer::INCREMENTAL_ALIAS),
            "https://snap.example/cache/incremental-snapshot.tar.bz2"
        );
        assert!(SnapshotPeer::base_url("ftp://snap.example").is_err());
        assert!(SnapshotPeer::base_url("https://snap.example?a=b").is_err());
    }

    #[test]
    fn default_policy_keeps_fast_source_deadlines_at_thirty_minutes() {
        let policy = SnapshotPolicy::default();
        assert_eq!(policy.seek_timeout, Duration::from_secs(30 * 60));
        assert_eq!(policy.max_download_duration, Duration::from_secs(30 * 60));
    }

    #[test]
    fn fresh_compatible_incremental_wins_without_fallback() {
        let pair = pair();
        let fresh = IncrementalSnapshotName {
            base_slot: pair.full_slot,
            slot: 30,
            hash: Hash::new_unique(),
        };
        let selected = prefer_fresh_incremental(&pair, Ok(qualified_incremental(fresh)), |_| {
            panic!("fallback must not run")
        })
        .unwrap();
        assert_eq!(selected.name, fresh);
    }

    #[test]
    fn alias_rollover_falls_back_to_discovered_exact_compatible_incremental() {
        let pair = pair();
        let selected =
            prefer_fresh_incremental(&pair, Err(anyhow::anyhow!("alias rolled")), |name| {
                assert_eq!(name.base_slot, pair.full_slot);
                assert_eq!(name.slot, pair.incremental_slot);
                assert_eq!(name.hash, pair.incremental_hash);
                Ok(qualified_incremental(name))
            })
            .unwrap();
        assert_eq!(selected.name.base_slot, pair.full_slot);
    }

    #[test]
    fn fresh_incremental_with_mixed_base_is_rejected() {
        let pair = pair();
        let mixed = IncrementalSnapshotName {
            base_slot: pair.full_slot + 1,
            slot: 30,
            hash: Hash::new_unique(),
        };
        assert!(
            prefer_fresh_incremental(&pair, Ok(qualified_incremental(mixed)), |_| unreachable!())
                .is_err()
        );
    }

    #[test]
    fn incremental_retry_attempts_every_remaining_source_in_order() {
        let sources = ["first", "second", "third"];
        assert_eq!(
            incremental_source_attempts(&sources, 0).collect::<Vec<_>>(),
            vec![(0, &"first"), (1, &"second"), (2, &"third")]
        );
        assert_eq!(
            incremental_source_attempts(&sources, 1).collect::<Vec<_>>(),
            vec![(1, &"second"), (2, &"third")]
        );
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
    }

    #[test]
    fn read_only_open_does_not_make_store_dirty() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let store = open_store(&extract).unwrap().expect("new empty store");
        drop(store);
        assert!(open_store(&extract).unwrap().is_some());
    }

    #[test]
    fn mutated_store_without_checkpoint_requests_fresh_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let extract = dir.path().join("extracted");
        let store = open_store(&extract).unwrap().expect("new empty store");
        store.commit_slot(1, &[], &[], None).unwrap();
        drop(store);
        assert!(open_store(&extract).unwrap().is_none());
    }
}
