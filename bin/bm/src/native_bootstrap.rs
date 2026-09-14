//! Acquisition and transport ownership. Native restore is the sole Bank seed;
//! manifest-only projection exists only to overlap spool with archive download.
use crate::{Result, cli::CliArgs, metrics, tip};
use bm_gossip::GossipTable;
use bm_shred::{ShredStage, ShredWindow, SlotComplete, WindowConfig};
use bm_snapshot::native::NativeBootstrap;
use solana_genesis_config::GenesisConfig;
use solana_genesis_utils::{MAX_GENESIS_ARCHIVE_UNPACKED_SIZE, download_then_check_genesis_hash};
use solana_hash::Hash;
use solana_rpc_client::rpc_client::RpcClient;
use solana_runtime::{runtime_config::RuntimeConfig, serde_snapshot::decode_snapshot_file};
use std::{
    collections::BTreeMap,
    io::{BufReader, Cursor},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

pub fn load_genesis(directory: &Path, expected: Hash) -> Result<GenesisConfig> {
    let genesis = GenesisConfig::load(directory)?;
    if genesis.hash() != expected {
        return Err(format!(
            "genesis hash mismatch: expected {expected}, found {}",
            genesis.hash()
        )
        .into());
    }
    Ok(genesis)
}

/// Retain discovery and gossip when genesis acquisition needed the network.
#[derive(Default)]
pub struct PreparedNetwork {
    gossip: Option<GossipOwner>,
    pair: Option<bm_snapshot::SnapshotPair>,
}

pub fn prepare_genesis(
    args: &CliArgs,
    stop: &AtomicBool,
) -> Result<(GenesisConfig, PreparedNetwork)> {
    let mut network = PreparedNetwork::default();
    let genesis = ensure_genesis(
        &args.genesis_directory(),
        args.expected_genesis_hash,
        args.snapshot_probe_timeout,
        stop,
        || {
            let gossip = connect(args)?;
            // Read-only planning; acquire() rechecks under the lifecycle lock.
            let preferred = if select(
                &args.ledger_dir.join("extracted"),
                &args.snapshot_archives_dir,
                args.fresh_snapshot,
            )? == Acquisition::Network
            {
                let pair = discover(args, &gossip)?;
                let peers = pair.peers.iter().map(|(_, rpc)| *rpc).collect();
                network.pair = Some(pair);
                peers
            } else {
                // A local snapshot or checkpoint does not require a peer to
                // serve snapshots just to supply its missing genesis.
                args.snapshot_peer.iter().map(|peer| peer.rpc).collect()
            };
            let peers = genesis_candidates(
                preferred,
                gossip
                    .all_peers()
                    .into_iter()
                    .filter_map(|(peer, _)| peer.rpc()),
                args.snapshot_peer_only,
            );
            network.gossip = Some(gossip);
            Ok(peers)
        },
    )?;
    Ok((genesis, network))
}

fn genesis_candidates(
    mut preferred: Vec<std::net::SocketAddr>,
    gossip: impl IntoIterator<Item = std::net::SocketAddr>,
    pinned_only: bool,
) -> Vec<std::net::SocketAddr> {
    if !pinned_only {
        for rpc in gossip {
            if !preferred.contains(&rpc) {
                preferred.push(rpc);
            }
        }
    }
    preferred
}

fn download_genesis(
    rpc: &std::net::SocketAddr,
    directory: &Path,
    expected: Hash,
    client: &RpcClient,
) -> std::result::Result<(), String> {
    // The high-level helper masks download errors with a local-load fallback.
    // In a fresh staging directory there is nothing to fall back to. Use the
    // same production download/unpack functions, preserving their actual error.
    let archive = solana_download_utils::download_genesis_if_missing(
        rpc,
        &directory.join(solana_genesis_config::DEFAULT_GENESIS_ARCHIVE),
        false,
    )
    .map_err(|error| {
        format!("genesis download from http://{rpc}/genesis.tar.bz2 failed: {error}")
    })?;
    agave_snapshots::unpack_genesis_archive(&archive, directory, MAX_GENESIS_ARCHIVE_UNPACKED_SIZE)
        .map_err(|error| format!("failed to unpack genesis archive: {error}"))?;
    // Reuse Agave's local genesis and RPC hash checks without another download.
    download_then_check_genesis_hash(
        rpc,
        directory,
        &mut Some(expected),
        MAX_GENESIS_ARCHIVE_UNPACKED_SIZE,
        true,
        false,
        client,
    )
}

fn ensure_genesis(
    directory: &Path,
    expected: Hash,
    rpc_timeout: Duration,
    stop: &AtomicBool,
    candidates: impl FnOnce() -> Result<Vec<std::net::SocketAddr>>,
) -> Result<GenesisConfig> {
    let destination = directory.join("genesis.bin");
    match std::fs::symlink_metadata(&destination) {
        Ok(_) => return load_genesis(directory, expected),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if stop.load(Ordering::Relaxed) {
        return Err("genesis acquisition cancelled".into());
    }
    let candidates = candidates()?;
    std::fs::create_dir_all(directory)?;
    let mut last_error = String::from("no eligible RPC candidates");
    for rpc in candidates {
        if stop.load(Ordering::Relaxed) {
            return Err("genesis acquisition cancelled".into());
        }
        let staging = tempfile::Builder::new()
            .prefix(".genesis-")
            .tempdir_in(directory)?;
        let client = RpcClient::new_with_timeout(format!("http://{rpc}"), rpc_timeout);
        tracing::info!(%rpc, %expected, "downloading genesis");
        if let Err(error) = download_genesis(&rpc, staging.path(), expected, &client) {
            tracing::warn!(%rpc, %error, "genesis candidate failed");
            last_error = error;
            continue;
        }
        load_genesis(staging.path(), expected)?;
        if stop.load(Ordering::Relaxed) {
            return Err("genesis acquisition cancelled".into());
        }
        // Publish a complete verified file atomically, without replacing a
        // concurrent writer. Staging is on the same filesystem and self-cleans.
        let source = staging.path().join("genesis.bin");
        std::fs::File::open(&source)?.sync_all()?;
        match std::fs::hard_link(source, &destination) {
            Ok(()) => std::fs::File::open(directory)?.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let genesis = load_genesis(directory, expected)?;
        tracing::info!(path = %destination.display(), %expected, "verified genesis cached");
        return Ok(genesis);
    }
    Err(format!("genesis acquisition failed: {last_error}").into())
}

fn discover(args: &CliArgs, gossip: &GossipTable) -> Result<bm_snapshot::SnapshotPair> {
    match args.snapshot_peer {
        Some(peer) => match bm_snapshot::discover_pinned(
            &[(peer.pubkey, peer.rpc)],
            args.snapshot_probe_timeout,
        ) {
            Ok(pair) => Ok(pair),
            Err(error) if args.snapshot_peer_only => Err(error.into()),
            Err(error) => {
                tracing::warn!(%error, "pinned snapshot unavailable; using gossip discovery");
                Ok(bm_snapshot::discover(gossip, args.snapshot_probe_timeout)?)
            }
        },
        None => Ok(bm_snapshot::discover(gossip, args.snapshot_probe_timeout)?),
    }
}

#[cfg(test)]
#[path = "genesis_test.rs"]
mod genesis_test;

/// New application contract deliberately refuses both prior SVM checkpoints
/// and native checkpoints carrying the retired executed-vote oracle.
pub fn validate_checkpoint(info: &bm_native_store::NativeCheckpointInfo<'_>) -> Result<()> {
    if info.section("bm_native_checks_v1").as_deref() != Some(b"1") {
        return Err("checkpoint lacks required bm_native_checks_v1 application contract".into());
    }
    for legacy in ["bankhash_oracle_v1", "native_oracle_identity_v1"] {
        if info.section(legacy).is_some() {
            return Err(
                format!("retired checkpoint application section {legacy} is incompatible").into(),
            );
        }
    }
    let bytes = info
        .section("native_identity_v1")
        .ok_or("missing native checkpoint identity")?;
    let saved: (u64, Hash, Hash) = bincode::deserialize(&bytes)?;
    if Some(saved.2) != info.block_id || saved.0 != info.slot || saved.1 != info.bank_hash {
        return Err("native application checkpoint slot/hash/block identity mismatch".into());
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum Acquisition {
    Resume,
    Local(Vec<std::path::PathBuf>),
    Network,
}

pub fn select(extract: &Path, archives: &Path, fresh: bool) -> Result<Acquisition> {
    if extract.join("db").try_exists()? {
        if fresh {
            return Err(
                "fresh snapshot requires an unused ledger directory; existing store preserved"
                    .into(),
            );
        }
        return Ok(Acquisition::Resume);
    }
    // Failed acquisition output must not be mistaken for a fresh directory.
    if extract.exists() {
        for entry in std::fs::read_dir(extract)? {
            if entry?.file_name() != ".store.lock" {
                return Err(
                    "unclassified extraction output; select an unused ledger directory".into(),
                );
            }
        }
    }
    if !fresh && let Some(paths) = bm_snapshot::find_archive(archives) {
        return Ok(Acquisition::Local(paths));
    }
    Ok(Acquisition::Network)
}

pub fn acquire(
    args: &CliArgs,
    genesis: &GenesisConfig,
    runtime: &RuntimeConfig,
    stop: Arc<AtomicBool>,
    network: &mut PreparedNetwork,
) -> Result<(NativeBootstrap, Option<Transport>)> {
    let extract = args.ledger_dir.join("extracted");
    match select(&extract, &args.snapshot_archives_dir, args.fresh_snapshot)? {
        Acquisition::Resume => {
            metrics::set_snapshot_acquisition(metrics::SnapshotAcquisition::Reuse);
            metrics::set_phase(metrics::Phase::StoreOpen);
            let (backend, bank) = bm_native_store::View::resume_native_checked(
                &extract.join("db"),
                args.native_view_bytes,
                genesis,
                runtime,
                Default::default(),
                validate_checkpoint,
            )?;
            Ok((NativeBootstrap { backend, bank }, None))
        }
        Acquisition::Local(paths) => {
            metrics::set_snapshot_acquisition(metrics::SnapshotAcquisition::LocalArchive);
            metrics::set_phase(metrics::Phase::Extract);
            Ok((
                bm_snapshot::native::unpack_native(
                    &paths,
                    &extract,
                    genesis,
                    runtime,
                    args.native_view_bytes,
                )?,
                None,
            ))
        }
        Acquisition::Network => {
            metrics::set_snapshot_acquisition(metrics::SnapshotAcquisition::Network);
            metrics::set_phase(metrics::Phase::Gossip);
            metrics::set_stage(metrics::stage::GOSSIP, true);
            let gossip = match network.gossip.take() {
                Some(gossip) => gossip,
                None => connect(args)?,
            };
            metrics::set_phase(metrics::Phase::Discover);
            let pair = match network.pair.take() {
                Some(pair) => pair,
                None => discover(args, &gossip)?,
            };
            let (manifest_tx, manifest_rx) = crossbeam_channel::bounded(1);
            metrics::set_phase(metrics::Phase::Extract);
            // Scoped ownership guarantees join even on manifest/spool failure.
            // Never release the lifecycle lock with a detached archive writer.
            std::thread::scope(|scope| {
                let spool_root = pair.incremental_slot;
                let fetch = scope.spawn(move || {
                    bm_snapshot::native::fetch_and_unpack_native(
                        &pair,
                        &extract,
                        genesis,
                        runtime,
                        args.native_view_bytes,
                        args.snapshot_connect_timeout,
                        args.snapshot_min_peer_kbps,
                        Some(&manifest_tx),
                    )
                });
                // Only the fetch worker owns the sender. Failure or unwind
                // before capture disconnects it, so acquisition cannot hang.
                let spool = match manifest_rx.recv() {
                    Ok(manifest) => {
                        Transport::spool(args, gossip, spool_root, manifest, stop).map(Some)
                    }
                    Err(_) => Ok(None),
                };
                let restored = fetch
                    .join()
                    .map_err(|_| "native snapshot fetch panicked")??;
                Ok((restored, spool?))
            })
        }
    }
}

struct GossipOwner(Option<GossipTable>);

impl std::ops::Deref for GossipOwner {
    type Target = GossipTable;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().unwrap()
    }
}

impl Drop for GossipOwner {
    fn drop(&mut self) {
        if let Some(gossip) = self.0.take() {
            gossip.shutdown();
        }
    }
}

fn connect(args: &CliArgs) -> Result<GossipOwner> {
    let gossip = GossipTable::connect(args.identity.clone(), &args.entrypoints, args.gossip_host)?;
    gossip.wait_for_peers(args.peer_discovery_target, args.peer_discovery_timeout);
    Ok(GossipOwner(Some(gossip)))
}

struct SpoolTasks {
    stop: Arc<AtomicBool>,
    slider: JoinHandle<()>,
    collector: Option<JoinHandle<BTreeMap<u64, u64>>>,
}

impl SpoolTasks {
    fn join(self) -> Result<BTreeMap<u64, u64>> {
        self.stop.store(true, Ordering::Release);
        let slider = self.slider.join();
        let collector = self.collector.map(JoinHandle::join).transpose();
        slider.map_err(|_| "spool slider panicked")?;
        collector
            .map(|slots| slots.unwrap_or_default())
            .map_err(|_| "spool collector panicked".into())
    }
}

pub struct Transport {
    gossip: GossipOwner,
    pub stage: Option<ShredStage>,
    pub window: ShredWindow,
    pub completed: crossbeam_channel::Receiver<SlotComplete>,
    pub threads: Vec<(&'static str, JoinHandle<()>)>,
    pub exit: Arc<AtomicBool>,
    pub tip: Arc<AtomicU64>,
    pub catalog: Option<bm_shred::EpochStakeCatalog>,
    spool: Option<SpoolTasks>,
}

impl Transport {
    pub fn gossip(&self) -> &GossipTable {
        &self.gossip
    }

    pub fn cold(args: &CliArgs, root: u64, network: &mut PreparedNetwork) -> Result<Self> {
        let gossip = match network.gossip.take() {
            Some(gossip) => gossip,
            None => connect(args)?,
        };
        Self::start(args, gossip, root)
    }

    fn start(args: &CliArgs, gossip: GossipOwner, root: u64) -> Result<Self> {
        let window = ShredWindow::open(
            args.shreds_dir
                .clone()
                .unwrap_or_else(|| args.ledger_dir.join("shreds")),
            WindowConfig {
                ram_slots: args.shred_ram_slots,
                ram_bytes: args.shred_ram_bytes,
            },
            root,
        )?;
        let exit = Arc::new(AtomicBool::new(false));
        let ingress = match args.ingress {
            crate::cli::Ingress::Turbine => bm_shred::TvuIngress::Turbine {
                port_range: args.tvu_port_range,
                num_sockets: args.tvu_num_sockets,
            },
            crate::cli::Ingress::Jito => bm_shred::TvuIngress::Jito {
                bind_addr: args.jito_bind,
                num_sockets: args.tvu_num_sockets,
            },
        };
        let (stage, completed) = bm_shred::spawn(
            &gossip,
            ingress,
            args.tvu_recv_buffer_bytes,
            window.clone(),
            exit.clone(),
        )?;
        stage.filter.set_root(root);
        stage
            .filter
            .set_max_slot(bm_replay::forward_prefilter_max(0, root));
        Ok(Self {
            gossip,
            stage: Some(stage),
            window,
            completed,
            threads: Vec::new(),
            exit,
            tip: Arc::new(AtomicU64::new(0)),
            catalog: None,
            spool: None,
        })
    }

    fn spool(
        args: &CliArgs,
        gossip: GossipOwner,
        root: u64,
        manifest: bm_snapshot::CapturedManifest,
        stop: Arc<AtomicBool>,
    ) -> Result<Self> {
        let decoded =
            decode_snapshot_file(&mut BufReader::new(Cursor::new(manifest.1.as_slice())))?;
        if decoded.slot() != manifest.0 {
            return Err("captured native manifest slot mismatch".into());
        }
        let schedule = decoded.epoch_schedule();
        let epoch_stakes = decoded.epoch_stakes();
        let catalog = bm_shred::EpochStakeCatalog::new(schedule.clone());
        let mut leaders = bm_shred::SlotPubkeys::default();
        let epoch = schedule.get_epoch(root);
        if !epoch_stakes.contains_key(&epoch) {
            return Err("captured native manifest lacks spool epoch stakes".into());
        }
        for (&target, stakes) in &epoch_stakes {
            let records = stakes
                .stakes()
                .vote_accounts()
                .as_ref()
                .iter()
                .filter(|(_, (stake, _))| *stake != 0)
                .map(|(&vote_pubkey, (stake, _))| {
                    Ok(bm_shred::EpochStakeRecord {
                        vote_pubkey,
                        stake: *stake,
                        authorized_voter: *stakes
                            .epoch_authorized_voters()
                            .get(&vote_pubkey)
                            .ok_or("native spool voter authority missing")?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let context = bm_shred::EpochStakeContext::new(target, records)?;
            if context.total_stake().get() != stakes.total_stake() {
                return Err("native spool stake total mismatch".into());
            }
            catalog.publish(context)?;
            if target >= epoch {
                let native =
                    solana_runtime::leader_schedule_utils::leader_schedule_from_vote_accounts(
                        target,
                        schedule,
                        stakes.stakes().vote_accounts().as_ref(),
                    )
                    .ok_or("missing native spool leader schedule")?;
                let first = schedule.get_first_slot_in_epoch(target);
                leaders.extend(
                    (0..schedule.get_slots_in_epoch(target)).map(|i| (first + i, native[i].id)),
                );
            }
        }
        let expected_version = solana_shred_version::compute_shred_version(
            &args.expected_genesis_hash,
            Some(decoded.hard_forks()),
        );
        if gossip.my_shred_version() != expected_version {
            return Err("native spool genesis/hard-fork shred version mismatch".into());
        }
        drop(epoch_stakes);
        drop(decoded);
        let mut this = Self::start(args, gossip, root)?;
        this.stage
            .as_ref()
            .unwrap()
            .slot_pubkeys
            .install(leaders, None)?;
        this.threads.push((
            "tip proxy",
            tip::spawn(
                Arc::clone(&**this.gossip()),
                catalog.clone(),
                this.tip.clone(),
                this.exit.clone(),
            )?,
        ));
        this.catalog = Some(catalog);
        let started = Instant::now();
        while this.tip.load(Ordering::Relaxed) == 0 {
            if stop.load(Ordering::Acquire) {
                return Err("shutdown requested during spool bootstrap".into());
            }
            if started.elapsed() >= Duration::from_secs(60) {
                return Err("no gossip tip within spool bootstrap deadline".into());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let phase_stop = Arc::new(AtomicBool::new(false));
        let slider = {
            let filter = this.stage.as_ref().unwrap().filter.clone();
            let tip = this.tip.clone();
            let exit = this.exit.clone();
            let stop = phase_stop.clone();
            let behind = args.leader_window_behind;
            let ahead = args.leader_window_ahead;
            std::thread::Builder::new()
                .name("bmSpoolWindow".into())
                .spawn(move || {
                    while !stop.load(Ordering::Acquire) && !exit.load(Ordering::Acquire) {
                        let tip = tip.load(Ordering::Relaxed);
                        filter.set_root(tip.saturating_sub(behind));
                        filter.set_max_slot(tip.saturating_add(ahead));
                        std::thread::sleep(Duration::from_secs(1));
                    }
                })?
        };
        this.spool = Some(SpoolTasks {
            stop: phase_stop.clone(),
            slider,
            collector: None,
        });
        // Own the slider before the collector's infallible spawning wrapper:
        // even a thread-creation panic must stop and join the first worker.
        let collector = bm_replay::spawn_spool_collector(this.completed.clone(), phase_stop);
        this.spool.as_mut().unwrap().collector = Some(collector);
        metrics::set_stage(metrics::stage::SPOOL, true);
        Ok(this)
    }

    fn stop_spool(&mut self) -> Result<BTreeMap<u64, u64>> {
        let Some(tasks) = self.spool.take() else {
            return Ok(BTreeMap::new());
        };
        tasks.join()
    }

    pub fn handoff(&mut self, root: u64, byte_limit: usize) -> Result<Vec<SlotComplete>> {
        let slots = self.stop_spool()?;
        if root < self.window.root() {
            return Err("restored Bank predates the spool root".into());
        }
        self.window.prune_below(root)?;
        let mut seed = Vec::new();
        for slot in slots.keys().copied().filter(|slot| *slot > root) {
            for version in self.window.completed_versions(slot) {
                if let Some(export) = self.window.export_slot_version(slot, version, byte_limit)? {
                    seed.push(SlotComplete {
                        slot,
                        parent_slot: export.identity.parent_slot,
                        merkle_root: version,
                    });
                }
            }
        }
        metrics::set_seed_slots(seed.len() as u64);
        metrics::set_stage(metrics::stage::SPOOL, false);
        metrics::set_stage(metrics::stage::GOSSIP, false);
        Ok(seed)
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Release);
        if let Err(error) = self.stop_spool() {
            tracing::error!(%error, "spool cleanup failed");
        }
        for (name, worker) in self.threads.drain(..) {
            if worker.join().is_err() {
                tracing::error!(name, "transport worker panicked");
            }
        }
        if let Some(stage) = self.stage.take()
            && let Err(error) = stage.join()
        {
            tracing::error!(%error, "transport stage cleanup failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spool_join_attempts_collector_after_slider_panic() {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let (done, finished) = crossbeam_channel::bounded(1);
        let tasks = SpoolTasks {
            stop,
            slider: std::thread::spawn(|| panic!("injected slider failure")),
            collector: Some(std::thread::spawn(move || {
                while !stopped.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                done.send(()).unwrap();
                BTreeMap::new()
            })),
        };
        assert!(tasks.join().is_err());
        finished.recv_timeout(Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn partially_created_spool_stops_and_joins_slider() {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let tasks = SpoolTasks {
            stop,
            slider: std::thread::spawn(move || {
                while !stopped.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
            }),
            collector: None,
        };
        assert!(tasks.join().unwrap().is_empty());
    }
}
