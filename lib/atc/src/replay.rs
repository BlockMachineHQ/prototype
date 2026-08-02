use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow};
use bm_replay::ports::{BlockId, BlockRef, CheckpointSection, ReplayApplied, ReplayBlock};
use bm_snapshot::ManifestSeed;
use bm_store::{AccountView, AccountsStore};
use crossbeam_channel::{Receiver, Sender};
use rayon::ThreadPoolBuilder;
use solana_account::{Account, AccountSharedData};
use solana_clock::{Clock, Epoch, MAX_PROCESSING_AGE, Slot};
use solana_epoch_schedule::EpochSchedule;
use solana_hash::Hash;
use solana_leader_schedule::LeaderSchedule;
use solana_pubkey::{Pubkey, pubkey};
use solana_sdk_ids::sysvar;
use thiserror::Error;

use crate::epoch::{
    EpochPublicationController, install_initial_execution_data, load_epoch_artifacts,
};

const CLOCK_ID: Pubkey = pubkey!("SysvarC1ock11111111111111111111111111111111");
const EPOCH_SCHEDULE_ID: Pubkey = pubkey!("SysvarEpochSchedu1e111111111111111111111111");
const PUBLISH_CANDIDATE_BYTES: usize = 3 * 1024 * 1024 * 1024;
const MAX_DIRTY_SUFFIX_BYTES: usize = 512 * 1024 * 1024;
const RATE_EMA_ALPHA: f64 = 0.3;
const CAUGHT_UP_LAG_SLOTS: Slot = 50;

#[derive(Clone, Copy, Debug)]
pub struct ReplayConfig {
    read_cache_bytes: usize,
    checkpoint_interval_slots: Slot,
    execution_threads: usize,
}

#[derive(Debug, Error)]
pub enum ReplayConfigError {
    #[error("replay checkpoint interval must be nonzero")]
    ZeroCheckpointInterval,
}

impl ReplayConfig {
    pub fn new(
        read_cache_bytes: usize,
        checkpoint_interval_slots: Slot,
        execution_threads: usize,
    ) -> Result<Self, ReplayConfigError> {
        if checkpoint_interval_slots == 0 {
            return Err(ReplayConfigError::ZeroCheckpointInterval);
        }
        Ok(Self {
            read_cache_bytes,
            checkpoint_interval_slots,
            execution_threads,
        })
    }
}

pub struct ReplayDurableInputs {
    pub store: Arc<AccountsStore>,
    pub extract_dir: PathBuf,
    pub manifest: ManifestSeed,
}

pub struct ReplayPorts {
    pub selected: Receiver<ReplayBlock>,
    pub applied: Sender<ReplayApplied>,
}

#[derive(Clone)]
pub struct TipView(Arc<AtomicU64>);

impl TipView {
    pub fn new(slot: Arc<AtomicU64>) -> Self {
        Self(slot)
    }

    fn load(&self) -> Slot {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Clone)]
pub struct ReplayShutdown {
    requested: Arc<AtomicBool>,
    producers: Arc<(Mutex<bool>, Condvar)>,
}

impl ReplayShutdown {
    pub fn new(requested: Arc<AtomicBool>) -> Self {
        Self {
            requested,
            producers: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    pub fn producers_stopped(&self) {
        let (stopped, wake) = &*self.producers;
        *stopped.lock().unwrap() = true;
        wake.notify_all();
    }

    fn requested(&self) -> &AtomicBool {
        &self.requested
    }

    fn request(&self) {
        self.requested.store(true, Ordering::Release);
    }

    fn wait_for_producers(&self) {
        let (stopped, wake) = &*self.producers;
        let mut stopped = stopped.lock().unwrap();
        while !*stopped {
            stopped = wake.wait(stopped).unwrap();
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayExit {
    Shutdown,
    CleanHalt,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostPublicationOutcome {
    NeedsEpochPublication,
    CleanHalt,
}

#[derive(Debug, Error)]
pub enum ReplayControllerError {
    #[error("replay initialization failed during {stage}: {source}")]
    Initialization {
        stage: &'static str,
        #[source]
        source: anyhow::Error,
    },
    #[error("selected-block producer disconnected while replay was live")]
    SelectedDisconnected,
    #[error("selection acknowledgement receiver disconnected while replay was live")]
    AppliedDisconnected,
    #[error("selection acknowledgement capacity-one link was unexpectedly full")]
    AppliedFull,
    #[error(transparent)]
    Kernel(Box<bm_replay::KernelError>),
    #[error("epoch publication failed: {0}")]
    EpochPublication(String),
    #[error("post-publication replay preflight for slot {slot} returned {outcome:?}, not Ready")]
    PostPublicationResume {
        slot: Slot,
        outcome: PostPublicationOutcome,
    },
    #[error("post-publication replay resume for slot {slot} failed: {source}")]
    PostPublicationResumeFailed {
        slot: Slot,
        #[source]
        source: Box<bm_replay::KernelError>,
    },
    #[error(transparent)]
    OracleCheckpoint(#[from] bm_oracle::CheckpointError),
    #[error("{0}")]
    OracleMismatch(#[source] bm_oracle::MismatchError),
    #[error("{mismatch}; additionally failed to persist store poison refusal: {poison_error}")]
    OracleMismatchAndPoison {
        #[source]
        mismatch: bm_oracle::MismatchError,
        poison_error: String,
    },
    #[error("checkpoint section {name} is invalid: {reason}")]
    CheckpointSection { name: &'static str, reason: String },
    #[error("encode oracle checkpoint: {0}")]
    EncodeOracleCheckpoint(#[source] bm_oracle::CheckpointError),
    #[error("encode epoch artifact checkpoint: {0}")]
    EncodeEpochCheckpoint(String),
    #[error("store publisher failed: {0}")]
    Publisher(#[from] bm_store::PublisherError),
    #[error("store publisher host panicked outside its run boundary")]
    PublisherHostPanic,
    #[error("store publisher returned before replay shutdown: {0:?}")]
    PublisherPremature(bm_store::PublisherExit),
    #[error("replay failed: {replay}; publisher drain also failed: {publisher}")]
    PublisherDrainAfterFailure {
        replay: Box<ReplayControllerError>,
        publisher: Box<ReplayControllerError>,
    },
}

impl ReplayControllerError {
    pub fn fatal_reason(&self) -> &'static str {
        match self {
            Self::SelectedDisconnected => "selection_coordinator_link_disconnected",
            Self::AppliedDisconnected => "coordinator_selection_ack_link_disconnected",
            Self::AppliedFull => "coordinator_selection_ack_link_full",
            Self::OracleMismatch(_) | Self::OracleMismatchAndPoison { .. } => "bank_hash_mismatch",
            Self::EpochPublication(_)
            | Self::PostPublicationResume { .. }
            | Self::PostPublicationResumeFailed { .. } => "epoch_advance",
            Self::Publisher(_) | Self::PublisherHostPanic | Self::PublisherPremature(_) => {
                "overlay"
            }
            Self::PublisherDrainAfterFailure { replay, .. } => replay.fatal_reason(),
            Self::Initialization { .. }
            | Self::Kernel(_)
            | Self::OracleCheckpoint(_)
            | Self::CheckpointSection { .. }
            | Self::EncodeOracleCheckpoint(_)
            | Self::EncodeEpochCheckpoint(_) => "coordinator_error",
        }
    }
}

impl From<bm_replay::KernelError> for ReplayControllerError {
    fn from(error: bm_replay::KernelError) -> Self {
        Self::Kernel(Box::new(error))
    }
}

pub struct ReplayController {
    store: Arc<AccountsStore>,
    kernel: bm_replay::ReplayKernel<AccountsStore, bm_svm::SvmExecutor>,
    oracle: bm_oracle::Oracle,
    epoch_publication: EpochPublicationController,
    publisher: Arc<bm_store::PublicationController>,
    publication_service: Option<bm_store::PublicationService>,
    resources: bm_replay::ReplayResources,
    selection_root: BlockRef,
    epoch_catalog: bm_epoch::EpochStakeCatalog,
}

impl ReplayController {
    pub fn open(
        config: ReplayConfig,
        inputs: ReplayDurableInputs,
        shred_leaders: bm_shred::SharedSlotPubkeys,
        adopted_catalog: Option<&bm_epoch::EpochStakeCatalog>,
    ) -> Result<Self, ReplayControllerError> {
        Self::open_inner(config, inputs, shred_leaders, adopted_catalog).map_err(|source| {
            ReplayControllerError::Initialization {
                stage: "durable replay composition",
                source,
            }
        })
    }

    fn open_inner(
        config: ReplayConfig,
        inputs: ReplayDurableInputs,
        shred_leaders: bm_shred::SharedSlotPubkeys,
        adopted_catalog: Option<&bm_epoch::EpochStakeCatalog>,
    ) -> anyhow::Result<Self> {
        let ReplayDurableInputs {
            store,
            extract_dir,
            manifest,
        } = inputs;
        let bank_slot = store.bank_slot();
        validate_checkpoint_pairing(store.as_ref(), bank_slot)?;

        tracing::info!("phase 2: building leader schedule from store");
        let clock: Clock = bincode::deserialize(
            &store
                .get(&CLOCK_ID)?
                .ok_or_else(|| anyhow!("Clock sysvar missing from store"))?
                .data,
        )
        .context("decode Clock sysvar")?;
        let epoch_schedule: EpochSchedule = bincode::deserialize(
            &store
                .get(&EPOCH_SCHEDULE_ID)?
                .ok_or_else(|| anyhow!("EpochSchedule sysvar missing from store"))?
                .data,
        )
        .context("decode EpochSchedule sysvar")?;

        let oracle_epoch_retention_bound = epoch_schedule
            .get_epoch(bank_slot.saturating_sub(bm_oracle::RETENTION_SLOTS.saturating_sub(1)));
        let restored_epoch_artifacts =
            load_epoch_artifacts(store.as_ref(), &extract_dir, oracle_epoch_retention_bound)
                .map_err(anyhow::Error::msg)?;
        let mut runtime_epoch_vote_stakes = manifest.epoch_vote_stakes.clone();
        let mut runtime_epoch_authorized_voters = manifest.epoch_authorized_voters.clone();
        for artifact in restored_epoch_artifacts.values() {
            if runtime_epoch_vote_stakes.contains_key(&artifact.epoch) {
                return Err(anyhow!(
                    "generated epoch artifact {} overlaps the immutable manifest epoch window",
                    artifact.epoch
                ));
            }
            runtime_epoch_authorized_voters.insert(
                artifact.epoch,
                bm_epoch::leaders::authorized_voters_for_epoch(
                    artifact.epoch,
                    &artifact.vote_stakes,
                )
                .map_err(anyhow::Error::msg)?,
            );
            runtime_epoch_vote_stakes.insert(artifact.epoch, artifact.vote_stakes.clone());
        }
        let epoch_retention_bound =
            bm_epoch::artifacts::generated_epoch_retention_bound(clock.epoch.saturating_add(2));

        let (schedule, stats) =
            build_leader_schedule(&runtime_epoch_vote_stakes, &clock, &epoch_schedule)?;
        let epoch_end = epoch_schedule
            .get_first_slot_in_epoch(clock.epoch)
            .saturating_add(stats.slots_per_epoch);
        let mut initial_leaders = bm_epoch::leaders::slot_pubkeys_for_range(
            &schedule,
            &epoch_schedule,
            clock.epoch,
            bank_slot,
            epoch_end,
        );
        let mut slot_leaders = bm_epoch::leaders::slot_leaders_for_range(
            &schedule,
            &epoch_schedule,
            clock.epoch,
            bank_slot,
            epoch_end,
        );
        let mut future_epochs: Vec<_> = runtime_epoch_vote_stakes
            .keys()
            .copied()
            .filter(|epoch| *epoch > clock.epoch)
            .collect();
        future_epochs.sort_unstable();
        for epoch in future_epochs {
            let slots_per_epoch = epoch_schedule.get_slots_in_epoch(epoch);
            let (schedule, _) = bm_epoch::leaders::build_from_epoch_stakes(
                epoch,
                slots_per_epoch,
                &runtime_epoch_vote_stakes[&epoch],
            )
            .map_err(anyhow::Error::msg)?;
            let start = epoch_schedule.get_first_slot_in_epoch(epoch);
            let end = start.saturating_add(slots_per_epoch);
            initial_leaders.extend(bm_epoch::leaders::slot_pubkeys_for_range(
                &schedule,
                &epoch_schedule,
                epoch,
                start,
                end,
            ));
            slot_leaders.extend(bm_epoch::leaders::slot_leaders_for_range(
                &schedule,
                &epoch_schedule,
                epoch,
                start,
                end,
            ));
        }
        if initial_leaders.is_empty() {
            return Err(anyhow!(
                "leader-slot map is empty for the requested window; refusing to ingest"
            ));
        }

        let persisted_catalog = manifest_epoch_catalog(
            &runtime_epoch_vote_stakes,
            &runtime_epoch_authorized_voters,
            &epoch_schedule,
        )?;
        let epoch_catalog = if let Some(adopted) = adopted_catalog {
            for context in persisted_catalog.snapshot().values() {
                adopted.publish((**context).clone()).map_err(|error| {
                    anyhow!(
                        "spool and persisted manifest disagree on epoch {} stakes: {error}",
                        context.epoch()
                    )
                })?;
            }
            adopted.clone()
        } else {
            persisted_catalog
        };
        epoch_catalog.prune_below(epoch_retention_bound.min(oracle_epoch_retention_bound));
        if epoch_catalog.get(clock.epoch).is_none() {
            return Err(anyhow!(
                "epoch stake catalog has no context for replay epoch {}",
                clock.epoch
            ));
        }
        shred_leaders
            .install(initial_leaders.clone(), None)
            .map_err(|error| anyhow!("install initial replay shred leaders: {error}"))?;

        tracing::info!("phase 3: initializing replay driver");
        let leaders = Arc::new(slot_leaders);
        let epoch_stakes = epoch_stakes_for(&runtime_epoch_vote_stakes, clock.epoch)?;
        let driver_seed = if let Some(resume_slot) = store.checkpoint_slot() {
            if resume_slot != bank_slot {
                return Err(anyhow!(
                    "persisted checkpoint slot {resume_slot} does not match opened store slot {bank_slot}"
                ));
            }
            let (lt_hash, bank_hashes, recent_blockhashes, running_state) =
                resolve_resume_checkpoint(store.as_ref(), resume_slot)?;
            bm_replay::DriverSeed::Resume(Box::new(bm_replay::ResumeSeed {
                resume_slot,
                accounts_lt_hash_bytes: lt_hash,
                bank_hashes_bytes: bank_hashes,
                recent_blockhashes_bytes: recent_blockhashes,
                ns_per_slot: manifest.timing.ns_per_slot,
                ticks_per_slot: manifest.timing.ticks_per_slot,
                hashes_per_tick: manifest.timing.hashes_per_tick,
                epoch_stakes,
                leaders: leaders.clone(),
                running_state,
                inflation: bincode::deserialize(
                    &store
                        .checkpoint_section(bm_replay::INFLATION_CHECKPOINT_SECTION)
                        .expect("checkpoint section pairing was validated"),
                )
                .context("decode running inflation checkpoint")?,
                slots_per_year: manifest.timing.slots_per_year,
                hard_forks: manifest.hard_forks.clone(),
            }))
        } else if manifest.bank_slot == bank_slot {
            let recent_blockhashes = manifest
                .blockhash_queue
                .valid_window(MAX_PROCESSING_AGE)
                .context("validate manifest blockhash queue")?;
            bm_replay::DriverSeed::Manifest(Box::new(bm_replay::BankHashSeed {
                snapshot_slot: bank_slot,
                accounts_lt_hash: manifest.accounts_lt_hash.0,
                bank_hash: manifest.bank_hash,
                parent_hash: manifest.parent_hash,
                parent_slot: manifest.parent_slot,
                signature_count: manifest.signature_count,
                last_blockhash: recent_blockhashes[0],
                ns_per_slot: manifest.timing.ns_per_slot,
                ticks_per_slot: manifest.timing.ticks_per_slot,
                hashes_per_tick: manifest.timing.hashes_per_tick,
                epoch_stakes,
                leaders: leaders.clone(),
                capitalization: manifest.capitalization,
                block_height: manifest.timing.block_height,
                inflation: manifest_inflation(&manifest),
                slots_per_year: manifest.timing.slots_per_year,
                recent_blockhashes,
                hard_forks: manifest.hard_forks.clone(),
            }))
        } else {
            return Err(anyhow!(
                "store is at slot {bank_slot}, manifest is at {}, and no matching resume checkpoint exists",
                manifest.bank_slot
            ));
        };

        let stakes_cache = build_replay_stakes_cache(store.as_ref(), &manifest, &extract_dir)?;
        let stakes_checkpoint = store.checkpoint_section(bm_epoch::stakes::CHECKPOINT_SECTION);
        if stakes_cache.is_none() && stakes_checkpoint.is_some() {
            return Err(anyhow!(
                "checkpoint contains {} but the required stake-capture sidecar is absent",
                bm_epoch::stakes::CHECKPOINT_SECTION
            ));
        }
        if stakes_cache.is_some()
            && store.checkpoint_slot().is_some()
            && stakes_checkpoint.is_none()
        {
            return Err(anyhow!(
                "stake-capture capable store checkpoint lacks required {} section",
                bm_epoch::stakes::CHECKPOINT_SECTION
            ));
        }
        let durable_stake_delta = stakes_cache
            .as_ref()
            .map(|_| store.delta_accounts())
            .transpose()
            .context("scan durable stake-cache delta")?;

        store.set_read_cache_bytes(config.read_cache_bytes);
        let driver = bm_replay::ReplayDriver::new(
            bm_svm::SvmExecutor::new(),
            store.clone(),
            clock.clone(),
            epoch_schedule.clone(),
            epoch_catalog.clone(),
            stakes_cache,
            driver_seed,
        );
        if let Some(delta) = durable_stake_delta {
            driver
                .initialize_stakes_cache_from_durable_delta(
                    delta
                        .live
                        .into_iter()
                        .map(|(pubkey, view)| (pubkey, account_from_view(view))),
                    delta.tombstones,
                    stakes_checkpoint.as_deref(),
                )
                .map_err(anyhow::Error::msg)?;
        }
        let retained_execution_stakes = runtime_epoch_vote_stakes
            .iter()
            .filter(|(epoch, _)| **epoch >= epoch_retention_bound)
            .map(|(&epoch, stakes)| (epoch, stakes.clone()))
            .collect();
        install_initial_execution_data(&driver, &retained_execution_stakes, &epoch_schedule)
            .map_err(anyhow::Error::msg)?;
        driver.refresh_sysvar_cache();

        let selection_root = match store.checkpoint_slot() {
            Some(slot) => {
                let bytes = store
                    .checkpoint_section(bm_replay::BLOCK_ID_CHECKPOINT_SECTION)
                    .ok_or_else(|| {
                        anyhow!("checkpoint slot {slot} has no Tower block ID section")
                    })?;
                bm_replay::decode_block_ref(&bytes, slot).map_err(anyhow::Error::msg)?
            }
            None => BlockRef {
                slot: bank_slot,
                id: BlockId::new(manifest.block_id),
            },
        };
        if selection_root.slot != bank_slot {
            return Err(anyhow!(
                "persisted block-ref slot {} does not match bank slot {bank_slot}",
                selection_root.slot
            ));
        }

        let legacy_stakes = legacy_oracle_stake_weights(
            &runtime_epoch_vote_stakes,
            clock.epoch,
            stats.total_effective_stake,
        );
        let oracle_checkpoint = store.checkpoint_section(bm_replay::ORACLE_CHECKPOINT_SECTION);
        let oracle = match (store.checkpoint_slot(), oracle_checkpoint.as_deref()) {
            (Some(_), Some(blob)) => bm_oracle::Oracle::restore(
                blob,
                selection_root.slot,
                epoch_catalog.clone(),
                legacy_stakes.as_ref(),
            )?,
            (None, None) => {
                let mut oracle = bm_oracle::Oracle::new(selection_root.slot, epoch_catalog.clone());
                oracle.observe_computed(selection_root.slot, driver.chain_head().1)?;
                oracle
            }
            _ => {
                return Err(anyhow!(
                    "store and oracle checkpoints must be present together"
                ));
            }
        };
        emit_oracle_metrics(&oracle);
        let kernel = bm_replay::ReplayKernel::new(driver, selection_root)?;
        let execution_width = if config.execution_threads == 0 {
            std::thread::available_parallelism()
                .map(|width| width.get().saturating_sub(2))
                .unwrap_or(1)
                .max(1)
        } else {
            config.execution_threads
        };
        let resources = bm_replay::ReplayResources {
            verification_pool: ThreadPoolBuilder::new()
                .num_threads(4)
                .thread_name(|index| format!("bmReplayVerify{index:02}"))
                .build()?,
            execution_pool: ThreadPoolBuilder::new()
                .num_threads(execution_width)
                .thread_name(|index| format!("bmReplayExec{index:02}"))
                .build()?,
            execution_width,
        };
        ::metrics::gauge!(bm_replay::metrics::REPLAY_EXEC_POOL_THREADS).set(execution_width as f64);
        let epoch_publication = EpochPublicationController::new(
            &extract_dir,
            &restored_epoch_artifacts,
            epoch_catalog.clone(),
            shred_leaders,
            epoch_schedule,
        )
        .map_err(anyhow::Error::msg)?;
        // Publication is the final fallible durable acquisition. From this
        // point the complete controller owns its abort-or-drain lifecycle.
        let (publisher, publication_service) = store.publication(bm_store::PublicationConfig {
            checkpoint_interval_slots: config.checkpoint_interval_slots,
            max_candidate_bytes: PUBLISH_CANDIDATE_BYTES,
            max_dirty_suffix_bytes: MAX_DIRTY_SUFFIX_BYTES,
        })?;

        Ok(Self {
            store,
            kernel,
            oracle,
            epoch_publication,
            publisher: Arc::new(publisher),
            publication_service: Some(publication_service),
            resources,
            selection_root,
            epoch_catalog,
        })
    }

    pub fn selection_root(&self) -> BlockRef {
        self.selection_root
    }

    pub fn epoch_catalog(&self) -> bm_epoch::EpochStakeCatalog {
        self.epoch_catalog.clone()
    }

    pub fn run(
        mut self,
        ports: ReplayPorts,
        tip: TipView,
        shutdown: ReplayShutdown,
    ) -> Result<ReplayExit, ReplayControllerError> {
        let service = self
            .publication_service
            .take()
            .expect("complete replay controller owns an unstarted publisher service");
        let mut publisher = PublisherHost::start(self.publisher.clone(), service)?;
        let result = self.run_loop(ports, tip, shutdown.requested(), &mut publisher);
        shutdown.request();
        shutdown.wait_for_producers();
        emit_replay_runtime_metrics(
            &self.kernel,
            &self.oracle,
            self.store.as_ref(),
            self.publisher.as_ref(),
        );
        let drain = publisher.shutdown();
        match (result, drain) {
            (Err(replay), Err(publisher)) => {
                Err(ReplayControllerError::PublisherDrainAfterFailure {
                    replay: Box::new(replay),
                    publisher: Box::new(publisher),
                })
            }
            (Err(error), Ok(_)) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(exit), Ok(_)) => Ok(exit),
        }
    }

    fn run_loop(
        &mut self,
        ports: ReplayPorts,
        tip: TipView,
        shutdown: &AtomicBool,
        publisher_host: &mut PublisherHost,
    ) -> Result<ReplayExit, ReplayControllerError> {
        let selected_disconnected_live = ::metrics::counter!(
            bm_shred::metrics::SELECTION_SELECTED_DISCONNECTED,
            "side" => "consumer",
            "outcome" => "live"
        );
        let selected_disconnected_shutdown = ::metrics::counter!(
            bm_shred::metrics::SELECTION_SELECTED_DISCONNECTED,
            "side" => "consumer",
            "outcome" => "shutdown"
        );
        let ack_disconnected_live = ::metrics::counter!(
            bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
            "side" => "producer",
            "outcome" => "live"
        );
        let ack_disconnected_shutdown = ::metrics::counter!(
            bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
            "side" => "producer",
            "outcome" => "shutdown"
        );
        let mut last_metrics = Instant::now();
        let replay_started = Instant::now();
        let mut progress = ReplayProgressMetrics::new(self.kernel.current_slot());
        loop {
            if shutdown.load(Ordering::Acquire) {
                return Ok(ReplayExit::Shutdown);
            }
            if let Some(result) = publisher_host.join_finished() {
                return match result {
                    Ok(exit) => Err(ReplayControllerError::PublisherPremature(exit)),
                    Err(error) => Err(error),
                };
            }
            self.publisher.check_failure()?;
            ::metrics::counter!(bm_replay::metrics::REPLAY_HEARTBEAT).increment(1);
            if last_metrics.elapsed() >= Duration::from_secs(10) {
                emit_replay_progress_metrics(
                    &mut progress,
                    self.kernel.current_slot(),
                    tip.load(),
                    last_metrics.elapsed().as_secs_f64(),
                    replay_started.elapsed().as_secs_f64(),
                );
                emit_replay_runtime_metrics(
                    &self.kernel,
                    &self.oracle,
                    self.store.as_ref(),
                    self.publisher.as_ref(),
                );
                last_metrics = Instant::now();
            }
            let block = match ports.selected.recv_timeout(Duration::from_millis(100)) {
                Ok(block) => block,
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    if shutdown.load(Ordering::Acquire) {
                        selected_disconnected_shutdown.increment(1);
                        return Ok(ReplayExit::Shutdown);
                    }
                    selected_disconnected_live.increment(1);
                    return Err(ReplayControllerError::SelectedDisconnected);
                }
            };
            match self.process_selected(block)? {
                ProcessOutcome::Applied {
                    acknowledgement,
                    bank_hash,
                } => {
                    tracing::debug!(%bank_hash, "selected block accepted");
                    if !send_applied(
                        &ports.applied,
                        acknowledgement,
                        shutdown,
                        &ack_disconnected_live,
                        &ack_disconnected_shutdown,
                    )? {
                        return Ok(ReplayExit::Shutdown);
                    }
                }
                ProcessOutcome::CleanHalt { slot, epoch } => {
                    tracing::warn!(slot, epoch, "clean replay boundary halt");
                    shutdown.store(true, Ordering::Release);
                    return Ok(ReplayExit::CleanHalt);
                }
            }
        }
    }

    fn process_selected(
        &mut self,
        block: ReplayBlock,
    ) -> Result<ProcessOutcome, ReplayControllerError> {
        let prepared = match self.kernel.preflight_block(block)? {
            bm_replay::BlockPreflight::Ready(prepared) => prepared,
            bm_replay::BlockPreflight::CleanHalt {
                prepared, epoch, ..
            } => {
                return Ok(ProcessOutcome::CleanHalt {
                    slot: prepared.block().slot,
                    epoch,
                });
            }
            bm_replay::BlockPreflight::NeedsEpochPublication {
                prepared,
                generated,
            } => {
                let slot = prepared.block().slot;
                let published = self
                    .epoch_publication
                    .publish_generated(generated)
                    .map_err(ReplayControllerError::EpochPublication)?;
                require_ready_after_publication(
                    slot,
                    self.kernel
                        .resume_epoch(prepared, published.execution)
                        .map_err(
                            |source| ReplayControllerError::PostPublicationResumeFailed {
                                slot,
                                source: Box::new(source),
                            },
                        )?,
                )?
            }
        };
        let mut applied = self.kernel.execute_block(prepared, &self.resources)?;
        self.kernel.emit_execution_metrics(&applied)?;

        let oracle_started = Instant::now();
        observe_applied_oracle(
            &mut self.oracle,
            self.store.as_ref(),
            applied.block.slot,
            applied.bank_hash,
            &applied.successful_votes,
        )?;
        ::metrics::counter!(bm_replay::metrics::REPLAY_ORACLE_RECONCILE_NS)
            .increment(elapsed_ns(oracle_started));
        emit_oracle_metrics(&self.oracle);

        let checkpoint_started = Instant::now();
        insert_checkpoint_section(
            &mut applied.checkpoint,
            bm_replay::BLOCK_ID_CHECKPOINT_SECTION,
            bm_replay::encode_block_ref(applied.block).to_vec(),
        )?;
        insert_checkpoint_section(
            &mut applied.checkpoint,
            bm_replay::ORACLE_CHECKPOINT_SECTION,
            self.oracle
                .checkpoint_blob()
                .map_err(ReplayControllerError::EncodeOracleCheckpoint)?,
        )?;
        insert_checkpoint_section(
            &mut applied.checkpoint,
            bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION,
            self.epoch_publication
                .checkpoint_blob()
                .map_err(ReplayControllerError::EncodeEpochCheckpoint)?,
        )?;
        self.publisher
            .observe_checkpoint(applied.block.slot, applied.checkpoint.clone())?;
        self.publisher.check_failure()?;
        ::metrics::counter!(bm_replay::metrics::REPLAY_CHECKPOINT_SEAL_NS)
            .increment(elapsed_ns(checkpoint_started));
        ::metrics::gauge!(bm_replay::metrics::REPLAY_DURABLE_FRONTIER)
            .set(self.store.durable_slot() as f64);

        let bank_hash = applied.bank_hash;
        let acknowledgement = self.kernel.acknowledge(applied)?;
        Ok(ProcessOutcome::Applied {
            acknowledgement,
            bank_hash,
        })
    }
}

fn send_applied(
    applied: &Sender<ReplayApplied>,
    acknowledgement: ReplayApplied,
    shutdown: &AtomicBool,
    disconnected_live: &::metrics::Counter,
    disconnected_shutdown: &::metrics::Counter,
) -> Result<bool, ReplayControllerError> {
    match applied.try_send(acknowledgement) {
        Ok(()) => Ok(true),
        Err(crossbeam_channel::TrySendError::Full(_)) => Err(ReplayControllerError::AppliedFull),
        Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
            if shutdown.load(Ordering::Acquire) {
                disconnected_shutdown.increment(1);
                Ok(false)
            } else {
                disconnected_live.increment(1);
                Err(ReplayControllerError::AppliedDisconnected)
            }
        }
    }
}

impl Drop for ReplayController {
    fn drop(&mut self) {
        // Before `run` takes the service there is no worker to join. Abort the
        // unopened publication lifecycle so failed process composition cannot
        // be mistaken for a clean generation.
        if self.publication_service.is_some() {
            self.publisher.abort();
        }
    }
}

enum ProcessOutcome {
    Applied {
        acknowledgement: ReplayApplied,
        bank_hash: Hash,
    },
    CleanHalt {
        slot: Slot,
        epoch: Epoch,
    },
}

struct PublisherHost {
    controller: Arc<bm_store::PublicationController>,
    thread: Option<JoinHandle<Result<bm_store::PublisherExit, bm_store::PublisherError>>>,
}

impl PublisherHost {
    fn start(
        controller: Arc<bm_store::PublicationController>,
        service: bm_store::PublicationService,
    ) -> Result<Self, ReplayControllerError> {
        let thread = match std::thread::Builder::new()
            .name("bmStorePublish".into())
            .spawn(move || service.run())
        {
            Ok(thread) => thread,
            Err(error) => {
                controller.close();
                return Err(ReplayControllerError::Initialization {
                    stage: "publisher host",
                    source: error.into(),
                });
            }
        };
        Ok(Self {
            controller,
            thread: Some(thread),
        })
    }

    fn join_finished(&mut self) -> Option<Result<bm_store::PublisherExit, ReplayControllerError>> {
        if !self.thread.as_ref().is_some_and(JoinHandle::is_finished) {
            return None;
        }
        Some(join_publisher(
            self.thread.take().expect("finished publisher has a handle"),
        ))
    }

    fn shutdown(&mut self) -> Result<bm_store::PublisherExit, ReplayControllerError> {
        self.controller.close();
        match self.thread.take() {
            Some(thread) => join_publisher(thread),
            None => Ok(bm_store::PublisherExit::Shutdown),
        }
    }
}

impl Drop for PublisherHost {
    fn drop(&mut self) {
        self.controller.abort();
        if let Some(thread) = self.thread.take() {
            let _ = join_publisher(thread);
        }
    }
}

fn join_publisher(
    thread: JoinHandle<Result<bm_store::PublisherExit, bm_store::PublisherError>>,
) -> Result<bm_store::PublisherExit, ReplayControllerError> {
    thread
        .join()
        .map_err(|_| ReplayControllerError::PublisherHostPanic)?
        .map_err(ReplayControllerError::Publisher)
}

fn validate_checkpoint_pairing(store: &AccountsStore, bank_slot: Slot) -> anyhow::Result<()> {
    if store.checkpoint_slot().is_some() {
        for section in [
            bm_replay::BLOCK_ID_CHECKPOINT_SECTION,
            bm_replay::ORACLE_CHECKPOINT_SECTION,
            bm_epoch::stakes::CHECKPOINT_SECTION,
            bm_replay::INFLATION_CHECKPOINT_SECTION,
            bm_replay::EPOCH_ARTIFACTS_CHECKPOINT_SECTION,
        ] {
            if store.checkpoint_section(section).is_none() {
                return Err(anyhow!(
                    "forward checkpoint at slot {bank_slot} lacks required paired section {section}"
                ));
            }
        }
    }
    Ok(())
}

fn require_ready_after_publication(
    slot: Slot,
    outcome: bm_replay::BlockPreflight,
) -> Result<bm_replay::PreparedBlock, ReplayControllerError> {
    match outcome {
        bm_replay::BlockPreflight::Ready(prepared) => Ok(prepared),
        bm_replay::BlockPreflight::NeedsEpochPublication { .. } => Err(post_publication_error(
            slot,
            PostPublicationOutcome::NeedsEpochPublication,
        )),
        bm_replay::BlockPreflight::CleanHalt { .. } => Err(post_publication_error(
            slot,
            PostPublicationOutcome::CleanHalt,
        )),
    }
}

fn post_publication_error(slot: Slot, outcome: PostPublicationOutcome) -> ReplayControllerError {
    ReplayControllerError::PostPublicationResume { slot, outcome }
}

fn insert_checkpoint_section(
    checkpoint: &mut bm_replay::ports::ReplayCheckpoint,
    name: &'static str,
    bytes: Vec<u8>,
) -> Result<(), ReplayControllerError> {
    let section = CheckpointSection::new(name, bytes).map_err(|error| {
        ReplayControllerError::CheckpointSection {
            name,
            reason: error.to_string(),
        }
    })?;
    checkpoint
        .sections
        .insert(section)
        .map_err(|error| ReplayControllerError::CheckpointSection {
            name,
            reason: error.to_string(),
        })
}

fn observe_applied_oracle(
    oracle: &mut bm_oracle::Oracle,
    store: &AccountsStore,
    slot: Slot,
    bank_hash: Hash,
    votes: &[bm_replay::AppliedVote],
) -> Result<(), ReplayControllerError> {
    if let Err(mismatch) = oracle.observe_computed(slot, bank_hash) {
        return record_oracle_mismatch(store, mismatch, oracle.stats().mismatched);
    }
    for vote in votes {
        if let Err(mismatch) = oracle.observe_attestation(bm_oracle::VoteAttestation {
            voter: vote.voter,
            slot: vote.slot,
            bank_hash: vote.bank_hash,
        }) {
            return record_oracle_mismatch(store, mismatch, oracle.stats().mismatched);
        }
    }
    Ok(())
}

fn record_oracle_mismatch(
    store: &AccountsStore,
    mismatch: bm_oracle::MismatchError,
    mismatched: u64,
) -> Result<(), ReplayControllerError> {
    ::metrics::counter!(bm_replay::metrics::BANKHASH_MISMATCHED).absolute(mismatched);
    match store.record_bank_hash_mismatch(
        mismatch.slot,
        mismatch.computed.to_bytes(),
        mismatch.cluster.to_bytes(),
    ) {
        Ok(()) => Err(ReplayControllerError::OracleMismatch(mismatch)),
        Err(error) => Err(ReplayControllerError::OracleMismatchAndPoison {
            mismatch,
            poison_error: error.to_string(),
        }),
    }
}

fn emit_oracle_metrics(oracle: &bm_oracle::Oracle) {
    let stats = oracle.stats();
    ::metrics::counter!(bm_replay::metrics::BANKHASH_MATCHED).absolute(stats.matched);
    ::metrics::counter!(bm_replay::metrics::BANKHASH_MISMATCHED).absolute(stats.mismatched);
    ::metrics::counter!(bm_replay::metrics::BANKHASH_CLUSTER_ONLY).absolute(stats.cluster_only);
    ::metrics::counter!(bm_replay::metrics::BANKHASH_DISAGREEMENTS)
        .absolute(stats.cluster_disagreements);
    ::metrics::counter!(bm_replay::metrics::BANKHASH_COMPUTED).absolute(stats.computed);
    ::metrics::counter!(bm_replay::metrics::BANKHASH_RECONCILED)
        .absolute(stats.matched.saturating_add(stats.mismatched));
    ::metrics::counter!(bm_replay::metrics::BANKHASH_COMPUTED_UNRECONCILED)
        .absolute(stats.computed_unreconciled);
    ::metrics::gauge!(bm_replay::metrics::BANKHASH_PENDING).set(oracle.pending() as f64);
    ::metrics::gauge!(bm_replay::metrics::BANKHASH_OLDEST_UNRECONCILED)
        .set(oracle.oldest_unreconciled().unwrap_or(0) as f64);
    ::metrics::gauge!(bm_replay::metrics::REPLAY_ORACLE_RECONCILED_FRONTIER)
        .set(oracle.reconciled_frontier() as f64);
}

fn emit_replay_runtime_metrics(
    kernel: &bm_replay::ReplayKernel<AccountsStore, bm_svm::SvmExecutor>,
    oracle: &bm_oracle::Oracle,
    store: &AccountsStore,
    publisher: &bm_store::PublicationController,
) {
    emit_oracle_metrics(oracle);
    ::metrics::counter!(bm_replay::metrics::REPLAY_VOTE_TIMESTAMP_NS)
        .increment(kernel.take_vote_timestamp_ns());
    ::metrics::gauge!(bm_replay::metrics::REPLAY_EXECUTED_FRONTIER)
        .set(kernel.current_slot() as f64);
    emit_store_metrics(store, publisher);
}

fn emit_store_metrics(store: &AccountsStore, publisher: &bm_store::PublicationController) {
    let delta = store.delta_stats();
    let snapshot = store.metrics_snapshot();
    ::metrics::gauge!(bm_replay::metrics::REPLAY_DURABLE_FRONTIER).set(store.durable_slot() as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_HOT_ACCOUNTS)
        .set(store.dirty_suffix_accounts() as f64);
    ::metrics::gauge!(bm_replay::metrics::STORE_DIRTY_SUFFIX_BYTES)
        .set(store.dirty_suffix_bytes() as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_FLUSH_BACKLOG).set(publisher.pending() as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_FLUSH_ERROR)
        .set(publisher.check_failure().is_err() as u8 as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_DELTA_SEGMENTS).set(delta.segments as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_DELTA_ALIVE_BYTES).set(delta.alive_bytes as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_DELTA_CAPACITY_BYTES)
        .set(delta.capacity_bytes as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_DELTA_OCCUPIED_SLOT_BYTES)
        .set(delta.occupied_slot_bytes as f64);
    ::metrics::gauge!(bm_replay::metrics::OVERLAY_DELTA_PENDING_FREE_BYTES)
        .set(delta.pending_free_bytes as f64);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_DELTA_ALLOCATIONS).absolute(delta.allocations);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_DELTA_REUSED_ALLOCATIONS)
        .absolute(delta.reused);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_DELTA_READ_RETRIES)
        .absolute(delta.read_retries);
    ::metrics::gauge!(bm_replay::metrics::STORE_DISK_AVAILABLE_BYTES)
        .set(delta.disk_available_bytes as f64);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_GET_HOT).absolute(snapshot.get_hot);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_GET_BASE).absolute(snapshot.get_base);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_BASE_CACHE_HIT).absolute(snapshot.cache_hit);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_BASE_CACHE_MISS).absolute(snapshot.cache_miss);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_BASE_CACHE_EVICTS)
        .absolute(snapshot.cache_evicts);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_BASE_CACHE_SEED).absolute(snapshot.cache_seed);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_SLOTS_COMMITTED)
        .absolute(snapshot.slots_committed);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_ACCOUNTS_WRITTEN)
        .absolute(snapshot.accounts_written);
    ::metrics::counter!(bm_replay::metrics::OVERLAY_FLUSH_COMMIT_NS).absolute(snapshot.commit_ns);
}

struct ReplayProgressMetrics {
    initial_slot: Slot,
    last_slot: Slot,
    last_tip: Slot,
    replay_rate: Option<f64>,
    tip_rate: Option<f64>,
    caught_up: bool,
}

impl ReplayProgressMetrics {
    fn new(initial_slot: Slot) -> Self {
        Self {
            initial_slot,
            last_slot: initial_slot,
            last_tip: 0,
            replay_rate: None,
            tip_rate: None,
            caught_up: false,
        }
    }
}

fn emit_replay_progress_metrics(
    metrics: &mut ReplayProgressMetrics,
    current_slot: Slot,
    tip_slot: Slot,
    interval_secs: f64,
    elapsed_secs: f64,
) {
    let interval_secs = interval_secs.max(f64::EPSILON);
    let replay_sample = current_slot.saturating_sub(metrics.last_slot) as f64 / interval_secs;
    let replay_rate = update_rate(&mut metrics.replay_rate, replay_sample);
    let tip_delta = if tip_slot == 0 || metrics.last_tip == 0 {
        0
    } else {
        tip_slot.saturating_sub(metrics.last_tip)
    };
    let tip_rate = update_rate(&mut metrics.tip_rate, tip_delta as f64 / interval_secs);
    metrics.last_slot = current_slot;
    metrics.last_tip = tip_slot;
    ::metrics::gauge!(bm_replay::metrics::REPLAY_SLOTS_PER_SEC).set(replay_rate);
    ::metrics::gauge!(bm_replay::metrics::TIP_SLOTS_PER_SEC).set(tip_rate);
    if tip_slot == 0 {
        return;
    }
    let lag = tip_slot.saturating_sub(current_slot);
    let span = tip_slot.saturating_sub(metrics.initial_slot);
    let progress = if span == 0 {
        1.0
    } else {
        current_slot.saturating_sub(metrics.initial_slot).min(span) as f64 / span as f64
    };
    let closing_rate = replay_rate - tip_rate;
    let eta = if lag <= CAUGHT_UP_LAG_SLOTS {
        0.0
    } else if closing_rate > 0.0 {
        lag as f64 / closing_rate
    } else {
        f64::INFINITY
    };
    ::metrics::gauge!(bm_replay::metrics::REPLAY_LAG_SLOTS).set(lag as f64);
    ::metrics::gauge!(bm_replay::metrics::CATCHUP_PROGRESS_RATIO).set(progress);
    ::metrics::gauge!(bm_replay::metrics::CATCHUP_ETA_SECONDS).set(eta);
    if !metrics.caught_up && lag <= CAUGHT_UP_LAG_SLOTS {
        metrics.caught_up = true;
        ::metrics::gauge!(bm_replay::metrics::CATCHUP_SECONDS).set(elapsed_secs);
    }
}

fn update_rate(rate: &mut Option<f64>, sample: f64) -> f64 {
    let next = rate.map_or(sample, |previous| {
        previous + RATE_EMA_ALPHA * (sample - previous)
    });
    *rate = Some(next);
    next
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

type ResumeCheckpoint = (Vec<u8>, Vec<u8>, Vec<u8>, (u64, u64));

fn resolve_resume_checkpoint(
    store: &AccountsStore,
    resume_slot: Slot,
) -> anyhow::Result<ResumeCheckpoint> {
    let running_state = decode_running_state(store.running_state_blob())?;
    let recent_id = sysvar::recent_blockhashes::id();
    let recent_data = store
        .get(&recent_id)?
        .ok_or_else(|| anyhow!("persisted RecentBlockhashes sysvar account is missing"))?
        .data;
    let lt_hash = store
        .lt_hash_blob()
        .ok_or_else(|| anyhow!("checkpoint is missing its lt_hash blob"))?;
    let bank_hashes = store
        .bank_hashes_blob()
        .ok_or_else(|| anyhow!("checkpoint is missing its bank_hashes blob"))?;
    let recent = store
        .recent_blockhashes_blob()
        .ok_or_else(|| anyhow!("checkpoint is missing its recent_blockhashes blob"))?;
    bm_replay::driver::validate_resume_checkpoint_blobs(
        resume_slot,
        &lt_hash,
        &bank_hashes,
        &recent,
        running_state.1,
        &recent_data,
    )
    .map_err(|error| anyhow!("invalid checkpoint at slot {resume_slot}: {error}"))?;
    Ok((lt_hash, bank_hashes, recent, running_state))
}

fn decode_running_state(blob: Option<Vec<u8>>) -> anyhow::Result<(u64, u64)> {
    let blob = blob
        .filter(|blob| !blob.is_empty())
        .ok_or_else(|| anyhow!("checkpoint has no running_state blob"))?;
    if blob.len() != std::mem::size_of::<(u64, u64)>() {
        return Err(anyhow!(
            "checkpoint running_state blob is {} bytes; expected {}",
            blob.len(),
            std::mem::size_of::<(u64, u64)>()
        ));
    }
    bincode::deserialize(&blob).context("decode checkpoint running_state")
}

fn manifest_inflation(manifest: &ManifestSeed) -> solana_inflation::Inflation {
    let mut inflation = solana_inflation::Inflation::default();
    inflation.initial = manifest.inflation.initial;
    inflation.terminal = manifest.inflation.terminal;
    inflation.taper = manifest.inflation.taper;
    inflation.foundation = manifest.inflation.foundation;
    inflation.foundation_term = manifest.inflation.foundation_term;
    inflation
}

fn epoch_stakes_for(
    epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
    epoch: Epoch,
) -> anyhow::Result<HashMap<Pubkey, (u64, ())>> {
    let votes = epoch_vote_stakes
        .get(&epoch)
        .ok_or_else(|| anyhow!("no required frozen vote stakes for epoch {epoch}"))?;
    Ok(votes
        .iter()
        .filter(|(_, stake, _)| *stake != 0)
        .map(|(pubkey, stake, _)| (*pubkey, (*stake, ())))
        .collect())
}

fn legacy_oracle_stake_weights(
    epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
    epoch: Epoch,
    total_effective_stake: u64,
) -> Option<(HashMap<Pubkey, u64>, u64)> {
    Some((
        epoch_vote_stakes
            .get(&epoch)?
            .iter()
            .map(|(pubkey, stake, _)| (*pubkey, *stake))
            .collect(),
        total_effective_stake,
    ))
}

fn build_replay_stakes_cache(
    store: &AccountsStore,
    manifest: &ManifestSeed,
    extract_dir: &Path,
) -> anyhow::Result<Option<Arc<bm_epoch::stakes::ReplayStakesCache>>> {
    let Some(captured) = bm_snapshot::load_stake_capture(extract_dir)? else {
        tracing::warn!("store predates stake capture; replay will halt at the epoch boundary");
        return Ok(None);
    };
    let seed = bm_epoch::stakes::ReplayStakesSeed {
        vote_accounts: manifest.live_stakes.vote_accounts.clone(),
        stake_delegations: manifest.live_stakes.stake_delegations.clone(),
        unused: manifest.live_stakes.unused,
        epoch: manifest.live_stakes.epoch,
        stake_history: manifest.live_stakes.stake_history.clone(),
    };
    let load_error = Mutex::new(None::<String>);
    let cache = bm_epoch::stakes::ReplayStakesCache::from_seed(seed, |pubkey| {
        if let Some(account) = captured.get(pubkey)
            && store.base_location(pubkey) == Some((account.av_index, account.offset))
        {
            return Some(account.to_account_shared_data());
        }
        match store.base_get(pubkey) {
            Ok(account) => account.map(account_from_view),
            Err(error) => {
                let mut first = load_error.lock().unwrap();
                if first.is_none() {
                    *first = Some(format!("read base stake account {pubkey}: {error}"));
                }
                None
            }
        }
    });
    if let Some(error) = load_error.into_inner().unwrap() {
        return Err(anyhow!(error));
    }
    Ok(Some(Arc::new(cache.map_err(|error| {
        anyhow!("restore replay stake cache: {error}")
    })?)))
}

fn account_from_view(view: AccountView) -> AccountSharedData {
    AccountSharedData::from(Account {
        lamports: view.lamports,
        data: view.data,
        owner: view.owner,
        executable: view.executable,
        rent_epoch: view.rent_epoch,
    })
}

pub fn manifest_epoch_catalog(
    epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
    epoch_authorized_voters: &HashMap<Epoch, HashMap<Pubkey, Pubkey>>,
    epoch_schedule: &EpochSchedule,
) -> anyhow::Result<bm_epoch::EpochStakeCatalog> {
    let catalog = bm_epoch::EpochStakeCatalog::new(epoch_schedule.clone());
    let mut epochs: Vec<_> = epoch_vote_stakes.keys().copied().collect();
    epochs.sort_unstable();
    for epoch in epochs {
        let authorized = epoch_authorized_voters
            .get(&epoch)
            .ok_or_else(|| anyhow!("manifest has no authorized-voter map for epoch {epoch}"))?;
        let records = epoch_vote_stakes[&epoch]
            .iter()
            .filter(|(_, stake, _)| *stake != 0)
            .map(|(vote_pubkey, stake, _)| {
                Ok(bm_epoch::EpochStakeRecord {
                    vote_pubkey: *vote_pubkey,
                    stake: *stake,
                    authorized_voter: authorized.get(vote_pubkey).copied().ok_or_else(|| {
                        anyhow!(
                            "vote account {vote_pubkey} has no authorized voter in epoch {epoch}"
                        )
                    })?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let context = bm_epoch::EpochStakeContext::new(epoch, records)
            .map_err(|error| anyhow!("invalid epoch {epoch} stakes: {error}"))?;
        catalog
            .publish(context)
            .map_err(|error| anyhow!("publish epoch {epoch} stakes: {error}"))?;
    }
    Ok(catalog)
}

fn build_leader_schedule(
    epoch_vote_stakes: &HashMap<Epoch, Vec<(Pubkey, u64, AccountSharedData)>>,
    clock: &Clock,
    epoch_schedule: &EpochSchedule,
) -> anyhow::Result<(LeaderSchedule, bm_epoch::leaders::LeaderScheduleStats)> {
    let vote_stakes = epoch_vote_stakes.get(&clock.epoch).ok_or_else(|| {
        anyhow!(
            "snapshot manifest has no frozen epoch stakes for current epoch {}",
            clock.epoch
        )
    })?;
    bm_epoch::leaders::build_from_epoch_stakes(
        clock.epoch,
        epoch_schedule.get_slots_in_epoch(clock.epoch),
        vote_stakes,
    )
    .map_err(anyhow::Error::msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(slot: Slot, byte: u8) -> BlockRef {
        BlockRef {
            slot,
            id: BlockId::new(Hash::new_from_array([byte; 32])),
        }
    }

    #[test]
    fn config_rejects_zero_checkpoint_interval() {
        assert!(matches!(
            ReplayConfig::new(0, 0, 1),
            Err(ReplayConfigError::ZeroCheckpointInterval)
        ));
    }

    #[test]
    fn saturated_applied_link_is_typed_fatal() {
        ::metrics::with_local_recorder(&bm_metrics::Collector::default(), || {
            let live = ::metrics::counter!(
                bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
                "side" => "producer",
                "outcome" => "live"
            );
            let stopped = ::metrics::counter!(
                bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
                "side" => "producer",
                "outcome" => "shutdown"
            );
            let (tx, _rx) = crossbeam_channel::bounded(1);
            tx.send(ReplayApplied::new(block(1, 1))).unwrap();
            assert!(matches!(
                send_applied(
                    &tx,
                    ReplayApplied::new(block(2, 2)),
                    &AtomicBool::new(false),
                    &live,
                    &stopped,
                ),
                Err(ReplayControllerError::AppliedFull)
            ));
        });
    }

    #[test]
    fn applied_disconnect_distinguishes_live_from_shutdown() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            for stopped in [false, true] {
                let live = ::metrics::counter!(
                    bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
                    "side" => "producer",
                    "outcome" => "live"
                );
                let shutdown = ::metrics::counter!(
                    bm_shred::metrics::SELECTION_ACK_DISCONNECTED,
                    "side" => "producer",
                    "outcome" => "shutdown"
                );
                let (tx, rx) = crossbeam_channel::bounded(1);
                drop(rx);
                let result = send_applied(
                    &tx,
                    ReplayApplied::new(block(1, 1)),
                    &AtomicBool::new(stopped),
                    &live,
                    &shutdown,
                );
                assert_eq!(result.is_err(), !stopped);
            }
        });
        let rendered = collector.render();
        assert!(
            rendered.contains(
                "bm_selection_ack_disconnected_total{side=\"producer\",outcome=\"live\"} 1"
            )
        );
        assert!(rendered.contains(
            "bm_selection_ack_disconnected_total{side=\"producer\",outcome=\"shutdown\"} 1"
        ));
    }

    #[test]
    fn unopened_controller_publisher_is_aborted_on_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store
            .publication(bm_store::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        let controller = Arc::new(controller);
        controller.abort();
        assert_eq!(service.run().unwrap(), bm_store::PublisherExit::Shutdown);
        assert!(matches!(controller.check_failure(), Ok(())));
    }

    #[test]
    fn hosted_publisher_drop_rolls_back_startup_and_joins_service() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (controller, service) = store
            .publication(bm_store::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        let controller = Arc::new(controller);
        let host = PublisherHost::start(controller.clone(), service).unwrap();
        drop(host);
        assert!(matches!(
            controller.observe_checkpoint(
                0,
                bm_replay::ports::ReplayCheckpoint {
                    lt_hash: Vec::new(),
                    bank_hashes: Vec::new(),
                    recent_blockhashes: Vec::new(),
                    running_state: Vec::new(),
                    sections: Default::default(),
                }
            ),
            Err(bm_store::PublisherError::Stopped)
        ));
    }

    #[test]
    fn post_publication_clean_halt_is_typed_fatal() {
        let publication_hook = std::sync::atomic::AtomicUsize::new(0);
        publication_hook.fetch_add(1, Ordering::Relaxed);
        let error = post_publication_error(64, PostPublicationOutcome::CleanHalt);
        assert_eq!(publication_hook.load(Ordering::Relaxed), 1);
        assert!(matches!(
            error,
            ReplayControllerError::PostPublicationResume {
                slot: 64,
                outcome: PostPublicationOutcome::CleanHalt,
            }
        ));
        assert_eq!(error.fatal_reason(), "epoch_advance");
    }

    #[test]
    fn retroactive_oracle_mismatch_refuses_persistence_and_never_reaches_ack() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let catalog = bm_epoch::EpochStakeCatalog::new(EpochSchedule::custom(32, 32, false));
        let voter = Pubkey::new_unique();
        catalog
            .publish(
                bm_epoch::EpochStakeContext::new(
                    0,
                    vec![bm_epoch::EpochStakeRecord {
                        vote_pubkey: voter,
                        stake: 100,
                        authorized_voter: voter,
                    }],
                )
                .unwrap(),
            )
            .unwrap();
        let mut oracle = bm_oracle::Oracle::new(0, catalog);
        let expected = Hash::new_from_array([1; 32]);
        let computed = Hash::new_from_array([2; 32]);
        oracle
            .observe_attestation(bm_oracle::VoteAttestation {
                voter,
                slot: 1,
                bank_hash: expected,
            })
            .unwrap();
        let (publisher, service) = store
            .publication(bm_store::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        let acknowledgements = std::sync::atomic::AtomicUsize::new(0);
        let source: Arc<[bm_replay::ports::ReplayEntry]> =
            Arc::from([bm_replay::ports::ReplayEntry {
                num_hashes: 1,
                hash: Hash::new_from_array([7; 32]),
                transactions: Vec::new(),
            }]);
        let source_observer = source.clone();
        let pending_authority = source;
        let collector = bm_metrics::Collector::default();
        let error = ::metrics::with_local_recorder(&collector, || {
            observe_applied_oracle(&mut oracle, &store, 1, computed, &[])
        })
        .unwrap_err();
        drop(pending_authority);
        assert!(matches!(error, ReplayControllerError::OracleMismatch(_)));
        assert_eq!(acknowledgements.load(Ordering::Relaxed), 0);
        assert!(
            collector
                .render()
                .contains("bm_bankhash_mismatched_total 1")
        );
        assert_eq!(Arc::strong_count(&source_observer), 1);
        assert_eq!(store.checkpoint_slot(), None);
        publisher.close();
        assert!(service.run().is_err());
        assert_eq!(acknowledgements.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn terminal_store_metrics_emit_cache_delta_publisher_and_frontier_state() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(AccountsStore::open(dir.path()).unwrap());
        let (publisher, service) = store
            .publication(bm_store::PublicationConfig {
                checkpoint_interval_slots: 1,
                max_candidate_bytes: 1 << 20,
                max_dirty_suffix_bytes: 1 << 20,
            })
            .unwrap();
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            emit_store_metrics(store.as_ref(), &publisher);
        });
        let rendered = collector.render();
        for metric in [
            "bm_replay_durable_frontier",
            "bm_overlay_flush_backlog",
            "bm_overlay_delta_segments",
            "bm_overlay_base_cache_hit_total",
            "bm_overlay_slots_committed_total",
        ] {
            assert!(
                rendered.contains(metric),
                "missing terminal metric {metric}"
            );
        }
        publisher.close();
        service.run().unwrap();
    }

    #[test]
    fn replay_metrics_are_deterministic_and_complete() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            ::metrics::gauge!(bm_replay::metrics::REPLAY_EXEC_POOL_THREADS).set(6.0);
            ::metrics::counter!(bm_replay::metrics::REPLAY_ORACLE_RECONCILE_NS).increment(17);
            ::metrics::counter!(bm_replay::metrics::REPLAY_CHECKPOINT_SEAL_NS).increment(23);
            let mut progress = ReplayProgressMetrics::new(100);
            emit_replay_progress_metrics(&mut progress, 120, 200, 10.0, 10.0);
            emit_replay_progress_metrics(&mut progress, 190, 210, 10.0, 20.0);
        });
        let metrics = collector.render();
        for sample in [
            "bm_replay_exec_pool_threads 6",
            "bm_replay_oracle_reconcile_ns_total 17",
            "bm_replay_checkpoint_seal_ns_total 23",
            "bm_replay_slots_per_sec 3.5",
            "bm_tip_slots_per_sec 0.3",
            "bm_replay_lag_slots 20",
            "bm_catchup_progress_ratio 0.8181818181818182",
            "bm_catchup_eta_seconds 0",
            "bm_catchup_seconds 20",
        ] {
            assert!(metrics.contains(sample), "missing {sample} in:\n{metrics}");
        }
    }
}
