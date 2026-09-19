//! Steady-state ownership after an already-restored native Bank is transferred.
//! Completion messages are hints, never executable identities. Only the feed
//! roots/prunes the window or publishes Banks. Execution ownership (native Rayon
//! or the installed native scheduler) is configured when constructing the feed.

use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bm_shred::{ShredFilterState, SlotComplete};
use crossbeam_channel::{Receiver, TryRecvError};
use solana_hash::Hash;
use solana_leader_schedule::SlotLeader;

use crate::{
    GossipVoteBatch,
    driver::Driver,
    execution::FrozenBankIdentity,
    feed::{Feed, FeedCandidate, FeedCheckpoint, FeedError, FeedProgress},
};

/// Incompatible with the retired executed-vote oracle checkpoint contract.
pub const CHECKS_CHECKPOINT_SECTION: &str = "bm_native_checks_v1";

/// BM transport collector used while native snapshot bootstrap is in progress.
/// Completions remain hints: the live runner revalidates exact window versions.
pub fn spawn_spool_collector(
    rx: Receiver<SlotComplete>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<BTreeMap<u64, u64>> {
    std::thread::Builder::new()
        .name("bmSpoolCollect".into())
        .spawn(move || {
            let mut slots = BTreeMap::new();
            while !stop.load(Ordering::Relaxed) {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(complete) => {
                        slots.entry(complete.slot).or_insert(complete.parent_slot);
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                }
            }
            while let Ok(complete) = rx.try_recv() {
                slots.entry(complete.slot).or_insert(complete.parent_slot);
            }
            slots
        })
        .expect("spawn spool collector")
}

/// Waiting hints export-verified per tick so every queued hint is
/// integrity-checked within bounded time without paying export cost for the
/// whole pending set each tick.
const VERIFY_WAITS_PER_TICK: usize = 32;

/// Keep BM's spool open through the observed tip with the existing 1024-slot
/// margin; a cold tip still admits 1024 slots beyond the applied frontier.
pub fn forward_prefilter_max(tip: u64, frontier: u64) -> u64 {
    tip.saturating_add(1024).max(frontier.saturating_add(1024))
}

/// At most one capacity-pressure warning per second: a restart backlog can
/// drop batches for many consecutive ticks.
fn warn_gossip_pressure(batch: usize) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let last = LAST.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 1_000
        && LAST
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::warn!(batch, "gossip batch dropped: parked-vote capacity pressure");
    }
}

/// At most one replay-progress observation per interval: sustained diagnostics
/// for waits that otherwise log nothing (missing parents, leader authority,
/// root refresh) while the frontier stalls.
fn trace_replay_wait(fields: &[(&str, u64)]) {
    const INTERVAL_MS: u64 = 5_000;
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let last = LAST.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= INTERVAL_MS
        && LAST
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::info!(frontend = ?fields, "replay wait observation");
    }
}

/// Application-owned authenticated ingress. Refresh must finish synchronously:
/// install root-derived admission, leaders and gossip stake contexts before
/// returning. A missing leader defers execution; a guessed leader is forbidden.
pub trait LiveIngress {
    fn refresh(&mut self, driver: &Driver, root: FrozenBankIdentity) -> Result<(), String>;
    fn leader(&self, slot: u64) -> Result<Option<SlotLeader>, String>;
}

/// Production root-derived leader/admission publisher. The catalog is shared
/// with verification-only gossip/tip readers; only this owner publishes epochs.
pub struct RootIngress {
    pub catalog: bm_shred::EpochStakeCatalog,
    pub applied_root: Arc<AtomicU64>,
    filter: ShredFilterState,
    pubkeys: bm_shred::sigverify::SharedSlotPubkeys,
    schedules: BTreeMap<u64, solana_leader_schedule::LeaderSchedule>,
}

impl RootIngress {
    pub fn new(
        catalog: bm_shred::EpochStakeCatalog,
        applied_root: Arc<AtomicU64>,
        filter: ShredFilterState,
        pubkeys: bm_shred::sigverify::SharedSlotPubkeys,
    ) -> Self {
        Self {
            catalog,
            applied_root,
            filter,
            pubkeys,
            schedules: BTreeMap::new(),
        }
    }
}

impl LiveIngress for RootIngress {
    fn refresh(&mut self, driver: &Driver, root: FrozenBankIdentity) -> Result<(), String> {
        use solana_runtime::{
            leader_schedule_utils,
            slot_params::{LEGACY_SLOT_PARAMS, SlotParamsArchive},
        };
        let bank = driver.exact_bank(root).map_err(|e| e.to_string())?;
        if bank.epoch_schedule() != self.catalog.epoch_schedule() {
            return Err("native ingress epoch schedule mismatch".into());
        }
        let epoch = bank.epoch();
        let last = bank.epoch_schedule().get_leader_schedule_epoch(root.slot);
        for target in epoch..=last {
            if !self.schedules.contains_key(&target) {
                let schedule = leader_schedule_utils::leader_schedule(target, &bank)
                    .ok_or_else(|| format!("missing native leader epoch {target}"))?;
                let first = bank.epoch_schedule().get_first_slot_in_epoch(target);
                let slots = bank.epoch_schedule().get_slots_in_epoch(target);
                let pubkeys = (0..slots)
                    .map(|index| (first + index, schedule[index].id))
                    .collect();
                self.pubkeys
                    .install(pubkeys, Some(root.slot))
                    .map_err(|e| e.to_string())?;
                self.schedules.insert(target, schedule);
            }
        }
        for &target in bank.epoch_stakes_map().keys().filter(|&&e| e >= epoch) {
            self.catalog
                .publish(
                    driver
                        .epoch_stakes(root, target)
                        .map_err(|e| e.to_string())?,
                )
                .map_err(|e| e.to_string())?;
        }
        self.catalog.prune_below(epoch);
        self.schedules
            .retain(|&target, _| target >= epoch && target <= last);
        // Transition slots come from the production archive; actual historical
        // limits come directly from the native root Bank, just as fetch does.
        let archive =
            SlotParamsArchive::new(&bank.feature_set, bank.epoch_schedule(), LEGACY_SLOT_PARAMS);
        let complete_at = bank
            .feature_set
            .activated_slot(&agave_feature_set::discard_unexpected_data_complete_shreds::id())
            .map(|slot| SlotParamsArchive::feature_effective_slot(bank.epoch_schedule(), slot));
        let mut transitions: std::collections::BTreeSet<_> =
            archive.param_transitions().map(|(slot, _)| slot).collect();
        transitions.insert(0);
        transitions.extend(complete_at);
        for slot in transitions {
            self.filter.set_admission_rules(
                slot,
                bm_shred::prefilter::ShredAdmissionRules {
                    max_data_shreds: bank.max_data_shreds_per_slot_for_slot(slot),
                    max_code_shreds: bank.max_code_shreds_per_slot_for_slot(slot),
                    discard_unexpected_data_complete: complete_at.is_some_and(|at| slot >= at),
                },
            );
        }
        self.applied_root.store(root.slot, Ordering::Release);
        Ok(())
    }

    fn leader(&self, slot: u64) -> Result<Option<SlotLeader>, String> {
        let (epoch, index) = self.catalog.epoch_schedule().get_epoch_and_slot_index(slot);
        Ok(self.schedules.get(&epoch).map(|schedule| schedule[index]))
    }
}

pub struct LiveLimits {
    pub pending_versions: NonZeroUsize,
    pub events_per_tick: NonZeroUsize,
    pub export_bytes: NonZeroUsize,
    /// Candidates admitted per tick; feeds the driver's pipeline bound.
    pub pipeline: NonZeroUsize,
    /// Pending hints examined per tick while searching for parent-ready
    /// candidates (bounded work; the scan resumes where it stopped).
    pub scan_hints_per_tick: NonZeroUsize,
    pub idle: Duration,
    pub drain_timeout: Duration,
}

/// Caller keeps all producers alive through the returned handoff, then joins
/// them before persisting its native Bank/status state.
/// `fatal` is also checked during the confirmed-root drain.
pub struct LiveInputs {
    pub completed: Receiver<SlotComplete>,
    pub gossip: Receiver<GossipVoteBatch>,
    /// Optional explicit requests. Native duplicate repair also drives automatic
    /// replacement from completed originals; use `never()` if no external sender.
    pub replacements: Receiver<ReplacementRequest>,
    pub stop: Arc<AtomicBool>,
    pub fatal: Arc<AtomicBool>,
    pub tip: Arc<AtomicU64>,
    pub filter: ShredFilterState,
    pub shred_version: u16,
}

/// An explicit replacement request is re-authorized against the live feed's
/// exact retained lifetimes and duplicate-confirmation evidence at consumption.
pub struct ReplacementRequest {
    pub stale: FrozenBankIdentity,
    pub replacement_hash: Hash,
    pub originals: bm_shred::window::CompletedSlotVersion,
}

/// A native root handoff whose required input workers joined cleanly.
/// Construction is private so the convenience persistence path cannot bypass
/// the runner's worker joins. Restore/bootstrap remains the caller's boundary.
pub struct JoinedCheckpoint {
    checkpoint: FeedCheckpoint,
}

impl JoinedCheckpoint {
    pub fn root(&self) -> FrozenBankIdentity {
        FrozenBankIdentity::of(&self.checkpoint.bank).expect("joined native checkpoint is frozen")
    }

    /// Serialize native Bank/status state and its explicit application marker in
    /// the backend's single clean-store commit. The budget covers captured bytes,
    /// not native packaging RSS.
    pub fn persist(
        self,
        backend: &bm_acc_seam::View,
        genesis: &solana_genesis_config::GenesisConfig,
        scratch_dir: &std::path::Path,
        byte_limit: usize,
    ) -> Result<(), String> {
        let result = (|| {
            let remaining = byte_limit
                .checked_sub(1)
                .ok_or("native combined checkpoint budget exhausted")?;
            backend
                .checkpoint_root(
                    &self.checkpoint.bank,
                    genesis,
                    scratch_dir,
                    remaining,
                    vec![(CHECKS_CHECKPOINT_SECTION.into(), b"1".to_vec())],
                )
                .map_err(|e| e.to_string())
        })();
        metrics::gauge!(crate::metrics::CHECKPOINT_SUCCESS).set(if result.is_ok() {
            1.0
        } else {
            0.0
        });
        result
    }
}

pub struct Live<I> {
    feed: Feed,
    ingress: I,
    inputs: LiveInputs,
    limits: LiveLimits,
    pending: BTreeMap<(u64, Hash), SlotComplete>,
    cursor: Option<(u64, Hash)>,
    draining: Option<Instant>,
    busy: bool,
}

/// Supervision and joins for the producer group, including shred-stage workers.
/// The application's implementation must stop every member and attempt every
/// join even if an earlier member failed. It must not stop inputs on the process
/// signal: the native confirmed-root drain still needs them.
pub trait LiveWorkers {
    fn check(&self) -> Result<(), String>;
    fn stop_and_join(&mut self) -> Result<(), String>;
}

/// Production input group: TVU/decode, tip, verified gossip and optional repair.
/// Gossip's CRDS service owner outlives this group. The vote-listener lifetime
/// and ingress exit are independent of the process stop flag used by the feed.
pub struct WorkerGroup {
    stage: Option<bm_shred::ShredStage>,
    threads: Vec<(&'static str, std::thread::JoinHandle<()>)>,
    ingress_exit: Arc<AtomicBool>,
    vote_lifetime: Option<crossbeam_channel::Sender<()>>,
}

impl WorkerGroup {
    pub fn new(
        stage: bm_shred::ShredStage,
        threads: Vec<(&'static str, std::thread::JoinHandle<()>)>,
        ingress_exit: Arc<AtomicBool>,
        vote_lifetime: crossbeam_channel::Sender<()>,
    ) -> Self {
        Self {
            stage: Some(stage),
            threads,
            ingress_exit,
            vote_lifetime: Some(vote_lifetime),
        }
    }
}

impl LiveWorkers for WorkerGroup {
    fn check(&self) -> Result<(), String> {
        if self.stage.as_ref().is_none_or(|stage| stage.is_finished()) {
            return Err("required native shred worker stopped".into());
        }
        if let Some((name, _)) = self.threads.iter().find(|(_, thread)| thread.is_finished()) {
            return Err(format!("required native {name} worker stopped"));
        }
        Ok(())
    }

    fn stop_and_join(&mut self) -> Result<(), String> {
        // Detect an early exit at the last pre-stop boundary as well.
        let mut result = self.check();
        self.ingress_exit.store(true, Ordering::Release);
        self.vote_lifetime.take();
        for (name, thread) in self.threads.drain(..) {
            if thread.join().is_err() {
                result = Err(format!("native {name} worker panicked"));
            }
        }
        if let Some(stage) = self.stage.take()
            && let Err(error) = stage.join()
        {
            result = Err(error);
        }
        result
    }
}

impl Drop for WorkerGroup {
    fn drop(&mut self) {
        if self.stage.is_some()
            && let Err(error) = self.stop_and_join()
        {
            tracing::error!(%error, "native input cleanup failed");
        }
    }
}

impl<I: LiveIngress> Live<I> {
    pub fn new(
        feed: Feed,
        ingress: I,
        inputs: LiveInputs,
        limits: LiveLimits,
        seed: impl IntoIterator<Item = SlotComplete>,
    ) -> Result<Self, FeedError> {
        if limits.idle.is_zero() || limits.drain_timeout.is_zero() {
            return Err(FeedError::Handoff(
                "native live durations must be positive".into(),
            ));
        }
        let mut live = Self {
            feed,
            ingress,
            inputs,
            limits,
            pending: BTreeMap::new(),
            cursor: None,
            draining: None,
            busy: false,
        };
        live.refresh()?;
        for hint in seed {
            live.enqueue(hint)?;
        }
        Ok(live)
    }

    fn refresh(&mut self) -> Result<(), FeedError> {
        let root = self.feed.root()?;
        let ingress = &mut self.ingress;
        let filter = &self.inputs.filter;
        self.feed.refresh_root(root, |driver, _, root| {
            ingress.refresh(driver, root)?;
            filter.set_root(root.slot);
            Ok(())
        })?;
        self.pending.retain(|(slot, _), _| *slot > root.slot);
        Ok(())
    }

    fn enqueue(&mut self, hint: SlotComplete) -> Result<(), FeedError> {
        if hint.slot <= self.feed.root()?.slot {
            return Ok(());
        }
        let key = (hint.slot, hint.merkle_root);
        if let Some(old) = self.pending.get(&key) {
            if old != &hint {
                return Err(FeedError::Identity);
            }
        } else {
            if self.pending.len() >= self.limits.pending_versions.get() {
                return Err(FeedError::Handoff(
                    "native completion hint budget exhausted".into(),
                ));
            }
            self.pending.insert(key, hint);
        }
        Ok(())
    }

    /// One bounded input/scheduling iteration. Missing-parent and capacity hints
    /// remain queued. Round-robin traversal prevents an orphan from starving
    /// executable siblings. Native duplicate evidence authorizes replacement;
    /// conflicting arrivals alone remain queued without retirement authority.
    /// Ascending bounded scan for parent-ready candidates. Repair fills the
    /// backlog scattered, so the executable hints cluster at the lowest
    /// pending slots while future tip hints pile above them. Scan in slot
    /// order from the resume cursor, and verify a bounded number of
    /// still-waiting hints per tick so every queued hint is export-checked
    /// within bounded time (forged parents fail closed, stale exports
    /// retire). Returns (candidates, scanned, ready).
    #[allow(clippy::too_many_arguments)]
    fn gather_candidates(
        &mut self,
        pool: &Arc<rayon::ThreadPool>,
    ) -> Result<(Vec<FeedCandidate>, usize, usize), FeedError> {
        let mut candidates: Vec<FeedCandidate> = Vec::new();
        let mut scanned = 0usize;
        let mut ready = 0usize;
        let mut verified_waits = 0usize;
        // Prepare at most one waiting hint per tick, and only while the
        // prepared runway is short: preparation (export, verification,
        // ledger insertion) is parent-independent and overlaps execution.
        let mut prepare_budget = usize::from(self.feed.prepared_len() < 6);
        // Resume position and full-circle detection: stop after one pass
        // over the pending set (the per-tick budget bounds the rare case
        // where the start key was removed mid-scan).
        let mut pos = self.cursor;
        let mut started_at: Option<(u64, Hash)> = None;
        while candidates.len() < self.limits.pipeline.get() {
            let key = pos
                .and_then(|cursor| {
                    self.pending
                        .range((
                            std::ops::Bound::Excluded(cursor),
                            std::ops::Bound::Unbounded,
                        ))
                        .next()
                        .map(|(&key, _)| key)
                })
                .or_else(|| self.pending.first_key_value().map(|(&key, _)| key));
            let Some(key) = key else {
                break;
            };
            if Some(key) == started_at {
                break;
            }
            if started_at.is_none() {
                started_at = Some(key);
            }
            pos = Some(key);
            let hint = self.pending[&key];
            scanned += 1;
            if scanned > self.limits.scan_hints_per_tick.get() {
                break;
            }
            // Cheap gate first: only pay for a window export when the
            // declared parent Bank already exists, when this waiting hint
            // falls inside the per-tick integrity-verification budget, or
            // when it is this tick's preparation.
            let parent_ready = self.feed.parent_executed(hint.parent_slot);
            if parent_ready {
                ready += 1;
                if let Some(originals) = self.feed.prepared_originals(hint.slot) {
                    match self.ingress.leader(hint.slot).map_err(FeedError::Handoff)? {
                        Some(leader) => {
                            candidates.push(FeedCandidate {
                                originals,
                                leader,
                                shred_version: self.inputs.shred_version,
                            });
                            continue;
                        }
                        None => break,
                    }
                }
            } else if prepare_budget > 0 && verified_waits < VERIFY_WAITS_PER_TICK {
                // Parent-independent preparation overlaps the parent's
                // execution; its export doubles as the integrity check.
                match self.ingress.leader(hint.slot).map_err(FeedError::Handoff)? {
                    Some(leader) => {
                        if let Some(_prepared) = self.feed.prepare_candidate(
                            hint,
                            leader,
                            self.inputs.shred_version,
                            self.limits.export_bytes.get(),
                            pool,
                        )? {
                            prepare_budget -= 1;
                        }
                        verified_waits += 1;
                        continue;
                    }
                    None => break,
                }
            } else if verified_waits >= VERIFY_WAITS_PER_TICK {
                continue;
            }
            let Some(originals) = self
                .feed
                .completed_hint(hint, self.limits.export_bytes.get())?
            else {
                self.pending.remove(&key);
                continue;
            };
            if !parent_ready {
                if originals.parent_slot != hint.parent_slot {
                    return Err(FeedError::Identity);
                }
                verified_waits += 1;
                continue;
            }
            ready += 1;
            match self.ingress.leader(hint.slot).map_err(FeedError::Handoff)? {
                Some(leader) => candidates.push(FeedCandidate {
                    originals,
                    leader,
                    shred_version: self.inputs.shred_version,
                }),
                None => break,
            }
        }
        self.cursor = pos;
        Ok((candidates, scanned, ready))
    }

    fn tick(&mut self, pool: &Arc<rayon::ThreadPool>) -> Result<bool, FeedError> {
        self.busy = false;
        if self.inputs.fatal.load(Ordering::Acquire) {
            return Err(FeedError::Handoff(
                "required native input worker failed".into(),
            ));
        }
        if self.inputs.stop.load(Ordering::Acquire) && self.draining.is_none() {
            self.feed.begin_shutdown()?;
            self.draining = Some(Instant::now());
        }
        // Disconnection is a required-input failure, including during drain.
        for _ in 0..self.limits.events_per_tick.get() {
            match self.inputs.completed.try_recv() {
                Ok(hint) => self.enqueue(hint)?,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(FeedError::Handoff(
                        "native completion input disconnected".into(),
                    ));
                }
            }
        }
        for _ in 0..self.limits.events_per_tick.get() {
            match self.inputs.gossip.try_recv() {
                Ok(batch) => {
                    if batch.len() > self.limits.events_per_tick.get() {
                        return Err(FeedError::Handoff(
                            "native gossip batch exceeds event budget".into(),
                        ));
                    }
                    match self.feed.observe_gossip_transactions(&batch) {
                        Ok(_) => {}
                        Err(FeedError::Driver(crate::driver::DriverError::Capacity)) => {
                            // Optional gossip pressure cannot halt executed evidence.
                            metrics::counter!("bm_votelistener_native_send_dropped_total")
                                .increment(batch.len() as u64);
                            warn_gossip_pressure(batch.len());
                        }
                        Err(error) => return Err(error),
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(FeedError::Handoff(
                        "native gossip input disconnected".into(),
                    ));
                }
            }
        }
        for _ in 0..self.limits.events_per_tick.get() {
            // Retirement mutates fork ancestry and ledger slots; process
            // explicit requests only while the replay pipeline is quiescent.
            if !self.feed.pipeline_quiescent() {
                break;
            }
            match self.inputs.replacements.try_recv() {
                Ok(request) => {
                    let proposal = self.feed.propose_replacement(
                        request.stale,
                        request.replacement_hash,
                        request.originals,
                    )?;
                    self.feed.retire_replacement(&proposal)?;
                    self.refresh()?;
                    self.enqueue(SlotComplete {
                        slot: proposal.originals.slot,
                        parent_slot: proposal.originals.parent_slot,
                        merkle_root: proposal.originals.version_tag,
                    })?;
                    self.busy = true;
                }
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        if self.draining.is_some() && self.feed.checkpoint_ready()? {
            return Ok(true);
        }
        if self
            .draining
            .is_some_and(|start| start.elapsed() >= self.limits.drain_timeout)
        {
            return Err(FeedError::Handoff(
                "native confirmed-root drain timed out".into(),
            ));
        }
        let root = self.feed.root()?;
        self.inputs
            .filter
            .set_max_slot(crate::forward_prefilter_max(
                self.inputs.tip.load(Ordering::Relaxed),
                root.slot,
            ));
        // Bounded gather/step rounds per tick. The scan re-runs after every
        // progressing step: a step that receives a worker completion
        // pre-publishes its frozen Bank, and the immediate re-gather admits
        // the next linear child in the same tick instead of paying a full
        // coordinator settle plus tick between consecutive slots.
        let mut total_scanned = 0usize;
        let mut total_ready = 0usize;
        let mut last_candidate_slot = 0u64;
        for round in 0..4 {
            let (candidates, scanned, ready) = self.gather_candidates(pool)?;
            total_scanned += scanned;
            total_ready += ready;
            last_candidate_slot = candidates.first().map(|c| c.originals.slot).unwrap_or(0);
            if candidates.is_empty() && !self.feed.needs_step() {
                // Nothing admitted, settled or rooted this round: a full
                // step would only re-run the policy/repair pass and burn
                // the coordinator thread while workers execute.
                break;
            }
            let step_started = Instant::now();
            let step = self.feed.step(candidates, pool)?;
            // Admitted slots consumed their exact window exports; executed
            // slots (inline or drained workers) are publishable Banks now.
            // Both leave the pending queue; failures and replacement
            // requests stay queued.
            if !step.executed.is_empty() || !step.admitted.is_empty() {
                let executed = step
                    .executed
                    .iter()
                    .copied()
                    .collect::<std::collections::HashSet<_>>();
                let admitted = step
                    .admitted
                    .iter()
                    .copied()
                    .collect::<std::collections::HashSet<_>>();
                self.pending
                    .retain(|(slot, _), _| !executed.contains(slot) && !admitted.contains(slot));
                self.busy = true;
                if step_started.elapsed() > Duration::from_millis(500) {
                    tracing::info!(
                        slot = last_candidate_slot,
                        elapsed_ms = step_started.elapsed().as_millis() as u64,
                        round,
                        "slow native slot execution"
                    );
                }
            }
            let progressed = self.busy || matches!(step.progress, FeedProgress::AlreadyExecuted(_));
            if let FeedProgress::AlreadyExecuted(id) = &step.progress {
                self.pending.retain(|(slot, _), _| *slot != id.slot);
                self.busy = true;
            }
            let refresh_started = Instant::now();
            let mut refreshed = false;
            if step.applied_root.is_some()
                || matches!(step.progress, FeedProgress::AwaitingRootRefresh(_))
            {
                self.refresh()?;
                refreshed = true;
                let refresh_ms = refresh_started.elapsed().as_millis() as u64;
                if refresh_ms > 500 {
                    tracing::info!(refresh_ms, "slow native root refresh");
                }
            }
            if let FeedProgress::ReplacementRequired {
                retained,
                requested,
            } = step.progress
                && let Some(proposal) = self
                    .feed
                    .propose_duplicate_replacement(retained, requested)?
            {
                self.feed.retire_replacement(&proposal)?;
                self.refresh()?;
                // Keep the exact completion queued for the next bounded
                // execution iteration. A frozen replacement must match the
                // native target hash.
                self.busy = true;
                break;
            }
            // A root application or refresh re-arms admission on the next
            // tick; stop rounding when nothing progressed this round.
            if refreshed || !progressed {
                break;
            }
        }
        if !self.busy {
            trace_replay_wait(&[
                ("pending", self.pending.len() as u64),
                ("cursor", self.cursor.map(|cursor| cursor.0).unwrap_or(0)),
                ("root", root.slot),
                ("tip", self.inputs.tip.load(Ordering::Relaxed)),
                ("candidate", last_candidate_slot),
                ("scanned", total_scanned as u64),
                ("ready", total_ready as u64),
                ("step_ms", 0),
            ]);
        }
        metrics::gauge!(crate::metrics::PENDING_HINTS).set(self.pending.len() as f64);
        metrics::gauge!(crate::metrics::SCAN_HINTS).set(total_scanned as f64);
        metrics::gauge!(crate::metrics::READY_HINTS).set(total_ready as f64);
        Ok(false)
    }

    /// Runs on the caller's supervised feed thread. `check_workers` must detect
    /// unexpected completion of every mandatory producer, including shred-stage
    /// workers. It runs before each tick and again before handing out a root.
    pub fn run(
        mut self,
        pool: &Arc<rayon::ThreadPool>,
        mut check_workers: impl FnMut() -> Result<(), String>,
    ) -> Result<FeedCheckpoint, FeedError> {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            loop {
                check_workers().map_err(FeedError::Handoff)?;
                if self.tick(pool)? {
                    check_workers().map_err(FeedError::Handoff)?;
                    if self.inputs.fatal.load(Ordering::Acquire) {
                        return Err(FeedError::Handoff("native worker failed at handoff".into()));
                    }
                    return Ok(());
                }
                // No spin while waiting for parents, leader authority or roots.
                if !self.busy {
                    std::thread::sleep(self.limits.idle);
                }
            }
        }));
        match result {
            Ok(Ok(())) => {
                let root = self.feed.root()?;
                let result = self.feed.into_checkpoint_root(root);
                if result.is_err() {
                    self.inputs.fatal.store(true, Ordering::Release);
                    self.inputs.stop.store(true, Ordering::Release);
                }
                result
            }
            result => {
                self.feed.abort();
                self.inputs.fatal.store(true, Ordering::Release);
                self.inputs.stop.store(true, Ordering::Release);
                match result {
                    Ok(Err(error)) => Err(error),
                    Err(payload) => std::panic::resume_unwind(payload),
                    Ok(Ok(())) => unreachable!(),
                }
            }
        }
    }

    /// The persistence-capable entry point: no native root handoff escapes until
    /// every required producer has stopped and joined successfully. Errors and
    /// panics still stop/join the producer group, and never authorize checkpoint.
    pub fn run_joined(
        self,
        pool: &Arc<rayon::ThreadPool>,
        workers: &mut impl LiveWorkers,
    ) -> Result<JoinedCheckpoint, FeedError> {
        let fatal = self.inputs.fatal.clone();
        let stop = self.inputs.stop.clone();
        // run consumes the feed and its receivers before producer shutdown.
        // Retain non-consuming clones through the joins so decode cannot exit
        // merely because its downstream disappeared before the authorized stop.
        let completed_lifetime = self.inputs.completed.clone();
        let gossip_lifetime = self.inputs.gossip.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.run(pool, || workers.check())
        }));
        let joined = workers.stop_and_join();
        drop(completed_lifetime);
        drop(gossip_lifetime);
        match (result, joined) {
            (Ok(Ok(checkpoint)), Ok(())) if !fatal.load(Ordering::Acquire) => {
                Ok(JoinedCheckpoint { checkpoint })
            }
            (result, joined) => {
                fatal.store(true, Ordering::Release);
                stop.store(true, Ordering::Release);
                match result {
                    Err(payload) => std::panic::resume_unwind(payload),
                    Ok(Err(error)) => Err(error),
                    Ok(Ok(_)) => {
                        Err(FeedError::Handoff(joined.err().unwrap_or_else(|| {
                            "native worker failed during join".into()
                        })))
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "live_tests.rs"]
mod tests;
