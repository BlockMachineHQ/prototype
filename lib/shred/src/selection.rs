//! Identity-qualified committed-lane selection.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use ::metrics::{counter, gauge};
use bm_epoch::{EpochStakeCatalog, threshold_stake};
use bm_replay::ports::{BlockRef, ReplayApplied, ReplayBlock, ReplayByteBudget};
use crossbeam_channel::{Receiver, RecvTimeoutError, SendTimeoutError, Sender, TryRecvError};
use solana_clock::Slot;
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_transaction::{Transaction, versioned::VersionedTransaction};
use solana_vote::vote_parser;
use thiserror::Error;

use crate::{
    ShredFilterState, ShredWindow,
    identity::IdentityError,
    metrics::{
        FORKCHOICE_CONFIRMED_TIP, FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE, FORKCHOICE_HEAVIEST_TIP,
        FORKCHOICE_THRESHOLD_STAKE, FORKCHOICE_TRACKED_SLOTS, FORKCHOICE_UNKNOWN_EPOCH_VOTES,
        IDENTITY_RESIDENT_BYTES, IDENTITY_SPILLED_BYTES, REPLAY_BUFFERED_SLOTS,
        REPLAY_FIRST_GAP_ABOVE_FRONTIER, REPLAY_FRONTIER_STALL_SECONDS, REPLAY_GATE_WAITING,
        REPLAY_HARVEST_VOTES_NS, REPLAY_HARVEST_WINDOW_BUFFERED, REPLAY_HOUSEKEEPING_NS,
        REPLAY_PARENT_STALL, REPLAY_TAKE_SLOT_NS, SELECTION_ACK_DEPTH_ITEMS,
        SELECTION_ACK_DISCONNECTED, SELECTION_GOSSIP_DEFERRED, SELECTION_GOSSIP_EVICTED,
        SELECTION_GOSSIP_EXPIRED, SELECTION_GOSSIP_PENDING, SELECTION_PERMIT_LIMIT_BYTES,
        SELECTION_PERMIT_PRESSURE, SELECTION_PERMIT_USED_BYTES, SELECTION_SELECTED_BLOCKED_SEND_NS,
        SELECTION_SELECTED_DEPTH_ITEMS, SELECTION_SELECTED_DISCONNECTED,
        SELECTION_SELECTED_HIGH_WATER_ITEMS, SELECTION_SELECTED_OLDEST_AGE_SECONDS,
        SELECTION_SELECTED_RETAINED_BYTES,
    },
};

pub const HARVEST_WINDOW: Slot = 128;
pub const MAX_DEFERRED_GOSSIP_VOTES: usize = 16_384;
const RESCAN_INTERVAL: Duration = Duration::from_millis(100);
const PARENT_STALL_INTERVAL: Duration = Duration::from_secs(10);
const FORWARD_TIP_MARGIN: Slot = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NormalizedVote {
    pub voter: Pubkey,
    pub slot: Slot,
}

#[derive(Debug)]
pub struct VerifiedVoteBatch {
    votes: Vec<NormalizedVote>,
}

impl VerifiedVoteBatch {
    pub const MAX_VOTES: usize = 4096;

    pub fn new(votes: Vec<NormalizedVote>) -> Result<Self, SelectionError> {
        if votes.len() > Self::MAX_VOTES {
            return Err(SelectionError::VoteBatchTooLarge(votes.len()));
        }
        Ok(Self { votes })
    }

    pub fn votes(&self) -> &[NormalizedVote] {
        &self.votes
    }
}

#[derive(Clone, Debug, Default)]
pub struct RepairSnapshot {
    pub root: Option<BlockRef>,
    pub duplicate_confirmed_chain: Arc<[BlockRef]>,
}

#[derive(Clone, Default)]
pub struct RepairView(Arc<RwLock<Arc<RepairSnapshot>>>);

impl RepairView {
    pub fn with_root(root: BlockRef) -> Self {
        let view = Self::default();
        view.publish(RepairSnapshot {
            root: Some(root),
            duplicate_confirmed_chain: Arc::from([root]),
        });
        view
    }

    pub fn snapshot(&self) -> Arc<RepairSnapshot> {
        self.0.read().unwrap().clone()
    }

    fn publish(&self, snapshot: RepairSnapshot) {
        *self.0.write().unwrap() = Arc::new(snapshot);
    }
}

pub struct SelectionPorts {
    /// Coalescing wakeup only. `ShredWindow::complete_versions` is authoritative.
    pub readiness: Receiver<()>,
    /// Reliable/backpressured normalized batches.
    pub verified_votes: Receiver<VerifiedVoteBatch>,
    /// Capacity one, reliable/backpressured.
    pub selected: Sender<ReplayBlock>,
    /// Capacity one, reliable/backpressured.
    pub applied: Receiver<ReplayApplied>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SelectionExit {
    Shutdown,
}

/// Typed required-service handle for the composition root. Keep this separate
/// from `ShredStage` so selection errors and panics remain supervisable.
pub type SelectionJoinHandle = JoinHandle<Result<SelectionExit, SelectionError>>;

#[derive(Debug, Error)]
pub enum SelectionError {
    #[error("verified vote batch has {0} votes, maximum is 4096")]
    VoteBatchTooLarge(usize),
    #[error("selection retained block requires {requested} bytes, budget is {budget}")]
    RetainedBudget { requested: usize, budget: usize },
    #[error("invalid selected-block retained-byte budget {0}")]
    InvalidRetainedBudget(usize),
    #[error("selected-block receiver disconnected while live")]
    SelectedDisconnected,
    #[error("acknowledgement sender disconnected while live")]
    AckDisconnected,
    #[error("verified-vote producer disconnected while live")]
    VoteDisconnected,
    #[error("readiness producer disconnected while live")]
    ReadinessDisconnected,
    #[error("received acknowledgement {received:?} with no outstanding block")]
    UnexpectedAck { received: BlockRef },
    #[error("wrong acknowledgement: outstanding {expected:?}, received {received:?}")]
    WrongAck {
        expected: BlockRef,
        received: BlockRef,
    },
    #[error("window identity failure: {0}")]
    Window(String),
    #[error("fork edge for {block:?} conflicts: {first:?} versus {second:?}")]
    ConflictingEdge {
        block: BlockRef,
        first: BlockRef,
        second: BlockRef,
    },
    #[error(
        "deferred gossip vote capacity {} exhausted",
        MAX_DEFERRED_GOSSIP_VOTES
    )]
    DeferredVoteCapacity,
}

pub struct SelectionService {
    root: BlockRef,
    window: ShredWindow,
    filter: ShredFilterState,
    fork_choice: BlockForkChoice,
    repair_view: RepairView,
    tip: Arc<AtomicU64>,
    retained_budget: ReplayByteBudget,
    known_complete: HashSet<BlockRef>,
    harvested: HashSet<BlockRef>,
    deferred: BTreeMap<Slot, VecDeque<NormalizedVote>>,
    deferred_count: usize,
    root_advanced_at: Instant,
}

struct Outstanding {
    block: BlockRef,
    retained_bytes: usize,
    since: Instant,
}

struct LinkMetrics {
    selected_depth: ::metrics::Gauge,
    selected_retained_bytes: ::metrics::Gauge,
    selected_high_water: ::metrics::Gauge,
    selected_blocked_send_ns: ::metrics::Counter,
    selected_oldest_age: ::metrics::Gauge,
    selected_disconnected_live: ::metrics::Counter,
    selected_disconnected_shutdown: ::metrics::Counter,
    ack_depth: ::metrics::Gauge,
    ack_disconnected_live: ::metrics::Counter,
    ack_disconnected_shutdown: ::metrics::Counter,
}

struct ForkChoiceMetrics {
    confirmed_tip: ::metrics::Gauge,
    tracked_slots: ::metrics::Gauge,
    heaviest_tip: ::metrics::Gauge,
    threshold_stake: ::metrics::Gauge,
    heaviest_child_stake: ::metrics::Gauge,
    unknown_epoch_votes: ::metrics::Counter,
    harvest_votes_ns: ::metrics::Counter,
    buffered_slots: ::metrics::Gauge,
    parent_stall: ::metrics::Gauge,
    gate_waiting: ::metrics::Gauge,
    harvest_window_buffered: ::metrics::Gauge,
    first_gap: ::metrics::Gauge,
    frontier_stall_seconds: ::metrics::Gauge,
    take_slot_ns: ::metrics::Counter,
    housekeeping_ns: ::metrics::Counter,
}

impl ForkChoiceMetrics {
    fn resolve() -> Self {
        Self {
            confirmed_tip: gauge!(FORKCHOICE_CONFIRMED_TIP),
            tracked_slots: gauge!(FORKCHOICE_TRACKED_SLOTS),
            heaviest_tip: gauge!(FORKCHOICE_HEAVIEST_TIP),
            threshold_stake: gauge!(FORKCHOICE_THRESHOLD_STAKE),
            heaviest_child_stake: gauge!(FORKCHOICE_HEAVIEST_CHILD_SUBTREE_STAKE),
            unknown_epoch_votes: counter!(FORKCHOICE_UNKNOWN_EPOCH_VOTES),
            harvest_votes_ns: counter!(REPLAY_HARVEST_VOTES_NS),
            buffered_slots: gauge!(REPLAY_BUFFERED_SLOTS),
            parent_stall: gauge!(REPLAY_PARENT_STALL),
            gate_waiting: gauge!(REPLAY_GATE_WAITING),
            harvest_window_buffered: gauge!(REPLAY_HARVEST_WINDOW_BUFFERED),
            first_gap: gauge!(REPLAY_FIRST_GAP_ABOVE_FRONTIER),
            frontier_stall_seconds: gauge!(REPLAY_FRONTIER_STALL_SECONDS),
            take_slot_ns: counter!(REPLAY_TAKE_SLOT_NS),
            housekeeping_ns: counter!(REPLAY_HOUSEKEEPING_NS),
        }
    }

    fn publish(&self, service: &SelectionService) {
        let choice = &service.fork_choice;
        self.confirmed_tip.set(choice.confirmed_tip() as f64);
        self.tracked_slots.set(choice.tracked_slots() as f64);
        self.heaviest_tip.set(choice.heaviest_tip() as f64);
        self.threshold_stake.set(choice.threshold() as f64);
        self.heaviest_child_stake
            .set(choice.heaviest_child_stake() as f64);
        self.unknown_epoch_votes
            .absolute(choice.unknown_epoch_votes);
        let complete_slots = service
            .known_complete
            .iter()
            .filter(|block| block.slot > service.root.slot)
            .map(|block| block.slot)
            .collect::<BTreeSet<_>>();
        let has_connected = service
            .known_complete
            .iter()
            .any(|block| choice.is_connected_to_root(*block));
        let harvest_hi = service.root.slot.saturating_add(HARVEST_WINDOW);
        let harvest_buffered = complete_slots
            .range(service.root.slot.saturating_add(1)..=harvest_hi)
            .count();
        let first_gap = (service.root.slot.saturating_add(1)..=harvest_hi)
            .find(|slot| !complete_slots.contains(slot))
            .unwrap_or(0);
        self.buffered_slots.set(complete_slots.len() as f64);
        self.parent_stall.set(
            (!complete_slots.is_empty()
                && !has_connected
                && service.root_advanced_at.elapsed() >= PARENT_STALL_INTERVAL) as u8
                as f64,
        );
        self.gate_waiting.set(
            (choice.duplicate_confirmed_child(service.root).is_none() && !complete_slots.is_empty())
                as u8 as f64,
        );
        self.harvest_window_buffered.set(harvest_buffered as f64);
        self.first_gap.set(first_gap as f64);
        self.frontier_stall_seconds
            .set(service.root_advanced_at.elapsed().as_secs_f64());
    }
}

impl LinkMetrics {
    fn resolve() -> Self {
        Self {
            selected_depth: gauge!(SELECTION_SELECTED_DEPTH_ITEMS),
            selected_retained_bytes: gauge!(SELECTION_SELECTED_RETAINED_BYTES),
            selected_high_water: gauge!(SELECTION_SELECTED_HIGH_WATER_ITEMS),
            selected_blocked_send_ns: counter!(SELECTION_SELECTED_BLOCKED_SEND_NS),
            selected_oldest_age: gauge!(SELECTION_SELECTED_OLDEST_AGE_SECONDS),
            selected_disconnected_live: counter!(
                SELECTION_SELECTED_DISCONNECTED,
                "side" => "producer",
                "outcome" => "live"
            ),
            selected_disconnected_shutdown: counter!(
                SELECTION_SELECTED_DISCONNECTED,
                "side" => "producer",
                "outcome" => "shutdown"
            ),
            ack_depth: gauge!(SELECTION_ACK_DEPTH_ITEMS),
            ack_disconnected_live: counter!(
                SELECTION_ACK_DISCONNECTED,
                "side" => "consumer",
                "outcome" => "live"
            ),
            ack_disconnected_shutdown: counter!(
                SELECTION_ACK_DISCONNECTED,
                "side" => "consumer",
                "outcome" => "shutdown"
            ),
        }
    }

    fn sample(&self, ports: &SelectionPorts, outstanding: Option<&Outstanding>) {
        let selected_depth = ports.selected.len();
        self.selected_depth.set(selected_depth as f64);
        if selected_depth != 0 {
            self.selected_high_water.set(1.0);
        }
        self.ack_depth.set(ports.applied.len() as f64);
        self.selected_retained_bytes.set(
            outstanding
                .map(|outstanding| outstanding.retained_bytes)
                .unwrap_or(0) as f64,
        );
        self.selected_oldest_age.set(
            outstanding
                .map(|outstanding| outstanding.since.elapsed().as_secs_f64())
                .unwrap_or(0.0),
        );
    }
}

impl SelectionService {
    pub fn new(
        root: BlockRef,
        window: ShredWindow,
        filter: ShredFilterState,
        stakes: EpochStakeCatalog,
        repair_view: RepairView,
        tip: Arc<AtomicU64>,
        retained_budget: usize,
    ) -> Result<Self, SelectionError> {
        let retained_budget = ReplayByteBudget::new(retained_budget)
            .map_err(|_| SelectionError::InvalidRetainedBudget(retained_budget))?;
        Ok(Self {
            root,
            window,
            filter,
            fork_choice: BlockForkChoice::new(root, stakes),
            repair_view,
            tip,
            retained_budget,
            known_complete: HashSet::new(),
            harvested: HashSet::new(),
            deferred: BTreeMap::new(),
            deferred_count: 0,
            root_advanced_at: Instant::now(),
        })
    }

    pub fn run(
        mut self,
        ports: SelectionPorts,
        shutdown: Arc<AtomicBool>,
    ) -> Result<SelectionExit, SelectionError> {
        let link_metrics = LinkMetrics::resolve();
        let fork_choice_metrics = ForkChoiceMetrics::resolve();
        let mut outstanding: Option<Outstanding> = None;
        link_metrics.sample(&ports, outstanding.as_ref());
        self.rescan_with_metrics(Some(&fork_choice_metrics))?;
        while !shutdown.load(Ordering::Acquire) {
            loop {
                match ports.applied.try_recv() {
                    Ok(ack) => self.apply_ack(ack, &mut outstanding, Some(&fork_choice_metrics))?,
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        if shutdown.load(Ordering::Acquire) {
                            link_metrics.ack_disconnected_shutdown.increment(1);
                            return Ok(SelectionExit::Shutdown);
                        }
                        link_metrics.ack_disconnected_live.increment(1);
                        return Err(SelectionError::AckDisconnected);
                    }
                }
            }
            match ports.verified_votes.try_recv() {
                Ok(batch) => self.apply_verified(batch)?,
                Err(TryRecvError::Disconnected) => return Err(SelectionError::VoteDisconnected),
                Err(TryRecvError::Empty) => {}
            }
            self.rescan_with_metrics(Some(&fork_choice_metrics))?;
            if outstanding.is_none()
                && let Some(child) = self.fork_choice.duplicate_confirmed_child(self.root)
                && self.known_complete.contains(&child)
            {
                let leased = self.lease_selected(child, &fork_choice_metrics);
                let block = match leased {
                    Ok(block) => Some(block),
                    Err(IdentityError::LeasePressure { .. }) => {
                        counter!(SELECTION_PERMIT_PRESSURE).increment(1);
                        self.publish_pressure_metrics();
                        None
                    }
                    Err(IdentityError::LeaseOversized { requested, limit }) => {
                        return Err(SelectionError::RetainedBudget {
                            requested,
                            budget: limit,
                        });
                    }
                    Err(error) => return Err(SelectionError::Window(error.to_string())),
                };
                if let Some(block) = block {
                    let retained_bytes = block.retained_bytes();
                    let Some(since) =
                        send_selected(&ports.selected, block, &shutdown, &link_metrics)?
                    else {
                        return Ok(SelectionExit::Shutdown);
                    };
                    outstanding = Some(Outstanding {
                        block: child,
                        retained_bytes,
                        since,
                    });
                }
            }

            link_metrics.sample(&ports, outstanding.as_ref());

            match ports.readiness.recv_timeout(RESCAN_INTERVAL) {
                Ok(()) | Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    if !shutdown.load(Ordering::Acquire) {
                        return Err(SelectionError::ReadinessDisconnected);
                    }
                }
            }
        }
        link_metrics.sample(&ports, outstanding.as_ref());
        Ok(SelectionExit::Shutdown)
    }

    #[cfg(test)]
    fn rescan(&mut self) -> Result<(), SelectionError> {
        self.rescan_with_metrics(None)
    }

    fn rescan_with_metrics(
        &mut self,
        metrics: Option<&ForkChoiceMetrics>,
    ) -> Result<(), SelectionError> {
        self.filter.set_max_slot(
            self.tip
                .load(Ordering::Relaxed)
                .saturating_add(FORWARD_TIP_MARGIN)
                .max(self.root.slot.saturating_add(FORWARD_TIP_MARGIN)),
        );
        let complete = self.window.complete_versions();
        for version in complete {
            self.fork_choice.insert(version.block, version.parent)?;
            self.known_complete.insert(version.block);
        }
        let candidates = sorted_harvest_candidates(
            &self.known_complete,
            &self.harvested,
            &self.fork_choice,
            self.root.slot,
        );
        let harvest_started = (!candidates.is_empty()).then(Instant::now);
        for containing in candidates {
            let block = match self.window.lease_version(containing, &self.retained_budget) {
                Ok(block) => block,
                Err(IdentityError::LeasePressure { .. }) => {
                    counter!(SELECTION_PERMIT_PRESSURE).increment(1);
                    continue;
                }
                Err(IdentityError::LeaseOversized { requested, limit }) => {
                    return Err(SelectionError::RetainedBudget {
                        requested,
                        budget: limit,
                    });
                }
                Err(error) => return Err(SelectionError::Window(error.to_string())),
            };
            for tx in block.entries.iter().flat_map(|entry| &entry.transactions) {
                // The vote's bank hash is not Tower's last-data-shred Merkle
                // root. Version attribution comes only from the exact containing
                // block ancestry; the raw transaction remains execution-
                // unverified and therefore keeps P0-2 open.
                if let Some((voter, voted_slot)) = raw_vote(tx)
                    && let Some(ancestor) = self.fork_choice.ancestor_at(containing, voted_slot)
                {
                    self.fork_choice.add_vote(voter, ancestor);
                }
            }
            self.harvested.insert(containing);
        }
        if let (Some(started), Some(metrics)) = (harvest_started, metrics) {
            metrics
                .harvest_votes_ns
                .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
        }
        self.expire_deferred();
        self.publish_repair();
        self.publish_pressure_metrics();
        if let Some(metrics) = metrics {
            metrics.publish(self);
        }
        Ok(())
    }

    fn apply_verified(&mut self, batch: VerifiedVoteBatch) -> Result<(), SelectionError> {
        for vote in batch.votes {
            // A gossip vote does not carry Tower's last-data-shred Merkle root.
            // A currently unique completion can gain a duplicate later, so it
            // is never an irreversible version mapping.
            if self.deferred_count == MAX_DEFERRED_GOSSIP_VOTES
                && let Some((&slot, _)) = self.deferred.first_key_value()
                && let Some(votes) = self.deferred.get_mut(&slot)
            {
                votes.pop_front();
                self.deferred_count -= 1;
                counter!(SELECTION_GOSSIP_EVICTED).increment(1);
                if votes.is_empty() {
                    self.deferred.remove(&slot);
                }
            }
            self.deferred.entry(vote.slot).or_default().push_back(vote);
            self.deferred_count += 1;
            counter!(SELECTION_GOSSIP_DEFERRED).increment(1);
        }
        gauge!(SELECTION_GOSSIP_PENDING).set(self.deferred_count as f64);
        Ok(())
    }

    fn lease_selected(
        &self,
        child: BlockRef,
        metrics: &ForkChoiceMetrics,
    ) -> Result<ReplayBlock, IdentityError> {
        let started = Instant::now();
        let leased = self.window.lease_version(child, &self.retained_budget);
        metrics
            .take_slot_ns
            .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
        leased
    }

    fn expire_deferred(&mut self) {
        let root = self.root.slot;
        let expired: Vec<Slot> = self
            .deferred
            .keys()
            .copied()
            .filter(|slot| *slot <= root || *slot > root.saturating_add(HARVEST_WINDOW))
            .collect();
        for slot in expired {
            if let Some(votes) = self.deferred.remove(&slot) {
                counter!(SELECTION_GOSSIP_EXPIRED).increment(votes.len() as u64);
                self.deferred_count = self.deferred_count.saturating_sub(votes.len());
            }
        }
        gauge!(SELECTION_GOSSIP_PENDING).set(self.deferred_count as f64);
    }

    fn apply_ack(
        &mut self,
        ack: ReplayApplied,
        outstanding: &mut Option<Outstanding>,
        metrics: Option<&ForkChoiceMetrics>,
    ) -> Result<(), SelectionError> {
        let started = Instant::now();
        let Some(expected) = outstanding.as_ref().map(|outstanding| outstanding.block) else {
            return Err(SelectionError::UnexpectedAck {
                received: ack.block,
            });
        };
        if ack.block != expected {
            return Err(SelectionError::WrongAck {
                expected,
                received: ack.block,
            });
        }
        self.root = expected;
        self.root_advanced_at = Instant::now();
        self.window
            .acknowledge_version(expected)
            .map_err(|error| SelectionError::Window(error.to_string()))?;
        self.window
            .prune_below(expected.slot)
            .map_err(|error| SelectionError::Window(error.to_string()))?;
        self.filter.set_root(expected.slot);
        self.fork_choice.set_root(expected);
        self.known_complete
            .retain(|block| block.slot > expected.slot);
        self.harvested
            .retain(|block| self.fork_choice.is_connected_to_root(*block));
        *outstanding = None;
        self.publish_repair();
        if let Some(metrics) = metrics {
            metrics
                .housekeeping_ns
                .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
        }
        Ok(())
    }

    fn publish_repair(&self) {
        self.repair_view.publish(RepairSnapshot {
            root: Some(self.root),
            duplicate_confirmed_chain: self.fork_choice.duplicate_confirmed_chain().into(),
        });
    }

    fn publish_pressure_metrics(&self) {
        gauge!(SELECTION_PERMIT_USED_BYTES).set(self.retained_budget.used() as f64);
        gauge!(SELECTION_PERMIT_LIMIT_BYTES).set(self.retained_budget.limit() as f64);
        gauge!(IDENTITY_RESIDENT_BYTES).set(self.window.identity_retained_bytes() as f64);
        gauge!(IDENTITY_SPILLED_BYTES).set(self.window.identity_spilled_bytes() as f64);
    }
}

fn sorted_harvest_candidates(
    known_complete: &HashSet<BlockRef>,
    harvested: &HashSet<BlockRef>,
    fork_choice: &BlockForkChoice,
    root: Slot,
) -> Vec<BlockRef> {
    let mut candidates: Vec<_> = known_complete
        .iter()
        .copied()
        .filter(|block| {
            block.slot > root
                && block.slot <= root.saturating_add(HARVEST_WINDOW)
                && !harvested.contains(block)
                && fork_choice.is_connected_to_root(*block)
        })
        .collect();
    candidates.sort_unstable();
    candidates
}

fn send_selected(
    selected: &Sender<ReplayBlock>,
    mut block: ReplayBlock,
    shutdown: &AtomicBool,
    metrics: &LinkMetrics,
) -> Result<Option<Instant>, SelectionError> {
    let started = Instant::now();
    metrics
        .selected_retained_bytes
        .set(block.retained_bytes() as f64);
    let mut blocked = false;
    loop {
        match selected.send_timeout(block, RESCAN_INTERVAL) {
            Ok(()) => {
                if blocked {
                    metrics
                        .selected_blocked_send_ns
                        .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
                }
                metrics.selected_depth.set(selected.len() as f64);
                metrics.selected_high_water.set(1.0);
                return Ok(Some(started));
            }
            Err(SendTimeoutError::Timeout(pending)) => {
                blocked = true;
                metrics.selected_depth.set(selected.len() as f64);
                if !selected.is_empty() {
                    metrics.selected_high_water.set(1.0);
                }
                metrics
                    .selected_oldest_age
                    .set(started.elapsed().as_secs_f64());
                if shutdown.load(Ordering::Acquire) {
                    metrics
                        .selected_blocked_send_ns
                        .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
                    metrics.selected_retained_bytes.set(0.0);
                    metrics.selected_oldest_age.set(0.0);
                    return Ok(None);
                }
                block = pending;
            }
            Err(SendTimeoutError::Disconnected(_)) => {
                if blocked {
                    metrics
                        .selected_blocked_send_ns
                        .increment(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
                }
                if shutdown.load(Ordering::Acquire) {
                    metrics.selected_disconnected_shutdown.increment(1);
                    metrics.selected_retained_bytes.set(0.0);
                    metrics.selected_oldest_age.set(0.0);
                    return Ok(None);
                }
                metrics.selected_disconnected_live.increment(1);
                metrics.selected_retained_bytes.set(0.0);
                metrics.selected_oldest_age.set(0.0);
                return Err(SelectionError::SelectedDisconnected);
            }
        }
    }
}

#[derive(Clone, Copy)]
struct LatestVote {
    block: BlockRef,
    stake: u64,
}

struct BlockForkChoice {
    root: BlockRef,
    parents: HashMap<BlockRef, BlockRef>,
    children: HashMap<BlockRef, BTreeSet<BlockRef>>,
    versions: BTreeMap<Slot, BTreeSet<BlockRef>>,
    latest: HashMap<Pubkey, LatestVote>,
    stake_at: HashMap<BlockRef, u64>,
    subtree: HashMap<BlockRef, u64>,
    confirmed: HashSet<BlockRef>,
    stakes: EpochStakeCatalog,
    unknown_epoch_votes: u64,
}

impl BlockForkChoice {
    fn new(root: BlockRef, stakes: EpochStakeCatalog) -> Self {
        let mut children = HashMap::new();
        children.insert(root, BTreeSet::new());
        let mut versions = BTreeMap::new();
        versions.insert(root.slot, BTreeSet::from([root]));
        Self {
            root,
            parents: HashMap::new(),
            children,
            versions,
            latest: HashMap::new(),
            stake_at: HashMap::new(),
            subtree: HashMap::new(),
            confirmed: HashSet::new(),
            stakes,
            unknown_epoch_votes: 0,
        }
    }

    fn insert(&mut self, block: BlockRef, parent: BlockRef) -> Result<(), SelectionError> {
        if block.slot <= self.root.slot {
            return Ok(());
        }
        if let Some(first) = self.parents.get(&block) {
            return if *first == parent {
                Ok(())
            } else {
                Err(SelectionError::ConflictingEdge {
                    block,
                    first: *first,
                    second: parent,
                })
            };
        }
        self.parents.insert(block, parent);
        self.children.entry(parent).or_default().insert(block);
        self.children.entry(block).or_default();
        self.versions.entry(block.slot).or_default().insert(block);
        self.aggregate_up(block);
        Ok(())
    }

    fn ancestor_at(&self, mut block: BlockRef, slot: Slot) -> Option<BlockRef> {
        loop {
            if block.slot == slot {
                return Some(block);
            }
            if block.slot < slot || block == self.root {
                return None;
            }
            block = *self.parents.get(&block)?;
        }
    }

    fn add_vote(&mut self, voter: Pubkey, block: BlockRef) {
        if block.slot <= self.root.slot || !self.contains(block) {
            return;
        }
        if let Some(previous) = self.latest.get(&voter).copied() {
            if previous.block.slot >= block.slot {
                return;
            }
            let old = self.stake_at.entry(previous.block).or_default();
            *old = old
                .checked_sub(previous.stake)
                .expect("latest vote stake is present");
            self.aggregate_up(previous.block);
        }
        let stake = match self.stakes.for_slot(block.slot) {
            Some(context) => context.stakes().get(&voter).copied().unwrap_or(0),
            None => {
                self.unknown_epoch_votes = self.unknown_epoch_votes.saturating_add(1);
                0
            }
        };
        self.latest.insert(voter, LatestVote { block, stake });
        *self.stake_at.entry(block).or_default() = self
            .stake_at
            .get(&block)
            .copied()
            .unwrap_or(0)
            .checked_add(stake)
            .expect("fork-choice stake overflow");
        self.aggregate_up(block);
    }

    fn duplicate_confirmed_child(&self, parent: BlockRef) -> Option<BlockRef> {
        self.children
            .get(&parent)?
            .iter()
            .copied()
            .filter(|block| self.confirmed.contains(block))
            .max_by_key(|block| {
                (
                    self.subtree.get(block).copied().unwrap_or(0),
                    std::cmp::Reverse(*block),
                )
            })
    }

    fn duplicate_confirmed_chain(&self) -> Vec<BlockRef> {
        let mut chain = vec![self.root];
        while let Some(child) = self.duplicate_confirmed_child(*chain.last().unwrap()) {
            chain.push(child);
        }
        chain
    }

    fn confirmed_tip(&self) -> Slot {
        self.duplicate_confirmed_chain()
            .last()
            .expect("confirmed chain contains root")
            .slot
    }

    fn tracked_slots(&self) -> usize {
        self.children.len()
    }

    fn heaviest_tip(&self) -> Slot {
        let mut cursor = self.root;
        while let Some(child) = self.children.get(&cursor).and_then(|children| {
            children.iter().copied().max_by_key(|block| {
                (
                    self.subtree.get(block).copied().unwrap_or(0),
                    std::cmp::Reverse(*block),
                )
            })
        }) {
            cursor = child;
        }
        cursor.slot
    }

    fn threshold(&self) -> u64 {
        self.stakes
            .for_slot(self.root.slot)
            .map(|context| threshold_stake(context.total_stake().get()))
            .unwrap_or(u64::MAX)
    }

    fn heaviest_child_stake(&self) -> u64 {
        self.children
            .get(&self.root)
            .into_iter()
            .flatten()
            .map(|child| self.subtree.get(child).copied().unwrap_or(0))
            .max()
            .unwrap_or(0)
    }

    fn aggregate_up(&mut self, start: BlockRef) {
        let mut cursor = Some(start);
        while let Some(block) = cursor {
            let children = self
                .children
                .get(&block)
                .map(|children| {
                    children
                        .iter()
                        .map(|child| self.subtree.get(child).copied().unwrap_or(0))
                        .sum::<u64>()
                })
                .unwrap_or(0);
            let weight = self
                .stake_at
                .get(&block)
                .copied()
                .unwrap_or(0)
                .saturating_add(children);
            self.subtree.insert(block, weight);
            if block != self.root
                && let Some(context) = self.stakes.for_slot(block.slot)
                && weight > threshold_stake(context.total_stake().get())
                && let Some(parent) = self.parents.get(&block)
                && !self.children.get(parent).is_some_and(|siblings| {
                    siblings
                        .iter()
                        .any(|sibling| *sibling != block && self.confirmed.contains(sibling))
                })
            {
                self.confirmed.insert(block);
            }
            if block == self.root {
                break;
            }
            cursor = self.parents.get(&block).copied();
        }
    }

    fn contains(&self, block: BlockRef) -> bool {
        block == self.root || self.children.contains_key(&block)
    }

    fn is_connected_to_root(&self, mut block: BlockRef) -> bool {
        while block != self.root {
            if block.slot <= self.root.slot {
                return false;
            }
            let Some(parent) = self.parents.get(&block).copied() else {
                return false;
            };
            if parent.slot >= block.slot {
                return false;
            }
            block = parent;
        }
        true
    }

    fn set_root(&mut self, root: BlockRef) {
        let mut keep = HashSet::from([root]);
        let mut stack = vec![root];
        while let Some(block) = stack.pop() {
            if let Some(children) = self.children.get(&block) {
                for child in children {
                    if keep.insert(*child) {
                        stack.push(*child);
                    }
                }
            }
        }
        self.parents
            .retain(|block, _| *block != root && keep.contains(block));
        self.children.retain(|block, _| keep.contains(block));
        for children in self.children.values_mut() {
            children.retain(|child| keep.contains(child));
        }
        self.versions.retain(|_, versions| {
            versions.retain(|block| keep.contains(block));
            !versions.is_empty()
        });
        self.latest.retain(|_, vote| keep.contains(&vote.block));
        self.stake_at.retain(|block, _| keep.contains(block));
        self.subtree.retain(|block, _| keep.contains(block));
        self.confirmed.retain(|block| keep.contains(block));
        self.children.entry(root).or_default();
        self.root = root;
    }
}

fn raw_vote(tx: &VersionedTransaction) -> Option<(Pubkey, Slot)> {
    let instruction = tx.message.instructions().first()?;
    let program = tx
        .message
        .static_account_keys()
        .get(usize::from(instruction.program_id_index))?;
    if !solana_sdk_ids::vote::check_id(program) {
        return None;
    }
    let VersionedMessage::Legacy(message) = &tx.message else {
        return None;
    };
    let transaction = Transaction {
        signatures: tx.signatures.clone(),
        message: message.clone(),
    };
    let (voter, vote, _, _) = vote_parser::parse_vote_transaction(&transaction)?;
    Some((voter, vote.last_voted_slot()?))
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        sync::atomic::AtomicBool,
        thread,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use super::*;
    use bm_epoch::{EpochStakeContext, EpochStakeRecord};
    use bm_replay::ports::BlockId;
    use crossbeam_channel::bounded;
    use solana_entry::entry::Entry;
    use solana_epoch_schedule::EpochSchedule;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};

    use crate::WindowConfig;

    fn block(slot: Slot, byte: u8) -> BlockRef {
        BlockRef {
            slot,
            id: BlockId::new(Hash::new_from_array([byte; 32])),
        }
    }

    fn ack(block: BlockRef) -> ReplayApplied {
        ReplayApplied::new(
            block,
            ReplayByteBudget::new(1).unwrap().try_reserve(1).unwrap(),
        )
    }

    fn choice() -> BlockForkChoice {
        let catalog = EpochStakeCatalog::new(EpochSchedule::without_warmup());
        catalog
            .publish(
                EpochStakeContext::new(
                    0,
                    (0..10)
                        .map(|byte| EpochStakeRecord {
                            vote_pubkey: Pubkey::new_from_array([byte; 32]),
                            authorized_voter: Pubkey::new_from_array([byte; 32]),
                            stake: 10,
                        })
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        BlockForkChoice::new(block(100, 0), catalog)
    }

    #[test]
    fn exact_version_subtree_and_ancestor_attribution() {
        let mut choice = choice();
        let a = block(101, 1);
        let b = block(101, 2);
        let descendant = block(102, 3);
        choice.insert(a, block(100, 0)).unwrap();
        choice.insert(b, block(100, 0)).unwrap();
        choice.insert(descendant, a).unwrap();
        assert_eq!(choice.ancestor_at(descendant, 101), Some(a));
        for byte in 0..6 {
            choice.add_vote(Pubkey::new_from_array([byte; 32]), descendant);
        }
        assert_eq!(choice.duplicate_confirmed_child(block(100, 0)), Some(a));
        assert!(!choice.confirmed.contains(&b));
    }

    #[test]
    fn exact_stake_moves_between_block_ids() {
        let mut choice = choice();
        let a = block(101, 1);
        let b = block(102, 2);
        choice.insert(a, block(100, 0)).unwrap();
        choice.insert(b, block(100, 0)).unwrap();
        let voter = Pubkey::new_from_array([0; 32]);
        choice.add_vote(voter, a);
        assert_eq!(choice.subtree[&a], 10);
        choice.add_vote(voter, b);
        assert_eq!(choice.subtree[&a], 0);
        assert_eq!(choice.subtree[&b], 10);
    }

    #[test]
    fn stop_and_wait_releases_exactly_one_child_per_ack() {
        let dir = temp_dir();
        let root = block(100, 0);
        let window = ShredWindow::open(
            &dir,
            WindowConfig {
                ram_slots: 1024,
                ram_bytes: 0,
                identity_disk_bytes: u64::MAX,
            },
            root.slot,
        )
        .unwrap();
        let child_shreds = make_shreds(101, 100, root.id.hash());
        let child = BlockRef {
            slot: 101,
            id: BlockId::new(child_shreds.last().unwrap().merkle_root().unwrap()),
        };
        let grandchild_shreds = make_shreds(102, 101, child.id.hash());
        let grandchild = BlockRef {
            slot: 102,
            id: BlockId::new(grandchild_shreds.last().unwrap().merkle_root().unwrap()),
        };
        for shred in child_shreds.iter().chain(&grandchild_shreds) {
            window.insert_payload(shred.payload()).unwrap();
        }

        let filter = ShredFilterState::new(0);
        filter.set_root(root.slot);
        let repair = RepairView::with_root(root);
        let mut selection = SelectionService::new(
            root,
            window,
            filter,
            choice().stakes,
            repair,
            Arc::new(AtomicU64::new(grandchild.slot)),
            1024 * 1024 * 1024,
        )
        .unwrap();
        selection.rescan().unwrap();
        for byte in 0..6 {
            selection
                .fork_choice
                .add_vote(Pubkey::new_from_array([byte; 32]), grandchild);
        }
        let (ready_tx, ready_rx) = bounded(1);
        let (_vote_tx, vote_rx) = bounded(1);
        let (selected_tx, selected_rx) = bounded(1);
        let (applied_tx, applied_rx) = bounded(1);
        let shutdown = Arc::new(AtomicBool::new(false));
        let service_shutdown = shutdown.clone();
        let handle = thread::spawn(move || {
            selection.run(
                SelectionPorts {
                    readiness: ready_rx,
                    verified_votes: vote_rx,
                    selected: selected_tx,
                    applied: applied_rx,
                },
                service_shutdown,
            )
        });

        ready_tx.try_send(()).ok();
        let first = selected_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(first.block, child);
        assert!(
            selected_rx
                .recv_timeout(Duration::from_millis(250))
                .is_err()
        );

        let (_, _, _, permit) = first.into_parts();
        applied_tx.send(ReplayApplied::new(child, permit)).unwrap();
        ready_tx.try_send(()).ok();
        let second = selected_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(second.block, grandchild);

        shutdown.store(true, Ordering::Release);
        ready_tx.try_send(()).ok();
        assert_eq!(handle.join().unwrap().unwrap(), SelectionExit::Shutdown);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn acknowledgement_errors_are_identity_exact() {
        let mut service = empty_service();
        let expected = block(101, 1);
        let wrong = block(101, 2);
        assert!(matches!(
            service.apply_ack(ack(wrong), &mut None, None),
            Err(SelectionError::UnexpectedAck { received }) if received == wrong
        ));
        assert!(matches!(
            service.apply_ack(
                ack(wrong),
                &mut Some(Outstanding {
                    block: expected,
                    retained_bytes: 1,
                    since: Instant::now(),
                }),
                None,
            ),
            Err(SelectionError::WrongAck { expected: wanted, received })
                if wanted == expected && received == wrong
        ));
    }

    #[test]
    fn repair_snapshots_are_immutable_after_publish() {
        let view = RepairView::with_root(block(100, 0));
        let first = view.snapshot();
        view.publish(RepairSnapshot {
            root: Some(block(101, 1)),
            duplicate_confirmed_chain: Arc::from([block(101, 1)]),
        });
        assert_eq!(first.root, Some(block(100, 0)));
        assert_eq!(view.snapshot().root, Some(block(101, 1)));
    }

    #[test]
    fn gossip_vote_stays_non_authoritative_even_with_one_complete_version() {
        let mut service = empty_service();
        let a = block(101, 1);
        service.fork_choice.insert(a, service.root).unwrap();
        let voter = Pubkey::new_from_array([0; 32]);
        service
            .apply_verified(
                VerifiedVoteBatch::new(vec![NormalizedVote { voter, slot: 101 }]).unwrap(),
            )
            .unwrap();
        assert_eq!(service.deferred_count, 1);
        assert!(!service.fork_choice.latest.contains_key(&voter));
    }

    #[test]
    fn deferred_gossip_queue_evicts_oldest_without_weighting_versions() {
        let mut service = empty_service();
        for batch in 0..=MAX_DEFERRED_GOSSIP_VOTES / VerifiedVoteBatch::MAX_VOTES {
            let count = if batch == MAX_DEFERRED_GOSSIP_VOTES / VerifiedVoteBatch::MAX_VOTES {
                1
            } else {
                VerifiedVoteBatch::MAX_VOTES
            };
            service
                .apply_verified(
                    VerifiedVoteBatch::new(
                        (0..count)
                            .map(|index| NormalizedVote {
                                voter: Pubkey::new_from_array(
                                    [((batch * VerifiedVoteBatch::MAX_VOTES + index) % 255) as u8;
                                        32],
                                ),
                                slot: 101 + batch as u64,
                            })
                            .collect(),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        assert_eq!(service.deferred_count, MAX_DEFERRED_GOSSIP_VOTES);
        assert_eq!(service.deferred.get(&101).unwrap().len(), 4095);
        assert!(service.fork_choice.latest.is_empty());
    }

    #[test]
    fn stale_and_equal_slot_votes_do_not_move_latest_vote() {
        let mut choice = choice();
        let first = block(102, 1);
        let equal = block(102, 2);
        let stale = block(101, 3);
        choice.insert(first, block(100, 0)).unwrap();
        choice.insert(equal, block(100, 0)).unwrap();
        choice.insert(stale, block(100, 0)).unwrap();
        let voter = Pubkey::new_from_array([0; 32]);
        choice.add_vote(voter, first);
        choice.add_vote(voter, equal);
        choice.add_vote(voter, stale);
        assert_eq!(choice.latest[&voter].block, first);
        assert_eq!(choice.subtree[&first], 10);
        assert_eq!(choice.subtree[&equal], 0);
        assert_eq!(choice.subtree[&stale], 0);
    }

    #[test]
    fn harvest_candidates_are_blockref_ordered_not_hashset_ordered() {
        let known = HashSet::from([block(103, 3), block(101, 2), block(101, 1), block(102, 4)]);
        let harvested = HashSet::from([block(102, 4)]);
        let mut fork_choice = choice();
        for candidate in &known {
            fork_choice.insert(*candidate, block(100, 0)).unwrap();
        }
        assert_eq!(
            sorted_harvest_candidates(&known, &harvested, &fork_choice, 100),
            vec![block(101, 1), block(101, 2), block(103, 3)]
        );
    }

    #[test]
    fn disconnected_descendant_is_retried_after_ancestry_relinks() {
        let mut fork_choice = choice();
        let parent = block(101, 1);
        let descendant = block(102, 2);
        fork_choice.insert(descendant, parent).unwrap();
        let known = HashSet::from([descendant]);
        let harvested = HashSet::new();

        assert!(sorted_harvest_candidates(&known, &harvested, &fork_choice, 100).is_empty());
        assert!(!harvested.contains(&descendant));

        fork_choice.insert(parent, block(100, 0)).unwrap();
        assert_eq!(
            sorted_harvest_candidates(&known, &harvested, &fork_choice, 100),
            vec![descendant]
        );
    }

    #[test]
    fn selection_owner_publishes_fork_choice_and_harvest_metrics() {
        let collector = bm_metrics::Collector::default();
        let dir = temp_dir();
        let root = block(100, 0);
        let window = ShredWindow::open(
            &dir,
            WindowConfig {
                ram_slots: 1024,
                ram_bytes: 0,
                identity_disk_bytes: u64::MAX,
            },
            root.slot,
        )
        .unwrap();
        let child_shreds = make_shreds(101, 100, root.id.hash());
        let child = BlockRef {
            slot: 101,
            id: BlockId::new(child_shreds.last().unwrap().merkle_root().unwrap()),
        };
        for shred in &child_shreds {
            window.insert_payload(shred.payload()).unwrap();
        }
        let mut service = SelectionService::new(
            root,
            window,
            ShredFilterState::new(0),
            choice().stakes,
            RepairView::with_root(root),
            Arc::new(AtomicU64::new(child.slot)),
            1024 * 1024 * 1024,
        )
        .unwrap();

        ::metrics::with_local_recorder(&collector, || {
            crate::metrics::describe();
            let metrics = ForkChoiceMetrics::resolve();
            service.rescan_with_metrics(Some(&metrics)).unwrap();
            for byte in 0..6 {
                service
                    .fork_choice
                    .add_vote(Pubkey::new_from_array([byte; 32]), child);
            }
            let unknown = block(500_000, 9);
            service.fork_choice.insert(unknown, root).unwrap();
            service
                .fork_choice
                .add_vote(Pubkey::new_from_array([9; 32]), unknown);
            metrics.publish(&service);

            let leased = service.lease_selected(child, &metrics).unwrap();
            let retained_bytes = leased.retained_bytes();
            let (_, _, source, permit) = leased.into_parts();
            drop(source);
            let mut outstanding = Some(Outstanding {
                block: child,
                retained_bytes,
                since: Instant::now(),
            });
            service
                .apply_ack(
                    ReplayApplied::new(child, permit),
                    &mut outstanding,
                    Some(&metrics),
                )
                .unwrap();
        });

        let rendered = collector.render();
        for expected in [
            "# HELP bm_forkchoice_confirmed_tip Highest slot the cluster has duplicate-confirmed",
            "\nbm_forkchoice_confirmed_tip 101\n",
            "\nbm_forkchoice_heaviest_tip 101\n",
            "\nbm_forkchoice_tracked_slots 3\n",
            "\nbm_forkchoice_threshold_stake 52\n",
            "\nbm_forkchoice_heaviest_child_subtree_stake 60\n",
            "\nbm_forkchoice_unknown_epoch_votes_total 1\n",
            "# HELP bm_replay_harvest_votes_ns_total Nanoseconds harvesting confirming votes",
            "\nbm_replay_buffered_slots 1\n",
            "\nbm_replay_parent_stall 0\n",
            "\nbm_replay_gate_waiting 0\n",
            "\nbm_replay_harvest_window_buffered 1\n",
            "\nbm_replay_first_gap_above_frontier 102\n",
            "# HELP bm_replay_frontier_stall_seconds Seconds since selection last advanced",
            "# HELP bm_replay_take_slot_ns_total Nanoseconds selection spent leasing and decoding",
            "# HELP bm_replay_housekeeping_ns_total Nanoseconds selection spent acknowledging",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in {rendered}"
            );
        }
        let harvest_ns = rendered
            .lines()
            .find_map(|line| {
                line.strip_prefix("bm_replay_harvest_votes_ns_total ")
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .unwrap();
        assert!(harvest_ns > 0, "{rendered}");
        let frontier_stall = rendered
            .lines()
            .find_map(|line| {
                line.strip_prefix("bm_replay_frontier_stall_seconds ")
                    .and_then(|value| value.parse::<f64>().ok())
            })
            .unwrap();
        assert!(frontier_stall >= 0.0, "{rendered}");
        for metric in [
            "bm_replay_take_slot_ns_total",
            "bm_replay_housekeeping_ns_total",
        ] {
            let value = rendered
                .lines()
                .find_map(|line| {
                    line.strip_prefix(&format!("{metric} "))
                        .and_then(|value| value.parse::<u64>().ok())
                })
                .unwrap();
            assert!(value > 0, "{metric} must be nonzero in {rendered}");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn channel_disconnects_fail_loud_while_live() {
        let selection = empty_service();
        let (_ready_tx, ready_rx) = bounded(1);
        let (_vote_tx, vote_rx) = bounded(1);
        let (selected_tx, _selected_rx) = bounded(1);
        let (applied_tx, applied_rx) = bounded(1);
        drop(applied_tx);
        assert!(matches!(
            selection.run(
                SelectionPorts {
                    readiness: ready_rx,
                    verified_votes: vote_rx,
                    selected: selected_tx,
                    applied: applied_rx,
                },
                Arc::new(AtomicBool::new(false)),
            ),
            Err(SelectionError::AckDisconnected)
        ));

        let selection = empty_service();
        let (ready_tx, ready_rx) = bounded(1);
        let (_vote_tx, vote_rx) = bounded(1);
        let (selected_tx, _selected_rx) = bounded(1);
        let (_applied_tx, applied_rx) = bounded(1);
        drop(ready_tx);
        assert!(matches!(
            selection.run(
                SelectionPorts {
                    readiness: ready_rx,
                    verified_votes: vote_rx,
                    selected: selected_tx,
                    applied: applied_rx,
                },
                Arc::new(AtomicBool::new(false)),
            ),
            Err(SelectionError::ReadinessDisconnected)
        ));
    }

    #[test]
    fn saturated_selected_link_remains_bounded_and_shutdown_responsive() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            let metrics = LinkMetrics::resolve();
            let (selected_tx, selected_rx) = bounded(1);
            let root = block(100, 0);
            let budget = ReplayByteBudget::new(2).unwrap();
            let first_source: Arc<[bm_replay::ports::ReplayEntry]> = Arc::from([]);
            selected_tx
                .send(ReplayBlock::new(
                    block(101, 1),
                    root,
                    first_source,
                    budget.try_reserve(1).unwrap(),
                ))
                .unwrap();
            let blocked_source: Arc<[bm_replay::ports::ReplayEntry]> = Arc::from([]);
            let source_observer = blocked_source.clone();
            let shutdown = Arc::new(AtomicBool::new(false));
            let worker_shutdown = shutdown.clone();
            let worker_budget = budget.clone();
            let worker = thread::spawn(move || {
                send_selected(
                    &selected_tx,
                    ReplayBlock::new(
                        block(101, 2),
                        root,
                        blocked_source,
                        worker_budget.try_reserve(1).unwrap(),
                    ),
                    &worker_shutdown,
                    &metrics,
                )
            });
            thread::sleep(Duration::from_millis(150));
            assert_eq!(selected_rx.len(), 1);
            assert!(!worker.is_finished());
            assert_eq!(budget.used(), 2);
            assert_eq!(Arc::strong_count(&source_observer), 2);
            shutdown.store(true, Ordering::Release);
            assert!(worker.join().unwrap().unwrap().is_none());
            assert_eq!(selected_rx.len(), 1);
            assert_eq!(budget.used(), 1);
            assert_eq!(Arc::strong_count(&source_observer), 1);
        });
        let rendered = collector.render();
        assert!(
            rendered.contains("\nbm_selection_selected_depth_items 1\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("\nbm_selection_selected_high_water_items 1\n"),
            "{rendered}"
        );
        let blocked = rendered
            .lines()
            .find_map(|line| {
                line.strip_prefix("bm_selection_selected_blocked_send_ns_total ")
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .unwrap();
        assert!(blocked > 0, "{rendered}");
    }

    #[test]
    fn selected_disconnect_distinguishes_live_and_shutdown_and_releases_ownership() {
        let collector = bm_metrics::Collector::default();
        ::metrics::with_local_recorder(&collector, || {
            for (shutdown, expected_error) in [(false, true), (true, false)] {
                let metrics = LinkMetrics::resolve();
                let (tx, rx) = bounded(1);
                drop(rx);
                let budget = ReplayByteBudget::new(1).unwrap();
                let source: Arc<[bm_replay::ports::ReplayEntry]> = Arc::from([]);
                let observer = source.clone();
                let exit = AtomicBool::new(shutdown);
                let result = send_selected(
                    &tx,
                    ReplayBlock::new(
                        block(101, 1),
                        block(100, 0),
                        source,
                        budget.try_reserve(1).unwrap(),
                    ),
                    &exit,
                    &metrics,
                );
                assert_eq!(result.is_err(), expected_error);
                assert_eq!(budget.used(), 0);
                assert_eq!(Arc::strong_count(&observer), 1);
            }
        });
        let rendered = collector.render();
        assert!(
            rendered.contains(
                "bm_selection_selected_disconnected_total{side=\"producer\",outcome=\"live\"} 1"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "bm_selection_selected_disconnected_total{side=\"producer\",outcome=\"shutdown\"} 1"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn oversized_block_permit_is_a_terminal_service_error() {
        let dir = temp_dir();
        let root = block(100, 0);
        let window = ShredWindow::open(
            &dir,
            WindowConfig {
                ram_slots: 1024,
                ram_bytes: 0,
                identity_disk_bytes: u64::MAX,
            },
            root.slot,
        )
        .unwrap();
        for shred in make_shreds(101, 100, root.id.hash()) {
            window.insert_payload(shred.payload()).unwrap();
        }
        let selection = SelectionService::new(
            root,
            window,
            ShredFilterState::new(0),
            choice().stakes,
            RepairView::with_root(root),
            Arc::new(AtomicU64::new(101)),
            1,
        )
        .unwrap();
        let (_ready_tx, ready_rx) = bounded(1);
        let (_vote_tx, vote_rx) = bounded(1);
        let (selected_tx, _selected_rx) = bounded(1);
        let (_applied_tx, applied_rx) = bounded(1);
        assert!(matches!(
            selection.run(
                SelectionPorts {
                    readiness: ready_rx,
                    verified_votes: vote_rx,
                    selected: selected_tx,
                    applied: applied_rx,
                },
                Arc::new(AtomicBool::new(false)),
            ),
            Err(SelectionError::RetainedBudget { requested, budget: 1 })
                if requested > 1
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    fn make_shreds(slot: Slot, parent: Slot, parent_id: Hash) -> Vec<Shred> {
        let shredder = Shredder::new(slot, parent, 0, 0).unwrap();
        let entries = vec![Entry::new(&Hash::new_unique(), slot, Vec::new())];
        shredder
            .entries_to_merkle_shreds_for_tests(
                &Keypair::new(),
                &entries,
                true,
                parent_id,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .0
    }

    fn empty_service() -> SelectionService {
        let root = block(100, 0);
        let dir = temp_dir();
        let window = ShredWindow::open(
            &dir,
            WindowConfig {
                ram_slots: 1024,
                ram_bytes: 0,
                identity_disk_bytes: u64::MAX,
            },
            root.slot,
        )
        .unwrap();
        fs::remove_dir_all(dir).unwrap();
        SelectionService::new(
            root,
            window,
            ShredFilterState::new(0),
            choice().stakes,
            RepairView::with_root(root),
            Arc::new(AtomicU64::new(root.slot)),
            1024 * 1024 * 1024,
        )
        .unwrap()
    }

    fn temp_dir() -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "bm-selection-test-{}-{nanos}-{:?}",
            std::process::id(),
            thread::current().id()
        ))
    }
}
