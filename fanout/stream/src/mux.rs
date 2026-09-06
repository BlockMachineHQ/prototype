//! Sharded `crossbeam_channel::Select` multiplexer: the fan-out engine
//! replacing one parked `spawn_blocking` thread per subscription (which
//! capped concurrent subscriptions at tokio's default
//! `max_blocking_threads = 512` — the ceiling the 2026-09-06 capacity bench
//! measured live: bridge registered 800 subscriptions, 512 forwarders
//! started).
//!
//! Each pool (slot events, account batches) owns a fixed set of plain
//! plugin threads. A subscription is registered on exactly one thread via
//! a command channel and never moves, preserving per-client ordering; the
//! thread waits on a `Select` rebuilt each iteration over its live
//! receivers plus the command channel.
//!
//! Backpressure contract (identical to the forwarder/bridge design it
//! replaces): events drain from the bridge receiver into a bounded pending
//! deque (`DEFAULT_CAPACITY` slot events / `ACCOUNTS_HUB_CAPACITY`
//! batches — the same depths the bridge channels enforce). The wire hop is
//! a non-blocking `try_send` into the existing 256-deep tokio mpsc; a full
//! mpsc parks that subscription's pending deque while the thread services
//! the others, and a deque that overflows its bound terminates the
//! subscription loudly (`resource_exhausted`) — a too-slow consumer is
//! dropped, never silently truncated. A client that goes away is detected
//! on the next send (`Closed`) and unregistered.
//!
//! Containment contract: threads are owned by the plugin, park only on
//! crossbeam/Select, and never call substrate sync helpers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bm_bridge::{AccountBatch, BridgeEvent};
use crossbeam_channel::{Receiver, Select};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tonic::Status;

use crate::account_filters::AccountFilter;
use crate::metrics::ShardMetrics;
use crate::proto::geyser::subscribe_update::UpdateOneof;
use crate::proto::geyser::{
    SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo, SubscribeUpdateSlot,
};

/// Shutdown-flag poll cadence (mirrors the old forwarder poll and the
/// server's accept-poll cadence).
const POLL: Duration = Duration::from_millis(200);

/// Shard count per pool: enough to parallelize filter evaluation and wire
/// pumping, bounded so huge hosts don't spawn excess plugin threads.
fn shard_count() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .clamp(1, 8)
}

/// The wire sender shared with the tonic response stream.
pub(crate) type UpdateTx = mpsc::Sender<Result<SubscribeUpdate, Status>>;

/// Per-subscription serving state, fixed at subscribe time (from the
/// service's filter plan).
pub(crate) struct SubShared {
    pub tx: UpdateTx,
    /// Slot-filter names echoed on every slot update.
    pub slot_names: Vec<String>,
    /// `interslot_updates`: forward every observed phase.
    pub interslot: bool,
    /// Compiled account filters.
    pub filters: Vec<AccountFilter>,
    /// Drain position within the pending head batch (accounts pool only).
    pub account_offset: usize,
}

/// How a drain pass ended.
pub(crate) enum DrainFlow {
    /// Client stream gone: unregister silently.
    Closed,
    /// Wire channel full: keep the pending deque, service other subs.
    Blocked,
    /// Pending drained (or nothing matched).
    Drained,
}

/// Pool-specific event→wire conversion plus the pool's backlog contract.
pub(crate) trait Deliver<T>: Send + Sync + 'static {
    /// Pending-deque bound (the bridge channel depth this pool mirrors).
    fn capacity(&self) -> usize;
    /// Metrics kind label (`metrics::kind::SLOTS` / `ACCOUNTS`).
    fn kind(&self) -> &'static str;
    /// The loud-termination status for backlog overflow.
    fn eviction_status(&self) -> Status;
    /// Convert pending events into wire messages, `try_send`ing until the
    /// wire channel is full or the client is gone.
    fn deliver(
        &self,
        sub: &mut SubShared,
        pending: &mut VecDeque<T>,
        metrics: &ShardMetrics,
    ) -> DrainFlow;
}

/// Bridge phase → Yellowstone status (unchanged mapping; see the service
/// docs table). ConfirmedGate (52% latch) and Confirmed (freeze-keyed >2/3)
/// both map to `SlotConfirmed` until the latch's removal.
fn phase_status(phase: bm_bridge::SlotPhase) -> crate::proto::geyser::SlotStatus {
    match phase {
        bm_bridge::SlotPhase::WindowComplete => crate::proto::geyser::SlotStatus::SlotCompleted,
        bm_bridge::SlotPhase::Committed => crate::proto::geyser::SlotStatus::SlotProcessed,
        bm_bridge::SlotPhase::ConfirmedGate | bm_bridge::SlotPhase::Confirmed => {
            crate::proto::geyser::SlotStatus::SlotConfirmed
        }
        bm_bridge::SlotPhase::Rooted => crate::proto::geyser::SlotStatus::SlotFinalized,
    }
}

/// Whether a phase is forwarded without `interslot_updates`.
fn phase_forwarded(phase: bm_bridge::SlotPhase, interslot: bool) -> bool {
    interslot
        || matches!(
            phase,
            bm_bridge::SlotPhase::ConfirmedGate
                | bm_bridge::SlotPhase::Confirmed
                | bm_bridge::SlotPhase::Rooted
        )
}

fn now_timestamp() -> prost_types::Timestamp {
    let since_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: since_epoch.as_secs() as i64,
        nanos: since_epoch.subsec_nanos() as i32,
    }
}

/// Slots pool: one event → zero-or-one wire message (phase-filtered).
pub(crate) struct SlotsDeliver;

impl Deliver<BridgeEvent> for SlotsDeliver {
    fn capacity(&self) -> usize {
        bm_bridge::hub::DEFAULT_CAPACITY
    }

    fn kind(&self) -> &'static str {
        crate::metrics::kind::SLOTS
    }

    fn eviction_status(&self) -> Status {
        Status::resource_exhausted("subscription evicted: bridge event backlog exceeded")
    }

    fn deliver(
        &self,
        sub: &mut SubShared,
        pending: &mut VecDeque<BridgeEvent>,
        metrics: &ShardMetrics,
    ) -> DrainFlow {
        while let Some(bm_bridge::BridgeEvent::Slot(event)) = pending.front() {
            if !phase_forwarded(event.phase, sub.interslot) {
                pending.pop_front();
                continue;
            }
            let message = SubscribeUpdate {
                filters: sub.slot_names.clone(),
                created_at: Some(now_timestamp()),
                update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                    slot: event.slot,
                    parent: event.parent,
                    status: phase_status(event.phase) as i32,
                    dead_error: None,
                })),
            };
            match sub.tx.try_send(Ok(message)) {
                Ok(()) => {
                    metrics.delivered();
                    pending.pop_front();
                }
                Err(TrySendError::Full(_)) => return DrainFlow::Blocked,
                Err(TrySendError::Closed(_)) => return DrainFlow::Closed,
            }
        }
        DrainFlow::Drained
    }
}

/// Accounts pool: one pending `AccountBatch` expands lazily into per-update
/// wire messages, resuming at `SubShared::account_offset` after a wire-full
/// park. Filter evaluation happens here, on the shard thread.
pub(crate) struct AccountsDeliver;

impl Deliver<AccountBatch> for AccountsDeliver {
    fn capacity(&self) -> usize {
        bm_bridge::ACCOUNTS_HUB_CAPACITY
    }

    fn kind(&self) -> &'static str {
        crate::metrics::kind::ACCOUNTS
    }

    fn eviction_status(&self) -> Status {
        Status::resource_exhausted("subscription evicted: account batch backlog exceeded")
    }

    fn deliver(
        &self,
        sub: &mut SubShared,
        pending: &mut VecDeque<AccountBatch>,
        metrics: &ShardMetrics,
    ) -> DrainFlow {
        while let Some(batch) = pending.front().cloned() {
            while sub.account_offset < batch.updates.len() {
                let update = &batch.updates[sub.account_offset];
                let matched: Vec<String> = sub
                    .filters
                    .iter()
                    .filter(|filter| filter.matches(update))
                    .map(|filter| filter.name().to_owned())
                    .collect();
                if matched.is_empty() {
                    sub.account_offset += 1;
                    continue;
                }
                let message = SubscribeUpdate {
                    filters: matched,
                    created_at: Some(now_timestamp()),
                    update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
                        account: Some(SubscribeUpdateAccountInfo {
                            pubkey: update.pubkey.to_vec(),
                            lamports: update.lamports,
                            owner: update.owner.to_vec(),
                            executable: update.executable,
                            rent_epoch: update.rent_epoch,
                            data: update.data.to_vec(),
                            write_version: update.write_version,
                            txn_signature: None,
                        }),
                        slot: batch.slot,
                        is_startup: false,
                    })),
                };
                match sub.tx.try_send(Ok(message)) {
                    Ok(()) => {
                        metrics.delivered();
                        sub.account_offset += 1;
                    }
                    Err(TrySendError::Full(_)) => return DrainFlow::Blocked,
                    Err(TrySendError::Closed(_)) => return DrainFlow::Closed,
                }
            }
            // Head batch fully expanded: retire it and reset the offset.
            metrics.batch();
            pending.pop_front();
            sub.account_offset = 0;
        }
        DrainFlow::Drained
    }
}

/// One registered subscription on a shard thread. `terminating` marks a
/// subscription that overflowed its backlog: its pending events are
/// discarded and only the loud terminal error remains to be delivered
/// (retried on the poll tick while the wire channel is full — the old
/// forwarder's blocking send guaranteed this; the mux must too).
struct SubState<T> {
    shared: SubShared,
    pending: VecDeque<T>,
    terminating: Option<Status>,
}

/// A registration command for a shard thread.
struct Command<T> {
    receiver: Receiver<T>,
    sub: SubShared,
}

/// What a select wait produced, split from the mutation phase so the
/// `Select`'s receiver borrows end before state mutation begins.
enum Wake<T> {
    /// Registration (None = command channel closed: pool dropped).
    Register(Option<Command<T>>),
    /// Poll tick: run the retry sweep (terminating errors, parked
    /// backlogs) outside the select's borrow scope.
    Tick,
    Events {
        slot: usize,
        events: VecDeque<T>,
        /// The bridge receiver observed disconnect (evicted/gone).
        disconnected: bool,
    },
}

/// Fixed pool of multiplexer threads for one event type.
pub(crate) struct MuxPool<T: Send + 'static> {
    shards: Vec<crossbeam_channel::Sender<Command<T>>>,
    next: AtomicUsize,
    threads: Option<Vec<std::thread::JoinHandle<()>>>,
    terminate: Arc<AtomicBool>,
}

impl<T: Send + 'static> MuxPool<T> {
    /// Spawn the pool for `deliver`, watching the global `exit` flag.
    pub(crate) fn spawn(
        deliver: Arc<dyn Deliver<T>>,
        exit: Arc<AtomicBool>,
        thread_name: &'static str,
    ) -> Arc<Self> {
        let terminate = Arc::new(AtomicBool::new(false));
        let mut shards = Vec::new();
        let mut threads = Vec::new();
        for index in 0..shard_count() {
            let (cmd_tx, cmd_rx) = crossbeam_channel::unbounded();
            let deliver = Arc::clone(&deliver);
            let exit = Arc::clone(&exit);
            let terminate = Arc::clone(&terminate);
            let thread = std::thread::Builder::new()
                .name(format!("{thread_name}-{index}"))
                .spawn(move || mux_thread(cmd_rx, deliver, exit, terminate))
                .expect("spawn mux thread");
            shards.push(cmd_tx);
            threads.push(thread);
        }
        Arc::new(Self {
            shards,
            next: AtomicUsize::new(0),
            threads: Some(threads),
            terminate,
        })
    }

    /// Register one subscription, round-robin across shards.
    pub(crate) fn register(&self, receiver: Receiver<T>, sub: SubShared) {
        let shard = self.next.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        // A send failure means the pool is dropped mid-shutdown; the
        // subscription's messages simply stop (the server is going away).
        let _ = self.shards[shard].send(Command { receiver, sub });
    }
}

impl<T: Send + 'static> Drop for MuxPool<T> {
    fn drop(&mut self) {
        self.terminate.store(true, Ordering::Release);
        for thread in self.threads.take().unwrap_or_default() {
            let _ = thread.join();
        }
    }
}

/// The per-shard loop. Receivers and states live in parallel slot-indexed
/// arrays; the `Select` is rebuilt each iteration (no persistent borrows),
/// and the wake is applied to state only after the select scope ends.
fn mux_thread<T: Send + 'static>(
    cmd_rx: Receiver<Command<T>>,
    deliver: Arc<dyn Deliver<T>>,
    exit: Arc<AtomicBool>,
    terminate: Arc<AtomicBool>,
) {
    let metrics = ShardMetrics::enter(deliver.kind());
    let mut receivers: Vec<Option<Receiver<T>>> = Vec::new();
    let mut states: Vec<Option<SubState<T>>> = Vec::new();
    let mut free: Vec<usize> = Vec::new();

    loop {
        let wake = {
            let mut sel = Select::new();
            let cmd_pos = sel.recv(&cmd_rx);
            let mut positions: Vec<usize> = Vec::with_capacity(receivers.len() + 1);
            for (slot, receiver) in receivers.iter().enumerate() {
                if let Some(receiver) = receiver {
                    positions.push(slot);
                    sel.recv(receiver);
                }
            }
            match sel.select_timeout(POLL) {
                Ok(oper) => {
                    let pos = oper.index();
                    if pos == cmd_pos {
                        Wake::Register(oper.recv(&cmd_rx).ok())
                    } else {
                        // Select positions are assigned in add order: the
                        // command channel is 0, receiver k is k (1-based) —
                        // `positions` holds their slots in the same order.
                        let slot = positions[pos - 1];
                        match receivers[slot].as_ref() {
                            Some(receiver) => match oper.recv(receiver) {
                                Ok(first) => {
                                    // Batch-drain everything already queued,
                                    // bounded by the backlog capacity + 1 so
                                    // overflow is detected here, never by
                                    // unbounded ingestion.
                                    let limit = deliver.capacity() + 1;
                                    let mut events = VecDeque::new();
                                    events.push_back(first);
                                    while events.len() < limit {
                                        match receiver.try_recv() {
                                            Ok(event) => events.push_back(event),
                                            Err(_) => break,
                                        }
                                    }
                                    Wake::Events {
                                        slot,
                                        events,
                                        disconnected: false,
                                    }
                                }
                                Err(crossbeam_channel::RecvError) => Wake::Events {
                                    slot,
                                    events: VecDeque::new(),
                                    disconnected: true,
                                },
                            },
                            None => continue,
                        }
                    }
                }
                // SelectTimeoutError: no operation became ready within POLL.
                Err(_) => {
                    if exit.load(Ordering::Relaxed) || terminate.load(Ordering::Relaxed) {
                        return;
                    }
                    Wake::Tick
                }
            }
        };

        match wake {
            // Retry pass: terminating subscriptions re-attempt their loud
            // terminal error, and parked (wire-full) backlogs re-attempt
            // delivery — the old forwarder's blocking send resumed exactly
            // this way.
            Wake::Tick => sweep(&mut states, &mut receivers, &mut free, &deliver, &metrics),
            Wake::Register(None) => return, // pool dropped mid-shutdown
            Wake::Register(Some(command)) => {
                metrics.subscribed();
                let Command { receiver, sub } = command;
                let slot = free.pop().unwrap_or(receivers.len());
                if slot == receivers.len() {
                    receivers.push(None);
                    states.push(None);
                }
                receivers[slot] = Some(receiver);
                states[slot] = Some(SubState {
                    shared: sub,
                    pending: VecDeque::new(),
                    terminating: None,
                });
            }
            Wake::Events {
                slot,
                events,
                disconnected,
            } => {
                if !receivers[slot].is_some() {
                    continue;
                }
                if disconnected {
                    evict(
                        &mut states,
                        &mut receivers,
                        &mut free,
                        slot,
                        &deliver,
                        &metrics,
                    );
                    continue;
                }
                let capacity = deliver.capacity();
                let overflow = states[slot]
                    .as_ref()
                    .is_some_and(|state| state.pending.len() + events.len() > capacity);
                if overflow {
                    evict(
                        &mut states,
                        &mut receivers,
                        &mut free,
                        slot,
                        &deliver,
                        &metrics,
                    );
                    continue;
                }
                let Some(state) = states[slot].as_mut() else {
                    continue;
                };
                state.pending.extend(events);
                match deliver.deliver(&mut state.shared, &mut state.pending, &metrics) {
                    DrainFlow::Closed => {
                        metrics.client_gone();
                        metrics.unsubscribed();
                        states[slot] = None;
                        receivers[slot] = None;
                        free.push(slot);
                    }
                    DrainFlow::Blocked | DrainFlow::Drained => {}
                }
            }
        }
    }
}

/// Loudly terminate the subscription at `slot` (backlog overflow or bridge
/// disconnect): discard its pending backlog, stop consuming its bridge
/// channel, and mark it terminating so the poll tick retries the
/// `resource_exhausted` error until it lands (a full wire channel means the
/// client must first drain its backlog — the error queues behind it, never
/// overwrites it).
fn evict<T: Send + 'static>(
    states: &mut [Option<SubState<T>>],
    receivers: &mut [Option<Receiver<T>>],
    _free: &mut Vec<usize>,
    slot: usize,
    deliver: &Arc<dyn Deliver<T>>,
    metrics: &ShardMetrics,
) {
    receivers[slot] = None;
    if let Some(state) = states[slot].as_mut() {
        state.pending.clear();
        state.terminating = Some(deliver.eviction_status());
        metrics.evicted();
        metrics.unsubscribed();
    }
}

/// Poll-tick retry pass: terminating subscriptions re-attempt their
/// terminal error; parked (wire-full) backlogs re-attempt delivery. Frees
/// slots whose client went away.
fn sweep<T: Send + 'static>(
    states: &mut [Option<SubState<T>>],
    receivers: &mut [Option<Receiver<T>>],
    free: &mut Vec<usize>,
    deliver: &Arc<dyn Deliver<T>>,
    metrics: &ShardMetrics,
) {
    for slot in 0..states.len() {
        let Some(state) = states[slot].as_mut() else {
            continue;
        };
        if let Some(status) = state.terminating.clone() {
            match state.shared.tx.try_send(Err(status)) {
                Ok(()) => {
                    states[slot] = None;
                    receivers[slot] = None;
                    free.push(slot);
                }
                Err(TrySendError::Closed(_)) => {
                    states[slot] = None;
                    receivers[slot] = None;
                    free.push(slot);
                }
                Err(TrySendError::Full(_)) => {}
            }
            continue;
        }
        if !state.pending.is_empty() {
            match deliver.deliver(&mut state.shared, &mut state.pending, metrics) {
                DrainFlow::Closed => {
                    metrics.client_gone();
                    metrics.unsubscribed();
                    states[slot] = None;
                    receivers[slot] = None;
                    free.push(slot);
                }
                DrainFlow::Blocked | DrainFlow::Drained => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase_mapping_covers_the_observed_lifecycle() {
        use crate::proto::geyser::SlotStatus;
        use bm_bridge::SlotPhase;
        assert_eq!(
            phase_status(SlotPhase::WindowComplete),
            SlotStatus::SlotCompleted
        );
        assert_eq!(
            phase_status(SlotPhase::Committed),
            SlotStatus::SlotProcessed
        );
        assert_eq!(
            phase_status(SlotPhase::ConfirmedGate),
            SlotStatus::SlotConfirmed
        );
        assert_eq!(
            phase_status(SlotPhase::Confirmed),
            SlotStatus::SlotConfirmed
        );
        assert_eq!(phase_status(SlotPhase::Rooted), SlotStatus::SlotFinalized);
    }

    #[test]
    fn default_subscription_forwards_only_gate_and_root() {
        use bm_bridge::SlotPhase;
        assert!(!phase_forwarded(SlotPhase::WindowComplete, false));
        assert!(!phase_forwarded(SlotPhase::Committed, false));
        assert!(phase_forwarded(SlotPhase::ConfirmedGate, false));
        assert!(phase_forwarded(SlotPhase::Confirmed, false));
        assert!(phase_forwarded(SlotPhase::Rooted, false));
        assert!(phase_forwarded(SlotPhase::WindowComplete, true));
    }
}
