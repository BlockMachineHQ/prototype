//! `geyser.Geyser` service implementation over the bm bridge.
//!
//! Slot subscriptions stream bridge hub events; account subscriptions stream
//! the net per-slot account-update batches from the bridge's accounts hub;
//! unary queries pin an immutable commitment bank. Everything else is refused
//! until bm has a data source for it. Phase mapping from bm-neutral bridge
//! vocabulary:
//!
//! | bridge phase | Yellowstone status | meaning |
//! |---|---|---|
//! | `WindowComplete` | `SLOT_COMPLETED` | shred window completed the slot |
//! | `Processed` | `SLOT_PROCESSED` | actual selected bank changed |
//! | `Committed` / `ConfirmedGate` | not forwarded | local latch lifecycle only |
//! | `Confirmed` | `SLOT_CONFIRMED` | cluster exact-hash >2/3 optimistic confirmation |
//! | `Rooted` | `SLOT_FINALIZED` | slot became bm's root |
//!
//! MVP semantics (documented deviations from Yellowstone): only the first
//! `SubscribeRequest` is honored (later filter updates and in-stream pings are
//! ignored), the top-level `commitment` and `filter_by_commitment` fields are
//! accepted but not applied (subscription streams are not
//! commitment-filtered; the unary methods resolve `confirmed`/`finalized` to
//! the cluster commitments), `interslot_updates` selects all-phases vs
//! confirmed/rooted-only. All unary state queries apply commitment.
//!
//! Account-subscription deviations: updates are the slot's NET post-state per
//! changed account (not per-transaction post-states), carry no
//! `txn_signature` (so `nonempty_txn_signature` filters match nothing), use a
//! bridge-assigned global monotone `write_version` (not agave's per-account
//! storage version), always set `is_startup: false`, and include sysvar and
//! reward writes (they are part of the committed net write-set).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bm_bridge::{
    BankSnapshot, Bridge, BridgeEvent, Commitment, RecvTimeoutError, SlotPhase, Subscription,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::account_filters::AccountFilter;
use crate::proto::geyser::geyser_server::Geyser;
use crate::proto::geyser::subscribe_update::UpdateOneof;
use crate::proto::geyser::{
    CommitmentLevel, GetBlockHeightResponse, GetLatestBlockhashResponse, GetSlotResponse,
    GetVersionResponse, IsBlockhashValidResponse, PongResponse, SlotStatus, SubscribeRequest,
    SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo, SubscribeUpdateDeshred,
    SubscribeUpdateSlot,
};

/// Events buffered on the async side of the forwarder hop. The bridge
/// subscription itself evicts at `bm_bridge::hub::DEFAULT_CAPACITY`, so this
/// only smooths the crossbeam-to-tokio handoff.
const FORWARD_CHANNEL_CAPACITY: usize = 256;

/// Forwarder poll cadence; also the shutdown-flag check interval (mirrors the
/// server's accept-poll cadence). Bounds how long a parked forwarder can
/// outlive a shutdown signal.
const FORWARD_POLL: Duration = Duration::from_millis(200);

const DESHRED_NOT_WIRED: &str =
    "deshred pre-execution stream has no source in bm; lands with shred-decode bridge hooks";
const REPLAY_INFO_NOT_WIRED: &str =
    "first_available needs block retention bm does not have; lands with a retention decision";

pub(crate) struct GeyserService {
    bridge: Arc<Bridge>,
    /// Caller's global exit flag — the forwarder must observe this too, not
    /// just the handle-private shutdown flag, or a parked forwarder would
    /// outlive the runtime drop on the exit path.
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
}

impl GeyserService {
    pub(crate) fn new(
        bridge: Arc<Bridge>,
        exit: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
    ) -> Self {
        Self {
            bridge,
            exit,
            shutdown,
        }
    }

    /// Preserve the shipped PROCESSED default, but never guess a missing bank.
    fn bank_for(&self, commitment: Option<i32>) -> Result<Arc<BankSnapshot>, Status> {
        let level = match commitment {
            None => CommitmentLevel::Processed,
            Some(raw) => CommitmentLevel::try_from(raw)
                .map_err(|_| Status::invalid_argument(format!("unknown commitment level {raw}")))?,
        };
        let level = match level {
            CommitmentLevel::Processed => Commitment::Processed,
            CommitmentLevel::Confirmed => Commitment::Confirmed,
            CommitmentLevel::Finalized => Commitment::Finalized,
        };
        self.bridge
            .pin_bank(level)
            .map(|selection| selection.bank)
            .map_err(|error| Status::unavailable(error.to_string()))
    }
}

/// What a subscription serves, fixed at its start.
#[derive(Debug)]
struct FilterPlan {
    /// Slot-filter names reported back on each slot update (every slots
    /// filter matches every slot update).
    slot_names: Vec<String>,
    /// `interslot_updates`: forward every observed phase instead of only
    /// cluster-confirmed / rooted.
    interslot: bool,
    /// Compiled account filters (name + matcher).
    accounts: Vec<AccountFilter>,
}

impl FilterPlan {
    fn serves_slots(&self) -> bool {
        !self.slot_names.is_empty()
    }

    fn serves_accounts(&self) -> bool {
        !self.accounts.is_empty()
    }
}

fn unsupported(filter: &str) -> Status {
    Status::invalid_argument(format!(
        "{filter} subscriptions have no source in bm yet; they land with replay bridge hooks"
    ))
}

/// Fail closed on every filter kind bm cannot serve: slots come from the
/// bridge hub and accounts from the bridge accounts hub (the replay feed's
/// net per-slot write-set); everything else has no source, and `from_slot`
/// replay needs retained history bm does not keep.
fn validate(request: &SubscribeRequest) -> Result<FilterPlan, Status> {
    let mut accounts = Vec::with_capacity(request.accounts.len());
    for (name, filter) in &request.accounts {
        accounts.push(AccountFilter::compile(name, filter)?);
    }
    if !request.transactions.is_empty() {
        return Err(unsupported("transactions"));
    }
    if !request.transactions_status.is_empty() {
        return Err(unsupported("transactions_status"));
    }
    if !request.blocks.is_empty() {
        return Err(unsupported("blocks"));
    }
    if !request.blocks_meta.is_empty() {
        return Err(unsupported("blocks_meta"));
    }
    if !request.entry.is_empty() {
        return Err(unsupported("entry"));
    }
    if !request.accounts_data_slice.is_empty() {
        return Err(unsupported("accounts_data_slice"));
    }
    if request.from_slot.is_some() {
        return Err(Status::invalid_argument(
            "from_slot replay is not supported: bm retains no block history",
        ));
    }
    let slot_names: Vec<String> = request.slots.keys().cloned().collect();
    let interslot = request
        .slots
        .values()
        .any(|filter| filter.interslot_updates == Some(true));
    let plan = FilterPlan {
        slot_names,
        interslot,
        accounts,
    };
    if !plan.serves_slots() && !plan.serves_accounts() {
        return Err(Status::invalid_argument(
            "no supported filter: only slots and accounts filters are served",
        ));
    }
    Ok(plan)
}

fn phase_status(phase: SlotPhase) -> Option<SlotStatus> {
    match phase {
        SlotPhase::WindowComplete => Some(SlotStatus::SlotCompleted),
        SlotPhase::Processed => Some(SlotStatus::SlotProcessed),
        SlotPhase::Committed | SlotPhase::ConfirmedGate => None,
        SlotPhase::Confirmed => Some(SlotStatus::SlotConfirmed),
        SlotPhase::Rooted => Some(SlotStatus::SlotFinalized),
    }
}

fn phase_forwarded(phase: SlotPhase, interslot: bool) -> bool {
    phase_status(phase).is_some()
        && (interslot || matches!(phase, SlotPhase::Confirmed | SlotPhase::Rooted))
}

fn now_timestamp() -> prost_types::Timestamp {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: since_epoch.as_secs() as i64,
        nanos: since_epoch.subsec_nanos() as i32,
    }
}

/// Sync forwarder bridging the crossbeam slot subscription to the async
/// response stream. Runs on a `spawn_blocking` thread: parks on
/// `recv_timeout`, hops each update through a bounded tokio mpsc, and exits
/// when the client goes away, the bridge evicts the subscription, or either
/// shutdown flag is set (checked on every poll timeout, bounding shutdown
/// latency).
fn forward_slot_events(
    subscription: Subscription<BridgeEvent>,
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    names: Vec<String>,
    interslot: bool,
    tx: mpsc::Sender<Result<SubscribeUpdate, Status>>,
) {
    loop {
        match subscription.recv_timeout(FORWARD_POLL) {
            Ok(BridgeEvent::Slot(event)) => {
                if !phase_forwarded(event.phase, interslot) {
                    continue;
                }
                let update = SubscribeUpdate {
                    filters: names.clone(),
                    created_at: Some(now_timestamp()),
                    update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                        slot: event.slot,
                        parent: event.parent,
                        status: phase_status(event.phase).expect("forwarded phase") as i32,
                        dead_error: None,
                    })),
                };
                if tx.blocking_send(Ok(update)).is_err() {
                    return;
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if exit.load(Ordering::Relaxed) || shutdown.load(Ordering::Relaxed) {
                    return;
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                // Evicted for backlog or the bridge is gone: the client
                // deserves to know why the stream ended.
                let _ = tx.blocking_send(Err(Status::resource_exhausted(
                    "subscription evicted: bridge event backlog exceeded",
                )));
                return;
            }
        }
    }
}

/// Accounts-side forwarder: one blocking thread per subscription parking on
/// the accounts-hub receiver. Each net update in a batch is evaluated against
/// every compiled filter and delivered once, tagged with the names of every
/// matching filter (Yellowstone delivery semantics). `data` is copied per
/// delivered update — the protobuf message owns its bytes; the bridge's
/// shared `Arc` copy is never cloned wholesale.
fn forward_account_events(
    subscription: bm_bridge::Subscription<bm_bridge::AccountBatch>,
    exit: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    filters: Vec<AccountFilter>,
    tx: mpsc::Sender<Result<SubscribeUpdate, Status>>,
) {
    loop {
        match subscription.recv_timeout(FORWARD_POLL) {
            Ok(batch) => {
                for update in batch.updates.iter() {
                    let matched: Vec<String> = filters
                        .iter()
                        .filter(|filter| filter.matches(update))
                        .map(|filter| filter.name().to_owned())
                        .collect();
                    if matched.is_empty() {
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
                    if tx.blocking_send(Ok(message)).is_err() {
                        return;
                    }
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if exit.load(Ordering::Relaxed) || shutdown.load(Ordering::Relaxed) {
                    return;
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                let _ = tx.blocking_send(Err(Status::resource_exhausted(
                    "subscription evicted: account batch backlog exceeded",
                )));
                return;
            }
        }
    }
}

#[tonic::async_trait]
impl Geyser for GeyserService {
    type SubscribeStream = ReceiverStream<Result<SubscribeUpdate, Status>>;
    type SubscribeDeshredStream =
        tokio_stream::Iter<std::iter::Empty<Result<SubscribeUpdateDeshred, Status>>>;

    async fn subscribe(
        &self,
        request: Request<tonic::Streaming<SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound.message().await?;
        let Some(first) = first else {
            return Err(Status::cancelled(
                "subscription closed before a SubscribeRequest arrived",
            ));
        };
        let plan = validate(&first)?;
        // Later request messages (filter updates, in-stream pings) are
        // ignored: the plan is fixed at subscription start.
        drop(inbound);

        let (tx, rx) = mpsc::channel(FORWARD_CHANNEL_CAPACITY);
        if plan.serves_slots() {
            let subscription = self.bridge.hub.subscribe_default();
            let exit = Arc::clone(&self.exit);
            let shutdown = Arc::clone(&self.shutdown);
            let names = plan.slot_names.clone();
            let interslot = plan.interslot;
            let tx = tx.clone();
            tokio::task::spawn_blocking(move || {
                forward_slot_events(subscription, exit, shutdown, names, interslot, tx)
            });
        }
        if plan.serves_accounts() {
            // Bounded multi-batch backlog with its own eviction — an account
            // consumer must not be able to squeeze slot-event delivery.
            let subscription = self
                .bridge
                .accounts_hub
                .subscribe(bm_bridge::ACCOUNTS_HUB_CAPACITY);
            let exit = Arc::clone(&self.exit);
            let shutdown = Arc::clone(&self.shutdown);
            let filters = plan.accounts;
            tokio::task::spawn_blocking(move || {
                forward_account_events(subscription, exit, shutdown, filters, tx)
            });
        }
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn subscribe_deshred(
        &self,
        _request: Request<tonic::Streaming<crate::proto::geyser::SubscribeDeshredRequest>>,
    ) -> Result<Response<Self::SubscribeDeshredStream>, Status> {
        Err(Status::unimplemented(DESHRED_NOT_WIRED))
    }

    async fn subscribe_replay_info(
        &self,
        _request: Request<crate::proto::geyser::SubscribeReplayInfoRequest>,
    ) -> Result<Response<crate::proto::geyser::SubscribeReplayInfoResponse>, Status> {
        Err(Status::unimplemented(REPLAY_INFO_NOT_WIRED))
    }

    async fn ping(
        &self,
        request: Request<crate::proto::geyser::PingRequest>,
    ) -> Result<Response<PongResponse>, Status> {
        Ok(Response::new(PongResponse {
            count: request.into_inner().count,
        }))
    }

    async fn get_latest_blockhash(
        &self,
        request: Request<crate::proto::geyser::GetLatestBlockhashRequest>,
    ) -> Result<Response<GetLatestBlockhashResponse>, Status> {
        let bank = self.bank_for(request.into_inner().commitment)?;
        let entry = bank.latest_blockhash();
        Ok(Response::new(GetLatestBlockhashResponse {
            slot: bank.slot(),
            blockhash: bs58::encode(entry.hash).into_string(),
            last_valid_block_height: entry.last_valid_block_height,
        }))
    }

    async fn get_block_height(
        &self,
        request: Request<crate::proto::geyser::GetBlockHeightRequest>,
    ) -> Result<Response<GetBlockHeightResponse>, Status> {
        let bank = self.bank_for(request.into_inner().commitment)?;
        Ok(Response::new(GetBlockHeightResponse {
            block_height: bank.block_height(),
        }))
    }

    async fn get_slot(
        &self,
        request: Request<crate::proto::geyser::GetSlotRequest>,
    ) -> Result<Response<GetSlotResponse>, Status> {
        let slot = self.bank_for(request.into_inner().commitment)?.slot();
        Ok(Response::new(GetSlotResponse { slot }))
    }

    async fn is_blockhash_valid(
        &self,
        request: Request<crate::proto::geyser::IsBlockhashValidRequest>,
    ) -> Result<Response<IsBlockhashValidResponse>, Status> {
        let request = request.into_inner();
        let decoded = bs58::decode(&request.blockhash)
            .into_vec()
            .map_err(|error| {
                Status::invalid_argument(format!("blockhash is not base58: {error}"))
            })?;
        let hash: [u8; 32] = decoded
            .try_into()
            .map_err(|_| Status::invalid_argument("blockhash must decode to 32 bytes"))?;
        let bank = self.bank_for(request.commitment)?;
        let checked_at = bank.slot();
        let valid = bank.is_blockhash_valid(&hash);
        Ok(Response::new(IsBlockhashValidResponse {
            slot: checked_at,
            valid,
        }))
    }

    async fn get_version(
        &self,
        _request: Request<crate::proto::geyser::GetVersionRequest>,
    ) -> Result<Response<GetVersionResponse>, Status> {
        Ok(Response::new(GetVersionResponse {
            version: concat!("bm-stream ", env!("CARGO_PKG_VERSION")).to_string(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::proto::geyser::SubscribeRequestFilterAccounts;
    use crate::proto::geyser::SubscribeRequestFilterSlots;

    fn slots_request(interslot: Option<bool>) -> SubscribeRequest {
        SubscribeRequest {
            slots: HashMap::from([(
                "client-a".to_string(),
                SubscribeRequestFilterSlots {
                    interslot_updates: interslot,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    fn accounts_request(filter: SubscribeRequestFilterAccounts) -> SubscribeRequest {
        SubscribeRequest {
            accounts: HashMap::from([("accts".to_string(), filter)]),
            ..Default::default()
        }
    }

    #[test]
    fn validate_accepts_slots_and_accounts() {
        let plan = validate(&slots_request(Some(true))).expect("slots-only request");
        assert_eq!(plan.slot_names, ["client-a"]);
        assert!(plan.interslot);
        assert!(plan.serves_slots());
        assert!(!plan.serves_accounts());

        let plan = validate(&slots_request(None)).expect("slots-only request");
        assert!(!plan.interslot);

        let plan = validate(&accounts_request(SubscribeRequestFilterAccounts::default()))
            .expect("accounts-only request");
        assert!(!plan.serves_slots());
        assert!(plan.serves_accounts());
        assert_eq!(plan.accounts[0].name(), "accts");

        let mut mixed = slots_request(None);
        mixed.accounts.insert("accts".into(), Default::default());
        let plan = validate(&mixed).expect("mixed request");
        assert!(plan.serves_slots() && plan.serves_accounts());
    }

    #[test]
    fn validate_refuses_unsupported_kinds() {
        let mut unsupported_request = SubscribeRequest {
            slots: HashMap::from([("s".into(), Default::default())]),
            ..Default::default()
        };
        unsupported_request
            .transactions
            .insert("x".into(), Default::default());
        let status = validate(&unsupported_request).expect_err("transactions refused");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("transactions"));

        let mut from_slot = slots_request(None);
        from_slot.from_slot = Some(100);
        let status = validate(&from_slot).expect_err("from_slot refused");
        assert!(status.message().contains("from_slot"));

        let status = validate(&SubscribeRequest::default()).expect_err("empty refused");
        assert!(status.message().contains("only slots and accounts filters"));

        let status = validate(&accounts_request(SubscribeRequestFilterAccounts {
            nonempty_txn_signature: Some(true),
            ..Default::default()
        }))
        .expect("nonempty_txn_signature accepted (matches nothing)");
        assert!(!status.serves_slots());
    }

    #[test]
    fn phase_mapping_covers_the_observed_lifecycle() {
        assert_eq!(
            phase_status(SlotPhase::WindowComplete),
            Some(SlotStatus::SlotCompleted)
        );
        assert_eq!(
            phase_status(SlotPhase::Processed),
            Some(SlotStatus::SlotProcessed)
        );
        assert_eq!(phase_status(SlotPhase::Committed), None);
        assert_eq!(phase_status(SlotPhase::ConfirmedGate), None);
        assert_eq!(
            phase_status(SlotPhase::Confirmed),
            Some(SlotStatus::SlotConfirmed)
        );
        assert_eq!(
            phase_status(SlotPhase::Rooted),
            Some(SlotStatus::SlotFinalized)
        );
    }

    #[test]
    fn default_subscription_forwards_only_cluster_confirmed_and_root() {
        assert!(!phase_forwarded(SlotPhase::WindowComplete, false));
        assert!(!phase_forwarded(SlotPhase::Committed, false));
        assert!(!phase_forwarded(SlotPhase::ConfirmedGate, false));
        assert!(!phase_forwarded(SlotPhase::ConfirmedGate, true));
        assert!(!phase_forwarded(SlotPhase::Committed, true));
        assert!(!phase_forwarded(SlotPhase::Processed, false));
        assert!(phase_forwarded(SlotPhase::Processed, true));
        assert!(phase_forwarded(SlotPhase::Confirmed, false));
        assert!(phase_forwarded(SlotPhase::Rooted, false));
        assert!(phase_forwarded(SlotPhase::WindowComplete, true));
    }

    #[test]
    fn slot_forwarder_reports_bounded_eviction_loudly() {
        let bridge = Bridge::new();
        let subscription = bridge.hub.subscribe(1);
        for slot in [10, 11] {
            bridge
                .hub
                .publish(BridgeEvent::Slot(bm_bridge::SlotEvent::new(
                    slot,
                    SlotPhase::Processed,
                )));
        }
        let (tx, mut rx) = mpsc::channel(2);
        forward_slot_events(
            subscription,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            vec!["test".into()],
            true,
            tx,
        );
        assert!(rx.try_recv().unwrap().is_ok());
        let status = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.message().contains("backlog exceeded"));
    }
}
