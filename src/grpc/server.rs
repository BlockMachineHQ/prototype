//! `GeyserService` — Yellowstone-compatible gRPC implementation.
//!
//! v0 surface (per docs/stages.md MS6 row):
//!   * `Subscribe` streams account + slot updates with account/owner filters,
//!   * `Ping`, `GetVersion`, `GetSlot`, `SubscribeReplayInfo` work,
//!   * `SubscribeDeshred`, `GetBlockHeight`, `GetLatestBlockhash`,
//!     `IsBlockhashValid` return `Unimplemented`.
//!
//! Filter scope (intentional v0 minimum):
//!   * account-pubkey list and owner list — both unioned within a named filter,
//!   * `nonempty_txn_signature` honored,
//!   * `datasize` / `memcmp` / `lamports` / `token_account_state` deferred —
//!     gate is "see real account updates," not "feature-complete filter set".
//!
//! Subscription lifecycle:
//!   * client opens a streaming `Subscribe` and sends one [`SubscribeRequest`]
//!     to declare filters,
//!   * server compiles filters once and forwards bus updates that match,
//!   * subsequent client messages are drained but ignored — live filter
//!     updates and in-stream pings are MS6.next.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::SystemTime;

use futures_core::Stream;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use super::pb::geyser::{
    GetBlockHeightRequest, GetBlockHeightResponse, GetLatestBlockhashRequest,
    GetLatestBlockhashResponse, GetSlotRequest, GetSlotResponse, GetVersionRequest,
    GetVersionResponse, IsBlockhashValidRequest, IsBlockhashValidResponse, PingRequest,
    PongResponse, SlotStatus, SubscribeDeshredRequest, SubscribeReplayInfoRequest,
    SubscribeReplayInfoResponse, SubscribeRequest, SubscribeRequestFilterAccounts,
    SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo, SubscribeUpdateDeshred,
    SubscribeUpdateSlot, geyser_server::Geyser, subscribe_update::UpdateOneof,
};
use crate::geyser::{Update, UpdateBus};
use crate::replay::ReplayDriver;

const SUBSCRIBE_CHANNEL_CAPACITY: usize = 1024;
const VERSION: &str = concat!("blockmachine ", env!("CARGO_PKG_VERSION"));

pub struct GeyserService {
    bus: UpdateBus,
    driver: Option<Arc<ReplayDriver>>,
    snapshot_slot: u64,
}

impl GeyserService {
    pub fn new(
        bus: UpdateBus,
        driver: Option<Arc<ReplayDriver>>,
        snapshot_slot: u64,
    ) -> Self {
        Self { bus, driver, snapshot_slot }
    }

    fn current_slot(&self) -> u64 {
        match &self.driver {
            Some(d) => d.current_slot(),
            None => self.snapshot_slot,
        }
    }
}

#[tonic::async_trait]
impl Geyser for GeyserService {
    type SubscribeStream =
        Pin<Box<dyn Stream<Item = Result<SubscribeUpdate, Status>> + Send + 'static>>;

    async fn subscribe(
        &self,
        request: Request<Streaming<SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let mut requests = request.into_inner();
        let initial = requests
            .message()
            .await
            .map_err(|e| Status::internal(format!("read first SubscribeRequest: {e}")))?
            .ok_or_else(|| {
                Status::invalid_argument("client closed stream before sending SubscribeRequest")
            })?;

        let filter = SubscribeFilter::compile(&initial)?;
        let mut bus_rx = self.bus.subscribe();
        let (tx, rx) = mpsc::channel::<Result<SubscribeUpdate, Status>>(SUBSCRIBE_CHANNEL_CAPACITY);

        // Forwarder: bus -> client.
        let forwarder_tx = tx.clone();
        tokio::spawn(async move {
            loop {
                match bus_rx.recv().await {
                    Ok(update) => {
                        if let Some(out) = filter.apply(&update) {
                            if forwarder_tx.send(Ok(out)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(RecvError::Closed) => break,
                    Err(RecvError::Lagged(n)) => {
                        let _ = forwarder_tx
                            .send(Err(Status::data_loss(format!(
                                "subscriber lagged, {n} updates dropped — increase bus capacity \
                                 or filter more aggressively"
                            ))))
                            .await;
                        break;
                    }
                }
            }
        });

        // Drain task: keep reading client messages so the request stream
        // doesn't backpressure. v0 ignores in-stream filter updates and pings
        // — clients that need ping should call the dedicated unary RPC.
        tokio::spawn(async move {
            while let Ok(Some(_)) = requests.message().await {}
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    type SubscribeDeshredStream =
        Pin<Box<dyn Stream<Item = Result<SubscribeUpdateDeshred, Status>> + Send + 'static>>;

    async fn subscribe_deshred(
        &self,
        _request: Request<Streaming<SubscribeDeshredRequest>>,
    ) -> Result<Response<Self::SubscribeDeshredStream>, Status> {
        Err(Status::unimplemented(
            "SubscribeDeshred is deferred to MS6.next; the deshred stream needs the v0 sanitize \
             path to expose pre-execution txs to the bus first",
        ))
    }

    async fn subscribe_replay_info(
        &self,
        _request: Request<SubscribeReplayInfoRequest>,
    ) -> Result<Response<SubscribeReplayInfoResponse>, Status> {
        Ok(Response::new(SubscribeReplayInfoResponse {
            first_available: Some(self.snapshot_slot),
        }))
    }

    async fn ping(
        &self,
        request: Request<PingRequest>,
    ) -> Result<Response<PongResponse>, Status> {
        let count = request.into_inner().count;
        Ok(Response::new(PongResponse { count }))
    }

    async fn get_latest_blockhash(
        &self,
        _request: Request<GetLatestBlockhashRequest>,
    ) -> Result<Response<GetLatestBlockhashResponse>, Status> {
        Err(Status::unimplemented(
            "GetLatestBlockhash needs a recent-blockhash tracker (MS6.next); v0 doesn't keep one",
        ))
    }

    async fn get_block_height(
        &self,
        _request: Request<GetBlockHeightRequest>,
    ) -> Result<Response<GetBlockHeightResponse>, Status> {
        Err(Status::unimplemented(
            "GetBlockHeight is distinct from slot and not tracked in v0",
        ))
    }

    async fn get_slot(
        &self,
        _request: Request<GetSlotRequest>,
    ) -> Result<Response<GetSlotResponse>, Status> {
        Ok(Response::new(GetSlotResponse {
            slot: self.current_slot(),
        }))
    }

    async fn is_blockhash_valid(
        &self,
        _request: Request<IsBlockhashValidRequest>,
    ) -> Result<Response<IsBlockhashValidResponse>, Status> {
        Err(Status::unimplemented(
            "IsBlockhashValid needs a blockhash tracker (MS6.next)",
        ))
    }

    async fn get_version(
        &self,
        _request: Request<GetVersionRequest>,
    ) -> Result<Response<GetVersionResponse>, Status> {
        Ok(Response::new(GetVersionResponse {
            version: VERSION.to_string(),
        }))
    }
}

/// Compiled view of a [`SubscribeRequest`]. Each named filter contributes one
/// [`AccountFilter`] / [`SlotFilter`]; we tag matching updates with every
/// filter name that matched so clients can demux the stream.
struct SubscribeFilter {
    accounts: Vec<AccountFilter>,
    slots: Vec<SlotFilter>,
}

struct AccountFilter {
    name: String,
    by_pubkey: HashSet<[u8; 32]>,
    by_owner: HashSet<[u8; 32]>,
    /// All-empty pubkey + owner lists in a Yellowstone filter mean "match
    /// every account," which is an easy way for a curious client to inspect
    /// every account write. We honor it explicitly.
    match_all: bool,
    require_txn_signature: bool,
}

struct SlotFilter {
    name: String,
}

impl SubscribeFilter {
    fn compile(req: &SubscribeRequest) -> Result<Self, Status> {
        let mut accounts = Vec::with_capacity(req.accounts.len());
        for (name, raw) in &req.accounts {
            accounts.push(compile_account_filter(name.clone(), raw)?);
        }

        let slots: Vec<SlotFilter> = req
            .slots
            .keys()
            .map(|name| SlotFilter { name: name.clone() })
            .collect();

        let asked_for_unsupported = !req.transactions.is_empty()
            || !req.blocks.is_empty()
            || !req.blocks_meta.is_empty()
            || !req.entry.is_empty()
            || !req.transactions_status.is_empty();

        if asked_for_unsupported {
            tracing::warn!(
                txs = req.transactions.len(),
                tx_status = req.transactions_status.len(),
                blocks = req.blocks.len(),
                blocks_meta = req.blocks_meta.len(),
                entries = req.entry.len(),
                "subscribe: client asked for tx/block streams — deferred to MS6.next; \
                 account + slot filters still applied",
            );
        }

        let _ = asked_for_unsupported;
        Ok(Self { accounts, slots })
    }

    fn apply(&self, update: &Update) -> Option<SubscribeUpdate> {
        let now = ts_now();
        match update {
            Update::Account(acct) => {
                let mut hits: Vec<String> = Vec::new();
                for f in &self.accounts {
                    if f.require_txn_signature && acct.txn_signature.is_none() {
                        continue;
                    }
                    if f.match_all
                        || f.by_pubkey.contains(&acct.pubkey)
                        || f.by_owner.contains(&acct.owner)
                    {
                        hits.push(f.name.clone());
                    }
                }
                if hits.is_empty() {
                    return None;
                }
                Some(SubscribeUpdate {
                    filters: hits,
                    update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
                        account: Some(SubscribeUpdateAccountInfo {
                            pubkey: acct.pubkey.to_vec(),
                            lamports: acct.lamports,
                            owner: acct.owner.to_vec(),
                            executable: acct.executable,
                            rent_epoch: acct.rent_epoch,
                            data: acct.data.to_vec(),
                            write_version: acct.write_version,
                            txn_signature: acct.txn_signature.map(|s| s.to_vec()),
                        }),
                        slot: acct.slot,
                        is_startup: acct.is_startup,
                    })),
                    created_at: Some(now),
                })
            }
            Update::Slot(s) => {
                if self.slots.is_empty() {
                    return None;
                }
                let names = self.slots.iter().map(|f| f.name.clone()).collect();
                Some(SubscribeUpdate {
                    filters: names,
                    update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
                        slot: s.slot,
                        parent: s.parent,
                        status: SlotStatus::SlotProcessed as i32,
                        dead_error: None,
                    })),
                    created_at: Some(now),
                })
            }
            Update::EndOfSnapshotRestore => None,
        }
    }
}

fn compile_account_filter(
    name: String,
    raw: &SubscribeRequestFilterAccounts,
) -> Result<AccountFilter, Status> {
    let by_pubkey = parse_pubkey_set(&raw.account)
        .map_err(|e| Status::invalid_argument(format!("filter {name:?}: account: {e}")))?;
    let by_owner = parse_pubkey_set(&raw.owner)
        .map_err(|e| Status::invalid_argument(format!("filter {name:?}: owner: {e}")))?;
    let match_all = by_pubkey.is_empty() && by_owner.is_empty();

    if !raw.filters.is_empty() {
        tracing::warn!(
            filter = name,
            count = raw.filters.len(),
            "subscribe: datasize/memcmp/lamports/token_account_state filters deferred to \
             MS6.next; ignoring",
        );
    }

    Ok(AccountFilter {
        name,
        by_pubkey,
        by_owner,
        match_all,
        require_txn_signature: raw.nonempty_txn_signature.unwrap_or(false),
    })
}

fn parse_pubkey_set(items: &[String]) -> Result<HashSet<[u8; 32]>, String> {
    let mut out = HashSet::with_capacity(items.len());
    for s in items {
        let bytes = bs58::decode(s)
            .into_vec()
            .map_err(|e| format!("invalid base58 {s:?}: {e}"))?;
        if bytes.len() != 32 {
            return Err(format!(
                "expected 32-byte pubkey, got {} bytes for {s:?}",
                bytes.len()
            ));
        }
        let mut arr = [0u8; 32];
        arr.copy_from_slice(&bytes);
        out.insert(arr);
    }
    Ok(out)
}

fn ts_now() -> prost_types::Timestamp {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

