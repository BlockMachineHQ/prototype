use std::collections::HashSet;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use solana_pubkey::Pubkey;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};

use crate::pb;

/// A connected subscriber: its filter + the sending half of its bounded queue.
/// `pending_dropped` is mutated only by the pump thread; it is atomic so
/// `Subscriber` stays `Sync` inside the shared registry (tonic reads `tx`/`dead`
/// concurrently). `dead` flips when the client disconnects (queue closed).
pub(crate) struct Subscriber {
    pub(crate) filter: Filter,
    pub(crate) tx: mpsc::Sender<pb::Update>,
    pub(crate) pending_dropped: AtomicU64,
    pub(crate) dead: AtomicBool,
}

pub(crate) struct Filter {
    owners: HashSet<Pubkey>,   // empty = all owners
    accounts: HashSet<Pubkey>, // empty = all accounts
    pub(crate) from_slot: u64,
    // v1 emits only CONFIRMED; kept for the ROOTED fast-follow.
    _min_commitment: i32,
}

impl Filter {
    fn from_request(req: &pb::SubscribeRequest) -> Result<Self, Status> {
        Ok(Self {
            owners: parse_keys(&req.owners)?,
            accounts: parse_keys(&req.accounts)?,
            from_slot: req.from_slot,
            _min_commitment: req.min_commitment,
        })
    }

    /// Union semantics (how geyser subscribers reason): with any filter set,
    /// include the update if its pubkey is explicitly requested OR its owner is.
    /// Empty owners+accounts = subscribe to everything.
    pub(crate) fn wants(&self, pubkey: &Pubkey, owner: &Pubkey) -> bool {
        if self.owners.is_empty() && self.accounts.is_empty() {
            return true;
        }
        self.accounts.contains(pubkey) || self.owners.contains(owner)
    }
}

fn parse_keys(raw: &[Vec<u8>]) -> Result<HashSet<Pubkey>, Status> {
    let mut set = HashSet::with_capacity(raw.len());
    for k in raw {
        let key = Pubkey::try_from(k.as_slice())
            .map_err(|_| Status::invalid_argument("owners/accounts must be 32-byte keys"))?;
        set.insert(key);
    }
    Ok(set)
}

/// Shared subscriber list. The pump snapshots it (cheap Arc clones) and fans out
/// without holding the lock, so a long fan-out never blocks a new `Subscribe`.
#[derive(Clone, Default)]
pub(crate) struct Registry {
    inner: Arc<Mutex<Vec<Arc<Subscriber>>>>,
}

impl Registry {
    fn add(&self, s: Arc<Subscriber>) {
        self.inner.lock().unwrap().push(s);
    }

    pub(crate) fn snapshot(&self) -> Vec<Arc<Subscriber>> {
        self.inner.lock().unwrap().clone()
    }

    pub(crate) fn prune_dead(&self) {
        self.inner
            .lock()
            .unwrap()
            .retain(|s| !s.dead.load(Ordering::Relaxed));
    }
}

pub(crate) struct AccountStreamSvc {
    pub(crate) registry: Registry,
    pub(crate) subscriber_queue_cap: usize,
}

type UpdateStream = Pin<Box<dyn Stream<Item = Result<pb::Update, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl pb::account_stream_server::AccountStream for AccountStreamSvc {
    type SubscribeAccountsStream = UpdateStream;

    async fn subscribe_accounts(
        &self,
        request: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeAccountsStream>, Status> {
        let req = request.into_inner();
        let filter = Filter::from_request(&req)?;
        // Per-subscriber bounded queue: a slow customer overflows this, never the
        // feed. Overflow becomes a `Lag` marker on this stream only.
        let (tx, rx) = mpsc::channel::<pb::Update>(self.subscriber_queue_cap);
        self.registry.add(Arc::new(Subscriber {
            filter,
            tx,
            pending_dropped: AtomicU64::new(0),
            dead: AtomicBool::new(false),
        }));
        let out: UpdateStream = Box::pin(ReceiverStream::new(rx).map(Ok::<pb::Update, Status>));
        Ok(Response::new(out))
    }
}
