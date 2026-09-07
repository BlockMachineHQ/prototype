//! Sync-only bridge between the bm replayer substrate and the API plugins
//! (`fanout/rpc`, `fanout/stream`).
//!
//! The bridge is the single wire-in point promised by the plugin scaffolds: a
//! [`Bridge`] bundles the two surfaces the plugins consume —
//!
//! - an **event bus** ([`hub`]): the substrate publishes slot-lifecycle
//!   events ([`event`]) at replay cadence; each subscriber receives them on a
//!   private bounded crossbeam channel. Committed-account update batches
//!   ([`account_batch`]) run on a second hub with their own backlog.
//! - **immutable bank pins** ([`bank`]): accounts, context, height and recency
//!   come from one explicitly published commitment bank per request. A short
//!   bridge-owned lock clones the pin; no lock is held across account reads.
//!
//! Containment contract: this crate is substrate-side and threads-only — no
//! tokio, no tonic, no prost types. Plugin code (which owns private async
//! runtimes) must never call the substrate's sync helpers or take substrate
//! locks; it interacts with the bridge only through [`Arc<Bridge>`] reads and
//! crossbeam channel ends. Event and view types are deliberately bm-neutral;
//! mapping to wire vocabularies (e.g. Yellowstone `SlotStatus`) lives in the
//! plugins. In particular bm's 52% duplicate-confirmation gate is **not**
//! Solana's `confirmed` commitment, and [`SlotPhase::ConfirmedGate`] names the
//! bm gate, not cluster confirmation.
//!
//! Legacy watermarks ([`view`]) and [`AccountReader`] are retained for existing
//! substrate callers, not unary serving. Actual replay publication must use
//! [`Bridge::publish_bank`]; missing banks fail closed. `ADAPTER.md` names the
//! startup, selection, confirmed/root and strict-capture producer hooks.

pub mod account_batch;
pub mod accounts;
pub mod bank;
pub mod event;
pub mod hub;
pub mod view;

pub use crate::account_batch::{AccountBatch, AccountUpdate};
pub use crate::accounts::{AccountReadError, AccountReader, BridgeAccount};
pub use crate::bank::{
    BankAccountReader, BankBlockhash, BankCapture, BankError, BankIdentity, BankSelection,
    BankSnapshot, BankTransition, Commitment,
};
pub use crate::event::{BridgeEvent, SlotEvent, SlotPhase};
pub use crate::hub::{BridgeHub, RecvTimeoutError, Subscription};
pub use crate::view::{BlockhashEntry, BridgeView};

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-subscriber backlog for account batches on [`Bridge::accounts_hub`].
///
/// One batch carries a whole slot's net account delta (mainnet: thousands of
/// updates, potentially megabytes), unlike the tiny slot-lifecycle events on
/// [`Bridge::hub`]. A bounded backlog of 64 batches keeps a slow consumer's
/// worst-case retained memory in the hundreds of megabytes while still
/// allowing minutes of catch-up before the loud eviction.
pub const ACCOUNTS_HUB_CAPACITY: usize = 64;

/// The bridge handle shared with the plugins.
///
/// One `Arc<Bridge>` is the single object handed to plugin `spawn` calls.
/// Cheap to share: bank selection and hub registries use bridge-owned locks,
/// never held by a request during account access or serialization.
#[derive(Default)]
pub struct Bridge {
    /// Slot-lifecycle event bus (subscribe/publish).
    pub hub: BridgeHub<BridgeEvent>,
    /// Committed-account update batches (subscribe/publish). Separate hub so
    /// batch backlogs and slot-event backlogs evict independently.
    pub accounts_hub: BridgeHub<AccountBatch>,
    /// Legacy substrate diagnostics. NOT a coherent unary query source.
    pub view: BridgeView,
    banks: Mutex<bank::PublishedBanks>,
    /// Global monotone sequence stamped onto published account updates.
    /// Yellowstone's write_version is agave's per-account storage version;
    /// bm does not track one, so this is a bridge-assigned global sequence —
    /// consistent across every subscriber, but not comparable to agave's.
    write_version: AtomicU64,
    /// Committed-account source, installed once at startup (`OnceLock` so the
    /// `Default` derive stays available for tests, which simply leave it
    /// unset and read `None`).
    accounts: OnceLock<Arc<dyn AccountReader>>,
}

impl std::fmt::Debug for Bridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bridge")
            .field("hub", &self.hub)
            .field("accounts_hub", &self.accounts_hub)
            .field("view", &self.view)
            .field(
                "accounts",
                &self.accounts.get().is_some().then_some("installed"),
            )
            .finish()
    }
}

impl Bridge {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            hub: BridgeHub::new(),
            accounts_hub: BridgeHub::new(),
            view: BridgeView::new(),
            banks: Mutex::default(),
            write_version: AtomicU64::new(0),
            accounts: OnceLock::new(),
        })
    }

    /// Publish one rooted slot's net account delta: stamp each update with
    /// the next global write versions, then broadcast to the accounts hub.
    /// Empty deltas publish nothing (nothing changed; mirrors Yellowstone
    /// emitting no updates for a store that wrote nothing).
    ///
    /// Feed-side callers gate on `accounts_hub.subscriber_count() > 0` before
    /// building the delta; this method itself stays unconditional so tests
    /// and future callers cannot forget the publish step.
    pub fn publish_account_updates(&self, slot: u64, updates: &mut [AccountUpdate]) {
        if updates.is_empty() {
            return;
        }
        let base = self
            .write_version
            .fetch_add(updates.len() as u64, Ordering::Relaxed);
        for (index, update) in updates.iter_mut().enumerate() {
            update.write_version = base + index as u64;
        }
        self.accounts_hub.publish(AccountBatch {
            slot,
            updates: Arc::from(updates.to_vec().into_boxed_slice()),
        });
    }

    /// Legacy substrate wiring, NOT used by RPC/stream commitment queries.
    /// Install the committed-account reader. Startup wiring: the first install
    /// wins and later attempts fail loudly rather than silently swapping the
    /// query surface under live plugins.
    pub fn install_accounts(
        &self,
        reader: Arc<dyn AccountReader>,
    ) -> Result<(), Arc<dyn AccountReader>> {
        self.accounts.set(reader)
    }

    /// Legacy mutable read; never pair this with a commitment context.
    /// The account at `pubkey`: `Ok(None)` when absent, deleted,
    /// or (fail-closed) no reader installed; `Err` when the installed
    /// reader's store read failed — surfaced by the query surface rather
    /// than conflated with absence.
    pub fn account(&self, pubkey: &[u8; 32]) -> Result<Option<BridgeAccount>, AccountReadError> {
        match self.accounts.get() {
            Some(reader) => reader.get(pubkey),
            None => Ok(None),
        }
    }
}
