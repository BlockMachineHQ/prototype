//! Sync-only bridge between the bm replayer substrate and the API plugins
//! (`fanout/rpc`, `fanout/stream`).
//!
//! The bridge is the single wire-in point promised by the plugin scaffolds: a
//! [`Bridge`] bundles the two surfaces the plugins consume —
//!
//! - an **event bus** ([`hub`]): the substrate publishes slot-lifecycle
//!   events ([`event`]) at replay cadence; each subscriber receives them on a
//!   private bounded crossbeam channel.
//! - a **query view** ([`view`]): lock-free snapshot state (slots, block
//!   height, latest/recent blockhashes) written by the substrate at slot
//!   cadence and read by plugins without taking any substrate lock.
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
//! Publisher state: wired end to end. The replay feed
//! (`lib/replay/src/feed.rs`) publishes slot-lifecycle events and the view at
//! commit cadence, `bin/bm`'s gossip vote listener publishes `ConfirmedGate`
//! latches off the fork-choice gate, and `bin/bm` seeds the view from the
//! driver at startup, installs the committed-account reader, and spawns both
//! API plugins (`--rpc-bind` / `--stream-bind`, opt-in).

pub mod accounts;
pub mod event;
pub mod hub;
pub mod view;

pub use crate::accounts::{AccountReadError, AccountReader, BridgeAccount};
pub use crate::event::{BridgeEvent, SlotEvent, SlotPhase};
pub use crate::hub::{BridgeHub, RecvTimeoutError, Subscription};
pub use crate::view::{BlockhashEntry, BridgeView};

use std::sync::Arc;
use std::sync::OnceLock;

/// The bridge handle shared with the plugins.
///
/// One `Arc<Bridge>` is the single object handed to plugin `spawn` calls.
/// Cheap to share: the hub registry locks only at event cadence and the view
/// is atomic state written once per slot.
#[derive(Default)]
pub struct Bridge {
    /// Slot-lifecycle event bus (subscribe/publish).
    pub hub: BridgeHub,
    /// Lock-free query snapshot for unary reads.
    pub view: BridgeView,
    /// Committed-account source, installed once at startup (`OnceLock` so the
    /// `Default` derive stays available for tests, which simply leave it
    /// unset and read `None`).
    accounts: OnceLock<Arc<dyn AccountReader>>,
}

impl std::fmt::Debug for Bridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bridge")
            .field("hub", &self.hub)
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
            view: BridgeView::new(),
            accounts: OnceLock::new(),
        })
    }

    /// Install the committed-account reader. Startup wiring: the first install
    /// wins and later attempts fail loudly rather than silently swapping the
    /// query surface under live plugins.
    pub fn install_accounts(
        &self,
        reader: Arc<dyn AccountReader>,
    ) -> Result<(), Arc<dyn AccountReader>> {
        self.accounts.set(reader)
    }

    /// The committed account at `pubkey`: `Ok(None)` when absent, deleted,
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
