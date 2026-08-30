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
//! Publisher state: the surfaces are complete and tested, but the substrate
//! has no observer hooks yet — nothing in `lib/replay` feeds a [`Bridge`], so
//! in production the hub stays quiet until that (hot-path) wiring lands.
//! `bin/bm` does not spawn the plugins yet either.

pub mod event;
pub mod hub;
pub mod view;

pub use crate::event::{BridgeEvent, SlotEvent, SlotPhase};
pub use crate::hub::{BridgeHub, RecvTimeoutError, Subscription};
pub use crate::view::{BlockhashEntry, BridgeView};

use std::sync::Arc;

/// The bridge handle shared with the plugins.
///
/// One `Arc<Bridge>` is the single object handed to plugin `spawn` calls.
/// Cheap to share: the hub registry locks only at event cadence and the view
/// is atomic state written once per slot.
#[derive(Debug, Default)]
pub struct Bridge {
    /// Slot-lifecycle event bus (subscribe/publish).
    pub hub: BridgeHub,
    /// Lock-free query snapshot for unary reads.
    pub view: BridgeView,
}

impl Bridge {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            hub: BridgeHub::new(),
            view: BridgeView::new(),
        })
    }
}
