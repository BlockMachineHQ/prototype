//! bm-neutral replayer event vocabulary.
//!
//! These are the slot-lifecycle events the substrate emits around the replay
//! commit sequence (`lib/replay/src/feed.rs`). Committed-account updates have
//! their own event type and hub ([`crate::account_batch`],
//! [`crate::Bridge::accounts_hub`]); richer updates (transactions, blocks,
//! entries) still require replay recording/retention that bm deliberately
//! does not have and stay out until a data source exists. Wire-vocabulary
//! mapping (Yellowstone `SlotStatus`, JSON-RPC notifications) is the plugins'
//! job.

use std::fmt;

/// Observed lifecycle phase of a slot on bm's side of the bridge.
///
/// Neutral names describe what bm actually observed; the stream plugin maps
/// them to Yellowstone statuses as:
///
/// | bm phase | Yellowstone `SlotStatus` |
/// |---|---|
/// | [`WindowComplete`] | `SLOT_COMPLETED` |
/// | [`Processed`] | `SLOT_PROCESSED` |
/// | [`Committed`] / [`ConfirmedGate`] | not forwarded |
/// | [`Confirmed`] | `SLOT_CONFIRMED` |
/// | [`Rooted`] | `SLOT_FINALIZED` |
///
/// [`ConfirmedGate`] is bm's local 52% duplicate-confirmation gate, which is
/// explicitly **not** Solana's `confirmed` commitment (see `CLAUDE.md`).
/// [`Confirmed`] is a cluster-confirmation notification, separate from the
/// actual served-bank pointer. It does not assert that the slot-keyed frozen
/// bank's hash equals the attested hash. Bank-transition capture observes
/// `Bridge::publish_bank`, never lifecycle notifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotPhase {
    /// The shred window completed the slot's FEC sets (decode-complete).
    WindowComplete,
    /// bm replayed the slot and advanced its committed frontier.
    Committed,
    /// The actual selected processed bank changed. Emitted by `publish_bank`,
    /// including same-slot hash replacements and returns to an earlier bank.
    Processed,
    /// The slot cleared bm's 52% duplicate-confirmation gate.
    ConfirmedGate,
    /// The slot optimistically confirmed by exact bank hash: >2/3 of epoch
    /// stake attested `(slot, hash)` directly (agave `confirmed`).
    Confirmed,
    /// The slot became bm's root (all its descendants' commits imply it).
    Rooted,
}

/// A slot-lifecycle event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SlotEvent {
    pub slot: u64,
    /// Parent slot when bm knows it from the completed data set.
    pub parent: Option<u64>,
    pub phase: SlotPhase,
}

impl SlotEvent {
    pub fn new(slot: u64, phase: SlotPhase) -> Self {
        Self {
            slot,
            parent: None,
            phase,
        }
    }

    pub fn with_parent(slot: u64, parent: u64, phase: SlotPhase) -> Self {
        Self {
            slot,
            parent: Some(parent),
            phase,
        }
    }
}

/// Everything the bridge can broadcast today.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BridgeEvent {
    /// Slot lifecycle phase change.
    Slot(SlotEvent),
}

impl fmt::Display for SlotPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SlotPhase::WindowComplete => "window-complete",
            SlotPhase::Committed => "committed",
            SlotPhase::Processed => "processed",
            SlotPhase::ConfirmedGate => "confirmed-gate",
            SlotPhase::Confirmed => "confirmed",
            SlotPhase::Rooted => "rooted",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_event_constructors() {
        let bare = SlotEvent::new(7, SlotPhase::Committed);
        assert_eq!(bare.slot, 7);
        assert_eq!(bare.parent, None);

        let parented = SlotEvent::with_parent(8, 7, SlotPhase::Rooted);
        assert_eq!(parented.parent, Some(7));
    }

    #[test]
    fn phase_display_is_neutral() {
        assert_eq!(SlotPhase::WindowComplete.to_string(), "window-complete");
        assert_eq!(SlotPhase::ConfirmedGate.to_string(), "confirmed-gate");
    }
}
