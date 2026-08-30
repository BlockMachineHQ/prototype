//! Slot-lifecycle event bus: bounded, sync-only, evict-on-overflow.
//!
//! The substrate publishes at replay cadence; publishing must never block the
//! replay hot path, so each subscriber owns a private bounded channel and a
//! subscriber that is full (or gone) is **evicted** — its sender is dropped
//! and its receiver observes `Disconnected`. This is deliberately stricter
//! than `solana-streamer::EvictingSender` (which drops the oldest *message*
//! and keeps the subscriber; the pinned agave
//! `streamer/src/evicting_sender.rs` prefers newer messages) and matches
//! Yellowstone's own slow-client drops: a too-slow consumer is terminated
//! loudly rather than silently truncated. There is deliberately no slow-path:
//! no unbounded queues, no per-event allocation beyond the channel slot.

use std::sync::Mutex;
use std::time::Duration;

use crossbeam_channel::{Receiver, Sender};

/// Re-exported so plugin crates can match on [`Subscription::recv_timeout`]'s
/// error without a direct crossbeam-channel dependency.
pub use crossbeam_channel::RecvTimeoutError;

use crate::event::BridgeEvent;

/// Default per-subscriber backlog when the caller does not pick one.
///
/// Slot events are small and arrive at slot cadence (a handful per slot), so
/// this is minutes of backlog headroom before eviction.
pub const DEFAULT_CAPACITY: usize = 8192;

/// Broadcast side of the event bus.
///
/// The subscriber registry locks only inside [`BridgeHub::publish`] /
/// [`BridgeHub::subscribe`] at event cadence — the same discipline the metrics
/// registry uses (never a hot-path lock).
#[derive(Debug, Default)]
pub struct BridgeHub {
    subscribers: Mutex<Vec<SubscriberEntry>>,
}

#[derive(Debug)]
struct SubscriberEntry {
    sender: Sender<BridgeEvent>,
}

impl BridgeHub {
    pub fn new() -> Self {
        Self {
            subscribers: Mutex::new(Vec::new()),
        }
    }

    /// Register a subscriber with a private bounded channel of `capacity`
    /// pending events. Panics if `capacity` is zero — capacity is a
    /// programmer-supplied constant, not runtime input.
    pub fn subscribe(&self, capacity: usize) -> Subscription {
        assert!(capacity > 0, "bridge subscription capacity must be > 0");
        let (sender, receiver) = crossbeam_channel::bounded(capacity);
        self.subscribers
            .lock()
            .unwrap()
            .push(SubscriberEntry { sender });
        Subscription { receiver }
    }

    /// Register a subscriber with [`DEFAULT_CAPACITY`] backlog.
    pub fn subscribe_default(&self) -> Subscription {
        self.subscribe(DEFAULT_CAPACITY)
    }

    /// Publish `event` to every live subscriber.
    ///
    /// Non-blocking by construction: a full or disconnected subscriber is
    /// evicted (its receiver observes `Disconnected`) instead of delaying the
    /// publisher.
    pub fn publish(&self, event: BridgeEvent) {
        self.subscribers
            .lock()
            .unwrap()
            .retain(|entry| entry.sender.try_send(event).is_ok());
    }

    /// Current live subscriber count (diagnostics/tests).
    pub fn subscriber_count(&self) -> usize {
        self.subscribers.lock().unwrap().len()
    }
}

/// Receive end handed to a plugin.
///
/// Dropping it is fine — the stale sender is evicted lazily on the next
/// publish. After an eviction (or hub drop) `recv_timeout` returns
/// [`RecvTimeoutError::Disconnected`]; the plugin terminates the client
/// stream on that signal.
#[derive(Debug)]
pub struct Subscription {
    receiver: Receiver<BridgeEvent>,
}

impl Subscription {
    /// Receive the next event, parking up to `timeout`.
    ///
    /// `Err(Timeout)` means keep polling; `Err(Disconnected)` means the
    /// subscription is gone (evicted for backlog, or the bridge shut down).
    pub fn recv_timeout(&self, timeout: Duration) -> Result<BridgeEvent, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::event::{SlotEvent, SlotPhase};

    const TICK: Duration = Duration::from_millis(100);

    #[test]
    fn publish_delivers_to_every_subscriber_in_order() {
        let hub = BridgeHub::new();
        let a = hub.subscribe_default();
        let b = hub.subscribe_default();

        let events = [
            BridgeEvent::Slot(SlotEvent::new(1, SlotPhase::WindowComplete)),
            BridgeEvent::Slot(SlotEvent::with_parent(2, 1, SlotPhase::Committed)),
            BridgeEvent::Slot(SlotEvent::new(2, SlotPhase::Rooted)),
        ];
        for event in events {
            hub.publish(event);
        }

        for sub in [a, b] {
            for expected in events {
                assert_eq!(sub.recv_timeout(TICK), Ok(expected));
            }
            assert_eq!(
                sub.recv_timeout(TICK),
                Err(RecvTimeoutError::Timeout),
                "no extra events"
            );
        }
    }

    #[test]
    fn full_subscriber_is_evicted_without_blocking_the_publisher() {
        let hub = BridgeHub::new();
        let slow = hub.subscribe(1);
        let fast = hub.subscribe_default();

        // Overfill `slow`: first event fills the slot, second must evict
        // rather than block or silently swallow on the fast path.
        hub.publish(BridgeEvent::Slot(SlotEvent::new(
            1,
            SlotPhase::WindowComplete,
        )));
        hub.publish(BridgeEvent::Slot(SlotEvent::new(2, SlotPhase::Committed)));

        assert_eq!(
            slow.recv_timeout(TICK).unwrap(),
            BridgeEvent::Slot(SlotEvent::new(1, SlotPhase::WindowComplete))
        );
        assert_eq!(
            slow.recv_timeout(TICK),
            Err(RecvTimeoutError::Disconnected),
            "evicted subscriber observes disconnect"
        );
        assert_eq!(
            hub.subscriber_count(),
            1,
            "only the live subscriber remains"
        );

        // The publisher kept delivering everything to the healthy subscriber.
        assert_eq!(
            fast.recv_timeout(TICK),
            Ok(BridgeEvent::Slot(SlotEvent::new(
                1,
                SlotPhase::WindowComplete
            )))
        );
        assert_eq!(
            fast.recv_timeout(TICK),
            Ok(BridgeEvent::Slot(SlotEvent::new(2, SlotPhase::Committed)))
        );
        // Further publishes still work and do not regress.
        hub.publish(BridgeEvent::Slot(SlotEvent::new(3, SlotPhase::Rooted)));
        assert_eq!(
            fast.recv_timeout(TICK),
            Ok(BridgeEvent::Slot(SlotEvent::new(3, SlotPhase::Rooted)))
        );
    }

    #[test]
    fn dropped_subscription_is_swept_on_next_publish() {
        let hub = BridgeHub::new();
        {
            let _gone = hub.subscribe_default();
        }
        assert_eq!(hub.subscriber_count(), 1, "sweep is lazy");
        hub.publish(BridgeEvent::Slot(SlotEvent::new(1, SlotPhase::Committed)));
        assert_eq!(hub.subscriber_count(), 0);
    }

    #[test]
    #[should_panic(expected = "capacity must be > 0")]
    fn zero_capacity_fails_loud() {
        BridgeHub::new().subscribe(0);
    }
}
