//! Bounded sync-only event bus: evict-on-overflow.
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
//!
//! Generic over the event type so the small slot-lifecycle events and the
//! large `Arc`-backed account batches can run on independent hubs with
//! independent backlog capacities (an account batch must not be able to
//! squeeze a slot-event backlog, and vice versa).

use std::sync::Mutex;
use std::time::Duration;

use crossbeam_channel::{Receiver, Sender, TrySendError};

/// Re-exported so plugin crates can match on [`Subscription::recv_timeout`]'s
/// error without a direct crossbeam-channel dependency.
pub use crossbeam_channel::RecvTimeoutError;

/// Default per-subscriber backlog for slot-lifecycle events.
///
/// Slot events are small and arrive at slot cadence (a handful per slot), so
/// this is minutes of backlog headroom before eviction.
pub const DEFAULT_CAPACITY: usize = 8192;

/// Broadcast side of the event bus.
///
/// The subscriber registry locks only inside [`BridgeHub::publish`] /
/// [`BridgeHub::subscribe`] at event cadence — the same discipline the metrics
/// registry uses (never a hot-path lock).
#[derive(Debug)]
pub struct BridgeHub<T> {
    subscribers: Mutex<Vec<SubscriberEntry<T>>>,
    /// Metric `hub` label; production hubs are labeled by [`crate::Bridge::new`].
    label: &'static str,
    _event: std::marker::PhantomData<T>,
}

/// Unconditional so `Bridge`'s `Default` derive stays bound-free (tests use
/// it with unset optional wiring).
impl<T> Default for BridgeHub<T> {
    fn default() -> Self {
        Self::labeled(crate::metrics::hub::UNLABELED)
    }
}

#[derive(Debug)]
struct SubscriberEntry<T> {
    sender: Sender<T>,
}

impl<T> BridgeHub<T> {
    /// Construct a hub whose metric emissions carry `label` as the `hub`
    /// label (`slots` / `accounts` from [`crate::metrics::hub`]). Unbounded
    /// over `T`: construction never moves an event.
    pub fn labeled(label: &'static str) -> Self {
        Self {
            subscribers: Mutex::new(Vec::new()),
            label,
            _event: std::marker::PhantomData,
        }
    }
}

impl<T: Send + Clone> BridgeHub<T> {
    pub fn new() -> Self {
        Self::labeled(crate::metrics::hub::UNLABELED)
    }

    /// Register a subscriber with a private bounded channel of `capacity`
    /// pending events. Panics if `capacity` is zero — capacity is a
    /// programmer-supplied constant, not runtime input.
    pub fn subscribe(&self, capacity: usize) -> Subscription<T> {
        assert!(capacity > 0, "bridge subscription capacity must be > 0");
        let (sender, receiver) = crossbeam_channel::bounded(capacity);
        let count = {
            let mut subscribers = self.subscribers.lock().unwrap();
            subscribers.push(SubscriberEntry { sender });
            subscribers.len()
        };
        ::metrics::gauge!(crate::metrics::HUB_SUBSCRIBERS, "hub" => self.label).set(count as f64);
        Subscription { receiver }
    }

    /// Register a subscriber with [`DEFAULT_CAPACITY`] backlog.
    pub fn subscribe_default(&self) -> Subscription<T> {
        self.subscribe(DEFAULT_CAPACITY)
    }

    /// Publish `event` to every live subscriber.
    ///
    /// Non-blocking by construction: a full or disconnected subscriber is
    /// evicted (its receiver observes `Disconnected`) instead of delaying the
    /// publisher. Emits at publish cadence (slot cadence), never per
    /// subscriber — the registry-Mutex invariant holds.
    pub fn publish(&self, event: T) {
        ::metrics::counter!(crate::metrics::HUB_PUBLISHES, "hub" => self.label).increment(1);
        let mut retained = 0usize;
        let mut evicted_backlog = 0u64;
        let mut evicted_gone = 0u64;
        self.subscribers.lock().unwrap().retain(|entry| {
            match entry.sender.try_send(event.clone()) {
                Ok(()) => {
                    retained += 1;
                    true
                }
                Err(TrySendError::Full(_)) => {
                    evicted_backlog += 1;
                    false
                }
                Err(TrySendError::Disconnected(_)) => {
                    evicted_gone += 1;
                    false
                }
            }
        });
        ::metrics::gauge!(crate::metrics::HUB_SUBSCRIBERS, "hub" => self.label)
            .set(retained as f64);
        if evicted_backlog > 0 {
            ::metrics::counter!(
                crate::metrics::HUB_EVICTIONS,
                "hub" => self.label,
                "reason" => "backlog",
            )
            .increment(evicted_backlog);
        }
        if evicted_gone > 0 {
            ::metrics::counter!(
                crate::metrics::HUB_EVICTIONS,
                "hub" => self.label,
                "reason" => "gone",
            )
            .increment(evicted_gone);
        }
    }

    /// Current live subscriber count (diagnostics/tests; also the replay
    /// feed's gate for building account batches nobody would read).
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
pub struct Subscription<T> {
    receiver: Receiver<T>,
}

impl<T> Subscription<T> {
    /// Receive the next event, parking up to `timeout`.
    ///
    /// `Err(Timeout)` means keep polling; `Err(Disconnected)` means the
    /// subscription is gone (evicted for backlog, or the bridge shut down).
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }

    /// Unwrap into the raw crossbeam receiver, for multiplexer
    /// `crossbeam_channel::Select` loops on the plugin side. The bridge
    /// contract is unchanged: the bounded channel, evict-on-overflow, and
    /// disconnect semantics are the receiver's.
    pub fn into_receiver(self) -> Receiver<T> {
        self.receiver
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::event::{BridgeEvent, SlotEvent, SlotPhase};

    const TICK: Duration = Duration::from_millis(100);

    #[test]
    fn publish_delivers_to_every_subscriber_in_order() {
        let hub: BridgeHub<BridgeEvent> = BridgeHub::new();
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
        let hub: BridgeHub<BridgeEvent> = BridgeHub::new();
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
        let hub: BridgeHub<BridgeEvent> = BridgeHub::new();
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
        BridgeHub::<BridgeEvent>::new().subscribe(0);
    }
}
