use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_channel::{bounded, Receiver, Sender};

use crate::batch::SlotBatch;

/// Handle the feed holds to publish sealed slots. Cloneable and cheap, and
/// **tokio-free** (crossbeam + atomics only) so the replay substrate can hold it
/// without pulling an async runtime. [`send`](StreamTap::send) is non-blocking
/// and drops on a full channel — it must never slow the replay critical path.
#[derive(Clone)]
pub struct StreamTap {
    tx: Sender<Arc<SlotBatch>>,
    dropped: Arc<AtomicU64>,
}

impl StreamTap {
    /// Create a tap + the receiver the pump drains. The channel is **bounded**
    /// (`capacity` slots) and the tap drops on full, so a slow pump/subscriber
    /// can never exert backpressure onto the feed.
    pub fn channel(capacity: usize) -> (StreamTap, Receiver<Arc<SlotBatch>>) {
        let (tx, rx) = bounded(capacity);
        let tap = StreamTap {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
        };
        (tap, rx)
    }

    /// Publish one sealed slot. Non-blocking: on a full channel (pump behind)
    /// the batch is dropped and a counter bumped — the replay thread never waits.
    #[inline]
    pub fn send(&self, batch: Arc<SlotBatch>) {
        if self.tx.try_send(batch).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Cumulative slots dropped at the tap. The pump publishes the delta to
    /// `bm_stream_tap_dropped_total`; this accessor is for the feed's own logs.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Shared counter handle for the pump to publish the drop delta on its own
    /// thread (keeps the metrics facade off the feed thread).
    #[cfg(feature = "server")]
    pub(crate) fn dropped_handle(&self) -> Arc<AtomicU64> {
        self.dropped.clone()
    }
}
