use std::net::SocketAddr;

/// Tuning for the egress. Defaults are conservative and isolation-first: a tiny
/// feed→pump channel (drop-on-full long before it could ever back up onto the
/// replay thread) and a single gRPC worker (socket/TLS only; all fan-out is on
/// the pump thread).
#[derive(Clone, Debug)]
pub struct StreamConfig {
    /// Address the gRPC server binds. `spawn` fails fast if the bind fails.
    pub bind: SocketAddr,
    /// Bounded feed→pump channel depth, in slots. Small on purpose: a slow pump
    /// must surface as dropped slots (a visible counter), never as backpressure
    /// onto the feed. ~4 slots is ~1.6 s of headroom at 2.5 slots/s.
    pub tap_capacity: usize,
    /// Per-subscriber queue depth (updates). A slow customer overflows this, not
    /// the feed; the overflow becomes a `Lag` gap marker on their own stream.
    pub subscriber_queue_cap: usize,
    /// tonic runtime worker threads. Socket/TLS only — keep it 1–2 so the egress
    /// never contends with replay for a meaningful core share.
    pub runtime_workers: usize,
}

impl StreamConfig {
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            tap_capacity: 4,
            subscriber_queue_cap: 4096,
            runtime_workers: 1,
        }
    }
}
