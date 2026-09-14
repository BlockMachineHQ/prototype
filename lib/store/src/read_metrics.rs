//! Opt-in elapsed boundaries; overlapping durations are not additive CPU time.
use std::{sync::OnceLock, time::Instant};

pub fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("BM_REPLAY_WAIT_ATTRIBUTION").as_deref() == Ok("1"))
}

/// Fixed labels supplied by internal call sites, never account keys or slots.
pub fn count(name: &'static str, purpose: &'static str, kind: &'static str, value: u64) {
    if enabled() {
        metrics::counter!(name, "purpose" => purpose, "kind" => kind).increment(value);
    }
}

pub struct Timer {
    start: Option<Instant>,
    name: &'static str,
    purpose: &'static str,
    kind: &'static str,
}

impl Timer {
    pub fn new(name: &'static str, purpose: &'static str, kind: &'static str) -> Self {
        Self {
            start: enabled().then(Instant::now),
            name,
            purpose,
            kind,
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(start) = self.start {
            count(
                self.name,
                self.purpose,
                self.kind,
                start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            );
        }
    }
}

pub fn describe() {
    for (name, help) in [
        (
            "bm_store_read_lock_wait_ns_total",
            "Opt-in direct reader mutex acquisition elapsed ns, including failed acquisition",
        ),
        (
            "bm_store_read_scratch_wait_ns_total",
            "Opt-in payload scratch mutex acquisition elapsed ns, including failed acquisition",
        ),
        (
            "bm_store_read_io_ns_total",
            "Opt-in direct batch submission-through-completion elapsed ns; includes failed attempts, excludes decode and mutex wait",
        ),
        (
            "bm_store_read_requests_total",
            "Opt-in SQEs queued for direct reads; a later submission failure may prevent execution",
        ),
        (
            "bm_store_read_bytes_total",
            "Opt-in bytes returned by successful bounded CQEs, including short reads",
        ),
        (
            "bm_store_read_errors_total",
            "Opt-in unsuccessful nonempty read_ranges calls, including validation errors and unwinds; one per batch",
        ),
        (
            "bm_store_prepare_budget_stops_total",
            "Opt-in preparation budget refusals; counts refusal sites, not unique keys or calls",
        ),
    ] {
        metrics::describe_counter!(name, help);
    }
}
