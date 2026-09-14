//! Opt-in boundary timings, not scheduler readiness or additive CPU time.
use std::{sync::OnceLock, time::Instant};

pub(crate) const NS: &str = "bm_replay_wait_attribution_ns_total";
pub(crate) const COUNT: &str = "bm_replay_wait_attribution_observations_total";

pub(crate) fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("BM_REPLAY_WAIT_ATTRIBUTION").as_deref() == Ok("1"))
}

pub(crate) fn start() -> Option<Instant> {
    enabled().then(Instant::now)
}

pub(crate) fn elapsed(start: Option<Instant>) -> u64 {
    start.map_or(0, |start| {
        start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    })
}

fn emit(stage: &'static str, ns: u64, count: u64) {
    metrics::counter!(NS, "stage" => stage).increment(ns);
    metrics::counter!(COUNT, "stage" => stage).increment(count);
}

pub(crate) fn observe(stage: &'static str, start: Option<Instant>) {
    if start.is_some() {
        emit(stage, elapsed(start), 1);
    }
}

/// Emit a previously captured duration after releasing the measured lock.
pub(crate) fn observe_elapsed(stage: &'static str, ns: Option<u64>) {
    if let Some(ns) = ns {
        emit(stage, ns, 1);
    }
}

/// Deterministic one-in-1024 per-thread sample; no shared hot-path atomic.
pub(crate) fn sample_start() -> Option<Instant> {
    if !enabled() {
        return None;
    }
    thread_local! {
        static READS: std::cell::Cell<u16> = const { std::cell::Cell::new(0) };
    }
    READS.with(|reads| {
        let next = (reads.get() + 1) % 1024;
        reads.set(next);
        (next == 0).then(Instant::now)
    })
}

/// Low-frequency flush boundaries; includes error returns and unwinding.
pub(crate) struct Timer(&'static str, Option<Instant>);

impl Timer {
    pub(crate) fn new(stage: &'static str) -> Self {
        Self(stage, start())
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if self.1.is_some() {
            emit(self.0, elapsed(self.1), 1);
        }
    }
}

/// Inclusive slot preparation boundary, including error returns and unwinds.
pub(crate) struct AccountPrepareTimer(Option<Instant>);

impl AccountPrepareTimer {
    pub(crate) fn new() -> Self {
        Self(start())
    }
}

impl Drop for AccountPrepareTimer {
    fn drop(&mut self) {
        if self.0.is_some() {
            metrics::counter!("bm_replay_account_prepare_ns_total").increment(elapsed(self.0));
            metrics::counter!("bm_replay_account_prepare_calls_total").increment(1);
        }
    }
}

/// One coordinator-local accumulator. No metric lookup/atomic per transaction.
#[derive(Default)]
pub(crate) struct ExecutionWaits {
    dispatch_ns: u64,
    completion_ns: u64,
    count: u64,
}

impl ExecutionWaits {
    pub(crate) fn record(&mut self, dispatch_ns: u64, completed: Option<Instant>) {
        if completed.is_some() {
            self.dispatch_ns = self.dispatch_ns.saturating_add(dispatch_ns);
            self.completion_ns = self.completion_ns.saturating_add(elapsed(completed));
            self.count = self.count.saturating_add(1);
        }
    }
}

impl Drop for ExecutionWaits {
    fn drop(&mut self) {
        if self.count > 0 {
            emit("dispatch_to_receive", self.dispatch_ns, self.count);
            emit("completion_to_deschedule", self.completion_ns, self.count);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preparation_attempt_is_recorded_on_unwind_only_when_enabled() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let _ = std::panic::catch_unwind(|| {
                let _timer = AccountPrepareTimer::new();
                panic!("preparation failed");
            });
        });
        let text = collector.render();
        assert_eq!(
            text.contains("bm_replay_account_prepare_calls_total 1\n"),
            enabled(),
            "{text}"
        );
    }

    #[test]
    fn process_opt_in_controls_clocks_and_per_thread_sampling() {
        let expected = std::env::var("BM_REPLAY_WAIT_ATTRIBUTION").as_deref() == Ok("1");
        assert_eq!(enabled(), expected);
        assert_eq!(start().is_some(), expected);
        // A fresh thread has an independent deterministic sampling cursor. This
        // test runs in separate default-off and opted-in Cargo test processes.
        let samples = std::thread::spawn(|| (0..2048).filter(|_| sample_start().is_some()).count())
            .join()
            .unwrap();
        assert_eq!(samples, if expected { 2 } else { 0 });
    }

    #[test]
    fn returned_tasks_aggregate_on_unwind_without_counting_disabled_samples() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let _ = std::panic::catch_unwind(|| {
                let mut waits = ExecutionWaits::default();
                waits.record(900, None);
                waits.record(7, Some(Instant::now()));
                waits.record(11, Some(Instant::now()));
                panic!("coordinator failure after returned tasks");
            });
        });
        let text = collector.render();
        assert!(
            text.contains(
                "bm_replay_wait_attribution_ns_total{stage=\"dispatch_to_receive\"} 18\n"
            ),
            "{text}"
        );
        for stage in ["dispatch_to_receive", "completion_to_deschedule"] {
            assert!(
                text.contains(&format!(
                    "bm_replay_wait_attribution_observations_total{{stage=\"{stage}\"}} 2\n"
                )),
                "{text}"
            );
        }
    }

    #[test]
    fn timers_cover_error_unwind_and_disabled_timer_emits_nothing() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            drop(Timer("disabled", None));
            let _ = std::panic::catch_unwind(|| {
                let _timer = Timer("flush_service", Some(Instant::now()));
                panic!("flush failure");
            });
        });
        let text = collector.render();
        assert!(!text.contains("disabled"));
        assert!(
            text.contains(
                "bm_replay_wait_attribution_observations_total{stage=\"flush_service\"} 1\n"
            ),
            "{text}"
        );
    }
}
