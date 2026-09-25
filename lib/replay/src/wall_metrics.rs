//! Fixed, exclusive lifecycle wall partitions. Nested lifecycles are not additive.
use std::time::Instant;

pub(crate) const FEED: &[&str] = &[
    "supervision",
    "completion",
    "votes",
    "maintenance",
    "selection",
    "root",
    "candidate",
    "telemetry",
    "idle",
];
pub(crate) const CANDIDATE: &[&str] = &["selection", "parent", "integration"];
pub(crate) const PARENT: &[&str] = &[
    "eligibility",
    "save",
    "install",
    "replay",
    "capture",
    "restore",
    "finish",
];
pub(crate) const ROOT: &[&str] = &["resolve", "apply", "publish", "retire", "rebase", "finish"];
pub(crate) const ROOT_WRITE: &[&str] = &[
    "validate",
    "oracle_proof",
    "submit",
    "flush_barrier",
    "adopt",
    "oracle",
    "pin",
    "finish",
];
// Sibling scopes attributing inside the root_write submit/adopt stages. They
// are separate metric series, not added to ROOT_WRITE: each partitions its own
// window, so the outer stage totals remain the authoritative wall census.
pub(crate) const ROOT_SUBMIT: &[&str] = &["materialize", "commit"];
pub(crate) const ROOT_COMMIT: &[&str] = &["gates", "reserve", "preimages", "publish", "seal"];
pub(crate) const ROOT_ADOPT: &[&str] = &[
    "validate",
    "stakes",
    "processor",
    "branch",
    "status",
    "sysvars",
];
pub(crate) const VERIFY: &[&str] = &["ticks", "poh", "signatures"];
pub(crate) const SLOT: &[&str] = &[
    "prepare",
    "sanitize",
    "admission",
    "execute",
    "verify_join_tail",
    "freeze",
    "post_execute",
];

/// One local accumulator, with no registry access at stage transitions. Default
/// outcome includes early errors and unwinds. `elapsed` is read from the original
/// clock independently of the sum; it is never synthesized from stage totals.
pub(crate) struct Wall {
    scope: &'static str,
    labels: &'static [&'static str],
    start: Instant,
    last: Instant,
    published_elapsed: u64,
    stages: [u64; 9],
    stage: usize,
    outcome: &'static str,
}

impl Wall {
    pub(crate) fn new(scope: &'static str, labels: &'static [&'static str]) -> Self {
        assert!(!labels.is_empty() && labels.len() <= 9);
        let now = Instant::now();
        Self {
            scope,
            labels,
            start: now,
            last: now,
            published_elapsed: 0,
            stages: [0; 9],
            stage: 0,
            outcome: "failed",
        }
    }

    fn account(&mut self, now: Instant) {
        self.stages[self.stage] =
            self.stages[self.stage].saturating_add(ns(now.duration_since(self.last)));
        self.last = now;
    }

    pub(crate) fn enter(&mut self, stage: usize) {
        assert!(stage < self.labels.len());
        self.account(Instant::now());
        self.stage = stage;
    }

    pub(crate) fn outcome(&mut self, outcome: &'static str) {
        self.outcome = outcome;
    }

    /// Transition before an enclosing thread scope joins, even if its body
    /// unwinds. No change to the scope's result or panic precedence.
    #[cfg(test)]
    pub(crate) fn enter_on_drop(&mut self, stage: usize) -> EnterOnDrop<'_> {
        EnterOnDrop(self, stage)
    }

    pub(crate) fn flush(&mut self) {
        let now = Instant::now();
        self.account(now);
        let elapsed = ns(now.duration_since(self.start));
        metrics::counter!("bm_replay_wall_elapsed_ns_total", "scope" => self.scope)
            .increment(elapsed.saturating_sub(self.published_elapsed));
        self.published_elapsed = elapsed;
        for (index, label) in self.labels.iter().enumerate() {
            metrics::counter!("bm_replay_wall_stage_ns_total", "scope" => self.scope, "stage" => *label)
                .increment(std::mem::take(&mut self.stages[index]));
        }
    }
}

#[cfg(test)]
pub(crate) struct EnterOnDrop<'a>(&'a mut Wall, usize);
#[cfg(test)]
impl Drop for EnterOnDrop<'_> {
    fn drop(&mut self) {
        self.0.enter(self.1);
    }
}

impl Drop for Wall {
    fn drop(&mut self) {
        self.flush();
        metrics::counter!("bm_replay_wall_attempts_total", "scope" => self.scope, "outcome" => self.outcome)
            .increment(1);
    }
}

fn ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

#[cfg(test)]
pub(crate) fn assert_partition(text: &str, scope: &str) {
    let scope = format!("scope=\"{scope}\"");
    let sum = |prefix: &str| -> u64 {
        text.lines()
            .filter(|line| line.starts_with(prefix) && line.contains(&scope))
            .map(|line| line.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap())
            .sum()
    };
    let elapsed = sum("bm_replay_wall_elapsed_ns_total{");
    // A fast early return may fit in one clock tick. Presence, rather than a
    // positive duration, distinguishes an emitted zero sample from missing data.
    assert!(
        text.lines()
            .any(|line| line.starts_with("bm_replay_wall_elapsed_ns_total{")
                && line.contains(&scope)),
        "missing elapsed: {text}"
    );
    assert!(text.lines().any(|line| line.starts_with("bm_replay_wall_stage_ns_total{") && line.contains(&scope)), "missing stages: {text}");
    assert_eq!(sum("bm_replay_wall_stage_ns_total{"), elapsed, "{text}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_tail_transition_survives_execution_unwind_and_scoped_join() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let _ = std::panic::catch_unwind(|| {
                let mut wall = Wall::new("slot", SLOT);
                wall.enter(3);
                std::thread::scope(|scope| {
                    let (release, wait) = std::sync::mpsc::channel::<()>();
                    let worker = scope.spawn(move || {
                        assert!(wait.recv().is_err());
                    });
                    let _worker = worker;
                    let _release = release;
                    let _tail = wall.enter_on_drop(4);
                    panic!("execution unwinds before implicit verification join");
                });
            });
        });
        let text = collector.render();
        assert_partition(&text, "slot");
        let tail = text
            .lines()
            .find(|line| {
                line.starts_with("bm_replay_wall_stage_ns_total{")
                    && line.contains("stage=\"verify_join_tail\"")
            })
            .unwrap();
        assert!(tail.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap() > 0);
        assert!(text.contains("scope=\"slot\",outcome=\"failed\"} 1\n"));
    }

    #[test]
    fn exclusive_partition_reentry_and_independent_denominator() {
        let mut wall = Wall::new("test", FEED);
        let start = wall.start;
        wall.account(start + std::time::Duration::from_nanos(7));
        wall.stage = 8;
        wall.account(start + std::time::Duration::from_nanos(18));
        wall.stage = 0;
        wall.account(start + std::time::Duration::from_nanos(23));
        assert_eq!(wall.stages[0], 12);
        assert_eq!(wall.stages[8], 11);
        assert_eq!(wall.stages.iter().sum::<u64>(), ns(wall.last - start));
        // Restore the real-clock cursor before Drop.
        wall.last = start;
    }

    #[test]
    fn error_and_unwind_emit_attempts_and_closed_partitions() {
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            let _ = std::panic::catch_unwind(|| {
                let mut wall = Wall::new("test", VERIFY);
                wall.enter(1);
                panic!("injected verification failure");
            });
            let mut wall = Wall::new("test", VERIFY);
            wall.flush();
            wall.enter(2);
            wall.outcome("ok");
        });
        let text = collector.render();
        assert!(
            text.contains("scope=\"test\",outcome=\"failed\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("scope=\"test\",outcome=\"ok\"} 1\n"),
            "{text}"
        );
        let value = |line: &str| line.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap();
        let stages: u64 = text
            .lines()
            .filter(|l| l.starts_with("bm_replay_wall_stage_ns_total{"))
            .map(value)
            .sum();
        let elapsed: u64 = text
            .lines()
            .filter(|l| l.starts_with("bm_replay_wall_elapsed_ns_total{"))
            .map(value)
            .sum();
        assert_eq!(stages, elapsed);
    }
}
