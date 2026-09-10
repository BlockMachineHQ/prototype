//! Returned-call timing aggregation. TLS is private to one scoped handler; no
//! clock, shared atomic, or registry operation is added to singleton execution.
//! These are nested elapsed scopes, not additive CPU costs. `account_lookup`
//! includes callback resolution through scratch, retained parents and writer anchor.
use std::cell::RefCell;

const STAGES: [&str; 15] = [
    "program_cache",
    "load",
    "execute",
    "program_register_syscalls",
    "program_load_elf",
    "program_verify_code",
    "program_jit_compile",
    "get_or_create_executor",
    "vm_create",
    "vm_execute_inner",
    "serialize",
    "deserialize",
    "process_message",
    "call",
    "account_lookup",
];

#[derive(Default)]
struct Totals {
    ns: [[u64; 15]; 2],
    calls: [u64; 2],
}

impl Totals {
    fn add(&mut self, values: [u64; 15], mode: usize) {
        for (total, value) in self.ns[mode].iter_mut().zip(values) {
            *total = total.saturating_add(value);
        }
        self.calls[mode] = self.calls[mode].saturating_add(1);
    }

    fn emit(&self) {
        for (index, mode) in ["canonical", "speculative"].into_iter().enumerate() {
            if self.calls[index] == 0 {
                continue;
            }
            for (stage, value) in STAGES.into_iter().zip(self.ns[index]) {
                metrics::counter!(crate::metrics::REPLAY_SVM_TIMING_NS, "stage" => stage, "mode" => mode)
                    .increment(value);
            }
            metrics::counter!(crate::metrics::REPLAY_SVM_TIMING_BATCHES, "mode" => mode)
                .increment(self.calls[index]);
        }
    }
}

thread_local! {
    static TOTALS: RefCell<Option<Totals>> = const { RefCell::new(None) };
}

pub(crate) struct WorkerTimings;
impl WorkerTimings {
    pub(crate) fn new() -> Self {
        TOTALS.with(|totals| {
            let mut totals = totals.borrow_mut();
            assert!(totals.is_none(), "nested SVM metric worker");
            *totals = Some(Totals::default());
        });
        Self
    }
}
impl Drop for WorkerTimings {
    fn drop(&mut self) {
        // Release the TLS borrow before invoking the recorder, including unwind.
        if let Some(totals) = TOTALS.with(|totals| totals.borrow_mut().take()) {
            totals.emit();
        }
    }
}

pub(crate) fn record(values: [u64; 15], mode: &'static str) {
    let mode = match mode {
        "canonical" => 0,
        "speculative" => 1,
        _ => unreachable!("fixed SVM mode"),
    };
    TOTALS.with(|totals| {
        if let Some(totals) = totals.borrow_mut().as_mut() {
            totals.add(values, mode);
        } else {
            // Direct non-worker callers (fixtures) have a one-call lifecycle.
            let mut totals = Totals::default();
            totals.add(values, mode);
            totals.emit();
        }
    });
}

/// Native scalar deltas over one slot's execution/verification boundary. Sample
/// the exact cache Arc, never the per-program index or eviction map. Seed and
/// retention propagation are outside this interval. A poisoned cache is omitted.
pub(crate) struct CacheSample<FG: solana_program_runtime::loaded_programs::ForkGraph> {
    cache: std::sync::Arc<
        std::sync::RwLock<solana_program_runtime::loaded_programs::ProgramCache<FG>>,
    >,
    before: Option<[u64; 9]>,
}

impl<FG: solana_program_runtime::loaded_programs::ForkGraph> CacheSample<FG> {
    pub(crate) fn new(
        cache: std::sync::Arc<
            std::sync::RwLock<solana_program_runtime::loaded_programs::ProgramCache<FG>>,
        >,
    ) -> Self {
        let before = cache.read().ok().map(|cache| cache_values(&cache.stats));
        Self { cache, before }
    }
}

fn cache_values(stats: &solana_program_runtime::program_metrics::ProgramCacheStats) -> [u64; 9] {
    use std::sync::atomic::Ordering::Relaxed;
    [
        stats.hits.load(Relaxed),
        stats.misses.load(Relaxed),
        stats.reloads.load(Relaxed),
        stats.insertions.load(Relaxed),
        stats.lost_insertions.load(Relaxed),
        stats.replacements.load(Relaxed),
        stats.one_hit_wonders.load(Relaxed),
        stats.prunes_orphan.load(Relaxed),
        stats.prunes_environment.load(Relaxed),
    ]
}

impl<FG: solana_program_runtime::loaded_programs::ForkGraph> Drop for CacheSample<FG> {
    fn drop(&mut self) {
        let after = self
            .cache
            .read()
            .ok()
            .map(|cache| cache_values(&cache.stats));
        if let (Some(before), Some(after)) = (self.before, after) {
            for ((stat, before), after) in [
                "hits",
                "misses",
                "reloads",
                "insertions",
                "lost_insertions",
                "replacements",
                "one_hit_wonders",
                "prunes_orphan",
                "prunes_environment",
            ]
            .into_iter()
            .zip(before)
            .zip(after)
            {
                metrics::counter!("bm_replay_native_cache_events_total", "stat" => stat)
                    .increment(after.saturating_sub(before));
            }
            metrics::counter!("bm_replay_native_cache_samples_total", "outcome" => "ok")
                .increment(1);
        } else {
            metrics::counter!("bm_replay_native_cache_samples_total", "outcome" => "poisoned")
                .increment(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_cache_sample_is_delta_only_and_poison_is_omitted() {
        use std::sync::{Arc, RwLock, atomic::Ordering::Relaxed};
        let cache = Arc::new(
            RwLock::new(solana_program_runtime::loaded_programs::ProgramCache::<
                crate::driver::ForkAncestry,
            >::new(0)),
        );
        cache.read().unwrap().stats.hits.store(100, Relaxed);
        let collector = bm_metrics::Collector::default();
        metrics::with_local_recorder(&collector, || {
            {
                let _sample = CacheSample::new(cache.clone());
                cache.read().unwrap().stats.hits.fetch_add(7, Relaxed);
                cache.read().unwrap().stats.misses.fetch_add(3, Relaxed);
            }
            let _sample = CacheSample::new(cache.clone());
            let _ = std::panic::catch_unwind(|| {
                let _lock = cache.write().unwrap();
                panic!("native cache poisoned");
            });
        });
        let text = collector.render();
        assert!(
            text.contains("bm_replay_native_cache_events_total{stat=\"hits\"} 7\n"),
            "{text}"
        );
        assert!(
            text.contains("bm_replay_native_cache_events_total{stat=\"misses\"} 3\n"),
            "{text}"
        );
        assert!(
            text.contains("bm_replay_native_cache_samples_total{outcome=\"ok\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("bm_replay_native_cache_samples_total{outcome=\"poisoned\"} 1\n"),
            "{text}"
        );
    }

    #[test]
    fn batched_matches_singletons_including_failed_worker_and_modes() {
        let run = |batched: bool| {
            let collector = bm_metrics::Collector::default();
            metrics::with_local_recorder(&collector, || {
                let _ = std::panic::catch_unwind(|| {
                    let _worker = batched.then(WorkerTimings::new);
                    for i in 1..=17 {
                        record(
                            [i; 15],
                            if i % 2 == 0 {
                                "canonical"
                            } else {
                                "speculative"
                            },
                        );
                    }
                    if batched {
                        assert!(collector.render().is_empty(), "no hot-path emission");
                    }
                    panic!("failure after returned SVM calls");
                });
            });
            let text = collector.render();
            let mut lines: Vec<_> = text.lines().map(str::to_owned).collect();
            lines.sort_unstable();
            lines
        };
        assert_eq!(run(false), run(true));
    }

    /// Release-only deterministic instrumentation microbenchmark, not an SVM/JIT
    /// throughput claim. Same arithmetic workload and input timing tuples in all
    /// arms. Run with --ignored --nocapture --test-threads=1.
    #[test]
    #[ignore = "manual release overhead measurement"]
    fn release_overhead_harness() {
        use crate::wall_metrics::{CANDIDATE, FEED, PARENT, ROOT, ROOT_WRITE, SLOT, VERIFY, Wall};
        use std::{hint::black_box, time::Instant};
        assert!(!black_box(cfg!(debug_assertions)), "run --release");
        let mut expected_checksum = None;
        let cache = std::sync::Arc::new(
            std::sync::RwLock::new(solana_program_runtime::loaded_programs::ProgramCache::<
                crate::driver::ForkAncestry,
            >::new(0)),
        );
        for round in 0..7 {
            for offset in 0..3 {
                let arm = (round + offset) % 3;
                let collector = bm_metrics::Collector::default();
                let start = Instant::now();
                let checksum = metrics::with_local_recorder(&collector, || {
                    let mut checksum = 0u64;
                    for bank in 0..64 {
                        // Representative fixed lifecycle cost, all seven wall
                        // partitions plus native scalar sampling. These are
                        // synthetic boundaries, not a replay scheduling model.
                        let mut walls = (arm == 1).then(|| {
                            [
                                ("feed", FEED),
                                ("candidate", CANDIDATE),
                                ("parent", PARENT),
                                ("root", ROOT),
                                ("root_write", ROOT_WRITE),
                                ("slot", SLOT),
                                ("verify", VERIFY),
                            ]
                            .map(|(scope, labels)| (Wall::new(scope, labels), labels.len()))
                        });
                        let _cache = (arm == 1).then(|| CacheSample::new(cache.clone()));
                        if let Some(walls) = &mut walls {
                            for (wall, count) in walls {
                                for stage in 1..*count {
                                    wall.enter(stage);
                                }
                            }
                        }
                        let _worker = (arm == 1).then(WorkerTimings::new);
                        for i in 0..1024u64 {
                            checksum =
                                black_box(checksum.wrapping_mul(7919).wrapping_add(i ^ bank));
                            let values = black_box([i; 15]);
                            if arm == 0 {
                                // Reconstruct the old direct emission pattern,
                                // without the new TLS lookup or accumulation.
                                for (stage, value) in STAGES.into_iter().zip(values) {
                                    metrics::counter!(crate::metrics::REPLAY_SVM_TIMING_NS, "stage" => stage, "mode" => "speculative").increment(value);
                                }
                                metrics::counter!(crate::metrics::REPLAY_SVM_TIMING_BATCHES, "mode" => "speculative").increment(1);
                            } else if arm == 1 {
                                record(values, "speculative");
                            }
                        }
                        if let Some(walls) = &mut walls {
                            for (wall, _) in walls {
                                wall.outcome("ok");
                            }
                        }
                    }
                    checksum
                });
                assert_eq!(*expected_checksum.get_or_insert(checksum), checksum);
                println!(
                    "round={round} arm={} calls=65536 elapsed_ns={} checksum={checksum}",
                    ["singleton", "batched_new", "disabled"][arm],
                    start.elapsed().as_nanos()
                );
                if arm != 2 {
                    let text = collector.render();
                    assert!(text.contains("mode=\"speculative\"} 65536\n"));
                    for stage in STAGES {
                        assert!(text.contains(&format!(
                            "stage=\"{stage}\",mode=\"speculative\"}} {}\n",
                            64 * 1023 * 1024 / 2
                        )));
                    }
                }
            }
        }
    }
}
