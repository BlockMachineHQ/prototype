# Account-lookahead instrumentation — 2026-09-14

## Scope and identity

Local instrumentation on `bm-base-direct-io`, parent `8b34fb8` (runtime source
baseline `806c1be`; the intervening commit records the D1 handoff).
No scheduling, storage mode, dependency pin, checkpoint or protocol change.
`bm-store` now directly uses the already-resolved metrics facade and uses the
workspace collector for tests; Cargo.lock adds only those dependency edges.
The [development guide](../development/account-lookahead-metrics.md) owns exact
metric boundaries and interpretation.

## Validation

Orb machine `bm`, Debian arm64, Rust 1.98.1, shared source worktree and existing
Linux target `/home/aniket/target-bm-base-direct-io`. No bm process was found in
the local VM before building. No remote host or runtime store was accessed.

- macOS `cargo test -p bm-store --offline`: 50 passed, 1 ignored.
- Linux release store suite: 61 passed, 2 ignored with attribution enabled;
  default-off passed 61/1 before adding the ignored overhead harness.
- Linux full release replay suite with `BM_REPLAY_WAIT_ATTRIBUTION=1`,
  `BM_INDEX_PREFETCH_BYTES=8388608`, `BM_BASE_PREFETCH_BYTES=67108864`:
  465 passed, 3 ignored. Includes actual SVM, FIFO and stale-prefetch regressions.
- Linux default-off focused cache suite: 5 passed; wait-attribution suite: 4 passed.
- Linux direct attribution test passed enabled and disabled after adding
  health-check mutex attribution and batch-aggregated request emission.
- Linux `cargo clippy --locked --offline --all-targets -p bm-store -p bm-replay
  -- -D warnings` passed.
- Final focused explicit-mode checks assert payload demand/preparation counters
  and exactly four rejected stale-prefetch publications; both passed. Strict
  store/replay Clippy, formatting and `git diff --check` passed after these checks.

The first macOS replay test attempt timed out at 120 seconds in cold dependency
compilation, before running replay tests. Validation then used the existing Orb
release target. No test failure was observed. The existing dependency
`proc-macro-error2` future-incompatibility notice remains.

## Bounded instrumentation overhead experiment

Run the ignored `index_io::tests::direct_read_attribution_overhead` test in release
with `--ignored --nocapture --test-threads=1`. Set
`BM_REPLAY_WAIT_ATTRIBUTION` in four separate processes in order **0,1,1,0**.
Each process creates the same synthetic 1,024-row index in a disposable Linux
temporary directory, warms 100 batches, then times five samples of 2,000 direct
single-range preparation batches. The real bm collector is installed in both
arms. No application or OS cache is flushed. This is a shared-VM microbenchmark,
not a representative cold snapshot, multi-reader workload or replay benchmark.

Elapsed milliseconds per 2,000-batch sample, in execution order:

| Attribution | Samples |
|---|---|
| Off, first | 412.133009, 162.336906, 387.976244, 443.773850, 505.539366 |
| On, first | 574.279041, 498.204082, 378.499296, 438.964063, 365.838643 |
| On, second | 382.041834, 456.096544, 450.684425, 168.796150, 552.908773 |
| Off, second | 506.022490, 414.380215, 295.101304, 408.732430, 438.984605 |

Pooled off median413.256612ms; on444.824244ms, **+7.64%**. Within-arm variation
is large; this does not isolate a precise instrumentation penalty or establish
acceptable live overhead. It measures direct-reader instrumentation only, not
per-key preparation, cache lifecycle or all existing wait-attribution probes.
Keep diagnostics opt-in and evaluate whole-replay overhead before a performance
claim. No lookahead optimization was applied or compared in this experiment.

## Remaining evidence

A representative fixed-input replay baseline, matching starting state, peak RSS,
independent live tip comparison and an overlapping-lookahead candidate comparison
remain open. This session establishes instrumentation and local functional
validation, not the throughput/coverage/memory acceptance gates in STATUS.md.
