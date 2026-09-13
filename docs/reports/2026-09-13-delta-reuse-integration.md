# Selective catch-up performance integration — 2026-09-13

## Identity and decision

Operator requested integration of profiling-supported, still-missing work from
`0.1-replay-perf-catchup` into `bm-replay-storage-integration`. Base is
`52b171ff1f0f15c0e669a4f2933d7f096261f4b3`; this report describes the local source
patch on that base. Agave remains `63bca54a15bd12de505a11aa6f0f5258356db537`;
Cargo manifests and lockfile are unchanged. No host operations were performed.

Selected work:

- Port the delta same-placement overwrite implementation and regressions from
  `84ee9baf40647265f79dbbfd19f05386c33df6b4`. Keep current segment creation's
  deferred sync and `flush_segments`' inode/directory persistence, plus current
  required-root index preparation. The benchmark control uses this current sync
  behavior too, rather than importing the older per-create fsync baseline.
- Extract shard-locked accounting from
  `c640bf46343d659bef44ccb1e7a424f8080a2df7`, without absence-cache policy, new
  configuration or counters. Adapt its concurrency/eviction tests to positive
  entries and strengthen concurrency checks to inspect intermediate publication.

Other candidates were reviewed against newer code and profiling:

| Candidate | Disposition and evidence |
|---|---|
| Older compiled residency `b844ca7` | Superseded by the [shared native program cache](2026-09-12-native-program-cache-replacement.md). Later [native-cache](2026-09-12-d1-native-cache-profile/README.md) and [degraded](2026-09-12-d1-degraded-profile/README.md) profiles identify JIT below 0.5% of sampled CPU. |
| Durable read-ahead `8f09ea1` | Incremental benefit over current explicit index/payload preparation is unproven. [Latest preparation evidence](2026-09-13-d1-base-prefetch/root-required/README.md) has execution paging wait 4.223→0.009 seconds across the named captures. The older canary's faster on intervals were confounded by workload/restart history and all lost ground. |
| Absence caching `c640bf4` | Repeated-absence fixture benefit is offset by roughly 3x unique-miss cost; no net live benefit established. Keep only its independently applicable accounting correction. |
| Finite timelines, flush diagnostics and older profiler tools | Existing wait attribution and night profiling support current investigation. Historical parked-handler evidence does not establish avoidable dispatch delay or justify another scheduler change. |

Older evidence was read directly from source branch tip
`84a8757`: `docs/reports/2026-09-11-delta-overwrite.md`,
`2026-09-11-negative-cache-canary.md`, `2026-09-11-compiled-residency.md`,
`2026-09-11-keep-remove-idle-cpu-review.md`,
`2026-09-11-durable-readahead-linux-canary.md`, and
`2026-09-12-p1-flamegraph-profile/README.md` (all under `docs/reports/`).
Those historical files are not copied into this integration.

## Contracts and coverage

The delta writer retains a slab only for matching class/width, or a dedicated
allocation for matching encoded length. An exclusive index-shard guard covers
the full byte overwrite and size publication. Readers retain the corresponding
shared guard until copying into owned data. Allocation accounting is updated
after releasing index/segment guards, preserving existing lock order and the
single-writer contract. Capacity, occupancy and account count stay unchanged on
eligible replacement; counters count actual allocation/free-list operations.

The existing dirty-before-mutation and join-before-clean-checkpoint contracts
remain required. In-place writes are not crash-atomic record replacement. Store
layout and checkpoint encoding remain unchanged. Imported tests exercise slab
size changes, dedicated reuse, placement fallback, deletes/reinsert, old-format
restore, complete concurrent versions/retained copies, clean reopen and dirty
refusal. The full gate also exercises current segment-persistence failure and
overlay historical-preimage/refill regressions.

Read-cache insertion, replacement, removal and sampled eviction now publish
byte charges before releasing their shard lock. Displaced account destruction
remains outside that lock. Global statistics are still independently sampled,
and the cache budget remains a soft watermark rather than an RSS limit.

## Local validation

All checks ran on macOS, release tests with the existing locked dependencies:

1. `cargo fmt --all`.
2. `cargo test -p bm-store --release --locked`: **50 passed, 1 ignored**.
3. `cargo test -p bm-replay --release --locked read_cache::tests`:
   **4 passed**. Initial dependency compilation exceeded the tool's 120-second
   bound; rerunning with a longer bound completed successfully.
4. Negative control: temporarily moved `store`'s shard unlock back before its
   accounting publication. Ran
   `cargo test -p bm-replay --release --locked concurrent_replacement_and_removal_publish_accounting_under_shard_lock`.
   It failed with **accounted 0 versus expected 117 bytes** while holding the
   shard guard. Subsequent poison panics followed that assertion. Restored the
   correction before the final gate. No control change remains.
5. Explicit paired benchmark below: **1 passed**.
6. `make gate`: formatting, all-target check, all-target clippy with `-D warnings`,
   workspace release tests and workspace release build all passed.
   **868 top-level tests passed, 5 ignored**; replay **463/3 ignored**, store
   **50/1 ignored**, binary **60/1 ignored**. Nested subprocess test results are
   excluded from the total. Cargo emitted the existing dependency future-Rust
   compatibility warning for `proc-macro-error2 2.0.1`.

## Paired overwrite benchmark on the integrated baseline

Command:

```sh
cargo test -p bm-store --release --locked benchmark_same_allocation_overwrite -- --ignored --nocapture
```

Workspace-backed temporary segment files, warm pre-encoded keys, initialization
excluded, five alternating-order pairs. Both arms use current deferred inode
sync; final segment/inode/directory persistence is timed separately. No concurrent
build was running during this measurement. Values below are milliseconds.

| Workload | Writes/arm | Median allocate write | Median reuse write | Reduction | Median allocate sync | Median reuse sync |
|---|---:|---:|---:|---:|---:|---:|
| Slab: 1024 keys, 0–32768B data | 1,310,720 | 235.411 | 200.247 | 14.94% | 34.790 | 35.486 |
| Dedicated: 8 keys, 2MiB data | 256 | 144.035 | 12.733 | 91.16% | 108.190 | 40.463 |
| Mixed: 40 keys, 165B–2MiB | 1,280 | 165.664 | 18.526 | 88.82% | 114.454 | 56.806 |

Per-pair output (allocate/reuse), preserving variation:

| Workload | Pair | Write ms | Sync ms |
|---|---:|---|---|
| slab | 0 | 239.819 / 210.573 | 32.977 / 34.220 |
| slab | 1 | 235.074 / 206.051 | 35.172 / 33.934 |
| slab | 2 | 241.072 / 198.485 | 32.390 / 36.993 |
| slab | 3 | 233.627 / 196.577 | 35.990 / 37.413 |
| slab | 4 | 235.411 / 200.247 | 34.790 / 35.486 |
| dedicated | 0 | 144.035 / 12.500 | 90.888 / 38.402 |
| dedicated | 1 | 143.032 / 12.928 | 108.190 / 40.046 |
| dedicated | 2 | 150.478 / 15.934 | 130.822 / 44.068 |
| dedicated | 3 | 141.579 / 8.620 | 146.434 / 40.583 |
| dedicated | 4 | 146.159 / 12.733 | 92.809 / 40.463 |
| mixed | 0 | 166.209 / 20.115 | 90.619 / 56.806 |
| mixed | 1 | 162.614 / 7.870 | 114.454 / 52.041 |
| mixed | 2 | 171.403 / 18.526 | 92.657 / 60.517 |
| mixed | 3 | 158.006 / 9.026 | 129.035 / 52.968 |
| mixed | 4 | 165.664 / 19.835 | 137.336 / 61.081 |

All final account-data assertions passed. Allocation counts including seed were
1,311,744/1,024 (slab), 264/8 (dedicated), and 1,320/40 (mixed).
Corresponding final capacities were equal between arms: 671,088,128,
16,777,728 and 553,648,128 bytes. These are same-input fixture improvements,
not a mainnet replay speedup. Linux validation of this integrated patch,
reader contention/fallback-heavy performance and sustained catch-up/coverage
acceptance remain open.
