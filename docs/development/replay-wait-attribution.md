# Replay wait attribution

Enable with `BM_REPLAY_WAIT_ATTRIBUTION=1` before process start. Only the exact
value `1` enables it; the process caches the setting on first use. Default-off
paths take no additional clock readings or metric emissions. Execution channel
messages carry optional timestamps even when disabled. No per-task logs, identity
labels, histograms, or retained timing history are added.

Default-off review: the extra fields are confined to private `ExecJob`, `ExecDone`
and the private FIFO barrier acknowledgement payload. Public execution, account
read, commit and deschedule function signatures are unchanged. Disabled reads
check the cached flag before touching the sampling thread-local cursor. Dispatch
checks the cached flag; worker completion reuses the dispatch decision. Disabled
paths still incur branches, cached flag loads, larger channel messages and a
coordinator-local accumulator; zero clock/metric cost is not zero total overhead.
The hot-lock duration is captured at acquisition but emitted after lock release,
so the new lock metric does not perform recorder work while holding that lock.

Motivation: the [degraded D1 evidence](../reports/2026-09-12-d1-degraded-profile/README.md)
reports execution139→368 ms and flush-barrier40→62 ms per advanced slot, without
identifying dispatch readiness or hot-map/cache cleanup cost. These instruments
measure missing boundaries; they do not establish a cause for that historical run.

## Counters and boundaries

For the additional slot-account preparation, explicit storage I/O and prefetch
cache lifecycle counters controlled by the same opt-in, see
[account-lookahead metrics](account-lookahead-metrics.md). Their private cache
provenance field is also present and budget-accounted when disabled. The
default-off field inventory above describes the original channel instrumentation.

`bm_replay_wait_attribution_ns_total{stage}` and
`bm_replay_wait_attribution_observations_total{stage}` are measured elapsed sums
and matching observation counts. Stages are fixed in code:

| Stage | Boundary and interpretation |
|---|---|
| `dispatch_to_receive` | Immediately before job-channel send to worker receipt, before cancellation checks/execution. Includes channel and OS/pool scheduling delay; excludes native selection/admission and dependency wait before dispatch. |
| `completion_to_deschedule` | Worker outcome available after execution/commit (or error/cancellation) to coordinator return from `sched.finish`, including result-channel send/queueing, coordinator scheduling and deschedule work. Error-drain completions include waiting for worker join. |
| `flush_service` | Flush request call through return, including conversion, commit, hot handoff and request destruction. Excludes queue residence and barrier requests. Failed calls also count. |
| `flush_commit` | `AccountsStore::commit_slot` call, including failed calls. Existing `bm_overlay_flush_commit_ns_total` still measures only successful calls. |
| `flush_hot_handoff` | Hot write-lock acquisition through removal of exact-slot entries, cache seeding, delete cleanup and lock release. Successful non-checkpoint flushes only. |
| `flush_hot_lock` | Nested hot write-lock acquisition time. Not a separate additive stage. |
| `flush_request_cleanup` | Successful request destruction: borrowed write-vector storage, owned account/delete buffers, checkpoint and retained charges. Failed-request destruction remains inside `flush_service` only. |
| `flush_barrier_roundtrip` | Full drain call including preflight, enqueue, FIFO wait, ack receipt and error check. Includes failed calls; used by root and other drain callers, not root-only. |
| `flush_ack_receive` | Worker timestamp immediately before sending the FIFO ack to caller observation. Excludes preceding flush service; includes send and caller scheduling delay. Only received acknowledgements count. |
| `read_*_sample` | One-in-1,024 per-thread shared-overlay reads, from before hot read-lock acquisition through resolution/refill and lock release. Actual terminal source: `hot`, `hot_tombstone`, `cache`, `delta`, `delta_tombstone`, `base`, `absent`, `error`, or fallback `other`. |

Execution sums emit once at coordinator closure exit, including rejected slots
and returned failure-drain tasks. They do not depend on successful slot-profile
publication. A coordinator unwind can lose samples for tasks that never reach
the explicit receive/drain sites; fallback native cleanup is not instrumented.
Flush timers also emit on error/unwind (normal Rust unwinding, not process abort).

Divide a stage's delta nanoseconds by its delta observations for its mean;
divide by 1e6 to express milliseconds. Use the same process/interval and wait
for completed coordinator/flush scopes. Absent series mean no observations,
not zero latency. Small scrape windows can split nested stage publication.

**Overlapping sums:** task delays overlap each other and execution wall. Flush
service nests commit/handoff/cleanup; handoff nests lock acquisition. Barrier
roundtrip overlaps queued service and acknowledgement delay. Sampled read times
overlap worker/SVM/account-callback time. Never add these stages into a wall-time
partition or use their ratios as CPU occupancy or execution concurrency.

Read sampling is deterministic rather than random and can alias periodic
workloads; counts are samples, not total read counts. Do not multiply the sums
by 1,024 and claim an exact total. Calls resolving via scratch, retained frozen
parents, pinned preimages, or direct `resolve_with_hot` preflight are excluded;
this is not all SVM account loads. Terminal-source latency includes failed
earlier lookups, conversion and refill, not just the final storage operation.

## Remaining blind spots and validation

Exact runnable/readiness age, dependency-blocked time, runnable queue inventory,
per-task OS off-CPU causes, account-source latency before the shared overlay,
flush enqueue-to-service time and allocator/RSS ownership remain unknown.
No capacity/ownership counters were added: the inspected boundaries do not
provide a defensible whole-process ownership inventory. Optional measurement
overhead and live explanatory value remain unmeasured.

Local validation on 2026-09-13, with `CC=/usr/bin/clang`,
`CXX=/usr/bin/clang++` and four Cargo build jobs:

- Focused `cargo test -p bm-replay --lib wait_metrics::tests --locked -j4`:
  **3 passed** with default-off configuration. Tests cover process opt-in and
  per-thread sampling, aggregate emission on coordinator unwind, disabled sample
  exclusion, and flush timer unwind emission.
- `BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --lib --locked -j4`:
  **450 passed, 2 ignored**, including actual execution ordering/rejection,
  native scheduler cleanup, barrier failure/panic and hot/cache race regressions.
- `CARGO_BUILD_JOBS=4 make gate`: **passed** formatting, workspace all-targets
  check, Clippy with `-D warnings`, workspace release tests and release build.
  Release replay: **450 passed, 2 ignored**, default-off configuration.
- `git diff --check` passed; `Cargo.toml` and `Cargo.lock` have no changes.

Attempt history: the initial two-job focused run timed out in cold dependencies
at120 seconds and was deferred for a competing build. The resumed four-job run
compiled replay successfully. The first full gate call expired at600 seconds
during replay tests after cold compilation; the cached full rerun passed. No test
failure was observed. Cargo emitted a dependency future-incompatibility notice
for `proc-macro-error2 v2.0.1`; Clippy still passed with warnings denied.
These are local correctness/build checks, not live latency or overhead evidence.
