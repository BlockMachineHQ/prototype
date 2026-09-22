# Store access audit and first measurement slice

## Identity and scope

Local source audit: BM `4f1f62e9cdd61b9bf44efb753bbef50627db35a3`, branch
`bm-store-audit`, initially clean; Agave pin
`81df517003e157faf79b712424ba2c58550f4fd6`. Three research agents independently
examined store internals, replay callers and profiling/evidence. Implementation
described here is an uncommitted change on that base revision.

The operator requested access-pattern research, statistical analysis and a
measurement/optimization plan, then selected proceeding. The session implements
existing-metric reporting, always-on schema-v2 access telemetry and profiler
integration. Local validation and pressure measurements are recorded below;
P1 deployment and the instrumented baseline capture remain pending. No dependency
changes. Current ordering/approval remains owned by
[STATUS](../../STATUS.md); this report does not close RA-G or approve RA-5.

## Source-established demand model

Native account loading can resolve through its transaction-local cache before
calling BM. BM resolution then checks active scratch, retained ancestor deltas,
pinned preimages, rooted hot accounts and the read cache before reaching
`AccountsStore`. The store resolves mutable mmap delta first, then immutable
snapshot index/appendvec. A callback is neither a physical read nor necessarily a
store call. Absence/tombstones stop fallback at the appropriate view.

Production native tasks use singleton transactions, so native account-loader
caching does not span transactions. Candidate repeated-demand classes are readonly
hotspots, ALT table reuse, nonce precheck followed by native loading, ProgramData
checks/loading and preparation/finalization sysvars. These are source-backed
paths, not measured workload frequencies.

Writes proceed through scratch, frozen bank deltas, selected root publication and
the asynchronous flush queue to `commit_slot`. Declared writable accounts,
transaction write events, distinct scratch keys, changed final values, rooted
writes/deletes and physical write bytes are different populations. Root publication
uses the raw frozen delta; filtering unchanged values for the hash fold does not
establish that all unchanged final values avoid storage writes.

Source owners: [callback](../../lib/replay/src/callback.rs),
[native execution](../../lib/replay/src/native_execution.rs),
[observer](../../lib/replay/src/observer.rs),
[overlay](../../lib/replay/src/overlay.rs),
[driver](../../lib/replay/src/driver.rs),
[root publication](../../lib/replay/src/observer_root.rs),
[store](../../lib/store/src/store.rs), [delta](../../lib/store/src/delta.rs).

### Structural cost leads

- Base index: 256 shards, 48-byte entries and sparse jump samples. Actual index
  comparisons and page residency require observation; repeated prefixes widen
  the candidate range.
- Durable reads materialize payloads. Shared `AccountSharedData` clones above
  that boundary must not all be counted as payload copies.
- Delta writes encode a 64-byte header plus payload, then copy the record into
  mmap. Size-class slack and dedicated-segment allocation are separate costs.
- Delta shard read guards extend through payload copying. A fault or large copy
  can delay publication on the same shard. The overlay hot read guard also spans
  fallback resolution.
- Root preimage membership work depends on anchors × keys. Within a staging
  call, a value needing capture is resolved at most once and shared among anchors;
  it is not one underlying read per anchor/key pair.
- A 64-request flush queue is not a byte bound. Background service becomes exposed
  through backpressure, barriers, shared locks or resource interference.

## Historical quantitative evidence

These windows do not describe the audited HEAD and cannot be pooled as a treatment
comparison. Derived values use denominators recorded in the linked reports.

| Evidence | Observation | Attribution limit |
|---|---|---|
| A1 September 13, `7e0679d`, corrected 600-second window | About 59,688 SVM callbacks/s, 14.85 callbacks/transaction; 47,754 cache probes/s, 5,266 misses/s, 88.97% hit fraction; 7.88 µs mean callback elapsed | Cache probes and callbacks have different caller populations; approximately 282 worker-seconds is not removable wall time |
| D1 September 11, `05e83e9`, approximately 300 seconds | 68.95 MiB/s process reads, 13.52 MiB/s writes | Whole-process I/O, not store-specific logical demand |
| A1 September 19 root experiment | Approximately 2,587–2,832 flushed writes/root in after windows | Excludes deletes; asynchronous publication can cross windows |
| Same root experiment, before vs later | Preimages 5.679 → 4.820 ms/root; whole-root partition sum 37.035 → 42.199 ms/root | Different workload/state; lower target cost did not establish whole-root improvement |

Sources: [A1 transition](2026-09-13-a1-transition/README.md),
[D1 monitoring](2026-09-11-d1-storage-independent-replay-monitor.md),
[root experiment](2026-09-19-a1-root-preimage-results.md).
The faster corrected A1 window had a lower cache hit fraction and higher callback
latency/fault rate than its earlier window. Single aggregate counters cannot rank
the replay bottleneck.

## Implemented report contract

`ops/profile-replay-analyze.py` adds a Store demand and space section and structured
`whole_process.store_analysis` output. Each measure retains its sources, endpoint
values/statuses, delta, units, numerator and denominator. Existing source metrics
are explicitly classified as counters or gauges.

Coverage: callback counts/elapsed/rates and loads per replayed transaction;
scratch/hot/base-path rates; cache hits/misses and hit fraction; staged/flushed
writes and per-applied-root interval ratios; flush elapsed and successful
non-checkpoint commit counts; delta live/occupied/capacity gauges, utilization,
slack and allocation reuse; cache occupancy and available disk space.

Invalid/missing/nonfinite/reset evidence remains unavailable. Decreasing gauges
are valid. Zero denominators are explicit. Applied-root ratios require the exact
Tower and supermajority counter series, not frontier distance. Flush elapsed
includes checkpoint requests but the committed-slot count excludes them: the
per-slot measure therefore reports `population_mismatch`, not a numeric latency.

Endpoint-only evidence cannot detect a reset hidden between scrapes. Publication
cadence and asynchronous work can cross capture boundaries. Read-path counters
omit pinned-preimage hits, combine callers, and include cache activity in the
base path. These limitations appear in the report itself.

## Implemented always-on telemetry and profiler integration

Authoritative sources: [store_access.rs](../../lib/replay/src/store_access.rs) and
[analyzer](../../ops/profile-replay-analyze.py). The exact configuration, metric
schemas and report paths are documented in the
[host guide](../development/hosts.md#store-demand-report). There is **no environment
opt-in or runtime flag**. SVM callback results and ALT reads include all view tiers;
root writes/deletes are pre-commit attempts, normalized delete-before-write.

V2 selects keys with a process-keyed Bernoulli probability of 1/64 shared across
scopes and 1/10/60-second tumbling windows. Selected events enter a bounded 16,384
event queue; feed polling sorts timestamps with sequence tie breaks into three
16,384-slot tables, each capped at 8,192 identities. Staging is separately capped
at 16,384 events. Sixteen atomic shards per scope retain the full observed
cumulative population, published as separate `bm_store_access_observed` gauges,
never attached as exact sampled-window totals. The tested storage budget is below
16 MiB excluding recorder allocations; there is no telemetry worker thread.
First-use initialization can block; ordinary producers do not take the consumer
mutex. Nonblocking queue calls are not wait-free latency guarantees.

Schema 2 is explicit in `bm_store_access_window` and `bm_store_access_collection`;
`bm_store_access_scope` and `bm_store_access_reuse` hold selected demand and reuse
buckets. The analyzer emits `whole_process.store_access_analysis` in
`<session>/report/summary.json` and **Working-set and write-coalescing windows** in
HTML, retaining legacy unversioned/v1 semantics separately. Full observed
endpoint deltas use capture-envelope duration, with reset/missing/nonfinite
evidence unavailable; sharded publication is not an atomic event-boundary snapshot.
Collection health and cutoff lag are separate from sampled windows and poll cost.

Drops invalidate windows overlapping the interval since the preceding safe drain;
overflow, pending-at-close and incomplete tails also invalidate estimates. Late
timestamps are sticky session faults: all captured v2 estimates are withheld.
Skipped windows are not evidence of idle demand. Feed exit attempts one bounded
drain; subsequent shutdown/checkpoint activity is excluded. Repeated snapshots
are deduplicated within the export/process identity, conflicts retain variants
without estimates, and a last-published window can predate capture.

Estimates scale selected-key totals by 64. Zero support is sampled uncertainty,
not proof of zero demand; no confidence intervals are provided. Latest/max payload
sums are neither exact RAM/residency nor simultaneous peak memory. Live encoded
root records are `64 + data.len()` bytes and deletes encode none. Estimated
coalescible bytes are `64 × (sampled_encoded_bytes − latest_encoded_bytes)`, an
ideal upper bound, not eligible/successful writes or realizable savings. Reuse
spans SVM/ALT reads; timestamp read-after-write order proves no storage
happens-before, cache miss curve or physical-I/O latency.

### Rejected collection design

The initial global-lock design measured **29.3% event losses** and was rejected.
V2 performs key selection before the bounded queue; unselected events update only
the sharded cumulative counters. This removes producer dependence on window
scanning/publication locks. Loss remains explicit and invalidating rather than
being treated as an unbiased sample.

## Remaining runtime instrumentation design

The earlier research plan remains the follow-up queue below. The implemented
key-demand slice does not supply exhaustive terminal-tier accounting, operation
latency distributions or causal task correlation. Proceed in bounded steps:

1. **Terminal resolution and bytes:** exact operation/outcome counters at the
   account-view and store boundaries; distinct probe counts; payload bytes at
   actual materialization; root writes/deletes and encoded bytes. First cover
   preimage/absence/error gaps and reconcile every terminal path. Use fixed enums
   and bounded accumulators, with no key/slot metric labels.
2. **Context:** carry caller/phase through callback, ALT, direct-write and root
   paths. Carry root origin in queued flush requests. Task context must include
   exact bank/attempt identity; reusable workers must not retain stale context.
   Group native-internal callers honestly unless a separately approved shared
   seam is needed. Do not change native pins incidentally.
3. **Sampled distributions:** randomized operation sampling for depth, size,
   latency and lock wait. Record inclusion probability and losses. Key sampling
   for popularity/reuse is a separate estimator; do not infer it from CPU stacks.
   Avoid per-read logging, allocations, global histogram locks or residency
   syscalls. Keep lock/publication semantics unchanged.
4. **Queue lifecycle and correlation:** enqueue blocking, queued bytes/residence,
   full flush service, allocator events and root/preimage intervals. Optional
   bounded events join monotonic time/TID/task identity with profiler scheduler
   lanes and commit-to-dependent-release edges.
5. **Validation:** terminal-path accounting including errors/tombstones; write
   telescoping/deletes/checkpoints; sample weighting/loss; worker identity reuse;
    matched control versus instrumented overhead. Target at most 1% median
   wall overhead, with uncertainty, tails and memory measured.

The profiler should expose separate request demand, CPU/service cost and exposed
delay. Critical-path models remain models until validated by an intervention.
Matched-input paired blocks should preserve bank lineage, thread settings, cache
state and workload strata. Use block-level confidence intervals, not independent
request assumptions. Measure later roots/reads and retained memory so cost shifts
are visible. Live unmatched windows are observational evidence.

Select optimization only from the resulting dominant cost: ancestry traversal,
materialization/cache behavior, base faults/locality, lock contention, root
preimages, or allocator/write amplification. Checkpoint decode is a separate
startup target. Account optimization remains subject to RA-G and design approval.

## Validation and remaining uncertainty

- `make profile-selftest` passed collector and analyzer checks after report and
  demand-statistic additions.
- After rejecting the checkpoint-mismatched ratio,
  `python3 ops/profile-replay-analyze.py self-test` passed.
- `git diff --check` passed.
- Fixtures cover known counts, missing/reset/nonfinite counters, zero denominators,
  decreasing gauges, inconsistent space, mismatched populations and old exports.

- Local replay suite: **476 passed, 5 ignored**; focused telemetry suite:
  **14 passed, 1 manual pressure-fixture ignore**.
- Local optimized `bm-replay` test-profile pressure fixture: four producers,
  aggregate 60,000 events/s for 62 seconds, **3.72 million events**, **60,138
  selected**, **zero loss**. Producer loop averaged **81 ns/event**, versus
  **4 ns/event** control. Poll mean **69 µs**, maximum **1.694 ms**; valid completed
  windows were **62 / 6 / 1** for the 1/10/60-second tracks. Selected-hot-key loop:
  **394 ns/event**; event-burst loop: **152 ns/event**. These synthetic local
  timings are not P1 observer-overhead or replay-wall acceptance.

### P1 observation and pending deployment

Parent-session read-only inspection at **2026-09-22T08:06:16Z** observed a clean
P1 checkout at `4f1f62e` on `bm-replay-root-cost-experiment`, PID **1336092**, running
executable matching the checkout binary (SHA-256 prefix `5424758a…`), phase **9**,
lag **3098**, zero mismatch and flush errors. This is pre-deployment identity and
health evidence, not the new telemetry baseline.

The operator approved commit/push of `bm-store-audit`, P1 clean stop from the
unchanged checkout, then branch switch, exact-revision Linux gate, restart, wait
for healthy replay and profile. **Deployment, Linux gate and current instrumented
baseline capture remain pending.** Account latency/depth distributions, exhaustive
caller/tier mix, store-specific physical I/O and removable replay wall time remain
unknown; RA-G and RA-5 gates remain independent.
