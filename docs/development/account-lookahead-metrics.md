# Account preparation and direct-read attribution

Enable `BM_REPLAY_WAIT_ATTRIBUTION=1` before starting the process. This uses the
existing process-cached opt-in; it does not enable storage preparation itself.
Storage mode and budgets must be held constant when comparing measurements.

## Measurements

All new series are counters and are emitted only with attribution enabled.
Use interval deltas from one process. Absent series are not evidence of zero cost.

| Metric | Boundary |
|---|---|
| `bm_replay_account_prepare_ns_total` | Slot preparation call before scheduler startup, including errors/unwinds. Successful-slot execute timing already includes this cost. |
| `bm_replay_account_prepare_calls_total` | Corresponding attempts, including errors/unwinds. |
| `bm_replay_account_prepare_keys_total{outcome}` | Lazily visited message-key occurrences: `scratch` skipped privately resident keys, `cached` skipped read-cache entries, `submitted` candidates passed to the store. Not unique keys, physical reads, or a count of the entire slot: budgets can stop iteration early. |
| `bm_store_read_lock_wait_ns_total{purpose,kind}` | Shared reader mutex acquisition, including health-check acquisitions and failed acquisition. |
| `bm_store_read_scratch_wait_ns_total{purpose,kind}` | Payload scratch mutex acquisition. |
| `bm_store_read_io_ns_total{purpose,kind}` | Batch submission-loop start through completion drain; excludes file open, decode/copy, scratch and reader lock acquisition. On early failure/unwind records elapsed attempted work, not cancellation completion. |
| `bm_store_read_requests_total{purpose,kind}` | SQEs queued. Later submission failure can prevent their execution. Emitted once per nonempty batch rather than once per SQE. |
| `bm_store_read_bytes_total{purpose,kind}` | Bytes from successful, bounded CQEs, including short reads. All drained CQEs count even if later validation or decoding fails; an early submission/completion-drain failure may leave bytes uncounted. |
| `bm_store_read_errors_total{purpose,kind}` | One per unsuccessful nonempty `read_ranges` call, including validation failures/unwinds. Excludes failures before entering that function (for example a failed health check). |
| `bm_store_prepare_budget_stops_total{purpose,kind}` | Budget refusal sites, not unique accounts or distinct calls. Large-account refusal can skip an account rather than end the call. |

`purpose` is `demand`, `preparation`, `required_preparation`, or `scan`.
`kind` is `index` or `payload`. Current callers use homogeneous batches.
Required index preparation includes root membership; demand also includes
startup and non-execution callers. These labels describe operations, not lifecycle
phases. Separate bootstrap from steady-state intervals using existing phase
telemetry; do not label all demand time as execution-worker wait.

Mutex durations overlap across threads. Payload scratch can be held while waiting
for the shared reader. These measurements overlap SVM callback and execution
times; they are neither an additive wall-time partition nor pure disk-service time.
The aggregate transport log is now named `snapshot direct read totals`, because
the shared reader handles demand, preparation and scans.

## Cache usefulness

`bm_replay_account_prefetch_cache_total{event}` records:

- `installed`: prefetched cache-entry generation published.
- `used`: first actual cache `load` of that generation; subsequent loads do not
  count again. A preparation `contains` hint does not consume it. Loads may come
  from non-SVM callers too.
- `evicted_unused`: sampled-LRU eviction before its first load.
- `replaced_unused`: replacement by another cache insertion before first load;
  this does not necessarily mean a newer account version.
- `invalidated_unused`: explicit invalidation before first load.
- `rejected_newer_state`: publication refused because hot/delta state shadows
  the prefetched snapshot value; never counted as installed.

One private boolean per existing cache entry tracks provenance; there is no
second key table. Entry overhead remains charged through `size_of<CacheEntry>`
in the existing soft cache budget, including when instrumentation is disabled.
Recorder calls for cache lifecycle outcomes occur after releasing the cache shard
lock. Pending unused entries at cache shutdown are unresolved, not evictions.
Do not divide interval `used` by interval `installed` and call it an exact cohort
hit rate: the two events can occur in different intervals. Exact cohort usefulness
requires tracking outstanding generations through their outcome.

## Comparison protocol

1. Use a fixed transaction/slot input and equivalent disposable starting state;
   record source revision/diff, input hashes, storage mode, worker count, memory
   budgets, cache warmth and instrumentation setting.
2. Compare total elapsed time, inclusive execution ns/slot, preparation ns/call,
   SVM callback load ns/load, direct requests and bytes/slot, demand lock/I/O
   elapsed sums, cache lifecycle outcomes, peak RSS and root flush backlog.
3. Use the same input and enabled attribution in both optimization arms. Separately
   compare enabled/disabled attribution to assess observer cost. Repeat paired
   runs; record failed attempts rather than dropping them from results.
4. Validate bankhash results and reconciliation coverage. A live follow-up also
   needs selected progress against an independently observed tip; the existing
   `bm_replay_lag_slots` is only a gossip-tip/frontier proxy.

Existing headline metrics remain in `lib/replay/src/metrics.rs`. In particular,
`bm_replay_execute_ns_total` includes the current preparation call;
`bm_replay_prepare_slot_ns_total` is driver slot setup, **not** account prefetch.
Success-only slot counters and all-attempt preparation counters have different
populations when slots fail. Counter means cannot yield p95/p99 latency.

These instruments do not measure late-prefetch readiness, exact dependency waits,
next-use distance, or ready transactions blocked on I/O. The current preparation
still finishes before execution dispatch. Choose the optimization from observed
cost: exposed preparation, missed demand reads, reader contention, or non-storage
execution/root work.

Local functional checks and the bounded overhead experiment are recorded in
[the 2026-09-14 report](../reports/2026-09-14-account-lookahead-metrics.md).
