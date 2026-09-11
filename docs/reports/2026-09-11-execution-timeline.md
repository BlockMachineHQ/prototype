# Execution research and bounded timelines — 2026-09-11

Operator requested fresh research weighing all landed changes and measurements,
then continued optimization/monitoring until tip while offline. Research reviewed
84ee9ba, the reports, callers/tests and verified Agave f03c7c3.

## Research disposition

Remaining candidate execution, not feed idle, dominates. Root rebase and delta
commit have demonstrated stage reductions. Three research targets: parallel
preparation, exact-bank program warming, and duplicate registry bookkeeping.
Existing SVM-weighted dependency DAG includes cache/read waits and is not an
unavoidable CPU-only critical path. Sleeping bmReplayExec pool threads are not
proof that bmReplayFlow handlers are unused.

Two experiments were screened and removed without production changes:

- Parallel entry sanitation:4096 signed legacy transfers,20 measured samples,
  alternating order. Four-worker medians~2.9→1.5ms for singleton entries and
  ~2.6→0.9ms for eight512-transaction entries. Only1–2ms saved locally; existing
  helpers/ALT loader publish failure diagnostics inside worker candidates, so
  semantic refactoring needs additional proof. Not selected now.
- Registry fast paths:512-entry,128-round release benchmark78.746→38.094ms,
  only~0.318ms saved/round. Both shortcut variants delayed reclaimable weak
  metadata charges; a real on_load then refused a receipt eager pruning admitted.
  Quota-boundary differential failed. Removed, no production change.

Exact-bank program warming remains a proposal, not implemented. It needs a
measured critical-path benefit and native loader/cooperative/visibility/lease
proof, excluding slot-writable program/backing accounts and preserving failures.

## Finite timeline diagnostic

Configuration:

```sh
BM_REPLAY_TIMELINE_SLOTS=16
BM_REPLAY_TIMELINE_SKIP=256
BM_REPLAY_TIMELINE_DIR=/home/bm/.blockmachine/logs
```

Disabled by default. Up to64 finite selections; up to8192 tasks and2097152
resolved key requests per bank; warm-up150–1000000 successful banks. Refused,
oversized or failed selections consume attempts. Worker event payloads are owned,
collected after join, and captured under an upfront retention reservation that
includes metadata and a256MiB output allowance while preserving publication
reserve. Valid short operator configuration is assumed; environment Strings
are allocated before validation, so this is not an arbitrary-config allocation
bound. Instrumented banks can affect timing/resource admission and are diagnostic.

Public bank/block/version identity, raw transaction positions, resolved key access,
handler ID and dispatch/check/SVM/collect/commit/send/receive/deschedule events
are captured. Timestamps are monotonic nanoseconds from capture origin; native
ExecuteTimings remain microseconds. Native cache time includes cooperative waits
and overlaps native execution/detail times. No transaction/account contents or
private keys are recorded.

Capped streaming JSONL uses exclusive partial files, followed by non-overwriting
publication after retained success/final error arbitration. Failed/overcost banks
produce no complete trace; I/O failure warns and disables further evidence. Output
is byte-bounded, not latency-bounded or fsync-durable. Captured windows exclude
initial key-copy setup and are selected successful samples, not all runtime work.

`ops/replay-timeline.py` validates timing/handler/dependency order, reconstructs
RAW/WAR/WAW edges and computes full-handler/SVM critical paths plus optimistic
fixed-observation cache-removal models. These are not end-to-end bank latency or
predicted speedups. Queue waits overlap between tasks; do not add them as wall time.

Full local gate passed475 replay tests,4 ignored; five focused timeline tests,
held-handler real-SVM on/off/reservation-refused comparison, Python self-test,
and independent source review passed. No new diagnostic transaction clocks,
allocations or locks on the disabled generic payload path; bank option checks
remain. P1 capture deployment pending.

## Current runtime observations

Both84ee9ba, same cache settings.07:16–07:26UTC samples:
P1 3.154/s, lag9131→9155; A1 3.453/s, lag7578→7415. Unreconciled+2/+4,
mismatch/prefetch/flush0; retained6.702/6.700GB at window end. At07:55UTC:
P1 PID1827251 processed446097100, lag8234, unreconciled60;
A1 PID2300977 processed446099280, lag6057, unreconciled61. Both now gained
ground over that interval; full tip acceptance and oracle coverage remain open.

## P1 capture and analysis

P1 clean-stopped84ee9ba07:59:40UTC; checkpoint SHA256
`95dbb3a03e30fb79e2f71333e5f17e30f8be45e89d715bb7658683882e54cb3e`.
Linux gate passedc22cbd1 and same-store resume used the selected16/256 diagnostic
settings in `bm-p1-c22cbd1`, PID2058697. Cache and seed timing settings unchanged.
Sixteen complete JSONL files under logs/, slots446098377–446098392, total
14,815,603 bytes. All passed the analyzer's event/handler/dependency checks.

Mean across these selected instrumented banks:

| Model/observation | ms |
|---|---:|
| Dispatch to last deschedule |191.012|
| Handler-service lock DAG |170.165|
| Handler-service fixed-handler plus lock DAG |179.923|
| Optimistic cache-removal lock DAG |116.419|
| Optimistic cache-removal fixed-handler DAG |144.765|
| Cache elapsed on original service critical path |61.126|
| JIT subset on that path |13.771|

The change in the longest path matters: subtracting the original-path cache sum
does not equal the recomputed model reduction. Compiler work, cooperative waits
and loader/account costs overlap; these are not predicted recoverable milliseconds.
Finite capture has ended; no ongoing transaction tracing/IO remains.

Cold warming review returnedNO-GO: pinned cooperative load claims have no public
cancel path; loader failures mix verification/JIT errors; optional new compilation
lacks a proven pre-allocation/lifetime charge, including global JIT allocator reuse.
Account pre-resolution also lacks bounded pre-admission in current get/cache APIs;
hint-only page advice is technically possible but unbenchmarked and not enabled.
No production behavior was changed by these rejected research paths.

P1/A1 08:13–08:28 samples advanced3.659/3.717 slots/s with lag-447/-515.
08:31–09:01 samples advanced3.599/4.130, lag-794/-1743. Both mismatch/prefetch/
flush0; retained ends6.665/6.678GB. Evidence `sample-loop-{p1,a1}-0815.json` and
`sample-loop-{p1,a1}-0830.json` under the respective logs/ directory.
09:25–09:55 two-minute `watch-tip-{p1,a1}-0915.jsonl` samples further reduced
processed gaps6225→4979 and1594→644. Both still short of tip. Growing age-outs
are covered by the [late-vote reproduction](2026-09-11-late-oracle-projection-repro.md).
