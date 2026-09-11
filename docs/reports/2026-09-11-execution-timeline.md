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
