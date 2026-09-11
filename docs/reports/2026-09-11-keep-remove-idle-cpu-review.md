# Keep/remove review and idle CPU — 2026-09-11

Independent research was requested after fresh cold restarts, with special focus
on idle CPU. It reviewed b844ca7, actual callers/tests and the verified Agave
f03c7c3 pin, the current evidence reports and user-owned phase-history artifacts.
It made no source or host changes. Fresh bootstrap/first replay observations below
come from the parent agent; the researcher did not independently measure them.

## Disposition

| Work | Decision and basis |
|---|---|
| Runtime imports, fees, rent/sysvars/rewards, builtins/migrations | Keep: fidelity corrections and named regressions, not removable performance overhead. Broader epoch parity remains open. |
| Snapshot verification, account-lock/duplicate admission, signatures/PoH/ticks | Keep: validity gates. Profile execution overlap rather than remove checks. |
| Append-vec-major verification fold | Keep: observed wedge fix, mainnet-scale completion; separate from steady replay. |
| Applied/served root split, retained view/registry/finalized-pin fixes | Keep: correctness and ownership/progress fixes; long-run/serving-floor/restart acceptance remains open. |
| Vote lifetime, ancestry, typed errors, rejection repair | Keep: fail-closed correctness. Incomplete duplicate/dead-bank recovery remains explicit. |
| Post-root repair refresh | Keep: regression reproduces the outage; later measured idle dropped to zero. |
| Native scheduler and incremental unblocked-first admission | Keep: same-input dispatch/output proof; no isolated live percentage claim. |
| Shared-read stake rebase | Keep: Linux differential and targeted live enclosing-wall reduction, preserving pressure/error ordering. |
| Delta same-placement overwrite | Keep: Linux benchmark and live commit reduction; single-writer and dirty/reader contracts remain mandatory. |
| Exact-parent/verified reuse and ranked selection | Keep mechanisms; evaluate marginal policy effects with residency held fixed. |
| Weak frozen seeds, bounded residency, mandatory leases | Leading candidate, keep behind current canary validation.133→39 x86 JIT fixture is not mainnet throughput proof. |
| Tier3 allocation | Hold fixed for comparison. Source default remains tier1; selected runs use2.625GiB inside8GiB retained. |
| Ranking history | Provisional keep; retain merge-ambiguity suppression while history exists. Needs marginal measurement under residency. |
| Byte-aware ranking | Experimental only; first policy-removal candidate if controlled whole-bank benefit fails. Load-count gain alone is insufficient. |
| Negative caching | Opt-in pending net live benefit. Keep shard-locked accounting correction independently. Watch unique misses and positive-cache displacement. |
| Batched SVM/wall/flush metrics | Keep bounded attribution; measure their own overhead rather than equating feed telemetry wall with total instrumentation. |
| Birth tracing, finite timeline, per-account seed clocks | Keep capability opt-in/finite. Retire ongoing expensive collection after its question is answered at a selected configuration change. |
| Audit removals, dashboard and phase history | Keep corrections/provenance; missing historical evidence stays unavailable. |
| Rejected pointer shortcut, registry fast paths, sanitation screen, speculative warming and index hints | Leave rejected/deferred until new measured evidence and semantics/ownership proof justify reconsideration. |
| Late-oracle repros | Keep explicitly ignored known-failure evidence; bounded persistent ownership/context is a correctness priority. |

## What idle CPU means

Process CPU seconds/elapsed, overlapping worker wall time and service-weighted
dependency paths are different quantities. Sleeping `bmReplayExec` workers during
SVM execution is expected: `bmReplayFlow` handlers execute/commit, while Exec is
used for finalization and rebase; Verify serves verification. More worker threads
can increase cooperative waits without shortening the loader or account chain.

Historical16-bank timelines had mean191ms dispatch→last-deschedule,170ms
handler-service dependency path and180ms including observed handler assignment.
The original path contained61ms cache elapsed, including14ms JIT. These are
overlapping wall scopes and optimistic models, not a pure-compute lower bound.

The corrected11:18 slowdown showed full candidate369/388ms per advanced slot;
303/321ms were inner slot execution. Candidate work accounted for most of the
increase. Low global I/O wait cannot exclude page waits on one critical handler;
futex names alone cannot distinguish normal parking from contention.

The next decisive measurement is per-handler CPU versus wall on the actual
dependency path, with fault/context-switch counts and bounded on/off-CPU evidence.
Accept higher useful throughput and smaller lag, not simply busier CPUs. Better
residency can reduce both elapsed latency and CPU consumed.

## Candidates for controlled subtraction

1. Diagnostic DAG lockset copying/calculation is distinct from scheduler locks.
   It can run inline on fallback. Measure sampled/opt-in collection without
   removing correctness locks; historical scale is only a few ms per bank.
2. Estimated-cost evidence pass warns/counts separately from actual executed-cost
   enforcement. Profile before making it diagnostic-only; keep actual enforcement.
3. Per-account seed clocks can be disabled at a selected change after attribution;
   the whole seeding duration is useful work plus clocks, not removable overhead.
4. Test-only legacy ownership controls and harness seams are not runtime waste.
   Preserve them while they provide differential/negative coverage.

## CPU-aware finite diagnostic

The existing bounded timeline now emits schema2 with Linux
`CLOCK_THREAD_CPUTIME_ID` samples only at worker-owned stages1–10. Coordinator
events use no thread CPU clock. Unsupported/error/overflow readings remain null.
The analyzer accepts legacy schema1 and CPU-only schema2, validates per-handler
domains/monotonicity, and withholds CPU paths if data is incomplete. CPU-only
dependency/handler models do not predict achievable wall latency.

Two `getrusage(RUSAGE_THREAD)` boundaries additionally capture minflt/majflt and
voluntary/involuntary switches. Counts on full workloads and critical chains are
reported separately. They are counts, not causal waiting durations. Wall-minus-CPU
can include scheduling, locks, faults and probe skew, not just I/O.

Actual Event size is included in precharge;64 selections/8192 tasks/256MiB output
limits remain. Disabled generic hooks do not make clock/syscalls. Enabled tasks
add10 CPU-clock reads,2 rusage reads and probe timing/domain work. Probe wall
measurements are not total instrumentation overhead; captured windows are excluded
from throughput claims. A Linux-only direct edge to already-locked libc0.2.189
was added; dependency package versions and Agave pins did not change.

Full local gate489 replay passed,7 ignored; analyzer compatibility/negative tests,
eight timeline tests and independent source review passed. Linux gate and finite
P1 runtime capture are the next validation. The first fresh P1/reference windows
remain slow, so residency has not been promoted to A1 or declared a speedup.

## Continuing priorities

- Verify the fresh residency canary with consecutive replay windows after bootstrap.
- Attribute critical-path waiting before worker-width or lifetime redesign.
- Compare policies with equal settings and same inputs; the P1/A1 fresh pair has
  different revisions, snapshots, ranking/absence/seed settings and hardware.
- Preserve the late-oracle coverage failure separately from zero mismatch evidence.
- Keep pressure, epoch/restart, independent parity and sustained tip gates open
  until their own evidence is obtained.
