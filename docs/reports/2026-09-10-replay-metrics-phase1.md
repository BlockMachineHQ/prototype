# Phase 1 replay metrics — local implementation and validation

## Identity and scope

- Tested local, uncommitted working tree based on
  `e817df28dcbb7e28062da95e4b5ae2772a440597`.
- Agave remains Cargo-pinned to
  `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`.
- Platform: Darwin arm64; `rustc 1.98.1 (48a229cea 2026-09-01)`.
- Local-only task: no hosts, commit or push. Initial worktree was clean; repeated
  diff review preserved the existing driver, STATUS and CHANGELOG work. STATUS
  has no task edit because this instrumentation changes no durable acceptance gate.
- The design owner is [Replay metrics](../design/replay-metrics.md), including
  exact stage boundaries, nesting/overlap, attempt outcomes and benchmark limits.

Final tested source identities (`git hash-object`, Git blob IDs; no objects were
written). These identify the dirty source beyond its base commit:

| File under `lib/replay/src/` | Blob ID |
|---|---|
| `driver.rs` | `99da7e65c17fc4c070365e65c09501f584fe1a0e` |
| `feed.rs` | `f23b61ffbc301ed1606d8b3f0dcf21942bd6f72b` |
| `lib.rs` | `1db4e052ebeafdf41c4bc53d0d4a6dddbe6910b9` |
| `metrics.rs` | `0ad3953b79f9f3d772caabb7c7f960a3b88fbaa0` |
| `observer_root.rs` | `c2fb7e5656197f60da9c183fc72bbe534a1e4022` |
| `svm_metrics.rs` | `a2535f62c7f74e195ea6218163f1cd0b74d6660d` |
| `wall_metrics.rs` | `fec97aab8e3c2d0deeecba02efb18f7b3ea1462f` |

## Implemented

- Closed exclusive feed-loop wall partition with an independently measured
  elapsed denominator, including idle/maintenance/telemetry and terminal errors.
- Nested candidate, exact-parent, slot, verifier, root-coordinator and root-writer
  scopes; explicit root flush-barrier time and exposed verification join tail.
  Scope join error/panic behavior is preserved. Post-execute metric bookkeeping
  is separate from freeze, including when execution fails.
- Completed-attempt denominators include rejection, pressure/no-work deferral,
  early failure and unwind, independently of successful bank counts.
- Fixed thread-local SVM timing aggregation at handler lifetime boundaries,
  retaining all returned-call counts and original units/scopes. Discarded results
  and subsequent handler failure do not lose earlier timing totals.
- Nine native scalar cache deltas at the execution/verifier lifecycle boundary,
  with counted omission of poisoned samples. No entry/eviction-map scans, new
  per-account/transaction clocks or shared timing atomics.

## Checks

Narrow checks preceded the repository gate:

- `cargo test -p bm-replay --release --locked metrics -- --test-threads=1`:
  **8 passed**, manual overhead harness ignored. Includes original SVM
  units/modes/overlap regression, new batched equivalence/unwind test, cache
  delta/poison test, real verifier success/tick/PoH failures, independent
  accounting/re-entry/periodic flush tests, and implicit-join unwind accounting.
- `retained_scope_restores_workspace_on_success_error_panic_cost_and_budget_failure`:
  **passed**, now asserting closed parent metrics and outcomes across its six
  real retained lifecycle arms.
- `selected_root_storage_and_epoch_publication_failures_are_terminal`:
  **passed**, now asserting root accounting/failed attempts with real flush and
  epoch-publication faults, including resumed state.
- `descendant_rebase_capacity_failure_poisoned_writer_cannot_checkpoint`:
  **passed**, now also asserting closed successful root-write accounting.

Final `make gate`: **passed** formatting, workspace all-target check, strict
Clippy, **829 top-level release tests** (446 replay; one additional manual replay
benchmark ignored), doc tests, and workspace release build. Nested subprocess
tests are not double-counted. Final replay suite duration was 44.81 s. The
cooperative-loader poison tests intentionally print caught panics; none failed.
Cargo retains the existing `proc-macro-error2` future-incompatibility notice.

Development failures were corrected: an initially untyped test closure; raw
rendered-series comparison assuming deterministic registry order (now sorted);
formatting; and Clippy's test-module placement/constant-assertion findings. A
full gate passed before final review, then passed again after separating
post-execute bookkeeping from freeze. Final `git diff --check` passed.

## Release overhead experiment

Command:

```sh
cargo test -p bm-replay --release --locked release_overhead_harness -- --ignored --nocapture --test-threads=1
```

The final harness passed after the final gate. Each arm performs 65,536 identical
deterministic arithmetic steps and consumes the same timing tuples, grouped into
64 lifecycle batches. Seven rounds rotate arm order. Both enabled arms assert
all fifteen SVM stage totals and the call denominator; all 21 runs produced
checksum `18047202999356620800`.

| Arm | Minimum ms | Median ms | Maximum ms |
|---|---:|---:|---:|
| Reconstructed existing singleton registry emission | 77.574208 | 78.339917 | 80.646834 |
| Batched SVM + seven representative wall scopes + scalar cache sampling | 0.836833 | 0.847334 | 0.938625 |
| Instrumentation-disabled arithmetic control | 0.121375 | 0.130500 | 0.140500 |

Final raw elapsed nanoseconds, by round (columns are stable even though execution
order rotates):

| Round | Singleton | Batched/new | Disabled |
|---:|---:|---:|---:|
| 0 | 80646834 | 938625 | 130709 |
| 1 | 78931125 | 845541 | 130500 |
| 2 | 78177500 | 862667 | 126667 |
| 3 | 77574208 | 851375 | 121375 |
| 4 | 78339917 | 840625 | 126292 |
| 5 | 78049500 | 836833 | 133416 |
| 6 | 78718458 | 847334 | 140500 |

This establishes a large reduction in registry work for this instrumentation
workload and a nonzero residual above the disabled control. It is **not a replay
speedup or throughput acceptance result**. No real SVM/JIT, worker/coordinator
spawn, concurrent scrape contention, realistic root/deferral rate, Linux/x86
timing or full-replay disabled-control run was measured. The existing arm is a
source-reconstructed emission pattern, not an archived pre-change executable.
The native cache sampling locks are uncontended in this harness. Live and
end-to-end overhead remain unvalidated.
