# Replay throughput sample, targets and performance iteration 1

## Sample evidence (Grafana, read-only)

- Window: 2026-09-10 ~15:35–15:37 UTC; five-minute rates, ten-minute progress
  window; Prometheus via Grafana Cloud (`grafanacloud-prom`), selectors
  `instance=bm-eu-{p1,a1}`.
- Host binaries were operator-reported latest branch builds; executable
  identities were not independently verified in this session.
- Host telemetry samples were 80–107 s stale at query time; CPU/disk/fault
  rates are normalized to observed counter deltas and are approximate.
- Different replay positions/workloads; not a controlled hardware comparison.

| Measurement | P1 (12 vCPU) | A1 (16 vCPU) |
|---|---:|---:|
| Reported replay speed | 1.47 slots/s | 1.88 slots/s |
| Tip-estimator cadence | 3.17 slots/s | 3.19 slots/s |
| Lag over 10 min | 28,445 → 29,247 | 19,795 → 20,567 |
| Candidate lifecycle / feed wall | 76.2% | 78.5% |
| Root processing / feed wall | 23.6% | 21.3% |
| — descendant rebase (subset) | 12.7% | 10.4% |
| — root flush barrier (subset) | 6.6% | 7.1% |
| Explicit feed idle | 0% | 0% |
| CPU executing (normalized) | ~30.3% | ~23.7% |
| Available / total RAM | 17.5 / 31.3 GiB | 49.8 / 62.8 GiB |
| vda read / write | 25.7 / 7.2 MiB/s | 10.3 / 7.3 MiB/s |
| Major faults per second | ~260 | ~156 |
| CPU PSI some / IO PSI / memory PSI | 8.0 / 1.5 / 0.2% | 5.4 / 0.5 / 0.2% |

P1 five-minute SVM-call aggregation (worker-elapsed, nested, not CPU):
`call` 1.90 worker-s/s, `program_cache` 0.69, `execute` 1.53, `load` 0.33,
`account_lookup` 0.32, `vm_execute_inner` 0.68.

Later the same day A1 showed a temporary frontier stall (17 → 27 → 47 s)
correlated with candidate `no_work` and root `no_target` outcomes, recovering
to ~0.1 s; the outcome labels are too broad to attribute a cause. It is
recorded separately from the continuously executing window above.

## Targets

Operator target cadence: **300 ms/slot = 3.33 slots/s** (planning target, not a
protocol-constant change). Measured cluster tip cadence in the same window was
~3.1–3.2 slots/s.

| Gate | Target |
|---|---|
| Keep pace | sustain frontier advancement ≥ 3.33 slots/s (≥ measured cluster rate if higher) |
| Catch up | sustained advancement above cluster rate with falling lag |
| Hold tip | existing near-tip hold gate, no upward lag trend |
| Sustained acceptance | existing 48-hour gate |
| Unchanged | exact replay outcomes, root progress, caps, failure semantics |

Frontier slot advancement is measured separately from banks frozen/s (skips
and fork work make them different quantities). Required catch-up rate =
cluster rate + gap ÷ allowed catch-up time.

## Audit summary (pinned Agave `f03c7c3` vs bm `f1747b8`)

Ranked findings from the read-only comparison (research task
`ses_f7400c7c6ffexiKUd9OetOwtp3`; full transcript in operator session):

1. Rebase reconstructs retained stake/branch state per surviving descendant
   (`frozen_banks.rs:420-454`, `stakes.rs:472-639`); Agave roots shared
   AccountsDb history without descendant workspace reinstalls.
2. Every applied root synchronously drains the flush worker
   (`observer_root.rs:389-420`, `overlay.rs:1257-1289`) — bm store-safety
   design, not a removable wait.
3. Private per-candidate program-cache recreation loses native cross-bank
   residency; misses are not necessarily recompilation (rediscovery path).
4. bm recreates the coordinator/handlers per nonempty candidate and bounds
   running tasks to handler width; native reuses scheduler sessions and queues
   runnable work ahead of handlers (`unified-scheduler-pool/src/lib.rs`).
5. Redundant per-bank work: duplicated original-entry admission, eager
   per-transaction fatal-evidence clones, unconditional stakes write-lock per
   successfully loaded account.
6. Locks: stakes RwLock acquired unconditionally per loaded account;
   scratch/bankhash/status mutexes converge otherwise-disjoint commits (contention unmeasured).

## Iteration 1 changes (this revision)

1. **Stakes fast path** (`stakes.rs try_check_and_store`): one shared read
   guard returns early for accounts owned by neither stake nor vote program
   that are not current members — provably no-op in every phase (stable-phase
   preliminary early-return and owner-dispatch else branch are both no-ops for
   that case). Members and program-owned accounts take the unchanged path.
2. **Lazy fatal-evidence transaction recovery** (`feed.rs sanitize_entry`):
   the failing transaction is recovered by serial index from the borrowed
   original entry instead of eagerly cloning every healthy transaction;
   evidence bytes identical (the SDK visits the single entry's transactions
   serially in order).
3. **Single original-entry admission** (`feed.rs`): removed the duplicate
   `check_entry_batch` loop at dataflow start; `replay_slot` already runs the
   identical pure check before DAG locksets and cost admission.
4. **Rebase decomposition instrumentation** (`driver.rs`):
   `bm_replay_rebase_detail_ns_total{stage=accounts|stakes|charge}` and
   `bm_replay_rebase_detail_total{stage=descendants|stakes_undo_entries|stakes_override_keys}`
   to split the next live sample's rebase cost before any stake round-trip
   rewrite (that rewrite has cross-root history invariants and is deferred
   until this data exists).

## Validation

- New regression `unrelated_non_member_store_skips_stake_state_entirely`
  pins fast-path semantics (no delta/undo/exception for unrelated non-members;
  member owner-transition still records exceptions; stake-owned accounts still
  update).
- Full local `make gate` passed (formatting, all-target check, strict Clippy,
  829+ top-level release tests incl. 447 replay, doc tests, release build).
  One initial gate run had a single flaky failure under parallel load that did
  not recur on two full reruns.
- No host was accessed for these changes. Live speedup is not yet measured;
  the next host sample owns that evidence.
