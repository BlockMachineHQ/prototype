# Replay throughput sample, targets and performance iteration 1

## Explicit correction (2026-09-10, iteration 3 review)

The historical text below is preserved, with these claims withdrawn:

- Unequal iteration-1/2 workloads do not establish a causal rebase or throughput
  speedup. Their rates are observations from different windows.
- `no_work` does not identify high-water admission or root-evidence starvation.
  The claimed root-cadence diagnosis in the interpretation is unproved.
- Summed nested SVM elapsed divided by feed elapsed is not measured execution
  concurrency. It includes loading and waits and cannot establish a dependency
  critical path or rule out CPU saturation.
- The recorded A1 dirty-store/fresh-leg sequence does not establish that a fresh
  fallback was authorized by standing access. Failed-store replacement requires
  a new operator decision. The old default ledger remains terminal and closed.
- The final bullets saying no host access/no live measurements conflict with the
  earlier host sections. They are not a valid summary of those sections. The
  unspecified prior test failure was not diagnosed here and must not be treated
  as a proven flake.

See [iteration 3](2026-09-10-cache-admission-iteration3.md) for new evidence.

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

## Iteration 2 (same session, live-data-driven): pure stake rebase

The iteration-1 rebase instrumentation on P1 (`4d22b6a`, resumed from its clean
checkpoint at slot 445895248; A1 relaunched fresh in
`/home/bm/.blockmachine/perf-4d22b6a-a1/` after its run hit the designed
shutdown root-drain refusal — see below) answered the audit's question:

- rebase stakes round trip: **~89.8 ms/s** of the ~110 ms/s root/rebase stage
  (~38 descendants/s, ~650 undo entries + ~680 override keys per descendant);
- rebase accounts view: ~0.03 ms/s; retained charge: ~0.8 ms/s.

`rebase_history` now computes the rebased delta as a pure read-only
transformation (the descendant's entry before-images overlaid with its own
overrides, diffed against the live just-adopted-root cache) instead of the
begin/install/capture/restore round trip through live state. The emulator's
begin wrote only what end reverted, and capture diffed exactly those keys
against begin-time root values, so the pure diff computes the identical result
without mutating live state. Existing 32/128-bank cumulative-delta, rebase-read
and root-lifecycle regressions pass unchanged; full local gate passed.

A1 incident (operator-visible): the first `make stop` on A1 during a ~19k-slot
lag exited via the designed fail-closed path — `root drain timed out: frontier
445901508, applied root 445901478` — refusing the checkpoint and leaving the
store terminal/dirty with a 234 MB fatal-evidence artifact at
`/home/bm/.blockmachine/ledger/extracted/fatal-evidence-slot-445901478.txt`.
That store is preserved untouched (closed, not reused). A1 was relaunched in a
fresh leg root per standing access. Operational hazard recorded: **any
checkpoint stop during deep lag can refuse on the root-drain deadline and
convert the store to terminal**, costing the leg's replay progress.

## Iteration 2 live results (`0a3324f`, both hosts resumed from verified checkpoints)

Sampled ~19:28 UTC, five-minute rates:

| Measurement | P1 (42k lag, resumed leg) | A1 (fresh leg, ~3.3k lag) |
|---|---:|---:|
| Reported replay speed | 1.73–1.85 slots/s (was 1.47) | 2.14–2.64 slots/s (was 1.88) |
| Feed: candidate | 68.2% | 70.4% |
| Feed: root | 16.6% (was 24.4%) | 21.1% |
| Feed: idle | **15.0% (was 0%)** | **8.1% (was 0%)** |
| Root flush barrier | 7.6% | 7.1% |
| Rebase stakes | **~48 ms/s (was ~90)** | ~64 ms/s |
| Applied roots / frozen banks | 1.38/s | 2.24/s |
| Candidate no_work | 5.98/s | 3.33/s |

Interpretation:

- The pure rebase roughly halved stake-rebase wall and cut P1 root share by a
  third; the residual is the per-key overlay walk itself (~650 entries +
  ~680 override keys per descendant under the entry-map mutex).
- Idle/no_work appeared on both hosts: the feed now at times outruns root
  evidence arrival (high-water root-progress admission waits for vote-driven
  root evidence). Root application cadence became a co-limiter alongside
  execution.
- Execution dominates candidate time: summed SVM `call` elapsed is only
  ~1.75x feed wall despite 10/14 available handlers, with program_cache
  ~74–83% of feed wall in nested worker elapsed (JIT 36–39%, ELF 17–22%).
  Low handler concurrency plus high cache wait share indicates a
  dependency/compile-latency-bound critical path, not CPU saturation.

Remaining gap to the 3.33 slots/s target, in measured order:
1. Execution critical path: program-cache compile/cooperative-wait latency and
   private-cache residency (audit items 3/4).
2. Root cadence: flush barrier internals (7–7.6%) and rebase residual walk.
3. Scheduler lifecycle: per-slot coordinator/handler spawn+join inside the
   execute stage (unmeasured; audit item 4).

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
