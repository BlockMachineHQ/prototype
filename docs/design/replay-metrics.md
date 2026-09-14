# Replay metrics: Phase 1 accounting and aggregation

**Document class:** superseded SVM-direct instrumentation design and validation
record. The wall-stage, SVM aggregation, native-cache sample series and overhead
harness below were retired with that engine; they are not current metric APIs
or validation commands. Current native replay boundary definitions and emission
helpers live in [`lib/replay/src/metrics.rs`](../../lib/replay/src/metrics.rs),
with callers in `driver.rs`, `bridge.rs`, and `live.rs`. Current names use
`bm_replay_*`, replacing the cutover's `bm_native_*` prefix. Native execution,
root application, commitment publication and checkpoint receipt remain distinct.
[STATUS](../../STATUS.md) owns throughput and acceptance gates.

## Historical Phase 1 contract

This was the operator-approved Phase 1 scope
from the metrics research handoff `ses_f74820fb7ffexOI5b4BDzALiC2`. That session's
full transcript was unavailable to the implementation toolset; the operator's
explicit Phase 1 requirements supplied the implementation contract.

## Wall accounting

`bm_replay_wall_stage_ns_total{scope,stage}` partitions each lifecycle into
exclusive, fixed stages. `bm_replay_wall_elapsed_ns_total{scope}` measures the
same interval independently, from its initial `Instant`, **not from the stage
sum**. All values are nanoseconds, accumulated with saturation. At completed
emission boundaries the stage sum equals elapsed for that scope. No unclassified
gap is manufactured by subtracting overlapping timers.

The `Wall` accumulator has nine scalar buckets and static labels. Stage changes
only read the clock and update local scalars. Emission happens on scope exit,
including `?`, early returns and unwinds; the long-lived feed scope also flushes
once per iteration. There are no new transaction/account clocks, shared timing
atomics, dynamic labels, account/cache scans, or singleton registry calls on
the production SVM timing path.

| Scope | Fixed stages and boundaries |
|---|---|
| `feed` | `supervision`: heartbeat, exit/drain, flush health, prefilter and retention guard; `completion`: bounded completion intake; `votes`: bounded gossip intake; `maintenance`: heal/trim/window root/spool ancestry and inter-bank bookkeeping; `selection`: repair/processed selection before root application; `root`: complete root coordinator calls; `candidate`: candidate calls and successful profile/DAG submission; `telemetry`: logging/metric emission; `idle`: actual sleep plus wake-up/loop transition |
| `candidate` | `selection`: health/admission checks, work/window decode and exact-parent resolution, including no-work/pressure; `parent`: the complete scoped parent attempt; `integration`: frozen-bank/evidence/HSF/commitment/repair integration, rejection or deferral handling |
| `parent` | `eligibility`: health and exact-parent checks; `save`: speculative workspace setup/private processor reconstruction; `install`: parent branch/status/epoch installation; `replay`: replay callback including slot preparation/execution/freeze; `capture`: state, stakes, account view and compiled-cache retention; `restore`: failed-status cleanup, rejected-capture extraction and canonical restoration; `finish`: post-restore checks and result handling |
| `slot` | `prepare`: initial hash check, prepare-slot and environment setup; `sanitize`: all-entry sanitation; `admission`: entry checks, retained scheduling metadata, locksets and cost admission; `execute`: verifier spawn and execution scheduler/handlers through join and cleanup; `verify_join_tail`: remaining explicit or implicit verification join; `post_execute`: scalar cache sample emission and execution-result propagation; `freeze`: freeze, vote projection and outcome construction |
| `verify` | `ticks`, `poh`, `signatures`: the existing checks in unchanged order. Early failure leaves later stages at zero; the independent elapsed is the overall verifier wall interval |
| `root` | `resolve`: commitment-lock acquisition, evidence health, confirmed/finalized catch-up publication and source/path resolution; `apply`: root writer call; `publish`: finality/account/root events and fork/tower updates; `retire`: frozen-root replacement and execution retirement; `rebase`: retained descendant rebase; `finish`: final retirement/tracker/metric updates |
| `root_write` | `validate`: health, identities, authorization, ancestry and confirmation checks; `oracle_proof`: identity-qualified proof construction/verification; `submit`: materialize/sort/submit existing winner deltas; `flush_barrier`: wait for all submitted writes; `adopt`: rooted workspace adoption; `oracle`: rooted computed/vote reconciliation; `pin`: new rooted bank pin; `finish`: result/poison handling |

Stage transitions use one timestamp for both adjacent stages; ordinary local
destructors/bookkeeping belong to the currently active stage. Final metric
emission is outside its own measurement, but inside an enclosing lifecycle when
one exists. Feed periodic emission is charged to `telemetry` on the next flush.
The feed interval starts just before its loop and ends immediately after the
loop result, **excluding** bootstrap/thread-pool construction, terminal DAG
metric draining, writer checkpoint finish, and main's shutdown joins.

### Nesting and overlap

Only stages **within the same scope** are additive. Candidate includes parent;
parent includes slot; root includes root_write. Their sums cannot be added to
feed elapsed. The verification worker runs concurrently with slot execution.
Its overall/stage wall includes waiting for its Rayon work; it is not CPU time.
`slot/verify_join_tail` measures the feed's exposed tail, not total verification
cost. It includes scoped-thread cleanup and can be nonzero even if verification
already finished. A drop guard switches to the tail on execution unwind before
the enclosing scope joins, preserving the original result/panic precedence.
Failed execution never enters `freeze` just to emit cache metrics.

Legacy success-only `SlotProfile` metrics retain their existing scope. They are
not denominators for these all-attempt wall series. Compare a stage's delta to
its own scope's elapsed delta; use sufficiently long common scrape windows.
The registry does not atomically publish a group of counters: scrapes during a
flush, a running long stage, or staggered worker exits can temporarily disagree.
There is no claim that an in-progress, unflushed stage appears continuously.

## Attempts and deferrals

`bm_replay_wall_attempts_total{scope,outcome}` counts every completed lifecycle,
including failure/unwind. Its default is `failed`; successful outcomes are only
set after relevant fallible work completes. Summing outcomes is the all-attempt
denominator, never just the successful frozen-bank count.

- Candidate outcomes distinguish `high_water`, `no_work`, `selection_capacity`,
  `parent_deferred`, `execution_capacity`, `rejected`, `frozen`, and `failed`.
  `rejected` is successfully handled protocol/overcost rejection; subsequent
  integration failure is still `failed`.
- Parent distinguishes `ineligible`, `busy`, `deferred`, `ok`, `failed`. `ok`
  means its callback/capture/restore returned an outcome; the outcome can carry
  an overcost rejection rather than a retained frozen bank.
- Root distinguishes `no_target`, `deferred`, `applied`, `failed`; root_write
  distinguishes `repeated`, `applied`, `failed`.
- Slot, verifier and feed distinguish `ok`/`failed`. Feed attempts count loop
  **sessions**, while the existing heartbeat counter counts loop iterations.

## SVM aggregation

Existing `bm_replay_svm_timing_ns_total{stage,mode}` and
`bm_replay_svm_timing_batches_total{mode}` keep their names, modes, units and
scopes. The call count still counts returned calls, **not worker flushes**.
Already-returned SVM details are accumulated before transaction-result rejection
or retention refusal. Each scoped dataflow handler owns a thread-local fixed
two-mode, fifteen-stage array and two counts. Handler exit flushes once per
nonempty mode, including cancelled/disconnected/error/panic exits. A failed or
discarded result channel cannot discard that handler's earlier returned timings.
The panicking SVM call itself supplies no output and remains excluded.
Non-worker direct callers have a singleton lifecycle; production execution uses
the scoped handler guard. No shutdown-only unbounded buffer is introduced.

Pinned SVM `ExecuteUs` includes program-cache work, filtering and execution;
`ProgramCacheUs` includes loading/compilation/locks/cooperative waits. ELF,
verification, JIT, executor/VM and inner execution details are nested. Account
lookup overlaps multiple scopes. Neither the stage sum nor summed concurrent
calls is slot wall or CPU time. Only emission cadence changes.

## Native cache scalar samples

`bm_replay_native_cache_events_total{stat}` exports deltas of nine public native
scalars: hits, misses, reloads, insertions, lost insertions, replacements,
one-hit wonders, orphan prunes and environment prunes. The exact cache `Arc` is
sampled before execution/verifier spawn and after their scope joins (also on
error/unwind). The interval excludes seeding, epoch setup and post-freeze
retention propagation. It does not reset native counters or inspect entries.

`bm_replay_native_cache_samples_total{outcome}` distinguishes complete `ok`
samples from `poisoned` samples, which are omitted rather than recovering a
poisoned cache. A healthy cache sampled after failed execution still contributes
its scalar deltas. Native hits/misses count extraction results, not transactions,
unique programs, compiled rediscovery success, or compilation counts. Evictions
and per-program statistics require an index/map walk and are intentionally not
exported here.

Source inspection used the Cargo-selected Agave
`f03c7c3521c2fea0ca44507739ad7b1bf0afd374`: `svm/src/transaction_processor.rs`,
`program-runtime/src/loaded_programs.rs`, and `program_metrics.rs`. Pins and
protocol behavior are unchanged.

## Validation plan and evidence

Local checks must establish:

1. Independent elapsed equals exclusive stages across re-entry, periodic
   flushing, early failure and unwind; nested scopes are checked individually.
2. Real verifier failure skips later stages; retained parent restoration and
   root flush/publication failures still emit closed accounting and attempts.
3. Singleton and batched SVM emission produce identical labelled totals across
   both modes; no timing series is registered during batched calls; unwind keeps
   earlier returned calls. Existing SVM unit/scoping and replay output tests pass.
4. Native samples export deltas, exclude preexisting counters, and omit poison.
5. The full repository gate passes after the narrow regressions.

Manual release overhead harness:

```sh
cargo test -p bm-replay --release --locked release_overhead_harness -- --ignored --nocapture --test-threads=1
```

Seven rounds rotate three arms over identical 64-by-1024 deterministic arithmetic
workloads and timing tuples: reconstructed existing singleton registry emission,
batched emission plus representative transitions/emission for all seven new wall
scopes and native scalar sampling, and instrumentation-disabled control. Each
arm checks the identical checksum; both enabled arms check every SVM stage total
and the 65,536-call denominator. Setup and rendering are outside the measured
interval; registry registration/emission is inside. No runtime disable flag or
second replay implementation is added.

This is an **instrumentation microbenchmark**, not before/after full replay. It
does not execute real transactions, JIT, worker/coordinator thread scheduling,
competing scrapes, or mainnet root/deferral frequencies. The old arm reconstructs
the prior emission pattern from source rather than running an archived binary.
Scalar reads are uncontended; synthetic lifecycle transitions do not model
verification overlap. A usable full-replay disabled-control workload was not
implemented, so end-to-end and x86 overhead/throughput acceptance remain open.
Revision-specific local results: [Phase 1 validation report](../reports/2026-09-10-replay-metrics-phase1.md).
