# Remote host safety

`bm-eu-p1` and `bm-eu-a1` are operator-managed Debian development machines.
P1 is the default test and non-soak diagnostic host; A1 is the default sustained
soak host. This guide defines the repository-side operating boundary. `CLAUDE.md`
defines authorization, and `STATUS.md` owns current runtime state.

## Authority

- Runtime behavior and data-state rules: Rust code and tests.
- Current failures, targets, live-run state, and gates: `STATUS.md`.
- Remote-machine authorization: `CLAUDE.md`.
- Machine facts: `docs/machines/bm-eu-p1.md` and
  `docs/machines/bm-eu-a1.md`.
- Shared firewall source: `ops/hosts/nftables.conf`.
- Revision-specific observations: the reports linked from `STATUS.md`.

`bm-eu-d1` and its historical SSH alias `snapshot` appear in dated evidence but
are not active development-host names or authorization.

## Standing workflow

The standing host scope is the checkout `/home/bm/prototype`, its checked-out
task branch, the Makefile targets below, tmux, and the normal
`/home/bm/.blockmachine` run directories.

- On P1, agents may inspect the host, pull the checked-out task branch, run
  `make gate`, and use tmux-managed `make run`/`make stop` for tests and non-soak
  diagnostics as required.
- On A1, agents may perform the same checkout and gate operations and run
  sustained soaks. A healthy soak may remain running without a fixed duration
  after the agent reports its host, revision, tmux session, log, paths, flags,
  and observed state.
- Checked-in Makefile snapshot, ingress, disk, network, and runtime-data effects
  are within this scope. Non-default endpoints, material transfers outside the
  normal run flow, and operations outside the named checkout and run directories
  require a separate operator decision.
- Within A1's normal run directories, agents may create, replace, or remove
  ordinary clean/fresh paths required by a soak. Dirty, failed, interrupted, and
  unclassified state remains excluded as described below.

Before pulling, gating, or building, inspect the worktree, exact revision, tmux
sessions, and running executable. Never pull, rebuild, or replace a checkout
while its `target/release/bm` is running. End a run only when the task calls for
it, using `make stop` from the same unchanged checkout; never send Ctrl-C to the
`make run` pane or escalate after a stop timeout.

Standing access excludes secrets, package or service changes, firewall
application, host administration, and using either machine for unrelated work.
The shared firewall may be inspected read-only; applying it remains a separate
operator action.

## Stop inputs

The signal policy is implemented in `bin/bm/src/shutdown.rs` and installed before
bootstrap. It requests the existing cancellation/drain path; a request alone is
not proof of clean checkpoint publication.

| Input to bm | Behavior |
|---|---|
| First Ctrl+C / SIGINT | Keep running; prompt for a second press within two seconds. |
| Second SIGINT within two seconds | Request graceful shutdown. An expired window re-arms on the next press. |
| SIGTERM or SIGHUP | Request graceful shutdown immediately, without confirmation. |
| Further handled signals during shutdown | Continue the same shutdown, without escalation. |
| SIGQUIT or other unhandled terminating signals; SIGKILL | Default termination, without a clean-checkpoint guarantee. |

`make run` builds first, then launches bm directly with a SIGINT-trapping shell
and an interrupt-resistant log sink. This protects a running bm's interactive
confirmation; Ctrl+C during the build can still interrupt the build. After a
terminal interrupt, `make` itself may report interruption even when bm finished
cleanly: the log's `[bm] exited status=...` records bm's result. A zero exit alone
is insufficient to authorize reuse; checkpoint checks still apply.

For managed host operations, continue to use `make stop` from a separate shell
in the same unchanged checkout. It sends one direct SIGTERM, waits without
escalation, and verifies the exit/checkpoint. Its Linux `/proc` identity check
requires that the running executable has not been replaced. Run-log and ledger
selection still use the Makefile's configured paths; supply matching overrides
when the run used non-default paths.

Local signal/process-group regression: `python3 ops/test_shutdown.py`. This runs
a synthetic drain using the production signal handler and Makefile, without
launching replay or touching a ledger. It does not validate Linux `/proc` stop
verification or live checkpoint publication.

## Profiling

The profiling harness attaches to an already-running bm; it never stops,
restarts, rebuilds or re-checks-out the target. **Standing host access does not
include it**: `perf record` runs through passwordless `sudo -n`, so each
profiling session requires a separate operator decision naming the host,
revision and purpose, as the D1 sessions did.

Standard flow, in a second tmux pane/window beside the `make run` pane on the
same unchanged checkout:

- `make profile-report` — explicit combined capture, export and render. Uses the
  exact session directory returned by capture, never a later "newest" lookup.
  Produces self-contained HTML, numeric summary, flamegraphs and a Perfetto trace.
  This has the same per-session profiling authorization requirement above.
- `make profile` — full recipe: an unprofiled `baseline` bracket window, a
  `joint` attach (CPU sampling plus scheduler trace plus process-local
  switch stacks), and a `memory` `/proc`+cgroup snapshot, all in one session
  directory under `/home/bm/.blockmachine/logs/profile-<stamp>-<host>`.
  Single modes are available via `PROFILE_MODE=` and bounded 1–30 s windows via
  `PROFILE_SECONDS=` (scheduler parts of `joint` are capped at 10 s).
- `make profile-export` — opt-in on-host decode and BM-filtered `export.json`
  (bounded `sudo perf script`, 128 MiB export cap). An unset `PROFILE_DIR`
  selects the newest `profile-*` session.
- `make profile-render` — on-host self-contained HTML report and numeric
  summary from the session's `export.json`, written to `<session>/report/`
  (derived artifacts only; the raw evidence directory is not modified).
- Locally: `python3 ops/profile-replay-analyze.py fetch <report-dir>
  --remote-directory <session>` then `render <report-dir>` produce flamegraphs,
  Speedscope and Perfetto views for a dated `docs/reports/` entry.

The collector (`ops/profile-replay-capture.py`, driven by
`ops/profile-attach.sh`) is the authority for safety: single-bm discovery,
executable/revision identity, healthy-replay gating (`bm_phase` 9, no fatals),
30 s/384 MiB per-capture and 1.5 GiB per-session output bounds, refusal to
overwrite captures, and sudo restricted to perf. Capture names and shapes are
recorded per capture; the analyzer discovers them from those records, so no
manual capture-name flags are needed for new sessions (explicit flags still
reproduce the historical D1 reports). Raw scheduler traces stay on-host; only
BM-filtered stacks are exported. Both scripts carry `self-test` modes wired
into `make gate` and run no host commands.

### Reading the report

The report covers progress/correctness, every reported lifecycle wall scope,
whole-process CPU, every observed thread role, waits, memory/I/O/pressure and
the captured BM metric families. Scope-local wall percentages are not additive
across nested lifecycles. Per-advanced-slot costs and per-completed-attempt costs
have different denominators; counter publication can straddle capture boundaries.
CPU weights, blocked thread-seconds and foreground wall seconds are separate
accounts, not a combined bottleneck score.

Joint captures share a bounded approximately one-second health/resource sampler.
Its read brackets and samples are retained, including host PSI and cgroup counter
snapshots. CPU samples within the actual observed scheduler overlap have their
own account beside whole-capture CPU. All observed thread lanes are retained;
coarse progress samples are included in the Perfetto export. Application phase
and task markers are not yet emitted, so the scripts cannot reconstruct exact
dependency-ready work, task critical paths or completion-to-dispatch delays.

Older exports render with explicit unavailable fields. Their stack classifications
remain historical; re-export raw evidence to apply the conservative classifier
that distinguishes recognized Rayon sleep from unresolved Rayon synchronization.
The manifest separates checkout revision, executable build ID/digest and tool
identity; a checkout revision alone is not executable-source provenance.

### Store demand report

The HTML report's **Store demand and space** section and
`summary.json` → `whole_process.store_analysis` derive account/cache demand,
write rates, delta-space utilization and allocation reuse from captured metric
endpoints. Source names, numerator/denominator values and validity statuses are
retained. Existing local exports can be rendered again; absent series remain
unavailable rather than zero.

Rates use collector-envelope duration. Callback elapsed is overlapping worker
time, not disk latency or removable replay wall time. Cache and read-path counters
are not an exhaustive SVM-only partition. Per-root writes are interval ratios,
not causally matched root write sets. The checkpoint-inclusive flush timer cannot
be divided by the checkpoint-exclusive committed-slot counter; that measure is
explicitly unavailable with `population_mismatch`. Space gauges describe delta
slabs, not total RSS, snapshot bytes or physical I/O.

Missing, nonfinite, reset and zero-denominator evidence is flagged. Counter resets
hidden between endpoints and feed-publication skew cannot be reconstructed.

**Always-on access telemetry:** `lib/replay/src/store_access.rs` requires no
environment opt-in, CLI flag or runtime configuration. Schema v2 uses process-keyed
Bernoulli **key** selection at 1/64, shared across `svm`, `alt`, `root_attempt`
and process-relative tumbling **1/10/60-second** windows. SVM/ALT include all view
tiers; root events are attempts observed at flush-worker service immediately
before `commit_slot`, after within-bank coalescing. They do not timestamp root
staging or establish successful application/persistence. Selected-key totals are
scaled by 64.
Three 16,384-slot tables each admit at most 8,192 identities; queue and staging
buffer each hold at most 16,384 events. Sixteen counter shards per scope cover
all observed events. The tested storage budget is under 16 MiB, excluding metric
recorder allocations. Feed polling drains/sorts selected events without a telemetry
thread; ordinary producers never take the consumer mutex. Nonblocking queue APIs
do not guarantee bounded producer latency. Feed exit makes one bounded drain and
publishes incomplete tails; subsequent shutdown/checkpoint work is excluded.

All five metric families are gauges:

| Family / labels | Contract |
|---|---|
| `bm_store_access_window{window,field}` | Schema 2, sequence/duration, inclusion probability, support/capacity, completion/validity, drops/overflow/pending/late/skipped evidence |
| `bm_store_access_scope{window,scope,field}` | Selected-key operations, payload/encoded bytes, distinct/latest/max values, reuse/read-after-write counts and scaled estimates |
| `bm_store_access_reuse{window,scope,bucket}` | 64 log2-nanosecond reuse buckets; bucket 0 is zero, 1–62 cover `[2^(b-1),2^b)`, 63 includes the saturated tail |
| `bm_store_access_observed{scope,field}` | Separate full-observed cumulative `observed_ops`, `observed_payload_bytes`, `observed_absent_ops`, `observed_zero_live_ops`, `observed_encoded_bytes` |
| `bm_store_access_collection{field}` | Schema 2, cumulative loss/selected events, queue/buffer/pending/deferred state, capacities, safe-cutoff/poll times, sticky late-event fault and stopped state |

The HTML **Working-set and write-coalescing windows** section and
`<session>/report/summary.json` → `whole_process.store_access_analysis` preserve
windows, collection snapshots and separate observed endpoint deltas/rates. The
analyzer also recognizes legacy unversioned/v1 windows with their original
admitted populations. V2 cumulative observations include unselected events and
are independent of queue admission; they are never exact sampled-window totals.
Rates use capture-envelope seconds and retain publication skew/reset uncertainty.
Snapshots deduplicate only within one export/process identity; conflicts withhold
estimates. Last-published windows can predate capture; missing windows cannot be
reconstructed. Cutoff lag is not poll cost or queue latency.

Drops, overflow, pending-at-close or incomplete tails invalidate window estimates;
late events invalidate all captured v2 estimates as a sticky session fault. Skips
are not idle periods. Zero sampled support does not prove zero demand; estimates
have sampling uncertainty and no confidence intervals. Latest/max payload sums
are not exact RAM, simultaneous peak memory or residency. Encoded live root records
are `64 + data.len()` bytes; deletes encode no record. Coalescible bytes estimate
`64 × (sampled_encoded_bytes − latest_encoded_bytes)`: the ideal reduction from
keeping the last observed action per key within that window, ignoring barriers.
This is a sampled estimate of that policy-specific upper bound, not a statistical
upper confidence bound, eligible/successful writes, realizable savings or permission
to omit writes.
Read-after-write order is not storage happens-before; reuse is neither I/O latency
nor a cache miss curve. See the [store audit](../reports/2026-09-22-store-access-audit.md)
for local pressure evidence and remaining measurement gates.

Eligibility and sampling precision are separate gaps. Published aggregates lack
bank/request identity, modification slots, lifecycle outcomes, barriers, resolving
read versions and allocation ownership; they cannot reconstruct an eligible
fraction. Empty banks and barriers are absent from account events. Treat unknown
eligibility as unknown, not eligible. Shared key selection also makes persistent-key
observations across windows correlated; byte/ratio precision needs per-key moments
and covariance absent from this schema.

A telemetry window is not a feasible write-back horizon. Evaluate queued and
in-flight opportunity under the current source-defined pressure/drain behavior
before proposing longer buffering. Incremental RAM must account for extended
allocation lifetimes versus the baseline, distinct from conservative retained
charges. See the [working-set/coalescing review](../reports/2026-09-22-store-working-set-coalescing-review.md)
for revision-specific constraints and evidence.

Use distinct completion terms: **staged/sealed** overlay publication/submission,
**store-applied** worker completion and watermark advancement, and
**clean-checkpoint persisted/reusable** after controlled shutdown persistence.
`commit_slot` is not a per-slot fsync or rollback-atomic transaction; dirty-store
refusal governs partial failure. A completed request alone does not authorize reuse.

## Data-state rules

Reuse is clean-only. Read `lib/store/src/store.rs`, `bin/bm/src/main.rs`, and the
current `Makefile` before operating a run.

- `make run` no longer forces a fresh snapshot (`35d8c11`); the Makefile owns
  current flags. Reusing a clean checkpoint still requires an explicit task
  decision naming it. Request fresh bootstrap explicitly only when authorized.
- A checkpoint may be reused only after `make stop` verifies clean exit and
  publication and the task explicitly selects reuse.
- A crash, fatal exit, mismatch, interrupted publication, dirty marker, or schema
  incompatibility is a hard stop. Do not reopen, delete, move, repair, or replace
  that state without a new operator decision.
- A running or unclassified pre-existing process blocks checkout mutation and
  runtime-state reuse.
- Successfully consumed local archives may be removed by the runtime. Preserve
  any required master copy outside the run directory.

## Evidence and handoff

Report the exact revision and worktree state, commands, input sources, paths,
flags, resource observations, tmux session, log, process result, runtime
accounting, and dirty/clean state. A durable state, blocker, or gate change
belongs in `STATUS.md`; a landed validation event belongs in `CHANGELOG.md`;
revision-specific evidence belongs in a dated report.
