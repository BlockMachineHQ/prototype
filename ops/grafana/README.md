# BM metrics — operator dashboard

Import **[bm-dashboard.json](bm-dashboard.json)** into Grafana and select the
Prometheus datasource and one bm instance. The existing UID, `bm-substrate`, is
preserved. This repository export is the deployable artifact; editing it does not
publish it to Grafana Cloud.

## Reading order

Sections open directly onto metrics. Section guidance is tucked into the **info
tooltip on the first panel** of each row; individual panel tooltips retain their
metric explanations.

| Row | Question | Focus |
|---|---|---|
| 01 | Is bm delivering useful replay? | Signed processed/executed advancement, network pace, net gain, tip distance, change versus the previous equal window, wall cost and fidelity. |
| 02 | Is replay starved, blocked, or busy? | Feed idle/work/wait shares, lifecycle outcomes, missing-parent stall, retained-budget pressure, supply and queue growth. Buffered payloads are not necessarily ready to execute. |
| 03 | Where does replay time go? | Exclusive lifecycle stages, amortized cost per replayed slot/transaction, workload shape, verification overlap and accounting closure. |
| 04 | Is execution scheduling effective? | BM execution-boundary concurrency diagnostics, dispatch work and batch/write shape. |
| 05 | Is repair closing the gaps replay needs? | Target composition and dispatch markers, stale-selection suppression, requests/responses/expiry, peers/budget, hand-off losses and repair completions. |
| 06 | What does the database cost? | Account read paths, cache activity, flush/barrier costs, root rebase, backlog, allocation reuse, fragmentation, retained bytes and disk runway. |
| 07 | Is progress trustworthy and durable? | Exact-hash coverage and age-outs, selection/root events, retained evidence, commitment/admission pressure and invariant events. |
| 08 | What happened during bootstrap and input processing? | Acquisition mode, bootstrap lanes, input funnel, FEC, sibling work and legacy catch-up models. |
| 09 | Where is a particular metric? | Raw metric selector, latest values with all labels, and counter rates. |

The [coverage index](metric-coverage.md) maps statically discoverable production
HELP/TYPE declarations to dedicated panels. Row 09 discovers all exported `bm_*`
names, including optional and dynamically declared instrumentation. Optional
metrics may not exist until first use. A missing series is not a measured zero.

## Time ranges and performance comparisons

- Alloy scrapes every **5 seconds** (operator-confirmed). Dashboard refresh and
  minimum query interval are 5s. Refresh does not create new samples.
- **Smoothing / comparison window** is independent of the time picker: 1m, 5m
  (default), 10m, 15m or 30m. The shortest rate window contains twelve scrape
  intervals. Choose 1m to locate a short effect and 5–15m for sustained behavior.
- Changing the displayed time range does **not** change the rate/derivative
  window or the previous-window offset. Queries do not use `$__rate_interval`,
  `$__interval` or `$__range` to calculate costs or rates.
- Wider ranges may use a coarser display step (2,000 points per series, 5s
  minimum). Values at the same evaluation timestamp retain the same definition;
  zoom in to recover short-lived features skipped at coarse resolution. Legend
  **Mean** is the mean of displayed samples and naturally changes with the visible
  range/resolution; it is not a duration-weighted benchmark. **Last \*** is the last
  non-null sample in that range, not necessarily a fresh/live value.
- Advancement graphs have stable soft-axis references (0–6 slots/s); net gain
  and change use −2 to +2 slots/s. Soft bounds expand for larger observations and
  preserve regressions. Percentage fractions use 0–1 soft bounds. This reduces
  visual exaggeration while keeping outliers visible.
- Liveness uses a fixed **30s** heartbeat window, independent of performance
  smoothing. Check scrape status and phase before interpreting a missing plot.
- **Annotate deployments** using Grafana's built-in dashboard annotations: put
  the revision, instance, configuration/opt-in flags and clean reopen time in the
  annotation. Mark the warm-up interval. Compare stable, similarly shaped work
  on the same host; inspect tx/slot and entries/slot before attributing a speedup.

`Is advancement improving?` subtracts the previous equal window's processed-slot
slope from the current one. A positive change can still leave bm slower than the
network. `Are we closing the gap?` is the separate outcome test. Slot-number slopes
include skips and may regress with selection/retention changes; replay-work
counters measure another population. Startup-window filtering does not provide
perfect restart isolation because there is no exported process/build identity.

## Interpretation boundaries

- The operator reports **300 ms mainnet slots currently active**, with **200 ms
  scheduled for future gate activation**. The dashed ~3.33 slots/s line is current
  nominal pace; the dotted 5 slots/s line is future readiness, not an active
  requirement. These are operator-provided references, not automatic feature-gate
  discovery or measured tip rates. Matching nominal pace provides no catch-up
  headroom. Require sustained positive gain against the observed tip and falling
  lag. Current acceptance and benchmark evidence belong in
  [STATUS.md](../../STATUS.md). A live bm graph cannot establish superiority over
  Agave under different workloads or hardware.
- Stack only exclusive stages **within one scope**. Feed, candidate, parent,
  slot, root and root-write scopes are nested. Execution and verification may
  overlap; summed handler elapsed includes waits and is not CPU time. Per-slot
  and per-transaction ratios are amortized costs, not latency percentiles.
- Idle and buffered work do not classify starvation. Existing metrics lack a
  complete ready-work gauge and exclusive starvation-reason timers. Repair
  responses/completions are not joined to the exact dependency that unblocked
  replay. Request/response ratios are not cohort success probabilities.
- The legacy ETA/progress panels in row 08 use bm's in-process catch-up model;
  work-rate-derived ETA is not a measured processed-frontier closing forecast.
- Agave owns program-cache policy and VM internals. Their internal counters and
  stage timings are no longer re-exported as BM metrics or shown in dedicated
  panels. BM retains execution-boundary elapsed, account I/O, backlog and fidelity
  measurements. Retained account/bank bytes exclude the native program cache and
  are not process RSS. Further driver-specific metrics retire with their callers
  as the live feed moves to native replay.
- Database callback time includes scratch/retained reads. Flush-worker elapsed
  overlaps the coordinator's barrier wait. Physical disk I/O amplification,
  whole-process CPU/RSS and hardware efficiency are not established by these
  application metrics. Node-exporter/cgroup series need verified host label
  mapping before incorporation.
- No fatal/mismatch is necessary but insufficient: pending and aged-out evidence
  matter. Latest exact bank-hash match is not contiguous verified coverage.
  bm-local 52% duplicate confirmation is not Solana's confirmed commitment.
  Root/flush metrics do not certify a clean restart checkpoint.

## Maintaining and validating

Existing panel definitions live in the JSON. `dashboard.py` owns the row layout,
supplemental operator panels and coverage index; regeneration is idempotent and
retains existing panel IDs except explicitly retired duplicate/superseded panels.
Edit supplemental panels in the Python source, then regenerate:

```sh
python3 ops/grafana/dashboard.py --write
python3 ops/grafana/dashboard.py --check
```

Full PromQL syntax/type validation additionally requires `promql-parser` (tested
with 0.10.0); for example, in an isolated environment:

```sh
uv run --with promql-parser==0.10.0 ops/grafana/dashboard.py --check --promql
```

Checks cover unique IDs, panel bounds/overlap, idempotence, known source metric
names, counter/gauge rate misuse, fixed cadence, range-independent query windows
and coverage-index freshness. They do not prove live labels, samples, datasource
mapping or semantics of every possible result. Validate the imported dashboard
against the selected datasource after publication.
