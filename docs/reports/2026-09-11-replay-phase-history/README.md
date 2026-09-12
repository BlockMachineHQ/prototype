# Replay phase history — 2026-09-11

**[Download the PDF](replay-phase-history.pdf)** — 36 landscape pages, including
all 28 charts, both full matrices, window totals and missing-history coverage.

At the operator's request, only this written report and the PDF are retained.
The supporting HTML, SVG, CSV, JSON and generation script were removed after
validation and PDF export.

## Scope and provenance

Read-only inspection recovered 49 saved sample files from
`/home/bm/.blockmachine/logs/` on P1/A1: `sample-*.json`, `watch-tip-*.jsonl`, and
`monitor-cold-*.jsonl`. Two bootstrap-spanning files lack a valid processed-slot
baseline and are excluded. **47 replay windows remain**, with **15 chronological
milestones per host** selected for the charts. Every recovered timing series is
represented: **90 timers across 28 plots**, plus the complete numeric matrices.

The selected windows span 01:14–15:05 UTC on 2026-09-11. The analysis included
repeated post-patch observations; the main charts use the first named
canary for each feature, explicit cold/pre-rebase baselines, and the longer
catch-up/near-tip/slowdown watches. They are not selected as each build's fastest
window. Before/after windows differ in duration, replayed slots, workload,
cache warm-up and restart history. These are **observational phase costs, not
controlled causal speedup estimates**.

Source-file SHA-256 hashes were recorded during analysis, alongside metric
extracts, snapshot identity and watch summaries; those supporting extracts were
subsequently removed locally. No account contents were collected. Source file
names are not clocks: the watch named `1300` actually
records **14:35–15:05 UTC**. Embedded timestamps own the plotted window labels.

Watch snapshots contain explicit revisions. Other samples contain PID and timing
data but no revision; their revision attribution comes from the file name and
the dated rollout reports. The analysis distinguished these cases. No
historical sample is attributed using the host's current checkout alone.

During this session's identity inspection, both checkouts were clean on
`0.1-replay-perf-catchup`: P1 `c640bf4`, PID 2675478; A1 `84ee9ba`, PID 2300977.
Both processes resolved to `/home/bm/prototype/target/release/bm` and used default
runtime paths. This session only read saved samples and inspected identities.

## Reading the charts

**X-axis:** cumulative feature / observation milestone, in time order. The axis
is categorical: distance between columns is not elapsed clock time. UTC windows
and revisions are printed below each feature label.

**Y-axis:**

```text
phase ms per advanced slot =
    (end phase counter − start phase counter) / 1,000,000
    / (end processed slot − start processed slot)
```

The processed gauge is `bm_replay_shadow_processed_slot`. This denominator
measures useful frontier advancement, not transaction count, banks frozen or
root requests. It includes the cost of attempts/rejections/fork work occurring
in the observation window. Counts have their normal independent publication
cadence. The report intentionally does not reinterpret every timer as time per
successful bank.

The independent overall cost is `monotonic seconds × 1000 / advanced slots`.
Black dots in the feed overview show that cost; bars show the separately
published exclusive feed partition. Their small differences are retained, not
filled using an invented residual phase.

### Phase hierarchy and overlap

Definitions come from [`wall_metrics.rs`](../../../lib/replay/src/wall_metrics.rs)
and emitting code. Metrics sum outcome/mode labels within their named scope.

| Chart | Interpretation |
|---|---|
| Feed | Exclusive top-level wall: supervision, completion, votes, maintenance, selection, root, candidate, telemetry, idle |
| Candidate | Selection, parent lifecycle and integration; nested inside feed candidate |
| Parent | Eligibility, save/install, replay, capture/restore, finish; replay contains slot work |
| Slot | Prepare, sanitize, admission, execute, verification join tail, freeze, post-execute |
| Root | Resolve, apply, publish, retire, rebase, finish |
| Root write | Validation, proof, submit, flush barrier, adoption, oracle, pin, finish; nested inside root application |
| Verify | Tick/PoH/signature verification; runs alongside replay, not added to the slot total |
| SVM execution/loading | Summed worker elapsed, with nested scopes; not CPU time or an additive wall partition |
| SVM compilation/cache | Program-cache, ELF, verifier, JIT and syscall registration; nested worker work |
| Flush | Worker and submission/ack timers; cleanup includes seed; submit includes send; worker total includes service stages |
| Rebase work | Accounts/charge timings and stake worker elapsed; after parallelization, summed stake work is not rebase wall |
| Additional | Every other recovered nanosecond timer, including commit/check, writes, collection, DAG and vote work; mixed overlapping scopes |

Do not add charts together. For example, **SVM JIT is inside cache work**, not an
extra cost to stack on top of the cache total. Some small measured stages round
to 0.000 in the PDF matrix; that does not establish exactly zero cost.

P1/A1 have common y-scales within each corresponding plot. The matrix heatmap scales
each row independently, so color compares a phase across milestones, not costs
between different phases.

### Feature settings and missing history

- The earliest recovered full-phase window is already **after** the original
  cache reuse, scheduler replacement, hot-path cleanup, pure rebase, ranked
  replacement, birth-tracing and ranking-history changes. Their isolated phase
  measurements are **N/A**, explicitly listed in the coverage table. Existing
  cold-load or microbenchmark results cannot fill those whole-replay cells.
- The first column is P1's byte-ranking treatment versus A1's history/audit
  baseline, not two identical configurations. P1 retains byte ranking in later
  reported windows; A1 uses default ranking.
- Payload tier is 1 through scheduler priority, then 3, within the same 8 GiB
  retained limit. Fresh-cold and pre-rebase columns share `bc2f8ef`; bootstrap
  itself is not part of their steady-replay denominator.
- The flush-diagnostic column is `9973d4b` on P1; A1 is still the `4e122fd`
  control. Detailed flush counters are unavailable before instrumentation.
- Zero `cache_seed` when per-account timing is not affirmatively active is
  **N/A**, not evidence of free cache seeding.
- The absence-canary P1 snapshots explicitly record
  `bm_overlay_base_cache_absence_enabled = 1`. A1 remains `84ee9ba`, predating
  that feature; its enablement gauge is unavailable, rather than measured zero.
- Near-tip is an observation interval, not a deployed feature. The full window
  is plotted; the A1 watch contains a sampled minimum gap of two slots.
- Grafana MCP tools were unavailable in this session. Historical cloud queries
  were not used to fill the earlier full-phase gaps.

## What the measured progression shows

Selected values below all use **ms per advanced slot**, including flush commit.
They therefore differ slightly from the earlier reports' ms per root/request.

| Phase | P1 catch-up 09:25–09:55 | P1 slowdown 11:18–11:48 | A1 catch-up 09:25–09:55 | A1 slowdown 11:18–11:48 |
|---|---:|---:|---:|---:|
| Whole candidate lifecycle | 200.6 | 369.0 | 220.9 | 388.5 |
| Entire root lifecycle | 56.6 | 73.8 | 47.9 | 53.6 |
| Idle | 0.0 | 0.0 | 0.0 | 0.0 |
| Overall elapsed | 258.3 | 443.9 | 269.7 | 443.3 |
| Advancement, slots/s | 3.872 | 2.253 | 3.707 | 2.256 |

Candidate processing accounts for about **91% of the overall added elapsed cost
on P1 and 97% on A1** between these windows. That is a decomposition of observed
changes, not a causal workload diagnosis. P1 root cost also rises materially.

Parallel rebase's P1 enclosing wall falls **33.651 → 12.580 ms/advanced slot** in
the immediate canary comparison. It remains about **12–14 ms** through later
windows. P1 flush commit falls **30.078 → 14.135 ms/advanced slot** across the
flush-diagnostic/delta canary windows, then rises to **30.447 ms** during the
heavy slowdown and **35.448 ms** in the 12:35 canary window. The initial savings
cannot be assumed constant as work changes.

### Corrections to the preceding conversational summary

1. **303/321 ms described inner slot execution**, not the whole candidate
   lifecycle. The actual enclosing candidate costs in the 11:18 window are
   **369/388 ms per advanced slot**. The earlier negative-cache report's shorthand
   is narrower than the metric's full candidate scope; this report follows the
   emitting code and raw counters.
2. The earlier statement that absence-cache rollout was pending reflected the
   then-read report, not current host evidence. Recovered P1 samples explicitly
   show the enabled canary at **12:25–12:30** and **12:35–12:50**, followed by a
   later enabled watch. The second window advances **2.441/s**, versus A1's
   **2.374/s** control window; both lose ground. Their different replay inputs
   do **not** establish a causal cache speedup.

## Validation performed before artifact cleanup

Checks include positive monotonic duration, UTC/monotonic agreement, same PID and
revision across snapshots, rejection of decreasing timing counters, nonnegative
finite normalized values, complete plotted-timer coverage, and XML parsing of
all SVGs. All **329 exclusive partition checks** close to floating-point
precision. Independent published rebase values and the sampled two-slot A1
near-tip observation were cross-checked. The two bootstrap-spanning exclusions
were `monitor-cold-bc2f8ef-20260911T0400.jsonl` on P1 and A1. The removed local
measurement extract's SHA-256 was
`b208b6414a03c0ea6cac81f72b4843bfbccb01b81b3ff164e643caf00f572602`.

Browser validation used headed Chrome at 1920×1080: all 28 SVGs render, no page
errors or document-level horizontal overflow, P1/A1/both filtering works, and the
expandable matrix had all 90 timing rows. The exported PDF was read back to
verify that its 36 pages include all charts and both full matrices. The generator
and local extracts are no longer retained for direct reproduction.

Related evidence: [catch-up continuation](../2026-09-11-catchup-continuation.md),
[parallel rebase](../2026-09-11-shared-read-rebase.md),
[delta overwrite](../2026-09-11-delta-overwrite.md),
[absence cache](../2026-09-11-negative-cache-canary.md).
