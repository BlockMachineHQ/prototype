# BM metrics — local operator-dashboard validation

Date: 2026-09-11. Dashboard revision: v23 working-tree source on
`0.1-replay-perf-catchup`, base `bc2f8ef`. This is synthetic UI/query validation,
not live P1/A1 evidence or a replay speedup claim. Concurrent replay-code changes
were outside the dashboard work.

## Artifact and conditions

- Export: `ops/grafana/bm-dashboard.json`; title **BM metrics**, UID `bm-substrate`.
- Layout and validation: `ops/grafana/dashboard.py`.
- Operator interpretation: `ops/grafana/README.md`; source-to-panel navigation:
  `ops/grafana/metric-coverage.md`.
- Local macOS/OrbStack containers: Grafana 12.1.1 and Prometheus 3.5.0.
  PromQL parser 0.10.0 in an isolated temporary Python environment.
- Local endpoints: Grafana `127.0.0.1:3300`, Prometheus `127.0.0.1:39090`.
  Grafana preview explicitly prefixed **SYNTHETIC PREVIEW**; no production
  telemetry, credentials or Cloud dashboard writes were used.

## Checks and results

1. **Structural/source checks:** 148 unique panel/row IDs; grid bounds and sibling
   non-overlap; idempotent generation; 421 parsed PromQL expressions; all 251
   statically discovered production HELP/TYPE families have dedicated queries.
   Raw explorer selects exported `bm_*` names with labels intact. The lightweight
   HELP scanner is not exhaustive for dynamic Rust declarations.
2. **Time semantics:** 5s minimum interval/refresh; explicit 1m/5m/10m/15m/30m
   performance window, default 5m; fixed 30s heartbeat rates. Queries reject
   range-dependent `$__rate_interval`, `$__interval` and `$__range` calculations.
3. **Real Prometheus execution:** all 421 expressions succeeded. Sixteen were
   empty because the synthetic fixture intentionally did not populate every
   optional label combination; absence is not evidence of a live query defect
   or proof of production label coverage.
4. **Golden progress scenario:** one hour of 5s samples; processed and executed
   slot advancement is 2/s for the first half and 4/s for the second. Observed
   vote/live-tip advancement remains 3.1/s. The dashboard reports the expected
   2→4 advancement and −1.1→+0.9 net gain at stable points on either side. These
   synthetic rates are independent of the current/future nominal reference lines.
5. **Zoom and resolution invariance:** compared the main advancement, gain, lag,
   work, feed-share, normalized feed/slot/root-write costs, and previous-window
   change queries at 1h versus 20m ranges and 5s versus 30s steps. **18,049 shared
   series/timestamps had identical values.** Wider views still omit intermediate
   evaluations; displayed-sample legend means can change with range/resolution.
6. **Missing instance:** processed advancement returns no series, not a fabricated
   zero, for an instance absent from the fixture.
7. **Grafana UI:** imported and rendered locally in a headed 1920×1080 browser.
   Checked overview curves, current/future nominal references, annotation markers,
   row collapse/expansion and the repair section. Browser page-error collection
   was empty during inspection. The preview contains a synthetic step annotation,
   not a deployment claim.

The fixture used `promtool tsdb create-blocks-from openmetrics` to backfill the
hour, then exercised queries through Prometheus's HTTP API. The final fixture
ended at Unix time 1789096559; 303 series and 218,463 samples were loaded. Fixtures
and screenshots were temporary local artifacts, not repository product inputs.

## Validation failures corrected during development

- The stricter interval check found legacy target-bearing panels with no
  top-level Prometheus datasource declaration. Cadence is now applied to all
  target-bearing panels.
- An idempotence check caught three legacy panels that acquired a custom field
  configuration on only the second pass. Timeseries defaults now normalize in
  one pass.
- An early fixture generator matched `slots_per_sec` as an absolute slot marker.
  Corrected the synthetic fixture and reloaded it before final checks; this was
  not a production dashboard-query defect.

## Remaining boundaries

Cloud import and live datasource/label verification are pending. The dashboard
does not add runtime instrumentation: exact starvation attribution, ready-work
cardinality, repair-to-unblock joins, process/build identity, and verified mapping
to host CPU/RSS/I/O telemetry remain unavailable. Current 300ms and future 200ms
references are operator-reported, not independently detected feature activation.
Application counters cannot establish a controlled bm-versus-Agave speedup.
