# D1 depth-2 fresh-run validation: live fix, supply-bound verdict (2026-09-19)

Branch `bm-native-driver-cutover` at `03ef2d5` (pipeline `4cd2126` + in-flight
re-arrival fix `d64711a`/`03ef2d5`), host `bm-eu-d1`, tmux sessions
`bm-d1-pipe-{2,3,4}`, console logs `/tmp/bm-pipe{2,3,4}-console.log`,
run log `~/.blockmachine/logs/bm-20260919T133*.log` (final healthy run).

## Sequence

1. **Operator depth-1 default run** (11:54Z, session 56, default flags: jito,
   4 GiB view, pipeline 1): fresh bootstrap reached near tip and died with
   the documented run-9 class failure `shared RAM budget exhausted`. The
   operator removed `~/.blockmachine` afterwards.
2. **First depth-2 fresh run** (`bm-d1-pipe-2`, 12:30Z, `7333c7c`, 12 GiB
   view + prefetch env + pinned peer + `--replay-pipeline 2`): bootstrap OK,
   restored at 448,411,378 (~1k behind tip), **died on the first worker
   completion** with `Error: Driver(Identity)` ~3 ms after the worker froze
   slot 448,411,379.
3. **Diagnosis**: a duplicate-version or re-emitted completion hint for the
   still-executing slot was submitted to `admit_window`, whose new in-flight
   gate returned `DriverError::Identity`; `live.tick` treats that as fatal.
   The timeline matches exactly (error during execution; `Feed::abort` joins
   the worker; teardown logs appear only after the worker's freeze). The
   synchronous path never had this window. The unclean ledger from this exit
   (plus the operator's 531 GB failed-run artifacts) was removed within the
   authorized fresh-run task; the refusal that followed
   (`FreshSnapshotRequired`, missing clean artifacts) confirmed fail-closed
   behavior.
4. **Fix** (`d64711a`, fmt `03ef2d5`): `Feed::step` defers candidates whose
   slot is currently in flight (`AwaitingData`); after settlement they
   resolve as already-executed or replacement-required. Regression
   `pipeline_rearrival_during_flight_defers_instead_of_failing` drives exact
   and conflicting re-arrivals through the in-flight window. Full local and
   D1 `make gate` green.
5. **Second depth-2 fresh run** (`bm-d1-pipe-4`, 13:39Z): healthy end to end.

## Measurements (depth 2, fresh near-tip restore at 448,426,990)

| 10-min window | Executed | Rate | In-flight (1 s sampling) |
|---|---|---|---|
| 1 (≈14:02) | 289 | 0.48/s | 0 × 47 s, 1 × 13 s, never 2 |
| 2 (≈14:13) | 283 | 0.47/s | 0 × 23 s, 1 × 7 s, never 2 |

- Cluster production ~3.8/s; the gap grew 1.6k → 5.9k during measurement.
- Per-slot execution floor unchanged (511–614 ms `process_single_slot`,
  1.3–2.1k tx/slot); `step_ms=0–1` — the feed idles waiting for data.
- `bm_replay_pipeline_dropped_total` never incremented; duplicate
  confirmations tracked execution (~2 s); roots/refresh/publication clean.
- Clean stop: exit 0, checkpoint published (no dirty marker); the
  pipeline-drained shutdown gate works in production. Store left clean at
  root 448,427,65x.

## Verdict

- **Structural: pass.** Depth-2 pipeline, workers, slot-keyed captures,
  settlement, shutdown drain and the re-arrival fix are all validated live.
- **Throughput: supply-bound, not execution-bound.** With jito forwarding
  only the live tip and repair filling the backlog frontier sequentially
  (~0.5 slots/s), at most one candidate is ever ready; in-flight never
  reaches 2, so depth ≥2 cannot change the catch-up rate in this regime.
  Overlap requires frontier supply at or above the ~1.5–1.9/s execution
  ceiling (~0.55 s/slot). The >3 slots/s gate remains open on BOTH legs:
  supply (repair/turbine fill of the gap) and the per-slot floor (native
  preparation/verification seam decision).
