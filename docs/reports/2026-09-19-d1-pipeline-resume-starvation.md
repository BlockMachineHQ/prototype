# D1 pipeline-depth-2 resume run: structural validation, repair starvation, unclean stop (2026-09-19)

Branch `bm-native-driver-cutover` at `4cd2126` ("feat: bounded concurrent
replay slot pipeline (default depth 1)"), host `bm-eu-d1`, tmux session
`bm-d1-pipe-1`, console log `/tmp/bm-pipe1-console.log`, run log
`~/.blockmachine/logs/bm-20260919T080518Z.log`.

## Setup

- Local `make gate` green at `4cd2126` (previous entry); D1 pulled the same
  revision and a full D1 `make gate` passed (`GATE_EXIT=0`, 29 ok suites,
  release build; `/tmp/bm-gate-pipeline.log`).
- Resumed the clean run-17 store (`~/.blockmachine/ledger`, root ≈ 448235,4xx)
  with the documented turbine profile plus the new flag:
  `--ingress turbine --gossip-host 0.0.0.0:8002 --repair-port 9001`,
  `--shred-ram-slots 2048 --shred-ram-bytes 2147483648`,
  `--account-view-bytes 12884901888`,
  `--snapshot-peer GMy4Pj5RfTgQURCcejQ5f1wvZ7vBPR2za3YduN5bJCB7@89.42.231.33:8899`,
  `--tvu-recv-buffer-bytes 8388608`, `--replay-exec-threads 12`,
  **`--replay-pipeline 2`**, env `BM_INDEX_PREFETCH_BYTES=33554432`,
  `BM_BASE_PREFETCH_BYTES=268435456`.
- Startup resumed normally (bank frozen 448236191, native replay running at
  slot 448236191, 12 handlers, shred_version 50093).

## Result

**Structural validation of the pipeline passed; a throughput measurement was
not possible because the resumed gap is repair-starved.**

- Pipeline engaged: `bm_replay_pipeline_in_flight_slots` reached 1 during
  sampling (depth-2 overlap requires two simultaneously ready candidates,
  which a data-starved frontier almost never supplies — pending completion
  hints sit at the live tip, not at the frontier).
- `bm_replay_pipeline_dropped_total` never incremented (no root-pruned
  attempts). Roots, refresh, publication and duplicate confirmations tracked
  execution normally; no replay/policy/notification errors in the log.
- Execution floor unchanged when data arrived: 26 slow-slot observations
  (`process_single_slot` > 500 ms) with the usual per-slot cost; `step_ms=0`
  in wait observations (the feed is not the latency).

**Catch-up rate collapsed with gap depth, independent of replay:**

| Window (10 min) | Executed slots | Rate |
|---|---|---|
| 1 (~08:10) | 29 | 0.048/s |
| 2 (~08:30) | 11 | 0.018/s |

The resumed root was ~115k slots behind the live tip (store idle since
run 17, ~10 h earlier). Pending completion hints (600 → 3.4k → 8.4k during
the run) are concentrated at the live turbine tip; the backlog fills only
via scattered repair (~1.5k requests/s, ~1k responses/s over ~5.3k target
slots, ~596k missing shreds), which completes frontier slots at
~0.02–0.06 slots/s. The prior 1.2–1.3 slots/s baseline was measured from a
~15k-slot gap with the spool prefilled. Repair behavior is untouched by
`4cd2126` (bm-shred not modified).

## Shutdown deviation (crawl symptom, pre-existing class)

`make stop` sent SIGTERM; the native confirmed-root drain ran to its 600 s
timeout and bm exited `Error: Handoff("native confirmed-root drain timed
out")` with status 1 — the same crawl-symptom failure documented in the
2026-09-18 report ("did not recur once replay was healthy"). No checkpoint
was published.

**Store state after this run:** `delta/dirty` marker written at 08:05;
`state.bin` unchanged from run 17's clean publication. The store is in the
interrupted/dirty class and is **excluded from reuse**; reopening, deleting,
or replacing it requires a new operator decision.

## Next-step options (operator decision)

1. Fresh near-tip bootstrap on D1 (replaces the now-dirty store) and rerun
   with `--replay-pipeline 2` at a ~15k-class gap — the only configuration in
   which depth-2 throughput can actually be measured against the 1.2–1.3/s
   baseline.
2. Leave D1 idle; measure depth-2 on a small-gap resume elsewhere/later.

The >3 slots/s catch-up gate remains open; at large gaps repair supply, not
replay, is the binding constraint.
