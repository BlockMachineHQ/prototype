# A1 completed-range replay deployment — September 25, 2026

## Revisions and authorization

Operator requested experimental implementation/landing and explicitly authorized
iterative A1 `make stop` / `make run` towards the replay goal.

- Starting runtime: `3abef09b2ccf7f5458fc6b70889456cdf33ff28d`,
  `experiment/repair-live-intake`, PID 1051095, pane `0:1.1`.
- Deployed runtime: **`85d314f6bc07c845ad5ce9d687d944d174a8e752`**,
  `experiment/incremental-replay`, `/home/bm/prototype`.
- Agave remains **`81df517003e157faf79b712424ba2c58550f4fd6`**.
- New running/checkout executable SHA-256:
  **`43628b89b84c55010e074bea68e277a0f29500549f51e29909d8d48eeae9693f`**.

[Implementation and pre-stop baseline](2026-09-25-completed-range-replay.md).
P1 was not contacted. No perf/sudo capture was performed; observations used the
existing local metrics endpoint, bounded run-log reads and `/proc`.

## Stop, gate and resume

Rechecked the clean worktree, current revision, tmux, process arguments and matching
running/checkout executable before starting `make stop` in tmux from the unchanged
checkout. At **03:39:26.156Z**, the old run recorded a clean checkpoint at
**450233564** and `[bm] exited status=0`. `make stop` confirmed checkpoint reuse;
inspection found nonempty `state.bin`/`meta/resume_checkpoint`, no `delta/dirty` or
`state.bin.tmp`, and no running bm process.

Only then fetched/switched to the published experimental branch. Ran `make gate`
in a login-shell tmux session. It completed at **03:42:07Z**:

- formatting, all-target workspace check and warnings-denied Clippy;
- workspace release tests, including **484 replay passed / five manual ignores**,
  **105 shred passed**, and **nine provenance passed**;
- release build and both profiling selftests.

Evidence files:

- `/home/bm/.blockmachine/logs/incremental-replay-stop-20260925.log`
- `/home/bm/.blockmachine/logs/incremental-replay-85d314f-gate.log`
- `/home/bm/.blockmachine/logs/incremental-replay-85d314f-gate.ok`

Rechecked the clean checkout/store markers and started **`make run`**, default
flags, in **`incremental-replay-run:1.1`**. PID **1087812**, log
**`/home/bm/.blockmachine/logs/bm-20260925T034227Z.log`**.

The store reopened at 03:49:04Z after **396,792 ms**, from the existing checkpoint.
Phase 9 was observed at 03:50:29Z. Reopen and driver initialization generated
approximately 2.6k slots of reported lag; startup was not mistaken for replay
performance. No restart escalation, store replacement or repair was performed.

## Bounded catch-up observation

Metric and `/proc` endpoints sampled **03:51:05.787Z → 03:53:05.794Z**,
**120.0066 seconds**, same PID throughout.

| Quantity | Result |
|---|---:|
| Immediate successful slot attempts | 762 |
| Processed slot advance | 762 |
| Attempt rate | 6.350/s |
| Periodic transaction-counter delta | 815,037 |
| Mean slot lifecycle wall | 108.139 ms/attempt |
| Exclusive slot execution stage | 87.086 ms/attempt |
| Sanitation wall | 8.462 ms/attempt |
| Admission wall | 1.282 ms/attempt |
| Preparation wall | 1.438 ms/attempt |
| Exposed verification join | 0.659 ms/attempt |
| Freeze wall | 9.202 ms/attempt |
| Feed idle | 0 seconds |
| Feed root | 21.267 seconds |
| Process CPU | 5.382 cores average |
| Major faults | +58,212 |
| Endpoint RSS | 51,002,716,160 bytes |
| Reported lag | 2,504 → 2,184 |
| Observed-tip/processed gap | 2,460 → 2,149 |

Bank-hash counters: computed **504,292 → 505,072**, matched **503,673 → 504,450**,
unreconciled **610 → 610**, pending **9 → 12**. Phase 9 at both endpoints, zero
mismatch/flush error, no failed slot attempt recorded in the bracket. Periodic
counter changes (780 computed, 777 matched) differ from immediate attempt counts;
use the latter for lifecycle denominators rather than ignoring publication skew.

Verification performed **43,602 successful operations** across the bracket, about
19 completed ranges per slot at three operations/range. Summed PoH/signature job
wall was 546.48/508.91 ms per slot, **not CPU cost or additive exposed wall**: jobs
overlap and Rayon work stealing can include other nested work in an outer job's
elapsed time. The exposed join tail was only 0.659 ms/slot.

## Comparison limits

The earlier pre-stop bracket on `3abef09` was near tip: 252 attempts in 60.079 s,
122.98-ms slot lifecycle, 105.64-ms exclusive execution stage, 4.14-ms sanitation,
0.91-ms verify tail, 17.563 seconds feed idle, and 12,004 major faults.

The new observed lifecycle mean is about 12% lower, but this is **not a controlled
speedup result**. Input, backlog, cache state, repair demand and sample lengths
differ. The changed `bm_replay_execute_ns_total` includes streamed preparation;
it cannot be directly compared with its prior execution-only meaning. Slot
lifecycle/partitions are the consistent wall boundaries used above. Higher summed
verification-job elapsed time likewise does not establish increased CPU work.

This is bounded Linux/resume/live evidence for the completed-range implementation,
not sustained tip hold, independent full replay parity, resource-pressure acceptance,
or replay before complete-slot arrival.

## Handoff

At **03:54:16.111Z**:

- Clean A1 checkout still `85d314f`; running/checkout digests match.
- PID **1087812**, tmux **`incremental-replay-run:1.1`**, phase 9, left running.
- **505,500 computed = 504,878 matched + 610 unreconciled + 12 pending**.
- Zero mismatch/flush error; no fatal series observed.
- Processed slot **450234998**, observed tip **450236998**, lag gauge **2031**.
- Default `make run` Jito endpoints; normal ledger/snapshot/log directories;
  2,048 shred RAM slots, 2-GiB shred RAM and 4-GiB read cache.

Further documentation commits do not justify pulling or rebuilding this running
checkout. Actual partial intake still requires active-bank identity, resumable
workspace ownership and incremental metadata reservations; it is not enabled by
this deployment.
