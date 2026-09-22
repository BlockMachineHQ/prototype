# P1 store-access telemetry deployment and profile

## Identity and procedure

- BM deployed: `42433355546b70e71ff6a16f339c2a9f85c79f5f`, branch `bm-store-audit`.
- Agave: `81df517003e157faf79b712424ba2c58550f4fd6`, unchanged.
- P1 old revision: `4f1f62e9cdd61b9bf44efb753bbef50627db35a3`, clean checkout,
  old PID 1336092, executable/checkout SHA-256
  `5424758a7f85228462e2a8266d00ae70dc85171deea170fe598544b44951ec9d`.
- Operator authorized publication and deployment to `bm-store-audit`, clean stop,
  same-store resume, warmup and profiling. `make stop` ran before checkout mutation.
- Clean checkpoint: **449327962**, September 22 **08:49:16.454543Z**;
  exit status zero and checkpoint/marker checks passed.
- P1 switched to the published branch and `git pull --ff-only` confirmed current
  head. Exact-revision Linux `make gate` passed, including profiling selftests.
- `make run` resumed the same clean store with default flags in tmux
  `store-audit-run:1.1`, PID **1358666**; log
  `/home/bm/.blockmachine/logs/bm-20260922T085350Z.log`.
- Running executable and checkout binary SHA-256 agree:
  `763e625e013d09175847539230cd835d3bcbb91a3555c42050a1b76ee4b78988`.
- Reopen: 27,202 ms. Paths: `/home/bm/.blockmachine/ledger` and
  `/home/bm/.blockmachine/snapshots`; read-cache budget 4 GiB, shred RAM budget
  2 GiB/2,048 slots. No telemetry enable flag: collection is always on.

## Capture artifacts

After roughly five minutes of healthy replay, `make profile-report` completed:

`/home/bm/.blockmachine/logs/profile-20260922T090039Z-bm-eu-p1`

| Capture | UTC bracket | Result |
|---|---|---|
| Baseline | 09:00:39.810149–09:01:09.918476 | 30.108 seconds, unprofiled |
| CPU collector envelope | 09:01:10.327357–09:01:53.506137 | Includes attach/teardown; requested 30 seconds |
| Scheduler | 09:01:10.326950–09:01:22.375125 | Requested 10 seconds |
| Switch stacks | 09:01:10.325906–09:01:23.380366 | Requested 10 seconds |
| Memory | From 09:01:55 | smaps rollup and cgroup snapshot |

All capture commands returned zero without output-bound stops. Export/render
completed successfully. Raw scheduler/perf data remain on P1. Local filtered
artifacts: [numeric summary](summary.json) and
[compressed self-contained HTML report](index.html.gz). Decompress the latter to
open it in a browser; the unchanged HTML also remains at the on-host report path.
Compression reduces the approximately 80 MiB HTML to 5.3 MiB for repository storage.

SHA-256:

- `summary.json`: `4cca2a8caf7f35d54328e7cc4818d6e797914eb45fd4a8c039aee26d9f0842e5`
- `index.html.gz`: `aa492174a04fa0dc9f9d92af83323e2e1c7d411fbc9126755468e1b8c848f08b`
- Original/decompressed HTML: `72e4b5c45c8e59f0d11c0c6fecee0179ee90f9c4d703ef8e2f43ba8f58653e6e`

This is repair-driven replay: direct-ingress tip was zero after resume. There is
no matched instrumentation-off P1 comparison. Perf decoding runs after capture
and consumes resources; later progress must not be confused with the capture.

## Read working set and write repetition

All **45 deduplicated windows** in the export are complete/valid: 37 one-second,
six ten-second and two sixty-second windows. No conflicting variants, drops,
overflow, late events or skipped windows were found. The sampling probability is
1/64 per key, shared across scopes and durations. Tables occupy 5,898,240 bytes;
the bounded channel, staging buffer and recorder are additional.

The table selects the last complete window of each track. They are separate,
overlapping observations, not a sum or a synchronized cache-capacity curve.

| Track / sequence | Sampled SVM ops / keys | Estimated distinct SVM keys | Latest SVM payload MiB | Sampled read reuse | Ideal root encoded-byte reduction |
|---|---:|---:|---:|---:|---:|
| 1s / 387 | 328 / 93 | 5,952 | 79.04 | 71.65% | 64.42% |
| 10s / 37 | 5,082 / 510 | 32,640 | 91.87 | 89.96% | 73.86% |
| 60s / 5 | 27,772 / 1,728 | 110,592 | 413.68 | 93.78% | 84.70% |

The earlier 60s window (sequence 4) estimates 119,744 SVM keys and 435.79 MiB
latest payload, with 93.02% sampled read reuse and 89.01% ideal root encoded-byte
reduction. Sequence 4 was already published at capture start. Sequence 5 first
appears in the 09:01:25.187351Z resource sample. The runtime has no absolute window
origin in this schema: these are observation timestamps, not exact window bounds.

For 60s sequence 5:

- SVM: 26,044 reused sampled reads / 27,772 sampled reads. Reuse is same-key
  observation across SVM/ALT, not a measured cache hit. SVM includes all view tiers.
- ALT: 732 sampled reads across 78 selected keys, estimated 4,992 keys and
  29.34 MiB payload; 89.48% sampled reuse. SVM and ALT scopes can overlap.
- Root attempts: 10,694 operations across 1,376 selected keys. Repeated encoded
  bytes estimate **2,093.20 MiB**, versus **320.33 MiB** of latest encoded values.
  The ideal difference is **1,772.88 MiB (84.70%)**. These are attempts, not
  successful durable writes, and deletes encode no account record.
- Exact sampled arithmetic: `1 - 5,248,227 / 34,295,013 = 84.6968%`.
  Scaled difference: `64 * (34,295,013 - 5,248,227) = 1,858,994,304 bytes`.
- 21,303 sampled SVM reads followed a sampled root attempt for the same identity
  within the window. This is producer timestamp order, not storage happens-before.

**Interpretation:** substantial repetition makes bounded write-back/coalescing a
useful design candidate. This upper bound does not prove intermediate versions
can be discarded: visibility, pinned views, deletes, root ordering and checkpoint
contracts still govern eligibility. These point estimates have no confidence
intervals. Large-account and hot-key sampling variance can be substantial; a
roughly 414 MiB latest-payload estimate does not establish a sufficient RAM cache.
It excludes metadata, indexes, retained versions, allocations and other callers.

## Full observed demand and physical resources

The CPU collector envelope has the following **cumulative full-population endpoint
deltas**, separate from sampled windows. Publication and atomic snapshots are not
transactional across fields.

| Scope | Operations | Payload bytes | Encoded bytes | Rate |
|---|---:|---:|---:|---|
| SVM | 1,848,892 | 438,482,763,566 | Not applicable | 42,819 ops/s; 10.155 GB/s logical payload |
| ALT | 41,146 | 241,617,776 | Not applicable | 953 ops/s; 5.596 MB/s logical payload |
| Root attempt | 381,842 | 1,223,188,983 | 1,246,677,687 | 8,843 ops/s; 28.872 MB/s encoded |

SVM includes 100,207 absent and 268,149 live zero-payload observations. Root attempts
include 14,831 delete/zero-lamport and 129,251 live zero-payload operations.
Logical payload counts repeated reads of shared/resident data: **10.155 GB/s is
neither disk throughput nor measured copying**. It must not be reconciled with
sampled-window bytes by assuming the windows are contemporaneous exact populations.

Legacy callback mean: 14.546 microseconds; shared-cache hit fraction: 90.56%.
These use different populations/publication boundaries from the new observations.
Legacy staged/flushed-write rates: 11,623 / 8,424 per second.

CPU-envelope process reads were **2,278,137,856 bytes (50.32 MiB/s)** and writes
**675,446,784 bytes (14.92 MiB/s)**, with 22,458 major faults. These are process-wide
kernel I/O, not bm-store-only logical traffic. RSS was 22.489 → 22.070 GiB; anonymous
RSS 7.043 → 7.168 GiB; file RSS 15.446 → 14.902 GiB. Read-cache occupancy was
1.110 → 1.168 GiB of its 4 GiB budget. Delta live bytes were 0.873 → 0.877 GiB,
occupied slabs 1.207 → 1.212 GiB and capacity 4.122 GiB. These quantities overlap
and must not be summed into a memory requirement.

## Cost attribution and limitations

CPU sampling: 5,593 samples over 29.984 seconds, 114.143 summed sampled CPU-seconds.
Account-resolution/loading classification was **8.24%**, flush-thread category
**1.16%**, verification **21.81%**, other/unclassified **46.43%** and unresolved/
generated leaves **16.88%**. These categories are not a complete store-cost account.

Ten handlers over the 10.014-second scheduler span were running 16.33%, runnable
4.77%, sleeping 75.31%, uninterruptible 2.44%, unknown 1.15%. Matched handler waits
included 74.706 thread-seconds unresolved futex and 2.401 thread-seconds file paging.
Futex waits include parking and unknown causes; they are not proven contention.
Task markers/critical-path reconstruction and matched-input overhead acceptance
remain absent. No percentage of replay slowdown is attributed to bm-store here.

Baseline advanced 103 slots in 30.108 seconds (3.42 slots/s); the CPU envelope
advanced 143 in 43.179 seconds (3.31 slots/s). Lag grew 2,798 → 2,806 in baseline
and 2,806 → 2,827 in the CPU envelope. This is not an instrumentation-on/off test:
always-on telemetry was active in both, workloads differ, and CPU envelope duration
includes attachment/teardown. No catch-up-headroom claim follows from these windows.

The original captured HTML's legacy-counter caveat says byte demand is unavailable
too broadly; its separate v2 locality section does contain logical bytes and sampled
footprints. The subsequent analyzer prose corrects that scope. Captured artifacts
are retained unchanged. Exact materialization, all-caller/tier coverage and latency/
depth distributions still remain unmeasured. The unavailable flush ns/slot ratio
and missing supermajority-root denominator are intentional, not filled with zero.

## Handoff

At **2026-09-22 09:14:03Z**, P1 still ran PID **1358666**, clean checkout
`4243335`, tmux `store-audit-run:1.1`, phase 9. Processed slot **449332119**, tip
**449335059**, lag **2,940**. Oracle accounting:

`17,139 computed = 17,101 matched + 18 unreconciled + 20 computed pending`.

This is **4,099 additional matches** since the old leg's clean stop, and four
additional unreconciled age-outs. Zero mismatches, flush errors and prefetch faults.
All last-published window tracks were valid with no loss, overflow or late events;
838,721 sampled events had been collected. Direct-ingress tip remained zero.

Left running. No pull/build/restart is needed for the evidence-only follow-up.
RA-G/RA-5 approval, sustained replay acceptance and oracle-coverage gates remain open.
Next analytical target is the semantic eligibility and memory ownership of repeated
root writes, with sample-precision checks before proposing an account-layer change.

Operational logs remain in `/home/bm/.blockmachine/logs/`:
`store-audit-stop-20260922.log`, `store-audit-gate-4243335.log`, and
`store-audit-profile-4243335.log`, each with a corresponding zero `.exit` file.
