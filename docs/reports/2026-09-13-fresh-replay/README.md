# Fresh 7e0679d replay monitoring — 2026-09-13 UTC

Operator scope: exact-PID P1/A1 read-only monitoring and authorized profiling;
own monitoring only. Evidence edits confined to this directory. Active inspection
began 00:09:04 UTC, deadline 00:39:04 UTC or first paired five-minute replay sample.

**Result:** first paired five-minute replay sample completed at 00:30:28 UTC.
P1 3.362 slots/s, A1 3.604 slots/s; both outran observed tip and shrank their
processed gaps in this window. Image/capitalization and bank-hash self-checks
passed on both. P1 1006 computed=1006 matched; A1 1878=1876 matched+2 pending;
mismatch/age-out/prefetch/flush errors zero. Early catch-up evidence only.

## Verified identity and telemetry handoff

Both clean checkouts: `7e0679de99391b611533f61cf8c24039ea894aaf`.
Both `/proc/PID/exe` SHA-256:
`244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
Executable `/home/bm/prototype/target/release/bm`, 43,722,344 bytes.
Checkout identity and binary hash are separate assertions, not a reproducible-build proof.

| | P1 | A1 |
|---|---|---|
| Exact PID | 1734615 | 2689309 |
| Start ticks (100 Hz) | 44085098 | 32580547 |
| Run-log first timestamp | 00:05:20.258135Z | 00:01:59.436226Z |
| BM tmux | bm-p1-fresh-7e0679d | bm-a1-7e0679d-fresh |
| Run log under `/home/bm/.blockmachine/logs/` | bm-20260913T000520Z.log | bm-20260913T000159Z.log |
| Wait-attribution environment | BM_REPLAY_WAIT_ATTRIBUTION=1 | unset |
| Collector tmux | bm-mon-fresh7e0679d-p1734615-0009 | bm-mon-fresh7e0679d-p2689309-0009 |
| Collector directory under logs | monitor-fresh7e0679d-p1734615-20260913T0009Z | monitor-fresh7e0679d-p2689309-20260913T0009Z |
| Collector start | 00:09:28.237153Z | 00:09:37.692045Z |

Collectors use checked-in `/home/bm/prototype/ops/profile-replay-night.py` with
all four profiling scripts present together. Arguments: `--pid PID
--expected-revision 7e0679de99391b611533f61cf8c24039ea894aaf --output DIRECTORY
--duration 28800 --interval 15 --budget-mib 2048`. Independent tmux, telemetry-only;
no perf enabled. Scheduled expiry approximately 08:09:28 / 08:09:38 UTC, subject
to earlier identity loss, budget exhaustion or failure. Manifest running counters
are not updated on every row: count JSONL rows for live progress.

BM flags observed on both: `--ingress jito --ledger-dir /home/bm/.blockmachine/ledger
--snapshot-archives-dir /home/bm/.blockmachine/snapshots --gossip-host 0.0.0.0:8002
--jito-bind 0.0.0.0:8001 --repair-port 9001 --metrics-bind 0.0.0.0:9100
--rpc-bind 0.0.0.0:8100 --stream-bind 0.0.0.0:8101 --shred-ram-slots 2048
--shred-ram-bytes 2147483648 --read-cache-bytes 4294967296 --fresh-snapshot`.

## Evidence quality and deviations

- Policies read: CLAUDE.md, STATUS.md, host procedure and both machine summaries;
  remote collector source/docs and wait-metric implementation inspected.
- Direct read of only the named environment flag confirmed wait attribution;
  the collector's numeric environment allowlist omits that key.
- Missing sources/sample: P1 14, A1 12, restricted to absent cgroup controller/root
  files (cpuset/io on ancestors and root-only resource files). Metrics/proc reads
  succeeded in the observed rows. Loopback metrics are operator-selected, not
  PID-authenticated; proc identity is checked by the collector.
- Initial local helper named `inspect.py` shadowed Python stdlib, failed before
  SSH, and was renamed `observe.py`.
- A sleep/inspection shell command timed out; active inspections have a gap
  00:11–00:21 UTC, violating requested two-minute cadence in that interval.
  The independent collectors continued: 47 rows each by 00:21. Do not describe
  that interval as continuously agent-inspected.
- All times use UTC log/source timestamps; remote `ps` initially rendered local
  CEST start times. Different snapshot inputs and host capacities mean these
  observations cannot establish a causal wait-instrumentation performance effect.

## Earlier gate count correction

P1 successful log: `night-gate-20260912T235800Z/gate.log`, exit-code 0.
Its Rust result summaries total **851 including four nested one-test subprocess
results**, each reporting 453 filtered out. Excluding those nested summaries:
**847 top-level passed, 3 ignored, 0 failed**, including replay 452 passed,
2 ignored. A1 gate log has the same four nested results and replay count; its
result.json records exit_code 0, log_bytes 102935, dropped_bytes 0,
finished_utc `2026-09-13T00:01:05.456727+00:00`. The earlier A1 851/P1 847
statements used different counting scopes, not different test coverage.
A1 exact gate path: `night-gate-20260912T235643Z/gate.log`; independent recount
also returned 851 including nested / 847 top-level / 3 ignored.

## Bootstrap observations

Both chose full slot 446557272, hash
`9PHoTHip4x5cEjHWkNCRwgk23kCCLZBBnjoqHveyamus`.
P1 initially chose incremental 446561472, hash
`FskFcUCv2hQZEHuApStcahDAKH7mvzXbP5qr2xcJaZR7` at 00:05:42.739093;
A1 initially chose 446560872, hash
`Ep4dS6Bt5NQNAQ5Bewvh3pMQBZTHvRwHcVJBDzdfjWk1` at 00:02:22.359576.
P1 full streaming began 00:06:04.150585, A1 00:02:31.480018.
Refreshed incremental consumed: P1 446562872, A1 446562972.

At 00:21 both phase 5, replay stage 0, prefetch faults 0. Image validation began
00:15:16.029584 / 00:15:16.117655. Latest fold progress P1 43,632/436,329 at
00:21:01; A1 342,080/427,606 at 00:21:08. No image pass/self-check/replay claim yet.

Collector-derived same-phase CPU intervals through 00:21 (CPU seconds / wall
seconds; mixed-phase boundaries excluded):

| Phase | P1 | A1 |
|---|---|---|
| 3 extraction | 460.39 / 240.016 = 1.918 logical CPUs | 415.97 / 224.965 = 1.849 CPUs |
| 5 bootstrap | 871.89 / 435.299 = 2.003 CPUs | 2539.57 / 449.794 = 5.646 CPUs |

Phase-5 metrics alone do not separate base-index and image verification; log
timestamps provide those subphase boundaries. Bootstrap work is not replay speed.

### Completed image gate and self-check

The selected raw log lines (bootstrap milestones, image totals and exact
self-check hashes) were removed as intermediate files before commit; the tables
below retain the values. The final refreshed archive hash was not printed in
those selected success logs and is not inferred from the bank hash.

| Milestone / elapsed | P1 | A1 |
|---|---|---|
| Full + incremental phase A completion | 00:13:43.254863; logged 459s | 00:13:23.193244; logged 651s |
| Phase B start to image-validation start | 92.757s | 112.902s |
| Image validation | 00:15:16.029584–00:24:12.385580; 536.356s | 00:15:16.117655–00:21:48.309297; 392.192s |
| Image winners | 1,169,623,677 | 1,169,625,008 |
| Capitalization, exact gate passed | 633923765005991884 | 633923764708484384 |
| Account data bytes, equal to logged manifest | 344502785248 | 344503016847 |
| Replay driver init to self-check | 53.636s | 25.476s |
| Bank-hash self-check passed | 00:25:13.663168 | 00:22:24.508857 |
| First log to self-check | 1193.405s (19m53s) | 1225.073s (20m25s) |
| First phase-9 collector sample | 00:25:28 | 00:22:38 |

Running `lib/snapshot/src/verify.rs` gates full 2048-byte lattice-hash equality
and exact capitalization. Account data length is **logged, not gated**; equality
here is an observation. The successful bank-hash self-check independently logs
formula + lattice seed verification against the manifest. Coarse metric phase 3
is named `Spool` in the enum while extract/spool stages overlap; phase 5 is named
`BaseIndex` and persists across image verification. Stage and log context were
used rather than treating phase 3 as replay or phase 5 as pure indexing.

### Warnings during initial replay

Both emitted one snapshot-bank shadow-selection warning for missing vote stats,
then advanced. Both emit frequent estimated block-cost admission warnings.
Running `lib/replay/src/feed.rs:3049–3067` increments a counter and logs this
non-fatal estimated-cost evidence, then continues verification/execution. The
warning is not proof that those banks were actually discarded; it remains a
fidelity limitation. A1 also logged ALT instruction failures (InvalidInstructionData
and InvalidArgument), transaction outcomes rather than established replay failures.
No image failure or fatal error was observed through 00:28:30.

At 00:28:30: P1 582 computed = 582 matched, pending/age-out/mismatch 0;
A1 1426 computed = 1425 matched + 1 pending, age-out/mismatch 0.
Both prefetch/flush errors 0 and all readable cgroup ancestry OOM counters 0.
These are early observations, not sustained correctness/coverage acceptance.

## First paired five-minute replay sample

Raw endpoint fields and wait counters were removed as intermediate files before
commit; the derived values below are retained.
P1 sequence 64–84, A1 63–83: 21 contiguous rows each, all phase 9, no perf.
Window starts are 5.366s apart. Metric elapsed uses source-read midpoints on each
host (never cross-host monotonic subtraction); CPU uses proc-read midpoints.
No observed counter decreases, no non-cgroup source errors; maximum metric gaps
15.161s/15.186s and maximum metrics read durations 0.186s/0.174s. Exposition is not
an atomic multi-metric snapshot, and transient resets between rows are undetectable.

| Measurement | P1 | A1 |
|---|---|---|
| UTC endpoints | 00:25:28.480570–00:30:28.628031 | 00:25:23.114447–00:30:23.087392 |
| Metric elapsed | 300.076474s | 299.972910s |
| Processed slot | 446562915 → 446563924 (+1009) | 446563799 → 446564880 (+1081) |
| Processed advancement | **3.362476/s** | **3.603659/s** |
| Tip advancement | 3.169192/s (+951) | 3.170286/s (+951) |
| Advancement gain vs tip | +0.193284/s | +0.433372/s |
| Tip minus processed | 2426 → 2368 (−58) | 1525 → 1395 (−130) |
| Reported replay lag | 2458 → 2400 (−58) | 1579 → 1425 (−154) |
| Matched advancement | 3.345814/s (+1004) | 3.780341/s (+1134) |
| Computed / matched / pending at start | 2 / 2 / 0 | 742 / 742 / 0 |
| Computed / matched / pending at end | 1006 / 1006 / 0 | 1878 / 1876 / 2 |
| Mismatch / age-out / prefetch / flush at both ends | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| Process CPU, logical CPUs | 3.273887 | 3.476223 |
| RSS GiB | 21.063 → 22.065 | 53.404 → 49.624 |
| Anonymous RSS GiB | 7.355 → 9.357 | 8.786 → 9.206 |
| Retained bytes GiB | 3.346 → 4.272 | 3.959 → 4.386 |
| Host MemAvailable at end, GiB | 18.249 | 48.840 |
| Estimated-cost warning counter | 44 → 1053 | 827 → 1909 |

Reported lag and tip-minus-processed are distinct series; neither is substituted
for the other. Matched counts can advance faster than processed slot during
startup reconciliation. A1's declining total RSS reflects declining file-backed
residency while anonymous RSS grows; it is not evidence that owned memory fell.
Both retained-byte gauges grew. No flat-memory or sustained acceptance claim.

P1 wait instrumentation is live: 1,120,725 additional dispatch/completion
observations, mean dispatch-to-receive 34.598µs and completion-to-deschedule
115.287µs. Flush-barrier roundtrip added 25.681470s over 1009 observations,
25.452ms/observation. These are boundary elapsed timings, not additive CPU time,
scheduler readiness, or causal waiting attribution. A1 has no wait series with
the flag unset. Read-cache sampled series appeared midwindow; absent start is
not silently replaced with zero.

## Final handoff, 00:31:10 UTC

Both exact PID executable hashes and clean checkout revisions were reverified,
both original BM sessions remained present, and both collector tmux panes were
running Python: P1 collector PID1734822, A1 PID2689502. Collector directories
were approximately 4.7MiB/4.8MiB, under the independent 2GiB limits. Filesystem
available space was P1 374GiB, A1 1.3TiB. Final bounded run-log search found no
ERROR, panic or fatal line. Collectors remain running until their finite expiry
or an earlier collector stop condition. BM remains live on the operator's runs.

Tool SHA-256 values matched on both hosts:

| Script | SHA-256 |
|---|---|
| profile-replay-night.py | 5fc281d1f7b41c510b169ee6e946b3cee25acaef5d5b741a5ea7e7c4f89cbd72 |
| profile-replay-capture.py | fb9555cb976496b206d7e8e62d3e06d3f23cf6b58da3d0a994c6fc245873c49f |
| profile-replay-compare.py | 9ef3dd518c2785fb8f4544bcb0561964145121921a19a5491fd2323be304b891 |
| profile-replay-analyze.py | b5a3f2a86ab40b7a22fc873e9f666a4d76d797b8d7dbb303bdfbc5950efb1a53 |

The local read-only helper `observe.py` (compact samples/milestones; `--window`
reproducing the selected paired window) was removed as an intermediate file
before commit. Evidence was persisted locally only with
apply_patch. STATUS/CHANGELOG were not edited because the operator restricted
this task's local writes to this report directory.
