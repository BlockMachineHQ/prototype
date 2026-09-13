# Fresh 7e0679d replay monitoring — 2026-09-13 UTC

Compact integration edition of the monitoring agent's report, copied with
`apply_patch` from the original read-only evidence directory. This edition retains
the measurements and provenance needed for handoff; the complete original report,
selected raw lines and reproduction helper remain at the links below. No host
work or fresh liveness check was performed by this integration.

## Result and identity

First paired five-minute replay sample completed at00:30:28 UTC: P1 **3.362/s**,
A1 **3.604/s**, both faster than observed tip with shrinking processed gaps.
Image/capitalization gates and bank-hash self-checks passed. Early catch-up only;
the subsequent [P1](../2026-09-13-p1-transition/README.md) and
[A1](../2026-09-13-a1-transition/README.md) transition windows lost headroom.

Both clean checkouts: `7e0679de99391b611533f61cf8c24039ea894aaf`.
Both `/proc/PID/exe` SHA-256:
`244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
Executable `/home/bm/prototype/target/release/bm`,43,722,344 bytes. Matching
checkout/binary identity is not a reproducible-build proof.

| Identity / milestone | P1 | A1 |
|---|---|---|
| PID / start ticks,100Hz | 1734615 / 44085098 | 2689309 / 32580547 |
| Run-log first timestamp | 00:05:20.258135Z | 00:01:59.436226Z |
| BM tmux | bm-p1-fresh-7e0679d | bm-a1-7e0679d-fresh |
| Log under `/home/bm/.blockmachine/logs/` | bm-20260913T000520Z.log | bm-20260913T000159Z.log |
| `BM_REPLAY_WAIT_ATTRIBUTION` | 1 | unset |
| Refreshed incremental consumed | 446562872 | 446562972 |
| Phase A completion / logged duration | 00:13:43.254863 /459s | 00:13:23.193244 /651s |
| Phase B to image start | 92.757s | 112.902s |
| Image validation | 00:15:16.029584–00:24:12.385580 | 00:15:16.117655–00:21:48.309297 |
| Image duration | 536.356s | 392.192s |
| Image winners | 1,169,623,677 | 1,169,625,008 |
| Capitalization | 633923765005991884 | 633923764708484384 |
| Account data bytes | 344502785248 | 344503016847 |
| Driver init to self-check | 53.636s | 25.476s |
| Bank-hash self-check passed | 00:25:13.663168 | 00:22:24.508857 |
| First log to self-check | 1193.405s | 1225.073s |
| First phase9 sample | 00:25:28 | 00:22:38 |

Both chose full slot446557272/hash
`9PHoTHip4x5cEjHWkNCRwgk23kCCLZBBnjoqHveyamus`. Initial incremental selections
446561472/446560872 were refreshed after full extraction. The final archive hash
is not printed in selected success logs and must not be inferred from bank hash.
The image gate compares full2048-byte lattice hash and capitalization; account
data length is logged, not gated (equal to manifest in these observations).
Metric phase5 spans indexing and image verification; bootstrap is not replay pace.

## Paired replay window

P1 sequences64–84, A1 sequences63–83:21 contiguous phase9 rows each, no perf.
Window starts differ5.366s. Rates use each host's metric-read monotonic midpoint;
CPU uses proc-read midpoints. No cross-host monotonic subtraction.

| Measurement | P1 | A1 |
|---|---|---|
| UTC endpoints | 00:25:28.480570–00:30:28.628031 | 00:25:23.114447–00:30:23.087392 |
| Metric elapsed | 300.076474s | 299.972910s |
| Processed slot | 446562915→446563924 | 446563799→446564880 |
| Processed advancement/s | 3.362476 | 3.603659 |
| Tip advancement/s | 3.169192 | 3.170286 |
| Gain against tip/s | +0.193284 | +0.433372 |
| Tip minus processed | 2426→2368 | 1525→1395 |
| Reported replay lag | 2458→2400 | 1579→1425 |
| Matched advancement/s | 3.345814 | 3.780341 |
| Computed/matched/pending start | 2/2/0 | 742/742/0 |
| Computed/matched/pending end | 1006/1006/0 | 1878/1876/2 |
| Mismatch/age-out/prefetch/flush errors, both ends | 0/0/0/0 | 0/0/0/0 |
| CPU, logical CPUs | 3.273887 | 3.476223 |
| RSS GiB | 21.063→22.065 | 53.404→49.624 |
| Anonymous RSS GiB | 7.355→9.357 | 8.786→9.206 |
| Retained GiB | 3.346→4.272 | 3.959→4.386 |
| MemAvailable end GiB | 18.249 | 48.840 |
| Estimated-cost warning counter | 44→1053 | 827→1909 |

Reported lag differs from tip-minus-processed. Startup reconciliation can make
matched counts advance faster than processed slot. A1 file residency fell while
anonymous RSS grew; no flat-memory or sustained correctness acceptance follows.
P1 wait observations+1,120,725: mean dispatch-to-receive34.598µs,
completion-to-deschedule115.287µs; barrier25.452ms/observation. These overlapping
elapsed boundaries are not CPU or exact task-readiness attribution. A1 series
absent with flag unset; absent start read-cache samples are not treated as zero.

## Gate correction and lifecycle handoff

Both successful Linux gates: **847 top-level passed,3 ignored,0 failed**,
including replay452 passed,2 ignored.851 includes four nested one-test
subprocess results (each453 filtered), not extra top-level tests.
Logs under `/home/bm/.blockmachine/logs/`:

- P1 `night-gate-20260912T235800Z/gate.log`, exit-code0.
- A1 `night-gate-20260912T235643Z/gate.log`, result.json exit_code0,
  log_bytes102935,dropped_bytes0,finished_utc2026-09-13T00:01:05.456727+00:00.

Operator update supplied to integration: old runs clean-stopped and reclaimed
**P1 595.07GiB / A1 579.01GiB**; fresh same7e0679d PIDs above now replaying.
Those cleanup amounts are operator-reported, not measured by this monitoring
agent. Independent Yellowstone TLS connected **01:06 UTC**, ongoing at operator
handoff; primary secret was not supplied. TLS alone is not a comparison result.

At00:31:10 the monitoring agent reverified clean revisions, exact executable
hashes, original BM sessions and collectors. Collector PIDs1734822/2689502,
directories4.7/4.8MiB; available filesystem space374GiB/1.3TiB. Final bounded
log search found no ERROR/panic/fatal. Collector configuration:28800s,15s cadence,
2048MiB each, telemetry-only, exit on identity loss/budget/failure. Approximate
expiry08:09:28/08:09:38 UTC; no claim of completion at this handoff.

| Collector location under logs | tmux |
|---|---|
| monitor-fresh7e0679d-p1734615-20260913T0009Z | bm-mon-fresh7e0679d-p1734615-0009 |
| monitor-fresh7e0679d-p2689309-20260913T0009Z | bm-mon-fresh7e0679d-p2689309-0009 |

## Evidence, deviations and raw location

Original files remain unchanged at
`/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay/docs/reports/2026-09-13-fresh-replay/`:

- [Complete original report](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-fresh-replay/README.md).
- [Raw selected bootstrap lines](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-fresh-replay/bootstrap-raw.txt): selection changes, image totals and self-check hashes.
- [Raw endpoint fields and wait counters](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-fresh-replay/replay-endpoints-raw.txt).
- [Read-only reproduction helper](../../../../prototype-storage-independent-replay/docs/reports/2026-09-13-fresh-replay/observe.py), `--window` reproduces the paired window.

These outside-repository links resolve in the original local worktree layout,
not on GitHub. Full collector raw rows remain in the named host log directories;
they were not copied into Git. This compact edition intentionally links retained
raw evidence rather than reproducing it or implying a new verification.

Original active inspection00:09:04–00:31:10 had a00:11–00:21 gap after a timed-out
shell command; independent collectors continued (47 rows each at00:21). Initial
`inspect.py` shadowed stdlib and was renamed `observe.py` before successful use.
Missing sources14/12 per sample were absent cgroup controller/root files;
metrics/proc succeeded. No observed counter decreases or non-cgroup errors in
the paired sample; maximum metric gaps15.161/15.186s, reads0.186/0.174s.
Exposition is non-atomic and unobserved transient resets remain possible.
Different snapshot inputs/host capacities preclude causal wait-overhead claims.
Both initial shadow warnings lacked snapshot vote stats then advanced; estimated
block-cost warnings are non-fatal evidence mode, not proof of discarded banks.
