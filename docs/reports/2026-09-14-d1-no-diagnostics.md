# D1 same-store, diagnostics-disabled validation — 2026-09-14

## Operator decision and scope

Operator requested D1 testing without diagnostics, explicitly selected reuse of
the existing store, then approved execution of the clean-stop/deploy/resume plan.
Scope: publish the account-attribution patch based on runtime806c1be, inspect
`/home/bm/prototype`, baseline ordinary metrics, use unchanged-checkout `make stop`,
verify clean checkpoint, fast-forward the task branch, `make gate`, and tmux-managed
`make run` on the same store with `BM_REPLAY_WAIT_ATTRIBUTION=0` and otherwise
identical settings. No perf or diagnostic capture. Stop on timeout, fatal,
mismatch, dirty/incompatible checkpoint or unclassified process; no escalation,
store replacement, repair or fresh snapshot. Historical closed D1 stores excluded.

## Preflight and baseline

Host `bm-eu-d1`; clean checkout806c1be1d9178b74204a69103b9207428c1952c7,
branch `bm-base-direct-io`, PID1652950, tmux `bm-direct-806c1be`.
Exact running executable and checkout file both device65027/inode677993;
cwd `/home/bm/prototype`, executable `/home/bm/prototype/target/release/bm`.
Run log `/home/bm/.blockmachine/logs/bm-20260914T141913Z.log`.

Existing environment: wait attribution1, index134217728, payload134217728 bytes.
CLI: Jito ingress; ledger `/home/bm/.blockmachine/ledger`; snapshot archives
`/home/bm/.blockmachine/snapshots`; gossip8002, Jito8001, repair9001, metrics9100,
RPC8100, stream8101 on the existing bind addresses; shred RAM2048 slots/2147483648
bytes; account cache4026531840 bytes. Combined index/payload/cache4GiB.
No perf process found. The prior process therefore has diagnostics enabled:
this comparison changes both source and the diagnostic opt-in, not source alone.

Ordinary `/metrics` and `/proc/1652950/status` read once per minute,16 observations,
18:55:28.757186–19:10:28.650068UTC,899.892861 seconds between endpoint samples.
No profiling was run and no diagnostic environment was changed on the old process.

| Value | Start | End |
|---|---:|---:|
| Replay slots counter | 44609 | 47269 |
| Selected processed slot | 447041156 | 447043827 |
| Execution frontier | 447041103 | 447043771 |
| Gossip-tip lag | 8963 | 9129 |
| Execute ns counter | 10832606996572 | 11433761018138 |
| SVM load ns counter | 3421074530578 | 3613274782445 |
| SVM load count | 959230354 | 1013046339 |
| Flush commit ns counter | 684721994568 | 725911737340 |
| Computed bankhash count | 331790 | 334450 |
| Matched | 331313 | 333972 |
| Unreconciled age-outs | 468 | 470 |
| Computed pending | 9 | 8 |
| RSS bytes | 26069630976 | 26193416192 |

Mismatch and flush-error0 throughout; sampled flush backlog0 throughout.
Sampled RSS range25998393344–26299990016 bytes. Lifetime HWM29857284096 bytes
predates this window. Replay counter advanced2660; lag widened166 slots; two new
age-outs. Zero mismatches does not establish coverage. This is an ordinary
gossip-tip comparison, not an independently verified provider interval.

## Deployment and gate

Published `f70fdefc3b2a26d3f5423bc8e96396d616e21a01` ("diagnostics: attribute
account preparation and direct read costs"). Old process clean-stopped from the
unchanged checkout: one SIGTERM, exit0, checkpoint verified,19:12:23UTC,
`bank_slot=447044111`. Checkpoint `state.bin`1,413,421,430 bytes,
SHA256 `a2dd663de04edab178b4fabc231540c9b67a4798d0683159875a48e23563eecd`;
no dirty marker, no temporary state, resume marker present; hash re-verified
identical before relaunch. No perf process before or after.

Checkout fast-forwarded806c1be→f70fdef, worktree clean. First gate attempt
failed before running anything (`cargo` not on the non-login SSH PATH); rerun
via `bash -lc` with the rustup env passed the full `make gate` including
release build. Notable suites: replay465/3 ignored, store61/2 (both new
attribution tests and the overhead harness ignored), snapshot57+16, shred101,
binary60/1. Gate-time thread/panic messages in replay tests are pre-existing
expected fixtures; all suites passed.

Candidate binary SHA256 `951e2b5a107e3c9549bf1f1b6c13e9ff345ddb05c6fe1b6a0c3da4603978e660`.

## Resume

tmux `bm-no-diag-f70fdef`, launched19:15:50UTC via `make run` with
`BM_REPLAY_WAIT_ATTRIBUTION=0`, `BM_INDEX_PREFETCH_BYTES=134217728`,
`BM_BASE_PREFETCH_BYTES=134217728`, `READ_CACHE_BYTES=4026531840`; all CLI
flags identical to the baseline run. PID1758855, exe and cwd match the
checkout. Startup: launch→phase9 in12m09s (19:27:59), consistent with the
known serialized stake restoration; mismatch/flush-error0 throughout startup.

## Post-resume window (19:27:59.874–19:42:59.736UTC,899.862s)

| Value | Start | End |
|---|---:|---:|
| Replay slots counter | 47 | 2539 |
| Selected processed slot | 447044158 | 447046687 |
| Execution frontier | 447044127 | 447046627 |
| Gossip-tip lag | 12105 | 12437 |
| Execute ns counter | 10882135626 | 624167681214 |
| SVM load ns counter | 11662765526 | 222812785526 |
| SVM load count | 854607 | 53101489 |
| Flush commit ns counter | 279277332 | 38261792064 |
| Computed bankhash | 334806 | 337298 |
| Matched | 334328 | 336816 |
| Unreconciled age-outs | 473 | 477 |
| Computed pending | 5 | 5 |
| RSS bytes | 17832198144 | 22951723008 |

Mismatch0, flush-error0, backlog0 at every sample. Lifetime HWM30,987,112,448
bytes (startup peak). Run left advancing in tmux for the operator.

## Comparison and limits

- Throughput: baseline2.956/s (warm steady state) versus post-resume2.769/s
  over its first15 minutes (2492 slots). Per-slot execute246.1ms versus226.0ms;
  per-load SVM callback4.04µs versus3.57µs; flush commit15.2 versus15.5ms/slot.
- The post-resume window began with cold caches (RSS17.8GiB rising to22.9GiB,
  still below the prior26GiB steady state), so the −6.3% throughput and higher
  per-slot costs are expected warm-up shape, matching the prior day's
  after-resume pattern (3.168 then2.705/s). This window does not establish a
  regression or a speedup from disabling diagnostics or from the patch.
- Resume-start lag12105 includes ~16 minutes of stop/gate/deploy downtime;
  in-window lag movement is+332 versus baseline+166 under cluster pace.
- Both arms changed source and the diagnostic flag together; source-only
  attribution is not possible from this pair. Age-outs+4 in-window.

Correctness counters stayed clean; coverage, sustained stability, RSS ceiling
and catch-up remain open exactly as in STATUS.md.
