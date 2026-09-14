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

Deployment, gate, checkpoint identity and post-resume results follow when complete.
