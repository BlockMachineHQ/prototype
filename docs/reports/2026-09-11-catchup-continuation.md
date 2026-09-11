# Catch-up continuation — 2026-09-11 UTC

Operator authorized profiling (passwordless sudo), landed patches and supported
stop/resume iterations on P1/A1. Current branch `0.1-replay-perf-catchup`.

## Baseline

00:18 UTC inspection: both clean aa378bea37cbdfc9d8b8a7cc08d73f1ba24b4720,
executable `/home/bm/prototype/target/release/bm`, P1 PID1071136, A1 PID1257538,
tmux `0:1.1`, default ledger/snapshots/logs and Makefile resource flags.
Historical tracker revision handoff was stale; these are current checks.

Independent short samples around00:22–00:26 UTC, not controlled comparisons:

| Observation | P1 | A1 |
|---|---:|---:|
| interval |120.075s|60.120s|
| processed advancement |254 (2.115/s)|135 (2.246/s)|
| lag |4582→4708|4080→4128|
| feed candidate wall |93.000s|47.273s|
| feed root wall |25.678s|12.574s|
| flush barrier (nested root) |8.531s|4.165s|
| root rebase |9.099s|4.338s|
| SVM call elapsed (summed workers) |227.687s|125.109s|
| program cache (nested SVM) |96.275s|64.782s|
| JIT (nested cache) |49.379s|33.468s|

Separate30s pidstat: CPU304.03/315.07%, RSS21.9/45.9GiB (mapped pages included),
major faults449.7/234.4 per second; reads45.2/16.7MiB/s. Short iostat intervals:
P1 idle66–69%, iowait1.3%, disk read await0.43–0.46ms; A1 idle74–77%,
iowait0.5–0.6%, read await0.26–0.28ms. Ignore iostat's first since-boot sample.
No direct reclaim, background scanning ~14532/6254 pages/s. Memory PSI delta
small (~0.027/0.0007% some); this demonstrates churn, not dominant thrashing.
UDP buffer errors unchanged; NIC drops +0/+2 (A1 ~338k packets). Shred receive
drops zero. P1 repair expirations +6612 and nonce mismatches +1698 need separate
interpretation; feed idle did not increase. A1 mismatch/unreconciled/flush-error
counters zero. P1 correctness baseline needs complete counter capture.

## CPU profiles

Bounded per-process `sudo -n perf record --proc-map-timeout60000 -e cpu-clock:u
-F49 --call-graph dwarf,8192 -p PID -o PATH -- sleep60` (actual CLI uses separated
option values). Files on each host:
`/home/bm/.blockmachine/logs/perf-aa378be-current.data`.
P1 started00:29:48 UTC:7127 samples,133.396MB; A1:6373 samples,128.373MB.
No lost samples; short-lived handler open warnings remain, so coverage is imperfect.
Reports use `--stdio --no-children --sort symbol --percent-limit0.8 -g none`.
JIT compile self7.16/6.54%, verifier2.26/2.34%, additional JIT emitter samples.
not loader identity hashing. FrozenAccountView lookup1.54/1.80% self.

Ten-second /proc thread sampling on P1 finds active bmReplayFlow handlers,
mostly sleeping old bmReplayExec pool, feed/handler futex waits and active
verification thread. Thread churn makes sampled CPU incomplete. Wait-channel
names alone cannot distinguish expected channel parking from lock contention.

## Diagnostic candidate

Bounded history-used/fallback outcomes and once-per-lifetime suppression counter.
No policy/quotas/pins changed.15 focused tests and full local gate passed,
462 replay passed,2 ignored. Deployment/live effectiveness remains pending.
