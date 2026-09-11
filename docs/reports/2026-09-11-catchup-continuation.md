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

## P1 deployment and next experiment

P1 aa378be stopped via `make stop`: status0 and clean checkpoint verified,
SHA256 `0c2738e0efb71b65cfd4fddf067fcf83bcae168e114c1d8816cf2c46bfca58c6`.
Pulled0dbc965 and ran `make gate && make run` in tmux `bm-p1-0dbc965` with
default paths/flags. Gate output `logs/gate-0dbc965.txt` passed. At00:47UTC
PID1178003 advancing, mismatch/unreconciled0. History used46725, no native
reloads, cold loads28431, ranked-out32278 in~409 banks: suppression is not the
observed limit. A1 unchanged aa378be.

Stake pointer-equality experiment rejected: 1024-voter fixture,128 rebases/sample,
9 alternating samples: native12.985ms versus candidate13.071ms (768 shared
inners); no-shared12.902 versus12.851ms. Outputs matched,27 focused tests
passed, timing direction changed across runs. Experiment removed, no speedup.

Next candidate opts in ONLY with `BM_EXPERIMENTAL_BYTE_CACHE_RANKING=1`, sampled
at driver creation. Subtract floor(log2(charged payload bytes)) from ranking
score using signed arithmetic. Default is unchanged. Same ownership/runway/
quotas and native loader inputs. The effect on heterogeneous live work is unknown.

Explicit real-SVM128-bank comparison,32-bank owner ring, identical11,010,048-byte
scaled test quota, padded valid ELF payloads9,438,754/2,098,722 bytes, equal
modeled recovery cost: loads[15,62]→[21,38], total77→59. Cold payload bytes
271,702,074→277,965,270 (increase); this is NOT measured recovered CPU time.
At1024x modeled large-program recovery cost both keep it: loads[1,120]. All
bank hashes/accounts/checkpoint sections match. ARM JIT counters zero. Local
full gate462 passed,3 ignored; explicit `cargo test -p bm-replay --release
program_cache_byte_ranking_experiment -- --ignored --nocapture` passed.

P1 clean-stopped0dbc965, checkpoint SHA256
`5c208ed720ee4d4007aec5af9cf8bc349ad4a2fb8d1a2ae93cf5ee29af807839`.
Full Linux gate and explicit x86 experiment passed b319bbd: actual JIT77→59,
cost-controlled large-program regression1+120 in both arms. Logs
`gate-b319bbd.txt`, `byte-experiment-b319bbd.txt`. Resumed opt-in in tmux
`bm-p1-b319bbd`, PID1225503, same defaults and selected clean store.

A1 scheduler-switch profiling attempt (10s, dwarf4096, sample period20) produced
355322 samples/1597.592MB and139 lost chunks; unusable for quantitative waits.
File `logs/waits-aa378be-current.data` retained. Its report exceeded240s and
was terminated directly (only perf PID1445389, not bm). Exclude tracing and
report processing intervals, including the concurrent resource-report window
01:12–01:13UTC, from unperturbed A1 performance claims.

Paired01:14:35–01:19:35UTC artifact snapshots including all metrics and proc
counters: P1 `logs/sample-b319bbd-byte-1.json`, A1
`logs/sample-aa378be-control-1.json`. P1 advanced645/300.074s=2.149/s,
A1 628/300.109s=2.093/s; lag+305/+319. Computed626/620; matched625/620,
computed-pending21→21/17→14, unreconciled1→2/8→11; mismatch, prefetch,
flush errors0. JIT128.765/147.149 summed-worker seconds; cold notifications
27946/32957; transactions733709/739825. Different executed slots mean this
is not a causal comparison. Retained bytes4.780→4.896GB/4.910→5.011GB.
P1 feed idle15.820s, root54.063s, candidate229.669s; A1 idle0, root60.079s,
candidate238.410s. Required3.333/s still failed.

## Incremental native admission

Pinned f03c7c3 buffer_task forces runnable tasks into one FIFO; newly unblocked
tasks append behind them. Native pool avoids long-chain tails through immediate
admission and unblocked-work priority. bm now admits ledger-ordered pending
inputs only while worker capacity exists, first serving native-unblocked work.
Uses existing public schedule_or_buffer_task(task,false), unchanged native
running limit, conflict order, commit-before-deschedule and failure precedence.
Pending inline allocations are conservatively charged and cleared after joins.

Width2 deterministic fixture, task3 held: old dispatch
`0,3,4,5,6,7,8,9,10,11,1,2`; candidate`0,3,1,2,4,5,6,7,8,9,10,11`.
Real18-transaction backlog fixture matches serial hashes, compared accounts,
status sections and capitalization; wallet1,484,999 lamports. Native blocked,
running and unadmitted cleanup tested.13 scheduler/76 feed tests and full local
gate passed (464 replay passed,3 ignored). No measured percentage speedup yet.

At01:37:53UTC both previous processes were verified against unchanged clean
checkouts, then stopped with `make stop`; status0, clean checkpoint verified.
P1 SHA256`36a58a7fb849074ef07bd4ad394adb61f276d4dbfa12d1ad9998e0f762b3d89d`,
A1`4b162bd7f9acf3107dd9dd9cdc6f785307880b4f32dfbab8906201531bf55c17`.
Full gates passed1659429; tmux`bm-p1-1659429`/`bm-a1-1659429`, defaultpaths;
P1 preserves byte-ranking opt-in, A1 stays default. PIDs1277838/1523115.
Independent source review GO for native counts, FIFO dependencies, progress,
join/clear ownership and pending allocation accounting.

Ten-minute paired artifact `logs/sample-1659429-scheduler-1.json` on each host,
01:43:14–01:53:14UTC: P1 advanced1254/600.193s=2.089/s, A1
1211/600.149s=2.018/s. Lag+687/+706. Root applications1254/1211.
Computed+1255/+1229, matches+1251/+1226, pending13→16/15→16,
unreconciled12→13/14→16, mismatch/prefetch/flush0. No speedup claim.
Feed idle50.058/60.266s; candidate432.100/440.334s; root116.476/97.901s.
SVM calls1143.425/1147.116 worker-seconds, cache490.899/582.724s,
JIT255.723/298.755s; cold loads57862/72378; transactions1,462,630/1,489,036.
Retained4.584→4.871GB/4.488→4.863GB. A1 per replayed slot: execution258.5ms,
dependency-path225.2ms, parent restoration45.8ms, root79.7ms, selection24.9ms,
idle49.0ms. Stage boundaries and attempt windows differ slightly.
A1 repair4,009,217 requests/2,169,385 responses,1,824,555 expirations;
2,425 no-work attempts. Restart repaired-input availability is now a contributor.

## Authorized cache-budget reallocation

Operator selected 'Reallocate within 8 GiB': full global
ceiling, publication reserve and lifetime accounting stay intact. Payload may
use tier2 (1.75GiB) or tier3 (2.625GiB) instead of896MiB. Added strict
`BM_PROGRAM_CACHE_MULTIPLIER`, default1, only exact1/2/3 accepted; immutable
per budget, division-first quota `(limit/64)*7*multiplier`. Metadata stays
`limit/64`. Invalid config fails at construction. Unit tests configure budgets
directly rather than changing process environment. All live admission/selection/
quota reporting use the same budget-specific value.
Concurrent tier3 pressure retains ancestor charges, refunds failed owner claims,
and leaves publication reserve available. Full local gate466 passed,3 ignored.
Next live comparison changes only this allocation on each host.

Both1659429 legs clean-stopped02:13:35UTC. Verified state SHA256 P1
`ead6f8d755202d83f3b4dcbcd3c58f05a05d9e0277e79bb05dcb8e813447c81b`, A1
`98a5b149be5c22fe527a0c7f96facae309c09139f03aa08f05c505d0dea92fa7`.
Full Linux gates passed38fa528, then same-store resume in `bm-p1-38fa528`/
`bm-a1-38fa528`, PIDs1340122/1598341; both multiplier3, P1 byte-ranking1,
A1 default ranking. Quota metrics2818572288 payload/134217728 metadata confirm
selection. Total limit8GiB remains.

First300s samples after150 replayed banks, `logs/sample-38fa528-tier3-1.json`:
P1 02:20:14–02:25:14, A1 02:19:35–02:24:35UTC. Processed+732/+783,
2.439/2.609 per second; lag+226/+168. Computed+758/+764, matched+757/+763;
pending16→14/12→13, unreconciled16→19/23→23. Mismatch/prefetch/flush0.
Cold loads8164/9565 (27.2/31.9 per second); JIT43.394/44.068 worker-seconds,
calls468.009/439.645; transactions900705/915375. This supports a lower cache
cost but is not same-input timing attribution. Feed idle30.943/46.250s,
root70.104/62.963s. Retained6.367→6.836GB/6.419→6.740GB, with status charge
warm-up;02:41 check6.862/6.835GB, status0.852/0.847GB, processes advancing.

## Repair selection root gap

Window root pruning invalidates repair selection's old root. Existing
repair_targets and response admission fail closed on mismatch, while feed
previously republished only before pruning/after next candidate execution.
Thus useful repair could be disabled across long execution intervals. Fix
rebuilds via the authoritative post-root frozen/HSF/commitment publication path
immediately after actual pruning at BOTH coordinator sites; no blind restamp.

Regression uses a real root application, holds feed before next candidate,
and a separate repair worker targets/inserts a valid above-root missing shred
through existing authenticated-payload harness, completing the slot. A new
ticket has current root/new generation; old ticket refused. Unchanged-root
maintenance preserves the new ticket. Removing only refresh makes test fail
at the post-root target assertion. Added unlabeled stale-target-selection-call
counter, not a wall-time measure.2 coordinator/27 repair tests, clippy and full
local gate passed (466 replay passed,3 ignored). Live benefit pending.

Both hosts subsequently passed their bc2f8ef Linux gates and resumed. The
ten-minute `sample-bc2f8ef-repair-1.json` artifacts (02:51–03:01 UTC) measured
P1 2.754 and A1 2.903 processed slots/s. Feed idle delta was zero on both;
root wall143.022/152.124 seconds, candidate454.471/445.578 seconds. Matches
+1650/+1737, unreconciled+3/+2, mismatch/prefetch/flush errors zero. Lag+240/+143.
Required3.333/s was not achieved in these windows. Later bounded log windows
ending03:34UTC measured root advancement2.681/3.007 per second, while A1 showed
short smoothed windows3.3–3.4/s. These are distinct denominators/windows.

Operator then selected clearing the current stores and starting fresh cold
bootstrap runs instead of another patch iteration. Retirement and current
processes are recorded in the [fresh-run handoff](2026-09-11-fresh-cold-bootstrap-handoff.md).
