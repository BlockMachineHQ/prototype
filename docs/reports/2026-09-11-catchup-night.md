# Catch-up night — 2026-09-10/11

## Scope and initial evidence

Operator authorized observing, profiling with passwordless sudo, patching,
commit/push, and clean-stop/pull/gate/resume iterations on P1/A1. Branch:
`0.1-replay-perf-catchup`. Target: sustained >=3.333 processed slots/s, preferably
>=4, with shrinking lag, durable roots and correctness coverage. Clean-only reuse;
fatal/dirty stores stay closed. Dependency pins and capacity limits unchanged.

Initial remote checkouts clean at f48f415; executable paths match
`/home/bm/prototype/target/release/bm`. P1 PID 848707; A1 PID 896897; tmux session
`0` on each, default ledger/snapshots/logs. Existing log basenames:
P1 `bm-20260910T192029Z.log`, A1 `bm-20260910T192135Z.log`.
Fresh bootstrap handoff P1 19:43:03Z, A1 19:48:19Z; image verification and
bank-hash self-check passed. Both run Jito ingress, default 2 GiB shred RAM,
4 GiB read cache and 8 GiB retained ceiling.

Paired 20:10:06–20:13:09Z sample (182.67 s): P1 processed +368 (2.015/s),
A1 +374 (2.047/s), tip +573/+572 (~3.13/s). Reported lag 4610→4828 and
3154→3358. Exact matches +380/+388, pending 8/4 unchanged; mismatch,
unreconciled age-out, prefetch and flush errors zero. Banks/views 32/65.
Feed root wall 43.02/36.49 s; flush barrier 14.83/12.36 s; stake rebase
13.00/11.01 s. Cache 167.02/180.16 s out of summed SVM calls 390.28/396.72 s;
these nested worker-elapsed scopes are not CPU or feed-wall fractions.
Cold notifications 20145/28537; admissions 91/2 under nearly full 896 MiB quotas.

## Profiling

Used bounded `sudo -n perf record -e cpu-clock:u -F 49 --call-graph dwarf,8192
-p PID -o /home/bm/.blockmachine/logs/perf-catchup-f48f415-HOST.data -- sleep 60`.
Initial captures hit the /proc maps timeout and cannot support full attribution;
P1 report command also exceeded the tool timeout. Retried captures with
`--proc-map-timeout 60000`, suffix `-v2.data`, succeeded without map-timeout or
lost-sample reports (6573/6574 samples). Short-lived handler open warnings remain.
Symbol-only self overhead: JIT compile 6.75/6.01%, additional JIT emit functions,
verifier 2.50/1.89%, FrozenAccountView lookup 2.15/2.40%, SHA digest 16.22/17.13%
(includes concurrent PoH verification). No causal speedup inferred.
No sysctls or packages changed; sudo was applied to these exact profile commands.

## Candidate 1 — opt-in birth tracing

Default recent-birth diagnostics performed shared trace-set locking and WARN
account-touch logs. `BM_TRACE_BIRTHS=1` now explicitly enables that ring; named
`BM_TRACE_ACCOUNTS` remains independent. Disabled birth tracing avoids runtime
ring locks. Essential failures, captures and protocol state unchanged.
Focused overlay tests passed; full local `make gate` passed (450 replay tests,
one ignored). Live benefit not established at preparation time.

P1 clean-stopped f48f415 successfully; checkpoint SHA256
`9f84cedaac6394465568a223ce11c6fa8163347208be07c000b4960973c26810`.
Switched idle checkout to the new branch at `79dcede`. Initial tmux gate failed
before compilation (`cargo: command not found`); retry uses `bash -lc` to load
the installed Rust toolchain PATH. No store reopen occurred on gate failure.

## Candidate 2 — bounded cache ranking history

Real-SVM 128-bank fixture: warmed incumbent (64 warmup calls, then one per four
banks), newcomer four calls every bank; 32-bank owner ring and unequal payloads
10,487,330/8,390,178 bytes under an 18,350,080-byte quota. Current history loses
newcomer frequency: 121 loads (incumbent1/newcomer120). Production history gives
77 (15/62), original owner release index68 then newcomer admission69. Every bank
hash and final payer/sink/program accounts agree. EMA fixed to1 isolates frequency;
ARM64 load reductions are not x86 JIT or live timing proof.

History affects optional bm ranking only, not native statistics/loader behavior.
Exact native receipt digest and environment identity qualify records; weak stats
allocation cursors count deltas once. At most512 records ×4096-byte reservation,
at most8 live stats cursors each, within the existing shared discovery subquota.
No strong code/environment owner added. Optional refusal falls back to native score.

Independent review caught a native merge lineage issue: clearing history once
could later count both the surviving source and merged destination. Fixed by
irreversibly suppressing history for the Discovery lifetime on any native reload,
at freeze before filtering and teardown even without freeze. A real8+1 native merge
regression retains/reobserves both owners in later zero-reload private banks;
history never revives. Follow-up review GO. This conservative fallback can lose
the optimization until restart; normal native compiled discovery remains active.

Focused release differential and history tests passed. Full local `make gate`
passed (458 replay tests, two ignored). No pin, protocol fence or capacity change.
