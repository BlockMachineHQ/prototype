# Replay performance iteration 3: retention admission diagnosis

## Source and scope

Clean worktree `prototype-v0.1-replay-perf`, branch `v0.1-replay-perf`, base
`7ccf34d`. Cargo.lock's 75 Agave sources and selected checkout HEAD agree on
`f03c7c3521c2fea0ca44507739ad7b1bf0afd374`. Reviewed native program_loader,
cooperative loading in transaction_processor, loaded_programs export/insertion,
and bm private-cache seeding, freeze retention, discovery, teardown and tests.

Native loading resolves authoritative bytes before receipt lookup. Successful
cold verification invokes `on_load`; reuse does not. Normal cooperative insertion
and visibility checks follow either result. bm discovery has weak references to
already-charged wrappers: never-admitted payloads cannot be rediscovered. Old bank
pins prevent immediate payload reclamation. This does not establish which cause
dominates the current mainnet workload, so this iteration instruments admission.

## Change and interpretation

Stack-local freeze admission counts/bytes emit once per nonzero outcome at return,
after cache guards drop. No telemetry clocks, atomics, per-transaction registry
calls or pubkey labels were added. First-exclusion ordering, policy, caps, pins,
environment checks, Cargo pins and store schema remain unchanged.

`candidate` counts unique pubkeys with at least one loaded native version. Its
terminal outcomes partition into entry-limit, selection metadata, latest not
loaded, environment, future deployment, idle, ancestry, output metadata,
inherited, rediscovered, admitted or payload-refused. `missing_receipt` overlaps
retained outcomes. Payload bytes cover the four payload outcomes; shared bytes
repeat per bank and are not live ownership or freed bytes. Counts exclude
tombstone-only keys and failures before freeze; they do not prove per-program
recompilation or identify the subquota versus global branch of payload refusal.

## Fixed-input benchmark

Extended the real-SVM 48-bank/32-bank-ring benchmark with full optional payload
pressure in both alternating-order arms, leaving metadata runway. Same signed
three-program workload as rotating use, unchanged caps, one warmup/five samples.
Assertions compare accounts, capitalization, hashes, native misses, newly loaded
pointers and charged sharing. ELF fixture SHA-256:
`1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802`.

ARM64: rotating retained/cold loads 3/48; sparse gap-10 loads 1/5 despite 5/5
native misses; full payload pressure loads 48/48, zero retained payloads, exactly
48 admission refusals per arm. This reproduces never-admitted cold loads, not a
mainnet cause or x86 JIT gain. Quota tests also assert admission/refusal byte
totals, inherited reuse, idle expiry and both metadata-refusal stages. Existing
exact-parent, sibling upgrade/close, environment, native input/owner, lifetime
charge and root-runway coverage remains applicable.

## Validation

Narrow local retention tests: 3 passed; discovery: 6 passed. First full gate was
incomplete due to the harness's 120 s timeout. Next complete attempt failed in
`verification_wall_metrics_cover_success_and_early_failures`: helper required
elapsed > 0, but the captured early return emitted elapsed=0 and three stages=0.
Helper now checks presence and exact sum; runtime timing code is unchanged.
This diagnoses this failure only, not the earlier report's unnamed failure.

Full logs in the approved local temporary directory: `perf3-cache-tests.log`,
`perf3-cache-tests-final.log`, `perf3-discovery-tests.log`, `perf3-gate-local.log`
(interrupted), `perf3-gate-local-complete.log` (failed).
After the helper correction, the focused regression and full local `make gate`
passed (447 replay tests, one ignored manual benchmark), including formatting,
all-target check, strict Clippy, workspace/doc tests and release build. Complete
output: `perf3-wall-regression.log`, `perf3-gate-local-final.log`.

## Host inspection

Both hosts reported UTC `2026-09-10T17:37:06Z`, clean `v0.1-replay-perf` checkout
at `0a3324fea5e0936bd77ab4b8611cfcf04f2cdb02`, exact running executable
`/home/bm/prototype/target/release/bm`. This precedes the old report's 19:28 sample
and tmux creation labels: clock chronology is unresolved; no clock was changed.

- P1 PID 672558, tmux `bm-p1-0a3324f`, default ledger/snapshots, 376 GiB free.
- A1 PID 640480, tmux `bm-a1-0a3324f`, selected
  `/home/bm/.blockmachine/perf-4d22b6a-a1/{ledger,snapshots}`, 748 GiB free.
- Both command lines use default Makefile ingress/binds/resource flags. Old A1
  default terminal ledger remains excluded.

## Completed rollout (`0d49e394f8a3b17aa3dcf5689a4cc72ad9017702`)

Both `make stop` commands ran from unchanged `/home/bm/prototype` at `0a3324f`,
with all three exact path overrides, and exited 0. Independently verified absent
bm process, absent dirty/temp markers, nonempty checkpoint/resume marker, clean
worktree, and checkpoint SHA before pull; hashes were checked again before run.

| Host | Selected checkpoint | Clean publication UTC | state.bin SHA-256 |
|---|---:|---|---|
| P1 | 445900021 | 17:51:40 | `9dbfc8a3917f14355dcb2a83b0d574fefee82eddb03da8eb95237487819e4eac` |
| A1 | 445941468 | 18:02:23 | `4aa82365ee3c98289a7437932f656b3a94b5c72dfceff7bc640fbe52bb846a0d` |

After stopping: `source ~/.cargo/env`, `git pull --ff-only`, exact SHA check,
`set -o pipefail; make gate 2>&1 | tee <owned-logs>/perf3-0d49e39-gate.txt`.
Both Linux gates passed (447 replay tests, one ignored manual benchmark;
format/check/Clippy/workspace/doc tests/release build). P1 also ran the real-SVM
benchmark with `--nocapture`, output `perf3-0d49e39-benchmark.txt` in its logs.
Its x86_64 structural outcomes match ARM64: rotating 3/48 loads, sparse 1/5,
payload-pressure 48/48. Five-sample median retained/cold elapsed for 48 banks:
rotating 56.22/57.48 ms, pressure 54.69/57.65 ms. Tiny no-op ELF and timing
variability preclude extrapolating these numbers to mainnet speedup. Both arms
now include local metric collectors; timings are not a before/after telemetry
overhead comparison.

Run commands in new tmux sessions, working directory `/home/bm/prototype`:

```sh
source ~/.cargo/env
# P1: bm-p1-0d49e39
make run LEDGER_DIR=/home/bm/.blockmachine/ledger LOGS_DIR=/home/bm/.blockmachine/logs SNAPSHOT_DIR=/home/bm/.blockmachine/snapshots
# A1: bm-a1-0d49e39
make run LEDGER_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/ledger LOGS_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/logs SNAPSHOT_DIR=/home/bm/.blockmachine/perf-4d22b6a-a1/snapshots
```

No extra flags or cap overrides. P1 log `bm-20260910T175552Z.log`, PID 733393;
A1 log `bm-20260910T180449Z.log`, PID 742622. Startup logs explicitly confirm
checkpoint resume (no re-extract) at the selected slots. Both reached phase 9.
No old A1 default-ledger operation, rotation, signal escalation or host admin.

## Live admission evidence

Bounded reads from each host's default loopback `/metrics` endpoint. Raw selected
metrics, UTC times, monotonic times and arithmetic deltas are saved under the
owned logs. No counter resets occurred; gauges are reported as endpoint changes,
not counter rates. Feed/oracle gauges are emitted at the existing log cadence
and need not align precisely with immediate freeze/cache counters.

P1 `perf3-0d49e39-sample1.txt`: 17:58:33.492–18:01:33.678 UTC,
180.186 monotonic seconds. Feed-reported frontier +289 (1.604/s), matches +289,
unreconciled +1, lag 46,466→46,761. Candidate count 32,830 = 9,076 inherited +
18 rediscovered + 23,719 payload-refused + 17 idle, zero new admissions.
Payload owner fixed at 939,446,256 / 939,524,096 bytes. Native successful
load notifications +23,674, discovery hits +18. Freeze and callback counters
have different boundaries, so their deltas are not an exact per-load join.

Simultaneous five-minute follow-up:

| Measurement | P1 sample2 | A1 sample1 |
|---|---:|---:|
| UTC window | 18:07:07.999–18:12:08.166 | 18:07:07.968–18:12:08.067 |
| Monotonic seconds | 300.167 | 300.099 |
| Shadow processed slot | 445900943→445901315 | 445941538→445942077 |
| Processed slot advancement/s | 1.239 | 1.796 |
| Feed-reported frontier change | +377 | +530 |
| Frozen banks | +372 | +539 |
| Matched / computed / aged-out delta | +376 / +377 / +1 | +528 / +530 / 0 |
| Pending at end | 7 | 14 |
| Lag | 47230→47802 | 6637→7041 |
| Freeze candidates | 41712 | 63720 |
| Inherited / rediscovered | 13483 / 38 | 24059 / 78 |
| Newly admitted / payload-refused | 7 / 28145 | 17 / 39475 |
| Idle / latest-not-loaded | 39 / 0 | 90 / 1 |
| Other exclusions / missing-receipt | 0 / 0 | 0 / 0 |
| Successful native cold-load notifications | 28198 | 39418 |
| Payload owner bytes at end | 939463500 | 939521662 |
| Retained total bytes, start→end | 5024253441→4987613682 | 4663265057→5936542717 |
| Nested program-cache worker seconds | 185.509 | 252.262 |
| Nested JIT worker seconds | 95.748 | 121.592 |

Mismatch, cluster disagreement, prefetch fault and flush error counters were
zero at both endpoints in all samples. P1 already carried 47 unreconciled hashes
before replacement and reached 51 by the final sample; this is not correctness
acceptance. A1 remained zero unreconciled. At 18:12:25 A1 logged a 10.26 s stall,
then progress by 18:12:36; cause unclassified, not inferred from no_work.

These observations identify payload refusal as the dominant **freeze exclusion**
(67.5%/62.0% of candidates in the paired window), with substantial cold-load/JIT
work. They do not quantify CPU concurrency, prove a causal throughput change,
or show that admission is the only speed limiter. A1's retained bytes grew during
post-resume warmup (not a steady-memory proof). Rates are below target on both.

## Next fix selected by evidence

Investigate ranked replacement of already-owned payloads under the same lifetime
quota. Current `retain_program_cache` ranks candidates but always propagates any
eligible inherited wrapper regardless of rank; new higher-ranked code cannot
displace those lifetime charges. The existing score-admission fixture reproduces
this with a newly hotter competitor while the old wrapper remains pinned. A
replacement fix must stop propagating lower-ranked optional owners, preserve
their old bank/private-reader leases until retirement, and demonstrate eventual
admission after actual owner release. It must also cover cold reloaded statistics
versus inherited statistics, exact-parent/sibling/environment/owner barriers,
and real pressure/root progress. No guessed eviction or policy change is landed
in this diagnostic iteration.

## Final handoff

At 18:12:45 UTC both hosts were running the named tmux/PIDs on clean `0d49e39`
checkouts. `/proc/<pid>/exe` and on-disk binary SHA-256 agree on both hosts:
`eb1110fc9a2b3ad8f52971334dbfcf02ff8ec9b65816cf514028a6e7a8ab6e92`.
P1 had 377 GiB disk free, MemAvailable 19,716,984 KiB; A1 750 GiB and
52,393,536 KiB. Both live stores are in-use, not newly certified clean checkpoints;
the next replacement still requires supported stop and fresh clean verification.
P1 diagnostic and A1 soak remain running at handoff. No autonomous follow-up is
scheduled. Target 300 ms/slot (3.333 advancement/s), catch-up, tip-hold, oracle
coverage and sustained acceptance remain open.

The sanitize-entry index assumption was also source-reviewed: native
`entry.rs:329–410` is serial within one entry even above the 200-transaction
parallel threshold. A pre-callback sanitation error short-circuits collection,
so it cannot shift a later callback index. No change was needed; callback-bypass
failures do not gain fatal transaction capture from that optimization.
