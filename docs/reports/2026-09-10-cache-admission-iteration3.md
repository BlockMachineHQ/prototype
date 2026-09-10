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

Rollout/live admission measurements pending at this local record. Target
300 ms/slot (3.333 advancement/s), catch-up, tip-hold and sustained gates open.
