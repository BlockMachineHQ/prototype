# Bootstrap verify fold page-thrash wedge and append-vec-major fix (2026-09-10)

Revision under test: `58ce2e2` (fee-governor fix) on `v0.1-agave-runtime-imports`,
launched by the operator on both P1 (`bm-20260910T074815Z.log`, pid 207849) and
A1 (`bm-20260910T074819Z.log`, pid 75792) at 2026-09-10T07:48Z with default
`make run` flags. Both hosts extracted, scattered (phase A) and built the base
index (phase B) normally, then entered the silent post-`base index built`
window (`extract_attempt` tail, `lib/snapshot/src/lib.rs`) and stayed there.

## Observed wedge (both hosts, identical)

- `bm_phase 5` held; `bm_stage_active{base_index}=0` (stage flag cleared at
  `base.rs` before the window starts), so the dashboard showed "base-index"
  for what is actually `AccountsStore::open` + SlotHistory/status validation +
  the `verify::verify` account-image gate.
- Steady-state: P1 ~1.7 GiB/s disk reads at ~14.2k major faults/s
  (~118 KiB/fault); A1 ~2.0 GiB/s at ~18.4k faults/s (~113 KiB/fault);
  9-14 threads in D state; ~2-3.4 cores CPU; fault and byte counters linear
  for 75+ minutes with no deceleration (P1 66.5M faults, A1 152.9M faults by
  10:20Z).
- Cumulative window reads exceeded the ~530 GiB unique image (476 GiB
  append-vecs + 53 GiB index) by ~8-10x and kept growing.
- SIGINT/SIGTERM cannot interrupt: the `ctrlc` handler (`bin/bm/src/main.rs`)
  only sets the exit flag / pokes the shutdown channel, which nothing consumes
  until the replay join path. `make stop` would time out without effect.

## Root cause

`Base::fold_winners` iterated the 256 pubkey shards via rayon `par_iter`,
dereferencing pubkey-sorted `IndexEntry`s into all ~430-500k append-vec mmaps.
Each 4 KiB page holds ~10 accounts belonging to ~10 different shards, visited
far apart in time; with page cache (23-54 GiB) far below the image, each visit
re-faults the page (plus kernel readaround), multiplying I/O ~10x. Each winner
is still folded exactly once, so the fold terminates in principle — at the
observed worst-case granularity the ETA was 10-20 hours. The verification gate
(`docs/reports/2026-09-09-account-locks-snapshot-verification.md`) was
exercising live at mainnet scale for the first time.

## Fix (`5a22784`, gate-green locally 817 tests and on P1 Linux gate)

`lib/store/src/base.rs` `fold_winners` is now append-vec-major:

1. Two sequential passes over the shard index mmaps collect per-append-vec
   winner offset lists (exact-capacity vectors; av_index bounds validated as
   before).
2. Per-file offsets sort, then each append-vec's winners fold in ascending
   offset order, parallel across files — pages fault once, hot.
3. The folded record set and the order-independent accumulator are unchanged,
   so lt-hash/capitalization results are bit-identical.
4. Bounded progress logs added ("validating snapshot account image" in
   `lib/snapshot/src/lib.rs`; collect/fold/progress lines in `base.rs`) so the
   window is no longer silent.

## P1 live validation (`5a22784`, log `bm-20260910T102240Z.log`)

Operator selected P1-only rotation: SIGKILL of the wedged run (store-safe —
`bank_slot` publishes only after verify; the next attempt wipes and rebuilds),
pull, full Linux `make gate` (GATE-EXIT=0, all suites ok), tmux relaunch
(session `bm-p1-run-5a22784`, pid 221769). Timeline:

- 10:24:42Z phase A scatter start; 10:32:23Z phase A done
  (1,171,820,716 accounts, 429,665 append-vecs, 497 s).
- 10:34:09Z validating snapshot account image (status cache, lt-hash,
  capitalization) — new log line.
- 10:39:50Z winner locations collected: winners=1,166,087,541, 429,665
  append-vecs, 338 s (includes the mmap-open wait).
- Fold data pass: linear progress lines 23 s -> 205 s; winners folded at
  10:43:38Z (226 s, sort 228 s overlapped).
- 10:43:40Z **verified snapshot account image (lt-hash + capitalization)**:
  slot 445862023, winners 1,166,087,541, capitalization 633,830,994,754,270,247,
  accounts_data_len 343,659,087,233 == manifest — the account-image gate's
  first live pass on real mainnet data, and behavioral identity of the
  rewritten fold against the manifest expectation.
- Phase 7 -> 9; replay running with zero mismatches from the first window
  (see STATUS.md current state for the ongoing run).

## Not fixed / follow-ups

- A1's wedged `58ce2e2` run was left in place by operator decision (potential
  passive completion); its fold still projects many hours and holds the host.
- `Base::scan_owned` (epoch reward/stakes recompute) still walks shard-major
  with the same access pattern; no epoch boundary has exercised it live. The
  same append-vec-major treatment applies when that becomes an observed
  failure or is separately selected.
- Signal masking during the bootstrap tail (SIGINT deferred until replay)
  remains a known lifecycle gap; the fold is no longer multi-hour, shrinking
  but not removing the window.
