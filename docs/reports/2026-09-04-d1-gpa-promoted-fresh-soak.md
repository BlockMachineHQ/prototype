# D1 promoted `v0.1-gpa` fresh soak

**Date:** 2026-09-04
**Host:** `bm-eu-d1`
**Branch:** `v0.1-gpa`
**Revision:** `910ca20` (clean checkout, in sync with origin; docs-only past
`1805b98`, so the running code is identical to the validated optimization —
binaries embed no git revision, so the leg is identified by checkout state and
launch log)

## Purpose

First fresh-snapshot validation run of the promoted `v0.1-gpa` line: confirm the
fresh-seed fast path (`1805b98`) replicates on the promoted head, hold tip with
zero mismatch, and leave the store through the supported clean-stop path.

## Preconditions and store turnover

D1 was idle after the `1805b98` experiment: no `bm` process, clean checkout. The
operator pulled the promoted branch (`910ca20`) and started a default
tmux-managed `make run` at 06:10:37Z. Default flags include `--fresh-snapshot`,
which by design never implicitly reopens a leftover store: the clean checkpoint
`444171257` store was discarded and re-extracted (operator confirmed fresh
validation was the intent).

- Tmux session: created 06:10:37Z (operator-attached)
- Log: `/home/bm/.blockmachine/logs/bm-20260904T061134Z.log`
- Ledger: `/home/bm/.blockmachine/ledger` (529 GiB after the run)
- Flags: checked-in Makefile defaults (`--fresh-snapshot`, Jito ingress, 2 GiB
  shred RAM, 4 GiB read cache)
- bm pid at stop: 3004636

## Bootstrap

| Event | Timestamp (UTC) |
|---|---|
| Phase 1: snapshot acquisition | `06:11:58.117` |
| Phase 2: leader schedule from store | `06:28:47.781` |
| Phase 3: initializing replay driver | `06:28:48.029` |
| Stake capture persisted (1,434,284 records, 395 MiB) | `06:26:43.137` |
| Manifest replay stake cache restored | `06:30:01.297` |
| Empty-delta indexed scan skip logged | `06:30:01.383` |
| Replay driver ready (`bank_slot=444176305`, epoch 1028) | `06:30:01.961` |

Full snapshot streamed at up to ~152 MB/s with unpack extracting concurrently.
Manifest restore: 1,433,815 captured accounts, zero location fallbacks, vote
`6,851` / stake `1,412,373`.

The fresh-seed fast path replicated: manifest-cache-restored to driver-ready was
0.664 seconds (restore-to-skip-marker 86 ms), against the pre-optimization
baseline of 159.314 seconds measured on 2026-09-03.

## Replay

Replay ran at tip for the entire session (lag 0–2 slots, ~3.1–3.4 slots/s both
sides, catchup ratio ≈ 1.0). Across every sampled window in the whole log:

- `bankhash_mismatched` = 0 (272/272 samples)
- `bankhash_cluster_only` = 0 (272/272)
- repair `insert_dropped` = 0, `request_errors` = 0, `sigverify_failed` = 0
- shred `prefetch_faults` = 0 (751/751 window samples)
- `buffered_slots_dropped` = 0

`bankhash_computed_unreconciled` was 0 in 241/272 periodic samples with
transient maxima of 1–4 near tip (computed slots awaiting cluster votes); the
final shutdown sample held 4 in-flight with 15 pending. No mismatch or fatal
occurred.

## Stop and result

The operator called the stop at ~07:15Z. `make stop` sent one SIGINT directly
to pid 3004636 from the same unchanged checkout. `bm` replayed through slot
`444185665`, exited status 0, and logged
`store checkpoint persisted (clean exit) bank_slot=444185665` at `07:15:41.057`.

- Replay span (driver-ready → checkpoint): 45 min 39 s
- Final accounting: computed 9,321 / matched 9,302 / mismatched 0 /
  cluster-only 0 / pending 15 / computed-unreconciled 4 (in-flight at signal)
- `state.bin` (47 MB) and `meta/resume_checkpoint` present; no `delta/dirty`,
  no `state.bin.tmp`; no `bm` process remains; checkout clean at `910ca20`

Pass: the promoted line's first fresh run replicated the fresh-seed fast path,
held tip for ~46 minutes with zero mismatch/drop/fault, and closed the store
cleanly at reusable checkpoint `444185665`. The store is clean and closed;
reuse requires a fresh operator decision (resuming requires removing
`--fresh-snapshot` under a task decision naming this checkpoint).
