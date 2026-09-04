# D1 fresh stakes-seed skip

**Date:** 2026-09-04
**Host:** `bm-eu-d1`
**Branch:** `v0.1-gpa-fresh-seed`
**Revision:** `1805b980a06ea76110fc5a58060c3b4afb6a471d`

## Purpose

Validate that a fresh checkpointless store with an empty durable delta can use
the manifest-restored Agave stakes cache directly, without rereading every
stake- and vote-owned account through the owner indexes. Cache initialization,
feature-dependent delegated-stake refresh, and readiness remain mandatory.
Resume behavior is unchanged.

## Preconditions and turnover

The D1 checkout was clean at `v0.1-gpa @ f6c279a`. No `bm` process was running,
but the prior default-path run had left
`/home/bm/.blockmachine/ledger/extracted/db/delta/dirty`, no reusable checkpoint,
and a log that ended mid-replay at `2026-09-03T23:48:14Z`. Its last periodic
accounting was 264,082 computed, 263,818 matched, zero mismatched, and nine
pending; there was no shutdown, process-exit, fatal, or mismatch line. The
operator separately authorized deleting that terminal 534 GiB ledger while
preserving `/home/bm/.blockmachine/logs/bm-20260903T000428Z.log`.

The checkout was switched cleanly to exact revision `1805b98`. The D1
`make gate` passed formatting, all-target checks, clippy with warnings denied,
435 release tests, and the release build.

## Run

- Tmux session: `bm-fresh-seed`
- Log: `/home/bm/.blockmachine/logs/bm-20260904T051034Z.log`
- Ledger: `/home/bm/.blockmachine/ledger`
- Snapshot archives: `/home/bm/.blockmachine/snapshots`
- Command: tmux-managed `make run`
- Flags: checked-in Makefile defaults, including `--fresh-snapshot`, Jito
  ingress, 2 GiB shred RAM, and 4 GiB read cache
- Snapshot bank slot: `444164557` (epoch 1028)

Relevant UTC timestamps:

| Event | Timestamp |
|---|---|
| Stake capture persisted (1,433,870 records, 395 MiB) | `05:25:04.934` |
| Phase 2 started | `05:27:25.400` |
| Phase 3 started | `05:27:25.644` |
| Manifest replay stake cache restored | `05:28:46.673` |
| Empty-delta indexed scan skip logged | `05:28:46.748` |
| Stake cache initialized and ready | `05:28:47.231` |
| Replay driver ready | `05:28:47.233` |

The manifest restore reported 1,433,759 captured accounts, zero location
fallbacks, 6,851 vote accounts, and 1,412,430 stake accounts. The ready cache
reported the same vote and stake counts with zero live-delta accounts and zero
tombstones.

The measured manifest-cache-restored to cache-ready interval was 0.558 seconds;
manifest-cache-restored to driver-ready was 0.560 seconds. The preceding
`f6c279a` fresh run measured 159.311 and 159.314 seconds for those intervals,
respectively. The change removed 158.753 seconds from the cache phase in this
comparison.

## Replay and stop

Before stop, metrics reported 6,636 computed, 6,623 matched, zero mismatched,
zero cluster-only, zero computed-unreconciled, 13 pending, zero repair insert
drops, and zero shred prefetch faults. The final shutdown log reported:

- 6,673 computed
- 6,660 matched
- zero mismatched
- zero cluster-only
- zero computed-unreconciled
- 13 pending

`make stop` sent one SIGINT directly to the exact running binary. `bm` exited
status zero and published a clean reusable checkpoint at slot `444171257`.
`state.bin` and `meta/resume_checkpoint` are present, the dirty marker is absent,
no `bm` process remains, and the checkout is clean at `1805b98`.

## Result

Pass for the fresh-bootstrap optimization: the redundant owner scan disappeared,
cache membership counts remained stable, exact replay reached and held tip with
zero mismatch/drop/prefetch fault, and the supported stop path produced a clean
checkpoint. This run did not test same-store reopen; the resume path is unchanged
in code and remains covered by the integrated restart test.
