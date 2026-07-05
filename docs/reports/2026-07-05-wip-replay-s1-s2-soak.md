# Soak: wip-replay S1 (verify-overlap + PoH/tick) + S2 (commit off feed) (2026-07-05)

> **Status: IN PROGRESS.** Validating the `wip-replay` execute-path line before
> promotion to `wip`. Fidelity holding (`mismatched=0`), no `BlockVerify` halts
> after the `verify_ticks` fix. Final numbers + hold-at-tip pending.

## What is being validated

The `wip-replay` line (`docs/design/wip-replay-execute-path.md`), specifically the
two fidelity-sensitive changes:

- **S1** (`c7c1b24`) — verify-overlap + PoH entry-hash chain + `verify_ticks`. Moves
  sig-verify off the serial `sanitize_verify` prefix and adds the previously-absent
  PoH/tick verification (1:1 gaps #1+#2).
- **S2** (`e4452e9`) — commit on the handler threads, off the feed critical path.

Plus S3 (read-cache 4 GiB default; soak run with `REPLAY_READ_CACHE_BYTES=8 GiB`),
S5 (`feed_dispatch_ns` instrumentation), F3 (fail-loud defaults).

## Setup

- Host: Nuremberg (`ssh snapshot`), 12 cores, 31 GiB, Jito ShredStream ingress.
- Build: `wip-replay @ 2889690` (release).
- Resume from the persisted checkpoint of the prior repair-only soak
  (`bank_slot=430941499`) on the existing mmap store (no re-extract).
- `REPLAY_READ_CACHE_BYTES=8589934592`, quiet logs, gossip `:8002`, Jito loopback `:8001`.

## Finding 1 — the soak caught a real `verify_ticks` fidelity bug (fixed)

The first S1 build **halted at slot 430941504: "too many ticks"** — a **false
positive** in the new `verify_ticks` (`bankhash_mismatched=0` throughout: the replay
itself was byte-perfect, only the new check was unfaithful).

- **Root cause:** the initial `verify_ticks` assumed a full slot has exactly
  `ticks_per_slot` ticks. But PoH is **continuous across cluster-skipped slots** —
  the frontier jumped 430941499 → 430941504 (500–503 were skipped), so the block at
  504 (parent 499) legitimately carries `(504-499)*64 = 320` ticks, not 64. The
  check tripped on `320 > 64`.
- **Fix** (`2889690`): port agave's **cumulative tick-height** model exactly —
  `next_tick_height = (parent_slot+1)*ticks_per_slot + tick_count` checked against
  `max_tick_height = (slot+1)*ticks_per_slot` (`blockstore_processor.rs::verify_ticks`
  + `Bank::{tick_height,max_tick_height}`). Threaded `parent_slot` through
  `verify_block`. The PoH entry-hash chain verify was already correct across the
  skip; only the tick-count assumption was wrong. New test
  `verify_ticks_accepts_a_block_after_skipped_slots` covers the exact case.
- **Takeaway:** the hard-halt discipline worked as intended — it surfaced a
  correctness gap unit tests missed (no skipped-slot fixture) and refused to press
  past it. Re-deployed and cleared the previously-halting region cleanly.

## Finding 2 — the S1 throughput win lands (serial verify prefix collapses)

Measured (catch-up, saturated pipeline; 2 min rate windows, sampler
`/tmp/soak-samples.log`):

| metric | pre-S1 baseline | S1+S2 (this soak) |
|---|---|---|
| serial `sanitize_verify` | ~125 ms/slot | **~10 ms/slot** |
| realized parallelism | ~2.40× | ~2.0–2.4× |
| true-DAG ceiling | ~3.03× | ~2.7–3.3× (region-dependent) |
| realized/ceiling | ~0.79 | ~0.72–0.77 |
| `feed_dispatch` fraction | (n/a) | **~0.10** of the execute wall |

- **S1:** the 125 ms/slot serial sig-verify prefix moved off the critical path into
  the overlapped verify thread → ~10 ms/slot. The dominant serial cost is gone.
- **S2:** commit is off the feed thread, but the realized/ceiling ratio is ≈flat.
  S5's new `feed_dispatch_ns` gauge shows why: ~10% of the execute wall is now the
  feed's per-entry recv→finish→dispatch loop — the residual serial cost and the
  concrete **S4 (cross-slot pipeline)** target. (S4 was gated pending exactly this
  measurement.)

## Fidelity

`bm_bankhash_mismatched_total = 0` throughout (matched climbing; N slots at the tip
TBD). No `BlockVerify` halts after the fix. <!-- fill: final matched count, hours,
hold-at-tip lag, resource footprint -->

## Conclusion (pending)

<!-- fill once the soak reaches + holds the tip:
  - total matched slots, wall-clock hours, mismatched=0
  - held lag≈0 at the tip? slots/s vs cluster
  - promote S1–S5+F3 to wip
  - S4 re-scoped against the measured ~feed_dispatch cost -->
