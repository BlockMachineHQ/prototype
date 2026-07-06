# Soak: wip-replay S1 (verify-overlap + PoH/tick) + S2 (commit off feed) (2026-07-05)

> **Status: PASS.** ~19 h / **170,367 matched slots, `mismatched=0`**, zero
> `BlockVerify` halts (after the `verify_ticks` fix), held **`lag=0` at the live
> tip** throughout. S1–S5 + F3 validated; ready to promote `wip-replay` → `wip`.
> The soak also caught a real `verify_ticks` fidelity bug on the first build
> (skipped-slot tick accounting) — fixed and re-validated (Finding 1).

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

## Finding 3 — spikes are absorbed: bounded micro-excursions, no death spiral

The pre-S1/S2 line opened a **7,858-slot** lag under a heavy-traffic stretch
(`docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md`). This soak, at
the tip on live turbine (Jito proxy up, repair idle — `target_missing_shreds=0`):

- **Max post-tip lag excursion: 73 slots**, always self-erasing within seconds.
- 24 of ~154 at-tip intervals ticked lag > 20 — each aligned with a **heavy block**
  (2× `sanitize_ms` / txs-per-slot), i.e. block-weight variance, not a stall.
- At-tip throughput: **min 2.05 / median 2.48 / max 3.03 slots/s** (cluster ~2.5).

**Why the micro-spikes exist (normal for any validator):** the cluster produces a
slot every ~400 ms regardless of weight, but replay cost scales with txs/CU.
Measured per-slot replay wall **avg ~406 ms, max ~1000 ms** (tx/slot avg 1,374, max
3,582). bm's average sits right at the ~400 ms cadence, so its steady-state margin is
razor-thin: a single heavy 1000-ms block puts it ~1.5 slots behind, a run of them
~40–70 slots, then light blocks (<400 ms) restore parity. Bounded-and-recovering =
healthy (agave validators show the same per-slot variance); the prior *unbounded*
death spiral is gone. Widening the margin so sustained-heavy stretches don't wobble
is the **S4 (cross-slot pipeline)** lever + more cores (a production validator runs
24–64 vs this box's 12).

## Fidelity + throughput (final)

- **`bm_bankhash_mismatched_total = 0`** across **170,367 matched slots**
  (`slots_total = 170,641`), snapshot resume `430941499` → `431112812` (~171 k slots,
  ~19 h). Zero `BlockVerify` halts after the fix.
- Serial `sanitize_verify` prefix **125 ms → ~10–40 ms/slot** (S1; catch-up ~10 ms,
  heavier live-tip blocks ~40 ms). Realized parallelism ~2.0–3.5× of a ~2.7–5.0×
  true-DAG ceiling (region-dependent), ratio ~0.72–0.77. `feed_dispatch` ~10–13% of
  the execute wall (S5) — the residual serial cost and the S4 target.
- Footprint: RSS ~24 GB (mostly the mmap base, page-cache-backed), ~4.6 / 12 cores.

## Conclusion

S1 (verify-overlap + PoH/tick), S2 (commit off the feed thread), S3 (read cache),
S5 (feed-dispatch instrumentation), and F3 (fail-loud defaults) are **byte-faithful
and stable** over a ~19 h / 170 k-slot live-mainnet soak that held the tip. The
biggest serial bottleneck (the 125 ms sanitize prefix) collapsed, and transient tx
spikes are absorbed with bounded ~70-slot wobbles vs the prior 7.8 k death spiral.

**Promote S1–S5 + F3 to `wip`.** Deferred/next, now with measured data:
- **S4 (cross-slot pipeline)** — re-scoped against the confirmed ~10–13%
  `feed_dispatch` + finalize/prepare residual; the lever to widen the sustained-heavy
  margin.
- **F2** (block cost-limit) — still blocked on SVM `loaded_accounts_data_size`.
- **Epoch-boundary** — separate `wip-replay-epoch` line (the remaining big 1:1 gap).
