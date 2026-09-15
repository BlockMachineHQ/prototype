# P1 final profiling: lag-episode attribution (2026-09-15T151928Z)

Operator-requested final profiling of the degrading P1 leg during the
root-cost iteration loop (branch `bm-replay-root-cost-experiment`, binary
`4433296` = iteration-1 rebase fix + iteration-2 sub-stage scopes; the
sub-stage wall data below comes from the same binary). Attach-only session on
the unchanged checkout; the leg was never stopped.

## Session

`profile-20260915T151928Z-bm-eu-p1` (bm-eu-p1, PID 2588497, checkout clean at
`4433296`): 30 s unprofiled baseline bracket, joint CPU (49 Hz dwarf) +
scheduler + switch-stacks, memory snapshots; on-host export and render with
the R1-fixed analyzer (JIT-map leaves labeled SBF execution). Census
sample/proc ratio 91.2%; unresolved leaf 19.2%.

## Observation

Rate collapsed to **1.93–2.00 slots/s** (baseline bracket unprofiled 1.93 —
profiler overhead ruled out) against tip 3.19–3.20/s; gap 4359→5103 over the
session hour (~2/s deficit at its worst). Zero mismatch, zero prefetch
faults, unreconciled stable. CPU 3.8–3.9 cores; ~550–580 major faults/s
sustained; worker states unchanged (running 19%, sleeping 71%, futex 41.5 s
vs rayon parking 27.5 s blocked across the scheduler window).

## Attribution

Wall per advanced slot (cpu window; morning session `103258Z` in parens):

| stage | now | (morning) |
|---|---|---|
| slot.execute | **366.9** | (225.7) |
| parent.replay | **407.7** | (254.9) |
| feed.candidate | 434.0 | (288.7) |
| verify.poh / signatures | 70.6 / 24.9 | (68.2 / 18.1) |
| root.rebase | 23.3 | (18.3) |
| root_write submit / adopt | 15.9 / 12.0 | (10.4 / 9.1) |
| root_commit preimages / publish | 8.0 / 5.9 | (—) |
| root_adopt status | 7.5 | (—) |
| feed.idle | 0.0 | (~95 at tip) |

CPU: transaction handlers 24.3%, exec-pool remainder 17.7%, verification
17.6% (sha2 11.1 s leaf), account resolution/loading **10.9%** (was 6.8%;
`FrozenAccountView::get_with_location` leaf 4.29 s vs 2.43 s), SBF JIT-truncated
7.6%, ed25519/curve25519 ~9%. Memory: RSS 20.5–20.9 GiB with **RssFile
7.2–7.5 GiB vs 9.4 GiB warm** in the morning session; host MemAvailable
11.7–12.2 GiB vs 14.1 GiB.

## Diagnosis (ranked)

1. **Heavier cluster slot window (external driver):** per-slot signature
   verification +38%, entries and execute +62% — the same pattern as the
   documented morning-window lag episode (772ea5e tip-hold report), heavier
   and sustained.
2. **Lag-amplifying cost growth (structural):** every per-slot cost that
   scales with unrooted-chain depth grew with the lag — account delta-chain
   reads (`get_with_location` +77% CPU share-relative), rebase 23.3 ms (more
   descendants per application), root path +30–50%. Deeper lag makes slots
   costlier, deepening the lag.
3. **Cold page cache after loop restarts (operational, self-inflicted):**
   two clean restarts in 90 minutes discarded ~2 GiB of warm base-store
   residency; sustained ~550–580 major faults/s reflect re-faulting the mmap
   under load.

The iteration-1/2 changes are excluded as causes: the deficit appears in the
untouched execution path, the same binary family held tip at 3.1/s for ~1 h
before the heavy window began, and the unprofiled bracket matches the
profiled rate.

## Disposition

- Leg left running (gap ~5.1k, zero mismatch); the prior heavy window passed
  and above-tip pace resumed without intervention. A third restart would
  deepen the cold-cache component; no action taken without a new operator
  decision.
- Iteration-3 targets confirmed and enlarged: the preimage/publish/status
  root-path work (13.9+ ms at this depth) and now the lag-amplifying account
  delta-chain depth in `get_with_location` — a catch-up-relevant structural
   target for the next loop iteration.
