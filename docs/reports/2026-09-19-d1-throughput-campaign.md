# D1 throughput campaign: 0.47 → 1.2–1.3 slots/s, floor re-confirmed (2026-09-19/20)

Branch `bm-native-driver-cutover`, host `bm-eu-d1`, operator directive:
iterate fixes until sustained 2–3 slots/s. Runs `bm-d1-pipe-{5..15}`
(console logs `/tmp/bm-pipe{5..15}-console.log`), all resumed from the
session's clean stores with the turbine/jito profile, 12 GiB view, pinned
snapshot peer, `--replay-pipeline 4`.

## Landed changes (each gated locally and on D1)

| Commit | Change | Effect on sustained rate |
|---|---|---|
| `13df65f` | frontier-first bounded hint scan (was 1–2 hints/tick round-robin) | 0.47 → 1.02/s |
| `fd68e0a` | repair: 512 target slots, 250 ms cooldown, 4096/tick budget | (with scan) 1.0/s |
| `f21531a` | repair: redundancy 3→2, per-peer 0.8 req/tick | 1.0 → 1.29/s |
| `20569b0` | repair: 512-slot deep frontier probing (runway building) | window complete slots 154 → 2,000+ |
| `5ea41de` | settle/next-admission overlap + root batching (lag 8) | coordinator restructure |
| `286cbc3` | same-tick re-gather after progressing steps | 1.17–1.29/s plateau |
| `9174be9` | skip idle steps; dirty-gated repair-selection reinstall (main thread was 94% CPU) | plateau held |
| `fedf7da` | parallel leader-sig verification at admission (16-shred chunks) | plateau held |
| `6c6d01a` | prepare slots ahead of frozen parent (attach-only critical path; parent-ledger-meta gated) | in-flight duty 50% → 65% |

Net: **0.47 → 1.17–1.29 sustained slots/s (2.6×)** across two-to-three
10-minute windows per iteration; zero dropped attempts; clean checkpoints
published on every `make stop`.

## Where the remaining time goes (measured)

- Worker `process_single_slot`: **p50 554 ms, p90 ~716 ms** at 1–2k tx/slot
  (unchanged by every coordinator fix — this is the intra-slot floor:
  unified-scheduler dependency round trips plus storage stalls).
- Execution-time storage: the acc-seam's direct prefetch performs ~390
  reads / ~33 MB per slot (86 KB average), ~30% of per-slot wall in IO;
  disk at 15% util, 36 MB/s — latency-bound random index reads, not
  bandwidth.
- Coordinator residual after all fixes: ~200–300 ms/slot (settle is <50 ms;
  the residual is admission bookkeeping, publish/root amortized work and
  tick overhead), overlapped as far as the serial parent gate allows.
- Supply is no longer binding: with deep probing the window holds 2,000+
  completed slots; in-flight duty 65%.

## Verdict against the 2–3 slots/s target

Not achieved. Linear catch-up rate = 1/(per-slot execution floor +
un-overlappable residual) ≈ 1/(0.55–0.65 s) ≈ 1.5–1.8/s ceiling, and the
measured storage stalls hold the floor at ~0.55–0.65 s on this host. The
two remaining levers, both substantial separate workstreams:

1. **Execution-storage stalls (acc-seam)**: ~30% of per-slot time is
   random ~86 KB reads (index segments) on handler paths missing the
   decoded LRU. Needs an index/read-pattern investigation (bucket-sized
   reads per account lookup), not a cache-size knob.
2. **Native preparation/verification seam**: splitting `process_single_slot`
   so consecutive slots' work overlaps further requires pinned-fork
   exports/changes (protocol-adjacent decision per CLAUDE.md).

The repair side now demonstrably supplies ≥1.3 slots/s of completed slots
(runway of thousands), so neither lever is blocked by ingress.

D1 ends with a clean resumable store (root ≈ 448,44x,xxx), no bm running.
