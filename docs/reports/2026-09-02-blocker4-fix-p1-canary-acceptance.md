# Blocker-4 fix accepted on the P1 canary (db3ae38)

Revision `db3ae38` (`v0.1-spec-replay`): the feed completion map is sized to
the window span (`MAX_BUFFERED_SLOTS` 8,192 → 1<<19) and the harvest pass
self-heals in-window map holes from authoritative window state
(`ShredWindow::completed_slot_parent`), because completions are single-shot
and an evicted entry's fork-choice edge and vote harvest are otherwise lost
permanently. Regression tests: `harvest_pass_heals_completion_map_hole_from_window_state`
(bm-replay), `completed_slot_parent_reports_only_complete_untaken_slots` and
the repair-probe wedge-shape tests (bm-shred).

## P1 canary run

Host bm-eu-p1 (32-GB class — test host, not the soak envelope), tmux
`bm-soak`, log `bm-20260901T213757Z.log`, flags: fresh snapshot, jito
ingress, 2,048-slot/2-GiB shred RAM, 4-GiB read cache.

| Event | UTC 2026-09-01/02 |
|---|---|
| Launch (`make run`) | 21:37:57 |
| Snapshot unpacked (131,077 MB) | 22:39:43 (first feed window) |
| First exact bank-hash matches | 22:43:27 |
| Tip reached (lag ≤ 50) | 00:40:10 |
| Analysis snapshot (still running, healthy) | 05:24 |

Accounting at the analysis snapshot: `bankhash_computed=77,767`,
`bankhash_matched=77,647`, `bankhash_mismatched=0`, `cluster_only=0`,
`pending=14`, `computed_unreconciled=106` (oldest `443608110`).
`buffered_slots_dropped=0` and `replay_fatal=true` occurrences: 0 for the
entire run.

## The fix is load-bearing, not just preventive

`healed completion-map hole from window state` fired **14,350 times** —
126 during initial catch-up, then clusters aligned with two transient
post-tip excursions (starting ~01:23 and ~02-03h; peak observed replay lag
≈ 2,307 slots, `first_gap_above_frontier=0` throughout recovery). Both
excursions self-recovered to lag ≈ 1 with zero operator action. The steady
tail also shows a low-rate heal background (~16% of slots), consistent with
a completion-event/harvest-pass ordering race that the heal makes
idempotent; the map insert is duplicate-safe.

These excursions reproduce the burst-backfill conditions that produced the
absorbing zero-subtree-stake wedges on the two prior runs
(`443212937`, `443467567`, 12,040 s+ frozen). With the fix, neither
wedged: no frontier stall exceeded the 180 s wedge timeout after the
initial replay ramp (the only >60 s samples are 22:40-22:43, before the
first matches), and no wedge warning fired at any point.

Resources: RSS ≈ 23 GiB with 17-18 GiB available throughout; no sustained
reclaim; disk 78% used at analysis.

## Disposition

- Canary **accepted** against the stated criteria: tip reached and held
  (4h44m+ at analysis), zero mismatch/fatal/drops, no wedge-class stall.
- The run remains up on P1 as continuing canary evidence.
- Sustained Phase 1 soak moves to A1 (64-GB class) per the operator's
  2026-09-02 envelope decision: the target support class is 64-GB machines
  (A1 and the sahil machine class running Agave); 32-GB P1 page-thrashes on
  long soaks and eventually lags (consistent with the
  [2026-08-31 memory-pressure sample](2026-08-31-p1-a1-agave-memory-pressure-sample.md)).
- A1 rollout record: the `a8f18b4` soak was clean-stopped through
  `make stop` (exit 0, verified checkpoint) on 2026-09-02; the Phase 0
  `parity-run` worktree was detached (branch freed, artifacts untouched);
  the main checkout moved to `db3ae38` with a pristine Makefile; the soak
  launches from a fresh snapshot with the operator's 8-GiB read-cache
  profile (`READ_CACHE_BYTES=8589934592`).

Blocker 4's instrumented-repro remainder is closed by this evidence: the
harvest-path gating failure was the lost-edge mechanism, and the fix is
validated under live reproduction conditions.
