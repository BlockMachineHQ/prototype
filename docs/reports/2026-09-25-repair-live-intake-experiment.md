# Repair/live-intake experiment — September 25, 2026

## Identity and scope

Code-first experiment authorized by the operator in branch
`experiment/repair-live-intake`, worktree `prototype-repair-live-intake`, based on
BM `e889150ffe7f583ddd0711b18430ad1d4bd12092`. This report describes the accompanying
worktree patch. Cargo pins/lock remain unchanged at Agave
`81df517003e157faf79b712424ba2c58550f4fd6`. Its clean local checkout and production
repair source were inspected before implementation. No host operation, runtime
restart, commit or publication was performed in this implementation slice.

## Changes

- `lib/shred/src/repair_eligibility.rs` adapts native `RepairEligibility` timing:
  first observation of a data FEC ordinal backfills unseen earlier ordinals;
  missing shreds wait 250 ms; later arrivals within an observed FEC do not reset
  its age. Normal highest requests wait for the newest observed FEC, empty slots
  remain immediately discoverable, and a known last index suppresses highest
  requests. Timestamp subtraction saturates as in native behavior.
- Native eligibility methods are private/crate-private. The narrow adapter uses
  the native data-shreds-per-FEC constant and is documented against the exact pin;
  native source blobs are now included in the existing provenance gate.
- Window target generation captures actual received-data height, last index and
  generation under its existing lock. For disconnected repair fragments, height
  includes the observed selected-version fragment, not an inferred requested end.
  Eligibility filtering and timing allocation happen on owned targets outside
  that lock. Replacement generations restart timing; state below root is pruned.
- Unknown-slot and explicit duplicate discovery retain their existing bypass.
  BM has no separate native generic unknown-last-index traversal; this patch does
  not introduce it or claim equivalence of overall repair scheduling. Existing
  target ordering, cooldowns, fanout, budgets and authoritative response/insertion
  admission remain unchanged.
- `lib/replay/src/feed.rs` waits for completion or vote-channel readiness without
  consuming a message. The next iteration retains completion-before-vote bounded
  draining and mandatory disconnect handling. Already queued input and arrival
  between the empty check and waiting both wake the feed. Spurious readiness is
  handled by ordinary polling on the next iteration.
- The 100-ms timeout remains the maximum idle polling interval for atomic exit,
  fatal/flush-worker failure and periodic maintenance. Already observed exit/fatal
  skips waiting before entering shutdown. During root drain, waiting remains
  enabled to avoid spinning merely because the exit flag stays set.
- Comments now acknowledge repair's per-response window admission lock. This
  slice does not remove planning/insertion lock contention or implement partial
  slot replay.

## Validation

Local macOS checks:

- `cargo test -p bm-shred --release --locked repair_grace`: **4 passed**.
  Deterministic 249/250-ms boundary, earlier-FEC inference, no timer refresh,
  discovery/last-index rules, replacement/root handling, and a real signed-shred
  window fixture where live gap fill precedes repair-only completion.
- `cargo test -p bm-replay --release --locked idle_wait`: **2 passed** after fixing
  a scoped-test closure ownership compilation error. Covers queued/racing input,
  wakeups through either channel, no consumption/loss and disconnect visibility.
- Complete `make gate`: **passed**. Formatting, all-target workspace check,
  warning-denying clippy, workspace release tests, release build and profiler
  selftests. Replay: **480 passed / 5 existing manual ignores**; shred: **105 passed**.

These establish bounded local behavior, not independent full Agave replay parity
or measured performance improvement. The source-blob gate detects reference
changes; it does not by itself prove adapter equivalence.

## Next measurement

Compare direct-ingress request volume, useful repair insertions/completions,
queue/drop counters, feed idle, replay/slot wall and exact oracle accounting on
a named clean deployment. A request reduction alone is not success: genuinely
missing-range completion and repair-only progress must remain healthy. The
pre-change A1 observation is historical, not a matched after-patch benchmark.
Retained timing memory under a stalled root and live latency remain unmeasured.
