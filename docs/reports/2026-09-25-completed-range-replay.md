# Completed-range replay experiment — September 25, 2026

## Identity and scope

Base BM `4ba1d60207b50ed8b0c809f0d2bf54864b52c752`, clean experimental worktree
`prototype-incremental-replay`, branch `experiment/incremental-replay`. Agave
`81df517003e157faf79b712424ba2c58550f4fd6`; manifest, lock and matching native
checkout verified. No dependency or feature changes.

Operator requested code implementation/landing and subsequently authorized iterative
A1 `make stop` / `make run`. This report records the complete-slot range slice and
local checks, not general partial-slot replay or a live speedup.

## Implementation

`replay_slot` retains complete-input identity/generation and reservation ownership,
but sanitizes and submits each actual completed entry range in order. It tracks
cumulative tick hash count, actual delivered tick height, transaction offsets and
last entry hash. Tick rejection is synchronous; native owned PoH starts before
sanitation on a separate four-thread hash pool; signatures are independent jobs.

`execute_slot_ranges` keeps one shared native attachment across range delivery.
`delivery::deliver_entries` implements the native `ReplayEntryProcessor` seam and
uses `process_entries_with_processor`, preserving lock/retry/unlock/submit/tick
ordering. Boundary registration pauses handlers, updates the blockhash queue and
RecentBlockhashes sysvar, and then advances tick height. Freeze updates SlotHistory
without registering the blockhash twice. Tick-only banks do not create scheduler
workers or execution leases.

`Verification` uses native `AsyncVerificationProgress` and result ordering. Every
job owns payload/reservation lifetime. A caught worker unwind still runs the process
panic hook, returns a result for pending-job accounting, and produces a terminal
`SlotReplayPanicked`; it cannot recycle as an ordinary failed candidate. Both
explicit completion and Drop drain pending work before restoration. Error-free,
drained queues are recycled; failed queues are dropped. The native 100,000-slot
result-channel allocation is separately reserved (11,204,096 bytes on this target),
with source provenance guarding the native capacity. Attempt reservations reclaim
idle native/verification ownership before refusing capacity held by the same driver.

The implementation still knows all raw positions/request upper bounds before
execution. It does not expose prefix-ready window input, create a bank before its
terminal block ID is known, or suspend an unfinished retained workspace. Those are
the next lifecycle/identity changes, not behavior provided by this slice.

## Review corrections and tests

The operator-requested read-only grill review identified reclaim-before-refusal,
per-slot queue churn, an obsolete benchmark dispatch and timing-meaning changes.
Corrections were integrated before the final gate.

New tests cover cross-range write dependencies/hash equivalence at one/four handlers;
earlier prefix effects before later sanitation, tick, PoH or signature rejection;
no invalid freeze; cleanup/refunds; independent asynchronous error ordering; worker
panic accounting/drain/isolation; clean collector reuse and reclaimable queue pressure.
Existing production retained/window fixtures continue exercising decoded input.
These are bounded BM integration and shared-native primitive checks, not independent
full-Bank replay parity across all inputs.

During development, tick-first rejection exposed two old fixtures missing valid tick
structure; they were corrected rather than preserving sanitation-first behavior.
Creating scheduler workers for tick-only anchors perturbed budget fixtures and was
removed. The queue charge also required the voter-count budget fixture to explicitly
allow queue memory while still excluding the erroneous delegation-count allocation.

Commands used the existing local build cache through
`CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype/target`:

- `cargo check -p bm-replay --locked --lib`
- `cargo test -p bm-replay --locked --release --lib range_`
- `cargo test -p bm-replay --locked --release --lib replay_reservation`
- `cargo test -p bm-replay --locked --release --lib rejected_alt_sanitation`
- `cargo test -p bm-parity --locked --release --test source_provenance`
- `cargo test -p bm-replay --locked --release --lib completed_range_matched_input_benchmark -- --ignored --nocapture`
- Final complete `make gate`: formatting, workspace check, warnings-denied Clippy,
  release tests/build, profiling selftests passed. Replay: **484 passed, five manual
  ignores**; shred: **105 passed**; source provenance: **nine passed**.

The synthetic benchmark alternates one range versus nine ranges for the same 64
transfers, with four warmup runs and eight recorded samples per handler width.
All hashes agree. Recorded full-call wall times span 1.709–1.853 ms at one handler
and 1.659–1.747 ms at four. It compares segmentation within the new implementation,
not old/new performance or live throughput. The former legacy/native benchmark
would otherwise silently have selected the new native path twice.

## Timing contract

`bm_replay_execute_ns_total` now measures the range-pipeline envelope, including
overlapping sanitation and submission. Its old execution-only interpretation is
invalid for cross-revision comparisons. Logs call this `range_pipeline_ms` and label
summed SVM service/envelope as `svm_work_per_pipeline_wall`. Use exclusive slot wall
partitions and whole-slot lifecycle for cross-revision wall comparisons.

Verification wall attempts now represent per-range tick/PoH/signature operations;
their overlapping service durations are not a slot wall total. The separate exposed
join tail remains a feed-wall measurement. Profiling recognizes `bmReplayHash` as
transaction sanitation/hashing rather than unexplained replay work.

## Read-only A1 baseline before deployment

Verified clean `3abef09b2ccf7f5458fc6b70889456cdf33ff28d`, PID 1051095, pane `0:1.1`,
default Jito flags/normal paths, matching checkout and running executable SHA-256
`20955255825f8011b879c7b14b59f3f21b033d3c6243d959c4b306ab1cd986c8`.
No stop/rebuild/pull was performed for this baseline.

Direct local metrics and `/proc` were sampled at 03:33:08.259Z and 03:34:08.338Z,
60.079 seconds apart. Immediate successful attempts/processed slots advanced 252;
periodic computed/matched counters advanced 237, illustrating publication skew.

- Slot lifecycle: 30.992 seconds / 252 attempts ≈ 122.98 ms/attempt.
- Exclusive slot execution stage: 26.622 seconds / 252 ≈ 105.64 ms/attempt.
- Sanitation: 1.043 seconds / 252 ≈ 4.14 ms/attempt.
- Exposed verification join: 0.230 seconds / 252 ≈ 0.91 ms/attempt.
- Feed idle: 17.563 seconds; feed root: 6.932 seconds.
- Major faults: +12,004. CPU: +19,824 clock ticks.
- Lag gauge: 46 → 44. Observed-tip/processed gap: 34 → 9; different definitions.
- Final accounting: 502,931 computed = 502,313 matched + 609 unreconciled + 9 pending.
  Phase 9, zero mismatch/flush error. Old leg remains running at this report's
  local-validation point.

Different live workloads/cache state and timing meanings prevent causal speedup
claims from this baseline alone. Deployment, Linux validation and resume results
belong in a subsequent exact-revision runtime report.
