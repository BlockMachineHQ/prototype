# S7 One-Shot Latch Removal (Local Landing)

## Decision

The operator explicitly selected a new big-bang branch that removes the 52%
duplicate-confirmation latch and lands the remaining S7 coordinator wiring in
one cutover, accepting fix-forward on failures ("if things break we figure it
out as we face them"). This supersedes, for this branch only, the recorded
gates that required a divergence-evidence window on A1 and the S6
independent-capture prerequisite before the authority switch. It does not
waive correctness guards: Agave pins, fail-closed behavior, terminal-store
refusals, and the writer's contradiction/oracle checks are unchanged. S6
capture, S8 acceptance, and parity claims remain open.

Base: `5d03552` (confirmation-headroom fix, 735-test local gate). Branch:
`v0.1-observer-cutover`. Agave pin `3e516432e5d4029c16ee88c59a9bda02e997cb5a`,
Cargo.lock, checkpoint formats, and dependency identities are unchanged.

## What the cutover does

Production replay no longer executes a canonical latch-gated chain. The feed
thread acquires `ObserverRootWriter::enable` from the idle rooted bootstrap
workspace before any replay (acquisition failure is fatal), and:

- All execution is retained (`with_retained_parent`), admitted from completed
  children of retained parents via the existing fair/capacity-gated selection;
  the former 1-in-16 speculation cadence and `BM_SPECULATIVE_EXEC` toggle are
  gone. Completion-map hole healing and `ForkAncestry` seeding survive
  independent of the deleted raw vote harvest.
- Root application runs through `writer.apply_root` at
  `CommitmentTracker::supermajority_root` cadence (`apply_cluster_roots` was
  rewritten around the writer; no numeric clamping — a root whose exact frozen
  ancestry/source is unavailable defers under the retention bound). After each
  apply the coordinator publishes rooted account deltas/tombstones (including
  zero-lamport deletes), `Rooted`/`Finalized` pins, Confirmed/Processed
  repins, retires the confirmed chain/frozen/status registries, and reroots
  HSF/Tower/window/filter. Losing siblings never enter the slot-only oracle;
  only the selected rooted projection does.
- Shutdown drains a served-confirmed obligation, not a slot arithmetic check:
  `stop_serving_banks` fails processed/confirmed pins closed (finalized/rooted
  pins stay servable; publication continues), retained execution and the vote
  listener stay alive until the exact served confirmed lineage is rooted, then
  `writer.finish()` queues and drains the FIFO checkpoint barrier. Main — not
  the feed — performs the final `persist_on_shutdown` after joining mandatory
  workers and checking their failures. Drain timeout, worker death, storage
  failure, and fatal all still refuse the checkpoint and mark the store
  terminal.
- The epoch-boundary halt of the canonical loop is gone; retained execution
  carries branch-local epoch context (writer test 12 semantics).

## Removed with the latch

`lib/shred::ForkChoice` (the subtree latch) is deleted, including the raw
descendant vote harvest worker (`HarvestState`/`harvest_votes_inline`),
`publish_confirmed`, the `ConfirmedGate` and bm-local `Committed` slot phases,
the `view.confirmed_slot`/`committed_slot` watermarks, the vote listener's
fork-choice half and its window-gate counters, repair's fork-choice fallback
(published `RepairSelection` is the sole exclusion basis; conservative
discovery before the first selection), `next_action`'s gate half, the gate
metric family (`FORKCHOICE_*`, `REPLAY_GATE_WAITING`, harvest series,
`SHADOW_HSF_AGREE/DIVERGE`), the corresponding dashboard row/panels, and the
bm-latch parity fixture expectations (vendored HSF and vote-tally parity stay).
`record_differential` became `record_selection` (transition counting without a
latch baseline). Verified gossip votes still reach the exact-hash commitment
tracker and switch-proof evidence only — never HSF subtree weights (P0-2's
unverified-descendant-stake deviation is closed by deletion).

## Validation

Full local `make gate`: formatting, locked all-target check, Clippy
`-D warnings`, **693 top-level release tests**, release build. The observer
writer suite (14 tests) now includes
`production_coordinator_executes_no_vote_siblings_roots_winner_and_drains_served_bank`:
real shred insertion, no-vote retained execution of conflicting siblings,
winner rooting with actual deltas/tombstones on the accounts hub, served-bank
stop, obligation drain through a second root, `Rooted` event order
`[2, 4]`, clean checkpoint/reopen with exact continuation, and re-enable.
`writer.finish()` no longer persists; the tests and main own the final
publication (all reopen sites updated).

Deleted tests were canonical-era only (commit/ConfirmedGate publication, the
old `finish_clean_feed` drain family, disconnect-wrapper, canonical
advancement, and duplicate tests asserting canonical chain-head promotion).
The retained-coverage fixtures (historical parents, epoch isolation, capacity
failures) keep running through `#[cfg(test)]` registry entry points that
production no longer calls; that is fixture-only surface, not a live
canonical path.

## Limits

No host has run this revision yet; local proof is not runtime acceptance.
S6 independent capture/common-window provenance, oracle coverage, the
historical payer/rent attribution, sustained resource acceptance (S8), and
48-hour acceptance remain open. Saturation still terminates typed and
fail-closed rather than guaranteeing recovery. The retained-only execution
path now carries the whole canonical load; its measured wall-share on the
pre-cutover cadence candidate (16-36%) is the throughput risk to watch on
the first canaries.
