# Replay-seal core-rebase structural audit

- **Date:** 2026-07-14
- **Branch:** `wip-replay-seal-core-rebase`
- **Base:** `wip@6d92601` (also `wip-core@6d92601`)
- **Untouched source:** `wip-replay-seal@6e8a23c`
- **Tested code:** `57a62d0`

## Scope

The T0/T1/T3/T4 replay-seal line was rebased onto the documentation-truth and
early-integration head shared by `wip` and `wip-core`. The audit checked that the
verified gossip-vote lifecycle and 100 ms gate wake survived T3's event-loop
refactor; that prep, harvest, and DAG workers remained bounded with inline
fallbacks; that exact ALT loading and locks stayed after the real child
`prepare_slot`; that T1 mixed the parallel lattice fold exactly once; and that T4
kept `limit_to_load_programs=false`.

## Blocking finding and correction

The original harvest dedup set survived root advance by slot number alone.
`ForkChoice::set_root` removes disconnected slots together with their subtree
weights and latest-vote entries. If repair later filled the missing parent edge,
the feed reinserted the slot but skipped its already-marked vote block, allowing a
permanent zero-subtree confirmation stall.

`57a62d0` adds rooted-tree membership to `ForkChoice` and retains harvest dedup
only for slots that survive below the new root. A pruned disconnected slot becomes
eligible for re-harvest after repair relinks it; a connected descendant remains
deduplicated. The regression exercises initial vote application, root pruning,
repair relink, vote re-application, and connected-descendant retention.

This correction is present only on the review candidate. The untouched source
branch and current `wip` do not contain it.

## Verification

| Gate | Result |
|---|---|
| `rustfmt --check --edition 2024 lib/replay/src/feed.rs lib/shred/src/fork_choice.rs` | PASS |
| focused prune/relink regression | PASS (1/1) |
| `cargo check --workspace --all-targets --locked` | PASS |
| `cargo test -p bm -p bm-replay -p bm-shred --locked` | PASS (`14 + 82 + 35`) |
| `cargo fmt --all -- --check` | BASELINE-RED: pre-existing drift outside the corrected files across core/source files |

No host run is claimed. T3/T4 still require the Nuremberg Jito A/B, bank-hash
evidence qualified to oracle-reconciled slots, gap/relink liveness, clean
shutdown, and the T-line throughput exit gate.

## Residual structural risks

- The outer exit flag is not checked inside a deep `replay_ready_slots` burst, so
  shutdown latency is not bounded to one slot.
- The verified vote listener remains subject to the registered P0-9 stage-
  supervision gap: a panic is observed only during final join.
- A DAG-worker panic can lose the profile already dequeued by that worker. Replay
  state is unaffected; this is an observability gap.
- P0-2 remains open because raw, execution-unverified descendant-block votes are
  still a catch-up input.
