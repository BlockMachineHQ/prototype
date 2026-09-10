# Vote-admission evidence lifetime audit fixes — 2026-09-10

## Scope and provenance

Operator-approved implementation of the two findings from the branch audit.
Validated local working-tree changes based on bm `5a22784`, in
`lib/replay/src/commitment.rs`, `lib/replay/src/oracle.rs` and
`lib/shred/src/vote_tally.rs`. No host operations were performed.

Cargo's Agave revision remains `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`;
the cached checkout HEAD was verified against it. Pinned
`core/src/cluster_info_vote_listener.rs:98-120` checks a voter's two-hash allowance
before per-hash tallying, and `:162-168` retires slot trackers with the root.
Confirmation notification does not reset that evidence. BM retains its existing
applied-floor boundary, including the root slot until the next advance.

## Reproductions and correction

### Supermajority publication

Two new commitment tests failed against the original implementation:

- `supermajority_preserves_consumed_hash_allowances`: six equal-stake voters vote
  A and a private second hash each. A seventh voter pushes A to 70%. A third common
  hash from the original six was incorrectly admitted after tally deletion;
  the test failed at `outcome.hash_capped`.
- `conflicting_crossing_spans_supermajority_confirmation`: B has 50% before A
  reaches 70%, then another voter brings B to 60%. The original tracker reported
  no new duplicate crossing because it had discarded B's earlier stake.

Publication now retains `SlotConfirm` and `tally_charges`, while removing
`vote_intake` and subtracting its entries exactly once. Late votes continue the
same tally without terminal intake charges. Existing root retirement releases
the tally and reservation. Genuine conflicting confirmation still reaches the
feed's typed fatal.

The charge regression covers budget binding before and after confirmation,
intake release, late observation at the hard byte cap, retention at the exact
root and release after the root passes the slot. Two existing accounting
assertions were updated to include the retained tally charge; the first focused
run exposed one of those obsolete expectations before its correction.

### Checkpoint restore

`serde_preserves_consumed_hash_allowances` failed against the original decoder:
a third distinct hash was accepted after restoring a tally with two consumed
allowances. Custom deserialization now reconstructs counts from each persisted
hash's distinct voter set, including zero-stake voters, while preserving stakes
and both latches.

The wire layout remains `(tallies, confirmed, optimistically_confirmed)` and the
oracle checkpoint version remains 3. An explicit legacy-layout fixture checks
compatibility. Decoding refuses any voter present under more than two hashes:
the unordered persisted image cannot recover original admission order. This is
a rejection policy, not repair of evidence accepted by an earlier faulty run.

Production oracle tests use `checkpoint_blob` and `restore_with_catalog`, compare
normalized evidence and statistics after each vote and repeated restore, and
cover computed-before-votes and computed-after-votes. Exhausted allowances cannot
manufacture a 60% confirmation after restart. An injected over-cap wire image
propagates a decode error through the production restore API.

## Validation

Commands and results, in order:

1. `cargo test -p bm-replay --release --locked supermajority_` — expected pre-fix
   failure: both new reproductions failed; two existing tests passed.
2. `cargo test -p bm-replay --release --locked commitment` — after correcting
   obsolete charge expectations, all 36 tests passed.
3. `cargo test -p bm-shred --release --locked serde_preserves_consumed_hash_allowances`
   — expected pre-fix failure, third hash admitted after restore.
4. `cargo fmt --all`.
5. `cargo test -p bm-shred --release --locked vote_tally` — 9 passed.
6. `cargo test -p bm-replay --release --locked oracle` — 25 passed, including
   matching feed/driver/observer-root tests selected by the filter.
7. `make gate` — all stages passed: formatting, workspace all-target check,
   Clippy with `-D warnings`, release tests, workspace release build.
   **822 top-level tests passed, including 439 replay tests.** The two nested
   cooperative-loading subprocess runs are excluded from the top-level count.
   Existing panic-injection tests emitted expected panic diagnostics and passed.
8. `git diff --check` — passed before documentation updates.

Cargo continued to emit the existing `proc-macro-error2` future-incompatibility
notice; it did not fail any gate stage.

## Limits

These tests establish the named evidence-lifetime and restart behaviors locally.
Retaining confirmed tallies longer keeps their existing byte reservations live
until root retirement; live memory/throughput effects were not measured. Global
caps and dependency pins were not changed. The work does not establish live
bootstrap/replay acceptance or historical incident resolution.
