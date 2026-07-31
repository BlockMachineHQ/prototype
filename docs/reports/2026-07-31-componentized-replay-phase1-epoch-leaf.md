# Componentized replay Phase 1: immutable epoch leaf

Date: 2026-07-31

## Scope

This change creates the first target component from
[`componentized-replay.md`](../design/componentized-replay.md): `bm-epoch` now
owns the validated immutable epoch stake record/context/catalog and the single
pinned duplicate-threshold cutoff calculation.

The operator explicitly authorized continuing after the Phase 0 deterministic
soak while Backlog #36 remains open. This is an ordering override for local
componentization work on `wip-mod`, not a promotion, memory-envelope result, or
authorization to run or restart the remote dirty store.

## Deterministic soak

Before structural edits, the Phase 0 test binary ran:

- 100 complete selected-block golden captures, each comparing execution-width
  configurations one and two; and
- 100 mixed real-SVM batches covering normalized success, executed rollback,
  and fees-only rollback effects.

All 200 executions passed with the fixed replay capture digest unchanged. This
was a local deterministic test soak, not a live network or memory soak.

## Ownership change

Moved verbatim from `bm-shred` into dependency-leaf `bm-epoch`:

- `EpochStakeRecord`;
- `EpochStakeContext` and its deterministic fingerprint;
- `EpochStakeError`;
- the copy-on-write `EpochStakeCatalog` publication/snapshot/pruning behavior;
- `DUPLICATE_THRESHOLD`; and
- `threshold_stake`.

All workspace consumers now import those types from `bm_epoch`. `SlotConfirm`,
`VoteOutcome`, fork choice, and vote-tally semantics remain in `bm-shred`.
There is no compatibility re-export from `bm-shred`: no in-tree or shipped
external consumer requires the retired ownership path.

The moved behavior preserves the existing fingerprint golden bytes, sorted
records, zero/duplicate/overflow/empty rejection, nonzero total stake, poisoned
lock recovery, immutable old snapshots, idempotent identical publication,
conflicting-publication refusal, and retention pruning. The cutoff remains the
same Agave expression and consumers still cross it strictly greater-than.

This phase deliberately does not move the live stake cache, leader derivation,
reward calculation, artifact repository, oracle, channels, pools, or services.

## Dependency proof

`bm-epoch` directly depends only on protocol/value crates and serialization/error
support. Its focused normal dependency tree contains:

- no other `bm-*` package;
- no `solana-ledger`; and
- no `solana-svm`.

`cargo tree -p bm-epoch -d` reports no duplicate package in the focused tree.
The workspace's pre-existing global duplicate set remains unchanged in scope.

## Validation

- Phase 0 deterministic soak: 200/200 executions passed.
- `cargo test -p bm-epoch --locked`: 11 passed.
- `cargo check --workspace --all-targets --locked`: passed.
- `cargo clippy --workspace --all-targets --locked -- -D warnings`: passed.
- `cargo test --workspace --locked`: 266 passed.
- focused dependency prohibition check: passed.
- `git diff --check`: passed.

Cargo continued to emit the existing future-incompatibility warning for
`proc-macro-error2 2.0.1`; it did not fail a gate.

## Next

Phase 1 still needs the replay-owned ports/kernel feature split and lightweight
contract surface. Leader map ownership remains a later focused epoch slice; the
new leaf must not acquire `solana-ledger` through the current shred
`SlotPubkeys` alias.
