# Epoch-boundary replay rationale

**Status:** current rationale with historical detail removed from active context.
Native Agave Bank owns epoch transitions. BM integration is defined by
`lib/replay/src/execution.rs`, `lib/replay/src/policy.rs`,
`lib/replay/src/live.rs`, `lib/replay/src/ingress.rs`, and their tests. Current
acceptance and P0-6 state live only in `STATUS.md`.

## Goal

Crossing an epoch must preserve the same protocol inputs and ordering as the
pinned Agave implementation. A boundary is not just a slot-number change: it can
rotate stakes and leader schedules, update sysvars, apply feature transitions,
construct rewards, and change consumers of epoch-weighted state.

The MVP rule is fail closed. A selected boundary child is taken only after its
required state is available and validated. Missing structural state, unsupported
consensus transitions, publication failures, and reconstruction failures must
follow the failure semantics implemented in code rather than guessed defaults.

## State ownership

Current code decides:

- boundary detection and preflight ordering;
- stake-cache rotation and every stake-weighted consumer;
- leader schedule generation and publication;
- feature activation, builtin migration, fee, reward, and sysvar effects;
- hard-fork/LastRestartSlot handling and bank-hash mixing;
- native epoch-state serialization and restore;
- the explicit transition classes that halt or fail.

Do not copy those lists, constants, field names, or supported-feature inventories
into this document. Read the Cargo-pinned Agave Bank implementation and BM's
integration, `lib/acc-seam/src/checkpoint.rs`, and boundary tests for the exact
revision under review. The former BM epoch-source/reconstruction path is removed.

## Persistence boundary

Epoch state follows the same clean-shutdown-only persistence contract as replay
state. The authoritative write/refusal order is in `lib/acc-seam/src/checkpoint.rs`,
`lib/store/src/store.rs`, `lib/replay/src/live.rs`, and `bin/bm/src/main.rs`.
Historical periodic COW, poison-generation, crash rollback, and schema-v8/v9
instructions are not current operations.

## Validation

Deterministic tests establish controlled straight-through/restart equality for
the cases they construct. They are not a substitute for the live acceptance
named in `STATUS.md`, and an unchecked acceptance gate is not authorization to
access a host, deploy, restart, or wait for a boundary.

Every fidelity claim must identify revision, input state, boundary, restart path,
verification coverage, and known exclusions. The former BM executed-vote oracle
is retired; its coverage is meaningful only for the revisions that emitted it.
Dated reports preserve historical boundary evidence and the OOM/failure
conditions under which it was collected.

## Historical record

The previous document accumulated successive branch plans, conflicting status
banners, obsolete backlog numbers, host instructions, and line-number inventories.
That full body remains in Git history. It is evidence of how the implementation
evolved, not an executable plan for current work.
