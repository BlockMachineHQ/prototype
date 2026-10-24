# Solana shred, Turbine, and repair concepts

**Status:** external conceptual reference. This file is not BlockMachine
implementation truth, a design plan, or authorization. Read current bm behavior
from `lib/shred/`, `lib/replay/src/feed.rs`, and `bin/bm/src/main.rs`; read exact
protocol behavior from the pinned Agave source identified by `Cargo.toml` and
`Cargo.lock`.

## Data path

At a high level, a Solana leader turns entries into signed data and coding
shreds. Turbine pushes shreds through the validator tree; repair pulls specific
missing shreds from peers. A receiver validates identity and structure, performs
FEC recovery where possible, reconstructs complete entry batches, and makes
them available to replay.

```text
leader entries
  -> data + coding shreds
  -> Turbine push / repair pull
  -> version and window filtering
  -> leader signature verification
  -> FEC recovery
  -> complete slot entries
  -> replay selection and execution
```

Turbine delivery, repair availability, FEC completion, fork selection, and SVM
execution are different correctness boundaries. Receiving enough bytes for a
slot does not establish canonical block identity or successful replay.

## Leader schedule

Shred signature verification requires the expected leader identity for each
slot. How bm constructs, persists, extends, and publishes that schedule is a
current implementation question. Inspect `bin/bm/src/leaders.rs`,
`bin/bm/src/epoch_source.rs`, `lib/shred/src/sigverify.rs`, and their callers.
Do not reuse historical RPC-bootstrap descriptions; the current source decides
whether any RPC path exists.

## FEC

An erasure batch contains data and coding shreds. Once enough consistent members
are present, missing data members may be reconstructed. FEC recovery does not by
itself choose between conflicting block or FEC identities. Current buffering,
recovery, insertion, and completion behavior belongs to
`lib/shred/src/window.rs` and `decode.rs`.

Supporting more than one conflicting FEC/block version is a product and
architecture decision. An observed conflict may instead be diagnosed and
rejected deterministically. P0-10 and its current state live in `STATUS.md`.

## Repair

Repair requests missing shred indexes from eligible peers and must verify that a
response corresponds to an outstanding request and expected leader. Peer
selection, budgets, redundancy, cooldowns, response verification, and target
ordering are mutable implementation details in `lib/shred/src/repair.rs` and
`window.rs`.

Repair can fill availability gaps; it does not prove that a slot-only identity
represents the canonical duplicate version. It also does not authorize a host
test, traffic change, or new recovery strategy.

## Replay boundary

A complete slot is an input to bm's fork-choice and replay pipeline, not proof of
Solana commitment. Current selection is defined by `lib/replay/src/shadow.rs`
and `lib/replay/src/feed.rs`; see [architecture](../architecture.md).
Vote-source qualifications and known gaps must be
read from code and `STATUS.md`.

## Research workflow

Before changing protocol-touching code:

1. Identify the pinned Agave revision from dependency configuration.
2. Locate the corresponding Agave receive, sigverify, recovery, blockstore, and
   replay behavior.
3. Compare constants, ordering, layouts, and failure semantics to current bm code.
4. Keep rationale in design prose, but put executable behavior and regression
   coverage in code and tests.
5. Ask before expanding a bug into multi-version/FEC support, a dependency or
   fork change, or a host experiment.

The full earlier pipeline note, including retired durable-store and RPC bootstrap
descriptions, remains available in Git history.
