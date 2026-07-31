# Componentized replay Phase 0 characterization

Date: 2026-07-31

## Scope

This change establishes the first golden comparison seam required by
[`componentized-replay.md`](../design/componentized-replay.md) Phase 0. It does
not move code between crates, change the production replay path, or advance any
runtime capability or promotion gate.

The source baseline was `wip-mod @ 956ad43`. The characterization calls the
existing `feed.rs::replay_slot` operation directly through `ReplayHarness` and
drives the existing `ReplayDriver::execute_entry` implementation. Oracle
observation, checkpoint-section append, sealing, and frontier advancement occur
after this operation in the production feed and are not covered by this first
seam. The pinned Agave reference remained `31086c97`.

## Golden replay seam

The selected-block fixture records:

- slot, parent slot, and final entry hash;
- computed bank hash;
- the decoded lattice accumulator, slot-sorted bank-hash chain, ordered recent
  blockhashes, running capitalization/block height, and decoded inflation state;
- successful executed votes;
- exact account bytes, owner, lamports, executable flag, rent epoch, and the
  modification slot currently reported by the overlay;
- account absence; and
- the exact terminal error text for an empty block.

The fixture sorts and deduplicates requested account keys before capture. It
compares execution-width configurations one and two, then pins the complete
canonical semantic capture with BLAKE3 digest
`f10ac3ed457f2ea3d8e7c78c2d01a6b676de19436f71f844c84aad07b3d4650b`.
This is deliberately a decoded-semantic golden rather than a checkpoint-byte
golden: current checkpoint maps still use randomized `HashMap` serialization.
The fixture contains only the decoded inflation extension section; adding any
other section fails the fixed digest and the explicit unknown-section assertion
until that section receives a semantic decoder.

The block fixture contains no vote transaction, so its exact successful-vote
result is the empty vector. Existing oracle tests continue to own nonempty vote
tally and checkpoint behavior.

## SVM outcome seam

One real three-transaction entry freezes the normalized effects produced by
three current execution outcomes in original transaction order:

1. a missing-program fees-only result;
2. a successful two-signature system create-account transaction; and
3. an executed malformed-system-instruction failure.

The test asserts the exact rollback/success writes, writable prestates,
successful transaction index `[1]`, successful loaded-account/stake-cache
inputs, four processed signatures, 20,000 lamports of transaction fees, and zero
prioritization fees. It calls the real SVM path; it does not construct synthetic
`ProcessedTransaction` values.

## Build baseline

Host/toolchain: macOS arm64, `rustc 1.97.1 (8bab26f4f 2026-07-14)`, Cargo
`1.97.1`.

| Measurement | Result |
|---|---:|
| Workspace packages / members | 7 / 7 |
| Resolved packages / nodes | 831 / 831 |
| Resolved dependency edges | 3,650 |
| `bm-replay` normal tree rendered / distinct lines | 3,120 / 1,001 |
| Duplicate package names / name-version pairs | 55 / 126 |
| Isolated clean `cargo check -p bm-replay --locked` | 141.80 s wall |
| Warm incremental replay check before test changes | 5.00 s wall |
| Warm baseline replay test command | 46.64 s wall, 115 tests |
| Baseline replay test binary | 56,546,552 bytes |

The clean check used a separate empty `CARGO_TARGET_DIR` under the approved
temporary workspace, so it did not destroy or benefit from the repository's
normal target cache. The warm baseline test ran after the warm check and
therefore benefited from that compilation.

## Validation

- `cargo test -p bm-replay --locked`: 118 passed.
- `cargo check --workspace --all-targets --locked`: passed.
- `cargo clippy --workspace --all-targets --locked -- -D warnings`: passed.
- `cargo test --workspace --locked`: 265 passed.
- `git diff --check`: passed before documentation was added and is repeated by
  the final change-set gate.

Cargo emitted the existing future-incompatibility warning for
`proc-macro-error2 2.0.1`; it did not fail a gate.

## Remaining Phase 0 work

The seam is sufficient to detect common structural replay-operation drift before
crate movement, but it does not close all characterization work. Later slices
still need a nonempty successful-vote block fixture; oracle/seal/frontier
coverage; adverse independent-entry completion orders; and broader exact
terminal-state coverage for verification failure after execution starts, handler
panic, finalization failure, and logical-state apply failure. P0-3 status-cache
behavior cannot be frozen as implemented behavior because the status cache is
currently absent; it remains an explicit kernel acceptance gate rather than a
hidden refactor assumption.

Backlog #36 remains the ordered predecessor to structural implementation of
Backlog #37. This characterization-only change does not supersede the
`wip-oom` memory-envelope work.
