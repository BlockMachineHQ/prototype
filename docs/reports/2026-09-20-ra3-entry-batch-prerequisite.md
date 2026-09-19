# RA-3 prerequisite: preserve completed entry batches

## Identity and scope

Operator requested continuation of the RA-3 plan and identified A1 as available.
BM base is `1d2c8297b45f9492d7c8a06bdd142e0cd994a044` on
`bm-replay-root-cost-experiment`, initially clean. This
report describes uncommitted local changes to the shred decoder and replay feed.
Agave remains pinned to `c39d0733c7dcb8bb4802f1dedef515177d6c54d7`; the matching
`agave-storage-independent-replay` checkout was verified clean at that SHA.
No dependency, declared-feature, or Agave source changes were made.

The bounded slice is the recorded RA-2 entry-range prerequisite for RA-3. It
preserves native batch boundaries; it does not implement batch sanitation,
native submission ordering, scheduler sessions, or partial-slot replay.

## Source comparison and implementation

Pinned `ledger/src/blockstore.rs::get_slot_components_with_shred_info` returns
components paired with half-open completed shred ranges. Its production reader
decodes each range independently. `blockstore_processor::confirm_slot` passes
each `EntryBatch` to `confirm_slot_entries`, preserving cumulative progress.
BM previously decoded the corresponding DATA_COMPLETE ranges but discarded
their boundaries while extending a single entry vector.

`ShredWindow::peek_slot_entry_batches` now returns `CompletedSlotEntries`:

- Immutable owned entries and their actual completed shred ranges.
- Half-open raw-entry and cumulative transaction ranges, including tick positions.
- Finality taken from the actual terminal shred of each range.
- Exact completed-slot/parent protocol identity and local window generation.

Identity, generation, and payload are captured from the same locked window
snapshot; decoding then uses owned bytes. Private fields prevent callers from
replacing payloads or range tables independently. A captured generation never
changes when identical bytes are reinserted into a new window generation.
This is owned-snapshot provenance, not cancellation or a partial-input lease:
an already-owned snapshot remains readable after eviction. Future queued partial
input needs explicit generation checks and cancellation.

The existing `peek_slot_version` API delegates to this implementation and moves
out the flat vector for compatibility. Live candidate selection uses the new
API and carries the complete owned input into `replay_slot`. Sanitation traverses
the preserved ranges using original raw entry offsets, but still calls the
one-entry sanitizer and completes preparation before dispatch. The synthetic
replay harness explicitly represents a flat input as one synthetic entry batch,
without fabricating shred ranges or protocol identity.

Resource impact is one metadata vector with one item per completed shred range;
the entry payload is not cloned by this change. The count is bounded by validated
slot shred count. Reservation before raw/prepared expansion, exact retained-byte
charging, and peak-memory/pressure acceptance remain part of owned-batch
preparation; this slice does not claim those gates closed or a measured speedup.

## Validation

Commands completed successfully:

```sh
cargo test -p bm-shred --locked --lib completed_entry_batches_keep_native_offsets_and_owned_generation
cargo test -p bm-shred --locked --lib peek_slot_version
cargo check -p bm-replay --locked --lib
cargo test -p bm-replay --locked --lib native_transaction_dataflow_prioritizes_unblocked_chain_with_real_svm_backlog
git diff --check
make gate
```

The native differential fixture inserts the same shreds into Agave Blockstore,
then uses its production component/range reader as the reference. It compares
shred ranges, decoded contents, cumulative entry/transaction coordinates, and
slot finality. Fixtures cover tick-only and transaction-containing batches,
multi-FEC batches, primary/head-sharing sibling completion differences, and
resident/spilled BM payloads. A replacement-generation fixture proves immutable
snapshot contents and distinct local generation for identical reinserted bytes.
The existing malformed identity/FEC-chain/ambiguity/recovery regressions pass
through the new decoder via the compatibility wrapper.

The real-SVM unblocked-chain/backlog regression compares flat width-one input
with actual three-batch width-two input, including a terminal tick-only batch.
It preserves all 18 transactions, accounts, status sections, capitalization,
bank hash, dependency priority, and canonical restoration. This is a BM
integration regression, not independent full-Bank Agave execution parity.

Full local gate passed formatting, workspace all-target check, warnings-denied
Clippy, release workspace tests, release build, and both profiling selftests.
Replay: **451 passed, 3 existing manual tests ignored**. Shred: **101 passed**.
The initial formatting check reported formatting changes; `cargo fmt --all`
resolved them before the passing gate. No implementation/test failures occurred.
Linux validation, live deployment, performance, and sustained memory/coverage
acceptance for this slice were not run.

## A1 read-only inspection

The host reported **2026-09-19 20:05:09 UTC** during inspection (the local session
date is September 20). Checkout was clean at `155bf788f0810e4d2c503e4e634780c80f55d5d1`
on the same task branch. PID **2468582** was running the default Makefile flags
in tmux pane `0:11.1`. `/proc/2468582/exe` resolved to
`/home/bm/prototype/target/release/bm`; both executable and checkout binary hashes
were `08afcf9e1b5d457497d6f7429385342c272dfc96a177327b3077092a2814fda9`.

This inspection checked identity/process state, not metrics or checkpoint
classification. No stop, pull, build, publication, or runtime-data operation
occurred on A1. The previous RA-2 run remains the last inspected running revision.

## RA-3 integration findings

At the audited pin, BM uses a width-capped coordinator with one work channel,
one completion channel, per-slot coordinator lifetime, and scoped handlers on a
persistent Rayon pool. Native verification has no running-task cap and separate
unblocked/ordinary work and completion priority paths. Native healthy sessions
reuse coordinator/handler threads and token ownership. Changing only BM's cap
would not reproduce native handler priority.

Native `TaskHandler` still receives Bank-bound `SchedulingContext`; importing
the pool and replacing its handler alone is not a storage-independent seam.
Prefer a narrow shared production extraction of delivery/session machinery,
with Agave's production caller using it too. Publication/pin changes need an
explicit paired-change decision.

BM's actual-cost accumulator still runs before commit and records a flag checked
after slot finalization. Native `execute_batch` checks committed costs after
commit and returns errors before replay-vote/status notifications. This remains
a correctness slice at the RA-3 completion boundary. Worker supervision,
cross-bank isolation, scheduler memory, and stop quiescence can be validated
there; broader incident closure is not implied.

Active next action and ordering are owned by [STATUS](../../STATUS.md).
