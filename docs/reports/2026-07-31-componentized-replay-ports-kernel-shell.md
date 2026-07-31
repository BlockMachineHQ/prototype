# Componentized replay ports and compatibility kernel shell

Date: 2026-07-31

## Scope

This change completes the usable Phase 1 ports foundation and establishes the
Phase 2 compatibility `ReplayKernel` call seam from
[`componentized-replay.md`](../design/componentized-replay.md). It preserves the
current concrete store, SVM, shred, mutation, oracle, and persistence behavior.

It does not claim the Phase 4 transactional child-state contract. The current
kernel operation still mutates `ReplayDriver` and `OverlayStore` incrementally;
any execution/finalization failure remains fatal to that process lineage.

## Ports-only surface

`bm-replay` now has two Cargo surfaces:

- default `kernel`, which enables the existing implementation; and
- `ports`, which compiles only replay-owned synchronous contracts and their
  lightweight epoch/account value dependencies.

The ports define:

- exact-slot `VersionedAccount` values;
- validated, unique-key, parent-aware `ReplayStateUpdate` values;
- `ReplayState` and the narrower `AccountReader` capability;
- canonical entry lock footprints and opaque `PreparedEntry` values;
- executor-owned deferred signature verification;
- complete zero-lamport poststates, entry-local writable prestates, normalized
  successful votes with transaction-order keys, loaded successful accounts,
  fees, timings, and entry effects;
- validated epoch/slot execution configuration, including exact rent, E+1 SVM
  stakes, unique sorted feature activations, parent lineage, the pinned maximum
  151-entry blockhash-validity window, and newest-blockhash agreement;
- direct generic transaction execution and program-deployment account reads;
  and
- the unsealed replay checkpoint shape, without claiming canonical encoding or
  durability.

Block transfer and acknowledgement DTOs remain intentionally absent. P0-10 must
first define block-version identity through shred reconstruction, selection,
repair, replay, acknowledgement, and pruning; a slot-only public DTO would make
the wrong version acknowledgeable.

The pre-existing public `ReplayHarness` remains only because the binary's
cross-package deterministic epoch-boundary fixture uses it. It is transitional
and remains scheduled for deletion in Phase 10; it is not the future block
transfer contract.

## Dependency result

The Phase 0 `bm-replay` normal kernel tree rendered 3,120 lines (1,001 distinct).
The ports-only normal tree now renders 69 lines (67 distinct) and contains no:

- concrete bm implementation other than dependency-leaf `bm-epoch`;
- `solana-ledger`, `solana-svm`, or `solana-program-runtime`;
- metrics facade/backend;
- crossbeam channel; or
- Rayon pool.

Cargo feature unification still enables the default kernel in the complete
binary, as intended. Future implementation crates must request
`default-features = false, features = ["ports"]` when their dependency edge is
reversed.

## Compatibility kernel

The selected-block execution body now has one call owner:
crate-private `ReplayKernel::execute_block`. Both the live feed and
`ReplayHarness` call that operation with borrowed verification/execution pools
and execution width. The operation retains the temporary `(slot, parent_slot,
entries)` input until P0-10 supplies a real block identity.

The kernel returns a crate-private transitional result containing the computed
hash, unsealed current store checkpoint, successful votes, and existing
statistics. Oracle observation, oracle checkpoint append, seal, executed
frontier update, flush checks, shred root/prune, and fork-choice root advance
remain in the feed in their prior order.

Production keeps its outer panic boundary and fatal mapping. The harness keeps
its prior direct error behavior. The kernel owns no pool, thread, channel,
service, store, or durable publication policy.

## Deterministic validation

The fixed semantic replay digest remains
`f10ac3ed457f2ea3d8e7c78c2d01a6b676de19436f71f844c84aad07b3d4650b`.
The golden fixture now compares execution-width configurations 1, 2, and the
same auto-sized production-width formula. After the feature split, 50 golden
test cycles plus 50 mixed-SVM cycles passed. After the compatibility shell, a
second 50 + 50 cycles passed.

Final gates:

- ports-only tests: 5 passed;
- default `bm-replay` tests: 123 passed;
- workspace tests: 271 passed;
- workspace all-target check: passed;
- workspace clippy `-D warnings`: passed;
- ports dependency prohibition check: passed;
- `git diff --check`: passed.

The existing `proc-macro-error2 2.0.1` future-incompatibility warning remains.

## Remaining gates

Phase 1 is not declared fully complete because the plan lists block/output DTOs
that are correctly blocked on P0-10. Phase 2 has its one production call seam,
but broader characterization remains open for nonempty successful votes,
adverse independent-entry completion orders, verification failure after
execution starts, handler panic, and finalization failure.

The next structural step is Phase 3 extraction of `bm-svm`; it must implement
the ports through the same characterized SVM path without moving scheduling,
effect commitment, status-cache lineage, sysvars, fees, rewards, lattice, or
bank hashing out of replay.
