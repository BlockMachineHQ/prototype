# RA-4A: shared native verification primitives

## Identity and outcome

BM base: `42fa800c7cd82bbc59573f1df2aedb78d112c2be`, branch
`bm-replay-root-cost-experiment`, initially clean. BM changes described here are
local and uncommitted. Native base:
`c39d0733c7dcb8bb4802f1dedef515177d6c54d7`, verified in the initially clean
`../agave-storage-independent-replay` checkout.

The operator selected RA-4A, then explicitly approved publication of the bounded
Agave change and BM pin/lock integration. Agave
`de2305da6e56195a65a9c2491d07552c413088a2` was committed and pushed to
`BlockMachineHQ/agave:bm-storage-independent-replay`. BM selects that exact SHA.
Cargo.lock changes only the 75 Agave source identities; package versions and
dependency lists are unchanged. `solana-ledger` moves from a bm-replay dev
dependency to a normal dependency, using the existing workspace declaration.
No declared feature changes or production dev-context workaround.

This completes the bounded native-interface/tick-sharing prerequisite, not RA-4
or asynchronous BM orchestration. No remote inspection, deployment, live replay,
performance trial, or store operation was performed.

## Source comparison and implementation

At the native base, `ledger/src/blockstore_processor.rs::confirm_slot_entries`
checks ticks synchronously, submits owned PoH data, sanitizes on a separate pool,
submits independent signature work, processes entries, collects available
results, then updates cumulative progress. Its async result collection returns
the first error observed in result-channel order, not a fixed PoH-first policy.

The live `core/src/replay_stage.rs` completion path waits for scheduler results
and all verification results before testing `replay_res.and(verify_res)` and
freezing. `clear_banks` also waits for verification and execution before removal.
These callers, rather than BM's existing scoped-thread policy, define the next
orchestration integration.

### Native change

- Extracted `TickVerificationContext` and `verify_ticks_with_context` in the
  existing ledger module. The native Bank wrapper supplies actual slot, tick
  height, maximum height, hashes-per-tick and migration decision and delegates to
  it. Checks, error order, cumulative hash-count mutation and Alpenglow branch
  remain in the shared production body.
- Exposed existing `AsyncVerificationResult` and
  `AsyncVerificationProgress::{spawn, collect_available_results, wait_for_all_results}`.
  Native production continues using those same methods. This is a visibility
  change, not a second queue implementation or a changed scheduling policy.
- Public owned PoH helpers already existed and need no extraction.

### BM integration

`lib/replay/src/feed.rs::verify_ticks` now delegates to the shared native helper;
the duplicated tick-check body is removed. The adapter retains the complete-slot
Tower context, parent/slot-derived heights and existing evidence labels. It does
not establish incremental bank-height or migration support. Native helper
arithmetic now owns the next-height addition; the surrounding legacy saturating
slot-to-height calculation remains to be reviewed with cumulative integration.

The source manifest tracks the new native blobs and pin. A new provenance test
requires the native Bank wrapper and BM adapter to call the same tick body and
checks the production async interface. Provenance checks are structural evidence,
not independent full replay parity.

BM still starts `verify_block` after front-loaded preparation/admission and runs
PoH before signatures. The existing scoped join/freeze behavior is retained for
this prerequisite. Native async progress is available at the pin but is not yet
used in BM production.

## Validation

Native commands ran from the matching Agave checkout with this invocation-only
macOS build environment:

```sh
export CFLAGS=-fno-lto
export CXXFLAGS='-fno-lto -include sys/types.h -include cstdlib -include iterator'
export AR=/opt/homebrew/opt/llvm/bin/llvm-ar
export RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib
cargo test -p solana-ledger --locked --lib --features agave-unstable-api test_shared_
cargo test -p solana-ledger --locked --features agave-unstable-api --test replay_verification_exports
cargo test -p solana-ledger --locked --lib --features agave-unstable-api blockstore_processor::tests:: -- --test-threads=2
cargo check -p solana-ledger --locked --lib --no-default-features --features agave-unstable-api
```

Results: three focused tests passed; external public-interface test passed;
production processor suite **61 passed, one existing stress test ignored**;
production-library check passed. Coverage includes cumulative hash counts split
across batches, finality/height errors, hash-count disabled mode, preservation of
the native Alpenglow branch, real-Bank context wiring, independent job completion,
first-observed-error selection, drain/reuse, and the existing receiver-drop test.
The external test consumes entries during owned PoH work and verifies real valid,
bad-PoH and bad-signature inputs on a width-one verification pool.

The Bank-wrapper comparison validates context wiring into the shared body; it is
not an independent implementation differential. Existing production Blockstore
tests exercise incomplete, trailing-entry, missing-hash and signature failures.

BM commands:

```sh
cargo check -p bm-replay --lib
cargo fmt --all
cargo test -p bm-replay --locked --lib verify_ticks
cargo test -p bm-replay --locked --lib shared_native_tick_segments
cargo test -p bm-replay --locked --lib verification_wall_metrics
cargo test -p bm-parity --locked --test source_provenance
make gate
make test build profile-selftest
git diff --check
```

Initial check intentionally updated the lock for the approved published pin.
Focused BM checks passed: six tick tests, one cumulative-segment fixture, one
verification-wall regression, and seven provenance tests. The segment fixture
crosses two boundaries inside tick hash accumulation and compares successful
segmented native validation with BM's full-slot adapter.

All local gate targets passed across the gate invocation and its continuation:
formatting, all-target workspace check, warnings-denied Clippy, release workspace
tests (**452 replay tests passed, three existing manual ignores; 101 shred tests
passed**), release build, and both profiling selftests.

### Failures encountered

- Initial rustfmt invocation used edition 2021; corrected to the repository's
  edition 2024 before compiling.
- Native protobuf build failed with LTO archive/link errors. The first flag
  retry reused stale objects; `cargo clean -p protobuf-src` cleared only that
  package's generated artifacts. Subsequent native RocksDB builds exposed missing
  system/C++ headers; the command-local flags above resolved them. Native source,
  pins and package versions were not changed for these build issues.
- First BM gate failed because the provenance manifest still named the previous
  pin. Updated the resolved revision and changed blob, added the new contract-test
  blob and delegation check, then all seven provenance tests passed.
- The second gate reached snapshot tests after replay/shred success but exceeded
  the tool's 120-second timeout. `make test build profile-selftest` with a larger
  timeout completed the remaining targets successfully.

## Remaining integration contracts

RA-2 owned batch preparation/reservations and RA-3 submission, cost-error timing,
sessions and quiescence remain prerequisites to RA-4B. Next verification work must
move synchronous ticks and early PoH to each batch boundary, submit signatures
independently, carry exact cumulative progress, and reproduce native result/error
collection before freeze and restoration.

Exposing the native queue does not establish bounded BM memory or supervision.
Its 100,000-result channel is not a bound on queued job payload bytes. A Rayon job
that unwinds before returning its result does not decrement native pending-job
accounting; production integration must preserve native fatal behavior and never
swallow panic into a normal reusable session or an infinite drain. Pressure,
worker-failure, stop/checkpoint and cross-bank late-result tests remain open.

Tick sharing adds no per-segment heap allocation or worker. No speedup, pressure
acceptance, Linux gate or live correctness result is claimed. Historical recovery,
STRAND, oracle starvation, program incidents and RA-1/RA-G/RA-5 gates remain open.
Active ordering and next action are owned by [STATUS](../../STATUS.md).
