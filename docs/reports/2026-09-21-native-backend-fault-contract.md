# Typed native execution-service faults — 2026-09-21

## Finding and correction

Binary-level review after integration `7d8bd79` found that the temporary
infrastructure-panic bridge was incompatible with `bin/bm/src/main.rs`: its global
panic hook immediately sets the fatal and exit flags, including for subsequently
caught panics. Returning a typed pressure refusal afterward could not undo that
process fence. The ordinary library test harness did not install main's hook.

Published Agave `81df517003e157faf79b712424ba2c58550f4fd6` adds a distinct
`ExecutionFault` result to the shared execution interface. The production native
Bank adapter returns its existing protocol result through the existing result
parameter and no backend fault. BM supplies a backend fault while retaining its
concrete store/pressure error in the session context.

The shared engine selects the fault at the same completion arbitration point,
aborts submission, joins workers and retires queues. `finish_outcome` and typed
abort recovery return this failure without invoking a panic hook. Genuine
handler/scheduler panics retain their fatal propagation and quiescence behavior.
No synthetic transaction error substitutes for an infrastructure failure.

BM now uses the typed API. Its existing pressure/invalidity classification runs
after quiescence; terminal infrastructure errors are not lost behind an earlier
capacity refusal. A bounded child fixture installs an observing panic hook and
verifies a real SVM/commit capacity refusal leaves its invocation count at zero.

This supersedes the infrastructure-panic bridge described in the earlier
[integration report](2026-09-21-native-session-integration.md). The original
extraction, error-retirement leak and their fixes remain documented there.

## Identity and validation

BM changes accompany this report, based on `7d8bd79`, on the paired
`experiment/replay-session-extraction` branches. Cargo patches, lock and source
provenance select `81df517003e157faf79b712424ba2c58550f4fd6` coherently. No package
versions or feature declarations changed in this follow-up.

- Native: 29 pool unit tests, eight external session tests, the heap test, and six
  runtime attachment tests passed. All-target pool Clippy passed.
- The heap test now covers transaction errors, genuine panics and explicit backend
  faults. After 16 attempts each, measured retained Rust-heap deltas were **0 B**,
  **64 B**, and **0 B**, respectively. These are bounded process-local allocations,
  not RSS/stack or sustained-memory acceptance.
- The focused BM panic-hook regression passed in its bounded child.
- Full final local `make gate` passed: **462 replay tests**, four manual ignores,
  **101 shred tests**, **nine provenance tests**, workspace checks/Clippy/tests,
  release build and profiling selftests.

An online pin-resolution attempt hit registry HTTP 503/timeouts. The published
git source had arrived; resolution and final validation then used the already
cached registry dependencies with offline mode. An intermediate Clippy finding
on a nested condition was corrected before the final gate.

Final local commands, without path overrides:

```sh
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay/target
cargo check --offline -p bm-replay --lib
CARGO_NET_OFFLINE=true make gate
```

## D1 boundary

D1's selected original run stopped cleanly at 12:33:17Z, checkpoint 449056274.
Its checkout/binary were preserved, and no store was reopened. Isolated BM
validation at `7d8bd79` passed, but that is intermediate evidence: final D1 gates
and benchmarks must use this corrected integration and the matching native pin.
The final host report owns those outcomes. No live replay or restart is implied.
