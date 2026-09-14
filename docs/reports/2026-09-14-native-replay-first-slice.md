# lib/replay native Bank first slice — 2026-09-14

## Outcome and identity

The operator prioritized replacing protocol ownership inside `lib/replay` over
doing archive acquisition first. This slice adds a compiled native replay API in
`lib/replay/src/native.rs`, exported by `bm_replay::native`, and proves the first
milestone: real entries execute into a bm-store-backed native child Bank, freeze,
root through native BankForks, preserve old readers and continue into another
native child with matching AccountsDb-control results.

BM base is `959623a` on `bm-agave-boundary`, plus the working changes below.
Agave remains clean at `d87c81640020fe23dd77db3d1848a20f39621fb9` in the paired
checkout. Production BM `Cargo.toml` and `Cargo.lock` remain unchanged at the
63bca54 pins. No commit, publication or host operation was performed here.
Pre-existing D1 report/tracker/changelog work was preserved.

| Working file | SHA-256 |
|---|---|
| `lib/replay/src/native.rs` | `3de3519df720e8d7a07b56daa47b084771130abc7674ce09f23af5fa691dbb09` |
| `experiments/native-bank-store/tests/replay.rs` | `9857ae037ca057619e7666d43d844c9d1495f9f276ac2ba596814d52bf906e60` |
| `experiments/native-bank-store/Cargo.toml` | `f5c0761f60f5ada78d73cca2544fc7fd56f798a3435d44adeabdb61a13b2bac3` |
| `experiments/native-bank-store/Cargo.lock` | `7d0020776b6fd28f28d6f92a9512888fdbdc19b73098b4d03ebae01da9273c03` |
| production `Cargo.toml` | `6f7787480d6c8a60854e14cb2f7d07596589bc865e7e4fc07d6ae1329585a0fc` |
| production `Cargo.lock` | `900dba91f7da0a5b3b7c51501c0ca77944c4fc4bf09097859cb16c5997780556` |

`lib/replay/Cargo.toml` moves the already-resolved solana-ledger dependency from
dev-only to regular dependencies. The isolated experiment adds ledger and test
dependencies; its lock grows to include the ledger/RocksDB graph. Its original
registry hash4.5.0/transaction4.1.6 resolution is preserved, independently of the
production workspace's older exact registry pins. Path inclusion in the paired
test builds the same replay module, not a copied implementation or a mixed
native-runtime dependency graph.

## Native source decision

Inspected `ledger/src/blockstore_processor.rs`, including `process_single_slot`,
`confirm_full_slot`, `confirm_slot`, entry verification, batch execution and
chained-block checks; also native Bank construction, BankForks insertion/rooting
and scheduler ownership. The ledger processor is identical between63bca54 and
d87c816 (`git diff` empty for the file).

The existing public production `process_single_slot` is sufficient for this
vertical slice. It retains full native tick/PoH/signature and transaction checks,
locks, execute/commit side effects, block-component processing, block identity,
freeze/hash verification and native dead-slot handling. No native helper
extraction or paired Agave source change was needed. The test-only transaction
processing convenience API is not used for replay.

This chooses native Blockstore as an admitted-ledger input for the finite slice.
It does not decide whether the production spool should feed Blockstore permanently.
Avoiding Blockstore would require a production-shared component/entry ingestion
seam, with actual completion, parent/block identity and repair context. That
decision belongs to the next feed/ingress integration, with resource measurements.

## Implemented contract

- Start from a frozen parentless genesis or snapshot Bank. Native BankForks
  initialization owns its external-root barrier and program-cache fork graph.
- Require native ledger metadata to describe a complete, non-dead slot and a
  retained frozen parent at or above the applied root. Refuse already-retained
  slots; this is not a same-slot replacement implementation.
- Admit a caller-supplied maximum number of retained Banks before constructing a
  child. Backend account bytes remain separately budgeted. This count does not
  include caller-pinned pruned Banks or bound native/runtime/ledger RSS.
- Construct the native child from the actual parent; accept the real leader,
  shred version and replay pool from the caller. Migration status comes from
  native BankForks initialization rather than a fabricated default.
- Enable native verification explicitly: `ProcessOptions::default()` alone
  disables it. Chained-block checks remain enabled and dead slots are not allowed.
- Return a Bank only after native execution and all asynchronous verification
  succeed and the Bank is complete/frozen. On early failure, drain outstanding
  verification before removing the failed candidate, preserving the primary error.
- Expose native progress and execution timings, not BM write batches or a second
  hash/freeze implementation. Native account mutation APIs remain a trusted
  framework surface; returned `Arc<Bank>` handles are not a client sandbox.
- Accept a caller-selected retained descendant root. Native BankForks owns the
  path, external storage barrier, logical rooting and pruning. The supplied
  highest-supermajority-root is native pruning input, not another rooting trigger.

The coordinator currently uses native Rayon replay without an installed unified
scheduler. Native notification channels are not connected; replay votes, oracle
coverage and bridge publication must be integrated before a live feed switch.

## Tests and validation

Seven tests in `experiments/native-bank-store/tests/replay.rs`:

1. Real native-written entry/shred fixtures, different-slot sibling Banks, root1,
   next child/root2, account/modification-slot/status/hash/capitalization/data-size
   parity, native block identity and tick/progress parity, and pinned old/loser
   readers. Controls call the production native processor directly with AccountsDb.
2. An instruction failure still pays the native fee and records failed status;
   another transaction succeeds and the next rooted child continues.
3. Invalid PoH, invalid signature, too few ticks and duplicate transaction each
   reject the Bank, leave the durable root unchanged, release adapter charges,
   refuse dead-slot retry, and allow a valid sibling from the original parent.
4. Wrong chained parent block ID is rejected by native chained-block verification.
5. Missing/incomplete slots, duplicate retained slots and Bank-count pressure
   refuse before constructing a new Bank; rooting frees admission for continuation.
6. Missing parent and inappropriate initial Banks are rejected.
7. A subprocess replays two actual child Banks then injects failure before the
   second slot's root write. Slot1 genuinely reaches disk; native SIGABRT is
   required, the dirty marker remains, no checkpoint exists and reopen is refused.
   This does not inject a device failure inside a single commit or measure power
   loss. The prior native root-barrier tests own direct published-root observation.

Fixture shreds are generated locally and inserted using native test convenience
insertion. This is not production transport/signature-admission evidence.

Local toolchain: rustc1.98.1 / cargo1.98.1, macOS.

| Command | Result |
|---|---|
| `cargo check --locked -p bm-replay` | Passed at production63bca54 |
| `cargo clippy --locked -p bm-replay --all-targets -- -D warnings` | Passed |
| paired `cargo test --offline --test replay -- --test-threads=1` | 7 passed; original registry resolution restored |
| paired `cargo test --locked -- --test-threads=1` | 34 passed: native12 + registry2 + replay7 + snapshot13 |
| paired `cargo clippy --locked --all-targets --no-deps -- -D warnings` | Passed |
| paired `cargo fmt --check` | Passed |
| `make gate` | Passed formatting, all-target check/strict Clippy, release tests and build;874 passed/5 ignored |

The gate includes replay465/3 ignored, binary60/1, store54/1 and snapshot57.
Nested subprocess invocations are not added to top-level totals. The experiment's
34 tests are separate from the production gate and use the paired Agave graph.
The final snapshot suite still passes finite continuation through145; it is not
a new real-entry snapshot/epoch integration proof.

Paired commands run from `experiments/native-bank-store`, prefixed with:

```sh
CFLAGS=-fno-lto \
CXXFLAGS='-fno-lto -include cstdlib -include sys/types.h' \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target
```

These are command-local compiler settings. Forced standard headers address the
previously documented RocksDB missing `pid_t`/`free` declarations. Native ledger
compilation now completes for this experiment; full solana-core was not checked.
The original RocksDB blocker is not retroactively relabeled as a successful gate.

Initial production compilation caught owned-Option misuse and use of private
`proper_ancestors`; corrected to public BankForks lookup and native ancestry.
Initial formatting checks required layout corrections. A preliminary paired
resolution used production hash/transaction versions; these were restored to
the experiment's original versions before the final full validation. The final
build emits the unused crossbeam patch notice, native transaction-status
deprecation warnings and existing proc-macro-error2 future-compatibility warning;
strict no-deps Clippy passes for the changed code. No test failure occurred.

## Remaining lib/replay integration

`feed::run_speculative_step`, `ReplayDriver`, BM frozen state and
`ObserverRootWriter` still drive the live runtime. This slice does not delete them
or switch the binary to native replay. Next: integrate native Bank lifetimes with
completion identities and bounded ingress, then native scheduling and
selection/commitment callers, then bootstrap/checkpoint wiring and removal of the
superseded BM protocol implementation. Preserve the distinction between applied
root, cluster supermajority root, confirmed commitment and oracle evidence.

Native snapshot inputs can seed the new API once the caller owns a restored Bank,
but production archive acquisition and native-state checkpoint/reopen remain
unfinished. ALT/nonce/FeesOnly, active-reward restore, same-slot replacement,
unified scheduler, full-core compatibility, sustained catch-up and32-GB acceptance
are not established by these fixtures. Native Blockstore defaults in small tests
are not memory or I/O evidence for the product workload.
