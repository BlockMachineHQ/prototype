# Native Bank attachment to a real BM disk snapshot — 2026-09-14

## Outcome

Implemented and locally validated the isolated snapshot attachment in
`experiments/native-bank-store`. Final whole-experiment validation passed **22
tests: 12 native/genesis/root tests, 2 registry/allocation tests, 8 new snapshot
tests**; zero failures or ignored tests. Strict all-target Clippy and formatting
checks passed. Existing operator changes were retained. No native source edits,
host operations, commits, pushes or production Cargo changes were performed.

The current state is owned by [STATUS](../../STATUS.md). The experiment's
[README](../../experiments/native-bank-store/README.md) owns the API contract,
fixture inventory and detailed limitations.

## Implementation decisions

- `View::pristine_snapshot` accepts only exclusively owned acquisition output,
  opens AccountsStore once, retains its lifecycle lock, durably invalidates the
  disposable lifetime, and hashes actual borrowed base winners using native
  `AccountsDb::lt_hash_account`. Checked capitalization/data-length sums and native
  maximum account size are verified without copying account payloads. A stamp
  alone cannot authorize attachment. Initial adapter charge is 512 bytes, with
  no all-base RAM anchors or base-account `commit_slot` import.
- The fresh view has `(snapshot_slot, BankId 0)` and no parent. Its native
  initialization callback binds the verified image and permits native writes until
  seal. `restore_snapshot` validates the separately supplied incremental archive
  base slot and invokes the new native restore entry point. Every returned input
  error poisons all retained adapter handles, including errors before callbacks.
- Native success permits, but does not replace, the initial BankForks barrier.
  The existing snapshot disk root receives its receipt there; empty initialization
  writes cause no disk mutation. A nonempty native initialization delta would use
  the ordinary own-write barrier. Subsequent selected child suffixes use the
  existing single-version disk/rebased-reader mechanism.
- No production snapshot API exposure was needed: the public bm-store winner fold
  already supplies borrowed records. Dependencies were added only to the isolated
  manifest/lock. The native constructor and all protocol values remain native-owned.

## Authentic fixtures and exact evidence

The fixtures create native `SnapshotPackage`s and use the public production
`snapshot_utils::serialize_snapshot` writer, which calls
`serialize_bank_snapshot_into` and the native status-cache serializer. Actual
serialized bank files are read as the restore bytes, not tar archives or invented
BM bank schemas. `AppendVec::append_accounts` writes native account batches at
their real modification slots; the BM index selects merged winners while retaining
the old physical records. An untouched slot-0 account survives both snapshot kinds.

Full3 and full3/incremental7 each pass initial attachment and a selected child
root. Both also run a transfer and selected root for **every slot through145**.
Comparisons include native account values and modification slots, Bank hash,
capitalization, account-data size, hash statistics and epoch stakes. Initial
root status-cache deltas match the control. Pinned snapshot readers preserve the
old mint and old-slot account through all selected roots. Initial publication has
zero base-write preflight reads. Stores remain dirty and publish no `state.bin`.

Negative cases cover changed actual account data with unchanged capitalization/
data length, wrong capitalization/data length/LT hash/Bank hash, wrong manifest
slot/hash/incremental presence, truncated bank bytes, trailing status bytes,
a canonically serialized future status root, incorrect incremental base pairing
and native-written oversized account data. The future-root case is asserted as
native `SlotGreaterThanMaxRoot(8, 7)`, proving poison after native reconstruction
as well as before the first initialization callback.
Input errors leave no published Bank/root or delta application and poison retry,
read, seal and root calls. Prior untouched, dirty, clean-checkpoint and individual
runtime artifacts are refused before restore; the clean-checkpoint rejection
fixture uses an opaque store envelope that is never decoded as protocol state.

**Control limit:** native `fields_from_streams`, `reconstruct_bank_from_fields`
and status restore helpers are private to the runtime crate. These tests use
the live fixture AccountsDb parent as their control, not an independent native
restore from identical bytes. The native agent's separate same-input suite was
not rerun here and is not counted in these 22 results.

## Validation and encountered failures

Commands ran sequentially from `experiments/native-bank-store`, sharing only the
paired native target directory:

```sh
CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo test --locked -- --test-threads=1

CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo clippy --locked --all-targets --no-deps -- -D warnings

cargo fmt --check
```

Final test execution: native12 **0.35s**, registry2 **1.87s**, snapshot8
**38.11s**; test build0.94s. Clippy0.99s. These are local test durations, not
throughput measurements. Cargo retained its existing unused crossbeam patch and
`proc-macro-error2` future-compatibility notices; experiment strict Clippy passed.

Failures encountered and resolved:

1. Offline lock regeneration could not resolve cached io-uring versions. A normal
   experiment-only Cargo check refreshed the isolated package dependency list;
   final validations used `--locked`.
2. Direct calls to native private status/leader helpers did not compile. Switched
   to the existing public production snapshot writer and leader-schedule API.
3. Dropping the fixture's BankForks invalidated the control's weak program-cache
   fork graph. Retained/rebound its native fork graph for the fixture lifetime.
4. The live `Bank::new_for_tests` control charged different fees from a restored
   Bank because that test constructor explicitly overrides fee structure. Using
   the production genesis constructor removed that test-only difference.
5. Identical transfers reused a signature and correctly returned AlreadyProcessed.
   Each continued slot now has a distinct transfer amount.
6. A clean-shutdown fixture initially lacked the required store checkpoint. The
   refusal test now creates a proper store envelope and separately tests a merely
   opened prior store. A final status-cache comparison also needed public rooted
   deltas because whole-cache PartialEq is only available inside native tests.

## Revision-specific identity

BM HEAD `64731171fa615777ec7bace273a0477c2c78f19f`, with preserved prior working
changes and this uncommitted isolated extension. Paired native HEAD
`63bca54a15bd12de505a11aa6f0f5258356db537`, with the operator-supplied working seam.
The following are **Git blob hashes of working files**, not commit IDs:

| File | Blob hash |
|---|---|
| BM experiment `src/lib.rs` | `ade0d4d43d2e8d727406dfde783d98d0f0c66d92` |
| BM experiment `src/snapshot.rs` | `6ceb954d34380850fa26884bc7b712365c0c90d2` |
| BM experiment `tests/snapshot.rs` | `64378c2cd3b60e10c35a32b031c0fae9bf7ce623` |
| BM experiment `Cargo.toml` | `98ccae53faf40de975a1a85be05c84fa12a0d335` |
| BM experiment `Cargo.lock` | `e54809170d62652f7635ecc8027f4e3e2393a0b7` |
| BM production `Cargo.toml` | `81233e838cbc3054479b84db06034d94ada2e1ba` |
| BM production `Cargo.lock` | `dcd8624461b351483222c773fd5a25e10bfc4931` |
| Native `accounts-db/src/external_backend.rs` | `6299328151c37f74b8022df1ef7f3ee49a4e265e` |
| Native `runtime/src/serde_snapshot/external_snapshot.rs` | `8f9cda73a5e8704ec41ed8150c53168c1f261e9c` |
| Native `runtime/src/bank/external_snapshot_tests.rs` | `120f4078d51aa9c7d02a408d916d7427eeaf4df6` |
| Native `runtime/src/bank.rs` | `40d7ebc6a51225eb6f653886d097b051463bf81e` |
| Native `runtime/src/bank_forks.rs` | `bd73a1afe5cf8914986fffb00d2a315f07ae8043` |

## Deferred acceptance

Attached-Bank checkpoint creation, reopen/restart, active partitioned-reward
snapshot restoration and production archive-acquisition integration remain
deferred. These fixtures have no native initialization writes; handling a nonempty
initialization delta is implemented but not active-reward-fixture validated.
There is no broad Alpenglow, production cutover, Linux snapshot validation,
32-GB RSS or sustained-throughput claim. RAM limits remain adapter accounting,
not a bound on native Bank memory, mapped storage resources or measured RSS.
