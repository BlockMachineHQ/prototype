# Snapshot attachment review corrections — 2026-09-14 follow-up

## Scope and correction of prior evidence

This follow-up addresses the operator's four review findings in the isolated BM
experiment and narrow bm-store helpers. The
[original report](2026-09-14-native-bank-snapshot-attachment.md) is unchanged. Its
claims about supported attachment and nonempty native initialization writes were
too broad: the original checks did not establish lookup-key/jump integrity,
modification-slot provenance, lock-before-classification or bounded verification
scratch. Those affected claims are superseded here, without rewriting historical
test results. [STATUS](../../STATUS.md) owns current acceptance state; the
[experiment README](../../experiments/native-bank-store/README.md) owns its API.

No native source files, Cargo manifests/lockfiles, dependency pins, hosts, commits
or pushes were changed in this follow-up. Existing operator edits were preserved.
Production changes are confined to `lib/store/src/base.rs` and `store.rs`.

## Fixes and tested contract

### 1. Bind the complete lookup structure to borrowed account records

The experiment no longer uses the locality-optimized `fold_base_winners`. Its
new `visit_verified_base_winners` traversal validates:

- every key's shard membership and strict per-shard ordering/uniqueness;
- index file/offset bounds and equality of index pubkey and decoded record pubkey;
- jump shape and **every** loaded sample against the corresponding index entry.

The pristine base loader refuses absent or corrupt sidecars without rebuilding
or rewriting them. A sidecar with a valid checksum, valid shape/bounds and correct
first/last samples but a wrong middle sample is rejected by the scanner. Ordinary
runtime opening retains the prior sidecar behavior. `Base::get` now returns a
corruption error for record-key mismatch rather than relying on a debug assertion;
this is exercised by release-mode store tests in the full gate.

### 2. Explicit independently captured source-transfer proof

**The BM AppendVec files are a distinct converted representation**, not the actual
AccountsDb storage set enumerated by native serialized snapshot metadata. Their
ids are conversion-owned ordinals. We did not expose private native storage
inventory APIs, reconstruct the native storage set, or claim cryptographic
authentication of arbitrary archives.

Instead, `SnapshotTransferProof::capture_native` consumes an independently chosen
frozen, nonzero-slot **native AccountsDb Bank** and a separately planned conversion
file inventory. External-backend Banks are refused. It scans native-selected live
accounts and their actual modification slots, verifies the scan's capitalization,
data length and LT checksum against that source Bank's snapshot metadata, and
captures the result before BM output creation or any perturbation. The proof's
fields are private and there is no registry-derived proof constructor.

Attachment compares every mapped file's `(slot, conversion_id)` to that plan,
including files with no winners. It compares each selected record's full account
value, including rent epoch, and modification slot to the independent source.
Strict unique index keys and the exact expected live count establish coverage.
An absent native source account cannot be resurrected from a prior live version.
A byte-identical rewrite must still have the native-selected latest modification
slot. The native restore entry separately checks the image against bank streams.

Trust boundary: the operator-selected native Bank and preplanned conversion
inventory are trusted acquisition inputs. This is a finite, explicit verified
transfer proof, not cryptographic self-proof from the landed image. The caller
holds an explicitly budgeted account map; View borrows it for verification and
does not retain it as anchors. This proof is not a scalable production acquisition
implementation. The native scan/control Bank's memory and native internal scan
allocations are outside adapter accounting. A production archive path still
requires authenticated source-inventory/transfer integration.

Authentic fixtures now include an unchanged slot-0 account, a native **equal-value
slot-7 rewrite**, and a real native transfer draining a full-snapshot live account
to an incremental tombstone. Source proof capture happens before conversion.
Positive attachment checks match the native source. Corruptions independently
rename `0.0` to `999.0`, to in-range `1.0`, or to `0.99`; select an older identical
record; and resurrect a full-live record deleted in the incremental. All refuse.

### 3. Classify pristine state under the retained lifecycle lock

`AccountsStore::open_pristine_snapshot` acquires the same advisory lock used by
ordinary open, then classifies the acquisition directory before delta creation,
checkpoint decoding or base loading. It never takes the ordinary checkpoint/delta
restore branch. An admitted disposable attempt is marked dirty before base
parsing, and the same lock remains held throughout adapter validation/restore/use.

A deterministic regression invokes a real ordinary opener on another thread in
the old precheck-to-lock window; that opener publishes a clean slot-9 checkpoint.
Pristine opening then refuses it under lock. A subsequent ordinary open confirms
the prior runtime was not imported, dirtied or rewritten. Separate tests check
continuous exclusion and no missing-sidecar repair. Prior untouched, dirty,
clean-checkpoint, resume and delta artifacts remain refused.

### 4. Pre-admitted bounded verification scratch

Attachment requires `512 + VERIFICATION_SCRATCH_BYTES` before opening/mapping input;
scratch is64KiB. The sequential index-order scanner allocates no winner-location
vectors and no per-AV LT accumulators. Verification has one hash accumulator,
borrowed payloads, checked cap/data totals and full source comparisons. Maximum
base account length is checked before any allocating conversion; the existing
root/read scratch contract therefore still has a verified native-sized base.

The allocation fixture adds20,000 real genesis accounts before native snapshot
serialization/source capture. Thread-local allocator assertions establish:

- insufficient verification budget returns before creating `meta/lock` or `delta`,
  with less than1KiB total/maximum counted allocation for the error;
- successful attachment has no single counted allocation at or above64KiB, so the
  former >160KiB winner vector is absent;
- after store loading, the complete verified scanner allocates **zero bytes**.

These are scoped test assertions, not RSS measurements or process-wide allocation
bounds. Persistent store mappings/jump metadata, native worker threads and the
separately budgeted source proof are outside scan scratch. Index-order verification
may have worse I/O locality; performance is unmeasured.

### Native restore contract correction

The wrapper now requires `Read + Seek` for the latest native complete-file cap,
byte-zero-position and trailing-byte checks. Native view consumption starts at
`initialize_verified_snapshot`; the BM wrapper independently poisons errors before
that callback as well as failures after native reconstruction. An authenticated
wire serialization with a future status root still produces the asserted native
`SlotGreaterThanMaxRoot(8, 7)` and terminal BM refusal.

The restored Bank has `freeze_started=true`. **Zero initialization writes are
supported**. The snapshot root identity rejects every adapter store callback,
including an empty batch, and poisons the adapter. There is no nonempty
initialization-delta support or deferred implementation claim. The initial
BankForks barrier receipts the existing disk root; only subsequent child Banks
use the normal own-write barrier. Checkpoint publication remains unsupported.

## Validation

Commands ran locally, with native-target operations sequential:

```sh
# BM workspace, narrow production helpers first
cargo test --locked -p bm-store pristine_ -- --test-threads=1
cargo clippy --locked -p bm-store --all-targets -- -D warnings

# experiments/native-bank-store
CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo test --locked -- --test-threads=1

CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
CARGO_TARGET_DIR=../../../agave-storage-boundary/target \
cargo clippy --locked --all-targets --no-deps -- -D warnings
cargo fmt --check

# BM workspace; its own production target and unchanged dependency graph
CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
RUSTFLAGS='-C link-arg=-Wl,-lto_library,/opt/homebrew/opt/llvm/lib/libLTO.dylib' \
make gate
```

Results:

- Focused store regressions: **4 passed**,12.36s; focused strict Clippy passed.
- Whole isolated experiment: **27 passed** (all existing14 + snapshot13), zero
  failed/ignored. Test build2.70s; native12 0.30s, registry2 1.88s, snapshot13
  99.49s. Strict all-target Clippy1.06s and formatting passed.
- Complete BM gate: formatting, all-target check, strict Clippy, release tests
  and release build passed. **874 tests passed / 5 ignored**, excluding repeated
  child-process self-tests from the total. Store54/1 ignored, replay465/3 ignored,
  main binary60/1 ignored. Other suites passed. Check2m17s, Clippy7.26s, test
  compilation3m09s, release build3.53s. Gate raw local harness evidence is
  `tool_09c2ced09001ZU52jFin1wScq3` under OpenCode's tool-output directory.

These durations are build/test observations, not replay or verification performance
benchmarks. The existing unused crossbeam patch / proc-macro-error2 compatibility
notices remain. Expected subprocess panic diagnostics in BM tests are not test
failures. Development corrections were a checksum wrapper/Hash type comparison
and a Clippy `chunks_exact`→`as_chunks` suggestion; final commands above passed.

## Working-source identity

BM HEAD remains `64731171fa615777ec7bace273a0477c2c78f19f`; native HEAD remains
`63bca54a15bd12de505a11aa6f0f5258356db537`, with the supplied working native seam.
The following are Git **working-file blob hashes**, not commit IDs:

| File | Blob hash |
|---|---|
| BM `lib/store/src/base.rs` | `99a753042d9758ddad6d39c5c104865585b0bf1c` |
| BM `lib/store/src/store.rs` | `d4223f5cfd555977dd48a90e7af5c889ad22c3eb` |
| Experiment `src/lib.rs` | `a0fd01c743f178ff4f3a1661e4f92f15f234ac04` |
| Experiment `src/snapshot.rs` | `f59ec495dcc2a4d1afe723a02eb91d3937393646` |
| Experiment `src/provenance.rs` | `38235569d3b772f8c273fcd8fd3ddd738f231230` |
| Experiment `tests/snapshot.rs` | `ab16cb075e93b04ea2685d72ffa559e3c8ffe6b9` |
| Experiment `tests/support/allocation.rs` | `fe19e604756a2e90dba48275d512e5c5f361868f` |
| Experiment `Cargo.toml` (unchanged) | `98ccae53faf40de975a1a85be05c84fa12a0d335` |
| Experiment `Cargo.lock` (unchanged) | `e54809170d62652f7635ecc8027f4e3e2393a0b7` |
| Original report (unchanged) | `b3612fe237e0eec61cd477cc0a642dc06d67297d` |
| Native `accounts-db/src/external_backend.rs` | `0db47a7c18a70ff7f3e89303b021a9d04fdcb67f` |
| Native `runtime/src/serde_snapshot/external_snapshot.rs` | `d351c3479934f7e0a453f15e841db6b52815b99b` |
| Native `runtime/src/snapshot_utils.rs` | `e329de60936a7d516048cb6d3e5f9c525e3d9f48` |
| Native `runtime/src/bank.rs` | `40d7ebc6a51225eb6f653886d097b051463bf81e` |
| Native `runtime/src/bank_forks.rs` | `bd73a1afe5cf8914986fffb00d2a315f07ae8043` |

## Remaining limits

The fixtures still use native full3 and full3/incremental7 bank bytes with a
live native parent control, including finite continuations through145. They do
not perform an independent same-input AccountsDb restore and are not broad
protocol parity evidence. The new strict scanner/opener are used by the isolated
experiment; production snapshot bootstrap was not switched to them by this task.

Attached-Bank checkpoint/reopen, active partitioned-reward snapshot restoration,
authenticated archive acquisition/storage-inventory integration, large-ledger
scale, Linux snapshot checks,32-GB RSS and throughput acceptance remain deferred.
