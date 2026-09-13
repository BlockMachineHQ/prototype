# Native account selection — implementation and pinned integration evidence

## Published-pin integration (2026-09-13)

Operator published and approved Agave
`930d26acab1139e5bc0a8535298e15946fc772ca` on `bm-4.2.1-night-native`, then
authorized BM commit/push after the full gate. Cargo fetched that exact commit;
its change is precisely the two-file native re-export/test patch described below.

All75 Agave patches in BM `Cargo.toml` now name that SHA. `cargo update -p
solana-runtime` changed only the75 corresponding source identities in
`Cargo.lock`; dependency versions and edges are unchanged. Updated
`lib/parity/SOURCE_MANIFEST.txt` to the resolved SHA and verified Git blobs:

- `runtime/src/lib.rs`: `bacf6df020029b5a789242c2612feb0ea351933c`
- `runtime/src/account_saver.rs`: `5072d95f59deaf2e71df5d9d3407a5cdb3fa205f`

The following validation ran in `prototype-night-native`, from base `d2a4fd4`
plus the intended native-import/pin/provenance changes, **without path overrides**:

```sh
export CC=/usr/bin/clang CXX=/usr/bin/clang++ CARGO_BUILD_JOBS=4
for filter in native_write_tests retained_svm_ retained_handler_rejection_outranks_pressure stake_cache_ignores_svm_rollback persistent_execution_workers_reuse_and_quiesce_after_rejection; do
    cargo test -p bm-replay --lib --locked "$filter" -- --test-threads=1 || exit
done
cargo test -p bm-parity --test source_provenance --locked
make gate
```

Focused results:2 write tests,4 retained-SVM tests,1 error-ordering test,1
stake-cache test and1 worker-rejection test passed;5 source-provenance tests
passed. The worker test also runs a passing subprocess leg.

Full gate passed every target: formatting, workspace/all-target check,
workspace/all-target Clippy with `-D warnings`, locked release tests, and locked
release workspace build. Top-level release test totals (excluding nested
subprocess summaries): **844 passed,0 failed,3 ignored**.

| Package (unit and integration tests combined) | Passed | Ignored |
|---|---:|---:|
| bm | 58 | 1 |
| bm-bridge | 29 | 0 |
| bm-carve | 4 | 0 |
| bm-gossip | 0 | 0 |
| bm-metrics | 2 | 0 |
| bm-parity | 61 | 0 |
| bm-plugin-rpc | 10 | 0 |
| bm-replay | 449 | 2 |
| bm-shred | 100 | 0 |
| bm-snapshot | 73 | 0 |
| bm-store | 43 | 0 |
| bm-stream | 15 | 0 |

All doc-test targets passed (zero tests). Ignored tests are the existing signal
subprocess fixture and two manual replay benchmarks. Expected subprocess poison
panics appeared in passing tests. Cargo emitted the existing future-incompatibility
notice for `proc-macro-error2 v2.0.1`; there were no path-override warnings.

First `make gate` reached release compilation after successful fmt/check/Clippy,
then the600s tool limit terminated the cold build. The second full `make gate`
completed successfully using cached artifacts. No checks were bypassed and no
code fix was needed. Logs in the temporary directory named below:
`night-native-pinned-focused.log`, `night-native-pinned-provenance.log`,
`night-native-pinned-gate-1.log` (timeout) and `night-native-pinned-gate-2.log`
(complete pass).

**Loader scope:** existing loader suite passed; targeted cooperative panic
reproduction not attempted. Neither those15 native tests nor this BM gate is
evidence that a dedicated native cooperative-wait panic reproducer passed.

## Initial candidate identity and scope

- Agave: `agave-night-native`, branch `bm-4.2.1-night-native`, base
  `39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`, plus uncommitted changes to
  `runtime/src/lib.rs` and `runtime/src/account_saver.rs`.
- BM: `prototype-night-native`, branch `night/replay-native-imports`, base
  `d2a4fd4e80ead0a8206fe75e245c3f989b8c819b`, plus this candidate.
- Local Apple Silicon/macOS only; Rust/Cargo 1.96.1. No host work, commits,
  publication, or profiling was performed in this slice.

## Implementation and ordering

Agave exports `solana_runtime::collect_accounts_to_store` with a three-line
crate-root re-export. The implementation in `account_saver.rs` is unchanged;
`Bank::commit_transactions` still calls that same implementation. The export
requires the existing `agave-unstable-api` gate, not `dev-context-only-utils`.

BM removes its successful-write filter and executed-failure/fees-only rollback
loops. A private adapter calls the native selector with typed `None` transaction
references (no Geyser collection), clones selected accounts, and deduplicates
in transaction order with last write winning, including zero-lamport writes.
BM's store and commit machinery retain ownership of the resulting writes.

The group-wide `first_error` is still computed before collecting effects.
Vote/ALT diagnostics retain their original placement, including unprocessed
outcomes. When any transaction is unprocessed, processed transactions still
skip status/cost/fee/success effects, and the first error is returned before
calling the native selector. Native selection alone skips individual errors;
it must not replace BM's group-wide rejection policy.

Actual-cost admission, signatures, fee totals, successful indices, oracle votes,
program-cache updates, and success-only stake-cache updates keep their existing
logic. Stakes continue to consume all successful loaded message accounts rather
than the narrower persistence selection. Collection timing includes the native
selection and deduplication; materializing the final write vector remains in
`EntryExec` construction after that measurement, as before.

## Initial candidate validation commands and results

Commands below run from the indicated worktree. Native tests use:

```sh
export CC=/usr/bin/clang CXX=/usr/bin/clang++
```

This avoids mixing Homebrew clang-produced bitcode with Apple's linker.
Production native check passed before that environment adjustment:

```sh
cargo check -p solana-runtime --lib --no-default-features --features agave-unstable-api --locked -j 4
```

Result: passed, 1m55s. This checks native Bank and the export without enabling
runtime dev-context utilities.

```sh
cargo test -p solana-runtime --lib --features agave-unstable-api,dev-context-only-utils --locked account_saver::tests -- --test-threads=1
```

Result: **7 passed**, no failed/ignored. Existing cases cover successful
selection, untouched-account exclusion, executed-failure fee-payer rollback,
same/separate nonce rollback and fees-only rollback. The new public-export test
checks duplicate-key order, unprocessed skipping, borrowed account identity and
transaction-reference association both with and without collection.

BM commands use this **command-scoped, temporary** argument:

```sh
--config 'paths=["/Users/aniket/Projects/BlockMachine/agave-night-native/runtime"]'
```

Cargo recursively finds the Agave workspace dependencies and emits path-override
dependency-list warnings (including source-identity differences). These results
are provisional local integration evidence, not an immutable-pin gate. No
configuration file, manifest or lockfile was edited for this override; it ended
with each command. Both repositories' manifests/locks had zero diff at that
stage; the approved immutable-pin integration above supersedes that state.

With the above `CC`, `CXX` and `--config` argument:

| BM command (append override before `--`) | Result |
|---|---|
| `cargo check -p bm-replay --lib --locked --offline -j 4` | Passed |
| `cargo check -p bm --bin bm --locked --offline -j 4` | Passed, 2m11s |
| `cargo test -p bm-replay --lib --locked --offline native_write_tests -- --test-threads=1` | 2 passed |
| `cargo test -p bm-replay --lib --locked --offline retained_svm_ -- --test-threads=1` | 4 passed |
| `cargo test -p bm-replay --lib --locked --offline retained_handler_rejection_outranks_pressure -- --test-threads=1` | 1 passed |
| `cargo test -p bm-replay --lib --locked --offline stake_cache_ignores_svm_rollback -- --test-threads=1` | 1 passed |
| `cargo test -p bm-replay --lib --locked --offline persistent_execution_workers_reuse_and_quiesce_after_rejection -- --test-threads=1` | 1 passed, including subprocess leg |
| `cargo clippy -p bm-replay --lib --tests --locked --offline -- -D warnings` | Passed |

The new BM tests check last-write ordering across all rollback shapes, full
account payload retention and zero-lamport tombstones. Existing real-SVM tests
cover failed nonce advancement, program upgrade/close/sibling isolation,
fund/spend historical views, votes, rejection/error ordering, success-only stake
effects and persistent-worker recovery after rejection.

BM `cargo fmt --all -- --check` passed. Changed Agave files passed
`rustfmt --edition 2024 --check --config skip_children=true runtime/src/lib.rs runtime/src/account_saver.rs`.
Both worktrees passed `git diff --check`.

### Failed/interrupted attempts

- Initial 2-second build probes and two 120-second BM checks were terminated by
  tool timeouts while building dependencies. The later 600-second calls completed.
- Initial native test link failed: `Invalid summary version 14. Version should
  be in the range [1-12]`, followed by clang segmentation fault. Apple clang
  21.0.0 was linking objects built with the Homebrew compiler on `PATH`.
  Command-local `CC=/usr/bin/clang CXX=/usr/bin/clang++` rebuilt native inputs
  and resolved the failure; no toolchain installation or repo config change.
- Early synthetic BM executed-result fixtures failed compilation because
  `SVMTransactionExecutionBudget::Default` and a field of `LoadedTransaction`
  require dev utilities, and `ReplayTransaction` is not `Clone`. Those draft
  fixtures were replaced by public rollback fixtures; execution behavior is
  validated through existing real-SVM tests. No new dev feature was enabled.
- Package-wide Agave fmt-check reported pre-existing import ordering in
  `runtime/tests/runtime_exports.rs` under the available stable formatter.
  Changed-file formatting passes; stable rustfmt also warns about the existing
  nightly-only formatting settings.

Local command logs are under
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/`, named
`night-native-check.log`, `night-native-tests-final.log`,
`night-bm-check.log`, `night-bm-bin-check.log`, `night-bm-tests-final.log`,
`night-bm-real-svm.log`, `night-bm-clippy.log`, and `night-native-loader.log`.
After preserving the original write-vector timing boundary, all nine BM focused
regressions were rerun successfully in `night-bm-final-regressions.log`, followed
by production checks and Clippy in `night-native-check-final.log`,
`night-bm-bin-check-final.log` and `night-bm-clippy-final.log`.
Earlier failed attempts have separate `night-native-tests.log`,
`night-bm-tests.log` and `night-bm-tests-fixed.log` files.

## Secondary native loader investigation

Executed in Agave, with Apple `CC`/`CXX`:

```sh
cargo test -p solana-svm --lib --features agave-unstable-api,dev-context-only-utils --locked program_loader::tests -- --test-threads=1
```

**15 passed**, no failed/ignored. Default SVM metrics feature was enabled.
**Existing loader suite passed; targeted cooperative panic reproduction not
attempted.** The `program_loader::tests` suite is not a cooperative-wait
reproducer and provides no conclusion about that failure. No loader code changed.

Follow-up requires a dedicated cooperative-loading reproducer: arrange an owning
loader and a waiting participant for the same program, inject the reported panic
at the identified ownership/publication boundary, then observe whether the waiter
finishes or remains blocked. Record the exact boundary, executable revision,
toolchain/features and bounded subprocess timeout; include a non-panicking control
and run baseline/candidate under identical conditions. This remains proposed work,
not validation performed here. The local linker failure above is separate.

## Remaining work

Agave publication, coherent BM pin/provenance integration, no-override focused
checks and the full locked release gate are complete. BM commit/push is approved
after this gate. No hosts were accessed.

Profile only the integrated, identified revision. This slice establishes no
throughput/RSS benefit; native selection adds a borrowed-reference vector
and a separate traversal in exchange for eliminating protocol duplication.
Performance acceptance and targeted native cooperative panic reproduction remain
open.
