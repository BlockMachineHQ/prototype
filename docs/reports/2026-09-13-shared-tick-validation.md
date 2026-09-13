# Production-shared tick validation and actual parent state

Date: 2026-09-13. Local macOS validation; isolated candidate branches.

## Identity and operator decision

- Native: `/Users/aniket/Projects/BlockMachine/agave-night-verification`, branch
  `bm-4.2.1-night-verification`, published commit
  **`63bca54a15bd12de505a11aa6f0f5258356db537`**.
- Native parent: `4c388de4c51140a0341008b9a7d23ff3ad31f2dc`, the already-existing
  benchmark commit above BM's previous pin
  `930d26acab1139e5bc0a8535298e15946fc772ca`. This new commit changes only the
  entry export, shared helper/tests, and ledger caller/test. Benchmark files
  were not changed by this source-sharing slice.
- BM: `/Users/aniket/Projects/BlockMachine/prototype-night-verification-import`,
  branch `night/replay-verification-import`, based on
  **`a5769c786ac289a782082e81ac42f92b3ebc80c8`**. The commit containing this report
  carries the consumer source, immutable native pin and validation evidence.
- The operator resolved the [initial input-contract stop](2026-09-13-shared-tick-validation-blocker.md)
  by explicitly selecting actual-state preservation, including incomplete
  bootstrap roots. No complete-root equality admission restriction was added.

## Independent native-source review

Reviewed runtime and callers in the requested native worktree and verified that
the relevant production sources match the previous immutable BM pin before this
extraction:

- `runtime/src/bank.rs`: snapshot restoration imports actual tick/max heights;
  its genesis sanity checks constrain max height and ticks-per-slot, but do not
  require tick height to equal maximum. `freeze` does not impose completeness.
- `ledger/src/blockstore_processor.rs::process_blockstore_from_root`: startup
  requires a root with no parents, not a complete tick height.
- `Bank::new_from_parent`: inherits actual parent tick height and calculates its
  own maximum with checked addition/multiplication. Skipped slots do not justify
  replacing actual parent height with the slot-derived maximum.
- Native `verify_ticks`: structural checks precede the migration/hash-count
  checks and mutations. `EntrySlice::verify_tick_hash_count` may mutate the
  counter before rejecting a malformed hash count; zero configured hashes
  disables that check without resetting the counter.

The native regression constructs real Banks, freezes an incomplete parent,
constructs contiguous and skipped children, and observes native TooFewTicks.
The corresponding complete-parent legs succeed. This validates the loader
review's distinction between frozen and complete without asserting a live
mainnet failure.

## Shared implementation and BM state

`solana_entry::tick_verification::verify_ticks` receives actual tick height,
maximum, hashes-per-tick, slot, resolved Alpenglow-tick mode, segment fullness,
and the mutable tick-hash counter. It retains native ordering:

1. TooManyTicks;
2. TooFewTicks for full segments;
3. TrailingEntry at maximum height;
4. InvalidLastTick if maximum height is not marked full;
5. Alpenglow entry hash counts;
6. ordinary tick hash counts, with the existing mutation semantics.

Ledger's private wrapper resolves Bank/MigrationStatus inputs and exhaustively
maps the helper's five errors to the original BlockError variants. Diagnostic
messages and levels remain in the shared helper (their emitting module is now
the entry crate). The existing `solana-entry` production dependency is reused;
BM replay does not gain a production ledger dependency.

BM `BankHashSeed` and `ResumeSeed` now carry tick/max heights.
`BankHashState` and `FrozenBranchState` retain them across exact-parent
installation, speculative restoration and root application. Verification reads
the installed parent's actual height and constructs the child's native checked
maximum. Successful full-slot finalization sets the child's completed heights.
The production feed joins successful tick/PoH/signature verification before
calling finalization; a failed child does not publish a completed height.

BM still processes only full slots. A new full-slot verification starts with
the native fresh ConfirmationProgress counter of zero. Existing bootstrap and
epoch-preflight Alpenglow guards remain, with an assertion at parameter
resolution before passing the supported Tower mode. No new consensus mode is
enabled and no missing timing value is invented.

## Clean resume provenance; no format change

`init_replay` resolves heights only after existing clean-store, bank-slot/Clock,
applied-root marker and checkpoint-blob validation:

- At the original manifest slot, the checkpoint's bank hash must match the
  manifest bank hash; both actual manifest heights are preserved, even when
  unequal.
- An earlier checkpoint or missing bank identity is refused.
- At an advanced applied root, existing production provenance is successful
  full-bank verification/finalization followed by root application and drained
  clean shutdown. Its height is exactly `(slot + 1) * ticks_per_slot`, using
  checked arithmetic. The old anchor's height must not replace that state.

This uses the existing applied-root/checkpoint identity contract. No new store
section, schema version, migration, repair or pagefault behavior was introduced.
The boundary fixture previously declared an incomplete snapshot while supplying
complete-parent child entries; its normal seed now accurately declares a
completed snapshot. Dedicated regressions explicitly exercise incomplete seeds.

## Validation

Commands used Apple clang consistently:

```sh
export CC=/usr/bin/clang CXX=/usr/bin/clang++ CARGO_BUILD_JOBS=4
```

### Native (before publication)

```sh
cargo test -p solana-entry -p solana-ledger --lib --features agave-unstable-api --locked -- --test-threads=1
cargo clippy -p solana-entry -p solana-ledger --lib --tests --features agave-unstable-api --locked -- -D warnings
cargo check -p solana-entry -p solana-ledger --lib --no-default-features --features agave-unstable-api --locked
rustfmt --edition 2024 --check --config skip_children=true entry/src/lib.rs entry/src/tick_verification.rs ledger/src/blockstore_processor.rs
git diff --check
```

Results: **28 entry tests passed; 335 ledger tests passed, 3 ignored**. These
are the complete unit suites of the changed native crates, not the entire
Agave workspace. Production library check, Clippy and formatting passed.
The formatter reports existing nightly-only configuration options on stable.

New helper coverage includes actual incomplete height, skipped spans, structural
multi-error precedence, unchanged counters on structural failures, mutation on
hash-count failures, segmented hash accumulation, disabled hashing and resolved
Alpenglow cases. The native real-Bank regression exercises the ledger wrapper.

### BM provisional consumer

Focused tests and full replay/binary suites used only the command-local option:

```sh
--config 'paths=["/Users/aniket/Projects/BlockMachine/agave-night-verification/entry"]'
```

The override recursively substitutes native workspace dependencies and emits
Cargo dependency-list warnings. It is provisional evidence, not an immutable
pin gate. Explicit fmt/check/Clippy/release-test/release-build commands equivalent
to `make gate` all passed with that override before native publication.

New BM coverage:

- actual incomplete bootstrap rejects a short child through production replay;
- count errors outrank trailing-entry and invalid-hash errors;
- retained produced-child and original-anchor parents both replay skipped
  children with their own height, and restore canonical state on exit;
- original-anchor resume preserves heights and checks bank identity;
- earlier/missing-identity/overflow resume inputs fail;
- real store initialization and clean checkpoint/reopen exercise fresh,
  original-anchor and advanced-root legs through the production harness;
- existing complete/skipped tick, retained-branch restoration, error recovery,
  epoch-boundary and deterministic restart suites pass.

### Published immutable consumer gate

After the native and provisional BM gates passed, native63bca54a was committed
and pushed. All75 Cargo patches now name that SHA. `cargo update -p solana-entry`
changed exactly75 lockfile source lines; a scripted diff assertion verified
that no dependency versions or edges changed. Source provenance includes the
new helper and native caller blob hashes.

```sh
CC=/usr/bin/clang CXX=/usr/bin/clang++ CARGO_BUILD_JOBS=4 make gate
```

**Passed with no path overrides:** formatting, workspace/all-target check,
workspace/all-target Clippy with `-D warnings`, locked release workspace tests
and locked release workspace build. **852 top-level tests passed, 3 ignored**;
the replay suite is455 passed/2 ignored, binary60 passed/1 ignored. Four nested
subprocess successes are not counted again. Source-provenance5 tests passed
inside this gate. Existing poison-test panics occur in successful subprocess
tests; the existing proc-macro-error2 future-incompatibility notice remains.

### Failed attempts and evidence locations

- The first native compile probe ran before new tests existed, so its zero-test
  filter result was not counted as coverage. Later full suites provide coverage.
- Native focused compilation found an unused EntrySlice import after extraction;
  it was removed before the passing full suites and Clippy.
- Initial BM checks found an unqualified Hash type; fixed before test validation.
- The added binary harness test initially used a private typed error instead of
  its public string result, then omitted required exact `begin_bank` setup.
  Both test wiring errors were corrected; the final two resume tests passed.
- An exported-shell-function attempt to run provisional `make gate` did not
  propagate the override. It failed at the old pin's missing helper; explicit
  gate-equivalent commands passed, followed by the actual no-override gate above.

Logs are under
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/`:
`shared-ticks-native-tests.log`, `shared-ticks-native-clippy.log`,
`shared-ticks-native-production.log`, `shared-ticks-bm-focused.log`,
`shared-ticks-bm-suites.log`, `shared-ticks-resume-tests*.log`,
`shared-ticks-bm-local-gate.log`, `shared-ticks-pin-update.log`, and
**`shared-ticks-bm-pinned-gate.log`**. The successful explicit provisional gate
output is retained by the harness at
`/Users/aniket/.local/share/opencode/tool-output/tool_098c3bdb4001CvmRCANKwsAf8E`.

## Acceptance boundary

This is a tested isolated code-sharing/input-fidelity candidate. No hosts or
live branches were changed, and no monitor was operated by this task. Live
integration/deployment, performance impact and sustained replay acceptance are
unmeasured. No storage, pagefault, io_uring or benchmark source changes are part
of the implementation.
