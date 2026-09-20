# RA-2/RA-3 native batch admission and delivery — 2026-09-20

## Identity and authorization

Starting BM: clean `658a9c995dcffb6b8be79cf384a779f9036fce56` on
`bm-replay-root-cost-experiment`. Starting sibling Agave: clean
`de2305da6e56195a65a9c2491d07552c413088a2`, matching Cargo and lockfile.

The operator selected the orchestration plan and explicitly authorized publication
of the bounded native delivery seam plus BM pin/lock/provenance integration.
Agave `58e65ed9f3eec5653d62207b918cb00c2da26b7f` was committed and pushed to
`BlockMachineHQ/agave:bm-storage-independent-replay` after native validation.
BM integration is local and uncommitted. All 75 patched Agave packages select
that revision; package versions and declared features are unchanged.
No host inspection, deployment or runtime-store operation occurred.

## Scope and source comparison

This is the admission/delivery prerequisite within slice A, not complete RA-2,
RA-3, or complete-slot per-batch orchestration closure.

At the starting pair:

- BM `feed::replay_slot` sanitized all completed ranges and checked every entry
  before creating execution tasks. A later admission error suppressed a valid
  prefix. An existing multi-handler/nonce test explicitly required that behavior.
- Native `process_entries` calls `queue_batches_with_lock_retry`: a failed lock
  attempt unlocks partial successes, processes pending batches, then retries.
  Failure of prefix processing returns before retry. Native scheduler delivery
  unlocks each batch before submission, keeps the first submission error, and
  continues unlocking later batches without submitting them.
- `Bank::try_lock_accounts_with_results` selects duplicate-message errors before
  `Accounts::lock_accounts` validates keys. Native `AccountLocks` validates against
  preexisting locks before acquiring the entire batch, permitting intra-entry
  shared writers while conflicting prior entries trigger drain/retry.

### Shared native implementation

`ledger/src/blockstore_processor.rs` now exposes `ReplayBatchProcessor`,
`ReplayEntryProcessor`, `ReplayEntry`, `process_entries_with_processor`,
`queue_batches_with_lock_retry`, and `schedule_batches_with_callbacks`.
The native Bank adapter and scheduler production callers delegate to these same
bodies. Existing tick boundary/registration, error, index and lock ordering are
preserved. No AccountsDb ownership, BM storage policy or independent scheduler
was added to the native module.

### BM integration

`lib/replay/src/delivery.rs` supplies native `AccountLocks` with a narrow
source-aligned duplicate-message/key-validation adapter. Native shared code owns
lock/drain/retry and unlock/submit/error ordering. `execute_slot_dataflow` delivers
entries inside its handler scope rather than prebuffering the whole slot; it
observes available execution results at submission without a healthy-batch join.
Original raw-entry/transaction positions remain separate from dense task indexes.

On admission failure, already submitted work drains before branch restoration.
Observed execution failure stops new dispatch; existing panic/flush precedence
and bounded-pressure containment remain. A selected admission error is retained
across ordinary transaction errors or capacity refusal during drain. Full native
scheduler failure/completion parity remains RA-3 work.

The whole-slot production `check_entry_batch` sweep is removed. The helper is
test-only for isolated validation fixtures. The contradictory prefix test now
requires the valid leading transfer and its fee/signature effects, while preserving
zero effects and nonce advancement for the rejected entry itself. Restoration,
status cleanup and sibling reexecution assertions remain.

## Ownership and remaining contracts

- Existing preparation/evidence reservations remain attached to their owners.
  Scheduler reservations now include a conservative additional admission-map,
  validation/result-vector and duplicate-set allowance before delivery allocation.
  Peak allocator sufficiency and sustained pressure acceptance are unmeasured.
- The native running-width cap remains. Scheduler and handler priority must be
  integrated together before cap removal. This slice adds no reusable session.
- BM still prepares all completed ranges before delivery and retains whole-slot
  scoped verification. Its transaction delivery currently spans those prepared
  ranges; it does not yet use the shared full entry/tick loop. Native per-batch
  sanitation/submission interleaving, later sanitation failure ordering, cumulative
  ticks and async verification remain explicit blockers. The new seam supports
  that follow-on; it does not establish it.
- The admission timer now includes coordinator-side submission/result processing
  within execution wall. Those scopes overlap and cannot be added. No speedup,
  memory reduction or matched-input performance acceptance is claimed.
- RA-1 root parity, historical incidents, full independent same-input replay,
  Linux/live gates and RA-G/RA-5 remain open.

## Validation

Native commands, in the sibling checkout with invocation-only macOS build flags:

```sh
export CFLAGS=-fno-lto
export CXXFLAGS='-fno-lto -include sys/types.h -include cstdlib -include iterator'
export AR=/opt/homebrew/opt/llvm/bin/llvm-ar
export RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib
cargo test -p solana-ledger --locked --features agave-unstable-api --test replay_delivery_exports
cargo test -p solana-ledger --locked --lib --features agave-unstable-api blockstore_processor::tests:: -- --test-threads=2
cargo check -p solana-ledger --locked --lib --no-default-features --features agave-unstable-api
```

Results: **four external delivery tests passed; 62 processor tests passed, one
existing stress ignore; production library check passed**. The external fixture
checks partial unlock, successful retry, submission-error precedence, unlock of
skipped batches, ledger indexes and tick registration/boundaries. A new real-Bank
production fixture confirms a valid prefix commits before later duplicate-message
admission failure. Existing native scheduler submission success/failure tests pass.

BM commands:

```sh
cargo check -p bm-replay --lib
cargo fmt --all
cargo test -p bm-replay --locked --lib native_delivery
cargo test -p bm-replay --locked --lib duplicate_key_entry
cargo test -p bm-replay --locked --lib native_transaction_dataflow
cargo test -p bm-parity --locked --test source_provenance
cargo test -p bm-replay --locked --lib same_entry_duplicate_rejects_own_effects_after_valid_prefix_with_one_or_many_handlers
make gate
git diff --check
```

The first check intentionally updated Cargo.lock for the approved published pin.
Five new focused BM tests pass, covering native lock behavior, ordered prefix
submission, unlock on submission failure, lock-error precedence and real-SVM
prefix effects before restoration at widths one and two with exact budget refund.
The corrected existing test covers one/four handlers, both legacy fixture feature
inputs, durable nonce isolation, fees and sibling reexecution. This and the native
Bank fixture establish a bounded behavioral witness, not an independent full-Bank
same-input state/hash differential.

**Final complete `make gate` passed:** formatting, workspace all-target check,
warnings-denied Clippy, release workspace tests, release build and profiling
selftests. Replay: **460 passed, three existing manual ignores**; shred:
**101 passed**; provenance: **eight passed**. Existing rejection/pressure,
cooperative-loader panic, worker-quiescence, ledger-coordinate and vote-order
regressions passed in the full gate.

Intermediate failures were corrected:

- Test transaction `.clone()` dereferenced to `SanitizedTransaction`; test copies
  now reconstruct the runtime wrapper from exact versioned input.
- The new prefix fixture initially supplied an invalid zero-hash tick, then read
  rooted storage instead of active scratch. It now supplies valid three-hash
  input and inspects the actual executing branch before restoration.
- Clippy identified a complex completion type and a single-range-array assertion;
  factored the vote type and made the assertion explicit.
- The existing zero-prefix-effect assertion failed as expected under native
  delivery; corrected against the real native prefix witness described above.
- Earlier gate attempts exceeded tool timeouts during the dependency rebuild and
  its continuation. The final full invocation completed successfully. A guessed
  `first_observed` test filter matched zero tests; it is not counted as validation.

Active next action and approvals are owned by [STATUS](../../STATUS.md).
