# Native session integration — 2026-09-21

## Scope and identity

The operator selected completion of experiment slices A–D and D1 testing. This
report records the local implementation/validation slice; subsequent D1 evidence
belongs in its own dated report. The starting BM revision was `d0a50b0`, on
`experiment/replay-session-extraction` in `prototype-replay-session-extraction`.
The integration is the code accompanying this report, initially validated as a
worktree. All Agave patches and the source manifest select published
`ffb73eece9080db3900df6a45e5a23ea1b3d0905`.

Native publication sequence:

- `62f7d3afeb`: initial generic session engine, with the original failure limitation.
- `a47363046e`: shared attachment control flow, fatal-result classification and
  all-handler joining before panic propagation.
- `ffb73eece9`: coordinator-owned queue retirement after the handler exit barrier,
  correcting the repeated-abort heap retention found during resource validation.

The initial [extraction report](2026-09-21-native-session-extraction-experiment.md)
is historical evidence, not the current failure contract.

## A: failure supervision and execution ownership

The native session result carries a separate handler-panic indication. A panic
cannot masquerade as an ordinary successful transaction result. The manager owns
no spare result sender, so a scheduler panic disconnects completion waiters. Join
handling collects every handler and the scheduler before propagating a panic.
Partial handler startup retains each successfully created join handle.

The coordinator retains its native scheduling token through a handler-lifetime
channel barrier. On termination it closes admission, dispatch and completion
channels, waits for all handler lifetime senders to drop, then clears queue/task
cycles on the token-owning thread. Coordinator panics traverse the same cleanup
before propagation. Healthy sessions retain their threads and token domain.

BM's `ReplayDriver` now wraps its existing state in shared ownership, without
changing account representation, ancestry, lookup policy or storage layout. Only
the crate-private execution lease clones this ownership. `ObserverRootWriter`
retains its existing mutable-borrow authority acquisition interface.

Each lease binds exact bank identity and a monotonically increasing attempt
generation. A read guard covers execution and commit; revocation takes a write
guard and removes driver access. Idle contexts can retain a revoked lease, but
cannot execute against a later branch. Revocation also breaks the context/driver
ownership cycle. Branch replacement and checkpoint construction require zero
active execution generation. Program-cache panic notification remains in the BM
adapter before native fatal propagation, preserving cooperative-loader progress.

## B: shared attachment and BM adapter

Native `SchedulerStatus` is generic over scheduler and pool handles. Native Bank
production and BM call the same active/stale, recovery and final-completion
functions. Native timeout reclamation also delegates to the shared transition
implementation. The external session interface supports pause and cumulative
result resumption; the Bank-free fixture exercises reclamation, resume, pause and
final completion with cumulative timings.

BM's current input remains complete-slot delivery. Its attachment is active for
that delivery and then completes; it has no arrival timeout because it does not
yet keep sessions open waiting for partial input. This does not claim RA-2/RA-4
incremental-arrival or verification orchestration closure.

`lib/replay/src/native_execution.rs` supplies execution services, exact input
coordinates, evidence, profiling and retained ownership. Shared native code owns
both priority selectors, dependency release, completion selection and lifecycle.
BM caches one healthy idle session for its serial workspace. A failed delivery
retires the candidate; a transaction-error or panic session is not reused.

The old BM scheduler module and coordinator are compiled only for tests. The old
coordinator remains as an explicit matched-input benchmark reference, not a
production fallback. The release path has no running-width admission cap; the
configured width controls native handler count.

## C: commit boundary and resources

Actual executed-unit/data-size inputs are carried through `EntryExec`. The adapter
commits required effects, checks native committed costs, and returns any cost
error before task completion. A dependent of the cost-rejected transaction does
not execute. Native Bank and BM real-SVM fixtures each establish the same bounded
commit/error/dependent witness; they are not a full independent bank-hash corpus.
The legacy restoration-fixture flag is no longer the production cost-error path.

Infrastructure failures retain their typed BM error separately from native
transaction errors and retire the worker session through its fatal path. Genuine
panics remain terminal. Existing pressure/invalidity classification and fatal
evidence tests remain covered; no synthetic transaction error is invented for a
store failure.

BM reserves task/channel/result/position/usage-queue metadata before submission.
FIFO queues use the existing native zero-preallocation setting. Address caches
are cleared/shrunk at completed-session boundaries; charges follow retained
contexts through idle ownership. If idle ownership causes a reservation refusal,
BM first retires that cache and retries the reservation once, rather than waiting
on capacity it owns itself.

### Measured abort-retirement defect

The first repeated-abort allocator fixture retained **1,746,656 bytes** after 16
failed sessions of 128 transactions. Blocked tasks and usage queues formed Arc
cycles. Dropping queue maps or releasing BM accounting did not free that memory.

After `ffb73eece9`, the same 16 transaction-error sessions retained **0 bytes**;
16 handler-panic sessions retained **64 bytes** in the measured test process.
The test bounds remaining overhead below 64 KiB. Both error modes now have a
regression witness. This measures Rust heap ownership, not RSS or OS stacks.

Healthy stalled-queue measurements (payloads prepared before the measured window):

| Transactions | Handlers | Peak additional Rust heap | Metadata reservation |
|---:|---:|---:|---:|
| 256 | 1 | 199,510 B | 2,162,688 B |
| 256 | 4 | 200,473 B | 2,162,688 B |
| 2,048 | 1 | 1,455,062 B | 16,842,752 B |
| 2,048 | 4 | 1,460,005 B | 16,842,752 B |

These are bounded queue-shape measurements, not proof of every allocation shape
or sustained whole-process headroom. Existing BM capacity-refusal and loader-panic
fixtures additionally cover real execution failure and restoration.

## Local validation

Native checks on the experiment checkout:

```sh
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/agave-storage-independent-replay/target
export CFLAGS=-fno-lto
export CXXFLAGS='-fno-lto -include sys/types.h -include cstdlib -include iterator'
export AR=/opt/homebrew/opt/llvm/bin/llvm-ar
export RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib
cargo test -p solana-unified-scheduler-pool -p solana-unified-scheduler-logic --locked --features agave-unstable-api --lib --tests -- --test-threads=2 --nocapture
cargo test -p solana-runtime --locked --lib --features agave-unstable-api installed_scheduler_pool -- --test-threads=2
cargo clippy -p solana-unified-scheduler-pool --locked --all-targets --features agave-unstable-api -- -D warnings
cargo clippy -p solana-unified-scheduler-logic --locked --lib --features agave-unstable-api -- -D warnings
cargo check -p solana-unified-scheduler-pool --locked --lib --no-default-features --features agave-unstable-api
```

Results: 44 logic unit tests, 11 logic external tests, 29 pool unit tests, seven
session external tests, one heap test, and six runtime attachment tests passed.
Pool all-target Clippy and logic library Clippy passed. A broader logic all-target
Clippy invocation encountered a preexisting `default_trait_access` lint in
`tests/fifo_capacity.rs`; that unrelated test was not changed. Formatting passed
for changed native source; stable rustfmt reports the existing nightly-option
warnings. An unrelated formatter-only change in `runtime/tests/runtime_exports.rs`
was reverted before publication.

BM validation uses the coherent published Cargo pin, without path overrides:

```sh
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay/target
cargo check -p bm-replay --lib
cargo clippy -p bm-replay --locked --all-targets -- -D warnings
make gate
cargo test -p bm-replay --locked --release --lib native_session_matched_input_benchmark -- --ignored --nocapture --test-threads=1
```

The local gate passed: **462 replay tests**, four manual ignores (including the
new benchmark), **101 shred tests**, **nine provenance tests**, workspace checks,
Clippy, tests, release build and profiling selftests. Provenance checks enforce
both exact source blobs and production delegation to the shared engine/attachment.

The benchmark compares the test-only legacy coordinator with native sessions on
the same 64-transfer input, 16 payer dependency chains and retained parent. It
alternates ordering, discards four warmup samples, uses one/four handlers, and
asserts identical bank hashes. It prints execution and total replay wall times.
It is a small synthetic workload, not a live throughput or catch-up claim.

Intermediate failures were investigated and corrected: native test account setup,
a lease fixture's guessed checkpoint slot, missing coordinate warning emission,
and tests requiring Rayon-specific worker identity or forbidding an independent
task before native completion arbitration. Pressure fixtures now reserve the
actual adapter envelope and observe native result delivery. Development-only
Cargo path overrides produced dependency-graph warnings and did not propagate to
Clippy; final validation replaced them with the coherent published revision.

## D1 authorization and remaining acceptance

The operator approved D1 inspection, isolated worktrees under `/home/bm`, native
tests, BM `make gate`, synthetic benchmarks and logs in tmux, under the same
operational rules as P1. Preflight found `/home/bm/prototype` clean at `d0a50b0`,
with live PID 3426415 in tmux `84:1.1`; executable and on-disk SHA-256 matched
`4ac0a06ec345f7738f2b614e925f6b6c66ccf8582dfb8e04e4e289f7d88ea459`.
The operator separately approved stopping that run from its unchanged checkout
once local validation was ready, requiring clean checkpoint verification before
tests. Reinspect before stopping and halt on changed identity or failed checkpoint.
Historical D1 stores remain closed. No restart/reuse or live trial is included.

D1 gates and benchmark results are pending at this report's local-validation
boundary. Full independent replay parity, RA-1, RA-2/RA-4 input/verification
integration, sustained pressure and live performance acceptance remain separate
from these implemented scheduler/session slices. Account optimization remains
RA-G/RA-5 gated.
