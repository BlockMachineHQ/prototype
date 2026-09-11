# Storage-independent replay: shared selection and persistent workers

## Scope and identity

Operator authorized coordinated BM/Agave implementation with subagents, then
publication of both task branches after validation. AccountsDb/native Bank
adoption was explicitly excluded: BM's low-memory account store is a product
requirement. This is the first bounded implementation slice, not a replacement
replay engine or a throughput acceptance claim.

- BM base: `1659429010225568893b0cca29c88ababac0ddfe`.
- Agave base: `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`.
- Published Agave revision: `39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`.
- Both task branches: `bm-storage-independent-replay`.
- BM worktree: `/Users/aniket/Projects/BlockMachine/prototype-storage-independent-replay`.
- Agave worktree: `/Users/aniket/Projects/BlockMachine/agave-storage-independent-replay`.

At operator request, uncommitted changes were transferred to these dedicated
worktrees and verified against the transfer stashes before those stashes were
removed. Original BM and Agave checkouts were restored respectively to
`0.1-replay-perf-catchup` and `bm-4.2.1-runtime-exports`. An already-existing clean
temporary checkout of the catch-up branch was preserved. No remote process,
store, host configuration, or service was changed by this implementation task.

## Implemented ownership boundary

### Shared native runnable selection

Agave's `SchedulingStateMachine::schedule_next_task(next_input)` now owns:

1. Checking the configured running-task width before consuming input.
2. Selecting already-unblocked work before new input.
3. Lazily admitting caller-provided input in order until a task runs or input
   is exhausted.

It uses existing queues and state, adding no field, queue, allocation, or
storage dependency. Native active-cap and duplicate-dropping policies remain
part of the existing state machine. BM explicitly initializes with no active
cap, preserving replay's no-drop/no-dedup contract.

The Agave native scheduler pool uses the same operation. Its biased channel
selector and primary/auxiliary dispatch lanes retain their existing ordering.
The new-message callback supplies only the already-selected message; it does
not poll ahead through control/completion events. An assertion checks that
this selected input was consumed, preventing a silent discard if the native
selector/capacity invariants change later.

BM `lib/replay/src/scheduler.rs` supplies lazy ledger-ordered transactions and
its budgeted per-slot usage queues to the native operation. It removes the
duplicated width field and local selection loop. BM retains exact dispatched
task handles until execution and commit finish, then deschedules once. Native
buffered ownership is cleared only after all handlers join.

This preserves the base revision's unblocked-first admission policy; it is
shared implementation of that policy, not a new scheduling-policy speedup.

### Persistent execution handlers

BM already constructed a feed-lifetime `bmReplayExec` Rayon pool, but transaction
handlers used newly spawned `bmReplayFlow` OS threads per slot; the persistent
pool was used later for finalization work.

`execute_slot_dataflow` now borrows that existing pool and uses
`ThreadPool::in_place_scope`. The coordinator remains on its dedicated scoped
OS thread, outside the execution pool, including at width one. Dispatch width
must be positive and no larger than the supplied pool's actual width. Production
creates the pool at the execution width; test fixtures now provide adequate
execution pools explicitly.

The bounded number of handler receive loops executes and commits before
completion notification. Cancellation, first-observed transaction error,
post-drain error precedence, cooperative-loader panic wakeups, verification
join, ledger-order vote reduction and candidate restoration remain in their
existing order. The job sender disconnects before scope join on success,
failure, or unwind. Tracing and SVM timing guards remain handler-session-scoped.

Native VM scratch allocations can now survive between slots on the persistent
workers. These are reusable native buffers, not shared mutable program-cache
indices or retained candidate account contexts. Memory budgets were not raised;
no RSS reduction is established by the thread-lifetime change.

## Storage and dependency contract

BM continues to own its account callback, scratch/frozen ancestry, overlay,
read cache, single-version account store, root writer and clean-only checkpoint
contract. The implementation does not adopt AccountsDb or Bank as the runtime
account owner, add a native scheduler-pool dependency to BM, or change compiled
program cache identity/retention policy.

All 75 Agave manifest patches and lockfile source entries move coherently to
the published revision. Cargo.lock changes are exactly 75 source substitutions;
package versions, dependency lists and checksums remain unchanged. Agave packages
remain 4.2.1. Host-filtered metadata selects 73 packages at that one revision.

`lib/parity/SOURCE_MANIFEST.txt` records the new revision and shared logic,
native pool caller, and contract-test blob hashes. Current-reference source
comments now point to Cargo/source-manifest ownership rather than stale pin
literals. Historical reports retain their original revisions.

## Regression coverage

### Agave

Eight new logic cases cover saturated/zero width without input consumption,
unblocked dependency-chain priority, FIFO reader/writer admission, repeated
session cleanup and weak-owner release, and active-cap/duplicate dropping over
FIFO and priority queues. Existing native pool tests exercise context changes,
abort, panic, session ending and blockhash races.

### BM

- Existing 13 scheduler tests exercise the imported operation, including
  ledger ordering, capacity, no silent deduplication, unadmitted input release
  and coordinator-unwind cleanup.
- `persistent_execution_workers_reuse_and_quiesce_after_rejection` checks
  widths one/two, persistent thread identities, success/rejection/success,
  no active handler after return, restored checkpoints, equal successful
  hashes/statuses, invalid-width refusal and worker exit at pool teardown.
- The real-SBF program/stake rollback fixture now uses the same execution pool
  across success, recoverable outer rejection and identical success at widths
  one/two. SBF precedes a transfer whose account result is checked; equal hashes
  alone cannot mask two identically failed executions. It verifies canonical
  and parent restoration, compiled-program identity, accounts, statuses and
  capitalization. Width one guarantees worker-local scratch reuse.
- These two tests have 20-second subprocess bounds. Existing cooperative-loader
  panic tests retain their 10-second subprocess bounds and pass.

SBF coverage uses the existing no-op ELF; it is not exhaustive heap/stack/CPI
testing. Independent source review found no blocking scheduling, drain,
same-slot isolation, TLS or dependency-provenance issues.

## Validation and failures

Local platform: macOS/aarch64. No Linux JIT or live performance validation was
performed in this implementation task.

### Native Agave

From the Agave task worktree:

```sh
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto \
  AR=/opt/homebrew/opt/llvm/bin/llvm-ar \
  RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib \
  cargo test --locked \
  -p solana-unified-scheduler-logic -p solana-unified-scheduler-pool \
  --features agave-unstable-api,dev-context-only-utils -- --test-threads=1
```

Result: 55 logic tests (44 unit, 3 prior integration, 8 new) and 28 pool tests
passed. Targeted `rustfmt --edition 2024 --check` and `git diff --check` passed.
The environment overrides address the local Apple linker/LTO mismatch observed
by the implementing agent; they are invocation-only and not committed config.
An initial formatting check incorrectly forced edition2021 and failed; the
correct edition2024 check passed without unrelated formatting changes.

The new worktree's first dependency compilation exceeded a 120-second command
bound. A retry completed compilation, but the parallel suite reached a
600-second bound in `test_scheduler_active_after_stale`. The exact test then
passed once via Cargo and 30/30 sequential binary repeats; a contention probe
with 16 concurrent test processes reproduced 14 bounded timeouts. Traces showed
the cleaner emitted `TimeoutListenerTriggered(1)` before the harness's required
`TimeoutListenerTriggered(0)`, blocking the checkpoint sequence. Its 1ms expiry,
cleaner and test checkpoint code are unchanged from the base. No baseline binary
comparison was run; this is source/trace evidence for a pre-existing harness
race, not proof from a controlled before/after execution. The final serial suite
passed all tests. The parallel-harness limitation remains recorded.

### Integrated BM

From the BM task worktree:

```sh
ulimit -n 65536
cargo test -p bm-replay --release --locked scheduler::tests
cargo test -p bm-replay --release --locked persistent_execution_workers_reuse_and_quiesce_after_rejection
cargo test -p bm-replay --release --locked same_entry_program_and_stake_commits_roll_back_on_outer_failure
cargo test -p bm-parity --test source_provenance --release --locked
make gate
```

Focused tests and all five provenance tests passed on the new Git pin. The
final full gate passed formatting, workspace check, all-target clippy, release
workspace tests and release workspace build. Replay: **465 passed, 3 ignored**.
Snapshot: **57 unit + 16 integration passed**. Existing ignored manual replay
experiments remain ignored.

During initial worker-fixture development, undersized test pools and a comparison
of different block identities failed; those fixture errors were corrected before
the passing old-pin replay run and integrated-pin gate.

The first integrated gate passed replay but failed two snapshot tests with a
local fixture 404/missing-incremental result. An isolated repetition reproduced
the 404. The test-only `serving_server` parsed a single TCP read as a complete
request, and accepted sockets could inherit nonblocking behavior on macOS.
The helper now explicitly uses blocking accepted sockets and reads complete
headers within 2KiB and a two-second total deadline before routing. Malformed,
overlong, EOF-truncated and stalled requests close that connection without
terminating the server. Two regressions cover fragmentation and continued
service after rejection. One intermediate regression exposed the socket mode
issue before the final fix. Production snapshot code was not changed. Request
bytes from the original gate failures were not captured, so exact attribution
to either fixture defect is not independently established.

## Result and remaining limits

The change establishes shared native selection, persistent transaction-worker
reuse and preserved tested output/cleanup behavior within BM's existing account
storage architecture. It removes per-slot execution-handler thread creation;
the dedicated coordinator and verification-launch thread remain per-slot.
It does not implement a native persistent coordinator, global mutable program
cache sharing, or storage-independent native entry-verification orchestration.

There is no measured throughput, JIT-count, RSS or sustained-root improvement
for this slice. The >=3.333 processed-slots/s acceptance target and low-memory
performance validation remain open.
