# Native session extraction experiment — 2026-09-21

## Identity and scope

Operator direction: investigate extraction around a narrow execution/state
interface, then branch into an experiment worktree and proceed. This report covers
the first bounded native extraction and its local validation, not BM cutover.

Paired branches are named `experiment/replay-session-extraction`:

| Repository | Worktree | Base revision |
|---|---|---|
| BM | `/Users/aniket/Projects/BlockMachine/prototype-replay-session-extraction` | `3c29e8387d27d9ac5c25df1f11e713e6b71f2854` |
| Agave | `/Users/aniket/Projects/BlockMachine/agave-replay-session-extraction` | `58e65ed9f3eec5653d62207b918cb00c2da26b7f` |

Both original worktrees were clean before branching and remained clean after
validation. Agave changes are uncommitted; BM changes are this evidence and its
status/changelog handoff. No commit, publication, dependency/pin/feature change,
host contact, runtime-store operation or deployment occurred. Existing native
build artifacts in the source sibling's `target` directory were reused through
an invocation-only `CARGO_TARGET_DIR`; all compiled workspace source came from
the new Agave worktree.

## What was implemented

`unified-scheduler-pool/src/lib.rs` now parameterizes the existing `ThreadManager`
by a handler with associated opaque session context and execution services. The
existing scheduler and handler loops, priority selector ordering, result/error
accumulation, context-chain protocol, token initialization, session reuse, abort
and join paths remain single implementations.

- `ReplaySessionContext` supplies an owned/clonable context and diagnostic slot.
  Slot is explicitly not the execution identity.
- `ReplaySessionHandler` supplies associated context/services and the synchronous
  execution/commit callback using native task, result and timing types.
- `BankTaskHandler<TH>` adapts the existing native public `TaskHandler`; production
  `PooledScheduler` uses the generic engine. `DefaultTaskHandler` still calls the
  native `execute_batch` unchanged.
- The pool reference moved out of `ThreadManager` into `PooledSchedulerInner`.
  Worker count is passed independently of execution services. The scheduler
  continues retaining a services clone to preserve its prior lifetime.
- Task construction and FIFO usage-queue creation are shared methods used by
  both the native caller and the new external facade.

`unified-scheduler-pool/src/replay_session.rs` exposes an experimental active/idle
facade over that engine. It owns usage queues, submits native transactions,
finishes through native session termination, permits healthy fresh-session reuse,
and retires transaction-error sessions. It adds no scheduler loop or alternative
priority/error-selection policy. Its public documentation explicitly records the
native panic/restoration limitation described below.

This is a Bank-free *execution context* interface, not a Bank-free dependency
graph. The existing crate still depends on runtime and ledger. Its native pool,
Bank attachment, timeout/stale/resume state machine and recent-blockhash pause
integration remain in place; they were not extracted in this slice. The external
facade deliberately does not claim to implement those attachment semantics or
cumulative same-bank resume.

## Validation and evidence

Final local checks passed on macOS with Rust 1.96.1:

- All **28 existing native pool unit tests** passed, including real-Bank
  execution, failure, panic, context replacement/races, stale/resume, pause,
  recent-blockhash races and retirement.
- **Five external public-interface tests** passed without constructing Bank or
  AccountsDb:
  1. Conflicting transactions see all preceding commits, across 32 sessions at
     each of one/four handlers, including empty sessions and distinct identities
     at the same slot. Observed handler IDs stay within the original width.
  2. A handler reports cost failure after its modeled commit; dependents do not
     execute and no reusable handle is returned for the transaction error.
  3. Idle workers retain the old context; retiring them releases it.
  4. Normal active-session drop waits for a gated execution to complete.
  5. Native panic propagation can precede another handler's completion. This is
     a characterization of an integration blocker, not quiescence acceptance.
- Production-library check with no default features passed.
- All-target warnings-denied Clippy passed.
- Package formatting and `git diff --check` passed. Stable rustfmt emits the
  repository's existing warnings for nightly-only formatting options.

Commands from the Agave experiment worktree:

```sh
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/agave-storage-independent-replay/target
export CFLAGS=-fno-lto
export CXXFLAGS='-fno-lto -include sys/types.h -include cstdlib -include iterator'
export AR=/opt/homebrew/opt/llvm/bin/llvm-ar
export RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib
cargo fmt -p solana-unified-scheduler-pool -- --check
cargo test -p solana-unified-scheduler-pool --locked --features agave-unstable-api --lib --test replay_session_exports -- --test-threads=2
cargo clippy -p solana-unified-scheduler-pool --locked --all-targets --features agave-unstable-api -- -D warnings
cargo check -p solana-unified-scheduler-pool --locked --lib --no-default-features --features agave-unstable-api
git diff --check
```

Intermediate failures were corrected: formatting deltas, the test helper's
unchecked amount increment flagged by Clippy, and a diagnostic catch boundary
that initially excluded destruction of a returned idle handle. The latter exposed
the successful-result/panic race below; the corrected fixture catches both native
completion and retirement and still demonstrates lack of full quiescence.

These checks establish production reuse and bounded context/lifecycle behavior.
The cost fixture is a model handler, not proof that BM's real cost timing is
correct. No independent full native/BM state/hash differential, standalone
two-priority-path adversarial fixture, allocator/resource-pressure validation,
Linux/live gate, BM `make gate`, or performance comparison was run. BM runtime
code and its dependency identity were not modified.

## New finding: native panic propagation is not a restoration barrier

The unchanged `ThreadManager::ensure_join_threads` takes the scheduler join
handle, then joins handlers in order. Its helper immediately panics on the first
failed join. Unwinding drops remaining join handles instead of waiting for them.
`ThreadManager::drop` also intentionally skips shutdown while already panicking.

The deterministic external diagnostic starts two independent tasks, gates both
handlers, panics handler 00 and keeps handler 01 inside execution. A caller catches
the propagated panic while handler 01 is still gated. The fixture releases the
second handler afterward; it does not leave deliberately blocked work behind.

There is a related completion race. The scheduler's handler-panic arm exits its
loop without converting the accumulator into a transaction error, sends the
accumulator as-is, then disconnects input. If the session's close message was
accepted before disconnection, completion can observe `Ok` before a subsequent
retirement/join surfaces the panic. Returning an idle candidate alone is therefore
not evidence of an absence of fatal worker failure.

This does not establish a native valid-bank state corruption incident. It does
establish that BM cannot turn a caught native panic into branch restoration or
successful freeze/checkpoint merely by using this completion API. The extraction
preserves native behavior rather than silently changing failure semantics. A
supervision/quiescence contract must be resolved before production BM adoption.

## BM ownership assessment

The relevant live ownership path is:

```text
spawn_feed owns ReplayDriver
  -> run borrows &mut ReplayDriver
     -> ObserverRootWriter::enable holds a lifetime-bound borrow
        -> retained replay installs serial branch workspace
           -> scoped execution borrows driver and SlotExecEnv
        -> branch workspace is restored
```

Native reusable workers require owned `'static` contexts. Wrapping the existing
driver in `Arc` addresses lifetime only; it does not bind branch identity or
preserve the current root-writer authority acquisition contract. The generic
engine itself needs no account lookup/storage API, so no account-layout redesign
has been shown necessary.

The next lease design must preserve the current serial account representation
and exclusive writer authority while providing:

- exact bank/attempt-bound environment and evidence ownership;
- a completion/revocation boundary before workspace replacement;
- no entry into execution after that boundary, including queued work following
  a fault;
- completion of all in-flight state access before restoration;
- existing cooperative program-cache panic notification, so waiting on completion
  cannot strand another loader;
- charges attached to contexts and queues through idle and retirement lifetimes.

This is a design requirement, not an implemented or proven lease. A process-local
global driver pointer, leaked reference or lifetime erasure would not resolve it.
Any proposal that actually needs account-layer redesign remains separately gated.

## Remaining work and interpretation

The experiment supports the extraction hypothesis: the actual production worker
loops run with non-Bank contexts after a narrow genericization. It does not replace
BM's scheduler or remove any current production BM orchestration yet.

Before cutover: resolve lease/supervision, share the runtime attachment lifecycle,
correct BM's real post-commit cost result, account for native queue/cache/context
ownership and prove pressure progress, then replace the BM coordinator and its
dispatch/completion path. Native priority must be integrated on both boundaries
before removing BM's width cap. RA-4 verification and cumulative input integration
remain separate follow-ons.

No throughput or memory improvement is claimed. Reuse avoids recreating workers
in the fixture, but no timed SVM or matched-input benchmark was performed.

## Uncommitted native source identity

SHA-256 digests of the final validated files:

| File under Agave worktree | SHA-256 |
|---|---|
| `unified-scheduler-pool/src/lib.rs` | `37e761e719f264fe35be0b68bf8ce2fc777320dd1b9b4247d2548474012f98e0` |
| `unified-scheduler-pool/src/replay_session.rs` | `6512567af58e6815b14b6064ee9c44a60f941908ab619aaf9587d6f9c2340f3a` |
| `unified-scheduler-pool/tests/replay_session_exports.rs` | `90d3b9b9456ec5a118537a42402d3003c659b05ba03ab6ac76af01bc2f3b794e` |

Active order, authorization and next action are owned by [STATUS](../../STATUS.md).
