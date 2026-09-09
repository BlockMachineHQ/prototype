# Native Transaction Scheduling

## Identity and Scope

Operator-approved local continuation on 2026-09-09. No host, running executable,
store reuse or original-worktree operations occurred.

- bm base: `1fd1de953415a23e41b85556adc54852d222874e`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested integration and has the above base as its parent.
- Agave base: `fb561e6d0bebee926f49593dd8c0fee9f392092c`.
- Published Agave: `f03c7c3521c2fea0ca44507739ad7b1bf0afd374`, branch
  `bm-4.2.1-runtime-exports`.

## Native API and Admission Correction

The existing public Task, SchedulingStateMachine and UsageQueue APIs accept bm's
actual RuntimeTransaction<SanitizedTransaction>. No generic entry task, full pool
or validator service is imported. The fork adds UsageQueue::new_fifo(capacity);
native new(FifoQueueing) still delegates with 128 and Priority behavior is
unchanged. bm chooses zero initial blocked capacity so every slot/address does
not eagerly allocate 128 cells. This is initial capacity, not a length bound;
queues still grow under the ordinary native algorithm.

Source inspection corrected an earlier audit assumption: at this exact pin,
AccountLocks checks all batch transactions against preexisting locks before
installing any batch locks. Relaxed intra-entry W/W and W/R are unconditional;
the old feature remains in the feature catalogue, not this execution path.
bm's feature-off SelfConflict rejection is removed. This is a correctness
alignment with the pin, not preservation of historical pre-SIMD-83 behavior.
Public native AccountLocks and bm admission are tested in both feature states.

Original entry boundaries remain until duplicate-message and full resolved-key
validation finish, before any worker dispatch. Duplicate hashes still reject
before charging the first copy. Only then are transactions flattened in ledger
order. Raw Entry objects, including ticks and signatures, remain the verification
input; singleton task entries are not substituted into PoH. Whole-slot ALT
sanitation remains unchanged and is not declared native incremental-input parity.

## Ownership, Scheduling and Failure

Each slot starts a fresh scoped coordinator. Native unsafe token initialization
occurs exactly once on that thread, with Some(handler_width.max(1)) and None for
the unique-active cap. The latter avoids native silent dropping/hash deduplication,
which is unsuitable for block replay. State and same-pubkey queue identity remain
coordinator-local; no new Send/Sync implementation or copied UnsafeCell logic.

Native tasks carry one sanitized transaction. Workers borrow it without consuming
its lock contexts, execute/check/load/collect/commit all effects, and return the
same task. The coordinator deschedules only after completion, then dispatches
dependents. Status, payer/nonce, stake and program updates precede lock release.
Dense task IDs keep vote results in ledger order rather than completion order.

The first observed failure stops dispatch. Queued work can return cancelled;
already-running independent work may complete privately. Dispatch senders are
owned inside the worker scope, so error/unwind disconnects idle workers before
join. Returned tasks are descheduled exactly once; saved handles survive an
unexpected coordinator unwind. Native buffered state is cleared only after
worker join and no running tasks. Shared faults/panics still dominate candidate
invalidity and pressure. Driver restoration and compiled-payload lease release
remain after workers/coordinator have finished. A rejected original entry can
have earlier singleton commits inside private state; the entire candidate, not
each original entry, is rolled back on an execution-time outer failure.

Metadata is reserved before native task creation under the existing retained
budget. The estimate covers native baseline ready-queue capacity, channel/task
slack, per-request contexts, queue growth and map overhead. Async transaction-DAG
data owns a separate charge until consumed or dropped. This is a conservative
accounting model, not exact allocator, transaction-payload or thread-stack/RSS
measurement. Zero initial queue capacity is not zero memory use. The extra
coordinator spawn/join and native buffering/cleanup are included in execution
wall timing, not treated as free.

## Diagnostics and Metrics

TransactionPosition separates slot-global task ID, raw entry index (including
ticks) and within-entry transaction index. It is diagnostic-only; native result
indices and successful_tx_indices remain singleton-slice-local. Execution/commit
failure WARN events and ALT warnings include all three coordinates explicitly.
The caller's tracing dispatcher propagates into the coordinator and handlers.
The INFO-only capture test checks actual WARN output at task 4, raw entry 2,
transaction 1, rather than relying on the disabled DEBUG span.

New metric series distinguish transaction data from historical entry data:

- `bm_replay_transaction_locks_ns_total`
- `bm_replay_transaction_critical_path_dag_ns_total`
- `bm_replay_transaction_dag_calc_ns_total`

The repository dashboard queries and legends use these names. No live Grafana
deployment was performed. Existing generic execution-batch/group descriptions now
mean singleton SVM batches/committed transactions; raw entry counts retain their
meaning. Old entry-granularity and new transaction-granularity DAG series are not
interchangeable. The new DAG is SVM-weighted account-conflict work, excluding
commit, scheduler and verification work: not a complete wall critical path.
Serving remains rooted net per-slot updates, not per-transaction publication.

## Regression Evidence

- Six old FIFO tests now exercise native logic; five additional scheduler tests
  cover session reuse/width changes, cancellation/cleanup and queue ordering.
- A ten-transaction real-SVM fixture puts independent A/B transactions in one
  entry and holds B before completion. A-dependent work completes after A's
  commit while B is still held, proving removal of the old entry-wide barrier.
  Widths 1/2 agree on accounts, status projections, capitalization and bank hash,
  including FeesOnly and instruction failures.
- Ten real vote transactions complete in reverse handler order while harvested
  votes remain in ledger order. Shared-payer and nonce comparisons also pass.
- Admission negatives retain zero dispatch/effects. A signature-negative fixture
  corrupts the signature then regenerates the original PoH chain, verifies that
  chain and requires the signature-specific rejection. A separate corruption
  requires the PoH-specific error.
- Same-entry real-ELF upgrade and funding of a valid cached stake account visibly
  mutate private accounts/program/stake cache before a later missing-payer outer
  failure. At widths 1/2, rollback restores accounts, capitalization, statuses,
  canonical cache and original parent program identity; a subsequent sibling runs.
  This tests stake-account balance/cache mutation, not a delegation transition.
- Existing panic/cooperative-loader, shared-error/pressure precedence, metadata
  refusal, root-quota/runway, compiled discovery and sibling fixtures pass.

Serial and parallel comparisons use the new singleton path, not independent
native Bank execution. Concurrency fixtures prove ordering/progress properties,
not sustained throughput. OS spawn/channel failures have source-reviewed cleanup
but no dedicated injected production-path tests. Internal native-invariant panic,
allocation abort and process termination are not recoverable-session guarantees.

## Validation and Failures

Native scoped validation ran:

```sh
cargo test -p solana-unified-scheduler-logic --locked --features agave-unstable-api
cargo check -p solana-unified-scheduler-logic --locked --features agave-unstable-api --lib
```

47 tests passed (44 unit, three external capacity cases 0/1/128), with native
default capacity/variant checks. An Apple linker LLVM-summary incompatibility
required invocation-only CFLAGS=-fno-lto and CXXFLAGS=-fno-lto for the successful
tests. Normal checks and scoped formatting passed. Two initial test-API errors
were corrected. Stable rustfmt could not enforce existing nightly-only options.
Full native pool/core tests were not run for this unchanged-default API addition.

Focused bm commands included:

```sh
cargo test -p bm-replay transaction_failure_warns_at_info --lib
cargo test -p bm-replay native_transaction_dataflow --lib
cargo test -p bm-replay same_entry_program_and_stake --lib
cargo test -p bm-replay retained_svm_program_upgrade_close --lib
make gate
git diff --check
```

The initial integrated implementation passed 811 tests. Review found missing
INFO-visible coordinates and stale dashboard legends, and identified weak
signature-only and same-entry cache rollback fixtures. These were corrected.
One fixture attempted checkpoint creation during speculation; the existing guard
was preserved and the test changed to inspect frozen state. Pressure fixtures
reserve only the new required scheduler metadata before exhausting handler room.
Additional fixture corrections addressed versioned entry hashing, WritableAccount
imports and checking actual deployment_slot rather than the native flattened
tuple's reserved zero field.

The next gate stopped on existing CLI DNS resolution in
`cli::tests::snapshot_peer_and_only_combine`, at `bin/bm/src/cli.rs:54:67`:
`default entrypoint must resolve: ... failed to lookup address information:
nodename nor servname provided, or not known`. No CLI/network behavior changed.
The exact isolated test passed on retry, followed by the complete standard gate:

```sh
cargo test -p bm --bin bm --release --locked cli::tests::snapshot_peer_and_only_combine && make gate
```

Final result: formatting, locked all-target check, warnings-denied Clippy,
**813 top-level tests including 433 replay**, and locked release build passed.
The isolated CLI retry and two replay child subprocess results are excluded from
813. Source follow-up review found no remaining actionable issues and did not
rerun the tests. Final combined output is preserved at
`/Users/aniket/.local/share/opencode/tool-output/tool_087a980c5001PKCQF807Yf7rMw`;
lines 11-1107 contain the successful gate, after the isolated retry.

## Dependencies and Remaining Gates

All 75 Agave patch/lock sources select the new immutable revision. The only other
lock changes are bm-replay's production scheduler edge and test tracing-subscriber
edge, both already-locked packages. No package/version or checkpoint schema changes.
No core/pool/dev-context production dependency is introduced.

Whole-slot ALT visibility, bank-boundary shutdown, existing actual-cost error
timing, historical finalized serving, remaining recovery/bootstrap gaps, independent
runtime/incident proof and measured x86/live throughput remain open. Neither the
extra coordinator nor increased singleton SVM-call count is assumed to improve
throughput without measurement. A1 was neither inspected nor modified.
