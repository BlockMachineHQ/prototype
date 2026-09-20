# RA-2 owned batch preparation — 2026-09-20

## Identity and scope

Operator selected implementation of the orchestration plan. This bounded slice
implements owned batch sanitation, exact failure evidence and preparation-expansion
reservations. Starting BM was clean at `685e8cc66f60fbaafa0e315c5dc4df42877ce054` on
`bm-replay-root-cost-experiment`; changes described here remain uncommitted.
Cargo and the clean sibling Agave checkout agree on
`de2305da6e56195a65a9c2491d07552c413088a2`. No pin, version or declared-feature change.
No host inspection, publication, deployment or runtime-store operation occurred.

Git showed that RA-4A was already committed at the starting BM revision, whereas
the prior status/changelog handoff described it as uncommitted. Current status
was corrected; this does not establish RA-4A deployment.

## Source comparison and implementation

At the pin, `ledger/src/blockstore_processor.rs::confirm_slot_entries` owns a
batch, derives PoH data before consuming entries, and calls the production
`entry::validate_and_hash_transactions`. That API delegates to the indexed shared
implementation. The shared function switches to parallel entry sanitation at 200
transactions per batch, preserving native collection/error selection. Its inner
entry function can reject malformed signer metadata before calling BM's callback.

BM previously cloned transactions through a one-entry sanitation call, so the
parallel threshold applied to each entry rather than the actual completed batch.

Changes:

- `CompletedSlotEntries::into_parts` transfers the validated snapshot's identity,
  generation, entries and original range metadata without cloning payloads.
- `feed::replay_slot` moves entries batch-by-batch through
  `sanitize_owned_batch`, retaining real raw-entry offsets, tick positions and
  transaction positions for execution/evidence. Harness input remains a single
  synthetic batch without fabricated shred coordinates.
- Shared indexed native sanitation owns threshold, ordering and selected errors.
  Per-transaction ALT loaders receive the absolute raw-entry coordinate.
- A temporary per-batch serialized transaction buffer preserves exact input after
  ownership transfer, including failures before the native callback. Ordinary
  error capture happens after native result selection, not from callback visitation
  order. Callback panics record their input and resume unwinding.
- Native `entries_to_verification_data` is captured before sanitation consumes
  raw transactions. Existing whole-slot scoped verification consumes those compact
  inputs via `verify_entries_cpu_in_pool`, the same implementation used by
  `EntrySlice::verify`. The production entry clone path is removed; single-entry
  and raw verification wrappers are test-only adapters.
- Pure complete-slot tick validation is computed while raw input exists, but its
  result is propagated at the existing verification boundary. This preserves the
  intermediate error propagation contract; native early per-batch verification
  orchestration is still an explicit RA-4 blocker.

## Ownership and limits

A conservative whole-slot preparation charge is acquired before slot mutation or
preparation expansion. It covers the new evidence/PoH buffers, signature/message
copies, native sanitation collection intermediates, loaded-address expansion and
preparation metadata. The calculation is source-coupled to the pinned native
representation; it is an allowance, not an exact allocator/RSS census.

The charge survives execution and verification. A selected `FatalTxCapture`
shares it so diagnostic retention cannot refund bytes before its payload dies.
Speculative restoration drops the rejected capture after diagnostic emission;
canonical terminal evidence keeps the shared charge. The charge contains no
sender/store ownership. Existing scheduler/DAG reservations remain independent.

This does **not** reserve the decoder's raw allocation before decoding. Raw-input
ownership, measured peak-allocation sufficiency, adversarial size/capacity coverage,
and sustained pressure/progress acceptance remain open. Retaining the whole-slot
allowance until completion (or final diagnostic release) is conservative and may
reduce available headroom. Exact byte accounting needs measurement before closure.

Serialization adds successful-path work while removing structured transaction
clones. No speedup or net-memory reduction is claimed. Tick computation and PoH
data construction move from the verification worker into preparation, so old
verification-stage timers are not directly comparable: the tick-labelled worker
scope now propagates an already-computed result. Total replay wall and preparation
must be measured together. No matched-input performance experiment was run.

## Validation

Commands run successfully on the local macOS workspace:

```sh
cargo check -p bm-replay --locked --lib
cargo fmt --all
cargo test -p bm-replay --locked --lib owned_batch_preparation
cargo test -p bm-replay --locked --lib native_transaction_dataflow_prioritizes_unblocked_chain_with_real_svm_backlog
cargo test -p bm-replay --locked --lib alt_resolution_failure
cargo test -p bm-replay --locked --lib non_alt_sanitize_failures
cargo test -p bm-replay --locked --lib verification_wall_metrics
cargo test -p bm-replay --locked --lib fatal_evidence
cargo test -p bm-replay --locked --lib retained_transaction_rejection_matches_pinned_block_verification
cargo test -p bm-replay --locked --lib rejected_alt_sanitation_preserves_exact_transaction_evidence
make gate
git diff --check
```

New fixtures cover:

- 0/1/199/200/201 transactions over mixed tick/transaction entries, comparing
  results against the native unindexed production entry API, signatures, ordering
  and owned PoH validity. Both sides use the existing BM transaction constructor;
  this is native entry-API integration coverage, **not independent full-Bank
  sanitation/execution parity**.
- Serial and parallel malformed-input selection, with exact evidence bytes and
  nonzero absolute entry offsets after raw input has moved.
- Exhausted retained capacity refusing production replay before slot mutation.
- Successful preparation ownership/refund, diagnostic reservation lifetime and
  exact refund after retained ALT rejection/restoration.

The existing real-SVM multi-range/head-sharing integration and ALT/pre-callback
evidence checks also pass. Provenance now checks production owned sanitation and
native PoH delegation in addition to the existing native source identity checks.

Final full gate passed formatting, workspace all-target check, warnings-denied
Clippy, release workspace tests, release build and both profiling selftests:
**455 replay tests passed, three existing manual ignores; 101 shred tests passed;
seven source-provenance tests passed.**

Intermediate failures were corrected:

1. Removing the production `EntrySlice` import initially broke two existing test
   trait calls; restored the import under `cfg(test)`.
2. After the first successful gate, ownership review identified diagnostic capture
   lifetime beyond preparation. Attaching its charge exposed an existing exact
   diagnostic-format assertion: derived Debug now included changing budget state.
   A custom Debug implementation preserves the previous evidence fields and omits
   allocator bookkeeping. The assertion was retained, a refund assertion added,
   and the focused test plus complete final gate passed.

No native fork code changed, so native standalone processor tests were not rerun.
Linux/live, matched-input performance, full-Bank independent parity, actual peak
allocations and sustained pressure gates are unrun. RA-1 root authority, front-loaded
admission, RA-3 priority/cost/session lifecycle and RA-4 cumulative async orchestration
remain open. Active sequence and next action are owned by [STATUS](../../STATUS.md).
