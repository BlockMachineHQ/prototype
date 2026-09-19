# RA-2 indexed sanitation: audit and first implementation slice

## Identity and scope

Operator selected RA-2 implementation while RA-1 lands separately, and explicitly
authorized publication of the validated shared Agave extraction and BM pin/lock
update. BM base: `a4fc71a45fcb25fd6f42652cc9aecba40bafecb8` on
`bm-replay-root-cost-experiment`; BM changes remain uncommitted for review.

Agave base: `39fe69b77c82bd80b86a34ca5ad49ba2eaeedf72`. Published extraction:
[`c39d0733c7dcb8bb4802f1dedef515177d6c54d7`](https://github.com/BlockMachineHQ/agave/commit/c39d0733c7dcb8bb4802f1dedef515177d6c54d7),
branch `bm-storage-independent-replay`. Only `entry/src/entry.rs` changed upstream.
All 75 BM Agave patches and resolved source identities advance together; package
versions, other dependencies and declared features are unchanged. Source-manifest
hashes cover the shared implementation, production caller and SDK constructor.

This slice fixes evidence attribution and removes duplicated constructor glue.
It does not close RA-2 or establish a replay performance improvement.

## Source findings

Compared production callers and tests at the above bases:

| Finding | Source and consequence |
|---|---|
| One-entry sanitation defeats cross-entry parallelism | BM `feed::replay_slot` calls `sanitize_entry` serially. Native `entry::validate_and_hash_transactions` uses a 200-transaction threshold over the supplied batch and parallelizes entries, not transactions within an entry. |
| Completed entry-batch boundaries are discarded | BM `ShredWindow::peek_slot_version` decodes `data_complete` ranges then extends one entry vector. Agave `blockstore_processor::confirm_slot` calls `confirm_slot_entries` for each completed `EntryBatch`, with cumulative progress and finality. |
| Admission is too early | BM checks every entry before any dispatch. Native `queue_batches_with_lock_retry` processes/submits previously accumulated batches before retrying an entry that failed locking. Submission can surface earlier execution errors. |
| Evidence misses pre-callback errors | Native checks signer count before invoking the caller. BM previously recorded only callback errors and inferred transaction position from callback count. |
| Constructor logic is duplicated | Native `RuntimeTransaction::try_create` already owns instruction limits, static metadata, address loading and reserved-key handling. Bank-level version/size/hash checks remain a narrow BM adapter. |
| Incremental intake needs an identity/lifetime contract | BM receives `CompletedSlotVersion`, including terminal LAST-shred block ID, and executes a scoped completed candidate. Partial candidates cannot invent that ID or use the window tag as its substitute. |

The current ALT loader reads scratch first, but whole-slot sanitation precedes
execution, preventing later preparation from observing earlier execution effects
in the same slot. Native scheduler submission is asynchronous: an entry-batch
boundary is not a mandatory wait for all earlier transactions. This finding does
not attribute the historical STRAND incident.

At this pin native `AccountLocks` checks all batch keys against preexisting locks
before installing batch locks. Legal intra-entry W/W and W/R conflicts must remain
legal. Duplicate message hashes and duplicate resolved keys still reject.

Adjacent boundaries: BM starts tick/PoH/signature verification after preparation
(RA-4), and actual-cost overflow is accumulated before commit and rejected after
slot finalization rather than propagated at the native post-commit check (RA-3).
Retained replay does reject overcost candidates; old evidence-only comments must
not be mistaken for its present production behavior.

## Implemented

### Shared native coordinates and selected error

`validate_and_hash_transactions_with_indexes` carries batch-local raw entry and
within-entry transaction indexes through native serial/parallel traversal. Tick
entries retain their indexes. `EntryTransactionError` carries the error selected
by native result collection and its coordinates, including pre-callback failures.
The existing production API delegates to it and strips coordinates from the
returned error, retaining its public contract. The parallel threshold, transaction
order within entries, output order, signature collection and parallel error
reduction are preserved. No lowest-failing-entry guarantee is introduced.

### BM integration

- Replaced the callback-count atomic with native coordinates.
- Capture ordinary failures after native collection selects the returned error;
  callback panic still records its exact input and resumes unwinding.
- Added within-entry transaction index to diagnostic captures and fatal artifacts.
- Reused native `RuntimeTransaction::try_create`; removed the static intermediate
  alias and local instruction-account-limit implementation. Retained Bank's
  version, serialized-size and pre-hash instruction-count checks in source order.
- Moved the native output transaction vector directly out of the single returned
  entry instead of allocating another vector and extending it.
- Decoded stored fatal transaction bytes with wincode, matching their encoder,
  so static-key evidence probes use the correct codec.

The raw entry clone still exists: the borrowed original currently supplies PoH
verification and error evidence. Removing it requires an owned-batch/evidence
lifetime design, not serializing every healthy transaction or losing exact bytes.
The new native seam does not itself change BM's current one-entry call granularity.

## Validation

Native checkout commands:

```sh
cargo test -p solana-entry --locked --features agave-unstable-api --lib
CFLAGS=-fno-lto CXXFLAGS=-fno-lto cargo test -p solana-entry --locked --features agave-unstable-api --lib
cargo check -p solana-entry --locked --features agave-unstable-api --lib
```

The first test invocation hit the local Apple linker LLVM-summary-version crash.
Invocation-only C/C++ no-LTO flags resolved it; all **28 native entry tests passed**.
Production library check passed. No manifest/build policy was changed for this.
Three new tests cover 199/200/201 transactions with entry widths 1/7/all, interleaved
ticks, coordinates, ordered transaction/signature output, actual signature checks,
pre-callback rejection, and competing parallel callback errors whose selected
coordinates must identify the selected error. The indexed and legacy APIs share
code; their comparison is an API-contract regression, not independent full-Bank
replay parity. Native ledger/core test suites were not run.

BM commands:

```sh
cargo check -p bm-replay --lib
cargo test -p bm-replay --locked --lib sanitize
cargo test -p bm-replay --locked --lib alt_resolution_failure
cargo test -p bm-replay --locked --lib fatal_evidence
cargo test -p bm-replay --locked --lib packet_sized_legacy_and_v0_remain_supported
make gate
```

The first check intentionally refreshed Cargo.lock after the authorized pin update;
its diff contains only the 75 source-identity replacements. Subsequent checks are
locked. Focused tests passed. Final `make gate` passed formatting, all-target check,
warnings-denied clippy, workspace release tests, release build and both profiling
selftests. Replay result: **451 passed, 3 existing manual tests ignored**. Provenance
result: **6 passed**, including native production delegation to the indexed seam.

Intermediate integration failures, corrected before the final gate:

- A vote test still attempted dynamic conversion of the now fully constructed
  runtime transaction; updated to call the new constructor directly.
- Source-provenance tests caught the old revision in `SOURCE_MANIFEST.txt`;
  updated its revision and added audited sanitation source hashes/delegation check.
- A formerly static-only test used a disabled ALT loader for v0; native dynamic
  construction correctly rejects that loader. The table-free fixture now supplies
  an enabled empty-address loader. Production uses its real StoreAddressLoader.

No matched-input performance benchmark, peak-memory comparison or live acceptance
was run. The removed vector allocation/atomic are source observations, not a
quantified wall-time benefit.

## A1 inspection

Bounded read-only inspection at **2026-09-19 18:15:54Z** found a clean checkout at
BM `8b13cdbcc2f06c1f3637a9d250f567ddc364bc67`, branch
`bm-replay-root-cost-experiment`, and running PID **2406099** with default Makefile
flags. `/proc/2406099/exe` resolved to `/home/bm/prototype/target/release/bm`;
both executable and checkout binary SHA-256 were
`9f8a3a10b6eb4a8abac37e095840bc7a11d7c507252aa7da6465efdc3aae1cbe`.
Tmux panes were inspected. No metrics/store classification was performed in this
inspection. No stop, pull, build, deployment or store operation occurred.

A1 Linux validation of this patch remains unrun. A1 cannot build in its current
checkout while that executable is running, and BM changes are not published.

## Remaining bounded closure sequence

1. **Preserve completed entry ranges:** return identity-bound batches with shred
   ranges, raw entry offsets, transaction offsets and finality from the decoder.
   Prove no mixed sibling tails, omitted/repeated entries or stale-generation use.
2. **Owned batch preparation:** use native sanitation once per actual batch;
   retain exact failure evidence while transferring entries and deriving native
   PoH verification data. Budget preparation before expansion; avoid arbitrary
   transaction rechunking that changes native boundaries. Measure failed attempts
   as well as successes. Separate four-thread sanitation capacity from verification.
3. **Admission/submission:** share native-aligned lock/retry/submission behavior
   with RA-3. Test valid prefixes followed by malformed entries, competing earlier
   execution failures, cleanup and sibling replay. Preserve legal batch conflicts.
4. **Incremental delivery:** first exercise range input on complete slots, then
   support partial arrival with exact parent/version/generation binding,
   partial-to-final identity, bounded pending ownership and cancellation. RA-3
   sessions and RA-4 cumulative tick/PoH/signature/freeze barriers are dependencies.
5. **Integrated evidence:** independent native/BM account/error/ordering fixtures,
   matched-input preparation and total-wall measurements, pressure/peak-memory
   checks, Linux gate and bounded live correctness. Preserve the separate RA-1
   baseline and unresolved root parity. Account redesign remains RA-5 gated.
