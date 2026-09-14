# Explicit-I/O account storage: measured starting point

Status: historical explicit-I/O proposal and D1 measurements. The SVM-direct
`StoreCallback` and replay-owned preparation integration below are superseded.
Current storage is defined by `lib/store/src/`; native account views and root
barriers by `lib/acc-seam/src/lib.rs`, with checkpointing in
`lib/acc-seam/src/checkpoint.rs`. Native execution uses
`lib/replay/src/execution.rs` and `driver.rs`. Current progress/gates are owned
by [STATUS.md](../../STATUS.md). The constraints and revision-specific D1 work
below do not establish a current io_uring engine or authorize repeating the
historical experiments or host commands.

## Evidence that determines the next slice

1. [Unchanged D1 baseline](../reports/2026-09-12-d1-storage-baseline/README.md):
   root flush-barrier81.67ms/advanced slot,307 major faults/advanced slot.
2. [First candidate](../reports/2026-09-12-d1-storage-sync-candidate/README.md):
   moving segment-creation syncs to checkpoint publication removes the observed
   fsync waits, but leaves substantial write paging and exposed root waits.
3. [Actual rooted write shapes](../reports/2026-09-12-d1-storage-write-shape/README.md):
   389,872 live writes/120 roots,1.187GB encoded,70% repeated addresses within
   the capture. Independent4KiB record padding models2.002x write bytes. The
   capture includes406 records larger than the current1MiB slab cutoff.

These observations justify explicit batched write experiments and measurement
of packing/reclamation. They do not identify a production queue depth, prove
O_DIRECT wins, or establish that backing reads are fully predictable. Index/read
traces and a comparable full replay workload are still needed.

## Ownership and visibility contract

- The persistent store remains single-version rooted state. Private bank writes,
  historical preimages and exact ancestry remain in the existing replay layer.
- Known keys permit read-ahead, not premature account-version selection.
  `StoreCallback` resolves scratch first; earlier dependent writes and tombstones
  must override prefetched backing bytes. ALT resolution retains its bank-local
  ordering. Loader/program-data dependencies require the Cargo-pinned Agave
  source audit before modifying the discovery/loading path.
- An I/O request pins an immutable physical identity until its completion. Extent
  reuse must wait for all readers/in-flight I/O that reference that identity.
- Required I/O errors remain fatal store errors. They cannot become absent
  accounts, transaction errors, or guessed default values.
- Root publication, completion of backing writes, and durable checkpoint
  publication are separate milestones. The clean-shutdown-only reuse contract
  remains: dirty marker first; finish/drain all writes; sync data and metadata;
  publish checkpoint; clear dirty last. Direct I/O is not an fsync substitute.

## First explicit-I/O experiment

Completed evidence: [write-shape transport comparison](../reports/2026-09-12-d1-storage-io-experiment/README.md).
It demonstrated batching benefits but not a current-store replacement win.
Subsequent live fault attribution led to [index preparation](../reports/2026-09-13-d1-index-prefetch/README.md)
and [guarded account-payload preparation](../reports/2026-09-13-d1-base-prefetch/README.md).
The latest measured limitations are in the [required-root follow-up](../reports/2026-09-13-d1-base-prefetch/root-required/README.md).
The following describes the experiment's intended scope and limits, not an
unexecuted instruction to repeat the same sweep.

Use the completed write-shape capture in a separate, bounded scratch store on D1
to compare transport/packing choices with the same ordered keys and lengths.
Generate deterministic synthetic contents, identify them as synthetic, and verify
readback. Preserve initial allocation/setup, completion and final sync costs as
separate measurements. Measure actual bytes and operations, not just logical
account writes. Exercise short I/O, submission/completion errors and cleanup.

The first experiment must compare the existing writer with batched explicit I/O,
including actual Linux io_uring/O_DIRECT. A portable positional-I/O backend can
exercise ownership/error behavior locally but cannot validate the Linux result.
Do not add a new transport as an uncalled production abstraction just to match
the chosen technology.

The shape capture omits initial delta contents/residency, actual payloads and
reads. Consequently it can select a candidate mechanism, not certify replay
speedup. Integrate the selected narrow slice only after its outcome is measured,
then repeat live account/hash validation and profile the remaining bottleneck.

## Full-engine destination

- Bounded I/O-owner thread(s), aligned buffer ownership through completion,
  backpressure and capacity reserved for required reads/root writes. Queue width
  follows measured latency/throughput rather than CPU count by convention.
- A bounded resident directory plus explicit disk index-block reads. Account
  locations include encoded lengths so reads do not require a header-fault round
  trip. Replace both index and data mmap dependency, not only account-data reads.
- Batched immutable base reads, with deduplication/coalescing bounded by bytes and
  useful lookahead. Budget index cache, decoded account cache and in-flight/prepared
  buffers together; do not add a hidden second account cache.
- Packed direct-I/O delta writes with ordered location publication. Packing is
  motivated by measured padding cost, but block/extent size remains experimental.
  Repeated-key churn requires bounded reclamation; an indefinitely growing append
  log is not an acceptable final engine. Measure cleaning traffic and fragmentation.
- Snapshot bootstrap builds any changed derived layout with bounded buffers and
  verifies original account values/modification slots. An incompatible layout
  receives a schema bump and fresh derivation rather than an implicit migration.
- Account owner scans, snapshot verification and clean restart use bounded explicit
  I/O too. Their correctness and memory bounds are part of the store contract.

## Acceptance

Full local/Linux gates and read/version/error/restart regressions come first.
Performance acceptance requires comparable replay inputs, stable memory/disk
usage under churn, no growing storage queue, small exposed storage wait, and
little additional throughput from a memory-resident diagnostic backing-store
control. Live replay must gain against observed tip while satisfying existing
fidelity/coverage gates. Root-barrier reduction by itself is insufficient if
execution-time account reads or reclamation still dominate.
