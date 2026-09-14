# Explicit-I/O account storage: measured starting point

Status: operator selected the hybrid on 2026-09-14: explicit immutable-base I/O,
with the mutable single-version delta retained on mmap. The new branch
`bm-base-direct-io` starts at integration revision `6473117`. Runtime performance
acceptance remains open.
Current progress/gates are owned by [STATUS.md](../../STATUS.md). This document
records the design constraints established by source inspection and the D1 work,
not a claim of sustained catch-up or a measured 32-GB memory envelope.

## Implemented hybrid

On Linux, nonzero `BM_BASE_PREFETCH_BYTES` together with a valid
`BM_INDEX_PREFETCH_BYTES` selects an explicit base at open. Historical environment
names remain, but payload mode now covers demand reads, owner scans and winner
verification too. It constructs no snapshot index or AppendVec mmap. Zero payload
budget retains the original mapped payload path; a nonzero index budget alone
uses explicit index demand reads while retaining mapped payloads.

- Open stats the registry files and reconstructs sparse jump samples from a full,
  batched sequential direct index scan. It checks strict key order, shard binding,
  file indices and header bounds. It does not trust unchecked sidecar samples.
  This adds a complete index read on each open; startup cost must be measured.
- Known-key preparation retains its limits. Demand misses use direct reads even
  after lookahead exhaustion or location-cache eviction. Large equal-prefix index
  windows use bounded binary-search probes rather than mmap fallback.
- Identical physical index windows within a batch share one read. Overlapping but
  nonidentical ranges are not yet merged. Demand results return directly to their
  caller, avoiding a cache-eviction race after completion.
- Payload demand reads discover length from an explicit header, retain already
  read header bytes, and batch the remaining body. The existing 16-MiB encoded
  scratch ceiling is enforced as an error for required reads. A scratch mutex
  serializes large temporary buffers; callbacks publish outside both I/O and
  scratch locks. Owned returned account values belong to caller/cache accounting.
- The ring has 32 reusable aligned 128-KiB buffers. The index budget reserves
  6 MiB for these, one 1.5-MiB owned scan batch and bookkeeping; the remainder
  backs the FIFO location cache. Registry/payload scratch use the payload budget.
  These allowances are not a process RSS bound. Sparse directory/file metadata,
  the delta index, retained Banks and native runtime memory also consume RAM.
- Verification preserves the existing AppendVec-major winner-offset ordering.
  Its all-winner offset inventory still scales with snapshot account count, and
  owner-scan result vectors scale with matches. The I/O batches are bounded;
  the entire verification working set is not covered by the prefetch budgets.
- Required index errors propagate through membership/location APIs, root writes
  and stake-capture restoration. A failed ring stays terminal, including for keys
  already cached. Configuration/I/O setup errors are not reclassified as permission
  to rebuild a clean snapshot.
- Delta mmap slabs, same-placement overwrite reuse, tombstones and clean-shutdown
  checkpoint ordering stay the current persistent-state implementation.

The base uses `O_DIRECT`: io_uring alone would still populate the page cache.
Delta writeback still competes for device bandwidth and can be evicted by other
RAM use; removing base mappings does not prove those costs disappear. Snapshot
extraction writes and small registry/checkpoint metadata remain ordinary buffered
I/O. There is no background I/O-owner thread or required-work priority queue in
this slice; callers wait on bounded batches.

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

## Further measured optimization

- Bounded I/O-owner thread(s), aligned buffer ownership through completion,
  backpressure and capacity reserved for required reads/root writes. Queue width
  follows measured latency/throughput rather than CPU count by convention.
- A bounded resident directory plus explicit disk index-block reads. Account
  locations include encoded lengths so reads do not require a header-fault round
  trip. Replace both index and data mmap dependency, not only account-data reads.
- Batched immutable base reads, with deduplication/coalescing bounded by bytes and
  useful lookahead. Budget index cache, decoded account cache and in-flight/prepared
  buffers together; do not add a hidden second account cache.
- Delta stays mmap-backed under the operator's hybrid decision. A direct-I/O
  delta writer requires new evidence of exposed delta faults/writeback costs and
  a separate decision; preserve current reclamation rather than an append-only log.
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
