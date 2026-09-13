# D1 immutable account-payload preparation — 2026-09-13

This follows the [index-only candidate](../2026-09-13-d1-index-prefetch/README.md).
Its longer window failed throughput acceptance:1.306/s, with renewed faults
predominantly in snapshot account data (2361/3359 in the bounded degraded capture).
Index-only preparation is therefore not a completed storage-performance fix.

## Candidate

The same bounded io_uring reader now fetches snapshot account headers and payloads,
using their actual index locations, declared lengths and snapshot modification
slots. Large records are read in bounded aligned chunks. A fixed32-buffer pool
replaces per-request buffer allocation. File-cache keys distinguish index and
account files. The existing mmap demand path remains available for unprepared
requests; mutable-delta I/O is unchanged.

Preparation skips private/ancestor/preimage, cached and delta-shadowed values.
Completed base values enter the existing account cache only after rechecking hot
writes and delta presence/tombstones under the hot read guard. Publication happens
outside the I/O-reader mutex. The pinned Agave39fe69b AppendVec metadata and
existing parser define the bytes; no persisted layout or dependency version changed.

Index+payload preparation has a128MiB per-call I/O ceiling; large-record staging
is bounded to16MiB, and oversize/unprepared values retain the demand path. The
payload budget accounts conservatively for retained registry names and temporary
encoded/decoded records. Caller-owned cache values remain in the account-cache
budget, which retains its existing soft-watermark behavior rather than an RSS cap.

## Validation and identity

- Full local gate passed: replay449/2 ignored, store47.
- Full D1 gate passed: replay449/2 ignored, store53. Real Linux tests cover pooled
  buffer reuse, present/absent/short-EOF results, cancellation on unwind, truncated
  or overflowing headers, payload equality with mmap including a chunked EOF
  record, and delta shadowing/reopen. A replay-layer regression refuses late base
  prefetch publication over staged writes, flushed writes or tombstones.
- Previous PID702524 clean-stopped with exit0 and verified checkpoint publication.
- Current runtime d2a4fd4 plus exact source diff SHA256:
  `5b27c338920cb45985f5d903afdc84a84cfd21cd55eae25b24af388f30101090`.
- Executable SHA256:
  `bf0a5be95bcbbec3a7486b864e9e1b69f7670f2e945a66a5ed5fffae6ca08740`.
- PID751961, tmux `bm-base-io-1`, default ledger and network configuration.
- `BM_INDEX_PREFETCH_BYTES=33554432`, `BM_BASE_PREFETCH_BYTES=134217728`,
  `READ_CACHE_BYTES=4127195136`: configured budgets sum to the original4GiB.
- Capture directory `/home/bm/.blockmachine/logs/profile-20260913T043427Z-bm-eu-d1`.

The candidate was replaying at04:33:26UTC. Performance and sustained validation
are in progress; a transport/prefetch change alone does not establish catch-up
or full storage-engine acceptance.

## Initial outcome and root follow-up

The04:34:27–04:36:27 sample advanced261 slots/120.018s (2.175/s), gap11694→11812,
root barrier32.39ms/slot. No new mismatches; one unreconciled age-out occurred.
The04:40 fault capture had no execution-worker account-data faults and only3
execution index faults. However,1980/2203 captured faults were root-flush index
faults. The run clean-stopped and verified its checkpoint before the
[required-root preparation follow-up](root-required/README.md). Initial and later
workloads differ; no sustained acceptance is claimed.
