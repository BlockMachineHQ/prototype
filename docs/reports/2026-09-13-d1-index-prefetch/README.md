# D1 explicit snapshot-index preparation — 2026-09-13

## Measured reason for this slice

The [fresh baseline](../2026-09-13-d1-fresh-storage-baseline/README.md) passed
snapshot-image verification and replayed with matching hashes. A bounded
major-fault address capture classified3448/4110 faults (83.9%) as snapshot-index
faults, versus519 snapshot account-data,91 stable delta-data, and52 withheld
unmapped/changed addresses. Execution workers incurred3337 index faults versus
502 account-data faults. Fault counts are not wait durations; the separate
scheduler capture had4.223s execution-worker paging waits over10.017s.

The last pre-candidate unprofiled30.085s sample advanced103 slots (3.424/s), gap
5579→5571,25,258 major faults,61.29ms root flush-barrier and151.21ms execution per
advanced slot. This later faster interval matters: comparing the candidate only
with the first fresh2.430/s window would select an artificially slow control.

## Implementation and bounds

The opt-in `BM_INDEX_PREFETCH_BYTES` enables Linux io_uring/O_DIRECT preparation
of immutable index windows and a bounded FIFO cache of their exact positive or
negative lookup results. It uses the existing sorted-index/jump formats. Before
native transaction dispatch, known sanitized message keys are filtered through
metadata-only private/ancestor/preimage hints, the positive account cache and
delta index. Root writes also prepare required immutable-base membership checks.
No account values or modification slots are selected by this preparation.

The implementation uses32-operation batches,4096-aligned owned buffers, at most
128KiB per index window and64MiB read preparation per call. Oversized prefix runs
or later unprepared keys retain the demand path. The memory setting reserves
in-flight/fixed overhead before conservatively sizing the metadata cache. Ordinary
account-data and mutable-delta access still use their existing implementation;
this is an incremental index slice, not the completed storage-engine replacement.

File descriptors and buffers remain owned through all completions. On error or
unwind, synchronous cancellation protects buffer lifetime; inability to prove
cancellation quarantines the single bounded failed state. The reader remains
failed and preparation errors propagate as store errors. Short reads cannot turn
into absent accounts. Cached snapshot absence cannot override private/delta data.

Pinned Agave39fe69b and the existing io-uring0.7.14 dependency source were inspected.
No dependency version or persisted schema changed.

## Validation and deployment identity

- Local full `make gate` passed (replay448 passed/2 ignored, store47).
- Real Linux store51/51 passed in an isolated checkout, then the full D1 gate
  passed (replay448/2 ignored, store51). Tests cover present/absent/EOF lookup,
  persistent failure, bounded cache capacity, oversized windows, in-flight
  cancellation on unwind, delta shadowing/deletion and clean reopen.
- The first D1 full gate reached clippy and rejected a manual modulo check.
  Replaced it with `is_multiple_of`; the subsequent complete gate passed.
- D1 gates used disk-backed TMPDIR. No account-store fixture leftovers remained;
  only two small parity NDJSON outputs were present after the full gate.
- Previous PID616245 clean-stopped with exit0 and a verified checkpoint before
  changing its checkout. Candidate reuses that selected schema-v10 store.
- Checkout d2a4fd4 plus exact source diff SHA256:
  `84625232219291e42457f3037c52b16b8290722bedc344b18e6266491b4ef338`.
- Executable SHA256:
  `01e74c981383b9ad5f0e53c9bcfa07a080f5f0abb01cfc005a62b0b530e94ba6`.
- PID702524 in tmux `bm-index-io-1`, default ledger/snapshot/network settings.
- `BM_INDEX_PREFETCH_BYTES=33554432`, `READ_CACHE_BYTES=4261412864`: the index
  budget is taken from the prior4GiB account-cache allowance for this experiment.
- New bounded capture directory:
  `/home/bm/.blockmachine/logs/profile-20260913T023506Z-bm-eu-d1`.

At02:32:51 the candidate was replaying and advancing roots. Performance and
post-candidate shutdown acceptance are still being measured. Sequential live
comparisons include different inputs, restart and cache warm-up; cache-result
memoization and direct batching are a combined candidate, not an isolated
io_uring-only speedup claim.

## Outcome

First30.083s sample3.590/s, gap8057→8043,42.18 major faults/advanced slot,
root barrier26.15ms/slot. A five-second fault capture classified just3 index faults
on execution workers, versus3337 before; root index faults were0. This confirms
the targeted mechanism, not sustained throughput.

The later02:59:11–03:01:12 window failed acceptance:1.306/s, gap8215→8436,
763.38 major faults/advanced slot and84.79ms root barrier. No new mismatch or
unreconciled age-out in that window. A subsequent five-second capture had2361
snapshot-account-data faults and935 index faults. Account-cache accounting grew
from~1.1GB in the earlier sample to~1.96GB, still below its configured ceiling;
anonymous RSS also grew. This does not establish a single causal allocation owner.

The run clean-stopped with verified checkpoint publication. Follow-up work is
[payload preparation and guarded cache publication](../2026-09-13-d1-base-prefetch/README.md).
