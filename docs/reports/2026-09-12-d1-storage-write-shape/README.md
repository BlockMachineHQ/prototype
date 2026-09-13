# D1 rooted-write shape capture — 2026-09-12

Bounded metadata-only input for the next explicit-I/O experiment. This records
rooted write addresses, data lengths, zero-lamport writes and explicit deletes;
it is not account payloads or a full replay fixture.

## Source and capture identity

- Host D1; branch `bm-storage-uring`, base d2a4fd4.
- Exact runtime diff SHA256:
  `fdd5245e6d872896f6c1763f0c4eae707c37f02bf5f0335af91fc7211e7a4cf0`.
- Executable SHA256:
  `12c8d8a43614141e69584d6f73dc186f83f057dacb781c503ac4981828a86d33`.
- PID584566, tmux `bm-storage-shape-1`, executable
  `/home/bm/prototype/target/release/bm`.
- Log `/home/bm/.blockmachine/logs/bm-20260912T215555Z.log`.
- Normal Makefile defaults plus
  `BM_STORAGE_WRITE_TRACE=/home/bm/.blockmachine/logs/storage-writes-20260912-1.bin`.
- Previous buffered-checkpoint run clean-stopped and verified its checkpoint;
  latest full D1 gate passed (store46, replay447 passed/2 ignored). This run
  reopened checkpoint446514233 in15.455s.
- Capture completed at21:59:40.276UTC:120 whole root frames,16,725,813 bytes,
  stopping before the next frame would exceed16MiB. The independent256-slot
  ceiling did not bind. Collection is disabled after that completed footer.

`ops/storage-write-trace.py` validates header, whole frames, tags, footer count,
truncation and trailing bytes. The original binary is retained on D1 at the path
above and copied locally as `writes.bin`; summary and hash are in `shape.json`.
Capture modifies no account contents or store publication ordering. Its bounded
diagnostic writes add overhead while enabled; do not use that interval as an
uninstrumented performance control.

## Limits

This input preserves real write ordering, keys, sizes and repeated writes. It
must be replayed with explicit deletes before the ordered write list within each
frame, matching `AccountsStore::commit_slot`; live=0 writes delete at their place
in that list. It
does not preserve initial delta allocation/residency, account data, read requests,
transaction dependencies, snapshot-base layout, or bank hashes. A shape-driven
I/O benchmark can compare mechanisms and quantify padding/batching tradeoffs;
it cannot establish end-to-end replay equivalence or speedup. Those require
actual replay validation after integration.

## Observed shape

120 contiguous roots446514234–446514353 contain389,872 live writes to116,905
distinct keys,272,967 repeated live writes within the capture, and23,094 explicit
deletes. Encoded write volume is1,187,061,089 bytes;406 writes exceed the existing
1MiB slab cutoff. The most frequent data sizes are0 (124,574 writes),3762
(78,045),607 (54,811), and165 (41,942). The modeled unpacked4KiB record layout
writes2,376,241,152 bytes (2.001785x). This motivates measuring packing and reuse,
not adopting a particular unmeasured block size or allocator.

SHA256: `e710c0b7eb76d56cd87e1ae3565ff5e22e0c16a590ffc644c259400ea38253f7`.

## Post-capture observation

At22:05:11.869–22:05:41.922UTC, after trace collection had stopped, the same
PID584566 advanced63 slots/30.053s (**2.096/s**). Gap23,640→23,674; root
flush-barrier46.44ms and execution333.34ms/advanced slot.21,348 major faults;
3.117 logical CPUs. No new mismatches or unreconciled age-outs in this interval.
This is different work from earlier samples and still fails catch-up acceptance.
Raw baseline and exact source/environment manifest are saved alongside this report.

Reproduce the interval summary with:

```sh
python3 ops/profile-storage-summary.py \
  docs/reports/2026-09-12-d1-storage-write-shape/baseline-220541.json \
  --manifest docs/reports/2026-09-12-d1-storage-write-shape/manifest.json
```

At22:11:21UTC identity recheck, PID584566 remains live in `bm-storage-shape-1`;
running/checkout executable device/inode both65027:689548, source diff and trace
SHA256 still match the values above. No perf recorder remains. The current run
is intentionally left advancing on its selected default ledger; the completed
trace is available for the next experiment. No io_uring runtime engine is deployed
and storage-performance acceptance remains open.
