# D1 storage-independent replay: bootstrap and first replay sample

## Summary

Operator selected `ssh bm-eu-d1` for read-only monitoring of the already-launched
branch. On 2026-09-11, D1 completed snapshot verification and entered replay.
The separate 04:14:44–04:19:44 UTC replay sample measured **1.547 processed
slots/s**, below the **3.333/s** target; reported lag increased **2900→3385**.
Mismatch, prefetch-fault and flush-error readings stayed zero. Computed hashes
awaiting attestation increased 0→2; aged-out unreconciled remained zero.
This is early-run evidence, not a controlled speedup comparison or sustained
acceptance. The process was still advancing at 04:20:15 UTC.

## Identity and operator scope

- Host: `bm-eu-d1`; 12 logical CPUs, 31.342 GiB RAM, no swap.
- Clean checkout: `/home/bm/prototype`, branch `bm-storage-independent-replay`,
  revision `05e83e961a20995cd505c4c83cd45454773d2054`, verified before/after.
- PID15806, started 03:46:29 UTC; `/proc/PID/stat` start ticks48411 throughout.
- `/proc/15806/exe` resolves to `/home/bm/prototype/target/release/bm`;
  executable and on-disk device/inode both `65027:689538`, checked before/after.
  This associates the running executable with the checkout path, not an
  independently embedded source-revision attestation.
- `make run` in tmux `0:1.1`; `htop` in `0:2.1`.
- Log: `/home/bm/.blockmachine/logs/bm-20260911T034629Z.log`.
- Ledger: `/home/bm/.blockmachine/ledger`.
- Snapshot directory: `/home/bm/.blockmachine/snapshots`.

Observed flags:

```text
--ingress jito
--ledger-dir /home/bm/.blockmachine/ledger
--snapshot-archives-dir /home/bm/.blockmachine/snapshots
--gossip-host 0.0.0.0:8002 --jito-bind 0.0.0.0:8001 --repair-port 9001
--metrics-bind 0.0.0.0:9100 --rpc-bind 0.0.0.0:8100
--stream-bind 0.0.0.0:8101
--shred-ram-slots 2048 --shred-ram-bytes 2147483648
--read-cache-bytes 4294967296
```

Environment-only experiment settings and remote gate history were not inspected.
Repository policy lists D1 as historical; this task's explicit operator selection
authorized observation of this deployment, not a change to standing host policy
or clearance of historical stores. Current run uses network snapshot acquisition;
prior contents/disposition of its paths and clean-restart eligibility were not
established. No remote checkout, process, or store was mutated by the observer.

## Bootstrap evidence

The first observation at 04:02 UTC found phase5. Eleven minute-spaced samples
covered 04:03:53–04:13:53 UTC (600.089666s), with phases5→7→9.
The log establishes:

| UTC | Event |
|---|---|
| 03:47:01 | Selected full snapshot446056709; initial incremental446058009 |
| 03:59:11 | Re-resolved freshest incremental446060409 from64.130.47.151:8899 |
| 04:01:08 | Base index built:1,167,144,788 kept accounts,434,799 append-vecs |
| 04:01:09.456 | Snapshot account-image validation starts |
| 04:06:56.511 | Winner locations collected,341185ms |
| 04:07:39–04:11:33 | Append-vec fold progress advances10%→90% |
| 04:12:01.495 | Winners folded; elapsed_s303, sort_ms304983 |
| 04:12:03.554 | Account-image lt-hash/capitalization verification passes |
| 04:12:14.285 | Snapshot store ready |
| 04:13:21.405 | Bank-hash self-check passes at446060409 |
| 04:13:21.531 | Warm spool handed off to replay |

Verification took approximately654.10s end-to-end (10.90min). Capitalization
was633830325884342747; computed and manifest account-data length both343957544212.
This observation establishes progress through the fold, not a recurrence of the
historical silent phase5 wedge. Phase5 coexisted with `stage=base_index` inactive;
the log was needed to identify the verification work.

Mixed bootstrap/replay sample CPU averaged4.258 logical CPUs. Sampled RSS peaked
at26.869GiB; anonymous RSS grew during verification and then fell at its
completion. Process storage reads totaled677,206,392,832 bytes over that window.
These are bootstrap observations and must not be treated as replay costs.

## Five-minute replay sample

Six snapshots, 60s apart, measured299.943877537s. All remained phase9 with stable
PID/start identity. Metrics were read from `http://127.0.0.1:9100/metrics`.

| Measurement | Start | End / interval result |
|---|---:|---:|
| Processed slot | 446060533 | 446060997; +464, **1.547/s** |
| Tip proxy | 446063413 | 446064366; +953,3.177/s |
| Reported replay lag | 2900 | 3385; **+485** |
| Replay slots counter | 116 | 576; +460 |
| Identity-rooted counter | 90 | 558; +468 |
| Tower root-application counter | 92 | 557; +465 |
| Computed bank hashes | 86 | 546 |
| Matched bank hashes | 86 | 544; +458 |
| Mismatched bank hashes | 0 | 0 |
| Computed pending attestation | 0 | 2 |
| Aged-out computed unreconciled | 0 | 0 |
| Shred prefetch faults | 0 | 0 |
| Overlay flush error / backlog | 0 / 0 | 0 / 0 |
| Process RSS,GiB | 20.709 | 22.409 |
| Anonymous RSS,GiB | 7.360 | 8.245 |
| File-backed RSS,GiB | 13.349 | 14.164 |
| Host MemAvailable,GiB | 20.319 | 19.499 |

Minute processed-advancement rates were1.335,1.331,1.603,1.747,1.719/s.
Process CPU averaged274.85% (2.748 logical CPUs,22.90% of exposed capacity).
Threads were85–86. Process major faults averaged668.79/s, storage reads68.95MiB/s
and writes13.52MiB/s. Host pressure-counter deltas imply memory some/full
0.603%/0.530%, I/O some/full2.948%/2.323% of interval time. All inspected cgroup
ancestors had unlimited memory.max/high and zero OOM/high/max events at04:14.
Disk available at final inspection was416GiB (57% used).

The pending hashes persisted from the04:15:44 sample onward, oldest slot446060542.
Pending is not the aged-out unreconciled counter. Matches cover rooted selected
lineage with exact-hash >52% attestation, not all frozen banks. Root counter
increments establish continuing root activity, not a sampled durable-root slot
rate. Reported lag and independently sampled tip/processed gauges are not atomic
and are not forced into an exact subtraction identity. File-backed RSS overlaps
filesystem cache; MemAvailable includes reclaimable memory.

## Comparison and handoff

The latest paired five-minute observation in the
[catch-up continuation report](2026-09-11-catchup-continuation.md) measured
P1(b319bbd)2.149/s and A1(aa378be)2.093/s, lag+305/+319. D1's1.547/s is lower
numerically, but different revisions, slot ranges, host conditions and early cache
warm-up prevent attributing that difference to this branch. The separate
[60s resource sample](2026-09-11-p1-a1-agave-resource-sample.md) measured
P1/A1/Agave1.72/2.35/5.68/s using3.39/3.37/11.15 logical CPUs; it is likewise
historical context, not a simultaneous control.

At04:20:15 UTC the same executable on the clean revision was in phase9,
processed446061045, lag3442, matched596, pending2, mismatches0,
aged-out unreconciled0, prefetch faults0 and flush error0. A full current-log scan
found no ERROR-level, panic, fatal or launcher-exit lines. Transaction-level ALT
failure warnings occurred; those alone are not bank-hash divergence evidence.
The run remained live in `0:1.1`; no background observer remains after these
bounded samples. Throughput acceptance, sustained correctness coverage, and a
causal performance/RSS benefit for persistent workers remain open.

Collection used bounded SSH identity commands, in-memory Python `/proc` and
Prometheus samplers, cgroup reads and targeted log scans. Raw sampler output is
in the originating agent session; exact endpoints/deltas above are the durable
evidence. Initial `ssh d1` failed DNS resolution before the operator corrected
the alias; one pane capture used a nonexistent window before discovery selected
`0:1.1`. These failed inspection commands had no runtime effects.
