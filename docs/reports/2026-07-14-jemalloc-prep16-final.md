# Jemalloc prep-depth-16 final host check

- **Date:** 2026-07-14
- **Code:** `36bcc0dc6d920f3f863e1ac34026051c1fc1213f`
- **Binary SHA-256:** `d044779ef8cc4f04f6414bf02171782151c071e70e3227d7dabfd8dd20f57517`
- **Host:** Nuremberg, 12-vCPU AMD EPYC 9645, 31 GiB RAM, no swap
- **Ingress:** Jito loopback, gossip `152.53.86.48:8002`, repair enabled
- **Common config:** jemalloc default, 10 replay threads, 8 GiB read cache,
  harvest worker on, DAG worker on, 8,192-slot/10-GiB shred ring

## Verdict

**Remove the cross-slot prep path.** This final depth-16 run was correct and
memory-safe, but it does not establish a causal throughput benefit. The raw
rate advantage over the preceding prep-0 run tracks a materially lighter block
range: summed SVM work per slot fell 18%, while summed SVM work processed per
wall second was 1% lower. The earlier depth-16 A-B-A also showed no net uplift.

This result does not decide jemalloc versus the system allocator. Both runs in
this report used the exact same jemalloc binary.

## Method

The first run used `REPLAY_PREP_DEPTH=0`. The second changed only that variable
to 16. Both used one persistent store lineage and the exact artifact above.
Each primary window begins after at least 750 executed warm-up slots and keeps
lag well above 256. Counters use aligned Prometheus scrapes rather than periodic
rate gauges.

The prep-0 process was stopped with pane-wide Ctrl+C, which killed its launcher
before it could write an exit marker and left the durable dirty marker. Prep-16
therefore restored the last valid COW generation at slot `432776482` and its
three pending oracle records. This was an explicit unclean-recovery pass, not a
clean-stop claim for prep-0. Prep-16 was stopped by signaling only the bm PID;
it checkpointed slot `432779977`, returned `rc=0`, and cleared the dirty marker.

## Primary windows

| Metric | Jemalloc prep 0 | Jemalloc prep 16 |
|---|---:|---:|
| UTC window | 04:23:45-04:29:04 | 04:50:13-04:55:24 |
| Elapsed seconds | 319 | 311 |
| Slot range | 432772115-432773342 | 432777244-432778686 |
| Slots | 1,223 | 1,442 |
| Slots/s | 3.834 | 4.637 |
| Entries/slot | 968.1 | 915.7 |
| Transactions/slot | 1,367.6 | 1,335.3 |
| Entries/s | 3,711.7 | 4,246.0 |
| Transactions/s | 5,243.1 | 6,191.2 |
| Summed SVM elapsed ms/slot | 535.4 | 438.3 |
| Summed account-load elapsed ms/slot | 165.0 | 125.0 |
| Summed SVM elapsed ms/wall second | 2,052.8 | 2,032.1 |
| Take/deshred ms/slot | 1.98 | 0.62 |
| Feed dispatch ms/slot | 18.07 | 16.48 |
| Prep worker elapsed ms/slot | 0 | 195.21 |
| Prep hits / misses / discarded | 0 / 1,223 / 0 | 1,027 / 415 / 244 |
| Prep hit fraction | 0% | 71.2% |
| Cache hit fraction | 71.5% | 72.9% |
| Cache evictions | 0 | 0 |
| RSS start to finish GiB | 21.25 to 24.09 | 20.72 to 22.71 |
| Anonymous RSS start to finish GiB | 5.69 to 6.96 | 5.74 to 6.94 |
| Minimum `MemAvailable` GiB | 22.45 | 22.25 |

Prep-16's raw slots/s, entries/s, and transactions/s are higher, but those
alternative units do not normalize execution cost or conflict shape. The 18%
lower summed SVM elapsed per slot explains the 21% raw slot-rate difference;
the work-normalized SVM throughput is flat to slightly lower. Prep consumed
about 195 ms/slot of worker elapsed time to hide only a few milliseconds of
feed work and discarded 244 prepared slots in the aligned window.

## Fidelity and liveness

Prep-0's full captured run ended at exact accounting
`67,997 = 67,969 matched + 25 explicitly aged-unreconciled + 3 pending`; its
5,263 executed/computed delta differed from matched delta by one only because
the pending count increased by one. Prep-16 executed 3,491 slots with exact
one-for-one computed and matched deltas and ended at
`71,332 = 71,304 matched + 26 explicitly aged-unreconciled + 2 pending`.

Both runs had zero reconciled mismatches, cluster-only hashes, fatal flags,
replay-buffer drops, repair-insert drops, shred overflow, prefetch faults, cache
evictions, signature-verify failures, and vote-listener parse failures. Vote
listener drained/outcome accounting was exact. These mismatch statements apply
only among oracle-reconciled slots on the cited code, host, ingress, epoch, and
slot ranges (P0-1).

## Evidence

- `/home/sol/logs/bm/jemalloc-soak-36bcc0d.log`
- `/home/sol/logs/bm/jemalloc-soak-36bcc0d-metrics.prom`
- `/home/sol/logs/bm/jemalloc-soak-36bcc0d-memory.tsv`
- `/home/sol/logs/bm/jemalloc-prep16-36bcc0d.log`
- `/home/sol/logs/bm/jemalloc-prep16-36bcc0d-metrics.prom`
- `/home/sol/logs/bm/jemalloc-prep16-36bcc0d-memory.tsv`
- `/home/sol/logs/bm/jemalloc-prep16-36bcc0d.exit`
