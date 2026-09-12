# Durable read-ahead Linux validation and P1 canary

Observed 2026-09-11 through20:27 UTC. Revision
`8f09ea15765de3cc7e9687d13e265f66c3f610b8`.

## Validation

P1 Linux `make gate` passed (`logs/gate-8f09ea1.txt`, relative to
`/home/bm/.blockmachine`). The ignored cold-file benchmark initially rejected
2,065 resident pages: `/tmp` is tmpfs. The chained canary did not start.
No eviction assertion was weakened. Rerun from `/home/bm/prototype`:

```
TMPDIR=/home/bm/.blockmachine/logs cargo test -p bm-replay --release --locked benchmark_durable_readahead_own_file_cold -- --ignored --nocapture --test-threads=1
```

The ext4 fixture passed cold-residency checks and account equivalence.
Control/treatment/treatment/control wall:94,413/87,744/89,140/95,577 microseconds.
Mean treatment was6.9% lower. Each treatment made512 reads, copied8MiB, with
zero errors/refusals/oversize. The uniform fixture includes simulated serialized
handler sleeps; it does not establish mainnet throughput gain.
Outputs: `logs/readahead-bench-disk-8f09ea1.txt` and initial rejected fixture
`logs/readahead-bench-8f09ea1.txt`.

## Lifecycle and identity

Previous P1 run clean-stopped before pull/build. Checkpoint SHA256:
`fb00448c5279e523e30d90eaafe062e4484671f3691efd29ca72fc75e27c32f1`.
After gate/benchmark, clean resume used existing ledger and snapshots under
`/home/bm/.blockmachine`, normal Makefile ingress/endpoints:

```
BM_DURABLE_READAHEAD=1 BM_CACHE_ABSENCE=1 BM_FLUSH_SEED_TIMING=1 BM_PROGRAM_CACHE_MULTIPLIER=3 BM_EXPERIMENTAL_BYTE_CACHE_RANKING=1 make run
```

PID3344287, tmux`bm-p1-readahead-disk`, log`bm-20260911T195223Z.log`.
Executable and BM environment verified through `/proc`; no timeline flags.
After two windows, unchanged-checkout `make stop` verified zero exit and clean
checkpoint `88c83de2f12ed8831178e47cd6c9a8ced876ec8dc2165ba1f4779cef05051dc7`.
Same revision resumed with only `BM_DURABLE_READAHEAD=0` changed:
PID3374917, tmux`bm-p1-readahead-control`, log`bm-20260911T201223Z.log`.
Executable `/home/bm/prototype/target/release/bm` and flags verified. No stores
retired in this comparison.

## Measurements

Artifacts under `/home/bm/.blockmachine/logs` on P1:

| Sample | UTC window | Replay slots/s | Lag change | Mean CPU cores | Process major faults/slot |
|---|---|---:|---:|---:|---:|
| `sample-readahead-p1-1.json` (on) | 19:55:37–20:00:37 | 2.359 | +223 | 3.985 | 233.1 |
| `sample-readahead-p1-2.json` (on) | 20:01:34–20:11:34 | 2.293 | +522 | 3.931 | 353.7 |
| `sample-readahead-p1-off-1.json` (off) | 20:16:53–20:26:53 | 2.107 | +626 | 3.573 | 354.3 |

First992 read-ahead bank log records totaled401,371 reads,37,032 hits,
233 oversize results,76,772,414 copied bytes, zero refusals/errors. These are
log counters, not Prometheus series. Elapsed includes selection, execution and
helper join, not isolated prefetch service.

All three samples had zero mismatches/flush errors. Unreconciled rose12→13,
13→15,15→18 respectively; existing oracle coverage remains open. Latest off
lag18,208; retained bytes6,928,485,203; RSS23,384,727,552. On end-sample RSS
24,561,610,752 and23,606,571,008 bytes. RSS includes memory outside retained budget.

A1 reference84ee9ba `sample-readahead-a1-control.json`,19:39:23–19:49:23 UTC:
2.686 slots/s, lag+281, zero mismatch/flush errors, unreconciled24→28.
Different host and slot range; not a matched control.

## Decision

No window met3.333 slots/s or reduced lag. On was numerically faster than the
later off interval, but workload and restart/cache history prevent attribution.
Similar process-wide faults do not establish whether faults moved off the
dependency-critical path. Read-ahead remains opt-in; A1 promotion withheld.
P1 remains in the same-version off control. Next useful evidence is matched-input
on/off execution with critical-path CPU/fault attribution.
