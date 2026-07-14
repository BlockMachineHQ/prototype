# Safe-core cleanup bounded host soak (2026-07-14)

Status: **PASS for bounded cleanup integration; not a core/main promotion pass.**

## Artifact and host

- Branch/commit: `wip-safe-core-cleanup @ d0717ec60b489cfdbbd141b99f33dbed59e3b9b3`.
- Linux binary SHA-256: `e4ffaf36de7261a87426189fff89dcc83964115f0871a9ceacbea8d8f4374b15`.
- Allocator: default jemalloc (`tikv-jemallocator 0.6.0` with unprefixed native
  allocation interposition); startup logged `allocator="jemalloc"`.
- Host: Nuremberg, 12-vCPU AMD EPYC 9645, 31 GiB RAM, no swap.
- Ingress: Jito loopback at `127.0.0.1:8001`; gossip at public `:8002`.
- Runtime tuning: ten replay threads, 8 GiB read cache, 8,192 resident shred
  slots, 10 GiB resident shred-byte cap, and a 512-slot checkpoint interval.
- Runtime path: dataflow scheduler plus harvest and entry-DAG stats workers;
  cross-slot prep, BSP, tx-DAG telemetry, and their selectors were absent.

The local preflight passed all 192 workspace tests, locked workspace all-target
check, workspace clippy with `-D warnings`, default and no-default-feature release
builds, dashboard JSON parsing, and `git diff --check`.

## Primary run

The pushed commit was fetched into the clean candidate worktree and built on the
host. The default-jemalloc run started at `2026-07-14T07:33:31Z`, reopened the
schema-v8 store in 6.097 seconds, and passed the stricter manifest, running-state,
blockhash-window, and RecentBlockhashes consistency checks at checkpoint
`432779977`.

The process reached a pre-stop metrics sample at `2026-07-14T07:42:07Z`:

| Metric | Value |
|---|---:|
| `bm_replay_slots_total` | 2,361 |
| executed frontier | 432,782,347 |
| oracle-reconciled frontier | 432,782,346 |
| durable frontier | 432,782,025 |
| computed hashes | 73,693 |
| matched hashes | 73,663 |
| mismatched hashes | 0 |
| computed/unreconciled age-outs | 27 |
| pending hashes | 3 |
| cluster-only hashes | 0 |

Accounting was exact: `73,693 = 73,663 matched + 0 mismatched + 27 explicitly
unreconciled + 3 pending`. Repair-insert drops, replay-buffer drops, and prefetch
faults were zero; no fatal series was emitted. The removed prep/BSP/tx-DAG metric
families were absent, while entry-DAG, DAG-worker, and harvest-worker timings
advanced.

The 512-slot periodic durable frontier advanced four times from `432779977` to
`432782025`. `MemAvailable` remained at or above 23,590,744 KiB (about 22.5 GiB)
through the captured interval, with no swap. RSS included the mmap-backed account
base and page cache and is not interpreted as anonymous heap usage.

Only the `bm` PID received Ctrl+C at `07:42:18Z`. Replay drained its in-flight
work and published a final clean checkpoint at `432782497`, a 2,520-slot advance
from the starting checkpoint. Shutdown completed at `07:42:44Z` with `rc=0` and
no dirty marker.

## Reopen gate

The same artifact immediately reopened the newly generated checkpoint:

- Store reopen: 6.046 seconds at `432782497`.
- Pending oracle restore: 3 records, reconciled frontier `432782496`.
- Pre-stop sample: 141 additional slots, executed `432782638`, reconciled
  `432782637`, zero mismatches/drops/prefetch faults.
- Hash accounting: `73,984 = 73,954 matched + 0 mismatched + 27 explicitly
  unreconciled + 3 pending`.
- Process-only Ctrl+C clean-checkpointed at `432782673`, exited `rc=0`, and left
  no dirty marker.

This directly exercises the stricter checkpoint-window length and persisted
RecentBlockhashes prefix/order validation against a checkpoint written by the
cleanup build.

## Evidence

- `/home/sol/logs/bm/safe-core-soak-d0717ec.log`
- `/home/sol/logs/bm/safe-core-soak-d0717ec.exit`
- `/home/sol/logs/bm/safe-core-soak-d0717ec-final.prom`
- `/home/sol/logs/bm/safe-core-soak-d0717ec-metrics.prom`
- `/home/sol/logs/bm/safe-core-soak-d0717ec-memory.tsv`
- `/home/sol/logs/bm/safe-core-resume-d0717ec.log`
- `/home/sol/logs/bm/safe-core-resume-d0717ec.exit`
- `/home/sol/logs/bm/safe-core-resume-d0717ec-final.prom`

## Limits

This was a bounded warm-resume catch-up run, not a cold snapshot bootstrap,
repair-only recovery, multi-hour tip hold, fault-injection matrix, or epoch-boundary
test. It does not close P0-2, P0-5, P0-7, P0-9, P0-10, or any unchecked promotion
gate, and it does not establish sustained 5 slots/s.
