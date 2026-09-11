# P1, A1, and Agave: CPU, memory, and I/O sample

**Date:** 2026-09-11. **Concurrent interval:** 01:12:20–01:13:20 UTC,
approximately 60 seconds per host. Operator requested read-only inspection of
P1, A1, and SSH alias `sahil`, followed by this factual report without proposals.

## Summary

- Agave occupied 11.15 logical CPUs on average, versus 3.39 on P1 and 3.37 on A1.
- Agave advanced 5.68 processed slots/s and reduced its reported lag. P1 advanced
  1.72/s and A1 2.35/s; both reported increasing lag.
- All three hosts had little genuinely free RAM and substantial file caching.
  A1 held 35.6–35.7 GiB of file-backed resident mappings; P1 held 13.8–15.3 GiB.
- All three showed file-cache refaults and background reclamation. Agave had
  the highest process major-fault rate and host I/O-pressure fraction.
- P1 and A1 were on different revisions. P1 had recently restarted and its
  account read cache was warming. This is not a controlled performance comparison.

## Identity and sampling conditions

| | P1 | A1 | Sahil |
|---|---|---|---|
| Host | `bm-eu-p1` | `bm-eu-a1` | `sahil-server` |
| Process | `bm` | `bm` | `agave-validator` |
| PID | 1225503 | 1257538 | 647609 |
| Checkout / RPC version | `b319bbdab1d814ae7e50bf0e1cf8ef023256caa2` | `aa378bea37cbdfc9d8b8a7cc08d73f1ba24b4720` | 4.2.1 |
| Logical CPUs | 12 | 16 | 16 |
| Usable RAM | 31.342 GiB | 62.794 GiB | 62.799 GiB |
| Swap configured | None | None | None |
| Account read-cache setting | 4 GiB | 4 GiB | `1GB,1.1GB` |
| Accounts DB write-cache setting | — | — | `1Gi` |

Both bm checkouts were clean. Executable inode checks matched `/proc/PID/exe`
to the on-disk path on all hosts. Paths were
`/home/bm/prototype/target/release/bm` on P1/A1 and
`/home/aniket/.cargo/bin/agave-validator` on Sahil. Checkout revision is not an
independent embedded-binary revision attestation. Agave RPC reported feature set
565236538; its source commit was not established. All three inspected hosts
reported kernel `6.12.107+deb13-amd64`.

P1's first concurrent collection attempt around 01:10:14 UTC found no `bm`
process. At 01:11:24 it had the new PID above on clean `b319bbd`, in tmux
`bm-p1-b319bbd:1.1`. A1 remained PID1257538, with `make` in `0:1.1`. The full
three-host sample was repeated at 01:12:20. The observer did not stop, start,
build, or modify any process or remote checkout. The cause and clean-shutdown
status of P1's intervening restart were not established by this inspection.

### Runtime flags and paths

P1 and A1 both used:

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

Environment-only experiment settings were not inspected. Thus P1's revision
does not establish whether its opt-in byte-ranking experiment was enabled.

Agave used non-voting mode, `--no-xdp`, `--no-port-check`, a configured
Yellowstone plugin, `--accounts-index-limit minimal`, one TVU receive thread,
one retransmit thread, `--limit-ledger-size 50000000`, and disabled banking trace.
RPC used port8100, private-RPC mode, four threads and two blocking threads.
Gossip used port8002 and dynamic ports8001–8032 with the five mainnet-beta
entrypoints. Its ledger, accounts, accounts-index, snapshots and tower paths
were under `/home/aniket/.agave/`. The command-line log was
`/home/aniket/.agave/logs/validator-20260910T230143Z.log`; plugin configuration
was `/home/aniket/yellowstone.json`. Configuration and identity file contents
were not read. P1/A1 run-log files were not captured in this sample.

## Method

Three concurrent SSH sessions ran an in-memory Python sampler. No sampler files
were installed on the hosts. Identity discovery used `pgrep -x`, `/proc/PID/exe`,
`/proc/PID/cmdline`, and, for bm, `git rev-parse HEAD`, `git status --short`, and
tmux pane inspection. The sampler read:

- `/proc/PID/stat`, `/proc/PID/status`, `/proc/PID/io`;
- `/proc/meminfo`, `/proc/vmstat`, `/proc/pressure/{memory,io,cpu}`;
- the process's cgroup-v2 ancestry, including `memory.current`, `memory.max`,
  `memory.high`, and `memory.events`;
- `http://127.0.0.1:9100/metrics` on bm hosts;
- local Agave RPC at port8100: `getSlot` with processed commitment, `getHealth`,
  and `getVersion`.

Counters were sampled around a 60-second sleep using monotonic elapsed time.
PID start ticks were checked across each interval. Measured durations were
P1 60.001142s, A1 60.001185s, Sahil 60.000938s. Application endpoints were read
immediately before/after the process-counter interval, not atomically with it.
Raw collection output is in the originating agent session; the tables and exact
deltas below are the repository evidence retained from that output.

## CPU utilization and replay advancement

| Measurement | P1 | A1 | Agave |
|---|---:|---:|---:|
| Average process CPU | 339.3% | 336.9% | 1,114.9% |
| Equivalent logical CPUs busy | 3.39 | 3.37 | 11.15 |
| Fraction of exposed CPU capacity | 28.3% | 21.1% | 69.7% |
| Threads, start → end | 87 → 96 | 99 → 115 | 334 → 334 |
| Processed advancement | 103 | 141 | 341 |
| Advancement/s | 1.72 | 2.35 | 5.68 |
| CPU ticks delta (100 ticks/s) | 20,357 | 20,217 | 66,895 |

CPU is process user-plus-system CPU ticks divided by monotonic elapsed time.
100% means one logical CPU continuously occupied; it is not a physical-core
count or execution-only utilization.

| Slot measurement | Start | End |
|---|---:|---:|
| P1 `bm_replay_shadow_processed_slot` | 446019374 | 446019477 |
| A1 `bm_replay_shadow_processed_slot` | 446021478 | 446021619 |
| Agave processed RPC slot | 446022833 | 446023174 |
| P1 `bm_tip_slot` | 446028787 | 446028977 |
| A1 `bm_tip_slot` | 446028787 | 446028976 |

| Reported lag | Start | End | Change |
|---|---:|---:|---:|
| P1 `bm_replay_lag_slots` | 9420 | 9525 | +105 |
| A1 `bm_replay_lag_slots` | 7337 | 7381 | +44 |
| Agave RPC health lag | 5955 | 5803 | −152 |

The lag metrics have different definitions and sampling boundaries. They are
reported as observed, not treated as interchangeable or reconstructed from
independently sampled tip and processed gauges.

## Resident memory

Start → end, in GiB:

| Measurement | P1 | A1 | Agave |
|---|---:|---:|---:|
| Process RSS | 19.172 → 19.214 | 46.150 → 46.380 | 42.523 → 42.310 |
| Anonymous RSS | 3.845 → 5.387 | 10.591 → 10.635 | 18.959 → 18.650 |
| File-backed RSS | 15.326 → 13.827 | 35.559 → 35.744 | 23.564 → 23.660 |
| Host free RAM | 0.276 → 0.376 | 0.701 → 0.790 | 1.033 → 0.894 |
| Host `Cached` | 25.261 → 23.533 | 47.845 → 47.631 | 37.875 → 38.287 |
| Host `Shmem` | 4.251 → 4.251 | 2.126 → 2.126 | 0.869 → 0.869 |
| Host `MemAvailable` | 21.723 → 20.102 | 47.628 → 47.506 | 40.441 → 40.763 |

File-backed RSS overlaps filesystem-cache accounting; these quantities must not
be added together. `Cached` includes shared-memory/tmpfs accounting.
`MemAvailable` includes reclaimable cache and does not mean empty RAM. RSS
endpoints are snapshots, not interval averages or peaks. P1's shared-memory
usage was not attributed to individual objects.

All inspected process cgroups and non-root ancestors had `memory.max=max` and
`memory.high=max`. No cgroup ceiling or high-water throttling threshold was
found. Process tmux-scope charges at inspection were 27,203,887,104 bytes on P1,
64,696,672,256 on A1, and 64,053,829,632 on Sahil; these include accounting beyond
process RSS and are not additional memory to add to RSS.

## Storage activity and page-cache turnover

| Measurement | P1 | A1 | Agave |
|---|---:|---:|---:|
| Process storage reads, MiB/s | 64.79 | 27.29 | 52.58 |
| Process `write_bytes`, MiB/s | 12.00 | 23.50 | 262.16 |
| Process major faults/s | 627 | 431 | 50,714 |
| Host file refaults/s | 10,541 | 6,843 | 13,390 |
| Host background reclaimed pages/s | 24,144 | 8,305 | 18,240 |
| Direct reclaimed pages, delta | 0 | 0 | 0 |
| `allocstall_normal`, delta | 0 | 0 | 0 |
| `allocstall_movable`, delta | 2 | 1 | 1 |
| Host OOM kills, delta | 0 | 0 | 0 |

Exact interval deltas:

| Counter | P1 | A1 | Agave |
|---|---:|---:|---:|
| Process `read_bytes` | 4,076,351,488 | 1,717,112,832 | 3,308,347,392 |
| Process `write_bytes` | 754,774,016 | 1,478,406,144 | 16,493,780,992 |
| Process `cancelled_write_bytes` | 398,888,960 | 1,018,531,840 | 7,231,057,920 |
| Process major faults | 37,646 | 25,833 | 3,042,888 |
| Host `workingset_refault_file` | 632,447 | 410,614 | 803,417 |
| Host `pgsteal_kswapd` | 1,448,669 | 498,280 | 1,094,400 |

Process write accounting is not completed device throughput; cancellation
accounting was nonzero. Major faults, refaults and read bytes are distinct
counters, not one-to-one measures of disk requests or unique pages. Agave's
large major-fault count is reported directly from `/proc/PID/stat`; this sample
does not identify its call-path cause. Host refaults are not attributed solely
to account storage.

### Host pressure-stall fractions

PSI cumulative microsecond deltas divided by elapsed microseconds:

| Pressure | P1 | A1 | Agave |
|---|---:|---:|---:|
| Memory `some` | 0.57% | 0.21% | 0.31% |
| Memory `full` | 0.49% | 0.18% | 0.29% |
| I/O `some` | 2.95% | 0.95% | 13.66% |
| I/O `full` | 2.45% | 0.80% | 7.55% |
| CPU `some` | 10.80% | 7.87% | 36.34% |

These are host-wide pressure fractions, not replay-time fractions or CPU
utilization. Memory/I/O `some` microsecond deltas were 344499/1768468 on P1,
126467/572788 on A1, and 185425/8193471 on Sahil.

## bm account read cache

| Measurement | P1 | A1 |
|---|---:|---:|
| Configured budget | 4 GiB | 4 GiB |
| Accounted bytes, start | 333,068,000 | 2,510,544,258 |
| Accounted bytes, end | 672,780,708 | 2,514,608,726 |
| Occupancy, GiB | 0.310 → 0.627 | 2.338 → 2.342 |
| Hits, delta | 1,105,477 | 1,353,213 |
| Misses, delta | 188,847 | 178,973 |
| Interval hit rate | 85.41% | 88.32% |
| Flush seeds, delta | 208,707 | 316,873 |
| Evictions, delta | 0 | 0 |
| Eviction counter at end | 0 | 0 |

Hit rate is delta hits / (delta hits + delta misses). It covers lookups reaching
this cache, excluding earlier overlay resolution. Neither cache reached its
configured budget. P1 showed substantial cache population after restart.

## Runtime accounting and limitations

- `bm_bankhash_computed_unreconciled_total` remained 1→1 on P1 and 6→6 on A1.
- Agave health remained behind the cluster, with its reported deficit shrinking.
- No host OOM kills occurred during the interval. Sahil's parent `user.slice`
  had six historical cumulative OOM kills; these are not attributed to this
  process or interval.
- Process start identities remained stable across the final sample. This is not
  a complete correctness, clean-stop, persistence, or restartability validation.
- Processes replayed different slot ranges and were not normalized by transaction
  count or workload. Agave totals include plugin, RPC, ledger and validator work.
- P1's early post-restart warming and different revision prevent treating this
  as a same-build 32-versus-64-GiB comparison. Bootstrap phase/stage series were
  not returned by the selected metrics filter; observed processed advancement
  establishes replay activity, not a complete lifecycle-phase trace.
- These are short observations, not sustained acceptance or causal attribution.

**Observed result:** Agave occupied substantially more CPU and reduced its lag.
Both bm processes occupied approximately 3.4 logical CPUs and accumulated lag.
All three hosts used substantial RAM for file caching and exhibited cache
turnover.
