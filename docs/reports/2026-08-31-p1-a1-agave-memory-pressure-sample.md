# P1/A1 bm and Agave memory-pressure sample

## Scope

This report preserves a bounded read-only observation made on 2026-08-31. It
compares live bm processes on the 32-GB-class P1 host and 64-GB-class A1 host
with Agave plus Yellowstone on a borrowed, external 64-GB-class host. No process,
checkout, runtime state, firewall, service, or package was changed.

This is not a controlled benchmark. The bm revisions, launch flags, bootstrap
state, host kernel, and runtime age differ; Agave has a different account store,
service surface, and launch profile. The sample can establish observed resource
behavior under the named conditions, but it cannot prove general performance or
causality.

## Identities and conditions

| Runtime | Revision | Host | Launch qualification |
|---|---|---|---|
| P1 bm | `22e48a4cac95cfc034172a22e7d5cec52066ee1d` | 12 vCPU, 33,653,678,080 bytes RAM, no swap, 1-TB disk | Clean `v0.1-fanout` checkout; `--fresh-snapshot`; 4-GiB read cache |
| A1 bm | `a8f18b45e960e28468fc312a03cccc2848d2c7a0` | 16 vCPU, 67,425,071,104 bytes RAM, no swap, 2-TB disk | `v0.1-fanout`; existing Makefile modifications selected an 8-GiB read cache and omitted `--fresh-snapshot` |
| Agave + Yellowstone | Agave `4.2.1 @ c4b48df9`; Yellowstone `5e76c224f693ddb71ee442aa55372a9c4a5f9cee` | 16 vCPU, 67,429,814,272 bytes RAM, no swap, 2-TB disk | `--no-voting`; 25-GB account-index limit; constrained account caches; Yellowstone Geyser loaded |

P1 ran Debian 13 kernel `6.12.107+deb13-amd64`. A1 and the comparison host ran
Debian 13 kernel `6.12.101+deb13-amd64`. All three were Netcup KVM guests backed
by AMD EPYC 9645 CPUs and one NUMA node.

The external comparison host is evidence for this report only. It is not a bm
development host, standing-access resource, or dependency. Identity files,
Yellowstone configuration, credentials, and ledger contents were not read.
The A1 store was not classified, and this observation does not authorize its
reuse or replacement.

## Method

The aligned system sample began at approximately `2026-08-31T11:06:32Z` for bm
and `2026-08-31T11:10:40Z` for Agave. Each command sampled at five-second
intervals for 12 intervals:

```sh
pidstat -r -u -d -p <pid> 5 12
sar -B 5 12
iostat -xz 5 12
```

Host-local `pidstat`, `sar`, and `iostat` headers used each machine's local time;
the explicit UTC timestamp preceding each capture is authoritative. Process
arguments, `free -b`, `lscpu`, `lsblk`, `df`, tmux panes, worktree state, active
nftables rules, and listening sockets were inspected read-only.

Bm Prometheus gauges were sampled before and after the resource window. Local
JSON-RPC `getSlot` was then sampled twice about 84-85 seconds apart. Agave
`getHealth` returned `ok`. The slot progression only shows that each process
advanced during the interval: bm's current local commitment model is not Solana
commitment parity, so these values are not a commitment-equivalence test.

## Results

| Measure, 60-second average | P1 bm | A1 bm | Agave + Yellowstone |
|---|---:|---:|---:|
| Process RSS | 23.15 GiB | 48.35 GiB | 46.48 GiB |
| Host-memory share | 73.87% | 77.00% | 74.01% |
| Process CPU | 335.98% | 311.52% | 597.82% |
| Minor faults/s | 30,473.50 | 36,929.37 | 23,764.52 |
| Major faults/s | 447.37 | 203.13 | 3,008.12 |
| Process reads | 44.30 MiB/s | 14.72 MiB/s | 12.99 MiB/s |
| Process writes | 18.08 MiB/s | 17.87 MiB/s | 48.99 MiB/s |
| Kernel direct-reclaim scans/s | 13,540.02 | 4,297.58 | 4,985.40 |
| Kernel reclaimed pages/s | 22,899.80 | 7,073.97 | 9,970.80 |

P1 performed direct reclaim in every five-second interval. Its block device read
latency remained about 0.44-0.53 ms, utilization ranged about 13-29%, and host
iowait stayed about 1.1-2.3%. The observed constraint was therefore persistent
memory/page-cache churn, not a saturated block device.

A1 had zero reclaim in ten of twelve intervals and two short reclaim bursts. Its
device utilization was generally about 4-12%, with one interval near 19%, and
iowait remained below 1%. Under this sample the larger host supplied materially
more page-cache headroom even though bm's RSS was larger.

Agave generated substantially more major faults and used about twice bm's CPU.
It also had bursty write traffic and reclaim in four intervals, with device
utilization reaching about 52%. This prevents using major-fault count alone as a
proxy for tip performance and does not support a claim that bm is faster than
Agave under equal RSS.

## Replay progress

| Runtime | First slot | Second slot | Elapsed | Advance | Approximate rate |
|---|---:|---:|---:|---:|---:|
| P1 bm | `443137028` | `443137287` | 84 s | 259 | 3.08 slots/s |
| A1 bm | `443137019` | `443137277` | 85 s | 258 | 3.04 slots/s |
| Agave | `443136993` | `443137254` | 85 s | 261 | 3.07 slots/s |

P1's bm lag gauge moved from `0` to `2`; A1 remained at `8`. The corresponding
bm replay-rate gauges were approximately 3.15-3.18 slots/s on P1 and 3.09-3.18
slots/s on A1. Both reported zero bank-hash mismatches and zero shred-prefetch
faults during inspection.

The bounded interval did not capture a decisive P1 tip-loss episode. It does
support the operator's longer-run observation that the 32-GB-class host has less
headroom: P1 continuously reclaimed page cache and read about three times as much
data as A1 bm to service its working set. Longer aligned evidence is required to
attribute a lag episode to that pressure.

## Implications

- P1 remains suitable for gates, tests, and non-soak diagnostics, but it is not
  the acceptance-soak envelope.
- A1 is the default sustained-soak host and the basis for bm's 64-GB-class
  planning envelope. That capacity is not a hard RSS ceiling.
- Lower slot times increase work admitted per wall-clock interval. The operator
  has observed higher major-page-fault pressure as slot timing falls; this sample
  preserves a current pressure baseline but does not isolate slot time as the
  cause.
- The tentative observer-bank design must budget speculative branches, account
  overlays, status cache, votes, fanout publication, and read-cache residency
  together and measure minor/major faults per frozen bank.
- A controlled Agave comparison still requires matched hardware, input window,
  snapshot, commitment semantics, runtime duration, and measurement collection.
