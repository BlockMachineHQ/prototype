# v0.1 D1 temporary bootstrap and replay analysis

> **TERMINAL UPDATE:** This report captures the run while it was live. The same
> process later halted at slot `439693172` on a recurrent missing/inactive-ALT
> fatal; see the [terminal report](2026-08-16-v01-d1-missing-alt-fatal.md).

- **Date:** 2026-08-16 UTC
- **Host:** `bm-eu-d1`, Netcup Nuremberg, 12 vCPU, 31 GiB RAM, no swap
- **Build:** `v0.1 @ d47a66366fd3f8a8919798ff42a11672df5f2f08`
- **Binary SHA-256:** `7306214408150995ed31d5ca536f70b8033ecce203d61409b4f1048a61706a79`
- **Ingress:** F1 Jito fanout to D1 UDP 8001; gossip on UDP 8002; repair enabled
- **Process:** tmux `v01-temp-d47a663`, PID 73107, no timeout, watchdog, or restart
- **Log:** `/home/bm/logs/v01-temp-d47a663.log`
- **Result at capture:** running; temporary evidence only, not an acceptance run

## Executive result

D1 found a fast gossip snapshot peer (`51.89.11.213:8899`) and sustained about
160 MB/s over the initial full-snapshot sample. The process started at 15:30:37,
built the base index by 15:47:30, passed the manifest-seeded bank-hash self-check
at slot `439669807` at 15:48:41, and replayed its first child at 15:49:19.

At the 16:42:06 synchronized feed sample, replay had executed through
`439676972`:

```text
7166 computed = 7165 matched/reconciled + 0 explicitly unreconciled + 1 pending
```

`mismatched=0` means among oracle-reconciled slots on exact build `d47a663`, D1,
F1 Jito ingress, over the observed produced-block range
`439669808..=439676972`. It does not establish contiguous oracle coverage beyond
the explicit accounting above and does not close audit P0-1 or P0-2.

The Grafana analysis rejects repair/window locking as the replay-rate cause.
Replay rate followed slot execution cost: heavier transaction/entry windows also
had narrower account-conflict DAGs, lower realized parallelism, and higher
execute wall. Account locality contributed, but cache capacity did not bind: the
8-GiB read cache had zero evictions during the sampled interval. The remaining
unexplained variance is chiefly per-slot compute/program mix and account shape,
which bm does not currently export.

## Run configuration

The temporary profile deliberately exchanged shred residency for replay cache:

| Setting | Value |
|---|---:|
| `REPLAY_READ_CACHE_BYTES` | 8 GiB |
| `SHRED_RAM_SLOTS` | 4096 |
| `SHRED_RAM_BYTES` | 4 GiB |
| Replay handlers | 10 |
| Snapshot peer floor | default 200 KB/s |
| Repair | enabled, UDP 9001 |
| Metrics | `152.53.86.48:9100` |

At 16:42 the resident shred set was about 1.70 GB across 1,081 slots, disk
overflow was zero, promotions and prefetch faults were zero, and process RSS was
about 23.4 GB. This is a point sample, not a memory-envelope acceptance result.

## Grafana method

The primary analysis used Prometheus source `grafanacloud-prom`, instance
`bm-eu-d1`, two-minute `rate()` windows, and 15- or 30-second query steps. The
newest two minutes were excluded from conclusions because Alloy remote-write
delay makes a trailing rate window decay before its samples arrive. Direct D1
logs confirmed uninterrupted replay where the newest Grafana edge temporarily
looked like a stop.

The samples are rolling and overlap; they are observations of aligned trends,
not independent statistical trials. Per-slot values divide stage counters by
`rate(bm_replay_slots_total)` over the same window.

Dashboard links:

- [Full D1 run](https://keenrocket2582.grafana.net/d/bm-substrate?from=1786894200000&to=now&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Replay output and workload, 15:50-16:20](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1013&from=1786895400000&to=1786897200000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Parallelism and load, 15:50-16:20](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1014&from=1786895400000&to=1786897200000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Per-slot wall cost, 15:50-16:20](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1015&from=1786895400000&to=1786897200000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Replay output and workload, 16:20-16:35](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1013&from=1786897200000&to=1786898100000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Parallelism and load, 16:20-16:35](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1014&from=1786897200000&to=1786898100000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)
- [Per-slot wall cost, 16:20-16:35](https://keenrocket2582.grafana.net/d/bm-substrate?viewPanel=1015&from=1786897200000&to=1786898100000&var-DS_PROMETHEUS=grafanacloud-prom&var-instance=bm-eu-d1)

## Rate transitions

The first sample set captured two slowdown/recovery cycles:

| UTC | Replay | Tx/slot | Entries/slot | Execute wall | DAG ceiling | Realized | Cache hit | Load fraction |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 15:52:38 | 2.80/s | 1,556 | 1,532 | 322 ms | 2.60x | 2.05x | 77.8% | 36.1% |
| 15:56:53 | 1.63/s | 1,837 | 1,675 | 526 ms | 2.14x | 1.71x | 78.2% | 32.2% |
| 16:04:38 | 2.83/s | 1,521 | 1,481 | 327 ms | 2.65x | 1.97x | 75.5% | 31.4% |
| 16:10:53 | 1.92/s | 1,843 | 1,736 | 457 ms | 2.29x | 1.77x | 73.6% | 30.6% |
| 16:17:08 | 2.44/s | 1,555 | 1,520 | 365 ms | 2.62x | 1.92x | 80.2% | 30.1% |

The additional 16:20-16:33 set added 27 thirty-second rolling samples:

| UTC | Replay | Tx/slot | Entries/slot | Execute wall | DAG ceiling | Realized | Cache hit | Load fraction |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 16:21:30 | 2.54/s | 1,522 | 1,490 | 336 ms | 2.74x | 2.02x | 77.7% | 30.4% |
| 16:25:30 | 2.10/s | 1,802 | 1,701 | 402 ms | 2.51x | 1.89x | 73.3% | 31.3% |
| 16:29:30 | 2.50/s | 1,727 | 1,668 | 367 ms | 2.41x | 1.82x | 73.0% | 30.3% |
| 16:31:30 | 2.03/s | 1,844 | 1,687 | 411 ms | 2.37x | 1.79x | 71.9% | 31.2% |
| 16:33:00 | 2.23/s | 1,737 | 1,679 | 383 ms | 2.56x | 1.90x | 73.4% | 32.0% |

### What changed when replay fell

Across the repeated transitions:

- Transactions per slot rose about 18-21% in the clearest slow windows.
- Entries per slot rose about 9-17%.
- Execute wall rose about 40-63%, more than raw transaction count.
- The weighted entry-conflict DAG ceiling narrowed from roughly 2.6-2.7x to
  2.1-2.5x.
- Realized parallelism fell from roughly 2.0x to 1.7-1.9x.

The nonlinear wall increase means block size alone is insufficient. Heavier
windows also contained less parallelizable or individually more expensive work.

### What changed when replay recovered

- Transaction and entry counts generally returned toward 1,500-1,700 per slot.
- Execute wall returned toward 325-365 ms/slot in the clearest recoveries.
- DAG ceiling widened and realized parallelism improved.
- Cache locality improved during some, but not all, recoveries.

The 16:29 recovery is important: replay returned to 2.50/s despite a modest
2.41x DAG ceiling and about 1,727 tx/slot. Its 367 ms execute wall shows those
transactions were cheaper than similarly sized neighboring windows. bm does not
export consumed compute units, program mix, or outcome classes, so that residual
cannot yet be attributed precisely.

## Rejected explanations

### Repair/window locking

`take_slot` includes waiting for the shared shred-window mutex and deshredding.
It stayed around 2-3 ms/slot in the primary analysis, versus roughly 325-525 ms
of execute wall. Repair ranged from about 400 to 1,665 requests/s without a
consistent relationship to replay rate. Repair insert drops stayed zero; queue
depth was normally zero with brief bursts; promotions and prefetch faults stayed
zero.

Repair still consumes CPU and memory bandwidth, but the observed replay-rate
changes were not repair-lock stalls.

### Confirmation or block starvation

During the analyzed capacity windows:

- `gate_waiting` and parent stall were zero.
- First gap above the frontier was zero in synchronized feed samples.
- Roughly 700-1,000 complete slots remained buffered.
- Frontier stall was effectively zero between completed slots.

Replay had work and permission to execute it. The process was execution-bound.

### Read-cache capacity

Cache hit ratio varied roughly 71-80%, but the 8-GiB cache recorded zero
evictions. Falling hit ratio therefore represented changing account locality,
not an exhausted cache budget. Load fraction remained around 29-35% in the
extended window. Account loading mattered, but it did not spike enough to explain
every slowdown and even improved during the first large rate collapse.

### Commit, feed dispatch, and persistent flush

In the extended sample, summed handler commit stayed around 54-62 ms/slot,
apply-writes around 36-42 ms/slot, and feed dispatch around 8-9% of execute wall.
These moved much less than execute wall. Overlay flush backlog was usually zero
with isolated one-slot samples, flush error stayed zero, and durable slot rate
continued to track replay.

### The apparent newest-edge stop

Grafana briefly showed replay rate decaying toward zero while `up=1`. This was
the newest remote-write edge: rate windows had advanced beyond the latest shipped
counter samples. D1 logs showed continuous slot completion through the same wall
time. Operational decisions must exclude the newest two minutes or use direct
host evidence when remote-write freshness is uncertain.

## What the current metrics establish

The best-supported causal chain is:

```text
slot program/account workload
  + account-conflict topology
  + account locality
    -> summed SVM work and runnable DAG width
    -> execute wall per produced block
    -> replay blocks/s
```

Ten configured handlers do not imply ten-way execution. The measured DAG exposed
only about 2.1-3.0x theoretical parallelism in these windows, and bm realized
about 1.7-2.2x. More handlers cannot break the longest shared-account conflict
chain.

## Agave comparison

The claim that Agave moves at 5 slots/s must be normalized to the exact slot
range and counting definition. `bm_replay_slots_total` counts replayed produced
blocks; a rate derived from Agave frontier slot-number delta can include skipped
slots. Fork count, handler configuration, cache warmth, and block workload must
also match.

There is no demonstrated hard 2 slots/s bm ceiling: this same schema-v10 product
line previously reported 5.494 slots/s on D1 during a different recovery window
([schema-v10 terminal report](2026-08-12-p1-d1-schema-v10-terminal.md)). That does
not prove capacity on the current heavier range; it proves workload normalization
is mandatory.

Remaining Agave mechanisms/differences, ranked for likely relevance:

1. **Concurrent account backend shape.** Agave uses a highly sharded write cache,
   read cache, and resident account index. bm takes a global hot-overlay read lock
   before a 1,024-mutex-shard cache and materializes mmap-base misses. Current
   aggregate load timing does not split those costs.
2. **Persistent unified-scheduler pool.** Agave retains scheduler/handler threads
   and usage-queue state across banks. bm creates scoped handlers and scheduler
   queues per slot.
3. **Sharded commit path.** bm handler commits converge on global bank-hash,
   pending-slot, and hot-overlay locks. Existing summed commit timing does not
   expose lock wait separately.
4. **Transaction task granularity.** Agave schedules individual transactions;
   bm schedules entry lock-set unions. Historical bm measurement found only a
   5-6% tx-DAG advantage on then-current mainnet entry shapes, so this cannot be
   assigned a 2.5x gain without remeasurement.
5. **Incremental `ConfirmationProgress` replay.** Agave executes complete shred
   ranges before a slot is full. This helps live-edge latency, but not the sampled
   deep-buffered catch-up interval where hundreds of complete slots were ready.

Already matched mechanisms include shared SVM program caching,
`limit_to_load_programs=false`, handler-side commit, continuous FIFO dataflow,
PoH/signature verification overlap, load-time lattice-parent capture, the
parallel 128-account lattice fold, and a read-only account cache.

Missing fidelity checks such as status-cache restore, complete admission checks,
block cost limits, and duplicate handling would add work. Their absence cannot
explain bm being slower.

## Uncounted factors

The current dashboard cannot fully explain per-slot execution variance because
it lacks:

- consumed compute units per slot/transaction;
- program mix and BPF/builtin/precompile classification;
- success, early-failure, fees-only, and rollback counts;
- signatures, precompile calls, ALT lookups, loaded account counts and bytes;
- unique and writable account counts;
- scheduler runnable/blocked/running integrals and handler utilization;
- per-entry task-duration distribution and critical-path account identities;
- program-cache hits, misses, cooperative waits, JIT/verification, and evictions;
- hot-overlay, cache-shard, base-index, mmap/materialization, pending-slot, and
  bank-hash lock wait split;
- minor/major mmap faults, CPU frequency, hypervisor steal, memory bandwidth,
  allocator contention, and disk writeback aligned to replay windows;
- CPU interference from block verification, FEC, repair, vote harvest, DAG
  statistics, overlay flush, cache eviction, metrics, and logging;
- the cost of one `INFO` `slot replayed` line per block through tmux and `tee`;
- hot-path instrumentation overhead (`Instant` plus atomics per callback load).

The highest-value next instrumentation is per-slot compute units/program class,
account counts/bytes, and scheduler runnable width. It should be bounded and
low-cardinality: do not place program IDs or account keys into Prometheus labels.
Next, split account and commit lock wait from useful work, add program-cache
counters, and align host CPU/fault/writeback data. Logging and instrumentation
overhead require a disposable A/B, not a live change to this run.

## Operational disposition

The process remains a disposable unattended probe. It has no automatic restart;
an exit or OOM must leave it stopped. A fatal halt or mismatch must not publish a
checkpoint. No acceptance checkbox is closed by this report. Preserve the log
and Grafana interval if the run terminates; update `PROGRESS.md` with terminal
classification rather than appending corrections to this evidence snapshot.
