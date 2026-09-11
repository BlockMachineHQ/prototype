# Flush service and delta overwrite — 2026-09-11

## Observed flush cost

After the [shared-read rebase](2026-09-11-shared-read-rebase.md), P1 clean-stopped
4e122fd at05:50:41UTC and verified checkpoint SHA256
`dbcde0d13e24b73de46f9e1759b9b7056a3fe1d0d3a5514c8bd099a30ad7cd68`.
Linux gate passed9973d4b; resumed same store in `bm-p1-9973d4b`, PID1746530,
log `bm-20260911T055251Z.log`, with existing cache settings plus
`BM_FLUSH_SEED_TIMING=1`. A1 remained4e122fd, PID2023262, log
`bm-20260911T051143Z.log`, tmux `bm-a1-4e122fd`.

P1 artifact `logs/sample-flush-diagnostic-1.json`,05:55:50–06:00:50UTC,
advanced1068/300.088s=3.559/s, lag-121. Unreconciled+2; mismatch/prefetch/flush0.
Worker stage means over1060 reached requests (feed publication cadence explains
the differing root denominator):

| Stage | ms/request |
|---|---:|
| worker_total |34.368|
| commit |30.305|
| cleanup, inclusive |3.748|
| cache_seed, nested in cleanup |2.958|
| hot_lock_wait |0.000186|
| prepare |0.112|
| teardown |0.194|
| send |0.0153|
| submit, includes send |0.0864|
| barrier send_to_resume |0.0800|

Commit is~88% of worker service. Nested stages are not additive. Per-account
seed clocks were enabled; instrumentation overhead was not independently isolated.

## Stable-thread profile

Captured only P1 bmReplayFlush TID1746564 with `sudo -n perf record
--proc-map-timeout60000 -e cpu-clock -F199 --call-graph dwarf,8192 -t TID`
(actual command uses separated option values),60s, output
`logs/perf-flush-9973d4b.data`:868 samples,88.199MB, zero lost samples.
Children-inclusive CPU samples: commit79.84%, Delta::put54.49%, user-address
fault path32.37%, encode13.48%, base lookup10.25%, free_old9.10%, unlink5.65%,
cache.store14.52%. These overlap, are low-sample CPU evidence, not wall fractions
or pure filesystem-wait measurements. They motivate removing allocation/mapping
churn; they do not establish unconditional per-root fsync.

At06:06UTC both checkouts/process identities matched, mismatch/prefetch/flush0,
unreconciled28/32; retained6.882/6.774GB. P1 lag7389, A1 lag5917. A1's separate
05:52–05:57 sample advanced3.656/s, lag-150; earlier ten-minute rates were mixed.
No sustained universal speed acceptance claimed.

## Candidate: retain eligible allocations

`Delta::get` holds its index read guard while copying a complete record into owned
data. The new put path takes the same index write guard across byte overwrite
and size publication. Slabs require matching class and width; dedicated segments
require the same encoded allocation size. All other cases use the old allocation
path. Old owned reader results remain unchanged. Index/segment guards drop before
allocator accounting, preserving lock order. Alive bytes update exactly; occupancy,
capacity and account count remain. Allocation/free-list counters still count actual
allocations/pops, not in-place replacements.

Existing single-writer production contract applies; this is not multiwriter-safe
accounting or crash-atomic record replacement. Store dirty marking precedes mutation,
and clean persistence follows flush-worker join. On-disk layouts/pins/caps unchanged.
Independent source review GO under that existing contract.

## Local measurement and validation

Five alternating old-control/new release pairs, real workspace-backed files on
macOS, stable pre-encoded warm keys, initialization excluded. Write-wall medians:

| Workload | Writes | Old ms | New ms |
|---|---:|---:|---:|
|1024 keys,0–32768B data|1,310,720|249.89|210.92|
|8 keys,2MiB data|256|1371.35|9.63|
|40 keys,165B–2MiB equally distributed|1280|1396.51|9.61|

Final segment flush timed separately: old/new12.53/12.77ms,3.76/3.48ms,
8.76/4.29ms. Large-record benefit reflects avoided file creation/sync/unlink and
mapping churn; actual Linux fallocate, reader contention, fallback-heavy workloads
and mainnet improvement remain unmeasured.

Full local `make gate`:470 replay passed,4 ignored;46 store passed,1 ignored.
Tests cover complete concurrent versions, retained copies, same-class size changes,
placement fallbacks, deletes/reinsert, accounting, old-format restore, clean
checkpoint/reopen and dirty refusal. Benchmark command:
`cargo test -p bm-store --release benchmark_same_allocation_overwrite -- --ignored --nocapture`.
P1 Linux benchmark/canary pending.

## Linux and live validation

P1 clean-stopped9973d4b06:24:15UTC, verified checkpoint SHA256
`38f0b6e1f89e7e20c458941abcaaffb4d16f39c000ea2b843310420bfc0de6ae`.
Full Linux gate and explicit disk-backed benchmark passed84ee9ba, then same-store
resume in `bm-p1-84ee9ba`, with seed timing1, multiplier3 and byte ranking1.
A1 clean-stopped4e122fd06:40:52UTC, checkpoint SHA256
`34d67d3e27f149e1291474330cb4fa27956acd43d45658eb156a741c42d208be`;
Linux gate/resume84ee9ba in `bm-a1-84ee9ba`, multiplier3, default ranking and
seed timing disabled. No store rotation or schema/pin/cap change.

P1 benchmark five pairs all improved. Median write times old/new:
slab424.526/356.822ms (~16% lower), dedicated647.952/24.819ms,
mixed678.121/25.707ms. Counts/capacity/output assertions passed. Log
`logs/benchmark-delta-84ee9ba.txt`; gate `logs/gate-84ee9ba.txt`.

P1 `sample-delta-p1-after-1.json`06:29–06:39UTC:3.110/s, lag+42,
matched+1847, unreconciled+3, mismatch/prefetch/flush0. Mean commit14.273ms,
worker18.572ms, cleanup3.965ms over1848 reached requests, versus earlier
30.305/34.368/3.748ms. Allocations123964 for4,837,681 cache-seeded writes,
versus earlier2,639,483 allocations for2,639,483 seeds. Requests/workload differ;
stage reduction and fixture wins do not establish full causal throughput gain.
Root wall fell to~50ms/root while candidate wall increased to~270ms/advanced slot.

P1 `sample-delta-p1-after-2.json`06:41–06:51UTC:2.950/s, lag+127,
matched+1757, unreconciled36→40. A1 `sample-delta-a1-after-1.json`06:46–06:56UTC:
3.607/s, lag-260, matched+2180, unreconciled40→45. Both zero mismatch,
prefetch and flush errors. End retained6.783/7.080GB. A1's earlier control
`sample-delta-a1-control-1.json`06:25–06:35 measured3.347/s, lag-104; these
are not identical executed slot ranges.

Operator explicitly requested a fresh research agent weighing all landed changes
and measurements, then continuing the loop until tip while they are offline.
No completed tip-hold or sustained throughput acceptance is claimed yet.
