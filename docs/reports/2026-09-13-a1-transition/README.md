# A1 slowdown transition — 2026-09-13 UTC

## Finding

**Replay lost catch-up headroom, and completed payload/commitment retention grew.
The observations do not establish a self-amplifying physical-memory vicious cycle.**
Execution wall time is the main changing stage. Root flush-barrier time rises
later. File reclaim and refaults are real, but direct reclaim stays flat, memory
PSI is small, and refault rate actually falls across the initial loss of headroom.
Anonymous RSS growth is measured; its complete allocation-owner attribution is
missing. This is not evidence of a leak.

**Additional structural finding:** the corrected later sample recovers catch-up,
but its late gossip/commitment contraction coincides with a fixed snapshot+8192
admission boundary in the pinned live path. It must not be interpreted as healthy
lag-buffer drainage. See the admission-boundary section below.

## Identity and scope

- A1 only, PID **2689309**, start ticks **32580547**, UTC run-log start
  **00:01:59.436226**. Remote `ps` renders CEST (02:01:58).
- Clean remote revision `7e0679de99391b611533f61cf8c24039ea894aaf`.
- `/proc/2689309/exe` and `/home/bm/prototype/target/release/bm` SHA-256:
  `244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
  Matching hashes verify executable identity, not reproducible-build provenance.
- BM tmux `bm-a1-7e0679d-fresh`; log
  `/home/bm/.blockmachine/logs/bm-20260913T000159Z.log`.
- Default ledger/snapshot directories, Jito ingress, metrics loopback port9100,
  shred RAM2GiB/2048 slots, read-cache high watermark4GiB, `--fresh-snapshot`.
  `BM_REPLAY_WAIT_ATTRIBUTION` was inspected and remains unset.
- Read-only runtime inspection plus one authorized sudo perf capture. No BM
  signals, build, pull or remote configuration changes. No P1/D1 access.
  Existing A1 telemetry collector PID2689502 remains independently managed.
- Local source checkout was `d2a4fd4`; comparison against7e0679d verified the
  ownership/read-cache code cited below unchanged. Feed differences concern
  opt-in wait instrumentation; runtime exposition from7e0679d defines timings.

## Initial ten-minute series

**00:36:13.059–00:46:13.060**, elapsed600.000s. Full metrics, process status/stat,
I/O, smaps_rollup, host meminfo/vmstat/stat/PSI, and process-cgroup memory.stat,
memory.current/events/PSI, CPU/I/O PSI and membership were captured.

| Window UTC | Advanced | Processed/s | Tip/s | Tip minus processed | Execute ms/advanced slot | Root ms/slot | Flush barrier ms/slot |
|---|---:|---:|---:|---|---:|---:|---:|
| 00:36:13–00:46:13 | 1663 | **2.772** | **3.165** | **1467→1703** | 242.558 | 76.037 | 37.031 |
| 00:36:13–00:41:13 | 778 | 2.593 | 3.167 | 1467→1639 | 265.915 | 76.691 | 37.453 |
| 00:41:13–00:46:13 | 885 | 2.950 | 3.163 | 1639→1703 | 222.026 | 75.463 | 36.660 |

Feed exclusive partition per advanced slot: candidate283.648ms, root76.037ms,
maintenance0.911ms, votes0.194ms, remaining stages~0.042ms. Candidate selection
12.764ms and parent269.043ms are **nested** inside candidate; slot execution is
nested further. Slot sanitize6.978ms, admission2.192ms, prepare1.306ms,
verify-join tail0.970ms, freeze11.391ms. Root rebase9.588ms and retire11.353ms;
root-write flush37.031ms, submit7.016ms, adopt5.868ms. Verify PoH60.582ms and
signatures16.179ms overlap execution and must not be added to the feed partition.

SVM handler diagnostics (overlapping aggregate worker elapsed time, **not** a
second additive wall partition):

| Per advanced slot unless stated | First5min | Second5min |
|---|---:|---:|
| SVM call ms | 497.049 | 438.157 |
| Transaction-account load ms | 140.518 | 118.848 |
| VM inner execute ms | 245.874 | 219.445 |
| Program-cache handler ms | 29.035 | 23.797 |
| JIT compile handler ms | 12.687 | 10.649 |
| Feed dispatch serial ms, recv excluded | 14.053 | 13.441 |
| SVM-weighted transaction DAG critical path ms | 227.337 | 184.504 |
| Account callback mean µs/load | 6.294 | 6.051 |
| Transactions/advanced slot | 1237.366 | 1188.350 |

The DAG timing is a transaction-lock SVM-work floor; it does not include commits,
dispatch or verification and does not reveal why an individual worker waits.
Workload differs between subwindows, so the faster second half is not a controlled
cache experiment. `quality.json` preserves these calculations and confirms121
phase9 rows, one start identity, no source errors and no observed counter decreases.

The second half is faster despite higher anonymous RSS and a larger gap. At
00:44:13–00:45:13, throughput briefly reaches3.433/s, execution174.616ms/slot,
and gap shrinks1701→1687. The following minute falls to2.900/s,
execution232.479ms/slot and gap1703. Root work does not explain that reversal.

### Cadence deviation

The first capture has121 rows but **is not a uniformly five-second series**.
Full smaps dumps at rows0/60/120 traversed~430,000 mappings and produced~1GiB
uncompressed output. Transfer/serialization backpressure caused38.486s and77.194s
gaps after rows0/60, followed by catch-up samples as close as1.521s. Source reads
took1.494–6.623s, excluding JSON serialization/output. Mapping snapshots are
non-atomic walks, and their cost may perturb the process. No timing correction
or causal subtraction is applied. A corrected ten-minute capture without full
smaps is recorded separately below; the original evidence is preserved.

## What preceded the slowdown?

The independent pre-existing15s A1 collector bridges the earlier successful
sample to this observation. The exported rows00:25–00:37 from that collector are
summarized in `bridge-summary.json`; the raw export was removed as an
intermediate file. The following approximately60s subwindows use their recorded
monotonic times:

| UTC start–end | Processed/s | Gap | Execution ms/slot | Flush ms/slot | File refaults/s, cgroup |
|---|---:|---|---:|---:|---:|
| 00:29:08–00:30:08 | 3.779 | 1425→1389 | 164.20 | 23.24 | 7680 |
| 00:30:08–00:31:08 | 3.129 | 1389→1394 | 212.78 | 25.49 | 4862 |
| 00:31:08–00:32:08 | 2.930 | 1394→1404 | 234.61 | 23.99 | 4712 |
| 00:32:08–00:33:08 | 2.797 | 1404→1425 | 247.68 | 27.35 | 4690 |
| 00:33:08–00:34:08 | 3.063 | 1425→1433 | 219.50 | 26.45 | 5309 |
| 00:34:08–00:35:08 | 3.184 | 1433→1433 | 211.53 | 23.05 | 5379 |
| 00:35:08–00:36:08 | 2.680 | 1433→1463 | 267.23 | 25.12 | 5102 |

1. Gossip and commitment charges rise before00:29 **while gap shrinks**:
   gossip0.080→0.188GiB and commitment0.305→0.638GiB over00:25–00:29.
   This prevents treating all early vote growth as a consequence of growing lag.
2. Gossip charges then plateau around0.19GiB before the loss of headroom.
   Execution increases164→213→235→248ms/slot as headroom disappears00:30–00:33.
3. File refault rate falls~7680→4862/s at the first loss of headroom; direct
   reclaim does not increase. Memory PSI avg10 is0 at the relevant minute
   endpoints. There is no preceding observed reclaim/PSI surge supporting a
   physical-memory trigger for this transition.
4. Flush barriers are~23–27ms/slot through00:36, then~34–41ms/slot in the next
   three minutes. That increase follows the initial execution slowdown.
5. During00:36–00:46, commitment and complete-slot backlog grow with gap.
   This establishes concurrent lag-related retention, not the missing reverse
   causal link from retained bytes to slower execution.

## Physical memory versus accounted ownership

All byte values below are GiB. Reservations, logical occupancy, mapped capacity
and physical RSS are different measurements and cannot be summed as exact RSS.

| Measurement | 00:36:13 | 00:41:13 | 00:46:13 |
|---|---:|---:|---:|
| Process RSS | 47.328 | 45.822 | 47.616 |
| Process anonymous RSS | 9.564 | 10.119 | 10.265 |
| Process file RSS | 37.764 | 35.703 | 37.351 |
| Host MemAvailable | 48.400 | 47.811 | 47.667 |
| Retained reservation total | 4.448 | 4.620 | 4.599 |
| Commitment reservation | 0.646 | 0.700 | 0.716 |
| Gossip reservation | 0.191 | 0.190 | 0.188 |
| Status-bank reservation | 0.789 | 0.842 | 0.795 |
| Scratch-write reservation | 0.490 | 0.563 | 0.579 |
| Read-cache occupancy | 1.575 | 1.654 | 1.723 |
| Resident shred payload | 1.355 | 1.496 | 1.493 |
| Delta live records | 0.401 | 0.436 | 0.468 |
| Delta occupied slabs | 0.467 | 0.511 | 0.552 |
| Delta mapped capacity | 3.450 | 3.456 | 3.459 |

Selection reservation remains1.684GiB; bank-state~0.587GiB. Retained reservations
peak4.667GiB against8GiB ceiling, below both6GiB optional soft admission and7.5GiB
high-water deferral. The largest endpoint reservation increases are scratch-write
~0.090GiB and commitment~0.070GiB; gossip decreases. Status fluctuates rather than
tracking gap monotonically. Native program memory is explicitly outside this
budget and lacks an exposed resident/allocated-byte census.

Mapping walks attribute file residency to base-index files
28.156→25.543→27.196GiB, immutable extracted account appendvecs
9.184→9.570→9.638GiB, and delta0.448→0.485→0.507GiB. Anonymous mappings account
for almost all process anonymous RSS but provide no allocator/object ownership.
The base index loses residency while account-file residency grows; file memory
is not one homogeneous account-cache pool.

### Reclaim, faults and PSI

Over600s: process minor faults **11,061,826**, major faults **220,461**;
process CPU **2.907 logical CPUs**. Process-cgroup file refaults **3,398,527**,
pages scanned **5,975,337**, reclaimed **4,285,876**; direct scan/reclaim deltas0.
Cgroup anon+711,000,064 bytes, file−760,082,432 bytes. Anonymous refaults and
swap activity0. Cgroup memory.events OOM/kill counters remain0.

Cgroup memory PSI `some` adds0.641s (**0.107%**), `full`0.478s (**0.080%**).
I/O PSI adds4.416s some/3.521s full; CPU some adds33.283s. Host memory PSI
some/full adds1.424/1.263s. High MemAvailable includes reclaimable page cache;
it does not mean file refaults are free. These counters establish file churn,
not the proportion of slot execution spent stalled on those faults.

The cgroup is `/user.slice/user-1000.slice/session-233.scope`, not a dedicated
BM-only service cgroup. `cgroup.procs` is captured on every row; cgroup statistics
include other session activity. Process fault counters isolate BM more closely.

## Buffering, views, native and read caches

- Complete slots1498→1734 (**+236**, matching gap increase); incomplete slots0–1,
  parent-stall0, frontier-stall maximum0.230s, pending promotions0. Ready-backlog
  gauges do not prove exact-parent dispatch readiness, but show no sustained
  missing-parent/repair starvation signal in this sample.
- Gossip parked records401212→393229, observed range393217–402152. The charge
  is512 bytes/record (`frozen_banks.rs::admit_gossip`); retirement follows applied
  root. It is not a count of every future vote retained elsewhere.
- Commitment charges include tallies and deduplicated intake, required frozen
  and optional future evidence. `commitment.rs::reserve_vote_bytes` and
  `note_applied_root` establish the root-relative lifetime. The exposed owner
  gauge does not separate future slots from frozen/rooted evidence. Pending
  >2/3 crossings stay0 and cannot substitute for the unseen partial tallies.
- Status reservations are charged when executed transaction statuses are
  committed (`driver.rs` status-update commit path), not gossip arrival. There is no
  measured basis to call status-bank bytes a future-gossip buffer.
- Frozen banks32, live views65, branch depth31 throughout; confirmed pending
  root29–30. No accumulating view count. Per-reader pin age/bytes and allocation
  owners behind each live view are unexposed; constant counts alone do not prove
  constant bytes or exclude a long-lived pin.
- Read-cache occupancy **39.4→43.1% of configured4GiB**; eviction delta0,
  hits+23,536,518, misses+2,584,482 (~90.1% hit fraction for this cache's lookups).
  Cache size is soft-watermark accounting, not exact heap allocation. Capacity
  comes from the verified command line; no separate capacity gauge was exposed.
- Native cache events: hits+18,673,519, misses+4012, reloads+3707,
  insertions+281, one-hit-wonders+69. Misses/advanced-slot2.483→2.350 and
  reloads/slot2.347→2.125 between halves; not escalating native reload churn.
  These are native extraction events, not transaction hit ratios. Sampling
  excludes between-bank pruning and provides no live entry/code-byte census.
- Repair requests+88164, expired+52989, responses+30168; inserted/completed
  remain3. Last targets remain near ingress, not the processed frontier.
  Per-target missing-since/completion-wait age distributions are not exposed in
  these metrics or the bounded selected logs. Expiration totals are not ages.

## Bounded CPU profile

After the initial window,00:47:23–00:47:46 including setup:

```
sudo -n perf record -F 49 -e cpu-clock -g --call-graph dwarf,8192 \
  -p 2689309 \
  -o /home/bm/.blockmachine/logs/a1-transition-20260913.perf.data -- sleep 20
```

2654 samples,41.503MB uncompressed, reported lost samples0. The20s attached
sampling completed and no perf process remained. CPU had headroom in the
preceding process sample. No profiler setting or system modification was made.
**The process map scan timed out**; two exiting task opens were ignored. This
limits attribution even with zero reported lost samples. `identity-perf.txt`
preserves flat command/DSO and symbol reports; the raw `perf.data` capture was
removed as an intermediate file before commit.
Largest resolved leaf: verification SHA-256 digest14.17% of sample weight;
verification-thread BM-binary samples25.55%, feed-binary6.56%, and
`FrozenBanks::retire` leaf1.17%. These do not identify off-CPU waits, prove a
native-cache miss cost, or attribute anonymous heap owners. `[JIT]` executable
samples must not be described as **JIT compilation** without resolved stacks.

## Corrected ten-minute, five-second series

**00:50:44.756–01:00:44.757 UTC**.121 rows, intervals **4.999392–5.000858s**,
source-read durations1.563–2.667s. Full metrics and all prior proc/cgroup/host
sources, including smaps_rollup, but no full smaps dumps and no attached perf.
Every row is phase9 with start ticks32580547; source errors and observed
counter decreases0. Metrics are fetched first; subsequent proc/cgroup reads
are not simultaneous with the metric timestamp. This window is later than the
requested initial transition, not a replacement history for the missed cadence.

| UTC window | Advanced | Processed/s | Tip/s | Gap | Execute ms/slot | Root ms/slot | Flush ms/slot |
|---|---:|---:|---:|---|---:|---:|---:|
| 00:50:45–01:00:45 | 2085 | **3.475** | **3.133** | **1651→1446** | 171.497 | 75.746 | 37.807 |
| First5min | 1040 | 3.467 | 3.153 | 1651→1557 | 171.589 | 77.173 | 38.061 |
| Second5min | 1045 | 3.483 | 3.113 | 1557→1446 | 171.405 | 74.326 | 37.554 |

Feed partition: candidate211.225ms/slot, root75.746, maintenance0.934,
votes0.096; idle0. Nested slot sanitize6.036, prepare1.302, admission1.940,
verify-join tail1.679, freeze11.477ms. Root rebase9.930, retire9.798ms.
SVM handler account-load133.772ms/slot, VM-inner190.280ms, program-cache24.043ms,
JIT compilation10.285ms, DAG141.622ms; callback7.883µs/load and1156.577tx/slot.
All worker/nested timing overlap qualifications above still apply.

One-minute advancement/execute-ms subwindows, in chronological order:
3.750/148.025,3.650/155.407,3.450/175.187,3.467/170.913,3.017/217.120,
3.167/191.994,2.967/218.421,3.683/156.077,4.367/120.279,3.233/194.610.
`summary-cadence.json` contains all stage partitions and endpoint/range values.

### Physical memory and ownership during recovery

- RSS48.439→46.231GiB; anon10.338→10.441GiB, file38.101→35.789GiB;
  MemAvailable47.619→47.350GiB. Process CPU3.277 logical CPUs;
  host idle75.8%, iowait1.03%.
- Retained reservations4.557→3.883GiB, commitment0.687→0.225GiB,
  gossip0.189→0.059GiB, status0.791→0.705GiB. Selection1.684GiB stays fixed;
  banks32/views65/depth31 stay fixed. The reservation drop is not a matching
  anonymous-RSS drop and cannot be used to account for all resident allocations.
- Read cache1.781→1.962GiB (**44.5→49.1% of4GiB**), eviction0,
  lookup hit fraction88.97%. Native misses+4773/reloads+4343/insertions+396;
  no native byte/capacity census.
- Delta live0.493→0.594GiB, occupied0.585→0.706GiB, mapped3.460→3.726GiB,
  segments145→160. These are storage occupancy/capacity, not anonymous heap.
- Complete slots1686→1472; incomplete0–1, parent-stall0, maximum frontier-stall
  0.212s. Resident shred payload1.419→1.312GiB. Repair ages/pin ages remain missing.
- Process major faults317327 (**529/s**, higher than the slower window's367/s),
  minor faults12423634. Cgroup file refaults4858747 (**8098/s**, also higher),
  scans8020740/reclaims6644988, direct scan/reclaim0. Memory PSI some/full adds
  1.147/0.849s (**0.191%/0.142%**), OOM/kill0. Cgroup I/O PSI7.075/5.838s.
  More physical file churn coexists with better replay advancement here.

### Admission-boundary confounder, source-backed

Pinned `CommitmentTracker` initializes `committed_frontier` from snapshot slot
446562972. Its intake rejects unfrozen slots above
`committed_frontier + VOTE_RETENTION_SLOTS`, where retention is8192. Only
`note_committed` advances that field. The live selected-root path calls
`note_applied_root` and `note_frozen`, neither of which updates this field;
the only non-test `note_committed` caller is `ReplayHarness::replay`, not the
live feed. Exact pinned excerpts and all callers are in `source-pinned.txt`.
This establishes a fixed live admission horizon **446571164** for this run.
The comment in `vote_listener.rs::apply_votes` claiming no replay-distance
gate disagrees with the actual tracker condition; the condition is authoritative.

Observed boundary:

| UTC | Tip proxy | Processed | Parked gossip | Cumulative feed vote ns |
|---|---:|---:|---:|---:|
| 00:56:09.757 | 446571162 | 446569629 | 398702 | 1235062574 |
| 00:56:14.757 | 446571180 | 446569641 | 399329 | 1238361139 |
| 00:56:19.757 | 446571195 | 446569655 | 396701 | 1238585758 |
| 01:00:44.757 | 446572018 | 446570572 | 123126 | 1239139830 |

Listener intake remains58513–60629 drained votes/minute around/after the
boundary, with heartbeat advancement, no new unsupported-epoch/future50k
rejections and no shadow-channel drops. Feed vote stage work becomes negligible;
parked gossip399329→123126 and commitment reservations fall as roots retire
previously admitted evidence. This is consistent with the pinned tracker rejecting
new unfrozen live-tip votes at its fixed8192 horizon, not lost network gossip.
Tracker `stale_votes` combines lower/upper-bound rejection and has no exposed
counter here; the exact rejected-vote count is therefore not measured.

Separately, optional commitment entry-headroom rejection grows306269→380340
(**+74071**) during this corrected window, despite being well below the shared
byte ceiling. It peaks in00:53:45–00:54:45 (+48819), precedes the slower
00:54:45–00:55:45 minute, and stops after the fixed horizon is crossed. This is
measured entry-cap pressure, not proof of physical-memory pressure or of a
causal throughput penalty. Required/optional intake census gauges are emitted
only on the failure path in this revision and were absent from these scrapes.

The replay recovery already exists in the first5min, before the large parking
contraction. The late retirement stage falls11.387→8.216ms/slot between halves,
consistent with less retained vote work, but execution stays~171ms/slot overall.
Neither the recovery nor the late contraction is a controlled demonstration of
a memory-driven feedback loop. This read-only task records the boundary defect;
it does not change its protocol behavior.

### Fidelity and handoff

At01:00:44: **7554 computed =7544 matched +10 pending**; mismatch,
unreconciled age-out, shred prefetch fault and flush error0. Oldest pending
slot446564026 persists from the initial window; zero age-out does not establish
complete oracle coverage. These counts also do not negate the live gossip
admission-boundary finding.

`handoff.txt` rechecks clean7e0679d, exact executable hash, live PID2689309,
BM/independent-collector tmux sessions and no perf process. The final bounded
1MiB run-log tail (kept transiently as `handoff-log.txt`, removed as an
intermediate file before commit) contained the explicit unset wait flag and no
ERROR/panicked/fatal match. Both owned ten-minute collectors completed
naturally. BM remains running in its original session.

## Evidence and reproducibility

Intermediate and auxiliary artifacts were removed before commit, following the
2026-09-12 D1 report trim: the capture/analysis helpers (`collect.py`,
`analyze.py`, `details.py`, `bridge.py`, `export.py`, `archive.py`, `finish.py`,
`intake.py`, `integrity.py`, `quality.py`, `source_evidence.py`), lossless raw
captures (`raw.jsonl.gz`, the uncompressed local `raw.jsonl`, `raw-cadence.jsonl`,
`bridge-raw.jsonl`, `perf.data.gz`), parsed series (`series.jsonl`,
`series-cadence.jsonl`), selected-log extracts (`logs-selected.json`,
`handoff-log.txt`) and the empty stderr captures. The uncompressed original
SHA-256 remains recorded in `manifest.json`. Retained artifacts:

- `summary.json`, `quality.json`: original parsed metrics, source text excluding
  full mapping dumps, mapping aggregates, all subwindow decompositions and
  offline checks.
- `summary-cadence.json`, `quality-cadence.json`: corrected five-second series
  decompositions and offline checks.
- `intake.json`, `source-pinned.txt`: minute intake deltas and pinned source
  evidence for the admission-boundary confounder.
- `bridge-summary.json`: pre-existing15s collector export summary.
- `identity-perf.txt`: flat perf command/DSO and symbol reports.
- `handoff.txt`: post-capture identity recheck.
- `manifest.json`: retained artifact sizes and SHA-256 values.

All time-series exposition is non-atomic; metric publication cadences also differ.
Processed advancement uses endpoint `bm_replay_shadow_processed_slot`, tip uses
`bm_tip_slot`; reported execution lag is a different gauge. Stage deltas are
divided by advanced slot numbers, not executed-bank count or transaction count.
Short windows retain boundary quantization and slot-workload variation. No code
tests or gate were run for this evidence-only task. Local edits are confined to
this report directory as requested.
