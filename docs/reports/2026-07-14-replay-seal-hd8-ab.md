# Replay-seal T3 worker split: 8-GiB A-HD-A

- **Date:** 2026-07-14
- **Host-tested code:** `656b90a`
- **Base:** `wip@6d92601`
- **Agave:** 4.1.1 fork `bm-4.1-shred-exports@d0c32ce4`
- **Host:** Nuremberg, 12-vCPU AMD EPYC 9645, 31 GiB RAM
- **Ingress:** Jito ShredStream loopback `127.0.0.1:8001`
- **Binary SHA-256:** `7f6b779db0c07b4679971d9ddd9856cb50c658fa0dd021b845a7a21db573bdf7`
- **Replay epoch:** 1001

## Verdict

**Keep the bounded harvest and DAG workers default-on; make cross-slot prep
explicit opt-in by defaulting `REPLAY_PREP_DEPTH` to zero. Keep the portable read
cache default at 4 GiB and use 8 GiB as a host override.**

With prep disabled throughout, the combined harvest+DAG worker path sustained
4.230 slots/s over 317 seconds versus inline controls at 3.868 and 3.760. It was
10.9% above the controls' 3.814 slots/s mean; the alternative entries/s and
transactions/s rates still favored the workers by 6.2% and 8.1%, respectively.
The worker window had lighter, more parallelizable slots, so this is directional
combined-path evidence, not a causal 10.9% claim and not separate attribution to
harvest versus DAG.

The earlier depth-16 bundle did not improve net throughput and discarded 291
prepared results. That evidence plus this split selects prep depth zero as the
production default while retaining `REPLAY_PREP_DEPTH=16` as an experiment.
The host artifact predates the default-only source edit but ran the selected
behavior exactly through `REPLAY_PREP_DEPTH=0`. The resulting worktree passes
changed-file rustfmt, workspace all-target check, `bm-replay` 82/82, `bm` 14/14,
and a release build.

## Method

All three processes used one exact binary and persistent store lineage. Common
controls were pinned explicitly:

```text
REPLAY_READ_CACHE_BYTES=8589934592
REPLAY_EXEC_THREADS=10
REPLAY_PREP_DEPTH=0
SHRED_RAM_SLOTS=8192
SHRED_RAM_BYTES=10737418240
CHECKPOINT_INTERVAL_SLOTS=512
```

The A controls set `REPLAY_HARVEST=inline` and `REPLAY_DAG_CALC=inline`. HD left
both unset, selecting their default bounded workers. Jito, repair, and the
dataflow scheduler remained enabled. Each process started with an empty read
cache. The first scrape at or above 750 executed warm-up slots began the sample;
the 10-second scrape cadence produced a nearest aligned 317-second window. All
windows held lag at or above 4,978 and at least 442 buffered slots.

Raw host evidence:

- `/home/sol/logs/bm/seal-a8-1-656b90a-{metrics.prom,log,exit}`
- `/home/sol/logs/bm/seal-hd8-656b90a-{metrics.prom,log,exit}`
- `/home/sol/logs/bm/seal-a8-2-656b90a-{metrics.prom,log,exit}`

## Results

| Metric, 317-second delta | Inline A8-1 | Workers HD8 | Inline A8-2 |
|---|---:|---:|---:|
| UTC window | 03:06:10-03:11:27 | 03:16:49-03:22:06 | 03:27:37-03:32:54 |
| Slot range | 432764762-432765988 | 432766788-432768137 | 432769100-432770292 |
| Slots | 1,226 | 1,341 | 1,192 |
| **Slots/s** | **3.868** | **4.230** | **3.760** |
| Entries/slot | 924.5 | 914.4 | 986.7 |
| Transactions/slot | 1,298.8 | 1,302.8 | 1,377.0 |
| Entries/s | 3,575.6 | 3,868.2 | 3,710.3 |
| Transactions/s | 5,023.1 | 5,511.1 | 5,177.8 |
| Summed SVM elapsed ms/slot | 499.3 | 483.4 | 482.3 |
| Summed account-load elapsed ms/slot | 181.1 | 178.1 | 172.4 |
| Take/deshred ms/slot | 10.64 | 11.27 | 13.06 |
| Feed dispatch ms/slot | 18.69 | 18.03 | 21.34 |
| DAG calculation elapsed ms/slot | 5.24 | 4.18 | 5.90 |
| Harvest elapsed ms/slot | 6.75 | 4.47 | 7.15 |

The flanking-control means were 3.814 slots/s, 3,643.0 entries/s, and 5,100.4
transactions/s. HD8 was respectively 10.9%, 6.2%, and 8.1% higher. Entries/s and
transactions/s are alternative throughput units, not normalization for execution
cost or conflict structure. Because these are consecutive live slot ranges
rather than identical replay input, the block shape and execution-wall
differences prohibit assigning the full rate delta to the workers. They do
support keeping the existing bounded worker defaults as a combined
no-regression/directionally positive choice.

## Cache and memory

| Metric | Inline A8-1 | Workers HD8 | Inline A8-2 |
|---|---:|---:|---:|
| Primary-window cache hit fraction | 75.89% | 74.64% | 66.56% |
| Full-capture cache evictions | 0 | 0 | 0 |
| Primary-window RSS start to finish GiB | 22.86 to 24.45 | 22.24 to 22.11 | 22.33 to 23.98 |
| Full-capture maximum RSS GiB | 25.00 | 24.45 | 24.66 |
| Full-capture minimum `MemAvailable` GiB | 21.12 | 21.57 | 20.44 |
| Full-capture maximum resident-shred payload GiB | 1.45 | 1.63 | 2.42 |

The read-cache budget is not preallocated, RSS includes reclaimable file-backed
mappings, and Linux `MemAvailable` includes reclaimable cache, so RSS and
available memory are not additive. Zero evictions show no observed cache-capacity
pressure; they do not prove that the cache occupied 8 GiB or that 8 GiB
outperforms 4 GiB. There is no current-cache-bytes metric and no 4-versus-8 A/B.
The source default therefore remains 4 GiB. Nuremberg can use the explicit
8-GiB tuning override without observed memory pressure while longer runs watch
evictions, `MemAvailable`, and the hit-rate plateau.

Shred overflow and prefetch faults remained zero. Increasing the 10-GiB shred
budget has no demonstrated benefit.

## Fidelity and shutdown

| Run | Executed delta | Computed delta | Matched delta | Final accounting |
|---|---:|---:|---:|---|
| A8-1 | 2,069 | 2,069 | 2,069 | `57,414 = 57,389 + 24 + 1` |
| HD8 | 2,285 | 2,285 | 2,284 | `59,699 = 59,673 + 24 + 2` |
| A8-2 | 3,030 | 3,030 | 3,029 | `62,729 = 62,702 + 24 + 3` |

The A8-1 process delta uses the preceding lineage total of 55,345; its first
successful scrape occurred after eight slots had already executed. The
measurement-window deltas above use aligned scrapes directly.

The one-slot computed/matched delta differences are the incremented final pending
counts, not mismatches. Every run had exact vote-listener outcome accounting,
`mismatched=0`, `cluster_only=0`, `bm_fatal=0`, and zero replay-buffer drops,
repair-insert drops, shred overflow, and prefetch faults. These mismatch results
apply only among oracle-reconciled slots on code `656b90a`, the cited
host/ingress, epoch 1001, and measured slot ranges (P0-1).

All three stops published clean checkpoints and returned `rc=0`. Signal to
launcher exit was 16 seconds for A8-1, 18 seconds for HD8, and 16 seconds for
A8-2. The prior 113-second deep-burst case remains an open P0-9 blocker; these
shorter observations do not close it.

## Disposition

- Harvest worker default: **keep on**.
- DAG stats worker default: **keep on**.
- Cross-slot prep default: **change from depth 16 to depth 0**; retain explicit
  opt-in depths for future experiments.
- Read-cache portable default: **keep 4 GiB**.
- Nuremberg 32-GiB host read-cache override: **use 8 GiB**.
- Further harvest-versus-DAG isolation: optional, not a merge gate.
- Sustained 5 slots/s: **not demonstrated**; the best aligned window was 4.230.
- Promotion to `main`: still blocked by the living `PROGRESS.md` matrix.
