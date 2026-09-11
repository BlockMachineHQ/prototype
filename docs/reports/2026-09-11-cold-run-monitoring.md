# Cold-run monitoring — 2026-09-11

## Scope and identity

Read-only runtime monitoring of the [fresh cold runs](2026-09-11-fresh-cold-bootstrap-handoff.md),
from 03:58 through 04:28 UTC. Both checkouts remained clean at
`bc2f8ef648687b84e7a2967ce3c26754d31c8219`, using the existing default paths
and runtime settings. No process, checkout or runtime configuration was changed.

| Host | PID | tmux | Log basename |
|---|---:|---|---|
| P1 | 1490920 | `bm-p1-bc2f8ef-cold` | `bm-20260911T034030Z.log` |
| A1 | 1817106 | `bm-a1-bc2f8ef-cold` | `bm-20260911T034029Z.log` |

All logs and monitoring artifacts are under `/home/bm/.blockmachine/logs` on
their respective host. Both retain multiplier 3 inside the 8 GiB global retained
ceiling; P1 has byte-aware ranking enabled, A1 default ranking.

## Bootstrap passed

Both verified the same snapshot at slot **446056509**:

- Winners: **1,167,100,665**.
- Capitalization: **633830338830717747**.
- Account data length: **343950403158**, equal to the manifest.
- Bank-hash self-check: `9T8hoY5LUcbBXfs65LGieLJeyaYW3uGi4qxfYziEVCjZ`.

| Event | P1 UTC | A1 UTC |
|---|---|---|
| Account-image verification passed | 04:01:00.252634 | 03:59:53.439891 |
| Bank-hash self-check passed | 04:02:06.074690 | 04:00:35.538176 |
| First minute sample with processed advancement | 04:05:06 | 04:03:06 |

Phase 9 preceded actual advancement: both initially reported zero replayed slots
and waited at the snapshot root despite thousands of buffered future completions.
These observations do not uniquely attribute the startup wait to repair or
selection. No cold-bootstrap performance acceptance is inferred from phase alone.

During verification, both read roughly 2.2 GiB/s with about 2,200–2,400 major
faults/s. P1 used about 7.8 CPU cores, A1 11.9 in the short 03:59 pidstat sample.
Memory/I/O PSI were elevated, but fold progress continued. This was bounded
verification activity, not a detected wedge. Memory pressure subsided in replay.

## Replay measurements

Rates below use processed-slot gauge advancement over measured monotonic time,
not the smoothed log rate, transaction count or summed worker elapsed time.

| Window | P1 | A1 |
|---|---:|---:|
| 04:06:52–04:16:53 elapsed | 601.147 s | 601.033 s |
| Processed advancement | 1,469 | 1,656 |
| **Processed slots/s** | **2.444** | **2.755** |
| Lag start → end | 5,163 → 5,593 | 4,875 → 5,113 |
| 04:18:21–04:28:22 elapsed | 601.224 s | 600.955 s |
| Processed advancement | 1,545 | 1,635 |
| **Processed slots/s** | **2.570** | **2.721** |
| Lag start → end | 5,644 → 5,999 | 5,135 → 5,395 |

A1 briefly gained on tip in two minute intervals (3.329 and 3.262 slots/s), but
lost that gain later. Both full windows had increasing lag; sustained catch-up
and >=3.333 slots/s acceptance remain open. Different executed slot ranges and
P1/A1 ranking settings preclude a controlled host/policy comparison.

At the last recorded sample:

| Correctness accounting | P1 | A1 |
|---|---:|---:|
| Computed | 3,472 | 4,089 |
| Matched | 3,465 | 4,079 |
| Computed pending | 7 | 10 |
| Mismatched | 0 | 0 |
| Computed unreconciled age-outs | 0 | 0 |
| Prefetch faults / flush errors | 0 / 0 | 0 / 0 |

Computed = matched + pending at both endpoints. Pending increased during the
window; this is not complete oracle coverage or proof of indefinite correctness.

## Resources and current limiting work

Second replay window (04:18–04:28 UTC):

| Observation | P1 | A1 |
|---|---:|---:|
| Process CPU, average cores | 3.17 / 12 | 3.37 / 16 |
| Ending RSS, mapped pages included | 20.39 GiB | 43.85 GiB |
| Major faults/s | 643 | 301 |
| Sampled retained allocation range | 7.177–7.331 GB | 7.099–7.324 GB |
| Ending memory PSI some, avg10 | 0% | 0% |
| Ending I/O PSI some, avg10 | 2.18% | 0.04% |
| Feed candidate wall / elapsed | 76.50% | 76.08% |
| Feed root wall / elapsed | 23.33% | 23.56% |
| Feed idle elapsed increase | 0 | 0 |
| Stale repair-selection ticks increase | 0 | 3 |

The interval is continuously busy in candidate/root work. P1 retains greater
paging/I/O exposure, but these observations do not establish causal wall-time
attribution. Low aggregate CPU occupancy alone does not prove a lock bottleneck.
Retained accounting stayed below the unchanged 8 GiB ceiling; this is a bounded
plateau observation, not a 48-hour memory guarantee.

## Evidence and handoff

Minute-level JSONL captures on **each** host contain raw metrics, `/proc` CPU,
memory, I/O, pressure and network counters, selected log events, PID and time:

- `monitor-cold-bc2f8ef-20260911T0400.jsonl` — 04:01–04:06, including transition.
- `monitor-cold-bc2f8ef-20260911T0407.jsonl` — 04:06:52–04:16:53.
- `monitor-cold-bc2f8ef-20260911T0418.jsonl` — 04:18:21–04:28:22.

Both runs remain live. The monitoring commands completed; there is no new
background monitoring service. The separate local shared-read rebase candidate
remains uncommitted and undeployed. No runtime change was made during this
monitoring session.
