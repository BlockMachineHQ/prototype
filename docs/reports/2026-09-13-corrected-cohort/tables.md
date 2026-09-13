# Five-minute evidence buckets (UTC)

Consecutive windows share one boundary scrape. The first is 299.893450 s; subsequent full windows are approximately 300 s. The final window is explicitly 40.000015 s. All deltas use the same endpoints. Full metric labels, exact seconds, distributions and per-stage denominators are in `analysis.json`.

## Progress and oracle accounting

| UTC | Processed /s | Tip /s | Gap start→end | Computed Δ | Matched Δ | Age-outs Δ | Pending | Floor |
|---|---:|---:|---:|---:|---:|---:|---|---|
| 05:29:00–05:34:00 | 4.434908 | 3.174461 | 1259→881 | 1348 | 1345 | 1 | 9→11 | 446613558→446614906 |
| 05:34:00–05:39:00 | 4.456667 | 3.163333 | 881→493 | 1332 | 1331 | 0 | 11→12 | 446614906→446616238 |
| 05:39:00–05:44:00 | 4.553330 | 3.176664 | 493→80 | 1368 | 1365 | 6 | 12→9 | 446616238→446617606 |
| 05:44:00–05:49:00 | 3.393336 | 3.196669 | 80→21 | 1037 | 1034 | 1 | 9→11 | 446617606→446618643 |
| 05:49:00–05:54:00 | 3.233333 | 3.216667 | 21→16 | 973 | 972 | 0 | 11→12 | 446618643→446619616 |
| 05:54:00–05:59:00 | 3.183334 | 3.186667 | 16→17 | 949 | 948 | 0 | 12→13 | 446619616→446620565 |
| 05:59:00–05:59:40 | 2.999999 | 3.149999 | 17→23 | 126 | 126 | 0 | 13→13 | 446620565→446620691 |

Each row satisfies computed Δ = matched Δ + age-outs Δ + pending Δ. Mismatches are zero. Every nonzero age-out row is entirely before the cohort floor; the floor-crossing bucket has zero age-outs.

## Exact sampled gap distributions

Gap = gossip-vote tip proxy minus Tower-selected processed slot. Quantiles are nearest-rank; full integer histograms are preserved in `analysis.json`. The <128 threshold is descriptive, not a protocol commitment.

| UTC | n | min | p50 | p95 | p99 | max | mean | samples <128 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 05:29:00–05:34:00 | 61 | 881 | 1031 | 1222 | 1259 | 1259 | 1046.786885 | 0 |
| 05:34:00–05:39:00 | 61 | 456 | 651 | 850 | 881 | 881 | 645.065574 | 0 |
| 05:39:00–05:44:00 | 61 | 80 | 334 | 515 | 517 | 517 | 329.327869 | 6 |
| 05:44:00–05:49:00 | 61 | 4 | 37 | 81 | 87 | 87 | 38.491803 | 61 |
| 05:49:00–05:54:00 | 61 | 0 | 12 | 22 | 23 | 23 | 12.885246 | 61 |
| 05:54:00–05:59:00 | 61 | 0 | 17 | 58 | 62 | 62 | 23.081967 | 61 |
| 05:59:00–05:59:40 | 9 | 1 | 13 | 23 | 23 | 23 | 12.222222 | 9 |
| 05:29:00–05:59:40 | 369 | 0 | 80 | 1060 | 1222 | 1259 | 342.644986 | 194 |
| 05:43:35–05:59:40 | 194 | 0 | 18 | 80 | 114 | 125 | 26.396907 | 194 |

## Stage scope and denominators

Values below are elapsed **ms per completed attempt in the named scope**, not CPU time or per-slot latency percentiles. `slot`, `verify`, and `root_write` attempts all have successful/ok/applied outcomes here. Root rebase is shown per applied root (explicit denominator); `root` also has no-target attempts, which must not be silently used as an applied-root denominator. Feed stages are percentages of the matching feed elapsed counter. Verify runs concurrently with slot execution; only `slot/verify_join_tail` is exposed join wait. Nested/concurrent columns are **not additive**.

| UTC | slot attempts | root writes | slot/execute ms | slot/verify_join_tail ms | verify/poh ms | root/rebase ms per applied root | root_write/oracle ms | root_write/oracle_proof ms | feed/candidate % | feed/root % | feed/idle % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 05:29:00–05:34:00 | 1330 | 1330 | 125.258376 | 4.714523 | 60.011318 | 9.495426 | 0.359897 | 1.565431 | 73.481936 | 26.023697 | 0.000000 |
| 05:34:00–05:39:00 | 1337 | 1337 | 121.903143 | 4.672125 | 60.731653 | 10.085263 | 0.365699 | 1.592400 | 72.383646 | 27.106874 | 0.000000 |
| 05:39:00–05:44:00 | 1366 | 1365 | 115.093567 | 5.447054 | 61.128977 | 10.228107 | 0.368168 | 1.620235 | 71.035734 | 28.449556 | 0.000000 |
| 05:44:00–05:49:00 | 1018 | 1018 | 155.040121 | 3.507243 | 60.739105 | 10.608312 | 0.376581 | 1.625295 | 66.302973 | 21.218588 | 12.064781 |
| 05:49:00–05:54:00 | 970 | 971 | 85.090527 | 8.889976 | 59.850604 | 10.543516 | 0.368186 | 1.607897 | 41.560822 | 20.554708 | 37.431800 |
| 05:54:00–05:59:00 | 955 | 954 | 134.823735 | 5.202084 | 59.491505 | 10.723012 | 0.368749 | 1.619383 | 56.456913 | 18.906017 | 24.220813 |
| 05:59:00–05:59:40 | 120 | 121 | 75.725724 | 10.985466 | 59.935560 | 10.468684 | 0.354801 | 1.548306 | 36.416629 | 15.648405 | 47.481220 |

## Age-out event intervals

Eligibility is slot >= floor; expiration is slot < floor. An increase whose ending floor is <=446618691 can expire only predeployment slots. An increase whose starting floor is >=446618691 would be definitely postcohort. A straddling increase would be ambiguous; none occurred. Metrics are non-atomic and floor/accounting gauges are periodically emitted, so these are observed publication intervals rather than per-slot event timestamps. All classified nonzero events are well before the crossing.

| UTC interval | Δ | floor before→after | oldest pending before | Classification |
|---|---:|---|---:|---|
| 05:29:50–05:29:55 | 1 | 446613842→446613890 | 446613855 | predeployment |
| 05:39:00–05:39:05 | 1 | 446616238→446616266 | 446616259 | predeployment |
| 05:39:50–05:39:55 | 1 | 446616382→446616422 | 446616394 | predeployment |
| 05:40:15–05:40:20 | 1 | 446616466→446616518 | 446616490 | predeployment |
| 05:40:45–05:40:50 | 1 | 446616630→446616690 | 446616686 | predeployment |
| 05:42:20–05:42:25 | 2 | 446617098→446617154 | 446617110 | predeployment |
| 05:45:25–05:45:30 | 1 | 446617949→446617988 | 446617958 | predeployment |
