# D1 degraded-state capture — 2026-09-12

**[Flamegraphs and scheduler report](index.html)** ·
**[Numeric summary and memory endpoints](summary.json)**

Captured at operator request after the native-cache soak lost tip and accumulated
lag, with concern about possible OOM. The same f9bb453 process survived throughout
capture and analysis. Evidence does not establish imminent OOM or identify the
allocator/object population responsible for anonymous-memory growth.

## Identity and captured artifacts

- Host:bm-eu-d1; clean f9bb453a85f9c45f96faa6835570b8c38b74f988.
- PID408418/start ticks12089622, started13:13:21UTC; same executable inode
 65027:689544 at `/home/bm/prototype/target/release/bm`.
- tmux0:1.1; log `/home/bm/.blockmachine/logs/bm-20260912T131322Z.log`.
- Existing default ledger/snapshots,4GiB account read cache, native count-based
 program cache. No stop/restart, runtime/configuration change or BM signal.
- Raw capture directory:
 `/home/bm/.blockmachine/logs/profile-20260912T193315Z-bm-eu-d1/`.

| Capture | Requested recording | UTC collector envelope | Advancement/s |
|---|---|---|---:|
| baseline-193325 |10s unprofiled, shortened to obtain stacks promptly |19:33:15.618–19:33:25.630 |2.697 |
| cpu-193341 |30s CPU49Hz DWARF |19:33:41.451–19:34:23.230 |1.915 |
| cpu-193438 |10s CPU49Hz, concurrent |19:34:38.651–19:35:00.536 |1.965 |
| scheduler-193438 |10s scheduler transitions |19:34:38.652–19:34:51.708 |1.915 |
| switch-fp-193438 |10s process-local switch stacks |19:34:38.653–19:34:51.305 |1.897 |
| cpu-193536 |20s CPU199Hz, leaf-only census analysis |19:35:36.781–19:36:09.076 |2.167 |
| baseline-193655 |30s unprofiled |19:36:25.098–19:36:55.145 |2.130 |
| memory-193804 |smaps rollup, meminfo/status/I/O, cgroup counters |19:38:04 |— |

Recordings used the previously approved bounded workflow:30s maximum,384MiB per
capture,1.5GiB session and exact PID/executable/revision verification. Every
recording exited0, without a bound stop or lost-chunk warning. Available memory
and process RSS composition were also saved at all capture endpoints. Decode
outputs are bounded and system-wide raw scheduler events remain on D1. The
decoded export contained BM-filtered profiles, resource snapshots, hashes and
provenance; it can be recovered from those sources as described below.

Final deliverables are this README, summary.json and the self-contained index.html
with six embedded CPU/blocked flamegraphs and the selected-thread timeline.
Decoded profile JSON, standalone SVGs, Speedscope and full Perfetto exports were
removed from this repository directory at operator request. Recovery commands
below recreate them when needed; Speedscope ordering is aggregate, not chronological.

## Comparison with the earlier good catch-up profile

Reference: [14:18 native-cache profile](../2026-09-12-d1-native-cache-profile/README.md),
same revision and process, different slot ranges several hours earlier. Table
uses each primary collector's complete envelope; function samples have their
own narrower interval. It is not a same-workload experiment.

| Measurement | Earlier | Degraded |
|---|---:|---:|
| Processed advancement/s |3.971 |1.915 |
| Process CPU, logical cores |3.493 |2.712 |
| Execution wall/advanced slot |138.59ms |367.53ms |
| Root flush barrier/advanced slot |40.28ms |62.30ms |
| Identified JIT path, CPU sample share |0.486% |0.329% |
| Verification threads, CPU sample share |33.735% |22.740% |
| Unresolved leaf weight |16.498% |18.630% |
| Major faults/advanced slot |231.6 |296.8 |
| Execution-pool running/lifetime |15.797% |11.902% |
| Execution-pool runnable/lifetime |7.750% |9.118% |
| Execution-pool sleeping/lifetime |71.967% |76.663% |
| Execution-pool uninterruptible/lifetime |3.743% |1.986% |

The main degraded profile contains3650 samples over29.968020s,74.489795 seconds
of CPU-clock period weight. Matched-inner-interval sample/process ratios are
89.387% at49Hz and93.385% for the199Hz leaf-only repeat. Missing sample weight
and incomplete libc/JIT ancestry are not assigned to functions by guesswork.

The ten-second scheduler view has126 observed BM thread lifetimes;97.850% of
classified blocked duration has a matched stack. Execution-pool blocked subsets:
30.895 thread-seconds Rayon parking,45.380 unresolved futex waits,1.966 matched
file-backed paging and0.475 unattributed. Earlier values were44.130,27.178,3.736
and0.715 seconds respectively. Pool lifetimes include transactions, rebase and
finalization; these are not transaction-active denominators. Channel symbols and
truncated ancestry still do not identify dispatch readiness or critical task IDs.

**Interpretation:** execution has slowed substantially and flush waits increased;
there is no return of dominant identified JIT work. Anonymous-memory growth and
reduced file-backed residency are established, but this particular profile does
not show a higher paging-wait fraction. More unresolved futex time does not prove
avoidable lock/dispatch contention. Workload/dependency changes, account-service
latency and memory ownership need further attribution before selecting a fix.

## Memory and OOM evidence

Across captured endpoints, process anonymous RSS was15.48–15.63GiB, file RSS
4.94–5.55GiB, total RSS20.45–21.05GiB. Host MemAvailable was8.88–9.10GiB out of
31.34GiB, with no swap. MemAvailable includes reclaimable cache; it is not empty
RAM. The earlier13:46 sample had approximately9.28GiB anonymous and11.39GiB
file RSS, so stable total RSS had hidden a substantial composition change.

The19:38 smaps rollup measured16,399,828KiB anonymous and5,220,965KiB file PSS.
BM's exact tmux cgroup recorded memory.events oom=0/oom_kill=0 and no configured
memory.max/high cap. Parent user cgroups recorded oom_kill=1, already present in
the19:29 read-only inspection; victim/time were not established. Host shared
memory was about4.27GiB and is not counted as BM shared-memory PSS in the rollup.
Neither its ownership nor the growing anonymous allocations was attributed here.

Before profiling, the19:22:36–19:24:36 metric sample measured1.506/s versus3.186/s
tip, lag10774→10961, zero feed idle, about11,000 complete buffered slots,461ms
execution and115ms flush-barrier wall per advanced slot. Account-lookup elapsed
was114.5 summed worker-seconds over120.2s; this overlaps SVM load and cannot be
added to wall stages. Thus degraded intervals vary; the later short profile is
not a substitute for that worst observed interval or a proof of input starvation.

## Failures and recovery of evidence

Initial SSH export disconnected while decoding the saved CPU data. BM remained
alive; uptime did not reset and its cgroup OOM count remained0. The decoder
continued briefly without its SSH parent, then exited. No second analyzer was
started until both the exporter and perf decoder were confirmed absent. The
reason for the network disconnect was not established; it is not attributed to
OOM. Retrying with SSH keepalives reused the completed decode caches and exported
14,701,369 bytes successfully. Filtered export is now also saved to export.json
on D1 before transfer. No recording had to be repeated.

Profiler additions save memory/status/I/O endpoints, an explicit memory snapshot,
and cgroup OOM evidence; analyzer additions preserve those inputs and summarize
memory in GiB. Quiet rendering avoids dumping the full numerical report to the
terminal. Capture/analyzer self-tests and output accounting validation passed.
No Rust runtime changed. This new report supplements rather than edits the
earlier healthy profile.

## Reproduction and handoff

The final directory does not retain the decoded `profile.json` render input.
First recover it from D1, subject to host access authorization, then regenerate
the final HTML and summary. Omit `--final-only` to recreate standalone analysis
exports as well. Raw evidence on D1 was not removed by the local cleanup.

```sh
python3 ops/profile-replay-analyze.py fetch docs/reports/2026-09-12-d1-degraded-profile \
  --host bm-eu-d1 \
  --remote-directory /home/bm/.blockmachine/logs/profile-20260912T193315Z-bm-eu-d1 \
  --cpu-name cpu-193341 --joint-cpu-name cpu-193438 \
  --scheduler-name scheduler-193438 --stacks-name switch-fp-193438 \
  --repeat-cpu-name cpu-193536
python3 ops/profile-replay-analyze.py render docs/reports/2026-09-12-d1-degraded-profile --final-only --quiet
```

At19:47UTC the same BM process was alive on clean f9bb453; no perf process or
exporter remained. Raw/derived evidence occupied560,328,132 bytes on D1.
Host MemAvailable9,404,664KiB. Processed446500038 versus max(tip,ingress)446512502:
**12464 processed-slot gap**, reported lag12492. Accounting: **59558 computed =
59458 matched +82 age-outs +18 pending**; mismatch, prefetch and flush errors0.
Each capture envelope had zero new age-outs; the long-run coverage deficit
continued outside those short intervals. The soak remains live, with degraded
throughput and unresolved anonymous-memory ownership. No imminent OOM or safe
long-term memory bound is claimed.
