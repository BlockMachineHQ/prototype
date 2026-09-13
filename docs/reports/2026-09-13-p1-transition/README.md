# P1 transition profiling — 2026-09-13

**P1 failed to catch up during 00:36:09–00:46:09 UTC: 2.235 processed
slots/s versus 3.165 observed tip slots/s; gap 2,574→3,132.** The dominant
measured feed cost is execution. Verification and execution-pool work dominate
sampled CPU; account loading is material. Flush service is exposed but improves
in the second half; measured hot-lock acquisition is negligible. This evidence
does not establish the cause of the earlier transition from initial catch-up.

## Identity and collection

- P1 only; PID **1734615**, start ticks **44085098**, started **00:05:19 UTC**.
  `night/replay-integration`, revision
  `7e0679de99391b611533f61cf8c24039ea894aaf`.
- Running `/home/bm/prototype/target/release/bm` and checkout binary SHA-256:
  `244942410482629e00012cda795109fd6b3d0b6908a0b81776cdbd273e84e571`.
  `BM_REPLAY_WAIT_ATTRIBUTION=1`; fresh-snapshot/Jito; default ledger/snapshot
  paths. Full command and cgroup are in `sampling-manifest.json`.
- tmux `bm-p1-fresh-7e0679d`; run log
  `/home/bm/.blockmachine/logs/bm-20260913T000520Z.log`.
  Host `ps`/perf text uses UTC+2; this report uses explicit UTC timestamps.
- **121 raw Prometheus scrapes and process snapshots**, nominal five seconds,
  over ten minutes. Snapshot spacing 4.812–5.219s; one PID/start identity.
  Each preserves status/stat/io, thread CPU and schedstat, host memory/PSI,
  `smaps_rollup`, mappings, cgroup `memory.stat`, events and CPU/I/O pressure.
  Full smaps at beginning, midpoint and end. Prometheus and proc reads are
  sequential, not an atomic cross-source snapshot; summary uses the raw `.prom`
  endpoints rather than the helper's second, filtered health scrape.

## Pace and service costs

| UTC interval | Processed/s | Tip/s | Processed gap | Process CPU cores |
|---|---:|---:|---:|---:|
| 00:36:09–00:41:09 | 2.259 | 3.172 | 2,574→2,848 | 2.683 |
| 00:41:09–00:46:09 | 2.210 | 3.157 | 2,848→3,132 | 2.585 |
| Full ten minutes | **2.235** | **3.165** | **+558** | **2.634** |

1,341 slot-number advancement; reported lag 2,607→3,152. Tip is the maximum
of BM's gossip/ingest tip, **not a new Yellowstone measurement**. The operator's
initial 3.36/s and short 00:34 Yellowstone comparison are context, not a
controlled baseline in this capture.

All following values are **counter-delta milliseconds per advanced slot**.
Only stages within the same documented wall scope form a partition; nested
scopes and worker sums overlap and must not be added together.

| Boundary | First five minutes | Second five minutes | Full window |
|---|---:|---:|---:|
| Feed candidate | 356.803 | 371.943 | 364.288 |
| Feed root | 84.730 | 80.075 | 82.429 |
| Slot execution wall | **305.489** | **321.665** | **313.486** |
| Root flush barrier | 36.819 | 32.964 | 34.913 |
| Root rebase / retire | 14.096 / 12.312 | 13.429 / 12.550 | 13.766 / 12.430 |
| Verify PoH / signatures | 64.648 / 17.590 | 64.698 / 17.202 | 64.672 / 17.398 |
| Exposed verify join tail | 0.022 | 0.344 | **0.181** |
| SVM call, summed handlers | 601.332 | 576.962 | 589.283 |
| SVM account lookup / load | 216.503 / 211.924 | 193.679 / 190.676 | **205.219 / 201.418** |
| SVM execute / inner VM | 364.387 / 278.485 | 363.449 / 280.416 | 363.923 / 279.440 |
| SVM program cache / JIT | 19.712 / 8.372 | 18.458 / 7.815 | 19.092 / 8.096 |

Execution accounts for about 70.1% of elapsed wall after advancement
normalization. Verification costs CPU but its small exposed join tail does not
make verification the observed serial feed bottleneck. Execution wall rises
while flush, account-load and transport sums fall between halves: no single
one of those falling counters explains the small pace deterioration.

### Native transport, flush and account sources

1,618,386 returned task observations: dispatch→receive mean **44.248µs**,
completion→deschedule **140.318µs**. Their overlapping task sums are respectively
53.400 and 169.343ms/advanced slot, **not additive wall loss**; no tail histogram
or pre-dispatch dependency/readiness age is available.

1,340 flush observations: barrier roundtrip mean **34.936ms**, service
**34.792ms**, nested commit **30.471ms**, hot handoff **3.931ms**, request cleanup
**0.255ms**, ack receive **0.0796ms**. Nested hot-lock acquisition is
**0.194µs/flush** (0.260ms summed across the entire window). These boundaries
point to commit/service rather than hot-lock acquisition or ack transport as
the measured flush cost. Enqueue→service residence remains uninstrumented.

Account path counts: scratch/retained-parent **11,675,539 (19,456.9/s)**;
durable fallback **21,105,317 (35,171.3/s)**, including **18,972,600 cache hits**
and **2,132,717 misses** (89.895% hit rate within fallback). Hot hits zero.
These are path counts, not SVM transactions; do not add hits/misses to fallback.
Only **12 shared-overlay sampled reads**, all cache-source, mean **1.268µs**.
No other sampled terminal-source series appeared. This tiny, deterministic
sample cannot explain total SVM account time or establish base/delta latencies.
Frozen-parent traversal, pinned/preimage paths and direct preflight resolution
bypass this sampler; inspected `observer.rs`, `overlay.rs`, `wait_metrics.rs`
and SVM timing emission in `driver.rs` agree with that limitation.

## CPU and off-CPU/scheduler evidence

CPU capture: **2,467 samples over 19.993s**, 50.347 sampled CPU-seconds.
Shares of sampled period weight:

| Role / identified cost | Share |
|---|---:|
| Execution pool/helpers plus stack-inferred transaction handlers | **45.602%** |
| Verification threads | **29.104%** |
| Feed/coordinator shared name | 7.783% |
| Flush thread | 1.784% |
| Identified JIT path, exclusive stack category | **0.203%** |

Top resolved leaf is SHA-256 `digest_blocks` (17.754%); `hashv` and Curve25519
arithmetic are also prominent. Identified account-resolution/loading category
is 7.337%. Categories and role shares are alternative views, not additive.
**16.498% unresolved leaves**, including libc and unnamed generated code;
generated execution is not automatically JIT compilation. No JIT symbol map
was available at export. Matched sample-period/process-CPU ratio **89.581%**;
there is meaningful coverage uncertainty. Local `cpu.svg` preserves the full
flamegraph; the archive preserves raw data and decoded stacks.

Joint scheduler/FP-switch window **00:41:17–00:41:28**, 10.008s event span:

| Role | Running s | Runnable s | Sleeping s | D-state s |
|---|---:|---:|---:|---:|
| Execution pool/helpers | 11.848 | **7.191** | 78.413 | 2.567 |
| Feed/coordinator shared name | 2.148 | **2.221** | 13.976 | 0.216 |
| Verification | 6.104 | 0.344 | 33.565 | 0 |
| Flush | 0.423 | 0.045 | 8.873 | 0.265 |

These are **summed thread-seconds**. All BM running26.009, runnable22.892,
sleep658.007, D-state3.074, unknown149.660. Unknown initial/lifecycle intervals
are retained. Runnable delays are real scheduler observations, but lack the
task/readiness join needed to assign a critical-path transport cost.

623.781/661.081 blocked thread-seconds matched a switch stack (94.358%,
50µs matching tolerance). All-BM categories include Rayon parking282.137s,
unresolved futex176.365s and file-backed paging2.464s. These include idle pools
and unrelated service waits. FP user callchains are incomplete and generic
channel symbols can be ambiguous; **neither futex presence nor the match ratio
establishes lock contention or dispatch starvation**. Trace quality retains
24 switch-outs without observed running,167 racing/redundant wakes and29,896
unmatched/ambiguous blocked intervals. CPU and joint scheduler windows differ.

## Memory

Rollup RSS **21.185→20.988GiB**; anonymous **9.700→10.182GiB (+0.481GiB)**;
file PSS **11.484→10.806GiB**. RSS range19.797–22.091GiB.
Host available memory stayed **16.151–17.824GiB**; cgroup OOM/high/max events
zero. Cgroup anonymous rose477,237,248 bytes, file fell961,716,224 bytes.
306,567 major faults (~511/s); process faults do not identify specific mappings
or prove disk saturation. Host memory PSI some/full deltas2.242/1.886s over600s.

Mappings stayed **438,721–438,749**, with **436,329 snapshot account mappings**.
Full-smaps non-executable anonymous RSS grew9,355,604→9,808,656KiB; executable
anonymous816,448→825,808KiB, so most observed growth is outside executable
anonymous mappings. Full smaps and rollup are sequential and differ slightly.
Base index files dominate the summarized other-file residency. These are mapping
classes, **not allocator/object owners**. Retained-accounting gauge grew
213,941,101 bytes and read-cache gauge173,535,223 bytes; these gauges cannot
be added into a whole-RSS ownership proof. Earlier operator-reported +2GiB
anonymous growth is outside this capture.

## Perf diagnosis, bounds and deviations

Installed perf/kernel6.12.107; DWARF and libdw unwind enabled. `perf record -h`
explicitly says `--off-cpu` is **not built in: no BUILD_BPF_SKEL=1**. Used
scheduler/switch events instead. Read-only preflight found paranoid1,
mlock allowance516KiB, locked-memory limit8MiB, fd soft/hard1024/524288 and
available sched tracepoints. No permission/limit setting was changed.
Post-capture00:59:50 inspection of BM and inspector cgroup ancestry found
`cpu.max=max`, no CPU throttling, `memory.max/high=max` and effective CPUs0–11.
This is a later limits check, not a contemporaneous perf-process limit snapshot.

Exact successful CPU command (pilot adds `-v`, uses19Hz and `sleep 3`):

```sh
sudo -n perf record --proc-map-timeout 60000 --clockid mono \
  --no-buildid-cache -m 256 -e cpu-clock -F 49 --sample-cpu \
  --call-graph dwarf,8192 -p 1734615 \
  -o /home/bm/.blockmachine/logs/p1-transition-perf-20260913T0037Z/cpu-0037.data \
  -- sleep 20
```

Existing `ops/profile-replay-capture.py` monitored PID/start/executable and
healthy replay, capture384MiB/session1536MiB caps, duration+75s deadline,
0.2s polling. No bound-triggered stop or profiler signal was needed. CPU pilot
returned0 (103 samples,71.050MiB); CPU20s returned0 (90.189MiB). Setup/finalization
made their envelopes12.85/29.49s; sample span, not envelope, owns CPU rate.
Sampler files were placed in a separate finite121-sample directory because
mapping snapshots are large; perf session caps remained unchanged.

Original old-PID CPU wrapper argv/empty log are preserved. Same CPU options now
succeed without increasing limits: **the old255 cause remains unestablished**.
This run's first10s FP-switch attachment also returned255 with empty log and
an incomplete106KiB file; it is rejected. A3s verbose switch pilot succeeded,
then a10s joint scheduler/switch capture succeeded. Verbose pilot warnings include
two disappearing-thread open failures and `read LOST count failed`; thread
churn is observed, not a proven explanation of either255. Successful final
capture logs/decoders reported no lost-event warning, but lifecycle gaps and
sample/process undercoverage remain explicit. No unsupported/unlimited recording.

**Observer effects:** each five-second mapping inventory is about60MiB and full
smaps about350MiB. Mapping reads, raw-output writes, profilers and bounded perf
decoding overlap this window; no matched observer-free control was collected.
Do not interpret the difference from the operator's short baseline as a causal
regression. Compression and transfer occurred after the ten-minute window.

**Deviation:** Python imports created two untracked `ops/__pycache__/*.pyc`
files. Their identity was inspected and both moved into logs; the empty cache
directory was removed. Final checkout clean, revision and binary hash unchanged.
Subsequent remote Python used `-B`. No BM signal/build/pull, system setting,
package, store operation, or A1/D1 access occurred. Sudo read-only hashing/tar
export preserved root-owned raw perf files without changing their ownership.

## Evidence and handoff

End-window oracle **3214 computed =3208 matched +6 pending**; initially
1866=1865+1. Mismatches, aged-out unreconciled and flush errors stayed zero.
This does not establish complete oracle coverage or sustained catch-up.
At00:47:49UTC BM was live; our sampler and all perf recorders had exited.
Rechecked at00:59:50UTC: same live PID/executable hash, checkout clean, no perf.
Remote source directories under `/home/bm/.blockmachine/logs/`:

- `p1-transition-20260913T0036Z`: all121 raw scrapes/process snapshots, smaps,
  identity/preflight, sampler/summarizer source, pilot and SHA256SUMS.
- `p1-transition-perf-20260913T0037Z`: all accepted/rejected perf data, exact
  argv/sidecars/logs/checkpoints, copied ops scripts, decoded caches and analyses.

Local **`p1-transition-20260913-raw.tar.gz`** preserves both directories,
including original root-owned `.data` bytes: **1,190,738,928 bytes**, SHA-256
`870896384465d721a8a33a2a7134efe0f26eabf624787c3960a0855d64b02b0d`.
**All294 source-file SHA-256s match**, including full raw metrics and profiles;
`verification.json` records the check. Raw archive/large rendered views are
git-ignored but present locally. `verify_evidence.py` repeats verification and
extracts summaries; `series.csv`, `summary.json`, `profile-summary.json` and
three `smaps-summary-*.json` provide compact numerical evidence.
The later `final-limits-handoff.json` is a separately transferred supplement,
outside that archive; local/remote SHA-256 both
`fff930c25e06a9d887738d660c4c6af69edd77fabeb9786cd73f22f97e52b8f1`.

**Remaining attribution gaps:** historical255 root cause; observer-free pace;
unresolved CPU/generated symbols; per-task readiness and wait tails; account
latency by actual frozen/pinned/base/delta path; allocator ownership of anonymous
growth. Findings support execution/account work and flush commit as measured
costs, not a futex-based causal diagnosis or a new product acceptance claim.
