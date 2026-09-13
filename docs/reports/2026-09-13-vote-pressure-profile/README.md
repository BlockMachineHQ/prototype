# P1 vote-pressure CPU and wait profile — 2026-09-13

## Finding

**This capture does not identify gossip admission, commitment, retained-budget
reservation, or their locks as the dominant measured cost.** Resolved vote-evidence
paths occupy **2.191%** of sampled CPU weight; the execution pool occupies
**38.758%**, verification **22.066%**, and native-cache paths **1.200%**. The
five-minute execution timer measures **214.844 ms per advanced slot**. Incomplete
symbols and sampled short-lived coordinators prevent ruling out unobserved costs.
Futex time is substantial, but no captured stack identifies a commitment mutex as
its owner. Native scheduler readiness remains unmeasured.

## Identity and boundaries

- Host: **bm-eu-p1 only**, PID **1767955**, start ticks **44692353**.
- Clean revision: `a5769c786ac289a782082e81ac42f92b3ebc80c8`.
- Executable: `/home/bm/prototype/target/release/bm`, device/inode
  `65027:944133`, size `43724408`; live executable and checkout file matched
  before capture and at **02:35:55 UTC** handoff.
- `BM_REPLAY_WAIT_ATTRIBUTION=1`; run tmux `bm-p1-reuse-a5769c`.
  Existing telemetry tmux `bm-p1-night-a5769c-p1767955` remains present.
- Remote evidence: `/home/bm/.blockmachine/logs/vote-pressure-20260913-0223/`.
- Local evidence: this directory, including **22 SHA-256-verified raw files,
  160,483,062 bytes** under `raw/`. `raw/SHA256.json` owns the transfer manifest.
- No BM stop/pull/build, A1/D1 access, explicit maps/smaps inventory, or
  storage/page-fault profiling was performed. Native perf's inherent mapping
  synthesis was limited to 500 ms. Whole-process CPU and scheduler traces naturally
  include kernel execution; no storage attribution is drawn from them.

The five-minute meter is **02:28:42.585–02:33:42.519 UTC**, 61 observations at
five-second cadence, **299.967 s** between scrape midpoints. CPU and switch traces
were captured earlier, during the initial **02:22:08.849–02:23:38.815 UTC** meter
segment. These windows are not interchangeable or a controlled performance pair.

## Five-minute meter

| Measure | Observation |
|---|---:|
| Processed advancement | 868 slots / **2.893652 slots/s** |
| Observed tip advancement (`max(tip, ingest_live_tip)`) | 949 slots / **3.163681 slots/s** |
| Processed gap | **7,009 → 7,090**, +81 |
| Process CPU from `/proc/PID/stat` | 905.79 CPU-s / **3.0196 logical CPUs** |
| Optional commitment entry-headroom rejects | **107,109**, 357.069/s |
| Gossip parked entries | 390,526 → 393,216; observed range **390,526–398,702** |
| Commitment retained charge | 652,746,240 → **667,849,728 bytes** |
| Gossip retained charge | 199,949,312 → **201,326,592 bytes** |
| All retained charges | 4,719,696,817 → 4,748,765,882 bytes |
| Computed / matched increment | **+868 / +868** |
| End computed accounting | **19,660 = 19,633 matched + 14 unreconciled + 13 pending** |
| Mismatches / new unreconciled | **0 / 0** |

The operator's ~665 MB corresponds to the **commitment** owner, not the separate
gossip owner. These are conservative retained-budget charges, not RSS ownership.
`OPTIONAL_VOTE_INTAKE = (1 << 19) * 3 / 4 = 393216` is the commitment optional
intake threshold (`lib/replay/src/commitment.rs:59–64`); the separate gossip
registry has a `1 << 19` entry ceiling (`frozen_banks.rs:289–308`). The sampled
gossip gauge above 393216 is therefore not itself a cap violation. No absent
commitment intake gauge is imputed from the gossip gauge.

The initial 90-second segment measured **1.5558/s**, tip **3.1339/s**, gap
6,834→6,976, and **88,763** optional rejects (986.425/s). This is closer to the
operator's earlier reject rate than the later five-minute window. Changes across
these windows do not establish a causal effect of rejection rate or profiling.

## Exact sampled CPU evidence

Direct record used the installed perf 6.12.107, `cpu-clock`, **49 Hz**, **20 s**,
`--call-graph dwarf,8192 -p 1767955`; 256 buffer pages, 128 MiB output ceiling,
`--proc-map-timeout 500 --clockid mono --no-buildid-cache --no-buildid`.
A 60-second INT timeout bounded the perf command; normal return was **0**.
Exact argv and before/after identity-meter envelopes are in `raw/cpu.json`.

**1,917 target samples**, **39,122,448,471 ns** of CPU-clock period weight;
sample timestamps **449065882441253–449085710148190 monotonic ns** (19.827707 s).
Each ordinary sample contributes 20,408,163 ns. Percentages below use total
period weight, not wall duration. Categories are inclusive and overlap.

| Resolved callgraph path / category | Samples | CPU weight |
|---|---:|---:|
| Union of vote listener, commitment, tally/oracle, shadow/fork-choice, parking | 42 | **2.190923%** |
| Vote listener | 32 | **1.669275%** |
| Vote tally / bank-hash oracle | 5 | 0.260824% |
| Shadow vote/fork-choice | 5 | 0.260824% |
| Commitment | 1 | **0.052165%** |
| Explicit gossip admission/parking symbols | 0 | **No resolved sample** |
| Retained reservation paths | 4 | **0.208659%** |
| Retained reservation release | 1 | 0.052165% |
| Sort paths | 3 | **0.156495%** |
| Prune paths | 2 | **0.104330%** |
| Any resolved lock/futex path | 37 | **1.930099%** |
| Native program cache/loading | 23 | **1.199791%** |
| Identified JIT compilation, nested in loading | 5 | **0.260824%** |
| Identified SVM/execution callgraph paths | 342 | **17.840376%** |
| Explicit native scheduler symbols | 0 | **No resolved sample** |
| Unresolved CPU leaves | 271 | **14.136672%** |

Concrete resolved symbols:

- `vote_listener::verify_tick_votes` closure: **1.356286%** inclusive.
- `CommitmentTracker::observe_vote_with_outcome → reject_capacity`: **one
  sample**, 20,408,163 ns; both frames are on the same path.
- `RetainedBudget::reserve_below_as`: **one sample**, **0.052165%**. The broader
  reservation category also includes reservation callers and is not all spent
  inside the atomic primitive.
- `ProgramCache::prune`: **two samples**, **0.104330%**. Both resolved prune
  samples are native-cache pruning; they do not measure commitment pruning.
- Three sort samples: metrics-label key comparison, root account-vector sorting,
  and `BankVoteLockouts::collect` lockout-interval sorting, **one sample each**.
  There is no resolved expensive commitment-sort sample.
- Native `ProgramCache::extract`: **0.104330%**;
  `ProgramCacheEntry::new/new_internal`: **0.469484%**, overlapping frames;
  executable `jit_compile`: **0.260824%**.

Thread-name CPU weights provide a broader view than resolved callgraph categories:
execution pool **38.758477%**, replay verification **22.065728%**, feed/shared
coordinator name **6.833594%**, vote listener **2.973396%**, all gossip-named
threads **9.337507%**. Pool roles can include preparation/rebase/helpers; gossip
thread CPU is not synonymous with vote admission. Full symbol weights, leaves,
regex category definitions, and stacks are retained in `raw/stack-analysis.json`,
`raw/decode.py`, and the decoded gzip files.

### CPU coverage limits

- Perf reported a maps synthesis timeout for the target, plus an ignored open
  failure for transient PID1779878. No longer inventory or larger maps read was
  attempted. Decoding reported no lost-event warning; this does not imply complete
  attribution.
- The common interior 15.000428-second census has **30.795918 sampled CPU-s /
  34.50 process CPU-s = 89.2635%**. Read/timestamp skew and tick quantization apply;
  the missing sampled weight is not allocated to any category.
- Unresolved leaves, truncated callchains, inlining, and short-lived coordinator
  sampling limit the zero/small categories. No sampled scheduler/parking frame is
  not evidence of zero scheduler/parking cost.
- No counterfactual baseline measures observer overhead. The five-minute window
  is later than the stack captures; multiplying its execution time by the earlier
  CPU percentages would be invalid.

## Wall-time and scheduler evidence

Selected measured boundaries over the five-minute window:

| Boundary | Delta elapsed sum | Per advanced slot / observation |
|---|---:|---:|
| Execution (`bm_replay_execute_ns_total`) | **186.484970 s** | **214.844436 ms/slot** |
| Feed dispatch | 14.015248 s | 16.146599 ms/slot |
| Finalize | 11.640695 s | 13.410939 ms/slot |
| Sanitize/verify | 6.781088 s | 7.812314 ms/slot |
| Prepare | 1.341218 s | 1.545182 ms/slot |
| Replay vote scan | **0.538902 s** | **0.620855 ms/slot** |
| Dispatch→worker receive | 37.978428 s / 1,011,982 observations | **37.528759 µs/task** |
| Completion→deschedule | 137.674568 s / 1,011,982 observations | **136.044483 µs/task** |
| Native SVM program-cache timer | 10.937358 s | 12.600643 ms/slot |
| Native SVM JIT timer | 4.667204 s | 5.376963 ms/slot |
| Native SVM ELF-load timer | 2.156914 s | 2.484924 ms/slot |

Execution's timer sum is **62.17%** of the meter interval. This is an elapsed
boundary measurement, not 62.17% CPU or a complete wall-time partition. SVM timers
sum handler elapsed time and overlap execution and each other. Dispatch begins
after native admission/selection; completion-to-deschedule includes result
queueing and coordinator scheduling. They do not measure dependency readiness,
and their sums must not be added to execution wall. The native SVM `execute`
timer sums **249.089719 s**, illustrating that overlapping handler sums can exceed
the execution boundary's 186.484970 s.

Scheduler record: **10 s**, system-wide `sched:sched_switch -c 1 --call-graph fp`,
same buffer/output/map-synthesis bounds and normal return **0**. Exact argv is
`raw/switch.json`. **375,181** switch events were decoded. Target membership uses
before/after process thread inventories plus trace TGID: **114 threads**, including
**26** additional short-lived threads identified from the trace. Only completed
switch-out→switch-in intervals are attributed; boundaries are censored.

- Observed completed target intervals with a **futex stack: 488.423269
  thread-seconds**. These overlap across threads within the ten-second window.
- **299.490970 thread-seconds** have explicit `rayon_core::sleep::Sleep::sleep`
  frames: defensible pool-parking attribution, without an upstream readiness cause.
- Execution-pool-named threads account for **80.783085 futex thread-seconds**.
  **No `ExecJob::recv` caller was resolved**, so this cannot all be named
  job-channel starvation or a retained-budget lock.
- **462.401832 futex thread-seconds** have at least one resolved BM userspace
  frame; **26.021436** do not. A generic resolved spawn/park frame still does not
  identify a mutex owner.
- The vote-listener thread has **9.291785 futex thread-seconds**. Only
  **0.268970 s** carries the resolved `vote_listener::spawn` outer frame;
  no resolved commitment-lock caller is present. Listener code also performs
  a timed stop-channel wait on every tick (`vote_listener.rs:144–147`).
  **Do not assign these waits to the commitment mutex.**
- Completed switch-out intervals marked runnable (`R`/`R+`) total **6.963377
  thread-seconds**. Sleep-state switch-out intervals also contain post-wakeup
  runnable delay because wakeup events were not collected. No exact blocked versus
  runnable split or dependency-readiness attribution is claimed.

Source corroboration: `RetainedBudget` is three sets of **atomic counters**;
reservation uses `fetch_update`/`fetch_add` and release uses `fetch_sub`
(`overlay.rs:125–235`), not a budget mutex. Commitment's outer mutex is real,
but crypto verification occurs outside it (`vote_listener.rs:127–134`). Native
scheduler admission/deschedule is wrapped in a fresh scoped coordinator
(`scheduler.rs:41–78,121–146`). These facts explain interpretation boundaries;
they do not substitute for sampled lock ownership.

## Deviations, preservation, and handoff

The initial meter stopped after 19 observations because importing the repository
decoder wrote `ops/__pycache__/profile-replay-analyze.cpython-313.pyc`. Its clean
checkout guard failed at the next sample. This was an observer artifact, not a
BM identity change. The sole self-created bytecode file and its directory were
removed after inspection. Decoder bytecode writes were disabled, and a fresh
five-minute **meter-only** run completed. Both successful profiler recordings and
the failed meter's log are preserved; CPU/switch recordings were not repeated.

At final handoff, the checkout was clean, the exact BM executable unchanged and
PID1767955 running; both task samplers and perf had exited. Existing operator
telemetry remained present. No sustained catch-up acceptance is established:
the completed meter still loses 81 slots to tip, and historical unreconciled
attestations remain 14.

Reproduction/provenance:

- `raw/capture.py`: original executed collector; `raw/meter/capture.py`: completed
  meter-only variant; their logs and identity snapshots preserve both attempts.
- `raw/cpu.data`, `raw/switch.data`: native raw recordings; decoded gzip caches
  retain events/callgraphs. Raw scheduler capture includes other host tasks;
  reported weights are filtered to the selected BM target.
- `raw/decode.py`, `raw/stack-analysis.json`: final category and scheduler reducer.
- `summary.json`: compact derived meters and selected CPU/wait evidence.
- `python3 summarize.py`: regenerate compact local analysis from raw evidence.
- `python3 finalize.py --verify-local`: verify all 22 raw files against the remote
  SHA-256 manifest. Passed after export.
- `raw/handoff.json`: exact final process/revision/executable/tmux checks.
