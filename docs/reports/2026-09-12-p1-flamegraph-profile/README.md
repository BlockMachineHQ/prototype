# P1 flamegraphs and thread-state profiling — 2026-09-12

**[Open the flamegraphs and threading report](index.html).**

| View | Files |
|---|---|
| All bm CPU | [SVG](cpu-all.svg) |
| Replay CPU | [SVG](cpu-replay.svg) |
| Transaction-handler CPU | [SVG](cpu-handlers.svg) |
| Replay blocked stacks | [SVG](blocked-replay.svg) |
| Handler blocked stacks | [SVG](blocked-handlers.svg) |
| Other handler blocking, identified job-channel waits removed | [SVG](blocked-handlers-other.svg) |
| Thread scheduling | [Selected thread lanes](thread-timeline.svg) |

At the operator's request, intermediate JSON, Speedscope/Perfetto exports and
temporary screenshots were removed after validation. The written report, HTML,
SVGs and reusable profiling scripts are retained. This session's ten raw perf
recordings and five decoded caches were also removed from P1, reclaiming
1,006,659,986 bytes. P1's small capture manifests, counter snapshots and recorder
logs remain; the original stack/event streams are no longer available for
reanalysis.

## Runtime identity and scope

P1 was inspected and profiled by attachment. There was **no bm stop, rebuild,
checkpoint reopen or snapshot download**. A1 was not operated.

- Host: `bm-eu-p1`, 12 logical CPUs, Linux/perf `6.12.107`.
- Checkout: clean `8f09ea15765de3cc7e9687d13e265f66c3f610b8`, branch
  `0.1-replay-perf-catchup`.
- Process: PID `295233`, executable `/home/bm/prototype/target/release/bm`.
- ELF build ID: `a893df1ae26032ef2fb168192f6ece5ffb289192`.
- Normal ledger/snapshot/log paths under `/home/bm/.blockmachine`.
- Capture directory:
  `/home/bm/.blockmachine/logs/profile-20260912T123826Z-p1`.
- CPU affinity allowed 0–11. Effective cgroup limits, process start identity,
  initial thread inventory and exact commands were recorded; P1's remaining
  `manifest.json` and per-capture JSON retain that metadata.

**Configuration differs from the September 11 canaries.** None of the
allowlisted cache/read-ahead/timeline environment options was set. At this
revision that means source-default tier-1 compiled payload allocation, byte
ranking off, absence caching off and durable read-ahead off. The launch arguments
still specify a 4 GiB read cache. No setting was changed to manufacture a
comparison. The earlier tracker PID/configuration was not current host evidence.

## Captures and backend decisions

| Capture | Purpose / disposition |
|---|---|
| `baseline-123846` | 20-second unprofiled baseline |
| `pilot-123908` | Five-second CPU pilot; zero recorded sample loss; ephemeral-thread open warnings retained |
| `off-cpu-124140` | Rejected as off-CPU evidence: installed perf silently ignores `--off-cpu` because BPF skeletons were not built |
| `scheduler-124227` | Five-second scheduler pilot without stacks |
| `switch-stacks-124248` | Rejected system-wide DWARF switch-stack pilot: one lost chunk, about 286 MiB output; full decode also exceeded its bound |
| `switch-stacks-124646` | Successful narrower process-attached frame-pointer switch-stack pilot |
| `cpu-124748` | Main 49 Hz DWARF CPU profile: 4,158 samples across 778 sampled TIDs, 29.913 seconds between first/last samples |
| `cpu-124905`, `scheduler-124905`, `switch-fp-124905` | Concurrent CPU/state/stack capture; scheduler span 10.010 seconds, 471,023 scheduler events and 319,878 process-local switch-stack records |
| `baseline-124959` | 20-second unprofiled follow-up |
| `cpu-132056` | 199 Hz CPU-census repeat. Full DWARF decode exceeded 180 seconds; leaf-only decode used for census validation, not substituted for the main call graph |

Selected recorders reported no lost chunks. A zero exit status is not sufficient:
the ignored off-CPU option and the lossy pilot are explicitly excluded from the
correlated views. No packages, kernel knobs, services or firewalls were changed.

Only bm profile data and filtered replay scheduler intervals were exported.
System-wide scheduler capture necessarily observed
wakeup/switch metadata from other tasks, but unrelated stacks are not in the
retained views. Raw perf files and derived compressed decode caches were retained
during analysis, then removed under the operator-approved cleanup above.

## What the profile establishes

### CPU sample distribution

These percentages are **shares of the main profile's CPU-clock sample-period
weight**, not exact process CPU time and not bank wall time:

| Role | Sample share |
|---|---:|
| Transaction handlers | 42.93% |
| Verification | 26.84% |
| Feed / scoped coordinator, shared thread name | 7.96% |
| Exec pool / rebase / helpers | 4.71% |
| Flush | 1.61% |
| Other bm and other replay threads | 15.95% |

The handler flamegraph contains substantial program loading and JIT paths. This
is not the same workload/configuration as the earlier tier-3 paging diagnosis.
Unresolved generated-code/native leaves remain explicit rather than being
assigned to account reads or VM execution by guesswork.

### Handler lifetime distribution

The scheduler reconstruction covered 409 bm thread lifetimes, including newly
created handlers. Percentages below divide by **summed observed transaction
handler lifetimes**, not 10 seconds of replay wall:

| State | Share |
|---|---:|
| Running on a guest CPU | 28.31% |
| Runnable, waiting to be scheduled | 12.96% |
| Interruptible sleeping | 53.51% |
| Uninterruptible | 5.12% |
| Unknown / inconsistent transition interval | 0.10% |

Scheduler running time includes the guest scheduler's notion of running; it is
not a direct hardware CPU-service measurement. Sleeping and uninterruptible
state names alone do not identify their causes.

Stack correlation adds these **subsets**, which must not be added to the state
table as extra time:

- **31.941 handler-thread-seconds, 51.89% of handler lifetime**, were joined to
  a futex stack in the transaction job channel's `recv`. That establishes
  waiting for another dispatched job. It does not establish whether that wait
  was necessary because of dependencies or avoidable because of the coordinator.
- **2.020 handler-thread-seconds, 3.28% of handler lifetime**, were joined to
  file-backed paging stacks. A portion includes `bm_store::appendvec::parse_at`;
  other user ancestry is incomplete. This is a measured stack-associated blocked
  duration, not total account-read cost or device service time.
- The remaining matched futex, other blocked stacks and unattributed intervals
  are retained separately. No general lock-contention conclusion is inferred.

The useful next question is now **why the dispatch channel is empty while
handlers wait**. This profile does not contain native-ready/admission/task IDs
and cannot resolve dependency serialization versus coordinator delay. It also
does not reconstruct a bank completion-critical path.

## Accounting and evidence quality

1. `perf` samples and scheduler events use `CLOCK_MONOTONIC`; file timestamps
   displayed by perf use the host's local timezone, so event clock/UTC envelope
   mapping is kept explicit.
2. CPU stacks are demangled using installed `c++filt -s rust`. The executable has
   unwind information and a symbol table but no `.debug_*` sections. Inlined
   source-line attribution is unavailable; **12.48% of main CPU sample weight
   has an unresolved leaf**. Native user call chains can truncate. JIT mapping
   names alone are not proof of the executed program/function.
3. The 199 Hz repeat compares samples to process CPU ticks over the same inner
   18.394-second interval: **56.889 seconds sampled versus 62.270 seconds process
   CPU, ratio 91.36%**. Tick quantization, timestamp skew and sampling boundaries
   remain; the ~8.64% gap is not attributed to a function. The main 49 Hz profile
   lacks an exact matched process census. Its percentages are sampled-stack
   shares, not a proven unbiased CPU distribution. Higher-frequency profiling
   did not establish the proposed accuracy/overhead acceptance targets.
4. Scheduler transitions preserve an unknown state until evidence is available.
   99 switch-out sequences lacked an observed running predecessor; their prior
   intervals are reclassified unknown. 122 redundant/racing wakeups are counted
   rather than restarting the runnable clock. Every reconstructed thread's
   intervals sum exactly to its observed lifetime.
5. Two perf instances can timestamp the same switch differently. Stack joins
   require the same outgoing TID, CPU, next TID and state, a unique candidate
   within **50 microseconds**, and blocked duration at least **100 microseconds**.
   Maximum accepted offset was 48.345 microseconds. Approximately **95.37% of
   classified blocked duration across all bm threads** has a matched stack;
   this high coverage includes long idle/parking waits. It is not 95% coverage
   of assigned transaction work or complete user call chains.
6. Running, runnable, sleeping and uninterruptible intervals are disjoint.
   Blocked flamegraphs exclude runnable delay and include an unattributed bucket.
   They still include parking: the kernel profile cannot infer work availability.
7. CPU/full scheduler capture envelopes include perf initialization and final
   metadata work. The HTML's advancement table explicitly uses those envelopes;
   sample-period weights are not divided by an unrelated envelope's slot count.

### Overhead and live outcomes

The initial and follow-up unprofiled windows advanced **2.794/s** and **2.644/s**.
The main CPU collector envelope advanced **2.504/s**; the joint scheduler
envelope **2.759/s**. These short, different-slot windows do not measure a causal
overhead percentage. The rejected pilot and analysis/decode intervals are not
performance acceptance evidence. All captured envelopes had zero new bank-hash
mismatches; that does not close existing oracle coverage.

The profiler bounded recordings and evidence growth; CPU decoding also had time
limits. A timed-out decode was confirmed no longer running before continuing.
No bm signals or checkout changes were needed. The initial collection and
analysis remain diagnostic evidence, not a tip-hold or profiler-overhead pass.

**Read-only handoff, 13:48:19 UTC:** P1 still ran PID295233 on clean8f09ea1;
no perf process remained. Processed446428632 versus tip446444632 (16,000-slot
gap), mismatches0, unreconciled69, absence-enabled gauge0. Profiling evidence
and compressed decode caches totaled1,008,295,564 bytes, with361.67GiB free.
These are point-in-time observations, not a sustained performance result.

## Tools and repeatable workflow

- [`ops/profile-replay-capture.py`](../../../ops/profile-replay-capture.py):
  bounded attachment collector; records only allowlisted runtime settings,
  identity, thread inventories and observation envelopes. Refuses overwrite and
  mismatched process lifetimes. It only signals an identified perf process on a
  capture bound violation, never bm.
- [`ops/profile-replay-analyze.py`](../../../ops/profile-replay-analyze.py):
  perf decoding, state accounting, conservative switch-stack joins, CPU census,
  offline SVG/Speedscope/Perfetto generation and attribution fixtures.

The analyzer's attribution fixtures remain runnable without capture data:

```sh
python3 ops/profile-replay-analyze.py self-test
```

This report cannot be regenerated after removal of its local profile data and
P1 raw recordings. Future captures can use the same tools; `render --static-only`
produces HTML/SVGs without JSON exports or links to those exports.

For a new experiment, reverify PID/executable/revision first, use a new capture
directory and pass its actual capture names to the analyzer. The preserved
defaults name this report's retired capture files, not a fresh run. Start with a short pilot.
Successful attached profiling does not authorize package or service changes.

If runtime diagnostic markers are added later, keep the operator's lifecycle:
**`make stop` from the unchanged checkout → verify clean checkpoint → build/gate
while stopped → tmux `make run` with the same ledger and explicit settings**.
No `--fresh-snapshot`, failed-store reuse, process suspension, signal escalation
or automatic bootstrap fallback. That checkpoint cycle was not needed here.

## Validation and next boundary

Synthetic fixtures distinguish CPU, blocking and runnable delay; verify missing
transitions become unknown; reject ambiguous joins; identify job-channel parking;
and compare CPU counters over matched timestamps. SVG XML parsing and weighted
profile sums are checked. Browser inspection verified flamegraph rendering and
no page errors or document-level horizontal overflow.

Next useful slice: bounded admission/dispatch/assigned-task markers joined to
Linux TIDs, plus a name distinguishing the coordinator from the feed. Use those
to classify the measured job-wait intervals and construct a same-observed-path
completion analysis. Do not change worker width, cache policy or read-ahead
based only on the parked-thread flamegraph.
