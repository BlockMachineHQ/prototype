# D1 native-cache CPU and thread-state profile — 2026-09-12

**[Open the flamegraphs and thread timeline](index.html).**

**[PDF report](d1-native-cache-profile.pdf)** — printable vector flamegraphs,
thread timeline and capture-quality tables.

| Evidence | Files |
|---|---|
| All BM CPU | [Embedded flamegraph](index.html#cpu-all) |
| Replay CPU | [Embedded flamegraph](index.html#cpu-replay) |
| Execution-pool CPU, including transactions/rebase/helpers | [Embedded flamegraph](index.html#cpu-handlers) |
| Replay blocked stacks | [Embedded flamegraph](index.html#blocked-replay) |
| Execution-pool blocked stacks, including parking | [Embedded flamegraph](index.html#blocked-handlers) |
| Other execution-pool blocking, identified parking removed | [Embedded flamegraph](index.html#blocked-handlers-other) |
| Selected scheduler chronology | [Embedded timeline](index.html#threading) |
| Numeric evidence | [Summary](summary.json) |

The self-contained HTML preserves the flamegraphs and selected-thread timeline.
Decoded profile JSON, standalone SVGs, Speedscope and full Perfetto exports were
removed from this repository directory at operator request. They can be recovered
from the retained D1 raw captures using the commands below. Recovered Speedscope
samples are aggregated; use Left Heavy or Sandwich, not their artificial ordering
as a timeline. Recovered Perfetto data carries chronological scheduler intervals.

## Outcome

D1 continued catching up during the bounded capture sequence. Unprofiled30s
windows measured **4.127/s before and4.391/s after**; processed gap declined
287→257 and122→87 respectively. No capture envelope added a mismatch or computed
age-out. The preexisting aged-out count was1; the later14:31:49 handoff found4.
This remains an oracle-coverage gap, despite zero bank-hash mismatches.

The primary CPU profile identifies **0.486% JIT-compilation-path sample weight**
and0.697% other program-loading-path weight. Verification threads account for
33.735% of sample weight. These are sampled-stack observations, not an exact
CPU census or a controlled before/after speedup attribution.

Root flush-barrier elapsed remains exposed: **40.28ms per advanced slot** during
the main collector envelope,55.65/54.25ms in the surrounding unprofiled windows.
Verification consumes CPU but its measured join tail is only1.76ms/advanced slot
in the main envelope (4.07/2.94ms in baselines), because it overlaps execution.
Thus expensive verification CPU alone does not establish the main wall bottleneck.

## Deployment and authorization

Operator approved importing the adjacent worktree's profiling tools/fixes and
bounded sudo-perf attachment/export on D1. No BM stop, restart, build, checkout
change, package install, kernel setting, service, firewall or store operation was
performed. Scripts were streamed over SSH stdin; none was installed into D1's
running checkout.

- Host:bm-eu-d1,12 logical CPUs,31.34GiB RAM, no swap; Linux/perf6.12.107.
- Clean revision:f9bb453a85f9c45f96faa6835570b8c38b74f988,
  branch bm-storage-independent-replay.
- PID408418, start ticks12089622; executable
  `/home/bm/prototype/target/release/bm`, device/inode65027:689544.
- Build ID:8fc223ddbb2d77040c5ac7b0605eb35a5a17f020.
- tmux0:1.1, `make run`; log
  `/home/bm/.blockmachine/logs/bm-20260912T131322Z.log`.
- Ledger/snapshots at default `/home/bm/.blockmachine/{ledger,snapshots}`.
- Jito ingress; gossip8002, ingress8001, repair9001, metrics9100, RPC8100,
  stream8101; shred RAM2048 slots/2147483648 bytes; read cache4294967296 bytes.
- No allowlisted cache/read-ahead/timeline startup settings were set. This
  revision uses native count-based program eviction, not old BM cache tiers.

## Captures and bounds

Raw files and compressed decode caches remain on D1 under:

```text
/home/bm/.blockmachine/logs/profile-20260912T141721Z-bm-eu-d1/
```

| Capture | Requested interval / purpose | Complete envelope UTC | Advancement/s |
|---|---|---|---:|
| baseline-141751 |30s unprofiled |14:17:21.359–14:17:51.404 |4.127 |
| pilot-141801 |5s CPU49Hz DWARF |14:18:01.821–14:18:18.699 |4.029 |
| cpu-141832 |30s CPU49Hz DWARF, primary |14:18:32.331–14:19:14.642 |3.971 |
| cpu-141928 |10s CPU49Hz, joint capture |14:19:28.669–14:19:50.530 |3.888 |
| scheduler-141928 |10s system-wide scheduler transitions |14:19:28.667–14:19:41.502 |3.818 |
| switch-fp-141928 |10s process-local switch stacks |14:19:28.668–14:19:41.502 |3.818 |
| cpu-142002 |20s CPU199Hz, leaf-only census analysis |14:20:02.552–14:20:35.101 |3.287 |
| baseline-142116 |30s unprofiled |14:20:46.919–14:21:16.980 |4.391 |

Collector envelopes include perf initialization and metadata finalization; they
are not the exact sampling windows. The short, different-slot windows do not
isolate profiling overhead. All envelopes began behind tip and decreased the
processed gap. This was not an at-tip idle-only profile.

Main sampling used `sudo -n perf record --clockid mono --no-buildid-cache -m256
--proc-map-timeout60000 -e cpu-clock -F49 --sample-cpu --call-graph dwarf,8192
-p408418 -- sleep30` (flags/arguments separated normally; exact argv is in the
source capture JSON). Scheduler recording used sched_switch/wakeup/wakeup_new/
process_fork/process_exit; process-local switch stacks used count32 and frame
pointers. D1 lacks BPF skeletons, so `--off-cpu` was deliberately not attempted.

Bounds were30s maximum recording duration,384MiB per capture,1.5GiB recording
session,180s per decode,256MiB per compressed decode output and128MiB filtered
export. Identity/health/output/deadline checks stop only an identified owned perf
recorder. No bound fired. Recording output was644,947,189 bytes before the last
baseline; total evidence including decode caches was668,554,726 bytes at handoff.
All selected recordings exited0 with no lost-chunk warning. CPU/switch recordings
did warn about opening a few exited short-lived TIDs; those coverage limits remain
in the exported logs. No claim of exhaustive short-lived-thread capture is made.

## CPU work

The main capture has4734 samples over29.974851s,96.612244 sampled CPU-clock
period-weight seconds. Role shares:

| Role | Sample weight share |
|---|---:|
| Persistent execution pool, combined |43.240% |
| — transaction work identified from stack (subset above) |16.329% |
| — other/unresolved execution-pool work (subset above) |26.912% |
| Verification |33.735% |
| Feed / scoped coordinator, shared name |7.098% |
| Flush |3.169% |
| Other BM/replay threads |12.759% |

The dominant resolved leaf is SHA-256 digest_blocks,19.73% of sampled weight.
Stacks through native entry verification / next_hash_with_signatures account for
about26.66% inclusive weight; these overlapping function figures must not be
added together. Account-resolution/loading-path classification is7.73%, but
truncated chains and unresolved leaves prevent treating it as total account cost.
Matched stacks include SBPF memory mapping, account reads and shared-read stake
rebasing; embedded SVG hover details preserve the displayed symbol ancestry,
and the complete stack export can be recovered from D1.

## Persistent execution-pool states and waits

The scheduler stream spans10.007158s and reconstructs167 BM thread lifetimes.
D1 has persistent bmReplayExec workers rather than P1's per-slot bmReplayFlow
handlers. Their lifetimes include transaction work, rebase/finalization and parking.

| State | Share of summed execution-pool thread lifetimes |
|---|---:|
| Running on a guest CPU |15.797% |
| Runnable |7.750% |
| Interruptible sleeping |71.967% |
| Uninterruptible |3.743% |
| Unknown/inconsistent boundary |0.743% |

Subsets of the blocked durations (not additional time to add to that table):

-44.130 thread-seconds matched Rayon pool parking.
-27.178 thread-seconds matched unresolved futex/channel/lock waits.
-3.736 thread-seconds matched file-backed paging stacks (3.733% of pool lifetime).
-0.715 thread-seconds remained unattributed.

No blocked stack was identified specifically as ExecJob receive. This is not
evidence that workers never wait for jobs. A large channel wait is symbolized as
`Channel<SlotComplete>::recv` on an execution-pool thread; incomplete ancestry or
optimized symbol aliasing prevents identifying the actual channel from that name.
It remains in the unresolved futex category. No dispatch-readiness, task IDs or
bank-critical-path capture is present, so these waits do not prove avoidable
scheduler delay. The kernel's running state is not a hardware CPU-service census.

## Quality and useful next investigation

16.498% of primary CPU leaf weight is unresolved, including libc and generated
code mappings. Matched-inner-interval sample/process CPU ratios were91.945% for
the main profile and94.310% for the199Hz repeat. Missing weight is not assigned
to any function; repeat leaf-only data does not replace the main callgraph.

Switch-stack joins require an exact TID/CPU/next-TID/state key, one match within
50us, and a blocked interval of at least100us.97.844% of classified BM blocked
duration matched a stack; this includes long parking intervals and is not97.844%
coverage of assigned work.163 redundant/racing wakeups and41 inconsistent
switch-out predecessors were counted; uncertain intervals remain unknown.
Every reconstructed thread's states sum to its observed lifetime.

The measured exposed cost points first toward **root flush/barrier work and
account/paging service**, while native verification is a substantial CPU consumer
that mostly overlaps execution. Establishing avoidable dispatch delay needs
task-level readiness evidence. The current profile is not authorization to change
those paths or a controlled comparison with P1's different revision/workload.

## Tools and validation

Imported the two standalone tools from commit3e7931ae3a7bd88bd0103f3d0c9074764573d909.
Reviewed adjacent working-tree inputs were capture blob20e2be4ff848f04b9581c99bf25f74b57082cc54
and analyzer blob09b9de5c49fd70b243c57a31cf15835bb3103fff; adopted their relevant
overwrite/unsupported-option, decode cache, capture-name, census and accounting
fixes, then generalized host/report identity and persistent-worker classification.
The source worktree and its uncommitted P1 report were not modified or imported.
No catch-up runtime/cache changes or finite in-process timeline instrumentation
were brought into this branch.

Analyzer self-tests passed scheduler partitioning, censored/inconsistent states,
ambiguous joins, parking, matched CPU census, persistent-worker inference,
unclassified pool work, rejected captures/foreign export directories and SVG
parsing. Actual rendering validates all Speedscope frame indices/weight totals
and scheduler/CPU accounting sums. Python CLI syntax and git whitespace checks
passed. Post-capture collector hardening adds privileged executable-link verification
for sudo-owned perf before an emergency interrupt; mocked tests verify the exact
owned-perf signal and refusal to signal BM. No emergency interrupt was needed
during these captures. No Rust runtime changed, so the Rust gate was not rerun. No capture or
decode failed; the intentionally unsupported BPF backend was skipped.

To regenerate, first recover the filtered profile with the fetch command below;
`profile.json` is a required render input and is not kept in this final directory.
Then render only the final HTML and summary:

```sh
python3 ops/profile-replay-analyze.py self-test
python3 ops/profile-replay-analyze.py render docs/reports/2026-09-12-d1-native-cache-profile --final-only --quiet
```

The13-page landscape PDF was exported from the HTML with headed agent-browser,
parsed/visually checked and opened in macOS Preview at operator request. The
first browser session changed launch options and produced a blank draft; it was
replaced. A subsequent full-SVG print exceeded120s. Removing hover-only SVG title
nodes from the print DOM and allowing a longer export completed successfully;
the graphs, their weights and all scheduler intervals were preserved. Original
HTML retains full symbol/hover evidence. Browser page-error
inspection was empty. These were local presentation issues, not capture failures.

During artifact cleanup the PDF was regenerated from the self-contained HTML to
remove links to deleted auxiliary exports. Print-only timeline rectangles were
batched into equivalent color-grouped vector paths; underlying intervals and
numeric results were unchanged.

Recover the filtered evidence from its retained D1 sources (subject to host access
authorization). This recreates the intermediate `profile.json`; omit `--final-only`
when rendering if you also need standalone analysis exports:

```sh
python3 ops/profile-replay-analyze.py fetch docs/reports/2026-09-12-d1-native-cache-profile \
  --host bm-eu-d1 \
  --remote-directory /home/bm/.blockmachine/logs/profile-20260912T141721Z-bm-eu-d1 \
  --cpu-name cpu-141832 --joint-cpu-name cpu-141928 \
  --scheduler-name scheduler-141928 --stacks-name switch-fp-141928 \
  --repeat-cpu-name cpu-142002
```

## Handoff

At14:31:49UTC D1 still ran the same PID/executable on clean f9bb453. No perf
process remained. Processed446452853 versus max(tip,ingress)446452868: **15-slot
processed gap**, reported rooted replay lag51. Accounting: **12402 computed =
12388 matched +4 aged-out unreconciled +10 pending**, mismatch0, prefetch0,
flush-error0. The age-out count increased after the capture envelopes; oracle
coverage and sustained acceptance remain open. Disk free409GiB; RSS21439800KiB.
The process remains live; no background observer or profiler remains attached.
