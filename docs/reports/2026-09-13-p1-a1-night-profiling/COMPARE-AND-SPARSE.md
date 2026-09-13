# Finite-series comparison fix and old-run sparse profiling

Follow-up evidence, host UTC **2026-09-12 22:14–22:35**. This supersedes the
earlier README's current comparison blocker and telemetry-only profiling state;
the earlier report remains the evidence of that launch.

## Comparison fix and validation

`profile-replay-compare.py` now accepts valid Prometheus NaN/+Inf/-Inf without
rejecting unrelated finite measurements. Raw JSONL is unchanged. Nonfinite
series are excluded from their own differences and listed in each interval's
`nonfinite_series`/`unavailable_series`, with unavailable interval counts in the
summary. They are never zero-filled. Nonfinite processed-slot endpoints prevent
advancement normalization; finite proc measurements remain independent.
Detected finite counter resets still invalidate the metrics interval as before.

Regression covers infinite catch-up ETA, a nonfinite counter endpoint, preserved
finite advancement/wall work, unchanged raw input, strict JSON serialization,
and unavailable processed-slot handling. Two initial test failures were fixture
expectations (the synthetic row has no proc source; floating-point rate requires
approximate equality), corrected before validation completed.
**19 tests and both capture/analyzer self-tests passed** using the commands in
the original report. No Rust/runtime changes or commits.

New reports generated from the already-transferred, unchanged evidence:

- `canary-compare-finite.json`: corrected 60-second canaries, three usable
  metrics intervals on each host.
- `baseline-compare-finite.json`: initial telemetry snapshots from the previous
  handoff, **not the complete eight-hour sessions** and not the later perf windows.
  P1 has six covered intervals; A1 seven. Unequal transferred snapshot endpoints
  are explicitly retained.

| Window / host | Covered seconds | Advancement/s | Execute ms/advanced slot | Root flush barrier ms/advanced slot |
|---|---:|---:|---:|---:|
| Canary P1 | 45.091793 | 1.308442 | 601.434 | 42.432 |
| Canary A1 | 44.947242 | 1.557381 | 451.425 | 64.437 |
| Baseline P1 | 90.094202 | 1.243143 | 586.567 | 92.878 |
| Baseline A1 | 105.066383 | 1.532365 | 476.826 | 42.268 |

All four reports have empty interval-quality error counters. Catch-up ETA alone
is nonfinite/unavailable in each interval. Previously reported missing cgroup
sources remain explicit. Wall scopes overlap and must not be summed; these are
counter deltas per advanced slot, not isolated execution latency or causal
cross-host speedups. Existing `-r2/analysis.json` files preserve the old rejected
comparison output rather than being overwritten.

## Capability and identity inspection

Before recording: both checkouts clean at P1
`8f09ea15765de3cc7e9687d13e265f66c3f610b8` / A1
`f48f4157ce0a08d84ab213cf422ffb80adc4021c`; exact target PIDs
295233/1173544, start ticks38158691/28120579, same executable inodes as the
original handoff. Both `perf version` and `sudo -n perf version` returned
6.12.107. Read-only `sudo -n perf list 'sched:*'` included switch, wakeup,
wakeup_new, process_fork and process_exit. No perf process was already running.
The standard logs parent was verified with `ls` before creating new mode0700
sessions. Minimal pinned manifests avoided the legacy CLI's full cmdline export.

Used the transferred existing bounded `profile-replay-capture.py`, with
`--directory` referencing those exact PID/start-time manifests and
`--expected-revision` selecting the clean checkout. It repeats identity checks
during capture; it caps each recording at384MiB and the session at1536MiB,
with duration+75s timeout and owned-recorder-only stop handling. No stop handler
was needed. Exact recorder argv, process snapshots and checkpoints are in each
capture JSON sidecar.

## Capture outcomes

Remote directories (also the names of local exported evidence subdirectories):

- P1: `/home/bm/.blockmachine/logs/sparse-d2a4fd4-pid295233`
- A1: `/home/bm/.blockmachine/logs/sparse-d2a4fd4-pid1173544`

CPU was requested first: **20s, cpu-clock,49Hz, DWARF8192**, process-local.
P1 `cpu-221440`, A1 `cpu-221441` both exited **255** after approximately1.81s /
2.60s, with empty stderr/stdout logs and no bound-stop. The scripts rejected both
captures. Their roughly72MiB data files are incomplete and **not CPU profiles
accepted for attribution**. The failure cause is not established by available
diagnostics; capability listing alone did not establish successful attachment.
No JIT, symbol, sampled-leaf or CPU-stack attribution is claimed.

Then separate **10s scheduler** captures, both `scheduler-221508`, completed
return0 without bound-stop or ignored recording options. Capture envelopes were
22:15:08.810–22:15:20.851 UTC P1 and22:15:08.761–22:15:21.587 UTC A1; decoded
event coverage10.010705 /10.008992 seconds. These are system-wide scheduler
tracepoints, with BM membership filtered using proc thread snapshots and fork
ancestry. No concurrent CPU/scheduler recording or recording/decoding occurred.

After recording ended, the existing analyzer decoded each scheduler using
`perf_script(..., stacks=False, cpu=False)` (bounded180s `sudo -n perf script`),
validated its sidecar/log, and ran `scheduler_profile(events, [], initial, pid)`.
Output: **466,575 /595,873 events**. P1 reported one out-of-order event; the
analyzer sorts timestamps before state reconstruction. Both decoders emitted
generic `trace`-field warnings for non-trace event types; actual scheduler
tracepoints decoded. No lost-events warning was reported. P1/A1 quality includes
31/23 switch-outs without observed running and172/379 racing/redundant wakeups;
unknown state is retained, not guessed.

## Actual scheduler CPU/wait-state attribution

Times below are **summed thread-seconds**, not wall seconds. CPU share is the
role's observed running time divided by all BM observed running time, not by
sampled CPU weight. Shared/truncated thread names limit semantic role certainty.

| Role | P1 running s / CPU share | A1 running s / CPU share | P1 runnable s | A1 runnable s |
|---|---:|---:|---:|---:|
| Transaction handlers |16.151 /55.91%|14.204 /52.16%|3.259|1.587|
| Verification |3.890 /13.47%|3.618 /13.28%|0.143|0.072|
| Feed/coordinator shared name |1.694 /5.86%|2.022 /7.42%|1.739|1.172|
| Flush |0.247 /0.86%|0.335 /1.23%|0.021|0.008|
| Exec pool/rebase/helpers |0.766 /2.65%|0.271 /0.99%|0.149|0.092|

All BM totals:

| State | P1 thread-seconds | A1 thread-seconds |
|---|---:|---:|
| Running |28.886|27.233|
| Runnable |15.535|10.542|
| Sleeping |736.376|876.297|
| Uninterruptible |2.407|1.247|
| Unknown |156.490|352.420|

Observed running corresponds to approximately2.885 /2.721 cores over each
decoded event window. Handler uninterruptible time2.072 /1.062 thread-seconds
accounts for most observed D-state time; flush contributes0.263 /0.139.
Sleeping handler time58.195 /91.055 and exec-pool time94.068 /138.010 are
observed states, **not evidence of wasted work, locks, dispatch starvation or
specific I/O causes**. In particular A1 has140.130 handler thread-seconds of
unknown state, which must not be recast as sleep.

No switch-stack recording was requested or collected. Consequently **all
738.783 /877.544 blocked thread-seconds are stack-unattributed**. The evidence
supports state and thread-role attribution only; CPU-stack and wait-cause
attribution remain explicit blockers.

## Evidence availability and final host state

Each remote session preserves root-owned mode0600 `.data`, ordinary-user
sidecars/logs, decoded scheduler cache and `scheduler-summary.json`. Local
exports contain the sidecars/logs and full scheduler summary (per-thread states,
role totals, quality and timeline). Recursive raw scp failed on root-owned data
and hit its240s tool timeout; subsequent explicit JSON/log transfers succeeded.
No chmod/chown or privileged non-perf file export was attempted. Raw `.data`
remains on each host at the paths above; do not mistake local exports for a
complete raw-perf backup. Any partially downloaded cache is not authoritative.

At **22:35:25 UTC**, no perf process remained on either host. Both BM PIDs and
the original telemetry collectors1605685/2514738 were live; both checkouts
remained clean at the exact revisions. Eight-hour collectors remain exact-PID,
with no reattach. No BM signals, packages, sysctls, builds, pulls, runtime changes,
or D1 access occurred. Sudo was restricted to perf capability and recording/
decoding commands. No commits or pushes.
