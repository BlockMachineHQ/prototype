# Overnight replay evidence (standalone Python 3, stdlib)

`profile-replay-night.py` observes one explicitly selected running process on
**P1 or A1**. It samples raw local Prometheus exposition, process stat/status/IO/
schedstat, host memory/CPU/PSI, and cgroup-v2 resource counters and limits along
the complete visible ancestry. Each source retains its own read timestamps or
error class/errno. Cgroup-v1 and inaccessible sources are recorded as missing.
No healthy-replay gate hides bootstrap, stalls, or fatal metrics.

## Launch on each selected host

These are host-local commands, after normal identity inspection in
[the host procedure](../docs/development/hosts.md). Run the two collectors in
independent tmux sessions on P1/A1; this tool does not open SSH connections.
Set `BM_PID` to the inspected live PID and `BM_REV` to the inspected **full
40-character revision**, rather than copying a historical PID/revision. The
running checkout must be clean at that revision. Scripts may live outside that
checkout; place the four profiling Python files together. `TOOLS` below is that
directory; no build or checkout replacement is required.

```sh
export TOOLS=/path/to/profiling-tools
export BM_PID=REPLACE_WITH_INSPECTED_PID
export BM_REV=REPLACE_WITH_INSPECTED_FULL_REVISION
export OUT=/home/bm/.blockmachine/logs/profile-night-$(date -u +%Y%m%dT%H%M%SZ)
tmux new-session -d -s bm-night-telemetry \
  -e TOOLS="$TOOLS" -e BM_PID="$BM_PID" -e BM_REV="$BM_REV" -e OUT="$OUT" \
  'exec python3 -B "$TOOLS/profile-replay-night.py" --pid "$BM_PID" --expected-revision "$BM_REV" --output "$OUT" --duration 43200 --interval 15 --budget-mib 2048'
```

The output parent must exist; the output directory must **not** exist. It is
created mode 0700. `--exe` and `--checkout` support explicitly inspected alternate
paths; defaults are `/home/bm/prototype/target/release/bm` and
`/home/bm/prototype`. No target discovery, restart, store operation or signal is
performed. Do not run this command twice against the same output path. Explicit
tmux environment arguments avoid stale values in an existing tmux server.

### Optional sparse perf (explicit opt-in)

Use this **instead of** the telemetry-only command, with a new output path and
session name. It captures process-local `cpu-clock` at 49 Hz, DWARF stacks, ten
seconds once per hour, at most twelve captures. Permissions for direct
`/usr/bin/perf` attachment must already exist; there is no sudo escalation or
host configuration change. Permission/loss/timeout failure finalizes the session
as failed. Telemetry continues while a capture runs and marks affected rows.

```sh
tmux new-session -d -s bm-night-perf \
  -e TOOLS="$TOOLS" -e BM_PID="$BM_PID" -e BM_REV="$BM_REV" -e OUT="$OUT" \
  'exec python3 -B "$TOOLS/profile-replay-night.py" --pid "$BM_PID" --expected-revision "$BM_REV" --output "$OUT" --duration 43200 --interval 15 --budget-mib 2048 --enable-perf --perf-every 3600 --perf-seconds 10 --perf-max 12 --perf-mib 32'
```

No scheduler/system-wide trace is enabled by the overnight tool. Existing short
capture modes remain in `profile-replay-capture.py`. The overnight tool reuses
its stat parser and environment-name allowlist, but implements its own collector
lifecycle because the legacy collector assumes healthy short windows and sudo.

## Artifacts and bounds

- `manifest.json`: tool hashes, host/kernel/clock tick rate, boot ID, PID/start
  ticks, executable path/device/inode/size/mtime, inspected checkout revision,
  bounded configuration and final status. Executable inode equality does **not**
  prove that a binary was built from the checkout revision. `/proc` identity is
  checked before/after each sample and between samples; PID reuse or executable
  replacement ends collection. Never silently follows a restarted BM.
- `samples.jsonl`: flushed raw metrics and proc/cgroup/host time series, source
  read windows, missing sources, sample schedule/lateness and perf activity.
  Not a proc-per-thread inventory, smaps scan, or allocation ownership profiler.
- Optional `cpu-NNNN.data`, `.log`, `.json`: independent recordings and finalized
  capture status, target identity and envelope. No fixed historical filenames.
- Defaults: 12 hours, 15-second cadence, 1 GiB budget. Launch examples select
  2 GiB. Hard input bounds: at most 24 hours, interval 1–3600s, budget 8–16384 MiB;
  perf 1–30s, spacing >=600s, <=24 captures, 1–128 MiB **per file**.
- Each source is capped at 4 MiB. Metrics use a fixed loopback URL with proxies
  and redirects disabled, 2-second socket timeout and elapsed read checks. A
  final blocking socket read can extend that elapsed window by up to its timeout.
  Per-file perf limits are enforced with `RLIMIT_FSIZE`. The session reserves
  both potential perf files plus 1 MiB for metadata before writing/launching.
  Budget accounting is logical file bytes, not filesystem block usage. Evidence
  is never rotated away; budget exhaustion ends the collector with exit 1.
- Collector SIGINT/SIGTERM ends collection and finalizes metadata. It signals
  only its direct unreaped perf child (INT, then KILL after 3s if necessary),
  never BM or a process group. Owned `sleep` has a finite <=30s lifetime. Cleanup
  can add up to two 3-second waits. Scheduling/kernel stalls can delay deadlines.
  Disk failure, SIGKILL or power loss cannot guarantee final metadata; `starting`
  / `running` with no final timestamp means **incomplete**, not successful.
- Environment persistence is a fixed allowlist inherited from the short
  collector, further restricted to numeric values. Current options include
  `ACCOUNT_VIEW_BYTES` (CLI default 4 GiB, replacing `NATIVE_VIEW_BYTES` with
  the same default), `REPLAY_EXEC_THREADS` and the storage trace/prefetch knobs.
  Retired cache/overlay/timeline settings are not collected. An absent setting
  is not synthesized as zero or as its CLI default. No BM cmdline, full environment, credentials, supplied URLs, or
  exception input text is persisted. Perf inherits only PATH and LC_ALL.
  Raw metrics and mmap/symbol evidence retain their normal labels/paths.

An ordinary completed session exits 0 even when some sources were missing;
`missing_sources` and offline quality must be reviewed. Failure, interruption
and budget exhaustion exit 1. Continuous observation makes no health verdict.

## Offline compare and arbitrary CPU profiles

After separately arranging evidence availability locally:

```sh
python3 -B ops/profile-replay-compare.py compare /evidence/p1-night /evidence/a1-night > /evidence/night-comparison.json
python3 -B ops/profile-replay-compare.py cpu /evidence/p1-night/cpu-0000.data --metadata /evidence/p1-night/cpu-0000.json > /evidence/cpu-0000-summary.json
```

`compare` needs only stdlib Python and accepts any number of session directories,
including failed preflight sessions. It retains every interval's missing/reset/
gap/parse quality. Metric rates use metrics read midpoints; proc CPU uses proc
read midpoints and the recorded tick rate. It never subtracts monotonic times
across machines. Summaries weight by covered seconds and advanced slots, not an
unweighted average of rates. Advancement uses exactly
`bm_replay_published_slot{commitment="processed"}`; confirmed/finalized and
retired shadow gauges are never fallbacks. Missing, ambiguous or invalid
publication measurements are unavailable. Processed advancement can regress
and is not successful execution work or contiguous coverage.

Wall-stage and executed-vote oracle emitters are retired. Missing wall results
are JSON null with `unavailable_retired` status; oracle checks are unavailable,
not zero mismatches. Historical wall parsing exists only in offline analysis
of saved evidence. No historical files are rewritten. Wall series retain **all** canonical labels,
especially `scope`/`stage`; scope totals are not added together. The underlying
historical wall counters include failed attempts, and verification overlaps execution.
Per-advanced-slot normalization is not per-executed-slot latency or a critical
path. Per-series wall denominators include only intervals with that series.

Detected counter decreases invalidate the entire metric interval. Missing
series are listed. Valid NaN/+Inf/-Inf values remain in raw evidence and mark only
their series unavailable for that interval; finite series remain usable. A
nonfinite processed slot prevents advancement normalization. Absent endpoints,
malformed/explicitly timestamped exposition, regressed processed slots,
nonpositive intervals, gaps >1.5x cadence,
and reads >half cadence are excluded. There is no bridging over missing JSONL
records. Reset-and-catch-up between samples cannot be detected. Cgroup data is
raw evidence only (no automatic cgroup reset/rate computation); membership and
ancestor sharing prevent attributing it entirely to BM. The loopback metrics
endpoint is operator-selected and **not PID-authenticated**.

`cpu` accepts arbitrary basenames and reuses the existing analyzer's decoding,
demangling and CPU accounting. It requires installed `perf` and `c++filt` on the
analysis machine, a complete overnight or legacy capture sidecar and sibling log, and runs without
sudo. It checks loss/ignored options, target PID and monotonic envelope; produces sampled CPU JSON,
not the legacy five-capture report. Decoding creates the analyzer's bounded
cache alongside the input and is outside the overnight collection budget.
No proc census ratio or lifetime-verified thread-role claim is made. Sampling
and PID attach races remain; a changed identity invalidates the session.

Independent nights, revisions, slots and hosts are observational comparisons.
The tool does not infer waste, dispatch readiness, causality, or causal speedup.

## Local synthetic validation

```sh
python3 -B -m unittest discover -s ops -p test_profile_replay_night.py -v
python3 -B ops/profile-replay-capture.py self-test
python3 -B ops/profile-replay-analyze.py self-test
```

Tests mock host/network/perf access and cover identity/PID reuse, reset and
missing evidence, interval quality, wall scopes, partial records, finite runs,
budget/interruption/failure finalization, environment redaction and exact-child
cleanup. Live Linux attachment and overnight overhead are unmeasured.
