# P1/A1 independent profiling review and telemetry handoff

Operator-authorized profiling only. Observed host UTC was **2026-09-12
21:55–22:01**, despite the local session date September 13. Host `ps` without
`TZ=UTC` displays UTC+2. No BM signals, checkout changes, builds, pulls, runtime
configuration changes, sudo, perf, third-party endpoints, or D1 access occurred.

## Review and validation

Reviewed `ops/profile-replay-night.py`, its imported stat parser/environment
allowlist, comparison implementation, tests, and operating documentation.
Original **17 tests and both capture/analyzer self-tests passed**. The first
live canaries failed before any sample with OSError errno12: Linux's proc sysctl
boot-ID handler rejected the reader's 4-MiB request. Changed only the profiler
reader to bounded 4-KiB chunks while retaining the 4-MiB total source limit.
Added a regression emulating that handler and checking total-limit rejection.
**18 tests and both self-tests then passed**; corrected 60-second canaries passed.
Failed evidence directories are preserved alongside corrected `-r2` directories.

Validation commands:

```sh
python3 -B -m unittest discover -s ops -p test_profile_replay_night.py -v
python3 -B ops/profile-replay-capture.py self-test
python3 -B ops/profile-replay-analyze.py self-test
```

Telemetry is safe for the selected scope: PID/start ticks/boot ID/executable
path/device/inode/size/mtime are pinned and rechecked between samples and around
reads. Target end/replacement fails closed, with no discovery or reattach.
Output is new-only, mode0700, with finite duration and logical-byte bounds.
Numeric configuration values alone pass the fixed environment allowlist;
the collector reads proc environ transiently to filter it, but persists no full
environment or command line. Both actual environment dictionaries were empty.
Exception input is redacted. Metrics use only loopback with redirects/proxies
disabled. Socket ownership was independently confirmed against the exact BM PID.
The endpoint itself is not cryptographically or continuously PID-authenticated.
Executable inode equality verifies the running file, not its build revision.

Optional perf implementation signals only its directly owned child. Live perf
and capability checks were not exercised: this handoff is telemetry-only.
Synthetic identity/cleanup tests do not establish absence of every kernel race.

## Canary results

Both ran approximately 21:57:12–21:58:12 UTC, 60 seconds, 15-second cadence,
2048 MiB bound, four samples and three intervals. Each had 56 missing-source
occurrences: 14 unavailable cgroup files per sample (cpuset/io controller files
on descendants and resource files absent at the hierarchy root). Metrics,
process reads, and other sources succeeded. Maximum schedule lateness was
P1 0.099s / A1 0.246s. Raw JSONL was 399,545 / 357,195 bytes, projecting roughly
183 / 164 MiB over eight hours at this size, well within the 2-GiB bound.

**Comparer limitation:** `bm_catchup_eta_seconds +Inf` makes its deliberately
strict parser reject all three full-metrics intervals. Saved `analysis.json`
reports `metrics:parse_failure` and no aggregate rate. The following selected
finite endpoint counters were calculated separately, using the first/last
metrics source midpoint timestamps; they are not the comparer's quality-approved
aggregate. No raw metric was changed or coerced.

| Observation | P1 | A1 |
|---|---:|---:|
| Covered endpoint seconds | 45.091793 | 44.947242 |
| Processed slot | 446484677→446484736 | 446500237→446500307 |
| Advancement/s | 1.308442 | 1.557381 |
| Reported lag | 52492→52582 | 36940→37000 |
| Process CPU cores, three intervals | 2.793 / 2.763 / 2.858 | 2.823 / 2.994 / 2.935 |
| RSS, KiB | 24049688→24084912 | 46783296→46933148 |
| Anonymous RSS, KiB | 18326688→18417168 | 17296348→17274048 |
| Bank-hash mismatches / flush-error gauge | 0 / 0 | 0 / 0 |
| Computed unreconciled total | 145→145 | 180→180 |
| Phase | 9→9 | 9→9 |

Both runs advanced slowly with increasing lag. Different revisions and slots
prevent a causal comparison. This is a collection canary, not replay acceptance.

## Exact launch and initial verification

Both `/home/bm/prototype` worktrees were clean before attachment and at initial
verification. Exact executables matched `/home/bm/prototype/target/release/bm`.
Prelaunch evidence includes revision, executable stat, socket ownership, tmux,
and transferred tool hashes. The prelaunch file's own hash was captured while
being written and must not be used as its final checksum.

| Identity | P1 | A1 |
|---|---|---|
| Checkout revision | `8f09ea15765de3cc7e9687d13e265f66c3f610b8` | `f48f4157ce0a08d84ab213cf422ffb80adc4021c` |
| BM PID / start ticks | `295233` / `38158691` | `1173544` / `28120579` |
| Executable device / inode | `65027` / `927085` | `65027` / `944800` |
| Collector PID | `1605685` | `2514738` |
| Independent tmux session | `bm-night-d2a4fd4-pid295233` | `bm-night-d2a4fd4-pid1173544` |
| Start UTC | `2026-09-12T21:59:32.976339Z` | `2026-09-12T21:59:32.827884Z` |
| Output under `/home/bm/.blockmachine/logs/` | `night-8h-d2a4fd4-pid295233` | `night-8h-d2a4fd4-pid1173544` |

Each session executes (with its table PID, revision, and output):

```sh
exec python3 -B /home/bm/.blockmachine/logs/night-tools-d2a4fd4/profile-replay-night.py \
  --pid PID --expected-revision FULL_REVISION \
  --output /home/bm/.blockmachine/logs/OUTPUT \
  --duration 28800 --interval 15 --budget-mib 2048
```

Stdout/stderr paths are
`/home/bm/.blockmachine/logs/night-tools-d2a4fd4/telemetry-p1.log` and
`/home/bm/.blockmachine/logs/night-tools-d2a4fd4/telemetry-a1.log` on their hosts.
Exact collector command lines are saved in `collector-p1.txt` / `collector-a1.txt`.
Six valid JSONL rows per host were verified through **22:00:48 UTC** with the
same target identities, successful metrics reads, and live Python tmux panes.
At that check output occupied 600,561 / 537,104 bytes. Collector RSS at ~90s
was 30,124 / 30,948 KiB, with less than one displayed second of cumulative CPU.
This bounds initial cost only; long-run overhead remains unmeasured.

The manifest's `samples`/`missing_sources` counters remain zero while running
because they are published again only at finalization; inspect JSONL for live
progress. Expected duration end is approximately **2026-09-13 05:59:33 UTC**.
The integrator can stop/redeploy P1 through its separate authorization: this
collector exits on the old target's end and **will not follow the replacement**.
Target exit is recorded as failed identity/read evidence, not an ordinary
eight-hour completion. No collector stop is needed to permit that handoff.

## Artifacts and provenance

Exactly four required Python files plus `profile-replay-night.md` were
transferred into `/home/bm/.blockmachine/logs/night-tools-d2a4fd4` on each host,
after verifying the parent with `ls`. The corrected collector was retransferred
after tests. Base revision is `d2a4fd4e80ead0a8206fe75e245c3f989b8c819b` with
pre-existing uncommitted tool changes, not a committed release. Deployed collector
SHA256: `5fc281d1f7b41c510b169ee6e946b3cee25acaef5d5b741a5ea7e7c4f89cbd72`.
Other transferred file hashes are in the prelaunch evidence and canary manifests.
No commit or push was made.

This report directory contains exported raw failed/corrected canaries,
corrected-canary strict analyses, prelaunch/collector identity evidence, and
**initial-only snapshots** of the running eight-hour directories. Remote JSONL
continues growing; these local copies do not represent completed sessions.
Remote raw evidence and manifests remain authoritative for eventual completion.
