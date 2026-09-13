# Final read-only P1/A1 and local supervisor handoff

Observation: **2026-09-13 06:33:56–06:36:43 UTC**. Both expected runtimes,
collectors and the local supervisor remain live. A1 maintains bounded sampled
near-tip progress, but oracle coverage fails: age-outs are now **91**, versus86
at the supplied06:20:59 observation and79 at the earlier bounded cohort endpoint.
P1 remains substantially behind and loses ground over the independent window.

Only read-only inspection was performed; this report is the sole requested file
write, via apply_patch. No profiles, tests, host/runtime mutations, STATUS edits
or commits. No process was restarted or stopped. No local environment, argument
list or token was inspected; remote environment access selected only the exact
wait-attribution key. No maps or page-fault work.

## Exact live identity

Both `/proc/<pid>/exe` resolve to `/home/bm/prototype/target/release/bm` and hash
identically to that checkout executable. Both `/home/bm/prototype` worktrees are
clean (`git status --porcelain` empty). This verifies live/disk identity, not an
independent reproducible build. Port9100 listeners were authenticated to these
PIDs with `ss` before loopback metric reads.

| Field | P1 | A1 |
|---|---|---|
| Host | `bm-eu-p1` | `bm-eu-a1` |
| PID | 1830635 | 2822765 |
| Start UTC | 2026-09-13 04:22:42 | 2026-09-13 05:12:17 |
| Linux start ticks | 45629371 | 34442445 |
| Revision | `521cdab59011d77f48fa49062e3ee1fe7b722673` | `32329a29c4ab5b6fc9c675f6402c6256fc03b764` |
| Wait attribution | `BM_REPLAY_WAIT_ATTRIBUTION=1` | exact key unset |
| Runtime tmux pane | `bm-p1-reuse-521cdab:1.1`, live make | `bm-a1-32329a2-reuse:1.1`, live bash |
| Collector tmux pane | `bm-p1-night-521cdab-p1830635:1.1` | `bm-a1-mon-32329a2-p2822765:1.1` |
| Collector PID / start UTC | 1830668 /04:23:09 | 2822799 /05:12:47 |

SHA-256:
- P1: `e0883e0d650d92418f7518d27ad301a79e394ad81a439bbbda2db7b3fa70746b`
- A1: `e174dcf03ffb31b8b52569f8ba3bbcadff3be7a21a3348bbd7ee26dd87983dd6`

Runtime logs under `/home/bm/.blockmachine/logs/`:
P1 `bm-20260913T042242Z.log`; A1 `bm-20260913T051218Z.log`.
At06:36:10 their sizes were45,335,614/34,790,375 bytes, with timestamps through
06:36:10.270093/06:36:10.055684. Bounded last256KiB scans found zero
ERROR/panic/fatal/exit lines among727/742 complete interior lines; this is not
a whole-run log audit. Default ledger/snapshot paths are the existing supplied
`/home/bm/.blockmachine/{ledger,snapshots}` handoff; argv was not re-read.

## Current host metrics and resources

| Measurement | P1,06:36:29 UTC | A1,06:36:33 UTC |
|---|---:|---:|
| Selected processed slot | 446621474 | 446635927 |
| BM gossip tip | 446635966 | 446635979 |
| Signed gossip-minus-processed gap | 14492 | 52 |
| Computed | 58504 | 72880 |
| Matched | 58425 | 72781 |
| Unreconciled age-outs | 70 | 91 |
| Computed pending | 9 | 8 |
| Oracle floor | 446613215 | 446627691 |
| Oldest unreconciled/pending slot | 446613394 | 446628026 |
| Mismatch / cluster disagreement | 0 /0 | 0 /0 |
| Shred prefetch faults / overlay flush error | 0 /0 | 0 /0 |
| Filesystem available bytes,06:33:56 | 375567302656 | 1380095606784 |
| Host available memory bytes,06:33:56 | 14542311424 | 51031363584 |

Accounting closes: P1 **58504=58425+70+9**; A1 **72880=72781+91+8**.
Age-outs since supplied06:20:59 increased P1 +3 and A1 +5. A1's total is +12
above the05:59:40 bounded cohort endpoint. Pending is not matched coverage.
Both hosts have no swap. These are asynchronous point scrapes, not independent
provider observations or continuous guarantees. Exact `pgrep -x perf` returned
no matches on both hosts (rechecked06:36:31–06:36:35) and locally at06:35:21;
thus no exact-name perf process, owned or otherwise, was observed.

## Existing collectors and finite deadlines

Both manifests specify8h,15s cadence,2GiB budget, **perf disabled**.
Nominal collection deadlines are derived from manifest starts; budget/failure
can end collection earlier. They are collector deadlines, not bm shutdown times.

| Field | P1 | A1 |
|---|---|---|
| Collector directory below `/home/bm/.blockmachine/logs/` | `night-8h-521cdab-p1830635` | `night-reuse-32329a2-20260913T0506Z/telemetry` |
| Manifest start UTC | 04:23:09.424525 | 05:12:48.060594 |
| Nominal deadline UTC | 12:23:09.424525 | 13:12:48.060594 |
| `samples.jsonl` growth | 48097490→48188893 bytes | 27346600→27515958 bytes |
| Latest file mtime UTC | 06:36:24.747879 | 06:36:33.364138 |

Growth was observed across06:36:10→06:36:29/33, alongside live collector PIDs
and nondead tmux panes. No automatic effect was introduced for a stopped process.

## Local supervised Yellowstone capture

Directory:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/night-yellowstone-supervised`.
Supervisor **PID9188**, parent1, start04:50:15UTC; current leg2 child **PID13793**,
parent9188, start05:50:14UTC. Both were live at06:36:08. `lsof` identifies stdout
and stderr as sibling `night-yellowstone-supervised.stdout` and
`night-yellowstone-supervised.stderr` files (under the same temporary parent).
Raw leg output and manifest are the evidence sources; output streams were not read.

Manifest:8h total,1h legs,16 attempts,256MiB total cap,5s interval/timeout,
two BM sources. Nominal overall deadline **12:50:15.160552 UTC**, approximately
6h13m32s remaining at06:36:43; leg2 bound approximately **06:50:14 UTC**.
The max720 samples can rotate the child earlier. Errors, byte cap or exhausted
attempts may terminate earlier; limits use monotonic time. Manifest remains7
complete records: leg1 exited0/complete, empty stderr, then leg2 started; no
leg2-end or run-end. Leg2 grew **1503642→1531491 bytes** between06:35:21 and
06:36:08, latest mtime06:36:06.445894UTC.

### Most recent fifteen-minute analysis snapshot

Use only complete newline-terminated JSON records from a fixed-size prefix;
require unique six-observation rounds. Select provider receives within900s of
the latest complete round. Selected **leg2 samples361–540**,180 complete rounds,
**1080 successful observations, zero failures**. Provider endpoints:
**06:20:20.446935–06:35:15.828082 UTC**,895.381147 wall seconds; earliest row
06:20:20.446879, last BM receipt06:35:16.412807UTC. Sampling leaves the first
approximately4.62s of the requested trailing900s without an endpoint. Wall and
monotonic durations differ slightly; rates use the recorded monotonic durations.

Rates sum only adjacent successful same-leg sample deltas and each series' own
monotonic elapsed time. No restart, missing sample or child-clock boundary is
bridged; this window lies entirely in leg2. No slot regression occurred.

| Series | Advancement / own elapsed seconds | Slots/s | Latest slot |
|---|---|---:|---:|
| Yellowstone processed | 2843 /895.351077 | 3.175291 | 446635732 |
| Yellowstone finalized | 2843 /895.351091 | 3.175291 | 446635701 |
| P1 source0 | 2535 /895.345815 | 2.831308 | 446621193 |
| A1 source1 | 2838 /895.361980 | 3.169668 | 446635710 |

Independent gaps use each BM row's same-round provider operand; subtraction was
validated. Percentiles are nearest-rank over180 successful samples:

| Provider-minus-BM gap | Start→end | Min /p50 /p95 /p99 /max | Mean |
|---|---|---|---:|
| P1 | 14231→14539 (+308) | 14231 /14433 /14579 /14587 /14589 | 14437.100 |
| A1 | 17→22 (+5) | 2 /15 /71 /92 /96 | 20.489 |

Largest adjacent receive intervals: provider processed5.075508s,
finalized5.075380s, P1 5.198832s, A1 5.174405s. A1 repeated its slot13 times;
the other three series had no repeats. Latest complete round540 has all six
statuses `ok`; latest-blockhash context slots equal corresponding GetSlot values
446635732/446635701. These are not bank hashes or replay-fidelity proof.

Historical failures across inspected prefixes remain117 A1 rows in leg1:
68 `http_error` and49 `missing_metric`, no other observation failures. The prior
report brackets last→first A1 success05:06:38.498846–05:16:28.480101UTC
(589.981255s); no rates here span that restart/observation-loss boundary.
Likewise, the leg1→2 process gap0.000141s is distinct from the measured provider
receive gap0.869522s; neither is treated as observed throughput. Source0=P1 and
source1=A1 mapping follows the supplied launch mapping, now joined with current
host identities; local records themselves do not encode BM PID/revision.

Fixed prefixes analyzed at06:35:21UTC (all have zero partial tail):

| File | Bytes / complete records | SHA-256 |
|---|---|---|
| `events.jsonl` | 1561 /7 | `b8696ae85e5007a67d6fbe38e6c9677f5aa7f5f22dc5cb7e30244a265264811f` |
| `leg-001.jsonl` | 2003943 /4323 | `906cde875dc11653156e4b2c2bf135919fc1da5cabb8bba1e8af1ada06a474f7` |
| `leg-002.jsonl` | 1503642 /3248 | `15fc83a6424a36a7e5e7187646c802b01e278c9367268c4a17ecf451b2f0dd4a` |

**Handoff:** existing runs and finite collectors remain active. A1 sampled
near-tip progress does not resolve new-cohort age-outs, pending reconciliation,
long-run stability or independent bankhash fidelity; P1 catch-up still fails.
Earlier source/boundary detail: [provider report](2026-09-13-yellowstone-post-restart-thirty-minute.md)
and [post-cohort follow-up](2026-09-13-post-cohort-followup.md).
