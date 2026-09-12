# P1/A1 R&D session — blocked deployment handoff

## Outcome

Parallel worktrees produced a locally gated shared-native replay candidate,
opt-in wait attribution, independent profiling tools, and a bounded Yellowstone
reference client. **No tip-hold result, degradation root cause, fresh bootstrap,
or reclaimed disk space is established.** SSH to both hosts and HTTPS to GitHub
and the selected Yellowstone host subsequently timed out.

The user selected P1/A1 only, authorized publication, managed stop/deployment,
bounded privileged profiling, compatible clean reuse and fresh paths with
headroom; then selected fresh bootstrap instead of resuming the large-gap runs
and requested reclamation of old snapshot bases and profiling intermediates.
D1 was not accessed in this session.

## Local implementation

- Published Agave `930d26acab1139e5bc0a8535298e15946fc772ca` exports the existing
  Bank account-write collector; native production and BM share its implementation.
- BM native import `2bad2ca`: coherent immutable pins, focused tests and full gate.
- Wait attribution `28808c4`: published; optional execution transport/completion,
  root flush/handoff/lock and sampled shared-overlay read timing.
- Profiling `fe78ba3`: local commit; continuous bounded raw telemetry and offline
  finite-series comparison. Live canary found and fixed proc read-size ENOMEM;
  comparison now isolates valid nonfinite Prometheus series.
- Yellowstone `c1f034c`: local standalone Rust client, environment-only credential,
  bounded processed/finalized polling and optional processed BM metric comparison.
  No bank-hash validation or exact-slot block-meta stream is implemented.
- Integration `a91f37f` includes all four BM branches. Full product gate passed on
  its runtime-identical predecessor `5860bed`: replay452 passed,2 ignored;
  wait-enabled focused3 and profiler19 plus both self-tests passed. Yellowstone
  separately passed6 unit and2 subprocess tests, build and strict Clippy.

Native loader suite tests passed, but targeted cooperative-panic reproduction
was not attempted. No native loader failure fix is claimed. Native selector
sharing is a maintenance/correctness change, not a measured speedup.

See [integration validation](2026-09-13-night-integration.md),
[native selection](2026-09-13-native-account-selection.md),
[profiling evidence](2026-09-13-p1-a1-night-profiling/README.md), and
[Yellowstone usage](../../ops/yellowstone-reference/README.md).

## Historical live observations, not current state

Paired read-only samples at host UTC2026-09-12 21:48:40–21:50:40:

| | P1 | A1 |
|---|---|---|
| PID | 295233 | 1173544 |
| Clean checkout | 8f09ea15765de3cc7e9687d13e265f66c3f610b8 | f48f4157ce0a08d84ab213cf422ffb80adc4021c |
| Processed frontier advancement/s | 1.133 | 1.417 |
| Observed tip advancement/s | 3.158 | 3.150 |
| Processed gap | 51506→51749 | 36034→36242 |
| Computed/matched/age-out/pending at end | 108105/107944/145/16 | 123392/123195/179/18 |
| Mismatch/prefetch/flush errors | 0 | 0 |
| Available disk, GiB | 320.68 | 1253.88 |

These numbers came from bounded remote inspection tool output, not a newly
archived raw fixture. Both runs used `/home/bm/prototype`, default ledger
`/home/bm/.blockmachine/ledger`, and live executable inode matched the checkout
binary. Their implementation differs from the native-cache candidate. These
observations cannot diagnose the current branch's historical degradation.

Separate recorded canary/sparse artifacts are inventoried in the linked
profiling report. Twenty-second CPU attempts failed perf exit255 and were
rejected. Ten-second scheduler captures succeeded, but blocked stacks remain
unattributed: no lock-owner or feedback-cycle conclusion follows.

## Collector handoff

Eight-hour telemetry started2026-09-12 21:59:33UTC, expected end2026-09-13
05:59:33UTC;15-second cadence and2GiB output bound. Last observed live at22:35UTC:

| | P1 | A1 |
|---|---|---|
| tmux | bm-night-d2a4fd4-pid295233 | bm-night-d2a4fd4-pid1173544 |
| collector PID | 1605685 | 2514738 |
| output under `/home/bm/.blockmachine/logs/` | night-8h-d2a4fd4-pid295233 | night-8h-d2a4fd4-pid1173544 |

Collectors end on target identity change; they do not reattach. No perf remained
at the last verified observation. Completion and current process state are
unknown because subsequent SSH attempts timed out. Root-owned raw perf remains
on hosts; only compact summaries/sidecars were exported. Final telemetry has not
been retrieved. Preserve/export original evidence before deleting intermediates.

## Cleanup/bootstrap blocker and next operation

Lifecycle agents could not execute even their initial identity inspections.
**No make stop, deletion, pull, remote build or bootstrap occurred.** An exact
path-size inventory and open-reference check therefore remain outstanding.

Once SSH returns: inspect identity anew; supported clean-stop from the unchanged
checkout; preserve compact run/checkpoint/collector evidence; inventory the exact
retired ledgers, snapshot bases and reproducible profiling intermediates; reclaim
the operator-selected data after classification; then gate and fresh-bootstrap
the integrated candidate. Do not infer a clean stopped store from this report.
Never escalate after a stop timeout.

GitHub publication is confirmed only for Agave930d26a and BM wait28808c4.
Other branch push attempts timed out; verify remote refs before deployment.
No Yellowstone authentication request was made: an unauthenticated TLS
connectivity probe timed out. The user credential was not written to source,
reports or command output.
