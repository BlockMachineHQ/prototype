# Frontier integration and P1 deploy handoff — 2026-09-13

## Revision and scope

Worktree: `/Users/aniket/Projects/BlockMachine/prototype-night-integration` only.
Branch: `night/replay-integration`. Starting revision:
`7e0679de99391b611533f61cf8c24039ea894aaf`.

Preserved the inherited dirty P1 report and STATUS/CHANGELOG additions, then
committed intended evidence separately as
`001daee1ec65fee0ac1ee0f07e4617a769c9900b`.
Merged `ddfc80335fc2ddd7f5c3f4033112e2ee0856297d`, whose merge base is exactly
the starting7e0679d. Only STATUS/CHANGELOG conflicted; both sides' entries
survive. No Rust conflict, additional runtime edit, pin or build-policy change.

The only runtime correction relative to7e0679d is the frontier candidate's
monotonic committed-frontier advance at successful applied-root notification.
Its regression fixtures and listener comment correction are preserved exactly.
[Candidate proof and full gate](2026-09-13-replay-frontier-fix.md) establish the
negative control, real feed/root sequencing and unchanged bounded admission.

## Evidence integration and storage

- [P1 transition](2026-09-13-p1-transition/README.md): inherited report and compact
  JSON/CSV summaries preserved. The1,190,738,928-byte raw archive remains local
  and ignored, as do large decoded CPU/scheduler views and flamegraph.
- [Fresh bootstrap](2026-09-13-fresh-replay/README.md) and
  [A1 transition](2026-09-13-a1-transition/README.md): compact integration editions
  copied with `apply_patch` from the original storage-independent worktree.
  They are condensed reports, not byte-identical copies of the longer originals.
  Evidence links, original absolute directory locations, host raw locations and
  selected A1 artifact hashes are retained. Outside-repository evidence links
  resolve in the local worktree layout, not on GitHub. Original files were only read.
- Full maps, raw archives, perf and multi-MB parsed series were not staged.
  Added A1 raw ignore rules. Explicit staging and blob-size audit covered all20
  evidence-commit paths:650,976 bytes total including entire STATUS/CHANGELOG;
  every blob under1MiB. Report-only files total308,840 bytes.
- All staged P1 JSON parsed and CSV contained121 data rows. Initial plain
  `git diff --cached --check` flagged CSV CRLF as trailing whitespace. A scoped
  `.gitattributes` entry (`series.csv -text whitespace=cr-at-eol`) preserves
  original hash-verified bytes and makes the check pass. No CSV data was rewritten.
  The agent's294-file archive verification is retained, not rerun by integration.

STATUS records operator-confirmed clean stops/reclamation P1 **595.07GiB**,
A1 **579.01GiB**; fresh same7e0679d PIDs **1734615/2689309** passed bootstrap
and entered replay. Both Linux gates count **847 top-level passed,3 ignored**;
851 included four nested subprocess results. Independent Yellowstone TLS
connected **01:06 UTC**, ongoing at operator handoff; primary secret not supplied.
These are supplied observations, not new integration host checks or a completed
Yellowstone comparison.

## Focused local validation

All Cargo tests used integration's own initially empty target, explicit
`CC=/usr/bin/clang`, `CXX=/usr/bin/clang++`, and
`CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-integration/target`.
No other worktree target was reused. Commands after merge resolution:

```sh
cargo test -p bm-replay --release --locked -j4 applied_ -- --nocapture
env -u BM_REPLAY_WAIT_ATTRIBUTION cargo test -p bm-replay --release --locked -j4 wait_metrics::tests
BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --release --locked -j4 wait_metrics::tests
BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --release --locked -j4 applied_
cargo fmt --all -- --check
git diff --exit-code ddfc803 -- . ':!STATUS.md' ':!CHANGELOG.md' ':!docs'
git diff --cached --check
```

First command ran with wait flag unset and cold-built successfully in5m46s.
Frontier filter: **3 passed** default-off (1.85s) and **3 passed** enabled
(1.89s), including production roots beyond bootstrap+8192, vote bound/evidence
lifetime, and retired-crossing reinsertion. Wait filter: **3 passed** per mode,
covering opt-in clocks/sampling and unwind/disabled emission. Each invocation
reported0 failed,0 ignored,453 filtered.12 successful executions of6 distinct
tests. Formatting, source identity and final diff checks passed. No test failure
or timeout occurred; Cargo repeated the existing proc-macro-error2 future-compat
notice.

**Why no repeated full combined gate:** the evidence commit changes documentation
only; merge introduces exactly the already-gated frontier source. The explicit
diff proves every file outside docs/STATUS/CHANGELOG equalsddfc803, including
Cargo.toml/lock, Makefile, ops and all runtime/test source. The candidate already
passed formatting, locked all-target check, Clippy, release workspace tests
(replay454 passed,2 ignored; bm58 passed,1 ignored) and release build. Focused
tests above additionally verify the integration worktree in both wait modes.
There is no new source combination requiring another full gate.

## Deployment handoff and uncertainty

The published merge commit containing this report is the selected P1 deployment
revision; the operator response gives its exact full SHA. No host access, stop,
pull, build, store operation or deployment was performed in this integration.
The storage/page-fault WIP worktree was neither accessed nor changed and none
of its work is included.

Restored admission may increase legitimate vote processing and retention relative
to the broken post-ceiling run. Existing caps/horizon still bind; deployment,
live cost, oracle coverage, RSS and sustained catch-up acceptance remain open.
The corrected tracker does not recover votes previously discarded.
