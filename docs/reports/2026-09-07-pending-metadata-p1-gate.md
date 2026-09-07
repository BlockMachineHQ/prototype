# Pending Metadata P1 Gate

## Outcome

P1 passed the unchanged full `make gate` on
`b331899d2746daed8826ecef2001bcfc01b0a94e`, from 2026-09-07T08:28:22Z
through 08:29:34Z. Formatting, locked all-target check, strict Clippy, all 693
top-level release tests, and the release workspace build passed. There were
zero failed, ignored, measured, or filtered top-level tests. The first and only
launch exited 0; no retry or package-only substitute was used.

At final workload verification, 08:30:49Z, P1 was idle and its checkout was clean
at the exact candidate. No bm/build/test process remained. No runtime was
launched. This is Linux gate evidence, not live metadata-adoption, bootstrap,
clean-resume, independent-reference, or S6/S7/S8 acceptance.

The preceding P1 gate was **691 tests on `f3240d7`**, not 693. Its
[report](2026-09-07-spool-floor-p1-gate.md), the earlier
[688-test report](2026-09-07-prelatch-p1-gate.md), and all other prior P1 reports
remain immutable evidence for their named revisions.

## Scope And Preflight

The operator assigned P1 only, the exact pushed candidate, an unchanged full
gate using the existing preparation TMPDIR and Makefile descriptor limit,
fresh `/home/bm/.blockmachine/adoption-b331899-p1` evidence and same-named tmux,
and this report. Only `bm@bm-eu-p1` was accessed. There were no manual product
source, dependency, configuration, `STATUS.md`, or `CHANGELOG.md` edits, no
commits/pushes, and no cleanup, runtime launch, store reopen, or stop. This report
is the only local repository edit in this lane.

Read or rechecked: current `STATUS.md`, `CLAUDE.md`, host procedure, both active
machine summaries, earlier preparation/gate context, the
[metadata-fix report](2026-09-07-pending-metadata-fix.md), candidate diff,
`ObserverForks::advance_canonical`, its feed caller, and both new driver tests.

The candidate was resolved locally first:

```bash
git rev-parse --verify 'b331899^{commit}'
```

At 08:27:01Z, P1 was clean at
`f3240d72628d0cc9b167e5dea3ddbe111925a693` in `/home/bm/prototype`, branch
`v0.1-spec-replay`. All eleven existing tmux panes were dead and retained.
A `/proc/*/exe` scan found zero bm/build/test workloads. The old on-disk bm
executable matched its handoff: device/inode `65027/940997`, 43,334,696 bytes,
mtime `2026-09-07T06:46:54.365420624Z`, SHA-256
`8de6651dd825ccedc217878594abab149a773442f942da2a84b03618def7639c`.
There was no running executable. All 21 evidence-log checksums from the two
preceding gate roots passed.

`ls -ld /home/bm/.blockmachine` verified the parent, existence/symlink checks
proved the new evidence root absent, and
`tmux has-session -t =adoption-b331899-p1` confirmed that session name unused.
Only then was the new root created with `mkdir`. The old HEAD, branch,
clean-worktree, zero-workload, executable digest, and existing writable disk
TMPDIR checks were repeated into the new `preflight.log` before pulling.

## Pull And Identity

All SSH calls used bounded connection options and separate polling connections:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

The remote branch was checked against the exact candidate before the pull:

```bash
timeout 30s git -C /home/bm/prototype ls-remote --exit-code origin refs/heads/v0.1-spec-replay
timeout 40s git -C /home/bm/prototype pull --ff-only origin v0.1-spec-replay
```

Full pull output remains in `pull.log`. At 08:28:22Z the fast-forward yielded
exact HEAD `b331899d2746daed8826ecef2001bcfc01b0a94e`, Git tree
`22345a1a0c95365bf5d54363d97662cc599fe393`, and a clean worktree. The fetched
`origin/v0.1-spec-replay` ref also matched that HEAD. `source-after-pull.log`
preserves these identities and SHA-256 hashes of `Cargo.toml`, `Cargo.lock`, and
`Makefile`; a revision-to-revision `git diff --exit-code` verified all three
unchanged from `f3240d7`. Agave remains pinned to
`3e516432e5d4029c16ee88c59a9bda02e997cb5a`.

## Gate Execution

Tmux was launched with `new-session -d -s adoption-b331899-p1 -c
/home/bm/prototype /bin/bash -c` and a guarded shell command. The shell enabled
`remain-on-exit on` and noclobber, redirected complete stdout/stderr to the new
`gate.log`, checked the exact clean HEAD, and recorded toolchain/environment.
Its gate command and status handling were:

```bash
export PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export TMPDIR=/home/bm/.blockmachine/prelatch-preparation-20260907/tmp
status=0
make gate || status=$?
date -u +%Y-%m-%dT%H:%M:%SZ
printf 'gate_exit=%s\n' "$status"
exit "$status"
```

`RUST_TEST_THREADS`, `RUST_TEST_SKIP`, and `MAKEFLAGS` were verified unset.
No test-thread limit, skip, feature override, assertion change, or source edit
was used. The unchanged Makefile set the test descriptor limit to 65,536.
PATH was exported inside the tmux shell, avoiding the historical pre-gate PATH
failure. The build ran independently of SSH; short polls read at most the last
100 log lines. Remote shell tools handled host filesystem inspection and
generated evidence capture because the specialized filesystem tools are local.

| Execution Item | Value |
|---|---|
| Session | `adoption-b331899-p1` |
| Pane and shell PID | `%11`, `3464990` |
| Working directory | `/home/bm/prototype` |
| Full log | `/home/bm/.blockmachine/adoption-b331899-p1/gate.log` |
| Final state | `gate_exit=0`, `dead=1 exit=0`, `remain-on-exit on` |

Toolchain: `rustc 1.98.0 (88d9e12ae 2026-08-18)`, compiler commit
`88d9e12ae178fab0fb5cc050a94da85685d449ea`, LLVM 22.1.8,
`x86_64-unknown-linux-gnu`; Cargo `1.98.0 (797e8a9bc 2026-08-05)`.

| Makefile Step | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 3.64 seconds |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 4.70 seconds |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | Passed; release test compilation 31.58 seconds |
| `cargo build --workspace --release --locked` | Passed, 7.22 seconds |

All three `source_provenance` tests passed. The existing
`proc-macro-error2 v2.0.1` future-compatibility warning remained nonfatal. Final
remote `git diff --check` passed. No gate failure required a reproduction.

## Tests And Conflicts

| Suite Group | Prior `f3240d7` | Candidate `b331899` |
|---|---:|---:|
| bm binary | 43 | 43 |
| Replay | 338 | 340 |
| Shred | 103 | 103 |
| All other workspace suites | 207 | 207 |
| **Total** | **691** | **693** |

Both newly added tests executed and passed in this full P1 workspace run:

```text
driver::tests::canonical_advancement_preserves_pending_metadata_and_retained_descendants
driver::tests::canonical_advancement_still_rejects_real_metadata_parent_and_hash_conflicts
```

Their passing lines are preserved in `new-tests.log`. The positive regression
exercises absent pending metadata for prior/new canonical banks, late completion
after payload take, continued retained-descendant execution, sibling survival,
bounded retention, and handle release. It is not a runtime canary claim.

The negative regression runs six conflict cases at each of the prior/new bank
positions, for **12 expected panics**: an unvalidated wrong parent, conflicting
block ID, conflicting parent block ID, conflicting validated parent slot,
contradictory frozen hash, and a repeated completion reporting a different
parent. Each case must make `catch_unwind` return an error and leave the
canonical pointer unchanged. The passing test therefore confirms those genuine
conflicts still hit assertions rather than being accepted by metadata adoption;
the assertions were not weakened or skipped for this gate.

`test-accounting.log` checks 693 passes with zero failed/ignored/measured tests
across 39 top-level summaries including empty binary/doc suites. Only summaries
with `0 filtered out` enter that total. The two intentional loader subprocess
runs each passed one test with 339 filtered out; they are separately checked
and excluded from 693. The 12 conflict cases are internal assertions in one
top-level test, not twelve additional tests.

## Executable Digests

The newly built, never-launched runtime executable is
`/home/bm/prototype/target/release/bm`, owner `bm:bm`, device/inode
`65027/941033`, 43,334,192 bytes, mtime
`2026-09-07T08:29:34.374134765Z`.

```text
SHA-256 360d69a6e229b95f6b20995a403d4412526a0289efaf00831385a9f514c59190
```

All 28 executable paths named by Cargo's workspace test run are recorded in
`test-binaries-sha256.log`. The replay test binary is
`/home/bm/prototype/target/release/deps/bm_replay-18f2b73608ef239a`, SHA-256
`8a8ced4ebe37a3391fc789e323bcc7bc9a998ff5f69885ff5a13b566ad7e1c65`.
Its filename is unchanged from the prior gate, but its new content digest
identifies the tested candidate.

## Evidence And Handoff

Evidence root: `/home/bm/.blockmachine/adoption-b331899-p1`.
`SHA256SUMS` covers all ten new `.log` files; complete verification passed.
All 21 prior evidence-log checksums passed again after this gate. No earlier
evidence file or tmux session was overwritten, and prior reports were not edited.

| Evidence | SHA-256 |
|---|---|
| `gate.log`, 64,917 bytes | `7b6aa730fb2683ef7bec5472276ffb15818ff51a4858de82511074a03839f356` |
| `source-after-pull.log` | `257a8b57e462c3c201d86491d5d7a901b623f6b5e1010e45febce3921da2e508` |
| `test-accounting.log` | `c935ca2bf8dd062b410021d41d354f57d017bd8d30815c9b948e5a975cddf405` |
| `new-tests.log` | `5d6531fc95233af816ca80ddd15a5c69695b161b62382e24f6b6e0aaa5d0a6ea` |
| `test-binaries-sha256.log` | `0d92baafbabf6dafdb7471525ffe7cf93ccaf288e4d3a29bbd7e33d1ba5f834f` |
| `final-verification.log` | `b2657503ce0f16ec17ba603cbdc911924ab50da6325df3577036c9a856200a6f` |

The remaining manifest entries are `preflight.log`, `origin-before-pull.log`,
`pull.log`, and `gate-summary.log`.

Final resources: 958,963,818,496 disk bytes available, MemAvailable
32,472,317,952 bytes, no swap. `/tmp` usage stayed exactly 95,145,984 bytes.
The existing disk TMPDIR occupied 4,563,906,560 allocated bytes after the gate;
prior and surviving new fixtures were left intact. Cumulative kernel OOM count
remained 2; memory PSI averages were zero at final sampling. These bounded
observations are not a runtime memory-envelope proof.

All eleven old panes and the new gate pane remain dead and retained. P1 is clean
at the exact candidate, idle, and gate-passed. No runtime launch, cleanup, retry,
watchdog, or other action is queued.
