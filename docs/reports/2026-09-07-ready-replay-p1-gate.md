# Ready Replay P1 Gate

## Outcome

P1 passed the unchanged full `make gate` on
`8ac2764a49527eb54076184dd96b2acd271ca85b`, from 2026-09-07T09:55:19Z
through 09:56:33Z. Formatting, locked all-target check, strict Clippy, all 694
top-level release tests, and the release workspace build passed. There were
zero failed, ignored, measured, or filtered top-level tests. The first and only
gate launch exited 0; no gate retry or package-only substitute was used.

At final workload verification, 09:57:45Z, P1 was idle and clean on the existing
`v0.1-spec-replay` task branch at that exact commit. No bm/build/test process
remained. No runtime was launched. This is Linux gate evidence, not measured
catch-up improvement, live shutdown/restart, independent-reference, or S6/S7/S8
acceptance.

## Scope And Preflight

The operator assigned P1 only, an exact-SHA fetch and fast-forward rather than
following a future origin head, the unchanged full gate with the existing disk
TMPDIR/PATH and Makefile descriptor limit, a fresh candidate-qualified root and
retained tmux, and this report. Only `bm@bm-eu-p1` was accessed. No manual product
source, dependency, configuration, `STATUS.md`, or `CHANGELOG.md` edits, commits,
pushes, runtime launches, store reopens, stops, or cleanup were performed.
This report is the only local repository edit in this lane.

Current policy/host documents, both active machine summaries, preparation and
earlier gate context, the [cadence report](2026-09-07-ready-replay-budget.md),
and the candidate's feed change, caller, and regression were inspected.
Prior P1 reports remain unchanged evidence for their named revisions, including
the [693-test metadata gate](2026-09-07-pending-metadata-p1-gate.md).

The full SHA was resolved locally with:

```bash
git rev-parse --verify '8ac2764^{commit}'
```

The first dispatch stopped after read-only preflight. The 09:54:01Z reinspection
again found clean HEAD `b331899d2746daed8826ecef2001bcfc01b0a94e`, twelve dead
retained panes, and zero bm/build/test workloads in a `/proc/*/exe` scan. The
old executable matched its handoff: device/inode `65027/941033`, 43,334,192 bytes,
mtime `2026-09-07T08:29:34.374134765Z`, SHA-256
`360d69a6e229b95f6b20995a403d4412526a0289efaf00831385a9f514c59190`.
There was no running executable.

After `ls -ld /home/bm/.blockmachine`, existence and symlink checks proved
`/home/bm/.blockmachine/cadence-8ac2764-p1` absent. The same-named tmux session
was absent too. Only then was the new root created with `mkdir`. Before fetching,
the exact old HEAD, branch, clean worktree, zero workloads, executable digest,
and existing writable disk TMPDIR were rechecked into `preflight.log`. All 31
prior evidence-log checksums from the `83f1c93`, `f3240d7`, and `b331899` gate
roots passed before checkout mutation.

## Exact Source

All SSH calls used these bounded options; gate polling used separate connections:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

The actual fetch and fast-forward commands were:

```bash
timeout 30s git -C /home/bm/prototype ls-remote --exit-code origin refs/heads/v0.1-spec-replay
timeout 40s git -C /home/bm/prototype fetch origin 8ac2764a49527eb54076184dd96b2acd271ca85b
git -C /home/bm/prototype merge --ff-only 8ac2764a49527eb54076184dd96b2acd271ca85b
```

`FETCH_HEAD` was required to equal the requested full SHA before merging.
No branch switch was necessary: P1 already had the named task branch checked
out. The fast-forward selected the explicit commit, never `origin/HEAD` or an
unqualified moving branch tip. Post-fetch and in-gate guards verified the exact
HEAD, branch, and clean worktree.

| Item | Identity |
|---|---|
| Host and checkout | `bm-eu-p1`, `/home/bm/prototype` |
| Branch | `v0.1-spec-replay` |
| HEAD and FETCH_HEAD | `8ac2764a49527eb54076184dd96b2acd271ca85b` |
| Git tree | `a15409b9aefa089982438f30b59f50f40eb4bccc` |
| Advertised task branch before fetch | `8ac2764a49527eb54076184dd96b2acd271ca85b` |
| Unchanged Agave pin | `3e516432e5d4029c16ee88c59a9bda02e997cb5a` |

The SHA-only fetch intentionally did not refresh the local remote-tracking ref,
which remained at `b331899`. Thus `git status --short --branch` displayed
`[ahead 1]`, with empty porcelain worktree output. This is a stale tracking ref,
not an unpublished candidate: `origin-before-fetch.log` records the advertised
branch already at `8ac2764`. No ref update or later fetch was needed to gate the
selected commit.

`source-after-fetch.log` preserves HEAD/tree/FETCH_HEAD and SHA-256 hashes for
`Cargo.toml`, `Cargo.lock`, and `Makefile`. A revision-to-revision
`git diff --exit-code` verified those three files unchanged from `b331899`.
The complete fetch/merge output is retained in `fetch.log` and `fast-forward.log`.

## Gate Commands

Tmux launch arguments were `new-session -d -s cadence-8ac2764-p1 -c
/home/bm/prototype /bin/bash -c`, followed by a guarded shell command. The shell
set `remain-on-exit on`, enabled noclobber, redirected complete stdout/stderr to
the new `gate.log`, checked source identity, and recorded toolchain/environment.
The gate and exit-status handling were:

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
Default test concurrency was unchanged; no skips, feature overrides, assertion
changes, or source edits were used. The Makefile set test `nofile` to 65,536.
PATH was exported inside the shell, using the previously proven launch pattern.
Short SSH polls read at most the last 100 gate-log lines; the gate continued
independently in tmux. Remote shell tools handled filesystem inspection and
generated evidence capture because the specialized filesystem tools are local.

| Execution Item | Value |
|---|---|
| Session | `cadence-8ac2764-p1` |
| Pane and shell PID | `%12`, `3470513` |
| Working directory | `/home/bm/prototype` |
| Full log | `/home/bm/.blockmachine/cadence-8ac2764-p1/gate.log` |
| Final state | `gate_exit=0`, `dead=1 exit=0`, `remain-on-exit on` |

Toolchain: `rustc 1.98.0 (88d9e12ae 2026-08-18)`, compiler commit
`88d9e12ae178fab0fb5cc050a94da85685d449ea`, LLVM 22.1.8,
`x86_64-unknown-linux-gnu`; Cargo `1.98.0 (797e8a9bc 2026-08-05)`.

| Makefile Step | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 4.92 seconds |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 5.73 seconds |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | Passed; release test compilation 31.36 seconds |
| `cargo build --workspace --release --locked` | Passed, 7.39 seconds |

All three `source_provenance` tests passed. The existing
`proc-macro-error2 v2.0.1` future-compatibility warning remained nonfatal. Final
remote `git diff --check` passed. No gate failure required a reproduction.

## Test Accounting

| Suite Group | Prior `b331899` | Candidate `8ac2764` |
|---|---:|---:|
| bm binary | 43 | 43 |
| Replay | 340 | 341 |
| Shred | 103 | 103 |
| All other workspace suites | 207 | 207 |
| **Total** | **693** | **694** |

The new test passed in the full workspace run:

```text
feed::tests::ready_speculation_is_bounded_and_independent_of_log_interval
```

It verifies turns at ready batches 4, 8, and 12 despite interval-counter resets.
The production call remains after each complete four-canonical-bank batch; only
every fourth such batch takes the periodic retained turn. Continuous ready
replay therefore yields for input every four banks and takes that periodic turn
every sixteen. Wait, retention-pressure, and shutdown retained paths are
unchanged by this diff and do not consume this counter. This fixture/gate does
not measure actual runtime throughput or catch-up.

The initial derived `test-accounting.log` correctly counted 694 top-level tests
but its strict child-summary parser rejected interleaved output. In original
`gate.log` lines 476-478, a concurrent parent test's `ok` split the second loader
child's summary into `test result: okok` followed by `. 1 passed; ... 340 filtered
out`. This was a postprocessing failure, not a test or gate failure. The original
log and initial counting result were preserved without rewriting or rerunning.

`test-accounting-verified.log` checks 39 intact top-level summaries totaling 694
passes, zero failures/ignored/measured tests, both successful one-pass child
summary tails with 340 filtered out, and three loader `ok` lines including its
parent. `loader-output-evidence.log` preserves original lines 445-481. Both
intentional loader invocations passed and are excluded from 694; adding them
would incorrectly report 696 top-level tests. `new-test.log` preserves the
passing cadence regression line.

## Executable Digests

The newly built, never-launched runtime executable is
`/home/bm/prototype/target/release/bm`, owner `bm:bm`, device/inode
`65027/941101`, 43,334,096 bytes, mtime
`2026-09-07T09:56:33.543042454Z`.

```text
SHA-256 b89a2ca3fde2b7289e90854e6589ff9b200a64ed8abdb127d9ed47c5194cc2e5
```

`test-binaries-sha256.log` records all 28 executable paths named by Cargo's
workspace run. The replay test binary is
`/home/bm/prototype/target/release/deps/bm_replay-18f2b73608ef239a`, SHA-256
`4b5cfc43f673483f05d1463dd247e2dfafa52e1ee78e44b52b8ff2359ce5bb27`.
Its content digest, not the reused filename alone, identifies this candidate.

## Evidence And Handoff

Evidence root: `/home/bm/.blockmachine/cadence-8ac2764-p1`.
`SHA256SUMS` covers all thirteen new `.log` files; complete verification passed.
All 31 prior evidence-log checksums passed again after the gate. No old evidence
file, tmux session, or P1 report was overwritten.

| Evidence | SHA-256 |
|---|---|
| `gate.log`, 65,013 bytes | `7e250434fe08a138e257f889bb3c3de81b623f751bbf26d156148beb4ab3f778` |
| `source-after-fetch.log` | `909bc0a4c885915b1804e2ab65e5aec5225e0b003f9d2b8c1d7501c3e8225aaa` |
| `test-accounting-verified.log` | `3b34dcdbcfb89ead7c519146fbbc4839aeb1f0d1978ff153e210f0a026bd32f4` |
| `loader-output-evidence.log` | `c564ac33c9c539f8f443db7d641ae5f8d953606358667819ba1bb670b2967a75` |
| `new-test.log` | `77673c3e35e6f1b2dbe0ff6b1585bdf3c678c5a9786c8f16e175ba6e1599bab5` |
| `test-binaries-sha256.log` | `dd84d495dd221b2256f23ff53059fc284208462bd0cbaa0b7f1af0554de434f4` |
| `final-verification.log` | `ccf73ea1138d223a3e9f814997d9b73f81ea33e5aa451dfbec4aa2f07351d006` |

The remaining manifest entries are `preflight.log`, `origin-before-fetch.log`,
`fetch.log`, `fast-forward.log`, `gate-summary.log`, and `test-accounting.log`.

Final resources: 958,147,923,968 disk bytes available, MemAvailable
32,462,888,960 bytes, no swap. `/tmp` usage stayed exactly 95,145,984 bytes.
The existing disk TMPDIR occupied 5,369,278,464 allocated bytes after the gate;
prior and surviving new fixtures were left intact. Cumulative kernel OOM count
remained 2; memory PSI averages were zero at final sampling. These bounded
observations are not a runtime memory-envelope proof.

All twelve old panes and the new gate pane remain dead and retained. P1 is clean
at the exact requested commit, idle, and gate-passed. No runtime launch, cleanup,
retry, watchdog, or other action is queued.
