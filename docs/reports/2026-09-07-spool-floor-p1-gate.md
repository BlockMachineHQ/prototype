# Spool Floor P1 Gate

## Outcome

P1 passed the unchanged full `make gate` on
`f3240d72628d0cc9b167e5dea3ddbe111925a693`, from 2026-09-07T06:45:28Z
through 06:46:54Z. All 691 top-level release tests passed, with zero failed,
ignored, measured, or filtered tests. Formatting, locked all-target check,
strict Clippy, and the release workspace build passed. The first and only
launch exited 0; no gate retry or diagnostic substitution was needed.

Final workload verification at 06:48:05Z found the exact candidate checkout
clean and P1 idle, with no bm/build/test process. No runtime was launched.
This is Linux gate evidence, not live spool-handoff, bootstrap, clean-resume,
independent-reference, or S6/S7/S8 acceptance.

## Scope

The operator assigned P1 only, the exact pushed candidate, an unchanged full
691-test gate with the existing disk TMPDIR, fresh `floor-f3240d7` evidence/tmux
names, and this new report. Only `bm@bm-eu-p1` was accessed. No manual product-source,
dependency, or configuration edits were made; default stores and prior evidence
were untouched. No cleanup, runtime launch, store reopen, stop, commit, push,
`STATUS.md` edit, or `CHANGELOG.md` edit was performed by this lane.

Agent/host policy and both active machine summaries were reread. The
[preparation report](2026-09-07-prelatch-host-preparation.md) and
[prior P1 gate](2026-09-07-prelatch-p1-gate.md) own the earlier preparation and
688-test evidence; neither is rewritten here. The
[fix report](2026-09-07-spool-floor-fix.md), candidate diff, production filter
setter, and three added tests were inspected. This lane's only local repository
edit is this report; unrelated concurrent local work was left untouched.

## Identity And Pull

The candidate was resolved locally first:

```bash
git rev-parse --verify 'f3240d7^{commit}'
```

| Item | Identity |
|---|---|
| Host and checkout | `bm-eu-p1`, `/home/bm/prototype` |
| Branch | `v0.1-spec-replay` |
| Preflight HEAD | `83f1c937a8e0b44047ea86722bdcd8df51ad4f54` |
| Candidate HEAD and fetched origin ref | `f3240d72628d0cc9b167e5dea3ddbe111925a693` |
| Candidate Git tree | `2569a1228208ff4f5a8d7bf9074fc2f269f7595b` |
| Agave pin, unchanged | `3e516432e5d4029c16ee88c59a9bda02e997cb5a` |
| `Cargo.toml` SHA-256 | `45ea4d06e18da715d6a5223edec90c08e7a445596edbd55e0fa127190b8a6a3b` |
| `Cargo.lock` SHA-256 | `3ebc0c27f978cd92806b01754ca575d3e9222a9ddfe9960427429c4cb095c3ec` |
| `Makefile` SHA-256 | `8dfc9a1a895961ea85e959a66471590cfb4b30ebe5ad7b8d0773cc09541176fc` |

At 06:43:59Z, P1 was clean at the expected old HEAD, all ten existing panes
were dead and retained, and a `/proc/*/exe` scan found zero bm/build/test
workloads. The old on-disk bm executable matched the earlier handoff: device/inode
`65027/941022`, 43,334,088 bytes, mtime `2026-09-07T04:45:13.048693857Z`,
SHA-256 `0de612a7efcf6bab6e78738f16a3256bd40a13eabf2b9a70fb6c30af1c950a23`.
There was no running executable. All eleven old evidence-log checksums passed.

`ls -ld /home/bm/.blockmachine` verified the parent. Both existence and symlink
checks proved `/home/bm/.blockmachine/floor-f3240d7-p1` absent before `mkdir`.
`tmux has-session -t =floor-f3240d7-p1-gate` confirmed the new name unused.
The same old HEAD, branch, clean-worktree, no-workload, executable digest, and
existing writable TMPDIR checks were repeated into the new `preflight.log`.

The remote branch was checked against the exact candidate before pulling:

```bash
timeout 30s git -C /home/bm/prototype ls-remote --exit-code origin refs/heads/v0.1-spec-replay
timeout 40s git -C /home/bm/prototype pull --ff-only origin v0.1-spec-replay
```

The pull fast-forwarded exactly to `f3240d7`; full output remains in `pull.log`.
At 06:45:28Z, post-pull checks confirmed the exact HEAD/tree and clean worktree.
`git diff --exit-code 83f1c937a8e0b44047ea86722bdcd8df51ad4f54 HEAD --
Cargo.toml Cargo.lock Makefile` verified those three files unchanged.

## Gate Commands

Every SSH call used the same bounded connection options:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

The long task ran independently in tmux. Short, separate SSH connections polled
its state and at most the last 100 gate-log lines. Remote shell tools were used
for host filesystem inspection and generated evidence capture; local filesystem
tools cannot read P1. The complete gate output was retained on P1.

Tmux launch arguments were `new-session -d -s floor-f3240d7-p1-gate -c
/home/bm/prototype /bin/bash -c`, followed by a guarded shell command. It set
`remain-on-exit on`, enabled shell noclobber, redirected stdout/stderr to the
new log, checked the exact clean HEAD, recorded toolchain/environment, and ran:

```bash
export PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export TMPDIR=/home/bm/.blockmachine/prelatch-preparation-20260907/tmp
status=0
make gate || status=$?
date -u +%Y-%m-%dT%H:%M:%SZ
printf 'gate_exit=%s\n' "$status"
exit "$status"
```

Setting PATH inside the shell avoided the previous task's pre-gate PATH failure.
`RUST_TEST_THREADS`, `RUST_TEST_SKIP`, and `MAKEFLAGS` were verified unset; there
was no thread limit, skip, feature override, package-only test, or source edit.
The Makefile itself set the test descriptor limit to 65,536.

| Execution Item | Value |
|---|---|
| Session | `floor-f3240d7-p1-gate` |
| Pane and shell PID | `%10`, `3459267` |
| Working directory | `/home/bm/prototype` |
| Full log | `/home/bm/.blockmachine/floor-f3240d7-p1/floor-f3240d7-gate.log` |
| Final state | `gate_exit=0`, `dead=1 exit=0`, `remain-on-exit on` |

Toolchain was unchanged: `rustc 1.98.0 (88d9e12ae 2026-08-18)`, compiler commit
`88d9e12ae178fab0fb5cc050a94da85685d449ea`, LLVM 22.1.8,
`x86_64-unknown-linux-gnu`; Cargo `1.98.0 (797e8a9bc 2026-08-05)`.

| Makefile Step | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 6.12 seconds |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 7.17 seconds |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | Passed; release test compilation 38.39 seconds |
| `cargo build --workspace --release --locked` | Passed, 7.68 seconds |

All three `source_provenance` tests passed against the unchanged Cargo pin. The
existing `proc-macro-error2 v2.0.1` future-compatibility warning remained nonfatal.
Final remote `git diff --check` passed.

## Test Delta

| Suite Group | Prior `83f1c93` | Candidate `f3240d7` |
|---|---:|---:|
| bm binary | 43 | 43 |
| Bridge unit and bank integration | 30 | 30 |
| Carve integration | 2 | 2 |
| Gossip | 0 | 0 |
| Metrics | 2 | 2 |
| Parity unit and integration | 56 | 56 |
| RPC unit and smoke | 10 | 10 |
| Replay | 337 | 338 |
| Shred | 101 | 103 |
| Snapshot unit and replay-status integration | 50 | 50 |
| Store | 42 | 42 |
| Stream unit and smoke | 15 | 15 |
| **Total** | **688** | **691** |

The three additions appeared as passing tests in this full workspace run:

```text
feed::tests::spool_floor_reanchor_unblocks_bootstrap_execution_and_raw_harvest
repair::tests::spool_handoff_admission_rejection_is_not_a_bad_nonce_or_signature
window::tests::snapshot_handoff_reanchors_spool_filter_and_repairs_bridging_block
```

`new-tests.log` preserves their passing lines. `test-accounting.log` checks 691
top-level passes and zero failures/ignored/measured tests across 39 summaries,
including empty binary/doc suites. Only summaries with `0 filtered out` enter
that total. The two intentional loader subprocess runs each passed one test
with 337 filtered out and are checked separately, not added to produce 693.
Their expected negative-control panic output is not a gate failure.

## Binary Digests

The newly built runtime executable, never launched in this lane, is
`/home/bm/prototype/target/release/bm`, owner `bm:bm`, device/inode
`65027/940997`, 43,334,696 bytes, mtime
`2026-09-07T06:46:54.365420624Z`.

```text
SHA-256 8de6651dd825ccedc217878594abab149a773442f942da2a84b03618def7639c
```

`test-binaries-sha256.log` records all 28 executable paths named by Cargo's
workspace test run. The replay/shred filenames stayed the same as the previous
gate, but their contents changed; the new digest, not the filename alone,
identifies each tested binary:

| Executable Under `target/release/deps/` | SHA-256 |
|---|---|
| `bm_replay-18f2b73608ef239a` | `400f727927d699ecbe655540c56784907c29866501cd14678ef9735b782afa8f` |
| `bm_shred-2c00808f99d011bd` | `38591894b0d2ef2b683ceea527af43067bab334ea61ef5c824374c6dc243fe78` |
| `source_provenance-872df882258b54d0` | `748c6345440d6550ccd11e5c2096d88ae4427920846fdfecb44f76f0e0569cbb` |

## Evidence And Handoff

Evidence root: `/home/bm/.blockmachine/floor-f3240d7-p1`.
`SHA256SUMS` covers all ten new `.log` files and its complete verification passed.
No prior evidence file or tmux session was overwritten. All eleven old
evidence-log checksums passed again after this gate.

| Evidence | SHA-256 |
|---|---|
| `floor-f3240d7-gate.log`, 65,079 bytes | `df901ca63e58763867c100cb7b8fa6209da10762aea74789a2f68c46b0687b83` |
| `source-after-pull.log` | `f13ceec79829dd15b7eaba383f49b5bb53833723803895baa0ce79ec4fd1ca87` |
| `test-accounting.log` | `b0f1644d4e4bf1246b995748874b206849fc508b8cd2e82929692a4db21eb636` |
| `new-tests.log` | `4ebb39b1d03822312d27279a98c306148b2a134b14f4a3971d6e269722e3c4ae` |
| `test-binaries-sha256.log` | `ea5d5772a72cb0cfafcc7b63d0fdc5118c3256bf91c3bbc87ca8970eae7e9e45` |
| `final-verification.log` | `af277b495aeceb21d1cbbaa70be51bbc32d580fcb68b1aa35ca2fad0e52d418d` |

The remaining manifest entries are `preflight.log`, `origin-before-pull.log`,
`pull.log`, and `gate-summary.log`.

Final resources: 959,781,527,552 disk bytes available, MemAvailable
32,482,197,504 bytes, no swap. `/tmp` usage remained exactly 95,145,984 bytes.
The selected existing disk TMPDIR occupied 3,758,579,712 allocated bytes after
the gate; prior and surviving new fixtures were left intact. Cumulative kernel
OOM count remained 2; memory PSI averages were zero at final sampling. These
bounded observations are not a runtime memory-envelope proof.

All ten prior panes and the new gate pane remain dead and retained. The checkout
is clean at the exact candidate, no bm/build/test process remains, and no launch,
cleanup, retry, watchdog, or other action is queued. P1 is idle, gate-passed, and
available for the next explicitly assigned test task.
