# Pre-Latch P1 Gate

## Outcome

P1 passed the unchanged full `make gate` on
`83f1c937a8e0b44047ea86722bdcd8df51ad4f54`, from 2026-09-07T04:43:21Z
through 04:45:13Z. Formatting, locked all-target check, locked all-target Clippy
with warnings denied, all 688 top-level release tests, and the release workspace
build passed. There were zero failed or ignored tests. Two intentional loader
subprocess tests passed separately and are not added to 688.

At final workload verification, 04:46:43Z, P1 was idle: no bm, build, or test
process remained; the checkout was clean and the successful tmux pane retained
exit 0. No fresh runtime was launched. This is a Linux build/test gate, not
bootstrap, canary, clean-resume, independent-reference, or S6/S7/S8 acceptance.

## Scope

The operator assigned P1 only, exact candidate pull/gate, the existing Cargo PATH
and disk-backed TMPDIR, retained tmux/logs, unchanged test concurrency, and this
report. The broader cleanup authority was not needed. Only `bm@bm-eu-p1` was
accessed; no other host was inspected or modified.

Read before host execution: `STATUS.md`, `CLAUDE.md`,
`docs/development/hosts.md`, both active machine summaries, the
[preparation report](2026-09-07-prelatch-host-preparation.md), the
[local integration report](2026-09-07-prelatch-integration.md), `Makefile`,
`Cargo.toml`, and `lib/parity/tests/source_provenance.rs`. The loader subprocess
caller in `lib/replay/src/feed.rs` was inspected before final test accounting.

This report is the only local repository edit in this lane. No product,
`STATUS.md`, `CHANGELOG.md`, dependency, or configuration edit, commit, or push
was performed. No store was reopened, repaired, deleted, or replaced. Default
runtime stores and prior preparation/canary evidence were not modified.

## Source Identity

The full candidate SHA was resolved locally first with
`git rev-parse --verify '83f1c93^{commit}'`.

| Item | Identity |
|---|---|
| Host and checkout | `bm-eu-p1`, `/home/bm/prototype` |
| Branch | `v0.1-spec-replay` |
| Preflight HEAD | `cb2a9e55b1177eec256610f8d0996e0e51c84df0` |
| Candidate HEAD and fetched origin ref | `83f1c937a8e0b44047ea86722bdcd8df51ad4f54` |
| Candidate Git tree | `5526d543c210e8bf3a65d4df6ed4b0d6f6500065` |
| Agave Cargo pin | `3e516432e5d4029c16ee88c59a9bda02e997cb5a` |
| `Cargo.toml` SHA-256 | `45ea4d06e18da715d6a5223edec90c08e7a445596edbd55e0fa127190b8a6a3b` |
| `Cargo.lock` SHA-256 | `3ebc0c27f978cd92806b01754ca575d3e9222a9ddfe9960427429c4cb095c3ec` |
| `Makefile` SHA-256 | `8dfc9a1a895961ea85e959a66471590cfb4b30ebe5ad7b8d0773cc09541176fc` |

At 04:41:21Z, preflight found the expected clean old checkout, eight dead retained
panes, and zero workload processes. The on-disk old executable matched the
preparation report: SHA-256
`7e5a84ac05f6d05dc7804c5716ce506bfdfc4f20ca3454dac2c0ba21f947070e`,
device/inode `65027/941545`, 42,185,176 bytes. There was no running executable.

After checking the parent with `ls -ld`, both existence and symlink checks proved
the following evidence root absent before `mkdir` created it:

```text
/home/bm/.blockmachine/prelatch-83f1c93-p1
```

The old HEAD, branch, clean worktree, and zero workload processes were checked
again and preserved in `preflight.log`. A bounded `git ls-remote` verified the
remote branch named the exact candidate before this command:

```bash
git -C /home/bm/prototype pull --ff-only origin v0.1-spec-replay
```

The pull was guarded by a 40-second timeout and its complete output retained in
`pull.log`. At 04:42:29Z, the resulting HEAD was exactly the candidate and the
worktree was clean. Identity and cleanliness were checked again inside the gate
shell and after completion; final `git diff --check` passed.

## Gate Execution

All SSH calls used these options, with bounded tool timeouts and separate polling
connections rather than holding SSH open for the build:

```text
-o BatchMode=yes -o ConnectTimeout=10
-o ServerAliveInterval=10 -o ServerAliveCountMax=2
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no
```

Remote filesystem inspection and generated evidence capture used shell tools
because the specialized filesystem tools are local-only. Gate and pull output
were retained in full on P1; polling read at most the last 100 log lines, not the
entire build log.

The first retained shell, `bm-p1-prelatch-gate-83f1c93`, pane `%8`, PID `3452661`,
exited 127 at 04:42:29Z before `make gate` ran. Although `tmux new-session -e`
supplied the requested PATH, the shell observed
`/usr/local/bin:/usr/bin:/bin:/usr/games`; `rustc` was not found. Its complete
341-byte log remains at `gate.log`, and the pane remains dead with exit 127.
This was a launch-environment failure, not a test or gate failure.

After another exact-HEAD, clean-worktree, and zero-workload check, the successful
shell explicitly exported the environment internally:

```bash
export PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin
export TMPDIR=/home/bm/.blockmachine/prelatch-preparation-20260907/tmp
make gate
```

It ran in `/home/bm/prototype`, session `bm-p1-prelatch-gate-83f1c93-2`, pane `%9`,
shell PID `3453151`, with full stdout/stderr redirected to `gate-2.log`.
`remain-on-exit on` was set inside each owned shell and verified afterward. The
successful shell recorded the command status and exited with that same status:
`gate_exit=0`, retained pane `dead=1 exit=0`.

`RUST_TEST_THREADS`, `RUST_TEST_SKIP`, and `MAKEFLAGS` were verified unset. No test
thread limit, skip, feature override, package-only substitute, or assertion change
was used. The existing Makefile set the test descriptor limit to 65,536.

Toolchain: `rustc 1.98.0 (88d9e12ae 2026-08-18)`, full compiler commit
`88d9e12ae178fab0fb5cc050a94da85685d449ea`, LLVM 22.1.8,
`x86_64-unknown-linux-gnu`; Cargo `1.98.0 (797e8a9bc 2026-08-05)`.

| Makefile Step | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| `cargo check --workspace --all-targets --locked` | Passed, 16.82 seconds |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | Passed, 15.89 seconds |
| `ulimit -n 65536 && cargo test --workspace --release --locked` | Passed; release test compilation 46.30 seconds |
| `cargo build --workspace --release --locked` | Passed, 7.38 seconds |

The existing `proc-macro-error2 v2.0.1` future-compatibility warning remained
nonfatal. No actual gate/test failure required a workspace-binary reproduction.

## Test Accounting

| Suite Group | Top-Level Passed |
|---|---:|
| bm binary | 43 |
| Bridge unit and bank integration | 30 |
| Carve integration | 2 |
| Gossip | 0 |
| Metrics | 2 |
| Parity unit and integration | 56 |
| RPC unit and smoke | 10 |
| Replay | 337 |
| Shred | 101 |
| Snapshot unit and replay-status integration | 50 |
| Store | 42 |
| Stream unit and smoke | 15 |
| **Total** | **688** |

Every top-level result had zero failed, ignored, measured, or filtered tests.
Empty binary and doc-test suites contributed zero. `test-accounting.log` derives
688 from result lines with `0 filtered out`, across 39 summaries including empty
suites. It separately checks exactly two successful child summaries, each with
one passed and 336 filtered tests. Those are the intentional `finish` and
`extract` invocations of
`feed::tests::retained_cooperative_loading_panic_wakes_all_handlers`, which runs
its own current workspace executable. Their negative-control panic output is
expected; adding their results would incorrectly report 690 top-level tests.

The three `source_provenance` tests passed without changing the dependency cache
or selecting a substitute source. Read-only inspection found one relevant Cargo
checkout at `/home/bm/.cargo/git/checkouts/agave-1f7b66ec7d5892f3/3e51643`, with
`.git` available, HEAD equal to the exact Agave pin, and no tracked changes.
`provenance-environment.log` preserves that inspection. The passing tests verify
the manifest blobs, verbatim leaves, retained HSF bodies, and documented Tower
adaptations against that source, not a different-feature cached test executable.

## Executable Identity

The newly built, never-launched runtime executable is
`/home/bm/prototype/target/release/bm`, owner `bm:bm`, device/inode
`65027/941022`, 43,334,088 bytes, mtime
`2026-09-07T04:45:13.048693857Z`.

```text
SHA-256 0de612a7efcf6bab6e78738f16a3256bd40a13eabf2b9a70fb6c30af1c950a23
```

`test-binaries-sha256.log` records all 28 executable paths named by the workspace
test run. In particular:

| Executable Under `target/release/deps/` | SHA-256 |
|---|---|
| `bm_replay-18f2b73608ef239a` | `7a376d366f4b99e2bedb2adf8c616f23b3a5c643f01f6d983a8d2e9ef17e035e` |
| `source_provenance-872df882258b54d0` | `748c6345440d6550ccd11e5c2096d88ae4427920846fdfecb44f76f0e0569cbb` |

## Evidence And Handoff

All files below remain under `/home/bm/.blockmachine/prelatch-83f1c93-p1`.
`SHA256SUMS` covers all eleven `.log` files and its complete verification passed.

| Evidence | SHA-256 |
|---|---|
| `gate.log`, failed pre-gate launch | `3041c1ff5b857d0568d420b103ea9763c327997c3930719a76c1397918d05285` |
| `gate-2.log`, complete successful gate, 65,580 bytes | `646a78d94f8ec9319951e44cc5830abb22e743df3e87a3d57cdf466242cac84d` |
| `gate-summary.log` | `35c2dbd0b46f70114c99fa94fa9760491b1c6d601851682af1bdb7ae5dd9290f` |
| `test-accounting.log` | `5a10e4be60b78ec0a7e71fb2b24522abb2eff932b94f92109b0ce95117efa433` |
| `test-binaries-sha256.log` | `eb6318cf3a8206b804caf87eed8b9229618a0526a7d3173c8630a66dcd48eb95` |
| `final-verification.log` | `5909977915b80a41783f58f32a55aadee28488eff31937c6a8529e98aa9314b5` |

The remaining manifest entries are `preflight.log`, `origin-before-pull.log`,
`pull.log`, `source-after-pull.log`, and `provenance-environment.log`.

Final resources: 960,723,611,648 disk bytes available; MemAvailable
32,486,232,064 bytes; no swap. `/tmp` usage remained exactly 95,145,984 bytes,
unchanged from preflight. The selected disk TMPDIR now occupies 2,953,187,328
allocated bytes; surviving test fixtures were left intact. The cumulative kernel
OOM count remained 2, and memory PSI averages were zero at final sampling. These
are bounded observations, not a workload memory-envelope proof.

P1 remains available for fixes and further explicitly assigned tests. All eight
old panes and both new panes are retained and dead. No cleanup, runtime launch,
stop, retry loop, watchdog, or other queued action remains. The candidate gate
is passed; no P1 blocker remains for this assigned test-only lane.
