# Retained-Bank P1 Canary

Latest result (19:55Z): the unchanged candidate passed the disk-backed full gate
and fresh self-check, exercised retained execution, and clean-stopped at 444875654.
The near-tip canary target was NOT met. A1 remains untouched. The chronology below
preserves the initial failures and their subsequent diagnosis.

## Initial Outcome and Scope

**Blocked before canary launch.** P1's full gate failed on candidate
`cb2a9e55b1177eec256610f8d0996e0e51c84df0`. No snapshot acquisition, replay,
runtime metrics sample, canary acceptance, or clean checkpoint is claimed.
No `make run` or `make stop` was invoked. A1 was not accessed during this task.

The operator approved P1 gate plus an isolated fresh canary, with A1 held until
main's approval after the P1 result. Required context had been read before host
work; host safety, Makefile, current status, and candidate evidence were checked
again. The existing P1 interrupted extraction was never opened, reused, moved,
deleted, or replaced. No secrets, host administration, endpoint changes, artifact
copies, code edits, commits, or pushes were performed by this task.

## Identity and Paths

- Host: `bm-eu-p1`; checkout: `/home/bm/prototype`.
- Initial check: 2026-09-06T18:44:21.879717785Z-18:44:21.944165642Z.
- Initial HEAD: `a0bc17afa328760f60dff913e25dc128f7a1a009`, clean task branch
  `v0.1-spec-replay`, no tmux server or bm/cargo/make/rustc process.
- Fast-forward pull reached exactly the approved SHA, with a clean worktree.
- Non-login `command -v cargo` found no Cargo; the existing
  `/home/bm/.cargo/bin/cargo --version` reported 1.98.0.
- All build/test launches explicitly used
  `PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin`.
- New root: `/home/bm/.blockmachine/canary-retained-cb2a9e5`.
- Its absence, including absence of a symlink, was verified before creating
  the root and its `ledger`, `snapshots`, and `logs` children.

## Initial Gate Evidence

Gate session `bm-p1-gate-cb2a9e5` started by 18:45:10.558545342Z.
The retained pane `:1.1`, pane PID 3378184, ended with **exit 2**.
The gate log's last modification was 18:46:12.820110996Z.

| Stage | Result |
|---|---|
| `cargo fmt --all -- --check` | Passed |
| Locked workspace all-target check | Passed, 11.37 s |
| Locked workspace Clippy, warnings denied | Passed, 12.13 s |
| Release workspace test compilation | Completed, 31.21 s |
| Replay tests | **292 passed, 1 failed** |
| Full 570-test gate | **Not passed** |
| Final `cargo build --workspace --release --locked` | Not reached |

Failure in `lib/replay/src/feed.rs:8599`:

```text
feed::tests::shutdown_flush_panic_refuses_checkpoint_without_waiting_for_roots
assertion failed: matches!(joined, Err(OverlayError::FlushFailed(error))
    if error == "flush worker panicked")
test result: FAILED. 292 passed; 1 failed; 0 ignored
error: test failed, to rerun pass `-p bm-replay --lib`
make: *** [Makefile:141: test] Error 101
```

The intentional injected panic at line 8589 is test setup, not by itself the
failure. The subsequent assertion failed; it does not print the actual `joined`
value. The full-gate excerpt did not show the expected flush-worker poison panic.
No runtime infrastructure panic is inferred from this failed unit test.

Gate log: `<root>/gate.log`, inode 2084869, 39,435 bytes, SHA-256:
`41a8024fe8de9508beac44e6f0205e5e6b9e2bc2ecd12d31a5bc4c5cc443e50f`.
Workspace replay test executable: `target/release/deps/bm_replay-18f2b73608ef239a`.

## Bounded Diagnosis

One isolated package test was run after rechecking clean exact HEAD and no active
bm/build processes. Session `bm-p1-diagnostic-cb2a9e5`, pane PID 3380726, started
by 18:49:00.891136583Z and retained exit **0**. It compiled in 1m14s, then passed
the one selected test in 0.14 s. Its log ended at 18:50:15.563986780Z.
Both the intentional setup panic and the expected `bmReplayFlush` poisoned-lock
panic at `overlay.rs:1097` appeared in this successful negative-control run.

This package-only Cargo invocation rebuilt dependencies and used a different
test executable, `bm_replay-b5f3428613c0189b`. It is **not** an identical-workspace
rerun and does not prove a flake or clear the failed full gate.

Diagnostic log: `<root>/shutdown-test-diagnostic.log`, inode 2084870, 6,489 bytes,
SHA-256: `69013236a77fb795d22c85edeb6ef76437a6197810156af4e745f43b316ee17e`.

At 18:48Z and the final check, `/tmp` was a separate tmpfs:
16,826,839,040 bytes total, 12,577,796,096 used, 4,249,042,944 available (75%).
The runtime filesystem had ample space. On Linux the store reserves backing
blocks for 128-MiB default delta segments (`lib/store/src/delta.rs:37,145-148,590-596`).
The test helper creates uniquely named stores under `std::env::temp_dir()`.
Concurrent fixture pressure is therefore a plausible alternative to a test/code
regression, but no failure-time space sample or returned I/O error establishes it.
No temporary-store scan or cleanup, test-thread override, or TMPDIR change occurred.

## Commands

Host payloads used `ssh -o BatchMode=yes -o ConnectTimeout=10
-o StrictHostKeyChecking=yes -o UpdateHostKeys=no bm-eu-p1`.
Before mutation, read-only checks covered git status/HEAD/task branch/tracking,
all default-socket tmux panes, `ps -C bm,cargo,make,rustc`, filesystem availability,
the existing Cargo executable, and selected ordinary path metadata.

The pull/create/gate payload used `set -eu` and `GIT_OPTIONAL_LOCKS=0`, required
the initial SHA/task branch and empty porcelain status, and refused any bm,
cargo, make, or rustc process. Its mutation commands were:

```bash
git -C /home/bm/prototype pull --ff-only origin v0.1-spec-replay
test "$(git -C /home/bm/prototype rev-parse HEAD)" = cb2a9e55b1177eec256610f8d0996e0e51c84df0
test -z "$(git -C /home/bm/prototype status --porcelain=v1 --untracked-files=normal)"
ls -ld /home/bm/.blockmachine
ROOT=/home/bm/.blockmachine/canary-retained-cb2a9e5
test ! -e "$ROOT"
test ! -L "$ROOT"
test -x /home/bm/.cargo/bin/cargo
if tmux has-session -t bm-p1-gate-cb2a9e5 2>/dev/null; then exit 1; fi
mkdir "$ROOT" "$ROOT/ledger" "$ROOT/snapshots" "$ROOT/logs"
tmux new-session -d -s bm-p1-gate-cb2a9e5 -c /home/bm/prototype 'tmux set-option -w -t "$TMUX_PANE" remain-on-exit on && exec env PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin bash -c "make gate > /home/bm/.blockmachine/canary-retained-cb2a9e5/gate.log 2>&1"'
```

The diagnostic repeated clean exact-HEAD/process checks, verified the root with
`ls -ld` and absence of the new diagnostic log, then ran:

```bash
tmux new-session -d -s bm-p1-diagnostic-cb2a9e5 -c /home/bm/prototype 'tmux set-option -w -t "$TMUX_PANE" remain-on-exit on && exec env PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin bash -c "ulimit -n 65536 && cargo test -p bm-replay --release --locked feed::tests::shutdown_flush_panic_refuses_checkpoint_without_waiting_for_roots -- --exact --nocapture > /home/bm/.blockmachine/canary-retained-cb2a9e5/shutdown-test-diagnostic.log 2>&1"'
```

Logs were redirected directly, with no tee pipeline. Inspection used at most
8-KiB tails and selected `rg` summaries of the 39-KiB/6-KiB logs, plus their
metadata/hashes. There was no full runtime-log or ledger scan.

## Initial Handoff

Final check: **18:51:47.637436324Z-18:51:47.693871634Z**.

- P1 HEAD and tracking ref both equal the candidate; task checkout is clean.
- Both tmux panes are dead and retained: full gate exit 2, diagnostic exit 0.
- No bm, cargo, make, or rustc process remains. No stop is needed or was issued.
- New `ledger`, `snapshots`, and `logs` directories are empty: no canary store,
  run log, PID, self-check, oracle accounting, retention exercise, or checkpoint.
- Disk `target/release/bm` is still the old file, not an approved candidate build:
  device/inode 65027/941056, 41,585,848 bytes, mtime 2026-09-04T06:19:08.707375925Z,
  SHA-256 `86cfefa08bd2f5e7e8dbf298885c7c16817d7d0701ca57638c6b7794bb9aa3fb`.
- Runtime filesystem available: 967,519,776,768 bytes (7% used).
- Old P1 interrupted-store markers remain absent; the empty capture temporary
  file and old exit-137 log retain their earlier inode/size/mtime. No reuse claim.
- A1 remains outside this task's actions; its state was not freshly sampled.

Main must classify/fix the workspace-gate failure and obtain a complete P1 gate
including the final release build before launch. Exposing the actual `joined`
error would distinguish an ordinary flush failure from the expected panic; the
package-only pass leaves workspace feature context and parallel/resource effects
unresolved. Do not replace or delete preserved test/runtime state as a shortcut.
The canary's self-check, catch-up, 15-minute near-tip/speculative-execution target,
clean stop, and all A1 rotation steps remain pending. This report is evidence,
not permission to waive a gate or change the rollout revision or environment.

## Same-Binary TMPFS Diagnosis

At 18:57:58Z the exact workspace executable listed 293 tests and passed the isolated
shutdown test in 0.16 s (`bm-p1-workspace-exact-cb2a9e5`, exit 0). At 18:59:50Z the
SAME executable, `--nocapture`, default concurrency (12 CPUs, RUST_TEST_THREADS/TMPDIR
unset), failed 35/293 tests in 1.04 s (`bm-p1-workspace-replay-cb2a9e5`, exit 101):
`DiskExhausted { needed: 134217728, available: 4173824 }`, errno 28, and
`worker.join()` returning `FlushFailed("No space left on device (os error 28)")`
at `feed.rs:8383`. The shutdown test failed earlier in fixture setup this time;
its original hidden join value remains unrecovered. No assertion was weakened.
The 200-ms df sampler saw /tmp availability fall from 4,249,042,944 to a sampled
minimum 359,329,792 bytes, ending at 624,799,744; zero was not sampled. Root logs:
`workspace-exact-test.log`, `workspace-replay-tests.log`, `workspace-replay-space.log`; fixtures preserved.

## Disk-Backed Gate Recovery

The operator authorized the SAME revision with fresh disk-backed `TMPDIR=<root>/tmp`.
At 19:03:48Z P1 was clean/idle at cb2a9e5; parent `ls`, absent tmp/log and empty
runtime-child checks preceded mkdir. No /tmp cleanup, concurrency reduction, test skip, or code change.
Session `bm-p1-gate-disk-cb2a9e5` started at 19:04:18Z and retained exit 0.
`gate-disk-tmp.log` ended at 19:04:46.264562423Z: formatting, check, Clippy,
**570 top-level tests**, and the final workspace release build all passed.
Two intentional loader-test subprocess passes are excluded from the 570 sum.
Gate log SHA-256: `6c875ca1482a9803aa430a5e4671740db364aa9b3292dad34506a417b6f03d6a`.

## Fresh Canary and Catch-Up Shortfall

After another clean exact-HEAD/no-process/empty-directory/disk check, tmux
`bm-p1-canary-cb2a9e5` launched at 19:06:39Z (pane PID 3384785).
bm PID 3384791, parent 3384789, started at 19:06:38Z by UTC ps; cwd `/home/bm/prototype`,
executable `target/release/bm`. Disk identity recorded before launch matched /proc
after launch and before stop: device/inode 65027/941545, 42,185,176 bytes, SHA-256
`7e5a84ac05f6d05dc7804c5716ce506bfdfc4f20ca3454dac2c0ba21f947070e`.
Run log: `<root>/logs/bm-20260906T190639Z.log`, inode 2084877; final size 250,299,703.
Argv retained `--fresh-snapshot --ingress jito`, selected paths, default binds/providers,
2048 shred-RAM slots, 2-GiB shred RAM and 4-GiB read cache. No endpoint change.
Store ready: 19:20:03.698457Z, 1,163,237,969 accounts, slot 444870171.
Self-check PASSED: **19:21:34.398570Z**, slot 444870171; spool seed: 2,479 slots.

| UTC / source | Computed | Matched | Mismatch | Age-outs | Pending | Lag | Spec executed |
|---|---:|---:|---:|---:|---:|---:|---:|
| 19:22:17 metrics | 50 | 49 | 0 | 0 | 1 | 815 | 13 |
| 19:28:46 metrics | 1066 | 1063 | 0 | 0 | 3 | 1040 | 30 |
| 19:53:03 pre-stop metrics | 5471 | 5463 | 0 | 0 | 8 | 1218 | 77 |
| 19:53:03.997920 final feed log | 5476 | 5468 | 0 | 0 | 8 | 1219 | Not logged |

All rows and 24 minute-spaced samples (19:29:56-19:53:03) satisfy
`computed = matched + mismatch + computed age-outs + pending`. Lag ranged 977-1253;
the 15-minute near-tip target never started. After roughly 31 minutes of replay,
46 minutes total, the supported diagnostic ending path was used for sustained
failure to close the gap, before the two-hour ceiling. NOT an RSS-limit stop or pass.
Oldest pending was 444870742: eight pending hashes including old holes, not perfect coverage.
No mismatch, fatal flag, prefetch/flush error, buffered drop, or selected channel/panic
error was observed. Speculative failure/skip series were absent, not emitted zeroes;
hash-agree reached 43. Early retention: two banks, 5,507,416 scratch bytes; later
minute samples: zero banks, 5,505,240-byte anchor. Retirement counts are not failure counts.

The 19:45:25-19:45:46 sample measured 3.19 CPU cores, 667.5 process major faults/s,
68.39 MiB/s physical reads, 94.45% W2 hit ratio, SVM load time 35.43% of SVM time.
Private speculative freezes in bounded tails took 411-812 ms end-to-end, NOT isolated
compiler CPU time. Shmem was 15.09 GiB, consistent with preserved /tmp occupancy;
cleanup was not authorized. Pre-stop RSS 12.22 GiB, anonymous 8.59 GiB, lifetime HWM
12.50 GiB, swap zero; OOM count stayed 2. Bootstrap reclaim rose, but direct scan/steal
counters were unchanged in the focused replay sample. These describe constrained P1
conditions, not causal memory/compile attribution or a 64-GB acceptance.

## Stop and Final State

The gate/run/stop commands used the existing Cargo PATH and approved TMPDIR:
```bash
env TMPDIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin make gate
env TMPDIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin RUST_LOG=info,bm_replay::driver=debug,bm_replay::observer=debug make run LEDGER_DIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/ledger SNAPSHOT_DIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/snapshots LOGS_DIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/logs
env TMPDIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/tmp PATH=/home/bm/.cargo/bin:/usr/local/bin:/usr/bin:/bin make stop LEDGER_DIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/ledger LOGS_DIR=/home/bm/.blockmachine/canary-retained-cb2a9e5/logs
```
All ran from `/home/bm/prototype` in retained tmux. Gate/stop logs:
`gate-disk-tmp.log`/`stop.log`; run used Makefile logging. Read-only observer
`bm-p1-observe-cb2a9e5` was capped at 30 minute samples, ending on bm exit. Evidence:
`canary-observations.log`, `canary-minute-samples.log`, `canary-performance.log`,
`stop-baseline.log`. Bounded runtime tails/seek reads only; source and flags unchanged.
At 19:53:03Z, after exact checkout/executable checks, `bm-p1-stop-cb2a9e5` issued
the supported single direct SIGINT. No pipeline signal or escalation occurred.
Root drain reached frontier/applied root **444875654**; checkpoint published at
**19:53:05.896579Z**. Run/stop panes exited 0. `state.bin`: 40,379,607 bytes;
four-byte resume marker present; dirty/tmp markers absent. Final 19:55:54Z check:
clean exact cb2a9e5, no bm/build/test process, all task panes dead/retained.
Disk available 397,439,852,544 bytes. Old default-store/log metadata and /tmp
occupancy unchanged; nothing was reopened or cleaned.
**Handoff: gate recovered and clean shutdown verified, but catch-up blocks the
requested canary acceptance. A1 was not accessed or rotated.** The new clean
checkpoint is preserved, not selected for reuse; main owns the next decision.
