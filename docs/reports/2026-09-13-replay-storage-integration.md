# Combined replay/storage integration — 2026-09-13

## Source and scope

Operator selected committing the storage candidate, branching, and producing
both local and Linux builds with the independent night replay work. D1 was
selected for an isolated build, with its live checkout/executable retained.

- Storage preservation: `b1f5c9d` on `bm-storage-uring`, from `d2a4fd4`.
- Night integration: `fa1620f`, merged by `2a444b5`.
- Oracle expiration diagnostics: `2688966`, merged by **`10d03a5f80ea503de67d7be5c8e8081ff3217597`**.
- Combined branch: **`bm-replay-storage-integration`**.
- Agave: **`63bca54a15bd12de505a11aa6f0f5258356db537`** throughout Cargo patches,
  lockfile and source provenance. Existing io-uring0.7.14/tempfile3.27.0 versions
  are retained.

The runtime includes immutable index/payload preparation, complete required-root
membership preparation, checkpoint buffering and deferred segment-creation syncs;
native account-write selection and actual-parent tick validation; applied-root
vote admission, selected-lineage late oracle evidence, ordered gossip retirement,
wait attribution and bounded actual-expiration diagnostics.

Both merges conflicted only in `STATUS.md` and `CHANGELOG.md`. Both histories
were preserved, with a combined-state entry above the historical observations.
Rust and lockfile changes merged automatically and were reviewed afterward:

- Feed preparation precedes native dispatch and the dispatch timestamps. It is
  inside execution wall, not dispatch-to-receive timing.
- Guarded cache publication and hot/delta/tombstone protection coexist with
  overlay wait instrumentation; timing emission remains outside the hot lock.
- Driver fixture cleanup survives the native selector/tick-state changes.
- Store sources are byte-identical to `b1f5c9d`; oracle/tally sources are
  byte-identical to `2688966`.
- The Agave diff from39fe69b to63bca54 does not change AppendVec or vote-parser
  sources. Shared account selector and tick helper/callers were inspected against
  the clean native checkout at the exact pin.

Historical captured patch files contain literal diff-context whitespace, and
the imported frontier source transcript has existing whitespace findings. These
immutable evidence bytes were preserved. Source/new-prose whitespace checks pass.
Nested raw run logs and `.log.last64k` excerpts remain local/ignored; JSON evidence,
flamegraphs, captured patches and the bounded write-shape input are preserved.

## Local validation

macOS arm64, Rust/Cargo1.98.1, Apple Clang, four Cargo jobs. Used the existing
`/Users/aniket/Projects/BlockMachine/prototype-night-integration/target` build cache.
The delivered binary was copied into this worktree's ignored `target/release/bm`.
No source overrides were used.

Commands used `CC=/usr/bin/clang CXX=/usr/bin/clang++ CARGO_BUILD_JOBS=4` and the
`CARGO_TARGET_DIR` above:

1. Before storage commit: `cargo test -p bm-store --release --locked`:47 passed;
   formatting and collector self-test passed.
2. Combined focused `delayed_base_prefetch_cannot_overwrite_hot_delta_or_tombstones`:
   1 passed. Initial120-second cold compilation timed out;600-second retry passed.
3. `make gate`: formatting, all-target check, Clippy with warnings denied, release
   workspace tests and release workspace build passed. **863 top-level tests
   passed,4 ignored**; replay461/3 ignored, store47, binary60/1 ignored. Four
   nested subprocess summaries are excluded from the top-level count.
4. `BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --release --locked --lib`:
   **461 passed,3 ignored**.
5. Python profiler tests19, supervisor tests10, collector and analyzer self-tests
   passed with `PYTHONDONTWRITEBYTECODE=1`.
6. Delivered binary `--version` returned `bm 0.1.0`.

Local binary SHA-256:
`5eb99d32bbc8d578e581323ab071f97e2c8f61c4b9440b12a4b7955bbdcf9b90`.

Local validation logs are under
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/`:
`storage-commit-store.log`, `combined-focused.log`, `combined-focused-retry.log`,
`combined-local-gate.log`, and `combined-local-waits.log`.

## Linux validation

Completed on exact source10d03a5 at12:01:01UTC. Isolated checkout:
`/home/bm/prototype-replay-storage-integration`; separate Cargo target directory.
Source transferred through a verified Git bundle with prerequisite d2a4fd4;
clone reads the existing repository's objects but does not alter its live checkout.

Runner: `/home/bm/.blockmachine/logs/combined-linux-gate-10d03a5.py`.
Evidence: `/home/bm/.blockmachine/logs/combined-replay-storage-10d03a5/`.
tmux: `bm-combined-build-10d03a5`. Two Cargo jobs and two Rust test threads;
`TMPDIR` is the evidence directory's disk-backed `tmp/`, not RAM-backed `/tmp`.
Per-command timeout7200s; first failure stops the sequence and records its status.

Sequence: release store suite; delayed-prefetch and four retained-SVM regressions
with `BM_INDEX_PREFETCH_BYTES=33554432`, `BM_BASE_PREFETCH_BYTES=134217728` and
`BM_REPLAY_WAIT_ATTRIBUTION=1`; full `make gate`; wait-enabled focused tests.
The store suite configures actual direct-I/O readers in its Linux-specific tests,
including the72MiB required-root window regression and cancellation on unwind.

Results: store55 passed; combined-prefetch1 and combined-SVM4 passed with all
three options enabled; full gate **871 top-level tests passed,4 ignored**
(replay461/3, store55, binary60/1); wait-enabled focused3 passed. Check, Clippy,
formatting and release workspace build all passed. `bm --version` returned0.
The existing dependency future-incompatibility notice was not a gate failure.

The initial two-job cold build was unnecessarily slow. After operator feedback,
a separate six-job release workspace build reused the release cache alongside
the debug-profile check, completing11:53:25–11:55:18UTC (1m52s). The original gate
continued without interrupting its native compilation and finished at12:01UTC.
Its final build reused the same binary. Total runner envelope11:17:56–12:01:01UTC
includes cold dependencies and both profiles; it is not replay performance.

Linux binary: `/home/bm/prototype-replay-storage-integration/target/release/bm`.
SHA-256: `da8133d936d8f4cb12f82f4086d29081e7cbd46b94b0122915c9ff8527b4d95a`.

Evidence SHA-256, relative to the Linux evidence directory above:

| File | SHA-256 |
|---|---|
| `store.log` | `c6f33669609fa9640cf3d0323af3cf6967ccc08646f2f2860859764c8de7a393` |
| `combined-prefetch.log` | `f2c9adc05935ed556936345a4d1e5dc34b62ee0917c5baced80b24dc437512f0` |
| `combined-svm.log` | `1afbb5089e3a451f5407d47ec9646b35ce537ecfaa6e9fa7327d69adcc92dc2a` |
| `gate.log` | `e22efce67c264b19ea52c1ed8640584783c4a74a2439f97606698dea2b459d76` |
| `wait-enabled.log` | `27557db1e52c7d876621170f57481bbe2bf5e5b566fac08f89f1ac44361da419` |
| `release-priority.log` | `260e1006b9f0d4b5e00699590731e917b1443f17ef858f41876f79d2cc2ec529` |

`result.json` retains exact commands, overrides, completion times, clean worktree
and binary hash. `release-priority-result.json` records the six-job build.
The additional runner is `/home/bm/.blockmachine/logs/combined-linux-release-10d03a5.py`.
Both build tmux sessions exited normally. At12:01:32UTC the isolated checkout was
clean; the original live PID/executable identity still matched65027:677639.
Available memory13,955MiB, free disk399GiB. No deployment or live-store operation
was performed by this integration.

## Runtime boundary

D1 live PID782212 in `bm-base-io-4` was rechecked before transfer/build. Running
and checkout executable identity was65027:677639 (43,757,056 bytes), on d2a4fd4
plus its identified storage patch. Initial available RAM~13GiB, disk~408GiB.
Build load may perturb live replay; the build interval is not performance evidence.

Storage preparation remains opt-in; the local macOS build cannot exercise the
Linux path. The prior D1 configuration used128MiB index +128MiB payload and
4,026,531,840 account-cache bytes (4GiB combined configured budgets). That is an
experiment configuration, not a newly selected default or an RSS ceiling.

This integration establishes build/test compatibility only. Combined-revision
live throughput, oracle coverage and sustained memory acceptance remain open.
