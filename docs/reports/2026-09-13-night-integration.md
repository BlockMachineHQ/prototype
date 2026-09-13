# Combined night integration — 2026-09-13

## Revision and scope

Local checkout: `/Users/aniket/Projects/BlockMachine/prototype-night-integration`,
branch `night/replay-integration`. Merge `93f235f` combines native selection
`2bad2ca` with wait attribution `28808c4`; merge `5860bed` adds profiling tools
`fe78ba333f0b06091f70c425ee18c59754df6f73`. Both merges conflicted only in
`STATUS.md` and `CHANGELOG.md`; apply_patch preserved both dated histories.
Validation below ran on `5860bed`; the following documentation commit records it.

Product Agave remains `930d26acab1139e5bc0a8535298e15946fc772ca`.
`git diff 2bad2ca HEAD -- Cargo.toml Cargo.lock` was empty.

## Independent integration source review

Reviewed native driver selection and its rollback/tombstone tests against pinned
Agave `runtime/src/account_saver.rs`, plus the incoming feed, overlay and timing
changes. BM still rejects the whole group before native write collection;
transaction-order collection retains last-write wins. Wait timestamps do not
change native task handles, scheduler finish order or worker outcome reduction.
Flush acknowledgement payloads remain private FIFO barriers; read resolution
keeps the hot guard through lookup/refill and emits after releasing it. Cleanup
timing explicitly destroys the borrowed vector before the owned request.

Feed, overlay and wait-metrics files are byte-identical to the wait parent after
both merges. Profiler changes are standalone ops tooling: reviewed exact-process
checks, bounded reads, owned recorder cleanup and interval/nonfinite handling.
No merge-specific source correction was needed. This review and local tests do
not establish live overhead, causal attribution or sustained replay acceptance.

## Local validation

Reused `/Users/aniket/Projects/BlockMachine/prototype-night-native/target` after
the prior agent finished and a local process check found no Cargo/rustc/gate
process. Commands ran sequentially with pipeline failure propagation; no build
race or test timeout occurred.

```sh
export CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-native/target
export CC=/usr/bin/clang CXX=/usr/bin/clang++
ulimit -n 65536
BM_REPLAY_WAIT_ATTRIBUTION=1 cargo test -p bm-replay --lib wait_metrics::tests --release --locked -j4
CARGO_BUILD_JOBS=4 make gate CC=/usr/bin/clang CXX=/usr/bin/clang++
python3 -B -m unittest discover -s ops -p test_profile_replay_night.py -v
python3 -B ops/profile-replay-capture.py self-test
python3 -B ops/profile-replay-analyze.py self-test
```

- Wait-enabled focused release tests: **3 passed**.
- Full default-off gate: **passed** formatting, locked workspace all-targets
  check, Clippy with warnings denied, workspace release tests and release build.
  Replay: **452 passed, 2 ignored**. Negative-path subprocess panic diagnostics
  were followed by passing tests; no test failure occurred.
- Profiler: **19 tests passed**, capture and analyzer self-tests passed.
- Cargo reported the existing `proc-macro-error2 v2.0.1` future-incompatibility
  notice; it did not fail check, Clippy or the gate.

Full logs are local under the preapproved temporary directory
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/`:

- `night-integration-wait-focused.log`
- `night-integration-gate.log`
- `night-integration-profiler.log`

## Blocked live work

The operator requested fresh bootstrap and reclamation of old runtime data.
Neither was performed due to the reported SSH/network outage. This integration
made no host connections or runtime changes; remote process, store and collector
state remain unverified. Historical profiler captures do not prove a completed
stop, reclaimed disk, fresh bootstrap or successful live test of this revision.
