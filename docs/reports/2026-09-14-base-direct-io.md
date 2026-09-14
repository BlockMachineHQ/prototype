# Explicit-base hybrid — implementation and validation, 2026-09-14

## Identity and selected scope

Worktree `/Users/aniket/Projects/BlockMachine/prototype-base-direct-io`, branch
`bm-base-direct-io`, parent `64731171fa615777ec7bace273a0477c2c78f19f`
(`bm-replay-storage-integration`). Production Agave pins remain63bca54. The
operator selected immutable-base explicit I/O and mutable-delta mmap. Other
worktrees' native-Bank work was not imported. The operator subsequently approved
commit/push and D1 deployment with same-store clean-checkpoint resume.

The [design](../design/storage-explicit-io.md#implemented-hybrid) owns transport,
memory, visibility and remaining optimization details. Functional base mmap
removal is implemented in Linux payload mode, not enabled by default. This does
not establish sustained performance, 32-GB RSS, or bounded total verification
memory. The existing all-winner offset lists remain snapshot-size-dependent;
full-index validation now reads the index on every direct open.

## Local Linux environment

Operator requested Orb rather than Docker, machine `bm`, Debian. An interrupted
initial Ubuntu creation was replaced with Debian before development use. Orb
reports Debian bookworm/arm64, kernel7.0.14-orbstack. Installed build tools, Clang,
OpenSSL development files, protobuf compiler, Git and Rust via rustup. Build output
lives on Linux at `/home/aniket/target-bm-base-direct-io`; source remains in the
shared macOS worktree. Test stores use Linux temporary paths.

## Validation and failures

1. Linux `cargo test --locked -p bm-store`: initially58 passed/1 ignored; after
   no-mapping, demand-error and large-prefix regressions60 passed/1 ignored. The
   no-mapping subprocess is included in the parent count, not an extra test.
2. macOS `cargo test --locked -p bm-store`:50 passed/1 ignored.
3. Linux strict store all-target Clippy passed.
4. Initial full gate lacked `protoc`; installed it. Rust1.94 produced two Clippy
   warnings in unchanged shred code; aligned to the existing local Rust1.98.1.
   Next provenance tests lacked Git; installed it. No dependency/code workaround.
5. `orb -m bm sh -lc '. "$HOME/.cargo/env" &&
   CARGO_TARGET_DIR="$HOME/target-bm-base-direct-io" make gate'` passed formatting,
   workspace/all-target check, strict Clippy, release tests and release build.
   Notable suites: replay463/3 ignored, store60/1, snapshot57+16, binary60/1.
6. Explicit mode:
   `BM_INDEX_PREFETCH_BYTES=8388608 BM_BASE_PREFETCH_BYTES=67108864
   CARGO_TARGET_DIR="$HOME/target-bm-base-direct-io"
   cargo test --locked --release -p bm-replay -p bm-snapshot`.
   First run exposed two fixtures that injected invalid index offsets but expected
   open to succeed. They now inject invalid payload lengths, preserving their
   demand-read-error boundary. One fixture also expected further disk reads to
   succeed after an error; explicit mode now asserts sticky reader failure while
   preserving its preimage/cache/charge nonpublication checks. Corrected run:
   replay463/3 ignored, snapshot57+16 passed.
7. Full Orb gate repeated after sequential-scan batching and fixture changes:
   passed. Linux direct-mode mappings regression checks `/proc/self/maps` for
   absence of the fixture's base/index and AppendVec mappings; its overwrite,
   deletion and clean-reopen assertions remain.

## D1 pre-deployment evidence

Read-only preflight at12:53UTC: clean6473117, branch
`bm-replay-storage-integration`, PID1092630, executable and checkout both
device/inode65027:677809,43,830,704 bytes, cwd `/home/bm/prototype`.
tmux run `bm-base-io-4:1.1`. Default runtime paths. No candidate deployment yet.
At the subsequent metrics sample, delta10,907,822,555 live bytes,
12,134,360,043 occupied bytes and14,625,513,003 mapped capacity; flush error0.
This supersedes the earlier small-delta sample for this continuing run.

Baseline collector directory:
`/home/bm/.blockmachine/logs/profile-20260914T140550Z-bm-eu-d1`.
All collectors used the existing checked-out `ops/profile-replay-capture.py`
with exact full revision and no source override.

- `baseline --seconds 300`: `baseline-141050.json`,14:05:50–14:10:50UTC,
  300.201759s,944 advanced,3.144552/s, gap609→600,1,862 major faults,
  3.558 logical CPUs; execute199.98ms, root flush barrier20.75ms per advanced
  slot. New mismatch0, new unreconciled age-out1. Not a coverage pass.
- `cpu --seconds 20`: `cpu-141126`, return0, no bound stop.
- `faults --seconds 10`: `faults-141157`, return0, no bound stop.

Raw capture windows include setup/teardown; requested perf duration is not the
whole collector wall interval. Baseline was recorded separately from perf.
Deployment, post-resume measurements and comparison are pending at this report.
