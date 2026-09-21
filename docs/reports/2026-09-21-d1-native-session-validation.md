# D1 native-session validation — 2026-09-21

## Outcome and identity

The selected scheduler/session experiment slices were implemented and validated
locally and on D1. All final D1 commands returned zero:

| Component | Tested revision |
|---|---|
| BM | `27d53e4f20af1d185f38c12b6e976ceca2eddb6b` |
| Agave | `81df517003e157faf79b712424ba2c58550f4fd6` |

Both repositories use `experiment/replay-session-extraction` for publication.
The D1 validation checkouts were detached at those exact revisions and remained
clean at the final inspection. BM's Cargo pin, lock and provenance select that
same Agave revision.

Implementation and local evidence:

- [Session/attachment integration and queue retirement](2026-09-21-native-session-integration.md).
- [Typed backend faults and the process panic-hook correction](2026-09-21-native-backend-fault-contract.md).

This is completion of the selected implementation/test slices, not closure of
all RA-1–RA-4 or product acceptance gates. Complete-slot input remains BM's live
input surface; per-range verification/arrival integration and independent full
replay parity remain open.

## Host scope and clean stop

The operator explicitly selected D1, approved isolated worktrees/tests/benchmarks
under `/home/bm` with P1-equivalent operating rules, and then approved stopping
the named existing replay before tests. Historical stores, package/service
changes, privileged profiling, signal escalation and a replay restart were
excluded.

Before stopping:

- `/home/bm/prototype` was clean at `d0a50b0`.
- PID 3426415 ran that checkout's `target/release/bm`, in tmux `84:1.1`.
- `/proc/3426415/exe` and the on-disk executable matched SHA-256
  `4ac0a06ec345f7738f2b614e925f6b6c66ccf8582dfb8e04e4e289f7d88ea459`.
- Revision/executable/process identity was rechecked immediately before the stop.

`make stop` from the unchanged original checkout sent one SIGTERM and completed
successfully. At **12:33:17Z**, the run logged a clean checkpoint at
**449056274**; `make stop` verified
`/home/bm/.blockmachine/ledger/extracted/db/state.bin` and exited zero. No further
signal or escalation was used.

At **14:01:57Z**, that checkpoint file's metadata was still
`2026-09-21 12:33:16.717318395 +0000`, 225,049,385 bytes, and the original executable
still had the SHA-256 above. No store was reopened or replay restarted.

## Validation environment and paths

- Debian host `bm-eu-d1`, kernel `6.12.107+deb13-amd64`.
- 12 vCPU, reported model AMD EPYC 9645; 31 GiB RAM, no swap.
- After stop: approximately 27 GiB available RAM and 398 GiB free disk. Subsequent
  build samples retained at least 21 GiB available RAM and 377 GiB free disk.
- BM checkout: `/home/bm/prototype-session-validation`.
- Native checkout: `/home/bm/agave-session-validation`.
- Build artifacts: `/home/bm/replay-session-target`.
- Logs/status files: `/home/bm/replay-session-validation-20260921`.
- Jobs ran in tmux `ra3-validation`; `CARGO_BUILD_JOBS=4` bounded compilation.

D1's installed compiler was **Rust 1.98.1**, commit
`48a229ceaefd4985c50990b14116b6d856af0985`, LLVM 22.1.8,
`x86_64-unknown-linux-gnu`. Native commands explicitly used `+stable` to test with
that installed compiler, matching BM's compiler rather than installing Agave's
requested 1.96.1 toolchain. Local native validation also passed with Rust 1.96.1;
local BM validation used Rust 1.98.1 on aarch64 macOS. Source pins were unchanged
by this compiler choice.

The commands explicitly set the target directory and build jobs above. Benchmark
cases use the same BM library-test release binary and its system allocator.
Inherited Rust flags were not captured separately. Native standalone builds also
read their repository's `.cargo/config.toml`; this is not a cross-binary timing
comparison between native Bank and BM.

## Final checks

### BM gate

From the BM validation checkout:

```sh
export CARGO_BUILD_JOBS=4
export CARGO_TARGET_DIR=/home/bm/replay-session-target
time -p make gate
```

**Passed**, exit zero. Selected counts:

- 462 replay tests passed; four manual replay tests ignored by the gate.
- 101 shred tests passed.
- Nine source-provenance tests passed.
- All remaining workspace gate tests/checks, warnings-denied Clippy, release build
  and profiling selftests passed.

Gate wall time was 275.66 seconds, including compilation. This is build/test
duration, not a replay performance measurement. The new ignored benchmark ran
separately below; the three older manual replay tests remained ignored.

### Native contracts and production build

From the native validation checkout, with the same build jobs/target directory:

```sh
cargo +stable test -p solana-unified-scheduler-pool -p solana-unified-scheduler-logic --locked --features agave-unstable-api --lib --tests -- --test-threads=2 --nocapture
cargo +stable test -p solana-runtime --locked --lib --features agave-unstable-api installed_scheduler_pool -- --test-threads=2
cargo +stable check -p solana-unified-scheduler-pool --locked --lib --no-default-features --features agave-unstable-api
```

**Passed**, exit zero: 44 logic unit tests, 11 logic external tests, 29 pool unit
tests, eight session-interface tests, one heap-envelope test and six runtime
attachment tests — **99 tests**, no failures. The production-library check passed.

### Resource witnesses

Payloads were prepared before the Rust-heap measurement window:

| Transactions | Handlers | Additional peak Rust heap | Reserved metadata |
|---:|---:|---:|---:|
| 256 | 1 | 199,302 B | 2,162,688 B |
| 256 | 4 | 200,465 B | 2,162,688 B |
| 2,048 | 1 | 1,460,606 B | 16,842,752 B |
| 2,048 | 4 | 1,454,717 B | 16,842,752 B |

Repeated retirement measured **0 additional retained Rust-heap bytes** after 16
transaction-error sessions, 16 genuine-panic sessions and 16 explicit-backend-fault
sessions, respectively. These witnesses exercise cyclic task/usage-queue cleanup;
they do not measure OS stacks, allocator arena retention, RSS or page-cache use.

## Matched-input performance experiment

After the gate and native suite completed, and with no `bm` process found:

```sh
cargo test -p bm-replay --locked --release --lib native_session_matched_input_benchmark -- --ignored --nocapture --test-threads=1
```

**Passed**, exit zero. The fixture compared the test-only legacy coordinator and
native sessions in the same corrected BM binary. Each invocation used the same
64 system transfers, 16 payer dependency chains, parent state, features and input
for both modes. Widths were one/four handlers. Ordering alternated in an ABBA
pattern; four warmup samples were discarded, leaving four measured samples per
mode at each width. Every resulting bank hash matched.

### Comparable outer wall time

The outer timer wraps `with_retained_parent` and includes preparation,
verification, execution, state capture and restoration. Printing, the equality
assertion and destruction of the returned bank are outside that timer for both
modes.

| Handlers | Legacy median | Native median | Native change |
|---:|---:|---:|---:|
| 1 | 3.386 ms | 2.620 ms | **22.6% lower** |
| 4 | 2.672 ms | 2.728 ms | **2.1% higher** |

Raw execution-scope medians were 2.572 → 1.093 ms at width one and 1.145 → 0.977 ms
at width four. Those inner timers are diagnostic: context setup/result aggregation
have different placement between adapters, and verification can overlap execution.
Their difference must not be presented as an equivalent total replay speedup or
used to label all residual time BM overhead.

The one-handler result is consistent with lower fixed coordination/refill costs
on this small workload. Four-handler total wall did not improve in this short
sample. Small sample count, VM scheduling, library-test allocator and the tiny
hot working set limit generalization. This is BM-vs-BM performance/equivalence
evidence, not independent full native-Bank replay parity or live catch-up/soak
acceptance.

## Failures, deviations and final state

- The initial isolated gate at `7d8bd79` passed, but was superseded after discovery
  of the process panic-hook issue. Final acceptance here uses `27d53e4` and the
  matching native `81df517003` pin.
- One final-gate wrapper attempted `/usr/bin/time`, which was absent and returned
  127 before testing. It was rerun with Bash's built-in `time -p`; no package was
  installed. Both logs remain on D1.
- The native compiler selection differed from the standalone toolchain file as
  described above; the actual compiler/revision headers are in the logs.
- At the final **14:04:32Z** inspection, all three successful exit-status files
  remained zero, validation checkouts were clean at the tested revisions, the
  original checkout remained at `d0a50b0`, and no `bm` process was running.
- The validation tmux session was no longer present during the final inspection.
  This work did not remove it, and no cause is asserted. Logs/status files remain;
  an extra environment-capture attempt could not run after its disappearance.
- Original P1/A1 runs and all historical D1 stores were untouched. No replay
  restart, host package/service change, privileged profiling or store repair was
  performed. Tests used isolated artifacts and their ordinary synthetic fixtures.

Test build `/home/bm/replay-session-target/release/bm` has SHA-256
`04bcd7e1409aab719c06c5f189c79c11343c2e049d4abb5e6994ed48f284d065`.

### Evidence digests

All paths below are under `/home/bm/replay-session-validation-20260921`:

| File | SHA-256 |
|---|---|
| `stop.log` | `8afa306df68440f8abce973e4ea50ef4aa342adb8de19806add0806abf87c945` |
| `final-gate-2.log` | `ca262947e2c0a5d37cf626f7fdd93abe99daabd7283753b1e08b18e157f4be86` |
| `native-suite.log` | `a7cdc4b88dd4d86f06f392f52856530c2ffd285ce5061442378df9cbb5450fed` |
| `benchmark.log` | `24257b1d1398c0d3803c16bd8f65ecc44673338de6a690f4a3dc6dbbd939d064` |

Active next action and remaining acceptance gates are owned by [STATUS](../../STATUS.md).
