# Corrected paired native Bank P1 validation — attempt 2, 2026-09-13

## Result and narrow supersession

**All five authorized retry steps passed; overall exit 0.** Executed on
`bm-eu-p1` from **17:23:26 to 17:25:56 UTC**, with final independent host and
evidence inspection at **17:26:25 UTC**.

| Step / log stem | Start–end UTC | Result |
|---|---|---|
| `01-native-production-clippy` | 17:23:26–17:23:56 | strict production library Clippy passed |
| `02-native-external` | 17:23:56–17:24:26 | 7 passed, 801 filtered out |
| `03-native-bank-forks` | 17:24:26–17:24:56 | 14 passed, 794 filtered out |
| `04-native-compilefail-doc` | 17:24:56–17:25:26 | frozen-pin compile-fail doctests 2 passed |
| `05-experiment-test` | 17:25:26–17:25:56 | BM experiment 12 native fixtures + 2 registry tests passed |

Every step exited 0; no executed test failed or was ignored. Runner timestamps
include up to 30 seconds of completion polling delay. The doctest log first
reports an empty filtered group, then explicitly passes both compile-fail
examples at `runtime/src/bank.rs:825` and `:831`.

This closes the production Clippy blocker and pending Linux frozen-pin doctests
from [attempt 1](2026-09-13-native-bank-p1.md) **for the corrected source identity
below**. The first report remains unchanged and its exit 101 remains valid for
its original source. Attempt 2 repeated native root/backend and BM experiment
tests after recompilation. Separate native `cargo check` and experiment Clippy
were not repeated: their first-attempt passes remain evidence for that original
source; this retry directly checked corrected native production strict Clippy.

## Authorization and source-delta proof

The operator explicitly approved **“Run corrected validation”** in the same
authorized validation directory, transferring only corrected native
`runtime/src/bank_forks.rs` plus updated provenance/helper artifacts, preserving
first-attempt evidence, running native strict Clippy first, then the focused
tests. The earlier jobs-2/tmux/resource/identity/stop conditions remained in force.

Local bases were reverified after execution:

- BM: `64731171fa615777ec7bace273a0477c2c78f19f` (`bm-agave-boundary`).
- Agave: `63bca54a15bd12de505a11aa6f0f5258356db537`
  (`bm-4.2.1-storage-boundary`).

These are base commits, not identities of the uncommitted tested bytes. Before
transfer, the packaging helper compared all **1,978 entries** from the original
filename/SHA-256 manifests against current local working files. **Exactly one
file differed**, `agave-storage-boundary/runtime/src/bank_forks.rs`; the other
1,977 files, including manifests/lockfiles in the source trees, matched. A unified
diff against the original source archive showed only the parent's correction:
the nested `if let Some(previous)` / conditional at line 499 becomes a let-chain,
with the same short-circuit predicates and error return (plus return formatting).
The inspected delta is preserved as `source-delta.patch`.

```text
Original bank_forks.rs SHA-256:
37057cf934b6ce20f6b28f19fa0b7da8ca0fbd901f82249748799daf68734983

Corrected bank_forks.rs SHA-256:
66c4aa105cb5ba29bb436b2d192d4d4c3cf5cf77cdf8b72d9f271b6b1fa61e29
```

No code, dependency, manifest, STATUS, CHANGELOG or commit edit was performed by
this validation task. The source correction was already supplied by the parent.

## Paths, preserved provenance and manifests

```text
R = /home/bm/prototype/boundary-validation-20260913
A = /home/bm/prototype/boundary-validation-20260913/attempt2
```

Before creating `A`, P1's original source passed both first-attempt manifests.
`A` was verified absent. The original source file was copied to
`A/original-bank_forks.rs`, and original manifests were copied to
`A/original-agave-storage-boundary.sha256` and
`A/original-prototype-storage-uring.sha256`. Original manifests in `R`, the
original source archive, first logs/markers/resources and first report were
preserved. A hash receipt `A/attempt1-evidence.sha256` covers the retained remote
evidence and backups; `sha256sum --quiet -c` passed at final inspection.

Only the corrected `bank_forks.rs` was transferred as source, initially to
`A/bank_forks.rs`. After checking its expected hash, it replaced
`R/agave-storage-boundary/runtime/src/bank_forks.rs`. Other transferred files were
the updated manifests, delta patch and retry helpers. No existing test store was
reopened, deleted or repaired.

**Current explicit filename/SHA-256 manifests** are
`A/agave-storage-boundary.sha256` and `A/prototype-storage-uring.sha256`.
Their entries are relative to `R`. They cover 1,825 native and 153 BM files.
The native manifest differs from attempt 1 only in the corrected file's hash;
the BM manifest is identical. The original manifests in `R` intentionally still
describe attempt 1; they must not be used as the current modified tree manifest.
The original archive and backed-up file preserve reconstruction of that source.

| Artifact under A | SHA-256 |
|---|---|
| `agave-storage-boundary.sha256` | `d748398e37201fbc8a4dca1fab06fb146b689fdea10ab11e627d78e3e1d864db` |
| `prototype-storage-uring.sha256` | `03a699e474532a9424523a11b76ea3d8bb96d80ad90a105de320f36da3c768a3` |
| `source-delta.patch` | `6a3b9fbbc313a5ddc33da4e9bcd56a8f188a819fb4be89cdd9a95b30de3be67f` |
| `attempt1-evidence.sha256` | `4a07ffd74bcde103617313137ecba2ca32ec6a0ae785ebba6956abe69f855e94` |
| `boundary-run-p1-retry.py` | `48fb5de3a35a6fe4b65448b92e8da1cf99be85aecfb462c69ad00a4822cffcb8` |
| `package-boundary-p1-retry.py` | `663fb67a5e83b57de6b38a1ae4e02c449bd640df7f317b6ccef6cd50d4b0a401` |

All current source entries were hash-verified on P1 before the first command,
before every subsequent command, and after completion. Local source bytes were
reverified against the corrected manifests after retrieving evidence.

Local corrected file/manifests/delta/logs/markers/resources and preservation
receipt are at:

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/boundary-p1-20260913-attempt2
```

The retry helpers are in that directory's parent locally and in `A` remotely.
The original archive/manifests remain in the local first-attempt evidence
directory documented in the first report.

## Exact execution

Launched with the following command, expanding `A` to its absolute path:

```sh
tmux new-session -d -s boundary-validation-20260913-attempt2 -c "$A" \
  'umask 077; ulimit -c 0; python3 -u boundary-run-p1-retry.py > validation.log 2>&1'
```

Runner environment: `CARGO_BUILD_JOBS=2`, PATH prepended with
`/home/bm/.cargo/bin`, fresh owned mode-0700 `TMPDIR=A/tmp` verified disk-backed
ext4, core soft/hard limits zero. Inherited `RUSTFLAGS`,
`CARGO_ENCODED_RUSTFLAGS`, `RUSTDOCFLAGS`, `CARGO_BUILD_TARGET` and
`CARGO_TARGET_DIR` were removed. No macOS flags were applied. Native's unchanged
Cargo configuration supplies `-Ctarget-cpu=x86-64-v2`.

Native commands used existing pinned Rust/Cargo **1.96.1**, Clippy **0.1.96**,
LLVM **22.1.2**. Experiment used existing default Rust/Cargo **1.98.1**, Clippy
**0.1.98**, LLVM **22.1.8**. Both toolchains were logged from their actual command
working directories. No toolchain/package installation occurred.

Sequential native commands, cwd `R/agave-storage-boundary`,
`CARGO_TARGET_DIR=R/target-native`:

```sh
cargo clippy --locked -p solana-runtime --features agave-unstable-api --lib --no-deps -- -D warnings
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank::external_backend_tests -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank_forks::tests -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api --doc bank::FrozenExternalAccountPin -- --test-threads=1
```

Then cwd `R/prototype-storage-uring/experiments/native-bank-store`,
`CARGO_TARGET_DIR=R/target-experiment`:

```sh
cargo test --locked -- --test-threads=1
```

The separate native/experiment target directories reuse their respective
first-attempt build caches sequentially; the changed native crate was rebuilt.
No cross-lockfile shared target was introduced. Attempt 2's logs, exit markers
and TMPDIR are separate from attempt 1; no first-attempt temporary store was reused.

## Evidence and final host state

`A/validation.exit` and all five `A/<step>.exit` markers contain `0\n`, SHA-256
`9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa`.
`A/validation.log` ends with `VALIDATION_EXIT 0`. Remote and retrieved local log
hashes matched:

```text
94d9d9165c20ca937c36d7ffd9fc62e6fa74489919008ef1d7107fa0247c329d  01-native-production-clippy.log
3dd49c2b34723c06f403e1bd9b965701add1594c0d0d57ccc0502d23d73d02ab  02-native-external.log
84003cb71861d2856abecb97a486319700b4e2daa97952912427ec0251ac92fc  03-native-bank-forks.log
d1f406e2f02f90f1dc86a63c172ddbab806f6e0264d4ae2419bd74fbd010ff55  04-native-compilefail-doc.log
05a60fe690fe1a1f73678e7e97a4e6d41ff93a8b9ec3dc7787d974aff380bb79  05-experiment-test.log
2e5ff07e86a23fbff1e11455ba4293ae9b8ee1b8184dcde452fcf9d18ecbfaf3  validation.log
922e568eb035c6ecf520f965ca3e5732636578fd44c09d3d5c10d018d183bbcd  resources.jsonl
```

Preflight at 17:21:10 UTC verified host `bm-eu-p1`, no BM/Cargo/rustc process,
first run exit 101, original tmux `0` only, default data absent, and the same
default checkout commit/branch. Available disk was **963,328,172,032 bytes**;
available memory **30,323,167,232 bytes**, no swap.

The runner checked host/revision/branch/tracked cleanliness, BM/default-data
absence and resources before each command and every 30 seconds while running.
Stop thresholds remained available memory below 1 GiB or disk below 20 GiB.
Across 12 samples, minimum available memory was **30,226,444,288 bytes**, minimum
available disk **962,883,829,760 bytes**. No resource or identity failure occurred.
These are host headroom observations, not process RSS or adapter-budget ceilings.

Final independent inspection confirmed:

- `/home/bm/prototype` still at
  `521cdab59011d77f48fa49062e3ee1fe7b722673`, `night/replay-integration`;
  tracked diff empty, sole status entry the authorized untracked validation root.
- No `bm`, Cargo or rustc process. Attempt-2 tmux session exited; original `0`
  remained. `/home/bm/.blockmachine` remained absent.
- Disk available **962,883,780,608 bytes**; memory available
  **30,326,636,544 bytes**.
- First evidence receipt verified, first overall marker still 101. First TMPDIR
  retained its 28 entries; second TMPDIR retained 28 entries. All remnants were
  preserved without reopening, repair or deletion.

## Acceptance boundary

The corrected finite Linux validation sequence passes. This remains
manifest-qualified genesis/storage integration evidence, not whole-Bank parity,
consensus/root-choice or oracle acceptance. Fixtures choose the roots; native
BankForks applies their paths and publication barriers. No mainnet run, full
suite/soak, snapshot/epoch, throughput/RSS or clean-restart acceptance is implied.
The trusted raw provider and read-only frozen-pin contracts retain the first
report's documented scope. No default checkout runtime source, package/service,
secret, STATUS/CHANGELOG or commit operation was performed.
