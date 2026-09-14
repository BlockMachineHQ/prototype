# Paired native Bank / bm-store P1 Linux validation — 2026-09-13

## Result

**Stopped at the first failure; overall exit 101.** The exact paired working
source passed the experiment's **14 tests**, experiment all-target Clippy,
native external-backend **7 tests**, native BankForks **14 tests**, and native
production library `cargo check`. Native production Clippy failed on
`clippy::collapsible_if` at `runtime/src/bank_forks.rs:499:9`. The focused
compile-fail doctest command was **not run**, respecting the authorized
stop-on-failure sequence. No source correction or retry was made.

Execution ran **16:57:31–17:14:02 UTC** on `bm-eu-p1`; final host inspection was
at **17:15:32 UTC**. All transferred source hashes matched before the first
command, before each subsequent command, and after the failure. Local working
bytes were also reverified against both manifests after evidence retrieval.

## Authorization and preflight

The operator explicitly answered **“Run paired P1 tests”** for transfer of exact
uncommitted paired source into the directory below, sequential locked native and
backend validation in tmux, jobs 2, disposable test stores, source/hash/log
evidence, and stop on failure, identity mismatch or inadequate headroom. The
operator personally terminated the old BM and removed its default data directory
before this task. This task independently checked the resulting state rather
than relying on earlier live-host descriptions in `STATUS.md`.

Read `STATUS.md`, `CLAUDE.md`, `docs/development/hosts.md` and both active machine
summaries before host work. SSH preflight verified:

- Host `bm-eu-p1`, user `bm`, Linux `6.12.107+deb13-amd64`.
- `/home/bm/prototype` clean at
  `521cdab59011d77f48fa49062e3ee1fe7b722673`, branch `night/replay-integration`.
- No `bm` process; `/home/bm/.blockmachine` absent.
- Existing tmux session `0` only, with bash and htop panes.
- Parent `/home/bm/prototype` existed; requested target directory was absent.
- Immediately before creation: disk available **971,120,922,624 bytes**;
  memory available **30,349,369,344 bytes**, no swap.

No A1/D1 operation, mainnet run, package/service operation, secret access,
dependency edit, git commit/push, or toolchain installation was performed.
Network use was SSH/SCP and normal Cargo dependency fetching. Initial non-login
SSH PATH did not contain Cargo; existing `/home/bm/.cargo/bin` resolved it.
Clang and protoc were already installed.

## Exact source and artifact locations

Remote root (called `R` below):

```text
/home/bm/prototype/boundary-validation-20260913
```

Paired source directories are `R/prototype-storage-uring` and
`R/agave-storage-boundary`, preserving the experiment's relative path dependencies.

| Source | Local base commit | Local branch | Transferred files |
|---|---|---|---:|
| BM | `64731171fa615777ec7bace273a0477c2c78f19f` | `bm-agave-boundary` | 153 |
| Agave | `63bca54a15bd12de505a11aa6f0f5258356db537` | `bm-4.2.1-storage-boundary` | 1,825 |

These commits are base identities, **not identities of the dirty tested source**.
`R/source-identities.json` records exact base/branch/status information. Native
packaging included tracked files' actual working bytes plus the two new files
`accounts-db/src/external_backend.rs` and
`runtime/src/bank/external_backend_tests.rs`. Native modified tracked files were
`accounts-db/src/{accounts.rs,lib.rs}` and `runtime/src/{bank.rs,bank_forks.rs}`.

BM packaging included tracked `lib/`, `bin/`, workspace Cargo files and applicable
workspace configuration, plus all seven nonignored experiment files. This
includes the uncommitted replay helper changes as bytes, although only bm-store
and the standalone experiment were built. BM documentation/ops and local build
artifacts were not needed. Neither source snapshot includes `.git` or `target`;
no private credentials were included. No git repository was initialized in the
snapshots; build-script git metadata is not authoritative source provenance.

**Explicit filename/SHA-256 manifests:** `R/prototype-storage-uring.sha256` and
`R/agave-storage-boundary.sha256`. Each line names a transferred file relative
to `R` and hashes its actual bytes. The archive and manifests remain on P1.

| Artifact under R | SHA-256 |
|---|---|
| `prototype-storage-uring.sha256` | `03a699e474532a9424523a11b76ea3d8bb96d80ad90a105de320f36da3c768a3` |
| `agave-storage-boundary.sha256` | `11602bfda23568ac05be7f270a44a0d71f96ed16fcda4c85d1843a16ed3d9a8e` |
| `paired-source.tar.gz` (6,498,912 bytes) | `1981ee6eeec2ee7b58239681213e36326c4314b85cd2939c1d9e7cc384b4cce2` |
| `source-identities.json` | `123707f56fba80d6d6adce21026c9bde8a2c0b3ca222426f05bc42ea6570e1ec` |
| `package-boundary-p1.py` | `0ed60fb283b590af3a0300f0d49bc74acadc82d59bbf2f1e52d46bf419661f6d` |
| `boundary-run-p1.py` | `42f8305a632baa941e361566ae80b8632fc09cd72de9c7155aa4a5e56101ba91` |

Selected dependency identities (also in the full manifests):

```text
6f7787480d6c8a60854e14cb2f7d07596589bc865e7e4fc07d6ae1329585a0fc  prototype-storage-uring/Cargo.toml
900dba91f7da0a5b3b7c51501c0ca77944c4fc4bf09097859cb16c5997780556  prototype-storage-uring/Cargo.lock
15e1aa297bd9e8569d18e5877bdf290a69a48bc313ccca46e2de1ce1a185d19a  prototype-storage-uring/experiments/native-bank-store/Cargo.toml
1bdcf8574771bcc4f494c9f1feb0a87ba04155e41c814513b224ac09448068a7  prototype-storage-uring/experiments/native-bank-store/Cargo.lock
c0ab2e67a59269afc185e0a5261b577b424fe4320fd8479e20bfe9b177a3fe95  agave-storage-boundary/Cargo.toml
96d79946a6dd1c31ff7f57c2cd06cafdedc1242d107f067823dc8f7e9a6784cd  agave-storage-boundary/Cargo.lock
37057cf934b6ce20f6b28f19fa0b7da8ca0fbd901f82249748799daf68734983  agave-storage-boundary/runtime/src/bank_forks.rs
```

Local evidence copy (archive, manifests, identity JSON, all logs, markers and
resource samples):

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/boundary-p1-20260913
```

The two helpers are in that directory's parent locally and in `R` remotely.
Packaging used `python3 .../opencode/package-boundary-p1.py`; SCP transferred
the archive and helpers to the verified absent target. Remote extraction used
`tar -xzf R/paired-source.tar.gz -C R` only after `sha256sum -c` accepted the
archive hash. The runner verified every manifest entry before any Cargo command.

## Execution contract and exact commands

Tmux launch (with `R` expanded to the absolute root above):

```sh
tmux new-session -d -s boundary-validation-20260913 -c "$R" \
  'umask 077; ulimit -c 0; python3 -u boundary-run-p1.py > validation.log 2>&1'
```

The runner set `CARGO_BUILD_JOBS=2`, prepended `/home/bm/.cargo/bin` to PATH,
created an owned mode-0700 **ext4 disk-backed** `TMPDIR=R/tmp`, and set both core
rlimits to zero. It removed inherited `RUSTFLAGS`, `CARGO_ENCODED_RUSTFLAGS`,
`RUSTDOCFLAGS`, `CARGO_BUILD_TARGET` and `CARGO_TARGET_DIR`. Native's transferred
`.cargo/config.toml` supplies `-Ctarget-cpu=x86-64-v2`; no macOS flags were used.

Experiment commands used fresh `CARGO_TARGET_DIR=R/target-experiment` and existing
default Rust/Cargo **1.98.1**, Clippy **0.1.98**, LLVM **22.1.8**. Native commands
used fresh `CARGO_TARGET_DIR=R/target-native` and the transferred
`rust-toolchain.toml`'s already-installed Rust/Cargo **1.96.1**, Clippy **0.1.96**,
LLVM **22.1.2**. The two lockfiles resolve different registry versions; targets
were deliberately separate, with native steps sequentially reusing only their
own target. Tests used one test thread.

From `R/prototype-storage-uring/experiments/native-bank-store`:

```sh
cargo test --locked -- --test-threads=1
cargo clippy --locked --all-targets --no-deps -- -D warnings
```

From `R/agave-storage-boundary`, in order:

```sh
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank::external_backend_tests -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank_forks::tests -- --test-threads=1
cargo check --locked -p solana-runtime --features agave-unstable-api --lib
cargo clippy --locked -p solana-runtime --features agave-unstable-api --lib --no-deps -- -D warnings
```

Scheduled next, **not executed** after Clippy failed:

```sh
cargo test --locked -p solana-runtime --features agave-unstable-api --doc bank::FrozenExternalAccountPin -- --test-threads=1
```

| Step / log stem | Start–end UTC | Result |
|---|---|---|
| `01-experiment-test` | 16:57:31–17:03:01 | exit 0; native fixtures 12 + registry 2 passed |
| `02-experiment-clippy` | 17:03:01–17:04:31 | exit 0 |
| `03-native-external` | 17:04:32–17:11:32 | exit 0; 7 passed, 801 filtered out |
| `04-native-bank-forks` | 17:11:32–17:12:02 | exit 0; 14 passed, 794 filtered out |
| `05-native-production-check` | 17:12:02–17:13:32 | exit 0 |
| `06-native-production-clippy` | 17:13:32–17:14:02 | exit 101 |

Runner end timestamps include up to 30 seconds of polling delay. No executed
test was ignored or failed. Experiment Cargo emitted a nonfatal future-Rust
compatibility notice for dependency `proc-macro-error2 v2.0.1`. BankForks fixture
logs contain `No valid vote accounts found` messages with successful test results.

Failure diagnostic:

```text
error: this `if` statement can be collapsed
   --> runtime/src/bank_forks.rs:499:9
499 |         if let Some(previous) = previous {
500 |             if target.slot() < previous.slot()
501 |                 || !banks.iter().any(|bank| Arc::ptr_eq(bank, previous))
...
note: `-D clippy::collapsible-if` implied by `-D warnings`
error: could not compile `solana-runtime` (lib) due to 1 previous error
```

This is a lint failure in the tested native working source, not a missing Linux
prerequisite. The supplied local production-check success does not establish
success under this native pinned Linux toolchain; this report records the actual
command and result without substituting a newer toolchain or suppressing the lint.

## Logs, markers and final state

Every executed step has `R/<stem>.log` and `R/<stem>.exit`. `R/validation.exit`
contains `101\n`; `R/validation.log` ends with `VALIDATION_EXIT 101`.
Log/resource SHA-256 values were checked against the retrieved local copies:

```text
e625e87e04a34b1d377856b42e4d428fb88c28b2a3a7bb73eff020bd2b8f4786  01-experiment-test.log
9afdfca59ea0a877651e98beec4f0ff00b148ca218bd08a40859ed50537108b6  02-experiment-clippy.log
095280736b279dda4e80af1f6c69d9fc748983701e689c15588acf23a7ce86cb  03-native-external.log
b79ca240cd9fe73f04e540dc9c2352cd85d73ec7bb460911f2e19a1aa97b021d  04-native-bank-forks.log
57c7eab65d803fb6edca1ac092327a1fd636ac0461e52e6aeeae2db2d84d3345  05-native-production-check.log
b8504ac24012188b457a3d721e3326dfc0023dbc0298160bf46e8741c2bf70bf  06-native-production-clippy.log
e9beb869e873448ac4502a559c93b764a1115e1676ed3bbb9be8a0a344253e5e  validation.log
544706d47e287bde3ab5bf216a80ef1673a60f14622b781eef75940742192b3f  resources.jsonl
39b8dc3fc8b44765c8e6f1adee04c5b465e555ab791cc42d0d9e810d5b64297c  validation.exit
```

Each passing step's `0\n` marker hashes to
`9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa`;
step 06's marker equals the overall marker hash above.

The runner checked host/revision/branch/tracked cleanliness, absence of BM/default
data, and headroom before each command and every 30 seconds while commands ran.
Resource stop thresholds were available memory below **1 GiB** or disk below
**20 GiB**. Across 41 recorded samples, minimum memory available was
**29,097,984,000 bytes** and minimum disk available **963,328,909,312 bytes**.
No resource or identity stop occurred. These samples measure host availability,
not adapter allocations or process RSS peaks.

Final independent inspection confirmed no `bm`, `cargo` or `rustc` process,
validation tmux session exited, and original session `0` remained. The default
checkout still had the same commit/branch and an empty tracked diff; its only
status entry was the authorized untracked `boundary-validation-20260913/`.
`/home/bm/.blockmachine` remained absent. Final disk available was
**963,328,749,568 bytes**, memory available **30,316,613,632 bytes**.
`R/tmp` retained 28 entries; temporary fixtures/abort-path remnants and all
evidence/build artifacts were preserved, not reopened, repaired or removed.

## Acceptance limits and handoff

This establishes the listed finite Linux storage/backend fixture results for the
manifest-qualified source. **The requested validation gate has not passed**:
native production Clippy requires a source correction, and Linux focused
compile-fail doctests remain unexecuted. A corrected source needs a newly
identified validation attempt; no corrective runtime/manifests/dependency edit
was part of this task. This report is the only repository file authored here;
`STATUS.md` and `CHANGELOG.md` were left to the parent/operator as requested.

The fixtures choose roots; native BankForks applies the selected paths and
publication barriers. Passing these tests is not whole-Bank protocol parity,
consensus/root-choice or oracle acceptance, production cutover, snapshot/epoch
coverage, clean restart/power-loss proof, throughput, RSS or soak acceptance.
The trusted raw provider boundary and read-only frozen pin have their documented
finite contracts; no adversarial raw-provider security claim is made.
