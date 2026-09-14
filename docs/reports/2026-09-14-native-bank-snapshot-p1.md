# Native Bank snapshot / pristine store P1 validation — 2026-09-14

## Result

**All 11 authorized validation steps passed; overall exit 0.** P1 ran the
manifest-qualified paired working source from **05:40:51 to 05:59:23 UTC**.
Final independent host/source/evidence inspection was **06:00:38 UTC**.

| Step / log stem | Start–end UTC | Result |
|---|---|---|
| `01-store-linux-prefetch` | 05:40:52–05:41:22 | 1 passed, 63 filtered out; Linux regression ran first |
| `02-store-clippy` | 05:41:22–05:41:52 | strict all-target store Clippy passed |
| `03-experiment-test` | 05:41:52–05:48:22 | 27 passed: 12 native + 2 registry + 13 snapshot |
| `04-experiment-clippy` | 05:48:22–05:49:52 | strict all-target experiment Clippy passed |
| `05-native-snapshot` | 05:49:52–05:55:22 | 10 passed, 808 filtered out |
| `06-native-deserialize` | 05:55:23–05:55:53 | 3 passed, 815 filtered out |
| `07-native-external` | 05:55:53–05:56:23 | 7 passed, 811 filtered out |
| `08-native-bank-forks` | 05:56:23–05:56:53 | 14 passed, 804 filtered out |
| `09-native-production-check` | 05:56:53–05:58:23 | production runtime library check passed |
| `10-native-production-clippy` | 05:58:23–05:58:53 | strict production runtime library Clippy passed |
| `11-native-pin-doc` | 05:58:53–05:59:23 | 2 compile-fail doctests passed |

Every step exited 0. These are **64 focused top-level test/doctest passes**,
excluding nested subprocess invocations, with no failed or ignored executed
tests. This is not a full workspace/core gate. End times include up to 30 seconds
of runner polling delay; cold build time is included in the step intervals.

The Linux pristine regression exercised isolated disabled and enabled budget
children (8 MiB index / 64 MiB account prefetch), actual account readback and
missing-sidecar refusal. The experiment snapshot log explicitly passes full disk
snapshot and incremental-merged selected-root tests, full and incremental
continuation through slot145, index/registry provenance rejection, latest-slot
equal-content rewrite and incremental tombstone handling, initialization-store
poisoning, early budget admission and constant-allocation scanner checks.

Native snapshot tests cover full/incremental same-input attachment, finite epoch
continuation, native-field/image mismatches, total-size and trailing-byte refusal
before initialization. Production deserialization tests cover under-limit,
over-limit and extra-data input. The frozen-pin doctests passed at
`runtime/src/bank.rs:827` and `:833`; the log's preceding empty filtered doctest
group is not a missing-test result.

## Authorization and preflight

The operator explicitly approved **“Run snapshot tests on P1”**: new isolated
paired dirty-source snapshots under the path below, SHA manifests, locked
snapshot/backend/root checks, Linux prefetch regression first, strict Clippy,
tmux, jobs2, disk-backed disposable fixtures, and stop on test/resource/identity
failure. No source correction/retry was required or performed.

Before host commands, reread current `STATUS.md`, `CLAUDE.md`,
`docs/development/hosts.md`, and both active machine summaries. Independent P1
preflight at 05:38:15 UTC verified `bm-eu-p1`, user `bm`, Linux
`6.12.107+deb13-amd64`, no BM/Cargo/rustc process, tmux `0` only, and absent
`/home/bm/.blockmachine`. Default checkout was still
`521cdab59011d77f48fa49062e3ee1fe7b722673`, branch `night/replay-integration`,
with only earlier authorized `boundary-validation-20260913/` untracked.

The parent `/home/bm/prototype` existed and the new target was absent. Before
creation, repeated identity/process/default-data checks passed, disk available
was **962,807,750,656 bytes**, memory available **30,293,090,304 bytes**, no swap.

No default checkout source change, mainnet run, full-core build, package/service
installation, administration, secret access, nondefault network endpoint, git
commit/push, STATUS or CHANGELOG edit occurred. Network use was SSH/SCP and normal
Cargo dependency access. Earlier validation evidence and fixture stores stayed
in their separate directory; no old target cache or test store was reused.

## Exact source identity and packaging

Remote root (`R` below):

```text
/home/bm/prototype/snapshot-validation-20260914
```

| Source directory under R | Local base commit | Local branch | Files |
|---|---|---|---:|
| `prototype-storage-uring` | `64731171fa615777ec7bace273a0477c2c78f19f` | `bm-agave-boundary` | 176 |
| `agave-storage-boundary` | `63bca54a15bd12de505a11aa6f0f5258356db537` | `bm-4.2.1-storage-boundary` | 1,827 |

These commits identify bases, not the dirty tested source. The two explicit
filename/SHA-256 manifests identify the **actual working bytes of all 2,003
transferred source files**. Each entry is relative to `R`:

- `R/prototype-storage-uring.sha256`
- `R/agave-storage-boundary.sha256`

`R/source-identities.json` records base/branch/full worktree status. Native
packaging included all tracked working files and all four inspected new modules:

```text
accounts-db/src/external_backend.rs
runtime/src/bank/external_backend_tests.rs
runtime/src/bank/external_snapshot_tests.rs
runtime/src/serde_snapshot/external_snapshot.rs
```

BM packaging included tracked `bin/`, `lib/`, **`fanout/`**, workspace Cargo
files/configuration and all 11 nonignored experiment files, including
`src/provenance.rs`, `src/snapshot.rs`, `tests/snapshot.rs`, and
`tests/support/allocation.rs`. Including fanout preserved the workspace's member
and path-dependency manifest surface for the focused store command. Other BM
crates were not selected for compilation. The changed `lib/store/src/base.rs`
and `store.rs` were transferred as actual working bytes. BM documentation/ops,
`.git`, build targets, ignored local artifacts and private credentials were not
part of the source snapshots. No snapshot git repository was initialized;
informational build-script git metadata does not replace these source manifests.

The helper packaged bytes directly from an inspected allowlist, then rechecked
local files against the packaged bytes. Archive SHA was verified on P1 before
extraction. Every source entry was rehashed remotely before the first Cargo
command, before each later command and at completion; an independent final
remote check also passed. After log retrieval, both manifests passed against
the local working trees and both local base commits remained unchanged.

| Artifact under R | SHA-256 |
|---|---|
| `prototype-storage-uring.sha256` | `d098f8abe190f8d5c456db2bd3b1e8b11acab31e04d8e15f0c7fa3382a749a32` |
| `agave-storage-boundary.sha256` | `baec6f665700d33f7b1b3783ad95f836e85c8cbdd418af0aacc41c0c41c2c82b` |
| `paired-source.tar.gz` (6,556,051 bytes) | `4066b8ea2353b881c051ff0abd99d46c3ae6ec8bdd28e266b4e71e9a34e34741` |
| `source-identities.json` | `408ccdd224ff0b4ce3a0bd979a8e2fcc29b4a56534859b6a35b6baf224b9ce90` |
| `package-snapshot-p1.py` | `d52421e11dbad56c676a7b8e458c5cb521b1af7ff224d3a4751cbf5c948ab29a` |
| `snapshot-run-p1.py` | `b9d6c03c94886b48f096f1d133bd8415d17e03b2740dcf28d5aa3b4bd6405b1f` |

Selected file identities, also present in the full manifests:

```text
45ec5e6204b3e4e860d7b07ebe47a0d38dac6faaac97a49086b2261fd1e07cc3  prototype-storage-uring/lib/store/src/base.rs
9bcc175b8083b0607cd4dcd958a10ca4b9631c1c31b14aa6fc85d65ae448ce2a  prototype-storage-uring/lib/store/src/store.rs
900dba91f7da0a5b3b7c51501c0ca77944c4fc4bf09097859cb16c5997780556  prototype-storage-uring/Cargo.lock
9b16a79d1b9c97461e372d101d09d53de1ae3f6021010b825c0e753acc74f806  prototype-storage-uring/experiments/native-bank-store/Cargo.lock
6a25a4825f7757716cecdff88be8f4c9721b877b04ef5a9c7c5ccaba55bd3435  prototype-storage-uring/experiments/native-bank-store/src/provenance.rs
a0aaa9cb3488721400c01fde8b165576d5ab02ea03bc6548578ed1cdf13b5c26  prototype-storage-uring/experiments/native-bank-store/src/snapshot.rs
96d79946a6dd1c31ff7f57c2cd06cafdedc1242d107f067823dc8f7e9a6784cd  agave-storage-boundary/Cargo.lock
39eda9db0533ffaed103fce286815d5f3cf850f6abbd934e7e89fa5936491ba4  agave-storage-boundary/runtime/src/serde_snapshot/external_snapshot.rs
e5cff6c85838f406811e73934b3056aa682d779284a4b265cb3fd9fca5afc993  agave-storage-boundary/runtime/src/bank/external_snapshot_tests.rs
```

## Commands and environment

Local packaging ran `python3 .../opencode/package-snapshot-p1.py`. SCP transferred
the archive and the two helpers into verified-new `R`; remote extraction used
`tar -xzf R/paired-source.tar.gz -C R` after `sha256sum -c` accepted the archive.
Launch, with `R` expanded to its absolute path:

```sh
tmux new-session -d -s snapshot-validation-20260914 -c "$R" \
  'umask 077; ulimit -c 0; python3 -u snapshot-run-p1.py > validation.log 2>&1'
```

The runner set `CARGO_BUILD_JOBS=2`, prepended `/home/bm/.cargo/bin` to PATH,
created a fresh owned mode-0700 `TMPDIR=R/tmp` and verified ext4 disk backing.
Both core rlimits were zero. It removed inherited `RUSTFLAGS`,
`CARGO_ENCODED_RUSTFLAGS`, `RUSTDOCFLAGS`, `CARGO_BUILD_TARGET` and
`CARGO_TARGET_DIR`; no Linux lint suppression or macOS link flags were used.
Native's transferred `.cargo/config.toml` specifies `-Ctarget-cpu=x86-64-v2`.

Fresh, separate targets were verified absent at start: `R/target-store`,
`R/target-experiment`, `R/target-native`. Each command used its corresponding
`CARGO_TARGET_DIR`; later commands reused only that new target sequentially.
The independent workspace lockfiles were preserved. Standard Cargo caches were
available, but earlier validation build directories were not reused or modified.

Actual toolchains were logged from each working directory:

- BM store and experiment: default Rust/Cargo **1.98.1**, Clippy **0.1.98**,
  LLVM **22.1.8**, `x86_64-unknown-linux-gnu`.
- Native: transferred toolchain file's already-installed Rust/Cargo **1.96.1**,
  Clippy **0.1.96**, LLVM **22.1.2**, same target.

From `R/prototype-storage-uring`, target `R/target-store`, first:

```sh
cargo test --locked -p bm-store pristine_open_honors_linux_prefetch_budgets -- --test-threads=1
cargo clippy --locked -p bm-store --all-targets -- -D warnings
```

Then from `R/prototype-storage-uring/experiments/native-bank-store`, target
`R/target-experiment`:

```sh
cargo test --locked -- --test-threads=1
cargo clippy --locked --all-targets --no-deps -- -D warnings
```

Then from `R/agave-storage-boundary`, target `R/target-native`, in this order:

```sh
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank::external_snapshot_tests -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib snapshot_utils::tests::test_deserialize_snapshot_data_file -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank::external_backend_tests -- --test-threads=1
cargo test --locked -p solana-runtime --features agave-unstable-api,dev-context-only-utils --lib bank_forks::tests -- --test-threads=1
cargo check --locked -p solana-runtime --features agave-unstable-api --lib
cargo clippy --locked -p solana-runtime --features agave-unstable-api --lib --no-deps -- -D warnings
cargo test --locked -p solana-runtime --features agave-unstable-api --doc bank::FrozenExternalAccountPin -- --test-threads=1
```

Experiment Cargo emitted nonfatal notices for the unused crossbeam-epoch patch
and future-Rust incompatibility in dependency `proc-macro-error2 v2.0.1`.
BankForks fixture logs contain `No valid vote accounts found` messages followed
by passing test results. No diagnostic was suppressed and no dependency changed.

## Logs, markers, resources and handoff

Every executed step has `R/<stem>.log` and `R/<stem>.exit`. All 11 step markers
and `R/validation.exit` contain `0\n`, SHA-256
`9a271f2a916b0b6ee6cecb2426f0b3206ef074578be55d9bc94f6f3fe3ab86aa`.
`R/validation.log` ends in `VALIDATION_EXIT 0` after the final source verification.

Remote and retrieved local log/resource hashes matched:

```text
66e3b6a0fd2e1801e740b9419257f2b6448edc9aba9332983454f6bfc0d3b07e  01-store-linux-prefetch.log
65ebdb5f98a11331ff0d34127fdce3e0953a6e0a5e8f08febda36972d9939f70  02-store-clippy.log
3d312488922cfb426d66f6751a13c3ebbcd5db6b02e6c2e5764e014471353035  03-experiment-test.log
67a589ad5622a513fb2863c066d1f946bbb36f52fe802048e5e5417b1e2345c9  04-experiment-clippy.log
b670e0a804e01933c73a7059fc903c4eb6fc4fcddf71c5bf33da5b18985fb503  05-native-snapshot.log
9ffb416f2df8d967a751ce993ec9b2985109c98727648d8191581f784cce7b6d  06-native-deserialize.log
cb7e4e41d9b930ebbf8f4b4dd98f9bb87e401077c310f2ea1d06ff011b84d238  07-native-external.log
2e51415050528d6e87a2191e0fc6e2081ec6de4961d59d0677ae4de7d0699ca2  08-native-bank-forks.log
c0c4e6cab329b61f2dc9d000cbe200e63107b3d3670169e4760f4b431db86d12  09-native-production-check.log
e2aedecb31e8c9f39aedecb119764b06a9cdb04ad21b2061e41f79f335a898f3  10-native-production-clippy.log
ba7a2b63434ad21ba9a975970cf3a9258cbaafdebd1f5b383848bb5458f81246  11-native-pin-doc.log
733aeb9d0f4fb19fcff8952ae869973fa8e10655cfcb3d9f87f6dff37acfec96  validation.log
2c240f421cf90c0003a2aeb4bf2f1fae674d5725b3bae6c815065bbb84dc175f  resources.jsonl
```

Archive, source manifests, identity JSON, logs, exit markers and resource samples
are copied locally under:

```text
/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/snapshot-p1-20260914
```

Helpers are in that directory's parent locally and in `R` remotely. Evidence,
new build targets and disposable fixture remnants remain on P1.

The runner checked host, default revision/branch/tracked cleanliness, BM/data
absence and headroom before commands and every 30 seconds while commands ran.
Resource stop thresholds were available memory below **1 GiB** or disk below
**20 GiB**. Across 50 samples, minimum available memory was
**29,251,198,976 bytes**, minimum available disk **954,891,694,080 bytes**. No
resource, source or identity stop occurred. These are sampled host-availability
values, not RSS peaks or adapter allocation measurements.

Final independent inspection established:

- Default checkout unchanged at `521cdab59011d77f48fa49062e3ee1fe7b722673`,
  `night/replay-integration`, empty tracked diff. Its only status entries were
  the earlier `boundary-validation-20260913/` and new `snapshot-validation-20260914/`.
- No BM, Cargo or rustc process; validation tmux session exited; original tmux
  `0` remained. `/home/bm/.blockmachine` remained absent.
- Final disk available **954,891,558,912 bytes**, memory available
  **30,251,876,352 bytes**; no swap.
- New `R/tmp` retained 28 entries; remnants were preserved, not reopened/repaired
  or deleted. Earlier stores were not accessed. Earlier boundary source still
  matched its attempt-2 manifests, and its original evidence preservation receipt
  passed again.

## Acceptance limits

This supplies the requested finite Linux evidence for the latest snapshot seam,
pristine-store review fixes and prefetch configuration. The supported full slot3
and full3/incremental7 fixture paths include continuation through145; this is not
production archive acquisition/authentication or native snapshot storage-inventory
extraction. The separate bounded proof checks the distinct BM conversion against
an independent frozen AccountsDb source; test controls are live fixture Banks,
not independently reconstructed AccountsDb snapshot restores.

Roots remain fixture-selected. No whole-Bank parity, consensus/root-choice,
oracle, attached-Bank checkpoint/reopen, active partitioned-reward restore,
mainnet, throughput, 32-GB RSS or soak acceptance follows from these passes.
The documented early dirty-marking failure window is not converted into an
ordinary-open refusal guarantee by this test. Full-core RocksDB compilation was
outside this task. Runtime/manifests/dependencies and earlier reports were not
edited; this report is the only repository file authored for this validation.
