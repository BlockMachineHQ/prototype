# Fee Admission, Migration Environment and Rejection Repair

## Identity

Operator-approved continuation on 2026-09-09 in isolated bm and owned Agave
worktrees. No hosts, running executables, store reuse or original-worktree changes.

- bm base: `09b655d320e344d490bb8ce6bc7cf70e04df64eb`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested diff and has the base above as its parent.
- Agave base: `2299355959d9804610ba5c41dd0368660acee4bf`.
- Published Agave: `39bf2ac4a75417d6b72f68a732765ce090c1787c`, branch
  `bm-4.2.1-runtime-exports`. Its sole change is a native Bank migration test;
  production code is unchanged.

## Supported Fee Admission

ManifestSeed::validate_supported_fees requires current lamports_per_signature
5000, target_lamports_per_signature 5000 and target_signatures_per_slot zero.
The parser and start of init_replay call it, including directly constructed
manifests and clean-checkpoint initialization. Errors identify all three inputs.
The old dynamic-governor warning is no longer an admission bypass.

The locked SDK solana-fee-calculator 3.2.2 derives a new governor per native child.
Nonzero target-signature governors change fees; even adjustment-disabled governors
adopt the target fee, not the previous current fee. Serialized min/max do not make
a dynamic governor static. Native ordinary transaction fees use FeeStructure,
whereas registered blockhash/nonce-environment fees use the governor; comments
now distinguish them. Serialized min/max/burn fields are not unnecessarily gated.

This deliberately refuses native-valid inputs outside bm's supported static
regime. It is not a dynamic-fee implementation or evidence that operational
snapshots satisfy the restriction. No live snapshot was inspected. Direct public
driver constructors do not carry governor fields and depend on caller admission;
production initialization validates the manifest before proceeding. No checkpoint
schema or governor-state migration was added.

## Migration Ordering and Native Comparison

advance_epoch no longer installs the post-activation environment prematurely.
prepare_slot retains inherited current/preparation through feature migrations
and epoch reward initialization, then installs the new current before transaction
execution. Builtin processor entries are installed alongside their activation
accounts before that builtin's migration. Deployment selects the public
program_runtime_environment_for_epoch(actual_child_epoch); merging uses the
processor's inherited current environment, matching native's separate roles.

Both repositories exercise the same 2024-byte noop_aligned.so:
SHA-256 `1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802`.
Native's test dispatches via Bank::new_from_parent and actual feature activation;
bm's test uses production boundary execution. The ten-case matrix crosses parent
V0 allowed/disabled with missing, stale, future, matching-disabled and matching-
allowed prediction environments. Missing/wrong-epoch predictions use inherited
current; matching predictions control migration even when they differ from actual
post-activation features. A bm control reproduces old early-install behavior and
its changed acceptance outcomes.

Assertions compare success/rejection, Program/ProgramData/buffer contents,
capitalization, environment and deployment/effective cache slots. Successful
migration's native-observed capitalization delta is -13,780,800 lamports;
rejection leaves migration accounts/capitalization unchanged. Tests also cover
next-child execution for the accepting re-enable case, exact-parent/sibling
isolation and a staging-budget failure that remains fatal with branch restoration.

This is independent native Bank-dispatched loader-v2-to-v3 evidence for the named
matrix, not whole-bank hash parity, every builtin/stake migration variant, or all
private-cache prediction lifetime histories. The injected failure is retained
staging pressure, not disk I/O. The core environment selector is already public;
no new production export was needed.

## Never-Frozen Rejection Repair

FrozenBanks now retains mandatory RejectedCandidate records keyed by actual slot
and window version tag, holding validated CompletedSlotVersion, protocol rejection
class and optional real computed hash. Hashless failures remain hashless; no dummy
BankIdentity, HSF bank or successful oracle record is created. Only protocol
validation/execution failures and OverCost record this state after driver cleanup.
Eviction, missing-parent deferral and shared infrastructure faults do not become
fabricated protocol deaths.

Rejected slots join repair publication even without a frozen loser. The existing
duplicate_repairs map remains the sole intent owner. Eligible accepted direct
duplicate-confirmation evidence or actual locally confirmed frozen identity drives
the expected bank hash. Local winner precedence and distinct-direct-crossing fatal
remain. Rejection reconciles immediately, and later polling handles evidence that
arrives afterward. The exact failed version is consumed/fenced while shared prefix
data needed by valid siblings remains available.

Completion/partial payload or a claimed Merkle hash cannot satisfy repair. Actual
matching SVM freeze clears intent; wrong replacements use existing dump behavior.
Repeated failures under one expected hash/root preserve the window generation.
Tombstones remain after success until root retirement, suppressing rediscovery
independently of ObserverForks' evictable history.

The authoritative rejection ledger is capped at 8192 records and charges 1024
retained Registry bytes per record (maximum 8 MiB), covering fixed metadata/map
and associated intent ownership. Identical repeats do not recharge. Mandatory
capacity/reservation failure is terminal, never silent eviction; root retirement
at or below the applied root releases records/charges and related intents. Existing
128 active wire-target cap and generation/queued-response fences are unchanged.

Production-path saturation fills exactly 8192 records, then replays a malformed
candidate. The exact capacity fatal occurs after rollback, with all prior records,
accounts, checkpoint/status state and publication pins unchanged. Other tests use
real vote/SVM/UDP fixtures for confirmation-before/after-rejection, repeated/wrong
replacement, Merkle claims, matching local siblings, observer-history replacement,
direct-conflict fatal, and root release. Existing shared-prefix and queue-generation
tests remain. The forced-OverCost complete lifecycle is not separately reproduced:
existing driver tests set a private flag, reset during normal preparation; no new
production test hook or artificially large transaction workload was added.

This does not implement native ancestor sampling/events/services, popular-pruned
recovery, required dead-slot evidence headroom, Blockstore purge/retry counters,
or the native pure transition extraction. The claim is repair after an ACCEPTED
eligible exact-hash confirmation. Missing/wrong-parent replacements remain pending
or fail through existing supervision. No new automatic store recovery mode.

## Validation

Scoped bm commands included:

```sh
cargo test -p bm-snapshot manifest::tests --locked
cargo test -p bm boundary_test:: --locked
cargo test --locked -p bm-replay migration_env -- --nocapture
cargo test --locked -p bm-replay --lib --quiet
cargo test --locked -p bm-replay duplicate_repair -- --nocapture
cargo test --locked -p bm-replay feed::tests
cargo test --locked -p bm-shred
cargo clippy --locked -p bm-replay --all-targets -- -D warnings
make gate
git diff --check
```

Fee parsing passed nine tests, including a 12-case matrix; binary boundary tests
passed four, including 12 unsupported startup/resume probes. Native migration:

```sh
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --features dev-context-only-utils --lib core_bpf_migration --quiet
```

All 50 native migration tests passed. This explicitly uses native test utilities;
bm production does not enable them. Final focused repair suite passed 11 tests,
and the production saturation test passed separately. Intermediate scoped totals
overlap and are not additive.

The exact integrated pin's full gate passed first run: formatting, locked
all-target check, warnings-denied Clippy, **792 top-level tests** including 412
replay, and locked release build. Two one-test child subprocess results are
excluded. Snapshot tests passed without retry. Five source-provenance tests
passed. Full log was captured locally at
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/gate-39bf2ac4-20260909.log`.

Development failures resolved: fee fixture formatting; migration fixture Rust
borrow/Debug/type errors and incomplete BankForks wiring; a 120-second native
fixture timeout from bank construction while holding BankForks' write lock;
an initially unqualified exact-test filter selecting no tests. Final runs passed.
Expected caught-panic output and the existing proc-macro-error2 warning remain
nonfatal. Source reviews found no introduced defects; reviewers did not rerun
the tests. The production saturation test was added after review identified that
helper-only capacity coverage was insufficient.

All 75 patch and locked source identities move to the published test revision.
There are no package versions, dependency-list or checksum changes. Current
Core-BPF source blob provenance is updated for the native test addition while
original attribution remains. Native production and persistence schemas are
unchanged. No at-tip speed, 48-hour acceptance, STRAND resolution, or historical
restart-incident closure is claimed.
