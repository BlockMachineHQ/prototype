# Verified Compiled Rediscovery

## Identity and Scope

Operator-approved local continuation on 2026-09-09. No hosts, store reuse,
running executables or original-worktree files were modified.

- bm base: `5ab7c22fc367ac067e29cb70e7bde6b735107190`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested integration and has the above base as its parent.
- Agave base: `39bf2ac4a75417d6b72f68a732765ce090c1787c`.
- Published Agave: `fb561e6d0bebee926f49593dd8c0fee9f392092c`, branch
  `bm-4.2.1-runtime-exports`.

Scope is reuse of already-charged compiled allocations after private cache/parent
seed loss. There is no strong global resident owner, mutable cross-sibling version
index, ancestor-bank scan, cap increase, unsafe reload or persisted compiled cache.

## Native Verification Boundary

TransactionProcessingConfig gains an optional borrowed ProgramLoadCache, default
None. Replenishment passes it through the existing AccountLoader, which includes
prior successful batch writes and overrides, rather than rereading bm storage.
The original public loader signature remains a disabled wrapper. Ordinary Bank
and banking-stage callers explicitly disable the hook; upcoming-environment
preparation also remains disabled.

After native structural account resolution and ELF-slice validation, the enabled
path computes domain-separated, length-framed SHA-256 over addresses, owners,
executable flags, returned modification slots, complete program/ProgramData data
(including authority/padding/trailing bytes), ProgramData presence, native account
size and deployment/effective slots. It excludes balances, rent_epoch and current
execution slot. Environment is checked separately by native pointer identity.
This is exact compiled-input fingerprinting under the hash-collision assumption,
not equality of every account field. Native liveness/account loading still applies.

Only successful verified ProgramCacheEntry::new issues VerifiedProgramReceipt,
whose identity and Weak entry fields are private. No public constructor certifies
an arbitrary entry. Recovery checks receipt identity, weak upgrade, Loaded, owner,
size, slots and environment. Mismatches/expiry fall back to normal verified loading;
invalid/closed/retracted/slice-failed inputs never reach lookup. Hits rejoin access
updates, timing submission, cooperative completion and native extraction, including
delayed visibility. Uses are still incremented by the normal cache paths. No fake
zero-duration compilation updates are added.

ProgramStatistics::merge_from ignores actual self-aliasing, needed because unloaded
entries share statistics with their retained compiled allocation. Distinct merges
retain native arithmetic. Native JIT removal/recompilation APIs remain shared-
reference operations; a receipt is code provenance, not a promise of immutable
JIT allocation size. Current bm paths do not use those operations to mutate a
retained executable after verification.

Default None avoids identity hashing/callback work and preserves native loader
reads, tombstones, errors and side effects. SVM explicitly depends on the existing
workspace SHA-256 implementation. Native dev-dependency defaults were adjusted so
the no-metrics suite actually compiles without leaked metrics features; no bm
production dev-context feature is enabled.

## Charged Discovery in bm

Discovery maps `(digest, native-entry-pointer)` to a weak RetainedCompiledProgram
and metadata charge. It owns no strong payload, environment, account or bank.
Retained wrappers may hold the native weak receipt. Registration requires exact
entry-pointer association after ordinary freeze selection and payload reservation;
on_load alone records weak provenance and never registers a raw uncharged entry.
Deployment/migration-only entries lacking receipts keep exact-parent behavior but
are not retrospectively certified from later account state.

ActiveReuse is outside branch-restoration state and spans the entire private
processor lifetime. Lookup upgrades the charged wrapper, checks receipt/environment,
reserves active/index metadata, and installs a strong wrapper lease before returning
the receipt. Native validates again. Freeze searches exact-parent and acquired
wrappers by actual entry pointer before reserving a new payload. A native Arc that
outlives its dead wrapper cannot resurrect its charge or become discoverable.

Normal restoration explicitly destroys the private processor before active leases.
Defensive driver Drop does the same for abandoned scopes, recovering poisoned outer
locks. Scoped workers/batch caches must have joined before that boundary. This is
verified for current internal callers; a future caller returning a raw native cache
or entry clone must not assume the type system carries bm's accounting lease.

Registry and combined active provenance/acquisition maps each cap at 512 records.
Headers and records reserve conservative 1024-byte allowances in both the existing
ProgramCacheMetadata owner/global runway and a shared local ceiling equal to that
metadata quota /32 (4 MiB at the ordinary 8 GiB retained limit). Sequential atomic
reservations roll back on later refusal; temporary conservative pressure is possible,
not over-admission. Refusals are optional cold misses. Stale weak registry records
remain charged until bounded pruning on lookup, registration or attempt creation.
Active records keep their allowance until processor teardown, including after native
eviction. Registry weakness alone cannot keep compiled payloads alive.

ARM64 static-layout checks measured ProgramCacheEntry 184 bytes, padded native Arc
allocation 200, wrapper Arc 72, composite reservation backing 80 and wrapper payload
charge backing 40. Known-static registry/active subtotals were 456/464 bytes, below
1024. Remaining slack is not a mechanical proof of BTree/allocator/native-index
overhead on every target, nor a complete transient compilation/RSS bound.

## Workload and Observability

The fixed 48-bank/two-thread workload retains a 32-bank ring and pairs identical
signed inputs. Sparse gap-10 controls retain the same eight-slot policy on their
own ancestry, with discovery disabled and independent compiled entries/statistics.
Clearing parent seeds alone is no longer considered a cold control.

| Pattern | Invocations | New loaded entries enabled/control | Private misses enabled/control | Shared wrapper/charge |
|---|---:|---:|---:|---:|
| Alternating | 24 | 1 / 24 | 1 / 24 | 23 |
| A/B/C rotation | 48 | 3 / 48 | 3 / 48 | 45 |
| Sparse gap 10 | 5 | 1 / 5 | 5 / 5 | 4 |

All account/capitalization/bank-hash comparisons pass. Sparse final hash is
`7LWiiHFeqJHuFYx5XMZe11P1RV4z1d1gpohML7xmd1rd`. The real 2024-byte ELF SHA-256
remains `1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802`.
Both sparse arms miss the initial private index; recovery avoids construction
after that miss. Benchmark loaded counts derive from pointer/acquisition identity,
not a claim that every cache miss means compilation.

Five measured sparse samples, summed timed bank intervals in ns:

| Sample | Enabled | Discovery-disabled |
|---|---:|---:|
| 1 | 15496290 | 15758625 |
| 2 | 15913707 | 15684209 |
| 3 | 15444211 | 15680542 |
| 4 | 14915209 | 14804709 |
| 5 | 15461330 | 15351416 |

One warmup preceded them. These tiny ARM64 no-op results do not establish meaningful
throughput improvement or x86 JIT savings. This enabled/disabled comparison lives
in one candidate source and does not depend on the earlier slice's unarchived
before-source timing claim. Native identity hashing and bounded registry scans/
mutexes add work that still needs realistic measurement.

A separate current-thread local-recorder test calls the native loader and observes
exact discovery counts: on_load 3, hit 1, miss 4, refused 2. Reuse and failed
verification do not emit verified-new notifications; disabled hooks emit nothing.
These are direct metric-contract checks, not raw per-arm SVM timing instrumentation
for the multithreaded benchmark.

## Validation

Native commands ran in the owned Agave clone, each with invocation-only
RUSTFLAGS='', CFLAGS=-fno-lto, CXXFLAGS=-fno-lto,
AR=/opt/homebrew/opt/llvm/bin/llvm-ar and RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib:

```sh
cargo test -p solana-svm -p solana-program-runtime --locked --quiet
cargo test -p solana-svm -p solana-program-runtime --locked --no-default-features --quiet
cargo check -p solana-runtime -p solana-core --lib --locked --quiet
cargo check -p solana-svm --all-targets --features shuttle-test --locked
cargo clippy -p solana-svm -p solana-program-runtime --all-targets --locked -- -D warnings
```

Results: 255 tests with metrics, 254 without metrics (one metrics-only test omitted),
normal callers and shuttle-target compilation passed. Shuttle randomized schedules
were not executed. Tests include actual SVM batches with prior writes, close/upgrade,
an explicit SlotHistory override plumbing fixture, verified receipt mismatches,
source/version/authority/environment barriers, expired receipts, tombstones,
delayed visibility and shared-stat unloaded recovery. The override uses a synthetic
program at a sysvar address; it is resolver-plumbing evidence, not a mainnet scenario.

bm commands included:

```sh
cargo test -p bm-replay --release --locked compiled_reuse -- --nocapture
cargo test -p bm-replay --release --locked rediscovered_payload_outlives_source_bank_until_private_teardown -- --nocapture
cargo test -p bm-replay --release --locked retained_compiled_cache_reuses_exact_parent_and_isolates_conflicting_upgrades -- --nocapture
cargo test -p bm-replay --release --locked compiled_cache_subquota_preserves_first_root_runway_and_hot_seed -- --nocapture
cargo test -p bm-parity --release --locked --test source_provenance
make gate
git diff --check
```

Six discovery tests, lifecycle/barrier fixtures, prior idle-policy and unchanged
40-bank durable-root-10 quota fixture pass. Lifetime coverage includes freezing,
freeze refusal, abort, overcost, panic, source-bank destruction after acquisition,
zero-lamport native AccountLoader rejection, never-retained/dead-wrapper misses,
count/subquota/global-runway saturation and refunds. The controlled race holds the
active-record mutex until lookup demonstrably upgrades the sole old wrapper, drops
the source, and confirms charge continuity before releasing admission. Poisoned
abandonment covers neither/each/both outer locks poisoned, skips normal restoration,
and verifies destructor success, expired weak references and refunds. The exact
instant of payload destruction versus refund remains source-ordered, not instrumented
with a native drop hook.

Final full gate passed first invocation after all follow-up tests: **802 top-level
tests**, including **422 replay**, formatting, all-target check, warnings-denied
Clippy and release build. Two child subprocess results are excluded. No retries
or test failures. Expected poison/panic-path output and the pre-existing
proc-macro-error2 future warning are nonfatal. Final log:
`/var/folders/6c/1j0k6p6x7nq5v9t4xvbr_n2h0000gn/T/opencode/gate-bm-fb561e6-final-layout-20260909-20260909T175114Z-5708.log`.

Development corrections: native mock-environment identity singleton in a test;
metrics feature leakage and metrics-only test gating; bm borrowed arguments,
private account-test setters and sanitation imports. Reviewers found no confirmed
correctness defects. Their coverage/accounting qualifications prompted the race,
poisoned-drop, metric and static-layout follow-ups; reviewers did not rerun gates.

All 75 bm patch/lock source identities select the published native SHA. No package
versions change; the sole non-source lock delta is SVM's edge to the already-locked
SHA-256 implementation. Selected-source provenance tracks native loader, processor,
Bank/config, statistics and manifest changes while retaining original origins.

## Remaining Work

Only already-charged wrappers can be rediscovered. Payloads refused retention,
deployment-only entries without a verified load receipt, expired owners and
restarted processes still cold-load. Older strong bank pins are not revocable,
and registry lookup cannot create quota room. Complete allocator/JIT lifetime
accounting, registry contention/digest cost, useful working-set admission and
real x86/live throughput remain unproved. Transaction-level scheduling, remaining
correctness/operational gaps and the at-tip/48-hour gates remain open. A1 was not
inspected or modified.
