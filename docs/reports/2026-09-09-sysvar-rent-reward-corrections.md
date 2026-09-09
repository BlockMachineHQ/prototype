# Sysvar, Rent and Reward Corrections

## Identity and Scope

Operator-approved continuation on 2026-09-09 in the isolated worktrees. No host,
running executable, store reuse or original-worktree edits occurred.

- bm base: `31ed49df67287d258f2e2f32951123c68014876b`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested diff and has the base above as its parent.
- Agave base: `1eec90b0590d7d995d1dd32e99e1a87238d1b645`.
- Published Agave: `2299355959d9804610ba5c41dd0368660acee4bf`, branch
  `bm-4.2.1-runtime-exports`, still based on upstream v4.2.1.

## Shared Native Helpers

The public runtime sysvar_updates module owns field inheritance, rent funding,
rent-threshold deprecation, and ordered activation planning. Native Bank and
RentCollector delegate to the same helpers used by bm. Inheritance keeps only
lamports/rent_epoch, with absent-account (1, INITIAL_RENT_EPOCH). Rent funding
retains max(current balance, minimum balance, 1), without changing other fields.
Deprecation keeps native floating-point multiplication/cast and burn reset.

The activation plan is selected from newly activating features and actual old
rent: deprecation, 6333, 5080, 2575, 1322, 696, then safeguard 6960. Both callers
install/store every emitted value, not merely the last. Native storage and atomic
capitalization arithmetic are unchanged. Planning introduces a bounded Vec of at
most seven values; allocation behavior is not claimed identical to the old inline
sequence. No new Bank-like abstraction, packages or test-only production API.

## bm Corrections

Clock, SlotHashes, SlotHistory and RecentBlockhashes no longer retain snapshot
account templates. Their rewritten fields come from the current active view.
Typed sysvars use the public SDK constructor; existing byte-oriented serialization
paths keep their padding. Owner/executable are reset as native construction
requires, not inherited wholesale. Missing fields and backing errors remain
distinct. Logical Clock/history/ring data remains cached per branch: this slice
does not establish native malformed-present or arbitrary replaced-data behavior.

A separate store_sysvar_account loads the current old balance, applies the
wrapping capitalization delta, then stages through existing account/hash capture.
Recurring sysvars, Rent, StakeHistory, LastRestartSlot and EpochRewards use this
path. Previous manual deltas on migrated writers are removed. Generic SVM writes,
commission/stake issuance, fees, incinerator burns and migration funding are not
given a second capitalization adjustment. Staging failure remains fail-closed,
not a rollback/retry guarantee.

Epoch preflight preserves the native ordered Rent plan based on old_context.rent.
The boundary stages each intermediate account immediately, so later writes see
its funding. The final context retains final rent, while the hash pipeline still
folds the original preimage and final account once. This fixes low final rent
discarding an earlier, higher funding minimum.

EpochRewards creation and distribution now account for sysvar balance changes
separately from stake issuance. Distribution updates the current sysvar data,
rather than reconstructing valid bytes from a retained plan. Missing/malformed
data follows native defaulting followed by active-state assertions; pool
overdistribution stays fatal. Feature-enabled close-out starts the account at
one lamport, retains current rent_epoch, then funds current rent, burning actual
excess through capitalization. Feature-off close-out and intermediate updates
retain excess. This does not burn unissued reward-pool dust or add a block-revenue
payout engine: native Tower creation/distribution use zero block credit/debit.

Fresh delayed-commission selection no longer requires the oldest map. Missing
maps and missing voters fall through to the actual current-boundary-epoch tier,
then live distribution state; malformed present vote accounts remain fatal.
Historical rates and current CCC destinations remain independent. Existing
active-plan restore already had the missing-map fallback and is not rewritten.

## Validation

Native commands ran in `/Users/aniket/Projects/BlockMachine/agave-4.2.1-runtime-exports`.
Each command below used this invocation-only environment, unchanged from earlier
native validation: RUSTFLAGS='', CFLAGS=-fno-lto, CXXFLAGS=-fno-lto,
AR=/opt/homebrew/opt/llvm/bin/llvm-ar, RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib.

```sh
cargo test --locked -p solana-runtime --features agave-unstable-api --test sysvar_updates
cargo test --locked -p solana-runtime --features agave-unstable-api --lib test_sysvar_updates
cargo test --locked -p solana-runtime --features agave-unstable-api --lib rent
cargo test --locked -p solana-runtime --features agave-unstable-api --lib sysvar
cargo test --locked -p solana-runtime --features agave-unstable-api --test sysvar_updates --test runtime_exports --test core_bpf_exports --test consensus_leaves --test hsf_exports
cargo check --locked -p solana-runtime --features agave-unstable-api --lib
```

Results: four new external tests (including all 128 gate subsets), three new
native cases, 46 tests selected by rent, 17 by sysvar, and 29 combined external
tests passed. Filtered selections overlap and are not additive. Normal library
check passed. Native Bank tests discriminate intermediate funding: a 15000 rent
rate must remain reflected in the account balance despite final 696/6960 rates.
Repeated same-bank writes/capitalization and float/absence/floor edges are tested.
Existing native self-dev feature unification applies during tests; the normal
library check and bm production dependency surface separately establish access.

bm focused validation included:

```sh
cargo test -p bm-replay --locked sysvar
cargo test -p bm-replay --locked features::tests
cargo test -p bm-replay --locked driver::tests
cargo test -p bm-replay --locked fees::tests
cargo test -p bm-parity --locked --test source_provenance
cargo test -p bm --locked integrated_boundary_replay_restart_is_deterministic
cargo test -p bm-replay reward --quiet
cargo clippy -p bm-replay -p bm-parity -p bm --all-targets --locked -- -D warnings
make gate
git diff --check
```

The completed full gate passed on its first invocation: formatting, locked
all-target check, warnings-denied Clippy, **781 top-level tests**, and locked
release build. Per-package totals: bm 51, bridge 30, carve 2, metrics 2, parity
59, RPC 10, replay 403, shred 96, snapshot 70 (54 unit +16 integration), store
43, stream 15. Eleven doc-test suites ran zero tests. Two child subprocess runs
each passed one test, already represented by their parent test; they are excluded
from 781. Expected panic-path output and the existing proc-macro-error2 future
warning were nonfatal. This count is taken from this run, not historical totals.

New production-path coverage includes all four recurring fields, absent/zero
funding, rent increase/decrease across banks, sequential rent peak funding,
wrapping capitalization, net lattice writes, close-out feature/rent/balance
matrices, zero-reward and intermediate partitions, intervening funding, malformed
sysvars, optional historical maps, skipped epochs, retained siblings, and actual
clean checkpoint/reopen with nonzero unpaid stake rewards and no second CCC
payout. One fixture mints 11, consumes 17 in unminted failed rewards, and burns
1000 of actual EpochRewards excess despite a 972 pool remainder, distinguishing
the accounting domains. Old real-ELF boundary/restart coverage remains.

Development failures resolved: native fixture sysvar ID import and formatting;
bm signature/trait and borrow updates; one uncached block2 dependency; two new
reward fixture expectations; a newly unused plan total_points field retained in
debug logging. The known ELF fixture alignment assumption was corrected with an
explicit test-only aligned declaration, preserving ELF bytes and production
loading. Native stable-rustfmt nightly-option warnings remain limitations, not
repository configuration changes. Source review found no introduced defects and
did not independently rerun the gate.

## Dependency and Remaining Gates

All 75 Agave selections move coherently to the new SHA. The Cargo.lock diff is
source-revision substitutions only: no packages, versions, checksum or dependency
edge changes. Current selected source hashes are updated truthfully; historical
source identities remain separate. No persistence schema changes.

This closes the named field/capitalization, ordered-rent, reward close-out and
missing-history defects locally. It does not establish complete epoch or
malformed-sysvar parity, dynamic fee-governor support, migration-environment
differential proof, STRAND/restart incident attribution, dead-bank repair,
snapshot reuse verification, bootstrap cancellation/retry safety, useful-code
retention, transaction scheduling or sustained live acceptance. A1 was neither
inspected nor modified.
