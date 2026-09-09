# Shared Consensus and HSF Imports

## Identity and Decision

Operator-approved continuation on 2026-09-09 in the isolated bm worktree and
owned Agave clone. No host, store, original-worktree or running-executable work.

- bm base: `7d184765af46ce2dcc5bc044d8956f528f46524d`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested integration diff and has the above base as its parent.
- Agave base: `500035cd1f45f9ec7c29e5b962beae12563922f3`.
- Published Agave: `47e42d3d47ba25766ac04046246e62fab591553b`, branch
  `bm-4.2.1-runtime-exports`, still based on upstream v4.2.1.

Directly importing solana-core would not start services, but its unconditional
dependency graph includes RPC, turbine and full votor/service implementations.
The chosen extraction moves shared state into the existing solana-runtime crate.
This is a larger source relocation than a visibility patch, but avoids that
consumer dependency expansion and keeps one actual implementation.

## Shared Ownership

Runtime now owns HSF state, update/validity algorithms, TreeDiff, latest frozen
votes, unfrozen gossip parking, TowerVoteState and VoteStakeTracker. Core's old
paths reexport the same nominal types. Core retains its local ForkChoice trait
implementation, Bank/progress selection and Tower-dependent same-voted-fork
helper. Native Bank constructors and map-based add_votes/merge remain available
on runtime HSF; bm uses no Bank constructors or core services.

Native add_votes delegates to add_votes_with_stake_lookup. Epoch selection for
old and new votes, below-root filtering, duplicate-pubkey rejection, equal-slot
hash ordering, zero-stake updates and reverse update application remain in the
shared algorithm. Native missing map/account stake remains zero. Validity bodies
move unchanged into inherent methods; core's trait delegates explicitly without
recursion. Production ancestry access is exported, not private HSF state.

The five leaf bodies have only import relocation and public gossip insertion
changes. No gossip-producer contract, thresholds, vote conversion or serialized
layout changes are included. All 42 original HSF tests remain: 40 move with
runtime private state and two Tower-dependent tests stay in core. The Bank-tree
constructor test replaces VoteSimulator setup with the same explicit frozen
Bank topology. Core adds identity/adapter tests. Fourteen original leaf tests
move intact. Native dev-only tree construction/comparison uses an optional trees
dependency, with no normal runtime feature activation in bm.

## bm Integration

Six local implementation files, totaling 2,480 lines, are deleted. Historical
consumer module paths reexport runtime modules; only tower_selection remains a
local adapted implementation in that directory. Shadow and fixture vote calls
supply existing epoch tables through the lookup callback. Missing-new-epoch
deferral and max-slot/min-hash pubkey collapse remain outside HSF, unchanged.
Explicit Tower totals, exact-hash lookup, duplicate progress/ownership and
retention policies remain bm-owned. A regression now additionally verifies
deferred evidence is counted exactly once when its stake table arrives.

Nine grouped integration tests cover public leaf contracts and runtime type
identity, HSF cross-epoch lookup, missing stake, ties, filtered inputs,
duplicate-pubkey rejection, invalidation, rooting and TreeDiff behavior. They
are not copied protocol algorithms or independent whole-replayer evidence.

## Dependencies and Provenance

All 75 Agave patches and locked sources select the new SHA. No packages, versions
or checksums change. bm-parity promotes runtime to a normal workspace dependency
and removes unused direct log/trees edges. Its production runtime features do
not enable dev-context helpers; the pre-existing ledger-to-trees edge remains.
No solana-core, RPC, turbine or full votor dependency is introduced.

Source provenance now records shared runtime bodies and native reexports/adapters
separately, verifies current selected source hashes, and retains original Tower
attribution. Native core consensus and repair source hashes change for unused
ForkChoice import removal; adapted Tower calculation bodies remain checked.
Deleted implementation files are no longer included or compared as if reexports
were algorithm bodies. Native sharing is checked structurally in bm without a
core dependency and by actual type identity/native trait tests in Agave.

## Agave Validation

Commands ran in `/Users/aniket/Projects/BlockMachine/agave-4.2.1-runtime-exports`.
Each Cargo command used the invocation-only native-tool workaround established
in the first slice:

```sh
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --lib consensus:: -- --test-threads=2
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --features agave-unstable-api --test consensus_leaves --test hsf_exports --test runtime_exports
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-core --lib consensus:: -- --test-threads=2
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-core --lib repair::cluster_slot_state_verifier:: -- --test-threads=2
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-core --lib repair::repair_ -- --test-threads=2
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-core --lib -- replay_stage::tests::test_same_weight_select_lower_slot replay_stage::tests::test_duplicate_rollback_then_vote replay_stage::tests::test_unconfirmed_duplicate_slots_and_lockouts replay_stage::tests::test_gossip_vote_doesnt_affect_fork_choice replay_stage::tests::test_initialize_progress_and_fork_choice_with_duplicates --test-threads=2
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check --locked -p solana-core --lib --no-default-features --features agave-unstable-api
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check --locked -p solana-runtime --lib --no-default-features --features agave-unstable-api
```

Results: 54 runtime consensus, 18 external consumer, 80 core consensus, 60 slot
verifier, 43 repair, and 9 targeted replay tests passed: 264 total. The existing
ignored `test_duplicate_rollback_then_vote_on_other_duplicate_different_slot_locked_out`
was not overridden. Normal core/runtime library checks passed. Full core/replay
suites and frozen-ABI configuration were not run. Existing self-dev feature
unification applies to tests; normal-library and bm graph checks separately
establish production access.

Initial compilation required explicit moved log imports and the native SlotLeader
constructor argument. One new test expected the already-confirmed root to appear
among newly confirmed keys; the expectation was corrected. Two now-unused core
ForkChoice imports were removed. Final native checks emitted no compiler warnings.
Source review found no behavioral defects and compared 63 unchanged HSF method
bodies against the base after whitespace normalization.

Explicit-file rustfmt check used the installed formatter with edition 2024 and
skip_children=true. It passed, but could not enforce the repository's nightly-only
format_strings/imports_granularity/group_imports settings even with RUSTC_BOOTSTRAP=1.
No global formatting/configuration changes were made. Diff whitespace checks passed.

## bm Validation

Commands ran in `/Users/aniket/Projects/BlockMachine/prototype-v0.1-agave-runtime-imports`:

```sh
cargo test -p bm-parity --release --locked
cargo test -p bm-replay --release --locked shadow
cargo test -p bm-replay --release --locked repair
make gate
git diff --check
```

Parity passed 52 tests; shadow passed 28 and repair passed 3. Full gate passed
formatting, all-target check, warnings-denied Clippy, 710 release tests including
375 replay, and release build. The count is 715 minus 14 moved leaf unit tests
plus 9 grouped consumer tests. Upstream's native tests are not counted as bm
tests. Existing panic-path output and proc-macro-error2 future warning were nonfatal.

The initial parity invocation without --locked failed on four test-only TreeDiff
borrowing errors. After correction, a stale repair-reference source hash failed
provenance; comparing the actual import-only source change and recording the
current hash resolved it. Final gate passed on its first invocation. Independent
source review found no defects but did not independently rerun the gate.

## Remaining Scope

This closes duplicated HSF/leaf implementation ownership, not the incorrect or
incomplete producer/lifecycle contracts identified in the audit. Gossip admission,
pre-freeze dead-bank repair, full Tower/progress extraction, finalized historical
retention, Core-BPF/archive extraction, snapshot verification, epoch/sysvar fixes,
compiled-code retention and transaction scheduling remain pending. STRAND and
restart incident attribution, oracle coverage, pressure liveness, sustained speed
and 48-hour acceptance remain open. A1 was not inspected or modified.
