# First Runtime Export/Import Slice

## Identity and Scope

Date: 2026-09-09. Operator-approved local execution of the paired runtime-imports
plan. No host, running executable, store, or original-worktree edits occurred.

- bm base: `eb3e388aa6592214539bed7e53d62606bc53e094`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report owns
  the tested import diff. Its parent is the baseline above.
- Agave base: `3e516432e5d4029c16ee88c59a9bda02e997cb5a` (v4.2.1 plus recovery export).
- Published Agave: `1d43ffdf9c34c4dc9e75767c413c743d059a8810`, branch
  `bm-4.2.1-runtime-exports`.
- Local directories: `/Users/aniket/Projects/BlockMachine/prototype-v0.1-agave-runtime-imports`
  and `/Users/aniket/Projects/BlockMachine/agave-4.2.1-runtime-exports`.

The fork changes 15 visibility declarations, no algorithm bodies or constants,
and adds four external-consumer tests. Native Agave callers still use those same
functions. bm replaces timestamp and slot-parameter copies with imports, keeping
snapshot baseline/validation and piecewise year-duration adapters. Existing
consumer tests remain. No behavioral correction or performance change is claimed.

## Dependency and Provenance

All 75 Agave patch revisions and locked source identities move together to the
published export SHA. The sole additional lock dependency edge is
`bm-replay -> solana-runtime`; no package additions/removals, version changes or
checksum changes occur. The production dependency uses `agave-unstable-api`,
without runtime dev-context features. Original vendoring origins/blob identities
remain explicit; source checks now obtain the selected checkout from locked
Cargo metadata and verify its source identity and HEAD.

## bm Validation

Commands ran in the isolated bm worktree:

```sh
/usr/bin/time -l make gate
cargo test -p bm-replay --release --locked timestamp::
cargo test -p bm-replay --release --locked slot_params::
cargo test -p bm-replay --release --locked sysvars::
cargo test -p bm-parity --release --locked --test source_provenance
cargo tree --locked --offline -p bm-replay -e features -i solana-runtime
make gate
git diff --check
```

The baseline gate passed in 434.33 s, 712 top-level tests including 372 replay.
The initial 120 s invocation timed out during native compilation; the complete
retry passed. Narrow integrated tests passed 4 timestamp, 10 slot-parameter,
5 sysvar and 3 provenance tests. Integrated full gate passed formatting,
all-target locked check, Clippy with warnings denied, 712 release tests including
372 replay, and release build. Expected panic-handling subprocess output is not
a failing test. The existing proc-macro-error2 future-incompatibility warning
remains. Feature inspection confirmed the selected fork without production
runtime dev-context features.

The first offline provenance metadata query requested uncached Android-specific
dependencies. Filtering metadata to rustc's host platform fixed this without
changing versions or downloading unrelated target packages. Independent source
review found no defects in the import/adapters or provenance change; that review
did not independently rerun the gate.

## Agave Validation

Commands ran in the owned clone with toolchain `1.96.1-aarch64-apple-darwin`,
selected by its existing rust-toolchain.toml. Initial native builds failed on
ThinLTO/archive-tool and LLVM bitcode-version incompatibilities. The following
invocation-only overrides resolved the local native tool mismatch; no repository
configuration or lockfile changed:

```sh
RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --no-default-features --features agave-unstable-api --test runtime_exports
RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --lib --no-default-features --features agave-unstable-api stake_weighted_timestamp::tests
RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --lib --no-default-features --features agave-unstable-api slot_params::tests
RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check --locked -p solana-runtime --lib --no-default-features --features agave-unstable-api
```

Results: four external tests, five upstream timestamp tests, one upstream slot
test, and normal-feature library check passed. Agave's existing runtime
self-dev-dependency unifies dev-context features during tests; the separate
normal library check and bm production integration establish production access
without relying on that test feature. Narrow rustfmt and diff checks passed;
stable rustfmt warned about ignored pre-existing nightly-only options.

## Limits and Next Slice

This is the first Phase 1 slice, not the complete plan. Reward/stake/consensus
exports, correctness fixes, cache/scheduler changes and independent/live gates
remain open. No speedup, historical incident resolution, clean-store reuse
compatibility, or 48-hour acceptance is inferred. A1's operator-recorded existing
run remains protected and was not inspected or modified in this session.
