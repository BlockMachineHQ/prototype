# Reward and Stake Runtime Imports

## Paired Identity

Operator-approved continuation on 2026-09-09, using the isolated bm worktree and
owned Agave clone established in the first-slice report. No host work, store use,
running-executable replacement or original-worktree modification occurred.

- bm base: `bcb865696b0e5a0f23181408cc048428be731190`.
- bm branch: `v0.1-agave-runtime-imports`; the commit introducing this report
  owns the tested integration diff and has the above base as its parent.
- Agave base: `1d43ffdf9c34c4dc9e75767c413c743d059a8810`.
- Published Agave: `500035cd1f45f9ec7c29e5b962beae12563922f3`, branch
  `bm-4.2.1-runtime-exports`, still based on upstream v4.2.1.

## Changes and Behavioral Boundary

Agave exposes its existing Tower points entry, borrowed calculation environment,
delegated vote input, rent-adjustment predicate and stake dispatch. A named Tower
redemption facade invokes the same private multi-mode algorithm used by native
production. The original distribution rent-cap implementation is re-exported
without exposing the whole distribution service. Native algorithm bodies,
constants, commission policy and error semantics are unchanged. Alpenglow types
and internal calculated-points structures remain private.

bm replaces local reward/credit/commission-split arithmetic and rent/stake helpers
with imports. Fresh and active-restoration callers supply actual rewarded epoch,
point value, stake history, activation epoch, commission feature, rent-adjustment
feature and fixed-point feature. Existing Alpenglow initialization/transition
guards remain the supported-domain boundary; Tower is not an invented fallback.
Non-stake inputs explicitly yield zero points or no reward item. Only native
NoCreditsToRedeem maps to no item; other errors fail loudly.

The native Tower credit loop stops at `(Epoch::MAX, u64::MAX, u64::MAX)`. The
removed bm loop did not. The new fixture contains valid credits before and after
that marker and checks 500 points and observed credits 5, rather than the old
900 points and max observed credits. This is a bounded behavior correction, not
proof that the marker occurred in a historical bm incident or Alpenglow support.

CCC accumulation, current-account reload/crediting, incinerator accounting,
partition-plan Arc ownership, retained charges and checkpoint state remain bm
owned. No serialization schema change is required for borrowed calculation
inputs. Commission endpoint/residual tests now exercise actual native redemption
rather than retain a local test-only commission algorithm.

VAT filtering uses the existing public VoteAccounts API behind bm's map boundary.
This adds one O(N) shallow input-map clone; account payloads stay shared and the
new filtered map is unwrapped without another clone. Logging moves to Agave's
native implementation. No epoch throughput improvement is claimed for this change.

## Dependency Review

All 75 workspace patch revisions and 75 lockfile source entries move together.
There are no package additions, version/checksum changes or new dependency edges.
All 12 original source-manifest blobs remain unchanged; provenance verifies them
against the selected new dependency while preserving original source attribution.
The production runtime features are only `agave-unstable-api`.

## Local Validation

Commands ran in `/Users/aniket/Projects/BlockMachine/prototype-v0.1-agave-runtime-imports`:

```sh
cargo update -p solana-runtime
cargo fmt --all
cargo test -p bm-replay --lib rewards::tests --locked
cargo test -p bm-replay --lib stakes::tests --locked
cargo test -p bm-parity --test source_provenance --locked
cargo tree -p bm --locked -e normal,build -i solana-runtime -f '{p} features=[{f}]'
make gate
git diff --check
```

Results: 17 reward tests, 24 stake tests and 3 provenance tests passed. The full
gate passed formatting, all-target check, warnings-denied Clippy, 715 top-level
release tests including 375 replay tests, and release build. Existing CCC active
checkpoint/restore, precision, adjustment-only and saturation tests passed.

The first reward test compilation failed with two E0425 errors because the
driver still needed the adjustment predicate; adding its native re-export fixed
the missing import. No later gate failures occurred. The pre-existing
proc-macro-error2 future-incompatibility warning remains. Source review of the
fork and consumer found no defects; reviewers did not independently rerun tests.

## Agave Validation

Commands ran in `/Users/aniket/Projects/BlockMachine/agave-4.2.1-runtime-exports`
with the clone's existing native Rust toolchain. The invocation-only workaround
from the first slice avoids local native LTO/archive-tool incompatibility:

```sh
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --no-default-features --features agave-unstable-api --test runtime_exports
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --no-default-features --features agave-unstable-api --lib inflation_rewards::
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --no-default-features --features agave-unstable-api --lib stakes::tests::
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo test --locked -p solana-runtime --no-default-features --features agave-unstable-api --lib bank::partitioned_epoch_rewards::
env RUSTFLAGS='' CFLAGS=-fno-lto CXXFLAGS=-fno-lto AR=/opt/homebrew/opt/llvm/bin/llvm-ar RANLIB=/opt/homebrew/opt/llvm/bin/llvm-ranlib cargo check --locked -p solana-runtime --no-default-features --features agave-unstable-api --lib
```

Results: 10 external tests (four previous and six new), 24 reward tests, 17 stake
tests, 79 partitioned-reward tests, and normal-feature library check passed.
External fixtures cover rounding, credit rewind, zero denominators, feature
dispatch precision, real vote-state conversion, migration marker, rent caps,
intervening funding and zero-delegation behavior. Existing Agave self-dev feature
unification applies during tests; normal library check and bm production feature
inspection separately verify access without dev-context features.

## Remaining Work

This slice removes duplicate protocol implementation and fixes the identified
marker difference. It does not close STRAND, the historical restart incident,
snapshot authentication, gossip admission, other epoch/sysvar gaps, pressure
liveness, oracle coverage, sustained at-tip throughput or the 48-hour gate.
Consensus exports and structural extractions are next in the approved plan.
A1 remains protected; its current state was not live-verified in this session.
