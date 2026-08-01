# Componentized replay Phase 7A epoch-domain extraction

**Date:** 2026-08-01  
**Scope:** behavior-preserving domain extraction; Phase 7 production cutover is
not claimed.

## Result

`bm-epoch` now owns the live stake/vote cache, activation and VAT calculations,
pure ordered reward calculation, full and identity-only leader derivation, and the
canonical generated-artifact repository. The move preserves predecessor checkpoint
and artifact bytes and keeps replay/main forwarding adapters so production ordering
does not change in this subphase. `EpochSource`, account effect application,
catalog/sigverify publication, and two-step boundary preflight remain for Phase 7B.

The focused crate remains a dependency leaf: no other bm crate, `solana-ledger`,
or `solana-svm`. Deterministic tests pin nonzero voter/staker reward ordering and
partition inputs, predecessor `replay_stakes_v1` and `epoch_artifacts_v1` bytes,
and artifact publication failures before/after write, file sync, rename, and
directory sync, including cleanup, reopen, and idempotent repair.

## Local Gate

```text
cargo test --workspace --all-targets --locked
  340 passed, 0 failed

cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo fmt --all -- --check
git diff --check
  passed

cargo tree -p bm-epoch --edges normal
  no bm crate, solana-ledger, or solana-svm
```

The integrated N-to-N+1-to-restart-to-N+2 fixture remains exact. Host validation
for this extraction is limited to startup/reopen wiring because the available
schema-10 fixture is stale; the full Phase 7 boundary gate remains deterministic
until Phase 7B and a suitable live boundary run.
