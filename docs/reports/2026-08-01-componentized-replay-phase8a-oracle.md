# Componentized replay Phase 8A oracle extraction

**Date:** 2026-08-01  
**Scope:** behavior-preserving crate extraction; main-owned Phase 8 orchestration
is not claimed.

## Result

New dependency-leaf `bm-oracle` owns exact-hash vote tallying, pending and
reconciled state, the explicit 8192-slot retention rule, statistics, typed vote
attestations/observations/mismatches, and canonical v1/v2 checkpoint restore.
`bm-epoch` retains only the shared strict 52% threshold helper; the obsolete shred
vote-tally re-export is deleted.

The current replay coordinator temporarily calls `bm-oracle` directly so this
subphase changes no production ordering. Typed mismatch and checkpoint errors are
preserved through coordinator/main classification. Retroactive mismatch still
advances retention in predecessor order, emits the terminal mismatch metric,
invokes poison/refusal exactly once, and prevents checkpoint acceptance and exact
acknowledgement. Main-owned observation, checkpoint composition, metrics, and
coordinator ownership remain Phase 8B.

## Local Gate

```text
cargo test --workspace --all-targets --locked
  341 passed, 0 failed

cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo fmt --all -- --check
git diff --check
  passed

cargo test -p bm-oracle --locked
  16 passed, 0 failed

cargo check -p bm-replay --no-default-features --features ports --locked
  passed
```

The focused oracle metadata test walks the resolved production graph and excludes
replay, store, SVM, and shred implementations. Canonical predecessor bytes,
legacy zero-stake fingerprint restore, adjacent-epoch pending state, strict
threshold behavior, explicit age-outs, and retroactive mismatch ordering are
deterministically pinned.
