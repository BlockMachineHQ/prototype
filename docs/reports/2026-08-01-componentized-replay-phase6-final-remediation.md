# Componentized replay Phase 6 final deterministic remediation

**Date:** 2026-08-01  
**Scope:** local deterministic evidence only; exact-candidate host execution and
reopen remain required.

## Result

The final review blockers are remediated without closing Phase 6 or P0-10.
Identity spill exhaustion now fails fatal because the rejected arrival has no
bounded exact-version recovery authority. Replay uses a lean exact entry DTO, so
the ports-only dependency tree no longer includes `solana-entry`, program runtime,
or SVM. Oracle checkpoint naming is canonical across write and restore; a
reconciled mismatch remains terminal-scrapeable and preserves any additional
failure to durably poison/refuse persistence.

SIGINT/SIGTERM is installed before bootstrap. Snapshot fetch/extract/index work
observes the caller-owned shutdown token, and bootstrap plus phase 5 supervise
typed shred, repair, tip, selection, coordinator, vote-listener, and publisher
exits. Selected, acknowledgement, readiness, and repair/decode links distinguish
pressure from disconnect and expose their bounded-link outcomes.

The production-seam fixture inserts two valid fixed-FEC versions directly into a
real `ShredWindow`, drives exact-version selection with a real signed descendant
vote, executes through `ReplayCoordinator`, admits the checkpoint through the
real publisher, returns the exact acknowledgement, prunes/releases ownership,
clean-publishes, and reopens the selected `BlockRef` plus real oracle checkpoint.
Network receive, prefilter, and shred sigverify are intentionally outside that
fixture; their lifecycle and packet behavior retain focused tests.

## Local Gate

```text
cargo test --workspace --all-targets --locked
  328 passed, 0 failed

cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo check --workspace --all-targets --all-features --locked
cargo check -p bm-replay --no-default-features --features ports --locked
cargo fmt --all -- --check
git diff --check
  passed

cargo tree -p bm-replay --no-default-features --features ports --edges normal
  no solana-entry, solana-program-runtime, or solana-svm
```

## Disposition

The candidate is ready for a short isolated host execution/reconciliation and
clean-reopen run. Phase 6 and P0-10 remain open until that evidence exists. A
naturally occurring competing identity cannot be scheduled; the deterministic
production-seam fixture owns duplicate behavior while live counters must show
ordinary exact-candidate execution, acknowledgement, durability, and restart.
P0-2 remains open independently because raw descendant votes are execution-
unverified.
