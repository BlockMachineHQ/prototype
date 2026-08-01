# Componentized replay Phase 7B and 8B cutover

**Date:** 2026-08-01  
**Scope:** local deterministic completion of main-owned epoch/oracle/persistence
orchestration; live replay evidence remains separate.

## Result

The production path now uses the public `ReplayKernel` and main-owned resources.
Main validates and preflights the selected exact `BlockRef`, durably publishes a
required generated epoch artifact, atomically publishes and prunes the immutable
five-context catalog, installs shred leaders, resumes the same provenance-bound
prepared block, executes and logically applies it, synchronously reconciles
`bm-oracle`, composes replay/oracle/epoch/BlockRef checkpoint sections, admits the
complete store candidate, and only then returns `ReplayApplied`.

Prepared and applied handles carry kernel identity, generation, and exact parent
lineage. Wrong-kernel, stale, duplicate, non-forward, and wrong-parent inputs fail
before publication or acknowledgement. Any failure after epoch publication is
fatal; it cannot become a clean halt. Generated execution data is bound to one
canonical artifact identity over stakes, vote accounts, full leaders, and shred
leaders. Forward restore requires every paired checkpoint section.

Oracle mismatch remains terminal before checkpoint acceptance and acknowledgement,
preserving any additional poison/refusal failure. Replay, oracle, store, selection,
fork-choice, link, pool, duration, lag, and lifecycle metrics now have active
owners after the retired feed cutover. Epoch execution/catalog/artifact state is
bounded to Agave's rolling five-context window and covered across more than five
generated boundaries and eight clean restarts.

## Deterministic Evidence

- Public-kernel golden output passes widths 1, 2, and production.
- Exact Agave entry verification projection is active.
- An independent pinned boundary bank hash is asserted in addition to
  straight-through/restart equality.
- The production boundary fixture crosses seven generated boundaries with eight
  clean restarts and exact per-slot hashes.
- Artifact, catalog, shred-schedule, runtime-install, oracle mismatch, checkpoint
  admission, acknowledgement, stale-handle, and required-section failures are
  covered.
- Atomic catalog publish-and-prune preserves coherent old snapshots while every
  new snapshot is already bounded.

```text
cargo test --workspace --all-targets --locked
  355 passed, 0 failed

cargo check --workspace --all-targets --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo build --workspace --all-features --release --locked
cargo fmt --all -- --check
git diff --check
dashboard JSON parse
  passed
```

## Disposition

Componentization Phases 7 and 8 are complete deterministically. Phase 10 still
owns deletion of the compile-disabled coordinator/feed body and other transitional
surfaces. Phase 6/P0-10, generated/restored live boundary evidence, and the final
cold soak remain open and are not advanced by this local result.
