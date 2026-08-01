# Componentized replay Phase 7B and 8B cutover

**Date:** 2026-08-01  
**Commit:** `4b1a3a3eb3aa48e2b137a92996805abe86c00918`

**Binary:** `6aea2ee7afa329ae1a12132faed0108d9d8f25d2e15b835a54875f98863a75a6`

**Scope:** deterministic completion plus a bounded exact-binary startup/reopen
smoke of main-owned epoch/oracle/persistence orchestration; live replay evidence
remains separate.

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

## Exact-host smoke

The exact Linux binary opened the isolated schema-10 root at bank `435527447`,
restored the manifest epoch/cache and oracle checkpoint, reached phase 9 under
Jito ingress plus repair, and clean-checkpointed on SIGINT with rc=0. The active
main-owned state reported two epoch contexts, 94,492,906 retained epoch bytes,
and the restored seed oracle state `computed=1`, `pending=1`, `reconciled=0`,
`matched=0`, `mismatched=0`. No fatal flag, bounded-link drop, unexpected
disconnect, dirty marker, or poison marker was observed.

The same binary then reopened the clean generation in 3.260 seconds, again
restored epoch and oracle state, reached phase 9, and clean-checkpointed rc=0.
Executed and durable frontiers remained equal at `435527447`; the final
`state.bin` was 105 bytes with no dirty or poison marker. No bm process remains
running.

The fixture was approximately one million slots behind the live edge and did not
complete a child. This is startup, main-owned composition, checkpoint pairing,
and clean-reopen evidence only. It does not prove child execution, oracle
reconciliation, epoch publication, a bank-hash match, catch-up, tip hold, or an
advanced durable restart.

## Disposition

Componentization Phases 7 and 8 are complete deterministically and their bounded
exact-binary lifecycle smoke passes. Phase 10 still owns deletion of the
compile-disabled coordinator/feed body and other transitional surfaces. Phase
6/P0-10, generated/restored live boundary evidence, and the final cold soak remain
open and are not advanced by this smoke.
