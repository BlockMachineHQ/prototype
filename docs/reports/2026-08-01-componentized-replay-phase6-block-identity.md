# Componentized replay Phase 6 and block identity

> **CORRECTION (2026-08-01, final local review remediation):** A targeted review
> found disconnected-lineage harvest loss, fresher-snapshot spool retention,
> rejected multi-FEC retransmission retention, unbounded directed-repair work,
> mixed replay/SVM publication, epoch processor-cache loss, unbounded cache/restore
> metadata, malformed delta-location acceptance, and required-service observability
> gaps. Those paths now have deterministic regressions; the workspace gate passes
> 312 tests and strict lint/check gates. The focused `bm-replay[ports]` tree is not
> lightweight after Phase 6 because exact Agave `Entry` pulls transitive runtime
> support; that target remains open. Phase 6/P0-10 still await live evidence, and
> raw descendant harvest keeps P0-2 open.
>
> **CORRECTION (2026-08-01):** The initial report overclaimed Phase 6/P0-10
> closure. Follow-up review found committed-parent identity, gossip authority,
> fixed-FEC/version admission, byte ownership, pressure recovery, alternate-limit,
> recovery retry, and version-directed repair gaps. The current worktree contains
> remediation. A final review then found rejected-alternate retention, append-only
> spill growth, and permanent permit oversize being retried as pressure; those are
> also remediated and renewed local gates pass. Phase 6 and P0-10 remain open pending
> review. P0-2 remains open because raw descendant harvest is execution-unverified.

**Date:** 2026-08-01  
**Scope:** local deterministic candidate evidence; no host soak, live duplicate-
version claim, or promotion-gate advance.

## Candidate

The remediated candidate carries Tower's last-data-shred Merkle root through the
snapshot/restart seed, fixed-FEC reconstruction, one-writer selection, replay,
checkpoint acceptance, exact acknowledgement, and pruning. The coordinator owns
the current committed `BlockRef` and rejects either parent-slot or parent-ID
divergence before invoking the kernel. New checkpoints encode both slot and ID;
legacy 32-byte ID sections are accepted only with a matching durable slot.

Verified gossip votes are sanitized, signature/authority checked, bounded, and
deferred. Their bank hash is not treated as a Tower BlockId, so they never latch
the first complete duplicate. Raw descendant-block harvest remains the catch-up
weight source; attribution follows the containing block's exact ancestry, but the
transactions are execution-unverified and do not close P0-2.

Identity admission requires the cluster shred version and pinned Agave fixed
32-data/32-coding FEC alignment/configuration. Agave's 11 alternate BlockIds are
bounded per slot in addition to the primary. RAM pressure spills identity payloads
to recoverable overflow storage instead of dropping a shred and wedging completion.
Once a terminal identity exceeds the cap, its unshared data/coding/FEC path is
removed and accounted; a bounded rejection cache prevents immediate re-retention.
Spill extents coalesce and are reused after rejection/prune, `spilled_bytes` counts
live payloads, and the file cannot extend beyond `--identity-spill-bytes`. Configured
cap pressure is retryable; spill I/O failure sets the process fatal path. Recovery
publishes only after validation/storage succeeds and remains retryable after an
error.

Known incomplete versions produce pinned Agave `WindowIndexForBlockId` requests
with the expected block ID and FEC root. Responses must match slot, index, FEC
root, shred version, and leader signature before identity insertion. Unknown-slot
discovery continues to use standard repair.

Each selected/harvested block reserves a real byte permit before lease allocation.
The charge includes retained data and coding payloads, payload copies, a bounded
decoded/deep-copy envelope, container headers, and Arc allocation. The permit
crosses replay and is released only by the exact acknowledgement or abandonment;
used/limit/pressure plus identity resident/spill bytes are metrics. A single block
whose charge exceeds the total transfer budget returns typed `RetainedBudget` and
terminates selection instead of entering the pressure retry loop.

## Fixtures

- committed parent slot and BlockId mismatch rejection;
- block-ref checkpoint round-trip, durable-slot mismatch, and legacy decode;
- deterministic harvest order and stale/equal vote rejection;
- sole-version gossip remains non-authoritative and bounded;
- fixed-FEC, alignment, and shred-version rejection;
- spill-and-recover under identity RAM pressure;
- primary plus 11 alternates per slot, with the next BlockId rejected;
- many post-cap alternates leave resident/spill/FEC occupancy at the admitted bound;
- spill hard-limit refusal, root reclamation, and reuse of holes below live payloads;
- recovery publication failure followed by successful retry;
- exact BlockId/FEC-root repair variant and response validation;
- permit pressure, block-to-ack transfer, abandonment, and saturation/shutdown;
- permanent permit oversize exits selection with typed `RetainedBudget`;
- exact wrong/unexpected acknowledgement and immutable repair snapshots.
- disconnected descendant harvest followed by repaired ancestry relink;
- fresher-snapshot spool re-anchor before first selection;
- rejected multi-FEC precursor retransmission and bounded repair collection;
- atomic replay-state/executor child installation and epoch processor continuity;
- complete same-slot execution-config validation and typed missing SlotHashes;
- bounded read-cache recency metadata, delta-location geometry/alias rejection,
  compact free-space restore, and exact segment-file length;
- required selection/coordinator/vote-link supervision and active-path store metrics.

## Status

The initial 270-test transcript is superseded. The remediation gate is:

```text
cargo test --workspace --all-targets --locked
  312 passed, 0 failed

cargo clippy --workspace --all-targets --all-features -- -D warnings
  passed

cargo check -p bm-replay --no-default-features --features ports
cargo check -p bm-shred --all-targets
cargo check -p bm --all-targets
  passed

cargo tree -p bm-replay --no-default-features --features ports
  passes resolution; transitive runtime-weight dependency target remains open

cargo fmt --all -- --check
git diff --check
  passed
```

The production boundary/restart fixture passes with the explicit BlockRef section.
Backlog #11, Phase 6, and P0-10 remain open pending live evidence. P0-2 remains
explicitly open regardless.
