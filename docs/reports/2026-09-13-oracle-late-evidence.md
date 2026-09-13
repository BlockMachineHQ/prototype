# Selected-lineage late oracle evidence — 2026-09-13

## Identity and scope

- Parent verified: `521cdab59011d77f48fa49062e3ee1fe7b722673`, integration
  documentation following `395ba27` and `9592f62`.
- Worktree: `/Users/aniket/Projects/BlockMachine/prototype-night-oracle`;
  branch: `night/oracle-late-evidence`.
- Original checkout HEAD was `d2a4fd4`, on a different history; its untracked
  reports were preserved. No matching original late-evidence agent report was
  found by filename search; the operator's source finding was independently
  reproduced against the requested parent.
- Immutable Agave pin remains `63bca54a15bd12de505a11aa6f0f5258356db537`.
  Cargo manifests and lockfile are unchanged. The matching Agave checkout's HEAD
  was verified before reviewing native vote transaction and tally code.
- Local work only; no hosts, storage implementation, page-fault or io_uring work.

## Negative control: actual execution, production root writer

Before changing runtime code, added and ran
`observer_root::tests::late_executed_oracle_evidence_survives_root_advance`:

1. Real retained execution computes S=2. A successful TowerSync transaction in
   bank3 supplies the 40%-stake voter's exact hash for S. Apply root2 with bank3
   as the selected source. S remains below the strict >52% threshold.
2. Execute bank4 and an unselected sibling bank5 off bank3. The sibling executes
   the 60%-stake completing vote for S. Apply root3 with bank4 as source and the
   sibling present in inventory. S remains unmatched: inventory alone is not
   provenance.
3. Only after root3 is applied, execute selected bank5 off bank4, successfully
   voting the same completing 60% for S. Assert the frozen capture contains that
   exact `(vote account, 2, computed hash)` tuple.
4. Restore a direct Oracle from the writer's checkpoint blob. That exact vote
   returns `Some(Reconcile::Match(2))`.
5. Apply root4 with selected bank5. Original production code fails the assertion
   `production must accept retained late evidence below prior root`:
   **actual matches 0, expected 1**. Result: 0 passed, 1 failed, 459 filtered out.

This is a deterministic BM intake defect, not a native vote execution defect.
The fixture uses the production `apply_authorized_root` API and real retained
shred/entry/SVM execution. Tower authorization is supplied directly by the test;
it does not simulate 31 tower votes or claim a live feed reproduction.

## Smallest runtime fix and preserved semantics

In `lib/replay/src/observer_root.rs`, change the lower vote-slot comparison from
`prior.id.slot` to `self.oracle.floor()`. Keep `slot <= root.id.slot`.
Computed hashes are still recorded first, so the floor reflects any retention
advance caused by this root path. The existing 8192-slot retention is unchanged.

Only `source_path` frozen-bank captures enter this loop. Exact parent/block/hash
validation and authorization occur first. `ReplayDriver` captures only
`ProcessedTransaction::Executed` with `was_successful()`, and the root writer
does not read arbitrary gossip or the restored current driver's vote workspace.
Unselected siblings remain excluded. Ancestor-to-descendant iteration and each
bank's existing captured order are unchanged.

Rescanning a selected source is intentional and safe under existing Oracle
deduplication: the per-slot `SlotConfirm` uses the pinned two-distinct-hash voter
cap before tally access; repeated voter/hash intake does not add stake. Once
reconciled, Oracle's latch rejects further votes for that slot. The new test
roots bank5 with bank6 as source, rescanning the completing bank, then repeats
the root application. Matches remain exactly one and the intake metric records
exactly one `duplicate_threshold_crossing`. This is BM's duplicate threshold,
not Solana's `confirmed` commitment. Existing cap/checkpoint/order tests pass
within the full gate.

Reviewed pinned Agave `core/src/cluster_info_vote_listener.rs::add_optimistic_vote`
and `runtime/src/consensus/vote_stake_tracker.rs::add_vote_pubkey` against BM's
`lib/shred/src/vote_tally.rs`; neither implementation changes here.

No new scan, queue, retained index, reservation policy or retention enlargement
is introduced. More eligible late votes can occupy the existing bounded Oracle
tallies until reconciliation/expiry. The handoff's 32-bank description is not a
hard writer cap in this revision: the existing inventory cap is8192 and default
branch depth is512; tower cadence ordinarily keeps the active span shorter.
The fix traverses only the same selected source path as before, not Oracle
history or retired bank history.

## Failure and floor controls

`late_oracle_mismatch_is_terminal_and_below_floor_capture_is_rejected` applies
root3 after computing S=2, then tests a late conflicting capture at source5:

- The conflicting capture is explicitly injected into an otherwise real empty
  executed bank. It is **not** represented as a successful bad-hash transaction:
  native SVM would reject that transaction.
- An invalid tower authorization wins first and leaves the Oracle checkpoint
  blob unchanged.
- With valid authorization, the persistent Oracle returns typed
  `BankHashMismatch { slot: 2, computed, cluster }`, classified by the feed as
  `bank_hash_mismatch`, and increments mismatched exactly once.
- This remains after durable root4 writes/drain/adoption. Both durable bank slot
  and driver head are4. The writer is poisoned; retries and `finish()` fail,
  shutdown persistence fails, no Oracle checkpoint is published, and reopening
  the test store requires a fresh snapshot. No rollback is claimed.
- The floor-control leg explicitly seeds an Oracle at floor3 to isolate the
  writer boundary without executing8192 banks. The same slot2 capture creates
  no confirmed tally or mismatch and clean checkpointing succeeds. Actual
  retention arithmetic and expiry accounting are covered by existing Oracle
  tests, which also passed.

Existing pre-write lineage mismatch, confirmed-contradiction precedence, retained
capacity, capture ordering, restart and post-adoption poison tests also pass.

## Validation

Commands ran in the new worktree, reusing the local integration build cache via
`CARGO_TARGET_DIR=/Users/aniket/Projects/BlockMachine/prototype-night-integration/target`.
No dependency source overrides were used.

```sh
cargo test -p bm-replay --release --locked late_executed_oracle_evidence_survives_root_advance -- --nocapture
# Original runtime: expected assertion failure, after direct Oracle match.
cargo test -p bm-replay --release --locked late_ -- --nocapture
# Fixed runtime: 8 passed, including both new regressions.
make gate
# fmt, all-target check, Clippy -D warnings, release workspace tests and build.
```

The first gate stopped on three new test-only `cloned_ref_to_slice_refs` Clippy
warnings. Replaced those clones with `std::slice::from_ref`, formatted, then ran
the complete gate successfully: **855 top-level tests passed, 4 ignored**;
replay458 passed/3 ignored, binary60 passed/1 ignored. Nested subprocess test
summaries are not counted again. The dependency `proc-macro-error2` emitted its
existing future-incompatibility notice; all required checks passed.

The full successful gate output is retained by the local harness at
`/Users/aniket/.local/share/opencode/tool-output/tool_09916a59c001EUahEIXIK4GeKI`.

## Limits and diagnostic decision

No new per-expiry logging was needed to prove or fix this deterministic intake
failure. Existing actual-expiry accounting stays intact; no potentially noisy
per-slot logging was added. This evidence does **not** attribute any historical
age-out to this defect. Live coverage, frequency and operational impact remain
unmeasured, and this fix is not a claim of complete or contiguous attestation.
