# Clean-shutdown replay checkpoint

**Status:** current rationale. Runtime behavior is defined by
`lib/acc-seam/src/checkpoint.rs`, `lib/store/src/store.rs`,
`lib/replay/src/feed.rs`, `lib/replay/src/live.rs`, `bin/bm/src/bootstrap.rs`,
and `bin/bm/src/main.rs`.
Schema numbers, file names, write ordering, and failure behavior must be read
from that code and its tests rather than copied from this document.

The current persistence contract deliberately favors a small MVP surface:

- a controlled shutdown may publish one reusable replay checkpoint after replay
  stops, the served-confirmed obligation drains, and native scheduling and
  supervised workers join;
- only the typed successful shutdown path authorizes publication;
- a crash, fatal replay exit, mismatch, interrupted publication, dirty store, or
  incompatible schema is not a recovery mode;
- missing or invalid persisted values fail closed rather than being reconstructed
  from guessed defaults;
- no backward migration, WAL, periodic recovery generation, or crash rollback is
  part of the current contract.

This boundary avoids claiming crash durability while the store and replay state
cannot be recovered atomically under every failure. It also keeps operational
evidence unambiguous: clean resume and crash replacement are different paths.

Historical RocksDB, COW-generation, schema-v8/v9, and `SIGKILL` recovery plans
were removed from active context. Their rationale and measurements remain in Git
history and the dated reports indexed by [`CHANGELOG.md`](../../CHANGELOG.md); they are not
instructions for current work.

Current acceptance state and P0-4 live only in `STATUS.md`. An acceptance gate
does not authorize a host fault test, deployment, stop, restart, or soak.

## Native account and Bank checkpoint ownership

`bm-acc-seam` (`bm_acc_seam`) owns `View::checkpoint_root`,
`View::resume_checkpoint`, and `View::resume_checkpoint_checked`. The joined
replay handoff calls `checkpoint_root`; application startup uses the checked
resume API to validate the native-checks application marker before admission.
Native Bank/status serialization and BM account state belong to the same clean
checkpoint. Legacy SVM-direct/oracle checkpoints are incompatible.

Private bank writes and old-reader preservation live in bounded account views;
only native rooting advances durable accounts. The optimistic durable-confirmed
extension once described here is superseded. Historical observer-bank planning
is retained in [`agave-observer-bank-parity.md`](agave-observer-bank-parity.md).
