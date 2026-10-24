# Clean-shutdown replay checkpoint

**Status:** current rationale. Runtime behavior is defined by
`lib/store/src/store.rs`, `lib/replay/src/feed.rs`,
`lib/replay/src/observer_root.rs`, and `bin/bm/src/main.rs`.
See [current architecture](../architecture.md); the observer extension below is
superseded historical context.
Schema numbers, file names, write ordering, and failure behavior must be read
from that code and its tests rather than copied from this document.

The current persistence contract deliberately favors a small MVP surface:

- rooted account writes can reach backing storage during replay; clean-only
  persistence means only a controlled shutdown may publish a reusable replay
  checkpoint, after root obligations and queued writes drain;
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

## Historical tentative observer-bank extension (superseded)

[`agave-observer-bank-parity.md`](agave-observer-bank-parity.md) proposes keeping
processed forks in RAM, applying exact Agave-confirmed ancestry to the
single-version delta optimistically, and retaining durable pending-root evidence.
Under that proposal a reusable checkpoint may publish only after every confirmed
delta commit reaches the matching supermajority root. A confirmation violation
or shutdown timeout before that condition makes the extraction non-reusable and
requires a fresh snapshot. This earlier optimistic-confirmed-write proposal is
not the current rooted-write contract or implementation authorization.
