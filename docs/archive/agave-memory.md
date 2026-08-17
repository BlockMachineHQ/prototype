# Archived: Agave and BlockMachine memory estimate

**Status:** archived; do not use for current sizing or acceptance.

The original note estimated Agave account-index costs and a 3-7 GiB footprint for
retired BlockMachine binaries and a filtered replay model. The current full
replayer has different stores, caches, shred/FEC working sets, and observed
32-GiB failure modes. Current allocations come from code; current observed limits
come from `PROGRESS.md` and revision-specific reports.

The full historical analysis remains in Git history. New sizing work must name
the exact Agave/bm revision and measure the complete process rather than reuse the
retired estimate.
