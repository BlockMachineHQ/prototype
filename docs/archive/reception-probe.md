# Archived: shred reception probe

**Status:** archived; do not implement.

The deleted `shred-probe` and `fork-probe` diagnostics were historical tools used
to establish early turbine/FEC reception evidence. They depended on the retired
RPC surface and are not part of the current workspace.

Current ingest behavior is defined by `lib/shred/` and `bin/bm/src/main.rs`.
Current metrics are defined by their `metrics.rs` modules. Historical reception
evidence and the original implementation plan remain available in Git history.
