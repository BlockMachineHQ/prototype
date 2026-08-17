# Archived: durable replay index

**Status:** superseded architecture; do not implement.

The original note derived replay-index requirements for a durable shred store.
The current shred window is an ephemeral owned working set, and its behavior is
defined by `lib/shred/src/window.rs`, `decode.rs`, and `repair.rs`.

The old persistent segment/index types, restart scan, and implementation plan
were removed from active context because they contradicted the current window.
The complete historical note remains in Git history.
