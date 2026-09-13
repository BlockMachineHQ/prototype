# D1 fresh storage baseline — 2026-09-13

Fresh-run profiling follows the operator-selected
[cleanup and bootstrap](../2026-09-12-d1-storage-clean-bootstrap/README.md).
PID616245, tmux `bm-storage-fresh-1`, log
`/home/bm/.blockmachine/logs/bm-20260912T235914Z.log`.
Runtime d2a4fd4 plus exact source diff
`fdd5245e6d872896f6c1763f0c4eae707c37f02bf5f0335af91fc7211e7a4cf0`.
Default Makefile settings plus `--fresh-snapshot`; account-write tracing disabled.

At00:28:01.755UTC snapshot account-image verification passed at446563272:
1,169,625,147 winners, capitalization633,923,763,857,046,884,
accounts data344,503,451,891 bytes matching the manifest. The final incremental
slot is newer than the initial discovery advertisement446560272. Store ready
was logged at00:28:11.646UTC. By00:32:47 the process was replaying, with570
computed hashes=570 matched, pending0, unreconciled0 and mismatched0.

New raw profiling directory:
`/home/bm/.blockmachine/logs/profile-20260913T003313Z-bm-eu-d1`.
The old profile raw files were removed during the authorized cleanup; this
directory is a new bounded capture. Comparisons to the old run must account for
fresh input range, snapshot layout, restart/cache warm-up and removal of stale
RAM-backed test stores. No causal improvement can be assigned to one change from
that comparison alone.
