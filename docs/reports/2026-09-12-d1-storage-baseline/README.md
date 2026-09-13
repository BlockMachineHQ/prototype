# D1 storage investigation — baseline and first candidate

## Operator decision and scope

The operator approved a full explicit-I/O account engine, staged delivery with
Linux io_uring/O_DIRECT as the destination, and evidence-backed iteration until
storage no longer materially limits replay. They explicitly authorized D1 and
delegated D1 decisions for this task. This task-specific authorization does not
change the standing P1/A1 host policy.

Local branch `bm-storage-uring` was created in `prototype-storage-uring` from
`d2a4fd4e80ead0a8206fe75e245c3f989b8c819b`. D1 initially ran clean
`f9bb453a85f9c45f96faa6835570b8c38b74f988`; the Rust/dependency trees of those two
revisions are identical. Their differences are documentation and profiling tools.
Times below are D1 UTC (2026-09-12), rather than the local session date.

## Baseline identity and evidence

- D1 kernel `6.12.107+deb13-amd64`, 33,653,682,176 bytes RAM, no swap.
- PID408418, executable `/home/bm/prototype/target/release/bm`, device/inode
  `65027:689544`, tmux `0:1.1`; same surviving process as the earlier profiles.
- Default ledger and snapshots, 4GiB read cache, 2GiB shred RAM byte cap.
- Raw evidence: `/home/bm/.blockmachine/logs/profile-20260912T211814Z-bm-eu-d1`.
- [Summary](summary.json), [CPU/blocked flamegraphs](index.html), and exported
  `profile.json` retain provenance, resource endpoints, and decoding limits.

Unprofiled 21:18:14.902–21:18:44.940 (30.039s): 76 processed-slot advancement,
**2.530/s**, gap18,209→18,227, 2.912 logical CPUs, 23,357 major faults. Execution
226.34ms and root flush-barrier81.67ms per advanced slot. No new mismatches or
unreconciled age-outs in this bounded window. Existing long-run coverage failures
are not cleared by that observation.

Joint 10s CPU49Hz/scheduler/process-switch capture and 20s CPU199Hz repeat all
exited0 without bound stops. CPU49Hz coverage against matched process CPU ticks
is84.27%; repeat leaf census94.07%. Unknown CPU ancestry is not assigned by guess.
Captures include profiler overhead and different slot populations.

The scheduler capture directly matches **196.630ms** of flush-thread blocking
inside `AllocState::create_segment` → `fsync` → ext4 journal wait. It also shows
flush-thread paging and CPU samples in `Delta::put` page faults. The predominant
flush futex stack is unresolved channel waiting, not evidence of lock contention.
Neither summed worker waits nor CPU samples are equivalent to feed critical-path
wall time.

## First candidate: defer segment creation syncs to clean shutdown

Source inspection found a file sync and directory sync on every segment creation.
The current schema requires a durably dirty marker before canonical mutation and
only permits reuse after clean shutdown. The candidate removes creation-time
syncs, then msyncs surviving segment data, fsyncs each surviving segment inode,
and fsyncs the delta directory **before** `state.bin` publication. Block reservation
still occurs before mmap writes. No layout or protocol dependency changes.

Candidate source identity: base `d2a4fd4` plus tracked diff SHA256
`2d0cc40c9a3f5453138c00e6f1790e179705455ec8d0b77ad1004ebc0ef1fd6f`.
D1 executable SHA256:
`9dd59c1f1d83e2c40f8b67c6a1d6de5479b440ad873d634c8e6e7820985bbc15`.
This is an explicitly identified uncommitted candidate; no commit was requested.

Validation: local store44/44, formatting and store clippy passed. D1 full
`make gate` passed, including replay447 passed/2 ignored and store44/44. The first
SSH gate invocation failed because noninteractive PATH lacked Cargo; retry with
`/home/bm/.cargo/bin` in PATH passed. The new persistence failure regression
unlinks a live mapped segment and verifies failed shutdown leaves no published
checkpoint, retains dirty state, and rejects reopen. Existing clean-reopen,
concurrent churn, modification-slot and fatal-publication tests also pass.

## D1 operation and comparison limits

The selected existing default ledger was clean-stopped with `make stop` from the
unchanged running checkout: bm exit0 and checkpoint verification both succeeded.
After confirming no bm remained, the checkout moved to branch `bm-storage-uring`
at d2a4fd4, received the exact two-file candidate patch, and passed the Linux gate.
Resume was launched in tmux `bm-storage-sync-1` using normal `make run` defaults.

Live comparison is sequential and includes restart/cache warm-up and different
slot workloads. It can verify removal of the observed sync path and reveal the
remaining bottleneck, but is not a same-input causal throughput benchmark.
The candidate subsequently replayed, was profiled, and clean-stopped with a
verified checkpoint. Matched fsync waits disappeared, but paging and root-barrier
time remain material. [Candidate results and startup follow-up](../2026-09-12-d1-storage-sync-candidate/README.md).
