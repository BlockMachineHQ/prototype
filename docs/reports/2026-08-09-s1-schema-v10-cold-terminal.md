# S1 schema-v10 cold-run terminal

**Date:** 2026-08-09 UTC
**Host:** `bm-eu-s1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM
**Source revision:** `485bee5c47faf03dde5c18eecaf7af7003e7734b`
**Schema:** v10
**Binary SHA-256:**
`97a60b42c23c5c6697653ce2fea819df7712a7a5b1aed5ee089c32989922c501`
**Latest process:** 2026-08-09 19:26:47-21:03:49 UTC
**Result:** memory-envelope failure; dirty non-resumable store

## Result

The latest process replayed until the Rust runtime could not allocate an
alternative panic stack:

```text
failed to allocate an alternative stack: Cannot allocate memory (os error 12)
fatal runtime error: failed to initiate panic, error 5, aborting
```

systemd recorded `status=6/ABRT`, `Result=core-dump`, no restart, no swap, and a
32,541,339,648-byte (30.3-GiB) memory peak over 1h37m02s wall time. This was not a
controlled SIGINT, so schema v10 deliberately leaves the 525-GiB ledger dirty
and requires a fresh network snapshot.

The final synchronized replay sample at 20:58:39 UTC was:

```text
11225 computed = 11223 matched + 1 pending + 1 computed-unreconciled
mismatched = 0 among oracle-reconciled slots
lag = 31
replay = 2.636 slots/s; tip = 2.394 slots/s
```

Observed running-state drops and prefetch faults were zero. The failure closes
the launch as negative memory evidence only; it does not establish clean
shutdown/resume, a stable envelope, or any promotion gate. S1 was subsequently
powered down before the P1 launch.
