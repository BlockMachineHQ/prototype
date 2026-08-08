# S1 Linux 6.12 performance-soak launch

**Date:** 2026-08-08 UTC
**Host:** `bm-eu-s1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM
**Commit:** `b800de5` (`ops: tune Netcup host performance`)
**Binary SHA-256:**
`d9e75009e98096b96fbbfd8beb442516b03b995da72e0d35cfc6f5d2fd6e9e77`
**NixOS closure:**
`/nix/store/1s8nlza2qv1mzv5f7hnmgksq9gxsad3y-nixos-system-bm-eu-s1-26.05.20260806.445d861`
**Kernel:** Linux `6.12.101`
**Ingress:** pinned Jito proxy on loopback, Frankfurt + Amsterdam
**Start:** 2026-08-08 16:44:45 UTC
**Scheduled deadline:** 2026-08-08 22:44:45 UTC

## Scope

Launch an attended six-hour warm-resume characterization after the bm-free
kernel/storage/network A-B-A. This tests whether the measured Linux 6.12 host
profile restores practical catch-up capacity. It does not by itself close the
32-GiB memory envelope, promotion, fidelity-coverage, restart, or epoch-boundary
gates.

The mutable S1 source tree was synchronized and built from clean commit
`b800de5`; Cargo completed without rebuilding unchanged bm objects, so the
binary remained byte-identical to the commissioned artifact. The exact commit's
flake passed complete x86_64 evaluation on S1 and was switched before launch.

## Guard

The operator authorized an automatic one-shot guard. A transient root systemd
unit polls every ten seconds and gracefully stops `bm-dev.service` through its
declared SIGINT plus ten-minute checkpoint contract when the first condition is
met:

- six hours have elapsed;
- host `MemAvailable` is below 4 GiB;
- `/var/lib/blockmachine` availability is below 100 GiB.

The guard and bm both use `Restart=no`. The guard is deliberately transient and
does not survive reboot. Its armed record is in the journal with invocation
`03a2b0aab9244b45adb01f2e54cc8f29` and deadline epoch `1786229085`.

An initial guard attempt at 16:43:09 parsed an unavailable `stat` command as
zero disk runway and immediately stopped the just-activated service before bm
entered startup. The store remained unchanged. That attempt is excluded from
soak duration and results. The corrected guard uses the system profile PATH and
`df` availability in KiB; it was verified active after replay began.

## Launch Acceptance

Warm reopen restored the clean slot-`437967649` schema-v9 store without
re-extraction. The base's 441,092 append-vecs mapped and store open completed in
25.318 seconds; the manifest replay stake cache restored, and phase 9 began.

Initial synchronized phase-9 sample at 16:48:22 UTC:

| Metric | Value |
|---|---:|
| Executed frontier | 437,968,079 |
| Durable frontier | 437,967,649 |
| Gossip-vote tip | 438,029,674 |
| Replay lag | 61,595 slots |
| Replay throughput | 4.198 slots/s |
| Tip rate | 2.297 slots/s |
| Bank hashes | 10,075 computed = 10,074 matched + 1 pending |
| Reconciled mismatches | 0 |
| Flush backlog | 0 |
| Shred prefetch faults | 0 |
| Resident shred bytes | 430,333,551 |
| On-disk shred overflow | 0 |
| Host memory available | about 24 GiB |
| Filesystem available | about 456 GiB |

All observed channel-drop counters were zero, no fatal flag was set, bm/Jito had
zero restarts, and no systemd unit had failed. The bm cgroup charged about 30
GiB because mapped file cache is included, while host `MemAvailable` remained
the guard's authoritative pressure signal.

This report records launch only. Terminal accounting and the stop reason belong
in a separate terminal report after the guard or an earlier fail-closed exit.
