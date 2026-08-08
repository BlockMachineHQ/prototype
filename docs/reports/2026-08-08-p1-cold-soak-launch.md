# P1 Linux 6.12 cold-soak launch

**Date:** 2026-08-08 UTC  
**Host:** `bm-eu-p1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM  
**Commit:** `7cf6686`  
**NixOS closure:**
`/nix/store/sg0anfzdvr7lcvkn10f7yw7y1axyqr26-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**Kernel:** Linux `6.12.101`  
**Binary SHA-256:**
`1042450c9d494fc41d2a6dcfd824cebb525d7aeaab2169777b840248c91872f2`  
**Start:** 2026-08-08 17:35:04 UTC  
**Ingress:** pinned Jito proxy on loopback, Frankfurt + Amsterdam  
**Policy:** persistent unguarded run, no swap, `Restart=no`

## Cold Reset

The operator corrected the acceptance target from warm resume to a fresh cold
soak and explicitly authorized wiping P1. The resumed process first received its
declared SIGINT and clean-stopped with status 0 after publishing durable slot
`437920898`. With bm inactive and S1 still stopped, the complete disposable
531-GiB `ledger` plus empty `snapshots` and `shreds` roots were deleted.

All three roots were recreated empty, mode `0750`, owned by
`bm-runtime:bm-runtime`. Each measured 4 KiB before startup and the filesystem
had 1,048,724,189,184 bytes available. No snapshot archive, extracted store,
delta, manifest, or shred window survived the reset.

## Launch Acceptance

bm started from the empty roots and discovered shred version 50093. Snapshot
consensus selected:

| Artifact | Slot | Hash |
|---|---:|---|
| Full | 437,945,997 | `JCQyLNv1xyarhnuKTnby8htSECVze5BRJFA2WWBJkNe2` |
| Incremental | 438,036,233 | `ANYC89xWDYShijTvqMC5cWKNg6Ncw52nUWBfUoY3Uizo` |

Ten peers agreed on the pair. The pure-pipe full download began at 17:35:36;
the compressed archive does not land on disk. The manifest arrived inline at
17:35:51, installing epoch-1013/1014 leader maps and starting the Jito spool
while download and extraction continued.

Initial synchronized sample at 17:36:48 UTC:

| Metric | Value |
|---|---:|
| Full download | 0.305% of 118,605,847,178 bytes |
| Streaming download rate | about 5.0 MB/s |
| Extracted bytes | 1,083,823,482 |
| Extracted append-vecs | 856 |
| Extracted accounts | 1,256,909 |
| Live ingest tip | 438,036,494 |
| Host memory available | 31,297,011,712 bytes / 29.1 GiB |
| Filesystem available | 1,047,537,180,672 bytes / 975.7 GiB |

bm, Jito, and Alloy were active with zero restarts and no failed units. The
receiver, prefilter, sigverify, and decode drop counters were zero; shred
prefetch faults were zero. The selected source's initial sustained rate is much
slower than the prior cold launch, so bootstrap duration is not yet predictable;
the built-in floor/watchdog and peer retry behavior remain authoritative.

This is cold-launch evidence only. Snapshot completion, base indexing, store
open, replay, catch-up, fidelity accounting, stable memory slope, clean restart,
and epoch-boundary acceptance remain pending.
