# P1 schema-v10 cold-soak launch

**Date:** 2026-08-09 UTC
**Host:** `bm-eu-p1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM
**Commit:** `54aea8b08426f46bca91e87f823a595c335c7624`
**Schema:** v10
**NixOS closure:**
`/nix/store/w9mh2bgfhj9d2fg3iv33g352r7p7iwly-nixos-system-bm-eu-p1-26.05.20260806.445d861`
**Kernel:** Linux `6.12.101`
**Binary SHA-256:**
`baaba9c9aa24a47dc05b93214d3e87ce0dc1887dd410480ed16bfde08067c37a`
**Start:** 2026-08-09 21:37:12 UTC
**Ingress:** pinned Jito proxy on loopback, Frankfurt + Amsterdam
**Policy:** persistent unguarded run, no swap, `Restart=no`

## Deployment

The exact commit was checked out in a clean detached worktree. Local
`nix flake check --no-build .` passed, and the complete P1 closure built remotely
before any activation. The resulting unit uses the portable 4-GiB read cache and
has no snapshot peer-speed override; this removes the obsolete 10,000-KB/s floor
that terminated P1's previous incomplete bootstrap attempt.

S1 was powered down. P1 bm was inactive with `MainPID=0`; Jito and Alloy were
active with zero restarts. Under the existing authorization to replace the
disposable schema-v9 roots, only
`/var/lib/blockmachine/{ledger,snapshots,shreds}` were deleted and recreated as
empty `bm-runtime:bm-runtime` mode-0750 directories. Available disk was
1,048,474,025,984 bytes. Activating the closure started bm with PID 450845.

The operator explicitly selected the existing unguarded persistent exception
after being shown the preceding S1 memory failure: no memory guard, no runtime
deadline, no swap, and no automatic restart. An abrupt OOM therefore leaves the
schema-v10 store dirty and forces another fresh snapshot.

## Initial Acceptance

Discovery probed 96 RPC candidates and found 36 matching snapshot responses.
Thirty-five peers agreed on:

| Artifact | Slot | Hash |
|---|---:|---|
| Full | 438,246,140 | `BB2zi7K39goMLRuGa1srLZKfw6P3HEcxafULoX4yPB9G` |
| Incremental | 438,275,047 | `BtVfSvvot6SAvwFk5pqtdGM6xrPiEEjrr8W8XBjkzLsZ` |

The selected peer `185.191.117.10:8899` probed at 147,511 KB/s and opened the
118,644,710,576-byte full archive at 21:38:08 UTC. The compressed archive does
not land on disk. At 21:38:09 the inline manifest installed epoch-1014/1015
leader maps and started the Jito spool at gossip tip `438275221`.

Synchronized sample at 21:39:47 UTC:

| Metric | Value |
|---|---:|
| Full download | 17.999% |
| Extracted bytes | 90,321,193,289 |
| Extracted append-vecs | 77,692 |
| Extracted accounts | 208,969,515 |
| Live ingest tip | 438,275,449 |
| Host memory available | 28,866,027,520 bytes / 26.9 GiB |
| Filesystem available | 943,163,412,480 bytes / 878 GiB |

bm, Jito, and Alloy were active with zero restarts and no failed units. Exposed
completion/prefilter/sigverify drop counters and shred prefetch faults were zero;
Jito reported zero forward failures. bm had no error-priority journal records.

This is launch evidence only. Snapshot completion, base indexing, store open,
replay, catch-up, bank-hash accounting, stable final-12-hour memory slope, clean
shutdown and resume, epoch crossing, and every promotion gate remain pending.
