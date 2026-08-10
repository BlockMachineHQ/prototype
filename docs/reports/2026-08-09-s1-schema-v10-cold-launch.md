# S1 schema-v10 cold launch

**Date:** 2026-08-09 UTC
**Host:** `bm-eu-s1`, Netcup RS 4000 G12, 12 vCPU, 31 GiB RAM
**Source revision:** `485bee5c47faf03dde5c18eecaf7af7003e7734b`
**Schema-v10 code milestone:** `47acb9d`
**Binary SHA-256:** `97a60b42c23c5c6697653ce2fea819df7712a7a5b1aed5ee089c32989922c501`
**Start:** 2026-08-09 00:01:19 UTC
**Ingress:** pinned Jito proxy on loopback
**Policy:** cold launch, no automatic restart, no swap

## Launch

The local worktree was clean at exact `485bee5`. `scripts/bm-s1-dev` synchronized
tracked and non-ignored source into the sentinel-protected S1 development root
and reused the persistent release cache; the build completed in 0.62 seconds.
The S1 unit supplies no snapshot peer-policy overrides, so the binary uses this
revision's CLI defaults.

Before launch, P1 `bm.service` and S1 `bm-dev.service` were inactive with
`MainPID=0` and zero restarts. The operator authorized deleting and recreating
only S1's disposable `/var/lib/blockmachine/{ledger,snapshots,shreds}` roots.
They were recreated empty as `bm:users`, mode 0750, leaving 984 GiB available.
Jito remained active. `bm-dev.service` then started manually with `Restart=no`.

P1's Nix-managed `bm.service` remains enabled: its read-only unit symlink could
not be disabled imperatively. It remained inactive with `MainPID=0` through the
initial S1 sample. P1 must not reboot or be activated while S1 uses the shared
Solana identity.

## Initial State

Discovery scanned 85 RPC candidates and found 34 matching snapshot responses.
The freshest consensus pair was:

| Artifact | Slot | Hash |
|---|---:|---|
| Full | 438,046,034 | `u1vmRXvaopffhCegrVuHQwWNsSXZi4rhwKGKMjDCW8p` |
| Incremental | 438,090,983 | `As2tpe7F13PsPEgALP7y2y3PUCXro6D9HbgSkLwNZYGr` |

Only one discovered peer served that freshest pair. It probed at 6,389 KB/s,
then opened the 118,582,215,727-byte full archive. At 00:02:08 UTC the cumulative
stream rate was about 5.60 MB/s with 100,846,912 bytes read. The inline manifest
had already installed the leader map and started the Jito spool.

At the same sample, S1 was active with `MainPID=72829`, zero restarts, 29 GiB
available memory, no swap, and 984 GiB disk available. P1 bm remained inactive.

## Scope

This records launch state only. It does not establish snapshot completion,
bootstrap success, replay, exact bank-hash accounting, catch-up, tip hold, clean
shutdown or resume, recovery, throughput, memory envelope, epoch crossing, or
any promotion gate.
