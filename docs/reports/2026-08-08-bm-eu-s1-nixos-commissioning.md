# bm-eu-s1 NixOS commissioning

**Date:** 2026-08-08 UTC  
**Host:** `bm-eu-s1`, Netcup Nuremberg, 12 vCPU, 31 GiB RAM  
**Install configuration:** `3d04021`  
**Final active configuration correction:** `97f2349`  
**Booted system:** `/nix/store/s8175pd71ypcdzr5mdfmrwrrdq615l54-nixos-system-bm-eu-s1-26.05.20260806.445d861`

## Scope

Commission S1 as a NixOS-managed development host without declaring or starting
the production `bm.service`. The host keeps pinned Jito ingress and Alloy staging
telemetry, while local source synchronization builds a mutable `bm-dev` binary
with pinned Rust 1.97.1 and persistent Cargo caches.

This is host-operations evidence only. No bm replay process ran, and none of the
32-GiB memory, fidelity, restart, or epoch-boundary gates are advanced.

## Installation

Fresh read-only inventory immediately before installation confirmed:

- legacy BIOS, 1-TiB `/dev/vda`, 12 vCPU, 31 GiB RAM, and no swap;
- MAC `66:f2:1a:5c:39:d9`;
- IPv4 `152.53.86.48/22` via `152.53.84.1`;
- IPv6 `2a0a:4cc0:c0:25ab:64f2:1aff:fe5c:39d9/64` via `fe80::1`;
- ED25519 fingerprint `SHA256:Kkq56XzyRmApRae8wb4jWKk4RA0TMtG17chNzCOgOfI`.

The operator explicitly approved erasing `/dev/vda`. `nixos-anywhere` ran with
`--copy-host-keys`, built on the remote installer, created GPT BIOS-GRUB plus one
ext4 root and no swap, imported the preserved host key as age recipient
`age1q7xa...u740`, decrypted both SOPS files, installed GRUB to `/dev/vda`, and
rebooted successfully.

The passphrase-protected operator key required using its loaded SSH-agent identity
via the public key path rather than copying the private key into the installer's
noninteractive temporary directory. Two earlier invocations stopped locally
before kexec or disk changes: one lacked local Nix feature flags and one could
not unlock that copied private key.

## Acceptance

Both the installation boot and an explicit second reboot passed:

- hostname `bm-eu-s1`, x86_64 NixOS 26.05;
- `/dev/vda1` 2-MiB BIOS boot partition and `/dev/vda2` ext4 root with `noatime`;
- GRUB configuration present and zero swap;
- exact static IPv4/IPv6 addresses, gateways, and working DNS;
- passwordless operator sudo and active QEMU guest agent;
- root SSH and password SSH refused;
- preserved ED25519 fingerprint unchanged;
- SOPS files rendered as root-only Alloy `0400` and identity group `0440`;
- all 21 Jito source-specific UDP 8000 rules plus public gossip 8002 and repair
  9001 present;
- zero failed units and zero Alloy/Jito restarts.

Pinned Jito authenticated after each boot. A second-boot interval reported
`507436 received`, `189740 success_forward`, `317701 duplicate`, and
`fail_forward=0`; heartbeat and receive metrics remained live.

Alloy rendered `instance="bm-eu-s1"` and `environment="staging"`. Its local
remote-write metrics drained `prometheus_remote_storage_samples_pending` from
1365 to 0 while `prometheus_remote_storage_samples_failed_total` stayed 0. The
Grafana datasource-side `up` query was not run because the read-only Grafana MCP
is disabled in this OpenCode session; no cloud-side visibility claim is made.

## Development workflow

The first sync found two fail-closed script issues before any bm process ran:

1. Cargo started from `/home/bm`; `e8e001c` now passes the absolute workspace
   manifest.
2. rsync removed a sentinel placed inside its mirror; `97f2349` moved the
   Nix-managed sentinel to `/home/bm/.bm-s1-dev-root`, outside the sync root.

After activating `97f2349`, `scripts/bm-s1-dev` synchronized the local
tracked/non-ignored source set without `secrets/` or remote Git. The cold pinned
Rust 1.97.1 release build completed in 5m26s. An unchanged second invocation
finished Cargo in 0.59s, proving reuse of `/var/cache/blockmachine/{cargo,target}`.
The resulting binary:

```text
rustc 1.97.1 (8bab26f4f 2026-07-14)
cargo 1.97.1 (c980f4866 2026-06-30)
d9e75009e98096b96fbbfd8beb442516b03b995da72e0d35cfc6f5d2fd6e9e77  bm
```

`bm --help` passed. Cache usage was 1.1 GiB Cargo plus 1.9 GiB target.
`bm-dev.service` remained manual and inactive through both boots; systemd has no
`bm.service` unit. P1 was not activated or rebooted during S1 commissioning.
