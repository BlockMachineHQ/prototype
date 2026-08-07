# bm-eu-p1 NixOS commissioning

**Date:** 2026-08-08  
**Configuration commit:** `aba3b532fe4887d504a067a418087369759b787c`  
**Host:** `bm-eu-p1`, Netcup RS 4000 G12 KVM, 12 vCPU, 31 GiB RAM,
1 TiB VirtIO disk  
**Result:** base NixOS + Alloy commissioned; bm and Jito absent

## Installation

The target began as a fresh Debian 13 image. Read-only inventory established
legacy BIOS boot, `/dev/vda` as the sole disk, MAC `66:94:d9:e3:1e:94`, static
IPv4/IPv6 addresses, and on-link gateways. The committed flake evaluated as
NixOS `26.05.20260806.445d861` for x86_64 Linux before installation.

The first `nixos-anywhere` invocation stopped before kexec because its copied
passphrase-protected identity could not be unlocked non-interactively. Debian
and its original partition table were rechecked intact. A one-time unencrypted
installer key was then authorized through the operator's agent-backed key. The
second invocation built on the remote installer, copied the existing SSH host
keys, erased `/dev/vda`, installed NixOS and GRUB, and rebooted successfully.
The one-time private key was deleted locally after final root SSH refusal was
verified; it is not present in the declared NixOS user state.

## Acceptance

- Final access: `BM-EU-P1` as user `bm` using `~/.ssh/bm`.
- Root SSH: refused (`Permission denied (publickey)`).
- Password-only SSH for `bm`: refused.
- Passwordless sudo: passed.
- NixOS: `26.05.20260806.445d861`, kernel `6.18.42`.
- Current system:
  `/nix/store/m01vsildriz0pf11maqw4ji5pj596cg4-nixos-system-bm-eu-p1-26.05.20260806.445d861`.
- Disk: GPT `/dev/vda1` 2 MiB BIOS-GRUB + `/dev/vda2` 1024 GiB ext4.
- Root mount: `/dev/vda2`, `rw,noatime`; swap absent.
- GRUB: 2.12 installed to `/dev/vda` for `i386-pc` during installation.
- IPv4: `159.195.75.212/22`, default via `159.195.72.1` on-link.
- IPv6: `2a0a:4cc0:c2:3f02:6494:d9ff:fee3:1e94/64`, default via
  `fe80::1` on-link.
- Dual-stack DNS resolution: passed through systemd-resolved.
- Active after both boots: sshd, networkd, resolved, firewall, QEMU guest agent,
  and Alloy; no failed systemd units.
- Alloy debug listener: loopback-only `127.0.0.1:12345`; no bm metrics listener
  or bm/Jito process exists.
- Rendered Alloy credential: `/run/secrets/rendered/alloy.env`, root-owned mode
  `0400`; sops-nix decrypted through the preserved host SSH age identity.
- Alloy after the second boot: active/running, `NRestarts=0`, no warning-level
  journal entries.
- Remote write after drain: `samples_total=33715`,
  `samples_failed_total=0`, `samples_pending=0`.
- A deliberate second operator reboot made SSH temporarily unreachable and then
  returned with boot ID `d44d940d-1dd0-4be7-992d-7d77332ce0af`; all critical
  checks above passed again.

## Residual

The collector has demonstrated successful queue drain to the configured Grafana
Cloud remote-write endpoint. This OpenCode session had no read-only Grafana
Viewer URL/token configured, so the read-side PromQL check
`up{job="node",instance="bm-eu-p1"} == 1` was not independently executed. That
query remains the final P1 telemetry acceptance check.

P1 remains unauthorized for bm replay: current `wip` has not passed the 32-GiB
memory-envelope gate. S1 remains unconfigured pending reset and fresh inventory.
