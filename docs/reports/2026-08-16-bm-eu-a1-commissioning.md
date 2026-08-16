# bm-eu-a1 initial commissioning

**Date:** 2026-08-16 UTC  
**Implementation:** `b0ea1b0`  
**A1 closure:** `/nix/store/hqnhyca1qphp7bk31536x7ydpjk6031c-nixos-system-bm-eu-a1-26.05.20260806.445d861`  
**P1 closure:** `/nix/store/p7di3nj4lslcc3n4ish5pfr549a8pjj1-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**F1 closure:** `/nix/store/x0mkvnhmx0ns20glqzw9ay5vv870k2d8-nixos-system-bm-eu-f1-26.05.20260806.445d861`  
**Result:** A1 installed and infrastructure-accepted; Agave start remains refused

## Preconditions

The complete Linux flake check and the exact P1, F1, and A1 closures built from
the clean committed tree. P1 was already clean-stopped and runtime-masked. Its
exact safe closure activated first and proved bm inactive,
`RefuseManualStart=yes`, no snapshot-qualification flags, no SSH forwards, and
the expected F1-only Jito and metrics firewall rules.

F1 then activated its exact closure. Jito remained active on UDP 8000 with P1,
D1, and A1 UDP 8002 in the destination list. Alloy remained active, its rendered
configuration validated with its installed binary, and the A1 node-exporter
target was present. The retired snapshot mounts were absent.

Immediately before erase, A1 again proved UEFI, MAC
`4a:9c:84:53:26:8b`, the stable disk path
`/dev/disk/by-path/virtio-pci-0000:00:10.0` resolving to the sole 2-TB
`/dev/vda`, and preserved Ed25519 fingerprint
`SHA256:Lfrob3puwH1Hz98n8+k4bKOex/fAmo649SQi9npFFmw`.

## Installation

The first `nixos-anywhere` invocation stopped before its destructive phase
because `-i` copied the passphrase-protected operator key into a noninteractive
temporary context. A read-only check proved the original Debian partition table
remained untouched. The retry omitted `-i`, used the already-loaded SSH agent
with `BatchMode=yes`, and retained `--copy-host-keys`, remote build, and full
logs.

Disko erased `/dev/vda`, installed systemd-boot, and created:

| Device | Size | Filesystem | Mount |
|---|---:|---|---|
| `/dev/vda1` | 1 GiB | vfat | `/boot`, mode mask `0077` |
| `/dev/vda2` | 32 GiB | swap | active, no resume |
| `/dev/vda3` | remainder | ext4 | `/`, `noatime`, 1% reserved |

SOPS imported the preserved host key as
`age18k8xy6mtxwexydhjs5dx4y80gdggqxnfv0mjapv7nhkspupepseq7s2szj` and
rendered the independent Agave identity root:`agave` mode `0440`.

## Acceptance

- Two successful NixOS boots changed boot IDs from
  `5b4f8f3f-5bd3-45fc-bbf1-bbcb4c71ae96` to
  `328defc4-3853-4a32-8aeb-730640d86699`.
- Both boots retained the exact closure, UEFI, host fingerprint, static IPv4
  `152.53.162.73/22`, static IPv6
  `2a0a:4cc0:c0:ca09:489c:84ff:fe53:268b/64`, and both default routes.
- The declared ext4/noatime root, 1-GiB ESP, and active 32-GiB swap matched the
  destructive plan. Initial root availability was approximately 2.0 TB.
- Agave `4.2.1` remained inactive and outside the boot target with
  `RefuseManualStart=yes`; no gossip, TVU, or RPC socket was present.
- The identity preflight ran successfully as `agave`, proving the decrypted
  keypair matches `8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv`. The
  250,000,000,000-byte free-space preflight also passed.
- Live firewall rules accepted TVU UDP 8002 only from F1, RPC TCP 8897 only from
  P1, and node-exporter TCP 9100 only from F1. Node-exporter and its textfile
  metrics were active; F1 fetched A1 metrics successfully before and after the
  second reboot.
- The second boot had zero failed systemd units. F1 Jito and Alloy remained
  active, and P1 bm remained inactive with manual starts refused.

This is infrastructure commissioning only. Agave has not joined gossip, consumed
F1 shreds, caught up, produced or retained snapshots, exercised restart reuse, or
served a qualified P1 transfer. Those provider-acceptance gates require a
separate committed `allowStart=true` authorization.
