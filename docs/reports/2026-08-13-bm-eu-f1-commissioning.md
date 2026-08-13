# bm-eu-f1 commissioning and fleet cutover

> **Subsequent status (2026-08-13 14:16 UTC):** D1 Alloy was removed after this
> capture. D1 now has no Alloy unit, binary, config, process, credential, or
> listener. The statements below describing D1 Alloy remain unchanged as
> capture-time evidence; current operations are in the runbook and PROGRESS.md.

**Date:** 2026-08-13 UTC  
**Implementation:** `e1f1b69`; Alloy correction `a732462`  
**F1 closure:** `/nix/store/d8mlbi6nh6sbz4757m2jd344flm1kjsy-nixos-system-bm-eu-f1-26.05.20260806.445d861`  
**P1 closure:** `/nix/store/jmfwclv81l58kdspgi25qrpp4cpl5vsn-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**Result:** F1 commissioned; sole Jito and centralized bm scrape cut over

## Installation

Read-only inventory established F1 as a four-vCPU/eight-GiB Netcup KVM guest
using UEFI, MAC `8a:b6:bf:16:2b:30`, and two VirtIO disks without serial-backed
`by-id` entries. The committed declaration therefore pins PCI paths and exact
capacities. Immediately before erase, the paths again resolved to the expected
256-GiB `/dev/vda` and 192-GiB `/dev/vdb`; the preserved Ed25519 fingerprint was
`SHA256:opb+MEeMZusZuLP/LZvmqj6b6KLmx/d8LEbol6m7YtU`.

The first installer invocation stopped before connection because the copied
operator key was passphrase protected. A one-time unencrypted installer key was
then authorized through the existing agent-backed root session. Exact
`e1f1b69` erased both disks, installed systemd-boot, copied the host keys, and
rendered both SOPS secrets through F1's preserved age identity. The one-time
private key was deleted immediately after boot; declared root SSH refusal was
then verified.

The final layout is:

| Device | Filesystem | Mount |
|---|---|---|
| `/dev/vda1`, 1 GiB | vfat | `/boot` |
| `/dev/vda2`, 32 GiB | ext4 `bm-f1-root` | `/` |
| `/dev/vda3`, 239.4 GB | ext4 `bm-snapshot-a` | `/var/lib/bm-fanout/snapshots/a` |
| `/dev/vdb1`, 206.2 GB | ext4 `bm-snapshot-b` | `/var/lib/bm-fanout/snapshots/b` |

There is no RAID, LVM, or swap. Both generation mounts are independent and
owned by `bm-fanout:bm-fanout` mode `0750`.

## Correction

The first boot exposed that `builtins.toJSON` produced JSON object syntax that
Alloy does not accept. Alloy restarted while Jito and the placeholder were
healthy. F1 Jito was stopped before the fleet cutover, native Alloy object
rendering was implemented, parsed and validated with F1's installed Alloy, and
committed as `a732462`. The corrected exact closure activated with Alloy ready
and zero current restarts. P1 and D1 had not changed before that correction.

## Cutover

D1 remained manual Debian 13 throughout. Its root-owned intended-state files
now retain local node/self Alloy telemetry, remove its local bm scrape, and
allow Jito UDP `8001` plus bm metrics TCP `9100` only from F1. D1 Alloy retained
its PID and zero restarts. D1 bm was already stopped with no listener or tmux
session, so its centralized bm target correctly remains down until the next
attended development launch.

P1 switched to its bm-only closure. The old bm received systemd SIGINT; because
the interrupted snapshot bootstrap had no resumable store, the new process
correctly started a fresh snapshot. P1's old Jito unit is absent. P1 bm binds
`159.195.75.212:8001` and `159.195.75.212:9100`; both firewall accepts name F1
as their sole source. P1 Alloy no longer has a local bm scrape.

F1 Jito then started as the sole proxy. D1-first packet capture immediately saw
20 packets from F1 with expected 1203/1228-byte payloads and zero kernel drops.
P1's F1-only UDP counter subsequently rose by 52,709 packets in five seconds;
bm's ingest tip and decode heartbeat advanced. A post-reboot proxy interval
reported 574,757 received, 408,804 successful destination forwards, zero failed
forwards, one successful heartbeat, and zero failed heartbeats.

## Acceptance

- Exact committed F1/P1 closures and host-policy built natively on P1.
- F1 UEFI/systemd-boot, static dual-stack networking, DNS, key-only operator
  SSH, root/password refusal, preserved host fingerprint, and zero failed units
  passed.
- `jito_identity` is root:`jito-shredstream` mode `0440`; Alloy's rendered
  credential is root-only mode `0400`; bm-fanout belongs to neither secret group.
- `bm-fanout` is restricted to `AF_UNIX` plus `IPAddressDeny=any`, checks both
  independent mounts, logs that snapshot behavior is deferred, and remains
  alive without a listener.
- With generation B unavailable, bm-fanout could not run while Jito and Alloy
  remained active. Restoring the original ext4 mount restored bm-fanout.
- F1 Alloy is ready, reaches P1 bm directly, and reports zero target-sync,
  duplicate-timestamp, out-of-order, sample-limit, and WAL-checkpoint failures.
- D1 Alloy remains node-only, ready, PID-stable, and zero-restart. D1 bm is
  intentionally stopped, so no live D1 bm scrape claim is made.
- Two controlled F1 reboots changed boot IDs to
  `525e8fa3-2bc0-40a5-aea6-1015e757a996` then
  `6cf986ea-1f6d-4ae9-829e-73bd8084165c`. After each, exact closure, UEFI,
  mounts, zero swap, firewall, secrets, and all three services passed with zero
  restarts.

F1 does not run bm or decide protocol correctness. P1/D1 retain shred
verification, independent repair, fork choice, replay, bank-hash verification,
and checkpoint authorization. Snapshot acquisition/rotation/serving and the
compiled fanout remain deferred.
