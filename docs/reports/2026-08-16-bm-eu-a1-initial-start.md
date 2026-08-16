# bm-eu-a1 initial Agave start

**Date:** 2026-08-16 UTC  
**Start authorization:** `1335b9d`  
**Nix-daemon correction:** `ebe5c68`  
**A1 closure:** `/nix/store/0lw4wdw97r93i5xi1gfwzpan83c8jrf8-nixos-system-bm-eu-a1-26.05.20260806.445d861`  
**Start time:** 2026-08-16 12:34:20 UTC  
**Result:** Agave started and entered snapshot bootstrap; provider acceptance remains open

## Activation Correction

The first activation attempt did not copy or activate the start-authorized
closure. A1's declared `fs.nr_open=1,000,000` was lower than Nix 2.34's
`nix-daemon.service` `LimitNOFILE=1,048,576`; socket activation therefore failed
at systemd's LIMITS step with `status=205/LIMITS`. Agave remained inactive on the
closed generation.

Commit `ebe5c68` raises the declared floor to 1,048,576 and adds a host-policy
assertion. Applying the same value at runtime restored the daemon. The direct
P1-to-A1 Nix copy then reached A1's signature policy but correctly rejected P1's
unsigned local outputs. Rather than weakening persistent trust policy, the eight
changed paths were exported from the checked P1 closure and imported through
root on A1. Dry activation showed only the expected sysctl restart before the
exact profile switched successfully.

## Initial Start

Both `ExecStartPre` programs succeeded: the decrypted identity matched
`8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv`, and more than the required
250,000,000,000 bytes were free. Agave 4.2.1 started with no voting, XDP disabled,
private RPC, and zero systemd restarts.

The startup socket report placed public gossip on UDP/TCP 8001 and TVU receive
exactly on `152.53.162.73:8002`. Other dynamic UDP sockets occupied 8003-8018 but
remain blocked by the host firewall. The F1-only TVU rule advanced to 19,329,237
packets and 24,025,353,301 bytes during the first three minutes. F1 Jito remained
active and reported zero failed forwards.

Gossip reached approximately 2,984 nodes and found all four configured known
validators advertising highest snapshot slot 439642207. Genesis downloaded and
validated. The first snapshot source fell below Agave's built-in 10 MiB/s floor
at 9,713,420 bytes/s and was rejected. The retry remained active and grew its
temporary archive to 4.2 GiB by 12:38 UTC.

At that capture:

- `agave-validator.service` was active for 3m48s with zero restarts.
- Host memory use was approximately 1.1 GiB with 61 GiB available and zero swap.
- Root use was 12 GiB of 2.0 TiB; the snapshot directory held 4.2 GiB.
- Node-exporter and A1 textfile metrics remained reachable from F1.
- `bm_agave_service_up` was 1. RPC health and slot remained 0 because bootstrap
  had not completed and TCP 8897 was not yet listening.
- P1 bm remained intentionally inactive and start-refused.

This establishes only correct initial start, gossip discovery, socket placement,
F1 delivery, source rejection, and active snapshot transfer. Full download and
unpack, catch-up, RPC health, snapshot production/retention, clean restart reuse,
memory/swap/disk peaks, and an attributed P1 transfer remain open.
