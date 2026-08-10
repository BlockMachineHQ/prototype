# bm-eu-d1 Debian commissioning

> **Subsequent status (2026-08-10):** The final capture-time statement that D1
> had no Alloy was superseded later that operating session by the separately
> validated [D1 Alloy configuration](2026-08-10-bm-eu-d1-alloy.md). Evidence was
> captured on 2026-08-09 UTC and published/indexed under 2026-08-10.

**Date:** 2026-08-09 UTC
**D1:** `152.53.86.48`, Debian 13, Linux 6.12.101, 12 vCPU, 31 GiB RAM
**P1 forwarding revision:** `63fbd53`
**P1 closure:** `/nix/store/lldkln5xd7xzgsylgqarzbk1vcwmjh39-nixos-system-bm-eu-p1-26.05.20260806.445d861`
**D1 bm source:** `54aea8b`
**D1 bm SHA-256:** `897d9faff0131e39a0d9eddfce3b5350d6891e7425c2765cf2c9e84983d0b1b3`

## Result

`bm-eu-d1` replaced the retired S1 development host with a deliberately minimal
Debian machine. It has lowercase key-only `bm` SSH access, passwordless sudo,
root/password SSH refusal, UTC/NTP, no swap, zero failed units, and nftables
allowing TCP 22, public bm gossip UDP 8002, public repair UDP 9001, and Jito UDP
8001 only from P1 (`159.195.75.212`). The provider's later 64-MiB sysctl override
was superseded by `zz-blockmachine-network.conf`; effective socket values after
reboot are 4-MiB defaults and 128-MiB maxima.

Rust 1.97.1, Agave CLI 4.1.2, tmux, and the bm native build dependencies are
installed. D1 generated independent gossip identity
`3Bd2eVU9Q6vmopB5w25TDM9CkVR7AAKpKBm9uWn2o3bi` at the standard mode-0600 path,
so it can run concurrently with P1 without repeating S1's duplicate-instance
failure. No repository secrets were synchronized. The release build under
`~/prototype` completed in 4m57s.

## P1 forwarding

Exact revision `63fbd53` changed the pinned P1 proxy destination argument to:

```text
--dest-ip-ports 127.0.0.1:8001,152.53.86.48:8001
```

Clean flake evaluation, the x86 host-policy assertion, and exact ExecStart
evaluation passed before activation. The attended switch restarted only Jito at
23:34:46 UTC: P1 bm retained PID 450845, its original active timestamp, and zero
restarts. Jito resumed as PID 620199 with successful heartbeats and zero failed
forwards. Its first complete 15-second report sent 318,596 packets from 300,648
received because successful forwards are counted per destination.

D1 captured 20 packets from P1 to UDP 8001 in milliseconds, with expected
1203/1228-byte payloads and zero kernel drops. This proves network delivery;
P1's UDP send-success counter alone would not.

## D1 launch

D1 bm started in tmux as PID 47016. Snapshot consensus selected full 438246140
plus incremental 438291752 from 20 peers; source `89.42.231.14:8899` probed at
12,474 KB/s and began the 118.6-GB pure-pipe stream. The manifest arrived at
23:36:22 UTC, all eight Jito sockets bound `152.53.86.48:8001`, and the spool
anchored at tip 438291939 with epoch 1014/1015 leaders. Initial ingest reached
slot 438292023 with 51 complete resident slots; prefilter, sigverify, decode, and
prefetch-fault drop counters were zero.

P1 remained phase 9 with bank-hash mismatches, repair handoff drops, and prefetch
faults zero after the proxy restart. This is host, forwarding, and launch
acceptance only. D1 snapshot completion, replay, fidelity, catch-up, memory,
shutdown/resume, boundary, soak, and every promotion gate remain open. D1 has no
local Jito proxy, Alloy, Nix, or bm systemd service; tmux operation is an explicit
development-host choice and bm must receive Ctrl-C before reboot or session
termination.
