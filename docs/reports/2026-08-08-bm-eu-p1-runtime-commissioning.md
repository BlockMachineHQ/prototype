# bm-eu-p1 gated runtime commissioning

**Date:** 2026-08-08  
**Runtime commits:** `ddbf867`, `11ce4c6`, `797ff39`  
**Active closure:** `/nix/store/wkmmlrbc7bix8m1hih3w4vvxcbw1va86-nixos-system-bm-eu-p1-26.05.20260806.445d861`  
**Result:** Jito active and receiving; bm installed but start-refused

## Configuration

- bm is built with pinned Rust 1.97.1 from the committed workspace source.
- Jito is built with pinned Rust 1.84.1 from the hardened public fork at
  `7b897c296c92052534b444f2301cfae1334d4445`, including its exact protobuf
  submodule and the crossbeam-channel hardening.
- Fleet identity `LGQ9sTXQ95VQBoPtzySwjDYnLKs31uhPKectG5SSjM1` is stored once
  in `secrets/solana-identity.yaml`. P1 renders it under `/run/secrets`,
  root:`blockmachine-identity`, mode `0440`.
- Jito receives Frankfurt and Amsterdam on public UDP `8000` and forwards to
  `127.0.0.1:8001`. Its inbound firewall permits only Jito's published source
  addresses.
- bm is configured for Jito loopback ingress, gossip UDP `8002`, repair UDP
  `9001`, loopback metrics TCP `9100`, and the portable 4-GiB read cache. The
  open memory gate keeps `allowBmStart=false`, which removes it from the boot
  target and sets systemd `RefuseManualStart=yes`; `Restart=no` remains set.

## Corrections

The first activation selected the operator's default Solana identity
`4zSV…8oqh`; Jito rejected it as unauthorized and received zero shreds. The
proxy was stopped, the fleet secret was replaced from the intended identity,
and the second activation rendered bytes whose SHA-256 exactly matched the
operator source:
`8aaf0dc1d92b62ed8fae64fe18142ef72e3121c5d07539822d6ec4280c24de7d`.

The second activation authenticated and sent successful heartbeats, while
tcpdump saw live packets from documented Frankfurt addresses but the proxy
counter stayed zero. P1 uses NixOS's iptables firewall backend; the original
`extraInputRules` declaration was nftables-only and therefore inert. Temporary
source-specific iptables accepts immediately produced 22k-40k packets/s. Commit
`797ff39` replaced the inert declaration with idempotent source-specific
iptables rules.

## Acceptance

- Exact closure build: passed on P1.
- Package hashes:
  - bm: `1042450c9d494fc41d2a6dcfd824cebb525d7aeaab2169777b840248c91872f2`
  - Jito: `000effeac9ab716b13a5bf39ba25c67c2ab30ac944f0581d320f7df0ca81d6f2`
- Correct identity decryption and byte-for-byte hash check: passed.
- Jito authorization and heartbeat: passed; failed heartbeat count zero.
- Declarative firewall: all 21 source rules present; the two active Frankfurt
  sources had rising counters after activation and reboot.
- Jito receive after reboot: roughly 490k-520k packets per 15-second interval,
  183k-189k unique shreds forwarded, zero forward failures.
- Jito systemd state: active/running, `NRestarts=0`.
- bm systemd state: inactive/dead, `RefuseManualStart=yes`, `NRestarts=0`.
- Alloy: active.
- Failed units: none.
- Reboot acceptance: passed on boot ID
  `e34945a1-a920-479d-b77f-8a78c31d751d`; the exact closure remained the system
  profile, SOPS re-rendered the matching identity, firewall counters advanced,
  Jito resumed immediately, and bm stayed stopped.
- Post-reboot host headroom: about 30 GiB available memory, no swap, 978 GiB
  root-disk free.

## Residual

No bm replay process was started, so this is package/service/gating evidence,
not replay, fidelity, memory-envelope, restart, or epoch-boundary evidence. The
32-GiB memory gate remains open. Grafana read-side verification still needs a
Viewer credential, and S1 still needs fresh inventory and commissioning. Jito
ShredStream's published shutdown date remains 2026-09-05; this deployment does
not provide ingress continuity after that date.
