# NixOS hosts

The repository-root flake declares P1, F1, and A1. D1 remains a manually
managed Debian development host. Every deployment uses an exact Git revision
and its committed `flake.lock`; never deploy a moving branch.

| Host | Role | IPv4 |
|---|---|---|
| `bm-eu-p1` | bm production/soak | `159.195.75.212` |
| `bm-eu-f1` | Jito fanout and Alloy collector | `159.195.49.63` |
| `bm-eu-a1` | non-voting Agave snapshot provider | `152.53.162.73` |
| `bm-eu-d1` | attended Debian development | `152.53.86.48` |

## Evaluation

Evaluate all target-system outputs before deployment:

```sh
nix flake check --all-systems --no-build
nix eval .#nixosConfigurations.bm-eu-p1.config.system.build.toplevel.drvPath
nix eval .#nixosConfigurations.bm-eu-f1.config.system.build.toplevel.drvPath
nix eval .#nixosConfigurations.bm-eu-a1.config.system.build.toplevel.drvPath
```

Build x86_64-linux checks on a Linux builder:

```sh
nix build .#checks.x86_64-linux.bm
nix build .#checks.x86_64-linux.jito-shredstream-proxy
nix build .#checks.x86_64-linux.agave-validator
nix build .#checks.x86_64-linux.agave-cli
nix build .#checks.x86_64-linux.alloy-config
nix build .#checks.x86_64-linux.host-policy
```

Do not use `path:.` for routine local evaluation. The Git-aware `.` reference
excludes ignored build output such as `target/` from the flake source.

## Secrets

`.sops.yaml` declares the exact host recipients. P1 and F1 share the approved
Solana identity only for P1 bm and F1 Jito. A1 has a separate non-voting Agave
identity. D1 has its own local identity and is not a SOPS recipient.

Never copy plaintext secrets between hosts, add D1 as a recipient, or deploy an
unencrypted identity from the repository.

## F1 ingress

F1 is the sole Jito proxy. Its pinned command forwards to:

```text
159.195.75.212:8001
152.53.86.48:8001
152.53.162.73:8002
```

F1 accepts Jito source traffic on UDP 8000 and centralizes Alloy remote write.
It scrapes P1 and D1 bm metrics plus A1 node/textfile metrics. F1 has one system
disk, no swap, no snapshot-cache service, and no snapshot-cache mounts.

Jito ShredStream is transitional and has an announced shutdown date of
2026-09-05. Do not assume availability after that date.

## P1 bm

P1 receives Jito shreds from F1 on public UDP 8001, advertises gossip on UDP
8002, uses repair UDP 9001, and exposes metrics TCP 9100 only to F1.

The declared bm service:

- builds the exact v0.1 workspace with Rust 1.97.1;
- uses the 4-GiB read cache;
- uses schema-v10 clean-shutdown-only persistence;
- has `Restart=no` and no memory watchdog;
- receives SIGINT and has ten minutes to publish its final checkpoint.

For the 48-hour acceptance, deploy the exact v0.1 revision, start from a fresh
A1-backed snapshot, and leave bm unattended. If it exits or OOMs, do not restart
it; preserve logs and metrics and classify the run as failed. If it survives,
send SIGINT, require successful final publication, then reopen and require
continued exact oracle matches.

## A1 provider

A1 packages stock Agave 4.2.1 at
`c4b48df969a9e4f121e14a389bd7bec34c752507`. It is non-voting and has no Geyser,
Yellowstone, Bigtable, transaction history, full RPC, bm, local Jito proxy, or
Alloy credential.

Network policy:

| Port | Access |
|---|---|
| UDP 8001 | public gossip |
| UDP 8002 | TVU from F1 only |
| TCP 8897 | private RPC/snapshot HTTP from P1 and D1 only |
| TCP 9100 | node/textfile metrics from F1 only |

Before calling A1 ready, require RPC health, both snapshot aliases, a compatible
full/incremental pair, useful D1 transfer throughput, stable service health, and
an A1-produced snapshot pair. Archives downloaded during bootstrap can test bm
compatibility but do not prove A1 snapshot production.

## D1 qualification

D1 is attended and has no repository-managed bm systemd service. Build an exact
revision with:

```sh
cargo build -p bm --release --locked
```

Until deterministic snapshot-peer support lands, download A1's full and
incremental archives manually, preserve their canonical `.tar.zst` filenames,
and require the incremental base slot to equal the full slot. Keep master copies
outside bm's archive directory because successful local extraction deletes its
inputs.

Use a fresh per-run archive directory and ledger. Require replay startup,
initial exact oracle matches, controlled shutdown, clean checkpoint publication,
reopen, and continued matching.

## Deployment safety

NixOS installation can erase the declared disk. Confirm the target host,
fingerprint, disk path, exact revision, and closure before running
`nixos-anywhere`. A1 installation must preserve/copy its SSH host key because
that key is also its SOPS age identity.

Activation of a closure whose service authorization changed is an operational
action, not a build test. Inspect `wantedBy`, `RefuseManualStart`, `ExecStart`,
firewall rules, secret ownership, and rendered Alloy configuration before every
activation.
