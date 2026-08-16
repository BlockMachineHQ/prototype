# Fleet host operations

BlockMachine operates four Nuremberg Netcup hosts with deliberately
different management models:

| Host | Role | Address | Management |
|---|---|---|---|
| `bm-eu-p1` | production | `159.195.75.212` | pinned NixOS flake |
| `bm-eu-f1` | regional fanout | `159.195.49.63` | pinned NixOS flake |
| `bm-eu-a1` | Agave snapshot provider | `152.53.162.73` | pinned NixOS flake |
| `bm-eu-d1` | development | `152.53.86.48` | manual Debian |

P1, F1, and A1 are declared by the repository-root Nix flake. D1 is a minimal
Debian development host: it has no NixOS host output, repository-managed bm
service, or local Jito proxy. Historical reports retain earlier names and host
descriptions as evidence; they are not current operating instructions.

The shared Netcup KVM module pins Linux 6.12 LTS and gives UDP sockets 4 MiB by
default with 128 MiB maxima. This is measured P1 policy, not a generic validator
tuning bundle. D1 applies the same measured values through Debian sysctl policy.

## NixOS evaluation

The local operator machine is Apple silicon while P1, F1, and A1 are x86_64 Linux.
Evaluate locally and build deployment closures on P1:

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --all-systems --no-build .
```

Keep the Git-aware `.` reference for local checkouts. `path:.` bypasses Git's
ignore filtering and can copy the local `target/` tree into `/nix/store`.

Every install or deployment uses a clean, exact Git revision and its committed
`flake.lock`. Branch names are not deployment identities.

## Secrets and identities

The Grafana Cloud token lives only in SOPS-encrypted `secrets/alloy.yaml` under
`gcloud_rw_api_key`. The approved Solana identity lives only in
`secrets/solana-identity.yaml` under `identity_json`. Both files are encrypted to
the operator recovery key and P1/F1's preserved SSH host keys. Never put plaintext
credentials in Git, Nix expressions, command arguments, or shell history.

The NixOS modules materialize runtime-only files under `/run`. The Solana
identity is group-readable only by P1 bm or F1 Jito.
Rotation is an encrypted secret update followed by an exact P1 deployment;
never copy the plaintext keypair onto P1.

A1 has a separate identity in `secrets/agave-identity-a1.yaml`. It is encrypted
only to the operator recovery key and A1's preserved SSH host key, not to P1 or
F1. sops-nix renders it root:`agave` mode `0440`. A1 receives no Alloy secret or
Grafana credential; F1 scrapes A1's source-restricted node-exporter endpoint.

D1 is intentionally outside that secret domain. It has an independent Solana
identity at `~/.config/solana/id.json`, mode `0600`, so P1 and D1 may run
concurrently. D1 has no Alloy installation or Grafana credential. Do not
synchronize `secrets/` to D1 or replace its identity with P1's identity.

## Build and deploy P1

The flake builds bm with pinned Rust 1.97.1, Agave validator 4.2.1 with pinned
Rust 1.96.1, and the BlockMachine-hardened Jito
proxy with pinned Rust 1.84.1. The proxy source is the public fork at exact
commit `7b897c296c92052534b444f2301cfae1334d4445`, including its pinned protobuf
submodule. P1 has no Git checkout and never runs `git pull`; the operator deploys
the closure of an exact committed flake revision.

Evaluate locally, then build and activate on P1:

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --all-systems --no-build .

nixos-rebuild switch \
  --flake .#bm-eu-p1 \
  --target-host bm@159.195.75.212 \
  --build-host bm@159.195.75.212 \
  --use-remote-sudo
```

The F1 Jito unit authenticates with the approved identity, receives Frankfurt
and Amsterdam streams on public UDP `8000`, and forwards each deduplicated shred
to both destinations:

```text
159.195.75.212:8001,152.53.86.48:8001,152.53.162.73:8002
```

F1's firewall source-restricts UDP `8000` to Jito's published addresses. P1 and
D1 accept UDP `8001` only from F1. A1 accepts raw Jito shreds on stock Agave's
TVU receive socket, UDP `8002`, only from F1. P1 exposes TCP `9100` only to F1.

`blockmachine.runtime.allowBmStart = false` removes bm from the boot target and
sets systemd `RefuseManualStart=true`. Changing it is an explicit committed
authorization. Do not authorize bm before the 32-GiB memory gate passes unless
the operator explicitly accepts and records the guard or unguarded OOM risk. bm
never auto-restarts; systemd sends SIGINT and allows ten minutes for the final
checkpoint. If that deadline is exceeded, the dirty marker forces a fresh
network snapshot on the next start.

Jito ShredStream's published shutdown date is 2026-09-05. This configuration is
transitional and provides no ingress continuity beyond that date.

## Commission F1

F1 is a UEFI NixOS host dedicated to Jito fanout and Alloy. Netcup exposes no
serial-backed `by-id` entry for the system disk, so the declaration pins
`/dev/disk/by-path/virtio-pci-0000:00:10.0`. A fresh install erases that disk and
creates a 1-GiB ESP plus one ext4 root filesystem with no swap. No second disk or
snapshot filesystem is declared.

The retired snapshot-cache experiment was commissioned with a second disk and
additional cache partitions. That disk and its cache data have since been
removed. F1 now physically has only
`/dev/disk/by-path/virtio-pci-0000:00:10.0`; there is no `/dev/vdb`, snapshot
mount, or swap. Historical reports retain the two-disk installation because it
was accurate at commissioning time.

Before activation require healthy Jito and Alloy. After activation verify that
`bm-snap.service`, TCP `8080`, UDP `8002`, the local `9101` scrape target, and
`/var/lib/bm-fanout/snapshots/{a,b}` mounts are absent while Jito still receives
on source-restricted UDP `8000`, forwards to P1/D1, and Alloy still scrapes both
bm targets.

The install erases the declared system disk. Verify SSH fingerprint
`SHA256:opb+MEeMZusZuLP/LZvmqj6b6KLmx/d8LEbol6m7YtU`, then run:

```sh
nix run .#nixos-anywhere -- \
  --flake .#bm-eu-f1 \
  --target-host root@159.195.49.63 \
  --build-on-remote \
  --copy-host-keys \
  --print-build-logs \
  -i ~/.ssh/bm
```

## Commission A1

A1 is a Netcup RS 8000 G12 KVM with 16 AMD EPYC 9645 vCPUs, 64 GB RAM, UEFI,
and one 2-TB VirtIO disk at
`/dev/disk/by-path/virtio-pci-0000:00:10.0`. The destructive Disko plan is:

| Partition | Size | Type / mount |
|---|---:|---|
| ESP | 1 GiB | GPT `EF00`, vfat at `/boot`, `umask=0077` |
| swap | 32 GiB | Linux swap, no hibernation resume |
| root | remaining disk | ext4 label `bm-a1-root`, `/`, `noatime`, 1% reserved |

Agave state is under `/var/lib/agave`, with separate `ledger`, `accounts`,
`accounts-index`, and `snapshots` directories. A pre-start check requires at
least 250,000,000,000 bytes free. There is no systemd memory limit; swap uses
`vm.swappiness=10` and `vm.vfs_cache_pressure=50`.

The package is stock upstream Agave `v4.2.1` at
`c4b48df969a9e4f121e14a389bd7bec34c752507`, compiled from fixed source and
Cargo-vendor hashes with Rust 1.96.1. The output contains only
`agave-validator`. A1 is non-voting, has no Geyser/Yellowstone, Bigtable,
transaction history, full RPC, bm, Jito proxy, or Alloy.

The initial closure deliberately sets
`blockmachine.agaveSnapshotProvider.allowStart = false`. This leaves Agave out
of the boot target and sets `RefuseManualStart=true`. Install that closure first,
then verify disks, swap, dual-stack networking, firewall, secret rendering,
node-exporter, and F1 scraping before committing a separate start authorization.

Before installing A1, activate the same exact committed revision on P1 and F1.
P1 must go first. The declarative start gate does not stop an already-running
unit, so cleanly stop and runtime-mask bm before activation. If bm was active,
require the shutdown log to contain `store checkpoint persisted (clean exit)`;
an absent clean-checkpoint line blocks commissioning. The new closure sets
`allowBmStart=false`, removes all snapshot qualification arguments from
`ExecStart`, and makes manual starts fail. Then activate F1 so the sole Jito
proxy includes A1 UDP 8002 and the sole centralized Alloy instance includes A1
node-exporter. Verify P1 remains inactive with no localhost forwards, then verify
F1 Jito and Alloy are healthy before proceeding:

```sh
ssh bm@159.195.75.212 '
  set -eu
  if systemctl is-active --quiet bm.service; then
    since=$(date --iso-8601=seconds)
    sudo systemctl stop bm.service
    sudo journalctl -u bm.service --since "$since" --no-pager \
      | grep -F "store checkpoint persisted (clean exit)"
  fi
  test "$(systemctl is-active bm.service)" = inactive
  sudo systemctl mask --runtime bm.service
'

nixos-rebuild switch \
  --flake .#bm-eu-p1 \
  --target-host bm@159.195.75.212 \
  --build-host bm@159.195.75.212 \
  --use-remote-sudo

nixos-rebuild switch \
  --flake .#bm-eu-f1 \
  --target-host bm@159.195.49.63 \
  --build-host bm@159.195.49.63 \
  --use-remote-sudo

test "$(ssh bm@159.195.75.212 systemctl is-active bm.service)" = inactive
test "$(ssh bm@159.195.75.212 systemctl show bm.service -P RefuseManualStart)" = yes
```

A1's public/restricted surface is:

| Port | Policy |
|---|---|
| TCP 22 | key-only SSH |
| UDP 8001 | public Agave gossip |
| UDP 8002 | TVU receive, accepted only from F1 `159.195.49.63` |
| TCP 8897 | private RPC/snapshot HTTP, accepted only from P1 `159.195.75.212` and D1 `152.53.86.48` |
| TCP 9100 | node-exporter, accepted only from F1 |
| TCP 8898 and UDP 8003-8031 | bound internally as needed but not publicly accepted |

Agave uses `--dynamic-port-range 8002-8032`; v4.2.1 allocates TVU first from
the lowest available port. Nevertheless, acceptance must inspect the startup
`Bound all network sockets` report and prove the actual TVU receive socket is
`152.53.162.73:8002`. `--public-tvu-address` is advertisement, not bind
enforcement. XDP stays disabled and the service has an empty capability bounding
set. Graceful service stop uses the ledger-local `agave-validator exit --force`
admin RPC; SIGINT is only systemd's fallback signal.

Before destructive installation, verify the live ED25519 fingerprint is exactly
`SHA256:Lfrob3puwH1Hz98n8+k4bKOex/fAmo649SQi9npFFmw`. After reviewing the exact
diff, evaluated closure, checks, and partition plan, the approval-gated command
is:

```sh
nix run .#nixos-anywhere -- \
  --flake .#bm-eu-a1 \
  --target-host root@152.53.162.73 \
  --build-on-remote \
  --copy-host-keys \
  --print-build-logs \
  -i /Users/aniket/.ssh/bm
```

`--copy-host-keys` is mandatory because A1's preserved ED25519 host key is also
its SOPS age identity. Require two successful reboots and record exact revision,
closure, IPv4/IPv6, firmware and filesystem state, swap, firewall/listeners,
TVU source, tip distance, RPC health, memory/swap peaks, snapshot slots and
retention, restart reuse, F1 scrape continuity, and P1 transfer performance.

After A1 has produced a new full and incremental snapshot, keep bm stopped and
measure the provider independently from P1 and D1. Run serialized bounded HTTP
transfers of `/snapshot.tar.bz2` and `/incremental-snapshot.tar.bz2` to
`/dev/null`; record each archive size, sampled bytes, sustained rate, projected
duration, and whether the full projection satisfies bm's 30-minute qualification
ceiling and 35-minute active-transfer watchdog. This is a network-only bootstrap
estimate: extraction, base-index construction, and store-open time remain
unmeasured. Do not populate either host's bm ledger during provider acceptance.

## Commission P1

P1 is a legacy-BIOS KVM guest with one 1-TiB VirtIO disk. Its committed layout
erases `/dev/vda`, creates a GPT BIOS-GRUB partition, and uses the remainder as
one ext4 root filesystem with no swap.

Install the operator key in the disposable Debian root account, verify key
access, inspect the exact host and storage modules, and then run only with
explicit destructive-install authorization:

```sh
nix run .#nixos-anywhere -- \
  --flake .#bm-eu-p1 \
  --target-host root@159.195.75.212 \
  --build-on-remote \
  --copy-host-keys \
  --print-build-logs \
  -i ~/.ssh/bm
```

`--copy-host-keys` preserves SSH trust continuity and P1's age identity. Verify
both address families, DNS, routes, GRUB, ext4, zero swap, passwordless sudo,
QEMU guest support, Alloy, and a second reboot. Root SSH and password
authentication must fail. In Grafana require:

```promql
up{job="integrations/unix",instance="bm-eu-p1",environment="production"} == 1
```

When bm is authorized and active, also require:

```promql
up{job="bm",instance="bm-eu-p1",environment="production"} == 1
```

## Operate D1

D1 is Debian 13 with key-only lowercase `bm` SSH access, passwordless sudo,
root/password SSH refusal, UTC/NTP, no swap, and nftables. Its allowed network
surface is TCP `22`, public gossip UDP `8002`, public repair UDP `9001`, Jito
UDP `8001` only from F1, and bm metrics TCP `9100` only from F1. Rust 1.97.1, Agave CLI 4.1.2, tmux,
and bm's native build dependencies are installed.

There is no repository deployment script for D1. Synchronize only the intended
tracked/non-ignored source set to `~/prototype`, exclude `secrets/` and build
outputs, record the exact source revision, and build the locked release binary:

```sh
cargo build -p bm --release --locked
```

D1 receives Jito packets directly from F1, so bm binds the public D1 address
rather than loopback:

```sh
RUST_LOG=info target/release/bm \
  --identity ~/.config/solana/id.json \
  --gossip-host 152.53.86.48:8002 \
  --ingress jito \
  --jito-bind 152.53.86.48:8001 \
  --repair-port 9001 \
  --read-cache-bytes 4294967296 \
  --metrics-bind 152.53.86.48:9100
```

Run bm inside an attended tmux session. There is no bm systemd unit or automatic
restart. Send Ctrl-C and wait for the controlled-shutdown checkpoint before
rebooting D1, terminating the session, replacing the binary, or discarding the
host. A crash or interrupted shutdown leaves a dirty store that must be rebuilt
from a fresh network snapshot.

## D1 metrics

D1 has no Alloy package, service, configuration, credential, process, or
listener. F1 scrapes D1 bm at `152.53.86.48:9100` while an attended development
run is active. D1's nftables policy permits that TCP port only from F1.

```promql
up{job="bm",instance="bm-eu-d1",environment="development"} == 1
```

The series is written by F1 Alloy. The only repository-managed D1 host-policy
artifact is `ops/d1/nftables.conf`; D1 is never added to the flake or SOPS
recipients. There is no D1 node-metrics exporter after Alloy removal.

Installing or operating either host does not close or override the 32-GiB
production memory gate recorded in `PROGRESS.md`.
