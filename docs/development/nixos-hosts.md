# Fleet host operations

BlockMachine operates three Nuremberg Netcup hosts with deliberately
different management models:

| Host | Role | Address | Management |
|---|---|---|---|
| `bm-eu-p1` | production | `159.195.75.212` | pinned NixOS flake |
| `bm-eu-f1` | regional fanout | `159.195.49.63` | pinned NixOS flake |
| `bm-eu-d1` | development | `152.53.86.48` | manual Debian |

P1 and F1 are the only hosts declared by the repository-root Nix flake. D1 is a minimal
Debian development host: it has no NixOS host output, repository-managed bm
service, or local Jito proxy. Historical reports retain earlier names and host
descriptions as evidence; they are not current operating instructions.

The shared Netcup KVM module pins Linux 6.12 LTS and gives UDP sockets 4 MiB by
default with 128 MiB maxima. This is measured P1 policy, not a generic validator
tuning bundle. D1 applies the same measured values through Debian sysctl policy.

## NixOS evaluation

The local operator machine is Apple silicon while P1 and F1 are x86_64 Linux.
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
identity is group-readable only by P1 bm or F1 Jito; bm-snap generates and
durably keeps its own independent identity under `/var/lib/bm-fanout`.
Rotation is an encrypted secret update followed by an exact P1 deployment;
never copy the plaintext keypair onto P1.

D1 is intentionally outside that secret domain. It has an independent Solana
identity at `~/.config/solana/id.json`, mode `0600`, so P1 and D1 may run
concurrently. D1 has no Alloy installation or Grafana credential. Do not
synchronize `secrets/` to D1 or replace its identity with P1's identity.

## Build and deploy P1

The flake builds bm with pinned Rust 1.97.1 and the BlockMachine-hardened Jito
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
159.195.75.212:8001,152.53.86.48:8001
```

F1's firewall source-restricts UDP `8000` to Jito's published addresses. P1 and
D1 accept UDP `8001` only from F1. P1 exposes TCP `9100` only to F1.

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

F1 is UEFI with two independent VirtIO disks. Netcup exposes no serial-backed
`by-id` entries, so the declaration pins stable PCI paths and installation must
verify their capacities immediately before erase:

| Device | Capacity | Layout |
|---|---:|---|
| `/dev/disk/by-path/virtio-pci-0000:00:10.0` | 256 GiB | 1-GiB ESP, 32-GiB root, remainder generation A |
| `/dev/disk/by-path/virtio-pci-0000:00:11.0` | 192 GiB | generation B |

Both generation filesystems are independent ext4 mounts under
`/var/lib/bm-fanout/snapshots/{a,b}` with no RAID, LVM, or swap. Missing data
does not block recovery boot, but `bm-snap.service` requires both mounts.

`bm-snap` continuously expands its gossip-derived snapshot inventory and waits
for a sustained-fast source; it never degrades to a peer projected to exceed the
30-minute archive limit. A complete generation is downloaded to the inactive
mount, BLAKE3-recorded and fsynced, then atomically published on fleet-only TCP
`8080`. The old generation remains available by immutable filename for at least
45 minutes and while an HTTP handler still leases it. `/health` proves the daemon
is live; `/ready` requires a published pair. F1 Alloy scrapes daemon metrics from
`127.0.0.1:9101`.

For the first deployment, activate F1 before changing either replay host.
Acceptance order is:

1. Confirm both mounts, zero swap, and healthy Jito/Alloy before changing the
   snapshot service.
2. Activate the exact revision and verify `bm-snap.service`, `/health`, the
   initially not-ready `/ready`, identity mode `0600`, and local metrics.
3. Observe expanding inventory and fast-only qualification through one complete
   A publication; archive the selected source, projected/actual duration, names,
   lengths, digests, generation metadata, pointer, and available disk bytes.
4. Verify aliases and immutable GET/HEAD, then complete A→B rotation while the
   retired generation remains available through grace and an open connection.
5. Reboot F1 and prove active recovery. Repeat retired-generation loss/corruption
   isolation only against the retired mount; never damage the sole active copy.
6. Synchronize the exact tracked source set to manual Debian D1, build the locked
   release binary, and perform the first attended fresh bootstrap there. Require
   selection evidence showing F1 competed as a normal `--snapshot-peer`, plus
   early Jito spool startup, handoff, and repair-driven replay advancement.
7. Keep P1 on its current closure until D1 passes. Deploy P1 only as the
   subsequent production acceptance step.

Waiting for a qualified source is expected and preferable to a multi-hour
download. A source projected above 30 minutes must not begin transferring; a
committed transfer may survive brief slow windows but must stop at the default
35-minute total ceiling.

The install erases both disks. Verify SSH fingerprint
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
  --snapshot-peer http://159.195.49.63:8080 \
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
