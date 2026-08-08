# Reproducible NixOS hosts

BlockMachine hosts are installed and managed from the pinned flake at the
repository root. Shared policy lives under `nix/modules/`, storage layouts under
`nix/storage/`, environment roles under `nix/roles/`, and irreducibly
host-specific hardware and networking under `nix/hosts/<hostname>/`.

The active host names are:

| Host | Role | Address |
|---|---|---|
| `bm-eu-p1` | production | `159.195.75.212` |
| `bm-eu-s1` | staging | `152.53.86.48` |

Both hosts are declared from independently captured inventory. They share the
BIOS/GPT/ext4 storage profile and common security policy, but each host owns its
network facts. P1 is an immutable production closure; S1 is a development host
whose bm source and binary are intentionally mutable outside the Nix store.

The shared Netcup KVM profile pins Linux 6.12 LTS and gives UDP sockets 4 MiB by
default with 128 MiB maxima. This is measured fleet policy, not a generic
validator-tuning bundle: the S1 kernel A/B found equivalent CPU capacity, a
2.43x fresh-allocation sequential-write advantage over Linux 6.18, and zero new
local receive-buffer errors after the socket change. Scheduler, rotational,
backlog, and explicit read-ahead overrides remain absent because the same test
did not establish a net benefit for them.

## Evaluate

The local operator machine is Apple silicon while the servers are x86_64 Linux.
Evaluation is local; installation closure builds run on the remote installer.

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --no-build .
```

Keep the Git-aware `.` reference for local checkouts. `path:.` bypasses Git's
ignore filtering and can copy the local `target/` tree into `/nix/store`.

Every install or deployment uses a clean, exact Git revision and its committed
`flake.lock`. Branch names are not deployment identities.

## Secrets

Alloy's Grafana Cloud token lives only in SOPS-encrypted `secrets/alloy.yaml`
under the key `gcloud_rw_api_key`. P1's approved Solana identity lives only in
`secrets/solana-identity.yaml` under `identity_json`. Both are encrypted to an
operator recovery key and to each enabled host's preserved SSH host key. Never
put plaintext credentials in Git, Nix expressions, command arguments, or shell
history.

When adding a host, convert its preserved ED25519 SSH host key to an age
recipient, add it to both rules in `.sops.yaml`, then run:

```sh
sops updatekeys secrets/alloy.yaml
sops updatekeys secrets/solana-identity.yaml
```

The NixOS Alloy module materializes a root-only environment file in `/run`.
Alloy remote-writes node metrics with stable `instance`, `environment`,
`region`, and `provider` labels. The bm scrape remains disabled until the bm
service is declared and binds `127.0.0.1:9100`.

The BlockMachine runtime module materializes the fleet-wide Solana keypair under
`/run/secrets`, mode `0440`, for only the `bm-runtime` and `jito-shredstream`
service users. Both services use the same approved public identity. Rotation is
an encrypted secret update followed by an exact NixOS deployment; never copy a
plaintext keypair onto P1.

Because P1 and S1 receive that same identity, never overlap `bm.service` and
`bm-dev.service` across the two hosts. Agave treats the second gossip instance
as a duplicate validator identity and terminates an instance. Before starting
either bm service, verify the other host's bm service is inactive. The two Jito
proxy services may remain active concurrently.

S1 instead grants the same runtime-only secret to `bm` and the dedicated Jito
service user. Secret rotation tries to restart both consumers; an inactive
`bm-dev.service` stays inactive.

## Build and deploy P1

The flake builds bm with pinned Rust 1.97.1 and the BlockMachine-hardened Jito
proxy with pinned Rust 1.84.1. The proxy source is the public fork at exact
commit `7b897c296c92052534b444f2301cfae1334d4445`, including its pinned protobuf
submodule. P1 never has a Git checkout and never runs `git pull`; the operator
deploys the closure of an exact committed flake revision.

Evaluate locally, then build and activate on P1:

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --no-build .

nixos-rebuild switch \
  --flake .#bm-eu-p1 \
  --target-host BM-EU-P1 \
  --build-host BM-EU-P1 \
  --use-remote-sudo
```

The Jito unit authenticates with the shared identity, receives Frankfurt and
Amsterdam streams on public UDP `8000`, and forwards to bm on
`127.0.0.1:8001`. The firewall source-restricts `8000` to Jito's published
addresses. bm advertises gossip on public UDP `8002`, uses fixed repair UDP
`9001`, and binds metrics only to `127.0.0.1:9100`.

`blockmachine.runtime.allowBmStart = false` removes bm from the boot target and
sets systemd `RefuseManualStart=true`. Changing that value is an explicit
committed authorization. Do not authorize it before the 32-GiB memory gate
passes unless the operator explicitly accepts and records the guard or
unguarded OOM risk. bm never auto-restarts; systemd sends SIGINT and allows ten
minutes for its one final checkpoint. If that deadline is exceeded, the retained
dirty marker forces a fresh network snapshot on the next start.

Jito ShredStream's published shutdown date is 2026-09-05. This configuration is
therefore transitional and provides no ingress continuity beyond that date.

## Develop on S1

S1 has the same pinned Jito ingress and network ports as P1, but it does not
declare `bm.service` and does not build the immutable bm package as part of its
system closure. `bm-dev.service` runs
`/var/cache/blockmachine/target/release/bm`, is never enabled at boot, never
auto-restarts, and is started only by an operator. It retains the production
SIGINT and ten-minute clean-checkpoint shutdown contract; an interrupted stop
requires a fresh network snapshot.

The x86_64 Linux default dev shell pins Rust 1.97.1 and all native dependencies
needed by the workspace. Cargo's registry/git cache and target directory live
under `/var/cache/blockmachine`; source lives at `/home/bm/blockmachine`. Both
survive source synchronization and NixOS activation.

From a local working tree, synchronize tracked plus non-ignored files and build
incrementally on S1:

```sh
scripts/bm-s1-dev
```

The script excludes `secrets/` and build outputs, refuses to sync unless the
NixOS-managed destination sentinel is present, and never runs Git remotely. It
builds only; explicitly restart the mutable unit after a successful build with:

```sh
scripts/bm-s1-dev --restart
```

The default target is `bm@152.53.86.48`. Override only the SSH target when
necessary, for example `BM_S1_HOST=bm-eu-s1 scripts/bm-s1-dev`. The remote source
root is fixed to protect the operator home from rsync deletion.

## Commission P1

P1 is a KVM guest booted in legacy BIOS mode with one 1-TiB VirtIO disk. Its
committed layout intentionally erases `/dev/vda`, creates a GPT BIOS-GRUB
partition, and uses the remainder as one ext4 root filesystem with no swap.

Install the operator key into the disposable Debian root account, verify key
access, and then run:

```sh
nix run .#nixos-anywhere -- \
  --flake .#bm-eu-p1 \
  --target-host root@159.195.75.212 \
  --build-on-remote \
  --copy-host-keys \
  --print-build-logs \
  -i ~/.ssh/bm
```

`--copy-host-keys` preserves both SSH trust continuity and the age identity
needed to decrypt P1's SOPS secrets. The command destroys the selected disk;
inspect the committed host and storage modules immediately before running it.

## Commission S1

S1 is a legacy-BIOS KVM guest with one 1-TiB VirtIO disk. Its declaration uses
the shared destructive `/dev/vda` GPT/BIOS-GRUB/ext4/no-swap profile and its own
captured static dual-stack network facts. Before installation, verify the live
ED25519 fingerprint is exactly:

```text
SHA256:Kkq56XzyRmApRae8wb4jWKk4RA0TMtG17chNzCOgOfI
```

After evaluating a clean exact revision, install from the disposable Debian
root account:

```sh
nix run .#nixos-anywhere -- \
  --flake .#bm-eu-s1 \
  --target-host root@152.53.86.48 \
  --build-on-remote \
  --copy-host-keys \
  --print-build-logs \
  -i ~/.ssh/bm
```

`--copy-host-keys` is mandatory: it preserves SSH trust continuity and S1's age
identity for both encrypted files. This command erases `/dev/vda`; stop for
explicit operator approval immediately before running it.

## Verify

After installation, access either host only through its operator alias as user
`bm`. Verify both address families, DNS, routes, GRUB, the ext4 mount, zero swap,
passwordless sudo, the QEMU guest agent, Alloy, and a second reboot. Root SSH and
password authentication must fail. In Grafana, require the matching instance:

```promql
up{job="integrations/unix",instance="bm-eu-p1"} == 1
up{job="integrations/unix",instance="bm-eu-s1",environment="staging"} == 1
```

For S1, additionally require `jito-shredstream-proxy.service` active,
`bm-dev.service` inactive and disabled, no `bm.service` unit, staging labels in
Grafana, and a successful incremental build. Starting `bm-dev` remains a
separate manual development action. Installing either host does not close or
override the 32-GiB production memory gate recorded in `PROGRESS.md`.
