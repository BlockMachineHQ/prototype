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

Only `bm-eu-p1` is currently declared. Add `bm-eu-s1` after it is reset to its
fresh Debian image and its disk, firmware, MAC, routes, and DNS state have been
captured. Do not copy P1's host facts into S1.

## Evaluate

The local operator machine is Apple silicon while the servers are x86_64 Linux.
Evaluation is local; installation closure builds run on the remote installer.

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --no-build 'path:.'
```

Every install or deployment uses a clean, exact Git revision and its committed
`flake.lock`. Branch names are not deployment identities.

## Secrets

Alloy's Grafana Cloud token lives only in SOPS-encrypted `secrets/alloy.yaml`
under the key `gcloud_rw_api_key`. P1's approved Solana identity lives only in
`secrets/solana-identity.yaml` under `identity_json`. Both are encrypted to an
operator recovery key and to each enabled host's preserved SSH host key. Never
put plaintext credentials in Git, Nix expressions, command arguments, or shell
history.

When adding a host, add its age recipient to `.sops.yaml`, then run:

```sh
sops updatekeys secrets/alloy.yaml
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

## Build and deploy P1

The flake builds bm with pinned Rust 1.97.1 and the BlockMachine-hardened Jito
proxy with pinned Rust 1.84.1. The proxy source is the public fork at exact
commit `7b897c296c92052534b444f2301cfae1334d4445`, including its pinned protobuf
submodule. P1 never has a Git checkout and never runs `git pull`; the operator
deploys the closure of an exact committed flake revision.

Evaluate locally, then build and activate on P1:

```sh
nix --extra-experimental-features 'nix-command flakes' \
  flake check --no-build 'path:.'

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
minutes for its final checkpoint.

Jito ShredStream's published shutdown date is 2026-09-05. This configuration is
therefore transitional and provides no ingress continuity beyond that date.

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

## Verify

After installation, access P1 only through the operator alias as user `bm`.
Verify both address families, DNS, routes, GRUB, the ext4 mount, zero swap,
passwordless sudo, the QEMU guest agent, Alloy, and a second reboot. Root SSH and
password authentication must fail. In Grafana, require:

```promql
up{job="integrations/unix",instance="bm-eu-p1"} == 1
```

The initial P1 generation does not run bm or Jito. Current `wip` has not passed
the 31-GiB production memory envelope, so installing the host does not authorize
a production replay process.
