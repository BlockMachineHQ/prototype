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

Alloy's Grafana Cloud token lives only in SOPS-encrypted
`secrets/alloy.yaml` under the key `gcloud_rw_api_key`. It is encrypted to an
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
up{job="node",instance="bm-eu-p1"} == 1
```

The initial P1 generation does not run bm or Jito. Current `wip` has not passed
the 31-GiB production memory envelope, so installing the host does not authorize
a production replay process.
