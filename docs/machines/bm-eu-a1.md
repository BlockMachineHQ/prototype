# bm-eu-a1

`bm-eu-a1` is the operator-managed Debian sustained-soak host. Its earlier NixOS
Agave and snapshot-provider roles are historical and do not describe the current
machine.

## Identity and capacity

- Canonical name: `bm-eu-a1`.
- Platform: Netcup KVM `RS 8000 G12`, Debian GNU/Linux 13 (`trixie`).
- Observed kernel: `6.12.101+deb13-amd64`.
- CPU: 16 vCPU, AMD EPYC 9645, one NUMA node.
- Memory: 67,425,071,104 bytes (62.79 GiB), no swap.
- Disk: 2,199,023,255,552-byte virtual disk with an ext4 root filesystem.

These facts were captured read-only on 2026-08-31. The memory value is the host
capacity and the basis for bm's 64-GB-class planning envelope; it is not a hard
RSS stop ceiling.

## Repository interface

- Checkout: `/home/bm/prototype`.
- Role and safety procedure: [`docs/development/hosts.md`](../development/hosts.md).
- Shared firewall source: [`ops/hosts/nftables.conf`](../../ops/hosts/nftables.conf).
- Current runtime state and blockers: [`STATUS.md`](../../STATUS.md).
- Access rules: [`CLAUDE.md`](../../CLAUDE.md#remote-development-machines).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

A1 is preferred for sustained and open-ended soaks. A healthy run may be handed
off in tmux under the shared procedure. The 2026-08-31 resource sample is
preserved in the
[P1/A1/Agave comparison report](../reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).
