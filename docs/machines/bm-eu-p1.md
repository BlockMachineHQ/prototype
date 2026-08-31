# bm-eu-p1

`bm-eu-p1` is the operator-managed Debian test and non-soak diagnostic host.

## Identity and capacity

- Canonical name: `bm-eu-p1`.
- Platform: Netcup KVM `RS 4000 G12`, Debian GNU/Linux 13 (`trixie`).
- Observed kernel: `6.12.107+deb13-amd64`.
- CPU: 12 vCPU, AMD EPYC 9645, one NUMA node.
- Memory: 33,653,678,080 bytes (31.34 GiB), no swap.
- Disk: 1,099,511,627,776-byte virtual disk with an ext4 root filesystem.

These facts were captured read-only on 2026-08-31. The memory value describes
host capacity, not a hard bm RSS ceiling. Recheck live capacity and existing
processes before resource-sensitive work.

## Repository interface

- Checkout: `/home/bm/prototype`.
- Role and safety procedure: [`docs/development/hosts.md`](../development/hosts.md).
- Shared firewall source: [`ops/hosts/nftables.conf`](../../ops/hosts/nftables.conf).
- Current runtime state and blockers: [`STATUS.md`](../../STATUS.md).
- Access rules: [`CLAUDE.md`](../../CLAUDE.md#remote-development-machines).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

P1 is preferred for gates, tests, and bounded diagnostic runs. Sustained soaks
belong on A1. The 2026-08-31 resource sample is preserved in the
[P1/A1/Agave comparison report](../reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).
