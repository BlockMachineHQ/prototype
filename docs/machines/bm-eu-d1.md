# bm-eu-d1

`bm-eu-d1` is the operator-managed Debian test and non-soak diagnostic host.
Its earlier historical-evidence-only status is retired; the SSH alias `snapshot`
remains historical and is not current authority for access or identity.

## Identity and capacity

- Canonical name: `bm-eu-d1`.
- Platform: Netcup KVM `RS 4000 G12`, Debian GNU/Linux 13 (`trixie`).
- Observed kernel: `6.12.107+deb13-amd64`.
- CPU: 12 vCPU, AMD EPYC 9645, one NUMA node.
- Memory: 33,653,682,176 bytes (31.34 GiB), no swap.
- Disk: 1,099,511,627,776-byte virtual disk with an ext4 root filesystem.

These facts were captured read-only on 2026-09-18. Earlier capacity evidence
(12 vCPU, 31 GiB RAM) comes from the 2026-08-16
[D1 terminal report](../reports/2026-08-16-v01-d1-missing-alt-fatal.md) and
[temporary replay analysis](../reports/2026-08-16-v01-d1-temporary-replay-analysis.md).
The memory value describes host capacity, not a hard bm RSS ceiling. Recheck
live capacity and existing processes before resource-sensitive work.

## Repository interface

- Checkout: `/home/bm/prototype`.
- Role and safety procedure: [`docs/development/hosts.md`](../development/hosts.md).
- Shared firewall source: [`ops/hosts/nftables.conf`](../../ops/hosts/nftables.conf).
- Current runtime state and blockers: [`STATUS.md`](../../STATUS.md).
- Access rules: [`CLAUDE.md`](../../CLAUDE.md#remote-development-machines).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

D1 is preferred for gates, tests, and bounded diagnostic runs together with P1.
Sustained soaks belong on A1. Runtime stores on D1 are governed by the same
clean-only data-state rules as the other hosts; there is no separate D1 store
closure.
