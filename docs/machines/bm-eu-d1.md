# bm-eu-d1

`bm-eu-d1` is the historical Debian development and runtime-validation host for
the D1 reports retained in this repository. Active tests and diagnostics now use
P1, and sustained soaks use A1. This page preserves D1 identity and terminal
store safety; it is not current host authorization.

## Identity and capacity

- Canonical name: `bm-eu-d1`.
- Historical alias: `snapshot`. The alias appears in old reports and changelog
  entries only; it is not current authority for access or identity.
- Evidence-backed capacity: 12 vCPU, 31 GiB RAM, no swap.
- Capacity source: the 2026-08-16
  [D1 terminal report](../reports/2026-08-16-v01-d1-missing-alt-fatal.md) and
  [temporary replay analysis](../reports/2026-08-16-v01-d1-temporary-replay-analysis.md).

These values describe the reported machine at those observation times. Do not
infer current capacity, readiness, or access from this historical summary.

## Repository interface

- Active P1/A1 firewall source: [`ops/hosts/nftables.conf`](../../ops/hosts/nftables.conf).
- Active-host safety procedure: [`docs/development/hosts.md`](../development/hosts.md).
- Current runtime state and blockers: [`STATUS.md`](../../STATUS.md).
- Access and approval rules: [`CLAUDE.md`](../../CLAUDE.md#remote-development-machines).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

Historical report commands, aliases, A1 snapshot-provider behavior, and D1
firewall observations are evidence for their named dates only. They do not
define the current P1/A1 operating model.

## Store safety

The clean D1 extraction closed at slot `441110966` and the separate dirty store
remain closed historical state. Neither may be reopened, reused, moved, deleted,
or repaired under the active P1/A1 standing workflow.
