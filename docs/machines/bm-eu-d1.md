# bm-eu-d1

`bm-eu-d1` is the historical Debian development and runtime-validation host for
the D1 reports retained in this repository. Active tests and diagnostics use
P1, sustained soaks use A1. On 2026-09-06 the operator reactivated D1 as the
Yellowstone/RPC capacity-bench host (see
[`docs/development/capacity-bench.md`](../development/capacity-bench.md));
that is a named task role, not a return to the standing P1/A1 workflow.

## Identity and capacity

- Canonical name: `bm-eu-d1`.
- Historical alias: `snapshot`. The alias appears in old reports and changelog
  entries only; it is not current authority for access or identity.
- Observed 2026-09-06: 12 vCPU, 31 GiB RAM, no swap, ~949 GiB free after the
  store deletion below.
- Capacity source: the 2026-08-16
  [D1 terminal report](../reports/2026-08-16-v01-d1-missing-alt-fatal.md) and
  [temporary replay analysis](../reports/2026-08-16-v01-d1-temporary-replay-analysis.md).

## Repository interface

- Active P1/A1 firewall source: [`ops/hosts/nftables.conf`](../../ops/hosts/nftables.conf).
  D1's live rules match it (8100/8101 open to any source; 9100 F1-only).
- Active-host safety procedure: [`docs/development/hosts.md`](../development/hosts.md).
- Current runtime state and blockers: [`STATUS.md`](../../STATUS.md).
- Access and approval rules: [`CLAUDE.md`](../../CLAUDE.md#remote-development-machines).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

Historical report commands, aliases, A1 snapshot-provider behavior, and D1
firewall observations are evidence for their named dates only. They do not
define the current P1/A1 operating model.

## Store safety

The clean extraction closed at slot `441110966` and the separate 2026-08-21
dirty store were **deleted on 2026-09-06 by explicit operator decision** to
make disk space for the capacity-bench bootstrap (a fresh current-line store
needs ~530 GiB; the host had 417 GiB free). Their accounting evidence is
superseded by the A1 line; the dated D1 reports remain the historical record.
Bench runs use `~/.blockmachine-bench/` and never touched the old paths.
