# bm-eu-d1

`bm-eu-d1` is an operator-managed Debian development and runtime-validation
machine. It is the only host whose operational safety surface is retained in
this repository.

## Identity and capacity

- Canonical name: `bm-eu-d1`.
- Historical alias: `snapshot`. The alias appears in old reports and changelog
  entries only; it is not current authority for access or identity.
- Evidence-backed capacity: 12 vCPU, 31 GiB RAM, no swap.
- Capacity source: the 2026-08-16
  [D1 terminal report](../reports/2026-08-16-v01-d1-missing-alt-fatal.md) and
  [temporary replay analysis](../reports/2026-08-16-v01-d1-temporary-replay-analysis.md).

These values describe the reported machine at those observation times. Current
facts may be verified under the standing bounded read-only authorization; do not
infer them from this summary when resource bounds matter.

## Repository interface

- Firewall source: [`ops/d1/nftables.conf`](../../ops/d1/nftables.conf).
- Safety procedure: [`docs/development/d1-host.md`](../development/d1-host.md).
- Current runtime state and authorization: [`PROGRESS.md`](../../PROGRESS.md).
- Product dashboard: [`ops/grafana/bm-dashboard.json`](../../ops/grafana/bm-dashboard.json).

Bounded read-only SSH inspection is allowed by default. Writes, modifications,
material transfers, process operations, and soaks require explicit operator
approval in the current session; see `PROGRESS.md` and the safety procedure.

## Store safety

Reuse is clean-only. Crash, fatal, mismatch, interrupted publication, dirty, or
incompatible state requires an explicitly authorized fresh path. The store left
dirty by the 2026-08-16 missing-ALT fatal must not be reopened or reused.
