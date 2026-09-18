# Documentation index

Technical behavior belongs to Rust code and repository configuration. Documentation
explains current state, procedure, rationale, external concepts, or historical
evidence; it must not duplicate mutable implementation inventories.

## Classes

| Location | Purpose | Authority |
|---|---|---|
| `../STATUS.md` | Current state, targets, urgent blockers, known problems, and milestone gates | Current project state only |
| `../CHANGELOG.md` | Landed changes and validation events | Historical index only |
| `development/` | P1/A1/D1 procedure and safety boundaries | Procedure; authorization remains in `../CLAUDE.md` |
| `machines/` | Active P1/A1/D1 facts (the D1 page also records the historical `snapshot` alias) | Provenance and contracts only |
| `design/` | Current rationale or explicitly unapproved proposals | Never overrides code; never authorization |
| `reference/` | External Solana/Agave concepts | Background only |
| `reports/` | Immutable evidence for named revisions and conditions | Historical evidence only |
| `archive/` | Superseded plans and architecture summaries | Do not implement |

## Reading order

1. Read `../STATUS.md` for current state, targets, blockers, problems, and gates.
2. Read `../CLAUDE.md` for agent policy, remote-machine rules, and the code source
   map.
3. Inspect the relevant Rust code, tests, and repository configuration.
4. Use design/reference documents for rationale and protocol background.
5. Use reports only to support a claim about their exact revision and conditions.

Backlogs, plans, report next steps, unchecked gates, and archived commands are not
operator authorization.

## Maintenance rules

- Put runtime constants, defaults, schemas, metric names, service commands, and
  host policy in code/configuration and tests, not synchronized prose lists.
- Put current state, target, blocker, problem, and gate changes in `STATUS.md`.
- Put landed changes and validation events in `CHANGELOG.md`.
- Preserve report bodies; prepend a correction banner when later evidence changes
  their interpretation.
- Mark proposals as unapproved and require an operator decision before work.
- Remove superseded executable plans from active context; preserve a summary in
  `archive/` and use Git history for the full body.
- Prefer repository-relative links to copied text.

## Host work

Read [`development/hosts.md`](development/hosts.md),
[`machines/bm-eu-p1.md`](machines/bm-eu-p1.md),
[`machines/bm-eu-d1.md`](machines/bm-eu-d1.md), and
[`machines/bm-eu-a1.md`](machines/bm-eu-a1.md) before remote work. P1 and D1
are the test/diagnostic hosts and A1 is the sustained-soak host. Standing access
and exclusions are defined in `../CLAUDE.md`. The `snapshot` alias for D1 is
historical; F1 remains an external shred-forwarding dependency rather than a
development host.

The product dashboard remains
[`../ops/grafana/bm-dashboard.json`](../ops/grafana/bm-dashboard.json).
