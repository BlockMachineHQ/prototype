# Documentation index

Technical behavior belongs to Rust code and repository configuration. Documentation
explains current state, procedure, rationale, external concepts, or historical
evidence; it must not duplicate mutable implementation inventories.

## Classes

| Location | Purpose | Authority |
|---|---|---|
| `../PROGRESS.md` | Current state, candidate priority, acceptance specifications, explicit operator authorization | Current project state only |
| `development/` | D1 procedure and safety boundaries | Procedure; never authorization |
| `machines/` | D1 facts and external interface summaries | Provenance and contracts only |
| `design/` | Current rationale or explicitly unapproved proposals | Never overrides code; never authorization |
| `reference/` | External Solana/Agave concepts | Background only |
| `reports/` | Immutable evidence for named revisions and conditions | Historical evidence only |
| `archive/` | Superseded plans and architecture summaries | Do not implement |

## Reading order

1. Read `../PROGRESS.md` for current state and authorized scope.
2. Read `../CLAUDE.md` for agent policy and the code source map.
3. Inspect the relevant Rust code, tests, and repository configuration.
4. Use design/reference documents for rationale and protocol background.
5. Use reports only to support a claim about their exact revision and conditions.

Backlogs, plans, report next steps, unchecked gates, and archived commands are not
operator authorization.

## Maintenance rules

- Put runtime constants, defaults, schemas, metric names, service commands, and
  host policy in code/configuration and tests, not synchronized prose lists.
- Put current branch/incident/gate/authorization state only in `PROGRESS.md`.
- Preserve report bodies; prepend a correction banner when later evidence changes
  their interpretation.
- Mark proposals as unapproved and require an operator decision before work.
- Remove superseded executable plans from active context; preserve a summary in
  `archive/` and use Git history for the full body.
- Prefer repository-relative links to copied text.

## Host work

D1 is the only locally documented host. Read
[`development/d1-host.md`](development/d1-host.md) and
[`machines/bm-eu-d1.md`](machines/bm-eu-d1.md). Standing read-only authorization
and requirements for state-changing approval are defined in `../PROGRESS.md`. A1
and F1 are external `bm-infra` interface contracts under `machines/external/`,
not local operating procedures.

The product dashboard remains
[`../ops/grafana/bm-dashboard.json`](../ops/grafana/bm-dashboard.json).
