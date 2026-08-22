# D1 host safety

D1 is the operator-managed Debian machine `bm-eu-d1`. This guide defines the
repository-side safety boundary. `CLAUDE.md` defines remote-machine access rules;
state-changing work requires operator approval in the current session.

## Authority

- Runtime behavior and data-state rules: Rust code and tests.
- Current failures, targets, and D1 gates: `STATUS.md`.
- Remote-machine access and approval rules: `CLAUDE.md`.
- Machine identity and evidence-backed capacity: `docs/machines/bm-eu-d1.md`.
- Repository-owned firewall source: `ops/d1/nftables.conf`.
- Revision-specific observations: the reports linked from `STATUS.md`.

The historical SSH alias `snapshot` is evidence context only. It is not the
canonical machine name and must not be used as current authority.

## Authorization

SSH and bounded, non-mutating commands may be used by default to inspect D1 files,
logs, configuration, process status, and machine state. Default read access does
not include secrets, material data transfers, material resource consumption,
tests or soaks, or opening/reusing runtime state.

Any action that intentionally modifies or writes D1 state requires explicit
operator approval in the current session. This includes uploads, downloads of
material data, builds, package/service changes, process signals, firewall changes,
tests, soaks, and runtime-data operations. Approval must name:

- outcome and exact branch/revision;
- allowed commands or scripts and affected paths;
- snapshot, ingress, and other network sources;
- maximum duration, disk, memory, and network use;
- expected process and firewall effects;
- evidence to preserve, stop conditions, and excluded follow-ons.

Permission for one action does not imply another or carry into another session.
Historical report commands, working SSH configuration, or an unchecked acceptance
gate are not permission for state-changing work.

## Data-state rules

Reuse is clean-only. Read the current persistence behavior in
`lib/store/src/store.rs` and `bin/bm/src/main.rs` before proposing a run.

- A current-schema checkpoint published by a clean shutdown may be reused only
  when the operator explicitly permits that runtime-state action.
- A crash, fatal exit, mismatch, interrupted publication, dirty marker, or schema
  incompatibility requires a fresh snapshot and fresh paths.
- Never reopen, repair in place, delete, or silently replace a dirty store.
- The terminal D1 store identified in `STATUS.md` is a hard stop and must not be
  reopened or reused.
- The local-archive path removes successfully consumed input archives. An
  approved procedure must preserve any master copy outside the run directory
  and use fresh per-run archive and ledger paths.

## Firewall

`ops/d1/nftables.conf` is the repository source for D1 firewall policy. Inspect it
as configuration; do not apply, amend, or test it on D1 without exact
authorization. Historical firewall commands and external machine configuration
do not override this file.

## Evidence

After an authorized action, report the exact revision, commands, input sources,
paths, resource bounds, process result, runtime accounting, dirty/clean state,
and deviations. A durable state, blocker, or gate change belongs in `STATUS.md`;
a validation event belongs in `CHANGELOG.md`; revision-specific evidence belongs
in a dated runtime report.
