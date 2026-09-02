# Remote host safety

`bm-eu-p1` and `bm-eu-a1` are operator-managed Debian development machines.
P1 is the default test and non-soak diagnostic host; A1 is the default sustained
soak host. This guide defines the repository-side operating boundary. `CLAUDE.md`
defines authorization, and `STATUS.md` owns current runtime state.

## Authority

- Runtime behavior and data-state rules: Rust code and tests.
- Current failures, targets, live-run state, and gates: `STATUS.md`.
- Remote-machine authorization: `CLAUDE.md`.
- Machine facts: `docs/machines/bm-eu-p1.md` and
  `docs/machines/bm-eu-a1.md`.
- Shared firewall source: `ops/hosts/nftables.conf`.
- Revision-specific observations: the reports linked from `STATUS.md`.

`bm-eu-d1` and its historical SSH alias `snapshot` appear in dated evidence but
are not active development-host names or authorization.

## Standing workflow

The standing host scope is the checkout `/home/bm/prototype`, its checked-out
task branch, the Makefile targets below, tmux, and the normal
`/home/bm/.blockmachine` run directories.

- On P1, agents may inspect the host, pull the checked-out task branch, run
  `make gate`, and use tmux-managed `make run`/`make stop` for tests and non-soak
  diagnostics as required.
- On A1, agents may perform the same checkout and gate operations and run
  sustained soaks. A healthy soak may remain running without a fixed duration
  after the agent reports its host, revision, tmux session, log, paths, flags,
  and observed state.
- Checked-in Makefile snapshot, ingress, disk, network, and runtime-data effects
  are within this scope. Non-default endpoints, material transfers outside the
  normal run flow, and operations outside the named checkout and run directories
  require a separate operator decision.
- Within A1's normal run directories, agents may create, replace, or remove
  ordinary clean/fresh paths required by a soak. Dirty, failed, interrupted, and
  unclassified state remains excluded as described below.

Before pulling, gating, or building, inspect the worktree, exact revision, tmux
sessions, and running executable. Never pull, rebuild, or replace a checkout
while its `target/release/bm` is running. End a run only when the task calls for
it, using `make stop` from the same unchanged checkout; never send Ctrl-C to the
`make run` pane or escalate after a stop timeout.

Standing access excludes secrets, package or service changes, firewall
application, host administration, and using either machine for unrelated work.
The shared firewall may be inspected read-only; applying it remains a separate
operator action.

## Data-state rules

Reuse is clean-only. Read `lib/store/src/store.rs`, `bin/bm/src/main.rs`, and the
current `Makefile` before operating a run.

- `make run` uses a fresh snapshot by default. Removing `--fresh-snapshot`
  requires an explicit task decision naming the clean checkpoint.
- A checkpoint may be reused only after `make stop` verifies clean exit and
  publication and the task explicitly selects reuse.
- A crash, fatal exit, mismatch, interrupted publication, dirty marker, or schema
  incompatibility is a hard stop. Do not reopen, delete, move, repair, or replace
  that state without a new operator decision.
- A running or unclassified pre-existing process blocks checkout mutation and
  runtime-state reuse.
- Successfully consumed local archives may be removed by the runtime. Preserve
  any required master copy outside the run directory.

## Evidence and handoff

Report the exact revision and worktree state, commands, input sources, paths,
flags, resource observations, tmux session, log, process result, runtime
accounting, and dirty/clean state. A durable state, blocker, or gate change
belongs in `STATUS.md`; a landed validation event belongs in `CHANGELOG.md`;
revision-specific evidence belongs in a dated report.
