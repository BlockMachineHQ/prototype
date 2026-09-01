# BlockMachine agent context

BlockMachine (`bm`) is an MVP-stage, confirmation-gated Solana replayer. It is
not a validator and its bm-local 52% duplicate-confirmation gate is not Solana's
`confirmed` commitment. Known correctness and operational gaps are part of the
current product state; read `STATUS.md` before making claims or choosing work.

This file defines agent policy and routes technical questions to their current
source. It intentionally does not duplicate current branch state, CLI defaults,
metric catalogues, runtime constants, machine values, soak results, or backlog
details.

## Authority order

When sources disagree, use this order:

1. Rust code and tests define runtime behavior.
2. `Cargo.toml`, `Cargo.lock`, explicit revisions, and hashes define dependency
   identity.
3. `ops/d1/` defines the repository-owned D1 configuration surface.
4. `STATUS.md` defines current state, targets, observed failures, ordering, and
   acceptance gates.
5. Dated reports provide evidence only for the revision and conditions they name.
6. Machine summaries describe interfaces and provenance; they do not authorize
   access or override code/configuration.
7. Design and reference documents explain rationale or history. They do not
   override code and are not authorization to implement their plans.

Do not resolve a discrepancy by blending sources. Report it and follow the
higher-authority source.

## Session protocol

1. Read `STATUS.md` before planning work.
2. Inspect the relevant code, callers, and tests before relying on prose.
3. Make the smallest change that advances the explicitly requested MVP outcome.
4. Run the narrowest relevant local validation first. Do not invent host or soak
   prerequisites for an ordinary code fix.
5. Report assumptions, decisions, deviations, failures, and remaining uncertainty
   directly to the operator. Links supplement the summary; they do not replace it.
6. A durable state, target, blocker, gate, or incident change belongs in
   `STATUS.md`. A landed change or validation event belongs in `CHANGELOG.md`.
   Revision-specific evidence belongs in a dated report. Do not copy technical
   inventories into these files.

## Remote development machines

D1 is the operator-managed Debian development host `bm-eu-d1`, not a generally
available sandbox. Read `docs/development/d1-host.md` and
`docs/machines/bm-eu-d1.md` before proposing machine work. Never infer access
from historical `ssh snapshot` commands or the alias `snapshot`; the canonical
name is `bm-eu-d1`. A1 and F1 are external `bm-infra` resources summarized in
`docs/machines/bm-eu-d1.md`, not development hosts available to this repository.
When available, they are the default snapshot and shred-forwarding resources for
running `bm` on D1; their default status does not grant access or prove readiness.

Bounded read-only D1 inspection is allowed by default. This includes SSH and
non-mutating inspection of files, logs, configuration, process status, and
machine state. It excludes secrets, material data transfer or resource use,
tests or soaks, and opening or reusing runtime state.

Obtain explicit operator approval in the current session before:

- intentionally modifying or writing D1 state, transferring snapshots or other
  material data, consuming material D1 disk/network/CPU, starting, stopping,
  signaling, or restarting a D1 process, changing its firewall, installing or
  changing packages/services, or running a host test or soak;
- forcing a fresh snapshot or reopening, deleting, moving, or reusing D1 runtime
  state.

Approval must name the outcome, branch or revision, commands or scripts,
paths and input sources, duration and resource bounds, process/network/data-state
effects, evidence, exclusions, and stop conditions. Approval for one action does
not imply another, and prior-session approval does not carry forward.

Reuse is clean-only. A dirty, interrupted, fatal, mismatched, or incompatible
store is a stop condition and requires an approved fresh path. In particular,
the terminal store recorded in `STATUS.md` must not be reopened or reused.

## MVP discipline

Every decision must move `bm` toward a usable MVP. Prefer an observed-failure
fix over speculative completeness, a narrow diagnostic over an architectural
expansion, and deterministic fail-closed behavior over guessed protocol state.
Do not add serving, product APIs, validators, watchdogs, broad migrations, or
new recovery modes while fixing core replay unless the operator explicitly
authorizes that product decision.

Protocol-touching code must reproduce the pinned Agave behavior: constants,
ordering, byte layout, side effects, and failure semantics. Read the source
identified by `Cargo.toml` and `Cargo.lock` before changing such code. Feed real
protocol values and fail loud rather than inventing defaults. Dependency pins
and patches must not change as a side effect of another task.

## Source map

| Question | Primary source |
|---|---|
| Workspace and product surface | `Cargo.toml`, `bin/bm/src/main.rs` |
| CLI flags, defaults, and environment | `bin/bm/src/cli.rs`, `bm --help` |
| Runtime lifecycle and shutdown | `bin/bm/src/main.rs` |
| Bootstrap phase/stage definitions | `lib/metrics/src/lib.rs` |
| Metric definitions and emission | `bin/bm/src/metrics.rs`, `lib/*/src/metrics.rs`, the emitting module |
| Tip estimator and verified gossip votes | `bin/bm/src/tip.rs`, `bin/bm/src/vote_listener.rs` |
| Confirmation gate and raw descendant votes | `lib/shred/src/fork_choice.rs`, `lib/shred/src/vote_tally.rs`, `lib/replay/src/feed.rs` |
| Replay scheduling and execution | `lib/replay/src/feed.rs`, `driver.rs`, `scheduler.rs` |
| Bank hash and vote oracle | `lib/replay/src/bankhash.rs`, `oracle.rs` |
| Persistence/restart contract | `lib/store/src/store.rs`, `bin/bm/src/main.rs` |
| GPA owner identity, base indexes, convergence, and seeding | `lib/store/src/owner_index.rs`, `delta.rs`, `store.rs`, `bin/bm/src/main.rs` |
| Snapshot discovery/extract | `lib/snapshot/src/`, `bin/bm/src/main.rs` |
| Shred/FEC/window/completion and repair | `lib/shred/src/window.rs`, `decode.rs`, `repair.rs` |
| Epoch transitions/artifacts | `lib/replay/src/driver.rs`, `bin/bm/src/epoch_source.rs` |
| Rust dependencies and Agave patch | `Cargo.toml`, `Cargo.lock` |
| Product dashboard | `ops/grafana/bm-dashboard.json` |
| D1 firewall | `ops/d1/nftables.conf` |
| D1 procedure, machine facts, and default A1/F1 resources | `docs/development/d1-host.md`, `docs/machines/bm-eu-d1.md` |
| Current state, targets, blockers, problems, and gates | `STATUS.md` |
| Landed changes and validation history | `CHANGELOG.md` |
| Revision-specific runtime evidence | `docs/reports/` |

Search callers and tests as well as definitions. A design document's type name,
file map, metric list, default, or line reference may describe an older revision.
If a matching Agave checkout exists, verify it against the Cargo pins; never
assume a hard-coded path or branch is current.

## Documentation classes

- `STATUS.md`: current state, targets, urgent blockers, known problems, and
  milestone gates.
- `CHANGELOG.md`: newest-first record of landed changes and validation events.
- `docs/development/`: current D1 procedure and safety policy.
- `docs/machines/`: D1 facts and its default external `bm-infra` resources.
- `docs/design/`: rationale for current or proposed designs. A proposal requires
  operator approval before implementation.
- `docs/reference/`: external background, not bm implementation truth.
- `docs/reports/`: immutable revision-specific runtime evidence. Historical
  commands and next steps are not current instructions.
- `docs/archive/`: superseded plans and architecture. Never implement them without
  a new operator decision against current code.

Facts should have one owner. Correct stale prose by linking to its owner rather
than creating another synchronized copy.
