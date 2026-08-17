# BlockMachine agent context

BlockMachine (`bm`) is an MVP-stage, confirmation-gated Solana replayer. It is
not a validator and its bm-local 52% duplicate-confirmation gate is not Solana's
`confirmed` commitment. Known correctness and operational gaps are part of the
current product state; read `PROGRESS.md` before making claims or choosing work.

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
4. `PROGRESS.md` defines current state, observed failures, ordering, acceptance
   gates, and the operator-authorized scope, if any.
5. Dated reports provide evidence only for the revision and conditions they name.
6. Machine summaries describe interfaces and provenance; they do not authorize
   access or override code/configuration.
7. Design and reference documents explain rationale or history. They do not
   override code and are not authorization to implement their plans.

Do not resolve a discrepancy by blending sources. Report it and follow the
higher-authority source.

## Session protocol

1. Read `PROGRESS.md`, including `Authorized Now`, before planning work.
2. Inspect the relevant code, callers, and tests before relying on prose.
3. Make the smallest change that advances the explicitly requested MVP outcome.
4. Run the narrowest relevant local validation first. Do not invent host or soak
   prerequisites for an ordinary code fix.
5. Report assumptions, decisions, deviations, failures, and remaining uncertainty
   directly to the operator. Links supplement the summary; they do not replace it.
6. A durable state, gate, incident, or authorization change belongs in
   `PROGRESS.md`. Revision-specific evidence belongs in a dated report. Do not
   copy technical inventories into either file.

## Authorization boundary

Backlog items, unchecked acceptance gates, plans, reports, TODOs, and historical
commands describe desired outcomes or evidence. They are never authorization.
Operator urgency, a request to "go", or a missing response does not widen scope.

Read-only repository inspection, bounded read-only D1 inspection, requested local
edits, and bounded local tests that use existing dependencies are allowed by
default. Read-only D1 inspection includes SSH and non-mutating commands that
inspect files, logs, configuration, process status, and machine state. It excludes
secrets, material data transfer, material resource consumption, tests/soaks, and
opening or reusing runtime state. A test request does not authorize installing
prerequisites, fetching new dependencies, starting services, or consuming material
disk, network, or time. Stop and obtain explicit operator approval in the current
session before:

- expanding a diagnosed bug into another P0, subsystem, protocol-parity target,
  migration, or feature;
- adding or installing a crate, package, toolchain component, service, port,
  credential, Agave-fork change, or other prerequisite;
- implementing a capability when instrumentation, containment, or deterministic
  rejection is the smaller MVP fix;
- intentionally modifying or writing D1 state, transferring snapshots or other
  material data, consuming material D1 disk/network/CPU, starting, stopping,
  signaling, or restarting a D1 process, changing its firewall, installing or
  changing packages/services, or running a host test or soak;
- forcing a fresh snapshot or reopening, deleting, moving, or reusing D1 runtime
  state;
- merging, promoting, checking an acceptance box, or declaring a gate complete.

D1's standing read-only authorization is recorded in `PROGRESS.md`. Approval for
writes or other state-changing actions must be explicit in the current session
and name the outcome, branch or revision, allowed files/subsystems, action classes
and commands/scripts, duration/resource bounds, validation evidence, exclusions,
and stop conditions. Authorization for one action does not imply another, and
prior-session approval does not carry forward.

If diagnosis reveals an adjacent issue, preserve the evidence and ask. Do not
silently promote it because `PROGRESS.md` gives it a priority. For P0-10,
capturing identity and deterministically rejecting conflicts does not authorize
multi-FEC retention, selection, decoding, or recovery.

Before requesting approval, state:

- intended outcome and minimal proposed scope;
- assumptions and alternatives considered;
- files, dependencies, and prerequisites affected;
- D1, network, process, data-state, and firewall effects;
- validation and acceptance evidence;
- rollback/stop conditions and explicitly excluded follow-ons.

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
| Snapshot discovery/extract | `lib/snapshot/src/`, `bin/bm/src/main.rs` |
| Shred/FEC/window/completion and repair | `lib/shred/src/window.rs`, `decode.rs`, `repair.rs` |
| Epoch transitions/artifacts | `lib/replay/src/driver.rs`, `bin/bm/src/epoch_source.rs` |
| Rust dependencies and Agave patch | `Cargo.toml`, `Cargo.lock` |
| Product dashboard | `ops/grafana/bm-dashboard.json` |
| D1 firewall | `ops/d1/nftables.conf` |
| D1 procedure and machine facts | `docs/development/d1-host.md`, `docs/machines/bm-eu-d1.md` |
| External A1/F1 interfaces | `docs/machines/external/` |
| Current failures, gates, and authorization | `PROGRESS.md` |
| Revision-specific runtime evidence | `docs/reports/` |

Search callers and tests as well as definitions. A design document's type name,
file map, metric list, default, or line reference may describe an older revision.
If a matching Agave checkout exists, verify it against the Cargo pins; never
assume a hard-coded path or branch is current.

## D1 safety

D1 is operator-managed Debian, not a generally available development sandbox.
Read `docs/development/d1-host.md` and `docs/machines/bm-eu-d1.md` before proposing
machine work. Never infer access from historical `ssh snapshot` commands or the
alias `snapshot`; the canonical name is `bm-eu-d1`.

Reuse is clean-only. A dirty, interrupted, fatal, mismatched, or incompatible
store is a stop condition and requires an explicitly authorized fresh path. In
particular, the dirty store recorded in `PROGRESS.md` must not be reopened.

## Documentation classes

- `PROGRESS.md`: current state, ordered candidate work, D1 acceptance, and exact
  operator authorization. Candidate work is not approved work.
- `docs/development/`: current D1 procedure and safety policy.
- `docs/machines/`: D1 facts and external machine interface summaries.
- `docs/design/`: rationale for current or proposed designs. A proposal requires
  operator approval before implementation.
- `docs/reference/`: external background, not bm implementation truth.
- `docs/reports/`: immutable revision-specific runtime evidence. Historical
  commands and next steps are not current instructions.
- `docs/archive/`: superseded plans and architecture. Never implement them without
  a new operator decision against current code.

Facts should have one owner. Correct stale prose by linking to its owner rather
than creating another synchronized copy.
