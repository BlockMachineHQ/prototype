# BlockMachine agent context

BlockMachine (`bm`) is an MVP-stage Solana observer-bank replayer, not a validator.
The former bm-local 52% subtree replay gate has been removed; native duplicate
confirmation is distinct from Solana's `confirmed` commitment. See
[architecture](docs/architecture.md) for current runtime routing. Known correctness
and operational gaps remain; read `STATUS.md` before making claims or choosing work.

This file defines agent policy and routes technical questions to their current
source. It intentionally does not duplicate current branch state, CLI defaults,
metric catalogues, runtime constants, machine values, soak results, or backlog
details.

## Authority order

When sources disagree, use this order:

1. Rust code and tests define runtime behavior.
2. `Cargo.toml`, `Cargo.lock`, explicit revisions, and hashes define dependency
   identity.
3. `ops/hosts/` defines the repository-owned remote-host configuration surface.
4. `STATUS.md` defines current state, targets, observed failures, ordering, and
   acceptance gates.
5. Dated reports provide evidence only for the revision and conditions they name.
6. Machine summaries describe interfaces and provenance; they do not authorize
   access or override code/configuration.
7. Design and reference documents explain rationale or history. They do not
   override code and are not authorization to implement their plans.

Do not resolve a discrepancy by blending sources. Report it and follow the
higher-authority source.

This order identifies actual runtime behavior; it does not bless behavioral
defects. Pinned Agave is the required replay specification. A BM test that
codifies divergence must be corrected against native behavior.

## Session protocol

1. Read `STATUS.md` before planning work.
   For the active replay operation, also read
   `docs/design/agave-replay-alignment.md` and resume the bounded slice recorded
   in STATUS. Recheck actual worktree/revisions and preserve other sessions' work.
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

The active operator-managed Debian hosts are `bm-eu-p1` for tests and non-soak
diagnostics and `bm-eu-a1` for sustained soaks. Read
`docs/development/hosts.md` and both active machine summaries before host work.
`bm-eu-d1` and the alias `snapshot` are historical evidence context only. F1 is
an external shred-forwarding dependency, not a development host.

Bounded read-only inspection of P1 and A1 is allowed by default. Standing access
also permits work in `/home/bm/prototype` on its checked-out task branch:

- P1: `git pull`, `make gate`, and tmux-managed `make run`/`make stop` for tests
  and non-soak diagnostics as required;
- A1: the same checkout/gate operations and sustained tmux soaks without a fixed
  duration; a healthy soak may remain running after an explicit handoff; and
- normal Makefile snapshot, ingress, disk, network, and
  `/home/bm/.blockmachine` runtime-data effects.

Inspect revision, worktree, tmux, and the exact running executable first. Never
pull, gate, build, or replace a checkout while its bm binary is running. Use
`make stop` only from the same unchanged checkout when the task calls for ending
the run; never signal the tmux pipeline or escalate after a timeout.

Standing access excludes secrets, package/service changes, firewall application,
host administration, non-default endpoints, unrelated work, and material
transfers outside the normal run flow. Those actions require a separate operator
decision naming the outcome, revision, commands, paths, inputs, effects,
evidence, exclusions, and stop conditions.

Reuse is clean-only. A dirty, interrupted, fatal, mismatched, incompatible, or
unclassified store is a stop condition. Do not reopen, delete, move, repair, or
replace it without a new operator decision. The historical D1 stores recorded in
`STATUS.md` remain closed and are outside standing access.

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

Replay is Agave-defined; BM improvements belong in the surrounding shreds,
low-memory storage and fanout. Prefer native imports, then narrow shared Agave
production extractions, then source-aligned behavior-preserving adapters. Do not
grandfather divergent admission, scheduling, visibility, failure or completion
semantics as BM policy. Record parity blockers, not accepted replay exceptions.
Account-layer optimization/redesign requires the post-alignment assessment and
explicit design approval recorded in STATUS; root/rebase work is not a bypass.
A correctness fix needing such a redesign must surface the approval blocker.

## Source map

| Question | Primary source |
|---|---|
| Workspace and product surface | `Cargo.toml`, `bin/bm/src/main.rs` |
| CLI flags, defaults, and environment | `bin/bm/src/cli.rs`, `bm --help` |
| Runtime lifecycle and shutdown | `bin/bm/src/main.rs` |
| Bootstrap phase/stage definitions | `lib/metrics/src/lib.rs` |
| Metric definitions and emission | `bin/bm/src/metrics.rs`, `lib/*/src/metrics.rs`, the emitting module |
| Tip estimator and verified gossip votes | `bin/bm/src/tip.rs`, `bin/bm/src/vote_listener.rs` |
| Supermajority root, confirmed tracking, thresholds | `lib/replay/src/commitment.rs`, `lib/shred/src/vote_tally.rs`, `lib/replay/src/feed.rs` |
| Fork choice (native HSF reexports) and adapted Tower selection | `lib/replay/src/shadow.rs`, `lib/parity/src/vendored/mod.rs`, `lib/parity/src/vendored/tower_selection.rs` |
| Replay scheduling and execution | `lib/replay/src/feed.rs`, `lib/replay/src/driver.rs`, `lib/replay/src/native_execution.rs`; `lib/replay/src/scheduler.rs` for supporting scheduler types/test-only legacy coordination |
| Active replay-alignment method and session handoff | `docs/design/agave-replay-alignment.md`; current slice/order/approvals in `STATUS.md` |
| Bank hash and vote oracle | `lib/replay/src/bankhash.rs`, `oracle.rs` |
| Persistence/restart contract | `lib/store/src/store.rs`, `bin/bm/src/main.rs` |
| RAM-first account-store proposal and ownership requirements | `docs/design/ram-first-account-store.md`; current sequencing/approvals in `STATUS.md` |
| Snapshot discovery/extract | `lib/snapshot/src/`, `bin/bm/src/main.rs` |
| Shred/FEC/window/completion and repair | `lib/shred/src/window.rs`, `decode.rs`, `repair.rs` |
| Epoch transitions/artifacts | `lib/replay/src/driver.rs`, `bin/bm/src/epoch_source.rs` |
| Rust dependencies and Agave patch | `Cargo.toml`, `Cargo.lock` |
| Product dashboard | `ops/grafana/bm-dashboard.json` |
| P1/A1 firewall | `ops/hosts/nftables.conf` |
| Remote-host procedure and machine facts | `docs/development/hosts.md`, `docs/machines/bm-eu-p1.md`, `docs/machines/bm-eu-a1.md` |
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
- `docs/development/`: current P1/A1 procedure and safety policy.
- `docs/machines/`: active P1/A1 facts and historical D1 identity.
- `docs/design/`: rationale for current or proposed designs. A proposal requires
  operator approval before implementation.
- `docs/reference/`: external background, not bm implementation truth.
- `docs/reports/`: immutable revision-specific runtime evidence. Historical
  commands and next steps are not current instructions.
- `docs/archive/`: superseded plans and architecture. Never implement them without
  a new operator decision against current code.

Facts should have one owner. Correct stale prose by linking to its owner rather
than creating another synchronized copy.
