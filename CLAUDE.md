# BlockMachine agent context

BlockMachine (`bm`) is an MVP-stage, confirmation-gated Solana replayer. It is
not a validator and its bm-local 52% duplicate-confirmation gate is not Solana's
`confirmed` commitment. Known correctness and operational gaps are part of the
current product state; read `PROGRESS.md` before making claims or choosing work.

This file defines agent policy and routes technical questions to their current
source. It intentionally does not duplicate current branch state, CLI defaults,
metric catalogues, host values, runtime constants, soak results, or backlog
details.

## Authority order

When sources disagree, use this order:

1. Rust code and tests define runtime behavior.
2. Evaluated Nix code and policy tests define deployed NixOS behavior.
3. `Cargo.lock`, `flake.lock`, explicit revisions, and hashes define dependency
   identity.
4. `PROGRESS.md` defines current state, observed failures, ordering, acceptance
   gates, and the operator-authorized scope, if any.
5. Dated reports provide evidence only for the revision and conditions they name.
6. Design and reference documents explain rationale or history. They do not
   override code and are not authorization to implement their plans.

Do not resolve a discrepancy by blending sources. Report it and follow the
higher-authority source.

## Session protocol

1. Read `PROGRESS.md`, including `Authorized Now`, before planning work.
2. Inspect the relevant code and tests before relying on prose.
3. Make the smallest change that advances the explicitly requested MVP outcome.
4. Run the narrowest relevant local validation first. Do not invent broad Nix,
   host, soak, or deployment prerequisites for an ordinary code fix.
5. Report assumptions, decisions, deviations, failures, and remaining uncertainty
   directly to the operator. Links supplement the summary; they do not replace it.
6. A durable state, gate, incident, or authorization change belongs in
   `PROGRESS.md`. Revision-specific evidence belongs in a dated report. Do not
   copy technical inventories into either file.

## Authorization boundary

Backlog items, unchecked acceptance gates, plans, reports, TODOs, and historical
commands describe desired outcomes or evidence. They are never authorization.
Operator urgency, a request to "go", or a missing response does not widen scope.

Read-only repository inspection, requested local edits, and bounded local tests
that use existing dependencies are allowed by default. A test request does not
authorize installing prerequisites, fetching new dependencies, starting services,
using remote builders, or consuming material disk/network/time. Stop and obtain
explicit operator approval before:

- expanding a diagnosed bug into another P0, subsystem, protocol-parity target,
  migration, or feature;
- adding or installing a crate, package, toolchain component, service, port,
  credential, secret recipient, Agave-fork change, or other prerequisite;
- implementing a capability when instrumentation, containment, or deterministic
  rejection is the smaller MVP fix;
- accessing P1, F1, A1, or D1; transferring snapshots; consuming material host
  disk/network; starting, stopping, signaling, or restarting a host process; or
  running a host test or soak;
- using one host to build for another, copying Nix store paths between hosts,
  changing trust/signature policy, or importing unsigned paths;
- deploying, activating, rebooting, rolling back, reinstalling NixOS, changing
  firewall/service authorization, forcing a fresh snapshot, or touching an
  identity or host key;
- merging, promoting, checking an acceptance box, or declaring a gate complete.

Authorization must name the scope it permits: outcome, branch or revision,
allowed files/subsystems, hosts, action class, duration/resource bound, and
exclusions. Build permission does not imply copy or deployment permission.
Deployment permission does not imply activation, service start, or soak
permission. Authorization for one host does not authorize another.

If diagnosis reveals an adjacent issue, preserve the evidence and ask. Do not
silently promote it because `PROGRESS.md` gives it a priority. For P0-10,
capturing identity and deterministically rejecting conflicts does not authorize
multi-FEC retention, selection, decoding, or recovery.

Before requesting approval, state:

- intended outcome and minimal proposed scope;
- assumptions and alternatives considered;
- files, dependencies, and prerequisites affected;
- host, network, deployment, or service effects;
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
ordering, byte layout, side effects, and failure semantics. Read the pinned
Agave source before changing such code. Feed real protocol values and fail loud
rather than inventing defaults. The repository dependency pins and patches must
not be changed as a side effect of another task.

## Code source map

Use these locations to answer current technical questions:

| Question | Primary source |
|---|---|
| Workspace and product surface | `Cargo.toml`, `bin/bm/src/main.rs` |
| CLI flags, defaults, and environment | `bin/bm/src/cli.rs`, `bm --help` |
| Runtime lifecycle and shutdown | `bin/bm/src/main.rs` |
| Bootstrap phase/stage definitions | `lib/metrics/src/lib.rs` |
| Metric names and HELP semantics | `bin/bm/src/metrics.rs`, `lib/*/src/metrics.rs` |
| Metric emission/calculation | the emitting module; replay aggregation is in `lib/replay/src/feed.rs` |
| Tip estimator | `bin/bm/src/tip.rs` |
| Verified gossip votes | `bin/bm/src/vote_listener.rs` |
| Confirmation gate and threshold | `lib/shred/src/fork_choice.rs`, `lib/shred/src/vote_tally.rs` |
| Raw descendant vote input | `lib/replay/src/feed.rs` |
| Replay scheduling and execution | `lib/replay/src/feed.rs`, `driver.rs`, `scheduler.rs` |
| Bank hash and vote oracle | `lib/replay/src/bankhash.rs`, `oracle.rs` |
| Persistence/restart contract | `lib/store/src/store.rs`, `bin/bm/src/main.rs` |
| Snapshot discovery/extract | `lib/snapshot/src/`, `bin/bm/src/main.rs` |
| Shred/FEC/window/completion | `lib/shred/src/window.rs`, `decode.rs` |
| Repair | `lib/shred/src/repair.rs` |
| Epoch transitions/artifacts | `lib/replay/src/driver.rs`, `bin/bm/src/epoch_source.rs` |
| Rust dependencies and Agave patch | `Cargo.toml`, `Cargo.lock` |
| Nix inputs, toolchains, packages | `flake.nix`, `flake.lock`, `nix/packages/` |
| NixOS host roles and service behavior | `nix/hosts/`, `nix/modules/` |
| Firewall and service policy assertions | `nix/tests/host-policy.nix` |
| Secret recipient domains | `.sops.yaml`, `secrets/README.md` |
| Current failures, gates, and authorized work | `PROGRESS.md` |
| Host/soak evidence | `docs/reports/` at the named revision |

Search callers and tests as well as definitions. A design document's type name,
file map, metric list, default, or line reference may describe an older revision.

The pinned Agave source identity is defined by `Cargo.toml`/`Cargo.lock`. If a
matching local checkout exists, verify its revision before using it; never assume
a hard-coded local path or branch is current.

## Nix and host operations

Read `docs/development/nixos-hosts.md` before Nix work. Treat evaluation, build,
copy, activation, service start, and soak as separate actions. Technical values
come from the exact evaluated revision, not from prose or an old report.

Do not choose a builder implicitly. In particular, never use P1 to build or copy
an A1 closure merely because an old report did so. Do not use `path:.` to include
ignored output, update `flake.lock` incidentally, import unsigned paths as root,
or run `nixos-anywhere` without action-specific operator authorization.

An activation can stop or restart services and can invalidate bm's clean-resume
state. Inspect the evaluated service, secret restart units, firewall, and closure
diff before requesting activation approval. Never guess rollback safety for
mutable bm or Agave state.

## Documentation classes

- `PROGRESS.md`: current state, ordered candidate work, acceptance specifications,
  and explicit operator authorization. Candidate work is not approved work.
- `docs/development/`: current human procedures and safety policy. Values route to
  code/config rather than being copied.
- `docs/design/`: rationale for current or proposed designs. A proposal requires
  operator approval before implementation.
- `docs/reference/`: external background, not bm implementation truth.
- `docs/reports/`: immutable revision-specific evidence. Historical commands and
  next steps are not current instructions.
- `docs/archive/`: superseded plans and architecture. Never implement them without
  a new operator decision against current code.

Facts should have one owner. Correct stale prose by linking to its owner rather
than creating another synchronized copy.
