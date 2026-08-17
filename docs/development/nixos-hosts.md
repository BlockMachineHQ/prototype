# NixOS host workflow

This guide defines how to reason about BlockMachine Nix work safely. It does not
authorize host access or copy mutable values from the configuration.

The exact evaluated revision is the source of truth:

- host declarations: `flake.nix` and `nix/hosts/`;
- service commands and lifecycle: `nix/modules/`;
- package sources, toolchains, and hashes: `flake.nix` and `nix/packages/`;
- firewall and service invariants: `nix/tests/host-policy.nix`;
- secret recipients: `.sops.yaml`;
- current readiness and acceptance state: `PROGRESS.md`.

If this guide disagrees with evaluated code, stop and report the discrepancy.
Do not repair it by choosing whichever value appears safer.

## Mental model

Nix operations are separate actions with separate effects:

1. **Evaluate:** calculate configuration and derivation metadata. This should not
   build, copy, activate, or contact a target host.
2. **Build:** realize package or system closures. This consumes builder resources
   but does not authorize transport or deployment.
3. **Copy:** transfer closures between Nix stores. This changes the destination
   store and may involve signing/trust decisions.
4. **Install/activate:** change a target profile or running system. Activation can
   alter firewall rules, render secrets, and stop/restart services.
5. **Start/run:** start a service, process snapshots, or begin an acceptance run.
6. **Soak/accept:** consume bounded or unbounded host time and make a release
   claim from preserved evidence.

Permission for an earlier action never implies permission for a later one.
Authorization for one host never implies authorization for another.

## Host roles

Do not copy the host table into prose. Inspect the exact revision:

```sh
nix eval --offline .#nixosConfigurations --apply builtins.attrNames
```

The current repository has NixOS configurations for production replay, fanout
and telemetry, and the non-voting Agave snapshot provider. D1 is intentionally
outside `nixosConfigurations`; its repository-managed surface must be inspected
under `ops/d1/` and its runtime remains operator-managed.

A target role does not make it an approved builder. Never infer that P1 may build
or copy A1/F1 closures because historical evidence records such a transfer.

## Authorization preflight

Before any operation beyond source inspection or an offline evaluation requested
for Nix work, check `PROGRESS.md` and obtain authorization naming:

- outcome and exact source revision;
- builder and target hosts;
- allowed action classes: build, copy, activate, start, stop, or soak;
- expected services affected;
- snapshot/data-state handling;
- maximum duration or resource use;
- rollback/stop conditions and evidence to preserve.

Do not install missing Nix tools, configure a remote builder, add a cache, change
trusted users, import unsigned paths, or alter SOPS recipients as an implicit
prerequisite. Report the prerequisite and ask.

Default evaluation must use already available inputs, must not contact a remote
builder or target, and must not update the lock file. If an offline evaluation
cannot proceed, report the missing input; do not fetch it implicitly.

## Source provenance

A deployable closure must come from an exact committed revision and its committed
`flake.lock`. A working-tree evaluation is useful during development but is not
evidence of an exact-revision deployment.

Record at least:

- full Git commit;
- clean-tree result for the source used to build;
- `flake.lock` content hash;
- builder identity and architecture;
- derivation path and realized output path;
- target host and intended action;
- resulting system generation and activation time, if authorized.

Do not update the lock file incidentally. Do not claim that `.` identifies an
exact revision when tracked files are dirty. The Git-aware `.` flake reference is
preferred over `path:.` for development because ignored output such as `target/`
is excluded, but it still represents the current working tree.

## Evaluation

Use evaluation to inspect, not to infer from this guide:

```sh
nix flake check --offline --all-systems --no-build
nix eval --offline .#nixosConfigurations.<host>.config.system.build.toplevel.drvPath
nix eval --offline .#nixosConfigurations.<host>.config.systemd.services
nix eval --offline .#checks.x86_64-linux --apply builtins.attrNames
```

Replace `<host>` only after the operator or requested task names the target.
Evaluation success proves expression consistency, not that packages build, a
service is safe to restart, or an acceptance gate passes.

When reviewing a proposed activation, inspect the evaluated values that matter:

- `systemd.services.<unit>.wantedBy`;
- `unitConfig.RefuseManualStart`;
- `serviceConfig.ExecStart`, `ExecStop`, `Restart`, `KillSignal`, and timeouts;
- SOPS `restartUnits`, ownership, and modes;
- networking/firewall rules;
- package output and system closure.

Use `nix/tests/host-policy.nix` as assertions, not as a replacement for inspecting
the target closure.

## Build gates

Build only the gates relevant to the requested change. An ordinary Rust fix does
not require every NixOS closure unless it changes packaging, configuration, or an
operator-approved acceptance gate.

The current check names are defined by `flake.nix`; enumerate them instead of
copying a list from prose. Distinguish:

- evaluation-only flake checks;
- package realization;
- policy/CLI tests;
- complete NixOS system closures;
- Rust tests, which are not implied merely by realizing packages whose
  derivations disable upstream test execution.

Linux outputs require an authorized Linux builder. Do not silently select a
production host, configure remote builds, or use one target to build another.

## Closure transport

Closure transport requires separate approval naming source and destination.
Before copying, establish the approved signing/trust mechanism. A signature
rejection is a stop condition, not permission to export paths and import them as
root.

Record the closure path before and after transport. Copying a closure does not
authorize changing the target profile, activating it, or restarting a service.

## Activation

Activation is a machine-touching operation. Obtain approval after presenting:

- exact closure and target;
- configuration/profile diff;
- units that will start, stop, reload, or restart;
- secret and firewall changes;
- mutable-state compatibility;
- rollback limits and post-activation checks.

For bm, stopping at the wrong point or exceeding the stop timeout can leave the
store non-reusable. The current persistence behavior must be read from
`lib/store/src/store.rs`, `bin/bm/src/main.rs`, and the evaluated service. Never
activate over a running bm service without an approved clean-stop and checkpoint
verification procedure.

For Agave, inspect the evaluated `ExecStop`, restart policy, ledger paths, and
snapshot state. A system rollback does not imply that a newer mutable ledger is
compatible with the older executable.

Secret changes can restart services through SOPS restart units. Treat recipient,
identity, and credential changes as service operations, not file-only edits.

Do not guess that `switch --rollback` is safe. Separate rollback of a failed
system activation from rollback of an executable after mutable state changed.

## Service start and acceptance

An activated service may be boot-enabled or manually startable according to the
evaluated configuration. That technical capability is not operator permission.

Before starting bm or Agave, require authorization naming the closure, data or
snapshot source, expected network exposure, stop policy, and evidence collection.
A build or activation request does not authorize service start.

The P1 acceptance specification and its prerequisites live in `PROGRESS.md`.
Closing its checkboxes does not authorize the run. If bm exits, OOMs, or halts
fatally, preserve evidence and follow the current clean/dirty store contract; do
not restart, reopen, or force freshness without approval.

D1 qualification is also a host action. Manual archive downloads, extraction,
process start, signaling, and cleanup require explicit permission even though D1
is a development host. The local-archive path removes successfully consumed input
archives (`lib/snapshot/src/lib.rs`); an authorized procedure must keep master
copies outside the run's archive directory and use fresh per-run archive/ledger
paths.

## Destructive installation

`nixos-anywhere` and Disko can erase the declared target disk. They always require
action-specific operator authorization immediately before execution.

The approval request must include:

- target name, address, and verified SSH fingerprint;
- provider/console identity where available;
- exact disk path from the evaluated host configuration and independent target
  verification;
- exact revision and closure;
- partition/destruction summary;
- host-key/SOPS identity preservation plan;
- recovery and abort procedure.

Never substitute a guessed device path. Never reuse authorization issued for a
different target, revision, or disk.

## Secrets

Only encrypted files belong in `secrets/`. Recipient domains are defined by
`.sops.yaml`; rendered ownership and restart effects are defined by Nix modules.
Read `secrets/README.md` before secret work.

Do not decrypt, copy, rotate, re-encrypt, add recipients, preserve host keys, or
render identities merely to unblock another task. Each requires explicit
operator authorization and a service-impact plan.

## Evidence

After an authorized operation, report directly to the operator:

- exact actions and commands;
- revision, derivation, closure, builder, and target;
- before/after service and generation state;
- restarts, interruptions, or deviations;
- validation results and preserved artifacts;
- unresolved uncertainty and actions deliberately not taken.

Dated reports are immutable evidence for their named revision. Their commands
are historical records, not reusable authorization or a current runbook.
