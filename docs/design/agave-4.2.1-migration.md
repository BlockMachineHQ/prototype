# Agave 4.2.1 migration

> **Superseded migration plan:** the source-export-only fork restriction and
> executed-vote-oracle gates below belong to the original migration, not the
> current native Bank replayer. `Cargo.toml` and `Cargo.lock` own dependency
> identity; `ops/check-source-provenance.py` and `ops/agave-source-manifest.txt`
> check production source provenance. Current execution/policy owners are
> `lib/replay/src/execution.rs` and `lib/replay/src/policy.rs`; bootstrap is
> `bin/bm/src/bootstrap.rs`. `STATUS.md` owns current acceptance. Historical
> paths, phase instructions and pins below are not current implementation instructions.

## Decision

Migrate bm from its pinned Agave 4.1.2 fork to Agave 4.2.1 before resolving the
tracked runtime bugs. The migration line starts at `v0.1-cleanup @ c2b3a38` and
is named `agave-4.2.1`. Changing the base does not close any tracked bug.

The target upstream identity is
`anza-xyz/agave v4.2.1 @ c4b48df969a9e4f121e14a389bd7bec34c752507`.
bm will use a BlockMachineHQ fork pinned by revision because upstream does not
expose the Bank-free shred recovery wrapper bm uses. The fork delta must contain
only that export; the broader FEC validation work from `f64e58c` is not part of
this migration.

## Acceptance

The product gate is a fresh mainnet bootstrap followed by replay from F1's Jito
ShredStream ingress. The clock starts at the first exact oracle match and runs for
48 uninterrupted hours. Success also requires a clean checkpoint, clean process
exit, reopen of that checkpoint, at least 128 newly reconciled exact matches
within two hours, and a second clean stop.

Existing missing-ALT, confirmation-stall, memory-envelope, and FEC-identity bugs
remain acceptance risks. They are addressed on the migrated base before the soak
when not already eliminated or deterministically contained by verified 4.2.1
behavior.

## Research findings

The 4.2.1 rebase changes approximately 30 direct Agave monorepo dependencies.
`solana-svm-transaction` leaves the Agave workspace and resolves from crates.io
at 4.2.0. `solana-stake-interface` moves from 3.1.0 to 4.3.0. The target Agave
toolchain is Rust 1.96.1.

The known network compile change is an added optional XDP sender in
`GossipService::new`; bm does not use XDP and passes `None`. Shred recovery,
sigverify, leader scheduling, legacy repair encoding, and streamer receive are
otherwise structurally compatible. Agave 4.2.1's private Merkle recovery is
unchanged from the pinned implementation, so no recovery-algorithm change is
justified during the rebase.

Protocol behavior requiring explicit parity work includes:

- transaction-v1 activation, size limits, and inline transaction configuration;
- touched-account writeback and stake-cache filtering;
- priority-fee-only distribution and relaxed collector rent checks;
- the 4.2.1 feature catalogue and rekeyed feature identities;
- the 6960 lamports-per-byte-year rent reset and stake-program v5.1 migration;
- fixed-point stake activation, cooldown, and reward calculations;
- removed minimum-delegation reward filtering;
- rent-driven stake-delegation adjustment and inflation commission collectors;
- delayed slot-time parameter changes affecting PoH, timestamp, inflation,
  reward partitions, and execution limits;
- SlotHashes serialization compatibility and sysvar-cache behavior.

The bank-hash operation itself remains structurally unchanged. bm may retain its
net-delta lattice architecture only if its effective account write set matches
Agave, making touched-account filtering protocol-critical.

Alpenglow and fast leader handover remain deterministic fail-closed boundaries.
Block-ID repair variants and conflicting-FEC identity existed before 4.2.1 and
remain tracked P0-10 work rather than migration additions.

## Implementation sequence

### 1. Source identity

Create `BlockMachineHQ/agave:bm-4.2.1-shred-exports` from the upstream tag, port
only the public Bank-free recovery wrapper, test it, audit the fork diff, push it,
and pin bm to the immutable commit.

### 2. Dependency fixpoint

Update the Agave crate family as one unit. Regenerate the patch table from the
resolved graph, remove the obsolete `solana-svm-transaction` patch, update SDK
boundary pins required by 4.2.1, and reject mixed registry/fork copies or
incidental dependency upgrades without a documented reason.

Compile the narrowest crates first. Compiler-driven adaptations must preserve
explicit protocol values and may not introduce guessed defaults.

### 3. Transaction and fee parity

Port transaction-v1 admission and configuration while retaining the v0 ALT path.
Use SVM touched flags for successful writeback and stake-cache updates. Reproduce
4.2.1 fee distribution and collector checks, including priority-only fees.

### 4. Feature and timing parity

Update feature identities and boundary fixtures. Port the rent reset and stake
v5.1 migration. Persist or deterministically reconstruct effective slot-parameter
history so delayed timing changes produce exact PoH, timestamp, inflation, reward,
and execution-limit behavior.

If a newly active feature cannot yet be reproduced, halt before its effective
slot with a typed fatal rather than replaying guessed state.

### 5. Stake and reward parity

Port fixed-point stake math, remove the retired minimum-delegation filter, apply
rent-driven delegation adjustments at calculation and distribution, and reproduce
inflation collector validation, burning, incinerator, capitalization, and
EpochRewards accounting.

### 6. Bootstrap and persistence

Update manifest restoration, epoch context, reward reconstruction, generated
artifacts, and schema state only where new runtime state cannot be derived. Any
schema change requires deterministic clean-restart tests and remains incompatible
with earlier state unless an explicit migration is justified.

### 7. Validation

Run focused crate tests before workspace-wide checks. Required regression classes
include transaction v1, v0 ALT non-regression, untouched writable accounts,
priority-only fees, collectors, fixed-point stake vectors, reward accounting,
rent reset ordering, delayed timing activation, SlotHashes bytes, and deterministic
boundary restart hashes.

The local release gate is:

```text
cargo test --workspace --locked
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build -p bm --release --locked
```

Protocol-critical fixtures should be generated or checked against the pinned
4.2.1 source, not inferred from prose or an adjacent Agave branch.

### Current implementation status

The dependency/API base, transaction v1, touched writeback, fee changes, removed
reward minimum, fixed-point stake dispatch, 6960 rent reset, stake-v5.1 migration,
and SlotHashes/SlotHistory wincode paths are implemented in the migration working
tree. Slot-time reductions and SIMD-0392 reward adjustment deterministically halt
when active until their stateful implementations land. Transaction-fee custom
collectors remain supported; the new 4.2.1 inflation-commission collector and burn
accounting remains open.

A 2026-08-18 public-mainnet query at finalized slot `440041338` found none of the
queried new/rekeyed feature accounts. This permits local testing of the current
mainnet path but does not replace a feature-account check against the eventual D1
candidate snapshot.

### 8. Acceptance blockers

After the 4.2.1 base is locally green, reproduce and resolve the observed ALT,
confirmation-stall, memory-envelope, and invalid-entry/FEC failures in their
recorded order. Keep fixes minimal and evidence-driven. Do not expand deterministic
FEC conflict rejection into multi-FEC recovery without a separate decision.

### 9. D1 gate

Before D1 writes, record the exact candidate revision, commands, fresh paths,
snapshot and F1 identities, resource bounds, evidence, and stop conditions in
`STATUS.md`. D1 currently has 31 GiB RAM, no swap, approximately 412 GiB free
disk, and no Rust toolchain on `PATH`; prerequisite installation or an artifact
build path must therefore be explicit.

Use fresh paths and a fresh network snapshot. Never touch the dirty 2026-08-16
store. F1's repository-configured source is `159.195.49.63`, D1 is configured as
`152.53.86.48:8001`, and the repository firewall permits that source; live
readiness must still be verified before launch.

During the soak preserve process, host, ingress, replay, fork-choice, shred,
repair, memory, disk, store, worker, and exact hash-accounting evidence. A fatal,
OOM, restart, reconciled mismatch, prohibited drop, prefetch fault, or store error
fails the run and leaves the store stopped. External loss is reported explicitly
and never converted into a silent retry.

## Architecture rationale

The migration separates source identity, compile adaptation, and consensus
behavior so a successful build cannot be mistaken for protocol support. The
minimal fork limits the trusted delta. Feature-derived behavior comes from real
snapshot state, while unsupported behavior fails closed. Existing storage and
Bank-free replay architecture remains unless a verified 4.2.1 invariant requires
change; dependency churn alone is not an architecture justification.
