# Agave Runtime Exports and bm Imports

> **Superseded phased integration plan:** native Bank replay now owns the
> protocol operations formerly implemented by BM. Current integration is in
> `lib/replay/src/execution.rs`, `driver.rs`, `policy.rs`, `feed.rs`, and `live.rs`;
> account storage/checkpointing is in `lib/acc-seam/`, and application bootstrap
> is in `bin/bm/src/bootstrap.rs`. `Cargo.toml`/`Cargo.lock` own pins;
> `ops/check-source-provenance.py` plus `ops/agave-source-manifest.txt` own the
> production provenance check. Phases, branch/worktree instructions, old paths
> and oracle gates below are historical rationale, not current authorization or
> acceptance requirements. Current gates belong to `STATUS.md`.

## Decision and Scope

The operator approved this full paired-branch plan on 2026-09-09. Its objective
is shared pinned-Agave production behavior, followed by correctness and measured
throughput improvements, not merely a larger public API. Approval of the plan
does not assert that its phases or acceptance gates have passed.

In scope: expose or extract reusable runtime functions in the Agave fork; import
them in bm and remove displaced local protocol implementations; preserve exact
constants, ordering, layouts, side effects and failure semantics; test production
callers and adapters; address the named correctness, retention, scheduling,
repair, finalized and bootstrap gaps below.

Out of scope: a validator conversion, new serving/product APIs, watchdogs,
automatic recovery, broad storage migrations, higher memory caps, unrelated
dependency upgrades, and implicit host deployment or store reuse. No Agave
dependency on bm crates or bm-specific runtime policy is allowed.
Do not enable dev features to make production imports compile. Existing required
production feature contracts must be recorded and checked explicitly.

## Paired Revision Contract

| Repository | Branch | Base | Current publication |
|---|---|---|---|
| bm | `v0.1-agave-runtime-imports` | `eb3e388aa6592214539bed7e53d62606bc53e094` | Dated slice reports own tested integration identities |
| Agave fork | `bm-4.2.1-runtime-exports` | `3e516432e5d4029c16ee88c59a9bda02e997cb5a` | Cargo pin and dated slice reports own current identity |

The initial fork base contained only the 25-line recovery export over upstream
Agave 4.2.1. The published runtime export is an incremental change, not proof
that all planned extractions exist. Cargo manifests and lockfiles, rather than
branch names or this table, define the dependency actually consumed by bm.

For each slice, publish the tested Agave commit first, then pin bm to its full
immutable SHA, update the lockfile consistently and validate the consumer. Record
the full bm SHA, full Agave SHA, dependency/feature delta, toolchain, commands and
test results together when the paired slice is published. No floating branch
pins, unpublished path dependencies, mixed fork revisions, or rewritten evidence
are acceptable. A failed consumer gate leaves the pair unaccepted. The operator
authorized branch creation and paired publication for this implementation plan.

Prefer visibility-only exports where the production function already exists.
When extraction is necessary, the native Agave production caller and bm must
call the same extracted function. A second implementation, a test-only wrapper,
or a public helper unused by native production does not satisfy sharing. Keep
Bank-dependent orchestration native where needed and expose the smallest real
input/output contract; bm adapters must supply real protocol state, not defaults
invented to fit the signature. Review callers and failure paths as well as the
extracted body. Retain regression coverage when deleting a local copy.

## Phases

### Phase 0: Baseline and Dependency Contracts

Inventory local ports and their pinned native definitions, production callers,
tests and feature requirements. Establish the baseline gate and dependency graph;
verify a single consistent fork identity without dev-feature leakage. Classify
each slice as visibility-only, shared extraction or bm orchestration correction.
Exit requires a reproducible baseline and explicit contracts for the next slice,
not an assumption that exporting code proves integration.

### Phase 1: Small Runtime Exports and Imports

Import timestamp, slot-parameter, stake and reward helpers in small paired slices.
Preserve elapsed-slot history, activation boundaries, stake inputs, reward
rounding, commission and burn semantics. Compare boundary and negative fixtures,
then exercise the bm caller with the exported implementation and remove the
displaced copy. Exit requires normal-feature external usability, native tests,
bm adapter/caller regressions and the full bm gate on the exact new pin.

### Phase 2: Shared Structural Extractions

Cover HSF lookup, CoreBPF, archive stream handling and consensus extraction.
Separate reusable protocol logic from Bank/storage orchestration without making
Agave depend on bm. Native production must use every extracted function. Test
fork identity and unknown ancestry, builtin migration/activation behavior,
archive malformed/truncated inputs and streaming errors, and consensus ordering,
stake weights and root/commitment distinctions. Exit requires caller-sharing
review and differential fixtures, not only an export compilation test.

### Phase 3: Correctness Integration

Address account-lock, snapshot, gossip, sysvar, rent and epoch correctness using
the shared contracts. Test conflicting/duplicate accounts and error precedence;
snapshot/status restoration and clean reopen; verified gossip and delayed
evidence; sysvar bytes and update order; payer/rent outcomes; epoch activation,
stakes, rewards and commission restoration. Include production-path STRAND and
deployment/restart reproductions. Fail closed on missing protocol inputs rather
than weakening validation. Incident acceptance remains separate from a passing
unit test or an apparently equivalent source port.

### Phase 4: Useful Compiled Retention

Improve useful compiled-code retention/admission or avoid recompilation under
unchanged global caps, optional quotas, high-water behavior and wedge limits.
Preserve environment, deployment, ancestry and sibling isolation; refusal must
fall back safely rather than block required bank/root progress. Measure useful
hits, JIT/ELF work, charged lifetime ownership, refusals and durable throughput.
Test first-root warmup and sustained quota saturation, release on retirement,
upgrades/close and restart. A short handler speedup or larger allowance is not
acceptance; status/commitment ownership growth must also be accounted for.

### Phase 5: Transaction Scheduler

Use the shared runtime contracts to improve transaction scheduling while retaining
Agave account-lock/conflict semantics, execution and commit ordering, cost
admission, rejection/error precedence and processed-failure effects. Test
conflicting and independent transactions, saturation, cancellation and root-work
fairness in the production scheduler. Compare serial/reference outcomes on the
same inputs and measure end-to-end throughput, not just worker utilization.

### Phase 6: Repair, Finalized and Bootstrap

Close repair identity/liveness, finalized historical serving-floor and bootstrap
cancellation/supervision gaps. Preserve exact slot/hash/version qualification;
do not substitute current-root bytes for unavailable finalized history. Test
late evidence, missing data, lag beyond retained history, cancellation during
streaming/extraction and supported shutdown. Retain clean-only restart and
terminal-store protections; no automatic retry or new recovery mode is implied.

## Validation and Acceptance

Every slice starts with narrow native and external API tests, then bm adapter
and production-caller regressions, followed by the full local gate. Record
failures as well as successful reruns. Independent execution evidence is a
separate level of proof from source review or fixtures calling the same helper.
All of the following remain explicit acceptance requirements:

- **STRAND:** reproduce and attribute payer/rent and oracle-coverage differences
  with exact input/account provenance; compare resulting errors, fees, balances,
  writes and bank hashes. Do not infer historical resolution from unrelated matches.
- **Deployment/restart:** reproduce deployment after the resume point and later
  program use across the historical ancestry-failure shape, plus upgrades/close,
  environments and siblings. Validate supported clean checkpoint/reopen and new
  exact matches; a synthetic ancestry-only test is insufficient incident proof.
- **Status/commitment growth:** demonstrate bounded ownership over continuing
  roots and delayed evidence, with measured release and no indefinite growth
  hidden behind flat bank counts or compiled-cache quotas.
- **Late oracle:** reconcile identity-qualified late observations, expose pending,
  matched, mismatched and aged-out/unreconciled accounting, and attribute coverage
  holes. Zero mismatches with missing evidence is not a parity pass.
- **Pressure liveness:** sustain required execution, first-root and continuing
  durable-root progress under default caps and optional-cache saturation; exercise
  retirement, evidence headroom and true-wedge fail-closed behavior without OOM,
  silent drops or higher limits.
- **Independent same-input:** capture complete independently executed Agave and
  bm transitions on identical snapshot, feature, transaction/shred and window
  inputs, with immutable provenance and explicit coverage. Shared-helper tests,
  non-strict journals and RPC tip polling do not meet this requirement.
- **At-tip and 48-hour:** demonstrate catch-up and sustained at-tip hold, then
  the full 48-hour acceptance window on the exact published pair with bounded
  memory, advancing roots, reconciled oracle coverage and no mismatch, prefetch
  or flush failure. Include the supported clean-stop/restart cycle. Short
  diagnostics, local gates and earlier revisions cannot substitute for this run.

Any missing input, unclassified failure or unavailable independent evidence leaves
the corresponding gate open. Record revision-specific results in dated reports,
durable blockers in `STATUS.md` and validation events in `CHANGELOG.md`.

## Progress Evidence

The timestamp/slot-parameter slice and its baseline, upstream and integrated
validation are recorded in the [first report](../reports/2026-09-09-runtime-imports-first-slice.md).
The [reward/stake report](../reports/2026-09-09-runtime-imports-rewards-stakes.md)
records the next import, including its native marker behavior correction.
The [consensus report](../reports/2026-09-09-runtime-imports-consensus.md) records
runtime ownership of HSF/leaves with core adapters, avoiding a new core dependency.
The [Core-BPF/archive report](../reports/2026-09-09-runtime-imports-core-bpf-snapshot.md)
records shared checked inputs/admission and the explicit bounded-consumer restrictions.
The [sysvar/rent/reward report](../reports/2026-09-09-sysvar-rent-reward-corrections.md)
records current-account/capitalization corrections and shared ordered rent updates.
The [fee/environment and rejection-repair report](../reports/2026-09-09-admission-migration-rejection-repair.md)
records supported fee admission, native Bank migration comparison and bounded
never-frozen rejection repair, separately from unsupported ancestor recovery.
The [useful-idle cache report](../reports/2026-09-09-useful-idle-cache-retention.md)
records the first bounded retention/admission improvement and its explicit lack
of demonstrated throughput gain; wider payload discovery remains a separate step.
The [verified rediscovery report](../reports/2026-09-09-verified-compiled-rediscovery.md)
records that next bounded step: native-issued provenance and weak discovery of
already-charged allocations, not a strong resident cache or global version index.
The [transaction scheduler report](../reports/2026-09-09-native-transaction-scheduling.md)
records direct native logic integration, entry-admission correction, cancellation
cleanup and transaction-specific measurements without a live throughput claim.
`STATUS.md` owns current progress and remaining blockers. No complete Phase 1,
independent parity, live throughput or 48-hour pass is implied by this slice.

## Host and Worktree Boundary

Implementation uses the isolated `prototype-v0.1-agave-runtime-imports` worktree
and owned `agave-4.2.1-runtime-exports` clone, never Cargo's cache. The original sibling
`prototype-v0.1-fanout` has uncommitted operator A1-resume documentation; do not
edit or copy it. The branch-local warning in [STATUS.md](../../STATUS.md) records
the operator-reported 2026-09-09 04:48Z A1 resume on `7525bef`, without claiming
live verification. A1 remains protected. No host work was performed for the
first local slice, and inherited idle notes are not current clearance. Future
host work must follow current host policy and a selected exact-candidate handoff.
