# Agave replay alignment operation

## Contract and ownership

The isolated confirmation-first slot experiment has a narrowly authorized
admission/publication exception recorded in [STATUS](../../STATUS.md#current-decision).
It does not close or redefine the alignment phases below.

Operator direction, 2026-09-19: **pinned Agave defines replay behavior 1:1**.
BM optimizes the surrounding shred delivery, low-memory storage and fanout.
Any divergent replay behavior is a defect to correct, not a policy to preserve.
This requirement does not assert current compliance or a measured speedup.

[STATUS.md](../../STATUS.md#active-replay-alignment-operation) is the sole owner
of active order, progress, next action, approvals and blockers. This document
owns the repeatable method and phase contracts. [CLAUDE.md](../../CLAUDE.md)
owns session/host policy. Old design approvals do not authorize this operation's
publication, host changes or store reuse. Current documentation setup authorizes
no account-layer redesign; RA-5 needs a separate explicit design decision.

Preserve native admission, account visibility/loading, dependency ordering,
verification, execution/commit effects, failure handling, cleanup and completion
barriers. Preserve native orchestration wherever possible. Incidental thread
interleavings need not match, but scheduling rules and observable guarantees must.
Existing BM tests that codify divergent behavior must be corrected against the
native contract, not treated as authority for desired behavior.

```text
BM shreds / recovery / repair
    -> ordered, identity-bound entry input
    -> Agave entry processing / admission / verification
    -> Agave scheduler / priority / reusable worker sessions
    -> native execution with BM account/commit integration
    -> required completion / freeze boundaries
    -> BM persistence and lifecycle-bound fanout
```

### Native sharing before local adaptation

1. Import existing pinned production implementations directly.
2. Where a seam is missing, expose/extract the smallest reusable implementation
   in the maintained Agave fork. Agave's production caller and BM must both use
   it. A BM-only helper or copied implementation placed upstream is not sharing.
3. Keep necessary BM orchestration adaptations source-aligned, with narrow
   adapters, source provenance and reviewable integration patches.

Do not import AccountsDb ownership merely to resemble native code. Do not put BM
store formats, memory accounting or fanout policy into Agave. A dedicated replay
integration crate is an implementation option once the production call graph
establishes its boundary, not a prerequisite architecture rewrite.

For an approved paired change, validate native production callers, record exact
BM/Agave SHAs and feature/dependency deltas, and update the pin/lock coherently.
No floating revisions, production dev-feature workaround or incidental dependency
upgrade. Commit/push/publication require explicit authorization; the older
[runtime-import plan](agave-runtime-imports.md) is technical precedent, not renewed
permission. Public-upstream submission is a separate decision.

## Common slice procedure

### 1. Inspect and compare

Re-establish BM worktree/revision and actual Cargo-pinned Agave identity. Inspect
definitions, production callers, tests and error paths. Compare control flow,
state lifetimes, work granularity, pools, queues/priority, locks, allocations,
backpressure, completion and restoration. Record source paths/functions against
the audited SHAs rather than relying on stale line numbers.

Classify each difference as a parity defect, duplicated native implementation,
missing reusable native seam, behavior-preserving BM integration, resource setting,
or unresolved contract blocker. Structural differences are audit leads; establish
their semantic impact. No register may authorize alternative replay semantics.

### 2. Attribute and propose

Use existing evidence first, then the narrowest missing measurement. Distinguish
CPU from wall, overlapping worker time from exposed delay, dependency stalls from
missing ready work, traversal from page faults, and per-slot from per-root costs.
Historical reports guide selection but do not establish the current baseline.

Propose one bounded slice: native imports/extractions, BM adapters, local code to
remove, parity fixes, resource/failure contracts and exact validation. A correctness
defect needs correction regardless of performance impact. If it requires a gated
account design, record the blocker and seek approval instead of silently widening
scope. Do not batch unrelated storage/scheduler/verification changes in one trial.

### 3. Share, align, validate, remove

Implement the native/shared boundary, structurally align the remaining adaptation,
and remove the displaced production path after validation. Run narrow meaningful
checks first, then required integration gates. Preserve failure/evidence capture
without changing native error semantics. Use native-path differential fixtures
where possible; BM-vs-BM output equality alone is not Agave parity proof.

Same-input performance comparisons must record revisions, features, thread counts,
entry/transaction distribution, retained depth, warm/cold state, memory and faults.
Runtime tests additionally name ingress, workload window, build/run identity,
oracle accounting and before/after uncertainty. Do not restart repeatedly and
attribute page-cache warming to a code change.

### Common closure checklist

- [ ] Structural comparison and behavioral defects documented at exact revisions.
- [ ] Native import/extraction decision and remaining integration contract recorded.
- [ ] Known defects corrected; any unresolved contract mismatch remains a blocker.
- [ ] Relevant native/BM parity, ordering, failure and cleanup checks pass.
- [ ] Memory ownership, bounds, pressure progress and backpressure validated.
- [ ] Performance measured using appropriate boundaries, including neutral results.
- [ ] Superseded implementation removed; provenance/anti-drift checks established
      for imported or adapted source.
- [ ] Status handoff and revision-specific evidence updated with unrun gates explicit.

Source alignment, local gate, live correctness and performance acceptance are
separate outcomes. No phase closes by intent or by zero mismatches alone.

## RA-1: Root maintenance

**Goal:** reduce measured maintenance overhead while preserving native root
transition effects and BM persistence guarantees.

- Compare root selection/adoption, cache pruning, status advancement, publication,
  durable barriers and failure ordering with native callers.
- Reconcile current code with the [iteration-2 attribution](../reports/2026-09-15-p1-root-cost-iteration2.md)
  and [lag profile](../reports/2026-09-15-p1-lag-episode-final-profile.md).
- Prefer native root/status/cache transitions over local copies; keep BM-specific
  persistence attached at explicit boundaries.
- Select one measured existing-mechanism improvement among preimage capture,
  publication, status advancement and rebase; measure slices separately.
- Validate surviving descendant/sibling visibility, root/environment-aware cache
  pruning, statuses, checkpoint/evidence guarantees, rebase-then-execute, partial
  failure and pressure behavior.

**Account boundary:** do not redesign account views, ancestry indexes, lookup
caches, store layout or ownership under a root/rebase label. Escalate such a
proposal to RA-5. Allowed maintenance work must preserve existing account design.

**Exit:** common checklist plus lower matched-state maintenance cost without
shifting cost into reads, future root work, backlog or retained memory. A measured
no-opportunity finding must name any remaining blockers, not claim optimization.

## RA-2: Sanitation and preparation

**Goal:** follow native entry-segment validation/admission and parallel processing.

- Compare `confirm_slot_entries` and callers with BM's whole-slot preparation.
- Replace one-entry calls that defeat cross-entry native parallelism.
- Preserve original entry/transaction coordinates, ALT bank view and native
  admission/error ordering; evidence hooks must identify the actual failed input.
- Remove avoidable clones/allocations where native ownership permits.
- Determine the ordered completed-entry-range contract required from BM shreds.
  Whole-slot-only intake is an integration gap to resolve, not a grandfathered
  replay policy; evaluate incremental input separately from sanitation parallelism.
- Keep native sanitation upstream; expose the minimum coordinate/evidence seam
  only when necessary and used by native production.

**Exit:** common checklist plus threshold/entry-distribution fixtures, malformed
inputs and ALT failures, no omitted/reordered transactions, segment/whole-slot
equivalence where applicable, and measured preparation/total replay wall effects.

## RA-3: Scheduler delivery and lifecycle

**Goal:** share native orchestration around the dependency engine, not just its
selection primitive.

- Compare task construction/submission, usage-queue ownership, admission caps,
  priority channels, completion handling, session reuse and token lifetimes.
- Measure ready-work availability, worker idle intervals, completion-to-dispatch
  latency, task construction and setup/teardown before attributing low CPU usage.
- Extract reusable native scheduler/session machinery where feasible. Keep BM's
  execution/commit callback narrow; completion must follow all required commit
  effects before native descheduling releases dependents.
- Preserve unblocked-chain priority at both scheduler and handler boundaries.
  Do not lift an outstanding-task cap in isolation from native priority queues.
- Resolve bounded-memory integration without dropped work or changed replay
  semantics. An incompatible backpressure design is a blocker, not an exception.
- Reuse sessions with correct native thread-local token ownership. Singleton SVM
  calls are shared with Agave unified scheduling, not a BM-only optimization flaw.

**Exit:** common checklist plus dependency/write/read ordering, priority under
independent backlog, width-one liveness, commit visibility, panic/rejection drain,
quiescence before restoration, cross-bank session isolation, pressure checks and
native/BM state/hash evidence. Report refill/lifecycle and total-wall effects.

## RA-4: Verification orchestration

**Goal:** reproduce native tick checks, early PoH submission, independent signature
verification, result collection and required completion before freeze.

- Compare native submission/error paths and pool responsibilities.
- Submit PoH at the native-aligned point; submit signatures after sanitation
  without waiting for PoH completion.
- Prefer native asynchronous verification machinery; distinguish sanitation
  capacity from verification capacity instead of moving contention unintentionally.
- Integrate evidence without a separate BM verification or failure policy.
- Test bad ticks/PoH/signatures, sanitation/execution failure with pending verify,
  panic/failure cleanup and no successful freeze/publication before required checks.

**Exit:** common checklist plus explicit resource parameters and measurements of
verify duration, join tail, execution contention and total wall. A large overlapping
verify timer is not removable replay wall time. A neutral speed result does not
excuse a known behavioral defect.

## RA-G: Post-alignment performance assessment

**Mandatory boundary before account optimization.** Close RA-1–RA-4 gates and
produce a dated report identifying the integrated revision pair and remaining
uncertainty before selecting RA-5. If parity blockers remain, state them and do
not label the baseline fully aligned.

Record workload, entry/transaction distribution, features/threads, serial prep,
execution, scheduler readiness/refill, verification and exposed join tail,
root maintenance, account resolution, memory/pressure/page faults, and oracle
coverage. Preserve reproducible inputs/settings for the later account comparison.

This isolates later BM design changes from replay alignment. It does **not** prove
all residual time is caused by BM: native execution/workload, hardware, contention,
ingress and page-cache effects still require attribution. Lack of a meaningful
matched reference remains an explicit limitation.

## RA-5: Account-layer optimization

**Last, and design-approval gated.** Audit/measurement can identify costs earlier;
optimization or representation changes wait for RA-G and explicit operator approval.

The proposal must name the measured residual bottleneck, account-view/storage
changes, ownership and memory cost, invalidation/visibility semantics, root/rebase
and rollback effects, native integration contract, alternatives considered,
expected benefit, validation and stop conditions. A correctness redesign needing
earlier action still requires an explicit approval and recorded sequence change.

After approval:

- Map native request -> BM scratch -> retained ancestry -> rooted/base storage.
- Separate traversal, repeated reads, copying, locking and base-store faults.
- Reuse native loading behavior; optimize BM's supplied account view without
  importing AccountsDb ownership or introducing independent loading policy.
- Validate siblings, deep ancestry, absence/deletion/recreation, active writes,
  rejection/restoration, root/rebase and native-equivalent outputs/hashes.
- Compare against RA-G under controlled depths/distributions, warm/cold conditions,
  retained bytes, execution wall and root costs; avoid merely moving the work.

**Exit:** common checklist plus approved design, exact visibility, bounded metadata,
reproducible targeted improvement and explicit end-to-end attribution limits.

## Multi-session contract

At startup read policy, current status and this operation. Inspect actual worktree
and pins; preserve other work; reconcile unfinished changes with the handoff. Resume
the recorded bounded slice rather than restarting the architecture discussion.

At session end replace the active handoff in STATUS with:

| Field | Required content |
|---|---|
| Slice | Phase ID, bounded objective and actual completion state |
| Identity | BM SHA/worktree changes, exact Agave SHA and feature/pin changes |
| Findings | Proven defects/costs versus hypotheses, source/report links |
| Changes | Native sharing decision, integration changes and displaced code |
| Validation | Exact commands/results, failures and explicitly unrun gates |
| Blockers | Technical issue or specific design/authorization decision needed |
| Next action | One concrete next step |
| Runtime | Only verified host/run/store facts, if inspected, with time/revision |

Keep technical findings and measurements in dated reports, active state only in
STATUS, landed changes/validation in CHANGELOG, and stable policy in CLAUDE.
Historical reports are immutable. Do not copy inventories across these owners.
Host work follows current policy; old runs/permissions are not implicitly resumed.

## Completion

All five targets need evidence-backed closure: defects corrected, native/shared
implementations used, remaining adapters behavior-preserving, old paths removed,
provenance and meaningful tests present, resource behavior validated and performance
attributed. No “accepted replay deviation” category exists. The resulting engine
is Agave-defined replay through BM surroundings, not an independent BM replayer.
