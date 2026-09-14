# Agave processed and confirmed observer-bank parity

> **Superseded implementation plan:** this document preserves the observer-bank
> design and its revision-specific execution record. Its BM-local observer banks,
> adapted Tower, vendored parity harness, parser tooling and vote oracle have
> been replaced or removed. Old file inventories and commands below refer only
> to that design; they are not current source pointers or operational authority.
> Current native Agave integration lives in `lib/replay/src/execution.rs`,
> `driver.rs`, `policy.rs`, `commitment.rs`, `feed.rs`, `live.rs`, and `bridge.rs`.
> Account views/checkpoints belong to `lib/acc-seam/`. Native local roots and
> published finalized commitment are distinct; the former BM oracle gates are
> retired. Current acceptance belongs to `STATUS.md`.
>
> The actual commitment-bank capture producer remains in
> [`bin/bm/src/bank_capture.rs`](../../bin/bm/src/bank_capture.rs), with collection
> semantics in [`lib/bridge/src/bank.rs`](../../lib/bridge/src/bank.rs) and
> [`lib/bridge/tests/banks.rs`](../../lib/bridge/tests/banks.rs). It is not a
> vote-oracle capture. These production owners define the current contract.

> **Status: revision-2 design rationale with execution state; not runtime
> authorization.** Revision 2 (2026-08-31) folds in a three-agent design audit
> (bm-code audit, pinned-Agave audit, adversarial review) and records the
> operator decisions from that review: a rooted-only durable store with a
> RAM-only confirmed chain, block-identity work sequenced before observer-bank
> work, and slot-keyed confirmed visibility matching pinned Agave exactly.
> Execution state: Phase 0 executed 2026-08-31 through 2026-09-01; the Phase 1
> core landed on the 52%-gate runtime (`4f877da`…`c97debd`, blocker-4 fix
> `db3ae38`) with a recorded remainder; the commitment algorithms this design
> defines for Phases 4-5 (exact-hash >2/3 `confirmed`, supermajority-root
> `finalized`) landed additively on the 52%-gate runtime (`df8a7c4` /
> `2d2e1c6`, [report](../reports/2026-09-02-cluster-commitments-landed.md));
> SIMD-0392 landed (`21f4570`). On 2026-09-02 the operator authorized the
> observer-bank runtime phases (2-6, including Tower-selected `processed` and
> one-shot removal of the 52% latch at Phase 3 completion) and accepted review
> gates 3-5 as designed; gates 1 (strict pinned-observer matched window),
> 2 (post-09-05 ingress), and 6 (vendored cut) remain open — see
> [`STATUS.md`](../../STATUS.md). The sahil observer reference was restarted
> fresh by the operator 2026-09-02 (leg-5, `./run-agave.sh`, Agave's own
> `--accounts-index-limit 25GB`; no cgroup caps; repeat-OOM fallback is
> clearing page cache and restarting). Current runtime behavior is defined by
> Rust code and tests. Current targets, blockers, and acceptance gates remain
> in [`STATUS.md`](../../STATUS.md).
>
> **Reference source:** BlockMachineHQ Agave revision
> `3e516432e5d4029c16ee88c59a9bda02e997cb5a`, which is upstream Agave
> `v4.2.1 @ c4b48df969a9e4f121e14a389bd7bec34c752507` plus bm's
> Bank-free `shred::recover` export.

## Decision under review

Replace bm's confirmation-gated linear replay with an observer-bank model that
reproduces Agave's Tower-era `processed` and `confirmed` account state while
retaining bm's smaller runtime and single-version durable account store.

The target design:

- executes complete viable forks into RAM-only immutable observer banks;
- uses Agave's heaviest-subtree and Tower selection rules for `processed`;
- uses Agave's exact-`(slot, bank hash)`, strictly-greater-than-two-thirds vote
  rule for `confirmed`;
- removes bm's custom 52% subtree latch as a replay, persistence, commitment,
  and root gate;
- keeps the durable single-version delta **rooted-only** (operator decision,
  2026-08-31): it advances exactly at cluster supermajority root and never at
  confirmation. The confirmed chain is a RAM overlay above the store. There is
  no optimistic durable commit and no undo log;
- detects any confirmed-to-root violation, marks the extraction terminal, and
  requires a fresh finalized snapshot rather than implementing rollback;
- publishes a reusable clean checkpoint only after the RAM confirmed chain has
  fully rooted and been applied to the durable delta; and
- keeps `finalized` distinct from `confirmed` and advances it only from cluster
  supermajority-root evidence.

The design intentionally imports Agave's protocol state machines rather than
Agave's validator services. It does not import `Bank`, `BankForks`, `AccountsDb`,
TPU, block production, voting, retransmission, snapshot production, or the full
RPC stack.

## Why this change

The removed custom 52% subtree gate was a local replay-selection rule, not
Agave's bank lifecycle or `confirmed` commitment. It is not an active parity
baseline. The historical `bm-parity` harness and source-cut contract are removed.
Current production source provenance is checked by `ops/check-source-provenance.py`
and `ops/agave-source-manifest.txt`; source identity does not establish independent
execution parity. Runtime selection and publication are defined by
[`policy.rs`](../../lib/replay/src/policy.rs),
[`feed.rs`](../../lib/replay/src/feed.rs), and
[`bridge.rs`](../../lib/replay/src/bridge.rs).

Agave instead executes and freezes competing banks above a root. It selects one
node-local bank for `processed`, tracks exact-hash cluster votes independently
for `confirmed`, and retains rollback-capable state until rooting. bm needs the
first two semantics for API parity, but does not need to survive a violation of
Solana's optimistic-confirmation safety assumptions without rebuilding.

## Parity contract

Parity is defined against one deterministic Agave observer profile, not against
an arbitrary voting validator. `processed` is node-local because Tower state,
identity, vote account, input ordering, and propagation state affect when Agave
publishes a votable bank.

The proposed reference profile is:

- the pinned Agave revision above;
- the same snapshot, shreds, replay votes, verified gossip votes, and event
  ordering as bm;
- a deterministic zero-stake synthetic identity and vote account;
- no authorized voting keys and no vote transmission;
- a fresh Tower seeded from the bootstrap root, from a fresh Tower file every
  run (pinned Agave persists Tower even when not voting, so the harness must
  not restore a mid-session Tower); and
- the same deterministic profile recreated after a reusable clean restart.

Phase 0 must prove that this is a valid Agave `--no-voting` reference profile.
The audit confirmed the profile is upstream-supported: `--no-voting` still
publishes `processed` because `handle_votable_bank` updates the commitment
cache before `push_vote` short-circuits without keys
(`core/src/replay_stage.rs:3121-3127, 3197-3199`), a synthetic vote account is
tolerated (`validator/src/commands/run/execute.rs:890-897`,
`core/src/consensus.rs:1654-1672`), and `confirmed` never requires the node's
own vote. Phase 0 must additionally verify empirically that the zero-stake
identity makes the propagation precondition vacuous and must not cross
Alpenglow activation (`handle_votable_bank` asserts pre-Alpenglow,
`core/src/replay_stage.rs:3051`). If the profile cannot run without additional
state, implementation stops and this contract is revised before bank work
begins.

Parity evidence is two-tier, because node-level event-ordering equality
between two independently networked processes is not achievable:

1. **Algorithm tier (exact):** the vendored Agave modules run their upstream
   unit tests unmodified, and shared synthetic fixtures (sibling banks,
   replay/gossip votes, duplicate hashes, root transitions) drive both bm's
   ported state machines and pinned Agave's identical modules with identical
   inputs.
2. **Node tier (transition-exact, timing-tolerant):** the live observer
   profile and bm must produce the same processed/confirmed `(slot, hash)`
   transition sequences; arrival timing may differ, divergence in the
   transition sequence may not.

At each comparable transition:

```text
bm processed (slot, hash, account state) == reference Agave processed
bm confirmed (slot, hash, account state) == reference Agave confirmed
```

The comparison includes changed account bytes, capitalization, block height,
recent blockhash state, and status-cache results. Matching slot numbers alone
is not sufficient. Account-state equality is asserted at the algorithm tier on
shared fixtures; the node tier asserts the transition sequences.

## Commitment meanings

### Processed

`processed` is one selected, fully replayed and frozen bank. It is not every
incoming shred or every completed block.

In pinned Agave:

1. replay creates and freezes viable child banks;
2. `HeaviestSubtreeForkChoice` selects the best overall bank;
3. Tower switch, lockout, vote-threshold, and propagation checks select a
   votable bank;
4. `handle_votable_bank` publishes that bank through the commitment cache; and
5. RPC resolves `processed` to that bank, falling back to the root bank with a
   warning if the cache slot is missing from BankForks
   (`rpc/src/rpc.rs:378-396`).

Relevant pinned source includes `core/src/replay_stage.rs:1257-1350`,
`core/src/consensus/fork_choice.rs:313-490`,
`core/src/commitment_service.rs:207-243`, and
`runtime/src/commitment.rs:116-121`.

bm must therefore retain the minimal Tower and switch state needed for
Agave's selection, fed by both successfully replayed votes and verified gossip
votes: pinned Agave's switch-threshold proofs consume gossip votes for frozen
banks (`max_gossip_frozen_votes`, `core/src/consensus.rs:1220-1270`), and vote
slots feed propagation statistics (`core/src/replay_stage.rs:4683-4853`).
Gossip votes still never enter HSF subtree weights. For the zero-stake
reference profile the propagation precondition degenerates — the identity is
never in the leader schedule, so `is_leader_slot` is always false and the
leader-propagation requirement is vacuously satisfied
(`core/src/consensus/progress_map.rs:392-417`); the shadow Tower implements
the same degenerate behavior, which Phase 0 verifies empirically. Publishing
`HeaviestSubtreeForkChoice::best_overall_slot()` directly would be a different
commitment.

### Confirmed

`confirmed` is the highest frozen bank whose exact `(slot, bank hash)`
received direct last-vote attestations from strictly more than two-thirds of
the epoch stake. Verified gossip votes and successfully replayed votes feed
this tally. Votes for descendants do not count as votes for the slot. The
threshold is `VoteStakeTracker`'s truncated crossing test: stake crosses when
`old_stake <= floor(total_stake * 2/3) < new_stake`
(`core/src/consensus/vote_stake_tracker.rs:14-37`).

Relevant pinned source includes
`core/src/cluster_info_vote_listener.rs:64-124,683-800,822-928`,
`core/src/consensus/vote_stake_tracker.rs:14-37`, and
`rpc/src/optimistically_confirmed_bank_tracker.rs:188-405`.

Visibility is **slot-keyed, matching pinned Agave exactly** (operator
decision, 2026-08-31): the pending set is a `HashSet<Slot>`, the notification
carries only the slot (`cluster_info_vote_listener.rs:793-798`),
`notify_or_defer` publishes on freeze without re-checking the hash
(`optimistically_confirmed_bank_tracker.rs:188-219, 361-384`), and RPC
resolves `confirmed` to the bank at that slot
(`rpc/src/rpc.rs:351-359`). If `(slot, H)` crosses the tally while bm holds a
frozen `(slot, H')`, bm serves `H'` as confirmed, exactly as the reference
would. Exact-hash discipline lives in the tally, not in the freeze gate.

A confirmation notification may arrive before its bank freezes. The
notification remains pending and becomes externally visible after a frozen
bank at that slot exists.

### Duplicate confirmed

Agave's 52% `DUPLICATE_THRESHOLD` remains only where pinned Agave uses it:

- exact-hash duplicate detection;
- duplicate repair and fork-validity transitions; and
- bank-hash verification evidence.

It does not gate execution, select an API commitment, authorize persistence, or
advance a root. Duplicate confirmation is nevertheless not inert with respect
to commitment: it triggers dump/repair of the losing version and HSF marks
duplicate-confirmed forks (`is_duplicate_confirmed`), which changes which
banks exist and are selectable. It is an input to the same state machine, not
a gate on it. The current bm-local hash-blind subtree latch and its
`ConfirmedGate` API label are removed from the target architecture.

### Finalized

`finalized` is the highest matching ancestry supported by strictly more than
two-thirds of stake in vote-account root slots, aggregated per
`aggregate_commitment` and `get_highest_super_majority_root`
(`core/src/commitment_service.rs:54-64, 246-319`, with the node's own vote
account overridden by its live Tower state at `:264-269`). It is separate
from optimistic confirmation and normally trails it by Tower lockout depth.

bm may publish finalized later than Agave, but it must never publish it earlier
than the observed cluster supermajority root. Finalized parity is not a goal of
this proposal.

## Conditional safety of confirmed state

Under Solana's safety assumptions, a confirmed exact-hash bank should eventually
root:

- no more than one-third protocol-violating stake;
- honest validators preserve Tower across restart;
- validators obey lockout and switch rules; and
- all observers use the same epoch stake context.

This is a conditional protocol safety guarantee, not a storage invariant.
Pinned Agave explicitly detects an optimistically confirmed slot that later does
not root in `core/src/optimistic_confirmation_verifier.rs`, and its local-cluster
tests deliberately induce that outcome by breaking Tower assumptions.

No repository-backed production occurrence was established during this design
audit. The existence of a verifier and recovery paths is nevertheless sufficient
reason not to label confirmed state finalized.

bm's containment contract (rooted-only store, operator decision 2026-08-31):

1. The durable single-version delta advances only at supermajority root. No
   confirmed-but-unrooted write ever reaches the store, so a confirmed-to-root
   violation can never corrupt durable bytes; the store is rooted-consistent
   by construction.
2. The confirmed chain is a RAM overlay above the rooted store. Processed and
   confirmed reads resolve from frozen observer banks over that chain.
3. Every confirmed `(slot, hash, parent)` enters a pending-root evidence set.
4. A matching supermajority root applies the already-replayed chain to the
   delta, retires the evidence, and may advance finalized.
5. A same-slot different-hash root or a root outside the applied ancestry is
   a detected violation.
6. The violation path stops publication, poisons the extraction, refuses
   checkpoint publication, and requires a fresh finalized snapshot. Although
   the durable bytes remain rooted-consistent, restarting from the interrupted
   store is not attempted; salvage would be a separate future operator
   decision under the reuse-is-clean-only rule.

The guarantee is therefore:

> bm reproduces Agave processed and confirmed state while Solana's optimistic
> confirmation safety assumptions hold. A detected violation terminates the
> extraction; durable state never receives an unrooted write.

Downstream consumers must not treat a bm confirmed event as finalized.

## Runtime architecture

### ObserverForks

One replay coordinator owns a fork map:

```text
(slot, bank_hash) -> Arc<FrozenObserverBank>
```

It owns topology, duplicate validity, dead-bank state, fork selection, shadow
Tower, processed/confirmed selectors, pending root evidence, and pruning
under the retention bounds below. These small state transitions run on the
existing replay coordinator rather than in separate Agave commitment,
optimistic-confirmation, or drop-bank services.

### ObserverBank

An observer bank is mutable while replaying and immutable after freeze. A child
uses copy-on-write state over an immutable parent. Failed replay or cost
admission drops the child without changing its parent, siblings, or durable
store, per the drop-versus-halt taxonomy below.

Branch-local state includes:

- slot, parent, block ID, final blockhash, and bank hash;
- account writes and tombstones;
- accounts LT-hash accumulator and freeze inputs;
- recent blockhash queue and sysvar state;
- capitalization and block height;
- stakes and vote-account state;
- feature, epoch, rent, inflation, fee, and reward state;
- SVM processor slot and epoch view;
- exact fork graph for program-cache visibility;
- status-cache ancestry and per-bank cost tracker; and
- the frozen net changed write-set used by subscriptions.

Immutable state shared across banks includes the durable root store, epoch
schedule, hard forks, frozen epoch stake tables, feature definitions, program
code/runtime environments, and frozen parent.

The current `SingleForkGraph` (`lib/replay/src/driver.rs:82-104`) cannot
survive sibling banks and must be replaced by an exact `(slot, bank hash)`
ancestry graph, including the program cache's `ForkGraph` visibility surface.

### Drop versus halt

Today any replay failure is a hard halt ("a slot that does not replay to the
protocol-correct result is a HARD HALT, not a skip",
`lib/replay/src/feed.rs:1736-1745`). Observer banks replace that single rule
with a taxonomy:

1. **Protocol-class dead bank.** The block is invalid by Agave's own
   bank-death rules (failed verification, over-cost admission, dead ancestor).
   The child is marked dead in the fork map with typed evidence; siblings and
   parent are untouched. This matches Agave, where for example a missing
   address-lookup table is a per-transaction failure, not bank death; under
   parity the recurrent ALT fatal (STATUS blocker 3) moves toward
   per-transaction failure semantics while its evidence sidecar is retained.
2. **Divergence fatal.** bm's execution disagrees with Agave semantics where
   Agave succeeds — bank-hash mismatch on the selected chain, accounting
   imbalance, SVM-direct divergence. This remains a hard halt and a
   persistence refusal, exactly today's discipline.
3. **Missing prerequisite.** bm cannot yet execute what Agave executes. These
   become dead banks with loud evidence rather than process fatals; observer
   banks replay strictly more blocks (losing branches, duplicate versions),
   so evidence volume multiplies and classification must stay explicit.

When a dropped bank is later confirmed or rooted by the cluster, the
dead-bank ledger must record that confirmation-of-death, because that is the
signature of a bm-side false death. Halt-class events keep the current fatal,
mismatch-reporting, and fresh-snapshot consequences.

### Account reads

The bridge publishes immutable bank handles, not independent slot atomics:

```text
processed_bank: Arc<FrozenObserverBank>
confirmed_bank: Arc<FrozenObserverBank>
```

Each request pins one handle. Context slot, account data, block height, and
blockhash validity all resolve from that bank. A response may not combine a
frontier slot with flush-lagged account data from another state. This fixes
today's documented defect: the bridge reads the durable store through one
process-wide reader (`lib/bridge/src/lib.rs`, installed over
`overlay_store.base()` in `bin/bm/src/main.rs`) and mixes loose per-field
atomics for context, so commitment levels currently share one flush-lagged
account view.

### Account persistence

Processed banks and losing branches remain RAM-only and are never serialized.
When supermajority root evidence retires the pending confirmed chain, the
already-replayed banks' net writes are applied in order to the existing
single-version delta. No second versioned account database and no undo log
are introduced, because no unrooted write ever reaches the store.

### Retention bounds

Revision 1 named pruning without a bound. Bounds are mandatory (STATUS
blocker 5) and every bound trades against confirmation correctness: dropping
a frozen bank forfeits the exact-hash votes it would carry, and confirming or
rooting an evicted slot requires its bank back.

- **Caps (design defaults, to be measured on A1 under the open gates):**
  retained observer banks 8,192; branch depth 512; union of speculative
  account deltas 8 GiB; status-cache and vote-tracker bytes bounded per bank
  with an aggregate cap.
- **Eviction order:** banks not on the ancestry of the current processed or
  confirmed tips, oldest first; then losing-branch depth trimming; the
  confirmed chain and the processed/confirmed ancestries are evicted last.
- **Last resort:** exceeding the confirmed-chain bound stalls confirmation
  with typed liveness evidence while the store remains rooted-consistent;
  when root evidence resumes, evicted slots on the rooting chain are
  re-fetched by exact identity (identity phase) and replayed before
  application.
- **Sizing context:** the observed 12,040 s zero-subtree-stake stall at
  cluster cadence is roughly 36k slots above a frozen root; with MB-scale net
  write-sets, unbounded retention is tens of GiB before status-cache and
  tracker state — incompatible with the observed ~16 GiB A1 headroom. The
  bounds are therefore liveness-affecting under sustained stalls by design,
  and never safety-affecting.

### Subscriptions and stream semantics

Today account updates publish at durable commit with a bridge-global monotone
`write_version`, and the driver stashes one committed slot's write-set behind a
serial freeze-to-commit invariant (`slot_write_delta`,
`lib/replay/src/driver.rs`). Under observer banks:

- slot lifecycle events are emitted at processed selection, confirmed
  publication, and root application, each with its exact commitment meaning;
- account-data updates remain at **root cadence** (the durable application
  path) by default, preserving the existing no-reorg subscriber contract.
  Processed-cadence per-freeze account streams would expose abandoned-branch
  writes and need a consumer-visible reorg contract; confirmed-cadence
  streams from the RAM chain are its cheaper variant. Both are a separate
  review gate, not a default; and
- the single-slot write-set stash becomes per-bank frozen state.

## Clean shutdown and restart

A reusable checkpoint must contain rooted state only:

1. stop accepting and replaying new processed banks;
2. keep gossip vote reception and parsing alive: verified gossip votes
   continue to feed vote-account root aggregation, so the pending confirmed
   chain can root while replay is stopped. This drain input was missing from
   revision 1, whose input table left root aggregation unfed after replay
   stopped and made the checkpoint contract unsatisfiable;
3. retain RAM observer banks while the confirmed chain awaits root;
4. drain: each retiring root applies the already-replayed confirmed-chain
   banks to the delta. Root evidence above the drained chain cannot be
   applied and forces the timeout path;
5. publish the checkpoint only when the pending-root evidence set is empty
   and every applied write is flushed;
6. otherwise time out (design default 15 minutes, configurable) without a
   reusable checkpoint; and
7. require a fresh snapshot on the next start if no reusable checkpoint was
   published.

Because confirmed normally leads root by Tower lockout depth, a non-empty
pending set at stop is routine, not exceptional: the drain phase is a normal
part of every clean stop and its duration is measured. Under a sustained root
stall the drain times out and the operator accepts a fresh-snapshot restart —
the price of the fail-stop contract.

Today's `FeedExit` has only clean-queued and fatal variants
(`lib/replay/src/feed.rs`), and the operator stop tooling assumes immediate
publication; the root-wait drain phase is a new lifecycle state in the run
loop. The store's forward-extensible named checkpoint sections
(`lib/store/src/store.rs:147-152`, already carrying `bankhash_oracle_v1`,
stakes, `epoch_artifacts_v1`, and `replay_inflation_v1`) hold any new
metadata without a schema bump; the root-semantics change still implies
refusing older stores under the reuse-is-clean-only rule.

RAM-only processed branches and their speculative Tower advancement are not
persisted. A reusable restart creates a fresh deterministic shadow observer from
the rooted checkpoint. Continuous node-local processed identity across process
restart is not a goal; parity restarts against the same fresh-reference
profile. Downstream consumers should expect processed to select a different
fork immediately after restart than continuous operation would have.

This extends the existing clean-shutdown-only contract rather than introducing
crash recovery, WAL replay, or account rollback.

## Vote and fork inputs

| Input | Target consumer |
|---|---|
| Successfully replayed votes | Latest frozen-bank votes for HSF, the exact-hash confirmation tracker, and vote-account root aggregation |
| Verified gossip votes | Exact-hash confirmation tracker; switch-threshold proofs and propagation statistics for Tower selection; vote-account root aggregation (including the shutdown drain); never HSF subtree weights |
| Raw votes in unreplayed descendant blocks | No consensus or commitment role |
| Agave 52% exact-hash signal | Duplicate detection, repair, validity, and oracle evidence |
| Agave >2/3 exact-hash signal | Confirmed bank (slot-keyed visibility) |
| Stake-weighted vote-account roots >2/3 | Finalized, durable-delta root application, and checkpoint authorization |

The current execution-unverified descendant-vote harvest is removed as a fork
or commitment input. Pinned Agave's HSF path is fed only by votes from frozen
banks; gossip votes never enter subtree weights but do enter switch-threshold
proofs, as above.

Two parsing changes are implied: gossip vote verification must retain the full
vote state — slot, hash, and root — rather than today's `(voter, slot)`
(`bin/bm/src/vote_listener.rs:182-197` discards both hash and roots), and
root aggregation runs from the same parsed votes
(`commitment_service.rs:246-319` semantics).

Catch-up note: removing the harvest removes bm's current catch-up confirmation
path. During catch-up, HSF weights and confirmation tallies come from
successfully replayed votes, which catch-up replay itself produces from
completed blocks — matching Agave, whose frozen-bank votes come from replay.
The gossip window gate that today drops far-ahead votes is retained for the
confirmation tracker.

## Epoch boundaries and stake tables

Epoch boundary handling is today a chain-global side effect on the single
replay frontier: `advance_epoch` publishes durable epoch artifacts, extends
the epoch-stake catalog, extends sigverify ingest admission, activates
stakes, and rebuilds the processor before the boundary block executes
(`lib/replay/src/driver.rs`, `bin/bm/src/epoch_source.rs`). Under observer
banks:

- boundary-crossing branches compute epoch artifacts (stakes, leader-schedule
  inputs) branch-locally at freeze; siblings crossing the same boundary from
  the same parent epoch share the computed artifacts by content key;
- ingest admission surfaces that today extend at boundary execution (for
  example sigverify admission for the new epoch's votes and shreds) extend
  per-branch at that branch's boundary freeze, because unrooted new-epoch
  traffic must be verifiable to replay the boundary branch at all; durable
  artifact and catalog publication remain deferred to root application; and
- confirmation and root votes for an epoch whose stake tables bm has not yet
  computed are skipped, matching pinned Agave, which drops votes whose epoch
  stakes are unavailable (`cluster_info_vote_listener.rs:744-747`). A stall
  crossing a boundary therefore degrades confirmation for the new epoch until
  some branch replays the boundary slot — an observed-behavior cost, not a
  silent zero-stake miscount. Today out-of-catalog epochs already credit zero
  stake; the design makes that condition explicit evidence rather than a
  saturation artifact.

## Bank-hash oracle interaction

The existing bank-hash oracle (`lib/replay/src/oracle.rs`) is bm's
exact-`(slot, hash)` cluster-vote tally and computed-hash reconciler, with its
own fatal-mismatch path, `RETENTION_SLOTS = 8192` retention, and the
`bankhash_oracle_v1` checkpoint section. Revision 1 did not state its fate:

- the oracle's computed-versus-cluster hash reconciliation is retained
  unchanged as the divergence instrument for every bank bm replays, selected
  or not, and its mismatch remains fatal (divergence class above);
- its 52% `SlotConfirm` tally is superseded by the vendored >2/3 confirmation
  tracker for commitment purposes and loses its gate role together with the
  latch; and
- its retention and checkpoint restore are re-derived from observer-bank
  retention, and the pending-root evidence records the oracle's verdict for
  every confirmed slot.

## Minimal Agave port

Protocol state machines should be vendored from the pinned revision with source
path and revision headers. Their upstream unit tests should remain intact where
interfaces permit.

Required or partially required code includes:

- `HeaviestSubtreeForkChoice` and `tree_diff`;
- `LatestValidatorVotesForFrozenBanks`;
- Tower vote state plus switch, lockout, and vote-threshold checks. The
  propagation precondition is omitted because the reference profile degenerates
  it (zero-stake identity is never in the leader schedule,
  `progress_map.rs:392-417`); Phase 0 verifies this empirically, and if it
  does not hold, the propagation-statistics port is added;
- the confirmation-relevant `ProgressMap` state;
- `VoteStakeTracker` and exact-hash slot vote tracking;
- verified gossip/replay vote multiplexing (bm already owns verified gossip
  reception; the pairing/tally core is the port);
- pending/frozen optimistic-confirmation transitions (slot-keyed, re-expressed
  on observer types);
- duplicate validity transitions and block-ID repair inputs;
- supermajority-root aggregation (`get_highest_super_majority_root`
  semantics over observer vote-account state, own account overridden by the
  shadow Tower);
- status-cache **insertion** semantics (sibling branches re-include
  overlapping transactions; duplicate-processing outcomes are bank-hash
  inputs). Status-cache **query** semantics are RPC parity only and are
  deferred; and
- replay cost calculation and `CostTracker::try_add` behavior
  (`cost-model/src/cost_tracker.rs`), required for dead-bank parity.

Import leaf algorithms, not service orchestration. Keep these out of bm:

- vote signing, transaction generation, and transmission;
- Tower persistence services; bm keeps a session-local shadow Tower and
  restarts it fresh only from a rooted reusable checkpoint;
- TPU, BankingStage, PoH production, and leader block production;
- retransmission and shred broadcast;
- `Bank`, `BankForks`, `AccountsDb`, and their background services;
- snapshot production and packaging;
- transaction history, BigTable, and the full Agave RPC stack; and
- Alpenglow behavior while bm remains fail-closed before activation.

## Block identity and repair

Slot-only identity cannot support observer banks. Block/Merkle/FEC identity must
survive receive, recovery, completion, repair, fork choice, replay, and take.
Conflicting versions become sibling candidates rather than first-wins data
(today the window drops a conflicting-parent shred at DEBUG,
`lib/shred/src/decode.rs:186-189` / `window.rs:868-876`) or an
ambiguous-parent process fatal (`lib/replay/src/feed.rs:1060-1079`).

bm does not need Agave's complete repair service graph, but it must request and
validate the cluster-selected duplicate version. If it cannot obtain or verify
that version, it fails closed rather than selecting another payload.

Removing the 52% latch also removes repair's current exclusion basis: today
`repair_targets` treats the interior of the latch-confirmed chain as provably
skipped and prioritizes by latch-derived subtree weight
(`lib/shred/src/window.rs:637-675`, `lib/shred/src/repair.rs:587-601`). The
replacement is Agave's own evidence: skip and dead-bank determination from HSF
invalid/duplicate-confirmed markings plus duplicate popularity evidence — the
same inputs `repair/repair_weight.rs` and
`repair/cluster_slot_state_verifier.rs` use — driven by the vendored
fork-choice state. Preventing the historical chase-the-gap wedge class is a
standing acceptance test of the identity phase.

## Implementation sequence

Operator decision (2026-08-31): block-identity work is sequenced first and
lands on today's 52%-gate single-fork runtime, closing the P0-7/P0-10 blocker
surface as independently valuable wins before any observer-bank machinery.

### Phase 0: reference and differential harness

- Validate the deterministic zero-stake no-voting observer profile in pinned
  Agave, including the empirical propagation check and fresh-Tower-file
  discipline above.
- Build fixtures containing sibling banks, replay votes, gossip votes,
  duplicate hashes, and root transitions. Fixture capture is time-boxed by the
  Jito ShredStream shutdown (2026-09-05, STATUS blocker 7): fixtures must be
  captured before that date or from a named post-deadline ingress source. This
  external dependency is an open review gate.
- Stand up the two-tier differential oracle (algorithm-exact via vendored
  module tests and shared fixtures; node-level transition-exact against the
  live observer profile).
- Capture Agave processed and confirmed `(slot, hash)` transitions and
  commitment-relevant bank state.

No runtime architecture work begins until this profile and oracle are reliable.

### Phase 1: block identity and multi-version survival

- Carry exact block/Merkle/FEC identity through receive, recovery, completion,
  repair, and take.
- Multi-version slot survival in the window: conflicting versions retained as
  sibling candidates, no first-wins drop, no ambiguous-parent fatal; resolve
  the P0-7 trimming-strand hazard.
- Dead/skip determination and repair exclusion moved onto duplicate-confirmed
  and popularity evidence, off the 52% latch.
- Land and soak on the current single-fork runtime.

### Phase 2: branch-correct replay state

- Split shared immutable driver configuration from branch-local bank state
  (stakes cache, sysvars, reward status, LT-hash accumulator, capitalization,
  vote timestamps, processor slot/epoch view).
- Introduce copy-on-write observer-bank account overlays that neither pollute
  nor are poisoned by the shared W2 read cache.
- Replace `SingleForkGraph` with the exact `(slot, bank hash)` ancestry graph.
- Add status-cache insertion ancestry and per-bank replay cost enforcement.
- Bank-local speculative staging with discard-without-fatal for dead-candidate
  classes; the window's take-once contract becomes peek/multi-take.

### Phase 3: Agave processed

- Vendor HSF, latest frozen-bank votes, and Tower selection state.
- Feed HSF only successfully replayed votes; feed switch-threshold proofs
  from replayed and verified gossip votes.
- Publish the exact Tower-eligible processed bank.
- Delete the custom 52% replay gate and the raw descendant-vote consensus
  path.

### Phase 4: Agave confirmed

- Port exact-hash gossip and replay vote tracking with the truncated >2/3
  crossing test.
- Preserve vote-before-freeze notifications with slot-keyed visibility.
- Publish confirmed only after the tally crossing and the matching slot's
  freeze.
- Build the RAM confirmed chain and pending-root evidence; no durable
  application.

### Phase 5: root application and checkpoint

- Track supermajority roots; apply the retired confirmed chain to the delta.
- Advance finalized and authorize a checkpoint only on matching ancestry.
- Implement the shutdown root-drain phase and timeout.
- Add fatal confirmation-violation evidence and extraction poisoning.
- Remove the current replay-equals-root publication path.

### Phase 6: commitment-aware serving

- Resolve every commitment-sensitive read from one pinned observer bank.
- Emit slot lifecycle events at processed, confirmed, and root transitions
  (account-data cadence per the subscription review gate).
- Remove `ConfirmedGate` terminology and machinery from the bridge event
  enum, RPC commitment resolution, stream mapping and filters, the
  `bm_replay_gate_waiting` and `bm_forkchoice_*` metrics, and the Grafana
  gate panels.
- Replace the current stall classifier's gate vocabulary (`feed.rs` wedge
  diagnostics) with equivalent processed/confirmed/root-stall diagnostics, so
  the next 12,040 s stall is not a black box.
- Note the semantics change (not a rename) for consumers: `Rooted` moves from
  commit-time to root-evidence-time; a consumer transition note accompanies
  the release.

## Acceptance tests

At minimum:

1. Sibling banks write different account values; processed selection switches
   without changing durable state.
2. HSF best overall fails a Tower check; processed stays on Agave's votable bank.
3. Gossip confirmation changes confirmed state without changing HSF weights.
4. Sixty percent exact-hash stake may duplicate-confirm but does not confirm.
5. A >2/3 vote arrives before freeze and becomes visible only after a frozen
   bank at that slot exists.
6. `(slot, H)` crosses the tally while `(slot, H')` is frozen; confirmed
   resolves to the frozen slot exactly as pinned Agave (slot-keyed
   visibility), and the tally's exact-hash discipline is asserted separately.
7. Status-cache ancestry rejects a duplicate on one branch but permits it on a
   sibling where it was not processed.
8. An over-cost bank becomes dead and unselectable.
9. A second confirmed bank outside the confirmed chain's ancestry is fatal
   before any store mutation.
10. A forced optimistic-confirmation violation poisons the extraction and
    refuses checkpoint publication while the durable delta remains
    rooted-consistent.
11. Concurrent selector changes never mix one bank's context with another
    bank's account bytes.
12. Differential fixtures match pinned Agave processed and confirmed
    transitions: algorithm-tier state equality on shared fixtures and
    node-tier transition-sequence equality against the observer profile.
13. Clean shutdown with a non-empty confirmed-ahead-of-root gap drains via
    gossip root evidence and publishes a checkpoint; a stalled root times out
    without one.
14. Retention eviction drops a non-selected branch first; a later
    confirmation or root for an evicted slot re-fetches and replays it by
    identity, or fails closed with typed evidence.
15. The durable store never receives a write above the highest applied root
    (invariant test).
16. Drop-versus-halt: dead-candidate classes mark banks dead without fatal;
    divergence classes halt; a later cluster confirmation of a dropped bank is
    recorded as confirmation-of-death evidence.
17. An epoch boundary crossed only by an unrooted branch generates stakes from
    that branch; new-epoch votes are skipped until tables exist, matching
    Agave.
18. Vendored Agave modules pass their upstream unit tests unmodified.

Tests 1, 8, 10, 11, 15, and 18 are exercisable without the live differential
harness; tests 2-6, 9, 13, 14, 16, and 17 map to Phases 3-5; tests 12 (node
tier) and 5 depend on Phase 0.

## Slimness and memory budget

The existing replay coordinator should own the new fork and commitment state.
The existing vote listener and flush worker gain responsibilities; no dedicated
Agave commitment, optimistic tracker, or bank-drop thread is introduced.

New bounded memory includes observer-bank deltas, fork metadata, shadow Tower,
status-cache state, and exact-hash vote trackers, all under the retention
bounds above. Required limits and metrics:

- retained banks, branches, and fork depth, plus eviction counts;
- speculative account bytes and writes against the delta-union cap;
- status-cache and vote-tracker bytes;
- account lookup overlay depth;
- fork switches, dead banks, and duplicate repairs;
- pending-root slots and age, and shutdown drain duration;
- first-shred to complete, freeze, processed, confirmed, and root latency;
- minor and major page faults per frozen bank;
- RSS and read-cache residency (PSS requires smaps_rollup plumbing that does
  not exist; it is added only if the gate demands it); and
- replay CPU and slots per second.

The current planning envelope is the 64-GB-class A1 soak host. It replaces the
earlier 32-GiB design constraint but is not a hard process-RSS ceiling. P1
remains useful for tests and pressure diagnostics; it is not the
acceptance-soak envelope. The implementation must reserve headroom for the
mmap-backed account surface and read cache rather than treating nominal
observer-bank allocations as the complete process footprint.

The bounded 2026-08-31 sample found P1 bm continuously direct-reclaiming page
cache while A1 bm usually avoided reclaim, with A1 bm already at roughly
48 GiB RSS before any observer-bank state. The operator has also observed
higher major-page-fault pressure as slot timing falls from the historical
400 ms regime toward 200 ms. The sample does not isolate slot time as the
cause, so each shorter-slot and observer-bank acceptance run must measure
reclaim, major faults, read-cache residency, lag, and fanout load together.
See the
[P1/A1/Agave comparison](../reports/2026-08-31-p1-a1-agave-memory-pressure-sample.md).

## Performance thesis

The design preserves the thesis by retaining only Agave's state-transition,
fork-selection, and commitment algorithms while omitting validator production
and maintenance services. RAM otherwise consumed by those services remains
available to account overlays, read cache, and the mmap-backed account surface.

bm instrumentation can prove that the implementation meets its own latency,
throughput, RSS, and page-fault targets. Metrics-only evidence cannot prove the
comparative statement "faster than Agave under equal RSS" without a controlled
Agave comparator or equivalent comparative data. Until such evidence exists,
the defensible claim is:

> bm achieves Agave processed and confirmed state parity with a materially
> smaller runtime surface while meeting its shred-to-state and page-fault goals.

## Non-goals

- Finalized timing parity with Agave.
- Surviving an optimistic-confirmation safety violation without a fresh
  snapshot.
- Persisting processed observer banks or the unrooted confirmed chain across
  restart.
- Processed- or confirmed-cadence account subscriptions absent the separate
  consumer-contract review gate.
- Serving transaction, entry, or block history absent a retained source.
- Voting, leader production, retransmission, or snapshot production.
- Backward compatibility for any checkpoint state this work introduces;
  older stores are refused under the reuse-is-clean-only rule.
- Alpenglow support as an incidental part of Tower-era parity.
- The Agave 4.2.1 inflation-commission extension
  (`custom_commission_collector`) remains unported and fail-closed; it
  changes confirmed bank hashes at epoch boundaries and is a prerequisite to
  Phase 4 acceptance on a chain where it activates. (SIMD-0392 reward
  adjustment landed at `21f4570` and crossed epoch 1027 live on P1.)

## Open review gates

Recorded operator decisions from the 2026-08-31 audit, binding for
implementation: the rooted-only durable store with a RAM confirmed chain;
block-identity work sequenced first and landed on the current runtime; and
slot-keyed confirmed visibility matching pinned Agave. Phase 0 executed
2026-08-31 through 2026-09-01 (harness, fixtures, corpus classification, and
node-tier validation against the public reference).

On 2026-09-02 the operator accepted gates 3-5 as designed (drop-vs-halt
taxonomy per this document; retention caps 8,192 banks / 512 branch depth /
8 GiB delta-union and the 15-minute shutdown drain timeout, tunable on A1
evidence; root-cadence subscriptions) and authorized phases 2-6 with P1
canary then A1 rotation per accepted landing and one-shot 52%-latch removal
at Phase 3 completion. The sahil observer reference was restarted fresh the
same day (leg-5, `./run-agave.sh`, Agave's own `--accounts-index-limit
25GB`; no cgroup caps; repeat-OOM fallback is clearing page cache and
restarting).

This proposal's remaining open gates:

1. the deterministic observer profile after Phase 0 proves it against Agave,
   including the empirically vacuous propagation behavior and the two-tier
   differential oracle — algorithm tier green; the strict pinned-observer
   matched window now rides on sahil leg-5;
2. the post-2026-09-05 ingress source for fixture capture and live
   validation;
3. ~~the drop-versus-halt taxonomy and its evidence contract~~ — accepted
   2026-09-02;
4. ~~the retention caps, the shutdown drain timeout, and total-process
   headroom within the 64-GB-class planning envelope under a stalled
   root~~ — accepted 2026-09-02 (design defaults, tunable on A1 evidence);
5. ~~the subscription cadence gate (root-default versus confirmed/processed
   account streams)~~ — accepted 2026-09-02 (root-cadence default); and
6. the exact vendored source cut after compile-level dependency analysis.
