# Agave processed and confirmed observer-bank parity

> **Status: tentative design proposal, not implementation authorization.** Current
> runtime behavior remains defined by Rust code and tests. Current targets,
> blockers, and acceptance gates remain in [`STATUS.md`](../../STATUS.md). This
> proposal requires a separate operator decision before implementation.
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
- writes an exact Agave-confirmed ancestry to bm's existing single-version
  delta as an optimistic commit;
- detects any later confirmation-to-root violation, marks the extraction
  terminal, and requires a fresh snapshot rather than implementing rollback;
- publishes a reusable clean checkpoint only after every optimistically
  committed slot has reached the matching supermajority root; and
- keeps `finalized` distinct from `confirmed` and advances it only from cluster
  supermajority-root evidence.

The design intentionally imports Agave's protocol state machines rather than
Agave's validator services. It does not import `Bank`, `BankForks`, `AccountsDb`,
TPU, block production, voting, retransmission, snapshot production, or the full
RPC stack.

## Why this change

The current runtime executes only a child admitted by bm's custom 52% subtree
gate, immediately applies that child to a single irreversible state, and emits
processed and rooted together. `ConfirmedGate` names that local gate, not
Solana's `confirmed` commitment. The gate was useful while validating the
SVM-direct replayer, but it is not Agave's bank lifecycle or commitment model.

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
- a fresh Tower seeded from the bootstrap root; and
- the same deterministic profile recreated after a reusable clean restart.

Phase 0 must prove that this is a valid Agave `--no-voting` reference profile.
If Agave cannot run that profile without additional state, implementation stops
and this contract is revised before bank work begins.

Parity means that at each selector transition:

```text
bm processed (slot, hash, account state) == reference Agave processed
bm confirmed (slot, hash, account state) == reference Agave confirmed
```

The comparison includes changed account bytes, capitalization, block height,
recent blockhash state, and status-cache results. Matching slot numbers alone is
not sufficient.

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
5. RPC resolves `processed` to that bank.

Relevant pinned source includes `core/src/replay_stage.rs:1257-1350`,
`core/src/consensus/fork_choice.rs:313-490`,
`core/src/commitment_service.rs:207-243`, and
`runtime/src/commitment.rs:116-121`.

bm must therefore retain the minimal Tower and propagation state needed for
Agave's selection. Publishing `HeaviestSubtreeForkChoice::best_overall_slot()`
directly would be a different commitment.

### Confirmed

`confirmed` is the highest available frozen bank whose exact `(slot, bank hash)`
received direct last-vote attestations from strictly more than two-thirds of the
epoch stake. Verified gossip votes and successfully replayed votes feed this
tally. Votes for descendants do not count as votes for the slot.

Relevant pinned source includes
`core/src/cluster_info_vote_listener.rs:64-124,683-800,822-928`,
`core/src/consensus/vote_stake_tracker.rs:14-37`, and
`rpc/src/optimistically_confirmed_bank_tracker.rs:188-405`.

A confirmation notification may arrive before its bank freezes. The notification
remains pending and becomes externally visible only after the matching exact-hash
bank exists and is frozen.

### Duplicate confirmed

Agave's 52% `DUPLICATE_THRESHOLD` remains only where pinned Agave uses it:

- exact-hash duplicate detection;
- duplicate repair and fork-validity transitions; and
- bank-hash verification evidence.

It does not gate execution, select an API commitment, authorize persistence, or
advance a root. The current bm-local hash-blind subtree latch and its
`ConfirmedGate` API label are removed from the target architecture.

### Finalized

`finalized` is the highest matching ancestry supported by strictly more than
two-thirds of stake in vote-account root slots. It is separate from optimistic
confirmation and normally trails it by Tower lockout depth.

bm may publish finalized later than Agave, but it must never publish it earlier
than the observed cluster supermajority root. Finalized parity is not a goal of
this proposal.

## Conditional safety of confirmed persistence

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

bm chooses an optimistic fail-stop contract rather than rollback:

1. An exact Agave-confirmed ancestry may be applied to the canonical delta.
2. The bank must descend from the current confirmed delta tip; a conflicting
   confirmed signal is fatal before any account-store mutation.
3. Every applied `(slot, hash, parent)` remains in a pending-root evidence set.
4. A matching supermajority root retires the pending evidence and may advance
   finalized.
5. A same-slot different hash or a root outside committed ancestry is fatal.
6. The fatal path stops publication, poisons the extraction, refuses checkpoint
   publication, and requires a fresh finalized snapshot.

The guarantee is therefore:

> bm reproduces Agave processed and confirmed state while Solana's optimistic
> confirmation safety assumptions hold. A detected violation terminates the
> extraction rather than rolling state back.

Downstream consumers must not treat a bm confirmed event as finalized.

## Runtime architecture

### ObserverForks

One replay coordinator owns a fork map:

```text
(slot, bank_hash) -> Arc<FrozenObserverBank>
```

It owns topology, duplicate validity, dead-bank state, fork selection, shadow
Tower, processed/confirmed selectors, pending root evidence, and pruning. These
small state transitions run on the existing replay coordinator rather than in
separate Agave commitment, optimistic-confirmation, or drop-bank services.

### ObserverBank

An observer bank is mutable while replaying and immutable after freeze. A child
uses copy-on-write state over an immutable parent. Failed replay or cost
admission drops the child without changing its parent, siblings, or durable
store.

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

The current `SingleForkGraph` cannot survive sibling banks and must be replaced
by an exact `(slot, bank hash)` ancestry graph.

### Account reads

The bridge publishes immutable bank handles, not independent slot atomics:

```text
processed_bank: Arc<FrozenObserverBank>
confirmed_bank: Arc<FrozenObserverBank>
```

Each request pins one handle. Context slot, account data, block height, and
blockhash validity all resolve from that bank. A response may not combine a
frontier slot with flush-lagged account data from another state.

### Account persistence

Processed banks and losing branches remain RAM-only and are never serialized.
When the selected ancestry becomes exact Agave-confirmed, its net writes are
applied in order to the existing single-version delta only if it descends from
the current delta tip. No second versioned account database or undo log is
introduced.

The pending-root evidence is durable metadata, not a second account-state copy.
Its restart and publication ordering must make it impossible to lose the fact
that delta state remains optimistically confirmed but not yet rooted.

## Clean shutdown and restart

A reusable checkpoint must contain rooted state only:

1. stop accepting and replaying new processed banks;
2. retain RAM observer banks while the latest delta commit awaits root;
3. continue receiving and evaluating root evidence;
4. publish the checkpoint only when the pending-root evidence set is empty;
5. otherwise time out without a reusable checkpoint; and
6. require a fresh snapshot on the next start if no reusable checkpoint was
   published.

RAM-only processed branches and their speculative Tower advancement are not
persisted. A reusable restart creates a fresh deterministic shadow observer from
the rooted checkpoint. Continuous node-local processed identity across process
restart is not a goal; parity restarts against the same fresh-reference profile.

This extends the existing clean-shutdown-only contract rather than introducing
crash recovery, WAL replay, or account rollback.

## Vote and fork inputs

| Input | Target consumer |
|---|---|
| Successfully replayed votes | Latest frozen-bank votes for HSF and exact-hash confirmation tracker |
| Verified gossip votes | Exact-hash confirmation tracker and pending confirmation only |
| Raw votes in unreplayed descendant blocks | No consensus or commitment role |
| Agave 52% exact-hash signal | Duplicate detection, repair, validity, and oracle evidence |
| Agave >2/3 exact-hash signal | Confirmed bank |
| Stake-weighted vote-account roots >2/3 | Finalized and checkpoint authorization |

The current execution-unverified descendant-vote harvest is removed as a fork
or commitment input. Gossip votes must not directly alter HSF processed weights;
pinned Agave's HSF path uses votes from frozen banks.

## Minimal Agave port

Protocol state machines should be vendored from the pinned revision with source
path and revision headers. Their upstream unit tests should remain intact where
interfaces permit.

Required or partially required code includes:

- `HeaviestSubtreeForkChoice` and `tree_diff`;
- `LatestValidatorVotesForFrozenBanks`;
- Tower vote state plus switch, lockout, vote-threshold, and propagation checks;
- the confirmation-relevant `ProgressMap` state;
- `VoteStakeTracker` and exact-hash slot vote tracking;
- verified gossip/replay vote multiplexing;
- pending/frozen optimistic-confirmation transitions;
- duplicate validity transitions and block-ID repair inputs;
- supermajority-root aggregation;
- status-cache query and insertion semantics; and
- replay cost calculation and `CostTracker::try_add` behavior.

Import leaf algorithms, not service orchestration. Keep these out of bm:

- vote signing, transaction generation, and transmission;
- Tower persistence services; bm keeps a session-local shadow Tower and restarts
  it fresh only from a rooted reusable checkpoint;
- TPU, BankingStage, PoH production, and leader block production;
- retransmission and shred broadcast;
- `Bank`, `BankForks`, `AccountsDb`, and their background services;
- snapshot production and packaging;
- transaction history, BigTable, and the full Agave RPC stack; and
- Alpenglow behavior while bm remains fail-closed before activation.

## Block identity and repair

Slot-only identity cannot support observer banks. Block/Merkle/FEC identity must
survive receive, recovery, completion, repair, fork choice, replay, and take.
Conflicting versions become sibling candidates rather than first-wins data or an
ambiguous-parent process fatal.

bm does not need Agave's complete repair service graph, but it must request and
validate the cluster-selected duplicate version. If it cannot obtain or verify
that version, it fails closed rather than selecting another payload.

## Implementation sequence

### Phase 0: reference and differential harness

- Validate the deterministic zero-stake no-voting observer profile in pinned
  Agave.
- Build fixtures containing sibling banks, replay votes, gossip votes, duplicate
  hashes, and root transitions.
- Capture Agave processed and confirmed `(slot, hash)` transitions and bank state.

No runtime architecture work begins until this profile and oracle are reliable.

### Phase 1: branch-correct replay state

- Split shared immutable driver configuration from branch-local bank state.
- Introduce copy-on-write observer-bank account overlays.
- Replace `SingleForkGraph`.
- Add status-cache ancestry and per-bank replay cost enforcement.
- Keep all speculative writes out of the durable store.

### Phase 2: block identity and multi-fork replay

- Carry exact identity through shred and repair stages.
- Replay all viable completed children into isolated banks.
- Mark invalid blocks dead without modifying siblings.
- Fetch or fail closed on cluster-selected duplicate versions.

### Phase 3: Agave processed

- Vendor HSF, latest frozen-bank votes, Tower selection, and required propagation
  state.
- Feed HSF only successfully replayed votes.
- Publish the exact Tower-eligible processed bank.
- Delete the custom 52% replay gate and raw descendant-vote consensus path.

### Phase 4: Agave confirmed

- Port exact-hash gossip and replay vote tracking.
- Preserve vote-before-freeze notifications.
- Publish confirmed only after strictly more than two-thirds and matching freeze.
- Apply confirmed ancestry to the delta and persist pending-root evidence.

### Phase 5: root verification and checkpoint

- Track supermajority roots.
- Advance finalized and authorize a checkpoint only on matching ancestry.
- Add fatal confirmation-violation evidence and extraction poisoning.
- Remove the current replay-equals-root publication path.

### Phase 6: commitment-aware serving

- Resolve every commitment-sensitive read from one pinned observer bank.
- Emit processed account changes at freeze and confirmed status at confirmation.
- Emit finalized only after root verification.
- Remove `ConfirmedGate` terminology from bridge, RPC, stream, and dashboard.

## Acceptance tests

At minimum:

1. Sibling banks write different account values; processed selection switches
   without changing durable state.
2. HSF best overall fails a Tower check; processed stays on Agave's votable bank.
3. Gossip confirmation changes confirmed state without changing HSF weights.
4. Sixty percent exact-hash stake may duplicate-confirm but does not confirm.
5. A >2/3 vote arrives before freeze and becomes visible only after matching
   freeze.
6. `(slot, H)` confirms while `(slot, H')` freezes; `H'` is never served confirmed.
7. Status-cache ancestry rejects a duplicate on one branch but permits it on a
   sibling where it was not processed.
8. An over-cost bank becomes dead and unselectable.
9. A second confirmed bank outside the committed ancestry is fatal before store
   mutation.
10. A forced optimistic-confirmation violation poisons the extraction and refuses
   checkpoint publication.
11. Concurrent selector changes never mix one bank's context with another bank's
    account bytes.
12. Differential fixtures match pinned Agave processed and confirmed bank state
    at every transition.

## Slimness and memory budget

The existing replay coordinator should own the new fork and commitment state.
The existing vote listener and flush worker gain responsibilities; no dedicated
Agave commitment, optimistic tracker, or bank-drop thread is introduced.

New bounded memory includes observer-bank deltas, fork metadata, shadow Tower,
status-cache state, and exact-hash vote trackers. Required limits and metrics:

- retained banks, branches, and fork depth;
- speculative account bytes and writes;
- status-cache and vote-tracker bytes;
- account lookup overlay depth;
- fork switches, dead banks, and duplicate repairs;
- pending-root slots and age;
- first-shred to complete, freeze, processed, confirmed, and root latency;
- minor and major page faults per frozen bank;
- RSS, PSS, and read-cache residency; and
- replay CPU and slots per second.

The current planning envelope is the 64-GB-class A1 soak host. It replaces the
earlier 32-GiB design constraint but is not a hard process-RSS ceiling. P1 remains
useful for tests and pressure diagnostics; it is not the acceptance-soak
envelope. The implementation must reserve headroom for the mmap-backed account
surface and read cache rather than treating nominal observer-bank allocations as
the complete process footprint.

The bounded 2026-08-31 sample found P1 bm continuously direct-reclaiming page
cache while A1 bm usually avoided reclaim. The operator has also observed higher
major-page-fault pressure as slot timing falls from the historical 400 ms regime
toward 200 ms. The sample does not isolate slot time as the cause, so each
shorter-slot and observer-bank acceptance run must measure reclaim, major faults,
read-cache residency, lag, and fanout load together. See the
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
- Surviving an optimistic-confirmation safety violation without a fresh snapshot.
- Persisting processed observer banks across restart.
- Serving transaction, entry, or block history absent a retained source.
- Voting, leader production, retransmission, or snapshot production.
- Backward compatibility for any checkpoint schema introduced by this work.
- Alpenglow support as an incidental part of Tower-era parity.

## Open review gates

This proposal remains tentative until the operator separately accepts:

1. the deterministic observer profile after Phase 0 proves it against Agave;
2. optimistic confirmed-to-delta persistence and its fatal-on-violation contract;
3. rooted-only reusable checkpoint publication;
4. the exact vendored source cut after compile-level dependency analysis; and
5. the retained-observer-bank cap and total-process headroom within the
   64-GB-class planning envelope under a stalled root.
