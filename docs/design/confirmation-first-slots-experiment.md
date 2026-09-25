# Confirmation-first slots experiment

Operator scope: prefer confirmed exact ancestry to reduce fork execution, retain
immediate speculative fallback, and permit disabling that fallback with the CLI.
Only slot output from `bm-stream` is the comparison target. Active state and
acceptance gates belong to [STATUS](../../STATUS.md#current-decision).

## Runtime contract

On this experimental branch, the binary enables confirmation-first selection by
default. Before every bank, replay consults bounded evidence accumulated from
verified gossip and successfully replayed simple votes. An exact certificate
requires strictly more than two-thirds of epoch stake binding the same
`(slot, bank hash, block ID)`; it is separate from ordinary optimistic confirmation.
The existing pinned threshold arithmetic and per-voter bank-hash admission apply.

`TowerSync.block_id` is signed but is not validated by successful vote-program
execution. Identity collection therefore preserves the actual instruction field
and still requires a quorum. Legacy/default IDs cannot authorize exact-chain
execution. Repeated gossip/replay observations count stake once; provenance bits
record both sources. Conflicting ID bindings exclude that voter from the identity
tally; invalidation of an already accepted certificate is terminal. No raw vote
harvesting from unexecuted blocks is used.

Replay validates the target's shred identity and walks exact parent block IDs
back to a retained bank or bootstrap anchor, incrementally, under a charged
metadata bound. It executes required ancestry parent-first, through the existing
native transaction executor. An executed certificate continues to constrain
fallback to its descendants; it must not cause the previously avoided siblings
to execute after the target is satisfied.

- No unresolved certificate: immediately use existing fork-aware selection.
- Certificate with missing data: prioritize its missing chain slot; use existing
  bounded duplicate discovery for the target's known bank hash. Do not execute
  competing payloads to guess which hash they produce.
- Invalid certified payload, exact-ID bank-hash mismatch, conflicting rooted
  ancestry or invalidated certificate: fail closed.
- Existing eligibility, epoch support, retained budget, branch-depth, high-water
  admission and root authority continue to apply. A certificate cannot override
  them or authorize durability.

All experimental confirmed slot notifications require a matching executed bank
hash, including when confirmation arrives after execution. Required ancestor
execution does not fabricate direct confirmation events for those ancestors.

## CLI and fanout

```text
bm [existing flags]                          # adaptive, immediate fallback
bm [existing flags] --no-speculative-replay   # wait instead of fallback
```

The flag also suppresses public `Processed` bridge events at their source, so
`bm-stream` emits no `SLOT_PROCESSED` even for interslot subscribers. Internal
processed-bank selection, Tower/root tracking, explicit/unary processed reads,
diagnostic bank capture, other lifecycle phases and account publication retain
their existing roles. This experiment does not implement confirmed accounts,
transactions, blocks or commitment filtering for those subscriptions.

Strict mode has no fallback on shutdown. Existing served-confirmed root-drain
obligations and timeout/fatal handling remain in effect; evidence loss can prevent
a reusable checkpoint. Missing epoch context, history outside evidence bounds,
or unavailable exact ancestry can stall strict mode. The bounded local fixtures
do not establish operational availability for arbitrary snapshot ages or forks.

## Source provenance

Dependencies remain pinned to Agave `81df517003e157faf79b712424ba2c58550f4fd6` and
`solana-vote-interface` 6.0.3. Relevant native sources are
`core/src/consensus.rs::record_bank_vote`,
`core/src/cluster_info_vote_listener.rs`,
`runtime/src/consensus/vote_stake_tracker.rs`,
`ledger/src/blockstore.rs::get_block_id`, and
`programs/vote/src/vote_state/mod.rs::do_process_tower_sync`.
Native optimistic confirmation remains bank-hash keyed; the extra ID quorum is
the experimental BM admission policy, not a claim that Agave uses this policy.

## Local verification and comparison

Focused tests cover exact threshold/deduplication, fragmented/equivocated IDs,
authenticated field preservation, successfully executed versus failed votes,
moving evidence bounds, strict waiting, immediate adaptive fallback, incremental
ancestry discovery, sibling exclusion before and after satisfying a certificate,
hash-matched one-shot confirmation and a real socket-level `bm-stream` test with
interslot updates enabled. Run relevant package tests, then `make gate`.

For a separately selected live comparison, use existing authorized input and
clean-state procedures; this document is not host/restart authorization. Subscribe
to slots on BM and the operator-selected reference stream. A minimal request is:

```json
{"slots":{"comparison":{"interslot_updates":true}}}
```

Record endpoint/revision, local receive time, slot, status and parent when
supplied, using one collector clock. Compare `SLOT_CONFIRMED` records by slot,
allowing different arrival order. Report common coverage, missing and duplicate
notifications, and median/tail receive-time differences over a common bounded
window with startup/end censoring. Receive-time differences include network and
transport effects, not just replay execution.

Use baseline revision `e889150` and the experiment with matched inputs/settings
where feasible. Compare replay lag/root progress, execution CPU, retained memory
and total executed banks/transactions. The new
`bm_replay_admission_executions_total{mode="confirmed_chain"|"speculative"}`
counts bank execution **attempts**, not successful freezes or savings;
`bm_replay_admission_wait_total` counts no-work selection visits, not wait time.
Existing metrics remain useful for total work and progress. Fewer executions
caused by stalling are not performance acceptance.

No external reference endpoint or live comparison has been selected/executed in
this implementation session. Sustained evidence availability, exact-version
repair completeness, high-water progress and clean stop/reopen require their own
results before wider deployment.
