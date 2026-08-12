# Plan: bounded frontier shred cache

**Branch:** `wip-frontier`.
**Status:** F0-F4 IMPLEMENTED LOCALLY against Agave fork `f64e58c039`; local
tests/gates only. F5 host acceptance is not done. Bounded orphan ancestry
discovery remains deferred/open because the legacy response seam accepts shred
payloads only.
**Supersedes for new work:** the retention and boundedness decisions in
[`frontier-anchored-shred-ring.md`](frontier-anchored-shred-ring.md) and the
unbounded spool-to-tip retention decision in
[`continuous-spool-to-tip.md`](continuous-spool-to-tip.md). Those documents
remain historical records of the mechanisms that landed and the assumptions
under which they were selected.
**Motivated by:** the P1 confirmation-stall OOM and D1 repaired-region decode
failure in
[`2026-08-12-p1-d1-schema-v10-terminal.md`](../reports/2026-08-12-p1-d1-schema-v10-terminal.md).
**Touches:** the pinned Agave fork's `solana-ledger::shred` API,
`lib/shred/src/{window,decode,repair,metrics}.rs`,
`lib/replay/src/feed.rs`, `bin/bm/src/{main,cli}.rs`, and dashboard/docs.

---

## 1. Decision

Replace bm's resident-slot ring plus disk-overflow tier with one hard-bounded,
RAM-only, frontier-prioritized shred cache.

The cache keeps one internally coherent candidate per slot. It validates every
accepted and recovered shred against one leader-authenticated FEC identity,
checks adjacent FEC Merkle chaining, and treats a second valid conflicting
identity as ambiguity. Until bm has exact block-version selection and
block-ID-aware repair, observed ambiguity is fail-closed: an ambiguous slot is
never deshredded or replayed, and ambiguity at the selected frontier is fatal.

The cache does not attempt to retain the complete replay-to-tip lead. Under
pressure it evicts the farthest, least useful incomplete FEC or slot, invalidates
the corresponding repair/readiness knowledge, and relies on UDP repair to fetch
the data again when it approaches the frontier. Incoming far-ahead data is
dropped when no less valuable victim exists. Capacity is never exceeded to
preserve a no-fault optimization.

There is no replay-path shred disk tier during bootstrap or steady state.
Bootstrap remains a best-effort bounded live-tail optimization; an empty useful
seed is valid and post-handoff repair closes the gap.

This is a resource-containment and coherent-assembly design. It does not close
canonical duplicate-version selection, P0-2, or all of P0-10.

## 2. Why the current design is retired

The resident-ring design made `(root, root + K]` sacrosanct and tolerated a byte
budget overage when all resident slots were in that region. It also retained the
farther lead on unbounded disk. Its boundedness argument assumed replay would
normally outpace the cluster and the lead would self-drain.

P1 invalidated that assumption:

- replay stopped for 12,040 seconds at a confirmation gate;
- all 8,192 configured Zone-H slots remained protected;
- primary resident shred payload reached 13.11 GB;
- another 43.12 GB was written to disk;
- account file cache was effectively displaced;
- the no-swap 32-GiB host OOM-killed bm.

D1 independently demonstrated that availability recovery is also an integrity
boundary. Jito degraded, the live edge jumped by about 3.7k slots, and many
signature-verified repair shreds entered the same slot/FEC structures. The next
selected completed slot deshredded into invalid entry bytes. The retained
evidence cannot prove variant mixing, but bm's current first-index-wins assembly
cannot exclude it.

The restoring force must therefore be explicit:

```text
lag or gate stall
    -> fixed cache reaches capacity
    -> farthest noncritical FEC/slot is evicted or incoming data is dropped
    -> repair knowledge is invalidated
    -> root eventually approaches the missing data
    -> repair reacquires it
```

Memory and disk use no longer grow with lag duration.

## 3. Invariants

### 3.1 Hard resource bound

Before every payload-bearing mutation:

```text
owned_bytes + reserved_bytes + admission_delta <= shred_memory_limit
```

The bound includes, conservatively:

- primary data payload capacities;
- coding payload capacities;
- unresolved FEC metadata and payload ownership;
- active recovery input and output reservations;
- tracked slot/FEC/index metadata;
- bounded repair-to-decode payload envelopes;
- bounded completion wakeups;
- any retained conflict evidence;
- any payload/entry snapshot held by a harvest or replay lease.

Separate count limits bound tiny-object attacks and allocator overhead:

- maximum tracked slots;
- maximum active FEC sets;
- maximum retained shred records;
- maximum conflict tombstones;
- maximum payload-bearing channel elements.

The byte limit is authoritative. Slot/FEC horizons are preferences and cannot
override it. A single object larger than its reserved maximum is rejected or
fatal according to whether it is far-ahead expendable data or the selected
frontier candidate. `0` never means unlimited.

### 3.2 No replay shred disk

Delete the segment writer, `ShredLocation`, `SlotStore::Spilled`, spill,
promotion, reclaim, disk fallback, prefetch-fault path, and the transient
`window/segments` lifecycle. `peek` and `take` consume resident immutable
payloads only.

The optional Firedancer disk shred database is not an analogue: it exists to
serve other validators' repair requests and is not on Firedancer's local replay
path. bm does not serve repair and will not add that role here.

### 3.3 One coherent candidate, not first arrival wins

For each `(slot, fec_set_index)`, every accepted shred must agree on:

- leader-authenticated Merkle root;
- chained Merkle root;
- shred version;
- data/code variant shape, proof depth, and resigned state;
- fixed-FEC alignment and index range;
- `num_data`, `num_coding`, coding position, and first coding index;
- slot parent and existing LAST/received-height constraints.

A repeated `(slot, index, shred_type)` is an ordinary duplicate only when its
leader-covered payload matches the retained payload. The optional retransmitter
signature is ignored exactly as Agave's `Shred::is_shred_duplicate` ignores it.

Different valid Merkle roots or incompatible FEC metadata do not enter one
recovery batch. They transition the slot to `Ambiguous`, revoke readiness, free
bulk payloads, retain bounded forensic metadata, and prevent replay.

### 3.4 Recovery is atomic and identity-preserving

Recovery uses one coherent FEC identity. It succeeds only if all reconstructed
shreds:

- parse and sanitize;
- match the accepted slot, FEC index, Merkle root, chained root, and geometry;
- occupy the expected indexes;
- reproduce the signed Merkle tree;
- pass normal slot data admission.

No valid subset from a failed recovery is committed. Recovery failure does not
permanently mark an incomplete set resolved unless it establishes a terminal
corrupt/ambiguous candidate. An unlocked recovery carries a generation token;
output for an evicted, pruned, or replaced generation is discarded.

### 3.5 Intra-slot FEC chain

For adjacent FEC sets in one slot:

```text
next.chained_merkle_root == previous.merkle_root
```

The check runs in both arrival orders. A broken chain makes the candidate
ambiguous. The first FEC's link to the exact parent block identity is deliberately
deferred; that requires broader block-ID propagation and duplicate-version
selection. The terminal FEC root is retained as a Tower-era candidate identity,
but no generic Agave API introduced by this work may call it `block_id` because
the Alpenglow construction differs.

### 3.6 Authoritative readiness

Completion messages are bounded wakeups only. The cache owns level-triggered
truth.

Conceptual API:

```rust
struct CandidateToken {
    slot: Slot,
    terminal_fec_root: Hash,
    generation: u64,
}

enum CandidateReadiness {
    Missing,
    Incomplete,
    Ambiguous,
    Ready(CandidateToken),
}
```

The feed reconciles authoritative readiness after every wakeup, every 100 ms
idle tick, root advance, and handoff. A stale wake cannot resurrect an evicted or
ambiguous slot. `peek` and `take` revalidate the token.

The selected candidate receives a short bounded lease across selection, epoch
preflight, and take. Eviction cannot remove leased state. If only leased state
remains and the cache is full, new ingress is dropped rather than exceeding the
bound.

This closes the current P0-7 dependency on an 8,192-entry one-shot completion
map. `trim_slots` is no longer a correctness boundary.

### 3.7 Eviction and repair knowledge move together

The preferred pressure unit is an incomplete FEC set, following Firedancer. If
the existing slot representation makes the first implementation safer at whole
slot granularity, whole-slot eviction is acceptable, but the public invalidation
contract remains FEC-capable.

Victim order:

1. farthest unconfirmed disconnected incomplete FEC/slot;
2. farthest unconfirmed connected incomplete FEC/slot;
3. farthest complete but unselected candidate;
4. incoming far-ahead data itself;
5. never the leased selected candidate.

bm-specific protection additionally covers the selected child, its immediate
connectivity chain, and the active 128-slot raw vote-harvest region while P0-2
remains open, but only within the hard byte reserve. If those combined inputs do
not fit the configured limit, fail loud; do not overcommit.

Every eviction publishes an internal invalidation containing at least:

```text
slot, fec_set_index, generation, cause
```

Repair then:

- clears possession/missing-index knowledge for the evicted range;
- regresses contiguous/complete state;
- removes stale readiness;
- rewinds the relevant cursor;
- expires or generation-invalidates matching in-flight requests and cooldowns;
- requeues the data only when it remains inside the active repair horizon.

Repair's belief must always be a subset of data retained by decode/cache/replay.

## 4. Ingress trust boundary

The primary stream is operationally Jito until its announced 2026-09-05
shutdown, then native Turbine/DoubleZero or repair-only operation. The cache does
not encode source-specific correctness policy.

Both paths converge today:

```text
Jito or Turbine/DoubleZero -- leader sigverify --\
                                                  > single decode inserter
UDP repair -- nonce match + leader sigverify -----/
```

Jito source restriction remains a useful DoS and availability boundary, not a
content identity. Repair is always an independent multi-peer source, and the D1
failure occurred at exactly that source transition. Source provenance is retained
only for diagnostics:

```rust
enum ArrivalSource {
    Push,
    Repair,
    Recovered,
}
```

Do not add source quorum, source priority, per-source candidate replicas, or a
generic provider framework. A coherent FEC root is accepted regardless of
whether its members arrived through push or repair.

## 5. Agave fork boundary

The pinned Agave fork owns protocol facts. bm owns resource and product policy.
Do not expose Blockstore column metadata as bm's API and do not move bm's cache
into Agave.

### 5.1 Add a Bank-free shred validation toolkit

Add a compact storage-independent module under `solana_ledger::shred`, or
equivalent additions in `shred.rs`:

```rust
pub enum ShredComparison {
    DifferentId,
    SamePayload,
    ConflictingPayload,
}

pub struct FecSetId {
    slot: Slot,
    fec_set_index: u32,
    merkle_root: Hash,
}

pub struct FecSetMeta {
    id: FecSetId,
    chained_merkle_root: Hash,
    version: u16,
    signature: Signature,
    num_data: Option<u16>,
    num_coding: Option<u16>,
    first_coding_index: Option<u32>,
    // Private normalized variant shape.
}
```

Required APIs:

- parse and sanitize an owned payload in one call;
- compare normalized shred payloads using Agave retransmitter-signature rules;
- create and update one `FecSetMeta` with release-mode consistency checks;
- expose exact same-slot MR/CMR chain comparison;
- perform Bank-free validated FEC recovery and return only identity-matching,
  sanitized recovered shreds.

The current fork's public `recover` wrapper either delegates to or is replaced by
the validated recovery API.

Where practical, Agave Blockstore's pure Merkle/config/chaining predicates are
refactored to call the same helpers. RocksDB lookup, duplicate proof creation,
dead-slot state, alternate columns, and metrics stay in Blockstore.

### 5.2 Existing public API to reuse

The pinned source already exposes:

- `Shred::new_from_serialized_shred`;
- `Shred::sanitize`;
- `Shred::merkle_root`;
- `Shred::chained_merkle_root`;
- `Shred::is_shred_duplicate`;
- parent, slot, index, type, version, and FEC accessors.

Do not reproduce their wire offsets in bm. The fork addition mainly packages
these primitives into one defensive FEC consistency/recovery contract and
exports coding geometry without exposing raw header structs.

### 5.3 What stays in bm

Agave must not own:

- memory limits or reservation accounting;
- slot/FEC victim selection;
- Jito/Turbine/DoubleZero lifecycle;
- queues and thread supervision;
- readiness storage and wakeups;
- repair peer selection, budgets, cooldowns, or cursor policy;
- ambiguity wait/fatal policy;
- bm's 52% gate or vote listener;
- replay harvesting or speculative execution;
- Prometheus names;
- checkpoint authorization and process exit.

### 5.4 Estimated fork surface

Target the compact toolkit, not a full candidate assembler:

| Agave work | Production LOC | Test LOC |
|---|---:|---:|
| sanitized parsing + duplicate comparison | 25-50 | 55-90 |
| FEC identity/config consistency | 90-160 | 120-200 |
| validated recovery | 40-80 | 100-160 |
| MR/CMR helpers + Blockstore predicate reuse | 45-100 | 90-150 |
| **Total** | **200-390** | **365-600** |

Normal 4.1.x rebase cost should remain about 0.5-1.5 engineer-days; a release
touching shred format/recovery may require 1-3 days. This is a deliberate increase
from the current 25-line export but substantially safer than maintaining a
bm-local port of Blockstore semantics.

## 6. bm design

### 6.1 Data ownership

Store each accepted data payload once. FEC batches refer to that ownership rather
than copying every data shred into both the primary map and `FecBatch::buffered`.
Coding payloads exist only while their FEC is unresolved. On successful FEC
completion, release coding data and retain compact MR/CMR/geometry metadata until
the slot is consumed, evicted, or pruned.

One fixed recovery workspace gathers references or bounded copies. Its maximum is
reserved at cache creation and charged even while idle so recovery cannot
transiently violate the hard bound.

### 6.2 Cache configuration

Replace spill-oriented configuration with explicit hard capacities. The current
defaults are experimentally set to 2 GiB and 1,024 tracked slots, leaving most
memory for account mmap pages and the portable 4-GiB account read cache. They are
not accepted operational defaults until host A/B establishes repair throughput,
occupancy, and allocator behavior.

Conceptual configuration:

```rust
pub struct WindowConfig {
    pub memory_bytes: usize,
    pub max_slots: usize,
    pub max_fec_sets: usize,
    pub max_shreds: usize,
    pub repair_channel_shreds: usize,
}
```

The implemented experimental defaults are 2 GiB total shred memory and 1,024
tracked slots. Local tests do not validate those choices on a 32-GiB host.

### 6.3 Admission outcome

Replace the overloaded `Ignored` result with observable outcomes:

```rust
enum InsertOutcome {
    BelowRoot,
    OutsideHorizon,
    ExactDuplicate,
    Inserted,
    Ready(CandidateToken),
    Evicted(Eviction),
    CapacityDropped,
    StructuralRejected,
    Ambiguous(Conflict),
}
```

Malformed or unsigned noise is dropped and counted. A valid conflict changes the
candidate state. Capacity pressure is expected degradation, not a window fatal.

### 6.4 Transactional take

Current `take_slot` removes metadata before disk read/deshred/decode. The new path:

1. acquires a generation-checked lease;
2. snapshots immutable payload ownership;
3. deshreds and decodes outside the cache lock;
4. revalidates generation and candidate state;
5. consumes only after successful decode handoff.

A decode error remains a fatal replay-integrity result, but the cache retains
identity and bounded evidence until the fatal path records it.

### 6.5 Bootstrap

Use the same bounded RAM-only cache during streaming snapshot bootstrap. Keep the
warm gossip, leader schedule, tip proxy, sockets, and decode path. Retain only a
bounded live tail and, once the freshest incremental is known, preferentially
retain the tranche immediately above it. The actual replay root remains the
snapshot root; a separate retention policy may evict old bootstrap data without
making it permanently inadmissible.

At handoff:

- advance the actual cache root to `store.bank_slot()`;
- remove covered data;
- seed from authoritative ready candidates, not collector history;
- preserve retained candidates above the bank slot;
- continue with the same hard capacities;
- accept an empty seed and let steady repair fill the gap.

No bootstrap repair is added. Its historical blind targeting remains rejected.

### 6.6 Repair

Keep bm's confirmed-chain/frontier priority and add the missing persistent
discovery state. Target classes:

1. selected confirmed child missing/incomplete;
2. missing connectivity on the selected chain;
3. direct frontier candidates and gate-evidence holes;
4. connected frontier-near incomplete FECs;
5. bounded orphan ancestry discovery (deferred/open: the legacy response seam
   accepts shred payloads only);
6. reserved widening discovery cursor;
7. far-ahead best effort.

Urgent fill and forward discovery have separate quotas so one cannot starve the
other. Legacy slot/index repair remains the transport in this phase. Returned
shreds must still match the locally pinned FEC identity; a conflicting valid
response makes the slot ambiguous rather than silently replacing the candidate.

Block-ID-aware repair is deferred until bm can obtain and carry an authoritative
selected version.

## 7. Ambiguity and fatal semantics

Observed ambiguity before root is retained as a compact slot tombstone. The slot
is absent from authoritative readiness and accepts no additional bulk payload.

If the ambiguous slot is unrelated far-ahead data, bm continues and may evict the
tombstone under the bounded metadata policy after retaining aggregate metrics. If
fork choice selects an ambiguous child at the replay frontier, or progress
requires it with no authoritative version selector:

- set `bm_fatal{reason="shred_conflict"}=1`;
- stop before take or replay;
- return fatal `FeedExit`;
- refuse checkpoint authorization;
- leave the schema-v10 store dirty;
- exit nonzero.

Do not silently keep the first version, clear and refill from arbitrary peers, or
checkpoint the parent as a successful scope halt. bm cannot choose safely until
exact block-version confirmation and repair exist.

Shreds at or below the committed root remain ignored. This work does not provide
retrospective duplicate detection for already replayed slots; bank-hash oracle
reconciliation remains the downstream fatal check.

## 8. Speculative replay alignment

This design does not reintroduce the retired cross-slot speculation proposal.
Agave-aligned future work would replay separate forks concurrently; within one
linear fork, child execution still reads committed parent state.

The following interfaces are deliberate prerequisites for future separate-fork
replay:

- FEC-root identity rather than slot/index identity;
- MR/CMR-coherent candidate identity;
- identity-bearing readiness tokens;
- immutable, non-destructive leases;
- generation-safe eviction;
- bounded alternative/conflict state;
- source-neutral verified input.

Initially bm retains one candidate and fails closed on a second valid candidate.
Later work may change that policy to retain multiple candidates without changing
the Agave validation API or cache token boundary.

Actual multi-fork replay still requires branch-local account overlays, sysvars,
blockhash queues, lattice state, program-cache ancestry, bank hashes, epoch/reward
state, promotion, and losing-branch reclamation. None belongs in this plan or the
Agave shred patch.

## 9. Metrics

Remove or retire:

- `bm_shred_window_bytes` as disk overflow;
- `bm_shred_promotions_total`;
- `bm_shred_pending_promotions`;
- `bm_shred_prefetch_faults_total`.

Add at least:

```text
bm_shred_memory_bytes
bm_shred_memory_limit_bytes
bm_shred_payload_bytes
bm_shred_fec_bytes
bm_shred_metadata_bytes_estimate
bm_shred_recovery_reserved_bytes
bm_shred_slots
bm_shred_fec_sets
bm_shred_evicted_total{unit,cause}
bm_shred_capacity_dropped_total{source}
bm_shred_conflicts_total{reason}
bm_shred_conflicted_slots
bm_shred_structural_rejected_total{reason}
bm_shred_ready_candidates
bm_shred_readiness_revision
bm_shred_wakeup_coalesced_total
bm_shred_stale_token_total
bm_repair_invalidated_total{cause}
bm_repair_discovery_cursor_slot
```

`bm_shred_memory_bytes <= bm_shred_memory_limit_bytes` must be continuously true.
The dashboard should emphasize capacity occupancy, eviction/reacquisition,
frontier availability, and conflict state rather than disk promotion health.

## 10. Implementation phases

### F0: Agave protocol toolkit [x]

- [x] Add sanitized payload construction and three-way duplicate comparison.
- [x] Add `FecSetId`/`FecSetMeta` and exact coding geometry checks.
- [x] Add validated Bank-free recovery.
- [x] Add MR/CMR chain helpers.
- [x] Refactor matching Blockstore pure predicates where practical.
- [x] Rebase the additive fork change and pin `f64e58c039`.

Gate:

- Agave focused tests cover mixed slot/FEC/root/version/config/variant inputs,
  both chain arrival orders, duplicate normalization, valid recovery, and every
  recovered-output invariant.

### F1: authoritative candidate readiness [x]

- [x] Introduce candidate tokens and generation-checked readiness queries.
- [x] Convert completion delivery to bounded/coalesced wakeups.
- [x] Convert feed selection, harvest, handoff, and take to authoritative queries.
- [x] Add short selected-candidate leases.
- [x] Remove `MAX_BUFFERED_SLOTS` as a correctness limit and delete the spool
  completion collector.

Gate:

- more than 8,192 completions plus deliberate wake loss cannot strand or
  resurrect a slot;
- eviction between wake and selection yields wait/repair, not
  `MissingCompletedSlot`.

### F2: coherent FEC assembly [x]

- [x] Replace raw `FecBatch` identity with Agave `FecSetMeta`.
- [x] Store accepted payload once.
- [x] Enforce duplicate, Merkle, erasure, and intra-slot CMR consistency before
  mutation.
- [x] Make recovery atomic and generation-safe.
- [x] Add `Ambiguous` state and exact fatal reason.

Gate:

- deterministic D1 scenario: candidate A push fragments, ingress cut, candidate B
  repair fragments, coding/data interleave at the recovery threshold. No mixed
  completion or entry decode is possible; coherent A split across push and repair
  still succeeds.

### F3: hard RAM-only capacity [x]

- [x] Delete segment/spill/promotion/disk paths.
- [x] Add checked owned/reserved accounting and count limits.
- [x] Add FEC/slot victim selection and capacity-drop outcomes.
- [x] Bound payload-bearing channels under the same documented envelope.
- [x] Add eviction invalidation events.

Gate:

- coding-only, data-heavy, metadata-heavy, and recovery-heavy stress cannot
  exceed any configured capacity;
- a synthetic root freeze with continuing ingress reaches a stable plateau;
- no shred segment file is created or written.

### F4: repair and bootstrap integration [x]

- [x] Add generation-aware invalidation of repair knowledge.
- [x] Add separate urgent/discovery quotas and a persistent widening cursor.
- [ ] Add bounded orphan ancestry discovery for known disconnected subtree
  heads. Deferred/open because the legacy response seam accepts shred payloads
  only and cannot return ancestry metadata.
- [x] Use the same bounded cache in bootstrap and seed handoff authoritatively.
- [x] Refresh the live prefilter ceiling during long contiguous replay bursts.

Gate:

- evicted frontier data is reacquired and replayed when pressure subsides;
- canonical child beyond 32/128 skipped slot numbers is discovered;
- empty bootstrap seed degrades safely;
- bootstrap and replay write zero shred bytes to disk.

### F5: operational acceptance [ ]

- [x] Full local workspace tests (277), locked all-target check, clippy `-D
  warnings`, changed-file rustfmt, both release allocators/builds,
  dependency-duplication inspection, dashboard JSON parse, and diff hygiene.
- [ ] Attended Jito cut/reconnect plus repair burst.
- [ ] Repair-only recovery of at least 2,400 slots.
- [ ] Confirmation stall longer than 12,040 seconds with flat shred occupancy and
  stable process headroom.
- [ ] Fresh cold bootstrap, catch-up, tip hold, controlled shutdown, clean restart,
  and generated/restored epoch-boundary acceptance under existing gate-9
  reporting discipline.

The local F5 sub-gate passes. Host acceptance has not run, so no operational F5
item or bounded-host claim is accepted from local evidence alone.

No memory watchdog, runtime deadline, or automatic restart is added without
separate operator authorization.

## 11. Estimated change

The selected compact Agave-toolkit plus bm policy split is estimated as:

| Repository area | Production change | Tests |
|---|---:|---:|
| Agave fork protocol toolkit | 200-390 added/reworked | 365-600 |
| bm window/FEC/readiness/repair integration | 500-850 added/reworked | 600-950 |
| bm disk path removal | 300-500 deleted | existing spill tests replaced |
| CLI, metrics, dashboard, lifecycle, docs | 200-400 changed | 50-100 |

Expected total source churn is approximately 2,200-3,800 lines including tests
and deletions. One engineer familiar with both trees should budget 9-15 focused
development days before host validation, followed by the existing multi-day soak
sequence.

A full Firedancer-style alternate-root store, block-ID repair, duplicate proof
resolution, and root-keyed fork choice would add several thousand more lines and
roughly 18-28 engineer-weeks. It is intentionally excluded.

## 12. Required deterministic tests

At minimum:

1. Exact retransmission is idempotent, including a changed retransmitter
   signature.
2. Same data or coding `ShredId` with changed leader-covered payload conflicts.
3. Different Merkle roots in one FEC conflict in both arrival orders.
4. Coding `num_data`, `num_coding`, position, or first-index mismatch conflicts.
5. Misaligned FEC/data indexes are structurally rejected without mutation.
6. Mixed-root data/coding never enters one recovery call.
7. Recovered output with wrong slot/FEC/root/index/variant is rejected atomically.
8. Adjacent FEC chain mismatch conflicts in both arrival orders.
9. Coherent FEC members split across push and repair recover successfully.
10. Conflict after a readiness wake but before take revokes readiness.
11. Stale generation output from recovery, harvest, repair, or take is ignored.
12. Complete and incomplete far-ahead eviction preserve nearer selected work.
13. All-protected/full state drops ingress and never overcommits.
14. Coding-only and tiny-metadata floods respect every count/byte limit.
15. More than 8,192 completed slots plus coalesced wakeups remain discoverable
    while retained.
16. Evicted completion cannot remain selectable.
17. Repaired/reinserted data becomes ready without relying on a repeated one-shot
    completion.
18. Discovery advances across gaps greater than 32 and 128 slots.
19. Bootstrap creates no shred files and handles an empty useful seed.
20. Synthetic 12,040+ second gate stall plateaus at the configured memory limit.

## 13. Success criteria and claims

After implementation and local tests, but before host acceptance, the permitted
claim is only:

> bm's shred cache has a configured hard logical memory bound, writes no replay
> shreds to disk, and refuses to assemble or replay an observed internally
> inconsistent FEC/Merkle chain.

After host acceptance, additionally:

> On the exact build, hardware, ingress, slot range, and fault matrix reported,
> shred occupancy remained bounded through the injected stall/recovery and bank
> hashes mismatched zero among oracle-reconciled slots.

Do not claim:

- all process RSS is bounded solely by this cache;
- P0-10 is closed;
- bm selects the cluster-canonical duplicate block version;
- repair is block-ID-aware;
- P0-2 is closed;
- the oracle-reconciled frontier is contiguous verification;
- speculative or multi-fork replay is implemented.

## 14. Deferred work

- Exact parent block-ID verification across slots.
- Multiple retained complete variants per slot.
- Duplicate proofs, ancestor-hash resolution, and block-ID-aware repair.
- Fork choice keyed by exact block candidate identity.
- Mapping executed bank hashes and verified votes back to exact candidates.
- Replacing raw descendant-block vote harvest (P0-2).
- Concurrent separate-fork replay and branch-local state.
- Full stage supervision (P0-9).
- Any repair-serving archive or server.

These extensions must build on the identity/token boundary above rather than
weakening coherent assembly or the hard resource limit.
