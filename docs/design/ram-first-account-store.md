# RAM-first account store: eviction-driven writeback

## Status and authority

Operator-directed design requirements recorded September 22, 2026. This is a
requirements proposal, not full implementation or performance acceptance. The
operator subsequently approved the isolated experiment described below;
implementation approval and sequencing are owned by
[STATUS](../../STATUS.md#store-working-set-and-coalescing-baseline). RA-G assessment
and explicit RA-5 production approval remain required for promotion.

The local context review was at clean BM `bbe9a8b`. Current behavior is defined by
[store code](../../lib/store/src/store.rs), [overlay code](../../lib/replay/src/overlay.rs),
[read cache](../../lib/replay/src/read_cache.rs) and their callers/tests. These
sources currently couple per-bank backing-store application to a slot watermark
and move flushed hot values into a separate read cache. The proposal changes that
ownership and completion contract. Before implementation, compare all
protocol-facing semantics with the actual Cargo-pinned Agave source under the
[alignment method](agave-replay-alignment.md).

## Selected requirements

1. Reads resolve from RAM; backing storage is consulted on a cache miss.
2. Rooted writes remain dirty in RAM until selected for eviction. Hot entries
   need no periodic or age-triggered writeback just to keep disk current.
3. A successful clean stop drains dirty state and persists the matching checkpoint.
   Interrupted, fatal or failed-stop stores are not reusable. No crash recovery or
   write-ahead log is required by this scheme.
4. Component fragmentation stays low: one reusable account store owns cache,
   eviction, backing storage and persistence through one lifecycle.
5. BM-managed storage and views share one heap payload allocation per retained
   account version. Handoffs must not independently copy or rematerialize it.

These are design constraints. They do not prove a feasible memory budget,
reclaimable working set, native-interface compatibility or replay speedup.

## Ownership and interface

```text
bm-replay
  bank-local scratch, ancestor views and pinned historical values/absences
  root selection, publication ordering and replay checkpoint metadata
                         |
                         | read rooted value / publish rooted batch / finish
                         v
bm-store::AccountsStore
  unified clean/dirty cache and single-flight loading
  eviction, byte-pressure handling and supervised writeback
  mmap delta, immutable snapshot and clean-stop persistence
```

Replay decides which state is authoritative; store decides where rooted state
resides. Speculative writes remain in bank-specific layers. Historical readers
resolve the required version or absence before falling back to the rooted store.

Keep the existing `bm-store` crate and one public `AccountsStore` facade. Suggested
private modules are `store.rs` for API/publication/lifecycle and `cache.rs` for the
entry state machine, loading, eviction and writeback, alongside existing
`base.rs`, `delta.rs`, `encode.rs` and `error.rs`. Module placement is provisional;
it does not create separately constructed services.

The proposed public operations are contracts, not final Rust signatures:

| Operation | Contract |
|---|---|
| Open | Validate reuse eligibility and initialize bounded cache/worker resources. |
| Get rooted account | Resolve the coherent cache-plus-backing view, returning a shared value and modification slot or absence. |
| Apply rooted batch | Publish caller-authorized updates in RAM, including logical progression for empty banks; no per-bank disk write is implied. |
| Finish with checkpoint | Close publication, drain dirty/in-flight state and persist the matching checkpoint before reporting a clean stop. |
| Stats/health | Expose memory, pressure, backing-write and worker state through one surface. |

Use an authority capability if needed to constrain mutation/finalization. Store
validates lifecycle and publication ordering; it does not select or authenticate
banks. Dependencies flow from replay to store, with no store callback into replay
while cache/publication locks are held.

Ordinary callers must not bypass dirty values through direct backing reads or
scans. Purpose-specific diagnostics must state whether they inspect a coherent
logical view or a partial backing image. Avoid a new general query/serving API.
Keep concrete backing implementations and one initial eviction policy; introduce
backend/policy abstractions only for a demonstrated second consumer.

## Payload ownership invariant

An account version has an immutable shared payload. Cache entries, bank views,
historical preimages and writeback requests reference that allocation. Metadata
and handles can be distinct without duplicating account data. Version identity
must not rely on pubkey or modification slot alone: different generations and
forks can require different values.

- Adopt an existing transaction-result allocation at publication rather than
  rebuilding its bytes in a store-specific account representation.
- Prefer the workspace-pinned native shared account representation if its exact
  interface satisfies ownership and accounting requirements. `bm-store` currently
  has no `solana-account` dependency; adopting it would be an explicit dependency
  surface change, not permission to change pins.
- Collapse concurrent misses through one per-key loading state. Revalidate a
  completed load against concurrent publication/removal/reinsertion before use.
- A retained version must remain discoverable while external owners can still
  hold its payload; otherwise eviction followed by a miss can materialize it twice.
  The initial candidate is to keep its resident identity until reclaimable.
- An outer BM wrapper's reference count is insufficient if native account handles
  can retain the underlying payload independently. Exact native ownership tracking
  is an unresolved prerequisite; do not assert the guarantee from `Arc` use alone.
- Distinguish unique allocation capacity, cache residency and conservative retained
  charges. Removing a map entry does not establish freed RSS.

The guarantee concerns duplicate BM-managed heap materialization of the same
retained version. Different historical/speculative versions, native writable or
serialization buffers, and resident mmap/OS page-cache bytes are separate
populations. Independently generated byte-identical values are not automatically
one version; no content-hashing deduplication system is selected.

## Cache state and eviction

Use one entry state machine, with live value or explicit absence/tombstone,
modification slot, generation, clean/dirty state, loading/writeback identity,
recency and memory charge. Clean and dirty values are not separate maps requiring
a hot-to-clean handoff.

```text
Absent -> Loading -> Clean
Rooted publication -> Dirty(new generation)
Clean victim -> remove when reclaimable
Dirty victim -> writeback in flight
  success, same generation -> clean/remove when reclaimable
  success, newer generation -> retain newer dirty value
  failure -> fatal; refuse clean checkpoint
```

Serialize same-key backing writes so an older completion cannot overwrite a newer
one. Readers continue to resolve dirty/evicting values. Writeback runs outside
cache locks; completing an old generation cannot remove or clean a newer one.
Persist explicit deletions so older delta/snapshot contents cannot reappear.

A bounded approximate-LRU policy with high/low byte watermarks is the initial
candidate, not a finalized algorithm. Pressure wakes the eviction worker; clean
victims drop without writes and dirty victims use bounded writeback batches.
Selecting eviction discharges storage obligations only after success and frees
payload memory only when owners release it.

Count resident metadata/payloads, loading reservations, replaced generations,
in-flight ownership and encoding workspace. Coordinate these with separately
retained historical charges. Wait for reclaimable-cache progress outside locks
needed by the worker. Preserve typed fail-closed refusal when required retained
state cannot fit; do not silently turn all retention refusal into waiting.
Worker exit/failure must wake waiters. Exact reservation order, oversize-account
handling and admission progress proofs remain design work. No unbounded queue,
accumulator or oversized-account exemption is selected.

## Publication, backing writes and lifecycle

Reserve resources before entering publication. Preserve required historical
preimages before replacement, then publish updates and logical-root progress under
an explicit visibility boundary. A publication gate is a candidate; exact locking
and native-facing behavior need validation. Never wait for eviction while holding
a lock it needs to progress.

Eviction applies records with their own original modification slots. It does not
advance a complete-bank disk watermark. During a run, disk can contain values
from different rooted slots; RAM plus disk is authoritative. Separate logical
root progress from backing materialization and persisted checkpoint identity.

The current full-record encoding `Vec` followed by mmap copying is a payload-sized
temporary. Direct encoding into a reserved delta destination is a candidate to
remove it, subject to allocator/publication/read-safety review. A bounded header
buffer is acceptable; mmap residency remains separate from heap ownership.

Establish the dirty marker before authoritative rooted RAM publication. The
proposed lifecycle is open/active, closing, closed or failed. Clean stop:

1. Replay quiesces execution and root publication at an exact checkpoint state.
2. Store closes mutation admission and finishes in-flight evictions.
3. Drain all remaining dirty rooted entries in bounded batches.
4. Confirm no unresolved requests, dirty state or worker failures remain.
5. Persist the backing image and corresponding checkpoint metadata using the
   required file/directory synchronization ordering.
6. Publish clean eligibility last. Failure leaves the store non-reusable.

Dropping the store is not an implicit successful checkpoint. Authority transfer,
fatal-evidence drains, current `bank_slot` consumers, backing scans/counts and
queue-count root drains all need explicit replacement contracts. An exceptional
terminal evidence drain, if needed, must be identified rather than silently
reintroducing routine per-bank writeback.

## Design and implementation slices

### September 22 isolated experiment contract

The operator explicitly approved implementation and D1 stop/gate/run testing
before RA-G. This is an opt-in `--ram-first-store` experiment; the original path
remains available for matched measurement. It is not RA-5 completion.

- `AccountsStore` owns the rooted clean/dirty cache, clock eviction, native shared
  values, retained-allocation tracking and a preallocated encoding workspace.
  The existing bounded replay publication queue remains the supervised admission
  mechanism. Its completion advances logical RAM-plus-backing state, not disk.
- A single store I/O gate serializes misses, publication, pressure writeback and
  closure. Hits only acquire the cache state mutex. Backing I/O is outside that
  mutex. Pressure is driven synchronously by the existing writer or miss caller;
  no periodic writeback or additional worker is introduced. The serialization
  cost must be measured rather than assumed beneficial.
- Replay retains its current hot/preimage gate through historical lookup and
  fallback. Pending hot values and store-adopted values share native allocations.
  A current cache entry cannot be removed while escaped native data owners exist.
  Replaced allocations have weak identity/charge records until external release;
  metadata-only successors sharing the allocation do not add retirement charges.
  Distinct retired allocations are keyed by allocation identity, not slot/key.
- `--read-cache-bytes` bounds conservative live/retired **record charges**, replacing
  the old read cache in this mode. Retained container capacities are additional,
  explicitly measured metadata; their cardinality is bounded by record admission.
  The separately preallocated encoding workspace is `min(record budget, 16 MiB)`;
  larger encoded records are refused before allocation/publication. This is an
  experimental resource bound, not a protocol account-size definition. Process
  RSS, native scratch/COW, replay-retained charges and mmap residency remain separate.
  Record occupancy must not be presented as total cache memory or unique payload
  capacity. Small-key to large-payload transitions are covered by a capacity test.
- Ordinary queue/backpressure barriers do not drain dirty RAM. Fatal evidence
  explicitly drains already accepted publications even after persistence poison;
  poison rejects new replay staging and all checkpoint authorization. Shutdown
  closes store publication under the I/O gate, drains in stack-bounded 64-key
  batches, then main publishes clean eligibility after mandatory worker checks.
- Existing formats/pins are unchanged. Logical root advances even for empty banks;
  each evicted live record carries its original account modification slot.
- The native-allocation uniqueness evidence covers cache-mediated reads and
  rooted handoffs. Existing startup delta reconstruction/derived stake ownership,
  owned diagnostic exports and bridge serialization remain separate allocation
  populations; blanket process-wide payload uniqueness is not established.
  Startup-only delta scans and owned owner scans explicitly refuse use after
  enabling the cache. Bounded delta diagnostics are labeled partial backing;
  logical per-key diagnostics consult RAM. No serving API is added.
- Direct encoding into mmap and replacement of the replay publication adapter
  are deferred. The first experiment measures actual backing-record elision,
  including all final drain writes, alongside segment capacity/reuse and progress.

| Slice | Deliverable / exit condition |
|---|---|
| A: contract audit | Inventory callers, exact native payload ownership, logical/publication boundaries, scans and barriers; resolve ownership/API decisions before implementation approval. |
| B: backing API | Separate per-record eviction application from checkpoint finalization; preserve modification slots and deletions without false complete-bank progress. |
| C: integrated cache | Unified loading/update/eviction lifecycle, shared payload identity, bounded accounting and supervised worker. |
| D: replay integration | Preserve bank/historical visibility while moving rooted hot/cache ownership into store; replace per-bank flush coordination. |
| E: lifecycle and consolidation | Coherent diagnostics, clean-stop drain/reopen, failure supervision; retire superseded cache and handoff paths after validation. |
| F: evaluation | Independent native differential correctness, resource acceptance and matched-input performance against the aligned baseline. |

Source audit targets include `overlay.rs`, `read_cache.rs`, `observer.rs`,
`observer_root.rs` and `callback.rs` under `lib/replay/src/`;
`lib/store/src/{store,delta,encode}.rs`; shutdown in `bin/bm/src/main.rs`; and all
direct store callers/tests. Re-establish actual revisions and source paths at the
start of each slice.

Required tests cover concurrent misses; miss/update/remove/reinsert races;
allocation identity across handoffs; externally retained/native handles during
eviction; old-write/new-generation races; delete/recreate; historical values and
absences; modification slots; empty-bank progress; pressure and stalled workers;
clean checkpoint/reopen; and refusal after worker, persistence or interruption
failures. Equality of account bytes alone does not prove shared allocation identity
or independent native parity.

Measure unique payload capacities/owners, reclaimable and pinned bytes, cache hit
and miss latency, superseded dirty updates, writebacks/encoded bytes, physical I/O,
publication/admission stalls, whole-process memory, checkpoint drain time and
matched replay progress. Numerical budgets and performance acceptance thresholds
must follow the aligned baseline and approved design, not sampled payload sums.

## Evidence and outstanding decisions

The [P1 capture](../reports/2026-09-22-p1-store-access/README.md) and
[ownership/coalescing review](../reports/2026-09-22-store-working-set-coalescing-review.md)
establish repetition and measurement limitations. Their 84.70–89.01% sampled
minute-window ideal is not eligible savings, physical-I/O reduction or speedup.
Existing queued/in-flight overlap, lifecycle/barrier correlation, allocation
lifetimes and per-key precision remain useful baseline measurements. They neither
bound the proposed residency policy nor justify bypassing current pressure rules
before an approved implementation.

Outstanding decisions: exact shared native representation and owner tracking;
publication/reservation locking; reclaimability under historical/native pins;
eviction policy and numeric budgets; oversize admission; direct-to-delta safety;
coherent diagnostic scans/barriers; and whether any persisted-format change is
actually necessary. No schema migration, dependency-pin change or host operation
is implied by this proposal.
