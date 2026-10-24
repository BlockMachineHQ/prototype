# Architecture

`bm` is a **pre-Alpenglow, Tower-era replay research prototype**: snapshot and
shred inputs become locally replayed banks and rooted account state. It does not
vote, retransmit Turbine shreds, maintain a validator blockstore, or produce
snapshots. Historical mainnet experiments are evidence for their named revisions,
not a claim of current-mainnet compatibility. Alpenglow is unsupported; independent
replay parity and sustained resource acceptance remain open in
[`STATUS.md`](../STATUS.md).

## From bootstrap to replay

```text
snapshot discovery → streaming extraction → verified account image → store
                            │ early bank manifest
                            └→ gossip + live shred spool ───────────────┐
                                                                       ↓
live ingress → signature checks → FEC/window + repair → complete payloads
    → exact-parent replay → retained frozen banks → HSF/Tower selection
    → selected-root ancestry → account-store writer → clean-stop checkpoint
                                  └→ optional bridge/RPC/gRPC fanout
```

The network bootstrap is concurrent, not “download everything, then listen.”
[`main.rs`](../bin/bm/src/main.rs) sends the HTTP download directly into
[`snapshot extraction`](../lib/snapshot/src/unpack.rs), without first saving the
compressed archive. An early full-snapshot bank manifest supplies epoch stakes
for leader verification and the gossip vote-tip proxy. Live intake starts while
extraction, base indexing and store opening continue. The window retains incoming
payloads, with spill storage for the far-ahead spool; handoff stops the bootstrap
collector/slider and transfers the warm window, decoded seed and tip proxy to
replay. Reuse/local-archive paths do not use that concurrent bootstrap spool.

Supported snapshot inputs pass identity and merged full/incremental account-image
checks, including native account lattice hashing and capitalization, before store
publication ([verification](../lib/snapshot/src/verify.rs),
[fetch orchestration](../lib/snapshot/src/fetch.rs)). Snapshot-format restrictions
and broader verification coverage remain recorded in `STATUS.md`.

The [shred window](../lib/shred/src/window.rs),
[decoder](../lib/shred/src/decode.rs) and [repair](../lib/shred/src/repair.rs)
assemble versioned complete payloads. The [replay feed](../lib/replay/src/feed.rs)
coordinates exact-parent execution, candidate rejection, bank selection and root
application. This is not yet native-equivalent incremental per-range replay or
complete duplicate/dead-bank recovery.

## One rooted backing version, multiple retained fork versions

The disk-facing [`AccountsStore`](../lib/store/src/store.rs) is **single-version**:
an immutable mmap'd snapshot append-vec base plus a slab/free-list delta containing
the latest rooted value or tombstone for each key. It is not a historical account
database. Only authorized selected-root ancestry reaches its writer.

That does **not** make replay single-version. Above the backing store,
[`overlay.rs`](../lib/replay/src/overlay.rs) and
[`frozen_banks.rs`](../lib/replay/src/frozen_banks.rs) retain scratch writes,
frozen account deltas, bank-local state and exact parent links for multiple fork
versions. Frozen readers preserve tombstones and pinned preimages as the rooted
backing state advances. Siblings can therefore read different versions of the
same account without storing every fork in the disk delta. Retention is bounded,
not archival history.

There is also an opt-in RAM-first store experiment: dirty rooted records can be
coalesced in the [store cache](../lib/store/src/cache.rs) before writeback. Its
bounded validation is described in the
[experiment report](reports/2026-09-22-ram-first-store-experiment.md); it is not
production performance acceptance. Store/cache budgets, retained-version charges,
shred buffers, indexes, program caches and OS page cache are different memory
consumers. A configured budget is **not an exact process-RAM guarantee**.

## Native integration boundary

Dependency identity is fixed by [`Cargo.toml`](../Cargo.toml) and
[`Cargo.lock`](../Cargo.lock), including the patched Agave source. BM uses native
SVM execution and program-cache machinery, shared batch admission/delivery
([adapter](../lib/replay/src/delivery.rs)), and the native reusable scheduler/session
engine ([adapter](../lib/replay/src/native_execution.rs)). BM supplies account
views, execution leases, ingestion, replay orchestration, retained-bank ownership,
root application, persistence and fanout. It is not simply an unmodified Agave
validator with a different database.

Native reuse does not establish whole-system parity. The
[replay-alignment operation](design/agave-replay-alignment.md) and `STATUS.md`
identify remaining root-authority, sanitation/submission ordering, verification,
retirement and independent same-input comparison gates.

## Selection, durability and verification are different

| Observation | What it establishes |
|---|---|
| Payload complete | Input assembly completed; not successful execution. |
| Bank frozen | Execution produced immutable bank state and a computed bank hash; not selection or durability. |
| Processed | The actual selected bank changed; selection can regress or replace a bank at the same slot. |
| Confirmed | Exact `(slot, bank hash)` attestations crossed **strictly >2/3** epoch stake. Serving is slot-selected: the served bank hash and attested hash can differ. |
| Root applied | Selected ancestry is authorized for rooted writes and finalized publication; this is not a reusable crash checkpoint. |
| Oracle matched | A computed rooted-lineage hash matched exact-hash **strictly >52%** epoch-stake evidence from successfully executed votes in rooted banks. |

Sources: [commitment tracker](../lib/replay/src/commitment.rs),
[HSF/Tower adapter](../lib/replay/src/shadow.rs),
[feed](../lib/replay/src/feed.rs), [oracle](../lib/replay/src/oracle.rs), and
[serving bank contract](../lib/bridge/src/bank.rs). The oracle threshold is neither
`confirmed` commitment nor permission to execute a subtree. Its trusted bootstrap
seed and rooted-lineage accounting are distinct from speculative freezes.
Uncovered hashes age out explicitly as unreconciled; zero reconciled mismatches
and a high latest match do not prove contiguous coverage. A reconciled mismatch
halts replay.

## Persistence and serving

Persistence is **clean-stop-only**. Schema-v10 marks the store dirty before the
first canonical mutation. Controlled shutdown quiesces replay, drains writes and
publishes the reusable checkpoint before clearing the dirty marker. Dirty,
interrupted, incompatible or failed state is rejected on reopen; startup does not
automatically replace it. Historical schema-v8 crash-recovery results do not
describe this contract ([store implementation](../lib/store/src/store.rs),
[lifecycle](../bin/bm/src/main.rs)).

Optional serving reads immutable commitment-pinned banks, not a relabeled latest
store view. Account events are rooted net slot changes. See
[Serving](serving.md) for the exact API subset and its compatibility limits.
