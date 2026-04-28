# Architecture

## Data flow

```
                                    ┌──────────────────┐
                                    │   gossip Spy     │  ClusterInfo + GossipService
                                    └─┬──────────────┬─┘
                                      │              │
            ┌─────────────────────────┘              │ leader_schedule, epoch_stakes,
            │ snapshot peers, vote shreds            │ TVU peers, vote tx
            ▼                                        │
   ┌──────────────────┐                              │
   │ snapshot::fetch  │  download_snapshot_archive   │
   │ snapshot::load   │  bank_from_snapshot_archives │
   └──────┬───────────┘  + AccountsDbConfig          │
          │                + AccountsUpdateNotifier  │
          │                + AccountSecondaryIndexes │
          ▼                                          │
   ┌─────────────────────────────────────┐           │
   │       BankForks (ArcSwap-fronted)   │ ◄─┐       │
   │       ephemeral AccountsDb          │   │       │
   └──────┬──────────────────────────────┘   │       │
          │                                  │       │
          ▼                                  │       │
   ┌──────────────────┐                      │       │
   │  replay executor │ ◄─Vec<Entry>──┐      │       │
   │  (OS thread)     │  (parent_slot)│      │       │
   └─┬────────────────┘                │      │       │
     │ inside bank.commit_transactions │      │       │
     │ → notifier traits fire SYNC:    │      │       │
     │   AccountsUpdateNotifier        │      │       │
     │   SlotStatusNotifier            │      │       │
     │   TransactionNotifier           │      │       │
     │   EntryNotifier                 │      │       │
     │   BlockMetadataNotifier         │      │       │
     ▼                                 │      │       │
   ┌──────────────────┐                │      │       │
   │ broadcast bus    │                │      │       │
   │ tokio::sync::    │                │      │       │
   │ broadcast(1024)  │                │      │       │
   └──┬──────────┬────┘                │      │       │
      │          │                     │      │       │
      ▼          ▼                     │      │       │
   gRPC:      gRPC:                    │      │       │
   Subscribe  SubscribeDeshred ◄───────┘      │       │
   (executed) (pre-execution)                 │       │
                                              │       │
   ┌──────────────────┐                       │       │
   │ shred decoder    │ ──Vec<Entry>──────────┘       │
   │ (FEC + deshred)  │                               │
   └─┬────────────────┘                               │
     │                                                │
     ▼                                                │
   ┌────────────────────────────────────────────────┐
   │ ShredSource fanout (M3 + M3.5)                 │
   │  ├─ TvuSocketReceiver     ◄─UDP TVU             │
   │  └─ JitoShredStreamClient ◄─Jito gRPC           │
   │  both push → shared EvictingSender<PacketBatch> │
   │  FEC layer dedups (slot, fec_set, shred_idx)    │
   └────────────────────────────────────────────────┘
                                                      │
   ┌──────────────────┐                               │
   │ vote aggregator  │ ──CONFIRMED/FINALIZED─────────┘
   │ (commitment)     │ → drives BankForks::set_root
   └──────────────────┘

   ┌──────────────────┐
   │ repair (M12)     │ ──serve_repair UDP (deferred unless TVU delivery <90%)
   └──────────────────┘
```

## Shred ingress sources (M3 + M3.5)

The receive layer is a `ShredSource` trait, not a UDP-specific function. This decouples *how* shreds enter the pipeline from the FEC/sigverify/decode stages. Both implementations push `PacketBatch` into the same `EvictingSender<PacketBatch>` of capacity `1024 * 64`.

| Source | When to use | Pros | Cons |
|---|---|---|---|
| `TvuSocketReceiver` (M3) | Default, free, no third-party deps | No vendor relationship, no auth, no $; observes turbine fanout exactly like a leaf validator | Single-ingress; without stake, ~70–90% delivery rate; cannot beat multi-validator multiplexing on first-shred latency |
| `JitoShredStreamClient` (M3.5) | Latency-sensitive customers who already pay Jito | Inherits Jito's multi-leader fanout; first-shred latency typically ahead of TVU-only | Requires customer-supplied Jito auth; pipeline becomes dependent on Jito's product lifecycle (see `business-plan.md` BR1) |
| Both simultaneously | Production deployments wanting redundancy and latency floor | Multi-source dedup at FEC layer; resilient to either source degrading | Slightly more CPU on dedup; two failure surfaces to monitor |

**Dedup mechanism:** none required at ingress. The FEC layer's `BTreeMap<ErasureSetId, FecSetBuffer>` keys by `(slot, fec_set_index, shred_index)`; a shred arriving twice from two sources is naturally idempotent — second insert is a no-op. `should_discard_shred` runs on every received packet regardless of source.

Business rationale and decision history: `docs/business-plan.md` D1, D2.

## Why agave's geyser model is synchronous (and we mirror it)

A channel between Bank and notifier would let the plugin fall behind silently. Synchronous calls give the plugin direct backpressure: a slow plugin slows replay, the operator notices.

We respect this. Each notifier impl pushes a small `Update` enum into a `tokio::sync::broadcast` bounded queue with `send` and returns. The broadcast bus drops the slowest subscribers (`RecvError::Lagged`) before the producer ever blocks. That is the correct prototype-grade tradeoff: gRPC subscriber slowness must NOT corrupt replay, but a slow subscriber should not block the producer either.

## Threads vs tokio tasks

OS threads (blocking, CPU/syscall heavy):
- `solBlockMShredRcv0..N` — one per TVU socket, blocking `recv_mmsg` loop.
- `solBlockMSigverify00..N` — rayon pool for Ed25519 sig verification.
- `solBlockMFecDecode00..N` — rayon pool for Reed-Solomon recovery.
- `solBlockMReplay` — replay executor; pinned, NOT spawn_blocking (pool sharing would cause head-of-line blocking).

Tokio tasks (async, light work):
- gossip Spy (already async-ish via GossipService internals).
- gRPC server + per-subscription fanout.
- vote aggregator.
- commitment broadcaster.

Notifier trait impls run on whichever thread invoked them — they MUST be cheap (push to bus, return). Filter evaluation happens in the per-subscription tokio task, never in the notifier.

## Channels

| From | To | Type | Capacity | Drop policy |
|---|---|---|---|---|
| shred receiver | sigverify | `EvictingSender<PacketBatch>` | 1024 × 64 | drop oldest (matches `SHRED_FETCH_CHANNEL_SIZE`) |
| sigverify | decoder | `tokio::sync::mpsc` | 8192 | drop oldest |
| decoder | replay | `tokio::sync::mpsc` | 256 entry-batches | log + drop slot when full |
| decoder | deshred bus | `tokio::sync::broadcast<Update>` | 1024 | per-subscriber lag drops |
| notifiers | update bus | `tokio::sync::broadcast<Update>` | 1024 | per-subscriber lag drops |
| commitment | update bus | same broadcast | (shared) | (shared) |

## ArcSwap pattern for hot reads

Mirrors `BankForks::sharable_banks` (`runtime/src/bank_forks.rs:76`). The `Get*` gRPC methods (`GetSlot`, `GetLatestBlockhash`, `GetBlockHeight`, `IsBlockhashValid`) query a wait-free `arc_swap::ArcSwap<SharedState>` rather than locking BankForks every call. Updated on each freeze and each commitment transition.

## What we explicitly do NOT do

- Block production / leader schedule participation.
- Turbine retransmit (we are a leaf only — bind TVU + TVU-forwards, advertise, never spawn `RetransmitStage`).
- TPU forwarding.
- RocksDB blockstore — we replicate `WindowService::run_insert`'s job in-memory with a `BTreeMap<ErasureSetId, FecSetBuffer>`.
- Persistent AccountsDb across restarts — re-bootstrap from snapshot.
- Tower BFT consensus — we observe vote txs, do not cast them.
- Snapshot production — never emit `SnapshotHashes` CRDS values.
- Multi-process plugin system — yellowstone-grpc supports `.so` plugin loading; we are in-process only.
