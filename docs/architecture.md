# Architecture

## Data flow

Post-D9 (2026-04-28): SVM-direct. No Bank, no AccountsDb, no notifier-trait surface. The replay driver writes both sides — store mutation and bus emission — itself, from inside `commit_results`.

```
                                    ┌──────────────────┐
                                    │   gossip Spy     │  ClusterInfo + GossipService
                                    └─┬──────────────┬─┘
                                      │              │
            ┌─────────────────────────┘              │ leader_schedule (derived
            │ snapshot peers, vote shreds            │ from stake+vote accts in
            ▼                                        │ store), TVU peers, vote tx
   ┌──────────────────┐                              │
   │ snapshot::fetch  │  download_snapshot_archive   │
   │ state::          │  walk accounts/<slot>.<id>   │
   │   snapshot_loader│  via AccountsFile parser     │
   └──────┬───────────┘  (no Bank, no AccountsDb)    │
          │                                          │
          ▼                                          │
   ┌─────────────────────────────────────┐           │
   │  state::store::AccountStore         │ ◄─┐       │
   │  RwLock<HashMap<Pubkey,Entry>>      │   │       │
   └──────┬──────────────────────────────┘   │       │
          │                                  │       │
          ▼                                  │       │
   ┌──────────────────────┐                  │       │
   │ replay::driver       │ ◄─Vec<Entry>──┐  │       │
   │ TransactionBatch     │  (per slot)   │  │       │
   │ Processor (solana-svm)│              │  │       │
   └─┬────────────────────┘               │  │       │
     │ inside commit_results, per       │  │       │
     │ writable account:                │  │       │
     │   store.upsert(pubkey, account)  │  │       │
     │   bus.send(Update::Account(..))  │  │       │
     ▼                                  │  │       │
   ┌──────────────────┐                 │  │       │
   │  geyser::bus     │                 │  │       │
   │  tokio::sync::   │                 │  │       │
   │  broadcast(1024) │                 │  │       │
   └──┬───────────────┘                 │  │       │
      │                                 │  │       │
      ▼                                 │  │       │
   gRPC Subscribe (MS6)                 │  │       │
                                        │  │       │
   ┌──────────────────┐                 │  │       │
   │ shred decoder    │ ──Vec<Entry>────┘  │       │
   │ sigverify + FEC  │ (MS5)              │       │
   │ (MS5)            │                    │       │
   └─┬────────────────┘                    │       │
     │                                     │       │
     ▼                                     │       │
   ┌────────────────────────────────────────┐      │
   │ ShredSource fanout (M3 + M3.5)         │      │
   │  ├─ TvuSocketReceiver     ◄─UDP TVU    │      │
   │  └─ JitoShredStreamClient ◄─Jito gRPC  │      │
   │  shared EvictingSender<PacketBatch>    │      │
   │  FEC layer dedups (slot, fec_set, idx) │      │
   └────────────────────────────────────────┘      │
                                                    │
   ┌──────────────────┐                             │
   │ vote aggregator  │ ──CONFIRMED/FINALIZED───────┘
   │ (commitment, M10)│ → drives single-fork root
   └──────────────────┘                             │
                                                    │
   ┌──────────────────┐                             │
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

## Why writes flow from the SVM commit step (post-D9)

Pre-D9 we mirrored agave's notifier-trait surface (5 traits, sync calls fired from inside `Bank::commit_transactions`). D9 dropped Bank, so there's no notifier surface to implement against. The driver now writes both sides itself in `commit_account` (`src/replay/driver.rs:235`): `store.upsert(...)` followed by `bus.send(Update::Account(_))`, on the replay thread.

This keeps the synchronous-backpressure property a notifier impl would give us — a stalled bus pressures the same thread that's about to upsert the next account — without any `AccountsUpdateNotifierInterface` ceremony. The bus is a `tokio::sync::broadcast<Update>` of capacity 1024; on lag, broadcast drops the slowest subscriber's tail (`RecvError::Lagged`) before the producer ever blocks. That is the correct prototype-grade tradeoff: gRPC subscriber slowness must NOT corrupt replay, but a slow subscriber should not block the producer either.

## Threads vs tokio tasks

Post-D9 the substrate is sync; tokio is scoped to the bus + the future MS6 grpc subsystem (which builds its own multi-thread runtime inside `grpc::serve`). Don't reintroduce `#[tokio::main]`.

OS threads (blocking, CPU/syscall heavy):
- `solBlockMShredRcv{NN}` — one per TVU socket, blocking `recv_mmsg` loop.
- `solBlockMShredPre` — prefilter (`should_discard_shred`).
- `solBlockMShredSv` (dispatcher) + `solBlockMShredSv{NN}` (rayon pool of 4) — Ed25519 sig verification (MS5).
- `solBlockMShredDec` — FEC set buffer + `shred::recover` + `Shredder::deshred` + bincode (MS5).
- `solBlockMShredDrn` — pre-snapshot drain placeholder (replaced by SVM-feed once snapshot is loaded).
- `solBlockMSvmFeed` — sanitize + ALT-resolve + `ReplayDriver::execute` per FEC set (MS5).

Tokio tasks (async, light work — owned by `grpc::serve`'s runtime, MS6+):
- gRPC server + per-subscription fanout.
- vote aggregator (M10).
- commitment broadcaster (M10).

The SVM commit step writes to the store and bus on the replay thread; both must be cheap. Filter evaluation happens in the per-subscription tokio task inside grpc, never inline with replay.

## Channels

| From | To | Type | Capacity | Drop policy |
|---|---|---|---|---|
| shred receiver | sigverify | `EvictingSender<PacketBatch>` | 1024 × 64 | drop oldest (matches `SHRED_FETCH_CHANNEL_SIZE`) |
| sigverify | decoder | `crossbeam::channel` (MS5) | 8192 | drop oldest |
| decoder | replay::feed | `crossbeam::channel<DecodedFecSet>` (MS5) | 8192 | upstream blocks (rare in practice — feed runs ahead of decode); FEC-set granularity, not slot |
| replay::driver | update bus | `tokio::sync::broadcast<Update>` | 1024 | per-subscriber lag drops (commit step writes inline) |
| commitment (M10) | update bus | same broadcast | (shared) | (shared) |

## Hot-read path for `Get*` gRPC methods (MS6)

Deferred until MS6. Likely shape: a wait-free `arc_swap::ArcSwap<SharedState>` populated by the replay driver on each commit + by the commitment broadcaster on each level transition, queried by `GetSlot` / `GetLatestBlockhash` / `GetBlockHeight` / `IsBlockhashValid` without taking any lock against the store. The original inspiration was `BankForks::sharable_banks` (`runtime/src/bank_forks.rs:76`); the v0 we own is much smaller — there's no fork tree to share.

## What we explicitly do NOT do

- Block production / leader schedule participation.
- Turbine retransmit (we are a leaf only — bind TVU + TVU-forwards, advertise, never spawn `RetransmitStage`).
- TPU forwarding.
- RocksDB blockstore — we replicate `WindowService::run_insert`'s job in-memory with a `BTreeMap<ErasureSetId, FecSetBuffer>`.
- Persistent state across restarts — `AccountStore` is in-memory only; we re-bootstrap from snapshot on every start.
- Tower BFT consensus — we observe vote txs, do not cast them.
- Snapshot production — never emit `SnapshotHashes` CRDS values.
- Multi-process plugin system — yellowstone-grpc supports `.so` plugin loading; we are in-process only.
