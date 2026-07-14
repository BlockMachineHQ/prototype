# bm-stream — bm-selected account-state egress + an independent lag/correctness verifier

> **Status: PRODUCT LINE, not `wip-core`.** This design is superseded by the future
> `wip-yellowstone` line's Yellowstone-surface design. That branch should be cut from
> a soaked `wip-core`, not mixed into core replay stabilization. Its
> Yellowstone-surface design (`docs/design/yellowstone-surface.md` on that branch)
> serves the **Yellowstone `geyser.proto`** surface — reversing this doc's
> historical "own mini-proto" scope decision — and adds a processed-commitment
> tip hybrid. Everything else here **stands and is inherited**: `--stream-bind`,
> the zero-copy `seal_slot` tap, the `bmStreamPump` thread, the isolation
> contract, and the `bin/stream-check` verifier. The implementation branch
> `wip-wire` (steps 1/2a/2b built: `lib/stream` + the tap wiring) was retired
> 2026-07-10; its unmerged code survives at the **local tag `archive/wip-wire`**
> (pre-4.1.1 base — expect overlay/driver conflicts when porting the tap wiring).
> Local `wip-safe-core-cleanup` now deletes the unused `bm-wire` crate, checked-in
> protos, and direct protobuf/tonic codegen dependency surface from core. A future
> product branch starts from its own selected Yellowstone dependencies; no serving
> or proto staging remains in the current runtime.
>
> **Correction (2026-07-13 audit, updated 2026-07-14):** `CONFIRMED` below is a
> protocol-local name for bm's 52% duplicate-confirmation-style monotone latch,
> not Solana's ~2/3 `confirmed` commitment. The `seal_slot` tap fires **before**
> oracle reconciliation. Phase 2 now preserves pending validation and prevents a
> later mismatch from becoming resumable, but it intentionally does not stall
> execution/seal waiting for exact votes. State served directly from this tap is
> therefore not oracle-verified; a verified product must gate each slot on its
> exact oracle match or maintain a separate contiguous verified frontier. The
> `bm_replay_oracle_reconciled_frontier` gauge is only the highest exact-match
> slot and can advance over pending/aged-out gaps, so it is not a release
> watermark (P0-1). That gate does **not** close P0-2: the
> verified gossip-vote supplement landed in `b5ea3ca`, but raw descendant-block
> harvest votes remain execution-unverified and can still weight fork choice. A
> customer-facing product must close P0-2 or explicitly expose that trust gap; it
> must not describe oracle-gated output as canonical on that basis alone.
> Fidelity figures in this doc (`bankhash_mismatched=0`) mean zero mismatches
> among oracle-reconciled slots
> (`../reports/2026-07-13-full-implementation-audit.md`).

bm replays one irreversible, bm-selected linear chain to account state whose
bank hashes matched across the 2026-06-30 soak's 75,863 oracle-reconciled slots,
and the storage soak fix
(`docs/design/bounded-slab-delta.md`) removes the last thing that stopped it holding
the tip for days. The missing pieces before we can talk to customers are:

1. an **egress** — bm produces 52%-latch-selected account state internally but serves nothing;
   there is no way for a customer, or for us, to consume the stream, and
2. an **independent measurement** — we need freshness relative to a provider's
   confirmed stream, not an unqualified claim about the raw ingest edge, plus
   byte-faithful state, but the bank-hash oracle only proves the *block hash*, not the
   per-account bytes we would hand a customer, and we have no numbers for *lag versus
   a real provider*.

This doc specifies `bm-stream` (the egress) and `bin/stream-check` (an independent
third-party client that measures lag + correctness against a provider), and pins the
hard constraint that neither may affect replay performance **in any shape**.

## Goals

- **Measure real lag + correctness** against a mainnet confirmed account-stream
  provider (Triton first — we already hold a Triton RPC+WS sub) without buying a
  Geyser stream to start.
- **Let early customers consume** bm's 52%-latch-selected account state over a
  wire we 100% own and support, with its commitment and trust qualifications
  explicit.
- **Zero replay impact.** The egress is opt-in and, when on, provably does not slow
  the replay critical path.

## Scope decisions

### Historical scope decision; `bm-wire` is now retired

`bm-wire` existed only to compile `geyser.proto` / `solana-storage.proto` into
types nothing served. Safe-core cleanup deletes the crate and its checked-in
protos; it also removes the direct `tonic-build` / `tonic` / `prost` /
`prost-types` workspace pins that existed only for this staging surface. The
mini-proto decision below is preserved as historical design context but is
superseded by the future Yellowstone product line.

### protobuf encoding, gRPC/tonic transport

- **protobuf, not JSON.** Raw 32-byte pubkeys and raw `bytes` account data — no
  base58, no base64 (~33% inflation + CPU), no per-record string formatting.
- **gRPC/tonic, not a hand-rolled socket.** The deciding fact: `tokio`, `tonic`,
  `hyper`, `h2`, `tower`, and `axum` are **already in `Cargo.lock`**, dragged in
  transitively by the agave/solana crates. So tonic adds ~zero new dependencies, and
  hand-rolling raw-TCP + framing + TLS + backpressure + client stubs is the *more*
  expensive path — tonic ships all of it. gRPC also gives HTTP/2 flow control
  (network backpressure), TLS, deadlines, reconnection, and **generated streaming
  clients in every language** — and our prospects already consume Yellowstone gRPC,
  so a streaming RPC on *our own* small proto is the identical integration paradigm
  for them. "No Yellowstone" ≠ "no gRPC".

### The "no tokio" rule is scoped to the fidelity substrate

CLAUDE.md's "no tokio" discipline exists to keep the **replay/ingest substrate**
deterministic and thread-controlled. An egress API is not that path. A tokio runtime
serving gRPC on its own threads, fed by a bounded channel from the commit tap, cannot
perturb replay bit-exactness (that is CPU-bound work on the replay threads). The rule
guards the fidelity path; bm-stream is downstream of it. The remaining concern is
*performance* isolation, handled by the isolation contract below.

## The protocol — `bm.stream.v1`

The historical proposal was a new `lib/stream` crate (`bm-stream`): a tonic server
and generated client with its own `build.rs`. It was never merged into core and its
surface is superseded by the future Yellowstone line.

```proto
syntax = "proto3";
package bm.stream.v1;

service AccountStream {
  // Server-streaming: complete write sets for slots admitted by bm's 52% latch.
  rpc SubscribeAccounts(SubscribeRequest) returns (stream Update);
}

message SubscribeRequest {
  repeated bytes owners     = 1;   // 32B program ids; empty = all
  repeated bytes accounts   = 2;   // 32B pubkeys;   empty = all
  uint64 from_slot          = 3;   // 0 = live tail only; backfill is out of scope v1
  Commitment min_commitment = 4;   // bm CONFIRMED default; not Solana confirmed
}

message Update {
  oneof kind {
    Account    account = 1;
    SlotStatus slot    = 2;
    Lag        lag     = 3;
  }
}

message Account {
  uint64 slot       = 1;
  bytes  pubkey     = 2;   // 32 raw bytes
  bytes  owner      = 3;   // 32 raw bytes
  uint64 lamports   = 4;
  uint64 rent_epoch = 5;
  bool   executable = 6;
  bytes  data       = 7;   // raw account data — no base64
}

message SlotStatus {
  uint64 slot   = 1;
  uint64 parent = 2;
  Commitment status = 3;
}

message Lag { uint64 dropped = 1; }   // slow-consumer gap marker

enum Commitment { CONFIRMED = 0; ROOTED = 1; DROPPED = 2; }
```

Transport carries length-delimited frames over gRPC server-streaming; the `Update`
oneof means every frame decodes to one type. A customer runs `protoc`/`buf` against
this proto and gets a typed streaming client in Go/TS/Python/Rust for free.

### Semantics: complete per-slot write set

Each slot admitted by bm's 52% latch emits: one `Account` per changed account (the
slot's **final** value), a zero-lamport `Account` for each deletion (the only way
replay removes an account), then a `SlotStatus{CONFIRMED}` closing the slot. Because
every write — including fees, rent, and sysvar updates — flows through
`stage_commit`, the emitted set is *every* account the slot changed, deduped to its
final value. bm-stream is therefore **complete by construction for that bm-selected
slot**, which a coalescing RPC/WS provider stream can never guarantee (see the
verifier's completeness check).

### Commitment lifecycle

- **`CONFIRMED`** — emitted at seal (the fork-choice 52% `DUPLICATE_THRESHOLD`
  latch). This is the v1 stream and is not Solana's ~2/3 `confirmed` commitment.
- **`ROOTED`** — reserved for a future real Solana-root/finalization signal. The
  current `ForkChoice::set_root` runs after every locally 52%-latched replay
  commit; it advances bm's pruning frontier and MUST NOT be surfaced as Solana
  rooted.
- **`DROPPED`** — **reserved but should never fire.** bm's fork choice is a monotone
  latch and the linear replayer never rolls back, so a sealed slot is an
  irreversible member of the bm-selected linear chain. This local storage/stream
  property does not prove cluster canonicality while P0-2 remains open. The field
  exists so the wire can express a rollback if the model ever grows one; its
  *never-firing* is measured by the verifier (check 3), not assumed.

## The tap — `seal_slot`, zero-copy

`OverlayStore::seal_slot` (`lib/replay/src/overlay.rs:268`) is the commit boundary:
it drains the slot's complete, deduped `writes`/`deletes` out of `pending.actions`
into a `FlushRequest` and hands it to the flush worker. The feed calls it only for
slots admitted by bm's fork-choice latch. That is exactly the stream's payload,
already in hand.

Wiring:

- `seal_slot` builds the `writes`/`deletes` Vecs **once**, wraps them in an
  `Arc<SlotBatch>`, and shares that Arc between the `FlushRequest` and the stream tap.
  The flush worker already consumes by reference (`mark_durable_and_evict(&writes,
  &deletes)`, `overlay.rs:384`), so `FlushRequest` holding `Arc<SlotBatch>` is a
  zero-copy refactor: the Arc *replaces* what would otherwise be a per-account clone.
- `seal_slot` gains the `parent` slot (the feed already knows it) so `SlotStatus`
  carries the chain link.

## Isolation contract — must not affect replay in any shape

The replay critical path is the feed thread (`stage_commit → seal_slot → flush`).
The contract keeps that thread untouched and keeps background work from stealing its
cycles. These are design invariants, enforced and then *proven*, not promises.

1. **The feed thread does almost nothing extra, and never blocks.** Net added cost on
   the critical path: one `Arc` allocation (which replaces a clone) plus one
   non-blocking `try_send`.
2. **`try_send`, never `send`; drop-on-full, always.** The feed→stream hop is a
   *bounded* crossbeam channel (~4 slots). Full = a slow pump/subscriber; the feed
   drops and bumps a counter, never waits. A wedged customer, a stalled TLS write, a
   full subscriber queue can never reach back and stall replay. Backpressure resolves
   toward the customer, never toward replay.
3. **The stream never touches the store.** All account bytes travel *in* the batch;
   no subscriber or server task calls `store.get()`, so there is zero RwLock
   contention with replay's reads. Corollary: **no historical backfill in v1**
   (`from_slot` tail-only) — backfill is the one thing that reads the store, so it
   stays out until it can be served from a separate reader.
4. **All real work is off-thread.** A dedicated `bmStreamPump` thread drains the
   bounded channel and does everything expensive — protobuf serialization,
   owner/account filtering, fan-out to per-subscriber bounded queues. The tonic
   runtime is small (1–2 workers) and does socket/TLS only. None of this runs on a
   replay thread.
5. **Opt-in → default is literally zero.** No `--stream-bind` ⇒ `StreamTap = None` ⇒
   `seal_slot` takes a predictable not-taken branch. Replay with the stream off is
   byte-for-byte the code we soak today.

### Escalation: sidecar, if "any shape" must hold under CPU saturation

Invariants 1–5 make the *feed thread* provably untouched, but on a saturated 12-core
box the pump + tonic threads still share cores with replay, and CPU contention is
technically "a shape." If provable isolation is required, escalate to a
**`bm-gateway` sidecar**: the replay process keeps only the pump thread writing
length-delimited frames to a Unix socket (bounded, drop-on-full); a separate process
does all fan-out/TLS/customer handling and is fenced to non-replay cores with
`cpuset`/`taskset`/cgroup. The maximal version is a shared-memory ring so the replay
process only memcpys bytes and even serialization moves to the gateway — hold unless
measurement demands it. **v1 is the in-process isolated pump** (at ~2.5 slots/s the
pump's serialization is a few ms on a background thread, negligible against the
~400 ms slot budget); the sidecar is a known, pre-designed escalation.

### Proof obligation

Do not assert zero impact — measure it, matching the soak culture:

- **A/B soak.** Same host and window, `--stream-bind` off vs on with the verifier
  subscribed. Assert `replay_slots_per_sec`, `finalize_slot_ms`, and the new seal
  timing are within run-to-run noise. If on-vs-off diverges, isolation broke — fail
  the gate.
- **New metrics** so a regression is visible, not silent: `stream_tap_dropped_total`
  (feed `try_send` drops), `stream_pump_depth`, `stream_subscriber_lagged_total`,
  emitted at the existing periodic-log cadence (no per-record hot-path emits).

## The independent verifier — `bin/stream-check`

A standalone binary that links neither bm internals nor provider internals — a
genuine third party — run **off-host** (separate box) so its CPU/memory/socket load
never lands on the replay host. Its only footprint there is one more gRPC subscriber,
already bounded by invariants 2–4. It opens three connections:

- **bm-stream** — `SubscribeAccounts` via the generated tonic client: the complete
  per-bm-selected-slot write set + `SlotStatus`.
- **Triton RPC** — a small ureq JSON-RPC client (no tokio) with
  `getAccountInfo` / `getMultipleAccounts` (at `confirmed` + `finalized`) and
  `getSlot`. (Was "extend `bm-rpc`" — that crate is deleted; the zero-RPC rule
  applies to `bm` itself, not to this separate checker binary.)
- **Triton WS** — a sync `tungstenite` client for `slotsUpdatesSubscribe` +
  `accountSubscribe` / `programSubscribe`. (tokio is fine in this separate bin.)

### The four checks

1. **Lag / freshness.** Align bm `SlotStatus{CONFIRMED}` arrival-time vs Triton
   `slotsUpdatesSubscribe.optimisticConfirmation` time for the same slot → p50/p99
   distribution (not average — soak data shows bimodal timing). This compares two
   differently gated commitment surfaces; it does not measure bm against the raw
   shred-ingest edge.
2. **Byte-correctness.** For a sampled pubkey set, diff bm's `Account.data` at slot S
   against Triton `getAccountInfo`(S) raw bytes → match rate + first-divergence dump.
   *This is the axis the bank-hash oracle does not cover.* Sample the hard cases: SPL
   token accounts, large program-data accounts, sysvars, freshly-created accounts, and
   zero-lamport closes.
3. **False-emit / DROPPED safety.** Every slot bm emits `CONFIRMED` must reach Triton
   `confirmed`/`root`; any gap is a real 52%-latch finding. Agreement is empirical
   evidence, not proof that the fork-choice inputs were trustworthy. The product
   gate must additionally show that raw, execution-unverified descendant-block
   harvest votes contributed no fork-choice weight, or explicitly mark the output
   and report as P0-2-untrusted. Oracle reconciliation cannot satisfy this
   obligation.
4. **Completeness (slot write set).** Because bm-stream is complete per slot, assert
   every account Triton reports changed at S appears in bm's slot-S set → catches bm
   *missing* a write. The reverse (did Triton miss one) is unprovable from WS because
   it coalesces; the verifier logs that limit rather than pretending to close it.

### The 52%-vs-66% honesty

bm's `CONFIRMED` label means its 52% `DUPLICATE_THRESHOLD` latch; Triton
`confirmed` is Solana's ≈66% optimistic confirmation. bm therefore emits *earlier
by construction*, so part of any lag advantage is the weaker gate. The verifier
reports the threshold delta explicitly and never quotes a freshness number without
it. Historical `bm_replay_lag_slots=0` means zero slot distance to bm's
then-5-second-sampled gossip-vote tip proxy, not to the raw shred-ingest edge. The
100 ms sampling cadence landed later in `b5ea3ca`; it removes polling delay but
does not retroactively strengthen those measurements or remove confirmation depth. Customer
freshness claims come from the same-slot provider-confirmed comparison in check 1.
Check 3 quantifies the flip side (does the weaker gate ever emit a slot the cluster
abandons) and separately reports the unresolved P0-2 trust status.

### Output

A run report (JSON + optional Prometheus): provider-confirmed lag histogram,
byte-match rate, false-emit count, completeness gaps, and explicit P0-2
fork-choice-input trust status — the exact artifact to hand a prospect.

## Historical build order

1. **Retire `bm-wire` — implemented locally by safe-core cleanup.** `lib/wire/`,
   both protos, workspace dependency entries, and direct codegen dependencies are
   removed.
2. **`lib/stream`** — proto + codegen + the `Arc<SlotBatch>` `seal_slot` refactor +
   bounded tap + `bmStreamPump` + tonic server behind `--stream-bind` (off by
   default). The Arc refactor is a clean win on its own.
3. **`bin/stream-check`** — checks 1–2 first (lag + byte-correctness, the two that
   matter most for a customer conversation), then 3–4.

## Out of scope / deferred

- **Historical backfill** (`from_slot > 0`) — needs a store reader isolated from
  replay; deferred to protect invariant 3.
- **Yellowstone compatibility** — this historical exclusion is superseded by the
  future `wip-yellowstone` product line.
- **Multiplexing at scale / HTTP-2 fronting** — unneeded at current subscriber
  counts; revisit only if fan-out hurts.
- **Shared-memory-ring sidecar** — the maximal isolation form; hold unless the A/B
  soak shows in-process pump contention.
