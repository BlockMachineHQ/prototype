# BlockMachine — `bm` substrate prototype

> **A mainnet snapshot and a live shred stream go in. Bit-faithful Solana account
> state — pinned to the cluster tip, in one Rust process on a commodity box —
> comes out.**

From a **wiped disk to caught-up at the live mainnet tip in ~40 minutes**, `bm`
then **holds `replay_lag_slots = 0`** while replaying slots **byte-identical to
agave 4.1.1** — cross-checked *for free* against the bank hashes carried in
cluster vote transactions, with **zero mismatches among oracle-reconciled slots**
across hundreds of thousands of consecutive slots (coverage is not total: exact
reconciliation is bounded and explicitly counted — see the
[2026-07-13 implementation audit](docs/reports/2026-07-13-full-implementation-audit.md),
P0-1). One thread-based Rust process. No validator, no RocksDB blockstore, no
tokio in the hot path.

### By the numbers — host-measured, 12-core box, live mainnet

| | |
|---|---|
| **Bank-hash mismatches** | **0 among oracle-reconciled slots** — bit-faithful to agave 4.1.1 on the soaked builds (incl. a **~20.5 h / 178 k-slot** cold-start promotion soak); reconciliation coverage is not total ([audit P0-1](docs/reports/2026-07-13-full-implementation-audit.md)) |
| **Epoch boundaries** | **known non-core edge** — E0–E2 ingest/reward work reaches the boundary, but the first boundary-bank-hash validation exposed a missing `StakeHistory` sysvar write; `wip-core` treats epoch continuation as out of scope |
| **Block verification** | **PoH entry-hash chain + tick structure + signatures**, verified overlapping execute (agave `confirm_slot_entries` parity) |
| **Tip tracking** | **holds `lag = 0`** at the live tip on Jito ShredStream; transient tx spikes absorbed with bounded **~70-slot** wobbles (vs a prior 7.8 k excursion) |
| **Wiped disk → live** | **~25–40 min** to `lag = 0` at the tip — download-bound; the replay **catch-up itself is ~10–15 min** (the rest is the one-time snapshot download) |
| **Replay throughput** | catch-up **~3.5–4.5 slots/s**, paces the cluster at the tip; the serial verify prefix collapsed 125 ms → ~10–40 ms/slot (S1) |
| **State served** | **1.13 B accounts** / ~462 GB, from a lock-free mmap store (no RocksDB) |
| **Bootstrap** | **~470 GB** decoded **fully overlapped** under the download — the archive *never lands on disk* |
| **Footprint** | **~7 GiB** real RAM, **no swap**, ~4.5 / 12 cores busy |
| **Surface** | **one Rust binary** — no validator, no shred blockstore, no tokio hot path |

<sub>Host-measured on a 12-core mainnet box; full run logs + methodology in
[`docs/reports/`](docs/reports/).</sub>

---

A Rust workspace prototype that turns a Solana snapshot + live shred stream into
**bit-faithful replayed account state** on commodity hardware. In one process it
downloads a snapshot into a persistent mmap'd `AccountsStore` (immutable snapshot
append-vec base + a bounded slab/free-list delta), builds the leader
schedule from the snapshot's frozen epoch stakes, ingests shreds (gossip → receive
→ prefilter → sigverify → FEC decode → resident shred ring), pulls the chain forward
with UDP **repair**, and **replays** completed slots through `solana-svm` —
computing a per-slot bank hash that is cross-checked, for free, against the bank
hashes carried in replayed vote transactions.

It is **not a validator**: no voting, no turbine retransmit, no shred blockstore,
no snapshot production. It **is** a confirmed-commitment linear replayer:
vote-driven, confirmation-gated **fork choice** (a slot-keyed
`HeaviestSubtreeForkChoice` minus Tower) commits only the cluster-confirmed
canonical chain, skipping dead/abandoned branches and cluster-skipped slots by
construction. ("Confirmed" here is bm's **52% duplicate-confirmation latch**, not
Solana's ~2/3-stake `confirmed` commitment level.) Shreds arrive over turbine (gossip-advertised TVU) or, optionally,
a **Jito ShredStream** loopback (`--ingress jito`).

## Status

Validated on a mainnet host (12-core Nuremberg box) from snapshot slot
`427640926`/`428093711`:

- **Fidelity**: every oracle-reconciled slot matches the cluster bank hash —
  `bm_bankhash_mismatched_total = 0` on every soaked build to date. Coverage is
  not total: execution and exact reconciliation are separate frontiers. Computed
  hashes now survive replay-root pruning and clean/unclean restart, but an
  unreconciled hash reaching the explicit 8192-slot retention bound increments
  `bm_bankhash_computed_unreconciled_total`
  ([audit P0-1](docs/reports/2026-07-13-full-implementation-audit.md)). A
  reconciled mismatch is
  fatal (the feed halts like agave's `freeze_and_verify_bank_hash`). The baseline
  is **agave 4.1.1** (migrated from 4.0.0-beta.7 via the `BlockMachineHQ/agave`
  fork that re-exposes the Bank-sealed shred internals): a ~20.5 h Jito cold-start
  soak held `lag=0` with `mismatched=0` across **178 k slots**
  ([report](docs/reports/2026-07-09-agave-4.1-jito-soak.md)).
- **Epoch boundaries**: E0–E2 on `wip` made replay reach and attempt boundary
  execution (swappable per-epoch `EpochContext`, cross-boundary shred ingest,
  partitioned epoch rewards incl. the delayed-commission snapshot). A live 998→999
  crossing advanced with `mismatched=0` before halting loud on the then-unported
  E2b guard ([report](docs/reports/2026-07-08-epoch-boundary-live-soak.md)). The
  later 1000→1001 attempt was the first boundary slot whose bank hash was actually
  computed; it halted fatally because BM missed Agave's boundary `StakeHistory`
  sysvar write. That is correct fail-loud behavior and is now explicit
  `wip-epoch` scope, not part of the `wip-core` stabilization target
  ([design](docs/design/epoch-boundary-replay.md)).
- **Fork choice**: vote-driven, confirmation-gated selection commits only the
  cluster-confirmed canonical child of the frontier (agave's 52%
  `DUPLICATE_THRESHOLD`), so dead/abandoned branches and cluster-skipped slots are
  never replayed.
- **Replay throughput**: **~3.45 slots/s** (host-measured, 12 cores) — *above* the
  cluster's ~2.5/s production rate, so a cold-start gap closes. On 2026-06-29 a fresh
  **Jito cold-start reached and HELD `replay_lag_slots = 0`** at the tip (zero
  mismatches)
  ([`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md)).
  The catch-up plumbing is robust — repair takes over from the spool seed cleanly,
  no hard stall. The decisive throughput win was W2, a base read
  cache (agave's `ReadOnlyAccountsCache`): account loads were 87% of SVM execute
  time, and an 88%-hit cache cut that to ~22%, lifting replay from ~0.8 → ~3.45
  slots/s (atop the dependency-level parallel scheduler), all with `mismatched=0`.
  **S1 then collapsed the serial verify prefix** (sig-verify moved off the critical
  path to overlap execute, alongside the new PoH/tick verification): the 125 ms/slot
  `sanitize_verify` prefix fell to ~10–40 ms, and **S2 moved commit onto the handler
  threads**. A ~19 h / 170 k-slot soak held `lag = 0` at the tip with `mismatched = 0`
  and **absorbed heavy-traffic spikes with bounded ~70-slot wobbles** — vs a prior
  7.8 k-slot excursion — with the death spiral gone
  ([report](docs/reports/2026-07-05-wip-replay-s1-s2-soak.md)). **D1 then removed
  the commit path's parent reads** (parent state captured at SVM load via the
  agave `inspect_account` port — ~13% of all store reads deleted, one bankhash-lock
  acquisition per entry). The residual serial cost is the **~10–13% feed-dispatch
  loop**, the target of the next lever (**S4**, a cross-slot pipeline) to widen
  the sustained-heavy margin.
- **Repair**: decoupled and pool-scaled (per-tick budget grows with the verified-peer
  pool); a single steady-state config coexists with replay. There is **no
  bootstrap-phase repair** — the `[snapshot, tip]` interior is un-repairable during
  the download, so the spool + post-handoff repair carry catch-up
  ([design](docs/design/continuous-spool-to-tip.md)).
- **Resumable**: clean restart resumes from the final lattice checkpoint in **~9 s**.
  Periodic COW generations (default threshold: 512 slot IDs) pin referenced delta
  locations against reuse/unlink, so `kill -9` restores the last generation and
  replays the bounded later suffix (the flush queue can add 64 sealed blocks;
  skipped slots widen slot-ID distance). The serialized state envelope is
  checksummed and identity-bound; invalid dirty state falls back to the immutable
  base, while clean corruption fails loud. Clean and literal-SIGKILL recovery are
  host-smoked at 3.17–4.22 s reopen
  ([report](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md)); the exhaustive
  fault matrix remains.
- **Bootstrap**: a **pure-pipe streaming extract** (the `.tar.zst` never lands on
  disk; ~470 GB decode fully overlaps the download, ~20 min off acquisition) that
  **re-resolves the freshest incremental after the full extracts** (+1.7–3.2 k slots
  of head-start, dodging the discovery-incremental 404). On the zero-RPC line,
  the manifest is handed to the spool mid-stream for the frozen leader schedule,
  while the gossip vote-tip proxy anchors its prefilter; `bm` makes no JSON-RPC
  calls. Cold-start-to-live ≈ **~40 min** from a wiped disk
  ([`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md)).

W1 (lattice-once-at-freeze) + W2 (base read cache) + W4 (the unified scheduler)
have landed and are host-validated; S1/S2/D1 then moved verification and commit off
the feed critical path. The remaining throughput work is deliberately sequenced
after a `wip-core` soak: first prove the plain confirmed replay core, then decide
whether to branch into S4, epoch completion, or Yellowstone product work. The
agave-faithful path to more headroom is analysed in
[`docs/design/agave-parity-throughput.md`](docs/design/agave-parity-throughput.md).

## Core-first branch plan

The next stabilization target is **`wip-core`**, cut from `wip` and intentionally
excluding both Yellowstone and new epoch-boundary implementation work. `wip-core`
is the plain confirmed-replay substrate: snapshot/extract, mmap base+bounded delta,
Jito/turbine ingest, repair, resident shred ring, SVM replay, fork choice, bank-hash
oracle, read cache, scheduler, D1, and all landed replay/storage/repair optimizations.

Epoch continuation remains acknowledged but out of scope for `wip-core`: the known
1000→1001 failure is a missing `StakeHistory` boundary sysvar write plus associated
boundary-write audit work. Yellowstone streaming and processed speculation are also
out of scope. After `wip-core` soaks cleanly, branch either `wip-epoch` from it for
`StakeHistory`/E3/E4, or `wip-yellowstone` from it for serving.

## Progress tracker

Landed + host-validated:

- [x] Snapshot acquisition — streaming pure-pipe extract (archive never lands on disk)
- [x] mmap account store — immutable base + **bounded slab/free-list delta** (no RocksDB)
- [x] Leader schedule from frozen epoch stakes; TVU substrate (prefilter/sigverify/FEC)
- [x] Incremental lattice bank hash — byte-identical to agave 4.1.1
- [x] Free vote oracle — cluster-attested vs computed hash; mismatch = fatal halt
- [x] Vote-driven confirmation-gated fork choice (52% subtree latch)
- [x] Dependency-level parallel replay + W1 lattice-at-freeze + W2 base read cache
- [x] **W4 — continuous-dataflow unified scheduler** (`a96553d`, default-on; `mismatched=0`); its serial-commit gap was closed by S2
- [x] Repair decoupling (pool-scaled budget, redundancy, probe-first)
- [x] Jito ShredStream ingress; resumable replay from a lattice checkpoint
- [x] **Bounded delta soak — 24 h / 112 k slots, 98.8% slot reuse, `mismatched=0`**
- [x] **Frontier-anchored resident shred ring** — RAM working set + disk prefetch-overflow + repair aligned to the frontier, so replay never starves ([design](docs/design/frontier-anchored-shred-ring.md); validated 2026-07-05: `window_bytes=0`, `prefetch_faults=0` under a 7.8k-slot excursion + repair-only ~103k-slot catch-up)
- [x] **S1 — verify-overlap + PoH/tick parity** — sig-verify moved off the serial prefix, PoH entry-hash chain + `verify_ticks` added (1:1 gaps closed); the 125 ms/slot `sanitize_verify` prefix collapsed to ~10–40 ms
- [x] **S2 — commit off the feed critical path** — commit runs on the handler threads (byte-identical by the scheduler's disjoint-dispatch discipline)
- [x] **S3/S5/F3** — read-cache 4 GiB default, `feed_dispatch_ns` instrumentation, fail-loud protocol defaults
- [x] **wip-replay S1+S2 soak — ~19 h / 170 k slots, `mismatched=0`, held tip; transient spikes absorbed with bounded ~70-slot wobbles** ([report](docs/reports/2026-07-05-wip-replay-s1-s2-soak.md))
- [x] **agave 4.0.0-beta.7 → 4.1.1 migration** — whole stack from the `BlockMachineHQ/agave` fork (`bm-4.1-shred-exports`, re-exposes the Bank-sealed FEC `recover`); **~20.5 h / 178 k-slot promotion soak, `mismatched=0`** ([design](docs/design/agave-4.1-migration.md), [report](docs/reports/2026-07-09-agave-4.1-jito-soak.md))
- [x] **Epoch-boundary line E0–E2** — swappable per-epoch `EpochContext`, cross-boundary ingest + `advance_epoch`, partitioned epoch rewards (incl. the E2b prior-epoch commission snapshot); live 998→999 crossing advanced with `mismatched=0`, while the later 1000→1001 boundary-bank-hash attempt exposed the missing `StakeHistory` sysvar write that is now `wip-epoch` scope ([design](docs/design/epoch-boundary-replay.md), [report](docs/reports/2026-07-08-epoch-boundary-live-soak.md))
- [x] **2026-07-09 cleanup/contention audit + hot-path batches** — overlay incremental eviction index, RS-recovery outside the window mutex, bounded repair→decode hand-off (decode is the single window inserter), Zone-H promotions off the feed thread ([audit](docs/reports/2026-07-09-cleanup-audit.md))
- [x] **D1 — parent capture at load** — `inspect_account` port (agave `accounts_lt_hash.rs`) captures each writable account's pre-slot state during SVM loading, deleting the commit path's parent `store.get`s (~13% of all store reads)
- [x] **Phase-2 crash/oracle containment** — three explicit frontiers, persisted pending oracle state, transactional schema-v8 COW store, base jump sidecars, clean + literal-SIGKILL host smoke ([report](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md))

In flight / next:

- [ ] **`wip-core` soak** — prove plain confirmed replay first: fresh cold start, catch-up, tip hold, repair-only recovery, clean resume, and explicit safe handling of the known epoch-boundary edge
- [ ] **`wip-core-norpc` basic merge gate** — exact combined build: zero-RPC cold bootstrap, catch-up to `lag=0`, 30-minute tip hold, clean shutdown + warm resume, zero fatal/mismatch
- [ ] S4 — W5 cross-slot pipeline (defer until `wip-core` proves the post-D1 replay baseline and metrics justify the extra pipeline state)
- [ ] Fidelity: block cost-limit check (**deferred** — the old "blocked: `loaded_accounts_data_size` is `pub(crate)`" rationale is obsolete; the accessor is public in 4.1.1). The full parity backlog (status cache, tx-admission checks, verified fork-choice votes, `limit_to_load_programs=false`, epoch-stake callbacks) is in the [2026-07-13 audit](docs/reports/2026-07-13-full-implementation-audit.md)
- [ ] Epoch continuation — later `wip-epoch` branch from `wip-core`: `StakeHistory` sysvar write, full boundary write audit, E3 feature activation, E4 epoch-stake + leader-schedule recompute
- [ ] Complete the schema-v8 persistence fault matrix and final-head long churn;
  sidecar reopen plus clean/literal-SIGKILL recovery have passed the first host smoke
- [ ] Serving layer — later `wip-yellowstone` branch from `wip-core`: Yellowstone `geyser.proto` egress over the `seal_slot` tap + a processed-commitment tip hybrid. Seal intentionally precedes exact reconciliation, so verified output must buffer/gate on the oracle-reconciled frontier rather than serve directly from the tap.

**Shred-window liveness — fixed.** The old disk-backed, single-`Mutex` window
death-spiralled when replay fell behind (O(N)-under-lock + page-cache eviction) —
bit-faithful (`mismatched=0`) but losing cluster pace
([RCA](docs/reports/2026-07-04-shred-window-lock-contention-death-spiral.md)). The
frontier-anchored resident ring (above) removes both amplifiers by construction and
was host-validated on 2026-07-05 under an even deeper stress
([report](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md)).

## Build & run

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST must be a real public ip:port (the self-advertised ContactInfo
# needs a gossip addr, else phase 5 errors).
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to
mainnet-beta; ledger/snapshot dirs default under `~/.blockmachine`. Flags live in
`bin/bm/src/cli.rs` (grouped **Gossip** / **Snapshot** / **TVU** / **Spool** /
**Observability** in `--help`).

**Reuse is implicit.** If `<ledger_dir>/extracted/db/` holds a populated store, `bm`
skips gossip + download + unpack and reopens it — resuming replay from the
persisted checkpoint when one exists.

For long mainnet soaks, run under `tmux` and filter the noisy targets:

```sh
env RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn \
  GOSSIP_HOST=<public_ip>:8001 cargo run -p bm --release
```

**Ingress.** By default `bm` ingests turbine shreds on gossip-advertised TVU
sockets. Alternatively, `--ingress jito --jito-bind 127.0.0.1:8001` consumes a
**Jito ShredStream** loopback (a `jito-shredstream-proxy` forwarding mainnet
shreds to that port); gossip stays up for repair peers + `shred_version`. See the
**Jito ShredStream ingress** section of [`CLAUDE.md`](CLAUDE.md).

## Observability

`bm` serves a Prometheus pull endpoint at `--metrics-bind` (env `BM_METRICS_BIND`,
default `0.0.0.0:9100`, path `/metrics`) via the hand-rolled, tokio-free
`bm-metrics` crate. Key signals: `bm_phase`, `bm_replay_slots_per_sec`,
`bm_replay_lag_slots`, `bm_bankhash_matched_total` / `_mismatched_total` (must
stay 0), `bm_repair_*` effectiveness, and the per-stage replay profile. See the
**Observability** section of [`CLAUDE.md`](CLAUDE.md) for the full catalogue.

## Workspace layout

```
bin/bm/             single substrate binary (straight-line phases, thread-based)
lib/gossip/         ClusterInfo + GossipService wrapper
lib/snapshot/       discover / fetch / unpack a snapshot into the store base
lib/store/          mmap AccountsStore: snapshot append-vec base + bounded slab/free-list delta
lib/shred/          TVU substrate + FEC + repair + frontier-anchored resident shred ring
lib/replay/         solana-svm replay, bank hash, fees, sysvars, vote oracle
lib/metrics/        Prometheus recorder + std-only HTTP responder
lib/wire/           Yellowstone protobuf types (no runtime server yet)
```

The retired snapshot-free `shred-probe` / `fork-probe` diagnostics and
`lib/rpc` were deleted on the zero-RPC line; their design and reception evidence
remain in `docs/design/reception-probe.md`.

See [`CLAUDE.md`](CLAUDE.md) for the exhaustive per-module map and the runtime
phases.

## Documentation

- [`PROGRESS.md`](PROGRESS.md) — **the single owner of current state**: branch
  table, NOW, the living backlog, gates, known-broken register, landed
  capabilities. Start here for status.
- [`CLAUDE.md`](CLAUDE.md) — architecture, module map, runtime phases, replay
  fidelity, and the non-negotiable fidelity discipline.
- [`docs/reports/changelog.md`](docs/reports/changelog.md) — newest-first
  history trail; deep evidence in the per-event reports.
- [`docs/reports/2026-07-13-full-implementation-audit.md`](docs/reports/2026-07-13-full-implementation-audit.md)
  — the authoritative **baseline** gap register: 10 original confirmed P0
  findings, subsystem inventories, and the doc-truth ledger. Current dispositions
  and the living ordered backlog are owned by [`PROGRESS.md`](PROGRESS.md).
- [`docs/reports/2026-07-13-core-before-epoch-plan.md`](docs/reports/2026-07-13-core-before-epoch-plan.md)
  — the `wip-core` stabilization plan and the 1000→1001 `StakeHistory` RCA.
- `docs/architecture/` — `replay-index.md` (superseded; kept for history).
- `docs/design/` — design proposals + reasoning, including
  [`bm-accounts-store.md`](docs/design/bm-accounts-store.md) +
  [`bounded-slab-delta.md`](docs/design/bounded-slab-delta.md) (the mmap base +
  bounded slab/free-list delta that replaced the rocksdb store),
  [`multicore-replay.md`](docs/design/multicore-replay.md),
  [`resumable-replay-checkpoint.md`](docs/design/resumable-replay-checkpoint.md),
  and [`agave-parity-throughput.md`](docs/design/agave-parity-throughput.md) (the
  replay throughput record + the agave-faithful path to 5 slots/s).
- `docs/reference/` — external Solana/agave background.

## Fidelity discipline

`bm` aims to be a **bit-faithful** agave replayer. Protocol-touching code is a
verbatim port of agave (constants, order of operations, byte layout), cross-
referenced to agave `file:line`. On any divergence — a bank-hash mismatch, an
un-replayable slot, an SVM panic — the feed **hard-halts** rather than logging and
continuing. No placeholder/default values are fed to the SVM; a missing real value
is a hard error, not a guess. See the **Fidelity discipline** section of
[`CLAUDE.md`](CLAUDE.md).
</content>
