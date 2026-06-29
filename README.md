# BlockMachine — `bm` substrate prototype

> **A mainnet snapshot and a live shred stream go in. Bit-faithful Solana account
> state — pinned to the cluster tip, in one Rust process on a commodity box —
> comes out.**

From a **wiped disk to caught-up at the live mainnet tip in ~40 minutes**, `bm`
then **holds `replay_lag_slots = 0`** while replaying every slot **byte-identical to
agave 4.0.0-beta.7** — cross-checked *for free* against the bank hashes carried in
cluster vote transactions, with **zero mismatches** across thousands of consecutive
slots. One thread-based Rust process. No validator, no RocksDB blockstore, no tokio
in the hot path.

### By the numbers — host-measured, 12-core box, live mainnet

| | |
|---|---|
| 🎯 **Bank-hash mismatches** | **0** — bit-faithful to agave 4.0.0-beta.7 (8,398-slot soak + every run since) |
| 📡 **Tip tracking** | **holds `lag = 0`** at the live tip on Jito ShredStream (replay ~2.5 ≥ cluster ~2.4 slots/s) |
| ⏱️ **Wiped disk → live** | **~25–40 min** to `lag = 0` at the tip — download-bound; the replay **catch-up itself is ~10–15 min** (the rest is the one-time snapshot download) |
| ⚡ **Replay throughput** | **~3.45 slots/s** — **~1.4× the cluster's ~2.5/s** production rate |
| 🗄️ **State served** | **1.13 B accounts** / ~462 GB, from a lock-free mmap store (no RocksDB) |
| 🚚 **Bootstrap** | **~470 GB** decoded **fully overlapped** under the download — the archive *never lands on disk* |
| 🧠 **Footprint** | **~7 GiB** real RAM, **no swap**, ~4.5 / 12 cores busy |
| 📦 **Surface** | **one Rust binary** — no validator, no shred blockstore, no tokio hot path |

<sub>Throughput is **congestion-dependent**; the headline rates are host-measured in
lighter-traffic mainnet regions. Full methodology — and a congested-region run that
held at ~0.95× — are in [`docs/reports/`](docs/reports/).</sub>

---

A Rust workspace prototype that turns a Solana snapshot + live shred stream into
**bit-faithful replayed account state** on commodity hardware. In one process it
downloads a snapshot into a persistent mmap'd `AccountsStore` (immutable snapshot
append-vec base + append-only delta), builds the leader
schedule from the snapshot's frozen epoch stakes, ingests shreds (gossip → receive
→ prefilter → sigverify → FEC decode → on-disk window), pulls the chain forward
with UDP **repair**, and **replays** completed slots through `solana-svm` —
computing a per-slot bank hash that is cross-checked, for free, against the bank
hashes carried in replayed vote transactions.

It is **not a validator**: no voting, no turbine retransmit, no shred blockstore,
no snapshot production. It **is** a confirmed-commitment linear replayer:
vote-driven, confirmation-gated **fork choice** (a slot-keyed
`HeaviestSubtreeForkChoice` minus Tower) commits only the cluster-confirmed
canonical chain, skipping dead/abandoned branches and cluster-skipped slots by
construction. Shreds arrive over turbine (gossip-advertised TVU) or, optionally,
a **Jito ShredStream** loopback (`--ingress jito`).

## Status

Validated on a mainnet host (12-core Nuremberg box) from snapshot slot
`427640926`/`428093711`:

- **Fidelity**: every oracle-reconciled slot matches the cluster bank hash —
  `bm_bankhash_mismatched_total = 0` across all runs. A reconciled mismatch is
  fatal (the feed halts like agave's `freeze_and_verify_bank_hash`).
- **Fork choice**: vote-driven, confirmation-gated selection commits only the
  cluster-confirmed canonical child of the frontier (agave's 52%
  `DUPLICATE_THRESHOLD`), so dead/abandoned branches and cluster-skipped slots are
  never replayed.
- **Replay throughput**: **~3.45 slots/s** (host-measured, 12 cores, in a
  lighter-traffic region) — *above* the cluster's ~2.5/s production rate, so a
  cold-start gap closes there. On 2026-06-29 a fresh **Jito cold-start reached and
  HELD `replay_lag_slots = 0`** at the tip (zero mismatches) — the first time the
  Jito path closed the gap
  ([`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md)).
  It is **congestion-dependent**: the earlier 2026-06-27 cold-start in a congested
  stretch (~1300–2600 tx/slot) held at ~2.25 slots/s ≈ **0.95×** cluster, so the gap
  held rather than closed
  ([`docs/reports/2026-06-27-jito-ingress-catchup.md`](docs/reports/2026-06-27-jito-ingress-catchup.md)).
  What *is* unconditional is the catch-up plumbing — repair takes over from the
  spool seed cleanly, no hard stall. The decisive throughput win was W2, a base read
  cache (agave's `ReadOnlyAccountsCache`): account loads were 87% of SVM execute
  time, and an 88%-hit cache cut that to ~22%, lifting replay from ~0.8 → ~3.45
  slots/s (atop the dependency-level parallel scheduler), all with `mismatched=0`.
- **Repair**: decoupled and pool-scaled (per-tick budget grows with the verified-peer
  pool); a deep-frontier bootstrap config backfills `[snapshot, tip]` during the
  download, a shallow steady-state config coexists with replay.
- **Resumable**: a restart resumes from a persisted lattice checkpoint in **~9 s**
  (vs a ~17 min re-extract or full re-replay).
- **Bootstrap**: a **pure-pipe streaming extract** (the `.tar.zst` never lands on
  disk; ~470 GB decode fully overlaps the download, ~20 min off acquisition) that
  **re-resolves the freshest incremental after the full extracts** (+1.7–3.2 k slots
  of head-start, dodging the discovery-incremental 404). Cold-start-to-live ≈ **~40
  min** from a wiped disk
  ([`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md)).

W1 (lattice-once-at-freeze) + W2 (base read cache) have landed and are
host-validated; the remaining ceiling and the agave-faithful path to 5 slots/s
(overlapped verification, agave's unified scheduler, and a cross-slot pipeline)
are analysed in
[`docs/design/agave-parity-throughput.md`](docs/design/agave-parity-throughput.md).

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
`bin/bm/src/cli.rs` (grouped **Gossip** / **Snapshot** / **TVU** in `--help`).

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
bin/shred-probe/    snapshot-free TVU shred-reception diagnostic
bin/fork-probe/     snapshot-free, replay-free fork-choice diagnostic
lib/gossip/         ClusterInfo + GossipService wrapper
lib/rpc/            hand-rolled JSON-RPC client + tip tracker (bootstrap only)
lib/snapshot/       discover / fetch / unpack a snapshot into the store base
lib/store/          mmap AccountsStore: snapshot append-vec base + append delta
lib/shred/          TVU substrate + FEC + repair + on-disk shred window
lib/replay/         solana-svm replay, bank hash, fees, sysvars, vote oracle
lib/metrics/        Prometheus recorder + std-only HTTP responder
lib/wire/           Yellowstone protobuf types (no runtime server yet)
```

See [`CLAUDE.md`](CLAUDE.md) for the exhaustive per-module map and the runtime
phases.

## Documentation

- [`PROGRESS.md`](PROGRESS.md) — **current plane state**: what's landed, what's in
  flight, and the open decisions. Start here for status.
- [`CLAUDE.md`](CLAUDE.md) — architecture, module map, runtime phases, replay
  fidelity, and the non-negotiable fidelity discipline.
- `docs/architecture/` — how `bm` is built today (`replay-index.md`).
- `docs/design/` — design proposals + reasoning, including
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
