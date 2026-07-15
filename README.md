# BlockMachine — `bm` substrate prototype

> **A mainnet snapshot and a live shred stream go in. One thread-based Rust
> process builds persistent account state and replays the selected chain through
> `solana-svm`.**

`bm` streams a Solana snapshot into a persistent mmap'd `AccountsStore`
(immutable append-vec base + bounded slab/free-list delta), builds the leader
schedule from frozen epoch stakes, ingests and repairs shreds, and replays
completed slots. It has no validator voting, RocksDB shred blockstore, or tokio
hot path, and it makes no JSON-RPC calls.

---

The replay path reproduces agave's protocol mechanics within the supported epoch:
shreds flow through gossip/Jito receive → prefilter → sigverify → FEC decode →
resident shred ring, UDP **repair** fills gaps, and computed bank hashes are
retained for cross-checking against hashes carried in successfully executed vote
transactions. Hashes that receive sufficient oracle coverage are reconciled;
those still uncovered at the explicit retention bound age out visibly rather
than being treated as verified. Exact reconciliation coverage is bounded and counted
([audit P0-1](docs/reports/2026-07-13-full-implementation-audit.md)); a reconciled
mismatch is fatal. On the epoch line, a guarded boundary candidate crosses into
the next epoch only when every supported input is durably present and
clean-halts before taking the block otherwise; no boundary bank hash has been
live-validated yet (P0-6).

It is **not a validator**: no voting, turbine retransmit, shred blockstore, or
snapshot production. It is a confirmation-gated linear replayer: a slot-keyed
`HeaviestSubtreeForkChoice` minus Tower commits the child released by bm's **52%
duplicate-confirmation latch**. That is bm's duplicate-confirmed canonical
selection, not Solana's ~2/3-stake `confirmed` commitment level. Verified gossip
votes now supplement the gate, but raw votes harvested from not-yet-executed
descendant blocks remain a catch-up input, so canonical-chain verification P0-2
is only partially mitigated. Shreds arrive over turbine (gossip-advertised TVU)
or an optional **Jito ShredStream** loopback (`--ingress jito`).

Replay uses one entry-granularity continuous-dataflow scheduler. `prepare_slot`
remains a normal per-slot stage; cross-slot prep, the old BSP executor, tx-DAG
measurement, and their runtime selectors are retired. Bounded vote-harvest and
entry-DAG statistics workers remain, with automatic inline fallback if a worker
cannot run. Decode owns the only completion sender, so an unexpected completion
disconnect during replay is fatal, and main supervises the feed thread itself —
a dead feed is declared `bm_fatal{reason="feed_dead"}`, never a silent hang.
Comprehensive supervision of the remaining stages stays open under P0-9.

## Status and branches

[`PROGRESS.md`](PROGRESS.md) is the single owner of current branch heads, running
soaks, acceptance gates, known-broken dispositions, and the living backlog. Do
not infer current branch/soak state from this stable README; the branch model and
promotion flow are described in [`CLAUDE.md`](CLAUDE.md).

Capability history and host evidence live in
[`docs/reports/`](docs/reports/), indexed by
[`docs/reports/changelog.md`](docs/reports/changelog.md). The durable mechanism
and fidelity gaps are summarized in [`CLAUDE.md`](CLAUDE.md) and the
[implementation audit](docs/reports/2026-07-13-full-implementation-audit.md).

## Build & run

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST must be a real public ip:port (the self-advertised ContactInfo
# needs a gossip addr, else phase 5 errors).
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

The default `bm` feature set selects jemalloc, matching Agave's production
allocator. That remains the chosen default; historical host runs did not compare
it with the available `--no-default-features` system-allocator control.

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
`bm-metrics` crate.

The slot gauges describe different edges:

- `bm_ingest_live_tip_slot` is the highest raw shred slot observed by prefilter.
- `bm_tip_slot` is the conservative, monotone gossip-vote tip estimate; its
  support is exposed by `bm_tip_recent_voters`, `bm_tip_support_voters`, and
  `bm_tip_support_stake_fraction`.
- `bm_forkchoice_confirmed_tip` and `bm_forkchoice_heaviest_tip` describe bm's
  52% latch and heaviest tracked branch.
- `bm_replay_executed_frontier`, `bm_replay_oracle_reconciled_frontier`, and
  `bm_replay_durable_frontier` separate execution, the highest exact-match slot,
  and durable persistence. The oracle value is not a proof of gap-free coverage:
  pending and explicitly aged-out unreconciled hashes can exist below it.

`bm_replay_lag_slots` is measured against `bm_tip_slot`, not the raw shred edge.
The ingest, tip-proxy, fork-choice, and replay gauges update at different cadences,
so values from one asynchronous scrape must not be subtracted as if they were an
aligned sample. The 100 ms CRDS polling and idle-gate cadence removes avoidable
polling and wakeup delay; it does not remove intrinsic validator-vote or 52%
confirmation depth. An exact log-timestamp measurement against a mainnet node's
optimistic-confirmation stream (median +0.2 s, confirmation-gate-bound, 100%
slot coverage) is recorded in
[`docs/reports/2026-07-15-wss-confirmed-lag-smoke.md`](docs/reports/2026-07-15-wss-confirmed-lag-smoke.md).

The verified listener reports
`bm_votelistener_{drained,sigverify_failed,parse_failed,unauthorized,unsupported_epoch,applied,out_of_window,heartbeat}_total`.
Gate diagnostics include `bm_replay_gate_waiting`,
`bm_replay_harvest_window_buffered`, and
`bm_replay_first_gap_above_frontier`. Fidelity signals include
`bm_bankhash_{computed,reconciled,matched,mismatched}_total` (mismatches must stay
zero), unreconciled-retention counters, and `bm_fatal{reason}`. See the
**Observability** section of [`CLAUDE.md`](CLAUDE.md) for the full catalogue.

## Workspace layout

```
bin/bm/             single substrate binary (five lifecycle phases; concurrent bootstrap lanes)
lib/gossip/         ClusterInfo + GossipService wrapper
lib/snapshot/       discover / fetch / unpack a snapshot into the store base
lib/store/          mmap AccountsStore: snapshot append-vec base + bounded slab/free-list delta
lib/shred/          TVU substrate + FEC + repair + frontier-anchored resident shred ring
lib/replay/         solana-svm replay, bank hash, fees, sysvars, vote oracle
lib/metrics/        Prometheus recorder + std-only HTTP responder
```

The core workspace has no gRPC server or wire/protobuf crate. A future
Yellowstone product line must add its serving surface outside core replay
stabilization.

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
