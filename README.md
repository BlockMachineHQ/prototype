# BlockMachine: `bm`

> **4.23 slots/s measured mainnet replay on 12 vCPU. One Rust process streams a
> snapshot, ingests live shreds, repairs gaps, and drives `solana-svm` without
> JSON-RPC.**

`bm` turns a Solana snapshot and a live turbine or Jito shred stream into
persistent account state and confirmation-gated SVM replay. It uses an mmap'd
account store instead of a RocksDB account database, has no tokio hot path, and
stops on a reconciled bank-hash mismatch rather than continuing past divergence.

This is a substrate prototype, **not a validator**: no voting, turbine
retransmit, shred blockstore, Solana snapshot production, or replay-state serving
API. The separate `bm-snap` binary caches upstream snapshot archives for fleet
bootstrap; it does not produce snapshots.

## Mainnet numbers

These are measured results from immutable reports, not estimates or current
branch status.

| Measure | Result | Evidence |
|---|---|---|
| Replay throughput | **4.230 slots/s** and **5,511 tx/s** over an aligned 317-second window, slots `432766788-432768137` | [`656b90a`, Jito](docs/reports/2026-07-14-replay-seal-hd8-ab.md) |
| Live tip hold | **~7 h** at lag 1 and cluster pace of **~2.47 slots/s** after a wiped-disk bootstrap | [`d0717ec`, Jito + repair](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md) |
| Confirmation tail | Median **+0.203 s**, p90 **+0.324 s**, with **100% slot coverage** against mainnet optimistic confirmation (`n=359`) | [`8d197ba`, same-host timestamp join](docs/reports/2026-07-15-wss-confirmed-lag-smoke.md) |
| Successful bootstrap attempt | **~117.4 GB** snapshot streamed without landing the archive; good peer to replay hand-off in **~53 min** | [cold-bootstrap report](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md) |
| Bank-hash accounting | **62,697 computed = 62,680 reconciled matches + 16 unreconciled + 1 pending**, with zero reconciled mismatches | [62.7k-slot cold soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md) |
| Store recovery | **3.172 s** clean reopen and **3.713 s** reopen after literal `SIGKILL`, with bounded rollback and oracle state restored | [COW/oracle fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) |
| Repair-only recovery | **~103k slots** pulled after primary ingress loss; a **7,858-slot** excursion returned to lag 0 | [resident-ring soak](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) |

Measurement scope: the runs above used mainnet on a Nuremberg 12-vCPU AMD EPYC
host with 31 GiB RAM unless a report says otherwise. Every report pins the exact
build, ingress, epoch, and slot range. The 4.230 slots/s result is a 317-second
live-slot window, not a demonstrated sustained 5 slots/s result. `mismatched=0`
always means among oracle-reconciled slots; coverage is bounded and explicitly
counted ([P0-1](PROGRESS.md#known-broken-p0-register)). Snapshot contents remain
trusted rather than cryptographically verified ([P0-5](PROGRESS.md#known-broken-p0-register)),
and repair does not yet carry block identity or duplicate-version handling
([P0-10](PROGRESS.md#known-broken-p0-register)).

## From wire to state

```text
mainnet snapshot + turbine/Jito shreds
    -> streaming extract + mmap AccountsStore
    -> prefilter -> sigverify -> FEC -> resident shred ring + UDP repair
    -> 52% duplicate-confirmation latch -> solana-svm replay
    -> lattice bank hash -> vote oracle -> controlled-shutdown checkpoint
```

The `AccountsStore` is an immutable append-vec snapshot base plus a bounded
slab/free-list delta. Replay uses one entry-granularity continuous-dataflow
scheduler, and computed bank hashes are cross-checked against hashes carried in
successfully executed vote transactions. Hashes without oracle coverage age out
visibly at the retention bound; they are never silently called verified.

The 52% latch is bm's duplicate-confirmed classification, not Solana's
~2/3-stake `confirmed` commitment. Fully verified gossip votes supplement the
gate, but raw votes harvested from not-yet-executed descendant blocks remain a
catch-up input ([P0-2](PROGRESS.md#known-broken-p0-register)). Decode owns the
only completion sender and main supervises the replay feed, while complete
supervision of every remaining stage is still open under P0-9.

## Milestones

| Date | Landed result | Evidence |
|---|---|---|
| 2026-06-20 | Vote-oracle replay established 8,398 consecutive reconciled bank-hash matches | [parallel-spool soak](docs/reports/2026-06-20-parallel-spool-soak.md) |
| 2026-06-29 | Pure-pipe snapshot extraction went from wiped disk to caught-up replay in ~40 minutes; Jito catch-up later closed a 2,147-slot gap in ~11 minutes and held lag 0 | [streaming-extract report](docs/reports/2026-06-29-streaming-extract-fresh-incremental.md) |
| 2026-07-03 | The mmap snapshot base and bounded slab delta replaced the RocksDB account store; the read cache lifted replay from ~0.8 to ~3.45 slots/s | [bounded-delta report](docs/reports/2026-07-03-jito-cold-start-bounded-delta.md), [throughput design](docs/design/agave-parity-throughput.md) |
| 2026-07-05 | The frontier-anchored resident shred ring survived a 7,858-slot excursion, and UDP repair carried ~103k slots after Jito ingress failed | [ring and repair soak](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) |
| 2026-07-06 | PoH/tick verification overlap and handler-thread commit held mainnet tip through a ~19 h, 170k-slot run | [execute-path soak](docs/reports/2026-07-05-wip-replay-s1-s2-soak.md) |
| 2026-07-09 | The full stack moved to Agave 4.1.1 and held lag 0 through a ~20.5 h, 178k-slot soak | [Agave 4.1.1 soak](docs/reports/2026-07-09-agave-4.1-jito-soak.md) |
| 2026-07-13 | Checksummed COW generations, pending-oracle persistence, clean restart, and literal-`SIGKILL` recovery were validated on the host | [COW/oracle fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) |
| 2026-07-14 | Bootstrap became zero-RPC, verified gossip votes joined the gate, and the selected replay path measured 4.230 slots/s | [zero-RPC soak](docs/reports/2026-07-14-core-norpc-integration-soak.md), [throughput report](docs/reports/2026-07-14-replay-seal-hd8-ab.md) |
| 2026-07-15 | A wiped-disk bootstrap held the tip for ~7 h; the epoch candidate produced byte-identical BM straight-through versus BM clean-restart bank hashes across two synthetic 32-slot boundaries (`N -> N+1 -> restart -> N+2`) — deterministic restart coverage, not an Agave golden test or live boundary match | [cold soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md), [epoch milestone](docs/reports/changelog.md#2026-07-15) |
| 2026-07-22 | `wip-epoch` produced bm's first live exact epoch-boundary hash match at mainnet 1004→1005, repeated it on the full Tower-era feature candidate, then clean-reopened post-boundary and continued exact matching | [live boundary report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md) |
| 2026-07-25 | The epoch code, now integrated in `wip`, exact-reconciled manifest-seeded 1006→1007 on a fresh baseline run; that run then repeated the prior OOM at the exact checkpoint/flush-queue boundary, attributing checkpoint pressure and base-absent delta tombstone retention for `wip-oom` | [checkpoint-pressure OOM report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md) |
| 2026-08-09 | `wip-fast` removed periodic generations and per-slot checkpoint serialization; schema v10 writes one clean-exit checkpoint and forces a fresh network snapshot after any dirty or incompatible start | [current status](PROGRESS.md) |
| 2026-08-12 | Both schema-v10 cold hosts failed terminally: P1 OOMed after a confirmation-gate stall filled the protected shred ring, while D1 failed closed on an undecodable repaired-region slot after Jito/Solana degradation | [combined terminal report](docs/reports/2026-08-12-p1-d1-schema-v10-terminal.md) |

### Next milestones

Current ordering, ownership, and check state live in
[`PROGRESS.md`](PROGRESS.md#backlog-living). The next outcomes are:

- Host-validate the throughput-first schema-v10 cut and its memory envelope, then
  live-validate the remaining clean-restart `N+1 -> N+2`
  generated/restored-stakes boundary.
- Admit only verified or successfully executed votes into fork choice and carry
  block identity through window, completion, fork choice, and repair.
- Restore the snapshot transaction status cache and Agave admission checks.
- Cryptographically verify snapshot state before publishing the store.
- Complete stage supervision, persistence fault injection, and the CI gate.
- Demonstrate sustained 5 slots/s replay on representative mainnet traffic.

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

P1's operating system and deployment inputs are pinned by the repository-root
Nix flake; D1 is the deliberately manual Debian development host. Their topology,
P1 commissioning procedure, D1 operating constraints, identities, Jito
forwarding, and Alloy configuration are documented in
[`docs/development/nixos-hosts.md`](docs/development/nixos-hosts.md). Every host
run records an exact source revision; P1 deployments additionally use the
revision's committed `flake.lock`.

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST must be a real public ip:port (the self-advertised ContactInfo
# needs a gossip addr, else phase 5 errors).
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

`bm` may add one or more Agave-compatible caches with `--snapshot-peer`; each is
qualified exactly like a gossip-discovered RPC source. Bootstrap seeks for up to
30 minutes by default and accepts only a source whose sustained conservative rate
projects the archive transfer within 30 minutes. An active transfer may tolerate
two modestly slow windows but has a 35-minute total elapsed ceiling at the default
policy. The deadline fails rather than falling back to a multi-hour peer. F1's long-running cache daemon is built with
`cargo build -p bm-snap --release` and is operated declaratively through the
fleet flake.

The default `bm` feature set selects jemalloc, matching Agave's production
allocator. That remains the chosen default; historical host runs did not compare
it with the available `--no-default-features` system-allocator control.

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to
mainnet-beta; ledger/snapshot dirs default under `~/.blockmachine`. Flags live in
`bin/bm/src/cli.rs` (grouped **Gossip** / **Snapshot** / **TVU** / **Spool** /
**Observability** in `--help`).

**Reuse is clean-only.** If `<ledger_dir>/extracted/db/` holds a current-schema
clean checkpoint, `bm` resumes it. A dirty, interrupted, mismatched, or incompatible
store forces a fresh network snapshot. `--fresh-snapshot` requests that explicitly.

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
- `bm_replay_executed_frontier` and `bm_replay_oracle_reconciled_frontier`
  separate execution from the highest exact-match slot. The oracle value is not
  a proof of gap-free coverage:
  pending and explicitly aged-out unreconciled hashes can exist below it.

`bm_replay_lag_slots` is measured against `bm_tip_slot`, not the raw shred edge.
The ingest, tip-proxy, fork-choice, and replay gauges update at different cadences,
so values from one asynchronous scrape must not be subtracted as if they were an
aligned sample. The 100 ms CRDS polling and idle-gate cadence removes avoidable
polling and wakeup delay; it does not remove intrinsic validator-vote or 52%
confirmation depth. For aligned latency, use the per-slot log-timestamp method
linked in [Mainnet numbers](#mainnet-numbers), not subtraction of asynchronously
flushed gauges.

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
  mechanisms, operations, and project-specific dependency constraints.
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

`bm` aims to be a **bit-faithful** agave replayer after its explicitly bm-local
chain-selection gate chooses a block. The design requires protocol-touching code
to be a verbatim port of agave (constants, order of operations, byte layout),
cross-referenced to agave `file:line`. The current feed hard-halts on a bank-hash
mismatch, an un-replayable slot, or an SVM panic, and missing real values are hard
errors rather than guessed defaults. Current conformance gaps remain in
[`PROGRESS.md`](PROGRESS.md#known-broken-p0-register), while
[`CLAUDE.md`](CLAUDE.md#fidelity-discipline-non-negotiable) describes the current
requirements, mechanisms, and gaps.
