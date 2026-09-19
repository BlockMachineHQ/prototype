# BlockMachine: `bm`

> **4.23 slots/s measured mainnet replay on 12 vCPU. One Rust process streams a
> snapshot, ingests live shreds, repairs gaps, and drives `solana-svm` without
> JSON-RPC.**

`bm` turns a Solana snapshot and a live shred stream into retained exact-parent
SVM replay and rooted persistent account state. It uses an mmap'd
account store instead of a RocksDB account database, has no tokio hot path, and
stops on a reconciled bank-hash mismatch rather than continuing past divergence.

This is a substrate prototype, **not a validator**: no voting, turbine
retransmit, shred blockstore, or snapshot production. Opt-in RPC and streaming
plugins serve commitment-pinned banks and bounded subscriptions.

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
| Historical schema-v8 recovery | **3.172 s** clean reopen and **3.713 s** reopen after literal `SIGKILL`, with bounded rollback and oracle state restored; this recovery mode was retired and is not a schema-v10 capability | [COW/oracle fault smoke](docs/reports/2026-07-13-phase2-cow-oracle-smoke.md) |
| Repair-only recovery | **~103k slots** pulled after primary ingress loss; a **7,858-slot** excursion returned to lag 0 | [resident-ring soak](docs/reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md) |

Measurement scope: the runs above used mainnet on a Nuremberg 12-vCPU AMD EPYC
host with 31 GiB RAM unless a report says otherwise. Every report pins the exact
build, ingress, epoch, and slot range. The 4.230 slots/s result is a 317-second
live-slot window, not a demonstrated sustained 5 slots/s result. `mismatched=0`
always means among oracle-reconciled slots; coverage is bounded and explicitly
counted ([P0-1](STATUS.md#known-problems)). Supported snapshot inputs now undergo
identity/account-image verification; remaining restrictions and acceptance gaps
belong to [P0-5](STATUS.md#known-problems). Block identity, duplicate handling and
retention still require acceptance evidence ([P0-10](STATUS.md#known-problems)).

## From wire to state

```text
mainnet snapshot + live shreds (F1 ingress)
    -> streaming extract + mmap AccountsStore
    -> prefilter -> sigverify -> FEC -> resident shred ring + UDP repair
    -> complete payload -> retained exact-parent solana-svm replay + bank hash
    -> HSF/Tower selection over retained frozen banks
    -> selected-root ancestry -> rooted-only durability + account updates
    -> rooted-lineage vote oracle -> controlled-shutdown checkpoint
```

The `AccountsStore` is an immutable append-vec snapshot base plus a bounded
slab/free-list delta. Replay uses pinned native transaction-scheduling logic
against exact retained parent state; orchestration alignment is the
[active operation](docs/design/agave-replay-alignment.md), not completed parity.
Frozen banks and their account deltas remain in RAM until selected-root ancestry
authorizes durability; a freeze
alone is neither a processed-bank selection nor a durable commit. RPC and stream
unary queries pin one immutable bank for the requested commitment, including its
account state and context. Account subscriptions publish rooted net slot deltas,
not per-transaction updates.

HSF subtree weights use replay-observed landed votes; verified gossip supplies
confirmation and switch-proof evidence, not subtree replay permission. There is
no 52% subtree latch or raw-descendant vote harvest ahead of execution. The
`confirmed` notification uses exact `(slot, bank hash)` >2/3 epoch-stake evidence;
the served confirmed bank remains slot-selected, so the attested hash and actual
bank pin are distinct observations.

The vote oracle accounts only for the rooted selected lineage, including its
trusted bootstrap seed. It cross-checks computed hashes against exact-hash
**>52% epoch-stake** attestations carried by successfully executed votes in
rooted banks. This verification threshold remains separate from both the removed
subtree latch and Solana's `confirmed` commitment. Hashes without oracle coverage
age out visibly at the retention bound; they are never silently called verified.

The operator-approved cutover is an architecture change, not independent-reference
parity (S6) or sustained post-cutover acceptance (S8). Decode owns the only
completion sender and main supervises replay; remaining correctness, supervision
and acceptance gaps are tracked in [`STATUS.md`](STATUS.md).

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
| 2026-07-15 | A wiped-disk bootstrap held the tip for ~7 h; the epoch candidate produced byte-identical BM straight-through versus BM clean-restart bank hashes across two synthetic 32-slot boundaries (`N -> N+1 -> restart -> N+2`) — deterministic restart coverage, not an Agave golden test or live boundary match | [cold soak](docs/reports/2026-07-15-cold-fresh-download-8h-soak.md), [epoch milestone](CHANGELOG.md#2026-07-15) |
| 2026-07-22 | `wip-epoch` produced bm's first live exact epoch-boundary hash match at mainnet 1004→1005, repeated it on the full Tower-era feature candidate, then clean-reopened post-boundary and continued exact matching | [live boundary report](docs/reports/2026-07-22-wip-epoch-live-boundary-match.md) |
| 2026-07-25 | The epoch code, now integrated in `wip`, exact-reconciled manifest-seeded 1006→1007 on a fresh baseline run; that run then repeated the prior OOM at the exact checkpoint/flush-queue boundary, attributing checkpoint pressure and base-absent delta tombstone retention for `wip-oom` | [checkpoint-pressure OOM report](docs/reports/2026-07-25-epoch34-fresh-checkpoint-pressure-oom.md) |
| 2026-08-16 | `v0.1` reconstructs the complete epoch line, schema-v9 tombstone/modification-slot fixes, and schema-v10 clean-shutdown persistence without the intervening experiments | [current status](STATUS.md) |

### Next milestones

Current targets, blockers, known problems, and acceptance state live only in
[`STATUS.md`](STATUS.md). The [Agave replay-alignment operation](docs/design/agave-replay-alignment.md)
defines the native-sharing method and integration contracts. BM optimizes shreds,
storage and fanout; divergent replay behavior is a defect. Account-layer
optimization follows replay alignment, baseline measurement and explicit design
approval. Roadmap entries and unchecked gates are not instructions
to operate a remote host outside the standing rules in `CLAUDE.md`.

## Status and branches

[`STATUS.md`](STATUS.md) is the single owner of current branch heads, runtime
acceptance, targets, blockers, and known-problem dispositions. Do not
infer current runtime state from this stable README. Agent authority, source
routing, and remote-machine rules are described in
[`CLAUDE.md`](CLAUDE.md).

Capability history and host evidence live in
[`docs/reports/`](docs/reports/), indexed by [`CHANGELOG.md`](CHANGELOG.md). Use
the source map in [`CLAUDE.md`](CLAUDE.md) to find current mechanisms,
`STATUS.md` for current gaps, and the
[implementation audit](docs/reports/2026-07-13-full-implementation-audit.md) for
the historical baseline definitions.

## Local build

CLI flags, environment variables, and defaults are defined by
[`bin/bm/src/cli.rs`](bin/bm/src/cli.rs) and rendered by `bm --help`; do not use
this README as their source of truth. A local Cargo build remains useful for
development. Running bm can download and extract a large snapshot and contact
mainnet; inspect `bm --help` and obtain any required network/host authorization
before doing so.

```sh
cargo build --locked --offline
```

**Reuse is clean-only.** If `<ledger_dir>/extracted/db/` holds a current-schema
clean checkpoint, `bm` resumes it. A dirty, interrupted, mismatched, or incompatible
store fails closed with a fresh-snapshot requirement; it is not replaced
automatically. The operator must explicitly authorize and select the fresh path.

For graceful shutdown and the timed Ctrl+C confirmation, see
[stop inputs](docs/development/hosts.md#stop-inputs).

Remote-host work is separate from local development. Read the
[`host safety guide`](docs/development/hosts.md),
[`P1 summary`](docs/machines/bm-eu-p1.md), and
[`A1 summary`](docs/machines/bm-eu-a1.md) first. P1 is the test/diagnostic host;
A1 is the soak host. The exact standing scope and exclusions live in the
[remote-machine rules](CLAUDE.md#remote-development-machines).

## Observability

Metric names and HELP semantics are defined in `bin/bm/src/metrics.rs` and the
`lib/*/src/metrics.rs` modules; calculations belong to their emitters. Dashboard
queries are consumers, not metric definitions.

The important interpretation boundary is stable: ingest edge, gossip-vote tip,
fork-choice state, execution frontier, and highest oracle match are different
measurements. The highest exact oracle match is not contiguous verified coverage,
and asynchronously sampled gauges are not an aligned latency measurement.

## Workspace layout

```
bin/bm/             single substrate binary (five lifecycle phases; concurrent bootstrap lanes)
lib/gossip/         ClusterInfo + GossipService wrapper
lib/snapshot/       discover / fetch / unpack a snapshot into the store base
lib/store/          mmap AccountsStore: snapshot append-vec base + bounded slab/free-list delta
lib/shred/          TVU substrate + FEC + repair + frontier-anchored resident shred ring
lib/replay/         solana-svm replay, bank hash, fees, sysvars, vote oracle
lib/metrics/        Prometheus recorder + std-only HTTP responder
lib/bridge/         commitment-aware view and subscription handoff
fanout/rpc/         JSON-RPC serving plugin
fanout/stream/      Yellowstone-compatible gRPC serving plugin
```

The workspace also contains `lib/bridge` plus the `fanout/rpc` and
`fanout/stream` serving plugins. Their current capability and commitment
deviations live in `STATUS.md`; archived serving plans are not authority.

The retired snapshot-free `shred-probe` / `fork-probe` diagnostics and
`lib/rpc` were deleted on the zero-RPC line; their design and reception evidence
are summarized in [`docs/archive/reception-probe.md`](docs/archive/reception-probe.md).

See [`CLAUDE.md`](CLAUDE.md) for the code source map and agent policy.

## Documentation

- [`STATUS.md`](STATUS.md) — **the single owner of current state**: targets,
  urgent blockers, known problems, and milestone gates. Start here for status.
- [`CHANGELOG.md`](CHANGELOG.md) — newest-first history of landed changes and
  validation events.
- [`CLAUDE.md`](CLAUDE.md) — agent policy, remote-machine rules, and the
  code/config source map.
- [`docs/development/hosts.md`](docs/development/hosts.md) — P1/A1 safety and
  standing procedure; machine facts live in
  [`docs/machines/`](docs/machines/).
- [`docs/reports/2026-07-13-full-implementation-audit.md`](docs/reports/2026-07-13-full-implementation-audit.md)
  — the authoritative **baseline** gap register: 10 original confirmed P0
  findings, subsystem inventories, and the doc-truth ledger. Current dispositions
  and the living problem register are owned by [`STATUS.md`](STATUS.md).
- `docs/archive/` — summaries of superseded plans removed from active context;
  full historical bodies remain in Git history.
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

`bm` aims to be a **bit-faithful** Agave replayer using retained exact-parent
execution and HSF/Tower bank selection. The design requires protocol-touching code
to be a verbatim port of agave (constants, order of operations, byte layout),
cross-referenced to agave `file:line`. The current feed hard-halts on a bank-hash
mismatch or a shared execution/storage invariant failure. Invalid candidate banks
are rejected without granting them durable state; missing required real values
are hard errors rather than guessed defaults. Current conformance gaps remain in
[`STATUS.md`](STATUS.md#known-problems), while
[`CLAUDE.md`](CLAUDE.md#mvp-discipline) defines the agent's fidelity and scope
discipline. Current mechanisms come from code.
