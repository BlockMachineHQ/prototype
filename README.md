# BlockMachine

**Agave-correct Solana account state on a small machine — fed by shreds, verified by bank hash.**

BlockMachine is an open-source Solana replay client that executes every transaction with the
real Solana SVM and emits account updates that match mainnet bit-for-bit. It is built to plug
directly into [Jito ShredStream](https://docs.jito.wtf/), materialize state at the speed of shred
reception, and run in ~32GB of RAM instead of the hundreds of GB a full validator needs.

No validator. No 1TB box. Just the account-state firehose you actually wanted, on commodity hardware.

---

## Why

Getting complete, correct account state out of Solana today means running a full validator/RPC node
with a Geyser plugin — expensive, heavy, and hard to colocate. Teams already ingesting shreds for
speed still have to stand up that fat node *just* to turn blocks into usable state.

BlockMachine is the missing piece: point your shred stream at it, get Agave-correct account updates
out the other side. Because the box is small, you can run many of them, tightly colocated across the
leader schedule.

## How it works

```
  Shred stream  ──▶  Deshred + reassemble  ──▶  Solana SVM execution  ──▶  Account updates
  (turbine/repair                                      │                    (processed / confirmed)
   today; ShredStream                                  ▼
   is the target)                               Bank hash check
                                               (matches mainnet)
```

- **Executes every transaction.** State is a chained computation — you cannot execute a partial set
  and get the right answer. BlockMachine runs the full slot through `solana-svm`, then emits a
  filtered slice for the programs you care about.
- **Bank-hash verified (the correctness gate, landing next).** Every replayed slot's bank hash gets
  checked against the network; a match is a near-cryptographic guarantee that every account (address,
  data, lamports, owner, executable) is identical to what the validator wrote. Today the substrate
  executes each slot against synthesized per-slot sysvars and runs end-to-end on real mainnet blocks;
  bank-hash computation + verification is the next milestone (see [Status](#status)).
- **Two commitment levels.** `processed` on execution; `confirmed` once the vote lands. Confirmed is
  gated on consensus — BlockMachine adds near-zero overhead on top of the unavoidable vote wait, and
  never emits confirmed before votes exist.
- **Disk-backed state, hot cache in RAM.** Accounts for your configured program set stay resident;
  the cold long tail is served from a sharded RocksDB store. Full-slot execution always happens
  regardless of what's cached, so correctness never depends on the cache.

## Status

> ⚠️ **Early / in active development.** Not production-ready. APIs and config will change.

| Component                     | State                |
| ----------------------------- | -------------------- |
| Snapshot / AppendVec loading  | ✅ Done              |
| Shred ingestion + FEC recovery| 🔬 In testing        |
| Replay + SVM execution        | 🚧 In progress       |
| Bank-hash verification        | 🗺️ Planned           |
| Fork handling / reorg         | 🗺️ Planned           |
| gRPC / output streaming       | 🗺️ Planned           |

Today the prototype downloads a mainnet snapshot into a persistent RocksDB account store, builds the
leader schedule from the snapshot's frozen epoch stakes, ingests shreds over TVU (turbine + UDP
repair, with FEC recovery), and replays completed slots through `solana-svm`. ShredStream as the
front-end, bank-hash verification, and the streaming output are the next steps.

## Hardware

Targets **32GB RAM / 12 vCPU** as the design point. The real driver is the size of the hot account
set you pin in memory — a larger configured program set may want 64GB. Cold accounts live on disk.

> **Soak finding (2026-06-20):** the first end-to-end mainnet run of the parallel-spool bootstrap on
> this design point booted clean and replayed 8398 slots with **zero bank-hash mismatches**, but
> sustained real-time catch-up is currently **account-load / disk-bound** (full-state replay at
> ~0.57 slots/s vs the ~2.5 needed, with a 167GB store on a 31GB box). Numbers, root cause, and fix
> directions: [`docs/reports/2026-06-20-parallel-spool-soak.md`](docs/reports/2026-06-20-parallel-spool-soak.md).

## Who it's for

- **DEX aggregators / RFQ routers** — broad, fresh, correct pool state across many programs without a node.
- **Market makers already on ShredStream** — confirmed account state without running a validator alongside the shred feed.
- **Indexers & data teams** — Agave-correct state at a fraction of the hardware footprint.

Not aimed at wallets/consumer dApps that just want a managed RPC endpoint.

## Building

```bash
git clone https://github.com/BlockMachineHQ/prototype blockmachine
cd blockmachine
cargo build --release
```

Module map, engineering rules, and the run/validate/benchmark playbook live in
[`CLAUDE.md`](CLAUDE.md) and [`docs/`](docs/).

*(Configuration, shred-source setup, and program-filter docs coming as the replay path stabilizes.)*

## License

TBD.

---

*Built by [Aniket Prajapati](https://aniketprajapati.me) — previously founding engineer on
[Lite-RPC](https://github.com/blockworks-foundation/lite-rpc) (Solana Foundation–seeded; lean Rust
infra replacing 256GB validators for TX forwarding).*
