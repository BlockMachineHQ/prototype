# BlockMachine

Rust prototype that turns Solana shreds into a Yellowstone-compatible gRPC stream. SVM-direct: drives `solana-svm` against a custom in-memory account store. No `Bank`, no `AccountsDb`, no RocksDB blockstore, no voting, no turbine retransmit.

Ingress: TVU sockets and/or Jito ShredStream. Replay: `solana-svm` against `state::store::AccountStore`. Egress: Yellowstone gRPC (MS6, in flight).

Hackathon submission closes **2026-05-10**; we target **submit 2026-05-09**, **code freeze 2026-05-07**.

## Docs

- [Architecture](docs/architecture.md) — pipeline stages, shred ingress sources, module map.
- [Stages](docs/stages.md) — MS1–MS8 tracker, gates, current status.
- [Business plan](docs/business-plan.md) — strategy, positioning, decisions (D1, D2, …) and risks (BR1, BR2, …).
- [Benchmarks](docs/benchmarks.md) — methodology and results log. Only defensible source for "what BlockMachine delivers."

## Build

```sh
cargo build
cargo run -- --identity ~/.config/solana/id.json
```

See `src/cli.rs` for flags (`--entrypoints`, `--gossip-host`, `--demo-transfer`, `--query-account`, `--query-program`).

## Dependency pins

The stack is consolidated on `=4.0.0-beta.7` solana-* / agave-* crates. Do **not** bump `solana-hash`, `solana-signature`, `solana-bls-signatures`, `solana-runtime`, `solana-svm`, `solana-keypair`, `solana-pubkey`, `solana-gossip`, `solana-streamer`, `solana-net-utils`, `agave-votor-messages`, or `agave-bls-cert-verify` without re-auditing the wincode 0.4/0.5 dep tree. See `CLAUDE.md` for the full trap writeup.
