# BlockMachine — Shred → gRPC pipeline

A Rust prototype that turns Solana shreds into a Yellowstone-compatible gRPC stream. Architecturally it's an in-process geyser plugin: implements the same notifier traits agave's geyser uses, wires them into AccountsDb at construction (before snapshot load), forwards each callback into a tokio broadcast bus that gRPC subscribers consume.

It is **not a validator**: no voting, no turbine retransmit, no RocksDB blockstore, no snapshot production. It downloads a snapshot, listens to shreds via TVU, replays via solana-runtime's `Bank`, and streams updates.

## Build & run

```sh
cargo build
cargo run -- --identity ~/.config/id.json
```

`--identity` defaults to `~/.config/solana/id.json` (a Solana keypair JSON file). Other flags: `--entrypoints`, `--gossip-host`, `--gossip-wait-secs`. See `src/cli.rs`.

## Wincode 0.4 / 0.5 ABI trap — READ THIS BEFORE BUMPING DEPS

`agave-votor-messages 4.0.0-beta.7` derives `wincode 0.4 SchemaRead`. Several solana-* crates switched to wincode 0.5 in newer minor versions, breaking the derive across the gossip dep tree with errors that don't mention wincode. The Cargo.toml comments explain each pin; do not bump without re-running:

```sh
cargo tree -i solana-signature
cargo tree -i solana-hash
cargo tree | grep -E '(bincode|wincode)'
```

If `solana-signature` resolves to 3.4+, `solana-hash` to 4.3+, or two `wincode` versions appear, revert or add a `[patch.crates-io]` override.

Also: the repo currently has a dual-version Solana stack — `solana-runtime 3.1.12` (direct) coexists with `solana-runtime 4.0.0-beta.7` (transitively via `solana-gossip`). M1 should consolidate on one (likely 4.0.0-beta.7 to match the gossip stack). Don't add `solana-ledger 3.1.12` while `solana-ledger 4.0.0-beta.7` is in the tree — that creates type ambiguity.

## Module map

```
src/
  main.rs          tokio::main, wires modules
  cli.rs           CliArgs (clap)
  gossip.rs        Spy: ClusterInfo + GossipService wrapper, peer-wait loop
  snapshot.rs      placeholder; M1 splits into snapshot/{fetch,load}.rs
  workers/         legacy stubs; M1+ deletes and replaces with shred/, replay/, geyser/, grpc/
proto/
  geyser.proto     Yellowstone protobuf — defines the maximum gRPC feature surface
```

After M1+ the `src/` layout will look like the diagram in `docs/architecture.md`. Until each stage lands, the modules below are placeholders.

## Reference docs (outside this repo)

The user maintains exhaustive agave pipeline maps with file:line citations:

- `~/Projects/SolanaValidators/agave/gossip_to_accounts_pipeline.md` — control plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction, BankForks lifecycle, AccountsDb, geyser threading model.
- `~/Projects/SolanaValidators/agave/shred_ingestion_pipeline.md` — data plane: TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair protocol, blockstore_processor.

Read these BEFORE re-implementing any pipeline stage. The plan deliberately points each milestone at specific cited functions to avoid reinventing.

## Plan

The full staged plan (M0–M12) is at `~/.claude/plans/he-intention-of-this-sparkling-puzzle.md`. Stage status lives in `docs/stages.md`.

## "Verify before changing" rules

- Don't bump `solana-hash`, `solana-signature`, `solana-bls-signatures`, `solana-runtime`, `solana-keypair`, `solana-pubkey`, `solana-gossip`, `solana-streamer`, `solana-net-utils`, `agave-votor-messages`, or `agave-bls-cert-verify` without re-auditing the wincode dep tree.
- Don't add a new `solana-*` / `agave-*` crate at a version that introduces a duplicate of any already-resolved version. Check `cargo tree` first.
- Don't write documentation comments that describe what code does — names already do that. Comment WHY only when non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen. Trust internal code; validate at boundaries (CLI, gRPC, network).
- Don't introduce abstractions for hypothetical future requirements. Three similar lines beats a premature trait.
