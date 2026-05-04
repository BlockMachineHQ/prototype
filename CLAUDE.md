# BlockMachine — Shred → gRPC pipeline

A Rust prototype that turns Solana shreds into a Yellowstone-compatible gRPC stream.

**Architecture as of 2026-04-28 — D9 in `docs/business-plan.md` / MS1–MS8 in `docs/stages.md`:** SVM-direct. We drive `solana-svm` directly against a custom in-memory account store (`src/state/`) — no `solana-runtime::Bank`, no `AccountsDb`. Snapshot is parsed by walking append-vec files via `solana-accounts-db::accounts_file::AccountsFile` (gated on `dev-context-only-utils`); each stored account is upserted into `state::store::AccountStore` (`RwLock<HashMap<Pubkey, AccountEntry>>`). Replay drives `TransactionBatchProcessor` from `src/replay/driver.rs` against a `StoreCallback`; on successful tx commit, account writes go through `bus.send(Update::Account(...))` from the same code path that mutates the store. There is no `AccountsUpdateNotifierInterface` impl — the legacy notifier shim was removed post-MS4. MS4 gate is met against an in-memory demo (`--demo-transfer`); the on-snapshot, MS5 live-mainnet, and MS6 `grpcurl`-against-live gates wait for a Linux box. **MS6 code is fully landed** — Yellowstone-compatible gRPC server in `src/grpc/` over `tonic 0.9.2` + `prost 0.11.9` (versions matched to what `solana-ledger` / `solana-storage-bigtable` already pull in to avoid dep duplication). Next code milestone is MS7 (correctness sanity) which is gate-only — there is no MS7 code to land beyond a small comparison harness driven from a Linux box.

**GTM as of 2026-05-02 — D10 in `docs/business-plan.md`:** stealth, no Colosseum hackathon submission. The plan is benchmark-validated MVP first (Tier 1 B1–B4 in `docs/benchmarks.md`), then partner-led GTM with named targets (Wintermute as a market-maker design partner aligned with ICP1; Alliance DAO + IslandDAO as accelerator/raise paths post-traction). Tracker: `docs/stages.md`. Strategy: `docs/business-plan.md`.

It is **not a validator**: no voting, no turbine retransmit, no RocksDB blockstore, no snapshot production. It downloads a snapshot, listens to shreds (TVU and/or Jito ShredStream — see `docs/architecture.md` "Shred ingress sources"), replays via `solana-svm`, and streams updates.

**Strategic positioning lives in `docs/business-plan.md`** — read it before making business decisions, pricing claims, ICP-targeting, or anything customer-facing. Engineering decisions that have business implications (positioning, pricing, ICP) reference Decision IDs from that file (D1, D2, ...) and Risks (BR1, BR2, ...). The file has a self-improvement protocol; follow it.

**Benchmark plan and results log: `docs/benchmarks.md`** — the only defensible source for "what does BlockMachine deliver." Vendor self-published numbers do not appear in customer materials.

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

Stack-version status: **consolidated on `=4.0.0-beta.7` as of 2026-04-28** (Spike #4 done). Don't reintroduce 3.1.12 crates; the dual-stack mess described in earlier commits is resolved.

## Module map (current as of MS6 code-complete / 2026-04-28)

```
src/
  main.rs                       sync entry; wires gossip → snapshot → store →
                                  shred substrate → SVM-feed. tokio is scoped
                                  to the bus + future grpc/ subsystem; the
                                  pipeline is thread-based.
  cli.rs                        CliArgs (clap)
  gossip.rs                     Spy: ClusterInfo + GossipService wrapper, peer-wait loop
  query.rs                      --query-account / --query-program against AccountStore
  snapshot/
    fetch.rs                    pick_snapshot_peers + fetch_full/incremental_snapshot (HTTP)
  shred/
    socket.rs                   bind_tvu (multi UDP), advertise via ClusterInfo::set_tvu_socket
    receiver.rs                 solana_streamer::receiver per socket -> EvictingSender<PacketBatch>
    prefilter.rs                ShredFetchStage::modify_packets port (should_discard_shred)
    sigverify.rs                MS5 stage: rayon pool of 4, 64k-entry LRU,
                                  SharedSlotPubkeys handle. Calls
                                  solana_ledger::sigverify_shreds::verify_shreds
                                  per batch; failures get Meta::set_discard.
    decode.rs                   MS5 stage: parses verified packets to Shred,
                                  buffers per (slot, fec_set_index) up to
                                  MAX_BUFFERED_SETS=4096, runs shred::recover +
                                  Shredder::deshred + bincode-decodes Vec<Entry>
                                  on data-complete; emits DecodedFecSet
                                  downstream (bounded 8192).
  geyser/
    bus.rs                      UpdateBus (tokio::broadcast<Update>).
                                  Update = Account | Slot | EndOfSnapshotRestore;
                                  Slot is emitted by replay::feed at slot
                                  boundaries (status=Processed for v0).
  grpc/                         MS6: Yellowstone-compatible gRPC server.
    pb.rs                       tonic::include_proto! for `geyser` and
                                  `solana.storage.confirmed_block`. Layout
                                  matters: prost-build cross-package refs go
                                  through super::, so the storage module must
                                  live at pb::solana::storage::confirmed_block.
    server.rs                   GeyserService impl. Subscribe streams account
                                  + slot updates with by-pubkey/by-owner
                                  filtering and `nonempty_txn_signature`.
                                  Other RPCs: Ping, GetVersion, GetSlot,
                                  SubscribeReplayInfo. Tx/block streams,
                                  GetLatestBlockhash, IsBlockhashValid,
                                  GetBlockHeight, SubscribeDeshred return
                                  Unimplemented (deferred to MS6.next).
    mod.rs                      grpc::serve(addr, bus, driver, snapshot_slot)
                                  spawns a dedicated `solBlockMGrpc` thread
                                  that builds its own multi-thread tokio
                                  runtime and runs tonic's `Server`. Graceful
                                  shutdown via AtomicBool + serve_with_shutdown.
  state/                        SVM-direct in-memory state (D9 / MS2+MS3).
    store.rs                    AccountStore (RwLock<HashMap<Pubkey, AccountEntry>>).
    snapshot_loader.rs          extract .tar.zst -> walk accounts/<slot>.<id> -> upsert.
    sysvars.rs                  Typed sysvar accessors. Currently read_clock +
                                  read_epoch_schedule. Add Rent/SlotHashes/
                                  StakeHistory in MS4–MS5 on demand.
    leader_schedule.rs          Spike #12 resolution: build a vote-keyed
                                  LeaderSchedule directly from store contents.
                                  Walks Stake11... accounts, parses StakeStateV2,
                                  aggregates effective stake per voter (warmup/
                                  cooldown approximated — see module docs),
                                  pairs with Vote111... accounts via
                                  VoteAccount::try_from. Drives MS5 sigverify.
  replay/                       SVM driver (D9 / MS4) + SVM-feed (MS5).
    callback.rs                 StoreCallback: TransactionProcessingCallback over AccountStore.
    driver.rs                   ReplayDriver: builds TransactionBatchProcessor, registers
                                  every BUILTINS entry, exposes execute(txs, blockhash). On
                                  successful tx commit, writes accounts back to store and
                                  emits one Update::Account per writable account on the bus.
                                  SingleForkGraph returns BlockRelation::Unknown — single-fork
                                  v0; no fork-aware program-cache promotion.
    alt.rs                      MS5: StoreAddressLoader implements
                                  solana_message::AddressLoader against the
                                  AccountStore. v0 simplifications: doesn't
                                  honor table deactivation (no SlotHashes
                                  lookup), doesn't validate ALT account owner.
    feed.rs                     MS5: solBlockMSvmFeed thread. Consumes
                                  DecodedFecSet, drops vote txs, sanitizes via
                                  StoreAddressLoader, calls ReplayDriver::execute
                                  per FEC set (NOT per slot — within-slot order
                                  is best-effort).
    demo.rs                     Synthetic system transfer that exercises the full path
                                  without a snapshot. Reachable via --demo-transfer.
proto/
  geyser.proto                  Yellowstone protobuf — gRPC surface served by src/grpc/.
  solana-storage.proto          Real solana.storage.ConfirmedBlock schema
                                  vendored from agave's
                                  storage-proto/proto/confirmed_block.proto.
                                  Imported by geyser.proto; v0 doesn't emit
                                  the tx/block variants but the types still
                                  need to compile.
build.rs                        tonic-build 0.9.2 → prost 0.11.9 codegen.
                                  Versions match what solana-ledger /
                                  solana-storage-bigtable already pull in
                                  transitively, avoiding a tonic/prost
                                  duplicate in the dep tree.
```

Modules to be added post-MS6: gate-time correctness harness (MS7) and demo
recording (MS8). No further code modules are expected — MS7 is a comparison
script, MS8 is README/demo work.

## Reference docs (outside this repo)

The user maintains exhaustive agave pipeline maps with file:line citations:

- `~/Projects/SolanaValidators/agave/gossip_to_accounts_pipeline.md` — control plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction, BankForks lifecycle, AccountsDb, geyser threading model.
- `~/Projects/SolanaValidators/agave/shred_ingestion_pipeline.md` — data plane: TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair protocol, blockstore_processor.

Read these BEFORE re-implementing any pipeline stage. The plan deliberately points each milestone at specific cited functions to avoid reinventing.

## Plan

The full staged plan (M0–M12, plus M3.5 source-agnostic shred receiver) is at `~/.claude/plans/he-intention-of-this-sparkling-puzzle.md`. Stage status lives in `docs/stages.md`. Strategy/positioning/decisions in `docs/business-plan.md`. Benchmark methodology and results in `docs/benchmarks.md`.

## "Verify before changing" rules

- Don't bump `solana-hash`, `solana-signature`, `solana-bls-signatures`, `solana-runtime`, `solana-svm`, `solana-keypair`, `solana-pubkey`, `solana-gossip`, `solana-streamer`, `solana-net-utils`, `agave-votor-messages`, or `agave-bls-cert-verify` without re-auditing the wincode dep tree.
- Don't bump `tonic` / `prost` / `tonic-build` / `prost-types` past `0.9.2` / `0.11.9`. The pin matches what `solana-ledger` + `solana-storage-bigtable` already resolve to transitively. tonic 0.10+ uses prost 0.12+, which would fork the dep tree (two prost majors compiled simultaneously) without buying anything we need at the wire-protocol layer (Yellowstone clients are wire-compatible regardless of tonic version on the server side).
- Don't add a new `solana-*` / `agave-*` crate at a version that introduces a duplicate of any already-resolved version. Check `cargo tree` first.
- Don't add `litesvm` — its 0.11 release pulls a full 3.1.14 stack (agave-feature-set, solana-program-runtime, solana-svm-* family, solana-bpf-loader-program, etc.) that reintroduces the dual stack Spike #4 resolved. Drive `solana-svm` directly instead. See D9.
- Don't write documentation comments that describe what code does — names already do that. Comment WHY only when non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen. Trust internal code; validate at boundaries (CLI, gRPC, network).
- Don't introduce abstractions for hypothetical future requirements. Three similar lines beats a premature trait.
