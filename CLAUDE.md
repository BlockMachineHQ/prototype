# BlockMachine — snap + desh prototype

A Rust workspace prototype that downloads a Solana snapshot, serves account state over a hand-rolled TCP wire protocol, and runs a TVU shred ingest pipeline (gossip → receive → prefilter → sigverify → FEC decode → entries).

Two processes today:

- **`bm-snap`** — joins gossip, downloads + extracts a snapshot, builds an mmap-backed `Pubkey → AccountSharedData` table over the append-vec files, and serves it over TCP.
- **`bm-desh`** — joins gossip, fetches sysvars + stake/vote accounts from a running `bm-snap` over the snapshot wire protocol, builds a leader schedule, advertises a TVU socket, and runs the verified shred → FEC → entries substrate. Replay is out of scope for this binary.

This is **not a validator**: no voting, no turbine retransmit, no RocksDB blockstore, no snapshot production. It's also not currently a streamer: the gRPC server (Yellowstone-compatible, previously in `bin/grpc/`) was removed during the workspace split. The proto types still compile via `lib/wire` because the eventual gRPC binary will reuse them, but no binary serves them today.

`lib/replay` (SVM-direct execution against an in-memory account store) is paused — see "Status of `bm-replay`" below.

## Build & run

```sh
cargo build

# terminal 1: download + extract + serve a mainnet snapshot
cargo run -p bm-snap -- --server-bind 0.0.0.0:9001

# terminal 2: ingest shreds against that snapshot's leader schedule
cargo run -p bm-desh -- --snapshot-server 127.0.0.1:9001
```

Both binaries default `--identity` to `~/.config/solana/id.json` and `--entrypoints` to mainnet-beta. See `bin/snap/src/cli.rs` and `bin/desh/src/cli.rs` for the rest of the flags (snapshot tuning, port range, socket count, recv buffer, peer-discovery target/timeout, `--re-use` to skip download + extraction).

## Workspace layout

```
bin/
  snap/                 Snapshot extractor + TCP server.
    src/main.rs           gossip-join → discover → fetch → unpack → SnapshotServer::run
                          --re-use skips gossip/download/extract and reloads from
                          <ledger_dir>/extracted via bm_snapshot::reload.
    src/cli.rs            CliArgs (clap). Defaults: ~/.blockmachine/snapshots,
                          ~/.blockmachine/ledger, 0.0.0.0:9001 server bind.
  desh/                 TVU shred-ingest smoke binary.
    src/main.rs           gossip-join → SnapshotClient.get_info → get_accounts(sysvars)
                          → scan_by_owner(stake) → scan_by_owner(vote) → leaders::build
                          → slot_pubkeys_for_range → bm_shred::spawn → spawn_drain.
                          Fails fast if any step can't deliver (verified TVU ingest with
                          an empty SlotPubkeys map silently discards every shred).
    src/cli.rs            CliArgs. Defaults: 127.0.0.1:9001 snapshot server,
                          8000-10000 TVU port range, 8 sockets.
    src/leaders.rs        Mirrors the paused bm-replay leader_schedule logic but
                          reads from Vec<(Pubkey, AccountSharedData)> pulled over
                          the wire instead of a live AccountStore. Same v0
                          warmup/cooldown approximation.

lib/
  gossip/               Thin wrapper around solana_gossip ClusterInfo + GossipService.
                          GossipTable::connect / wait_for_peers / shutdown / print_peers.
                          Deref<Target = Arc<ClusterInfo>>; binaries pass &GossipTable
                          where they used to pass &ClusterInfo.

  snapshot/             Server-side snapshot stack.
    src/discover.rs       Walks gossip-discovered RPC peers, parallel HEAD probes
                          for /snapshot.tar.bz2, parses the redirect filename for
                          (slot, hash). DISCOVERY_PARALLELISM=16 fixed pool.
    src/fetch.rs          Single-source HTTP download. Throughput-probe each peer
                          for ~3s, drop below the floor, sort by kbps, stream from
                          the fastest. On failure: truncate + restart at byte 0
                          against the next peer (RPC peers don't honour Range,
                          and same-path peers serve different files, so resume
                          would silently corrupt). Pure-blocking ureq — no tokio.
    src/unpack.rs         2-thread tar/zstd extraction: producer drives
                          decompression + parse, writer applies to disk over a
                          bounded(8) crossbeam channel with 4 MiB chunks.
                          Bounds buffered RAM at ~32 MiB regardless of individual
                          file size. find_bank_slot walks snapshots/<slot>/.
    src/table.rs          mmap-backed Pubkey → (file_id, offset) index over
                          accounts/<slot>.<id> append-vecs (parsed via
                          solana-accounts-db AppendVec, dev-context-only-utils).
                          Owns the mmaps for the lifetime of the process.
                          scan_by_owner walks the index linearly (mainnet ~500M
                          accounts is multi-second; OK for stake+vote bootstrap).
    src/server.rs         Blocking TCP accept loop. Thread per connection.
                          Three request kinds (GetInfo / GetAccounts / ScanByOwner),
                          one per connection. Wire format defined in bm_wire::snapshot.
    src/lib.rs            discover / fetch / unpack / reload entry points.

  wire/                 Wire-boundary crate. NO tokio anywhere.
    proto/geyser.proto    Yellowstone protobuf (vendored).
    proto/solana-storage.proto  ConfirmedBlock schema imported by geyser.proto.
    build.rs              tonic-build → prost compiles both protos into one OUT_DIR.
                          build_server = false, build_client = false — types only.
    src/lib.rs            pb::geyser + pb::solana::storage::confirmed_block via
                          tonic::include_proto! (prost emits one Rust module per
                          protobuf package nesting level, so the storage module
                          must live at pb::solana::storage::confirmed_block).
    src/snapshot.rs       Hand-rolled length-delimited protobuf-free TCP protocol
                          for the snap account-fetch service. RequestKind enum,
                          read_*/write_* helpers, blocking SnapshotClient over
                          plain TcpStream. Module doc has the byte-level layout.
                          Solana-pubkey is the only Solana type that crosses the
                          boundary; everything else is plain ints/bytes/Vec<u8>,
                          which keeps bin/desh off solana-account /
                          solana-accounts-db entirely.

  shred/                TVU substrate. Public API: bm_shred::spawn returns a
                          (ShredStage, Receiver<DecodedFecSet>); spawn_drain runs
                          a placeholder consumer that logs aggregate stats every 10s.
    src/socket.rs         bind_tvu: multi-bind UDP via solana_net_utils
                          multi_bind_in_range_with_config (SO_REUSEPORT one socket
                          per receiver thread). Advertises the bound port via
                          ClusterInfo::set_tvu_socket. Note: beta.7 ContactInfo
                          has no set_tvu_forwards — leaders broadcast directly to
                          TVU; tvu-forwards is for retransmit relayers we don't run.
    src/receiver.rs       solana_streamer::receiver per socket → EvictingSender
                          → crossbeam Receiver<PacketBatch>. SHRED_FETCH_CHANNEL_SIZE=64k,
                          1ms turbine coalesce, pinned packet memory.
    src/prefilter.rs      Port of agave's ShredFetchStage::modify_packets. Per
                          packet: should_discard_shred → Meta::set_discard. Per-
                          packet marking (not whole-batch drop) so good shreds in
                          the same recvmmsg burst keep flowing. ShredFilterState
                          is a clone-able handle with set_root / set_max_slot.
    src/sigverify.rs      Rayon pool of 4, 64k-entry LRU cache (lazy_lru), shared
                          SlotPubkeys map (Arc<RwLock<...>>) so a future epoch
                          refresher can swap it without restarting. Calls
                          solana_ledger::sigverify_shreds::verify_shreds per batch;
                          failures get Meta::set_discard. Empty SlotPubkeys map →
                          mark all discard and forward (so the next stage still
                          sees throughput metrics). SharedSlotPubkeys is the
                          handle bin/desh populates after building the leader
                          schedule.
    src/decode.rs         Parses verified packets to Shred, buffers per
                          (slot, fec_set_index) up to MAX_BUFFERED_SETS=4096 (~150
                          MiB worst case), runs solana_ledger::shred::recover +
                          Shredder::deshred + bincode-decodes Vec<Entry> on
                          data-complete, emits one DecodedFecSet downstream
                          (bounded 8192). Per-FEC-set, NOT per-slot — within-slot
                          ordering is the consumer's problem.
    src/lib.rs            spawn wires the four stages and returns the stage handle
                          + a decoded receiver. ShredStage::join + attach_thread
                          let the binary fold a custom drain into the join set.

  replay/               PAUSED. SVM-direct execution against an in-memory store.
                          See "Status of bm-replay" below.
    src/lib.rs            Declares alt / callback / driver / feed.
    src/alt.rs            StoreAddressLoader (impl AddressLoader against
                          AccountStore). v0 simplifications documented in module.
    src/callback.rs       StoreCallback (impl TransactionProcessingCallback).
    src/driver.rs         ReplayDriver: TransactionBatchProcessor configured with
                          the v4 syscall surface and BUILTINS, executes batches,
                          commits writable accounts back to the store + bus.
                          SingleForkGraph returns BlockRelation::Unknown.
    src/feed.rs           solBlockMSvmFeed thread: DecodedFecSet → sanitize (drops
                          vote txs, resolves ALTs via StoreAddressLoader) →
                          ReplayDriver::execute. Per-FEC-set batching.
    src/store.rs          AccountStore (RwLock<HashMap<Pubkey, AccountEntry>>).
                          Present on disk but NOT declared in lib.rs.
    src/sysvars.rs        read_clock / read_epoch_schedule. Same — not declared.
    src/leader_schedule.rs  build_leader_schedule + slot_pubkeys_for_range over
                          a live AccountStore. Same — not declared. The bin/desh
                          leaders.rs is the currently-shipping equivalent that
                          reads from the wire instead.
```

## Two-process flow

`bm-snap`:

1. Joins gossip via `bm_gossip::GossipTable::connect`, waits for the CRDS table to populate (`peer_discovery_target` peers or `peer_discovery_timeout`).
2. `bm_snapshot::discover` parallel-probes RPC peers for the consensus `(slot, hash)` snapshot.
3. `gossip_table.shutdown()` BEFORE the long download — the gossip subsystem leaks ~140 MB/min of process RSS on mainnet. CRDS itself is bounded (`CRDS_UNIQUE_PUBKEY_CAPACITY = 8192`, `MAX_CRDS_OBJECT_SIZE = 928` → ~7.6MB ceiling), so the growth is somewhere in the inbound packet channel / sigverify / push-broadcast path; cause not pinpointed but the leak is real. Binaries that don't need shred ingest should release it before downloading 50+ GB.
4. `bm_snapshot::fetch` — throughput probe + single-source HTTP download with watchdog.
5. `bm_snapshot::unpack` — 2-thread tar/zstd extraction, then walk `accounts/<slot>.<id>` and build the mmap-backed `SnapshotTable`.
6. `bm_snapshot::SnapshotServer::bind` + `run` — accept loop, thread per connection.

`bm-desh`:

1. Joins gossip, waits for peers.
2. `SnapshotClient::get_info` → bank slot + total account count.
3. `SnapshotClient::get_accounts([CLOCK_ID, EPOCH_SCHEDULE_ID])` → bincode-deserialize `Clock` + `EpochSchedule`.
4. `SnapshotClient::scan_by_owner(stake::id())` then `scan_by_owner(vote::id())` → materialize into `Vec<(Pubkey, AccountSharedData)>`.
5. `leaders::build` → vote-keyed `LeaderSchedule` (warmup/cooldown approximated).
6. `leaders::slot_pubkeys_for_range` for `[bank_slot, bank_slot + slots_per_epoch)` → `SlotPubkeys` map. Empty map → fail fast.
7. `bm_shred::spawn` — bind/advertise TVU sockets, start receiver/prefilter/sigverify/decode.
8. `slot_pubkeys.replace(...)` immediately so sigverify never sees an empty map; `filter.set_root(bank_slot)` + `filter.set_max_slot(bank_slot + 1024)` to drop ancient repair-loop shreds.
9. `bm_shred::spawn_drain` consumes the `DecodedFecSet` channel and logs aggregate stats every 10s.
10. Block on a ctrl-c channel (24h watchdog), then flip the exit flag and join.

## Wire protocol

`lib/wire/src/snapshot.rs` is the single source of truth for the snap↔desh wire format. One request per connection, all integers little-endian, no magic / no version handshake / no length-prefix framing — internal service between cooperating BlockMachine binaries. Three request kinds (`GetInfo`, `GetAccounts`, `ScanByOwner`); the module doc-comment has the byte-level layout.

The reason this is hand-rolled instead of gRPC: the substrate downstream of this client (gossip, shred ingest, future replay) is deliberately thread-based. Introducing tokio at the snapshot boundary would either force the whole binary into an async runtime or push us into the "tokio in one corner of an otherwise threaded process" trap that `solana-net-utils`' sync helpers panic on. Strict invariant: NO tokio anywhere in `lib/wire`.

## Status of `bm-replay`

Paused. Source files (`alt.rs`, `callback.rs`, `driver.rs`, `feed.rs`) reference `crate::state::AccountStore` and `crate::geyser::{Update, UpdateBus, AccountUpdate, SlotUpdate}` paths that no longer resolve — those modules were extracted during the workspace split (`bin/grpc` removed, `geyser` mod deleted along with it) and not yet re-homed. `store.rs`, `sysvars.rs`, and `leader_schedule.rs` are present on disk but not declared in `lib.rs`.

No binary depends on `bm-replay` today, so workspace builds against `bin/snap` / `bin/desh` aren't impacted, but `cargo build -p bm-replay` will fail. Re-wiring is the next code task before any SVM-driven binary can ship; the shape that needs to land is `lib/state` (or a re-declared `state` module inside `bm-replay`) and either a `bm-bus` crate or an in-tree update bus. The `bin/desh/src/leaders.rs` module is the currently-shipping equivalent of `bm-replay`'s `leader_schedule.rs` — same v0 warmup/cooldown approximation, but reads from `Vec<(Pubkey, AccountSharedData)>` pulled over the wire instead of from a live `AccountStore`.

## What's intentionally NOT here

- No SVM execution wired into a binary (`bm-replay` paused per above).
- No gRPC server. Yellowstone proto types still build via `lib/wire`, but no binary serves them.
- No `--demo-transfer`, no `--query-account`, no `--query-program` — those flags belonged to the deleted single-binary main.
- No fork tracking, no bank-hash computation, no vote-tx execution, no commitment ladder.
- No turbine retransmit, no repair, no RocksDB blockstore, no snapshot production.
- No async runtime in `lib/wire`. `bin/snap` and `bin/desh` are plain `fn main()` — the only tokio-scoped feature in workspace deps is for the eventual gRPC binary's runtime.

## Reference docs (outside this repo)

The user maintains exhaustive agave pipeline maps with file:line citations:

- `~/Projects/SolanaValidators/agave/gossip_to_accounts_pipeline.md` — control plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction, BankForks lifecycle, AccountsDb, geyser threading model.
- `~/Projects/SolanaValidators/agave/shred_ingestion_pipeline.md` — data plane: TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair protocol, blockstore_processor.

Read these BEFORE re-implementing any pipeline stage.

## "Verify before changing" rules

- Don't add `litesvm`. 0.11 pulls a full 3.1.14 stack (agave-feature-set, solana-program-runtime, solana-svm-* family, solana-bpf-loader-program, etc.) that reintroduces the dual stack the workspace deliberately consolidated to `=4.0.0-beta.7`. Drive `solana-svm` directly when re-wiring `bm-replay`.
- Don't add a new `solana-*` / `agave-*` crate at a version that introduces a duplicate of any already-resolved version. Run `cargo tree` first. Workspace `Cargo.toml` has the per-crate pin reasoning inline; treat those comments as source-of-truth.
- Don't introduce tokio inside `lib/wire`. The whole point of the hand-rolled snapshot wire protocol was to keep the substrate thread-based; the strict invariant is enforced at the crate boundary.
- Don't write doc comments that paraphrase the code — names already do that. Comment WHY only when non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen. Trust internal code; validate at boundaries (CLI, gRPC, network, wire protocol).
- Don't introduce abstractions for hypothetical future requirements. Three similar lines beats a premature trait.
