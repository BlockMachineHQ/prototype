# BlockMachine — `bm` substrate prototype

A Rust workspace prototype that downloads a Solana snapshot into a persistent rocksdb-backed `AccountsStore`, builds a leader schedule directly from that store, and runs a TVU shred ingest pipeline (gossip → receive → prefilter → sigverify → FEC decode → entries) — all in one process.

One binary today:

- **`bm`** — joins gossip, downloads + extracts a snapshot into `bm_store::AccountsStore`, re-joins gossip for TVU ingest, reads sysvars + stake/vote accounts directly from the store to build a leader schedule, binds TVU sockets, and runs the verified shred → FEC → entries substrate.

This is **not a validator**: no voting, no turbine retransmit, no RocksDB blockstore (the rocksdb in tree is for `bm_store`'s accounts, not for shreds), no snapshot production, no SVM execution. It's not currently a streamer either: the gRPC server (Yellowstone-compatible, previously in `bin/grpc/`) was removed during the workspace split. The proto types still compile via `lib/wire` because the eventual gRPC binary will reuse them, but no binary serves them today.

## Build & run

```sh
cargo build

# download + extract + serve a mainnet snapshot, then start TVU ingest
cargo run -p bm
```

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to mainnet-beta. See `bin/bm/src/cli.rs` for the rest of the flags — three groups in `--help`: **Gossip** (entrypoints, identity, peer discovery), **Snapshot** (archives dir, ledger dir, fetch tuning), **TVU** (port range, num sockets, recv buffer). Reuse is implicit: if `<ledger_dir>/extracted/db/` holds a populated rocksdb store, `bm` skips gossip + download + unpack and reopens it directly.

## Workspace layout

```
bin/
  bm/                    Single substrate binary.
    src/main.rs            Phase 1: probe rocksdb at <ledger_dir>/extracted/db/ —
                           if populated, reuse; else if a local archive exists,
                           unpack it; else join gossip, discover, shutdown gossip,
                           fetch, unpack. End state: owned AccountsStore.
                           Phase 2: re-connect gossip (snap-phase consumed the
                           table via shutdown() to bound CRDS RSS over the long
                           download).
                           Phase 3: read sysvars + stake/vote owner-scans from
                           the store; leaders::build → SlotPubkeys map.
                           Phase 4: bm_shred::spawn → set_root + set_max_slot +
                           drain. Block on ctrl-c / 24h watchdog, then flip the
                           exit flag, join the stage, shutdown gossip.
                           Fails fast if leader schedule can't be built — verified
                           TVU ingest with an empty SlotPubkeys map silently
                           discards every shred.
    src/cli.rs             CliArgs (clap). Grouped via help_heading: Gossip /
                           Snapshot / TVU. Defaults: ~/.blockmachine/snapshots,
                           ~/.blockmachine/ledger, 8000-10000 TVU port range,
                           8 sockets.
    src/leaders.rs         Build SlotPubkeys map from
                           Vec<(Pubkey, AccountSharedData)> obtained via
                           store.scan_by_owner. v0 warmup/cooldown approximation
                           (Spike #12 in memory).

lib/
  gossip/                Thin wrapper around solana_gossip ClusterInfo + GossipService.
                           GossipTable::connect / wait_for_peers / shutdown / print_peers.
                           Deref<Target = Arc<ClusterInfo>>; binaries pass &GossipTable
                           where they used to pass &ClusterInfo.

  snapshot/              Snapshot acquisition stack — discover, fetch, unpack
                         into a bm-store rocksdb. No serving — bm is the only
                         consumer. `unpack(archive, extract_dir, owner_filter)`
                         scopes the owner_index CF: bin/bm passes
                         [stake, vote] which keeps the index at ~MB scale
                         vs ~50 GiB for full indexing.
    src/discover.rs        Walks gossip-discovered RPC peers, parallel HEAD probes
                           for /snapshot.tar.bz2, parses the redirect filename for
                           (slot, hash). DISCOVERY_PARALLELISM=16 fixed pool.
    src/fetch.rs           Single-source HTTP download. Throughput-probe each peer
                           for ~3s, drop below the floor, sort by kbps, stream from
                           the fastest. On failure: truncate + restart at byte 0
                           against the next peer (RPC peers don't honour Range,
                           and same-path peers serve different files, so resume
                           would silently corrupt). Pure-blocking ureq — no tokio.
    src/unpack.rs          2-thread tar/zstd extraction: producer drives
                           decompression + parse, writer applies to disk over a
                           bounded(8) crossbeam channel with 4 MiB chunks.
                           Bounds buffered RAM at ~32 MiB regardless of individual
                           file size. find_bank_slot walks snapshots/<slot>/.
    src/av.rs              Phase A: parse each append-vec, scatter 120-byte Rows
                           + raw account data across 256 per-shard files keyed
                           by pubkey[0]. 8 MiB BufWriter per file (~4 GiB total
                           staging RAM) for sequential disk throughput.
    src/merge.rs           Phase B: sort+dedup each shard's Rows by
                           (pubkey, slot DESC, av_id DESC, av_offset DESC), emit
                           a per-shard SST via bm_store::build_account_shard_sst,
                           scatter (owner, pubkey) entries into per-shard
                           owner.tmp files — filtered by the caller's
                           owner_filter (bin/bm: stake + vote only, drops
                           99.9% of writes). Phase C: mmap_mut each owner.tmp,
                           par_sort by 64-byte key, emit owner-shard SST.
                           mmap-rw is kept for resilience if the filter ever
                           widens. 8-way rayon parallelism.
    src/lib.rs             discover / find_archive / fetch / unpack /
                           open_store entry points. unpack returns AccountsStore.

  store/                 Persistent rocksdb-backed account KV.
                         Write-once-read-many: built by bulk_load (called once
                         from bm_snapshot::unpack), read-only after. Three CFs:
                         accounts (pubkey → 48-byte header + data), owner_index
                         (owner ‖ pubkey → ε, prefix-scanned), meta (literal keys
                         "bank_slot" / "len" / "version").
    src/store.rs           AccountsStore facade. open creates dir + opens DB with
                           CF descriptors + stamps schema version on first run.
                           get / scan_by_owner (plain prefix iterator over
                           owner_index — what's indexed is the bulk_load
                           caller's decision; bin/bm scopes to stake + vote).
                           bulk_load (ingest accounts + owner SSTs at the LSM
                           bottom, then write meta.bank_slot + authoritative
                           meta.len). No commit_slot / apply_incremental today
                           — they were preemptive surface for replay and
                           incrementals that don't exist yet; will be re-added
                           shaped for the actual consumer when they land.
    src/sst.rs             SstHandles, AccountEmit, OwnerEmit, AccountSource trait.
                           build_account_shard_sst / build_owner_shard_sst consume
                           sorted iterators and emit one SST per shard.
                           Non-overlapping by construction (Phase A's 256-way
                           scatter), so ingest lands at the LSM bottom.
    src/encode.rs          48-byte AccountRecord header (lamports / owner /
                           executable / pad / data_len) + variable data tail.
                           No rent_epoch (kept at 0 historically; nothing reads
                           it today).
    src/error.rs           StoreError enum: Db / Io / MissingCf / Malformed /
                           SchemaMismatch.

  wire/                  Wire-boundary crate. NO tokio anywhere. Hosts the
                         Yellowstone protobuf types only — no runtime client or
                         server today.
    proto/geyser.proto     Yellowstone protobuf (vendored).
    proto/solana-storage.proto  ConfirmedBlock schema imported by geyser.proto.
    build.rs               tonic-build → prost compiles both protos into one
                           OUT_DIR. build_server = false, build_client = false —
                           types only.
    src/lib.rs             pb::geyser + pb::solana::storage::confirmed_block via
                           tonic::include_proto! (prost emits one Rust module per
                           protobuf package nesting level, so the storage module
                           must live at pb::solana::storage::confirmed_block).

  shred/                 TVU substrate. Public API: bm_shred::spawn returns a
                           (ShredStage, Receiver<DecodedFecSet>); spawn_drain runs
                           a placeholder consumer that logs aggregate stats every 10s.
    src/socket.rs          bind_tvu: multi-bind UDP via solana_net_utils
                           multi_bind_in_range_with_config (SO_REUSEPORT one socket
                           per receiver thread). Advertises the bound port via
                           ClusterInfo::set_tvu_socket. Note: beta.7 ContactInfo
                           has no set_tvu_forwards — leaders broadcast directly to
                           TVU; tvu-forwards is for retransmit relayers we don't run.
    src/receiver.rs        solana_streamer::receiver per socket → EvictingSender
                           → crossbeam Receiver<PacketBatch>. SHRED_FETCH_CHANNEL_SIZE=64k,
                           1ms turbine coalesce, pinned packet memory.
    src/prefilter.rs       Port of agave's ShredFetchStage::modify_packets. Per
                           packet: should_discard_shred → Meta::set_discard. Per-
                           packet marking (not whole-batch drop) so good shreds in
                           the same recvmmsg burst keep flowing. ShredFilterState
                           is a clone-able handle with set_root / set_max_slot.
    src/sigverify.rs       Rayon pool of 4, 64k-entry LRU cache (lazy_lru), shared
                           SlotPubkeys map (Arc<RwLock<...>>) so a future epoch
                           refresher can swap it without restarting. Calls
                           solana_ledger::sigverify_shreds::verify_shreds per batch;
                           failures get Meta::set_discard. Empty SlotPubkeys map →
                           mark all discard and forward (so the next stage still
                           sees throughput metrics). SharedSlotPubkeys is the
                           handle bin/bm populates after building the leader
                           schedule.
    src/decode.rs          Parses verified packets to Shred, buffers per
                           (slot, fec_set_index) up to MAX_BUFFERED_SETS=4096 (~150
                           MiB worst case), runs solana_ledger::shred::recover +
                           Shredder::deshred + bincode-decodes Vec<Entry> on
                           data-complete, emits one DecodedFecSet downstream
                           (bounded 8192). Per-FEC-set, NOT per-slot — within-slot
                           ordering is the consumer's problem.
    src/lib.rs             spawn wires the four stages and returns the stage handle
                           + a decoded receiver. ShredStage::join + attach_thread
                           let the binary fold a custom drain into the join set.
```

## Single-process flow

`bm`:

1. Probe `<ledger_dir>/extracted/db/` via `bm_snapshot::open_store`. If `bank_slot != 0`, reuse the rocksdb store directly — gossip + download + unpack all skipped.
2. Otherwise, if `bm_snapshot::find_archive(<archives_dir>)` returns a matching `snapshot-*.tar.zst`, unpack it (gossip + download still skipped).
3. Otherwise: `GossipTable::connect`, `wait_for_peers` (target peers or timeout), `bm_snapshot::discover` parallel-probes RPC peers for the consensus `(slot, hash)`, then `gossip_table.shutdown()` BEFORE the long download — the gossip subsystem leaks ~140 MB/min of process RSS on mainnet. CRDS itself is bounded (`CRDS_UNIQUE_PUBKEY_CAPACITY = 8192`, `MAX_CRDS_OBJECT_SIZE = 928` → ~7.6 MB ceiling), so the growth is somewhere in the inbound packet channel / sigverify / push-broadcast path; cause not pinpointed but the leak is real. Then `bm_snapshot::fetch` (throughput probe + single-source HTTP download with watchdog) and `bm_snapshot::unpack` (Phase A scatter → Phase B/C sort+SST → `AccountsStore::bulk_load`).
4. Re-connect gossip for the TVU phase. The snap-phase table was consumed by `shutdown()` to bound the CRDS RSS over the download; reconnecting costs ~5-10 s of peer discovery but keeps gossip alive only while we actually need it.
5. `store.get(&CLOCK_ID)` + `store.get(&EPOCH_SCHEDULE_ID)` → `bincode::deserialize` the sysvars. `store.scan_by_owner(&stake::id())` and `store.scan_by_owner(&vote::id())` → materialise into `Vec<(Pubkey, AccountSharedData)>` via `Account { ..view }.into()` (moves the `Vec<u8>`, no second alloc). Both scans hit the skinny owner_index (bin/bm built it with filter `[stake, vote]`).
6. `leaders::build` → vote-keyed `LeaderSchedule` (warmup/cooldown approximated). `leaders::slot_pubkeys_for_range` for `[bank_slot, end-of-epoch)` → `SlotPubkeys` map. Empty map → fail fast.
7. `bm_shred::spawn` — bind/advertise TVU sockets, start receiver/prefilter/sigverify/decode.
8. `slot_pubkeys.replace(...)` immediately so sigverify never sees an empty map; `filter.set_root(bank_slot)` + `filter.set_max_slot(bank_slot + 1024)` to drop ancient repair-loop shreds.
9. `bm_shred::spawn_drain` consumes the `DecodedFecSet` channel and logs aggregate stats every 10 s.
10. Block on a ctrl-c channel (24 h watchdog), then flip the exit flag, join the stage, and `gossip_table.shutdown()`.

## What's intentionally NOT here

- No `commit_slot` / `apply_incremental` writes on `bm-store` today. The store is built once by snapshot ingest and read-only after; when a replay layer or incremental front-end lands, the relevant write API gets re-added shaped for that caller (rather than maintaining preemptive surface).
- No SVM execution wired into a binary. The previous `bm-replay` crate (paused, broken-on-arrival post workspace split) was deleted in the rocksdb cleanup; resurrecting it against `bm_store::AccountsStore` is a future milestone.
- No gRPC server. Yellowstone proto types still build via `lib/wire`, but no binary serves them.
- No TCP `SnapshotServer` / snapshot wire protocol. The previous two-process topology (`bm-snap` serving over TCP to `bm-desh`) is replaced by direct in-process `AccountsStore` calls; the wire snapshot code was deleted.
- No fork tracking, no bank-hash computation, no vote-tx execution, no commitment ladder.
- No turbine retransmit, no repair, no RocksDB blockstore (rocksdb is for accounts only), no snapshot production.
- No async runtime in `lib/wire`. `bin/bm` is plain `fn main()`.
- No shred buffer / "race to tip" on-disk staging — shreds that land before the snapshot is built get dropped today. RAM-buffered + on-disk-rotating shred store is deferred.

## Reference docs (outside this repo)

The user maintains exhaustive agave pipeline maps with file:line citations:

- `/Users/aniket/Projects/Solana/agave/gossip_to_accounts_pipeline.md` — control plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction, BankForks lifecycle, AccountsDb, geyser threading model.
- `/Users/aniket/Projects/Solana/agave/shred_ingestion_pipeline.md` — data plane: TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair protocol, blockstore_processor.

Read these BEFORE re-implementing any pipeline stage.

## "Verify before changing" rules

- Don't add `litesvm`. 0.11 pulls a full 3.1.14 stack (agave-feature-set, solana-program-runtime, solana-svm-* family, solana-bpf-loader-program, etc.) that reintroduces the dual stack the workspace deliberately consolidated to `=4.0.0-beta.7`. Drive `solana-svm` directly when a future replay binary lands.
- Don't add a new `solana-*` / `agave-*` crate at a version that introduces a duplicate of any already-resolved version. Run `cargo tree -d` first. Workspace `Cargo.toml` has the per-crate pin reasoning inline; treat those comments as source-of-truth.
- Don't bump `rocksdb` away from `=0.24.0`. The pin matches solana-ledger 4.0.0-beta.7's transitive resolution; `librocksdb-sys` uses `links = "rocksdb"` so any other version would conflict.
- Don't introduce tokio inside `lib/wire`. Hosting the Yellowstone protos doesn't require it; keep the staging area runtime-free so the future gRPC binary owns its runtime in one place.
- Don't write doc comments that paraphrase the code — names already do that. Comment WHY only when non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen. Trust internal code; validate at boundaries (CLI, network).
- Don't introduce abstractions for hypothetical future requirements. Three similar lines beats a premature trait.
