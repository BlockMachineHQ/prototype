# BlockMachine — `bm` substrate prototype

A Rust workspace prototype that downloads a Solana snapshot into a persistent rocksdb-backed `AccountsStore`, builds the leader schedule from the snapshot manifest's frozen epoch stakes, ingests shreds (gossip → receive → prefilter → sigverify → FEC decode → on-disk window), pulls the chain forward with UDP **repair**, and **replays** the resulting blocks through `solana-svm` — all in one process.

One binary today:

- **`bm`** — joins gossip, downloads + extracts a snapshot into `bm_store::AccountsStore`, builds a leader schedule, re-joins gossip for TVU ingest, binds TVU sockets, runs the verified shred → FEC → entries substrate, **repairs** missing shreds to drive forward catch-up, and **replays** completed slots through an SVM `ReplayDriver` (account writes staged into an `OverlayStore` over the rocksdb base).

This is **not a validator**: no voting, no turbine retransmit, no RocksDB blockstore (the rocksdb in tree is for `bm_store`'s accounts, not for shreds), no snapshot production. It is **not yet a fully faithful replayer either** — the SVM now executes each slot against synthesized per-slot sysvars (Clock/SlotHashes) + the real epoch_total_stake, which removes the dominant frozen-`Clock.slot` divergence; remaining gaps are `Clock.unix_timestamp` fidelity and no bank hashes (so no replay verification). (The processor's internal effective-slot, previously frozen, now advances per-slot via `new_from` — that fixed the bpf-loader deploy/upgrade panic.) See the ⚠️ note under "Replay" below and `docs/reports/2026-06-19-handoff.md` (latest) / `docs/reports/2026-06-18-status.md` (deeper background). It's not a streamer: the gRPC server (Yellowstone-compatible, previously in `bin/grpc/`) was removed during the workspace split. The proto types still compile via `lib/wire` because the eventual gRPC binary will reuse them, but no binary serves them today.

## Build & run

```sh
cargo build

# download + extract a mainnet snapshot, then ingest + repair + replay.
# GOSSIP_HOST is effectively mandatory (a real public ip:port) — see the runbook.
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info cargo run -p bm --release
```

`bm` defaults `--identity` to `~/.config/solana/id.json` and `--entrypoints` to mainnet-beta. See `bin/bm/src/cli.rs` for the rest of the flags — three groups in `--help`: **Gossip** (entrypoints, identity, peer discovery), **Snapshot** (archives dir, ledger dir, fetch tuning), **TVU** (port range, num sockets, recv buffer). Reuse is implicit: if `<ledger_dir>/extracted/db/` holds a populated rocksdb store, `bm` skips gossip + download + unpack and reopens it directly.

## Workspace layout

```
bin/
  bm/                    Single substrate binary. Straight-line phases, all
                         thread-based (no tokio).
    src/main.rs            Phase 1: probe rocksdb at <ledger_dir>/extracted/db/ —
                           if populated (bank_slot != 0), reuse; else if a local
                           archive exists, unpack it; else join gossip, discover,
                           shutdown gossip, fetch, unpack. End state: owned
                           AccountsStore.
                           Phase 2: build the leader schedule. build_leader_schedule
                           prefers the snapshot manifest's FROZEN epoch stakes
                           (parse_manifest_seed on the small incremental archive →
                           leaders::build_from_epoch_stakes), falling back to a
                           live-accounts approximation only if no archive is
                           present. Fails fast on an empty SlotPubkeys map (an
                           empty map silently discards every shred). A DIAG log
                           prints the leader for bank_slot+1/+4/+8 to cross-check
                           against getSlotLeaders — remove once settled.
                           Phase 3: init the replay driver (bm_replay::OverlayStore
                           + ReplayDriver, REPLAY_MAX_HOT_ACCOUNTS=1M) before TVU
                           so ingest can start immediately.
                           Phase 4: re-connect gossip (snap-phase consumed the
                           table via shutdown() to bound CRDS RSS over the long
                           download).
                           Phase 5: ShredWindow::open + bm_shred::spawn (TVU
                           sockets + receiver/prefilter/sigverify/decode), populate
                           slot_pubkeys, set_root(bank_slot) + set_max_slot, attach
                           bm_replay::spawn_feed, and (if --repair) attach
                           bm_shred::repair::spawn. Block on ctrl-c / 24h watchdog,
                           then flip the exit flag, join the stage + flush worker,
                           shutdown gossip.
    src/cli.rs             CliArgs (clap). Grouped via help_heading: Gossip /
                           Snapshot / TVU. Defaults: ~/.blockmachine/snapshots,
                           ~/.blockmachine/ledger, 8000-10000 TVU port range,
                           8 sockets, shreds dir <ledger>/shreds, 8 GiB shred disk
                           cap, repair ON. TVU group also has --shreds-dir,
                           --shred-disk-cap, --repair/--no-repair, --repair-port,
                           --repair-validators. NOTE: --gossip-host defaults to
                           0.0.0.0:0 which makes the self-advertised ContactInfo
                           lack a gossip addr → phase 5 errors; pass a real
                           public ip:port (env GOSSIP_HOST). See docs/operations/runbook.md §4.
    src/leaders.rs         build_from_epoch_stakes (primary): build a vote-keyed
                           LeaderSchedule from the manifest's exact frozen
                           (vote, stake, vote_account) distribution → matches the
                           cluster's schedule, shreds verify. build (fallback):
                           rebuild from live stake/vote accounts — a v0
                           warmup/cooldown approximation (Spike #12) whose shuffle
                           does NOT match the cluster, so shreds fail sigverify;
                           only a last resort when no archive is available.
                           slot_pubkeys_for_range → SlotPubkeys map keyed by slot,
                           valued by the leader's identity pubkey.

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

  store/                 Persistent rocksdb-backed account KV. Bulk-built by
                         snapshot ingest, then mutated slot-by-slot by replay.
                         Three CFs: accounts (pubkey → 48-byte header + data),
                         owner_index (owner ‖ pubkey → ε, prefix-scanned), meta
                         (literal keys "bank_slot" / "len" / "version").
    src/store.rs           AccountsStore facade. open creates dir + opens DB with
                           CF descriptors + stamps schema version on first run.
                           get / scan_by_owner (plain prefix iterator over
                           owner_index — what's indexed is the bulk_load
                           caller's decision; bin/bm scopes to stake + vote).
                           bulk_load (ingest accounts + owner SSTs at the LSM
                           bottom, then write meta.bank_slot + authoritative
                           meta.len). commit_slot(slot, indexed_owners, writes,
                           deletes) — the per-slot write path used by the replay
                           OverlayStore flush worker; updates accounts + owner_index
                           for owners in indexed_owners. AccountWrite / AccountView
                           are the borrow-friendly write/read shapes.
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

  shred/                 TVU substrate + repair + on-disk shred window. Public
                           API: bm_shred::spawn(gossip, port_range, num_sockets,
                           recv_buf, ShredWindow, exit) → (ShredStage,
                           Receiver<SlotComplete>). ShredStage exposes filter
                           (ShredFilterState), slot_pubkeys (SharedSlotPubkeys),
                           advertised, completion_sender, attach_thread, join.
                           Decode writes shreds into the ShredWindow; the window
                           emits SlotComplete; repair fills gaps into the same
                           window.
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
    src/decode.rs          Parses verified (non-discarded) packets — data AND
                           coding — and calls ShredWindow::insert_payload. On
                           InsertResult::Completed sends a SlotComplete downstream
                           (bounded). FEC recovery itself lives in window.rs; a
                           slot completes once every data shred 0..last_index has
                           either arrived (turbine/repair) or been reconstructed.
                           Deshred + entry decode happen later in
                           ShredWindow::take_slot.
    src/window.rs          ShredWindow — disk-backed, Arc<Mutex>-shared by decode,
                           repair, and the replay feed. Append-only rotating
                           segments under <shreds_dir>/segments (256 MiB target,
                           disk-cap eviction of oldest incomplete slots). Per-slot
                           SlotMeta tracks received indexes + last_index +
                           parent_slot; is_complete = contiguous 0..last_index.
                           FEC recovery: incoming shreds are grouped by
                           fec_set_index into FecBatch; once a set has >= num_data
                           shreds (data + coding; num_data learned from the coding
                           header) solana_ledger::shred::recover reconstructs the
                           missing data shreds, which are written to disk via the
                           same path as received ones (coding shreds are buffered
                           in RAM only until the set resolves, then dropped). This
                           is what lets turbine-fed slots complete — the live probe
                           found 0% complete without it, ~74% with it.
                           take_slot(slot) → deshred + decode Vec<Entry>;
                           prune_below(root) drops replayed slots + advances root;
                           repair_targets(max_slots, max_missing, frontier_probe)
                           returns incomplete slots > root PLUS a forward
                           "frontier probe" of the next N unknown slots above root
                           (the seed that lets repair bootstrap an empty window).
    src/repair.rs          UDP repair (RepairConfig, repair::spawn — single
                           bmRepair thread). Each REPAIR_TICK builds repair_targets
                           and sends WindowIndex / HighestWindowIndex requests
                           (signed RepairProtocol). Peer selection prefers
                           pong-verified peers and keeps growing that pool toward
                           VERIFIED_POOL_TARGET (unverified peers ping-challenge +
                           drop the first request). Responses are sigverified
                           against SlotPubkeys, then inserted into the window;
                           completion emits SlotComplete. This is what drives
                           forward catch-up when live turbine is out of the
                           prefilter's [root, root+1024] window. Throughput is
                           per-peer-rate-limited (see the overnight report).
    src/lib.rs             spawn wires receiver → prefilter → sigverify → decode and
                           returns the stage handle + the SlotComplete receiver.
                           ShredStage::join + attach_thread let the binary fold the
                           replay feed and repair threads into the join set.

  replay/                SVM replay over the snapshot store. Drives solana-svm
                         directly (no litesvm). ⚠️ NOT bit-faithful yet — see the
                         driver note below.
    src/overlay.rs         OverlayStore — a hot in-memory write buffer (HashMap)
                           over the rocksdb base, plus a bmReplayFlush worker that
                           drains staged writes via AccountsStore::commit_slot and
                           evicts durable hot entries past max_hot_accounts (1M).
                           get() reads hot-then-base. stage_commit queues a slot's
                           writes/deletes; check_flush_error surfaces a dead worker.
    src/driver.rs          ReplayDriver — a solana-svm TransactionBatchProcessor
                           (SVMFeatureSet::all_enabled, builtins, SingleForkGraph).
                           execute(slot, txs, blockhash) → load_and_execute →
                           commit_results stages the writable accounts of
                           successful txs (rollback accounts otherwise) into the
                           overlay. prepare_slot(slot, parent) synthesizes the
                           per-slot sysvars (sysvars.rs) BEFORE executing the slot,
                           ADVANCES the processor's internal (slot, epoch) via
                           TransactionBatchProcessor::new_from(slot, epoch) (the
                           processor is behind a Mutex for that), and refreshes the
                           SVM cache from the staged sysvars; epoch_total_stake is
                           the manifest's frozen total, not 0. The new_from advance
                           is what makes the bpf-loader deploy/upgrade path's
                           assert_eq!(clock.slot, program_cache_for_tx_batch.slot())
                           pass (it panicked + skip-cascaded before) AND unfreezes
                           the program cache's effective-slot gating. NOTE: the
                           internal slot is NOT private-locked behind
                           dev-context-only-utils — new_from is the public API that
                           moves it while preserving the shared program cache (Arc).
                           ⚠️ Remaining fidelity gaps: Clock.unix_timestamp is a
                           slot-count estimate, not the stake-weighted vote
                           estimate; and no bank hashes (so no SlotHashes hash
                           values and no bank-hash verification).
    src/sysvars.rs         SlotSysvars — per-slot Clock + SlotHashes synthesis,
                           mirroring agave Bank::prepare_for_block_execution. Clock
                           slot/epoch/leader_schedule_epoch exact from slot +
                           EpochSchedule; unix_timestamp a monotonic slot-count
                           estimate. SlotHashes seeded from the snapshot account
                           (real mainnet recent hashes ≤ bank_slot), parent
                           appended each slot with the parent's blockhash as a
                           placeholder — safe because execution reads only the
                           slot positions (ALT cooldown), never the hash bytes.
                           advance(slot, parent, parent_hash) returns the sysvar
                           accounts the driver stages so the cache refills from
                           them. RecentBlockhashes deliberately omitted (deprecated
                           + bypassed by our nonce-less check-results).
    src/feed.rs            spawn_feed — consumes SlotComplete, buffers (slot →
                           parent) and replays in strict parent-contiguous order:
                           take_slot → sanitize_and_verify_entry (resolves ALTs via
                           alt.rs) → driver.execute, then advances current_slot,
                           bumps the prefilter root/max_slot, and prunes the window.
                           Resilient: a slot that fails to replay is logged +
                           SKIPPED (slots_skipped) rather than tearing down the
                           whole pipeline; structural (window/overlay/flush) errors
                           still propagate as fatal.
    src/callback.rs        StoreCallback — TransactionProcessingCallback that loads
                           accounts from the overlay for the SVM.
    src/alt.rs             StoreAddressLoader — AddressLoader that resolves v0
                           address-lookup-table accounts from the overlay; a missing
                           ALT yields LookupTableAccountNotFound (the concrete
                           symptom of replay divergence).
```

## Single-process flow

`bm`:

1. Probe `<ledger_dir>/extracted/db/` via `bm_snapshot::open_store`. If `bank_slot != 0`, reuse the rocksdb store directly — gossip + download + unpack all skipped.
2. Otherwise, if `bm_snapshot::find_archive(<archives_dir>)` returns a matching `snapshot-*.tar.zst`, unpack it (gossip + download still skipped).
3. Otherwise: `GossipTable::connect`, `wait_for_peers` (target peers or timeout), `bm_snapshot::discover` parallel-probes RPC peers for the consensus `(slot, hash)`, then `gossip_table.shutdown()` BEFORE the long download — the gossip subsystem leaks ~140 MB/min of process RSS on mainnet. CRDS itself is bounded (`CRDS_UNIQUE_PUBKEY_CAPACITY = 8192`, `MAX_CRDS_OBJECT_SIZE = 928` → ~7.6 MB ceiling), so the growth is somewhere in the inbound packet channel / sigverify / push-broadcast path; cause not pinpointed but the leak is real. Then `bm_snapshot::fetch` (throughput probe + single-source HTTP download with watchdog) and `bm_snapshot::unpack` (Phase A scatter → Phase B/C sort+SST → `AccountsStore::bulk_load`).
4. Re-connect gossip for the TVU phase. The snap-phase table was consumed by `shutdown()` to bound the CRDS RSS over the download; reconnecting costs ~5-10 s of peer discovery but keeps gossip alive only while we actually need it.
The actual phase numbering lives in `bin/bm/src/main.rs`:

- **Phase 1 — snapshot.** Reuse the store / unpack a local archive / gossip-discover + download + unpack (the path above). End state: `Arc<AccountsStore>`.
- **Phase 2 — leader schedule.** `store.get(&CLOCK_ID/&EPOCH_SCHEDULE_ID)` → deserialize the sysvars. `build_leader_schedule` parses the incremental archive's manifest for the FROZEN epoch stakes and `leaders::build_from_epoch_stakes` → a `SlotPubkeys` map that matches the cluster (falls back to a live-accounts approximation only with no archive). Empty map → fail fast. A DIAG log cross-checks a few leaders against `getSlotLeaders`.
- **Phase 3 — replay driver.** `bm_replay::OverlayStore::spawn` (+ `bmReplayFlush` worker) and `ReplayDriver::new` + `refresh_sysvar_cache`, before TVU so ingest can feed it immediately.
- **Phase 4 — re-connect gossip** for the TVU phase (the snap-phase table was consumed by `shutdown()` to bound the CRDS RSS leak over the download).
- **Phase 5 — TVU ingest + replay + repair.** `ShredWindow::open`, `bm_shred::spawn` (sockets + receiver/prefilter/sigverify/decode→window), `slot_pubkeys.replace(...)`, `filter.set_root(bank_slot)` + `set_max_slot(bank_slot + 1024)`. `bm_replay::spawn_feed` consumes `SlotComplete` and replays in order. If `--repair`, `bm_shred::repair::spawn` drives forward catch-up (the only ingest path when live turbine is out of the `[root, root+1024]` window). Block on ctrl-c / 24 h watchdog, then flip the exit flag, join the stage + flush worker, `gossip_table.shutdown()`.

## What's intentionally NOT here

- **No bank-hash computation** (and no `apply_incremental`). Per-slot sysvar *synthesis* now exists (`lib/replay/src/sysvars.rs`: exact Clock slot/epoch, seeded+extended SlotHashes, real epoch_total_stake), which is what removed the dominant frozen-`Clock.slot` divergence. What's still missing is real bank hashes — they would give faithful `SlotHashes` hash values AND enable bank-hash *verification* of replayed state (today we only know replay runs without error). That, plus stake-weighted `Clock.unix_timestamp`, are the remaining fidelity items (the SVM processor's internal effective-slot now advances per-slot via `new_from`; see `docs/reports/2026-06-19-handoff.md`).
- No fork tracking, no vote-tx-driven consensus, no commitment ladder. Replay assumes the rooted chain reported by completed shreds (a conflicting-parent completion just errors).
- No turbine *retransmit* (we are a leaf, not a relayer). FEC recovery **is** here now (`lib/shred/src/window.rs`): coding shreds reconstruct missing data shreds, which is what lets turbine-fed slots complete (the probe measured 0% completion without it). What's still absent is turbine *anchoring at the live tip* in `bm` — `bm` brackets the prefilter window at the stale snapshot slot, so it discards live turbine and relies on repair; the snapshot-free probe is what proved the FEC path against the live tip.
- No gRPC server. Yellowstone proto types still build via `lib/wire`, but no binary serves them.
- No TCP `SnapshotServer` / snapshot wire protocol. The previous two-process topology (`bm-snap` serving over TCP to `bm-desh`) is replaced by direct in-process `AccountsStore` calls.
- No RocksDB blockstore — rocksdb is for accounts only; transient shreds live in the disk-backed `ShredWindow` under `<ledger>/shreds`.
- No async runtime in `lib/wire`. `bin/bm` is plain `fn main()` — all stages are OS threads.

## Documentation map

All prose docs live under `docs/`, grouped by purpose; the index is here. Run-driving
scripts live in `docs/operations/scripts/`. The `bm-run` skill
(`.claude/skills/bm-run/`) wraps the operational procedures into one invocation.

- **`docs/architecture/`** — how `bm` is actually built today (canonical/"final").
  - `store.md` — columnar rocksdb `AccountsStore` (`lib/snapshot` + `lib/store`).
  - `replay-index.md` — index requirements that shaped the store/replay path.
- **`docs/design/`** — proposals + discussions; the reasoning behind the architecture.
  - `incremental-snapshot.md`, `landing-store.md`, `shred-spool.md`,
    `shred-storage.md`, `reception-probe.md`, `egress-shaping.md`.
- **`docs/reference/`** — external background concepts (Solana/agave, not bm-specific).
  - `agave-memory.md`, `poh.md`, `turbine-repair.md`.
- **`docs/operations/`** — run / benchmark / test the pipeline on the remote host.
  - `runbook.md` — build/run/monitor on the `snapshot` host (SSH quirks, mandatory
    `GOSSIP_HOST`, phases, data sizes). **Start here to run anything.**
  - `scripts.md` — map of every script in `scripts/` (which one, when, how to log it).
  - `environment.md` — the `snapshot` host's SSH access + on-disk layout.
  - `scripts/` — the `.sh`/`.py` tooling: `sync-check.sh`, `fresh-run.sh`,
    `clean-soak.sh`, `run-replay-test.sh`, `capture-pristine.sh`, `watch-validate.sh`,
    `bm-status.sh`, `bm-watchdog.sh`, `bm-sampler.py`, the `grep-*` helpers, …
- **`docs/reports/`** — dated session state: findings, handoffs, run metrics.
  - `2026-06-19-handoff.md` — latest session (iter 7): deploy-slot + ForkGraph fixes.
    **Start here for what changed most recently.** Its live-validation verdict was
    never captured (the soak was still running at session end) — re-run to confirm.
  - `2026-06-18-status.md` — deeper state-of-the-world; predates iter 7, so its
    "remaining gaps" still name the bpf panic iter 7 then fixed.
  - `2026-06-19-shred-probe.md`, `2026-06-18-tvu-ingest.md`, `replay-progress.md`,
    `shred-ingest.md`, `run-metrics.md`.

Outside this repo, the user maintains exhaustive agave pipeline maps with file:line citations:

- `/Users/aniket/Projects/Solana/agave/gossip_to_accounts_pipeline.md` — control plane: ip-echo, gossip, CRDS, snapshot download, bank reconstruction, BankForks lifecycle, AccountsDb, geyser threading model.
- `/Users/aniket/Projects/Solana/agave/shred_ingestion_pipeline.md` — data plane: TVU sockets, ShredFetchStage, sigverify, FEC recovery, deshred, repair protocol, blockstore_processor.

Read these BEFORE re-implementing any pipeline stage.

## Running on the remote host — fresh-run protocol

`bm` runs on the remote `snapshot` host, driven by `docs/operations/scripts/` (and the
`bm-run` skill). Two invariants hold for EVERY agent-driven run, by default:

1. **Verify local ↔ origin ↔ host are in sync first.** Run
   `bash docs/operations/scripts/sync-check.sh` on the local machine before driving a
   run. `local != origin` is **fatal** — push first; the host builds from origin, so
   unpushed local edits would run a stale binary. `host != origin` self-heals (the run
   scripts `git reset --hard origin/<branch>` on the host).
2. **A "fresh run" wipes the ENTIRE `~/.blockmachine`.** `fresh-run.sh` does
   `rm -rf ~/.blockmachine` (snapshots + ledger + shreds + store) and cold-starts,
   forcing a full re-download (~109 GB, ~20-30 min before replay). This is distinct
   from `clean-soak.sh` (keeps the local archive, re-unpacks) and `run-replay-test.sh`
   (resets the store from `db.pristine`). Use a fresh run only when you truly want
   zero reused state.

## "Verify before changing" rules

- Don't add `litesvm`. 0.11 pulls a full 3.1.14 stack (agave-feature-set, solana-program-runtime, solana-svm-* family, solana-bpf-loader-program, etc.) that reintroduces the dual stack the workspace deliberately consolidated to `=4.0.0-beta.7`. `lib/replay` already drives `solana-svm` directly at `=4.0.0-beta.7` — extend that, don't reach for litesvm.
- Don't add a new `solana-*` / `agave-*` crate at a version that introduces a duplicate of any already-resolved version. Run `cargo tree -d` first. Workspace `Cargo.toml` has the per-crate pin reasoning inline; treat those comments as source-of-truth.
- Don't bump `rocksdb` away from `=0.24.0`. The pin matches solana-ledger 4.0.0-beta.7's transitive resolution; `librocksdb-sys` uses `links = "rocksdb"` so any other version would conflict.
- Don't introduce tokio inside `lib/wire`. Hosting the Yellowstone protos doesn't require it; keep the staging area runtime-free so the future gRPC binary owns its runtime in one place.
- Don't write doc comments that paraphrase the code — names already do that. Comment WHY only when non-obvious (workarounds, invariants, surprising behavior).
- Don't add error handling for cases that can't happen. Trust internal code; validate at boundaries (CLI, network).
- Don't introduce abstractions for hypothetical future requirements. Three similar lines beats a premature trait.
