# BlockMachine

Rust workspace prototype that downloads a Solana snapshot into a rocksdb-backed `AccountsStore`, builds a leader schedule directly from that store, and runs a TVU shred ingest pipeline (gossip → receive → prefilter → sigverify → FEC decode → entries) — all in one process.

One binary: `bm`. There is no SVM execution, no gRPC server, no `Bank` / `AccountsDb` / RocksDB blockstore (rocksdb is for accounts only), no voting, no turbine retransmit.

## Layout

```
bin/
  bm/                   single substrate binary: snapshot acquisition →
                        leader schedule → TVU ingest, in one process
lib/
  gossip/               wrapper around solana_gossip::ClusterInfo + GossipService
  snapshot/             discover, fetch, unpack-into-rocksdb
  store/                rocksdb-backed AccountsStore (accounts CF + owner_index CF
                        + meta CF; write-once-read-many, bulk_load only —
                        replay-write APIs come back when a caller arrives)
  wire/                 prost-built Yellowstone proto types (staged for future
                        gRPC binary; no runtime client/server today)
  shred/                TVU sockets, prefilter, sigverify, FEC decode →
                        DecodedFecSet
```

## Build & run

```sh
cargo run -p bm
```

Defaults: `--identity ~/.config/solana/id.json`, `--entrypoints` mainnet-beta, `--snapshot-archives-dir ~/.blockmachine/snapshots`, `--ledger-dir ~/.blockmachine/ledger`, `--tvu-port-range 8000-10000`, `--tvu-num-sockets 8`. Flags are grouped under **Gossip** / **Snapshot** / **TVU** in `--help`; see `bin/bm/src/cli.rs` for the full list.

Re-use is implicit: if `<ledger_dir>/extracted/db/` holds a populated rocksdb store, `bm` skips gossip + download + unpack and reopens it directly. Drop a `snapshot-*.tar.zst` into `--snapshot-archives-dir` to skip download but still re-unpack.

## Single-process flow

1. Probe `<ledger_dir>/extracted/db/` — if populated, reuse the rocksdb store; gossip + download + unpack all skipped.
2. Otherwise, if a local archive exists in `--snapshot-archives-dir`, unpack it (gossip + download skipped).
3. Otherwise: join gossip, wait for CRDS, probe RPC peers for the consensus `(slot, hash)`, **shut gossip down before the download** (the subsystem leaks ~140 MB/min of RSS on mainnet — CRDS itself is bounded; the growth is in the surrounding inbound/sigverify/push machinery), single-source HTTP download with throughput probe + watchdog (RPC peers don't honour HTTP Range), 2-thread tar/zstd extraction, Phase A scatter + Phase B/D sort+SST → `AccountsStore::bulk_load`.
4. Re-connect gossip for the TVU phase (snap-phase `shutdown()` consumed the original table).
5. Read sysvars (`Clock`, `EpochSchedule`) + owner-scan `stake::id()` and `vote::id()` directly from the store. Build a vote-keyed `LeaderSchedule` (warmup/cooldown approximated — see `bin/bm/src/leaders.rs`). Translate into a `SlotPubkeys` map for `[bank_slot, end-of-epoch)`.
6. Spawn the shred substrate (`bm_shred::spawn`): multi-bind TVU sockets, advertise via `ClusterInfo::set_tvu_socket`, run prefilter → sigverify → decode.
7. Drain decoded FEC sets (replay is out of scope for this binary today).
8. Block on ctrl-c (24h watchdog), then exit flag → join stage → shutdown gossip.

## Status

No SVM-driven binary today. The previous `bm-replay` crate (paused, broken-on-arrival post workspace split) was deleted during the rocksdb cleanup; resurrecting it against `bm_store::AccountsStore` is a future milestone.

See `CLAUDE.md` for the full module map and engineering rules.
