# BlockMachine

Rust workspace prototype that downloads a Solana snapshot, serves account state over a hand-rolled TCP wire protocol, and runs a TVU shred ingest pipeline (gossip → receive → prefilter → sigverify → FEC decode → entries).

Two processes today: `bm-snap` extracts and serves the snapshot; `bm-desh` consumes from it, builds a leader schedule, and runs the shred substrate. There is no SVM execution wired into a binary, no gRPC server, no `Bank` / `AccountsDb` / RocksDB blockstore, no voting, no turbine retransmit.

## Layout

```
bin/
  snap/                 download + extract + serve a snapshot over TCP
  desh/                 join gossip, fetch state from snap, run TVU shred ingest
lib/
  gossip/               wrapper around solana_gossip::ClusterInfo + GossipService
  snapshot/             discover, fetch, unpack, mmap-backed table, TCP server
  wire/                 prost-built Yellowstone proto types + blocking snapshot client
  shred/                TVU sockets, prefilter, sigverify, FEC decode → DecodedFecSet
  replay/               (paused) SVM-direct execution; not wired into any binary today
```

## Build & run

Snapshot extractor + server:

```sh
cargo run -p bm-snap -- \
    --snapshot-archives-dir ~/.blockmachine/snapshots \
    --ledger-dir ~/.blockmachine/ledger \
    --server-bind 0.0.0.0:9001
```

`--re-use` skips download + extraction and reloads from `<ledger_dir>/extracted`. See `bin/snap/src/cli.rs` for the rest.

TVU shred-ingest smoke binary (point it at a running `bm-snap`):

```sh
cargo run -p bm-desh -- \
    --snapshot-server 127.0.0.1:9001 \
    --tvu-port-range 8000-10000 \
    --tvu-num-sockets 8
```

Both binaries default `--identity` to `~/.config/solana/id.json` and `--entrypoints` to mainnet-beta. See `bin/desh/src/cli.rs` for the rest.

## Two-process flow

`bm-snap`:

1. Joins gossip, waits for the CRDS table to populate.
2. Probes RPC peers, picks the consensus `(slot, hash)` snapshot.
3. Shuts gossip down — the gossip subsystem leaks ~140 MB/min of RSS on mainnet (the CRDS table itself is bounded; the growth is in the surrounding inbound/sigverify/push machinery). Release the RAM before the long download.
4. Single-source HTTP download with throughput probe + watchdog (RPC peers don't honour HTTP Range, so multi-source isn't possible).
5. 2-thread tar/zstd extraction.
6. Walks `accounts/<slot>.<id>` append-vec files, builds a `Pubkey → (file_id, offset)` index keeping the mmaps open for the lifetime of the process.
7. Serves three request kinds over TCP: `GetInfo`, `GetAccounts`, `ScanByOwner`. Wire format documented in `lib/wire/src/snapshot.rs`.

`bm-desh`:

1. Joins gossip, waits for the CRDS table.
2. Pulls `Clock` + `EpochSchedule` sysvars from the snap server.
3. Owner-scans for `stake::id()` and `vote::id()` accounts.
4. Builds a vote-keyed `LeaderSchedule` (warmup/cooldown approximated — see `bin/desh/src/leaders.rs`).
5. Translates that into a `SlotPubkeys` map for `[bank_slot, end_of_epoch)`.
6. Spawns the shred substrate (`bm_shred::spawn`): multi-bind TVU sockets, advertises via `ClusterInfo::set_tvu_socket`, runs prefilter → sigverify → decode.
7. Drains decoded FEC sets via `bm_shred::spawn_drain` (replay is out of scope for this binary).

## Status

`bm-replay` (SVM-direct execution against an in-memory account store) is paused. Its source files reference `crate::state::*` and `crate::geyser::*` modules that were extracted during the workspace split and not yet re-homed; no binary depends on it. Re-wiring it is the next code task before any SVM-driven binary can ship.

See `CLAUDE.md` for the full module map and engineering rules.
