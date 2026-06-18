# Run log: 2026-06-18 — `replay-tvu-ingest-connect`

Test of branch **`replay-tvu-ingest-connect`** (`7c37908 wire TVU shred ingest into replay`)
on the remote host `snapshot` (`152.53.86.48`, Debian, 12 vCPU EPYC 9645, 31 GiB RAM).

Branch was pushed to `origin`, checked out on the host (host's local-only `wip-rocksdb`
commits `400c6c0`/`b91dfb7` were left intact on that branch).

## Files

| File | What |
|------|------|
| `2026-06-18-build.log` | `cargo build -p bm --release` output |
| `2026-06-18-run1-default-gossiphost-FAIL.log` | Run with **default args** — crashes at phase 5 |
| `2026-06-18-run2-gossiphost-set-BOOT.log` | Run with `GOSSIP_HOST=152.53.86.48:8001` — boots fully |

## Result: ✅ boots end-to-end (with a caveat), 🐞 one default-args bug

### Build — OK
`Finished release in 22.66s` (incremental; the new `bm-replay` crate compiled cleanly).

### Store schema bump v1 → v2 (required full re-ingest)
The pre-existing 156 GB store at `~/.blockmachine/ledger/extracted/db` was schema **v1**;
this branch expects **v2**:
```
Error: schema version mismatch: on-disk 1, expected 2
```
Per decision, the v1 store was **deleted** and rebuilt from the local archive
(`snapshot-422012174-…tar.zst`, 119 GB + the 763 MB incremental — **no network download**):

| Phase | Time | Accounts |
|-------|------|----------|
| A (scatter) | 629 s | 1,146,099,814 across 450,140 append-vecs (~768 MB/s, ~1.82 M accts/s) |
| B (sort+dedup+SST+owner scatter) | 498 s | 1,131,507,972 (post-dedup) |
| C (owner SST) | 0 s | 256 account SSTs + 2 owner SSTs |

Incremental applied → `bank_slot=422039182`. Store opened cleanly.

### 🐞 BUG — default-args run crashes at phase 5
```
INFO bm: phase 5: starting TVU shred ingest
Error: Custom { kind: Other, error: "ContactInfo has no gossip socket — gossip not started?" }
```
**Root cause:** `bin/bm/src/cli.rs:37` defaults `gossip_host` to `0.0.0.0:0`.
`GossipTable::connect` → `ClusterInfo::gossip_contact_info(id, 0.0.0.0:0, …)` cannot record
that address (agave's socket sanitizer rejects an unspecified IP + port 0), so the node's own
`my_contact_info().gossip()` stays `None`. Phase 5 `bind_tvu`
(`lib/shred/src/socket.rs:32-38`) reads that to derive the advertised IP and errors out.

The gossip *service* still works with `0.0.0.0:0` (binds an ephemeral port, discovers peers via
entrypoints) — only the **self-advertised ContactInfo** lacks a gossip address. Net effect:
**`bm` cannot run TVU ingest with default args** — it requires `--gossip-host`/`GOSSIP_HOST`
set to a real `public_ip:port`. The crash also lands *after* the expensive store build, and the
message ("gossip not started?") is misleading since gossip is in fact up.

### ✅ Workaround run — boots fully
`GOSSIP_HOST=152.53.86.48:8001 RUST_LOG=info ./target/release/bm`:
- store reused instantly (`bank_slot=422039182`, 1,131,507,972 accounts — no re-unpack)
- leader schedule: `epoch=976 stake_walked=1,553,228 vote_with_stake=776 total_stake=4.279e17`,
  `SlotPubkeys size=24818` (slots `[422039182, 422064000)`)
- phase 5 OK: `TVU sockets bound and advertised  advertised=152.53.86.48:8000 sockets=8`
- self gossip entry advertised into mainnet CRDS (`Nodes: 3800`):
  `152.53.86.48 me | Gossip=8001 | TVU=8000 | ShredVer=50093`
- replay feed running:
  `bm_replay::feed: replay feed window current_slot=422039182 decoded_sets=0 entries_replayed=0`

### Caveat: 0 entries decoded — EXPECTED, not a bug
The snapshot slot `422039182` (taken May 25) is ~5 M slots behind the live tip. The prefilter
clamps `max_slot = bank_slot + 1024 = 422040206`, so every live shred is dropped as "too new".
The pipeline runs correctly; there is simply nothing in-range to decode.

**To exercise real decode/replay**, ingest a *fresh* snapshot (within ~1024 slots of tip):
remove `extracted/db` **and** the stale local archives in `~/.blockmachine/snapshots` so `bm`
discovers + downloads a current snapshot.

## Reproduce
```sh
ssh snapshot
cd /home/sol/prototype && git checkout replay-tvu-ingest-connect
cargo build -p bm --release
GOSSIP_HOST=<public_ip>:8001 RUST_LOG=info ./target/release/bm
```

## Suggested fixes
1. Either auto-detect the public IP (ip-echo, like agave) for `gossip_host`, or **fail fast at
   startup** with "pass --gossip-host <ip:port>" — before the multi-minute store build, not at
   phase 5 after it.
2. Reword the error in `lib/shred/src/socket.rs:36` — gossip *is* started; the ContactInfo just
   has no advertisable gossip address.
