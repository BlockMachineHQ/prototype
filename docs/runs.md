# bm — run tracking

Per-run record of end-to-end `bm` invocations against real mainnet snapshots. Captured from operator screenshots; numbers are read off the structured `tracing` lines, not synthesised. Goal: catch drift / regressions across iterations and pin down anomalies that survive multiple runs.

Add a new `## Run RNNN` section per run. Reuse the schema. If a metric isn't captured in the screenshot, write `—` instead of guessing.

## Open questions

- [ ] **`vote_with_stake=759` vs ~1.8–2k expected active mainnet validators.** Reproduces deterministically across R001 (cold) and R002 (warm) — same snapshot, same number. Suspect the warmup approximation in `bin/bm/src/leaders.rs` (Spike #12 memory) over-filters delegations still warming up at `clock_slot=421211337`. Worth a `grep` for the predicate and a sanity-check against agave's leader-schedule selection criteria.
- [ ] **Phase B/C and `bulk_load` wall-times not captured in R001.** Next cold run, scroll back further or `tee` to a file so we have the full A→B→C→bulk_load breakdown.

## Host baseline (`152.53.86.48`)

- Debian 13, kernel 6.12.88, 12-core @ 2.30 GHz
- 31.3 GiB RAM, 1.0 TiB vda4 (data disk)
- Network: `eth0` on default gateway, RPC/TVU public on `152.53.86.48`

---

## Run R001 — 2026-05-23 cold start (mainnet)

**Type:** cold — no archive, no rocksdb store
**Cmd:** `cargo run -p bm` (default flags)
**Snapshot:** `bank_slot=421211337`, `epoch=975`, `unix_ts=1779370176`

### Phase timing

| Phase | Wall time | Notes |
|---|---|---|
| 1: snapshot acquisition | — | full path: gossip discover → fetch → unpack |
| 1.A: av scatter (`bm_snapshot::av`) | **657 s** (~11 min) | 426,116 av files, 1,163,775,784 B (~1.16 GB), `mb_per_s=85`, `accts_per_s≈1.77 M` |
| 1.B+C: sort + SST + owner scatter | — | not captured; "phase B starting" logged at A-end |
| 1.D: `bulk_load` into rocksdb | — | not captured |
| 2: re-join gossip for TVU | — | observed later; same path as R002 (~6 s) |
| 3: leader schedule | <1 s | sysvar reads + 2× owner_scan + build |
| 4: TVU bind | ~25 ms | 8 sockets, SO_REUSEPORT, advertised `152.53.86.48:8000` |

### Ingest counters

| Counter | Value |
|---|---|
| accounts in store | **1,139,313,492** (1.14 B) |
| av_count (Phase A done) | 426,116 |
| total bytes scattered | 1,163,775,784 (~1.16 GB) |

### Leader schedule fingerprint

| Counter | Value |
|---|---|
| `stake_accounts` | 1,557,054 |
| `stake_decoded` | 1,557,047 |
| `vote_in_store` | 6,812 |
| **`vote_with_stake`** | **759** ⚠️ |
| `vote_rejected` | 89 |
| `total_stake` | 4.2486e16 lamports (~42.49 M SOL) |
| `SlotPubkeys` size | 420,663 |
| schedule range | `[421211337, 421632000)` (rest of epoch 975) |

### Resources

| Metric | Value |
|---|---|
| Peak RES | **13.7 GB** during Phase A scatter |
| Steady RES (post-snapshot) | **4.3 GB** |
| VIRT (steady) | 8.2 GB |
| Threads (steady) | ~75 |
| CPU iowait events | 3× CRITICAL during Phase A (05:07, 05:17, 05:47 UTC) |
| Disk R/s (post-snapshot) | ~163 MB/s (rocksdb reads) |
| Load avg (post-snapshot) | 2.30 on 12c |

### Notes

- First fully-unattended end-to-end cold run from gossip → TVU on mainnet.
- No panics; ~1h49m of TVU ingest observed before screenshot.
- Phase A scatter is disk-bound: the 8-deep crossbeam channel between `unpack.rs` producer and writer caps both at ~85 MB/s, which is by design (32 MiB buffered ceiling).

---

## Run R002 — 2026-05-23 warm start (same host, store reuse)

**Type:** warm — rocksdb store from R001 reused at `<ledger_dir>/extracted/db/`
**Cmd:** `cargo run --release --bin bm -- --peer-discovery-timeout 480 --peer-discovery-target 1000 --gossip-host 152.53.86.48:8001`
**Snapshot:** identical to R001

### Phase timing

| Phase | Wall time | Notes |
|---|---|---|
| 1: probe + open store | **~1 s** | "rocksdb store populated; skipping gossip + download + unpack" |
| 2: re-join gossip for TVU | **~6 s** | CRDS populated 0 → 1,145 peers in 5.99 s (target=1000) |
| 3: leader schedule | <1 s | identical fingerprint to R001 |
| 4: TVU bind | ~25 ms | 8 sockets, advertised `152.53.86.48:8000` |
| **Total cmd → TVU running** | **~8 s** | |

### Leader schedule fingerprint

Identical to R001 — `vote_with_stake=759`, `vote_rejected=89`, `SlotPubkeys size=420663`. Confirms determinism from the snapshot input.

### Notes

- Validates the `<ledger_dir>/extracted/db/` reuse short-circuit in `bin/bm/src/main.rs` phase 1.
- CRDS reach 1,000-target in ~6 s — peer-discovery is not the bottleneck on warm restarts.
