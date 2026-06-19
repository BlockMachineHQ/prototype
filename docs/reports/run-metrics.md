# bm — run tracking

Per-run record of end-to-end `bm` invocations against real mainnet snapshots. Captured from operator screenshots; numbers are read off the structured `tracing` lines, not synthesised. Goal: catch drift / regressions across iterations and pin down anomalies that survive multiple runs.

Add a new `## Run RNNN` section per run. Reuse the schema. If a metric isn't captured in the screenshot, write `—` instead of guessing.

## Open questions

- [ ] **Low `vote_with_stake` persists across snapshots.** R001/R002 report `vote_with_stake=759` at `clock_slot=421211337`; R003 reports `vote_with_stake=776` at `clock_slot=422039182`. This is no longer just "same snapshot, same number" determinism. Suspect the warmup approximation in `bin/bm/src/leaders.rs` (Spike #12 memory) over-filters delegations still warming up. Worth a sanity-check against agave's leader-schedule selection criteria.
- [ ] **Phase B/C and `bulk_load` wall-times not captured in R001.** R003 captures Phase B/C (`elapsed_s=507`) and RocksDB open+bulk-load (~6 s), but R001 still lacks the full A→B→C→bulk_load breakdown.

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

---

## Run R003 — 2026-05-25 cold start (mainnet, full + incremental)

**Type:** cold — archive fetch + full/incremental extract + rocksdb store build
**Cmd:** `target/release/bm` (exact flags not captured)
**Snapshot:** `full_slot=422012174`, `incremental_slot=422039182`, effective `bank_slot=422039182`, `epoch=976`, `unix_ts=1779700639`

### Phase timing

| Phase | Wall time | Notes |
|---|---|---|
| 1: snapshot acquisition | — | fetch start not captured; download tail shown at 95.0% → 99.8%, ~287.6 MB/s, `written=119097148448` |
| 1.A: full + incremental extract / av scatter | **611 s** (~10 min 11 s) | `archives=2`; `av_count=450140`, `total=1146099814`, `accts_per_s=1875777`; incremental archive identified `bank_slot=422039182` |
| 1.B+C: sort + dedup + owner scatter | **507 s** (~8 min 27 s) | `total_accounts=1131507972`, `accounts_ssts=256`, `owner_ssts=2` |
| 1.D: rocksdb open + `bulk_load` | **~6 s** | `ssts ready` at 09:44:10.803Z, `snapshot store ready` at 09:44:17.265Z |
| 2: re-join gossip for TVU | **~10 s** | CRDS populated 0 → 1,037 peers, target=1,000 |
| 3: leader schedule | **~290 s** (~4 min 50 s) | dominated by stake owner scan; `phase 3` at 09:44:27.600Z, `leader schedule built` at 09:49:17.972Z |
| 4: TVU bind | **<1 s** | 8 sockets, advertised `152.53.86.48:8000` |
| **Snapshot pair ready → TVU running** | **~23 min 47 s** | 09:25:30.498Z → 09:49:17.980Z |

### Incremental snapshot check

| Check | Value |
|---|---|
| Full slot | `422012174` |
| Incremental slot | `422039182` |
| Incremental advance over full | **27,008 slots** |
| Archives extracted | **2** |
| Store bank slot after extract | **422039182** |
| Result | **Bootstrap incremental path works**: the effective store slot is the incremental slot, not the full slot |

### Ingest counters

| Counter | Value |
|---|---|
| accounts in store | **1,131,507,972** (1.13 B) |
| av_count (Phase A done) | 450,140 |
| account rows before dedup | 1,146,099,814 |
| dedup delta | 14,591,842 |

### Leader schedule fingerprint

| Counter | Value |
|---|---|
| `stake_accounts` | 1,553,228 |
| `stake_decoded` | 1,553,221 |
| `vote_in_store` | 6,813 |
| **`vote_with_stake`** | **776** ⚠️ |
| `vote_rejected` | 89 |
| `total_stake` | 427,921,196,648,199,246 lamports (~427.92 M SOL) |
| `SlotPubkeys` size | 24,818 |
| schedule range | `[422039182, 422064000)` (rest of epoch 976) |

### Comparison against R001/R002

| Metric | R001 cold | R002 warm | R003 cold + incremental |
|---|---:|---:|---:|
| effective `bank_slot` | 421,211,337 | 421,211,337 | **422,039,182** |
| accounts in store | 1,139,313,492 | same as R001 | 1,131,507,972 |
| Phase A scatter | 657 s | skipped | **611 s** |
| Phase B/C | — | skipped | **507 s** |
| CRDS to target | — | ~6 s | **~10 s** |
| leader schedule path | <1 s captured | <1 s captured | **~290 s captured** |
| `vote_with_stake` | 759 | 759 | **776** |
| `SlotPubkeys` size | 420,663 | 420,663 | **24,818** |

### Notes

- R003 validates the bootstrap-only incremental design: a compatible full + incremental pair was fetched, both archives were extracted, and the store opened at `bank_slot=422039182` rather than the full snapshot's `422012174`.
- Incremental application is not enough, by itself, to make TVU fresh at startup. The bank sysvar timestamp (`2026-05-25T09:17:19Z`) is ~32 min behind `TVU shred ingest running` (`2026-05-25T09:49:17Z`), so a `bank_slot + 1024` prefilter window is still likely behind live shreds.
- `SlotPubkeys size=24818` is expected for this snapshot position: the bank slot is near the end of epoch 976 (`epoch_end=422064000`), leaving only 24,818 slots in the current epoch.
