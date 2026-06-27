# Mainnet soak: parallel-spool bootstrap (2026-06-20)

> **Historical record.** The bootstrap + **8398-slot, zero-mismatch fidelity**
> result below stands. The **throughput** conclusions ("0.57 sl/s", "~5× too slow",
> "never converges") are **superseded**: the later catch-up work
> (`docs/design/agave-parity-throughput.md`) raised replay to a steady ~2.1–2.3 slots/s
> via a dependency-level parallel scheduler, and the repair-gap / turbine-clip
> deadlocks were addressed. Read this as a point-in-time snapshot of the
> pre-scheduler state, not current status.

First end-to-end mainnet host run of the **parallel snapshot-download + turbine
spool** bootstrap (commit `a69aff7`, `feat(bootstrap): parallel snapshot download
+ turbine spool`). The bootstrap and bank-hash fidelity landed clean; the run
then surfaced a hard **replay-throughput** ceiling that makes sustained catch-up
infeasible on the current box. This is the write-up of what was measured and why.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GB RAM**, single
  virtual disk (`vda`). This is the README's stated design point.
- **Command** (fresh state, full wipe → forces the network-fetch path that
  exercises the spool):
  ```sh
  env RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn \
    target/release/bm --gossip-host 152.53.86.48:8001 \
    --peer-discovery-timeout 480 --peer-discovery-target 1000
  ```
- **Note on clocks:** bm logs are **UTC**; the metrics sampler used local **CEST
  (UTC+2)**. Times below are UTC unless marked.

## Bootstrap — clean

| Phase | Duration | Result |
| --- | --- | --- |
| Discovery + download | ~19 min | full snapshot 115,556,875,878 B (~115 GB) @ ~101 MB/s avg (peak ~116); incremental 1.1 GB in ~9 s |
| Unpack | ~19 min | store ready 12:19:00; **accounts = 1,124,552,698**, `bank_slot = 427716285` |
| **Hand-off** | 12:19:05 | **spool seed = 4417 slots** harvested; replay started immediately on the warm window |

The parallel spool worked exactly as designed:

- Gossip stayed alive past discovery; `start_spool` bound TVU + an RPC-bracketed
  leader schedule **before** `fetch`, and the tip tracker slid the prefilter
  window every ~30 s through the whole download+unpack.
- During bootstrap, shred reception stayed clean: `prefilter discarded=0`,
  `sigverify_failed=0` (kept-rate ≈ 1.0, the RPC leader map matched the cluster),
  ~6–11 slots completing per 5 s.
- At store-ready the warm window was handed to the seeded replay feed — **no cold
  ~74k-slot repair**; the seed gap collapsed to ~tens of slots.

## Fidelity — the headline win

Replay reconciled every computed bank hash against the cluster vote oracle:

```
bankhash_matched   = 8398
bankhash_mismatched = 0
bankhash_cluster_only = 0
```

**8398 consecutive post-snapshot slots, zero bank-hash mismatches** — ~15× the
prior 549-slot record noted in `CLAUDE.md`. Bootstrap + fidelity are validated.

## Catch-up — where it broke

Replay ran **12:19:22 → 16:24:43** (~4 h 05 m), advancing `427716285 → 427724690`
= **8405 slots**, then stalled. Per-slot timing (from the `slot replayed` log
lines):

| Metric | Value |
| --- | --- |
| Mean | **1.752 s/slot → 0.57 sl/s** |
| Max | 5.5 s/slot |
| Mean tx/slot | 1201 |
| Fixed overhead (empty slot) | ~0.12 s |
| Heavy slots (tx > 1200) | mean 2.262 s, 1359 tx → **1.66 ms/tx** |

Per-slot time scales linearly with tx count, so the cost is **per-transaction
work, not fixed overhead**: **~600 tx/s**. Mainnet produces ~2.5 sl/s ≈ ~3000
tx/s, so replay is **~5× too slow to break even** — lag grew monotonically from
the very first slot and was never going to converge.

## Root cause: serial cold account-loads (disk-bound)

The replay path executes **one PoH entry's batch at a time**
(`lib/replay/src/feed.rs:398` → `driver.execute`), and inside
`load_and_execute_sanitized_transactions` (`lib/replay/src/driver.rs:550`, under
the `processor` Mutex) the SVM **loads every account serially** through
`StoreCallback` → `OverlayStore` → RocksDB.

- The store is **167 GB on disk**; only **~15 GB sits in page cache** (31 GB RAM
  box), so the read working set can't be resident.
- Heavy slots load ~5–13k accounts each, **serially**, mostly **cold** → sub-ms
  RocksDB disk reads × thousands/slot ≈ the observed ~1.7 s/slot.
- 12 cores, ~8 free after gossip — replay is **not** CPU-starved; it is
  **account-load / disk-latency bound**.

This is the fundamental finding: **the box is undersized for mainnet replay and
the loader is serial.** Real validators run 256 GB+ RAM so the account set is
largely cached.

## The hard stall (secondary): catch-up plumbing deadlocks

Once replay fell far enough behind, three deferred-milestone gaps turned "slow"
into "stopped":

1. **Turbine clipped.** The prefilter window is `[root, root+1024]`; once lag
   exceeded 1024, 100% of live shreds were discarded (`prefilter ... kept=0`), so
   bm became fully repair-dependent. (Deferred: tip-tracker-through-catch-up /
   monotonic `max_slot`.)
2. **Repair went idle.** Healthy until **16:35** (≤226 verified peers, 5–6k
   requests/tick while hot). When replay stalled at `427724690`, the next needed
   slot `427724691` was a contiguity **gap sitting below 128 already-completed
   buffered slots** — a shape `repair_targets` does not emit a target for. With no
   targets, repair stopped requesting → `pings=0` → verified peers aged out
   226 → 14 → 0. Permanent deadlock.
3. **Gossip dominates the machine.** ~25 CPU-hours across ~10 `solGoss` threads —
   the CRDS-leak path knowingly reintroduced by keeping gossip alive through
   download+unpack — plus a `solBlockMShredS` thread burning ~90% sigverifying
   turbine that is then 100% discarded.

### Causal chain

slow serial cold-load replay (0.57 sl/s) → lag grows past 1024 → turbine clipped
→ repair-only → repair hits the gap-below-completed-slots blind spot → repair
idles, peers decay → **hard stall**. At ~15 h the process was still up
(RSS 9.1 GB) with lag ~133k slots (~14.8 h) and growing at cluster pace.

## Fix directions, ranked by leverage

1. **Replay throughput (the real blocker).**
   - **Parallelize account loading** — load a batch's accounts concurrently
     instead of serial gets; the direct attack on 1.66 ms/tx.
   - **Grow the read cache** — bump the RocksDB block cache and/or add a
     read-through LRU; `max_hot_accounts = 1M` only caches *writes*, not the read
     working set.
   - **More RAM / NVMe** — the durable fix for a 167 GB working set; on 31 GB it
     stays disk-bound.
2. **Don't clip turbine during catch-up** — monotonic `max_slot` /
   tip-tracker-through-catch-up so bm keeps ingesting live while repair backfills.
3. **Repair forward-gap targeting** — emit a target for the contiguity gap at
   `root+1` even when higher slots are already complete, so repair stays alive
   when replay is the laggard.
4. **Gossip cost** — the CRDS leak/CPU is the long-run tax of keeping gossip up;
   shutting it down post-hand-off (as the serial path did) trades catch-up reach
   for stability.

## Bottom line

The parallel-spool milestone met its goals — warm hand-off (seed = 4417, instant
replay start) and bit-faithful replay (8398 slots, 0 mismatches). The open work is
**sustained real-time catch-up**, which is currently throughput-bound: replay must
get ~5× faster (parallel/cached account loads, or more RAM) before the catch-up
plumbing (turbine-clip + repair-gap fixes) is worth hardening.

## Artifacts (on the host)

- `~/bm-run.log` — full run log (UTC).
- `~/bm-metrics.tsv` — 60 s metric samples (local/CEST timestamps).
- `~/bm-measure.sh`, `~/bm-sampler.sh`, `~/bm-slottime.sh` — the measurement
  scripts (log-scrapers from before the Prometheus `/metrics` endpoint landed;
  superseded by it and no longer kept in-tree).
