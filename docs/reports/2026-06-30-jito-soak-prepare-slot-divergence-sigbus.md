# Mainnet host soak: lag divergence + SIGBUS death (2026-06-30)

An overnight Jito-ingress soak on `ssh snapshot` cold-started, **caught up to the
live tip and held `lag=0` for ~1h40m**, then **diverged** (replay fell behind the
cluster), bled lag monotonically for ~7 h, and finally **crashed with a Bus error
(SIGBUS)** when the on-disk store filled the root filesystem.

There was **no fidelity divergence** — `bankhash_mismatched=0` for the entire run
(75,863 slots reconciled). Both failures are storage-capacity problems, not
protocol problems. This report traces the run end-to-end and isolates the two
distinct root causes.

## TL;DR

- **Two stacked failures, one underlying cause (unbounded delta growth):**
  1. **Throughput regression at ~00:51 UTC** — `prepare_slot_ms` jumped **~90 ms →
     ~2,500 ms (27×)**, dropping replay from ~2.45 slots/s to ~2.1 while the cluster
     produced ~2.47, so lag grew without bound. The culprit is
     `gather_recent_timestamps` (driver.rs:1085): it reads **~2,000 vote accounts
     every slot** straight from the delta mmap, *unprotected by the W2 base read
     cache*. Once the growing delta blew past the box's **32 GB RAM**, those reads
     became ~2,000 cold-page disk faults per slot.
  2. **SIGBUS at 07:56 UTC** — the append-only delta grew to **419 GB** (no
     delta→base compaction exists), the base already consumed **513 GB**, and the
     1 TB root disk hit **0 bytes free**. The next 128 MiB segment extension
     (`Segment::create` → `set_len` + mmap, delta.rs:73) couldn't be backed →
     SIGBUS.
- **`bankhash_mismatched=0` throughout.** Fidelity was never in question.

## Setup

- Host: `ssh snapshot` (Nuremberg, `152.53.86.48`), **12 cores, 32 GB RAM, 1 TB
  root disk (`/dev/vda4`)**, no swap.
- Ingress: Jito ShredStream proxy → loopback `127.0.0.1:8001`;
  `bm --ingress jito --jito-bind 127.0.0.1:8001`, gossip on `:8002`.
- Launch: `/tmp/start-bm-jito-cold.sh`, log `/tmp/bm-jito-cold.log`.
- Run window: first replayed slot `429758078` at **2026-06-29 23:01 UTC** →
  crash slot `429834149` at **2026-06-30 07:56:14 UTC** ≈ **8h55m, ~76,000 slots**.

## Timeline (UTC)

| Phase | Time | Lag | What happened |
|---|---|---|---|
| Catch-up | 23:01 → 23:13 | 622 → **0** | Cold start, replay ~3–4/s beats tip, closes gap in ~12 min. |
| **Held the tip** | 23:13 → 00:50 | ~0 | ~1h40m locked at `lag=0`, replay ≈ tip ≈ 2.45/s. `prepare_slot_ms ≈ 90`. |
| **Divergence onset** | **00:51** | 0 → 58 → 118 | `prepare_slot_ms` jumps to ~2,500. Replay drops to ~2.1; tip holds ~2.47. |
| Steady bleed | 00:51 → 06:56 | 118 → ~4,700 | Replay averages ~2.15/s vs tip ~2.47/s; lag climbs monotonically. |
| Partial recovery | 07:00 → 07:55 | 4,700 → 3,848 | Replay claws back to ~2.6–2.8/s (one 3.87 spike), reels in ~850 slots. |
| **SIGBUS** | 07:56:14 | — | Disk 100% full; segment-extend mmap fault → Bus error, rc=135. |

The divergence inflection is sharp and exact:

```
00:49:50  lag=0    replay=2.49  tip=2.43   prep=87
00:51:52  lag=5    replay=2.24  tip=2.48   prep=~2400   ← turns over
00:53:55  lag=58   replay=2.11  tip=2.44   prep=2454
00:57:20  lag=113  replay=2.21  tip=2.40   prep=2241
```

## Evidence 1 — the regression is entirely in `prepare_slot`

Per-stage timing from the `replay feed window` log lines. Every stage except
`prepare_slot` stayed flat across the run; `svm_load_ms` (account loading on the
execute path) never degraded because the **W2 base read cache** (88% hit) shields
it:

| Field | Before 00:51 | After 00:51 |
|---|---|---|
| `prepare_slot_ms` | **~90** | **~2,000–2,900** |
| `svm_load_ms` | ~2,500–3,600 | ~2,500–3,600 (flat) |
| `execute_svm_ms` | ~10,000–12,000 | ~10,000–12,000 (flat) |
| `sanitize_verify_ms` | ~1,700 | ~2,000–3,400 (mild) |
| `apply_writes_ms` / `finalize_slot_ms` | ~400 / ~500 | ~450 / ~500 (flat) |

`prepare_slot` is a **per-slot serial phase** (no group execution in flight), so a
2.4 s regression there directly subtracts from throughput: at ~2.45 slots/s the
slot budget is ~400 ms of headroom over the cluster, and a +2.4 s serial tax wipes
it out.

## Evidence 2 — the mechanism: uncached vote-account reads vs. a 32 GB box

`prepare_slot` → `advance_sysvars` → `gather_recent_timestamps`
(`driver.rs:1085`) computes the stake-weighted timestamp estimate by reading
**every epoch-stake vote account** (~2,000 on mainnet) every slot:

```rust
epoch_stakes
    .par_iter()
    .filter_map(|(vote_pubkey, _)| {
        let overlay = store.get(vote_pubkey).ok()??;   // overlay→W2→delta→base
        let vote_account = VoteAccount::try_from(overlay.account).ok()?;
        ...
    })
```

The in-code comment even pins the healthy cost: *"~100 ms/slot of serial overhead
at mainnet's ~2k vote accounts"* — exactly the pre-00:51 `prepare_slot` baseline.

Why those reads are **unprotected** by the read cache (overlay.rs:147):

1. **Hot map** — a vote account is in the in-memory hot map only briefly; after the
   flush worker makes its slot durable, `mark_durable_and_evict` drops it. Most
   reads miss the hot map.
2. **W2 read cache** — only ever stores accounts read from the **immutable base**
   (`cache.store` is called solely on the base-read branch, overlay.rs:171), and
   it is **invalidated on every write**. Vote accounts are *re-written every slot*
   they vote, so their W2 entry is churned (write→invalidate→read→cache→write→…).
   Effectively every vote read is a W2 miss.
3. **Delta mmap** — so each of the ~2,000 reads resolves from the append delta's
   mmap'd 128 MiB segments.

The box has **32 GB RAM**; at the time of death the mmap'd store was **881 GB**
(462 GB base append-vecs + 419 GB delta). Page cache held ~19 GB — **~2 %** of the
mmap'd footprint. While `lag=0` held, the ~2,000 vote-account delta pages were
recently-written and resident, so reads were ~90 ms. As the delta grew past the
page-cache ceiling (~00:51), those reads turned into ~2,000 random **major page
faults** per slot → `prepare_slot` 90 ms → ~2,500 ms. The bimodal `prep` values
afterward (~130 ms vs ~2,900 ms) track whether the relevant segment pages happened
to be resident that interval.

`free`/`meminfo` at autopsy (≈3 h post-crash, store still on disk):

```
MemTotal 32 GB   MemAvailable 31 GB   Cached 18 GB     (page cache ≈ 2% of 881 GB mmap)
/dev/vda4 1007G  used 966G  avail 0  100%             (root disk full)
base 51G   delta 419G   accounts 462G   manifest 0.3G  (store = 932 GB on disk)
```

## Evidence 3 — the SIGBUS: delta growth filled the disk

Delta segment IDs: lowest alive `seg_000010`, highest `seg_005734`, **3,362 alive**.
So **~5,735 segments were ever allocated (~717 GB)** and **~2,373 were reclaimed by
`maybe_shrink` (~297 GB)** — shrink *was* working, but creation outpaced it,
netting **3,362 alive = 419 GB**.

Net retained ≈ **5.8 MB/slot** over ~76,000 slots. This is architectural, not a
shrink bug:

- The **base is immutable and never re-based/compacted**, so the delta must hold a
  *live* record for every distinct account touched since the snapshot. `maybe_shrink`
  (delta.rs:389) can only reclaim **dead** bytes (accounts overwritten *again*); it
  cannot evict the live working set.
- Secondary throttle: `run_flush_worker` calls `maybe_shrink` **once per 32 flushed
  slots** (overlay.rs:340, `SHRINK_INTERVAL_SLOTS=32`), reclaiming **at most one
  fully-drained segment** per call; a partially-dead segment repacks survivors into
  the active segment and frees nothing that pass (delta.rs:444).

With the base already at 513 GB on a 1 TB disk, only ~470 GB of headroom existed for
the delta. At ~5.8 MB/slot that headroom is exhausted after ~75–80k slots / ~8–9 h —
which is exactly when the run died. The fault site is `Segment::create` →
`file.set_len(capacity)` + `MmapOptions::map_mut` (delta.rs:73); on a full
filesystem the kernel cannot back the new pages → **SIGBUS** (rc=135 = 128+7). Since
this was a hard crash (not Ctrl+C), `persist_on_shutdown` never ran and no
`state.bin` checkpoint was written, so a restart re-extracts.

## A dashboard footnote (why metrics "kept showing" after death)

The Grafana tiles still displayed values hours after the crash. This is a
last-value-in-window artifact, not live data: Alloy scrapes `:9100`, which went down
at the SIGBUS; the big-stat panels use calc = "last non-null in range", so with a
12 h window they froze on the final pre-crash scrape (`replay_current=429834093`,
~56 slots behind the log's true last slot — those slots replayed between the last
scrape and the fault). The time-series panels flatline at the crash. Narrowing the
range to "Last 1 hour" shows **No data**.

## Root causes

1. **Unbounded append delta (primary, architectural).** No delta→base compaction
   means the store's live footprint grows with the distinct-account working set
   since the snapshot. On a fixed disk this guarantees an eventual SIGBUS during
   sustained replay, and on a RAM-constrained box it also drives the page-cache
   thrash behind the throughput regression.
2. **`gather_recent_timestamps` bypasses the read cache (the regression trigger).**
   ~2,000 uncached delta reads/slot in a serial phase convert memory pressure into a
   27× `prepare_slot` blowup — the specific mechanism that pushed replay below the
   cluster rate at 00:51.
3. **Hardware envelope.** 32 GB RAM vs an 881 GB mmap'd store is ~2 % cache
   coverage; 1 TB disk vs a 513 GB base leaves too little delta headroom for a long
   soak.

## Recommended fixes (in priority order)

1. **Cache or memoize the vote-timestamp scan.** Options, cheapest first:
   - Keep a resident `HashMap<vote_pubkey, (slot, timestamp)>` updated from the vote
     txs already harvested each slot (the oracle/`harvest_votes` path already parses
     them) instead of re-reading 2,000 accounts from the store. This removes the
     2,000 delta reads/slot entirely and is the highest-leverage change.
   - Failing that, route these reads through (or add) a dedicated small hot cache so
     they don't fault to the delta mmap.
2. **Delta→base compaction / re-base pass.** Fold the live delta into a fresh
   immutable base and reset the delta, bounding both disk and the mmap working set.
   This is the real fix for the SIGBUS class and mirrors agave AccountsDb
   flush+clean+shrink of storages. Until it exists, soak length is hard-capped by
   `disk - base` ÷ ~5.8 MB/slot.
3. **Operational stopgaps** for the next soak: bigger disk / smaller base footprint,
   raise `--read-cache-bytes`, and add a **disk-free-space guard** that triggers a
   clean `persist_on_shutdown` before `df` hits 0 (graceful stop + resumable restart
   instead of SIGBUS).

## Reproduction / verification pointers

- Lag trajectory: `grep "replay feed window" /tmp/bm-jito-cold.log` → `replay_lag_slots`,
  `replay_slots_per_sec`, `tip_slots_per_sec`.
- Stage breakdown: same lines → `prepare_slot_ms` vs `svm_load_ms` (prep balloons,
  load is flat).
- Crash: tail of `/tmp/bm-jito-cold.log` → `Bus error … rc=135 at … 07:56:14`.
- Store/disk: `df -h /`, `du -sh .../db/{base,delta,accounts}`, segment ID range in
  `.../db/delta/`.
</content>
</invoke>
