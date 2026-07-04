# Soak observation: shred-window lock-contention death-spiral (2026-07-04)

A ~24 h Jito-ingress soak on `wip @ ecf280e` (the bounded-delta line merged into
the nightly). **The soak's primary goal — validate the bounded slab/free-list
delta over a long run — PASSED.** It also surfaced a *separate*, pre-existing
liveness defect in the shred window that has nothing to do with storage: replay
fell from the tip to **~101,900 slots behind** in a self-reinforcing throughput
collapse.

**This was NOT a fidelity divergence.** `bankhash_mismatched = 0` the entire run
(112,318 oracle-reconciled slots). The replayer stayed bit-faithful to agave; it
just stopped keeping *pace* with the cluster. The run ended in a **clean Ctrl+C**
(`store checkpoint persisted (clean exit) bank_slot=430592896`), not a crash or
OOM — it is resumable.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GiB RAM**,
  single virtual disk (`vda4`), no swap.
- **Ingress:** Jito ShredStream loopback (`--ingress jito --jito-bind
  127.0.0.1:8001`), `GOSSIP_HOST=152.53.86.48:8002`.
- **Build:** `wip @ ecf280e` (bounded slab/free-list delta + jump-table fix +
  turbine-to-tip spool).
- **Run:** launched 2026-07-03 07:44:14 UTC from a wiped disk; clean exit
  2026-07-04 07:59:47 UTC (~24 h 15 m). Log `/tmp/bm-jito.log`.
- **Clocks:** all times UTC.

## Primary result — bounded slab/free-list delta: PASS

The delta is exactly what the design promised, and the append-only delta's 419 GB
SIGBUS failure mode **did not recur**. Live gauges mid-soak:

| Gauge | Value | Meaning |
| --- | --- | --- |
| `bm_overlay_delta_capacity_bytes` | **5.27 GB** | plateaued (vs unbounded 419 GB) |
| `bm_overlay_delta_alive_bytes` | 2.06 GB | live set |
| `bm_overlay_delta_occupied_slot_bytes` | 2.81 GB | occupied slabs |
| `delta_reused_allocations / allocations` | 332.3M / 336.4M = **98.8%** | free-list slot reuse |
| `bm_overlay_delta_read_retries_total` | **0** | no epoch/generation reader retries |
| `bm_overlay_delta_pending_free_bytes` | 36 KB | negligible |
| `bm_overlay_delta_segments` | 199 | bounded segment count |
| base read cache hit / miss | 1.19B / 273M = **81.3%** | W2 cache healthy |

Capacity plateaued toward the live set, slot reuse held ~99%, zero reader retries,
zero SIGBUS. **The bounded delta is validated over 24 h / 112 k slots.**

## The collapse

Replay held the tip cleanly for the first ~6 h, then entered a gradual,
self-reinforcing throughput collapse. Hourly samples:

| Time (UTC) | replay_lag_slots | replay slots/s | window span | window bytes |
| --- | --- | --- | --- | --- |
| 07-03 08–13 | **0** | ~2.5 | 2–72 | <250 MB |
| 07-03 14 | 25 | 2.1 | ~70 | ~115 MB |
| 07-03 15 | 1,101 | 1.89 | 330→731 | 0.4→1 GB |
| 07-03 18 | 4,316 | 1.56 | 6,167 | 8 GB |
| 07-03 19 | 8,400 | 1.37 | 10,803 | 14 GB |
| 07-03 20:16 | 15,033 | 0.62 | 14,143 | **>16 GiB cap** |
| 07-03 22 (peak) | ~30k | 0.31 | **31,342** | **37 GB** |
| 07-04 05 | 86,120 | 0.36 | ~24k | ~29 GB |
| 07-04 07 | ~96k | 0.08–0.4 | 21,704 | 27 GB |
| 07-04 07:59 (exit) | **101,917** | (bursty ~2.2) | 20,301 | 25 GB |

The dominant cost is **`take_slot` (shred-window deshred/read)**, which scaled with
window size while SVM execute stayed normal:

| Time | take_slot_ms (per interval) | svm_load_ms | note |
| --- | --- | --- | --- |
| 07-03 08–14 | 114–193 | 2–11 k | healthy |
| 07-03 15 | 427 | 2.7 k | 2× |
| 07-03 18 | 950 | 2.7 k | 5× |
| 07-03 20 | 4,663 (6 slots) | 0.78 k | 24× |
| 07-04 05 | 7,401 (4 slots) | 0.43 k | ~40× |

## Root-cause analysis — a two-amplifier positive-feedback instability

Sustained replay ran at ~2.5 slots/s — **exactly the cluster's ~2.5/s production
rate, with near-zero catch-up margin.** The system is metastable at the tip: any
perturbation (a `tip_slots_per_sec` spike to ~2.66, a heavy slot, an `svm_load`
burst) opens a small gap. Once the gap opens, the on-disk shred window must retain
a wider `[root, tip]` span, and **two size-of-window amplifiers turn the small gap
into a collapse:**

**Amplifier 1 — O(N) work under the single window mutex.** The window is one
`Arc<Mutex<WindowInner>>` (`window.rs:32`). Every 100 ms (`REPAIR_TICK`,
`repair.rs:52`) the repair thread calls `repair_targets` (`repair.rs:621`), which
**scans all `inner.slots` under the lock** — two full iterations to build the
`wanted`/parent-backfill sets (`window.rs:392-413`) — O(N) in the window span N.
The gauge readers add ~6 more O(N) scans per interval (`incomplete_slots`,
`complete_slots_above_root`, `span_slots` at `window.rs:227/241/251`, called twice
each from `decode.rs:99-106`). As N grew 20 k→31 k, these scans lengthened and
**serialized against `take_slot`/`insert_payload`** on the same lock — so
`take_slot`'s measured wall-time is dominated by *waiting for the lock*, not by its
own disk reads.

**Amplifier 2 — page-cache eviction.** The shred window is disk-backed
(`append_payload` → `BufWriter<File>`; `read_payloads` re-reads off disk,
`window.rs:900`). With no explicit RAM buffer, reads rely on the OS page cache. At
27–37 GB the window exceeds the 31 GiB box (RSS ~24 GB during the run), so
`read_payloads` faults to **cold disk**, contending with repair's continuous shred
writes on the single `vda`.

Together: gap → wider span → slower `repair_targets`/gauge scans under the lock +
colder disk reads → slower `take_slot` → lower throughput → wider span. **No
restoring force.** The `--shred-disk-cap` (16 GiB) cannot help: it correctly
refuses to evict slots above the replay root (`window.rs:769-809`,
`disk_cap_never_evicts_above_root`), so it just tolerates unbounded overage and
warns. **Disk *space* is not the problem — 388 GB stayed free the whole run.** The
27 GB is a *memory-fit* and *lock-contention* problem, not a capacity one.

## Code suspects (ranked)

1. **`window.rs:392-413` `repair_targets` O(N) scan under the window lock**, driven
   every 100 ms (`repair.rs:52,621`). Primary lock-contention amplifier.
2. **O(N) gauge readers** `window.rs:227/241/251` called from `decode.rs:99-106`
   (~6 whole-map scans per log interval, under the lock).
3. **Single coarse `Arc<Mutex<WindowInner>>` (`window.rs:32`)** spanning metadata
   *and* disk I/O, so target-selection blocks `take_slot`.
4. **`window.rs:900` `read_payloads`** — disk-backed, no RAM residency, page-cache
   dependent; `File::open` per distinct segment per call.
5. **Zero throughput margin** — steady replay ≈ cluster rate on 12 cores, so the
   system is metastable and has nothing to absorb a perturbation.

## Fix direction

The fix is **not** capping or bounding the spool (ample disk; spool-to-tip is
intentional). It is to remove both amplifiers and add a restoring force. The
architecture is specified in
[`docs/design/frontier-anchored-shred-ring.md`](../design/frontier-anchored-shred-ring.md):

- **Frontier-anchored resident ring (RAM Zone H `[frontier, frontier+K]`)** — the
  replay working set is always RAM-resident, so `take_slot` never faults; kills
  amplifier 2.
- **Incremental O(1) window index** — `repair_targets` + gauges operate over the
  bounded working set, not an O(N) scan under the lock; kills amplifier 1.
- **Repair aligned to the resident window** (Zone H first, leftover budget
  pre-completes the lead) — repair fixes what replay eats next, not slots far in
  the future.
- **Disk = prefetch overflow for the far-ahead lead (Zone C)** — promotion is a
  K-ahead prefetch off the hot path; disk-write slowness is the natural
  back-pressure that sheds far-ahead turbine, never the working set.
- **Throughput margin (W3/W5, `agave-parity-throughput.md`)** — the separable lever
  that keeps steady replay > cluster so lag self-heals to 0.

## Early-warning signals for the next soak

Watch these to catch the spiral *before* it runs away:

- `bm_replay_take_slot_ns_total` rate rising above ~200 ms/slot.
- `bm_shred_window_span_slots` climbing past a few thousand.
- `bm_replay_slots_per_sec < bm_tip_slots_per_sec` sustained for more than a few
  minutes (the gap is opening; there is no restoring force today).
- `bm_shred_window_bytes` approaching RAM size (page-cache eviction onset).
</content>
</invoke>
