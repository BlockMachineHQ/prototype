# Soak: frontier-anchored shred ring PASSES; repair-only survives a Jito crash (2026-07-05)

> **Metric-name correction (2026-07-15):** the resident-slot gauge named below
> as `bm_shred_resident_slots` is `bm_shred_zone_h_resident_slots` in the
> artifact and current metric surface. The measured value and conclusion are
> unchanged.

> **Corrections (2026-07-13,
> `2026-07-13-full-implementation-audit.md`):** (1) bm's repair is **not** "a
> verbatim agave port" — it is a faithful subset (wire format + sign-then-splice
> match agave and are test-pinned) that omits agave's block-id/duplicate-version
> protocol and ancestor-hash service (P0-10). (2) `mismatched=0` below means zero
> mismatches among **oracle-reconciled** slots on that build; it does not prove
> canonical coverage of every replayed slot (P0-1 — slots can seal without ever
> reconciling). (3) The soak also never exercised the ring's disk spill/promotion
> tier (`window_bytes=0` throughout). The liveness result — no death-spiral,
> repair-only carrying the full ingest load — stands unchanged.

A ~19 h Jito-ingress soak on `wip @ b5c0288` (the frontier-anchored resident shred
ring, `70fbede`). **The soak's primary goal — validate that the resident ring kills
the 2026-07-04 shred-window death-spiral — PASSED.** It also, unplanned, exercised
two independent stress events the ring came through cleanly:

1. A **7,858-slot throughput-parity lag excursion** (heavy-traffic region, replay
   briefly below cluster pace) — the exact condition that triggered the 2026-07-04
   death-spiral. **The ring did not spiral; it never spilled to disk and never
   faulted.**
2. A **total loss of primary ingress** — the external Jito ShredStream proxy
   crashed mid-soak — after which **repair-only** carried the chain forward ~103k
   slots, absorbed the lag peak, and drove replay back to `lag=0` at the confirmed
   tip.

**Fidelity held absolutely: `bankhash_mismatched_total = 0` across 170,989
oracle-reconciled slots** (and counting — the soak is still running at write time).

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GiB RAM**, no swap.
- **Ingress:** Jito ShredStream loopback (`--ingress jito --jito-bind 127.0.0.1:8001`),
  `GOSSIP_HOST=152.53.86.48:8002`; steady-state repair coexisting.
- **Build:** `wip @ b5c0288` (`70fbede` resident shred ring), default
  `--shred-ram-slots 8192`, `--shred-ram-bytes 10 GiB`, `--read-cache-bytes 2 GiB`.
- **Run:** launched 2026-07-04 12:20 UTC from a wiped disk; **ongoing** ~19 h 20 m as
  of 2026-07-05 07:42 UTC. Log `/tmp/bm-jito.log`.
- **Clocks:** all times UTC.

## Primary result — the resident shred ring: PASS

The ring is exactly what the design promised. Live gauges, sampled throughout the
run *including the 7.8k-slot lag peak and the ~103k-slot repair catch-up*:

| Gauge | Value | Meaning |
| --- | --- | --- |
| `bm_shred_window_bytes` | **0** | **zero disk spill** — the whole working set stayed RAM-resident |
| `bm_shred_prefetch_faults_total` | **0** | replay never blocked on a disk read at the frontier |
| `bm_shred_resident_bytes` | ~1.9–3.6 MB | bounded resident set (a handful of near-frontier slots) |
| `bm_shred_resident_slots` | ~2 (at tip) | shrinks to the working set at the tip |
| `bm_shred_promotions_total` | 0 | no overflow→resident promotions needed (never overflowed) |

Contrast the 2026-07-04 death-spiral, where `take_slot` (disk-backed deshred/read)
scaled with total lag, the single window `Mutex` serialized O(N) `repair_targets`
scans every 100 ms, and a 27–37 GB on-disk window blew past the 31 GiB box into
page-cache eviction — replay collapsed to ~102k slots behind. **None of that
recurred.** Under an even deeper stress (a 7.8k-slot excursion *plus* a repair-only
103k-slot forward pull), `take_slot` stayed ~2 ms/slot, resident bytes stayed in the
low megabytes, and the frontier drained cleanly. The two spiral amplifiers
(O(N)-under-lock scans, disk-page eviction) are removed by construction: the RAM ring
holds `[frontier, frontier+K]`, the window index is incremental/O(1), and disk is
prefetch-overflow only.

## Event 1 — the throughput-parity lag excursion (not the ring, not the crash)

The lag was a **heavy-traffic throughput excursion**, and — importantly — it **began
~14:17 UTC, roughly 5 h before the Jito crash** (19:36 UTC). It was not caused by the
crash; repair-only merely carried its back half. `replay_lag_slots` (= vote-tip −
frontier) timeline:

```
12:20  soak start; bootstrap catch-up 690 → 0 by 12:55
12:55–13:57   at tip, lag 0–42            (healthy, Jito alive)
14:17  lag starts climbing steadily (~+450/20 min): 351 → 1179 → 2513 → …
19:36  Jito proxy crashes; lag ~6400 mid-climb; repair-only from here
23:09  PEAK lag 7,858
23:09–04:15   steady recovery 7,858 → 0   (repair-only; replay > cluster in the lighter region)
04:15+ at tip, lag 0 (occasional 5–8), held through 07:42
```

Interpretation: during the sustained heavy-traffic region, replay ran slightly below
cluster production (the known execute-path parity margin — realized ~2.5–3× of a
~3.7× DAG ceiling), so lag accumulated; when traffic lightened, replay ran above
cluster and the gap closed. This is the **W3/W4/W5 throughput headroom**
(`docs/design/agave-parity-throughput.md`), not a fidelity, ring, or ingest defect.
The critical point for *this* soak: an excursion of this size is precisely what
killed the old window, and the ring absorbed it without spilling.

## Event 2 — Jito proxy crash; repair-only holds the tip

At **19:36 UTC** the external `jito-shredstream-proxy` aborted with a glibc
`corrupted size vs. prev_size` (heap corruption **inside the proxy**, unrelated to
`bm`). It ran under a bare tmux session with **no supervision**, so it did not
restart. Consequences and `bm`'s response:

- `bm_ingest_live_tip_slot` froze at **430798583**; `tip_slots_per_sec` (live-edge
  rate) went to **0**. Push-ingest was gone for the remaining ~12 h.
- **Repair took over 100% of ingest.** It pulled every shred above 430798583
  (~103k slots) over UDP from the ~3,200-peer verified pool: `repair_requests_total`
  ~259M, `requests_expired` ~70M, `in_flight` ~5–8k/tick, `request_errors=0`,
  `window_errors=0`, `nonce_mismatches=0`.
- The forward target is driven by the **gossip-vote tip proxy** (`bm_tip_slot`) +
  fork-choice frontier probe, not the (now-frozen) live-tip gauge, so repair kept
  fetching ahead of the frontier and the chain advanced normally.
- Net: `bm` **lost its primary ingress and never lost the tip** — repair-only closed
  the 7.8k-slot lag and has held `replay_lag_slots = 0` at the confirmed tip since
  04:15 UTC.

This is a strong robustness result: the repair subsystem (a verbatim agave port) is
not a bottleneck even when carrying the *entire* ingest load plus a multi-thousand
-slot catch-up.

## Fidelity

`bm_bankhash_mismatched_total = 0` and `bm_bankhash_cluster_only_total = 0` across
**170,989** oracle-reconciled slots, spanning both stress events. The vote oracle
confirmed every computed bank hash against the hashes carried in replayed votes. No
divergence, no skip, no halt.

## Conclusions

1. **The frontier-anchored resident shred ring is validated.** It met its bar — kill
   the death-spiral — under a stress deeper than the one that motivated it, with zero
   disk spill and zero prefetch faults. Promote `70fbede` to `main`; the design doc
   moves PROPOSED → landed.
2. **Repair is remarkably resilient.** Repair-only sustained and recovered the tip
   after a total primary-ingress loss, `mismatched=0`. The resilient primitives
   (repair, gossip, FEC) are lean; the load they shrugged off is real.

## Follow-ups (not blockers)

- **Execute-path throughput (W3+W4+W5).** The 7.8k-slot excursion is the parity
  margin: replay tracks cluster pace but has no reliable headroom to *hold* the tip
  through heavy-traffic bursts. This is the next work line
  (`docs/design/agave-parity-throughput.md`) — the "completely fix replay" effort.
- **Jito proxy supervision (operational).** The proxy has no auto-restart or alert; a
  single external crash silently removed primary ingress for ~12 h. A supervised
  launch (systemd unit or a respawn loop) + a `tip_slots_per_sec == 0` alert closes
  the gap. Deferred by choice — the current soak stays repair-only as a datapoint.
