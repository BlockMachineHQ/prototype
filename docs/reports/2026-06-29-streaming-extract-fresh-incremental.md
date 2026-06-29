# Mainnet host run: streaming extract + freshest-incremental cold-start (2026-06-29)

End-to-end host cold-start validating two bootstrap changes landed on
`wip-streaming-extract` (commit `767a465`):

1. **Streaming extract** — pipe the snapshot download straight into the extract
   pipeline; the compressed archive never lands on disk and decode/land/scatter
   overlap the download.
2. **Freshest-incremental re-resolve** — after the full extracts, re-resolve the
   *freshest* incremental (`base_slot == full.slot`) at download time and stream
   that, instead of the incremental named at discovery (which has typically
   rolled away ~17 min later → the 404 that killed the prior binary).

**Short answer: both work, and replay caught up to the live tip with zero
bank-hash mismatches.** Cold-start-from-wipe to a *confirmed-tip, lag=0* replayer
in **~40 min total** (~24m38s bootstrap → store, then ~15 min to close the gap),
diverging from the cluster by **0 slots** at steady state.

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GiB RAM**,
  single virtual disk (`vda4`), no swap.
- **Ingress:** turbine (gossip-discovered TVU). `GOSSIP_HOST=152.53.86.48:8001`,
  `RUST_LOG=info,solana_metrics=warn,solana_gossip::cluster_info=warn`.
- **State:** `~/.blockmachine` wiped → forces the network-fetch + parallel-spool
  bootstrap. Launched via `/tmp/start-bm-coldstart.sh` in tmux session `bm`,
  teed to `/tmp/bm-coldstart.log`.
- **Build:** `767a465` (`cargo run -p bm --release`).
- **Clocks:** all times UTC.

## Bootstrap timeline

| Phase | Time (UTC) | Δ | Result |
| --- | --- | --- | --- |
| Consensus pair discovered | 21:43:23 | t0 | full `429726228`, discovery incremental `429746952`, **13 peers** |
| Spool started | 21:43:23 | — | anchored at discovery incremental `429746952`; bootstrap repair backfilling `[snapshot, tip]` |
| Full download done **+ freshest incremental re-resolved** | 22:04:33 | +21m10s | full **~115.8 GB** compressed / **~470 GB** decompressed @ ~91–94 MB/s, fully overlapped by extract @ ~380 MB/s |
| Base-index merge done | 22:06:09 | +92s | **1,131,553,176 accounts** kept (1,138,100,516 scattered), **449,433 append-vecs** |
| Base append-vecs mmap'd | 22:06:14 | 4.5 s | |
| Store ready | 22:08:00 | | `bank_slot = 429750161` |
| Bank-hash self-check **PASSED** + hand-off | 22:08:01 | **+24m38s** | `bank_hash = 9ysaoncU2WVRi2nNh71LPMR7fNTpHwM6YaG32DWJm5XE`; spool seed **2,679 slots** |
| Replay caught up (`lag=0`) | 22:23:27 | **+~40 min** | `catchup_progress_ratio = 1.0` |

## Win #1 — Streaming extract (overlap)

The compressed archive never touched disk; decode ran **fully hidden under the
download**. Extract finished within **4 seconds** of the download completing
(merge started 22:04:37 vs download-done 22:04:33).

- Full archive: **~115.8 GB** compressed → **~470 GB** decompressed.
- Decode **~380 MB/s** under a **~91–94 MB/s** download → **download-bound**, the
  ~20 min of decode is entirely overlapped.
- Serial baseline ≈ download (~21 min) **+** decode (~20 min) ≈ **~41 min**.
  Overlapped: **~21 min**. → **~20 min saved (~2× faster acquisition).**

## Win #2 — Freshest-incremental re-resolve (the new code path)

```
discovery incremental   = 429746952   (named at t0, 21:43)
freshest re-resolved    = 429750161   (post-full, 22:04 — buckets=2)
head-start              = +3,209 slots
```

- Re-resolved + streamed in **one shot, no 404, no failover** — from peer
  `149.255.37.130:8899`.
- The freshest incremental landed only **~70 slots behind the live tip** (tip
  ~`429750228` at re-resolve) — i.e. nearly *at* tip.
- **+3,209 slots (~21 min @ 2.5 slots/s) of replay execution skipped** —
  delivered as baked account state instead of replay-executed.
- This is precisely the failure mode the prior binary (`f8b7800`, per-peer
  incremental failover) died on: the discovery-named incremental was gone
  cluster-wide ~17 min later, so per-peer failover still exhausted all peers.

The spool stayed anchored at the **discovery** incremental slot (a safe lower
bound — the fresh slot isn't knowable until ~21 min in). At hand-off the feed
discarded the covered seed for free: `bank_slot 429750161 > spool anchor
429746952`, so the softened hand-off warn (`store bank slot is BELOW the spool
window root`) correctly **stayed silent**.

## Fidelity — clean

```
bankhash_matched     = 2856   (and climbing)
bankhash_mismatched  = 0
bankhash_cluster_only = 0
```

Bank-hash self-check passed at the snapshot slot, then **2,856 consecutive
post-snapshot slots reconciled against the vote oracle with zero mismatches**.
Bit-faithful replay holds on the streaming-extract + fresh-incremental path.

## Catch-up — converged

The gap closed monotonically from hand-off to live tip:

| Time (UTC) | lag (slots) | replay sps | tip sps | matched | mismatched |
| --- | --- | --- | --- | --- | --- |
| 22:08:11 | 544 | 0.80 (warming) | — | 8 | 0 |
| 22:12:56 | 376 | 3.47 | 2.53 | 892 | 0 |
| 22:13:16 | 360 | 3.39 | 2.55 | 960 | 0 |
| 22:16:09 | 223 | 3.25 | 2.49 | 1533 | 0 |
| 22:23:27 | **0** | 2.51 | 2.40 | 2856 | 0 |

Replay ran **~3.2–3.5 slots/s vs cluster ~2.5** during catch-up (gap closing at
~0.8–0.9 slots/s), then settled to **cluster pace (`gate_waiting=true`,
`buffered_slots=1`, `frontier_stall≈0`)** once caught up. The read cache warmed
over the run: `load_fraction` fell **0.62 → 0.30** (account loads from 62% → 30%
of SVM execute time). Realized parallelism **~2.3–3.0×** against a DAG ceiling of
~2.9–3.9× (congestion-dependent).

## Resource usage (caught-up steady state)

| Resource | Value | Read |
| --- | --- | --- |
| **CPU** | ~453–459% | **~4.5 of 12 cores** — replay exec + repair + spool sigverify; **headroom remains** |
| **Load avg** | 8.9–12 | near core count; largely I/O wait (mmap fault-in + repair) |
| **Process RSS** | ~24–26 GB | **mostly the mmap'd base store (file-backed page cache)**, not heap |
| **Anonymous mem** | used **6.8–7.5 GiB**, **~24 GiB available**, **swap 0** | includes the 2 GiB read cache + hot overlay; no memory pressure |
| **buff/cache** | ~24 GiB | mmap'd base + shred window, reclaimable |
| **Disk** | `~/.blockmachine` **522 GB**, 411 GB free (58%) | extracted base + shred window |

The ~24 GB "RSS" is the mmap'd snapshot base in page cache; real anonymous
footprint is ~7 GiB. The box is **CPU-closer than memory-bound** (24 GiB free, no
swap) — consistent with the remaining throughput levers (W3 overlap-verify, W4
unified scheduler, W5 cross-slot pipeline) being the next gains, not hardware.

## Bottom line

**~40 min off cold-start-to-live** (~20 min from extract overlap + ~21 min replay
head-start from the fresher incremental), with **zero bank-hash mismatches**, on
a comfortable resource envelope (~4.5/12 cores, ~7 GiB real RAM, no swap, 411 GB
disk free). Under congestion the **+3,209-slot head-start** is the difference
between converging and never catching up — the streaming pipe makes the fresh
incremental free (no disk-cached full to re-download), and the spool + repair own
the `[fresh_incr, tip]` gap the incremental can't.

## Follow-up: Jito ingress cold-start — reaches and HOLDS `lag=0`

Same binary (`767a465`), same host, **`--ingress jito`** path: the
`jito-shredstream-proxy` (regions frankfurt,amsterdam) forwards mainnet shreds to
`127.0.0.1:8001`; `bm --ingress jito --jito-bind 127.0.0.1:8001`, gossip on `:8002`.
A fresh wipe → cold start (after a first attempt that *resumed* the warm store
showed why cold-start is the right test: the resume opened at the snapshot slot
`429750161` while a ~4 min cold-cache index reopen let the tip run ~5,600 slots
ahead — a worse starting gap than a cold start's, since the freshest incremental
lands *near* tip).

**Bootstrap (Jito):**

| Milestone | Time (UTC) | Result |
| --- | --- | --- |
| Discovery | 22:47:09 | full `429726228`, discovery incremental `429756373`, 22 peers |
| Freshest incremental re-resolved | 22:58:10 | `429758077` (**+1,704** vs discovery; landed near tip), streamed one-shot |
| Store ready + self-check **PASSED** | 23:01:31 | `bank_slot = 429758077`; spool seed **2,147 slots**; hand-off warn silent (`bank_slot > spool anchor`) |

**Catch-up + hold:** from a **~2,147-slot** hand-off gap, replay closed to
**`lag=0` in ~11 min** (by 23:12:20), then **held `lag=0` continuously** through
23:15:14+ (every feed window), replay **~2.5 slots/s** pacing cluster **~2.4
slots/s** (`gate_waiting=true`), `dag_ceiling` ~3.5–4.6, realized parallelism
~2.7–3.4, `load_fraction` ~0.33 (cache warm). **`bankhash_mismatched=0`**
throughout (matched 2,144 → 2,638). Resources: CPU ~426% (~4.3/12 cores), RSS
~25 GB (mmap base), load ~7.5; proxy ~13–15k pkt/s.

**Significance:** the `2026-06-27` Jito cold-start (a *congested* ~1,300–2,600
tx/slot stretch) tracked the tip at ~**0.95×** and the gap **never closed**. This
run — a lighter region (~1,200–1,500 tx/slot) plus the freshest-incremental
head-start — **reaches `lag=0` and holds it** on the Jito path with zero
mismatches. Throughput remains congestion-dependent (the W3–W5 levers still target
the heavy-slot ceiling), but on this region the Jito path now keeps **slots-behind
mainnet = 0**.
