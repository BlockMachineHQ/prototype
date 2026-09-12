# Agave 4.2.1 fresh bootstrap on 64 GB sahil-server — 2026-09-11

## Scope

Operator (Sahil/aniket) launched a fresh minimal upstream Agave validator on
`sahil` (sahil-server) at 2026-09-10T23:01:43Z. This report records, read-only:
stage timings mapped to bm's bootstrap-phase ladder, resource utilization under
the 64 GB RAM constraint, at-tip behavior, and the kernel-confirmed OOM death
at 2026-09-11T16:18:44Z. It is the Agave-side counterpart to bm's evidence in
the bm-vs-Agave 64 GB debate. No file, process, or configuration on sahil was
modified by this session; the OOM journal record was supplied by the operator.

## Identity and conditions

| Item | Value |
|---|---|
| Host | sahil-server, Netcup KVM (kernel: "RS 8000 G12"), Debian 13, 6.12.107+deb13-amd64 |
| CPU / RAM | AMD EPYC 9645, 16 vCPU, 1 NUMA node; 64,306 MiB RAM, **no swap** |
| Disk | 2 TB ext4 (/dev/vda4), 89 GB used at launch |
| Comparability | Same hardware family/class as bm-eu-a1 (EPYC 9645, 16 vCPU, 62.79 GiB, 2 TB ext4, no swap) |
| Software | upstream `agave-validator 4.2.1 (src:c4b48df9)` from `~/.cargo/bin` — same upstream base as bm's pinned fork `3e51643` (v4.2.1 c4b48df + shred::recover export); shred-version 50093 |
| Role | non-voting RPC observer: `--no-voting`, private RPC :8100 (4 threads/2 blocking), Yellowstone geyser plugin, `--no-xdp`, entrypoints 1–5 mainnet-beta |
| Memory flags | `--accounts-index-limit minimal` (deprecated-warning), `--accounts-db-write-cache-limit 1Gi`, `--accounts-db-read-cache-limit 1GB,1.1GB` |
| Other flags | ledger `~/.agave/ledger` (fresh RocksDB), accounts/index/snapshots/tower under `~/.agave`, `--limit-ledger-size 50000000`, tvu receive/retransmit threads 1/1, full snapshot interval 100000 / incremental 200 (self-snapshot config) |
| Observability | `RUST_LOG=info,solana_metrics=off` — no Agave metrics endpoint; evidence is the log file (`~/.agave/logs/validator-20260910T230143Z.log`, 1.9 GB, intact, mtime matches death), `/proc`, local RPC polls, tmux panes |

## Stage timeline (UTC), mapped to bm's phase ladder

| bm phase | Agave marker | Timestamp | Elapsed |
|---|---|---|---|
| gossip | sockets bound; shred-version 50093 obtained | 23:01:43.25–.55 | t+0.3 s |
| discover | RPC table 5→9 nodes; highest snapshot listed 446,003,873; RPC 185.191.117.10:8899 selected (ping 6 ms); genesis 20,144 B fetched/extracted (43 ms / 2.2 ms) | 23:01:44.6–45.7 | t+2.4 s |
| (none) | bm spools live shreds during download; Agave has no equivalent — catch-up is post-start repair | — | — |
| extract (download) | full archive `snapshot-445956645-6ChVZg3…tar.zst`, **120,315,992,273 B (112.3 GiB)** begins; sustained 23.3–29.1 MB/s (~26.5 avg); requested slot 446,003,873 never materialized — at completion the server no longer served it ("Failed to download…", archive retained) | 23:01:47.7 → 00:17:27.5 | **75 m 40 s** |
| discover (retry) | re-discovery with blacklist; 9→16 nodes; newer incremental `445956645→446,018,481` found | 00:17:28 → 00:19:02 | 1 m 34 s |
| extract (incremental) | 3 peers failed (103.14.27.39, 103.70.2.92, 198.13.130.84), 4th (50.115.47.106) delivered 622,751,969 B in 82.8 s | 00:18:36 → 00:20:25 | (1 m 49 s incl. retries) |
| store-open (blockstore) | fresh RocksDB blockstore open, 71 ms | 00:20:25.6 | — |
| extract/base-index (untar) | `snapshot untar took 1532.8s`, 429,712 entries; storage rebuild streamed during untar, 0 collisions | 00:20:28 → 00:46:01 | **25 m 33 s** |
| base-index (accounts index) | storage-rebuilder second pass + `generating index` over **491,422 storage slots → processed all slots** | 00:46:10 → 00:49:45 | **3 m 35 s** |
| init-replay | bank deserialization/startup (window bounded by index completion → service starts) | 00:49:45 → 00:57:16 | 7 m 31 s |
| handoff/replay | all services started (TransactionStatus, SnapshotPackager, AccountsBackground, BlockCreation, VotingService, listen_for_signals); replay_stage live at slot 446,018,481 | 00:57:15.99–16.97 | **t+1 h 55 m 34 s** |

- **Launch → replay start: 1 h 55 m 34 s.** The download is 75.6 m of it; the
  post-download serial phases (untar 25.5 m + index 3.6 m + startup 7.5 m ≈
  37 m) are structural — bm overlaps extract/base-index with its streaming
  download.
- Catch-up: initial lag ≈ 13.4k slots (tip ≈ 446,031,9xx at 00:57:17Z).
  Repair-driven processed rate 5.98/s (01:06–01:07), 5.35/s (01:07–01:28),
  5.20/s (01:28–01:47) vs cluster cadence ~3.1–3.2/s.
- **Reached cluster pace ~02:07Z (60 s window 3.20/s; launch → pace-hold ≈ 3 h 05 m).**
- Pace-hold was not zero-lag: residual fluctuating gap vs public-RPC processed
  of 193–458 slots (04:50–04:57Z samples), with sub-pace windows (1.80/s).
  In the 05:13–05:20Z fault series the slow window had *fewer* major faults —
  dips look repair/visibility-bound, not fault-bound, in the sampled windows.
- 2.7 h pace-hold average 02:07→04:48: **3.16 slots/s**, root = processed−32
  throughout (per-slot rooting).

## Resource utilization

| Phase | RSS anon | CPU | Notes |
|---|---|---|---|
| Download (77 m) | ~0.28 GiB flat | ~9% of 1 core | page cache filled to 60 GiB, clean eviction, memory PSI 0 |
| Untar (25.5 m) | 1.16→1.43 GiB | avg 13→38% | IO PSI ~42%; ~5.4 GiB/min append-vec writes (~333 MB/s disk) |
| Index build (3.6 m) | 1.4 GiB → **peak HWM 57,272,280 kB = 54.61 GiB anon** | multi-core burst | ~7 GiB from OOM at bootstrap; survived |
| At tip, hour 3 | 21.1 GiB anon + 9.0 GiB file (30.1 GB RSS @05:28:56Z) | bursts 440–1120%, 319–334 threads | page cache 28–34 GiB; major faults 1,300/s (05:13) → **3,292/s** (05:32), minor 2.2 M/s, real reads 87 MB/s, writes 57 MB/s (90 s paired window); memory PSI still 0 |
| Death, hour ~14 at tip | **57.97 GiB anon** (kernel record) | — | file-rss 324 kB — page cache fully reclaimed |

Disk trajectory: accounts 485→497 GiB; ledger RocksDB 8.3 GiB (01:05Z) →
73.6 GiB (04:33Z) ≈ **15 GiB/h at tip** → 147.6 GiB at death
(`--limit-ledger-size 50000000` is effectively unbounded); snapshots dir
112.8→343 GiB (self-snapshotting, incremental interval 200); total 1.2 TB/2 TB
(60%) at death — ENOSPC not a factor.

## Death: kernel-confirmed OOM at 2026-09-11T16:18:44Z

Operator-supplied journalctl record (verbatim, local time 21:48:44 IST):

```
kernel: solAcctsDbBg02 invoked oom-killer: gfp_mask=0x140cca(...), order=0
kernel: oom-kill:constraint=CONSTRAINT_NONE,...,global_oom,...,task=agave-validator,pid=647609
kernel: Out of memory: Killed process 647609 (agave-validator) total-vm:391378988kB,
        anon-rss:60789624kB, file-rss:324kB, shmem-rss:0kB, UID:1001 pgtables:696816kB
kernel: oom_reaper: reaped process 647609 (agave-validator)
```

- Trigger: an accounts-db background thread allocation; global OOM, no swap.
- Lifetime **17 h 17 m**; **~14 h 11 m** at tip before the kill.
- Anonymous growth at tip: 21.1 GiB (05:28:56Z) → 58.0 GiB (16:18:44Z) ≈
  **+3.4 GiB/h monotonic**. Post-mortem, unattributed: the minimal in-memory
  accounts index is grow-only; write-cache/flush backlog and geyser buffers
  are candidates, not proven causes.
- The squeeze was visible hours ahead: snapshot serialize 1.8 s (01:03Z) →
  **45.1 s** (12:57:17Z, slot 446,156,794); last duplicate-confirmation
  15:54:46Z (446,163,292); final repair_stats 16:18:21Z shows stuck slots
  446,176,695/696 (1,918/1,666 requests) against a known tip ~446,192,8xx —
  ~16k slots behind at death.
- No Rust panic (0 matches), no SIGTERM/shutdown markers, no reboot (uptime 9 d),
  log ends mid-stream exactly at 16:18:44Z. `/proc/vmstat` cumulative
  `oom_kill 7` since boot is consistent (historical sahil runs also OOMed) but
  attribution rests on the journal record.
- Post-mortem state preserved: 1.9 GB log (mtime = death), 497 GiB accounts,
  147.6 GiB ledger, 343 GiB snapshots, box idle. The operator's post-death
  `rm -rf ~/.agave/` + relaunch attempt did not execute (history shows it; data
  intact).

## Comparison with live bm legs (2026-09-11 05:24–05:33Z)

bm legs: branch `0.1-replay-perf-catchup @ 4e122fd`, resumed-from-checkpoint
~1.5 h in (P1 PID 1597855, A1 PID 2023262), default caps (8 GiB retained
ceiling, 4 GiB read cache, 2 GiB shred RAM, jito ingress).

| | Agave / sahil (fresh) | bm / A1 (same HW class) | bm / P1 (12 vCPU, 32 GiB) |
|---|---|---|---|
| Slot (≈05:28Z) | 446,077,492 (near tip) | bank_slot 446,068,289 | bank_slot 446,063,978 |
| Lag | ~200–460, fluctuating | ~6,083 flat | ~6,952 flat |
| Pace | 3.16/s avg (dips 1.8–2.2) | 3.2/s ≈ tip 3.2/s | 3.2–3.96/s vs tip 3.1–3.2/s |
| Trend | converged, holds pace | pace-matched, gap not closing | pace-matched, gap not closing |
| Peak RSS | **54.6 GiB anon (bootstrap)** → 58.0 GiB at OOM | HWM 50.7 GiB but **9.2 GiB anon** + 39 GiB mapped file cache (reclaimable) | HWM 24.2 GiB (9.8 anon + 13.6 file) |
| RSS at sample | 30.1 GB (21.1 anon + 9.0 file) | 48.2 GiB (mostly clean cache) | 23.5 GiB |
| Major faults/s (90 s paired) | 3,292 (rising) | 308 | 479 |
| Disk reads / writes | 87 / 57 MB/s | 21 / 2.9 MB/s | 47 / 23 MB/s |
| Retained/committed | 21+ GiB anon, growing 3.4 GiB/h | 6.87 GB retained under 8 GiB cap | 6.87 GB |
| Fresh bootstrap → handoff | 1 h 55 m (26.5 MB/s link) | ~26.7 m (2026-09-10, ~58 MB/s-class peer) | ~22.5 m (same) |
| Outcome at hour ~14 | **OOM-killed** | alive, flat envelope | alive, flat envelope |

Corrected during the session: bm fault rates first estimated from lifetime
averages (~140–410/s) were re-measured instantaneously (479/308/s). bm's
`bank_slot` gauge was frozen during one 110 s window while its replay counter
advanced (batched freeze semantics); lag gauges are the reliable signal.

## Implications for the 64 GB debate

1. **Replay and tip proximity: Agave decisively better.** Converged to
   pace-hold in ~3 h and held 3.16/s for ~14 h with per-slot rooting
   (root = processed−32); bm's live legs are pace-matched but stranded 6–7k
   slots behind with the gap not closing (and measured 2.0/s with growing lag
   the prior day). Agave led bm's committed bank by 13.5k (P1) / 9.2k (A1)
   slots at the 05:28Z sample.
2. **Memory: inverted verdict.** bm's committed anonymous memory is ~9–10 GiB,
   capped and flat; its larger A1 RSS is mostly clean mapped cache. Agave's
   minimal-index configuration peaked at 54.6 GiB anonymous during bootstrap
   (≈7 GiB margin) and then grew monotonically ~3.4 GiB/h to kernel OOM at
   hour 17. On this hardware class, upstream Agave with these flags is not a
   long-run 64 GB configuration.
3. **The failure mode is a squeeze, not a cliff.** Anonymous pinning shrinks
   the page cache (62 GiB − anon − ledger pressure), major faults climb
   (1.3k→3.3k/s observed), snapshot serialization degrades 25×, lag reopens
   — the OOM is presaged by hours of visible thrash.
4. **Bootstrap structure.** bm's streaming overlap (extract + base-index
   during download, verify folded in ~9.5 m) versus Agave's serial
   download→untar→index→startup chain (~37 m post-download) plus the 112 GiB
   full-archive disk landing and the requested-slot-mismatch/incremental-retry
   fragility (one failed full download at slot boundary, 3 failed incremental
   peers).
5. **Caveats.** Single run each; different snapshot peers/link speeds (26.5 vs
   ~58 MB/s); Agave carries Yellowstone geyser + private RPC traffic bm does
   not; Agave's memory profile is operator-flag-dependent (`minimal` index /
   1 GiB write cache were this run's choices — a RocksDB-backed index would
   trade the anon peak for disk and faults differently); fault-rate windows are
   regime-sensitive (the 2026-08-31 sample caught bm at 14–18k faults/s in a
   different regime); bm bootstrap times are from the 2026-09-10 fresh runs,
   not today's resumed legs. No throughput or correctness claim beyond those
   recorded above is implied.

## Method and provenance

All sahil observation was read-only over ssh: log greps, `/proc/<pid>/{status,
stat,io,smaps_rollup}`, `free`, `/proc/pressure/*`, `du`, RPC polls on
localhost:8100 (`getSlot` processed/finalized, `getHealth`), public
api.mainnet-beta getSlot for gap reference, tmux pane capture. Sampling:
~10–15 min cadence during download; 60–110 s through untar/index/startup;
60–180 s rate pairs during catch-up and at tip; hourly during the overnight
hold; post-mortem forensics at 16:40Z. Observation gap 05:33Z→16:18Z (death
window reconstructed from log forensics and the operator's kernel record).
bm-side numbers scraped read-only from localhost:9100/metrics and /proc on
P1/A1 at 05:24–05:33Z. Kernel OOM lines quoted verbatim from the operator's
journalctl output.
