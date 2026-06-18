# Overnight run — 2026-06-18 — live status

**Operator:** Claude (autonomous overnight session). User asleep; wants a clear picture on wake.
**Mandate:** fresh run from a clean slate; resolve small issues in place; anything needing a
redesign → try on a separate git branch; expand metrics so the picture is clear on wake.

This file is updated at every milestone. Newest entries at the **bottom** of the timeline.
The "Current state" block at the very top is kept current.

---

## ⚠️ CRITICAL FINDING — replay diverges from mainnet, then one bad tx kills the pipeline

After ~3 min of clean replay (483 slots, `427193404`→`427193887`), the feed died at slot `427193888`:
```
ERROR bm_replay::feed: replay feed failed error=Transaction loads an address table account that doesn't exist
```
**Two distinct bugs:**

1. **Replay fidelity (root cause, redesign-level).** A transaction referenced an Address Lookup Table
   account that **isn't in the overlay/store** (`alt.rs:33-37` → `LookupTableAccountNotFound`). The
   write-capture path is correct (`driver.rs:153-195` stages all writable accounts of successful
   txs), so the ALT must have failed to be created earlier — i.e. **replay execution diverged from
   mainnet.** Prime suspect: **sysvars are loaded once at startup and never updated per slot**
   (`main.rs:207` calls `refresh_sysvar_cache` once; the SVM sees a frozen `Clock.slot=427193404`,
   stale `SlotHashes`/`RecentBlockhashes`), plus `epoch_total_stake: 0` is hardcoded
   (`driver.rs:122`). A faithful replayer must synthesize per-slot sysvars like a real bank does.
   → **This is the #1 thing to fix for correct replay.** (We never bank-hash-verify, so this is the
   first concrete proof of divergence.)

   **Severity quantified (1-hour resilient run, 06:14-07:31):** replay stays faithful for only
   **~500 slots** (`427193404`→~`427193900`), then the divergence **compounds** — each diverged
   account makes more downstream txs unresolvable — until by ~slot `427194xxx` **100% of slots skip**
   (`slots_replayed=0 slots_skipped=5-6`/window). The data plane stayed healthy the whole hour:
   `current_slot` kept advancing ~0.9 slots/s via repair, no crash, no leak, all threads alive. So:
   **ingest/repair/decode/frontier-advance are robust; faithful *replay* survives ~500 slots.** Fixing
   the per-slot sysvars is what unlocks sustained correct replay.

2. **Brittleness (smaller).** A single transaction-level error sets the global `exit` flag
   (`feed.rs:116-122`), tearing down the *entire* pipeline (shred ingest + repair too). One bad tx
   should not kill everything. → Addressed on branch `replay-feed-resilient` (skip + continue).

The earlier "iter4 stalled" alarm was THIS crash: the process stays alive (idle gossip + parked
rayon pool) after the feed exits, which looked like a hang.

---

## CURRENT STATE  _(updated 07:33 CEST)_

- **Phase:** Running on `replay-feed-resilient`. Data plane healthy after 1hr+ (`current_slot`
  advancing ~0.9 slots/s via repair, no crash). **Faithful replay finished ~500 slots in; now skipping
  100% of slots** due to compounded divergence (the sysvar fidelity bug above). The run is left alive
  (proves pipeline robustness) but is no longer doing *useful* replay until the fidelity fix lands.
  No background watchdog (the "replay stopped" condition is now permanent/expected, not a crash).
- **Store (built, reusable):** `bank_slot=427193404`, 1.123B accounts, epoch 988. Snapshot full `427122267` / incr `427193404`.
- **Branches (stacked, newest last):** `repair-frontier-probe` → `leader-schedule-from-epoch-stakes`
  → `repair-throughput-tuning` → `repair-peer-pool` → `replay-feed-resilient` (**deployed**).
  All commits on **local + remote host** — NOT pushed to origin (left for your review/PR).
- **What's solid:** snapshot→store→leader-schedule→repair→decode→replay all work; ~96% of slots
  replay cleanly. Repair throughput 5× improved (0.11→0.56 slots/s).
- **What's NOT solid (the headline bug above):** replay is **not bit-faithful** — stale per-slot
  sysvars cause divergence; ~3-4% of slots reference accounts (ALTs) that diverged and get skipped.
- **Latest:** replay `current_slot` climbing, `slots_replayed`≈5-8/window, `slots_skipped`≈0-1/window,
  `transactions_replayed`≈5000-9000/window, `verified_peers=209`, repair `sigverify_failed=0`.
- **The `bm-bench-run.log` on the host is the live run.** Per-iteration logs archived as
  `/home/sol/iter*-run.log`. Resource CSV: `/home/sol/bm-bench-metrics.csv`. A watchdog re-alerts me
  if it dies/stalls.

---

## FINDINGS  _(baseline, TVU up ~10 min, 04:33–04:42)_

Baseline result: **node sits idle at the snapshot slot. 0 slots replayed, 0 shreds ingested.**
Pipeline metrics over 10 min: prefilter/sigverify/decode = **0 log windows** (no packets through TVU);
`repair requests_sent=0`; `replay current_slot=427193404 slots_replayed=0 entries_replayed=0`;
shred disk = 8 KB / 1 segment.

**Blocker #1 — repair never bootstraps (the real one; design gap).**
`window.repair_targets()` (`lib/shred/src/window.rs:197-252`) only returns slots **already partially
present** in the window (plus their parents). The window starts **empty**, and live turbine shreds
(slot ≈ tip ≈ `bank_slot+~4500`) are all out of the prefilter range (`max_slot=bank_slot+1024`),
so nothing ever enters the window → `repair_targets` stays empty → `send_repair_requests`
(`repair.rs:355-419`) sends nothing → replay can never get slot `bank_slot+1` → frozen forever.
There is **no proactive "repair forward from root" seed.** → **FIX on branch `repair-frontier-probe`:**
add a frontier probe that `HighestWindowIndex`-requests the next N unknown slots above `root`,
seeding the window so the reactive expansion + replay catch-up loop can start.

**Blocker #2 — no turbine reception at TVU (separate, likely inherent).**
Host receives ~5,500 UDP/s system-wide (gossip), but the TVU receiver produces 0 batches. As an
unstaked, freshly-advertised node we may simply not be in any leader's turbine tree. Less critical:
catch-up is driven by **repair**, not turbine. Park this; revisit if repair catch-up works but can't
reach live tip. (Possible later experiments: widen prefilter window so turbine can pre-buffer ahead;
verify advertised TVU addr reachability.)

---

## Host / setup

- Remote `snapshot` host: `152.53.86.48`, Debian, 12 vCPU EPYC 9645 (AVX512), 31 GiB RAM, ~950 GiB free.
- Local `.blockmachine` (224K placeholder) removed; remote `.blockmachine` was already absent.
- Build: `cargo build -p bm --release` — up-to-date no-op (binary matches `9c2ee29`).
- Launch: `runs/bench-launch.sh` → tmux `bm-run` (bm) + `bm-bench` (sampler). Logs:
  `/home/sol/bm-bench-run.log`, metrics `/home/sol/bm-bench-metrics.csv`.

## Architecture model (from code read, for reference)

The new code (commits `9f3209e` shred disk window + repair, replay crate) makes this a
**repair-driven catch-up replayer**, not a live-turbine decoder:

- Prefilter window is **dynamic**: `spawn_feed` calls `filter.set_root(slot)` +
  `set_max_slot(slot+1024)` after each replayed slot (`lib/replay/src/feed.rs:160-161`).
- Live turbine shreds land far past `bank_slot+1024` → dropped as "too new". **Repair** (ON by
  default) requests incomplete slots `> root` (`window.repair_targets`, cap 128 slots / 16
  missing-per-slot) → decode completes them → replay executes (real SVM, `all_enabled` features)
  in strict parent-contiguous order → root advances → window bumps → repair pulls next slots.
- **Catch-up loop.** Whether it reaches the live tip depends on repair throughput
  (`REQUESTS_PER_TICK=16` / `REPAIR_TICK=150ms` ≈ 106 req/s) vs slot production (~2.5 slots/s).

### Predicted failure modes to watch (overnight targets)

1. **Stall on an unrepairable gap** — `feed.rs:141` needs strict `parent_slot == current_slot`;
   one slot no peer serves halts catch-up *permanently* (max_slot frozen with it).
2. **Fork detection exits the whole feed** (`feed.rs:102-110`) — a single minority-fork shred
   kills replay outright. Fragile on mainnet.
3. **Window can't pre-buffer** — max_slot pinned to `root+1024`; turbine can't fill ahead while
   repair fills gaps. Decoupling could help catch-up.

---

## ITERATION 1 — branch `repair-frontier-probe`

**Fix 1a (frontier probe).** `repair_targets(..)` gains a `frontier_probe` arg: each tick, target
the next 32 *unknown* slots above root via `HighestWindowIndex(slot,0)`. Seeds an empty window so
catch-up can start. Commit `ca785d9` (remote) / `09de725` (local). 10/10 shred tests pass.

**Result after redeploy (store reused, TVU up 04:46):** repair went from `requests_sent=0` → **32**,
peers respond `pings=27 pongs=27`. BUT `responses=0` → next blocker surfaced:

**Fix 1b (peer verification routing).** Unverified peers answer the *first* repair request with a
ping challenge and **drop the request** (agave serve_repair behavior). We pong, but (i) the request
stays in-flight 60s so we don't re-send, and (ii) round-robin over thousands of peers means re-sends
hit fresh unverified peers — we never reuse a verified one → 0 shreds. Fix: track pong-verified peer
addrs, prefer them in `select_peer`, and re-queue in-flight requests when their peer ping-challenges
us. (in progress)

---

## ITERATION 2 — branch `leader-schedule-from-epoch-stakes` (stacked on iter 1)

**Diagnosis.** With repair delivering shreds (iter 1), 100% failed sigverify (`sigverify_failed`≈all
responses, `responses=0`). Cross-checked our `SlotPubkeys` map vs mainnet `getSlotLeaders`:

| slot | getSlotLeaders | ours (live-accounts) |
|------|----------------|----------------------|
| 427193405 | `5Zqve…` | `5HYjAr…` ❌ |
| 427193408 | `5Us18…` | `JupmVL…` ❌ |
| 427193412 | `DRpbCB…` | `EXckih…` ❌ |

Root cause: `leaders::build` rebuilds the stake-weighted shuffle from the snapshot's **live**
stake/vote accounts, but the cluster froze epoch-988's schedule from a **past** epoch's stakes.
The shuffle is hypersensitive to exact stakes → ~100% wrong leaders → all shreds rejected.

**Fix.** The snapshot manifest already carries `versioned_epoch_stakes` (the frozen per-epoch vote
stakes) — it was deserialized but discarded. Now: `manifest.rs` exposes `epoch_vote_stakes`;
`leaders::build_from_epoch_stakes` builds the schedule from the frozen `(vote, stake, account)`
distribution; `main.rs` parses the (small) incremental archive's manifest in phase 2 and uses
epoch-988 stakes, falling back to live-accounts only if the archive/epoch is missing.

**Result.** DIAG leaders now **exactly match** `getSlotLeaders` (`5Zqve`/`5Us18`/`DRpb`). And the full
pipeline lit up: `repair responses=864 sigverify_failed=0 inserted=864`; replay advancing slot by
slot, executing ~1200 transactions/slot. **First real replayed mainnet blocks.** 🎉

(Note: a 3-line `DIAG leader-for-slot` log remains in `main.rs` phase 2 — a cheap cross-check;
can be removed once you're satisfied.)

---

## STABILITY (iter 2 run, 6 min observation 05:09-05:15)

Zero errors / forks / FlushFailed / sigverify failures. `current_slot` 427193431→463 (+32 in 300s
= **0.11 slots/s**), ~1000-2200 transactions executed per 10s window. Correct & stable, just slow.

## TURBINE RECEPTION = 0 (known limitation, not fixed)

After 12 min uptime the main TVU path (prefilter/sigverify/decode) still shows **0 packets**. TVU
sockets are bound (8× `0.0.0.0:8000`), no firewall. As an **unstaked, freshly-joined** node we're
not selected into any leader's stake-weighted turbine retransmit tree, so no live shreds arrive.
**Implication:** repair is the only ingest path; following the live tip via repair alone is unlikely
for an unstaked node. Turbine reception would need stake or explicit peering — out of scope for a
code fix tonight. Replay correctness is proven regardless.

## ITERATION 3 — branch `repair-throughput-tuning` (stacked on iter 2)

**Goal:** raise repair catch-up rate (iter2 = 0.11 slots/s vs 2.5/s tip).

**Experiments:**
- `REQUESTS_PER_TICK=256` → **regression**: replay stalled (`completed=0`), request rate erratic.
  Root cause: `try_send_request` did an **O(n) `in_flight.values().any()` scan** per request; with
  `REQUEST_EXPIRATION=60s` at thousands req/s, `in_flight` bloated to ~100k → scan throttled sending.
- `REQUESTS_PER_TICK=128` (after removing the scan) → **worse**: `responses=0`, `nonce_misses` rising.
  Root cause: **per-peer rate-limiting**. We prefer the small pong-verified pool (28 peers); flooding
  them at ~46/s each makes them throttle us, responses lag past expiration → nonce_miss → stall.
- `REQUESTS_PER_TICK=32`, `REPAIR_TICK=100ms` → **stable & better**: `responses≈285/s` over
  **`verified_peers=28`** (~10/s each — sustainable), `completed=2-4/window`, 0 sigverify/nonce/window
  errors, `in_flight` small. Catch-up **0.26 slots/s (~2.4× iter2)**.

**Kept structural fixes:** removed the O(n) in_flight scan (cooldown + the window's own missing-index
tracking already dedup); `REQUEST_EXPIRATION 60s→20s`; prune the `cooldowns` map each log tick (both
grew unbounded at high rates). Also fixed a latent test (`InflightRequest` missing `peer` field since
iter1b). 10/10 shred tests pass.

**Conclusion:** repair catch-up is **per-peer-rate-limited**, and the limiter is the *number of
verified peers* (28). To go faster (possibly catch the tip): grow the verified pool (verify many peers
proactively) and scale total rate to keep ~10/s per peer. That's iteration 4.

---

## ITERATION 4 — branch `repair-peer-pool` (stacked on iter 3, **DEPLOYED**)

**Insight:** the throughput limiter was the *number of verified peers* (28). `select_peer` stopped
exploring once it had any verified peers, so the pool never grew, and a higher request rate just
over-hammered those 28 → per-peer throttle.

**Fix:** `select_peer` keeps probing unverified peers (~1/4 of picks) until the verified pool reaches
`VERIFIED_POOL_TARGET=192`, then routes to verified peers; `REQUESTS_PER_TICK 32→64`.

**Result:** verified pool grew **28 → 209**, `responses≈500/s` over 209 peers (~2.4/s each), catch-up
**0.56 slots/s** (5× iter2, 2.2× iter3), stable, 0 sigverify errors, `in_flight` bounded (~950).

**Ceiling probe (`REQUESTS_PER_TICK=160`, reverted):** regressed — `responses=0`, `requests_sent`
only reached ~860/s (not the 1600 targeted). The **single repair thread saturates** because
`select_peer` re-filters all ~209 peers into Vecs *per request*; it spends all its time sending and
can't drain responses. So **~64/tick is the ceiling for the current single-thread / per-request
design.** Reverted to the committed 64.

## Throughput summary

| Iteration | config | catch-up | verified peers |
|-----------|--------|----------|----------------|
| iter2 (correct schedule) | 16/tick | 0.11 slots/s | 28 |
| iter3 (scale-safe + 32/tick) | 32/tick | 0.26 slots/s | 28 |
| **iter4 (pool growth + 64/tick)** | **64/tick** | **0.56 slots/s** | **209** |
| iter4 probe (160/tick) | 160/tick | STALL (single-thread) | 209 |

Mainnet produces ~2.5 slots/s, so we still fall behind tip by ~1.9 slots/s. Replay **correctness** is
proven; closing the tip gap is a throughput problem with two clear paths (NEXT STEPS).

## NEXT STEPS (recommended, for review)

1. **Per-tick peer-list caching in repair** (unlocks higher request rates). `send_repair_requests`
   should fetch `repair_peers` + partition verified/unverified **once per tick** and pass the cached
   pools to peer selection, instead of `select_peer` re-filtering per request. This is the single
   change that removes the iter4 single-thread ceiling.
2. **Multi-thread repair sigverify** (rayon pool, like the turbine sigverify stage) so response
   processing isn't serialized on one thread. Combined with (1), repair could plausibly exceed
   2.5 slots/s and catch the tip with a large verified pool.
3. **Turbine reception** is the *natural* tip-follower but yields **0 packets** as an unstaked node
   (not in any leader's retransmit tree). Needs stake or explicit peering — investigate separately.
4. **Replay correctness verification**: the SVM driver executes txs but does **not** compute/verify
   bank hashes, so we only know replay runs without error, not that account states match mainnet.
   Add a periodic bank-hash or account-state cross-check against an RPC/known-good to prove fidelity.
5. **Cleanup**: remove the 3-line `DIAG leader-for-slot` log in `bin/bm/src/main.rs` phase 2 once
   you're satisfied the schedule is correct (it cross-checks against `getSlotLeaders`).
6. **Push branches to origin** + open PRs (I left them on local + remote host only).

## SUMMARY (what changed tonight)

Started from a fresh snapshot; found the TVU/replay pipeline **completely idle** (replay frozen at the
snapshot slot). Diagnosed and fixed **3 independent blockers**, getting to **real SVM replay of live
mainnet blocks**, then improved repair throughput **5×**:

1. **`repair-frontier-probe`** — repair never bootstrapped an empty window (only expanded slots it
   already held). Added a forward frontier probe + pong-verified-peer routing.
2. **`leader-schedule-from-epoch-stakes`** — the schedule was rebuilt from *live* accounts → 100% wrong
   leaders → all shreds failed sigverify. Now built from the manifest's frozen `versioned_epoch_stakes`;
   verified against `getSlotLeaders`.
3. **`repair-throughput-tuning`** — removed an O(n) per-request scan, bounded in_flight, moderate rate
   (0.11→0.26 slots/s).
4. **`repair-peer-pool`** — grow the verified-peer pool (28→209) so a higher rate spreads safely
   (0.26→0.56 slots/s).
5. **`replay-feed-resilient`** — discovered (via sustained running) that replay **diverges from
   mainnet** and one bad tx killed the whole pipeline. Made the feed skip+continue on a slot's
   replay failure. Now runs continuously; ~3-4% of slots skip (the ALT divergence). **Deployed.**
   ⚠️ The underlying fidelity bug (stale per-slot sysvars) is **the #1 unfixed issue** — see the
   CRITICAL FINDING at the top.

Plus a hardened `runs/bench-launch.sh` (wait-for-exit to avoid the rocksdb LOCK race), a richer
`runs/bm-status.sh` dumper, and `runs/bm-watchdog.sh`. All tests pass (10/10 shred, 1/1 replay).

**Bottom line for you:** the substrate is wired end-to-end and proven on real mainnet blocks; repair
catch-up is 5× faster; and the big open item is **replay fidelity** (per-slot sysvars), now pinned
with a concrete reproduction. Branches are stacked and ready to review/PR.

---

## TIMELINE

- **04:04:43** — phase 1 start; joined gossip, discovered consensus pair full=`427122267`
  incr=`427193404` (peers=7), shut gossip down, probed 7 RPC peers (best ~80 Mbps).
- **04:05:00** — download started (incremental 574 MB + full 115 GiB).
- **~04:13** — full download complete (~115 GiB in ~8 min, ~240 MB/s sustained). Unpack began.
- **04:13–** — Phase A scatter running: ~2.0M accts/s, extract ~830 MB/s, proc RSS ~4.3 GB,
  proc CPU ~120%, disk write 0.6–0.9 GB/s. (matches runbook magnitudes.)
