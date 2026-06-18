# Overnight run — 2026-06-18 — live status

**Operator:** Claude (autonomous overnight session). User asleep; wants a clear picture on wake.
**Mandate:** fresh run from a clean slate; resolve small issues in place; anything needing a
redesign → try on a separate git branch; expand metrics so the picture is clear on wake.

This file is updated at every milestone. Newest entries at the **bottom** of the timeline.
The "Current state" block at the very top is kept current.

---

## CURRENT STATE  _(updated 05:18 CEST)_

- **Phase:** ✅ **REPLAY WORKS END-TO-END.** TVU + repair + replay running on branch
  `leader-schedule-from-epoch-stakes`. Real mainnet blocks being executed (SVM).
- **Store (built, reusable):** `bank_slot=427193404`, 1,123,145,635 accounts, epoch 988. Snapshot full `427122267` / incr `427193404`.
- **Branches (stacked):** `repair-frontier-probe` → `leader-schedule-from-epoch-stakes` (current).
- **3 blockers found & fixed tonight** (see ITERATIONS): repair bootstrap, peer verification, leader schedule.
- **Remaining issue:** **throughput** — replay advances ~0.16-1.6 slots/s but mainnet produces ~2.5/s,
  so we fall slowly behind tip. Pipeline correct; repair is the bottleneck (86 shreds/s). Optimization next.
- **Latest numbers:** `repair responses=864 sigverify_failed=0 inserted=864 /10s`; `replay
  current_slot` climbing, `entries_replayed≈1200/slot transactions_replayed≈1200/slot`, 0 forks/errors.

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

## TIMELINE

- **04:04:43** — phase 1 start; joined gossip, discovered consensus pair full=`427122267`
  incr=`427193404` (peers=7), shut gossip down, probed 7 RPC peers (best ~80 Mbps).
- **04:05:00** — download started (incremental 574 MB + full 115 GiB).
- **~04:13** — full download complete (~115 GiB in ~8 min, ~240 MB/s sustained). Unpack began.
- **04:13–** — Phase A scatter running: ~2.0M accts/s, extract ~830 MB/s, proc RSS ~4.3 GB,
  proc CPU ~120%, disk write 0.6–0.9 GB/s. (matches runbook magnitudes.)
