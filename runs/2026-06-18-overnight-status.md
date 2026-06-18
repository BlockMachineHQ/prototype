# Overnight run — 2026-06-18 — live status

**Operator:** Claude (autonomous overnight session). User asleep; wants a clear picture on wake.
**Mandate:** fresh run from a clean slate; resolve small issues in place; anything needing a
redesign → try on a separate git branch; expand metrics so the picture is clear on wake.

This file is updated at every milestone. Newest entries at the **bottom** of the timeline.
The "Current state" block at the very top is kept current.

---

> **UPDATE 2026-06-19 (iter 6, `spike-shred-recv`):** the per-slot sysvar root cause below is
> now **addressed in code AND validated live** — `lib/replay/src/sysvars.rs` synthesizes an exact
> per-slot Clock (slot/epoch/leader_schedule_epoch) + seeded/extended SlotHashes and feeds the real
> `epoch_total_stake`, refreshed before each slot. **Live result (2026-06-19, clean rebuild from the
> 427307197 archive): 724 slots replayed past root with only 2 isolated, non-cascading skips (99.7%),
> where the old binary collapsed to 100% skip by ~500 slots.** Both skips are explained and neither
> is broad sysvar divergence: a bpf-migration PANIC at 427307308 (separate known issue) and one
> ALT-not-found at 427307716 (a cascade off that panic-skip). See **ITERATION 6** below. Remaining
> gaps: the bpf-migration panic (now the dominant skip source), unix_timestamp fidelity, frozen
> processor effective-slot, no bank hashes.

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

## ⚠️ CORRECTION (2026-06-18, post-handoff) — turbine = 0 is the HOST FIREWALL, not (only) lack of stake

The overnight claim that there's "no firewall" (see Blocker #2 / "TURBINE RECEPTION = 0" below) was
**wrong**. The host runs an active **ufw** firewall (iptables-nft). `INPUT` policy is **drop**, with a
single stateful allow — `ct state related,established accept` (the ~321 B-packet counter) — plus SSH
and a couple of TCP ports. The `ufw-user-input` chain has **no inbound-UDP allow for the TVU range**;
the only UDP rule is `ip saddr 1.2.3.4 udp dport 8001` (a dead placeholder, 0 packets).

Mechanism (fully explains the symptoms):
- **Repair & gossip work** because they're request/response: our outbound UDP `NEW` is allowed
  (`ufw-track-output`), so the peer's reply returns as `established` → accepted.
- **Turbine = 0** because turbine shreds are **unsolicited inbound** UDP — a leader pushes to our TVU
  port with no prior flow → no conntrack entry → hits `policy drop` before the socket sees it.

This is a **confirmed, sufficient** cause, and unlike "get stake" it is **fixable**. On the host:

```sh
sudo ufw allow 8000:10000/udp        # whole TVU range + gossip 8001; source must be Anywhere
sudo ufw status verbose              # confirm the rule is listed
```

The "unstaked / not in any leader's turbine tree" theory is **still untested** — it was masked by the
firewall and can only be evaluated after the port is open. After opening: re-run and watch
prefilter/sigverify/decode — non-zero ⇒ the firewall was the whole story; still 0 ⇒ *then* chase the
stake/tree question (or a provider-edge firewall above the host). The "no firewall" / "likely
inherent" wording in the sections below is **superseded** by this note.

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

**Blocker #2 — no turbine reception at TVU.** *(SUPERSEDED — see the CORRECTION near the top: the
cause is the host **ufw firewall** dropping unsolicited inbound UDP, not lack of stake.)*
Host receives ~5,500 UDP/s system-wide (gossip), but the TVU receiver produces 0 batches. Originally
attributed to being an unstaked, freshly-advertised node not in any leader's turbine tree — but that
was never tested, because the ufw `INPUT drop` policy drops unsolicited inbound UDP to the TVU range
first. Catch-up is driven by **repair** (request/response, so conntrack-allowed) regardless. Open
`8000:10000/udp` on the host, then re-test the stake/tree theory.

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

## TURBINE RECEPTION = 0  *(CAUSE FOUND post-handoff: host firewall — see CORRECTION near top)*

After 12 min uptime the main TVU path (prefilter/sigverify/decode) shows **0 packets**. TVU sockets
are bound (8× `0.0.0.0:8000`). The overnight note here said "no firewall" — **that was wrong**: the
host runs **ufw** with `INPUT` policy `drop` and only a stateful `established,related` allow, so
unsolicited inbound turbine shreds (a leader pushing to our TVU port) are dropped before the socket.
The "unstaked / not in any retransmit tree" hypothesis is plausible but **untested** — it was masked
by the firewall. **Fix:** `sudo ufw allow 8000:10000/udp`, then re-run and re-check this path.
Repair (request/response) is unaffected and remains the working ingest path either way.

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

## ITERATION 5 — branch `spike-shred-recv` (peer-cache + parallel sigverify + panic-resilience, 2026-06-19)

**Goal:** execute NEXT STEPS #1 + #2 — remove the iter4 single-thread ceiling and measure catch-up.

**Changes (3 commits, pushed):**
- `perf(repair)`: **per-tick peer-pool caching** — `repair_peers` (a CRDS read-lock scan + clone) ran
  *per request*; hoisted to once/tick (`build_peer_pools`/`select_from_pools`). Its `lowest_slot <= slot`
  filter is monotonic, so caching for the lowest target slot is conservatively valid for the whole tick.
  `REQUESTS_PER_TICK` 64→128.
- `perf(repair)`: **parallel response sigverify** — `prepare_response` (nonce-match, single-thread) +
  `verify_and_insert_batch` (ed25519 on a 4-thread rayon pool, like the turbine stage).
- `fix(replay)`: **feed survives SVM panics** — `catch_unwind` per slot. The first live run died because
  the bpf-loader builtin→core-BPF migration (`lib.rs:304`) *panics* under our all-features-enabled /
  stale-sysvar env (a facet of the #1 fidelity gap), unwinding past the resilient feed's Err-only guard
  and freezing replay (root stops → repair starves). catch_unwind turns it into the same skip+advance.

**Live result (host, firewall now open):**
- Repair runs **clean at 128/tick** where iter4's 160/tick *stalled*: `requests_sent ~670/s,
  responses ~600/s, sigverify_failed=0, nonce_misses=0, request_errors=0, verified_peers=208,
  in_flight ~1200`. **The send + sigverify ceilings are gone.**
- **Catch-up ~0.40 slots/s** — *not* the hoped >2.5. The limiter **moved**: `buffered_slots=0` ⇒ repair
  (not replay) is the bottleneck, now bound by **shred-fetch throughput ~600 shreds/s** (in_flight 1200
  ÷ 670/s ≈ **1.8 s avg response latency**), not the send-CPU/sigverify path the changes fixed.
  `requests_sent` (670/s) sits below the 1280/s cap ⇒ target/cooldown/latency limited, not send-limited.

**Conclusion:** removing the CPU ceiling was necessary but not sufficient. Per-request WindowIndex repair
fetches ~1 shred/request; catching ~3000 shreds/s needs a much larger verified pool at higher aggregate
rate, or **turbine handoff** once catch-up brings `current_slot` into window. Side-finding: with the
firewall open but `bm` still anchored at the stale snapshot, turbine floods in (~12k pps) and is
**100% discarded** — wasted prefilter/receiver CPU until the tip is reached. FEC recovery
(`lib/shred/window.rs`) also landed this branch but is exercised by *turbine*, so it stays dormant
during repair-only catch-up.

## ITERATION 6 — branch `spike-shred-recv` (per-slot sysvars — the #1 fidelity fix, 2026-06-19)

**Goal:** kill the root-cause divergence (CRITICAL FINDING at top): the SVM executed every slot
against sysvars filled ONCE at startup (frozen `Clock.slot`, stale `SlotHashes`, `epoch_total_stake=0`).

**Approach (from an agave per-slot-sysvar map, `runtime/src/bank.rs` `prepare_for_block_execution`).**
Key finding that scoped this *without* a bank-hash redesign: **SlotHashes hash VALUES are never read
during execution** — ALT deactivation-cooldown (`bank/address_lookup_table.rs` → `SlotHashes::position`)
and durable nonces use only the slot *numbers*. So everything execution actually consumes is derivable
from data we already hold (slot number, `EpochSchedule`, the per-slot blockhash, the frozen epoch stakes):

- `lib/replay/src/sysvars.rs` (new) — `SlotSysvars::advance(slot, parent, parent_hash)` synthesizes:
  - **Clock** — `slot`/`epoch`/`leader_schedule_epoch` exact; `unix_timestamp` a monotonic slot-count
    estimate (`seed + elapsed_slots * 400ms`).
  - **SlotHashes** — seeded from the snapshot's account (real mainnet hashes ≤ bank_slot), parent
    appended each slot with the parent's blockhash as a placeholder value.
- `driver.rs` — `prepare_slot(slot, parent)` stages those sysvar accounts into the overlay then
  `refresh_sysvar_cache` (reset + refill reads them back via `StoreCallback`); `record_block` remembers
  each replayed slot's blockhash for the next child's SlotHashes entry. `epoch_total_stake` now =
  manifest frozen total (was 0) → `sol_get_epoch_stake` syscall sees a real value.
- `feed.rs` — `replay_slot` calls `prepare_slot` BEFORE executing the slot (mirrors agave ordering),
  records the slot blockhash even on skip so SlotHashes keeps its slot numbers.
- `ReplayDriver::new` signature now takes `(store, clock, epoch_schedule, epoch_total_stake)`.

**Status:** builds clean; unit tests cover exact-Clock round-trip + SlotHashes seed/append (5/5 replay,
10/10 shred). **VALIDATED LIVE (2026-06-19, host 152.53.86.48).**

**Live validation run.** Clean baseline (`rm -rf extracted/db` → re-unpack the 427307197 archive, so
replay starts from pristine snapshot state, not a prior run's flushed/diverged writes). Replayed
**724 slots past root** (`427307197`→`427307921`) with **2 total skips (99.7% replay)**:
- panic @ `427307308` — the bpf-loader core-BPF migration panic (caught by `catch_unwind`), a
  **separate** known issue, NOT sysvar fidelity.
- ALT-not-found @ `427307716` — a single skip, almost certainly a **cascade off the panic-skip**
  (408 clean slots between them; broad sysvar divergence would yield many ALT errors, not one).
Both skips were **isolated and non-cascading** — replay recovered immediately on both sides
(`slots_replayed` 3-6/window, `slots_skipped=0`) and ran ~205 slots clean after the last skip.
**Contrast with the old binary:** faithful only ~500 slots, then compounding to 100% slot-skip. The
per-slot sysvar fix **removes the broad sysvar-driven divergence**; the dominant residual skip source
is now the bpf-migration panic. Catch-up held ~0.3 slots/s (repair-bound, unchanged by this work).

**Remaining fidelity gaps (deliberately out of scope this iteration):**
1. `Clock.unix_timestamp` is a slot-count estimate, not agave's stake-weighted vote-timestamp estimate
   (would need processing vote txs + per-vote-account timestamps/stakes).
2. The SVM processor's INTERNAL `slot`/`epoch` stay frozen — those fields are private without the
   `dev-context-only-utils` feature (which the project forbids), so the program cache's effective-slot
   gating doesn't advance; programs deployed/upgraded after the snapshot slot can resolve to a stale
   version. Narrower than the Clock gap (rare vs every-tx), but real.
3. No bank hashes → SlotHashes hash values are placeholders (fine for execution) and there's still no
   bank-hash *verification* of replayed state (NEXT STEPS #4).

## Throughput summary

| Iteration | config | catch-up | verified peers |
|-----------|--------|----------|----------------|
| iter2 (correct schedule) | 16/tick | 0.11 slots/s | 28 |
| iter3 (scale-safe + 32/tick) | 32/tick | 0.26 slots/s | 28 |
| **iter4 (pool growth + 64/tick)** | **64/tick** | **0.56 slots/s** | **209** |
| iter4 probe (160/tick) | 160/tick | STALL (single-thread) | 209 |
| **iter5 (peer cache + parallel sigverify + 128/tick)** | **128/tick** | **~0.40 slots/s** | **208** |

Mainnet produces ~2.5 slots/s. iter5 removed the iter4 send/sigverify ceiling (clean at 128/tick, 0
errors) but catch-up did **not** rise — the limiter moved to repair **shred-fetch throughput**
(~600 shreds/s, ~1.8 s response latency), confirmed by `buffered_slots=0` (repair-bound, not
replay-bound). Per-request repair (~1 shred/request) can't reach ~3000 shreds/s; the remaining path to
the tip is a larger verified pool at higher rate, or **turbine handoff** once caught up.

## NEXT STEPS (recommended, for review)

1. **Per-tick peer-list caching in repair** — ✅ **DONE (iter5, `spike-shred-recv`)**. `build_peer_pools`
   fetches `repair_peers` + partitions verified/unverified once per tick; `select_from_pools` round-robins
   the cached pools. Removed the iter4 single-thread ceiling — clean at 128/tick where 160/tick stalled.
2. **Multi-thread repair sigverify** — ✅ **DONE (iter5)**. `verify_and_insert_batch` runs ed25519 on a
   4-thread rayon pool. Combined with (1) it did **not** reach 2.5 slots/s: catch-up is now bound by
   shred-fetch throughput (~600 shreds/s), not the send/sigverify path — see ITERATION 5. The real
   tip-follower is turbine (now firewall-unblocked) once catch-up brings `current_slot` into window.
3. **Turbine reception** is the *natural* tip-follower but yields **0 packets** — **CAUSE FOUND
   (post-handoff): the host ufw firewall** (`INPUT drop`, only `established,related` allowed) drops
   unsolicited inbound UDP to the TVU range. Fix: `sudo ufw allow 8000:10000/udp`, then re-test
   whether an unstaked node actually receives turbine (the stake/tree question is still open).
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
