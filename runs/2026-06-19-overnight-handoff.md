# 2026-06-19 overnight handoff — replay fix loop (deploy-slot panic + next)

Autonomous overnight session on `spike-shred-recv`. Goal from the user: test+fix
replay in a loop, make shred-ingestion changes if required, try snapshot download
parallel to shred ingestion once, use multiple branches if needed.

> Status legend: ✅ done+validated · 🟡 done, validation pending · 🔬 experiment · ⏭️ next

---

## TL;DR (read this first)

- ✅ **Root cause of the iter-6 residual panic, precisely identified.** The
  "bpf core-BPF migration panic" hypothesis was wrong. It is the BPF *upgradeable
  loader* `deploy_program!` macro asserting `clock.slot == program_cache_for_tx_batch.slot()`
  (agave `solana-program-runtime` `deploy.rs`). Confirmed via mainnet RPC: slot
  **427307308** contains a `deployWithMaxDataLen` of program
  `GFRP4yXUjvcQemf2zRJN8w9sPNaDk5PyBUQdPHD1AzLp` (programdata
  `CpBZLicLaemF2fLJSwRTbgtUeUH5Fsrmrzx9V5xQoSNb`).
- 🟡 **Fix committed (`998f2da`):** advance the SVM processor's internal
  `(slot, epoch)` every slot via `TransactionBatchProcessor::new_from(slot, epoch)`
  in `prepare_slot`. This **disproves** the CLAUDE.md/memory claim that the frozen
  internal slot is unfixable without `dev-context-only-utils` — `new_from` is a
  public, non-dev API and preserves the shared program cache through its Arc.
- ⏭️ The second prior skip (ALT-not-found @ **427307716**) — was it a cascade off
  the deploy panic or independent? (answered below from the test run.)

---

## What changed (code)

### `lib/replay/src/driver.rs` — `998f2da`
- `processor` field is now `Mutex<TransactionBatchProcessor<SingleForkGraph>>`
  (interior mutability so `prepare_slot(&self)` can replace it; feed is
  single-threaded → no contention).
- `prepare_slot` now rebuilds the processor via `new_from(slot, epoch)` so its
  internal slot matches our synthesized `Clock.slot`. The deploy/upgrade assert
  passes; also unfreezes program-cache effective-slot gating (post-snapshot
  deploys resolve current instead of stale).
- `execute` / `refresh_sysvar_cache` lock the processor.
- Builds clean; 4/4 replay unit tests pass locally.

---

## Test methodology (host)

Deterministic re-test by rebuilding the store from the **local** archives (full
`snapshot-427222426` + `incremental-…-427307197`, both present on host) so replay
restarts at snapshot slot **427307197** and re-hits 427307308. Mainnet RPC
(Triton, friend's) used to confirm block contents / validate state. Mainnet tip
during the session: ~427381818 (we are ~74.6k slots behind → replaying historical
slots the RPC has full data for; pure repair catch-up at ~0.3 slots/s never
reaches the tip — see "catch-up" below).

Host scripts added under `runs/` (scp'd to `/home/sol`):
- `capture-pristine.sh` — unpack fresh + freeze at phase 5 + copy `db.pristine`
  (race-fixed: waits for bm to exec before the liveness check).
- `freeze-pristine.sh` — attach to an already-running bm, freeze at phase 5, copy.
- `run-replay-test.sh` — reset store from `db.pristine` and run (quiet logging).
- `check-replay.sh` / `grep-matches.sh` — extract rare replay events from a huge
  log in one pass (decouples slow grep from the SSH idle-reset).

### ⚠️ Operational gotchas learned this session
- **RUST_LOG=info produces a 291 GB log in ~2.5h of replay** — the
  `solana_vote_program::vote_state` "dropped vote … failed to match hash" lines
  (one multi-KB line per vote tx; expected no-consensus replay noise). ALWAYS run
  replay with `RUST_LOG=info,solana_vote_program=error`. (run-replay-test.sh does.)
- SSH to the host idle-resets on long-held commands (slow greps). Run heavy work
  detached on the host and poll small result files.

---

## Test result: deploy fix @ 427307308

<!-- FILLED FROM matches.txt -->
(pending)

## Second skip: ALT-not-found @ 427307716

<!-- cascade vs independent -->
(pending)

---

## 🔬 Experiment: snapshot download ∥ shred ingestion

**Question:** overlap the (~20-30 min) snapshot download/unpack with TVU shred
ingestion so the `ShredWindow` is warm by the time the store is ready.

**What's already parallel:** `lib/snapshot/src/fetch.rs::run_pair` downloads the
full (~115 GB) and incremental (~1.15 GB) archives concurrently, but barriers on
both before returning. The incremental carries the manifest → leader schedule.

**Feasible plumbing** (what an implementation would do):
1. Discover pair (gossip).
2. Download the **incremental first** (small/fast) → `parse_manifest_seed` →
   `build_from_epoch_stakes` → `SlotPubkeys` (leader schedule).
3. Spawn TVU sockets + prefilter + sigverify (needs the leader schedule, now
   available) + FEC decode → `ShredWindow`, **and** repair — on threads, while
   the full archive downloads + unpacks into the store.
4. When the store is ready: init `ReplayDriver`, attach `spawn_feed` to the
   already-warm window.

**The catch — why it does NOT help our case (the decisive finding):** the
prefilter window is anchored at `[root, root+1024]` with `root = snapshot_slot`.
Live turbine/repair shreds collected during the download are at the **live tip**,
which is **~74.6k slots ahead** of the snapshot slot (the snapshot is hours
stale). They fall outside `[root, root+1024]` and are discarded; even if we
widened the window, those shreds are tens of thousands of slots ahead of where
replay *starts*, so they're unreplayable until repair bridges the gap — which at
~0.3 slots/s never happens.

**Conclusion:** download∥ingestion warming is only worthwhile paired with a
**fresh snapshot** (within ~1024 slots of tip). For catch-up from a stale
snapshot — our entire operating regime — the single highest-leverage lever is
**repair throughput**, not download/ingest overlap. Recommend NOT building the
overlap until/unless a fresh-snapshot strategy exists; prioritize repair instead.
A from-scratch cold start was not re-run this session (the store was reused), so
the overlap was analyzed rather than benchmarked end-to-end.

---

## ⏭️ Next steps (prioritized)

1. (pending, depends on results)

---

## Catch-up throughput note

Replay is gated by repair at ~0.3 slots/s (per-peer rate-limited; see the
2026-06-18 overnight report). This bounds the whole test loop and means a stale
snapshot never reaches the live tip. The single highest-leverage perf item for
"catch-up to tip" remains repair throughput, NOT download/ingest overlap.
