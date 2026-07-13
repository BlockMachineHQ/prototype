# Replay seal throughput: the T-line (measure, then port what agave ships)

> **Status: T0 (instrumentation) + T1 (parallel lattice fold at freeze) landed on
> `wip-replay-seal`; host A/B pending.** This is the design doc for the
> `wip-replay-seal` feature branch (cut from `wip-core` @ `8f851fb` so it carries
> the Phase-2 feed code it must measure — the per-seal pending-oracle checkpoint
> blob, three frontiers). It merges into `wip` only after `wip-core` promotes.
> Successor to the S-line (`wip-replay-execute-path.md`, S1–S5 landed) and the
> W-line (`agave-parity-throughput.md`, W1/W2/W4 landed); same discipline: **port
> the mechanisms agave actually ships, never invent** (CLAUDE.md Fidelity
> discipline), every step host-A/B-gated with `mismatched=0` (among
> oracle-reconciled slots — P0-1).

## North star (unchanged from the S-line)

Sealing must comfortably clear the cluster's *peak* production rate, so a traffic
burst can never open a lag that knocks bm off the confirmed tip. **At the tip,
sealing is gate-limited by the 52% confirmation latch (~2.3–2.5 slots/s), not by
execution** — every lever here buys *catch-up/spike margin*, not at-tip rate. The
exit bar stays the S5 criterion: sustained sealing ≥ **1.5× the observed cluster
peak** on a heavy-traffic soak, `buffered_slots` deep and stable, `mismatched=0`.

## The measurement this plan is built on (2026-07-14)

Live 224-slot delta sample on the running `core-soak` (`ccc328b`, Nuremberg host,
12 cores, Jito ingress, slot region ~432.709M, heavy traffic ~1,385 tx/slot,
read cache still warming at 66% hit / 0 evicts — steady-state historical is
~84–88%):

| stage | ms/slot | share of timed wall |
|---|---|---|
| execute wall (`execute_ns`) | **211** | **84%** |
| `finalize_slot` (serial lattice fold + checkpoint bincode) | 23.7 | 9.5% |
| sanitize prefix (`sanitize_verify_ns`, post-S1) | 11.2 | 4.5% |
| `take_slot`/deshred | 4.0 | 1.6% |
| `prepare_slot` (post-WS1) | 0.45 | — |
| **timed wall** | **~250** (≈4.0 slots/s capacity) | |

Execute internals: realized parallelism **2.49×** of a **3.40×
entry-granularity DAG ceiling** (0.73 realized); `feed_dispatch` 20.9 ms/slot;
load fraction 37% (cold-ish cache; ~26% steady); handler-side commit 43.7 ms/slot
(overlapped since S2). Average **1.39 tx/entry** in this region — which is why
the tx-granularity ceiling must be *measured* (T0) before the per-tx scheduler
port (T2) is built.

Known-untimed feed-serial residue at sample time (now itemized by T0):
`harvest_votes` (second deshred + vote parse per buffered descendant),
`EntryLocks::from_entry`, `reconcile_oracle`, the per-seal pending-oracle
`checkpoint_blob` bincode (added by Backlog #6 in `ccc328b` — never yet
measured), DAG-calc, post-commit housekeeping.

## The agave 4.1.1 re-audit: what bm still lacks that agave ships

Reference worktree `/Users/aniket/Projects/Solana/agave-4.1`
(`bm-4.1-shred-exports` @ `d0c32ce4`).

1. **Per-TRANSACTION scheduler granularity.** agave's unified scheduler takes
   "new tasks (= transactions)" (`unified-scheduler-logic/src/lib.rs:3-7`);
   `create_task` pre-builds per-address `UsageQueue` Arcs off the scheduler
   thread so schedule/deschedule is ~100 ns/tx (`:56-77`). Entries are lock-
   validated as batches for identical error semantics, then unlocked and fed
   tx-by-tx with monotone task ids
   (`blockstore_processor.rs:476-569`). Handlers run **single-tx batches** and
   commit in relaxed order on the handler thread (`unified-scheduler-pool/src/
   lib.rs:556-591`), incl. per-batch `find_and_send_votes`. bm schedules
   per-ENTRY (lock-set unions ⇒ false inter-entry conflicts), which is what caps
   the DAG ceiling at 3.40×.
2. **Parallel lattice fold at freeze.** agave's `calculate_delta_lt_hash` runs
   `par_iter().fold_chunks(128, LtHash::identity, ..)` + `reduce(mix_in)` on
   `thread_pool_foreground` (`runtime/src/bank/accounts_lt_hash.rs:102-197`),
   mixed into the accumulator once (`update_accounts_lt_hash`, `:27-31`). bm's
   `mix_slot_delta` was a serial fold under the bankhash lock on the feed thread.
3. **Partial/incremental replay.** agave overlaps entry fetch/verify with
   execution via per-bank `ConfirmationProgress` watermarks
   (`replay_stage.rs:1459-1534`, fetch `blockstore_processor.rs:1725-1737`) — a
   bank replays across many loop iterations while its shreds arrive. bm replays
   only complete slots. The linear-chain analog is the deferred S4 prep pipeline
   (stateless deshred/sanitize/locks/verify-spawn ahead; execute/commit/freeze
   stay serial — agave itself freezes the parent before the child exists,
   `bank.rs:1287`).
4. **Config parity.** Replay uses `limit_to_load_programs = false`
   (`bank.rs:4164`; failed cache-slot assignment retries instead of aborting the
   batch) — bm still passes `true` (P1, `driver.rs`). agave's read-cache default
   budget is 3.0/3.1 GB lo/hi (`accounts_db.rs:1034-1049`) vs bm's 2 GiB default.

## The plan (measured order, each step host-A/B-gated, `mismatched=0`)

### T0 — Instrument before building ✅ LANDED

- **Tx-granularity DAG ceiling** (`locks.rs::critical_path_tx_dag_ns` +
  `bm_replay_critical_path_txdag_ns_total`): the entry-DAG hazard bookkeeping at
  per-tx tasks, weights = each entry's measured `svm_ns` split uniformly across
  its transactions (bm executes per-entry batches, so per-tx wall time does not
  exist; the totals match the entry DAG exactly, so
  `txdag_ceiling − dag_ceiling` is directly the parallelism the per-entry lock
  unions give away). **This sizes T2 before it is built** — at 1.39 tx/entry the
  win may be modest; the port only proceeds if the measured gap justifies it.
- **Feed-residue itemization**: `bm_replay_{entry_locks,dag_calc,harvest_votes,
  oracle_reconcile,checkpoint_seal,housekeeping}_ns_total`. With the existing
  take/prepare/sanitize/execute/finalize counters, the timed stages now account
  for ~the whole per-slot wall; the remainder is genuine idle/gate wait.
  `checkpoint_seal_ns` gives the first-ever cost of the Backlog #6 per-seal
  pending-oracle bincode.

Exit gate: one host run; re-rank T1–T3 from `txdag_ceiling` and the residue
split. **Done — see "Host A/B (2026-07-14)" below; verdict: T2 NO-GO, T3
promoted.**

### T1 — Parallel lattice fold at freeze ✅ LANDED + host-validated (2026-07-14)

`driver.rs::mix_slot_delta` now computes the slot's delta lt-hash in parallel
128-pubkey chunks on the exec pool (idle at freeze — the slot's handlers have
joined), exactly agave's `fold_chunks(128)` + `reduce(mix_in)` shape, then mixes
the delta into the accumulator once (`AccountsLtHash::mix_in_delta`). The WS1
vote-timestamp mirror stays a serial pre-pass (per-pubkey net values; order
across distinct pubkeys is irrelevant). **Byte-identical by the lattice's
commutative/associative element-wise wrapping add — the same property agave's
own parallelism relies on**; the vote oracle proves it on host. Expected:
`finalize_slot` 23.7 → single-digit ms/slot. **Measured: 7.4 ms/slot at tip
(~3.3× reduction, ~16 ms/slot recovered), `mismatched=0` — byte-identity
oracle-proven.**

Rider (T0-gated): if `checkpoint_seal_ns` or the finalize-internal checkpoint
serialization (full bincode of the ≤512-entry bank-hash chain per slot,
`driver.rs::finalize_slot`) measures large, make it incremental — bm-own
persistence, no protocol surface. **Measured small (0.6–1.2 ms/slot) — rider
not needed.**

### T2 — Per-transaction task granularity — ❌ NO-GO (T0 measured the gap at ~5–6%)

Align the scheduler to agave's actual granularity (§1 above): per-tx tasks with
monotone ids; per-address usage queues pre-built during the Phase-1 sanitize
prefix (agave's off-thread `create_task`); keep the batch-level lock validation
for identical error semantics; handlers execute single-tx batches + commit +
vote-scan (bm already commits on handlers, S2); keep bm's handler sizing
(cores − reserve, **not** agave's `cpu/4` default — the W4 caveat). D1's parent
capture stays commit-order-independent under per-tx dispatch by the same
invariant S2 documented: conflicting writers are never concurrent and dispatch
in slot order (per-address FIFO). Keep the entry-granularity path env-selectable
for A/B. Proceed **only if** T0's measured `txdag_ceiling` gap justifies the
risk; watch per-batch overhead multiply (program-cache replenish per single-tx
batch — agave pays this too, with cooperative loading).

**Verdict (2026-07-14 host measurement, below): the per-entry lock unions give
away only ~5–6% of DAG parallelism (`txdag_ceiling` 3.53 vs `dag_ceiling` 3.32
at tip; cumulative 156.3 vs 165.8 ms/slot critical path over 1,135 slots). The
1.39 tx/entry prediction held — a structural port of per-tx tasks cannot buy
more than that ceiling gap. NO-GO; revisit only if mainnet entry batching
changes materially.**

### T3 — S4 cross-slot prep pipeline (PROMOTED — next up, re-scoped from T0 data)

Prep-ahead of **stateless** work only, on parent-contiguous buffered slots into
a bounded look-ahead: deshred, hash/sanitize, lock-set builds, verify spawn.
Execute/commit/freeze stay strictly serial across slots (fidelity: agave freezes
the parent first, `bank.rs:1287` — no execute overlap). A prepped
non-canonical slot is discarded, never fatal. Hides take (4.0) + sanitize (11.2)
+ locks + part of the harvest residue. Inherits the salvage notes in
`wip-replay-execute-path.md` S4.

T0 sharpened the target list (per-slot, at tip): sanitize 14.9 + `dag_calc` 5.9
+ take 5.0 + `entry_locks` 3.9 = **~30 ms/slot of stateless prep** T3 can hide,
plus the harvest finding below: `harvest_votes` scales with buffered depth
(9.5 ms/slot at tip → **24–27 ms/slot during deep catch-up**, exactly when
capacity matters most) — bounding/amortizing the descendant peek belongs in T3's
scope.

### T4 — Config-parity riders

`limit_to_load_programs = false` (agave `bank.rs:4164`; also the P1 fidelity
item, Backlog #15); read-cache budget toward agave's 3.0/3.1 GB default where
host RAM allows; confirm the W2.1 seed path on a saturating soak
(`base_cache_seed_total` is still 0 on every run to date).

## Host A/B (2026-07-14): T0 verdict + T1 validation

Nuremberg host (12 cores, Jito loopback ingress), same warm store, live swap:
**A** = the promoted zero-RPC wip-core build (`ee9b2b2`, docs-only delta from
`6d6517a`), **B** = `wip-replay-seal` `e884be4`. A was clean-stopped
(`soak_finish rc=0`, final slot 432,717,879); B clean-resumed at the exact same
slot, caught up the ~295-slot swap gap in ~280 s, and continues as the T-line
soak (`seal-soak` tmux). B evidence window: slots ~432,717,880–432,719,014+
(epoch 1001), 1,135 slots at sample time, `mismatched=0` among oracle-reconciled
(10,418 matched cumulative — the persisted oracle state carried across the swap).

**A-side (at tip, gate-limited, 16×10 s windows):** 2.40–2.51 slots/s; per-slot
execute 165–200 ms, **finalize 22–25 ms**, sanitize 10–12, take 4–6, prepare
~0.5; `dag_ceiling` 3.1–4.6, realized 2.3–3.0, load_fraction 0.29–0.33;
feed_dispatch 17.8–23.5 ms/slot.

**T1 (parallel freeze fold): CONFIRMED.** finalize 6.7 ms/slot mid-catch-up,
7.4 ms/slot at tip — ~3.3× down, ~16 ms/slot recovered; bank hashes
byte-identical by oracle.

**T0 (tx-DAG ceiling): T2 NO-GO.** Cumulative critical path over 1,135 slots:
tx-DAG 156.3 ms/slot vs entry-DAG 165.8 ms/slot — the per-entry lock unions
give away only **~5.7%** (at-tip window `txdag_ceiling` 3.53 vs `dag_ceiling`
3.32, +6.2%; mid-catch-up 3.90 vs 3.77, +3.4%). The 1.39 tx/entry prediction
held: agave's per-tx task granularity has almost nothing to recover on mainnet
entry shapes at entry-batch execution.

**T0 (residue itemization), per-slot [cumulative / at-tip window]:**
`harvest_votes` 10.3 / 9.5 (but 24–27 during deep catch-up — scales with
buffered depth, the one new structural finding); `dag_calc` 5.8 / 5.9;
`entry_locks` 3.5 / 3.9; `oracle_reconcile` 1.4 / 1.2; `checkpoint_seal`
0.6 / 1.2 (Backlog #6 cost is real but small — no T1 rider needed);
`housekeeping` ~0.06.

**Caveat:** B's catch-up ran 2.7→3.4 slots/s on a cold-restarted read cache
(higher `svm_load`), so this swap is **not** a like-for-like capacity A/B
against the 2026-07-14 warm-cache ~4.0 slots/s sample; the T1 gain shows up in
the finalize wall, not yet in net catch-up rate.

**Re-ranked plan:** T2 out; **T3 is next** (~30 ms/slot of stateless prep +
the harvest catch-up scaling); T4 riders unchanged.

## Exit gate

S5 criterion, re-cited with the P0-1 qualification: on a heavy-traffic host soak
— sustained sealing ≥ 1.5× observed cluster peak, `buffered_slots` deep/stable,
`mismatched=0` among oracle-reconciled slots, reported with commit / hardware /
ingress / slot range. Rough arithmetic (revised post-A/B, T2 out): warm cache
(~26% load fraction) + T1 (measured −16 ms) + T3 (~30 ms of hidden prep + the
harvest catch-up scaling) ⇒ timed wall ~180–200 ms ≈ **5 slots/s** on the
12-core box. T0 measured the tx-DAG ceiling at ~3.5× (not ≳5×), so the
24–32-core envelope (`agave-parity-throughput.md` "Hardware envelope") is
bounded by the same entry-DAG ceiling, not unlocked by per-tx granularity.
