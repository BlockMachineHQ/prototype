# Replay seal throughput: the T-line (measure, then port what agave ships)

> **Superseded execution plan.** The active operation is
> [Agave replay alignment](agave-replay-alignment.md), with state and next action
> in [STATUS](../../STATUS.md). The T-line selectors, metrics, host actions and
> phase instructions below describe their historical revisions, not current work.

> **Document class:** historical measurement and implementation rationale.
> Current replay/seal behavior and metrics come from `lib/replay/src/`; current
> state comes from `STATUS.md`; remote-machine rules come from `CLAUDE.md`.
>
> **Status at the historical revision:** the safe-core cleanup is promoted through `wip-core` into
> `wip`. It retires and deletes cross-slot prep, the BSP
> executor, tx-DAG measurement, schedule-level measurement, and all associated
> selectors/metrics. The entry-granularity dataflow executor is the only replay
> scheduler. Bounded harvest and entry-DAG-stat workers remain with automatic
> inline fallback; `prepare_slot`, `bm_replay_prepare_slot_ns_total`,
> `bm_replay_critical_path_dag_ns_total`, `bm_replay_dag_calc_ns_total`, and
> `bm_replay_harvest_votes_ns_total` remain. The full local matrix and bounded
> default-jemalloc host gate pass
> ([report](../reports/2026-07-14-safe-core-cleanup-soak.md)).
>
> **Historical T-line disposition:** T0+T1 were host-validated, T2 was NO-GO,
> and the corrected harvest/DAG worker candidate passed its bounded host gates.
> The source branch was retired at historical head `6e8a23c`; that head must not
> be host-A/B'd because it predates the prune-safe harvest correction. Every
> dated measurement below remains historical evidence for its tested artifact.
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

## Historical measurement this plan was built on (2026-07-14)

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

Reference revision `BlockMachineHQ/agave:bm-4.1-shred-exports` @ `d0c32ce4`;
the former dedicated local worktree has been retired.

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
   only complete slots. The historical T3 experiment tested a bounded
   linear-chain prep analog; it was later rejected and is now removed.
4. **Config parity.** Replay uses `limit_to_load_programs = false`
   (`bank.rs:4164`; failed cache-slot assignment retries instead of aborting the
   batch) — T4 now matches it. agave's read-cache default budget is 3.0/3.1 GB
   lo/hi (`accounts_db.rs:1034-1049`); bm already defaults to 4 GiB (S3), so no
   downward retune was needed.

## Historical plan and disposition

### T0 — Retained residue metrics; retired tx-DAG metric

- **Historical tx-granularity DAG ceiling**
  (`bm_replay_critical_path_txdag_ns_total`, now retired): the entry-DAG hazard bookkeeping at
  per-tx tasks, weights = each entry's measured `svm_ns` split uniformly across
  its transactions (bm executes per-entry batches, so per-tx wall time does not
  exist; the totals match the entry DAG exactly, so
  `txdag_ceiling − dag_ceiling` is directly the parallelism the per-entry lock
  unions gave away). It sized T2 before implementation; the NO-GO result below
  completed that purpose, so the measurement code and metric are now removed.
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
in slot order (per-address FIFO). This remained a historical proposal only: T0
rejected it before implementation, and no per-transaction executor or selector
exists.

**Verdict (2026-07-14 host measurement, below): the per-entry lock unions give
away only ~5–6% of DAG parallelism (`txdag_ceiling` 3.53 vs `dag_ceiling` 3.32
at tip; cumulative 156.3 vs 165.8 ms/slot critical path over 1,135 slots). The
1.39 tx/entry prediction held — a structural port of per-tx tasks cannot buy
more than that ceiling gap. NO-GO; revisit only if mainnet entry batching
changes materially.**

### T3 — S4 cross-slot prep pipeline — RETIRED after final NO-GO

The historical experiment prepared **state-independent** work on the
fork-choice-preferred, parent-contiguous buffered chain: non-destructive deshred,
Agave's statically loaded `RuntimeTransaction<SanitizedVersionedTransaction>`
state, raw signatures, PoH, and ticks. Two depth-16 checks did not demonstrate a
causal net uplift, so the safe-core cleanup deletes the worker, cache,
peek/consume replay path, selector, and prep metrics. There is no opt-in prep
mode.

The Agave source audit tightened the original scope: **dynamic v0 ALT loading is
not stateless**. It reads parent account state and the exact child `SlotHashes`,
which do not exist until the parent freezes (`bank.rs:1287`). T3 therefore used
Agave's existing two-state RuntimeTransaction boundary: static construction ran
ahead; after the real `prepare_slot`, exact ALT loading transitioned each tx to
`SanitizedTransaction`, then lock sets are built. No predicted SlotHashes, ALT
fingerprints, or future account-state guesses were used. Execute/commit/freeze
remained strictly serial across slots.

The former selected-prep path consumed its predecoded slot before seal. That
special consume path is removed; selected slots now always use the authoritative
`take_slot` path.

**Completed-slot immutability invariant (`656b90a`).** The retired T3
peek/consume path originally required the authoritative slot to remain stable.
The window still ports Agave blockstore's two
pre-mutation checks: reject a new data index at or beyond an established
`last_index`, and reject a first `LAST_SHRED_IN_SLOT` below the prior
`received = highest_index + 1` height. Agave's 32,768 data/code index bounds are
also enforced before mutation. Completion compares exact
`consumed == last_index + 1` in `u64`, not permissive or wrapping overshoot;
coding and in-flight FEC output are ignored once complete. Exact duplicate data
still follows Agave's presence-first ordering. Resident, recovered-LAST,
false-completion/index-overflow, and spill/promotion regressions pin the admitted
semantic data set once completion is established. This is not full duplicate-slot
parity: bm still lacks Agave's duplicate proof/dead-slot machinery (P0-10), so a
rejected shorter first-LAST conflict can leave the current version incomplete.

Two measured residues still move off the feed independently:

- `bmReplayHarvest` parses the bounded 128-slot descendant window and wakes the
  feed; only the feed applies votes after rechecking the exact fork-choice root.
  Spawn failure or worker disconnect switches automatically to inline harvest.
- `bmReplayStats` computes the retained entry-DAG ceiling after successful
  finalize. The complete slot profile travels with the DAG job so
  numerator/denominators cannot split across metric intervals; its queue is
  bounded and saturation calculates inline. Spawn failure or disconnect also
  switches automatically to inline calculation.

**Root-prune/relink invariant (`57a62d0`).** `ForkChoice::set_root` deletes
disconnected subtrees and their vote weights. Harvest dedup therefore survives a
root advance only for slots still tracked below the new root; a pruned slot is
made eligible for re-harvest if repair later reconnects it. Clearing all dedup
would reparse the full 128-slot window per commit; retaining only tracked slots
keeps the common path once-only while restoring the dropped vote input exactly
where the fork-choice tree dropped it. The regression models a disconnected vote
block, root prune, repair relink, and vote re-application, while asserting that a
connected descendant remains deduplicated.

The prep signals from this experiment are retired. Historical local verification
on corrected candidate `656b90a`: changed-file
rustfmt, workspace all-target check, release build, `bm` 14/14, `bm-replay`
82/82, and `bm-shred` 42/42. Workspace-wide fmt remains baseline-red on
pre-existing drift. The host A-B-A passed exact hash/vote accounting,
repair-gap recovery, clean resume/exits, and no material throughput regression;
full evidence and residual risks are in the
[host report](../reports/2026-07-14-replay-seal-completed-slot-ab.md).

T0 sharpened the target list (per-slot, at tip): sanitize 14.9 + `dag_calc` 5.9
+ take 5.0 + `entry_locks` 3.9 = ~30 ms/slot. Exact ALT/lock completion leaves
the 3.9 ms lock build on the feed; T3 targets the remaining **~26 ms/slot**,
plus the harvest finding below: `harvest_votes` scales with buffered depth
(9.5 ms/slot at tip → **24–27 ms/slot during deep catch-up**, exactly when
capacity matters most) — bounding/amortizing the descendant peek belongs in T3's
scope.

### T4 — Config-parity riders — PARTIAL, candidate host-exercised

`limit_to_load_programs = false` is implemented (agave `bank.rs:4164`; also the
P1 fidelity item in Backlog #15). The read-cache rider required no change: S3
already made bm's default 4 GiB, above agave's 3.0/3.1 GB lo/hi. The remaining
host observation is to confirm the W2.1 seed path on a saturating soak
(`base_cache_seed_total` has stayed 0 on prior runs).

## Historical host A/B (2026-07-14): T0 verdict + T1 validation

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

**Historical re-ranked plan:** T2 was rejected; corrected T3/T4 passed the
bounded A-B-A below. The subsequent worker split kept harvest+DAG workers on and
selected prep depth zero. The later final prep check rejected prep entirely; the
safe-core cleanup now removes it. The current promotion gates live in `STATUS.md`.

## Historical host A-B-A (2026-07-14): corrected T3/T4 bounded gate

Exact code `656b90a`, Nuremberg 12-vCPU AMD EPYC 9645, Jito loopback, epoch
1001. One binary and store lineage were run inline → default T3 → inline. Each
primary window was 315 seconds with lag above 256:

| Path | Slot range | slots/s | tip slots/s | SVM load ms/slot | take + harvest ms/slot |
|---|---:|---:|---:|---:|---:|
| Inline A1 | 432758537-432759852 | 4.175 | 2.352 | 140.6 | 20.57 |
| Default T3 B | 432759977-432761274 | 4.117 | 2.429 | 213.2 | 6.12 |
| Inline A2 | 432761909-432763221 | 4.156 | 2.432 | 173.4 | 18.81 |

T3 was 1.2% below the controls' 4.166 mean while its summed account-load callback
elapsed time was 36% higher than their mean. It removed 13.57 ms/slot of
take+harvest feed work (14.48 ms/slot including feed dispatch), with 853 prep
hits / 444 misses / 291 discarded (65.8% hit rate), but consumed 224.7 ms/slot
of off-thread prep elapsed wall time. This is a correctness/no-material-regression
PASS, not proof of net uplift.

All full-run slot deltas matched computed and oracle-matched deltas one-for-one;
`mismatched=0` among oracle-reconciled slots, `cluster_only=0`, `bm_fatal=0`,
exact vote accounting, no replay/repair drops, no overflow/prefetch faults, and
clean `rc=0` checkpoints. A2 took 113 s to honor Ctrl+C during a deep ready burst,
reproducing the known shutdown-latency blocker. Full method, accounting, and raw
evidence paths: [host report](../reports/2026-07-14-replay-seal-completed-slot-ab.md).

## Historical host A-HD-A (2026-07-14): T3 worker split

Exact code `656b90a` was rerun with prep disabled, ten execution threads, and an
explicit 8-GiB read-cache budget. Inline harvest+DAG controls bracketed their
combined bounded-worker path after at least 750 warm-up slots; each primary
window was 317 seconds with lag at or above 4,978:

| Path | Slot range | slots/s | entries/s | transactions/s |
|---|---:|---:|---:|---:|
| Inline A8-1 | 432764762-432765988 | 3.868 | 3,575.6 | 5,023.1 |
| Workers HD8 | 432766788-432768137 | 4.230 | 3,868.2 | 5,511.1 |
| Inline A8-2 | 432769100-432770292 | 3.760 | 3,710.3 | 5,177.8 |

HD8 was 10.9% above the controls' raw slot-rate mean; alternative entries/s and
transactions/s rates were +6.2% and +8.1%. Those units do not normalize execution
cost or conflicts. Its slot range was lighter and more parallelizable, so the
full delta is not a causal worker claim and harvest is not separated from DAG.
It supported retaining the bounded harvest/DAG workers. The later final prep
check retired prep instead of keeping an opt-in.

The 8-GiB cache override had zero evictions and at least 20.44 GiB full-capture
Linux `MemAvailable`; it caused no observed memory pressure but was not compared
against 4 GiB. The portable default remains 4 GiB and Nuremberg uses 8 GiB as a
tuning override. Full method, memory, correctness, and qualification:
[worker-split report](../reports/2026-07-14-replay-seal-hd8-ab.md).

## Exit gate

S5 criterion, re-cited with the P0-1 qualification: on a heavy-traffic host soak
— sustained sealing ≥ 1.5× observed cluster peak, `buffered_slots` deep/stable,
`mismatched=0` among oracle-reconciled slots, reported with commit / hardware /
ingress / slot range. T1 is measured, T2 is out, harvest+DAG workers remain on,
and prep is retired. The best historical aligned split window was 4.230 slots/s; sustained
5 slots/s has not been demonstrated and is no longer projected from additive
component timings. T0 measured the tx-DAG ceiling at ~3.5× (not ≳5×), so the
24–32-core envelope (`agave-parity-throughput.md` "Hardware envelope") is
bounded by the same entry-DAG ceiling, not unlocked by per-tx granularity.
The soak must also exercise a repaired parent gap after root advance and show no
zero-subtree confirmation stall; local prune/relink coverage is necessary but not
host liveness evidence.
