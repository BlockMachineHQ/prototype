# Catch-up throughput: investigation + future proposals

> **Status: LANDED** (merged to `wip`). The "What landed this session" changes
> below shipped; the B1/B2 items remain future proposals. Vote-driven fork choice
> has **also since landed** (always-on), which supersedes the "no fork choice by
> design" framing in the resume-stall note below.

Status as of this session (12-core Nuremberg host, mainnet, snapshot slot
428093711, gossip-vote tip ≈ 2.4 slots/s):

- **Repair**: 0.87 → decoupled, works a 1024-slot window, completes at replay's
  pace with headroom (transient bursts to ~5.2 slots/s).
- **Replay**: ~1.0 → **steady ~2.1–2.3 slots/s** (was a 0.9↔1.9 sawtooth).
- **Fidelity**: `bm_bankhash_mismatched_total = 0` across every run.
- **Resume**: ~9 s restart vs ~17 min re-extract — validated end-to-end.

bm now runs at ≈ the cluster's production rate. It is **not yet comfortably above
it**, so the multi-10k-slot snapshot→tip lag shrinks only slowly. The remaining
ceiling is analysed below, with two future proposals (B1 / B2).

---

## What landed this session

In dependency order (oldest → newest). All committed + pushed + validated on the
host with `mismatched=0`.

| commit | change | effect |
|---|---|---|
| `857bf0f` | resumable checkpoints (R0–R2) + multicore scaffolding (M0–M3) | slot-granular commit, atomic lattice checkpoint, resume read path |
| `925d030` | **SIMD-83-aware intra-entry lock check** | replay stopped halting on the first mainnet slot (see below) |
| `ba9a3ea` | repair per-tick budget scales with verified pool | lifted the fixed 128-req/tick ceiling |
| `2851180` | repair probe-first send loop + deeper discovery | discovery no longer starved by greedy lowest-first data sends |
| `2ae91d9` | (revert of a backfired vote-timestamp cache) | — |
| `97609ac` | **replay dependency-level parallel scheduler** | execute parallelism 2.0× → 3.5× |
| `6d36ff6` | parallelize per-slot vote-timestamp gather | `prepare_slot` 106 → 17 ms/slot |
| `4e4e2fa` | repair redundant data requests (×3) | cut tail-shred latency; repair ceiling 2.1 → ~5.2/s |
| `8f80c80` | repair frontier probe 128 → 512 | repair builds a deep lead; replay sawtooth → steady |
| `9a42dbe` | instrument per-slot critical path + parallelism ceiling | the Front-C measurement below |

### The SIMD-83 bug (was halting replay immediately)

The M1 parallel-grouping lock guard (`lib/replay/src/locks.rs`) rejected any entry
whose transactions touched the same account. Under **SIMD-0083
`relax_intrabatch_account_locks`** (active on mainnet, pubkey
`4WeHX6QoXCCwqbSFgi6dxnB6QsPo6YApaNTH7P4MLQ99`) that is legal: agave
`accounts.rs::lock_accounts` skips the intra-batch `AccountInUse` check and the
SVM sequences such transactions in order via its in-batch `AccountLoader` cache
(`transaction_processor.rs:446`). `EntryLocks::from_entry` is now feature-gated —
it unions the entry's locks when SIMD-83 is active and only hard-errors (dead
block) when it is inactive, matching agave's `queue_batches_with_lock_retry`.

---

## The bottleneck moved three times

This is the key narrative: each fix exposed the next constraint.

1. **Repair-bound (start).** 100 % of forward progress is via UDP repair — the
   snapshot is ~hours behind the tip, so live turbine shreds are outside the
   prefilter window and discarded (`bm_decode_completed_total = 0`). A fixed
   `REQUESTS_PER_TICK = 128` over 100 ms ticks capped sends at 1280 req/s ≈ 1.9
   slots/s (≈658 shreds/slot). Replay kept pace at ~1/s.

2. **Replay-bound (after repair scaling).** Repair hit 3.3/s; replay became the
   wall at ~1/s. **Measured: not I/O-bound** (`%iowait = 0`, ~48 % idle CPU) —
   the consecutive-run entry grouping only achieved **2.0× execute parallelism**
   on 12 cores. The dependency-level scheduler raised that to **3.5×** (execute
   670 → 434 ms/slot, replay → ~2.1/s).

3. **Coupling-bound (after the scheduler).** Replay (~2/s) out-paced repair's
   *shallow-lead* rate, drained the buffer to 0, and stalled — the observed
   sawtooth. Repair was running far under its budget (~365 of ~1700 req/tick:
   cooldown/unique-key bound) with thousands of idle peers, while slot completion
   was gated by slow **tail shreds**. Redundant requests (×3, first response
   wins) + a deeper frontier probe (512) let repair build a 1024-deep working
   window; replay smoothed to a steady ~2.1–2.3/s.

### Repair tuning (final constants, `lib/shred/src/repair.rs`)

| const | value | why |
|---|---|---|
| `PER_PEER_REQUESTS_PER_TICK` | 0.6 | ≈6 req/s/peer, under the throttle onset; budget = `verified × 0.6` |
| `MAX_REQUESTS_PER_TICK` | 2048 | guards the single repair thread's recv+insert path |
| `FRONTIER_PROBE_SLOTS` | 512 | discover/fetch far enough ahead to build a replay buffer |
| `MAX_REPAIR_TARGET_SLOTS` | 1024 | within the prefilter `root+1024` window |
| `MAX_MISSING_PER_SLOT` | 128 | keep the budget fed |
| `REQUEST_REDUNDANCY` | 3 | spend idle budget to cut tail-shred latency |
| `REQUEST_EXPIRATION` | 4 s | bound `in_flight` at high send rates |
| `VERIFIED_POOL_TARGET` | 4096 | spread load thinly; pool plateaus at reachable peers |

---

## Front C: the replay parallelism ceiling

`9a42dbe` added per-slot critical-path instrumentation: `critical_path_svm_ns` is
the sum over dependency levels of the **slowest** entry's SVM time (the time a
perfect, infinite-core, barrier-free scheduler would approach), so
`execute_svm_ns / critical_path_svm_ns` is the parallelism **ceiling**.

Measured (steady state, ~2.29 slots/s):

```
achieved parallelism = execute_svm_ns / execute_ns      = 28437 / 8100 = 3.51x
ceiling (BSP)        = execute_svm_ns / critical_path_ns = 28437 / 7097 = 4.01x
execute = 75% of replay wall;  sanitize 11%, commit 9%, prepare 5%
```

**The intra-slot parallelism ceiling is only ~4×, and we are already at 3.5×.**
The execute phase is **dependency-bound by hot-account chains**: a popular
AMM/oracle/token account written by many transactions in sequence forms a long
causal chain (the 47–54 dependency levels per slot are largely one chain), and
those writes are causally serial — RAW/WAW/WAR hazards, see
`schedule_levels` in `lib/replay/src/locks.rs`. agave faces the identical limit;
it keeps up because validators run 24–64 cores and pay a lower per-tx SVM cost
(warm in-memory accounts vs bm's overlay-over-rocksdb path).

Consequence: the ~34 % idle CPU during a run is execute being dependency-bound
(~3.5 of 12 cores) **plus** the serial phases (`sanitize`/`commit`/`prepare`).
Reclaiming it **cannot** come from more intra-slot parallelism (capped at ~4×) —
it needs **cross-slot** parallelism.

Per-tx cost is ~1.3 ms (1.35 s SVM ÷ ~1030 txs/slot). `%iowait = 0` ⇒ account
loads hit cache, not disk ⇒ per-tx cost is SVM-execution-bound, not load-bound,
so larger RAM caches (the 77 % free memory) would not move it. This is why the
box is **latency/dependency-bound, not resource-bound**.

---

## Future proposals

### B1 — intra-slot async DAG + serial-phase trim (moderate, ~cluster rate)

Replace the level-barrier (BSP) executor with a work-stealing DAG: run each entry
as soon as *its* dependencies commit, rather than waiting for the whole level —
removing the 47–54 per-slot commit barriers and filling the gaps the barriers
leave. Plus parallelize/pipeline `sanitize` (11 %) and shave `commit` (9 %).

- **Upside**: bounded by the ~4× ceiling → ~2.6–3.0 slots/s. Exceeds the cluster
  rate, so the lag stops growing and shrinks slowly (~days for a 108k backlog).
- **Risk**: low–moderate. Commit ordering for the lattice is order-independent
  for disjoint accounts (already relied on); the oracle hard-halts any
  divergence. Mostly a rework of `execute_and_commit_group` + `feed.rs`.
- **Note**: the measured ceiling (4.0×) is the *BSP* ceiling (sum-of-level-max);
  the true async-DAG ceiling (longest weighted path) can be higher when each
  level's heaviest entries lie on *different* chains. Worth computing the true
  critical path first to size the win precisely.

### B2 — cross-slot speculative execution (high, fast catch-up)

Treat a window of future slots as one dependency graph and run independent
future-slot transactions on the idle ~8 cores while the current slot's
hot-account chain runs. Most of slot N+1's transactions touch accounts slot N
never modified, so they can execute against N's pre-state and commit once N's
overlapping writes land.

- **Upside**: uses the idle CPU → potentially 4–6 slots/s → catches a 108k lag in
  hours, not days.
- **Risk**: high. Requires speculative execution with a cross-slot dependency
  tracker, careful commit ordering into the lattice, and rollback/re-exec when a
  speculated read is invalidated by an earlier slot's write. Fee distribution and
  sysvar advancement are per-slot boundaries that must still be honored exactly.
  The vote oracle backstops fidelity (halts on mismatch), so iteration is safe,
  but this is the largest change and the one most likely to need several
  host-validation cycles.

---

## Known robustness gap: fork-point resume stall

A restart resumes from the persisted checkpoint slot. If that slot happens to be
a **fork sibling** (its canonical child's parent is an *earlier* slot, not the
checkpoint), repair re-fetches the competing fork and no completed slot ever
connects to `current_slot` → permanent parent-stall. Observed once at checkpoint
428104586 (debug log: `lowest_buffered=(428104587, parent 428104585)` vs
`current_slot=428104586`). This was a real gap at the time (bm had no fork choice
then). The vote-driven fork choice that has since landed addresses it — replay
commits only the confirmed child of the frontier and persists checkpoints along
the confirmed chain. `mismatched` stays 0 throughout (no fidelity violation).

Possible fixes (not yet implemented):
- On a sustained parent-stall, advance `current_slot` to the lowest buffered
  slot's parent if that parent ≤ checkpoint and is an ancestor (skip the
  fork-sibling checkpoint).
- Persist the checkpoint only at oracle-confirmed (supermajority) slots, so a
  resume point is never an off-canonical fork.

---

## Measurement methodology (for reproducing on the host)

All metrics are Prometheus pull at `:9100/metrics`. Useful derivations:

- **Execute parallelism**: `rate(bm_replay_execute_svm_ns_total) /
  rate(bm_replay_execute_ns_total)`.
- **Parallelism ceiling**: `bm_replay_execute_svm_ns_total /
  bm_replay_critical_path_svm_ns_total` (added `9a42dbe`; currently a log field
  `parallelism_ceiling`, not yet a gauge).
- **Repair vs replay coupling**: watch `bm_replay_buffered_slots` — sustained 0
  means replay is starved (repair-bound); deep + stable means replay-bound.
- **CPU attribution**: `%iowait = 0` ⇒ not disk-bound; idle CPU with a deep
  buffer ⇒ replay dependency/serial-bound (the B1/B2 target).

The bottleneck shifts as each side is tuned — always re-measure which of
{repair delivery, replay execute parallelism, repair↔replay coupling} binds
before changing code.
