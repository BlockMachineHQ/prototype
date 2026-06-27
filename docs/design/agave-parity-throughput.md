# Replay throughput: the agave-faithful path to 5 slots/s

> **Status: investigation + plan.** Supersedes the former `catchup-throughput.md`.
> The "What already landed" section below is shipped and validated
> (`mismatched=0`). The W1–W5 work and the phased plan are the forward proposal.
>
> **Framing constraint (load-bearing):** bm is a *bit-faithful* agave replayer
> (CLAUDE.md "Fidelity discipline"). This document extends that discipline from
> *correctness* to *performance*: the path to higher throughput is to **port the
> mechanisms agave actually ships**, not to invent novel ones. Concretely, this
> **retires the old doc's "B2 — cross-slot speculative execution" proposal**:
> agave does not speculatively execute transactions across a linear fork (it
> replays separate forks concurrently, but within one chain slot N+1 always reads
> slot N's committed writes). Speculation is therefore off the table on fidelity
> grounds, and the plan below reaches the target without it.

## Where we are

Steady-state replay tracks the cluster at **~2.1–2.3 slots/s ≈ the cluster's
~2.5/s production rate**, with `bm_bankhash_mismatched_total = 0` across every
run (8398 consecutive oracle-reconciled slots in the 2026-06-20 soak). That is
*tracking* the tip at small lag. It is **not** closing a large cold-start gap: to
shrink a multi-thousand-slot snapshot→tip lag we must replay **faster than the
cluster produces**, and the stated bar is **5 slots/s** (2× the cluster rate).

The remainder of this doc is: (1) what already landed to get to ~2.3/s, (2) why
~2.3/s is a structural ceiling, (3) the arithmetic of 5/s under the
agave-faithful constraint, (4) the five agave mechanisms bm is missing, (5) a
measure-gated phased plan, and (6) the hardware envelope.

---

## What already landed (the road to ~2.3/s)

In dependency order. All committed, pushed, and host-validated with `mismatched=0`.

| commit | change | effect |
|---|---|---|
| `857bf0f` | resumable checkpoints (R0–R2) + multicore scaffolding (M0–M3) | slot-granular commit, atomic lattice checkpoint, ~9 s resume vs ~17 min re-extract |
| `925d030` | SIMD-83-aware intra-entry lock check | replay stopped halting on the first mainnet slot |
| `ba9a3ea` | repair per-tick budget scales with verified pool | lifted the fixed 128-req/tick ceiling |
| `2851180` | repair probe-first send loop + deeper discovery | discovery no longer starved by greedy lowest-first sends |
| `97609ac` | replay dependency-level parallel scheduler | execute parallelism 2.0× → 3.5× |
| `6d36ff6` | parallelize per-slot vote-timestamp gather | `prepare_slot` 106 → 17 ms/slot |
| `4e4e2fa` | repair redundant data requests (×3) | cut tail-shred latency; repair ceiling 2.1 → ~5.2/s |
| `8f80c80` | repair frontier probe 128 → 512 | repair builds a deep lead; replay sawtooth → steady |
| `9a42dbe` | per-slot critical-path + parallelism-ceiling instrumentation | the Front-C measurement below |

The bottleneck moved three times — repair-bound → replay-bound → repair↔replay
coupling-bound — and each fix exposed the next. **Repair is no longer the
constraint**: it works a 1024-slot window and completes at replay's pace with
headroom (transient bursts to ~5.2 slots/s). The constraint is now squarely
**replay execution**, analysed next.

### Repair tuning (final constants, `lib/shred/src/repair.rs`)

These are settled and not revisited here.

| const | value | why |
|---|---|---|
| `PER_PEER_REQUESTS_PER_TICK` | 0.6 | ≈6 req/s/peer, under throttle onset; budget = `verified × 0.6` |
| `MAX_REQUESTS_PER_TICK` | 2048 | guards the single repair thread's recv+insert path |
| `FRONTIER_PROBE_SLOTS` | 512 | discover/fetch far enough ahead to build a replay buffer |
| `MAX_REPAIR_TARGET_SLOTS` | 1024 | within the prefilter `root+1024` window |
| `MAX_MISSING_PER_SLOT` | 128 | keep the budget fed |
| `REQUEST_REDUNDANCY` | 3 | spend idle budget to cut tail-shred latency |
| `REQUEST_EXPIRATION` | 4 s | bound `in_flight` at high send rates |
| `VERIFIED_POOL_TARGET` | 4096 | spread load thinly; pool plateaus at reachable peers |

---

## Why ~2.3/s is a structural ceiling

Three compounding limits, all in `lib/replay`:

**1. The pipeline is per-slot serial.** `run` → `replay_ready_slots` →
`replay_slot` (`feed.rs:569-635,759-861`) fully processes one slot
(prepare → sanitize-all → execute-by-level → finalize) before the next begins.
No stage of slot N+1 overlaps slot N, so the serial phases run on
otherwise-idle cores. Measured split of the slot wall: **execute 75%, sanitize
11%, commit 9%, prepare 5%** — i.e. ~25% of every slot is dead time for the exec
pool.

**2. Intra-slot execute is dependency-capped at ~4×, already at 3.5×.** The
level-barrier (bulk-synchronous) scheduler — `schedule_levels`
(`locks.rs:115`) feeding per-level `execute_and_commit_group`
(`feed.rs:831-842`) — has a commit barrier between each of the 47–54 dependency
levels per slot. Front-C instrumentation (`9a42dbe`):

```
achieved parallelism = execute_svm_ns / execute_ns      = 28437 / 8100 = 3.51x
ceiling (BSP)        = execute_svm_ns / critical_path_ns = 28437 / 7097 = 4.01x
```

The ceiling is set by the **longest hot-account write chain** in the block (an
AMM/oracle/token account written by many txs in sequence — RAW/WAW/WAR hazards).
That is inherent to mainnet blocks; **more cores cannot break it.**

**3. Per-tx SVM cost is high (~1.3 ms) and partly self-inflicted.** Two bm-only
overheads inside the measured `svm_ns`:
- Every account load goes through `OverlayStore::get` (`overlay.rs:107-118`);
  on a base (cold) miss `account_from_view` (`overlay.rs:310-324`) re-allocates
  and copies the data **on every read** — there is **no read cache**, so an
  account read by many txs across entries re-deserializes every time.
- The lattice mix re-hashes **full account data on every write**
  (`driver.rs:958-982` `apply_writes` → `bankhash.rs:26` blake3 over the whole
  data buffer, twice per write), in the serial commit path.

> **Correction to the old doc's reasoning.** The former doc concluded per-tx cost
> was "SVM-execution-bound, not load-bound" from `%iowait = 0`. That only rules
> out *disk*. It does **not** rule out the in-memory deserialize/alloc/lock/blake3
> CPU folded into `svm_ns`. That load-vs-execute split was never measured — and it
> is the hinge for whether 5/s is reachable in software (see Phase 0).

---

## The arithmetic of 5 slots/s

Total SVM work ≈ **1.35 s of single-core time per slot** (1.35 s ÷ ~1030 txs).
5 slots/s = a **200 ms wall budget per slot for everything**.

- Execute alone needs 1.35 s of work in <200 ms ⇒ **≥6.75× sustained effective
  parallelism.**
- The intra-slot ceiling is 4× (BSP) ⇒ best-case intra-slot execute wall =
  1.35 / 4 = **337 ms ⇒ ~3 slots/s max**, even with a perfect intra-slot
  scheduler and *zero* serial overhead.

So 5/s is impossible from intra-slot work on today's per-tx cost. Under the
agave-faithful constraint (no speculation), the only levers are:

```
slots/sec ≈   intra_slot_DAG_parallelism   /   work_per_slot     , serial phases overlapped
              └ W4 unified scheduler ┘          └ W1+W2 ┘           └ W3+W5 ┘
              (BSP 4× → true longest-chain)     (cut per-tx cost)   (hide the ~25%)
```

It is reachable **iff** (a) per-tx load cost is a real fraction of `svm_ns` (so
W2 shrinks `work_per_slot`) **and** (b) the *true* longest-chain DAG ceiling is
≥~5× (so W4 lifts parallelism past the BSP 4×). Both are unknown today and both
are measured in **Phase 0** before any large rewrite. If either fails, 5/s is a
hardware problem, not a software one (see Hardware), and we say so rather than
chase it in code.

---

## The five agave mechanisms bm is missing

Each is something agave **actually ships**; porting it is a fidelity *alignment*,
not an invention. Citations are agave's source tree.

### W1 — Mix the lattice once per (account, slot), at freeze

agave computes the accounts-delta lattice **exactly once per bank**, at
`freeze()` (`runtime/src/bank.rs` → `update_accounts_lt_hash`,
`bank/accounts_lt_hash.rs:27-31`): `calculate_delta_lt_hash`
(`accounts_lt_hash.rs:42-277`) walks the slot's **net write-set, one entry per
modified pubkey** (`accounts_db.rs:4879-4902` "cache only has one version per
key"), and for each: skips if `accounts_equal(prev, curr)`, else
`mix_out(lt_hash(prev)) + mix_in(lt_hash(curr))`. An account written 100× in a
slot yields **one** mix_out + **one** mix_in.

bm instead mixes **per write** in the serial commit path (`driver.rs:958-982`),
re-blake3-ing the full data buffer on every entry. The cumulative result is
identical (homomorphic telescoping), so this is correct — but it is O(writes)
work where agave is O(distinct accounts), and bm even hashes net-unchanged /
rolled-back accounts that agave skips outright.

**Port:** capture each touched account's pre-slot state once (on first write),
defer the mix to `seal_slot`, skip `accounts_equal`. Moves blake3 out of the
per-entry commit and matches agave's algorithm verbatim. *Effort: low. Risk:
low (oracle backstops).* `driver.rs`, `bankhash.rs`, `overlay.rs`.

### W2 — A read cache for base-store accounts

agave's `ReadOnlyAccountsCache` (`accounts-db/src/read_only_accounts_cache.rs:38,
151-173`) is a 65 536-shard `DashMap`; `do_load_with_populate_read_cache`
(`accounts_db.rs:3938-3986`) populates it on a miss. Account data is
`Arc<Vec<u8>>` (`solana-account/src/lib.rs:131-135`), so a hot account is
**deserialized at most once** and every later read is an Arc-clone. The SVM's
per-batch `AccountLoader` cache (`svm/src/account_loader.rs:163-168,257-274`)
sits on top within a batch.

bm has **no read cache** (`lib/store`, `overlay.rs:107-118,310-324`): every base
read re-deserializes + allocs. For a slot touching cold accounts across many
entries this is pure repeated CPU even at `%iowait = 0`.

**Port:** a sharded read cache in `OverlayStore` — populate on base miss,
invalidate on write, serve Arc-clones. Directly shrinks the load fraction of
`svm_ns`. *Effort: low–moderate. Risk: low (cache, no semantics change).*

### W3 — Overlap verification with execution (+ restore PoH parity)

In agave's `confirm_slot_entries` (`ledger/src/blockstore_processor.rs:1734`),
only the tx **hash/sanitize** step is a serial prefix (`:1863`). PoH/entry-hash
verification (`:1822-1846`) **and** signature verification (`:1892-1927`) are
spawned **async** on the replay pool and run **while `process_entries` executes**
(`:1961-1971`); results are joined only at slot end before `freeze`
(`confirm_full_slot:1190-1195`). A sig/PoH failure can surface as late as just
before freeze.

bm sanitizes + sigverifies **every entry fully before** executing any
(`feed.rs:799-820`) — the entire 11% is a serial prefix — and **does not verify
PoH at all** (no `verify_entries` anywhere in `lib/`; confirmed). The latter is a
real 1:1 gap: bm currently trusts shred sigverify + the bank-hash oracle in place
of agave's entry-hash chain check.

**Port:** restructure `replay_slot` (`feed.rs:759-861`) to agave's order —
hash/sanitize (sync) → spawn sig-verify + PoH verify async → execute immediately
→ join verify before freeze. This hides the verify cost **and** closes the PoH
parity gap at near-zero marginal wall cost. *Effort: moderate. Risk: moderate
(threading the verify join correctly).*

### W4 — The unified scheduler (continuous dataflow, no level barriers)

agave's unified scheduler is a **continuous dataflow dispatcher**, not a
level/barrier scheduler. `unified-scheduler-logic` models per-address account
locks as `UsageQueue`s (`src/lib.rs:1026`, `Usage::{Readonly,Writable}`
`:599-602`); a `Task` tracks a `blocked_usage_count` and is **runnable the
instant it hits 0** (`:1078-1084,1225-1276`). The pool's core loop
(`unified-scheduler-pool/src/lib.rs:2234-2343`) reacts per iteration to
finished/unblocked/new tasks and dispatches each conflict-free task immediately;
block verification over-buffers (unbounded running tasks, `:1817-1824`) to keep
all handlers full. Handlers run single-tx batches and commit in **relaxed order**
(`:1156-1305,2481-2564`) — deterministic because concurrently-running tasks never
conflict and the bank hash is order-independent. The fundamental limit is the
**longest write-conflict chain** — exactly the true-DAG critical path, which is
≥ the BSP sum-of-level-max bm is bounded by today.

bm uses level barriers (`feed.rs:831-842`, `locks.rs:115`), so it leaves the gap
between the BSP 4× and the true longest-chain ceiling on the floor.

**Port:** vendor/adapt `unified-scheduler-logic` (a runtime-free state machine —
fits bm's no-tokio constraint) + a crossbeam handler pool mirroring
`unified-scheduler-pool`. Replace the level-barrier executor; dispatch
continuously, commit in completion order.

> **Config caveat that will bite:** agave defaults handlers to `cores / 4`
> (`pool:1018-1027`) — **3 on a 12-core box**, which would *cap parallelism at 3×*
> and **regress** bm's current 10-thread exec pool. bm must set handlers ≈
> `cores − reserve`, matching today's `REPLAY_EXEC_RESERVE_THREADS` sizing.

*Effort: high (the structural change). Risk: moderate–high. The 2× lever.*

### W5 — Cross-slot pipeline of the non-execute stages

agave replays separate forks concurrently on its replay pool. bm's chain is a
single linear fork, so the faithful analog is a **pipeline** (not speculation):
while slot N executes, slot N+1's `take_slot`/deshred/sanitize/sig-verify run,
and slot N−1's commit/flush drain. This overlaps the serial phases across slots
**without** executing N+1's transactions before N commits — so it stays 1:1.

bm is fully per-slot serial (`feed.rs:569-635`). **Port:** a 2–3 stage pipeline
around the feed loop. *Effort: moderate. Risk: moderate.*

---

## Phased plan (measure-gated)

### Phase 0 — Instrument to size the wins (small; do first)

De-risks every later phase by settling the two unknowns in the 5/s arithmetic.

1. Split `svm_ns` into **load_ns vs execute_ns** in `execute_entry`
   (`driver.rs:652-676`) — wrap `StoreCallback::get_account_shared_data`
   (`callback.rs:53-56`) with a timer/counter, or time the load pass separately.
   Decides whether W2 is a major lever or a rounding error.
2. Add **base read-cache hit/miss counters** to the overlay path.
3. Compute the **true-DAG critical path** (longest weighted write-conflict chain),
   not just the BSP sum-of-level-max already in `critical_path_svm_ns`
   (`feed.rs:892-904`). Sizes W4's real ceiling.

**Exit gate:** proceed to the full software path iff (load is a meaningful
fraction of `svm_ns`) **and** (true-DAG ceiling ≥ ~5×). Otherwise 5/s needs the
hardware envelope below, and that becomes the recommendation.

### Phase 1 — Per-tx cost: W1 + W2 (low risk, pure parity)

Lattice-once-at-freeze + base read cache. Each is independently shippable and
each directly shrinks `work_per_slot`. Oracle keeps `mismatched=0`.

### Phase 2 — Verify overlap + PoH parity: W3

Restructure the slot to agave's overlap order; add the missing PoH verification
the agave way (overlapped → near-free). Hides ~11% and closes a 1:1 gap.

### Phase 3 — Unified scheduler: W4 (the structural win)

Vendor/adapt the scheduler logic + handler pool; drop the level barriers. Mind
the handler-count caveat. This is what lifts parallelism past 4×.

### Phase 4 — Cross-slot pipeline: W5

Overlap the non-execute stages across slots so the residual serial work
disappears under execute.

---

## Hardware envelope

A larger host is recommended **alongside** the software work, for reasons that
follow from the analysis rather than from "more is better":

- **Cores (24–32):** intra-slot parallelism is capped by the per-slot DAG, so
  cores past the chain length idle *within* a slot — **but** the unified
  scheduler (W4) needs ≥ ceiling concurrent handlers to *realize* a 5–6× ceiling,
  plus isolated cores for gossip/ingest/repair/verify. On 12 cores those compete
  (and agave's default `cores/4` handler count would be only 3). 24–32 lets the
  DAG ceiling actually materialize. This is the agave validator envelope (24–64).
- **NVMe + RAM:** these *lower per-tx work*, the only thing that raises the
  ceiling-bounded rate cap. A larger read cache (W2) + faster cold reads shrink
  the 1.35 s figure, multiplying slots/s.
- **Net:** more cores alone will not break ~3/s if per-tx work stays high; the
  *combination* (cores for the scheduler + NVMe/RAM for per-tx cost) is what
  yields agave-class catch-up. Phase 0 quantifies the software-vs-hardware split
  before spending on either.

---

## Measurement methodology

Prometheus pull at `:9100/metrics`. Re-measure which constraint binds before
changing code — the bottleneck shifts as each side is tuned.

- **Execute parallelism:** `rate(bm_replay_execute_svm_ns_total) /
  rate(bm_replay_execute_ns_total)`.
- **BSP ceiling:** `bm_replay_execute_svm_ns_total /
  bm_replay_critical_path_svm_ns_total` (log field `parallelism_ceiling`).
- **True-DAG ceiling (Phase 0):** to be added — longest weighted conflict chain.
- **Load vs execute (Phase 0):** to be added — `load_ns` / `svm_ns`.
- **Repair↔replay coupling:** `bm_replay_buffered_slots` — sustained 0 = replay
  starved (repair-bound); deep + stable = replay-bound (the case today).
- **CPU attribution:** `%iowait = 0` ⇒ not *disk*-bound (says nothing about
  in-memory load cost); idle CPU with a deep buffer ⇒ replay
  dependency/serial-bound.

---

## Known robustness gap: fork-point resume stall

A restart resumes from the persisted checkpoint slot. If that slot is a fork
sibling (its canonical child's parent is an earlier slot), repair re-fetches the
competing fork and no completed slot connects to `current_slot` → permanent
parent-stall. Observed once at checkpoint 428104586. Vote-driven fork choice
(`lib/shred/src/fork_choice.rs`) addresses it — replay commits only the confirmed
child of the frontier and persists checkpoints along the confirmed chain;
`mismatched` stays 0 throughout. Possible hardening (not yet implemented): on a
sustained parent-stall, advance `current_slot` to the lowest buffered slot's
parent when that parent ≤ checkpoint and is an ancestor; and persist checkpoints
only at oracle-confirmed (supermajority) slots.
