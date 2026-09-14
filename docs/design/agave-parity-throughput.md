# Replay throughput: the agave-faithful path to 5 slots/s

**Superseded implementation:** the SVM-direct executor, BM scheduler and vote
oracle discussed below are removed. Native execution and scheduling now belong
to pinned Agave, integrated by `lib/replay/src/execution.rs` and `driver.rs`;
current boundary metrics live in `lib/replay/src/metrics.rs`. The old
wall-accounting/SVM aggregation contract is preserved as history in
[Replay metrics](replay-metrics.md). All old paths, selectors and metrics below
refer to the measured revisions, not callable current code.

> **Document class:** historical measurements and optimization rationale. Current
> execution behavior and metrics come from `lib/replay/src/` and tests; current
> priority comes from `STATUS.md`; remote-machine rules come from `CLAUDE.md`. Remaining phases are not an
> approved implementation plan.
>
> **Status: Phase 0 + Phase 1 (W1+W2) + W4 landed and host-validated.** Supersedes
> the former `catchup-throughput.md`. Phase 0 instrumentation + W1 (lattice once at
> freeze) + W2 (base read cache) shipped (`631dc2b`); **W4 (the continuous-dataflow
> unified scheduler) shipped** (`a96553d`, 2026-06-28). Historical host A/B used
> a BSP selector; the promoted safe-core cleanup removes that selector and
> executor, leaving dataflow as the only runtime. All measurements were made
> on the Nuremberg host with `mismatched=0` (zero mismatches among
> **oracle-reconciled** slots on those builds — coverage is not total, see
> `../reports/2026-07-13-full-implementation-audit.md` P0-1). **W2 was the headline:
> replay ~0.8 →
> ~3.45 slots/s (~5×), past the ~2.5/s cluster rate.** On 2026-06-29 a fresh Jito
> cold-start reached and held `replay_lag_slots = 0` at the tip
> (`docs/reports/2026-06-29-streaming-extract-fresh-incremental.md`).
> **Terminology:** historical `replay_lag_slots = 0` means zero slot distance to
> bm's then-5-second-sampled gossip-vote tip proxy, not to the raw shred-ingest
> edge. The 100 ms cadence landed later in `b5ea3ca`; it removes polling delay but
> does not retroactively strengthen these results or remove the 52% latch's
> confirmation depth. These throughput results follow one irreversible bm-selected
> linear chain, not a proven canonical chain: `b5ea3ca` added verified gossip
> votes, but raw descendant-block harvest votes remain execution-unverified
> (P0-2). Oracle reconciliation coverage (P0-1) is a separate trust gate and does
> not repair those fork-choice inputs.
>
> **W4 landed but UNDER-delivered its target and the remaining work was
> reordered.** A live 180,059-slot soak measured realized execute parallelism at
> **2.40× of a 3.03× true-DAG ceiling** (0.79 realized) — the unified scheduler did
> *not* reach the ~4× the arithmetic hoped, and every recent soak (2026-07-04/05)
> already ran with it on. The dominant remaining cost is **not** intra-slot
> execute parallelism — it is the **125 ms/slot serial `sanitize_verify` prefix**
> (≈36% of the per-slot wall) that does not overlap execute, plus a **serial commit
> on the feed thread** (~51% of the realized-vs-ceiling shortfall). The active work
> line became `docs/design/wip-replay-execute-path.md`, ordered by these historical
> measurements. **S1+S2+S3+S5+F3 LANDED and soaked** (~19 h /
> 170 k slots, `mismatched=0`, held tip — `docs/reports/2026-07-05-wip-replay-s1-s2-soak.md`):
> S1 collapsed the 125 ms serial verify prefix to ~10–40 ms and added the PoH/tick
> verification; the residual serial cost is now the ~10–13% feed-dispatch loop.
> The replay-seal line is on the `f877924` baseline: bounded harvest/DAG workers,
> prune-safe vote re-harvest, completed-slot immutability, T1, and T4 are landed.
> The promoted safe-core cleanup deletes the final-NO-GO prep path, BSP, tx-DAG and
> schedule-level measurement, and their selectors/metrics. Harvest/DAG workers
> retain automatic inline fallbacks; `prepare_slot` and entry-DAG measurement
> remain. The 5/s bar is not closed. All numbers below are explicitly historical;
> current cleanup evidence is in `../reports/2026-07-14-safe-core-cleanup-soak.md`.
>
> **Framing constraint (load-bearing):** bm is a *bit-faithful* agave replayer
> (CLAUDE.md "Fidelity discipline"). This document extends that discipline from
> *correctness* to *performance*: the path to higher throughput is to **port the
> mechanisms agave actually ships**, not to invent novel ones. Concretely, this
> **retires the old doc's "B2 — cross-slot speculative execution" proposal**:
> agave does not speculatively execute transactions across a linear fork (it
> replays separate forks concurrently, but within one chain slot N+1 always reads
> slot N's committed writes). Speculation is therefore off the table on fidelity
> grounds; the plan below was intended to reach the target without it, but the
> 5/s gate remains open.
>
> **Tentative target extension (2026-08-31):**
> [`agave-observer-bank-parity.md`](agave-observer-bank-parity.md) proposes the
> separate-fork speculative replay that Agave actually performs. That does not
> revive the retired cross-slot speculation of dependent transactions on one
> linear chain: every child still reads a frozen parent, while sibling banks are
> isolated. Historical throughput measurements here remain evidence for the
> linear replayer only and do not predict the memory or throughput cost of the
> proposed observer-bank layer.

## Historical throughput record

> **Update (W1+W2 landed):** with the base read cache, replay sustains
> **~3.45 slots/s** catch-up — above the ~2.5/s cluster rate, so a cold-start gap
> closes. The analysis below describes the pre-W2 ~2.3/s regime that motivated the
> work; the "results" section reports what changed.

Before W1+W2, steady-state replay tracked the cluster at **~2.1–2.3 slots/s ≈ the
cluster's ~2.5/s production rate**, with `bm_bankhash_mismatched_total = 0` across
every run (8398 consecutive oracle-reconciled slots in the 2026-06-20 soak). That
is *tracking* the tip at small lag. It was **not** closing a large cold-start gap:
to shrink a multi-thousand-slot snapshot→tip lag we must replay **faster than the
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
| `631dc2b` | Phase 0 instrumentation + W1 (lattice once at freeze) + W2 (base read cache) | **~0.8 → ~3.45 slots/s**; load fraction 87% → 22%; `mismatched=0` |
| `a96553d` | **W4 continuous-dataflow unified scheduler (default-on)** | realized/dag_ceiling 0.52 → **0.76**; `mismatched=0`. Under-delivered the ~4× target — see the measured reordering below |

The bottleneck moved three times — repair-bound → replay-bound → repair↔replay
coupling-bound — and each fix exposed the next. **Repair is no longer the
constraint**: it works a 1024-slot window and completes at replay's pace with
headroom (transient bursts to ~5.2 slots/s). The constraint is now squarely
**replay execution**, analysed next.

### Repair tuning (current defaults, `lib/shred/src/repair.rs`)

The historical 512/1024 probe/target tuning was later tightened after
fork-choice-driven frontier prioritization landed. Current defaults are:

| const | value | why |
|---|---|---|
| `PER_PEER_REQUESTS_PER_TICK` | 0.6 | ≈6 req/s/peer, under throttle onset; budget = `verified × 0.6` |
| `MAX_REQUESTS_PER_TICK` | 2048 | guards the single repair thread's recv+insert path |
| `DEFAULT_FRONTIER_PROBE_SLOTS` | 32 | bounded unknown-slot discovery immediately above root |
| `DEFAULT_MAX_REPAIR_TARGET_SLOTS` | 128 | concentrate each tick on the fork-choice-prioritized near frontier |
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

> **Correction to the old doc's reasoning — now measured.** The former doc
> concluded per-tx cost was "SVM-execution-bound, not load-bound" from
> `%iowait = 0`. That only rules out *disk*; it does **not** rule out the
> in-memory deserialize/alloc CPU folded into `svm_ns`. Phase 0 measured the
> split directly: **load was ~87% of `execute_svm_ns`** (the old conclusion was
> wrong). The W2 read cache cut it to ~22% and lifted replay ~5×. The hinge for
> 5/s was load all along.

---

## Phase 0 + Phase 1 results (measured)

Phase 0 instrumentation + W1 + W2 landed in `631dc2b` and were A/B-measured on the
Nuremberg host (12 cores, 31 GB, Jito ingress) resuming the same slot region
(~429.24M), with the read cache toggled via `REPLAY_READ_CACHE_BYTES` (`0` =
baseline). All numbers are steady-window medians; `bm_bankhash_mismatched_total`
stayed **0** in every run (W1+W2 are byte-faithful among oracle-reconciled slots).

| metric | old build | W1, cache **off** | W1 + cache **on (2 GiB)** |
|---|---|---|---|
| **replay slots/s** | ~0.80 | ~0.72 | **~3.45** |
| load fraction (`svm_load/execute_svm`) | — | **0.87** | **0.22** |
| base read-cache hit rate | — | — | **~88%** (evicts 0) |
| `execute_svm` per slot (summed work) | — | ~2700 ms | **~324 ms** (≈8×↓) |
| true-DAG ceiling (`execute_svm/critical_path_dag`) | — | ~2.3 | **~3.8** |
| `buffered_slots` (replay starvation) | ~1 | ~1–3 | **~220** |

Reading the results:

- **W2 (read cache) is the dominant lever.** Load was **87%** of SVM execute time
  — the per-account `account_from_view` deserialize+alloc on every read, run
  millions of times per window over the same hot accounts. An 88%-hit cache turns
  those into Arc-clones; per-slot execute work fell ~8× and replay rose **0.7 →
  3.45 slots/s**, *above* the ~2.5/s cluster rate, so the cold-start gap closes
  (`catchup_eta` went finite, `catchup_progress_ratio` rising). On 12 saturated
  cores the cache also frees CPU for repair/ingest, lifting `buffered_slots` from
  ~1 (replay-starved) to ~220 (replay no longer the constraint).
- **W1 (lattice once at freeze) is correct and modestly cheaper.** It moved the
  blake3 mix from per-write to per-distinct-account at freeze
  (`apply_writes` + `finalize` ≈ 47 → ~44 ms/slot); small, because per-tx cost
  was dominated by load, not hashing. Its real value is fidelity alignment + not
  re-hashing rolled-back/unchanged accounts.
- **The true-DAG ceiling is real.** With load removed, `execute_svm` is
  compute-bound and the measured true-DAG ceiling rises to **~3.8–4.0** — matching
  the BSP 4.01 the old instrumentation found. So intra-slot compute parallelism
  tops out ~4×, exactly as the arithmetic predicts; the level-barrier scheduler
  still realizes only ~2.1–2.5× of it (the W4 gap).

**Phase 0 exit gate: PASS on both conditions.** Load was a major fraction (so W2
paid off, hugely) *and* the true-DAG compute ceiling is ≥~4 (so W4 has headroom
to chase). 5/s is a software problem, not (yet) a hardware one — W3 (overlap the
~25% serial phases) + W4 (lift past the BSP ~2.3× toward the ~4× DAG) are the
remaining levers, now that per-tx cost is no longer load-dominated.

## Execute-path bound (2026-06-27 host run)

A single early 2026-06-27 cold-start over Jito ingress
(`docs/reports/2026-06-27-jito-ingress-catchup.md`, pre-streaming-extract) measured
replay at **~2.25 slots/s** under heavier per-slot load (~1300–2600 tx/slot). This
predates the current changes and is a **single data point pending re-evaluation in a
full run** — but it usefully isolated the remaining execute-path bound that W3–W5
target. Two things that run settled, unconditionally:

- **The catch-up plumbing holds.** Repair took over from the spool seed cleanly and
  the frontier advanced past it with `mismatched=0` (5469 slots) — the
  repair-gap/peer-decay **hard stall** of 2026-06-20 did **not** recur.
- **The bound is the dependency-level execute path, not disk or repair.** On a
  congested 16-slot window: execute realized only **~2.0×** of a 2.5–4.0× DAG
  ceiling, `base_cache_hit` 85.8%, `load_fraction` 0.18–0.29, and only **~6/12 cores
  busy**. Serial `take_slot` (deshred ~131 ms/slot) + `sanitize_verify`
  (~200 ms/slot combined) that does **not** overlap execute is the residual tax —
  exactly what W3 (overlap the serial phases) + W4 (realize the DAG ceiling) + W5
  (cross-slot pipeline) target. Congested-region convergence is the unmet bar.

## Measured per-slot wall (2026-07-05 live soak, W4 on)

A live 180,059-slot soak (Jito ingress, 12 cores, at tip, `mismatched=0` across
179,743 matched slots) gives the current per-slot serial breakdown — this is the
data the `wip-replay-execute-path.md` reordering is built on. Cumulative totals ÷
slots:

| stage | ms/slot | overlaps execute today? | lever |
|---|---|---|---|
| `sanitize_verify` | **125.4** | **no — full serial prefix** | **S1 (verify-overlap)** |
| execute wall (`execute_ns`) | 178.2 | — | S2 (commit off critical path) |
| `finalize_slot` | 21.5 | no | S4 (cross-slot pipeline) |
| `prepare_slot` | 14.1 | no | S4 |
| `take_slot` | 5.4 | no | S4 |
| **≈ per-slot wall** | **~408** (= 2.45 slots/s) | | |

Execute internals: realized `execute_svm/execute_ns` = **2.40×**; true-DAG ceiling
`execute_svm/critical_path_dag` = **3.03×** (0.79 realized); serial commit
(`execute_commit_ns`) = **51%** of the realized-vs-ceiling gap; load fraction
(`svm_load/execute_svm`) = **26%**; base read-cache hit **83.6%** with 290k evicts
(under-sized → S3). **The single largest serial cost is `sanitize_verify` at
125 ms/slot (≈36% of the wall)** — which is exactly where the missing PoH/tick
verification belongs, so S1 is the #1 throughput lever *and* closes fidelity
gaps #1+#2 in one change.

## The arithmetic of 5 slots/s

> **Resolved by Phase 0.** The pre-W2 figure below assumed ~1.35 s of SVM work
> per slot — but **87% of that was load**, not compute. W2 cut per-slot execute
> work ~8×, which is exactly why replay jumped to ~3.45/s. The two unknowns this
> section flagged are now measured (load *was* the dominant fraction; the
> compute DAG ceiling *is* ~4×). The levers framing still holds.

Before W2, total SVM work measured ≈ **1.35 s of single-core time per slot**, of
which ~87% turned out to be the load path. 5 slots/s = a **200 ms wall budget per
slot for everything**.

- Pre-W2, execute alone needed 1.35 s of work in <200 ms ⇒ ≥6.75× parallelism —
  impossible intra-slot (4× BSP ceiling). **W2 removed the load 87%, dropping the
  compute budget to the point where ~3.45/s is already real.**
- The remaining intra-slot compute ceiling is ~4× (BSP) / ~4× (true-DAG,
  measured) ⇒ a perfect intra-slot scheduler with zero serial overhead tops out
  near **~4 slots/s** on this workload; 5/s needs serial-phase overlap (W3+W5) on
  top.

Under the agave-faithful constraint (no speculation), the levers are:

```
slots/sec ≈   intra_slot_DAG_parallelism   /   work_per_slot     , serial phases overlapped
              └ W4 unified scheduler ┘          └ W1+W2 ✅ ┘        └ W3+W5 ┘
              (BSP ~2.3× → true ~4× DAG)        (load cut ~8×)      (hide the ~25%)
```

Both Phase-0 unknowns resolved in favor of the software path: (a) load *was* the
dominant fraction (W2 shrank `work_per_slot` ~8×) **and** (b) the true-DAG
compute ceiling is **~4×** (W4 can lift the realized ~2.3× toward it). 5/s is
within reach in software via W3+W4+W5; the hardware envelope below still helps W4.

---

## The five agave mechanisms bm is missing

Each is something agave **actually ships**; porting it is a fidelity *alignment*,
not an invention. Citations are agave's source tree.

### W1 — Mix the lattice once per (account, slot), at freeze ✅ LANDED (`631dc2b`)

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

**Landed** (`driver.rs::mix_slot_delta`): `apply_writes` now captures each
account's pre-slot value once (first-write-wins) + its net post-slot value;
`mix_slot_delta` folds the delta in at freeze, skipping `accounts_equal`-unchanged
accounts — a verbatim port of `calculate_delta_lt_hash`. `mismatched=0` confirms
byte-identity. Effect was modest (~47 → ~44 ms/slot) because per-tx cost was
load-dominated, not hash-dominated — but it removes O(writes) blake3 and the
rolled-back/unchanged re-hashing, and aligns the algorithm with agave.

### W2 — A read cache for base-store accounts ✅ LANDED (`631dc2b`)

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

**Landed** (`lib/replay/src/read_cache.rs`): a sharded read cache with a byte
budget + background sampled-LRU evictor, ported 1:1 from agave's mechanism; keyed
by pubkey and invalidated on write (the overlay hot map shadows it until
post-flush eviction, so a written account is never served stale). **This was the
headline win: 88% hit rate, load fraction 87% → 22%, replay ~0.7 → ~3.45
slots/s.** Configurable via `--read-cache-bytes` (`0` disables).

**W2.1 — warm hand-off on eviction (`c1b440a`, historical
`wip-replay-epoch`, since merged/deleted).** Plain
invalidate-on-write leaves a *self-inflicted* miss: a written account is removed
from the cache, and after its hot entry flushes + evicts, the next base read has
to re-fault the mmap + re-deserialize before repopulating the cache — so hot
accounts churn through a guaranteed miss on the way back. The fix seeds the
durable value straight into the cache **at hot-map eviction** (`overlay.rs`
`mark_durable_and_evict`) rather than dropping it. It's *seed-on-eviction*, not
write-through-on-commit: while an account is hot the overlay map already shadows
the cache, so the only miss worth removing is the post-eviction one, and the
evicted durable value is provably byte-identical to `base.get` (the hot map is
pubkey-keyed — a later write would have replaced the entry and reset
`durable=false`), so cache hits stay identical to fresh base reads. New signal:
`bm_overlay_base_cache_seed_total`. **Status: unit-validated + non-regressing on
host (`mismatched=0` over ~7k slots, 2026-07-08), but the seed path was NOT
exercised on that run** — the hot map never reached its 1M eviction threshold
(peaked ~797k), so seeds stayed 0. A dedicated fresh intra-epoch soak (long enough
for the hot map to saturate) is needed to confirm seeds rise + miss-growth flattens.

### W3 — Overlap verification with execution (+ restore PoH parity) ✅ LANDED as S1 (`c7c1b24` + `2889690`)

> **Landed + soaked** (`docs/design/wip-replay-execute-path.md` S1). Sig-verify
> deferred off the serial prefix and, with the previously-absent PoH entry-hash chain
> + `verify_ticks` (cumulative tick-height, handles cluster-skipped slots), spawned to
> overlap execute and joined before freeze. The 125 ms/slot `sanitize_verify` prefix
> collapsed to ~10–40 ms; `mismatched=0` over a 170 k-slot soak.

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

### W4 — The unified scheduler (continuous dataflow, no level barriers) ✅ LANDED (`a96553d`), UNDER-DELIVERED

> **Landed 2026-06-28** (`lib/replay/src/scheduler.rs`, a faithful port
> of agave's `unified-scheduler-logic` Fifo path at bm's entry granularity). It replaced the
> level barriers exactly as proposed — and it is byte-faithful (`mismatched=0`) by
> two invariants: entry-tasks buffer in slot order (per-address FIFO serializes
> conflicting writers in slot order) and each entry commits before it deschedules
> (a dependent reader only ever sees committed state). But the realized lift was
> **modest, not the ~2× the arithmetic hoped**: a live 180,059-slot soak measures
> realized parallelism **2.40× of a 3.03× true-DAG ceiling** (0.79 realized).
> The historical BSP A/B path used for that comparison is now retired; dataflow
> is the only executor.
>
> **Why it under-delivered (measured):** the scheduler removes the level barriers,
> but the feed thread still does **commit serially** in the dispatch loop
> (`feed.rs` `execute_slot_dataflow`, the `done_rx.recv()` → `commit_group` →
> `finish` cycle). `execute_commit_ns` = 3,406 s of the ~6,625 s gap between the
> measured execute wall (32,079 s) and the DAG floor (25,454 s) — **~51% of the
> realized-vs-ceiling shortfall is this serial commit**, which the DAG-ceiling
> model (execute-only) does not count. Closing it is **S2** in
> `wip-replay-execute-path.md`: move commit to the handlers in **relaxed order**
> (agave commits on handler threads, `pool:1156-1305,2481-2564`) by making bm's
> lattice pre/post capture **commit-order-independent** — the load-bearing fidelity
> change. Crucially, the measurements also show intra-slot execute is **not** the
> binding cost: the 125 ms/slot serial `sanitize_verify` prefix (W3/S1) dwarfs it.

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
at least the historical BSP sum-of-level-max bound.

At the time of the original proposal bm used level barriers
(`feed.rs:831-842`, `locks.rs:115`), leaving the gap between the BSP 4× and the
true longest-chain ceiling on the floor. W4 replaced that path; safe-core cleanup
deletes the retained comparison implementation.

**Historical port plan:** vendor/adapt `unified-scheduler-logic` (a runtime-free
state machine that fits bm's no-tokio constraint) plus a crossbeam handler pool
mirroring `unified-scheduler-pool`; replace the level-barrier executor, dispatch
continuously, and commit in completion order. This work landed as W4.

> **Config caveat that will bite:** agave defaults handlers to `cores / 4`
> (`pool:1018-1027`) — **3 on a 12-core box**, which would *cap parallelism at 3×*
> and **regress** bm's current 10-thread exec pool. bm must set handlers ≈
> `cores − reserve`, matching today's `REPLAY_EXEC_RESERVE_THREADS` sizing.

*Effort: high (the structural change). Risk: moderate–high. The 2× lever.*

### W5 — Cross-slot pipeline of the non-execute stages — RETIRED

agave replays separate forks concurrently on its replay pool. bm's chain is a
single linear fork, so the faithful analog is a **pipeline** (not speculation):
while slot N executes, slot N+1's `take_slot`/deshred/sanitize/sig-verify run,
and slot N−1's commit/flush drain. This overlaps the serial phases across slots
**without** executing N+1's transactions before N commits — so it stays 1:1.

The bounded prep experiment later tested a subset of this idea and failed its
workload-normalized host gate. It is now removed. Replay remains per-slot, while
the independent harvest and DAG-stat workers remain with inline fallbacks.

---

## Phased plan (measure-gated)

### Phase 0 — Instrument to size the wins ✅ DONE (`631dc2b`)

Settled the two unknowns in the 5/s arithmetic. Shipped:

1. ✅ Split `svm_ns` into **load vs execute** — `StoreCallback::get_account_shared_data`
   is timed (`callback.rs`), surfaced as `bm_replay_svm_load_ns_total` +
   `load_fraction`. **Measured: load was 87% of execute.**
2. ✅ **Base read-cache hit/miss/evict counters** on the overlay path
   (`bm_overlay_base_cache_{hit,miss,evicts}_total`, `bm_overlay_get_{hot,base}_total`).
3. ✅ **True-DAG critical path** (`locks.rs::critical_path_dag_ns`,
   `bm_replay_critical_path_dag_ns_total` + `dag_ceiling`). **Measured ~3.8–4.0
   once load is removed.**

**Exit gate: PASS.** Load was a major fraction *and* the true-DAG compute ceiling
is ≥~4. 5/s is a software problem; see "Phase 0 + Phase 1 results" above.

### Phase 1 — Per-tx cost: W1 + W2 ✅ DONE (`631dc2b`)

Lattice-once-at-freeze + base read cache, both ported 1:1 from agave, both
host-validated `mismatched=0`. **W2 was the headline: ~0.7 → ~3.45 slots/s.** W1
landed alongside (correct; modest, since load — not hashing — dominated per-tx
cost). Each is independently shippable; `--read-cache-bytes` (env
`REPLAY_READ_CACHE_BYTES`, default 4 GiB, `0` disables) is the A/B knob.

### Phase 2 — Verify overlap + PoH parity: W3

Restructure the slot to agave's overlap order; add the missing PoH verification
the agave way (overlapped → near-free). Hides ~11% and closes a 1:1 gap.

### Phase 3 — Unified scheduler: W4 (landed; BSP comparison retired)

The scheduler logic and handler pool landed; the level-barrier comparison path is
now deleted. The measured entry-DAG ceiling, not a projected 4× target, bounds the
current runtime.

### Phase 4 — Cross-slot pipeline: W5 (retired)

The prep experiment did not demonstrate causal uplift and is removed. No
cross-slot selector remains.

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
- **True-DAG ceiling:** `rate(bm_replay_execute_svm_ns_total) /
  rate(bm_replay_critical_path_dag_ns_total)` (log field `dag_ceiling`).
- **Load fraction:** `rate(bm_replay_svm_load_ns_total) /
  rate(bm_replay_execute_svm_ns_total)` (log field `load_fraction`).
- **Read-cache hit rate:** `rate(bm_overlay_base_cache_hit_total) /
  (rate(bm_overlay_base_cache_hit_total) + rate(bm_overlay_base_cache_miss_total))`.
- **Repair↔replay coupling:** `bm_replay_buffered_slots` — sustained 0 = replay
  starved (repair-bound); deep + stable = replay-bound (the case today).
- **CPU attribution:** `%iowait = 0` ⇒ not *disk*-bound (says nothing about
  in-memory load cost); idle CPU with a deep buffer ⇒ replay
  dependency/serial-bound.

---

## Resume And Parity Scope

The single-chain measurements above are revision-specific evidence, not an
active BM-vs-Agave selection baseline. The custom subtree gate is removed;
current replay/root selection lives in [`feed.rs`](../../lib/replay/src/feed.rs)
and [`policy.rs`](../../lib/replay/src/policy.rs). Production source identity is
checked by `ops/check-source-provenance.py` against `ops/agave-source-manifest.txt`;
this is not algorithm coverage. [`STATUS.md`](../../STATUS.md) owns current restart and runtime
acceptance gates. Do not infer a safe parent reanchor or checkpoint reuse policy
from the historical throughput analysis.
