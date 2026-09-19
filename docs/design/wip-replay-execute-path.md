# Replay execute-path overhaul: make replay never the bottleneck, then 1:1 agave

> **Superseded execution plan.** The active method is
> [Agave replay alignment](agave-replay-alignment.md); current order/approvals are
> in [STATUS](../../STATUS.md). The historical speed-first ordering below is not
> current policy: Agave parity defects must be corrected, and account-layer
> optimization is last and design-approval gated. Historical commands and host
> permissions below are not instructions for another session.

> **Document class:** landed/history record. Current execution paths, selectors,
> metrics, and failure semantics come from `lib/replay/src/` and tests. Historical
> phases below are not current work or authorization.
>
> **Status: S1+S2+S3+S5+F3 LANDED on `wip` and soaked** (~19 h / 170 k slots,
> zero mismatches among oracle-reconciled slots; held the then-5-second-sampled
> gossip-vote tip proxy, not the raw ingest edge —
> [`2026-07-05` report](../reports/2026-07-05-wip-replay-s1-s2-soak.md)).
> The verified gossip-vote supplement landed at `b5ea3ca` and is now in `wip`
> ([launch smoke](../reports/2026-07-14-verified-gossip-vote-smoke.md)), but raw,
> execution-unverified descendant-block harvest remains the catch-up source, so
> P0-2 remains open. **Current runtime on `wip`/`wip-core`:** the promoted
> safe-core cleanup retains bounded harvest and entry-DAG workers
> with automatic inline fallbacks, prune-safe re-harvest, completed-slot
> immutability, and T4 `limit_to_load_programs=false`. Cross-slot prep, BSP,
> tx-DAG/schedule-level measurement, and their selectors/metrics are retired and
> deleted. The dataflow scheduler is the only executor; `prepare_slot` remains a
> normal measured stage. The full local matrix and bounded default-jemalloc host
> gate pass ([report](../reports/2026-07-14-safe-core-cleanup-soak.md)); measurements
> below remain historical.
> **F2 remains deferred** (the "blocked" rationale below is
> obsolete — `loaded_accounts_data_size()` is public in the 4.1.1 SVM, 2026-07-13
> audit §5); guarded epoch-boundary work is now integrated in `wip` but remains
> live-exact-match-unvalidated (`epoch-boundary-replay.md`).
> Historically superseded the forward proposal in `agave-parity-throughput.md`
> (the measured record + arithmetic); this was the ordered execution plan. W1+W2+W4 landed
> earlier.

## North star

**Replay must never be the bottleneck.** Replay slots/s must comfortably clear the
cluster's *peak* production rate, so a sudden tx-volume burst can never open a lag
that knocks bm off the selected tip. In the historical 2026-07-05 measurement,
replay paced the cluster at ~2.45 slots/s with **no reliable margin** and opened a
**7,858-slot** lag under a heavy-traffic region before recovering
([2026-07-05 report](../reports/2026-07-05-shred-ring-jito-crash-repair-recovery.md)). That margin,
not a cold-start gap, is the problem this line solves.

Secondarily, the line closes bm's **intra-epoch 1:1 agave fidelity gaps** — the
missing PoH/tick verification folds into the same slot-pipeline restructure that
buys the biggest throughput win, so speed and fidelity are interleaved (speed
drives the ordering; fidelity rides along where it is the same code).

## Ordering principle

Historical and superseded by the parity-first operation linked above.

**Speed first, fidelity interleaved, measured not guessed.** Every step is gated on
a host A/B on `ssh snapshot` with `bm_bankhash_mismatched_total = 0`; nothing merges
to `wip` until it survives a soak.

---

## The measurement this plan is built on

A live 180,059-slot soak (Jito ingress, 12 cores, at bm's 52%-latched tip proxy,
zero mismatches across 179,743 oracle-reconciled slots, replay 2.45 slots/s
pacing the then-5-second-sampled gossip-vote proxy at 2.43) gives the per-slot
serial wall — cumulative `bm_replay_*_ns_total` ÷ slots:

| stage | ms/slot | overlaps execute today? | lever |
|---|---|---|---|
| `sanitize_verify` | **125.4** | **no — full serial prefix** | **S1** |
| execute wall (`execute_ns`) | 178.2 | — | S2 |
| `finalize_slot` | 21.5 | no | S4 |
| `prepare_slot` | 14.1 | no | S4 |
| `take_slot` (deshred) | 5.4 | no | S4 |
| **≈ per-slot wall** | **~408** (= 2.45 slots/s) | | |

Execute internals:

- realized parallelism `execute_svm_ns / execute_ns` = 76.99e12 / 32.08e12 =
  **2.40×**
- true-DAG ceiling `execute_svm_ns / critical_path_dag_ns` = 76.99e12 / 25.45e12 =
  **3.03×** → realized is **0.79** of the ceiling
- of the ~6,625 s gap between the execute wall (32,079 s) and the DAG floor
  (25,454 s), **serial commit (`execute_commit_ns`) is 3,406 s ≈ 51%**
- load fraction `svm_load_ns / execute_svm_ns` = **26%**; base read-cache hit
  **83.6%** with 290k evicts (under-sized)

**Two conclusions drive the ordering:**

1. The **largest single serial cost is `sanitize_verify` (125 ms/slot, ≈36% of the
   wall)**, and it runs entirely *before* execute — pure dead time for the exec
   pool. It is also exactly where the missing PoH/tick verification belongs. → **S1
   is the #1 lever on both throughput and fidelity.**
2. Intra-slot execute parallelism is **not** the binding constraint (W4 already
   realizes 2.40× of a 3.03× ceiling). The remaining execute-side win is the
   **serial commit on the feed thread** (~51% of the realized-vs-ceiling gap), not
   more scheduler cleverness. → **S2 is the #2 lever.**

---

## What already landed (context)

Per `agave-parity-throughput.md`:

- **W1** — lattice once at freeze (`driver.rs::mix_slot_delta`), agave
  `calculate_delta_lt_hash` port. `mismatched=0`.
- **W2** — base read cache (`read_cache.rs`), agave `ReadOnlyAccountsCache` port.
  **Headline: ~0.8 → ~3.45 slots/s.**
- **W4** — continuous-dataflow unified scheduler (`scheduler.rs`, `a96553d`,
  default-on), agave `unified-scheduler-logic` Fifo port at entry granularity.
  Byte-faithful, but realized only 0.79 of the DAG ceiling (see above) — the serial
  commit is the reason.

---

## The plan (measured order)

### S1 — Verify-overlap + PoH/tick verification — LANDED (`c7c1b24`, +`2889690` tick fix), soaked

> **Landed + soaked.** Serial `sanitize_verify` prefix collapsed 125 → ~10–40 ms/slot;
> PoH chain + `verify_ticks` + deferred signatures verify on a scoped thread joined
> before freeze, fatal on failure. **Tick-fix (`2889690`):** the first soak build
> hard-halted at a cluster-skip (`too many ticks`) — `verify_ticks` must use agave's
> **cumulative tick-height** model (`(parent_slot+1)*ticks_per_slot + tick_count` vs
> `(slot+1)*ticks_per_slot`), not "exactly `ticks_per_slot` per slot", because PoH is
> continuous across skipped slots (a block after skips carries the skipped slots'
> ticks). `mismatched=0` throughout — the replay was byte-perfect; only the new check
> was unfaithful, and the hard-halt discipline caught it. Re-validated over 170 k slots.

**Throughput:** hide the 125 ms/slot `sanitize_verify` prefix under the 178 ms
execute. **Fidelity:** add the entirely-absent PoH entry-hash chain check + tick
verification in the same restructure.

**Current shape** (`feed.rs::replay_slot`, the "Phase 1 — sanitize every entry …"
loop): every entry is fully sanitized + signature-verified **before any entry
executes** (a serial prefix). Ticks are discarded (`EntryType::Tick(_hash) => {}`);
there is no `Entry::verify` / `verify_ticks` anywhere in `lib/`.

**agave's shape** (`ledger/src/blockstore_processor.rs::confirm_slot_entries`,
`:1734`): only tx hash/sanitize is a serial prefix (`:1863`). PoH/entry-hash
verification (`:1822-1846`) **and** signature verification (`:1892-1927`) are
spawned **async** on the replay pool and run **while `process_entries` executes**
(`:1961-1971`); results are joined only at slot end before `freeze`
(`confirm_full_slot:1190-1195`). `verify_ticks` (`:1090-1135`) runs on the entry
metadata.

**Port:** restructure `replay_slot` to agave's order —

1. hash/sanitize every entry (sync — needed to derive lock sets + votes),
2. **spawn** on a pool: (a) signature verification, (b) `Entry::verify` PoH
   hash-chain over the entries, (c) `verify_ticks` (tick count / trailing tick /
   hashes-per-tick),
3. execute immediately via the dataflow scheduler (no wait),
4. **join** all verify handles before `finalize_slot`; any failure is a fatal halt
   (`BlockError::InvalidEntryHash` / tick errors / sig failure), matching agave's
   refusal to freeze an unverified block.

**Fidelity note:** this closes audit gaps **#1 (PoH/entry-hash)** and **#2
(`verify_ticks`)**. bm currently trusts shred sigverify + the bank-hash oracle in
place of the PoH chain; this restores the independent check agave performs.

**Risk:** moderate — threading the verify join correctly (must join before freeze,
must be fatal-on-failure, must not deadlock the exec pool). Sanitize stays sync.

**Expected:** per-slot wall ~408 → ~280 ms (~3.5 slots/s) if verify hides fully
under execute; measured on host A/B.

### S2 — Commit off the feed critical path — LANDED (`e4452e9`), soaked

> **Landed as:** commit moved onto the handler thread that executed the entry
> (`feed.rs::execute_and_commit_entry`); the feed only accumulates profile deltas
> + `finish`. Byte-identical by the scheduler's dispatch discipline
> (concurrently-committing entries share no accounts; same-account writers commit
> in slot order). Also moved the `slot_initial` parent-value read (`store.get`)
> out of the bankhash lock in `apply_writes` so it parallelizes. Chose the
> handler-side-commit form below over a dispatch-time pre-capture — the
> disjointness guarantee makes it correct without restructuring the capture.

Serial commit is ~51% of the realized-vs-ceiling gap. In
`feed.rs::execute_slot_dataflow`, the feed thread runs `commit_group` serially in
the `done_rx.recv()` loop between every entry, so finished handlers stall on
`done_tx.send` while the feed commits.

**agave** commits on the handler threads in **relaxed order**
(`unified-scheduler-pool/src/lib.rs:1156-1305,2481-2564`); this is deterministic
because concurrently-running tasks never conflict and the bank hash is
order-independent.

**The bm blocker:** bm's lattice pre/post capture (`driver.rs::apply_writes`) is
**first-write-wins for the pre-slot value and last-write-wins for the post-slot
value, keyed by overlay state at commit time** — which is byte-identical to agave
*iff conflicting writers commit in slot order*. The dataflow scheduler already
guarantees conflicting writers are dispatched in slot order and never concurrent;
the remaining coupling is that the *capture* reads overlay state at commit time.

**Port (the load-bearing fidelity change):** make the lattice capture
**commit-order-independent** so commit can move to the handler threads:

- Option A — capture the pre-value at *dispatch* time (before the entry runs), not
  at commit; the scheduler guarantees no conflicting writer is in flight, so the
  pre-value is stable. Post-value is the entry's own output. Then a handler can
  stage + mix without a global commit-order dependency.
- Option B — keep centralized capture but move only the *overlay stage + read-cache
  invalidate* to handlers, leaving the lattice fold at freeze (W1 already folds
  once at freeze; the per-entry work is the staging).

The historical implementation selected handler-side commit and proved it through
the oracle. The old BSP comparison path and selector are now removed; dataflow
handler-side commit is the retained runtime.

**Expected:** realized parallelism 2.40× → toward 3.03×; ~19 ms/slot serial commit
moved off the wall.

### S3 — Read-cache sizing — LANDED (`fab95b6`)

83.6% hit + 290k evicts ⇒ the cache is under-budget for this region. Raising
`--read-cache-bytes` (env `REPLAY_READ_CACHE_BYTES`) recovers the 26% load fraction
and adds burst headroom (a tx spike touches more cold accounts). Cheap, pure tuning;
measure hit-rate + load-fraction vs RAM footprint. No fidelity surface.

### S4/T3 — bounded cross-slot static prep — RETIRED and removed

> The historical implementation followed the constrained form below:
> state-independent deshred/static sanitize/block verification, descendant-vote
> parsing, and DAG measurement moved to bounded workers. Exact ALT/lock work
> remained after the real child was selected and prepared; execute/commit/freeze
> stayed serial across slots.
> Root advance now invalidates harvest dedup for slots pruned from fork choice,
> so repair relink re-applies their votes while connected descendants remain
> deduplicated. Completed-slot contents are immutable from peek through consume.
> The independent harvest/DAG workers and correctness fixes remain. Two depth-16
> checks did not demonstrate causal prep uplift; the safe-core cleanup therefore
> deletes prep, while harvest/DAG workers automatically fall back inline if
> unavailable.

The remaining serial phases — `finalize_slot` (21.5 ms), `prepare_slot` (14 ms),
`take_slot` (5.4 ms) — do not overlap execute. bm's chain is a single linear fork,
so the agave-faithful analog of its concurrent-fork replay is a **pipeline** (not
speculation): while slot N executes, slot N+1's take_slot/deshred/sanitize/verify
run and slot N−1's finalize/flush drain. Slot N+1's *transactions* still never
execute before N commits, so it stays 1:1.

**Historical constraints that shaped the bounded implementation:**

1. **The premise must be re-measured after S2.** S1 moved sig-verify off the serial
   prefix and S2 took commit off the feed thread — both change where the wall goes.
   The pre-S1/S2 breakdown (which motivated S4) is now stale; the new
   `feed_dispatch_ns` gauge (S5) plus `sanitize_verify_ns` on a host run tell us
   whether a residual serial wall large enough to justify S4 even remains. Building
   a large pipeline before that measurement is exactly the "optimize before
   measuring" the throughput doc forbids.
2. **The high-value overlap requires double-buffering the driver's per-slot state.**
   `prepare_slot` swaps the SVM `processor` (`RwLock`, via `new_from`), and the
   `sysvars` + `bankhash` state is reset per slot and mutated throughout. Overlapping
   slot N+1's prepare/sanitize with N's execute means two live per-slot states at
   once — a substantial, fidelity-sensitive refactor. The only zero-shared-state
   stage is `take_slot` (deshred, 5.4 ms), and even prefetching it is speculative
   (N+1 is chosen by confirmation-gated fork choice only after N commits).

**Inputs salvaged from the retired `wip-replay-optimize` line** (its D3 was this
same cross-slot pipeline; branch tip `969b1d4`, 2026-07-05, deleted after salvage):

- **The verify-look-ahead premise is measured-stale.** That branch recorded that
  post-S1 the `sanitize_verify` serial prefix had already collapsed 125 → ~12
  ms/slot, and explicitly deferred its verify-pipeline on that basis. An S4 scope
  must target the *actual* serial residue (`feed_dispatch`, `take_slot`/deshred,
  `finalize`/`harvest_votes`) — pipelining verification ahead buys almost nothing.
- **Only stateless prep may pipeline ahead.** Block verification is stateless
  w.r.t. account state — it needs a slot's deshredded entries plus its parent's
  blockhash (derivable from deshredded entries alone) — so prep can run ahead on
  parent-contiguous slots into a *bounded* look-ahead channel. A
  prepped-but-non-canonical slot is discarded, never fatal; only a verify failure
  on a *committed* slot halts. Execute consumes only the fork-choice-confirmed
  child (`replay_ready_slots` gate unchanged).
- **Execute/commit/freeze stay strictly serial across slots** (parent-hash chain +
  overlay dependency), so the per-slot capture state
  (`slot_initial`/`slot_final`/`touched`/`fee_collector`/`signature_count`) is only
  ever touched by one slot at a time and needs no per-slot keying. Only prep
  pipelines.
- Its pre-D baseline (2026-07-05, pre-4.1.1) for reference: 3.61 slots/s catch-up
  ceiling, realized 2.11× of a 2.78× DAG ceiling, `apply_writes` 27 ms/slot,
  base-cache 86.5% hit / 0 evicts.

(The branch's D1 — parent capture at load via `inspect_account`, deleting the
commit path's per-write parent `store.get` — was salvaged separately and landed on
`wip`. Its D2 — single-owner commit, reverting S2 — was rejected: agave commits on
handler threads, the audit batch already collapsed the S2 lock cost to ~2
acquisitions per entry, and moving commit back onto the feed thread would have
grown the historical `feed_dispatch` residual that S4 targeted.)

**Current disposition:** S1+S2+D1 and the replay-seal correctness/worker line are
on the baseline; the final historical host check rejected cross-slot prep and the
safe-core cleanup removes it. Any expansion
beyond the landed bounded workers still requires fresh
`feed_dispatch_fraction`, `sanitize_verify_ns`, and true-DAG evidence. Live
branch state remains in
[`STATUS.md`](../../STATUS.md).

### Historical interleaved fidelity work

- **F2 — block cost-limit check** (audit gap #3): **DEFERRED.** *(Correction,
  2026-07-13 audit §5: the "blocked" rationale below is obsolete — the
  `loaded_accounts_data_size()` accessor is public in the 4.1.1 SVM, so a faithful
  port is unblocked; it stays deferred as a non-hash gate.)*
  A faithful port of agave's `check_block_cost_limits` uses
  `CostModel::calculate_cost_for_executed_transaction` with each tx's **actual
  `loaded_accounts_data_size`**. The 4.1.1 accessor is public, so this port is no
  longer blocked; the old `pub(crate)` rationale was pre-4.1. Using estimated
  cost would still be an approximation and is forbidden. F2 remains unported and
  deferred as a non-bank-hash admission gate, tracked as a known 1:1 gap.
- **F3 — harden fragile defaults** (audit group B): read `Rent` from the snapshot
  sysvar/manifest instead of `Rent::default()` (`driver.rs:476`); fail loud on an
  empty blockhash window instead of `Hash::default()` (`driver.rs:638`); assert the
  burn percent (`fees.rs:27`); tighten `TransactionProcessingConfig`
  (`driver.rs:676`). Each: fail-loud if the real value is unavailable, per Fidelity
  discipline.
- **Fresh 4.1 audit backlog before promotion:** the verified gossip-vote supplement
  landed on `wip-core`, but the raw descendant-block harvest remains
  execution-unverified and is still the catch-up source (P0-2); tx
  sanitize/check-stage parity needs the Agave
  `Bank::verify_transaction_with_serialized_message` gates (tx-v1, serialized size,
  duplicate/status-cache/lock behavior); `TransactionProcessingConfig` must be checked
  against Agave replay's `limit_to_load_programs=false`; and `StoreCallback` must
  implement real epoch-stake syscalls instead of trait defaults returning zero. These
  are tracked as core replay parity backlog, separate from the retired S4
  throughput experiment.

### S5 — Permanent instrumentation + the exit gate — LANDED (`aa0277d`)

Add a durable gauge splitting the `execute_ns` wall into **feed-thread-serial**
(commit + dispatch + scheduler) vs **handler-busy** vs the true-DAG floor, so the
S2 win is visible and regressions are caught.

**Phase exit criterion (proposed — confirm the margin):** on a **heavy-traffic**
host soak, sustained replay slots/s ≥ **1.5× the observed cluster peak** with
`bm_replay_buffered_slots` deep and stable (replay demonstrably not the
constraint), **and** all intra-epoch verify gaps (S1 PoH/tick, F2 cost-limit)
closed with `mismatched=0`. At that point replay is never the bottleneck and is
bit-faithful within the snapshot epoch.

---

## Out of scope (own line)

**Epoch-boundary multi-epoch fidelity** (audit gap #4) was outside this execute
path line. The later guarded candidate now integrated in `wip` adds
`StakeHistory`, shared rotating stake consumers, generated N+2+ contexts, and
restart restoration. It has deterministic restart coverage but no live exact
boundary match; P0-6 and the detailed status remain in
`epoch-boundary-replay.md` and `STATUS.md`.

**Reached live + clean-halt stopgap landed (2026-07-06).** The S1+S2 soak ran the
full length of the snapshot epoch (997) and stalled at the first slot of epoch 998 —
the **first time a soak crossed a boundary** (prior soaks were ≤ 170k slots « the
~432k-slot epoch). It surfaced as a confusing silent wedge (epoch-998 shreds piled up
as repair `sigverify_failed`, `mismatched=0`). Landed a detection stopgap:
`ReplayDriver::epoch_beyond_support(slot)` + a feed check that **halts cleanly** (sets
`exit`, not `fatal` → persists the last valid slot, exits zero, clear message) when
the frontier needs a slot beyond the snapshot epoch. This is *not* epoch handling —
just an honest, actionable stop instead of a wedge.

---

## Fidelity discipline (non-negotiable)

Per `CLAUDE.md`. Every protocol port cites agave `file:line`; every host run asserts
`bm_bankhash_mismatched_total = 0`; the S2 lattice-capture change is proven
byte-identical via the vote oracle before it lands; a divergence halts, never
log-and-continues. The running repair-only soak stays untouched.
