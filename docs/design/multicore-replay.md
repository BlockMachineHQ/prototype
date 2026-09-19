# Multicore replay

> **Superseded execution plan.** Preserve this document as historical rationale;
> its entry-level scheduler is not the current source contract. Active work follows
> [Agave replay alignment](agave-replay-alignment.md) and [STATUS](../../STATUS.md).
> Pinned native behavior is required; account-layer optimization is last and
> requires explicit design approval.

> **Document class:** landed rationale and historical benchmark. Current scheduler
> behavior comes from `lib/replay/src/scheduler.rs`, `feed.rs`, and tests. The
> historical plan and performance figures are not current state or authorization.
>
> **Status: LANDED** (merged to `wip`). The dependency-level parallel scheduler
> shipped (`97609ac`), lifting execute parallelism ~2× → ~3.5× and replay to a
> steady ~2.1–2.3 slots/s. See `agave-parity-throughput.md` and CLAUDE.md "Replay
> fidelity". The `0.57 slots/s` figure below is the **pre-landing** baseline this
> design started from, preserved as the design record.

## Problem

Replay cannot keep up with the cluster. On the Nuremberg host (12 cores), from a
pristine snapshot at slot 428093711:

- `bm_replay_slots_per_sec` ≈ **0.57**
- `bm_tip_slots_per_sec` ≈ **2.6** (gossip-vote tip proxy)
- `bm_replay_lag_slots` grows monotonically; `bm_catchup_eta_seconds = +Inf`

The per-stage replay instrumentation (added on `investigate-replay-catchup`,
emitted from `lib/replay/src/feed.rs` `maybe_log`) attributes the wall time of a
slot (30 s window, 17 slots):

| stage | ms/slot | share |
|---|---|---|
| `execute` (total `ReplayDriver::execute`) | 1014 | ~85% |
| └ `execute_svm` (`load_and_execute_sanitized_transactions`) | **965** | **~82%** |
| └ `execute_commit` (`commit_results`→`apply_writes`) | 41 | 3% |
| └ `execute_check` (check-result build) | 2.7 | — |
| `prepare_slot` (sysvars / `new_from` / vote-timestamp scan) | 104 | 6% |
| `sanitize_verify` (sigverify + ALT resolve) | 66 | 4% |
| `take_slot` / `finalize_slot` / `vote_scan` | <6 | — |

Two facts decide the design:

1. **SVM execution dominates** (~82%). The overlay/commit/bankhash write path I
   originally suspected is real but cheap (`apply_writes` = 39 ms/slot,
   `bm_overlay_flush_backlog = 0`).
2. **Execution is single-threaded.** `bm_replay_execute_batches_total` shows
   **~517 SVM calls/slot** (one per PoH entry, ~2.2 txs each) on **one core**; the
   other 11 cores are idle. At ~0.84 ms/tx × ~1150 tx that is ~966 ms for a slot
   the cluster produces every ~400 ms — the ~4.5× gap.

Cross-entry batching alone (collapsing the 517 tiny calls) only reclaims per-call
overhead (program-cache extract etc., `solana-svm` `transaction_processor.rs:406-428`)
— ~10-15%, not 4.5×. **Catch-up fundamentally requires executing transactions
across multiple cores.**

## Goal

Replay throughput `> tip` (target ≥ 3 slots/s sustained so lag closes), with
**zero** loss of bit-fidelity: `bm_bankhash_mismatched_total` must stay `0` and
replay must still hard-halt on the first reconciled divergence.

## Fidelity argument (why this is safe)

agave already replays a slot in parallel and bm currently does not — bm is the
outlier, not agave. The parallelism is safe because agave only runs **mutually
non-conflicting** entries concurrently:

- `process_entries` (`agave/ledger/src/blockstore_processor.rs:688`) walks entries
  and accumulates them into a batch group via `queue_batches_with_lock_retry`
  (`:759`). Each non-tick entry's transactions are account-locked with
  `bank.try_lock_accounts` (`:769`). If the locks don't conflict with accounts
  already held by the accumulated group, the entry joins the group; if they
  conflict (with the group or with itself), the group is **flushed** (executed +
  committed) and the lock retried.
- `process_batches` (`:482`) → `execute_batches` (`:567`) →
  `execute_batches_internal` (`:399`) executes the group with
  `replay_tx_thread_pool.install(|| batches.into_par_iter().map(execute_batch))`
  (`:413`) — **parallel across the group's entries** — then `first_err` (`:463`).
- Ticks are saved and `register_tick`ed after all batches (`:747`).

Because a group's entries touch disjoint writable sets, no entry in a group can
observe another's writes — so executing them in parallel yields **byte-identical**
account post-states, fees, and signature counts to executing them sequentially in
entry order. bm's bank hash is a pure function of those post-states + fees +
signature count (`lib/replay/src/bankhash.rs`), and the accounts-lattice mix is
homomorphic/commutative over disjoint accounts, so the computed hash is unchanged.
The vote oracle (`lib/replay/src/oracle.rs`) gives a free, bit-exact, per-slot
check: any divergence halts within seconds, so each step is self-validating on a
live mainnet run.

## Current bm structure (what changes)

- `lib/replay/src/feed.rs` `replay_slot` (`:463`): loops entries, per entry calls
  `sanitize_and_verify_entry` then `driver.execute(slot, &txs)` **sequentially**.
- `lib/replay/src/driver.rs` `ReplayDriver::execute` (`:510`): `set_slot`, locks
  `self.processor` (**`Mutex`**), builds `TransactionProcessingEnvironment`, calls
  SVM, then `commit_results` (`:641`) → `apply_writes` (`:789`) which mixes the
  bankhash accumulator and `stage_commit`s to the overlay.
- `self.processor: Mutex<TransactionBatchProcessor>` (`driver.rs:159`) — the Mutex
  serializes execution today and is the structural blocker to concurrency. It is
  only mutated by `prepare_slot`'s `new_from` swap (`driver.rs:393-408`); execution
  only needs `&processor`.
- `StoreCallback` (`lib/replay/src/callback.rs`) reads accounts from the overlay;
  `OverlayStore::get` (`overlay.rs:90`) takes a read lock (concurrent reads OK).

## Design

Mirror agave's `process_entries` group-accumulate / parallel-execute / ordered-commit
loop, scoped to bm's overlay + bankhash.

### 1. Account-lock conflict detection (new: `lib/replay/src/locks.rs`)

Port `try_lock_accounts` semantics: from each sanitized tx derive writable and
readonly account keys (post-ALT-resolution; `SanitizedTransaction` exposes these),
applying the active reserved-account-keys demotion already computed in
`SanitizeParams` (`driver.rs:144`). A candidate entry conflicts with the current
group if any of its writable keys intersects the group's writable∪readonly set, or
any readonly key intersects the group's writable set. Maintain the group's combined
key sets incrementally. Also detect self-conflict within an entry (agave treats it
as a dead block; bm should hard-error — leaders shouldn't produce one).

### 2. Driver: split execute into pure-execute + ordered-commit

- Change `processor: Mutex<…>` → `RwLock<…>` (`driver.rs:159`). `prepare_slot`
  takes the write lock for the `new_from` swap; execution takes a read lock,
  enabling concurrent SVM calls (the global program cache is already an internal
  `RwLock`, exactly as agave shares it across `par_iter`).
- New `execute_entry(&self, slot, &txs) -> EntryExec` — concurrency-safe, `&self`
  only: builds env, calls `load_and_execute_sanitized_transactions`, and **returns**
  `EntryExec { writes: Vec<(Pubkey, AccountSharedData)>, signature_count: u64,
  fee_details: FeeDetails, votes: Vec<…> }`. It does **not** touch the bankhash
  accumulator or stage to the overlay. Account reads come from the overlay's
  pre-group state (safe: non-conflicting).
- New `commit_group(&self, slot, ordered: &[EntryExec])` — sequential, runs in
  entry order: fold `signature_count`/fees into `BankHashState`, then for each
  write `accumulator.apply(pubkey, old_from_overlay, new)` + `stage_commit`. This
  is today's `apply_writes` body, applied group-at-a-time in deterministic order.
  Reads `old` from the overlay once per account at group-commit time (matches the
  current telescoping semantics, since intra-group writes are disjoint).
- `commit_results`' existing per-tx success/rollback account-selection logic
  (`driver.rs:665-697`) moves into `execute_entry` (operating on its own output),
  unchanged.

### 3. Feed: group-accumulate + parallel execute

Rewrite `replay_slot` (`feed.rs:463`):

1. Sanitize every entry (keep on the existing verify pool; can stay per-entry).
2. Walk entries, accumulating non-conflicting ones into a group (locks.rs). On
   conflict (or self-conflict-flush), execute the current group in parallel:
   `pool.install(|| group.par_iter().map(|e| driver.execute_entry(slot, &e.txs)).collect())`,
   propagate the first error (hard-halt parity with `first_err`), then
   `driver.commit_group(slot, &ordered_outputs)` in entry order, then start the new
   group with the conflicting entry.
3. Flush the final group. Harvest votes from each entry's sanitized txs for the
   oracle (unchanged logic, gathered alongside execution output).
4. `finalize_slot` unchanged.

Empty/tick entries contribute nothing to execution (today they're skipped via
`entry.transactions.is_empty()`).

### 4. Execution thread pool

Add a dedicated `bmReplayExec` rayon pool sized to the box (default
`available_parallelism` minus a small reserve for gossip/ingest; CLI-overridable,
e.g. `--replay-exec-threads`). Keep the existing 4-thread verify pool for
sanitize/sigverify, or merge — decide after measuring contention. agave sizes its
replay pool similarly (`get_max_thread_count`).

## Phased implementation

Each phase is independently shippable and validated on the live host against the
oracle (`bankhash_mismatched` must stay 0 over ≥ 500 reconciled slots).

- **P0 — structural, no behavior change.** `Mutex`→`RwLock` on the processor;
  introduce `execute_entry` + `commit_group` but call them sequentially, one entry
  per group (identical to today). Confirm `mismatched=0` and slots/s unchanged.
  This de-risks the refactor before any concurrency.
- **P1 — conflict detection.** Add `locks.rs` + group accumulation, still executing
  groups **sequentially**. Confirm `mismatched=0`. Now batches are agave-shaped;
  emit `bm_replay_exec_groups_total` + group-size histogram for visibility.
- **P2 — parallel execution.** Execute each group via `par_iter` on the
  `bmReplayExec` pool; ordered `commit_group`. This is the throughput win. Watch
  `mismatched`, `slots_per_sec`, `lag`, and per-core utilization.
- **P3 — tune.** Pool size, optional cross-entry batch coalescing within a group to
  cut per-call SVM overhead, program-cache-lock contention, overlay read-lock
  contention. Re-measure the stage breakdown.

## Validation

- Primary: `bm_bankhash_mismatched_total == 0` and `bm_bankhash_matched_total`
  climbing across a multi-hour host soak from a fresh snapshot (the established
  fidelity bar — see `CLAUDE.md` "Replay fidelity").
- Throughput: `bm_replay_slots_per_sec > bm_tip_slots_per_sec`,
  `bm_replay_lag_slots` trending down, `bm_catchup_eta_seconds` finite.
- Profile: the `feed.rs` stage counters show `execute_svm` wall/slot dropping
  toward `(per-core SVM time) / parallelism`; per-core utilization rising on
  `bmReplayExec`.
- Unit: `locks.rs` conflict detection against agave `try_lock_accounts` cases
  (write-write, write-read, readonly-readonly, reserved-key demotion, self-conflict).

## Risks & mitigations

- **Subtle non-commutativity** (a write path that isn't truly disjoint, e.g. a
  sysvar or program account touched by "non-conflicting" entries). Mitigation: the
  oracle halts on the first diverged slot; P0/P1 land the structure with zero
  concurrency so any divergence is attributable to the refactor, not parallelism.
- **Processor/program-cache contention** under `par_iter` (global program cache
  `RwLock`, sysvar cache reads). agave tolerates this; measure and, if needed, warm
  the program cache in `prepare_slot`.
- **`new_from` vs concurrent reads.** The processor `RwLock` write in `prepare_slot`
  must not overlap a group execute — guaranteed because `prepare_slot` runs before
  any entry of the slot executes and groups are joined before the next slot.
- **`fatal_halt` already bypasses flush drain** (`feed.rs` `std::process::exit(1)`);
  unrelated to this work but note it (a forward store is not resumable — see the
  reuse guard in `bin/bm/src/main.rs`).

## Out of scope

Fork choice / vote-driven consensus, the unified-scheduler async path
(`schedule_batches_for_execution`, `blockstore_processor.rs:538`), and any change to
the bank-hash formula. This work only parallelizes execution of the already-rooted
linear chain.
