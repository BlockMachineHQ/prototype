# Phase 2 session: speculative execution landed — scratch re-platforming, sibling scheduler, cost reconciliation, retention caps

Revision evidence in this report names `v0.1-spec-replay` commits
`b121f9e`, `870a459`, `16f1c2f`, `ce6960c`, `e2743f4` (2026-09-03,
session 7, the all-nighter executing the speculative-replay plan). Nothing
here changes protocol behavior beyond what the commits' tests and the
named runs demonstrate.

## Landed (gate green after every commit)

1. **`b121f9e` — scratch net-delta deletes + observer retention metrics.**
   `SpeculativeScratch::take_writes` now carries the full net delta
   (`ScratchDelta::Write/Delete`) — a promote path that dropped deletes
   would resurrect removed accounts. `ObserverForks` gained aggregate
   `scratch_bytes()` delta-union accounting and cadence-gated metric
   emission (`bm_replay_observer_{pending_banks,dead_ledger,
   evicted_total,superseded_total,scratch_bytes}`).
2. **`870a459` — program-cache reroot at commit** (the session-6 recorded
   follow-up): `ReplayDriver::reroot_program_cache` ports agave's
   `BankForks::set_root` → `Bank::prune_program_cache` — the global
   cache's `latest_root_slot` advances to the committed slot and
   orphan-fork deployments prune, so committed deployments answer
   `extract` via the `≤ latest_root_slot` fast path instead of the
   fork-graph fallback that spun `assign_program` on spool-seed gaps.
   Without this the cache root stays at the snapshot slot for the process
   lifetime. Deliberate deviation: the `epoch_boundary_preparation`
   environment reroot stays with the epoch-swap work. Regression-tested
   at the `extract` surface: a seed-gap deployment spins pre-reroot and
   resolves post-reroot; an unrooted-branch orphan is pruned.
3. **`16f1c2f` — canonical replay over a scratch (the Phase 2 core).**
   Every slot now executes against a private CoW scratch; the overlay's
   pending buffer receives the net delta ONLY at
   `promote_scratch` — after bank-hash oracle reconciliation,
   immediately before the seal — so the durable request stream, W2
   re-seed, and slot-granular atomicity are byte-identical to the
   pre-scratch path. `SpeculativeScratch` became thread-safe (`&self`
   staging; handler threads commit groups concurrently while other
   threads' load callbacks read scratch-first); the SVM load callback and
   ALT address loader resolve the scratch first (intra-slot
   read-your-writes); `apply_writes` stages into the active scratch
   (pre-feed paths keep the direct overlay path); finalize-time
   fee/incinerator reads route through the same view execution saw;
   `refresh_sysvar_cache` reads through the scratch; the P0-1 fatal
   sidecar gains the scratch view of referenced ALT tables. The
   deterministic boundary replay-restart test passes byte-identically.
   New metric `bm_replay_promote_scratch_ns_total`.
4. **`ce6960c` — speculative sibling execution (the scheduler over
   `ObserverForks`).** The feed's Wait state (52%-gate hold) executes ONE
   sibling observer bank per Wait visit: a pending registry candidate
   whose parent is the committed frontier and whose version is not the
   window primary. Full `replay_slot` over a private scratch with
   snapshotted/restored branch state (scalars, blockhash window, sysvars,
   LT-hash accumulator, bank-hash chain, vote-timestamp map); the stakes
   cache skips writes while speculative; boundary slots and active reward
   windows refuse. Computed hash freezes into the bank
   (`BankStatus::Frozen`); replay errors/panics die as
   `DeadClass::ExecutionFailed` (drop-vs-halt taxonomy — never fatal,
   never promoted). Frozen hashes are compared against the canonical
   computed hash at the same slot (agree/disagree metrics — the Phase 3
   selector's divergence input). Kill switch `BM_SPECULATIVE_EXEC=0`.
5. **`e2743f4` — actual-cost admission + retention caps.** Every PROCESSED
   tx feeds its real executed units + loaded data size through
   `CostModel::calculate_cost_for_executed_transaction` into a second
   per-slot `CostTracker` (agave `get_transaction_costs` /
   `check_block_cost_limits`). Over-limit applies the taxonomy:
   speculative banks die (`DeadClass::OverCost`), the canonical confirmed
   chain stays evidence-mode (`bm_replay_cost_actual_rejected_total`).
   The 8 GiB delta-union budget is enforced (oldest-first eviction,
   re-checked at freeze) and the 512 branch-depth cap gained a measured
   gauge (`bm_replay_observer_max_branch_depth`).

## Host evidence (chronological)

- **P1 canary, `16f1c2f` fresh snapshot** (launched 10:50Z after a clean
  `make stop` of the healthy 7.5 h `2ae1b4d` soak — exit 0, checkpoint
  verified): bootstrapped, replayed the snapshot→tip gap, and held
  93.5k+ matched with `bankhash_mismatched=0` through the highest-risk
  window (full fresh catch-up on the re-platformed execution path), zero
  drops, zero `assign_program` errors, closing its gap at ~2.65 slots/s
  on the 32-GB host. Still running at last check (the scratch-core
  canary; it rotates to the stack head after reaching tip).
- **A1 soak, `e2743f4` checkpoint-resume** (11:10Z after a clean
  `make stop` of its healthy 8.5 h `2ae1b4d` soak — exit 0, checkpoint
  verified; explicit resume decision naming that clean checkpoint):
  resumed from the checkpoint, replayed the gap to tip, and held at tip
  (lag 0-3) with 99k+ matched, `bankhash_mismatched=0`, zero drops, zero
  parent stalls, zero ERROR-level log lines, RSS ~28 GB. This is the
  Phase 2 full-stack (scratch + speculation + cost + retention) soak line
  and continues overnight.
- **Rotation-order deviation, deliberate and recorded**: the operator
  policy is P1-canary-then-A1 per landing. The `e2743f4` delta
  (speculation) only activates in the feed's Wait state, i.e. at tip; P1
  was hours from tip on its fresh catch-up while A1 was the at-tip host.
  A1 therefore took the full stack first while P1 continued canarying the
  riskier scratch core (`16f1c2f`) it had already validated to 93.5k
  matched. P1 rotates to the stack head after its tip.

## Evidence-mode observations (live)

- The estimated-cost admission (pre-execution) rejects essentially EVERY
  mainnet slot (A1 baseline: 84.5k rejections over 84.5k slots on
  `2ae1b4d`; per-slot `WouldExceedBlockMaxLimit` with block cost ~59.8M):
  the estimated `calculate_cost` overcounts against the crate-default
  limits. The actual-cost tracker (`e2743f4`) is the accurate signal;
  its A1 counts at close are low — mainnet blocks fit the real budget.
  Feeding the archived per-era `CostTrackerLimits`
  (`slot_params.rs::cost_limits()`, currently caller-less) remains open
  P0-3 work.
- Observer registry activity is bursty by nature: zero pending banks
  through the first hours at tip (the Phase-0 corpus saw ~36 genuine
  duplicate slots/day). The speculation counters
  (`bm_replay_speculative_*`) are the ones to watch overnight.

## Deferred with rationale (recorded)

- **Status-cache insertion ancestry**: bm has no status cache (nothing
  dedupes txs across branches); vacuous until a dedup machine exists.
- **Branch-local epoch artifacts**: `advance_epoch` stays chain-global;
  speculative execution refuses boundary slots instead.
- **Frozen-bank promote-on-confirm** and any selection change: Phase 3
  (the 52% latch still selects; one-shot removal remains an explicit
  operator gate).
- **Topology-aware eviction order**: oldest-first remains the
  conservative approximation until executed-bank topology feeds it.

## Session follow-ups recorded

- Feed the archived per-era `CostTrackerLimits` into both trackers (P0-3).
- `epoch_boundary_preparation` reroot/environment prune at the epoch swap
  (the remaining `prune_program_cache` deviation).
- P1 rotation to `e2743f4` (or successor) once its catch-up completes;
  then the standard P1→A1 order resumes.

## Addendum (~12:30Z): Phase 3 groundwork landed + A1 rotated to the line head

With the Phase 2 core soaking, the session continued into the authorized
Phase 3 stretch:

- **`b8ac28c` — shadow HSF selector**: the vendored pinned-Agave
  `HeaviestSubtreeForkChoice` runs alongside the 52% latch, seeded at the
  chain head, fed exactly the design's HSF input (successfully replayed
  votes only), rerooted at each commit, with the latch-vs-shadow
  differential recorded per slot
  (`bm_replay_shadow_hsf_{best_slot,transitions,agree,diverge}`). Nothing
  consumes its output; bm-replay now depends on bm-parity (the first
  consumption of the vendored consensus modules outside the parity tier).
  The zero-weight tie-break (highest slot) makes best-overall a tip
  tracker, not a confirmed chain — the recorded reason the Tower
  "votable" filter is the required next slice before anything may publish
  `processed` from this signal. The 52%-latch removal (P3b) remains an
  explicit operator gate.
- **`540a7f1` — per-era `CostTrackerLimits`** (P0-3): both trackers apply
  `params_at_slot(slot).cost_limits(raise_block_limits_to_100m)` at
  prepare_slot (agave `apply_cost_tracker_limits_for_active_features`).
- **A1 rotated to `540a7f1`** (second clean checkpoint-resume of the
  night, ~12:20Z): back at tip within minutes, 102.5k+ matched,
  `bankhash_mismatched=0`. Live signals: the shadow HSF tracks the
  frontier one-transition-per-commit with agree=1250/diverge=0 —
  degenerate-agree as expected while only canonical banks join the tree
  (sibling/speculative banks are not HSF inputs yet; that is the Phase 3
  wiring); and **zero actual-cost rejections** — mainnet blocks fit the
  real per-era budget, confirming the estimated-cost rejections are an
  estimate-overcount artifact, not a cluster violation.
- P1 continues its fresh catch-up on `16f1c2f` (98.5k+ matched, zero
  mismatch, closing slowly in its documented 32-GB regime; zero drops,
  zero stalls). It keeps canarying the scratch core overnight and rotates
  to the line head once at tip (morning operator decision).
