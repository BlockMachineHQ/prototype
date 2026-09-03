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
- **`ebf4c41` — stale-test-dir sweep** (see the disk incident below).

## Addendum 2 (13:00Z): three incidents recorded — read before any rotation

### 1. Resume-leg oracle starvation (NEW regression, line-head blocker)

**Every checkpoint-RESUMED leg on tonight's code starves the bank-hash
oracle; every FRESH leg reconciles ~100%.** Signature: after resume, the
oracle reconciles a short tail of restored-tally slots, then
`oracle_reconciled_frontier` freezes while `bankhash_pending` grows
unbounded and `bankhash_matched` stops; zero mismatches, zero
cluster-only, latch/commit healthy. Chronology:

- Rotation 1 (`e2743f4`, resumed from the healthy 8.5 h `2ae1b4d`
  checkpoint): reconciled only ~65% of its 9.3k replayed catch-up slots.
- Rotation 2 (`540a7f1`, resumed from rotation 1's checkpoint): +493
  slots (the restored nearly-complete tallies), then frozen at
  `443963318` — matched pinned at 102,571 for its whole window.
- The 12:10Z leg (`ce6960c`, resumed): reconciled +0; frozen at the same
  `443963318`; ended in the ALT fatal below. `bankhash_pending` reached
  6,121 with `oldest_unreconciled=443962790`.
- Fresh legs on `16f1c2f` (P1, 101.4k matched) and `ce6960c` (A1
  current, ~100%) reconcile perfectly — the code bisect through
  commits was a red herring; the discriminator is fresh-vs-resume.
- Concrete code-level clue for the morning: starved legs show
  `vote_scan_ms` ≈ 0.5 ms vs healthy legs' 3-4 ms — the in-block vote
  scan appears to find little/nothing on resumed legs. The vote-intake
  path (`collect_successful_votes` → `oracle::vote_bank_hash` →
  `observe_cluster_vote`) and the restored `floor`/tally state are the
  suspects. Latch thresholds (same catalog) are correct on starved legs
  (~438M SOL total), so the catalog is not the cause.
- **Operational consequence: no checkpoint-resume rotations on this line
  until fixed; every leg must start `--fresh-snapshot`.**

### 2. Blocker 3 (recurrent missing-ALT fatal) reproduced at a fixed slot

Two independent legs — P1 (`16f1c2f`, fresh) at 12:53Z and A1's 12:10Z
resumed leg (`ce6960c`) — both halted fatally at **slot 443969459** on
the same transaction shape: `Transaction loads an address table account
that doesn't exist`, table
`62w7ih3gRoV66mXa6fYFVe4iv2qafB7fpgYx7JXb2D8h`, `location=Absent`
(entry 133, signature
`2GYNW2r92SDmN1szWUEYVRgmu7h3m3RJe2j2zcCbqYrmneTcsfoJwUhKpeWuEcBQnKYBUTG1GeqXAT1f2VR4zGdk`).
A1's quarantine artifact is at
`/home/bm/.blockmachine/ledger/extracted/fatal-evidence/` (that store is
now terminal). Same-slot determinism across hosts/legs is the cleanest
reproduction blocker 3 has had. Both fatal legs exited non-zero without
checkpoint authorization — their stores are terminal and must not be
reopened. A fresh snapshot taken after the fatal slot clears the hurdle
(A1's current leg started past it and runs clean).

### 3. A1 tmpfs exhaustion (fixed, `ebf4c41`)

A1's 32 GB tmpfs `/tmp` hit 95% (a 22 GB dead `soak-launch.log` leaked
during the session-6 wedge incident plus ~3.5 GB of leaked test-store
dirs — the fixtures pre-allocate 128 MB delta segments). The store's
statvfs runway guard then failed the gate's boundary test ("disk
exhausted") even with 1.3 TB free on the backing disk. Cleaned the
leaks; `ebf4c41` sweeps stale prefix-matching test dirs (>1 h) once per
test process.

### Final host state (handoff)

| Host | Revision | State |
|---|---|---|
| A1 | `ce6960c` fresh | **Overnight soak**: at tip (lag 0-3), ~4.5k matched, 0 mismatch, pending ~5, RSS ~46 GB, tmux `bm-soak`, log `bm-20260903T121920Z.log`. Not the line head — rotating it means checkpoint-resume (blocked by the starvation bug), so it stays. |
| P1 | `ebf4c41` fresh (line head) | Relaunched 12:57Z (tmux `0:1`): full-stack canary (scratch + speculation + shadow HSF + era limits); fresh snapshot lands past the fatal slot. Previous `16f1c2f` leg: 101.4k matched 0-mismatch catch-up, ended in the ALT fatal at 443969459 (store terminal, fresh-launched over it). A stale local Makefile override was stashed (`git stash list`). |

### Morning actions (in order)

1. Read P1/A1 overnight evidence; P1's leg validates (or not) the line
   head fresh — including whether the shadow selector and speculation
   exercised on real duplicate traffic.
2. Root-cause the resume starvation (start: `vote_scan_ms` differential;
   restored floor/tally interplay; a deterministic
   checkpoint→restore→continue oracle test does NOT reproduce with
   synthetic state, so the live resume data path is the suspect).
3. Blocker 3: both fatal artifacts (A1 quarantine + P1's
   `fatal-evidence` under its terminal store) against the fixed slot
   443969459 — classify physical-absence vs inactivity.
4. The unintended 12:10Z leg (a launch that slipped through a failed
   gate's pipe semantics) is why A1's store went fresh; keep gate and
   launch strictly sequenced.
