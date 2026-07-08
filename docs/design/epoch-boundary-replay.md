# Epoch-boundary replay: crossing epochs with a bit-faithful bank hash

> **Status: E1 + E2 LANDED; live-validating a real boundary (branch `wip-replay-epoch`
> @ `edadabd`, off `wip-replay` `8788728`).** The remaining big 1:1 gap (audit gap #4).
> `bm` was bit-faithful **only within the snapshot epoch** and **halted cleanly** at
> the first slot of a new epoch (`ReplayDriver::epoch_beyond_support` + the feed's
> clean-halt, landed on `wip-replay`). This line makes replay **cross epoch
> boundaries** keeping `mismatched=0`. **E1 (cross-the-boundary ingest + advance) and
> E2 (partitioned epoch rewards) are landed**; a fresh cold-start host soak is
> live-validating the **998→999** crossing with correct running capitalization (no
> override) — see `docs/reports/2026-07-08-epoch-boundary-live-soak.md`. Remaining:
> E3 (feature-activation writes, a no-op at 998→999 — no pending activations), E4
> (multi-epoch stakes recompute, for N+2+). Scope decision: **full multi-epoch** (not
> just a single N→N+1 boundary); the current soak validates one boundary as the first
> milestone.
>
> **Fixture learning (2026-07-08):** a static `state.bin` backup is **not** a durable
> pre-boundary fixture — the bounded-delta store unlinks drained segments *during
> replay*, so a restored `state.bin` references deleted segment files (`Segment::open`
> ENOENT, `delta.rs:608`), and an old boundary drifts out of repair range. The durable
> validation path is a **fresh cold-start live soak to the next boundary**.

## Why this is hard (and why it wedged live)

The 2026-07-06 S1+S2 soak ran the full length of the snapshot epoch (997) and
stalled at the first slot of epoch 998 — the first time a soak crossed a boundary.
Root cause: everything **epoch-scoped** is frozen once at `ReplayDriver::new`, so at
the boundary two independent things break:

1. **Ingest breaks first.** The leader schedule (`SlotPubkeys`) is built only for the
   snapshot epoch (`bin/bm/src/main.rs:910`, `leaders::build_from_epoch_stakes`). The
   next epoch's shreds are signed by the next epoch's leaders, so **shred sigverify
   rejects them all** (`repair sigverify_failed` climbs, nothing inserts). Replay
   can't even *see* the next epoch's blocks.

2. **The bank hash would break even if ingested.** Epoch-boundary account writes —
   chiefly **partitioned epoch rewards** and **feature activation** — are never
   applied, so the first new-epoch slot's accounts-delta lattice would diverge.
   Rewards depend on **running capitalization** and are distributed indexed by
   **block height** (see below), neither of which bm maintains today.

`mismatched=0` at the wedge — it's a scope limit, not a divergence. The clean-halt
stopgap (`epoch_beyond_support`) is the seam this line extends: "halt at the boundary"
becomes "advance the epoch."

## The frozen state to make dynamic (backbone refactor)

`ReplayDriver` fixes all of this at construction (`lib/replay/src/driver.rs`); the
whole line is about **recomputing each at the epoch boundary**:

| field | line | how it must be recomputed at a boundary |
|---|---|---|
| `feature_set: Arc<FeatureSet>` | driver.rs:251 | `compute_active_feature_set` for the new epoch (pending features whose slot is reached activate) |
| `svm_feature_set` | :253 | derived from the above |
| `sanitize: SanitizeParams` | :256 | reserved keys + instruction-limit flags follow the feature set |
| `supported_epoch` | :266 | advance to the new epoch (the clean-halt gate becomes the advance trigger) |
| `epoch_total_stake` | :270 | total active stake for the new epoch |
| `rent` | :271 | **no-op on current mainnet** — rent collection is removed (`disable_rent_fees_collection` SIMD-0084 + `skip_rent_rewrites` active); `rent` moves only if a rent-changing feature activates (rare). See "Rent" below. |
| `epoch_stakes` (in `BankHashState`) | :195 | new epoch's `(vote → stake)` map (WS1 vote-timestamp weighting) |
| leader schedule / `SlotPubkeys` | `main.rs`, `leaders.rs` | new epoch's schedule (see stakes sourcing below) |
| `ticks_per_slot`/`hashes_per_tick` | :274-275 | constant across epochs (genesis) — no change |

Plus **two pieces of running state bm does not maintain today** — both seedable
from the manifest but that must be updated *every replayed slot*, not just at the
boundary (grep confirms neither exists in `lib/replay/src` today):

- **`capitalization`** (manifest `capitalization`) — fees burn ↓, rewards mint ↑.
  It is the multiplicand of the inflation reward
  (`validator_rewards = validator_rate × capitalization × epoch_duration_in_years`,
  agave `bank.rs:2527`), so an inexact running cap → wrong reward total → lattice
  divergence at the boundary.
- **`block_height`** (manifest `TimingSeed.block_height`) — incremented **per
  produced block**, NOT per slot (skipped slots don't advance it). Partitioned
  reward *distribution* is indexed by block height (see E2), so the spread lands on
  the wrong blocks if bm counts slots instead.

Plus the **epoch-boundary account writes** the lattice must fold: partitioned
rewards, feature-activation account writes (incl. builtin/core-BPF migration
program + programdata accounts), `EpochRewards`/`StakeHistory`/`Clock` sysvars.

## Stakes sourcing — the multi-epoch invariant

- **N+1 (the first boundary) is manifest-assisted.** The snapshot manifest's
  `epoch_vote_stakes: HashMap<Epoch, …>` (manifest.rs:43) carries the bank's full
  `epoch_stakes` map — **5 epochs, keyed `[N-3 … N+1]`** (`MAX_LEADER_SCHEDULE_STAKES
  = 5`, agave `bank.rs:238`), i.e. exactly **one future epoch (N+1)**. agave freezes
  epoch N+1's leader-schedule stakes at the *start* of epoch N (`update_epoch_stakes`
  insert-if-absent, `bank.rs:2337`), so N+1's stakes are already present. bm just
  doesn't build/extend the schedule past `clock.epoch` today. → the N→N+1 leader
  schedule needs **no recompute**.
- **N+2 and beyond must be recomputed from accounts.** The manifest bootstraps only
  up to N+1 (one future epoch). For every subsequent boundary, bm must recompute the epoch stake
  distribution from the **stake + vote accounts it maintains in the store** (agave's
  `Stakes`/`StakeHistory` with warmup/cooldown), then build that epoch's leader
  schedule + `epoch_stakes`. This is the piece that makes it *multi*-epoch, and it
  must be byte-exact (a wrong shuffle → every shred fails sigverify).

**Invariant:** the manifest bootstraps only the first boundary; everything beyond is
recomputed from the replay-maintained accounts — so fidelity of the stakes recompute
(warmup/cooldown, effective vs activating stake) is load-bearing.

**`get_top_epoch_stakes` filtering (agave `bank.rs:6167`):** on current mainnet this
is a plain `stakes().clone()` — the top-N / VAT filter is gated on `alpenglow` +
`validator_admission_ticket`, both inactive in beta.7. So E4 recomputes from the
*full* stake/vote set today; if alpenglow ever activates, the min-balance filter
(`clone_and_filter_for_vat`) must be applied or the shuffle diverges.

**Warmup/cooldown rate (E4):** `Delegation::stake(epoch, stake_history,
new_rate_activation_epoch)` (agave `stakes.rs:367-380`) takes a
`new_rate_activation_epoch` sourced from the `reduce_stake_warmup_cooldown` feature.
bm must thread the correct value, or effective stakes → the leader shuffle diverge.

## Rent — a non-issue on current mainnet

The frozen-state table lists `rent`, but rent is **not an epoch-boundary concern**
today. `disable_rent_fees_collection` (SIMD-0084) and `skip_rent_rewrites`
(SIMD-0183) are both active on mainnet, and the eager/partitioned rent collection
code is gone from agave 4.0.0-beta.7 (`collect_rent_eagerly` / `collect_rent_in_partition`
no longer exist). The *only* rent-derived account write is the load-time
`rent_epoch → u64::MAX` normalization for touched rent-exempt accounts
(`svm/src/account_loader.rs:335`), which bm **already gets for free** by driving
`solana-svm` directly. So `rent` is effectively constant; it moves only if a
rent-changing feature activates (handle that under E3, not as its own recompute).

## Phased plan

### E0 — Research + design (do this first)

Finish the agave epoch-crossing map (the research pass to complete in this context),
each with agave `file:line` — `Bank::new_from_parent` and callees in
`runtime/src/bank.rs`:

- **Partitioned epoch rewards** (agave `runtime/src/bank/partitioned_epoch_rewards/`):
  `begin_partitioned_rewards` (`calculation.rs:107`, called from `process_new_epoch`
  `bank.rs:1766`) / `distribute_partitioned_epoch_rewards` (`distribution.rs:45`,
  called **every block** from `new_from_parent` `bank.rs:1438`) — which accounts are
  written, over which **blocks** (not slots — block-height-indexed, see E2), the
  exact order, reward math (inflation → points → stake/vote rewards, commission), the
  `EpochRewards` sysvar lifecycle. Fully live on mainnet; the legacy single-block path
  is gone (no gate).
- **Feature activation**: `compute_active_feature_set` (`bank.rs:5858`) /
  **`compute_and_apply_new_feature_activations`** (`bank.rs:5640` — note: renamed from
  `apply_feature_activations`; the `ApplyFeatureActivationsCaller` enum no longer
  exists) — which activations write the feature account (bank-hash-affecting) +
  builtin (de)registration / core-BPF migrations
  (`apply_new_builtin_program_feature_transitions` `bank.rs:5780`, which writes
  builtin program accounts and, for migrations, removes the builtin + writes the BPF
  program & programdata accounts).
- **Stakes cache + warmup/cooldown**: `update_epoch_stakes`, `Stakes`,
  `StakeHistory`, `EpochStakes`, `leader_schedule_epoch`.
- **Rent**: RESOLVED — rent collection is removed/disabled on mainnet
  (`disable_rent_fees_collection` + `skip_rent_rewrites` active; eager/partitioned
  rent code gone). Only the SVM load-time `rent_epoch → u64::MAX` normalization
  remains, already handled by driving `solana-svm`. Not a boundary concern (see
  "Rent" above).
- **Sysvars at the boundary** (agave `update_*` from `_new_from_parent` `bank.rs:1444`):
  `StakeHistory` (`update_stake_history`, **epoch-boundary only** — early-returns if
  `epoch == parent.epoch()`, `bank.rs:2452`), `Clock` (`update_clock`, every slot;
  `epoch_start_timestamp` advances at the boundary), `EpochRewards` (created/updated/
  deactivated by rewards, E2). `EpochSchedule` is genesis-constant (never rewritten).
  `SlotHashes` is every-slot (already handled by bm).

Deliverable: a severity-ordered list (mandatory-for-bit-faithful, hardest first) vs
no-ops-on-current-mainnet, and the concrete driver frozen→dynamic refactor shape.

### E1 — Ingest across the boundary (reach the divergence) — **LANDED**

Make the wedge go away and get a *precise* signal on the hard part:

- Build the new epoch's leader schedule (N+1 from manifest; N+2+ from the stakes
  recompute stub) and **extend `SlotPubkeys`** as the frontier approaches each
  boundary, so the next epoch's shreds sigverify + ingest.
- At the boundary, recompute `feature_set` / `sanitize` / `epoch_stakes` /
  `epoch_total_stake` and advance `supported_epoch` (replace the clean-halt with an
  epoch-advance). `rent` is a no-op on current mainnet (see "Rent"). Start maintaining
  running `capitalization` + `block_height` **before** the boundary (they must already
  be exact when E2's rewards read them).
- Replay **attempts** the first new-epoch slot → the vote oracle catches the exact
  bank-hash divergence (rewards not yet applied). This isolates E2 with a real target
  instead of blind development. Fidelity discipline preserved: the oracle still halts
  on the divergence until E2 lands.

### E2 — Partitioned epoch rewards (the bank-hash-affecting core) — **LANDED**

Ported in `driver.rs` (`begin_partitioned_rewards` / `distribute_partitioned_epoch_rewards`)
+ `rewards.rs` (pure math). **Resolved a load-bearing off-by-one**: bm increments
`block_height` at *finalize* while agave increments it at `new_from_parent`
construction, so during the pre-execution `begin` hook bm's counter held the parent's
height — bm wrote `distribution_starting_block_height` one too low into the *hashed*
`EpochRewards` sysvar. Fixed by using `block_height() + 1` as the canonical current-bank
height in both `begin` and `distribute` (agave `calculation.rs:118`,
`distribution.rs:55`; `REWARD_CALCULATION_NUM_BLOCKS == 1`, `mod.rs:28`). Also added a
fail-loud guard: `begin` `assert!`s `stake_minimum_delegation_for_rewards` +
`delay_commission_updates` are inactive (both verified off on mainnet 998;
`num_partitions=304` == on-chain confirms the full unfiltered stake set) rather than
silently diverging if they ever activate.

Port agave's reward calculation + partitioned distribution, folding each written
account into the accounts-delta lattice (`driver.rs` `apply_writes`/`mix_slot_delta`).
This is the crux — most of the boundary's bank-hash effect. The precise mechanism
(agave `runtime/src/bank/partitioned_epoch_rewards/`):

- **First block of the new epoch** (`begin_partitioned_rewards`, `calculation.rs:107`):
  vote/commission accounts are paid **immediately** (`store_commission_accounts_partitioned`,
  `calculation.rs:271`); the **`EpochRewards` sysvar is created** with `active=true`
  (`calculation.rs:135`, `sysvar.rs:24`). Stake rewards are NOT paid yet.
- **Subsequent blocks** (`distribute_partitioned_epoch_rewards`, runs every block,
  `distribution.rs:45`): one **partition** of stake accounts per block, indexed by
  **block height** — `partition_index = block_height − distribution_starting_block_height`
  (`distribution.rs:110`), where `distribution_starting_block_height = block_height +
  REWARD_CALCULATION_NUM_BLOCKS` and that const is **1** (`mod.rs:28`). Because skipped
  slots don't advance block height, the spread lands on *produced blocks*, not
  contiguous slots — bm's running `block_height` (see backbone refactor) must be exact.
- **`num_partitions = get_reward_distribution_num_blocks`** = `div_ceil(num_rewards,
  4096)` clamped to `1..=slots_per_epoch/10` (`mod.rs:394-413`,
  `stake_account_stores_per_block = 4096`). Partition assignment is **SipHasher13
  (`EpochRewardsHasher`) seeded on `parent_blockhash`** (`epoch_rewards_hasher.rs`) —
  a bias-free modulo; must match bit-for-bit.
- **`EpochRewards` sysvar lifecycle**: created active (first block) → `distributed_rewards`
  updated each partition (`sysvar.rs:56`) → **deactivated (`active=false`), NOT removed**,
  at the end (`set_epoch_rewards_sysvar_to_inactive`, `sysvar.rs:76`). Each transition
  is a normal sysvar store the lattice must fold.
- **Reward math**: inflation `validator_rewards = validator_rate × capitalization ×
  epoch_duration_in_years` (f64, `bank.rs:2527`, truncation must match) → points
  (`calculate_reward_points_partitioned`, `calculation.rs:650`) → per-stake
  `redeem_rewards` with a **one-epoch-delayed commission in basis points**
  (`calculation.rs:476-491`). Requires the running `capitalization` and `slots_per_year`.

### E3 — Feature-activation writes + builtins

Activating a feature writes its account (`activated_at = slot`, bank-hash-affecting,
`bank.rs:5646-5657`) and (de)registers builtins. Port
**`compute_and_apply_new_feature_activations`** (`bank.rs:5640`) faithfully. Beyond
the feature account itself, `apply_new_builtin_program_feature_transitions`
(`bank.rs:5780`) **writes builtin program accounts** and, for core-BPF migrations
(`migrate_builtin_to_core_bpf`, `bank.rs:5804`), **removes the builtin + writes the
BPF program & programdata accounts** — all bank-hash-affecting — plus precompile adds
(`add_precompile`) and feature-gated `update_rent`/inflation changes. The SVM
processor's builtin registry must be (de)registered to match, or *every subsequent
slot* diverges. Higher-risk than a single account write.

### E4 — Multi-epoch stakes recompute (warmup/cooldown)

Recompute the epoch stake distribution from stake/vote accounts at each boundary for
N+2+ leader schedules + `epoch_stakes` — byte-exact warmup/cooldown. This is what
lifts "one boundary" to "arbitrary epochs."

### E5 — Validation — **IN PROGRESS**

Host soak across ≥1 real epoch boundary: `mismatched=0` through the crossing, holds
the tip. A fresh cold-start live soak to the **998→999** boundary is running with
correct capitalization (no override); `mismatched=0` held across ~132k+ approach
slots, and it survived a mid-soak Jito-proxy crash on repair-only. The crossing itself
is the last datum. Report:
`docs/reports/2026-07-08-epoch-boundary-live-soak.md`.

## Fidelity discipline

Per CLAUDE.md. Every epoch-boundary mechanism is a verbatim agave port with
`file:line` citations; the vote oracle stays the arbiter (a reconciled mismatch is
fatal); no approximate reward math or stakes shuffle. The clean-halt (`wip-replay`)
remains the fallback for any epoch bm cannot yet handle correctly.

## Open risks

- **Rewards ordering + math** (E2) is the highest-risk fidelity surface: partitioned
  distribution touches many accounts across many *blocks* in a specific order, with
  f64 inflation math, a one-epoch-delayed bps commission, and SipHasher13 partition
  assignment — all of which must be bit-exact.
- **Running capitalization + block_height** (backbone): silent since bm never tracked
  them. A drift in either is invisible until the rewards boundary, where it becomes a
  bank-hash mismatch. Must be exact from the snapshot seed onward, and `block_height`
  must count produced blocks (not slots — skipped slots don't advance it). **This bit
  the `EpochRewards` sysvar** — the `distribution_starting_block_height` off-by-one
  (bm's finalize-time increment vs agave's construction-time increment) — resolved in
  E2 (`edadabd`). Capitalization is exact on a **fresh** run; a *resumed* pre-Phase-0
  store mis-seeds it from a stale manifest (~2.2e-6 pool scaling), so validation uses
  fresh cold-starts.
- **Warmup/cooldown stakes recompute** (E4): a subtly-wrong effective-stake → wrong
  leader shuffle → total sigverify failure (loud, at least). Thread the correct
  `new_rate_activation_epoch` (from `reduce_stake_warmup_cooldown`).
- **Feature activations mid-run**: a feature that activates at the boundary can change
  execution semantics for *all* subsequent slots — must match agave's activation slot
  exactly. Builtin/core-BPF migrations also write program + programdata accounts and
  must (de)register in the SVM processor, or execution diverges thereafter.
