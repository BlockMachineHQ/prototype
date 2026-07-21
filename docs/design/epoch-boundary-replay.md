# Epoch-boundary replay: crossing epochs with a bit-faithful bank hash

> **IMPLEMENTATION UPDATE (2026-07-15) — integrated in `wip` under an explicit
> early-integration override, not live validation.** `wip` now carries the shared epoch catalog, real E+1
> SVM stake callbacks, extraction-time full-stake capture, replay-maintained
> StakesCache, sparse cache-history checkpoints, active reward reconstruction,
> Agave-ordered `StakeHistory`, and content-addressed N+2+ frozen artifacts.
> The feed attempts only a selected produced boundary child. Missing preflight
> state/context and unsupported pending feature/VAT/custom-commission/Alpenglow
> transitions clean-halt before block take; already-active Alpenglow, VAT, or
> custom-commission refuse at construction, while publication/integrity and unsupported reward
> failures are fatal. The 249-test deterministic workspace gate passes, but **no
> boundary bank hash has matched on this candidate yet**. Live publication prunes
> active generated state to Agave's five-epoch window; startup/restored raw-map
> normalization remains non-blocking Backlog #31. The historical findings below remain evidence; claims that
> `StakeHistory` was the only divergence cause remain unproven until fresh live
> N→N+1 plus N+1→N+2/restart runs reconcile exactly.

> **UPDATE (2026-07-13) — first boundary-bank-hash validation found the missing
> `StakeHistory` write.** The 1000→1001 attempt reached slot `432432000`, computed
> the boundary slot's bank hash, and halted fatally with a mismatch. Root cause: BM
> reads `StakeHistory` for reward math (`driver.rs`) but never writes the boundary
> `StakeHistory` sysvar account. Agave writes it at every epoch boundary via
> `Bank::update_stake_history` (`runtime/src/bank.rs:2512-2523`), fed by
> `Stakes::calculate_activated_stake` / `activate_epoch` (`runtime/src/stakes.rs`).
> The halt was correct fail-loud behavior. It also changes prioritization: the next
> line is **not more epoch implementation immediately**. First stabilize
> `wip-core`, the plain confirmed replay substrate; then branch `wip-epoch` from a
> soaked core to port `StakeHistory`, audit every boundary account write, and retry.
>
> **Rebased onto the 4.1.1 baseline and PROMOTED to `wip` (2026-07-09).** The epoch
> line (E0–E2) was rebased off `wip-replay-epoch` onto the agave-4.1.1 `wip` baseline as
> `wip-replay-epoch-41`, fast-forwarded into `wip`, and its lineage branches deleted. The
> two TEMP commits from the old line (the `BM_POOL_OVERRIDE` fixture crutch + the
> `StoredStateV1` resume shim) were **dropped** in the rebase — the running capitalization
> is now exact by construction from a fresh manifest. **E2b LANDED (`a429527`)** after
> the rebase: the prior-epoch
> commission snapshot now feeds the reward split (steps (1)–(3) below are implemented —
> `ManifestEpochSource` sources per-vote-pubkey commission from the manifest's
> `versioned_epoch_stakes`; the E2 guard now halts only if the manifest lacks epoch
> stakes for the rewarded epoch). The later 1000→1001 crossing reached the first
> actual boundary hash and exposed the missing `StakeHistory` write instead of an E2b
> provenance issue.
> The 998→999 detail below is the original 4.0-beta.7 validation, retained as history.
>
> **Status: E1 LANDED + live-validated; E2 rewards LANDED incl. E2b
> (`delay_commission_updates` snapshot, `a429527`) — but the first live boundary-hash
> validation halted on missing `StakeHistory`.** The remaining big 1:1 gap
> (audit gap #4). `bm` was bit-faithful **only within the snapshot epoch** and **halted
> cleanly** at the first slot of a new epoch (`ReplayDriver::epoch_beyond_support` + the
> feed's clean-halt, landed on `wip-replay`). This line makes replay **cross epoch
> boundaries** keeping `mismatched=0`. **E1 (cross-the-boundary ingest + advance) is
> landed and live-validated:** the 2026-07-08 host soak crossed **998→999** —
> `advanced replay across the epoch boundary` succeeded, `mismatched=0`. **E2
> (partitioned epoch rewards) is landed but did NOT complete the crossing:** the reward
> calc at the first 999 slot hit the E2 fail-loud guard because **`delay_commission_updates`
> is active at epoch 999** (the "feature activates at the boundary" risk, realized — see
> E2b below and `docs/reports/2026-07-08-epoch-boundary-live-soak.md`). bm halted loud
> at `431,567,999` with `mismatched=0` (no divergence — the discipline working).
> **E2b has since landed (`a429527`)**; remaining: the 999+ crossing validation, E3
> (feature-activation writes), E4 (multi-epoch stakes recompute, for N+2+). Scope
> decision: **full multi-epoch** (not just a single N→N+1 boundary).
>
> **Fixture learning (2026-07-08):** a static `state.bin` backup is **not** a durable
> pre-boundary fixture — the bounded-delta store unlinks drained segments *during
> replay*, so a restored `state.bin` references deleted segment files (`Segment::open`
> ENOENT, `delta.rs:608`), and an old boundary drifts out of repair range. The durable
> validation path is a **fresh cold-start live soak to the next boundary**.
>
> **Audit corrections (2026-07-13,
> `../reports/2026-07-13-full-implementation-audit.md`, P0-6).** **No
> epoch-boundary bank hash has ever matched** — 998→999 validated E1 ingest only
> (it halted at the E2b guard before computing any epoch-999 hash), and 1000→1001
> mismatched on `StakeHistory`. Treat `StakeHistory` as the *single known* cause,
> not the proven-only cause, until a full boundary write-set audit passes. Beyond
> it, three confirmed defects: **(B)** `advance_epoch` rotates only driver-internal
> state — the **oracle**, **fork choice**, and **gossip-tip estimator** keep the
> startup epoch's stakes (wrong weights + denominator after a boundary — a
> protocol-safety issue), the SVM epoch-stake callbacks return zero-valued trait
> defaults, and the driver's `epoch_total_stake` uses the leader-schedule epoch's
> map where Agave uses `epoch_stakes[E+1]`. **(C)** the advance fires only inside
> the 180 s wedge branch, which requires a non-empty completion buffer — at a
> boundary with an empty buffer, next-epoch shreds fail sigverify and the condition
> never becomes true (circular wait; 1000→1001 avoided it only via stale buffered
> hints). Also: active partitioned rewards do **not** survive resume
> (`RewardStatus` always resets to `Inactive`), and legacy checkpoints without
> `running_state` silently fall back to snapshot capitalization/block-height.

## Historical failure mode (why it wedged live)

The 2026-07-06 S1+S2 soak ran the full length of the snapshot epoch (997) and
stalled at the first slot of epoch 998 — the first time a soak crossed a boundary.
Root cause: everything **epoch-scoped** is frozen once at `ReplayDriver::new`, so at
the boundary two independent things break:

1. **Ingest breaks first.** The leader schedule (`SlotPubkeys`) is built only for the
   snapshot epoch (`bin/bm/src/main.rs:910`, `leaders::build_from_epoch_stakes`). The
   next epoch's shreds are signed by the next epoch's leaders, so **shred sigverify
   rejects them all** (`repair sigverify_failed` climbs, nothing inserts). Replay
   can't even *see* the next epoch's blocks.

2. **The bank hash would break even if ingested.** The original line did not
   apply epoch-boundary account writes, chiefly **partitioned epoch rewards** and
   **feature activation**, so the first new-epoch slot's accounts-delta lattice
   would diverge. Rewards depend on **running capitalization** and are distributed
   by **block height** (see below); the current candidate maintains both, while
   unsupported feature transitions remain guarded.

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

The original line also lacked **two pieces of running state**. The current
candidate seeds both from the manifest (or mandatory schema-v8 `running_state`)
and updates them *every replayed slot*, not just at the boundary:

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
program + programdata accounts), `EpochRewards`/`StakeHistory`/`Clock` sysvars. The
1000→1001 mismatch proved that `StakeHistory` is not optional future polish — it is
the first missing write that prevents a boundary bank hash from matching.

## 1000→1001 RCA — missing StakeHistory sysvar write

The first boundary slot whose bank hash BM computed was `432432000` (1000→1001). It
halted with a reconciled bank-hash mismatch. The single known missing write is the
`StakeHistory` sysvar account.

Agave ordering:

1. `Bank::new_from_parent` calls `process_new_epoch` at the first slot of a new epoch.
2. `process_new_epoch` calls `compute_new_epoch_caches_and_rewards`.
3. `compute_new_epoch_caches_and_rewards` calls `Stakes::calculate_activated_stake`,
   which sums effective/activating/deactivating stake across live delegations and
   returns an updated `StakeHistory`.
4. `process_new_epoch` calls `stakes_cache.activate_epoch` with that updated history.
5. `new_from_parent` then calls `update_stake_history(Some(parent.epoch()))` before
   transaction execution, storing the `StakeHistory` sysvar account.

The historical 1000→1001 line performed reward math using the old
`StakeHistory` but had no equivalent boundary write. The current candidate now
computes, stores, and lattice-folds the boundary `StakeHistory` before transaction
execution; that fix has deterministic coverage but no live exact match.

Ruled out in the run:

- Feature activations: mainnet activated zero features at `432432000`; the pending
  feature accounts observed were old inert accounts.
- E2b commission snapshot provenance: the manifest's frozen `versioned_epoch_stakes`
  source matched the intended delayed-commission inputs.
- Stake-reward distribution writes: they do not land in the boundary slot's hash.

Collateral findings for the future epoch line:

- Next-epoch shreds failed sigverify for roughly 180 s until the wedge-timeout path
  fired `advance_epoch`; epoch sigverify extension should be tip-triggered before a
  retry.
- A diverged boundary slot can be sealed and later discovered by the oracle, so fatal
  mismatch handling must not persist it as a clean checkpoint.
- Agave loads current commission accounts before storing commission rewards; BM's
  boundary commission write path must be audited byte-exact before retry.

## Stakes sourcing — the multi-epoch invariant

- **N+1 (the first boundary) is manifest-assisted.** The snapshot manifest's
  `epoch_vote_stakes: HashMap<Epoch, …>` (manifest.rs:43) carries the bank's full
  `epoch_stakes` map — **at most 5 epochs, normally keyed `[N-3 … N+1]`**
  (`MAX_LEADER_SCHEDULE_STAKES = 5`, agave `bank.rs:243`), including N+1 when
  that frozen schedule is present. agave freezes
  epoch N+1's leader-schedule stakes at the *start* of epoch N (`update_epoch_stakes`
  insert-if-absent, `bank.rs:2337`), so N+1's stakes are already present. bm just
  now builds every available current/future schedule and extends sigverify at
  boundaries. The N→N+1 leader schedule needs **no recompute**.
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
fail-loud guard: `stake_minimum_delegation_for_rewards` remains unsupported;
`delay_commission_updates` is implemented by E2b below.

> **LIVE RESULT (2026-07-08):** the guard **fired** at the first slot of epoch 999
> (`431,568,000`, `driver.rs:932`) — **`delay_commission_updates` is active at 999**, so
> the reward split would use the prior-epoch commission snapshot bm doesn't source.
> `stake_minimum_delegation_for_rewards` was correctly off (`num_partitions=304` ==
> on-chain), but the pre-soak "both inactive" reading was wrong for the boundary. bm
> halted loud, `mismatched=0`. **E2 cannot complete the 998→999 reward crossing until
> E2b (below) is ported.** This is the intended behavior — fail loud, not diverge — but
> it means the reward-math fidelity (points, inflation pool, partition hashing) is
> **not yet validated end-to-end** on a real boundary.

### E2b — `delay_commission_updates`: prior-epoch commission snapshot — **LANDED (`a429527`)**

> Steps (1)–(3) below are implemented: the per-vote-pubkey commission snapshot with the
> `snapshot → rewarded → live` fallback, the `begin_partitioned_rewards` lookup, and the
> guard replacement (the guard now fires only when the manifest lacks epoch stakes for
> the rewarded epoch). The later live boundary-hash attempt got past this guard and
> exposed the missing `StakeHistory` write instead; E2b provenance was not the observed
> divergence cause.
> The plan text is retained below as the port's specification.

`delay_commission_updates` (feature `76dHtohc2s5dR3ahJyBxs7eJJVipFkaPdih9CLgTTb4B`,
`feature-set/src/lib.rs:1369`; active mainnet epoch 999+) changes **only which vote
account's `commission_bps` splits the stake reward** between the voter (commission) and
its delegators. The reward *math* (`redeem_rewards` over `DelegatedVoteState`) still uses
the **live** vote state (`calculation.rs:507`); only the commission source moves.

**Exact agave mechanism** (`runtime/src/bank/partitioned_epoch_rewards/`):
- Read once at `calculation.rs:557` (`feature_snapshot.delay_commission_updates`), threaded
  into `redeem_delegation_rewards` (`calculation.rs:588`), branched at `calculation.rs:487`.
- **Inactive:** `commission_bps` from the **live** `distribution_epoch_vote_accounts`
  (vote account at the boundary) — `calculation.rs:498-501`.
- **Active:** `commission_bps` from a **lagged snapshot** with a 3-step fallback —
  `snapshot_epoch_vote_accounts` → `rewarded_epoch_vote_accounts` → live `vote_state`
  (`calculation.rs:487-492`).
- The snapshots are the cached epoch-stakes `VoteAccounts` maps, built in
  `Bank::get_cached_vote_accounts` (`bank.rs:1659-1681`): `snapshot_epoch_vote_accounts =
  epoch_stakes(rewarded_epoch).stakes().vote_accounts()` (= vote state at the **start of
  epoch `rewarded_epoch−1`**), `rewarded_epoch_vote_accounts = epoch_stakes(rewarded_epoch+1)`
  (= start of `rewarded_epoch`). NOT a sysvar, not recomputed — the standard `EpochStakes`
  cache carried in the snapshot manifest.
- `commission_rate_in_basis_points` selects `inflation_rewards_commission()` vs
  `commission()*100` (`calculation.rs:493-497`) — bm already gates this (`driver.rs:944`).

**Epoch indexing (999→1000):** `rewarded_epoch = 999`, `self.epoch() = 1000`, so the
commission used is `epoch_stakes(999)` = vote state at the start of **epoch 998**.

**bm port (data is already in hand):** the epoch source already retains the full vote
account per epoch — `epoch_vote_stakes: HashMap<u64, Vec<(Pubkey, u64, AccountSharedData)>>`
(`bin/bm/src/main.rs:916`), and agave's `EpochStakes.vote_accounts()` carry the full vote
account (commission included). So E2b is: (1) expose a per-vote-pubkey commission snapshot
for a given epoch from `epoch_vote_stakes` (parse `commission`/`inflation_rewards_commission`
via `VoteStateView`), with the `snapshot(rewarded_epoch) → rewarded(rewarded_epoch+1) → live`
fallback; (2) in `begin_partitioned_rewards`, when `delay_commission_updates` is active,
look up `commission_bps` from that snapshot instead of the live `vsv` (`driver.rs:994`);
(3) **replace the E2 fail-loud guard** (`driver.rs:922`) with the lookup. Keep the guard's
spirit for E4 (see below).

**Data-availability check (do first):** confirm the manifest's `epoch_vote_stakes` contains
`rewarded_epoch` (=999 for the 999→1000 crossing — the start-of-998 snapshot). Snapshots
carry a bounded window of `EpochStakes`; if `epoch_stakes(rewarded_epoch)` is absent the
fallback to `epoch_stakes(rewarded_epoch+1)` applies, and if *both* are absent E2b is
blocked pending an E4-style stakes source. For a **second** boundary crossed after
`advance_epoch` (N+2), the original manifest will NOT carry that epoch's snapshot — that is
the E4 recompute concern, not E2b.

Severity (pre-port): **blocked the 999→1000 (and every later) boundary bit-faithful
crossing**. The `a429527` port resolved the guard/provenance issue; the next live
boundary attempt then exposed the separate missing `StakeHistory` write.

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

### E3 — Feature-activation writes + builtins — **GUARDED, NOT IMPLEMENTED**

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

**2026-07-20 addendum — the live 1004→1005 boundary hit exactly this guard,
and the minimal E3 slice is now scoped.** The `wip @ 509a5b1` promotion soak
reached `434160000` with `mismatched=0` and the preflight refused a single
pending feature, `discard_unexpected_data_complete_shreds`
(`disCA4e…`, agave `feature-set/src/lib.rs:1394`) →
clean halt at `434159999`, RC=0, resumable checkpoint
([evidence](../reports/2026-07-20-wip-cold-soak-epoch-1004-boundary-halt.md)).
Findings against agave 4.1.2 (`Bank::compute_and_apply_new_feature_activations`,
`runtime/src/bank.rs:5586`):

- The **generic write** (bank.rs:5592-5603) — load the gate account,
  `feature.activated_at = Some(boundary_slot)`, `store_account` — applies to
  *every* activating feature and is hashed into the boundary block. bm's
  `advance_epoch` performs **no** feature-gate account write today (the
  driver.rs "Phase 3" comment is aspirational; the preflight bails first), so
  even a behaviorally irrelevant feature blocks a bit-exact crossing.
- `discard_unexpected_data_complete_shreds` is referenced **only** in the agave
  shred layer (`ledger/src/shred/filter.rs`, `ledger/src/blockstore.rs`) and
  appears in **none** of the special-migration paths (rent gates, inflation,
  builtin transitions, p-token replacement, bpf-stake upgrade, cost-limit
  raise). For it, the generic write is the *complete* transition.

**Minimal E3 slice (backlog #32), fail-closed for everything else:** a vetted
`NON_MIGRATION_PENDING_FEATURES` allowlist (first entry: this feature, with the
citations above) + a faithful port of the generic write, staged into the
boundary slot's overlay commit so `mix_slot_delta` folds it (lattice parent =
the pre-write gate account, via the existing non-SVM `store.get` fallback).
`advance_epoch` refuses as today if any pending feature is off-list, and
asserts that no allowlisted feature appears in a special-migration path. The
full E3 (builtin/core-BPF/precompile/rent/inflation transitions) remains
guarded and unimplemented. Proof path: resume the preserved `434159999` store,
repair-backfill, and reconcile the live boundary block exactly.

### E4 — StakeHistory + multi-epoch stakes recompute — **IMPLEMENTED CANDIDATE; NOT LIVE-MATCHED**

The candidate computes the just-ended epoch's `StakeActivationStatus`, adds it
to `StakeHistory`, stores the sysvar in the boundary slot, activates the
replay-side stake cache, and recomputes N+2+ frozen stakes and leader schedules
from maintained stake/vote accounts with the feature-selected warmup/cooldown
rate. Item 28 covers straight-through versus clean-restart determinism across two
synthetic boundaries. A live exact boundary match remains the acceptance gate.

### E5 — Validation — **DETERMINISTIC RESTART PASS; LIVE EXACT MATCH PENDING**

Host soak to the **998→999** boundary (2026-07-08): `mismatched=0` held across ~132k+
approach slots and through the E1 advance into epoch 999; it survived a mid-soak
Jito-proxy crash on repair-only. **The crossing then halted at the E2 guard** —
`delay_commission_updates` active at 999 (see E2b) — with `mismatched=0` (no
divergence). So E1 is live-validated. A later 1000→1001 run got past the E2b guard and
computed the first boundary hash; that run halted on the missing `StakeHistory` sysvar
write described above. The guarded successor is now integrated in `wip`; its next
validation target is an exact live N→N+1 match followed by an N+1→N+2/restart
match. Report:
`docs/reports/2026-07-08-epoch-boundary-live-soak.md` plus the 2026-07-13 core plan.

**Deterministic coverage (item 28, landed `3bc4625`):** the integrated
N→N+1→restart→N+2 boundary test (`bin/bm/src/boundary_test.rs`) now covers the
full offline boundary lifecycle — 32-slot epochs over a fabricated real base +
v2 stake-capture sidecar, both legs through the production `init_replay` /
`attach_epoch_source` / feed `replay_slot` seams; byte-identical bank hashes
between a straight-through run and one restarted post-boundary (partitioned
rewards ACTIVE, exercising `restore_partitioned_rewards_if_active`) and again
mid-epoch; the second crossing consumes GENERATED, artifact-restored stakes
(the 1000→1001 `StakeHistory` regression class). This closes the deterministic
gap before a live boundary attempt; it does NOT substitute for one — no
boundary bank hash has matched live (P0-6), and unclean-restart fault
injection stays with promotion gate #2.

## Fidelity discipline

Per CLAUDE.md. Every epoch-boundary mechanism is a verbatim agave port with
`file:line` citations; the vote oracle stays the arbiter (a reconciled mismatch is
fatal); no approximate reward math or stakes shuffle. The clean-halt applies
only to unsupported or missing boundary preflight inputs before block
take; publication/integrity/reward failures and reconciled mismatches remain fatal.

## Open risks

- **Rewards ordering + math** (E2) is the highest-risk fidelity surface: partitioned
  distribution touches many accounts across many *blocks* in a specific order, with
  f64 inflation math, a one-epoch-delayed bps commission, and SipHasher13 partition
  assignment — all of which must be bit-exact.
- **Running capitalization + block_height** (backbone): the original line did not
  track them. The candidate seeds them from the manifest or mandatory schema-v8
  `running_state` and maintains them per produced block/slot. A drift in either
  remains invisible until the rewards boundary, where it becomes a bank-hash
  mismatch; `block_height` must count produced blocks, not slots. **This bit
  the `EpochRewards` sysvar** — the `distribution_starting_block_height` off-by-one
  (bm's finalize-time increment vs agave's construction-time increment) — resolved in
  E2 (`edadabd`). Schema-v8 resumes require exact persisted running state;
  incompatible older state is refused rather than reseeded from the manifest.
- **Warmup/cooldown stakes recompute** (E4): a subtly-wrong effective-stake → wrong
  leader shuffle → total sigverify failure (loud, at least). Thread the correct
  `new_rate_activation_epoch` (from `reduce_stake_warmup_cooldown`).
- **StakeHistory sysvar write** (E4 P0): its absence caused the first
  boundary-bank-hash mismatch at 1000→1001. The guarded candidate now generates
  it before boundary-slot transaction execution and folds it through the normal
  accounts lattice path, but that fix remains live-unvalidated.
- **Feature activations mid-run** — **OBSERVED, not hypothetical.** At 998→999,
  `delay_commission_updates` activated and changed the reward-commission path, halting
  the crossing at the E2 guard (2026-07-08). A feature that activates at the boundary can
  change execution semantics for *all* subsequent slots — must match agave's activation
  slot exactly, and the authoritative source is the **on-store feature accounts** bm
  reconstructs (`active_feature_set` at the epoch's first slot), NOT an external
  `solana feature status` CLI read (which missed this one pre-soak). Builtin/core-BPF
  migrations also write program + programdata accounts and must (de)register in the SVM
  processor, or execution diverges thereafter.
