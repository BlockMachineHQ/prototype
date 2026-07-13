# Live soak: crossing an epoch boundary (998→999) — E1 advance validated, E2 rewards blocked by an active `delay_commission_updates` (2026-07-08)

> **Historical (pre-4.1.1).** This run was on the 4.0.0-beta.7 `wip-replay-epoch` line,
> before the epoch line was rebased onto the agave-4.1.1 baseline and promoted to `wip`
> (2026-07-09). The `BM_POOL_OVERRIDE` knob and `partitioned-reward inputs` diagnostics
> referenced here were **removed** in that rebase (the two TEMP commits were dropped);
> running capitalization is now exact by construction. The findings (E1 validated, E2
> blocked by an active `delay_commission_updates`) still hold. Later 4.1.1 boundary
> attempts moved past that guard and exposed a different missing write: the
> `StakeHistory` sysvar at the 1000→1001 boundary. See
> `docs/reports/2026-07-13-core-before-epoch-plan.md` for the current disposition.

The E5 validation for the `wip-replay-epoch` line (`docs/design/epoch-boundary-replay.md`):
a fresh cold-start host soak riding live mainnet to the **998→999 epoch boundary**
(slot `431,568,000`), to prove partitioned epoch rewards reproduce agave's boundary
bank hash bit-for-bit (`mismatched=0`), with **correct running capitalization on a
fresh run** (no override) so the inflation reward pool is exact.

> **Status: CROSSING REACHED — BLOCKED at the first epoch-999 slot.** Replay advanced
> into epoch 999 (`advance_epoch` succeeded) and then **hard-stopped on the E2 fail-loud
> guard**: `delay_commission_updates` is **active at epoch 999** (contradicting the
> pre-soak analysis in §2/§3 below, which the live run **falsified**), so
> `begin_partitioned_rewards` refused to compute a would-be-divergent reward split.
> `mismatched=0` held the whole way — bm halted **before** emitting any epoch-999 bank
> hash. This is the discipline working (fail loud, not silent divergence), **not** a
> clean crossing. See "Boundary crossing" below; the reward-crossing goal is now blocked
> on porting `delay_commission_updates` (`calculation.rs:545`).

## Setup

- **Host:** `ssh snapshot` (152.53.86.48), Debian — **12 vCPU / 31 GiB RAM**, no swap.
- **Build:** `wip-replay-epoch @ edadabd` (off-by-one fix, below). The soak binary is
  this exact commit.
- **Bootstrap:** fresh **cold-start streaming extract** (no archive on disk),
  snapshot slot `431,377,133` → base `bank_slot 431,422,829` (epoch 998,
  ~469k append-vecs, ~1.13 B accounts).
- **Ingress:** Jito ShredStream loopback (`--ingress jito --jito-bind 127.0.0.1:8001`),
  `GOSSIP_HOST=152.53.86.48:8002`; steady-state repair coexisting.
- **Read cache:** `REPLAY_READ_CACHE_BYTES=8 GiB` (8589934592).
- **No `BM_POOL_OVERRIDE`** — capitalization is tracked from the fresh manifest seed,
  so the inflation pool is exact by construction (the override was a fixture-only
  crutch; see "The fixture-corruption pivot").
- **Target boundary:** 998→999 at slot `431,568,000` (~146k slots ahead of the
  cold-start tip; the crossing is **cluster-production-gated**, ~16 h wall-clock).
- **Clocks:** all times UTC.

## Engineering that got here

Three things had to be right before the soak could be trusted to prove anything.

### 1. The `distribution_starting_block_height` off-by-one (the masked second bug)

agave sets `distribution_starting_block_height = self.block_height() +
REWARD_CALCULATION_NUM_BLOCKS` (`partitioned_epoch_rewards/calculation.rs:118`,
`REWARD_CALCULATION_NUM_BLOCKS == 1`, `mod.rs:28`), where `self` is the **boundary
bank**, whose `block_height` was already incremented at `new_from_parent`
construction (= parent + 1). **bm increments `block_height` at *finalize*** (after a
slot executes), so during the pre-execution `begin_partitioned_rewards` hook bm's
counter still holds the *parent's* height — bm was computing `block_height() + 1`
(one too low). Because the `EpochRewards` sysvar is **hashed into the boundary bank
hash**, this diverged.

Fix (`driver.rs`): treat `block_height() + 1` as the canonical current-bank height in
both `begin` (the sysvar value) and `distribute` (the trigger + `partition_index`),
matching agave `calculation.rs:118` / `distribution.rs:55`. The distribution *timing*
was already correct (bm's convention is uniformly one-behind); only the hashed sysvar
field was wrong. This was exactly the "running `block_height` must be exact" open risk
called out in the design doc — now closed.

### 2. Fail-loud guard for unported reward feature-gates

Two agave reward features change which stakes earn rewards / which commission value is
used, and neither is ported: `stake_minimum_delegation_for_rewards`
(`filter_stake_delegations`, `calculation.rs:379`) and `delay_commission_updates`
(prior-epoch commission snapshot, `calculation.rs:545`). Per fidelity discipline,
`begin_partitioned_rewards` `assert!`s both are inactive rather than silently diverging
— if either activates, bm halts loud (these are the remaining reward-calc port).

> **CORRECTION (live run, 2026-07-08 10:09):** the pre-soak claim that both were
> inactive was **wrong for the 998→999 boundary**. `stake_minimum_delegation_for_rewards`
> was correctly off (`num_partitions = 304` == on-chain implies the full *unfiltered*
> stake set: `div_ceil(1,244,652 rewards, 4096) = 304`; the min-delegation filter would
> have dropped hundreds of thousands of sub-1-SOL stakes and broken that count). But
> **`delay_commission_updates` is ACTIVE at epoch 999** — the reward calc runs at the
> *first slot of 999* (`431,568,000`) and reads the feature set *as of that slot*, where
> it is on. The guard fired exactly as designed (`driver.rs:932` panic → fatal halt),
> `mismatched=0`. This is the "expected to kill bm — feature gate activation" case, and
> it makes the prior-epoch commission snapshot a **mandatory** port for the crossing (see
> Follow-ups).

### 3. Bit-exactness verifications

- **`EpochRewards` sysvar layout**: `size_of()` = `serialized_size(default)` = **81
  bytes**, and the value serializes to 81 too, so `data_len = 81` (agave
  `create_account_with_fields`, solana-account). Lamports = `rent.minimum_balance(81)`
  (inherited-then-rent-adjusted; unchanged on mainnet where the sysvar already exists).
  Owner = sysvar id. `rent_epoch` is **excluded from the accounts lattice**
  (`bankhash.rs:24`, matching agave `lt_hash_account`), so it can't affect the hash.
- **Reward-write lattice folding**: `begin`/`distribute` writes go through
  `apply_writes`, which captures each pubkey's pre-slot value into `slot_initial` and
  post into `slot_final`, folded once at freeze (`mix_slot_delta`) — the boundary
  slot's bank hash includes the commission credits + sysvar create + partition credits.
- ~~**No pending feature activations at epoch 999**~~ — **FALSIFIED by the live run.**
  The pre-soak `solana feature status` read ("every inactive feature at Activation Slot:
  NA") missed `delay_commission_updates`, which is active as of the first slot of epoch
  999 and changed the reward-commission path. The reconstructed `active_feature_set` at
  slot `431,568,000` is the ground truth, and it disagreed with the pre-soak CLI read —
  a reminder that the on-store feature accounts (what bm reconstructs), not an external
  CLI snapshot, are authoritative for what activates.

## The fixture-corruption pivot

The original plan validated against a *frozen* epoch-997 store parked 2 slots before
the 997→998 boundary. That fixture proved **single-use and unrecoverable**, which
reframed the whole validation approach:

- The bounded-delta store **unlinks drained segments during replay**, not just at
  persist. A run that crosses the boundary mutates/unlinks segments the backed-up
  `state.bin` references, so restoring that `state.bin` fails at open —
  `Segment::open` ENOENT (`delta.rs:608`) — because it points at deleted segment
  files. A `state.bin` backup is **not** a self-consistent store snapshot without the
  matching `delta/` segment set.
- The 997→998 boundary also **drifted out of repair range** as the cluster advanced
  (~213k slots back by the time we retried, past the demonstrated ~78–100k reach).

Conclusion: a static `state.bin` backup is not a durable fixture. The durable path is
a **fresh cold-start live soak to the next boundary** — correct capitalization (fresh
manifest seed), live shreds, oracle-validated per slot. That is this run. (A resumed
pre-Phase-0 store also mis-seeds the running capitalization from a stale manifest,
scaling the pool by ~2.2e-6 — a resume-only artifact, absent on a fresh run.)

## Soak results (approach phase — ongoing)

**Fidelity held absolutely: `bm_bankhash_mismatched_total = 0` across all 449
oracle-reconciled status samples (~132,963 slots), and counting.**

| UTC | replay slot | lag | slots/s | to boundary |
| --- | --- | --- | --- | --- |
| 18:08 (start) | 431,425,699 | 685 | 2.81 | 142,301 |
| 22:06 | 431,459,607 | 1,953 | 2.26 | 108,393 |
| 00:46 | 431,485,148 | 20 | 2.62 | 82,852 |
| 02:06 | 431,496,994 | 2 | 3.40 | 71,006 |
| 06:06 | 431,532,485 | 25 | 2.62 | 35,515 |
| 07:26 | 431,544,383 | 0 | 2.57 | 23,617 |
| 09:05 | 431,558,906 | 0 | 2.42 | 9,094 |

Lag sat mostly at 0–60 with two mild traffic excursions (~1,950 peak) that recovered
on their own — no spiral. Throughput at `lag=0` tracks cluster pace (~2.5/s) because
steady-state tip-following is cluster-capped; the 8 GiB cache's headroom (replay can
do ~3.4/s) is what keeps lag pinned near zero through heavy regions.

### Unplanned resilience: Jito died, repair-only held the tip

Mid-soak the external Jito ShredStream proxy **crashed** (process + tmux session
gone). Replay never faltered: **repair-only carried the chain and held `lag ≈ 0`** for
hours (the 00:46–06:06 rows above are all `lag` 2–54 with Jito down) until the proxy
was restarted. An unplanned repeat of the 2026-07-05 repair-only result — total
primary-ingress loss, and both fidelity and liveness held.

### Read-cache ceiling — and the *actual* next lever

The base read cache plateaus at **~90% hit** (recent-interval; cumulative ~85% drags
in cold-start warm-up) with **`evicts = 0`** — i.e. it is **not capacity-bound**;
raising the budget past 8 GiB does nothing. But the residual ~10% is **not all
compulsory**. It splits into:

1. **Irreducible compulsory first-touch** — the long tail of accounts read exactly
   once (a one-shot token account, a fresh PDA, an ALT). No cache size helps.
2. **Reducible write-invalidation re-reads** — `stage_commit` calls `cache.remove(pk)`
   on every write (`overlay.rs:227`), and after the hot entry flushes, the next read is
   a forced miss that re-reads from the durable store (delta/base mmap) and
   re-deserializes. For frequently-written hot accounts this is a *self-inflicted*
   miss, not a compulsory one.

**The next lever is therefore the write path, not more cache RAM** — this soak is where
the distinction (compulsory vs. self-inflicted misses) became measurable. **This landed
during the run** as `c1b440a` (read-cache warm hand-off), but as *seed-on-eviction*
rather than write-through-on-commit: while an account is hot the overlay map already
shadows the cache, so storing at commit is redundant — the only miss worth eliminating
is the one *after* the hot entry is flushed and evicted, at which point the durable value
(== `base.get`) is handed straight into the cache. See "Write-path … rode along" below;
its seed path was not exercised this run (hot never reached the 1M eviction threshold).

### `load_fraction` is normal; repair is not the cost

A transient `load_fraction` spike prompted a check: over 20 intervals it oscillates
**0.28–0.62 (avg ~0.42)** — SVM account-loading scaling with dense-block transaction
counts, exactly as expected; it is not sustained-high. **Repair was explicitly
exonerated**: the single `bmRepair` thread sat at **0.0 % CPU**; the hot threads are
`bmReplay` (execute) + `solGossip`. Memory was healthy throughout (16 GiB available;
the ~24 GiB RES is mostly reclaimable mmap page-cache of the base store).

## Boundary crossing (998→999 @ 431,568,000)

**Result: crossing reached, then halted at the reward guard — not a clean crossing.**
The crossing was executed by the `c1b440a` write-path binary resumed from checkpoint
`431,560,953` (see "Binary / resume caveat"). Exact sequence (UTC):

| time | event |
| --- | --- |
| 10:09:06 | `advanced replay across the epoch boundary new_epoch=999 first_slot=431568000 epoch_total_stake=429602625457212951` — **E1 advance succeeded** (epoch-999 stakes swapped in from the manifest N+1, shred sigverify extended). |
| 10:09:09 | slot `431568000` begins → `begin_partitioned_rewards` hits the E2 fail-loud guard (`driver.rs:932`): **`delay_commission_updates active — prior-epoch commission snapshot not sourced; reward split would diverge (agave calculation.rs:545)`** → panic. |
| 10:09:09 | `catch_unwind` → `replay feed halted — fatal divergence: slot 431568000 replay panicked`. |
| 10:09:15 | `fatal replay divergence — store persisted at last valid slot, exiting non-zero bank_slot=431567999`, `BM_EXIT_1`. |

**`bm_bankhash_mismatched_total = 0` the entire run**, up to and including the halt — bm
stopped **before** computing any epoch-999 reward write or bank hash. So this is a
*fail-loud stop on an unported, now-active feature*, not a bank-hash divergence. E1
(cross-the-boundary ingest + advance) is validated live; E2 (bit-faithful rewards) is
**blocked** on the `delay_commission_updates` port.

### Binary / resume caveat

The original E5 cold-start (pristine, correct fresh-run capitalization) was gracefully
stopped at 09:18 (`bank_slot=431,560,953`, clean `state.bin`) to swap in the `c1b440a`
write-path binary (read-cache warm hand-off, below), which **resumed from that
checkpoint** and drove the crossing. Because bm halted at the guard **before** any
reward math ran, the running-capitalization fresh-vs-resume distinction (§"The
fixture-corruption pivot") never came into play — the crossing result (feature active →
guard halt) is independent of it. The reward-math fidelity question is deferred to a
future run once `delay_commission_updates` is ported.

### Write-path (read-cache warm hand-off, `c1b440a`) — rode along, non-regressing

The binary that crossed also carried the W2 refinement: on hot-map eviction, a durable
account is **seeded into the read cache** instead of dropped (eliminating the
self-inflicted write-invalidation re-read described in "Read-cache ceiling"). Over
~7,000 slots (`431,560,954` → `431,567,999`) it held **`mismatched=0`** and ~90% cache
hit — so the change **did not regress fidelity**. But its own seed path **never fired**:
`bm_overlay_hot_accounts` peaked at ~797k, below the 1M eviction threshold, so
`bm_overlay_base_cache_seed_total = 0` and `base_cache_evicts = 0` throughout. The seed
mechanism is validated only by unit test so far; a dedicated fresh intra-epoch soak
(next) is needed to exercise it on-host.

## Follow-ups

- **Port `delay_commission_updates`** (prior-epoch commission snapshot,
  `calculation.rs:545`) — now **mandatory** for the crossing, not hypothetical. It is
  the E2 remainder; tracked in `docs/design/epoch-boundary-replay.md`.
- Remove the TEMP `BM_POOL_OVERRIDE` knob + `partitioned-reward inputs` diagnostics
  before promotion (commit `95b5cf2`).
- **Do NOT** relax `CLAUDE.md`'s "halts cleanly at an epoch boundary" language — the
  crossing is not yet clean (guard halt). Revisit only once E2 completes a
  `mismatched=0` reward crossing.
- Validate the read-cache warm hand-off (`c1b440a`) seed path on a fresh intra-epoch
  soak (a new write-path report), then consider promoting the write-path change.
