# Live soak: crossing an epoch boundary (998→999) with a bit-faithful bank hash (2026-07-08)

The E5 validation for the `wip-replay-epoch` line (`docs/design/epoch-boundary-replay.md`):
a fresh cold-start host soak riding live mainnet to the **998→999 epoch boundary**
(slot `431,568,000`), to prove partitioned epoch rewards reproduce agave's boundary
bank hash bit-for-bit (`mismatched=0`), with **correct running capitalization on a
fresh run** (no override) so the inflation reward pool is exact.

> **Status at write time: SOAK IN PROGRESS.** Replay is riding the tip at `lag=0`,
> `mismatched=0` across **449 consecutive status samples** (~132,963 slots
> reconciled), **~9,094 slots (~1 h) from the boundary**. The **"Boundary crossing"
> section is PENDING** and will be finalized the moment it crosses. Everything up to
> and including the approach is done; the crossing is the last datum.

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
(prior-epoch commission snapshot, `calculation.rs:545`). Both are **verified inactive
on mainnet epoch 998** — `num_partitions = 304` == on-chain implies the full
*unfiltered* stake set (`div_ceil(1,244,652 rewards, 4096) = 304`; if the
min-delegation filter were active, hundreds of thousands of sub-1-SOL stakes would
drop and the count wouldn't be 304). Per fidelity discipline, `begin_partitioned_rewards`
now `assert!`s both are inactive rather than silently diverging — if either ever
activates, bm halts loud (these become the remaining reward-calc port).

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
- **No pending feature activations at epoch 999** — `solana feature status` shows every
  inactive feature at "Activation Slot: NA" (none staged), so the feature set is
  unchanged across 998→999 and E3 (feature-activation writes) is not needed for this
  crossing.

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

**The next lever is therefore the write path, not more cache RAM** — a **write-through**
on commit (`cache.store(pk, new_value)` using the already-deserialized written value,
since the hot map shadows it until it's durable) instead of invalidate-then-re-read.
This is folded into the `wip-replay-optimize` line (D4 "Overlay hot map" /
single-owner commit, `docs/design/wip-replay-optimize.md`) — noted here because the
soak is where the distinction (compulsory vs. self-inflicted misses) became measurable.

### `load_fraction` is normal; repair is not the cost

A transient `load_fraction` spike prompted a check: over 20 intervals it oscillates
**0.28–0.62 (avg ~0.42)** — SVM account-loading scaling with dense-block transaction
counts, exactly as expected; it is not sustained-high. **Repair was explicitly
exonerated**: the single `bmRepair` thread sat at **0.0 % CPU**; the hot threads are
`bmReplay` (execute) + `solGossip`. Memory was healthy throughout (16 GiB available;
the ~24 GiB RES is mostly reclaimable mmap page-cache of the base store).

## Boundary crossing (998→999 @ 431,568,000)

**PENDING — to be finalized when replay reaches the boundary (~1 h out).** Success
criteria:

- `advanced replay across the epoch boundary` — epoch-999 stakes swapped in from the
  manifest (N+1), shred sigverify extended.
- `partitioned-reward inputs (TEMP diagnostics)` — `total_points` matches the
  on-chain value and the computed inflation pool is exact (correct cap, **no override**).
- `begin partitioned epoch rewards` with **`num_partitions = 304`**.
- **`bm_bankhash_mismatched_total = 0` through the boundary slot and all 304
  distribution blocks** (the vote oracle is the arbiter).
- RPC cross-check of the on-chain epoch-999 `EpochRewards` sysvar
  (`distribution_starting_block_height`, `num_partitions`, `total_points`,
  `total_rewards`, `distributed_rewards`) against bm's diagnostics.
- At 999→1000 the manifest serves no stakes → **clean halt** (single-boundary
  validation, by design).

## Follow-ups

- Remove the TEMP `BM_POOL_OVERRIDE` knob + `partitioned-reward inputs` diagnostics
  before promotion (commit `95b5cf2`).
- On a clean crossing: update `CLAUDE.md` ("halts cleanly at an epoch boundary" →
  "crosses one boundary N→N+1 with `mismatched=0`; halts at N+1→N+2") and consider
  promoting `wip-replay-epoch` → `wip`.
