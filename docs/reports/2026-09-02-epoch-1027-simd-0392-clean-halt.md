# Epoch-1027 clean halt — SIMD-0392 activation at slot 443664000

2026-09-02. Event window 09:36Z; fix landed at `21f4570` on
`v0.1-spec-replay`.

## What happened

Both overnight runs (P1 commitments canary `a5f7f59`,
A1 Phase 1 soak `db3ae38`) stopped at the same instant with **clean,
intentional halts** — no crash, mismatch, or dirty state:

```
WARN bm_replay::driver: reward feature requires unimplemented partition
     adjustment or collector accounting new_epoch=1027
     boundary_slot=443664000 feature_id=BY4JhHLahVzS9ynfDz4exzGPbVXhFmJvEyMWsXbDBqME
WARN bm_replay::feed: replay reached an EPOCH BOUNDARY whose required
     structural state is unavailable ... Halting CLEANLY at the last valid slot
INFO bm: store checkpoint persisted (clean exit) bank_slot=443663999
[bm] exited status=0
```

- P1 log `/home/bm/.blockmachine/logs/bm-20260902T060908Z.log`:
  37,619 matched / 0 mismatched / 0 drops, checkpoint at `443663999`,
  exit 0. Terminal accounting at the halt: 37,665 computed, 31 unreconciled
  (oldest `443656150`, oracle lag — not divergence).
- A1 log `/home/bm/.blockmachine/logs/bm-20260902T052842Z.log`:
  44,807 matched / 0 mismatched / 0 drops, checkpoint at `443663999`,
  exit 0. The A1 Phase 1 soak accumulated ~4h08m at tip (05:28–09:36Z).
- Both checkpoints are **clean and reusable** (schema v10, exit-zero
  publication). Both stores stopped BEFORE any boundary mutation — the guard
  runs ahead of epoch publication, stake-cache activation, gate-account
  writes, and reward calculation, so the parent state at `443663999` is
  intact.

## Root cause

`443664000` is the first slot of epoch 1027 and the activation slot of
feature `BY4JhHLahVzS9ynfDz4exzGPbVXhFmJvEyMWsXbDBqME` — pinned Agave's
`relax_post_exec_min_balance_check` (SIMD-0392). bm's
`active_unported_reward_feature` fail-closed guard listed it, so
`advance_epoch` returned `Ok(false)` and the feed clean-halted exactly as
designed. Finalized mainnet state shows the feature account activating at
`443664000`; `custom_commission_collector` has no account (absent), so the
boundary needed only SIMD-0392, not the SIMD-0232 inflation collector.

SIMD-0392's reward semantics were the gap: rent-increase protection that
caps delegated stake at distribution (lamports cannot be both rent reserve
and delegation), i.e. three behaviors bm did not implement —
calculation-time `delegation_may_need_adjustment` item emission (including
adjustment-only items for stakes whose vote account is missing),
distribution-time capping against then-current lamports with immediate
deactivation at zero, and restore-path reproduction of the adjusted item
set.

## Fix (`21f4570`)

- `lib/replay/src/rewards.rs`: verbatim ports of
  `redeem_stake_rewards`'s adjustment branch (saturating, uncapped
  delegation advance; `needs_adjustment || payout` emission with unadvanced
  credits on the adjustment-only path),
  `delegation_may_need_adjustment` (inflation_rewards/mod.rs:177-194), and
  `adjust_delegation_for_rent` (distribution.rs:55-76, the cap +
  immediate `deactivation_epoch` at zero).
- `lib/replay/src/driver.rs`: `begin_partitioned_rewards` and
  `restore_partitioned_rewards_if_active` share the exact selection —
  per-account lamports/rent-minimum predicates against the ACTIVATED
  boundary rent, the missing-vote adjustment-only branch
  (calculation.rs:569-617); `distribute_partitioned_epoch_rewards` now adds
  the reward BEFORE capping, against current lamports and the activated rent
  (the legacy delegation assertion remains only on the pre-feature path).
- `lib/replay/src/features.rs`: the fail-closed reward guard now names
  `custom_commission_collector` — its inflation-commission destination
  (`vote_state.inflation_rewards_collector()`) is unported while its FEE
  path is ported; absent on mainnet, so it does not block epoch 1027.
- `bin/bm/src/boundary_test.rs`: the integrated fixture's CCC gate is
  replaced by `relax_post_exec_min_balance_check` (crossing CCC was
  unfaithful coverage), adding an over-delegated validator (payout + cap),
  an orphan stake (adjustment-only item, no lamport/credit movement), cap
  assertions against the activated (SIMD-0437) rent across both boundaries,
  and the legacy fee-path assertions. Run A vs run B (restart while rewards
  are Active, then mid-epoch) hash equality proves restore-path parity of
  the adjusted item set.

Gate: 35 suites green, clippy `-D warnings`, both release builds.

## P1 acceptance (live crossing, 2026-09-02T12:05Z)

P1 resumed the halted checkpoint at `21f4570` (`resuming replay from
persisted checkpoint (no re-extract) resume_slot=443663999`, manifest +
delta stake cache restored, 1.41M stake accounts) and crossed the boundary
immediately:

```
epoch boundary will activate pending features new_epoch=1027
  boundary_slot=443664000 pending_features=[BY4JhHLahVzS9ynfDz4exzGPbVXhFmJvEyMWsXbDBqME]
begin partitioned epoch rewards rewarded_epoch=1026 boundary_slot=443664000
  stake_rewards=1151634 num_partitions=375
  total_rewards=95352576969797 total_commissions=25568451622279
```

- The boundary block `443664000` and the full 375-partition distribution
  window exact-matched the cluster oracle: through slot `443673516`,
  9,000+ new matches with **zero mismatch, zero buffered drops, zero
  fatal** (the distribution spans blocks `443664001..=443664375`, all
  replayed well before the observation point).
- The run continues catching up to tip (ETA ~2.4h) as the fixed-line
  canary.

## A1 resume attempt and the checkpoint-version defect

A1's checkpoint resume on the fixed binary halted fatally before replay:
`decode v2 oracle checkpoint: tag for enum is not valid, found 130`. Root
cause: `df8a7c4` added `optimistically_confirmed` to the
checkpoint-embedded `SlotConfirm` while the oracle checkpoint version
stayed 2 — A1's checkpoint was written by `db3ae38` (pre-change layout),
P1's by `a5f7f59` (post-change), which is why only A1 failed. The failed
resume marked A1's store dirty (fatal-evidence quarantine written at
slot `443663999`, no checkpoint authorized); that store is spent and the
`db3ae38` soak evidence stands in this report and STATUS.

`6b4e5dd` versions the current layout v3 (v2 = post-df8a7c4 layout, v1
unchanged) and documents the bump discipline on the constant.

## Final host state

- P1 `21f4570`: resumed checkpoint, crossed epoch 1027 live (see above),
  catching up to tip — the fixed-line canary.
- A1 `6b4e5dd`: fresh-snapshot relaunch (mandatory after the dirty store),
  resuming the Phase 1 + commitments soak on the fixed line. A fresh
  snapshot is already post-boundary, so the live 1027 crossing evidence
  remains P1's; A1 validates the fixed line's ongoing behavior.
- Clean stop / same-store reopen coverage for the live boundary leg where
  the runs allow; the integrated fixture already covers the
  Active-rewards restart class locally.

## Notes

- The halted stores are the highest-confidence record of the transition's
  parent state; A1's is preserved untouched as part of its Phase 1 evidence.
- `CHANGELOG.md`'s older claim that "the SIMD-0232 path" was ported refers
  to the transaction-fee collector only; the inflation side remains open
  (STATUS.md COMMISSION row, now guarded fail-closed at reward boundaries).
