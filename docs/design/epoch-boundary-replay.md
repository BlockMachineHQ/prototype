# Epoch-boundary replay: crossing epochs with a bit-faithful bank hash

> **Status: PROPOSED (branch `wip-replay-epoch`, off `wip-replay` `8788728`).** The
> remaining big 1:1 gap (audit gap #4). Today `bm` is bit-faithful **only within the
> snapshot epoch** and **halts cleanly** at the first slot of a new epoch
> (`ReplayDriver::epoch_beyond_support` + the feed's clean-halt, landed on
> `wip-replay`). This line makes replay **cross epoch boundaries** — full multi-epoch,
> arbitrary crossings — keeping `mismatched=0`. Scope decision: **full multi-epoch**
> (not just a single N→N+1 boundary).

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
| `rent` | :271 | re-read (likely unchanged; confirm not feature-gated off) |
| `epoch_stakes` (in `BankHashState`) | :195 | new epoch's `(vote → stake)` map (WS1 vote-timestamp weighting) |
| leader schedule / `SlotPubkeys` | `main.rs`, `leaders.rs` | new epoch's schedule (see stakes sourcing below) |
| `ticks_per_slot`/`hashes_per_tick` | :274-275 | constant across epochs (genesis) — no change |

Plus the **epoch-boundary account writes** the lattice must fold: partitioned
rewards, feature-activation account writes, `EpochRewards`/`StakeHistory`/`Clock`
sysvars.

## Stakes sourcing — the multi-epoch invariant

- **N+1 (the first boundary) is manifest-assisted.** The snapshot manifest's
  `epoch_vote_stakes: HashMap<Epoch, …>` (manifest.rs:43) carries a **range** of
  epochs — agave freezes epoch N+1's leader-schedule stakes at the *start* of epoch
  N, so N+1's stakes are already present. bm just doesn't build/extend the schedule
  past `clock.epoch` today. → the N→N+1 leader schedule needs **no recompute**.
- **N+2 and beyond must be recomputed from accounts.** The manifest only bootstraps
  ~N and N+1. For every subsequent boundary, bm must recompute the epoch stake
  distribution from the **stake + vote accounts it maintains in the store** (agave's
  `Stakes`/`StakeHistory` with warmup/cooldown), then build that epoch's leader
  schedule + `epoch_stakes`. This is the piece that makes it *multi*-epoch, and it
  must be byte-exact (a wrong shuffle → every shred fails sigverify).

**Invariant:** the manifest bootstraps only the first boundary; everything beyond is
recomputed from the replay-maintained accounts — so fidelity of the stakes recompute
(warmup/cooldown, effective vs activating stake) is load-bearing.

## Phased plan

### E0 — Research + design (do this first)

Finish the agave epoch-crossing map (the research pass to complete in this context),
each with agave `file:line` — `Bank::new_from_parent` and callees in
`runtime/src/bank.rs`:

- **Partitioned epoch rewards**: `begin_partitioned_rewards` /
  `distribute_partitioned_epoch_rewards` / `calculate_rewards_and_distribute_vote_rewards`
  — which accounts are written, in which slots of the new epoch, the exact order,
  reward math (inflation → points → stake/vote rewards, commission), the
  `EpochRewards` sysvar, and any feature gate (partitioned vs single-slot).
- **Feature activation**: `compute_active_feature_set` / `apply_feature_activations`
  — which activations write the feature account (bank-hash-affecting) + builtin
  (de)registration / migrations.
- **Stakes cache + warmup/cooldown**: `update_epoch_stakes`, `Stakes`,
  `StakeHistory`, `EpochStakes`, `leader_schedule_epoch`.
- **Rent**: whether `disable_rent_fees_collection` (or similar) has turned rent
  collection off on mainnet-beta 4.0.0-beta.7 — is it bank-hash-affecting today?
- **Sysvars at the boundary**: `EpochRewards`, `StakeHistory`, `Clock.epoch`,
  `EpochSchedule` — which are rewritten and bank-hash-affecting.

Deliverable: a severity-ordered list (mandatory-for-bit-faithful, hardest first) vs
no-ops-on-current-mainnet, and the concrete driver frozen→dynamic refactor shape.

### E1 — Ingest across the boundary (reach the divergence)

Make the wedge go away and get a *precise* signal on the hard part:

- Build the new epoch's leader schedule (N+1 from manifest; N+2+ from the stakes
  recompute stub) and **extend `SlotPubkeys`** as the frontier approaches each
  boundary, so the next epoch's shreds sigverify + ingest.
- At the boundary, recompute `feature_set` / `sanitize` / `epoch_stakes` /
  `epoch_total_stake` / `rent` and advance `supported_epoch` (replace the clean-halt
  with an epoch-advance).
- Replay **attempts** the first new-epoch slot → the vote oracle catches the exact
  bank-hash divergence (rewards not yet applied). This isolates E2 with a real target
  instead of blind development. Fidelity discipline preserved: the oracle still halts
  on the divergence until E2 lands.

### E2 — Partitioned epoch rewards (the bank-hash-affecting core)

Port agave's reward calculation + partitioned distribution over the first slots of
the new epoch, folding each written account into the accounts-delta lattice
(`driver.rs` `apply_writes`/`mix_slot_delta`); the `EpochRewards` sysvar. This is the
crux — most of the boundary's bank-hash effect.

### E3 — Feature-activation writes + builtins

Activating a feature writes its account (bank-hash-affecting) and (de)registers
builtins. Port `apply_feature_activations` faithfully; register/deregister builtins
in the SVM processor at the boundary.

### E4 — Multi-epoch stakes recompute (warmup/cooldown)

Recompute the epoch stake distribution from stake/vote accounts at each boundary for
N+2+ leader schedules + `epoch_stakes` — byte-exact warmup/cooldown. This is what
lifts "one boundary" to "arbitrary epochs."

### E5 — Validation

Host soak across ≥1 real epoch boundary: `mismatched=0` through the crossing, holds
the tip. Report in `docs/reports/`.

## Fidelity discipline

Per CLAUDE.md. Every epoch-boundary mechanism is a verbatim agave port with
`file:line` citations; the vote oracle stays the arbiter (a reconciled mismatch is
fatal); no approximate reward math or stakes shuffle. The clean-halt (`wip-replay`)
remains the fallback for any epoch bm cannot yet handle correctly.

## Open risks

- **Rewards ordering + math** (E2) is the highest-risk fidelity surface: partitioned
  distribution touches many accounts across several slots in a specific order.
- **Warmup/cooldown stakes recompute** (E4): a subtly-wrong effective-stake → wrong
  leader shuffle → total sigverify failure (loud, at least).
- **Feature activations mid-run**: a feature that activates at the boundary can change
  execution semantics for *all* subsequent slots — must match agave's activation slot
  exactly.
