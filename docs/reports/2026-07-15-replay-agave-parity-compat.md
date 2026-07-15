# 2026-07-15 — Replay 1:1 agave-parity audit + epoch-boundary compatibility report

> **Subsequent-status/correction banner (2026-07-15):** item 28 landed at
> `3bc4625` and the guarded candidate was later integrated into `wip` under an
> explicit early-integration override; no boundary hash has matched live. The
> historical 1000→1001 attempt did compute and mismatch a boundary hash, so
> "live-validated" below means "live exact-match validated." Section 2 publishes
> 24 rows; the "30-item" wording describes the underlying working inventory,
> which is not reproduced item-for-item. Row 5's eventual live retained set
> matches for the active catalog, generated map, and checkpoint refs, but catalog
> publish+prune is non-atomic and restart shape differs: startup can retain
> additional raw manifest/restored maps and expose more than five catalog
> contexts until publication. That bounded memory/state-shape
> discrepancy is non-blocking Backlog #31, not a known bank-hash divergence.
> The Headline's "No live parity divergence" means no source-audited divergence
> on current-mainnet-reachable paths; this report contains no live run.

**Scope.** Full 1:1 parity audit of bm replay against agave 4.1.1 (fork
`bm-4.1-shred-exports @ d0c32ce4`, worktree `~/Projects/Solana/agave-4.1`),
focused on the epoch boundary, ahead of the first multi-day live boundary soak.
Audited branch: `wip-core-epoch @ 7615338` (guarded multi-epoch candidate).
Method: three independent code-map passes (bm boundary implementation, agave
boundary operation inventory, bm exit-path/risk inventory), then a 30-item
verdict-per-item comparison across three audit passes (reward math, boundary
sequence + stakes/leader schedule, sysvars + guard coverage), each item read on
both sides with `file:line` citations. Deterministic evidence only — no live
runs. Fixes landed in the same change-set are marked **[FIXED]** with their
regression tests; line references to bm code are as of the audited commit
`7615338` (pre-fix positions).

**Headline.** On the mainnet-reachable surface, **every audited boundary and
per-slot replay mechanism is either a verified MATCH or an explicit fail-closed
GUARD**. No live parity divergence was found for current mainnet. The audit
found two unreachable-edge parity divergences (both fixed), one **critical
liveness/truthfulness bug** (a raw harvested vote could silently kill the feed
thread, later misreported as a clean rc=0 exit — both halves fixed), four
missing agave invariant asserts (ported), and a set of accepted-risk residuals
listed below. The known epoch-validation gap is unchanged: **no boundary bank
hash has ever been live-validated** (P0-6); this audit reduces the risk of the
attempt, it does not substitute for it.

---

## 1. Ranked findings

### C-1 (critical, parity + liveness) — unknown-epoch harvested vote panicked the feed thread [FIXED]

`harvest_votes_inline` parses raw, execution-unverified vote transactions from
peeked blocks and fed `(voter, voted_slot)` straight into
`ForkChoice::add_vote` (`feed.rs:1647-1657`; worker-apply path `feed.rs:461`).
For any slot above root, `add_vote` resolved the slot's epoch stake context via
`context_for_slot`, which **panicked** when the epoch had no catalog context
(`fork_choice.rs:429-433`); `aggregate_up` panicked the same way through
`threshold_for_slot` (`fork_choice.rs:401`). Agave credits **zero stake** to a
vote whose slot's epoch has no stakes — `epoch_stakes.get(&epoch) …
.unwrap_or(0)` (`heaviest_subtree_fork_choice.rs:1052, 1073-1077`) — and never
panics.

*Failure scenario:* any on-chain transaction carrying a vote instruction that
names a far-future slot (transactions that fail execution still appear in
blocks, and the harvest path is execution-unverified — P0-2) or, near a
boundary, a vote naming an N+2 slot before its publication. The panic fired on
the feed thread **outside both `catch_unwind` regions** → silent feed death
(see C-2).

*Fix:* `add_vote` now resolves the context fallibly — unknown epoch → zero
stake + `bm_forkchoice_unknown_epoch_votes_total`; `threshold_for_slot`
saturates to `u64::MAX` for unknown epochs (such a slot can never confirm).
Regression: `fork_choice.rs
unknown_epoch_vote_credits_zero_stake_and_counts` (far-future slot,
N+2-before-publish slot, subtract-on-change into an unknown epoch, normal
weighting afterward).

### C-2 (critical, truthfulness) — a silent feed death ended as a CLEAN rc=0 exit [FIXED]

The feed thread has exactly two `catch_unwind` regions (`advance_epoch`,
`feed.rs:1460`; `replay_slot`, `feed.rs:1491`). A panic anywhere else on the
feed thread (C-1, a poisoned fork-choice mutex from a vote-listener panic at
`vote_listener.rs:207`, the oracle seal `.expect` at `oracle.rs:432`, invariant
expects at `feed.rs:1474,1511`) killed the thread with `exit`/`fatal` unset.
`main`'s run loop never checked feed liveness — the process idled until the
24 h watchdog, then **exited rc=0 and persisted a checkpoint**, misreporting a
dead replay as a clean run.

*Fix:* the feed `JoinHandle` is now held by `main` and supervised: the 2 s poll
treats `is_finished()` with `exit` unset as `bm_fatal{reason="feed_dead"}` +
nonzero shutdown (sound because every orderly feed return sets `exit` — via
`fatal_halt`, `halt_at_epoch_boundary`, or an external shutdown), and a
panicked feed join at shutdown is classified the same way. This makes the whole
silent-death class loud; it deliberately does **not** add poison "recovery" on
the fork-choice mutex — resuming over a mid-mutation fork-choice tree would be
a protocol-safety hazard, and fail-loud is the fidelity-discipline answer.

### H-1 (high, parity, unreachable edge) — zero-total-points boundary diverged [FIXED]

With zero cluster-wide points for the rewarded epoch, agave never redeems:
`calculate_reward_points_partitioned` returns `None` (`calculation.rs:701`) and
`calculate_validator_rewards` defaults to an **empty** reward set
(`calculation.rs:338`) — no credits-only stake writes, `num_partitions = 1`
from the empty set. bm ran the redeem loop with `PointValue{0,0}`, emitting a
credits-only force-update per delegation and a diverging hashed
`num_partitions` (`driver.rs:1625-1692`). Requires zero vote credits
cluster-wide — practically impossible, but bm neither reproduced agave nor
fail-louded. *Fix:* the redeem loop is skipped when `total_points == 0`.
Regression: `driver.rs zero_total_points_boundary_produces_empty_reward_set`.

### H-2 (high, parity, unreachable edge) — E2b "rewarded" commission tier mis-keyed on an epoch-skip warp [FIXED]

Agave's fallback commission tier is `epoch_stakes(self.epoch())`
(`bank.rs:1672-1674`) — the **current** epoch; bm hardcoded
`rewarded_epoch + 1` (`driver.rs:1595`), which differs only when a boundary
skips a whole epoch (an epoch with zero produced blocks — effectively
impossible on mainnet; bm's restore path already keyed by the current epoch).
*Fix:* the boundary path now keys by `get_epoch(boundary_slot)`.

### M-1 (medium, discipline) — four agave invariant asserts were missing [FIXED]

Ported verbatim: the reward over-payment assert (`calculation.rs:249`), the
sysvar-creation `rewards >= distributed_rewards` assert (`sysvar.rs:31`), the
per-partition `distributed <= total_rewards` invariant
(`EpochRewards::distribute`), and the distribution-fits-in-one-epoch assert
(`distribution.rs:102-108`). None can fire if the math is right; bm would
previously have over-distributed silently rather than halting if it were ever
wrong.

### M-2 (medium, discipline) — `commissions_for` silently dropped a corrupt frozen vote account [FIXED]

The E2b snapshot-commission closure `filter_map`-dropped an unparseable frozen
vote account (`driver.rs:1576-1583`), silently falling through to the wrong
commission tier, while the restore path hard-errors on the same condition
(`driver.rs:941-953`). Unreachable for accounts that passed manifest
parse/publish, but a corrupt artifact would have diverged silently. *Fix:*
the live path now panics (→ `svm_panic` fatal, inside `replay_slot`'s
`catch_unwind`).

### M-3 (medium, fail-closed coverage) — active-feature guards were boundary-only [FIXED]

The `advance_epoch` guards refuse Alpenglow / VAT / `custom_commission_collector`
transitions **at a boundary**, but a snapshot taken inside an epoch where one is
already active bypassed them (`ReplayDriver::new` built the feature set with no
check, `driver.rs:575-661`) — the first divergent slot would then surface as an
oracle mismatch, a **store-poisoning** fatal whose recovery is re-extract,
instead of a clean refusal. *Fix:* construction now asserts all three inactive
(loud startup refusal, no state touched). N-A while all three are inactive on
mainnet.

### M-4 (medium, fail-closed coverage) — future hard fork was unguarded [FIXED]

At a declared hard-fork slot agave rewrites the `LastRestartSlot` sysvar
(`bank.rs:2314-2350`) and mixes the fork hash into `hash_internal_state` —
neither ported; bm parsed and **discarded** manifest `hard_forks`
(`manifest.rs:453,506`). A fork above the snapshot slot guaranteed a
bank-hash mismatch at that slot. *Fix:* manifest parse now refuses a hard fork
above the snapshot slot. Past forks are inert (already in state); a mainnet
hard fork also implies a coordinated restart that would force a re-bootstrap
anyway.

### M-5 (medium, assumption made loud) — 5000 lamports/signature hardcode [PARTIALLY FIXED]

bm hardcodes 5000 lamports/signature (`sysvars.rs:66`, `driver.rs:89`) where
agave reads `fee_rate_governor.lamports_per_signature`. *Fix:* manifest parse
now hard-refuses `lamports_per_signature != 5000` and warns when
`target_signatures_per_slot != 0` (a dynamic-in-principle governor). Residual:
a mid-run fee move (never observed on mainnet) would surface as an oracle
bank-hash mismatch, not a preflight — accepted, oracle-backstopped.

### L-1 (low, housekeeping, open) — `bh.leaders` grows unbounded across boundaries

`advance_epoch` extends the fee-recipient slot→leader map every boundary and
never prunes (`driver.rs:1239-1241`): ~432k entries (~17 MB resident) per
crossed epoch. Memory-only; harmless for a few boundaries, worth a prune for
a long-lived multi-epoch process. **Backlog.**

### L-2 (low, future-rebase hazard, documented) — `register_builtins` lacks agave's `builtin_is_bpf` skip

Statically dead on the 4.1.1 `BUILTINS` list (zero production
`core_bpf_migration_config` entries), but a future rebase reintroducing a
migration config would make bm register a native builtin over a migrated BPF
program and diverge every slot. A rebase-checklist comment now marks the site
(also: bm passes deployment slot `0` where agave passes the activation slot —
visibility-equivalent for long-past activations).

### L-3 (low, benign) — resume prunes generated epoch state one epoch tighter

`load_epoch_artifacts`' skip bound is `bound(resume_epoch+2) = E-2` vs the live
map's `E-3` (`main.rs:1783` vs `:1423`). Verified: no consumer exists for the
dropped E-3 context (oracle window ≤ 8192 slots, listener window root+128,
SVM/bank/commission epochs all ≥ E-1). Retained sets are not bit-identical
across a restart, behavior is. Documented, no change.

---

## 2. Compatibility matrix (agave 4.1.1 boundary operation × bm)

Verdicts: **MATCH** (semantics/byte-exact, verified both sides), **GUARDED**
(bm fail-closes instead — clean-halt before block take, or loud error),
**N-A** (unreachable on current mainnet, justification given). Ordered as
agave executes them.

| # | Agave operation (file:line) | bm (file:line) | Verdict |
|---|---|---|---|
| 1 | `_new_from_parent` epoch computation + `process_new_epoch` dispatch (bank.rs:1277-1443) | feed boundary guard → `advance_epoch` between slots (feed.rs:1394-1472, driver.rs:1107-1272) | MATCH (order-transposed, read-equivalent — §3) |
| 2 | `compute_and_apply_new_feature_activations` (bank.rs:5586-5692): feature accounts, Rent (SIMD-0194/0437), builtins, core-BPF, precompiles, p-token, stake-v5, inflation switches, block limits | pending-feature clean-halt (driver.rs:1131-1142); pending set proven identical to agave's `compute_active_feature_set(true)` newly-active set (features.rs:30-63 vs bank.rs:5775-5807) | GUARDED (complete — every write class (a)-(i) keys on a newly-activated feature) |
| 3 | `Stakes::calculate_activated_stake` (stakes.rs:346-384): old-epoch history entry, warmup/cooldown, `refresh_vote_accounts` for next epoch | stakes.rs:299-346, called driver.rs:1173-1174 | MATCH (verbatim incl. `new_warmup_cooldown_rate_epoch` threading) |
| 4 | `stakes_cache.activate_epoch` (stakes.rs:386-397) | stakes.rs:348-360, driver.rs:1210 | MATCH |
| 5 | `update_epoch_stakes(leader_schedule_epoch)` + retention 5 (bank.rs:2398-2434) | `publish_epoch` + `prune_below(epoch-4)` (driver.rs:1175-1197, main.rs:1340-1473, epoch.rs:162-175) | MATCH (same retained sets; same insert-if-absent gating) |
| 6 | VAT burn `maybe_burn_vat_from_staked_accounts` (bank.rs:2441-2487) | VAT clean-halt (driver.rs:1151) + construction preflight [FIXED] | GUARDED / N-A (feature inactive) |
| 7 | Leader schedule from epoch stakes (leader_schedule_utils.rs:23-37, vote_keyed.rs:29-57, lib.rs:44-83) | same `solana-leader-schedule` crate call, same inputs (leaders.rs:97-137) | MATCH (byte-exact — load-bearing for N+2 sigverify) |
| 8 | `begin_partitioned_rewards`: points → inflation pool → redeem → immediate commissions → EpochRewards sysvar (calculation.rs:107-155, 309-702; bank.rs:2576-2585) | driver.rs:1502-1791 + rewards.rs | MATCH (items 1-7,9-10 of the reward audit; incl. f64 op order, force-credits, commission split rounding, `credits_observed`, num_partitions clamp, SipHasher13 partition hash via the same crates.io `solana-epoch-rewards-hasher 3.1.0`, block-height `+1` convention, `parent_blockhash` seed, zero-commission write-set hash-neutrality) |
| 9 | E2b delayed commission 3-tier snapshot (calculation.rs:487-502, bank.rs:1659-1681) | driver.rs:1549-1599, rewards.rs:314-340 | MATCH (+ H-2 warp-edge fixed; snapshot-absent is a loud panic where agave silently falls through — deliberate GUARD) |
| 10 | Per-slot `distribute_partitioned_epoch_rewards` (distribution.rs:45-135, 140-304) | driver.rs:1796-1927 | MATCH (in-place `set_state` 200-byte preservation, burn-on-failure, stake assert, distributed+burned accounting, final active=false single-write ≡ agave's two writes under the initial→final lattice) |
| 11 | Restore mid-distribution `recalculate_partitioned_rewards_if_active` (calculation.rs:708-784) | `restore_partitioned_rewards_if_active` (driver.rs:892-1089) | MATCH (+ bm-only fail-loud validations) |
| 12 | `update_slot_hashes` (bank.rs:2380, every slot) | driver.rs:1402-1406, sysvars.rs | MATCH (soak-validated intra-epoch) |
| 13 | `update_stake_history` boundary-only (bank.rs:2512-2523) + `update_sysvar_account` mechanics (bank.rs:2216-2248) | `write_stake_history` (driver.rs:1424-1454) + `sysvars::sysvar_account` (sysvars.rs:266-317) | MATCH (16392-byte golden size, 512-entry cap via the same crate, lamports max(inherited, rent-min), capitalization delta) |
| 14 | `update_clock` (bank.rs:2255-2311): stake-weighted timestamp, drift clamps, boundary `epoch_start_timestamp` refresh, `leader_schedule_epoch` | sysvars.rs:200-260, timestamp.rs, boundary reseed driver.rs:1230-1238 | MATCH (agave 4.1 hardcodes the u64 fix bm passes as `true`; zero-stake voters add 0 — result-identical) |
| 15 | `update_last_restart_slot` (bank.rs:2314-2350) | never written (sysvars.rs:32-34) | N-A on mainnet (writes only when a hard fork changes it) + GUARDED at bootstrap [M-4 FIXED] |
| 16 | Alpenglow: clock-skip (bank.rs:1456), `EpochInflationAccountState` (bank.rs:1790-1797), footer clock (bank.rs:3002) | alpenglow clean-halt (driver.rs:1143) + construction preflight [FIXED] | GUARDED / N-A (feature + genesis-certificate account absent; features activate only at boundaries, so the guard is sufficient) |
| 17 | Runtime env + program cache for new feature set (bank.rs:1814-1817, 1449, 1543-1602) | `build_runtime` + `register_builtins` rebuild at boundary (driver.rs:1218-1224, 2977-3010) | MATCH (env argument-for-argument; cache pre-recompile is perf-only with no pending features) |
| 18 | Reserved keys / sanitize refresh (bank.rs:5606-5610, 4989-5044) | `derive_sanitize` at boundary (driver.rs:1212, 2874-2884) | MATCH (pure function of the guarded-unchanged feature set; `enable_tx_v1` + PACKET_DATA_SIZE gates unported — N-A/posture, §4) |
| 19 | SVM epoch-stake callbacks: `epoch_stakes[epoch+1]` unconditional (bank.rs:5278-5284, 6147-6156) | `svm_stakes` E+1 keying, fail-loud on divergence (callback.rs:69-114, driver.rs:591-604, 1198-1209) | MATCH (M5; unit-pinned) |
| 20 | `epoch_authorized_voter` keying (epoch_stakes.rs:311-345; cluster_info_vote_listener.rs:530-559) | catalog contexts keyed at context epoch; listener keys by vote-slot epoch (main.rs:1376-1385, vote_listener.rs:182-192) | MATCH |
| 21 | `get_leader_schedule_epoch` = epoch+1 on mainnet params (solana-epoch-schedule lib.rs:148-163) | driver.rs:1126-1127 + fail-loud when L ≠ E+1 | MATCH + GUARDED (exotic schedules fail loud) |
| 22 | Fee distribution (fee_distribution.rs:89-257) + incinerator (bank.rs:4074-4081) + SlotHistory/RecentBlockhashes finalize state | fees.rs, driver.rs finalize (2326-2500), sysvars.rs:164-194 | MATCH (SIMD-0232 collector switch GUARDED at boundary + construction [M-3]; 5000 lamports/sig assumption made loud [M-5]) |
| 23 | Stakes cache write-path maintenance (stakes.rs:80-147, bank.rs:4304-4317, 5240-5261) | check_and_store on SVM commits + all direct writes (stakes.rs:208-283, driver.rs:2552-2624) | MATCH (incl. the agave stale-entry quirk; exception/checkpoint machinery is additive restart repair) |
| 24 | Unknown-epoch vote stake (heaviest_subtree_fork_choice.rs:1052, 1073-1077) | was a panic; now zero-stake + counter | **was DIVERGE → [FIXED C-1]** |

Manifest-trust caveat (P0-5): every MATCH above assumes the snapshot manifest
and captured stakes are what agave serialized; none of it is cryptographically
verified. A corrupted manifest first surfaces at the boundary as a fatal,
store-poisoning mismatch.

## 3. Boundary sequence equivalence (order-transposed, read-equivalent)

Agave: features → stake calc + reward calc → `activate_epoch` →
`update_epoch_stakes` → commissions/sysvar → (per-slot) distribute → SlotHashes
→ StakeHistory → Clock. bm: `advance_epoch` between slots (guards → stake calc
→ publish N+2 → activate → context swap → sigverify extend) then
`prepare_slot` (begin → distribute → SlotHashes → StakeHistory → Clock). The
lattice hash is write-order-independent; what matters is each read's value:

- **Capitalization** for the inflation pool: agave reads post-feature-writes,
  pre-commission (calculation.rs:319); bm reads pre-everything
  (driver.rs:1616). Identical because feature writes are exactly what the
  pending guard refuses.
- **Reward inputs**: agave redeems with the bundle's NEW StakeHistory before
  `activate_epoch` commits; bm redeems after, reading the cache — the same
  objects (activation installs the bundle unchanged and touches no stake
  account, so `credits_observed` is boundary-state on both sides). The
  publish↔activate transposition feeds `update_epoch_stakes`/`publish_epoch`
  the identical vote-account map.
- **Commission destinations** are reloaded at pay time on both sides
  (calculation.rs:791-833 ≡ driver.rs:1697-1709), with identical
  skip-on-missing/overflow.

## 4. Exit-path verification (unsupported-epoch paths — user ask #4)

All verified on `7615338` + this change-set; suite green (see §6).

**Clean-halt (exit 0, `advance_epoch → Ok(false)` → `halt_at_epoch_boundary`,
`exit` set without `fatal`, zero state mutated — the guards fire before
`take_slot`/`prepare_slot`, first mutation would be `publish_epoch` at
driver.rs:1189):**

| Guard | Site |
|---|---|
| Stake cache not ready | driver.rs:1109 |
| No epoch source wired | driver.rs:1112 |
| Epoch stakes absent (beyond manifest+generated window) | driver.rs:1115 |
| Bank-epoch catalog context absent | driver.rs:1128 |
| Pending feature activations | driver.rs:1133-1142 |
| Alpenglow active at boundary | driver.rs:1143-1150 |
| VAT active at boundary | driver.rs:1151-1158 |
| custom_commission_collector active at boundary | driver.rs:1159-1166 |

**Fatal (loud, nonzero):** hard `publish_epoch`/E+1-context failure on a
*supported* boundary → `bm_fatal{reason="epoch_advance"}` (driver.rs:1189-1209,
the C3 fix); a panic inside `advance_epoch` → `epoch_advance_panic`
(feed.rs:1460-1463); reward-path guard panics (`delay_commission_updates`
source missing, `stake_minimum_delegation_for_rewards` active) → `svm_panic`
via `replay_slot`'s catch; a reconciled boundary mismatch →
`bank_hash_mismatch` + store poison. **New:** any other feed-thread death →
`feed_dead` (C-2 fix); already-active Alpenglow/VAT/SIMD-0232 in the snapshot
epoch → loud startup refusal (M-3 fix); future hard fork / non-5000 fee →
manifest parse refusal (M-4/M-5 fixes).

**Startup refusals (rc≠0 before replay):** v1 stake-capture sidecar; capability
marker without sidecar; sidecar store whose forward checkpoint lacks
`replay_stakes_v1` (M3); missing `running_state`; oracle-section absence on a
forward checkpoint (`oracle_checkpoint` fatal).

Verified sound: every orderly feed return sets `exit` (fatal_halt :1341,
halt_at_epoch_boundary :1420, shutdown), so the feed_dead check cannot
false-positive.

## 5. Pre-soak blocker list (before the multi-day boundary run)

Must-have (this change-set unless noted):
1. **C-1/C-2 fixes** — landed here. Without them, a single crafted vote tx or
   any worker panic could turn the multi-day run into a silent zombie ending
   rc=0.
2. **Item 28** — integrated deterministic N→N+1→restart→N+2 boundary test —
   **in progress remotely** (explicitly out of this change-set's scope);
   PROGRESS.md still gates the attended boundary window (phase D) on it.
3. **Operational: the 24 h watchdog** (main.rs:973-975) clean-exits daily — a
   multi-day soak is therefore a chain of warm resumes. Plan the tmux loop
   accordingly, and note each restart re-enters replay with **no status cache
   (P0-3)** — no `AlreadyProcessed` protection across the resume seam. This is
   the highest-probability latent divergence source for a multi-day run.
4. **Attended phase D remains mandatory**: a reconciled boundary mismatch is a
   fatal, store-poisoning halt whose recovery is re-extract (P0-5 caveat §2).

Known-open risks accepted for the run (documented, not blocking):
- P0-2 raw descendant harvest (now panic-safe but still execution-unverified
  weight); P0-9 residual worker supervision (vote listener / tip / repair
  panics are still silent themselves — but a resulting feed death is now loud);
  P0-7 completion-hint wedge (liveness, not correctness); P0-10 slot-only block
  identity; L-1 `bh.leaders` growth (~17 MB/epoch).

## 6. Verification

- Fix commit: `36cfeed` on `wip-core-epoch`. Full workspace suite `--locked`:
  **248 passed, 0 failed** (246 baseline + 2 new regressions:
  `unknown_epoch_vote_credits_zero_stake_and_counts`,
  `zero_total_points_boundary_produces_empty_reward_set`), clippy
  `-D warnings` clean, changed-file rustfmt clean, release build green.
- Fixed files: `lib/shred/src/fork_choice.rs`, `lib/replay/src/feed.rs`,
  `lib/replay/src/driver.rs`, `lib/replay/src/metrics.rs`,
  `lib/snapshot/src/manifest.rs`, `bin/bm/src/main.rs`.
- New metric: `bm_forkchoice_unknown_epoch_votes_total`; new fatal reason:
  `bm_fatal{reason="feed_dead"}`.

*This report is immutable evidence; corrections are prepend-only banners.*
